"""PR 1316 at a1859e8b. Offline synthetic inputs only. No external reads or writes.

Run beside the existing evidence fixtures. PE_REVIEW_FULL_BOOTSTRAP=1 runs
the registered draws, memoizing only identical inputs. The fast default
isolates evidence and veto checks. If archive interfaces change, adapt
the synthetic I/O only. Preserve actual clocks, missing rows and receipts.
"""
from __future__ import annotations

import json
import os
import sys
from functools import lru_cache
from pathlib import Path
from unittest.mock import patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_portfolio_evidence_review_86899234 as q  # noqa: E402
import test_portfolio_evidence_v104 as v  # noqa: E402

pe, x = q.pe, q.x
LATER = "2029-01-10"
JAN4 = "2029-01-04"
HELD = {f"ZQB{i:02d}.US" for i in range(4, 8)}
_boot = lru_cache(None)(pe.stationary_bootstrap_lower)


@pytest.fixture(autouse=True)
def bootstrap(monkeypatch):
    def lower(data, block, **kw):
        if os.environ.get("PE_REVIEW_FULL_BOOTSTRAP") == "1":
            return _boot(tuple(data), block, **kw)
        return 1e-4 if data else None

    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lower)


def _feed(edit):
    # q._run calls compute with positional inputs. Edit its synthetic feed only.
    compute = pe.compute

    def run(*args, **kwargs):
        inputs = list(args)
        edit(inputs)
        return compute(*inputs, **kwargs)

    return patch.object(pe, "compute", run)


def _reassign(a, symbols, last, first):
    a[6] = [dict(r, valid_to=last) if r["symbol"] in symbols else r for r in a[6]]
    a[6] += [dict(symbol=s, valid_from=first, security_id="NEXT-" + s, status="verified")
             for s in sorted(symbols)]


def _terminal(change_from=None, missing=False):
    def edit(a):
        # A held code still needs a verified owner on sessions with no calls.
        a[0] = [r for r in a[0] if str(r["recorded_at"])[:10] < JAN4]
        if change_from:
            _reassign(a, HELD, JAN4 if change_from == q.CUT else "2029-01-03", change_from)
        rows = []
        for r in a[2]:
            if r["symbol"] in HELD and r["date"] == q.CUT:
                if missing:
                    continue
                r = dict(r, close=1, adj_close=1)
            rows.append(r)
        a[2] = rows

    return _feed(edit)


def test_late_preterminal_owners_cannot_clear_the_first_decision():
    # No archive damage. Only the episode view first read *after* the lock changes.
    with _terminal():
        prior = x._save(q._run("2029-01-03"), "2029-01-03")
    assert max(r["date"] for r in prior["owners"]) < JAN4
    with _terminal(change_from=JAN4):
        try:
            out = x._report(q._run(x.END, prior))
        except pe.Stop:
            return
    assert not x._good(out), "late owner backfill hid the terminal losses"


@pytest.mark.parametrize("loss", [False, True])
def test_ownership_tail_cannot_be_refilled_under_a_locked_decision(loss):
    with _terminal():
        prior = x._save(q._run(JAN4), JAN4)
        at = q._at_cutoff(prior)
        first = q._run(x.END, at)
        locked = x._report(first)
        saved = x._save(first, x.END, at)
    assert locked["max_drawdown"] < -0.38 and not x._good(locked)
    assert len(saved["decisions"]) == 1
    if loss:
        # Remove whole tail batches and corresponding receipts. No resealing.
        for key in ("owners", "owner_receipts"):
            assert len(prior[key]) < len(saved[key])
            saved[key] = prior[key]
    with _terminal(change_from=q.CUT):
        if loss:
            with pytest.raises(pe.Stop):
                q._run(LATER, saved)
        else:
            q._assert_same(locked, x._report(q._run(LATER, saved)))


@pytest.mark.parametrize("fault", ["none", "empty", "missing_table", "missing_origin"])
def test_committed_decision_and_its_origin_must_agree(monkeypatch, tmp_path, fault):
    # Two real main() passes, entirely in memory apart from the tmp report.
    # First publish a completed window. Keep the origin row when losing the
    # decision, and in the inverse case keep the decision but lose its origin.
    cfg, sha = pe.load_config()
    cfg = dict(cfg, periods=dict(cfg["periods"], forward_enabled=True))
    monkeypatch.setattr(pe, "load_config", lambda: (cfg, sha))
    monkeypatch.setattr(pe.Calendar, "from_config", lambda cfg: q.cal)
    monkeypatch.setenv("TFB_PORTFOLIO_EVIDENCE", "on")
    tables = {}
    errors = []
    feed = q.tp.Archive(q.cal.sessions(pe.SINCE, x.END), [])

    def query(session, project, location, sql, **kw):
        for name, rows in tables.items():
            if f".{name}`" in sql:
                return [dict(r) for r in rows]
        try:
            return feed.query(sql)
        except AssertionError:
            errors.append(sql[:80])
            raise

    def load(s, p, d, loc, table, day, rows, run_id, **kw):
        tables.setdefault(table, []).extend(dict(r) for r in rows)
        return len(rows)

    monkeypatch.setattr(pe.cs, "query_all", query)
    monkeypatch.setattr(pe.cs, "table_present", lambda s, p, d, t: t in tables)
    monkeypatch.setattr(pe.asd, "ensure_table", lambda s, p, d, t, **kw: tables.setdefault(t, []))
    monkeypatch.setattr(pe.asd, "load", load)

    def invoke(day):
        return pe.main(["--out", str(tmp_path / (day + ".json")), "--write"],
                       session=object(), now_fn=lambda: q.cal.close_at(day) + x.HOUR)

    assert invoke(x.END) == 0
    decision, = tables[pe.T_DECISIONS]
    origin, = tables[pe.T_RUNS]
    audit = json.loads(origin["report"])["periods"]["forward"]["audit"]
    assert audit["decision_recorded_at"] == decision["recorded_on"]
    assert decision["recorded_run"] == origin["run"]
    if fault == "empty":
        tables[pe.T_DECISIONS] = []
    elif fault == "missing_table":
        del tables[pe.T_DECISIONS]
    elif fault == "missing_origin":
        tables[pe.T_RUNS] = []
    count = len(tables[pe.T_RUNS])
    rc = invoke(LATER)
    assert not errors, "adapt only the archive query fixture for additional receipt SQL"
    if fault == "none":
        assert rc == 0 and tables[pe.T_DECISIONS] == [decision]
    else:
        assert rc != 0, "a broken decision/origin pair cannot authorize another report"
        assert len(tables[pe.T_RUNS]) == count


def _base(res):
    return res["periods"]["forward"]["sims"]["c3"]["base"]


@pytest.mark.parametrize("missing", [12, 13, 14])
def test_disputed_validity_on_return_from_a_halt(missing):
    forms, back, sim = v._halted(missing=missing)
    assert (back in {e for _, e in forms}) is (missing == 13)
    assert sim["flags"]["restored"] == 1
    assert {"date": back, "symbol": "ZQA.US", "kind": "holding", "basis": "discrepancy"} in sim["ca_events"]


@pytest.mark.parametrize("revised", [None, 11.1])
def test_early_execution_restoration_preserves_its_veto(revised):
    day = "2027-02-01"
    assert day in {e for _, e in q.FORMS} and day < q.EXIT

    def edit(a):
        a[2] = [r for r in a[2] if not (r["symbol"] == q.CODE and q.ENTRY < r["date"] < day)]

    def wealth(res):
        return next(r["wealth"] for r in _base(res)["daily"] if r["date"] == day)

    with _feed(edit):
        change = (day, {"open": revised})
        first = q._run(q.EARLY)
        other = q._run(q.EARLY, change=change)
        assert (wealth(first) != wealth(other)) is (revised is None)
        saved = x._save(first, q.EARLY)
        seen = q._run(q.OBSERVED, saved, change=change)
        assert wealth(seen) == wealth(first)
        prior = x._save(seen, q.OBSERVED, saved)
        final = x._report(q._run(x.END, q._at_cutoff(prior)))
    assert final["checks"]["corporate_actions_resolved"] is (revised is not None)
    assert x._good(final) is (revised is not None)


@pytest.mark.parametrize("change,veto", [
    (None, False), ({"adj_close": None}, False), ({"adj_close": 10.78}, True),
])
def test_missing_predecessor_is_not_a_revised_dividend(change, veto):
    pred = "2027-01-19"
    earlier = "2027-01-15"
    assert q.cal.sessions(earlier, x.ACTION) == [earlier, pred, x.ACTION]

    def edit(a):
        a[2] = [dict(r, close=10.0, adj_close=9.90)
                if (r["symbol"], r["date"]) == (q.CODE, earlier) else r for r in a[2]]

    with _feed(edit):
        first = q._run(q.EARLY, dividend=True)
        e, = [e for e in first["new_events"] if (e["symbol"], e["date"]) == (q.CODE, x.ACTION)]
        assert e["kind"] == "dividend" and e["gross"] == pytest.approx(0.11)
        saved = x._save(first, q.EARLY)
        mid = q._run(q.OBSERVED, saved, dividend=True, change=(pred, change) if change else None)
        assert x._holding(mid)["dividends"] == x._holding(first)["dividends"]
        events = [d for d in mid["new_disputes"] if (d["symbol"], d["date"], d["kind"]) ==
                  (q.CODE, x.ACTION, "event")]
        saved = x._save(mid, q.OBSERVED, saved)
        final = x._report(q._run(x.END, q._at_cutoff(saved, dividend=True), dividend=True))
    assert (bool(events), final["checks"]["corporate_actions_resolved"]) == (veto, not veto)


@pytest.mark.parametrize("reassigned", [False, True])
def test_revised_open_can_only_affect_an_eligible_issuer(reassigned):
    def edit(a):
        if reassigned:
            _reassign(a, {q.CODE}, q.FORM, q.ENTRY)

    with _feed(edit):
        first = q._run(q.EARLY, change=(q.ENTRY, {"open": None}))
        alternate = q._run(q.EARLY)
        assert (_base(first)["daily"] == _base(alternate)["daily"]) is reassigned
        saved = x._save(first, q.EARLY)
        mid = q._run(q.OBSERVED, saved)
        assert any(r["field"] == "open_valid" and r["date"] == q.ENTRY for r in mid["new_disputes"])
        saved = x._save(mid, q.OBSERVED, saved)
        final = x._report(q._run(x.END, q._at_cutoff(saved)))
    assert final["checks"]["corporate_actions_resolved"] is reassigned
    assert x._good(final) is reassigned

