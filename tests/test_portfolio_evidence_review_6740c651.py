"""PR 1315 at 6740c651. Synthetic portfolio evidence only. No live I/O.

Install beside the previous reviews. The writer adapter models run-scoped
reads of the owner tables through cs.query_all. If the read API changes,
adapt that adapter only, preserving the faults and assertions.
"""
from __future__ import annotations

import copy
import re
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_portfolio_evidence_review_e28b567d as x  # noqa: E402

pe = x.pe


def _save(res, run, day):
    stamp = x.tp.iso(x.tp.CAL.close_at(day) + x.dt.timedelta(hours=2))
    return pe.freeze_rows(res, run, stamp, "pre_open_snapshot")


def _append(prior, batch):
    return {key: prior[key] + rows for key, rows in batch.items()}


def _only_ownership(saved):
    # Interruption just after the ownership receipt, before members.
    return {k: v if k in ("owners", "owner_receipts") else [] for k, v in saved.items()}


def _change_stream(monkeypatch, *, omit=None, benchmark=False):
    days, calls = x.t._world()
    calls = [r for r in calls if r["symbol"] != omit]
    if benchmark:
        calls = [dict(r, symbol=pe.SPY, record_id=r["record_id"].replace(x.A, pe.SPY))
                 if r["symbol"] == x.A else r for r in calls]
    monkeypatch.setattr(x.t, "_world", lambda: (days, calls))


@pytest.mark.parametrize("benchmark", [False, True], ids=["ordinary", "benchmark-call"])
def test_an_actual_recommendation_always_has_a_replayable_owner(monkeypatch, benchmark):
    _change_stream(monkeypatch, benchmark=benchmark)
    first = x._run(continuous_prices=True)
    saved = x._save(first)
    symbol = pe.SPY if benchmark else x.A
    assert any(m["symbol"] == symbol for m in saved["members"])
    second = x._run(continuous_prices=True, saved=saved)
    assert second["new_owners"] == [] and not second["new_frozen"]
    assert x._path(second) == pytest.approx(x._path(first))


@pytest.mark.parametrize("drop", [False, True], ids=["same-calls", "code-no-longer-listed"])
def test_retry_after_receipt_preserves_coverage_of_prior_codes(monkeypatch, drop):
    prior = _only_ownership(x._save(x._run(continuous_prices=True)))
    if drop:
        _change_stream(monkeypatch, omit=x.A)
    retry = x._run(end=x.END, saved=prior, continuous_prices=True)
    combined = _append(prior, _save(retry, "pe-retry", x.END))
    third = x._run(end=x.END, saved=combined, continuous_prices=True)
    assert not third["new_owners"]
    assert any(o["symbol"] == x.A and o["date"] == x.END for o in combined["owners"])
    if drop:
        assert not any(m["symbol"] == x.A for m in combined["members"])


@pytest.mark.parametrize("shorter", [False, True], ids=["extension", "calendar-retreated"])
def test_new_code_must_not_create_a_gap_when_calendar_retreats(monkeypatch, shorter):
    with monkeypatch.context() as m:
        _change_stream(m, omit=x.A)
        prior = _only_ownership(x._save(x._run(continuous_prices=True)))
    day = "2027-01-27" if shorter else x.END
    try:
        retry = x._run(end=day, saved=prior, continuous_prices=True)
    except pe.Stop as exc:
        assert shorter
        assert re.search(r"calendar|session|cover|own|interval|date|frozen|retreat", str(exc), re.I)
        return
    combined = _append(prior, _save(retry, "pe-retry", day))
    # A successful append must remain readable when the calendar recovers.
    x._run(end=x.END, saved=combined, continuous_prices=True)


@pytest.mark.parametrize("wrong", [False, True])
def test_distinct_code_count_on_receipt_is_checked(wrong):
    saved = x._save(x._run())
    receipt = saved["owner_receipts"][0]
    receipt.update(codes=str(int(receipt["codes"]) + int(wrong)), owners=str(receipt["owners"]))
    if wrong:
        with pytest.raises(pe.Stop):
            x._run(saved=saved)
    else:
        assert not x._run(saved=saved)["new_owners"]


@pytest.mark.parametrize("fault", ["clean", "owner_missing", "owner_changed", "receipt_missing",
                                   "receipt_doubled", "receipt_codes", "receipt_digest", "read_failed"])
def test_written_ownership_verified_before_dependent_publication(monkeypatch, fault):
    result = x._run(continuous_prices=True)
    store = {}
    ownership = {pe.T_OWNERS, pe.T_OWNER_RUNS}

    def load(session, project, dataset, location, table, day, rows, *args, **kwargs):
        saved = copy.deepcopy(rows)
        store[table] = saved
        if table == pe.T_OWNERS:
            if fault == "owner_missing":
                saved.pop()
            elif fault == "owner_changed":
                saved[0]["issuer"] = "other-issuer"
        if table == pe.T_OWNER_RUNS:
            if fault == "receipt_missing":
                saved.clear()
            elif fault == "receipt_doubled":
                saved.append(copy.deepcopy(saved[0]))
            elif fault == "receipt_codes":
                saved[0]["codes"] += 1
            elif fault == "receipt_digest":
                saved[0]["owners_sha256"] = "0" * 64
        # The fake job reports a successful load. Stored evidence is what matters.
        return len(rows)

    def query(session, project, location, sql, **kwargs):
        if fault == "read_failed":
            raise RuntimeError("simulated ownership read failed")
        for table in (pe.T_OWNER_RUNS, pe.T_OWNERS):
            if f".{table}`" in sql:
                rows = copy.deepcopy(store.get(table, []))
                for row in rows:
                    for key in ("codes", "owners"):
                        if key in row:
                            row[key] = str(row[key])
                return rows
        raise AssertionError("adapt the offline reader to the new query")

    monkeypatch.setattr(pe.asd, "ensure_table", lambda *a, **kw: False)
    monkeypatch.setattr(pe.asd, "load", load)
    monkeypatch.setattr(pe.cs, "query_all", query)
    monkeypatch.setattr(pe.rh, "_env", lambda *a, **kw: "offline")
    try:
        pe.write(object(), "p", "d", "us", result, "{}", {}, x.t.NOW, pe.CONFIG_SHA256, "pre_open_snapshot")
    except (pe.Stop, RuntimeError) as exc:
        assert fault != "clean"
        assert re.search(r"own|receipt|evidence|frozen|read|publication|digest|batch", str(exc), re.I)
        assert store and set(store) <= ownership
        return
    assert fault == "clean", "unverified ownership reached dependent publication"
    assert ownership <= set(store) and pe.T_MEMBERS in store and pe.T_RUNS in store
