"""tests/test_research_identity.py - research_identity 1.0.0 (step 3: which codes are one security).

Invented codes only (ZQ...): no real symbol, ISIN or holding appears here. Each test names the convention of
config/research_identity_v1.json, or ChatGPT's ruling of 17 Dec 2026, that it holds the script to.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import research_identity as ri  # noqa: E402
import research_reconcile as rr  # noqa: E402


def isin_of(base: str) -> str:
    """An invented ISIN with a correct ISO 6166 check digit."""
    for d in range(10):
        if ri.isin_valid(base + str(d)):
            return base + str(d)
    raise AssertionError("no check digit")


ISIN_A = isin_of("USZQ0000001")
ISIN_B = isin_of("USZQ0000002")


# --------------------------------------------------------------------------- I1 the config is the frozen one
def test_i1_the_config_is_frozen_and_checked():
    cfg, sha = ri.load_config()
    raw = (ROOT / "config" / "research_identity_v1.json").read_bytes()
    assert sha == hashlib.sha256(raw).hexdigest()
    assert cfg["authority"]["registry"]["sha256"] == rr.sha_file(rr.REGISTRY_PATH)
    assert cfg["version"] == "1.0.0" and cfg["frozen_on"] == "2026-12-17"
    bad = json.loads(raw)
    bad["evidence"]["agreement"]["rule"] = bad["evidence"]["agreement"]["rule"].replace("99%", "95%")
    with pytest.raises(RuntimeError, match="agreement rule"):
        ri.check_config(bad)
    bad = json.loads(raw)
    bad["evidence"]["split_match"]["factor_tolerance"] = 0.05
    with pytest.raises(RuntimeError, match="split matching"):
        ri.check_config(bad)
    bad = json.loads(raw)
    bad["authority"]["registry"]["sha256"] = "0" * 64
    with pytest.raises(RuntimeError, match="registry"):
        ri.check_config(bad)
    assert (ri.AGREE_LN, ri.MIN_SHARED, ri.WINDOW, ri.RECENT_SHARE, ri.ALL_SHARE) == (math.log(1.005), 20, 60, 0.99, 0.90)


# --------------------------------------------------------------------------- I2 attributes
def test_i2_isin_check_digit():
    for known in ("AU0000XVGZA3", "GB0002634946"):           # the standard's worked examples, not holdings
        assert ri.isin_valid(known)
        assert not ri.isin_valid(known[:-1] + str((int(known[-1]) + 5) % 10))
    assert ri.isin_valid(ISIN_A) and ri.isin_valid(ISIN_A.lower())
    wrong = ISIN_A[:-1] + str((int(ISIN_A[-1]) + 1) % 10)
    assert not ri.isin_valid(wrong)
    for bad in (None, "", "US123", ISIN_A + "0", "1S" + ISIN_A[2:]):
        assert not ri.isin_valid(bad)


@pytest.mark.parametrize("a,b,want", [
    ("Zq Holdings Inc", "ZQ HOLDINGS INC", "unknown"),            # no designation: not evidence (Q5)
    ("Zq Corp Class A", "Zq Corp Class A Common", "match"),
    ("Zq Corp Class A", "Zq Corp Class B", "conflict"),
    ("Zq Corp Class A", "Zq Corp", "conflict"),                   # a token on one name only
    ("Zq Acquisition Units", "Zq Acquisition Corp", "conflict"),
    ("Zq Pfd", "Zq Preferred Shares", "match"),                   # normalised
    ("Zq ADR", "Zq American Depositary Shares", "match"),
    ("Zq Warrants", "Zq WT", "match"),
    ("Zq Rights", "Zq RT", "match"),
    ("Zq Debenture", "Zq Bond", "match"),
    ("Zq Series B", "Zq Series B", "match"),
])
def test_i2_class_evidence_from_the_names(a, b, want):
    assert ri.class_status(a, b) == want


def test_i2_attributes_need_equal_currency_and_country():
    a = {"isin": ISIN_A, "name": "Zq Class A", "currency": "USD", "country": "USA"}
    assert ri.attributes(a, dict(a)) == {"isin_valid": True, "class": "match", "currency_equal": True, "country_equal": True}
    assert not ri.attributes(a, dict(a, currency="CAD"))["currency_equal"]
    assert not ri.attributes(dict(a, country=None), dict(a, country=None))["country_equal"]   # missing is not a match
    assert not ri.attributes(a, dict(a, isin=ISIN_B))["isin_valid"]


# --------------------------------------------------------------------------- I3 agreement and verdicts (Q6)
def ev(n, agree=None, recent=None, **kw):
    agree = n if agree is None else agree
    recent = min(60, n) if recent is None else recent
    return dict({"n": n, "agree": agree, "agree_recent": recent}, **kw)


GOOD = {"isin_valid": True, "class": "match", "currency_equal": True, "country_equal": True}


def test_i3_the_agreement_windows():
    assert ri.agreement(ev(0)) == "none"
    assert ri.agreement(ev(19)) == "insufficient"
    assert ri.agreement(ev(20)) == "met"
    assert ri.agreement(ev(1000, agree=900, recent=60)) == "met"            # 90% over all, unanimous recently
    assert ri.agreement(ev(1000, agree=899, recent=60)) == "below"
    assert ri.agreement(ev(1000, agree=990, recent=59)) == "review_band"     # 59 of 60 < 99%
    assert ri.agreement(ev(30, agree=30, recent=30)) == "met"                # the window is min(60, N)
    assert ri.agreement(ev(30, agree=29, recent=29)) == "review_band"


@pytest.mark.parametrize("attrs,e,want", [
    (GOOD, ev(500), "linked"),
    (dict(GOOD, **{"class": "unknown"}), ev(500), "review"),                # Q5: unknown class never links
    (dict(GOOD, **{"class": "conflict"}), ev(500), "conflict"),
    (dict(GOOD, isin_valid=False), ev(500), "review"),
    (dict(GOOD, currency_equal=False), ev(500), "conflict"),
    (dict(GOOD, country_equal=False), ev(500), "conflict"),
    (GOOD, ev(0), "unproven"),                                                # a gap proves nothing
    (dict(GOOD, **{"class": "conflict"}), ev(0), "unproven"),
    (GOOD, ev(19), "insufficient"),
    (GOOD, ev(1000, agree=899), "conflict"),
    (GOOD, ev(1000, agree=995, recent=58), "review"),
])
def test_i3_verdicts(attrs, e, want):
    assert ri.verdict(attrs, e)[0] == want


def test_i3_agreement_alone_never_links():
    """Price agreement is supporting evidence only: perfect agreement with class unknown is review."""
    v, rule = ri.verdict(dict(GOOD, **{"class": "unknown"}), ev(5000))
    assert v == "review" and "class unknown" in rule


# --------------------------------------------------------------------------- I4 quarantine propagation (Q1, Q7)
def P(a, b, v):
    return {"symbol_a": min(a, b), "symbol_b": max(a, b), "verdict": v}


def test_i4_propagation():
    codes = ["ZQA.US", "ZQB.US", "ZQC.US", "ZQD.US", "ZQE.US", "ZQF.US", "ZQG.US", "ZQH.US", "ZQI.US"]
    pairs = [P("ZQA.US", "ZQB.US", "linked"), P("ZQB.US", "ZQC.US", "conflict"),    # A=B, B!C: all three
             P("ZQD.US", "ZQE.US", "review"),                                         # an isolated unresolved pair
             P("ZQF.US", "ZQG.US", "linked"),                                         # clean: linked
             P("ZQH.US", "ZQI.US", "unproven")]                                       # quarantines nothing
    status, root = ri.resolve(codes, pairs)
    assert [status[c] for c in codes] == ["quarantined"] * 5 + ["linked", "linked", "single", "single"]
    tri = [P("ZQA.US", "ZQB.US", "linked"), P("ZQB.US", "ZQC.US", "linked"), P("ZQA.US", "ZQC.US", "conflict")]
    status, _ = ri.resolve(["ZQA.US", "ZQB.US", "ZQC.US"], tri)                     # A=B, B=C, A!=C
    assert set(status.values()) == {"quarantined"}
    spread = [P("ZQA.US", "ZQB.US", "linked"), P("ZQB.US", "ZQC.US", "linked"), P("ZQC.US", "ZQD.US", "insufficient")]
    status, _ = ri.resolve(["ZQA.US", "ZQB.US", "ZQC.US", "ZQD.US"], spread)        # spreads along linked edges
    assert set(status.values()) == {"quarantined"}


# --------------------------------------------------------------------------- I5 corporate actions and the canonical code
def series(closes, adjs, start=dt.date(2024, 1, 1)):
    out, d = [], start
    for c, a in zip(closes, adjs):
        while d.weekday() >= 5:
            d += dt.timedelta(days=1)
        out.append({"date": d.isoformat(), "close": c, "adj_close": a})
        d += dt.timedelta(days=1)
    return out


def test_i5_a_split_with_a_distribution_is_matched():
    """ChatGPT's example: 2-for-1 with closes 100 and 52 and the adjusted close up 4%: implied factor 2."""
    rows = series([100.0] * 10 + [52.0] * 10, [50.0] * 10 + [52.0] * 10)
    day = rows[10]["date"]
    assert ri.match_events(rows, [{"date": day, "new_shares": 2, "old_shares": 1}]) == (1, 1, 0)
    late = rows[12]["date"]                                                   # the provider's date two sessions late
    assert ri.match_events(rows, [{"date": late, "new_shares": 2, "old_shares": 1}]) == (1, 1, 0)
    far = rows[15]["date"]                                                    # five sessions away: not located
    assert ri.match_events(rows, [{"date": far, "new_shares": 2, "old_shares": 1}]) == (1, 0, 1)
    assert ri.match_events(rows, []) == (0, 0, 1)                             # the jump without an event
    assert ri.match_events(rows, [{"date": day, "new_shares": 3, "old_shares": 1}]) == (1, 0, 0)   # wrong factor


def test_i5_canonical_order():
    a = {"symbol": "ZQA.US", "split_evidence": "unknown"}
    b = {"symbol": "ZQB.US", "split_evidence": "accepted", "events": 1, "matched": 1, "unexplained": 0}
    c = {"symbol": "ZQC.US", "split_evidence": "accepted", "events": 0, "matched": 0, "unexplained": 0, "first": "1990-01-02"}
    assert ri.canonical([a, b]) == "ZQB.US"                                   # consistency before the alphabet
    assert ri.canonical([b, c]) == "ZQB.US"                                   # never the longest history
    assert ri.canonical([a, dict(a, symbol="ZQ0.US")]) == "ZQ0.US"
    assert not ri.consistency(dict(b, unexplained=1)) and not ri.consistency(dict(b, matched=0))
    assert not ri.consistency(dict(b, split_evidence="unknown"))              # missing evidence proves nothing


# --------------------------------------------------------------------------- I6 bridges, ids and episodes
def test_i6_the_adjustment_bridge():
    assert ri.bridge({"n": 100, "sd_adj": 0.0005, "median_adj": 1.25, "adj_missing": 0}) == 1.25
    assert ri.bridge({"n": 100, "sd_adj": 0.002, "median_adj": 1.25, "adj_missing": 0}) is None
    assert ri.bridge({"n": 100, "sd_adj": 0.0, "median_adj": 1.0, "adj_missing": 1}) is None
    assert ri.bridge({"n": 10, "sd_adj": 0.0, "median_adj": 1.0, "adj_missing": 0}) is None


def N(sym, first="2020-01-02", last="2026-12-16", isin=ISIN_A, **kw):
    return dict({"symbol": sym, "isin": isin, "first": first, "last": last, "split_evidence": "unknown"}, **kw)


def test_i6_episodes():
    names = [N("ZQA.US", first="2018-01-02"), N("ZQB.US"), N("ZQC.US", isin=ISIN_B), N("ZQD.US", isin=ISIN_B),
             N("ZQE.US", isin=None, first=None, last=None)]
    pairs = [dict(P("ZQA.US", "ZQB.US", "linked"), bridge=2.0), P("ZQC.US", "ZQD.US", "conflict")]
    eps = {e["symbol"]: e for e in ri.episodes(names, pairs, {})}
    assert eps["ZQA.US"]["security_id"] == eps["ZQB.US"]["security_id"] == ri.security_id(ISIN_A, "ZQA.US", "2018-01-02")
    assert (eps["ZQA.US"]["role"], eps["ZQB.US"]["role"]) == ("canonical", "duplicate")
    assert eps["ZQB.US"]["combined"] is True and eps["ZQB.US"]["bridge"] == 0.5       # canonical / duplicate
    assert eps["ZQC.US"]["status"] == eps["ZQD.US"]["status"] == "quarantined"
    assert eps["ZQC.US"]["security_id"] != eps["ZQD.US"]["security_id"] and eps["ZQC.US"]["role"] == "sole"
    assert eps["ZQE.US"]["security_id"] == ri.security_id(None, "ZQE.US", None) and eps["ZQE.US"]["status"] == "single"
    assert all(re.fullmatch(r"RS[0-9a-f]{16}", e["security_id"]) for e in eps.values())
    flipped = [dict(n, split_evidence="accepted", events=0, matched=0, unexplained=0) if n["symbol"] == "ZQB.US" else n
               for n in names]                                               # B consistent: B is canonical
    eps2 = {e["symbol"]: e for e in ri.episodes(flipped, pairs, {})}
    assert (eps2["ZQA.US"]["role"], eps2["ZQB.US"]["role"]) == ("duplicate", "canonical")
    assert eps2["ZQA.US"]["bridge"] == 2.0                                   # adj_B / adj_A as stored
    unbridged = {e["symbol"]: e for e in ri.episodes(names, [P("ZQA.US", "ZQB.US", "linked")], {})}
    assert unbridged["ZQB.US"]["combined"] is False and unbridged["ZQB.US"]["bridge"] is None


def test_i6_prior_assignments_are_kept():
    names = [N("ZQA.US"), N("ZQB.US")]
    pairs = [P("ZQA.US", "ZQB.US", "linked")]
    prior = {"ZQB.US": "RS00000000000000bb"}
    eps = {e["symbol"]: e for e in ri.episodes(names, pairs, prior)}
    assert eps["ZQA.US"]["security_id"] == eps["ZQB.US"]["security_id"] == "RS00000000000000bb"
    assert eps["ZQA.US"]["prior_security_id"] is None and eps["ZQB.US"]["prior_security_id"] is None
    single = {e["symbol"]: e for e in ri.episodes([N("ZQA.US")], [], {"ZQA.US": "RS00000000000000aa"})}
    assert single["ZQA.US"]["security_id"] == "RS00000000000000aa"
    moved = {e["symbol"]: e for e in ri.episodes(names, pairs, {"ZQA.US": "RS0000000000000001", "ZQB.US": "RS0000000000000002"})}
    assert moved["ZQB.US"]["security_id"] == "RS0000000000000001" and moved["ZQB.US"]["prior_security_id"] == "RS0000000000000002"


# --------------------------------------------------------------------------- I7 the whole run against a fake archive
LIST = "rl-20261217T072551Z-0000abcd"


class Archive:
    """Answers each query by what it asks for; records writes."""

    def __init__(self, names, pairs, splits=(), events=(), rows=(), digest_now="d1", digest_then="d1",
                 blocks="isin_groups_unlinked", tables=("research_reconciliations", ri.REF_FETCHES, ri.SPLIT_EVENTS)):
        self.names, self.pairs, self.splits, self.events, self.rows = names, pairs, list(splits), list(events), list(rows)
        self.digest_now, self.digest_then, self.blocks, self.tables = digest_now, digest_then, blocks, set(tables)
        self.sql, self.loads, self.ensured, self.prior = [], [], [], []

    def query(self, sql):
        self.sql.append(sql)
        if "CURRENT_TIMESTAMP()" in sql:
            return [{"at": "2026-12-18 06:40:00.000000+00"}]
        if "FROM `p.d.research_reconciliations`" in sql:
            return [{"reconciled_at": "2026-12-18 05:50:00", "snapshot_at": "2026-12-18 05:48:00.000000+00",
                     "list_id": LIST, "blocks": self.blocks, "report_sha256": "r" * 64}]
        if "STRING_AGG(CONCAT(acc.symbol, ' ', acc.f.fetch_id)" in sql:
            then = "2026-12-18 05:48:00.000000+00" in sql
            return [{"n": len(self.names), "digest": self.digest_then if then else self.digest_now}]
        if "sf.part = 'splits'" in sql and "by_status" in sql:
            return [{"n": len(self.splits), "digest": "s" * 64, "by_status": json.dumps([{"s": "ok", "c": len(self.splits)}])}]
        if "TO_JSON_STRING(STRUCT(" in sql or "CONCAT(symbol, ' ', security_id" in sql:
            return [{"n": len(self.prior), "digest": hashlib.sha256(b"").hexdigest()}]
        if "ARRAY_AGG(security_id ORDER BY decided_at DESC" in sql:
            return [dict(r) for r in self.prior]
        if "stored_dollar_volume" in sql:
            return [dict(n) for n in self.names]
        if "median_adj" in sql:
            return [dict(p) for p in self.pairs]
        if "split_fetch" in sql:
            return [dict(s) for s in self.splits]
        if "ev.new_shares" in sql:
            return [dict(e) for e in self.events]
        if "SELECT symbol, CAST(date AS STRING) AS date, close, adj_close FROM b" in sql:
            return [dict(r) for r in self.rows]
        raise AssertionError("an unexpected query: " + sql[:120])

    def present(self, table):
        return table in self.tables


def name_row(sym, isin=ISIN_A, name="Zq Class A", first="2020-01-02", valid=1500, dv=1e9):
    return {"symbol": sym, "isin": isin, "name": name, "sec_type": "Common Stock", "currency": "USD", "country": "USA",
            "delisted": False, "first": first, "last": "2026-12-16", "valid": valid, "stored_dollar_volume": dv,
            "bars_at": "2026-12-17T07:30:00.000000Z"}


def pair_row(a, b, isin=ISIN_A, n=1500, agree=None, recent=60, sd_adj=0.0, median_adj=1.0):
    return {"isin": isin, "symbol_a": a, "symbol_b": b, "n": n, "agree": n if agree is None else agree,
            "agree_recent": recent, "median_log_ratio": 0.0, "sd_log_ratio": 0.0, "median_adj": median_adj,
            "sd_adj": sd_adj, "adj_missing": 0, "volume_agree": n}


def world():
    names = [name_row("ZQA.US"), name_row("ZQB.US", first="2023-05-01"),                       # linked
             name_row("ZQC.US", isin=ISIN_B, name="Zq Two Inc"), name_row("ZQD.US", isin=ISIN_B, name="Zq Two Inc"),   # review
             name_row("ZQE.US", isin=None, name="Zq Solo")]
    pairs = [pair_row("ZQA.US", "ZQB.US"), pair_row("ZQC.US", "ZQD.US", isin=ISIN_B)]
    splits = [{"symbol": s, "split_fetch": "sp-" + s, "split_status": "ok", "accepted": True} for s in ("ZQA.US", "ZQB.US")] + \
             [{"symbol": s, "split_fetch": None, "split_status": None, "accepted": None} for s in ("ZQC.US", "ZQD.US")]
    return Archive(names, pairs, splits=splits)


def run(monkeypatch, arc, tmp_path, *args):
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("TFB_BQ_DATASET", "d")
    monkeypatch.setattr(ri.cs, "query_all", lambda session, project, location, sql, label=None: arc.query(sql))
    monkeypatch.setattr(ri.cs, "table_present", lambda session, project, dataset, table: arc.present(table))
    monkeypatch.setattr(ri.asd, "ensure_table", lambda *a, **k: arc.ensured.append(a[3]) or False)
    monkeypatch.setattr(ri.asd, "load", lambda s, p, d, loc, table, day, rows, run_id, **k: arc.loads.append((table, rows)) or len(rows))
    out = tmp_path / "r.json"
    rc = ri.main(["--out", str(out), *args], session=object(),
                 now_fn=lambda: dt.datetime(2026, 12, 18, 6, 41, tzinfo=dt.timezone.utc))
    return rc, (json.loads(out.read_text()) if out.exists() else None)


def test_i7_the_run_decides_writes_in_order_and_prints_counts_only(monkeypatch, tmp_path, capsys):
    arc = world()
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    err = capsys.readouterr().err
    assert rc == 0, err
    assert rep["verdicts"] == {"linked": 1, "review": 1, "insufficient": 0, "unproven": 0, "conflict": 0}
    assert rep["status"] == {"linked": 2, "single": 1, "quarantined": 2} and rep["securities"] == 4
    assert rep["quarantine_impact"]["names"] == 2 and rep["quarantine_impact"]["names_in_review"] == 2
    assert rep["complete"] is True and rep["clear"] is False
    assert [t for t, _ in arc.loads] == [ri.TABLE_LINKS, ri.TABLE_EPISODES, ri.TABLE_RUNS]     # the run row last
    run_row = arc.loads[-1][1][0]
    bound = json.loads(run_row["bound"])
    assert bound["list_id"] == LIST and bound["accepted_bars"] == {"n": 5, "digest": "d1"}
    assert bound["reconcile"]["report_sha256"] == "r" * 64 and bound["split_outcomes"]["n"] == 4
    assert run_row["report_sha256"] == hashlib.sha256(run_row["report"].encode()).hexdigest()
    assert not re.search(r"ZQ[A-Z]\.US|USZQ", err + json.dumps(rep) + run_row["report"])          # counts only
    links = arc.loads[0][1]
    assert {(r["symbol_a"], r["verdict"]) for r in links} == {("ZQA.US", "linked"), ("ZQC.US", "review")}
    assert all(r["identity_run"] == run_row["identity_run"] for _, rows in arc.loads for r in rows)


def test_i7_inputs_changed_since_the_reconciliation_publish_nothing(monkeypatch, tmp_path, capsys):
    arc = world()
    arc.digest_then = "d0"
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 1 and rep is None and arc.loads == []
    assert "changed since the reconciliation" in capsys.readouterr().err


def test_i7_an_integrity_block_or_a_missing_input_publishes_nothing(monkeypatch, tmp_path, capsys):
    arc = world()
    arc.blocks = "integrity,isin_groups_unlinked"
    assert run(monkeypatch, arc, tmp_path, "--write")[0] == 1 and arc.loads == []
    assert "integrity issues" in capsys.readouterr().err
    arc = world()
    arc.tables.discard(ri.SPLIT_EVENTS)
    assert run(monkeypatch, arc, tmp_path, "--write")[0] == 1 and arc.loads == []
    assert "not there yet" in capsys.readouterr().err


def test_i7_without_write_nothing_is_recorded_and_the_switch_reads_nothing(monkeypatch, tmp_path):
    arc = world()
    rc, rep = run(monkeypatch, arc, tmp_path)
    assert rc == 0 and rep["names"] == 5 and arc.loads == []
    monkeypatch.setenv("TFB_RESEARCH_IDENTITY", "off")
    arc = world()
    assert run(monkeypatch, arc, tmp_path)[0] == 0 and arc.sql == []


def test_i7_every_read_is_at_the_snapshot(monkeypatch, tmp_path):
    arc = world()
    run(monkeypatch, arc, tmp_path)
    for sql in arc.sql[1:]:
        for table in re.findall(r"`p\.d\.([a-z_]+)`", sql):
            assert re.search(r"`p\.d\.%s` AS \w+ FOR SYSTEM_TIME AS OF TIMESTAMP '" % table, sql), (table, sql[:200])


def test_i7_check_report_refuses_parts_that_disagree():
    arc = world()
    t, bound = ri.bind_inputs(arc.query, "p", "d", arc.present)
    pairs, eps, rep = ri.decide(t, bound, arc.query, [])
    ri.check_report(rep, pairs, eps)
    with pytest.raises(RuntimeError, match="two episodes"):
        ri.check_report(dict(rep, names=rep["names"] + 1, status=dict(rep["status"], single=rep["status"]["single"] + 1)),
                        pairs, eps + [eps[0]])
    mixed = [dict(e, status="linked") if e["symbol"] == "ZQA.US" else e for e in eps]
    mixed = [dict(e, status="single") if e["symbol"] == "ZQB.US" else e for e in mixed]
    with pytest.raises(RuntimeError, match="mixes statuses"):
        ri.check_report(rep, pairs, mixed)


# --------------------------------------------------------------------------- I8 the workflow and the wiring
def test_i8_workflow_ci_and_pin():
    wf = (ROOT / ".github" / "workflows" / "research_identity.yml").read_text(encoding="utf-8")
    assert 'cron: "37 6 18-31 12 *"' in wf and 'cron: "37 4 1 1 *"' in wf
    assert "python scripts/research_identity.py" in wf and "TFB_RESEARCH_IDENTITY: ${{ vars.TFB_RESEARCH_IDENTITY || 'on' }}" in wf
    assert "persist-credentials: false" in wf and "contents: read" in wf
    assert '"$(date -u +%Y)" != "2026" && "$(date -u +%F)" != "2027-01-01"' in wf
    assert not re.search(r"\b[A-Z]{1,5}\.US\b", wf)
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_research_identity.py \\") == 1
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("research_identity", "1.0.0", "research identity")' in pins
    assert ri.__version__ == "1.0.0"


# --------------------------------------------------------------------------- I9 Codex's review of #1277 (17 Dec)
def test_i9_a_split_identity_gives_each_code_its_own_id():
    """Two codes that shared an id and now conflict must not keep one id as two quarantined securities."""
    names = [N("ZQA.US"), N("ZQB.US")]
    old = "RS00000000000000ab"
    eps = {e["symbol"]: e for e in ri.episodes(names, [P("ZQA.US", "ZQB.US", "conflict")], {"ZQA.US": old, "ZQB.US": old})}
    assert eps["ZQA.US"]["security_id"] != eps["ZQB.US"]["security_id"]
    assert eps["ZQA.US"]["prior_security_id"] == eps["ZQB.US"]["prior_security_id"] == old
    rep = ri.make_report({n["symbol"]: n for n in names}, [dict(P("ZQA.US", "ZQB.US", "conflict"), isin=ISIN_A,
                         evidence={"attributes": {"class": "match"}})], list(eps.values()))
    assert rep["securities"] == 2
    # a linked pair keeps its shared id; a code that left a linked pair does not carry it away
    kept = {e["symbol"]: e for e in ri.episodes(names, [P("ZQA.US", "ZQB.US", "linked")], {"ZQA.US": old, "ZQB.US": old})}
    assert kept["ZQA.US"]["security_id"] == kept["ZQB.US"]["security_id"] == old
    three = names + [N("ZQC.US")]
    moved = {e["symbol"]: e for e in ri.episodes(three, [P("ZQA.US", "ZQB.US", "linked")],
                                                 {"ZQA.US": old, "ZQB.US": old, "ZQC.US": old})}
    assert moved["ZQC.US"]["security_id"] != old and moved["ZQC.US"]["prior_security_id"] == old
    assert moved["ZQA.US"]["security_id"] != old                     # the id now spans codes outside the pair


def test_i9_check_report_refuses_a_shared_sole_id():
    names = [N("ZQA.US"), N("ZQB.US")]
    eps = ri.episodes(names, [P("ZQA.US", "ZQB.US", "conflict")], {})
    pairs = [dict(P("ZQA.US", "ZQB.US", "conflict"), isin=ISIN_A, evidence={"attributes": {"class": "match"}})]
    rep = ri.make_report({n["symbol"]: n for n in names}, pairs, eps)
    ri.check_report(rep, pairs, eps)
    shared = [dict(e, security_id=eps[0]["security_id"]) for e in eps]
    with pytest.raises(RuntimeError, match="shared by another code"):
        ri.check_report(rep, pairs, shared)


def test_i9_prior_assignments_come_from_published_runs_only(monkeypatch, tmp_path):
    t = rr.Tables("p", "d", "2026-12-18 06:40:00.000000+00")
    for sql in (ri.sql_prior(t), ri.sql_prior_digest(t)):
        assert " JOIN `p.d.research_identity_runs` AS ru FOR SYSTEM_TIME AS OF" in sql and "LEFT JOIN" not in sql
        assert "ru.identity_run = ep.identity_run" in sql
    arc = world()                                                  # episodes there, no run table: no prior is read
    arc.tables.add(ri.TABLE_EPISODES)
    run(monkeypatch, arc, tmp_path)
    assert not any("FROM pub" in q for q in arc.sql)
    arc = world()
    arc.tables.update({ri.TABLE_EPISODES, ri.TABLE_RUNS})
    arc.prior = [{"symbol": "ZQA.US", "security_id": "RS00000000000000aa"}]
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    eps = {e["symbol"]: e for e in arc.loads[1][1]}
    assert rc == 0 and eps["ZQA.US"]["security_id"] == eps["ZQB.US"]["security_id"] == "RS00000000000000aa"
    assert json.loads(arc.loads[-1][1][0]["bound"])["prior_assignments"]["n"] == 1
