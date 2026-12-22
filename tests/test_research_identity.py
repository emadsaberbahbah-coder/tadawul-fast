"""tests/test_research_identity.py - research_identity 1.0.3 (step 3: which codes are one security).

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
def test_i1_altered_conventions_never_load(tmp_path):
    """ChatGPT, 17 Dec: altered conventions passed I1. The script pins the file's literal digest."""
    raw = (ROOT / "config" / "research_identity_v1.json").read_text(encoding="utf-8")
    for change in (raw.replace("<= 0.001", "<= 0.01"), raw.replace('"version": "1.0.2"', '"version": "1.0.3"'), raw + " "):
        f = tmp_path / "c.json"
        f.write_text(change, encoding="utf-8")
        with pytest.raises(ri.Stop, match="not the frozen version"):
            ri.load_config(f)
    assert re.search(r'CONFIG_SHA256 = "[0-9a-f]{64}"', (ROOT / "scripts" / "research_identity.py").read_text())


def test_i1_the_config_is_frozen_and_checked():
    cfg, sha = ri.load_config()
    raw = (ROOT / "config" / "research_identity_v1.json").read_bytes()
    assert sha == hashlib.sha256(raw).hexdigest()
    assert cfg["authority"]["registry"]["sha256"] == rr.sha_file(rr.REGISTRY_PATH)
    assert cfg["version"] == "1.0.2" and cfg["frozen_on"] == "2026-12-17" and sha == ri.CONFIG_SHA256
    assert [a["version"] for a in cfg["amendments"]] == ["1.0.1", "1.0.2"]
    assert cfg["amendments"][0]["replaces_sha256"].startswith("2c6c75a7")
    assert cfg["amendments"][-1]["replaces_sha256"].startswith("72e285f2")          # 1.0.1, as merged in #1277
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


def weekdays(start=dt.date(2023, 1, 2), n=600):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += dt.timedelta(days=1)
    return out


SESS = weekdays()


def test_i5_a_split_with_a_distribution_is_matched():
    """ChatGPT's example: 2-for-1 with closes 100 and 52 and the adjusted close up 4%: implied factor 2."""
    rows = series([100.0] * 10 + [52.0] * 10, [50.0] * 10 + [52.0] * 10)
    day = rows[10]["date"]
    assert ri.match_events(rows, [{"date": day, "new_shares": 2, "old_shares": 1}], SESS) == (1, 1, 0)
    late = rows[12]["date"]                                                   # the provider's date two sessions late
    assert ri.match_events(rows, [{"date": late, "new_shares": 2, "old_shares": 1}], SESS) == (1, 1, 0)
    far = rows[15]["date"]                                                    # five sessions away: not located
    assert ri.match_events(rows, [{"date": far, "new_shares": 2, "old_shares": 1}], SESS) == (1, 0, 1)
    assert ri.match_events(rows, [], SESS) == (0, 0, 1)                       # the jump without an event
    assert ri.match_events(rows, [{"date": day, "new_shares": 3, "old_shares": 1}], SESS) == (1, 0, 1)   # wrong factor


def test_i5_the_window_counts_exchange_sessions_and_matching_is_one_to_one():
    """ChatGPT, 17 Dec: a January jump matched a July split across missing observations; two events matched one
    jump. The window now counts exchange sessions, and an event and a jump pair once."""
    jan = [{"date": "2024-01-0%d" % d, "close": c, "adj_close": a} for d, c, a in ((2, 100.0, 50.0), (3, 52.0, 52.0))]
    july = [{"date": "2024-07-01", "close": 52.0, "adj_close": 52.0}, {"date": "2024-07-02", "close": 52.0, "adj_close": 52.0}]
    rows = jan + july                                                         # no observation from January to July
    ev_july = [{"date": "2024-07-01", "new_shares": 2, "old_shares": 1}]
    assert ri.match_events(rows, ev_july, SESS) == (1, 0, 1)                  # not located: months of sessions apart
    rows = series([100.0] * 10 + [52.0] * 10, [50.0] * 10 + [52.0] * 10)
    two = [{"date": rows[10]["date"], "new_shares": 2, "old_shares": 1}, {"date": rows[11]["date"], "new_shares": 2, "old_shares": 1}]
    assert ri.match_events(rows, two, SESS) == (2, 1, 0)                      # one jump, two events: one match
    rows2 = series([100.0] * 5 + [52.0] * 5 + [27.04] * 5, [25.0] * 5 + [26.0] * 5 + [27.04] * 5)
    one = [{"date": rows2[5]["date"], "new_shares": 2, "old_shares": 1}]
    assert ri.match_events(rows2, one, SESS) == (1, 1, 1)                     # two jumps, one event: one unexplained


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
    good = {"n": 100, "sd_adj": 0.0005, "median_adj_ab": 0.8, "median_adj_ba": 1.25, "adj_missing": 0}
    assert ri.bridge(good) == {"ab": 0.8, "ba": 1.25}
    assert ri.bridge(dict(good, sd_adj=0.002)) is None
    assert ri.bridge(dict(good, adj_missing=1)) is None
    assert ri.bridge(dict(good, n=10)) is None
    assert ri.bridge(dict(good, median_adj_ba=None)) is None


def test_i6_the_bridge_median_is_exact():
    """ChatGPT, 17 Dec: approximate quantiles; the median is now the exact middle (or the mean of the two)."""
    sql = ri.sql_pairs(rr.Tables("p", "d", "2026-12-18 06:40:00.000000+00"), LIST)
    assert "APPROX_QUANTILES" not in sql and sql.count("DIV(ARRAY_LENGTH(") == 6
    assert "ARRAY_AGG(IF(la IS NULL, NULL, EXP(-la)) IGNORE NULLS ORDER BY EXP(-la)) AS abs_" in sql


def N(sym, first="2020-01-02", last="2026-12-16", isin=ISIN_A, **kw):
    return dict({"symbol": sym, "isin": isin, "first": first, "last": last, "split_evidence": "unknown"}, **kw)


def test_i6_episodes():
    names = [N("ZQA.US", first="2018-01-02"), N("ZQB.US"), N("ZQC.US", isin=ISIN_B), N("ZQD.US", isin=ISIN_B),
             N("ZQE.US", isin=None, first=None, last=None)]
    pairs = [dict(P("ZQA.US", "ZQB.US", "linked"), bridge={"ab": 0.5, "ba": 2.0}), P("ZQC.US", "ZQD.US", "conflict")]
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
    assert eps2["ZQA.US"]["bridge"] == 2.0                                   # canonical B / duplicate A: the 'ba' median
    unbridged = {e["symbol"]: e for e in ri.episodes(names, [P("ZQA.US", "ZQB.US", "linked")], {})}
    assert unbridged["ZQB.US"]["combined"] is False and unbridged["ZQB.US"]["bridge"] is None


def pri(sid, n, **kw):
    """A prior published episode of the name n, compatible unless kw changes it."""
    return dict({"security_id": sid, "isin": n.get("isin"), "valid_from": n.get("first"), "valid_to": n.get("last")}, **kw)


def test_i6_prior_assignments_are_kept():
    names = [N("ZQA.US"), N("ZQB.US")]
    pairs = [P("ZQA.US", "ZQB.US", "linked")]
    prior = {"ZQB.US": pri("RS00000000000000bb", names[1])}
    eps = {e["symbol"]: e for e in ri.episodes(names, pairs, prior)}
    assert eps["ZQA.US"]["security_id"] == eps["ZQB.US"]["security_id"] == "RS00000000000000bb"
    assert eps["ZQA.US"]["prior_security_id"] is None and eps["ZQB.US"]["prior_security_id"] is None
    single = {e["symbol"]: e for e in ri.episodes([N("ZQA.US")], [], {"ZQA.US": pri("RS00000000000000aa", N("ZQA.US"))})}
    assert single["ZQA.US"]["security_id"] == "RS00000000000000aa"
    moved = {e["symbol"]: e for e in ri.episodes(names, pairs, {"ZQA.US": pri("RS0000000000000001", names[0]),
                                                                "ZQB.US": pri("RS0000000000000002", names[1])})}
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
        self.sessions = weekdays(dt.date(2019, 1, 1), 2100)
        self.cal_then = None                     # 1.0.2: the calendar at the reconcile snapshot, when it differs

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
        if "TO_JSON_STRING(x)" in sql or "CONCAT(symbol, ' ', security_id" in sql:
            return [{"n": len(self.prior), "digest": hashlib.sha256(b"").hexdigest()}]
        if "ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY decided_at DESC" in sql:
            return [dict(r) for r in self.prior]
        if "AS fetch_id, COUNT(fb.date) AS n" in sql:                       # 1.0.2: the bound calendar
            cal = self.cal_then if (self.cal_then is not None and "2026-12-18 05:48:00.000000+00" in sql) else self.sessions
            return [{"fetch_id": "fb-spy", "n": len(cal), "digest": hashlib.sha256("\n".join(cal).encode()).hexdigest()}]
        if "fe.symbol = 'SPY.US'" in sql:
            return [{"date": d} for d in self.sessions]
        if "stored_dollar_volume" in sql:
            return [dict(n) for n in self.names]
        if "median_adj_ab" in sql:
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
            "agree_recent": recent, "median_log_ratio": 0.0, "sd_log_ratio": 0.0, "median_adj_ab": 1.0 / median_adj,
            "median_adj_ba": median_adj, "sd_adj": sd_adj, "adj_missing": 0, "volume_agree": n}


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
def _chain():
    """name -> (trigger, the job's condition, the steps that decide the date and the writing)."""
    yaml = pytest.importorskip("yaml")
    out = {}
    for step in ("reconcile", "identity", "volume", "exploratory"):
        wf = yaml.safe_load((ROOT / ".github" / "workflows" / f"research_{step}.yml").read_text(encoding="utf-8"))
        job = next(iter(wf["jobs"].values()))
        out[wf["name"]] = (wf[True], job.get("if"), job["steps"])
    return out


def test_i8_each_step_follows_the_one_it_rests_on():
    """2026-12-22: crons started five to eight hours late, each by another delay. Only the first step has one now."""
    chain = _chain()
    names = list(chain)
    assert "schedule" in chain[names[0]][0] and "workflow_run" not in chain[names[0]][0]
    for before, name in zip(names, names[1:]):                               # three steps after the first: GitHub's own limit
        on, condition, _ = chain[name]
        assert on["workflow_run"] == {"workflows": [before], "types": ["completed"], "branches": ["main"]}
        assert condition.endswith(" || github.event.workflow_run.conclusion == 'success'")
        last = name == names[-1]                                             # after the chain's last day study X has a cron of its own
        assert on.get("schedule") == ([{"cron": "41 9 2-31 1 *"}] if last else None)
        assert condition.startswith("github.event_name != 'workflow_run'" if last else "github.event_name == 'workflow_dispatch'")
    for name in names[:-1]:
        assert "A success starts" in chain[name][0]["workflow_dispatch"]["inputs"]["write"]["description"]     # what a dry run sets off


@pytest.mark.parametrize("step", ["identity", "volume", "exploratory"])
def test_i8_the_chain_writes_and_ends(step, tmp_path):
    """The two shell steps, run as they are: the date window, and whether a run of the chain records."""
    import os
    import subprocess
    name = {"identity": "🪪 Research Identity", "volume": "📊 Research Volume", "exploratory": "🧭 Study X"}[step]
    steps = _chain()[name][2]
    window = next(s["run"] for s in steps if s.get("id") == "window")
    work = next(s["run"] for s in steps if f"python scripts/research_{step}" in str(s.get("run")))
    bin_ = tmp_path / "bin"
    bin_.mkdir()

    def sh(script, **env):
        out = tmp_path / "out"
        out.write_text("")
        e = {"PATH": f"{bin_}:/usr/bin:/bin", "GITHUB_OUTPUT": str(out), "GITHUB_STEP_SUMMARY": str(tmp_path / "sum"), "HOME": str(tmp_path), **env}
        got = subprocess.run(["bash", "-eo", "pipefail", "-c", script], env=e, cwd=tmp_path, capture_output=True, text=True)
        assert got.returncode == 0, got.stderr
        return out.read_text() + got.stdout

    def clock(day):
        (bin_ / "date").write_text(f"#!/bin/sh\nexec /bin/date -u -d {day} \"$(echo \"$2\")\"\n")
        os.chmod(bin_ / "date", 0o755)

    days = [("2026-12-23", "workflow_run", True), ("2027-01-01", "workflow_run", True), ("2027-12-23", "workflow_run", False),
            ("2027-12-23", "workflow_dispatch", True), ("2027-01-02", "workflow_run", step == "exploratory")]
    if step == "exploratory":                                                # ChatGPT on 4c04b2d4: 2 to 31 January have no chain
        days += [("2027-01-02", "schedule", True), ("2027-01-31", "schedule", True), ("2027-02-01", "schedule", False), ("2028-01-05", "schedule", False)]
    for day, event, opened in days:
        clock(day)
        assert ("open=true" in sh(window, EVENT_NAME=event)) is opened, (day, event)
    (bin_ / "python").write_text('#!/bin/sh\ncase "$1" in scripts/*) echo "ARGS: $*";; *) echo "";; esac\n')
    os.chmod(bin_ / "python", 0o755)
    armed = {"WRITE_ARMED": "true", "INPUT_WRITE": "", "INPUT_FRESH": ""}
    assert "--write" in sh(work, EVENT_NAME="workflow_run", **armed)
    assert "--write" not in sh(work, EVENT_NAME="workflow_dispatch", **armed)
    assert "--write" in sh(work, EVENT_NAME="workflow_dispatch", **dict(armed, INPUT_WRITE="true"))
    if step == "volume":
        assert "--write" not in sh(work, EVENT_NAME="workflow_run", **dict(armed, WRITE_ARMED="false"))
    if step == "exploratory":
        for event in ("schedule", "workflow_run"):
            assert "exploratory_study.py check --once" in sh(work, EVENT_NAME=event, **armed) and "--write" in sh(work, EVENT_NAME=event, **armed)
        (bin_ / "python").write_text('#!/bin/sh\ncase "$1" in scripts/*) echo "ARGS: $*";; *) echo "%s";; esac\n' % ("a" * 64))        # an acceptance
        for event in ("schedule", "workflow_run"):
            got = sh(work, EVENT_NAME=event, **armed)
            assert "exploratory_study.py run" in got and "--write" in got and " check" not in got
        assert "exploratory_study.py check --once" in sh(work, EVENT_NAME="workflow_dispatch", **armed)
        assert "exploratory_study.py run" in sh(work, EVENT_NAME="workflow_dispatch", **dict(armed, INPUT_WRITE="true"))
        fresh = sh(work, EVENT_NAME="workflow_dispatch", **dict(armed, INPUT_WRITE="true", INPUT_FRESH="true"))
        assert "exploratory_study.py check --out" in fresh and "--write" in fresh and "--once" not in fresh


def test_i8_workflow_ci_and_pin():
    wf = (ROOT / ".github" / "workflows" / "research_identity.yml").read_text(encoding="utf-8")
    assert "cron:" not in wf and 'workflows: ["🧾 Research Reconcile"]' in wf                    # 2026-12-22: it follows the step it rests on
    assert "python scripts/research_identity.py" in wf and "TFB_RESEARCH_IDENTITY: ${{ vars.TFB_RESEARCH_IDENTITY || 'on' }}" in wf
    assert "persist-credentials: false" in wf and "contents: read" in wf
    assert '"$(date -u +%Y)" != "2026" && "$(date -u +%F)" != "2027-01-01"' in wf
    assert not re.search(r"\b[A-Z]{1,5}\.US\b", wf)
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_research_identity.py \\") == 1
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("research_identity", "1.0.3", "research identity")' in pins
    assert ri.__version__ == "1.0.3"


# --------------------------------------------------------------------------- I9 Codex's review of #1277 (17 Dec)
def test_i9_a_split_identity_gives_each_code_its_own_id():
    """Two codes that shared an id and now conflict must not keep one id as two quarantined securities."""
    names = [N("ZQA.US"), N("ZQB.US")]
    old = "RS00000000000000ab"
    both = {"ZQA.US": pri(old, names[0]), "ZQB.US": pri(old, names[1])}
    eps = {e["symbol"]: e for e in ri.episodes(names, [P("ZQA.US", "ZQB.US", "conflict")], both)}
    assert eps["ZQA.US"]["security_id"] != eps["ZQB.US"]["security_id"]
    assert eps["ZQA.US"]["prior_security_id"] == eps["ZQB.US"]["prior_security_id"] == old
    rep = ri.make_report({n["symbol"]: n for n in names}, [dict(P("ZQA.US", "ZQB.US", "conflict"), isin=ISIN_A,
                         evidence={"attributes": {"class": "match"}})], list(eps.values()))
    assert rep["securities"] == 2
    # a linked pair keeps its shared id; a code that left a linked pair does not carry it away
    kept = {e["symbol"]: e for e in ri.episodes(names, [P("ZQA.US", "ZQB.US", "linked")], both)}
    assert kept["ZQA.US"]["security_id"] == kept["ZQB.US"]["security_id"] == old
    three = names + [N("ZQC.US")]
    moved = {e["symbol"]: e for e in ri.episodes(three, [P("ZQA.US", "ZQB.US", "linked")],
                                                 dict(both, **{"ZQC.US": pri(old, three[2])}))}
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
    arc.prior = [{"symbol": "ZQA.US", "security_id": "RS00000000000000aa", "isin": ISIN_A, "valid_from": "2020-01-02",
                  "valid_to": "2026-12-16"}]
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    eps = {e["symbol"]: e for e in arc.loads[1][1]}
    assert rc == 0 and eps["ZQA.US"]["security_id"] == eps["ZQB.US"]["security_id"] == "RS00000000000000aa"
    assert json.loads(arc.loads[-1][1][0]["bound"])["prior_assignments"]["n"] == 1


# --------------------------------------------------------------------------- I10 ChatGPT's six corrections (17 Dec)
def test_i10_ticker_reuse_never_keeps_an_old_id():
    """A code now carrying another issuer's history keeps no prior id: another ISIN, or disjoint dates."""
    n = N("ZQA.US", first="2024-01-02", last="2026-12-16")
    old = "RS00000000000000aa"
    for prior in (pri(old, n, isin=ISIN_B),                                         # another ISIN
                  pri(old, n, valid_from="2001-01-02", valid_to="2009-06-30"),     # disjoint dates
                  pri(old, n, valid_from=None, valid_to=None)):                     # no span against a span
        e = ri.episodes([n], [], {"ZQA.US": prior})[0]
        assert e["security_id"] != old and e["prior_security_id"] == old
    e = ri.episodes([n], [], {"ZQA.US": pri(old, n, valid_from="2020-01-02", valid_to="2025-01-02")})[0]
    assert e["security_id"] == old and e["prior_security_id"] is None              # overlapping, same ISIN: kept
    assert ri.compatible({"isin": None, "valid_from": None, "valid_to": None}, {"isin": None, "first": None, "last": None})


def test_i10_the_pair_decisions_must_be_exactly_the_groups_pairs(monkeypatch, tmp_path, capsys):
    """ChatGPT reproduced complete=True, clear=True with a same-ISIN pair missing, and with a pair twice."""
    arc = world()
    arc.pairs = [p for p in arc.pairs if p["symbol_a"] != "ZQC.US"]               # the C-D pair missing
    assert run(monkeypatch, arc, tmp_path, "--write")[0] == 1 and arc.loads == []
    assert "do not cover the ISIN groups exactly" in capsys.readouterr().err
    arc = world()
    arc.pairs = arc.pairs + [dict(arc.pairs[0])]                                   # a pair twice
    assert run(monkeypatch, arc, tmp_path, "--write")[0] == 1 and arc.loads == []
    assert "appears twice" in capsys.readouterr().err
    names = [N("ZQA.US"), N("ZQB.US"), N("ZQC.US"), N("ZQD.US", isin=" " + ISIN_A.lower() + " "), N("ZQE.US", isin=None)]
    assert ri.expected_pairs(names) == {(ISIN_A, a, b) for a, b in (("ZQA.US", "ZQB.US"), ("ZQA.US", "ZQC.US"), ("ZQA.US", "ZQD.US"),
                                                                     ("ZQB.US", "ZQC.US"), ("ZQB.US", "ZQD.US"), ("ZQC.US", "ZQD.US"))}
    eps = ri.episodes(names[:2], [P("ZQA.US", "ZQB.US", "linked")], {})
    rep = ri.make_report({n["symbol"]: n for n in names[:2]}, [], eps)
    assert rep["complete"] is False                                                # never complete without the pair
    with pytest.raises(ri.Stop, match="not exactly"):
        ri.check_report(dict(rep, complete=True), [], eps)


def test_i10_the_switch_screen_feeds_the_verdict():
    old = {"symbol": "ZQA.US", "last": "2024-03-01", "last_close": 40.0}
    new = {"symbol": "ZQB.US", "first": "2024-03-04", "first_close": 41.0}          # the next session, +2.5%
    sw = ri.switch_screen(old, new, SESS, [])
    assert sw["applies"] and sw["sessions"] == 1 and sw["passes"]
    v, rule = ri.verdict(GOOD, ev(0), {"switch": sw})                               # 1.0.2: unproven, flagged
    assert v == "unproven" and "switch review" in rule
    assert ri.verdict(GOOD, ev(0), {"switch": {"applies": False}})[0] == "unproven"
    assert not ri.switch_screen(old, dict(new, first="2024-03-12"), SESS, [])["passes"]          # six sessions
    assert not ri.switch_screen(old, dict(new, first_close=60.0), SESS, [])["passes"]           # a 40% move
    split = [{"date": "2024-03-04", "new_shares": 2, "old_shares": 1}]
    halved = ri.switch_screen(old, dict(new, first_close=20.2), SESS, split)                    # explained by a 2:1
    assert halved["split_explained"] and halved["passes"]
    assert not ri.switch_screen(old, dict(new, first_close=20.5), SESS, split)["split_explained"]   # 2.5% off: not within 2%
    assert not ri.switch_screen(dict(old, last="2024-03-05"), new, SESS, [])["applies"]         # they overlap


def test_i10_a_scale_difference_explained_by_splits_is_review():
    e = ev(500, agree=0, recent=0, sd_log_ratio=0.002, median_log_ratio=math.log(10))
    tenth = [{"date": "2022-05-02", "new_shares": 1, "old_shares": 10}]
    assert ri.scale_explained(e, tenth) and ri.verdict(GOOD, e, {"scale_explained": True})[0] == "review"
    assert not ri.scale_explained(dict(e, sd_log_ratio=0.05), tenth)                # not constant
    assert not ri.scale_explained(e, [{"date": "2022-05-02", "new_shares": 3, "old_shares": 1}])
    two = [{"date": "2020-01-02", "new_shares": 2, "old_shares": 1}, {"date": "2021-01-04", "new_shares": 5, "old_shares": 1}]
    assert ri.scale_explained(e, two)                                               # 2 x 5 = 10
    assert ri.verdict(GOOD, e, {"scale_explained": False})[0] == "conflict"


def test_i10_the_public_log_never_prints_an_isin_or_a_symbol(monkeypatch, tmp_path, capsys):
    """ChatGPT simulated an exception holding an ISIN: it reached the public log."""
    def boom(*a, **k):
        raise KeyError(f"{ISIN_A} for ZQA.US")
    arc = world()
    monkeypatch.setattr(ri, "decide", boom)
    assert run(monkeypatch, arc, tmp_path)[0] == 1
    err = capsys.readouterr().err
    assert "KeyError (its text is not printed" in err and ISIN_A not in err and "ZQA.US" not in err
    assert ri.safe_error(ri.Stop(f"a stop naming {ISIN_A} and ZQB.US")) == "Stop: a stop naming <isin> and <symbol>"


def test_i10_the_evidence_records_the_diagnostics(monkeypatch, tmp_path):
    arc = world()
    arc.rows = [{"symbol": "ZQA.US", "date": "2020-01-02", "close": 10.0, "adj_close": 10.0}]
    run(monkeypatch, arc, tmp_path, "--write")
    ev_ = json.loads(arc.loads[0][1][0]["evidence"])
    assert set(ev_["diagnostics"]) == {"switch", "scale_explained"}
    assert set(ev_["split_evidence"]["a"]) == {"split_evidence", "events", "matched", "unexplained"}


def test_i10_no_exchange_calendar_no_decision(monkeypatch, tmp_path, capsys):
    for bad in ([], weekdays(dt.date(2019, 1, 1), 100), list(reversed(weekdays(dt.date(2019, 1, 1), 300)))):
        arc = world()
        arc.sessions = bad
        assert run(monkeypatch, arc, tmp_path, "--write")[0] == 1 and arc.loads == []
        assert "exchange calendar" in capsys.readouterr().err


def test_i11_the_reference_tables_are_the_collectors():
    import research_reference as rf
    assert (ri.REF_FETCHES, ri.SPLIT_EVENTS) == (rf.TABLE_FETCHES, rf.TABLE_SPLITS)
    assert set(rf.SPLITS_DONE) == {"ok", "no_data", "quarantined"}                 # the finished statuses sql_split_evidence reads


# --------------------------------------------------------------------------- I12 ChatGPT's recheck of #1277 (17 Dec, 1.0.2)
def test_i12_a_truncated_calendar_never_locates_across_its_gap_or_end():
    """A December 2024 jump matched a July 2025 split when the calendar skipped six months, or ended early."""
    jump = [{"date": "2024-12-19", "close": 100.0, "adj_close": 50.0}, {"date": "2024-12-20", "close": 50.0, "adj_close": 50.0}]
    july = [{"date": "2025-07-15", "new_shares": 2, "old_shares": 1}]
    gap = [d for d in weekdays(dt.date(2023, 1, 2), 900) if d <= "2024-12-20" or d >= "2025-07-14"]
    with pytest.raises(ri.Stop, match="gap longer than any market closure"):
        ri.check_calendar(gap, "2025-12-01")
    ends = [d for d in weekdays(dt.date(2023, 1, 2), 900) if d <= "2024-12-20"]
    assert ri.match_events(jump, july, ends) == (1, 0, 1)                         # out of range: never located
    with pytest.raises(ri.Stop, match="ends before the observations"):
        ri.check_calendar(ends, "2025-07-15")
    whole = weekdays(dt.date(2023, 1, 2), 900)
    ri.check_calendar(whole, "2025-07-15")
    assert ri.match_events(jump, july, whole) == (1, 0, 1)                        # months apart on a whole calendar
    assert ri.match_events(jump, [{"date": "2024-12-20", "new_shares": 2, "old_shares": 1}], whole) == (1, 1, 0)
    old = {"symbol": "ZQA.US", "last": "2024-12-20", "last_close": 40.0}
    sw = ri.switch_screen(old, {"symbol": "ZQB.US", "first": "2025-07-15", "first_close": 40.0}, ends, [])
    assert sw["applies"] and not sw["passes"] and sw.get("outside_calendar")


def test_i12_the_calendar_is_a_bound_input(monkeypatch, tmp_path, capsys):
    arc = world()
    arc.cal_then = weekdays(dt.date(2019, 1, 1), 2099)                             # SPY's calendar changed since
    assert run(monkeypatch, arc, tmp_path, "--write")[0] == 1 and arc.loads == []
    assert "exchange calendar changed since the reconciliation" in capsys.readouterr().err
    arc = world()
    t, bound = ri.bind_inputs(arc.query, "p", "d", arc.present)
    assert bound["calendar"]["fetch_id"] == "fb-spy" and bound["calendar"]["n"] == len(arc.sessions)
    arc.sessions = arc.sessions[:-1]                                               # the decision reads another calendar
    with pytest.raises(ri.Stop, match="not the bound one"):
        ri.decide(t, bound, arc.query, [])
    arc = world()
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0 and json.loads(arc.loads[-1][1][0]["bound"])["calendar"]["digest"] == ri.sessions_digest(arc.sessions)
    sql = ri.sql_prior_digest(rr.Tables("p", "d", "2026-12-18 06:40:00.000000+00"))
    for part in ("IFNULL(isin, '-')", "IFNULL(valid_from, '-')", "IFNULL(valid_to, '-')", "decided_at, 'UTC'"):
        assert part in sql


def test_i12_a_switch_without_overlap_stays_unproven_and_quarantines_nothing(monkeypatch, tmp_path):
    """A one-session ticker switch with identical prices became 'review' and quarantined both histories."""
    pairs = [{"symbol_a": "ZQA.US", "symbol_b": "ZQB.US", "verdict": ri.verdict(GOOD, ev(0), {"switch": {"applies": True, "passes": True}})[0]}]
    assert pairs[0]["verdict"] == "unproven"
    status, _ = ri.resolve(["ZQA.US", "ZQB.US"], pairs)
    assert status == {"ZQA.US": "single", "ZQB.US": "single"}
    arc = world()
    arc.names = [name_row("ZQA.US", first="2020-01-02"), name_row("ZQB.US", first="2024-03-04")]
    arc.names[0]["last"] = "2024-03-01"
    arc.pairs = [pair_row("ZQA.US", "ZQB.US", n=0, agree=0, recent=0)]
    arc.splits = []
    arc.rows = [{"symbol": "ZQA.US", "date": "2024-03-01", "close": 40.0, "adj_close": 40.0},
                {"symbol": "ZQB.US", "date": "2024-03-04", "close": 40.0, "adj_close": 40.0}]
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    assert rc == 0 and rep["verdicts"]["unproven"] == 1 and rep["verdicts"]["review"] == 0
    assert rep["status"]["quarantined"] == 0 and rep["switch_review"] == 1 and rep["clear"] is True
    link = arc.loads[0][1][0]
    assert link["verdict"] == "unproven" and json.loads(link["evidence"])["switch_review"] is True


def test_i12_a_new_anchor_never_regenerates_an_incompatible_prior_id():
    """Histories 2005-2025, 2020-2025, then 2005-2010 re-created the first id on the third run."""
    def name(first, last):
        return {"symbol": "ZQA.US", "isin": ISIN_A, "first": first, "last": last}
    def prior_of(ep):
        return {"ZQA.US": {k: ep[k] for k in ("security_id", "isin", "valid_from", "valid_to")}}
    run1 = ri.episodes([name("2005-01-03", "2025-12-31")], [], {})[0]
    run2 = ri.episodes([name("2020-01-02", "2025-12-31")], [], prior_of(run1))[0]
    assert run2["security_id"] == run1["security_id"]                              # compatible: carried over
    with pytest.raises(ri.Stop, match="regenerates an incompatible prior security id"):
        ri.episodes([name("2005-01-03", "2010-12-31")], [], prior_of(run2))
    other = ri.episodes([name("2011-01-03", "2015-12-31")], [], prior_of(run2))[0]   # a genuinely new anchor
    assert other["security_id"] != run1["security_id"] and other["prior_security_id"] == run1["security_id"]


# ------------------------------------------------------------------------------------- 1.0.3: SQL that BigQuery takes
AGGREGATES = r"\b(?:ARRAY_AGG|STRING_AGG|COUNT|COUNTIF|SUM|MIN|MAX|AVG|ANY_VALUE|LOGICAL_OR|LOGICAL_AND|STDDEV)\s*\("
RESERVED = ("at", "hash", "rows", "range", "window", "current", "new", "set", "to", "of", "on", "groups", "lookup")


def _inside(sql, opener):
    """The text inside each `opener(` ... its matching `)`."""
    out, i = [], sql.find(opener + "(")
    while i >= 0:
        j, depth = i + len(opener) + 1, 1
        while depth and j < len(sql):
            depth += {"(": 1, ")": -1}.get(sql[j], 0)
            j += 1
        out.append(sql[i + len(opener) + 1:j - 1])
        i = sql.find(opener + "(", i + 1)
    return out


def _refused(sql):
    """The three shapes that stopped this chain, each one refused by BigQuery: an aggregate that belongs to the outer
    query inside UNNEST, a star inside STRUCT, a reserved word as a bare alias."""
    got = []
    for part in _inside(sql, "UNNEST"):
        if re.search(AGGREGATES, part) and "SELECT" not in part.upper():
            got.append("aggregate in UNNEST")
    if any(re.search(r"\w\.\*", part) for part in _inside(sql, "STRUCT")):
        got.append("star in STRUCT")
    if re.search(r"\bAS (?:%s)\b(?!\s*\()" % "|".join(RESERVED), re.sub(r"SYSTEM_TIME AS OF", "", sql), re.I):
        got.append("reserved word as an alias")
    return got


def test_the_guard_knows_the_three_failures():
    assert _refused("SELECT ARRAY(SELECT AS STRUCT s FROM UNNEST(ARRAY_AGG(f.status)) s) FROM t f") == ["aggregate in UNNEST"]
    assert _refused("SELECT TO_JSON_STRING(STRUCT(x.*)) FROM t x") == ["star in STRUCT"]
    assert _refused("SELECT CURRENT_TIMESTAMP() AS at") == ["reserved word as an alias"]
    assert _refused("SELECT CURRENT_TIMESTAMP() AS `at` FROM t AS x FOR SYSTEM_TIME AS OF TIMESTAMP '2026-01-01'") == []


def test_every_query_of_the_chain_avoids_them():
    import research_reconcile as rr
    import research_volume as rv
    t = rr.Tables("p-1", "d", "2026-12-22 00:00:00.000000+00")
    run, forms = "ri-20261222T000000Z-00000000", ["2026-10-30"]
    built = {
        "snapshot": rr.sql_snapshot(), "head": rr.sql_list_head(t), "integrity": rr.sql_integrity(t),
        "coverage": rr.sql_coverage(t, LIST), "dropped": rr.sql_dropped(t, LIST), "exceptions": rr.sql_exceptions(t, LIST),
        "isins": rr.sql_identity(t, LIST), "splits": rr.sql_splits(t, LIST), "bars": rr.sql_bars(t, "2026-12-17"),
        "funds": rr.sql_funds(t, ["SPY.US"]), "off": rr.sql_off_list(t, LIST, ["SPY.US"]),
        "reconcile": ri.sql_reconcile(t), "accepted": ri.sql_accepted_digest(t, LIST), "outcomes": ri.sql_split_outcomes(t),
        "prior": ri.sql_prior(t), "prior_digest": ri.sql_prior_digest(t), "digest_of": ri.sql_digest_of(t, "x_y"),
        "names": ri.sql_names(t, LIST), "sessions": ri.sql_sessions(t), "calendar": ri.sql_calendar_digest(t),
        "pairs": ri.sql_pairs(t, LIST), "evidence": ri.sql_split_evidence(t, LIST), "events": ri.sql_events(t, "'x'"),
        "member_rows": ri.sql_member_rows(t, LIST),
        "v_run": rv.sql_identity_run(t), "v_count": rv.sql_list_count(t, LIST), "v_episodes": rv.sql_episodes(t, run, LIST),
        "v_coverage": rv.sql_coverage(t), "v_events": rv.sql_events(t), "v_raw": rv.sql_raw(t),
        "v_event_rows": rv.sql_event_rows(t), "v_evidence": rv.sql_event_evidence(t), "v_candidates": rv.sql_candidates(t, run, LIST, forms),
        "v_reasons": rv.sql_reason_counts(t, run, LIST, forms), "v_dups": rv.sql_dup_pairs(t, run, LIST, forms),
        "v_windows": rv.sql_windows(t, run, LIST, [("2026-10-30", "abc")]),
        "v_back": rv.sql_readback("p-1", "d", rv.TABLE_RUNS, "rv-20261222T000000Z-00000000", rv.RUN_FIELDS),
    }
    import research_exploratory as rx
    import research_exploratory_run as xr
    import research_exploratory_study as st
    built.update({"x_run": rx.sql_volume_run(t), "x_elig": rx.sql_eligibility(t, "rv-20261222T000000Z-00000000"),
                  "x_ident": rx.sql_identity_bound(t, run),
                  "x_details": rx.sql_details(t, run, LIST, [("2026-10-30", "abc")]), "x_recon": rx.sql_reconcile_row(t, "0" * 64),
                  "x_paths": xr.sql_paths(t, run, ["abc"]), "x_venues": xr.sql_venues(t, LIST), "x_every": xr.sql_paths(t, run, ["abc"], stored=True),
                  "x_e_cand": rx.as_stored(t, run, rv.sql_candidates(t, run, LIST, ["2026-10-30"])),
                  "x_e_dups": rx.as_stored(t, run, rv.sql_dup_pairs(t, run, LIST, ["2026-10-30"])),
                  "x_e_details": rx.as_stored(t, run, rx.sql_details(t, run, LIST, [("2026-10-30", "abc")])), "x_funds": st.sql_funds(t, ["SPY"]),
                  "x_bills": st.sql_bills(t, "bills_treasury", "treasury"), "x_track_a": st.sql_track_a(t, "0" * 64)})
    assert {k: _refused(v) for k, v in built.items() if _refused(v)} == {}


def test_the_split_outcomes_read_the_rows_once():
    import research_reconcile as rr
    sql = ri.sql_split_outcomes(rr.Tables("p-1", "d", "2026-12-22 00:00:00.000000+00"))
    assert sql.count("research_reference_fetches") == 1 and sql.count("FOR SYSTEM_TIME AS OF") == 1
    assert all(f") AS {c}" in sql for c in ("n", "digest", "by_status"))
