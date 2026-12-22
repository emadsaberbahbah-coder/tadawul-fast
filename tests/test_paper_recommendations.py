"""paper_recommendations 1.1.0 - every buy the page gives, held four weeks (ChatGPT's P1 ruling, 18 Dec 2026), with
ChatGPT's review of 1.0.0 applied (its own suite is tests/test_paper_recommendations_review.py, kept as it sent it).

Every symbol here is invented (ZP...). No real share, label or price appears.

PR1 formations are the last NYSE session of each week (portfolio_evidence's calendar), Thanksgiving week included
PR2 the label window: the latest COMPLETE capture after the close and before the next open; never a later one
PR3 membership: provisional before the deadline; final after it; frozen captures are read again and a change is
    flagged; both pages kept, a name on both is one; a stable digest and episode id; no Global_Markets capture: nothing
PR4 the ledger: re-selection never resets; exit at the entry open of the 4th formation after; unfilled holds nothing;
    an unresolved entry (no_bars) blocks without holding; an unpriced exit keeps the name blocked; age stops at exit
PR5 prices: a close without an open is kept; a day without volume is a verified halt; the deep set when it decides
    every needed date, else one complete alternative; never past a halt; conflicts and stale marks flagged;
    benchmarks by exact endpoints
PR6 an archived closed or unfilled outcome is carried; a different recomputation is flagged, never applied
PR7 the report: every benchmark figure with its paired and missing counts; the public file has no digest or symbol
PR8 the eligible universe: percentile, excess over the median and coverage; malformed spans refused
PR9 main() on stand-in queries: a dry run reads nothing it would write; a write reads back before the run row;
    an identical second run writes nothing; an episode write without a run row is ignored
PR10 the workflow (scheduled writes off), the deployment pin and the CI list
"""
import datetime as dt
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import paper_recommendations as pr  # noqa: E402
import portfolio_evidence as pe  # noqa: E402

UTC = dt.timezone.utc
CFG, _ = pe.load_config()
CAL = pe.Calendar.from_config(CFG)
SESS = CAL.sessions("2026-10-30", "2027-02-26")
FORMS = pe.formations(SESS, pr.FIRST_FORMATION)
GM, ML = "Global_Markets", "Market_Leaders"
LATE = dt.datetime(2027, 3, 1, tzinfo=UTC)          # every formation here is past its deadline


def after_close(day, hours=3):
    return CAL.close_at(day) + dt.timedelta(hours=hours)


def bars(symbol, price_of, days=SESS, volume=1000.0):
    out = []
    for i, d in enumerate(days):
        p = price_of(i, d)
        if p is None:
            continue
        out.append({"symbol": symbol, "date": d, "open": p, "close": p, "adj_close": p, "volume": volume})
    return out


# PR1
def test_pr1_formations():
    fs = [f for f, _e in FORMS]
    assert fs[:6] == ["2026-10-30", "2026-11-06", "2026-11-13", "2026-11-20", "2026-11-27", "2026-12-04"]
    assert dict(FORMS)["2026-11-27"] == "2026-11-30"                # the early-close Friday after Thanksgiving
    assert dict(FORMS)["2026-12-24"] == "2026-12-28"                # Christmas Friday is closed: the formation is Thursday


# PR2
def test_pr2_label_window_and_completeness():
    f, e = "2026-11-06", "2026-11-09"
    close, nxt = CAL.close_at(f), CAL.open_at(e)
    caps = [close - dt.timedelta(minutes=1), close + dt.timedelta(hours=2), nxt - dt.timedelta(hours=1), nxt + dt.timedelta(minutes=1)]
    assert pr.label_at(caps, close, nxt) == caps[2]
    assert pr.label_at(caps[:1] + caps[3:], close, nxt) is None
    short = {caps[1]: 6600, caps[2]: 3000, caps[0]: 6590}            # the latest one in the window is half a capture
    usable = pr.complete_by(short, nxt)
    assert caps[2] not in usable and pr.label_at(usable, close, nxt) == caps[1]
    assert pr.complete_by({caps[1]: None}, nxt) == [caps[1]]         # rows not reported: kept, flagged unverified
    later = {nxt + dt.timedelta(days=7 * k): 9000 for k in (1, 2, 3)}  # later, bigger captures do not count
    assert pr.complete_by({**short, **later}, nxt) == [caps[0], caps[1]]


def world(weeks=8, skip=(3,)):
    """ZP1 every week, ZP2 in weeks 1 and 6, ZP3 in week 2 on Market_Leaders and on both pages in week 3."""
    fs = [f for f, _e in FORMS]
    caps = {GM: {}, ML: {}}
    lab = {}
    for k, f in enumerate(fs[:weeks]):
        if k in skip:
            continue
        t = after_close(f)
        caps[GM][t] = 6600
        caps[ML][t] = 255
        lab[(GM, t)] = ["ZP1.US"] + (["ZP2.US"] if k in (0, 5) else []) + (["ZP3.US"] if k == 2 else [])
        if k in (1, 2):
            lab[(ML, t)] = ["ZP3.US"]
    return fs, caps, lab


# PR3
def test_pr3_membership():
    fs, caps, lab = world()
    rows = pr.memberships(FORMS[:8], CAL, caps, lab, LATE)
    assert [r["status"] for r in rows] == ["final"] * 3 + ["no_capture"] + ["final"] * 4
    assert rows[1]["names"] == [("ZP1.US", GM), ("ZP3.US", ML)]
    assert rows[2]["names"] == [("ZP1.US", GM), ("ZP3.US", GM + "," + ML)]       # one name, both pages kept
    assert rows[0]["captures"][GM]["rows"] == 6600 and rows[0]["origin"] == "replay"
    again = pr.memberships(FORMS[:8], CAL, caps, lab, LATE)
    assert [r.get("digest") for r in again] == [r.get("digest") for r in rows]
    # before the entry open of the first formation: provisional, never final
    sat = CAL.close_at(fs[0]) + dt.timedelta(hours=12)
    early = pr.memberships(FORMS[:1], CAL, caps, lab, sat)
    assert early[0]["status"] == "provisional" and early[0]["labelled"] == 2
    # frozen: the last complete run's captures are read again; a later capture in the window is flagged, not used
    t0 = after_close(fs[0])
    later = t0 + dt.timedelta(hours=20)
    caps2 = {GM: {**caps[GM], later: 6600}, ML: caps[ML]}
    lab2 = {**lab, (GM, later): []}
    frozen = pr.frozen_membership(rows[:1])
    fr = pr.memberships(FORMS[:1], CAL, caps2, lab2, LATE, frozen)
    assert fr[0]["names"] == rows[0]["names"] and fr[0]["flags"] == ["capture_changed", "capture_unverified"]
    gone = pr.memberships(FORMS[:1], CAL, {}, {}, LATE, frozen)          # the capture vanished: the roster stays
    assert gone[0]["names"] == rows[0]["names"] and "capture_missing" in gone[0]["flags"]
    unfrozen = pr.memberships(FORMS[:1], CAL, caps2, lab2, LATE)
    assert unfrozen[0]["names"] == []                                # without the freeze the later capture wins
    changed = {**lab, (GM, t0): ["ZP9.US"]}
    ch = pr.memberships(FORMS[:1], CAL, caps, changed, LATE, frozen)[0]
    assert "membership_changed" in ch["flags"] and ch["names"] == rows[0]["names"]   # flagged, never replaced
    only_ml = pr.memberships(FORMS[:3], CAL, {ML: caps[ML]}, lab, LATE)
    assert all(r["status"] == "no_capture" for r in only_ml)
    assert pr.episode_id(fs[0], "ZP1.US") == pr.episode_id(fs[0], "ZP1.US") != pr.episode_id(fs[1], "ZP1.US")


def flat(symbol, price=100.0, **kw):
    return bars(symbol, lambda i, d: price, **kw)


# PR4
def test_pr4_ledger():
    fs, caps, lab = world()
    rows = pr.memberships(FORMS[:8], CAL, caps, lab, LATE)
    last = FORMS[7][1]
    deep = pr.group(flat("ZP1.US") + flat("ZP3.US") + flat("SPY.US") + flat("RSP.US"), last)
    research = pr.group(bars("ZP2.US", lambda i, d: 50.0 if d == FORMS[0][1] else None, volume=0.0)
                        + bars("ZP2.US", lambda i, d: None if d == FORMS[0][1] else 50.0), last)
    recs = pr.ledger(rows, FORMS, pr.make_resolver(deep, research, last, FORMS))
    by = [(r["symbol"], r["formation"], r["state"]) for r in recs]
    assert by[:3] == [("ZP1.US", fs[0], "closed"), ("ZP2.US", fs[0], "unfilled"), ("ZP3.US", fs[1], "closed")]
    zp1 = recs[0]
    assert zp1["exit"] == FORMS[4][1] and zp1["weeks_held"] == 4 and zp1["reselected"] == 2   # weeks 2, 3 (4: no capture)
    assert ("ZP1.US", fs[4], "open") in by                             # re-entry at the old exit's open
    assert ("ZP2.US", fs[5], "open") in by                             # unfilled held nothing: it may enter again
    assert rows[2]["reselected"] == 2                                  # ZP1 and ZP3 held in week 3
    # an unresolved entry (no bars anywhere) blocks without holding; it is not a fill
    none_deep = pr.group(flat("ZP1.US") + flat("SPY.US") + flat("RSP.US"), last)
    recs2 = pr.ledger(pr.memberships(FORMS[:8], CAL, caps, lab, LATE), FORMS,
                      pr.make_resolver(none_deep, {}, last, FORMS))
    zp3 = [r for r in recs2 if r["symbol"] == "ZP3.US"]
    assert len(zp3) == 1 and zp3[0]["state"] == "no_bars" and zp3[0]["blocked"] == 1 and "weeks_held" not in zp3[0]
    # an exit whose session has passed without a price keeps the name blocked
    gap = pr.group(bars("ZP1.US", lambda i, d: None if d == FORMS[4][1] else 100.0) + flat("SPY.US") + flat("RSP.US"), last)
    recs3 = pr.ledger(pr.memberships(FORMS[:8], CAL, caps, lab, LATE), FORMS, pr.make_resolver(gap, {}, last, FORMS))
    z = [r for r in recs3 if r["symbol"] == "ZP1.US"]
    assert len(z) == 1 and z[0]["state"] == "exit_unpriced" and (z[0]["reselected"], z[0]["blocked"]) == (2, 4)


# PR5
def test_pr5_prices():
    e, x = FORMS[0][1], FORMS[4][1]
    raw = flat("ZP1.US")
    raw[-1].update(open=None, close=120.0, adj_close=120.0)
    b = pr.Bars(raw)
    assert b.open_at(SESS[-1]) is None and b.last_close(SESS[-1]) == (SESS[-1], 120.0)
    halt = pr.Bars(bars("ZP1.US", lambda i, d: 100.0, volume=0.0))
    assert halt.status(e) == "halt" and halt.close_at(e) is None
    full = pr.Bars(bars("ZP1.US", lambda i, d: 100.0 if d < x else 110.0))
    trunc = pr.Bars([r for r in bars("ZP1.US", lambda i, d: 100.0) if r["date"] < x])
    other = pr.Bars(bars("ZP1.US", lambda i, d: 40.0 if d < x else 44.0))
    last = FORMS[6][1]
    assert pr.choose((("deep", full), ("research", other)), e, x, last)[0] == "deep"
    name, got, flags = pr.choose((("deep", trunc), ("research", other)), e, x, last)
    assert name == "research" and got["state"] == "closed" and got["gross"] == pytest.approx(0.10) and flags == []
    name, got, _ = pr.choose((("deep", halt), ("research", full)), e, x, last)
    assert name == "deep" and got["state"] == "unfilled"               # never past a verified halt
    odd = pr.Bars(bars("ZP1.US", lambda i, d: 100.0 if d < x else 90.0))
    assert pr.choose((("deep", full), ("research", odd)), e, x, last)[2] == ["source_conflict"]
    assert pr.choose((("deep", trunc), ("research", None)), e, x, last)[1]["state"] == "exit_unpriced"
    assert pr.choose((("deep", None),), e, x, last) == ("none", None, [])
    # benchmarks: the exact endpoints in one source, whatever the study's first day
    late_spy = pr.Bars([r for r in bars("SPY.US", lambda i, d: 400.0 if d < x else 404.0) if r["date"] >= e])
    v, src, conflict = pr.bench_return((("deep", late_spy), ("research", None)), e, x, False)
    assert v == pytest.approx(0.01) and src == "deep" and not conflict
    # an open recommendation marked before the last session is flagged stale
    deep = {"ZP1.US": pr.Bars([r for r in bars("ZP1.US", lambda i, d: 100.0) if r["date"] <= FORMS[2][1]]),
            "SPY.US": pr.Bars(flat("SPY.US")), "RSP.US": pr.Bars(flat("RSP.US"))}
    rec = {"episode_id": "e", "symbol": "ZP1.US", "formation": FORMS[1][0], "entry": FORMS[1][1],
           "exit": FORMS[5][1], "exit_formation": FORMS[5][0], "reselected": 0, "blocked": 0}
    pr.make_resolver(deep, {}, FORMS[3][1], FORMS)(rec)
    assert rec["state"] == "open" and "stale_mark" in rec["flags"] and rec["marked_on"] == FORMS[2][1]
    assert rec["spy"] == pytest.approx(0.0) and rec["weeks_held"] == 2


# PR6
def test_pr6_archived_outcome_is_carried():
    e, x = FORMS[0][1], FORMS[4][1]

    def rec():
        return {"episode_id": pr.episode_id(FORMS[0][0], "ZP1.US"), "symbol": "ZP1.US", "formation": FORMS[0][0],
                "entry": e, "exit": x, "exit_formation": FORMS[4][0], "reselected": 0, "blocked": 0}

    stored = {rec()["episode_id"]: {"state": "closed", "source": "deep", "entry_px": "100", "exit_px": "110",
                                    "marked_on": x, "gross": "0.1", "net": "0.0934", "spy": None, "weeks_held": "4"}}
    a = rec()
    pr.make_resolver({}, {}, FORMS[6][1], FORMS, stored)(a)             # the name left the deep set: no bars now
    assert a["state"] == "closed" and a["net"] == pytest.approx(0.0934)
    assert a["flags"] == ["carried", "rsp_missing", "spy_missing"]      # no benchmark bars at all here
    deep = {"ZP1.US": pr.Bars(bars("ZP1.US", lambda i, d: 100.0 if d < x else 120.0)),
            "SPY.US": pr.Bars(bars("SPY.US", lambda i, d: 400.0 if d < x else 404.0)), "RSP.US": pr.Bars(flat("RSP.US"))}
    b = rec()
    pr.make_resolver(deep, {}, FORMS[6][1], FORMS, stored)(b)
    assert b["net"] == pytest.approx(0.0934) and "stored_conflict" in b["flags"]   # flagged, never applied
    assert b["spy"] == pytest.approx(0.01)                             # a benchmark the archive lacked is filled


# PR7
def test_pr7_report():
    recs = [{"state": "closed", "net": .12, "gross": .13, "spy": .01, "origin": "replay", "flags": ["carried"]},
            {"state": "closed", "net": -.50, "gross": -.49, "origin": "replay", "flags": ["spy_missing"]},
            {"state": "open", "net": .02, "gross": .03, "spy": .03, "rsp": .01, "origin": "replay"}]
    rows = [{"formation": "2026-10-30", "status": "final", "labelled": 2, "reselected": 1, "blocked": 0, "flags": [],
             "digest": "d" * 64, "captures": {GM: {"captured_at": "x", "rows": 1}}}]
    rep = pr.report(rows, recs, "2026-12-17")
    c = rep["closed"]
    assert c["n"] == 2 and c["mean_net"] == pytest.approx(-.19)
    assert c["spy"] == {"paired": 1, "missing": 1, "mean_net": .12, "mean_bench": .01, "mean_excess": pytest.approx(.11),
                        "median_excess": pytest.approx(.11), "wins": 1}
    assert c["rsp"] == {"paired": 0, "missing": 2}
    text = "\n".join(pr.summary(rep))
    assert "paired 1 of 2 (1 missing)" in text and "wins 1 of 1 paired" in text and "100%" not in text
    assert rep["flags"] == {"spy_missing": 1}                         # carried is provenance, on the episode only
    pub = pr.public(rep)
    assert "digest" not in json.dumps(pub) and rep["per_formation"][0]["digest"] == "d" * 64


# PR8
def test_pr8_universe():
    recs = [{"state": "closed", "symbol": "R", "formation": "2026-10-30", "gross": 0.10},
            {"state": "closed", "symbol": "S", "formation": "2026-10-30", "gross": 0.30},     # the universe says 0.20
            {"state": "closed", "symbol": "T", "formation": "2026-11-06", "gross": 0.0},
            {"state": "open", "symbol": "A", "formation": "2026-10-30", "gross": 0.5}]
    returns = {"2026-10-30": {"A": -0.1, "B": 0.0, "C": 0.05, "S": 0.20, "R": 0.10, "E": None}}
    u = pr.universe_rank(recs, returns)
    assert recs[0]["universe_percentile"] == pytest.approx(0.7) and recs[0]["universe_excess"] == pytest.approx(0.05)
    assert recs[1].get("universe_percentile") is None and recs[1]["universe_status"] == "conflicting"
    assert recs[2]["universe_status"] == "no_universe" and "universe_status" not in recs[3]
    assert (u["closed_ranked"], u["closed_unranked"], u["top_quartile"]) == (1, 2, 0)
    assert u["unranked_reasons"] == {"conflicting": 1, "no_universe": 1}
    assert u["formations"] == [{"formation": "2026-10-30", "eligible": 6, "priced": 5, "coverage": pytest.approx(5 / 6),
                                "median": pytest.approx(0.05), "withheld": False}]
    w = pr.universe_rank([dict(recs[0])], returns, withheld=["2026-10-30"])
    assert (w["closed_ranked"], w["unranked_reasons"]) == (0, {"eligible_changed": 1})
    assert pr.eligible_pin(["B", "A"]) == pr.eligible_pin(["A", "B"]) != pr.eligible_pin(["A"])
    ok = [("2026-10-30", GM, "2026-11-02T02:21:52.547923Z", "2026-11-02", "2026-11-30")]
    sql = pr.sql_universe("p", "d", ok)
    assert "symbol_bars_daily" in sql and "research_stock_bars" in sql and "WHEN halted THEN NULL" in sql
    with pytest.raises(pr.Stop):
        pr.sql_universe("p", "d", [("2026-10-30", GM, "x' OR TRUE --", "2026-11-02", "2026-11-30")])
    with pytest.raises(pr.Stop):
        pr.sql_universe("p", "d", [])


# PR9
class _Store:
    def __init__(self, caps, labels, deep):
        self.caps, self.labels, self.deep = caps, labels, deep
        self.tables = {pr.TABLE_RUNS: [], pr.TABLE_EPISODES: []}
        self.loads = []

    def query(self, session, project, location, sql, label=None, **kw):
        if "SELECT DISTINCT source_page" in sql:
            return self.caps
        if "status = 'INVESTABLE'" in sql:
            return self.labels
        if "symbol_bars_daily" in sql:
            return self.deep
        if "research_stock_bars" in sql:
            return []
        for t in (pr.TABLE_EPISODES, pr.TABLE_RUNS):
            if t in sql:                                              # BigQuery answers in strings
                return [{k: (None if v is None else str(v)) for k, v in r.items()} for r in self.tables[t]]
        raise AssertionError(sql[:60])

    def load(self, session, project, dataset, location, table, day, rows, run_id, **kw):
        self.loads.append(table)
        self.tables[table].extend(json.loads(json.dumps(rows)))
        return len(rows)


def test_pr9_main(monkeypatch, tmp_path, capsys):
    import archive_symbol_deep as asd
    import capture_safety as cs
    fs, caps, lab = world()
    iso = lambda t: t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")  # noqa: E731
    cap_rows = [{"source_page": pg, "captured_at": iso(t), "rows_n": str(n)} for pg, ts in caps.items() for t, n in ts.items()]
    lab_rows = [{"source_page": pg, "symbol": s, "captured_at": iso(t)} for (pg, t), names in lab.items() for s in names]
    upto = [d for d in SESS if d <= "2026-12-17"]
    deep = (bars("ZP1.US", lambda i, d: 100.0 + i, days=upto) + bars("ZP3.US", lambda i, d: 50.0, days=upto)
            + bars("SPY.US", lambda i, d: 400.0, days=upto) + bars("RSP.US", lambda i, d: 200.0, days=upto))
    store = _Store(cap_rows, lab_rows, deep)
    monkeypatch.setattr(cs, "query_all", store.query)
    monkeypatch.setattr(cs, "table_present", lambda *a, **k: False)
    monkeypatch.setattr(asd, "ensure_table", lambda *a, **k: (_ for _ in ()).throw(AssertionError("no write")))
    now = lambda: dt.datetime(2026, 12, 18, 7, 37, tzinfo=UTC)  # noqa: E731
    out = tmp_path / "p.json"
    assert pr.main(["--out", str(out)], session=object(), now_fn=now) == 0
    rep = json.loads(out.read_text())
    assert rep["last_day"] == "2026-12-17" and rep["by_state"]["closed"] >= 1 and "digest" not in out.read_text()
    logged = capsys.readouterr().out
    assert "paper recommendations to 2026-12-17" in logged and "ZP" not in logged and store.loads == []
    # write: episodes, read back, then the run row; an identical second run writes nothing
    monkeypatch.setattr(asd, "ensure_table", lambda *a, **k: None)
    monkeypatch.setattr(asd, "load", store.load)
    assert pr.main(["--write", "--out", str(out)], session=object(), now_fn=now) == 0
    assert store.loads == [pr.TABLE_EPISODES, pr.TABLE_RUNS]
    run = store.tables[pr.TABLE_RUNS][0]
    assert run["episodes_n"] == len(store.tables[pr.TABLE_EPISODES]) and run["report_sha256"] == pr._sha(run["report"])
    assert pr.main(["--write", "--out", str(out)], session=object(), now_fn=now) == 0
    assert store.loads == [pr.TABLE_EPISODES, pr.TABLE_RUNS] and "not written again" in capsys.readouterr().out
    # an episode write that never got its run row is ignored by the next run
    store.tables[pr.TABLE_EPISODES].append(dict(store.tables[pr.TABLE_EPISODES][0], run="pr-20261218T090000Z-0000aaaa"))
    prior, eps = pr.last_complete(lambda sql: store.query(None, None, None, sql), "p", "d")
    assert prior["run"] == run["run"] and all(e["run"] == run["run"] for e in eps)
    monkeypatch.setenv("TFB_PAPER_RECS", "off")
    assert pr.main([], session=object(), now_fn=now) == 0


# PR10
def test_pr10_workflow_pin_ci():
    wf = (ROOT / ".github" / "workflows" / "paper_recommendations.yml").read_text(encoding="utf-8")
    assert "python scripts/paper_recommendations.py" in wf and "TFB_PAPER_RECS" in wf and "persist-credentials: false" in wf
    assert "contents: read" in wf and not re.search(r"\b[A-Z]{1,5}\.US\b", wf)
    assert "TFB_PAPER_RECS_WRITE" in wf and "--universe" in wf
    run = wf.split("📌 Run", 1)[1]
    assert "ARGS=(--out paper_recommendations.json --universe)" in run       # no --write by default, scheduled or not
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("paper_recommendations", "1.4.3", "paper recommendations")' in pins and pr.__version__ == "1.4.3"
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_paper_recommendations.py \\") == 1
    for suite in ("test_paper_recommendations_review.py", "test_paper_lifecycle_45b.py",
                  "test_paper_publication_45b4e3e6.py", "test_paper_rank_review.py",
                  "test_paper_endpoint_evidence_4b21f4ee.py", "test_paper_freeze_4b21.py",
                  "test_paper_rank_consistency_4b21.py", "test_paper_halt_rotation_8b4b15e3.py",
                  "test_restore_8b4.py", "test_paper_bench_frozen_halt.py"):
        assert ci.count("tests/%s \\" % suite) == 1
