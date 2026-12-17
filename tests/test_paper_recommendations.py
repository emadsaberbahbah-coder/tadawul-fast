"""paper_recommendations 1.0.0 - every buy the page gives, held four weeks (ChatGPT's P1 ruling, 18 Dec 2026).

Every symbol here is invented (ZP...). No real share, label or price appears.

PR1 formations are the last NYSE session of each week (portfolio_evidence's calendar), Thanksgiving week included
PR2 the label of a formation: the latest capture after its close and before the next open; never a later one
PR3 a recommendation: new names enter; a held name labelled again is re-selected, not added and not reset;
    the exit is the entry open of the fourth formation that follows; after it, the name may enter again
PR4 a formation without a Global_Markets capture adds nothing; a name labelled on Market_Leaders only counts
PR5 the result: adjusted opens, 0.30% a side, SPY and RSP over the same opens; an open one is marked at its last close
PR6 states: pending, no_bars (the data are missing), unfilled (no valid bar at the entry open), exit_unpriced
PR7 the source: the deep set's bars when they reach the entry, else the research history
PR8 the report and the log hold counts and averages, never a symbol
PR9 main() on stand-in queries: the whole path, nothing written without --write
PR10 the workflow, the deployment pin and the CI list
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
def test_pr2_label_window():
    f, e = "2026-11-06", "2026-11-09"
    close, nxt = CAL.close_at(f), CAL.open_at(e)
    caps = [close - dt.timedelta(minutes=1), close + dt.timedelta(hours=2), nxt - dt.timedelta(hours=1), nxt + dt.timedelta(minutes=1)]
    assert pr.label_at(caps, close, nxt) == caps[2]
    assert pr.label_at(caps[:1] + caps[3:], close, nxt) is None


def world():
    """Labels: ZP1 every week, ZP2 in weeks 1 and 6, ZP3 in week 2 on Market_Leaders only; no capture for week 4."""
    fs = [f for f, _e in FORMS]
    caps = {GM: [], ML: []}
    lab = {}
    for k, f in enumerate(fs[:8]):
        if k == 3:
            continue                                               # no capture for the 4th formation
        t = after_close(f)
        caps[GM].append(t)
        caps[ML].append(t)
        names = ["ZP1.US"] + (["ZP2.US"] if k in (0, 5) else [])
        lab[(GM, t)] = names
        if k == 1:
            lab[(ML, t)] = ["ZP3.US"]
    return fs, caps, lab


# PR3 / PR4
def test_pr3_pr4_build():
    fs, caps, lab = world()
    forms = FORMS[:8]
    rows, recs = pr.build(forms, CAL, caps, lab)
    by = [(r["symbol"], r["formation"], r["exit_formation_index"]) for r in recs]
    assert by == [("ZP1.US", fs[0], 4), ("ZP2.US", fs[0], 4), ("ZP3.US", fs[1], 5), ("ZP1.US", fs[4], 8), ("ZP2.US", fs[5], 9)]
    zp1 = recs[0]
    assert zp1["reselected"] == 2                                   # weeks 2 and 3; week 4 had no capture
    assert [r["new"] for r in rows[:6]] == [2, 1, 0, 0, 1, 1]
    assert rows[3]["note"].startswith("no capture") and rows[3]["new"] == 0
    assert zp1["exit"] == forms[4][1]                               # the entry open of the 4th formation after
    assert rows[1]["labelled"] == 2                                 # ZP1 on Global_Markets, ZP3 on Market_Leaders
    caps_ml_only = {ML: caps[ML]}
    rows2, recs2 = pr.build(forms, CAL, caps_ml_only, lab)
    assert recs2 == [] and all(r.get("note", "").startswith("no capture") for r in rows2)


# PR5 / PR6 / PR7
def test_pr5_to_pr7_price():
    fs, caps, lab = world()
    forms = FORMS[:10]
    rows, recs = pr.build(forms, CAL, caps, lab)
    e0, x0 = forms[0][1], forms[4][1]

    def zp1(i, d):
        return 100.0 if d < x0 else 110.0                          # +10% from entry open to exit open

    spy = bars("SPY.US", lambda i, d: 400.0 if d < x0 else 404.0)  # +1%
    rsp = bars("RSP.US", lambda i, d: 200.0 if d < x0 else 203.0)  # +1.5%
    deep = pr.group(bars("ZP1.US", zp1) + spy + rsp)
    zp2_missing_entry = (bars("ZP2.US", lambda i, d: None if d == e0 else 50.0, volume=10.0)
                         + bars("ZP2.US", lambda i, d: 50.0 if d == e0 else None, volume=0.0))   # a filler bar is not a fill
    research = pr.group(zp2_missing_entry)
    bench = {"SPY.US": deep["SPY.US"], "RSP.US": deep["RSP.US"]}
    last = forms[6][1]                                              # the data reach the 7th entry session
    pr.price(recs, deep, research, bench, last, forms)
    a = recs[0]
    assert a["state"] == "closed" and a["source"] == "deep" and a["gross"] == pytest.approx(0.10)
    assert a["net"] == pytest.approx(1.10 * 0.997 / 1.003 - 1)
    assert a["spy"] == pytest.approx(0.01) and a["rsp"] == pytest.approx(0.015)
    assert a["excess_spy"] == pytest.approx(a["net"] - 0.01)
    assert recs[1]["state"] == "unfilled" and recs[1]["source"] == "research"   # no valid bar at its entry open
    assert recs[2]["state"] == "no_bars"                            # ZP3 has no bars anywhere
    b = recs[3]                                                     # ZP1 again from the 5th formation: open
    assert b["state"] == "open" and b["marked_on"] == last and b["gross"] == pytest.approx(0.0)
    assert b["weeks_held"] == 2
    assert recs[4]["state"] in ("open", "unfilled")
    later = [dict(r) for r in recs]
    pr.price(later, deep, research, bench, forms[0][0], forms)     # data end before every entry
    assert all(r["state"] == "pending" for r in later)
    gap = pr.group(bars("ZP1.US", lambda i, d: None if d == x0 else 100.0))
    one = [dict(recs[0])]
    pr.price(one, gap, {}, bench, last, forms)
    assert one[0]["state"] == "exit_unpriced"
    # PR7: deep bars that start after the entry fall back to the research history
    late = pr.group(bars("ZP1.US", lambda i, d: 100.0 if d > e0 else None))
    hist = pr.group(bars("ZP1.US", lambda i, d: 100.0))
    src, name = pr.pick_source(late["ZP1.US"], hist["ZP1.US"], e0)
    assert name == "research"
    assert pr.pick_source(hist["ZP1.US"], None, e0)[1] == "deep"


# PR8
def test_pr8_report_has_no_symbol():
    fs, caps, lab = world()
    forms = FORMS[:10]
    rows, recs = pr.build(forms, CAL, caps, lab)
    deep = pr.group(bars("ZP1.US", lambda i, d: 100.0 + i) + bars("SPY.US", lambda i, d: 400.0) + bars("RSP.US", lambda i, d: 200.0))
    pr.price(recs, deep, {}, {"SPY.US": deep["SPY.US"], "RSP.US": deep["RSP.US"]}, forms[6][1], forms)
    rep = pr.report(rows, recs, forms[6][1])
    text = json.dumps(rep) + "\n".join(pr.summary(rep))
    assert not re.search(r"ZP\d", text)
    assert rep["recommendations"] == 5 and rep["closed"]["n"] == 1 and rep["formations_without_capture"] == 3       # the 4th, 9th and 10th
    assert rep["closed"]["beat_spy"] == 1.0
    assert rep["rules"]["hold_formations"] == 4 and rep["rules"]["cost_per_side"] == 0.003


# PR9
class _Q:
    def __init__(self, caps, labels, deep, research):
        self.caps, self.labels, self.deep, self.research = caps, labels, deep, research

    def __call__(self, session, project, location, sql, label=None, **kw):
        if "SELECT DISTINCT source_page" in sql:
            return self.caps
        if "status = 'INVESTABLE'" in sql:
            return self.labels
        if "symbol_bars_daily" in sql:
            return self.deep
        if "research_stock_bars" in sql:
            return self.research
        raise AssertionError(sql[:60])


def test_pr9_main(monkeypatch, tmp_path, capsys):
    import capture_safety as cs
    import archive_symbol_deep as asd
    fs, caps, lab = world()
    iso = lambda t: t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")  # noqa: E731
    cap_rows = [{"source_page": pg, "captured_at": iso(t)} for pg, ts in caps.items() for t in ts]
    lab_rows = [{"source_page": pg, "symbol": s, "captured_at": iso(t)} for (pg, t), names in lab.items() for s in names]
    upto = [d for d in SESS if d <= "2026-12-16"]
    deep = (bars("ZP1.US", lambda i, d: 100.0 + i, days=upto) + bars("SPY.US", lambda i, d: 400.0, days=upto)
            + bars("RSP.US", lambda i, d: 200.0, days=upto))
    monkeypatch.setattr(cs, "query_all", _Q(cap_rows, lab_rows, deep, []))
    monkeypatch.setattr(asd, "ensure_table", lambda *a, **k: (_ for _ in ()).throw(AssertionError("no write")))
    now = lambda: dt.datetime(2026, 12, 17, 23, 0, tzinfo=UTC)  # noqa: E731
    out = tmp_path / "p.json"
    assert pr.main(["--out", str(out)], session=object(), now_fn=now) == 0
    rep = json.loads(out.read_text())
    assert rep["last_day"] == "2026-12-16" and rep["recommendations"] == 5 and rep["by_state"]["closed"] >= 1
    logged = capsys.readouterr().out
    assert "paper recommendations to 2026-12-16" in logged and "ZP" not in logged
    monkeypatch.setenv("TFB_PAPER_RECS", "off")
    assert pr.main([], session=object(), now_fn=now) == 0


# PR10
def test_pr10_workflow_pin_ci():
    wf = (ROOT / ".github" / "workflows" / "paper_recommendations.yml").read_text(encoding="utf-8")
    assert "python scripts/paper_recommendations.py" in wf and "TFB_PAPER_RECS" in wf and "persist-credentials: false" in wf
    assert "contents: read" in wf and not re.search(r"\b[A-Z]{1,5}\.US\b", wf)
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("paper_recommendations", "1.0.0", "paper recommendations")' in pins and pr.__version__ == "1.0.0"
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_paper_recommendations.py \\") == 1
