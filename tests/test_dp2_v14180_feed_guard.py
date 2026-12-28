"""27_Decision_Pages_v2 v1.4.18 [FEED-GUARD]: run the native harness (the REAL files 27 and 31 in one vm, their formulas
and rules evaluated; the v1.4.17 base rebuilt from tests/js/dp2_edits_v14180.json, SHA-256 pinned) so the whole-suite CI
job collects it. Mirrors tests/test_dp2_v14170_inception_twr.py."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "tests" / "test_dp2_v14180_feed_guard.js"


def node_binary():
    for candidate in (os.environ.get("TFB_TEST_NODE", ""), shutil.which("node") or "", "/opt/node22/bin/node"):
        if candidate and os.path.exists(candidate):
            return candidate
    return None


def test_dp2_v14180_feed_guard_native_harness():
    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    result = subprocess.run([node, str(HARNESS)], cwd=ROOT, capture_output=True, text=True, timeout=600)
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.rstrip().endswith("PASS 28/28"), result.stdout[-2000:]


def test_the_plan_reads_a_page_that_no_longer_stands_as_a_page_without_an_order():
    """The Today Action Plan reads both v2 pages back. After the decisions table has changed the pages show no decision:
    they stay a mirror of the plan (no size of their own), and this page's own rule, which stays on show as analysis,
    is not taken for a second opinion that asks for a sale."""
    from scripts import today_action_plan as tap

    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    result = subprocess.run([node, str(HARNESS)], cwd=ROOT, capture_output=True, text=True, timeout=300,
                            env={**os.environ, "DP2_PAGES": "1"})
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-2000:]
    pages = json.loads(result.stdout)
    top, gone = tap.read_top10_v2(pages["standing"]["t10"]), tap.read_top10_v2(pages["ended"]["t10"])
    assert top["read"] and top["mirror"] and gone["read"] and gone["mirror"]
    assert (top["seats"][pages["buy"]]["ticket"], top["seats"][pages["buy"]]["shares"]) == (63131.0, 6313.0)
    assert list(gone["seats"]) == list(top["seats"]) and set(pages["seats"]) <= set(gone["seats"])
    assert all(s["ticket"] == 0.0 and s["shares"] == 0.0 for s in gone["seats"].values())
    ours, held = tap.read_pf_v2(pages["standing"]["pd"]), tap.read_pf_v2(pages["ended"]["pd"])
    assert ours["built"] == held["built"] == "2026-11-02 09:24"
    for rows in (ours["rows"], held["rows"]):
        assert all(rows[s]["final"] for s in pages["hold"])
    dropped = pages["hold"][1]
    assert held["rows"][dropped]["verb"] == "SELL"          # its own rule reads a stop hit, and stays readable as analysis
    assert "DECISION UNAVAILABLE" in " ".join(c for r in pages["ended"]["pd"] for c in r)
    holdings = [{"symbol": s, "action": "HOLD", "stop": 14.0, "broker_stop": None} for s in pages["hold"]]
    assert tap.align_holdings(holdings, {"read": False}, held, 1.0) == []


def test_the_plan_finds_its_order_on_the_v2_page_whatever_the_seats_are_called():
    """read_top10_v2 takes the last row of a name as its seat, and align() looks a pick up under the plan's own spelling. The one ticket
    of a purchase has to survive both: with two seats of a security, under any spelling, and after the plan has withdrawn the purchase
    (the page still shows the earlier order: the hard warning and its late-copy reading have to come)."""
    from scripts import today_action_plan as tap

    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    result = subprocess.run([node, str(HARNESS)], cwd=ROOT, capture_output=True, text=True, timeout=300,
                            env={**os.environ, "DP2_PAGES": "1"})
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-2000:]
    cases = json.loads(result.stdout)["tickets"]
    assert len(cases) == 9
    unread = {"read": False, "seats": {}}
    for case in cases:
        sym, said = case["plan"], (case["plan"], case["listed"])
        page, gone = tap.read_top10_v2(case["standing"]), tap.read_top10_v2(case["ended"])
        assert page["read"] and page["mirror"], said
        assert [s for s, y in page["seats"].items() if y["ticket"] or y["shares"]] == [sym], said
        assert (page["seats"][sym]["ticket"], page["seats"][sym]["shares"]) == (27722.0, 222.0), said
        assert [s for s in page["seats"] if s.startswith("ZQD")] == [sym], said          # no second name of it for Final_Decisions
        pick = {"symbol": sym, "status": "OPEN", "qty": 222}
        stands = tap.align({"is_today": True, "picks": [pick], "pipeline": []}, unread, page)
        assert [(a["symbol"], a["level"], a["copy"]) for a in stands] == [(sym, "soft", [tap.V2_TAB])], said
        withdrawn = tap.align({"is_today": True, "picks": [], "pipeline": []}, unread, page)
        assert [(a["symbol"], a["level"], a["late_copy"]) for a in withdrawn] == [(sym, "hard", True)], said
        assert "DO NOT BUY from %s" % tap.V2_TAB in withdrawn[0]["reading"], said
        assert list(gone["seats"]) == list(page["seats"]) and not any(y["ticket"] or y["shares"] for y in gone["seats"].values()), said
        assert tap.align({"is_today": True, "picks": [], "pipeline": []}, unread, gone) == [], said


def test_the_brokers_name_of_a_security_is_the_one_that_ibkr_capture_reads():
    """dp2BrokerKey_ gives an order of the capture to a holding. It may prove less than scripts/ibkr_capture.py security_of() (then the
    page asks to verify), never something else: its QQA.L is the class L, and what it calls by one name is one security there."""
    from core.symbols.security import security_key
    from scripts.ibkr_capture import security_of

    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    tickers = ["ZQA", "ZQAB", "Q", "QQ1", "ZQABC", "ZQABCD", "NG", "PL", "LINK", "BTC", "GC", "EUR", "DJI", "2222", "0440", "US", "NYSE"]
    tails = [""] + [sign + c for sign in "-./ " for c in ("A", "B", "C", "F", "K", "L", "N", "P", "V", "X", "AA", "WS", "PR", "PR A", "US", "SR", "TO", "HK")]
    names = sorted({t + a + b for t in tickers for a in tails for b in ("", ".US", " US", "-US", " ", ".")} | {"", "AN ORDER", "ZQA  B", "ZQA--B", "^ZQA", "ZQA=F"})
    code = ("const vm=require('vm'),fs=require('fs');const c={Logger:{log(){}}};vm.createContext(c);"
            "for(const f of ['31_Final_Decision_Column.gs','27_Decision_Pages_v2.gs'])vm.runInContext(fs.readFileSync('apps_script/'+f,'utf8'),c);"
            "console.log(JSON.stringify(%s.map(w=>[c.dp2BrokerKey_(w),c.dp2SecKey_(w)])));" % json.dumps(names))
    done = subprocess.run([node, "-"], input=code, cwd=ROOT, capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stderr
    said = {w: (a, b) for w, (a, b) in zip(names, json.loads(done.stdout))}
    proven = {w: a for w, (a, _) in said.items() if a}
    assert all(said[w][0] == "ZQA-B.US" for w in ("ZQA B", "ZQA.B", "ZQA-B", "ZQA/B", "ZQA.B.US")) and said["ZQA.L"][0] == "ZQA-L.US"
    assert not any(said[w][0] for w in ("", "AN ORDER", "ZQA WS", "ZQA PR A", "ZQA.TO", "2222.SR", "ZQA  B", "ZQA--B", "^ZQA", "ZQA=F"))
    wrong = {w: (a, security_of(w)) for w, a in proven.items() if security_key(a) != security_of(w)}
    assert not wrong, dict(list(wrong.items())[:12])
    crossed = {(w, b): (security_of(w), security_key(b)) for w, a in proven.items() for b, (_, k) in said.items() if a == k and security_of(w) != security_key(b)}
    assert not crossed, dict(list(crossed.items())[:12])
    assert len(names) > 5_000 and len(proven) > 400, (len(names), len(proven))


def test_the_page_never_takes_an_order_for_more_than_ibkr_capture_does():
    """dp2BrokerRows_ and dp2PosBracket_ against parse(), _look_alike(), by_security() and sale_doubt() of scripts/ibkr_capture.py, over
    captures of one to three rows whose fields are drawn from plain and from odd words. Where the page has no doubt, the reader has none
    either, and both see the same stops and limits, at once and ten days later. Where the page asks to verify it may ask for more."""
    import datetime as dt
    import random

    from core.symbols.security import security_key
    from scripts import ibkr_capture as cap

    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    draw = random.Random(149)

    def pick(plain, odd, rate):
        return draw.choice(odd) if draw.random() < rate else draw.choice(plain)

    def order(rate):
        kind = draw.choice(["STOP", "STOP", "LIMIT", "STOP LIMIT"])
        n, px = draw.choice([25, 50, 1250]), draw.choice(["15.00", "14.5", "1,015.00"])
        words = {"STOP": "%s %s" % (draw.choice(["STP", "Stop"]), px), "LIMIT": "%s %s" % (draw.choice(["Limit", "LMT"]), px), "STOP LIMIT": "STP LMT %s 14.00" % px}[kind]
        name = pick(["ZQA B", "ZQA B", "ZQA.B", "ZQA-B", "ZQA/B", "ZQA B.US", "ZQA", "ZQA.US", "ZQAB"], ["ZQA WS", "?", "", "ZQA PR A", "ZQA.C", "2222", "ZQA.", "THE ZQA"], rate)
        side = pick(["SELL"], ["BUY", "", None, "Sell ", "SHORT", True], rate)
        text = "%s %s %s" % (pick(["Sell", "SELL"], ["Buy", "Sold", "Bought", "Short", ""], rate), pick([str(n), format(n, ",")], ["40", "5,0", "", str(n) + ".0"], rate), name)
        if draw.random() < 0.4:
            text += " " + pick([words], ["STP 17.00", "TRAIL 3", words + " IOC", words + " GTC", "MARKET", "STP"], rate)
        o = {"order_status": pick(["NEW", "SUBMITTED", "REPLACED", "Pre-Submitted", "PARTIALLY_FILLED", "WORKING"],
                                  ["PENDING_CANCEL", "PENDING_SUBMIT", "", None, "CANCELLED", "FILLED", "NOT_WORKING", "INACTIVE", "Api Cancelled", "NEW?"], rate),
             "order_type": pick([kind, kind.replace("STOP", "STP").replace("LIMIT", "LMT"), kind.replace(" ", "_")], ["", None, "TRAIL", "MARKET", "STOP", "LIMIT"], rate),
             "side": side, "primary_description": text,
             "secondary_description": pick(["%s, GTC" % words, "%s GTC" % words, "GTC", "%s, Good Till Canceled" % words],
                                           ["%s, Day" % words, words, "", None, "%s, CANCELLED" % words, "STP 90, GTC", "GTC IOC", "%s, MARKET, GTC" % words, "%s, Good Till Date" % words], rate),
             "total_shares_qty": pick([n, str(n)], [None, "", 0, 60, True, "5,0", -n], rate),
             "remaining_shares_qty": pick([n, str(n)], [None, "", 0, 60, 10, "x"], rate), "order_time": "2026-11-02T06:00:00Z"}
        if draw.random() < 0.6:
            o["cum_shares_qty"] = pick([0, "0"], [10, 60, "", None, n], rate)
        if kind != "STOP" and draw.random() < 0.7:
            o["limit_price"] = pick(["14.00" if kind == "STOP LIMIT" else px, "14" if kind == "STOP LIMIT" else px], ["13", 0, "5,5", -1, ""], rate)
        elif draw.random() < 0.2:
            o["limit_price"] = pick([None, "", 0], ["14"], rate)
        for field, rate_of, values in (("order_id", 0.85, [808, 809, "0808", 810, 811, 0]), ("perm_id", 0.3, [7, 8, "7"]), ("permanent_id", 0.1, [7, 9]), ("client_id", 0.3, [0, 3])):
            if draw.random() < rate_of:
                o[field] = draw.choice(values)
        return {k: v for k, v in o.items() if not (v is None and draw.random() < 0.5)}

    captures = [[order(rate) for _ in range(draw.choice([1, 1, 2, 3]))] for rate in (0.0, 0.03, 0.08, 0.2) for _ in range(6_000)]
    holdings = ["ZQA-B.US", "ZQA/B", "ZQA.US", "ZQA"]
    code = ("const vm=require('vm'),fs=require('fs');const c={Logger:{log(){}}};vm.createContext(c);"
            "for(const f of ['31_Final_Decision_Column.gs','27_Decision_Pages_v2.gs'])vm.runInContext(fs.readFileSync('apps_script/'+f,'utf8'),c);"
            "const out=%s.map(os=>{const rows=c.dp2BrokerRows_(os.map(o=>({raw:o,placed:''})));return %s.map(h=>{const b=c.dp2PosBracket_(rows,h);return [b.doubt,b.stop,b.stopQty,b.tp,b.tpQty];});});"
            "const text=Buffer.from(JSON.stringify(out));for(let at=0;at<text.length;)at+=fs.writeSync(1,text,at);") % (json.dumps(captures), json.dumps(holdings))
    done = subprocess.run([node, "-"], input=code, cwd=ROOT, capture_output=True, text=True, timeout=240)
    assert done.returncode == 0, done.stderr[-2000:]
    at = dt.datetime(2026, 11, 2, 6, 0, tzinfo=dt.timezone.utc)
    clean = covered = asked = 0
    for orders, pages in zip(captures, json.loads(done.stdout)):
        sent = {"schema": cap.SCHEMA, "captured_at": "2026-11-02T06:00:00Z", "balances": {"balances": [{"currency": "USD", "cash_balance": 1.0}]},
                "positions": {"positions": []}, "orders": {"orders": orders}}
        for later in (dt.timedelta(minutes=1), dt.timedelta(days=10)):
            read = cap.parse(sent, at, at + later)
            assert read["ok"], read["reason"]
            whole = cap.by_security(read)
            for holding, (doubt, stop, stop_qty, tp, tp_qty) in zip(holdings, pages):
                key = security_key(holding)
                open_sales = [o for o in read["unread"] if cap.sale_doubt(o) and (not o.get("symbol") or cap.security_of(o["symbol"]) == key)]
                if doubt:
                    asked += 1
                    continue
                clean += 1
                covered += bool(stop_qty)
                assert not cap.unsure_stops(whole, key) and not open_sales, (holding, orders, whole["stops_unsure"], open_sales)
                assert cap.stop_cover(whole, key) == (stop, stop_qty), (holding, orders, cap.stop_cover(whole, key), stop, stop_qty)
                limits = whole["limits"].get(key) or []                  # a price of None: the reader takes a limit from its own field alone
                assert sum(q for _, q in limits) == tp_qty and (any(px in (tp, None) for px, _ in limits) if limits else tp is None), (holding, orders, limits, tp, tp_qty)
    assert covered > 20_000 and asked > 20_000 and clean > 60_000, (covered, asked, clean)


@pytest.mark.parametrize("files", [("31_Final_Decision_Column.gs", "27_Decision_Pages_v2.gs"), ("27_Decision_Pages_v2.gs",)], ids=["with file 31", "without file 31"])
def test_a_decision_goes_from_one_spelling_to_another_only_where_core_symbols_security_says_the_same(files):
    """dp2SecKey_ gives a decision to a row that spells the security another way. File 31's fdcSecurity_ only tells possible doubles
    (it may be too wide); here every pair of spellings that is taken for one security must be one by security_key() too."""
    from core.symbols.normalize import EXCHANGE_SUFFIXES
    from core.symbols.security import security_key

    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    same = [("ZQA", "ZQA.US"), ("zqa", "ZQA.US"), ("ZQA/B", "ZQA-B.US"), ("ZQA/B.US", "ZQA-B.US"), ("ZQA.B", "ZQA-B"), ("ZQA.B.US", "ZQA/B")]
    if len(files) == 1:
        same = same[:4]                      # a class after a dot may be an exchange: file 31 has the list
    other = [("ZQA/WS", "ZQA-WS.US"), ("ZQA/AA.US", "ZQA-AA.US"), ("ZQAB.US", "ZQA-B.US"), ("ZQA.L", "ZQA-L.US"), ("ZQA", "ZQA-B")]
    tickers = ["ZQA", "ZQAB", "Q", "QQ1", "ZQABC", "ZQABCD", "NG", "PL", "LINK", "BTC", "GC", "EUR", "DJI", "2222", "0440", "US", "NYSE"]
    classes = ["", *(sign + c for sign in "-./ " for c in ("A", "B", "C", "F", "K", "L", "N", "P", "V", "X", "AA", "WS", "WT", "RT", "UN", "PR", "PRC", "USD", "US", "EUR", "BTC"))]
    venues = ["", ".US", ".PRC", ".INDX", ".CC", ".IS", ".LS", ".X", ".PK", ".STOCK", ".ETF", "=F", *sorted(EXCHANGE_SUFFIXES)]
    words = sorted({w for pair in same + other for w in pair} | {b + t + c + v for b in ("", "NYSE:", "LSE:", "COMM:", "^") for t in tickers for c in classes for v in venues})
    code = ("const vm=require('vm'),fs=require('fs');const c={Logger:{log(){}}};vm.createContext(c);"
            "for(const f of %s)vm.runInContext(fs.readFileSync('apps_script/'+f,'utf8'),c);"
            "console.log(JSON.stringify(%s.map(w=>c.dp2SecKey_(w))));" % (json.dumps(files), json.dumps(words)))
    done = subprocess.run([node, "-"], input=code, cwd=ROOT, capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stderr
    said = dict(zip(words, json.loads(done.stdout)))
    assert all(said[a] and said[a] == said[b] for a, b in same), {w: said[w] for pair in same for w in pair}
    assert all(said[a] != said[b] for a, b in other), {w: said[w] for pair in other for w in pair}
    groups: dict = {}
    for w in words:
        if said[w]:
            groups.setdefault(said[w], []).append(w)
    crossed = {k: v for k, v in groups.items() if len(v) > 1}
    wrong = {k: {w: security_key(w) for w in v} for k, v in crossed.items() if len({security_key(w) for w in v}) > 1}
    assert not wrong, dict(list(wrong.items())[:12])
    assert len(words) > 50_000 and len(crossed) > 60 and sum(map(len, crossed.values())) > 150, (len(words), len(crossed), sum(map(len, crossed.values())))
