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
    assert result.stdout.rstrip().endswith("PASS 36/36"), result.stdout[-2000:]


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


def drawn_orders(seed, each):
    """Lists of one to three orders as a capture has them, drawn from plain and from odd words, lists, other types and texts with a line break."""
    import random

    draw = random.Random(seed)

    def pick(plain, odd, rate):
        return draw.choice(odd) if draw.random() < rate else draw.choice(plain)

    def order(rate):
        kind = draw.choice(["STOP", "STOP", "LIMIT", "STOP LIMIT"])
        n, px = draw.choice([25, 50, 1250]), draw.choice(["15.00", "14.5", "1,015.00"])
        words = {"STOP": "%s %s" % (draw.choice(["STP", "Stop"]), px), "LIMIT": "%s %s" % (draw.choice(["Limit", "LMT"]), px), "STOP LIMIT": "STP LMT %s 14.00" % px}[kind]
        name = pick(["ZQA B", "ZQA B", "ZQA.B", "ZQA-B", "ZQA/B", "ZQA B.US", "ZQA", "ZQA.US", "ZQAB"], ["ZQA WS", "?", "", "ZQA PR A", "ZQA.C", "2222", "ZQA.", "THE ZQA"], rate)
        side = pick(["SELL"], ["BUY", "", None, "Sell ", "SHORT", True, ["SELL"]], rate)
        text = "%s %s %s" % (pick(["Sell", "SELL"], ["Buy", "Sold", "Bought", "Short", ""], rate), pick([str(n), format(n, ",")], ["40", "5,0", "", str(n) + ".0"], rate), name)
        if draw.random() < 0.4:
            text += " " + pick([words], ["STP 17.00", "TRAIL 3", words + " IOC", words + " GTC", "MARKET", "STP"], rate)
        o = {"order_status": pick(["NEW", "SUBMITTED", "REPLACED", "Pre-Submitted", "PARTIALLY_FILLED", "WORKING"],
                                  ["PENDING_CANCEL", "PENDING_SUBMIT", "", None, "CANCELLED", "FILLED", "NOT_WORKING", "INACTIVE", "Api Cancelled", "NEW?", ["NEW"], 1], rate),
             "order_type": pick([kind, kind.replace("STOP", "STP").replace("LIMIT", "LMT"), kind.replace(" ", "_")], ["", None, "TRAIL", "MARKET", "STOP", "LIMIT", ["STP"], {"kind": "STP"}], rate),
             "side": side, "primary_description": pick([text], [[text], text.replace(" ", "\n", 1), text + "\n", text.replace(" ", "\u00a0"), 7, None], rate / 4),
             "secondary_description": pick(["%s, GTC" % words, "%s GTC" % words, "GTC", "%s, Good Till Canceled" % words],
                                           ["%s, Day" % words, words, "", None, "%s, CANCELLED" % words, "STP 90, GTC", "GTC IOC", "%s, MARKET, GTC" % words, "%s, Good Till Date" % words, [words, "GTC"], "%s\nGTC" % words, "%s, GTC\n" % words, "%s\rGTC" % words, True], rate),
             "total_shares_qty": pick([n, str(n)], [None, "", 0, 60, True, "5,0", -n, [n], {}], rate),
             "remaining_shares_qty": pick([n, str(n)], [None, "", 0, 60, 10, "x", [n], str(n) + "\n0"], rate), "order_time": "2026-11-02T06:00:00Z"}
        if draw.random() < 0.6:
            o["cum_shares_qty"] = pick([0, "0"], [10, 60, "", None, n], rate)
        if kind != "STOP" and draw.random() < 0.7:
            o["limit_price"] = pick(["14.00" if kind == "STOP LIMIT" else px, "14" if kind == "STOP LIMIT" else px], ["13", 0, "5,5", -1, "", [px], True], rate)
        elif draw.random() < 0.2:
            o["limit_price"] = pick([None, "", 0], ["14"], rate)
        for field, rate_of, values in (("order_id", 0.85, [808, 809, "0808", 810, 811, 0] + ([[809], True, "8 08", 809.5] if rate else [])), ("perm_id", 0.3, [7, 8, "7"]), ("permanent_id", 0.1, [7, 9]), ("client_id", 0.3, [0, 3] + ([[3]] if rate else []))):
            if draw.random() < rate_of:
                o[field] = draw.choice(values)
        return {k: v for k, v in o.items() if not (v is None and draw.random() < 0.5)}

    return [[order(rate) for _ in range(draw.choice([1, 1, 2, 3]))] for rate in (0.0, 0.03, 0.08, 0.2) for _ in range(each)]


def test_the_page_never_takes_an_order_for_more_than_ibkr_capture_does():
    """dp2BrokerRows_ and dp2PosBracket_ against parse(), _look_alike(), by_security() and sale_doubt() of scripts/ibkr_capture.py, over
    captures of one to three rows whose fields are drawn from plain and from odd words, lists, other types and texts with a line break. Where the page has no doubt, the reader has none
    either, and both see the same stops and limits, at once and ten days later. Where the page asks to verify it may ask for more."""
    import datetime as dt

    from core.symbols.security import security_key
    from scripts import ibkr_capture as cap

    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    captures = drawn_orders(149, 6_000)
    holdings = ["ZQA-B.US", "ZQA/B", "ZQA.US", "ZQA"]
    code = ("const vm=require('vm'),fs=require('fs');const c={Logger:{log(){}}};vm.createContext(c);"
            "for(const f of ['31_Final_Decision_Column.gs','27_Decision_Pages_v2.gs'])vm.runInContext(fs.readFileSync('apps_script/'+f,'utf8'),c);"
            "const out=%s.map(os=>{const ib={sales:c.dp2BrokerRows_(os),held:{},there:null};return %s.map(h=>{const b=c.dp2PosBracket_(ib,h);return [b.doubt,b.stop,b.stopQty,b.tp,b.tpQty];});});"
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


def test_a_capture_that_ibkr_capture_does_not_read_is_none_for_the_page():
    """dp2CaptureWhy_ against parse(): the schema, the time and its zone, the time of the file, the balances and the two lists. A capture that
    the reader refuses proves nothing on the page either, and one that it reads is read (beside the ages, which are the page's own test), but
    for an amount in another currency that is no number: the reader takes it for nothing, the page does not."""
    import copy
    import datetime as dt

    from scripts import ibkr_capture as cap

    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    plain = {"schema": cap.SCHEMA, "captured_at": "2026-11-02T05:41:00Z", "balances": {"balances": [{"currency": "USD", "cash_balance": 1.0, "settled_cash": 1.0}]},
             "positions": {"positions": [{"contract_description": "ZQA", "position": 50}]}, "orders": {"orders": []}}
    minute = int(dt.datetime(2026, 11, 2, 5, 41, tzinfo=dt.timezone.utc).timestamp() * 1000)
    cases = [(plain, None), (plain, minute + 599_000), (plain, minute + 601_000), (plain, minute - 601_000), (None, None), ([], None), ("x", None)]

    def but(path, value, drop=False):
        c = copy.deepcopy(plain)
        at = c
        for k in path[:-1]:
            at = at[k]
        if drop:
            del at[path[-1]]
        else:
            at[path[-1]] = value
        cases.append((c, None))
    for t in ("2026-11-02T05:41:00+00:00", "2026-11-02T08:41:00+03:00", "2026-11-02T05:41:00.123456789Z", "2026-11-02T06:28:00Z", "2026-11-02T06:30:00Z", "2026-11-02T07:41:00Z", "2026-11-02T05:41:00", "2026-11-02 05:41:00Z",
              "2026-02-30T05:41:00Z", "2026-13-02T05:41:00Z", "2026-11-02T25:41:00Z", "2026-11-02T05:61:00Z", "2026-11-02T05:41Z", "2026-11-02T05:41:00z", "2026-11-02T05:41:00+0300", " 2026-11-02T05:41:00Z ", "", "x", None, 0, minute, [plain["captured_at"]], True):
        but(["captured_at"], t)
    for v in ("tfb.ibkr-capture/v2", "", None, 1, [cap.SCHEMA]):
        but(["schema"], v)
    for v in (None, [], {}, "x", {"balances": None}, {"balances": {}}, {"balances": []}, {"balances": [{"currency": "EUR", "cash_balance": 5}]}, {"balances": [{"currency": "USD"}]}, {"balances": [{"currency": "usd", "settled_cash": "1,000.5"}]},
              {"balances": [{"currency": "BASE", "cash_balance": 5}]}, {"balances": [{"currency": "USD", "cash_balance": 5}, {"currency": "EUR", "cash_balance": 0.004}]}, {"balances": [{"currency": "USD", "cash_balance": 5}, {"currency": "SAR", "cash_balance": "-7"}]},
              {"balances": [{"currency": "USD", "cash_balance": "x"}]}, {"balances": [{"currency": "USD", "cash_balance": True}]}, *({"balances": [{"currency": "USD", "cash_balance": 5}, {"currency": c, "cash_balance": q}]} for c in ("EUR", ["USD"], None, " USD")
                                                                                            for q in (".25", "1e3", "2.", "+7", "-.5", 0, "", None, "0.001", "1e-9", "1,0,0")), {"balances": [{"currency": ["USD"], "cash_balance": 5}]}, {"balances": [{"currency": "USD", "cash_balance": ".5"}]}):
        but(["balances"], v)
    for part in ("positions", "orders"):
        but([part], None, True)
        but([part, part], None, True)
        for v in (None, [], {}, "x", 0):
            but([part], v)
            but([part, part], v)
    now = dt.datetime(2026, 11, 2, 6, 24, tzinfo=dt.timezone.utc)
    code = ("const vm=require('vm'),fs=require('fs');const c={Logger:{log(){}},Utilities:{formatDate:(d,z)=>new Date(d.getTime()+(/York/.test(z)?-5:3)*3600000).toISOString().slice(0,16).replace('T',' ')}};vm.createContext(c);"
            "for(const f of ['31_Final_Decision_Column.gs','27_Decision_Pages_v2.gs'])vm.runInContext(fs.readFileSync('apps_script/'+f,'utf8'),c);"
            "console.log(JSON.stringify(%s.map(([j,t])=>c.dp2CaptureWhy_(vm.runInContext('('+JSON.stringify({ok:true,json:j,createdMs:t})+')',c),%d))));" % (json.dumps(cases), int(now.timestamp() * 1000)))
    done = subprocess.run([node, "-"], input=code, cwd=ROOT, capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr[-2000:]
    read = refused = 0
    for (capture, created), why in zip(cases, json.loads(done.stdout)):
        ours = cap.parse(capture, None if created is None else dt.datetime.fromtimestamp(created / 1000, dt.timezone.utc), now)
        assert ours["ok"] == (why == ""), (capture, created, ours["reason"], why)
        read, refused = read + (why == ""), refused + (why != "")
    assert read >= 8 and refused >= 45, (read, refused)


def test_where_the_plan_would_ask_to_check_first_the_page_does(monkeypatch):
    """One capture, read by both. The plan's own build() judges 2,500 drawn captures and writes its rows; the page reads those rows beside the very same
    capture. Wherever the plan's functions find something to check before a sale, a hold or a purchase, the page says so before the step, and the plan's words
    come back whole; only where the page can prove less of an order than the plan does may it keep them to itself."""
    import datetime as dt
    import re

    from scripts import ibkr_capture as cap
    from scripts import today_action_plan as tap

    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    monkeypatch.setattr(tap, "PAPER_ONLY", False)          # as the older suites have it: the purchase too
    places = [[["ZQA B", 50], ["ZQA", 50]], [["ZQA B", 50], ["ZQA", 50]], [["ZQA B", 50], ["ZQA", 50]], [["ZQA B", 25], ["ZQA B", 25], ["ZQA", 50.0]], [["ZQA B", 40], ["ZQA", "50"]], [["ZQA", 50]], [["ZQA B", 50], ["ZQA", 0]], [["ZQA B", 50], ["ZQA", 50], ["ZQAB", 5]]]
    sent = [{"schema": cap.SCHEMA, "captured_at": "2026-11-02T06:00:00Z", "balances": {"balances": [{"currency": "USD", "cash_balance": 90_000.0}]},
             "positions": {"positions": [{"contract_description": n, "position": q} for n, q in places[i % len(places)]]}, "orders": {"orders": orders if i % 9 else []}}
            for i, orders in enumerate(drawn_orders(150, 2_500))]
    names, now, k = ("ZQA-B.US", "ZQA.US", "ZQAB.US"), dt.datetime(2026, 11, 2, 6, 24, tzinfo=dt.timezone.utc), {"stale_h": 3.0, "stop_tol": 1.0, "pipeline": 5.0}
    head = ["Symbol", "Name", "Qty", "Entry", "Last close", "Live", "P/L %", "Highest close", "ATR %", "Gain at high (R)", "Stop", "Was", "Target", "Action", "Why", "Broker stop"]
    cases, checks = [], []
    for capture in sent:
        read = cap.parse(capture, None, now)
        assert read["ok"], read["reason"]
        held = tap.read_holdings([["HOLDINGS (2)"], head] + [[s, "a name", 50, 18, 20, 20, "1%", 21, 2.0, 0.3, 15, 15, 25, act, "a reason", ""] for s, act in zip(names, ("SELL", "HOLD"))] + [[], ["TODAY'S PLAN PICKS - per-stock levels (0)"], ["Symbol", "Entry", "Plan stop"]])
        plan = {"is_today": True, "quality": "VERIFIED", "pipeline": [], "picks": [{"symbol": names[2], "name": "a name", "status": "OPEN", "qty": 5.0, "zone_low": 1.0, "zone_high": 2.0, "stop": 0.5, "entry": 2.0, "price": 1.5, "tp1": 3.0, "rank": 1, "reason": "a reason"}]}
        seen = tap.apply_capture(held, plan, read, 30.0, now)
        assert seen["used"]
        d = tap.build(held, plan, {}, [], {"Exit_Plan": 0.1, "Daily_Plan": 0.1}, k, extra={"broker": seen, "cash": seen["cash"]})
        cases.append([tap.final_rows(tap.final_decisions(d, 1.0), "2026-11-02 09:00"), capture])
        by = {h["symbol"]: h for h in held}
        checks.append([bool(not by[s]["at_broker"] or abs(by[s]["broker_qty"] - 50) > 1e-6 or tap.sales_there(by[s], s == names[0])) for s in names[:2]] + [bool(
            names[2] in seen["open_orders"] or seen["maybe_buys"].get(names[2]) is not None or seen["unsure_buys"].get(names[2]) or seen["stop_doubts"].get(names[2])
            or seen["bare_sales"].get(names[2]) or seen["listed_sales"].get(names[2], 0) > 0 or read["positions"].get(names[2]))])
    code = ("const vm=require('vm'),fs=require('fs');const c={Logger:{log(){}},Utilities:{formatDate:(d,z)=>new Date(d.getTime()+(/York/.test(z)?-5:3)*3600000).toISOString().slice(0,16).replace('T',' ')}};vm.createContext(c);"
            "for(const f of ['31_Final_Decision_Column.gs','27_Decision_Pages_v2.gs'])vm.runInContext(fs.readFileSync('apps_script/'+f,'utf8'),c);vm.runInContext('Date.now=()=>%d;dp2PlanSaw_=()=>({at:\"2026-11-02 09:00\",why:\"\"})',c);"
            "console.log(JSON.stringify(%s.map(([t,j])=>{const fin=c.dp2FinalFromValues_(t);if(!fin.ok)throw Error(fin.why);fin.on=true;"
            "c.dp2FinBroker_(fin,{cap:{ok:true,json:j,createdMs:null}},[{symbol:'ZQA/B',shares:20},{symbol:'ZQA-B.US',shares:30},{symbol:'ZQA',shares:50}]);return %s.map(s=>fin.rows[s].todo);})));") % (int(now.timestamp() * 1000), json.dumps(cases), json.dumps(names))
    done = subprocess.run([node, "-"], input=code, cwd=ROOT, capture_output=True, text=True, timeout=240)
    assert done.returncode == 0, done.stderr[-2000:]
    seen = {"whole": 0, "after": 0, "kept back": 0}
    for (table, capture), first, page in zip(cases, checks, json.loads(done.stdout)):
        rows = {r[0]: r for r in table[1:]}
        for ask, name, shown in zip(first, names, page):
            dec, said = rows[name][1:3]
            kind = "whole" if shown == said else "after" if said in shown else "kept back"
            facts = (kind, dec, said, shown, capture["orders"], capture["positions"])
            if dec != "WATCH":
                seen[kind] += 1
            if kind == "whole":
                assert not ask or said.startswith(("Verify ", "First check at IBKR ", "The buy order for ")), facts
            else:
                doubt = r"may be of (this holding|it)|proves no working sale|may sell it|may already buy it|shares of it already" + ("|the stop orders there cover" if kind == "after" else "")
                assert shown.startswith("VERIFY AT IBKR FIRST (") and re.search(doubt, shown), facts
                assert kind == "kept back" or shown.endswith("). Then: " + said), facts
    assert seen["whole"] > 15_000 and seen["after"] > 5_000 and 100 < seen["kept back"] < 2_500, seen


def test_a_step_of_the_plan_is_not_repeated_once_the_facts_have_moved(monkeypatch):
    """Two captures of one minute around one decision, from end to end: the plan's own build() on the first one, its own page and table, and the page's
    reading of both beside the second one. If the plan would now say something else, its old words and their size are gone, whatever warning stands
    there; where it would say the same row again, they stay (behind an ordinary warning at most). With a capture of another minute they are gone too."""
    import datetime as dt

    from scripts import ibkr_capture as cap
    from scripts import today_action_plan as tap

    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    monkeypatch.setattr(tap, "PAPER_ONLY", False)          # as the older suites have it: the purchases too
    now, k = dt.datetime(2026, 11, 2, 6, 24, tzinfo=dt.timezone.utc), {"stale_h": 3.0, "stop_tol": 1.0, "pipeline": 5.0}

    def capture(there, orders, name="ZQA"):
        rows = [{"contract_description": name, "position": there or 0, **({} if there else {"daily_pnl": 12.5})}] if there is not None else []
        kinds = {"STP": ("STOP", "SELL", "Sell"), "LMT": ("LIMIT", "SELL", "Sell"), "BUY": ("LIMIT", "BUY", "Buy"), "END": ("STOP", "SELL", "Sell"), "LMX": ("LIMIT", "SELL", "Sell")}
        return {"schema": cap.SCHEMA, "captured_at": "2026-11-02T06:00:00Z", "balances": {"balances": [{"currency": "USD", "cash_balance": 90_000.0}]},
                "positions": {"positions": rows},
                "orders": {"orders": [{"order_id": 800 + n, "order_status": "PENDING_CANCEL" if t in ("END", "LMX") else "NEW", "order_type": kinds[t][0], "side": kinds[t][1], "total_shares_qty": q, "remaining_shares_qty": q, "primary_description": "%s %d %s" % (kinds[t][2], q, name),
                                       "secondary_description": "%s %.2f, GTC" % ("STP" if t in ("STP", "END") else "Limit", px), **({} if t in ("STP", "END") else {"limit_price": px})} for n, (t, q, px) in enumerate(orders)]}}

    def plan_of(act, last, held, book, sym):
        """What the plan writes on this capture: its table, the cells of its page that the page looks at, and the row of the security."""
        head = ["Symbol", "Name", "Qty", "Entry", "Last close", "Live", "P/L %", "Highest close", "ATR %", "Gain at high (R)", "Stop", "Was", "Target", "Action", "Why", "Broker stop"]
        holdings = tap.read_holdings([["HOLDINGS (1)"], head, [sym, "ZQA Corp", held, 18, last, last, "1%", 21, 2.0, 0.3, 15, 15, 25, act, "a reason", ""], [], ["TODAY'S PLAN PICKS - per-stock levels (0)"], ["Symbol", "Entry", "Plan stop"]]) if act else []
        picks = [] if act else [{"symbol": sym, "name": "ZQA Corp", "status": "OPEN", "qty": 222.0, "zone_low": 33.0, "zone_high": 33.3, "stop": 31.3, "entry": 33.3, "price": 33.1, "tp1": 40.0, "rank": 1, "reason": "a reason"}]
        plan = {"is_today": True, "quality": "VERIFIED", "picks": picks, "pipeline": []}
        broker = tap.apply_capture(holdings, plan, cap.parse(book, None, now), 30.0, now)
        assert broker["used"], broker
        d = tap.build(holdings, plan, {}, [], {"Exit_Plan": 0.1, "Daily_Plan": 0.1}, k, extra={"broker": broker, "cash": broker["cash"]})
        d["final"] = tap.final_decisions(d, k["stop_tol"])
        page = [[str(c) for c in r[:3]] for r in tap.page_rows(d, "2026-11-02 09:00", "Mon 2 Nov 2026", k)]
        table = tap.final_rows(d["final"], "2026-11-02 09:00")
        return {"table": table, "page": page, "row": [table[1][i] for i in (1, 2, 3, 4, 5, 6, 14)]}
    whole = [(q, q) for q in (50, 40, 49, 25)]                    # the shares of the ledger and at IBKR
    states = [(led, there, stops) for led, there in whole for stops in ([], [("STP", led, 15.0)], [("STP", led, 12.0)], [("STP", led // 2, 15.0)], [("STP", led + 10, 15.0)], [("STP", 20, 15.0), ("STP", led - 20, 15.0)], [("STP", led, 14.9)],
                                                                        [("STP", led, 16.0)], [("STP", led, 15.0), ("LMT", led, 25.0)], [("END", led, 15.0)], [("STP", led, 15.0), ("END", 5, 14.0)], [("STP", led, 15.0), ("LMX", led, 25.0)])]
    states += [(50, there, stops) for there in (0, None, 40) for stops in ([], [("STP", 50, 15.0)], [("LMT", 50, 25.0)], [("STP", 50, 15.0), ("LMT", 50, 25.0)], [("STP", 25, 15.0)], [("END", 50, 15.0)])]
    buys = [(0, there, orders) for there in (None, 222, 100) for orders in ([], [("BUY", 222, 33.3)], [("BUY", 222, 33.3), ("STP", 222, 31.3)], [("BUY", 222, 33.3), ("STP", 222, 29.0)], [("BUY", 222, 33.0)], [("BUY", 100, 33.3)],
                                                                           [("BUY", 222, 33.3), ("STP", 100, 31.3)], [("BUY", 222, 33.3), ("BUY", 222, 33.3)], [("STP", 222, 31.3)])]
    acts = (("HOLD", 20.0), ("HOLD", 14.0), ("RAISE STOP", 20.0), ("SELL", 14.0), ("TAKE PROFIT", 26.0))
    groups = [(act, last, states, "ZQA.US", "ZQA") for act, last in acts] + [(None, 0, buys, "ZQA.US", "ZQA")]
    groups += [(act, last, states[::3], "ZQA-WS.US", "ZQA-WS.US") for act, last in acts] + [(None, 0, buys, "ZQA-WS.US", "ZQA-WS.US")]      # a name that only its very letters prove
    sent = [{"sym": sym, "first": [plan_of(act, last, s[0], capture(s[1], s[2], name), sym) for s in each], "books": [[s[0], capture(s[1], s[2], name)] for s in each]} for act, last, each, sym, name in groups]
    code = ("const vm=require('vm'),fs=require('fs');const c={Logger:{log(){}},Utilities:{formatDate:(d,z)=>new Date(d.getTime()+(/York/.test(z)?-5:3)*3600000).toISOString().slice(0,16).replace('T',' ')}};vm.createContext(c);"
            "for(const f of ['31_Final_Decision_Column.gs','27_Decision_Pages_v2.gs'])vm.runInContext(fs.readFileSync('apps_script/'+f,'utf8'),c);vm.runInContext('Date.now=()=>%d;var page;dp2Sheet_=()=>({getLastRow:()=>page.length,getRange:()=>({getValues:()=>page})})',c);"
            "const read=(p,j,held,s)=>{c.page=p.page;const fin=c.dp2FinalFromValues_(p.table);if(!fin.ok)throw Error(fin.why);fin.on=true;c.dp2FinBroker_(fin,{cap:{ok:true,json:j,createdMs:null}},held?[{symbol:s==='ZQA.US'?'ZQA':s,shares:held}]:[]);const r=fin.rows[s];return [r.todo,r.qty,r.cost,r.limit];};"
            "const later=j=>Object.assign({},j,{captured_at:'2026-11-02T06:01:00Z'});"
            "console.log(JSON.stringify(%s.map(g=>g.first.map((p,i)=>[g.books.map(([held,j])=>read(p,j,held,g.sym)),read(p,later(g.books[i][1]),g.books[i][0],g.sym)]))));") % (int(now.timestamp() * 1000), json.dumps(sent))
    done = subprocess.run([node, "-"], input=code, cwd=ROOT, capture_output=True, text=True, timeout=240)
    assert done.returncode == 0, done.stderr[-2000:]
    kept = moved = bought = 0
    for group, answer, (_, _, each, _, _) in zip(sent, json.loads(done.stdout), groups):
        for i, (one, (pairs, newer)) in enumerate(zip(group["first"], answer)):
            dec, said, qty, limit = one["row"][:4]
            if dec == "WATCH":
                continue                                          # it asks for nothing
            checks = said.startswith(("Verify ", "Hold. Verify "))
            assert checks or (said not in newer[0] and newer[1:] == [None, None, ""]), (one["row"], newer)
            for j, (two, seen) in enumerate(zip(group["first"], pairs)):
                facts = (one["row"], two["row"], each[i], each[j], seen)
                if dec == "BUY" and each[j][1]:                  # shares that the plan does not count: whatever it says of the order, no size
                    assert said not in seen[0] and seen[1:] == [None, None, ""], facts
                elif one["row"] == two["row"] and (dec != "BUY" or i == j):
                    kept += 1
                    assert said in seen[0] and (seen[1] or "") == qty, facts
                elif one["row"] != two["row"] and not checks:
                    moved, bought = moved + 1, bought + (dec == "BUY")
                    assert said not in seen[0] and seen[0].startswith("VERIFY AT IBKR FIRST (") and seen[1:] == [None, None, ""], facts
    assert kept > 300 and moved > 8_000 and bought > 200, (kept, moved, bought)


def test_the_plans_page_names_its_run_and_its_capture_as_the_page_reads_them():
    """dp2PlanSaw_ binds the decisions of the table to the page of the same run and to the capture that this run has read. Both are written by the plan's own
    page_rows() and final_rows() here; a page of another run, without a capture, with a time said twice, or with another decision is no evidence."""
    import copy
    import datetime as dt

    from scripts import ibkr_capture as cap
    from scripts import today_action_plan as tap

    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    now, k, at = dt.datetime(2026, 11, 2, 6, 24, tzinfo=dt.timezone.utc), {"stale_h": 3.0, "stop_tol": 1.0, "pipeline": 5.0}, "2026-11-02 09:00"
    book = {"schema": cap.SCHEMA, "captured_at": "2026-11-02T05:41:00Z", "balances": {"balances": [{"currency": "USD", "cash_balance": 90_000.0}]}, "positions": {"positions": [{"contract_description": "ZQA", "position": 50}]}, "orders": {"orders": []}}
    head = ["Symbol", "Name", "Qty", "Entry", "Last close", "Live", "P/L %", "Highest close", "ATR %", "Gain at high (R)", "Stop", "Was", "Target", "Action", "Why", "Broker stop"]

    def pages(capture):
        held = tap.read_holdings([["HOLDINGS (2)"], head, ["ZQA.US", "a name", 50, 18, 20, 20, "1%", 21, 2.0, 0.3, 15, 15, 25, "HOLD", "a reason", ""], ["2222.SR", "a name", 10, "", "", "", "", "", "", "", "", "", "", "NO RULE", "fixed income", ""], [],
                                  ["TODAY'S PLAN PICKS - per-stock levels (0)"], ["Symbol", "Entry", "Plan stop"]])
        plan = {"is_today": True, "quality": "VERIFIED", "pipeline": [], "picks": []}
        d = tap.build(held, plan, {}, [], {"Exit_Plan": 0.1, "Daily_Plan": 0.1}, k, extra={"broker": tap.apply_capture(held, plan, capture and cap.parse(capture, None, now), 30.0, now)})
        d["final"] = tap.final_decisions(d, 1.0)
        return tap.final_rows(d["final"], at), [[str(c) for c in r[:3]] for r in tap.page_rows(d, at, "Mon 2 Nov 2026", k)]
    table, page = pages(book)
    where = {name: next(n for n, r in enumerate(page) if r[0].startswith(name)) for name in ("Built ", "B. HOLDINGS", "ZQA.US", "Symbol")}
    n_list = next(n for n, r in enumerate(page) if r == ["Symbol", "Decision", "Do today"])

    def but(change):
        other = copy.deepcopy(page)
        change(other)
        return [table, other, at]
    cases = [[table, page, at], [table, page, "2026-11-02 08:21"], [table, None, at], [pages(None)[0], pages(None)[1], at],
             but(lambda p: p.append([page[where["Built "]][0].replace("09:00", "09:11"), "", ""])), but(lambda p: p.append(["B. HOLDINGS (2) - broker stops from the IBKR capture of 2026-11-02 08:55 Riyadh", "", ""])),
             but(lambda p: p.append(["B. HOLDINGS (2)", "", ""])), but(lambda p: p.__delitem__(where["B. HOLDINGS"])), but(lambda p: p.__delitem__(n_list)), but(lambda p: p.append(list(page[n_list]))), but(lambda p: p.__delitem__(n_list + 1)),
             but(lambda p: p.insert(n_list + 1, ["ZQE.US", "SELL", "Sell all 7 shares."])), but(lambda p: p.insert(n_list + 1, list(page[n_list + 1]))), but(lambda p: p[n_list + 1].__setitem__(1, "SELL")), but(lambda p: p[n_list + 1].__setitem__(2, "Hold; stop 14.00."))]
    code = ("const vm=require('vm'),fs=require('fs');const c={Logger:{log(){}}};vm.createContext(c);for(const f of ['31_Final_Decision_Column.gs','27_Decision_Pages_v2.gs'])vm.runInContext(fs.readFileSync('apps_script/'+f,'utf8'),c);"
            "console.log(JSON.stringify(%s.map(([t,p,at])=>{const fin=c.dp2FinalFromValues_(t);if(!fin.ok)throw Error(fin.why);c.dp2Sheet_=()=>p&&{getLastRow:()=>p.length,getRange:()=>({getValues:()=>p})};return c.dp2PlanSaw_(at,fin.rows);})));") % json.dumps(cases)
    done = subprocess.run([node, "-"], input=code, cwd=ROOT, capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr[-2000:]
    first, *others = json.loads(done.stdout)
    assert first == {"at": "2026-11-02 08:41", "why": ""}
    assert len(others) == 14 and all(o["at"] == "" and ("Today_Action_Plan" in o["why"] or "names no IBKR capture" in o["why"]) for o in others), others


def test_only_the_plans_two_plain_sentences_ask_for_nothing():
    """The page says that the plan asks for no action on a holding only when dp2FinalAction_ knows the plan's words as one of two plain
    sentences. Here the words come from the plan's own _holding_decision(), for every action, cover, limit and doubt."""
    from scripts import today_action_plan as tap

    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    said = {}
    for act in ("HOLD", "RAISE STOP", "SELL", "TAKE PROFIT", "REVIEW", "NO RULE"):
        for qty in (50, 1):
            for cover, at in ((None, None), (0, None), (25, 15.0), (50, 15.0), (50, 15.02), (100, 15.0), (100, 15.02)):
                for limits in ([], [(22.0, 50.0)]):
                    for unsure in ([], [(14.0, 25.0, "its status reads PENDING_CANCEL")]):
                        h = {"symbol": "ZQA.US", "action": act, "qty": qty, "stop": 1015.0 if act == "RAISE STOP" and qty == 1 else 15.0, "broker_cover": cover, "broker_stop": at if qty > 1 or at is None else 1015.02,
                             "broker_limits": limits, "broker_unsure": unsure}
                        dec, words = tap._holding_decision(h)
                        quiet = dec == "HOLD" and (act == "HOLD" and tap.over_stopped(h) == 0 or act == "RAISE STOP" and tap.raise_covered(h) and not tap.sale_first(h, False))
                        said[(dec, words)] = said.get((dec, words), quiet)
                        assert said[(dec, words)] == quiet, words
    code = ("const vm=require('vm'),fs=require('fs');const c={Logger:{log(){}}};vm.createContext(c);vm.runInContext(fs.readFileSync('apps_script/27_Decision_Pages_v2.gs','utf8'),c);"
            "console.log(JSON.stringify(%s.map(([d,t])=>c.dp2FinalAction_('ZQA.US',{decision:d,todo:t})===null)));" % json.dumps(list(said)))
    done = subprocess.run([node, "-"], input=code, cwd=ROOT, capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr[-2000:]
    wrong = [(words, quiet) for ((_, words), quiet), null in zip(said.items(), json.loads(done.stdout)) if quiet != null]
    assert not wrong, wrong[:6]
    assert sum(said.values()) >= 3 and len(said) >= 25, (sum(said.values()), len(said))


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
