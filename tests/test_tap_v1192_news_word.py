"""today_action_plan 1.19.2 [NEWS-WORD] with news_macro_gate 1.16.0 [NAMES-RECORD]: what the news gate does not know is not a GO, and what it
knows about a company reaches the page whole. Invented symbols only.

  W1 a GO needs the latest row, a verdict, a real time that is past, and one inside the limit
  W2 every BLOCK reaches its own company alone, however many and however long the headlines; no text makes one
  W3 the tile, the pick and no decision
  W4 a record that is not whole, of another run, or missing: no company is known to be clear
  W5 the gate writes the record before its own row, looks at the plan's picks, and keeps the names out of the public report
"""
import datetime as dt
import json

import pytest

from scripts import news_macro_gate as gate
from scripts import today_action_plan as tap
from tests.test_today_action_plan import K, NOW, _env  # noqa: F401
from tests.test_news_macro_gate import BAD_SUB, FakeHTTP, Resp, _run, armed, workbook  # noqa: F401
from tests.test_tap_v1170_plan_caution import pick

HEAD, NAMES = gate.GATE_HEADER, gate.NAMES_HEADER


FOUND = {"google_news": 5, "finnhub": 2, "marketaux": 0}


def report(ago_s=3600, verdict="GO", flags=None, scope=("QQB.US", "QQC.US"), filings=None, state="", run="7", failed=None, found=None):
    return {"gate": {"verdict": verdict, "drivers": ["a driver"], "scheduled": [], "market": {"spx_change_p": None, "vix": None}, "names": flags or {}},
            "run_id": run, "now": NOW - dt.timedelta(seconds=ago_s), "counts": {"new": 0, "classified": 0, "collected": 0}, "sources_ok": {"google_news": 9}, "sources_failed": {}, "news_failed": failed or {},
            "news_found": {s: FOUND for s in scope} if found is None else found,
            "mode": "m", "scope": [{"symbol": s, "name": "", "role": "holding"} for s in scope], "filings_read": list(scope if filings is None else filings), "scope_state": state}


def read(rep, now=NOW):
    return tap.read_news_gate([HEAD, gate.gate_row(rep)], now, [NAMES, gate.names_record(rep)])


def checks(rep, symbol="QQB.US"):
    return tap.news_checks(read(rep), symbol, 24.0)


# ---------------------------------------------------------------- W1
@pytest.mark.parametrize("ago,said", [(3600, []), (0, []), (23.9 * 3600, []), (24.5 * 3600, ["24 h old"]), (90 * 3600, ["90 h old"]), (-1, ["dated after this run"]),
                                      (-180, ["dated after this run"]), (-30 * 3600, ["dated after this run"])])
def test_w1_the_time(ago, said):
    got = checks(report(ago))
    assert len(got) == len(said) and all(s in g for s, g in zip(said, got))


@pytest.mark.parametrize("column,value,said", [("Verdict", "", "no verdict"), ("Verdict", "MAYBE", "no verdict"), ("Run At (Riyadh)", "", "no usable time"),
                                               ("Run At (Riyadh)", "2026-02-30 10:00:00", "no usable time"), ("Run At (Riyadh)", "soon", "no usable time"),
                                               *(("Run At (Riyadh)", "2026-11-11 09:00:00" + x, "no usable time") for x in (".999", "Z", "garbage", " ")), ("Run At (Riyadh)", "2026-11-11 09:00", "no usable time")])
def test_w1_the_latest_row_counts_whole_or_not(column, value, said):
    good, rep = report(7200, run="6"), report()
    bad = gate.gate_row(rep)
    bad[HEAD.index(column)] = value
    if str(value).endswith(" "):
        bad[HEAD.index(column)] = value + "x"
    names = [NAMES, gate.names_record(rep)]
    news = tap.read_news_gate([HEAD, gate.gate_row(good), bad, []], NOW, names)
    assert not tap.news_current(news, 24.0) and said in tap.news_checks(news, "QQB.US", 24.0)[0] and len(tap.news_checks(news, "QQB.US", 24.0)) == 1
    assert tap.news_checks(tap.read_news_gate([], NOW), "QQB.US", 24.0) == ["the news gate was not read"]


# ---------------------------------------------------------------- W2
def test_w2_fifteen_blocks_with_long_headlines_all_arrive():
    many = ["QQ%s.US" % chr(65 + n) for n in range(15)]
    flags = {s: [{"level": "BLOCK", "why": "bankruptcy grade A: " + "w" * 80}] for s in many}
    rep = report(flags=flags, scope=many + ["QQZ.US"])
    assert sum(1 for s in many if s + " BLOCK" in gate.gate_row(rep)[6]) < 15                             # the shortened cell loses some
    for s in many:
        assert checks(rep, s) == ["news gate BLOCK on this company: bankruptcy grade A: " + "w" * 80]
    assert checks(rep, "QQZ.US") == []


def test_w2_words_make_no_block_and_a_block_is_named_on_its_company_alone():
    rep = report(flags={"QQC.US": [{"level": "WATCH", "why": "a story; QQB.US BLOCK: example"}], "QQD.US": [{"level": "BLOCK", "why": "8-K item 4.02 (3d ago); restated"},
                                                                                                           {"level": "BLOCK", "why": "delisting"}]}, scope=("QQB.US", "QQC.US", "QQD.US"))
    assert checks(rep, "QQB.US") == [] and checks(rep, "QQC.US") == []
    for s in ("QQD.US", "QQD", "qqd.us"):
        assert checks(rep, s) == ["news gate BLOCK on this company: 8-K item 4.02 (3d ago); restated", "news gate BLOCK on this company: delisting"]
    assert checks(report(verdict="NO_NEW_ENTRY", flags={"QQB.US": [{"level": "BLOCK", "why": "a"}]})) == ["news gate NO NEW ENTRY", "news gate BLOCK on this company: a"]


def test_w2_what_the_gate_did_not_look_at_is_said():
    assert checks(report(), "QQZ.US") == ["the news gate did not look at this company"]
    assert checks(report(filings=["QQC.US"])) == ["the news gate did not read this company's SEC filings"]
    assert checks(report(state="HTTP 429", scope=())) == ["the news gate could not read its list of companies"]


def test_w2_the_record_never_drops_a_name():
    many = ["QQ%03d.US" % n for n in range(600)]
    rec = gate.names_record(report(flags={s: [{"level": "BLOCK", "why": "x" * 400}] * 3 for s in many}, scope=many, found={}))
    assert len(rec[2]) <= 45000 and set(json.loads(rec[2])["blocks"]) == set(many) and {len(v) for v in json.loads(rec[2])["blocks"].values()} == {3}
    seven = {"QQB.US": [{"level": "BLOCK", "why": "reason %d" % n} for n in range(7)]}
    assert len(checks(report(flags=seven))) == 7                             # every reason


def test_w2_a_company_is_covered_by_news_of_its_own():
    """ChatGPT P1-1 of 581773f8: two sources had articles about the market or another company, and this one was covered."""
    said = checks(report(found={"QQC.US": FOUND}))
    assert said == ["0 of the 2 news sources needed had news of this company in 72 h (searched, no match: none; failed: none)"]
    said = checks(report(found={"QQB.US": {"finnhub": 0, "google_news": 3}}, failed={"QQB.US": ["yahoo_rss"]}))
    assert said == ["1 of the 2 news sources needed had news of this company in 72 h (searched, no match: finnhub; failed: yahoo_rss)"]
    assert checks(report(found={"QQB.US": {"finnhub": 1, "google_news": 1}}, failed={"QQB.US": ["yahoo_rss"], "QQC.US": ["finnhub"]})) == []
    rep = report(found={}, flags={"QQB.US": [{"level": "BLOCK", "why": "delisting"}]})
    assert checks(rep)[0] == "news gate BLOCK on this company: delisting" and len(checks(rep)) == 2


def test_w2_only_an_article_about_the_issuer_inside_the_window_counts():
    """ChatGPT P1-2: old, undated and future articles, and articles about others, counted."""
    def item(title="Qubit Works wins an order", scope="QQB.US", source="finnhub", ago=1.0, **more):
        return dict({"title": title, "scope": scope, "source": source, "published": None if ago is None else NOW - dt.timedelta(hours=ago)}, **more)
    asked = {("QQB.US", "finnhub"): True, ("QQB.US", "google_news"): True, ("QQB.US", "gdelt"): False, ("QQC.US", "finnhub"): True}
    names = {"QQB.US": "Qubit Works Inc", "QQC.US": ""}

    def n(*items):
        return gate.name_news(asked, items, names, NOW)[0]["QQB.US"]["finnhub"]
    assert n(item()) == n(item(ago=72)) == n(item(ago=0)) == 1 and n(item(), item()) == 2
    assert n(item(ago=72.1)) == n(item(ago=-0.01)) == n(item(ago=None)) == n(item(memory=True)) == 0
    assert n(item("Oil rises")) == n(item(scope="MACRO")) == n(item(scope="QQC.US")) == n(item(source="gdelt")) == 0
    found, failed = gate.name_news(asked, [item(source="gdelt"), item("Zed Labs falls", "QQC.US")], names, NOW)
    assert found == {"QQB.US": {"finnhub": 0, "google_news": 0}, "QQC.US": {"finnhub": 0}} and failed == {"QQB.US": ["gdelt"]}      # no name to match: no news of it


@pytest.mark.parametrize("title,link,strict", [
    ("Other Mining (TSX:QQB) announces results", False, False), ("Qubit (NYSE:QQB-P) dividend", False, False), ("Qubit (NYSE: QQB/P) dividend", False, False),
    ("Other plc (LON:QQB) falls", False, False), ("Shares of (NASDAQ:QQB) rise", True, True), ("NYSE: QQB jumps", True, True), ("Shares (QQB) rise", True, False),
    *(("Qubit (NYSE:QQB%s) dividend" % x, False, False) for x in ("^P", "-1", "/1", "_UN", ".PRA", "+", "=", "#A", " PR A", " PRA", " WS")),      # ChatGPT P1-2 of 9b2e01a8
    *(("NYSE:QQB%s" % x, True, True) for x in ("", ".", ", up 4%", "'s profit", "; NYSE:ZQZ", "? No", ")", " UNder")),
    ("Buy $QQB now", True, False), ("Dual listing (TSX:QQB) (NYSE:QQB)", True, True), ("Qubit Works (TSX:QQB) wins", True, True)])
def test_w2_a_ticker_links_on_its_own_exchange_alone(title, link, strict):
    """ChatGPT P1-2 of 0f8568d9: two articles about a company of another exchange cleared this one."""
    assert gate.issuer_linked(title, "QQB.US", "Qubit Works Inc") is link and gate.issuer_linked(title, "QQB.US", "Qubit Works Inc", strict=True) is strict
    assert gate.issuer_linked("Bank (TADAWUL:9999) rises", "9999.SR", "Some Bank", strict=True) is True and gate.issuer_linked("Bank (NYSE:9999) rises", "9999.SR", "Some Bank") is False


ARTICLE = {"gdelt": {"title": "Qubit Works wins", "url": "https://a.com/1", "seendate": "20261111T040000Z"}, "finnhub": {"headline": "Qubit Works wins", "url": "https://a.com/1", "datetime": 1794369600},
           "marketaux": {"title": "Qubit Works wins", "url": "https://a.com/1", "published_at": "2026-11-11T04:00:00.000000Z"}, "eodhd_news": {"title": "Qubit Works wins", "link": "https://a.com/1", "date": "2026-11-11T04:00:00+00:00"}}
WRAP = {"gdelt": lambda x: {"articles": x}, "finnhub": lambda x: x, "marketaux": lambda x: {"data": x}, "eodhd_news": lambda x: x}


@pytest.mark.parametrize("src", sorted(ARTICLE))
def test_w2_a_damaged_answer_is_a_failure_and_not_a_search_without_a_match(src):
    """ChatGPT P1-3 of 0f8568d9: a title that was a list counted, an error under HTTP 200 read "no match", a source without its key was nobody's failure."""
    good, key = ARTICLE[src], next(iter(ARTICLE[src]))

    def ask(payload, secret="k", most=9, syms=("QQB.US",)):
        class Web:
            def get(self, url, **k):
                return Resp(200, payload)
        col = gate.Collector(Web(), lambda _s: None, NOW)
        got = {"gdelt": lambda: col.gdelt([(s, "n", "q") for s in syms], 0), "finnhub": lambda: col.finnhub(syms, secret), "marketaux": lambda: col.marketaux(syms, secret, most),
               "eodhd_news": lambda: col.eodhd_news(syms, secret)}[src]()
        return gate.name_news(col.asked, got, {"QQB.US": "Qubit Works Inc"}, NOW), src in col.failed, got
    assert ask(WRAP[src]([good]))[0] == ({"QQB.US": {src: 1}}, {}) and ask(WRAP[src]([]))[0] == ({"QQB.US": {src: 0}}, {})
    for bad in ({"error": "please retry"}, {"message": "please retry"}, "please retry", None, WRAP[src]([dict(good, **{key: ["Qubit Works wins"]})]), WRAP[src]([dict(good, **{key: None})]),
                WRAP[src](["x"]), WRAP[src]([dict(good, **{next(k for k in good if k in ("url", "link")): " "})]), WRAP[src]([dict(good, **{next(k for k in good if k in ("url", "link")): "javascript:x"})]),
                WRAP[src]([dict(good, **{list(good)[2]: "soon"})]), WRAP[src]([good, dict(good, **{list(good)[2]: 1794369600000})]), WRAP[src]([good, {k: v for k, v in good.items() if k != "url" and k != "link"}]), WRAP[src]({"a": 1})):
        (found, failed), said, got = ask(bad)
        assert found == {} and failed == {"QQB.US": [src]} and said, bad
        assert not any("[" in i["title"] for i in got)
    if src != "gdelt":
        assert ask(WRAP[src]([good]), secret="")[0] == ({}, {"QQB.US": [src]})
    else:
        assert ask({})[0] == ({"QQB.US": {src: 0}}, {})                      # its own way to say none
    if src == "marketaux":                                                   # over the number of requests of a day
        assert ask(WRAP[src]([good]), most=1, syms=("QQB.US", "QQC.US"))[0] == ({"QQB.US": {src: 1}}, {"QQC.US": [src]})


def test_w2_an_error_beside_an_article_and_a_field_of_another_kind():
    """ChatGPT P1-4 of 9b2e01a8."""
    for src, more in (("gdelt", ("domain", "language")), ("finnhub", ("source",)), ("marketaux", ("source", "language"))):
        good = ARTICLE[src]
        assert gate.answer_fault(src, WRAP[src]([dict(good, **{k: "en" for k in more})])) == ""
        assert all(gate.answer_fault(src, WRAP[src]([dict(good, **{k: ["en"]})])) for k in more)
    for src in ("gdelt", "marketaux"):
        for error in ({"error": "please retry"}, {"message": "please retry"}, {"errors": [1]}, {"status": "error"}):
            assert "says an error" in gate.answer_fault(src, dict(WRAP[src]([ARTICLE[src]]), **error)), error


@pytest.mark.parametrize("turn", [False, True])
def test_w2_a_damaged_article_loses_the_credit_and_not_the_bankruptcy(turn):
    """ChatGPT P1-3 of 9b2e01a8: a time in milliseconds on one article threw the whole answer away, the bankruptcy with it."""
    bad = {"headline": "Qubit Works files for bankruptcy", "url": "https://www.reuters.com/a", "datetime": int(NOW.timestamp()) - 3600, "source": "Reuters"}
    rows = [bad, dict(ARTICLE["finnhub"], datetime=1794369600000)][::-1 if turn else 1]

    class Web:
        def get(self, url, **k):
            return Resp(200, rows if "company-news" in url else [])
    col = gate.Collector(Web(), lambda _s: None, NOW)
    got = col.finnhub(["QQB.US"], "k")
    assert [i["title"] for i in got] == [bad["headline"]] and gate.name_news(col.asked, got, {"QQB.US": "Qubit Works Inc"}, NOW) == ({}, {"QQB.US": ["finnhub"]})
    names = gate.evaluate(gate.cluster_items(gate.classify_all(got, gate.Classifier(gate.load_taxonomy()), NOW)), [], {}, NOW)["names"]
    assert [f["level"] for f in names["QQB.US"]] == ["BLOCK"]


def test_w2_each_source_says_which_company_it_was_asked_about(armed):
    assert tap.NEWS_SOURCES == set(gate.COMPANY_SOURCES) - {"edgar"}
    (_rc, rep), _sh = _run()
    scope = {s["symbol"] for s in rep["scope"]}
    asked = {(s, k) for s, v in rep["news_found"].items() for k in v} | {(s, k) for s, v in rep["news_failed"].items() for k in v}
    assert asked and {s for s, _k in asked} <= scope and {k for _s, k in asked} <= tap.NEWS_SOURCES
    col = gate.Collector(FakeHTTP(), lambda _s: None, NOW)
    col._asked("finnhub", "QQB.US", True), col._asked("finnhub", "QQB.US", False), col._asked("finnhub", "QQB.US", True), col._asked("finnhub", "MACRO", True)
    assert col.asked == {("QQB.US", "finnhub"): False}                       # one search of two is not an answer

    class Down:
        def get(self, url, **k):
            return Resp(404, {})
    for name, ask in (("gdelt", lambda c: c.gdelt([("QQB.US", "n", "q")] * 9, 0)), ("google_news", lambda c: c.google_news([("QQB.US", "n", "q", "en")] * 9)),
                      ("bing_news", lambda c: c.bing_news([("QQB.US", "n", "q")] * 9)), ("yahoo_rss", lambda c: c.yahoo_rss(["QQ%s.US" % x for x in "ABCDEFGH"])),
                      ("finnhub", lambda c: c.finnhub(["QQ%s.US" % x for x in "ABCDEFGH"], "k")), ("marketaux", lambda c: c.marketaux(["QQ%s.US" % x for x in "ABCDEFGH"], "k", 9)),
                      ("eodhd_news", lambda c: c.eodhd_news(["QQ%s.US" % x for x in "ABCDEFGH"], "k"))):
        col = gate.Collector(Down(), lambda _s: None, NOW)
        ask(col)
        assert col.asked and not any(col.asked.values()) and {k for _s, k in col.asked} == {name}
        assert len(col.asked) == (1 if name in ("gdelt", "google_news", "bing_news") else 8)      # those after the breaker opened too


# ---------------------------------------------------------------- W3
def day(news):
    plan = {"picks": [pick(ccy="USD")], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}
    return tap.build([], plan, {}, [], {"Exit_Plan": 0.1, "Daily_Plan": 0.1}, dict(K, paper=("paper", "")), extra={
        "broker": {"used": True, "why": ""}, "cash": 9e9, "news": news})


@pytest.mark.parametrize("rep,tile,tone,clear", [
    (report(scope=(pick()["symbol"],)), "GO", "good", True), (report(40 * 3600), "NOT CURRENT", "warn", False), (report(-180), "NOT CURRENT", "warn", False),
    (report(verdict="NO_NEW_ENTRY"), "NO NEW ENTRY", "bad", False), (report(verdict=""), "not read", "warn", False), (report(state="HTTP 429"), "GO, MACRO ONLY", "warn", False), (report(scope=(pick()["symbol"],), found={}), "GO, MACRO ONLY", "warn", False),
    (report(scope=(pick()["symbol"], "QQC.US"), filings=()), "GO, MACRO ONLY", "warn", False), (report(scope=(pick()["symbol"], "QQC.US"), filings=(pick()["symbol"],)), "GO, PART READ", "warn", True),
    (report(scope=("QQC.US",)), "GO, PART READ", "warn", False)])
def test_w3_the_tile_and_the_pick_and_no_decision(rep, tile, tone, clear):
    d = day(read(rep))
    got = [t for t in tap.day_tiles(d, 0, [], []) if t[0] == "NEWS GATE"]
    assert (got[0][1], got[0][3]) == (tile, tone)
    assert (d["picks"][0]["paper"]["checks"] == "") is clear and tap._pick_decision(d["picks"][0])[0] == "WATCH"


@pytest.mark.parametrize("paper", [("paper", ""), None])
def test_w3_an_order_at_work_and_a_ticket_to_verify_carry_the_words(paper):
    """ChatGPT P1-5: with a BLOCK on the company the page said nothing beside a working purchase, or beside a ticket to verify."""
    sym = pick()["symbol"]
    rep = report(scope=(sym,), flags={sym: [{"level": "BLOCK", "why": "delisting"}]})

    def step(news, quality="VERIFIED", **broker):
        plan = {"picks": [pick(ccy="USD")], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": quality}
        d = tap.build([], plan, {}, [], {"Exit_Plan": 0.1, "Daily_Plan": 0.1}, dict(K, paper=paper), extra={"broker": dict({"used": True, "why": ""}, **broker), "cash": 9e9, "news": news})
        return [s for s in d["steps"] if s["symbol"] == sym][0]["do"], tap._pick_decision(d["picks"][0])[0]
    clean = read(report(scope=(sym,)))
    for how in ({"open_orders": {sym: [(10.0, 5.0)]}}, {"quality": "PARTIAL"}, {}):
        (plain, one), (said, two) = step(clean, **how), step(read(rep), **how)
        assert "News gate" not in plain.replace("the News gate", "") and "ews gate BLOCK on this company: delisting" in said and one == two
        if paper is None or how:                                             # after its own words, which stay
            assert said == plain + " News gate BLOCK on this company: delisting. It is observe-only: no order changes for it, the decision is yours."


def test_w3_every_working_purchase_is_asked_about():
    """ChatGPT P1-1 of 0f8568d9: the pick went to WAIT or INVALIDATED, the order at IBKR stayed, and the BLOCK was gone."""
    sym = pick()["symbol"]
    rep = report(scope=(sym, "QQO.US"), flags={s: [{"level": "BLOCK", "why": "delisting"}] for s in (sym, "QQO.US")})

    def page(news, status="WAIT", buys=None, picks=True):
        plan = {"picks": [dict(pick(ccy="USD"), status=status)] if picks else [], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}
        return tap.build([], plan, {}, [], {"Exit_Plan": 0.1, "Daily_Plan": 0.1}, dict(K, paper=("paper", "")), extra={
            "broker": {"used": True, "why": "", "all_buys": {sym: [(50.2, 20.0)]} if buys is None else buys, "open_orders": {sym: [(50.2, 20.0)]} if status == "OPEN" else {}}, "cash": 36235.0, "news": news})
    for status, picks in (("WAIT", True), ("INVALIDATED", True), ("OPEN", True), ("WAIT", False)):
        d = page(read(rep), status, picks=picks)
        got = [s for s in d["steps"] if s["symbol"] == sym and "ews gate BLOCK on this company: delisting" in s["do"]]
        assert len(got) == 1 and "working at IBKR: 20 shares at 50.20." in got[0]["do"] and d["cash_left"] == page(read(report(scope=(sym,))), status, picks=picks)["cash_left"]
        tile = [t for t in tap.day_tiles(d, 0, [], []) if t[0] == "NEWS GATE"][0]
        assert tile[1] == "GO, WITH A BLOCK" and sym.split(".")[0] in tile[2] and tile[3] == "warn"
    # ChatGPT P1-1 of 9b2e01a8: a day order of a session that has closed is to be verified, on this path too
    for day_part, words in ((20.0, ("A day order to buy", "Confirm at IBKR whether it filled or expired")), (8.0, ("8 shares of them in day orders, 12 in orders that stay", "whether the day part")), (0.0, ("is working at IBKR",))):
        for status, picks in (("WAIT", True), ("INVALIDATED", True), ("WAIT", False)):
            plan = {"picks": [dict(pick(ccy="USD"), status=status)] if picks else [], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}
            d = tap.build([], plan, {}, [], {"Exit_Plan": 0.1, "Daily_Plan": 0.1}, dict(K, paper=("paper", "")), extra={"cash": 1.0, "news": read(rep), "broker": {
                "used": True, "why": "", "all_buys": {sym: [(50.2, 20.0)]}, "all_day_buys": {sym: day_part}, "us_closed": True, "open_orders": {}}})
            do = [s["do"] for s in d["steps"] if s["symbol"] == sym][0]
            assert all(w in do for w in words) and "ews gate BLOCK" in do and ("working at IBKR" in do) is (day_part == 0)
            sub = [t[2] for t in tap.day_tiles(d, 0, [], []) if t[0] == "BUYS TODAY"][0]
            assert "1 other name(s) with a purchase order at IBKR" in sub
    none = page(read(report(scope=())), "WAIT", buys={}, picks=False)       # nothing checked and nothing bought is no clearance
    assert [t[1:4:2] for t in tap.day_tiles(none, 0, [], []) if t[0] == "NEWS GATE"] == [("GO, MACRO ONLY", "warn")]
    quiet = page(read(report(scope=("QQC.US",))), "WAIT")                    # nothing against it, and not looked at: the tile says so
    assert not [s for s in quiet["steps"] if s["symbol"] == sym] and [t[1] for t in tap.day_tiles(quiet, 0, [], []) if t[0] == "NEWS GATE"] == ["GO, PART READ"]
    assert not [s for s in page(read(rep), "WAIT", buys={})["steps"] if s["symbol"] == sym]


# ---------------------------------------------------------------- W4
def signed(row, text):
    """A gate row that carries the digest of another record, as if its writer had meant it."""
    import hashlib
    return row[:-1] + [hashlib.sha256(text.encode()).hexdigest()]


@pytest.mark.parametrize("change", ["none", "run", "time", "twice", "json", "format", "blocks", "list", "key twice", "emptied", "no digest",
                                    "source twice", "unknown source", "ok and failed", "a name twice", "news of a stranger", "count", "the SEC as news"])
def test_w4_a_record_that_is_not_whole_clears_no_company(change):
    """ChatGPT P1-4: the BLOCKs were taken out, or their key was written twice, and the company was clear."""
    rep = report(flags={"QQB.US": [{"level": "BLOCK", "why": "delisting"}]})
    rec, row = gate.names_record(rep), gate.gate_row(rep)
    d = json.loads(rec[2])
    rows = [rec]
    if change == "none":
        rows = []
    elif change == "run":
        rows = [[rec[0], "8", rec[2]]]
    elif change == "time":
        rows = [["2026-11-11 00:00:00", rec[1], rec[2]]]
    elif change == "twice":
        rows = [rec, rec]
    elif change == "emptied":                                                # the text is another than the row's digest
        rows = [[rec[0], rec[1], json.dumps(dict(d, blocks={}), sort_keys=True, separators=(",", ":"))]]
    elif change == "no digest":
        row = row[:-1]
    else:                                                                    # whole by its digest, and still no record
        said = {"json": rec[2][:-3], "key twice": rec[2][:-1] + ',"blocks":{}}'}.get(change) or json.dumps(
            dict(d, **{"format": {"format": "1"}, "blocks": {"blocks": []}, "list": {"checked": "QQB.US"}, "source twice": {"news_failed": {"QQB.US": ["gdelt", "gdelt"]}},
                       "unknown source": {"news": {"QQB.US": {"finnhub": 1, "a site": 1}}}, "ok and failed": {"news_failed": {"QQB.US": ["finnhub"]}},
                       "a name twice": {"checked": ["QQB.US", "QQB", "QQC.US"]}, "news of a stranger": {"news": {"QQZ.US": {"finnhub": 1}}},
                       "count": {"news": {"QQB.US": {"finnhub": True, "google_news": 2}}}, "the SEC as news": {"news": {"QQB.US": {"edgar": 2, "finnhub": 1}}}}[change]))
        rows, row = [[rec[0], rec[1], said]], signed(row, said)
    news = tap.read_news_gate([HEAD, row], NOW, [NAMES, *rows])
    assert news["companies"] is None and tap.news_checks(news, "QQB.US", 24.0) == ["the news gate left no whole record of the companies it checked"]
    assert [t[1] for t in tap.day_tiles(day(news), 0, [], []) if t[0] == "NEWS GATE"] == ["GO, MACRO ONLY"]


def test_w4_the_tabs_are_read_to_their_last_row():
    """ChatGPT P1-3: a newer row under the 3,000th was not read."""
    import inspect
    src = inspect.getsource(tap.run_once)
    assert '(NEWS_TAB, "A1:M"), (NEWS_NAMES_TAB, "A1:C")' in src
    old, new = report(7200, run="1"), report(60, "NO_NEW_ENTRY", {"QQB.US": [{"level": "BLOCK", "why": "a"}]}, run="2")
    news = tap.read_news_gate([HEAD] + [gate.gate_row(old)] * 2999 + [gate.gate_row(new)], NOW, [NAMES, gate.names_record(new)])
    assert tap.news_checks(news, "QQB.US", 24.0) == ["news gate NO NEW ENTRY", "news gate BLOCK on this company: a"]


# ---------------------------------------------------------------- W5
def test_w5_the_gate_writes_the_record_first(armed):
    (rc, rep), sh = _run()
    assert rc == 0 and rep["wrote"]
    assert sh.tabs[gate.NAMES_TAB][0] == NAMES and len(sh.tabs[gate.NAMES_TAB]) == len(sh.tabs[gate.GATE_TAB]) == 2
    (_rc, later), _sh = _run(sheets=sh)
    assert len(sh.tabs[gate.NAMES_TAB]) == 2 and len(sh.tabs[gate.GATE_TAB]) == 3                          # one record: the last run's
    assert tap.read_news_gate(sh.tabs[gate.GATE_TAB], later["now"], sh.tabs[gate.NAMES_TAB])["companies"]
    news = tap.read_news_gate(sh.tabs[gate.GATE_TAB], rep["now"], sh.tabs[gate.NAMES_TAB])
    assert set(news["companies"]["blocks"]) == {"BADCO"} and "BADCO" in news["companies"]["filings"] <= news["companies"]["checked"]
    pub = json.dumps(gate.public_report(rep), default=str)
    assert "BADCO" not in pub

    class Broken(type(sh)):
        def put(self, url, json=None, timeout=None):                                                      # noqa: A002
            if "Names" in url and len(json["values"]) > 1:
                raise RuntimeError("no")
            return super().put(url, json=json, timeout=timeout)
    bad = Broken({k: v for k, v in sh.tabs.items() if k not in (gate.GATE_TAB, gate.NAMES_TAB)})
    (_rc, rep2), sh2 = _run(sheets=bad)
    assert not rep2["wrote"] and len(sh2.tabs.get(gate.GATE_TAB, [])) <= 1                                 # no gate row without its record


def test_w5_the_plans_picks_are_looked_at_after_the_holdings():
    sh = workbook()
    before = [x["symbol"] for x in gate.read_scope(sh, sh.SID, 15)]
    head = ["Plan Date", "Cut At (Riyadh)", "Source Render", "Cut Quality", "Kind", "Rank", "Symbol", "Name"]
    plan = sh.tabs["_Daily_Plan"] = [head, ["2026-10-29", "", "", "", "PICK", 1, "QQA.US"], ["2026-10-30", "", "", "", "PICK", 1, "QQB.US"], ["2026-10-30", "", "", "", "PIPELINE", 2, "QQC.US"]]
    got = gate.read_scope(sh, sh.SID, 15)
    n = sum(1 for x in got if x["role"] == "holding")
    assert [x["symbol"] for x in got if x["role"] == "pick"] == ["QQB.US"] and got[n]["symbol"] == "QQB.US" and [x["symbol"] for x in got if x["role"] != "pick"] == before
    plan += [["2026-10-31", "", "", "", "PIPELINE", 1, "QQD.US"], ["not a day", "", "", "", "PICK", 1, "QQE.US"]]      # ChatGPT P2: the last day has no pick
    assert not [x for x in gate.read_scope(sh, sh.SID, 15) if x["role"] == "pick"]


def test_w5_an_old_header_gets_the_new_column():
    sh = workbook()
    sh.tabs[gate.GATE_TAB] = [HEAD[:-1], ["a row"]]
    gate.ensure_tab(sh, sh.SID, gate.GATE_TAB, HEAD)
    assert sh.tabs[gate.GATE_TAB] == [HEAD, ["a row"]]
    sh.tabs["X"] = [["other"], ["a row"]]
    gate.ensure_tab(sh, sh.SID, "X", HEAD)
    assert sh.tabs["X"][0] == ["other"]


DAMAGE = {  # what is done to the answer -> is the BLOCK in it still there to be read?
    "empty answer": (lambda good, rec: {}, False), "another issuer": (lambda good, rec: dict(good, cik="0000000042"), False),
    "cut items": (lambda good, rec: rec.update(items=[]), False), "a list less": (lambda good, rec: rec.pop("acceptanceDateTime"), True),
    "no filings": (lambda good, rec: [rec.update({k: []}) for k in list(rec)] and None, False), "blank items": (lambda good, rec: rec.update(items=[""]), False),
    "no time": (lambda good, rec: rec.update(filingDate=[""], acceptanceDateTime=[""]), False),
    "form with a space": (lambda good, rec: rec.update(form=["8-K "]), True), "form in small letters": (lambda good, rec: rec.update(form=["8-k"]), True),
    "items as a list": (lambda good, rec: rec.update(items=[["4.02", "9.01"]]), True), "items parted otherwise": (lambda good, rec: rec.update(items=["4.02;9.01"]), True),
    "items unknown": (lambda good, rec: rec.update(items=["???"]), False), "one item unknown": (lambda good, rec: rec.update(items=["4.02,???"]), True),
    "accession": (lambda good, rec: rec.update(accessionNumber=["1000001-26-9"]), True), "a number for text": (lambda good, rec: rec.update(primaryDocument=[7]), True),
    "accepted a year before": (lambda good, rec: rec.update(acceptanceDateTime=["2025-11-20T12:00:00.000Z"]), True),
    "accepted in the future": (lambda good, rec: rec.update(acceptanceDateTime=["2026-11-20T12:00:00.000Z"]), False),
    "accepted an hour from now": (lambda good, rec: rec.update(filingDate=["2026-10-28"], acceptanceDateTime=["2026-10-28T23:59:00.000Z"]), False),
    "8-KA": (lambda good, rec: rec.update(form=["8-KA"]), True), "another dash": (lambda good, rec: rec.update(form=["8\u2013K"]), True),
    "form and a full stop": (lambda good, rec: rec.update(form=["8-K/A."]), True), "full-width digits": (lambda good, rec: rec.update(items=["4.\uff10\uff12,9.01"]), True),
    "an item that no form has": (lambda good, rec: rec.update(items=["4.20"]), False), "full-width date": (lambda good, rec: rec.update(filingDate=["2026-10-2\uff10"]), True),
    "no CIK": (lambda good, rec: good.pop("cik"), False), "CIK as a fraction": (lambda good, rec: good.update(cik=1000001.99), False), "CIK with a line": (lambda good, rec: good.update(cik="1_000_001"), False),
    "another form with its items": (lambda good, rec: rec.update(form=["4"]), True), "8-k12b": (lambda good, rec: rec.update(form=["8-k12b"]), True),      # ChatGPT P1-5 of 9b2e01a8
    "accepted later, with an offset": (lambda good, rec: rec.update(filingDate=["2026-10-28"], acceptanceDateTime=["2026-10-28T23:59:00+00:00"]), False),   # P1-6
    "accepted later, with a space": (lambda good, rec: rec.update(filingDate=["2026-10-28"], acceptanceDateTime=["2026-10-28T23:59:00.000Z "]), False),
    "accepted soon": (lambda good, rec: rec.update(acceptanceDateTime=["soon"]), True),
    "a further part of these days": (lambda good, rec: good["filings"].update(files=[{"name": "x", "filingFrom": "2026-10-01", "filingTo": "2026-10-10"}]), True),
    "a further part without its days": (lambda good, rec: good["filings"].update(files=[{"name": "x"}]), True),
    "filed a year before": (lambda good, rec: rec.update(filingDate=["2025-10-20"]), True), "filed in the future": (lambda good, rec: rec.update(filingDate=["2026-11-20"]), True)}


@pytest.mark.parametrize("change", ["whole", *DAMAGE])
def test_w5_filings_are_read_only_when_the_answer_is_whole_and_the_issuers(change, armed):
    """ChatGPT P1-1 of 232c7d94 and P1-3 of 581773f8: a damaged answer took the BLOCK away and the company still counted as read."""
    good = json.loads(json.dumps(BAD_SUB))
    how, kept = DAMAGE.get(change, (lambda good, rec: None, True))
    got = how(good, good["filings"]["recent"])
    answer = got if change in ("empty answer", "another issuer") else good
    http = FakeHTTP()
    get = http.get
    http.get = lambda url, **k: Resp(200, answer) if "CIK0001000001" in url else get(url, **k)
    (_rc, rep), sh = _run(http=http)
    c = tap.read_news_gate(sh.tabs[gate.GATE_TAB], rep["now"], sh.tabs[gate.NAMES_TAB])["companies"]
    assert ("BADCO" in c["filings"]) is (change == "whole") and ("BADCO" in c["blocks"]) is kept and "FRST" in c["filings"]
    assert ("edgar" in rep["sources_failed"]) is (change != "whole")


def test_w5_a_successors_report_is_read_and_an_old_part_is_no_fault(armed):
    """An 8-K12B under its own spelling is a current report with items; the parts of the list before the window need no reading."""
    good = json.loads(json.dumps(BAD_SUB))
    good["filings"]["recent"]["form"] = ["8-K12B"]
    good["filings"]["files"] = [{"name": "x", "filingFrom": "2010-10-01", "filingTo": "2020-10-10"}]
    http = FakeHTTP()
    get = http.get
    http.get = lambda url, **k: Resp(200, good) if "CIK0001000001" in url else get(url, **k)
    (_rc, rep), sh = _run(http=http)
    c = tap.read_news_gate(sh.tabs[gate.GATE_TAB], rep["now"], sh.tabs[gate.NAMES_TAB])["companies"]
    assert "BADCO" in c["filings"] and "8-K12B" in c["blocks"]["BADCO"][0]


@pytest.mark.parametrize("ago,block", [(1.0, True), (-0.5, False), (71.9, True), (72.1, False)])
def test_w5_one_cutoff_for_coverage_and_for_a_block(ago, block):
    """ChatGPT P1-6 of 9b2e01a8: a headline of half an hour from now was no coverage and a BLOCK."""
    at = NOW - dt.timedelta(hours=ago)
    items = [{"source": "finnhub", "scope": "QQB.US", "title": "Qubit Works files for bankruptcy", "url": "https://www.reuters.com/a", "domain": "reuters.com", "published": at, "lang": "en"}]
    found = gate.name_news({("QQB.US", "finnhub"): True}, items, {"QQB.US": "Qubit Works Inc"}, NOW)[0]
    got = gate.evaluate(gate.cluster_items(gate.classify_all(items, gate.Classifier(gate.load_taxonomy()), NOW)), [], {}, NOW)
    assert found == {"QQB.US": {"finnhub": int(block)}} and any(f["level"] == "BLOCK" for f in got["names"].get("QQB.US", [])) is block
    filing = {"source": "edgar", "scope": "QQB.US", "title": "8-K", "url": "u", "form": "8-K", "items": ["4.02"], "published": at}
    got = gate.evaluate(gate.cluster_items(gate.classify_all([filing], None, NOW)), [], {}, NOW)
    assert bool(got["names"].get("QQB.US")) is (ago > 0)


@pytest.mark.parametrize("turn", [False, True])
def test_w5_one_filing_written_twice_keeps_its_adverse_item(turn, armed):
    """ChatGPT P1-4: the first copy won, and the other one held the BLOCK."""
    good = json.loads(json.dumps(BAD_SUB))
    rec = good["filings"]["recent"]
    for k in rec:
        rec[k] = rec[k] * 2
    rec["items"] = ["4.02,9.01", "8.01"][::-1 if turn else 1]
    http = FakeHTTP()
    get = http.get
    http.get = lambda url, **k: Resp(200, good) if "CIK0001000001" in url else get(url, **k)
    (_rc, rep), sh = _run(http=http)
    c = tap.read_news_gate(sh.tabs[gate.GATE_TAB], rep["now"], sh.tabs[gate.NAMES_TAB])["companies"]
    assert "BADCO" in c["blocks"] and "BADCO" not in c["filings"]
    t = dt.datetime(2026, 10, 20, tzinfo=dt.timezone.utc)
    copies = [{"source": "edgar", "scope": "QQB.US", "url": "u", "form": "8-K", "title": "t", "items": x, "published": t} for x in (["8.01"], ["4.02"])][::-1 if turn else 1]
    one = gate.classify_all(copies, None, NOW)
    assert len(one) == 1 and one[0]["items"] == ["4.02", "8.01"] and one[0]["severity"] == "H" and "non-reliance" in one[0]["title"]


def test_w5_the_number_of_an_issuer():
    """ChatGPT P1-4 of 0f8568d9: 1325670.99 and "1_325_670" were read as another issuer's number."""
    for v in (1325670.99, 1325670.0, "1_325_670", " 1325670", "1325670.0", "", None, True, -5, 0, "0", "\uff11", "12345678901", 10 ** 10):
        assert gate.cik_of(v) == 0, v
        assert gate.parse_ticker_map([{"cik_str": v, "ticker": "BADCO", "title": "x"}])["BADCO"] == (0, "")
    assert gate.cik_of("0001325670") == gate.cik_of(1325670) == 1325670
    assert gate._current_form("8-K12B") == gate._current_form("8-k12b") == "8-K12B" and gate._current_form("8-K99") == "8-K" and not gate._current_form("10-K") and not gate._current_form("SC 13D") and gate._current_form("6-k/a") == "6-K/A"


@pytest.mark.parametrize("second", [{"cik_str": 42, "ticker": "BADCO", "title": "x"}, {"cik_str": "?", "ticker": "badco ", "title": "x"}])
@pytest.mark.parametrize("turn", [False, True])
def test_w5_a_ticker_of_two_issuers_clears_nobody(second, turn, armed):
    first = {"cik_str": 1000001, "ticker": "BADCO", "title": "Bad Co"}
    rows = [first, second][::-1 if turn else 1]
    assert gate.parse_ticker_map(rows)["BADCO"] == (0, "") and gate.parse_ticker_map([first, dict(first)])["BADCO"][0] == 1000001
    http = FakeHTTP()
    get = http.get

    def ask(url, **k):
        if url != gate.EDGAR_TICKERS:
            return get(url, **k)
        return Resp(200, {str(n): r for n, r in enumerate([*rows, *[r for r in get(url, **k).json().values() if r["ticker"] != "BADCO"]])})
    http.get = ask
    (_rc, rep), sh = _run(http=http)
    c = tap.read_news_gate(sh.tabs[gate.GATE_TAB], rep["now"], sh.tabs[gate.NAMES_TAB])["companies"]
    assert "BADCO" not in c["filings"] and "BADCO" in c["checked"] and "no one issuer" in rep["sources_failed"]["edgar"]


def test_w3_the_capture_keeps_every_purchase_and_its_day_part():
    """ChatGPT P1-1 of 9b2e01a8: the page is read the next morning; the order of a name without an open pick was called working."""
    at = dt.datetime(2026, 11, 10, 20, 55, tzinfo=dt.timezone.utc)
    cap = {"ok": True, "age_h": 9.0, "as_of": at, "cash_usd": 1000.0, "settled_usd": 1000.0, "positions": {}, "stops": {}, "limits": {}, "unread": [],
           "buys": {"QQB.US": [(50.2, 20.0)], "QQC.US": [(10.0, 5.0)]}, "day_buys": {"QQB.US": 20.0}}
    got = tap.apply_capture([], {"picks": [], "is_today": True}, cap, 24.0, at + dt.timedelta(hours=9))
    assert got["all_buys"] == cap["buys"] and got["all_day_buys"] == {"QQB.US": 20.0} and got["day_buys"] == {} and got["us_closed"] is True
    held = tap.apply_capture([], {"picks": [], "is_today": True}, dict(cap, buys={}, day_buys={}), 24.0, at + dt.timedelta(hours=9))
    assert got["reserved"] > held["reserved"] == 0


def rss(*items, extra=""):
    row = "<item><title>%s</title><link>%s</link><pubDate>%s</pubDate><source url='https://www.reuters.com'>Reuters</source></item>"
    return "<?xml version='1.0'?><rss version='2.0'><channel><title>News</title>%s%s</channel></rss>" % (extra, "".join(row % i for i in items))


class Feed:
    def __init__(self, text):
        self.status_code, self.text, self.content = 200, text, text.encode()


@pytest.mark.parametrize("src", ["google_news", "bing_news", "yahoo_rss"])
def test_w2_a_feed_is_held_to_the_same_fields(src):
    """ChatGPT P1-3 of 40f69ed7: an item with an empty link, and a channel that said an error, gave the second source."""
    when, name = (NOW - dt.timedelta(hours=1)).strftime("%a, %d %b %Y %H:%M:%S GMT") if NOW.tzinfo is None else (NOW - dt.timedelta(hours=1)).astimezone(dt.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT"), {"QQB.US": "Qubit Works Inc"}

    def ask(text):
        class Web:
            def get(self, url, **k):
                return Feed(text)
        col = gate.Collector(Web(), lambda _s: None, NOW)
        got = {"google_news": lambda: col.google_news([("QQB.US", "n", "q", "en")]), "bing_news": lambda: col.bing_news([("QQB.US", "n", "q")]), "yahoo_rss": lambda: col.yahoo_rss(["QQB.US"])}[src]()
        return gate.name_news(col.asked, got, name, NOW), got, col
    good, bad = ("Qubit Works files for bankruptcy", "https://www.reuters.com/a", when), ("Qubit Works wins", "", when)
    assert ask(rss(good))[0] == ({"QQB.US": {src: 1}}, {}) and ask(rss())[0] == ({"QQB.US": {src: 0}}, {})
    for text in (rss(bad), rss(good, bad), rss(good, extra="<error>please retry</error>"), rss(good, ("Qubit Works wins", "https://a.com/b", "soon")), rss(good, ("", "https://a.com/b", when))):
        (found, failed), got, col = ask(text)
        assert (found, failed) == ({}, {"QQB.US": [src]}) and src in col.failed, text
        assert ("bankruptcy" in text) == any("bankruptcy" in i["title"] for i in got)                       # what can be read stays


def test_w5_an_error_beside_a_bankruptcy_keeps_the_block():
    """ChatGPT P1-2 of 40f69ed7."""
    row = dict(ARTICLE["marketaux"], title="Qubit Works files for bankruptcy", url="https://www.reuters.com/a", published_at=(NOW - dt.timedelta(hours=1)).astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000000Z"))

    class Web:
        def get(self, url, **k):
            return Resp(200, {"error": "retry", "data": [row]})
    col = gate.Collector(Web(), lambda _s: None, NOW)
    got = col.marketaux(["QQB.US"], "k", 9)
    assert [i["title"] for i in got] == [row["title"]] and gate.name_news(col.asked, got, {"QQB.US": "Qubit Works Inc"}, NOW)[1] == {"QQB.US": ["marketaux"]}
    names = gate.evaluate(gate.cluster_items(gate.classify_all(got, gate.Classifier(gate.load_taxonomy()), NOW)), [], {}, NOW)["names"]
    assert [f["level"] for f in names["QQB.US"]] == ["BLOCK"]


@pytest.mark.parametrize("copy_at", [NOW + dt.timedelta(minutes=33), NOW - dt.timedelta(days=59), None])
@pytest.mark.parametrize("turn", [False, True])
def test_w5_a_copy_that_may_not_speak_puts_nothing_out(copy_at, turn):
    """ChatGPT P1-1 of 40f69ed7: the same headline of the same publisher by an older source, dated later today, in September or not at all."""
    base = {"scope": "QQB.US", "title": "Qubit Works files for bankruptcy", "domain": "reuters.com", "lang": "en"}
    good = dict(base, source="finnhub", url="https://www.reuters.com/a", published=NOW - dt.timedelta(hours=1))
    items = [good, dict(base, source="gdelt", url="https://www.reuters.com/a?x=1", published=copy_at), dict(good, source="gdelt", published=copy_at)][::-1 if turn else 1]
    kept, _n = gate.usable_first([dict(i) for i in items], NOW)
    every = gate.classify_all(kept, gate.Classifier(gate.load_taxonomy()), NOW)
    names = gate.evaluate(gate.cluster_items([i for i in every if gate.usable_now(i, NOW)]), [], {}, NOW)["names"]
    assert [f["level"] for f in names["QQB.US"]] == ["BLOCK"] and kept[0]["source"] == "finnhub"
    import inspect
    src = inspect.getsource(gate.run) if hasattr(gate, "run") else open(gate.__file__, encoding="utf-8").read()
    assert "usable_first(linked, now)" in src and "cluster_items([i for i in classified if usable_now(i, now)])" in src
    macro = {"scope": "MACRO", "source": "gdelt", "published": NOW + dt.timedelta(minutes=30)}
    assert gate.usable_now(macro, NOW) and gate.usable_now({"scope": "MACRO"}, NOW)                         # the macro window is its own


def judged(items, now=NOW):
    every = gate.classify_all(gate.usable_first([dict(i) for i in items], now)[0], gate.Classifier(gate.load_taxonomy()), now)
    names = gate.evaluate(gate.cluster_items([i for i in every if gate.usable_now(i, now)]), [], {}, now)["names"]
    return every, [f["level"] for f in names.get("QQB.US", [])]


@pytest.mark.parametrize("bad_at", [NOW + dt.timedelta(minutes=33), NOW - dt.timedelta(days=59), None])
def test_w5_a_good_copy_of_a_later_run_is_recorded_beside_the_unusable_one(bad_at):
    """ChatGPT P1-1 of 50070892: the first run stored the ID of an article dated later today; the good copy of the next run was "not new" and
    the third run had forgotten the bankruptcy."""
    base = {"scope": "QQB.US", "title": "Qubit Works files for bankruptcy", "domain": "reuters.com", "url": "https://www.reuters.com/a", "lang": "en"}
    stored = set()

    def once(items, now):
        every, levels = judged(items, now)
        new, _left = gate.pick_new(every, stored, 200)
        stored.update(i["id"] for i in new)
        return new, levels
    assert once([dict(base, source="gdelt", published=bad_at)], NOW)[1] == []
    stored.add(gate.item_id(base["url"], base["title"], "gdelt", "QQB.US"))                                   # and a row written before this version
    new, levels = once([dict(base, source="finnhub", published=NOW - dt.timedelta(hours=1))], NOW + dt.timedelta(minutes=2))
    assert levels == ["BLOCK"] and len(new) == 1
    remembered = [dict(base, id=new[0]["id"], source="finnhub", published=NOW - dt.timedelta(hours=1), memory=True, first_seen=NOW)]
    assert once(remembered, NOW + dt.timedelta(minutes=4)) == ([], ["BLOCK"])
    assert once([dict(base, source="finnhub", published=NOW - dt.timedelta(hours=1))], NOW + dt.timedelta(minutes=6)) == ([], ["BLOCK"])     # the same one again is not new


@pytest.mark.parametrize("turn", [False, True])
def test_w5_two_headlines_of_one_address_are_two_observations_and_one_publisher(turn):
    """ChatGPT P1-2 of 50070892: the neutral headline of seven put the bankruptcy of eight out when it came first."""
    base = {"scope": "QQB.US", "source": "google_news", "url": "https://www.reuters.com/a", "domain": "reuters.com", "lang": "en"}
    calm = dict(base, title="Qubit Works reports results", published=NOW - dt.timedelta(hours=5))
    grave = dict(base, title="Qubit Works files for bankruptcy", published=NOW - dt.timedelta(hours=4))
    every, levels = judged([calm, grave][::-1 if turn else 1])
    assert levels == ["BLOCK"] and len(every) == 2
    old = dict(grave, memory=True, id=gate.item_id(base["url"], "", "", "QQB.US"), first_seen=NOW)              # remembered under the old ID
    assert judged([calm, old][::-1 if turn else 1])[1] == ["BLOCK"]
    small = [dict(grave, domain="a-site.com", url="https://a-site.com/1", title=t) for t in ("Qubit Works files for bankruptcy", "Qubit Works bankruptcy filing confirmed")]
    one = gate.classify_all([dict(i) for i in small[:1]], gate.Classifier(gate.load_taxonomy()), NOW)
    two = gate.classify_all([dict(i) for i in small], gate.Classifier(gate.load_taxonomy()), NOW)
    assert len(two) == 2 and gate.information_grade(one) == gate.information_grade(two)                         # said twice by one publisher is not confirmed
    macro = {"scope": "MACRO", "source": "gdelt", "url": "https://a.com/1", "title": "x"}
    assert gate.observation_id(macro, NOW) == gate.item_id("https://a.com/1", "x", "gdelt", "MACRO")


def test_w2_an_error_in_an_attribute_and_an_address_without_a_host():
    """ChatGPT P1-3 of 50070892."""
    when = (NOW - dt.timedelta(hours=1)).astimezone(dt.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
    good = ("Qubit Works wins", "https://www.reuters.com/a", when)
    assert gate.feed_fault(rss(good)) == ""
    for text in (rss(good, extra="<error code='429' message='retry'/>"), rss(good, extra="<status error='429'/>"), rss(good, ("Qubit Works wins", "https://?id=451", when)), rss(good, ("Qubit Works wins", "https://localhost/a", when))):
        assert gate.feed_fault(text) != "", text
    for bad in ("https://?id=451", "https:///a", "http://", "ftp://a.com/x", "https://[x", "a.com/x", "", None, ["https://a.com"]):
        assert not gate.web_address(bad)
        assert gate.answer_fault("finnhub", [dict(ARTICLE["finnhub"], url=bad)]) != ""
    assert gate.web_address("HTTPS://WWW.Reuters.com:443/a?b=c")


@pytest.mark.parametrize("edge", ["0001-01-01T00:00:00+03:00", "9999-12-31T23:59:59-08:00"])
def test_w5_a_time_at_the_edge_of_the_calendar_is_one_articles_fault(edge):
    """ChatGPT P1-4 of 50070892."""
    at = (NOW - dt.timedelta(hours=1)).astimezone(dt.timezone.utc)
    good = dict(ARTICLE["marketaux"], title="Qubit Works files for bankruptcy", url="https://www.reuters.com/a", published_at=at.strftime("%Y-%m-%dT%H:%M:%S.000000Z"))

    class Web:
        def get(self, url, **k):
            return Resp(200, {"data": [good, dict(ARTICLE["marketaux"], published_at=edge)]}) if "marketaux" in url else Feed(
                rss((good["title"], good["url"], at.strftime("%a, %d %b %Y %H:%M:%S GMT")), ("Another story", "https://a.com/b", edge)))
    for ask, src in ((lambda c: c.marketaux(["QQB.US"], "k", 9), "marketaux"), (lambda c: c.google_news([("QQB.US", "n", "q", "en")]), "google_news"), (lambda c: c.yahoo_rss(["QQB.US"]), "yahoo_rss")):
        col = gate.Collector(Web(), lambda _s: None, NOW)
        got = ask(col)
        assert gate.name_news(col.asked, got, {"QQB.US": "Qubit Works Inc"}, NOW) == ({}, {"QQB.US": [src]}) and judged(got)[1] == ["BLOCK"], src
    assert gate._feed_time(edge) is None


SAY = (("reuters.com", "Qubit Works files for bankruptcy"), ("bloomberg.com", "Qubit Works seeks Chapter 11 protection"),
       ("example.com", "Qubit Works denies bankruptcy filing"), ("example.com", "Qubit Works refutes bankruptcy reports"))


def said_by(*rows, hours=1.0):
    return [{"scope": "QQB.US", "source": "google_news", "title": t, "url": "https://www.%s/a" % d, "domain": d, "lang": "en", "published": NOW - dt.timedelta(hours=hours)} for d, t in rows]


@pytest.mark.parametrize("turn", [False, True])
def test_w5_a_publisher_has_one_vote(turn):
    """ChatGPT P1-1 of 24a9c940: one site denied it twice, two of four voices, and the BLOCK was gone."""
    order = (lambda *x: x[::-1]) if turn else (lambda *x: x)
    assert judged(said_by(*order(*SAY[:3])))[1] == ["BLOCK"] == judged(said_by(*order(*SAY)))[1]
    other = (("a-site.com", SAY[2][1]), ("b-site.com", SAY[3][1]))                                            # two sites are two voices, as before
    assert judged(said_by(*order(*SAY[:2], *other)))[1] == []
    falls = said_by(*order(("reuters.com", "Qubit Works misses earnings estimates"), ("example.com", "Qubit Works beats earnings estimates"), ("example.com", "Qubit Works easily beats earnings estimates")))
    one = said_by(*order(("reuters.com", "Qubit Works misses earnings estimates"), ("example.com", "Qubit Works beats earnings estimates")))
    way = lambda items: [c["direction"] for c in gate.cluster_items(gate.classify_all([dict(i) for i in items], gate.Classifier(gate.load_taxonomy()), NOW)) if c["event_type"] == "earnings"]  # noqa: E731
    assert way(falls) == way(one) == [0]
    macro = [dict(i, scope="MACRO") for i in said_by(*SAY)]
    assert gate.one_voice(macro) == gate.origins(macro) and len(gate.one_voice([dict(m, domain="", scope="QQB.US") for m in macro])) == 4


def test_w5_no_order_of_the_stories_changes_a_word():
    """ChatGPT P1-1 and P1-2 of 14e59e9b: a rumour of the same publisher that came first, and one headline that two publishers carry."""
    from itertools import permutations
    same = "Qubit Works files for bankruptcy protection in court"
    sets = ((("reuters.com", "Qubit Works reportedly files for bankruptcy"), ("reuters.com", "Qubit Works files for bankruptcy")),
            (("reuters.com", same), ("bloomberg.com", same), ("reuters.com", "Qubit Works seeks Chapter 11 protection today"), ("a-site.com", "Qubit Works denies bankruptcy filing")),
            (("reuters.com", same), ("bloomberg.com", same), ("bloomberg.com", "Qubit Works seeks Chapter 11 protection today"), ("a-site.com", "Qubit Works denies bankruptcy filing")))
    for rows in sets:
        assert {tuple(judged(said_by(*p))[1]) for p in permutations(rows)} == {("BLOCK",)}, rows
    copies = said_by(("a-site.com", same), ("b-site.com", same), ("c-site.com", same))                       # one headline is one voice, whoever carries it
    every = gate.classify_all(copies, gate.Classifier(gate.load_taxonomy()), NOW)
    assert len(gate.one_voice(every)) == 1


def test_w5_a_short_headline_is_one_voice_too():
    """ChatGPT P1-1 of 2f69196b: the same short denial on a second site was a second voice, and the BLOCK was gone."""
    from itertools import permutations
    says = (("reuters.com", "Qubit files for bankruptcy protection"), ("bloomberg.com", "Qubit seeks Chapter 11 protection"))
    denied = (("example.com", "Qubit denies bankruptcy"), ("other.com", "Qubit denies bankruptcy"))
    assert gate.origin_key({"title": denied[0][1]}) == "" != gate.headline_key({"title": denied[0][1]})
    for rows in (says + denied[:1], says + denied):
        assert {tuple(judged(said_by(*p))[1]) for p in permutations(rows)} == {("BLOCK",)}, rows
    short = said_by(("a-site.com", "Qubit bankruptcy"), ("b-site.com", "Qubit Bankruptcy!"), ("c-site.com", "Qubit bankruptcy"))       # a repeated assertion
    every = gate.classify_all(short, gate.Classifier(gate.load_taxonomy()), NOW)
    assert len(gate.one_voice(every)) == 1 and len(gate.origins([dict(i, scope="MACRO") for i in every])) == 3                          # macro as before


def test_w5_the_headline_shown_is_one_the_word_rests_on():
    """ChatGPT P2 of 2f69196b: a bankruptcy BLOCK that displayed "... denies bankruptcy filing"."""
    from itertools import permutations
    rows = (("a-site.com", "Qubit Works files for bankruptcy"), ("b-site.com", "Qubit Works seeks Chapter 11 protection"), ("reuters.com", "Qubit Works denies bankruptcy filing"))
    for p in permutations(rows):
        (c,) = gate.cluster_items(gate.classify_all(said_by(*p), gate.Classifier(gate.load_taxonomy()), NOW))
        assert "denies" not in c["headline"] or c["grade"] == 5
        (d,) = gate.cluster_items(gate.classify_all(said_by(*[r for r in p if r[0] != "b-site.com"]), gate.Classifier(gate.load_taxonomy()), NOW))
        assert d["grade"] == 5 and "denies" in d["headline"]


@pytest.mark.parametrize("sources", [("google_news", "google_news"), ("google_news", "finnhub"), ("finnhub", "google_news"), ("finnhub", "marketaux")])
@pytest.mark.parametrize("legacy", [False, True])
def test_w5_a_story_given_out_again_is_remembered_from_its_last_time(sources, legacy):
    """ChatGPT P1-2 of 24a9c940: seen first with a time that was about to expire, then with one of this morning, and forgotten with the first."""
    base = said_by(SAY[0])[0]
    old, new = dict(base, source=sources[0], published=NOW - dt.timedelta(hours=71.97)), dict(base, source=sources[1], published=NOW - dt.timedelta(hours=1))
    rows = {}

    def once(items, now):
        memory = [dict(base, id=k, source=v["source"], published=v["published"], memory=True, first_seen=NOW) for k, v in rows.items() if now - dt.timedelta(hours=72) <= v["published"] <= now]
        every, levels = judged(items + memory, now)
        fresh, _left = gate.pick_new(every, rows, 200)
        rows.update({gate.item_id(i["url"], "", "", "QQB.US") if legacy and not rows else i["id"]: i for i in fresh})
        return len(fresh), levels
    assert once([old], NOW) == (1, ["BLOCK"])
    assert once([new], NOW + dt.timedelta(minutes=2)) == (1, ["BLOCK"])
    assert once([], NOW + dt.timedelta(minutes=4)) == (0, ["BLOCK"]) and once([], NOW + dt.timedelta(hours=70.9)) == (0, ["BLOCK"]) and once([], NOW + dt.timedelta(hours=71.1)) == (0, [])
    for both in ([old, new], [new, old]):
        rows.clear()
        legacy = False
        assert once(both, NOW)[1] == ["BLOCK"] and once([], NOW + dt.timedelta(minutes=4))[1] == ["BLOCK"]
    kept, _n = gate.fold_new_sources([dict(old, scope="MACRO", source="gdelt"), dict(new, scope="MACRO", source="finnhub")])
    assert len(kept) == 1                                                    # a macro copy is folded as before
    one, two = gate.classify_all([dict(old)], gate.Classifier(gate.load_taxonomy()), NOW), gate.classify_all([dict(old), dict(new)], gate.Classifier(gate.load_taxonomy()), NOW)
    assert gate.information_grade(one) == gate.information_grade(two)        # said again is not confirmed


def test_w5_seconds_and_the_status_of_a_feed():
    """ChatGPT P2 of 24a9c940."""
    i = dict(said_by(SAY[0])[0], id="1", first_seen=NOW, published=NOW.astimezone(dt.timezone.utc).replace(second=30))
    at = i["published"].replace(second=0)
    cell = gate.item_row(i, "r")[2]
    assert cell == gate.fmt_utc(at) + ":30" and gate._parse_stamp(cell, dt.timezone.utc) == i["published"].replace(microsecond=0)      # remembered to the second
    assert gate.item_row(dict(i, scope="MACRO"), "r")[2] == gate.fmt_utc(at) == gate.item_row(dict(i, published=at), "r")[2]
    good = ("Qubit Works wins", "https://www.reuters.com/a", (NOW - dt.timedelta(hours=1)).astimezone(dt.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT"))
    assert gate.feed_fault(rss(good, extra="<status>error</status>")) and not gate.feed_fault(rss(good, extra="<status>ok</status>"))
