"""research_reference 1.0.1 - the bill series and the split events beside the research history.

Every symbol here is invented (ZQ...). No real share appears, nothing is ranked and no factor is computed.

F1   the config: the Treasury first and primary, the provider a cross-check, from 2002; sane limits
F2   provider bills: a year's answer is kept only when every day is in the year, days and tenors are unique, every
     rate is a number and a 4-week coupon is there; otherwise no rate is kept
F3   Treasury bills: the verified element names; the daily coupon, never the average; INDEX_DATE agrees with
     QUOTE_DATE; an unknown layout keeps no rate
F4   splits: the ratio kept as given; a malformed event or two on one day quarantines the answer; [] is no split
F5   the sources: every attempt's bytes kept as they arrived; strict UTF-8; 404 is no data; the key never comes back
F6   bills: every year from 2002 to this year not done, both sources; raw, then rows, then the fetch rows
F7   bills: a year is done once fetched more than ten days after it ended; this year is read every run
F8   splits: the names whose bars count and have no finished splits fetch since; quarantined is finished
F9   the budget counts every provider attempt; when it is used the run stops and records nothing it did not ask
F10  splits: chunks - raw, rows, then the fetch rows; the minutes and the failure stop
F11  without --write a handful is read and nothing is created or loaded
F12  the log names no symbol; a stop says where and names no symbol or key
F13  main(): the switch, a missing key, --limit
F14  the pin, the workflow and the append-only source
"""
import base64
import datetime as dt
import hashlib
import io
import json
import re
import sys
import urllib.error
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import research_reference as rf  # noqa: E402

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 12, 17, 13, 0, 0, tzinfo=UTC)
KEY = "SECRETKEY123"


def cfg(**capture):
    c, _ = rf.load_config()
    c = json.loads(json.dumps(c))
    c["bills"]["from_year"] = 2024
    c["capture"].update(capture)
    return c


def next_link(year, offset, limit=1000):
    """The provider's next link as the documented offset pagination writes it."""
    return (f"https://eodhd.com/api/ust/bill-rates?filter%5Byear%5D={year}&page%5Blimit%5D={limit}"
            f"&page%5Boffset%5D={offset}&fmt=json")


def provider_page(year, rows, total=None, extra=None, nxt=None):
    data = [{"date": f"{year}-{m:02d}-02", "tenor": t, "discount": 4.1, "coupon": 4.2, "avg_discount": 4.0,
             "avg_coupon": 4.1, "maturity_date": f"{year}-{m:02d}-30", "cusip": "912797XX1"}
            for m in range(1, rows + 1) for t in ("4WK", "13WK")] + list(extra or [])
    return json.dumps({"meta": {"total": len(data) if total is None else total}, "data": data, "links": {"next": nxt}})


def entry(day, four=("1.16", "1.18"), avg=("1.16", "1.18"), quote=None, thirteen=("1.20", "1.22"), more=""):
    q = quote if quote is not None else day
    return f"""<entry><id>x</id><content type="application/xml"><m:properties>
<d:INDEX_DATE m:type="Edm.DateTime">{day}T00:00:00</d:INDEX_DATE>
<d:QUOTE_DATE m:type="Edm.DateTime">{q}T00:00:00</d:QUOTE_DATE>
<d:ROUND_B1_CLOSE_4WK_2 m:type="Edm.Double">{four[0]}</d:ROUND_B1_CLOSE_4WK_2>
<d:ROUND_B1_YIELD_4WK_2 m:type="Edm.Double">{four[1]}</d:ROUND_B1_YIELD_4WK_2>
<d:MATURITY_DATE_4WK m:type="Edm.DateTime">{day[:4]}-01-30T00:00:00</d:MATURITY_DATE_4WK>
<d:CUSIP_4WK>912795LW9</d:CUSIP_4WK>
<d:CS_4WK_CLOSE_AVG m:type="Edm.Double">{avg[0]}</d:CS_4WK_CLOSE_AVG>
<d:CS_4WK_YIELD_AVG m:type="Edm.Double">{avg[1]}</d:CS_4WK_YIELD_AVG>
<d:ROUND_B1_CLOSE_6WK_2 m:type="Edm.Double" m:null="true"></d:ROUND_B1_CLOSE_6WK_2>
<d:ROUND_B1_YIELD_6WK_2 m:type="Edm.Double" m:null="true"></d:ROUND_B1_YIELD_6WK_2>
<d:ROUND_B1_CLOSE_13WK_2 m:type="Edm.Double">{thirteen[0]}</d:ROUND_B1_CLOSE_13WK_2>
<d:ROUND_B1_YIELD_13WK_2 m:type="Edm.Double">{thirteen[1]}</d:ROUND_B1_YIELD_13WK_2>
{more}</m:properties></content></entry>"""


def feed(*entries):
    return ('<?xml version="1.0" encoding="utf-8"?><feed xmlns="http://www.w3.org/2005/Atom" '
            'xmlns:d="http://schemas.microsoft.com/ado/2007/08/dataservices" '
            'xmlns:m="http://schemas.microsoft.com/ado/2007/08/dataservices/metadata">' + "".join(entries) + "</feed>")


def treasury_xml(year, days=2):
    return feed(*[entry(f"{year}-01-{d + 1:02d}") for d in range(1, days + 1)])


class FakeSource:
    """Answers as the live source gives them. Provider requests ask the gate first, as the live source does."""

    def __init__(self, splits=None, provider=None, treasury=None):
        self.splits_map = splits or {}
        self.provider_map = provider or {}
        self.treasury_map = treasury or {}
        self.calls = []
        self.gate = None

    def _ans(self, v, url, gated, page=0):
        if gated and self.gate is not None and not self.gate():
            return {"status": "deferred", "body": b"", "http": None, "attempts": [], "url": url, "budget_used": True}
        if v in ("failed", "no_data", "unreadable"):
            http = 404 if v == "no_data" else 500 if v == "failed" else 200
            body = b"<html>bad</html>" if v == "unreadable" else b""
            return {"status": v, "body": b"", "http": http, "url": url,
                    "attempts": [{"page": page, "attempt": 1, "http": http, "outcome": "error" if v != "unreadable"
                                  else "rejected", "body": body, "url": url,
                                  "received_at": f"2026-12-17T13:00:{len(self.calls):02d}Z"}]}
        raw = v.encode("utf-8") if isinstance(v, str) else v
        return {"status": "ok", "body": raw, "http": 200, "url": url,
                "attempts": [{"page": page, "attempt": 1, "http": 200, "outcome": "accepted", "body": raw, "url": url,
                              "received_at": f"2026-12-17T13:00:{len(self.calls):02d}Z"}]}

    def provider_bills(self, year, offset, limit, page=0):
        self.calls.append(("provider", year))
        v = self.provider_map.get(year, provider_page(year, 2))
        if isinstance(v, list):
            v = v[page]
        return self._ans(v, f"https://p/bills?y={year}&p={page}", True, page)

    def treasury_bills(self, year):
        self.calls.append(("treasury", year))
        return self._ans(self.treasury_map.get(year, treasury_xml(year)), f"https://t/bills?y={year}", False)

    def splits(self, code, start):
        self.calls.append(("splits", code))
        return self._ans(self.splits_map.get(code, "[]"), f"https://p/splits/{code}.US", True)


class Store:
    """A fake archive: the collector's own fetch rows decide what is done; the bars' fetches are given."""

    def __init__(self, bars=("ZQA.US", "ZQB.US", "ZQC.US")):
        self.bars = list(bars)
        self.tables = {t: [] for t in rf.TABLES}
        self.created = []
        self.order = []

    def make(self, monkeypatch):
        st = self

        class A(rf.Archive):
            def present(self, table):
                return table == "research_fetches" or table in st.created

            def ensure(self):
                for t in rf.TABLES:
                    if t not in st.created:
                        st.created.append(t)

            def append(self, table, rows, run_id):
                assert table in st.created
                st.tables[table].extend(json.loads(json.dumps(rows)))
                st.order.append((table, len(rows)))
                return len(rows)

            def done_years(self, part, after):
                out = set()
                for f in st.tables["research_reference_fetches"]:
                    if f["part"] == part and f["status"] == "ok":
                        y = int(f["key"])
                        if f["fetched_at"][:10] > (dt.date(y, 12, 31) + dt.timedelta(days=after)).isoformat():
                            out.add(y)
                return out

            def split_todo(self):
                done = {f["key"] for f in st.tables["research_reference_fetches"]
                        if f["part"] == "splits" and f["status"] in rf.SPLITS_DONE}
                return [s for s in sorted(st.bars) if s not in done]

        return A(object(), "p", "d", "US")


def go(store, monkeypatch, source=None, c=None, write=True, part="all", limit=0, now=NOW, clock=None, budget=None):
    arc = store.make(monkeypatch)
    return rf.run(arc, source or FakeSource(), cfg=c or cfg(), cfg_sha="c" * 64, part=part, write=write,
                  limit=limit, now_fn=lambda: now, clock=clock or (lambda: 0.0), budget=budget, run_id="77",
                  commit="abc")


# --------------------------------------------------------------------------- F1
def test_f1_the_config():
    c, sha = rf.load_config()
    assert re.fullmatch(r"[0-9a-f]{64}", sha)
    assert c["bills"]["from_year"] == 2002 and c["bills"]["sources"] == ["treasury", "provider"]
    assert c["bills"]["primary"] == "treasury" and c["bills"]["complete_after_days"] == 10
    assert c["splits"]["from"] == "1990-01-01"
    cap = c["capture"]
    assert 0 < cap["budget_share"] <= 0.8 and cap["max_minutes"] + 30 <= 360 and cap["attempts"] >= 2
    assert cap["stop_after_failed"] > 0 and 0 < cap["stop_failed_share"] < 1
    assert set(rf.PARTS) == {"bills_provider", "bills_treasury", "splits"}


# --------------------------------------------------------------------------- F2
def test_f2_provider_bills():
    rows, problems = rf.parse_provider_bills([provider_page(2024, 3)], 2024)
    assert len(rows) == 6 and problems == []
    assert rows[0] == {"date": "2024-01-02", "tenor": "13WK", "discount": 4.1, "coupon": 4.2, "avg_discount": 4.0,
                       "avg_coupon": 4.1, "maturity_date": "2024-01-30", "cusip": "912797XX1"}
    for bad_text in ("[]", '{"data": {}}', '"x"'):
        with pytest.raises(ValueError):
            rf.parse_provider_bills([bad_text], 2024)


@pytest.mark.parametrize("page,why", [
    (provider_page(2024, 3, total=9), "states 9 rows and gives 6"),
    (provider_page(2025, 2), "outside the year"),                               # ChatGPT: 2025 days for 2024
    (provider_page(2024, 1, extra=[{"date": "2024-01-02", "tenor": "4WK", "coupon": 4.2}]), "given twice"),
    (provider_page(2024, 1, extra=[{"date": "x", "tenor": "4WK", "coupon": 1}]), "malformed"),
    (provider_page(2024, 1, extra=[{"date": "2024-02-02", "tenor": "4 weeks", "coupon": 1}]), "malformed"),
    (provider_page(2024, 1, extra=[{"date": "2024-02-02", "tenor": "4WK", "coupon": "N/A"}]), "malformed"),
    (json.dumps({"meta": {"total": 1}, "data": [{"date": "2024-01-02", "tenor": "13WK", "coupon": 1}]}),
     "no usable 4-week"),                                                       # ChatGPT: a year without the 4WK
    (json.dumps({"meta": {"total": 1}, "data": ["x"]}), "not an object"),
])
def test_f2_a_problem_keeps_no_rate(page, why):
    rows, problems = rf.parse_provider_bills([page], 2024)
    assert any(why in p for p in problems), problems


# --------------------------------------------------------------------------- F3
def test_f3_treasury_bills_with_the_verified_element_names():
    rows, problems = rf.parse_treasury_bills(feed(entry("2003-01-02")), 2003)
    assert problems == []
    four = [r for r in rows if r["tenor"] == "4WK"][0]
    assert four == {"date": "2003-01-02", "tenor": "4WK", "discount": 1.16, "coupon": 1.18, "avg_discount": 1.16,
                    "avg_coupon": 1.18, "maturity_date": "2003-01-30", "cusip": "912795LW9"}
    assert [r["tenor"] for r in rows] == ["13WK", "4WK"]                       # the 6-week bill was not issued


def test_f3_the_daily_coupon_never_the_average():
    """ChatGPT, 17 Dec: on 31 Dec 2003 the daily 4-week yield is 0.90 and the average 0.85."""
    rows, problems = rf.parse_treasury_bills(feed(entry("2003-12-31", four=("0.88", "0.90"), avg=("0.83", "0.85"))),
                                             2003)
    four = [r for r in rows if r["tenor"] == "4WK"][0]
    assert problems == [] and four["coupon"] == 0.90 and four["avg_coupon"] == 0.85 and four["discount"] == 0.88


@pytest.mark.parametrize("text,why", [
    (feed(entry("2025-01-02")), "outside the year"),
    (feed(entry("2024-01-02", quote="2024-01-03")), "QUOTE_DATE differs"),          # ChatGPT: two dates, one item
    (feed(entry("2024-01-02"), entry("2024-01-02")), "given twice"),
    (feed(entry("2024-01-02").replace("INDEX_DATE", "SOME_DATE")), "without a readable INDEX_DATE"),
    (feed(entry("2024-01-02", four=("", ""))), "no usable 4-week"),
    (feed(entry("2024-01-02", thirteen=("x", "1.2"))), "not a number"),
    (feed(entry("2024-01-02").replace("ROUND_B1_YIELD", "RATE").replace("ROUND_B1_CLOSE", "PRICE")), "no usable"),
])
def test_f3_an_unknown_layout_keeps_no_rate(text, why):
    rows, problems = rf.parse_treasury_bills(text, 2024)
    assert any(why in p for p in problems), problems


def test_f3_answers_that_are_not_the_feed():
    with pytest.raises(ValueError, match="document type"):
        rf.parse_treasury_bills('<!DOCTYPE x [<!ENTITY a "b">]><feed/>', 2024)
    with pytest.raises(ValueError, match="no entry"):
        rf.parse_treasury_bills("<feed></feed>", 2024)


# --------------------------------------------------------------------------- F4
def test_f4_splits():
    rows, problems = rf.parse_splits('[{"date": "2020-08-31", "split": "4.000000/1.000000"},'
                                     ' {"date": "2026-07-13", "split": "1.000000/10.000000"}]')
    assert problems == []
    assert rows == [{"date": "2020-08-31", "split": "4.000000/1.000000", "new_shares": 4.0, "old_shares": 1.0},
                    {"date": "2026-07-13", "split": "1.000000/10.000000", "new_shares": 1.0, "old_shares": 10.0}]
    assert rf.parse_splits("[]") == ([], [])
    with pytest.raises(ValueError):
        rf.parse_splits('{"date": "2020-08-31"}')


@pytest.mark.parametrize("text,why", [
    ('[{"date": "2020-08-31", "split": "4/1"}, {"date": "2020-08-31", "split": "1/10"}]', "two events on one day"),
    ('[{"date": "2020-08-31", "split": "4/1"}, {"date": "2021-01-01", "split": "0/1"}]', "malformed"),
    ('[{"date": "", "split": "2/1"}]', "malformed"),
    ('[{"date": "2022-01-03", "split": "two for one"}]', "malformed"),
    ('["x"]', "malformed"),
])
def test_f4_conflicts_and_malformed_events_are_problems(text, why):
    rows, problems = rf.parse_splits(text)
    assert any(why in p for p in problems)


# --------------------------------------------------------------------------- F5
class Resp(io.BytesIO):
    status = 200
    headers = {}

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_f5_every_attempt_is_kept_as_it_arrived_and_the_key_never_comes_back():
    seen = []

    def opener(req, timeout):
        seen.append(req.full_url)
        if "/splits/ZQN" in req.full_url:
            raise urllib.error.HTTPError(req.full_url, 404, "nf", {}, io.BytesIO(b'{"error":"nf"}'))
        if "/splits/ZQW" in req.full_url:
            return Resp(b"<html>not json</html>")
        if "/splits/ZQU" in req.full_url:
            return Resp(b'["\xff\xfe"]')                                       # not UTF-8: never repaired
        if "/splits/ZQL" in req.full_url:
            return Resp(b"[" + b" " * 100 + b"]")
        return Resp(b'[{"date": "2020-08-31", "split": "4/1"}]')

    src = rf.LiveSource(KEY, cfg(max_answer_bytes=50, attempts=2), opener=opener, sleep=lambda s: None)
    ok = src.splits("ZQA", "1990-01-01")
    assert ok["status"] == "ok" and ok["body"] == b'[{"date": "2020-08-31", "split": "4/1"}]'
    assert ok["url"] == "https://eodhd.com/api/splits/ZQA.US?from=1990-01-01&fmt=json"
    assert KEY in seen[-1] and KEY not in repr(ok)                             # sent, never returned
    assert ok["attempts"] == [{"page": 0, "attempt": 1, "http": 200, "outcome": "accepted", "body": ok["body"],
                               "url": ok["url"], "received_at": ok["attempts"][0]["received_at"]}]
    nd = src.splits("ZQN", "1990-01-01")
    assert nd["status"] == "no_data" and nd["attempts"][0]["body"] == b'{"error":"nf"}' and len(nd["attempts"]) == 1
    wrong = src.splits("ZQW", "1990-01-01")
    assert wrong["status"] == "unreadable" and [a["body"] for a in wrong["attempts"]] == [b"<html>not json</html>"] * 2
    bad = src.splits("ZQU", "1990-01-01")
    assert bad["status"] == "unreadable" and bad["attempts"][0]["body"] == b'["\xff\xfe"]'   # the bytes, unchanged
    assert src.splits("ZQL", "1990-01-01")["status"] == "unreadable"
    big = rf.LiveSource(KEY, cfg(), opener=lambda r, t: Resp(treasury_xml(2024).encode()), sleep=lambda s: None)
    t = big.treasury_bills(2024)
    assert t["status"] == "ok" and t["url"].startswith(rf.TREASURY_URL) and "field_tdr_date_value=2024" in t["url"]
    p = big.provider_bills(2024, 0, 1000)
    assert "filter%5Byear%5D=2024" in p["url"] and KEY not in p["url"]


def test_f5_the_gate_is_asked_before_every_provider_attempt_and_never_for_the_treasury():
    calls = []

    def opener(req, timeout):
        calls.append(req.full_url)
        return Resp(b"<html>x</html>")

    src = rf.LiveSource(KEY, cfg(attempts=3), opener=opener, sleep=lambda s: None)
    src.gate = rf.Allowance(2)
    ans = src.splits("ZQA", "1990-01-01")
    assert len(calls) == 2 and ans["status"] == "unreadable" and ans["budget_used"] is True
    assert len(ans["attempts"]) == 2
    assert src.splits("ZQB", "1990-01-01") == {"status": "deferred", "body": b"", "http": None, "attempts": [],
                                               "budget_used": True, "url": ans["url"].replace("ZQA", "ZQB")}
    assert len(calls) == 2
    assert src.treasury_bills(2024)["status"] == "ok"                          # not the provider: not counted
    assert len(calls) == 3 and src.gate.used == 2 and src.gate.left == 0


# --------------------------------------------------------------------------- F6
def test_f6_bills_every_year_both_sources_raw_then_rows_then_fetches(monkeypatch):
    st = Store()
    src = FakeSource()
    assert go(st, monkeypatch, src, part="bills") == 0
    assert src.calls == [("treasury", 2024), ("treasury", 2025), ("treasury", 2026),
                         ("provider", 2024), ("provider", 2025), ("provider", 2026)]
    assert st.order[:3] == [("research_reference_raw", 3), ("research_bill_rates", 12),
                            ("research_reference_fetches", 3)]
    f = st.tables["research_reference_fetches"]
    assert [x["part"] for x in f] == ["bills_treasury"] * 3 + ["bills_provider"] * 3
    assert all(x["status"] == "ok" and x["pages"] == 1 and x["bad_rows"] == 0 for x in f)
    assert [x["source_url"] for x in f] == [f"https://t/bills?y={y}" for y in (2024, 2025, 2026)] + \
        [f"https://p/bills?y={y}&p=0" for y in (2024, 2025, 2026)]
    raw = st.tables["research_reference_raw"]
    assert [r["fetch_id"] for r in raw] == [x["fetch_id"] for x in f]
    for r, x in zip(raw, f):
        body = base64.b64decode(r["body_b64"])
        assert r["body_sha256"] == hashlib.sha256(body).hexdigest() == x["answer_sha256"]
        assert r["body_bytes"] == len(body) == x["answer_bytes"] and r["source_url"] == x["source_url"]
        assert r["outcome"] == "accepted" and (r["page"], r["attempt"]) == (0, 1)
    bills = st.tables["research_bill_rates"]
    assert {b["source"] for b in bills} == {"treasury", "provider"} and len(bills) == 24
    assert all(set(b) == {k["name"] for k in rf.SCHEMA_BILLS} for b in bills)
    assert all(set(r) == {k["name"] for k in rf.SCHEMA_RAW} for r in raw)
    assert all(set(x) == {k["name"] for k in rf.SCHEMA_FETCHES} for x in f)


def test_f6_pages_are_kept_apart_and_hashed_apart(monkeypatch):
    st = Store()
    days = [(dt.date(2024, 1, 1) + dt.timedelta(days=i)).isoformat() for i in range(250)]
    data = [{"date": d, "tenor": t, "discount": 4.1, "coupon": 4.2} for d in days
            for t in ("4WK", "8WK", "13WK", "26WK")]                 # 1,000 rows: a full page, so the next is asked
    body = {"meta": {"total": 1001}, "data": data, "links": {"next": next_link(2024, 1000)}}
    last = {"meta": {"total": 1001}, "data": [{"date": "2024-12-30", "tenor": "26WK", "coupon": 4.0}],
            "links": {"next": None}}
    pages = [json.dumps(body), json.dumps(last)]
    src = FakeSource(provider={2024: pages})
    go(st, monkeypatch, src, c=cfg(), part="bills", limit=1)
    f = [x for x in st.tables["research_reference_fetches"] if x["part"] == "bills_provider"][0]
    raw = [r for r in st.tables["research_reference_raw"] if r["part"] == "bills_provider"]
    assert [r["page"] for r in raw] == [0, 1] and f["pages"] == 2 and f["status"] == "ok"
    assert [r["source_url"] for r in raw] == ["https://p/bills?y=2024&p=0", "https://p/bills?y=2024&p=1"]
    assert raw[0]["received_at"] != raw[1]["received_at"]                      # each attempt's own time
    digests = [hashlib.sha256(p.encode()).hexdigest() for p in pages]
    assert [r["body_sha256"] for r in raw] == digests
    assert f["answer_sha256"] == hashlib.sha256("".join(d + "\n" for d in digests).encode()).hexdigest()


def test_f6_a_year_that_cannot_be_read_keeps_no_rate_and_its_bytes(monkeypatch):
    st = Store()
    src = FakeSource(treasury={2025: "<feed><broken"}, provider={2024: "failed", 2026: provider_page(2025, 2)})
    assert go(st, monkeypatch, src, part="bills") == 0
    f = {(x["part"], x["key"]): x for x in st.tables["research_reference_fetches"]}
    assert f[("bills_treasury", "2025")]["status"] == "unreadable" and f[("bills_treasury", "2025")]["rows"] == 0
    assert f[("bills_provider", "2024")]["status"] == "failed"
    assert f[("bills_provider", "2026")]["status"] == "unreadable" and f[("bills_provider", "2026")]["bad_rows"] > 0
    assert not [b for b in st.tables["research_bill_rates"] if b["fetch_id"] in
                (f[("bills_treasury", "2025")]["fetch_id"], f[("bills_provider", "2026")]["fetch_id"])]
    raw = {(r["part"], r["key"]): r for r in st.tables["research_reference_raw"]}
    assert base64.b64decode(raw[("bills_treasury", "2025")]["body_b64"]) == b"<feed><broken"
    assert raw[("bills_provider", "2024")]["outcome"] == "error"


# --------------------------------------------------------------------------- F7
def test_f7_a_year_is_done_once_fetched_after_it_ended(monkeypatch):
    st = Store()
    go(st, monkeypatch, part="bills", now=dt.datetime(2026, 1, 5, tzinfo=UTC))     # 2025 not yet complete
    src = FakeSource()
    go(st, monkeypatch, src, part="bills", now=dt.datetime(2026, 1, 20, tzinfo=UTC))
    assert ("treasury", 2024) not in src.calls and ("treasury", 2025) in src.calls and ("treasury", 2026) in src.calls
    src2 = FakeSource()
    go(st, monkeypatch, src2, part="bills", now=dt.datetime(2026, 1, 21, tzinfo=UTC))
    assert src2.calls == [("treasury", 2026), ("provider", 2026)]                   # this year, every run


def test_f7_the_done_query():
    seen = []

    class A(rf.Archive):
        def present(self, table):
            return True

        def q(self, sql):
            seen.append(sql)
            return [{"key": "2024"}]

    a = A(object(), "p", "d", "US")
    assert a.done_years("bills_treasury", 10) == {2024}
    assert "part = 'bills_treasury' AND status = 'ok'" in seen[0]
    assert "DATE(fetched_at) > DATE_ADD(DATE(CAST(key AS INT64), 12, 31), INTERVAL 10 DAY)" in seen[0]
    assert a.done_years("bills_other", 10) == set()


# --------------------------------------------------------------------------- F8
def test_f8_split_todo_query():
    seen = []

    class A(rf.Archive):
        def __init__(self, *a, present=True):
            super().__init__(*a)
            self._p = present

        def present(self, table):
            return self._p

        def q(self, sql):
            seen.append(sql)
            return [{"symbol": "ZQA.US"}]

    assert A(object(), "p", "d", "US").split_todo() == ["ZQA.US"]
    assert "s.sp_at IS NULL OR s.sp_at < b.bars_at" in seen[-1]
    assert "status IN ('ok', 'no_data', 'quarantined')" in seen[-1]
    assert "track = 'stock' AND status = 'ok'" in seen[-1]
    assert A(object(), "p", "d", "US", present=False).split_todo() == ["ZQA.US"]
    assert "research_reference_fetches" not in seen[-1]

    class B(A):
        def q(self, sql):
            return [{"symbol": "ZQ'A.US"}]
    with pytest.raises(RuntimeError, match="cannot read"):
        B(object(), "p", "d", "US").split_todo()


def test_f8_splits_are_read_once_kept_as_given_and_conflicts_quarantined(monkeypatch):
    st = Store(bars=("ZQA.US", "ZQB.US", "ZQC.US", "ZQD.US", "ZQE.US"))
    src = FakeSource(splits={"ZQA": '[{"date": "2020-08-31", "split": "4.000000/1.000000"}]', "ZQB": "no_data",
                             "ZQC": "[]", "ZQD": '[{"date": "2020-08-31", "split": "4/1"}, {"date": "2020-08-31",'
                             ' "split": "1/10"}]', "ZQE": '{"not": "a list"}'})
    assert go(st, monkeypatch, src, part="splits") == 0
    ev = st.tables["research_split_events"]
    assert ev == [{"date": "2020-08-31", "split": "4.000000/1.000000", "new_shares": 4.0, "old_shares": 1.0,
                   "symbol": "ZQA.US", "fetch_id": ev[0]["fetch_id"]}]
    f = {x["key"]: x for x in st.tables["research_reference_fetches"]}
    assert {k: v["status"] for k, v in f.items()} == {"ZQA.US": "ok", "ZQB.US": "no_data", "ZQC.US": "ok",
                                                     "ZQD.US": "quarantined", "ZQE.US": "unreadable"}
    assert f["ZQC.US"]["rows"] == 0 and f["ZQD.US"]["rows"] == 0 and f["ZQD.US"]["bad_rows"] == 1
    raw = {r["key"]: r for r in st.tables["research_reference_raw"]}
    assert b'"1/10"' in base64.b64decode(raw["ZQD.US"]["body_b64"])           # kept for review
    src2 = FakeSource()
    go(st, monkeypatch, src2, part="splits")
    assert src2.calls == [("splits", "ZQE")]                                    # only the unreadable one again


# --------------------------------------------------------------------------- F9
def test_f9_the_budget_counts_every_provider_attempt(monkeypatch, capsys):
    st = Store(bars=[f"ZQ{i:03d}.US" for i in range(30)])
    asked = []

    src = FakeSource()

    def budget(planned, share, today):                                         # the provider's day has room for 10
        asked.append(planned)
        made = len([x for x in src.calls if x[0] != "treasury"])
        return (made + planned <= 10, f"{planned}")
    c = cfg(budget_steps=[20, 10, 5])
    go(st, monkeypatch, src, c=c, part="all", budget=budget)
    assert asked == [36, 20, 10, 10, 1]          # 2 pages x 3 provider years + 30 names; then the day is asked again
    provider_calls = [x for x in src.calls if x[0] != "treasury"]
    assert len(provider_calls) == 11                                           # 10 allowed, the 11th refused
    assert len([x for x in st.tables["research_reference_fetches"] if x["part"] != "bills_treasury"]) == 10
    assert len([x for x in src.calls if x[0] == "treasury"]) == 3              # the Treasury is not counted
    assert "10 requests made, 10 planned, 1 further budget checks" in capsys.readouterr().err
    st2 = Store()
    go(st2, monkeypatch, FakeSource(), c=c, part="splits", budget=lambda p, s, t: (False, "no"))
    assert st2.tables["research_reference_fetches"] == []


def test_f9_retries_use_the_allowance(monkeypatch):
    calls = []

    def opener(req, timeout):
        calls.append(1)
        return Resp(b"<html>x</html>")

    st = Store(bars=[f"ZQ{i:03d}.US" for i in range(10)])
    src = rf.LiveSource(KEY, cfg(attempts=3), opener=opener, sleep=lambda s: None)
    go(st, monkeypatch, src, c=cfg(attempts=3, budget_steps=[]), part="splits",
       budget=lambda p, s, t: (len(calls) + p <= 10, "ok"))
    assert len(calls) == 10                                                   # 10 allowed: 3 + 3 + 3 + 1
    f = st.tables["research_reference_fetches"]
    assert [x["tries"] for x in f] == [3, 3, 3, 1] and all(x["status"] == "unreadable" for x in f)


# --------------------------------------------------------------------------- F10
def test_f10_chunks_raw_rows_then_fetch_rows(monkeypatch):
    st = Store(bars=[f"ZQ{i:03d}.US" for i in range(5)])
    src = FakeSource(splits={f"ZQ{i:03d}": '[{"date": "2020-08-31", "split": "2/1"}]' for i in range(5)})
    go(st, monkeypatch, src, c=cfg(chunk_rows=2), part="splits")
    assert st.order == [("research_reference_raw", 2), ("research_split_events", 2), ("research_reference_fetches", 2),
                        ("research_reference_raw", 2), ("research_split_events", 2), ("research_reference_fetches", 2),
                        ("research_reference_raw", 1), ("research_split_events", 1), ("research_reference_fetches", 1)]


def test_f10_the_minutes_and_the_failure_stop(monkeypatch):
    st = Store(bars=[f"ZQ{i:03d}.US" for i in range(30)])
    ticks = iter(range(0, 10_000, 60))
    src = FakeSource()
    go(st, monkeypatch, src, c=cfg(max_minutes=2), part="splits", clock=lambda: float(next(ticks)))
    assert 1 <= len(src.calls) <= 3
    st4 = Store(bars=[f"ZQ{i:03d}.US" for i in range(60)])
    bad = FakeSource(splits={f"ZQ{i:03d}": "failed" for i in range(60)})
    with pytest.raises(RuntimeError, match="requests keep failing"):
        go(st4, monkeypatch, bad, c=cfg(stop_after_failed=5, stop_failed_share=0.5), part="splits")
    assert len(st4.tables["research_reference_fetches"]) == 5   # what was read is kept


# --------------------------------------------------------------------------- F11
def test_f11_without_write_a_handful_is_read_and_nothing_loaded(monkeypatch, capsys):
    st = Store(bars=[f"ZQ{i:03d}.US" for i in range(40)])
    src = FakeSource()
    assert go(st, monkeypatch, src, write=False) == 0
    assert st.created == [] and st.order == []
    assert len([c for c in src.calls if c[0] == "splits"]) == 25
    assert [c for c in src.calls if c[0] != "splits"] == [("treasury", 2025), ("treasury", 2026),
                                                         ("provider", 2025), ("provider", 2026)]
    assert "nothing was loaded" in capsys.readouterr().err


# --------------------------------------------------------------------------- F12
def test_f12_the_log_names_no_symbol(monkeypatch, capsys):
    st = Store(bars=["ZQA.US", "ZQB_old.US"])
    go(st, monkeypatch, FakeSource(splits={"ZQB_old": "failed"}))
    err = capsys.readouterr().err
    assert "ZQA" not in err and "ZQB" not in err and err.count(f"[research_reference v{rf.__version__}]") >= 6


def test_f12_a_stop_says_where_and_names_no_symbol_or_key(monkeypatch, capsys):
    monkeypatch.setenv("TFB_RESEARCH_REFERENCE", "on")
    monkeypatch.setenv("EODHD_API_KEY", KEY)

    def boom(*a, **k):
        raise RuntimeError(f"could not load ZQA.US with {KEY} at https://x/splits/ZQB_old.US")
    monkeypatch.setattr(rf, "run", boom)
    assert rf.main([], session=object(), source=FakeSource()) == 1
    err = capsys.readouterr().err
    assert KEY not in err and "ZQA" not in err and "ZQB" not in err and "<symbol>" in err and "at " in err


# --------------------------------------------------------------------------- F13
def test_f13_main(monkeypatch, capsys):
    monkeypatch.setenv("TFB_RESEARCH_REFERENCE", "off")
    assert rf.main(["--write"]) == 0 and "off: nothing was read" in capsys.readouterr().err
    monkeypatch.setenv("TFB_RESEARCH_REFERENCE", "on")
    monkeypatch.delenv("EODHD_API_KEY", raising=False)
    assert rf.main([]) == 2 and "EODHD_API_KEY is missing" in capsys.readouterr().err
    assert rf.main(["--limit", "-1"], source=FakeSource()) == 2


def test_f13_limit_caps_each_part(monkeypatch):
    st = Store(bars=[f"ZQ{i:03d}.US" for i in range(10)])
    src = FakeSource()
    go(st, monkeypatch, src, limit=1)
    assert src.calls == [("treasury", 2024), ("provider", 2024), ("splits", "ZQ000")]


# --------------------------------------------------------------------------- F14
def test_f14_pin_workflow_and_append_only_source():
    assert rf.__version__ == "1.0.1"
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("research_reference", "1.0.1",' in pins
    src = (ROOT / "scripts" / "research_reference.py").read_text(encoding="utf-8")
    assert src.count("asd.load(") == 1 and src.count('disposition="WRITE_APPEND"') == 1
    for word in ("WRITE_TRUNCATE", "DELETE ", "TRUNCATE TABLE", "DROP TABLE", 'decode("utf-8", "replace")'):
        assert word not in src
    for table, spec in rf.TABLES.items():
        assert spec[0] and spec[1] is None and "append-only" in spec[3], table
    wf = (ROOT / ".github" / "workflows" / "research_reference.yml").read_text(encoding="utf-8")
    yaml = pytest.importorskip("yaml")
    doc = yaml.safe_load(wf)
    on = doc.get("on", doc.get(True))
    assert [c["cron"] for c in on["schedule"]] == ["41 3,15 18-31 12 *", "41 2 1 1 *"]
    steps = doc["jobs"]["collect"]["steps"]
    assert steps[0]["id"] == "window"
    assert '"$(date -u +%Y)" != "2026" && "$(date -u +%F)" != "2027-01-01"' in steps[0]["run"]
    assert all(s["if"] == "steps.window.outputs.open == 'true'" for s in steps[1:])
    assert "scripts/research_reference.py" in wf and 'ARGS=(--part all --write)' in wf
    assert "contents: read" in wf and "contents: write" not in wf and "cancel-in-progress: false" in wf
    assert "TFB_RESEARCH_REFERENCE: ${{ vars.TFB_RESEARCH_REFERENCE || 'on' }}" in wf
    minutes = doc["jobs"]["collect"]["timeout-minutes"]
    assert rf.load_config()[0]["capture"]["max_minutes"] + 30 <= minutes <= 360


# --------------------------------------------------------------------------- F15 (ChatGPT, 17 Dec, recheck)
def _two_pages(year=2024):
    days = [(dt.date(year, 1, 1) + dt.timedelta(days=i)).isoformat() for i in range(250)]
    data = [{"date": d, "tenor": t, "coupon": 4.2} for d in days for t in ("4WK", "8WK", "13WK", "26WK")]
    last = [{"date": f"{year}-12-30", "tenor": "52WK", "coupon": 4.0}]
    return [json.dumps({"meta": {"total": 1001}, "data": data, "links": {"next": next_link(year, 1000)}}),
            json.dumps({"meta": {"total": 1001}, "data": last, "links": {"next": None}})]


def test_f15_a_year_of_two_pages_is_approved_and_read_whole(monkeypatch):
    """1,001 rows and an unrestricted day: one request was allowed, page two deferred, page one's evidence lost."""
    st = Store(bars=[])
    src = FakeSource(provider={2024: _two_pages()})
    go(st, monkeypatch, src, c=cfg(), part="bills", limit=1, budget=lambda p, s, t: (True, "ok"))
    f = [x for x in st.tables["research_reference_fetches"] if x["part"] == "bills_provider"]
    assert len(f) == 1 and f[0]["status"] == "ok" and f[0]["pages"] == 2 and f[0]["rows"] == 1001


def test_f15_a_year_cut_between_pages_keeps_what_arrived(monkeypatch):
    st = Store(bars=[])
    src = FakeSource(provider={2024: _two_pages()})
    go(st, monkeypatch, src, c=cfg(budget_steps=[1]), part="bills", limit=1,
       budget=lambda p, s, t: (len([x for x in src.calls if x[0] != "treasury"]) + p <= 1, "one request"))
    f = [x for x in st.tables["research_reference_fetches"] if x["part"] == "bills_provider"]
    raw = [r for r in st.tables["research_reference_raw"] if r["part"] == "bills_provider"]
    assert len(f) == 1 and f[0]["status"] == "failed" and f[0]["rows"] == 0 and f[0]["pages"] == 0
    assert [r["page"] for r in raw] == [0] and raw[0]["outcome"] == "accepted"           # page one's evidence kept
    assert not [b for b in st.tables["research_bill_rates"] if b["source"] == "provider"]


@pytest.mark.parametrize("pages,why", [
    (lambda p: [p[0], p[1].replace('"total": 1001', '"total": 1002')], "different totals"),
    (lambda p: [p[0], p[1].replace('"next": null', json.dumps({"next": next_link(2024, 1001)})[1:-1])],
     "next links do not match"),
    (lambda p: [p[0], p[1].replace('"next": null', '"next": "again"')], "not the bill-rates address"),
    (lambda p: [p[0].replace(json.dumps(next_link(2024, 1000)), 'null'), p[1]], "next links do not match"),
    (lambda p: [p[0].replace('"total": 1001', '"total": "many"'), p[1].replace('"total": 1001', '"total": "many"')],
     "not a whole number"),
    # ChatGPT, 17 Dec: a page of 1,000 rows advertising offset 1 was read as offset 1,000 and the year accepted
    (lambda p: [p[0].replace("page%5Boffset%5D=1000", "page%5Boffset%5D=1"), p[1]], "not where the rows given end"),
    # total=1.9 with one row passed
    (lambda p: [json.dumps({"meta": {"total": 1.9}, "data": json.loads(p[1])["data"], "links": {"next": None}})],
     "not a whole number"),
    (lambda p: [p[0].replace('"total": 1001', '"total": true'), p[1].replace('"total": 1001', '"total": true')],
     "not a whole number"),
    (lambda p: [p[0].replace('"meta": {"total": 1001}, ', ''), p[1]], "states no total"),
    (lambda p: [p[0], p[1].replace('"links": {"next": null}', '"links": []')], "links are malformed"),
    (lambda p: [p[0], p[1].replace('"links": {"next": null}', '"links": {}')], "links are malformed"),
    (lambda p: [p[0].replace("https://eodhd.com/", "https://elsewhere.example/"), p[1]], "not the bill-rates address"),
    (lambda p: [p[0].replace("filter%5Byear%5D=2024", "filter%5Byear%5D=2025"), p[1]], "asks for another year"),
    (lambda p: [p[0].replace("page%5Boffset%5D=1000", "page%5Boffset%5D=1e3"), p[1]], "no whole-number offset"),
    (lambda p: [p[0].replace("page%5Blimit%5D=1000", "page%5Blimit%5D=0"), p[1]], "limit is malformed"),
])
def test_f15_pages_that_disagree_keep_no_rate(pages, why):
    rows, problems = rf.parse_provider_bills(pages(_two_pages()), 2024)
    assert any(why in p for p in problems), problems


def test_f15_an_element_given_twice_keeps_no_rate():
    """Two daily-yield elements, 1.18 and 9.99, gave an accepted 9.99."""
    twice = entry("2024-01-02", more='<d:ROUND_B1_YIELD_4WK_2 m:type="Edm.Double">9.99</d:ROUND_B1_YIELD_4WK_2>')
    rows, problems = rf.parse_treasury_bills(feed(twice, entry("2024-01-03")), 2024)
    assert any("one element twice" in p for p in problems)
    dup_date = entry("2024-01-02", more='<d:INDEX_DATE m:type="Edm.DateTime">2024-01-09T00:00:00</d:INDEX_DATE>')
    assert any("twice" in p for p in rf.parse_treasury_bills(feed(dup_date), 2024)[1])


def test_f15_the_live_source_follows_next_until_it_is_empty():
    pages = _two_pages()
    calls = []

    def opener(req, timeout):
        calls.append(req.full_url)
        return Resp(pages[len(calls) - 1].encode())

    ticks = iter(range(100))
    src = rf.LiveSource(KEY, cfg(), opener=opener, sleep=lambda s: None,
                        now_fn=lambda: dt.datetime(2026, 12, 17, 13, 0, next(ticks), tzinfo=UTC))
    ans = rf._provider_year(src, 2024)
    assert ans["status"] == "ok" and len(ans["pages"]) == 2 and len(calls) == 2
    assert [a["url"] for a in ans["attempts"]][1].endswith("page%5Boffset%5D=1000&fmt=json")
    assert ans["attempts"][0]["received_at"] != ans["attempts"][1]["received_at"]
    assert all(KEY not in a["url"] for a in ans["attempts"])


def test_f15_the_final_sweep_is_splits_only_and_fails_if_anything_is_left(monkeypatch, capsys):
    monkeypatch.setenv("TFB_RESEARCH_REFERENCE", "on")
    assert rf.main(["--final", "--write"], source=FakeSource()) == 2                 # not --part splits
    assert rf.main(["--final", "--part", "splits"], source=FakeSource()) == 2       # not --write
    st = Store(bars=["ZQA.US", "ZQB.US"])
    arc = st.make(monkeypatch)
    monkeypatch.setattr(rf, "Archive", lambda *a, **k: arc)
    src = FakeSource(splits={"ZQB": "failed"})
    assert rf.main(["--part", "splits", "--write", "--final"], session=object(), source=src) == 1
    assert "1 names still have no finished splits fetch" in capsys.readouterr().err
    assert ("treasury", 2026) not in src.calls                                       # bills are not read
    assert rf.main(["--part", "splits", "--write", "--final"], session=object(), source=FakeSource()) == 0
    assert "every name whose bars count has a finished splits fetch" in capsys.readouterr().err


def test_f15_the_january_run_is_the_final_sweep():
    wf = (ROOT / ".github" / "workflows" / "research_reference.yml").read_text(encoding="utf-8")
    assert '"$(date -u +%F)" == "2027-01-01" ]]; then\n            ARGS=(--part splits --write --final)' in wf


# --------------------------------------------------------------------------- F16 (ChatGPT, 17 Dec, second recheck)
def test_f16_the_collector_asks_the_advertised_offset_and_refuses_a_wrong_one():
    """The offset is validated and asked of the trusted address; a page advertising offset 1 is unreadable."""
    calls = []

    def live(pages):
        def opener(req, timeout):
            calls.append(req.full_url)
            return Resp(pages[len(calls) - 1].encode())
        return rf.LiveSource(KEY, cfg(), opener=opener, sleep=lambda s: None)
    good = _two_pages()
    assert rf._provider_year(live(good), 2024)["status"] == "ok" and "page%5Boffset%5D=1000" in calls[1]
    calls.clear()
    wrong = [good[0].replace("page%5Boffset%5D=1000", "page%5Boffset%5D=1"), good[1]]
    ans = rf._provider_year(live(wrong), 2024)
    assert ans["status"] == "unreadable" and len(calls) == 1 and len(ans["attempts"]) == 1     # page one's bytes kept
    calls.clear()
    elsewhere = [good[0].replace("https://eodhd.com/", "https://elsewhere.example/"), good[1]]
    assert rf._provider_year(live(elsewhere), 2024)["status"] == "unreadable" and len(calls) == 1
    assert all("elsewhere" not in c for c in calls)                                 # a link is never followed
    calls.clear()
    short = json.loads(good[0])                                     # a page shorter than the limit: 800 rows
    rest = short["data"][800:] + json.loads(good[1])["data"]
    short["data"], short["links"]["next"] = short["data"][:800], next_link(2024, 800)
    second = {"meta": {"total": 1001}, "data": rest, "links": {"next": None}}
    ans = rf._provider_year(live([json.dumps(short), json.dumps(second)]), 2024)
    assert ans["status"] == "ok" and "page%5Boffset%5D=800" in calls[1]          # the advertised offset, not 1,000
    calls.clear()
    empty = [json.dumps({"meta": {"total": 5}, "data": [], "links": {"next": next_link(2024, 0)}})]
    assert rf._provider_year(live(empty), 2024)["status"] == "unreadable" and len(calls) == 1


def _three_pages(year=2024):
    days = [(dt.date(year, 1, 1) + dt.timedelta(days=i)).isoformat() for i in range(366) if
            (dt.date(year, 1, 1) + dt.timedelta(days=i)).year == year]
    data = [{"date": d, "tenor": t, "coupon": 4.2} for d in days for t in ("4WK", "8WK", "13WK", "17WK", "26WK", "52WK")]
    chunks = [data[0:1000], data[1000:2000], data[2000:]]
    out = []
    for i, ch in enumerate(chunks):
        nxt = next_link(year, 1000 * (i + 1)) if i < 2 else None
        out.append(json.dumps({"meta": {"total": len(data)}, "data": ch, "links": {"next": nxt}}))
    return out


def test_f16_a_year_of_three_pages_asks_the_day_again(monkeypatch, capsys):
    """Two requests a year planned: a third page asks the provider's live budget again and reads the year whole."""
    st = Store(bars=[])
    src = FakeSource(provider={2024: _three_pages()})
    asked = []

    def budget(planned, share, today):
        asked.append(planned)
        return (True, "room")
    go(st, monkeypatch, src, c=cfg(), part="bills", limit=1, budget=budget)
    f = [x for x in st.tables["research_reference_fetches"] if x["part"] == "bills_provider"]
    assert len(f) == 1 and f[0]["status"] == "ok" and f[0]["pages"] == 3 and f[0]["rows"] == 366 * 6
    assert asked == [2, 10]
    assert "3 requests made, 2 planned, 1 further budget checks" in capsys.readouterr().err


def test_f16_the_further_checks_are_bounded(monkeypatch):
    """A day that always says yes to one more request cannot keep a run going past refill_checks."""
    st = Store(bars=[f"ZQ{i:03d}.US" for i in range(40)])
    src = FakeSource()
    asked = []

    def budget(planned, share, today):
        asked.append(planned)
        return (planned == 1, "one at a time")
    go(st, monkeypatch, src, c=cfg(budget_steps=[1], refill_checks=3), part="splits", budget=budget)
    assert len(st.tables["research_reference_fetches"]) == 1 + 3                # the plan's one, then three more
    assert asked.count(10) == 3


def test_f16_treasury_entries_hold_one_properties_block_and_the_year_asked():
    """A valid 2024 entry beside an empty entry, or beside a 2025 entry of nulls, passed."""
    ok = entry("2024-01-02")
    empty = "<entry><id>y</id><content type=\"application/xml\"></content></entry>"
    rows, problems = rf.parse_treasury_bills(feed(ok, empty), 2024)
    assert any("exactly one properties block" in p for p in problems)
    nulls = entry("2025-01-02", four=("", ""), avg=("", ""), thirteen=("", ""))
    rows, problems = rf.parse_treasury_bills(feed(ok, nulls), 2024)
    assert any("outside the year asked" in p for p in problems)
    two = ok.replace("</content></entry>", "</content><content><m:properties></m:properties></content></entry>")
    assert any("exactly one properties block" in p for p in rf.parse_treasury_bills(feed(two), 2024)[1])
    stray = feed(ok)[:-len("</feed>")] + "<m:properties></m:properties></feed>"
    assert any("outside an entry" in p for p in rf.parse_treasury_bills(stray, 2024)[1])
    rows, problems = rf.parse_treasury_bills(feed(ok, entry("2024-01-03")), 2024)
    assert problems == [] and len(rows) == 4
    with pytest.raises(ValueError):
        rf.parse_treasury_bills(feed(), 2024)


@pytest.mark.parametrize("status,headers", [
    (206, {"Content-Length": "2"}), (200, {"Content-Length": "7"}),
    (200, {"Content-Length": "bad"}), (200, {"Content-Range": "bytes 0-1/20"}),
    (None, {}), (503, {}), (204, {}),
])
def test_partial_or_unconfirmed_split_list_cannot_establish_no_events(status, headers):
    def opener(req, timeout):
        resp = Resp(b"[]")
        resp.status, resp.headers = status, headers
        return resp

    src = rf.LiveSource(KEY, cfg(attempts=1), opener=opener)
    ans = rf._one_page(src.splits("ZQA", "1990-01-01"))
    assert ans["status"] in ("failed", "unreadable") and not ans["pages"]
    assert ans["http"] == status and ans["attempts"][0]["http"] == status
    assert ans["attempts"][0]["body"] == b"[]" and ans["attempts"][0]["outcome"] != "accepted"


def test_incomplete_read_keeps_bytes_and_retries_only_the_failed_attempt():
    import http.client

    class Cut(Resp):
        def read(self, n):
            raise http.client.IncompleteRead(b"[]", 4)

    complete = Resp(b"[]")
    complete.headers = {"Content-Length": "2"}
    responses = iter([Cut(), complete])
    src = rf.LiveSource(KEY, cfg(attempts=2), opener=lambda *args: next(responses), sleep=lambda _: None)
    src.gate = rf.Allowance(2)
    ans = rf._one_page(src.splits("ZQA", "1990-01-01"))
    assert ans["status"] == "ok" and ans["pages"] == [b"[]"] and src.gate.used == 2
    assert [(a["http"], a["body"], a["outcome"]) for a in ans["attempts"]] == [
        (200, b"[]", "rejected"), (200, b"[]", "accepted")]


def test_partial_split_page_never_replaces_the_real_split_or_spends_ungranted_units():
    full = b'[{"date":"2020-08-31","split":"4/1"}]'

    def opener(req, timeout):
        resp = Resp(b"[]" if src.gate.used == 1 else full)
        resp.status = 206 if src.gate.used == 1 else 200
        return resp

    src = rf.LiveSource(KEY, cfg(attempts=2), opener=opener, sleep=lambda _: None)
    src.gate = rf.Allowance(1)
    ans = rf._one_page(src.splits("ZQA", "1990-01-01"))
    assert src.gate.used == 1 and not ans["pages"] and ans.get("budget_used")
    src.gate = rf.Allowance(2)
    ans = rf._one_page(src.splits("ZQA", "1990-01-01"))
    assert src.gate.used == 2 and ans["pages"] == [full]
    assert [a["http"] for a in ans["attempts"]] == [206, 200]
