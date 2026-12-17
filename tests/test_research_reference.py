"""research_reference 1.0.0 - the bill series and the split events beside the research history.

Every symbol here is invented (ZQ...). No real share appears, nothing is ranked and no factor is computed.

F1   the config: the Treasury first and primary, the provider a cross-check, from 2002; sane limits
F2   provider bills: one row a day and tenor; a total that does not match, or an answer that is not the object, is refused
F3   Treasury bills: the feed's XML read by element name; an unissued tenor is no row; a declared document type is refused
F4   splits: the ratio kept as given and read as new / old shares; a bad ratio is dropped; an empty list is no split
F5   the sources: the key never comes back; 404 is no data; a wrong answer is unreadable and kept; a large one is refused
F6   bills: every year from 2002 to this year that is not done, both sources; raw, then rows, then the fetch rows
F7   bills: a year is done once fetched more than ten days after it ended; this year is read every run
F8   splits: the names whose bars count and that have no splits fetch since; the budget, the minutes and the failure stop
F9   splits: chunks - raw, rows, then the fetch rows that make them count
F10  without --write a handful is read and nothing is created or loaded
F11  the log names no symbol; a stop says where and names no symbol or key
F12  main(): the switch, a missing key, --limit
F13  the pin, the workflow and the append-only source
"""
import datetime as dt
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


def provider_page(year, rows, total=None):
    data = [{"date": f"{year}-{m:02d}-02", "tenor": t, "discount": 4.1, "coupon": 4.2, "avg_discount": 4.0,
             "avg_coupon": 4.1, "maturity_date": f"{year}-{m:02d}-30", "cusip": "912797XX1"}
            for m in range(1, rows + 1) for t in ("4WK", "13WK")]
    return json.dumps({"meta": {"total": len(data) if total is None else total}, "data": data,
                       "links": {"next": None}})


def treasury_xml(year, days=2, extra=""):
    entries = []
    for d in range(1, days + 1):
        entries.append(f"""<entry><content type="application/xml"><m:properties>
<d:INDEX_DATE m:type="Edm.DateTime">{year}-01-{d + 1:02d}T00:00:00</d:INDEX_DATE>
<d:ROUND_B1_CLOSE_4WK_2 m:type="Edm.Double">4.10</d:ROUND_B1_CLOSE_4WK_2>
<d:ROUND_B1_YIELD_4WK_2 m:type="Edm.Double">4.19</d:ROUND_B1_YIELD_4WK_2>
<d:MATURITY_DATE_4WK m:type="Edm.DateTime">{year}-01-30T00:00:00</d:MATURITY_DATE_4WK>
<d:CUSIP_4WK>912797AA1</d:CUSIP_4WK>
<d:ROUND_B1_CLOSE_6WK_2 m:type="Edm.Double" m:null="true"></d:ROUND_B1_CLOSE_6WK_2>
<d:ROUND_B1_YIELD_6WK_2 m:type="Edm.Double" m:null="true"></d:ROUND_B1_YIELD_6WK_2>
<d:ROUND_B1_CLOSE_13WK_2 m:type="Edm.Double">4.05</d:ROUND_B1_CLOSE_13WK_2>
<d:ROUND_B1_YIELD_13WK_2 m:type="Edm.Double">4.15</d:ROUND_B1_YIELD_13WK_2>
{extra}</m:properties></content></entry>""")
    return ('<?xml version="1.0" encoding="utf-8"?><feed xmlns="http://www.w3.org/2005/Atom" '
            'xmlns:d="http://schemas.microsoft.com/ado/2007/08/dataservices" '
            'xmlns:m="http://schemas.microsoft.com/ado/2007/08/dataservices/metadata">' + "".join(entries) + "</feed>")


class FakeSource:
    def __init__(self, splits=None, provider=None, treasury=None):
        self.splits_map = splits or {}
        self.provider_map = provider or {}
        self.treasury_map = treasury or {}
        self.calls = []

    @staticmethod
    def _ans(v, url):
        if v in ("failed", "no_data", "unreadable"):
            return {"status": v, "text": "", "http": 404 if v == "no_data" else 500, "tries": 1, "url": url}
        return {"status": "ok", "text": v, "http": 200, "tries": 1, "url": url}

    def provider_bills(self, year, offset, limit):
        self.calls.append(("provider", year))
        return self._ans(self.provider_map.get(year, provider_page(year, 2)), f"https://p/bills?y={year}")

    def treasury_bills(self, year):
        self.calls.append(("treasury", year))
        return self._ans(self.treasury_map.get(year, treasury_xml(year)), f"https://t/bills?y={year}")

    def splits(self, code, start):
        self.calls.append(("splits", code))
        return self._ans(self.splits_map.get(code, "[]"), f"https://p/splits/{code}.US")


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
                return table == "research_fetches" or bool(st.created) and table in st.created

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
                        if f["part"] == "splits" and f["status"] in ("ok", "no_data")}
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
    rows, bad = rf.parse_provider_bills([provider_page(2024, 3)])
    assert len(rows) == 6 and bad == 0
    assert rows[0] == {"date": "2024-01-02", "tenor": "13WK", "discount": 4.1, "coupon": 4.2, "avg_discount": 4.0,
                       "avg_coupon": 4.1, "maturity_date": "2024-01-30", "cusip": "912797XX1"}
    with pytest.raises(ValueError, match="states 9 rows and gives 6"):
        rf.parse_provider_bills([provider_page(2024, 3, total=9)])
    for bad_text in ("[]", '{"data": {}}', '"x"'):
        with pytest.raises(ValueError):
            rf.parse_provider_bills([bad_text])
    body = json.loads(provider_page(2024, 1))
    body["data"] += [{"date": "x", "tenor": "4WK", "coupon": 1}, {"date": "2024-02-02", "tenor": "4 weeks", "coupon": 1},
                     {"date": "2024-02-02", "tenor": "4WK"}, dict(body["data"][0])]
    body["meta"]["total"] = len(body["data"])
    rows, bad = rf.parse_provider_bills([json.dumps(body)])
    assert len(rows) == 2 and bad == 4                         # three unusable rows and one repeat


# --------------------------------------------------------------------------- F3
def test_f3_treasury_bills():
    rows, bad = rf.parse_treasury_bills(treasury_xml(2024, days=3))
    assert bad == 0 and len(rows) == 6                          # 4WK and 13WK; the 6-week bill was not issued
    first = rows[0]
    assert first == {"date": "2024-01-02", "tenor": "13WK", "discount": 4.05, "coupon": 4.15, "avg_discount": None,
                     "avg_coupon": None, "maturity_date": None, "cusip": None}
    four = [r for r in rows if r["tenor"] == "4WK"][0]
    assert four["coupon"] == 4.19 and four["discount"] == 4.1 and four["maturity_date"] == "2024-01-30"
    assert four["cusip"] == "912797AA1"
    other = treasury_xml(2024, days=1).replace("INDEX_DATE", "NEW_DATE")
    assert rf.parse_treasury_bills(other)[0][0]["date"] == "2024-01-02"
    with pytest.raises(ValueError, match="document type"):
        rf.parse_treasury_bills('<!DOCTYPE x [<!ENTITY a "b">]><feed/>')
    with pytest.raises(ValueError, match="no day"):
        rf.parse_treasury_bills("<feed></feed>")
    nodate = treasury_xml(2024, days=1).replace("INDEX_DATE", "SOMETHING")
    assert rf.parse_treasury_bills(nodate) == ([], 1)


# --------------------------------------------------------------------------- F4
def test_f4_splits():
    rows, bad = rf.parse_splits('[{"date": "2020-08-31", "split": "4.000000/1.000000"},'
                                ' {"date": "2026-07-13", "split": "1.000000/10.000000"},'
                                ' {"date": "2021-01-01", "split": "0/1"}, {"date": "", "split": "2/1"},'
                                ' {"date": "2022-01-03", "split": "two for one"}]')
    assert bad == 3
    assert rows == [{"date": "2020-08-31", "split": "4.000000/1.000000", "new_shares": 4.0, "old_shares": 1.0},
                    {"date": "2026-07-13", "split": "1.000000/10.000000", "new_shares": 1.0, "old_shares": 10.0}]
    assert rf.parse_splits("[]") == ([], 0)
    with pytest.raises(ValueError):
        rf.parse_splits('{"date": "2020-08-31"}')


# --------------------------------------------------------------------------- F5
class Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_f5_the_key_never_comes_back_and_answers_are_classified():
    seen = []

    def opener(req, timeout):
        seen.append(req.full_url)
        if "/splits/ZQN" in req.full_url:
            raise urllib.error.HTTPError(req.full_url, 404, "nf", {}, None)
        if "/splits/ZQW" in req.full_url:
            return Resp(b"<html>not json</html>")
        if "/splits/ZQL" in req.full_url:
            return Resp(b"[" + b" " * 100 + b"]")
        if "home.treasury.gov" in req.full_url:
            return Resp(treasury_xml(2024).encode())
        return Resp(b'[{"date": "2020-08-31", "split": "4/1"}]')

    c = cfg(max_answer_bytes=50, attempts=2)
    src = rf.LiveSource(KEY, c, opener=opener, sleep=lambda s: None)
    ok = src.splits("ZQA", "1990-01-01")
    assert ok["status"] == "ok" and KEY not in json.dumps(ok) and "api_token" not in ok["url"]
    assert ok["url"] == "https://eodhd.com/api/splits/ZQA.US?from=1990-01-01&fmt=json"
    assert KEY in seen[-1]                                      # the key is sent, never returned
    assert src.splits("ZQN", "1990-01-01")["status"] == "no_data"
    wrong = src.splits("ZQW", "1990-01-01")
    assert wrong["status"] == "unreadable" and wrong["text"] == "<html>not json</html>" and wrong["tries"] == 2
    assert src.splits("ZQL", "1990-01-01")["status"] == "unreadable"
    big = rf.LiveSource(KEY, cfg(), opener=opener, sleep=lambda s: None)
    t = big.treasury_bills(2024)
    assert t["status"] == "ok" and t["url"].startswith(rf.TREASURY_URL) and "field_tdr_date_value=2024" in t["url"]
    p = big.provider_bills(2024, 0, 1000)
    assert "filter%5Byear%5D=2024" in p["url"] and KEY not in p["url"]


# --------------------------------------------------------------------------- F6
def test_f6_bills_every_year_both_sources_raw_then_rows_then_fetches(monkeypatch):
    st = Store()
    src = FakeSource()
    assert go(st, monkeypatch, src, part="bills") == 0
    assert [c for c in src.calls] == [("treasury", 2024), ("treasury", 2025), ("treasury", 2026),
                                      ("provider", 2024), ("provider", 2025), ("provider", 2026)]
    assert st.order[:3] == [("research_reference_raw", 3), ("research_bill_rates", 12),
                            ("research_reference_fetches", 3)]
    f = st.tables["research_reference_fetches"]
    assert [x["part"] for x in f] == ["bills_treasury"] * 3 + ["bills_provider"] * 3
    assert all(x["status"] == "ok" and KEY not in x["source_url"] for x in f)
    assert [x["source_url"] for x in f] == [f"https://t/bills?y={y}" for y in (2024, 2025, 2026)] + \
        [f"https://p/bills?y={y}" for y in (2024, 2025, 2026)]
    raw = st.tables["research_reference_raw"]
    assert len(raw) == 6 and [r["fetch_id"] for r in raw] == [x["fetch_id"] for x in f]
    assert [r["source_url"] for r in raw] == [x["source_url"] for x in f]
    import hashlib
    assert all(r["body_sha256"] == hashlib.sha256(r["body"].encode()).hexdigest() for r in raw)
    assert all(x["answer_sha256"] == r["body_sha256"] for x, r in zip(f, raw))
    bills = st.tables["research_bill_rates"]
    assert {b["source"] for b in bills} == {"treasury", "provider"} and len(bills) == 24
    assert all(b["fetch_id"] in {x["fetch_id"] for x in f} for b in bills)
    assert [k["name"] for k in rf.SCHEMA_BILLS] == list(bills[0]) or set(bills[0]) == {k["name"] for k in rf.SCHEMA_BILLS}


def test_f6_a_year_that_cannot_be_read_is_recorded_and_its_body_kept(monkeypatch):
    st = Store()
    src = FakeSource(treasury={2025: "<feed><broken"}, provider={2024: "failed"})
    assert go(st, monkeypatch, src, part="bills") == 0
    f = {(x["part"], x["key"]): x for x in st.tables["research_reference_fetches"]}
    assert f[("bills_treasury", "2025")]["status"] == "unreadable" and f[("bills_treasury", "2025")]["rows"] == 0
    assert f[("bills_provider", "2024")]["status"] == "failed"
    raw = {(r["part"], r["key"]): r for r in st.tables["research_reference_raw"]}
    assert raw[("bills_treasury", "2025")]["body"] == "<feed><broken"
    assert ("bills_provider", "2024") not in raw                  # nothing arrived, nothing to keep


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
    assert "s.sp_at IS NULL OR s.sp_at < b.bars_at" in seen[-1] and "status IN ('ok', 'no_data')" in seen[-1]
    assert "track = 'stock' AND status = 'ok'" in seen[-1]
    assert A(object(), "p", "d", "US", present=False).split_todo() == ["ZQA.US"]
    assert "research_reference_fetches" not in seen[-1]

    class B(A):
        def q(self, sql):
            return [{"symbol": "ZQ'A.US"}]
    with pytest.raises(RuntimeError, match="cannot read"):
        B(object(), "p", "d", "US").split_todo()


def test_f8_splits_are_read_once_and_kept_as_given(monkeypatch):
    st = Store()
    src = FakeSource(splits={"ZQA": '[{"date": "2020-08-31", "split": "4.000000/1.000000"}]', "ZQB": "no_data",
                             "ZQC": "[]"})
    assert go(st, monkeypatch, src, part="splits") == 0
    ev = st.tables["research_split_events"]
    assert ev == [{"date": "2020-08-31", "split": "4.000000/1.000000", "new_shares": 4.0, "old_shares": 1.0,
                   "symbol": "ZQA.US", "fetch_id": ev[0]["fetch_id"]}]
    f = {x["key"]: x for x in st.tables["research_reference_fetches"]}
    assert f["ZQA.US"]["status"] == "ok" and f["ZQB.US"]["status"] == "no_data" and f["ZQC.US"]["status"] == "ok"
    assert f["ZQC.US"]["rows"] == 0
    src2 = FakeSource()
    go(st, monkeypatch, src2, part="splits")
    assert src2.calls == []                                     # all three are done


def test_f8_the_budget_the_minutes_and_the_failure_stop(monkeypatch):
    st = Store(bars=[f"ZQ{i:03d}.US" for i in range(30)])
    asked = []

    def budget(planned, share, today):
        asked.append(planned)
        return (planned <= 10, f"{planned}")
    c = cfg(budget_steps=[20, 10, 5])
    src = FakeSource()
    go(st, monkeypatch, src, c=c, part="splits", budget=budget)
    assert asked == [30, 20, 10] and len(src.calls) == 10
    go(st, monkeypatch, FakeSource(), c=c, part="splits", budget=lambda p, s, t: (False, "no"))
    assert len(st.tables["research_reference_fetches"]) == 10
    ticks = iter(range(0, 10_000, 60))
    src3 = FakeSource()
    go(st, monkeypatch, src3, c=cfg(max_minutes=2), part="splits", clock=lambda: float(next(ticks)))
    assert 1 <= len(src3.calls) <= 3
    st4 = Store(bars=[f"ZQ{i:03d}.US" for i in range(60)])
    bad = FakeSource(splits={f"ZQ{i:03d}": "failed" for i in range(60)})
    with pytest.raises(RuntimeError, match="requests keep failing"):
        go(st4, monkeypatch, bad, c=cfg(stop_after_failed=5, stop_failed_share=0.5), part="splits")
    assert len(st4.tables["research_reference_fetches"]) == 5   # what was read is kept


# --------------------------------------------------------------------------- F9
def test_f9_chunks_raw_rows_then_fetch_rows(monkeypatch):
    st = Store(bars=[f"ZQ{i:03d}.US" for i in range(5)])
    src = FakeSource(splits={f"ZQ{i:03d}": '[{"date": "2020-08-31", "split": "2/1"}]' for i in range(5)})
    go(st, monkeypatch, src, c=cfg(chunk_rows=2), part="splits")
    assert st.order == [("research_reference_raw", 2), ("research_split_events", 2), ("research_reference_fetches", 2),
                        ("research_reference_raw", 2), ("research_split_events", 2), ("research_reference_fetches", 2),
                        ("research_reference_raw", 1), ("research_split_events", 1), ("research_reference_fetches", 1)]


# --------------------------------------------------------------------------- F10
def test_f10_without_write_a_handful_is_read_and_nothing_loaded(monkeypatch, capsys):
    st = Store(bars=[f"ZQ{i:03d}.US" for i in range(40)])
    src = FakeSource()
    assert go(st, monkeypatch, src, write=False) == 0
    assert st.created == [] and st.order == []
    assert [c for c in src.calls if c[0] == "splits"].__len__() == 25
    assert [c for c in src.calls if c[0] != "splits"] == [("treasury", 2025), ("treasury", 2026),
                                                         ("provider", 2025), ("provider", 2026)]
    assert "nothing was loaded" in capsys.readouterr().err


# --------------------------------------------------------------------------- F11
def test_f11_the_log_names_no_symbol(monkeypatch, capsys):
    st = Store(bars=["ZQA.US", "ZQB_old.US"])
    go(st, monkeypatch, FakeSource(splits={"ZQB_old": "failed"}))
    err = capsys.readouterr().err
    assert "ZQA" not in err and "ZQB" not in err and err.count(f"[research_reference v{rf.__version__}]") >= 6


def test_f11_a_stop_says_where_and_names_no_symbol_or_key(monkeypatch, capsys):
    monkeypatch.setenv("TFB_RESEARCH_REFERENCE", "on")
    monkeypatch.setenv("EODHD_API_KEY", KEY)

    def boom(*a, **k):
        raise RuntimeError(f"could not load ZQA.US with {KEY} at https://x/splits/ZQB_old.US")
    monkeypatch.setattr(rf, "run", boom)
    assert rf.main([], session=object(), source=FakeSource()) == 1
    err = capsys.readouterr().err
    assert KEY not in err and "ZQA" not in err and "ZQB" not in err and "<symbol>" in err and "at " in err


# --------------------------------------------------------------------------- F12
def test_f12_main(monkeypatch, capsys):
    monkeypatch.setenv("TFB_RESEARCH_REFERENCE", "off")
    assert rf.main(["--write"]) == 0 and "off: nothing was read" in capsys.readouterr().err
    monkeypatch.setenv("TFB_RESEARCH_REFERENCE", "on")
    monkeypatch.delenv("EODHD_API_KEY", raising=False)
    assert rf.main([]) == 2 and "EODHD_API_KEY is missing" in capsys.readouterr().err
    assert rf.main(["--limit", "-1"], source=FakeSource()) == 2


def test_f12_limit_caps_each_part(monkeypatch):
    st = Store(bars=[f"ZQ{i:03d}.US" for i in range(10)])
    src = FakeSource()
    go(st, monkeypatch, src, limit=1)
    assert src.calls == [("treasury", 2024), ("provider", 2024), ("splits", "ZQ000")]


# --------------------------------------------------------------------------- F13
def test_f13_pin_workflow_and_append_only_source():
    assert rf.__version__ == "1.0.0"
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("research_reference", "1.0.0",' in pins
    src = (ROOT / "scripts" / "research_reference.py").read_text(encoding="utf-8")
    assert src.count("asd.load(") == 1 and src.count('disposition="WRITE_APPEND"') == 1
    for word in ("WRITE_TRUNCATE", "DELETE ", "TRUNCATE TABLE", "DROP TABLE"):
        assert word not in src
    for table, spec in rf.TABLES.items():
        assert spec[0] and spec[1] is None and "append-only" in spec[3], table
    wf = (ROOT / ".github" / "workflows" / "research_reference.yml").read_text(encoding="utf-8")
    yaml = pytest.importorskip("yaml")
    doc = yaml.safe_load(wf)
    on = doc.get("on", doc.get(True))
    assert [c["cron"] for c in on["schedule"]] == ["41 3,15 18-31 12 *"]
    steps = doc["jobs"]["collect"]["steps"]
    assert steps[0]["id"] == "window" and '"$(date -u +%Y)" != "2026"' in steps[0]["run"]
    assert all(s["if"] == "steps.window.outputs.open == 'true'" for s in steps[1:])
    assert "scripts/research_reference.py" in wf and 'ARGS=(--part all --write)' in wf
    assert "contents: read" in wf and "contents: write" not in wf and "cancel-in-progress: false" in wf
    assert "TFB_RESEARCH_REFERENCE: ${{ vars.TFB_RESEARCH_REFERENCE || 'on' }}" in wf
    minutes = doc["jobs"]["collect"]["timeout-minutes"]
    assert rf.load_config()[0]["capture"]["max_minutes"] + 30 <= minutes <= 360
