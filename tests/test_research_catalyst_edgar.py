"""scripts/research_catalyst_edgar.py 1.0.0 - the EDGAR official-event collector (catalyst path 1, design E1-E9).

E0  the frozen conventions pinned; the declared SEC contact required before anything is read
E1  indexes: the daily and the full index read whole (both date formats), Last Data Received, completeness
E2  the frozen forms, every filer, an accession listed under several CIKs once
E3  the complete submission is the inventory: kept, listed and over-cap documents, format-appropriate hashes
E4  the submission's own header confirms the listing; FILER, FILED-BY and SUBJECT-COMPANY kept apart
E5  every ITEMS value kept, the priority items flagged
E6  acceptance time Eastern to UTC; the timing fields kept apart; publicly_available_at NULL
E7  the run: append-only, failed attempts kept, reconciliation, final days, committed state, read-back
E8  the transport: completeness proven (identity length, or a whole gzip member)
Synthetic answers only; no network, no BigQuery. Invented filers and accessions.
"""
from __future__ import annotations

import base64
import datetime as dt
import gzip
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import research_catalyst_edgar as ce  # noqa: E402

UA = "Research Desk research@example.com"
NOW = dt.datetime(2026, 12, 18, 11, 17, 0, tzinfo=dt.timezone.utc)
DAY = dt.date(2026, 12, 17)
ACC1, ACC2, ACC3 = "0009990001-26-000001", "0009990002-26-000002", "0009990003-26-000003"


def daily_index(rows, last="Dec 17, 2026"):
    head = ("Description:           Daily Index of EDGAR Dissemination Feed\n"
            f"Last Data Received:    {last}\nComments:              webmaster@sec.gov\n \n"
            "CIK|Company Name|Form Type|Date Filed|File Name\n" + "-" * 80 + "\n")
    return (head + "".join(f"{c}|{n}|{f}|{d}|edgar/data/{c}/{a}.txt\n" for c, n, f, d, a in rows)).encode()


def full_index(rows, last="December 17, 2026"):
    head = ("Description:           Master Index of EDGAR Dissemination Feed\n"
            f"Last Data Received:    {last}\nComments:              webmaster@sec.gov\n\n\n"
            "CIK|Company Name|Form Type|Date Filed|Filename\n" + "-" * 80 + "\n")
    return gzip.compress((head + "".join(f"{c}|{n}|{f}|{d[:4]}-{d[4:6]}-{d[6:]}|edgar/data/{c}/{a}.txt\n"
                                         for c, n, f, d, a in rows)).encode(), mtime=0)


def submission(acc, form="8-K", cik="999001", filed="20261217", accepted="20261216173234", items=("2.02", "9.01"),
               docs=None, count=None, subject=None):
    docs = docs if docs is not None else [
        (form, "1", "main.htm", "FORM", "<html><body><p>Results announced.</p></body></html>"),
        ("EX-99.1", "2", "ex991.htm", "PRESS RELEASE", "<html><body>Quarter revenue rose.</body></html>"),
        ("EX-101.SCH", "3", "x.xsd", "XBRL SCHEMA", "<xsd/>"),
        ("GRAPHIC", "4", "logo.jpg", "LOGO", "begin 644 logo.jpg\nM\nend\n")]
    parties = (f"<FILER>\n<COMPANY-DATA>\n<CONFORMED-NAME>FILER ONE INC\n<CIK>{cik.zfill(10)}\n</COMPANY-DATA>\n"
               f"</FILER>\n")
    if subject:
        parties += (f"<SUBJECT-COMPANY>\n<COMPANY-DATA>\n<CONFORMED-NAME>SUBJECT TWO CORP\n<CIK>{subject.zfill(10)}\n"
                    f"</COMPANY-DATA>\n</SUBJECT-COMPANY>\n")
    header = (f"<SEC-HEADER>{acc}.hdr.sgml : {filed}\n<ACCEPTANCE-DATETIME>{accepted}\n<ACCESSION-NUMBER>{acc}\n"
              f"<TYPE>{form}\n<PUBLIC-DOCUMENT-COUNT>{count if count is not None else len(docs)}\n<PERIOD>20261216\n"
              + "".join(f"<ITEMS>{i}\n" for i in items) + f"<FILING-DATE>{filed}\n{parties}</SEC-HEADER>\n")
    body = "".join(f"<DOCUMENT>\n<TYPE>{t}\n<SEQUENCE>{q}\n<FILENAME>{fn}\n<DESCRIPTION>{d}\n<TEXT>\n{x}\n</TEXT>\n"
                   f"</DOCUMENT>\n" for t, q, fn, d, x in docs)
    return f"<SEC-DOCUMENT>{acc}.txt : {filed}\n{header}{body}</SEC-DOCUMENT>\n".encode("latin-1")


class Resp:
    def __init__(self, status, data, headers=None):
        self.status, self._data = status, data
        self.headers = headers if headers is not None else {"Content-Length": str(len(data))}

    def read(self, n=-1):
        return self._data

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class World:
    def __init__(self, daily=None, full=None, subs=None):
        self.daily = daily or {}
        self.full = full
        self.subs = subs or {}
        self.urls, self.agents, self.loads, self.sql = [], [], [], []
        self.fail = {}
        self.tamper = None
        self.state = []

    def opener(self, req, timeout):
        url = req.full_url
        self.urls.append(url)
        self.agents.append(req.get_header("User-agent"))
        if self.fail.get(url):
            self.fail[url] -= 1
            return Resp(503, b"busy")
        if "/daily-index/" in url:
            d = url.rsplit("master.", 1)[1][:8]
            body = self.daily.get(d)
        elif "/full-index/" in url:
            body = self.full
        else:
            body = self.subs.get(url.rsplit("/", 1)[1][:-4])
        if body is None:
            return Resp(404, b"<html><title>Not Found</title></html>")
        return Resp(200, body)

    def query(self, sql):
        self.sql.append(sql)
        if "x.edgar_run = '" not in sql:
            runs = {r["edgar_run"] for tb, rs in self.loads if tb == ce.TABLE_RUNS for r in rs}
            out = [{"kind": "day", "k": r["index_date"], "run": r["edgar_run"]}
                   for tb, rs in self.loads if tb == ce.TABLE_DAYS for r in rs if r["final"] and r["edgar_run"] in runs]
            out += [{"kind": "filing", "k": r["accession"], "run": r["edgar_run"]}
                    for tb, rs in self.loads if tb == ce.TABLE_FILINGS for r in rs
                    if r["status"] == "complete" and r["edgar_run"] in runs]
            return out + list(self.state)
        run = sql.split("x.edgar_run = '")[1].split("'")[0]
        table = sql.split("`p.d.")[1].split("`")[0]
        out = [{k: (str(v) if isinstance(v, int) and not isinstance(v, bool) else v) for k, v in r.items()}
               for t, rows in self.loads if t == table for r in rows if r["edgar_run"] == run]
        return self.tamper(table, out) if self.tamper else out

    def load(self, s, p, d, loc, table, day, rows, run_id, **k):
        self.loads.append((table, [dict(r) for r in rows]))
        return len(rows)


def rows(world, table):
    return [r for t, rs in world.loads if t == table for r in rs]


def install(monkeypatch, world, ensured=None):
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("TFB_BQ_DATASET", "d")
    monkeypatch.setenv("TFB_SEC_USER_AGENT", UA)
    monkeypatch.setenv("TFB_RESEARCH_EDGAR", "on")
    monkeypatch.setattr(ce.cs, "query_all", lambda session, project, location, sql, label=None: world.query(sql))
    monkeypatch.setattr(ce.asd, "ensure_table",
                        lambda s, p, d, t, spec=None: ensured.append(t) if ensured is not None else False)
    monkeypatch.setattr(ce.asd, "load", world.load)


def go(monkeypatch, tmp_path, world, *args):
    install(monkeypatch, world)
    out = tmp_path / "e.json"
    code = ce.main(["--out", str(out), "--days", "1", *args], session=object(), opener=world.opener,
                   sleep=lambda s: None, now_fn=lambda: NOW)
    return code, (json.loads(out.read_text()) if out.exists() else None)


def standard_world(**kw):
    d = DAY.strftime("%Y%m%d")
    idx = [("999001", "FILER ONE INC", "8-K", d, ACC1), ("999002", "OTHER CO", "10-Q", d, ACC2)]
    return World(daily={d: daily_index(idx)}, full=full_index(idx), subs={ACC1: submission(ACC1)}, **kw)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def unexpected(*a, **k):
        pytest.fail("unexpected live access")
    monkeypatch.setattr(ce.ams, "make_session", unexpected)
    monkeypatch.setattr(ce.ams, "_default_opener", unexpected)


# --------------------------------------------------------------------------- E0
def test_e0_pins_and_contact(monkeypatch, tmp_path):
    ce.check_conventions()
    bad = tmp_path / "c.json"
    bad.write_bytes(ce.CONVENTIONS_PATH.read_bytes() + b"\n")
    with pytest.raises(ce.Stop):
        ce.check_conventions(bad)
    for ua in ("", "no contact here", "Desk x@y.com\r\nX: 1"):
        monkeypatch.setenv("TFB_SEC_USER_AGENT", ua)
        with pytest.raises(ce.Stop):
            ce.user_agent()


def test_e0_without_a_contact_nothing_is_read(monkeypatch, tmp_path):
    w = standard_world()
    install(monkeypatch, w)
    monkeypatch.setenv("TFB_SEC_USER_AGENT", "")
    assert ce.main(["--out", str(tmp_path / "e.json")], session=object(), opener=w.opener, sleep=lambda s: None,
                   now_fn=lambda: NOW) == 1 and not w.urls


def test_e0_pins_and_ci():
    assert '("research_catalyst_edgar", "1.0.0", "research catalyst edgar")' in \
        (ROOT / "scripts" / "verify_deployment.py").read_text()
    assert "tests/test_research_catalyst_edgar.py" in (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    wf = (ROOT / ".github" / "workflows" / "research_catalyst_edgar.yml").read_text()
    assert "contents: read" in wf and "contents: write" not in wf and "group: tfb-sec" in wf


# --------------------------------------------------------------------------- E1
def test_e1_daily_and_full_index_formats():
    d = ce.parse_index(daily_index([("999001", "A", "8-K", "20261217", ACC1)]), DAY)
    assert d["complete"] and d["last_data"] == "2026-12-17" and d["rows"] == [("999001", "A", "8-K", "20261217", ACC1)]
    f = ce.parse_index(ce.gunzip(full_index([("999001", "A", "8-K", "20261217", ACC1)])), None)
    assert f["complete"] and f["last_data"] == "2026-12-17" and f["rows"][0][3] == "20261217"


@pytest.mark.parametrize("body, why", [
    (daily_index([("999001", "A", "8-K", "20261217", ACC1)], last="Dec 16, 2026"), "does not name its day"),
    (daily_index([("999001", "A", "8-K", "20261216", ACC1)]), "not an index row"),
    (daily_index([("999002", "A", "8-K", "20261217", ACC1)]).replace(b"edgar/data/999002", b"edgar/data/999001"),
     "not an index row"),
    (daily_index([]), "empty"),
    (b"<html>nothing</html>", "no column line"),
])
def test_e1_an_index_that_is_not_whole_is_not_complete(body, why):
    r = ce.parse_index(body, DAY)
    assert not r["complete"] and why in r["why"]


def test_e1_gunzip_needs_one_whole_member():
    z = gzip.compress(b"abc", mtime=0)
    assert ce.gunzip(z) == b"abc"
    assert ce.gunzip(z[:-3]) is None and ce.gunzip(z + b"junk") is None and ce.gunzip(b"plain") is None


# --------------------------------------------------------------------------- E2
def test_e2_frozen_forms_every_filer_once():
    sel = ce.selected([("1", "A", "SCHEDULE 13D", "20261217", ACC1), ("2", "B", "SCHEDULE 13D", "20261217", ACC1),
                       ("3", "C", "10-K", "20261217", ACC2), ("4", "D", "425", "20261217", ACC3)])
    assert set(sel) == {ACC1, ACC3} and sel[ACC1]["ciks"] == {"1", "2"}


# --------------------------------------------------------------------------- E3 - E6
def entry(acc=ACC1, form="8-K", ciks=("999001",)):
    return {"form": form, "ciks": set(ciks), "date": "20261217", "source": "daily"}


def ok(body):
    return {"ok": True, "http": 200, "body": body, "retrieved_at": "2026-12-18T11:17:01.000000Z"}


LOG = [{"attempt": 1, "http": 200, "ok": True, "retrieved_at": "2026-12-18T11:17:01.000000Z"}]


def test_e3_inventory_kept_and_listed_documents():
    row, docs = ce.filing_rows(ACC1, entry(), ok(submission(ACC1)), LOG, "2026-12-18T11:17:00.000000Z",
                               lambda: NOW)
    assert row["status"] == "complete" and row["documents"] == 4 and row["public_document_count"] == 4
    assert {d["filename"]: d["disposition"] for d in docs} == {"main.htm": "kept", "ex991.htm": "kept",
                                                                "x.xsd": "listed", "logo.jpg": "listed"}
    kept = [d for d in docs if d["disposition"] == "kept"]
    assert all(gzip.decompress(base64.b64decode(d["body_gz_b64"])) for d in kept)
    assert all(d["body_sha256"] == ce.rc.sha_text(d["body_gz_b64"]) for d in kept)
    assert all(d["body_gz_b64"] is None for d in docs if d["disposition"] != "kept")
    assert all(d["revision_id"] == row["revision_id"] for d in docs)


def test_e3_image_based_exhibits_are_kept_and_hashed_raw():
    docs_in = [("8-K", "1", "main.htm", "F", "<p>x</p>"), ("EX-99.1", "2", "deck.pdf", "DECK", "<PDF>\nbinary\n</PDF>")]
    row, docs = ce.filing_rows(ACC1, entry(), ok(submission(ACC1, docs=docs_in)), LOG, "t", lambda: NOW)
    pdf = [d for d in docs if d["filename"] == "deck.pdf"][0]
    assert pdf["disposition"] == "kept" and pdf["content_sha256"] == ce.rc.sha_text("raw|" + pdf["raw_sha256"])


def test_e3_over_cap_leaves_the_filing_incomplete(monkeypatch):
    monkeypatch.setattr(ce, "MAX_DOC", 20)
    row, docs = ce.filing_rows(ACC1, entry(), ok(submission(ACC1)), LOG, "t", lambda: NOW)
    assert row["status"] == "incomplete" and row["over_cap"] >= 1
    assert all(d["body_gz_b64"] is None for d in docs if d["disposition"] == "over_cap")


def test_e3_empty_visible_text_never_collapses_revisions():
    a = ce.content_sha("a.htm", b"<html><body></body></html>")
    b = ce.content_sha("b.htm", b"<html><body><img src='x.jpg'></body></html>")
    assert a[1] != b[1]
    assert ce.content_sha("c.htm", b"<p>Same  words</p>")[1] == ce.content_sha("d.htm", b"<div>Same words</div>")[1]


@pytest.mark.parametrize("kw, why", [
    ({"count": 9}, "PUBLIC-DOCUMENT-COUNT"),
    ({"form": "8-K/A"}, "another form"),
    ({"filed": "20261216"}, "another filing date"),
    ({"accepted": "2026121617"}, "acceptance time"),
    ({"cik": "999009"}, "every CIK"),
    ({"acc": ACC2}, "another accession"),
])
def test_e4_the_header_must_confirm_the_listing(kw, why):
    kw = dict(kw)
    row, docs = ce.filing_rows(ACC1, entry(), ok(submission(kw.pop("acc", ACC1), **kw)), LOG, "t", lambda: NOW)
    assert row["status"] == "failed" and why in row["reason"] and docs == []
    assert row["attempt_log"] and row["submission_sha256"]


def test_e4_a_truncated_submission_fails():
    body = submission(ACC1)
    row, _ = ce.filing_rows(ACC1, entry(), ok(body.replace(b"</SEC-DOCUMENT>\n", b"")), LOG, "t", lambda: NOW)
    assert row["status"] == "failed" and row["reason"] == "not a whole EDGAR submission"
    row, _ = ce.filing_rows(ACC1, entry(), {"ok": False, "http": 503, "body": b"", "retrieved_at": "t"}, LOG, "t",
                            lambda: NOW)
    assert row["status"] == "failed" and row["http"] == 503


def test_e4_parties_kept_apart():
    row, _ = ce.filing_rows(ACC1, entry(form="SCHEDULE 13D", ciks=("999001", "999002")),
                            ok(submission(ACC1, form="SCHEDULE 13D", subject="999002", items=())), LOG, "t",
                            lambda: NOW)
    assert row["status"] == "complete"
    assert {(p["role"], p["cik"]) for p in json.loads(row["parties"])} == {("FILER", "999001"),
                                                                           ("SUBJECT-COMPANY", "999002")}


def test_e5_items_kept_and_priority_flagged():
    row, _ = ce.filing_rows(ACC1, entry(), ok(submission(ACC1, items=("1.01", "3.02", "9.01"))), LOG, "t",
                            lambda: NOW)
    assert json.loads(row["items"]) == ["1.01", "3.02", "9.01"]
    assert json.loads(row["priority_items"]) == ["1.01", "9.01"]


def test_e6_timing_fields_apart():
    row, _ = ce.filing_rows(ACC1, entry(), ok(submission(ACC1)), LOG, "2026-12-18T11:17:00.000000Z", lambda: NOW)
    assert row["acceptance_raw"] == "20261216173234" and row["accepted_at"] == "2026-12-16T22:32:34.000000Z"
    assert row["published_at"] == "2026-12-17" and row["publicly_available_at"] is None
    assert row["first_seen_at"] == "2026-12-18T11:17:00.000000Z" and row["verified_at"]


# --------------------------------------------------------------------------- E7
def test_e7_whole_run(monkeypatch, tmp_path, capsys):
    w = standard_world()
    code, rep = go(monkeypatch, tmp_path, w, "--write")
    assert code == 0 and rep["recorded"]
    assert [t for t, _ in w.loads] == [ce.TABLE_DAYS, ce.TABLE_FILINGS, ce.TABLE_DOCS, ce.TABLE_RUNS]
    day = rows(w, ce.TABLE_DAYS)[0]
    assert day["index_complete"] and day["reconciled"] and day["collection_complete"] and day["final"]
    assert (day["missing_in_daily"], day["extra_in_daily"], day["selected"]) == (0, 0, 1)
    assert [f["accession"] for f in rows(w, ce.TABLE_FILINGS)] == [ACC1]
    assert all(a == UA for a in w.agents)
    run = rows(w, ce.TABLE_RUNS)[0]
    assert json.loads(run["digests"])[ce.TABLE_DOCS]["rows"] == 4
    assert run["decided_at"] >= max(f["retrieved_at"] for f in rows(w, ce.TABLE_FILINGS))
    out = capsys.readouterr().out
    assert "FILER ONE" not in out and ACC1 not in out and UA not in out


def test_e7_reconciliation_collects_what_the_daily_index_missed(monkeypatch, tmp_path):
    d = DAY.strftime("%Y%m%d")
    daily = [("999001", "FILER ONE INC", "8-K", d, ACC1)]
    full = daily + [("999003", "THIRD CO", "425", d, ACC3)]
    w = World(daily={d: daily_index(daily)}, full=full_index(full),
              subs={ACC1: submission(ACC1), ACC3: submission(ACC3, form="425", cik="999003", items=())})
    go(monkeypatch, tmp_path, w, "--write")
    day = rows(w, ce.TABLE_DAYS)[0]
    assert day["missing_in_daily"] == 1 and not day["final"]
    assert {f["accession"]: f["source"] for f in rows(w, ce.TABLE_FILINGS)} == {ACC1: "daily", ACC3: "full"}


def test_e7_a_full_index_not_yet_covering_the_day_leaves_it_open(monkeypatch, tmp_path):
    w = standard_world()
    w.full = full_index([("999001", "FILER ONE INC", "8-K", "20261216", ACC2)], last="December 16, 2026")
    go(monkeypatch, tmp_path, w, "--write")
    day = rows(w, ce.TABLE_DAYS)[0]
    assert day["index_complete"] and not day["reconciled"] and not day["final"]


def test_e7_failed_attempts_are_kept_and_the_day_stays_open(monkeypatch, tmp_path):
    w = standard_world()
    url = ce.SUB_URL.format(cik="999001", acc=ACC1.replace("-", ""), accession=ACC1)
    w.fail[url] = 5
    go(monkeypatch, tmp_path, w, "--write")
    f = rows(w, ce.TABLE_FILINGS)[0]
    assert f["status"] == "failed" and f["attempts"] == 2 and len(json.loads(f["attempt_log"])) == 2
    assert not rows(w, ce.TABLE_DAYS)[0]["final"] and rows(w, ce.TABLE_DOCS) == []


def test_e7_committed_state_skips_final_days_and_stored_filings(monkeypatch, tmp_path):
    w = standard_world()
    go(monkeypatch, tmp_path, w, "--write")
    assert rows(w, ce.TABLE_DAYS)[0]["final"]
    w.urls.clear()
    go(monkeypatch, tmp_path, w, "--write")
    assert not any("/daily-index/" in u for u in w.urls)                    # a verified final day is not read again
    assert "JOIN `p.d.research_catalyst_runs`" in [s for s in w.sql if "AS kind" in s][-1]


def test_e7_a_filing_stored_on_an_open_day_is_not_read_again(monkeypatch, tmp_path):
    d = DAY.strftime("%Y%m%d")
    idx = [("999001", "FILER ONE INC", "8-K", d, ACC1), ("999003", "THIRD CO", "425", d, ACC3)]
    w = World(daily={d: daily_index(idx)}, full=full_index(idx),
              subs={ACC1: submission(ACC1), ACC3: submission(ACC3, form="425", cik="999003", items=())})
    w.fail[ce.SUB_URL.format(cik="999003", acc=ACC3.replace("-", ""), accession=ACC3)] = 2
    go(monkeypatch, tmp_path, w, "--write")
    assert not rows(w, ce.TABLE_DAYS)[0]["final"]
    w.urls.clear()
    go(monkeypatch, tmp_path, w, "--write")
    assert [u for u in w.urls if "/data/" in u] == [ce.SUB_URL.format(cik="999003", acc=ACC3.replace("-", ""),
                                                                      accession=ACC3)]
    assert rows(w, ce.TABLE_DAYS)[-1]["final"]


@pytest.mark.parametrize("damage", ["manifest", "documents", "duplicate"])
def test_e7_an_unverified_run_proves_nothing(monkeypatch, tmp_path, damage):
    w = standard_world()
    go(monkeypatch, tmp_path, w, "--write")
    if damage == "manifest":
        rows(w, ce.TABLE_RUNS)[0]["days"] = "[]"
    elif damage == "documents":
        rows(w, ce.TABLE_DOCS)[0]["body_sha256"] = "0" * 64
    else:
        w.loads.append((ce.TABLE_RUNS, [dict(rows(w, ce.TABLE_RUNS)[0])]))
    w.urls.clear()
    go(monkeypatch, tmp_path, w, "--write")
    assert any("/daily-index/" in u for u in w.urls) and any("/data/" in u for u in w.urls)


@pytest.mark.parametrize("table", [ce.TABLE_RUNS, ce.TABLE_DOCS])
def test_e7_an_unreadable_state_stops_before_any_request(monkeypatch, tmp_path, table):
    w = standard_world()
    go(monkeypatch, tmp_path, w, "--write")
    real = w.query

    def outage(sql):
        if "x.edgar_run = '" in sql and f"`p.d.{table}`" in sql:
            raise RuntimeError("503")
        return real(sql)
    w.query = outage
    w.urls.clear()
    code, _ = go(monkeypatch, tmp_path, w, "--write")
    assert code == 1 and not w.urls and len(rows(w, ce.TABLE_RUNS)) == 1


def test_e7_tables_exist_before_the_state_is_read(monkeypatch, tmp_path):
    w = standard_world()
    events = []
    install(monkeypatch, w, ensured=events)
    real = w.query
    w.query = lambda sql: (events.append("read"), real(sql))[1]
    ce.main(["--out", str(tmp_path / "e.json"), "--days", "1", "--write"], session=object(), opener=w.opener,
            sleep=lambda s: None, now_fn=lambda: NOW)
    assert events.index("read") >= len(ce.ORDER) + 1


def test_e7_no_column_is_a_reserved_word_of_googlesql():
    reserved = {"all", "and", "any", "array", "as", "asc", "at", "between", "by", "case", "cast", "collate",
                "contains", "create", "cross", "cube", "current", "default", "define", "desc", "distinct", "else",
                "end", "enum", "escape", "except", "exclude", "exists", "extract", "false", "fetch", "following",
                "for", "from", "full", "group", "grouping", "groups", "hash", "having", "if", "ignore", "in", "inner",
                "intersect", "interval", "into", "is", "join", "lateral", "left", "like", "limit", "lookup", "merge",
                "natural", "new", "no", "not", "null", "nulls", "of", "on", "or", "order", "outer", "over",
                "partition", "preceding", "proto", "qualify", "range", "recursive", "respect", "right", "rollup",
                "rows", "select", "set", "some", "struct", "tablesample", "then", "to", "treat", "true", "unbounded",
                "union", "unnest", "using", "when", "where", "window", "with", "within"}
    assert not [f["name"] for s in ce.SCHEMAS.values() for f in s if f["name"].lower() in reserved]


@pytest.mark.parametrize("table", list(ce.ORDER) + [ce.TABLE_RUNS])
def test_e7_a_read_back_that_differs_leaves_no_run_row(monkeypatch, tmp_path, table):
    w = standard_world()
    w.tamper = lambda t, out: out[1:] if t == table and out else out
    code, _ = go(monkeypatch, tmp_path, w, "--write")
    assert code == 1
    if table != ce.TABLE_RUNS:
        assert ce.TABLE_RUNS not in [t for t, _ in w.loads]


@pytest.mark.parametrize("table", list(ce.ORDER))
def test_e7_a_changed_value_on_read_back_leaves_no_run_row(monkeypatch, tmp_path, table):
    w = standard_world()
    w.tamper = lambda t, out: [dict(out[0], decided_at="2026-01-01T00:00:00.000000Z")] + out[1:] \
        if t == table and out else out
    code, _ = go(monkeypatch, tmp_path, w, "--write")
    assert code == 1 and ce.TABLE_RUNS not in [t for t, _ in w.loads]


def test_e7_off_reads_nothing(monkeypatch, tmp_path):
    w = standard_world()
    install(monkeypatch, w)
    monkeypatch.setenv("TFB_RESEARCH_EDGAR", "off")
    assert ce.main(["--out", str(tmp_path / "e.json")], session=object(), opener=w.opener) == 0 and not w.urls


def test_e7_without_write_nothing_is_loaded(monkeypatch, tmp_path):
    w = standard_world()
    code, rep = go(monkeypatch, tmp_path, w)
    assert code == 0 and not rep["recorded"] and w.loads == [] and not w.sql


def test_e7_the_reads_select_only_what_they_name():
    with pytest.raises(ce.Stop):
        ce.sql_readback("p", "d", ce.TABLE_DOCS, "ce-x' OR TRUE --")
    with pytest.raises(ce.Stop):
        ce.sql_state("p", "d", "2026-12-01' OR 1=1 --", "2026-12-17")


# --------------------------------------------------------------------------- E8
def fetch_with(resp):
    return ce.fetch("https://www.sec.gov/x", UA, lambda req, timeout: resp, lambda: NOW)


def test_e8_completeness_is_proven():
    assert fetch_with(Resp(200, b"abc"))["body"] == b"abc"
    z = gzip.compress(b"hello", mtime=0)
    assert fetch_with(Resp(200, z, {"Content-Encoding": "gzip", "Content-Length": str(len(z))}))["body"] == b"hello"
    assert fetch_with(Resp(200, z, {"Content-Encoding": "gzip", "Transfer-Encoding": "chunked"}))["ok"]
    assert not fetch_with(Resp(200, b"abc", {"Transfer-Encoding": "chunked"}))["ok"]
    assert not fetch_with(Resp(200, b"abc", {"Content-Length": "4"}))["ok"]
    assert not fetch_with(Resp(200, z[:-2], {"Content-Encoding": "gzip"}))["ok"]
    assert not fetch_with(Resp(200, z + b"x", {"Content-Encoding": "gzip"}))["ok"]
    assert not fetch_with(Resp(200, z, {"Content-Encoding": "br"}))["ok"]
    assert not fetch_with(Resp(206, b"abc"))["ok"]
    assert not fetch_with(Resp(200, b"abc", {"Content-Length": "3", "Content-Range": "bytes 0-2/9"}))["ok"]
