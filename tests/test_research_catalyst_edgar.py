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
import re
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
    """A response; `chunked` says the HTTP layer itself decoded chunks (as http.client's attribute does)."""
    def __init__(self, status, data, headers=None, chunked=False):
        self.status, self._data, self.chunked = status, data, chunked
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
        """The SQL this collector sends, answered from what was loaded: the committed state (final or closed days,
        every filing row), the newest scheduled runs, and read-backs - documents with the payload hash BigQuery
        would compute (LOWER(TO_HEX(SHA256(body_gz_b64))))."""
        self.sql.append(sql)
        runs_rows = [r for tb, rs in self.loads if tb == ce.TABLE_RUNS for r in rs]
        runs = {r["edgar_run"] for r in runs_rows}
        if "AS kind" in sql:
            out = [{"kind": "day", "k": r["index_date"], "run": r["edgar_run"], "origins": r["filing_origins"],
                    "final": r["final"], "closed": r["closed"], "cal": r["calendar_version"]}
                   for tb, rs in self.loads if tb == ce.TABLE_DAYS for r in rs
                   if (r["final"] or r["closed"]) and r["edgar_run"] in runs]
            out += [{"kind": "filing", "k": r["accession"], "run": r["edgar_run"], "status": r["status"],
                     "pairs": r["index_pairs"], "index_date": r["index_date"], "revision": r["revision_id"],
                     "docs_run": r["documents_run"], "seen": r["first_seen_at"]}
                    for tb, rs in self.loads if tb == ce.TABLE_FILINGS for r in rs if r["edgar_run"] in runs]
            return out + list(self.state)
        if "GROUP BY x.accession" in sql:              # earliest sighting per accession and run, any date
            wanted = set(re.findall(r"'([0-9]{10}-[0-9]{2}-[0-9]{6})'", sql))
            best = {}
            for tb, rs in self.loads:
                for r in rs:
                    if tb == ce.TABLE_FILINGS and r["edgar_run"] in runs and r["accession"] in wanted:
                        key = (r["accession"], r["edgar_run"])
                        best[key] = min(best.get(key, r["first_seen_at"]), r["first_seen_at"])
            return [{"k": a, "run": run, "seen": v} for (a, run), v in best.items()]
        if "run_trigger = 'schedule'" in sql:          # newest first, one page (LIMIT ... OFFSET ...)
            newest = sorted((r for r in runs_rows if r["run_trigger"] == "schedule"),
                            key=lambda r: (r["decided_at"], r["edgar_run"]), reverse=True)
            limit = int(sql.split("LIMIT ")[1].split()[0])
            offset = int(sql.split("OFFSET ")[1].split()[0]) if "OFFSET " in sql else 0
            return [{"run": r["edgar_run"]} for r in newest[offset:offset + limit]]
        run = sql.split("x.edgar_run = '")[1].split("'")[0]
        table = sql.split("`p.d.")[1].split("`")[0]
        out = [{k: (str(v) if isinstance(v, int) and not isinstance(v, bool) else v) for k, v in r.items()}
               for t, rows in self.loads if t == table for r in rows if r["edgar_run"] == run]
        if ce.BODY_NOW in sql:
            for r in out:
                r[ce.BODY_NOW] = ce.rc.sha_text(r["body_gz_b64"]) if r.get("body_gz_b64") is not None else None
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
    assert json.loads(row["items"]) == [{"item": "1.01", "text": None}, {"item": "3.02", "text": None},
                                        {"item": "9.01", "text": None}]
    assert json.loads(row["priority_items"]) == ["1.01", "9.01"] and row["header_layout"] == "tagged"


@pytest.mark.parametrize("text, number", [
    ("Results of Operations and Financial Condition", "2.02"),
    ("Entry into a Material Definitive Agreement", "1.01"),
    ("Departure of Directors or Certain Officers; Election of Directors; Appointment of Certain Officers: "
     "Compensatory Arrangements of Certain Officers", "5.02"),
    ("Temporary Suspension of Trading Under Registrant\u2019s Employee Benefit Plans", "5.04"),
    ("Regulation FD Disclosure", "7.01"), ("Other Events", "8.01"), ("Financial Statements and Exhibits", "9.01"),
    ("Something EDGAR has never published", None),
])
def test_e5_item_information_maps_to_official_numbers(text, number):
    assert ce.item_number(text) == number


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


@pytest.mark.parametrize("damage", ["manifest", "documents", "duplicate", "filing"])
def test_e7_an_unverified_run_proves_nothing(monkeypatch, tmp_path, damage):
    w = standard_world()
    go(monkeypatch, tmp_path, w, "--write")
    if damage == "manifest":
        rows(w, ce.TABLE_RUNS)[0]["days"] = "[]"
    elif damage == "filing":
        rows(w, ce.TABLE_FILINGS)[0]["period"] = "19990101"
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
        ce.sql_state("p", "d", ["2026-12-01' OR 1=1 --", "2026-12-17"])
    with pytest.raises(ce.Stop):
        ce.sql_state("p", "d", [])
    with pytest.raises(ce.Stop):
        ce.sql_sightings("p", "d", ["0009990001-26-000001' OR TRUE --"])
    with pytest.raises(ce.Stop):
        ce.sql_sightings("p", "d", [])


# --------------------------------------------------------------------------- E8
def fetch_with(resp):
    return ce.fetch("https://www.sec.gov/x", UA, lambda req, timeout: resp, lambda: NOW)


def test_e8_completeness_is_proven():
    assert fetch_with(Resp(200, b"abc"))["body"] == b"abc"
    z = gzip.compress(b"hello", mtime=0)
    assert fetch_with(Resp(200, z, {"Content-Encoding": "gzip", "Content-Length": str(len(z))}))["body"] == b"hello"
    assert fetch_with(Resp(200, z, {"Content-Encoding": "gzip", "Transfer-Encoding": "chunked"}, chunked=True))["ok"]
    assert not fetch_with(Resp(200, z, {"Content-Encoding": "gzip", "Transfer-Encoding": "chunked"}))["ok"]
    assert not fetch_with(Resp(200, b"abc", {"Transfer-Encoding": "chunked"}))["ok"]
    assert not fetch_with(Resp(200, b"abc", {"Content-Length": "4"}))["ok"]
    assert not fetch_with(Resp(200, z[:-2], {"Content-Encoding": "gzip"}))["ok"]
    assert not fetch_with(Resp(200, z + b"x", {"Content-Encoding": "gzip"}))["ok"]
    assert not fetch_with(Resp(200, z, {"Content-Encoding": "br"}))["ok"]
    assert not fetch_with(Resp(206, b"abc"))["ok"]
    assert not fetch_with(Resp(200, b"abc", {"Content-Length": "3", "Content-Range": "bytes 0-2/9"}))["ok"]


# --------------------------------------------------------------------------- R1: genuine EDGAR headers (both layouts)
FIX = ROOT / "tests" / "fixtures" / "edgar"
GENUINE = {   # SEC Archives, 17 Dec 2026; headers only (company data) - see tests/fixtures/edgar/README.md
    "0000939057-26-000326": ("8-K", "20261217", "20261216173234", {("FILER", "1010470", "8-K")}, ["5.04", "9.01"]),
    "0001273348-26-000016": ("SCHEDULE 13D/A", "20261217", "20261217180212",
                             {("SUBJECT-COMPANY", "733590", "SCHEDULE 13D/A"),
                              ("FILED-BY", "1102238", "SCHEDULE 13D/A")}, []),
}


@pytest.mark.parametrize("acc", sorted(GENUINE))
def test_r1_genuine_headers_read_the_same_in_both_layouts(acc):
    form, filed, accepted, parties, items = GENUINE[acc]
    txt = (FIX / f"{acc}.header.txt").read_text(encoding="latin-1")
    sgml = (FIX / f"{acc}.hdr.sgml").read_text(encoding="latin-1")
    a = ce.parse_header(txt[txt.index("<SEC-HEADER>"):])
    b = ce.parse_header(sgml)
    assert (a["layout"], b["layout"]) == ("colon", "tagged")
    for h in (a, b):
        f = h["fields"]
        assert (f["ACCESSION-NUMBER"], f["TYPE"], f["FILING-DATE"], f["ACCEPTANCE-DATETIME"]) == \
            ([acc], [form], [filed], [accepted])
        assert {(p["role"], p["cik"], p["form"]) for p in h["parties"]} == parties
        assert [ce.item_number(v) for v in f.get("ITEMS", [])] == items


def genuine_submission(acc, docs):
    """A genuine header followed by synthetic document blocks, PUBLIC DOCUMENT COUNT set to their number."""
    txt = (FIX / f"{acc}.header.txt").read_text(encoding="latin-1")
    txt = ce.re.sub(r"PUBLIC DOCUMENT COUNT:\t\t[0-9]+", f"PUBLIC DOCUMENT COUNT:\t\t{len(docs)}", txt)
    body = "".join(f"<DOCUMENT>\n<TYPE>{t}\n<SEQUENCE>{q}\n<FILENAME>{fn}\n<TEXT>\n{x}\n</TEXT>\n</DOCUMENT>\n"
                   for t, q, fn, x in docs)
    return (txt + body + "</SEC-DOCUMENT>\n").encode("latin-1")


def test_r1_genuine_8k_header_collects_end_to_end():
    acc = "0000939057-26-000326"
    body = genuine_submission(acc, [("8-K", "1", "form8k.htm", "<html><body>Blackout notice.</body></html>"),
                                    ("EX-99.1", "2", "ex991.htm", "<p>Notice to directors.</p>")])
    e = {"pairs": {("1010470", "8-K")}, "date": "20261217", "source": "daily"}
    row, docs = ce.filing_rows(acc, e, ok(body), LOG, "2026-12-18T11:17:00.000000Z", lambda: NOW)
    assert row["status"] == "complete", row["reason"]
    assert row["header_layout"] == "colon" and json.loads(row["priority_items"]) == ["9.01"]
    assert [i["item"] for i in json.loads(row["items"])] == ["5.04", "9.01"]
    assert row["accepted_at"] == "2026-12-16T22:32:34.000000Z" and row["published_at"] == "2026-12-17"
    assert [d["disposition"] for d in docs] == ["kept", "kept"]


def test_r1_genuine_13d_header_binds_both_parties():
    acc = "0001273348-26-000016"
    body = genuine_submission(acc, [("SCHEDULE 13D/A", "1", "primary_doc.xml",
                                     "<XML>\n<?xml version=\"1.0\"?><cover><amendmentNo>59</amendmentNo></cover>\n</XML>")])
    e = {"pairs": {("733590", "SCHEDULE 13D/A"), ("1102238", "SCHEDULE 13D/A")}, "date": "20261217"}
    row, docs = ce.filing_rows(acc, e, ok(body), LOG, "t", lambda: NOW)
    assert row["status"] == "complete", row["reason"]
    assert docs[0]["content_sha256"] != ce.rc.sha_text("raw|" + docs[0]["raw_sha256"])      # C14N, not raw
    e["pairs"].add(("999999", "SCHEDULE 13D/A"))
    assert ce.filing_rows(acc, e, ok(body), LOG, "t", lambda: NOW)[0]["status"] == "failed"


def test_r1_combined_filing_pairs_follow_each_partys_form():
    """A combined filing (SC TO-T with SC 13E3) is listed under two forms; each party's FILING VALUES names its own."""
    head = ("<SEC-DOCUMENT>x\n<SEC-HEADER>x\n<ACCEPTANCE-DATETIME>20261021163745\n"
            f"<ACCESSION-NUMBER>{ACC1}\n<TYPE>SC TO-T\n<PUBLIC-DOCUMENT-COUNT>1\n<FILING-DATE>20261217\n"
            "<SUBJECT-COMPANY>\n<COMPANY-DATA>\n<CONFORMED-NAME>T\n<CIK>0000999002\n</COMPANY-DATA>\n"
            "<FILING-VALUES>\n<FORM-TYPE>SC 13E3\n</FILING-VALUES>\n</SUBJECT-COMPANY>\n"
            "<SUBJECT-COMPANY>\n<COMPANY-DATA>\n<CONFORMED-NAME>T\n<CIK>0000999002\n</COMPANY-DATA>\n"
            "<FILING-VALUES>\n<FORM-TYPE>SC TO-T\n</FILING-VALUES>\n</SUBJECT-COMPANY>\n"
            "<FILED-BY>\n<COMPANY-DATA>\n<CONFORMED-NAME>B\n<CIK>0000999001\n</COMPANY-DATA>\n"
            "<FILING-VALUES>\n<FORM-TYPE>SC TO-T\n</FILING-VALUES>\n</FILED-BY>\n</SEC-HEADER>\n"
            "<DOCUMENT>\n<TYPE>SC TO-T\n<SEQUENCE>1\n<FILENAME>to.htm\n<TEXT>\n<p>Offer</p>\n</TEXT>\n</DOCUMENT>\n"
            "</SEC-DOCUMENT>\n")
    rows = [("999002", "T", "SC 13E3", "20261217", ACC1), ("999002", "T", "SC TO-T", "20261217", ACC1),
            ("999001", "B", "SC TO-T", "20261217", ACC1)]
    e = dict(ce.selected(rows)[ACC1], source="daily")
    assert e["form"] is None and e["forms"] == {"SC 13E3", "SC TO-T"}
    row, _ = ce.filing_rows(ACC1, e, ok(head.encode()), LOG, "t", lambda: NOW)
    assert row["status"] == "complete", row["reason"]
    assert row["index_form"] == "SC 13E3|SC TO-T"


# --------------------------------------------------------------------------- R7: the closure calendar
def test_r7_calendar_is_pinned_and_names_the_announced_closure(tmp_path):
    cal = ce.load_calendar()
    assert {"2026-12-24", "2026-12-25", "2027-01-01"} <= cal["closed"] and cal["version"] == "edgar-closures-1.0.0"
    bad = tmp_path / "c.json"
    bad.write_bytes(ce.CALENDAR_PATH.read_bytes().replace(b"2026-12-24", b"2026-12-23"))
    with pytest.raises(ce.Stop):
        ce.load_calendar(bad)


def test_r7_a_closed_day_is_never_requested_and_is_not_left_open(monkeypatch):
    w = World()
    install(monkeypatch, w)
    closed = dt.date(2026, 12, 24)
    res = ce.run(object(), "p", "d", "US", UA, [closed], write=True, opener=w.opener, sleep=lambda s: None,
                 now_fn=lambda: NOW)
    day = res["rows"][ce.TABLE_DAYS][0]
    assert day["closed"] and day["outcome"] == "closed" and not day["final"] and not w.urls
    assert res["open_days"] == []
    w.urls.clear()
    again = ce.run(object(), "p", "d", "US", UA, [closed], write=True, opener=w.opener, sleep=lambda s: None,
                   now_fn=lambda: NOW)
    assert again["rows"][ce.TABLE_DAYS] == []                  # recorded once under this calendar version


def test_r7_a_404_is_absent_and_open_never_closed(monkeypatch):
    w = World()
    install(monkeypatch, w)
    res = ce.run(object(), "p", "d", "US", UA, [DAY], write=True, opener=w.opener, sleep=lambda s: None,
                 now_fn=lambda: NOW)
    day = res["rows"][ce.TABLE_DAYS][0]
    assert day["outcome"] == "absent" and not day["closed"] and res["open_days"] == [DAY.isoformat()]


def test_r7_dispatch_backfill_is_never_carried(monkeypatch, tmp_path):
    w = World()
    install(monkeypatch, w)
    monkeypatch.setenv("GITHUB_EVENT_NAME", "workflow_dispatch")
    ce.run(object(), "p", "d", "US", UA, [dt.date(2026, 12, 1)], write=True, opener=w.opener, sleep=lambda s: None,
           now_fn=lambda: NOW)
    assert rows(w, ce.TABLE_RUNS)[0]["run_trigger"] == "dispatch"
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    w.urls.clear()
    go(monkeypatch, tmp_path, w, "--write")
    assert not any("master.20261201" in u for u in w.urls)


# --------------------------------------------------------------------------- R6: HTTP errors are statuses
def test_r6_http_error_keeps_status_and_retry_after():
    import io
    import urllib.error
    from email.message import Message

    def op(req, timeout):
        h = Message()
        h["Retry-After"] = "30"
        raise urllib.error.HTTPError(req.full_url, 429, "slow down", h, io.BytesIO(b""))
    got = ce.fetch("https://www.sec.gov/x", UA, op, lambda: NOW)
    assert got["http"] == 429 and got["retry_after"] == 30.0 and not got["ok"]


def test_r6_a_429_without_retry_after_stops_before_the_next_request(monkeypatch):
    import io
    import urllib.error
    from email.message import Message
    w, calls = standard_world(), []

    def op(req, timeout):
        calls.append(req.full_url)
        raise urllib.error.HTTPError(req.full_url, 429, "slow down", Message(), io.BytesIO(b""))
    install(monkeypatch, w)
    with pytest.raises(ce.Stop):
        ce.run(object(), "p", "d", "US", UA, [DAY], write=False, opener=op, sleep=lambda s: None, now_fn=lambda: NOW)
    assert len(calls) == 1


# --------------------------------------------------------------------------- guards each proven by a failing case
def test_g_gzip_member_checked_even_when_the_length_matches():
    z = gzip.compress(b"hello", mtime=0)
    for data in (z[:-2], z + b"x"):
        assert not fetch_with(Resp(200, data, {"Content-Encoding": "gzip", "Content-Length": str(len(data))}))["ok"]


def test_g_the_union_of_both_indexes_is_verified(monkeypatch):
    d = DAY.strftime("%Y%m%d")
    a, b = ("999001", "ONE", "8-K", d, ACC1), ("999002", "TWO", "8-K", d, ACC1)
    w = World(daily={d: daily_index([a])}, full=full_index([a, b]), subs={ACC1: submission(ACC1)})
    install(monkeypatch, w)
    res = ce.run(object(), "p", "d", "US", UA, [DAY], write=False, opener=w.opener, sleep=lambda s: None,
                 now_fn=lambda: NOW)
    f = res["rows"][ce.TABLE_FILINGS][0]
    assert json.loads(f["index_pairs"]) == [["999001", "8-K"], ["999002", "8-K"]] and f["status"] == "failed"


def test_g_a_header_in_both_layouts_is_refused():
    h = f"<SEC-HEADER>x\n<ACCESSION-NUMBER>{ACC1}\nACCESSION NUMBER:\t\t{ACC1}\n</SEC-HEADER>\n"
    assert ce.parse_header(h)["why"] == "the header layout is not recognised"


@pytest.mark.parametrize("change", [
    (b"</SEC-DOCUMENT>\n", b"</SEC-DOCUMENT>\nmore\n</SEC-DOCUMENT>\n"),
    (b"</TEXT>\n</DOCUMENT>\n<DOCUMENT>\n<TYPE>EX-99.1", b"</TEXT>\n<NOTE>x\n</DOCUMENT>\n<DOCUMENT>\n<TYPE>EX-99.1"),
    (b"<FILENAME>ex991.htm", b"<FILENAME>main.htm"),
    (b"</TEXT>\n</DOCUMENT>\n<DOCUMENT>\n<TYPE>EX-99.1", b"</TEXT>\n<DOCUMENT>\n<TYPE>EX-99.1"),
], ids=["text-after-end", "junk-before-close", "same-filename", "missing-close"])
def test_g_structure_faults_fail(change):
    body = submission(ACC1)
    assert body.count(change[0]) == 1
    row, docs = ce.filing_rows(ACC1, entry(), ok(body.replace(*change)), LOG, "t", lambda: NOW)
    assert row["status"] == "failed" and not docs


def test_g_an_exception_in_a_submission_is_a_failed_row(monkeypatch):
    def boom(body):
        raise KeyError("x")
    monkeypatch.setattr(ce, "parse_submission", boom)
    row, docs = ce.filing_rows(ACC1, entry(), ok(submission(ACC1)), LOG, "t", lambda: NOW)
    assert row["status"] == "failed" and "could not be read" in row["reason"] and not docs


def test_g_xml_with_a_dtd_is_hashed_raw():
    raw = b'<!DOCTYPE x [<!ENTITY e "v">]><x>&e;</x>'
    assert ce.content_sha("a.xml", raw) == ("text", ce.rc.sha_text("raw|" + ce.rc.sha_bytes(raw)))


def test_g_only_a_kept_document_has_a_body():
    good = {"disposition": "kept", "body_sha256": "a", ce.BODY_NOW: "a"}
    assert ce._bodies_match([good, {"disposition": "listed", "body_sha256": None, ce.BODY_NOW: None}])
    assert not ce._bodies_match([{"disposition": "listed", "body_sha256": "a", ce.BODY_NOW: "a"}])
    assert not ce._bodies_match([{"disposition": "kept", "body_sha256": "a"}])


# --------------------------------------------------------------------------- round 2 (5418eba0): guards each proven
def test_g2_an_empty_transfer_token_is_refused_even_when_chunks_were_decoded():
    z = gzip.compress(b"hello", mtime=0)
    assert not fetch_with(Resp(200, z, {"Content-Encoding": "gzip", "Transfer-Encoding": "chunked,"}, chunked=True))["ok"]


@pytest.mark.parametrize("change, why", [
    ((b"<SEC-HEADER>", b"</SEC-DOCUMENT>\n<SEC-DOCUMENT>x\n<SEC-HEADER>"), "not one EDGAR submission envelope"),
    ((b"<SEC-HEADER>", b"stray line\n<SEC-HEADER>"), "the SEC header does not open the submission"),
], ids=["envelope", "header-first"])
def test_g2_each_structure_rule_names_its_reason(change, why):
    body = submission(ACC1)
    assert body.count(change[0]) == 1
    assert ce.parse_submission(body.replace(*change))["why"] == why


def test_g2_a_blank_primary_names_its_own_reason():
    docs = [("8-K", "1", "main.htm", "FORM", "   "), ("EX-99.1", "2", "ex.htm", "X", "<p>x</p>")]
    row, _ = ce.filing_rows(ACC1, entry(), ok(submission(ACC1, docs=docs)), LOG, "t", lambda: NOW)
    assert row["reason"] == "the primary document is blank"


def test_g2_a_day_reusing_another_runs_documents_falls_with_that_run(monkeypatch):
    d = DAY.strftime("%Y%m%d")
    a, b = ("999001", "ONE", "8-K", d, ACC1), ("999002", "TWO", "8-K", d, ACC1)
    w = World(daily={d: daily_index([a])}, full=None, subs={ACC1: submission(ACC1, subject="999002")})
    install(monkeypatch, w)
    run = lambda now: ce.run(object(), "p", "d", "US", UA, [DAY], write=True, opener=w.opener,  # noqa: E731
                             sleep=lambda s: None, now_fn=lambda: now)
    run(NOW)
    w.daily[d], w.full = daily_index([a, b]), full_index([a, b])
    second = run(NOW + dt.timedelta(days=1))
    assert second["rows"][ce.TABLE_DAYS][0]["final"] and not second["rows"][ce.TABLE_DOCS]
    first_run = rows(w, ce.TABLE_RUNS)[0]
    assert json.loads(second["rows"][ce.TABLE_DAYS][0]["filing_origins"]) == \
        [[ACC1, first_run["edgar_run"], rows(w, ce.TABLE_FILINGS)[0]["revision_id"]]]
    first_run["manifest_sha256"] = "0" * 64
    w.urls.clear()
    run(NOW + dt.timedelta(days=2))
    assert any(u.endswith(".txt") for u in w.urls), "the documents' run no longer verifies"


def scheduled_runs(monkeypatch, w, n, day):
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    install(monkeypatch, w)
    start = dt.datetime(2027, 1, 13, 11, 17, tzinfo=dt.timezone.utc)
    for i in range(n):
        ce.run(object(), "p", "d", "US", UA, [day], write=True, carry=True, opener=w.opener,
               sleep=lambda s: None, now_fn=lambda: start + dt.timedelta(days=i))
    return start


def test_g2_the_checkpoint_search_reads_past_the_first_page(monkeypatch):
    w, old = World(), dt.date(2027, 1, 12)
    start = scheduled_runs(monkeypatch, w, ce.RECENT_RUNS + 1, old)
    for row in rows(w, ce.TABLE_RUNS)[1:]:
        row["manifest_sha256"] = "0" * 64
    res = ce.run(object(), "p", "d", "US", UA, [dt.date(2027, 2, 9)], write=True, carry=True, opener=w.opener,
                 sleep=lambda s: None, now_fn=lambda: start + dt.timedelta(days=28))
    assert old.isoformat() in res["open_days"] and res["forward_through"] == "2027-02-09"


def test_g2_no_verified_checkpoint_stops_before_any_request(monkeypatch):
    w, old = World(), dt.date(2027, 1, 12)
    start = scheduled_runs(monkeypatch, w, 2, old)
    for row in rows(w, ce.TABLE_RUNS):
        row["manifest_sha256"] = "0" * 64
    w.urls.clear()
    with pytest.raises(ce.Stop):
        ce.run(object(), "p", "d", "US", UA, [dt.date(2027, 2, 9)], write=True, carry=True, opener=w.opener,
               sleep=lambda s: None, now_fn=lambda: start + dt.timedelta(days=28))
    assert not w.urls and len(rows(w, ce.TABLE_RUNS)) == 2


def test_g2_a_never_attempted_day_goes_first_and_attempts_are_recorded(monkeypatch):
    w = World()
    start = scheduled_runs(monkeypatch, w, 1, dt.date(2027, 1, 12))
    res = ce.run(object(), "p", "d", "US", UA, [dt.date(2027, 1, 20)], write=True, carry=True, opener=w.opener,
                 sleep=lambda s: None, now_fn=lambda: start + dt.timedelta(days=8))
    gap = ["2027-01-13", "2027-01-14", "2027-01-15", "2027-01-19"]          # 18 Jan is a closure
    assert set(gap) <= set(res["days"]) and "2027-01-18" not in res["open_days"]
    assert all(res["open_tried"][d] == res["stamp"] for d in res["open_days"])


# --------------------------------------------------------------------------- round 3 (40fa024c): guard proven alone
def test_g3_a_second_date_alone_keeps_the_day_open(monkeypatch):
    d, yday = DAY.strftime("%Y%m%d"), (DAY - dt.timedelta(days=1)).strftime("%Y%m%d")
    a = ("999001", "FILER ONE INC", "8-K", d, ACC1)
    w = World(daily={d: daily_index([a])}, full=full_index([a, (*a[:3], yday, ACC1)]), subs={ACC1: submission(ACC1)})
    install(monkeypatch, w)
    res = ce.run(object(), "p", "d", "US", UA, [DAY], write=False, opener=w.opener, sleep=lambda s: None,
                 now_fn=lambda: NOW)
    day = res["rows"][ce.TABLE_DAYS][0]
    assert (day["missing_in_daily"], day["extra_in_daily"], day["binding_mismatches"]) == (0, 0, 0)
    assert day["date_conflicts"] == 1 and day["collection_complete"] and not day["final"]
