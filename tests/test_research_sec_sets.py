"""scripts/research_sec_sets.py 1.0.0 - the SEC's quarterly files, whole or not at all. Offline: the files are made here, the
SEC's server and BigQuery are stood in for. Companies and symbols are invented."""
from __future__ import annotations

import datetime as dt
import hashlib
import io
import json
import sys
import urllib.error
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import archive_symbol_deep as asd  # noqa: E402
import capture_safety as cs  # noqa: E402
import research_sec_sets as x  # noqa: E402

NOW = dt.datetime(2026, 12, 23, 9, 0, tzinfo=dt.timezone.utc)
SUB = ("adsh cik name sic countryba stprba cityba zipba bas1 bas2 baph countryma stprma cityma zipma mas1 mas2 countryinc stprinc ein former changed afs wksi "
       "fye form period fy fp filed accepted prevrpt detail instance nciks aciks").split()
NUM = "adsh tag version ddate qtrs uom segments coreg value footnote".split()
PRE = "adsh report line stmt inpth rfile tag version plabel negating".split()
FORM = ("ACCESSION_NUMBER FILING_DATE PERIOD_OF_REPORT DATE_OF_ORIG_SUB NO_SECURITIES_OWNED NOT_SUBJECT_SEC16 FORM3_HOLDINGS_REPORTED FORM4_TRANS_REPORTED "
        "DOCUMENT_TYPE ISSUERCIK ISSUERNAME ISSUERTRADINGSYMBOL REMARKS").split()
A, B, C = "0000900001-12-000001", "0000900002-12-000002", "0000900003-12-000003"
GAAP = "us-gaap/2011"


def tab(head, rows):
    return "\n".join(["\t".join(head)] + ["\t".join(str(r.get(h, "")) for h in head) for r in rows]) + "\n"


def packed(members):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for name, text in members.items():
            z.writestr(name, text)
    return out.getvalue()


def fsds(**over):
    sub = [{"adsh": A, "cik": 900001, "name": "ZQ ONE INC", "sic": 3674, "former": "ZQ OLD INC", "changed": "20110301", "fye": "1231", "form": "10-K", "period": "20111231",
            "fy": 2011, "fp": "FY", "filed": "20120228", "accepted": "2012-02-28 17:31:00.0", "prevrpt": 1, "instance": "zqa-20111231.xml", "nciks": 1},
           {"adsh": B, "cik": 900002, "name": "ZQ TWO PLC", "sic": 2834, "form": "20-F", "period": "20111231", "filed": "20120301", "accepted": "2012-03-01 08:00:00.0", "nciks": 1},
           {"adsh": C, "cik": 900003, "name": "ZQ THREE CO", "sic": "", "form": "10-Q/A", "period": "20120331", "filed": "20120330", "accepted": "2012-03-30 08:00:00.0", "nciks": 2}]
    fact = lambda adsh, tag, value, ddate="20111231", qtrs=0, uom="USD", **k: {"adsh": adsh, "tag": tag, "version": GAAP, "ddate": ddate, "qtrs": qtrs, "uom": uom, "value": value, **k}  # noqa: E731
    num = [fact(A, "Assets", "1000.0000"), fact(A, "Assets", "900.0000", "20101231"), fact(A, "Assets", "5.0000", coreg="ZqGuarantor"), fact(A, "Assets", "7.0000", segments="Segments=Chips;"),
           fact(A, "CommonStockSharesOutstanding", "60.0000", uom="shares", segments="ClassOfStock=CommonClassA;"),
           fact(A, "CommonStockSharesOutstanding", "3.0000", uom="shares", segments="ClassOfStock=CommonClassA;Scenario=Restated;"),
           fact(A, "LongTermDebtNoncurrent", "0.0000"), fact(A, "PaymentsOfDividendsCommonStock", "12.0000", qtrs=4), fact(A, "PaymentsOfDividendsCommonStock", "3.0000", qtrs=1),
           fact(A, "Goodwill", "44.0000"), fact(B, "Assets", "77.0000"), fact(C, "Assets", "", "20120331")]
    pre = [{"adsh": A, "report": 2, "line": 2, "stmt": "BS", "inpth": 0, "tag": "LongTermDebtNoncurrent", "version": GAAP, "plabel": "Long-term debt"},
           {"adsh": A, "report": 2, "line": 1, "stmt": "BS", "inpth": 0, "tag": "Assets", "version": GAAP, "plabel": "Total assets"},
           {"adsh": A, "report": 2, "line": 3, "stmt": "BS", "inpth": 1, "tag": "OwnLoanLine", "version": A, "plabel": "Loan of the founder"},
           {"adsh": A, "report": 6, "line": 1, "stmt": "CF", "inpth": 0, "tag": "PaymentsOfDividendsCommonStock", "version": GAAP, "plabel": "Dividends paid"},
           {"adsh": A, "report": 4, "line": 1, "stmt": "IS", "inpth": 0, "tag": "Revenues", "version": GAAP, "plabel": "Net sales"},
           {"adsh": B, "report": 2, "line": 1, "stmt": "BS", "inpth": 0, "tag": "Assets", "version": GAAP, "plabel": "Total assets"}]
    return packed({"sub.txt": over.get("sub") or tab(SUB, sub), "num.txt": over.get("num") or tab(NUM, num), "pre.txt": over.get("pre") or tab(PRE, pre), "readme.htm": "x"})


def form345(head=FORM, **k):
    rows = [{"ACCESSION_NUMBER": "0000900009-12-000001", "FILING_DATE": "29-FEB-2012", "DOCUMENT_TYPE": "4", "ISSUERCIK": "0000900001", "ISSUERNAME": "ZQ ONE INC", "ISSUERTRADINGSYMBOL": " zqa "},
            {"ACCESSION_NUMBER": "0000900009-12-000002", "FILING_DATE": "01-MAR-2012", "DOCUMENT_TYPE": "3/A", "ISSUERCIK": "0000900003", "ISSUERNAME": "ZQ THREE CO", "DATE_OF_ORIG_SUB": "15-FEB-2012"}]
    owners = [{"ACCESSION_NUMBER": "0000900009-12-000001", "RPTOWNERCIK": o} for o in ("0000910002", "0000910001")]
    lines = [{"ACCESSION_NUMBER": "0000900009-12-000001", "SECURITY_TITLE": t} for t in ("Class B Common Stock", "Class A Common Stock", "Class A Common Stock")]
    return packed({"SUBMISSION.tsv": tab(head, rows), "REPORTINGOWNER.tsv": tab(["ACCESSION_NUMBER", "RPTOWNERCIK", "RPTOWNERNAME"], owners), "NONDERIV_TRANS.tsv": tab(["ACCESSION_NUMBER", "NONDERIV_TRANS_SK", "SECURITY_TITLE"], lines[:2]),
                   "NONDERIV_HOLDING.tsv": tab(["ACCESSION_NUMBER", "NONDERIV_HOLDING_SK", "SECURITY_TITLE"], lines[2:])})


class Answer(io.BytesIO):
    def __init__(self, body, status=200, **heads):
        super().__init__(body)
        self.status, self.headers = status, {"Content-Length": str(len(body)), **{k.replace("_", "-"): v for k, v in heads.items()}}


class Sec:
    def __init__(self, files):
        self.files, self.asked = files, []

    def __call__(self, req, timeout):
        self.asked.append((req.full_url, req.get_header("User-agent")))
        got = self.files.get(req.full_url, 404)
        if isinstance(got, int):
            raise urllib.error.HTTPError(req.full_url, got, "no", {}, io.BytesIO(b""))
        return got() if callable(got) else Answer(got)


FSDS, OLD, NEW = x.addresses("fsds", "2012q1")[0], *x.addresses("form345", "2012q1")


@pytest.fixture
def lake(monkeypatch):
    tables = {}
    monkeypatch.setenv("TFB_PUBLISHED_RULES_COVERAGE", "on")
    monkeypatch.setenv("TFB_SEC_USER_AGENT", "Zq Research zq@example.com")
    monkeypatch.setattr(asd, "ensure_table", lambda *a, **k: None)
    monkeypatch.setattr(asd, "table_exists", lambda *a: True)

    def load(session, project, dataset, location, table, day, rows, run_id, schema=None, disposition=None, **k):
        names = {f["name"] for f in schema}
        assert disposition == "WRITE_APPEND" and day is None and all(set(r) <= names for r in rows)
        assert all(r.get(f["name"]) is not None for r in rows for f in schema if f["mode"] == "REQUIRED")
        tables.setdefault(table, []).extend(rows)
        return len(rows)
    monkeypatch.setattr(asd, "load", load)

    def query(session, project, location, sql, label=None):
        done = {r["load_id"] for r in tables.get("research_sec_files", [])}
        if "SELECT DISTINCT CAST(cik" in sql:
            return [{"cik": str(c)} for c in sorted({r["cik"] for t in ("research_sec_filings", "research_sec_symbols") for r in tables.get(t, []) if r["load_id"] in done})]
        return [dict(r) for r in tables.get("research_sec_files", [])]
    monkeypatch.setattr(cs, "query_all", query)
    return tables


def run(sec, *args):
    return x.main(["--from", "2012q1", "--to", "2012q1", *args], session=object(), opener=sec, now_fn=lambda: NOW, sleep=lambda s: None)


def test_c1_a_quarter_is_kept_as_filed_and_recorded_last(lake, capsys):
    body = fsds()
    assert run(Sec({FSDS: body}), "--sets", "fsds", "--write") == 0
    assert list(lake)[-1] == "research_sec_files" and len(lake["research_sec_files"]) == 1
    row = lake["research_sec_files"][0]
    assert row["sha256"] == hashlib.sha256(body).hexdigest() and row["bytes_n"] == len(body) and row["quarter"] == "2012q1"
    assert json.loads(row["members"])["sub.txt"] == {"size": len(zipfile.ZipFile(io.BytesIO(body)).read("sub.txt")), "header": "\t".join(SUB), "rows": 3}
    assert {r["load_id"] for rows in lake.values() for r in rows} == {row["load_id"]}
    filings = {r["adsh"]: r for r in lake["research_sec_filings"]}
    assert set(filings) == {A, B, C} and filings[A]["sic"] == 3674 and filings[C]["sic"] is None and filings[A]["filed"] == "2012-02-28"
    assert "prevrpt" not in filings[A] and filings[A]["accepted"] == "2012-02-28 17:31:00.0"
    out = capsys.readouterr().out
    assert "ZQ" not in out.upper().replace("RESEARCH", "") and "filings 3" in out and "facts" in out


def test_c2_only_the_registers_facts_of_the_whole_company_are_kept(lake):
    assert run(Sec({FSDS: fsds()}), "--sets", "fsds", "--write") == 0
    facts = [(r["adsh"], r["tag"], r["ddate"], r["qtrs"], r["segments"], r["value"]) for r in lake["research_sec_facts"]]
    assert facts == [(A, "Assets", "20111231", 0, None, "1000.0000"), (A, "Assets", "20101231", 0, None, "900.0000"),
                     (A, "CommonStockSharesOutstanding", "20111231", 0, "ClassOfStock=CommonClassA;", "60.0000"), (A, "LongTermDebtNoncurrent", "20111231", 0, None, "0.0000"),
                     (A, "PaymentsOfDividendsCommonStock", "20111231", 4, None, "12.0000"), (A, "PaymentsOfDividendsCommonStock", "20111231", 1, None, "3.0000"),
                     (C, "Assets", "20120331", 0, None, None)]                            # no guarantor, segment, other tag or 20-F


def test_c3_the_two_statements_are_kept_line_by_line(lake):
    assert run(Sec({FSDS: fsds()}), "--sets", "fsds", "--write") == 0
    got = {(r["adsh"], r["stmt"]): (r["lines_n"], json.loads(r["lines"])) for r in lake["research_sec_lines"]}
    assert set(got) == {(A, "BS"), (A, "CF")}
    assert got[A, "BS"] == (3, [[1, "Assets", 0, "Total assets", 0, "1000.0000"], [2, "LongTermDebtNoncurrent", 0, "Long-term debt", 0, "0.0000"],
                                [3, "OwnLoanLine", 1, "Loan of the founder", 1, None]])
    assert got[A, "CF"][1] == [[1, "PaymentsOfDividendsCommonStock", 0, "Dividends paid", 0, "12.0000"]]      # the year, not its last quarter


@pytest.mark.parametrize("head,where", [(FORM, OLD), (FORM + ["AFF10B5ONE"], NEW)])
def test_c4_a_form_names_its_issuer_symbol_and_titles(lake, head, where):
    sec = Sec({where: form345(head)})
    assert run(sec, "--sets", "form345", "--write") == 0
    assert [u for u, _a in sec.asked] == ([OLD] if where == OLD else [OLD, NEW]) and {a for _u, a in sec.asked} == {"Zq Research zq@example.com"}
    one, two = lake["research_sec_symbols"]
    assert (one["cik"], one["symbol"], one["filed"], one["form"], json.loads(one["titles"])) == (900001, "zqa", "2012-02-29", "4", ["Class A Common Stock", "Class B Common Stock"])
    assert two["symbol"] is None and two["titles"] == "[]" and two["form"] == "3/A" and two["original"] == "2012-02-15" and two["owners"] == "[]"
    assert one["original"] is None and one["owners"] == "[910001, 910002]"


@pytest.mark.parametrize("head", [FORM + ["SOMETHING"], FORM[:-1], FORM + ["AFF10B5ONE", "MORE"], [h for h in FORM if h != "ISSUERCIK"] + ["X"], FORM[:-1] + ["ISSUERCIK"]])
def test_c5_another_schema_stops_and_nothing_counts(lake, capsys, head):
    assert run(Sec({OLD: form345(head)}), "--sets", "form345", "--write") == 1
    assert "research_sec_files" not in lake and "stopped: Stop" in capsys.readouterr().out


@pytest.mark.parametrize("how", ["short", "no length", "in parts", "gzip", "a broken member", "a row with a field too many", "a filing twice", "an empty member"])
def test_c6_a_file_counts_whole_or_not_at_all(lake, capsys, how):
    body = fsds()
    if how == "short":
        got = lambda: Answer(body[:-9], Content_Length=str(len(body)))  # noqa: E731
    elif how == "no length":
        got = lambda: Answer(body, Content_Length="")  # noqa: E731
    elif how == "in parts":
        got = lambda: Answer(body, Content_Range="bytes 0-9/99")  # noqa: E731
    elif how == "gzip":
        got = lambda: Answer(body, Content_Encoding="gzip")  # noqa: E731
    elif how == "a broken member":
        at = body.index(b"num.txt") + 60
        got = body[:at] + bytes([body[at] ^ 255]) + body[at + 1:]
    elif how == "a row with a field too many":
        got = fsds(num="\t".join(NUM) + "\n" + "\t".join(["x"] * 11) + "\n")
    elif how == "a filing twice":
        text = zipfile.ZipFile(io.BytesIO(body)).read("sub.txt").decode()
        got = fsds(sub=text + text.split("\n")[1] + "\n")
    else:
        got = fsds(num="\t".join(NUM) + "\n")
    assert run(Sec({FSDS: got}), "--sets", "fsds", "--write") == 1
    assert "research_sec_files" not in lake and "stopped" in capsys.readouterr().out


@pytest.mark.parametrize("code", [403, 429, 503])
def test_c7_a_refusal_ends_the_run(lake, capsys, code):
    sec = Sec({FSDS: code})
    assert x.main(["--from", "2012q1", "--to", "2012q4", "--write"], session=object(), opener=sec, now_fn=lambda: NOW, sleep=lambda s: None) == 1
    assert len(sec.asked) == 1 and f"status {code}" in capsys.readouterr().out and lake == {}


def test_c8_a_recorded_quarter_is_not_fetched_and_another_file_is_said(lake, capsys):
    body = fsds()
    assert run(Sec({FSDS: body}), "--sets", "fsds", "--write") == 0
    n = {t: len(rows) for t, rows in lake.items()}
    again = Sec({FSDS: body})
    assert run(again, "--sets", "fsds", "--write") == 0 and again.asked == []
    assert run(again, "--sets", "fsds", "--write", "--again") == 0 and len(again.asked) == 1
    assert "the same bytes as recorded" in capsys.readouterr().out
    assert run(Sec({FSDS: fsds(num="\t".join(NUM) + "\n" + "\t".join([A, "Assets", GAAP, "20111231", "0", "USD", "", "", "1", ""]) + "\n")}), "--sets", "fsds", "--write", "--again") == 1
    assert "is another file than the one recorded" in capsys.readouterr().out and n == {t: len(rows) for t, rows in lake.items()}


def test_c9_a_missing_quarter_is_not_silence_and_the_limit_goes_on_next_time(lake, capsys):
    assert run(Sec({}), "--sets", "fsds", "--write") == 1 and "not there: fsds 2012q1" in capsys.readouterr().out
    sec = Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk()})
    assert run(sec, "--limit", "1", "--write") == 0 and "the next run goes on" in capsys.readouterr().out and len(lake["research_sec_files"]) == 1
    assert run(sec, "--limit", "1", "--write") == 0 and [r["set_name"] for r in lake["research_sec_files"]] == ["fsds", "form345"]


def history(cik, rows, files=(), own=True, **over):
    keys = ("accessionNumber", "filingDate", "reportDate", "acceptanceDateTime", "form", "fileNumber", "primaryDocument")
    lists = {**{k: [r[i] for r in rows] for i, k in enumerate(keys)}, **over}
    return json.dumps({"cik": str(cik), "name": "ZQ NOW INC", "tickers": ["ZQNOW"], "filings": {"recent": lists, "files": [{"name": f} for f in files]}} if own else lists)


OF_ONE = [("0000900009-12-000001", "2012-02-29", "", "2012-02-29T21:40:11.000Z", "4", "", "f.xml"), ("0000900001-11-000001", "2011-05-02", "", "2011-05-02T12:00:00.000Z", "8-K", "001-1", "k.htm"),
          ("0000900077-15-000001", "2015-06-01", "", "2015-06-01T13:00:00.000Z", "25-NSE", "001-1", "p.xml")]
OLDER = [("0000900001-08-000009", "2008-11-03", "", "2008-11-03T12:00:00.000Z", "8-A12B", "001-1", "a.htm"), ("0000900001-08-000001", "2008-09-30", "", "2008-09-30T12:00:00.000Z", "10-Q", "001-1", "q.htm")]


def bulk(**over):
    part = "CIK0000900001-submissions-001.json"
    members = {"CIK0000900001.json": history(900001, OF_ONE, [part]), part: history(900001, OLDER, own=False), "CIK0000900003.json": history(900003, []),
               "CIK0000999999.json": history(999999, OF_ONE)}
    members.update(over)
    return packed({k: v for k, v in members.items() if v is not None})


def test_c12_the_filing_histories_of_the_known_issuers_once(lake, capsys):
    sec = Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk()})
    assert run(sec, "--sets", "submissions", "--write") == 1 and "read after the quarterly sets" in capsys.readouterr().out and sec.asked == []
    assert run(sec, "--write") == 0
    got = [(r["adsh"], r["cik"], r["form"], r["filed"], r["accepted"][:16], r["file_number"], r["document"]) for r in lake["research_sec_accessions"]]
    assert sorted(got) == [("0000900001-08-000009", 900001, "8-A12B", "2008-11-03", "2008-11-03T12:00", "001-1", "a.htm"),
                           ("0000900009-12-000001", 900001, "4", "2012-02-29", "2012-02-29T21:40", None, "f.xml"),
                           ("0000900077-15-000001", 900001, "25-NSE", "2015-06-01", "2015-06-01T13:00", "001-1", "p.xml")]       # no 8-K, nothing older, no stranger
    row = lake["research_sec_files"][-1]
    assert (row["set_name"], row["quarter"]) == ("submissions", "once") and json.loads(row["members"])["submissions"] == {"issuers_asked": 3, "issuers_found": 2, "rows": 5}
    n = len(sec.asked)
    assert run(sec, "--sets", "submissions", "--write", "--again") == 0 and len(sec.asked) == n                 # the first one stays the one that counts
    assert "ZQNOW" not in json.dumps(lake)


@pytest.mark.parametrize("over", [{"CIK0000900001-submissions-001.json": None}, {"CIK0000900001.json": history(900001, OF_ONE)}, {"CIK0000900001.json": history(900002, OF_ONE)},
                                  {"CIK0000900003.json": history(900003, OF_ONE + OF_ONE[:1])}, {"CIK0000900003.json": history(900003, OF_ONE, form=["4"])}])
def test_c13_a_filing_history_is_whole_or_stops(lake, over):
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**over)}), "--write") == 1
    assert [r["set_name"] for r in lake["research_sec_files"]] == ["fsds", "form345"]


def test_c10_off_dry_and_without_a_contact(lake, monkeypatch, capsys):
    sec = Sec({FSDS: fsds()})
    assert run(sec, "--sets", "fsds") == 0 and lake == {} and "(nothing written)" in capsys.readouterr().out
    monkeypatch.setenv("TFB_SEC_USER_AGENT", "nobody")
    assert run(sec, "--sets", "fsds", "--write") == 2
    monkeypatch.delenv("TFB_PUBLISHED_RULES_COVERAGE")
    n = len(sec.asked)
    assert run(sec, "--sets", "fsds", "--write") == 0 and len(sec.asked) == n and "is not on" in capsys.readouterr().out


def test_c11_the_tags_and_quarters_come_from_the_registry():
    reg, sha = x.load_registry()
    tags, shares = x.tags_of(reg)
    assert {t.replace("dei:", "") for item in reg["R6_facts"]["items"].values() for t in item["tags"]} <= tags
    assert {"LongTermDebtCurrent", "ShortTermBorrowings", "CommonStockSharesIssued"} <= tags and "StudyX" not in tags
    assert shares == {"CommonStockSharesOutstanding", "CommonStockSharesIssued", "EntityCommonStockSharesOutstanding", "TreasuryStockCommonShares"}
    assert sha == hashlib.sha256(x.REGISTRY.read_bytes()).hexdigest()
    assert len(x.quarters("2009q1", "2026q3")) == 71 and x.quarters("2008q4", "2009q1") == ["2008q4", "2009q1"]
    with pytest.raises(x.Stop):
        x.quarters("2009Q1", "2009q2")


def test_c14_the_workflow_is_off_and_by_hand_and_the_pins_stand():
    wf = (ROOT / ".github" / "workflows" / "research_sec_sets.yml").read_text(encoding="utf-8")
    assert "if: vars.TFB_PUBLISHED_RULES_COVERAGE == 'on'" in wf and "schedule:" not in wf and "group: tfb-sec" in wf and "persist-credentials: false" in wf
    assert 'if [[ "${INPUT_WRITE}" == "true" ]]; then' in wf and "contents: read" in wf
    assert '("research_sec_sets", "%s", "research SEC data sets")' % x.__version__ in (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_research_sec_sets.py \\") == ci.count("tests/test_published_rules_coverage_registry.py \\") == 1
    reg = (ROOT / "config" / "research_published_rules_coverage_v1.json").read_bytes()
    assert hashlib.sha256(reg).hexdigest() == "9564e584459507c1b13b93ff73bb44c263fd974f2b8bf44a90f038d8ec9417c6"       # frozen on 22 Dec 2026
