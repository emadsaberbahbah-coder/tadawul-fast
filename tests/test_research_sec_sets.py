"""scripts/research_sec_sets.py 1.2.0 - the SEC's quarterly files, whole or not at all. Offline: the files are made here, the
SEC's server and BigQuery are stood in for. Companies and symbols are invented. "P1-3" is a finding of ChatGPT's review of
6f72ccfc, "S3" one of its review of 29882939, "U3" one of fad84a5e, "W3" one of 2ef281f7 (all 22 Dec 2026)."""
from __future__ import annotations

import datetime as dt
import hashlib
import io
import json
import sys
import urllib.error
import zipfile
import zlib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import archive_symbol_deep as asd  # noqa: E402
import capture_safety as cs  # noqa: E402
import research_sec_sets as x  # noqa: E402

NOW = dt.datetime(2026, 12, 23, 9, 0, tzinfo=dt.timezone.utc)
SUB, NUM, PRE, TAG = (x.FSDS_SCHEMA[f"{n}.txt"] for n in ("sub", "num", "pre", "tag"))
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
           fact(A, "CommonStockSharesOutstanding", "59.0000", uom="shares", segments="ClassOfStock=CommonClassA;EquityComponents=CommonStock;"),
           fact(A, "LongTermDebtNoncurrent", "0.0000"), fact(A, "PaymentsOfDividendsCommonStock", "12.0000", qtrs=4), fact(A, "PaymentsOfDividendsCommonStock", "3.0000", qtrs=1),
           fact(A, "Goodwill", "100.0000"), fact(A, "Goodwill", "88.0000", uom="EUR"), fact(A, "Goodwill", "1.0000", segments="Segments=Chips;"),
           fact(A, "OwnLoanLine", "6.0000", version=A), fact(A, "SharesOutstanding", "60.0000", uom="shares", segments="EquityComponents=CommonStock;"),
           fact(A, "SharesOutstanding", "50.0000", "20101231", uom="shares", segments="EquityComponents=CommonStock;"),
           fact(A, "StockIssuedDuringPeriodSharesNewIssues", "10.0000", qtrs=4, uom="shares", segments="ClassOfStock=CommonClassA;EquityComponents=CommonStock;"),
           fact(A, "StockIssuedDuringPeriodSharesNewIssues", "9.0000", qtrs=4, uom="shares", segments="EquityComponents=CommonStock;Scenario=Restated;"),
           fact(A, "ProfitLoss", "33.0000", qtrs=4, segments="EquityComponents=RetainedEarnings;"), fact(A, "OtherEquityLine", "2.0000", qtrs=4),
           fact(C, "SharesOutstanding", "8.0000", "20120331", uom="shares"), fact(B, "Assets", "77.0000"), fact(C, "Assets", "", "20120331")]
    num = list(reversed(num)) if over.get("reversed") else num
    pre = [{"adsh": A, "report": 2, "line": 4, "stmt": "BS", "inpth": 0, "tag": "Goodwill", "version": GAAP, "plabel": "Goodwill"},
           *({"adsh": A, "report": 7, "line": n, "stmt": "EQ", "inpth": 0, "tag": t, "version": GAAP, "plabel": t} for n, t in
             enumerate(("SharesOutstanding", "StockIssuedDuringPeriodSharesNewIssues", "ProfitLoss", "OtherEquityLine"), 1)),
           {"adsh": C, "report": 5, "line": 1, "stmt": "EQ", "inpth": 0, "tag": "SharesOutstanding", "version": GAAP, "plabel": "Shares"},
           {"adsh": A, "report": 2, "line": 2, "stmt": "BS", "inpth": 0, "tag": "LongTermDebtNoncurrent", "version": GAAP, "plabel": "Long-term debt"},
           {"adsh": A, "report": 2, "line": 1, "stmt": "BS", "inpth": 0, "tag": "Assets", "version": GAAP, "plabel": "Total assets"},
           {"adsh": A, "report": 2, "line": 3, "stmt": "BS", "inpth": 1, "tag": "OwnLoanLine", "version": A, "plabel": "Loan of the founder"},
           {"adsh": A, "report": 6, "line": 1, "stmt": "CF", "inpth": 0, "tag": "PaymentsOfDividendsCommonStock", "version": GAAP, "plabel": "Dividends paid", "negating": 1},
           {"adsh": A, "report": 4, "line": 1, "stmt": "IS", "inpth": 0, "tag": "Revenues", "version": GAAP, "plabel": "Net sales"},
           {"adsh": B, "report": 2, "line": 1, "stmt": "BS", "inpth": 0, "tag": "Assets", "version": GAAP, "plabel": "Total assets"}]
    tag = [{"tag": t, "version": GAAP, "custom": 0, "abstract": 0, "datatype": "monetary", "iord": "I", "crdr": "D", "tlabel": t, "doc": "long"}
           for t in ("Assets", "Goodwill", "LongTermDebtNoncurrent", "NeverUsed")] + [{"tag": "OwnLoanLine", "version": A, "custom": 1, "abstract": 0, "datatype": "monetary", "iord": "I", "crdr": "C"}]
    return packed({"tag.txt": over.get("tag") or tab(TAG, tag), "sub.txt": over.get("sub") or tab(SUB, sub), "num.txt": over.get("num") or tab(NUM, num), "pre.txt": over.get("pre") or tab(PRE, pre), "readme.htm": "x"})


def form345(head=FORM, more=(), owned=None):
    rows = [{"ACCESSION_NUMBER": "0000900009-12-000001", "FILING_DATE": "29-FEB-2012", "DOCUMENT_TYPE": "4", "ISSUERCIK": "0000900001", "ISSUERNAME": "ZQ ONE INC", "ISSUERTRADINGSYMBOL": " zqa "},
            {"ACCESSION_NUMBER": "0000900009-12-000002", "FILING_DATE": "01-MAR-2012", "DOCUMENT_TYPE": "3/A", "ISSUERCIK": "0000900003", "ISSUERNAME": "ZQ THREE CO", "DATE_OF_ORIG_SUB": "15-FEB-2012"}, *more]
    owners = owned or [{"ACCESSION_NUMBER": "0000900009-12-000001", "RPTOWNERCIK": o} for o in ("0000910002", "0000910001")]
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
    monkeypatch.setattr(cs, "table_present", lambda session, project, dataset, table: table in tables)
    for name, value in (("FIRST", {"fsds": "2012q1", "form345": "2012q1", "submissions": x.ONCE}), ("LAST", "2012q1")):          # two quarterly files here, not 143
        monkeypatch.setattr(x, name, value)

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
            assert "research_sec_files" not in sql and all(f"'{i}'" in sql for i in done if not i.startswith("submissions"))
            return [{"cik": str(c)} for c in sorted({r["cik"] for t in ("research_sec_filings", "research_sec_symbols") for r in tables.get(t, []) if f"'{r['load_id']}'" in sql})]
        if "COUNTIF(form" in sql:                                                               # 1.2.0: the forms 3, 4 and 5 of each issuer, of the forms' loads alone
            assert "COUNTIF(form NOT LIKE '%/A') AS STRING) AS forms" in sql and "COUNTIF(form LIKE '%/A') AS STRING) AS amendments" in sql and "GROUP BY cik" in sql
            assert "research_sec_symbols" in sql and "research_sec_files" not in sql and not any(f"'{i}'" in sql for i in done if not i.startswith("form345"))
            n = {}
            for r in tables.get("research_sec_symbols", []):
                if f"'{r['load_id']}'" in sql:
                    n.setdefault(r["cik"], [0, 0])[r["form"].endswith("/A")] += 1
            return [{"cik": str(c), "forms": str(a), "amendments": str(b)} for c, (a, b) in sorted(n.items())]
        if "research_sec_histories` WHERE load_id = " in sql:                                      # 1.2.0: the words on the issuers' histories, of one load
            assert sql.startswith("SELECT CAST(cik AS STRING) AS cik, status, cause, named_by FROM ")
            return [{"cik": str(r["cik"]), "status": r["status"], "cause": r["cause"], "named_by": r["named_by"]} for r in tables.get("research_sec_histories", []) if f"'{r['load_id']}'" in sql]
        if "COUNT(*)" in sql:
            n = {}
            for t, rows in tables.items():
                assert f"'{t}' AS t" in sql or t == "research_sec_files"
                for r in rows if t != "research_sec_files" else ():
                    n[t, r["load_id"], r["quarter"]] = n.get((t, r["load_id"], r["quarter"]), 0) + 1
            return [{"t": t, "load_id": i, "quarter": q, "n": str(v)} for (t, i, q), v in n.items()]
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
    text = zipfile.ZipFile(io.BytesIO(body)).read("sub.txt")
    told = json.loads(row["members"])
    assert told["sub.txt"] == {"size": len(text), "crc": zlib.crc32(text), "header": "\t".join(SUB), "rows": 3, "filings_it_does_not_have": {}} and set(told) == {"sub.txt", "tag.txt", "num.txt", "pre.txt", "readme.htm"}
    assert json.loads(row["kept"]) == {t: len(v) for t, v in lake.items() if t != "research_sec_files"} and row["parser_version"] == x.PARSER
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
                     (A, "CommonStockSharesOutstanding", "20111231", 0, "ClassOfStock=CommonClassA;", "60.0000"),
                     (A, "CommonStockSharesOutstanding", "20111231", 0, "ClassOfStock=CommonClassA;EquityComponents=CommonStock;", "59.0000"), (A, "LongTermDebtNoncurrent", "20111231", 0, None, "0.0000"),
                     (A, "PaymentsOfDividendsCommonStock", "20111231", 4, None, "12.0000"), (A, "PaymentsOfDividendsCommonStock", "20111231", 1, None, "3.0000"),
                     (C, "Assets", "20120331", 0, None, None)]                            # no guarantor, segment, other tag or 20-F


def test_c3_the_statements_are_kept_line_by_line_and_no_value_is_chosen(lake):
    """P1-5: every value of a line's tag, with its unit, date and taxonomy, whatever the order of the file."""
    assert run(Sec({FSDS: fsds()}), "--sets", "fsds", "--write") == 0
    got = {(r["adsh"], r["stmt"]): (json.loads(r["lines"]), json.loads(r["facts"])) for r in lake["research_sec_lines"]}
    assert set(got) == {(A, "BS"), (A, "CF"), (A, "EQ")}                                    # the equity of an annual report only
    assert got[A, "BS"][0] == [[1, "Assets", GAAP, "Total assets", 0, 0], [2, "LongTermDebtNoncurrent", GAAP, "Long-term debt", 0, 0],
                               [3, "OwnLoanLine", "own", "Loan of the founder", 1, 0], [4, "Goodwill", GAAP, "Goodwill", 0, 0]]
    end = "20111231"
    assert got[A, "BS"][1] == [["Assets", GAAP, "20101231", 0, "USD", None, "900.0000"], ["Assets", GAAP, end, 0, "USD", None, "1000.0000"], ["Goodwill", GAAP, end, 0, "EUR", None, "88.0000"],
                               ["Goodwill", GAAP, end, 0, "USD", None, "100.0000"], ["LongTermDebtNoncurrent", GAAP, end, 0, "USD", None, "0.0000"], ["OwnLoanLine", "own", end, 0, "USD", None, "6.0000"]]
    assert got[A, "CF"] == ([[1, "PaymentsOfDividendsCommonStock", GAAP, "Dividends paid", 0, 1]],
                            [["PaymentsOfDividendsCommonStock", GAAP, end, 1, "USD", None, "3.0000"], ["PaymentsOfDividendsCommonStock", GAAP, end, 4, "USD", None, "12.0000"]])
    # the opening and the closing count of the shares and what was issued between them, by component; no money that the registry does not name
    assert [v[0:1] + v[2:4] + v[5:] for v in got[A, "EQ"][1]] == [
        ["ProfitLoss", end, 4, "EquityComponents=RetainedEarnings;", "33.0000"], ["SharesOutstanding", "20101231", 0, "EquityComponents=CommonStock;", "50.0000"],
        ["SharesOutstanding", end, 0, "EquityComponents=CommonStock;", "60.0000"],
        ["StockIssuedDuringPeriodSharesNewIssues", end, 4, "ClassOfStock=CommonClassA;EquityComponents=CommonStock;", "10.0000"]]
    again = {}
    first = {(r["adsh"], r["stmt"]): (r["lines"], r["facts"]) for r in lake["research_sec_lines"]}
    lake.clear()
    assert run(Sec({FSDS: fsds(reversed=True)}), "--sets", "fsds", "--write") == 0
    again.update({(r["adsh"], r["stmt"]): (r["lines"], r["facts"]) for r in lake["research_sec_lines"]})
    assert again == first
    tags = {(r["tag"], r["version"]): (r["custom"], r["iord"], r["crdr"]) for r in lake["research_sec_tags"]}
    assert tags == {("Assets", GAAP): ("0", "I", "D"), ("Goodwill", GAAP): ("0", "I", "D"), ("LongTermDebtNoncurrent", GAAP): ("0", "I", "D"), ("OwnLoanLine", A): ("1", "I", "C")}
    assert json.loads(lake["research_sec_files"][0]["members"])["tag.txt"]["not_described"] == 5


@pytest.mark.parametrize("name,line,why", [("pre", 5, "a line twice in one report"), ("tag", 1, "a tag twice")])
def test_c3_a_key_is_there_once(lake, capsys, name, line, why):
    text = zipfile.ZipFile(io.BytesIO(fsds())).read(f"{name}.txt").decode()
    assert run(Sec({FSDS: fsds(**{name: text + text.split("\n")[line] + "\n"})}), "--sets", "fsds", "--write") == 1
    assert why in capsys.readouterr().out and "research_sec_files" not in lake
    if name == "pre":                                                                      # S6: the same place under another statement
        copied = text.split("\n")[5].replace("\tEQ\t", "\tCF\t").replace("\tBS\t", "\tCF\t")
        for same in (text.split("\n")[5].replace("\t7\t4\t", "\t07\t4\t"), text.split("\n")[5].replace("\t7\t4\t", "\t7\t004\t")):          # U1: 07 is 7
            assert same not in text and run(Sec({FSDS: fsds(pre=text + same + "\n")}), "--sets", "fsds", "--write") == 1 and why in capsys.readouterr().out
        assert copied not in text and run(Sec({FSDS: fsds(pre=text + copied + "\n")}), "--sets", "fsds", "--write") == 1 and why in capsys.readouterr().out


def numbers():
    return zipfile.ZipFile(io.BytesIO(fsds())).read("num.txt").decode()


def loaded(lake, **over):
    lake.clear()
    assert run(Sec({FSDS: fsds(**over)}), "--sets", "fsds", "--write") == 0
    return [(r["adsh"], r["tag"], r["ddate"], r["qtrs"], r["segments"], r["value"]) for r in lake["research_sec_facts"]], json.loads(lake["research_sec_files"][0]["members"])


def test_c3_a_key_with_two_values(lake, capsys):
    """1.1.0, from the run of 22 Dec 2026: four quarters have one. The same number is one; another one is kept beside it."""
    text = numbers()
    first = text.split("\n")[1]
    plain, _told = loaded(lake)
    for again in (first, first.replace("1000.0000", "1000.00"), first.replace("1000.0000", "1000")):
        got, told = loaded(lake, num=text + again + "\n")
        assert got == plain and (told["num.txt"]["values_twice_the_same"], told["num.txt"]["values_twice_and_different"]) == (1, 0)
    other = first.replace("\t0\tUSD", "\t00\tUSD").replace("1000.0000", "3210.0000")
    got, told = loaded(lake, num=text + other + "\n" + other + "\n")
    assert sorted(set(got) - set(plain)) == [(A, "Assets", "20111231", 0, None, "3210.0000")] and len(got) == len(plain) + 1
    assert (told["num.txt"]["values_twice_the_same"], told["num.txt"]["values_twice_and_different"]) == (1, 1)
    sheet = next(json.loads(r["facts"]) for r in lake["research_sec_lines"] if r["stmt"] == "BS")
    assert [f[6] for f in sheet if f[0] == "Assets" and f[2] == "20111231"] == ["1000.0000", "3210.0000"]            # beside the statement as well
    assert "values_twice_the_same 1, values_twice_and_different 1" in capsys.readouterr().out


@pytest.mark.parametrize("bad", ["1e3", "ABC", "NaN", "Infinity", "1,000.0000", "+1000.0000", "1000.", ".5", "1000.00000", "1" * 29, "1" * 25, "1" * 25 + ".5000", "-"])
def test_c3_a_value_is_a_documented_number(lake, capsys, bad):
    """W3: before two values are compared, in either order, and for a value that only a statement shows."""
    text = numbers()
    first, shown = text.split("\n")[1], next(r for r in text.split("\n") if "\tOwnLoanLine\t" in r)
    for num in (text.replace(first, first + "\n" + first.replace("1000.0000", bad)), text.replace(first, first.replace("1000.0000", bad) + "\n" + first), text.replace(shown, shown.replace("6.0000", bad))):
        lake.clear()
        assert num != text and run(Sec({FSDS: fsds(num=num)}), "--sets", "fsds", "--write") == 1
        assert "fsds 2012q1: NOT USED: a value that is no number as documented" in capsys.readouterr().out and "research_sec_files" not in lake


LOAN = 'InvestmentIdentifier=ZQ Loans,\tFirst Lien 9%\t\tDue 2031;'


def test_c3_a_field_in_quotation_marks(lake, capsys):
    """1.1.0: fifteen quarters have rows with a tab inside a name of `segments`; the SEC's writer puts such a field in quotation marks. Read in
    most of them: each can be read in one way only."""
    text = numbers()
    rows = text.split("\n")
    plain, _told = loaded(lake)
    cells = rows[1].split("\t")
    row = lambda **k: "\t".join(k.get(h, v) for h, v in zip(NUM, cells))  # noqa: E731
    got, told = loaded(lake, num=text + row(segments=f'"{LOAN}"') + "\n" + row(segments=f'"{LOAN}"', footnote='"the ""ZQ"" note\twith a tab"') + "\n")
    assert got == plain and told["num.txt"]["rows_with_a_quoted_field"] == 2 and told["num.txt"]["rows"] == len(rows)
    assert "rows_with_a_quoted_field 2" in capsys.readouterr().out
    got, told = loaded(lake, num=text + row(segments='"InvestmentIdentifier=ZQ; 9% = ""prime"" + 1%"') + "\n")              # a name may have any sign in it
    assert got == plain and told["num.txt"]["rows_with_a_quoted_field"] == 1
    got, told = loaded(lake, num=text + row(segments='"InvestmentIdentifier=ZQ Loans | First Lien;"') + "\n")             # marks round a name that has no tab any more
    assert got == plain and told["num.txt"]["rows_with_a_quoted_field"] == 1
    got, told = loaded(lake, num=text + row(coreg='"Zq\tGuarantor"', value="4321.0000") + "\n")                             # of another registrant, as before
    assert got == plain and told["num.txt"]["rows_with_a_quoted_field"] == 1
    share = next(r for r in rows if r.split("\t")[6] == "ClassOfStock=CommonClassA;")                  # the marks are the file's, not the name's
    got, told = loaded(lake, num=text.replace(share, share.replace("ClassOfStock=CommonClassA;", '"ClassOfStock=Common""A"";"')))
    assert [r[4] for r in got if r[5] == "60.0000" and r[4] and r[4].startswith("Class")] == ['ClassOfStock=Common"A";']
    got, told = loaded(lake, num=text.replace(rows[1], row(footnote='"so-called ""assets"", as of the end"')))          # in the footnote alone
    assert got == plain and told["num.txt"]["rows_with_a_quoted_field"] == 1
    for bad in (row(value="1\t000.0000"), row(value="\t1000.0000"), row(coreg="Zq\tGuarantor"), row(footnote="as of the end\tof the year"), row(segments=LOAN),          # W1: no marks, no reading
                rows[1] + rows[2], row(segments=f'"{LOAN}"') + rows[2], row(footnote="a") + "\t" + rows[2],                                # two rows in one
                row(footnote="as of the end") + "\n" + rows[2][1:], row(footnote="as of the end\nof the year"), row(footnote='"as of the end\nof the year"'), "\t".join(cells[:9]),   # W2
                row(segments=f'"{LOAN}'), row(segments=f'{LOAN}"'), row(segments=f'"{LOAN}" '), row(segments=f'"{LOAN[:30]}"{LOAN[30:]}"'), row(segments='ZqLoan=9" bar;'), row(segments=f'"{LOAN}"', footnote='so-called "assets"'), row(footnote='so-called "assets"'), row(footnote='"as of the end'),
                row(footnote='"as of the end\n' + rows[2] + '"'),                                                                           # a whole row inside a footnote of two lines
                row(value='"1\t000.0000"'), row(ddate='"2011\t1231"'), row(tag='"As\tsets"'), row(uom='"U\tSD"'), row(qtrs='"0\t0"'), row(adsh=f'"{A}\t"'), row(version='"us\tgaap"'),):
        lake.clear()
        assert run(Sec({FSDS: fsds(num=text.replace(rows[1], bad))}), "--sets", "fsds", "--write") == 1 and lake == {}, bad
        out = capsys.readouterr().out
        assert "a row of num.txt" in out or "num.txt has an accession number that is none" in out, (bad, out)


def test_c3_a_filing_that_sub_does_not_have(lake, capsys, monkeypatch):
    """1.1.0: one quarter has values of four filings that no row of sub names. Nobody says whose they are: they are left out and counted, lines and
    values apart; which filings they are stands in the private table alone."""
    monkeypatch.setattr(x, "MOST_LOST", 3)
    other = "0000900009-12-000009"
    text, lines = numbers(), zipfile.ZipFile(io.BytesIO(fsds())).read("pre.txt").decode()
    line, value = lines.split("\n")[1].replace(A, other) + "\n", text.split("\n")[1].replace(A, other) + "\n"
    plain, _told = loaded(lake)
    capsys.readouterr()
    got, told = loaded(lake, num=text + value * 2, pre=lines + line)
    out = capsys.readouterr().out
    assert got == plain and told["sub.txt"]["filings_it_does_not_have"] == {other: [1, 2]}
    assert "filings_it_does_not_have 1, their_lines 1, their_values 2" in out and other not in out
    got, told = loaded(lake, num=text + value)
    assert got == plain and told["sub.txt"]["filings_it_does_not_have"] == {other: [0, 1]} and "their_lines" not in capsys.readouterr().out
    for pre, num, why in ((lines + line * 2, text, "a line twice in one report"), (lines + line.replace("\t2\t", "\ttwo\t", 1), text, "a place or a number of quarters that is no whole number"),
                          (lines, text + value.replace("1000.0000", "ABC"), "a value that is no number"), (lines, text + value.replace("\t0\tUSD", "\tx\tUSD"), "that is no whole number")):
        lake.clear()
        assert run(Sec({FSDS: fsds(pre=pre, num=num)}), "--sets", "fsds", "--write") == 1 and why in capsys.readouterr().out and "research_sec_files" not in lake
    lake.clear()
    more = text + "".join(value.replace(other, f"000090000{n}-12-000009") for n in (8, 9))
    assert run(Sec({FSDS: fsds(num=more)}), "--sets", "fsds", "--write") == 1 and "2 filings that sub.txt does not have, beside 3" in capsys.readouterr().out and "research_sec_files" not in lake


def test_c3_the_unit_of_a_dividend_a_share_is_in_the_log(lake, capsys):
    """W4: a unit may be a company's own word: the log has four kinds, the private table has the words."""
    text = numbers()
    row = text.split("\n")[1].replace("Assets", "CommonStockDividendsPerShareDeclared").replace("1000.0000", "0.1000")
    own = [row.replace("USD", u) for u in ("USD/shares", "Zq900001Units", "Zq900002Units", "")]
    _got, told = loaded(lake, num=text + "\n".join([row, *own, row.replace("20111231", "20101231")]) + "\n")
    out = capsys.readouterr().out
    assert told["num.txt"]["dividends_a_share"] == {"": 1, "USD": 2, "USD/shares": 1, "Zq900001Units": 1, "Zq900002Units": 1} and "Units" not in out
    assert "dividends_a_share in USD 2, dividends_a_share in USD/shares 1, dividends_a_share in another unit 2, dividends_a_share in no unit 1" in out


@pytest.mark.parametrize("head,where", [(FORM, OLD), (FORM + ["AFF10B5ONE"], NEW)])
def test_c4_a_form_names_its_issuer_symbol_and_titles(lake, head, where):
    sec = Sec({where: form345(head)})
    assert run(sec, "--sets", "form345", "--write") == 0
    assert [u for u, _a in sec.asked] == ([OLD] if where == OLD else [OLD, NEW]) and {a for _u, a in sec.asked} == {"Zq Research zq@example.com"}
    one, two = lake["research_sec_symbols"]
    assert (one["cik"], one["symbol"], one["filed"], one["form"], json.loads(one["titles"])) == (900001, "zqa", "2012-02-29", "4", ["Class A Common Stock", "Class B Common Stock"])
    assert two["symbol"] is None and two["titles"] == "[]" and two["form"] == "3/A" and two["original"] == "2012-02-15" and two["owners"] == "[]"
    assert one["original"] is None and one["owners"] == "[910001,910002]" and one["owners_unclear"] == 0


@pytest.mark.parametrize("name,old,new,why", [
    ("sub", "\t10-K\t", "\t10-K \t", "a form with a space around it"), ("sub", "\t10-K\t", "\t10-k\t", "a form that is written another way"),
    ("sub", A, A + " ", "a adsh with a space around it"),
    ("pre", "\tBS\t", "\tBS \t", "a stmt with a space around it"), ("pre", "\tBS\t", "\tbs\t", "a statement that is written another way"),
    ("num", "\tUSD\t\t\t1000", "\tUSD\t\t \t1000", "a coreg with a space around it"), ("num", "\tAssets\t", "\tAssets \t", "a tag with a space around it"), ("sub", A, "x", "an accession number that is none")])
def test_c4_a_word_in_another_spelling_is_not_passed_over(lake, capsys, name, old, new, why):
    """Of the review of 954024ec: a space behind 10-K, and eight facts were one."""
    text = zipfile.ZipFile(io.BytesIO(fsds())).read(f"{name}.txt").decode()
    assert old in text and run(Sec({FSDS: fsds(**{name: text.replace(old, new, 1)})}), "--sets", "fsds", "--write") == 1
    assert why in capsys.readouterr().out and "research_sec_files" not in lake


def test_c4_what_a_form_leaves_unclear_is_kept_as_it_is(lake):
    """P1-6: an owner without a readable number is an owner; an original's date that no calendar has stays as filed."""
    form = {"ACCESSION_NUMBER": "0000900009-12-000003", "FILING_DATE": "01-MAR-2012", "DOCUMENT_TYPE": "4/A", "ISSUERCIK": "0000900003", "DATE_OF_ORIG_SUB": "31-FEB-2012"}
    owned = [{"ACCESSION_NUMBER": a, "RPTOWNERCIK": o} for a, o in (("0000900009-12-000003", "0000910001"), ("0000900009-12-000003", "91000I"))]
    assert run(Sec({OLD: form345(more=[form], owned=owned)}), "--sets", "form345", "--write") == 0
    got = lake["research_sec_symbols"][2]
    assert (got["owners"], got["owners_unclear"], got["original"], got["original_as_filed"]) == ('[910001,"91000I"]', 1, None, "31-FEB-2012")
    told = json.loads(lake["research_sec_files"][0]["members"])["SUBMISSION.tsv"]
    assert told["without_an_owner"] == 2


@pytest.mark.parametrize("member,column", [("sub.txt", "adsh"), ("num.txt", "adsh"), ("pre.txt", "adsh"), ("SUBMISSION.tsv", "ACCESSION_NUMBER"), ("REPORTINGOWNER.tsv", "ACCESSION_NUMBER"),
                                           ("NONDERIV_TRANS.tsv", "ACCESSION_NUMBER"), ("NONDERIV_HOLDING.tsv", "ACCESSION_NUMBER")])
def test_c4_every_row_belongs_to_a_filing_of_its_file(lake, capsys, member, column):
    """Of the review of fd97a7f0: without its first digit the number of one table matched nothing, and the file was recorded all the same."""
    kind, where, body = ("fsds", FSDS, fsds()) if member.endswith(".txt") else ("form345", OLD, form345())
    parts = {n: zipfile.ZipFile(io.BytesIO(body)).read(n).decode() for n in zipfile.ZipFile(io.BytesIO(body)).namelist()}
    head, first, *rest = parts[member].split("\n")
    was = first.split("\t")[head.split("\t").index(column)]
    for new, why in ((was[1:], "an accession number that is none"), (was.replace("-12-", "-13-"), "does not have" if member not in ("sub.txt", "SUBMISSION.tsv") else "does not have")):
        got = packed({**parts, member: "\n".join([head, first.replace(was, new, 1), *rest])})
        assert run(Sec({where: got}), "--sets", kind, "--write") == 1 and why in capsys.readouterr().out and "research_sec_files" not in lake


@pytest.mark.parametrize("head", [FORM + ["SOMETHING"], FORM[:-1], FORM[:-1] + ["REMARK"], FORM + ["AFF10B5ONE", "MORE"], [h for h in FORM if h != "ISSUERCIK"] + ["X"], FORM[:-1] + ["ISSUERCIK"]])
def test_c5_another_schema_stops_and_nothing_counts(lake, capsys, head):
    assert run(Sec({OLD: form345(head)}), "--sets", "form345", "--write") == 1
    assert "research_sec_files" not in lake and "neither of the two registered schemas" in capsys.readouterr().out


@pytest.mark.parametrize("how", ["short", "no length", "in parts", "gzip", "a broken member", "a row with a field too many", "a filing twice", "an empty member",
                                 "a broken member that is not read", "a member twice", "another column", "no tags"])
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
    elif how == "a broken member that is not read":                              # P1-4
        out = io.BytesIO(body)
        with zipfile.ZipFile(out, "a", zipfile.ZIP_STORED) as z:
            z.writestr("notes.htm", "plain words")
        got = out.getvalue().replace(b"plain words", b"other words")
    elif how == "a member twice":
        out = io.BytesIO(body)
        with zipfile.ZipFile(out, "a") as z:
            z.writestr("other/num.txt", "x")
        got = out.getvalue()
    elif how == "another column":
        got = fsds(tag=tab([h.replace("tlabel", "label") for h in TAG], [{"tag": "Assets", "version": GAAP}]))
    elif how == "no tags":
        got = packed({n: zipfile.ZipFile(io.BytesIO(body)).read(n) for n in ("sub.txt", "num.txt", "pre.txt")})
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
    assert "research_sec_files" not in lake and "NOT USED" in capsys.readouterr().out


def test_c6_the_first_quarter_of_2009_is_headings_only(lake, monkeypatch, capsys):
    """P1-1: as the SEC documents it. Another quarter without rows is not used, nor this one with some."""
    monkeypatch.setattr(x, "NO_ROWS", {("fsds", "2012q1")})
    heads = {n: "\t".join(x.FSDS_SCHEMA[f"{n}.txt"]) + "\n" for n in ("sub", "num", "pre", "tag")}
    assert run(Sec({FSDS: fsds()}), "--sets", "fsds", "--write") == 1 and "rows where the SEC documents none" in capsys.readouterr().out
    lake.clear()
    assert run(Sec({FSDS: fsds(**heads)}), "--sets", "fsds", "--write") == 0 and "no rows, as documented" in capsys.readouterr().out
    assert list(lake) == ["research_sec_files"] and run(Sec({}), "--sets", "fsds", "--write") == 0
    monkeypatch.undo()
    assert x.NO_ROWS == {("fsds", "2009q1")} and len(x.whole()) == 143


@pytest.mark.parametrize("code", [403, 429, 503])
def test_c7_a_refusal_ends_the_run(lake, monkeypatch, capsys, code):
    monkeypatch.setattr(x, "LAST", "2012q4")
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
    assert "another file than the one recorded" in capsys.readouterr().out and n == {t: len(rows) for t, rows in lake.items()}


@pytest.mark.parametrize("how,why", [("twice", "is recorded twice"), ("registry", "another registry or parser"), ("parser", "another registry or parser"), ("rows", "are not those that were recorded"),
                                     ("another set", "not that of its own load"), ("another quarter", "is no file of the registry"), ("another load", "not that of its own load"), ("moved rows", "are not those that were recorded"),
                                     ("503", "its text is not printed")])
def test_c8_what_is_recorded_is_proven_before_it_is_relied_on(lake, monkeypatch, capsys, how, why):
    """P1-3."""
    assert run(Sec({FSDS: fsds()}), "--sets", "fsds", "--write") == 0
    row = lake["research_sec_files"][0]
    if how == "twice":
        lake["research_sec_files"].append(dict(row))
    elif how == "registry":
        row["registry_sha256"] = "0" * 64
    elif how == "parser":
        row["parser_version"] = "0"
    elif how == "rows":
        lake["research_sec_facts"].append(dict(lake["research_sec_facts"][0]))
    elif how == "another set":                                                             # U3: a copy of the record under the other set's name
        lake["research_sec_files"].append({**row, "set_name": "form345"})
    elif how == "another quarter":
        lake["research_sec_files"].append({**row, "quarter": "2026q4"})
    elif how == "another load":
        row["load_id"] = row["load_id"].replace("fsds-2012q1", "fsds-2012q2")
    elif how == "moved rows":
        lake["research_sec_facts"][0]["quarter"] = "2012q2"
    else:
        def down(*a):
            raise RuntimeError("table check: 503")
        monkeypatch.setattr(cs, "table_present", down)
    n, sec = {t: len(rows) for t, rows in lake.items()}, Sec({FSDS: fsds()})
    assert run(sec, "--write") == 1 and why in capsys.readouterr().out and sec.asked == [] and n == {t: len(rows) for t, rows in lake.items()}


def test_c9_a_missing_quarter_is_not_silence_and_the_limit_goes_on_next_time(lake, capsys):
    assert run(Sec({}), "--sets", "fsds", "--write") == 1 and "fsds 2012q1: not there" in capsys.readouterr().out
    sec = Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk()})
    assert run(sec, "--limit", "1", "--write") == 0 and "the next run goes on" in capsys.readouterr().out and len(lake["research_sec_files"]) == 1
    assert run(sec, "--limit", "1", "--write") == 0 and [r["set_name"] for r in lake["research_sec_files"]] == ["fsds", "form345"]
    lake.clear()
    assert run(Sec({OLD: form345()}), "--limit", "1", "--write") == 1 and lake == {}                      # the limit is no excuse for the missing one
    assert run(Sec({OLD: form345()}), "--write") == 1 and [r["set_name"] for r in lake["research_sec_files"]] == ["form345"]        # the others go on
    assert "2 not used; fsds 2012q1: not there; the bulk file waits for 1 of 2" in capsys.readouterr().out


def history(cik, rows, files=(), own=True, **over):
    keys = ("accessionNumber", "filingDate", "reportDate", "acceptanceDateTime", "form", "fileNumber", "primaryDocument")
    lists = {**{k: [r[i] for r in rows] for i, k in enumerate(keys)}, **over}
    return json.dumps({"cik": str(cik), "name": "ZQ NOW INC", "tickers": ["ZQNOW"], "filings": {"recent": lists, "files": [{"name": f, "filingCount": n} for f, n in files]}} if own else lists)


def line(adsh, day, form, number="001-1", document="d.htm"):
    return adsh, day, "", f"{day}T21:40:11.000Z", form, number, document


OF_ONE = [line("0000900009-12-000001", "2012-02-29", "4", ""), line("0000900001-11-000001", "2011-05-02", "8-K"), line("0000900001-11-000002", "2011-05-03", "S-8"),
          line("0000900077-15-000001", "2015-06-01", "25-NSE")]
OLDER = [line("0000900001-08-000009", "2008-11-03", "8-A12B"), line("0000900001-08-000001", "2008-09-30", "10-Q")]
PART = "CIK0000900001-submissions-001.json"


def bulk(**over):
    members = {"CIK0000900001.json": history(900001, OF_ONE, [(PART, 2)]), PART: history(900001, OLDER, own=False), "CIK0000900003.json": history(900003, []),
               "CIK0000999997.json": history(999997, [line("0000999997-12-000001", "2012-05-01", "4")]),                             # a person
               "CIK0000999998.json": history(999998, [line("0000999998-07-000001", "2007-05-01", "10-K"), line("0000999998-12-000001", "2012-05-01", "4")]),
               "CIK0000999996.json": history(999996, [line("0000999996-12-000001", "2012-05-03", "8-K/A")]),                         # S1: only an 8-K
               "CIK0000999999.json": history(999999, [line("0000999999-12-000001", "2012-05-01", "8-K"), line("0000999999-12-000002", "2012-05-02", "8-A12B")]), "note.txt": "x"}
    members.update(over)
    return packed({k: v for k, v in members.items() if v is not None})


def test_c12_the_filing_histories_once_and_after_every_quarter(lake, capsys):
    sec = Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk()})
    for sets in ("submissions", "fsds,submissions"):                                        # P1-2: one quarterly file is not all of them
        assert run(sec, "--sets", sets, "--write") == 1 and "of 2 quarterly files" in capsys.readouterr().out and x.BULK not in {u for u, _a in sec.asked}
    assert run(sec, "--write") == 0
    got = [(r["adsh"], r["cik"], r["form"], r["filed"], r["accepted"], r["file_number"], r["named_by"]) for r in lake["research_sec_accessions"]]
    assert got.pop(-3)[1:3] == (999996, "8-K/A")
    assert got == [("0000900009-12-000001", 900001, "4", "2012-02-29", "2012-02-29T21:40:11.000Z", None, "sets"), ("0000900001-11-000001", 900001, "8-K", "2011-05-02", "2011-05-02T21:40:11.000Z", "001-1", "sets"),
                   ("0000900077-15-000001", 900001, "25-NSE", "2015-06-01", "2015-06-01T21:40:11.000Z", "001-1", "sets"), ("0000900001-08-000009", 900001, "8-A12B", "2008-11-03", "2008-11-03T21:40:11.000Z", "001-1", "sets"),
                   ("0000999999-12-000001", 999999, "8-K", "2012-05-01", "2012-05-01T21:40:11.000Z", "001-1", "history"), ("0000999999-12-000002", 999999, "8-A12B", "2012-05-02", "2012-05-02T21:40:11.000Z", "001-1", "history")]
    row = lake["research_sec_files"][-1]
    told = json.loads(row["members"])["submissions"]
    assert (row["set_name"], row["quarter"], told["issuers_asked"], told["issuers_absent"], told["issuers_with_a_form"], told["others_kept"], told["members"], told["other_members"]) == ("submissions", "once", 3, 1, 1, 2, 8, 1)
    # 1.2.0: each named issuer has one of four words, and they add up
    assert sorted((r["cik"], r["status"], r["cause"], r["named_by"]) for r in lake["research_sec_histories"]) == [
        (900001, "whole_with_forms", None, "sets"), (900002, "absent", None, "sets"), (900003, "whole_without_a_form", None, "sets")]
    assert (told["filers"], told["quarantined"], told["issuers_quarantined"], told["issuers_without_a_form"], told["scan"]) == (6, 0, 0, 1, "whole") and json.loads(row["kept"]) == {"research_sec_accessions": 7, "research_sec_histories": 3}
    assert told["issuers_sha256"] == hashlib.sha256(b"900001\n900002\n900003").hexdigest() and len(told["quarterly_sha256"]) == 64
    n = len(sec.asked)
    assert run(sec, "--sets", "submissions", "--write", "--again") == 0 and len(sec.asked) == n                 # the first one stays the one that counts
    assert "ZQNOW" not in json.dumps(lake)
    good = row["members"]
    for key in ("quarterly_sha256", "issuers_sha256"):                                      # S3
        row["members"] = good.replace(told[key], "0" * 64)
        assert run(sec, "--write") == 1 and "for other quarterly files or other issuers" in capsys.readouterr().out
    row["members"] = good
    assert run(sec, "--write") == 0
    lake["research_sec_symbols"][0]["cik"] = 900009
    assert run(sec, "--write") == 1 and "or other issuers" in capsys.readouterr().out


def test_c12_what_an_8k_is_about_and_nothing_that_depends_on_it(lake, capsys):
    """1.1.0: the items of an 8-K, 2.02 for the release of results, and the day it reports, for the study of results. As printed or not at all."""
    rows = [line("0000999999-12-000001", "2012-05-01", "8-K"), line("0000999999-12-000002", "2012-05-02", "8-A12B"), line("0000999999-12-000003", "2012-05-03", "8-K/A"),
            line("0000999999-12-000004", "2012-05-04", "8-K")]
    days = ["2012-04-30", "", "2012-05-02", None]
    told = lambda **over: bulk(**{"CIK0000999999.json": history(999999, rows, **over)})  # noqa: E731

    def kept(file):
        lake.clear()
        assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: file}), "--write") == 0
        note = json.loads(lake["research_sec_files"][-1]["members"])["submissions"]
        return ([(r["items"], r["report_date"]) for r in lake["research_sec_accessions"] if r["cik"] == 999999],
                [note[k] for k in ("eight_k", "eight_k_a", "eight_k_results", "eight_k_without_items", "eight_k_without_report_date")])
    items = ["2.02,9.01", "", "9.01,12.02", None]
    # 1.2.0: the 8-K apart from the 8-K/A, and those without a day of report
    assert kept(told(items=items, reportDate=days)) == ([("2.02,9.01", "2012-04-30"), (None, None), ("9.01,12.02", "2012-05-02"), (None, None)], [3, 2, 1, 3, 3])
    assert "eight_k 3, eight_k_a 2, eight_k_results 1, eight_k_without_items 3, eight_k_without_report_date 3" in capsys.readouterr().out
    # not there, of another length, no list, or something else in it: NULL, and the file is as good as before
    assert kept(told(items=["2.02,9.01", "", 7, ["2.02"]], reportDate=days)) == ([("2.02,9.01", "2012-04-30"), (None, None), (None, "2012-05-02"), (None, None)], [3, 2, 1, 4, 3])      # the good cells stay
    for bad in (["2.02"], "2.02", [2.02, "", "", ""], {"a": 1}, None):
        assert kept(told(items=bad, reportDate=days))[0] == [(None, "2012-04-30"), (None, None), (None, "2012-05-02"), (None, None)], bad
    assert kept(told(items=items, reportDate=5))[0][0] == ("2.02,9.01", None) and kept(told(items=items))[1] == [3, 2, 1, 3, 5]


def test_c12_nothing_outside_the_registry_is_asked(lake, capsys):
    sec = Sec({})
    assert x.main(["--to", "2026q4", "--write"], session=object(), opener=sec, now_fn=lambda: NOW, sleep=lambda s: None) == 1
    assert "the registry ends with 2012q1" in capsys.readouterr().out and sec.asked == []


def test_c12_a_quarter_that_fails_now_keeps_the_bulk_file_out(lake, capsys):
    """S4: --again finds another file for a recorded quarter: nothing is bound to it in that run."""
    sec = Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk()})
    assert run(sec, "--sets", "fsds,form345", "--write") == 0
    sec.files[FSDS] = fsds(reversed=True)
    assert run(sec, "--write", "--again") == 1 and "waits until every quarterly file passes" in capsys.readouterr().out
    assert x.BULK not in {u for u, _a in sec.asked} and "research_sec_accessions" not in lake


def test_c12_a_bulk_file_without_a_form_of_a_named_issuer_is_not_used(lake, capsys):
    """S5."""
    empty = {n: None for n in ("CIK0000900001.json", PART, "CIK0000900003.json")}
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**empty)}), "--write") == 1 and "no form of an issuer" in capsys.readouterr().out
    assert [r["set_name"] for r in lake["research_sec_files"]] == ["fsds", "form345"]


def test_c12_a_dry_run_of_everything_knows_the_issuers_it_has_just_read(lake, capsys):
    sec = Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk()})
    assert run(sec) == 0 and lake == {} and ("accessions 7, histories 3, filers 6, quarantined 0, issuers_asked 3, issuers_absent 1, issuers_quarantined 0, issuers_without_a_form 1, "
                                             "issuers_with_a_form 1, others_kept 2") in capsys.readouterr().out


@pytest.mark.parametrize("over,why", [
    ({PART: None}, "without one of its parts, or with another 1"), ({"CIK0000900001.json": history(900001, OF_ONE)}, "without one of its parts, or with another 1"),
    ({"CIK0000900001.json": history(900002, OF_ONE, [(PART, 2)])}, "under another filer's number 1"), ({"CIK0000900003.json": history(900003, OF_ONE + OF_ONE[:1])}, "an accession twice 1"),
    ({"CIK0000900003.json": history(900003, OF_ONE, form=["4"])}, "lists of different length 1"), ({PART: history(900001, [], own=False)}, "another number of filings than it says 1"),
    ({"CIK0000999997.json": history(999997, [line("0000999997-12-000001", "2012-05-01", "4")], [("CIK0000999997-submissions-001.json", 1)])}, "without one of its parts, or with another 1"),    # S2: a person's
    ({"CIK0000900001.json": history(900001, OF_ONE, [(PART, 2), (PART, 2)])}, "a part named twice 1"),
    ({"CIK0000900003.json": history(900003, OF_ONE[:1], form={"10-K": 0})}, "lists that are none 1"), ({"CIK0000900003.json": history(900003, OF_ONE[:1], form="4")}, "lists that are none 1"),      # U2
    ({"CIK0000900003.json": history(900003, OF_ONE[:1], form=[4])}, "lists that are none 1"), ({"CIK0000900003.json": history(900003, OF_ONE[:1], form=[""])}, "without its accession or its form 1"),
    ({"CIK0000900003.json": history(900003, OF_ONE[:1], form=["4 "])}, "without its accession or its form 1"),
    ({"CIK0000900003.json": history(900003, OF_ONE[:1], form=[" "])}, "without its accession or its form 1"),
    *(({"CIK0000900003.json": history(900003, OF_ONE[:1]).replace('"files": []', f'"files": {v}')}, "lists that are none 1") for v in ("null", "{}", "false", "0", '""')),
    ({"CIK0000900003.json": history(900003, OF_ONE[:1]).replace(', "files": []', "")}, "not readable 1"), ({"CIK0000900003.json": history(900003, OF_ONE[:1], form=["10-k"])}, "a form that is written another way 1"),
    ({"CIK0000900003.json": history(900003, OF_ONE[:1], accessionNumber=["x"])}, "without its accession or its form 1"),
    ({"CIK0000900001.json": history(900001, OF_ONE, [(PART, 2.0)])}, "a number that is not whole 1"), ({"CIK0000900003.json": history(900003, []).replace('"900003"', "900003.5")}, "a number that is not whole 1"),
    ({"CIK0000900003.json": history(900003, OF_ONE[:1], acceptanceDateTime=[None])}, "a kept form without an acceptance time 1"),
    ({"CIK0000900003.json": history(900003, [line("0000900003-12-000001", "2012-02-31", "10-K")]), "CIK0000999999.json": "{8-A12B \"8-A12B"}, "not readable 2"),
])
def test_c13_a_filing_history_is_whole_or_the_file_is_not_used(lake, capsys, over, why):
    """P1-4: what a history says of itself is counted before anything is left out of it. 1.2.0: three of these ways leave one filer out
    and no longer the file - where they are few (test_c15); one of six filers is not few, so here the file still falls."""
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**over)}), "--write") == 1
    assert [r["set_name"] for r in lake["research_sec_files"]] == ["fsds", "form345"] and why in capsys.readouterr().out
    lake.clear()
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**over)})) == 1 and why in capsys.readouterr().out          # and so says a run that writes nothing


QUARANTINE = [({"CIK0000999999.json": history(999999, [line("0000999999-12-000001", "2012-05-01", "8-K")], [("CIK0000999999-submissions-001.json", 1)])}, x.OUT_OF_STEP[0], 999999),
              ({"CIK0000900003.json": history(900003, [], [(PART.replace("900001", "900003"), 3)]), PART.replace("900001", "900003"): history(900003, OLDER, own=False)}, x.OUT_OF_STEP[1], 900003),
              ({"CIK0000900003.json": history(900003, OF_ONE + OF_ONE[:1])}, x.OUT_OF_STEP[2], 900003)]


@pytest.mark.parametrize("over,cause,cik", QUARANTINE)
@pytest.mark.parametrize("write", [True, False])
def test_c15_a_filer_whose_history_is_out_of_step_is_left_out_and_said(lake, capsys, monkeypatch, over, cause, cik, write):
    """1.2.0, ChatGPT's ruling of 22 Dec 2026 on run 51156933522: the filer and not the file, for the three ways that were seen."""
    monkeypatch.setattr(x, "MOST_BROKEN", 6)                                                # one of the six filers of this file
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**over)}), *(["--write"] if write else [])) == 0
    out = capsys.readouterr().out
    named = cik == 900003
    assert f"quarantined 1 ({cause} 1), issuers_asked 3, issuers_absent 1, issuers_quarantined {int(named)}, issuers_without_a_form {int(not named)}, issuers_with_a_form 1" in out and "scan whole" in out
    assert f"forms345_without_a_history 0, their_amendments {int(named)}" in out               # the amended form 3 of the issuer that has no history now
    if write:
        left = [(r["cik"], r["status"], r["cause"], r["named_by"]) for r in lake["research_sec_histories"] if r["status"] == "quarantined"]
        assert left == [(cik, "quarantined", cause, "sets" if named else "history")] and not [r for r in lake["research_sec_accessions"] if r["cik"] == cik]
        note = json.loads(lake["research_sec_files"][-1]["members"])["submissions"]
        assert note["issuers_asked"] == note["issuers_absent"] + note["issuers_quarantined"] + note["issuers_without_a_form"] + note["issuers_with_a_form"] == 3
        assert len({r["load_id"] for r in lake["research_sec_histories"]} | {lake["research_sec_files"][-1]["load_id"]}) == 1        # the list belongs to this file and this load
        assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**over)}), "--write") == 0                                        # and is counted again before it is relied on
    else:
        assert lake == {}


def test_c15_more_than_a_few_and_the_file_is_not_used(lake, capsys, monkeypatch):
    two = {**QUARANTINE[0][0], **QUARANTINE[2][0]}
    for most, rc in ((6, 1), (4, 1), (3, 0), (5000, 1)):                                     # of the six filers, not of the rows that were read
        lake.clear()
        monkeypatch.setattr(x, "MOST_BROKEN", most)
        assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**two)}), "--write") == rc
        out = capsys.readouterr().out
        assert ("research_sec_histories" in lake and lake["research_sec_files"][-1]["set_name"] == "submissions") == (rc == 0)
        if rc:                                                                              # refused, and its counts are in the log all the same
            assert f"NOT USED: more than one filer in {most} has a history that is out of step with itself, filers 6, quarantined 2 (" in out and "issuers_asked 3" in out
            assert [ln.endswith(", scan whole") for ln in out.splitlines() if "submissions once: NOT USED:" in ln] == [True]            # the line of the file itself is whole
            assert [r["set_name"] for r in lake["research_sec_files"]] == ["fsds", "form345"]


def test_c15_anything_else_still_refuses_the_file_and_every_part_is_checked_first(lake, capsys, monkeypatch):
    monkeypatch.setattr(x, "MOST_BROKEN", 1)                                                # every filer may be left out: only the cause decides
    other = "CIK0000900001-submissions-002.json"
    cases = [({"CIK0000900003.json": history(900003, OF_ONE, form=["4"])}, "lists of different length 1"),
             ({"CIK0000900001.json": history(900002, OF_ONE, [(PART, 2)])}, "under another filer's number 1"),
             # a part is missing, and the one that is there is no list of filings: the history cannot be read, whatever else it lacks
             ({"CIK0000900001.json": history(900001, OF_ONE, [(PART, 2), (other, 1)]), PART: history(900001, OLDER, own=False, form=["8-A12B"])}, "lists of different length 1"),
             ({"CIK0000900001.json": history(900001, OF_ONE, [(PART, 2), (other, 1)]), PART: history(900001, OLDER, own=False, acceptanceDateTime=[None, None])}, "a kept form without an acceptance time 1")]
    for over, why in cases:
        lake.clear()
        assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**over)}), "--write") == 1
        out = capsys.readouterr().out
        assert f"NOT USED: filing histories that cannot be read: {why}, filers 6, quarantined 0" in out and "research_sec_files" in lake and len(lake["research_sec_files"]) == 2, why
    # two of the three ways at once: the filer is counted once, by the first of them
    both = {"CIK0000900003.json": history(900003, OF_ONE + OF_ONE[:1], [("CIK0000900003-submissions-001.json", 1)])}
    lake.clear()
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**both)}), "--write") == 0 and f"quarantined 1 ({x.OUT_OF_STEP[0]} 1)" in capsys.readouterr().out
    third = {"CIK0000900001.json": history(900001, OF_ONE, [(PART, 5), (other, 1)]), "CIK0000900003.json": history(900003, OF_ONE[:2])}       # a part is missing, and the other has two filings for five
    lake.clear()
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**third)}), "--write") == 0 and f"quarantined 1 ({x.OUT_OF_STEP[0]} 1)" in capsys.readouterr().out


def test_c15_one_filer_in_five_thousand(lake, capsys):
    """ChatGPT on 0600089e, with the limit as it is: a part that is really missing, of 5,000 filers and of 4,999."""
    lost = {"CIK0000999999.json": history(999999, [line("0000999999-12-000001", "2012-05-01", "8-K")], [("CIK0000999999-submissions-001.json", 1)])}
    more = lambda n: {f"CIK{1000000 + k:010d}.json": history(1000000 + k, []) for k in range(n)}  # noqa: E731
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**lost, **more(4994))})) == 0 and "filers 5000, quarantined 1 (" in capsys.readouterr().out
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**lost, **more(4993))})) == 1
    assert "NOT USED: more than one filer in 5000 has a history that is out of step with itself, filers 4999, quarantined 1 (" in capsys.readouterr().out


TWICE = history(900003, OF_ONE[:1])


@pytest.mark.parametrize("over,why", [
    ({"CIK0000900003.json": history(900003, [], [(None, 1)])}, "a part under a name that is not its filer's 1"),
    ({"CIK0000900003.json": history(900003, [], [(7, 1)])}, "a part under a name that is not its filer's 1"),
    ({"CIK0000900003.json": history(900003, [], [("CIK0000900003-submissions-1.json", 1)])}, "a part under a name that is not its filer's 1"),
    ({"CIK0000900003.json": history(900003, [], [(PART, 2)])}, "a part under a name that is not its filer's 1"),                                   # the part of another filer
    ({"CIK0000900003.json": history(900003, []).replace('"files": []', '"files": ["CIK0000900003-submissions-001.json"]')}, "a part under a name that is not its filer's 1"),
    ({"CIK0000900003.json": TWICE.replace('"cik": "900003"', '"cik": "900003", "cik": "900003"')}, "a key twice 1"),
    ({"CIK0000900003.json": TWICE.replace('"filingDate": [', '"filingDate": ["2012-02-28"], "filingDate": [')}, "a key twice 1"),
    ({"CIK0000900001.json": history(900001, OF_ONE, [(PART, 2)]), PART: history(900001, OLDER, own=False).replace('"form": [', '"form": [], "form": [')}, "a key twice 1"),
])
def test_c15_a_history_that_is_not_one_is_no_case_for_leaving_a_filer_out(lake, capsys, monkeypatch, over, why):
    """ChatGPT on 0600089e, P1-1: a part without a name of its filer's own, and a key that is there twice, refuse the file - however many filers may be left out."""
    monkeypatch.setattr(x, "MOST_BROKEN", 1)
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**over)}), "--write") == 1
    out = capsys.readouterr().out
    assert f"NOT USED: filing histories that cannot be read: {why}, filers 6, quarantined 0" in out and [r["set_name"] for r in lake["research_sec_files"]] == ["fsds", "form345"]


def test_c15_another_spelling_of_a_history_or_a_part_never_reads_as_a_missing_part(lake, capsys):
    """ChatGPT on 3685c838, with exactly 5,000 filers: one history names a part, and the part that is there is no JSON. Under its right name the
    history cannot be read; under 'cik...' or ' CIK...' it would have been a part that is missing, and the filer one that may be left out."""
    more = {f"CIK{1000000 + k:010d}.json": history(1000000 + k, []) for k in range(4994)}
    part = "CIK0000999999-submissions-001.json"
    main = {"CIK0000999999.json": history(999999, [line("0000999999-12-000001", "2012-05-01", "8-K")], [(part, 1)])}
    for name, why in ((part, "filing histories that cannot be read: not readable 1, filers 5000"), ("cik0000999999-submissions-001.json", "a filing history under a name of another kind"),
                      (" " + part, "a filing history under a name of another kind"), (part.replace("-001", "-00\uff11"), "a filing history under a name of another kind")):
        assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**main, **more, **{name: "{not json"})})) == 1
        assert f"submissions once: NOT USED: {why}" in capsys.readouterr().out, name
    # the history itself under another spelling: it is not an issuer that the file does not have
    lower = {"CIK0000900003.json": None, "cik0000900003.json": history(900003, [])}
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**lower)})) == 1 and "a filing history under a name of another kind, filers 0" in capsys.readouterr().out
    assert [x.like_a_history(n) for n in ("note.txt", "README", "cik1.json", " CIK0000900001.json", "CIK0000900001.JSON", "other.json", "\uff23\uff29\uff2b0000900001.json", "Cik.txt", "\uff23\uff29\uff2b0000900001.txt", " cik0000900001.dat", "\tCIK0000900001")] == [False, False] + [True] * 9
    assert x.HISTORY.fullmatch("CIK0000900001.json") and not x.HISTORY.fullmatch("CIK000090000\u0661.json") and not x.HISTORY.fullmatch("CIK0000900001-submissions-00\u0661.json")


def test_c15_a_bulk_file_without_a_filing_says_its_counts(lake, capsys):
    """ChatGPT on 3685c838, P2: the scan was whole and found no row."""
    none = {n: history(int(n[3:13]), []) for n in ("CIK0000900001.json", "CIK0000900003.json", "CIK0000999996.json", "CIK0000999997.json", "CIK0000999998.json", "CIK0000999999.json")}
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**none, **{PART: None})})) == 1
    out = capsys.readouterr().out
    assert "submissions once: NOT USED: a member without rows, filers 6, quarantined 0, issuers_asked 3, issuers_absent 1, issuers_quarantined 0, issuers_without_a_form 2" in out and "scan whole" in out


@pytest.mark.parametrize("name", ["CIK0000900001-submissions-1.json", "CIK900001.json", "CIK0000900001-submissions-001.JSON", "CIK0000900001.json.bak", "other.json"])
def test_c15_a_history_under_a_name_of_another_kind_refuses_the_file(lake, capsys, monkeypatch, name):
    """P1-1 and P2: such a member may be the part that a history lacks. The refusal has its counts, as far as they went."""
    monkeypatch.setattr(x, "MOST_BROKEN", 1)
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**{PART: None, name: "{not json"})})) == 1
    out = capsys.readouterr().out
    assert "submissions once: NOT USED: a filing history under a name of another kind, filers 0, quarantined 0, issuers_asked 3" in out and "scan partial" in out


def test_c15_the_refusal_for_no_form_of_a_named_issuer_has_its_counts(lake, capsys):
    """P2: the scan was whole, and it says so."""
    empty = {n: None for n in ("CIK0000900001.json", PART, "CIK0000900003.json")}
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**empty)})) == 1
    assert "NOT USED: no form of an issuer that the quarterly sets name, filers 4, quarantined 0, issuers_asked 3, issuers_absent 3" in capsys.readouterr().out.replace("\n", " ")


@pytest.mark.parametrize("how", ["swap", "another", "cause", "twice", "one_less", "status", "by"])
def test_c15_the_recorded_words_are_proven_before_they_are_relied_on(lake, capsys, monkeypatch, how):
    """ChatGPT on 0600089e, P1-2: the words on the issuers' histories are bound to the load by a digest, each issuer once, the named ones all and no other."""
    monkeypatch.setattr(x, "MOST_BROKEN", 6)
    sec = Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**QUARANTINE[0][0])})                # 999999 is left out; 900001 whole, 900002 absent, 900003 whole without a form
    assert run(sec, "--write") == 0 and run(sec, "--write") == 0
    rows = {r["cik"]: r for r in lake["research_sec_histories"]}
    assert len(json.loads(lake["research_sec_files"][-1]["members"])["submissions"]["histories_sha256"]) == 64 and set(rows) == {900001, 900002, 900003, 999999}
    if how == "swap":
        rows[900001]["status"], rows[900002]["status"] = rows[900002]["status"], rows[900001]["status"]
    elif how == "another":
        rows[900002]["cik"] = 900003                                                        # one issuer's number in place of another's that is there already
    elif how == "cause":
        rows[999999]["cause"] = x.OUT_OF_STEP[2]
    elif how == "twice":
        rows[999999]["cik"] = 900001
    elif how == "one_less":
        rows[900002]["named_by"] = "history"
    elif how == "by":
        rows[999999]["named_by"] = "another word"                                           # the named issuers are the same; the row is not
    else:
        rows[900003]["status"] = "whole_with_forms"
    capsys.readouterr()
    assert run(sec, "--write") == 1 and "the recorded words on the issuers' histories are not those of the bulk file's load" in capsys.readouterr().out


def test_c15_the_four_words_of_a_named_issuer(lake, capsys):
    """absent, quarantined, whole without a kept form since the first day, whole with one: each named issuer has one, and its forms 3, 4 and 5 are counted where
    nothing says when they were accepted."""
    def words(**over):
        lake.clear()
        assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk(**over)}), "--write") == 0
        return {r["cik"]: r["status"] for r in lake["research_sec_histories"]}, capsys.readouterr().out
    got, out = words(**{"CIK0000900003.json": history(900003, OLDER[1:])})                  # a 10-Q of September 2008: before the first day
    assert got == {900001: "whole_with_forms", 900002: "absent", 900003: "whole_without_a_form"} and "forms345_without_a_history 0, their_amendments 0" in out
    got, out = words(**{"CIK0000900003.json": history(900003, OLDER[:1])})                  # a listing form of November 2008
    assert got[900003] == "whole_with_forms" and "issuers_without_a_form 0, issuers_with_a_form 2" in out
    got, out = words(**{"CIK0000900003.json": None})                                        # the issuer of the amended form 3 has no history in the file
    assert got == {900001: "whole_with_forms", 900002: "absent", 900003: "absent"} and "issuers_absent 2" in out and "forms345_without_a_history 0, their_amendments 1" in out


def test_c15_a_scan_that_is_cut_short_says_so(lake, capsys, monkeypatch):
    read = x.zipfile.ZipFile.read

    def cut(self, name, *a, **k):
        if getattr(name, "filename", name).endswith("CIK0000999998.json"):
            raise x.zlib.error("cut")
        return read(self, name, *a, **k)
    monkeypatch.setattr(x.zipfile.ZipFile, "read", cut)
    assert run(Sec({FSDS: fsds(), OLD: form345(), x.BULK: bulk()})) == 1
    out = capsys.readouterr().out
    assert "submissions once: NOT USED: the scan of the filing histories was cut short (error), filers 6, quarantined 0" in out and "scan partial" in out and "scan whole" not in out


def test_c15_a_value_has_24_digits_before_the_point():
    for good in ("1" * 24, "-" + "9" * 24 + ".9999", "0", "1000.0000"):
        assert x.VALUE.fullmatch(good), good
    for bad in ("1" * 25, "1" * 24 + ".12345", "1" * 28):
        assert not x.VALUE.fullmatch(bad), bad


@pytest.mark.parametrize("row,why", [({"value": "1e5"}, "a value that is no NUMERIC"), ({"qtrs": "4"}, "a qtrs that is no INTEGER"), ({"tag": ""}, "a row without its tag"), ({"other": 1}, "has no field other"),
                                     ({"version": None}, "a row without its version")])
def test_c13_a_row_is_checked_with_and_without_writing(row, why):
    good = {"load_id": "l", "quarter": "2012q1", "adsh": A, "tag": "Assets", "version": GAAP, "ddate": "20111231", "qtrs": 0, "uom": "USD", "segments": None, "value": "-1.0000"}
    store = x.Store(None, "p", "d", "US", False, "")
    store.load("research_sec_facts", [good])
    with pytest.raises(x.Stop, match=why):
        store.load("research_sec_facts", [{**good, **row}])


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
    assert (x.__version__, x.PARSER, x.MOST_BROKEN, len(x.OUT_OF_STEP)) == ("1.2.0", "3", 5000, 3)
    assert '("research_sec_sets", "%s", "research SEC data sets")' % x.__version__ in (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_research_sec_sets.py \\") == ci.count("tests/test_published_rules_coverage_registry.py \\") == 1
    reg = (ROOT / "config" / "research_published_rules_coverage_v1.json").read_bytes()
    assert hashlib.sha256(reg).hexdigest() == "9564e584459507c1b13b93ff73bb44c263fd974f2b8bf44a90f038d8ec9417c6"       # frozen on 22 Dec 2026
