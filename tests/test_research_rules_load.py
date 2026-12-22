"""scripts/research_rules_load.py 1.0.0 - from the rows of the SEC tables to filings and forms, on invented companies."""
import datetime as dt
import json
import sys
from decimal import Decimal as N
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "scripts")]

import research_rules_facts as rf  # noqa: E402
import research_rules_load as x  # noqa: E402

D = dt.date
DAYS = [d for d in (D(2012, 1, 2) + dt.timedelta(days=n) for n in range(300)) if d.weekday() < 5]
G = "us-gaap/2011"


def filing(adsh="a1", form="10-K", period="20111231", filed="2012-02-28", accepted="2012-02-28 17:31:00.0", cik=900001, sic=3674, nciks=1):
    return {"adsh": adsh, "form": form, "period": period, "filed": filed, "accepted": accepted, "cik": cik, "sic": sic, "nciks": nciks}


def value(tag="Assets", v="1000", adsh="a1", uom="USD", qtrs=0, version=G, segments=None):
    return {"adsh": adsh, "tag": tag, "version": version, "ddate": "20111231", "qtrs": qtrs, "uom": uom, "segments": segments, "value": v}


def printed(lines, facts, adsh="a1", stmt="BS", **k):
    return {"adsh": adsh, "stmt": stmt, "report": 2, "lines_n": len(lines), "facts_n": len(facts), "lines": json.dumps(lines), "facts": json.dumps(facts), **k}


def test_l1_a_filing_with_what_it_states():
    line = [[1, "AssetsAbstract", G, "ASSETS", 0, 0], [2, "Assets", G, "Total", 0, 0], [3, "OwnThing", "own", "Own", 0, 0], [4, "OwnHead", "own", "Head", 0, 0], [5, "CommonStockSharesAuthorized", G, "Authorized", 1, 0]]
    state = printed(line, [["Assets", G, "20111231", 0, "USD", None, "1000.50"], ["OwnThing", "own", "20111231", 0, "USD", None, None]])
    heads = x.headings([{"tag": "AssetsAbstract", "version": G, "abstract": "1"}, {"tag": "OwnHead", "version": "a1", "abstract": 1}, {"tag": "Assets", "version": G, "abstract": "0"}, {"tag": "OwnThing", "version": "a2", "abstract": None}])
    got, counts = x.filings([filing()], [value(v="1000.50"), value("OwnThing", None, version="a1")], [state], heads, DAYS)
    (f,) = got[900001]
    assert (f.known, f.period, f.sic, f.form) == (D(2012, 2, 29), "20111231", 3674, "10-K") and f.facts[0].value == N("1000.50") and f.facts[1].value is None
    assert [(ln.tag, ln.version, ln.brackets) for ln in f.statements[0].lines] == [("Assets", G, False), ("OwnThing", "own", False), ("CommonStockSharesAuthorized", G, True)]
    assert counts == {"lines": 5, "lines_that_head_others": 2, "reports": 1, "reports_of_several_registrants": 0} and rf.Issuer([f]).books(D(2012, 6, 29)).instant("assets").value == N("1000.50")
    for wrong in ({"lines_n": 6}, {"facts_n": 1}):
        with pytest.raises(x.Stop):
            x.filings([filing()], [], [{**state, **wrong}], heads, DAYS)


def test_l2_what_cannot_be_used_is_counted():
    rows = [filing(), filing("a2", accepted=f"{DAYS[-1]} 18:00:00.0", filed=str(DAYS[-1])), filing("a3", period=None), filing("a4", "8-K"), filing("a5", "10-Q/A", nciks=2, sic=None)]
    a_share = [value("CommonStockDividendsPerShareDeclared", "0.1", uom=u, qtrs=4) for u in ("USD/shares", "USD", "USD")]
    got, counts = x.filings(rows, a_share, [], set(), DAYS)
    assert [f.adsh for f in got[900001]] == ["a1", "a5"] and got[900001][1].sic is None
    assert counts == {"dividends_a_share_in_USD/shares": 1, "dividends_a_share_in_USD": 2, "reports": 4, "reports_of_several_registrants": 1, "reports_not_known_yet": 1, "reports_without_a_date": 1}
    for bad in (dict(filing_rows=[filing(), filing()], fact_rows=[]), dict(filing_rows=[filing()], fact_rows=[value(adsh="a9")]), dict(filing_rows=[filing(accepted="2012-02-29T00:06:26.000Z")], fact_rows=[])):
        with pytest.raises(x.Stop):
            x.filings(line_rows=[], heads=set(), sessions=DAYS, **bad)


def test_l3_forms_with_the_time_of_the_filing_histories():
    row = lambda n, **k: {"adsh": f"f{n}", "form": "4", "filed": "2012-05-10", "cik": 900001, "symbol": "zq.b", "original": None, "owners": "[7, \"0007x\"]", **k}  # noqa: E731
    there = {"f1": ("4", "2012-05-10", "2012-05-10T21:40:11.000Z"), "f3": ("4/A", "2012-05-10", "2012-05-10T21:40:11.000Z"), "f4": ("4/A", "2012-06-01", "2012-06-01T21:40:11.000Z")}
    got, counts = x.forms([row(1), row(2), row(3), row(4, form="4/A", filed="2012-06-01", original="2012-05-10", symbol=None, owners="[]")], there, DAYS)
    assert (got[0].symbol, got[0].owners, got[0].known.at) == ("ZQ-B", frozenset({7, "0007x"}), D(2012, 5, 11)) and got[1].known is None and got[2].known is None
    assert (got[3].original, got[3].symbol, got[3].owners) == (D(2012, 5, 10), "", frozenset())
    assert counts == {"forms": 4, "forms_without_a_time": 1, "forms_that_the_history_has_otherwise": 1}


def test_l4_securities_and_their_splits():
    row = {"security_id": "s1", "symbol": "ZQA.US", "first": "2005-01-03", "last": "2020-05-01"}
    got = x.securities([row], [{"symbol": "ZQA.US", "date": "2012-07-16", "ratio": "3/2"}, {"symbol": "ZQA.US", "date": "2010-07-16", "ratio": "1/10"}, {"symbol": "ZQB.US", "date": "2010-07-16", "ratio": "2/1"}])
    assert got["s1"].splits == (rf.Split(D(2010, 7, 16), N("0.1")), rf.Split(D(2012, 7, 16), N("1.5"))) and got["s1"].last == D(2020, 5, 1)
    for rows, splits in (([row, row], []), ([row], [{"symbol": "ZQA.US", "date": "2012-07-16", "ratio": "0/1"}])):
        with pytest.raises(x.Stop):
            x.securities(rows, splits)
