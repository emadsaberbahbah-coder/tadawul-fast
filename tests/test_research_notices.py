"""scripts/research_notices.py 1.0.0 - the official-notice intake (build 1).

N1  the frozen conventions are pinned; the fixtures are the bytes captured (MANIFEST.json)
N2  the text reader: tags, scripts, entities, collapsed spaces, and offsets back into the document
N3  Nasdaq ECA2022-125: FB -> META, CUSIP 30303M102, effective 2022-06-09, published 2022-06-03, confirmed
N4  Nasdaq ECA2026-89: four blocks, ONE symbol change RNA -> RNAM (05370A108, 2026-02-26); Atrium's RNA (04965N104)
    is never stitched to it; the UPDATED marker is kept apart from the original publication date
N5  SEC: the 8-K's Exhibit 99.1 announces (proposed, effective 2022-06-09 - not the dateline); the 8-K's own Item
    8.01 names one symbol (no event); the 2022 10-K confirms retrospectively; Atrium's 424B3 lists a symbol (no event)
N6  states and revisions: a cancelled or corrected alert; future against past tense
N7  fetching: only a complete HTTP 200; the alert must be the one asked; the SEC needs a declared contact; an SEC
    document is accepted only with its filing verified (index.json lists it; the EDGAR header gives the accession,
    the CIK, the form, the filing date and the acceptance time); an empty answer or a refusal page is no document
N8  discovery: EDGAR full-text search lists hits privately (run row, local file) and never proves absence; complete
    only on an exact total
N9  the run: a revision is its visible content (SEC's served bytes vary per request) and is stored once; rows read
    back (retrieved_at included) before the run row; a stored revision is reused only when proven; counts-only report
N10 the workflow, the pin and CI
N11 alert blocks: one issue each (labels, tables), CUSIP pairs, markers and conditional prose
"""
from __future__ import annotations

import base64
import hashlib
import json
import re
import sys
from http.client import IncompleteRead
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import research_notices as rn  # noqa: E402

FX = ROOT / "tests" / "fixtures" / "research_notices"


def fx(name):
    return (FX / name).read_bytes()


def at(body, span):
    return body.decode("utf-8")[span[0]:span[1]]


# --------------------------------------------------------------------------- N1
def test_n1_conventions_pinned_and_fixtures_as_captured(tmp_path):
    assert rn.check_config() == rn.CONFIG_SHA256
    cfg = json.loads(rn.CONFIG_PATH.read_text())
    assert cfg["version"] == "1.0.0" and cfg["status"].startswith("frozen")
    bad = tmp_path / "c.json"
    bad.write_text(rn.CONFIG_PATH.read_text().replace("frozen", "proposed", 1))
    with pytest.raises(rn.Stop):
        rn.check_config(bad)
    man = json.loads((FX / "MANIFEST.json").read_text())
    for name, meta in man["files"].items():
        body = fx(name)
        assert len(body) == meta["bytes"] and hashlib.sha256(body).hexdigest() == meta["sha256"], name


# --------------------------------------------------------------------------- N2
def test_n2_text_reader_and_offsets():
    raw = '<p>Old <b>FB</b>&nbsp;&amp; new&#8217;s <script>x="META"</script>\n\n  "META"</p><!-- c -->'
    text, src = rn.plain_text(raw)
    assert text.strip() == 'Old FB & new\u2019s "META"'
    i = text.index("FB")
    assert raw[src[i]:src[i + 1] + 1] == "FB"
    assert rn.parse_date("on June 9, 2022.") == "2022-06-09" and rn.parse_date("June 31, 2022") is None
    assert rn.parse_date("no date") is None


# --------------------------------------------------------------------------- N3
def test_n3_eca_2022_125_meta():
    body = fx("eca2022-125.frag.html")
    p = rn.parse_eca(body)
    assert p["document_id"] == "ECA2022-125" and p["published_at"] == "2022-06-03" and p["revision_marker"] is None
    assert len(p["events"]) == 1
    e = p["events"][0]
    assert (e["old_code"], e["new_code"], e["old_cusip"], e["new_cusip"], e["effective_date"]) == \
        ("FB", "META", "30303M102", "30303M102", "2022-06-09")
    assert (e["source_kind"], e["event_state"], e["revision_action"]) == ("official", "confirmed", "original")
    assert e["security_class"] == "Meta Platforms, Inc. Class A Common Stock"
    assert (e["announcement_date"], p["published_at"], e["effective_date"]) == ("2022-05-31", "2022-06-03", "2022-06-09")
    ex = e["extract"]
    assert (at(body, ex["old_code"]), at(body, ex["new_code"]), at(body, ex["cusip"])) == ("FB", "META", "30303M102")
    assert at(body, ex["old_cusip"]) == at(body, ex["new_cusip"]) == "30303M102"
    assert at(body, ex["effective_date"]) == "June 9, 2022" and at(body, ex["announcement_date"]) == "May 31, 2022"
    assert rn.span_text(body, ex["security_class"]) == e["security_class"]


# --------------------------------------------------------------------------- N4
def test_n4_eca_2026_89_keeps_each_action_on_its_own_security():
    body = fx("eca2026-89.frag.html")
    p = rn.parse_eca(body)
    assert p["document_id"] == "ECA2026-89" and p["blocks"] == 4
    assert p["published_at"] == "2026-02-10" and p["revision_marker"] == "UPDATED: Merger Closed"
    assert p["revision_at"] is None                                  # the update gives no date of its own
    assert len(p["events"]) == 1
    e = p["events"][0]
    assert (e["old_code"], e["new_code"], e["old_cusip"], e["effective_date"]) == ("RNA", "RNAM", "05370A108", "2026-02-26")
    assert e["revision_action"] == "original" and e["event_state"] == "confirmed" and e["announcement_date"] is None
    # Atrium Therapeutics is assigned RNA on 2026-02-27 under another CUSIP: no event joins it to Avidity
    assert all("04965N104" not in (x["old_cusip"], x["new_cusip"]) for x in p["events"])
    assert "04965N104" in body.decode() and at(body, e["extract"]["cusip"]) == "05370A108"


# --------------------------------------------------------------------------- N5
def test_n5_meta_exhibit_announces_and_the_8k_item_alone_does_not():
    ex = rn.parse_sec(fx("meta-8k-ex991.htm"))["events"]
    assert len(ex) == 1
    e = ex[0]
    assert (e["old_code"], e["new_code"], e["effective_date"], e["event_state"]) == ("FB", "META", "2022-06-09", "proposed")
    assert e["effective_date"] != "2022-05-31"                     # the dateline is not the effective date
    assert e["security_class"] == "Class A common stock" and e["announcement_date"] is None    # a dateline is no "On"
    assert rn.span_text(fx("meta-8k-ex991.htm"), e["extract"]["security_class"]) == "Class A common stock"
    assert rn.parse_sec(fx("meta-8k-main.frag.htm"))["events"] == []   # names only the new symbol


def test_n5_meta_10k_confirms_and_atrium_listing_is_not_a_change():
    body = fx("meta-10k-2022-item5.frag.htm")
    ev = rn.parse_sec(body)["events"]
    assert [(e["old_code"], e["new_code"], e["effective_date"], e["event_state"]) for e in ev] == \
        [("FB", "META", "2022-06-09", "confirmed")]
    assert at(body, ev[0]["extract"]["old_code"]) == "FB" and at(body, ev[0]["extract"]["new_code"]) == "META"
    # the class is written Class&#160;A: the span covers those raw characters and reads back as the stored class
    assert at(body, ev[0]["extract"]["security_class"]) == "Class&#160;A common stock"
    assert rn.span_text(body, ev[0]["extract"]["security_class"]) == ev[0]["security_class"] == "Class A common stock"
    assert rn.parse_sec(fx("atrium-424b3-market.frag.htm"))["events"] == []


# --------------------------------------------------------------------------- N6
def _alert(title_extra="", block="Company Name/Issue: Zeta Corp. Common Stock CUSIP#: 98765X109 Current Symbol: ZQA "
                                  "New Symbol: ZQB Marketplace Effective Date for Change: March 3, 2025"):
    return (f"<html><title>Equity Corporate Actions Alert #2025 - 7</title><body><p>Monday, March 3, 2025</p>"
            f"<h1>Equity Corporate Actions Alert #2025 - 7 {title_extra} Symbol change for Zeta</h1>"
            f"<p>{block}</p><p>Email Alert Subscriptions:</p></body></html>").encode()


def test_n6_cancelled_and_corrected_alerts():
    assert rn.parse_eca(_alert())["events"][0]["event_state"] == "confirmed"
    c = rn.parse_eca(_alert("(CANCELLED)"))["events"][0]
    assert c["event_state"] == "cancelled" and c["revision_action"] == "cancellation"
    k = rn.parse_eca(_alert("(CORRECTED: date)"))["events"][0]
    assert k["revision_action"] == "correction" and k["event_state"] == "confirmed"
    assert rn.parse_eca(_alert(block="Company Name: Zeta CUSIP#: 98765X109 Symbol: ZQA "
                                     "Expected First Trade Date: March 3, 2025"))["events"] == []   # an assignment
    assert rn.parse_eca(_alert(block="Company Name: Zeta CUSIP#: 98765X109 Current Symbol: ZQA New Symbol: ZQA "
                                     "Effective Date: March 3, 2025"))["events"] == []              # no change
    assert rn.parse_eca(b"<html>nothing</html>")["events"] == []


def test_n6_sec_tense_and_both_symbols():
    past = b"<p>On March 3, 2025, our Class B common stock began trading under the new ticker symbol 'ZQB'. " \
           b"It replaced the ticker symbol 'ZQA'.</p>"
    fut = b"<p>The company will change its ticker symbol from 'ZQA' to 'ZQB' effective March 3, 2025.</p>"
    one = b"<p>Our stock trades under the symbol 'ZQB' since March 3, 2025.</p>"
    assert [(e["old_code"], e["new_code"], e["event_state"]) for e in rn.parse_sec(past)["events"]] == [("ZQA", "ZQB", "confirmed")]
    assert [(e["old_code"], e["new_code"], e["event_state"]) for e in rn.parse_sec(fut)["events"]] == [("ZQA", "ZQB", "proposed")]
    assert rn.parse_sec(one)["events"] == []
    with pytest.raises(UnicodeDecodeError):
        rn.parse_sec(b"\xff\xfe")


@pytest.mark.parametrize("body", [
    "Our common stock will change its ticker symbol from 'ZQA' to 'ZQB' effective March 3, 2025 or effective "
    "March 10, 2025.",                                                                      # two effective dates
    "Our common stock changed its ticker symbol from 'ZQA' to 'ZQB' and will trade as such effective March 3, 2025.",
    "On March 3, 2025, our board approved a change of our ticker symbol from 'ZQA' to 'ZQB'.",  # an approval date
    "Our common stock began trading under the new ticker symbol 'ZQB' on March 3, 2025. Our Class B common stock "
    "replaced the ticker symbol 'ZQA'.",                                       # the next sentence does not refer back
])
def test_n6_sec_statement_must_be_one_unambiguous_change(body):
    assert rn.parse_sec(body.encode())["events"] == []


@pytest.mark.parametrize("body,expect", [
    ("Our Class A common stock will begin trading under the new ticker symbol 'ZQB' on March 10, 2025, after the "
     "merger closes on March 3, 2025. It will replace the ticker symbol 'ZQA'.", [("2025-03-10", "proposed")]),
    ("NEW YORK, March 1, 2025 \u2013 Our common stock will change its ticker symbol from 'ZQA' to 'ZQB' effective "
     "March 10, 2025.", [("2025-03-10", "proposed")]),                    # a dateline is no part of the statement
    ("Our common stock will change its ticker symbol from 'ZQA' to 'ZQB' effective March 10, 2025 through March 12, "
     "2025.", []),
    ("Our common stock and our warrants will trade under the new ticker symbol 'ZQB' on March 10, 2025. It will "
     "replace the ticker symbol 'ZQA'.", []),
    ("Our common stock changed its ticker symbol from 'ZQA' to 'ZQB' following the stock split that took place "
     "last year and that was effective March 3, 2025.", []),       # the split's date, far from its noun
    ("We changed our name and proposed that our common stock change its ticker symbol from 'ZQA' to 'ZQB' effective "
     "March 10, 2025.", []),                                                   # a past act and a proposal: no tense
    ("We changed our common stock ticker symbol from 'ZQA' to 'ZQB' on March 3, 2025, and from 'ZQB' to 'ZQC' on "
     "March 3, 2025.", []),                                                    # a second switch: unresolved scope
    ("On March 3, 2025, we changed our common stock ticker symbol from 'ZQA' to 'ZQB', effective the following "
     "week.", []),                                                             # only relative timing for the change
    ("Effective March 10, 2025, our common stock changed its ticker symbol from 'ZQA' to 'ZQB' on March 3, 2025.",
     []),                                                                      # two own dates across qualifiers
    ("On March 3, 2025, we informed our holders that our common stock will change its ticker symbol from 'ZQA' to "
     "'ZQB'.", []),                                                            # the date of informing, not of the change
    ("On March 3, 2025, our common stock changed its ticker symbol from 'ZQA' to 'ZQB' under a plan effective "
     "February 24, 2025.", [("2025-03-03", "confirmed")]),                     # the plan's date is the plan's
])
def test_n6_sec_every_date_is_placed(body, expect):
    assert [(e["effective_date"], e["event_state"]) for e in rn.parse_sec(body.encode())["events"]] == expect


def test_n6_sec_announcement_date_is_kept_apart():
    e, = rn.parse_sec(b"On March 3, 2025, we announced that our Class A common stock will change its ticker symbol "
                      b"from 'ZQA' to 'ZQB' effective March 10, 2025.")["events"]
    assert (e["announcement_date"], e["effective_date"], e["event_state"]) == ("2025-03-03", "2025-03-10", "proposed")


# --------------------------------------------------------------------------- N7
class Resp:
    def __init__(self, status, body, headers=None, incomplete=False):
        self.status, self.body, self.headers, self.incomplete = status, body, headers or {}, incomplete

    def read(self, n):
        if self.incomplete:
            raise IncompleteRead(self.body[:3])
        return self.body[:n]

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def opener_for(resp, seen=None):
    def op(req, timeout):
        if seen is not None:
            seen.append(req)
        if isinstance(resp, Exception):
            raise resp
        return resp
    return op


@pytest.mark.parametrize("resp,ok", [
    (Resp(200, b"abc", {"Content-Length": "3"}), True),
    (Resp(200, b"abc"), True),
    (Resp(206, b"abc"), False),
    (Resp(200, b"abc", {"Content-Range": "bytes 0-2/9"}), False),
    (Resp(200, b"abc", {"Content-Length": "9"}), False),
    (Resp(200, b"abcdef", incomplete=True), False),
])
def test_n7_only_a_complete_200(resp, ok):
    got = rn.fetch("https://x.test/a", {}, opener_for(resp))
    assert got["ok"] is ok and (got["body"] == b"abc") is ok


def test_n7_reading_an_alert_and_an_sec_document(monkeypatch):
    seen = []
    doc = rn.read_eca("ECA2022-125", opener_for(Resp(200, fx("eca2022-125.frag.html")), seen), sleep=lambda s: None)
    assert doc["ok"] and doc["document"]["document_id"] == "ECA2022-125" and len(doc["events"]) == 1
    assert seen[0].full_url == "https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2022-125"
    d = doc["document"]
    assert base64.b64decode(d["body_b64"]) == fx("eca2022-125.frag.html") and d["body_sha256"] == hashlib.sha256(fx("eca2022-125.frag.html")).hexdigest()
    assert doc["events"][0]["body_sha256"] == d["body_sha256"] and doc["events"][0]["document_version_id"] == d["document_version_id"]
    wrong = rn.read_eca("ECA2022-126", opener_for(Resp(200, fx("eca2022-125.frag.html"))), sleep=lambda s: None)
    assert not wrong["ok"] and wrong["reason"] == "the page is not the alert asked for"
    with pytest.raises(rn.Stop):
        rn.read_eca("ECA22-1", opener_for(Resp(200, b"")), sleep=lambda s: None)
    monkeypatch.delenv("TFB_SEC_USER_AGENT", raising=False)
    with pytest.raises(rn.Stop):
        rn.read_sec("1326801/0001326801-22-000070/may312022-exhibit991.htm", opener_for(Resp(200, b"")), sleep=lambda s: None)


SEC_FILES = {
    "/1326801/000132680122000070/may312022-exhibit991.htm": "meta-8k-ex991.htm",
    "/1326801/000132680122000070/fb-20220531.htm": "meta-8k-main.frag.htm",
    "/1326801/000132680122000070/index.json": "meta-8k-2022.index.json",
    "/1326801/000132680122000070/0001326801-22-000070.hdr.sgml": "meta-8k-2022.hdr.sgml",
    "/1326801/000132680123000013/meta-20221231.htm": "meta-10k-2022-item5.frag.htm",
    "/1326801/000132680123000013/index.json": "meta-10k-2022.index.json",
    "/1326801/000132680123000013/0001326801-23-000013.hdr.sgml": "meta-10k-2022.hdr.sgml",
}
EX991 = "1326801/0001326801-22-000070/may312022-exhibit991.htm"
TENK = "1326801/0001326801-23-000013/meta-20221231.htm"


def sec_site(seen=None, swap=None):
    """EDGAR as captured on 18 Dec 2026 (the documents, their filings' index.json and EDGAR headers); swap replaces
    one path's answer (bytes, or a status code)."""
    def op(req, timeout):
        if seen is not None:
            seen.append(req)
        path = req.full_url.split("/edgar/data", 1)[-1]
        got = (swap or {}).get(path, SEC_FILES.get(path))
        if isinstance(got, int):
            return Resp(got, b"")
        if isinstance(got, bytes):
            return Resp(200, got)
        return Resp(200, fx(got)) if got else Resp(404, b"")
    return op


def test_n7_an_sec_document_comes_with_its_verified_filing(monkeypatch):
    monkeypatch.setenv("TFB_SEC_USER_AGENT", "TFB research research@example.com")
    seen = []
    s = rn.read_sec(EX991, sec_site(seen), sleep=lambda s: None)
    assert s["ok"] and s["document"]["document_id"] == "0001326801-22-000070:may312022-exhibit991.htm"
    d = s["document"]
    assert (d["parent_document_id"], d["issuer_cik"], d["issuer_name"]) == ("0001326801-22-000070", "1326801",
                                                                          "Meta Platforms, Inc.")
    assert (d["form"], d["document_type"], d["published_at"]) == ("8-K", "EX-99.1", "2022-05-31")
    assert d["accepted_at"] == "2022-05-31T20:18:52.000000Z"                   # 16:18:52 New York (EDT)
    assert [r.full_url.rsplit("/", 1)[-1] for r in seen] == ["may312022-exhibit991.htm", "index.json",
                                                             "0001326801-22-000070.hdr.sgml"]
    assert all(r.get_header("User-agent") == "TFB research research@example.com" for r in seen)
    assert [e["event_state"] for e in s["events"]] == ["proposed"]
    k = rn.read_sec(TENK, sec_site(), sleep=lambda s: None)                    # the 10-K: retrospective, as of filing
    assert k["ok"] and (k["document"]["form"], k["document"]["published_at"]) == ("10-K", "2023-02-02")
    assert k["document"]["accepted_at"] == "2023-02-02T01:26:31.000000Z"        # 20:26:31 New York (EST), Feb 1
    assert k["document"]["document_type"] is None                               # an inline XBRL file has no wrapper
    assert [(e["old_code"], e["new_code"], e["event_state"]) for e in k["events"]] == [("FB", "META", "confirmed")]
    cache, seen = {}, []                                                         # one index and header per accession
    for ref in (EX991, "1326801/0001326801-22-000070/fb-20220531.htm"):
        assert rn.read_sec(ref, sec_site(seen), sleep=lambda s: None, cache=cache)["ok"]
    assert len(seen) == 4


def _swap(name, old, new):
    return fx(name).replace(old, new)


@pytest.mark.parametrize("swap,reason", [
    ({"/1326801/000132680122000070/may312022-exhibit991.htm": b""}, "an empty answer"),
    ({"/1326801/000132680122000070/may312022-exhibit991.htm": b"  \n "}, "an empty answer"),
    ({"/1326801/000132680122000070/may312022-exhibit991.htm":
      b"<html><title>SEC.gov | Request Rate Threshold Exceeded</title><p>slow down</p></html>"},
     "a refusal page, not a document"),
    ({"/1326801/000132680122000070/index.json": 503}, "the filing's index or header could not be read"),
    ({"/1326801/000132680122000070/0001326801-22-000070.hdr.sgml": 404}, "the filing's index or header could not be read"),
    ({"/1326801/000132680122000070/index.json": b"<html>listing</html>"}, "the filing's index is not EDGAR's"),
    ({"/1326801/000132680122000070/index.json":
      _swap("meta-8k-2022.index.json", b'"may312022-exhibit991.htm"', b'"may312022-exhibit992.htm"')},
     "the document is not listed in its filing's index"),
    ({"/1326801/000132680122000070/0001326801-22-000070.hdr.sgml":
      _swap("meta-8k-2022.hdr.sgml", b"<CIK>0001326801", b"<CIK>0000000999")},
     "the filing's header does not confirm the accession, the issuer and the form"),
    ({"/1326801/000132680122000070/0001326801-22-000070.hdr.sgml":
      _swap("meta-8k-2022.hdr.sgml", b"<ACCESSION-NUMBER>0001326801-22-000070", b"<ACCESSION-NUMBER>0001326801-22-000071")},
     "the filing's header does not confirm the accession, the issuer and the form"),
    ({"/1326801/000132680122000070/0001326801-22-000070.hdr.sgml":
      _swap("meta-8k-2022.hdr.sgml", b"<FILING-DATE>20220531", b"<FILING-DATE>")},
     "the filing's header gives no valid filing date and acceptance time"),
    ({"/1326801/000132680122000070/may312022-exhibit991.htm":
      _swap("meta-8k-ex991.htm", b"<FILENAME>may312022-exhibit991.htm", b"<FILENAME>other.htm")},
     "the served file names another document"),
])
def test_n7_an_unverified_sec_document_is_not_accepted(monkeypatch, swap, reason):
    monkeypatch.setenv("TFB_SEC_USER_AGENT", "TFB research research@example.com")
    s = rn.read_sec(EX991, sec_site(swap=swap), sleep=lambda s: None)
    assert s["ok"] is False and s["reason"] == reason and "document" not in s


# --------------------------------------------------------------------------- N8
def efts_answer(total, relation=None, n=1):
    tot = {"value": total} if relation is None else {"value": total, "relation": relation}
    hits = [{"_id": "0001326801-23-000013:meta-20221231.htm",
             "_source": {"form": "10-K", "file_date": "2023-02-02", "ciks": ["0001326801"]}}] * n
    return json.dumps({"hits": {"total": tot, "hits": hits}}).encode()


def test_n8_full_text_search_is_discovery_only(monkeypatch):
    monkeypatch.setenv("TFB_SEC_USER_AGENT", "TFB research research@example.com")
    s = rn.efts_search('"ticker symbol"', "10-K", "2023-01-01", "2023-03-31", opener_for(Resp(200, efts_answer(3))))
    assert s["ok"] and s["hits"][0] == {"accession": "0001326801-23-000013", "file": "meta-20221231.htm", "form": "10-K",
                                        "file_date": "2023-02-02", "ciks": ["1326801"]}
    assert s["complete"] is False                                        # 1 hit of 3: the list is not complete
    assert rn.efts_search("x", "", "", "", opener_for(Resp(200, efts_answer(1, "eq"))))["complete"] is True
    for relation in (None, "gte"):                                       # a total that is not exact proves nothing
        assert rn.efts_search("x", "", "", "", opener_for(Resp(200, efts_answer(1, relation))))["complete"] is False
    failed = rn.efts_search("x", "", "", "", opener_for(Resp(500, b"")))
    assert failed == {"ok": False, "http": 500, "hits": [], "total": None}
    assert rn.efts_search("x", "", "", "", opener_for(Resp(200, b"[]")))["ok"] is False


# --------------------------------------------------------------------------- N9
def _columns(select):
    """The column names of a SELECT list (an alias, or x.<name>), commas inside brackets ignored."""
    out, depth, cur = [], 0, ""
    for ch in select + ",":
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == "," and depth == 0:
            m = re.search(r"(?:\bAS\s+(\w+)|^x\.(\w+))\s*$", cur.strip())
            out.append(m.group(1) or m.group(2))
            cur = ""
        else:
            cur += ch
    return out


class Store:
    """BigQuery as the run sees it: loads land in tables; a SELECT ... WHERE x.<key> IN (...) returns the matching
    rows, projected to the columns asked, as REST text (numbers and booleans as strings)."""

    def __init__(self):
        self.tables, self.ensured, self.sql = {}, [], []

    def load(self, s, p, d, loc, table, day, rows, run_id, **k):
        self.tables.setdefault(table, []).extend([dict(r) for r in rows])
        return len(rows)

    def query(self, session, project, location, sql, label=None):
        self.sql.append(sql)
        m = re.fullmatch(r"SELECT (.+) FROM `p\.d\.(\w+)` AS x WHERE x\.(\w+) IN \(([^)]*)\)", sql, re.S)
        assert m, sql
        cols, table, key = _columns(m.group(1)), m.group(2), m.group(3)
        want = set(re.findall(r"'([^']+)'", m.group(4)))
        rest = lambda v: v if v is None or isinstance(v, str) else ("true" if v is True else "false" if v is False else str(v))  # noqa: E731
        return [{c: rest(r.get(c)) for c in cols} for r in self.tables.get(table, []) if r[key] in want]


def run_main(monkeypatch, tmp_path, store, *args, opener=None):
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("TFB_BQ_DATASET", "d")
    monkeypatch.setattr(rn.cs, "query_all", lambda *a, **k: store.query(*a, **k))
    monkeypatch.setattr(rn.asd, "ensure_table", lambda *a, **k: store.ensured.append(a[3]))
    monkeypatch.setattr(rn.asd, "load", lambda *a, **k: store.load(*a, **k))
    out = tmp_path / "r.json"
    rc = rn.main(["--out", str(out), *args], session=object(), opener=opener, sleep=lambda s: None)
    return rc, (json.loads(out.read_text()) if out.exists() else None)


def by_url(sec=None):
    pages = {"ECA2022-125": fx("eca2022-125.frag.html"), "ECA2026-89": fx("eca2026-89.frag.html")}
    site = sec_site(swap=sec)

    def op(req, timeout):
        if "/edgar/data/" in req.full_url:
            return site(req, timeout)
        key = req.full_url.rsplit("=", 1)[-1]
        return Resp(200, pages[key]) if key in pages else Resp(404, b"")
    return op


def test_n9_a_run_records_once_and_reads_back(monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("TFB_SEC_USER_AGENT", "TFB research research@example.com")
    store = Store()
    rc, rep = run_main(monkeypatch, tmp_path, store, "--eca", "ECA2022-125,ECA2026-89,ECA2026-90", "--sec", EX991,
                       "--write", opener=by_url())
    assert rc == 0 and rep["recorded"] is True and rep["documents"] == 3 and rep["failed"] == 1 and rep["events"] == 3
    assert rep["failed_reasons"] == {"not a complete HTTP 200": 1}
    assert [len(store.tables[t]) for t in (rn.TABLE_DOCS, rn.TABLE_EVENTS, rn.TABLE_RUNS)] == [3, 3, 1]
    runrow = store.tables[rn.TABLE_RUNS][0]
    assert runrow["documents_rows"] == 3 and runrow["events_rows"] == 3 and runrow["config_sha256"] == rn.CONFIG_SHA256
    assert runrow["report_sha256"] == hashlib.sha256(runrow["report"].encode()).hexdigest()
    assert json.loads(runrow["reused"]) == [] and json.loads(runrow["discovered"]) == []
    log = capsys.readouterr().err
    assert "FB" not in log and "META" not in log and "RNA" not in log and "0001326801" not in log      # counts only
    # the same revisions again - the exhibit served with OTHER bytes (another CDN script), the same content: proven,
    # reused, nothing stored twice, and the new run row names what it reused
    second = {"/1326801/000132680122000070/may312022-exhibit991.htm": fx("meta-8k-ex991.retrieval2.htm")}
    rc2, rep2 = run_main(monkeypatch, tmp_path, store, "--eca", "ECA2022-125", "--sec", EX991, "--write",
                         opener=by_url(second))
    assert rc2 == 0 and len(store.tables[rn.TABLE_DOCS]) == 3 and len(store.tables[rn.TABLE_EVENTS]) == 3
    run2 = store.tables[rn.TABLE_RUNS][1]
    assert run2["documents_rows"] == 0 and run2["events_rows"] == 0 and len(json.loads(run2["reused"])) == 2
    kept = [d for d in store.tables[rn.TABLE_DOCS] if d["source"] == "sec_filing"][0]
    assert kept["body_sha256"] == hashlib.sha256(fx("meta-8k-ex991.htm")).hexdigest()           # the first bytes kept


def test_n9_a_revision_is_its_content():
    a = rn.build_document("sec_filing", "0001326801-22-000070:may312022-exhibit991.htm", "u",
                          {"ok": True, "http": 200, "body": fx("meta-8k-ex991.htm"), "retrieved_at": "t"}, "p", {})
    b = rn.build_document("sec_filing", "0001326801-22-000070:may312022-exhibit991.htm", "u",
                          {"ok": True, "http": 200, "body": fx("meta-8k-ex991.retrieval2.htm"), "retrieved_at": "t"}, "p", {})
    assert a["document"]["body_sha256"] != b["document"]["body_sha256"]
    assert a["document"]["document_version_id"] == b["document"]["document_version_id"]
    assert [e["event_id"] for e in a["events"]] == [e["event_id"] for e in b["events"]]
    c = rn.build_document("sec_filing", "0001326801-22-000070:may312022-exhibit991.htm", "u",
                          {"ok": True, "http": 200, "body": fx("meta-8k-ex991.htm").replace(b"June 9", b"June 10"),
                           "retrieved_at": "t"}, "p", {})
    assert c["document"]["document_version_id"] != a["document"]["document_version_id"]     # other content: a revision


@pytest.mark.parametrize("fault", ["lost_event", "changed_event", "changed_run"])
def test_n9_nothing_unverified_is_published(monkeypatch, tmp_path, fault):
    store = Store()
    real = store.query

    def query(session, project, location, sql, label=None):
        rows = real(session, project, location, sql, label)
        if "notice_run IN" in sql:
            if fault == "lost_event" and rn.TABLE_EVENTS in sql and rows:
                rows = rows[1:]
            if fault == "changed_event" and rn.TABLE_EVENTS in sql and rows:
                rows[0] = dict(rows[0], effective_date="2022-06-10")
            if fault == "changed_run" and rn.TABLE_RUNS in sql and rows:
                rows[0] = dict(rows[0], events_rows="9")
        return rows

    store.query = query
    rc, rep = run_main(monkeypatch, tmp_path, store, "--eca", "ECA2022-125,ECA2026-89", "--write", opener=by_url())
    assert rc == 1 and rep["recorded"] is False
    if fault != "changed_run":
        assert rn.TABLE_RUNS not in store.tables


def _recorded(monkeypatch, tmp_path):
    store = Store()
    rc, _ = run_main(monkeypatch, tmp_path, store, "--eca", "ECA2022-125,ECA2026-89", "--write", opener=by_url())
    assert rc == 0
    return store


@pytest.mark.parametrize("fault,stop", [
    ("no_run_row", "never wrote its run row"),
    ("other_run_row", "never wrote its run row"),
    ("extra_doc_in_run", "no longer match its run row"),
    ("report_changed", "no longer match its run row"),
    ("parser", "no longer match its run row"),
    ("orphan_events", "events are stored for a revision whose document is not"),
    ("stray_event", "no longer match its run row"),
    ("consistent_but_wrong", "are not the events its bytes give"),
    ("event_in_another_run", "are not the events its bytes give"),
])
def test_n9_a_stored_revision_is_reused_only_when_proven(monkeypatch, tmp_path, capsys, fault, stop):
    store = _recorded(monkeypatch, tmp_path)
    docs, evs, runs = (store.tables[t] for t in (rn.TABLE_DOCS, rn.TABLE_EVENTS, rn.TABLE_RUNS))
    if fault == "no_run_row":
        runs.clear()
    if fault == "other_run_row":
        runs[0]["notice_run"] = "rn-20000101T000000Z-00000000"
    if fault == "extra_doc_in_run":
        docs.append(dict(docs[0], document_version_id="0" * 32))
    if fault == "report_changed":
        assert '"asked":2' in runs[0]["report"]
        runs[0]["report"] = runs[0]["report"].replace('"asked":2', '"asked":9')
    if fault == "parser":
        docs[0]["parser_version"] = "notices-parser-0.9.0"
    if fault == "orphan_events":
        docs.pop(0)
        runs.clear()
    if fault == "stray_event":
        evs.append(dict(evs[0], event_id="f" * 32, event_index=7))
    if fault == "consistent_but_wrong":                    # rows agree with their run row, not with their own bytes
        evs[0]["effective_date"] = "2022-06-10"
        runs[0]["events_sha256"] = rn.rows_digest(evs, rn.EVENT_FIELDS)
    if fault == "event_in_another_run":                    # a complete later run holding an event of this revision
        other = "rn-20300101T000000Z-0000000a"
        evs.append(dict(evs[0], notice_run=other, event_id="f" * 32, event_index=7))
        report = json.dumps({"asked": 0})
        runs.append(dict(runs[0], notice_run=other, report=report, report_sha256=hashlib.sha256(report.encode()).hexdigest(),
                         documents_rows=0, documents_sha256=rn.rows_digest([], rn.DOC_FIELDS), events_rows=1,
                         events_sha256=rn.rows_digest([evs[-1]], rn.EVENT_FIELDS)))
    capsys.readouterr()
    n_docs, n_evs, n_runs = len(docs), len(evs), len(runs)
    rc, rep = run_main(monkeypatch, tmp_path, store, "--eca", "ECA2022-125", "--write", opener=by_url())
    err = capsys.readouterr().err
    assert rc == 1 and rep["recorded"] is False and "Stop:" in err and stop in err
    assert (len(docs), len(evs), len(runs)) == (n_docs, n_evs, n_runs)               # nothing was written


def _alter(monkeypatch, calls=None):
    """read_eca whose events read differently (another state) from its second call on - the same content and bytes."""
    real = rn.read_eca
    seen = [] if calls is None else calls

    def read(x, opener=None, sleep=None):
        r = real(x, opener, sleep)
        seen.append(x)
        if len(seen) > 1 and r.get("ok"):
            r["events"] = [dict(e, event_state="proposed") for e in r["events"]]
        return r
    monkeypatch.setattr(rn, "read_eca", read)


def test_n9_a_revision_reused_only_with_the_same_facts(monkeypatch, tmp_path, capsys):
    store = Store()
    rc, _ = run_main(monkeypatch, tmp_path, store, "--eca", "ECA2022-125", "--write", opener=by_url())
    assert rc == 0
    _alter(monkeypatch, ["first"])
    rc, rep = run_main(monkeypatch, tmp_path, store, "--eca", "ECA2022-125", "--write", opener=by_url())
    err = capsys.readouterr().err
    assert rc == 1 and "reads differently from the same content" in err and len(store.tables[rn.TABLE_RUNS]) == 1


def test_n9_one_revision_twice_in_a_run_must_read_the_same(monkeypatch, tmp_path, capsys):
    store = Store()
    _alter(monkeypatch)
    rc, rep = run_main(monkeypatch, tmp_path, store, "--eca", "ECA2022-125,ECA2022-125", "--write", opener=by_url())
    assert rc == 1 and "retrieved twice in this run reads differently" in capsys.readouterr().err
    assert not any(store.tables.values())


def test_n9_a_parser_change_is_its_own_step(monkeypatch, tmp_path, capsys):
    store = _recorded(monkeypatch, tmp_path)
    monkeypatch.setattr(rn, "PARSER_VERSION", "notices-parser-9.9.9")
    rc, rep = run_main(monkeypatch, tmp_path, store, "--eca", "ECA2022-125", "--write", opener=by_url())
    assert rc == 1 and "read by another parser" in capsys.readouterr().err


def test_n9_discovery_is_kept_privately(monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("TFB_SEC_USER_AGENT", "TFB research research@example.com")
    store = Store()
    rc, rep = run_main(monkeypatch, tmp_path, store, "--efts", "ticker symbol", "--forms", "10-K",
                       opener=opener_for(Resp(200, efts_answer(1, "eq"))))
    assert rc == 0 and rep["recorded"] is False and rep["searches"] == [
        {"ok": True, "hits": 1, "total": 1, "relation": "eq", "complete": True}]
    assert "0001326801-23-000013" not in json.dumps(rep) + capsys.readouterr().err       # counts only in public
    private = json.loads((tmp_path / "r.discovered.json").read_text())
    assert private[0]["query"] == "ticker symbol" and private[0]["hits"][0]["accession"] == "0001326801-23-000013"
    rc, rep = run_main(monkeypatch, tmp_path, store, "--efts", "ticker symbol", "--write",
                       opener=opener_for(Resp(200, efts_answer(1, "eq"))))
    assert rc == 0 and json.loads(store.tables[rn.TABLE_RUNS][0]["discovered"])[0]["hits"][0]["file"] == "meta-20221231.htm"


def test_n9_switch_and_nothing_asked(monkeypatch, tmp_path):
    store = Store()
    rc, rep = run_main(monkeypatch, tmp_path, store)
    assert rc == 1 and rep is None
    monkeypatch.setenv("TFB_RESEARCH_NOTICES", "off")
    rc, rep = run_main(monkeypatch, tmp_path, store, "--eca", "ECA2022-125")
    assert rc == 0 and rep is None and store.tables == {}


def test_n9_no_write_records_nothing(monkeypatch, tmp_path):
    store = Store()
    rc, rep = run_main(monkeypatch, tmp_path, store, "--eca", "ECA2022-125", opener=by_url())
    assert rc == 0 and rep["recorded"] is False and store.tables == {} and rep["event_state"] == {"confirmed": 1}


# --------------------------------------------------------------------------- N10
def test_n10_workflow_pin_and_ci():
    assert rn.__version__ == "1.0.0"
    assert '("research_notices", "1.0.0", "research notices")' in (ROOT / "scripts" / "verify_deployment.py").read_text()
    wf = (ROOT / ".github" / "workflows" / "research_notices.yml").read_text()
    assert "workflow_dispatch" in wf and "schedule" not in wf.split("on:")[1].split("concurrency")[0]
    assert "contents: read" in wf and "contents: write" not in wf and "TFB_SEC_USER_AGENT: ${{ vars.TFB_SEC_USER_AGENT }}" in wf
    runs = [blk.split("\n      - name:")[0] for blk in wf.split("run: |")[1:]]
    assert runs and all("${{" not in r for r in runs)                            # inputs reach the script through env only
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    assert all(f"tests/test_research_notices{x}.py" in ci
               for x in ("", "_review_b6ff8f75", "_review_11967889", "_review_3bebb192", "_review_475724fa",
                         "_review_fb6c3d66", "_review_9e5a9d93"))
    assert "research_identity_notices" not in rn.SPECS and set(rn.SPECS) == {rn.TABLE_DOCS, rn.TABLE_EVENTS, rn.TABLE_RUNS}
    # the artifact keeps the counts-only report and log; the private discovery file is never uploaded
    upload = wf.split("actions/upload-artifact")[1].split("path: |")[1].split("if-no-files-found")[0]
    assert [x.strip() for x in upload.strip().splitlines()] == ["research_notices.json", "research_notices.log"]
    assert rn.private_path("research_notices.json").name == "research_notices.discovered.json"


# --------------------------------------------------------------------------- N11
def _block(fields):
    return _alert(block="<table>" + "".join(f"<tr><th>{k}:</th><td>{v}</td></tr>" for k, v in fields) + "</table>")


BASE = [("Company Name/Issue", "Zeta Corp. Common Stock"), ("CUSIP#", "98765X109"), ("Current Symbol", "ZQA"),
        ("New Symbol", "ZQB"), ("Marketplace Effective Date for Change", "March 3, 2025")]


@pytest.mark.parametrize("fields", [
    BASE + [("New Symbol", "ZQC")],                                            # two new symbols
    BASE + [("Effective Date", "March 4, 2025")],                              # two effective dates
    BASE + [("New CUSIP", "12345X107")],                                       # one CUSIP and a new one: which is which
    [f for f in BASE if f[0] != "Current Symbol"] + [("Symbol", "ZQA"), ("Current Symbol", "ZQX")],  # two old symbols
])
def test_n11_an_ambiguous_block_gives_no_event(fields):
    assert rn.parse_eca(_block(fields))["events"] == []


def test_n11_a_table_boundary_ends_an_issue():
    # no issuer label in the second table: only the table boundary keeps its fields from the first issue's
    body = _alert(block="<table><tr><td>Company Name: Alpha Corp.</td><td>Current Symbol: ZQA</td></tr></table>"
                        "<table><tr><td>New Symbol: ZQB</td><td>Effective Date: March 3, 2025</td></tr></table>")
    assert rn.parse_eca(body)["events"] == []


def test_n11_one_block_gives_its_event_with_spans():
    body = _block(BASE)
    e, = rn.parse_eca(body)["events"]
    assert (e["old_code"], e["new_code"], e["old_cusip"], e["new_cusip"], e["effective_date"]) == \
        ("ZQA", "ZQB", "98765X109", "98765X109", "2025-03-03")
    assert {k: at(body, v) for k, v in e["extract"].items() if k != "security_class"} == {
        "old_code": "ZQA", "new_code": "ZQB", "old_cusip": "98765X109", "new_cusip": "98765X109", "cusip": "98765X109",
        "effective_date": "March 3, 2025"}


@pytest.mark.parametrize("title,prose,expect", [
    ("(REVISED)", "", ("correction", "confirmed")),
    ("(AMENDED: effective date)", "", ("correction", "confirmed")),
    ("(UPDATED: Symbol change withdrawn)", "", ("cancellation", "cancelled")),
    ("", "The symbol change has been withdrawn by the company.", ("original", "cancelled")),
    ("", "The symbol change is contingent on the closing of the merger.", ("original", "proposed")),
    ("(UPDATED: new date)", "", ("original", "confirmed")),
])
def test_n11_marker_and_prose_decide_apart(title, prose, expect):
    body = _alert(title, block=prose + " Company Name: Zeta Corp. CUSIP#: 98765X109 Current Symbol: ZQA "
                                       "New Symbol: ZQB Effective Date: March 3, 2025")
    e, = rn.parse_eca(body)["events"]
    assert (e["revision_action"], e["event_state"]) == expect


def test_n11_a_withdrawal_decides_only_the_change_it_names():
    other = [(k, v.replace("ZQA", "ZQC").replace("ZQB", "ZQD").replace("98765X109", "30303M102")) for k, v in BASE]
    rows = lambda f: "<table>" + "".join(f"<tr><th>{k}:</th><td>{v}</td></tr>" for k, v in f) + "</table>"  # noqa: E731
    body = _alert(block=rows(BASE) + "<p>The change from ZQA to ZQB has been withdrawn.</p>" + rows(other))
    assert [(e["old_code"], e["event_state"]) for e in rn.parse_eca(body)["events"]] == [
        ("ZQA", "cancelled"), ("ZQC", "confirmed")]
    unnamed = _alert(block=rows(BASE) + "<p>The symbol change has been withdrawn.</p>" + rows(other))
    assert rn.parse_eca(unnamed)["events"] == []                    # two changes, a withdrawal naming none: no reading


@pytest.mark.parametrize("cell", ["March 3, 2025 (expected)", "March 3, 2025 or later", "on or about March 3, 2025"])
def test_n11_the_effective_date_is_the_whole_cell(cell):
    assert rn.parse_eca(_block([(k, cell if k.startswith("Marketplace") else v) for k, v in BASE]))["events"] == []


@pytest.mark.parametrize("inner,expect", [
    ("<p>March 3, 2025</p>", [("ZQA", "confirmed")]),                      # formatting alone changes nothing
    ("March 3, 2025<br/>(subject to shareholder approval)", []),
    ("<div>March 3, 2025</div><div>WITHDRAWN</div>", []),
])
def test_n11_the_whole_enclosing_cell_is_read(inner, expect):
    body = _block([(k, inner if k.startswith("Marketplace") else v) for k, v in BASE])
    assert [(e["old_code"], e["event_state"]) for e in rn.parse_eca(body)["events"]] == expect


def test_n11_a_paragraph_value_is_read_to_the_paragraphs_end():
    body = _alert(block="Company Name: Zeta Corp. CUSIP#: 98765X109 Current Symbol: ZQA New Symbol: ZQB "
                        "Effective Date: March 3, 2025<br/>(subject to approval)")
    assert rn.parse_eca(body)["events"] == []


def test_n11_a_postponement_withholds_only_the_change_it_names():
    rows = lambda f: "<table>" + "".join(f"<tr><th>{k}:</th><td>{v}</td></tr>" for k, v in f) + "</table>"  # noqa: E731
    other = [(k, v.replace("ZQA", "ZQC").replace("ZQB", "ZQD").replace("98765X109", "30303M102")) for k, v in BASE]
    body = _alert(block=rows(BASE) + "<p>The change from ZQC to ZQD has been postponed.</p>" + rows(other))
    assert [(e["old_code"], e["event_state"]) for e in rn.parse_eca(body)["events"]] == [("ZQA", "confirmed")]
    gone = _alert(block=rows(BASE) + "<p>The symbol change from ZQA to ZQB will not take place.</p>")
    assert [e["event_state"] for e in rn.parse_eca(gone)["events"]] == ["cancelled"]


def test_n11_statements_are_weighed_together_against_every_symbol():
    rows = lambda f: "<table>" + "".join(f"<tr><th>{k}:</th><td>{v}</td></tr>" for k, v in f) + "</table>"  # noqa: E731
    other = [(k, v.replace("ZQA", "ZQC").replace("ZQB", "ZQD").replace("98765X109", "30303M102")) for k, v in BASE]
    set_aside = [(k, "March 3, 2025<br>(pending)" if k.startswith("Marketplace") else v) for k, v in other]
    # the ZQC block is set aside by its cell; a sentence about ZQC never falls onto ZQA
    body = _alert(block=rows(BASE) + "<p>The symbol change from ZQC to ZQD has been withdrawn.</p>" + rows(set_aside))
    assert [(e["old_code"], e["event_state"]) for e in rn.parse_eca(body)["events"]] == [("ZQA", "confirmed")]
    # order does not matter: a later "subject to" never undoes an earlier withdrawal
    body = _alert(block=rows(BASE) + "<p>The symbol change from ZQA to ZQB has been withdrawn. The symbol change "
                        "from ZQA to ZQB remains subject to approval.</p>")
    assert [e["event_state"] for e in rn.parse_eca(body)["events"]] == ["cancelled"]


@pytest.mark.parametrize("sentence,expect", [
    ("The symbol change from ZQA to ZQB has not yet taken place.", []),          # not yet: no reading
    ("The symbol change from ZQA to ZQB did not occur.", []),
    ("The symbol change from ZQA to ZQB is not yet effective.", []),
    ("The symbol change from ZQA to ZQB will not take place.", ["cancelled"]),   # never: cancelled
])
def test_n11_not_yet_is_withheld_never_is_cancelled(sentence, expect):
    rows = "<table>" + "".join(f"<tr><th>{k}:</th><td>{v}</td></tr>" for k, v in BASE) + "</table>"
    assert [e["event_state"] for e in rn.parse_eca(_alert(block=rows + f"<p>{sentence}</p>"))["events"]] == expect


def test_n11_a_sentence_referring_back_carries_the_change_it_refers_to():
    rows = lambda f: "<table>" + "".join(f"<tr><th>{k}:</th><td>{v}</td></tr>" for k, v in f) + "</table>"  # noqa: E731
    other = [(k, v.replace("ZQA", "ZQC").replace("ZQB", "ZQD").replace("98765X109", "30303M102")) for k, v in BASE]
    body = _alert(block="<p>The symbol change from ZQC to ZQD was announced. This action has been withdrawn.</p>"
                        + rows(BASE) + rows(other))
    assert [(e["old_code"], e["event_state"]) for e in rn.parse_eca(body)["events"]] == [
        ("ZQA", "confirmed"), ("ZQC", "cancelled")]
    loose = _alert(block="<p>Shareholders met today. Trading continues. This action has been withdrawn.</p>" + rows(BASE))
    assert [e["event_state"] for e in rn.parse_eca(loose)["events"]] == ["confirmed"]   # refers to no change


def test_n11_the_content_ignores_the_page_around_the_alert():
    a = rn.parse_eca(_alert())["content_sha256"]
    b = rn.parse_eca(_alert().replace(b"<html><title>", b"<html><!-- served 12:00 --><nav>Market open</nav><title>"))
    assert a == b["content_sha256"]
    assert a != rn.parse_eca(_alert(block="Company Name: Zeta CUSIP#: 98765X109 Current Symbol: ZQA New Symbol: ZQB "
                                          "Effective Date: March 4, 2025"))["content_sha256"]
    joined = _block(BASE)                                           # the same words, another table boundary
    divided = joined.replace(b"<tr><th>New Symbol:", b"</table><table><tr><th>New Symbol:")
    assert rn.plain_text(joined.decode())[0] == rn.plain_text(divided.decode())[0]
    assert rn.parse_eca(joined)["content_sha256"] != rn.parse_eca(divided)["content_sha256"]
