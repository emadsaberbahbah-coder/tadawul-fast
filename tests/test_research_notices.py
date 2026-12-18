"""scripts/research_notices.py 1.0.0 - the official-notice intake (build 1).

N1  the frozen conventions are pinned; the fixtures are the bytes captured (MANIFEST.json)
N2  the text reader: tags, scripts, entities, collapsed spaces, and offsets back into the document
N3  Nasdaq ECA2022-125: FB -> META, CUSIP 30303M102, effective 2022-06-09, published 2022-06-03, confirmed
N4  Nasdaq ECA2026-89: four blocks, ONE symbol change RNA -> RNAM (05370A108, 2026-02-26); Atrium's RNA (04965N104)
    is never stitched to it; the UPDATED marker is kept apart from the original publication date
N5  SEC: the 8-K's Exhibit 99.1 announces (proposed, effective 2022-06-09 - not the dateline); the 8-K's own Item
    8.01 names one symbol (no event); the 2022 10-K confirms retrospectively; Atrium's 424B3 lists a symbol (no event)
N6  states and revisions: a cancelled or corrected alert; future against past tense
N7  fetching: only a complete HTTP 200; the alert must be the one asked; the SEC needs a declared contact
N8  discovery: EDGAR full-text search lists hits and never proves absence
N9  the run: bytes once per revision, rows read back before the run row, the run row read back; counts-only report
N10 the workflow, the pin and CI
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
    ex = e["extract"]
    assert (at(body, ex["old_code"]), at(body, ex["new_code"]), at(body, ex["cusip"])) == ("FB", "META", "30303M102")
    assert at(body, ex["effective_date"]) == "June 9, 2022"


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
    assert e["revision_action"] == "original" and e["event_state"] == "confirmed"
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
    assert e["security_class"] == "Class A common stock"
    assert rn.parse_sec(fx("meta-8k-main.frag.htm"))["events"] == []   # names only the new symbol


def test_n5_meta_10k_confirms_and_atrium_listing_is_not_a_change():
    body = fx("meta-10k-2022-item5.frag.htm")
    ev = rn.parse_sec(body)["events"]
    assert [(e["old_code"], e["new_code"], e["effective_date"], e["event_state"]) for e in ev] == \
        [("FB", "META", "2022-06-09", "confirmed")]
    assert at(body, ev[0]["extract"]["old_code"]) == "FB" and at(body, ev[0]["extract"]["new_code"]) == "META"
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
    monkeypatch.setenv("TFB_SEC_USER_AGENT", "TFB research research@example.com")
    seen = []
    s = rn.read_sec("1326801/0001326801-22-000070/may312022-exhibit991.htm",
                    opener_for(Resp(200, fx("meta-8k-ex991.htm")), seen), sleep=lambda s: None)
    assert s["ok"] and s["document"]["document_id"] == "0001326801-22-000070:may312022-exhibit991.htm"
    assert s["document"]["parent_document_id"] == "0001326801-22-000070" and s["document"]["issuer_cik"] == "1326801"
    assert seen[0].full_url.endswith("/1326801/000132680122000070/may312022-exhibit991.htm")
    assert seen[0].get_header("User-agent") == "TFB research research@example.com"
    assert [e["event_state"] for e in s["events"]] == ["proposed"]


# --------------------------------------------------------------------------- N8
def test_n8_full_text_search_is_discovery_only(monkeypatch):
    monkeypatch.setenv("TFB_SEC_USER_AGENT", "TFB research research@example.com")
    ans = {"hits": {"total": {"value": 3}, "hits": [
        {"_id": "0001326801-23-000013:meta-20221231.htm", "_source": {"form": "10-K", "file_date": "2023-02-02", "ciks": ["0001326801"]}}]}}
    s = rn.efts_search('"ticker symbol"', "10-K", "2023-01-01", "2023-03-31", opener_for(Resp(200, json.dumps(ans).encode())))
    assert s["ok"] and s["hits"][0] == {"accession": "0001326801-23-000013", "file": "meta-20221231.htm", "form": "10-K",
                                        "file_date": "2023-02-02", "ciks": ["1326801"]}
    assert s["complete"] is False                                        # 1 hit of 3: the list is not complete
    failed = rn.efts_search("x", "", "", "", opener_for(Resp(500, b"")))
    assert failed == {"ok": False, "http": 500, "hits": [], "total": None}
    assert rn.efts_search("x", "", "", "", opener_for(Resp(200, b"[]")))["ok"] is False


# --------------------------------------------------------------------------- N9
class Store:
    """BigQuery as the run sees it: loads land in tables; read-backs return them as REST text."""

    def __init__(self):
        self.tables, self.ensured = {}, []

    def load(self, s, p, d, loc, table, day, rows, run_id, **k):
        self.tables.setdefault(table, []).extend([dict(r) for r in rows])
        return len(rows)

    def query(self, session, project, location, sql, label=None):
        if "SELECT DISTINCT d.document_version_id" in sql:
            ids = set(re.findall(r"'([0-9a-f]{32})'", sql))
            return [{"document_version_id": r["document_version_id"]} for r in self.tables.get(rn.TABLE_DOCS, [])
                    if r["document_version_id"] in ids]
        run = re.search(r"notice_run = '([^']+)'", sql).group(1)
        table = re.search(r"`p\.d\.(\w+)`", sql).group(1)
        rest = lambda v: v if v is None or isinstance(v, str) else ("true" if v is True else "false" if v is False else str(v))  # noqa: E731
        return [{k: rest(v) for k, v in r.items()} for r in self.tables.get(table, []) if r["notice_run"] == run]


def run_main(monkeypatch, tmp_path, store, *args, opener=None):
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("TFB_BQ_DATASET", "d")
    monkeypatch.setattr(rn.cs, "query_all", store.query)
    monkeypatch.setattr(rn.asd, "ensure_table", lambda *a, **k: store.ensured.append(a[3]))
    monkeypatch.setattr(rn.asd, "load", store.load)
    out = tmp_path / "r.json"
    rc = rn.main(["--out", str(out), *args], session=object(), opener=opener, sleep=lambda s: None)
    return rc, (json.loads(out.read_text()) if out.exists() else None)


def by_url():
    pages = {"ECA2022-125": fx("eca2022-125.frag.html"), "ECA2026-89": fx("eca2026-89.frag.html")}

    def op(req, timeout):
        key = req.full_url.rsplit("=", 1)[-1]
        return Resp(200, pages[key]) if key in pages else Resp(404, b"")
    return op


def test_n9_a_run_records_once_and_reads_back(monkeypatch, tmp_path, capsys):
    store = Store()
    rc, rep = run_main(monkeypatch, tmp_path, store, "--eca", "ECA2022-125,ECA2026-89,ECA2026-90", "--write", opener=by_url())
    assert rc == 0 and rep["recorded"] is True and rep["documents"] == 2 and rep["failed"] == 1 and rep["events"] == 2
    assert [len(store.tables[t]) for t in (rn.TABLE_DOCS, rn.TABLE_EVENTS, rn.TABLE_RUNS)] == [2, 2, 1]
    runrow = store.tables[rn.TABLE_RUNS][0]
    assert runrow["documents_rows"] == 2 and runrow["events_rows"] == 2 and runrow["config_sha256"] == rn.CONFIG_SHA256
    assert runrow["report_sha256"] == hashlib.sha256(runrow["report"].encode()).hexdigest()
    log = capsys.readouterr().err
    assert "FB" not in log and "META" not in log and "RNA" not in log                 # counts only
    # the same revisions again: stored once; the second run records no document and no event
    rc2, rep2 = run_main(monkeypatch, tmp_path, store, "--eca", "ECA2022-125", "--write", opener=by_url())
    assert rc2 == 0 and len(store.tables[rn.TABLE_DOCS]) == 2 and len(store.tables[rn.TABLE_EVENTS]) == 2
    assert store.tables[rn.TABLE_RUNS][1]["documents_rows"] == 0


@pytest.mark.parametrize("fault", ["lost_event", "changed_event", "changed_run"])
def test_n9_nothing_unverified_is_published(monkeypatch, tmp_path, fault):
    store = Store()
    real = store.query

    def query(session, project, location, sql, label=None):
        rows = real(session, project, location, sql, label)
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
    assert "tests/test_research_notices.py" in (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    assert "research_identity_notices" not in rn.SPECS and set(rn.SPECS) == {rn.TABLE_DOCS, rn.TABLE_EVENTS, rn.TABLE_RUNS}
