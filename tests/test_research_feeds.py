"""scripts/research_feeds.py 1.0.0 - the official T1 feed collector (registry 1.1.0; design frozen 19 Dec 2026).

F0  pins: version, the thirteen approved endpoints, the deployment list, CI and the workflow
F1  P8: no declared User-Agent, no network
F2  P2: the RFC 9309 matcher (the four reproduced failures of urllib.robotparser) and the robots HTTP policy
F3  P2: a host cooldown persists across runs
F4  P1: validation before collection, revalidation at six days, a failed revalidation suspends at once, a
    superseded or tampered validation is not relied on, a validation older than seven days does not qualify
F5  parsing: truncated, malformed, DTD, unsupported format, redirect not followed
F6  P5: repeated guids, consecutive CPI releases on one URL, one announcement in two BLS feeds, a corrected item
F7  P6: metadata-only payload never leaves memory; raw_permitted bodies kept
F8  P3: first run partial, overlap unproven, a pinned old item hiding a gap, no overlap
F9  evidence: known revisions not stored again, damaged history recovered, a failed read-back publishes nothing
F10 one UTC instant decides the permission across midnight; missed sweeps; no reserved-word columns
Synthetic feeds only; no network, no BigQuery.
"""
from __future__ import annotations

import datetime as dt
import email.message
import json
import re
import sys
import urllib.error
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import research_feeds as rf  # noqa: E402

UA = "TFBFeed/1.0 (Synthetic Tester tester@example.com)"
NOW = dt.datetime(2026, 12, 19, 21, 17, 5, tzinfo=dt.timezone.utc)
HOSTS = ("www.federalreserve.gov", "www.bis.org", "data.bis.org", "www.bls.gov")


def fed(items):
    body = "".join(
        f"<item><title>{t} </title><link><![CDATA[{u}]]></link><guid><![CDATA[{u}]]></guid>"
        f"<description><![CDATA[Board text {t}]]></description><category>Monetary Policy</category>"
        f"<pubDate><![CDATA[{d}]]></pubDate></item>" for t, u, d in items)
    return ("\ufeff<?xml version=\"1.0\" encoding=\"utf-8\"?><rss version=\"2.0\"><channel><title>FRB</title>"
            "<link>https://www.federalreserve.gov/feeds/feeds.htm</link><description>d</description>"
            f"{body}</channel></rss>").encode("utf-8")


def fed_default(n=3, day=9):
    return fed([(f"Synthetic statement {i}", f"https://www.federalreserve.gov/newsevents/pressreleases/x2026120{i}a.htm",
                 f"Wed, {day} Dec 2026 1{i}:00:00 GMT") for i in range(n)])


def bis1(items):
    body = "".join(
        f"<item rdf:about=\"{u}\"><title>{t}</title><link>{u}</link><description>ZZLEAK summary {t}</description>"
        f"<dc:date>{d}</dc:date><cb:speech><cb:occurrenceDate>2026-12-07</cb:occurrenceDate>"
        f"<cb:institutionAbbrev>BDF</cb:institutionAbbrev><cb:person type=\"speaker\">"
        f"<cb:nameAsWritten>A. Speaker</cb:nameAsWritten></cb:person></cb:speech></item>" for t, u, d in items)
    return ("<?xml version=\"1.0\"?><rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\" "
            "xmlns=\"http://purl.org/rss/1.0/\" xmlns:dc=\"http://purl.org/dc/elements/1.1/\" "
            "xmlns:cb=\"http://www.cbwiki.net/wiki/index.php/Specification_1.1\">"
            "<channel rdf:about=\"https://www.bis.org/doclist/x.rss\"><title>BIS</title>"
            f"<link>https://www.bis.org</link><description>d</description></channel>{body}</rdf:RDF>").encode()


def bis_default(kind="r"):
    return bis1([(f"Synthetic speech {i}", f"https://www.bis.org/review/{kind}26121{i}a.htm", f"2026-12-1{i}T09:00:00Z")
                 for i in range(3)])


def stats(items):
    body = "".join(f"<item><title>{t}</title><description>ZZLEAK stats</description><link>{g}</link>"
                   f"<guid isPermaLink=\"true\">{g}</guid><category>{c}</category><pubDate>{d}</pubDate></item>"
                   for t, g, c, d in items)
    return (f"<rss version=\"2.0\"><channel><title>BIS statistics</title><link>https://data.bis.org</link>"
            f"<description>d</description>{body}</channel></rss>").encode()


def stats_default():
    g = "https://data.bis.org/topics/XRU"
    return stats([("Bilateral exchange rates, 2026-10 / Daily and monthly data", g, "XRU",
                   "Thu, 26 Nov 2026 10:00:00 GMT"),
                  ("Bilateral exchange rates, 2026-11 / Daily and monthly data", g, "XRU",
                   "Thu, 03 Dec 2026 10:00:00 GMT")])


def atom(entries):
    body = "".join(
        f"<entry><title>{t}</title><link href=\"{u}\"/><id>{i}</id><content type=\"html\">table {t}</content>"
        f"<published>{d}</published><updated>{d}</updated><category term=\"CPI\"/></entry>" for t, u, i, d in entries)
    return (f"<feed xmlns=\"http://www.w3.org/2005/Atom\"><id>bls</id><title>BLS</title>"
            f"<updated>2026-12-10T08:30:00-05:00</updated>{body}</feed>").encode()


def bls_default(code="cpi"):
    return atom([(f"{code} November", f"https://www.bls.gov/news.release/archives/{code}_12102026.htm",
                  f"{code}-2026_12_10__08_00_44", "2026-12-10T08:30:00-05:00"),
                 (f"{code} October", f"https://www.bls.gov/news.release/archives/{code}_11102026.htm",
                  f"{code}-2026_11_10__07_55_47", "2026-11-10T08:30:00-05:00")])


def bls_latest():
    return ("<rss version=\"2.0\" xmlns:dc=\"http://purl.org/dc/elements/1.1/\"><channel><title>BLS</title>"
            "<link>https://www.bls.gov</link><description>d</description><item><title>Major Economic Indicators "
            "Latest Numbers</title><link>https://www.bls.gov/bls/</link><description>numbers</description>"
            "<pubDate>Thu, 17 Dec 2026 08:30:36 -0500</pubDate></item></channel></rss>").encode()


def default_bodies():
    b = {}
    for ep in rf.feed_registry(NOW)[1]:
        u, s = ep["url"], ep["source_id"]
        if s == "federal_reserve_board":
            b[u] = fed_default()
        elif s == "bis_statistics":
            b[u] = stats_default()
        elif s.startswith("bis"):
            b[u] = bis_default("p" if s == "bis_press" else "r")
        elif u.endswith("bls_latest.rss"):
            b[u] = bls_latest()
        else:
            b[u] = bls_default(u.rsplit("/", 1)[1].split(".")[0])
    return b


class Resp:
    def __init__(self, status, data, headers=None):
        self.status, self._data = status, data
        self.headers = {"Content-Length": str(len(data)), **(headers or {})}

    def read(self, n=-1):
        return self._data

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class World:
    def __init__(self):
        self.bodies = default_bodies()
        self.robots = {h: (404, b"") for h in HOSTS}
        self.special = {}                      # url -> (status, body, headers)
        self.urls, self.loads, self.sql = [], [], []
        self.tamper = None

    def opener(self, req, timeout):
        url = req.full_url
        self.urls.append(url)
        assert req.headers.get("User-agent") == UA
        if url.endswith("/robots.txt"):
            host = url.split("/")[2]
            st, body = self.robots[host][:2]
            heads = self.robots[host][2] if len(self.robots[host]) > 2 else {}
        elif url in self.special:
            st, body, heads = self.special[url]
        else:
            st, body, heads = 200, self.bodies[url], {}
        if st != 200:
            msg = email.message.Message()
            for k, v in heads.items():
                msg[k] = v
            raise urllib.error.HTTPError(url, st, "x", msg, None)
        return Resp(st, body, heads)

    def committed(self):
        return {r["feed_run"] for t, rs in self.loads if t == rf.TABLE_RUNS for r in rs}

    def table(self, name):
        return [r for t, rs in self.loads if t == name for r in rs]

    def query(self, sql):
        self.sql.append(sql)
        cast = lambda r: {k: (str(v) if isinstance(v, int) and not isinstance(v, bool) else v)  # noqa: E731
                          for k, v in r.items()}
        if f"{rf.TABLE_VALIDATION}` AS x WHERE x.registry_sha256" in sql:
            sha = sql.split("registry_sha256 = '")[1].split("'")[0]
            return [cast(r) for r in self.table(rf.TABLE_VALIDATION) if r["registry_sha256"] == sha]
        if "MAX(x.cooldown_until)" in sql:
            per = {}
            for r in self.table(sql.split("`p.d.")[1].split("`")[0]):
                if r.get("cooldown_until"):
                    per[r["host"]] = max(per.get(r["host"], ""), r["cooldown_until"])
            return [{"host": h, "until": u} for h, u in per.items()]
        if "x.validation_id IN (" in sql:
            ids = set(re.findall(r"'([^']+)'", sql.split("IN (")[1]))
            return [cast(r) for r in self.table(rf.TABLE_VALIDATION) if r["validation_id"] in ids]
        if "ORDER BY x.started_at DESC LIMIT 50" in sql:
            return [{"feed_run": r["feed_run"], "started_at": r["started_at"]} for r in self.table(rf.TABLE_RUNS)]
        if "WHERE c.fetch_complete" in sql:
            starts = {r["feed_run"]: r["started_at"] for r in self.table(rf.TABLE_RUNS)}
            rows = [{"feed_run": c["feed_run"], "endpoint_url": c["endpoint_url"], "started_at": starts[c["feed_run"]]}
                    for c in self.table(rf.TABLE_COVERAGE) if c["fetch_complete"] and c["feed_run"] in starts]
            return sorted(rows, key=lambda r: r["started_at"], reverse=True)
        if "SELECT DISTINCT x.item_id, x.revision_id, x.feed_run FROM" in sql:
            return [{"item_id": r["item_id"], "revision_id": r["revision_id"], "feed_run": r["feed_run"]}
                    for r in self.table(rf.TABLE_ITEMS) if r["feed_run"] in self.committed()]
        if "SELECT DISTINCT x.item_id, x.revision_id, x.feed_run, FORMAT_TIMESTAMP" in sql:
            return [{"item_id": r["item_id"], "revision_id": r["revision_id"], "feed_run": r["feed_run"],
                     "published_at": r["published_at"]}
                    for r in self.table(rf.TABLE_ITEMS) if r["feed_run"] in self.committed()]
        run = sql.split("x.feed_run = '")[1].split("'")[0]
        table = sql.split("`p.d.")[1].split("`")[0]
        out = [cast(r) for r in self.table(table) if r["feed_run"] == run]
        return self.tamper(table, out) if self.tamper else out

    def load(self, s, p, d, loc, table, day, rows, run_id, **k):
        self.loads.append((table, [dict(r) for r in rows]))
        return len(rows)


def go(monkeypatch, tmp_path, w, *args, now=NOW, ua=UA, clock=None):
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("TFB_BQ_DATASET", "d")
    monkeypatch.setenv("TFB_RESEARCH_FEEDS", "on")
    if ua is None:
        monkeypatch.delenv("TFB_FEED_USER_AGENT", raising=False)
    else:
        monkeypatch.setenv("TFB_FEED_USER_AGENT", ua)
    monkeypatch.setattr(rf.cs, "query_all", lambda session, project, location, sql, label=None: w.query(sql))
    monkeypatch.setattr(rf.asd, "ensure_table", lambda *a, **k: False)
    monkeypatch.setattr(rf.asd, "load", w.load)
    out = tmp_path / "f.json"
    code = rf.main(["--out", str(out), *args], session=object(), opener=w.opener, sleep=lambda s: None,
                   now_fn=clock or (lambda: now))
    return code, (json.loads(out.read_text()) if out.exists() else None)


def last_run(w):
    return w.table(rf.TABLE_RUNS)[-1]["feed_run"]


def cov(w, run=None):
    run = run or last_run(w)
    return {c["endpoint_url"]: c for c in w.table(rf.TABLE_COVERAGE) if c["feed_run"] == run}


def url_of(source, suffix=""):
    return next(e["url"] for e in rf.feed_registry(NOW)[1] if e["source_id"] == source and e["url"].endswith(suffix))


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def unexpected(*a, **k):
        pytest.fail("unexpected live access")
    monkeypatch.setattr(rf.ams, "make_session", unexpected)


# --------------------------------------------------------------------------- F0
def test_f0_pins_endpoints_and_ci():
    assert rf.__version__ == "1.0.0"
    sha, eps, susp = rf.feed_registry(NOW)
    assert sha == rf.rn.SOURCES_SHA256 and not susp
    assert len(eps) == 13 and {e["source_id"] for e in eps} == set(rf.SOURCES)
    assert {e["host"] for e in eps} == set(HOSTS)
    assert '("research_feeds", "1.0.0", "research feeds")' in (ROOT / "scripts" / "verify_deployment.py").read_text()
    assert "tests/test_research_feeds.py" in (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    wf = (ROOT / ".github" / "workflows" / "research_feeds.yml").read_text()
    assert 'cron: "17 */3 * * *"' in wf and "cancel-in-progress: false" in wf
    assert "contents: read" in wf and "contents: write" not in wf
    assert "TFB_FEED_USER_AGENT: ${{ vars.TFB_FEED_USER_AGENT }}" in wf


def test_f0_no_column_is_a_reserved_word_of_googlesql():
    reserved = {"all", "and", "any", "array", "as", "asc", "at", "between", "by", "case", "cast", "collate",
                "contains", "create", "cross", "cube", "current", "default", "define", "desc", "distinct", "else",
                "end", "enum", "escape", "except", "exclude", "exists", "extract", "false", "fetch", "following",
                "for", "from", "full", "group", "grouping", "groups", "hash", "having", "if", "ignore", "in", "inner",
                "intersect", "interval", "into", "is", "join", "lateral", "left", "like", "limit", "lookup", "merge",
                "natural", "new", "no", "not", "null", "nulls", "of", "on", "or", "order", "outer", "over",
                "partition", "preceding", "proto", "qualify", "range", "recursive", "respect", "right", "rollup",
                "rows", "select", "set", "some", "struct", "tablesample", "then", "to", "treat", "true", "unbounded",
                "union", "unnest", "using", "when", "where", "window", "with", "within"}
    assert not [f["name"] for s in rf.SCHEMAS.values() for f in s if f["name"].lower() in reserved]


# --------------------------------------------------------------------------- F1
@pytest.mark.parametrize("ua", [None, "", "TFBFeed/1.0", "Mozilla/5.0 (x@y.com)", "TFBFeed/1.0 (no contact)",
                                "TFBFeed/1.0 (a b@c.d)\r\nX: y"])
def test_f1_no_declared_agent_no_network(monkeypatch, tmp_path, ua):
    w = World()
    code, _ = go(monkeypatch, tmp_path, w, "--write", ua=ua)
    assert code == 1 and not w.urls and not w.loads


def test_f1_the_contact_never_reaches_a_row_or_the_report(monkeypatch, tmp_path, capsys):
    w = World()
    code, view = go(monkeypatch, tmp_path, w, "--write")
    assert code == 0
    blob = json.dumps(w.loads) + json.dumps(view) + capsys.readouterr().out
    assert "tester@example.com" not in blob and "Synthetic Tester" not in blob


# --------------------------------------------------------------------------- F2
@pytest.mark.parametrize("text,url,allowed", [
    ("User-agent: *\nAllow: /feeds/\nDisallow: /feeds/press", "https://h/feeds/press_monetary.xml", False),
    ("User-agent: *\nDisallow: /*.xml$", "https://h/feeds/a.xml", False),
    ("User-agent: *\nDisallow: /*.xml$", "https://h/feeds/a.xml?x=1", True),
    ("User-agent: TFBFeed\nAllow: /\n\nUser-agent: tfbfeed\nDisallow: /feeds/", "https://h/feeds/a.xml", False),
    ("User-agent: *\nDisallow: /feeds\nAllow: /feeds", "https://h/feeds/a.xml", True),
    ("User-agent: *\nDisallow: /\n\nUser-agent: TFBFeed\nAllow: /feeds/", "https://h/feeds/a.xml", True),
    ("User-agent: *\nDisallow: /\n\nUser-agent: TFBFeed\nAllow: /feeds/", "https://h/other", True),
    ("User-agent: other\nDisallow: /\n\nUser-agent: *\nDisallow: /x/", "https://h/feeds/a.xml", True),
    ("Disallow: /\nUser-agent: *\nAllow: /", "https://h/feeds/a.xml", True),
    ("User-agent: a\nUser-agent: TFBFeed\nSitemap: https://h/s.xml\nDisallow: /feeds/", "https://h/feeds/a", False),
    ("User-agent: *\nDisallow: /", "https://h/robots.txt", True),
    ("User-agent: *\nDisallow:", "https://h/feeds/a.xml", True),
    ("User-agent: *\nDisallow: /fe%65ds/", "https://h/feeds/a.xml", False),
])
def test_f2_rfc9309_matching(text, url, allowed):
    assert rf.robots_decide(text, rf.UA_TOKEN, url)[0] is allowed


@pytest.mark.parametrize("got,decision", [
    ({"ok": True, "http": 200, "body": b"User-agent: *\nDisallow: /feeds/"}, "block"),
    ({"ok": True, "http": 200, "body": b"User-agent: *\nDisallow: /private/"}, "allow"),
    ({"ok": True, "http": 200, "body": b"\xff\xfe\x00bad"}, "block"),
    ({"ok": False, "http": 404, "body": b""}, "allow"),
    ({"ok": False, "http": 410, "body": b""}, "allow"),
    ({"ok": False, "http": 401, "body": b""}, "block"),
    ({"ok": False, "http": 403, "body": b""}, "block"),
    ({"ok": False, "http": 418, "body": b""}, "block"),
    ({"ok": False, "http": 301, "body": b""}, "block"),
    ({"ok": False, "http": 503, "body": b""}, "block"),
    ({"ok": False, "http": None, "body": b""}, "block"),
    ({"ok": False, "http": 200, "body": b""}, "block"),
    ({"ok": False, "http": 429, "body": b"", "retry_after": 120.0}, "suspend"),
])
def test_f2_robots_http_policy(got, decision):
    pol = rf.robots_policy(got, rf.UA_TOKEN, "https://h/feeds/a.xml", NOW)
    assert pol["decision"] == decision
    if got["http"] == 418:
        assert "pending review" in pol["rule"]
    if decision == "suspend":
        assert pol["cooldown_until"] == rf._stamp(NOW + dt.timedelta(seconds=120))


def test_f2_a_robots_block_is_rights_blocked_and_never_fetches(monkeypatch, tmp_path):
    w = World()
    w.robots["www.bis.org"] = (200, b"User-agent: *\nDisallow: /doclist/")
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    c = cov(w)
    bis = [u for u in c if "www.bis.org" in u]
    assert bis and all(c[u]["status"] == "not_validated" and "disallow" in c[u]["reason"] for u in bis)
    assert not [u for u in w.urls if "www.bis.org/doclist" in u]
    assert all(c[u]["status"] == "collected" for u in c if "www.bis.org" not in u)
    assert sum(u.endswith("robots.txt") for u in w.urls) == 4                 # once a host a run


def test_f2_robots_checked_again_at_collection_and_an_oversized_file_blocks(monkeypatch, tmp_path):
    w = World()
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0                   # validated
    w.robots["www.bis.org"] = (200, b"User-agent: *\nDisallow: /doclist/")
    w.urls.clear()
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=3))[0] == 0
    c = cov(w)
    assert all(c[u]["status"] == "rights_blocked" for u in c if "www.bis.org" in u)
    assert not [u for u in w.urls if "www.bis.org/doclist" in u]
    big = b"User-agent: *\nAllow: /\n" + b"# padding\n" * 60000
    pol = rf.robots_policy({"ok": True, "http": 200, "body": big}, rf.UA_TOKEN, "https://h/a", NOW)
    assert pol["decision"] == "block" and "limit" in pol["rule"]


# --------------------------------------------------------------------------- F3
def test_f3_a_host_cooldown_persists_across_runs(monkeypatch, tmp_path):
    w = World()
    w.robots["www.bls.gov"] = (429, b"", {"Retry-After": "7200"})
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    c = cov(w)
    assert all(c[u]["status"] == "cooldown" for u in c if "bls.gov" in u)
    w.robots["www.bls.gov"] = (404, b"")
    w.urls.clear()
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=1))[0] == 0
    assert not [u for u in w.urls if "bls.gov" in u]                        # no request while cooling down
    assert all(cov(w)[u]["status"] == "cooldown" for u in cov(w) if "bls.gov" in u)
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=3))[0] == 0
    assert all(cov(w)[u]["status"] == "collected" for u in cov(w) if "bls.gov" in u)


def test_f3_a_feed_429_cools_its_host(monkeypatch, tmp_path):
    w = World()
    u = url_of("federal_reserve_board", "press_monetary.xml")
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0                   # validated
    w.special[u] = (429, b"", {"Retry-After": "600"})
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=3))[0] == 0
    assert cov(w)[u]["status"] == "cooldown"
    fetch = [f for f in w.table(rf.TABLE_FETCHES) if f["url"] == u and f["http"] == 429][0]
    assert fetch["cooldown_until"] and fetch["retry_after"] == 600


# --------------------------------------------------------------------------- F4
def test_f4_validation_comes_first_and_is_read_back(monkeypatch, tmp_path):
    w = World()
    code, view = go(monkeypatch, tmp_path, w, "--write")
    assert code == 0 and view["validated_now"] == 13 and view["statuses"]["collected"] == 13
    vals = w.table(rf.TABLE_VALIDATION)
    assert len(vals) == 13 and all(v["passed"] and v["row_sha256"] == rf.validation_sha(v) for v in vals)
    assert all(v["registry_sha256"] == rf.rn.SOURCES_SHA256 and v["ua_token"] == "TFBFeed" for v in vals)
    assert [t for t, _ in w.loads].index(rf.TABLE_VALIDATION) < [t for t, _ in w.loads].index(rf.TABLE_FETCHES)
    w.urls.clear()
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(days=5))[0] == 0
    assert len(w.table(rf.TABLE_VALIDATION)) == 13                            # not due yet
    assert sum("robots.txt" not in u for u in w.urls) == 13                   # one request an endpoint
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(days=6))[0] == 0
    assert len(w.table(rf.TABLE_VALIDATION)) == 26                            # revalidated at six days


def test_f4_a_failed_revalidation_suspends_at_once(monkeypatch, tmp_path):
    w = World()
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    u = url_of("bls", "cpi.rss")
    w.special[u] = (500, b"", {})
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(days=6))[0] == 0
    assert cov(w)[u]["status"] == "not_validated" and "validation failed" in cov(w)[u]["reason"]
    del w.special[u]
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(days=6, hours=3))[0] == 0
    assert cov(w)[u]["status"] == "not_validated"                            # the failure stands until revalidated


def test_f4_validate_only_records_and_collects_nothing(monkeypatch, tmp_path):
    w = World()
    code, view = go(monkeypatch, tmp_path, w, "--validate", "--write")
    assert code == 0 and view["validated"] == 13 and view["passed"] == 13
    assert not w.table(rf.TABLE_RUNS) and not w.table(rf.TABLE_ITEMS)


def test_f4_superseded_tampered_and_stale_validations_do_not_qualify():
    good = rf.validate_endpoint({"source_id": "bls", "url": "https://www.bls.gov/feed/cpi.rss"},
                                {"decision": "allow", "rule": "x", "robots_http": 404, "robots_sha256": None},
                                {"ok": True, "body": bls_default(), "http": 200, "final_url": "u", "bytes": 1,
                                 "content_type": "application/atom+xml", "sha256": "0" * 64}, rf.rn.SOURCES_SHA256,
                                NOW, "rf-20261219T211705Z-00000000")
    assert good["passed"] and rf.latest_validations([good])[good["endpoint_url"]] is not None
    bad = dict(good, passed=False, row_sha256=good["row_sha256"])             # changed without its hash
    assert rf.latest_validations([bad]) == {}
    assert rf.eligibility(good, NOW + dt.timedelta(days=7, seconds=1))[:2] == (False, True)
    assert rf.eligibility(good, NOW + dt.timedelta(days=5))[:2] == (True, False)
    failed = dict(good, passed=False, validation_id="v-later", validated_at=rf._stamp(NOW + dt.timedelta(hours=1)))
    failed["row_sha256"] = rf.validation_sha(failed)
    assert rf.latest_validations([good, failed])[good["endpoint_url"]]["validation_id"] == "v-later"


def test_f4_a_validation_under_another_registry_is_not_used(monkeypatch, tmp_path):
    w = World()
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    for v in w.table(rf.TABLE_VALIDATION):
        v["registry_sha256"] = "9" * 64                                       # recorded under another version
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=3))[0] == 0
    assert len(w.table(rf.TABLE_VALIDATION)) == 26                            # validated again under this one


# --------------------------------------------------------------------------- F5
@pytest.mark.parametrize("special,why", [
    ((200, b"<rss version=\"2.0\"><channel><item>", {}), "malformed XML"),
    ((200, b"<!DOCTYPE x [<!ENTITY a \"b\">]><rss version=\"2.0\"><channel/></rss>", {}), "DTD"),
    ((200, b"<html><body>not a feed</body></html>", {}), "unsupported"),
    ((200, fed_default(), {"Content-Length": "999999"}), "framing"),
    ((301, b"", {"Location": "https://elsewhere.example/feed"}), "HTTP 301"),
])
def test_f5_bad_answers_fail_never_guess(monkeypatch, tmp_path, special, why):
    w = World()
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    u = url_of("federal_reserve_board", "press_monetary.xml")
    w.special[u] = special
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=3))[0] == 0
    c = cov(w)[u]
    assert c["status"] == "failed" and why in c["reason"] and not c["fetch_complete"]
    f = [x for x in w.table(rf.TABLE_FETCHES) if x["url"] == u][-1]
    assert f["final_url"] == u and not [x for x in w.urls if "elsewhere" in x]


def test_f5_truncated_gzip_is_refused():
    import gzip as _gz

    class R(Resp):
        pass
    data = _gz.compress(fed_default())[:-8]
    got = rf.fetch("https://h/f.xml", UA, lambda req, t: R(200, data, {"Content-Encoding": "gzip"}), lambda: NOW)
    assert not got["ok"] and got["body"] == b""
    good = _gz.compress(fed_default())
    got = rf.fetch("https://h/f.xml", UA, lambda req, t: R(200, good, {"Content-Encoding": "gzip"}), lambda: NOW)
    assert got["ok"] and got["body"] == fed_default()


# --------------------------------------------------------------------------- F6
def test_f6_identity_rules():
    st = rf.identify("bis_statistics", "metadata_only", rf.parse_feed(stats_default(), "https://data.bis.org/")["items"])
    assert len({i["item_id"] for i in st}) == 2 and {i["id_basis"] for i in st} == {"fallback"}
    assert {i["announcement_key"] for i in st} == {"bis|statistics|XRU|2026-10", "bis|statistics|XRU|2026-11"}
    one = rf.identify("bis_statistics", "metadata_only",
                      rf.parse_feed(stats([("Bilateral exchange rates, 2026-12 / x", "https://data.bis.org/topics/XRU",
                                            "XRU", "Thu, 07 Jan 2027 10:00:00 GMT")]), "https://data.bis.org/")["items"])
    assert one[0]["item_id"] not in {i["item_id"] for i in st}               # a lone guid still never identifies
    nov = rf.identify("bis_statistics", "metadata_only",
                      rf.parse_feed(stats([("Bilateral exchange rates, 2026-11 / x", "https://data.bis.org/topics/XRU",
                                            "XRU", "Thu, 03 Dec 2026 10:00:00 GMT")]), "https://data.bis.org/")["items"])
    assert nov[0]["item_id"] != one[0]["item_id"] and nov[0]["id_basis"] == "fallback"
    same_url = atom([("CPI Nov", "https://www.bls.gov/news.release/cpi.nr0.htm", "cpi-2026_12_10__08_00_44",
                      "2026-12-10T08:30:00-05:00"),
                     ("CPI Oct", "https://www.bls.gov/news.release/cpi.nr0.htm", "cpi-2026_11_10__07_55_47",
                      "2026-11-10T08:30:00-05:00")])
    its = rf.identify("bls", "raw_permitted", rf.parse_feed(same_url, "https://www.bls.gov/feed/cpi.rss")["items"])
    assert len({i["item_id"] for i in its}) == 2 and all(i["announcement_key"] is None for i in its)
    ok = rf.identify("bls", "raw_permitted", rf.parse_feed(bls_default(), "https://www.bls.gov/feed/cpi.rss")["items"])
    assert [i["announcement_key"] for i in ok] == ["bls|cpi|2026-12-10", "bls|cpi|2026-11-10"]
    mismatch = atom([("x", "https://www.bls.gov/news.release/archives/cpi_12102026.htm", "cpi-2026_11_10__07_55_47",
                      "2026-12-10T08:30:00-05:00")])
    assert rf.identify("bls", "raw_permitted", rf.parse_feed(mismatch, "u")["items"])[0]["announcement_key"] is None
    latest = rf.identify("bls", "raw_permitted", rf.parse_feed(bls_latest(), "https://www.bls.gov/feed/")["items"])
    assert latest[0]["id_basis"] == "fallback" and latest[0]["announcement_key"] is None
    dup = fed([("A", "https://www.federalreserve.gov/x.htm", "Wed, 9 Dec 2026 19:00:00 GMT"),
               ("B", "https://www.federalreserve.gov/x.htm", "Wed, 9 Dec 2026 19:00:00 GMT")])
    d = rf.identify("federal_reserve_board", "raw_permitted", rf.parse_feed(dup, "https://www.federalreserve.gov/")["items"])
    assert {i["id_basis"] for i in d} == {"fallback"} and len({i["item_id"] for i in d}) == 2
    assert all(i["announcement_key"] is None for i in d)


def test_f6_relative_links_opaque_ids_and_dates():
    body = atom([("x", "../news.release/archives/cpi_12102026.htm", "CPI-Case_Kept", "2026-12-10")])
    body = body.replace(b"<link href=", b"<link rel=\"self\" href=\"https://www.bls.gov/feed/self.xml\"/><link href=")
    it = rf.parse_feed(body, "https://www.bls.gov/feed/cpi.rss")["items"][0]
    assert it["link"] == "https://www.bls.gov/news.release/archives/cpi_12102026.htm"
    assert it["native_id"] == "CPI-Case_Kept" and it["published_precision"] == "day"
    fedi = rf.parse_feed(fed_default(1), "https://www.federalreserve.gov/")["items"][0]
    assert fedi["published_at"] == "2026-12-09T10:00:00.000000Z" and fedi["title"] == "Synthetic statement 0"
    naive = rf.parse_feed(fed([("A", "https://www.federalreserve.gov/a.htm", "Wed, 9 Dec 2026 19:00:00 -0000")]), "u")
    assert naive["items"][0]["published_at"] is None and naive["items"][0]["published_precision"] == "none"
    sp = rf.parse_feed(bis_default(), "https://www.bis.org/")["items"][0]
    assert (sp["issuing_institution"], sp["speaker"], sp["occurrence_date"]) == ("BDF", "A. Speaker", "2026-12-07")


def test_f6_one_announcement_in_two_bls_feeds_counts_once(monkeypatch, tmp_path):
    w = World()
    cpi, emp = url_of("bls", "cpi.rss"), url_of("bls", "empsit.rss")
    w.bodies[emp] = bls_default("cpi")                                        # the same release in a second feed
    code, view = go(monkeypatch, tmp_path, w, "--write")
    assert code == 0
    items = [i for i in w.table(rf.TABLE_ITEMS) if i["announcement_key"] == "bls|cpi|2026-12-10"]
    assert len(items) == 1
    rec = [r for r in w.table(rf.TABLE_RECEIPTS) if r["item_id"] == items[0]["item_id"]]
    assert {r["endpoint_url"] for r in rec} == {cpi, emp}


def test_f6_a_corrected_item_keeps_its_identity(monkeypatch, tmp_path):
    w = World()
    u = url_of("federal_reserve_board", "press_monetary.xml")
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    first = {i["item_id"]: i["revision_id"] for i in w.table(rf.TABLE_ITEMS) if i["source_id"] == "federal_reserve_board"}
    w.bodies[u] = fed([("Synthetic statement 0 (corrected)",
                        "https://www.federalreserve.gov/newsevents/pressreleases/x20261200a.htm",
                        "Wed, 9 Dec 2026 10:00:00 GMT")])
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=3))[0] == 0
    new = [i for i in w.table(rf.TABLE_ITEMS) if i["feed_run"] == last_run(w)]
    assert len(new) == 1 and new[0]["item_id"] in first and new[0]["revision_id"] != first[new[0]["item_id"]]


# --------------------------------------------------------------------------- F7
def test_f7_metadata_only_never_leaves_memory_raw_permitted_kept(monkeypatch, tmp_path, capsys):
    w = World()
    code, view = go(monkeypatch, tmp_path, w, "--write")
    assert code == 0
    blob = json.dumps(w.loads) + json.dumps(view) + capsys.readouterr().out
    assert "ZZLEAK" not in blob
    for f in w.table(rf.TABLE_FETCHES):
        if f["kind"] == "feed" and f["source_id"].startswith("bis"):
            assert f["body_gz_b64"] is None and f["replayable"] is False and f["response_sha256"]
        if f["kind"] == "feed" and f["source_id"] in ("federal_reserve_board", "bls"):
            assert f["body_gz_b64"] and f["replayable"] is True
        if f["kind"] in ("robots", "validation"):
            assert f["body_gz_b64"] is None
    for i in w.table(rf.TABLE_ITEMS):
        if i["source_id"].startswith("bis"):
            assert i["description"] is None and i["replayable"] is False and i["retention_mode"] == "metadata_only"
    fed_items = [i for i in w.table(rf.TABLE_ITEMS) if i["source_id"] == "federal_reserve_board"]
    assert fed_items and all(i["description"].startswith("Board text") for i in fed_items)


# --------------------------------------------------------------------------- F8
def test_f8_continuity_states(monkeypatch, tmp_path):
    w = World()
    u = url_of("bis_cb_speeches")
    a = ("Old pinned", "https://www.bis.org/review/r260101a.htm", "2026-01-01T09:00:00Z")
    b = ("B", "https://www.bis.org/review/r261210a.htm", "2026-12-10T09:00:00Z")
    c = ("C newest", "https://www.bis.org/review/r261218a.htm", "2026-12-18T09:00:00Z")
    e = ("E", "https://www.bis.org/review/r261219a.htm", "2026-12-19T09:00:00Z")
    w.bodies[u] = bis1([a, b, c])
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    first = cov(w)[u]
    assert first["window_status"] == "partial_no_predecessor" and first["overlap_observed"] is None
    w.bodies[u] = bis1([a, b, c, e])
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=3))[0] == 0
    ok = cov(w)[u]
    assert ok["window_status"] == "unproven" and ok["overlap_observed"] is True and ok["window_complete"] is False
    assert ok["predecessor_run"] == w.table(rf.TABLE_RUNS)[0]["feed_run"]
    w.bodies[u] = bis1([a, e])                                                # the pinned item hides a gap
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=6))[0] == 0
    hid = cov(w)[u]
    assert hid["overlap_observed"] is True and hid["window_status"] == "gap_possible"
    w.bodies[u] = bis1([("Z", "https://www.bis.org/review/r261220a.htm", "2026-12-20T09:00:00Z")])
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=9))[0] == 0
    none = cov(w)[u]
    assert none["overlap_observed"] is False and none["window_status"] == "gap_possible"
    assert all(c_["window_complete"] is False for c_ in w.table(rf.TABLE_COVERAGE))
    rows = [x for x in w.table(rf.TABLE_COVERAGE) if x["endpoint_url"] == u]
    assert [x["window_status"] for x in rows][2] == "gap_possible"            # never cleared later (append-only)


# --------------------------------------------------------------------------- F9
def test_f9_known_revisions_damaged_history_and_failed_readback(monkeypatch, tmp_path):
    w = World()
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    n = len(w.table(rf.TABLE_ITEMS))
    assert n > 0
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=3))[0] == 0
    assert len(w.table(rf.TABLE_ITEMS)) == n                                  # verified origins: nothing again
    assert len(w.table(rf.TABLE_RECEIPTS)) == 2 * len([r for r in w.table(rf.TABLE_RECEIPTS)
                                                        if r["feed_run"] == w.table(rf.TABLE_RUNS)[0]["feed_run"]])
    w.table(rf.TABLE_ITEMS)[0]["title"] = "damaged"                           # history no longer its digest
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=6))[0] == 0
    assert len([i for i in w.table(rf.TABLE_ITEMS) if i["feed_run"] == last_run(w)]) == n   # recovered
    runs = len(w.table(rf.TABLE_RUNS))
    w.tamper = lambda table, rows: [dict(r, title="x") for r in rows] if table == rf.TABLE_ITEMS else rows
    w.bodies[url_of("federal_reserve_board", "press_monetary.xml")] = fed_default(1, 10)
    code, _ = go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=9))
    assert code == 1 and len(w.table(rf.TABLE_RUNS)) == runs                  # no run row after a bad read-back


def test_f9_a_run_row_that_reads_back_differently_is_not_valid(monkeypatch, tmp_path):
    w = World()
    w.tamper = lambda table, rows: [dict(r, missed_sweeps="5") for r in rows] if table == rf.TABLE_RUNS else rows
    code, _ = go(monkeypatch, tmp_path, w, "--write")
    assert code == 1


def test_f9_verify_origin_whole(monkeypatch, tmp_path):
    w = World()
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    run = last_run(w)
    check = lambda: rf.verify_origin(w.query, "p", "d", run)  # noqa: E731
    assert check()
    man = w.table(rf.TABLE_RUNS)[0]
    good = dict(man)
    man["registry_sha256"] = "7" * 64
    man["manifest_sha256"] = rf.manifest_sha(man)
    assert not check()                                                        # a registry outside the history
    man.update(good)
    assert check()
    next(rs for t, rs in w.loads if t == rf.TABLE_RECEIPTS).pop()           # one observation gone
    assert not check()
    assert not rf.verify_origin(w.query, "p", "d", "not-a-run")


# --------------------------------------------------------------------------- F10
def test_f10_one_instant_decides_the_permission_across_midnight(monkeypatch, tmp_path):
    reg = json.loads(rf.rn.SOURCES_PATH.read_text(encoding="utf-8"))
    next(s for s in reg["sources"] if s["source_id"] == "bls")["review_by"] = "2026-12-19"
    path = tmp_path / "reg.json"
    path.write_text(json.dumps(reg), encoding="utf-8")
    sha = rf.rc.sha_bytes(path.read_bytes())
    monkeypatch.setattr(rf.rn, "SOURCES_SHA256", sha)
    monkeypatch.setattr(rf.rn, "REGISTRY_HISTORY", {**rf.rn.REGISTRY_HISTORY, sha: ("t", path)})
    w = World()
    before = dt.datetime(2026, 12, 19, 23, 59, 59, tzinfo=dt.timezone.utc)
    ticks = iter([before] + [before + dt.timedelta(seconds=2)] * 1000)        # the run crosses midnight
    assert go(monkeypatch, tmp_path, w, "--write", clock=lambda: next(ticks))[0] == 0
    assert all(cov(w)[u]["status"] == "collected" for u in cov(w) if "bls.gov" in u)
    assert go(monkeypatch, tmp_path, w, "--write", now=before + dt.timedelta(seconds=1))[0] == 0
    c = cov(w)
    assert all(c[u]["status"] == "suspended" and "review_by" in c[u]["reason"] for u in c if "bls.gov" in u)
    assert all(c[u]["status"] == "collected" for u in c if "bls.gov" not in u)


def test_f10_slots_and_missed_sweeps(monkeypatch, tmp_path):
    assert rf.slot(NOW) == dt.datetime(2026, 12, 19, 21, 17, tzinfo=dt.timezone.utc)
    assert rf.slot(NOW.replace(hour=21, minute=10)) == dt.datetime(2026, 12, 19, 18, 17, tzinfo=dt.timezone.utc)
    w = World()
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    assert w.table(rf.TABLE_RUNS)[0]["missed_sweeps"] == 0
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=9))[0] == 0
    run = w.table(rf.TABLE_RUNS)[-1]
    assert run["missed_sweeps"] == 2 and run["previous_run_started_at"] == rf._stamp(NOW)
    assert run["scheduled_for"] == rf._stamp(dt.datetime(2026, 12, 20, 6, 17, tzinfo=dt.timezone.utc))


def test_f10_off_reads_nothing(monkeypatch, tmp_path):
    w = World()
    monkeypatch.setenv("TFB_RESEARCH_FEEDS", "off")
    monkeypatch.setenv("TFB_FEED_USER_AGENT", UA)
    assert rf.main(["--out", str(tmp_path / "x.json")], session=object(), opener=w.opener) == 0
    assert not w.urls


# --------------------------------------------------------------------------- F11 (review of e7ddcf14, isolated)
def _reseal_run(w, run, *tables):
    man = next(r for r in w.table(rf.TABLE_RUNS) if r["feed_run"] == run)
    d = json.loads(man["digests"])
    for t in tables:
        back = w.query(rf.sql_readback("p", "d", t, run))
        d[t] = {"rows": len(back), "sha256": rf.digest(back, rf.FIELDS[t])}
    man["digests"] = json.dumps(d, sort_keys=True, separators=(",", ":"))
    man["manifest_sha256"] = rf.manifest_sha(man)
    return man


def test_f11_an_unexpected_processing_error_stays_local(monkeypatch, tmp_path):
    w = World()
    real = rf.identify

    def boom(source_id, *a, **k):
        if source_id == "bis_press":
            raise RuntimeError("synthetic")
        return real(source_id, *a, **k)
    monkeypatch.setattr(rf, "identify", boom)
    code, view = go(monkeypatch, tmp_path, w, "--write")
    c = cov(w)
    assert code == 0 and c[url_of("bis_press")]["status"] == "failed"
    assert "RuntimeError" in c[url_of("bis_press")]["reason"] and view["statuses"]["collected"] == 12


def test_f11_origin_needs_every_recorded_endpoint_approved_by_its_registry(monkeypatch, tmp_path):
    w = World()
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    run = last_run(w)
    reg = json.loads(rf.rn.SOURCES_PATH.read_text(encoding="utf-8"))
    same = tmp_path / "same.json"
    same.write_text(json.dumps(reg), encoding="utf-8")                       # same decisions, other bytes
    next(s_ for s_ in reg["sources"] if s_["source_id"] == "bis_press")["endpoints"] = []
    fewer = tmp_path / "fewer.json"
    fewer.write_text(json.dumps(reg), encoding="utf-8")
    hist = dict(rf.rn.REGISTRY_HISTORY)
    for path in (same, fewer):
        hist[rf.rc.sha_bytes(path.read_bytes())] = ("t", path)
    monkeypatch.setattr(rf.rn, "REGISTRY_HISTORY", hist)
    for path, ok in ((same, True), (fewer, False)):
        sha = rf.rc.sha_bytes(path.read_bytes())
        for v in w.table(rf.TABLE_VALIDATION):
            v["registry_sha256"] = sha
            v["row_sha256"] = rf.validation_sha(v)
        man = w.table(rf.TABLE_RUNS)[0]
        man["registry_sha256"] = sha
        man["manifest_sha256"] = rf.manifest_sha(man)
        assert rf.verify_origin(w.query, "p", "d", run) is ok


def test_f11_a_collected_endpoint_needs_a_passed_validation(monkeypatch, tmp_path):
    w = World()
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    run = last_run(w)
    v = next(r for r in w.table(rf.TABLE_VALIDATION) if r["endpoint_url"] == url_of("bis_press"))
    v["passed"] = False
    v["row_sha256"] = rf.validation_sha(v)                                   # verifies, but did not pass
    assert not rf.verify_origin(w.query, "p", "d", run)
    v["passed"] = True
    v["row_sha256"] = rf.validation_sha(v)
    assert rf.verify_origin(w.query, "p", "d", run)
    c = next(r for t, rs in w.loads if t == rf.TABLE_COVERAGE for r in rs if r["endpoint_url"] == url_of("bis_press"))
    c["validation_id"] = None                                                 # collected without a validation
    _reseal_run(w, run, rf.TABLE_COVERAGE)
    assert not rf.verify_origin(w.query, "p", "d", run)


# --------------------------------------------------------------------------- F12 (review of a6851b26, isolated)
def test_f12_an_unrepresentable_wait_is_the_last_instant_never_shorter(monkeypatch, tmp_path):
    w = World()
    w.robots["www.bls.gov"] = (429, b"", {"Retry-After": "999999999999"})
    assert go(monkeypatch, tmp_path, w, "--validate", "--write")[0] == 0
    row = [r for r in w.table(rf.TABLE_COOLDOWNS) if r["host"] == "www.bls.gov"][0]
    assert rf._parse_stamp(row["cooldown_until"]).year == 9999


def test_f12_an_rss_date_outside_utc_is_not_placed_and_the_item_stays():
    body = fed([("Late", "https://www.federalreserve.gov/late.htm", "Fri, 31 Dec 9999 23:50:00 -0200")])
    parsed = rf.parse_feed(body, "https://www.federalreserve.gov/")
    assert not parsed["error"] and parsed["items"][0]["published_at"] is None


def test_f12_an_atom_entry_with_third_party_rights_is_not_kept(monkeypatch, tmp_path):
    w = World()
    u = url_of("bls", "cpi.rss")
    w.bodies[u] = w.bodies[u].replace(b"<entry>", b"<entry><rights>Copyright 2026 Example Press</rights>", 1)
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    assert not [i for i in w.table(rf.TABLE_ITEMS) if i["native_id"] == "cpi-2026_12_10__08_00_44"]
    assert cov(w)[u]["excluded"] == 1 and cov(w)[u]["status"] == "collected"


def test_f12_a_duplicated_validation_id_is_revalidated_not_relied_on(monkeypatch, tmp_path):
    w = World()
    assert go(monkeypatch, tmp_path, w, "--validate", "--write")[0] == 0
    vals = next(rows for table, rows in w.loads if table == rf.TABLE_VALIDATION)
    vals.append(dict(vals[0]))
    code, view = go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=3))
    assert code == 0 and view["validated_now"] == 1 and view["statuses"]["collected"] == 13
    assert rf.verify_origin(w.query, "p", "d", last_run(w))


def test_f12_publication_refuses_a_validation_that_is_not_unique(monkeypatch, tmp_path):
    w = World()
    monkeypatch.setattr(rf, "latest_validations", lambda rows: {r["endpoint_url"]: r for r in rows})  # a race
    assert go(monkeypatch, tmp_path, w, "--validate", "--write")[0] == 0
    vals = next(rows for table, rows in w.loads if table == rf.TABLE_VALIDATION)
    vals.append(dict(vals[0]))
    code, _ = go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=3))
    assert code == 1 and not w.table(rf.TABLE_RUNS)


def test_f12_a_host_that_cools_during_collection_is_not_asked_again_that_sweep(monkeypatch, tmp_path):
    w = World()
    fed_urls = [e["url"] for e in rf.feed_registry(NOW)[1] if e["source_id"] == "federal_reserve_board"]
    assert len(fed_urls) > 1
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0                   # validated: no reuse next sweep
    for u in fed_urls:
        w.special[u] = (429, b"", {"Retry-After": "600"})
    w.urls.clear()
    assert go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=3))[0] == 0
    asked = [u for u in w.urls if u in fed_urls]
    assert len(asked) == 1                                                   # the first 429 cools the host
    assert all(cov(w)[u]["status"] == "cooldown" for u in fed_urls)



# --------------------------------------------------------------------------- F13 (review of a2b1d346)
@pytest.mark.parametrize("extra", [
    b"<!-- \xc2\xa9 2026 Example Press -->",                    # a comment is replayed with the bytes
    b"<?note Copyright 2026 Example Press?>",
    b'<entry xmlns:x="urn:x"><id>r</id><x:credit x:by="&#xA9; Example"/></entry>',
])
def test_f13_markers_anywhere_in_the_decoded_document_keep_the_bytes_out(extra):
    body = bls_default().replace(b"</feed>", extra + b"</feed>")
    assert rf.body_restricted(body)


def test_f13_plain_utf8_and_utf16_documents_are_not_restricted():
    body = fed([("R\u00e9union", "https://www.federalreserve.gov/r.htm", "Wed, 9 Dec 2026 10:00:00 GMT")])
    assert not rf.body_restricted(body)
    as16 = body.decode("utf-8-sig").replace('encoding="utf-8"', 'encoding="utf-16"').encode("utf-16")
    assert not rf.body_restricted(as16)
    assert rf.body_restricted(b"<rss><channel>not closed")           # cannot be screened: never kept


@pytest.mark.parametrize("raw,expected", [
    ("https://www.bls.gov/a.htm", "https://www.bls.gov/a.htm"),
    ("/a.htm", "https://www.bls.gov/a.htm"),
    ("//www.bls.gov/a.htm", "https://www.bls.gov/a.htm"),
    ("https:///a.htm", None), ("https:/a.htm", None), ("https://", None), ("https://[bad/", None),
    ("mailto:x@example.org", None), ("javascript:x", None), ("HTTPS://WWW.BLS.GOV/a.htm", "https://WWW.BLS.GOV/a.htm"),
])
def test_f13_an_address_that_states_a_scheme_needs_its_own_host(raw, expected):
    assert rf._link("https://www.bls.gov/feed/cpi.rss", raw) == expected


def test_f13_a_newer_row_that_does_not_verify_does_not_revive_an_older_pass(monkeypatch, tmp_path):
    w = World()
    assert go(monkeypatch, tmp_path, w, "--validate", "--write")[0] == 0
    vals = next(rows for table, rows in w.loads if table == rf.TABLE_VALIDATION)
    forged = dict(vals[0], validation_id="forged", passed=True,
                  validated_at=rf._stamp(NOW + dt.timedelta(hours=1)))    # row hash no longer matches
    vals.append(forged)
    later = rf.latest_validations(vals)
    assert vals[0]["endpoint_url"] not in later and len(later) == len(vals) - 2
    code, view = go(monkeypatch, tmp_path, w, "--write", now=NOW + dt.timedelta(hours=3))
    assert code == 0 and view["validated_now"] == 1 and view["statuses"]["collected"] == 13


def test_f13_a_joined_address_without_a_host_is_no_link():
    assert rf._link("https://www.bls.gov/feed/cpi.rss", "///a.htm") is None
    assert rf._base("https://www.bls.gov/feed/cpi.rss", "///") is None
    assert rf._link("https:///feed/", "a.htm") is None                     # a hostless base lends nothing
    assert rf._link("https://www.bls.gov/feed/", "ftp://www.bls.gov/a.htm") is None


def test_f13_a_body_the_prescan_refuses_is_never_kept_even_without_a_marker():
    assert rf.body_restricted(b'<!DOCTYPE rss [<!ENTITY x "plain">]><rss><channel>&x;</channel></rss>')
    assert rf.body_restricted(b"<rss>" + b"a" * rf.MAX_BODY + b"</rss>")      # well-formed, but over the limit


def test_f13_missing_decides_each_case_directly():
    stamp = lambda s: rf._parse_stamp(s)  # noqa: E731
    cur = [{"item_id": "a", "published_at": "2026-12-10T09:00:00Z"}]
    gone = {("b", "rb")}
    trust = lambda run_: run_ == "ok"  # noqa: E731
    assert rf._missing({}, gone, cur, trust)                                         # no holder date
    assert rf._missing({("b", "rb"): [("bad", stamp("2026-12-01T00:00:00Z"))]}, gone, cur, trust)
    assert rf._missing({("b", "rb"): [("ok", None)]}, gone, cur, trust)               # undated
    assert rf._missing({("b", "rb"): [("ok", stamp("2026-12-11T00:00:00Z"))]}, gone, cur, trust)
    assert not rf._missing({("b", "rb"): [("ok", stamp("2026-12-01T00:00:00Z"))]}, gone, cur, trust)
    assert rf._missing({("b", "rb"): [("ok", stamp("2026-12-01T00:00:00Z"))]}, gone,
                       [{"item_id": "a", "published_at": None}], trust)               # nothing to compare
    assert not rf._missing({}, {("a", "ra")}, cur, trust)                             # nothing vanished
