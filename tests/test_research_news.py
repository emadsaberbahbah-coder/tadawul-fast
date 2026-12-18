"""scripts/research_news.py 1.1.0 - the all-name provider news collector (research_news_v1.json 1.0.0, N9 step 2).

W0  both frozen files pinned; the registry must approve the provider's news as metadata_only
W0b the source registry is versioned (1.1.0): immutable files pinned in REGISTRY_HISTORY; new runs bind the current
    version; an earlier run verifies against the version it recorded; unknown hashes, mismatched source rows and a
    withdrawn permission do not verify; a missing or damaged pinned file stops the run
W1  items: the article body never kept; permitted fields only; ids, revisions, canonical URL, clusters, matches
W2  pages and statuses: found, none_found, partial, failed, budget_skipped - never silent
W3  budget: 10% of the verified allowance, the provider guard, a counter of another day, extra-budget retries
W4  the bound list: one list, US codes, bound before collecting, its SHA-256 in the run row
W5  the whole run: seven tables, read back, the run row last; a read-back that differs leaves no run row;
    known revisions are not written again; the key and the article never reach a row, a report or a log
Synthetic answers only; no network, no BigQuery.
"""
from __future__ import annotations

import datetime as dt
import json
import sys
import urllib.parse
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import research_news as rn  # noqa: E402

KEY = "k3y-NEWS-0001"
NOW = dt.datetime(2026, 12, 19, 23, 17, 5, 250000, tzinfo=dt.timezone.utc)
LIST = "rl-20261217T072551Z-d20c92bb"
ARTICLE = "FULL ARTICLE BODY - never kept"


def item(n, syms=("ZQA.US",), title=None, date="2026-12-19T11:09:33+00:00", **kw):
    r = {"date": date, "title": title or f"Headline {n}", "content": ARTICLE + f" {n}",
         "link": f"https://news.example.com/a/{n}?utm_source=x&id={n}#frag", "symbols": list(syms),
         "tags": ["EARNINGS"], "sentiment": {"polarity": 0.5, "neg": 0.1, "neu": 0.8, "pos": 0.1}}
    r.update(kw)
    return r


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
    """The provider: news pages per symbol, the user counter; and the archive."""

    def __init__(self, news=None, user=None, symbols=("ZQA.US", "ZQB.US", "ZQC.US")):
        self.news = news or {}
        self.user = user or {"dailyRateLimit": 400000, "apiRequests": 170000, "apiRequestsDate": "2026-12-19"}
        self.symbols = list(symbols)
        self.urls, self.loads, self.sql, self.known = [], [], [], []
        self.tamper = None
        self.fail = {}

    def opener(self, req, timeout):
        self.urls.append(req.full_url)
        q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(req.full_url).query))
        if req.full_url.startswith(rn.USER_URL):
            return Resp(200, json.dumps(self.user).encode())
        sym, page = q["s"], int(q["offset"]) // rn.PAGE
        key = (sym, page)
        if self.fail.get(key):
            self.fail[key] -= 1
            return Resp(503, b"busy")
        pages = self.news.get(sym, [[]])
        data = pages[page] if page < len(pages) else []
        return Resp(200, json.dumps(data).encode())

    def query(self, sql):
        self.sql.append(sql)
        if "research_symbols" in sql and "COUNT(*)" in sql:
            return [{"n": "0"}]
        if "research_symbols" in sql:
            return [{"list_id": LIST, "symbol": s} for s in self.symbols]
        if "SELECT DISTINCT x.item_id, x.revision_id" in sql:
            committed = {r["news_run"] for t, rs in self.loads if t == rn.TABLE_RUNS for r in rs}
            return [{"item_id": r["item_id"], "revision_id": r["revision_id"], "news_run": r["news_run"]}
                    for t, rs in self.loads if t == rn.TABLE_ITEMS for r in rs if r["news_run"] in committed]
        if "SUM(CASE WHEN x.entry" in sql:
            day = sql.split("DATE '")[1].split("'")[0]
            per = {}
            for t, rs in self.loads:
                for r in rs if t == rn.TABLE_BUDGET else ():
                    if r["budget_date"] == day:
                        e = per.setdefault(r["news_run"], {"news_run": r["news_run"], "reserved": 0, "closes": 0})
                        e["reserved" if r["entry"] == "reserve" else "closes"] += r["calls"] if r["entry"] == "reserve" else 1
            return [{k: str(v) for k, v in e.items()} for e in per.values()]
        if "SUM(x.calls)" in sql:
            day = sql.split("DATE '")[1].split("'")[0]
            return [{"reserved": str(sum(r["calls"] for t, rs in self.loads if t == rn.TABLE_BUDGET for r in rs
                                         if r["budget_date"] == day))}]
        run = sql.split("x.news_run = '")[1].split("'")[0]
        table = sql.split("`p.d.")[1].split("`")[0]
        out = [{k: (str(v) if isinstance(v, int) and not isinstance(v, bool) else v) for k, v in r.items()}
               for t, rows in self.loads if t == table for r in rows if r["news_run"] == run]
        return self.tamper(table, out) if self.tamper else out

    def load(self, s, p, d, loc, table, day, rows, run_id, **k):
        self.loads.append((table, [dict(r) for r in rows]))
        return len(rows)


def go(monkeypatch, tmp_path, world, *args):
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("TFB_BQ_DATASET", "d")
    monkeypatch.setenv("EODHD_API_KEY", KEY)
    monkeypatch.setenv("TFB_RESEARCH_NEWS", "on")
    monkeypatch.setattr(rn.cs, "query_all", lambda session, project, location, sql, label=None: world.query(sql))
    monkeypatch.setattr(rn.asd, "ensure_table", lambda *a, **k: False)
    monkeypatch.setattr(rn.asd, "load", world.load)
    out = tmp_path / "n.json"
    code = rn.main(["--out", str(out), *args], session=object(), opener=world.opener, sleep=lambda s: None,
                   now_fn=lambda: NOW)
    return code, (json.loads(out.read_text()) if out.exists() else None)


def rows(world, table):
    return [r for t, rs in world.loads if t == table for r in rs]


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def unexpected(*a, **k):
        pytest.fail("unexpected live access")
    monkeypatch.setattr(rn.ams, "make_session", unexpected)
    monkeypatch.setattr(rn.ams, "_default_opener", unexpected)


# --------------------------------------------------------------------------- W0
def test_w0_frozen_files_and_registry(tmp_path):
    reg = rn.check_conventions()
    assert any(s["source_id"] == "eodhd_news" for s in reg["sources"])
    bad = tmp_path / "s.json"
    bad.write_bytes(rn.SOURCES_PATH.read_bytes().replace(b'"metadata_only"', b'"raw_permitted"', 1))
    with pytest.raises(rn.Stop):
        rn.check_conventions(sources=bad)
    with pytest.raises(rn.Stop):
        rn.check_conventions(news=tmp_path / "missing.json")


def test_w0_each_pin_and_the_registry_entry_on_its_own(tmp_path, monkeypatch):
    same = tmp_path / "s.json"
    same.write_bytes(rn.SOURCES_PATH.read_bytes() + b"\n")              # same meaning, another file
    with pytest.raises(rn.Stop, match="not the frozen"):
        rn.check_conventions(sources=same)
    news = tmp_path / "n.json"
    news.write_bytes(rn.NEWS_PATH.read_bytes() + b"\n")
    with pytest.raises(rn.Stop, match="not the frozen"):
        rn.check_conventions(news=news)
    for field, value in (("retention_mode", "raw_permitted"), ("status", "pending")):
        reg = json.loads(rn.SOURCES_PATH.read_text(encoding="utf-8"))
        next(x for x in reg["sources"] if x["source_id"] == "eodhd_news")[field] = value
        bad = tmp_path / "b.json"
        bad.write_text(json.dumps(reg), encoding="utf-8")
        sha = rn.rc.sha_bytes(bad.read_bytes())
        monkeypatch.setattr(rn, "SOURCES_SHA256", sha)
        with pytest.raises(rn.Stop, match="metadata_only"):
            rn.check_conventions(sources=bad, history={**rn.REGISTRY_HISTORY, sha: ("t", bad)})


def test_w0_pins_and_ci():
    assert rn.__version__ == "1.1.0"
    assert '("research_news", "1.1.0", "research news")' in (ROOT / "scripts" / "verify_deployment.py").read_text()
    assert "tests/test_research_news.py" in (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    wf = (ROOT / ".github" / "workflows" / "research_news.yml").read_text()
    assert "TFB_RESEARCH_NEWS: ${{ vars.TFB_RESEARCH_NEWS || 'on' }}" in wf
    assert "contents: read" in wf and "contents: write" not in wf


# --------------------------------------------------------------------------- W0b
V100 = "ed08a50b3eefd538b3ec4b3145900bb294fcb061becd4db556ae5f535a242ddd"
V110 = "d0466fc0088713e0e364ca8001687d03b74f09e40c396f7b903feca1533248dd"


def test_w0b_the_history_pins_every_version_as_an_immutable_file():
    assert set(rn.REGISTRY_HISTORY) == {V100, V110} and rn.SOURCES_SHA256 == V110
    for sha, (version, path) in rn.REGISTRY_HISTORY.items():
        assert rn.rc.sha_bytes(path.read_bytes()) == sha
        assert json.loads(path.read_text(encoding="utf-8"))["version"] == version
    assert rn.REGISTRY_HISTORY[V100][1] == ROOT / "config" / "research_news_sources_v1.json"
    cur = json.loads(rn.SOURCES_PATH.read_text(encoding="utf-8"))
    assert cur["supersedes"]["sha256"] == V100 and cur["supersedes"]["file"] == "config/research_news_sources_v1.json"
    old = json.loads(rn.REGISTRY_HISTORY[V100][1].read_text(encoding="utf-8"))
    same = {s["source_id"]: s for s in cur["sources"]}
    added = ("endpoints", "retained_fields", "attribution", "robots", "review_by")
    for s in old["sources"]:                       # 1.1.0 keeps every 1.0.0 decision; bls only gains its endpoints
        mine = dict(same[s["source_id"]])
        if s["source_id"] == "bls":
            assert all(mine.pop(k) for k in added) and mine["notes"].startswith(s["notes"])
            mine["notes"] = s["notes"]
        assert mine == s, s["source_id"]
    assert rn._approves_provider(cur) and rn._approves_provider(old)


def test_w0b_a_missing_or_damaged_pinned_registry_stops(tmp_path):
    damaged = tmp_path / "old.json"
    damaged.write_bytes(rn.REGISTRY_HISTORY[V100][1].read_bytes() + b" ")
    with pytest.raises(rn.Stop, match="not the pinned registry 1.0.0"):
        rn.check_conventions(history={**rn.REGISTRY_HISTORY, V100: ("1.0.0", damaged)})
    with pytest.raises(rn.Stop, match="registry 1.0.0. is missing"):
        rn.check_conventions(history={**rn.REGISTRY_HISTORY, V100: ("1.0.0", tmp_path / "gone.json")})
    with pytest.raises(rn.Stop, match="not in the registry history"):
        rn.check_conventions(history={V100: rn.REGISTRY_HISTORY[V100]})
    assert rn.registry_at("4" * 64) is None                                  # unknown: does not verify, no stop


def test_w0b_a_withdrawn_provider_permission_is_never_overridden_by_history(tmp_path, monkeypatch):
    reg = json.loads(rn.SOURCES_PATH.read_text(encoding="utf-8"))
    next(x for x in reg["sources"] if x["source_id"] == "eodhd_news")["status"] = "hold"
    now = tmp_path / "now.json"
    now.write_text(json.dumps(reg), encoding="utf-8")
    sha = rn.rc.sha_bytes(now.read_bytes())
    monkeypatch.setattr(rn, "SOURCES_SHA256", sha)
    history = {**rn.REGISTRY_HISTORY, sha: ("1.2.0", now)}                    # earlier versions still approve
    assert rn._approves_provider(rn.registry_at(V100, history))
    with pytest.raises(rn.Stop, match="metadata_only"):
        rn.check_conventions(sources=now, history=history)


def _reseal(w, run, table=None):
    """The run row made to agree with its evidence again, so that one check alone decides."""
    man = rows(w, rn.TABLE_RUNS)[0]
    if table:
        back = w.query(rn.sql_readback("p", "d", table, run))
        d = json.loads(man["digests"])
        d[table] = {"rows": len(back), "sha256": rn.rc.rows_digest(back, rn.FIELDS[table])}
        man["digests"] = json.dumps(d, sort_keys=True, separators=(",", ":"))
    man["manifest_sha256"] = rn.manifest_sha({k: (str(v) if isinstance(v, int) and not isinstance(v, bool) else v)
                                              for k, v in man.items()})
    return man


def test_w0b_a_run_recorded_under_1_0_0_still_verifies_and_reuse_holds(monkeypatch, tmp_path):
    w = World(news={"ZQA.US": [[item(1)]]})
    monkeypatch.setattr(rn, "SOURCES_PATH", rn.REGISTRY_HISTORY[V100][1])
    monkeypatch.setattr(rn, "SOURCES_SHA256", V100)
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    run = rows(w, rn.TABLE_RUNS)[0]
    assert run["sources_sha256"] == V100 and len(rows(w, rn.TABLE_SOURCES)) == 17
    monkeypatch.setattr(rn, "SOURCES_PATH", rn.REGISTRY_HISTORY[V110][1])
    monkeypatch.setattr(rn, "SOURCES_SHA256", V110)
    assert rn.verify_origin(w.query, "p", "d", run["news_run"])
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0                   # the current version, same item
    second = rows(w, rn.TABLE_RUNS)[1]
    assert second["sources_sha256"] == V110
    assert len([r for r in rows(w, rn.TABLE_SOURCES) if r["news_run"] == second["news_run"]]) == 33
    assert len(rows(w, rn.TABLE_ITEMS)) == 1                                 # verified 1.0.0 origin: not stored again


def test_w0b_unknown_hash_mismatched_rows_and_withdrawn_permission_do_not_verify(monkeypatch, tmp_path):
    w = World(news={"ZQA.US": [[item(1)]]})
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    run = rows(w, rn.TABLE_RUNS)[0]["news_run"]
    check = lambda: rn.verify_origin(w.query, "p", "d", run)  # noqa: E731
    assert check()
    man = rows(w, rn.TABLE_RUNS)[0]
    good = dict(man)
    man["sources_sha256"] = "5" * 64                                          # a hash outside the history
    _reseal(w, run)
    assert not check()
    man["sources_sha256"] = V100                                              # in the history, but 1.1.0's rows
    _reseal(w, run)
    assert not check()
    man.update(good)
    assert check()
    src = rows(w, rn.TABLE_SOURCES)
    keep = dict(src[0])
    src[0]["tier"] = "T9"                                                     # one source row no longer the registry's
    _reseal(w, run, rn.TABLE_SOURCES)
    assert not check()
    src[0].update(keep)
    _reseal(w, run, rn.TABLE_SOURCES)
    assert check()
    reg = json.loads(rn.SOURCES_PATH.read_text(encoding="utf-8"))           # a version that withdrew the provider
    next(x for x in reg["sources"] if x["source_id"] == "eodhd_news")["status"] = "hold"
    withdrawn = tmp_path / "w.json"
    withdrawn.write_text(json.dumps(reg), encoding="utf-8")
    sha = rn.rc.sha_bytes(withdrawn.read_bytes())
    monkeypatch.setattr(rn, "REGISTRY_HISTORY", {**rn.REGISTRY_HISTORY, sha: ("t", withdrawn)})
    for r in src:
        r["registry_sha256"] = sha
        if r["source_id"] == "eodhd_news":
            r["status"] = "hold"
    man["sources_sha256"] = sha
    _reseal(w, run, rn.TABLE_SOURCES)
    assert not check()


def test_w0b_past_review_by_suspends_new_collection_but_not_verification(monkeypatch, tmp_path):
    reg = json.loads(rn.SOURCES_PATH.read_text(encoding="utf-8"))
    next(x for x in reg["sources"] if x["source_id"] == "eodhd_news")["review_by"] = NOW.date().isoformat()
    path = tmp_path / "dated.json"
    path.write_text(json.dumps(reg), encoding="utf-8")
    sha = rn.rc.sha_bytes(path.read_bytes())
    monkeypatch.setattr(rn, "SOURCES_PATH", path)
    monkeypatch.setattr(rn, "SOURCES_SHA256", sha)
    monkeypatch.setattr(rn, "REGISTRY_HISTORY", {**rn.REGISTRY_HISTORY, sha: ("t", path)})
    w = World(news={"ZQA.US": [[item(1)]]})
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0                   # on its review day: still collected
    run = rows(w, rn.TABLE_RUNS)[0]["news_run"]
    later = NOW.date() + dt.timedelta(days=1)
    with pytest.raises(rn.Stop, match="past its review_by"):
        rn.check_conventions(today=later)
    assert rn.verify_origin(w.query, "p", "d", run)                          # the run it recorded still verifies
    next(x for x in reg["sources"] if x["source_id"] == "eodhd_news")["review_by"] = "soon"
    odd = tmp_path / "odd.json"
    odd.write_text(json.dumps(reg), encoding="utf-8")
    sha2 = rn.rc.sha_bytes(odd.read_bytes())
    monkeypatch.setattr(rn, "SOURCES_SHA256", sha2)
    with pytest.raises(rn.Stop, match="not a date"):
        rn.check_conventions(sources=odd, history={**rn.REGISTRY_HISTORY, sha2: ("t", odd)}, today=NOW.date())


def test_w0b_a_damaged_pinned_file_during_verification_stops(monkeypatch, tmp_path):
    w = World(news={"ZQA.US": [[item(1)]]})
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    run = rows(w, rn.TABLE_RUNS)[0]["news_run"]
    damaged = tmp_path / "cur.json"
    damaged.write_bytes(rn.SOURCES_PATH.read_bytes() + b" ")
    monkeypatch.setattr(rn, "REGISTRY_HISTORY", {**rn.REGISTRY_HISTORY, V110: ("1.1.0", damaged)})
    with pytest.raises(rn.Stop, match="not the pinned registry 1.1.0"):
        rn.verify_origin(w.query, "p", "d", run)


# --------------------------------------------------------------------------- W1
def test_w1_the_article_body_is_never_kept():
    doc = rn.rc.decode(json.dumps([item(1)]).encode())[0]
    read = rn.parse_news(doc, "ZQA.US", "2026-12-18", "2026-12-19")
    assert read["items"] and all("content" not in it for it in read["items"])
    built = rn.item_rows(read["items"][0], frozenset({"ZQA.US"}), "s" * 64, "2026-12-19T23:17:05.250000Z")
    assert ARTICLE not in json.dumps(built)


def test_w1_ids_revisions_and_canonical_url():
    a = rn.item_rows({"title": "T", "link": "HTTPS://News.Example.com/a?utm_medium=y&id=1#f", "date": "x",
                      "symbols": ["ZQA.US", "ZQA.F"], "tags": [], "sentiment": None}, frozenset(), "s", "t")
    assert a["item"]["canonical_url"] == "https://news.example.com/a?id=1"
    assert a["item"]["published_precision"] == "unknown" and a["item"]["replayable"] is False
    b = rn.item_rows({"title": "T (corrected)", "link": "https://news.example.com/a?id=1", "date": "x",
                      "symbols": ["ZQA.US"], "tags": [], "sentiment": None}, frozenset({"ZQA.US"}), "s", "t")
    assert a["item"]["item_id"] == b["item"]["item_id"] and a["item"]["revision_id"] != b["item"]["revision_id"]
    assert [m["symbol"] for m in a["matches"]] == ["ZQA.US"] and a["matches"][0]["in_bound"] is False
    assert b["matches"][0]["in_bound"] is True


def test_w1_clusters_by_normalised_title():
    one = rn.item_rows({"title": "Acme beats estimates!", "link": "https://a.example/1", "date": "x", "symbols": [],
                        "tags": [], "sentiment": None}, frozenset(), "s", "t")
    two = rn.item_rows({"title": "ACME beats   estimates", "link": "https://b.example/2", "date": "x", "symbols": [],
                        "tags": [], "sentiment": None}, frozenset(), "s", "t")
    assert one["cluster"]["cluster_id"] == two["cluster"]["cluster_id"]
    assert one["item"]["item_id"] != two["item"]["item_id"]


@pytest.mark.parametrize("bad", [
    {"title": None}, {"title": " "}, {"link": "ftp://x"}, {"link": 5}, {"date": None}, {"symbols": "ZQA.US"},
    {"symbols": [1]}, {"tags": None},
])
def test_w1_malformed_items_are_counted_not_kept(bad):
    doc = rn.rc.decode(json.dumps([dict(item(1), **bad), item(2)]).encode())[0]
    read = rn.parse_news(doc, "ZQA.US", "2026-12-18", "2026-12-19")
    assert read["rejected"] == 1 and [it["title"] for it in read["items"]] == ["Headline 2"]


def test_w1_sentiment_kept_apart_and_only_as_numbers():
    doc = rn.rc.decode(json.dumps([item(1, sentiment={"polarity": "high"})]).encode())[0]
    assert rn.parse_news(doc, "ZQA.US", "2026-12-18", "2026-12-19")["items"][0]["sentiment"] is None
    doc = rn.rc.decode(json.dumps([item(1)]).encode())[0]
    assert rn.parse_news(doc, "ZQA.US", "2026-12-18", "2026-12-19")["items"][0]["sentiment"] == {"neg": "0.1", "neu": "0.8", "polarity": "0.5",
                                                                  "pos": "0.1"}


def test_w1_not_a_list_is_refused():
    assert "refused" in rn.parse_news({"items": []}, "ZQA.US", "2026-12-18", "2026-12-19")


# --------------------------------------------------------------------------- W2
def collect(world, sym, extra=10**6):
    return rn.collect_name(sym, KEY, "2026-12-18", "2026-12-19", world.opener, lambda s: None, lambda: NOW,
                           rn.Extra(extra, first=rn.CALLS_PER_REQUEST))


def test_w2_found_and_none_found():
    w = World(news={"ZQA.US": [[item(1), item(2)]]})
    assert collect(w, "ZQA.US")["status"] == "found"
    assert collect(w, "ZQB.US")["status"] == "none_found"


def test_w2_full_pages_are_followed_then_partial():
    full = [item(i) for i in range(rn.PAGE)]
    w = World(news={"ZQA.US": [full, [item(500)]]})
    r = collect(w, "ZQA.US")
    assert r["status"] == "found" and r["pages"] == 2 and r["items"] == rn.PAGE + 1
    w = World(news={"ZQA.US": [[item(p * 1000 + i) for i in range(rn.PAGE)] for p in range(rn.MAX_PAGES + 1)]})
    r = collect(w, "ZQA.US")
    assert r["status"] == "partial" and r["pages"] == rn.MAX_PAGES and "more than" in r["reason"]


def test_w2_a_failed_page_fails_the_name_and_a_retry_recovers():
    w = World(news={"ZQA.US": [[item(1)]]})
    w.fail[("ZQA.US", 0)] = 1
    r = collect(w, "ZQA.US")
    assert r["status"] == "found" and len(r["attempts"]) == 2
    assert [a["outcome"] for a in r["attempts"]] == ["not a complete HTTP 200", "accepted"]
    w.fail[("ZQA.US", 0)] = 5
    r = collect(w, "ZQA.US")
    assert r["status"] == "failed" and r["reason"] == "not a complete HTTP 200"


def test_w2_no_extra_budget_means_no_retry_and_no_further_page():
    w = World(news={"ZQA.US": [[item(i) for i in range(rn.PAGE)], [item(900)]]})
    r = collect(w, "ZQA.US", extra=0)
    assert r["status"] == "partial" and "budget" in r["reason"]
    w = World(news={"ZQA.US": [[item(1)]]})
    w.fail[("ZQA.US", 0)] = 1
    r = collect(w, "ZQA.US", extra=0)
    assert r["status"] == "failed" and len(r["attempts"]) == 1 and "budget" in r["reason"]


def test_w2_an_answer_carrying_the_key_is_refused():
    w = World(news={"ZQA.US": [[item(1, title="see api_token=" + KEY)]]})
    r = collect(w, "ZQA.US")
    assert r["status"] == "failed" and r["reason"] == "the answer carries the credential"


# --------------------------------------------------------------------------- W3
def test_w3_budget_plan():
    b = rn.plan_budget({"dailyRateLimit": 400000, "apiRequests": 170000, "apiRequestsDate": "2026-12-19"}, 6000,
                       "2026-12-19")
    assert (b["ceiling"], b["room"], b["planned_names"]) == (40000, 40000, 6000)
    b = rn.plan_budget({"dailyRateLimit": 400000, "apiRequests": 350000, "apiRequestsDate": "2026-12-19"}, 6000,
                       "2026-12-19")
    assert b["room"] == 10000 and b["planned_names"] == 2000                  # the 90% provider guard
    b = rn.plan_budget({"dailyRateLimit": 400000, "apiRequests": 399000, "apiRequestsDate": "2026-12-18"}, 6000,
                       "2026-12-19")
    assert b["used_before"] == 0 and b["room"] == 40000                       # another day's counter is spent
    with pytest.raises(rn.Stop):
        rn.plan_budget({"dailyRateLimit": "n/a", "apiRequests": 1}, 10, "2026-12-19")


def test_w3_names_past_the_budget_are_budget_skipped(monkeypatch, tmp_path):
    w = World(news={"ZQA.US": [[item(1)]]}, user={"dailyRateLimit": 100, "apiRequests": 0,
                                                     "apiRequestsDate": "2026-12-19"})
    code, rep = go(monkeypatch, tmp_path, w, "--write")                      # 10 calls: two names
    assert code == 0
    cov = {c["symbol"]: c["status"] for c in rows(w, rn.TABLE_COVERAGE)}
    assert cov == {"ZQA.US": "found", "ZQB.US": "none_found", "ZQC.US": "budget_skipped"}
    assert json.loads(rows(w, rn.TABLE_RUNS)[0]["budget"])["spent"] == 10
    assert sum(r["calls"] for r in rows(w, rn.TABLE_BUDGET)) == 10                # the day's ledger


# --------------------------------------------------------------------------- W4
def test_w4_bound_list():
    lid, names, sha = rn.bound_list([{"list_id": LIST, "symbol": "ZQB.US"}, {"list_id": LIST, "symbol": "ZQA.US"},
                                     {"list_id": LIST, "symbol": "ZQA.US"}])
    assert lid == LIST and names == ["ZQA.US", "ZQB.US"] and sha == rn.rc.sha_text("ZQA.US\nZQB.US")
    for bad in ([], [{"list_id": LIST, "symbol": "2222.SR"}], [{"list_id": "x", "symbol": "ZQA.US"}],
                [{"list_id": LIST, "symbol": "ZQA.US"}, {"list_id": "rl-20261218T072551Z-d20c92bb", "symbol": "ZQB.US"}]):
        with pytest.raises(rn.Stop):
            rn.bound_list(bad)


def test_w4_the_list_is_bound_before_any_request(monkeypatch, tmp_path):
    w = World()
    go(monkeypatch, tmp_path, w, "--write")
    first_news = next(i for i, u in enumerate(w.urls) if u.startswith(rn.NEWS_URL))
    assert "research_symbols" in w.sql[0] and first_news > 0
    run_row = rows(w, rn.TABLE_RUNS)[0]
    assert run_row["bound_sha256"] == rn.rc.sha_text("ZQA.US\nZQB.US\nZQC.US") and run_row["list_id"] == LIST


# --------------------------------------------------------------------------- W5
def test_w5_whole_run(monkeypatch, tmp_path, capsys):
    shared = item(7, syms=("ZQA.US", "ZQB.US", "ZQZ.US"))
    w = World(news={"ZQA.US": [[item(1), shared]], "ZQB.US": [[shared]]})
    code, rep = go(monkeypatch, tmp_path, w, "--write")
    assert code == 0 and rep["recorded"] and rep["news_run"].startswith("rn2-20261219T231705Z-")
    assert [t for t, _ in w.loads if t != rn.TABLE_BUDGET] == list(rn.ORDER) + [rn.TABLE_RUNS]
    assert w.loads[0][0] == rn.TABLE_BUDGET and w.loads[0][1][0]["entry"] == "reserve"   # metered before
    items = rows(w, rn.TABLE_ITEMS)
    assert len(items) == 2                                                    # the shared story once
    assert {c["symbol"]: (c["status"], c["items"], c["new_items"]) for c in rows(w, rn.TABLE_COVERAGE)} == {
        "ZQA.US": ("found", 2, 2), "ZQB.US": ("found", 1, 0), "ZQC.US": ("none_found", 0, 0)}
    m = {(r["symbol"], r["in_bound"]) for r in rows(w, rn.TABLE_MATCHES)}
    assert ("ZQZ.US", False) in m and ("ZQB.US", True) in m
    assert len(rows(w, rn.TABLE_SOURCES)) == 33 and len(rows(w, rn.TABLE_FETCHES)) == 3
    run_row = rows(w, rn.TABLE_RUNS)[0]
    digests = json.loads(run_row["digests"])
    assert digests[rn.TABLE_ITEMS]["rows"] == 2
    assert digests[rn.TABLE_ITEMS]["sha256"] == rn.rc.rows_digest(items, rn.FIELDS[rn.TABLE_ITEMS])
    card = json.loads(run_row["report"])["scorecard"]
    assert card["statuses"]["found"] == 2 and card["collection_coverage"] == 1.0
    assert card["news_availability"] == round(2 / 3, 6) and card["duplicate_rate"] == round(1 - 2 / 3, 6)
    seen = json.dumps(w.loads) + json.dumps(rep) + capsys.readouterr().out + "".join(w.sql)
    assert KEY not in seen and ARTICLE not in seen
    assert all("api_token" not in f["url"] for f in rows(w, rn.TABLE_FETCHES))
    assert "Headline" not in capsys.readouterr().out


def test_w5_known_revisions_are_not_written_again(monkeypatch, tmp_path):
    w = World(news={"ZQA.US": [[item(1)]]})
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    w.news = {"ZQA.US": [[item(1), item(2)]]}
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0
    assert [r["title"] for r in rows(w, rn.TABLE_ITEMS)] == ["Headline 1", "Headline 2"]
    second = rows(w, rn.TABLE_RUNS)[-1]["news_run"]
    cov = {c["symbol"]: (c["items"], c["new_items"]) for c in rows(w, rn.TABLE_COVERAGE) if c["news_run"] == second}
    assert cov["ZQA.US"] == (2, 1)


@pytest.mark.parametrize("table", list(rn.ORDER) + [rn.TABLE_RUNS])
def test_w5_a_read_back_that_differs_leaves_no_run_row(monkeypatch, tmp_path, table):
    w = World(news={"ZQA.US": [[item(1)]]})

    def tamper(t, out):
        if t == table and out:
            return out[1:] if len(out) > 1 else [dict(out[0], decided_at="2026-01-01T00:00:00.000000Z")]
        return out
    w.tamper = tamper
    code, rep = go(monkeypatch, tmp_path, w, "--write")
    assert code == 1
    if table != rn.TABLE_RUNS:
        assert rn.TABLE_RUNS not in [t for t, _ in w.loads]


def test_w5_without_write_only_the_ledger_is_charged(monkeypatch, tmp_path):
    w = World(news={"ZQA.US": [[item(1)]]})
    code, rep = go(monkeypatch, tmp_path, w)
    assert code == 0 and not rep["recorded"]
    assert {t for t, _ in w.loads} == {rn.TABLE_BUDGET}
    assert sum(r["calls"] for r in rows(w, rn.TABLE_BUDGET)) == 15               # three names, one request each


def test_w5_off_reads_nothing(monkeypatch, tmp_path):
    monkeypatch.setenv("TFB_RESEARCH_NEWS", "off")
    w = World()
    assert rn.main(["--out", str(tmp_path / "n.json")], session=object(), opener=w.opener) == 0 and w.urls == []


def test_w5_the_read_back_selects_only_its_run():
    with pytest.raises(rn.Stop):
        rn.sql_readback("p", "d", rn.TABLE_ITEMS, "rn2-x' OR TRUE --")
    with pytest.raises(rn.Stop):
        rn.sql_known("p", "d", "2026-12-16' OR 1=1 --")


# --------------------------------------------------------------------------- review of 0ea24402 (Codex)
def test_r1_a_returned_item_not_kept_is_never_coverage():
    w = World(news={"ZQA.US": [[dict(item(1), tags=None)]], "ZQB.US": [[item(2, syms=("ZQB.US",)),
                                                                        dict(item(3, syms=("ZQB.US",)), link="ftp://x")]]})
    a, b = collect(w, "ZQA.US"), collect(w, "ZQB.US")
    assert (a["status"], b["status"]) == ("failed", "partial")
    assert "rejected" in a["reason"] and "rejected" in b["reason"]


def test_r2_the_first_run_creates_the_tables_before_reading_them(monkeypatch, tmp_path):
    w = World(news={"ZQA.US": [[item(1)]]})
    events = []
    real = w.query

    def query(sql):
        events.append(("read", rn.TABLE_ITEMS if rn.TABLE_ITEMS in sql else "other"))
        return real(sql)
    w.query = query
    for k, v in (("TFB_BQ_PROJECT", "p"), ("TFB_BQ_DATASET", "d"), ("EODHD_API_KEY", KEY), ("TFB_RESEARCH_NEWS", "on")):
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(rn.cs, "query_all", lambda session, project, location, sql, label=None: w.query(sql))
    monkeypatch.setattr(rn.asd, "ensure_table", lambda s, p, d, t, spec=None: events.append(("ensure", t)))
    monkeypatch.setattr(rn.asd, "load", w.load)
    code = rn.main(["--out", str(tmp_path / "n.json"), "--write"], session=object(), opener=w.opener,
                   sleep=lambda s: None, now_fn=lambda: NOW)
    assert code == 0
    first_items_read = events.index(("read", rn.TABLE_ITEMS))
    assert ("ensure", rn.TABLE_ITEMS) in events[:first_items_read]


def test_r3_a_limited_sweep_is_a_dry_run_only(monkeypatch, tmp_path):
    w = World(news={"ZQA.US": [[item(1)]]})
    code, rep = go(monkeypatch, tmp_path, w, "--write", "--limit", "2")
    assert code == 1 and rep is None and not w.urls and not w.loads
    code, rep = go(monkeypatch, tmp_path, w, "--limit", "2")
    assert code == 0 and rep["bound"] == 2 and not rep["recorded"]
    assert sum(u.startswith(rn.NEWS_URL) for u in w.urls) == 2


# --------------------------------------------------------------------------- review of 0ea24402 (ChatGPT): guards
def test_g1_a_name_reached_after_midnight_is_budget_skipped_without_a_request():
    w = World(news={"ZQA.US": [[item(1)]]})
    meter = rn.Extra(100, first=rn.CALLS_PER_REQUEST, day="2026-12-18", now_fn=lambda: NOW)
    r = rn.collect_name("ZQA.US", KEY, "2026-12-18", "2026-12-19", w.opener, lambda s: None, lambda: NOW, meter)
    assert r["status"] == "budget_skipped" and not r["attempts"] and not w.urls


def test_g2_a_future_counter_stops_even_with_room():
    with pytest.raises(rn.Stop, match="verified counter"):
        rn.plan_budget({"dailyRateLimit": 400000, "apiRequests": 0, "apiRequestsDate": "2026-12-20"}, 3, "2026-12-19")


def test_g3_a_ledger_that_does_not_read_back_stops_before_any_news_request(monkeypatch, tmp_path):
    w = World(news={"ZQA.US": [[item(1)]]})
    w.tamper = lambda t, out: [] if t == rn.TABLE_BUDGET else out
    code, _ = go(monkeypatch, tmp_path, w, "--write")
    assert code == 1 and not any(u.startswith(rn.NEWS_URL) for u in w.urls)


def test_g4_unicode_titles_cluster_by_their_letters():
    a = rn.item_rows({"title": "رفع التوزيعات!", "link": "https://a.example/1", "date": "x", "symbols": [],
                      "tags": [], "sentiment": None}, frozenset(), "s", "t")
    b = rn.item_rows({"title": "رفع  التوزيعات", "link": "https://b.example/2", "date": "x", "symbols": [],
                      "tags": [], "sentiment": None}, frozenset(), "s", "t")
    assert a["cluster"]["cluster_id"] == b["cluster"]["cluster_id"]


def test_g5_a_long_retry_after_ends_the_name_without_waiting():
    slept = []

    def opener(req, timeout):
        return Resp(429, b"busy", {"Retry-After": "3600", "Content-Length": "4"})
    r = rn.collect_name("ZQA.US", KEY, "2026-12-18", "2026-12-19", opener, slept.append, lambda: NOW, rn.Extra(100))
    assert r["status"] == "failed" and len(r["attempts"]) == 1 and not slept and "pause" in r["reason"]
    assert r["attempts"][0]["retry_after_s"] == 3600


def test_g6_the_throttle_spaces_requests_and_honours_a_hold():
    slept = []
    t = rn.Throttle(lambda: NOW, slept.append, per_minute=2)
    t.wait(), t.wait()
    assert slept == []
    t.wait()
    assert slept == [60.0]
    slept.clear()
    t2 = rn.Throttle(lambda: NOW, slept.append)
    t2.hold(37)
    t2.wait()
    assert slept == [37.0]


def test_g7_no_column_is_a_reserved_word_of_googlesql():
    reserved = {"all", "and", "any", "array", "as", "asc", "assert_rows_modified", "at", "between", "by", "case",
                "cast", "collate", "contains", "create", "cross", "cube", "current", "default", "define", "desc",
                "distinct", "else", "end", "enum", "escape", "except", "exclude", "exists", "extract", "false",
                "fetch", "following", "for", "from", "full", "group", "grouping", "groups", "hash", "having", "if",
                "ignore", "in", "inner", "intersect", "interval", "into", "is", "join", "lateral", "left", "like",
                "limit", "lookup", "merge", "natural", "new", "no", "not", "null", "nulls", "of", "on", "or", "order",
                "outer", "over", "partition", "preceding", "proto", "qualify", "range", "recursive", "respect",
                "right", "rollup", "rows", "select", "set", "some", "struct", "tablesample", "then", "to", "treat",
                "true", "unbounded", "union", "unnest", "using", "when", "where", "window", "with", "within"}
    assert not [f["name"] for s in rn.SCHEMAS.values() for f in s if f["name"].lower() in reserved]


def test_g8_an_origin_run_verifies_only_whole(monkeypatch, tmp_path):
    w = World(news={"ZQA.US": [[item(1)]]})
    go(monkeypatch, tmp_path, w, "--write")
    run = rows(w, rn.TABLE_RUNS)[0]["news_run"]
    check = lambda: rn.verify_origin(w.query, "p", "d", run)  # noqa: E731
    assert check()
    w.loads.append((rn.TABLE_RUNS, [dict(rows(w, rn.TABLE_RUNS)[0])]))     # a duplicated manifest
    assert not check()
    w.loads.pop()
    rows(w, rn.TABLE_COVERAGE)[0]["symbol"] = "ZQQ.US"                    # evidence no longer the bound list
    assert not check()
    rows(w, rn.TABLE_COVERAGE)[0]["symbol"] = "ZQA.US"
    assert check()
    man = rows(w, rn.TABLE_RUNS)[0]
    good = dict(man)
    # each check on its own: the field changes and the manifest hash is made to agree with it
    for field, value in (("report_sha256", "0" * 64), ("news_sha256", "1" * 64), ("bound_sha256", "2" * 64),
                         ("bound_names", 7)):
        man.update(good)
        man[field] = value
        man["manifest_sha256"] = rn.manifest_sha({k: (str(v) if isinstance(v, int) else v) for k, v in man.items()})
        assert not check(), field
    man.update(good)
    assert check()


def test_g9_a_second_run_spends_what_the_first_left(monkeypatch, tmp_path):
    w = World(news={"ZQA.US": [[item(1)]]}, symbols=("ZQA.US", "ZQB.US"),
              user={"dailyRateLimit": 200, "apiRequests": 0, "apiRequestsDate": "2026-12-19"})
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0                   # ceiling 20: reserves 20, spends 10
    assert sum(r["calls"] for r in rows(w, rn.TABLE_BUDGET)) == 10
    w.user = {"dailyRateLimit": 200, "apiRequests": 10, "apiRequestsDate": "2026-12-19"}
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0                   # the remaining 10: two more names
    assert sum(u.startswith(rn.NEWS_URL) for u in w.urls) == 4
    assert sum(r["calls"] for r in rows(w, rn.TABLE_BUDGET)) == 20


def test_g10_an_open_reservation_of_another_run_counts_against_the_guard(monkeypatch, tmp_path):
    w = World(news={"ZQA.US": [[item(1)]]}, symbols=("ZQA.US", "ZQB.US", "ZQC.US", "ZQD.US"),
              user={"dailyRateLimit": 1000, "apiRequests": 870, "apiRequestsDate": "2026-12-19"})
    w.loads.append((rn.TABLE_BUDGET, [{"news_run": "rn2-20261219T200000Z-00000000", "budget_date": "2026-12-19",
                                       "entry": "reserve", "calls": 10, "recorded": True,
                                       "entered_at": "2026-12-19T20:00:00.000000Z"}]))
    assert go(monkeypatch, tmp_path, w, "--write")[0] == 0                   # guard 900 - 870 - 10 open = 20
    assert sum(u.startswith(rn.NEWS_URL) for u in w.urls) == 4


def test_g11_an_open_reservation_that_appears_after_planning_is_counted(monkeypatch, tmp_path):
    w = World(news={"ZQA.US": [[item(1)]]}, symbols=("ZQA.US", "ZQB.US"),
              user={"dailyRateLimit": 1000, "apiRequests": 880, "apiRequestsDate": "2026-12-19"})
    real = w.load

    def load(s, p, d, loc, table, day, rows_, run_id, **k):
        n = real(s, p, d, loc, table, day, rows_, run_id, **k)
        if table == rn.TABLE_BUDGET and rows_[0]["entry"] == "reserve" and len(w.loads) == 1:
            w.loads.append((rn.TABLE_BUDGET, [dict(rows_[0], news_run="rn2-20261219T231000Z-11111111", calls=10)]))
        return n
    w.load = load
    code, _ = go(monkeypatch, tmp_path, w, "--write")
    assert code == 1 and not any(u.startswith(rn.NEWS_URL) for u in w.urls)


def test_g12_a_run_is_closed_even_when_it_spent_its_whole_reservation(monkeypatch, tmp_path):
    w = World(news={"ZQA.US": [[item(1)]]}, user={"dailyRateLimit": 100, "apiRequests": 0,
                                                     "apiRequestsDate": "2026-12-19"})
    go(monkeypatch, tmp_path, w, "--write")
    assert [(r["entry"], r["calls"]) for r in rows(w, rn.TABLE_BUDGET)] == [("reserve", 10), ("release", 0)]
