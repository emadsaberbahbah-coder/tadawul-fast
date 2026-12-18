"""Offline recheck for PR 1311 at a6851b26. Place beside test_research_feeds.py.

Run with python -m pytest -q tests/test_research_feeds_review_a6851b26.py
All requests, responses and BigQuery operations use the PR's synthetic World.
"""
from __future__ import annotations

import base64
import datetime as dt
import gzip
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_feeds as tf  # noqa: E402

rf = tf.rf


# R1. Do not attach a replay body until the entire response has cleared retention.
@pytest.mark.parametrize("case", ["atom_rights", "rejected_item", "later_429", "ordinary_marker"])
def test_no_replay_of_explicitly_restricted_feed(monkeypatch, tmp_path, case):
    w = tf.World()
    notice = b"Copyright 2026 Third Party Example Press. All rights reserved. RESERVED_MARKER"
    if case == "atom_rights":
        url = tf.url_of("bls", "cpi.rss")
        w.bodies[url] = w.bodies[url].replace(b"<entry>", b"<entry><rights>" + notice + b"</rights>", 1)
    else:
        url = tf.url_of("federal_reserve_board", "press_monetary.xml")
        title = "" if case == "rejected_item" else "Restricted"
        w.bodies[url] = tf.fed([("Allowed", "https://www.federalreserve.gov/a.htm", "Wed, 9 Dec 2026 10:00:00 GMT"),
                                (title, "https://www.federalreserve.gov/b.htm", "Wed, 9 Dec 2026 11:00:00 GMT")])
        w.bodies[url] = w.bodies[url].replace(b"Board text " + title.encode() + b"]]", notice + b"]]")
        if case == "later_429":
            w.special[tf.url_of("federal_reserve_board", "press_enforcement.xml")] = (429, b"", {"Retry-After": "14400"})
    assert notice in w.bodies[url]
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    assert url in w.urls
    for row in w.table(rf.TABLE_FETCHES):
        if row.get("body_gz_b64"):
            assert notice not in gzip.decompress(base64.b64decode(row["body_gz_b64"]))
    assert "RESERVED_MARKER" not in json.dumps(w.loads)


def test_retained_item_without_body_is_not_replayable(monkeypatch, tmp_path):
    w = tf.World()
    url = tf.url_of("federal_reserve_board", "press_monetary.xml")
    w.bodies[url] = tf.fed([("Allowed", "https://www.federalreserve.gov/a.htm", "Wed, 9 Dec 2026 10:00:00 GMT"),
                            ("Copyright 2026 Third Party Example Press", "https://www.federalreserve.gov/b.htm",
                             "Wed, 9 Dec 2026 11:00:00 GMT")])
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    fetch = next(r for r in w.table(rf.TABLE_FETCHES) if r["url"] == url)
    assert not fetch["body_gz_b64"] and not fetch["replayable"]
    assert not any(r["replayable"] for r in w.table(rf.TABLE_ITEMS) if r["title"] == "Allowed")


def test_bis_atom_content_must_not_supply_speech_fields(monkeypatch, tmp_path):
    w = tf.World()
    url = tf.url_of("bis_cb_speeches")
    content = (b'<atom:content xmlns:atom="http://www.w3.org/2005/Atom" type="application/xml">'
               b'<cb:person type="speaker"><cb:nameAsWritten>CONTENT_MARKER</cb:nameAsWritten></cb:person>'
               b'</atom:content>')
    w.bodies[url] = w.bodies[url].replace(b"<cb:speech>", content + b"<cb:speech>")
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    assert "CONTENT_MARKER" not in json.dumps(w.loads)


# R2. A 429 must survive failures in unrelated archive work.
@pytest.mark.parametrize("validate_only", [True, False], ids=["validate", "sweep"])
@pytest.mark.parametrize("interrupt", [False, True], ids=["normal", "readback_error"])
def test_wait_survives_later_validation_error(monkeypatch, tmp_path, validate_only, interrupt):
    w = tf.World()
    host = "www.bls.gov"
    w.robots[host] = (429, b"", {"Retry-After": "14400"})
    broken = []

    def readback(table, rows):
        if interrupt and table == rf.TABLE_VALIDATION and rows:
            broken.append(table)
            raise RuntimeError("unrelated validation read failed")
        return rows

    w.tamper = readback
    args = ["--write"] + (["--validate"] if validate_only else [])
    code, _ = tf.go(monkeypatch, tmp_path, w, *args)
    assert f"https://{host}/robots.txt" in w.urls
    assert bool(broken) is interrupt and code == int(interrupt)
    w.tamper = None
    w.robots[host] = (404, b"")
    w.urls.clear()
    assert tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=3))[0] == 0
    assert any("www.bis.org" in u for u in w.urls)
    assert not [u for u in w.urls if host in u], "a pending four-hour wait was lost"
    assert tf.cov(w)[tf.url_of("bls", "cpi.rss")]["status"] == "cooldown"


@pytest.mark.parametrize("args", [[], ["--validate"]], ids=["dry_sweep", "dry_validate"])
def test_diagnostic_requests_cannot_lose_a_cooldown(monkeypatch, tmp_path, args):
    # Either avoid outbound requests in an unmetered mode or retain operational waits.
    w = tf.World()
    host = "www.bls.gov"
    w.robots[host] = (429, b"", {"Retry-After": "14400"})
    tf.go(monkeypatch, tmp_path, w, *args)
    assert not w.table(rf.TABLE_RUNS) and not w.table(rf.TABLE_ITEMS)
    if f"https://{host}/robots.txt" not in w.urls:
        return
    w.robots[host] = (404, b"")
    w.urls.clear()
    assert tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=3))[0] == 0
    assert not [u for u in w.urls if host in u], "a diagnostic request obtained a 429 that the sweep ignored"


@pytest.mark.parametrize("days", [8, 367])
def test_representable_wait_preserves_deadline(monkeypatch, tmp_path, days):
    w = tf.World()
    host = "www.bls.gov"
    w.robots[host] = (429, b"", {"Retry-After": str(days * 86400)})
    assert tf.go(monkeypatch, tmp_path, w, "--validate", "--write")[0] == 0
    rows = [r for r in w.table(rf.TABLE_COOLDOWNS) if r["host"] == host]
    assert len(rows) == 1
    assert rf._parse_stamp(rows[0]["cooldown_until"]) >= tf.NOW + dt.timedelta(days=days)


# R3. Specificity uses the same octets as matching. These paths use no wildcards.
@pytest.mark.parametrize("allow,deny,expected", [
    ("/feed/", "/feed/c", False),
    ("/%66eed/", "/feed/c", False),
    ("/feed/", "/%66eed/", True),
    ("/feed/%63", "/feed/", True),
], ids=["plain", "encoded_shorter", "equivalent_tie", "encoded_longer"])
def test_specificity_after_normalization(allow, deny, expected):
    rules = f"User-agent: *\nAllow: {allow}\nDisallow: {deny}\n"
    url = tf.url_of("bls", "cpi.rss")
    assert rf.robots_decide(rules, rf.UA_TOKEN, url)[0] is expected


# R4. Initial validation runs before the collection-level exception handler.
@pytest.mark.parametrize("fault", ["rss_time", "parser_exception"])
@pytest.mark.parametrize("prior_pass", [False, True], ids=["initial_validation", "collection"])
def test_processing_error_is_local_in_both_phases(monkeypatch, tmp_path, fault, prior_pass):
    w = tf.World()
    url = tf.url_of("federal_reserve_board", "press_monetary.xml")
    if prior_pass:
        assert tf.go(monkeypatch, tmp_path, w, "--validate", "--write",
                     now=tf.NOW - dt.timedelta(hours=3))[0] == 0
    if fault == "rss_time":
        # Local time is representable but conversion to UTC crosses the upper bound.
        w.bodies[url] = tf.fed([("Synthetic", "https://www.federalreserve.gov/release.htm",
                                "Fri, 31 Dec 9999 23:50:00 -0200")])
    else:
        original = rf.parse_feed

        def parse(body, base_url):
            if base_url == url:
                raise RuntimeError("synthetic local parse failure")
            return original(body, base_url)

        monkeypatch.setattr(rf, "parse_feed", parse)
    code, _ = tf.go(monkeypatch, tmp_path, w, "--write")
    assert code == 0, "one endpoint prevented the entire sweep"
    rows = tf.cov(w)
    assert len(rows) == 13 and all(r["status"] == "collected" for u, r in rows.items() if u != url)
    if rows[url]["status"] == "collected":
        assert fault == "rss_time"
        assert all(i["published_at"] is None for i in w.table(rf.TABLE_ITEMS) if i["title"] == "Synthetic")
    else:
        assert rows[url]["status"] in ("not_validated", "failed")


# R5. Validation reuse changes retrieval order relative to processing order.
def test_first_seen_is_earliest_receipt_with_staggered_validation(monkeypatch, tmp_path):
    w = tf.World()
    cpi = tf.url_of("bls", "cpi.rss")
    emp = tf.url_of("bls", "empsit.rss")
    w.special[cpi] = (429, b"", {"Retry-After": "120"})
    assert tf.go(monkeypatch, tmp_path, w, "--validate", "--write", now=tf.NOW - dt.timedelta(hours=3))[0] == 0
    del w.special[cpi]
    w.bodies[emp] = w.bodies[cpi]
    w.urls.clear()
    ticks = iter(tf.NOW + dt.timedelta(seconds=i) for i in range(500))
    assert tf.go(monkeypatch, tmp_path, w, "--write", clock=lambda: next(ticks))[0] == 0
    item = next(i for i in w.table(rf.TABLE_ITEMS) if i["announcement_key"] == "bls|cpi|2026-12-10")
    receipts = [r for r in w.table(rf.TABLE_RECEIPTS)
                if (r["item_id"], r["revision_id"]) == (item["item_id"], item["revision_id"])]
    assert {r["endpoint_url"] for r in receipts} == {cpi, emp}
    assert item["first_seen_at"] == min(r["retrieved_at"] for r in receipts)


# R6. A broken explicit base cannot establish an official release URL.
@pytest.mark.parametrize("base", ["https://mirror.example.org/", "https://[bad/"], ids=["mirror", "malformed"])
def test_unusable_atom_base_cannot_prove_bls_key(base):
    url = tf.url_of("bls", "cpi.rss")
    body = tf.bls_default().replace(
        b'<link href="https://www.bls.gov/news.release/archives/cpi_12102026.htm"',
        f'<link xml:base="{base}" href="/news.release/archives/cpi_12102026.htm"'.encode())
    parsed = rf.parse_feed(body, url)
    if parsed["error"]:
        return
    rows = rf.identify("bls", "raw_permitted", parsed["items"])
    assert any(r["announcement_key"] == "bls|cpi|2026-11-10" for r in rows)
    assert all(not i["announcement_key"] for i in rows if i["native_id"] == "cpi-2026_12_10__08_00_44")


# R7. The previous receipt can refer to an item stored by a different run.
def test_unverified_item_date_cannot_hide_a_gap(monkeypatch, tmp_path):
    w = tf.World()
    url = tf.url_of("bis_cb_speeches")
    anchor = ("Anchor", "https://www.bis.org/review/r261210x.htm", "2026-12-10T09:00:00Z")
    newer = ("Other", "https://www.bis.org/review/r261218x.htm", "2026-12-18T09:00:00Z")
    w.bodies[url] = tf.bis1([anchor, newer])
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    holder = tf.last_run(w)
    assert tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=3))[0] == 0
    pred = tf.last_run(w)
    assert tf.cov(w)[url]["new_revisions"] == 0
    row = next(i for i in w.table(rf.TABLE_ITEMS) if i["title"] == "Other")
    assert row["feed_run"] == holder
    row["published_at"] = "2026-12-01T09:00:00.000000Z"
    assert not rf.verify_origin(w.query, "p", "d", holder)
    w.bodies[url] = tf.bis1([anchor])
    old = tf.last_run(w)
    code, _ = tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=6))
    if code != 0:
        assert tf.last_run(w) == old
        return
    c = tf.cov(w)[url]
    assert c["predecessor_run"] != pred or c["window_status"] == "gap_possible"


# R8. Publication must be able to pass the same proof required for reuse.
def test_duplicate_validation_cannot_publish_an_unverifiable_run(monkeypatch, tmp_path):
    w = tf.World()
    assert tf.go(monkeypatch, tmp_path, w, "--validate", "--write")[0] == 0
    vals = next(rows for table, rows in w.loads if table == rf.TABLE_VALIDATION)
    vals.append(dict(vals[0]))
    code, _ = tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=3))
    if code != 0:
        assert not w.table(rf.TABLE_RUNS)
        return
    assert rf.verify_origin(w.query, "p", "d", tf.last_run(w)), "run published under a duplicate validation id"

