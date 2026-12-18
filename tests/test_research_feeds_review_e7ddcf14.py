"""Offline review of PR 1311, e7ddcf14. Place beside test_research_feeds.py.

Uses the PR's synthetic World with a simulated archive and clock.
Run with python -m pytest -q tests/test_research_feeds_review_e7ddcf14.py
The feed bodies are synthetic. No services are contacted.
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

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_feeds as tf  # noqa: E402

rf = tf.rf


# R1. Respect each source's approved projection, including the revision hash.
def test_press_rows_use_only_registry_fields(monkeypatch, tmp_path):
    w = tf.World()
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    items = w.table(rf.TABLE_ITEMS)
    press = [i for i in items if i["source_id"] == "bis_press"]
    speeches = [i for i in items if i["source_id"] == "bis_cb_speeches"]
    assert speeches and all(i["speaker"] == "A. Speaker" for i in speeches)
    assert press and all(not any(i.get(k) for k in ("speaker", "issuing_institution", "occurrence_date"))
                         for i in press)


def test_press_excluded_fields_do_not_create_revisions(monkeypatch, tmp_path):
    w = tf.World()
    url = tf.url_of("bis_press")
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    assert any(i["source_id"] == "bis_press" for i in w.table(rf.TABLE_ITEMS))
    assert b"A. Speaker" in w.bodies[url]
    w.bodies[url] = w.bodies[url].replace(b"A. Speaker", b"B. Speaker")
    assert tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=3))[0] == 0
    assert tf.cov(w)[url]["status"] == "collected"
    assert tf.cov(w)[url]["new_revisions"] == 0


def test_speech_description_is_not_a_metadata_source(monkeypatch, tmp_path):
    w = tf.World()
    url = tf.url_of("bis_cb_speeches")
    w.bodies[url] = w.bodies[url].replace(
        b"ZZLEAK summary",
        b'<cb:person type="speaker"><cb:nameAsWritten>DESCRIPTION_ONLY</cb:nameAsWritten></cb:person>')
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    assert b"DESCRIPTION_ONLY" in w.bodies[url]
    assert "DESCRIPTION_ONLY" not in json.dumps(w.loads)


def test_bls_category_is_outside_the_item_projection(monkeypatch, tmp_path):
    w = tf.World()
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    rows = [r for r in w.table(rf.TABLE_ITEMS) if r["source_id"] == "bls"]
    assert rows and all(not json.loads(i.get("categories") or "[]") for i in rows)


def test_explicit_third_party_board_item_is_excluded_even_from_raw_replay(monkeypatch, tmp_path):
    w = tf.World()
    url = tf.url_of("federal_reserve_board", "press_monetary.xml")
    body = tf.fed([("Synthetic report", "https://www.federalreserve.gov/example.htm",
                    "Wed, 9 Dec 2026 12:00:00 GMT")])
    notice = b"Copyright 2026 Third Party Example Press. All rights reserved. EXCLUDED_CONTENT"
    w.bodies[url] = body.replace(b"Board text Synthetic report", notice)
    assert notice in w.bodies[url]
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    assert tf.cov(w)[tf.url_of("bis_statistics")]["status"] == "collected"
    for r in w.table(rf.TABLE_FETCHES):
        if r.get("body_gz_b64"):
            assert notice not in gzip.decompress(base64.b64decode(r["body_gz_b64"]))
    assert "EXCLUDED_CONTENT" not in json.dumps(w.loads)


# R2. A cooldown belongs to a host, independently of endpoint validation.
@pytest.mark.parametrize("where", ["robots", "feed"])
@pytest.mark.parametrize("validate_only", [True, False], ids=["validate_only", "ordinary"])
def test_429_keeps_host_quiet_through_next_sweep(monkeypatch, tmp_path, where, validate_only):
    w = tf.World()
    host = "www.bls.gov"
    url = tf.url_of("bls", "cpi.rss")
    # A valid earlier pass should survive this transient cooldown, then work again.
    assert tf.go(monkeypatch, tmp_path, w, "--validate", "--write", now=tf.NOW - dt.timedelta(hours=1))[0] == 0
    w.urls.clear()
    wait = (429, b"", {"Retry-After": "14400"})
    if where == "robots":
        w.robots[host] = wait
    else:
        w.special[url] = wait
    args = ["--write"] + (["--validate"] if validate_only else [])
    assert tf.go(monkeypatch, tmp_path, w, *args)[0] == 0
    assert (f"https://{host}/robots.txt" if where == "robots" else url) in w.urls
    w.robots[host] = (404, b"")
    w.special.clear()
    w.urls.clear()
    assert tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=3))[0] == 0
    assert any("www.bis.org" in u for u in w.urls)
    assert not [u for u in w.urls if host in u]
    assert tf.cov(w)[url]["status"] == "cooldown"
    assert tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=6))[0] == 0
    assert tf.cov(w)[url]["status"] == "collected"


def test_429_eight_day_wait_must_not_be_shortened_to_seven(monkeypatch, tmp_path):
    w = tf.World()
    host = "www.bls.gov"
    w.robots[host] = (429, b"", {"Retry-After": str(8 * 86400)})
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    w.robots[host] = (404, b"")
    w.urls.clear()
    assert tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(days=7, hours=3))[0] == 0
    assert not [u for u in w.urls if host in u]
    assert tf.cov(w)[tf.url_of("bls", "cpi.rss")]["status"] == "cooldown"


# R3. Apply the rules even with a UTF-8 signature. Preserve escaped reserved octets.
@pytest.mark.parametrize("rules,allowed", [
    (b"\xef\xbb\xbfUser-agent: *\nDisallow: /feed/", False),
    (b"User-agent: *\nDisallow: /feed/\nAllow: /feed%2Fcpi.rss", False),
    (b"User-agent: *\nDisallow: /feed/\nAllow: /feed/%63pi.rss", True),
    (b"User-agent: *\nDisallow: /feed/\nAllow: /feed/cpi.rss", True),
    (b"<html><title>Service unavailable</title></html>", False),
], ids=["bom", "escaped_separator", "escaped_unreserved", "plain_allow", "html_error_page"])
def test_robots_policy_for_registered_url(rules, allowed):
    url = tf.url_of("bls", "cpi.rss")
    pol = rf.robots_policy({"http": 200, "ok": True, "body": rules}, rf.UA_TOKEN, url, tf.NOW)
    assert (pol["decision"] == "allow") is allowed


# R4. Use an empty document type declaration. No entities or external references.
@pytest.mark.parametrize("encoding", ["UTF-8", "UTF-16"])
def test_empty_document_type_declaration_is_refused(encoding):
    xml = ('<?xml version="1.0" encoding="' + encoding + '"?><!DOCTYPE rss>'
           '<rss version="2.0"><channel><item><title>Report</title>'
           '<guid>opaque</guid></item></channel></rss>')
    parsed = rf.parse_feed(xml.encode(encoding), tf.url_of("federal_reserve_board"))
    assert parsed["error"] and not parsed["items"]


@pytest.mark.parametrize("bad", ["encoding", "link", "time"])
@pytest.mark.parametrize("prior_pass", [False, True], ids=["validation", "collection"])
def test_malformed_input_is_local_to_its_endpoint(monkeypatch, tmp_path, bad, prior_pass):
    w = tf.World()
    url = tf.url_of("bls", "cpi.rss")
    if prior_pass:
        assert tf.go(monkeypatch, tmp_path, w, "--validate", "--write",
                     now=tf.NOW - dt.timedelta(hours=3))[0] == 0
    body = tf.bls_default()
    if bad == "encoding":
        body = b'<?xml version="1.0" encoding="unknown-synthetic-encoding"?>' + body
    elif bad == "link":
        body = body.replace(b"https://www.bls.gov/", b"https://[bad/")
    else:
        body = body.replace(b"2026-12-10T08:30:00-05:00", b"0001-01-01T00:00:00+01:00")
    w.bodies[url] = body
    code, _ = tf.go(monkeypatch, tmp_path, w, "--write")
    assert code == 0, "one unreadable endpoint aborted the run"
    c = tf.cov(w)
    assert len(c) == 13 and all(r["status"] == "collected" for u, r in c.items() if u != url)
    if c[url]["status"] in ("not_validated", "failed") or c[url]["rejected"]:
        return
    # An otherwise usable native id may survive without a link or a publication instant.
    affected = [i for i in w.table(rf.TABLE_ITEMS) if (i.get("native_id") or "").startswith("cpi-2026_12")]
    assert affected and bad in ("link", "time")
    if bad == "link":
        assert all(not i["link"] and not i["announcement_key"] for i in affected)
    else:
        assert all(i["published_at"] is None for i in affected)


# R5. Verify timing and use the response once, after checking the validation row.
def test_p1_future_validation_cannot_authorize_collection(monkeypatch, tmp_path):
    w = tf.World()
    assert tf.go(monkeypatch, tmp_path, w, "--validate", "--write")[0] == 0
    row = next(iter(rf.latest_validations(w.table(rf.TABLE_VALIDATION)).values()))
    assert rf.eligibility(row, tf.NOW)[0]
    assert not rf.eligibility(row, tf.NOW - dt.timedelta(seconds=1))[0]


@pytest.mark.parametrize("days", [0, 1, 6], ids=["initial", "current_pass", "due_again"])
def test_single_get_per_endpoint_per_sweep(monkeypatch, tmp_path, days):
    w = tf.World()
    if days:
        assert tf.go(monkeypatch, tmp_path, w, "--validate", "--write",
                     now=tf.NOW - dt.timedelta(days=days))[0] == 0
    w.urls.clear()
    code, view = tf.go(monkeypatch, tmp_path, w, "--write")
    assert code == 0 and view["statuses"]["collected"] == 13
    assert view["validated_now"] == (0 if days == 1 else 13)
    assert len(set(w.urls)) == 17
    assert len(w.urls) == 17, "13 endpoints and 4 hosts, each requested once"


# R6. Item identity, dates and release associations.
def test_atom_updated_alone_is_not_published():
    body = tf.bls_default().replace(b"<published>2026-12-10T08:30:00-05:00</published>", b"")
    items = rf.parse_feed(body, tf.url_of("bls", "cpi.rss"))["items"]
    assert items[1]["published_at"] == "2026-11-10T13:30:00.000000Z"
    assert items[0]["published_at"] is None and items[0]["published_precision"] == "none"


def test_atom_link_local_base_must_not_prove_a_bls_archive_url():
    body = tf.bls_default().replace(
        b'<link href="https://www.bls.gov/news.release/archives/cpi_12102026.htm"',
        b'<link xml:base="https://mirror.example.org/" href="/news.release/archives/cpi_12102026.htm"')
    items = rf.identify("bls", "raw_permitted", rf.parse_feed(body, tf.url_of("bls", "cpi.rss"))["items"])
    assert items[1]["announcement_key"] == "bls|cpi|2026-11-10"
    assert items[0]["announcement_key"] is None
    assert items[0]["link"] == "https://mirror.example.org/news.release/archives/cpi_12102026.htm"


def test_bis_full_dates_never_collapse_to_a_month_key():
    g = "https://data.bis.org/topics/XRU"
    body = tf.stats([("Bilateral exchange rates, 2026-11-02 / Daily data", g, "XRU",
                      "Tue, 03 Nov 2026 10:00:00 GMT"),
                     ("Bilateral exchange rates, 2026-11-03 / Daily data", g, "XRU",
                      "Wed, 04 Nov 2026 10:00:00 GMT")])
    items = rf.identify("bis_statistics", "metadata_only", rf.parse_feed(body, g)["items"])
    assert len(items) == 2
    keys = [i["announcement_key"] for i in items if i["announcement_key"]]
    assert "bis|statistics|XRU|2026-11" not in keys and len(keys) == len(set(keys))


@pytest.mark.parametrize("period,valid", [("2026-10", True), ("2026-13", False)])
def test_bis_month_requires_a_real_period(period, valid):
    url = "https://data.bis.org/topics/XRU"
    body = tf.stats([(f"Exchange rates, {period} / Monthly", url, "XRU", "Thu, 26 Nov 2026 10:00:00 GMT")])
    items = rf.identify("bis_statistics", "metadata_only", rf.parse_feed(body, url)["items"])
    assert len(items) == 1
    assert items[0]["announcement_key"] == (f"bis|statistics|XRU|{period}" if valid else None)


def test_duplicate_guid_in_a_rejected_entry_invalidates_uniqueness():
    uri = "https://www.federalreserve.gov/newsevents/pressreleases/monetary20261209a.htm"
    body = tf.fed([("Release", uri, "Wed, 9 Dec 2026 10:00:00 GMT"),
                   ("", uri, "Wed, 9 Dec 2026 11:00:00 GMT")])
    parsed = rf.parse_feed(body, uri)
    if parsed["error"]:
        return
    items = rf.identify("federal_reserve_board", "raw_permitted", parsed["items"])
    assert parsed["rejected"] == 1
    assert len(items) == 1 and items[0]["id_basis"] == "fallback" and items[0]["announcement_key"] is None


def test_matching_bls_tokens_do_not_prove_an_impossible_date():
    uri = "https://www.bls.gov/news.release/archives/cpi_02302026.htm"
    body = tf.atom([("Release", uri, "cpi-2026_02_30__08_30_00", "2026-02-27T08:30:00-05:00")])
    items = rf.identify("bls", "raw_permitted", rf.parse_feed(body, uri)["items"])
    assert not any(i["announcement_key"] for i in items)


# R7. Use the exact revision of the verified predecessor, scoped by endpoint.
def test_p3_gap_uses_the_predecessor_receipt_revision(monkeypatch, tmp_path):
    # An item is corrected and then restored. The latest distinct revision
    # inserted in ITEMS is not the revision from the last successful fetch.
    w = tf.World()
    u = tf.url_of("bis_cb_speeches")
    anchor = ("Anchor", "https://www.bis.org/review/r261210x.htm", "2026-12-10T09:00:00Z")
    new = ("Other", "https://www.bis.org/review/r261218x.htm", "2026-12-18T09:00:00Z")
    old = (new[0], new[1], "2026-12-01T09:00:00Z")
    snapshots = [[anchor, new], [anchor, old], [anchor, new], [anchor]]
    for i, items in enumerate(snapshots):
        w.bodies[u] = tf.bis1(items)
        now = tf.NOW + dt.timedelta(hours=3 * i)
        assert tf.go(monkeypatch, tmp_path, w, "--write", now=now)[0] == 0
    c = tf.cov(w)[u]
    assert c["predecessor_run"] == w.table(rf.TABLE_RUNS)[-2]["feed_run"]
    assert c["overlap_observed"]
    assert c["window_status"] == "gap_possible", "the 18 Dec item vanished while the 10 Dec anchor remained"


def test_p3_endpoint_recovers_after_42_missed_fetches(monkeypatch, tmp_path):
    # World returns all predecessors. Apply the global SQL LIMIT exactly if present.
    w = tf.World()
    orig = w.query

    def bounded(sql):
        rows = orig(sql)
        m = re.search(r"ORDER BY r.started_at DESC LIMIT (\d+)$", sql)
        return rows[:int(m.group(1))] if m else rows

    w.query = bounded
    u = tf.url_of("bis_cb_speeches")
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    first = tf.last_run(w)
    w.special[u] = (500, b"", {})
    for i in range(1, 43):
        now = tf.NOW + dt.timedelta(hours=3 * i)
        assert tf.go(monkeypatch, tmp_path, w, "--write", now=now)[0] == 0
    del w.special[u]
    now = tf.NOW + dt.timedelta(hours=3 * 43)
    assert tf.go(monkeypatch, tmp_path, w, "--write", now=now)[0] == 0
    assert tf.cov(w)[u]["predecessor_run"] == first


def test_p3_failed_verifications_do_not_erase_an_older_verified_fetch(monkeypatch, tmp_path):
    w = tf.World()
    url = tf.url_of("bis_cb_speeches")
    for i in range(6):
        assert tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=3 * i))[0] == 0
    first = w.table(rf.TABLE_RUNS)[0]["feed_run"]
    for r in w.table(rf.TABLE_RUNS)[1:]:
        r["manifest_sha256"] = "0" * 64
    assert rf.verify_origin(w.query, "p", "d", first)
    assert tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=18))[0] == 0
    assert tf.cov(w)[url]["predecessor_run"] == first


# R8. Publication must match the read-back, including the stored hash and empty sets.
def test_p6_run_readback_compares_stored_manifest_field(monkeypatch, tmp_path):
    w = tf.World()

    intercepted = []

    def tamper(table, rows):
        if table == rf.TABLE_RUNS:
            intercepted.append(len(rows))
            return [dict(r, manifest_sha256="0" * 64) for r in rows]
        return rows

    w.tamper = tamper
    code, _ = tf.go(monkeypatch, tmp_path, w, "--write")
    assert intercepted and intercepted[0] == 1
    assert code == 1, "publication claimed success despite a bad stored manifest_sha256"


def test_p6_valid_registry_hash_must_authorize_recorded_endpoints(monkeypatch, tmp_path):
    w = tf.World()
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    run = tf.last_run(w)
    assert rf.verify_origin(w.query, "p", "d", run)
    assert any(r["source_id"] == "bis_press" for r in w.table(rf.TABLE_COVERAGE))
    m = w.table(rf.TABLE_RUNS)[0]
    old = next(k for k, (version, _) in rf.rn.REGISTRY_HISTORY.items() if version == "1.0.0")
    m["registry_sha256"] = old
    m["manifest_sha256"] = rf.manifest_sha(m)
    assert not rf.verify_origin(w.query, "p", "d", run), "registry 1.0.0 had no BIS endpoints"


def test_empty_item_readback_cannot_hide_an_extra_row(monkeypatch, tmp_path):
    w = tf.World()
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    row = w.table(rf.TABLE_ITEMS)[0]
    old = tf.last_run(w)
    orig = w.query
    injected = []

    def extra(sql):
        rows = orig(sql)
        if rf.TABLE_ITEMS + "` AS x WHERE x.feed_run = '" in sql:
            run = sql.split("x.feed_run = '")[1].split("'")[0]
            if run != old:
                assert not rows
                injected.append(run)
                return [dict(row, feed_run=run)]
        return rows

    w.query = extra
    code, _ = tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=3))
    assert injected, "expected zero items but the current run was never checked"
    assert code == 1 and tf.last_run(w) == old, "extra item must prevent publication"


def test_validation_proof_is_part_of_origin(monkeypatch, tmp_path):
    w = tf.World()
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    run = tf.last_run(w)
    assert rf.verify_origin(w.query, "p", "d", run)
    url = tf.url_of("bis_press")
    val = next(r for r in w.table(rf.TABLE_VALIDATION) if r["endpoint_url"] == url)
    assert val["validation_id"] == tf.cov(w)[url]["validation_id"]
    val["response_sha256"] = "0" * 64
    assert rf.validation_sha(val) != val["row_sha256"]
    assert not rf.verify_origin(w.query, "p", "d", run), "corrupted validation used by this run"
