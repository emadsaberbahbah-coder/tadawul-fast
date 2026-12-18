"""PR 1311 at a2b1d346. Place beside test_research_feeds.py.

Run with python -m pytest -q tests/test_research_feeds_review_a2b1d346.py
Uses the PR's synthetic feeds, clock, network and in-memory archive.
"""

from __future__ import annotations

import base64
import datetime as dt
import gzip
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_feeds as tf  # noqa: E402

rf = tf.rf


# R1. A rejected entry is still present in any raw replay of this response.
@pytest.mark.parametrize("mark", ["©", "&#169;", "&#xA9;"])
def test_rejected_entry_rights_require_xml_decoding_before_raw_replay(monkeypatch, tmp_path, mark):
    w = tf.World()
    url = tf.url_of("bls", "cpi.rss")
    extra = (f"<entry><id>rejected</id><rights>{mark} 2026 Third Party Example Press</rights>"
             "<content>RESERVED_MARKER</content></entry>").encode()
    w.bodies[url] = w.bodies[url].replace(b"</feed>", extra + b"</feed>")
    assert b"RESERVED_MARKER" in w.bodies[url]
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    row = next(r for r in w.table(rf.TABLE_FETCHES) if r["url"] == url)
    assert not row["replayable"] and not row["body_gz_b64"]


@pytest.mark.parametrize("title", ["Meeting", "Réunion"])
def test_unrestricted_utf8_does_not_acquire_a_copyright_marker(monkeypatch, tmp_path, title):
    w = tf.World()
    url = tf.url_of("federal_reserve_board", "press_monetary.xml")
    w.bodies[url] = tf.fed([(title, "https://www.federalreserve.gov/meeting.htm",
                             "Wed, 9 Dec 2026 10:00:00 GMT")])
    assert "©" not in w.bodies[url].decode("utf-8")
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    row = next(r for r in w.table(rf.TABLE_FETCHES) if r["url"] == url)
    assert row["replayable"] and row["body_gz_b64"]
    assert gzip.decompress(base64.b64decode(row["body_gz_b64"])) == w.bodies[url]


# R2. Confirm that independent waits accumulate, even in diagnostic mode.
@pytest.mark.parametrize("args", [[], ["--validate"], ["--write"], ["--validate", "--write"]],
                         ids=["diagnostic", "validate_only", "sweep", "record_validation"])
def test_two_hosts_are_quiet_before_their_deadlines(monkeypatch, tmp_path, args):
    w = tf.World()
    hosts = {"www.bls.gov", "www.bis.org"}
    for h in hosts:
        w.robots[h] = (429, b"", {"Retry-After": "14400"})
    assert tf.go(monkeypatch, tmp_path, w, *args)[0] == 0
    assert {r["host"] for r in w.table(rf.TABLE_COOLDOWNS)} == hosts
    assert len(w.table(rf.TABLE_COOLDOWNS)) == 2
    if "--write" not in args:
        assert not w.table(rf.TABLE_RUNS) and not w.table(rf.TABLE_VALIDATION)
    w.urls.clear()
    for h in hosts:
        w.robots[h] = (404, b"")
    assert tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=3))[0] == 0
    assert not [u for u in w.urls if u.split("/")[2] in hosts]
    assert tf.cov(w)[tf.url_of("bis_statistics")]["status"] == "collected"
    w.urls.clear()
    assert tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=4))[0] == 0
    assert {u.split("/")[2] for u in w.urls} >= hosts


def test_bad_cooldown_readback_stops_before_the_next_request(monkeypatch, tmp_path):
    w = tf.World()
    first = rf.feed_registry(tf.NOW)[1][0]["host"]
    w.robots[first] = (429, b"", {"Retry-After": "14400"})
    observed = []

    def tamper(table, rows):
        if table == rf.TABLE_COOLDOWNS and rows:
            observed.append(rows[0]["host"])
            return []
        return rows

    w.tamper = tamper
    assert tf.go(monkeypatch, tmp_path, w, "--validate", "--write")[0] == 1
    assert observed == [first] and w.urls == [f"https://{first}/robots.txt"]
    assert not w.table(rf.TABLE_RUNS)


# R6. An explicit HTTP(S) base with no authority cannot prove a release URL.
@pytest.mark.parametrize("basis", ["https://[bad/", "https:///", "https://"])
def test_missing_authority_cannot_turn_xml_base_into_an_official_bls_key(basis):
    url = tf.url_of("bls", "cpi.rss")
    body = tf.bls_default().replace(
        b'<link href="https://www.bls.gov/news.release/archives/cpi_12102026.htm"',
        f'<link xml:base="{basis}" href="/news.release/archives/cpi_12102026.htm"'.encode())
    parsed = rf.parse_feed(body, url)
    if parsed["error"]:
        return
    items = rf.identify("bls", "raw_permitted", parsed["items"])
    assert any(i["announcement_key"] == "bls|cpi|2026-11-10" for i in items)
    assert all(not i["announcement_key"] for i in items if i["native_id"] == "cpi-2026_12_10__08_00_44")


@pytest.mark.parametrize("address", [
    "https:///news.release/archives/cpi_12102026.htm",
    "https:/news.release/archives/cpi_12102026.htm",
])
def test_malformed_absolute_href_cannot_borrow_bls_authority(address):
    url = tf.url_of("bls", "cpi.rss")
    body = tf.bls_default().replace(
        b"https://www.bls.gov/news.release/archives/cpi_12102026.htm", address.encode())
    parsed = rf.parse_feed(body, url)
    if parsed["error"]:
        return
    items = rf.identify("bls", "raw_permitted", parsed["items"])
    assert any(i["announcement_key"] == "bls|cpi|2026-11-10" for i in items)
    assert all(not i["announcement_key"] for i in items if i["native_id"] == "cpi-2026_12_10__08_00_44")


# R7. Losing an item without a reliable comparison must not hide a possible gap.
@pytest.mark.parametrize("current,removed,expected", [
    ("2026-12-10T09:00:00Z", "", "gap_possible"),
    ("", "2026-12-18T09:00:00Z", "gap_possible"),
    ("2026-12-10T09:00:00Z", "2026-12-18T09:00:00Z", "gap_possible"),
    ("2026-12-10T09:00:00Z", "2026-12-01T09:00:00Z", "unproven"),
], ids=["undated_vanished", "undated_current", "newer_vanished", "ordinary_rolloff"])
def test_vanished_revision_date_comparison(monkeypatch, tmp_path, current, removed, expected):
    w = tf.World()
    url = tf.url_of("bis_cb_speeches")
    anchor = ("Pinned", "https://www.bis.org/review/a.htm", current)
    other = ("Other", "https://www.bis.org/review/b.htm", removed)
    w.bodies[url] = tf.bis1([anchor, other])
    assert tf.go(monkeypatch, tmp_path, w, "--write")[0] == 0
    prior = tf.last_run(w)
    assert rf.verify_origin(w.query, "p", "d", prior) and tf.cov(w)[url]["items"] == 2
    w.bodies[url] = tf.bis1([anchor])
    assert tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=3))[0] == 0
    c = tf.cov(w)[url]
    assert c["overlap_observed"] and c["predecessor_run"] == prior
    assert c["window_status"] == expected


def test_no_item_lost_needs_no_date_comparison(monkeypatch, tmp_path):
    w = tf.World()
    url = tf.url_of("bis_cb_speeches")
    w.bodies[url] = tf.bis1([("Pinned", "https://www.bis.org/review/a.htm", "")])
    for hours in (0, 3):
        assert tf.go(monkeypatch, tmp_path, w, "--write", now=tf.NOW + dt.timedelta(hours=hours))[0] == 0
    assert tf.cov(w)[url]["window_status"] == "unproven"


# R8. An ambiguous newest validation cannot reactivate an earlier passing row.
@pytest.mark.parametrize("duplicate", [False, True], ids=["one_failure", "duplicated_failure"])
def test_newer_failed_validation_cannot_revive_old_pass(monkeypatch, tmp_path, duplicate):
    w = tf.World()
    url = tf.url_of("bis_press")
    assert tf.go(monkeypatch, tmp_path, w, "--validate", "--write")[0] == 0
    old = next(v for v in w.table(rf.TABLE_VALIDATION) if v["endpoint_url"] == url)
    assert old["passed"]
    w.special[url] = (500, b"", {})
    assert tf.go(monkeypatch, tmp_path, w, "--validate", "--write", now=tf.NOW + dt.timedelta(hours=1))[0] == 0
    batches = [rows for table, rows in w.loads if table == rf.TABLE_VALIDATION]
    latest = next(r for r in batches[-1] if r["endpoint_url"] == url)
    assert not latest["passed"] and rf.validation_sha(latest) == latest["row_sha256"]
    if duplicate:
        batches[-1].append(dict(latest))
    del w.special[url]
    now = tf.NOW + dt.timedelta(hours=3)
    code, _ = tf.go(monkeypatch, tmp_path, w, "--write", now=now)
    assert code == 0
    c = tf.cov(w)[url]
    if c["status"] == "collected":
        assert c["validation_id"] != old["validation_id"], "an older pass was used after a failed validation"
        rows = [v for v in w.table(rf.TABLE_VALIDATION) if v["validation_id"] == c["validation_id"]]
        assert len(rows) == 1 and rf._parse_stamp(rows[0]["validated_at"]) == now and rows[0]["passed"]
    else:
        assert c["status"] == "not_validated"
