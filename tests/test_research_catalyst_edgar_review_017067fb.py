"""PR 1307 at 017067fb. One accession can be observed under two filing dates.

Place beside the existing EDGAR tests. All requests, clock changes and writes
are local fakes. The first test uses the original World without any SQL adapter.
The second executes the archive selection in memory so its real date predicates
matter. Extend only the adapter if a fix introduces other GoogleSQL syntax.
"""
from __future__ import annotations

import datetime as dt
import re
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_research_catalyst_edgar as tv  # noqa: E402
import test_research_catalyst_edgar_review_5418eba0 as rv  # noqa: E402

ce = tv.ce
EARLY = tv.DAY - dt.timedelta(days=1)
OLD = EARLY.strftime("%Y%m%d")
TARGET = rv.OTHER
ACC = TARGET[-1]


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("unexpected live access")

    monkeypatch.setattr(ce.ams, "make_session", unexpected)
    monkeypatch.setattr(ce.ams, "_default_opener", unexpected)
    monkeypatch.setattr(ce.urllib.request, "urlopen", unexpected)
    monkeypatch.setenv("GITHUB_EVENT_NAME", "workflow_dispatch")


def earlier(row):
    return (*row[:3], OLD, row[-1])


def indexes(prior):
    return {OLD: tv.daily_index(prior, last="Dec 16, 2026"),
            rv.D: tv.daily_index([TARGET])}


def target_body():
    return tv.submission(ACC, cik=TARGET[0], filed=rv.D)


@pytest.mark.parametrize("case", ["failed-date", "deferred-next", "different-accession", "rejected-index"])
def test_r5_earliest_daily_sighting_survives_in_one_sweep(monkeypatch, case):
    prior = rv.A if case == "different-accession" else TARGET
    daily = indexes([earlier(prior)])
    if case == "rejected-index":
        daily[OLD] += b"malformed trailing row\n"
    w = tv.World(daily, tv.full_index([TARGET]), {ACC: target_body()})
    clock = [tv.NOW]

    def tick(req, timeout):
        clock[0] += dt.timedelta(seconds=1)
        return w.opener(req, timeout)

    cap = 1 if case == "deferred-next" else None
    res = rv.sweep(monkeypatch, w, [EARLY, tv.DAY], write=True, max_filings=cap,
                   opener=tick, now_fn=lambda: clock[0])
    first, second = res["rows"][ce.TABLE_DAYS]
    assert first["retrieved_at"] < second["full_retrieved_at"] < second["retrieved_at"]
    assert second["index_complete"] and second["reconciled"]
    files = [f for f in tv.rows(w, ce.TABLE_FILINGS) if f["accession"] == ACC]
    later = files[-1]
    assert later["index_date"] == tv.DAY.isoformat()
    if case == "deferred-next":
        assert later["status"] == "deferred" and later["retrieved_at"] is None
        assert later["attempts"] == 0 and not second["final"]
    else:
        assert later["status"] == "complete" and later["published_at"] == tv.DAY.isoformat()
    if case in ("failed-date", "deferred-next"):
        assert first["index_complete"] and first["date_conflicts"] == 1 and not first["final"]
        assert len(files) == 2 and files[0]["status"] == "failed"
        assert files[0]["first_seen_at"] == first["retrieved_at"]
        expected = first["retrieved_at"]
    else:
        assert len(files) == 1
        expected = second["full_retrieved_at"]
    assert later["first_seen_at"] == expected, "a later binding lost the first accepted listing"


class Archive(tv.World):
    """Execute selection SQL rather than returning every date as World.query does.

    The fake stores UTC timestamps in the exact FORMAT_TIMESTAMP output format.
    Read-back queries and their body hashes still use the original World fake.
    """
    def query(self, sql):
        if "AS kind" not in sql and (ce.TABLE_FILINGS not in sql or "x.edgar_run = '" in sql):
            return super().query(sql)
        self.sql.append(sql)
        with closing(sqlite3.connect(":memory:")) as db:
            db.row_factory = sqlite3.Row
            db.create_function("FORMAT_TIMESTAMP", 3, lambda fmt, value, zone: value)
            for table in (ce.TABLE_DAYS, ce.TABLE_FILINGS, ce.TABLE_RUNS):
                keys = [field["name"] for field in ce.SCHEMAS[table]]
                names = ", ".join('"' + key + '"' for key in keys)
                slots = ", ".join("?" for _ in keys)
                db.execute(f"CREATE TABLE `p.d.{table}` ({names})")
                db.executemany(f"INSERT INTO `p.d.{table}` VALUES ({slots})",
                               ([row.get(k) for k in keys] for row in tv.rows(self, table)))
            sql = re.sub(r"\bDATE\s+(?='[0-9]{4}-)", "", sql, flags=re.I)
            sql = re.sub(r"\bAS STRING\b", "AS TEXT", sql, flags=re.I)
            rows = [dict(row) for row in db.execute(sql)]
            for row in rows:
                for key in ("final", "closed"):
                    if row.get(key) is not None:
                        row[key] = bool(row[key])
            return rows


@pytest.mark.parametrize("case", ["failed", "deferred", "damaged-run", "orphan", "other-accession"])
def test_r5_cross_date_sighting_in_disjoint_committed_windows(monkeypatch, case):
    # Two consecutive one-day windows. The earlier index is accepted, the
    # quarter is not available yet and the target has no submission on hand.
    prior = [earlier(rv.A)] if case == "other-accession" else [earlier(TARGET)]
    if case == "deferred":
        prior.insert(0, earlier(rv.A))
    w = Archive(indexes(prior), None, {tv.ACC1: tv.submission(tv.ACC1, filed=OLD)})
    one = rv.sweep(monkeypatch, w, [EARLY], write=True, now=tv.NOW - dt.timedelta(days=1),
                   max_filings=1 if case == "deferred" else None)
    d1 = rv.day(one)
    assert d1["index_complete"] and not d1["reconciled"]
    if case != "other-accession":
        old, = [f for f in tv.rows(w, ce.TABLE_FILINGS) if f["accession"] == ACC]
        assert old["status"] == ("deferred" if case == "deferred" else "failed")
        assert old["first_seen_at"] == d1["retrieved_at"]
    if case == "damaged-run":
        tv.rows(w, ce.TABLE_RUNS)[0]["manifest_sha256"] = "0" * 64
    elif case == "orphan":
        w.loads = [(t, rows) for t, rows in w.loads if t != ce.TABLE_RUNS]

    w.full = tv.full_index([TARGET])
    w.subs[ACC] = target_body()
    two = rv.sweep(monkeypatch, w, [tv.DAY], write=True, now=tv.NOW)
    d2 = rv.day(two)
    new, = [f for f in two["rows"][ce.TABLE_FILINGS] if f["accession"] == ACC]
    assert new["status"] == "complete" and new["index_date"] == tv.DAY.isoformat()
    assert new["published_at"] == tv.DAY.isoformat() and new["publicly_available_at"] is None
    assert d1["retrieved_at"] < d2["retrieved_at"] == new["retrieved_at"]
    expected = d1 if case in ("failed", "deferred") else d2
    assert new["first_seen_at"] == expected["retrieved_at"], "lost or untrusted cross-date sighting"
