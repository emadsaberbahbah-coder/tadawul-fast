"""tests/test_selection_arms_record.py - selection_arms 1.1.0 --record, --reconcile and --rehearse, and
selection_arms_capture 1.0.0: the week's lists written before its entry open, and the reading they rest on (22 Dec 2026).

Offline, with invented names: BigQuery is a set of lists in memory. What is checked: a week is written once for each state
of the evidence, read back, and there before the open by the database's own word (R1); both orders in which the evidence
can arrive, retries, empty weeks and missed deadlines (R2); what a record binds (R3); the verdict against the paper ledger
(R4); the rehearsal (R5); the weekly reading by score v6's own reader (R6); the workflows and the pins (R7)."""
from __future__ import annotations

import datetime as dt
import hashlib
import inspect
import json
import random
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "tests"), str(ROOT / "scripts"), str(ROOT)]

import archive_symbol_deep as asd  # noqa: E402
import capture_safety as cs  # noqa: E402
import paper_recommendations as pr  # noqa: E402
import score_v6_capture as cap  # noqa: E402
import score_v6_shadow as v6  # noqa: E402
import selection_arms as x  # noqa: E402
import selection_arms_capture as sac  # noqa: E402
from test_paper_forward_130 import Store, bars  # noqa: E402
from test_score_v6_capture import Clock, FakeSource, world  # noqa: E402
from test_selection_arms import PROTO, REG, RULE, market, raw  # noqa: E402

UTC = dt.timezone.utc
F, ENTRY, OPEN = "2026-12-31", "2027-01-04", dt.datetime(2027, 1, 4, 14, 30, tzinfo=UTC)
FRIDAY, SATURDAY, SUNDAY = (dt.datetime(2027, 1, d, h, 0, tzinfo=UTC) for d, h in ((1, 5), (2, 13), (3, 6)))
V6ID, SAID = "v6-20270102T104500Z-0a1b2c3d", "sa-20270102T131700Z-0a1b2c3d"
page = lambda t, done: {"Global_Markets": {"captured_at": t, "completed_at": done, "rows": 6500, "evidence": "row"}}  # noqa: E731
PAGES = page("2027-01-03T02:21:52.547923Z", "2027-01-03T02:35:10.000000Z")
hours = lambda n: dt.timedelta(hours=n)  # noqa: E731


def text(rows):
    """As BigQuery answers: text, and None for what is missing."""
    return [{k: None if v is None else ("true" if v is True else "false" if v is False else str(v)) for k, v in r.items()} for r in rows]


class Lake:
    """BigQuery, and the paper ledger as read_weeks() hands it over."""

    def __init__(self, names):
        self.names, self.tables, self.asked, self.now, self.late, self.ended = names, {}, [], SUNDAY, None, None
        self.since = "2026-12-29T07:40:00.000000Z"
        self.week = {"captures": PAGES, "digest": "d" * 64, "flags": [], "recorded": False, "eligible": None, "status": None, "origin": "forward"}
        self.roa = {s: random.Random(s).uniform(-0.05, 0.2) for s in names}
        self.numbers = {s: "%010d" % (1000 + i) for i, s in enumerate(names)}
        # 1.2.0: what a row says of its own label (symbol -> its words; none: a row that says nothing), rows of another page,
        # and the names that the paper ledger holds as labelled when they are not the rule's
        self.said, self.more, self.labels = {}, [], None

    # a reading of the inputs, score v6's own or the weekly one
    def reading(self, capture=V6ID, finished="2027-01-02T11:20:00Z", where=x.SOURCES[0], price_date=F, manifest=None, **over):
        recs = {s: {"id": s, "close": n["current_price"], "industry": n["industry"], "sector": n["sector"], "roa": self.roa[s], "roe": None if self.roa[s] is None else self.roa[s] * 9, "revenue_ttm": 1e9,
                    "operating_margin": n["operating_margin_pct"] / 100, "book_value_ps": 5.0, "issuer_number": self.numbers[s]} for s, n in self.names.items()}
        digest = v6.records_digest([{**r, "capture_id": capture} for r in recs.values()])
        mode = over.get("mode", "dry_run")
        m = {"capture_id": capture, "mode": {"seal_result": "seal"}.get(mode, mode), "complete": True, "reason": None, "price_date": price_date,
             "started_at": "2027-01-01T04:17:00Z" if price_date == F else "2026-12-26T10:00:00Z", "finished_at": finished[:19] + "Z", "protocol": {"version": "1.0.2", "sha256": PROTO["_sha256"]},
             "counts": {"listed": 3240, "read": 3240},
             **({"scorer": {"records_digest": digest}} if where == x.SOURCES[0] else {"scorer": None, "records_digest": digest}), **(manifest or {})}
        text_ = v6.canonical(m).decode("ascii")
        row = {"capture_id": capture, "mode": "dry_run", "complete": True, "reason": None, "price_date": price_date, "finished_at": finished[:19] + "Z",
               "started_at": "2027-01-01T04:17:00Z" if price_date == F else "2026-12-26T10:00:00Z", "protocol_sha256": PROTO["_sha256"], "manifest": text_, "manifest_sha256": hashlib.sha256(text_.encode()).hexdigest(), **over}
        self.tables.setdefault(where[0], []).append(row)
        self.tables.setdefault(where[1], []).extend({"capture_id": capture, "symbol": s, "record": json.dumps(r)} for s, r in recs.items())

    def labelled(self):
        """The names that the page labels: the rule's, unless a test says which."""
        return {s for s, n in self.names.items() if x.labelled(n, RULE)} if self.labels is None else set(self.labels)

    def words(self, s, n):
        """What a row says of its own label (1.2.0): a labelled row, or one that the selection tier took out; a test's own words come first."""
        on = s in self.labelled()
        plain = {"investability_status": "INVESTABLE" if on else "WATCHLIST", "recommendation": "BUY" if on else "HOLD", "final_action": "INVEST" if on else "WATCH",
                 "block_reason": "" if on else "Selection gate: risk 41 >= 40", "warnings": "provider_single",
                 "target_price": None if n["target_upside_pct"] is None else repr(n["current_price"] * (1 + n["target_upside_pct"] / 100))}
        return {**plain, **self.said.get(s, {})}

    def read_weeks(self, io, now, first, last, returns):
        assert returns is False and first == last
        names = [(s, "Global_Markets") for s in sorted(self.labelled())]
        status = self.week["status"] or ("provisional" if now < OPEN else "final")
        return {"formations": [{"formation": first, "entry": ENTRY, "exit": "2027-02-01", "names": names, **self.week, "status": status}], "since": self.since}

    def query(self, _session, _project, _location, sql, label=None, **_kw):
        self.asked.append(sql)
        if "INFORMATION_SCHEMA.PARTITIONS" in sql:
            table, part = re.search(r"table_name = '(\w+)' AND partition_id = '(\d+)'", sql).groups()
            when = [r["_loaded"] for r in self.tables.get(table, []) if r["formation"].replace("-", "") == part]
            return [{"changed_at": max(when)}] if when else []
        if "AS names_table" in sql:
            got = []
            for part in sql.split("UNION ALL"):
                names_table = re.search(r"'(\w+)' AS names_table", part).group(1)
                attempts, day, before = re.search(r"\.(\w+)` WHERE", part).group(1), *re.search(r"DATE '([\d-]+)' AND finished_at < TIMESTAMP '([^']+)'", part).groups()
                got += [{"names_table": names_table, **r} for r in self.tables[attempts] if r["complete"] and r["mode"] in ("dry_run", "seal_result", "weekly")
                        and r["price_date"] == day and pr._ts(r["finished_at"]) < pr._ts(before)]
            got.sort(key=lambda r: (pr._ts(r["finished_at"]), r["capture_id"]))
            return text([{k: r[k] for k in ("names_table", "mode", "capture_id", "started_at", "finished_at", "protocol_sha256", "manifest_sha256", "manifest")} for r in got])
        capture = re.search(r"\.(\w+)` WHERE capture_id = '([^']+)'", sql)
        if capture:
            return text([r for r in self.tables[capture.group(1)] if r["capture_id"] == capture.group(2) and r["record"] is not None])
        week = re.search(r"SELECT \* FROM `p\.d\.(\w+)` WHERE formation = DATE '([\d-]+)'", sql)
        if week:
            return text([{k: v for k, v in r.items() if k != "_loaded"} for r in self.tables[week.group(1)] if r["formation"] == week.group(2)])
        assert "v_universe" in sql, sql[:90]
        assert all(f"CAST(v.{k} AS STRING) AS {k}" in sql for k in x.LABEL_FIELDS) and "v.target_price" in sql
        return [{**r, **self.words(r["symbol"], self.names[r["symbol"]])} for r in raw(re.search(r"DATE '([\d-]+)' AS formation", sql).group(1), self.names)] + list(self.more)

    def load(self, _session, _project, _dataset, _location, table, day, rows, _run, schema=None, disposition=None, receipt=None, **_kw):
        fields = {f["name"]: f["mode"] for f in schema}
        assert disposition == "WRITE_APPEND" and day is None and all(set(r) <= set(fields) for r in rows)
        assert all(r.get(k) is not None for r in rows for k, m in fields.items() if m == "REQUIRED")
        self.tables.setdefault(table, []).extend({**json.loads(json.dumps(r)), "_loaded": pr._iso(self.late or self.now)} for r in rows)
        if receipt is not None:
            receipt.update(job_id=f"job{len(self.tables[table])}", ended_at=pr._iso(self.ended or self.late or self.now))
        return len(rows)

    def weeks(self, table=x.TABLES[0]):
        return self.tables.get(table, [])


RUN = {"GITHUB_REPOSITORY": "owner/repository", "GITHUB_RUN_ID": "7700000001", "GITHUB_RUN_ATTEMPT": "2", "GITHUB_SHA": "c" * 40}


@pytest.fixture
def lake(monkeypatch):
    k = Lake(market(3))
    monkeypatch.setattr(cs, "query_all", k.query)
    monkeypatch.setattr(cap, "query_all", lambda *a, **kw: k.query(*a, **kw))
    monkeypatch.setattr(cs, "table_present", lambda _s, _p, _d, table: table in k.tables)
    monkeypatch.setattr(asd, "ensure_table", lambda _s, _p, _d, table, spec=None: k.tables.setdefault(table, []) and False)
    monkeypatch.setattr(asd, "load", k.load)
    monkeypatch.setattr(pr, "read_weeks", k.read_weeks)
    monkeypatch.setenv("TFB_SELECTION_ARMS", "on")
    for name, value in RUN.items():                                                          # the run that a rehearsal's pass is bound to (1.1.1)
        monkeypatch.setenv(name, value)
    assert x.ISSUERS_LEAST == 1000
    monkeypatch.setattr(x, "ISSUERS_LEAST", 50)                                              # the invented markets are small
    return k


def shelf(rehearsal=False):
    return x.Weeks(object(), "p", "d", "US", rehearsal)


def look(k, when, *later):
    """One look for a record at `when`; the clock says the later moments when it is asked again."""
    k.now, left = when, [when, *later]
    return x.record(shelf(), REG, PROTO, lambda: left.pop(0) if len(left) > 1 else left[0])


# R1
def test_r1_a_week_is_recorded_once_for_each_state_and_read_back(lake, capsys):
    lake.reading()
    assert look(lake, SUNDAY) == "recorded"
    row = lake.weeks()[0]
    assert (row["formation"], row["entry"], row["registry_sha256"], row["script_version"]) == (F, ENTRY, x.REGISTRY_SHA256, x.__version__) and row["made_at"].startswith("2027-01-03T06:00:00")
    said = capsys.readouterr().out
    assert "there by BigQuery's own word 32.5 hours before the open" in said and not re.search(r"\bK[A-Z]\d+|[0-9a-f]{64}", said)      # no symbol and no digest
    commit = lake.weeks(x.TABLES[1])[0]
    assert (commit["run"], commit["payload_sha256"], commit["job_id"], commit["ended_at"]) == (row["run"], row["payload_sha256"], "job1", "2027-01-03T06:00:00.000000Z")
    assert look(lake, SUNDAY + hours(5)).startswith("unchanged") and len(lake.weeks()) == 1
    lake.names["KB1.US"]["risk_score"] = 1.0                                                 # a later capture of the pages says something else
    lake.week["captures"] = page("2027-01-04T01:59:00.000000Z", "2027-01-04T02:10:00.000000Z")
    assert look(lake, SUNDAY + hours(22)) == "recorded" and len(lake.weeks()) == 2
    assert x.last_row(text(lake.weeks()))["payload_sha256"] == lake.weeks()[1]["payload_sha256"]
    assert look(lake, SUNDAY + hours(23)).startswith("unchanged")


def test_r1_nothing_is_written_at_or_after_the_open(lake):
    lake.reading()
    for now in (OPEN, OPEN + dt.timedelta(minutes=1)):
        assert look(lake, now) == "no week is open for a record"
    assert "the entry has opened" in look(lake, OPEN - dt.timedelta(seconds=30), OPEN) and lake.weeks() == []      # it opened while the names were read
    assert look(lake, OPEN - dt.timedelta(seconds=30), OPEN - dt.timedelta(seconds=1)) == "recorded"


@pytest.mark.parametrize("which", ["late", "ended"])
def test_r1_the_databases_own_word_decides(lake, which):
    """The partition's last change and the load job's own end: each must lie before the open."""
    lake.reading()
    setattr(lake, which, OPEN)                                                               # sent before the open, taken at it
    with pytest.raises(x.Stop, match="BigQuery does not say"):
        look(lake, OPEN - dt.timedelta(minutes=2))
    with pytest.raises(x.Stop, match="BigQuery does not say"):                               # the row is there now: it proves no more than before
        look(lake, OPEN - dt.timedelta(minutes=1))
    lake.week["recorded"] = True
    assert x.reconcile(shelf(), REG, PROTO, lambda: OPEN + hours(20)) == {F: "lost (not_before_the_open)"}


def test_r1_the_end_of_a_pages_loading_is_bound_too(lake):
    """ChatGPT on c04b76f8, P1-2: completed at 02:35, recorded at 06:00; then the page's own proof says 07:00, and the record of
    06:00 stayed, unchanged and kept."""
    lake.reading()
    assert look(lake, SUNDAY) == "recorded"
    lake.week["captures"] = page("2027-01-03T02:21:52.547923Z", "2027-01-03T07:00:00.000000Z")
    with pytest.raises(x.Stop, match="times_out_of_order"):                                  # a look before that end proves nothing
        look(lake, SUNDAY + dt.timedelta(minutes=30))
    assert look(lake, SUNDAY + hours(2)) == "recorded" and len(lake.weeks()) == 3
    fixed(lake)
    assert x.reconcile(shelf(), REG, PROTO, lambda: OPEN + hours(20)) == {F: "kept (the same)"}
    lake.week["captures"] = page("2027-01-03T02:21:52.547923Z", None)
    assert "no proof of its end yet" in look(lake, SUNDAY + hours(3))


@pytest.mark.parametrize("ended", ["2027-01-02T11:00:00", "2027-01-03T02:21:52", "2027-01-03T02:35:10", "2027-01-03T05:54:00"])
def test_r1_a_load_cannot_end_before_what_it_rests_on(lake, ended):
    """ChatGPT on 32f1360e, P1-4: before the reading of the inputs, before the pages' capture, or before the row was made."""
    lake.reading()
    lake.ended = dt.datetime.fromisoformat(ended).replace(tzinfo=UTC)
    with pytest.raises(x.Stop, match="times_out_of_order"):
        look(lake, SUNDAY)
    fixed(lake)
    assert x.reconcile(shelf(), REG, PROTO, lambda: OPEN + hours(20)) == {F: "lost (times_out_of_order)"}


def test_r1_a_row_without_its_commit_is_written_again(lake, monkeypatch):
    """The run was cut between the row and the commit row: the next look finds the same lists, unproven."""
    lake.reading()
    plain = lake.load
    monkeypatch.setattr(asd, "load", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("cut")) if a[4] == x.TABLES[1] else plain(*a, **k))
    with pytest.raises(RuntimeError):
        look(lake, SUNDAY)
    assert len(lake.weeks()) == 1 and not lake.weeks(x.TABLES[1])
    monkeypatch.setattr(asd, "load", plain)
    assert look(lake, SUNDAY + hours(1)) == "recorded" and len(lake.weeks()) == 2 and look(lake, SUNDAY + hours(2)).startswith("unchanged")
    assert x.proven(shelf(), text(lake.weeks())[1]) == SUNDAY + hours(1) and x.proven(shelf(), text(lake.weeks())[0]) is None


@pytest.mark.parametrize("what", ["other labels", "a damaged row", "two of one moment", "not read back"])
def test_r1_what_stops_a_record(lake, monkeypatch, what):
    lake.reading()
    if what == "other labels":
        plain = lake.read_weeks
        monkeypatch.setattr(pr, "read_weeks", lambda *a: (lambda b: b["formations"][0]["names"].pop() and b)(plain(*a)))
    elif what == "not read back":
        plain_load = lake.load
        monkeypatch.setattr(asd, "load", lambda *a, **k: plain_load(*a[:6], [{**r, "payload": r["payload"] + " "} for r in a[6]], *a[7:], **k))
    else:
        assert look(lake, SUNDAY) == "recorded"
        if what == "a damaged row":
            lake.weeks()[0]["payload"] = lake.weeks()[0]["payload"].replace('"pool":240', '"pool":241')
        else:
            other = lake.weeks()[0]["payload"].replace('"pool":240', '"pool":241')
            lake.weeks().append({**lake.weeks()[0], "run": "sa-x", "payload": other, "payload_sha256": hashlib.sha256(other.encode()).hexdigest()})
    with pytest.raises(x.Stop):
        look(lake, SUNDAY + hours(1))


# R2
@pytest.mark.parametrize("first", ["the inputs", "the pages"])
def test_r2_whichever_comes_last_completes_the_week(lake, first):
    """The archive's run and the reading of the inputs each start the recorder; both orders give the same record."""
    pages = dict(lake.week)
    if first == "the inputs":
        lake.week["captures"] = {}
        lake.reading()
        assert "no complete capture for this week" in look(lake, SATURDAY)
    else:
        assert "no complete reading of the quality inputs" in look(lake, SATURDAY) and not any("v_universe" in q for q in lake.asked)
        lake.reading()
    lake.week = pages
    assert look(lake, SUNDAY) == "recorded"
    assert json.loads(lake.weeks()[0]["payload"])["reading"]["capture_id"] == V6ID


def test_r2_a_reading_counts_until_half_past_seven(lake):
    lake.reading(finished="2027-01-04T12:30:00Z")                                            # 07:30 New York itself is too late
    assert "no complete reading" in look(lake, OPEN - dt.timedelta(minutes=30)) and lake.weeks() == []
    lake.tables.clear()
    lake.reading(finished="2027-01-04T12:29:59Z")
    assert look(lake, OPEN - dt.timedelta(minutes=30)) == "recorded"


@pytest.mark.parametrize("over", [{"complete": False}, {"mode": "reserved"}, {"price_date": "2026-12-30"}, {"manifest": {"reason": "limited to 60 names"}},
                                  {"manifest": {"counts": {"listed": 3240, "read": 3239}}}, {"manifest": {"counts": {"listed": 2999, "read": 2999}}},
                                  {"manifest": {"price_date": "2026-12-30"}}, {"manifest": {"complete": False}},
                                  {"manifest": {"started_at": "2026-12-31T20:59:59Z"}, "started_at": "2026-12-31T20:59:59Z"}, {"names": 49}, {"numbers": 49}, {"numbers": 49, "rest": "N/A"}, {"numbers": 49, "rest": "0000000000"}, {"numbers": 49, "rest": "12345678901"},
                                  {"protocol_sha256": "0" * 64, "manifest": {"protocol": {"version": "1.0.3", "sha256": "0" * 64}}}])
def test_r2_what_is_no_reading_of_the_week(lake, over):
    """ChatGPT's among them: a reading that began before that close and one that found next to nothing (c04b76f8), and one whose
    pairs were all there without the issuer numbers (45864c33)."""
    over = dict(over)
    few, numbered, rest = over.pop("names", 999), over.pop("numbers", 999), over.pop("rest", None)      # 49 real ones and N/A or a zero: on 1b79f062
    lake.roa = {s: v if i < few else None for i, (s, v) in enumerate(lake.roa.items())}
    lake.numbers = {s: v if i < numbered else rest for i, (s, v) in enumerate(lake.numbers.items())}
    lake.reading(**over)
    assert "no complete reading" in look(lake, SUNDAY) and lake.weeks() == []


def test_r2_a_limited_reading_gives_way_to_the_first_whole_one(lake):
    """ChatGPT on 3382bc12: score v6's collector returns complete for a dry run that was limited to some names."""
    lake.reading("v6-20270101T104500Z-0a1b2c3d", "2027-01-01T11:20:00Z", manifest={"counts": {"listed": 3240, "read": 60}, "reason": "limited to 60 names"})
    lake.reading()
    assert look(lake, SUNDAY) == "recorded" and json.loads(lake.weeks()[0]["payload"])["reading"]["capture_id"] == V6ID


@pytest.mark.parametrize("what,said", [
    ("manifest", "its own digest"), ("records", "not those of its manifest"), ("two names swapped", "another name's symbol"),
    ({"finished_at": "2027-01-04T12:31:00Z"}, "do not say the same"), ({"capture_id": SAID}, "do not say the same"), ({"mode": "weekly"}, "do not say the same"),
    ({"started_at": "2027-01-01T04:17:01Z"}, "do not say the same"), ({"protocol": {"version": "1.0.2", "sha256": "0" * 64}}, "do not say the same")])
def test_r2_a_reading_that_is_not_what_it_says_stops(lake, what, said):
    """ChatGPT on 32f1360e, P1-1: with the symbols of two records swapped the digest of the records was the same, the pool went
    from 240 to 238 and B3 got another name. P1-2: a manifest that ended at 07:31 New York passed by an earlier time in its row."""
    lake.reading(**({"manifest": what} if isinstance(what, dict) else {}))
    if isinstance(what, dict):
        pass
    elif what == "manifest":
        lake.tables["v6_capture_attempts"][0]["manifest"] += " "
    elif what == "two names swapped":
        a, b = lake.tables["v6_capture_names"][3], lake.tables["v6_capture_names"][90]
        a["symbol"], b["symbol"] = b["symbol"], a["symbol"]
    else:
        r = lake.tables["v6_capture_names"][7]
        r["record"] = r["record"].replace('"roa": ', '"roa": 1')
    with pytest.raises(x.Contradiction, match=said):
        look(lake, SUNDAY)
    assert lake.weeks() == []


def test_r2_the_first_complete_reading_of_either_source(lake):
    lake.reading(SAID, "2027-01-02T14:00:00Z", x.SOURCES[1], mode="weekly")
    lake.reading("v6-20270103T104500Z-0a1b2c3d", "2027-01-03T11:20:00Z")
    lake.reading(V6ID, "2027-01-02T11:20:00Z", mode="seal_result")
    assert look(lake, OPEN - hours(3)) == "recorded"
    kept, theirs = json.loads(lake.weeks()[0]["payload"])["reading"], lake.tables["v6_capture_attempts"][1]
    assert kept == {"table": "v6_capture_names", "capture_id": V6ID, "finished_at": "2027-01-02T11:20:00Z", "manifest_sha256": theirs["manifest_sha256"],
                    "records_sha256": json.loads(theirs["manifest"])["scorer"]["records_digest"]}
    del lake.tables[x.SOURCES[0][0]]                                                         # a week that score v6 does not read
    lake.reading("sa-20270103T131700Z-0a1b2c3d", "2027-01-03T14:00:00Z", x.SOURCES[1], mode="weekly")
    assert look(lake, OPEN - hours(2)) == "recorded"
    assert json.loads(lake.weeks()[1]["payload"])["reading"]["capture_id"] == SAID


def test_r2_a_week_without_a_buy_is_a_record_too(lake):
    for n in lake.names.values():
        n["confidence_score"] = 10.0
    lake.reading()
    assert look(lake, SUNDAY) == "recorded"
    rec = json.loads(lake.weeks()[0]["payload"])
    assert rec["pool"] == 240 and all(v == [] for kind in ("matched", "floor") for v in rec[kind].values()) and rec["reference"] == [] and rec["chosen"] == {}


def test_r2_outside_the_52_weeks_and_between_them_nothing_is_asked(lake):
    lake.reading()
    for now in (dt.datetime(2026, 12, 31, 20, 59, tzinfo=UTC), dt.datetime(2026, 12, 26, 9, tzinfo=UTC), OPEN + hours(24)):
        assert look(lake, now) == "no week is open for a record"
    assert lake.asked == [] and x.open_week(REG, dt.datetime(2026, 12, 31, 21, 0, tzinfo=UTC), False) == (F, ENTRY, OPEN)
    cal, _last, _s, exits = pr._calendar(dt.datetime(2027, 12, 1, tzinfo=UTC))
    weeks = x.scheduled(REG, exits, False)
    assert len(weeks) == 52 and weeks[0] == (F, ENTRY) and all(cal.open_at(e) > cal.close_at(f) for f, e in weeks)
    holiday = next(w for w in weeks if w[0] == "2027-01-15")
    assert holiday[1] == "2027-01-19"                                                        # Monday 18 January is a holiday: Tuesday's open


# R3
def test_r3_what_a_record_binds(lake):
    lake.reading()
    look(lake, SUNDAY)
    rec = json.loads(lake.weeks()[0]["payload"])
    assert rec["captures"] == {"Global_Markets": {"captured_at": "2027-01-03T02:21:52.547923Z", "completed_at": "2027-01-03T02:35:10.000000Z"}} and rec["labels_sha256"] == "d" * 64 and rec["eligible"] == pr.eligible_pin(list(lake.names))
    assert rec["rows_sha256"] == x.rows_digest(raw(F, lake.names))[F] and rec["registry_sha256"] == x.REGISTRY_SHA256 and rec["protocol_sha256"] == PROTO["_sha256"]
    assert rec["code"] == {n: hashlib.sha256((ROOT / "scripts" / n).read_bytes()).hexdigest() for n in x.CODE}
    names = {s: {**n, "issuer": v6.issuer_key(lake.numbers[s])} for s, n in lake.names.items()}
    inputs = {s: (lake.roa[s], lake.roa[s] * 9 if n["bank"] else n["operating_margin_pct"] / 100) for s, n in names.items()}
    want = x.formation(names, inputs, REG, PROTO, numbered_only=True)
    assert rec["matched"] == want["matched"] and rec["floor"] == want["floor"] and rec["reference"] == want["reference"]                  # v6's own inputs
    assert rec["peers_sha256"] == v6.digest(want["peers"]) and rec["issuers_sha256"] == x.issuer_map([{"symbol": s, "issuer_number": n} for s, n in lake.numbers.items()])[1]
    assert set(rec["chosen"]) == {s for kind in ("matched", "floor") for v in rec[kind].values() for s in v} | set(rec["reference"])


@pytest.mark.parametrize("none", [None, "N/A", "0000000000", "-7", "12.5"])
def test_r3_names_without_a_number_or_with_another_kind_stay_out(lake, none):
    lake.reading()
    look(lake, SUNDAY)
    first = json.loads(lake.weeks()[0]["payload"])["matched"]["B0"][0]
    bank = next(s for s in lake.names if s.startswith("KB") and s != first)
    lake.tables.pop("v6_capture_names"), lake.tables.pop("v6_capture_attempts")
    page, lake.names = lake.names, {**lake.names, bank: {**lake.names[bank], "industry": "Asset Management"}}      # a bank for the page, none for the provider: no input
    lake.numbers[first] = none                                                              # ChatGPT on 1b79f062, P1-2: what is no number is none
    lake.reading()
    lake.names = page
    look(lake, SUNDAY + hours(1))
    rec = json.loads(lake.weeks()[1]["payload"])
    assert rec["left_out"] == {"issuer_unverified": 1, "no_peer_mark": 1, "labelled_today": sum(x.labelled(lake.names[s], RULE) for s in (first, bank))}
    assert all(first not in v and bank not in v for v in rec["matched"].values()) and first in rec["reference"]      # today's label is not asked for a number
    lake.tables["v6_capture_names"].append(dict(lake.tables["v6_capture_names"][0]))
    with pytest.raises(x.Stop, match="twice"):
        look(lake, SUNDAY + hours(2))


# R4
def fixed(k):
    """The paper ledger records the week as it stood."""
    k.week.update(recorded=True, eligible={**pr.eligible_pin(list(k.names)), "run": "pr-1"})


TUESDAY = OPEN + hours(21)


def test_r4_a_week_that_comes_out_the_same_is_kept_once(lake, capsys):
    lake.reading()
    look(lake, SUNDAY)
    assert x.reconcile(shelf(), REG, PROTO, lambda: OPEN - hours(1)) == {}                    # not before its entry
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: "waiting (the paper ledger has not recorded it yet)"} and x.TABLES[2] not in lake.tables
    fixed(lake)
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: "kept (the same)"}
    row = lake.weeks(x.TABLES[2])[0]
    assert (row["verdict"], row["record_run"], row["payload_sha256"]) == ("kept", lake.weeks()[0]["run"], lake.weeks()[0]["payload_sha256"])
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY + hours(24)) == {} and len(lake.weeks(x.TABLES[2])) == 1
    assert not re.search(r"\bK[A-Z]\d+|[0-9a-f]{64}", capsys.readouterr().out)


@pytest.mark.parametrize("what,why", [
    ("the ledger took another capture", "other_captures"), ("its loading ended later", "other_captures"), ("other labels", "other_labels"), ("other names", "other_names"), ("no frozen names", "other_names"),
    ("rewritten", "capture_rewritten"), ("changed", "capture_changed"), ("proof changed", "completion_changed"), ("proof contradicted", "completion_contradicted"), ("no capture", "no_capture"), ("a restated row", "not_the_same_again:rows_sha256"),
    ("the ledger began too late", "ledger_not_prospective"), ("its first commit is gone", "ledger_not_prospective"), ("its first commit is of 21:00", "ledger_not_prospective"),
    ("no record", "no_record")])
def test_r4_a_disagreement_loses_the_week_for_good(lake, what, why):
    if what != "no record":
        lake.reading()
        look(lake, SUNDAY)
    fixed(lake)
    before = json.loads(json.dumps(lake.week))
    if what == "the ledger took another capture":
        lake.week["captures"] = page("2027-01-04T01:59:00.000000Z", "2027-01-04T02:10:00.000000Z")
    elif what == "its loading ended later":
        lake.week["captures"] = page("2027-01-03T02:21:52.547923Z", "2027-01-03T07:00:00.000000Z")
    elif what == "other labels":
        lake.week["digest"] = "e" * 64
    elif what == "other names":
        lake.week["eligible"] = {**pr.eligible_pin([*lake.names, "KX1.US"]), "run": "pr-1"}
    elif what == "no frozen names":
        lake.week["eligible"] = None
    elif what in ("rewritten", "changed"):
        lake.week["flags"] = ["capture_late", "capture_" + what]
    elif what.startswith("proof "):
        lake.week["flags"] = ["completion_" + what[6:]]
    elif what == "no capture":
        lake.week["status"] = "no_capture"
    elif what == "a restated row":
        lake.names["KB5.US"]["pb"] = 1.23                                                    # after the open, a figure that moves no label
    elif what.startswith("its first commit"):                                                # ChatGPT on 1b79f062, P1-1
        lake.since = None if what.endswith("gone") else "2026-12-31T21:00:00.000000Z"
    elif what == "the ledger began too late":
        lake.week["origin"] = "replay"                                                       # it was first recorded after this week's close
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: f"lost ({why})"}
    lake.week = before                                                                       # the disagreement goes away; the verdict does not
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY + hours(24)) == {} and [r["verdict"] for r in lake.weeks(x.TABLES[2])] == ["lost"]


@pytest.mark.parametrize("what,why", [
    ("an input", "the records of a reading are not those of its manifest"), ("the manifest", "a reading's manifest does not carry its own digest"),
    ("cut off", "a record of a reading that cannot be read"), ("null", "a record of a reading that cannot be read"), ("[]", "a record of a reading that cannot be read"),
    ("a list for a number", "the records of a reading are not those of its manifest"), ("no manifest", "a reading's manifest that cannot be read"),
    ("two symbols", "a record under another name's symbol"), ("the reading is gone", "another_reading_was_first"), ("an earlier one appears", "another_reading_was_first"),
    ("the record", "a recorded week does not carry its own digest: reconcile it"),
    ("a label", "the rule does not give the page's own labels: the live rule has changed, or a row was read wrong (labelled rows that the ledger does not hold as labelled)")])
def test_r4_evidence_that_contradicts_itself_loses_the_week_for_good(lake, what, why):
    """ChatGPT on 32f1360e, P1-3: a changed input stopped the run without a verdict, and once the first value was back the week was kept."""
    lake.reading()
    look(lake, SUNDAY)
    fixed(lake)
    before = json.loads(json.dumps(lake.tables))
    names = lake.tables["v6_capture_names"]
    if what == "an input":
        names[7]["record"] = names[7]["record"].replace('"roa": ', '"roa": 1')
    elif what == "the manifest":
        lake.tables["v6_capture_attempts"][0]["manifest"] += " "
    elif what in ("cut off", "null", "[]"):                                                  # ChatGPT on c04b76f8, P1-1
        names[7]["record"] = names[7]["record"][:-9] if what == "cut off" else what
    elif what == "a list for a number":
        names[7]["record"] = json.dumps({**json.loads(names[7]["record"]), "close": [1.0]})
    elif what == "no manifest":
        lake.tables["v6_capture_attempts"][0].update(manifest="null", manifest_sha256=hashlib.sha256(b"null").hexdigest())
    elif what == "two symbols":
        names[3]["symbol"], names[90]["symbol"] = names[90]["symbol"], names[3]["symbol"]
    elif what == "the reading is gone":
        lake.tables["v6_capture_attempts"].clear()
    elif what == "an earlier one appears":
        lake.reading(SAID, "2027-01-02T09:00:00Z", x.SOURCES[1], mode="weekly")              # P1-2: loaded after the open, ended before the other
    elif what == "the record":
        lake.weeks()[0]["payload"] = lake.weeks()[0]["payload"].replace('"pool":240', '"pool":241')
    else:
        lake.week["digest"] = "d" * 64
        page = lake.names["KB1.US"]
        lake.names["KB1.US"] = {**page, "confidence_score": 90.0, "expected_roi_3m_pct": 50.0, "target_upside_pct": 90.0, "overall_score": 99.0, "risk_score": 1.0}
        plain = {s for s, _p in lake.read_weeks(None, TUESDAY, F, F, False)["formations"][0]["names"]} - {"KB1.US"}
        lake.week["names"] = [(s, "Global_Markets") for s in sorted(plain)]
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: f"lost ({why})"}
    lake.tables = {**before, x.TABLES[2]: lake.tables[x.TABLES[2]]}
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY + hours(24)) == {} and [r["verdict"] for r in lake.weeks(x.TABLES[2])] == ["lost"]


def test_r4_a_question_that_fails_is_asked_again(lake, monkeypatch):
    lake.reading()
    look(lake, SUNDAY)
    fixed(lake)
    monkeypatch.setattr(cs, "query_all", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("HTTP 503")) if "v_universe" in a[3] else lake.query(*a, **k))
    with pytest.raises(RuntimeError, match="503"):
        x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY)
    assert x.TABLES[2] not in lake.tables
    monkeypatch.setattr(cs, "query_all", lake.query)
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: "kept (the same)"}


def test_r4_a_week_before_which_the_ledger_had_not_begun_is_said_to_be_lost(lake, capsys):
    lake.reading()
    lake.week["origin"] = "replay"
    assert look(lake, SUNDAY) == "recorded" and "the week will be lost" in capsys.readouterr().out


def test_r4_new_code_that_gives_the_same_lists_loses_nothing(lake, monkeypatch):
    lake.reading()
    look(lake, SUNDAY)
    fixed(lake)
    monkeypatch.setattr(x, "CODE", ("selection_arms.py",))
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: "kept (the same)"}


# R8: the paper ledger itself, with nothing but BigQuery stood in for (ChatGPT on 45864c33: the fixture above replaces its reader)
class Archive(Store):
    """The pages' captures with their completion rows, the paper ledger's own tables, and the tables of the arms."""

    def __init__(self, lake):
        super().__init__([], [], bars("SPY.US", lambda _i, _d: 100.0) + bars("RSP.US", lambda _i, _d: 100.0), list(lake.names), {})
        self.lake, self.done = lake, []
        lake.tables.update(self.tables)
        self.tables = lake.tables

    def page(self, captured, completed, held="true"):
        self.caps.append({"source_page": "Global_Markets", "captured_at": captured, "rows_n": "6500", "completed_at": completed})
        self.done.append({"source_page": "Global_Markets", "partition_day": captured[:10], "captured_at": captured, "completed_at": completed, "symbols_n": "6500", "replaced": "[]", "held": held})
        self.labels += [{"source_page": "Global_Markets", "captured_at": captured, "symbol": s} for s, n in self.lake.names.items() if x.labelled(n, RULE)]

    def query(self, session, project, location, sql, label=None, **kw):
        if "selection_arms" in sql or "v6_capture" in sql or "overall_penalty_factor" in sql:
            return self.lake.query(session, project, location, sql, label=label, **kw)
        if f".{pr.TABLE_COMPLETIONS}`" in sql:
            return [dict(r) for r in self.done]
        return super().query(session, project, location, sql, label=label, **kw)

    def load(self, *a, **kw):
        return self.lake.load(*a, **kw) if a[4].startswith("selection_arms") else super().load(*a, **kw)


@pytest.fixture
def archive(lake, monkeypatch, tmp_path):
    monkeypatch.undo()                                                                       # the real read_weeks() and all else
    st = Archive(lake)
    monkeypatch.setattr(cs, "query_all", st.query)
    monkeypatch.setattr(cs, "table_present", lambda _s, _p, _d, t: t == pr.TABLE_COMPLETIONS or bool(st.tables.get(t)))
    monkeypatch.setattr(asd, "ensure_table", lambda *a, **k: None)
    monkeypatch.setattr(asd, "load", st.load)
    monkeypatch.setattr(x, "ISSUERS_LEAST", 50)
    monkeypatch.setenv("TFB_PAPER_RECS", "on")
    st.ledger = lambda when, *how: pr.main([*(how or ["--write"]), "--universe", "--out", str(tmp_path / "p.json")], session=object(), now_fn=lambda: when)
    return st


def the_year_turns(a, ledger_first=dt.datetime(2026, 12, 29, 7, 37, tzinfo=UTC)):
    """The ledger begins on 29 December; the week of the 31st has one capture on Sunday and its reading on Saturday."""
    a.page("2026-12-27T02:21:52.547923Z", "2026-12-27T02:35:10.000000Z")
    assert a.ledger(ledger_first) == 0
    a.page("2027-01-03T02:21:52.547923Z", "2027-01-03T02:35:10.000000Z")
    a.lake.reading()


def test_r8_a_forward_week_from_the_first_row_to_its_verdict(archive):
    the_year_turns(archive)
    lake = archive.lake
    assert look(lake, SUNDAY) == "recorded" and look(lake, SUNDAY + hours(1)).startswith("unchanged")
    rec = json.loads(lake.weeks()[0]["payload"])
    assert rec["captures"] == {"Global_Markets": {"captured_at": "2027-01-03T02:21:52.547923Z", "completed_at": "2027-01-03T02:35:10.000000Z"}}
    archive.page("2027-01-04T01:58:06.312789Z", "2027-01-04T02:10:00.000000Z")               # Monday's capture before the open: the ledger will take it
    assert look(lake, OPEN - hours(12)) == "recorded" and json.loads(lake.weeks()[1]["payload"])["captures"]["Global_Markets"]["captured_at"][:10] == "2027-01-04"
    assert x.reconcile(shelf(), REG, PROTO, lambda: OPEN + hours(1)) == {F: "waiting (the paper ledger has not recorded it yet)"}
    assert archive.ledger(OPEN + hours(3)) == 0
    week = pr.read_weeks(shelf(), TUESDAY, F, F, False)["formations"][0]
    assert (week["recorded"], week["origin"], week["status"], week["flags"]) == (True, "forward", "final", [])
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: "kept (the same)"}


def test_r8_a_record_on_an_earlier_capture_than_the_ledgers_is_lost(archive):
    the_year_turns(archive)
    assert look(archive.lake, SUNDAY) == "recorded"
    archive.page("2027-01-04T01:58:06.312789Z", "2027-01-04T02:10:00.000000Z")               # and no look after it
    assert archive.ledger(OPEN + hours(3)) == 0
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: "lost (other_captures)"}


def test_r8_a_ledger_that_began_after_the_close_loses_its_first_week(archive):
    the_year_turns(archive, dt.datetime(2027, 1, 2, 7, 37, tzinfo=UTC))
    assert look(archive.lake, SUNDAY) == "recorded" and archive.ledger(OPEN + hours(3)) == 0
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: "lost (ledger_not_prospective)"}


@pytest.mark.parametrize("frozen", [True, False])
@pytest.mark.parametrize("what,why", [("another end", "completion_changed"), ("two rows", "completion_contradicted"), ("before its capture", "completion_contradicted"),
                                      ("cut off", "completion_contradicted"), ("no list", "completion_contradicted"), ("no moments", "completion_contradicted"),
                                      ("a number too large", "completion_contradicted"), ("not held", "capture_changed"), ("no row", "capture_changed")])
def test_r8_a_proof_of_loading_that_changes_loses_the_week_for_good(archive, what, why, frozen):
    """ChatGPT on 45864c33, P1-1 and P1-2: the ledger had frozen the week, and the row that proves its capture's end changed from
    02:35 to 07:00: kept. And two rows, an end before the capture, or a list cut off stopped the run, and the week was kept later."""
    the_year_turns(archive)
    assert look(archive.lake, SUNDAY) == "recorded"
    if frozen:
        assert archive.ledger(OPEN + hours(3)) == 0
    row, before = archive.done[-1], [dict(r) for r in archive.done]
    if what == "two rows":
        archive.done.append(dict(row, completed_at="2027-01-03T07:00:00.000000Z"))
    elif what == "no row":
        archive.done.pop()
    else:
        row.update({"another end": {"completed_at": "2027-01-03T07:00:00.000000Z"}, "before its capture": {"completed_at": "2027-01-03T02:00:00.000000Z"},
                    "cut off": {"replaced": '["2027-01-0'}, "no list": {"replaced": "{}"}, "no moments": {"replaced": '["yesterday"]'},
                    "a number too large": {"replaced": "[1e99]"}, "not held": {"held": "false"}}[what])
    if not frozen and why != "completion_contradicted":                                      # the ledger judges it when it records the week
        assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: "waiting (the paper ledger has not recorded it yet)"}
        return
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: f"lost ({why})"}
    archive.done[:] = before
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY + hours(24)) == {}


@pytest.mark.parametrize("what,why", [("gone", "ledger_not_prospective"), ("later", "ledger_not_prospective"),
                                      ("of another text", "the paper ledger: a commit row does not match its run: reconcile it; nothing is measured")])
def test_r8_the_commit_that_proves_the_ledgers_beginning_must_still_be_there(archive, what, why):
    """ChatGPT on 1b79f062, P1-1: without the one commit row of before the close, or with it moved to 22:00 UTC, the week was kept."""
    the_year_turns(archive)
    assert look(archive.lake, SUNDAY) == "recorded" and archive.ledger(OPEN + hours(3)) == 0
    commits = archive.tables[pr.TABLE_COMMITS]
    assert len(commits) == 2 and commits[0]["committed_at"] < "2026-12-31T21:00"
    before = [dict(c) for c in commits]
    if what == "gone":
        del commits[0]
    else:
        commits[0].update({"committed_at": "2026-12-31T22:00:00.000000Z"} if what == "later" else {"content_sha256": "0" * 64})
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: f"lost ({why})"}
    commits[:] = before
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY + hours(24)) == {}


@pytest.mark.parametrize("asked", [pr.TABLE_COMMITS, pr.TABLE_RUNS])
@pytest.mark.parametrize("when", ["before", "after"])
def test_r8_a_ledger_that_publishes_while_it_is_read_loses_no_week(archive, monkeypatch, asked, when):
    """ChatGPT on 641bbfd5: a run published between the two questions gave a commit row without its run, and the week was lost for good."""
    the_year_turns(archive)
    assert look(archive.lake, SUNDAY) == "recorded"
    begun, published = [], []

    def query(session, project, location, sql, label=None, **kw):
        ask = lambda: archive.query(session, project, location, sql, label=label, **kw)
        if f".{asked}`" not in sql or begun:                                                 # the ledger's own questions too
            return ask()
        begun.append(True)
        rows = [dict(r) for r in ask()] if when == "after" else None
        published.append(archive.ledger(OPEN + hours(3)))
        return ask() if rows is None else rows

    monkeypatch.setattr(cs, "query_all", query)
    first = x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY)
    assert published == [0] and first in ({F: "kept (the same)"}, {F: "waiting (the paper ledger has not recorded it yet)"})
    assert first == {F: "kept (the same)"} or x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY + hours(1)) == {F: "kept (the same)"}


MONDAY_PM = ("2027-01-04T18:05:00.000000Z", "2027-01-04T18:12:00.000000Z")                    # a first load of the entry's own day, after its open


def test_r8_a_page_that_waits_for_its_completion_row_loses_no_week(archive, capsys):
    """ChatGPT on 8db8c074: between a page's load and its completion row, a frozen week was lost for good."""
    the_year_turns(archive)
    assert look(archive.lake, SUNDAY) == "recorded" and archive.ledger(OPEN + hours(3)) == 0
    archive.page(*MONDAY_PM)
    row = archive.done.pop()
    loaded = pr._ts(MONDAY_PM[1])
    judge = lambda minutes: x.reconcile(shelf(), REG, PROTO, lambda: loaded + dt.timedelta(minutes=minutes))
    for minutes in (-40, -2, 0, 14):                                                         # loaded after the look began, just now, a while ago
        assert judge(minutes)[F].startswith("waiting (a page was loaded minutes ago")
    assert not archive.lake.tables.get(x.TABLES[2])
    archive.done.append(row)
    assert judge(14) == {F: "kept (the same)"}


def test_r8_a_page_whose_last_write_is_not_known_waits_by_its_own_stamp(archive):
    the_year_turns(archive)
    assert look(archive.lake, SUNDAY) == "recorded" and archive.ledger(OPEN + hours(3)) == 0
    archive.page(*MONDAY_PM)
    archive.done.pop()
    archive.caps[-1]["completed_at"] = None
    judge = lambda minutes: x.reconcile(shelf(), REG, PROTO, lambda: pr._ts(MONDAY_PM[0]) + dt.timedelta(minutes=minutes))[F]
    assert judge(89).startswith("waiting (a page was loaded minutes ago") and judge(90) == "lost (capture_changed)"


@pytest.mark.parametrize("what,why", [("two rows of an earlier page", "completion_contradicted"), ("an earlier row that says nothing", "completion_contradicted"),
                                      ("the new page's own row says nothing", "capture_changed"), ("two rows of the new page", "capture_changed")])
def test_r8_nothing_waits_for_a_row_that_contradicts_itself(archive, what, why):
    """ChatGPT on f616f03e: such a row, or another page that waited, hid the contradiction, and the week was kept once it was put right."""
    the_year_turns(archive)
    assert look(archive.lake, SUNDAY) == "recorded" and archive.ledger(OPEN + hours(3)) == 0
    archive.page(*MONDAY_PM)
    before = [dict(r) for r in archive.done]
    if "earlier" in what:
        archive.done.pop()                                                                   # the new page waits meanwhile
    rows = archive.done
    if what.startswith("two"):
        rows.append(dict(rows[-1]))
    else:
        rows[-1] = dict(rows[-1], replaced="{}")
    assert x.reconcile(shelf(), REG, PROTO, lambda: pr._ts(MONDAY_PM[1]) + dt.timedelta(minutes=1)) == {F: f"lost ({why})"}
    archive.done[:] = before
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {}


@pytest.mark.parametrize("what,why", [("another end", "completion_changed"), ("not held", "capture_changed"), ("the first commit is gone", "ledger_not_prospective"),
                                      ("two rows after the open", "capture_changed"), ("other labels", "membership_changed"), ("a value of a page", "not_the_same_again:rows_sha256"),
                                      ("an earlier reading", "another_reading_was_first")])
def test_r8_a_page_that_waits_hides_no_other_loss(archive, what, why):
    """ChatGPT on 3c677e3a: a week that was lost by itself was only waiting, and then kept once that was put right."""
    the_year_turns(archive)
    lake = archive.lake
    assert look(lake, SUNDAY) == "recorded" and archive.ledger(OPEN + hours(3)) == 0
    archive.page(*MONDAY_PM)
    if what == "two rows after the open":
        archive.done.append(dict(archive.done[-1]))
        archive.caps.append(dict(archive.caps[-1], source_page="Market_Leaders"))                # and the other page waits
    else:
        archive.done.pop()
    if what == "another end":
        archive.done[-1]["completed_at"] = "2027-01-03T02:36:00.000000Z"
    elif what == "not held":
        archive.done[-1]["held"] = "false"
    elif what == "the first commit is gone":
        del archive.tables[pr.TABLE_COMMITS][0]
    elif what == "other labels":
        archive.labels[:] = [r for r in archive.labels if r["symbol"] != archive.labels[-1]["symbol"]]
    elif what == "a value of a page":
        lake.names = {s: dict(n, sector="Another") if i == 5 else n for i, (s, n) in enumerate(lake.names.items())}
    elif what == "an earlier reading":
        lake.reading(capture=V6ID[:-1] + "0", finished="2027-01-02T03:00:00Z")
    assert x.reconcile(shelf(), REG, PROTO, lambda: pr._ts(MONDAY_PM[1]) + dt.timedelta(minutes=1)) == {F: f"lost ({why})"}


def test_r8_after_a_quarter_of_an_hour_a_missing_completion_row_counts(archive):
    the_year_turns(archive)
    assert look(archive.lake, SUNDAY) == "recorded" and archive.ledger(OPEN + hours(3)) == 0
    archive.page(*MONDAY_PM)
    archive.done.pop()
    assert x.reconcile(shelf(), REG, PROTO, lambda: pr._ts(MONDAY_PM[1]) + dt.timedelta(minutes=15)) == {F: "lost (capture_changed)"}


def test_r8_the_ledger_and_a_look_wait_for_the_row_too(archive, capsys):
    """The ledger froze the week as unverified for good; now that run records nothing and the next one takes the week."""
    the_year_turns(archive)
    assert look(archive.lake, SUNDAY) == "recorded"
    archive.page("2027-01-04T01:58:06.312789Z", "2027-01-04T02:10:00.000000Z")
    row = archive.done.pop()
    assert look(archive.lake, pr._ts("2027-01-04T02:11:00Z")).startswith(F + ": a page was loaded minutes ago")
    archive.done.append(row)
    assert look(archive.lake, pr._ts("2027-01-04T02:12:00Z")) == "recorded"
    archive.page(*MONDAY_PM)
    row, runs = archive.done.pop(), len(archive.tables[pr.TABLE_RUNS])
    capsys.readouterr()
    assert archive.ledger(pr._ts(MONDAY_PM[1]) + dt.timedelta(minutes=1)) == 1 and len(archive.tables[pr.TABLE_RUNS]) == runs
    assert "Pending: a page was loaded minutes ago" in "".join(capsys.readouterr())
    archive.done.append(row)
    assert archive.ledger(pr._ts(MONDAY_PM[1]) + dt.timedelta(minutes=2)) == 0
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: "kept (the same)"}


def test_r8_a_look_stops_on_a_contradicted_proof_and_the_other_weeks_go_on(archive):
    the_year_turns(archive)
    archive.done.append(dict(archive.done[0]))                                               # two rows for the capture of the week before
    weeks = pr.read_weeks(shelf(), SUNDAY, "2026-12-24", F, False)["formations"]
    assert ["completion_contradicted" in w["flags"] for w in weeks] == [True, False]
    archive.done[:] = archive.done[:2]
    archive.done.append(dict(archive.done[1]))
    with pytest.raises(x.Contradiction, match="contradicts itself"):
        look(archive.lake, SUNDAY)
    with pytest.raises(pr.Stop, match="two completion rows"):                                # the ledger's own run stops as before
        pr._evidence(lambda q: archive.query(None, None, None, q), shelf(), SUNDAY)


# R5
CHRISTMAS = dt.datetime(2026, 12, 27, 14, tzinfo=UTC)                                       # the week of 24 December is open


def test_r5_the_rehearsal_has_its_own_tables_and_each_pass_its_own_proof(lake, capsys):
    lake.now = CHRISTMAS
    lake.week.update(status="provisional", origin="replay")
    assert x.record(shelf(), REG, PROTO, lambda: CHRISTMAS) == "no week is open for a record"       # before the confirmation only a rehearsal records
    x.rehearse(shelf(True), REG, PROTO, lambda: CHRISTMAS)
    assert "nothing could be rehearsed now" in capsys.readouterr().out
    lake.week["captures"] = page("2026-12-27T02:21:52.547923Z", "2026-12-27T02:35:10.000000Z")
    lake.reading(price_date="2026-12-24", finished="2026-12-26T11:00:00Z")
    for n in (1, 2):
        lake.now = CHRISTMAS + hours(n)
        x.rehearse(shelf(True), REG, PROTO, lambda: CHRISTMAS + hours(n))
        assert len(lake.weeks(x.REHEARSAL[0])) == len(lake.weeks(x.REHEARSAL[1])) == n        # each rehearsal writes and proves a row of its own
        said = capsys.readouterr().out
        assert "rehearsed in part, with score v6's reading alone: the other one is still to come" in said and "PASSED" not in said and "rehearsal, the weekly reading: 2026-12-24: no complete reading" in said
    # the weekly reading's few names go the same way, first; the last row is then score v6's
    lake.reading("sa-20261226T131700Z-0a1b2c3d", "2026-12-26T13:20:00Z", x.LIMITED, "2026-12-24", {"counts": {"listed": 3240, "read": 60}, "reason": "limited to 60 names"}, mode="weekly")
    lake.now = CHRISTMAS + hours(3)
    x.rehearse(shelf(True), REG, PROTO, lambda: CHRISTMAS + hours(3))
    assert "REHEARSAL PASSED with both readings" in capsys.readouterr().out
    tables = [json.loads(r["payload"])["reading"]["table"] for r in lake.weeks(x.REHEARSAL[0])]
    assert tables == ["v6_capture_names", "v6_capture_names", x.LIMITED[1], "v6_capture_names"] and not {*x.TABLES, *x.SOURCES[1]} & set(lake.tables)
    fixed(lake)
    lake.week.update(status="final")
    assert x.reconcile(shelf(True), REG, PROTO, lambda: dt.datetime(2026, 12, 29, 9, tzinfo=UTC)) == {"2026-12-24": "kept (the same)"}
    assert len(lake.weeks(x.REHEARSAL[2])) == 1 and not {*x.TABLES, *x.SOURCES[1]} & set(lake.tables)


def test_r5_a_verdict_asks_a_rehearsals_own_source_again(lake):
    """ChatGPT's P2-1 on c04b76f8: with the weekly reading alone the rehearsal passed, and its week was then lost."""
    lake.now = CHRISTMAS
    lake.week.update(status="provisional", origin="replay", captures=page("2026-12-27T02:21:52.547923Z", "2026-12-27T02:35:10.000000Z"))
    lake.reading("sa-20261226T131700Z-0a1b2c3d", "2026-12-26T13:20:00Z", x.LIMITED, "2026-12-24", {"counts": {"listed": 3240, "read": 60}, "reason": "limited to 60 names"}, mode="weekly")
    x.rehearse(shelf(True), REG, PROTO, lambda: CHRISTMAS)
    fixed(lake)
    lake.week.update(status="final")
    assert x.reconcile(shelf(True), REG, PROTO, lambda: dt.datetime(2026, 12, 29, 9, tzinfo=UTC)) == {"2026-12-24": "kept (the same)"}


def test_r5_an_empty_weekly_reading_gives_way_to_a_later_one(lake, capsys):
    """ChatGPT's P2-1 on 45864c33: sixty answers without data passed the rehearsal, and the good reading after them was not looked at."""
    lake.now = CHRISTMAS
    lake.week.update(status="provisional", origin="replay", captures=page("2026-12-27T02:21:52.547923Z", "2026-12-27T02:35:10.000000Z"))
    limited = {"counts": {"listed": 3240, "read": 60}, "reason": "limited to 60 names"}
    lake.reading(price_date="2026-12-24", finished="2026-12-26T11:00:00Z")
    roa, lake.roa = lake.roa, dict.fromkeys(lake.roa)
    lake.reading("sa-20261226T131700Z-0a1b2c3d", "2026-12-26T13:20:00Z", x.LIMITED, "2026-12-24", limited, mode="weekly")
    x.rehearse(shelf(True), REG, PROTO, lambda: CHRISTMAS)
    assert "the weekly reading: 2026-12-24: no complete reading" in capsys.readouterr().out
    lake.roa = roa
    lake.reading("sa-20261226T191700Z-0a1b2c3d", "2026-12-26T19:20:00Z", x.LIMITED, "2026-12-24", limited, mode="weekly")
    lake.now = CHRISTMAS + hours(1)
    x.rehearse(shelf(True), REG, PROTO, lambda: CHRISTMAS + hours(1))
    assert "REHEARSAL PASSED with both readings" in capsys.readouterr().out


def test_r5_a_rehearsal_never_passes_on_an_old_row(lake, capsys):
    """ChatGPT on 32f1360e, P1-4: a load that ended at the open failed, and the same rehearsal again said that it had passed."""
    monday = dt.datetime(2026, 12, 28, 14, 29, tzinfo=UTC)
    lake.now, lake.late = monday, dt.datetime(2026, 12, 28, 14, 30, tzinfo=UTC)
    lake.week.update(status="provisional", origin="replay", captures=page("2026-12-27T02:21:52.547923Z", "2026-12-27T02:35:10.000000Z"))
    lake.reading(price_date="2026-12-24", finished="2026-12-26T11:00:00Z")
    for _n in range(2):
        with pytest.raises(x.Stop, match="not_before_the_open"):
            x.rehearse(shelf(True), REG, PROTO, lambda: monday)
    assert "PASSED" not in capsys.readouterr().out and len(lake.weeks(x.REHEARSAL[0])) == 2


def test_r5_a_rehearsal_that_names_a_real_table_stops(lake, monkeypatch):
    io = shelf(True)
    assert io.names == pr.REHEARSAL and shelf().names == pr.LIVE
    for t in (*x.TABLES, *x.SOURCES[1], *pr.LIVE):
        with pytest.raises(x.Stop, match="real table"):
            io.query(f"SELECT 1 FROM `p.d.{t}`")
    lake.reading(where=x.SOURCES[1])
    assert io.sources() == [] and shelf().sources() == [x.SOURCES[1]]
    monkeypatch.setattr(x, "record", lambda *a, **k: "recorded")
    with pytest.raises(x.Stop, match="second pass"):
        x.rehearse(io, REG, PROTO, lambda: SUNDAY)


def test_r5_the_questions_take_plain_words_only():
    for bad in ((x.SOURCES, "2026-12-31' --", "2027-01-04T12:30:00Z"), (x.SOURCES, F, "now"), ((), F, "2027-01-04T12:30:00Z"), ((("a", "b"),), F, "2027-01-04T12:30:00Z")):
        with pytest.raises(x.Stop):
            x.sql_readings("p", "d", *bad)
    for bad in (("v6_capture_names", "v6-1' --"), ("paper_rec_runs", V6ID)):
        with pytest.raises(x.Stop):
            x.sql_records("p", "d", *bad)


# R6
@pytest.fixture
def provider(lake):
    listed, bars, funds = world()
    lake.listed = listed
    plain = lake.query

    def query(session, project, location, sql, **kw):
        if cap.UNIVERSE_TABLE in sql:
            return [{"symbol": n["symbol"], "snap_at": "2027-01-02 03:12:56.044+00", "row_json": n["row_json"]} for n in listed]
        return plain(session, project, location, sql, **kw)
    lake.query = query
    lake.calls = []

    def go(when, rehearsal=False, clock=None, budget=(True, "fine"), fake=None, limit=0):
        def source(_settings):
            lake.calls.append(when)
            return fake or FakeSource(bars, funds)
        return sac.run(shelf(rehearsal), source, REG, PROTO, clock or Clock(when), budget if callable(budget) else lambda *_a: budget, limit, sleep=lambda _s: None)
    lake.go, lake.funds, lake.bars = go, funds, bars
    return lake


def the_patch(monkeypatch, lake):
    monkeypatch.setattr(cs, "query_all", lake.query)


def test_r6_a_complete_reading_is_stored_once_by_v6s_own_reader(provider, monkeypatch, capsys):
    the_patch(monkeypatch, provider)
    assert provider.go(SATURDAY) == 0
    row = provider.tables[sac.TABLES[0]][0]
    assert row["complete"] is True and row["price_date"] == F and row["mode"] == "weekly" and row["candidates"] == 60 and re.fullmatch(r"sa-\d{8}T\d{6}Z-[0-9a-f]{8}", row["capture_id"])
    assert (row["scored"], row["eligible"], row["sealed"], row["qualified"]) == (None, None, False, False)      # nothing is scored outside v6's protocol
    names = provider.tables[sac.TABLES[1]]
    assert len(names) == 3000 and sum(n["record"] is not None for n in names) == 60 and all(n["score"] is None and n["detail"] is None for n in names)
    direct = cap.capture(FakeSource(provider.bars, provider.funds), [dict(n) for n in provider.listed], proto=PROTO, mode="dry_run", window=None, snapshot_at="2027-01-02 03:12:56.044+00",
                         now_fn=Clock(SATURDAY), sleep=lambda _s: None)
    assert sorted(n["record"] for n in names if n["record"]) == sorted(cap.name_row(n, direct, "c", F)["record"] for n in direct["listed"] if n.get("record"))
    assert not {t for t in provider.tables if t.startswith("v6_")} and "ZV" not in capsys.readouterr().out
    assert provider.go(SATURDAY + hours(6)) == 0 and len(provider.calls) == 1                 # it is there: the provider is not asked again
    found = shelf().reading(F, dt.datetime(2027, 1, 4, 12, 30, tzinfo=UTC), PROTO)
    assert found["table"] == sac.TABLES[1] and found["capture_id"] == row["capture_id"]
    stored = shelf().query(x.sql_records("p", "d", found["table"], found["capture_id"]))
    assert len(stored) == 60 and x.forward_inputs(stored, PROTO, F, found["capture_id"])[3] == found["records_sha256"]


def test_r6_when_nothing_is_read(provider, monkeypatch, capsys):
    the_patch(monkeypatch, provider)
    for when, said in ((OPEN + hours(3), "no week is open"), (dt.datetime(2026, 12, 27, 13, tzinfo=UTC), "no week is open"), (OPEN - hours(3), "too late to begin")):
        assert provider.go(when) == 0 and said in capsys.readouterr().out
    assert provider.go(SATURDAY, budget=(False, "used up")) == 1 and "cannot carry a reading" in capsys.readouterr().out
    provider.reading()                                                                       # score v6 has read this close
    assert provider.go(SATURDAY) == 0 and "is there already" in capsys.readouterr().out and provider.calls == []


@pytest.mark.parametrize("what", ["failed names", "another close", "after half past seven"])
def test_r6_an_incomplete_reading_leaves_its_reason_and_the_next_one_tries_again(provider, monkeypatch, capsys, what):
    the_patch(monkeypatch, provider)
    if what == "failed names":
        funds = {s: "failed" for s in provider.funds}
        fake, kw = FakeSource(provider.bars, funds), {}
    elif what == "another close":
        monkeypatch.setattr(cap, "last_completed_session", lambda _t: "2026-12-30")
        early = cap.nyse_sessions("2026-12-30", 300)
        fake, kw = FakeSource(provider.bars, provider.funds, cal=[{"date": d, "open": 1.0, "close": 1.0, "adj_close": 1.0, "volume": 1.0} for d in early]), {}
    else:
        moments = [OPEN - hours(3.01), OPEN - hours(3.01), OPEN - hours(2)]                  # asked, begun, and ended at 07:30 New York itself
        fake, kw = None, {"clock": lambda: moments.pop(0)}
    when = OPEN - hours(3.01) if what == "after half past seven" else SATURDAY
    assert provider.go(when, fake=fake, **kw) == 1
    row = provider.tables[sac.TABLES[0]][0]
    want = {"failed names": "names failed", "another close": "not the week's close", "after half past seven": "after 07:30 New York"}[what]
    assert row["complete"] is False and want in row["reason"] and provider.tables[sac.TABLES[1]] == [] == provider.tables[sac.TABLES[2]]
    assert shelf().reading(F, dt.datetime(2027, 1, 4, 12, 30, tzinfo=UTC), PROTO) is None
    if what == "failed names":
        assert provider.go(SATURDAY + hours(6)) == 0 and len(provider.tables[sac.TABLES[0]]) == 2


@pytest.mark.parametrize("what", ["one lost", "two under each other's symbol"])
def test_r6_records_that_do_not_read_back_are_no_reading(provider, monkeypatch, what):
    the_patch(monkeypatch, provider)
    plain = provider.load
    provider.listed.sort(key=lambda n: n["symbol"], reverse=True)                             # the last rows carry records
    if what == "one lost":
        monkeypatch.setattr(asd, "load", lambda *a, **k: plain(*a[:6], a[6][:-1] if a[4] == sac.TABLES[1] else a[6], *a[7:], **k))
    else:
        swap = lambda rows: [*rows[:-2], {**rows[-1], "symbol": rows[-2]["symbol"]}, {**rows[-2], "symbol": rows[-1]["symbol"]}]  # noqa: E731
        monkeypatch.setattr(asd, "load", lambda *a, **k: plain(*a[:6], swap(a[6]) if a[4] == sac.TABLES[1] else a[6], *a[7:], **k))
    with pytest.raises(x.Stop, match="read back whole"):
        provider.go(SATURDAY)
    assert provider.tables[sac.TABLES[0]] == []


def test_r6_every_attempt_is_paid_from_a_reservation_for_every_listed_name(provider, monkeypatch, capsys):
    """ChatGPT on 32f1360e, P1-5: with stale listed prices under 5 USD nothing was reserved, and 60 fundamentals were asked."""
    the_patch(monkeypatch, provider)
    for n in provider.listed:
        n["row"]["current_price"] = 1.0
    asked = []
    plain = provider.go
    assert plain(SATURDAY, budget=lambda units, share, day: asked.append((units, day)) or (False, "too much")) == 1 and provider.calls == []
    assert asked == [((3000 + 2) * 10, "2027-01-02")]                                        # every listed name, and the last one's two retries

    class Tired(FakeSource):
        def fundamentals(self, symbol):
            return {**super().fundamentals(symbol), "tries": 3}
    source = sac.Metered(Tired(provider.bars, provider.funds), 100)
    got = [source.fundamentals(s)["status"] for s in list(provider.funds)[:6]]
    assert got == ["ok", "ok", "ok", "failed", "failed", "failed"] and (source.left, source.refused, len(source.calls)) == (10, 3, 3) and source.bars("SPY")["status"] == "ok"
    assert plain(SATURDAY, limit=0, fake=Tired(provider.bars, provider.funds)) == 0 and "1800 of the 30020 units reserved were used" in capsys.readouterr().out


def test_r6_answers_without_anything_in_them_are_no_reading(provider, monkeypatch, capsys):
    """ChatGPT on c04b76f8, P1-3: both calendars answered and every name had no data: complete, never tried again, and kept."""
    the_patch(monkeypatch, provider)
    assert provider.go(SATURDAY, fake=FakeSource({}, {})) == 1 and "fewer than 50 different issuers have both quality inputs" in capsys.readouterr().out
    funds = json.loads(json.dumps(provider.funds))
    for f in funds.values():                                                                 # on 45864c33, P1-3: every pair is there, no issuer number is
        f["General"]["CIK"] = None
    assert provider.go(SATURDAY + hours(1), fake=FakeSource(provider.bars, funds)) == 1 and "different issuers" in capsys.readouterr().out
    for f in funds.values():                                                                 # and one issuer sixty times is one
        f["General"]["CIK"] = "0000000123"
    assert provider.go(SATURDAY + hours(2), fake=FakeSource(provider.bars, funds)) == 1
    assert provider.go(SATURDAY + hours(6)) == 0 and [r["complete"] for r in provider.tables[sac.TABLES[0]]] == [False] * 3 + [True]
    for f in funds.values():
        f["General"]["CIK"] = "N/A"
    assert provider.go(SATURDAY, rehearsal=True, limit=20, fake=FakeSource(provider.bars, funds)) == 1 and "fewer than 1 different" in capsys.readouterr().out
    # a rehearsal too must have found something: ChatGPT's P2-1 on 45864c33
    assert provider.go(SATURDAY, rehearsal=True, limit=20, fake=FakeSource({}, {})) == 1 and "fewer than 1 different issuers" in capsys.readouterr().out


def test_r6_a_rehearsal_that_could_not_read_does_not_pass(provider, monkeypatch):
    """ChatGPT's P2 on 32f1360e: the calendar did not answer, nothing was read, and the limited rehearsal returned success."""
    the_patch(monkeypatch, provider)

    class Down(FakeSource):
        def bars(self, symbol):
            return self._ans("failed", None)
    assert provider.go(SATURDAY, rehearsal=True, limit=20, fake=Down({}, {})) == 1
    row = provider.tables[sac.REHEARSAL[0]][0]
    assert row["complete"] is False and row["reason"] == "the calendar did not answer" and provider.tables[sac.REHEARSAL[1]] == []


def test_r6_the_rehearsal_reads_few_names_into_tables_of_its_own(provider, monkeypatch):
    the_patch(monkeypatch, provider)
    assert provider.go(dt.datetime(2027, 1, 2, 13, tzinfo=UTC), rehearsal=True, limit=20) == 0
    row = provider.tables[sac.REHEARSAL[0]][0]
    assert row["complete"] is True and row["reason"] == "limited to 20 names" and row["candidates"] == 20 and not set(sac.TABLES) & set(provider.tables)


def test_r6_the_run_hides_addresses_keys_and_symbols(monkeypatch, capsys):
    monkeypatch.setenv("EODHD_API_KEY", "s3cr3tkey")
    monkeypatch.setattr(sac, "run", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("https://eodhd.com/api/x?api_token=s3cr3tkey for ZV0001.US")))
    assert sac.main(["--record"], session=object()) == 1
    said = capsys.readouterr().out
    assert "s3cr3tkey" not in said and "ZV0001" not in said and "stopped" in said
    monkeypatch.setenv("TFB_SELECTION_ARMS", "off")
    assert sac.main(["--record"], session=object()) == 0 and "nothing was read" in capsys.readouterr().out
    monkeypatch.setenv("TFB_SELECTION_ARMS", "on")
    monkeypatch.delenv("EODHD_API_KEY")
    assert sac.main(["--record"], session=object()) == 2


# R7
def test_r7_the_workflows_are_off_until_the_owner_says_so():
    flows = {n: (ROOT / ".github" / "workflows" / n).read_text(encoding="utf-8") for n in ("selection_arms_record.yml", "selection_arms_capture.yml", "selection_arms.yml")}
    gate = "vars.TFB_SELECTION_ARMS_WRITE == 'on' || vars.TFB_SELECTION_ARMS_WRITE == 'rehearse'"
    for n in ("selection_arms_record.yml", "selection_arms_capture.yml"):
        assert gate in flows[n] and "contents: read" in flows[n] and "WRITE_MODE: ${{ vars.TFB_SELECTION_ARMS_WRITE }}" in flows[n] and "*) echo" in flows[n]
        assert "cancel-in-progress: false" in flows[n]
    assert "github.event.workflow_run.conclusion != 'skipped'" in flows["selection_arms_record.yml"]
    assert "_WRITE" not in flows["selection_arms.yml"] and "EODHD" not in flows["selection_arms_record.yml"]
    assert 'workflows: ["🗄️ BigQuery Archive", "🧪 Score v6 Capture", "🎯 Selection Arms Reading"]' in flows["selection_arms_record.yml"]
    for n, title in (("bq_archive.yml", "🗄️ BigQuery Archive"), ("score_v6_capture.yml", "🧪 Score v6 Capture"), ("selection_arms_capture.yml", "🎯 Selection Arms Reading")):
        assert f"\nname: {title}\n" in (ROOT / ".github" / "workflows" / n).read_text(encoding="utf-8")
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert f'("selection_arms_capture", "{sac.__version__}", "selection arms reading")' in pins
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_selection_arms_record.py \\") == 1


def test_r7_the_tables():
    assert len({*x.TABLES, *x.REHEARSAL, *sac.TABLES, *sac.REHEARSAL, *cap.TABLES, *pr.LIVE, *pr.REHEARSAL}) == 23 and sac.REHEARSAL[:2] == x.LIMITED
    assert x.PASSES not in {*x.TABLES, *x.REHEARSAL, *sac.TABLES, *sac.REHEARSAL, *cap.TABLES, *pr.LIVE, *pr.REHEARSAL} and "rehearsal" in x.PASSES
    assert x.SPEC_PASSES[1] == "formation" and {f["name"] for f in x.SCHEMA_PASSES if f["mode"] == "REQUIRED"} >= {
        "run", "formation", "made_at", "weekly_run", "weekly_sha256", "v6_run", "v6_sha256", "repository", "run_attempt", "payload_sha256"}
    assert all(spec[1] == "formation" and {"run", "formation", "made_at"} <= {f["name"] for f in spec[0] if f["mode"] == "REQUIRED"} for spec in x.SPECS)
    assert sac.TABLES[:2] == x.SOURCES[1] and [s[0] for s in sac.SPECS] == [cap.SCHEMA_ATTEMPTS, cap.SCHEMA_NAMES, cap.SCHEMA_RAW]


# R9: a rehearsal that passed says so in a row (selection_arms 1.1.1; ChatGPT's review of 1596cfe6, P1-2, and its ruling on message 79)
LIMITED60 = {"counts": {"listed": 3240, "read": 60}, "reason": "limited to 60 names"}
MONDAY_OPEN = dt.datetime(2026, 12, 28, 14, 30, tzinfo=UTC)


def _both_readings(lake):
    lake.now = CHRISTMAS
    lake.week.update(status="provisional", origin="replay", captures=page("2026-12-27T02:21:52.547923Z", "2026-12-27T02:35:10.000000Z"))
    lake.reading(price_date="2026-12-24", finished="2026-12-26T11:00:00Z")
    lake.reading("sa-20261226T131700Z-0a1b2c3d", "2026-12-26T13:20:00Z", x.LIMITED, "2026-12-24", LIMITED60, mode="weekly")


def _clock(*seconds, at=CHRISTMAS):
    """A clock that is read once for the passes, and anew for the pass and for its commit."""
    times = [at + dt.timedelta(seconds=s) for s in seconds]
    return lambda: times.pop(0) if len(times) > 1 else times[0]


def test_r9_a_whole_rehearsal_leaves_one_pass_bound_to_its_run_and_to_both_records(lake, capsys):
    _both_readings(lake)
    x.rehearse(shelf(True), REG, PROTO, _clock(0, 40, 41))
    said = capsys.readouterr().out
    assert said.index("rehearsal: the pass of both readings is a row of selection_arms_rehearsal_passes, read back") < said.index("REHEARSAL PASSED with both readings")
    weekly, own = lake.weeks(x.REHEARSAL[0])
    assert [json.loads(r["payload"])["reading"]["table"] for r in (weekly, own)] == [x.LIMITED[1], "v6_capture_names"]
    row, = lake.weeks(x.PASSES)
    assert (row["weekly_run"], row["weekly_sha256"], row["v6_run"], row["v6_sha256"]) == (weekly["run"], weekly["payload_sha256"], own["run"], own["payload_sha256"])
    assert (row["repository"], row["run_id"], row["run_attempt"], row["code_commit"]) == tuple(RUN.values()) and row["formation"] == "2026-12-24"
    assert (weekly["run_id"], weekly["code_commit"]) == (own["run_id"], own["code_commit"]) == (row["run_id"], row["code_commit"])
    assert row["payload_sha256"] == hashlib.sha256(x.pass_text(row).encode()).hexdigest() and row["script_version"] == x.__version__ == "1.2.0"
    # the clock was read anew: neither the passes' moment nor the second after it
    assert pr._ts(row["made_at"]) == CHRISTMAS + dt.timedelta(seconds=40) and [pr._ts(r["made_at"]) for r in (weekly, own)] == [CHRISTMAS, CHRISTMAS + dt.timedelta(seconds=1)]
    # its own load job and read-back, in the rehearsal's commit rows, under its own id
    mine = [r for r in lake.weeks(x.REHEARSAL[1]) if r["run"] == row["run"]]
    assert len(mine) == 1 and mine[0]["payload_sha256"] == row["payload_sha256"] and mine[0]["job_id"] == "job1" and pr._ts(mine[0]["ended_at"]) < MONDAY_OPEN
    assert len(lake.weeks(x.REHEARSAL[1])) == 3 and not {*x.TABLES, *x.SOURCES[1]} & set(lake.tables)


def test_r9_each_rehearsal_has_a_pass_of_its_own_pair(lake):
    _both_readings(lake)
    for n in (0, 1):
        lake.now = CHRISTMAS + hours(n)
        x.rehearse(shelf(True), REG, PROTO, _clock(0, 40, 41, at=CHRISTMAS + hours(n)))
    first, second = lake.weeks(x.PASSES)
    runs = [r["run"] for r in lake.weeks(x.REHEARSAL[0])]
    assert [first["weekly_run"], first["v6_run"], second["weekly_run"], second["v6_run"]] == runs and len(set(runs)) == 4
    assert first["payload_sha256"] != second["payload_sha256"] and first["run"] != second["run"]


@pytest.mark.parametrize("readings", ["v6 alone", "the weekly one alone", "neither"])
def test_r9_a_rehearsal_in_part_leaves_no_pass(lake, capsys, readings):
    lake.now = CHRISTMAS
    lake.week.update(status="provisional", origin="replay", captures=page("2026-12-27T02:21:52.547923Z", "2026-12-27T02:35:10.000000Z"))
    if readings == "v6 alone":
        lake.reading(price_date="2026-12-24", finished="2026-12-26T11:00:00Z")
    if readings == "the weekly one alone":
        lake.reading("sa-20261226T131700Z-0a1b2c3d", "2026-12-26T13:20:00Z", x.LIMITED, "2026-12-24", LIMITED60, mode="weekly")
    x.rehearse(shelf(True), REG, PROTO, _clock(0, 40, 41))
    said = capsys.readouterr().out
    assert "PASSED" not in said and "the pass of both readings" not in said and x.PASSES not in lake.tables
    assert len(lake.weeks(x.REHEARSAL[0])) == (0 if readings == "neither" else 1)


@pytest.mark.parametrize("stops_at", [2, 3, 4])
def test_r9_an_interrupted_rehearsal_leaves_its_rows_and_no_pass(lake, capsys, monkeypatch, stops_at):
    """The reviewer's case: "with the v6 second pass interrupted the producer raised ... and never printed REHEARSAL PASSED, yet the freeze accepted" the two rows.
    Whichever look is the last one - the weekly reading's second, score v6's first or its second - no pass is written, and a later whole rehearsal's pass names its own pair."""
    _both_readings(lake)
    real, looks = x.record, []

    def record(*a, **k):
        looks.append(1)
        if len(looks) == stops_at:
            raise ConnectionError("no answer")
        return real(*a, **k)
    monkeypatch.setattr(x, "record", record)
    with pytest.raises(ConnectionError):
        x.rehearse(shelf(True), REG, PROTO, _clock(0, 40, 41))
    assert "PASSED" not in capsys.readouterr().out and x.PASSES not in lake.tables and len(lake.weeks(x.REHEARSAL[0])) == (1 if stops_at < 4 else 2)
    monkeypatch.setattr(x, "record", real)
    before = {r["run"] for r in lake.weeks(x.REHEARSAL[0])}
    lake.now = CHRISTMAS + hours(1)
    x.rehearse(shelf(True), REG, PROTO, _clock(0, 40, 41, at=CHRISTMAS + hours(1)))
    row, = lake.weeks(x.PASSES)
    assert not {row["weekly_run"], row["v6_run"]} & before and "REHEARSAL PASSED" in capsys.readouterr().out


def test_r9_a_second_pass_that_does_not_find_the_first_ones_record_leaves_no_pass(lake, capsys, monkeypatch):
    _both_readings(lake)
    real, looks = x.record, []

    def record(io, *a, **k):
        looks.append(1)
        word = real(io, *a, **k)
        if len(looks) == 4:
            io.run = "sa-another-row"
        return word
    monkeypatch.setattr(x, "record", record)
    with pytest.raises(x.Stop, match="the second pass did not find the first one's record"):
        x.rehearse(shelf(True), REG, PROTO, _clock(0, 40, 41))
    assert "PASSED" not in capsys.readouterr().out and x.PASSES not in lake.tables and len(lake.weeks(x.REHEARSAL[0])) == 2


@pytest.mark.parametrize("lacks", sorted(RUN))
@pytest.mark.parametrize("how", ["unset", "empty"])
def test_r9_a_rehearsal_that_does_not_know_its_own_run_has_not_passed(lake, capsys, monkeypatch, lacks, how):
    _both_readings(lake)
    monkeypatch.delenv(lacks) if how == "unset" else monkeypatch.setenv(lacks, "  ")
    with pytest.raises(x.Stop, match="does not know its own repository, run, attempt and commit"):
        x.rehearse(shelf(True), REG, PROTO, _clock(0, 40, 41))
    assert "PASSED" not in capsys.readouterr().out and x.PASSES not in lake.tables


def test_r9_a_pass_is_no_later_than_the_entry_open(lake, capsys, monkeypatch):
    """The clock that is read for the pass has reached the open; or the pass's own load ended at it, by BigQuery's word. Neither rehearsal has passed."""
    _both_readings(lake)
    monday = dt.datetime(2026, 12, 28, 14, 29, 30, tzinfo=UTC)
    lake.now = monday
    with pytest.raises(x.Stop, match="the entry has opened: no pass is recorded"):
        x.rehearse(shelf(True), REG, PROTO, _clock(0, 30, 31, at=monday))
    assert "PASSED" not in capsys.readouterr().out and x.PASSES not in lake.tables and len(lake.weeks(x.REHEARSAL[0])) == 2
    load = lake.load

    def late(_s, _p, _d, _l, table, *a, **k):
        lake.ended = MONDAY_OPEN if table == x.PASSES else None
        return load(_s, _p, _d, _l, table, *a, **k)
    monkeypatch.setattr(asd, "load", late)
    lake.now = monday + dt.timedelta(seconds=10)
    with pytest.raises(x.Stop, match="BigQuery does not say that the rehearsal's pass was there before the entry open"):
        x.rehearse(shelf(True), REG, PROTO, _clock(0, 10, 11, at=lake.now))
    assert "PASSED" not in capsys.readouterr().out and len(lake.weeks(x.PASSES)) == 1
    row, = lake.weeks(x.PASSES)
    assert [pr._ts(r["ended_at"]) for r in lake.weeks(x.REHEARSAL[1]) if r["run"] == row["run"]] == [MONDAY_OPEN]      # and its commit row says when: whoever reads it sees a pass that came too late


def test_r9_a_pass_whose_load_ended_long_before_its_own_clock_is_none(lake, capsys, monkeypatch):
    _both_readings(lake)
    load = lake.load

    def early(_s, _p, _d, _l, table, *a, **k):
        lake.ended = CHRISTMAS - x.SKEW - dt.timedelta(seconds=1) + dt.timedelta(seconds=40) if table == x.PASSES else None
        return load(_s, _p, _d, _l, table, *a, **k)
    monkeypatch.setattr(asd, "load", early)
    with pytest.raises(x.Stop, match="BigQuery does not say"):
        x.rehearse(shelf(True), REG, PROTO, _clock(0, 40, 41))
    assert "PASSED" not in capsys.readouterr().out


@pytest.mark.parametrize("fault", ["gone", "twice", "weekly_run", "v6_sha256", "run_attempt", "repository", "payload_sha256", "code_commit", "run_id", "made_at"])
def test_r9_a_pass_that_is_not_read_back_whole_has_not_passed(lake, capsys, monkeypatch, fault):
    _both_readings(lake)
    ask = lake.query

    def query(_s, _p, _l, sql, *a, **k):
        got = ask(_s, _p, _l, sql, *a, **k)
        if "`p.d.%s`" % x.PASSES not in sql:
            return got
        if fault == "made_at":
            return [dict(r, made_at=pr._iso(pr._ts(r["made_at"]) + dt.timedelta(microseconds=1))) for r in got]
        return {"gone": [], "twice": got * 2}.get(fault, [dict(r, **{fault: "x" + str(r[fault])[1:]}) for r in got] if fault not in ("gone", "twice") else None)
    monkeypatch.setattr(cs, "query_all", query)
    with pytest.raises(x.Stop, match="the rehearsal's pass was not read back whole"):
        x.rehearse(shelf(True), REG, PROTO, _clock(0, 40, 41))
    assert "PASSED" not in capsys.readouterr().out and [r["run"] for r in lake.weeks(x.REHEARSAL[1])][2:] == []      # no commit row for it either


def _pair(lake):
    """The last rehearsal's records as its second passes confirmed them."""
    return [(json.loads(r["payload"])["reading"]["table"], r["run"], r["payload_sha256"]) for r in lake.weeks(x.REHEARSAL[0])[-2:]]


def test_r9_a_pass_is_made_of_this_runs_two_rows_of_the_open_week_and_of_nothing_else(lake, monkeypatch):
    _both_readings(lake)
    io = shelf(True)
    x.rehearse(io, REG, PROTO, _clock(0, 40, 41))
    weekly, own = pair = _pair(lake)
    now = _clock(100, 101)
    assert "read back" in x.keep_pass(io, REG, pair, now)
    lacks, gone, other = "has not confirmed one record of each reading", "is not one row of the open week", "is not the one that its second pass confirmed"
    for bad, why in (([weekly], lacks), ([weekly, weekly], lacks), ([own, weekly], lacks), ([weekly, own, own], lacks), ([weekly, (own[0], own[1], None)], lacks), ([weekly, (own[0], None, own[2])], lacks),
                     ([weekly, (own[0], weekly[1], own[2])], lacks), ([weekly, (own[0], "sa-none", own[2])], gone), ([weekly, (*own[:2], "e" * 64)], other),
                     ([(weekly[0], *own[1:]), (own[0], *weekly[1:])], other)):
        with pytest.raises(x.Stop, match=why):
            x.keep_pass(io, REG, bad, now)
    with pytest.raises(x.Stop, match="a pass is a rehearsal's"):
        x.keep_pass(shelf(), REG, pair, now)
    for k in ("GITHUB_RUN_ID", "GITHUB_SHA"):                                                # the same rows, read by a later run: theirs is another run's
        monkeypatch.setenv(k, "9" * 10)
        with pytest.raises(x.Stop, match="a record of the rehearsal is another run's"):
            x.keep_pass(io, REG, pair, now)
        monkeypatch.setenv(k, RUN[k])
    assert len(lake.weeks(x.PASSES)) == 2


def test_r9_what_the_second_passes_confirmed_is_what_the_pass_names(lake, monkeypatch):
    """P1-1 of the review of 499ec9de: the digests are those of the second passes, not of a reading after them."""
    _both_readings(lake)
    seen, keep = [], x.keep_pass
    monkeypatch.setattr(x, "keep_pass", lambda io, reg, pair, now_fn: seen.append(list(pair)) or keep(io, reg, pair, now_fn))
    x.rehearse(shelf(True), REG, PROTO, _clock(0, 40, 41))
    row, = lake.weeks(x.PASSES)
    assert seen == [_pair(lake)] and [(row["weekly_run"], row["weekly_sha256"]), (row["v6_run"], row["v6_sha256"])] == [p[1:] for p in seen[0]]


@pytest.mark.parametrize("which", [0, 1])
@pytest.mark.parametrize("fault", ["another week", "digest of the first pass", "reading"])
def test_r9_a_record_that_the_last_reading_holds_otherwise_makes_no_pass(lake, capsys, monkeypatch, which, fault):
    _both_readings(lake)
    io = shelf(True)
    read = io.rows

    def rows(table, f):
        out = read(table, f)
        if table == io.weeks and len(out) == 2 and sys._getframe(1).f_code.co_name == "keep_pass":
            r = out[which]
            if fault == "another week":
                r["formation"] = "2026-12-18"
            else:
                r["payload"] = r["payload"].replace(json.loads(r["payload"])["reading"]["table"], "another_table") if fault == "reading" else r["payload"] + " "
                if fault == "reading":
                    r["payload_sha256"] = hashlib.sha256(r["payload"].encode()).hexdigest()
        return out
    monkeypatch.setattr(io, "rows", rows)
    with pytest.raises(x.Stop, match="is not one row of the open week|is not the one that its second pass confirmed"):
        x.rehearse(io, REG, PROTO, _clock(0, 40, 41))
    assert "PASSED" not in capsys.readouterr().out and x.PASSES not in lake.tables


@pytest.mark.parametrize("fault", ["gone", "twice", "payload_sha256", "job_id", "ended_at", "made_at"])
def test_r9_a_commit_that_does_not_say_what_the_load_said_makes_no_pass(lake, capsys, monkeypatch, fault):
    """P1-2 of the same review: "A contradictory commit cannot establish success." A second row beside the true one is no less a contradiction."""
    _both_readings(lake)
    io = shelf(True)
    read = io.rows

    def rows(table, f):
        out = read(table, f)
        if table == io.commits and len(out) == 3:
            mine = out[2]
            if fault in ("gone", "twice"):
                return out[:2] if fault == "gone" else [*out, dict(mine, job_id="another")]
            mine[fault] = "e" * 64 if fault == "payload_sha256" else "another" if fault == "job_id" else pr._iso(pr._ts(mine[fault]) - dt.timedelta(seconds=1))
        return out
    monkeypatch.setattr(io, "rows", rows)
    with pytest.raises(x.Stop, match="the commit of the rehearsal's pass does not say what its load's answer said"):
        x.rehearse(io, REG, PROTO, _clock(0, 40, 41))
    assert "PASSED" not in capsys.readouterr().out


@pytest.mark.parametrize("lacks", ["job_id", "ended_at"])
def test_r9_a_load_whose_answer_names_no_job_or_no_end_makes_no_pass(lake, capsys, monkeypatch, lacks):
    _both_readings(lake)
    load = lake.load

    def silent(_s, _p, _d, _l, table, *a, receipt=None, **k):
        n = load(_s, _p, _d, _l, table, *a, receipt=receipt, **k)
        if table == x.PASSES:
            receipt.pop(lacks)
        return n
    monkeypatch.setattr(asd, "load", silent)
    with pytest.raises(x.Stop, match="has no job, or no end, in its own answer"):
        x.rehearse(shelf(True), REG, PROTO, _clock(0, 40, 41))
    assert "PASSED" not in capsys.readouterr().out and len(lake.weeks(x.REHEARSAL[1])) == 2


def test_r9_a_read_back_that_ends_at_the_open_leaves_no_commit(lake, capsys):
    """The pass is there and its load ended in time, but it was read back at the open: no commit row, and so nothing that proves it to a later reader."""
    _both_readings(lake)
    lake.now = MONDAY_OPEN - dt.timedelta(seconds=30)
    with pytest.raises(x.Stop, match="the rehearsal's pass was not read back before the entry open"):
        x.rehearse(shelf(True), REG, PROTO, _clock(0, 20, 30, at=lake.now))
    assert "PASSED" not in capsys.readouterr().out and len(lake.weeks(x.PASSES)) == 1 and len(lake.weeks(x.REHEARSAL[1])) == 2


def test_r9_the_text_of_a_pass_is_all_that_it_binds():
    row = {"formation": "2026-12-24", "repository": "o/r", "run_id": "1", "run_attempt": "2", "code_commit": "c", "weekly_run": "a", "weekly_sha256": "b", "v6_run": "d", "v6_sha256": "e"}
    base = x.pass_text(row)
    assert json.loads(base) == {"code_commit": "c", "formation": "2026-12-24", "records": [{"payload_sha256": "b", "reading": "weekly", "run": "a"}, {"payload_sha256": "e", "reading": "v6", "run": "d"}],
                                "repository": "o/r", "run_attempt": "2", "run_id": "1"}
    assert all(x.pass_text(dict(row, **{k: "z"})) != base for k in row) and x.pass_text(dict(row, made_at="t", run="r", script_version="9")) == base
    assert x.pass_text(dict(row, weekly_run="d", v6_run="a")) != base and x.pass_text(dict(row, formation="2026-12-24T00:00:00")) == base


def test_r9_the_step_says_so_and_ends_red_without_a_pass(lake, capsys, monkeypatch):
    _both_readings(lake)
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("TFB_BQ_DATASET", "d")
    assert x.main(["--rehearse"], session=object(), now_fn=_clock(0, 0, 0, 40, 41)) == 0 and "REHEARSAL PASSED" in capsys.readouterr().out      # the step's own look and the verdicts' come first
    monkeypatch.delenv("GITHUB_RUN_ATTEMPT")
    lake.now = CHRISTMAS + hours(1)
    assert x.main(["--rehearse"], session=object(), now_fn=_clock(0, 0, 0, 40, 41, at=lake.now)) == 1
    said = capsys.readouterr().out
    assert "stopped: Stop: the rehearsal does not know its own repository, run, attempt and commit: no pass is recorded" in said and "PASSED" not in said
    assert len(lake.weeks(x.PASSES)) == 1


# R10: and that its pass held, in another (selection_arms 1.1.2; ChatGPT's review of ebb87771, P1-2)
def test_r10_a_rehearsal_that_passed_ends_with_the_words_of_its_passs_commit(lake, capsys):
    _both_readings(lake)
    x.rehearse(shelf(True), REG, PROTO, _clock(0, 40, 41, 43))
    row, = lake.weeks(x.COMPLETIONS)
    passed, = lake.weeks(x.PASSES)
    commit, = (r for r in lake.weeks(x.REHEARSAL[1]) if r["run"] == passed["run"])
    assert (row["pass_run"], row["pass_sha256"], row["pass_job_id"]) == (passed["run"], passed["payload_sha256"], commit["job_id"])
    assert (pr._ts(row["pass_ended_at"]), pr._ts(row["pass_read_at"])) == (pr._ts(commit["ended_at"]), pr._ts(commit["made_at"]))
    assert pr._ts(row["made_at"]) == CHRISTMAS + dt.timedelta(seconds=43) and row["formation"] == passed["formation"] == "2026-12-24"
    assert (row["run_id"], row["code_commit"], row["script_version"]) == (RUN["GITHUB_RUN_ID"], RUN["GITHUB_SHA"], x.__version__) and row["run"] != passed["run"]
    assert row["payload_sha256"] == hashlib.sha256(x.completion_text(row).encode()).hexdigest()
    assert "REHEARSAL PASSED" in capsys.readouterr().out and list(lake.tables)[-1] == x.COMPLETIONS and not {*x.TABLES, *x.SOURCES[1]} & set(lake.tables)
    lake.now = CHRISTMAS + hours(1)                                            # another rehearsal of the week completes its own pass
    x.rehearse(shelf(True), REG, PROTO, _clock(0, 40, 41, 43, at=lake.now))
    assert [r["pass_run"] for r in lake.weeks(x.COMPLETIONS)] == [r["run"] for r in lake.weeks(x.PASSES)] and len(lake.weeks(x.COMPLETIONS)) == 2


@pytest.mark.parametrize("field", ["job_id", "ended_at", "made_at", "payload_sha256"])
def test_r10_a_pass_that_its_own_rehearsal_rejects_is_not_completed(lake, capsys, monkeypatch, field):
    """The pass and its commit are stored, and the last check of them stops the rehearsal: that is what the two tables could not tell."""
    _both_readings(lake)
    io = shelf(True)
    append = io.append

    def write(table, row):
        if table == io.commits and len(lake.weeks(table)) == 2:
            row = dict(row, **{field: {"job_id": "another", "payload_sha256": "e" * 64}.get(field) or pr._iso(pr._ts(row[field]) - dt.timedelta(seconds=1))})
        return append(table, row)
    monkeypatch.setattr(io, "append", write)
    with pytest.raises(x.Stop, match="does not say what its load's answer said"):
        x.rehearse(io, REG, PROTO, _clock(0, 40, 41, 43))
    assert len(lake.weeks(x.PASSES)) == 1 and len(lake.weeks(x.REHEARSAL[1])) == 3 and x.COMPLETIONS not in lake.tables and "PASSED" not in capsys.readouterr().out


@pytest.mark.parametrize("late", ["load ended", "no end"])
def test_r10_a_pass_whose_load_is_not_proved_in_time_is_not_completed(lake, capsys, monkeypatch, late):
    _both_readings(lake)
    load = lake.load

    def slow(_s, _p, _d, _l, table, *a, receipt=None, **k):
        n = load(_s, _p, _d, _l, table, *a, receipt=receipt, **k)
        if table == x.PASSES:
            receipt.update(ended_at=pr._iso(MONDAY_OPEN) if late == "load ended" else None)
        return n
    monkeypatch.setattr(asd, "load", slow)
    with pytest.raises(x.Stop):
        x.rehearse(shelf(True), REG, PROTO, _clock(0, 40, 41, 43))
    assert x.COMPLETIONS not in lake.tables and "PASSED" not in capsys.readouterr().out


@pytest.mark.parametrize("fault", ["not loaded", "gone", "twice", "another's too", "pass_job_id", "pass_ended_at", "pass_read_at", "pass_sha256", "payload_sha256", "made_at", "script_version", "run_id"])
def test_r10_a_completion_that_is_not_read_back_whole_leaves_the_rehearsal_red(lake, capsys, monkeypatch, fault):
    _both_readings(lake)
    io = shelf(True)
    read, append = io.rows, io.append

    def rows(table, f):
        out = read(table, f)
        if table != x.COMPLETIONS or fault == "not loaded":
            return out
        if fault in ("gone", "twice", "another's too"):
            return [] if fault == "gone" else [*out, dict(out[0], **({"run": "sa-other"} if "another" in fault else {}))]
        return [dict(out[0], **{fault: pr._iso(pr._ts(out[0][fault]) - dt.timedelta(seconds=1)) if fault.endswith("_at") else "e" * 64})]

    def write(table, row):
        if table == x.COMPLETIONS and fault == "not loaded":
            raise x.Stop("the week's row was not loaded")
        return append(table, row)
    monkeypatch.setattr(io, "rows", rows)
    monkeypatch.setattr(io, "append", write)
    with pytest.raises(x.Stop, match="was not loaded" if fault == "not loaded" else "the rehearsal's completion was not read back whole"):
        x.rehearse(io, REG, PROTO, _clock(0, 40, 41, 43))
    assert "PASSED" not in capsys.readouterr().out


@pytest.mark.parametrize("how", ["the clock", "the load", "no end"])
def test_r10_a_completion_is_no_later_than_the_entry_open(lake, capsys, monkeypatch, how):
    _both_readings(lake)
    lake.now = MONDAY_OPEN - dt.timedelta(seconds=60)
    load = lake.load

    def slow(_s, _p, _d, _l, table, *a, receipt=None, **k):
        n = load(_s, _p, _d, _l, table, *a, receipt=receipt, **k)
        if table == x.COMPLETIONS and how != "the clock":
            receipt.update(ended_at=pr._iso(MONDAY_OPEN) if how == "the load" else None)
        return n
    monkeypatch.setattr(asd, "load", slow)
    with pytest.raises(x.Stop, match="the entry has opened: the rehearsal's completion" if how == "the clock" else "does not say that the rehearsal's completion was there"):
        x.rehearse(shelf(True), REG, PROTO, _clock(0, 20, 30, 60 if how == "the clock" else 59, at=lake.now))
    assert "PASSED" not in capsys.readouterr().out and len(lake.weeks(x.COMPLETIONS)) == (how != "the clock")


def test_r10_the_text_of_a_completion_is_all_that_it_binds():
    row = {"formation": "2026-12-24", "run_id": "1", "code_commit": "c", "pass_run": "a", "pass_sha256": "b", "pass_job_id": "j", "pass_ended_at": "2026-12-27T14:00:00.000000Z", "pass_read_at": "2026-12-27T14:00:01.000000Z"}
    base = x.completion_text(row)
    assert json.loads(base) == row and x.completion_text(dict(row, made_at="t", run="r", script_version="9")) == base
    assert x.completion_text(dict(row, pass_ended_at="2026-12-27T14:00:00+00:00", formation="2026-12-24T00:00:00")) == base      # however the store writes a time
    for k in row:
        assert x.completion_text(dict(row, **{k: "2026-12-27T14:00:09.000000Z" if k.endswith("_at") else "2026-12-31" if k == "formation" else "z"})) != base


# R11: the page's own labels in a week on market hold (selection_arms 1.2.0; ChatGPT's rulings on messages 205 and 206)
HELD = "Market on hold: the US market weak as of 2026-12-31 (S&P 500 fund 1.2% under its 50-close average)"       # core.market_condition.describe(), word for word
WORDS = {"investability_status": "WATCHLIST", "recommendation": "HOLD", "final_action": "WATCH", "block_reason": HELD, "warnings": "provider_single; forecast_capped"}
WRONG = "the rule does not give the page's own labels: the live rule has changed, or a row was read wrong"
UNPROVEN, UNKNOWN = "a row speaks of a market hold that it does not prove", "the archive cannot say whether a row on market hold would have kept its label"
LEFT_OUT, LABELLED = WRONG + " (a row on market hold that the rule leaves out and no later check would have)", WRONG + " (a row on market hold that the rule labels and a later check would not have)"
NEITHER, ROW = WRONG + " (a name by the rule that the page neither labels nor holds for the market)", WRONG + " (a row by the rule that its own page neither labels nor holds for the market)"
CARRY, NO_ROW = WRONG + " (a label that the rows of its own page do not carry)", WRONG + " (a label without a row of its own page)"
NOT_BY_RULE, NOT_HELD_SO = WRONG + " (a labelled row that the rule does not label)", WRONG + " (labelled rows that the ledger does not hold as labelled)"
target = lambda n, up=None: n["current_price"] * (1 + (n["target_upside_pct"] if up is None else up) / 100)  # noqa: E731  the analyst target that gives the row's upside
# Ruling 209: a series of closes, in units of its 250-close high, that shows the most a weak market can - 43 sessions at the high (more before them), then down
# to 7.98 per cent under it, just inside the lines of a crash day (-2 on the day), of the five-close fall (-3) and of the 20-close volatility (25)
WEAKEST = [100.0] * 43 + [98.672, 94.846, 98.029, 99.063, 97.696, 93.879, 92.02]
mc_words = {"crash_day": "on a crash day", "drawdown": "in a drawdown", "stress": "under stress", "weak": "weak", "calm": "calm"}
FIGURES = {"a weak market 8.1% under its average": "weak as of 2026-12-31 (S&P 500 fund 8.1% under its 50-close average)",
           "a weak market 7.6% under its average": "weak as of 2026-12-31 (S&P 500 fund 7.6% under its 50-close average)",
           "a fall of 12.0% over five closes with none from the high": "in a drawdown as of 2026-12-31 (S&P 500 fund -12.0% over 5 closes)",
           "a fall of 20.0% over five closes, only 9.0% under the high": "in a drawdown as of 2026-12-31 (S&P 500 fund -20.0% over 5 closes, S&P 500 fund 9.0% under its 250-close high)",
           "a weak market 200.0% under its average": "weak as of 2026-12-31 (S&P 500 fund 200.0% under its 50-close average)",
           "stress at a VIX of 2.0": "under stress as of 2026-12-31 (VIX 2.0)",
           "a drawdown of +2.0% over five closes": "in a drawdown as of 2026-12-31 (S&P 500 fund +2.0% over 5 closes)",
           "a crash day of +4.0%": "on a crash day as of 2026-12-31 (S&P 500 fund +4.0% on the day)",
           "a crash day of -1.9%": "on a crash day as of 2026-12-31 (S&P 500 fund -1.9% on the day)",
           "a drawdown 7.9% under the high": "in a drawdown as of 2026-12-31 (S&P 500 fund -3.0% over 5 closes, S&P 500 fund 7.9% under its 250-close high)"}
ML = {"Market_Leaders": {"captured_at": "2027-01-03T02:40:00.000000Z", "completed_at": "2027-01-03T02:45:00.000000Z", "rows": 300, "evidence": "row"}}


def a_held_week(k, also=10):
    """The engine's market tier has taken the buy label from every row that still had it: the rule's names, and `also` names that its
    selection tier would have taken out for their risk. The page labels none. (ChatGPT's own week: 240 eligible, 65 by the rule, 10 more.)"""
    ruled = [s for s, n in sorted(k.names.items()) if x.labelled(n, RULE)]
    risky = [s for s, n in sorted(k.names.items()) if n["overall_score"] >= RULE["overall_least"] and n["risk_score"] >= RULE["risk_under"]][:also]
    assert (len(k.names), len(ruled), len(risky)) == (240, 65, also)
    k.said = {s: {**WORDS, "target_price": repr(target(k.names[s]))} for s in (*ruled, *risky)}
    k.labels = []
    return ruled, risky


def the_record(k, i=-1):
    return json.loads(k.weeks()[i]["payload"])


def on(k, s, page="Market_Leaders", **over):
    """One more row of a name, on the other page unless it is said otherwise: its figures and its words, with what a test changes."""
    return {**raw(F, {s: k.names[s]}, page)[0], **k.words(s, k.names[s]), **over}


def test_r11_a_week_on_market_hold_is_recorded_with_the_pages_own_empty_label(lake, capsys):
    a_held_week(lake)
    lake.reading()
    assert look(lake, SUNDAY) == "recorded"
    rec = the_record(lake)
    assert rec["label_check"] == {"labelled": 0, "by_the_rule": 65, "on_hold": 75, "rows_on_hold": 75, "partly_on_hold": 0, "by_the_rule_not_labelled": 65,
                                  "on_hold_outside_the_rule": 10, "taken_out_by": {"no_analyst_price": 0, "upside_under": 0, "risk_at_or_over": 10, "score_unresolved": 0}}
    # P1-3 of ruling 205: the arms are the rule's, as registered; today's label is the page's, and the page labelled nothing
    names = {s: {**n, "issuer": v6.issuer_key(lake.numbers[s])} for s, n in lake.names.items()}
    inputs = {s: (lake.roa[s], lake.roa[s] * 9 if n["bank"] else n["operating_margin_pct"] / 100) for s, n in names.items()}
    by_rule = x.formation(names, inputs, REG, PROTO, numbered_only=True)
    assert rec["matched"] == by_rule["matched"] and rec["floor"] == by_rule["floor"] and rec["pool"] == by_rule["pool"] == 240 and rec["fill"] == by_rule["fill"]
    assert all(rec["matched"][a] for a in x.MATCHED) and by_rule["reference"] and rec["reference"] == [] and "labelled_today" not in rec["left_out"]
    assert set(rec["chosen"]) == {s for kind in ("matched", "floor") for v in rec[kind].values() for s in v} and rec["labels_sha256"] == "d" * 64
    assert rec["clarification"] == {"id": "selection-arms-clarification-1", "version": "1.0.0", "sha256": x.CLARIFICATION_SHA256}
    assert rec["label_rows_sha256"] == x.label_rows_digest(lake.query(None, None, None, x.sql_rows("p", "d", [(F, "Global_Markets", PAGES["Global_Markets"]["captured_at"])])), PAGES)[F]
    # the same week again, held against the ledger's final and still empty membership: kept
    fixed(lake)
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: "kept (the same)"}
    assert not re.search(r"\bK[A-Z]\d+|[0-9a-f]{64}|hold|label", capsys.readouterr().out)                  # the public log says no more than before


def test_r11_without_a_held_row_it_is_the_registrys_own_check(lake):
    lake.reading()
    assert look(lake, SUNDAY) == "recorded"
    rec = the_record(lake)
    assert rec["label_check"] == {"labelled": 65, "by_the_rule": 65, "on_hold": 0, "rows_on_hold": 0, "partly_on_hold": 0, "by_the_rule_not_labelled": 0, "on_hold_outside_the_rule": 0,
                                  "taken_out_by": dict.fromkeys(x.TAKEN_OUT_BY, 0)} and len(rec["reference"]) == REG["books"]["names_most"]
    ruled = sorted(lake.labelled())
    for labels, said, why in ((ruled[1:], {ruled[0]: {"investability_status": "WATCHLIST", "block_reason": "Engine neutral (HOLD)"}}, ROW),       # one less: its row is by the rule, and not a labelled one
                              ([*ruled, "KB22.US"], {}, NOT_BY_RULE),                                                                               # one more: a labelled row without the rule
                              (ruled[1:], {}, NOT_HELD_SO)):                                                                                       # the ledger's word against the page's own rows
        lake.labels, lake.said = labels, said
        if why == NOT_HELD_SO:
            lake.labels, lake.week["names"] = None, [(s, "Global_Markets") for s in ruled[1:]]
        with pytest.raises(x.Contradiction, match="^" + re.escape(why) + "$"):
            look(lake, SUNDAY + hours(1))


def test_r11_a_week_that_is_held_in_part(lake):
    """The market's label can change while a page is written: some of the rule's names are labelled, the others are on hold."""
    ruled, _risky = a_held_week(lake)
    lake.reading()
    lake.labels = ruled[:7]
    for s in lake.labels:
        del lake.said[s]
    assert look(lake, SUNDAY) == "recorded"
    rec = the_record(lake)
    assert (rec["label_check"]["labelled"], rec["label_check"]["on_hold"], rec["label_check"]["by_the_rule_not_labelled"]) == (7, 68, 58)
    assert rec["reference"] and set(rec["reference"]) <= set(lake.labels)                    # the reference is of the page's seven, and of no held name


@pytest.mark.parametrize("what,why", [
    ("a status that is not a held row's", UNPROVEN), ("a recommendation that is not", UNPROVEN), ("a final action that is not", UNPROVEN),
    ("another market", UNPROVEN), ("a word that is no state", UNPROVEN), ("no day", UNPROVEN), ("a day two sessions before the formation", UNPROVEN),
    ("a day that was not complete at the capture", UNPROVEN), ("a day without a session", UNPROVEN), ("more after the sentence", UNPROVEN), ("a sentence cut short", UNPROVEN),
    ("the first words alone, on a name outside the rule", UNPROVEN), ("the words in small letters", UNPROVEN), ("words in the brackets that are no reading", UNPROVEN),
    ("another state's reading", UNPROVEN), ("a second pair of brackets", UNPROVEN), ("a figure with two places", UNPROVEN), ("a sign where the state has none", UNPROVEN),
    ("another market's reading", UNPROVEN), ("a space after the sentence", UNPROVEN), ("a kind of asset that the market tier is not asked of", UNPROVEN),
    ("a weak market 8.1% under its average", UNPROVEN), ("a weak market 200.0% under its average", UNPROVEN), ("stress at a VIX of 2.0", UNPROVEN),
    ("a weak market 7.6% under its average", UNPROVEN), ("a fall of 12.0% over five closes with none from the high", UNPROVEN), ("a fall of 20.0% over five closes, only 9.0% under the high", UNPROVEN),
    ("a drawdown of +2.0% over five closes", UNPROVEN), ("a crash day of +4.0%", UNPROVEN), ("a crash day of -1.9%", UNPROVEN), ("a drawdown 7.9% under the high", UNPROVEN),
    ("a held fund's copy that the rule leaves out for its risk", LEFT_OUT), ("the same of another kind of fund", LEFT_OUT),
    ("a rule's name without a word", ROW), ("a rule's name with another reason", ROW), ("a rule's name held in one copy only", ROW),
    ("a rule's name held on its page, and a copy elsewhere that is not", NEITHER),
    ("a held name under the floor", LEFT_OUT), ("a held name without a confident forecast", LEFT_OUT), ("a held fund that the rule leaves out for its risk", LEFT_OUT),
    ("a held rule's name without an analyst target", LABELLED), ("a held rule's name whose score did not settle", LABELLED),
    ("a held rule's name whose two upsides differ", UNKNOWN), ("a held name without a risk score", UNKNOWN),
    ("a labelled name on hold", CARRY), ("a labelled name without the rule", NOT_BY_RULE)])
def test_r11_what_a_hold_does_not_excuse(lake, what, why):
    """Rulings 205 (P1-1, P1-2) and 206 (P1-2, P1-3): the reason's first words are not enough, the sentence is the engine's from its first
    character to its last, a held name outside the rule needs a later check that takes it out, and where the archive cannot say there is no record."""
    ruled, risky = a_held_week(lake)
    lake.reading()
    one, other = ruled[0], risky[0]
    low = next(s for s, n in sorted(lake.names.items()) if n["overall_score"] < RULE["overall_least"] and n["risk_score"] < RULE["risk_under"])
    say = lambda s, **over: lake.said.__setitem__(s, {**WORDS, "target_price": repr(target(lake.names[s])), **over})  # noqa: E731
    if what == "a status that is not a held row's":
        say(one, investability_status="INVESTABLE")
    elif what == "a recommendation that is not":
        say(one, recommendation="BUY")
    elif what == "a final action that is not":
        say(one, final_action="INVEST")
    elif what == "another market":
        say(one, block_reason=HELD.replace("the US market", "the Saudi market"))
    elif what == "a word that is no state":
        say(one, block_reason=HELD.replace(" weak ", " calm "))
    elif what == "no day":
        say(one, block_reason=HELD.replace("2026-12-31", "n/a"))
    elif what == "a day two sessions before the formation":
        say(one, block_reason=HELD.replace("2026-12-31", "2026-12-29"))
    elif what == "a day that was not complete at the capture":
        say(one, block_reason=HELD.replace("2026-12-31", "2027-01-04"))                      # the capture is of Sunday the 3rd
    elif what == "a day without a session":
        say(one, block_reason=HELD.replace("2026-12-31", "2027-01-01"))
    elif what == "more after the sentence":
        say(one, block_reason=HELD + "; Selection gate: risk 41 >= 40")
    elif what == "a sentence cut short":
        say(one, block_reason="Market on hold: the US market")
    elif what == "the first words alone, on a name outside the rule":                        # ruling 206, P1-3: not passed over in silence
        say(other, block_reason="Market on hold:")
    elif what == "the words in small letters":
        say(other, block_reason=HELD.lower())
    elif what == "words in the brackets that are no reading":
        say(one, block_reason=HELD.split(" (")[0] + " (not a reading)")
    elif what == "another state's reading":
        say(one, block_reason=HELD.split(" (")[0] + " (VIX 25.0)")
    elif what == "a second pair of brackets":
        say(one, block_reason=HELD + " (Selection gate: risk 60 >= 40)")
    elif what == "a figure with two places":
        say(one, block_reason=HELD.replace("1.2%", "1.25%"))
    elif what == "a sign where the state has none":
        say(one, block_reason=HELD.replace("1.2%", "-1.2%"))
    elif what == "another market's reading":
        say(one, block_reason=HELD.replace("S&P 500 fund", "Nikkei 225"))
    elif what == "a space after the sentence":
        say(one, block_reason=HELD + " ")
    elif what == "a kind of asset that the market tier is not asked of":                     # ruling 206, P1-1: a bond's copy proves no hold
        lake.week["captures"], lake.more = {**PAGES, **ML}, [on(lake, one, asset_class="BOND")]
    elif what in FIGURES:                                                                    # ruling 208, P1-2: a figure that the engine's own rule for the state cannot give
        say(one, block_reason="Market on hold: the US market " + FIGURES[what])
    elif what in ("a held fund's copy that the rule leaves out for its risk", "the same of another kind of fund"):      # ruling 208, P1-1: the selection tier is not asked of it
        lake.week["captures"] = {**PAGES, **ML}
        lake.more = [on(lake, one, asset_class="ETF" if "copy" in what else "FUND", industry="Asset Management", risk_score="41")]
    elif what == "a rule's name without a word":
        del lake.said[one]
    elif what == "a rule's name with another reason":
        say(one, block_reason="Evidence gate: tech:high cohort (market:confidence) is below a 50% hit rate")
    elif what == "a rule's name held in one copy only":                                      # the same figures twice; one row says nothing of a hold
        lake.more = [on(lake, one, "Global_Markets", block_reason="Engine neutral (HOLD)")]
    elif what == "a rule's name held on its page, and a copy elsewhere that is not":         # rows that the ledger does not count, and that are not on hold
        lake.week["captures"], lake.more = {**PAGES, **ML}, [on(lake, one, avg_volume_30d="10", block_reason="Engine neutral (HOLD)")]
    elif what == "a held name under the floor":                                              # no later check takes it out: the rule is wrong, or the row
        say(low)
    elif what == "a held name without a confident forecast":
        lake.names[one] = {**lake.names[one], "confidence_score": 59.0}
    elif what == "a held fund that the rule leaves out for its risk":                        # the selection tier is not asked of a fund
        lake.names[other] = {**lake.names[other], "industry": "Closed-End Fund"}
    elif what == "a held rule's name without an analyst target":
        say(one, target_price=None)
    elif what == "a held rule's name whose score did not settle":
        say(one, warnings="provider_single; settle_unresolved:enforce:2:overall; rank_skipped_settle_unresolved")
    elif what == "a held rule's name whose two upsides differ":
        say(one, target_price=repr(target(lake.names[one], 40.0)))
    elif what == "a held name without a risk score":
        lake.names[other] = {**lake.names[other], "risk_score": None}
    elif what == "a labelled name on hold":
        lake.labels = [one]
    else:
        lake.labels = [low]
    with pytest.raises(x.Contradiction, match="^" + re.escape(why) + "$"):
        look(lake, SUNDAY)
    assert x.TABLES[0] not in lake.tables                                                    # nothing was written


@pytest.mark.parametrize("what,taken", [("no analyst target", "no_analyst_price"), ("an upside under the line", "upside_under"), ("a score that did not settle", "score_unresolved"),
                                        ("no fundamentals and no analyst target", "no_analyst_price")])
def test_r11_what_takes_a_held_name_out_after_the_market_tier(lake, what, taken):
    """A held row that the rule leaves out is explained by a check that the engine makes after its market tier, and by no other."""
    a_held_week(lake)
    lake.reading()
    low = next(s for s, n in sorted(lake.names.items()) if n["overall_score"] < RULE["overall_least"] and n["risk_score"] < RULE["risk_under"])
    words = {**WORDS, "target_price": repr(target(lake.names[low]))}
    if what == "no analyst target":
        lake.names[low] = {**lake.names[low], "target_upside_pct": None}
        words["target_price"] = None
    elif what == "an upside under the line":
        lake.names[low] = {**lake.names[low], "target_upside_pct": 14.9999}
        words["target_price"] = repr(target(lake.names[low]))
    elif what == "a score that did not settle":
        words["warnings"] = "settle_unresolved:enforce:2:overall"
    else:                                                                                    # ruling 206, A: the missing analyst target takes it out by itself; why it lacks a fundamental is not said
        lake.names[low] = {**lake.names[low], "free_cash_flow_ttm": None, "debt_to_equity": None, "target_upside_pct": None}
        words["target_price"] = None
    lake.said[low] = words
    assert look(lake, SUNDAY) == "recorded"
    seen = the_record(lake)["label_check"]
    assert seen["on_hold_outside_the_rule"] == 11 and seen["taken_out_by"] == {**dict.fromkeys(x.TAKEN_OUT_BY, 0), "risk_at_or_over": 10, taken: 1}


def test_r11_every_page_is_held_against_its_own_rows(lake):
    """Ruling 205, P1-2, and ruling 206, P1-1: the exact capture of each page, every row of a name, and a label against the rows of the
    page that gave it. Neither a hold nor a label on one page excuses anything on the other."""
    ruled, _risky = a_held_week(lake)
    lake.reading()
    lake.week["captures"] = {**PAGES, **ML}
    one, two = ruled[0], ruled[1]
    good = {"investability_status": "INVESTABLE", "recommendation": "BUY", "final_action": "INVEST", "block_reason": ""}
    stops = lambda why: pytest.raises(x.Contradiction, match="^" + re.escape(why) + "$")  # noqa: E731
    lake.more = [on(lake, one)]                                                              # on hold on both pages
    assert look(lake, SUNDAY) == "recorded" and (the_record(lake)["label_check"]["on_hold"], the_record(lake)["label_check"]["rows_on_hold"]) == (75, 76)
    lake.more = [on(lake, one, block_reason=HELD.replace("2026-12-31", "2026-12-30"))]       # each page's own capture: one close behind is a day that it can be as of
    assert look(lake, SUNDAY + hours(1)) == "recorded"
    lake.more = [on(lake, one, block_reason="Selection gate: risk 41 >= 40")]                # held on the first page; the second neither labels nor holds a row that the rule labels
    with stops(ROW):
        look(lake, SUNDAY + hours(2))
    lake.more = [on(lake, one, final_action="INVEST")]                                       # a hold there that is not proven
    with stops(UNPROVEN):
        look(lake, SUNDAY + hours(2))
    # the second page labels the name: the ledger holds it as labelled there, and the rows of that page must carry the label by the rule
    lake.week["names"] = [(one, "Market_Leaders")]
    lake.more = [on(lake, one, **good)]
    assert look(lake, SUNDAY + hours(2)) == "recorded"
    rec = the_record(lake)
    assert (rec["label_check"]["labelled"], rec["label_check"]["on_hold"], rec["label_check"]["partly_on_hold"], rec["reference"]) == (1, 74, 1, [one])
    lake.more = [on(lake, one, **good, risk_score="41")]                                     # ChatGPT's case: the only label is on a row that fails the risk line
    with stops(NOT_BY_RULE):
        look(lake, SUNDAY + hours(3))
    lake.more = [on(lake, one, risk_score="30")]                                             # labelled there by the ledger's word, and the row read is not a labelled one
    with stops(CARRY):
        look(lake, SUNDAY + hours(3))
    lake.more = [on(lake, one, **good, avg_volume_30d="10")]                                 # a label on rows that the ledger would not count
    with stops(WRONG + " (a label on rows that are not eligible, or that disagree)"):
        look(lake, SUNDAY + hours(3))
    lake.more = []                                                                           # the page that gave the label has no row of the name
    with stops(NO_ROW):
        look(lake, SUNDAY + hours(3))
    lake.week["names"] = [(one, "Top_10")]                                                   # a page that is none of the week's
    with stops(WRONG + " (a label from a page that is not of the week's captures)"):
        look(lake, SUNDAY + hours(3))
    # the first page's row is taken out by the rule and by the page alike; the second page labels the name by its own figures: each page agrees with
    # itself, and the books, which are made from the first page, do not have the name that the ledger holds as labelled
    lake.names[two] = {**lake.names[two], "risk_score": 41.0}
    lake.said[two] = {"investability_status": "WATCHLIST", "recommendation": "HOLD", "final_action": "WATCH", "block_reason": "Selection gate: risk 41 >= 40"}
    lake.week["names"] = [(two, "Market_Leaders")]
    lake.more = [on(lake, two, **good, risk_score="30")]
    with stops(WRONG + " (a labelled name that the rule does not give)"):
        look(lake, SUNDAY + hours(3))
    lake.week["captures"] = PAGES                                                            # a page that is not of the week's captures proves nothing
    lake.week.pop("names")
    lake.names[two] = {**lake.names[two], "risk_score": 30.0}
    lake.said[two] = {**WORDS, "target_price": repr(target(lake.names[two]))}
    lake.more = [on(lake, one)]
    with stops(UNPROVEN):
        look(lake, SUNDAY + hours(3))


@pytest.mark.parametrize("what,why", [("a reason that says another figure", "label_rows_sha256"), ("a warning on a row that is not eligible", "label_rows_sha256"),
                                      ("a status on a row that is not eligible", "label_rows_sha256"), ("an analyst target that moves no upside line", "label_rows_sha256"),
                                      ("a record without the clarification", "clarification"), ("a record of another clarification", "clarification"),
                                      ("a record without the digest of its rows", "label_rows_sha256"), ("a record without its counts", "label_check")])
def test_r11_the_words_of_the_rows_and_the_clarification_are_asked_again(lake, what, why):
    """Ruling 205, P1-4: every count is as it was, and the week is not the same again."""
    _ruled, risky = a_held_week(lake)
    lake.names["KX9.US"] = {**lake.names[risky[0]], "symbol": "KX9.US", "avg_volume_30d": 10.0, "dollars": 500.0}       # a row of the page that is not eligible
    lake.roa["KX9.US"], lake.numbers["KX9.US"] = 0.05, "0000009999"
    lake.reading()
    assert look(lake, SUNDAY) == "recorded"
    lake.week.update(recorded=True, eligible={**pr.eligible_pin([s for s in lake.names if s != "KX9.US"]), "run": "pr-1"})
    before = the_record(lake)
    if what == "a reason that says another figure":
        lake.said[risky[0]] = {**lake.said[risky[0]], "block_reason": HELD.replace("1.2%", "1.3%")}
    elif what == "a warning on a row that is not eligible":
        lake.said["KX9.US"] = {"warnings": "provider_single; forecast_capped"}
    elif what == "a status on a row that is not eligible":
        lake.said["KX9.US"] = {"investability_status": "BLOCKED"}
    elif what == "an analyst target that moves no upside line":
        lake.said[risky[0]] = {**lake.said[risky[0]], "target_price": repr(target(lake.names[risky[0]]) * (1 + 1e-9))}
    else:
        rec = dict(before)
        if what == "a record of another clarification":
            rec["clarification"] = {**rec["clarification"], "sha256": "0" * 64}
        else:
            del rec[why]
        text_ = v6.canonical(rec).decode("ascii")
        old = lake.weeks()[0]["payload_sha256"]
        new = hashlib.sha256(text_.encode("ascii")).hexdigest()
        lake.weeks()[0].update(payload=text_, payload_sha256=new)
        for r in lake.tables[x.TABLES[1]]:
            r["payload_sha256"] = new if r["payload_sha256"] == old else r["payload_sha256"]
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: f"lost (not_the_same_again:{why})"}
    if why == "label_rows_sha256" and "record" not in what:                                  # and nothing else of the record moved
        again = x.lists_of(shelf(), REG, PROTO, {**lake.read_weeks(None, TUESDAY, F, F, False)["formations"][0]}, before["reading"])
        assert [k for k in before if k != "code" and json.loads(v6.canonical(again[k])) != before[k]] == ["label_rows_sha256"]


def test_r11_the_clarification_is_the_approved_text_of_this_registry_and_is_enforced(lake, monkeypatch, tmp_path):
    doc = json.loads(x.CLARIFICATION.read_text(encoding="utf-8"))
    assert hashlib.sha256(x.CLARIFICATION.read_bytes()).hexdigest() == x.CLARIFICATION_SHA256 and x.clarification() == doc
    assert (doc["id"], doc["version"], doc["adopted"]["ruled"]) == ("selection-arms-clarification-1", "1.0.0", "2027-01-02") and doc["digest"]["terms_sha256"] == v6.digest(doc["terms"])
    # pinned to the registry as it is, which is not edited: the file that the operating registry freezes is byte for byte the approved one
    operating = ROOT / "config" / "operating_registry_v1.json"
    parents = json.loads(operating.read_text(encoding="utf-8"))["parents"]
    assert doc["pins"]["selection_registry"] == {"path": "config/selection_arms_v1.json", "version": REG["version"], "sha256": x.REGISTRY_SHA256} and parents["config/selection_arms_v1.json"] == x.REGISTRY_SHA256
    assert doc["pins"]["operating_registry"] == {"path": "config/operating_registry_v1.json", "sha256": hashlib.sha256(operating.read_bytes()).hexdigest(), "parents": len(parents)} and len(parents) == 36
    assert all(hashlib.sha256((ROOT / path).read_bytes()).hexdigest() == sha for path, sha in parents.items())             # every frozen parent, this script not among them
    assert "scripts/selection_arms.py" not in parents and "config/selection_arms_clarification_v1.json" not in parents
    # from the first week of the confirmation, and what it says of the two runs that stopped and of the captures that they found
    assert doc["effective"] == {**doc["effective"], "formation": REG["samples"]["confirmation"]["first"], "entry_session": ENTRY} and REG["samples"]["confirmation"]["weeks"] == 52
    assert [r["run_id"] for r in doc["occasion"]["runs"]] == ["53184401594", "53241257818"] and all(r["recorder"] == "1.1.2" for r in doc["occasion"]["runs"])
    assert doc["occasion"]["stopped_with"] == "Contradiction: " + WRONG and doc["occasion"]["open_week"] == {"formation": F, "entry": ENTRY}
    assert "1 January 2027 at 03:43 UTC" in doc["occasion"]["observed"] and "2 January 2027 at 03:17 UTC" in doc["occasion"]["observed"] and "4 January" not in doc["occasion"]["observed"]
    assert {"formation", "records", "outcomes", "order"} <= set(doc["disclosure"]) and {"experiment", "files", "operating"} <= set(doc["unchanged"])
    # its terms are the engine's own words and the registry's own lines
    hold, after = doc["terms"]["hold"], doc["terms"]["after_the_hold"]
    assert (hold["investability_status"], hold["recommendation"], hold["final_action"]) == ("WATCHLIST", "HOLD", "WATCH")
    from core import market_condition as mc
    day, row = dt.date(2026, 12, 31), {**WORDS, "asset_class": "EQUITY"}
    proves = lambda sentence, days=("2026-12-31",): x.hold_of({**row, "block_reason": hold["reason"]["starts"] + sentence}, doc["terms"], days)  # noqa: E731
    assert hold["reason"]["starts"] + mc.describe("us", "weak", {"k": 1.0, "vs50": -1.2}, day) == HELD and hold["reason"]["reading"] == mc.MARKETS["us"][1].split(" (")[0]
    assert hold["reason"]["market"] == mc.MARKET_NAMES["us"] and len(hold["reason"]["states"]) == 4 and len(x.hold_sentences(doc["terms"])) == 4 + 1 + 3 + 3 + 1
    # rulings 208 (P1-2) and 209: only what a series of closes can make the engine say of the US market. Closes are drawn, the engine's own metrics() gives the
    # figures, classify() names the state and describe() writes the sentence, as read() has it: every such sentence proves a hold. No state is asked for by name,
    # and no figure is drawn by itself - a figure by itself need not be one that closes can give beside the others.
    limits = mc.limits(1.0)
    assert limits == {"r1": -2.0, "r5": -3.0, "dd": -8.0, "vol20": 25.0} and mc.metrics([100.0] * 60, 20.0, "us")["k"] == 1.0

    def says(closes, vix=None):
        m = mc.metrics(closes, vix, "us")
        return mc.classify(m), mc.describe("us", mc.classify(m), m, day), m

    dice, walked, both = random.Random(209), {}, 0
    for _ in range(6000):
        sigma, drift = dice.choice([0.002, 0.006, 0.012, 0.025]), dice.choice([-0.004, -0.001, 0.0, 0.002])
        closes = [100.0]
        for _step in range(dice.randint(49, 259)):
            closes.append(max(0.01, closes[-1] * (1 + dice.gauss(drift, sigma))))
        tail = dice.choice([[], [], [dice.uniform(-0.019, 0.0) for _ in range(dice.randint(1, 12))], [dice.uniform(-0.06, 0.01) for _ in range(4)] + [dice.uniform(-0.019, 0.005)]])
        for change in tail:                                                                  # a slide that is no crash day, or four rough days and a quiet one
            closes.append(closes[-1] * (1 + change))
        label, sentence, m = says(closes, dice.choice([None, None, round(dice.uniform(10, 40), 2)]))
        assert m["k"] == 1.0 and m["dd"] <= min(0, m["r1"], m["r5"], m["vs50"]), m             # nothing stands above the highest of the last 250 closes
        walked[label] = walked.get(label, 0) + 1
        if label != "calm":
            assert proves(sentence) is True, (m, sentence)
            assert proves(sentence, ("2026-12-30",)) is False and proves(sentence.upper()) is False
        if label == "weak":
            assert -8.0 < m["dd"] <= m["vs50"] < 0 and -m["vs50"] < 7.55
        both += label == "drawdown" and sentence.count("%") == 2
    assert set(walked) == {"crash_day", "drawdown", "stress", "weak", "calm"} and min(walked.values()) > 100 and both > 100, (walked, both)
    # the lines themselves, each reached by closes. At the 250-close high for a year, then:
    flat, slide = [100.0] * 250, lambda total, n=5: [100.0 * (1 + total / 100.0) ** (i / n) for i in range(1, n + 1)]  # noqa: E731
    for closes, vix, label, figures in (
            (flat + [98.0], None, "crash_day", "S&P 500 fund -2.0% on the day"),
            (flat + [98.01], None, "weak", "S&P 500 fund 2.0% under its 50-close average"),                  # just short of a crash day
            (flat + slide(-3.0), None, "drawdown", "S&P 500 fund -3.0% over 5 closes"),
            (flat + slide(-2.99), None, "weak", "S&P 500 fund 2.8% under its 50-close average"),             # just short of a drawdown
            (flat + slide(-7.99), None, "drawdown", "S&P 500 fund -8.0% over 5 closes"),            # ruling 209: the five-close figure alone, at its most
            (flat + slide(-8.0), None, "drawdown", "S&P 500 fund -8.0% over 5 closes, S&P 500 fund 8.0% under its 250-close high"),
            (flat + slide(-9.0), None, "drawdown", "S&P 500 fund -9.0% over 5 closes, S&P 500 fund 9.0% under its 250-close high"),
            (flat + slide(-12.0, 10), None, "drawdown", "S&P 500 fund -6.2% over 5 closes, S&P 500 fund 12.0% under its 250-close high"),   # a fall that began before the five closes
            (flat + slide(-10.0, 8) + [90.0] * 5, None, "drawdown", "S&P 500 fund 10.0% under its 250-close high"),
            (flat + [60.0, 60.0, 60.0, 60.0, 59.0], None, "drawdown", "S&P 500 fund -41.0% over 5 closes, S&P 500 fund 41.0% under its 250-close high"),
            (flat, 25.0, "stress", "VIX 25.0"), (flat, 24.99, "calm", None),
            (flat + [100.0, 125.0] + [125.0] * 6, 31.5, "stress", "VIX 31.5, S&P 500 fund 20-close volatility 88.7%"),
            (flat + [100.0, 125.0] + [125.0] * 6, None, "stress", "S&P 500 fund 20-close volatility 88.7%"),
            (flat + [99.98], None, "weak", "S&P 500 fund 0.0% under its 50-close average"),
            (flat + WEAKEST, None, "weak", "S&P 500 fund 7.5% under its 50-close average")):        # ruling 209: the most that a weak market can show
        state, sentence, m = says(closes, vix)
        assert state == label and (figures is None or sentence == f"the US market {mc_words[label]} as of 2026-12-31 ({figures})"), (label, sentence, m)
        assert proves(sentence) is (label != "calm"), sentence
    m = says(flat + WEAKEST)[2]
    assert (m["r1"], m["r5"], m["dd"], m["vol20"], m["vs50"]) == (-1.9802, -2.9796, -7.98, 24.9711, -7.5028)       # just inside every line that a weak market does not meet
    # the bounds are the engine's own lines for the US market, and classify() turns on them
    states = hold["reason"]["states"]
    texts = {state: [[part["text"] for part in way] for way in ways] for state, ways in states.items()}
    assert texts == {"on a crash day": [["{reading} {signed}% on the day"]],
                     "in a drawdown": [["{reading} {signed}% over 5 closes"], ["{reading} {plain}% under its 250-close high"], ["{reading} {signed}% over 5 closes", "{reading} {plain}% under its 250-close high"]],
                     "under stress": [["VIX {plain}"], ["{reading} 20-close volatility {plain}%"], ["VIX {plain}", "{reading} 20-close volatility {plain}%"]],
                     "weak": [["{reading} {plain}% under its 50-close average"]]}
    source = inspect.getsource(mc.describe)                                                 # the engine's own formats, in its own order
    for written in ('"%s %+.1f%% on the day"', '"%s %+.1f%% over 5 closes"', '"%s %.1f%% under its 250-close high"', '"VIX %.1f"', '"%s 20-close volatility %.1f%%"', '"%s %.1f%% under its 50-close average"'):
        assert written in source
    assert source.index('"%s %+.1f%% over 5 closes"') < source.index('"%s %.1f%% under its 250-close high"') and source.index('"VIX %.1f"') < source.index('"%s 20-close volatility %.1f%%"')
    assert all(set(part) <= {"text", "at_least", "at_most", "at_least_the_fall_of_part"} for ways in states.values() for way in ways for part in way)
    (day_fall,), (five_alone,), (high_alone,), (five, high) = states["on a crash day"][0], *states["in a drawdown"]
    assert (day_fall["at_least"], day_fall["at_most"]) == (-100.0, limits["r1"]) and (five_alone["at_least"], five_alone["at_most"]) == (limits["dd"], limits["r5"])
    assert (high_alone["at_least"], high_alone["at_most"]) == (-limits["dd"], 100.0) and (five["at_least"], five["at_most"]) == (-100.0, limits["r5"])
    assert high == {**high_alone, "at_least_the_fall_of_part": 0} and "at_least_the_fall_of_part" not in {**day_fall, **five_alone, **high_alone, **five}
    assert [[part.get("at_least") for part in way] for way in states["under stress"]] == [[25.0], [limits["vol20"]], [25.0, limits["vol20"]]]
    assert all("at_most" not in part for way in states["under stress"] for part in way)
    assert states["weak"] == [[{"text": "{reading} {plain}% under its 50-close average", "at_least": 0.0, "at_most": 7.5}]]
    assert mc.classify({"k": 1.0, "r1": -2.0}) == "crash_day" and mc.classify({"k": 1.0, "r1": -1.9999}) == "calm"
    assert mc.classify({"k": 1.0, "r5": -3.0}) == mc.classify({"k": 1.0, "dd": -8.0}) == "drawdown"
    assert mc.classify({"k": 1.0, "r5": -2.9999, "dd": -7.9999, "vs50": -7.5}) == "weak" and mc.classify({"k": 1.0, "vs50": -0.0001}) == "weak"
    assert mc.classify({"k": 1.0, "vix": 25.0}) == mc.classify({"k": 1.0, "vol20": 25.0}) == "stress"
    assert mc.classify({"k": 1.0, "vix": 24.99, "vol20": 24.9999, "vs50": 0.0}) == "calm"
    for state in states:                                                                     # the sentence without a figure stays
        assert proves(f"the US market {state} as of 2026-12-31") is True, state
    for sentence in (*FIGURES.values(), "under stress as of 2026-12-31 (S&P 500 fund 20-close volatility 24.9%)", "under stress as of 2026-12-31 (VIX 24.9, S&P 500 fund 20-close volatility 40.0%)",
                     "in a drawdown as of 2026-12-31 (S&P 500 fund -2.9% over 5 closes)", "in a drawdown as of 2026-12-31 (S&P 500 fund 100.1% under its 250-close high)",
                     "in a drawdown as of 2026-12-31 (S&P 500 fund -8.1% over 5 closes)", "in a drawdown as of 2026-12-31 (S&P 500 fund -9.1% over 5 closes, S&P 500 fund 9.0% under its 250-close high)",
                     "in a drawdown as of 2026-12-31 (S&P 500 fund -2.9% over 5 closes, S&P 500 fund 9.0% under its 250-close high)",
                     "in a drawdown as of 2026-12-31 (S&P 500 fund -5.0% over 5 closes, S&P 500 fund 7.9% under its 250-close high)",
                     "on a crash day as of 2026-12-31 (S&P 500 fund -100.1% on the day)", "on a crash day as of 2026-12-31 (S&P 500 fund 3.1% on the day)",
                     "on a crash day as of 2026-12-31 (S&P 500 fund +3.1% on the day)", "on a crash day as of 2026-12-31 (S&P 500 fund -2.0% on the day, VIX 30.0)",
                     "in a drawdown as of 2026-12-31 (S&P 500 fund 8.0% under its 250-close high, S&P 500 fund -3.0% over 5 closes)", "weak as of 2026-12-31 (S&P 500 fund -0.0% under its 50-close average)",
                     "weak as of 2026-12-31 (S&P 500 fund 7.9% under its 50-close average)", "weak as of 2026-12-31 (S&P 500 fund 8.0% under its 50-close average)",
                     "weak as of 2026-12-31 (S&P 500 fund 07.5% under its 50-close average)", "under stress as of 2026-12-31 (VIX 025.0)", "weak as of 2026-12-31 (S&P 500 fund .5% under its 50-close average)",
                     "in a drawdown as of 2026-12-31 (S&P 500 fund -03.0% over 5 closes)", "on a crash day as of 2026-12-31 (S&P 500 fund -2.0% on the day )", "weak as of 2026-12-31 (S&P 500 fund 1.2% under its 50-close average)\n"):
        assert proves("the US market " + sentence) is False, sentence
    assert x.figures_fit([], []) and not x.figures_fit(states["weak"][0], []) and not x.figures_fit([], [1.0])
    assert proves(mc.describe("sa", "weak", {"k": 1.0, "vs50": -1.2}, day)) is False and proves(mc.describe("us", "weak", {"k": 1.0, "vs50": -1.2}, None)) is False
    assert proves(mc.describe("us", "calm", {"k": 1.0}, day)) is False
    assert x.hold_of({**row, "block_reason": "Selection gate: risk 41 >= 40"}, doc["terms"], ["2026-12-31"]) is None and x.hold_of({**row, "block_reason": None}, doc["terms"], []) is None
    engine = (ROOT / "core" / "data_engine_v2.py").read_text(encoding="utf-8")
    assert 'reason = "Market on hold: %s" % _mh[2]' in engine and 'up = round((tgt / price - 1.0) * 100.0, 4)' in engine and after["selection"]["places"] == 4
    assert engine.index("[MARKET-HOLD] (see WHY v5.161.0): no new buy") < engine.index("[SELECTION] (see WHY v5.161.0): a share is INVESTABLE only") < engine.index("(WP-2b): settle-unresolved cap. Tag-driven")
    assert all(f'"{i}"' in engine for i in after["selection"]["not_for_industries"]) and len(after["selection"]["not_for_industries"]) == 7
    tokens = re.search(r"_MARKET_HOLD_EXEMPT_TOKENS: Tuple\[str, \.\.\.\] = \(\s*([^)]*)\)", engine).group(1)
    assert hold["not_for_asset_classes"] == re.findall(r'"([^"]+)"', tokens) and len(hold["not_for_asset_classes"]) == 10
    # ruling 208, P1-1: the selection tier has kinds of asset of its own that it is not asked of, beside the fund industries
    funds = re.search(r"_GATE_FUNDAMENTALS_EXEMPT_TOKENS: Tuple\[str, \.\.\.\] = \(\s*([^)]*)\)", engine).group(1)
    assert '_SELECTION_EXEMPT_TOKENS: Tuple[str, ...] = _GATE_FUNDAMENTALS_EXEMPT_TOKENS + ("crypto", "future")' in engine
    assert after["selection"]["not_for_asset_classes"] == [*re.findall(r'"([^"]+)"', funds), "crypto", "future"] and len(after["selection"]["not_for_asset_classes"]) == 12
    assert "return not (any(tok in asset_class for tok in _SELECTION_EXEMPT_TOKENS)" in engine and "or industry in _GATE_FUNDAMENTALS_EXEMPT_INDUSTRIES)" in engine
    held_fund = {**WORDS, "asset_class": "ETF", "industry": "Asset Management", "target_price": "62.5"}
    shares = {k: None for k in x.FIELDS} | {"current_price": 50.0, "target_upside_pct": 25.0, "risk_score": 41.0}
    assert x.after_the_hold(held_fund, shares, RULE, doc["terms"]) == (True, []) and x.after_the_hold({**held_fund, "asset_class": "EQUITY"}, shares, RULE, doc["terms"]) == (False, ["risk_at_or_over"])
    assert x.after_the_hold({**held_fund, "warnings": "a; settle_unresolved:enforce:2:overall"}, shares, RULE, doc["terms"]) == (False, ["score_unresolved"])       # asked of every row
    assert '_F7_UNRESOLVED_TAG: str = "settle_unresolved"' in engine and after["score_unresolved"]["warning_starts"] == "settle_unresolved:"
    # a text that is not the approved one stops; so does one of another registry, and one whose terms are not those that it names
    other = tmp_path / "c.json"
    for change, why in ((lambda d: d["terms"]["hold"].update(final_action="INVEST"), "not the approved one"), (lambda d: d["pins"]["selection_registry"].update(sha256="0" * 64), "of another registry"),
                        (lambda d: d["terms"]["after_the_hold"]["selection"].update(places=2), "not the ones that it names")):
        new = json.loads(json.dumps(doc))
        change(new)
        other.write_text(json.dumps(new), encoding="utf-8")
        with monkeypatch.context() as m:
            if why != "not the approved one":                                                # its own digest is pinned, and it still stops
                m.setattr(x, "CLARIFICATION_SHA256", hashlib.sha256(other.read_bytes()).hexdigest())
            with pytest.raises(x.Stop, match=why):
                x.clarification(other)
    # the recorder reads its terms from the text, and stops when the text is not there for it
    a_held_week(lake)
    lake.reading()
    narrow = json.loads(json.dumps(doc))
    del narrow["terms"]["hold"]["reason"]["states"]["weak"]
    monkeypatch.setattr(x, "clarification", lambda: narrow)
    with pytest.raises(x.Contradiction, match=UNPROVEN):                                     # "weak" is no longer a state that it names
        look(lake, SUNDAY)
    monkeypatch.setattr(x, "clarification", lambda: {**doc, "effective": {**doc["effective"], "formation": "2027-01-08"}})
    with pytest.raises(x.Stop, match="does not begin with the confirmation's first week"):
        look(lake, SUNDAY)
    monkeypatch.setattr(x, "clarification", lambda: (_ for _ in ()).throw(x.Stop("the clarification of the label check is not the approved one")))
    with pytest.raises(x.Stop, match="not the approved one"):
        look(lake, SUNDAY)
    assert x.TABLES[0] not in lake.tables


def test_r11_the_days_that_a_hold_may_be_as_of():
    """Rulings 206 (P1-2) and 208 (P2): from the session before the formation to the last session whose close, at that day's own hour, was not after the capture."""
    assert x.hold_days(F, "2026-12-31T20:59:59.999999Z") == ["2026-12-30"] and x.hold_days(F, "2026-12-31T21:00:00.000000Z") == ["2026-12-30", "2026-12-31"]
    assert x.hold_days(F, "2027-01-01T03:43:00.000000Z") == x.hold_days(F, "2027-01-03T23:59:59.999999Z") == ["2026-12-30", "2026-12-31"]
    assert x.hold_days(F, "2027-01-04T03:30:00.000000Z") == x.hold_days(F, "2027-01-04T20:59:59.999999Z") == ["2026-12-30", "2026-12-31"]       # the entry's own day is not over
    assert x.hold_days(F, "2027-01-04T21:00:00.000000Z") == ["2026-12-30", "2026-12-31", "2027-01-04"]
    assert x.hold_days("2027-01-08", "2027-01-09T03:30:00.000000Z") == ["2027-01-07", "2027-01-08"]
    assert x.hold_days(pr.FIRST_FORMATION, "2026-10-31T03:30:00Z") == [pr.FIRST_FORMATION]
    # a half day closes at 13:00 New York: the Friday after Thanksgiving 2027 (the 48th week of the confirmation) and Christmas Eve 2026
    cal = pr._calendar(dt.datetime(2027, 11, 26, 19, tzinfo=UTC))[0]
    assert cal.close_at("2027-11-26") == dt.datetime(2027, 11, 26, 18, tzinfo=UTC) and cal.close_at("2027-11-24") == dt.datetime(2027, 11, 24, 21, tzinfo=UTC)
    assert x.hold_days("2027-11-26", "2027-11-26T17:59:59.999999Z") == ["2027-11-24"]        # right before the early close
    assert x.hold_days("2027-11-26", "2027-11-26T18:00:00.000000Z") == x.hold_days("2027-11-26", "2027-11-26T19:00:00.000000Z") == ["2027-11-24", "2027-11-26"]       # at it, and after it
    assert x.hold_days("2027-11-26", "2027-11-29T03:30:00.000000Z") == ["2027-11-24", "2027-11-26"]
    assert x.hold_days("2026-12-24", "2026-12-24T17:59:59.999999Z") == ["2026-12-23"] and x.hold_days("2026-12-24", "2026-12-24T18:00:00.000000Z") == ["2026-12-23", "2026-12-24"]
    assert [e for f, e in pr._calendar(dt.datetime(2027, 11, 26, 19, tzinfo=UTC))[3] if f == "2027-11-26"] == ["2027-11-29"]


def test_r11_the_digest_of_the_rows_binds_each_rows_words_to_its_figures():
    """Ruling 206, P1-4: the words of one copy given to another move it; whole rows in another order do not."""
    rows = [{"formation": F, "source_page": "Global_Markets", "symbol": "kd1.us", "asset_class": "EQUITY", "risk_score": "28", **WORDS, "target_price": "62.5"},
            {"formation": F, "source_page": "Global_Markets", "symbol": "KD1.US", "asset_class": "EQUITY", "risk_score": "35", **WORDS, "warnings": "provider_single", "target_price": "62.5"},
            {"formation": F, "source_page": "Market_Leaders", "symbol": "KD1.US", "target_price": None}]
    caps = {**PAGES, **ML}
    first = x.label_rows_digest(rows, caps)
    assert set(first) == {F} and re.fullmatch(r"[0-9a-f]{64}", first[F]) and x.label_rows_digest(rows[::-1], caps) == first
    assert x.label_rows_digest([{**rows[0], "symbol": "KD1.US", "target_price": "62.50", "risk_score": "28.0"}, *rows[1:]], caps) == first       # a name and a number have one form
    swapped = [{**rows[0], "warnings": rows[1]["warnings"]}, {**rows[1], "warnings": rows[0]["warnings"]}, rows[2]]
    assert x.label_rows_digest(swapped, caps) != first and x.rows_digest(swapped) == x.rows_digest(rows)                 # the figures' own digest does not see it
    whole = [{**swapped[0], "risk_score": "35"}, {**swapped[1], "risk_score": "28"}, rows[2]]
    assert x.label_rows_digest(whole, caps) == first                                         # the two rows whole, in the other order
    assert x.label_rows_digest([*rows, rows[1]], caps) != first and x.label_rows_digest([rows[0], rows[2]], caps) != first           # as often as a row is there
    for k in (*x.LABEL_FIELDS, "target_price", "risk_score", "asset_class", "sector"):
        assert x.label_rows_digest([{**rows[0], k: "62.6" if k in ("target_price", "risk_score") else str(rows[0].get(k)) + " "}, *rows[1:]], caps) != first, k
    assert x.label_rows_digest(rows, {**caps, "Global_Markets": {**PAGES["Global_Markets"], "captured_at": "2027-01-03T02:21:52.547924Z"}}) != first      # the page's capture is in it
    assert x.rows_digest([{**r, **dict.fromkeys(x.FIELDS)} for r in rows]) == x.rows_digest([{**r, **dict.fromkeys(x.FIELDS), "block_reason": "other"} for r in rows])   # and the figures' digest holds no word
    assert not set(x.LABEL_FIELDS) & set(x.FIELDS) and "target_price" not in x.FIELDS and len(x.ROWS_SHA256) == 8


@pytest.mark.parametrize("monday", ["still on hold", "the hold is over"])
def test_r11_the_first_week_from_a_held_capture_to_its_verdict(archive, monday):
    """The order of the first week itself, with the paper ledger's own code: it had begun before the close; the capture after the close is on
    market hold; the first record is a stage, and Monday's capture before the open takes its place, held or not."""
    the_year_turns(archive)
    lake = archive.lake
    a_held_week(lake)
    unlabelled = lambda: archive.labels.__setitem__(slice(None), [r for r in archive.labels if r["captured_at"] < "2027-01-03"])  # noqa: E731
    unlabelled()                                                                             # the page labels no name on Sunday's capture
    assert look(lake, SUNDAY) == "recorded"
    first = the_record(lake)
    assert first["reference"] == [] and (first["label_check"]["labelled"], first["label_check"]["by_the_rule"], first["label_check"]["on_hold"]) == (0, 65, 75)
    archive.page("2027-01-04T01:58:06.312789Z", "2027-01-04T02:10:00.000000Z")               # the ledger will take this one
    if monday == "still on hold":
        unlabelled()
        lake.said = {s: {**w, "block_reason": HELD.replace("1.2%", "1.4%")} for s, w in lake.said.items()}
    else:
        lake.said, lake.labels = {}, None
    assert look(lake, OPEN - hours(12)) == "recorded"
    last = the_record(lake)
    assert last["captures"]["Global_Markets"]["captured_at"][:10] == "2027-01-04" and last["label_rows_sha256"] != first["label_rows_sha256"] and last["labels_sha256"] != first["labels_sha256"]
    assert last["matched"] == first["matched"] and last["floor"] == first["floor"] and last["clarification"] == first["clarification"]           # the arms do not know of the hold
    assert (last["reference"] == []) is (monday == "still on hold") and last["label_check"]["labelled"] == (0 if monday == "still on hold" else 65)
    assert archive.ledger(OPEN + hours(3)) == 0
    week = pr.read_weeks(shelf(), TUESDAY, F, F, False)["formations"][0]
    assert (week["recorded"], week["origin"], week["status"], week["flags"], len(week["names"])) == (True, "forward", "final", [], 0 if monday == "still on hold" else 65)
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: "kept (the same)"}
    assert [json.loads(r["payload"])["captures"]["Global_Markets"]["captured_at"][:10] for r in lake.weeks()] == ["2027-01-03", "2027-01-04"]
