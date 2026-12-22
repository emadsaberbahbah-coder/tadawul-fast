"""tests/test_selection_arms_record.py - selection_arms 1.1.0 --record, --reconcile and --rehearse, and
selection_arms_capture 1.0.0: the week's lists written before its entry open, and the reading they rest on (22 Dec 2026).

Offline, with invented names: BigQuery is a set of lists in memory. What is checked: a week is written once for each state
of the evidence, read back, and there before the open by the database's own word (R1); both orders in which the evidence
can arrive, retries, empty weeks and missed deadlines (R2); what a record binds (R3); the verdict against the paper ledger
(R4); the rehearsal (R5); the weekly reading by score v6's own reader (R6); the workflows and the pins (R7)."""
from __future__ import annotations

import datetime as dt
import hashlib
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
from test_score_v6_capture import Clock, FakeSource, world  # noqa: E402
from test_selection_arms import PROTO, REG, RULE, market, raw  # noqa: E402

UTC = dt.timezone.utc
F, ENTRY, OPEN = "2026-12-31", "2027-01-04", dt.datetime(2027, 1, 4, 14, 30, tzinfo=UTC)
FRIDAY, SATURDAY, SUNDAY = (dt.datetime(2027, 1, d, h, 0, tzinfo=UTC) for d, h in ((1, 5), (2, 13), (3, 6)))
V6ID, SAID = "v6-20270102T104500Z-0a1b2c3d", "sa-20270102T131700Z-0a1b2c3d"
PAGES = {"Global_Markets": {"captured_at": "2027-01-03T02:21:52.547923Z"}}
hours = lambda n: dt.timedelta(hours=n)  # noqa: E731


def text(rows):
    """As BigQuery answers: text, and None for what is missing."""
    return [{k: None if v is None else ("true" if v is True else "false" if v is False else str(v)) for k, v in r.items()} for r in rows]


class Lake:
    """BigQuery, and the paper ledger as read_weeks() hands it over."""

    def __init__(self, names):
        self.names, self.tables, self.asked, self.now, self.late, self.ended = names, {}, [], SUNDAY, None, None
        self.week = {"captures": PAGES, "digest": "d" * 64, "flags": [], "recorded": False, "eligible": None, "status": None, "origin": "forward"}
        self.roa = {s: random.Random(s).uniform(-0.05, 0.2) for s in names}
        self.numbers = {s: "%010d" % (1000 + i) for i, s in enumerate(names)}

    # a reading of the inputs, score v6's own or the weekly one
    def reading(self, capture=V6ID, finished="2027-01-02T11:20:00Z", where=x.SOURCES[0], price_date=F, manifest=None, **over):
        recs = {s: {"close": n["current_price"], "industry": n["industry"], "sector": n["sector"], "roa": self.roa[s], "roe": self.roa[s] * 9, "revenue_ttm": 1e9,
                    "operating_margin": n["operating_margin_pct"] / 100, "book_value_ps": 5.0, "issuer_number": self.numbers[s]} for s, n in self.names.items()}
        digest = v6.records_digest([{**r, "capture_id": capture} for r in recs.values()])
        m = {"capture_id": capture, "complete": True, "reason": None, "price_date": price_date, "counts": {"listed": 3240, "read": 3240},
             **({"scorer": {"records_digest": digest}} if where == x.SOURCES[0] else {"scorer": None, "records_digest": digest}), **(manifest or {})}
        text_ = v6.canonical(m).decode("ascii")
        row = {"capture_id": capture, "mode": "dry_run", "complete": True, "reason": None, "price_date": price_date, "finished_at": finished,
               "manifest": text_, "manifest_sha256": hashlib.sha256(text_.encode()).hexdigest(), **over}
        self.tables.setdefault(where[0], []).append(row)
        self.tables.setdefault(where[1], []).extend({"capture_id": capture, "symbol": s, "record": json.dumps(r)} for s, r in recs.items())

    def read_weeks(self, io, now, first, last, returns):
        assert returns is False and first == last
        names = [(s, "GM") for s, n in sorted(self.names.items()) if x.labelled(n, RULE)]
        status = self.week["status"] or ("provisional" if now < OPEN else "final")
        return {"formations": [{"formation": first, "entry": ENTRY, "exit": "2027-02-01", "names": names, **self.week, "status": status}]}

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
            return text([{k: r[k] for k in ("names_table", "capture_id", "finished_at", "manifest_sha256", "manifest")} for r in got])
        capture = re.search(r"\.(\w+)` WHERE capture_id = '([^']+)'", sql)
        if capture:
            return text([r for r in self.tables[capture.group(1)] if r["capture_id"] == capture.group(2) and r["record"] is not None])
        week = re.search(r"SELECT \* FROM `p\.d\.(\w+)` WHERE formation = DATE '([\d-]+)'", sql)
        if week:
            return text([{k: v for k, v in r.items() if k != "_loaded"} for r in self.tables[week.group(1)] if r["formation"] == week.group(2)])
        assert "v_universe" in sql, sql[:90]
        return raw(re.search(r"DATE '([\d-]+)' AS formation", sql).group(1), self.names)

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
    lake.week["captures"] = {"Global_Markets": {"captured_at": "2027-01-04T01:59:00.000000Z"}}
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
    lake.week["recorded"] = True
    assert x.reconcile(shelf(), REG, PROTO, lambda: OPEN + hours(20)) == {F: "lost (not_proven_before_the_open)"}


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
    lake.tables[x.SOURCES[0][0]][0]["finished_at"] = "2027-01-04T12:29:59.999999Z"
    assert look(lake, OPEN - dt.timedelta(minutes=30)) == "recorded"


@pytest.mark.parametrize("over", [{"complete": False}, {"mode": "reserved"}, {"price_date": "2026-12-30"}, {"manifest": {"reason": "limited to 60 names"}},
                                  {"manifest": {"counts": {"listed": 3240, "read": 3239}}}, {"manifest": {"counts": {"listed": 2999, "read": 2999}}},
                                  {"manifest": {"price_date": "2026-12-30"}}, {"manifest": {"complete": False}}, {"manifest": {"capture_id": SAID}}])
def test_r2_what_is_no_reading_of_the_week(lake, over):
    lake.reading(**over)
    assert "no complete reading" in look(lake, SUNDAY) and lake.weeks() == []


def test_r2_a_limited_reading_gives_way_to_the_first_whole_one(lake):
    """ChatGPT on 3382bc12: score v6's collector returns complete for a dry run that was limited to some names."""
    lake.reading("v6-20270101T104500Z-0a1b2c3d", "2027-01-01T11:20:00Z", manifest={"counts": {"listed": 3240, "read": 60}, "reason": "limited to 60 names"})
    lake.reading()
    assert look(lake, SUNDAY) == "recorded" and json.loads(lake.weeks()[0]["payload"])["reading"]["capture_id"] == V6ID


@pytest.mark.parametrize("what,said", [("manifest", "its own digest"), ("records", "not those of its manifest")])
def test_r2_a_reading_that_is_not_what_it_says_stops(lake, what, said):
    lake.reading()
    if what == "manifest":
        lake.tables["v6_capture_attempts"][0]["manifest"] += " "
    else:
        r = lake.tables["v6_capture_names"][7]
        r["record"] = r["record"].replace('"roa": ', '"roa": 1')
    with pytest.raises(x.Stop, match=said):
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
    assert rec["captures"] == {"Global_Markets": "2027-01-03T02:21:52.547923Z"} and rec["labels_sha256"] == "d" * 64 and rec["eligible"] == pr.eligible_pin(list(lake.names))
    assert rec["rows_sha256"] == x.rows_digest(raw(F, lake.names))[F] and rec["registry_sha256"] == x.REGISTRY_SHA256 and rec["protocol_sha256"] == PROTO["_sha256"]
    assert rec["code"] == {n: hashlib.sha256((ROOT / "scripts" / n).read_bytes()).hexdigest() for n in x.CODE}
    names = {s: {**n, "issuer": v6.issuer_key(lake.numbers[s])} for s, n in lake.names.items()}
    inputs = {s: (lake.roa[s], lake.roa[s] * 9 if n["bank"] else n["operating_margin_pct"] / 100) for s, n in names.items()}
    want = x.formation(names, inputs, REG, PROTO, numbered_only=True)
    assert rec["matched"] == want["matched"] and rec["floor"] == want["floor"] and rec["reference"] == want["reference"]                  # v6's own inputs
    assert rec["peers_sha256"] == v6.digest(want["peers"]) and rec["issuers_sha256"] == x.issuer_map([{"symbol": s, "issuer_number": n} for s, n in lake.numbers.items()])[1]
    assert set(rec["chosen"]) == {s for kind in ("matched", "floor") for v in rec[kind].values() for s in v} | set(rec["reference"])


def test_r3_names_without_a_number_or_with_another_kind_stay_out(lake):
    lake.reading()
    look(lake, SUNDAY)
    first = json.loads(lake.weeks()[0]["payload"])["matched"]["B0"][0]
    bank = next(s for s in lake.names if s.startswith("KB") and s != first)
    lake.tables.pop("v6_capture_names"), lake.tables.pop("v6_capture_attempts")
    page, lake.names = lake.names, {**lake.names, bank: {**lake.names[bank], "industry": "Asset Management"}}      # a bank for the page, none for the provider: no input
    lake.numbers[first] = None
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
    ("the ledger took another capture", "other_captures"), ("other labels", "other_labels"), ("other names", "other_names"), ("no frozen names", "other_names"),
    ("rewritten", "capture_rewritten"), ("changed", "capture_changed"), ("no capture", "no_capture"), ("a restated row", "not_the_same_again:rows_sha256"),
    ("the ledger began too late", "ledger_not_prospective"), ("no record", "no_record")])
def test_r4_a_disagreement_loses_the_week_for_good(lake, what, why):
    if what != "no record":
        lake.reading()
        look(lake, SUNDAY)
    fixed(lake)
    before = json.loads(json.dumps(lake.week))
    if what == "the ledger took another capture":
        lake.week["captures"] = {"Global_Markets": {"captured_at": "2027-01-04T01:59:00.000000Z"}}
    elif what == "other labels":
        lake.week["digest"] = "e" * 64
    elif what == "other names":
        lake.week["eligible"] = {**pr.eligible_pin([*lake.names, "KX1.US"]), "run": "pr-1"}
    elif what == "no frozen names":
        lake.week["eligible"] = None
    elif what in ("rewritten", "changed"):
        lake.week["flags"] = ["capture_late", "capture_" + what]
    elif what == "no capture":
        lake.week["status"] = "no_capture"
    elif what == "a restated row":
        lake.names["KB5.US"]["pb"] = 1.23                                                    # after the open, a figure that moves no label
    elif what == "the ledger began too late":
        lake.week["origin"] = "replay"                                                       # it was first recorded after this week's close
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY) == {F: f"lost ({why})"}
    lake.week = before                                                                       # the disagreement goes away; the verdict does not
    assert x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY + hours(24)) == {} and [r["verdict"] for r in lake.weeks(x.TABLES[2])] == ["lost"]


def test_r4_an_input_that_is_restated_after_the_open_stops(lake):
    lake.reading()
    look(lake, SUNDAY)
    fixed(lake)
    r = lake.tables["v6_capture_names"][7]
    r["record"] = r["record"].replace('"roa": ', '"roa": 1')
    with pytest.raises(x.Stop, match="not those of its manifest"):
        x.reconcile(shelf(), REG, PROTO, lambda: TUESDAY)
    assert x.TABLES[2] not in lake.tables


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


# R5
def test_r5_the_rehearsal_has_its_own_tables_and_runs_twice(lake, capsys):
    now = dt.datetime(2026, 12, 27, 14, tzinfo=UTC)
    lake.now = now
    lake.reading(price_date="2026-12-24", finished="2026-12-26T11:00:00Z")
    lake.week.update(status="provisional", origin="replay")
    assert x.record(shelf(), REG, PROTO, lambda: now) == "no week is open for a record"       # before the confirmation only a rehearsal records
    for _n in range(2):
        assert x.rehearse(shelf(True), REG, PROTO, lambda: now) is True and len(lake.weeks(x.REHEARSAL[0])) == 1
    assert "second pass unchanged" in capsys.readouterr().out and not set(x.TABLES) & set(lake.tables)
    fixed(lake)
    lake.week.update(status="final")
    assert x.reconcile(shelf(True), REG, PROTO, lambda: dt.datetime(2026, 12, 29, 9, tzinfo=UTC)) == {"2026-12-24": "kept (the same)"}
    assert len(lake.weeks(x.REHEARSAL[1])) == len(lake.weeks(x.REHEARSAL[2])) == 1 and not set(x.TABLES) & set(lake.tables)


def test_r5_a_rehearsal_that_names_a_real_table_stops(lake, monkeypatch):
    io = shelf(True)
    assert io.names == pr.REHEARSAL and shelf().names == pr.LIVE
    for t in (*x.TABLES, *x.SOURCES[1], *pr.LIVE):
        with pytest.raises(x.Stop, match="real table"):
            io.query(f"SELECT 1 FROM `p.d.{t}`")
    lake.reading(where=x.SOURCES[1])
    assert io.sources() == [] and shelf().sources() == [x.SOURCES[1]]
    monkeypatch.setattr(x, "record", lambda *a: "recorded")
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
        return sac.run(shelf(rehearsal), source, REG, v6.load_protocol(), clock or Clock(when), lambda *_a: budget, limit, sleep=lambda _s: None)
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
    found = x.first_whole(shelf().query(x.sql_readings("p", "d", shelf().sources(), F, "2027-01-04T12:30:00Z")), F)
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
    assert x.first_whole(shelf().query(x.sql_readings("p", "d", shelf().sources(), F, "2027-01-04T12:30:00Z")), F) is None
    if what == "failed names":
        assert provider.go(SATURDAY + hours(6)) == 0 and len(provider.tables[sac.TABLES[0]]) == 2


def test_r6_records_that_do_not_read_back_are_no_reading(provider, monkeypatch):
    the_patch(monkeypatch, provider)
    plain = provider.load
    monkeypatch.setattr(asd, "load", lambda *a, **k: plain(*a[:6], a[6][:-1] if a[4] == sac.TABLES[1] else a[6], *a[7:], **k))
    provider.listed.sort(key=lambda n: n["symbol"], reverse=True)                             # the last row carries a record
    with pytest.raises(x.Stop, match="read back whole"):
        provider.go(SATURDAY)
    assert provider.tables[sac.TABLES[0]] == []


def test_r6_the_rehearsal_reads_few_names_into_tables_of_its_own(provider, monkeypatch):
    the_patch(monkeypatch, provider)
    assert provider.go(dt.datetime(2027, 1, 2, 13, tzinfo=UTC), rehearsal=True, limit=20) == 0
    row = provider.tables[sac.REHEARSAL[0]][0]
    assert row["complete"] is False and row["reason"] == "limited to 20 names" and row["candidates"] == 20 and not set(sac.TABLES) & set(provider.tables)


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
    assert "_WRITE" not in flows["selection_arms.yml"] and "EODHD" not in flows["selection_arms_record.yml"]
    assert 'workflows: ["🗄️ BigQuery Archive", "🧪 Score v6 Capture", "🎯 Selection Arms Reading"]' in flows["selection_arms_record.yml"]
    for n, title in (("bq_archive.yml", "🗄️ BigQuery Archive"), ("score_v6_capture.yml", "🧪 Score v6 Capture"), ("selection_arms_capture.yml", "🎯 Selection Arms Reading")):
        assert f"\nname: {title}\n" in (ROOT / ".github" / "workflows" / n).read_text(encoding="utf-8")
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert f'("selection_arms_capture", "{sac.__version__}", "selection arms reading")' in pins
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_selection_arms_record.py \\") == 1


def test_r7_the_tables():
    assert len({*x.TABLES, *x.REHEARSAL, *sac.TABLES, *sac.REHEARSAL, *cap.TABLES, *pr.LIVE, *pr.REHEARSAL}) == 23
    assert all(spec[1] == "formation" and {"run", "formation", "made_at"} <= {f["name"] for f in spec[0] if f["mode"] == "REQUIRED"} for spec in x.SPECS)
    assert sac.TABLES[:2] == x.SOURCES[1] and [s[0] for s in sac.SPECS] == [cap.SCHEMA_ATTEMPTS, cap.SCHEMA_NAMES, cap.SCHEMA_RAW]
