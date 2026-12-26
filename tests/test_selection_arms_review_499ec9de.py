import datetime as dt
import hashlib

import pytest

from tests import test_selection_arms_record as T
from tests.test_selection_arms_record import lake  # noqa: F401


@pytest.mark.parametrize("fault", ["good", "at", "after", "made", "job", "late", "late_hidden"])
def test_pass_readback(lake, monkeypatch, capsys, fault):
    T._both_readings(lake)
    lake.now = T.MONDAY_OPEN - dt.timedelta(seconds=100)
    io = T.shelf(True)
    load = lake.load
    before = T.pr._iso(T.MONDAY_OPEN - dt.timedelta(seconds=7))

    def write(s, p, d, loc, table, day, rows, *args, **kw):
        if table == T.x.PASSES:
            lake.ended = T.MONDAY_OPEN if fault.startswith("late") else T.pr._ts(before)
            if fault == "made":
                rows = [dict(rows[0], made_at=T.pr._iso(T.MONDAY_OPEN))]
        if table == io.commits and len(lake.weeks(io.commits)) == 2:
            if fault == "job":
                rows = [dict(rows[0], job_id="another-load")]
            if fault == "late_hidden":
                rows = [dict(rows[0], ended_at=before)]
        return load(s, p, d, loc, table, day, rows, *args, **kw)

    monkeypatch.setattr(T.asd, "load", write)
    readback = {"at": 100, "after": 101, "late": 101}.get(fault, 99)
    try:
        T.x.rehearse(io, T.REG, T.PROTO, T._clock(0, 90, readback, at=lake.now))
    except T.x.Stop:
        pass
    assert ("REHEARSAL PASSED" in capsys.readouterr().out) == (fault == "good")


@pytest.mark.parametrize("fault", ["good", "sha", "payload", "replaced", "conflicting", "gone"])
def test_pair(lake, monkeypatch, capsys, fault):
    T._both_readings(lake)
    io = T.shelf(True)
    read = io.rows
    reads = []

    def rows(table, f):
        out = read(table, f)
        if table == io.weeks and len(out) == 2 and len(lake.weeks(io.commits)) == 2:
            reads.append(1)
            if len(reads) < 2:
                return out
            if fault == "gone":
                return out[1:]
            if fault == "sha":
                out[0]["payload_sha256"] = "e" * 64
            if fault == "payload":
                out[0]["payload"] = out[1]["payload"]
            if fault == "replaced":
                out[0]["payload"] += " "
                out[0]["payload_sha256"] = hashlib.sha256(out[0]["payload"].encode()).hexdigest()
            if fault == "conflicting":
                out.append(dict(out[1], run=out[0]["run"]))
        return out

    monkeypatch.setattr(io, "rows", rows)
    try:
        T.x.rehearse(io, T.REG, T.PROTO, T._clock(0, 40, 41))
    except T.x.Stop:
        pass
    assert ("REHEARSAL PASSED" in capsys.readouterr().out) == (fault == "good")
