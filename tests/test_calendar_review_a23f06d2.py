import pytest
from tests.test_calendar_review_013bbe3c import (
    A, NEAR, FAR, BLOCKED, CLEARED, assess, _env, cal
)

B = "QQB.US"
AB = (A, B)
F = {"code": A, "report_date": FAR}
D = {"code": A, "date": "2026-09-30"}
CHILD = {"code": B, "report_date": FAR}


@pytest.mark.parametrize("header", ["Next Earnings Date", "next earnings date", "Next Earnings"])
@pytest.mark.parametrize("status", [200, 503])
def test_count_ground(monkeypatch, header, status):
    cal.as_the_workflow_asks(monkeypatch)
    original = cal.runs(monkeypatch, ((A,), dict(respond=cal.each({A: FAR}),
                        day=cal.NINTH, today=cal.NINTH)))
    proof = cal.ran(original, (A,))
    page = [list(r) for r in original]
    page[0][1], page[1][1:3] = header, [NEAR, 2]
    row = cal.dp.read_earnings(page)[A]
    assert cal.dp.earnings_evidence(row, cal.TODAY, 7, {"complete": False},
                                    cal.NOW)["state"] == "BLOCK"
    code, grid, writes = cal.synced(monkeypatch,
        cal.earnings({"earnings": []}, status=status), main=(A,), held_=(),
        calendar=page, run_of=proof, day=cal.TODAY, today=cal.TODAY)
    if code == 2 and header != "Next Earnings Date":
        assert not writes
        return
    seen, kind = cal.cut_reads(grid, monkeypatch, names=(A,))
    assert code == 0 and seen[A]["earn"] == "BLOCK" and kind[A] != "PICK"


@pytest.mark.parametrize("key", ["symbol", "data"])
@pytest.mark.parametrize("extra,want", [
    (D, BLOCKED),
    ({"value": A, "reports": [D]}, BLOCKED),
    ({A: [{"date": "2026-09-30"}]}, BLOCKED),
    (dict(D, report_date=None), BLOCKED),
    ({"value": A, "exchange": "US"}, CLEARED),
])
def test_fiscal_box(assess, key, extra, want):
    reply = cal.earnings({"earnings": [F], key: extra})
    assert assess(A, (AB, cal.each({A: NEAR}), None), (AB, reply, None)) == want


@pytest.mark.parametrize("extra", [
    {"next": CHILD}, {B: CHILD}, {B: [CHILD]}, {"next": {B: [CHILD]}}
])
def test_child_key(assess, extra):
    box = {"value": A, **extra}
    reply = cal.earnings({"earnings": [{"code": box, "report_date": NEAR}]})
    assert assess(A, (AB, reply, None), (AB, cal.each({}), None)) == BLOCKED


@pytest.mark.parametrize("meta", [
    {"name": "JD.com"}, {"name": "JD.com Inc."},
    {"exchange": "U.S"}, {"exchange": "U.S."}, {"exchange": "US"}
])
def test_description(assess, meta):
    name = "JD.US"
    ns = (name, B)
    box = {"code": name, **meta}
    reply = cal.earnings({"earnings": [{"code": box, "report_date": NEAR}]})
    assert assess(name, (ns, reply, None), (ns, cal.each({}), None)) == BLOCKED


@pytest.mark.parametrize("limit", [400, 49000])
def test_bare_room(monkeypatch, limit):
    cal.as_the_workflow_asks(monkeypatch)
    monkeypatch.setattr(cal.pp, "RECORD_MAX", limit)
    code, _, writes = cal.synced(monkeypatch, cal.each({}), main=("QQA",),
                                 held_=(), day=cal.TODAY, today=cal.TODAY)
    assert (code, writes) == ((2, 0) if limit == 400 else (0, 1))
