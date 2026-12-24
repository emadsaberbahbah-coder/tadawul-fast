import pytest
from tests.test_calendar_review_013bbe3c import (
    assess, _env, A, NEAR, FAR, BLOCKED, cal
)

B = "QQB.US"
AB = (A, B)
F = {"code": A, "report_date": FAR}
D = {"date": "2026-09-30"}


@pytest.mark.parametrize("part", [D, [D], [[D]], [dict(D, code=A)],
                                   [{"report_date": None}]])
@pytest.mark.parametrize("where", ["beside", "inside", "data"])
def test_keyed(assess, part, where):
    body = {"earnings": [F]}
    if where == "beside":
        body[A] = part
    elif where == "inside":
        body["earnings"] = [{**F, A: part}]
    else:
        body["data"] = {A: part}
    assert assess(A, (AB, cal.each({A: NEAR}), None),
                  (AB, cal.earnings(body), None)) == BLOCKED


@pytest.mark.parametrize("other", [B, "USB.US", "US.US", "USFD.US"])
@pytest.mark.parametrize("reverse", [False, True])
def test_exchange(assess, other, reverse):
    ns = (other, A) if reverse else (A, other)
    box = {"value": A, "exchange": "US", "name": "QQA Corp"}
    body = {"earnings": [dict(code=box, report_date=NEAR)]}
    assert assess(A, (ns, cal.earnings(body), None),
                  (ns, cal.each({}), None)) == BLOCKED


@pytest.mark.parametrize("box", [
    {A: {"exchange": "US"}},
    {"value": A, "next": dict(code=B, report_date=FAR)},
    {"value": A},
])
def test_box(assess, box):
    body = {"earnings": [dict(code=box, report_date=NEAR)]}
    assert assess(A, (AB, cal.earnings(body), None),
                  (AB, cal.each({}), None)) == BLOCKED


@pytest.mark.parametrize("box", [{B: {"code": A}}, [A, B]])
def test_two(box):
    body = {"earnings": [dict(code=box, report_date=NEAR)]}
    out = cal.cp._earnings_read(body, list(AB), cal.TODAY)
    assert all(v[0] == "malformed" and not v[2] for v in out.values()), out


@pytest.mark.parametrize("mode", [
    "control", "preamble", "blanks", "Next Earnings Notes", "Next Earnings Date"
])
@pytest.mark.parametrize("status", [200, 503])
def test_header(monkeypatch, mode, status):
    cal.as_the_workflow_asks(monkeypatch)
    first = cal.runs(monkeypatch, ((A,), dict(respond=cal.each({A: FAR}),
        day=cal.NINTH, today=cal.NINTH)))
    proof = cal.ran(first, (A,))
    page = [list(r) for r in first]
    page[1][1] = NEAR
    if mode == "preamble":
        page.insert(0, ["Symbol", "Comment"])
    elif mode == "blanks":
        page[:0] = [[] for _ in range(5)]
    elif mode != "control":
        page[0][3] = mode
    assert cal.dp.read_earnings(page)[A]["date"].isoformat() == NEAR
    code, grid, writes = cal.synced(monkeypatch,
        cal.earnings({"earnings": []}, status=status), main=(A,), held_=(),
        calendar=page, run_of=proof, day=cal.TODAY, today=cal.TODAY)
    if code == 2 and mode != "control":
        assert not writes
    else:
        assert code == 0 and cal.dp.read_earnings(grid)[A]["date"].isoformat() == NEAR


@pytest.mark.parametrize("count", [250, 251])
@pytest.mark.parametrize("rename", [False, True])
def test_capacity(monkeypatch, count, rename):
    cal.as_the_workflow_asks(monkeypatch)
    ns = ("QQA",) + tuple(f"QQ{i:03}" for i in range(1, count))
    first = cal.runs(monkeypatch, (ns, dict(respond=cal.each({}),
        today=cal.EIGHTH, day=cal.EIGHTH)))
    proof = cal.ran(first, ns)
    page = [list(r) for r in first]
    page[1][1] = NEAR
    if rename:
        page[2][0] = "FORECAST"
    code, grid, writes = cal.synced(monkeypatch, cal.each({}), main=(B,),
        held_=(), today=cal.NINTH, day=cal.NINTH, calendar=page, run_of=proof)
    if code == 2 and rename and count == 251:
        assert not writes
        return
    assert code == 0
    out = cal.runs(monkeypatch, ((A,), dict(respond=cal.earnings({}, status=503),
        yf=cal.Yahoo({"Earnings Date": [cal.D(2026, 12, 22)]}),
        calendar=grid, run_of=cal.ran(grid, (B,)), day=cal.TODAY, today=cal.TODAY)))
    assert cal.dp.read_earnings(out)[A]["date"].isoformat() == NEAR
