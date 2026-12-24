import pytest
from tests.test_calendar_review_013bbe3c import (
    A, NEAR, FAR, BLOCKED, assess, _env, cal
)

B = "QQB.US"
AB = (A, B)
DAY = "2026-11-09"
F = {"code": A, "report_date": FAR}
Q = "2026-09-30"


@pytest.mark.parametrize("like", [False, True])
@pytest.mark.parametrize("changed", [False, True])
@pytest.mark.parametrize("outage", [False, True])
def test_rollover(monkeypatch, like, changed, outage):
    cal.as_the_workflow_asks(monkeypatch)
    first = cal.runs(monkeypatch, ((A,), dict(respond=cal.each({A: FAR if like else DAY}),
                     day=cal.EIGHTH, today=cal.EIGHTH)))
    page = [r[:] for r in first]
    if like:
        page[0][1], page[1][1:3] = "Next Earnings", [DAY, 3 if changed else 0]
    else:
        page[1][1:3] = ["", 3 if changed else 1]
    reply = cal.earnings({}, status=503) if outage else cal.each({})
    yf = cal.Yahoo({"Earnings Date": ["2026-12-22"]}) if outage else None
    code, grid, writes = cal.synced(monkeypatch, reply, yf=yf, main=(A,), held_=(),
        calendar=page, run_of=cal.ran(first, (A,)), day=cal.NINTH, today=cal.NINTH)
    if changed:
        assert (code, writes) == (2, 0)
    else:
        assert (code, writes) == (0, 1) and grid[1][1] == DAY


@pytest.mark.parametrize("child", [{"report_date": FAR}, F, [F], {"next": F}])
@pytest.mark.parametrize("extra", [{}, {"ticker": "QQA"}, {"symbol": A}])
def test_only_key(assess, child, extra):
    entry = {"code": {A: child}, "report_date": NEAR, **extra}
    first = (AB, cal.earnings({"earnings": [entry]}), None)
    assert assess(A, first, (AB, cal.each({}), None)) == BLOCKED


@pytest.mark.parametrize("day", [Q, [Q], [[Q]], {"value": Q}])
def test_fiscal_values(assess, day):
    body = {"earnings": [F], "symbol": {"code": A, "date": day}}
    assert assess(A, (AB, cal.each({A: NEAR}), None),
                  (AB, cal.earnings(body), None)) == BLOCKED


@pytest.mark.parametrize("key", ["name", "companyName", "issuerName", "displayName", "legalName"])
def test_caption(assess, key):
    ns = ("JD.US", B)
    entry = {"code": {"code": ns[0], key: "JD.com"}, "report_date": NEAR}
    assert assess(ns[0], (ns, cal.earnings({"earnings": [entry]}), None),
                  (ns, cal.each({}), None)) == BLOCKED


@pytest.mark.parametrize("wipe", [(1,), (2,), (1, 2)])
def test_two_erasures(monkeypatch, wipe):
    cal.as_the_workflow_asks(monkeypatch)
    first = cal.runs(monkeypatch, (AB, dict(respond=cal.each({A: DAY, B: NEAR}),
                     day=cal.NINTH, today=cal.NINTH)))
    page = [r[:] for r in first]
    for i in wipe:
        page[i][1] = ""
    code, grid, writes = cal.synced(monkeypatch, cal.each({}), main=AB, held_=(),
        calendar=page, run_of=cal.ran(first, AB), day=cal.TODAY, today=cal.TODAY)
    assert (code, writes) == (0, 1)
    assert cal.dp.read_earnings(grid)[B]["date"].isoformat() == NEAR
