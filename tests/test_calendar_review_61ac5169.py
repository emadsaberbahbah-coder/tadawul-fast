import pytest
from tests.test_calendar_review_013bbe3c import (
    A, NEAR, FAR, BLOCKED, CLEARED, assess, _env, cal
)

B = "QQB.US"
AB = (A, B)
Q = "2026-09-30"
FREE = ("UNKNOWN", "PICK", "BUY")
F = {"code": A, "report_date": FAR}
G = {"code": B, "report_date": FAR}


@pytest.mark.parametrize("width", [7, 8, 9, 10])
@pytest.mark.parametrize("count", [False, True])
@pytest.mark.parametrize("outage", [False, True])
def test_prior_width(monkeypatch, width, count, outage):
    cal.as_the_workflow_asks(monkeypatch)
    monkeypatch.setenv("TFB_CAL_LAST_REPORT", "off")
    first = cal.runs(monkeypatch, ((A,), dict(
        respond=cal.each({}), day=cal.NINTH, today=cal.NINTH)))
    page = [r + [""] * (width - len(r)) for r in first]
    j = 2 if count else 1
    for row in page:
        row[-1], row[j] = row[j], row[-1]
    page[1][-1] = 2 if count else NEAR
    init = cal.CalBook.__init__

    def narrow(self, *args, **kw):
        init(self, *args, **kw)
        ws = self.tabs["Calendar_Events"]
        ws.col_count = width
        ws.get = lambda q: [r[:ord(q[3]) - 64] for r in ws.values]
        ws.resize = lambda cols: setattr(ws, "col_count", cols)

    monkeypatch.setattr(cal.CalBook, "__init__", narrow)
    monkeypatch.setenv("TFB_CAL_LAST_REPORT", "on")
    monkeypatch.setattr(cal.cp, "fetch_last_earnings_sync", lambda *a: {})
    reply = cal.earnings({}, status=503) if outage else cal.each({})
    yf = cal.Yahoo({"Earnings Date": ["2026-12-22"]}) if outage else None
    code, grid, writes = cal.synced(monkeypatch, reply, yf=yf, main=(A,), held_=(),
        calendar=page, run_of=cal.ran(first, (A,)), day=cal.TODAY, today=cal.TODAY)
    if count:
        assert (code, writes) == (2, 0)
    else:
        assert (code, writes, grid[1][1]) == (0, 1, NEAR)


@pytest.mark.parametrize("parent", [None, A, B])
@pytest.mark.parametrize("ticker", [False, True])
def test_local_identity(assess, parent, ticker):
    entry = {"code": {A: F}, "report_date": NEAR}
    if ticker:
        entry["ticker"] = "QQA"
    body = {"earnings": [entry]}
    if parent:
        body["code"] = parent
    assert assess(A, (AB, cal.earnings(body), None), (AB, cal.each({}), None)) == BLOCKED


@pytest.mark.parametrize("c", [B, {"value": B}, {B: G}, {B: [G]}])
def test_fiscal_owner(assess, c):
    body = {"earnings": [{"code": A, "report_date": {"code": c, "date": NEAR}}]}
    assert assess(A, (AB, cal.earnings(body), None), (AB, cal.each({}), None)) == FREE


@pytest.mark.parametrize("box,want", [
    ([A, Q], BLOCKED), ([[A, Q]], BLOCKED), ([{"code": A}, Q], BLOCKED),
    ({"code": A, "date": [Q]}, BLOCKED), ([A], CLEARED), ([{"code": A}], CLEARED)
])
def test_outer_list(assess, box, want):
    body = {"earnings": [F], "symbol": box}
    assert assess(A, (AB, cal.each({A: NEAR}), None), (AB, cal.earnings(body), None)) == want


@pytest.mark.parametrize("box", [[A, Q], [[A, Q]], [A], {"code": A, "date": [Q]}])
def test_list_owner(assess, box):
    body = {"earnings": [{"code": box, "report_date": NEAR}]}
    assert assess(A, (AB, cal.earnings(body), None), (AB, cal.each({}), None)) == BLOCKED
