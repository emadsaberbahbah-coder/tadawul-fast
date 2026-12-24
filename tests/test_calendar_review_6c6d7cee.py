from tests.test_calendar_review_013bbe3c import (
    assess, _env, A, NEAR, FAR, BLOCKED, cal
)
import pytest

B = "QQB.US"
AB = (A, B)
N = {"report_date": NEAR}
EMPTY = (AB, cal.each({}), None)


@pytest.mark.parametrize("suffix", ["IS", "LS", "TO", "L"])
@pytest.mark.parametrize("rev", [False, True])
def test_class_alias(assess, suffix, rev):
    f = "QQA." + suffix
    d = "QQA-" + suffix + ".US"
    ns = (d, f) if rev else (f, d)
    c = cal.cp.request_code(f)
    first = cal.each({c: NEAR, d: FAR})
    second = cal.each({c: dict(code=f + ".US", report_date=FAR), d: FAR})
    assert assess(f, (ns, first, None), (ns, second, None)) == BLOCKED


@pytest.mark.parametrize("field", ["earnings", "Earnings", "data"])
def test_root(assess, field):
    body = {"code": A, field: [N]}
    assert assess(A, (AB, cal.earnings(body), None), EMPTY) == BLOCKED


@pytest.mark.parametrize("extra", [
    {}, {"code": None}, {"ticker": ""}, {"ticker": "-"},
    {"ticker": "#N/A"}, {"ticker": "QQA"}, {"code": A}
])
def test_child(assess, extra):
    outer = dict(code=A, report_date=FAR, next={**N, **extra})
    body = {"earnings": [outer]}
    assert assess(A, (AB, cal.earnings(body), None), EMPTY) == BLOCKED


@pytest.mark.parametrize("x,y", [(A, B), (B, A)])
def test_unresolved_parent(x, y):
    body = {"earnings": [dict(code=x, ticker=y, next=N)]}
    ans = cal.cp._earnings_read(body, list(AB), cal.TODAY)
    assert all(v[0] == "malformed" and not v[2] for v in ans.values()), ans


@pytest.mark.parametrize("box", [{"code": A, "date": NEAR}, {A: {"date": NEAR}}])
def test_fiscal(box):
    body = {"earnings": [dict(code=B, report_date=box)]}
    ans = cal.cp._earnings_read(body, list(AB), cal.TODAY)
    assert all(v[0] == "malformed" and not v[2] for v in ans.values()), ans


@pytest.mark.parametrize("box", [
    {"code": A, "date": NEAR}, {A: {"date": NEAR}},
    {"code": A, "report_date": None}, {"code": A, "report_date": NEAR}
])
def test_keep_prior(assess, box):
    body = {"earnings": [dict(code=B, report_date=box),
                         dict(code=A, report_date=FAR)]}
    assert assess(A, (AB, cal.each({A: NEAR}), None),
                  (AB, cal.earnings(body), None)) == BLOCKED


@pytest.mark.parametrize("old", ["QQA", "QQA-B", "QQA.US", "QQA-B.US"])
@pytest.mark.parametrize("absent", [False, True])
def test_unchanged_name(old, absent, monkeypatch):
    cal.as_the_workflow_asks(monkeypatch)
    us = old if "." in old else old + ".US"
    first = cal.runs(monkeypatch, ((old,), dict(respond=cal.each({}), today=cal.EIGHTH, day=cal.EIGHTH)))
    proof = cal.ran(first, (old,))
    page = [list(r) for r in first]
    page[1][1] = NEAR
    out = cal.runs(monkeypatch,
        ((B,) if absent else (us,), dict(respond=cal.each({}), today=cal.NINTH,
            day=cal.NINTH, calendar=page, run_of=proof)),
        ((us,), dict(respond=cal.earnings({}, status=503),
            yf=cal.Yahoo({"Earnings Date": [cal.D(2026, 12, 22)]}),
            today=cal.TODAY, day=cal.TODAY)))
    assert {r[0]: r[1] for r in out[1:] if r and r[0]}[us] == NEAR


@pytest.mark.parametrize("day", ["11/13/2026", "2026-11-13 00:00:00", "2026-11-13"])
@pytest.mark.parametrize("status", [200, 503])
def test_prior_cell(day, status, monkeypatch):
    cal.as_the_workflow_asks(monkeypatch)
    first = cal.runs(monkeypatch, ((A,), dict(respond=cal.each({A: FAR}), today=cal.NINTH, day=cal.NINTH)))
    proof = cal.ran(first, (A,))
    page = [list(r) for r in first]
    page[1][1] = day
    rec = cal.dp.read_earnings(page)[A]
    assert rec["date"].isoformat() == "2026-11-13"
    out = cal.runs(monkeypatch, ((A,), dict(respond=cal.earnings({"earnings": []}, status=status),
        today=cal.TODAY, day=cal.TODAY, calendar=page, run_of=proof)))
    assert out[1][1] == "2026-11-13"
