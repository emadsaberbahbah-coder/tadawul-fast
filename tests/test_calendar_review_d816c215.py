from tests.test_calendar_review_013bbe3c import (
    assess, _env, A, NEAR, FAR, REPORT, DISTANT, BLOCKED, cal
)
import json
import pytest


@pytest.mark.parametrize("suffix", ["IS", "LS", "TO", "L"])
@pytest.mark.parametrize("rev", [False, True])
def test_other_listing(assess, suffix, rev):
    f = "QQA." + suffix
    u = f + ".US"
    ns = (u, f) if rev else (f, u)

    before = cal.each({
        cal.cp.request_code(f): NEAR,
        u: FAR,
    })
    after = cal.each({
        cal.cp.request_code(f): {
            "code": u,
            "report_date": FAR,
        },
        u: FAR,
    })

    assert assess(
        f,
        (ns, before, None),
        (ns, after, None),
    ) == BLOCKED


@pytest.mark.parametrize("body", [
    '{"earnings":[{"code":"QQA.US","report_date":"2026-12-24","data":[{"code":"QQA.US","report_date":"2026-11-12"}],"data":[]}]}',
    '{"earnings":[{"code":"QQA.US","report_date":"2026-12-24","data":[],"data":[{"code":"QQA.US","report_date":"2026-11-12"}]}]}',
    json.dumps({
        "earnings": [dict(DISTANT, data=[REPORT])]
    }),
    json.dumps({
        "earnings": [
            {"code": "QQB.US", "report_date": REPORT}
        ]
    }),
    json.dumps({
        "earnings": [
            {"code": "QQB.US", "report_date": [REPORT]}
        ]
    }),
    json.dumps({
        "earnings": [
            {"code": "QQB.US", "data": REPORT}
        ]
    }),
], ids=[
    "duplicate1", "duplicate2", "ordinary",
    "boxed-object", "boxed-list", "as-data",
])
def test_near(assess, body):
    ns = (A, "QQB.US")
    assert assess(
        A,
        (ns, cal.each({A: FAR}), None),
        (ns, cal.raw(body), None),
    ) == BLOCKED


@pytest.mark.parametrize("body", [
    {"earnings": DISTANT, "data": [REPORT]},
    {"earnings": [DISTANT], "data": [REPORT]},
    {
        "earnings": {
            A: {
                "report_date": FAR,
                "next": {"report_date": NEAR},
            }
        }
    },
    {
        "earnings": {
            A: {
                "report_date": FAR,
                "next": REPORT,
            }
        }
    },
    {
        "earnings": [
            {"code": A, "report_date": [None] * 50 + [NEAR]}
        ]
    },
    {
        "earnings": [
            {"code": A, "report_date": [None] * 49 + [NEAR]}
        ]
    },
    {
        "earnings": [
            {"code": A, "report_date": [[[[[NEAR]]]]]}
        ]
    },
    {
        "earnings": [
            {"code": A, "report_date": [[[[NEAR]]]]}
        ]
    },
], ids=[
    "single", "list", "inherited", "explicit",
    "51st", "50th", "5-deep", "4-deep",
])
def test_next_day(assess, body):
    assert assess(
        A,
        ((A,), cal.earnings(body), None),
        ((A,), cal.each({}), None),
    ) == BLOCKED
