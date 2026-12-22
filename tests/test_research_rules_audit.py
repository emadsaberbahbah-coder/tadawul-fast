"""scripts/research_rules_audit.py 1.0.0 - members, issuers, inputs and gates together, on invented companies."""
import datetime as dt
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "tests")]

import research_rules_audit as x  # noqa: E402
import research_rules_facts as rf  # noqa: E402
import research_rules_gates as rg  # noqa: E402
import research_rules_identity as rid  # noqa: E402
import research_rules_load as rl  # noqa: E402
from test_research_rules_gates import FULL, company  # noqa: E402
from test_research_rules_identity import form  # noqa: E402

D = dt.date
CAL = [d for d in (D(2011, 1, 3) + dt.timedelta(days=n) for n in range(1200)) if d.weekday() < 5]


def test_a1_who_leaves_and_when():
    to = lambda n: list(range(n))  # noqa: E731
    assert x.ends_of(to(len(CAL)), CAL) == [] and x.ends_of(to(len(CAL) - 9), CAL) == []     # nine sessions without a bar are no end
    assert x.ends_of(to(300), CAL) == [x.End(CAL[309], True, "bars")]                        # the tenth
    n = len(CAL) - 40
    assert x.ends_of(to(n), CAL) == [x.End(CAL[n + 9], False, "bars")]                       # its 63 sessions are not over
    assert x.ends_of(to(300) + list(range(362, len(CAL))), CAL) == []                        # 62 without one, and it goes on
    assert x.ends_of(to(300) + list(range(363, len(CAL))), CAL) == [x.End(CAL[309], True, "bars")]
    # a Form 25 that takes effect after the last bar gives the day, and proves the end before the 63 sessions are over
    assert x.ends_of(to(300), CAL, [CAL[304]]) == [x.End(CAL[304], True, "form25")] and x.ends_of(to(n), CAL, [CAL[n + 2]]) == [x.End(CAL[n + 2], True, "form25")]
    assert x.ends_of(to(300), CAL, [CAL[200], CAL[380]])[0].by == "bars" and x.ends_of(to(len(CAL)), CAL, [CAL[200]]) == []        # an exchange left, and trading went on


def test_a2_the_group_of_a_member():
    e = [x.End(D(2012, 6, 29), True, "bars")]
    assert [x.group_of(e, f) for f in (D(2011, 6, 28), D(2011, 6, 29), D(2012, 6, 28), D(2012, 6, 29))] == ["stays", "exits", "exits", "stays"]
    assert x.group_of([e[0]._replace(holds=False)], D(2012, 1, 31)) == "censored" and x.group_of([], D(2012, 1, 31)) == "stays" and x.year_after(D(2012, 2, 29)) == D(2013, 2, 28)
    assert x.group_of([x.End(D(2012, 3, 1), True, "bars"), x.End(D(2012, 6, 1), False, "bars")], D(2012, 1, 31)) == "exits"


def test_a3_a_foreign_filer():
    at = D(2012, 6, 29)
    assert x.foreign([(D(2012, 4, 2), "20-F")], at) and x.foreign([(D(2012, 4, 2), "40-F/A")], at) and not x.foreign([(D(2012, 7, 2), "20-F")], at) and not x.foreign([], at)
    assert not x.foreign([(D(2012, 4, 2), "20-F"), (D(2012, 5, 2), "10-K")], at) and not x.foreign([(D(2011, 6, 1), "10-K"), (D(2012, 4, 2), "20-F")], at)
    assert x.foreign([(D(2011, 5, 1), "10-K"), (D(2012, 4, 2), "20-F")], at)                  # its last 10-K is 425 days old


def world(**k):
    got, _counts = rid.originals([form(1, D(2012, 1, 10)), form(2, D(2012, 5, 10))])
    return x.World(**{"forms": rid.Forms(got), "issuers": {1: company()}, "since": lambda code, f: D(2011, 1, 3) if code == "ZQA.US" else None, "outside": {}, "titles": {}, **k})


A = rl.Security("s1", "ZQA.US", D(2005, 1, 3), D(2020, 1, 2), ())
AT = D(2012, 6, 29)


def test_a4_one_member():
    p = x.place(world(), A, AT, FULL)
    assert (p.word, p.cik, p.filing, p.sic) == ("proven", 1, True, 3674) and set(p.out.values()) == {None} and all(rg.complete(p.states, r) for r in rg.RULES)
    # without an issuer it stays in the denominator, and has its bars alone
    for w, s in ((world(since=lambda c, f: None), A), (world(since=lambda c, f: D(2012, 7, 2)), A), (world(since=lambda c, f: D(2012, 2, 1)), A), (world(), A._replace(code="ZQB.US"))):
        q = x.place(w, s, AT, FULL)
        assert (q.word, q.cik, q.filing) == ("unverified", None, False) and set(q.out.values()) == {None}
        assert q.states["closes_37"] == rf.VALUE and q.states["b1_closes"] == rf.VALUE and {v for n, v in q.states.items() if "closes" not in n} == {rf.MISSING}
    assert x.place(world(issuers={}), A, AT, FULL)[:4] == ("proven", False, 1, False)         # proven, and it has filed no report
    assert set(x.place(world(titles={1: [(D(2012, 3, 1), ("American Depositary Shares",))]}), A, AT, FULL).out.values()) == {"depositary"}
    assert x.place(world(titles={1: [(D(2012, 7, 2), ("American Depositary Shares",))]}), A, AT, FULL).out["Y1"] is None
    assert set(x.place(world(outside={1: [(D(2012, 4, 2), "20-F")]}), A, AT, FULL).out.values()) == {"foreign"}


def test_a4_who_has_the_symbol_at_a_formation():
    """ChatGPT, 22 Dec 2026, on b65d70bc: a suspension of ten sessions gave the symbol, and with it a proven issuer, to the other code."""
    f, k = D(2012, 6, 29), CAL.index(D(2012, 6, 29))
    at = lambda day, **seen: (lambda get: [get(c, day) for c in ("ZQA.US", "ZQA_OLD.US")])(x.holders({f"{c}.US": days for c, days in seen.items()}, CAL))  # noqa: E731
    since = lambda **seen: at(f, **seen)  # noqa: E731
    assert since(ZQA=CAL) == [CAL[0], None]
    assert since(ZQA=CAL, ZQA_OLD=CAL[: k - 9]) == [None, None] == since(ZQA=CAL, ZQA_OLD=CAL[: k - 300])                     # they were there together: silence hands nothing over
    assert since(ZQA=CAL, ZQA_OLD=CAL) == [None, None] and since(ZQA=CAL[k + 1:], ZQA_OLD=CAL) == [None, CAL[0]]              # the other one has not begun
    assert since(ZQA=CAL, ZQA_OLD=CAL[: k - 9] + CAL[k + 5:]) == since(ZQA=CAL, ZQA_OLD=CAL[: k - 9])                          # what trades later changes nothing
    assert since(ZQA=CAL[101:], ZQA_OLD=CAL[:101]) == [CAL[101], None] and since(ZQA=CAL[100:], ZQA_OLD=CAL[:101]) == [None, None]      # one after the other; one day together
    assert since(ZQA=CAL, ZQA_OLD=CAL[k + 1:]) == [CAL[0], None] and at(CAL[k + 1], ZQA=CAL, ZQA_OLD=CAL[k + 1:]) == [None, None]       # an overlap seen later touches no earlier formation
    halted = CAL[: k - 9] + CAL[k + 1:]                                                      # no bar in the ten sessions to 29 June, back on 2 July
    for day in (CAL[k - 1], f, CAL[k + 1]):
        assert at(day, ZQA=halted, ZQA_OLD=CAL) == [None, None]


def test_a5_the_months_and_their_counts():
    table = [tuple(r) for r in json.loads((ROOT / "config" / "sic_sectors_v1.json").read_text(encoding="utf-8"))["rows"]]
    assert x.sector_of(3674, table) == "Information Technology" and x.sector_of(None, table) is None and x.sector_of(9999, table) is None
    good, bad = x.place(world(), A, AT, FULL), x.place(world(since=lambda c, f: None), A, AT, FULL)
    sids = [f"s{n}" for n in range(60)]
    places = {AT: {s: good if n % 4 else bad for n, s in enumerate(sids)}}                     # three of four have everything
    group = {(AT, s): "exits" if n < 20 else "stays" for n, s in enumerate(sids)}
    members = {(AT, u): sids for u in x.UNIVERSES}
    got = x.judged(places, members, group, table, [AT])
    assert {m[AT].word for u in got.values() for m in u.values()} == {"pass"} and got["Y1"]["WIDE"][AT].exits == (20, 15) and got["Y1"]["MAIN"][AT].stays == (40, 30)
    assert x.summary(got, [AT])["starts"]["Y3"] == AT and x.summary(got, [AT])["common"]["all"] == {"start": AT, "months": 1, "enough": False}
    count = x.month_counts(places[AT], sids, {s: group[AT, s] for s in sids})
    assert (count["members"], count["issuers"], count["filing_in_force"], count["groups"]) == (60, {"proven": 45, "unverified": 15}, 45, {"stays": 40, "exits": 20, "censored": 0})
    assert count["inputs"]["assets"] == {"missing": 15, "value": 45} and count["complete"]["Y4"] == {"stays": [40, 30], "exits": [20, 15]} and count["excluded"]["Y1"] == {}
    assert count["lost_by_field"]["Y4"]["assets"] == {"alone": 0, "among_others": 15} and "s1" not in json.dumps(count)
