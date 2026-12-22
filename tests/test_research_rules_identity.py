"""scripts/research_rules_identity.py 1.0.0 - R4 and R5 of study Y's registry on invented companies."""
import datetime as dt
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "scripts")]

import research_rules_identity as x  # noqa: E402

D = dt.date
DAYS = [d for d in (D(2011, 1, 3) + dt.timedelta(days=n) for n in range(1300)) if d.weekday() < 5]


def test_i1_symbols_codes_and_names():
    assert {x.symbol_of(s) for s in ("zq.b", "ZQ/B", "ZQ B", " zq-b ", "ZQ - B")} == {"ZQ-B"} and x.symbol_of("zqa") == "ZQA" and x.symbol_of(None) == ""
    assert x.symbol_of("ZQ AB") == "ZQAB"                                                  # a class mark is one letter
    assert (x.code_of("ZQ-B.US"), x.code_of("ZQA_old.US"), x.code_of("zqa_old1.US")) == ("ZQ-B", "ZQA", "ZQA")
    for n in ("Zq One, Inc.", "ZQ ONE INCORPORATED", "Zq One Holdings Corp", "ZQ ONE L.P.", "Zq One Holdings, Ltd."):
        assert x.name_of(n) == "ZQ ONE"
    assert x.name_of("Incyte Zq") == "INCYTE ZQ" and x.name_of("Company") == "COMPANY"
    for form in x.LEGAL:                                                                    # each of them whole, also the long ones that end like a short one
        assert x.name_of(f"Zq Alpha {form.title()}") == "ZQ ALPHA", form


def test_i1_a_symbol_is_proven_only_for_the_one_that_has_it_alone():
    """The provider writes a renamed company's whole history under its present symbol, over the years of the one that had it before.
    ChatGPT, 22 Dec 2026, on 25c5952f: only what had traded by the formation may decide, or a later bar changes an earlier match.
    On b65d70bc: ten sessions of silence hand no symbol over; after an overlap both stay unverified."""
    a, b, now, trading = D(2005, 1, 3), D(2012, 6, 29), D(2012, 7, 31), D(2012, 7, 18)
    claims = {"ZQA.US": (a, now), "ZQA_OLD.US": (a, b)}
    nobody = {"ZQA.US": None, "ZQA_OLD.US": None}
    assert x.sole_holder(claims, trading) == nobody == x.sole_holder({**claims, "ZQA_OLD.US": (a, D(2009, 1, 2))}, trading)       # they overlapped: the other's silence proves nothing
    assert x.sole_holder({**claims, "ZQA_OLD.US": (a, trading)}, trading) == nobody                                                # both trade
    assert x.sole_holder({"ZQA.US": (a, now)}, trading) == {"ZQA.US": a} and x.sole_holder({"ZQA.US": (a, b)}, trading) == {"ZQA.US": None}
    after = {"ZQA.US": (D(2012, 7, 10), now), "ZQA_OLD.US": (a, b)}                                                               # one after the other, never together
    assert x.sole_holder(after, trading) == {"ZQA.US": D(2012, 7, 10), "ZQA_OLD.US": None}
    assert x.sole_holder({**after, "ZQA.US": (b, now)}, trading) == nobody                                                         # one day together
    assert x.sole_holder({"ZQA.US": (a, b), "ZQA_OLD.US": (a, b)}, trading) == nobody
    three = {**after, "ZQA_OLD1.US": (a, D(2012, 7, 2))}
    assert x.sole_holder(three, trading)["ZQA.US"] == D(2012, 7, 10) and x.sole_holder({**three, "ZQA_OLD1.US": (a, D(2012, 7, 10))}, trading)["ZQA.US"] is None
    # forms of the first holder prove the second one's issuer no more
    forms = [form(n, D(2012, m, 10), cik=9) for n, m in ((1, 1), (2, 5))]
    assert ask(forms, start=a, at=now)[:2] == ("proven", 9) and ask(forms, start=x.sole_holder(after, trading)["ZQA.US"], at=now)[0] == "unverified"


def test_i2_a_filing_is_known_from_the_first_session_after_both_days():
    k = x.known_from(D(2012, 2, 28), "2012-02-28 17:31:00.0", DAYS)                        # a Tuesday, New York's own time
    assert k[:2] == (D(2012, 2, 29), D(2012, 2, 29)) and k.sure and k.first == k.last
    assert x.known_from(D(2012, 2, 29), "2012-02-28 21:00:00.0", DAYS).at == D(2012, 3, 1)  # accepted in the evening, dated the next day
    assert x.known_from(D(2012, 3, 2), "2012-03-02 09:00:00", DAYS).at == D(2012, 3, 5)     # a Friday
    # 00:06 with a Z: UTC, then it was 19:06 the evening before; or New York's own night
    k = x.known_from(D(2012, 2, 28), "2012-02-29T00:06:26.000Z", DAYS)
    a, b = (x.known_from(D(2012, 6, 4), f"2012-06-04 15:00:00.{f}", DAYS) for f in ("000", "100"))
    assert a.last < b.first and (b.first - a.last).microseconds == 100000                    # parts of a second count
    assert (k.early, k.at, k.sure) == (D(2012, 2, 29), D(2012, 3, 1), False) and k.last - k.first == dt.timedelta(hours=5)
    assert x.known_from(D(2012, 2, 28), "2012-02-28T21:40:11.000Z", DAYS).sure
    assert x.known_from(DAYS[-1], f"{DAYS[-1]} 09:00:00", DAYS).at is None
    with pytest.raises(ValueError):
        x.known_from(D(2012, 2, 28), "yesterday", DAYS)


def form(n, filed, symbol="ZQA", cik=1, kind="4", original=None, owners=(7,), accepted=None, **k):
    known = x.known_from(filed, accepted or f"{filed} 12:00:00", DAYS) if accepted != "none" else None
    return x.Form(f"a{n:03d}", kind, filed, original, cik, symbol, frozenset(owners), known)


def ask(forms, symbol="ZQA", start=D(2011, 1, 3), at=D(2012, 6, 29), **k):
    got, counts = x.originals(forms, **k)
    return x.Forms(got).verdict(symbol, start, at)


ONE, TWO = form(1, D(2012, 1, 10)), form(2, D(2012, 5, 10))


def test_i3_two_original_forms_of_different_days_prove_the_issuer():
    assert ask([ONE, TWO]) == ("proven", 1, 2, False)
    assert ask([ONE])[0] == "unverified" and ask([ONE, form(3, D(2012, 1, 10), owners=(8,))])[0] == "unverified"      # one day is one piece
    assert ask([ONE, TWO], start=D(2012, 2, 1))[0] == "unverified"                         # the first is of another episode of the symbol
    assert ask([ONE, TWO], at=D(2012, 5, 10))[0] == "unverified" and ask([ONE, TWO], at=D(2012, 5, 11))[0] == "proven"        # known the day after
    assert ask([ONE, TWO], at=D(2013, 6, 14))[0] == "proven" and ask([ONE, TWO], at=D(2013, 6, 17))[0] == "unverified"        # 400 and 403 days
    assert ask([form(0, D(2011, 2, 1)), TWO])[0] == "proven"                               # only the later one has to be recent
    assert ask([ONE, TWO._replace(known=None)])[0] == "unverified"                         # no acceptance time: no evidence


def test_i4_another_issuer_with_the_symbol_is_a_conflict_within_400_days():
    other = form(5, D(2012, 3, 1), cik=2)
    assert ask([ONE, TWO, other])[0] == "conflict"
    assert ask([ONE, TWO, other._replace(filed=D(2011, 5, 2), known=x.known_from(D(2011, 5, 2), "2011-05-02 12:00:00", DAYS))])[0] == "proven"
    assert ask([ONE, TWO, other], at=D(2012, 3, 1))[0] == "unverified"                     # neither is known yet
    later = form(6, D(2012, 7, 2), cik=2)
    assert ask([ONE, TWO, later]) == ask([ONE, TWO])                                       # nothing later touches it


def test_i5_an_amended_form_takes_the_place_of_its_original():
    fix = form(9, D(2012, 6, 1), symbol="ZQB", kind="4/A", original=D(2012, 5, 10))
    assert ask([ONE, TWO, fix])[0] == "unverified" and ask([ONE, TWO, fix], at=D(2012, 6, 1))[0] == "proven"          # from its own availability on
    assert ask([ONE, TWO, fix._replace(symbol="ZQA")]) == ("proven", 1, 2, False)                 # it is no third piece, and no second one either
    assert ask([ONE, fix._replace(symbol="ZQA", original=D(2012, 1, 10))])[0] == "unverified"
    # into being: the original had another symbol
    assert ask([ONE, TWO._replace(symbol="ZQB"), fix._replace(symbol="ZQA")]) == ("proven", 1, 2, False)
    # of the same day and kind there are two of that owner: none of them is evidence from then on
    twin = form(3, D(2012, 5, 10))
    assert ask([ONE, TWO, twin])[0] == "proven" and ask([ONE, TWO, twin, fix._replace(symbol="ZQA")])[0] == "unverified"
    assert ask([ONE, TWO, twin, fix._replace(symbol="ZQA")], at=D(2012, 6, 1))[0] == "proven"                                 # it was not known yet
    assert ask([ONE, TWO, twin._replace(owners=frozenset({8})), fix._replace(symbol="ZQA")])[0] == "proven"            # another owner's
    assert ask([ONE, TWO, twin._replace(form="3"), fix._replace(symbol="ZQA")])[0] == "proven"                         # another kind
    assert ask([ONE, TWO, twin._replace(owners=frozenset({"7x"})), fix._replace(symbol="ZQA")])[0] == "unverified"     # an owner nobody can read
    _got, counts = x.originals([ONE, TWO, fix._replace(original=None), fix._replace(adsh="a010", original=D(2012, 4, 1))])
    assert counts["amended_without_an_original"] == 2 and counts["amended"] == 2


def test_i5_what_only_may_be_a_match_takes_proof_away_and_never_gives_it():
    """ChatGPT, 22 Dec 2026: an original without a time, or an owner nobody can read, was proof by way of its amendment."""
    wrong = TWO._replace(symbol="ZQB")
    fix = form(9, D(2012, 6, 1), kind="4/A", original=D(2012, 5, 10))
    assert ask([ONE, wrong, fix])[0] == "proven"
    assert ask([ONE, wrong._replace(known=None), fix])[0] == "unverified" and ask([ONE, TWO._replace(known=None), fix])[0] == "unverified"
    for owners in ((), ("0007x",), (7, "0007x")):
        got = x.originals([ONE, wrong._replace(owners=frozenset(owners)), fix._replace(owners=frozenset(owners) - {7})])
        assert x.Forms(got[0]).verdict("ZQA", D(2011, 1, 3), D(2012, 6, 29))[0] == "unverified" and got[1]["amended_owner_not_known"] == 1
        assert ask([ONE, TWO, fix._replace(owners=frozenset(owners) - {7})])[0] == "unverified"                     # and it takes the word away
    # a second form of that day without a time may be the one that was meant
    assert ask([ONE, wrong, form(3, D(2012, 5, 10), accepted="none"), fix])[0] == "unverified"


def test_i6_an_unsure_clock_never_decides_which_amendment_is_the_later():
    a = form(8, D(2012, 6, 4), symbol="ZQB", kind="4/A", original=D(2012, 5, 10))
    b = form(9, D(2012, 6, 6), symbol="ZQA", kind="4/A", original=D(2012, 5, 10))
    assert ask([ONE, TWO, a, b]) == ("proven", 1, 2, False) and ask([ONE, TWO, a, b], at=D(2012, 6, 5))[0] == "unverified"    # the last word counts
    night = b._replace(filed=D(2012, 6, 4), known=x.known_from(D(2012, 6, 4), "2012-06-05T00:30:00.000Z", DAYS))
    assert not night.known.sure and ask([ONE, TWO, a, night])[0] == "proven"                # half past eight in the evening or half past midnight: later than noon
    a = a._replace(known=x.known_from(D(2012, 6, 4), "2012-06-04 22:00:00", DAYS))          # ten in the evening lies between the two
    assert ask([ONE, TWO, a, night])[0] == "unverified"
    _got, counts = x.originals([ONE, TWO, a, night])
    assert (counts["in_no_order"], counts["amended_applied"], counts["clock_not_sure"]) == (1, 2, 1)
    assert ask([ONE, TWO, a._replace(symbol="ZQA"), night]) == ("proven", 1, 2, False)            # both say the same: the order does not matter
    # the later reading stands, and the other one shows what depends on it
    edge = TWO._replace(filed=D(2012, 6, 28), known=x.known_from(D(2012, 6, 28), "2012-06-29T00:30:00.000Z", DAYS))
    assert ask([ONE, edge])[0] == "unverified" and ask([ONE, edge], late=False)[0] == "proven"


def test_i6_each_formation_has_its_own_evidence():
    """ChatGPT, 22 Dec 2026: a correction known on 6 June took a match away on 5 June, and the alphabet decided within one session."""
    says = lambda symbol, clock, n, day=4: form(n, D(2012, 6, day), symbol=symbol, kind="4/A", original=D(2012, 5, 10), accepted=f"2012-06-0{clock}")  # noqa: E731
    a, night = says("ZQA", "4 12:00:00", 8), says("ZQB", "5T00:30:00.000Z", 9)
    assert (a.known.at, night.known.early, night.known.at) == (D(2012, 6, 5), D(2012, 6, 5), D(2012, 6, 6))
    assert ask([ONE, TWO, a, night], at=D(2012, 6, 5)) == ask([ONE, TWO, a], at=D(2012, 6, 5)) == ("proven", 1, 2, False)
    assert ask([ONE, TWO, a, night], at=D(2012, 6, 6))[0] == "unverified"
    # two clocks that both may be five hours off, and one that is certainly the later all the same; or that may be the earlier
    b = says("ZQB", "4T14:00:00.000Z", 9)
    assert ask([ONE, TWO, a._replace(symbol="ZQB"), says("ZQA", "4T21:00:00.000Z", 7)])[0] == "proven" and ask([ONE, TWO, a, b])[0] == "unverified"
    # a later one that is clear settles what the two before it left open
    assert ask([ONE, TWO, a, b, says("ZQA", "8 09:00:00", 7, 8)])[0] == "proven" and ask([ONE, TWO, a, b, says("ZQB", "8 09:00:00", 7, 8)])[0] == "unverified"
    for other in ("AAA", "ZZZ"):                                                            # two in one session: the time decides, not the alphabet
        one, two = says(other, "4 12:00:00", 8), says("ZQA", "4 12:00:01", 7)
        assert ask([ONE, TWO, one, two])[0] == "proven" and ask([ONE, TWO, one._replace(known=two.known), two._replace(known=one.known)])[0] == "unverified"
        assert ask([ONE, TWO, one, two._replace(known=one.known)])[0] == "unverified"       # the same second
        same = form(3, D(2012, 5, 10), symbol=other, kind="4/A", original=D(2012, 5, 10), accepted="2012-05-10 15:00:00")
        assert ask([ONE, TWO, same])[0] == "unverified" == ask([ONE, TWO, same], at=D(2012, 5, 11))[0]                 # with its original in one session


def test_i6_an_original_that_is_not_known_yet_takes_no_word_away():
    """ChatGPT, 22 Dec 2026, on 8be57ea9: a form known in June changed the verdict of May."""
    wrong = form(2, D(2012, 5, 10), symbol="ZQB")
    fix = form(9, D(2012, 5, 21), kind="4/A", original=D(2012, 5, 10))
    twin = form(3, D(2012, 5, 10), accepted="2012-06-04 09:00:00")                          # of the same filing day, accepted later
    assert twin.known.at == D(2012, 6, 5)
    # the reviewer's own case: three forms around the end of May
    may = lambda n, clock, filed, symbol="ZQA", **k: form(n, filed, symbol, accepted=clock, **k)  # noqa: E731
    one, two = may(2, "2012-05-30T14:00:00.000Z", D(2012, 5, 30), "ZQB"), may(9, "2012-05-30T19:00:00.000Z", D(2012, 5, 30), kind="4/A", original=D(2012, 5, 30))
    late = may(3, "2012-05-31T00:30:00.000Z", D(2012, 5, 30))
    assert late.known.at == D(2012, 6, 1) and ask([ONE, one, two, late], at=D(2012, 5, 31)) == ask([ONE, one, two], at=D(2012, 5, 31)) == ("proven", 1, 2, False)
    assert ask([ONE, one, two, late], at=D(2012, 6, 1))[0] == "unverified"
    # ChatGPT, on 7ba332b2: a calendar that ends on 31 May has no session for the last one yet, and 31 May is the same
    ends = DAYS[: DAYS.index(D(2012, 5, 31)) + 1]
    cut = [f._replace(known=x.known_from(f.filed, c, ends)) for f, c in ((ONE, "2012-01-10 12:00:00"), (one, "2012-05-30T14:00:00.000Z"), (two, "2012-05-30T19:00:00.000Z"), (late, "2012-05-31T00:30:00.000Z"))]
    assert cut[-1].known.at is None and ask(cut, at=D(2012, 5, 31)) == ("proven", 1, 2, False) and ask([*cut[:3], late._replace(known=None)], at=D(2012, 5, 31))[0] == "unverified"
    for day in (D(2012, 5, 11), D(2012, 5, 31), D(2012, 6, 4)):
        assert ask([ONE, wrong, fix, twin], at=day) == ask([ONE, wrong, fix], at=day), day
    assert ask([ONE, wrong, fix], at=D(2012, 5, 31))[0] == "proven" and ask([ONE, wrong, fix, twin], at=D(2012, 6, 5))[0] == "unverified"


def test_i6_nothing_that_comes_later_touches_a_formation():
    """Two hundred invented histories of one symbol: with everything on file, and with what was known by the day alone."""
    import random
    draw = random.Random(20261222)
    for _n in range(200):
        days = [D(2012, 5, d) for d in (7, 8, 9)]
        forms, clocks = [], {}
        for n in range(draw.randint(3, 9)):
            amended = draw.random() < 0.5
            filed = draw.choice(days) + dt.timedelta(days=draw.randint(1, 25) if amended else 0)
            clock = f"{filed + dt.timedelta(days=draw.choice((0, 0, 0, 12)))}{draw.choice((' 10:00:00', ' 21:00:00', 'T02:00:00.000Z', 'T14:00:00.000Z'))}"
            clocks[n] = draw.choice((clock, clock, clock, "none"))
            forms.append(form(n, filed, draw.choice(("ZQA", "ZQA", "ZQB")), draw.choice((1, 1, 1, 2)), "4/A" if amended else "4", draw.choice(days) if amended else None,
                              draw.choice(((7,), (7,), (8,), (7, 8), ("x",))), clocks[n]))
        for at in DAYS[DAYS.index(D(2012, 5, 8)): DAYS.index(D(2012, 6, 29)): 3]:
            for late in (True, False):
                then = [f for f in forms if f.known is None or (f.known.at if late else f.known.early) <= at]
                assert ask(forms, at=at, late=late) == ask(then, at=at, late=late)
                ends = DAYS[: DAYS.index(at) + 1]                                               # nor does a calendar that ends that day change it
                assert ask(forms, at=at, late=late) == ask([f._replace(known=f.known and x.known_from(f.filed, clocks[int(f.adsh[1:])], ends)) for f in forms], at=at, late=late)


def test_i4_a_conflict_with_who_had_the_symbol_before_is_told_apart():
    old = form(5, D(2011, 12, 1), cik=2)
    got = ask([old, ONE, TWO], start=D(2012, 1, 3))
    assert got.word == "conflict" and got.before and not ask([old._replace(filed=D(2012, 3, 1)), ONE, TWO], start=D(2012, 1, 3)).before
    assert ask([old, ONE, TWO], start=D(2012, 1, 3), at=D(2013, 1, 4))[0] == "conflict" and ask([old, ONE, TWO], start=D(2012, 1, 3), at=D(2013, 1, 7))[0] == "proven"


def test_i7_the_registry_is_the_frozen_one():
    import hashlib
    reg = (ROOT / "config" / "research_published_rules_coverage_v1.json").read_bytes()
    assert hashlib.sha256(reg).hexdigest() == "9564e584459507c1b13b93ff73bb44c263fd974f2b8bf44a90f038d8ec9417c6"
    assert x.RECENT == 400 and b"at most 400 days before the formation" in reg
