"""The Daily Plan's ticket_fault and the Today Action Plan's ticket_problem are the same rule written twice (daily_plan
1.26.0, today_action_plan 1.11.0; audit of 4 Dec 2026). This holds them together: any ticket reads the same on both."""
from __future__ import annotations

import itertools

from scripts import daily_plan as dp
from scripts import today_action_plan as tap

VALUES = (None, "", 0, -2, 9, "9", 9.5, "abc", "1,200", "86.42", "-1", 82.99, 78.72, 110)


def test_every_ticket_reads_the_same_on_both_pages():
    n = 0
    for q, lo, hi, st in itertools.product(VALUES, repeat=4):
        assert tap.ticket_problem({"qty": q, "zone_low": lo, "zone_high": hi, "stop": st}) == dp.ticket_fault(q, lo, hi, st), (
            q, lo, hi, st)
        n += 1
    assert n == len(VALUES) ** 4


def test_a_whole_ticket_and_each_fault():
    assert dp.ticket_fault(9, 82.99, 86.42, 78.72) == "" == tap.ticket_problem(
        {"qty": 9, "zone_low": 82.99, "zone_high": 86.42, "stop": 78.72})
    for q, lo, hi, st, word in ((-2, 82.99, 86.42, 78.72, "not a positive number"), (9, 98, 95, 90, "inverted"),
                                (9, 82.99, 86.42, 110, "not under the buy range"), (9, 82.99, "", "", "missing")):
        a = dp.ticket_fault(q, lo, hi, st)
        assert word in a and a == tap.ticket_problem({"qty": q, "zone_low": lo, "zone_high": hi, "stop": st})
