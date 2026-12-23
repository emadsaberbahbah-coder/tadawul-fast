"""tests/test_paper_book_v170.py - scripts/paper_book.py 1.7.0 [STATUS-TIME] [AFFORD] (the outside review's second
round of 8 Dec 2026, CG-33 and CG-29).

Invented names only.
  T1 a pick withdrawn AFTER its session's open was a working order: placed, filled, stopped - its loss is scored
  T2 withdrawn BEFORE the open, or with no status time, or with the rule off: not ordered, as 1.6.0
  T3 every arm that places A's orders reads the rule; the result says when the pick was withdrawn
  T4 the ledger's status time is parsed, archived (the schema's last column), read back and merged
  T5 widen_table(): the 1.6.0 table gains the column; another layout or a refused patch changes nothing
  T6 [AFFORD] the most shares the cash pays for, each count with its own fee; a flat fee is 1.6.0's count
  T7 the switch, the workflow, the version, the pin and the CI lane
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest
import yaml

from scripts import paper_book as pb
from tests.test_paper_book import SESSIONS, bar, bars_rows, spy_flat

D = dt.date
ROOT = Path(__file__).resolve().parents[1]
# 3 Nov 2026 is a US session; its regular open is 09:30 New York = 17:30 Riyadh (standard time from 1 Nov)
OPEN_RIYADH = "2026-11-03 17:30"


def _plan(status="INVALIDATED", reason="price 91.00 is at or below the stop 92.00", status_at="2026-11-03 19:05"):
    return [{"plan_date": "2026-11-03", "cut_at": "2026-11-03 09:00", "cut_quality": "VERIFIED", "kind": "PICK",
             "rank": 1, "symbol": "AAA.US", "ccy": "USD", "entry": 100.0, "zone_low": 99.0, "zone_high": 101.0,
             "qty": 10, "stop": 92.0, "labels": "", "status": status, "status_reason": reason,
             "status_at": status_at}]


def _bars(low=90.0):
    t = {"SPY": spy_flat(), "AAA.US": {d: bar(100, 101, 99, 100) for d in SESSIONS}}
    t["AAA.US"][D(2026, 11, 3)] = bar(100, 100, low, 91)                     # opens at 100, falls through the stop 92
    return pb.Bars(bars_rows(t))


def _run(plans, status_time=True, **kw):
    orders = pb.arm_orders(plans, 8.0, status_time)
    return pb.run_arms(orders, _bars(), [], D(2026, 11, 2), 100000.0, 7.5, 21, 10.0, **kw)["arms"]


def test_t1_withdrawn_after_the_open_is_still_an_order():
    assert pb.ny_open(D(2026, 11, 3)) == pb.riyadh_time(OPEN_RIYADH).astimezone(dt.timezone.utc)
    a = _run(_plan(), entry_stop=True)["A"]
    o = a["orders"][0]
    assert (o["fill"], o["fill_date"], o["exit"], o["exit_date"]) == (100, D(2026, 11, 3), 92.0, D(2026, 11, 3))
    assert o["pl_sar"] == pytest.approx(10 * 92 * 3.75 - 7.5 - (10 * 100 * 3.75 + 7.5))    # the loss is in the book
    assert "withdrawn 2026-11-03 19:05 Riyadh, after the session's open: the order was already working" in o["result"]
    assert o["result"].startswith("filled at the open") and o["result"].endswith("stopped the day it was bought")
    # at the open itself: the order is already working
    at_open = _run(_plan(status_at=OPEN_RIYADH), entry_stop=True)["A"]["orders"][0]
    assert at_open["fill"] == 100


def test_t2_withdrawn_before_the_open_or_untimed_is_not_ordered():
    why = "not ordered: INVALIDATED - price 91.00 is at or below the stop 92.00"
    before = _run(_plan(status_at="2026-11-03 17:29"))["A"]["orders"][0]
    assert before["result"] == why and before["fill"] is None
    for stamp in ("", "2026-11-03", "not a time"):                           # no time of day: nothing is assumed
        o = pb.arm_orders(_plan(status_at=stamp), 8.0, True)["A"][0]
        assert o["why"] == why and "withdrawn_at" not in o, stamp
    off = pb.arm_orders(_plan(), 8.0)["A"][0]                                # the code's default: 1.6.0
    assert off["why"] == why and "withdrawn_at" not in off
    assert _run(_plan(), status_time=False)["A"]["orders"][0]["result"] == why
    # another status is as it was: CHECK is not ordered, OPEN is
    assert pb.arm_orders(_plan(status="CHECK", reason="no current price"), 8.0, True)["A"][0]["why"] == \
        "not ordered: CHECK - no current price"
    assert pb.arm_orders(_plan(status="OPEN", reason=""), 8.0, True)["A"][0]["why"] == ""
    # a ticket that is not whole is never an order, withdrawn or not
    bad = dict(_plan()[0], qty=0)
    assert pb.arm_orders([bad], 8.0, True)["A"][0]["why"].startswith("not ordered: INVALIDATED")
    # a plan cut after the session's open: its order belongs to the next session - a withdrawal that evening is before it
    late_cut = dict(_plan(status_at="2026-11-03 22:00")[0], cut_at="2026-11-03 18:00")
    res = pb.run_arms(pb.arm_orders([late_cut], 8.0, True), _bars(), [], D(2026, 11, 2), 100000.0, 7.5, 21, 10.0)
    assert res["arms"]["A"]["orders"][0]["result"] == why


def test_t3_every_arm_that_places_the_plan_reads_it():
    arms = _run(_plan(), entry_stop=True)
    for arm in ("A", "F", "J", "K"):
        o = arms[arm]["orders"][0]
        assert o["fill"] is not None and "after the session's open" in o["result"], arm
    assert arms["B"]["orders"] == []                                          # no upside label: no order of B


def test_t4_the_status_time_from_the_ledger_to_the_archive_and_back():
    head = list(pb.LEDGER_HEADERS)
    row = [""] * len(head)
    for name, v in (("Plan Date", "2026-11-03"), ("Cut At (Riyadh)", "2026-11-03 09:00"), ("Cut Quality", "VERIFIED"),
                    ("Kind", "PICK"), ("Rank", 1), ("Symbol", "AAA.US"), ("Ccy", "USD"), ("Entry", 100),
                    ("Zone Low", 99), ("Zone High", 101), ("Qty", 10), ("Stop", 92), ("Status", "INVALIDATED"),
                    ("Status Reason", "earnings in 3 day(s)"), ("Status At (Riyadh)", "2026-11-03 19:05")):
        row[head.index(name)] = v
    got = pb.parse_ledger([head, row])
    assert got[0]["status_at"] == "2026-11-03 19:05"
    names = [f["name"] for f in pb.SCHEMA]
    assert names[-1] == "status_at" and pb.SCHEMA[-1]["mode"] == "NULLABLE" and pb.SCHEMA_160 == pb.SCHEMA[:-1]
    assert set(got[0]) | {"snapshot_date", "captured_at", "run_id"} == set(names)      # a row loads as it is
    sql = pb.sql_plans("p.d")
    assert "JSON_VALUE(TO_JSON_STRING(t), '$.status_at') AS status_at FROM `p.d.paper_book_plans` AS t" in sql
    arch = [{"plan_date": "2026-10-20", "kind": "PICK", "symbol": "OLD.US", "qty": "5", "zone_high": "10", "stop": "9",
             "status": "INVALIDATED", "status_at": "2026-10-20 20:00"},
            {"plan_date": "2026-10-21", "kind": "PICK", "symbol": "OLD.US", "qty": "5", "zone_high": "10", "stop": "9",
             "status": "INVALIDATED", "status_at": None}]
    merged = pb.merge_plans(arch, got)
    assert [m["status_at"] for m in merged] == ["2026-10-20 20:00", "", "2026-11-03 19:05"]


class _Resp:
    def __init__(self, code, body=None):
        self.status_code, self._b = code, body or {}

    def json(self):
        return self._b


class _Session:
    def __init__(self, fields, patch_code=200, get_code=200):
        self.fields, self.patch_code, self.get_code, self.patched = fields, patch_code, get_code, None

    def get(self, url, timeout=0):
        return _Resp(self.get_code, {"schema": {"fields": [{"name": n} for n in self.fields]}})

    def patch(self, url, json=None, timeout=0):
        self.patched = (url, json)
        return _Resp(self.patch_code)


def test_t5_widen_table():
    old = [f["name"] for f in pb.SCHEMA_160]
    s = _Session(old)
    assert pb.widen_table(s, "p", "d", pb.TABLE, pb.SCHEMA) is True
    url, body = s.patched
    assert url.endswith("/projects/p/datasets/d/tables/paper_book_plans")
    assert [f["name"] for f in body["schema"]["fields"]] == old + ["status_at"]
    done = _Session(old + ["status_at"])
    assert pb.widen_table(done, "p", "d", pb.TABLE, pb.SCHEMA) is True and done.patched is None   # nothing to add
    for bad in (_Session(old[:-1] + ["other"]), _Session([]), _Session(old, patch_code=403),
                _Session(old, get_code=404)):
        assert pb.widen_table(bad, "p", "d", pb.TABLE, pb.SCHEMA) is False
    assert _Session(old[:-1] + ["other"]).patched is None
    required = pb.SCHEMA_160 + [{"name": "x", "type": "STRING", "mode": "REQUIRED"}]
    assert pb.widen_table(_Session(old), "p", "d", pb.TABLE, required) is False       # only NULLABLE columns are added


def test_t6_the_most_shares_the_cash_pays_for():
    fee = pb.schedule_fee(0.0199, 1.99, 15.0)
    t = {"SPY": spy_flat(), "AAA.US": {d: bar(1.0, 1.0, 1.0, 1.0) for d in SESSIONS}}      # a 1-dollar share
    bars = pb.Bars(bars_rows(t))
    orders = {"A": [{"plan_date": "2026-11-03", "cut_at": "2026-11-03 09:00", "ccy": "USD", "why": "",
                     "symbol": "AAA.US", "qty": 5000, "limit": 1.01, "stop": 0.5}], "B": []}
    cap = 3750.0                                                             # 1,000 dollars, no floor
    o = pb.run_arms(orders, bars, [], D(2026, 11, 2), cap, 7.5, 21, 0.0, fee=fee)["arms"]["A"]["orders"][0]
    n = o["shares"]
    assert n * 3.75 + fee(n) <= cap < (n + 1) * 3.75 + fee(n + 1)            # one more share would not be paid for
    assert n > int((cap - fee(5000)) // 3.75)                                # 1.6.0 kept back the whole order's fee
    assert o["cost_sar"] == pytest.approx(n * 3.75 + fee(n))
    flat = pb.run_arms(orders, bars, [], D(2026, 11, 2), cap, 7.5, 21, 0.0)["arms"]["A"]["orders"][0]
    assert flat["shares"] == int((cap - 7.5) // 3.75)                        # a flat fee: 1.6.0's count


def test_t7_switch_workflow_version_pin_lane():
    src = (ROOT / "scripts/paper_book.py").read_text(encoding="utf-8")
    assert src.isascii() and pb.__version__ in ("1.7.0", "1.8.0", "1.9.0", "1.9.1") and "v1.7.0 (2026-12-08) - [STATUS-TIME]" in src
    assert '_env("TFB_PAPER_STATUS_TIME", "off")' in src                     # the code's default is 1.6.0
    raw = (ROOT / ".github/workflows/paper_book.yml").read_text(encoding="utf-8")
    env = {}
    for job in yaml.safe_load(raw)["jobs"].values():
        for st in job.get("steps", []):
            env.update(st.get("env") or {})
    assert env["TFB_PAPER_STATUS_TIME"] == "${{ vars.TFB_PAPER_STATUS_TIME || 'on' }}"
    assert "# VERSION 1.7.0 (2026-12-08)" in raw and "# VERSION 1.6.0 (2026-12-08)" in raw
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("paper_book", "%s", "paper book")' % pb.__version__ in pins
    assert "tests/test_paper_book_v170.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
