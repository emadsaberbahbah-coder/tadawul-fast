"""tests/test_paper_book_v160.py - scripts/paper_book.py 1.6.0 [FEE-SCHEDULE] (owner, 8 Dec 2026 14:37 Riyadh: the
broker's commission table - US shares USD 0.0199 a share, USD 1.99 at least an order, plus 15 % VAT).

Invented names only.
  S1 schedule_fee(): the broker's own example (100 shares: 1.99 + 0.30 VAT = 2.29), the minimum, a large order
  S2 flat (fee=None) is 1.5.0 value for value; a flat fee function gives the same book
  S3 schedule: a large order pays its own fee on the buy and on the sale; a small one the minimum
  S4 arm D buys SPY with the fee of its own order; arm K's index trades pay theirs
  S5 the switch, the page line, the workflow, the version, the pin and the CI lane
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest
import yaml

from scripts import paper_book as pb
from tests.test_paper_book import SESSIONS, _orders, bar, bars_rows, spy_flat

D = dt.date
ROOT = Path(__file__).resolve().parents[1]
SCHED = pb.schedule_fee(0.0199, 1.99, 15.0)


def test_s1_the_schedule():
    usd = lambda n: SCHED(n) / 3.75                                          # noqa: E731
    assert usd(100) == pytest.approx(2.2885) and round(usd(100), 2) == 2.29  # the broker's own example
    assert usd(1) == usd(20) == usd(100) == pytest.approx(1.99 * 1.15)      # the minimum up to 100 shares
    assert usd(300) == pytest.approx(0.0199 * 300 * 1.15)                    # 6.87: a large order pays per share
    assert usd(0) == pytest.approx(1.99 * 1.15)
    assert pb.schedule_fee(0.0199, 1.99, 0.0)(100) == pytest.approx(1.99 * 3.75)
    assert pb.schedule_words(0.0199, 1.99, 15.0) == (
        "the broker's schedule: USD 0.0199 a share, 1.99 at least an order, + 15 % VAT (2.29 the smallest order)")


def _book(qty=300, price=10.0, fee=None, comm=7.5):
    t = {"SPY": spy_flat(), "AAA.US": {d: bar(price, price, price, price) for d in SESSIONS}}
    t["AAA.US"][SESSIONS[-1]] = bar(price, price, price * 0.5, price * 0.5)  # the stop is reached on the last day
    orders = _orders({"symbol": "AAA.US", "qty": qty, "limit": price * 1.01, "stop": price * 0.9})
    return pb.run_arms(orders, pb.Bars(bars_rows(t)), [], D(2026, 11, 2), 100000.0, comm, 21, 10.0, fee=fee)


def test_s2_flat_is_value_for_value():
    a, b = _book(), _book(fee=lambda n: 7.5)
    for arm in ("A", "D", "K"):
        assert a["arms"][arm]["values"] == b["arms"][arm]["values"], arm
    o = a["arms"]["A"]["orders"][0]
    assert o["cost_sar"] == pytest.approx(300 * 10 * 3.75 + 7.5)
    assert o["pl_sar"] == pytest.approx(300 * 9 * 3.75 - 7.5 - (300 * 10 * 3.75 + 7.5))


def test_s3_each_order_pays_its_own_fee():
    big = _book(qty=300, fee=SCHED)["arms"]["A"]["orders"][0]
    assert big["cost_sar"] == pytest.approx(300 * 10 * 3.75 + SCHED(300))
    assert big["pl_sar"] == pytest.approx(300 * 9 * 3.75 - SCHED(300) - (300 * 10 * 3.75 + SCHED(300)))
    small = _book(qty=20, fee=SCHED)["arms"]["A"]["orders"][0]
    assert small["cost_sar"] == pytest.approx(20 * 10 * 3.75 + 1.99 * 1.15 * 3.75)
    assert SCHED(300) > SCHED(20)


def test_s4_spy_and_the_index_pay_their_own_orders():
    t = {"SPY": spy_flat(p=50.0)}                                             # a cheap index: many shares an order
    bars = pb.Bars(bars_rows(t))
    d = pb.run_arms({"A": [], "B": []}, bars, [], SESSIONS[0], 100000.0, 7.5, 21, 10.0, fee=SCHED)["arms"]["D"]
    sh = int((100000.0 - SCHED(1)) // (50 * 3.75))
    while sh * 50 * 3.75 + SCHED(sh) > 100000.0:
        sh -= 1
    assert d["values"][SESSIONS[0]] == pytest.approx(100000.0 - SCHED(sh))  # flat prices: only the fee is lost
    assert sh > 100 and SCHED(sh) > SCHED(100)                               # per share, not the minimum
    # K: the first open after a value - the cash over the floor in whole shares, each trade its own fee
    k = pb.run_arms({"A": [], "B": [], "K": []}, bars, [], SESSIONS[0], 100000.0, 7.5, 21, 10.0, fee=SCHED)
    ix = k["arms"]["K"]["index"]
    assert ix["buys"] == 1 and ix["shares"] > 0
    cash = k["arms"]["K"]["cash"]
    assert cash == pytest.approx(100000.0 - ix["shares"] * 50 * 3.75 - SCHED(ix["shares"]))
    assert cash >= 100000.0 * 0.10 - 1e-6                                     # the floor is kept


def test_s5_switch_page_workflow_version_pin_lane():
    src = (ROOT / "scripts/paper_book.py").read_text(encoding="utf-8")
    assert src.isascii() and pb.__version__ in ("1.6.0", "1.7.0", "1.8.0", "1.9.0", "1.9.1") and "v1.6.0 (2026-12-08) - [FEE-SCHEDULE]" in src
    assert '_env("TFB_PAPER_FEE", "flat")' in src                             # the code's default is 1.5.0
    for name, default in (("TFB_PLAN_FEE_PER_SHARE_USD", "0.0199"), ("TFB_PLAN_FEE_MIN_USD", "1.99"),
                          ("TFB_PLAN_FEE_VAT_PCT", "15.0")):
        assert '_env_num("%s", %s' % (name, default) in src, name
    plan_src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    assert '_env_num("TFB_PLAN_FEE_PER_SHARE_USD", 0.0199' in plan_src       # one schedule for both
    raw = (ROOT / ".github/workflows/paper_book.yml").read_text(encoding="utf-8")
    env = {}
    for job in yaml.safe_load(raw)["jobs"].values():
        for st in job.get("steps", []):
            env.update(st.get("env") or {})
    assert env["TFB_PAPER_FEE"] == "${{ vars.TFB_PAPER_FEE || 'schedule' }}"
    plan_wf = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    for name in ("TFB_PLAN_FEE_PER_SHARE_USD", "TFB_PLAN_FEE_MIN_USD", "TFB_PLAN_FEE_VAT_PCT"):
        assert "%s: %s" % (name, env[name]) in plan_wf, name                  # the same Variable and default
    assert "# VERSION 1.6.0 (2026-12-08)" in raw
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("paper_book", "%s", "paper book")' % pb.__version__ in pins
    assert "tests/test_paper_book_v160.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    # the page line names the schedule, and the account's median beside it
    head = pb.page_rows.__code__.co_varnames
    assert "commission" in head
    assert 'commission[1] if commission[1].startswith("the broker\'s schedule")' in src
