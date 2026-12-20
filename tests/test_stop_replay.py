"""Regression for repeated broker rows in a single read-only snapshot."""
import datetime as dt
import unittest

from scripts import ibkr_capture as ic


def sample(*orders):
    now = dt.datetime(2026, 1, 5, 16, tzinfo=dt.timezone.utc)
    data = {"schema": ic.SCHEMA, "captured_at": now.isoformat(),
            "positions": {"positions": [{"contract_description": "TST", "position": 100}]},
            "balances": {"balances": [{"currency": "USD", "settled_cash": 1000}]},
            "orders": {"orders": list(orders)}}
    result = ic.parse(data, now, now)
    assert result["ok"], result["reason"]
    return result


class StopReplay(unittest.TestCase):
    def setUp(self):
        self.row = dict(order_id=71, side="SELL", order_type="STOP", order_status="NEW",
                        primary_description="Sell 50 TST", secondary_description="STP 9, GTC",
                        remaining_shares_qty="50", total_shares_qty="50", cum_shares_qty="0")

    def test_one_stop_repeated_cannot_protect_twice_the_shares(self):
        duplicate = dict(reversed(list(self.row.items())))
        cap = sample(self.row, duplicate, self.row)
        self.assertEqual(ic.stop_cover(cap, "TST.US"), (9, 50))
        self.assertEqual(cap["n_orders"], 1)

    def test_distinct_order_ids_are_additive(self):
        cap = sample(self.row, dict(self.row, order_id=72))
        self.assertEqual(ic.stop_cover(cap, "TST.US"), (9, 100))

    def test_pending_replay_never_confirms_cover(self):
        row = dict(self.row, order_status="PENDING_SUBMIT")
        cap = sample(row, row.copy())
        self.assertEqual(ic.stop_cover(cap, "TST.US"), (None, 0))
        self.assertEqual(len(ic.unsure_stops(cap, "TST.US")), 1)

    def test_partial_fill_replay_counts_remaining_once(self):
        row = dict(self.row, order_status="PARTIALLY_FILLED", remaining_shares_qty="20", cum_shares_qty="30")
        self.assertEqual(ic.stop_cover(sample(row, row.copy()), "TST.US"), (9, 20))

    def test_do_not_collapse_unknown_ids(self):
        row = self.row.copy()
        del row["order_id"]
        self.assertEqual(sample(row, row.copy())["n_orders"], 2)
