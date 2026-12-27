"""scripts/ibkr_capture.py v1.2.0 - the read-only IBKR capture for the plan pages (owner, 13 Nov 2026: the action plan
should follow the cash available at IBKR). Zero network: a fake Drive session."""
import datetime as dt
import itertools
import json
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import ibkr_capture as ic  # noqa: E402

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 11, 13, 9, 0, tzinfo=UTC)             # 12:00 Riyadh
CREATED = dt.datetime(2026, 11, 13, 5, 41, 17, tzinfo=UTC)


NUMBER = itertools.count(1)                                       # every order that is made has its own (1.6.0)


def order(desc, typ, side, second, status="NEW", total="100", rem=None, limit=None):
    o = {"order_id": next(NUMBER), "order_status": status, "order_type": typ, "side": side, "total_shares_qty": total,
         "cum_shares_qty": "0", "remaining_shares_qty": rem if rem is not None else total,
         "primary_description": desc, "secondary_description": second, "order_time": "2026-11-12T14:24:40Z"}
    if limit is not None:
        o["limit_price"] = limit
    return o


def capture(**over):
    c = {"schema": "tfb.ibkr-capture/v1", "captured_at": "2026-11-13T08:41:01.522873+03:00", "account_alias": "ibkr-primary",
         "positions": {"positions": [
             {"contract_description": "DDI", "position": 240.0, "market_price": 15.7},
             {"contract_description": "GLPI", "position": 79.0}, {"contract_description": "NMM", "position": 24.0},
             {"contract_description": "BRK B", "position": 3.0}, {"contract_description": "FLAT", "position": 0.0}]},
         "balances": {"balances": [
             {"currency": "BASE", "cash_balance": 4679.15, "settled_cash": 4679.15, "net_liquidation_value": 22071.82,
              "stock_market_value": 17361.74},
             {"currency": "USD", "cash_balance": 4679.15, "settled_cash": 4500.0, "net_liquidation_value": 22071.82,
              "stock_market_value": 17361.74}]},
         "orders": {"orders": [
             order("Sell 120 DDI", "STOP", "SELL", "STP 14.80, GTC", status="REPLACED", total="120"),
             order("Sell 79 GLPI", "STOP", "SELL", "STP 35.74, GTC", total="79"),
             order("Sell 79 GLPI", "STP LMT", "SELL", "STP LMT 35.10 34.90, GTC", total="79", rem="40"),
             order("Sell 24 NMM", "LIMIT", "SELL", "Limit 99.50, GTC", total="24", limit="99.5"),
             order("Sell 24 NMM", "STOP", "SELL", "STP 1,080.98, GTC", total="24"),
             order("Buy 20 INSW", "LIMIT", "BUY", "Limit 99.40, Day", total="20", limit="99.4"),
             order("Buy 5 AX", "MARKET", "BUY", "Market, Day", total="5"),
             order("Sell 10 OLD", "STOP", "SELL", "STP 5.00, GTC", status="CANCELLED", total="10"),
             order("Sell 10 GONE", "LIMIT", "SELL", "Limit 9, GTC", status="FILLED", total="10", limit="9"),
             order("something else", "STOP", "SELL", "STP 1, GTC")]}}
    c.update(over)
    return c


def test_c1_parse_reads_cash_positions_and_working_orders():
    p = ic.parse(capture(), CREATED, NOW, "TFB_IBKR_Capture_20261113-084101.json")
    assert p["ok"] and p["reason"] == "" and p["name"].endswith("084101.json")
    assert p["as_of"] == dt.datetime(2026, 11, 13, 5, 41, 1, 522873, tzinfo=UTC) and round(p["age_h"], 2) == 3.32
    assert (p["cash_usd"], p["settled_usd"], p["nav_usd"], p["stock_usd"]) == (4679.15, 4500.0, 22071.82, 17361.74)   # USD row
    assert p["positions"] == {"DDI.US": 240.0, "GLPI.US": 79.0, "NMM.US": 24.0, "BRK.B": 3.0}       # flat position dropped
    assert p["stops"] == {"DDI.US": [(14.8, 120.0)], "GLPI.US": [(35.74, 79.0), (35.1, 40.0)], "NMM.US": [(1080.98, 24.0)]}
    assert p["limits"] == {"NMM.US": [(99.5, 24.0)]}
    assert p["buys"] == {"INSW.US": [(99.4, 20.0)], "AX.US": [(None, 5.0)]} and p["n_orders"] == 7   # done orders skipped
    # 1.5.0 [COVER-CONFIRMED]: PENDING_CANCEL is still not a finished order (it stays under "stops_unsure", below),
    # and it is no longer cover: a stop the broker is cancelling protects nothing
    for status, working in (("PARTIALLY_FILLED", True), ("Partially Filled", True), ("PENDING_CANCEL", False), ("PreSubmitted", True),
                            ("Filled", False), ("CANCELLED", False), ("Canceled", False), ("Api Cancelled", False),
                            ("EXPIRED", False), ("Inactive", False), ("Rejected", False)):   # Codex P1, #972: whole status
        c = capture(orders={"orders": [order("Sell 50 DDI", "STOP", "SELL", "STP 14.80, GTC", status=status, total="100", rem="50")]})
        assert (ic.parse(c, CREATED, NOW)["stops"] == {"DDI.US": [(14.8, 50.0)]}) is working, status
        assert list(ic.parse(c, CREATED, NOW)["stops_unsure"].values()) == (                    # whole status: kept, not cover
            [[(14.8, 50.0, "its status reads PENDING_CANCEL")]] if status == "PENDING_CANCEL" else []), status
    assert ic.stop_cover(p, "DDI.US") == (14.8, 120.0) and ic.stop_cover(p, "GLPI.US") == (35.1, 119.0)   # the lowest stop
    assert ic.stop_cover(p, "IBOC.US") == (None, 0)
    assert ic.stop_cover({"stops": {"X.US": [(None, 50.0)]}}, "X.US") == (None, 50.0)             # covered, price unread
    assert ic.reserved_usd(p) == (pytest.approx(1988.0), False)                                   # the market buy: not known
    assert ic.reserved_usd(p, {"AX.US"}) == (pytest.approx(1988.0), True) and ic.reserved_usd(p, {"INSW.US", "AX.US"}) == (0.0, True)
    assert ic.symbol_of("ddi") == "DDI.US" and ic.symbol_of("2222.SR") == "2222.SR" and ic.symbol_of("") == ""
    base_only = capture()
    base_only["balances"]["balances"] = base_only["balances"]["balances"][:1]
    assert ic.parse(base_only, CREATED, NOW)["settled_usd"] == 4679.15                             # BASE when no USD row
    settled_only = capture()
    settled_only["balances"]["balances"] = [{"currency": "USD", "settled_cash": "1,200.50"}]
    assert ic.parse(settled_only, CREATED, NOW)["cash_usd"] == 1200.5


@pytest.mark.parametrize("change, reason", [
    (lambda c: c.update(schema="tfb.ibkr-capture/v2"), "capture schema not recognised"),
    (lambda c: c.update(captured_at="2026-11-13 08:41"), "capture time unreadable"),
    (lambda c: c.update(captured_at="2026-11-13T08:41:01"), "capture time unreadable"),                    # no offset
    (lambda c: c.update(captured_at="2026-11-13T12:06:00+03:00"), "capture time is in the future"),
    (lambda c: c.update(captured_at="2026-11-13T08:20:00+03:00"), "capture time disagrees with the file's creation time"),
    (lambda c: c.update(balances={"balances": []}), "capture has no USD balance"),
    (lambda c: c.update(balances={"balances": [{"currency": "USD"}]}), "capture balance has no cash"),
    (lambda c: c["balances"]["balances"].append({"currency": "EUR", "cash_balance": 12.0}),
     "capture holds cash in a currency other than USD"),
    (lambda c: c.update(positions={"error": "timeout"}), "capture has no positions list"),
    (lambda c: c.update(orders="n/a"), "capture has no orders list"),
])
def test_c2_a_capture_that_cannot_be_trusted_is_refused(change, reason):
    c = capture()
    change(c)
    p = ic.parse(c, CREATED, NOW)
    assert not p["ok"] and p["reason"] == reason and p["cash_usd"] in (None, 4679.15) and p["as_of"] is None
    assert not ic.parse(None, CREATED, NOW)["ok"] and not ic.parse([], CREATED, NOW)["ok"]


def test_c2_zulu_time_five_minutes_of_slack_and_a_zero_other_currency():
    c = capture(captured_at="2026-11-13T05:41:01Z")
    assert ic.parse(c, CREATED, NOW)["ok"] and ic.parse(c, None, NOW)["ok"]                          # no creation time: accepted
    assert ic.parse(capture(captured_at="2026-11-13T12:04:00+03:00"), None, NOW)["ok"]             # 4 minutes ahead
    eur0 = capture()
    eur0["balances"]["balances"].append({"currency": "EUR", "cash_balance": 0.0})
    assert ic.parse(eur0, CREATED, NOW)["ok"]


class Resp:
    def __init__(self, status=200, body=None, raw=None):
        self.status_code, self._body = status, body
        self.content = raw if raw is not None else json.dumps(body or {}).encode("utf-8")

    def json(self):
        return self._body


class Drive:
    def __init__(self, files=None, body=None, list_status=200, get_status=200, raw=None, boom=False):
        self.files, self.body, self.list_status, self.get_status, self.raw, self.boom = files, body, list_status, get_status, raw, boom
        self.calls = []

    def get(self, url, timeout=None, params=None):
        self.calls.append((url, dict(params or {})))
        if self.boom:
            raise RuntimeError("network")
        if url.endswith("/files"):
            return Resp(self.list_status, {"files": self.files or []})
        return Resp(self.get_status, self.body, self.raw)


FILES = [{"id": "new1", "name": "TFB_IBKR_Capture_20261113-084101.json", "createdTime": "2026-11-13T05:41:17.795Z", "size": "4537"},
         {"id": "old1", "name": "TFB_IBKR_Capture_20261112-200603.json", "createdTime": "2026-11-12T20:06:23.758Z", "size": "5395"}]
FOLDER = "1WbO2y3xMzPU0lKQ3gHJQ28L19IIAQdNH"


def test_c3_latest_reads_the_newest_file_and_never_raises(monkeypatch):
    said = []
    d = Drive(FILES, capture())
    p = ic.latest(NOW, session=d, folder=FOLDER, out=said.append)
    assert p["ok"] and p["name"] == FILES[0]["name"] and d.calls[1][0].endswith("/files/new1") and d.calls[1][1]["alt"] == "media"
    q = d.calls[0][1]["q"]
    assert FOLDER in q and "trashed = false" in q and "TFB_IBKR_Capture_" in q and d.calls[0][1]["orderBy"] == "createdTime desc"
    assert said == ["IBKR capture TFB_IBKR_Capture_20261113-084101.json read: 3.3 h old, 4 position(s), 7 working order(s)"]
    assert "4679" not in said[0] and "240" not in said[0]                                          # no amount, no quantity
    for kw, reason in ((dict(files=[]), "no capture file visible in the folder (is it shared with the service account?)"),
                       (dict(files=[{"id": "x", "name": "notes.json"}]), "no capture file visible in the folder (is it shared with the service account?)"),
                       (dict(files=FILES, list_status=403), "Drive list answered HTTP 403 (is the capture folder shared with the service account?)"),
                       (dict(files=FILES, get_status=404), "Drive download answered HTTP 404"),
                       (dict(files=FILES, raw=b"not json"), "capture is not JSON"),
                       (dict(files=[dict(FILES[0], size="900000")]), "capture size invalid"),
                       (dict(files=FILES, boom=True), "capture read failed (RuntimeError)")):
        r = ic.latest(NOW, session=Drive(**dict(dict(body=capture()), **kw)), folder=FOLDER, out=said.append)
        assert not r["ok"] and r["reason"] == reason, reason
    assert len(said) == 1                                                                         # only a good read is announced
    assert ic.latest(NOW, session=d, folder="")["reason"] == "capture folder not set (TFB_IBKR_CAPTURE_FOLDER_ID)"
    assert ic.latest(NOW, session=d, folder="bad id!")["reason"] == "capture folder id invalid"
    monkeypatch.setenv("TFB_IBKR_CAPTURE", "off")
    assert ic.latest(NOW, session=d, folder=FOLDER)["reason"] == "TFB_IBKR_CAPTURE is off"
    monkeypatch.delenv("TFB_IBKR_CAPTURE")
    monkeypatch.setenv("TFB_IBKR_CAPTURE_FOLDER_ID", FOLDER)
    assert ic.latest(NOW, session=Drive(FILES, capture()))["ok"]                                   # the folder from the env
    monkeypatch.delenv("GOOGLE_SHEETS_CREDENTIALS", raising=False)
    monkeypatch.delenv("GOOGLE_CREDENTIALS", raising=False)
    assert ic.latest(NOW)["reason"].startswith("capture read failed (")                           # no credentials: no raise
    src = (ROOT / "scripts/ibkr_capture.py").read_text(encoding="utf-8")
    assert "drive.readonly" in src and "auth/drive\"" not in src and ".post(" not in src and ".patch(" not in src and ".delete(" not in src


# ----------------------------------------------------------------------------- C4 (1.1.0) which working buys are day orders
def test_c4_the_working_buys_that_are_day_orders():
    """16 Nov: a day order to buy expired at the US close and the session's last capture still listed it. The plan
    pages need to know which working buys end with their session."""
    p = ic.parse(capture(), CREATED, NOW)
    assert p["day_buys"] == {"INSW.US": 20.0, "AX.US": 5.0}                           # "Limit 99.40, Day", "Market, Day"
    assert set(p["day_buys"]) <= set(p["buys"]) and p["buys"]["INSW.US"] == [(99.4, 20.0)]   # the 1.0.0 keys as they were

    def day(second, **kw):
        c = capture(orders={"orders": [order("Buy 30 GTY", "LIMIT", "BUY", second, total="30", limit="28.2", **kw)]})
        return ic.parse(c, CREATED, NOW)["day_buys"]

    assert day("Limit 28.20, Day") == {"GTY.US": 30.0} and day("Limit 28.20, DAY ") == {"GTY.US": 30.0}
    assert day("Limit 28.20, Day", rem="12") == {"GTY.US": 12.0}                     # a part fill: what is left
    for other in ("Limit 28.20, GTC", "Limit 28.20, Good Till Cancel", "Limit 28.20", "", "Limit 28.20, Immediate or Cancel",
                  "Limit 28.20, Day+Ext", "Limit 28.20, Today"):
        assert day(other) == {}, other                                               # only a read "Day" counts
    assert day("Limit 28.20, Day", status="EXPIRED") == {} and day("Limit 28.20, Day", status="FILLED") == {}
    two = capture(orders={"orders": [order("Buy 10 GTY", "LIMIT", "BUY", "Limit 28.20, Day", total="10", limit="28.2"),
                                     order("Buy 14 GTY", "LIMIT", "BUY", "Limit 28.00, GTC", total="14", limit="28.0"),
                                     order("Sell 5 GTY", "LIMIT", "SELL", "Limit 31.25, Day", total="5", limit="31.25")]})
    q = ic.parse(two, CREATED, NOW)
    assert q["day_buys"] == {"GTY.US": 10.0} and q["buys"]["GTY.US"] == [(28.2, 10.0), (28.0, 14.0)]   # a sell is never one
    assert ic.parse({"schema": "x"}, CREATED, NOW)["day_buys"] == {} and ic.__version__ >= "1.2.0"


def test_c5_a_position_the_broker_closed_today():
    """20 Nov: the GTC stop on NMM filled at the US open. The captures that followed listed NMM at 0 shares with the
    day's P&L; 1.1.0 dropped the row, so the pages only knew that NMM was absent (1.2.0)."""
    pos = {"positions": [{"contract_description": "AX", "position": 10.0, "market_price": 85.5, "daily_pnl": -8.5},
                         {"contract_description": "NMM", "position": 0.0, "market_price": 81.25, "daily_pnl": -28.5685},
                         {"contract_description": "FLAT", "position": 0.0},                       # no day's P&L: not today
                         {"contract_description": "ZERO", "position": 0.0, "daily_pnl": 0.0},      # nothing happened today
                         {"contract_description": "TINY", "position": 0.0, "daily_pnl": 0.004}]}
    bal = {"balances": [{"currency": "USD", "cash_balance": 4927.12, "settled_cash": 4927.12, "realized_pnl": -164.78}]}
    p = ic.parse(capture(positions=pos, balances=bal), CREATED, NOW)
    assert p["ok"] and p["positions"] == {"AX.US": 10.0}                                 # held shares as before
    assert p["closed_today"] == {"NMM.US": {"day_pnl_usd": -28.5685, "price": 81.25}}
    assert p["realized_usd"] == -164.78
    both = {"positions": [{"contract_description": "NMM", "position": 0.0, "daily_pnl": -28.5},
                          {"contract_description": "NMM", "position": 5.0}]}                # a second row still holds shares
    q = ic.parse(capture(positions=both), CREATED, NOW)
    assert q["positions"] == {"NMM.US": 5.0} and q["closed_today"] == {}
    old = ic.parse(capture(), CREATED, NOW)                                              # a 1.1.0 capture reads as before
    assert old["closed_today"] == {} and old["realized_usd"] is None
    assert ic.parse({"schema": "x"}, CREATED, NOW)["closed_today"] == {}



def test_c6_what_the_broker_paid_for_each_position():
    """1.3.0: parse() also returns "lots" - per held symbol the average price and currency IBKR returned - so a page
    can list a position the portfolio ledger does not carry yet (exit_plan 1.9.0). The position's class is not read:
    a capture can omit it (tests/test_pd_v1523_asset_class.py holds that). Synthetic names only."""
    pos = {"positions": [
        {"contract_description": "AAA", "position": 40.0, "average_price": 50.25, "asset_class": "STK", "currency": "USD"},
        {"contract_description": "BBB", "position": 10.0, "average_price": 20.0, "currency": "USD"},
        {"contract_description": "BBB", "position": 30.0, "average_price": 24.0, "currency": "USD"},
        {"contract_description": "CCC", "position": 5.0, "currency": "USD"},                                   # no price
        {"contract_description": "DDD", "position": 5.0, "average_price": 10.0, "currency": "USD"},
        {"contract_description": "DDD", "position": 5.0, "currency": "USD"},                                   # one row unpriced
        {"contract_description": "EEE", "position": 2.0, "average_price": 3.0, "currency": "USD"},
        {"contract_description": "EEE", "position": 2.0, "average_price": 3.0, "currency": "EUR"},
        {"contract_description": "FFF", "position": 7.0, "average_price": "12.5", "asset_class": "STK"},       # no currency
        {"contract_description": "GGG", "position": -4.0, "average_price": 9.0, "currency": "USD"},
        {"contract_description": "HHH", "position": 6.0, "average_price": 0.0, "currency": "usd"},
        {"contract_description": "ZZZ", "position": 0.0, "average_price": 8.0, "currency": "USD"}]}
    p = ic.parse(capture(positions=pos), CREATED, NOW)
    assert p["ok"] and tuple(int(x) for x in ic.__version__.split(".")) >= (1, 3, 0)
    lots = p["lots"]
    assert set(lots) == set(p["positions"]) == {"AAA.US", "BBB.US", "CCC.US", "DDD.US", "EEE.US", "FFF.US", "GGG.US", "HHH.US"}
    assert lots["AAA.US"] == {"qty": 40.0, "avg": 50.25, "ccy": "USD"}                            # the class is not kept
    assert lots["BBB.US"]["qty"] == 40.0 and lots["BBB.US"]["avg"] == pytest.approx(23.0)        # weighted over its rows
    assert lots["CCC.US"]["avg"] is None and lots["DDD.US"]["avg"] is None                        # never a partial average
    assert lots["DDD.US"]["qty"] == 10.0
    assert lots["EEE.US"]["ccy"] == "MIXED" and lots["EEE.US"]["avg"] == pytest.approx(3.0)       # the rows disagree
    assert lots["FFF.US"] == {"qty": 7.0, "avg": 12.5, "ccy": ""}                                 # the capture does not say
    assert lots["GGG.US"]["avg"] is None and lots["GGG.US"]["qty"] == -4.0                        # a short has no entry here
    assert lots["HHH.US"] == {"qty": 6.0, "avg": None, "ccy": "USD"}                              # zero is no price
    old = ic.parse(capture(), CREATED, NOW)                                                       # a capture without the fields
    assert old["lots"]["BRK.B"] == {"qty": 3.0, "avg": None, "ccy": ""} and "FLAT.US" not in old["lots"]
    assert old["positions"] == {"DDI.US": 240.0, "GLPI.US": 79.0, "NMM.US": 24.0, "BRK.B": 3.0}   # every other key as before
    assert ic.parse({"schema": "x"}, CREATED, NOW)["lots"] == {}
    # the same capture with and without each position's class reads the same: the class is never needed
    bare = {"positions": [dict((k, v) for k, v in r.items() if k != "asset_class") for r in pos["positions"]]}
    assert ic.parse(capture(positions=bare), CREATED, NOW)["lots"] == lots
    manifest = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("ibkr_capture", "%s", "ibkr capture")' % ic.__version__ in manifest
