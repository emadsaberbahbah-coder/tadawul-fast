#!/usr/bin/env python3
"""
scripts/ibkr_capture.py - the latest read-only IBKR capture, for the plan pages
================================================================================
VERSION 1.6.0 (2026-12-27) - first written 2026-11-13 (1.0.0)

1.6.0 [PROOF-OF-SALE]: WHAT AN ORDER IS HAS TO BE SAID BY ITS OWN ROW (ChatGPT's review of ef1a6536: a purchase, or an
order of no known side, could stand as the protection of a holding; so could the order of another share class, and a day
order of a session long closed; and a working purchase of an unknown size released the cash that it holds).
  - THE ROW is read by one function, _read_order(). Its fields and its two descriptions are statements; each may be missing, and those
    that are there may not contradict each other.
  - THE SIDE. The word is read without its spaces: "BUY " was no BUY and went the way of the sales. Only BUY and SELL are
    sides, and the row's two words, its field and the first word of its description, may not contradict each other. An order
    of any other side is "unread": it may be a purchase, so it holds cash, and it covers nothing.
  - THE NAME is the whole of what the description says after the shares, but for the order's own terms: "Sell 10 QQA B" is an
    order of QQA.B and was read as one of QQA. A description that names no plain share, or says other terms than the row, is unread.
  - THE KIND is one of the known words in full, a stop is no stop limit, and the row says one kind wherever it says one. A working
    sale of another kind is unread, with its security: it was not listed at all.
  - THE PRICE. A trigger, or the limit of a purchase, is one number wherever it is said. A purchase whose price or kind is said in two
    ways, or whose kind has no limit (a stop; a plain market order stays what it was), can cost what nobody knows: reserved_usd() is
    incomplete, and it is no confirmed ticket. A second kind behind the price ("STP 90, MARKET") is a contradiction, and a price is over nought.
  - THE SHARES. Nothing left is nothing left only where the row says 0. A count is digits, in threes if grouped; what is left is
    not more than the size, nor than the size less the fills, and the description names one of them. A purchase whose shares do
    not hold together was passed over in silence, or held for another number; it is unread now, with no size, and
    reserved_usd() is incomplete: the plan pages' path for an order whose cash is not known. A purchase that gives its whole
    size alone still holds that, and is listed under "buys_unsure". Such a stop is not confirmed.
  - TWO ROWS ARE TWO ORDERS ONLY WHERE WHAT BOTH OF THEM SAY MAKES THEM TWO: _two_orders(). Else they may be one order listed twice, or an order
    and its own cancellation, and prove nothing. The finished rows are asked too.
  - WORDS THAT ARE NO TERM. Whatever stands behind the price and speaks of no duration - a state ("STP 90, CANCELLED"), the other side, a second kind, any
    other word - is no part of a plain order, and the row proves nothing. A duration that is not one plain word is only not known.
  - A SALE LIMIT whose status does not say that it works is a possible sale, as a stop is.
  - AN IOC OR A FOK trades at once or not at all. It is no working order in its own session either: a purchase holds its cash and confirms nothing.
  - CASH HELD IS NO PROOF OF A WORKING ORDER. A purchase whose status does not say that it works (being cancelled, pending, unknown, empty)
    holds its cash and stands in "buys_unsure" too. One that is not GTC in one plain word stands in "session_buys" and goes there at the next close.
  - THE TIME IN FORCE. A stop that is a day order, or whose time in force is not stated, stands in "stops" and beside it in
    "day_stops": {SYM: [(price, shares, "DAY" or "")]}. It is cover until its session closes and not after: believed_at(cap,
    now) moves it to "stops_unsure" once a US session has closed since the capture (scripts/us_sessions.py, half days
    included). parse() does so for its own time, and each reader asks again for the time at which it judges. A stop that
    reads GTC, in one plain word, is cover across a close, as before. A purchase is for the day wherever that is said ("Day/GTC"),
    and so is an unread order that may be one: "day_buys" has it. No order at the broker is touched by any of this.
  - ONE WORD A SECURITY: by_security(cap) has the broker's lists by the identity that every reader compares. security_of() names a
    share of the capture, where QQA.N is the broker's "QQA N", a class; the workbook's own QQA.N is QQA of the New York exchange.
  - A POSSIBLE SALE that could not be read stays beside the holding that it names, or beside every one: sale_doubt().
Every other key and value is that of 1.5.1. Rollback: revert.

1.5.1 [PENDING-NOT-COVER]: A STOP THE BROKER HAS NOT YET ACCEPTED IS NOT COVER
(joint review by ChatGPT and Claude, 17 Dec 2026, exits of the holdings). IBKR's
PendingSubmit is an order sent but not yet acknowledged; ChatGPT reproduced a
synthetic PENDING_SUBMIT stop reading ALIGNED on the Exit Plan's stop check.
1.5.0 counted it as working because the workbook's own reader did. Now every
status with PENDING in it (PENDING_SUBMIT, PENDING_NEW, PENDING_CANCEL,
PENDING_REPLACE) is "stops_unsure": listed, may still sell, not cover. No order
of the four holdings read on 17 Dec carried such a status, so no page changed.
The workbook's reader (27_Decision_Pages_v2, dp2OrderActive_) still counts
PENDING_SUBMIT as active; its next delivery brings it in line. Rollback: revert.
ChatGPT's recheck of #1270: a status is cover only when it IS one of the
working statuses, not when it contains one: "NOT_WORKING" and "NOT_SUBMITTED"
contained WORKING and SUBMITTED and so counted as cover. The status is now
reduced to its letters and must equal one of NEW, SUBMITTED, PRESUBMITTED,
WORKING, PARTIALLYFILLED, REPLACED (_WORKING_STATUSES); anything else, an
unknown word included, is listed as not confirmed.

1.5.0 [COVER-CONFIRMED]: A STOP ORDER PROTECTS SHARES ONLY WHEN ITS OWN ROW SAYS
SO (outside review by ChatGPT, R4 of 11 Dec 2026, question B1: the reader "keeps
unknown statuses" and "can put the original size in place of a missing
remaining size, which can overstate cover"). Both were read here and are true:
every order whose status was not one of six finished words was a working
order, and a sell stop with no remaining size counted its whole size. A stop
the broker was cancelling, one it had not accepted, one whose status was a word
this file does not know, and a stop of 100 shares of which 60 had filled all
read as full protection - on the Exit Plan's stop check, on the Today Action
Plan and, through the Exit Plan's page, in the risk watch's e-mails.
Now a SELL stop is counted under "stops" only when its row states
  - a status that names a working order: NEW, SUBMITTED, PRESUBMITTED,
    PENDING_SUBMIT, WORKING, PARTIALLY (filled) or REPLACED - the words the
    workbook's own reader has asked for since 27_Decision_Pages_v2 1.2.2, with
    REPLACED, IBKR's word for an order edited and still working (1.2.29); and
  - the shares it can still sell: its remaining size, or its size less what
    has filled when the remaining size is absent.
A stop that fails either test is kept under the new key "stops_unsure":
{SYM: [(price or None, shares, why)]} - it is not cover, and it is still an
order that may sell (a reader that looks for a stop left on a closed position
reads both keys). "why" is a fixed sentence with the broker's status word in
capitals; it names no share, amount or account. A stop with nothing left to
sell is dropped, as before. BUY orders and sell limits are read exactly as in
1.4.1 - an order that may hold cash still holds it whatever its status - and
every other key is unchanged. unsure_stops(cap, symbol) gives a symbol's rows.

1.4.1 [UNPRICED-BUY]: A BUY ORDER WITHOUT A USABLE PRICE LEAVES THE CASH UNKNOWN
(outside review by ChatGPT, 5 Dec 2026, finding 1, critical). reserved_usd()
added price x shares for every working buy and was "complete" whenever a
price was present, so a price of 0 or below - a market order reported with a
zero limit, a malformed field - held nothing or less than nothing, and the
plan pages showed that cash as free to spend. Now a working buy (read, or
unread and possibly a buy) whose price or share count is missing, zero or
negative adds nothing and makes the reservation incomplete: both plan pages
then do not use the broker's cash for funding (their existing path for an
order without a limit). Every other key and result is unchanged.

1.4.0: AN ORDER WHOSE DESCRIPTION CANNOT BE READ STILL HOLDS CASH (owner, 4 Dec
2026 20:07 Riyadh, passing on an outside audit, item E01). parse() took the
symbol and, through it, the whole order from IBKR's display text
("BUY 10 DEMO LMT 50.00"); an order whose text did not match was skipped. With
1,000 USD of cash, a working buy of 10 shares at 50 left 1,875 SAR on the plan
pages when its text read "BUY 10 DEMO ..." and 3,750 SAR when the same order -
same status, type, side, shares and limit - read "DEMO - 10 shares":
reserved_usd() counted only what parse() kept, and called itself complete.
Now an active order whose text cannot be read is kept under "unread":
[{"side", "type", "qty", "limit"}] from its structured fields (the capture
carries no symbol field, so it is not tied to a symbol). reserved_usd() adds
every unread order that is, or may be, a buy (side BUY, or no side) at its
limit, whatever symbols it is asked to skip - it may be one of them, so the
cash is understated rather than overstated - and reports incomplete when one
of them has no limit. "n_unread" counts them. Every other key is unchanged.

1.3.0: WHAT THE BROKER PAID FOR EACH POSITION. On 30 Nov three buys filled in
the US session; the portfolio ledger learned of them the next day, and until
then the Exit Plan - which reads its lots from that ledger - listed none of
them, so the risk watch, which reads the Exit Plan's page, did not watch them.
The capture already carries what a page needs to list such a position: IBKR
returns each position's average price and currency, and parse() kept only the
share count. parse() now also returns "lots": {SYM: {"qty", "avg", "ccy"}} for
every symbol that holds shares: the share count ("positions" as before), the
average price weighted over the symbol's rows (None unless every row carries
one), and the currency when every row agrees ("MIXED" when they do not, ""
when the capture does not say). The position's class is still not read: a
capture can omit it (10_My_Portfolio v1.5.23), and no Python page may come to
need it. Every other key is unchanged. The Exit Plan (1.9.0) is the reader.

1.2.0: A POSITION THE BROKER CLOSED TODAY. On 20 Nov the GTC stop on NMM filled
at the US open (17:30 Riyadh). The next captures still listed NMM - with
"position": 0.0 and the day's P&L - and parse() dropped every zero row, so the
plan pages only knew that NMM was "absent from the broker capture" and asked
for a check while every page still counted the shares. parse() now also
returns "closed_today": {SYM: {"day_pnl_usd", "price"}} - the zero rows that
carry a day's P&L (IBKR keeps a position closed during the session on the
list, at 0 shares, until the next day) - and "realized_usd", the balance's
realized P&L of the day. Every other key is unchanged: "positions" still
holds only the shares the account holds.

1.1.0: WHICH WORKING BUYS ARE DAY ORDERS. On 16 Nov a day order to buy (limit,
"Day") expired unfilled at the US close; the last capture of the session
(23:05 Riyadh) still listed it, and the plan pages read it as working until
the next capture. parse() now also returns "day_buys": {SYM: shares} - the
remaining shares of the working BUY orders whose time in force reads Day
(IBKR's "..., Day" in secondary_description). Every other key is unchanged,
so every reader of 1.0.0 reads the same values. An order whose time in force
cannot be read is not counted as a day order.

WHY (owner, 13 Nov 2026 11:51 Riyadh: "the action plan should be as per the cash
available on IBKR")
    The plan pages sized and checked their buys from the cash cell typed on the
    main page, then (1.6.0) from the workbook's cash ledger. Neither is the
    broker. A read-only capture of the broker account already exists: scheduled
    tasks write 'TFB_IBKR_Capture_<date>-<time>.json' (schema
    tfb.ibkr-capture/v1: the positions, balances and working orders exactly as
    IBKR returned them) to one Drive folder - daily at 08:40 Riyadh and every
    hour of the US and Tadawul sessions. The Apps Script pages read it; the
    Python pages (Daily Plan, Today Action Plan) could not, and showed "broker
    orders not read" from a tab last filled on 17 Oct.

WHAT
    latest(now)   -> the newest capture of the folder, parsed:
                     cash, settled cash, net value, positions, working SELL
                     stops and limits, working BUY orders. Never raises: an
                     unreadable capture is {"ok": False, "reason": ...}.
    parse(...)    -> pure; the same rejections as the workbook's reader (wrong
                     schema, a capture time in the future, or one that differs
                     from Drive's creation time by more than 10 minutes).

SAFETY
    Read-only: one Drive list and one Drive download, scope drive.readonly, with
    the service account the workflows already use. It never calls the broker.
    Nothing here prints an amount, a quantity or an account number: the log line
    carries the file name, its age and two counts.

ENV
    TFB_IBKR_CAPTURE_FOLDER_ID (the Drive folder; empty = not configured),
    TFB_IBKR_CAPTURE (on | off), GOOGLE_SHEETS_CREDENTIALS.
================================================================================
"""
from __future__ import annotations

import base64
import datetime as _dt
import json
import os
import re
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

__version__ = "1.6.0"

UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
SCHEMA = "tfb.ibkr-capture/v1"
PREFIX = "TFB_IBKR_Capture_"
MAX_BYTES = 400000
MAX_CLOCK_GAP_S = 600                                  # captured_at against Drive's creation time
FUTURE_SLACK_S = 300
_FOLDER_RE = re.compile(r"^[A-Za-z0-9_-]{10,200}$")
# An order that can no longer trade. Matched on the WHOLE status: "PARTIALLY_FILLED" is still working for its
# remaining shares (Codex P1, #972), and an unknown status is kept as working.
_DONE_RE = re.compile(r"^(FILLED|(API_?)?CANCELL?ED|EXPIRED|INACTIVE|REJECTED)$", re.I)
# 1.5.0 [COVER-CONFIRMED]: the statuses under which a sell stop is cover - searched in the whole status, as the
# workbook's reader does (dp2OrderActive_), after the words that end an order or put it in doubt.
# 1.5.1: an exact allowlist on the status reduced to its letters ("Partially Filled" -> PARTIALLYFILLED,
# "Pre-Submitted" -> PRESUBMITTED); a status that only contains one of these words (NOT_WORKING) is not cover.
_WORKING_STATUSES = frozenset({"NEW", "SUBMITTED", "PRESUBMITTED", "WORKING", "PARTIALLYFILLED", "REPLACED"})
# 1.6.0 [PROOF-OF-SALE]: the forms in which an order's row is proof. A number: digits, in threes if they are grouped at all ("1,000.5"; "1,0" is none).
_NUMBER = r"(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?"
_NUMBER_RE = re.compile(_NUMBER)
_KINDS = {"STOP": "STOP", "STP": "STOP", "STOPLIMIT": "STOP LIMIT", "STPLMT": "STOP LIMIT", "STOPLMT": "STOP LIMIT", "STPLIMIT": "STOP LIMIT",
          "LIMIT": "LIMIT", "LMT": "LIMIT", "MARKET": "MARKET", "MKT": "MARKET"}
_PRICES = {"STOP": 1, "STOP LIMIT": 2, "LIMIT": 1, "MARKET": 0}      # the prices that the words of an order of the kind may name
_KIND = r"(?:STP|STOP)(?:[ _](?:LMT|LIMIT))?|LMT|LIMIT|MKT|MARKET"
_GTC_RE = re.compile(r"GTC|GOOD[ -]TILL?[ -]CANCELL?ED", re.I)
_FIRST_RE = re.compile(r"\s*(buy|sell)\b(?:\s+(\S*\d\S*))?", re.I)      # what a description opens with, whatever follows it: the side, and the count if it names one
# "Sell 95 QQA": the shares, the name - a ticker, with its class of one letter or without - and at most the order's own terms behind it
_DESC_RE = re.compile(r"\s*(?:buy|sell)\s+%s\s+([A-Z0-9]{1,6}(?:[ .\-/][A-Z])?(?:\.US)?)(?:\s+((?:%s)\b.*))?\s*" % (_NUMBER, _KIND), re.I)
_TERMS_RE = re.compile(r"\s*(%s)\b(.*)" % _KIND, re.I)
_TAIL_RE = re.compile(r"\s+\S.*?\s((?:%s)\b.*)" % _KIND, re.I)        # the terms behind a name that is none: the first kind that stands there
_DID = {"SOLD": "Sell", "BOUGHT": "Buy"}                                  # how a finished row says its side
_AT_ONCE_RE = re.compile(r"IOC|FOK|IMMEDIATE[ -]OR[ -]CANCEL|FILL[ -]OR[ -]KILL")      # it trades at once or not at all: nothing of it goes on working
_WHOLE_TERM_RE = re.compile(r"GOOD[ -]TILL?[ -]CANCEL(?:L?ED)?|G T C|IMMEDIATE[ -]OR[ -]CANCEL|FILL[ -]OR[ -]KILL")
_DURATION_WORDS = frozenset("DAY DAYS GTC GTD GTX GTT DTC IOC FOK EXT EXTENDED HOURS HRS RTH OUTSIDE REGULAR TRADING SESSION TODAY GOOD TILL TIL UNTIL DATE TIME THE AND".split())      # what can speak of a time in force
_OVER = {"DAY": "it is a day order, and its session has closed since the capture",
         "": "its time in force is not stated in one plain word, and a session has closed since the capture"}
SESSION_OVER = frozenset(_OVER.values())                           # the reasons that stand on a stop once its session has closed


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def enabled() -> bool:
    return _env("TFB_IBKR_CAPTURE", "on").lower() not in ("off", "0", "false", "no")


def _num(v: Any) -> Optional[float]:
    if v is None or isinstance(v, bool):
        return None
    try:
        x = float(str(v).replace(",", "").strip())
    except ValueError:
        return None
    return x if x == x and abs(x) != float("inf") else None


def _time(v: Any) -> Optional[_dt.datetime]:
    """An ISO time with an explicit offset (or Z) as an aware datetime; None otherwise."""
    s = str(v or "").strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    m = re.match(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d+)?([+-]\d{2}:\d{2})$", s)
    if not m:
        return None
    try:
        return _dt.datetime.fromisoformat(m.group(1) + (m.group(2) or "")[:7] + m.group(3))
    except ValueError:
        return None


def symbol_of(base: str) -> str:
    """IBKR's bare symbol as the workbook writes it: 'DDI' -> 'DDI.US'; one that already has a suffix is kept."""
    s = str(base or "").strip().upper().replace(" ", ".")
    return s if "." in s else (s + ".US" if s else "")


def parse(capture: Any, created: Optional[_dt.datetime], now: _dt.datetime, name: str = "") -> Dict[str, Any]:
    """The capture as the plan pages use it. PURE.
    {"ok", "reason", "name", "as_of", "age_h", "cash_usd", "settled_usd", "nav_usd", "stock_usd",
     "positions": {SYM: qty}, "stops": {SYM: [(price, qty)]}, "limits": {SYM: [(price, qty)]},
     "buys": {SYM: [(limit or None, qty)]}, "day_buys": {SYM: qty} (1.1.0: the working buys that are day orders),
     "closed_today": {SYM: {"day_pnl_usd", "price"}} (1.2.0: a position at 0 shares that carries a day's P&L - the
     broker closed it during the session), "realized_usd" (1.2.0: the balance's realized P&L), "n_orders",
     "lots": {SYM: {"qty", "avg", "ccy"}} (1.3.0: per held symbol, the broker's average price - None unless every
     row carries one - and its currency; "MIXED" when the rows disagree),
     "stops_unsure": {SYM: [(price, qty, why)]} (1.5.0: the sell stops whose row does not confirm a working order
     with shares left to sell - not cover, and still orders that may sell; "stops" holds the confirmed ones only),
     "day_stops": {SYM: [(price, qty, "DAY" or "")]} (1.6.0: those of "stops" that are cover until the close alone),
     "buys_unsure": {SYM: qty} (1.6.0: the listed buys whose row does not prove a plain working order: they hold their cash and confirm nothing),
     "session_buys": {SYM: qty} (1.6.0: the plain ones that are not GTC in one plain word: from the next close on they are of that kind)}"""
    out: Dict[str, Any] = {"ok": False, "reason": "", "name": name, "as_of": None, "age_h": None, "cash_usd": None,
                           "settled_usd": None, "nav_usd": None, "stock_usd": None, "positions": {}, "stops": {},
                           "limits": {}, "buys": {}, "day_buys": {}, "closed_today": {}, "realized_usd": None,
                           "n_orders": 0, "lots": {}, "unread": [], "n_unread": 0, "stops_unsure": {},
                           "day_stops": {}, "session_buys": {}, "buys_unsure": {}}
    if not isinstance(capture, dict) or str(capture.get("schema")) != SCHEMA:
        out["reason"] = "capture schema not recognised"
        return out
    at = _time(capture.get("captured_at"))
    if at is None:
        out["reason"] = "capture time unreadable"
        return out
    if (at - now).total_seconds() > FUTURE_SLACK_S:
        out["reason"] = "capture time is in the future"
        return out
    if created is not None and abs((at - created).total_seconds()) > MAX_CLOCK_GAP_S:
        out["reason"] = "capture time disagrees with the file's creation time"
        return out
    bals = ((capture.get("balances") or {}).get("balances")) if isinstance(capture.get("balances"), dict) else None
    usd = base = None
    for b in bals or []:
        cc = str((b or {}).get("currency") or "").upper()
        if cc == "USD":
            usd = b
        elif cc == "BASE":
            base = b
    others = [b for b in bals or [] if str((b or {}).get("currency") or "").upper() not in ("USD", "BASE")
              and abs(_num((b or {}).get("cash_balance")) or 0.0) > 0.005]
    if others:
        out["reason"] = "capture holds cash in a currency other than USD"
        return out
    b = usd or base
    if not b:
        out["reason"] = "capture has no USD balance"
        return out
    cash, settled = _num(b.get("cash_balance")), _num(b.get("settled_cash"))
    if cash is None and settled is None:
        out["reason"] = "capture balance has no cash"
        return out
    out["cash_usd"] = cash if cash is not None else settled
    out["settled_usd"] = settled
    out["nav_usd"], out["stock_usd"] = _num(b.get("net_liquidation_value")), _num(b.get("stock_market_value"))
    out["realized_usd"] = _num(b.get("realized_pnl"))                                   # 1.2.0
    pos = (capture.get("positions") or {}).get("positions") if isinstance(capture.get("positions"), dict) else None
    if not isinstance(pos, list):
        out["reason"] = "capture has no positions list"
        return out
    closed: Dict[str, Dict[str, Optional[float]]] = {}
    held: Dict[str, List[Tuple[float, Optional[float], str]]] = {}                   # 1.3.0
    for p in pos:
        sym, q = symbol_of((p or {}).get("contract_description")), _num((p or {}).get("position"))
        if sym and q:
            out["positions"][sym] = out["positions"].get(sym, 0.0) + q
            held.setdefault(sym, []).append((q, _num((p or {}).get("average_price")),
                                             str((p or {}).get("currency") or "").strip().upper()))
        elif sym and q is not None:                                 # 1.2.0: 0 shares and a P&L for the day
            day = _num((p or {}).get("daily_pnl"))
            if day is not None and abs(day) > 0.005:
                closed[sym] = {"day_pnl_usd": day, "price": _num((p or {}).get("market_price"))}
    out["closed_today"] = dict((sym, v) for sym, v in closed.items() if sym not in out["positions"])
    for sym, rows in held.items():                                                  # 1.3.0: the broker's own cost
        priced = all(a is not None and a > 0 and q > 0 for q, a, _c in rows)
        ccys = set(r[2] for r in rows)
        out["lots"][sym] = {"qty": out["positions"][sym],
                            "avg": sum(q * a for q, a, _c in rows) / sum(q for q, _a, _c in rows) if priced else None,
                            "ccy": ccys.pop() if len(ccys) == 1 else "MIXED"}
    orders = (capture.get("orders") or {}).get("orders") if isinstance(capture.get("orders"), dict) else None
    if not isinstance(orders, list):
        out["reason"] = "capture has no orders list"
        return out
    alike = _look_alike(orders)
    for n, o in enumerate(orders):
        o = o or {}
        if _DONE_RE.match(re.sub(r"[\s-]+", "_", str(o.get("order_status") or "").strip())):
            continue
        row = _read_order(o)                                        # 1.6.0
        side, kind, sym, qty, why = row["side"], row["kind"], row["sym"], row["qty"], row["why"]
        if row["nothing_left"]:
            continue                                                # the row says that nothing is left to trade
        # 1.4.0: an order that cannot be read is kept from its structured fields; 1.6.0: whatever of it is not proved, with its security where that is known
        if not side or not sym or qty is None or (side == "SELL" and (kind not in ("STOP", "STOP LIMIT", "LIMIT") or row["torn"] or (kind == "LIMIT" and (why or n in alike or row["at_once"] or _status_doubt(o))))):
            if side != "SELL" and row["day"] and qty:               # what may be a purchase, and may have ended with its session: its cash is not known after the close
                name = sym or "AN UNREAD ORDER"
                out["day_buys"][name] = out["day_buys"].get(name, 0.0) + qty
            out["unread"].append(dict({"side": side, "type": str(o.get("order_type") or "").strip().upper(), "qty": qty, "limit": row["limit"]},
                                      **({"symbol": sym} if sym else {})))
            continue
        out["n_orders"] += 1
        if side == "BUY":
            out["buys"].setdefault(sym, []).append((row["limit"], qty))
            if row["day"]:                                          # 1.1.0
                out["day_buys"][sym] = out["day_buys"].get(sym, 0.0) + qty
            # 1.6.0: the most that it can still be, one whose terms contradict each other, one that names no most (a stop: only a plain market order may), or one whose status does not say that it works
            if why or row["torn"] or n in alike or row["at_once"] or _status_doubt(o) or (kind != "MARKET" and not (row["limit"] or 0) > 0):
                out["buys_unsure"][sym] = out["buys_unsure"].get(sym, 0.0) + qty
            elif row["force"] != "GTC":
                out["session_buys"][sym] = out["session_buys"].get(sym, 0.0) + qty
        elif kind != "LIMIT":
            doubt = " and ".join([*why, *_status_doubt(o), *(["another row has its order number"] if n in alike else []),      # 1.5.0 [COVER-CONFIRMED]
                                  *(["it trades at once or not at all"] if row["at_once"] else [])])
            if doubt:
                out["stops_unsure"].setdefault(sym, []).append((row["stop"], qty, doubt))
            else:
                out["stops"].setdefault(sym, []).append((row["stop"], qty))
                if row["force"] != "GTC":                           # 1.6.0
                    out["day_stops"].setdefault(sym, []).append((row["stop"], qty, row["force"]))
        else:
            out["limits"].setdefault(sym, []).append((row["limit"], qty))
    out["n_unread"] = len(out["unread"])                                            # 1.4.0
    out["as_of"] = at
    out["age_h"] = max(0.0, (now - at).total_seconds() / 3600.0)
    out["ok"] = True
    return believed_at(out, now)                                    # 1.6.0


def _blank(v: Any) -> bool:
    return v is None or not str(v).strip()


def _shares(v: Any) -> Tuple[bool, Optional[float]]:
    """1.6.0 (pure): (whether a field states something, the shares that it states). A field that states what is no count of shares - a word, a sum
    below zero, digits in odd groups, a truth value - states something, and no shares."""
    if v is None or (isinstance(v, str) and not v.strip()):
        return False, None
    if isinstance(v, str) and not _NUMBER_RE.fullmatch(v.strip()):
        return True, None
    x = _num(v)                                                     # a truth value, a list: none
    return True, x if x is not None and x >= 0 else None


def _price(v: Any) -> Optional[float]:
    """1.6.0 (pure): a price field; digits in odd groups ("5,5") are no price."""
    return None if isinstance(v, str) and "," in v and not _NUMBER_RE.fullmatch(v.strip()) else _num(v)


def _terms(text: str, side: str = "") -> Dict[str, Any]:
    """1.6.0 (pure): what one description says of the order's terms: {"kind": one of _PRICES or "", "prices": [...], or None where what stands there is
    no price, one too many, one out of its place, or where any word but the own side and a duration is said, "force": GTC, DAY, "" for nothing said, or "?" for anything that is not one plain word, "day": the word Day is in it (Day+Ext is another, as in 1.1.0), "at_once": IOC or FOK}."""
    m = _TERMS_RE.fullmatch(text)
    kind = _KINDS[re.sub(r"[^A-Z]", "", m.group(1).upper())] if m else ""
    rest = [w for w in re.split(r"[\s;]+|,(?!\d)", m.group(2) if m else text) if w]
    n = next((i for i, w in enumerate(rest) if not re.search(r"\d", w)), len(rest))
    prices = [(_num(w) or None) if _NUMBER_RE.fullmatch(w) else None for w in rest[:n]]
    said = " ".join(rest[n:]).upper()
    words = set(re.split(r"[\s!-/:-@\[-`{-~]+", _WHOLE_TERM_RE.sub(" ", said))) - {""}      # "Good Till Cancelled", "G T C", "Immediate or Cancel" and "Fill or Kill" are terms
    if words - _DURATION_WORDS - {side}:                            # a word of one letter, of another script, or with a digit in it is a word too
        prices = [None]                                             # another kind, a state, the other side, or any word that is no duration: "STP 90, MARKET"; "TRAILING STOP"; "STP 90, CANCELLED"; a sale's "STP 90, BUY"
    return {"kind": kind, "prices": None if None in prices or len(prices) > _PRICES.get(kind, 0) else prices,
            "force": "" if not said else "DAY" if said == "DAY" else "GTC" if _GTC_RE.fullmatch(said) else "?", "day": bool(re.search(r"(?<![A-Z+])DAY(?![A-Z+])", said)),
            "at_once": bool(_AT_ONCE_RE.search(said))}


def _identity(o: Dict[str, Any]) -> Dict[str, Any]:
    """1.6.0 (pure): what one row says of which order it is. A field that is absent, null or blank says nothing, and neither does a number of zero
    (client 0 is a client). The permanent number has two names."""
    def said(name: str) -> str:                                     # 1001, "01001" and 1001.0 are one number, and -1001 is another (an order that was bound); a truth value or a text is none
        word = "" if isinstance(o.get(name), bool) else str(o.get(name)).strip()
        return str(int(word.split(".")[0])) if re.fullmatch(r"[+-]?\d+(?:\.0+)?", word) else ""

    def number(*names: str) -> str:                                 # two names that say two numbers say none
        found = {said(k) for k in names} - {"", "0"}
        return found.pop() if len(found) == 1 else ""
    row = _read_order(dict(o, primary_description=re.sub(r"^\s*(Sold|Bought)\b", lambda m: _DID[m.group(1).upper()], str(o.get("primary_description") or ""), flags=re.I))
                      if str(o.get("order_status") or "").strip().upper() == "FILLED" else o)      # a finished row says "Sold 40 QQG": it covers nothing, and it is an order of that share
    return {"permanent": number("perm_id", "permanent_id"), "client": said("client_id"), "number": number("order_id"), "security": security_of(row["sym"]) if row["sym"] else "",
            "side": row["side"], "kind": row["kind"]}


def _two_orders(a: Dict[str, Any], b: Dict[str, Any]) -> bool:
    """1.6.0 (pure): whether what BOTH rows say makes them two orders. What one of them alone says distinguishes nothing. A permanent number is the
    order's own; an order number belongs to its client, so two clients, or two securities, have two orders under one number. Without a shared number
    only two sides, or a plain limit beside a stop, are two orders: an order that is amended keeps its number and changes its trigger, its limit, its
    size, its time in force, and a stop can become a stop limit."""
    if a["permanent"] and b["permanent"]:
        return a["permanent"] != b["permanent"]
    if a["security"] and b["security"] and a["security"] != b["security"]:
        return True
    if a["client"] and b["client"] and a["client"] != b["client"]:
        return True
    if a["number"] and b["number"]:
        return a["number"] != b["number"]
    if a["side"] and b["side"] and a["side"] != b["side"]:
        return True
    return {a["kind"], b["kind"]} in ({"LIMIT", "STOP"}, {"LIMIT", "STOP LIMIT"})


def _look_alike(orders: Sequence[Any]) -> set:
    """1.6.0 (pure): the places of the rows that another row may be the same order as: listed twice, or at two times. Neither proves what it says. A
    finished row counts: the same order cannot work and be cancelled."""
    rows = [_identity(o if isinstance(o, dict) else {}) for o in orders]
    return {n for n, a in enumerate(rows) if any(m != n and not _two_orders(a, b) for m, b in enumerate(rows))}


def _read_order(o: Dict[str, Any]) -> Dict[str, Any]:
    """1.6.0 [PROOF-OF-SALE] (pure): what the row of a working order proves. Its fields and its two descriptions are statements: each may be missing, and
    those that are there may not contradict each other.
      side: BUY, SELL or "" (it may be either); sym: the share or ""; kind: one of _PRICES or "" (none that is known, or two);
      qty: the shares that it may still trade, or None when nobody knows; nothing_left; why: [what of its shares does not hold together];
      limit: the most that a purchase can pay for a share, or None when nobody knows; stop: the trigger of a stop, or None;
      at_once: it is an IOC or a FOK, which trades at once and never goes on working; force: DAY, GTC, or "" for none, two, or no plain word; day: a purchase that may have ended with its session;
      torn: its kind or its prices contradict each other."""
    text, second = str(o.get("primary_description") or ""), str(o.get("secondary_description") or "")
    first = _FIRST_RE.match(text)
    a, b = o.get("side"), first.group(1).upper() if first else ""
    a = a.strip().upper() if isinstance(a, str) else "" if a is None else "?"        # a word, nothing, or something that is no word
    side = "" if a not in ("BUY", "SELL", "") or (a and b and a != b) else a or b
    m = _DESC_RE.fullmatch(text)
    tail = m or (_TAIL_RE.fullmatch(text[first.end():]) if first else None)
    said = [_terms((tail.group(2 if m else 1) or "") if tail else ""), _terms(second, side)]      # behind the name only a plain term stands

    typed = re.sub(r"[ _\-]", "", str(o.get("order_type") or "").upper())
    kinds = {x for x in (_KINDS.get(typed, "?"), *(t["kind"] for t in said)) if x}
    kind = kinds.pop() if len(kinds) == 1 and "?" not in kinds else ""
    field, limited = _price(o.get("limit_price")), o.get("limit_price") is not None and str(o.get("limit_price")).strip() != ""
    torn = len(kinds) > 0 or any(t["prices"] is None for t in said) or said[0]["force"] == "?"      # behind the name stand its terms, or it is another name
    stops = {t["prices"][0] for t in said if t["prices"] and t["kind"].startswith("STOP")}
    limits = {t["prices"][-1] for t in said if t["prices"] and (t["kind"] == "LIMIT" or len(t["prices"]) == 2)} | ({field} if limited else set())
    torn = torn or len(stops) > 1 or len(limits) > 1 or (kind in ("STOP", "MARKET") and bool(limits - {0.0}))
    if kind in ("LIMIT", "STOP LIMIT") and limited and (field is None or field <= 0):
        torn = True                                                 # a limit that is stated is a price
    limit = field if not torn or field is None or field <= 0 else None               # an unusable one stays as it came: reserved_usd() sees that it is none
    forces = {t["force"] for t in said if t["force"]}
    force = "GTC" if forces == {"GTC"} else "DAY" if forces == {"DAY"} else ""

    (rs, rem), (ts, tot), (cs, cum) = (_shares(o.get(k)) for k in ("remaining_shares_qty", "total_shares_qty", "cum_shares_qty"))
    ns, told = _shares(first.group(2)) if first else (False, None)
    left = round(tot - cum, 9) if tot is not None and cum is not None else None      # 1 less 0.8 is 0.2
    why, unstated = [], "its remaining shares are not stated"
    if (rs and rem is None) or (ts and tot is None) or (cs and cum is None) or (ns and told is None):
        why = ["its shares cannot be read"]
    elif (left is not None and left < 0) or (rem is not None and tot is not None and rem > (left if left is not None else tot)) or (rem is None and tot == 0) \
            or (told is not None and (rs or ts) and told not in (tot, rem, left)):
        why = ["its shares contradict each other"]
    elif rem is None and (left is None or side != "SELL"):
        why = [unstated]
    known = max([x for x in (rem, tot) if x], default=None)
    if side == "SELL" and why and why != [unstated] and known:
        known = max(known, told or 0.0)                             # counts that contradict each other: the most that any of them says
    nothing = rem == 0 or (side == "SELL" and not why and rem is None and left == 0)           # said so, or all of a sale has filled
    if side == "SELL":
        qty = known if why else rem or left
        if why == [unstated] and kind == "LIMIT":
            why = []                                                # its whole size counts against the shares held, as before
    else:                                                           # a purchase, or an order that may be one: what it states, or nobody knows
        qty = rem or known if not why or why == [unstated] else None
    return {"side": side, "sym": symbol_of(m.group(1)) if m else "", "kind": kind, "qty": qty, "nothing_left": nothing, "why": why, "limit": limit,
            "stop": stops.pop() if len(stops) == 1 else None, "force": force,
            "torn": torn or (side == "SELL" and forces >= {"DAY", "GTC"}),
            "day": force != "GTC" and any(t["day"] for t in said), "at_once": any(t["at_once"] for t in said)}


def _closed_between(a: _dt.datetime, b: _dt.datetime) -> bool:
    """1.6.0: a US session closed in (a, b], by the exchange's own table."""
    from scripts import us_sessions  # noqa: PLC0415
    d, last = a.astimezone(us_sessions.NEW_YORK).date(), b.astimezone(us_sessions.NEW_YORK).date()
    while d <= last:
        h = us_sessions.hours(d)
        if h and a < _dt.datetime(d.year, d.month, d.day, *h[1], tzinfo=us_sessions.NEW_YORK) <= b:
            return True
        d += _dt.timedelta(days=1)
    return False


def believed_at(cap: Dict[str, Any], now: Optional[_dt.datetime]) -> Dict[str, Any]:
    """1.6.0 PURE: the parsed capture as it can be believed at `now`. A purchase of "session_buys" goes to "buys_unsure" in the same way. A stop of "day_stops" is cover until a US session closes
    after the capture; from then on it is one of "stops_unsure": it may have ended with its session, and only a later
    capture says whether it works. The same capture again when no session has closed, or when it holds no such stop; a
    time that is not known is taken for one after the close. `cap` itself is never changed."""
    days, buys, at = (cap or {}).get("day_stops") or {}, (cap or {}).get("session_buys") or {}, (cap or {}).get("as_of")
    at = _time(at) if isinstance(at, str) else at
    if not (days or buys) or (at is not None and now is not None and not _closed_between(at, now)):
        return cap
    stops = {s: list(rows) for s, rows in (cap.get("stops") or {}).items()}
    unsure = {s: list(rows) for s, rows in (cap.get("stops_unsure") or {}).items()}
    for s, rows in days.items():
        for px, q, said in rows:
            hit = next((n for n, r in enumerate(stops.get(s) or []) if r[0] == px and r[1] == q), None)
            if hit is not None:
                del stops[s][hit]
                unsure.setdefault(s, []).append((px, q, _OVER.get(said, _OVER[""])))
    held = dict(cap.get("buys_unsure") or {})                        # a purchase of a closed session holds its cash, and is no working order until a later capture says so
    for s, q in buys.items():
        held[s] = held.get(s, 0.0) + q
    return dict(cap, stops={s: rows for s, rows in stops.items() if rows}, stops_unsure=unsure, day_stops={}, buys_unsure=held, session_buys={})


def _status_doubt(o: Dict[str, Any]) -> List[str]:
    """1.5.0 [COVER-CONFIRMED] (pure): why the status of an order does not confirm that it works; the finished ones are out already (_DONE_RE).
    1.6.0: the word itself, in the broker's spellings of it ("Pre-Submitted"): "NEW?" and "WORKING 0" are none."""
    said = o.get("order_status")
    status = re.sub(r"[\s-]+", "_", said.strip()).upper() if isinstance(said, str) else "" if said is None else "?"
    if not status:
        return ["its status is not stated"]
    if status.replace("_", "") not in _WORKING_STATUSES:
        return ["its status reads %s" % (re.sub(r"[^A-Z_]", "", status)[:24] or "a word that is not a status")]
    return []


def security_of(symbol: str) -> str:
    """1.6.0: the one word of a security (core/symbols/security.py) for a name of the capture: its QQA.C is the broker's "QQA C", a class and never
    an exchange. What is no name stays as it is: "QQA." is not QQA."""
    from core.symbols.security import security_key  # noqa: PLC0415
    k = str(symbol or "").strip().upper()
    if not re.fullmatch(r"[A-Z0-9]+(?:[ .\-/][A-Z0-9]+)*", k):
        return k
    return security_key(k + ".US" if re.fullmatch(r"[A-Z0-9]+\.[A-Z]", k) else k)


def sale_doubt(o: Dict[str, Any]) -> str:
    """1.6.0 (pure): why an unread order may be the sale of a holding: of the one that it names, or, when it names none, of any; "" for a purchase.
    Nobody may be told to place a stop on shares that such an order may sell."""
    if o.get("side") == "BUY":
        return ""
    return "its row proves no working stop" if o.get("symbol") else "its row names no share that can be read"


def by_security(cap: Dict[str, Any]) -> Dict[str, Any]:
    """1.6.0 PURE: the parsed capture with each security under one word, whatever its spellings: the broker writes QQA.B where the workbook has
    QQA-B.US, and QQAB.US is another company. The orders of two spellings stand together and their shares are added up; "spelt" keeps the
    capture's own name of each. A number that cannot be read makes no sum."""
    spelt: Dict[str, str] = {}
    lists: Dict[str, Dict[str, List[Any]]] = {p: {} for p in ("buys", "limits", "stops", "stops_unsure", "day_stops")}
    sums: Dict[str, Dict[str, Any]] = {p: {} for p in ("positions", "day_buys", "session_buys", "buys_unsure")}
    for part, into in lists.items():
        for name, rows in (cap.get(part) or {}).items():
            into.setdefault(security_of(name), []).extend(rows or [])
            spelt.setdefault(security_of(name), name)
    for part, add in sums.items():
        for name, v in (cap.get(part) or {}).items():
            k = security_of(name)
            was = add.get(k, 0.0)
            add[k] = was + v if _num(v) is not None and was is not None else None
            spelt.setdefault(k, name)
    closed = {security_of(name): v for name, v in (cap.get("closed_today") or {}).items() if not sums["positions"].get(security_of(name))}
    return dict(cap, **lists, **sums, closed_today=closed, spelt=spelt)


def unsure_stops(cap: Dict[str, Any], symbol: str) -> List[Tuple[Optional[float], float, str]]:
    """1.5.0 [COVER-CONFIRMED]: the sell stops listed on the symbol that are not confirmed as working cover:
    [(price or None, shares, why)]. Never part of stop_cover(); a reader that asks what may still sell reads both."""
    return list((cap.get("stops_unsure") or {}).get(symbol) or [])


def stop_cover(cap: Dict[str, Any], symbol: str) -> Tuple[Optional[float], float]:
    """(the LOWEST working stop price on the symbol, the shares its stop orders cover). (None, 0) without a stop;
    a stop order whose price could not be read counts its shares and gives no price."""
    rows = (cap.get("stops") or {}).get(symbol) or []
    prices = [px for px, _ in rows if px]
    return (min(prices) if prices else None), sum(q for _, q in rows)


def _usable(x: Any) -> bool:
    """1.4.1: a price or share count that can hold cash: a finite number above zero (NaN fails 0 < x)."""
    return isinstance(x, (int, float)) and not isinstance(x, bool) and 0 < x < float("inf")


def reserved_usd(cap: Dict[str, Any], skip: Any = ()) -> Tuple[float, bool]:
    """(USD held by working BUY orders on symbols not in `skip`, whether every such order had a usable price).
    1.4.0: plus every unread order that is or may be a buy (side BUY or none given) - its symbol is not known, so
    `skip` cannot leave it out; an unread one with no limit (or no share count) makes the answer incomplete.
    1.4.1: a price or share count that is missing, zero or negative adds nothing and makes the answer incomplete -
    such an order holds an amount nobody knows, never less than nothing."""
    total, complete = 0.0, True
    for sym, rows in (cap.get("buys") or {}).items():
        if sym in skip:
            continue
        for px, qty in rows:
            if _usable(px) and _usable(qty):
                total += px * qty
            else:
                complete = False
    for o in cap.get("unread") or []:                                                # 1.4.0
        if o.get("side") not in ("BUY", ""):
            continue
        if _usable(o.get("limit")) and _usable(o.get("qty")):
            total += o["limit"] * o["qty"]
        else:
            complete = False
    return total, complete


def _credentials_info() -> Optional[Dict[str, Any]]:
    raw = _env("GOOGLE_SHEETS_CREDENTIALS") or _env("GOOGLE_CREDENTIALS")
    if not raw:
        return None
    if not raw.startswith("{"):
        try:
            raw = base64.b64decode(raw).decode("utf-8", errors="replace").strip()
        except Exception:  # noqa: BLE001
            return None
    try:
        info = json.loads(raw)
    except ValueError:
        return None
    return info if isinstance(info, dict) else None


def _session() -> Any:
    from google.auth.transport.requests import AuthorizedSession  # noqa: PLC0415 - CI only
    from google.oauth2 import service_account  # noqa: PLC0415
    info = _credentials_info()
    if not info:
        raise RuntimeError("no service-account credentials")
    return AuthorizedSession(service_account.Credentials.from_service_account_info(
        info, scopes=["https://www.googleapis.com/auth/drive.readonly"]))


def latest(now: Optional[_dt.datetime] = None, session: Any = None, folder: Optional[str] = None,
           out: Optional[Callable[[str], None]] = None) -> Dict[str, Any]:
    """The newest capture of the folder, parsed. Never raises; {"ok": False, "reason": ...} when it cannot be used."""
    now = now or _dt.datetime.now(UTC)
    say = out or (lambda m: None)
    res: Dict[str, Any] = {"ok": False, "reason": "", "name": ""}
    folder = _env("TFB_IBKR_CAPTURE_FOLDER_ID") if folder is None else folder
    if not enabled():
        res["reason"] = "TFB_IBKR_CAPTURE is off"
        return res
    if not folder:
        res["reason"] = "capture folder not set (TFB_IBKR_CAPTURE_FOLDER_ID)"
        return res
    if not _FOLDER_RE.match(folder):
        res["reason"] = "capture folder id invalid"
        return res
    try:
        sess = session or _session()
        r = sess.get("https://www.googleapis.com/drive/v3/files", timeout=30, params={
            "q": "'%s' in parents and trashed = false and name contains '%s'" % (folder, PREFIX),
            "orderBy": "createdTime desc", "pageSize": 10, "fields": "files(id,name,createdTime,size)",
            "supportsAllDrives": "true", "includeItemsFromAllDrives": "true"})
        if r.status_code != 200:
            res["reason"] = "Drive list answered HTTP %d (is the capture folder shared with the service account?)" % r.status_code
            return res
        files = [f for f in (r.json().get("files") or [])
                 if str(f.get("name", "")).startswith(PREFIX) and str(f.get("name", "")).lower().endswith(".json")]
        if not files:
            res["reason"] = "no capture file visible in the folder (is it shared with the service account?)"
            return res
        f = files[0]
        res["name"] = str(f.get("name"))
        if int(f.get("size") or 0) > MAX_BYTES:
            res["reason"] = "capture size invalid"
            return res
        g = sess.get("https://www.googleapis.com/drive/v3/files/%s" % f["id"], timeout=30,
                     params={"alt": "media", "supportsAllDrives": "true"})
        if g.status_code != 200:
            res["reason"] = "Drive download answered HTTP %d" % g.status_code
            return res
        try:
            body = json.loads(g.content.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            res["reason"] = "capture is not JSON"
            return res
        res = parse(body, _time(f.get("createdTime")), now, res["name"])
    except Exception as e:  # noqa: BLE001 - the pages fall back to the workbook's own figures
        res["reason"] = "capture read failed (%s)" % type(e).__name__
        return res
    if res["ok"]:
        unsure = sum(len(rows) for rows in (res.get("stops_unsure") or {}).values())      # 1.5.0: a count, no name
        say("IBKR capture %s read: %.1f h old, %d position(s), %d working order(s)%s" % (
            res["name"], res["age_h"], len(res["positions"]), res["n_orders"],
            ", %d stop order(s) not confirmed as working" % unsure if unsure else ""))
    return res
