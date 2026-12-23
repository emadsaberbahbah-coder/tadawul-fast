#!/usr/bin/env python3
"""
scripts/paper_book.py
================================================================================
TFB Paper Book - eight ways to use the same money, scored on the same prices
--------------------------------------------------------------------------------
v1.9.1 (2026-12-23) - A ROW OF A TECHNICAL DAY IS NO ORDER OF ANY ARM
  WHY: ChatGPT's review of PR #1359 at 5b57d31b (P1-3). daily_plan 1.38.0 writes the names of a list whose evidence was
       not whole at the cut under the label "TECHNICAL DAY of the ...": no pick, no size. A pipeline row of such a day
       still carried "[observe] trial 15: 22 share(s), limit 50.50, stop 46", and arm L bought it.
  WHAT: arm_orders() leaves out every row whose labels begin with that label before it reads any order from it - the
       plan's own (A, F, J, K, P, Q, R), the upside arm's (B) and the trial's (L, M). parse_ledger() already takes no
       DIAGNOSTIC row. daily_plan 1.38.0 writes no trial and no upside-arm label on such a row either: the two together.
       Nothing else changes: a day that was not technical gives every arm the orders it gave.
  ROLLBACK: git revert (with daily_plan 1.38.0).
v1.9.0 (2026-12-22) - [SIZE] THE PLAN'S PICKS AT 10 % OF THE ARM EACH: ARMS P, Q AND R
  WHY: owner, 22 Dec 2026 02:16 Riyadh: fewer than ten holdings, so a trade of about a tenth of the account; the test
       can be measured without real cash. The plan sizes a pick so that its stop loses 1 % of the account and halves
       it in a falling shock: 16 of arm A's 17 filled orders were under a tenth. ChatGPT's review the same night:
       accept as an observe-only experiment, 1.00 % as the baseline and 1.25 % as the challenger, the loss measured
       at the highest price the order may pay with costs, and the picks the size rule leaves out recorded apart.
  WHAT: P, Q and R place A's own orders (the same names, days, limits, stops, exits, floor, fees and dividends) at
       SIZE_TARGET_PCT (10) % of the arm's value, in whole shares, SIZE_MAX_NAMES (9) names at most. A pick waits when
       whole shares or the arm's cash leave its ticket under SIZE_MIN_PCT (9) %, or when the loss at its stop - from
       the limit, both commissions counted - is over the arm's ceiling: 1.00 % (P), 1.25 % (Q), none (R, the owner's
       rule as said). A session's orders are decided before its open, in the plan's order; each keeps its place among
       the names and its cash at the limit whether or not it fills. The plan's half size in a falling shock is not applied. Two sections: the whole book (its
       outcomes were known when the arms were defined: a description), and the plans from SIZE_FROM (23 Dec 2026),
       fixed before the first of them. A table of what the size did (tickets, loss at the stop, names held, share
       invested, commission) and every pick an arm left out or filled differently from A, with both results.
       No arm of 1.8.0 changes; the L and M trial is untouched. TFB_PAPER_SIZE off (the code's default; 1.8.0 row for
       row) | on (the workflow).
v1.8.0 (2026-12-08) - [TRIAL] THE UPSIDE TRIAL: ARMS L (15 %) AND M (30 %), EVERY DAY COUNTED
  WHY: the outside review's second round of 8 Dec (CG-31, CG-34 to CG-38) and the reading of views 1.45.0: the Daily
       Plan's 30 % analyst-upside limit (daily_plan 1.30.0, 7 Dec) was chosen and scored on the same quarter, on 11
       trades, with less of the money invested; v_state_rank_trial leaves out a day whose list holds one name or
       none. Whether 30 % beats 15 % is not known. The trial was registered on 8 Dec 2026, before any trial day:
       docs/evidence/TFB_Preregistration_Upside_Trial_15_vs_30_2026-12-08.md.
  WHAT: the Daily Plan (1.35.0) labels, at each cut, the names it would buy with the limit at 15 % and at 30 % and
       nothing else changed ("[observe] trial 15: N share(s), limit Z, stop S"). Arm L buys the 15 % labels, arm M
       the 30 % labels: a DAY limit at the label's limit on the first US session after the cut, the label's stop, the
       book's horizon, floor, fees, entry-day stop and dividend rule - as arm A. A label is bought whatever the
       plan's later status of the row (both arms alike). A new section, THE UPSIDE TRIAL, from the first plan with a
       trial label: L, M, A and SPY side by side; each arm's average share invested (the same return on less money
       at risk is not the same result); the mean of M's daily change less L's over every session, a day of one name
       or of none included; and the registered reading - "collecting" until 240 sessions and 30 closed trades in
       each arm, with a first look at 120. The judgement is a paired block bootstrap of the daily difference
       (trial_interval: blocks of 10 sessions, 10,000 resamples, the 5th and 95th percentiles, a fixed seed) and a
       2-point limit on the worse largest fall. L and M are in no other section and change no other arm.
v1.7.0 (2026-12-08) - [STATUS-TIME] A PICK WITHDRAWN AFTER ITS ORDER WAS WORKING IS STILL AN ORDER; [AFFORD]
  WHY: the outside review's second round of 8 Dec (CG-33, CG-29), checked that day on this file and the archive.
       (1) Arm A (and F, J, K, which place its orders) read each PICK's LAST status of the day: an INVALIDATED pick
       was "not ordered". The plan refreshes that status through the US session, so a pick whose price fell to its
       stop AFTER the open - when its DAY limit order had already filled - read INVALIDATED that evening, and the
       book dropped the order and its loss: hindsight in favour of the plan. Read on 8 Dec: of 25 picks since
       10 Nov, 2 were INVALIDATED, both before their session's open (an earnings date; a withdrawal at 14:21
       Riyadh), so no result so far was changed by it - a fault waiting, not a wrong figure. The ledger keeps each
       status's time ("Status At (Riyadh)"); the archive did not.
       (2) A buy kept back the fee of the plan's whole order when the arm could afford only part of it (1.6.0 said
       so: an upper bound), so it could buy a share fewer than its cash paid for.
  WHAT: (1) TFB_PAPER_STATUS_TIME on (workflow) | off (the code's default = 1.6.0). An INVALIDATED pick whose
       status time is at or after the regular open of its order's session was already working at the open: the
       order is placed and simulated like any other (its result says when it was withdrawn). Withdrawn before
       that open, or with no status time: not ordered, as before. The archive gains a column, status_at (the
       table is widened once by this script; a table that cannot be widened is loaded without it and the page
       says so). (2) A buy is the most whole shares the arm's cash over its floor pays for, each count with its own
       fee. With a flat fee the count is 1.6.0's.
v1.6.0 (2026-12-08) - [FEE-SCHEDULE] EACH ORDER PAYS THE BROKER'S OWN SCHEDULE
  WHY: owner, 8 Dec 2026 14:37 Riyadh, the broker's commission table (Derayah Global): US shares USD 0.0199 a share,
       USD 1.99 at least an order, plus 15 % VAT (its own example: 100 shares, 1.99 + 0.30 VAT = 2.29). The Daily
       Plan's cost check reads exactly that (daily_plan 1.25.0, TFB_PLAN_FEE_*); this book charged one flat amount an
       order - the account's median per order from _IBKR_Fills, else 1.99 without VAT - so an order of 300 shares
       paid what an order of 20 pays, and the default left the VAT out.
  WHAT: TFB_PAPER_FEE schedule (workflow) | flat (the code's default = 1.5.0): an order of n shares pays
       max(TFB_PLAN_FEE_MIN_USD, TFB_PLAN_FEE_PER_SHARE_USD x n) x (1 + TFB_PLAN_FEE_VAT_PCT / 100) - the Daily
       Plan's Variables, one schedule for both - at USD 3.75, on every buy and sale of every arm (A, B, E, F, J and
       K, the index trades of K, and D's one SPY order). The account's median from _IBKR_Fills is still read and
       named on the page beside the schedule, as a check. The arms buy US listings only (daily_plan 1.33.0); a
       share bought elsewhere would pay 0.199 % with a higher minimum, which this schedule does not model.
v1.5.0 (2026-12-08) - [REAL] A STOP ON THE DAY OF THE BUY; DIVIDENDS AS THE ACCOUNT KEEPS THEM
  WHY: the outside review of 8 Dec (CG-3, CG-7), checked that day against this file: (1) the stops of a session were
       read for the positions held at its open only - a position bought that session was first checked the next
       day, so a buy that fell through its stop on the day it was bought was carried a night longer than the order
       at the broker would allow; (2) every position, SPY included, grew by the full dividend through the adjusted
       close (adj_close / close), while the account - a Saudi resident's - keeps 70 % of a US dividend: the book
       showed more money than the account would hold.
  WHAT: (1) TFB_PAPER_ENTRY_STOP on (workflow) | off (the code's default = 1.4.0): a position bought at a session's
       open whose session low reaches its stop is sold at the stop that session ("stopped the day it was bought").
       A daily bar cannot say whether the low came before or after the fill; the book takes the account's worst
       case. (2) TFB_PAPER_DIV_KEEP_PCT (the code's default 100 = 1.4.0; the workflow 70): the part of a dividend
       the account keeps. A position's growth by its dividends - the adjusted close over the close since it was
       bought - counts that part of the step only: g -> 1 + (g - 1) x keep. Every arm, SPY and the index of arm K
       alike, so the arms stay comparable; a foreign issuer whose dividend carries no US tax is read at the same
       rate (the conservative side). The page names both rules.
v1.4.0 (2026-12-03) - EACH ARM ON THE MARKET'S RISING AND FALLING DAYS; ARM K, IDLE CASH IN THE INDEX
  WHY: owner, 3 Dec 2026 15:02 Riyadh (in Arabic: has the system become better - holding in a fall and rising more
       than the market in a rise?) and 15:08 (look for better opportunities and redesign so the return is above the
       market's). The real account, day by day against SPY since its funding: about a quarter of a rising day and a
       third of a falling day, and about a third of it (cash and one name under a cash offer) cannot rise with the
       market at all. The page showed each arm's return and never how it behaved on the two kinds of day, which is
       how the goal is stated; and nothing measured what the plan's unused cash costs when the market rises.
  WHAT: (a) a section, EACH ARM ON THE MARKET'S RISING AND FALLING DAYS: per arm the average day when SPY rose, the
       average day when it fell, and the share of each the arm took; it reads "too few days" under 10 of each, and
       says only which share is larger. (b) An eighth arm, K: A's own orders, exits and cash floor, with the cash
       above the floor held in SPY. Every index trade is at a session's open, on what was known before it: cash is
       raised for the day's orders at their limits whether or not they fill later (a DAY limit order needs its cash),
       what is left over the floor is bought in whole shares, each trade pays the commission, and a purchase whose
       commission is over 0.25 % of it waits. Nothing about A to J changes.
  OBSERVE ONLY: no order, plan, gate or other page reads this.
  LOGS: counts only, as before.

v1.3.1 (2026-12-03) - A LOT SOLD BEFORE THE BOOK STARTS IS NOT A NAME WITHOUT PRICES
  WHY: the first run of 1.3.0 on main (3 Dec) printed "1 of 35 name(s) without bars" and the page's note "1 name(s)
       have no price bars: their orders read 'no price bar'". No order was without a bar: all 23 ordered names had
       47. 1.3.0 moved the start of the price read from 10 to 45 days before the first plan, and the same date also
       chose which lots of the cost-basis ledger to read prices for - so lots sold weeks before the book starts were
       asked for, and one of them has no bars in the archive. No arm reads such a lot (C holds the lots of the start
       day), so no result changed; the note was wrong.
  WHAT: the lots whose prices are read are again those not sold by 10 days before the first plan (LOTS_DAYS), as
       before 1.3.0; the bars are still read from 45 days before it (HISTORY_DAYS). The note now says what it
       counts: names of an order or a holding. Nothing in any arm changes.

v1.3.0 (2026-12-03) - ARM J, THE SAME ENTRIES SOLD UNDER THEIR 21-SESSION AVERAGE; THE TRADES IN MONEY
  WHY: owner, 3 Dec 2026 13:07 Riyadh (an external growth review added to the assessment) and 13:13 (if any other
       update is required, make it). The review's exit - hold a name while it closes above its 21-session average,
       leave when it closes under - was read back on TFB's own bullish calls the same day: fewer and smaller losses,
       fewer wins, a lower mean over 21 sessions and a higher one over 63. A read-back is hindsight; nothing measured
       the exit forward on the plan's own picks, and nothing showed an arm's result in money a trade.
  WHAT: a seventh arm, J, places A's own orders - the same picks, shares, DAY limit, stop, session and cash floor -
       and leaves differently. From the session after the fill, the first close under the average of its last 21
       closes (dividend-adjusted, on one price basis) sells at the NEXT session's open: the price an order placed
       after that close would get. The stop is A's. J has no horizon: a name that stays above its average is held.
       With fewer than 21 closes the average is not read that session. The page gains J in the whole-book window, in
       the orders and in the daily values, and two sections. A AGAINST J: of the entries both arms bought at the same
       shares, what each exit closed, won and earned, and the sessions held; it reads "too few orders" under 20. An
       entry both bought at different shares is left out and counted on its own (Codex P2 on #1150).
       THE CLOSED TRADES OF EACH BUYING ARM, in money: the average gain, the average loss, the share of all gains
       the three largest made, and the result without them. The bars are read from 45 days before the first plan
       (10 before), so the first positions have their 21 closes. Nothing about A, B, C, D, E or F changes.
  OBSERVE ONLY: no order, plan, gate or other page reads this.
  LOGS: counts only, as before.

v1.2.0 (2026-11-30) - ARM F, THE SAME PICKS AT THE PLAN'S ENTRY PRICE
  WHY: owner, 30 Nov 2026 12:04 Riyadh (is the buying price the best, or is a further fall expected) and 13:13 (in
       Arabic: yes, start all the required improvements). On 30 Nov the day's orders were moved from the top of the
       entry zone (the entry x 1.01, A's limit) down to the plan's entry price. Nothing measured which limit earns more:
       a lower limit pays less on a fill and misses the picks that never come back to it.
  WHAT: a sixth arm, F, places A's own orders - the same picks, shares, stop, session, cash floor and exits - with the
       DAY limit at the plan's entry price. The page gains F in the whole-book window, in the orders and in the daily
       values, and one new section, A AGAINST F: of the picks both arms tried, how many each filled, what each earned,
       what the picks only A filled did afterwards, and how much less F paid where both filled. It reads "too few
       orders" under 20 picks tried by both. A pick one arm's cash bought short of the plan's shares is left out and
       counted (Codex P2 on #1131): unequal shares are never compared. Nothing about A, B, C, D or E changes (their windows keep their arms).
  OBSERVE ONLY: no order, plan, gate or other page reads this; the limit the Today Action Plan prints is unchanged.
  LOGS: counts only, as before.

v1.1.0 (2026-11-29) - ARM E, THE REBOUND LIST
  WHY: owner, 29 Nov 2026 11:26 Riyadh (in Arabic: are there names that fell a lot and should rise more soon; about 14
       investable names out of more than 6,000 - can the system not read the opportunities?) and 11:32 (in Arabic: go ahead) to arm E.
  WHAT: a fifth arm, E, buys on paper the names scripts/rebound_watch.py 1.0.0 froze for it in BigQuery
       rebound_watch_log (arm_e: the top of the day's list by analyst upside, US names 20-50 % under their 52-week
       high) - its frozen shares, its DAY limit (the price x 1.01) and its stop, on the first US session after the
       cut, under the same fill, cash-floor, stop and horizon rules as A and B. When two lists reach the same session
       (a US holiday), the newer list's orders are the ones placed. The page gains a third window, all five arms from
       the first rebound list, and E's orders and daily values. Nothing about A, B, C or D changes.
  LOGS: counts only, as before.

v1.0.0 (2026-11-29)
  WHY: owner, 28 Nov 2026 01:02 Riyadh (in Arabic: at least 5 % a month on the capital, in all cases, or stop before
       the losses grow) and the external audit of 28 Nov: a rule earns money only when it beats doing nothing and the
       index on the same cash, after the account's own costs. Build 5 of the 28 Nov plan: "the paper book".
  WHAT, each run (after the bars and the index series are archived, and on dispatch):
    1. the plans: every row of the _Daily_Plan ledger (30 days kept there) is copied into BigQuery paper_book_plans
       (today's snapshot partition, rewritten), and the plans are read back from all snapshots, the newest copy of each
       (plan day, kind, symbol) winning - so a plan the ledger has dropped is still scored;
    2. four arms, each starting with the same capital (TFB_PAPER_START_SAR) on the session before the first plan:
         A  the Daily Plan as cut: each PICK whose status is OPEN, WAIT or EXECUTED, the plan's shares, a DAY limit at
            the top of its entry zone on the first US session after the cut, the plan's stop;
         B  the upside arm: the names labelled "[observe] upside arm: N share(s) at P" (daily_plan 1.13.0 and later),
            N shares, a DAY limit at P x 1.01 (the plan's own zone top), a stop TFB_PAPER_STOP_PCT under P;
         C  doing nothing: the capital spread over the holdings of that day (the cost-basis ledger's active lots, by
            their value at that close) and held - no trade, no cost;
         D  SPY: the capital in whole SPY shares at that close, one commission, held;
    3. the fills, never better than a real order could get: the open when it is at or under the limit (and above the
       stop), else the limit when the session's low reached it (never the day's low), else no fill - kept with its
       reason; an arm buys only with its own cash above TFB_PAPER_FLOOR_PCT of its value, fewer shares when short;
    4. the exits: the stop from the session after the fill (the open when it gapped under the stop, else the stop),
       else the close of the TFB_PAPER_HORIZON-th session after the fill;
    5. the value each US session close, with dividends (each position grows by its adjusted-close factor), the
       commission of every order (the account's median per order from _IBKR_Fills, else 1.99 USD), USD at 3.75;
    6. the page Paper_Book: per arm the value now, the return, the months at 5 % and 8 %, the worst month, the largest
       fall from a peak, the orders and their results, and the daily values - for the whole book and again from the
       first day with an upside arm, where all four start together.
     Codex P2s on #1119, fixed before the merge: the session runs in its order (a gap under a stop at the open,
     then the opening buys with the cash already there, then the stops and the horizon); no position is carried
     across a price-basis change of v_bars_clean (it closes at its last close before it); no read that fills a
     result page is scored (smaller price batches, the plan history read bounded to the rows it needs).
  RESEARCH ONLY: nothing here places an order, changes a plan, a gate or a page other than its own tab.
  LOGS: the repository's run logs are public, so the job prints counts only - never a symbol, a quantity or an amount.
  ROLLBACK: repository Variable TFB_PAPER_BOOK=off (nothing read, nothing written).

ENV
    DEFAULT_SPREADSHEET_ID, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET (tfb_archive),
    TFB_BQ_LOCATION (US), TFB_PAPER_BOOK (on | off), TFB_PAPER_START_SAR (80000), TFB_PAPER_HORIZON (21 sessions),
    TFB_PAPER_STOP_PCT (8), TFB_PAPER_FLOOR_PCT (10). Arm E reads BigQuery rebound_watch_log (none yet: no E orders).
Exit: 0 written (or computed in a dry run, or switched off), 1 the page was written but the plans were not archived,
      2 a read or the write failed.

Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import argparse
import datetime as _dt
import math
import os
import re
import statistics
import sys
import time
from decimal import Decimal
from fractions import Fraction
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

__version__ = "1.9.1"

UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
TAB = "Paper_Book"
LEDGER_TAB = "_Daily_Plan"
COST_TAB = "_Portfolio_CostBasis"
FILLS_TAB = "_IBKR_Fills"
TABLE = "paper_book_plans"
REBOUND_TABLE = "rebound_watch_log"               # 1.1.0: arm E's frozen orders (scripts/rebound_watch.py)
WIDTH = 16
FX = {"USD": 3.75, "SAR": 1.0}
DEFAULT_COMMISSION_USD = 1.99
SPY = "SPY"
ARMS = ("A", "B", "C", "D", "E", "F", "J", "K")
BUYING = ("A", "B", "E", "F", "J", "K")
LIMIT_MIN_ORDERS = 20                             # 1.2.0: A against F is read from this many picks tried by both
EXIT_MIN_ORDERS = 20                              # 1.3.0: A against J is read from this many entries bought by both
AVG_SESSIONS = 21                                 # 1.3.0: arm J leaves under the average of this many closes
HISTORY_DAYS = 45                                 # 1.3.0: days of bars read before the first plan (21 closes: about 30)
SWEEP_COST_PCT = 0.25                             # 1.4.0: arm K buys the index only when the commission is at most this
CAPTURE_MIN_DAYS = 10                             # 1.4.0: rising and falling days are read from this many of each
LOTS_DAYS = 10                                    # 1.3.1: a lot sold earlier than this before the first plan is not read
ARM_NAME = {"A": "A - the Daily Plan as cut", "B": "B - the upside arm", "C": "C - doing nothing (the holdings)",
            "D": "D - SPY", "E": "E - the rebound list",
            "F": "F - the Daily Plan at its entry price",
            "J": "J - the Daily Plan, out under its %d-session average" % AVG_SESSIONS,
            "K": "K - the Daily Plan, idle cash in the index",
            "L": "L - the plan at an upside of 15 % (trial)", "M": "M - the plan at an upside of 30 % (trial)",
            "P": "P - 10 % a name, 1.00 % at most lost at its stop", "Q": "Q - 10 % a name, 1.25 % at most lost at its stop",
            "R": "R - 10 % a name, whatever its stop loses (the owner's rule)"}
ORDER_STATUSES = ("OPEN", "WAIT", "EXECUTED")
# 1.8.0 [TRIAL]: the registered upside trial (docs/evidence/TFB_Preregistration_Upside_Trial_15_vs_30_2026-12-08.md).
# Every figure here was fixed on 8 Dec 2026, before the first trial day: none is a Variable.
TRIAL_ARMS = ("L", "M")                           # L = 15 % (the control), M = 30 % (the challenger)
TRIAL_ARM_OF = {"15": "L", "30": "M"}
TRIAL_RE = re.compile(r"\[observe\] trial (15|30): (\d+) share\(s\), limit ([0-9][0-9,]*(?:\.[0-9]+)?), "
                      r"stop ([0-9][0-9,]*(?:\.[0-9]+)?)")
TRIAL_LOOK = 120                                  # sessions: a first look, no judgement
TRIAL_FINAL = 240                                 # sessions: the judgement
TRIAL_MIN_TRADES = 30                             # closed trades in each arm before the judgement
TRIAL_BLOCK = 10                                  # sessions a block of the bootstrap
TRIAL_RESAMPLES = 10000
TRIAL_SEED = 20261208
TRIAL_DD_PP = 2.0                                 # M may not fall more than this many points deeper than L
# 1.9.0 [SIZE]: fixed on 22 Dec 2026 before the first forward plan; none is a Variable
SIZE_ARMS = ("P", "Q", "R")
SIZE_LOSS_PCT: Dict[str, Optional[float]] = {"P": 1.0, "Q": 1.25, "R": None}   # the most a stop may lose, % of the arm
SIZE_TARGET_PCT = 10.0                            # a name's ticket, % of the arm's value
SIZE_MIN_PCT = 9.0                                # under this share the pick waits
SIZE_MAX_NAMES = 9
SIZE_FROM = _dt.date(2026, 12, 23)                # the first plan day of the forward window
SIZE_WAITS = (("ticket", "ticket under 9 %"), ("loss", "loss at the stop over the ceiling"),
              ("names", "nine names held"), ("cash", "cash"))
UPSIDE_RE = re.compile(r"\[observe\] upside arm: (\d+) share\(s\) at ([0-9][0-9,]*(?:\.[0-9]+)?)")
TECHNICAL = "TECHNICAL DAY"                         # 1.9.1: scripts/plan_publication.py TECHNICAL - how a row of a technical list begins its labels
_ID_RE = re.compile(r"^[A-Za-z0-9_\-]+$")
_SYM_RE = re.compile(r"^[A-Z0-9][A-Z0-9.\-=^]{0,19}$")
_SLEEP = time.sleep
MAX_READ = 5000                                   # evidence_board.bq_query reads one result page of 5,000 rows
_F = "FLOAT"
SCHEMA: List[Dict[str, str]] = [
    {"name": "snapshot_date", "type": "DATE", "mode": "REQUIRED", "description": "UTC date of the run that copied the row"},
    {"name": "captured_at", "type": "TIMESTAMP", "mode": "REQUIRED", "description": "when the row was copied"},
    {"name": "plan_date", "type": "DATE", "mode": "REQUIRED", "description": "the plan's day (Riyadh)"},
    {"name": "cut_at", "type": "STRING", "mode": "NULLABLE", "description": "when the plan was cut, Riyadh YYYY-MM-DD HH:MM"},
    {"name": "cut_quality", "type": "STRING", "mode": "NULLABLE", "description": "VERIFIED | UNVERIFIED"},
    {"name": "kind", "type": "STRING", "mode": "REQUIRED", "description": "PICK | PIPELINE"},
    {"name": "rank", "type": "INTEGER", "mode": "NULLABLE", "description": "the engine's rank"},
    {"name": "symbol", "type": "STRING", "mode": "REQUIRED", "description": "TFB symbol"},
    {"name": "ccy", "type": "STRING", "mode": "NULLABLE", "description": "currency"},
    {"name": "entry", "type": _F, "mode": "NULLABLE", "description": "the plan's entry price"},
    {"name": "zone_low", "type": _F, "mode": "NULLABLE", "description": "entry zone, low"},
    {"name": "zone_high", "type": _F, "mode": "NULLABLE", "description": "entry zone, high (the limit)"},
    {"name": "qty", "type": "INTEGER", "mode": "NULLABLE", "description": "the plan's shares"},
    {"name": "stop", "type": _F, "mode": "NULLABLE", "description": "the plan's stop"},
    {"name": "labels", "type": "STRING", "mode": "NULLABLE", "description": "the plan's labels (the upside arm's among them)"},
    {"name": "status", "type": "STRING", "mode": "NULLABLE", "description": "the plan's last status of the day"},
    {"name": "status_reason", "type": "STRING", "mode": "NULLABLE", "description": "why"},
    {"name": "run_id", "type": "STRING", "mode": "NULLABLE", "description": "GitHub Actions run id"},
    # 1.7.0 [STATUS-TIME]: the last column, so the table of 1.6.0 is this schema less its end (widen_table)
    {"name": "status_at", "type": "STRING", "mode": "NULLABLE",
     "description": "when the status was set, Riyadh YYYY-MM-DD HH:MM (the ledger's 'Status At (Riyadh)')"},
]
SCHEMA_160 = SCHEMA[:-1]                           # the archive before 1.7.0
BQ_API = "https://bigquery.googleapis.com/bigquery/v2"
SPEC = (SCHEMA, "snapshot_date", ["plan_date", "symbol"],
        "TFB Daily Plan rows copied each run by scripts/paper_book.py (one snapshot partition per day), so the paper "
        "book scores plans after the 30-day ledger drops them. Research only.")


# ----------------------------------------------------------------------------- #
# Small helpers
# ----------------------------------------------------------------------------- #
def _out(msg: str) -> None:
    print("[paper_book %s] %s" % (__version__, msg), flush=True)


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def _env_num(name: str, default: float, lo: float, hi: float) -> float:
    try:
        v = float(_env(name, str(default)))
    except ValueError:
        return default
    return v if lo <= v <= hi else default


def enabled() -> bool:
    return _env("TFB_PAPER_BOOK", "on").lower() not in ("off", "0", "false", "no")


def text(v: Any) -> str:
    return str(v if v is not None else "").strip()


def num(v: Any) -> Optional[float]:
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v) if v == v and not math.isinf(v) else None
    s = str(v).replace(",", "").replace("\u2212", "-").strip()
    m = re.search(r"-?\d+(?:\.\d+)?", s)
    return float(m.group(0)) if m else None


def day(v: Any) -> Optional[_dt.date]:
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})", text(v))
    if not m:
        return None
    try:
        return _dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except ValueError:
        return None


def riyadh_time(v: Any) -> Optional[_dt.datetime]:
    """'2026-11-29 09:21' (Riyadh) -> an aware datetime; a bare date reads as 00:00."""
    d = day(v)
    if d is None:
        return None
    m = re.search(r"\d{4}-\d{2}-\d{2}[ T](\d{1,2}):(\d{2})", text(v))
    hh, mm = (int(m.group(1)), int(m.group(2))) if m else (0, 0)
    return _dt.datetime(d.year, d.month, d.day, hh, mm, tzinfo=RIYADH)


def tfb_symbol(s: Any) -> str:
    """A plain ticker reads as a US listing (TICKER.US), as everywhere in TFB."""
    x = text(s).upper()
    return x + ".US" if x and x.isalnum() and "." not in x else x


def ccy_of(symbol: str, ccy: Any = "") -> str:
    c = text(ccy).upper()
    if c:
        return c
    return "SAR" if symbol.endswith(".SR") else "USD"


def ny_open(d: _dt.date) -> _dt.datetime:
    """The regular US open of session d, in UTC (09:30 New York; the US daylight-saving rules)."""
    try:
        from zoneinfo import ZoneInfo  # noqa: PLC0415
        ny = ZoneInfo("America/New_York")
        return _dt.datetime(d.year, d.month, d.day, 9, 30, tzinfo=ny).astimezone(UTC)
    except Exception:  # noqa: BLE001 - no tz database: the second Sunday of March to the first Sunday of November
        mar = _dt.date(d.year, 3, 8 + (6 - _dt.date(d.year, 3, 8).weekday()) % 7)
        nov = _dt.date(d.year, 11, 1 + (6 - _dt.date(d.year, 11, 1).weekday()) % 7)
        hour = 13 if mar <= d < nov else 14
        return _dt.datetime(d.year, d.month, d.day, hour, 30, tzinfo=UTC)


def ordinal(n: int) -> str:
    return "%d%s" % (n, "th" if 10 <= n % 100 <= 20 else {1: "st", 2: "nd", 3: "rd"}.get(n % 10, "th"))


def pct(a: Optional[float], b: Optional[float]) -> Optional[float]:
    return None if a is None or not b else (a / b - 1.0) * 100.0


def fmt(v: Optional[float], nd: int = 2, sign: bool = False) -> str:
    if v is None:
        return ""
    return ("{:" + ("+" if sign else "") + ",." + str(nd) + "f}").format(v)


# ----------------------------------------------------------------------------- #
# Inputs: the plans, the holdings, the commission
# ----------------------------------------------------------------------------- #
LEDGER_HEADERS = ("Plan Date", "Cut At (Riyadh)", "Source Render", "Cut Quality", "Kind", "Rank", "Symbol", "Name",
                  "Market", "Sector", "Ccy", "Entry", "Zone Low", "Zone High", "Qty", "Alloc SAR", "Stop", "TP1",
                  "TP2", "Risk SAR", "Score", "ROI 12M %", "Labels", "Waiting For", "Status", "Status Reason",
                  "Last Price", "Status At (Riyadh)")


def parse_ledger(values: Sequence[Sequence[Any]]) -> List[Dict[str, Any]]:
    """The _Daily_Plan ledger as plan rows (the daily_plan 1.x header; anything else reads as no row)."""
    rows = list(values or [])
    if not rows or tuple(text(c) for c in rows[0][:len(LEDGER_HEADERS)]) != LEDGER_HEADERS:
        return []
    out = []
    for r in rows[1:]:
        d = {LEDGER_HEADERS[i]: (r[i] if i < len(r) else "") for i in range(len(LEDGER_HEADERS))}
        pd, kind, sym = day(d["Plan Date"]), text(d["Kind"]).upper(), text(d["Symbol"]).upper()
        if pd is None or kind not in ("PICK", "PIPELINE") or not _SYM_RE.match(sym):
            continue
        qty = num(d["Qty"])
        out.append({"plan_date": pd.isoformat(), "cut_at": text(d["Cut At (Riyadh)"]),
                    "cut_quality": text(d["Cut Quality"]).upper(), "kind": kind,
                    "rank": int(num(d["Rank"])) if num(d["Rank"]) is not None else None, "symbol": sym,
                    "ccy": ccy_of(sym, d["Ccy"]), "entry": num(d["Entry"]), "zone_low": num(d["Zone Low"]),
                    "zone_high": num(d["Zone High"]), "qty": int(qty) if qty is not None else None,
                    "stop": num(d["Stop"]), "labels": text(d["Labels"]), "status": text(d["Status"]).upper(),
                    "status_reason": text(d["Status Reason"]),
                    "status_at": text(d["Status At (Riyadh)"])})                   # 1.7.0 [STATUS-TIME]
    return out


def widen_table(session: Any, project: str, dataset: str, table: str, schema: Sequence[Dict[str, str]]) -> bool:
    """1.7.0: add to `table` the NULLABLE columns at the end of `schema` it does not have yet (one tables.patch).
    True when the table then carries the schema; False - and nothing changed - when its columns are not the
    schema's first ones name for name, when a missing column is not NULLABLE, or when the patch is refused."""
    url = "%s/projects/%s/datasets/%s/tables/%s" % (BQ_API, project, dataset, table)
    try:
        got = session.get(url, timeout=60)
        if getattr(got, "status_code", 0) != 200:
            return False
        have = [text(f.get("name")) for f in (((got.json() or {}).get("schema") or {}).get("fields") or [])]
        want = [f["name"] for f in schema]
        if have == want:
            return True
        if not have or have != want[:len(have)] or any(f.get("mode") != "NULLABLE" for f in schema[len(have):]):
            return False
        done = session.patch(url, json={"schema": {"fields": list(schema)}}, timeout=60)
        return getattr(done, "status_code", 0) == 200
    except Exception:  # noqa: BLE001 - not widened: the caller loads the 1.6.0 columns
        return False


def sql_plans(ds: str) -> str:
    # 1.7.0: status_at is read through the row's JSON, so the query also runs on a table not widened yet (NULL)
    return ("SELECT CAST(plan_date AS STRING) AS plan_date, cut_at, cut_quality, kind, rank, symbol, ccy, entry, "
            "zone_low, zone_high, qty, stop, labels, status, status_reason, "
            "JSON_VALUE(TO_JSON_STRING(t), '$.status_at') AS status_at FROM `%s.%s` AS t "
            "WHERE kind = 'PICK' OR STRPOS(IFNULL(labels, ''), 'upside arm:') > 0 "
            "OR STRPOS(IFNULL(labels, ''), '[observe] trial ') > 0 "
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY plan_date, kind, symbol ORDER BY snapshot_date DESC, "
            "captured_at DESC) = 1" % (ds, TABLE))


def merge_plans(archived: Sequence[Dict[str, Any]], ledger: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The ledger's row wins over the archive's copy of the same (plan day, kind, symbol)."""
    out: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    for r in archived or []:
        k = (text(r.get("plan_date"))[:10], text(r.get("kind")).upper(), text(r.get("symbol")).upper())
        if not k[0] or not k[2]:
            continue
        q = num(r.get("qty"))
        out[k] = {"plan_date": k[0], "cut_at": text(r.get("cut_at")), "cut_quality": text(r.get("cut_quality")).upper(),
                  "kind": k[1], "rank": int(num(r.get("rank"))) if num(r.get("rank")) is not None else None,
                  "symbol": k[2], "ccy": ccy_of(k[2], r.get("ccy")), "entry": num(r.get("entry")),
                  "zone_low": num(r.get("zone_low")), "zone_high": num(r.get("zone_high")),
                  "qty": int(q) if q is not None else None, "stop": num(r.get("stop")),
                  "labels": text(r.get("labels")), "status": text(r.get("status")).upper(),
                  "status_reason": text(r.get("status_reason")), "status_at": text(r.get("status_at"))}
    for r in ledger or []:
        out[(r["plan_date"], r["kind"], r["symbol"])] = dict(r)
    return sorted(out.values(), key=lambda r: (r["plan_date"], r["kind"] != "PICK", r["rank"] or 0, r["symbol"]))


def parse_lots(values: Sequence[Sequence[Any]]) -> List[Dict[str, Any]]:
    """The cost-basis ledger's lots: symbol, currency, shares, buy and sell dates (the header row found by 'Symbol')."""
    rows = list(values or [])
    h = next((i for i, r in enumerate(rows[:10]) if r and text(r[0]) == "Symbol"), None)
    if h is None:
        return []
    col = {text(c): i for i, c in enumerate(rows[h])}
    need = ("Symbol", "Ccy", "Buy Date", "Shares", "Sell Date")
    if any(n not in col for n in need):
        return []
    out = []
    for r in rows[h + 1:]:
        g = lambda n: r[col[n]] if col[n] < len(r) else ""  # noqa: E731
        sym, sh, bd = tfb_symbol(g("Symbol")), num(g("Shares")), day(g("Buy Date"))
        if not _SYM_RE.match(sym) or not sh or sh <= 0 or bd is None:
            continue
        out.append({"symbol": sym, "ccy": ccy_of(sym, g("Ccy")), "shares": sh, "buy": bd, "sell": day(g("Sell Date")),
                    "buy_price": num(g("Buy Price")) if "Buy Price" in col else None})
    return out


def schedule_fee(per_share_usd: float, min_usd: float, vat_pct: float) -> Callable[[float], float]:
    """1.6.0 [FEE-SCHEDULE] PURE: the broker's schedule as a function of the shares of an order, in SAR - max(the order
    minimum, the per-share fee x shares) x (1 + VAT) at USD 3.75 (daily_plan 1.25.0's fee model, the same numbers)."""
    def fee(n: float) -> float:
        return max(min_usd, per_share_usd * max(0.0, n)) * (1.0 + vat_pct / 100.0) * FX["USD"]
    return fee


def schedule_words(per_share_usd: float, min_usd: float, vat_pct: float) -> str:
    """1.6.0 PURE: the schedule as the page says it, with the smallest order's fee."""
    return "the broker's schedule: USD %s a share, %s at least an order, + %g %% VAT (%.2f the smallest order)" % (
        ("%g" % per_share_usd), ("%.2f" % min_usd), vat_pct, min_usd * (1.0 + vat_pct / 100.0))


def commission_usd(values: Sequence[Sequence[Any]]) -> Tuple[float, str]:
    """The account's own commission: the median, per order, of the stock orders that paid one (_IBKR_Fills)."""
    rows = list(values or [])
    if not rows:
        return DEFAULT_COMMISSION_USD, "default (no _IBKR_Fills rows)"
    col = {text(c): i for i, c in enumerate(rows[0])}
    if not all(n in col for n in ("sec_type", "commission", "order_id")):
        return DEFAULT_COMMISSION_USD, "default (_IBKR_Fills has another layout)"
    per: Dict[str, float] = {}
    for r in rows[1:]:
        g = lambda n: r[col[n]] if col[n] < len(r) else ""  # noqa: E731
        if text(g("sec_type")).upper() != "STK":
            continue
        c = num(g("commission"))
        if c is not None and text(g("order_id")):
            per[text(g("order_id"))] = per.get(text(g("order_id")), 0.0) + abs(c)
    paid = [v for v in per.values() if v > 0]
    if not paid:
        return DEFAULT_COMMISSION_USD, "default (no order with a commission in _IBKR_Fills)"
    return round(statistics.median(paid), 2), "the account's median over %d order(s) (_IBKR_Fills)" % len(paid)


# ----------------------------------------------------------------------------- #
# Prices
# ----------------------------------------------------------------------------- #
class Bars:
    """Daily bars per symbol: {symbol: {date: (open, high, low, close, adj_close, basis)}} and the US session calendar.
    basis is v_bars_clean's price basis (Codex P2 on #1119): a new basis starts at a jump the archive cannot explain,
    and no position is carried across one."""

    def __init__(self, rows: Sequence[Dict[str, Any]]):
        self.by: Dict[str, Dict[_dt.date, Tuple[float, float, float, float, float, int]]] = {}
        for r in rows or []:
            sym, d = text(r.get("symbol")).upper(), day(r.get("date"))
            o, h, lo, c = (num(r.get(k)) for k in ("open", "high", "low", "close"))
            if not sym or d is None or c is None or c <= 0:
                continue
            a = num(r.get("adj_close"))
            o = o if o and o > 0 else c
            h = h if h and h > 0 else max(o, c)
            lo = lo if lo and lo > 0 else min(o, c)
            b = num(r.get("basis"))
            self.by.setdefault(sym, {})[d] = (o, h, lo, c, a if a and a > 0 else c, int(b) if b is not None else 0)
        self.sessions = sorted(self.by.get(SPY, {}))

    def bar(self, sym: str, d: _dt.date):
        return self.by.get(sym, {}).get(d)

    def close_on_or_before(self, sym: str, d: _dt.date, basis: Optional[int] = None
                           ) -> Optional[Tuple[_dt.date, Tuple[float, ...]]]:
        """The last bar on or before d (on the given price basis only, when one is given)."""
        days = [x for x, b in self.by.get(sym, {}).items() if x <= d and (basis is None or b[5] == basis)]
        if not days:
            return None
        x = max(days)
        return x, self.by[sym][x]

    def average(self, sym: str, d: _dt.date, n: int, basis: Optional[int] = None) -> Optional[float]:
        """1.3.0: the mean of the last n dividend-adjusted closes on or before d, on one price basis; None when fewer
        than n are there (a short history is never read as an average)."""
        days = sorted(x for x, b in self.by.get(sym, {}).items() if x <= d and (basis is None or b[5] == basis))
        if n < 1 or len(days) < n:
            return None
        return statistics.fmean(self.by[sym][x][4] for x in days[-n:])

    def basis_on(self, sym: str, d: _dt.date) -> Optional[int]:
        got = self.close_on_or_before(sym, d)
        return got[1][5] if got else None

    def factor(self, sym: str, d: _dt.date, basis: Optional[int] = None) -> float:
        """adj_close / close on or before d: the total-return factor (a dividend lifts it)."""
        got = self.close_on_or_before(sym, d, basis)
        if got is None:
            return 1.0
        b = got[1]
        return b[4] / b[3] if b[3] else 1.0

    def growth(self, sym: str, d0: _dt.date, d: _dt.date, basis: Optional[int], keep: float) -> float:
        """1.5.0 [REAL]: the dividend growth from the close of d0 to d as the account keeps it - each step of the
        factor (bar to bar, on one price basis) counted at `keep` and compounded (Codex P2 on #1212: one haircut on the
        whole factor would keep part of the withheld money's own growth). keep 1.0 is factor(d) / factor(d0)."""
        f0 = self.factor(sym, d0, basis)
        if keep >= 1.0:
            return self.factor(sym, d, basis) / f0 if f0 else 1.0
        days = sorted(x for x, b in self.by.get(sym, {}).items() if d0 < x <= d and (basis is None or b[5] == basis))
        out, prev = 1.0, f0
        for x in days:
            b = self.by[sym][x]
            f = b[4] / b[3] if b[3] else prev
            if prev:
                out *= kept(f / prev, keep)
            prev = f
        return out


def sql_bars(ds: str, symbols: Sequence[str], since: _dt.date) -> str:
    return ("SELECT symbol, CAST(date AS STRING) AS date, open, high, low, close, adj_close, basis "
            "FROM `%s.v_bars_clean` WHERE symbol IN (%s) AND date >= DATE '%s'"
            % (ds, ", ".join("'%s'" % s for s in symbols), since.isoformat()))


def sql_spy(ds: str, since: _dt.date) -> str:
    return ("SELECT 'SPY' AS symbol, CAST(date AS STRING) AS date, ANY_VALUE(open) AS open, ANY_VALUE(high) AS high, "
            "ANY_VALUE(low) AS low, ANY_VALUE(close) AS close, ANY_VALUE(adj_close) AS adj_close "
            "FROM `%s.market_series_daily` WHERE symbol = 'SPY' AND date >= DATE '%s' GROUP BY date"
            % (ds, since.isoformat()))


# ----------------------------------------------------------------------------- #
# The orders of the two buying arms
# ----------------------------------------------------------------------------- #
def first_session_after(cut: Optional[_dt.datetime], plan_day: _dt.date, sessions: Sequence[_dt.date]) -> Optional[_dt.date]:
    """The first US session whose regular open comes after the cut (no cut time: the plan day's own session or later)."""
    for s in sessions:
        if s < plan_day:
            continue
        if cut is None or ny_open(s) > cut.astimezone(UTC):
            return s
    return None


def arm_orders(plans: Sequence[Dict[str, Any]], stop_pct: float, status_time: bool = False
               ) -> Dict[str, List[Dict[str, Any]]]:
    """A: the PICK rows; B: the rows labelled as the upside arm's; F (1.2.0): A's orders with the limit at the plan's
    entry price; J (1.3.0): A's orders as they are (its exit differs, not its entry); K (1.4.0): A's orders as they
    are (its idle cash differs). One order per arm, plan day and symbol.
    1.7.0 [STATUS-TIME]: with status_time, an INVALIDATED pick that carries its status time is not refused here -
    it carries "withdrawn_at" / "withdrawn_why" and run_arms() decides on its session's open."""
    a: List[Dict[str, Any]] = []
    b: List[Dict[str, Any]] = []
    f: List[Dict[str, Any]] = []
    j: List[Dict[str, Any]] = []
    k: List[Dict[str, Any]] = []
    trial: Dict[str, List[Dict[str, Any]]] = {a: [] for a in TRIAL_ARMS}            # 1.8.0 [TRIAL]
    seen_b, seen_t = set(), set()
    for p in plans:
        if text(p.get("labels")).startswith(TECHNICAL):                    # 1.9.1: its list decided nothing that day - no order of any arm
            continue
        base = {"plan_date": p["plan_date"], "cut_at": p["cut_at"], "symbol": p["symbol"], "ccy": p["ccy"]}
        if p["kind"] == "PICK":
            o = dict(base, qty=p["qty"] or 0, limit=p["zone_high"], stop=p["stop"], why="")
            if p["status"] not in ORDER_STATUSES:
                o["why"] = "not ordered: %s%s" % (p["status"] or "no status",
                                                 (" - " + p["status_reason"]) if p["status_reason"] else "")
                if (status_time and p["status"] == "INVALIDATED" and o["qty"] and o["limit"] and o["stop"]
                        and re.search(r"\d{1,2}:\d{2}", text(p.get("status_at")))
                        and riyadh_time(p.get("status_at")) is not None):
                    o["withdrawn_at"], o["withdrawn_why"], o["why"] = text(p["status_at"]), o["why"], ""
            elif not o["qty"] or not o["limit"] or not o["stop"]:
                o["why"] = "not ordered: the plan row has no shares, limit or stop"
            a.append(o)
            j.append(dict(o))
            k.append(dict(o))
            of = dict(o, limit=p.get("entry"))
            if not of["why"] and not of["limit"]:
                of["why"] = "not ordered: the plan row has no entry price"
            f.append(of)
        m = UPSIDE_RE.search(p["labels"] or "")
        if m and (p["plan_date"], p["symbol"]) not in seen_b:
            seen_b.add((p["plan_date"], p["symbol"]))
            price = num(m.group(2))
            b.append(dict(base, qty=int(m.group(1)), limit=round(price * 1.01, 4) if price else None,
                          stop=round(price * (1 - stop_pct / 100.0), 4) if price else None,
                          why="" if price and int(m.group(1)) > 0 else "not ordered: no shares or price in the label"))
        for t in TRIAL_RE.finditer(p["labels"] or ""):                     # 1.8.0 [TRIAL]: one order an arm, day, name
            arm = TRIAL_ARM_OF[t.group(1)]
            if (arm, p["plan_date"], p["symbol"]) in seen_t:
                continue
            seen_t.add((arm, p["plan_date"], p["symbol"]))
            qty, limit, stop = int(t.group(2)), num(t.group(3)), num(t.group(4))
            trial[arm].append(dict(base, qty=qty, limit=limit, stop=stop,
                                   why="" if qty > 0 and limit and stop and stop < limit
                                   else "not ordered: the label has no shares, limit or stop"))
    return dict({"A": a, "B": b, "F": f, "J": j, "K": k}, **trial)


def sql_rebound(ds: str) -> str:
    """1.1.0: arm E's orders, as scripts/rebound_watch.py froze them (one partition per list day)."""
    return ("SELECT CAST(plan_date AS STRING) AS plan_date, cut_at, list_rank, symbol, ccy, qty, zone_high, stop "
            "FROM `%s.%s` WHERE arm_e ORDER BY plan_date, list_rank, symbol" % (ds, REBOUND_TABLE))


def rebound_orders(rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """1.1.0: E's orders from the frozen rows: the list's shares, its limit and its stop; one per list day and name."""
    out: List[Dict[str, Any]] = []
    seen = set()
    for r in rows:
        sym = tfb_symbol(r.get("symbol"))
        plan = day(r.get("plan_date"))
        if not sym or plan is None or (plan, sym) in seen:
            continue
        seen.add((plan, sym))
        qty = int(num(r.get("qty")) or 0)
        limit, stop = num(r.get("zone_high")), num(r.get("stop"))
        out.append({"plan_date": plan.isoformat(), "cut_at": text(r.get("cut_at")), "symbol": sym,
                    "ccy": ccy_of(sym, r.get("ccy")), "qty": qty, "limit": limit, "stop": stop,
                    "rank": int(num(r.get("list_rank")) or 0),
                    "why": "" if qty > 0 and limit and stop else "not ordered: the frozen row has no shares, limit or stop"})
    return out


# ----------------------------------------------------------------------------- #
# The simulation
# ----------------------------------------------------------------------------- #
def fill_of(bar: Tuple[float, ...], limit: float, stop: float) -> Tuple[Optional[float], str]:
    """A DAY limit buy: the open when at or under the limit (and above the stop), else the limit when the low reached
    it, else none. Never the day's low."""
    o, lo = bar[0], bar[2]
    if o <= limit:
        if o <= stop:
            return None, "not bought: opened at or under the stop"
        return o, "filled at the open"
    if lo <= limit:
        return limit, "filled at the limit during the session"
    return None, "not filled: the price stayed above the limit"


def kept(g: float, keep: float) -> float:
    """1.5.0 [REAL]: a dividend growth factor g as the account keeps it - the part `keep` (0..1) of its step above 1.
    A factor at or under 1 (no dividend) is returned as it is."""
    return 1.0 + (g - 1.0) * keep if g > 1.0 else g


def _x(v: float) -> Fraction:
    """1.9.0 [SIZE]: a price or an amount as the decimal it is (an amount of money to a millionth), so a ticket of
    exactly 9 % or 10 % is read as one (ChatGPT's review of c62327a5: 8 shares at 100.04 are 10 % of 30,012)."""
    return Fraction(Decimal(repr(round(float(v), 6))))


def stop_loss_pct(n: float, limit: float, stop: float, fx: float, value: float, fee_of: Callable[[float], float]) -> float:
    """1.9.0 [SIZE] PURE: what n shares bought at the limit and sold at the stop lose, both commissions counted, in % of
    the arm's value. A gap under the stop loses more."""
    if not value > 0:
        return 0.0
    return float((_x(n) * (_x(limit) - _x(stop)) * _x(fx) + 2 * _x(fee_of(n))) * 100 / _x(value))


def size_order(limit: float, stop: float, fx: float, value: float, names: int, fee_of: Callable[[float], float],
               ceiling: Optional[float], room: Optional[float] = None) -> Tuple[int, str, str]:
    """1.9.0 [SIZE] PURE: (the shares of a pick, '' or why it waits, the words). The shares are SIZE_TARGET_PCT % of the
    arm's value, or as many as `room` (the cash over the floor) pays with the commission; the smallest ticket and the
    ceiling are then read on those shares. Everything is measured at the limit, the most the order may pay."""
    if not (limit > 0 and value > 0):
        return 0, "ticket", "the order has no limit or the arm has no value"
    each, whole = _x(limit) * _x(fx), _x(value)
    n = want = int(whole * _x(SIZE_TARGET_PCT) / 100 // each)
    if room is not None:
        n = min(n, max(0, int((_x(room) - _x(fee_of(1))) // each)))
        while n >= 1 and n * each + _x(fee_of(n)) > _x(room):
            n -= 1
    if n < 1 or n * each * 100 < whole * _x(SIZE_MIN_PCT):
        if want >= 1 and want * each * 100 >= whole * _x(SIZE_MIN_PCT):
            return n, "cash", "the arm's cash over its floor does not pay a ticket of %g %%" % SIZE_MIN_PCT
        return want, "ticket", "whole shares leave the ticket at %.1f %% of the arm (%g %% at least)" % (
            float(want * each * 100 / whole), SIZE_MIN_PCT)
    if ceiling is not None:
        loss = (n * (_x(limit) - _x(stop)) * _x(fx) + 2 * _x(fee_of(n))) * 100 / whole
        if loss > _x(ceiling):
            return n, "loss", "its stop would lose %.2f %% of the arm (%.2f %% at most)" % (float(loss), ceiling)
    if names >= SIZE_MAX_NAMES:
        return n, "names", "the arm holds %d names already" % names
    return n, "", ""


def place_sized(due: Sequence[Dict[str, Any]], held: Sequence[str], value: float, cash: float, floor_pct: float,
                fee_of: Callable[[float], float], ceiling: Optional[float]) -> None:
    """1.9.0 [SIZE]: the session's orders of a size arm, decided in the plan's order on what is known before the open: the
    names held, the arm's value and its cash at the last close. Each order placed keeps its place among the names and
    its cash at the limit, with its commission, whether it fills or not - so no order depends on when, or whether, an
    other one filled that day (ChatGPT's review of c62327a5). Sets the shares, or the result and why the pick waits."""
    names, room = len(set(held)), cash - value * floor_pct / 100.0
    taken = set(held)
    for r in due:
        if r["symbol"] in taken:
            r["result"] = "not bought: already held in this arm" if r["symbol"] in held else (
                "not bought: already ordered in this arm for the session")
            continue
        fx = FX.get(r["ccy"], 3.75)
        r["qty"], wait, words = size_order(r["limit"], r["stop"], fx, value, names, fee_of, ceiling, room)
        if wait:
            r.update(wait=wait, result="waits: " + words)
            continue
        names += 1
        taken.add(r["symbol"])
        room -= r["qty"] * r["limit"] * fx + fee_of(r["qty"])


def run_arms(orders: Dict[str, List[Dict[str, Any]]], bars: Bars, lots: Sequence[Dict[str, Any]], start: _dt.date,
             capital: float, commission_sar: float, horizon: int, floor_pct: float,
             only_after: Optional[_dt.date] = None, entry_stop: bool = False, div_keep: float = 1.0,
             fee: Optional[Callable[[float], float]] = None, extra: Sequence[str] = ()) -> Dict[str, Any]:
    """Simulate the eight arms from the close of `start`. Returns per arm the daily values and the order results.
    1.8.0 [TRIAL]: `extra` - more buying arms (the trial's L and M), simulated as A is; every buying arm also
    returns "invested", the share of its value in positions at each close.
    1.5.0 [REAL]: entry_stop - a position bought at a session's open is stopped that session when its low reaches the
    stop; div_keep - the part of a dividend the account keeps (1.0 = all, 1.4.0).
    1.6.0 [FEE-SCHEDULE]: fee(n) - the commission in SAR of an order of n shares; None = commission_sar an order
    (1.5.0, value for value)."""
    fee_of: Callable[[float], float] = fee or (lambda n: commission_sar)
    sessions = [s for s in bars.sessions if s >= start]
    res: Dict[str, Any] = {"start": start, "sessions": sessions, "arms": {}}
    if not sessions:
        return res
    # ---- A, B, E, F, J and K: cash plus the orders' positions (K: and its index shares)
    for arm in tuple(BUYING) + tuple(a for a in extra if a not in BUYING):
        cash = capital
        invested: Dict[_dt.date, float] = {}                              # 1.8.0: the share of the value in positions
        most_held = 0                                                     # 1.9.0 [SIZE]
        open_pos: List[Dict[str, Any]] = []
        done: List[Dict[str, Any]] = []
        pending = []
        for o in orders.get(arm, []):
            if only_after is not None and day(o["plan_date"]) < only_after:
                continue
            r = dict(o, result="", fill=None, fill_date=None, exit=None, exit_date=None, pl_sar=None, shares=0)
            if o["why"]:
                r["result"] = o["why"]
                done.append(r)
                continue
            r["session"] = first_session_after(riyadh_time(r["cut_at"]), day(r["plan_date"]), bars.sessions)
            if r.get("withdrawn_at"):                 # 1.7.0 [STATUS-TIME]: withdrawn before or after its open?
                w = riyadh_time(r["withdrawn_at"])
                if r["session"] is None or w is None or w.astimezone(UTC) < ny_open(r["session"]):
                    r["result"] = r["withdrawn_why"]
                    done.append(r)
                    continue
                r["late"] = " (withdrawn %s Riyadh, after the session's open: the order was already working)" % (
                    w.strftime("%Y-%m-%d %H:%M"))
            pending.append(r)
        values: Dict[_dt.date, float] = {}
        idx = {"shares": 0.0, "buys": 0, "sells": 0, "factor": None}     # 1.4.0, arm K: the index it holds

        def close_out(p: Dict[str, Any], px: float, on: _dt.date, why: str) -> float:
            fx = FX.get(p["ccy"], 3.75)
            grow = bars.growth(p["symbol"], p["fill_date"], on, p["basis"], div_keep)
            proceeds = p["shares"] * px * grow * fx - fee_of(p["shares"])
            p.update(exit=px, exit_date=on, result=p["result"] + "; " + why, pl_sar=proceeds - p["cost_sar"])
            open_pos.remove(p)
            done.append(p)
            return proceeds

        for s in sessions:
            # Codex P2 on #1119: the session in its order - a gap under a stop at the open, then the opening buys,
            # then the stops during the session and the horizon at the close; only cash already there pays a buy
            before = list(open_pos)
            if arm in SIZE_ARMS:                          # 1.9.0 [SIZE]: on what is known before the open
                place_sized([r for r in pending if r["session"] == s], [p["symbol"] for p in before],
                            values[max(values)] if values else capital, cash, floor_pct, fee_of, SIZE_LOSS_PCT[arm])
            for p in before:
                p["bar"] = bars.bar(p["symbol"], s)
                if p["bar"] is not None and p["bar"][5] != p["basis"]:
                    last = bars.close_on_or_before(p["symbol"], s - _dt.timedelta(days=1), p["basis"])
                    cash += close_out(p, last[1][3] if last else p["fill"], last[0] if last else s,
                                      "closed at its last close before a price-basis change (v_bars_clean)")
                    continue
                if p["bar"] is not None:
                    p["held"] += 1
                    if p.get("sell_next"):            # 1.3.0, arm J: the order placed after yesterday's close
                        cash += close_out(p, p["bar"][0], s, "sold at the open after a close under its %d-session "
                                          "average" % AVG_SESSIONS)
                    elif p["bar"][0] <= p["stop"]:
                        cash += close_out(p, p["bar"][0], s, "stopped at the open (a gap under the stop)")
            nav_prev = values[max(values)] if values else capital
            due = [r for r in pending if r["session"] == s]
            if arm == "E" and due:                    # 1.1.0: two lists reaching one session - the newer one is placed
                newest = max(r["plan_date"] for r in due)
                for r in [r for r in due if r["plan_date"] != newest]:
                    pending.remove(r)
                    r["result"] = "not placed: the list of %s came before its session" % newest
                    done.append(r)
                due = [r for r in due if r["plan_date"] == newest]
            if arm == "K" and values:                 # 1.4.0: the index trades of the open, on what was known before it
                spy_bar = bars.bar(SPY, s)
                grow = bars.factor(SPY, s)
                if idx["shares"] and idx["factor"]:
                    idx["shares"] *= kept(grow / idx["factor"], div_keep)   # a dividend of the index, as kept
                idx["factor"] = grow
                share_sar = spy_bar[0] * FX["USD"]
                floor = nav_prev * floor_pct / 100.0
                placed = [r for r in due if bars.bar(r["symbol"], s) is not None
                          and not any(p["symbol"] == r["symbol"] for p in open_pos)]
                # a DAY limit order needs its cash at the open, whether or not it fills later
                free = cash - floor - sum(r["qty"] * r["limit"] * FX.get(r["ccy"], 3.75) + fee_of(r["qty"])
                                          for r in placed)
                if placed and free < 0 and idx["shares"] > 0:     # the index is sold only to pay an order
                    n = float(math.ceil((fee_of(1) - free) / share_sar))
                    n = min(idx["shares"], float(math.ceil((fee_of(n) - free) / share_sar)))   # 1.6.0: its own fee
                    cash += n * share_sar - fee_of(n)
                    idx["shares"] -= n
                    idx["sells"] += 1
                elif free > 0:
                    n = int(max(0.0, free - fee_of(1)) // share_sar)
                    while n >= 1 and n * share_sar + fee_of(n) > free:               # 1.6.0: a larger order's fee
                        n -= 1
                    if n >= 1 and fee_of(n) <= n * share_sar * SWEEP_COST_PCT / 100.0:
                        cash -= n * share_sar + fee_of(n)
                        idx["shares"] += n
                        idx["buys"] += 1
            for r in due:
                pending.remove(r)
                if arm in SIZE_ARMS and r["result"]:      # 1.9.0 [SIZE]: decided before the open (place_sized)
                    done.append(r)
                    continue
                if any(p["symbol"] == r["symbol"] for p in open_pos):
                    r["result"] = "not bought: already held in this arm"
                    done.append(r)
                    continue
                bar = bars.bar(r["symbol"], s)
                if bar is None:
                    r["result"] = "not bought: no price bar for the session"
                    done.append(r)
                    continue
                px, why = fill_of(bar, r["limit"], r["stop"])
                if px is None:
                    r["result"] = why
                    done.append(r)
                    continue
                fx = FX.get(r["ccy"], 3.75)
                floor = nav_prev * floor_pct / 100.0
                room = cash - floor                               # 1.7.0 [AFFORD]: each count with its own fee
                shares = min(r["qty"], int(max(0.0, room - fee_of(1)) // (px * fx)))
                while shares >= 1 and shares * px * fx + fee_of(shares) > room + 1e-9:
                    shares -= 1
                if arm in SIZE_ARMS:                              # 1.9.0 [SIZE]: what place_sized reserved, at the limit
                    shares = r["qty"]
                    if shares * px * fx + fee_of(shares) > room + 1e-6:
                        raise RuntimeError("a size arm's reservation does not cover its order")
                if shares < 1:
                    r["result"] = "not bought: the arm's cash is under its floor"
                    done.append(r)
                    continue
                cost = shares * px * fx + fee_of(shares)
                cash -= cost
                r["stop_loss_pct"] = stop_loss_pct(shares, r["limit"], r["stop"], fx, nav_prev, fee_of)   # 1.9.0
                r.update(shares=shares, fill=px, fill_date=s, cost_sar=cost, held=0, basis=bar[5], bar=bar,
                         f0=bars.factor(r["symbol"], s, bar[5]),
                         result=why + ("" if shares == r["qty"] else " (%d of the plan's shares: the arm's cash)" % shares)
                         + r.get("late", ""))
                open_pos.append(r)
            most_held = max(most_held, len(open_pos))     # 1.9.0 [SIZE]: a name bought and stopped the same day was held
            if entry_stop:                            # 1.5.0 [REAL]: the day of the buy - the account's worst case
                for p in [p for p in open_pos if p not in before and p.get("fill_date") == s]:
                    if p["bar"][2] <= p["stop"]:
                        cash += close_out(p, min(p["stop"], p["fill"]), s, "stopped the day it was bought")
            for p in [p for p in before if p in open_pos and p.get("bar") is not None]:
                if p["bar"][2] <= p["stop"]:
                    cash += close_out(p, p["stop"], s, "stopped")
                elif arm == "J":                      # 1.3.0: no horizon - the close against its own average
                    avg = bars.average(p["symbol"], s, AVG_SESSIONS, p["basis"])
                    if avg is None:
                        p["no_avg"] = p.get("no_avg", 0) + 1
                    elif p["bar"][4] < avg:
                        p["sell_next"] = True
                elif p["held"] >= horizon:
                    cash += close_out(p, p["bar"][3], s, "the %d-session horizon" % horizon)
            mv = 0.0
            for p in open_pos:
                got = bars.close_on_or_before(p["symbol"], s, p["basis"])
                close = got[1][3] if got else p["fill"]
                mv += p["shares"] * close * bars.growth(p["symbol"], p["fill_date"], s, p["basis"], div_keep) * \
                    FX.get(p["ccy"], 3.75)
            if idx["shares"]:
                mv += idx["shares"] * bars.bar(SPY, s)[3] * FX["USD"]
            values[s] = cash + mv
            invested[s] = (mv / values[s]) if values[s] > 0 else 0.0
            most_held = max(most_held, len(open_pos))                     # 1.9.0 [SIZE]
        for p in open_pos:
            got = bars.close_on_or_before(p["symbol"], sessions[-1], p["basis"])
            close = got[1][3] if got else p["fill"]
            p["mark"] = close
            p["pl_sar"] = p["shares"] * close * bars.growth(p["symbol"], p["fill_date"], sessions[-1], p["basis"],
                                                            div_keep) * FX.get(p["ccy"], 3.75) - p["cost_sar"]
            p["result"] += "; open" + (" (closed under its average: to be sold at the next open)"
                                       if p.get("sell_next") else "")
        for p in done + open_pos:
            p.pop("bar", None)
        for r in pending:
            r["result"] = "waiting for its first session" if r.get("session") is None else "not reached"
        res["arms"][arm] = {"values": values, "orders": done + open_pos + pending, "cash": cash,
                            "open": len(open_pos), "invested": invested, "most_held": most_held}
        if arm == "K":
            res["arms"][arm]["index"] = {"shares": idx["shares"], "buys": idx["buys"], "sells": idx["sells"],
                                         "value": idx["shares"] * bars.bar(SPY, sessions[-1])[3] * FX["USD"]}
    # ---- C: the holdings of the start day, held
    held = [l for l in lots if l["buy"] <= start and (l["sell"] is None or l["sell"] > start)]
    units: Dict[str, Tuple[float, str, float, Optional[int]]] = {}
    total0 = 0.0
    for l in held:
        got = bars.close_on_or_before(l["symbol"], start)
        price = got[1][3] if got else l.get("buy_price")
        if not price:
            continue
        v = l["shares"] * price * FX.get(l["ccy"], 3.75)
        b0 = got[1][5] if got else None
        sh0, ccy, f0, _b = units.get(l["symbol"], (0.0, l["ccy"], bars.factor(l["symbol"], start, b0), b0))
        units[l["symbol"]] = (sh0 + l["shares"], ccy, f0, b0)
        total0 += v
    values_c: Dict[_dt.date, float] = {}
    if total0 > 0:
        scale = capital / total0
        for s in sessions:
            v = 0.0
            for sym, (sh, ccy, f0, b0) in units.items():
                got = bars.close_on_or_before(sym, s, b0)        # held on its start basis (a later basis: the last close)
                lot_price = next((l.get("buy_price") for l in held if l["symbol"] == sym), None)
                price = got[1][3] if got else lot_price
                v += sh * (price or 0.0) * bars.growth(sym, start, s, b0, div_keep) * FX.get(ccy, 3.75)
            values_c[s] = v * scale
    res["arms"]["C"] = {"values": values_c, "orders": [], "cash": 0.0, "open": len(units), "names": len(units)}
    # ---- D: SPY in whole shares at the start close, one commission
    spy0 = bars.bar(SPY, sessions[0])
    values_d: Dict[_dt.date, float] = {}
    if spy0:
        sh = int((capital - fee_of(1)) // (spy0[3] * 3.75))
        while sh > 0 and sh * spy0[3] * 3.75 + fee_of(sh) > capital:       # 1.6.0: the order's own fee
            sh -= 1
        cash_d = capital - fee_of(sh) - sh * spy0[3] * 3.75
        f0 = bars.factor(SPY, sessions[0])
        for s in sessions:
            b = bars.bar(SPY, s)
            values_d[s] = cash_d + sh * b[3] * bars.growth(SPY, sessions[0], s, None, div_keep) * 3.75
    res["arms"]["D"] = {"values": values_d, "orders": [], "cash": 0.0, "open": 1 if spy0 else 0}
    return res


# ----------------------------------------------------------------------------- #
# Statistics
# ----------------------------------------------------------------------------- #
def stats(values: Dict[_dt.date, float], capital: float) -> Dict[str, Any]:
    """Return, months at 5 % and 8 %, the worst month, the largest fall from a peak (the start's capital counts)."""
    if not values:
        return {"now": None, "ret": None, "months": [], "m5": None, "m8": None, "worst": None, "dd": None}
    days = sorted(values)
    now = values[days[-1]]
    ends: Dict[str, float] = {}
    for d in days:
        ends[d.strftime("%Y-%m")] = values[d]
    months, prev = [], capital
    for m in sorted(ends):
        months.append((m, pct(ends[m], prev)))
        prev = ends[m]
    peak, dd = capital, 0.0
    for d in days:
        peak = max(peak, values[d])
        dd = min(dd, (values[d] / peak - 1.0) * 100.0)
    rets = [r for _, r in months if r is not None]
    return {"now": now, "ret": pct(now, capital), "months": months,
            "m5": sum(1 for r in rets if r >= 5.0), "m8": sum(1 for r in rets if r >= 8.0),
            "worst": min(rets) if rets else None, "dd": dd}


def daily_changes(values: Dict[_dt.date, float]) -> Dict[_dt.date, float]:
    """1.8.0 PURE: each session's change of an arm's value on the session before it, in percent (the first has none)."""
    days = sorted(values)
    return {d: (values[d] / values[p] - 1.0) * 100.0 for p, d in zip(days, days[1:]) if values[p]}


def trial_interval(diffs: Sequence[float], block: int = TRIAL_BLOCK, resamples: int = TRIAL_RESAMPLES,
                   seed: int = TRIAL_SEED) -> Optional[Tuple[float, float]]:
    """1.8.0 [TRIAL] PURE, as registered: the 5th and 95th percentiles of the mean of `diffs` under a moving-block
    bootstrap (blocks of `block` sessions drawn with replacement from every start, joined and cut to the series'
    length; `resamples` draws; a fixed seed, so the same record gives the same interval). None under two blocks."""
    import random  # noqa: PLC0415
    n = len(diffs)
    if n < 2 * block:
        return None
    rng = random.Random(seed)
    starts = n - block + 1
    need = -(-n // block)
    means = []
    for _ in range(resamples):
        total, got = 0.0, 0
        for _b in range(need):
            i = rng.randrange(starts)
            take = min(block, n - got)
            total += sum(diffs[i:i + take])
            got += take
        means.append(total / n)
    means.sort()
    return means[int(0.05 * (resamples - 1))], means[int(0.95 * (resamples - 1))]


def trial_stats(bk: Dict[str, Any], capital: float) -> Dict[str, Any]:
    """1.8.0 [TRIAL] PURE: the registered figures of the upside trial from a book that holds arms L and M - the
    sessions counted (every session after the start, a day with no order included), the mean of M's daily change
    less L's, each arm's return, largest fall, closed trades and average share invested, the interval once the
    first look is reached, and the reading in the registration's words. Once judged, "interval" is the judgement's
    own (the record to "judged_at"); the returns and the mean beside it are the whole record's."""
    l, m = bk["arms"].get("L") or {}, bk["arms"].get("M") or {}
    dl, dm = daily_changes(l.get("values") or {}), daily_changes(m.get("values") or {})
    days = sorted(set(dl) & set(dm))
    diffs = [dm[d] - dl[d] for d in days]
    sl, sm = stats(l.get("values") or {}, capital), stats(m.get("values") or {}, capital)
    cl, cm = order_counts(l.get("orders") or []), order_counts(m.get("orders") or [])

    def avg_inv(arm: Dict[str, Any]) -> Optional[float]:
        inv = [v for d, v in (arm.get("invested") or {}).items() if d in dl or d in dm]
        return statistics.fmean(inv) * 100.0 if inv else None
    out: Dict[str, Any] = {"sessions": len(days), "mean_diff": statistics.fmean(diffs) if diffs else None,
                           "ret": {"L": sl["ret"], "M": sm["ret"]}, "dd": {"L": sl["dd"], "M": sm["dd"]},
                           "closed": {"L": cl["closed"], "M": cm["closed"]},
                           "invested": {"L": avg_inv(l), "M": avg_inv(m)}, "interval": None}
    # The judgement is made ONCE (Codex P2 on #1219): on the record up to the first session at which the trial holds
    # TRIAL_FINAL sessions and TRIAL_MIN_TRADES closed trades in each arm. Later sessions never change it.
    def closed_by(arm: Dict[str, Any], d: _dt.date) -> int:
        return sum(1 for o in (arm.get("orders") or []) if o.get("fill") is not None and o.get("exit") is not None
                   and (o.get("exit_date") is None or o["exit_date"] <= d))
    end = next((i for i in range(TRIAL_FINAL - 1, len(days))
                if min(closed_by(l, days[i]), closed_by(m, days[i])) >= TRIAL_MIN_TRADES), None)
    out["judged_at"] = days[end] if end is not None else None
    if end is None:
        if len(days) >= TRIAL_LOOK:
            out["interval"] = trial_interval(diffs)
        if len(days) < TRIAL_LOOK:
            out["reading"] = "collecting (%d of %d sessions for the first look)" % (len(days), TRIAL_LOOK)
        else:
            out["reading"] = ("first look only, no judgement (%d of %d sessions; closed trades L %d, M %d of %d)" % (
                len(days), TRIAL_FINAL, cl["closed"], cm["closed"], TRIAL_MIN_TRADES))
        return out
    d_end = days[end]
    out["interval"] = trial_interval(diffs[:end + 1])
    lo, hi = out["interval"] or (None, None)
    dd_l = stats({d: v for d, v in (l.get("values") or {}).items() if d <= d_end}, capital)["dd"]
    dd_m = stats({d: v for d, v in (m.get("values") or {}).items() if d <= d_end}, capital)["dd"]
    deeper = (dd_l or 0.0) - (dd_m or 0.0)                                # points M's largest fall is deeper than L's
    if lo is not None and lo > 0 and deeper <= TRIAL_DD_PP:
        verdict = "30 % ahead: the whole interval is above zero and its largest fall is within the limit"
    elif lo is not None and lo > 0:
        verdict = ("not decided: 30 %% is ahead by the interval, but its largest fall is %.1f points deeper than "
                   "15 %%'s (limit %g)" % (deeper, TRIAL_DD_PP))
    elif hi is not None and hi < 0:
        verdict = "15 % ahead: the whole interval is under zero"
    else:
        verdict = "not decided: the interval holds zero - no limit is changed and none is fitted"
    out["reading"] = "%s (judged once, on the %d sessions to %s; later sessions do not change it)" % (
        verdict, end + 1, d_end.isoformat())
    return out


def order_counts(orders: Sequence[Dict[str, Any]]) -> Dict[str, int]:
    filled = [o for o in orders if o.get("fill") is not None]
    closed = [o for o in filled if o.get("exit") is not None]
    return {"orders": len(orders), "filled": len(filled), "open": len(filled) - len(closed), "closed": len(closed),
            "won": sum(1 for o in closed if (o.get("pl_sar") or 0) > 0),
            "unfilled": sum(1 for o in orders if o.get("fill") is None and
                            text(o.get("result")).startswith(("not filled", "not bought")))}


def tried(o: Dict[str, Any]) -> bool:
    """1.2.0: the order met its session's prices - filled, or left unfilled by the price itself (not by the arm's
    cash, a holding of the arm, a missing bar or the plan's own status)."""
    return o.get("fill") is not None or text(o.get("result")).startswith(("not filled", "not bought: opened"))


def limit_compare(a_orders: Sequence[Dict[str, Any]], f_orders: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """1.2.0: the same picks under two limits - A's (the top of the entry zone) and F's (the plan's entry price).
    Only the picks both arms tried are counted, and (Codex P2 on #1131) only at the plan's full shares: a pick one
    arm's cash bought short is left out and counted in "short", so the arms' cash and holdings do not tilt the reading."""
    f_by = {(o["plan_date"], o["symbol"]): o for o in f_orders}
    both_tried = [(a, f_by[(a["plan_date"], a["symbol"])]) for a in a_orders
                  if (a["plan_date"], a["symbol"]) in f_by and tried(a) and tried(f_by[(a["plan_date"], a["symbol"])])]
    whole = lambda o: o.get("fill") is None or o.get("shares") == o.get("qty")  # noqa: E731
    pairs = [(a, f) for a, f in both_tried if whole(a) and whole(f)]

    def side(orders: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
        got = [o for o in orders if o.get("fill") is not None]
        rets = [o["pl_sar"] / o["cost_sar"] * 100.0 for o in got if o.get("pl_sar") is not None and o.get("cost_sar")]
        closed = [o for o in got if o.get("exit") is not None]
        return {"filled": len(got), "closed": len(closed), "won": sum(1 for o in closed if (o.get("pl_sar") or 0) > 0),
                "pl": sum(o.get("pl_sar") or 0.0 for o in got), "avg": statistics.fmean(rets) if rets else None}

    both = [(a, f) for a, f in pairs if a.get("fill") is not None and f.get("fill") is not None]
    gaps = [(a["fill"] - f["fill"]) / a["fill"] * 100.0 for a, f in both if a["fill"]]
    return {"n": len(pairs), "A": side([a for a, _ in pairs]), "F": side([f for _, f in pairs]),
            "a_only": side([a for a, f in pairs if a.get("fill") is not None and f.get("fill") is None]),
            "both": len(both), "paid_less": statistics.fmean(gaps) if gaps else None,
            "short": len(both_tried) - len(pairs), "enough": len(pairs) >= LIMIT_MIN_ORDERS}


def limit_reading(c: Dict[str, Any]) -> str:
    """1.2.0: one sentence, and never a rule."""
    if not c["n"]:
        return "no pick has been tried by both arms yet"
    if not c["enough"]:
        return ("too few orders to read: %d of %d picks tried by both - the numbers above are a count, not a finding"
                % (c["n"], LIMIT_MIN_ORDERS))
    d = c["F"]["pl"] - c["A"]["pl"]
    if abs(d) < 0.5:
        return "on these %d picks the two limits ended level; observe only - no order or plan reads this" % c["n"]
    return ("on these %d picks the entry-price limit ended %s SAR %s the zone-top limit; observe only - no order or "
            "plan reads this" % (c["n"], "{:,.0f}".format(abs(d)), "above" if d > 0 else "below"))


def exit_compare(a_orders: Sequence[Dict[str, Any]], j_orders: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """1.3.0: the same entries under two exits - A's (the horizon) and J's (under the average). Only the entries both
    arms bought, at the same shares, are counted: J holds a name for as long as it stays above its average, so a
    later pick of that name is bought by A alone, and that is a difference of holdings, not of the exit. An entry
    both bought at different shares (their cash differed) is left out and counted on its own, never as one arm's
    alone (Codex P2 on #1150)."""
    key = lambda o: (o["plan_date"], o["symbol"])  # noqa: E731
    j_by = {key(o): o for o in j_orders if o.get("fill") is not None}
    a_keys = {key(a) for a in a_orders if a.get("fill") is not None}
    both = [(a, j_by[key(a)]) for a in a_orders if a.get("fill") is not None and key(a) in j_by]
    pairs = [(a, j) for a, j in both if a.get("shares") == j.get("shares")]

    def side(orders: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
        rets = [o["pl_sar"] / o["cost_sar"] * 100.0 for o in orders if o.get("pl_sar") is not None and o.get("cost_sar")]
        closed = [o for o in orders if o.get("exit") is not None]
        held = [o["held"] for o in closed if o.get("held") is not None]
        return {"closed": len(closed), "won": sum(1 for o in closed if (o.get("pl_sar") or 0) > 0),
                "pl": sum(o.get("pl_sar") or 0.0 for o in orders), "avg": statistics.fmean(rets) if rets else None,
                "held": statistics.fmean(held) if held else None}

    return {"n": len(pairs), "A": side([a for a, _ in pairs]), "J": side([j for _, j in pairs]),
            "a_only": len(a_keys - set(j_by)), "j_only": len(set(j_by) - a_keys), "unequal": len(both) - len(pairs),
            "no_avg": sum(1 for _, j in pairs if j.get("no_avg")), "enough": len(pairs) >= EXIT_MIN_ORDERS}


def exit_reading(c: Dict[str, Any]) -> str:
    """1.3.0: one sentence, and never a rule."""
    if not c["n"]:
        return "no entry has been bought by both arms yet"
    if not c["enough"]:
        return ("too few orders to read: %d of %d entries bought by both - the numbers above are a count, not a "
                "finding" % (c["n"], EXIT_MIN_ORDERS))
    d = c["J"]["pl"] - c["A"]["pl"]
    if abs(d) < 0.5:
        return "on these %d entries the two exits ended level; observe only - no order or plan reads this" % c["n"]
    return ("on these %d entries the exit under the average ended %s SAR %s the horizon exit; observe only - no "
            "order or plan reads this" % (c["n"], "{:,.0f}".format(abs(d)), "above" if d > 0 else "below"))


def capture(values: Dict[_dt.date, float], bars: Bars) -> Dict[str, Any]:
    """1.4.0: an arm on the market's rising and falling days. SPY's own day (its dividend-adjusted close against the
    session before) says which kind of day it was; a day SPY did not move is neither. Per kind: the days, the arm's
    average day, the market's, and the share of the market's day the arm took."""
    days = sorted(values)
    rows: Dict[str, List[Tuple[float, float]]] = {"up": [], "down": []}
    for prev, d in zip(days, days[1:]):
        b0, b1 = bars.bar(SPY, prev), bars.bar(SPY, d)
        if b0 is None or b1 is None or not values[prev]:
            continue
        market = b1[4] / b0[4] - 1.0
        if market:
            rows["up" if market > 0 else "down"].append((values[d] / values[prev] - 1.0, market))
    out: Dict[str, Any] = {}
    for kind, got in rows.items():
        arm = statistics.fmean(a for a, _ in got) * 100.0 if got else None
        market = statistics.fmean(m for _, m in got) * 100.0 if got else None
        out[kind] = {"days": len(got), "arm": arm, "market": market,
                     "share": arm / market * 100.0 if got and market else None}
    out["enough"] = out["up"]["days"] >= CAPTURE_MIN_DAYS and out["down"]["days"] >= CAPTURE_MIN_DAYS
    return out


def capture_reading(c: Dict[str, Any]) -> str:
    """1.4.0: one phrase, and never a rule: which share is the larger."""
    if not c["enough"]:
        return ("too few days to read: %d rising and %d falling, of %d each"
                % (c["up"]["days"], c["down"]["days"], CAPTURE_MIN_DAYS))
    up, down = c["up"]["share"], c["down"]["share"]
    if up is None or down is None or abs(up - down) < 0.5:
        return "the same share of both"
    return ("more of the rising days than of the falling days" if up > down
            else "more of the falling days than of the rising days")


def trade_stats(orders: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """1.3.0: an arm's closed trades in money - how many won and lost, the average gain and the average loss, the
    share of all gains the three largest made, the result without them, the sessions held. An open position is not
    a trade yet."""
    closed = [o for o in orders if o.get("fill") is not None and o.get("exit") is not None
              and o.get("pl_sar") is not None]
    wins = sorted((o["pl_sar"] for o in closed if o["pl_sar"] > 0), reverse=True)
    losses = [o["pl_sar"] for o in closed if o["pl_sar"] < 0]
    gain = statistics.fmean(wins) if wins else None
    loss = statistics.fmean(losses) if losses else None
    total = sum(o["pl_sar"] for o in closed)
    held = [o["held"] for o in closed if o.get("held") is not None]
    return {"closed": len(closed), "won": len(wins), "lost": len(losses), "avg_gain": gain, "avg_loss": loss,
            "payoff": gain / abs(loss) if gain is not None and loss else None, "pl": total,
            "top3_share": sum(wins[:3]) / sum(wins) * 100.0 if wins else None,
            "without_top3": total - sum(wins[:3]), "held": statistics.fmean(held) if held else None}


def size_stats(arm: Dict[str, Any], fee_of: Callable[[float], float]) -> Dict[str, Any]:
    """1.9.0 [SIZE]: what an arm's tickets were - their size, the loss planned at the stop, the names held, the share of
    the money invested, the commission as a share of the tickets, and the picks that waited, by reason."""
    orders = arm.get("orders", [])
    filled = [o for o in orders if o.get("fill") is not None]
    usd = [o["shares"] * o["fill"] * FX.get(o["ccy"], 3.75) / FX["USD"] for o in filled]
    loss = [o["stop_loss_pct"] for o in filled if o.get("stop_loss_pct") is not None]
    paid = sum(fee_of(o["shares"]) * (2 if o.get("exit") is not None else 1) for o in filled) / FX["USD"]
    inv = list(arm.get("invested", {}).values())
    waits = {k: sum(1 for o in orders if o.get("wait") == k) for k, _ in SIZE_WAITS}
    return {"filled": len(filled), "avg": statistics.fmean(usd) if usd else None, "low": min(usd, default=None),
            "high": max(usd, default=None), "loss_avg": statistics.fmean(loss) if loss else None,
            "loss_max": max(loss, default=None), "held": arm.get("most_held", 0),
            "invested": statistics.fmean(inv) * 100.0 if inv else None,
            "fee_pct": paid / sum(usd) * 100.0 if usd and sum(usd) > 0 else None, "waits": waits}


def size_rows(bk: Dict[str, Any], fee_of: Callable[[float], float]) -> List[List[Any]]:
    """1.9.0 [SIZE]: the two tables under a size section - what the size did, and every pick an arm left out or
    filled differently from A, in either direction (a pick left out frees a place and cash for a later one: that is a
    choice of names, not of size, so it is shown apart)."""
    out: List[List[Any]] = [[], ["What the size did", "Filled", "Average ticket USD", "Smallest", "Largest",
                                 "Average loss planned at the stop %", "Largest", "Most names held",
                                 "Invested % (average)", "Commission % of the tickets"] +
                            ["Waits: " + w for _, w in SIZE_WAITS]]
    for a in ("A",) + SIZE_ARMS:
        t = size_stats(bk["arms"].get(a, {}), fee_of)
        out.append([ARM_NAME[a], t["filled"], fmt(t["avg"], 0), fmt(t["low"], 0), fmt(t["high"], 0),
                    fmt(t["loss_avg"], 2), fmt(t["loss_max"], 2), t["held"], fmt(t["invested"], 1), fmt(t["fee_pct"], 2)]
                   + ([t["waits"][k] for k, _ in SIZE_WAITS] if a in SIZE_ARMS else [""] * len(SIZE_WAITS)))
    def by_pick(a: str) -> Dict[Tuple[str, str], Dict[str, Any]]:
        got: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for o in bk["arms"].get(a, {}).get("orders", []):
            got.setdefault((o["plan_date"], o["symbol"]), o)
        return got

    def result_pct(o: Dict[str, Any]) -> Optional[float]:
        return o["pl_sar"] / o["cost_sar"] * 100.0 if o.get("pl_sar") is not None and o.get("cost_sar") else None

    of_a, rows = by_pick("A"), []
    for a in SIZE_ARMS:
        for key, o in by_pick(a).items():
            ref = of_a.get(key, {})
            if o.get("wait") or (o.get("fill") is None) != (ref.get("fill") is None):
                rows.append((key[0], key[1], a, o, ref))
    if rows:
        out += [[], ["Picks that differ from A", "Plan day", "Symbol", "Limit", "Stop", "In this arm", "This arm's P/L %",
                     "In A", "A's P/L %"]]
        for d, sym, a, o, ref in sorted(rows, key=lambda x: x[:3]):
            out.append([a, d, sym, fmt(o.get("limit"), 2), fmt(o.get("stop"), 2), o.get("result", ""),
                        fmt(result_pct(o), 2, True), ref.get("result", ""), fmt(result_pct(ref), 2, True)])
    return out


# ----------------------------------------------------------------------------- #
# The page
# ----------------------------------------------------------------------------- #
def page_rows(book_full: Dict[str, Any], book_arms: Optional[Dict[str, Any]], capital: float, stamp: str,
              commission: Tuple[float, str], horizon: int, stop_pct: float, floor_pct: float,
              plans: int, notes: Sequence[str], book_e: Optional[Dict[str, Any]] = None,
              book_bars: Optional[Bars] = None, book_t: Optional[Dict[str, Any]] = None,
              book_s: Optional[Sequence[Dict[str, Any]]] = None,
              fee_of: Optional[Callable[[float], float]] = None) -> List[List[Any]]:
    pad = [""] * WIDTH

    def line(*cells: Any) -> List[Any]:
        r = list(cells)[:WIDTH]
        return r + pad[len(r):]

    last = book_full["sessions"][-1].isoformat() if book_full.get("sessions") else "no session yet"
    out = [line("PAPER BOOK - eight ways to use the same money, scored on the same prices: the Daily Plan as cut, the "
                "upside arm, doing nothing, SPY, the rebound list, the Daily Plan at its entry price, the Daily Plan "
                "sold under its %d-session average and the Daily Plan with its idle cash in the index" % AVG_SESSIONS),
           line("Built %s Riyadh | paper_book %s | RESEARCH ONLY: nothing here places an order or changes a plan, a "
                "gate or another page; only the Today Action Plan gives orders." % (stamp, __version__)),
           line("Prices to %s | capital %s SAR per arm | commission %s | %d plan row(s) scored | "
                "exits: the plan's stop, else the close of the %s session (J: the open after the first close under "
                "its %d-session average) | dividends counted | USD at 3.75"
                % (last, "{:,.0f}".format(capital),
                   commission[1] if commission[1].startswith("the broker's schedule")             # 1.6.0
                   else "%.2f USD an order (%s)" % (commission[0], commission[1]),
                   plans, ordinal(horizon), AVG_SESSIONS))]
    out += [line("Note: " + n) for n in notes]

    def window(title: str, bk: Dict[str, Any], arms: Sequence[str] = ARMS) -> None:
        out.append(line())
        start = bk["start"].isoformat() if bk.get("start") else ""
        out.append(line("%s - from the close of %s" % (title, start)))
        if not bk.get("sessions") or len(bk["sessions"]) < 2:
            out.append(line("No US session has closed after the start yet: the arms start on the next one."))
            return
        out.append(line("Arm", "Value now SAR", "Return %", "Orders", "Filled", "Not filled", "Open", "Closed",
                        "Won", "Months", "Months >= 5%", "Months >= 8%", "Worst month %", "Largest fall %",
                        "Reading"))
        s_all = {a: stats(bk["arms"].get(a, {}).get("values", {}), capital) for a in arms}
        for a in arms:
            arm = bk["arms"].get(a, {})
            s = s_all[a]
            c = order_counts(arm.get("orders", []))
            if a in ("C", "D"):
                c = {"orders": "", "filled": "", "unfilled": "", "open": arm.get("open", ""), "closed": "", "won": ""}
            reading = ""
            if a == "C" and not arm.get("values"):
                reading = "no holding priced on the start day"
            elif a == "B" and not arm.get("orders"):
                reading = "no upside-arm label in these plans"
            elif a == "E" and not arm.get("orders"):
                reading = "no rebound list frozen for these days yet"
            elif a in TRIAL_ARMS and not arm.get("orders"):                # 1.8.0 [TRIAL]
                reading = "no name passed at this limit in these plans"
            elif a in SIZE_ARMS:                                           # 1.9.0 [SIZE]
                reading = "%d pick(s) waited" % sum(1 for o in arm.get("orders", []) if o.get("wait"))
            out.append(line(ARM_NAME[a], fmt(s["now"], 0), fmt(s["ret"], 2, True), c["orders"], c["filled"],
                            c["unfilled"], c["open"], c["closed"], c["won"], len(s["months"]), s["m5"], s["m8"],
                            fmt(s["worst"], 2, True), fmt(s["dd"], 2, True), reading))
        months = sorted({m for a in arms for m, _ in s_all[a]["months"]})
        if months:
            out.append(line())
            out.append(line("Month", *[ARM_NAME[a].split(" - ")[0] + " %" for a in arms]))
            for m in months:
                cells = []
                for a in arms:
                    got = dict(s_all[a]["months"]).get(m)
                    cells.append(fmt(got, 2, True))
                out.append(line(m, *cells))

    n = 1
    window("%d. THE WHOLE BOOK (B has orders only from the first plan with an upside-arm label, E only from the first "
           "rebound list)" % n, book_full)
    if book_arms is not None:
        n += 1
        window("%d. ALL FOUR ARMS TOGETHER - from the first plan with an upside-arm label" % n, book_arms,
               ("A", "B", "C", "D"))
    if book_e is not None:                        # 1.1.0
        n += 1
        window("%d. ALL FIVE ARMS TOGETHER - from the first rebound list" % n, book_e, ("A", "B", "C", "D", "E"))
    if book_t is not None:                        # 1.8.0 [TRIAL]: the registered upside trial
        n += 1
        window("%d. THE UPSIDE TRIAL - the plan at an analyst upside of 15 %% (L) and of 30 %% (M), with the plan as "
               "cut (A) and SPY (D); registered 8 Dec 2026" % n, book_t, ("L", "M", "A", "D"))
        t = trial_stats(book_t, capital)
        out.append(line())
        out.append(line("The trial", "Sessions counted", "M less L: mean daily change, pp", "5 % .. 95 % of it, pp",
                        "L invested % (average)", "M invested % (average)", "L closed trades", "M closed trades",
                        "L largest fall %", "M largest fall %", "Reading"))
        out.append(line("M (30 %) less L (15 %)", t["sessions"], fmt(t["mean_diff"], 4, True),
                        ("%s .. %s" % (fmt(t["interval"][0], 4, True), fmt(t["interval"][1], 4, True)))
                        if t["interval"] else "from %d sessions" % TRIAL_LOOK,
                        fmt(t["invested"]["L"], 1), fmt(t["invested"]["M"], 1), t["closed"]["L"], t["closed"]["M"],
                        fmt(t["dd"]["L"], 2, True), fmt(t["dd"]["M"], 2, True), t["reading"]))
        out.append(line("Registered before the first trial day: the two arms differ in the evidence rule's analyst "
                        "upside alone (the plan's cash, holdings, state rule, sector limits and stops are the same; "
                        "the second source is in neither). Every session counts, a day of one name or of none "
                        "included. A first look after %d sessions; the judgement is made once, on the record up to "
                        "the first session with %d sessions and %d closed trades in each arm (later sessions do not "
                        "change it): 30 %% is ahead when the whole 5-95 %% interval of M less L is above "
                        "zero and M's largest fall is at most %g points deeper than L's; 15 %% is ahead when the "
                        "whole interval is under zero; otherwise not decided - no limit is changed and no other "
                        "limit is fitted on this record." % (TRIAL_LOOK, TRIAL_FINAL, TRIAL_MIN_TRADES, TRIAL_DD_PP)))
    if book_s:                                    # 1.9.0 [SIZE]: the owner's trade size, on paper
        n += 1
        window("%d. THE TRADE SIZE - the plan's picks at %g %% of the arm each, %d names at most, against the plan's own "
               "sizes (A) and SPY (D); the whole book: these outcomes were known when the arms were defined, a "
               "description and not a test" % (n, SIZE_TARGET_PCT, SIZE_MAX_NAMES), book_s[0], ("A",) + SIZE_ARMS + ("D",))
        out.extend(line(*r) for r in size_rows(book_s[0], fee_of or (lambda k: commission[0] * FX["USD"])))
        n += 1
        if len(book_s) > 1:
            window("%d. THE TRADE SIZE, FORWARD - the plans from %s, defined before the first of them"
                   % (n, SIZE_FROM.isoformat()), book_s[1], ("A",) + SIZE_ARMS + ("D",))
            out.extend(line(*r) for r in size_rows(book_s[1], fee_of or (lambda k: commission[0] * FX["USD"])))
        else:
            out.append(line())
            out.append(line("%d. THE TRADE SIZE, FORWARD - starts with the plan of %s" % (n, SIZE_FROM.isoformat())))
        out.append(line("P, Q and R place A's own orders at %g %% of their value in whole shares; the plan's half size in a "
                        "falling market is not applied. A pick waits when its ticket would be under %g %% or, in P and Q, "
                        "when its stop would lose more than the ceiling (from the limit, both commissions counted; a gap "
                        "under the stop loses more). A larger ticket pays a smaller share in commission and makes the gain "
                        "and the loss of the same choice larger. No size of the live plan follows from this record alone."
                        % (SIZE_TARGET_PCT, SIZE_MIN_PCT)))
    out.append(line())
    n += 1                                        # 1.2.0: the same picks under two limits
    out.append(line("%d. A AGAINST F - THE SAME PICKS UNDER TWO LIMITS (the whole book; observe only)" % n))
    cmp_ = limit_compare(book_full["arms"].get("A", {}).get("orders", []),
                         book_full["arms"].get("F", {}).get("orders", []))
    out.append(line("Limit", "Picks tried by both", "Filled", "Fill rate %", "Closed", "Won", "P/L SAR",
                    "Average P/L % a filled order"))
    for a, name in (("A", "A - the top of the entry zone"), ("F", "F - the plan's entry price")):
        sd = cmp_[a]
        out.append(line(name, cmp_["n"], sd["filled"], fmt(sd["filled"] / cmp_["n"] * 100.0, 1) if cmp_["n"] else "",
                        sd["closed"], sd["won"], fmt(sd["pl"], 0, True) if sd["filled"] else "",
                        fmt(sd["avg"], 2, True)))
    only = cmp_["a_only"]
    out.append(line("Filled by A only (the price did not come back to the entry): %d order(s)%s"
                    % (only["filled"], "" if not only["filled"] else
                       ", P/L %s SAR, average %s %% - what the entry-price limit missed when positive, avoided when "
                       "negative" % (fmt(only["pl"], 0, True), fmt(only["avg"], 2, True)))))
    out.append(line("Filled by both: %d order(s)%s" % (cmp_["both"], "" if cmp_["paid_less"] is None else
                                                       "; F paid %s %% less on average" % fmt(cmp_["paid_less"], 2))))
    if cmp_["short"]:
        out.append(line("Left out: %d pick(s) an arm's cash bought short of the plan's shares - unequal shares are not "
                        "compared" % cmp_["short"]))
    out.append(line("Reading: " + limit_reading(cmp_)))
    out.append(line())
    n += 1                                        # 1.3.0: the same entries under two exits
    out.append(line("%d. A AGAINST J - THE SAME ENTRIES UNDER TWO EXITS (the whole book; observe only)" % n))
    ex = exit_compare(book_full["arms"].get("A", {}).get("orders", []),
                      book_full["arms"].get("J", {}).get("orders", []))
    out.append(line("Exit", "Entries bought by both", "Closed", "Still open", "Won", "P/L SAR",
                    "Average P/L % an entry", "Average sessions held (closed)"))
    for a, name in (("A", "A - the close of the %s session" % ordinal(horizon)),
                    ("J", "J - the open after a close under the %d-session average" % AVG_SESSIONS)):
        sd = ex[a]
        out.append(line(name, ex["n"], sd["closed"], ex["n"] - sd["closed"], sd["won"],
                        fmt(sd["pl"], 0, True) if ex["n"] else "", fmt(sd["avg"], 2, True), fmt(sd["held"], 1)))
    out.append(line("Bought by A only: %d entr(ies) (J still held the name, or had no cash for it). Bought by J only: "
                    "%d." % (ex["a_only"], ex["j_only"])))
    if ex["unequal"]:
        out.append(line("Left out: %d entr(ies) both arms bought at different shares (their cash differed) - unequal "
                        "shares are not compared" % ex["unequal"]))
    if ex["no_avg"]:
        out.append(line("Fewer than %d closes on some session for %d of J's entries: the average was not read there "
                        "(the stop still was)" % (AVG_SESSIONS, ex["no_avg"])))
    out.append(line("Reading: " + exit_reading(ex)))
    out.append(line())
    n += 1                                        # 1.4.0: each arm on the two kinds of day
    out.append(line("%d. EACH ARM ON THE MARKET'S RISING AND FALLING DAYS (the whole book; SPY's own day says which; "
                    "observe only)" % n))
    out.append(line("Arm", "Rising days", "Average rising day %", "Share of the market's rising day %",
                    "Falling days", "Average falling day %", "Share of the market's falling day %", "The arm took"))
    for a in ARMS:
        vals = book_full["arms"].get(a, {}).get("values", {})
        if not vals:
            continue
        c = capture(vals, book_bars) if book_bars is not None else None
        if c is None:
            continue
        if a == ARMS[0]:
            out.append(line("The market (SPY)", c["up"]["days"], fmt(c["up"]["market"], 2, True), "100",
                            c["down"]["days"], fmt(c["down"]["market"], 2, True), "100", ""))
        out.append(line(ARM_NAME[a].split(" - ")[0], c["up"]["days"], fmt(c["up"]["arm"], 2, True),
                        fmt(c["up"]["share"], 0), c["down"]["days"], fmt(c["down"]["arm"], 2, True),
                        fmt(c["down"]["share"], 0), capture_reading(c)))
    k_arm = book_full["arms"].get("K", {})
    if k_arm.get("index") is not None and k_arm.get("values") and book_full["arms"].get("A", {}).get("values"):
        last_s = book_full["sessions"][-1]
        out.append(line("K is A with its idle cash in the index: %d purchase(s) and %d sale(s) of the index, %s SAR "
                        "in it now; K's value less A's: %s SAR"
                        % (k_arm["index"]["buys"], k_arm["index"]["sells"], fmt(k_arm["index"]["value"], 0),
                           fmt(k_arm["values"][last_s] - book_full["arms"]["A"]["values"][last_s], 0, True))))
    out.append(line())
    n += 1
    out.append(line("%d. THE ORDERS OF A, B, E, F, J AND K (the whole book)" % n))
    out.append(line("Arm", "Plan day", "Symbol", "Shares", "Limit", "Stop", "Session", "Fill", "Exit day", "Exit",
                    "Result", "P/L SAR", "P/L %"))
    for a in BUYING:
        for o in sorted(book_full["arms"].get(a, {}).get("orders", []), key=lambda o: (o["plan_date"], o["symbol"])):
            pl_pct = None
            if o.get("pl_sar") is not None and o.get("cost_sar"):
                pl_pct = o["pl_sar"] / o["cost_sar"] * 100.0
            out.append(line(a, o["plan_date"], o["symbol"], o.get("shares") or o.get("qty") or "",
                            fmt(o.get("limit"), 2), fmt(o.get("stop"), 2),
                            o["session"].isoformat() if isinstance(o.get("session"), _dt.date) else "",
                            fmt(o.get("fill"), 2), o["exit_date"].isoformat() if o.get("exit_date") else "",
                            fmt(o.get("exit"), 2), o.get("result", ""), fmt(o.get("pl_sar"), 0, True),
                            fmt(pl_pct, 2, True)))
    out.append(line())
    n += 1                                        # 1.3.0: each arm's closed trades in money
    out.append(line("%d. THE CLOSED TRADES OF EACH BUYING ARM, IN MONEY (the whole book; an open position is not a "
                    "trade yet)" % n))
    out.append(line("Arm", "Closed", "Won", "Lost", "Average gain SAR", "Average loss SAR", "Gain / loss", "P/L SAR",
                    "The 3 largest gains, % of all gains", "P/L without them SAR", "Average sessions held"))
    for a in BUYING:
        t = trade_stats(book_full["arms"].get(a, {}).get("orders", []))
        if not t["closed"]:
            out.append(line(ARM_NAME[a].split(" - ")[0], 0, "", "", "", "", "", "", "", "", ""))
            continue
        out.append(line(ARM_NAME[a].split(" - ")[0], t["closed"], t["won"], t["lost"], fmt(t["avg_gain"], 0, True),
                        fmt(t["avg_loss"], 0, True), fmt(t["payoff"], 2), fmt(t["pl"], 0, True),
                        fmt(t["top3_share"], 0), fmt(t["without_top3"], 0, True), fmt(t["held"], 1)))
    sess = book_full.get("sessions") or []
    if sess:
        out.append(line())
        n += 1
        out.append(line("%d. THE VALUE OF EACH ARM AT EACH CLOSE (SAR, the last 40 sessions)" % n))
        out.append(line("Session", *[ARM_NAME[a].split(" - ")[0] for a in ARMS]))
        for s in sess[-40:]:
            out.append(line(s.isoformat(), *[fmt(book_full["arms"].get(a, {}).get("values", {}).get(s), 0)
                                             for a in ARMS]))
    out.append(line())
    for h in ("How to read: every arm starts with the same capital at the same close. A buys each pick of the Daily "
              "Plan as cut (OPEN, WAIT or EXECUTED at its last status) with a DAY limit at the top of its entry zone "
              "on the first US session after the cut; B buys the names the plan labelled as the upside arm the same "
              "way (limit 1 %% over its price, stop %s %% under it); C holds that day's holdings in their weights; D "
              "holds SPY; E buys the top of the Rebound_Watch list (US names 20-50 %% under their 52-week high that "
              "analysts still see well above the price) with the shares, limit and stop frozen with the list; F "
              "places A's own orders with the limit at the plan's entry price instead of the top of the zone; J "
              "places A's own orders and leaves differently (below)."
              % ("%g" % stop_pct),
              "A fill is the open when it is at or under the limit and above the stop, else the limit when the "
              "session's low reached it - never the day's low. An arm keeps %s %% of its value in cash and buys fewer "
              "shares when short. A position leaves at its stop (the open when it gapped under it) or at the close "
              "of the %s session after the fill. Each order pays the commission above." % ("%g" % floor_pct,
                                                                                         ordinal(horizon)),
              "J keeps A's stop and has no horizon. From the session after the fill, the first close under the "
              "average of its last %d closes (dividend-adjusted) is sold at the next session's open - the price an "
              "order placed after that close would get. A name that stays above its average is held, so J can still "
              "hold a name when the plan picks it again." % AVG_SESSIONS,
              "K places A's own orders and keeps A's exits and cash floor; the cash above the floor is held in SPY. "
              "Every index trade is at a session's open: cash is raised for the day's orders at their limits "
              "whether or not they fill, the rest over the floor is bought in whole shares, each trade pays the "
              "commission, and a purchase whose commission is over %s %% of it waits. A share of a rising or "
              "falling day is the arm's average day over the market's on those days; an arm is better on this "
              "measure only when it takes more of the rising days than of the falling days." % ("%g" % SWEEP_COST_PCT),
              "Research only: no order comes from this page. A month counts from the arm's value at the end of the "
              "month before (the first month from the capital)."):
        out.append(line(h))
    return out


# ----------------------------------------------------------------------------- #
# The run
# ----------------------------------------------------------------------------- #
def run_once(dry_run: bool, book=None, session=None, now: Optional[_dt.datetime] = None, query=None,
             ensure=None, load=None) -> int:
    now = now or _dt.datetime.now(UTC)
    if not enabled():
        _out("TFB_PAPER_BOOK is off: nothing read, nothing written")
        return 0
    project, dataset = _env("TFB_BQ_PROJECT"), _env("TFB_BQ_DATASET", "tfb_archive")
    location = _env("TFB_BQ_LOCATION", "US")
    if not _ID_RE.match(project) or not _ID_RE.match(dataset):
        _out("ERROR: TFB_BQ_PROJECT / TFB_BQ_DATASET missing or malformed; nothing written")
        return 2
    ds = "%s.%s" % (project, dataset)
    capital = _env_num("TFB_PAPER_START_SAR", 80000.0, 1000.0, 1e9)
    horizon = int(_env_num("TFB_PAPER_HORIZON", 21, 1, 250))
    stop_pct = _env_num("TFB_PAPER_STOP_PCT", 8.0, 0.5, 50.0)
    floor_pct = _env_num("TFB_PAPER_FLOOR_PCT", 10.0, 0.0, 90.0)
    entry_stop = _env("TFB_PAPER_ENTRY_STOP", "off").strip().lower() == "on"          # 1.5.0 [REAL]
    div_keep = _env_num("TFB_PAPER_DIV_KEEP_PCT", 100.0, 0.0, 100.0) / 100.0             # 1.5.0 [REAL]
    status_time = _env("TFB_PAPER_STATUS_TIME", "off").strip().lower() == "on"         # 1.7.0 [STATUS-TIME]
    size_on = _env("TFB_PAPER_SIZE", "off").strip().lower() == "on"                    # 1.9.0 [SIZE]
    fee_mode = "schedule" if _env("TFB_PAPER_FEE", "flat").strip().lower() == "schedule" else "flat"   # 1.6.0
    fee_k = (_env_num("TFB_PLAN_FEE_PER_SHARE_USD", 0.0199, 0.0, 1.0), _env_num("TFB_PLAN_FEE_MIN_USD", 1.99, 0.0, 100.0),
             _env_num("TFB_PLAN_FEE_VAT_PCT", 15.0, 0.0, 50.0))
    run_id = _env("GITHUB_RUN_ID", "local")
    notes: List[str] = []
    rc = 0
    try:
        if query is None:
            from scripts.evidence_board import bq_query as query  # noqa: PLC0415 - one SELECT-only reader
        if session is None:
            from scripts.archive_to_bigquery import make_session  # noqa: PLC0415
            session = make_session()
        if book is None:
            from scripts.run_calendar_sync import _open_book  # noqa: PLC0415
            book = _open_book()
        if ensure is None or load is None:
            import archive_symbol_deep as asd  # noqa: PLC0415 - same folder: the BigQuery loader
            ensure, load = ensure or asd.ensure_table, load or asd.load
        from scripts.daily_plan import _read  # noqa: PLC0415
        from scripts.sheets_quota import call as _quota_call  # noqa: PLC0415
        ledger = parse_ledger(_quota_call(lambda: _read(book, LEDGER_TAB, "A1:AB2100"), _SLEEP, _out,
                                          "reading %s" % LEDGER_TAB))
        lots = parse_lots(_quota_call(lambda: _read(book, COST_TAB, "A1:W400"), _SLEEP, _out, "reading %s" % COST_TAB))
        commission = commission_usd(_quota_call(lambda: _read(book, FILLS_TAB, "A1:M1000"), _SLEEP, _out,
                                                "reading %s" % FILLS_TAB))
    except Exception as e:  # noqa: BLE001 - a failed read leaves the previous page in place
        _out("ERROR: %s while reading the workbook; nothing written" % type(e).__name__)
        return 2
    _out("ledger: %d plan row(s); cost basis: %d lot(s); commission: %s" % (len(ledger), len(lots), commission[1]))

    # 1. copy the ledger into today's snapshot partition, then read every plan back
    snap = now.astimezone(UTC).strftime("%Y-%m-%d")
    stamp_utc = now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    if ledger and not dry_run:
        try:
            plan_schema = SCHEMA
            try:
                ensure(session, project, dataset, TABLE, spec=SPEC)
            except RuntimeError as e:             # 1.7.0: the archive of 1.6.0 has no status_at column yet
                if "columns differ" not in text(e):
                    raise
                if widen_table(session, project, dataset, TABLE, SCHEMA):
                    _out("the plan archive gained its status_at column")
                else:
                    ensure(session, project, dataset, TABLE, spec=(SCHEMA_160,) + tuple(SPEC[1:]))
                    plan_schema = SCHEMA_160
                    _out("WARNING: the plan archive could not be widened: copied without the status time")
                    notes.append("the plan archive has no status-time column yet: a pick leaving the ledger loses "
                                 "the time it was withdrawn")
            keep = {f["name"] for f in plan_schema}
            n = load(session, project, dataset, location, TABLE, snap,
                     [{c: v for c, v in dict(r, snapshot_date=snap, captured_at=stamp_utc, run_id=run_id).items()
                       if c in keep} for r in ledger], run_id, schema=plan_schema)
            _out("copied %d plan row(s) into %s$%s" % (n, TABLE, snap.replace("-", "")))
        except Exception as e:  # noqa: BLE001 - the page is still built from the ledger; the run is marked
            _out("ERROR: the plans were not copied (%s: %s)" % (type(e).__name__, text(e)[:200]))
            notes.append("this run's plans were not copied into BigQuery: the book reads the ledger's 30 days only")
            rc = 1
    try:
        archived = query(session, project, location, sql_plans(ds))
    except RuntimeError as e:
        if "Not found" not in text(e):
            _out("ERROR: the archived plans were not read (%s); the ledger alone is scored" % type(e).__name__)
            notes.append("the archived plans were not read: the book scores the ledger's 30 days only")
        archived = []
    if len(archived) >= MAX_READ:                # Codex P2 on #1119: a capped read is never scored as the whole
        _out("ERROR: the archived plans filled one result page (%d rows); nothing written" % len(archived))
        return 2
    plans = merge_plans(archived, ledger)
    if not plans:
        _out("no plan row in the ledger or the archive; nothing written")
        return 2 if not ledger else rc
    try:                                          # 1.1.0: arm E's frozen orders (none before the first list)
        rebound = query(session, project, location, sql_rebound(ds))
    except RuntimeError as e:
        if "Not found" not in text(e):
            _out("ERROR: the rebound lists were not read (%s); arm E is left empty" % type(e).__name__)
            notes.append("the rebound lists were not read: arm E has no orders in this run")
        rebound = []
    if len(rebound) >= MAX_READ:
        _out("ERROR: the rebound lists filled one result page (%d rows); nothing written" % len(rebound))
        return 2
    first = day(plans[0]["plan_date"])
    orders = arm_orders(plans, stop_pct, status_time)          # A, B and (1.2.0) F; 1.7.0 [STATUS-TIME]
    if status_time:
        late = sum(1 for o in orders["A"] if o.get("withdrawn_at"))
        _out("status time: %d withdrawn pick(s) carry the time of it" % late)
    orders["E"] = rebound_orders(rebound)
    first_b = min((day(o["plan_date"]) for o in orders["B"]), default=None)
    first_e = min((day(o["plan_date"]) for o in orders["E"]), default=None)
    _out("rebound lists: %d arm E order(s) from %d list day(s)" % (len(orders["E"]),
                                                                  len({o["plan_date"] for o in orders["E"]})))

    # 2. the prices: the bars of every name and SPY, from 45 days before the first plan (1.3.0: arm J's average needs
    #    21 closes before its first position; 10 days before 1.3.0)
    since = first - _dt.timedelta(days=HISTORY_DAYS)
    held_since = first - _dt.timedelta(days=LOTS_DAYS)    # 1.3.1: the lots' own window, not the bars' (arm C's start
    #                                                       days are all later than this)
    syms = sorted({o["symbol"] for a in BUYING + TRIAL_ARMS for o in orders.get(a, [])} |
                  {l["symbol"] for l in lots if l["sell"] is None or l["sell"] > held_since})
    try:
        rows: List[Dict[str, Any]] = list(query(session, project, location, sql_spy(ds, since)))
        if len(rows) >= MAX_READ:
            raise RuntimeError("the SPY read filled one result page")
        # Codex P2 on #1119: batches small enough that one result page holds every bar; a full page is refused
        per = max(1, (MAX_READ * 4 // 5) // max(1, len(rows) + 5))
        for i in range(0, len(syms), per):
            got = query(session, project, location, sql_bars(ds, syms[i:i + per], since))
            if len(got) >= MAX_READ:
                raise RuntimeError("a price read filled one result page")
            rows += got
    except Exception as e:  # noqa: BLE001
        _out("ERROR: %s while reading the prices (%s); nothing written" % (type(e).__name__, text(e)[:120]))
        return 2
    bars = Bars(rows)
    missing = sum(1 for s in syms if s not in bars.by)
    _out("prices: %d session(s) of SPY; %d of %d name(s) without bars" % (len(bars.sessions), missing, len(syms)))
    if not bars.sessions:
        _out("ERROR: no SPY session read; nothing written")
        return 2
    if missing:
        notes.append("%d name(s) of an order or a holding have no price bars: an order of one reads 'no price "
                     "bar'" % missing)

    # 3. the arms: from the last session before the first plan, and again from the first upside-arm plan
    def start_before(d: _dt.date) -> _dt.date:
        prior = [s for s in bars.sessions if s < d]
        return prior[-1] if prior else bars.sessions[0]

    comm_sar = commission[0] * 3.75
    real: Dict[str, Any] = {"entry_stop": entry_stop, "div_keep": div_keep}           # 1.5.0 [REAL]
    if status_time:                                                                   # 1.7.0 [STATUS-TIME]
        notes.append("rule of 1.7.0: a pick withdrawn (INVALIDATED) at or after the open of its order's session "
                     "was already a working order - it is placed and scored; withdrawn before that open, it is not")
    if fee_mode == "schedule":                                                        # 1.6.0 [FEE-SCHEDULE]
        real["fee"] = schedule_fee(*fee_k)
        commission = (commission[0], "%s; the account's median %.2f USD an order - %s" % (
            schedule_words(*fee_k), commission[0], commission[1]))
        _out("commission: the broker's schedule (USD %g a share, %.2f at least, + %g %% VAT)" % fee_k)
    notes.append("rules of 1.5.0: %s; dividends %s" % (
        "a buy whose session low reaches its stop is sold at the stop that day (the account's worst case)"
        if entry_stop else "a buy is first checked against its stop the session after it", (
            "as the account keeps them - %g %% of each (US withholding 30 %% on a Saudi resident)" % (div_keep * 100)
            if div_keep < 1.0 else "in full")))
    full = run_arms(orders, bars, lots, start_before(first), capital, comm_sar, horizon, floor_pct, **real)
    both = run_arms(orders, bars, lots, start_before(first_b), capital, comm_sar, horizon, floor_pct,
                    only_after=first_b, **real) if first_b else None
    from_e = run_arms(orders, bars, lots, start_before(first_e), capital, comm_sar, horizon, floor_pct,
                      only_after=first_e, **real) if first_e else None
    # 1.8.0 [TRIAL]: arms L and M, with A and SPY beside them, from the first plan that carries a trial label
    first_t = min((day(o["plan_date"]) for a in TRIAL_ARMS for o in orders.get(a, [])), default=None)
    book_t = run_arms(orders, bars, lots, start_before(first_t), capital, comm_sar, horizon, floor_pct,
                      only_after=first_t, extra=TRIAL_ARMS, **real) if first_t else None
    _out("upside trial: %s" % ("no plan carries a trial label yet" if book_t is None else "L %d order(s), M %d order(s), "
                               "%d session(s) from the first labelled plan" % (
                                   len(orders.get("L", [])), len(orders.get("M", [])),
                                   max(0, len(book_t.get("sessions") or []) - 1))))
    # 1.9.0 [SIZE]: A's orders at the arm's own size - the whole book, and again from the first forward plan
    book_s: List[Dict[str, Any]] = []
    if size_on:
        orders.update({a: [dict(o) for o in orders["A"]] for a in SIZE_ARMS})
        book_s.append(run_arms(orders, bars, lots, start_before(first), capital, comm_sar, horizon, floor_pct,
                               extra=SIZE_ARMS, **real))
        if now.astimezone(RIYADH).date() >= SIZE_FROM:        # from its day, a pick or none: cash against SPY counts too
            book_s.append(run_arms(orders, bars, lots, start_before(SIZE_FROM), capital, comm_sar, horizon, floor_pct,
                                   only_after=SIZE_FROM, extra=SIZE_ARMS, **real))
        _out("size arms: " + "; ".join("%s %d filled, %d waited" % (
            a, order_counts(book_s[0]["arms"][a]["orders"])["filled"],
            sum(1 for o in book_s[0]["arms"][a]["orders"] if o.get("wait"))) for a in SIZE_ARMS))      # counts only
    for a in ARMS:
        s = stats(full["arms"].get(a, {}).get("values", {}), capital)
        c = order_counts(full["arms"].get(a, {}).get("orders", []))
        _out("arm %s: %d session(s), %s, %d order(s), %d filled" % (
            a, len(full["arms"].get(a, {}).get("values", {})),
            "return %s %%" % fmt(s["ret"], 2, True) if s["ret"] is not None else "no value yet", c["orders"],
            c["filled"]))
    cmp_ = limit_compare(full["arms"]["A"]["orders"], full["arms"]["F"]["orders"])       # 1.2.0: counts only
    _out("limits: %d pick(s) tried by both arms; A filled %d, F filled %d" % (cmp_["n"], cmp_["A"]["filled"],
                                                                             cmp_["F"]["filled"]))
    ex = exit_compare(full["arms"]["A"]["orders"], full["arms"]["J"]["orders"])           # 1.3.0: counts only
    _out("exits: %d entr(ies) bought by both arms; A closed %d, J closed %d" % (ex["n"], ex["A"]["closed"],
                                                                               ex["J"]["closed"]))
    cap_a = capture(full["arms"]["A"]["values"], bars)                                     # 1.4.0: counts only
    _out("days: SPY rose on %d and fell on %d of the session(s) scored; arm K traded the index %d time(s)" % (
        cap_a["up"]["days"], cap_a["down"]["days"],
        full["arms"]["K"]["index"]["buys"] + full["arms"]["K"]["index"]["sells"]))
    page = page_rows(full, both, capital, now.astimezone(RIYADH).strftime("%Y-%m-%d %H:%M"), commission, horizon,
                     stop_pct, floor_pct, len(plans), notes, book_e=from_e, book_bars=bars, book_t=book_t,
                     book_s=book_s, fee_of=real.get("fee"))
    if dry_run:
        _out("dry run: %d page row(s) computed, nothing written" % len(page))
        return 0
    try:
        from scripts.daily_plan import write_grid  # noqa: PLC0415
        from scripts.sheets_quota import call as _quota_call  # noqa: PLC0415

        def write() -> None:                          # 1.9.0: every row the tab has is written or cleared
            try:
                rows_now = int(getattr(book.worksheet(TAB), "row_count", 0) or 0)
            except Exception as e:  # noqa: BLE001 - no tab yet: write_grid adds it
                if type(e).__name__ != "WorksheetNotFound":
                    raise
                rows_now = 0
            write_grid(book, TAB, page, WIDTH, max(80, rows_now))
        _quota_call(write, _SLEEP, _out, "writing %s" % TAB)
    except Exception as e:  # noqa: BLE001
        _out("ERROR: %s: the page was not written" % type(e).__name__)
        return 2
    _out("wrote the %s page (%d rows)" % (TAB, len(page)))
    return rc


def main(argv: Optional[Sequence[str]] = None, **kw) -> int:
    ap = argparse.ArgumentParser(description="TFB Paper Book (eight arms on the same money; research only)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(list(argv) if argv is not None else None)
    return run_once(a.dry_run, **kw)


if __name__ == "__main__":
    sys.exit(main())
