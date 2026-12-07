# Commit sheet: daily_plan 1.31.0 [REBOUND] + rebound_watch 1.1.0 [EARN-LAST] + workflows: the rebound list as a second source of names

Date: Mon 7 Dec 2026, afternoon, Riyadh. It follows daily_plan 1.30.0 (#1205) and is stacked on it.

Owner's message (15:06, in Arabic): apply every required and proposed update to the live system now, measure, and
correct the live system where it is wrong; no purchase or sale without a review first, even where the system says
otherwise.

## Why

With an analyst upside of 30 % and a risk score under 30, the engine's own list gives the plan almost no name while
the US market falls. Its score keeps a fallen name at HOLD, REDUCE or SELL. The plan of 7 Dec was cut with no pick.

The afternoon's review read back:

- 59 weeks of prices: the names 20 to 50 % under their high gave 2.1 to 2.6 points more than the average name over
  four weeks while the market was weak or in a shock;
- November: the names of the rebound list's own screen gave 3.1 points more than the average name.

The list's paper arm (arm E) has five days of record, and they are mixed. The rule is read back, not proven forward.

## Found while wiring it (read-only, 7 Dec)

**The list's earnings check has read "unchecked" on each of its six days** (30 Nov to 7 Dec). The earnings calendar
answered for under a quarter of the candidates each day (68 of 291 on 7 Dec). None of the first five names of the
list carried an earnings date on five of the six days.

So the screen "no earnings within 7 days" was not applied to most names, and arm E's paper record includes names
bought without that check.

**Cause:** the calendar lists a report only once the company has announced it. A name that reported last week has no
"next" date for about two months. Read on 7 Dec for the list's first five names: one had reported on 1 Dec, and none
had a next date listed.

**Fix, in this change:** `rebound_watch` 1.1.0 reads the last report too, and the plan does not buy a name the list
gives no earnings date for (`TFB_PLAN_REBOUND_NEED_EARN`).

## What

**`scripts/daily_plan.py` 1.31.0 [REBOUND]** - `TFB_PLAN_REBOUND` = off (the code's default: no read, value for value
1.30.0) | on.

After the cut of the engine's list, the plan reads the `Rebound_Watch` page and buys from it when all of these hold:

- the state rule is enforced and reads the US market as weak or in a shock, and the deep-fall guard does not hold;
- the list was cut `TFB_PLAN_REBOUND_MAX_AGE_D` (4) days ago or less;
- the plan's own picks leave a seat: `TFB_PLAN_REBOUND_PICKS` (1) a cut, inside the state rule's count.

The first `TFB_PLAN_REBOUND_TOP` (5) names are read in the list's order and re-checked on the day's price:

- still `TFB_PLAN_REBOUND_FALL_MIN` to `_MAX` (20 to 50) % under the 52-week high;
- no earnings inside the plan's window;
- `TFB_PLAN_REBOUND_NEED_EARN` on (default) | off: a name with no earnings date ahead on the list is not bought;
- not on the engine's list (its own pass decided it);
- not a sector the day's picks already fill.

What is left goes through `decide()` itself, in a second pass with the cash and the holdings as the first pass left
them. Every other rule of the plan applies as it stands: the evidence rule's analyst upside, the regime rule's block
list, the cool-down, the re-entry test, the sector limit with holdings, the cash floor, the minimum ticket and the
Exit Plan's stop. One limit is lifted: the evidence rule's risk score, because the list's screen stands in for it.

- **The first pass's picks are in the second pass's account** (Codex, two P2 on #1206, fixed before the merge):
  - their sectors count against the day's sector cap and, with the holdings, against the limit with holdings;
  - their cost is out of the cash and in the holdings' value, by symbol too, so the group cap reads them.
- **Size:** `TFB_PLAN_REBOUND_SIZE_PCT` (50) % of the usual one, or the state rule's cut when that is smaller.
- **Targets:** the analyst target's (half way, and all of it).
- **The row:** a PICK like any other, rank 900 + its place on the list. Its first label reads, for example:
  `SECOND SOURCE - the rebound list of 2026-12-07, place 1: 40.0% under its 52-week high; the engine's own call on it
  is SELL; next earnings 2027-01-20. 50% of the usual size. Review it before any order`.
- **The list's waiting names are not written to the ledger.** They are not the engine's qualified names, and the
  views that measure the qualified names read that ledger.
- **Run log:** one line of counts and rule words, no symbol and no amount. Example: `rebound source on: 5 name(s)
  read, 0 through the re-check, 0 bought - no name of the list passed the re-check | left out: 5 no earnings date
  ahead on the list`. When the source is not read, the line says why (the state, an old list, no seat).
- The "rules in force" line of 1.30.0 ends with `| rebound list: on`.

New pure functions: `read_rebound`, `rebound_rows`, `second_source`; `rebound_mode`.

**`scripts/rebound_watch.py` 1.1.0 [EARN-LAST]**

- For a name with no next earnings date, the calendar's last report is read (100 days back, a few batched calls).
- A report in the last `TFB_REBOUND_EARN_CLEAR_D` (60) days means the next one is weeks away. The name's earnings
  cell then reads `reported YYYY-MM-DD`, it counts as answered, and it is not left out. 0 turns the read off.
- The value is stored in the frozen log's existing `earn_date` text column. No schema change.
- A name with neither date stays on the list as before; the plan does not buy it.
- The page's words: it said "observe only" and "real money after four weeks". It now says what the Daily Plan does
  with the list. The screen's other tests, the list's order, the freeze and arm E's rules are unchanged.

On the plan's side a date counts when it is the next report's and ahead, or the last report's and
`TFB_PLAN_REBOUND_EARN_CLEAR_D` (60) days old or less on the plan's day. The pick's label then reads
`last reported 2026-12-01` in place of `next earnings ...`.

**Workflows:** `daily_plan.yml` 1.28.0 (`TFB_PLAN_REBOUND` on, the knobs at the code's defaults) and
`rebound_watch.yml` 1.1.0 (`TFB_REBOUND_EARN_CLEAR_D` 60).

Also: `verify_deployment` pins `daily_plan` 1.31.0 and `rebound_watch` 1.1.0; ci.yml 1.1.146 lists the new test file;
older test files accept the new versions.

**When it starts:** the list is frozen once a day. The first list cut by 1.1.0 is the first the plan can buy from;
a list cut by 1.0.0 carries no last report, so the plan buys nothing from it.

## Known gaps

- **Earnings dates:** a name whose last report is 61 to about 80 days old, with no next date announced, reads as
  not checked and is not bought. The 60 days rest on quarterly reporting about 90 days apart; a company that reports
  twice a year is cleared for 60 days all the same, which is safe (its next report is further away).
- **The paper arm's record** before 1.1.0 includes names bought without the earnings check. Measure arm E from the
  first day its check reads "checked".
- **Ex-dividend dates:** `Calendar_Events` carries few of the list's names, so the plan's dividend-tax rule seldom
  reads one for them. The pick then carries the label "earnings date not on the calendar" from the plan's own check.
- **One name, two calls:** the main page shows the engine's call (often SELL or REDUCE) for a name the plan buys from
  the list. The pick's first label says so; the consistency check reads it as INFO ("open pick, main page says 'not
  seated'").
- **No keep rule:** a pick from the list is chosen anew each day in the list's order.

## Owner's side

- No Render change and no ENV change on Render. No order comes from the plan by itself.
- **Rollback:** repository Variable `TFB_PLAN_REBOUND=off`.

## Tests

`tests/test_daily_plan_v1310_rebound.py` (7 cases):

- R1 `read_rebound`: the cut day and the rows; a page with no list.
- R2 `rebound_rows`: the fall range, the earnings window, a missing or past earnings date, the engine's list, the
  sector cap, the count of names read.
- (in R4) a last report clears a name inside the 60 days and not outside them; the label reads `last reported ...`.
- R3 `second_source` says why it does not read: off, a calm market, the deep-fall guard, a state only observed or
  not read, an old list, no cut date, an empty list, no seat.
- R4 a pick: through `decide()`, half the size of the same name on the engine's list (49 shares against 99), rank
  901, the first label, the targets, the Exit Plan's stop when read, a failed stop read, the size knob, the regime
  rule's block list.
- R5 beside the engine's picks: the sector cap, the cash the first pass took, a third pick, two names a cut; a cap
  of two a sector counts both passes; an enforced group cap reads the first pass's buy.
- R6 a whole run: off reads nothing; on writes the PICK row and no waiting name of the list; a page that is not
  there changes nothing.
- R7 the knobs, the workflow's defaults, the version, the pins, the CI list.

`tests/test_rebound_watch.py`: R2b - a name that reported lately is answered and stays on the list; 0 days or no
reader is 1.0.0; a reader that fails changes nothing else.

With the Daily Plan's other files and the suites that read the plan, the list or the workflow (19 files): 489 passed.

## Read-back after the merge

- The next 🔁 Rebound Watch cut: `earnings check checked (N of M answered)` in its run log.
- The next 🗓️ Daily Plan cut: the `rebound source on: ...` line and its counts.
- Weekly: the picks from the list against the engine's picks and the S&P 500 fund.
