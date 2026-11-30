# Commit sheet: ipo_watch 1.0.0: every new listing, from its filing to the end of its seasoning (observe only)

Date: Mon 30 Nov 2026, afternoon, Riyadh.

Owner's request (13:02): "system should add and recognize new IPO's before starting ... if you agrred with new IPO
should be all process automtic". At 13:13 (in Arabic): start all the improvements.

## Why

Until now a new listing was seen only by `universe_maintenance` 1.1.0. That lane runs once a week. It reads only
PRICED US listings that began trading at least 30 days ago, and its switch is in observe mode. Nothing was seen before
the first trade.

The evidence sets the rule. Ritter's record covers 9,253 US IPOs of 1980-2024:

- The first-day gain averaged 18.9 %. It goes to holders allotted at the offer price. This account cannot be one:
  IBKR's US IPO programme needs US residence.
- Bought at the first close, the average IPO lagged the market by 20.5 points over three years.
- The lag was 30.7 points for firms unprofitable at listing, and 2.1 points for firms with sales of 1 billion USD or
  more.
- The gap opens in the second six months, when insider lock-ups usually end.

So the system must know every listing early, and must not buy it early.

## What

`scripts/ipo_watch.py`, once a Riyadh day, on the first run of the day:

1. **Reads** the provider's IPO calendar (EODHD `calendar/ipos`) for first-trade dates from 200 days back to 45 days
   ahead. One call.
2. **Makes one row per deal.** A repeated deal is read once: a priced line wins, then the later date. Each row has:
   - its market (US, Saudi or other);
   - its kind (a blank-check company is left out);
   - its deal size (the offer price, else the middle of the range, times the shares), also in USD: a SAR deal is
     converted at the peg (3.75), and a deal in another currency has no USD size (Codex P2 on #1130);
   - where the offer sits in its range;
   - an estimated lock-up end (the first trade + 180 days).
3. **Stages it:** FILED -> EXPECTED -> PRICED -> FIRST DAY -> SEASONING (session n of 30) -> SEASONED. DATE PASSED
   means an expected date went by without a price. Sessions follow each market's week (US Monday to Friday, Saudi
   Sunday to Thursday).
4. **Reads the rules, in words:**
   - WATCH before the first trade;
   - NO BUY in the first 30 sessions;
   - after that, "the universe lane decides";
   - NO NEW BUY in the 10 sessions before the estimated lock-up end;
   - LEFT OUT for a blank-check company or a deal under 100 million USD.
5. **Marks changes:** NEW, or the stage a deal came from, against the previous snapshot.
6. **Freezes** the day's snapshot once in BigQuery `ipo_watch_log` (one partition a day). A later run of the same day
   changes nothing. An empty day is frozen by one marker row. A day whose page was not written is rebuilt from the
   frozen rows.
7. **Writes** the page `IPO_Watch`: Not trading yet, Just listed, Seasoned, and how to read the page.

**Observe only.** Nothing here places an order, adds a symbol to a page, or changes a plan or a gate. Adding a
seasoned listing to Global_Markets stays the universe lane's job (`TFB_UNIVERSE_IPO`, the owner's switch).

**Not in 1.0.0:** a Saudi feed. The provider's calendar carries Saudi offerings rarely or never; a Saudi row is shown
when it does. The Saudi retail window is the owner's own step. A Saudi source is the next version.

**Public logs:** counts only. No symbol, name or amount.

**Workflow** `ipo_watch.yml` 1.0.0 runs after every Daily Plan run and on dispatch (`dry_run`). It has no cron. Seven
knobs are repository Variables with defaults; the switch is `TFB_IPO_WATCH` (default `on`; `off` reads and writes
nothing).

## Files

| File | Change |
|---|---|
| scripts/ipo_watch.py | new, 1.0.0 |
| .github/workflows/ipo_watch.yml | new, 1.0.0 |
| tests/test_ipo_watch.py | new: I1-I6, 16 tests |
| scripts/verify_deployment.py | the pin `("ipo_watch", "1.0.0", "ipo watch")` |
| .github/workflows/ci.yml | 1.1.112: runs tests/test_ipo_watch.py after tests/test_rebound_watch.py |

## Evidence

- `tests/test_ipo_watch.py`: 16 passed.
- Every suite that reads ci.yml, verify_deployment or the workflows: 2,996 passed.
- Hand mutants: 15 of 15 killed (a priced line not winning, the seasoning edge, the offer ignored, the guard's edge,
  no size floor, a first snapshot marking all new, a second freeze the same day, other markets shown, one week for
  both markets, zero read as a number, a lock-up before trading, the Saudi venue, a SAR deal not converted, an empty
  currency, another currency read as USD).

## Limits

- The feed's field names are taken from the provider's documentation and from the same call in
  `universe_maintenance`. The first live run is the check: a dispatch with `dry_run` prints the counts.
- The feed looks about three weeks ahead and has no "withdrawn" stage, so a deal that is pulled shows as DATE PASSED.
- Holidays are not modelled in the session count.

## Deploy

No deploy step. After the merge, the first Daily Plan run of the day triggers it. The BigQuery table is created on
the first run. To switch it off: repository Variable `TFB_IPO_WATCH` = `off`.
