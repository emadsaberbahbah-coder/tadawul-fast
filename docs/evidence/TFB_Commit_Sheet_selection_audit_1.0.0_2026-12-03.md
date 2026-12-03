# TFB Commit Sheet — selection_audit 1.0.0 (what each restriction kept out, and what that group did next)

Date: 2026-12-03 (Thursday) · Lane: GitHub Actions (new workflow, chained after the universe archive and the index archive) · Gate: `TFB_SELECTION_AUDIT`, on by default — the page writes its own tab and nothing else · Observe only: nothing reads the page · No Render change · No Apps Script change · No rating, gate, plan or order changes.

## Why
Owner, 3 Dec 2026 at 15:30 Riyadh (in Arabic): we put many restrictions on the investments, let us free some; review the selection by looking at the best stocks and why they were excluded, and the best ways to add an investment.

The review of that day read one month and found the largest excluder to be the engine's own REDUCE or SELL rating, and that the names it kept out did better than the names marked investable. One month is not a basis for lifting a restriction. And nothing in the system measured a restriction at all: every page shows what was chosen, none shows what was kept out.

## What
**`scripts/selection_audit.py` 1.0.0** makes three reads of BigQuery and writes the tab **Selection_Audit**:

1. **The snapshot days** of the universe page (`global_markets`, two small columns). A day is read only when its snapshot was cut before 08:00 UTC, when US pre-market trading can start.
2. **The windows.** One base a week: the first snapshot read from Sunday (a Sunday or Monday snapshot was refreshed over the weekend, so it holds Friday's close). For 1, 2 and 4 weeks, the end is the first snapshot read on or after that many days later, at most 3 days after. The market is SPY between the last session before each of the two snapshots. A window waits when the index series does not yet hold every session it needs.
3. **The audit** (`v_universe`, only the snapshot days of the windows). US names of the Global_Markets page an account can trade: price 5 or more, market value 300 million or more, a million dollars or more traded a day. **A price counts only when it is a close**: both prices of a name must have been refreshed after 21:05 UTC of the session they are measured from; the others are counted and left out. A move beyond a factor of three is left out.

The page:
- **Each restriction over the months.** For REDUCE or SELL, HOLD, STRONG SELL or AVOID, the conservative gate, moderate risk kept out, high risk kept out, and the whole watch list: in how many separate months (one 4-week window a calendar month, the month's first with 15 investable names or more) the names it kept out did at least as well as the investable names. Three such months make a case to lift a restriction; the page says "a case to lift it, for the owner to decide" and decides nothing.
- **The latest window of one, two and four weeks**, by investability status, rating, stated reason, risk bucket (all names, and the names kept out only), score band and distance under the 52-week high: names, average, points over the market, share that beat it, share 15 points or more over it and behind it; and how many of the large moves were investable.
- **Week by week**, the last 12 base weeks at one week.

**`.github/workflows/selection_audit.yml`** 1.0.0 runs it after every successful run on main of "🗄️ BigQuery Archive" and "🌍 BigQuery Market Series", and on dispatch (with a dry run). A chained run passes `--if-new`: it makes the two small reads and makes the third only when a window ended today or yesterday. **`scripts/verify_deployment.py`** pins 1.0.0. **`.github/workflows/ci.yml`** 1.1.125 runs the tests in the blocking lane.

## What the audit reads today (3 Dec 2026; the universe archive starts on 31 Oct)
Run in BigQuery through the read-only connector with the script's own SQL. Four weeks: the universe of 1 Nov read again on 29 Nov, which is the close of 30 Oct to the close of 27 Nov. SPY: -3.63%.

| Group | Names | Average | Beat SPY | 15 points or more over it | 15 or more behind it |
|---|---|---|---|---|---|
| All tradable names | 2,943 | -2.17% | 60% | 10.9% | 10.1% |
| Investable (rated buy) | 66 | -3.69% | 61% | 3.0% | 6.1% |
| Watch list | 2,870 | -2.14% | 60% | 11.1% | 10.2% |
| Rated REDUCE or SELL | 1,698 | -0.54% | 63% | 14.3% | 8.7% |
| Rated HOLD | 925 | -1.69% | 63% | 6.4% | 3.8% |
| Rated STRONG SELL or AVOID | 254 | -14.46% | 25% | 7.5% | 43.7% |
| The conservative gate | 413 | -1.63% | 63% | 6.5% | 2.4% |
| Moderate risk, kept out | 1,195 | -0.04% | 63% | 14.1% | 6.2% |
| High risk, kept out | 832 | -6.64% | 42% | 14.5% | 25.7% |
| Low risk, kept out | 850 | -0.68% | 73% | 3.5% | 0.6% |
| Score 60 or more | 496 | -2.80% | 62% | 4.8% | 3.6% |
| Score 50 to 60 | 1,176 | -0.30% | 66% | 10.2% | 5.3% |
| Score under 50 | 1,271 | -3.67% | 53% | 14.0% | 17.1% |

- 322 names ended 15 points or more over SPY; 2 of them were investable. 297 ended 15 or more behind it; 4 were investable.
- **One month read, so no restriction has a case yet** (the rule needs three). In this month the names kept out did at least as well as the investable names for five of the seven: REDUCE or SELL (+3.1 points), HOLD (+2.0), the conservative gate (+2.1), moderate risk (+3.6), the whole watch list (+1.5). Not for STRONG SELL or AVOID (-10.8) or high risk (-3.0): those two kept out names that did fall.
- The investable names ended level with SPY (-3.69% against -3.63%), not behind it.

One week at a time:

| Universe of | SPY | Investable (names) | Rated HOLD | Rated REDUCE or SELL | Rated STRONG SELL or AVOID | All tradable |
|---|---|---|---|---|---|---|
| 1 Nov | -2.70% | -2.80% (66) | -1.10% | -0.60% | -5.95% | -1.27% |
| 8 Nov | +2.59% | +1.29% (69) | +1.46% | +1.21% | +0.72% | +1.25% |
| 15 Nov | -8.56% | -6.20% (40) | -6.13% | -7.58% | -15.59% | -7.83% |
| 22 Nov | +5.58% | +5.09% (9) | +3.94% | +6.98% | +10.11% | +6.33% |

Four weeks are four observations. They are on the page so that the fifth and the twentieth are too.

## Found on the way
1. **A daily snapshot's price is often not a close.** The archive copies the page as it stands, and the page's prices are those of its last refresh. On most of the days checked from mid November that refresh ran between 19:25 and 20:20 UTC, about an hour before the US close. Of the tradable US names, the share whose price was refreshed after the close of the session before: 99% or more on each Sunday and Monday snapshot of November (100% on eight of the ten). On the six other days checked: 0% on 18 Nov, 21 Nov and 3 Dec, 91% on 10 Nov, 95% on 7 Nov, 100% on 28 Nov. The other days were not checked. Checked on three large names: where the refresh came after the close, the snapshot price equals the archived bar's close; on 3 Dec it is 0.2% to 0.3% off. The audit therefore starts each week on Sunday and scores a name only on closing prices. Other readers of a daily snapshot's `current_price` are not changed by this PR.
2. **The snapshot of 2 Dec was cut at 18:08 UTC**, during the US session, and replaced that day's partition (the archive loads a day with WRITE_TRUNCATE). The selection review of 3 Dec ended its month on that snapshot, so its figures are the close of 30 Oct to about 18:00 UTC on 2 Dec. The order of its groups is the same on the audit's window. One of its figures is not: it read 32% of the 65 investable names of 2 Nov ahead of SPY; to the close of 27 Nov, 60% of the same 65 were (39 names). SPY rose 1.4% in the three sessions between, and those names fell further.
3. **A read of `v_universe` costs the whole day whatever columns it asks for**: the view keeps each row as one array. About 15 MB a day of the Global_Markets page, 21 MB of all four pages. The audit reads the days from the page's own table (under 2 MB for nine days) and the view only for the days of its windows: 77 MB for the five days of today's run.
4. **Few names were investable after the fall.** Tradable names marked investable on the four Sundays of November: 66, 69, 40, 9.

## Evidence
- `tests/test_selection_audit.py`: 12 tests, D1, W1 (two), A1, P1, R1, G1, N1 (four), Y1 (the two small reads; the windows, the Sunday week, the end's three days, the market's sessions, and when a window waits; the audit read; the rows and the stale count; the restrictions over the months, "at least as well" and the three-month rule; the page; off, a bad dataset, each read failing, no day, no window, nothing new, a capped read, no row, a dry run and a run; the workflow, the pin and the lane).
- Hand mutants: 241 of 241 killed. A first run left four alive and a later one left one (an order that held by chance); each got a test.
- The three reads were run in BigQuery on 3 Dec through the read-only connector with the script's SQL: the figures above are theirs. Before the closing-price rule, the same join on the review's own two days reproduced the review's figures (65 investable names at -4.38%, the REDUCE or SELL names at 0.0%).
- `ruff --select E9,F63,F7,F82`: clean. Workflow audit: 0 errors, 0 warnings. Render environment contract: current.

## Not covered
- Prices are not adjusted for dividends, and a name absent from the later snapshot is left out: a name that was delisted or dropped from the page in the window is not in its group's result.
- A group is every name of it, equally weighted, held for the window. It is not a portfolio: no costs, no sizing, no limit on how many names an account could hold.
- A month is one observation. Three months are a floor the owner set for a case to be made, not a test of significance. Windows of neighbouring base weeks overlap; the month rule uses one window a month so that its months do not.
- A name's group is the engine's label on the base day. A name re-rated during the window stays in its first group.
- A week whose Sunday and Monday snapshots are both missing or cut late starts on a weekday, where most prices may not be closes: its names are then left out and the window has few or none ("without a closing price" on the page).
- 21:05 UTC is after the US close in both winter and summer time; in summer it leaves out a price refreshed in the hour after the close. Whether the provider's price ever carries an after-hours trade was checked on three names and four days only.
- The index: a window waits when the session before a snapshot is more than five days back or the series has not reached the last weekday before its end. A single missing session inside the series cannot be seen without a trading calendar.
- `--if-new` looks at the newest window that is ready. A window that waited for the index for more than a day is scored with the next new window, or on dispatch.
- A page half filled when the archive copied it is not detected. The day's rows have been constant (about 6,600).
- The page is not read by the Learning Watch, the plan or the gate.

## After the merge
The workflow runs after the next universe or index archive run. A chained run scores only when a window ended that day or the day before: the next is the Sunday snapshot of 6 Dec. A dispatch from Actions (🚪 Selection Audit) writes the tab at once. Nothing else changes.

## Rollback
Repository variable `TFB_SELECTION_AUDIT=off` (the owner sets it), or `git revert`. The tab can be deleted by hand.
