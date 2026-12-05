# Commit sheet: decision_ledger 1.1.0 [LABEL-STABILITY]

Date: Sat 5 Dec 2026, morning, Riyadh.

Observe only. Nothing reads the page to decide: no rating, gate, plan or order changes. The ledger's layout and its
keys are unchanged (`LEDGER_VERSION` stays 1.0.0); 1.1.0 adds to the Decision_Ledger page only. No Render deploy:
the script runs in GitHub Actions after each archive run.

## Why

Owner, 4 Dec 2026 22:59 Riyadh (in Arabic): a stock is bought while it reads INVEST and, the same day or the next,
it shows a loss and reads WATCH or DO NOT INVEST. Why, how do we avoid it, and is it solved?

The analysis that night (Claude Doc section "Why a stock reads INVEST, is bought, then reads WATCH") found that the
INVEST label itself is unstable, and that a label decided over several days is steadier. The build order agreed
there starts with a daily figure of label stability and the 2-of-3 label beside today's, in observe mode, before
any change to the label.

## What the page now shows (first, under its header)

**(a) Label stability**, per ledger day, the last 20 days, tradable US names of the Global_Markets page:

| Column | Meaning |
|---|---|
| Snapshot taken (Riyadh) | When the day's snapshot was taken, and where that falls against the US regular session (09:30 to 16:00 New York): before the open, during the session, after the close, or a weekend in New York |
| INVEST | Names reading INVEST that day |
| Still INVEST the next ledger day | Of those, how many read INVEST on the next ledger day ("k of n") |
| Still INVEST 3 ledger days later | The same, on the third ledger day after |
| Shadow label | Names that read INVEST on 2 of the last 3 ledger days |
| Shadow label still on the next day, and 3 days later | The same two counts for the shadow label |
| New to INVEST that day | Names reading INVEST that did not the day before |

A totals row pools every day whose later day is in. A name that left the tradable list counts as not INVEST.

**(b) Why names left INVEST**, the last 7 ledger days: a table of causes, then each name with its scores before and
after, the price change, what held it, and the first later day it read INVEST again. The causes, in the order they
are read:

1. A Conservative-gate exit where the price fell and the momentum score was cut by 5 points or more.
2. One where the momentum score was cut by 5 points or more while the price held or rose (new, see below).
3. One where the growth score moved 8 points or more.
4. Any other Conservative-gate exit ("on the line").
5. Anything else: another gate, or the name left the tradable list.

**(c) Today's investable names**, and the names only the shadow label would keep: on how many of the last 3 and of
the last 5 ledger days each read INVEST, its overall score against the line at 70, and whether its growth score
jumped 20 points or more between two of the last 5 ledger days (the fundamentals switched provider).

The run log adds one line of counts (never a symbol).

### The second cause is new

The replay of 4 Dec had four causes. Read again on the whole ledger (312 exits, 31 Oct to 4 Dec), 28 of the exits
had the momentum score cut by 5 points or more while the price held or rose: on average the momentum score fell 12
points. This is the page's RSI (a plain 14-bar average) losing old up-days from its window.
They sat inside "on the line" (23) and "growth" (5). Split out:

| Cause | 4 Dec replay | 1.1.0 |
|---|---|---|
| The price fell, momentum cut 5+ | 118 | 118 |
| Momentum cut 5+, the price held or rose | - | 28 |
| Growth score moved 8+ | 74 | 69 |
| On the line | 84 | 61 (overall score 0.8 points lower on average) |
| Other | 36 | 36 |

This count is the daily evidence for step 3 of the build order (the standard RSI).

## Read on the ledger as it stands (the 20 days to 4 Dec)

Computed by an independent query on BigQuery (not by the script), for the window the page will show on its first
run before the 5 Dec day is frozen:

| Label | Name-days | Still INVEST the next ledger day | 3 ledger days later |
|---|---|---|---|
| Today's label | 225 | 139 of 224 (62%) | 61 of 220 (28%) |
| Shadow label, INVEST on 2 of the last 3 days | 232 | 174 of 231 (75%) | 78 of 225 (35%) |

About as many name-days, 13 points steadier the next day and 7 points steadier three days later. Both are lower than
the 34-day replay (68% to 81%, 48% to 55%): the window holds the collapse of the investable list (none from 23 to 28
Nov, while the market gate was on hold).

The last 7 ledger days (28 Nov to 4 Dec) had 10 exits: 5 where the price fell with the momentum cut, 1 with the
momentum cut while the price rose, 3 on a growth-score move (one of them left on a Sunday-to-Monday step at the same
price, its growth score 65.86 to 50.33), none on the line, and 1 that left the tradable list. On 4 Dec one name read
INVEST, on 3 of 3 and 5 of 5 days, overall 71.3. (The repository is public: the names are on the page, not here.)

The script's own computations were checked against the independent query on the real rows of 24 Nov to 4 Dec
(11 ledger days, 11 names): every count of (a) matched, and the exits and today's names were the ones above.

## The snapshot time

The page shows when each day's snapshot was taken, because this repository's scheduled runs start late: the archive's
02:05 Riyadh schedule started between 4.6 and 23 hours late over the last eight days. So a ledger day is not always
the same point of the US trading day: 2 Dec was taken during the US session, 3 Dec after the close, 4 Dec before the
open. The label can also change on a day without a US session (the Sunday-to-Monday exit above).

## Checks

| Check | Result |
|---|---|
| tests/test_decision_ledger_v110_stability.py | 35 passed |
| tests/test_decision_ledger.py (1.0.0, unchanged) | 23 passed |
| The 51 test files that read `ci.yml` | 1044 passed, 7 skipped |
| Hand mutants of 1.1.0 | 48 of 48 caught |
| ruff `E9,F63,F7,F82` on `scripts/` and `tests/` | clean |
| `scripts/audit_repository_workflows.py` | errors=0 warnings=0 |
| The read on BigQuery (the exact query of the script, 24 Nov to 4 Dec) | 22 rows: 11 days, 11 names, as parsed |

Mutants caught: the shadow rule (3 of 3, 4 days, more than 2, its window, the day it starts), the step ahead, the
"kept" count (two ways), the days shown, "new", the next day, the order, the pooled totals, each cause's comparison
(the gate, the momentum cut, the price, the growth move, its sign), the exit days, the day it came back, the order of
exits, the growth jump (20 exactly, the largest, its 5 days), k of 3 and of 5, the line's sign, today's order, the
shadow-only names, the session's edges (09:30, 16:00, Saturday), the time zone shown and used, the read's first day,
the switch's default, a short packed day, the action's case, days outside the ledger, a time without a zone, the read's
names (INVEST only, tradable only), the shares in the totals, the shadow total, the shadow kept, the log's counts, the
part's place on the page, the heading's day count.

## Cost

One more SELECT a run on the ledger's last 22 days: about 20 MB (10 MB for 11 days, measured). One row a name (packed), under the reader's 5,000
rows at any size of the investable list.

## Rollback

Repository variable `TFB_DECISION_LEDGER_STABILITY=off`: the page as in 1.0.0, one read less. A failed read of this
part fails the run as any other read does, and the previous page stays.

## Files

| File | Change |
|---|---|
| scripts/decision_ledger.py | 1.0.0 -> 1.1.0: the read, its parse, the three parts, the page and the log line |
| tests/test_decision_ledger_v110_stability.py | new, 35 tests |
| .github/workflows/decision_ledger.yml | 1.1.0: passes `TFB_DECISION_LEDGER_STABILITY` |
| scripts/verify_deployment.py | the pin: decision_ledger 1.1.0 |
| .github/workflows/ci.yml | 1.1.131: the new test file in the lean lane |
| docs/evidence/ (this sheet) | new |

## Next (step 2, observe first)

The design is in the Claude Doc: the label decided over several days at the source, one value per company for the
fundamentals that two providers give differently, and the standard RSI. Nothing of it is switched on here.
