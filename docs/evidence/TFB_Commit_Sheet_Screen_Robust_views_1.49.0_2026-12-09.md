# Commit sheet: a lead that leans on one name is not proof (views 1.49.0, Learning Watch 1.4.0, 9 Dec 2026)

Owner, Wed 9 Dec 2026 14:30 Riyadh, after the replay of today's rules on the longest record and the outside review's own replay: "please look to improve the program as per the recommdadtions".

The three recommendations of that afternoon's reply were: keep deal names out of every performance figure that is read as proof; let the forward days decide; find out why losing names pass the screen.

## What the replay had shown

Today's rules, replayed point in time on the US names from 8 Sep, read +3.7 % against -4.4 % for the S&P 500 fund. Most of that lead was one name. It stood among the first three of the screen on 40 of 61 days and rose 16 % in one session on a tender offer. Without it the same rules read +1.2 %. The outside review found the same from its own sample.

No figure of the program said so by itself. This build makes the program say it.

## 1. The names a deal has pinned (`v_deal_names`, file 162)

The view finds a deal from the bars alone. No symbol is written anywhere.

A session is the day of a deal when all of these hold, per symbol and price basis of `v_bars_clean`:

- its close is 10 % or more above the close before;
- the 20 sessions before it (15 or more on record) moved 0.8 % a day or more on average (a line that never moved is illiquid, not pinned);
- the 5 sessions after it all traded, moved 1.2 % a day or less on average, and 0.4 times the range before or less;
- every close of those 5 sessions stayed within 3 % of the day's close.

The deal is confirmed on the fifth session after. It stands until the first close more than 10 % from the day's close (`break_date`). The view also gives the session before the day of the deal (`before_date`).

Read on 9 Dec: two deals in the whole bar archive, both offers for US names. One is of Nov 2025 (+27 %, broken in Aug 2026) and one of Nov 2026 (+16 %, pinned now). Loosening the rule to 8 %, 2 % and no ratio brings in illiquid lines and price-limit days, not deals.

What it does not find: an offer paid in shares, a contested offer, a deal of under 10 %, and any deal younger than five sessions. Two cases fix nothing, so the numbers are a starting rule.

## 2. The screen without what a lead can lean on (`v_screen_robust`, file 163)

The list: per US signal day, the first 3 names by analyst upside that today's screen passes (INVESTABLE, upside 30 % or more, risk under 40). Two sets of days: any day, and after a calm close (the plan buys USD names only then).

Four arms, each ranked again after its names are taken out:

| Arm | What is left out | Look-ahead |
|---|---|---|
| all names | nothing | none |
| no deal names | a name whose result window ends after the session before a deal of `v_deal_names` | hindsight, on purpose: it measures the list without the windfall |
| no earnings week | a name whose next earnings date is 0 to 7 days ahead on the newest calendar snapshot before the day | none: this is the plan's own earnings gate |
| no top name | the one name that added most to the list in that sample, horizon and set of days | none needed: it reads the record |

Two rules come from the review of this PR (Codex P2 on #1226):

- **Coverage.** A day counts for an arm only when at least 4 in 5 of the names on its list carry a result for the horizon. With a list of 3 or fewer that means every one of them. A list is never read from the one name whose result happens to be in. This is the coverage rule of `v_state_rank_trial`.
- **The deal window.** A result is priced on the first bar on or after its nominal end. So a window that ends on a weekend or a holiday just before the deal is priced on the day of the deal. The arm therefore leaves out a name when its window ends after the session before the deal. On 9 Dec this moved 2 more name-days out of the 2W list (17, was 15).

The verdict is the fixed one of `v_state_rank_trial` (thin / ahead / behind / no edge / unstable), with t_adj = mean / sd × √(days / horizon days) on 7 and 14 calendar days.

**The new rule of reading.** The 'all names' row reads "works" only when each of the three other arms has a gap above zero and a t_adj of 1 or more. Otherwise it reads "ahead, but not proven without what was left out", which Learning Watch groups as NEUTRAL. One windfall can no longer carry a rule.

### Read on 9 Dec (in-sample, 2W, mean daily excess of the list over the S&P 500 fund)

| Days | Arm | days | gap pp | t_adj | reading |
|---|---|---|---|---|---|
| any day | all names | 61 | +2.29 | 0.96 | in-sample: no edge |
| any day | no deal names | 61 | +1.35 | 0.53 | in-sample: no edge |
| any day | no earnings week | 59 | +2.23 | 0.80 | in-sample: no edge |
| any day | no top name | 50 | +1.40 | 0.35 | in-sample: no edge |
| after a calm close | all names | 29 | +2.29 | 0.69 | in-sample: no edge |
| after a calm close | no deal names | 29 | +2.05 | 0.60 | in-sample: no edge |
| after a calm close | no earnings week | 29 | +3.11 | 0.90 | in-sample: no edge |
| after a calm close | no top name | 18 | +1.73 | 0.20 | in-sample: thin |

The best name is the deal name. It carries 72 % of the list's whole sum at 2W and 95 % at 1W. Nothing is proven with it, and nothing without it.

The deal records also sit in the Decision page tile, where they matter less: of 3,084 scored INVESTABLE records, 55 touch a deal. Without them the hit rate moves from 46.4 % to 45.5 %, and the mean excess from +0.80 pp to +0.50 pp. The tile is not changed.

## 3. Why losing names pass the screen

From the same record (the 2W result of the 120 screened calls of 24 names that are not the deal name), 21 calls ended more than 10 pp behind the fund.

- 7 of the 21 sat in an earnings week. The plan's earnings gate (`TFB_PLAN_EARN_DAYS` 7) already holds those. The replay of 9 Dec had not applied the gate, so it overstated the losers the plan would have bought.
- The other 14 fall on six names with no common mark.
- The idea tested was "a high target while the price falls marks a loser". The record does not support it. The screened names 15 % or more under their 60-day high ran ahead of the others (+5.0 pp on 47 calls against -1.4 pp on 73). Among all INVESTABLE US names the same split changed sign between the halves of the record.

No new rule is earned. The plan is not changed.

## What is not changed

No recommendation, gate, rank, count or order changes. The live system never reads BigQuery. A change to the plan is earned only on the forward rows (from 10 Dec 2026), and only on the owner's word.

## Files

- `sql/bigquery/162_v_deal_names.sql`: new view. It reads `v_bars_clean` once.
- `sql/bigquery/163_v_screen_robust.sql`: new view. It reads `v_state_names`, `v_calendar_events` and `v_deal_names`, once each. Its SELECT ran read-only on 9 Dec with the deal rule in line; the table above is its output.
- `scripts/apply_bq_views.py`: 1.48.0 -> 1.49.0. `scripts/learning_watch.py`: 1.3.0 -> 1.4.0, one registry entry (every row of `v_screen_robust`; the best name's symbol is never read). `scripts/verify_deployment.py`: both pins.
- `tests/test_bq_views.py`:
  - the hashes of the two views;
  - the order of files and objects, where each tail index moves by two;
  - case v78: the deal rule modelled in Python on made-up bars (pinned, broken, still moving, illiquid, under 10 %, drifting, untraded); the deal window checked against the engine's "first bar on or after" rule on a made-up calendar with a weekend and a holiday; the coverage rule; the screen, the no-look-ahead calendar join, the four arms and the verdict; the reading modelled in Python and classified by Learning Watch; no symbol in either file.
- `tests/test_forecast_record.py`: the order after `v_forecast_record`.
- `tests/test_learning_watch.py`: 24 records, the words of the new record, and that it reads no symbol.

## After merge

Run `bq_views write` (manual dispatch on main). It creates the two views and verifies every object. Learning Watch reads `v_screen_robust` from its next run.
