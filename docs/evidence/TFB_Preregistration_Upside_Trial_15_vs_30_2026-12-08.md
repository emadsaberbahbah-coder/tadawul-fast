# Pre-registration — the upside trial: an analyst upside of 15 % against 30 %

**Registered:** 8 Dec 2026, before the first trial day.
**Built in:** `scripts/daily_plan.py` 1.35.0 `[TRIAL]`, `scripts/paper_book.py` 1.8.0 `[TRIAL]`.
**Status:** observe only. The trial changes no pick, size, status or order of the Daily Plan.

## The question

Does the Daily Plan do better when its evidence rule asks for an analyst upside of 30 % than when it asks for 15 %?

## Why it is asked

The plan moved from 15 % to 30 % on 7 Dec 2026 (daily_plan 1.30.0). The evidence for that was a read-back of
1 Sep to 4 Dec:

- Lots with an upside of 15 to 30 %: 100 lots, 33 % profitable, −2.7 % a lot.
- Lots with an upside of 30 % or more: 33 lots, 55 % profitable, +0.6 % a lot.
- The book under both new rules: +4.3 % on 11 trades (+2.0 % without one name under a cash offer), with 36 % of
  the account invested on average, against −4.8 % for the S&P 500 fund.

That is development evidence, not proof:

- The limit was chosen and scored on the same quarter.
- Eleven trades is a small sample, and the same names and weeks repeat across lots.
- The 30 % book held less of the money in the market during a falling quarter, so part of its lead is exposure,
  not selection.
- On every tracked US name (views 1.45.0), the 30 % band did not beat the 15-to-30 band over a week in a calm or a
  weak market. It was ahead only in a shock.

Two outside reviews (8 Dec 2026, findings CG-8 and CG-31, CG-34 to CG-38) reached the same reading: undecided, and
no other limit should be fitted on the same record.

## The two arms

| Arm | Role | Analyst upside asked |
|---|---|---|
| L | the control | 15 % |
| M | the challenger | 30 % |

The limits are constants in the code (`TRIAL_LIMITS`). They are not repository Variables: a registered trial does
not move when the live limit moves.

### How each arm's orders are made

At each cut of the Daily Plan, the engine's list goes through the plan's own decision twice more: once with the
evidence rule enforced at 15 %, once at 30 %. Nothing else differs between the two passes. Both use the same:

- cash and holdings of the account at that cut;
- market-state rule, sector limits and limit with holdings;
- stops (the Exit Plan's first stop for each name);
- previous picks, cool-down, earnings and ex-dividend rules.

The second source (the rebound list) is in neither arm: the trial measures the limit alone.

Each name an arm would buy is written on the plan's own row of that name, frozen with the cut:

`[observe] trial 15: N share(s), limit Z, stop S`

### How each arm's orders are filled

The Paper Book buys the labels exactly as it buys the plan's own picks (arm A):

- a DAY limit order at the label's limit, on the first US session whose open comes after the cut;
- the label's stop, the entry-day stop rule included;
- the book's horizon (21 sessions) and cash floor (10 % of the arm's value);
- the broker's fee schedule on every buy and sale;
- 70 % of each dividend kept.

Each arm starts with the same capital on the session before the first plan that carries a trial label. A label is
bought whatever the plan's later status of that row says; the rule is the same for both arms.

## What is measured

**The sample:** every US session after the start. A day on which an arm has one name, or none, counts.

**The primary measure:** the mean, over those sessions, of M's daily change in value less L's, in percentage
points.

**Also reported, for reading only:** each arm's return, largest fall from a peak, closed trades and the share won,
and the average share of its value invested. The plan as cut (arm A) and the S&P 500 fund (arm D) are shown over the
same window. The invested share matters: the same return on less money at risk is not the same result, and the
page shows it beside the return rather than adjusting for it.

## When it is read

| Point | Sessions | What happens |
|---|---|---|
| First look | 120 sessions | The interval is shown. No judgement is made and nothing changes. |
| Judgement | 240 sessions **and** 30 closed trades in each arm | The rule below is applied once. |

If an arm has fewer than 30 closed trades at 240 sessions, the trial runs on until both have 30. No judgement is
made before that.

The judgement is made once, on the record up to the first session at which both conditions hold. The arms keep
running and the page keeps showing them, but later sessions do not change the judgement.

## How it is judged

The interval is a paired moving-block bootstrap of the daily difference series (M less L):

- blocks of 10 sessions, drawn with replacement from every possible start;
- 10,000 resamples;
- the 5th and 95th percentiles of the resampled mean;
- a fixed seed, 20261208, so the same record always gives the same interval.

The code is `paper_book.trial_interval`.

| Outcome | Condition | What follows |
|---|---|---|
| 30 % is ahead | The whole interval is above zero **and** M's largest fall is at most 2 percentage points deeper than L's. | The 30 % limit is confirmed. |
| 15 % is ahead | The whole interval is under zero. | The owner is told that the 15 % limit did better; the change back is his decision. |
| Not decided | Anything else — the interval holds zero, or M is ahead but falls more than 2 percentage points deeper. | The live limit stays where the owner set it. No other limit is fitted on this record. |

## What will not be done

- No judgement before the point above, whatever the first look shows.
- No third limit (20 %, 25 %, a limit that depends on the market's state) will be chosen from this record. A new
  idea needs its own registration and its own forward days.
- The constants above will not be changed after 8 Dec 2026. The tests compare this document with the code.

## Known limits

- Each arm's order sizes come from the real account's cash and holdings at each cut, not from the arm's own book.
  Both arms are sized the same way, so the comparison stays paired; an arm short of cash buys fewer shares.
- "Previous picks" are the live plan's, for both arms.
- The book fills on daily bars. A stop on the entry day is taken as hit when the day's low reaches it (the
  account's worst case).
- At 30 % the plan passes one or two names a day. Thirty closed trades in arm M may take more than a year. The
  trial waits; it does not lower the bar.

## Changes to this document

None. Any later change is listed here with its date and reason.
