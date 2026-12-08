# Adjudication of the outside review, round 2 (CG-19 to CG-54), and commit sheet — 8 Dec 2026

The owner passed on a second outside review on 8 Dec 2026 (15:20 Riyadh), made against revision `e96a4a06`.
Every finding was checked on the code, the workflow logs and the archive before anything was changed. A finding
is accepted only where the check confirmed it.

## What this change set builds

| Module | Version | Findings |
|---|---|---|
| `scripts/daily_plan.py` | 1.34.0 | CG-22, CG-23, CG-24 / CG-48, the page's money line |
| `scripts/paper_book.py` | 1.7.0 | CG-33, CG-29 |
| `scripts/rebound_watch.py` | 1.3.0 | CG-21 |
| `sql/bigquery/157 / 158 / 159`, `scripts/apply_bq_views.py` | 1.47.0 | CG-30, CG-31 (words) |

## The findings, one by one

### Accepted and built here

| ID | What the check found | What changed |
|---|---|---|
| CG-21 | Confirmed. Above a quarter of names dated, a single name the last-report calendar gave no date for passed the fresh-report check as "no recent report". | `TFB_REBOUND_EARN_UNKNOWN=out` (workflow): such a name is left out — "fresh report (its last report was not read)". The log counts them. |
| CG-22 | Confirmed in part. The second pass is exempt by construction (a list row carries no engine forecast), but the 1.31.0 note said "the risk limit alone is lifted" while the pass also runs without the forecast cap, the honest-forecast test, and the confirm, seat-wait, choice and keep-size rules. | A second label on every rebound pick names the rules not applied to it. Words only; the pass is unchanged. |
| CG-23 | Confirmed. A withdrawal re-read the call, the risk and the 20–50 % band, not the list's own fresh-report rule. | `TFB_PLAN_REVOKE_REPORT=on`: a rebound pick whose last report is 20 days old or less and whose current price is 10 % or more under the last close before it is withdrawn. Positive evidence only — a failed read, an undated name or a stale price withdraws nothing, because a withdrawal is final. The plan step now carries the EODHD key, the calendar reader's switch and `httpx`, as the Rebound Watch's step does (Codex P2 on #1218: without the last two the rule read nothing). A run in which the reader cannot answer says so in its log. |
| CG-24 / CG-48 | Confirmed. INVALIDATED was final: a pick withdrawn after its order had been placed and filled stayed INVALIDATED, and the ledger said a holding was never bought. | `TFB_PLAN_FILL_WINS=on`: an INVALIDATED pick the cost basis shows bought on or after the plan's day reads EXECUTED, with the withdrawal's reason kept. |
| Money line | Confirmed. The page's third line summed the amount and the risk of every pick, a withdrawn one included. | The line says what was planned at the cut and what still stands. |
| CG-29 | Confirmed (1.6.0 said so itself: an upper bound). A buy kept back the fee of the plan's whole order when the arm could afford only part. | A buy is the most whole shares the cash pays for, each count with its own fee. A flat fee gives 1.6.0's count. |
| CG-30 | Confirmed on the plan's own rows. Views 1.45.0 put the 30 % screen on 7 Dec, the merge day (15:38 Riyadh). The plan of 7 Dec was cut at 07:29 under 15 % (a frozen row passes a name at +29 %); the first plan cut under 30 % is 8 Dec's (07:58). | `v_state_names`: 30 from 8 Dec. On 7 Dec the screened list is the 5 names of the 15 % screen, not 2. |
| CG-33 | Confirmed, and wider than the review said. The paper book read each pick's LAST status of the day. The plan refreshes status through the US session, so a pick whose price fell to its stop after its order filled would read INVALIDATED that evening and the book would drop the order and its loss. Read on 8 Dec: of 25 picks since 10 Nov, 2 were INVALIDATED, both before their session's open — no figure so far was changed by it. | `TFB_PAPER_STATUS_TIME=on`: an INVALIDATED pick whose status time is at or after the open of its order's session is placed and scored. The archive gains `status_at` (the table is widened once). |
| CG-54 | Confirmed. The page still showed 1.5.0 because the book had not run since #1217 merged. | The book was run on main on 8 Dec. No code. |

### Accepted, built next (not in this change set)

| ID | Why not here | Plan |
|---|---|---|
| CG-31, CG-34 to CG-36, CG-38 | The 30 % rule was chosen and scored on the same quarter, on 11 trades, with less cash invested. The review's verdict (undecided; do not fit another threshold on the same data) matches the reading of views 1.45.0. | A pre-registered forward trial: two paper arms that differ only in the upside limit (15 % and 30 %), every day counted, written down before any forward day. Next change set. |
| CG-46, CG-47 | The Exit Plan already reads the broker's working stops and says when the broker's stop is the stop of record or under the plan's. It has no one-word state. | A reconciliation column (aligned / broker tighter / broker looser / no working stop / not known) on the Exit Plan and the Today Action Plan. |
| CG-39, CG-40, CG-45, CG-49 to CG-51 | Real, but each changes how the market trial is defined, and its forward record began on 23 Nov. | A separate rotation trial on the account-eligible US-listed funds only, with identical dates for the fund and for SPY, pre-registered (the review's R1 and R2). The existing trial is left as it was fixed. |
| CG-30 (the rest) | A date is still a stand-in for the configuration a cut ran with. | A record of the rules in force written at each cut and archived. |
| CG-52 | The 0.35 % cost limit stays in observe. | A paired paper comparison before it can be enforced. |

### Not accepted, with the reason

| ID | Reason |
|---|---|
| CG-19 | A repeat of CG-14. The chained steps are the same workflows that run after a normal collector run; each has its own checks and its own failure alarm. A dispatch that is accepted and then fails is a red run of that workflow, as it is on the normal path. |
| CG-20 | By design. GitHub's own `workflow_run` trigger also fires after a failed sync; the chain copies that. The Daily Plan certifies its own inputs: it cuts only from a verified render of the day and waits up to 45 minutes for one. |
| CG-25 | One brokerage account exists. The currency scope removes the one holding kept elsewhere. An account identifier is worth adding when a second account exists. |
| CG-26 | The engine's list is a curated universe of ordinary shares and funds; the `.US` rule closed the gap that was observed. No warrant, unit or preferred share is in the universe today. Reopen if the universe gains one. |
| CG-27, CG-28 | Stated approximations of a daily-bar book: the page says the stop of the entry day is the account's worst case, and that dividends are kept at 70 %. Intraday fills and per-payment tax records are outside what the archive holds. |
| CG-32 | The market trial's decision day is a US session and its entry is the first close after it; the Asian closes of that date come before New York's. |
| CG-37 | A repeat of CG-12: the signal joined within 60 seconds is the same run's, written after the forecast row. |
| CG-41 to CG-44, CG-53 | Minor or documented; they belong to the rotation trial above or to the archive's design (a restated bar is why the challenger books are frozen). |

## Tests

- `tests/test_daily_plan_v1340_fill_and_report.py` (new, F1–F8): the fill rule and what it never touches; the
  fresh-report rule as positive evidence only; the withdrawal only on a current price and only for a rebound pick;
  the money line; the exemptions label; the workflow, version, pin and lane.
- `tests/test_paper_book_v170.py` (new, T1–T7): withdrawn after / before the open; untimed rows; every arm that
  places the plan; the status time from the ledger to the archive and back; `widen_table`; the affordable count;
  the wiring.
- `tests/test_rebound_watch_v120.py` (E9): a name the calendar did not date, with the switch at keep and at out.
- `tests/test_bq_views.py`: the new hash of `v_state_names`, the dated `CASE` at 8 Dec, the Python replay.
- The older suites of the four modules pass with their version tuples widened.

## After merge

1. Run **BigQuery views** with `write` (views 1.47.0).
2. Nothing else: the Daily Plan, the Paper Book and the Rebound Watch pick the changes up on their next runs. The
   Paper Book's first run widens its plan archive by one column.

## Rollback

Repository Variables: `TFB_PLAN_FILL_WINS=off`, `TFB_PLAN_REVOKE_REPORT=off`, `TFB_PAPER_STATUS_TIME=off`,
`TFB_REBOUND_EARN_UNKNOWN=keep`. Views: `git revert`, then the views workflow with `write`.
