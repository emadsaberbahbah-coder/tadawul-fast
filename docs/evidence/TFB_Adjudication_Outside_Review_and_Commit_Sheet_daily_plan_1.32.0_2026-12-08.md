# Adjudication of the outside review of 8 Dec 2026, and commit sheet: daily_plan 1.32.0 + rebound_watch 1.2.1

The owner sent an outside quantitative and software review (ChatGPT, 8 Dec 2026, 18 findings CG-1 to CG-18) at 11:30 Riyadh. Each finding was checked against the code on main (20f8e800) and against the BigQuery archive. This sheet records the verdicts and what was built. Holdings are not named here, because the repository is public.

## Verdicts

| ID | Verdict | What was checked | Action |
| --- | --- | --- | --- |
| CG-1 | **Accepted** | `daily_plan.py`: a cut plan is frozen ("refreshing the status only"). `refresh_status` invalidated a pick only for earnings inside the window or a price at the stop. The rebound list 1.2.0 run of 8 Dec logged "already frozen ... nothing changes". | Built: [REVOKE] |
| CG-2 | **Accepted** | `daily_plan.py` `second_source`: `risk_max=101.0`, the risk limit lifted for the second source. The Selection Audit's own month (3 Dec) measured: names rated STRONG SELL / AVOID were 10.8 points under SPY; high-risk names kept out were 3.0 under the investable ones; large REDUCE / SELL names of low or moderate risk were 5.2 over SPY. | Built: [REBOUND-SAFE] |
| CG-3 | Accepted (medium) | `paper_book.py`: the in-session stop loop runs over `before` (positions held at the open). A position bought that session is not stop-checked until the next one. | Later: paper-book realism |
| CG-4 | **Accepted** | `daily_plan.py` `decide`: NAV = every Active ledger lot + IBKR cash. The ledger fixture and the live ledger carry the Saudi sukuk (SAR), which is held outside the IBKR account. Funding is USD only. | Built: [NAV-SCOPE] |
| CG-5 | Accepted as a known design point | `exit_plan.py`: the state rule holds a name under its first stop in a falling shock, while a broker stop keeps working. The plan already says "a stop working at IBKR still fills". | Owner decision per name; a single order-state model later |
| CG-6 | Accepted as a caveat | `160_v_target_revision.sql` reads the page's Target Price (provider consensus), not dated analyst actions. | Research note: the revision signal is the consensus's, by provider |
| CG-7 | Accepted (medium) | `paper_book.py` applies dividends through the adjusted-price factor (gross) for every arm and for SPY. The 30 % withholding a Saudi resident pays is not applied. | Later: paper-book realism |
| CG-8 | Accepted (research hygiene) | `157_v_state_names.sql`: the screened rank uses `target_upside_pp >= 15`; the live plan uses 30 since 7 Dec. | Later: version research cohorts by the live configuration |
| CG-9 | Fact; policy | The loss limit and group cap are observe-only by the owner's choice. | No change without the owner |
| CG-10 | **Accepted** | rebound_watch 1.2.0: when the last-report read raised, no name had a date and the drop check passed every name. The calendar provider also returns an empty map on a batch failure (no exception). | Built: rebound_watch 1.2.1 |
| CG-11 | Partly accepted (low) | The plan's fundable check is by currency. The universe now adds USD lines of foreign companies (ADRs on NYSE / NASDAQ), which are intended. A USD row on a non-US venue is possible but not seen in the plan's picks. | Later: exchange contract |
| CG-12 | Accepted (low) | `157_v_state_names.sql` joins a signal recorded up to 60 s after the call and prefers the later one. It is the same sync's row; a strict "at or before" is cleaner. | Later |
| CG-13 | Partly accepted (low) | `TFB_PLAN_QUOTE_MAX_AGE_H` = 96 covers a weekend and a holiday. The live overlay re-prices each open pick. | No change now |
| CG-14 | Accepted as stated | chain_dispatch 1.0.0 confirms the dispatch request. Each chained workflow reports its own result (red on failure). | Note |
| CG-15 | Research item | `core/scoring.py` momentum shape. The engine's score has shown no edge in the scored record. | Research only |
| CG-16 | Not accepted as a defect | The archive keeps a daily snapshot of every page. The rebound list freezes every candidate. A parked or retired row stays in the history. | None |
| CG-17 | Not verified here | `_Dividend_Log` is not archived to BigQuery. Two sukuk rows with the same ex-date need a look in the sheet. | Owner / sheet check |
| CG-18 | Accepted as a known gap | ETFs carry no analyst target, so the evidence rule reads them as n/a. | Later: ETF model |

## Performance claims checked

- **Forecast record (`v_forecast_record`, US, all bands, scored through 7 Dec): confirmed exactly.**
  - 1M: 576 calls, promised +3.83 %, delivered +0.28 %, index −1.76 %, excess +2.03 pp.
  - 3M: 172 calls, promised +8.87 %, delivered +1.76 %, excess −0.32 pp.
  - Forward 1W: 13 calls, excess −0.91 pp.
- **SPY adjusted close to 7 Dec (`market_series_daily`):** −6.18 % from 11 Aug, −5.10 % from 1 Sep, −4.19 % from 9 Nov.
  - Against the account figures the review read from the sheet (−4.16 %, −7.32 %, −2.87 %), the account was ahead from 11 Aug, behind from 1 Sep, and ahead from 9 Nov.
  - No lasting edge is shown.
- **`v_target_revision` (7 Dec): both figures are real rows of the view.**
  - "upside 15+, 1W, raised 0-14d" gives 79.7 % of days ahead, t 2.14, verdict "ahead".
  - "top 5 by upside, 1W, raised 0-14d" gives a 7.75-point gap, t 1.84, verdict "unstable".

## What was built

### daily_plan 1.32.0

**[REBOUND-SAFE]**
- A rebound-list name is not bought when the engine calls it STRONG_SELL or AVOID (today's page first, else the list's call).
- It is not bought when its risk score is 70 or more (the engine's own HIGH band, `core/data_engine_v2.py`), or when it has no risk score to read.
- The second pass's evidence rule reads the same limit, in place of 101.
- Knobs: `TFB_PLAN_REBOUND_BAD_CALLS` (workflow `STRONG_SELL,AVOID`; code: none) and `TFB_PLAN_REBOUND_RISK_MAX` (workflow 70; code 101).
- The 20–50 % band is unchanged. The read of 7 Dec (59 weeks, weak or shocked markets) favoured it; the read of 3 Dec (all markets) did not.

**[REVOKE]**
- On each status refresh of a frozen plan, a PICK not yet bought is withdrawn: its status becomes INVALIDATED with the reason, and its row and numbers stay as cut. This happens in two cases:
  - the engine's call on the name is now STRONG_SELL or AVOID (`TFB_PLAN_REVOKE_CALLS`);
  - for a rebound pick, today's second-source checks fail it (risk limit, bad call, the 20–50 % band).
- A bought pick is never touched, and a later run never reopens a withdrawn one.
- Knob: `TFB_PLAN_REVOKE` (workflow on; code off).

**[NAV-SCOPE]**
- With `TFB_PLAN_NAV_SCOPE=fundable` (workflow; code `all`), the size, the weight cap and the risk per name read the cash and the holdings in the fundable currencies only.

### rebound_watch 1.2.1

With the fresh-report check on, the last-report read counts as not read when it raises, or when it dates under a quarter of the names. Every name then reads "fresh report (the last reports were not read)" and is left out.

## Rollback

- `TFB_PLAN_REVOKE=off`
- `TFB_PLAN_REBOUND_RISK_MAX=101`
- `TFB_PLAN_REBOUND_BAD_CALLS=none`
- `TFB_PLAN_NAV_SCOPE=all`
- `TFB_REBOUND_EARN_DROP_D=0`

## Tests

- `tests/test_daily_plan_v1320_safety.py` S1–S8 and `tests/test_rebound_watch_v120.py` E8 (new).
- The older suites' version tuples and the lots dict now include 1.32.0 and `mv_ccy`.
- ci.yml 1.1.151.
- The plan, action-plan, rebound, IPO watch, paper book and manifest-pin suites were run: 520 passed.

Not a licensed financial adviser; the owner decides and executes every trade.
