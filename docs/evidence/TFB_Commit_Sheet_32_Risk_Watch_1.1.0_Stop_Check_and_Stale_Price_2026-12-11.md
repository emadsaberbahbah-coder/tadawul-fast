# TFB Commit Sheet — 32_Risk_Watch.gs 1.1.0 (no stop at the broker is an e-mail; a price that reads and is not fresh is named)

Date: 2026-12-11 (Friday) · Lane: Apps Script, one file · Gate: Script Property `TFB_RISK_WATCH` unchanged; new skip list `TFB_RISK_WATCH_SKIP` · No Render deploy · It places, changes and cancels no order and calls no broker

## Why

Full review of 11 Dec 2026, item D4. Two things the watch did not say on 10 Dec.

**A holding with no stop at the broker.** A share bought in the session stood overnight with no stop order at the broker. The Exit Plan and the Today Action Plan said so on their pages; no e-mail did. In the watch, the rules before the open skip every holding without a broker stop, and the session rules measure the price against the Exit Plan's stop without saying that nothing would sell there.

**A silent day.** The S&P 500 fund fell 2.9% on the day and one holding more than 4%. By the watch's rules `MKT2` and `DROP4` were due. The last risk-watch e-mail in the owner's mailbox is of 8 Dec 17:38 Riyadh; none is dated 9 or 10 Dec, and no Apps Script failure summary was received in those days. The watch's own tab and log, which say what each run read, are hidden tabs of the workbook and were not read for this change. **The cause is not established.**

Reading the code for ways it can be silent without raising its own health alert found one. In the session a trading day is proven by the fund's own trade of the last 10 minutes. When the fund's chart reads but its last trade is older, the run concludes "not trading": no rule runs, and `PRICES` is not raised either, because it counts only an answer that does not read. A feed that lags, or repeats an old answer, silences the watch for as long as it lasts. This is a gap whether or not it was the cause on 10 Dec.

## Change — `apps_script/32_Risk_Watch.gs` 1.1.0

### `[STOP-CHECK]`: the Exit Plan's own word becomes an e-mail

The Exit Plan (1.13.0) writes one word per holding in the 17th column of its HOLDINGS table, "Stop check", from the broker's own orders. The watch now reads 17 columns and raises, once a day per holding:

| Word on the Exit Plan | Code | The e-mail says |
|---|---|---|
| `NO STOP` | `STOP_NONE` | no stop order is working at the broker for it |
| `PART COVERED` | `STOP_PART` | the stop orders working at the broker cover only part of its shares |
| `OVER COVERED` | `STOP_OVER` | the stop orders working at the broker cover more shares than the broker holds |
| `CONFLICT` | `STOP_CONFLICT` | a stop order works at the broker above the level the Exit Plan's state rule holds to |

Each line carries the stop of record, how far it is under the last close, the time of the Exit Plan page the word was read on, and the sentence "An order placed or changed since that page is seen at the Exit Plan's next run."

- Before the open (from 75 minutes before it) and in the session, on a trading day as the watch already defines one.
- Never for a holding kept under a cash offer; never for a listing outside the US (not watched, as before).
- The cell must be the word itself. Any other word (`ALIGNED`, `BROKER LOOSER`, `PRICE NOT READ`, ...), other text, a number or an empty cell is no e-mail. A page without the column gives the watch of 1.0.0.
- The other rules are unchanged: with no broker stop the price is still measured against the Exit Plan's stop, and both are said.

### `[STALE]`: a fund price that reads and is not fresh

On a weekday that is not a listed holiday, from 15 minutes after the open to the close (13:00 New York on a listed early close: 27 Nov 2026, 24 Dec 2026, 26 Nov 2027), a run whose fund price reads and is not a trade of the last 10 minutes is counted. Three such runs in a row raise `STALE` once a day:

`Risk watch reads a price for the S&P 500 fund, but its last regular trade is of 18:00 Riyadh (40 min ago), 3 runs in a row, on a weekday that is not a listed holiday. No price alert can be raised until a fresh price reads: check the holdings at the broker.`

The three early closes are the ones the NYSE's own calendar lists for 2026 and 2027 (nyse.com, Holidays & Trading Hours, read 11 Dec 2026).

A fresh price, a run outside those hours or an answer that does not read (that is `PRICES`) ends the count. The count belongs to its day. A closure the holiday list does not hold costs one e-mail on a closed day, as the list's own note says of the rules before the open.

### Settings

- `TFB_RISK_WATCH_SKIP` (Script Property): comma list of the new rules to leave out, `STOP_CHECK`, `STALE`. Empty or absent: both run. One more property read per run inside the hours; the gate-off path still reads one property.
- New limits in `TFB_RISK_WATCH_CFG`: `stale_runs` (3), `stale_open_min` (15).
- `tfbRiskWatchStatus` adds `runs with a stale price=N`.
- No new Google service: no new authorization (the existing test holds this).

## Tests

- `tests/test_rw_v100_risk_watch.js`: the 19 scenarios of 1.0.0 pass with four pins moved (the version in three, the state's new `stale` field in one). Five new ones, every symbol invented, run the real file in the harness's vm: W19 before the open (one e-mail for two holdings, once; again the next day; nothing on a listed holiday), W20 in the session, the other two words, 17 cells that are not the word, a page without the column, W21 the skip list and observe, W22 `STALE` (three runs, once a day, the count ended by a fresh price, yesterday's trade, the first 15 minutes, a holiday, the afternoon of an early close and its morning, an unreadable answer, the skip list, the limits, a new day), W23 nine mutants of the new guards. `PASS 24/24`.
- `tests/test_rw_v100_risk_watch.py`: the word is read from the page the Exit Plan's own `page_rows` builds; the four words are words `exit_plan.STOP_CHECK_WORDS` holds; the number of columns the watch reads is the length of that page's header; with the Exit Plan's stop check off the column is absent and nothing is raised. The names two Exit Plan suites hold in this file are held here too.
- The suites that scan the Apps Script sources pass: global names unique, the syntax of all 34 sources, the two Exit Plan suites that read this file.
- Mutation run on the new code: 29 changes, 29 fail the harness or its wrapper. The run starts from green suites.
- The in-file self-test (`tfbRiskWatchSelfTest`) covers the new pure functions.
- `.github/workflows/ci.yml`: `tests/test_rw_v100_risk_watch.py` joins the blocking step that runs the Apps Script global-names suite. Until now it ran only in the advisory whole-suite job. The CI version header is left as it is so that this change, #1231 and #1232 merge in any order.

## Deployment (the owner's steps)

1. Merge.
2. Copy `apps_script/32_Risk_Watch.gs` into the workbook's Apps Script project, replacing the file of the same name. The trigger stays as it is.
3. Run `tfbRiskWatchSelfTest` once: `risk watch core: ok`.
4. Run `tfbRiskWatchStatus` once and read the line: `mode`, `triggers`, `e-mails today`, `runs without a price`, `runs with a stale price`, `mail quota`.

## What only the owner can read (the silent day of 10 Dec)

Two hidden tabs of the workbook hold the answer, and one look at each is enough:

- `Risk_Watch`, line 2: `Read <time> Riyadh - mode <mode> - <phase> - market: <trading, or why not> - ... - e-mails today N of 12 - <note>`. The time says whether the trigger runs. "market: not trading (no regular trade in the last 10 min)" in session hours is the stale state above.
- `_Risk_Watch_Log`: the rows of 10 Dec, if any. A row ending `NOT sent: ...` names a failed e-mail.

## Rollback

`TFB_RISK_WATCH_SKIP` = `STOP_CHECK,STALE` gives the rules of 1.0.0. Or restore the 1.0.0 file from Git.

## What this does not change

- A watch whose trigger does not run cannot report it, and an e-mail that cannot be sent cannot say so. Something outside Apps Script would have to read the time on line 2 of the `Risk_Watch` tab; that is not part of this change.
- The word is the Exit Plan's, as old as its page (the workflow runs hourly). A stop placed minutes ago can still be named missing until the next page; the e-mail gives the page's time.
- `BROKER LOOSER`, `PRICE NOT READ` and the other words stay on the pages only.
- No limit, hour or text of the 1.0.0 rules changes.
