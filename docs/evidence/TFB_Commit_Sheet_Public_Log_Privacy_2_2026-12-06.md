# Commit sheet: public-log privacy, part 2 (symbol deep, calendar sync, CI test titles)

Date: Sun 6 Dec 2026, early morning, Riyadh.

This repository is public, so every Actions run log is public. Part 1 (PR #1190) removed portfolio symbols from
the news archive, coverage audit and digest logs. A scan of the latest logs of the other workflows, done on 6 Dec,
found three more places that named a holding:

| Log | What it printed | Fix |
|---|---|---|
| Symbol Deep Data (`scripts/archive_symbol_deep.py` 1.4.0), 5 Dec 08:08 run | `analyst/news: 6 call(s) failed:` followed by the first eight failed calls by symbol, one of them a holding | 1.4.1: `public_failures()` counts each stage and error once, most frequent first, never the symbol (a symbol inside the error text is masked too), and the line ends `(symbols not printed: public log)`. |
| Calendar Sync (`scripts/run_calendar_sync.py` 1.3.1), 5 Dec 14:18 run | yfinance's own error line `<symbol>: No earnings dates found, symbol may be delisted` for a holding; the calendar provider's 404-split warning can also list up to 40 codes EODHD rejected | 1.3.2: on the command line (as the workflow runs it) the `yfinance` logger is set to CRITICAL for that process, and a filter on the calendar provider's logger prints the rejected codes as a count and masks a `symbols=` query value inside an error text. `main()` is unchanged as a library call. |
| CI (`tests/test_dt10_v1250_owner_bands.js`), every push | the test title `PASS O1 GOLDEN NEGATIVE on v1.24.0: <holding>.US ...`, six times per run | The title names "the Medium name" instead. Eight more titles in four JS files that named a holding read "the held name" now; the fixtures are unchanged. |

Nothing else changes: the deep-data loads and exit codes, the Calendar_Events and Dividend_Events tabs, the
calendar provider, the web service and every test's assertions are as before.

## Proof

| Check | Result |
|---|---|
| Compile | `py_compile` on both scripts; `node --check` on the five JS files. |
| Zero removals | AST against main: 0 removed; added `public_failures` (symbol deep), `_PublicLogFilter` and `_quiet_public_log` (calendar sync). No smart quotes introduced. |
| JS suites | The five edited files pass (10/10, 5/5, 12/12, 12/12, 8/8) and their output carries no holding symbol. |
| New tests | `tests/test_public_log_privacy.py` gains six (22 in the file), with invented symbols only; 3 identical runs. |
| Mutants | 6 hand mutants on the final code (the old failure line, no masking in the error text, yfinance not quieted, codes printed, query symbols printed, the entry point without the quieting): 6 of 6 caught. |
| Existing tests | The test files that touch the two scripts or the calendar provider: 787 passed. `test_security_pins_libsmoke_20261013.py::test_l17` fails on main as well (a library check, unrelated). |
| Pins | `scripts/verify_deployment.py`: run_calendar_sync 1.3.2, archive_symbol_deep 1.4.1; five exact pins in tests moved. |
| Added lines | Scanned for the holdings' symbols: none. |

## Owner steps

Merge. These scripts run in GitHub Actions, so no Render deploy is needed; the next scheduled runs use the new code.
