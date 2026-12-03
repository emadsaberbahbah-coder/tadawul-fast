# TFB Commit Sheet — earnings_expectations 1.0.0 [EXPECT] (a read-only probe of what the provider carries before a report)

Date: 2026-12-03 (Thursday) · Lane: a new dispatch-only script and its workflow · No production file changes · No gate · No workbook, BigQuery, Render or Apps Script change

## Why
Owner, 3 Dec 2026 at 11:54 and 13:13 Riyadh, with an external research brief: plan and build the test of whether an EPS beat is worth more when revenue beats too (the PEAD-1 trial). That test needs what was expected before each report, with the time it was seen.

The archive holds none. The check on main:

- 38 daily calendar snapshots (27 Oct to 3 Dec) hold the next report date, the last report date and the surprise percent. No estimate was ever stored ahead of a report, and there is no revenue estimate at all.
- `core/providers/calendar_provider.py` 1.4.0 already asks the provider's earnings calendar every day. The answer's items carry an `estimate` field; the provider keeps the date only.
- The build machine cannot reach the provider, so what the answer carries today (how many reports due have an estimate, whether a revenue estimate exists for the quarter about to be reported, what each request costs against the daily limit) is unknown.

The capture that will store expectations is shaped by those answers. This change only asks.

## What
**`scripts/earnings_expectations.py` 1.0.0 (new).** One mode, `--probe`. It asks five questions and answers each in counts:

| | Request | What is counted |
|---|---|---|
| P1 | the earnings calendar by date window | reports still to come in the next 14 days; how many carry an EPS estimate, a timing (before or after the market) and a fiscal period; US listings; currencies; days ahead |
| P2 | the same calendar for a symbol list (the request the daily sync makes) | the same counts, for the listed names |
| P3 | earnings trends for the symbol list | per period label, symbols with an EPS estimate, a revenue estimate and their analyst counts; symbols with both for the current quarter (each symbol read at its latest fiscal date for the label) |
| P4 | fundamentals for the first two symbols, three filters each | the next report's estimate, the last report's actual and timing, the latest quarter's reported revenue, its filing date and the days from the period end |
| P5 | two fundamentals filters in one request | whether the answer comes back as two sections |

Between the questions it reads the provider's own count of calls used, so the cost of each question is the provider's figure.

The output is a markdown report (the job summary and stdout) and a JSON evidence file: counts, field names, period labels and currency codes. No symbol, no estimate and no price is written, and the key is scrubbed from everything printed. An error's own message is never printed, because it can carry the request.

Exit 0 when at least one question was answered, 1 when none was, 2 when there is no key (nothing is asked).

**`.github/workflows/earnings_expectations.yml` 1.0.0 (new).** Dispatch only: no schedule, no push, no chain. `contents: read`. The only secret is the existing provider key. Runner `ubuntu-24.04`, 10 minutes. The evidence is uploaded as an artifact for 30 days.

**`scripts/verify_deployment.py`.** The script is pinned at 1.0.0 on arrival.

**`.github/workflows/ci.yml` 1.1.124.** The lean lane runs `tests/test_earnings_expectations.py` right after `tests/test_provider_identity_probe.py`. Nothing is removed and no entry moves.

## Evidence
- `tests/test_earnings_expectations.py`: 21 cases, all passing on Python 3.11 and 3.13. The real probe runs offline against a fake HTTP session whose answers have the provider's documented shapes; every symbol and figure in it is synthetic.
- What the cases hold:
  - zero is a value and "NA" is not; the settings are bounded (days 1 to 45, fundamentals 0 to 5, at most 25 symbols);
  - every wrapping the provider uses is read, an empty section beside a full one adds nothing, and junk reads as no records;
  - only reports still to come are counted; a US listing is told by its code; a code is counted once;
  - "both estimates for the current quarter" is the current quarter's EPS and revenue, not the next quarter's, and not an older quarter's that carries the same label;
  - the next report is the nearest one still to come; listed is not the same as carrying an estimate;
  - the requests sent, in order, with their parameters; the cost of each question from the provider's counter;
  - the report, the job summary and the evidence carry no synthetic symbol, no synthetic figure and no key;
  - no key asks nothing; a refusal with a body is not an answer; one wait and one retry on a busy answer or a network error; a provider that is down prints no message of its own.
- Hand mutants: 201 of 201 killed after the review fix below (190 in the script, 8 in the workflow, 2 on the pin, 1 on the CI lane). Earlier runs left 26, 3 and then 4 alive. Three of those were code, the rest were gaps in the cases, now closed. The three:
  - an empty section beside a full one was read as two records (found by the mutant that removed the emptiness test); fixed and pinned;
  - two guards in the number reader could be removed with no effect; they are removed.
- Workflow, runner-pin, manifest-pin and CI harnesses with the new files: 308 passed, 4 skipped. `ruff --select E9,F63,F7,F82`: clean. Workflow audit: 0 errors, 0 warnings. The Render environment contract is unchanged.
- Run on the build machine without a key: "no provider key in the environment: nothing asked", exit 2.

## Review
Codex, P2 on the first commit: the trends answer is a history, and the same period label repeats across fiscal dates, so `0q` alone does not name today's quarter. An old complete `0q` beside a current one with no revenue estimate was counted as coverage.

Fixed in the same change. Per symbol and label only the record with the latest fiscal date is read. The current quarter is a symbol's latest `0q` whose fiscal period ended at most 120 days ago and ends at most 100 days ahead; one outside that window is counted apart, named in the verdict line, and never counted as coverage. The same selection is applied to the fundamentals trend of P4. The report prints the range of fiscal period ends it read as current, so a wrong window shows.

## What it costs
Of the order of 100 to 200 calls of the provider's daily limit of 100,000 a run. The provider's published prices, read on 3 Dec: a fundamentals request is 10 calls, and a request with a symbol list is charged per symbol. The seven fundamentals requests are 70; what the calendar and the trends cost for twelve symbols is one of the things the run measures. The counter is the whole account's, so a call the live service makes in the same minute is in it; the report says so.

## Not covered
- **No live run yet.** The shapes come from the provider's documentation. The first dispatch on main is the test of them; a shape the probe does not read shows as zero records with HTTP 200, and the field names seen are listed.
- **The symbols input is printed in the run's log**, like every workflow input. It is for index names only, never a holding; the input's description and the workflow header say so. Left blank, the script asks twelve large US names of different sectors.
- **Saudi listings are not asked.** The calendar sync skips them today, and the archive holds no Saudi report. That is a later slice.
- **Nothing is stored.** The capture, its table and its gate are the next change.

## Rollback
Delete `scripts/earnings_expectations.py` and `.github/workflows/earnings_expectations.yml`, and revert the pin and the lane line. Nothing else reads them.
