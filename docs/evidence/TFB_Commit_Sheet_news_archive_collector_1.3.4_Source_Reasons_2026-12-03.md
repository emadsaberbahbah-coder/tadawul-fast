# TFB Commit Sheet — news_archive_collector 1.3.4 (the run log says which identity source page was not complete)

Date: 2026-12-03 (Thursday) · Lane: GitHub Actions (news-archive) · No gate: one log line per incomplete page · Exit codes, failure codes and evidence JSON unchanged · No Render change

## Why
Full review of 3 Dec 2026. On 2 Dec the news archive went red three times:
- 12:01 UTC: two Google News fetches failed (`selected_acquisition_incomplete`).
- 19:14 and 19:42 UTC, both catch-up runs: `identity_source_read_incomplete`, while 60 of 60 symbols were fetched and all 60 were already archived.

After those runs the Collector Catch-up stopped retrying and went red every hour.

The run log printed only `source_read_complete=false`. It did not show which workbook page failed or which check failed it:
- the bounded read;
- the publication's stability during the read;
- its age (72 h);
- its status.

That detail sat in the evidence artifact alone, which this review could not download.

## What
`scripts/news_archive_collector.py` 1.3.4:
- `_source_page_reasons(selection)` (pure): when the identity source read is not complete, one line per page that kept it so: `[news_archive] identity source <page>: read=<status>, publication stable=<bool>, recent=<bool>, status=<status|missing>`. It adds `, no run`, `, error=<code>` and `, cap=true` when they apply.
- When no page says why, it prints one line that says so.
- Each line carries page names, statuses and booleans only. Odd characters are dropped from each field. No symbol, name, amount or holding is printed.
- `_finish_collection_report` prints these lines after the evidence line. Nothing else changes.

## Evidence
- `tests/test_news_workflow_health.py`: 2 new tests. One covers each check, the no-reason line and the character filter. The other runs a whole collect with a page whose publication moved: the line is printed, the code is unchanged and the exit is still 1.
- The news suites: 91 passed.
- Hand mutants: 13 of 14 killed. The survivor (`lines or [...]` rewritten as `lines if lines else [] or [...]`) gives the same result.
- `ruff`: clean.

## Not covered
- This build does not make the run green. It shows the cause, so the next run's log names the page.
- The fix for that page (a sync timing, a stale publication, or a read cap) comes after the next red run names it.

## Rollback
`git revert`.
