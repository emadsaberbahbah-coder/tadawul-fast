# Commit sheet: rebound_watch 1.0.0 + paper_book 1.1.0 + archive_symbol_deep 1.4.0 [REBOUND] (arm E)

Date: 2026-11-29 · Branch `rebound-watch-29nov` from `main` a4c8d99

## Why

At 11:26 Riyadh on 29 Nov 2026, the owner asked (in Arabic) two things:

- Is the market's fall temporary? If so, are there names that fell a lot and should rise more soon?
- About 14 of the more than 6,000 names on the Global page are investable. Is that normal, or are there opportunities
  the system cannot read?

The 11:30 answer:

- The gate that decides is the engine's recommendation.
- Its score showed no edge in the scored record.
- Its momentum and risk tilt keeps every fallen name at HOLD, REDUCE or SELL.
- The one signal with a measured edge is the analysts' upside.

At 11:32 the owner said go ahead with arm E, "the rebound list": built into the paper book with a daily page, observe
only.

## What it does

`scripts/rebound_watch.py` 1.0.0 runs once each US weekday (Riyadh Monday to Friday), on the first run of the day:

1. It reads 14 columns of Global_Markets: one header read and one batch read.
2. It keeps a name only if all of these hold:
   - a US equity (NYSE/NASDAQ, USD);
   - sound price data: no identity or stale-price block, and the row synced in the last 36 h;
   - market cap of at least 2 B USD;
   - 20 to 50 % under its 52-week high (deeper falls are left out as falling knives);
   - an analyst target at least 25 % above the price.
3. It leaves out names that report earnings within 7 days.
   - The dates come from the EODHD earnings calendar, a few batched calls a day.
   - If the calendar answers for under a quarter of the names, the check reads "unchecked". Calendar_Events then
     fills the names it carries.
4. It ranks by analyst upside, with at most 2 names a sector and 20 names on the list. The top 3 are arm E's.
5. It freezes every candidate once into that day's partition of BigQuery `rebound_watch_log`. A later run the same
   day reads one count and the page's first rows, and stops, so a list is never redrawn. A day with no candidate is
   frozen by one marker row; a frozen day whose page was not written gets the page rebuilt from the frozen rows.
6. It writes the `Rebound_Watch` page.

`scripts/paper_book.py` 1.1.0 adds a fifth arm:

| Arm | What it holds |
|---|---|
| E | The rebound list. Each name frozen with `arm_e` gets its frozen paper shares (8,000 SAR a name). The order is a DAY limit at the price x 1.01, with a stop 8 % under the price, on the first US session after the cut. |

- Arm E uses the same fill, cash-floor, stop, horizon, commission and dividend rules as A and B.
- When two lists reach the same session (a US holiday), the newer list's orders are placed. The older ones read
  "not placed".
- The page gains a third window, "all five arms together, from the first rebound list". E's orders and daily values
  are added.
- A, B, C and D are unchanged. Window 2 still shows those four only.

`scripts/archive_symbol_deep.py` 1.4.0 makes sure E can be scored. On 29 Nov only 2 of the first 10 list names had
bars.

- The nightly set query adds a `rebound` reason, under the `TFB_DEEP_REBOUND` gate (default on), and only once the
  table exists.
- That reason covers every name arm E bought on paper in the last 400 days, the newest first, at most 150.
- These names join the deep set only, for bars. They never join the core set, so they cost no EODHD analyst or news
  call.
- They come before roi50 and leaders, so the 600 cap falls on those first.
- While the table is missing (no list frozen yet) or its check fails, the query and every log line are 1.3.1's.

Observe only: no order, plan, gate or other page changes. Every run log prints counts only. The EODHD provider's own
log lines can name codes, so they are silenced in this job.

## Files

| File | Change |
|---|---|
| scripts/rebound_watch.py | new, 1.0.0 |
| .github/workflows/rebound_watch.yml | new, 1.0.0: after every Daily Plan run on main (no cron), and on dispatch (dry_run) |
| tests/test_rebound_watch.py | new: R1-R6, invented names only |
| scripts/paper_book.py | 1.0.0 -> 1.1.0: arm E |
| .github/workflows/paper_book.yml | 1.1.0: header and job name only |
| tests/test_paper_book.py | P10 added (arm E); the 1.0.0 checks follow the five-arm page |
| scripts/archive_symbol_deep.py | 1.3.1 -> 1.4.0: the rebound reason |
| .github/workflows/bq_symbol_deep.yml | 1.4.0: `TFB_DEEP_REBOUND` (default on) |
| tests/test_archive_symbol_deep.py | D14 / D14b added; the version and workflow checks follow |
| scripts/verify_deployment.py | pins: rebound_watch 1.0.0 (new), paper_book 1.1.0, archive_symbol_deep 1.4.0 |
| .github/workflows/ci.yml | 1.1.111: the lean lane runs tests/test_rebound_watch.py after tests/test_paper_book.py |

## Evidence

- `pytest tests/test_rebound_watch.py tests/test_paper_book.py tests/test_archive_symbol_deep.py`: 59 passed.
- The 107 suites that read ci.yml, the deployment manifest, the workflows or the changed modules: 2,764 passed,
  63 skipped. One failure (`test_l17_tracecontext_rejects_oversized_combined_tracestate`) fails the same way on `main`
  in this sandbox (a local library version) and touches nothing here.
- Codex on #1120, fixed before the merge:
  - P1: Global_Markets is read as stored numbers (`UNFORMATTED_VALUE`, dates as formatted strings). The page formats
    the upside as a percent, which would otherwise have emptied the screen.
  - P2: a day on which no name passes is frozen by one marker row (`-`, never arm E's), so it is never redrawn.
  - P2: a frozen day whose page was not written is rebuilt from the frozen rows, without screening the source again.
    Each row carries the day's funnel and the earnings answer count.
- ruff E9/F63/F7/F82/F401/F841: clean. Workflow audit: 0 errors, 0 warnings.
- A local screen of the workbook export of 29 Nov 09:23 Riyadh read 6,602 rows. The funnel:

  | Step | Names left |
  |---|---|
  | US equities | 4,912 |
  | Sound price data | 4,891 |
  | 2 B USD or more | 1,944 |
  | 20-50 % under the high | 682 |
  | Analyst upside 25 % or more | 276 |
  | On the list (20 names in 11 sectors) | 20 |

  None of the 276 is a BUY in the engine: 110 HOLD, 107 REDUCE, 46 SELL, 12 STRONG_SELL, 1 AVOID.
- BigQuery:
  - The count query on the missing table answers "Not found", which the job reads as "no list yet".
  - The set query's new union, with an inline table in place of the real one, runs as written.
  - The deep set holds about 386 names today, so the 600 cap leaves room for arm E's names.

## Rollback

Each part has a repository variable, or revert:

- `TFB_REBOUND_WATCH=off`: no list is cut, and arm E stays empty.
- `TFB_DEEP_REBOUND=off`: the deep set is 1.3.1's.
- `TFB_PAPER_BOOK=off`: the whole book.

`rebound_watch_log` is written by partition and read only by the paper book and the deep-set query.
