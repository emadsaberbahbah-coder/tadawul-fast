# Commit sheet: a price is not stale because its exchange was closed (data_validity 1.0.3, 26 December 2026)

**On 26 December no daily plan was cut, and without this change none is cut on the mornings of 28 December and 4 January.** The refresh counts the newest price of a closed exchange as a failed one. One census function and one small calendar helper change. No limit, no decision rule, no setting, no schedule. No file that the operating registry freezes changes. No deployment is needed: the refresh and the audits run from `main`.

## What happened

| | |
|---|---|
| Refresh of 26 December, 03:23 UTC | Global_Markets acquired 6,127 of 6,531 = 93.8 %, limit 95 % |
| Recovery job | asked for all 6,531 names again, 50 minutes, no gain, red |
| Main page | withheld: "Global_Markets acquired 6127/6531 below 95%" |
| Plan at 04:21 and 05:21 UTC | "No plan yet today: the main page has no finished render" |

The engine counts every weekday after a price as a session. Its own comment says so: exchange holidays are not modelled, a tolerance of one session absorbs a single holiday. Two closed weekdays in a row are more than that. Xetra, Stockholm, SIX, Milan, Oslo, Copenhagen, Helsinki, Athens, Warsaw and Vienna were closed on 24 and 25 December. All 315 names there had the newest price that exists, of the 23rd, and all were tagged `price_bar_stale:2026-12-23:2s`. The census takes that tag for a failed acquisition.

## What changes

`acquisition_census()` counts such a row when all of this holds:

1. The tag is the only thing that speaks against the row. The other rules judge it without the tag, unchanged.
2. The receipt carries the price's own time, on the day that the tag names.
3. By the calendar of the name's own exchange, no session was over between that price and its retrieval.
4. No name of the same exchange has a price of a later day that the calendar calls closed. One such price proves the calendar wrong, and then nobody of that exchange is counted.

The table of exchanges is the one the decision builder uses. The days come from the pinned `exchange_calendars` 4.13.2. No calendar, no package or any error means no answer, and then the row stays what it was.

The number is disclosed in the page's status line: `acquisition_reasons=exchange_closed_counted:315,…`.

What does not change: `row_acquisition()`, the tag in the row, the engine, the 95 %, and every rule that keeps a tagged name out of a ranking. A name of a closed exchange is counted as read, not as a candidate.

## Forecast with the engine's own count

Share of Global_Markets acquired at most (20 US names without a recent price are out in both columns):

| Refresh (UTC) | Before | After |
|---|---|---|
| Sat 26 Dec 03:23 (seen: 93.8) | **94.3** | 99.1 |
| Sun 27 Dec 19:22 | **94.3** | 99.1 |
| **Mon 28 Dec 03:23, the one before the plan** | **94.9** | 99.7 |
| Mon 28 Dec 11:14 | 98.1 | 99.7 |
| Tue 29 Dec 03:23 (London, Toronto) | 96.1 | 99.7 |
| 30 and 31 Dec | 99.7 | 99.7 |
| Fri 1 Jan 19:22 | **92.1** | 99.7 |
| Sat 2 and Sun 3 Jan | **90.0** | 99.7 |
| **Mon 4 Jan 03:23, the first day of record** | **94.9** | 99.7 |
| Mon 4 Jan 11:14 | 99.2 | 99.7 |

## Limits

- Jakarta was closed on 24 December too. The calendar does not know that joint leave, so its 37 names stay not counted (0.6 %).
- Five exchanges have no calendar in the package (NSE, Qatar, the Emirates, Bahrain, Vietnam; 108 names): as before.
- The engine still tags these names. Real closing days in the engine need a deployment and are a separate change.

## Tests

`tests/test_closed_exchange_census.py`, 38 cases. The rows carry the tag that the engine itself writes for the hour of the refresh. An outage of an open exchange stays under the limit. The lean lane has three calendars of its own; the full lane checks them against the package, and the closings of this winter for ten exchanges. 26 faults put into the two files on purpose, all caught. The refresh and the full-coverage audit are run on the same page and count alike.

## Way back

Revert.
