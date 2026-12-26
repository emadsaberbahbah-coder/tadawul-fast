# Commit sheet: a price is not stale because its exchange was closed (data_validity 1.0.3, exchange_sessions 1.0.0, run_dashboard_sync 6.76.2; 26 December 2026)

**On 26 December no daily plan was cut, and without this change none is cut on the mornings of 28 December and 4 January.** The refresh counts the newest price of a closed exchange as a failed one. The census function, one small calendar helper and one number of the refresh's status line change. No limit, no decision rule, no setting, no schedule. No file that the operating registry freezes changes. No deployment is needed: the refresh and the audits run from `main`.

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

1. The tag stands there once, as a word of its own, and is the only thing that speaks against the row. The other rules judge it without the tag, unchanged.
2. The row carries the whole receipt of a successful acquisition: its status, the time it was asked for, the provider that the row names, and the price's own time, on the day that the tag names. The sheet's own stamp, by which an ordinary row without a receipt may be judged, never takes the place of one of the four.
3. The price was made in a session of the name's own exchange: on a day that the calendar has open, once that day's session had opened.
4. No session of that exchange opened after the price and was over when the price was asked for.
5. No row of the page states a price of the same exchange on a later day that the calendar calls closed. One such price proves the calendar wrong, and then nobody of that exchange is counted. It speaks under every spelling of the exchange that the project knows (QQA.XETRA beside QQA.DE), and also from a row that is not acquired itself: kept from an earlier run, in conflict, or not asked for.

The table of exchanges is the one the decision builder uses. The days come from the pinned `exchange_calendars` 4.13.2. No calendar, no package or any error means no answer, and then the row stays what it was.

The number is disclosed in the page's status line: `acquisition_reasons=exchange_closed_counted:315,…`. It is that of the final count, less the rows that were kept or replaced; where none is left, nothing is said.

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

The price times of the archive of 26 December, 02:53 UTC, held to the rule: all 315 names have the whole receipt and the provider of their row, and a price of 23 December between 15:09 and 16:43 UTC, at or after the end of the session or in its last minutes. **All 315 are counted at 03:40 on 26, 27 and 28 December, and none after the session of the 28th.** No row of the page has a price on a closed day; in the seven weeks before, the only price on a day off was a special Sunday session of the NSE, which has no calendar here.

## After the review of 7c802854 (HOLD: 9 of the reviewer's 23 cases failed)
- **P1-1, a price from before the opening.** A price of 04:30 UTC on the 23rd is older than the whole session of that day, and was counted. Point 3 and the way sessions are counted in point 4 are new.
- **P1-2, a receipt without its word "success".** The sheet's older stamp took the place of the hour of the request. Point 2.
- **P1-3, evidence against the calendar that disappeared.** Under another spelling of the exchange, and in a row that was kept from an earlier run: the refresh stayed under its limit and the audit reached it. Point 5. Only spellings of the very same exchange are taken together (33 of them); Berlin, Hamburg or Shenzhen get no calendar of their country's main exchange.
- **P2, the number that was told** was that of the count before the refresh's last exclusions.

## After the review of 10459636 (HOLD: one case)
The four points above are closed. One damaged receipt was left: `acquisition_status:price_bar_stale:2026-12-23:3s`. The tag was taken out of the middle of the status, the status was then empty, and the sheet's older stamp said the hour again. The tag is now taken out only where it is a word of its own, and the receipt is read from what is left: all four words, the status "success".

A row that the identity firewall strips and replaces by an older one takes its evidence with it. The refresh, which had seen it, is then the stricter of the two.

## Limits

- Jakarta was closed on 24 December too. The calendar does not know that joint leave, so its 37 names stay not counted (0.6 %).
- Five exchanges have no calendar in the package (NSE, Qatar, the Emirates, Bahrain, Vietnam; 108 names): as before.
- The engine still tags these names. Real closing days in the engine need a deployment and are a separate change.

## Tests

`tests/test_closed_exchange_census.py`, 93 cases. The rows carry the tag that the engine itself writes for the hour of the refresh. An outage of an open exchange stays under the limit. The lean lane has three calendars of its own; the full lane checks them against the package, and the closings of this winter for ten exchanges. 42 faults put into the three files on purpose, all caught. The refresh and the full-coverage audit are run on the same page and count alike.

## Way back

Revert.
