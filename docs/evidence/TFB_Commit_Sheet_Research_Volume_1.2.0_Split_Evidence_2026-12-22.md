# research_volume 1.2.0: a confirmed split is not a confirmed volume adjustment (22 Dec 2026)

## The fault, before the first run

1.1.0 applied every split that the close confirms, so it divided the stored volume of the sessions before it by the ratio. The archive shows that the provider left the volume of many codes that were later delisted as it traded: around splits of 1.9 to 1 and more it jumps by the ratio in 153 of 392 forward and 163 of 242 reverse splits of delisted codes, against 115 of 1,017 and 24 of 127 of active ones. For an unadjusted 1 for 10 reverse split the earlier dollar volume came out ten times too high, and the name was published as resolved. ChatGPT reproduced it on 22 Dec 2026 (1 M USD became 10 M USD).

## What changes

| Part | 1.1.0 | 1.2.0 |
|---|---|---|
| An event that the close confirms | applied | `unverified`: the sessions before it are unresolved |
| Applied | every confirmed event | only one whose own volume treatment is verified in `config/research_volume_verified_v1.json` (pinned, empty) |
| Evidence for every event | 10 observations inside 40 calendar days, a diagnostic | also the exact medians of the 40 valid sessions before it and from it, their span, whether another event falls inside it, and the change of ln(median) |
| Use of the evidence here | none | none. Another script that infers from it states its own thresholds |

**Cost.** `FORM_BATCH` goes from 24 to 264. Each query scans the bars once (4 to 7 GB), so a run read them 33 times. The candidates query over all 263 formations ran on the archive in one piece: 1,329,763 rows, 4.3 GB. A run now needs 3 scans.

The official eligibility becomes stricter, never looser. The formations stay not clear, as they were going to be. The tables do not exist yet, so the new column needs no migration.

## Checks

- 358 tests over the volume, identity and reconcile suites. The older suites verify the events of their synthetic archive, so they still test what an applied split does.
- The new query ran on the archive: 36,825 events with a bar on either side, 21,542 with 40 valid observations on both, 33,363 isolated, no window over 40.
- No return, rank or membership is read or changed by the evidence.
