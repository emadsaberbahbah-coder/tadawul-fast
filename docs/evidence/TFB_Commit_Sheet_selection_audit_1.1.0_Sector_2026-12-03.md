# TFB Commit Sheet — selection_audit 1.1.0 (by sector)

Date: 2026-12-03 (Thursday, evening) · Lane: GitHub Actions (🚪 Selection Audit) · Gate: `TFB_SELECTION_AUDIT` (unchanged) · Observe only · No Render change · No rating, gate, plan or order changes.

## Why
Owner, 3 Dec 2026 at 17:54 Riyadh (in Arabic): we move slowly in the recommendations and there may be problems in the choices; list the main problems in choosing the best stocks; for example take the best stock of each sector each month for the last 12 months and see how many the system saw and chose each month in each sector, and the hit rate.

Read that evening on the archive (BigQuery, read-only connector):
- **Twelve months cannot be read yet.** The system's calls are recorded from 28 Jun 2026; the whole universe from 31 Oct 2026.
- **Jul to Nov 2026, the top three names of each of the 11 sectors each month,** among the 518 US names with archived bars (names the system already follows, so this favours the system): 165 names. The system gave a view on 56 (34%) in the 30 days before or during the month, and chose 4 (2.4%). Of the 55 sector leaders it saw 20 and chose 1.
- **The system's own 154 invest calls (114 names), Jul to Nov:** 43% beat their sector fund from the call to the month's end; average -0.37% against +0.44% for the funds. 74 (48%) were financials, 23 real estate, 23 energy, 17 industrials (13 of which beat their sector), 4 technology, 6 healthcare, none in materials or utilities. A month held between 8 and 49 calls.
- **The whole tradable universe, November, closing prices:** 40 of the 66 investable names were financials; four sectors had none. None of the 55 top-five names of the eleven sectors was investable.

## What
`scripts/selection_audit.py` 1.1.0 adds a sector cut at the four-week horizon only, for every name and for the investable names alone (kept at any count), and a page section "BY SECTOR" for the latest four-week window: per sector the names, their average, points over the market, the share that beat it, the count 15 points or more over it, the investable names, their average, and how many of those large winners were investable; and one line on how the investable names are spread across the sectors. The sector cuts stay at four weeks so that the read stays under the reader's 5,000 rows at 40 weeks. `verify_deployment.py` pins 1.1.0.

What the section reads today (the universe of 1 Nov, read again on 29 Nov; SPY -3.63%):

| Sector | Names | Average | 15 pts over SPY | Investable | Their average | Of the 15-pt winners, investable |
|---|---|---|---|---|---|---|
| Financial Services | 607 | -2.17% | 21 | 40 | -3.39% | 0 |
| Healthcare | 428 | +0.58% | 94 | 2 | +1.40% | 1 |
| Technology | 418 | -6.54% | 46 | 1 | -12.54% | 0 |
| Industrials | 398 | -1.13% | 46 | 4 | -3.13% | 0 |
| Consumer Cyclical | 292 | +1.85% | 48 | 0 | — | 0 |
| Energy | 164 | -13.94% | 1 | 6 | -15.66% | 0 |
| Basic Materials | 163 | -6.00% | 7 | 0 | — | 0 |
| Real Estate | 153 | +0.60% | 8 | 11 | -0.97% | 0 |
| Communication Services | 119 | +3.81% | 33 | 2 | +9.52% | 1 |
| Consumer Defensive | 119 | -0.37% | 14 | 0 | — | 0 |
| Utilities | 76 | +1.16% | 3 | 0 | — | 0 |

## Evidence
- `tests/test_selection_audit.py`: 13 tests (S1 new: the latest window only, the investable count of each sector, the largest sector first, the spread line, a tie to the larger sector, rounding, the page section and its number).
- Hand mutants: 23 of 23 on the new code; the 241 of 1.0.0 still all killed. A first run left four alive; each got a test, and one of them found a real defect (the section's date read from any horizon), fixed.
- The new SQL was run in BigQuery on the current eight windows: 231 rows, 18 of them by sector; the table above is theirs.
- ruff (E9, F63, F7, F82) clean.

## Not covered
- The sector is the page's label today, applied to every window.
- The hit-rate figures above (calls and sector leaders, Jul to Nov) come from a one-off read, not from this page; a standing page of the system's own calls by sector against their sector fund is a separate build.
- Twelve months of the whole universe need a backfill of monthly prices; not in this change.

## Rollback
`git revert`, or `TFB_SELECTION_AUDIT=off`.
