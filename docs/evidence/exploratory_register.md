# Register of exploratory and unplanned readings

**Purpose.** Every reading of outcomes that was not registered before it was calculated is entered here, with the
time it was actually calculated, its data, its definition, its result, its limits and what had already been seen
before it. An entry is evidence of exposure. It is never evidence for a rule.

**Rules of this file.**

- Append-only. An entry is never edited to change a number or a definition. A correction is a new dated line under
  the entry, which says what it corrects.
- Symbol-free. No ticker, no company name, no account figure, no holding. Counts, ratios and dates only.
- No entry changes a selection rule, a frozen file, a registered test or a setting.
- Sealed studies and sensitive evidence stay out of this file.
- Any later registered test on the same data names the entries it has been exposed to.

**Approved by** the outside reviewer's ruling 196 (1 January 2027) as a public, symbol-free, append-only register.
Rulings 194 and 195 set what each of the first four entries had to record.

---

## ER-001 - Winners and losers against the labels at entry

- **Status:** approved beforehand as exploratory (ruling 194, with amendments). Accepted as exploratory evidence
  (ruling 195).
- **Calculated:** 2027-01-01, about 13:35 UTC (two queries) and 13:40 UTC (later labels).
- **Data:** the page archive of the two universe pages, US equities.
- **Definition:** universe frozen on 2026-11-02 (capitalisation 1 bn or more, price 5 or more, traded value 5 m a
  day or more); exit 2026-12-30; page prices, no dividends. 2,273 names; 61 excluded; 2,212 used.
- **Exclusions by reason:** 27 without an exit price on 30 December, 2 without an exit capitalisation, 32 where the
  move of the price and the move of the capitalisation disagree, 0 for a stale price. Of the 32, six would rank in
  the top 100 and six in the bottom 100 by raw move, so the exclusions could affect both tails.
- **Result:** universe mean -2.9 %; top 25 +70.9 %, top 100 +41.6 %, bottom 100 -36.2 %, bottom 25 -47.9 %.
  Entry labels of the top 100: buy or accumulate 0, hold 12, reduce 42, sell 36, strong sell 9, other 1. Bottom 100:
  1 / 14 / 23 / 25 / 29 / 8. Universe: 36 / 705 / 714 / 597 / 141 / 19. Exact probability of no buy-labelled name
  among the top 100 by chance: 18.65 % (computed by the reviewer).
- **Later labels:** zero subsequent buy labels observed among the top 100. Coverage: each of the 100 names was seen
  on all 57 intervening archive days.
- **Departure from the written specification:** The separation check specified risk buckets. Median risk scores
  were calculated instead and retained in the private review record.
- **Limits:** one falling two-month sample; an assigned universe; a price-return convention; hindsight. The
  conclusion is limited to this sample.
- **Prior exposure:** label-level results of the same two months had been released; the two-month review of the
  buy list had been seen.

## ER-002 - What later buy-labelled names did afterwards

- **Status:** UNPLANNED. Logged with its result and kept outside the conclusions (ruling 195).
- **Calculated:** 2027-01-01, about 13:40 UTC, in the same query as the later-label count of ER-001.
- **Definition:** the 110 universe names of ER-001 that carried a buy, strong buy or accumulate label on some day
  after 2 November and before 30 December; the move from the page price of the first such day to the page price of
  30 December.
- **Result:** mean -7.3 %; 28 of 110 up; mean move from entry to the first label day -1.2 %. Top 100: 0 names.
  Bottom 100: 2 names.
- **Why it must not be used:** unequal holding periods and one common endpoint in a falling December.
- **Prior exposure:** ER-001.

## ER-003 - How long a strong share falls, by the final depth of the fall

- **Status:** UNPLANNED. Calculated to answer a question of the owner; registered as ruled (ruling 195).
- **Calculated:** 2027-01-01, 14:04 UTC.
- **Data:** the research daily bars of US common stocks, delisted names included, adjusted closes.
- **Definition:** a high is a close that is the highest of the last 252 sessions. Eligible at the high: close 5 or
  more and average traded value of the prior 252 sessions 20 m a day or more. Highs from 2010-01-01 to 2025-12-01.
  A pullback runs from that high to the next 252-session high; its depth is measured at the lowest close and is 10 %
  or more. Groups by the share's rise over the 252 sessions before the high. Exact medians. Recovery is counted
  only inside 251 sessions of the high; an unrecovered or ended series counts as not back within a year.
- **Result, rise of 50 % or more before the high (13,844 pullbacks):**

  | Final depth | Pullbacks | Companies | Sessions, high to low (median) | Sessions, high to new high (median) | Back within a year |
  |---|---|---|---|---|---|
  | 10 to 15 % | 4,374 | 1,957 | 13 | 30 | 99.3 % |
  | 15 to 20 % | 2,308 | 1,411 | 23 | 50.5 | 97.6 % |
  | 20 to 30 % | 2,453 | 1,528 | 42 | 87 | 88.3 % |
  | 30 % or more | 4,709 | 2,388 | 183 | not stated | 31.0 % |

  Rise of 20 to 50 % (9,625 pullbacks): 23 / 43 / 70 / 195 sessions from high to low; 98.5 / 91.7 / 66.5 / 21.2 %
  back within a year. Rise under 20 % (3,623): 24 / 44 / 75 / 186 sessions; 98.3 / 90.1 / 61.1 / 18.2 %.
- **Limit:** the final depth is known only afterwards. This table is a hindsight view and cannot guide a decision
  taken during a fall.
- **Prior exposure:** none of these measures had been calculated before on this history. ER-001 had been seen the
  same day. Three earlier studies on the same bars were closed and one stays sealed.

## ER-004 - The same question seen from the day of the first 10 % fall

- **Status:** asked for by ruling 195 as the prospective view of ER-003.
- **Calculated:** 2027-01-01, 14:27 UTC.
- **Data and eligibility:** as ER-003. Highs from 2010-01-01 to 2024-11-29.
- **Definition:** a fall starts at the first close 10 % or more under the 252-session high, inside 251 sessions of
  that high. Back = the first later close at or above that high. Time counts from the start of the fall, not from
  the high and not from the low. A series that ends first (delisting, acquisition, end of history) counts as not
  back. Medians, not means.
- **Result:**

  | Rise before the high | Falls | Companies | Back within 20 / 60 / 126 / 252 sessions | Fell to 20 % under the high first | Fell to 30 % under first |
  |---|---|---|---|---|---|
  | 50 % or more | 12,627 | 2,879 | 23.0 / 47.5 / 63.1 / 74.2 % | 51.2 % | 33.8 % |
  | 20 to 50 % | 8,979 | 2,314 | 13.1 / 37.2 / 55.8 / 71.3 % | 46.1 % | 29.7 % |
  | Under 20 % | 3,419 | 1,654 | 11.3 / 36.1 / 55.9 / 70.8 % | 45.1 % | 27.3 % |

  Rise of 50 % or more: median 9 sessions from the high to the start of the fall; back before reaching 20 % under
  the high 48.4 %; series ended unrecovered inside 252 sessions 1.3 %.
- **How to read the median (ruling 196):** among the falls that were back within 252 sessions the median is 38
  sessions (57 and 59 in the two other groups). That figure is conditional on recovery. Across all falls of the
  first group only 47.5 % were back by session 60, so the unconditional median lies between sessions 61 and 126.
- **Observation window:** The overall history appears long enough for the 251-session start window and 252-session
  follow-up. Coverage of individual episodes against the exchange calendar remains unverified. The verification
  will be appended as a dated line under this entry, distinguishing missing observations, actual series
  termination and insufficient follow-up.
- **Open point:** whether the two right-hand columns count a fall whose first qualifying close was itself already
  20 % or 30 % under the high has not been verified. When it is settled, the names already beyond the deeper
  threshold on the first day are distinguished from those that reached it later; the original calculation is
  preserved and the reconciliation is appended as a dated line under this entry.
- **Limits:** falls cluster in time, so they are not independent and no interval is stated. A description of the
  past, not a rule.
- **Prior exposure:** ER-003.
- **Consequence for later registered work:** any entry-confirmation or pullback rule tested on these bars after
  2027-01-01 has been exposed to ER-003 and ER-004 and must say so.
