# Commit sheet: archive_market_series 1.6.2 [OWN-DAY], 25 December 2026

**One sentence.** Since the clock change of 1 November the daily bars of eight series (Brent, WTI, gold, the four index
futures and the dollar index) stood one day early in every summer month of the three years kept; each bar now gets the
date of its own day.

## What was wrong

`parse_chart` dated every bar of an answer with `timestamp + meta.gmtoffset`. That offset is the venue's offset at the
moment of the read. The daily bars of futures and of the dollar index are stamped at midnight in New York: 04:00 UTC in
summer, 05:00 UTC in winter. Read in winter (offset -5 h), a summer bar lands at 23:00 of the day before.

Funds, indices, yields and shares are stamped at their opening hour. One hour never moves those to another day, so their
dates were right, and they do not change.

| Read on 25 December, 21 Dec 2023 to 24 Dec 2026 | Stored | On its own day |
|---|---|---|
| Sundays in each of the seven futures (dollar index) | 96 (97) | 0 |
| Fridays in each of the eight series (the S&P 500 fund has 151) | 55 | 152 |
| Same-day correlation, S&P 500 future and S&P 500 fund, summer months | -0.05 | 0.98 |
| the same, winter months | 0.97 | 0.97 |
| Gold future and gold fund, summer | 0.13 | 0.90 |
| Brent and the energy sector fund, summer | 0.06 | 0.60 |
| Dollar index and the Europe fund, summer | -0.04 | -0.41 |

## What it touched

No decision, gate, count, stop or order reads this table. Three research views do.

- **`v_event_reactions`, and from it the event scenarios and their trial (oil only).** Of 102 summer events in five
  families (Fed, OPEC, US inflation, US jobs, US ISM) 85 had oil's move of another day. On Fed days oil's average move
  was 1.10 % as stored and is 2.21 % on the right days. The scenarios of the other ten markets use funds: right.
- **`v_market_drivers` and its record.** The dollar's state used the next day's close in the summer months. Its record
  moves from -0.37 to -0.17 points (dollar rising, next 5 sessions); the reading stays "close to usual". The futures
  against cash, and the 5-day moves of oil and gold, were one day off in summer.
- **`v_market_condition` and `v_market_trial` (gold and oil).** The order of the closes was right, so every label's value
  was right; in summer months of the history it stood one day early. The newest day was right on every day of a run.

The rows of the event log written since 1 November keep what they held.

## The change

- `day_reader(meta)`: the date on the venue's own clock of that day, by `meta.exchangeTimezoneName`. Without a readable
  zone name the dates are those of 1.6.1.
- `parse_hourly` uses the same reader.
- `week_note(bars)`: a series with bars on six weekdays or more is named in the log and in the run's last line. It is
  loaded as before, and the exit code does not change. This fault would have been named on its first weeks.

Every run replaces a series whole, so the first run on this version puts the three years right. Nothing else is needed.

## Tests

Seven new test functions, 21 cases (M15): three years of midnight bars read with the winter and with the summer offset; what 1.6.1
did with them; opening-hour bars of seven venues keep the dates they had; eight unreadable zone names; hourly bars; the
note; a run that names the series, loads it, and names it once when it is read twice. Fourteen seeded faults: all caught. The 204 suites that use this file, its callers or the pins: 6,839 passed, 18 skipped.

## Not changed

- `score_selection_log.parse_yahoo_chart` dates by the same rule. It skips futures; currency pairs (midnight in London)
  can stand one day early for summer days when read in winter. No list buys a currency pair. To follow with recovery.
- `exit_plan`, `run_shadow_scorer`, `score_v6_capture` and `core/market_condition` read opening-hour bars: not affected.

Rollback: git revert; the next run writes the old dates back.
