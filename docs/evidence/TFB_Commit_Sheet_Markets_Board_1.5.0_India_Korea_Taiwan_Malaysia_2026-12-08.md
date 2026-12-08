# Commit Sheet — Markets Board 1.5.0, views 1.46.0, market series 1.6.0: India, South Korea, Taiwan and Malaysia (8 Dec 2026)

## Why

Owner, 8 Dec 2026, 01:05 and 01:12 Riyadh (in Arabic): asked why the system does not invest in Europe, Asia, India
and Malaysia, then approved adding the other markets in dollars. At 12:15 he wrote: "if there is still any
improvement that is required let's move to do that".

The archive has held India, South Korea and Taiwan (index and dollar fund) since market_series 1.5.0 (3 Dec). No
board read them, and Malaysia was not archived at all.

## What changes

| File | Version | Change |
|---|---|---|
| `scripts/archive_market_series.py` | 1.6.0 | New series 37 EWM (Malaysia ETF, Asia-Pacific). Malaysia's index is not added: the Yahoo chart API could not be read from the build session to check its symbol, and a series that fails turns the job red every day. EWM is a US listing; EODHD served its daily bars to 7 Dec 2026. |
| `sql/bigquery/99_v_market_condition.sql` | views 1.46.0 | Four markets under the same rules: `in` (Nifty 50 → INDA), `kr` (KOSPI → EWY), `tw` (Taiwan Weighted → EWT), `my` (EWM, reading and fund — as bonds, sukuk and US REITs are read from their funds). |
| `sql/bigquery/100_v_market_rank.sql` | views 1.46.0 | The four join the ranking on **8 Dec 2026**, the day they were added. Earlier days keep the eleven markets they were ranked on, so the forward records of `v_market_trial` and `v_ready_trial` (from 23 Nov) are not re-read with markets chosen after those records began. Reads the four funds. |
| `sql/bigquery/101_v_market_trial.sql` | views 1.46.0 | Reads the four funds as outcomes. |
| `sql/bigquery/103_v_ready_list.sql` | views 1.46.0 | Maps INDA / EWY / EWT / EWM and the listings NS / KS / TW / KL to the four markets **from 8 Dec 2026** (Codex P2 on #1216). Earlier days map as they did (the four funds as US names, the four listings unread), so the ready list and `v_ready_trial`'s forward record are not rewritten. |
| `scripts/markets_board.py` | 1.5.0 | `MARKETS` gains the four; `JOINED` / `markets_on(day)` make the run-log count and the NO READING rows follow the day. A market never read yet says it is new and loads with the next markets run — not that its series stopped. |
| News and event views (105, 110) | unchanged | They keep the eleven markets: no news place of the four is archived, and the event trial's forward record began on 23 Nov. The tests pin this. |

The Daily Plan's live market gate (`core/market_condition`, five stock markets) and its US rule do not change. The
plan buys only US listings in dollars (daily_plan 1.33.0). A market on the board is therefore a reading plus a
dollar fund, not a list of local shares to buy.

## Read on 8 Dec 2026 (BigQuery, the new SQL run read-only)

| Market | Last close | Label | Trend score | Under its 250-close high |
|---|---|---|---|---|
| India (^NSEI) | 7 Dec | calm | +1.30 (the page's highest) | 1.6 % |
| South Korea (^KS11) | 8 Dec | drawdown | −0.38 | 41.5 % (EWY agrees: about 34 % under its June high) |
| Taiwan (^TWII) | 8 Dec | drawdown | −1.01 | 21.8 % |
| Malaysia (EWM) | — | no reading until market_series 1.6.0 has run | — | — |

For comparison, the eleven existing markets on the same day included the US (stress), Europe (calm) and US REITs
(calm); the rest were in drawdown or weak.

## Tests

- `tests/test_bq_views.py`:
  - new hashes for views 99, 100, 101 and 103;
  - the market lists of 99 and 101;
  - 105 and 110 pinned to the first eleven markets;
  - new `case_v76`, which covers the joining rule (also replayed in Python), the ready-list mapping (a fund is
    mapped before the US-listing rule), the archive and the live gate's five markets.
- `tests/test_archive_market_series.py`: id 37 EWM pinned; 82 series; version 1.6.0.
- `tests/test_markets_board.py`: fixtures for the four; version 1.5.0; new `test_m9`, which covers the 8 Dec join,
  the "new" reason for a market never read, the usual reason after its first reading, and the funds as the view
  lists them.
- Every suite that reads the changed modules or the deployment pins: 2,642 passed, 22 skipped.
- `scripts/verify_deployment.py` pins `archive_market_series` 1.6.0, `markets_board` 1.5.0 and `apply_bq_views`
  1.46.0.

## After merge

1. Run **BigQuery views** with `write` first. Malaysia simply has no row until EWM is archived.
2. Run **BigQuery markets** with `write`, which archives EWM. Its chained steps, the Markets Board among them,
   start on their own (chain_dispatch).

## Rollback

`git revert`, then run the views workflow with `write`. The EWM partition can stay: nothing reads it after the
revert.
