# Commit sheet: news_now 1.1.2 and news_board 1.7.1 [ONE DECISION]

Date: 2026-11-29 · Branch `news-one-decision-29nov` from `main` 2727984

## Why

The owner's review of the workbook export of 29 Nov 09:23 Riyadh: News_Now showed a holding as REDUCE in its
"TFB's view" column while the decision of record (Final_Decisions, Today Action Plan) was HOLD. The owner's rule of
16 Nov 2026 is one final decision per stock, the same on every page. The column read the engine's recommendation
(v_universe_latest), not the decision. News_Board section 11 had the same column.

## What changes

| File | Version | Change |
|---|---|---|
| scripts/news_board.py | 1.7.0 -> 1.7.1 | `sql_final_decisions`, `final_map`, `decision_view`, `apply_decisions`; section 11 column "Decision (Today Action Plan)" |
| scripts/news_now.py | 1.1.1 -> 1.1.2 | the page column reads the same decision; a refused read shows the engine's word and a note, the run goes on |
| scripts/verify_deployment.py | pins | news_board 1.7.1, news_now 1.1.2 |
| tests/test_news_board.py, tests/test_news_now.py | | fakes answer `today_action_plan`; query counts +1; new tests N13 and the parametrized page test |

The decision is the FINAL row of the newest Today Action Plan run whose plan day falls in the last three days
(`tfb_archive.today_action_plan`, written by today_action_plan 1.4.0 and later). The engine's word stays in brackets
where it differs ("HOLD (engine: REDUCE)"); a name the plan does not list shows "<word> (engine)".

## What does not change

- The hourly log `news_now_log` keeps `recommendation` and `agreement` from the engine's word, so `v_news_now_eval`
  and the forward record from 24 Nov read exactly as before.
- The agreement column still compares the news lean with the engine's word.
- No gate, order, workflow or repository variable.

## Evidence

- `pytest tests/test_news_now.py tests/test_news_board.py`: all pass (59).
- Codex P2 on #1118 (a plain US ticker of the plan missed its TICKER.US reading): fixed in `final_map`, with tests.
- Related suites (trial labels, page chains, news gate, bq views, learning watch): pass; the one local failure is the
  known Python 3.13 case in test_security_pins_libsmoke_20261013 (CI runs 3.11).
- `ruff --select E9,F63,F7,F82`: clean. Workflow audit: 0 errors, 0 warnings.

## Rollback

Revert the commit. No data migration; the page is rewritten on the next run.
