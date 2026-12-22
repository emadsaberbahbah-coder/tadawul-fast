# us_sessions 1.0.0 - one exchange calendar for the pages

- **Why:** the plan, the exits, the action page and the consistency check counted every weekday as a full US session. 24 Dec 2026 closes at 13:00 New York; 25 Dec and 1 Jan are closed.
- **Change:** `scripts/us_sessions.py` holds the closed days (equal to `capture_safety.NYSE_CLOSURES`, held by a test) and the half days of NYSE's published calendar to the end of 2027. `daily_plan` 1.36.0 (the session a plan is for; the sessions the confirmation counts), `exit_plan` 1.15.0 (is a session open), `consistency_check` 1.7.0 (hours a market was open), `today_action_plan` 1.19.1 (closes and trading between two times) read it.
- **After ChatGPT's review of 233c7bc3 (two P1):** a US stock's daily bar counts as a close by this calendar, not by the provider's session times (`exit_plan.split_open_session`, and through it `holding_read` 1.0.4 and `market_regime` 1.1.1; `core/market_condition` 1.0.2, which needs a Render deploy to take effect there); a bar of a closed day is no bar. The opening minute belongs to the session in `today_action_plan.us_traded_between`, and the age of a capture is read by `us_shut_since`.
- **Left for its own change:** `capture_safety.last_completed_session` (16:00 on a half day) and `archive_market_series.parse_chart` (the provider's times): their readers are research archives and registered tests.
- **Unchanged:** every rule, limit and size. On an ordinary session day each page reads as before. Tadawul keeps its weekdays.
- **Known limits:** an unscheduled closure is not known; after 2027 the weekday rule applies again until the table is extended.
- **Registered arms:** a plan of a closed day is for the next session instead of a day without trading; the arms that copy the plan follow it. Paper outcomes were already read from traded sessions.
- **Tests:** `tests/test_us_sessions.py`. **Rollback:** git revert.
