# run_daily_brief 1.20.1 - the US closed days and half days in the brief

- **Why:** on 25 Dec 2026 the brief would say "during US hours" and print trading hours for a day without trading; on the 24 Dec half day its close would be three hours late.
- **Change:** `_send_window` reads `scripts/us_sessions.py`. A closed day reads "US closed for a holiday" and "US closed"; a half day ends at 13:00 New York. The footer says that other exchanges' holidays are not checked.
- **Unchanged:** every recommendation, number and layout. **Tests:** `tests/test_daily_brief_send_window.py`. **Rollback:** git revert.
