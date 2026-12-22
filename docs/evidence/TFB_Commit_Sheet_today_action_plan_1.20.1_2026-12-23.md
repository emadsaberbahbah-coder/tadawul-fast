# today_action_plan 1.20.1 and learning_watch 1.4.1 - words that say what is known

- **Why:** the joint review of 23 Dec. The action page read a news gate row dated after its own run as just written, showed a GO of any age as GO, and never showed that the gate blocks one company. The learning page called a good fixed reading PROVEN.
- **Change:** a GO counts only with a known time, not in the future and inside `TFB_TAP_NEWS_MAX_H`; else the tile says NOT CURRENT. A paper pick names among the checks that fail: the gate not read or not current, its verdict, a BLOCK on that company with its reason, or that the companies could not be checked. The learning page says POSITIVE EVIDENCE - REVIEW REQUIRED; the word stored in the table stays, so days compare as before.
- **Unchanged:** the gate stays observe-only; no decision, order, size, reading or count.
- **Tests:** `tests/test_tap_v1201_news_word.py`, `tests/test_learning_watch.py`. **Rollback:** git revert.
