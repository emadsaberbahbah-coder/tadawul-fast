# today_action_plan 1.19.0 - new buys on paper, on every page

- **Why:** the joint ruling of 23 Dec 2026 keeps new purchases on paper, while the page asked for a real BUY and said that the failed checks do not bind.
- **Change:** in paper mode an OPEN pick reads PAPER BUY (recorded and measured, no real order, no cash set aside, failed checks named). Its final decision is WATCH, a word every reader already knows. A half sale's Qty in Final_Decisions is the shares to sell.
- **Unchanged:** the Daily Plan, its ledger, the paper book, the registered arms, every action on a holding, an order already working at the broker (its step stays; keeping or cancelling it is the owner's).
- **Settings:** `TFB_OPERATING_MODE` (the owner's every value reads as paper in this version). No setting turns the paper mode off; rollback is git revert.
- **Not in it:** any funded authorization. Its checks (cost on the final quantity, loss limit, group cap, readiness, news, each PASS, BLOCK or UNKNOWN) belong to O1 and need their own review.
- **Tests:** `tests/test_tap_v1190_paper_mode.py`; the older suites hold 1.18.1 with the module's constant off.
