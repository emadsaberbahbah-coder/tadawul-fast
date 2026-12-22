# decision_receipt 1.0.0 - the day's decision, written once before the US open

- **Why:** O1 (config/operating_registry_v1.json) judges the system from 4 Jan 2027 on what was decided before each session. Every run of the action plan is archived; nothing says which one was the day's decision, on which settings and which code.
- **Change:** `today_action_plan` 1.20.0 leaves its run on the runner; a last step of its workflow (1.15.0) builds one receipt a session: each source by itself, every name of the cut with the ledger's row word for word, the holdings, the evidence and its ages, the commit, file digests, 196 settings, and the words of readiness. Taken from 4 hours before the open until the open, on sessions of `us_sessions.py`.
- **One decision:** the body is written, read back whole by BigQuery's own clock, then sealed under a job name BigQuery takes once. A body without a seal does not count. A technical receipt yields to a whole one of the same session. Nothing is written after the open or filled in later.
- **Switch:** repository Variable `TFB_RECEIPT_WRITE`, the owner's; off by default. Off: built and judged, nothing written.
- **Unchanged:** every page, decision, size, order text and archive row.
- **Known limits:** settings are those of the receipt's run, minutes after the plan's; a pick invalidated between the seal and the open stays the day's decision, and what follows is an execution record; the sixth word of readiness is the seal itself; no funding check exists yet, so funding reads BLOCK in paper mode.
- **Tests:** `tests/test_decision_receipt.py`. **Rollback:** the Variable, or git revert.
