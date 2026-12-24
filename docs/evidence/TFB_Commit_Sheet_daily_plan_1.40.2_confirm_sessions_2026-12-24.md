# daily_plan 1.40.2 - a session without a row breaks the confirmation

**Date:** 24 Dec 2026. **Class:** a correction of a rule that is in observe (`TFB_PLAN_CONFIRM`): a label and the READY words, no pick.

**Why:** ChatGPT's P2-1 of a66133c9. A name that was listed on the 10th and the 12th, with nothing in the ledger for the 11th, read as listed on two sessions in a row. The rule counted the sessions that the ledger holds, not the market's.

**What:** `confirm_read()` walks the last sessions of the name's own market by its calendar. A session that the ledger does not hold, or on which the cut left no row, is one on which the name was not listed.

**Tests:** the reviewer's case in its three forms, the newest session without the name, a closed day that is no gap. The cases of 1.18.0 are unchanged.

**Rollback:** revert.
