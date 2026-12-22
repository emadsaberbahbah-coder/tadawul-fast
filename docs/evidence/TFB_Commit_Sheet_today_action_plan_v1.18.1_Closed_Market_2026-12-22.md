# today_action_plan 1.18.1 [CLOSED-MARKET]: a hold is not a task while the market is shut

Date: 22 Dec 2026.

**What was seen.** At 07:22 Riyadh the live page read "4 step(s) on holdings". Each step said "Verify ... at IBKR before acting: Exit_Plan is 6.6 h old". All four holdings read HOLD. The Exit Plan had been written after Monday's close, and no US session had opened since, so there was nothing to verify.

**What changes.** A holding stays a plain HOLD, with no step, when all of these are true:
- it is listed in the US and its Exit Plan action is HOLD;
- the only thing against it is the age of the Exit_Plan page, and the page's time is known;
- no part of a regular US session lies between that time and now;
- the IBKR capture is current and agrees with the book on the holding.

If no holding then has to be verified, the page is not named under OLD SOURCE. The table of source pages reads "current - no US session since".

**What does not change.** These keep their VERIFY step as before:
- a sale, a first target or a stop to raise;
- a holding listed outside the US;
- a page without a known time;
- a session, or part of one, since the page was written;
- no capture, or an old one;
- a quantity that differs, or a holding that the capture does not have.

**Display only.** No decision, level, order, size or gate changes.

**Off switch.** `TFB_TAP_CLOSED_MARKET=off` gives 1.18.0, row for row.

**Tests.** `tests/test_tap_v1181_closed_market.py` (16 tests). One expected line of the 1.13.0 suite changed, because the hold in it no longer asks for a check. The other edits in older suites are version pins.
