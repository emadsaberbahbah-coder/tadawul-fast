# today_action_plan 1.18.1 [CLOSED-MARKET]: a hold is not a task while the market is shut

Date: 22 Dec 2026.

**What was seen.** At 07:22 Riyadh the live page read "4 step(s) on holdings". Each step said "Verify ... at IBKR before acting: Exit_Plan is 6.6 h old". All four holdings read HOLD. The Exit Plan had been written after Monday's close, and no US session had opened since, so there was nothing to verify.

**What changes.** A holding stays a plain HOLD, with no step, when all of these are true:
- it is listed in the US and its Exit Plan action is HOLD;
- the only thing against it is the age of the Exit_Plan page;
- the page's own "As of" time is known (the time of the capture it names is never taken for it);
- no part of a regular US session lies between that time and now, nor between the IBKR capture and now, the opening minute included;
- the capture is current and holds the same number of shares;
- one confirmed stop cover stands at IBKR on exactly those shares, at the plan's stop within the tolerance on either side, and the Exit Plan's own rule calls it ALIGNED on this capture;
- the price is known, and it is above the plan's stop and above every trigger at IBKR;
- nothing is uncertain: no order without a symbol, no stop that is not confirmed or not priced, no tender offer, no decision of the owner's;
- the holding, taken alone, would ask for no step.

If no holding then has to be verified, the page is not named under OLD SOURCE. The table of source pages reads "current - no US session since".

**What does not change.** Everything else keeps its VERIFY step, word for word. An old page never turns into an order: with a stop that is missing, on part of the shares, lower, or on more shares than are held, the step stays "Verify".

**Review.** ChatGPT held 0aa8eaac with two P1 findings and one P2. The first version looked at the number of shares only, it could take the capture's time for the page's, and it read the opening minute as closed. Its ten cases are in the tests and its probe gives the expected result in each. It held 7cd84c60 with two more P1 findings: a price that is unknown or lies between the plan's stop and a higher trigger at IBKR, and the capture's time taken for the page's age. Both are fixed, with its cases as tests.

**The page's age.** The age of the Exit_Plan page now comes from its own "As of" time in every rule of this page. Before, the time of the capture named in the same line could make a page of unknown or older age look fresh, and an order could be asked from it. This is older than 1.18.1.

**Display only.** No decision, level, order, size or gate changes.

**Off switch.** `TFB_TAP_CLOSED_MARKET=off` gives 1.18.0, row for row.

**Tests.** `tests/test_tap_v1181_closed_market.py` (60 tests). One expected line of the 1.13.0 suite changed, because the hold in it no longer asks for a check. The other edits in older suites are version pins.
