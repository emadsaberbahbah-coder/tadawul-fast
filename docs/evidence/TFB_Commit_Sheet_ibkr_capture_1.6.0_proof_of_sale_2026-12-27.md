# ibkr_capture 1.6.0 [PROOF-OF-SALE]: a protective order is proved by its own row, and only while it works (27 Dec 2026)

With exit_plan 1.16.1, today_action_plan 1.20.3 and decision_receipt 1.0.7. The three findings M1 to M3 of ChatGPT's review of ef1a6536 (message 101), and its nine demands of message 102. Reading only: no order at the broker is placed, changed or cancelled by any of this, and no stop, target or rule of the exits changes.

**M1. A sale of this security.** Until now everything that was not the word BUY went the way of the sales. "BUY " with a space, or a word that is no side, could stand as the protection of a holding. The side is read without its spaces; BUY and SELL are the only sides; the field and the description of a row may not contradict each other. Anything else is an order that could not be read: it may be a purchase, so the cash that it holds is not known, and it covers nothing. The name is the whole of what the description says after the shares. "Sell 10 QQA B" was read as an order of QQA and covered it. A description that names no plain share (an option, words) is unread too. In the receipt a security is one word on both sides (plan_publication.security_key): the broker's QQA.B is the book's QQA-B.US, and QQAB.US is another company.

**M2. A day order ends with its session.** A stop that is a day order, or whose time in force is not stated, is cover until the close alone. It stands in `stops` and beside it in `day_stops`. `believed_at(capture, now)` moves it to `stops_unsure`, with the reason, once a US session has closed since the capture (scripts/us_sessions.py, half days included). parse() asks for its own time, and the exit plan, the action plan and the receipt each ask again for the time at which they judge, so a close that passes between the capture and the judgment counts. A stop that reads GTC is cover across a close, as before. A capture with a day order and one with the same order GTC have different digests.

**M3. Shares that are not known.** Nothing left is nothing left only where the row says 0. A purchase without a readable size, or with a remainder that is no number, was passed over in silence and its cash was free. It is unread now, with no size, and the broker's cash is not known: the plan then waits for the broker until its hour and may fall back on the cash ledger after it, as for a purchase without a price, and its page says so. The receipt's word on the broker is then UNKNOWN, so a day like that is never ready for real money. A purchase whose row gives its whole size alone holds the cash of that size, and stands in `buys_unsure`; the receipt asks for it to be verified. A sell stop whose remainder is no number is not confirmed.

**What the live capture reads.** Its orders state the side in both places, the shares left, and the time in force; none of these cases is among them. On such a capture every key that 1.5.1 gave has the same value.

**Not in this change.** A sale limit beside a stop for the same shares (before funding), and the sentence of the action plan that names a holding by its own spelling alone: a class share held as QQA-B.US still reads there as one without a stop at the broker, which asks for more and never for less.

**Whom it touches.** Four parents of the operating registry (draft). None is a file of the calendar's producer.

## Tests
`tests/test_proof_of_sale_v160.py`, 72 cases with invented names: fourteen pairs of side and description through the parser, the exit plan, the action plan and the receipt; three neighbours QQA, QQA B and QQAB with each one's order taken away in turn; day, GTC and unstated orders before and after a close, on Christmas Eve's early close, across a holiday, and with the close between capture and judgment, in each reader; purchases with missing, malformed, negative, partial, zero and finished shares; the fallback cash. Of 37 seeded faults all are caught.

**Rollback:** git revert.
