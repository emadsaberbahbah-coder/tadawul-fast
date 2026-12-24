# today_action_plan 1.19.3: the Exit Plan page is read whole, or nothing is sold on it

23 December 2026. Found by ChatGPT on invented rows while it reviewed the decision receipt and the news words. No such page is known: the
Exit Plan writes one row a security and counts its rows in the title. The live page of 23 December 03:41 Riyadh reads whole (5 of 5).

| | Before | Now |
|---|---|---|
| A security on two rows | each row was held against the broker's whole position: SELL 5 and TAKE PROFIT 5 with 5 at the broker read OK, and asked to sell 5 and 2 | every row of it reads VERIFY, however its symbol is written; a row without a rule is held with the others |
| A blank row, a symbol with a space, a row of one cell | the reader stopped at the first two: the rows after them were not seen, and the first row's sale read OK | read down to the next section's own heading, exact, alone, once and with that section's header under it; a row without an action is a fault |
| A title that counts other than what is listed, no title, two titles, a title apart from its header, two headers, a column twice, a row without a symbol or an action, an action that the Exit Plan does not give, no next heading | not seen | the page says INCOMPLETE and every holding on it reads VERIFY |
| A half sale, a raised stop, a review or a hold whose Stop cell is not one whole price above zero (empty, "35,74", "35.74%", "0.002") | control OK, with no price or with another one | VERIFY: its row has no stop that can be read |
| A half sale whose price is at or under the stop for the shares that remain | sell half, then place a stop that sells the rest at once | VERIFY |
| A sale on a holding under a cash offer whose sale is the owner's manual decision | the sale was asked for | VERIFY; without a sale, no stop is asked for, as before |

It holds on a fresh page and on an old one before the open (closed_market_ok). A page that is whole reads as before: no rule, size or
level changes. Tests: tests/test_tap_v1181_closed_market.py, the damaged pages at two times each, the two-row pages, a whole page and the
producer's own page. Rollback: git revert.
