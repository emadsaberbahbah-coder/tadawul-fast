# daily_plan 1.36.1: the withdrawal rule gets the two columns it reads

23 December 2026. Found by ChatGPT while it reviewed the decision receipt.

**The rule never saw what it reads (live since 8 December).** `revocations()` withdraws a frozen pick when the engine's call becomes
STRONG_SELL or AVOID, and a pick of the rebound list that is no longer 20 to 50 % under its high. `read_source_page()` fetches only named
columns of the source pages, and "Recommendation" and "52W High" were not among them. The tests gave the rule whole rows. Both are fetched
now. `test_z1` holds the fetched names to every name that `read_sources()` takes, so the next such column fails a test.

What the two columns now reach is held to its own evidence (the review of 413a2ff3):

1. At the cut, the page's call takes the place of the rebound list's only when it is one of the engine's eight calls, its row is current
   and it was written after the list was cut. The list's page gives that time to the minute, so a row of that minute or before it, a dash, "N/A" or an
   old row leaves the list's call in force. An adverse call of the page counts at any age. The pick says both readings, the
   governing one first.
2. The high is read only when the whole cell is one number ("5.00E+01" was read as 5). It keeps the time of its row (`row_at`) when a live price is laid over the row. The band is judged when the price and the high are both
   current: a withdrawal is final.
3. A fall of exactly 20 % or 50 % is inside the band, at the cut and after it (`fall_in_band()`, without a division).

**Live effect.** A pick can now be withdrawn after the cut for the two reasons that the rule names. A rebound name whose call on today's page is
current and better than the list's can be bought where the list's call shut it out before; new purchases are on paper. No threshold, size or
switch changes. Rollback: git revert.

Left for later: `_News_Items` keeps 250 characters of a headline, and a BLOCK whose words stand after them is not remembered. Other readers use that
column, so the longer text needs a column of its own.
