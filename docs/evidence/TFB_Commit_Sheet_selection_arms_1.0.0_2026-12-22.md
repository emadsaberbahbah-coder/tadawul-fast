# selection_arms 1.0.0: does the system choose better stocks?

Date: 22 Dec 2026. Asked by the owner the same day: focus more on selecting the right opportunity. The design was accepted by ChatGPT with changes, and written into `config/selection_arms_v1.json` before any return of an arm was computed (1.0.0 at commit 51525ec5; 1.1.0 with the amendments of ChatGPT's review, still before any return).

**Why.** Counted on eight weekly captures (30 Oct to 18 Dec), without any return: financials are 19 % of the eligible names and 47 % of the nine best. There are two causes.
- The quality mark uses absolute scales. Its mean is 70 for financials, 54 for technology and 49 for health care. A bank looks good because it is a bank.
- The absolute risk line of 40 passes 71 % of financials, 13 % of health care and 4 % of technology.

**What.** `scripts/selection_arms.py` takes the weekly captures, the eligible names and the returns of the paper ledger, and chooses from the same names in four ways:

| Arm | Quality | Names a sector |
|---|---|---|
| B0 | as today | no limit |
| B1 | as today | two at most |
| B2 | among peers | no limit |
| B3 | among peers | two at most |
| B4 (diagnostic) | among peers | two at most, and the risk line applied within each sector |

**Rules**
- **The live rule** is applied anew to every archived row. From 8 Dec on, when its present lines were in force, it must give the page's own labels name by name, or the run stops. On the 14 daily captures of 8 to 21 Dec it gave 238 of 238, none extra.
- **Marks.** Today's quality marks are handed out again in the order of a name's place among its peers. The marks and their spread stay the same, only their owners change. Peers come from score v6's own code and frozen protocol.
- **Score.** The page's own score moves by exactly what the quality part weighs in it, missing parts and penalty included. A name whose score does not come back within 0.02 leaves the common pool; so far there is none. The pool also needs today's quality mark, a peer mark and a known sector; who is left out is counted by reason.
- **Books.** Nine names at most, 10 % each, the rest in cash at 0 %. B0 to B3 hold the same number, fixed before the open and without the score floor. The arms with the live floor, and today's label unchanged, are read beside them.
- **Cohorts.** One a week, each on its own, from the open after the formation to the open four formations later, 0.30 % a side. The mean four-week return is reported, never compounded.
- **No return.** A verified halt at the entry is no purchase, and its tenth stays in cash. Any other place without a return is kept, counted as unresolved, and takes the mean of its sector.
- **Parts.** Allocation, selection, interaction, cash and costs against the equal-weighted eligible names. They must add up, or the run stops.
- **The same rows or none.** The script holds the digests of every archived row of the eight past weeks, and of the issuer map, as the first reading had them. A week whose rows are not the same, or that the paper ledger flags as changed, missing or rewritten, is lost and is named with its reason; so is a week that the ledger recorded without its eligible names (`not_frozen`). A later week waits until its digest is fixed.
- **Rows that disagree.** Two different rows of one name leave it eligible, but it is neither ranked nor drawn, for any book, whichever row came first. Its label is still checked: every row must have it, as in the ledger. So far there is none.
- **Exact ties.** A percentile is a whole number of 1 / 2n and is kept as that fraction. Two names with the same mean of two percentiles share their marks; floats told some of them apart.
- **Unknown industry or sector.** Such names never form a peer group with each other. Issuer numbers have score v6's one form (00123 is 123). Every book takes one class an issuer, today's label too.

**Two definitions of quality.** The archive's pages hold no return on assets, so the past weeks use a proxy from the page's own fields. The confirmation will use score v6's definition from its daily capture. The two are never pooled. The issuer numbers are those of score v6's capture of 18 Dec, for every past week: a retrospective map, so the result is called a reconstruction, and the share of names with a number is given for each week.

**How it is read.** This version measures the past weeks: a description of a few overlapping cohorts, partly seen before. The confirmation is the first 52 scheduled weeks from 31 Dec 2026, with one decision at the end. It passes only with all 52 records: a missing week gets no value and makes the reading inconclusive. It needs lists that were recorded before each entry open; the recorder comes with the next version, behind a switch of the owner's.

**Also.** `paper_recommendations` 1.4.1 has `read_weeks()`: the ledger's weeks of a span as it fixed them, never written. Only when they are asked for does it read the eligible names' returns, the names that a verified halt kept from being bought, and SPY. `--counts` asks for no price at all. What the ledger reports and records is unchanged.

**The past weeks, first reading (22 Dec, after ChatGPT approved registry 1.1.0).** Four cohorts have closed: 30 Oct, 6, 13 and 20 Nov. Net return after four weeks, nine names at 10 % each:

| Formation | B0 | B1 | B2 | B3 | B4 | Eligible names | SPY | Names with a return |
|---|---|---|---|---|---|---|---|---|
| 30 Oct | -0.72 % | -2.82 % | -0.05 % | -0.02 % | -2.52 % | -4.67 % | -3.64 % | 97 % |
| 6 Nov | -2.27 % | +2.22 % | -1.03 % | +0.76 % | +0.50 % | -2.49 % | -2.30 % | 96 % |
| 13 Nov | -9.53 % | -4.12 % | -4.65 % | -3.19 % | -0.76 % | -5.38 % | -5.62 % | 96 % |
| 20 Nov | -2.97 % | +2.64 % | -0.39 % | +0.94 % | +3.31 % | +1.05 % | +1.30 % | 16 % |
| Mean | -3.87 % | -0.52 % | -1.53 % | -0.38 % | +0.13 % | -2.87 % | -2.57 % | |

- B3 less B0: +3.50 points on average, above zero in four of four weeks. With the live floor and their own exposure: +2.88 points.
- By parts, B3 less B0 is +2.21 points of allocation (fewer financials: 8 of 36 places against 23), +0.47 of selection within sectors, +0.84 of interaction and -0.02 of costs. So most of it came from the sectors.
- B1 and B2 overlap: together they gave 2.20 points less than the sum of the two.
- 20 Nov is provisional. Its exit day, 21 Dec, is in the deep set only, for 571 of 3,622 names; 3 places of B0 and 4 of B3 have no return yet and stand at their sector's mean.
- Four overlapping weeks of one market period in which financials fell, and that was known when the sector limit was designed. No interval is given, and nothing follows from it for the live rule.
- Without 20 Nov (three cohorts with a return for 96 % of the names or more): B0 -4.17 %, B1 -1.57 %, B2 -1.91 %, B3 -0.82 %, B4 -0.93 %; B3 less B0 +3.36 points. B4 is no longer ahead of B3.
- Of the places with a return, those that lost 10 % or more: B0 10 of 33, B1 6 of 35, B2 5 of 32, B3 4 of 32, B4 2 of 31. A return that was filled in is counted neither as a loss nor as a gain. No place was kept from being bought by a halt.
- The means were worked out a second time by separate code, from the same rows: all sixteen figures of B0 to B3 agree.

**ChatGPT's review of def2ff29 (HOLD, accepted).** The registry and the figures stood. Corrected before this change was opened: a frozen week could be ranked from rewritten rows; two rows of one name gave the figures of whichever came first; names without an industry were peers of each other; issuer numbers were compared as text; `--counts` ran the whole ledger; the tolerance of 0.02 failed at its edge; filled-in returns counted as losses. None of the figures above changed.

**And of 3382bc12 (HOLD, accepted).** Equal means of two percentiles were told apart by floating-point rounding, which changed a book in 3 of 100 invented weeks; a name whose rows disagree was left out of the label check, and today's book could still buy it; a week recorded without its names looked open for ever; an industry of spaces counted as one. With exact ties every figure above is the same.

The counts in "Why" were made on the Saturday captures of those weeks; the ledger reads the last one before the Monday open.

**What it is not.** No live rule, page or order changes from it. B3 against B0 tells whether the choice among names is better at the same exposure; it does not tell whether the live buying rule with its floor would be.

**Workflow.** Selection Arms, Tuesday 11:17 UTC, read only. Kill switch `TFB_SELECTION_ARMS=off`.

**Tests.** `tests/test_selection_arms.py`: 48, offline, with invented names.
