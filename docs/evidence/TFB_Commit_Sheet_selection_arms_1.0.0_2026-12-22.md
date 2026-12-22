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

**Two definitions of quality.** The archive's pages hold no return on assets, so the past weeks use a proxy from the page's own fields. The confirmation will use score v6's definition from its daily capture. The two are never pooled. The issuer numbers are those of score v6's capture of 18 Dec, for every past week: a retrospective map, so the result is called a reconstruction, and the share of names with a number is given for each week.

**How it is read.** This version measures the past weeks: a description of a few overlapping cohorts, partly seen before. The confirmation is the first 52 scheduled weeks from 31 Dec 2026, with one decision at the end. It passes only with all 52 records: a missing week gets no value and makes the reading inconclusive. It needs lists that were recorded before each entry open; the recorder comes with the next version, behind a switch of the owner's.

**Also.** `paper_recommendations` 1.4.1 hands its caller the weeks, the eligible names' returns, the names that a verified halt kept from being bought, and the reading of SPY. What it reports and records is unchanged.

**What it is not.** No live rule, page or order changes from it. B3 against B0 tells whether the choice among names is better at the same exposure; it does not tell whether the live buying rule with its floor would be.

**Workflow.** Selection Arms, Tuesday 11:17 UTC, read only. Kill switch `TFB_SELECTION_ARMS=off`.

**Tests.** `tests/test_selection_arms.py`: 30, offline, with invented names.
