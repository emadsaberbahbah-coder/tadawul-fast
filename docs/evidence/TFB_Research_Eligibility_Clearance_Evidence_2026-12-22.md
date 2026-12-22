# Why no formation can be clear, and a bounded membership (22 Dec 2026)

Read before any return: prices and volumes only, read-only queries on the archive of 16 Dec 2026. No return, rank of a rule or name is shown. Counts are averages a formation; they come from an approximation that is stated below.

## 1. The finding

Design J2 blocks the joint run unless all 526 formation and universe rows are clear. A formation is clear only without a contender (`research_volume.decide_formation`). Two frozen rules make contenders that nothing in the archive can remove:

1. Every event of class `review` (a ratio whose smaller term is over 10, such as 104/100 or 1281/1000) leaves **every session before it** unresolved. The archive holds 4,411 such events on 2,536 codes, of 36,942 events. 2,879 of them change the share count or price by under 10 %.
2. Both sides of an exact duplicate pair are quarantined (treatment A). 31,111 of the 51,007 listed codes have no ISIN, so the identity step cannot join most of them.

| Year | Candidates | Unresolved by a later review event | of them, stored median in the top 1,500 | of them, interval crosses the cutoff | Duplicate names | in the top 1,500 |
|---|---|---|---|---|---|---|
| 2005 | 5,006 | 342 | 157 | 39 | 82 | 15 |
| 2008 | 4,698 | 346 | 178 | 44 | 89 | 28 |
| 2013 | 4,986 | 360 | 164 | 49 | 161 | 34 |
| 2018 | 5,295 | 227 | 94 | 25 | 101 | 17 |
| 2022 | 5,362 | 131 | 54 | 20 | 93 | 10 |
| 2026 | 4,672 | 24 | 11 | 5 | 11 | 1 |

No year averages under 23 unresolved names a formation. All 263 formations are blocked, for good: no later fetch changes it. The joint run could never start.

Approximation: codes with one ISIN are one security when their window is identical; the price check of split-like events is not applied (it can only add contenders); tiers 1 and 2 together; the interval is two-sided, so its count is an upper bound.

## 2. Leaving the unresolved names out is not neutral

Whether a name is unresolved in 2008 depends on whether it has a spin-off or a stock dividend **later**. Those are names that lived and were large. Excluding them would choose the 2008 universe with later knowledge.

## 3. The uncertainty is narrow

Around the event the stored volume is continuous, also where the ratio is large (median of 40 sessions after against 40 before, codes over 1 M USD a day):

| Class and ratio | Events | Median ln(ratio) | Median change of ln(stored volume) |
|---|---|---|---|
| review, 1.5 to 3 | 91 | 0.66 | 0.05 |
| review, over 3 | 48 | 1.13 | -0.12 |
| split-like, 1.5 to 3 | 1,311 | 0.69 | -0.02 |

For a spin-off the shares do not change, so continuity means the ratio was not applied to the volume. For a real split it means that it was. Which of the two an event is stays open, and that is the whole uncertainty: the shares traded were `v / S` or `v / (S x r)`, nothing else.

## 4. Proposal

| Id | Rule |
|---|---|
| E1 | A security's daily dollar volume has a lower and an upper bound: over the review events after the session, each one applied or not, the smallest and the largest product. The window's median is taken at each bound, exactly, as now. A name whose sessions cannot be bounded (no complete split list, an ambiguous event day, an unconfirmed split-like event) has the bounds 0 and unlimited |
| E2 | Two memberships are published for each formation and universe. HIGH: every uncertain name at its upper bound, each duplicate component once, by its alphabetically first canonical code (sensitivity B). LOW: every uncertain name at its lower bound, every duplicate component left out (treatment A). A resolved name has one value in both |
| E3 | A formation is `bounded` when both memberships exist and hold 1,500 names or every eligible name. J2 asks for `bounded`, not for `clear`. `clear` keeps its meaning and is still reported |
| E4 | Every figure of the joint run is computed on HIGH. LOW is one more alternative (WIDE, D1, 0.003 a side) that can withhold a pass and never grant one. The seven registered alternatives and the vetoes stay |
| E5 | Both memberships use only bars up to the formation. The ratios are later knowledge about the **stored numbers**, not about the company; E2 keeps every such name in at least one membership, so they decide no entry alone |

It adds one condition to the gate and removes none. No threshold, rule, cost or statistic changes.
