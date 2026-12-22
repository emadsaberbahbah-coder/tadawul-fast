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

## 4. First proposal, rejected

Two memberships at the endpoints (every uncertain name at its upper bound, or at its lower bound) and a pass under both. ChatGPT, 22 Dec 2026, on `8bc81608`: a mixed case can hold a name that neither endpoint holds (its example: two names at 100 or 104 and 99 or 102.96 around a certain 101). The endpoints do not bound the selection. Its replacement: best and worst ranks, so that a name is definitely in, definitely out or membership-sensitive; only the sensitive ones need evidence; identity quarantine stays apart; if material uncertainty remains, a **separate exploratory study** with an explicit proxy membership, which cannot qualify the original rules.

## 5. The count by best and worst rank

Best rank: a name at its upper bound against the others at their lower bounds. Worst rank: the reverse. Uncertain events: every review-class event, and every split-like event that the close does not confirm within three sessions and 2 %. Each is applied or not. One seat for each exact duplicate component. Averages a formation, tiers 1 and 2, 1,500 seats.

| Year | Definitely in | Sensitive | by a review event | by an unconfirmed split | only through the others | Fewest to most sensitive |
|---|---|---|---|---|---|---|
| 2005 | 1,417 | 168 | 24 | 68 | 76 | 148 to 184 |
| 2008 | 1,428 | 146 | 27 | 52 | 68 | 109 to 170 |
| 2012 | 1,452 | 97 | 23 | 31 | 43 | 87 to 112 |
| 2016 | 1,458 | 84 | 17 | 28 | 39 | 76 to 97 |
| 2020 | 1,477 | 47 | 9 | 17 | 22 | 34 to 59 |
| 2023 | 1,496 | 9 | 3 | 3 | 3 | 4 to 16 |
| 2026 | 1,498 | 5 | 3 | 1 | 2 | 0 to 8 |

94 % to 99.9 % of the seats are certain **under the assumption that a confirmed split was applied to the volume**. Section 6 shows that this assumption fails for delisted codes.

## 6. A confirmed split is not a confirmed volume adjustment

Splits of 1.9 to 1 and more (either way), codes over 0.5 M USD a day, 40 sessions before and after, the close confirming the ratio. "Continuous": the change of ln(volume) is nearer 0. "Jumps": nearer ln(ratio), so the stored volume was not adjusted.

| Listing today | Kind | Events | Continuous | Jumps by the ratio |
|---|---|---|---|---|
| Active | forward | 1,017 | 902 (89 %) | 115 |
| Active | reverse | 127 | 103 (81 %) | 24 |
| Delisted | forward | 392 | 239 (61 %) | 153 |
| Delisted | reverse | 242 | 79 (33 %) | 163 |

The provider adjusted the volume of active codes and left many delisted codes as they traded. `research_volume` 1.1.0 divides by every confirmed split, so for a delisted name with an unadjusted 1 for 10 reverse split its earlier dollar volume is ten times too high, and such a name would be called resolved. The official membership would then be wrong for the names that later failed, in the direction that puts them in. This must be corrected before any stock result is used, whichever study runs.

## 7. What independent evidence could settle

The archive has one vendor. As-traded volume for delisted codes back to 2004 is not available to the project. Fetches across a future adjustment say nothing about past ones. The sensitive names of 2005 to 2015 will stay sensitive, so the original J2 stays blocked.

## 8. Study X: a separate exploratory study

| Id | Convention |
|---|---|
| X1 Status | Its own file, `config/research_exploratory_v1.json`, dated and hash-pinned before any stock return is computed. It cannot qualify a rule under registry 1.0.4 and cannot support a purchase. Its only possible outcome: at most two rules enter a forward paper trial with its own gate and dates. Registry 1.0.4 and the duplicates file stay as they are, byte for byte. Once study X has run, the 1.0.4 joint run on the same history is closed: it would not be a fresh look |
| X2 Event states | For a ratio of 1.9 and more, with 40 valid sessions on both sides: y is the change of ln(median volume), x is ln(ratio). y/x at or under 0.25: applied. At or over 0.75: not applied. Between, or without the sessions, or a smaller ratio: uncertain, with the default "applied" for a split-like event that the close confirms and "not applied" for the rest |
| X3 Proxy liquidity | The registry's median of 63 daily dollar volumes, with the shares as stored divided by the product of the later events whose state is "applied" |
| X4 Duplicates | An exact duplicate component of the frozen screen takes one seat: the code with the most valid observations up to the formation, then the first by code. Nothing after the formation is read. It is a seat rule, not a statement of identity |
| X5 Membership draws | Besides the proxy membership, 40 seeded mixed memberships: each uncertain event takes one of its two states with probability one half, once for all sessions and formations; each duplicate component is kept once or left out with probability one half. Rule and comparator are recomputed on each |
| X6 A rule qualifies for the paper trial | It passes the unchanged Return gate (joint bootstrap, seven alternatives, vetoes) on the proxy membership, and its mean monthly excess after costs is positive with a t of at least 2.0 in at least 38 of the 40 draws |
| X7 The rest | J1 and J3 to J17, the books, costs, delisting scenarios, statistics, one reservation and one run are those of the joint design. The report publishes, for all 526 rows and before the reservation, the names definitely in, definitely out and sensitive |

The draws answer the counterexample: they are mixed cases, not endpoints. The number that qualifies is what the owner needs: which rule, if any, is worth a forward test.
