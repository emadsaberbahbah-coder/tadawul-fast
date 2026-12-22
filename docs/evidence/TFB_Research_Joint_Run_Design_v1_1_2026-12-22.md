# The joint run of the stock rules: design v1.1 (22 Dec 2026)

Step 4 of the registry's staging section (`config/research_registry_v1_0_4.json`). This document fixes how the frozen rules are computed. It changes no rule, route, threshold or statistic. No return is computed before it is reviewed and its check report is accepted.

Version 1.1 carries ChatGPT's rulings of 22 Dec 2026 on version 1 (`0447937f`): J2, J3, J5, J8, J10 and J12 changed, J1, J4, J6, J7, J9, J11 and J13 accepted, two requirements added (section 8).

## 1. The question

Would any of the seven Return rules (A2, A4, B1, B2, B3, B5, B6) have chosen holdings that beat their comparator after costs, by more than luck explains, from January 2005 to November 2026? B4 is judged by the Protection gate, B7 is the control and cannot pass.

This is the first test of selection the project holds with enough history: 263 months, delisted companies included. The owner's later records are weeks long.

## 2. Two stages, as for track A

| Stage | What it does | What it may print |
|---|---|---|
| check | Binds the inputs, verifies them, counts, runs the known-answer tests, writes a dated report with digests | Counts and digests. No return, rank or name |
| run | Refuses unless an accepted report hashes to the acceptance file and every digest is unchanged; reserves; computes once; writes all rows in one load; reads them back | The registry's figures per rule and comparator. Never a symbol |

The reservation, the completion row and the refusals are track A's code (`run_state`, `verify_accepted`), reused with their own tables: `research_joint_checks`, `research_joint_reservations`, `research_joint_results`.

## 3. Conventions to freeze

| Id | Convention |
|---|---|
| J1 Inputs | The newest **complete** `research_volume_runs` row and everything it binds: the identity run, the reconcile publication, the names list, the accepted fetches, the calendar. Every underlying digest, its clearance and the absence of drift are verified. Every read is at one snapshot instant. A changed digest between check and run refuses the run |
| J2 Eligibility | Read from `research_eligibility`, never recomputed. The official run is **blocked before its reservation** if any of the 526 formation and universe rows (263 x 2) is not clear: an unresolved contender has no reliable rank. The duplicate convention allows sensitivity counts only |
| J3 Prices | Identity owns the security. On a session its return price is the adjusted close of the canonical (or sole) code where that has a valid observation, else of a verified combined duplicate, multiplied by the published bridge once. Linked codes without a verified bridge stay one security with separate price histories: they are not spliced, and the missing-bar lifecycle applies |
| J4 Holdings | A book holds **units**. A value is units times the last valid price times the scenario's mark. Units are kept while an exit is provisional, so a holding marked at zero is restored by its own later bar, exactly as the lifecycle says. Track A's `rebalance()` drops zero-valued positions, so it is not used for stock books: identity and units of a provisional holding are kept apart from its value |
| J5 Exit clock | Counted in SPY sessions since the last valid observation. 1 to 9: last price, locked. 10: the scenario's mark, provisional. 63 without a bar: final at the next scheduled trade, if the gap is still 63 sessions or more at that trade; its cash is available there. A valid observation before that trade restores the holding. End of data: stays at its mark. A documented trading suspension or a verified feed outage never creates exit cash: the holding stays locked and is reported apart. A documented consideration replaces the mark on its effective date and is cash on its payment date. A later bar restores a provisional holding |
| J6 Venue for D1 | Two sources, in this order, frozen and hashed by security and exit date before any return: (1) the last primary exchange established by a dated exchange notice or an SEC filing (a Form 25 names the exchange and the class; it is used only when it matches the security); (2) `research_symbols.exchange` of the bound names list, through the canonical or sole code. NYSE, NYSE MKT, NYSE AMERICAN and AMEX: 30 %. NASDAQ: 55 %. Other or unknown: 55 %, flagged. The same mapping serves every rule and comparator. At this version source 1 may be empty; the report says how many exits each source decided |
| J7 Locked at a rebalance | The registry's execution section and C1: targets apply to total wealth less locked holdings at their marks, divided by the original number selected. A selected name that is locked stays as it is, and its share of the available wealth stays in bills. No replacement, no redistribution. Known answer: wealth 100, locked 10, 30 selected: locked name selected, 10 locked, 87 in the others, 3 in bills; locked name not selected, 10, 90, 0 |
| J8 Exact ranks | float64 with a certified bound on each value's rounding error; wherever two intervals overlap, exact fractions decide, ties included. Ties: the higher median dollar volume (the published exact fraction), then the code. B6: exact integer counts; its ties go to the higher B1 score first |
| J9 Comparator | EW_UNIVERSE holds every eligible member of the same universe and formation, with the same exits, costs and lifecycle. It is computed by the same book code |
| J10 The settings | Base: WIDE, D1, 0.003 a side. The registered seven alternatives: WIDE under D0, D2 and ADVERSE; MAIN under D0, D1, D2 and ADVERSE. Vetoes in the base case: 0.006 a side and the two neighbours of each rule. Nothing else |
| J11 Statistics | One matrix of seven monthly excess columns. Newey-West t with 4 lags. Stationary bootstrap: 49,999 draws, mean block 6, PCG64, seed 20261216; the same blocks for all seven columns and in every alternative. Fund rules have no alternative that can veto them |
| J12 Fund rules | A2 from track A's code. A4 is built here: for the month after the formation, the mean of **all** earlier complete observations of that calendar month of each sector fund, at least five; the three highest. The fund check is extended to every historical month end these observations read. A2 and A4 each have their own EW_SECTORS comparator, of the funds eligible for that rule on that date. A2's figures are published here for the first time, with A6 against A2 |
| J13 Duplicates | A security quarantined by the duplicate screen is not eligible (as published). A held one stays in its book on its own bars: quarantine releases no cash, makes no exit and does not reset the exit clock |
| J14 Final exits | A final exit becomes cash without a trading cost: nothing is traded. Trade costs are C1's |
| J15 The draws | One matrix of uniforms, then one of start months, for all draws, from one PCG64 generator. A month opens a block when it is the first or its uniform is under 1/6; blocks wrap. The 49,999 x 263 index (little-endian int32, C order) has SHA-256 `dbb85c269a489c24ea99cb8bd301a72db71af414f9497fcfc77871b7de620c80`, computed independently by ChatGPT (numpy 2.3.5) and here (numpy 1.26.4). The one matrix is used in every alternative |
| J16 Order of decision | A ranking is decided on float64 values with certified error bounds; overlapping intervals are resolved with exact fractions of the stored decimals, and of the bridge ratio where a price crosses codes |
| J17 B6's valid days | The sessions of its window with a valid observation. A price carried over a session is neither up, down nor valid |

## 4. What could mislead, and what is done about it

| Risk | Guard |
|---|---|
| A name enters because of what happened later | Signals read sessions up to the formation close only. Known-answer test: changing any later bar changes no rank |
| Dead companies are missing | The names list holds 33,461 delisted codes; the reconciliation counts those without bars, by tier. The count is printed beside the result |
| An unresolved delisting is valued too kindly | D1 is the base case, D2 and ADVERSE can withhold a pass |
| Many rules, one lucky | The joint bootstrap over seven columns, and t of 2.7 |
| Trying again until it passes | One reservation; a result is never replaced |
| 2005 to 2026 is known history | A pass leads to a forward check on paper, never to a purchase |

## 5. Size and speed

About 1,500 members a formation, 263 formations, two universes. The prices needed are read from BigQuery as one compact text a security (sessions and prices), in pages, into arrays. The books are vectors of units. Expected: under 200 MB read by the runner and minutes of arithmetic. If a check run shows more, the reading changes, not the rules.

## 6. Tests before any real data

1. Known answers on synthetic markets: each rule's picks, ties, neighbours, a month with fewer than 30 eligible names.
2. The lifecycle: 9 sessions, 10 sessions, a return on session 11 and on session 62, final at 63, end of data at every stage; a zero mark restored (D2).
3. Money is conserved: cash plus marks equals wealth at every close; costs only on what traded.
4. A locked holding that is selected again, and one that is not.
5. A change of code with and without a bridge.
6. Look-ahead: later bars, later splits and later identity episodes change no earlier rank.
7. In an exchangeable synthetic market a book of 30 random names has the comparator's expected month (arithmetic monthly returns, tolerance fixed at four standard errors over 400 books). Apart from it, a known turnover pays exactly the known commission.
8. The bootstrap against a published reference series, and the adjusted p under a true null.
9. Stage rules: refusal on every digest, the single reservation, the read-back.

## 7. What is built

`scripts/research_joint.py` 0.1.0 holds the arithmetic only (signals, books, statistics, the Return gate), tested on synthetic markets in `tests/test_research_joint.py`: each signal against an exact reading, each book against an independent day-by-day reading written from the registry's text. It has no command line and reads no archive.

## 8. Required before measurement

1. `run_state` and `verify_accepted` are track A's own. They are generalized for the joint result set and its additional digests, with their own tests.
2. Test 7 above replaces the unconditional random-book expectation of version 1.
3. The adverse comparison is computed as two books (the rule under D2, its comparator under D0).
4. Haircuts by security **and exit date**: a security can leave twice, from different venues.
5. Suspensions, outages and documented considerations are implemented, or an affected input is refused before the reservation.
6. The input checks count the 253 valid observations of every eligible name. The signal functions check only that the history exists.
7. Gate boundaries follow C6 everywhere (differences rounded to 12 decimals; an equality never passes a strict condition).
8. Measurement stays sealed until this design and the check report are accepted.

## 9. Order

Reconcile, identity and volume publish first (scheduled daily; blocked since 18 Dec by one reserved word, fixed in reconcile 1.0.1). The engine is built and reviewed meanwhile. Then the check, its acceptance, and the one run.
