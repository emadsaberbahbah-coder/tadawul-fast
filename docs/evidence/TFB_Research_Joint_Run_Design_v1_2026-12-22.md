# The joint run of the stock rules: design v1 (22 Dec 2026)

Step 4 of the registry's staging section (`config/research_registry_v1_0_4.json`). This document fixes how the frozen rules are computed. It changes no rule, route, threshold or statistic. No return is computed before it is reviewed and its check report is accepted.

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
| J1 Inputs | The newest **complete** `research_volume_runs` row and what it binds: the identity run, the reconcile publication, the names list, the accepted fetches, the calendar. Every read is at one snapshot instant. A changed digest between check and run refuses the run |
| J2 Eligibility | Read from `research_eligibility`, never recomputed. A formation that is not `clear` keeps its published members in the base case. A second membership, with every contender that could displace a member admitted in rank order, is an **alternative**: it can only withhold a pass |
| J3 Prices | A security's return price on a session is the adjusted close of the code its identity episode names for that session. A return across a change of code uses the bridge ratio the identity run published. Without a verified bridge the two codes are two securities |
| J4 Holdings | A book holds **units**. A value is units times the last valid price times the scenario's mark. Units are kept while an exit is provisional, so a holding marked at zero is restored by its own later bar, exactly as the lifecycle says. Track A's `rebalance()` drops zero-valued positions, so it is not used for stock books: identity and units of a provisional holding are kept apart from its value |
| J5 Exit clock | Counted in SPY sessions since the last valid observation. 1 to 9: last price, locked. 10: the scenario's mark, provisional. 63 without a bar: final at the next scheduled trade, cash at that trade. End of data: stays at its mark |
| J6 Venue for D1 | Two sources, in this order, frozen and hashed by security and exit date before any return: (1) the last primary exchange established by a dated exchange notice or an SEC filing (a Form 25 names the exchange and the class; it is used only when it matches the security); (2) `research_symbols.exchange` of the bound names list, through the canonical or sole code. NYSE, NYSE MKT, NYSE AMERICAN and AMEX: 30 %. NASDAQ: 55 %. Other or unknown: 55 %, flagged. The same mapping serves every rule and comparator. At this version source 1 may be empty; the report says how many exits each source decided |
| J7 Locked at a rebalance | The registry's execution section and C1: targets apply to total wealth less locked holdings at their marks, divided by the original number selected. A selected name that is locked stays as it is, and its share of the available wealth stays in bills. No replacement, no redistribution. Known answer: wealth 100, locked 10, 30 selected: locked name selected, 10 locked, 87 in the others, 3 in bills; locked name not selected, 10, 90, 0 |
| J8 Exact ranks | B1, B2, B3, B5, B7: exact fractions of the stored decimals. B6: exact integer counts. B4: the 252 returns and their variance in decimal arithmetic at 60 significant digits, compared after rounding to 40. Ties: the higher median dollar volume (the published exact fraction), then the code |
| J9 Comparator | EW_UNIVERSE holds every eligible member of the same universe and formation, with the same exits, costs and lifecycle. It is computed by the same book code |
| J10 The settings | Base: WIDE, D1, 0.003 a side. Alternatives: WIDE under D0, D2 and ADVERSE; MAIN under D0, D1, D2 and ADVERSE; the contender membership of J2 in both universes. Vetoes in the base case: 0.006 a side and the two neighbours of each rule |
| J11 Statistics | One matrix of seven monthly excess columns. Newey-West t with 4 lags. Stationary bootstrap: 49,999 draws, mean block 6, PCG64, seed 20261216; the same blocks in every alternative |
| J12 Fund rules | A2 and A4 from track A's code and the funds of the accepted track A report. A2's figures are published here for the first time, with A6 against A2 |
| J13 Duplicates | A security quarantined by the duplicate screen is not eligible (as published). A held one stays in its book on its own bars |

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
7. A book of 30 random eligible names has no mean excess over 200 seeds before costs, and loses its extra turnover after them (the engine itself has no edge).
8. The bootstrap against a published reference series, and the adjusted p under a true null.
9. Stage rules: refusal on every digest, the single reservation, the read-back.

## 7. Order

Reconcile, identity and volume publish first (scheduled daily; blocked since 18 Dec by one reserved word, fixed in reconcile 1.0.1). The engine is built and reviewed meanwhile. Then the check, its acceptance, and the one run.
