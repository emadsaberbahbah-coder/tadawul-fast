# Commit sheet - the research registry v1.0.0

Date: 2026-12-16. Request: the owner, 16 Dec 2026 08:51 Riyadh: no new purchase with real money until the system has shown that it can choose, and research is to be widened.

## What this adds

| File | What it is |
|---|---|
| `config/research_registry_v1.json` | Thirteen fixed research rules, their comparators, the gate, the exit treatment and the joint test. |
| `tests/test_research_registry.py` | 9 tests. One pins the file's SHA-256, so the registry cannot change without the test changing with it. |
| `.github/workflows/ci.yml` 1.1.169 | Runs the new test file. |

A config file and its test. No script reads the registry yet. Nothing live depends on it.

## Why now

The registry is frozen before the data exist. On 16 Dec 2026 at 08:46 UTC the archive held no research table and no research row, and the collector's workflow had never run. No return has been computed. The commit that adds the file is its timestamp.

SHA-256 of the file: `94eb2e94e0b8ea2d4f7905f01dad344143bf903a544f1a6578b78c214a041d4a`.

## What the registry fixes

- Thirteen rules, each one definition: A1 to A6 on funds, B1 to B7 on stocks.
- One route a rule, which cannot change: seven Return, five Protection, one control (B7) that cannot pass.
- Calendar: January 2005 to November 2026, 263 months, split 132 and 131. Signal at the month's last close, trade at the next session's close.
- Costs: 0.30% of the notional traded a side; 0.60% as the stress.
- Cash: the Treasury's 4-week bill yield, divided by 1200.
- Return gate: t of 2.7 or more (Newey-West, 4 lags, one-sided) and an adjusted p of 0.05 or less from a stationary bootstrap across the seven Return rules (49,999 draws, blocks averaging 6 months, PCG64 seed 20261216); ahead of the comparator in each half; ahead of SPY over the whole period; above bills.
- Protection gate, registered policy thresholds against SPY: growth within 1.00 point; largest daily fall no more than 60% of SPY's; a strictly higher return in at least 4 of SPY's 5 lowest full years; above bills.
- Vetoes that can only reject: the cost stress, the two neighbouring settings, the exit scenarios.

## Reviews

Two independent reviews by ChatGPT on 16 Dec 2026.

| Review | Outcome |
|---|---|
| The programme | Four material corrections, all accepted: one series a rule, one route a rule, an explicit delisting treatment, the forward weeks as an operational check. |
| The registry draft | Routes, statistics and the forward check confirmed. The delisting treatment was objected to: the exemption for names that end near their high overlaps with what rule B3 selects. It is removed. |

Exits as frozen: unresolved exits are valued the same way in every book within a scenario. D0 is the last close, D1 (the base case) is the last close less 30% for NYSE and AMEX names and 55% for NASDAQ names, D2 is zero. An adverse comparison values the rule's unresolved holdings at zero and the comparator's at the last close; it can only withhold a pass. A base pass that depends on how an unresolved exit is valued is recorded as inconclusive.

## What it cannot do

The provider gives the last price of a delisted name and nothing else. No exit is resolved at the freeze. A stock rule that passes its base case is therefore likely to be inconclusive until its exits are resolved from primary documents.

## Rollback

Revert the commit. Nothing reads the file.
