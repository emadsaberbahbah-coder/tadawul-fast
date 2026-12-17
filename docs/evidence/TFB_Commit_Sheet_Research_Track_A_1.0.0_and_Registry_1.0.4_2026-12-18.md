# Commit sheet: research track A 1.0.0 and registry 1.0.4, 18 Dec 2026

## Why

The owner asked on 18 Dec 2026 at 00:58 Riyadh for a shorter path to a live system with a real, positive return.

The research registry (1.0.3) runs thirteen frozen rules once on 2005–2026. Its seven Return rules share one bootstrap, so they wait for the stock history to be reconciled, and identity is still open.

The four fund Protection rules of track A are A1, A3, A5 and A6:
- They are not in that bootstrap.
- They need only the fund bars, which are archived (58 funds, every bar a valid observation), and the Treasury bill series, which research_reference collects from 18 Dec.

Running them first starts their eight-week forward check weeks earlier. It changes nothing about what is tested.

## ChatGPT's rulings (18 Dec 2026)

1. P2 approved with one amendment:
   - 1.0.3 stays byte-for-byte, because its bytes are pinned by `config/research_identity_v1.json` and score v6 protocol 1.0.2.
   - 1.0.4 is its dated successor in its own file and records 1.0.3's SHA-256.
   - Tests prove that only the order of the runs and the amendment record changed.
   - The engine verifies both hashes and records them in every result.
   - No registered return is measured before the fund, bill and shared implementation checks are published.
   - A6 may use A2's rankings and holdings; A2's standalone performance stays withheld until the joint run.
2. P1 approved: weekly formation on the last US session of the week, entry at the next scheduled open, a four-week hold, no duplicate positions and no reset of the holding clock. This is a separate build.
3. P3 accepted: no live scoring change from six weeks of evidence. The page wording is "Selection skill unproven. Historical and forward validation in progress."
4. P4 withheld until its denominators and lifecycle records are verified.
5. The suspension of new real-money purchases is unchanged.

## What is new

**`config/research_registry_v1_0_4.json`**, registry 1.0.4.

What changed against 1.0.3:
- `version`, `amended_on`, `status`, `authority`;
- `amendments`, with a new 1.0.4 entry: before the first return, replaces SHA-256 6060fecc…;
- the first sentence of `before_the_run`: the stock reconciliation now precedes any return of a stock rule and the joint run;
- the new `staging` section.

What the staging section holds:
- the four Protection rules first;
- A2 and A4 sealed;
- four steps in order;
- five implementation conventions, C1–C5:

  | # | Convention |
  |---|---|
  | C1 | Pro-rata cost |
  | C2 | Month-end look-back before Dec 2004 |
  | C3 | Geometric daily bill accrual |
  | C4 | Compound annual growth over 263 months |
  | C5 | Ordinal ranks |

Every other section is equal to 1.0.3.

SHA-256: `45e8050d3751eee2a49e2b7945f3a331c1a0cdaa61195d763e7a88e030e2bb2c`.

**`config/research_track_a_acceptance_v1.json`**: step 2. `accepted` is null until a reviewed check report's SHA-256 is written by a dated commit.

**`scripts/research_track_a.py`** 1.0.0. It pins both registry hashes and stops on any other bytes or on any change outside the allowed sections.
- `check` reads the twenty track A funds (latest ok fetch) and the Treasury and provider 4-week yields (latest ok fetch per year). It reports, without computing any return:
  - per fund: rows, valid observations, duplicates, dates outside SPY's calendar, gaps (a run of 10 or more blocks), daily moves above 20% and adjustment steps above 15%;
  - the bills: the quote for every month end a rule reads, from Dec 2003 to Oct 2026 (275), with the provider cross-check, listing any difference above one basis point;
  - the implementation tests;
  - the data digests.
- `run` refuses unless all of these hold:
  - the acceptance file names a published passing report under 1.0.4;
  - today's data have that report's digests;
  - no result exists for 1.0.4.

  It then computes A1, A3, A5 and A6 with their neighbours and the cost stress, plus SPY, bills and EW_ASSETS, and applies the Protection gate and the vetoes. It writes one row a rule with both registry hashes. No figure of A2 alone is printed or stored, and A4 is not run.

**`.github/workflows/research_track_a.yml`** runs twice a day from 18 Dec to 15 Jan:
1. the tests;
2. the check;
3. the run, only once an acceptance exists.

## Tests

`tests/test_research_track_a.py` has 16 tests with known answers on synthetic series:
- the calendar, the bills and the C3 accrual;
- the period;
- A1, A3 (including the bill-proxy boundary), A5, and A2 inside A6;
- costs, the SPY comparator, unfilled purchases and locked sales;
- the figures;
- the gate and the verdict precedence;
- the fund and bill checks;
- the 1.0.4 file against 1.0.3, including tampering;
- a whole synthetic run that contains no A2 or A4 figure;
- `main()`;
- the workflow, the pin and the CI list.

Results:
- Mutation testing: 20 of 20 mutations caught. The first pass caught 18 of 19; a boundary test was added for the one that survived.
- With the research suites (registry, identity, v6 protocol, portfolio evidence, reconcile, reference): 314 passed.

## What stays unchanged

- `config/research_registry_v1.json` 1.0.3, byte-for-byte.
- The identity config and the v6 protocol pins.
- Every live page, gate, decision and order.

## Rollback

Set the repository Variable `TFB_RESEARCH_TRACK_A=off`. The script then reads nothing. Its tables are append-only research tables, and nothing live reads them.
