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

## 1.0.1: ChatGPT's review of the first candidate (head 1652fa6e)

ChatGPT ran eleven synthetic regression cases, kept as `tests/test_track_a_review_1286.py`. All eleven failed on 1652fa6e and all pass now. No historical return was computed.

| # | Finding | Correction |
|---|---|---|
| C1–C4 | C1, C2, C3 and C4 confirmed | C1 is clarified: only available positions and bills are scaled, locked holdings unchanged. C2: the check verifies every SPY look-back. C4: a sub-period uses its own month count |
| C5 | A six-month tie at the third slot picked the wrong sector | The six-month ranking orders equal returns by the higher 12-month return, then the code |
| R1 / C6 | A false pass: four mathematically equal worst years were counted as beaten, from differences of 2e-16 to 1e-15 | Every gate comparison uses the difference rounded to 12 decimal places, so equality never satisfies a strict inequality. Wealth keeps full precision; turnover and costs use `math.fsum` |
| R2 | The acceptance commit would break the tests | The tests use isolated acceptance files. The real file may be null or a well-formed SHA-256 |
| R3 | The check could pass unusable inputs: one bar, a missing last SPY session, a zero-volume SPY look-back, a NaN yield | It now blocks:<br>• fewer than 253 valid observations;<br>• any stored date outside SPY's calendar;<br>• a missing valid SPY observation anywhere a look-back reads (63 returns and 12 month ends before the first formation, to the end);<br>• fund rows that differ from their fetch receipt (rows, first and last date).<br>A non-finite yield stops the run |
| R4 | A run was reachable with an altered report body and a wrong predecessor SHA | The acceptance is bound to the report. These must all hold:<br>• exactly one stored report;<br>• its bytes hash to the accepted SHA-256;<br>• it is a pass;<br>• in both the report and its row, the 1.0.3 and 1.0.4 hashes, the fund, Treasury and provider digests (rows the period reads only, so a later quote does not change a reviewed vintage), and the script and test digests equal today's.<br>The downloadable file is the hashed bytes, exactly |
| R5 | A non-writing dispatch could measure repeatedly; a failed write left an artifact | A run without `--write` measures nothing, and the workflow's run step needs a record. The run proceeds in this order:<br>1. It is reserved before any measurement, and refused if any reservation or result exists.<br>2. A second reservation found after its own stops it.<br>3. The seven rows are written in one load and read back.<br>4. Only then are figures printed or saved.<br>An uncertain write exits 2, publishes nothing, and is reconciled, never recomputed |
| R6 | Reporting gaps | The report now includes:<br>• the holdings after each trade, beside the targets;<br>• the months in bills, from those holdings;<br>• the executed rebalances, apart from the scheduled ones;<br>• the valid-observation impact counts, per rule and EW_ASSETS;<br>• "SPY had no fall" in place of a ratio that cannot be formed |

The 1.0.4 candidate is updated to state C1–C6 and the binding in steps 1 and 3. Its new SHA-256 is `8efbda8653bec1772d4f279adf218f6a0ba7203556c25c0e140f7b3d2e061f7e`, and 1.0.3 is unchanged.

Tests:
- 19 of ours and ChatGPT's 11: 30 pass.
- 118 pass with the registry, identity and v6 protocol suites.
- 16 of 16 mutations of the new rules are caught.

## 1.0.2: ChatGPT's recheck of 3838f76e

ChatGPT's two new review suites, `tests/test_track_a_signal_review.py` and `tests/test_track_a_archive_review.py`, are kept byte-identical. They had 18 failing cases and 1 passing control; all pass now.

The first review suite's double now carries each fund's fetch receipt. ChatGPT asked for this: production receipt validation stays mandatory and the fixtures supply receipts. The suite's assertions are unchanged.

| Finding | Correction |
|---|---|
| Ten equal prices of 12.81 put A1 in SPY; two exact 10% returns picked the wrong third fund; a fund return exactly equal to the bill proxy went to bills | C7: signals compare exact values. Prices and yields are read as the decimal given, and returns, means, ranks and the A3 bill proxy are exact fractions |
| Floating noise at SPY's fifth-worst year could turn a fail into a pass | C6: the worst years are chosen on returns rounded to 12 decimals, the earlier year first on a tie |
| A flat book counted a 1.7e-16 rebalance as executed | A rebalance below 1e-12 of wealth is reported as not executed (reporting only) |
| The valid-observation report counted only targets | C8: it counts eligibility (formation × fund), targets, actual holdings (each book simulated under both definitions) and exits (0 for funds), per rule and EW_ASSETS. The counts are persisted in the seven rows |
| 253 observations could be reached with a later bar | Observations are counted through the end of the period only |
| One null receipt disabled the receipt check for every fund | Receipts are judged fund by fund. An absent, incomplete or inconsistent receipt blocks that fund. The production query always returns receipts |
| The review suites were not bound | The digest of the three review suites is bound in the report, the row and the current build |
| The run step lacked the tests' result; a log-text grep turned refusals into success | The run step receives `TFB_TRACK_A_TESTS`, and the grep is removed. Only a run already complete and verified is a no-op (exit 0). These are reported for reconciliation (exit 1) and never measured again:<br>• a reservation without results;<br>• a partial result;<br>• a contested reservation |
| A missing A6, corrupted figures, a wrong registry hash in the stored rows, and a late second reservation each passed | Publication now requires:<br>• SPY, BILLS, EW_ASSETS, A1, A3, A5 and A6 exactly once each;<br>• an exclusive reservation after measurement and after the write (a late reservation stops the run before any row is written);<br>• a field-by-field read-back of every stored row |

The 1.0.4 candidate now states C1–C8 and the binding. Its SHA-256 is `139aac70f12331101d959a74050469af4280cc3f5c4605d4a832a128c707de84 (1.0.3; earlier heads: cdbdc118...)`. 1.0.3 is unchanged. The acceptance stays null.

Tests:
- 50 Track A tests: ours 20, plus ChatGPT's 11, 11 and 8.
- 161 pass with the registry, identity, v6 protocol and portfolio evidence suites.
- The new rules' mutations are caught. Two survive only where a second check of the same rule also refuses (defence in depth); TA20 now pins the first of them.

## 1.0.3: ChatGPT's recheck of f7906a4a

ChatGPT's recheck added `tests/test_track_a_recheck_f7906a4a.py`. Nine of its eleven cases failed at f7906a4a. The suite is now in the repository as ChatGPT sent it and all eleven pass. It is bound with the other review suites (`REVIEW_TESTS`), run in CI, and run by the workflow's test step.

**Recovery integrity.**
- A verified publication ends with a completion record. It is a `complete` row in `research_track_a_reservations` that carries the SHA-256 of the seven stored result rows (`results_digest()`). It is written only after the seven rows read back field by field.
- Every later invocation recomputes that digest from the stored rows. It is a no-op (exit 0) only when the digest matches.
- Exit is non-zero, for reconciliation, in each of these cases:
  - a failed read-back, which leaves no completion record;
  - a missing completion record;
  - rows altered after success (`corrupted`).
- Nothing is ever measured again.
- A reservation must be the only one, counted by rows: the same token delivered twice is `contested`.
- The stored reservation is read back field by field before any measurement. Its accepted check-report SHA-256 must be the accepted one.

**Adjusted-price integrity.**
- An executable bar is one with a close and a volume above zero. If such a bar has no valid adjusted close, it fails its fund's check. The defect is reported as `executable_without_adjusted_close` and `adjustment_defects`.
- Such a bar can no longer pass as a gap and leave a rule holding bills.

**C7.**
- A5's 63-session returns, mean and annualised sample variance are exact fractions.
- The variance is compared with the squared 12% target before any square root. The exact boundary therefore gives a weight of 1.0.

**C3.**
- A bill quote whose monthly factor, 1 + yield / 1200, is not above zero fails the check (`nonpositive_monthly_factor`). `Period` and the A3 bill proxy also stop on it.
- Ordinary negative yields stay valid.

**C6.** The wording now matches the code: a rebalance at or below 1e-12 of wealth is not executed.

**Registry 1.0.4 candidate.** The candidate is re-hashed to `139aac70f12331101d959a74050469af4280cc3f5c4605d4a832a128c707de84`. Only the wording of C3, C6 and C7 changed. Registry 1.0.3 is unchanged. Acceptance stays null.

**Tests.** 61 pass:
- `tests/test_research_track_a.py`: 20, with TA19 and TA20's doubles now carrying the registry hash and `kind`;
- ChatGPT's four suites: 41.

## 1.0.4: ChatGPT's patch on c58b3c03

ChatGPT cleared #1286 to merge for the checks only, with acceptance null. Before any report is accepted, it asked for one more recovery correction, which it wrote and tested itself.

**The defect.** A completion record that carried a different accepted-report hash still read as complete.

**The fix.**
- The reservation, the completion record and the seven result rows must carry the same evidence: the token, the accepted report, the registry hash, the commit and the workflow run.
- The reservations table must hold exactly those two rows.
- The exclusivity check admits no row of any other kind.
- A retry from another workflow run or commit is still verified against the original evidence.

**Tests.**
- `tests/test_track_a_completion_c58.py` is in the repository as ChatGPT sent it. It is bound in `REVIEW_TESTS`, run in CI and run by the workflow.
- The suite covers epoch-style timestamps and a new workflow id, and a completion record for another report.
- All 63 Track A tests pass.

**Before acceptance.** Any check report published before this change cannot be accepted, because the code digests differ. The next scheduled check publishes a report under 1.0.4. Its exact hash is reviewed before the dated acceptance commit.
