# Commit sheet: research_identity 1.0.0 (step 3: which codes are one security)

Date: 17 Dec 2026. Branch `claude/research-identity`, based on main after #1273.

## What it is

Step 3 of the research programme. `scripts/research_identity.py` applies the frozen conventions of `config/research_identity_v1.json` 1.0.0 to every code pair inside an ISIN group, records every verdict with its evidence, and gives every list name an effective-dated episode of a security. Later steps read one row per security per session. It measures no return and ranks nothing. Nothing live reads it.

The conventions were agreed with ChatGPT on 17 Dec through rulings Q1 to Q7 and frozen before any measurement:

- **Q1:** member-level quarantine, with propagation.
- **Q2:** the tolerances are diagnostics only.
- **Q3:** the provider's symbol-change history is candidate evidence only.
- **Q4:** volume is used only when verified as traded or reconstructed.
- **Q5:** matching explicit class designations count as class evidence. No designation on either name is "unknown", which is not evidence.
- **Q6:** a link needs N ≥ 20 shared sessions, at least 99% agreement over the last min(60, N) and at least 90% over all N.
- **Q7:** four corrections before the freeze:
  - quarantine spreads from both endpoints of an unresolved conflict;
  - a verified adjustment bridge is needed before histories are combined;
  - every split fetch outcome is bound;
  - prior assignments and notices are bound, and the reconciliation must cover the exact accepted inputs.

## Files

| File | What |
|---|---|
| `config/research_identity_v1.json` | 1.0.0, the frozen conventions. The registry is pinned by SHA-256 (1.0.3, 6060fecc…). |
| `scripts/research_identity.py` | 1.0.0, new. |
| `.github/workflows/research_identity.yml` | Runs daily from 18 to 31 Dec at 06:37 UTC, 50 minutes after the reconciliation, and on 1 Jan 2027 at 04:37 UTC. Gate `TFB_RESEARCH_IDENTITY` (default on). |
| `tests/test_research_identity.py` | 40 tests (I1 to I8), invented codes only. 17 mutations of the decisions, all caught (run without bytecode caching). |
| `.github/workflows/ci.yml` | v1.1.184, which runs the new test file. |
| `scripts/verify_deployment.py` | Pin `research_identity 1.0.0`. |

## Inputs it binds (nothing is published otherwise)

- **Reconcile publication:** the latest `research_reconciliations` row at or before the snapshot, with no `integrity` block. Its list_id is the one read.
- **Accepted bar fetches:** the digest of each list name's latest ok fetch at the identity snapshot must equal the same digest at the reconcile publication's snapshot, read with time travel. A changed input set is never certified (exit 1).
- **Splits fetches:** every outcome, as a digest and as counts by status.
- **Prior work:** the prior episodes and the notices, each as a digest and a count.
- **Versions:** the config and registry SHA-256s, and the script version and commit.

## What the archive shows under the frozen conventions

Measured read-only before the build, on the list of 17 Dec and valid observations only:

- **Pairs:** 1,026 code pairs inside 911 ISIN groups; 628 share valid sessions.
- **Agreement:** 362 pairs meet the agreement rule.
  - 334 of them are class "unknown" (neither name carries a designation).
  - 28 are class "conflict".
  - None is class "match".
- **Result:** under Q5 no pair links automatically. The 334 go to review, and quarantine propagation then excludes both codes of each pair.
- **Bridge:** 272 of the rule-met pairs have a constant ratio of adjusted closes, which is a verified bridge. The rest could not be combined even if linked.
- **Other attributes:** sec_type, currency and country never differ inside a group.

This is a finding for ChatGPT. The excluded pairs are mostly one company stored under its old and new code, so excluding them removes companies that changed ticker. An affirmative class-evidence source is needed to resolve "unknown" before any return is measured, for example an official notice or an issuer-level record. Version 1.0.0 reports the impact (names, valid sessions, share of stored close × volume) and changes no rule.

## Rollback

Set the repository Variable `TFB_RESEARCH_IDENTITY=off`. The script then reads nothing. Its tables are append-only research tables, and nothing live reads them.

## Review by the automated reviewer (17 Dec), two findings fixed

1. Prior assignments are read only from published runs (episodes joined to their `research_identity_runs` row). A run that appended episodes and failed before its row is never a source of ids, and the bound digest covers the same set.
2. When a previously linked identity splits (a quarantine, a conflict), each code gets its own id from its own anchor and records the old one in `prior_security_id`. A prior id is kept only by a component that holds every code now carrying it. `check_report` refuses a security of one code shared by another code.

The config's `identity.security_id` and `publication.binds` text says so. New config SHA-256 below in the PR. 43 tests; the 5 new mutations and the 16 earlier ones are all caught.

## ChatGPT's review (17 Dec): six corrections, script 1.0.1 and config 1.0.1

| # | Finding | Correction |
|---|---|---|
| 1 | A reused ticker kept its old id despite another ISIN and disjoint dates | A prior id carries over only across a compatible episode: same ISIN and an overlapping valid span. Otherwise a new id, with the old one recorded |
| 2 | A missing or duplicated pair decision still gave complete=True | The pair decisions must equal, exactly, the ISIN-group pairs derived from the list alone. Checked when decided and again from the episodes; otherwise nothing is published |
| 3 | A January jump matched a July split across missing observations; two events matched one jump | The window counts exchange sessions (SPY's stored bars; 8,529 sessions from 1993). Matching is one to one, nearest first |
| 4 | The bridge used approximate quantiles | Exact medians of the canonical-to-duplicate ratios, both directions, checked live (626 of 628 shared pairs reciprocal-consistent; the 2 others have an even count) |
| 5 | The config changed while still at 1.0.0, and altered conventions passed I1 | Config 1.0.1 with a dated amendment record. The script pins its literal SHA-256, and any other bytes stop the run |
| 6 | An ISIN in an exception reached the public log | A stop prints the script's own message, or only the type of any other error, with symbols and ISINs masked |

Also: the switch screen (pairs without shared sessions) and the scale explanation (a constant ratio matched by accepted split factors) now feed the verdicts (review rather than unproven or conflict) and are recorded with each pair's split matching in the evidence.

53 tests. All 21 mutations of the new rules and the earlier fixes are caught, run without bytecode caching.
