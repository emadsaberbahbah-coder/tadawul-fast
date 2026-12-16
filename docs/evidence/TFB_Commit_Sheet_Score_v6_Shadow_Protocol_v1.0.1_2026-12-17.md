# Commit sheet - the score v6 shadow protocol v1.0.1

Date: 2026-12-17. It amends v1.0.0 (main 8c43a201, SHA-256 661d1446...c9db) the same day, before the first formation is sealed and before any v6 score, book or return is computed.

## Why

ChatGPT's independent confirmation of v1.0.0 verified both hashes and ran the 11 protocol tests. It accepted the design for a coverage dry run and asked for one correction before the first seal: v1.0.0 took its revision rules from the January protocol, and that file is still a draft (0.9.2) which may change. It also set conditions on the bank, peer and price definitions.

A dry run of coverage on the January test's capture of 16 Dec (counts of names only, no returns) then found one input the provider reports as zero where it is undefined.

ChatGPT adjudicated the amendment the same day and added four points. Each change below is marked with its origin.

## What changed

| # | Subject | v1.0.0 | v1.0.1 | Origin |
|---|---|---|---|---|
| 1 | Revision rules | "Those of the January protocol" | Written in the file: period +1y, the record with the latest fiscal-period end, stale when the period ended on or before the capture day, three analysts, no split in 100 days, an exact zero is unverified, a negative estimate is a value, no 60- or 30-day substitute. The January draft is recorded as the source with its hash and commit; a later change to it does not change these. | Reviewer |
| 2 | Banks | One peer group | For the accounting inputs only. On trend and revisions a bank ranks with every other name. The two industries stay two for the three-name cap. | Reviewer |
| 3 | Peer count | 20 names carrying the input | Counted input by input among eligible issuers, before both scores are required. The path each name takes is reported. | Reviewer |
| 4 | Trend | Registry return prices | T1 needs 253 session dates through d; T2 needs 252. Adjusted prices and the registry's missing-bar rules. | Reviewer |
| 5 | Operating margin | A value whenever present | Undefined where trailing revenue is absent or not positive. The name lacks the input and is not scored. | Dry run, accepted by the reviewer |
| 6 | Exact zeros | Not written | A value, return on assets included. Counted and reported at every formation. | Dry run, accepted by the reviewer |
| 7 | Provider fields | Not written | Named for every input. Per-share fields are in USD on the share basis of the formation close. | Claude, accepted |
| 8 | Fee reserve | "A reserve for fees" | The largest whole number of shares whose value and own cost fit the slot. At a rebalance the reserve and the charge apply to the net change of shares; no change costs nothing. | Claude; rebalance clause from the reviewer |
| 9 | Issuer identity | One class an issuer | A name without the provider's issuer number is not counted. | Reviewer |
| 10 | Capture day | Not written | Staleness and the split check are measured to the actual capture day, in the scoring and in each check. | Reviewer |
| 11 | Coverage | Floor of 1,000 | The floor is unchanged. A warning line of 1,150 is added: operational, it decides nothing. | Reviewer |
| 12 | Result binding | Not written | A result carries its capture id, both days, this file's hash and a digest of its records. | Codex finding on the scorer, accepted by the reviewer |

## The dry run behind change 5

In the January capture of 16 Dec, 1,045 names between 2 and about 30 billion USD pass the v6 universe's lines. Of the eligible Healthcare names, 28 carry an operating margin of exactly zero and 26 of those have no trailing revenue. Read as a value, zero would rank a company with no revenue in the middle of its peers.

## What did not change

Twenty sections are the same bytes as v1.0.0, and the test holds each to a pinned digest: purpose, authority, change rule, what the protocol leaves unchanged, books, the v5 baseline, the incumbent, the calendar, cash, costs, capital, benchmarks, exits, the test, the vetoes, the verdicts, the checkpoints, the three checks, the diagnostics and the limits. The four families and their weights, the 5 USD and 2 billion USD lines and the floor of 1,000 are also unchanged.

## Coverage so far

Measured in the captured band: 870 names carry all seven inputs after change 5. Names above 30 billion USD were not in that capture; about 270 more are expected. The estimate of about 1,140 is provisional and sits under the warning line. The v6 collector's own capture will give the count.

## Files

| File | Change |
|---|---|
| `config/score_v6_shadow_protocol_v1.json` | 1.0.1, with a dated amendment record naming the hash it replaces. SHA-256 `fa2c5d3eab7f0c82f2f69c6e78a6b75422e5860581dd6c384c43d7e46f906dbf`. |
| `tests/test_score_v6_protocol.py` | 14 tests. New: S12 the amendment and the twenty unchanged sections, S13 the revision rules, S14 the additions. |
| `.github/workflows/ci.yml` | 1.1.173: header note. |

## Rollback

Revert the commit: the file returns to 1.0.0. No script reads it on main. Research only; not a forecast and not advice to trade.
