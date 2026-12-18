# Commit sheet — research_volume 1.1.0: the duplicate screen (research build 2) — 18 Dec 2026

## Why

The read-only screen of 18 Dec found codes with byte-identical bars that hold two or more top-1500 seats: 11 to 45 extra seats per sample date. Identity's ISIN grouping covers only part of them. One security counted twice takes two seats and double-weights itself in an equal-weight book.

ChatGPT froze `config/research_duplicates_v1.json` 1.0.0 on 18 Dec 2026 (SHA-256 `915d076d…ed089977`, D1–D6, query sequence C). It is now on main with the notice intake (#1300). Build 2 is the next step in ChatGPT's approved order.

## What — `scripts/research_volume.py` 1.1.0

**The conventions are pinned.** `check_duplicates()` requires the file's SHA-256 and its numbers (37 shared, 50–63 high).

**Query C**, `sql_dup_pairs`, runs at each formation, per batch of formations, on the same snapshot as the candidates:
1. Among the formation's candidates: the pairs with the same close and stored volume on the formation date, with `security_id_1 < security_id_2` (the shortlist).
2. Both securities' picked observations over the 63 sessions, joined BY SESSION FIRST.
3. For each pair, these counts are kept apart:
   - shared sessions;
   - equal sessions (open, high, low, close and stored volume all given and equal; exact FLOAT64);
   - mismatching sessions (a value both sides give differs);
   - indeterminate sessions (a value missing on either side, nothing mismatching; D1);
   - whether the formation date is shared.

The picked observation now also carries open, high and low.

**Classification** (`screen_pairs`, per formation and universe; D2: only pairs whose two securities are both in the universe):

| Pair | Status |
|---|---|
| No mismatch, formation date shared, ≥ 37 shared, every shared session equal | exact duplicate candidate |
| The same, with a missing value on a shared session | indeterminate candidate (review) |
| Any mismatch, fewer than 37 shared, or formation date not shared | not a candidate |

Priority is high from 50 shared sessions and review from 37 to 49.

**Treatment A** (`decide_formation`):
- The candidates' connected components are quarantined: every name in them gets no liquidity figure and is never ranked.
- Each such name is a contender, so the formation is not clear.
- The counts report how many members the quarantined names could displace.

**Sensitivities, counts only (D5).** Neither is ever membership or clearance.
- B: each component counted once, by its alphabetically first canonical code — how many seats change.
- C: every name as is — the extra seats the components take.

**Pair rows are checked** (`check_dup_rows`): each row must be two of its formation's candidates, appear once, be ordered, and have counts that add up (≤ 63).

**Also:**
- D3: nothing after the formation date is read.
- D6: holdings are untouched.
- The report gains per-universe duplicate totals and the conventions' SHA-256.

## Other files

| File | Change |
|---|---|
| `tests/test_research_volume_duplicates.py` | New: 32 tests (D0–D5) covering the conventions' required list. |
| `tests/test_research_volume.py` | The fake archive answers query C as the SQL does; version and pin 1.1.0. |
| `scripts/verify_deployment.py` | Pin `research_volume 1.1.0`. |
| `ci.yml` | Header 1.1.196; runs the new test file and ChatGPT's review file of 68a46f81. |

The conventions' required tests and where they are covered:

| Required test | Covered by |
|---|---|
| Missing- or conflicting-ISIN pair, an earlier alias retained by the vendor | bars alone decide, whatever identity says (D5) |
| Exactly 37 shared | D1 |
| A one-day coincidence | D5 |
| An isolated mismatch | D1 |
| A chain A–B–C with an A–C mismatch | D2 |
| A gap longer than 60 days | D5 |
| Reuse of one ticker by a new issuer | D5 |
| Continuity tested apart from legal identity | D5 |
| 49 and 50 shared | D1 |
| Nullable OHLC | D1 and D5 |
| A cross-tier component | D2 and D5 |
| Future bars appended | D5 |
| The shortlist against the exhaustive comparison | D5 |

## Tests

- 128 across the volume test files at 68a46f81: 53 + 33 + 10 + 32; two ChatGPT review files are unchanged.
- After the review of 68a46f81: 169 = 53 + 33 + 10 + 54 + 19 (the duplicate file grows to 54; ChatGPT's 19 added unchanged).
- Every new guard was checked to fail its own test when removed.

## Review of 68a46f81 (ChatGPT HOLD: V1, V2, V3)

ChatGPT's package `TFB_1301_68a46f81_review.zip` (SHA-256 `db627deb6ffe44fd7c1d658f0ba313311d134bf33ce20cfb46b4418151c009ca`) is added unchanged as `tests/test_research_volume_review_68a46f81.py` (SHA-256 `2c8c564d9da778b14df930149b250eb45997faebc8ac777c9f160e85a04c4f6d`): 14 failing tests and 5 controls at 68a46f81; all 19 pass now.

Ruling on indeterminate pairs: treatment A applies to exact and indeterminate candidates and to their whole component; the two are counted apart; a known difference fails the pair even when another value is missing.

**V1 · Query C's result is checked before any classification.**
- The candidate query returns `dgroup`, the server's DENSE_RANK of each formation's candidates by formation close and stored volume. No numeric key is rounded on transport.
- Every pair row must be two of its formation's candidates in one group, ordered, and appear once.
- The formation flag must be affirmatively true, since both candidates have a formation bar.
- Counts must be whole numbers that add up.
- For valid counts n1 and n2, both in [50, 63], the shared count must lie in [n1 + n2 − 63, min(n1, n2)].
- Each formation must return exactly the sum of n(n−1)/2 over its groups. An empty shortlist is valid when every group has one name.
- Any failure stops the run before anything is written.

**V2 · Displacement counts members actually lost.**
- `could_displace` is now `len(primary − C selection)`: the members that ranking the duplicates as they are would remove, after ties and vacancies.
- The old at-or-above-cutoff count is kept apart as `at_or_above_cutoff`.
- B's figure is renamed `sensitivity_b_changed_names`, since a substitution counts two names.

**V3 · Pair evidence is kept and read back.**
- A new private, append-only table `research_volume_dup_pairs` holds every pair of each formation and universe.
  - Fields: both security IDs, shared, equal, mismatch and indeterminate counts, formation flag, classification, priority and component.
- It is loaded after the eligibility rows and read back with them.
- Its row count and `rows_digest` go into two new run-row columns, `dup_pairs_rows` and `dup_pairs_sha256`.
- A missing, changed or extra row leaves no run row.
- Logs and the report stay counts-only.
- Component priority is reported apart from pair priority as `components_high` and `components_review`, using each component's highest edge.

New tests in `tests/test_research_volume_duplicates.py`:
- D4: group binding, omitted pairs, flags, whole numbers, overlap bounds, component priority, evidence content.
- D6: evidence written, read back and bound to the run row, plus missing, changed and extra read-back rows.

Every new guard was removed in turn, and each removal failed a test. That covers the group sum, the same group, the flag, the bounds, whole numbers, displacement, read-back, the run-row digest, component priority and evidence.

The SQL change (DENSE_RANK after the candidate filter) was run on BigQuery on inline rows. No research_volume table exists yet, so the new run-row columns need no migration.

## Not yet

- No run: research_identity has not published.
- Build 3: spin-off intervals.
