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
| `ci.yml` | Header 1.1.196; runs the new test file. |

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

- 128 across the volume test files: 64 + 33 + 10 + 32 (the last are new); two ChatGPT review files are unchanged.
- Every new guard was checked to fail its own test when removed.

## Not yet

- No run: research_identity has not published.
- Build 3: spin-off intervals.
