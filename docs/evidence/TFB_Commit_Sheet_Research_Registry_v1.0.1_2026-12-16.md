# Commit sheet - the research registry v1.0.1, and both tiers collected

Date: 2026-12-16. It amends v1.0.0 (commit 2cbfd3d8) the same day, before any return is computed and before the stock history is collected.

## Why

The independent confirmation of v1.0.0 by ChatGPT on 16 Dec verified the commit, the hash and the nine tests. It confirmed four of the nine definitions that had been added to make the registry exact, set a condition on each, and objected to five. It also found that the collector's config read tier 1 only while the registry needs tiers 1 and 2. All of it is accepted.

## What changed

| # | Definition | v1.0.0 | v1.0.1 |
|---|---|---|---|
| 1 | When a held name has exited | At its last bar, known only later | Recognised on the tenth missing session, never earlier. Until then the holding is carried at its last valid price and cannot be traded. |
| 2 | Two codes, one security | Same ISIN, or matching closes | A verified ISIN match with compatible share class, currency and dates, or an official notice. Matching closes are supporting evidence only. |
| 4 | A resolved exit | Share exchange at the last close; failure at zero | Actual cash; actual exchange ratio times the successor share's value; both for a mixed deal; zero only on documented cancellation without recovery. |
| 6 | Names moved off the main exchanges | Kept, less five-character codes ending in F or Y | The suffix rule is removed. Every stock rule runs on two universes: MAIN (tier 1) and WIDE (tiers 1 and 2). It passes only if it passes in both; where they differ the result is exploratory and qualification is withheld. |
| 8 | Neighbour veto, Protection | "Largest daily fall" smaller than SPY's | Maximum peak-to-trough drawdown on daily net closing wealth, strictly smaller than SPY's. |

Conditions added to the four confirmed definitions: only available exit cash can be reinvested; the haircut uses the last verified primary exchange where it is known; the cost stress applies to the notional actually traded and repeats no significance test; SPY is the dividend-reinvested total return from the common first trade close.

## What did not change

Every rule, route and threshold, the calendar, the statistics, the cash series, the cost rates, the exit scenarios D0, D2 and the adverse comparison, and the forward check. A test holds the digest of each of these parts as it stood in v1.0.0 and fails if one moves.

## Files

| File | Change |
|---|---|
| `config/research_registry_v1.json` | 1.0.1, with a dated amendment record that names the hash it replaces. |
| `tests/test_research_registry.py` | 11 tests. New: the unchanged parts are pinned; the two universes; the collector's config must read both tiers. |
| `config/research_history_v1.json` | 1.1.0: `read_tiers` is `[1, 2]`. |
| `.github/workflows/research_history.yml` | 1.0.1: the schedule runs to 31 Dec. The script is unchanged. |
| `tests/test_research_history.py` | Follows the config: both tiers, the longer schedule. |
| `.github/workflows/ci.yml` | 1.1.170: header note only. |

SHA-256 of the registry file: `2929a70ce8ebcc5581c98e899ab5c8728dbf85f6ce0c3cc6e4d48945d1d218a6`. It replaces `94eb2e94e0b8ea2d4f7905f01dad344143bf903a544f1a6578b78c214a041d4a`.

## Effect on the collector

Tier 2 is the same type on every other US venue. It is read after tier 1, one request a name, under the same limits: 300 minutes a run and 60% of the provider's day. Its size is not known until the first run counts the names list.

## Rollback

Revert the commit. The registry returns to 1.0.0 and the collector to tier 1. Nothing live reads either file.
