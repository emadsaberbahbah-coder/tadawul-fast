# Commit sheet - the research registry v1.0.2, and the collector's schedule closed outside 2026

Date: 2026-12-16. It amends v1.0.1 (commit f92ae11b) the same day, before any return is computed.

## Why

The independent confirmation of v1.0.1 by ChatGPT on 16 Dec verified the commit, the hash and the 43 tests. It accepted the five corrections and both implementation choices. It found two sentences on the verdict that disagreed, asked for four conventions to be frozen before the first return, and found that the collector's schedule had no year. All of it is accepted.

## What changed in the registry

| # | Subject | v1.0.1 | v1.0.2 |
|---|---|---|---|
| 1 | Verdict when the two universes differ | One sentence made every difference inconclusive; another said a failed base case stays failed | The base case decides first. WIDE pass and MAIN pass: pass. WIDE pass and MAIN fail: inconclusive. WIDE fail: fail, whatever MAIN shows. |
| 2 | Alternatives | Not written down | The seven-column joint test is run again under each alternative universe and exit valuation with the same bootstrap draws. An alternative can only withhold qualification. B4 is assessed against SPY in both universes. |
| 3 | The exit of the tenth missing session | "The scenario's value is assigned on that date" | The value is a provisional mark, not cash. A holding whose trading resumes is restored at its observable value; nothing earlier is restated and nothing is counted twice. A primary document replaces the mark with the documented terms. |
| 4 | A trade with no price | Not written down | No executable price: no fill and no cost. An unfilled purchase stays in bills. Nothing is replaced or ranked again. A holding that cannot be sold is locked and finances nothing. |
| 5 | Coverage of the history | "Every name on the list has a finished fetch" | A finished fetch is not a usable history. Both tiers are counted by listed and delisted status, with duplicate identities and reused codes, before any return is measured. |

## One choice the reviewer has not seen

A provisional exit needs an end. Without one, the value of every unresolved exit, a cash acquisition included, would lie idle for the rest of the period. The registry now says: with no bar for 63 consecutive sessions and no primary document, a provisional exit becomes final at the next scheduled trade, where its scenario value is cash and is reinvested. After that a later bar restores nothing, so nothing is counted twice. Sixty-three sessions is the window the eligibility rule already uses. The number is an accounting convention chosen before the data and is reported as one.

The executable price is also defined here: a bar on the trade session with a close above zero and volume above zero, the eligibility rule's own test of a traded session.

## What did not change

Every rule, route and threshold, the calendar, the statistics, the cash series, the costs, the two universes, the four exit valuations, the comparators, the vetoes and the forward check. Test G10 holds fifteen parts as they stood in 1.0.0; a new test, G14, holds fourteen more as they stood in 1.0.1.

## The collector's schedule

A cron line has no year, so `23 1,7,13,19 17-31 12 *` would have fired again every December. The workflow's first step now closes the schedule outside 2026: a scheduled run in another year reads nothing. A manual dispatch is not affected. The script and its config are unchanged.

## Files

| File | Change |
|---|---|
| `config/research_registry_v1.json` | 1.0.2, with a second dated amendment record that names the hash it replaces. |
| `tests/test_research_registry.py` | 14 tests. New: G12 the verdict and the alternatives, G13 the provisional exit and the execution conventions, G14 the parts that must be as in 1.0.1. |
| `.github/workflows/research_history.yml` | 1.0.2: the year check, and each later step runs only while the schedule is open. |
| `tests/test_research_history.py` | The year check is asserted step by step. |
| `.github/workflows/ci.yml` | 1.1.171: header note only. |

SHA-256 of the registry file: `a94b0c2cdfd5af6ad50f69d1228bd88e29087b2c11f0643eb5789d619858d5d2`. It replaces `2929a70ce8ebcc5581c98e899ab5c8728dbf85f6ce0c3cc6e4d48945d1d218a6`.

## Checks

- 14 registry tests and 32 collector tests pass.
- Thirty deliberate changes to the registry and the workflow were each caught by a test other than the file's hash pin.
- The year check was run in four cases: a scheduled run in 2026 opens; a scheduled run in 2027 closes; a manual dispatch opens in either year.
- Every test file that reads the workflows: 4,482 passed, 23 skipped.

## Rollback

Revert the commit. The registry returns to 1.0.1 and the schedule loses its year check. Nothing live reads either file.
