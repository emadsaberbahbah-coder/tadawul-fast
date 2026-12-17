# Commit sheet - the research registry 1.0.3 (what a bar is)

Date: 2026-12-17. Request: the owner, 17 Dec 2026 13:44 Riyadh: what is agreed with ChatGPT is built. ChatGPT's ruling of the same day on the reconciliation's first finding: amend the registry to 1.0.3, with a stronger definition than proposed.

## Why

The reconciliation of the stock history (research_reconcile, PR #1273) found that the provider fills sessions without a trade with bars of zero volume: 8.0 M of 57.6 M stock bars at the 17 Dec snapshot, 7.7 M of them flat (open = high = low = close), some running for months after trading stopped. Registry 1.0.2 counts "sessions without a bar" for its exit clock and asks for "a bar on the formation date" for eligibility. As written, a name whose trading had stopped would never reach its tenth missing session and would stay eligible on price alone.

The change rule allows a correction before the first return as a new version with a new hash and a dated note. No return has been computed.

## What changes

| File | Change |
|---|---|
| `config/research_registry_v1.json` | 1.0.3: a new `observations` section; version, date and status; the amendment record. Nothing else. |
| `tests/test_research_registry.py` | G1 pins the new hash and the third amendment record; G15 tests the definition. G10 and G14 pass unchanged: every part they pin is as before. |
| `tests/test_score_v6_protocol.py` | The frozen v6 protocol leans on registry 1.0.2 by its hash; the test now checks that hash against the version 1.0.3 records as replaced, instead of the current file. The protocol itself is unchanged. |
| `.github/workflows/ci.yml` 1.1.178 | Header note only. |

## The definition (ChatGPT's ruling)

A valid observation is a bar with a close above zero and volume above zero. Wherever the registry speaks of a bar for eligibility at a formation date, for the missing-bar rule, for the exit clock or for execution, it means a valid observation - for every security, stock or fund, every rule and comparator, in MAIN and in WIDE.

| Observation | Formation eligible | Resets the exit clock | Executable |
|---|---|---|---|
| Positive close, positive volume | Yes | Yes | Yes |
| Zero volume, open = high = low = close | No | No | No |
| Zero volume, with a range | No | No | No |
| Volume missing or invalid | No | Only after validation | No |

Consequences registered: only valid observations count towards the 253 bars; the session calendar stays the dates on which SPY has a bar as stored, and a session without a valid observation counts as zero dollar volume; a held name is carried at its last valid price through missing sessions 1 to 9, marked at the tenth, finalised after 63 as before; a valid observation with equal prices restores trading, a zero-volume bar does not.

Safeguard: a verified feed outage or a documented trading suspension never creates exit cash; it is recorded apart and the holding stays locked until resolved. Every stored row is kept; the first report counts how many exits, holdings and eligibility decisions the definition changes.

## Unchanged

Every rule, route and threshold, the calendar, the statistics, the cash series, the costs, the two universes, the four exit valuations and their lifecycle, the comparators, the vetoes and the forward check. The calendar text, the executable price and the eligibility lines are word for word as before: the new section defines the word they use.

## Open question for the independent reviewer

The score v6 shadow protocol (frozen 17 Dec) leans on registry 1.0.2 and its missing-bar rules. It is left on 1.0.2 here. Whether v6 should take the 1.0.3 definition is a change to that protocol and needs its own amendment.

## Rollback

Revert the commit: the registry returns to 1.0.2 and its hash. Nothing has computed a return from either version.
