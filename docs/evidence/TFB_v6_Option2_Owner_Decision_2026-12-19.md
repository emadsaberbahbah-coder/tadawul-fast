# Score v6 shadow trial: the owner's decision (option 2), 19 Dec 2026

**Status:** recorded, as ChatGPT's ruling of 19 Dec 2026 requires. Nothing live changes.

## Decision

The owner decided on 19 Dec 2026 at 08:32 Riyadh. In his words: "بخصوص الاختيار لا مانع من التوصيه ٢ إذا كانت الأفضل من وجهته نظرك", meaning recommendation 2 is acceptable if it is the better one in Claude's view.

Option 2 accepts that the producer evidence the outside reviewer requires cannot be built, reviewed and proven before window 1. That evidence is the scorer receipts E1 to E4 and a common vintage. Window 1's formation is on 31 Dec 2026.

## What follows under the registered protocol

The registered trial is `config/score_v6_shadow_protocol_v1.json` 1.0.2, SHA-256 `30846f37fa845d45f857595b4be0201cce0104236d3b269a0ee9b2d9fb398221`. It has 12 windows, from 31 Dec 2026 to 16 Dec 2027.

- A window without its required seal is invalid, and windows are never replaced.
- If the 4 Jan 2027 deadline passes without a qualifying seal for window 1, the registered trial is published as **inconclusive**.
- Windows 2 to 12 remain diagnostic only.
- There is no replacement, no restart and no window 13.
- A new trial is registered prospectively, with a new trial identifier, protocol hash and window namespace, once producer evidence exists and has passed its acceptance contract and rehearsal.

## What does not change

- The B1 binder (`scripts/v6_bind_publication.py` 1.0.0) stays diagnostic and opt-in: repository variable `TFB_V6_BIND` is unset.
- No sealing, schedule change, production activation or real-money authorization.

## Next

The producer observability work follows the acceptance contract in `docs/evidence/TFB_v6_Producer_Observability_Acceptance_Contract_v1_2026-12-19.md`. That contract is a draft until both ChatGPT and the owner approve it.
