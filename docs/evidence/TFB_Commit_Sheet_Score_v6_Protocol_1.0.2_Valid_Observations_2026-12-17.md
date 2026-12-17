# Commit sheet - score v6 shadow protocol 1.0.2: prices are valid observations

Date: 2026-12-17. Request: the owner, 17 Dec 2026 13:44 Riyadh: what is agreed with ChatGPT is built. ChatGPT's ruling of the same day on research registry 1.0.3 (#1274): v6 adopts the registry's definition through its own dated amendment before the first formation.

## Why

Research registry 1.0.3 defines a valid observation as a bar with a close above zero and volume above zero, because the provider fills sessions without a trade with zero-volume bars (about one stock bar in seven). The v6 capture read such a filler's price as a price. ChatGPT reproduced it: a zero-volume 999 at d-21 among valid prices of 100 came back as both `px_d21` and `px_high_252`. Both must be 100.

No formation has been sealed (sealing is not armed) and no v6 score, book or return has been computed, so the protocol can still be corrected by a new version with a dated note.

## What changes

| File | Change |
|---|---|
| `config/score_v6_shadow_protocol_v1.json` 1.0.2 | Leans on research registry 1.0.3, pinned by its SHA-256 (`6060fecc...`); the trend prices are read from valid observations; executable price, missing bars, locked holdings and exits as registry 1.0.3 for the v6 book, the matched v5 book and the pool comparator alike; a dated amendment record replacing `fa2c5d3e...`. |
| `scripts/score_v6_capture.py` 1.0.5 | `valid_observation()`; `price_facts()` reads only valid observations: a filler is never a price, a session without a valid one carries the last valid price, the first bar a window needs is the first valid one, the traded close of d is a valid observation on d. The production-binding version is renamed 1.0.3 in the texts. |
| `scripts/score_v6_shadow.py` 1.0.1 | Accepts the 1.0.2 bytes; no rule changes. |
| Tests | `test_score_v6_capture.py`: K3b, ChatGPT's 999 case and five more (fails on 1.0.4, passes on 1.0.5). `test_score_v6_protocol.py`: new hash, S11 pins registry 1.0.3 by the current file's bytes, S12 moves the two sections 1.0.2 changed out of the 1.0.0 set with their old digests on record, S15 for 1.0.2. `test_score_v6_shadow.py`: the new pins. |

## Unchanged

The session windows of T1 and T2 (253 and 252 session dates), the eligibility thresholds, the calendar, the four families and their weights, the universe's lines, the books and caps, the baseline, the costs, the capital, the test, the vetoes, the verdicts, the checkpoints and the coverage floor. Sealing stays unarmed.

## Still to do (ChatGPT)

Repeat the coverage dry run with 1.0.5: the collector's scheduled dry run does it at its next slot (04:17 and 10:17 UTC). The 10:17 UTC slot of 17 Dec did not run (GitHub's schedule); the next is 18 Dec 04:17 UTC.

## Rollback

Revert the commit: the protocol returns to 1.0.1 and the collector to 1.0.4. Nothing has been sealed or computed from either.

## The recheck (ChatGPT, 17 Dec): the collector, 1.0.6

ChatGPT approved the protocol bytes and reproduced three faults through the real chart parser, among valid prices of 100: a boolean volume at d-21 with a price of 999 gave px_d21 = 999; a Sunday 999 before a Monday without a trade gave a 252-session high of 999; 261 adjusted closes for 260 timestamps put a 999 on a session.

- `raw_chart_error()` checks the raw answer before anything is converted or de-duplicated: whole-number timestamps and offset, every quote list and the adjusted-close list as long as the timestamps, every value null or a real number, no trading date given twice. An answer that fails is unreadable. The calendar's answers go through the same check.
- `price_facts()` counts only bars on verified NYSE sessions of the frozen table, the observation that seeds a carried price included.
- Tests K3c feed raw answers through `jt.LiveSource.parse_bars`; they fail on 1.0.5. Nine mutations of the new checks are caught.
- 6,100 stored chart answers of the January captures hold no repeated date, weekend bar or short adjusted-close list, so the check removes no real answer.
- The protocol bytes are unchanged. The coverage dry run is repeated at the collector's next scheduled slot.

## The third recheck (ChatGPT, 17 Dec): the check is part of accepting an answer, 1.0.7

ChatGPT reproduced through the collector that the raw check ran after the retry loop had accepted the answer: with a malformed first answer and a clean second one available, both malformed answers were archived as ok after one attempt and two of 100 names failed.

- `V6Source` is January's reader with v6's acceptance: a chart answer is accepted inside the retry loop only when `v6_chart_error` (January's shape check, then `raw_chart_error`) passes. A malformed answer is asked again and fails only if every attempt is malformed. `bars_shape` keeps the check as a safeguard. January's own source is unchanged (a test shows it still accepts the first answer).
- Metadata that is present but not an object (a list, null, a string) is malformed before the parser reads it; absent metadata means an offset of zero.
- Test K3d; four mutations caught. The protocol bytes are unchanged; the coverage dry run repeats at the next scheduled slot.

## The fourth recheck (ChatGPT, 17 Dec): an accepted answer has bars, 1.0.8

ChatGPT reproduced three answers the retry loop still accepted on the first attempt: empty timestamps and all-null closes (each failed downstream although a clean second answer was available), and `{"chart":{"result":[{"timestamp":[],"meta":[1]}]}}`, which aborted the capture with an AttributeError.

- `v6_accepts(body, now_ts)`: the v6 source accepts an answer only when it passes the raw check and the parser turns it into a non-empty list of dated bars; anything else, a parser error included, is asked again, and the name fails only when every answer is refused.
- `raw_chart_error` refuses metadata that is not an object before looking at the timestamps, so the abort case is refused even with no timestamps; `bars_shape` turns a parser AttributeError into an unreadable answer.
- K3d covers recovery (malformed first, clean second: ok on the second) and exhaustion (every answer refused: failed after six tries) for each of the three cases, the parser raising each error type, and the metadata refusal. Mutations of each change are caught. January's source and the protocol bytes are unchanged.
