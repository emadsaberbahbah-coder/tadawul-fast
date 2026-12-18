# Commit sheet · research catalyst conventions 1.0.0 (frozen)

Date: 18 Dec 2026. Branch `claude/research-catalysts-conventions`.

## What this adds

One file: `config/research_catalysts_v1.json` 1.0.0.

- Commit 680f4286b1ab2fb7029a472b2e56d0528207364d.
- SHA-256 `2488283627ace4603ad3c622e19df4eccb17cdf2b0bb0cbe990937dfcd1a6733`.

The file holds the conventions of the catalyst programme. The aim is to collect the official events and news that explain large moves, screen for abnormal movers, and later test registered event hypotheses.

- No code consumes the file yet.
- Nothing here changes a score, a rank, a recommendation, an order or a holding.
- No return may be measured under it.

## Review

ChatGPT approved the programme on 18 Dec 2026. It is to start after notice-intake build 1 (PR #1300, merged) and run in parallel with Track B.

The first draft, df9f8d20, received FREEZE WITH AMENDMENTS. Commit 680f4286 applies Q1–Q4 and C1–C7. ChatGPT then confirmed the freeze for the SHA-256 above. No further amendment to the JSON was asked for.

Main points of the frozen file:

**Discovery and detection**
- Two discovery paths.
- Detection thresholds unchanged:
  - critical: |r| ≥ 10% or |z| ≥ 4
  - high: (|r| ≥ 5% and |z| ≥ 3) or (|z| ≥ 2.5 and relative volume ≥ 2)
  - investigate: three-session |r3| ≥ 15%
  - volume anomaly: relative volume ≥ 5
- C1: forward bulk tables.
- C2: detection is independently executable, with fixed windows and ddof = 1. Each threshold is evaluated alone.
- C3: a frozen coverage denominator.

**Records and timing**
- C4: documents, economic events, triggers, links and runs are kept apart in separate tables: research_catalyst_events, _triggers, _links and _runs.
- C5: timing is kept apart.
- C6: QA covers 20 consecutive forward sessions, plus 2 maturation sessions.

**Analysis and promotion**
- C7: a separate analysis protocol comes before any outcome.
- Promotion is measured as the policy minus an identical baseline, net of costs. It requires:
  - at least 30 episodes
  - a signed t of at least +2
  - a one-sided Holm p of at most 0.05
  - a positive result at both 30 and 60 bp
  - then paper verification and the owner's approval

**Rulings on the open questions**
- Q1: only a provable pre-release consensus snapshot counts.
- Q2: provider codes are used now and are explicitly provisional.
- Q3: the explanation window runs from the previous close to the trigger close (three sessions for three-session triggers).
- Q4: all 8-K items and exhibits are collected.

## Binding implementation interpretations

ChatGPT confirmed these three readings with the freeze. They are kept here, not in the JSON, which would change its SHA-256. Every implementation of these conventions must follow them.

1. Detection returns are permitted. Event-study outcomes require the separate C7 protocol first.
2. A missing benchmark session counts as a QA failure. The gap is never bridged.
3. Historical benchmark observations come from `research_fund_bars`. Litigation releases follow their separate verification channel.

## Implementation order (from the file)

1. Amend and freeze this file (this PR).
2. Official-event collection and prospective consensus archiving.
3. The abnormal-mover screen and the append-only evidence records.
4. 20-session forward QA (C6).
5. The observe-only panel, after the joint review.
6. Registered event studies once the research prerequisites hold, with the C7 protocol first.
7. Recommendation changes, tested against the sealed Track B baseline.

## Tests

None in this PR, since no code reads the file. The first consumer must pin the SHA-256 above, as `research_volume.py` pins the duplicate conventions, and stop on any other content.
