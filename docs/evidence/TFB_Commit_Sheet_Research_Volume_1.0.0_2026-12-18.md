# Commit sheet — research_volume 1.0.0 (step 4), 18 Dec 2026

## Why

Track B's eligibility rule (registry 1.0.4, `track_b.eligible_at_formation`) ranks names by their median daily dollar volume over 63 sessions. The registry defines dollar volume as price as traded times shares as traded.

The provider stores raw closes but volume adjusted for later splits, as of the fetch. Our own bars show it:

- **NVDA** (10:1 on 2024-06-10): on 07 Jun 2024 the stored close is 1208.88 and the stored volume 412,386,000. That is about ten times the shares that actually traded.
- **AAPL** (4:1 on 2020-08-31): on 28 Aug 2020 the stored volume is 187,629,916, about four times the shares that traded.

This matters for the ranking. A read-only test of the candidate query on 2024-06-28 found a naive median dollar volume of $3.5×10¹¹ at the top. That figure is impossible; it comes from multiplying a pre-split price by post-split-adjusted volume.

## What

### `scripts/research_volume.py` 1.0.0

It follows ChatGPT's rulings of 18 Dec on Claude's design.

**Inputs.** It binds the newest complete identity publication. A run that is not clear still gives a diagnostic report, but never a clear one. The accepted bars and the calendar must be the ones that identity run bound.

**Split coverage.** A code's split list counts as complete only when its latest finished splits fetch is `ok` and was fetched no earlier than the code's accepted bars. In every other case the code is unknown: `no_data`, quarantined, failed, missing or stale.

**Ratios.**
- Each ratio is an exact fraction.
- It must equal the stored numbers and the archived raw answer.
- A **future** event (dated after the bars were fetched) is left out, because the stored volume cannot carry it yet.
- A **same-day** event (dated the day the bars were fetched) leaves every earlier session unresolved.

**Confirmation.** An event is applied only when the close confirms it. This uses identity's rule: an implied factor within 2%, within ±3 exchange sessions, matched one to one. An event the close does not confirm (a spin-off or reorganisation, or an event after the last bar) leaves every earlier session unresolved.

**Volume diagnostic.** The 10-session volume windows, with ln(1.5) bands, are a diagnostic only and decide nothing.

**One security per session.** For each session, the security uses the canonical or sole code. If that code has no bar, it uses a duplicate that identity combined across a verified bridge. Volumes are never summed. Quarantined securities are unresolved.

**Eligibility, for MAIN and WIDE at each of the 263 month-ends.** A name needs:
- a valid bar on the formation date;
- at least 253 valid bars;
- a close of 5.00 or more;
- trades on at least 50 of the 63 sessions;
- a place in the top 1,500 by the 32nd of the 63 values, where missing sessions count as 0 (ties go to the code).

A name whose window touches an unresolved session is a **contender**. It is never given 0. While any contender remains, the formation is not clear.

**Report.** The report gives counts only:
- the contenders that sit at or above the naive cutoff (the sensitivity);
- separately, the names the naive ranking would admit wrongly, and the reverse.

**Tables.** Rows are recorded only when asked, and the run row is written last:
- `research_volume_splits`
- `research_eligibility` (one row for each formation and universe, with the members, their SHA-256 and the counts)
- `research_volume_runs`

### `research_volume.yml`

- Cron: 07:37 UTC from 18 to 31 Dec, and 05:37 UTC on 1 Jan.
- Reading is on by default.
- **Recording is off by default.** It needs `TFB_RESEARCH_VOLUME_WRITE=on`, or `write=true` on a manual run.

### Other changes

- Pin `research_volume` 1.0.0.
- CI 1.1.194 runs `tests/test_research_volume.py`.

## Tests

36 tests cover:

- the ratio parsing;
- the plan treatments;
- the NVDA-like and AAPL-like cases, and a reverse split;
- the price check, including a spin-off with no jump, an event after the last bar, and one-to-one matching;
- the diagnostic: activity that genuinely doubles across a 2:1 split, and overlapping bands;
- the raw-answer check;
- the 63-session median and the window state;
- ties, contenders and the separate naive comparison;
- the 263 formations;
- a whole run against a fake archive:
  - a split inside a window;
  - a combined duplicate that fills a gap;
  - a quarantined name and an unknown name (both contenders);
  - tiers 1, 2 and 3;
  - the write order;
  - changed inputs;
  - a missing table;
  - a raw mismatch;
- the registry check, the pin, the workflow and CI.

## Codex review of 0c4064fb

Codex raised two findings, both rated P2. Both are now fixed:

1. **A split list that disagrees with its archived raw answer.** The stored event dates cannot bound what is missing from the list, so in that case the code's split coverage becomes unknown. Every complete code is now checked against its raw answer, and an empty stored list must match an empty raw answer.
2. **Formations that do not cover December 2004 to October 2026.** If the 263 formations are not all there, the run is reported neither complete nor clear.

Both findings have their own tests; the suite is now 38 tests.

## Not yet

- Step 3 (`research_identity`) has not published yet, so this step stops with "an input table is not there yet" until it does.
- Official evidence for ticker changes (priority 1) is the next build.
