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

## ChatGPT's review of c6ae8865 (HOLD: 31 of 33 regressions failed)

ChatGPT sent its regression suite as `TFB_1299_c6ae8865_review.zip` (SHA-256 cefafbd5...a7cc4050). The suite is
`tests/test_research_volume_review_c6ae8865.py` (SHA-256 f14a0fe3...), added unchanged, and CI now runs it. All
33 cases pass. Each of the 8 cases that pass because the run stops does so for the fault the case tests, not
because a fixture lacks a field.

| Ref | What was wrong | Fix |
|---|---|---|
| R1 | REST nests every element of a repeated field. The window's codes became the inner objects, and two MAIN books lost their members. | The codes are sent as `TO_JSON_STRING(codes)`. They are decoded strictly: a non-empty list of distinct codes, or the run stops. The common reader is not changed. |
| R2 | The registry was checked by substring, so "1253 bars" passed. The identity publication was not verified. A broken join could produce clear, empty universes. Changed split outcomes cleared against an old identity run. A candidate missing from the mappings became tier 0. | The registry SHA-256 is pinned. The identity report must hash to its `report_sha256`. Its `config_sha256` must equal `research_identity.CONFIG_SHA256`, its report must be complete, and its bound list must be its list. The episode roster must reconcile with the identity report (names, securities, statuses, duplicates, combined) and with the server's count of the names list. Each episode must have a valid interval. Each security must have exactly one canonical or sole code, with a known tier. A combined duplicate must be linked. If the split outcomes changed since the identity run, the run is diagnostic (`drift`) and never clear. A candidate absent from the mappings, or with a different tier, stops the run. The candidate rows must equal the independent per-tier count. |
| R3 | A duplicated 2:1 event became 4:1. A flat series "confirmed" 101/100. A jump before the last bar confirmed a later event. Corrupt receipts passed. | Every complete code's list must be proved by its accepted pages and its fetch receipt. That means: one accepted page per page index; code, part and HTTP 200; length and SHA-256 per page; strict Base64; strict JSON (no duplicate key, `YYYY-MM-DD` dates only); no repeated date in either list; and the receipt's rows, pages, bytes and SHA-256. Any failure makes the code's coverage unknown. A jump confirms an event only if it can be told from no adjustment (\|ln factor\| above 2%) and the event has a valid observation on each side. A ratio that is not split-like (reduced p/q with min(p, q) > 10: 104/100, 1281/1000, which are spin-offs in the provider's split field) goes to `review` and is never applied. |
| R4 | A float product could not be recovered as an exact tie, so the wrong security took seat 1,500. MAIN inherited WIDE's exclusions. A code that only filled a gap renamed the security. The calendar was checked by month labels only. Detail rows were not checked. | Dollar volume is exact, built from the shortest decimal text of each stored number: `CAST(CAST(x AS STRING) AS BIGNUMERIC)` in BigQuery and `repr` here (checked in BigQuery: `5.02 x 10,000,000 = 50200000`). Medians are kept and stored as `n/d`. Exclusions are counted per tier and per universe. A security is labelled by its canonical or sole code. Observations must fall inside episode dates. The calendar must hold 252 sessions before the first formation and a session after October 2026. Each formation must appear once in each universe. A window's detail must hold exactly its valid sessions, each once, inside its 63 sessions, from its own codes. |
| R5 | The run row could follow lost or changed eligibility rows. | The split checks and the eligibility rows are read back by run id and compared by count and digest. Only then is the run row written, carrying those digests and `bound_sha256`. The run row is then read back as well. The artifact says `recorded: true` only after a verified publication. |

The two original tests that change their expectations: V2 (`1.05/1` is now `review`) and V3 (exact decimal source).
New tests: V2 spin-offs; V3 exact decimal; V6 receipts; and V12, which covers episode dates, five faults in the identity publication, the run-row read-back, the recorded flag, and REST text in the digest.
Totals: 50 + 33 tests in this PR's two files; 352 across the research suites.

Consequence to report: every split-field spin-off (for example 104/100 in 2019) leaves its code unresolved before
the event. A large name with a spin-off will therefore be a contender for every formation before that date, which
withholds clearance. The way out is to bound such a name's median between its two treatments (factor applied or not) and
treat it as a contender only when that interval straddles the cutoff. This was proposed to ChatGPT, not built.

## ChatGPT's recheck of 7e57754f (HOLD: 9 of 10 new regressions failed)

ChatGPT sent its zip `TFB_1299_7e57754f_review.zip` (SHA-256 07aea6c4...85ccdd28). It contains
`tests/test_research_volume_review_7e57754f.py` (received with SHA-256 581c92fc...). Its README asks for one change if the event query
starts computing predecessors in SQL: update the adapter in `test_disjoint_price_windows_cannot_create_a_jump`. That one adapter
was updated as asked. It now asserts that the late event's row carries its true predecessor from the complete series. Every
assertion is unchanged.

| Ref | Defect | Fix |
|---|---|---|
| R2 | The candidate count matched in total while the tiers changed, e.g. (2, 2) became (1, 3). | Candidate rows must equal the independent count tier by tier, per formation. |
| R2 | A security drew on another security's code, borrowing its split chain. | Every code of a candidate must be its security's own: canonical or sole, or a combined duplicate. |
| R2 | The run column's `clear` could override the hashed report. | The report's `clear` must be a boolean equal to the column and to "no quarantined episode". Otherwise the run stops. |
| R3 | Two disjoint ±40-day slices made a second 2:1 jump. | The event query takes each row's predecessor with `LAG` on the code's complete accepted series before the date filter. The matcher uses those predecessors and counts only observations on actual bound sessions, so a Saturday bar never confirms a Monday event. Checked live: NVDA's 2024-06-10 row has predecessor 2024-06-07 and implied factor 10.000000007. |
| R3 | `NaN` was accepted in an extra JSON field. | `parse_constant` rejects NaN and ±Infinity. |
| R5 | A changed `bound_sha256`, report body or `clear` flag still read back as recorded. | The whole run row is read back. Every field must equal the one written, and the bound and report bodies must hash to their columns. |

Totals: 53 + 33 + 10 = 96 tests in this PR's three files.

Spin-off intervals (ChatGPT agreed, as a separate prospective change): bound each uncertain factor between 1 and 1/r,
take the 32nd of 63 at both ends, decide membership jointly (weakest selected lower bound against the strongest excluded
upper bound, with the alphabetical tie-break), store both bounds, and carry the uncertainty into Track B's ties (B6).

## Not yet

- Step 3 (`research_identity`) has not published yet, so this step stops with "an input table is not there yet" until it does.
- Official evidence for ticker changes (priority 1) is the next build.
