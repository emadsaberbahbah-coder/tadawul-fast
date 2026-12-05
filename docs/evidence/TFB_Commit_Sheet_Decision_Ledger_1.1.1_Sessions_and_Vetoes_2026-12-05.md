# Commit sheet: decision_ledger 1.1.1 [SESSIONS-AND-VETOES]

Date: Sat 5 Dec 2026, afternoon, Riyadh.

Observe only, as 1.1.0. The ledger's layout and keys do not change (`LEDGER_VERSION` stays 1.0.0); 1.1.1 changes the
label-stability part of the Decision_Ledger page. No Render deploy: the script runs in GitHub Actions after each
archive run.

## Why

Outside review by ChatGPT, 5 Dec 2026, findings 3, 4 and 5, on the 1.1.0 part merged that morning:

- (3) the 2-of-3 figure tests another question than it seems: a step was a snapshot day, weekends and holidays
  included, and the shadow label could keep a name that another gate held that day;
- (4) the exit causes: a growth score that ROSE 8 points counted as "growth", and an exit with a missing score was
  called "on the line";
- (5) a ledger day's prices are not the New York close.

Each was checked on the ledger the same day (independent queries on BigQuery, 31 Oct to 4 Dec, the tradable US names
of the Global_Markets page):

| Check | Result |
|---|---|
| Ledger days and US sessions | The 35 ledger days are 23 US sessions. A Saturday, Sunday and Monday snapshot all read Friday's session (the snapshots are taken in the New York evening, after the close). The session of 2 Dec has no snapshot. |
| Persistence of today's label | Counted on sessions: still INVEST the next session 362 of 583 (62%), 3 sessions later 230 of 575 (40%). Counted on ledger days, as 1.1.0 did: 68% and 49%. The replays of the same session inflated the figure. |
| The label with no new session | The same session read again changed a label 134 times (70 came to INVEST, 64 left). In 75 of them the growth score moved 8 points or more (about 20 on average): revenue, margins and the growth field took another value while the declared provider stayed the same. Only 85% of INVEST labels survive a replay with no new prices. |
| Where the quotes were taken | On 9 of the 35 ledger days the median quote time was about 14:50 New York, 70 minutes before the close (6 of them are the snapshot of their session). |
| The shadow label and other gates | The 2-of-3 count alone kept 11 name-sessions that another gate held that session or that had left the tradable list (3). With the rule of 1.1.1: still on the next session 440 of 564 (78%), 3 sessions later 265 of 558 (47%). |

The 1.1.1 code, run on the real labels of the 171 names that read INVEST at least once (their symbols left out) and
on the real snapshot and quote times, reproduces the sessions, the persistence, the shadow-label, the gate and the
replay counts above exactly; the growth and field figures come from the independent queries.

## What changes on the page

**(a) Label stability per US session.** The NYSE calendar for 2026 and 2027 (holidays and 1 p.m. closes, read from
nyse.com) decides the session a snapshot reads: the latest session whose close is at or before the snapshot. A
session's snapshot is the last one taken after its close (the one read before the next open); its other ledger days
are replays and are not steps. "The next session" is the next session with a snapshot; the sessions without one are
listed. Beside each session's snapshot: where its quotes were taken (after the close, or from HH:MM New York before
it), and a line counting the sessions decided on quotes taken before the close.

**(b) The label without a new session (new).** Per session read more than once: how many labels changed between its
snapshots, how many came to INVEST and how many left, how many with the growth score moving 8 points or more, how
many with another price.

**(c) The shadow label ends at any other gate.** "INVEST on 2 of the last 3 sessions" keeps a name only when, that
session, the name is in the tradable list and nothing but the Conservative gate holds it. The names the count alone
would have kept are shown beside it ("2 (2 held by another gate)"), and in today's table with what holds them.

**(d) The exit causes.** Only a growth score that FELL 8 points or more is "growth"; a rise cannot have held a name
back. When a figure needed to read a cause is missing and no cause was found, the cause is "unknown", not "on the
line". The cause table has six rows.

The run log gains the counts of (b), the gate count of (c), the sessions with quotes before the close and the
sessions without a snapshot (counts only, never a symbol). The part's read starts 40 calendar days back (it was the
22nd ledger day back) and carries one more column per day: the median quote time of its tradable US names.

## What this says about the build order

The review's third decision ("fix the fundamentals value of record before smoothing") is confirmed by (b): 75 of the
134 label changes with no new session came with the growth score jumping on a change of revenue and margins. A
2-of-3 label would hide those flips without removing their cause. The next step of the agreed order is the
fundamentals of record (observe first), before any change to the label.

## Checks

| Check | Result |
|---|---|
| tests/test_decision_ledger_v111_sessions.py | new, 52 passed |
| tests/test_decision_ledger_v110_stability.py | 1.1.0's tests of the read, the parse and the step functions; four expectations follow the new rules (a growth rise, two unknown causes, a name gone from the list); the page and run tests moved to the 1.1.1 file |
| tests/test_decision_ledger.py and the other readers of the ledger (adaptive_book, selection_scenarios, scoring) with the 39 test files that read `ci.yml` | 903 passed, 2 skipped |
| Hand mutants of 1.1.1 | 34 of 34 caught |
| ruff `E9,F63,F7,F82` | clean |
| `scripts/audit_repository_workflows.py` | errors=0 warnings=0 |
| The day rows of the new read on BigQuery | 35 days, each with its quote time; the session view gives 23 sessions, the gap of 2 Dec, quotes before the close on 6 decision snapshots |

Mutants caught: the close itself, the 1 p.m. close, a missing holiday, Saturday as a session, the first snapshot of a
session instead of the last, the order by day instead of time, weekend gaps, the gate rule (two ways), the gate
count, today's names without the rule, the growth rule (abs, strict), "unknown" (never, without the growth scores),
the replay thresholds (growth, price), a name gone on a replay, the replay order, the quote at the close, stale
quotes, the read's days (two ways), the count of quotes before the close, the replay filter, the quote of all rows,
the quote read from the snapshot time, the gate text, the shadow-only count in the log, a session read once, no gaps,
the version, a 2027 holiday, the shadow window.

## Cost

The same read as 1.1.0 over 40 calendar days instead of 22 ledger days: about 35 MB a run.

## Rollback

Repository variable `TFB_DECISION_LEDGER_STABILITY=off` (the page as in 1.0.0), or revert the commit (the page as in
1.1.0).

## Files

| File | Change |
|---|---|
| scripts/decision_ledger.py | 1.1.0 -> 1.1.1: the calendar, the session view, the replays, the quote note, the gate rule, the causes, the page part, the read's first day and quote column, the log line |
| tests/test_decision_ledger_v111_sessions.py | new, 52 tests |
| tests/test_decision_ledger_v110_stability.py | follows the new rules; page and run tests moved |
| scripts/verify_deployment.py | the pin: decision_ledger 1.1.1 |
| .github/workflows/ci.yml | 1.1.133: the new test file in the lean lane |
| docs/evidence/ (this sheet) | new |
