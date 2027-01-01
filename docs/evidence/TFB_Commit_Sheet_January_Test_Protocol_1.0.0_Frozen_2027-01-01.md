# January test protocol 1.0.0: frozen (1 Jan 2027)

**For review. Not to be merged without the reviewer's ruling on the questions below.**

**What this is.** The January test is a paper experiment (config/january_test_protocol_v1.json): two rankings of the same covered set of US shares, each held as a 12-name paper book for 20 NYSE sessions, twice. Its capture seals only while the protocol's status is `frozen`. The plan of 15 Dec was to settle the open points from the dry runs of 16 to 19 December and freeze the protocol as 1.0.0 before 31 December. That freeze was not made. The window of cohort 1 opened on 31 Dec 21:00 UTC and closes on 4 Jan 12:30 UTC; since then every scheduled run stops with `refused: cohort 1 is in its window and the protocol is not frozen` (three so far: 53050349988, 53084598326, 53102871638). The protocol's own rule: no seal in the window means the cohort is not run, and the second cohort needs the first seal.

**What changes.** Two fields of the protocol file: `version` 0.9.3 to 1.0.0 and `status` draft to frozen. Nothing else: a test turns the two fields back and finds the SHA-256 of the draft the dry runs used (4b2fae8d…0199f). No rule, number, date or factor differs. No script, workflow, setting or table changes.

**Readiness, as read on 1 Jan.**
- The dry runs. Six, all complete, none with a failed request: 15 Dec (two), 16, 17, 18 and 19 Dec. The last two ran under protocol 0.9.3 and script 1.1.0, in 12 and 23 minutes against a limit of 2.5 hours. Funnel of the last one: 7,486 names listed, 2,036 inside the prescreen band, 1,232 eligible, 1,016 covered, 884 ranked. The five counts moved by less than one percent across the four full runs of 16 to 19 Dec.
- The code. `scripts/january_test_seal.py`, `scripts/capture_safety.py`, the protocol and the workflow are byte for byte those of the last dry run (commit 5727bb81).
- The open points of 15 Dec (the fundamentals filter in one request, the exchange labels, the funnel counts and the duration) are answered by those complete runs.
- The calendar. NYSE's closures are frozen by value through December 2027; 1 Jan 2027 is among them, so the last completed session stays 31 Dec until the close of 4 Jan and the price date found equals the cohort's.
- The scheduled job runs with `--write` every two hours on 1 to 3 Jan and hourly on 4 Jan until 11:17 UTC.

**What must be disclosed if it is frozen now.**
- The freeze is later than planned: after the window opened, before its deadline.
- Nothing was captured, reserved or ranked for the cohort's price date before the freeze. The capture tables hold no row after 19 Dec. A refused run reads the list of existing seals and stops: no universe list, no provider request, no write.
- No dry run was made inside the window, and none should be: it would rank on the cohort's own price date before the seal.
- The first seal is the first capture ever taken on days the market is closed. The rules are dates, not clocks, but no dry run covered that case.

**Not a parent of the operating registry.** The protocol and the seal script are not among the 36 parents. `scripts/capture_safety.py` is one of them and is not touched. On this branch all 36 parent digests equal the registry's.

**What the reviewer is asked.** Whether the experiment is still wanted as registered; whether a freeze after the window opened is acceptable with the disclosures above; and the latest time a merge may happen given the rule against merging on a session day between the cut and the receipt (4 Jan is the first paper session of record).

**If it is not frozen.** Cohort 1 is not run and the test cannot be completed as registered. The scheduled runs keep stopping red until the deadline and are idle after it.

**Rollback:** git revert before a seal exists. After a seal, the protocol's own rule applies: a seal is never replaced.
