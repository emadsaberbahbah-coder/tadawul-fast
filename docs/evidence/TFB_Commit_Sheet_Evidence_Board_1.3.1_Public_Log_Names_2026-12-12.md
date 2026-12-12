# Commit sheet: the Evidence Board's public run log counts its names and does not list them (evidence_board 1.3.1, 12 Dec 2026)

Found while reading back evidence_board 1.3.0 on its first run (run 48962721936, 12 December 2026, 10:21 UTC).

## Why

Each build of the Evidence Board printed one `NAME <symbol> ...` line for every name on the board and one `SR-SHADOW <symbol> ...` line for every name of the Saudi shadow list. The repository is public, so its run logs are.

The board's names are the day's picks and the engine's INVESTABLE names. Some of those are names the account holds: in that run, two of the eight. The lines did not say the account holds them, and nothing else about the account was printed. The owner's standing rule is stricter than that: a public log names no holding at all. The other pages' logs were brought under the rule earlier (the Today Action Plan since its 1.8.2, the sync and the tracker in December); this one had not been.

## What changes

**`scripts/evidence_board.py` 1.3.0 -> 1.3.1.**

- `log_detail()`: `TFB_EVIDENCE_LOG_DETAIL` = `on` | `off` | `auto`. The default, `auto`, lists the names only when the run is not on GitHub Actions. This is the rule and the wording of the Today Action Plan's `TFB_TAP_LOG_DETAIL`.
- Without detail the two blocks are two lines:
  - `NAMES 8 on the board: 0 of today's plan, 8 by shadow score`
  - `SR-SHADOW 10 name(s)`
- With detail (a run by hand off GitHub Actions, or the setting `on`) the lines are the 1.3.0 lines, one a name.

**What does not change.** The page, the ledger and every figure are identical with and without detail. The STATE, EDGE and STABILITY lines name no stock and are unchanged. The workflow is unchanged: the default applies. No query, pick, level or decision changes.

## Checks

- `tests/test_evidence_board_v131_log_names.py`: 9 functions, 26 cases. The setting in each spelling and on and off GitHub Actions; a public run (two count lines, no symbol anywhere in the log, the counts add up and match the plan's picks); the setting `off` anywhere; a run by hand (the 1.3.0 lines, one a name); the setting `on` on GitHub Actions; the page and the ledger identical either way; every other log line identical; the counts without a plan; version, header and pins.
- 16 undo checks, each removing or reversing one part of the change and run from source with no cached bytecode: 16 fail a test.
- Whole suite: see the pull request.

## Read-back after the merge

The next build of the board on GitHub Actions: one `NAMES ...` line, one `SR-SHADOW ... name(s)` line, and no line of the run that names a stock.

## Not in this change

Run logs already written stay as they are on GitHub; removing old logs is the owner's decision (the 11 December review advised leaving them). The other scripts that read the archive were not re-read for this rule here; that sweep is the privacy item of the 12 December review's list.
