# Commit sheet: no uploaded verdict names a holding (finalize_decision_publication 1.2.2, audit_full_refresh_coverage 1.3.6, 11 Dec 2026)

Found on 11 December while starting the release-feed item of that day's review. It is a privacy fault, so it was built first and on its own. Built under the owner's standing instruction to go ahead with the recommended step. Merging is the owner's.

## Why

The repository is public. So are its run logs, its run summaries and the files its workflows upload.

Every sync ends with a final verdict. `finalize_decision_publication.py` writes it to `final_decision_publication.json`, and the workflow then does three things with that file:

| Outlet | Where |
|---|---|
| uploads it | artifact `final-decision-publication-<run>`, kept 30 days |
| renders it into the run summary | `scripts/render_audit_summary.py` |
| the release run copies it key by key into its own result | artifact `release-decision-feed-<run>`, kept 30 days |

Up to 1.2.1 the verdict held the coverage audit's raw payload. That payload carries:

- `active_holdings`: the symbol of every holding, on every sync, clean or not;
- the portfolio page's symbol lists (`missing_portfolio`, `extra_portfolio`, `missing_qty`, `missing_cost`, `duplicates`);
- its failure and warning lines, which name the symbols (`active ledger symbols missing: <symbols>`).

So the uploaded verdict of every sync listed the portfolio, and a sync whose portfolio coverage failed also named the holdings concerned in its public run summary.

The coverage audit's own printed and uploaded report has been in a public form since 1.3.4 (5 December). The note of that change says the callers that read the audit in-process "see exactly what they saw before". One of those callers wrote what it saw to a public file.

## What was read first

- The code path, end to end: `coverage.Report.payload()`, `finalize.run()` (stores the payload under `audits.coverage`), `finalize.main()` (writes the whole result), `daily_sync.yml` (upload, summary), `release_decision_feed.run()` (copies every key of the verdict but two), `release_decision_feed.yml` (upload).
- Who reads the coverage payload after the verdict stores it. The release's acceptance reads its `summary` only. The summary renderer reads `summary` and each page's `failures` and `warnings`. Nothing reads the symbol lists.
- The coherent archive builds its own copy of the two audits and writes none of it out. It is not affected and not changed.
- A reproduction with the production code and invented symbols: the verdict held the list, and the rendered summary printed the failure lines with their symbols.

An uploaded file of a real run could not be opened from the build session (its storage host is not reachable from there), so the fault is shown by the code and by the reproduction, not by a real file. The owner can see it in a minute: any sync run, Artifacts, `final-decision-publication`, the key `active_holdings`.

## What changes

**`scripts/finalize_decision_publication.py` 1.2.2.** The verdict stores the coverage audit in its public form, `coverage.public_payload(...)`: the holdings list becomes `{count, sha256}`, the symbol lists become counts, and the lines keep their wording with a count in place of the symbols. One line of code, at the point where the payload is stored. Every check before it reads the audit's report object, as before.

**`scripts/audit_full_refresh_coverage.py` 1.3.6.** Two gaps in the public form itself:

- On the portfolio page a symbol that stands twice is a holding. `duplicates` and the line `duplicate symbols: <symbols>` were printed as they were. For `My_Portfolio` they are now a count and a counted line. A market page's duplicates are printed as before: they are not holdings, and the names are what makes the line useful.
- A second pass over a report that is already public changed it (the count became the number of words in the public sentence, and the holdings digest was digested again). It now changes nothing.

`release_decision_feed.py` is not changed. Its result is public because the verdict it copies is.

## What does not change

- The audits, their rules and floors, the verdict, its exit code, the blocker it publishes.
- `Report.payload()`: the report the audit judges with still names what it found.
- The release decision. A test runs the release's acceptance on the public verdict and on the raw one, clean and failing, and gets the same answer.
- Every field of every page other than the private lists and lines. A test compares them one by one with the raw report.
- The decision audit's payload.

## Limits

- **The files already uploaded stay as they are** until they expire (30 days) or are deleted. Deleting them is the owner's decision.
- This closes the verdict and what is made from it. It is not a sweep of every file every workflow uploads; that sweep is the next step.
- The count of holdings and a fingerprint of the list stay in the file. The fingerprint lets two runs be compared; it does not give the symbols back, though a reader who already guesses the exact list can confirm the guess.

## Tests

- `tests/test_public_verdict_privacy.py`: 8 cases, invented symbols. The auditors' report objects, the verdict, its `main()`, the summary renderer and the release's acceptance are the production code.
  - a holding that stands twice on the portfolio page is counted, a market page's duplicate is named;
  - a second pass changes nothing; odd shapes are left alone;
  - the verdict names no holding, clean (every sync) and failing; its exit codes, blockers, summary, decision payload and every non-private page field are the raw report's;
  - the file `main()` writes, what it prints, and the run summary rendered from that file name no holding, and the summary still shows each failure with its count;
  - the release's acceptance gives the same answer on the public and the raw verdict;
  - a coverage audit that ended on a fatal is reported as before.
- The suites around the two scripts pass, with their version pins moved: 395 cases in nine files.
- Every test file that touches the changed scripts or `ci.yml`, 147 files: 3,584 passed, 27 skipped, none failed.
- The whole suite: 9,810 passed, 61 skipped, and one failure that is the build sandbox's own (a library one patch version behind the pin, in `tests/test_security_pins_libsmoke_20261013.py`; the pinned CI lane passes it).
- 17 mutants of the new code, from a green base: all fail a test.
- `ci.yml` 1.1.159 runs the new file beside the public-log privacy suite.

## For the owner

1. Merge. Nothing to set. The next sync uploads a verdict with counts.
2. Read-back: in the next sync's `final-decision-publication` artifact, `audits.coverage.active_holdings` is `{"count": N, "sha256": "..."}`.
3. Decide whether the artifacts and logs of past runs are to be deleted.
4. Rollback: `git revert`.
