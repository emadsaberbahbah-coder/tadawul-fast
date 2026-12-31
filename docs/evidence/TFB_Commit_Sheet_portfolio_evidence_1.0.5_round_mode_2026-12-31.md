# portfolio_evidence 1.0.5: a number is not an unreadable report (31 Dec 2026)

**What was wrong.** The scheduled Portfolio Evidence run stopped on 30 Dec (run 52778196606, at e963e3e5) and on 31 Dec (run 52989292436, at 6b564b21) with "a committed run's report is unreadable", in the check that a decision record and the run that made it agree, before anything was computed or written. The run of 29 Dec (52556274864) at the commit of the 30 Dec run had succeeded. Its report is JSON; the archive query that reads the committed reports asked `SAFE.PARSE_JSON(report) IS NULL`, and BigQuery's default number mode, exact, is an error on a number it cannot keep without loss of precision. That report carries one number it refuses: a return of -4.132965. Every later run would have stopped the same way.

**What changes.** One expression in `sql_decision_claims()`: `SAFE.PARSE_JSON(report, wide_number_mode => 'round') IS NULL AS report_unreadable`. The script is 1.0.5 and its pin in `scripts/verify_deployment.py` follows.

**What does not change.** The round mode is on the readability check and nowhere else. The decision claim is still taken from the stored text (`JSON_QUERY(report, '$.periods.forward.audit.decision_recorded_at')`), so nothing of it is rounded. Text that is not JSON is refused in either mode and still stops; a claim without a readable clock still stops; a run that reported a decision without its record still stops. No stored row, report or digest is written again, and no table is touched by this change. No setting, switch or workflow changes.

**Not a parent of the operating registry.** `scripts/portfolio_evidence.py`, `scripts/verify_deployment.py` and the test file are not among the 36 parents of `config/operating_registry_v1.json` 1.0.0. On this branch all 36 parent digests equal the registry's, and the registry file is byte for byte the frozen one (sha256 284e185c…cb45).

## Read on the archive, 31 Dec 2026 (read-only)

| JSON number | exact (default) | round | round reads it as |
|---|---|---|---|
| -4.132965 | refused | read | -4.1329650000000004 |
| 4.132965 | refused | read | 4.1329650000000004 |
| -4.132964 | read | read | -4.132964 |
| 0.1 | read | read | 0.1 |
| text that is not JSON | refused | refused | |

The eight committed reports (18 Dec to 29 Dec): the stored `report_sha256` equals the SHA-256 of the stored text for all eight; in round mode all eight are readable; in exact mode seven are, and the report of 29 Dec is not; its only number that exact refuses is the one above. No report carries a decision claim (the forward record is held in all eight) and there is no decision record, so claims and records agree: none on either side.

The query exactly as 1.0.5 writes it returned eight rows, each readable, each without a claim. `check_decision_origin` on those rows passes; on the same rows as 1.0.4 flagged them it stops with the message of the two failed runs.

## Tests
`tests/test_portfolio_evidence_v104.py`, the section "1.0.5 a number is not an unreadable report": the query has one parse, in round mode, on the readability check, and the claim and the clock are projected as before (fails on 1.0.4); a report holding the literal -4.132965 is read, with and without a decision, as the projected row and as the row carrying the whole report; controls that still stop: a row flagged unreadable, text cut short, a malformed number, JSON that is not a report, a malformed claim, and five clocks that are not clocks. The assertion of the old query text in the same file is the one line of an existing test that changes.

**Not done here.** The whole script without `--write` needs the archive's credentials, which only the workflow has: a manual dispatch of the Portfolio Evidence workflow on this branch with write left unticked makes the report and records nothing.

**Rollback:** git revert.
