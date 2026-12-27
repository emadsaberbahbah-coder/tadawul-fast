# release_decision_feed 1.6.1: a read that meets a busy workbook is read again (27 Dec 2026)

**What happened.** Run 52050144758 (page sync of 27 December, 03:23 UTC) ended red at one step: the writer-start supersede read the key block and Google Sheets answered HTTP 409, "The operation was aborted". The script's list of passing answers had no 409, so the first such answer ended the run as `layout_fault`, and the recovery of the market pages after it was skipped. The release run of 04:32 UTC published normally.

**Why it is a passing answer.** `scripts/sheets_backoff.py` 1.1.0 knows it since 6 December (`is_conflict`): the workbook is busy and the request was not carried out.

**What changes.** A READ that is answered 409, by the HTTP status of the answer and not by its words, has two more tries, after 30 and 60 seconds: the tries and waits of a read that got no answer (1.5.1). It holds for the release read, the supersede read and the last read before the write.

**What does not change.** No write is tried again. Three such answers in a row still end in exit 3 with no write. Before each new try of the last read the release is accepted again from the start, and the deadlines are looked at on the comparison read itself (1.6.0), so a wait buys no time. Every other fault, wait, value and result is as it was. The file is not one of the parents of the operating registry.

## Tests
`tests/test_release_busy_read_v161.py`: 25 cases (the rule; the other 4xx answers; the Google client's own error; zero to three such answers in the supersede read; one to three in the release read and in the last read before the write; writes that are answered 409; a release whose window ended during the wait). Nine deliberate faults, all caught; one of them, a number in the text taken for the status, survived the first round and has its case now. The other release suites and the audit read suite pass, with the version in their pins moved.

**Rollback:** git revert.
