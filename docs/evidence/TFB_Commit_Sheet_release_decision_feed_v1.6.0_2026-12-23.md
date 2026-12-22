# release_decision_feed 1.6.0 - the last read before the write is tried again too

- **Why:** on 22 Dec (12:14 and 12:53 UTC) two accepted releases ended `compare_and_set_read_failed`: the read just before the write got the Sheets per-minute quota answer (HTTP 429). The run's first read waits that out; this one did not, and the feed stayed held until 17:42 UTC.
- **Change:** that read is tried again under the first read's own rule and waits (quota: twice, 65 s; time-out: twice, 30 s and 60 s; another transient fault: once). Before each new try the run probes for a production run in flight (defer) and checks that the release window has not ended (refuse, `release_window_ended`).
- **Unchanged:** the values compared are those of the run's first read; a changed cell is refused. A write, its readback and a changed cell are never tried again. Every audit, gate, grammar and exit code.
- **Tests:** `tests/test_release_write_reread_v160.py`. **Rollback:** git revert.
