# archive_to_bigquery 1.4.0: when a capture was finished

Date: 22 Dec 2026. Asked for by ChatGPT in its review of `paper_recommendations` 1.3.0.

**Why.** The archive stamps `captured_at` once, before it reads the first tab. A second run on the same day replaces the day's partition. So neither the stamp nor the partition can prove later that a page had been read before a market opened.

**What.** After the load of `Global_Markets` and of `Market_Leaders` is done, one row is appended to the new table `capture_completions`:
- the page, the partition and `captured_at`;
- `completed_at`, the end time of BigQuery's own load job;
- the row count, the number of distinct symbols and a digest of every cell;
- `replaced`: the captures that the partition held just before this load, or null when that could not be read.

**Rules.**
- Rows are only appended. The job id is fixed by the capture, so no row is written twice.
- `content_digest_sql()` computes the same digest in BigQuery from the stored rows. The two were compared on three awkward rows (empty row, empty cell, non-Latin text) and on a real header row, and they agree.
- An end time earlier than the capture's own stamp is refused.
- The number of symbols is counted as `v_universe` counts it. The two agree on all 53 days since 30 Oct. A page without a Symbol column counts 0.
- The row is tried twice, under the same job id.
- If the row cannot be written, the run prints a warning. The day's copy is already loaded, and the exit code does not change.
- `TFB_BQ_COMPLETIONS=off` stops the new rows.

**Not changed.** The tabs, the day's copy, the workbook (read only) and the coherent publisher, which is off.

**Tests.** `tests/test_bq_archive.py`, section A9.
