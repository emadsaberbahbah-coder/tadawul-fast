# Commit sheet — plan-ledger backup verifier 1.0.0 and plan-ledger archive 1.0.0 (1 Jan 2027)

## Why

The Daily Plan keeps its ledger on the hidden workbook tab `_Daily_Plan` and keeps 30 days of it.

The private plan table (`paper_book_plans`) copies the tab every day, but only 16 of its 29 columns. The 13 others are: Source Render, Name, Market, Sector, Alloc SAR, TP1, TP2, Risk SAR, Score, ROI 12M %, Waiting For, Last Price and Filled. They exist in the workbook and, for the few sessions that have one, in the day's decision receipt. When a day drops out of the 30, its 13 columns are gone.

The nightly workbook backup exports the whole workbook, and a monthly copy is kept for twelve months. Its restore test asserts the core tabs only. Nobody had read whether a kept backup holds the hidden ledger tab with all its columns.

The rows of 8 December leave the live tab after 7 January.

ChatGPT's review of 1 Jan approved one pull request with two isolated parts: a read-only verifier for the January monthly backup, and a separately disabled writer for a ledger table of its own.

## Part 1 — `scripts/plan_ledger_backup_verify.py` 1.0.0 (read only)

It reads one backup, pinned in `config/plan_ledger_backup_pin_v1.json`, and writes nothing.

**The pin.** The January 2027 monthly copy:
- its name;
- the SHA-256 of its object id (the id itself is not published);
- its size, 88,438,278 bytes;
- its creation time, and a last change equal to it;
- the first 16 hex digits of the SHA-256 of its bytes, taken from the public log of the backup run that made it.

Not known until the first read: the full SHA-256, the MD5, the store's version number and the head revision. The verifier prints them (the revision as a digest). The pin accepts all four as optional keys and enforces each one that is present, so a second reviewed change can freeze them.

**The checks, in order.**
1. **The object.** The store lists exactly one file of the pinned name, and it is the pinned object, unchanged since it was made.
2. **The bytes.** Read once. Size and SHA-256 are the pinned ones, and SHA-256 and MD5 equal the store's own where the store gives them.
3. **The tab.** The ledger tab is in the file with exactly the 29 headings, no row after an empty row, no value beyond the 29 columns, and every row with its plan date, cut time, kind and symbol. Its plan dates are the pinned ones: 1 to 31 December, 31 of them. The log prints how many cells of each column are filled.
4. **The pinned day.** 8 December holds 20 rows, one of them a pick, counted as the plan table counts them.
5. **The plan table.** The backup is parsed by the plan table's own parser (`paper_book.parse_ledger`). It must hold exactly the rows of the table's snapshot of 31 December, which was taken about 21 hours before the backup, with the same cut time, cut quality, rank, currency, entry, zone, quantity, stop and labels. Labels are compared by digest and never leave BigQuery as text.
6. **The receipts.** For the five sessions that have a sealed decision receipt (24, 28, 29, 30 and 31 December), the backup's rows of the day must be the rows the receipt froze at the cut, in their order, in all 24 columns that no later run writes. This is the only independent record of the columns the plan table drops.

The verifier does not require the backup to hold the rows of a later snapshot. It does require the rows of the earlier one exactly, no row more and none less. That is stricter than a comparison of fields alone, and it rests on the December record: see "Read before the build".

**What a pass does not show.** For the days without a receipt, the 13 columns are shown to be present and filled, not to be right: no second record of them exists. And nothing is verified until the script has run.

**Safety.**
- The store is reached through a session that refuses every method but GET. Signing in is the auth library's own request to the token service.
- BigQuery is asked two SELECTs through `evidence_board.bq_query`, which refuses anything else.
- The workbook is not opened. No folder, file, tab, table or artifact is created, and `_Run_Log` gets no line.
- The existing restore-test entry point is not used: it can create a folder and append to `_Run_Log`.
- The downloaded copy lives in the runner's temporary directory and is removed when the run ends.
- The log holds counts and digests only: no symbol, price, label or row.
- Exit codes: 0 = every check passed; 1 = at least one did not; 2 = it could not be read.

**Workflow `.github/workflows/plan_ledger_backup_verify.yml` 1.0.0.** Manual dispatch only, no schedule, `contents: read`, no artifact. Nothing reads its result. It has not been dispatched; a dispatch is a separate reviewed act.

## Part 2 — `scripts/plan_ledger_archive.py` 1.0.0 (writer off, called by no workflow)

A table of its own, `plan_ledger_snapshots`, for the ledger as a whole. The generic page archive is not the place for it:
- it names a table after a tab with the leading underscore dropped, so the ledger would take the table name of the visible Daily_Plan page;
- it stores a tab as a page, with no check of its headings or rows;
- its tab list also drives the coherent snapshot and the completion records of other jobs.

**Taken only when whole.** Exactly the 29 headings, no row after an empty row, no value beyond the 29 columns, and every row with its plan date, cut time, kind and symbol.

**A snapshot** is every row with:
- its 29 cells as text and its sheet row;
- the cut and status times as the plan wrote them;
- the capture time;
- a digest of the row as written;
- a digest of the whole snapshot.

**The labels are kept apart.** The Labels cell carries the labels of the registered trial and of the other paper arm, and every gate's reason. In the table it is not among the cells: cell 23 of `cells` is always empty, and the cell as written is in the column `sealed_labels`. No open column tells which rows are in the trial. The row digest is of the row as written, labels included. This is a separation by column, not an access control. The log never prints a label.

**Read-back.** After the one load job, BigQuery is asked for the stored rows of the capture. The row count, every row's digest recomputed from its stored cells, and the snapshot's digest must all be the snapshot's own. The same snapshot is never loaded twice. A load that fails or gives no answer is not tried again.

**Off.** Without `--write`, or with `TFB_PLAN_LEDGER_ARCHIVE` other than `on` (the default is off), nothing is created or loaded. No workflow calls the script or names the switch, and the frozen operating registry does not know either. Turning the writer on is a separate reviewed change.

**Isolated.** The writer imports nothing from the verifier, and the verifier nothing from the writer. Each holds its own list of the 29 headings, and a test holds each list equal to the Daily Plan's.

## Read before the build (private tables, counts only)

- The plan table's snapshot of 31 December: 515 rows over 31 plan dates (1 to 31 December), no key twice; 8 December = 20 rows, one pick.
- Across the December snapshots, no ledger row of a day was added or removed after that day's snapshot, and none of the compared fields changed.
- Five sessions have a sealed receipt with the day's rows as first cut, 28 columns, every cell text, 57 rows together.
- Those 57 rows agree with the plan table on every compared field. So the two existing records agree with each other; the backup is the third, and it has not been read.
- The digest BigQuery computes for a row (`TO_HEX(SHA256(ARRAY_TO_STRING(cells, '\x1f')))`) equals the script's own, on text with Arabic letters, quotes and a backslash. The script's read-back SQL was run on three invented rows and returned the script's snapshot digest.

## Tests

- `tests/test_plan_ledger_backup_verify.py`: 40 tests. Three of them open a workbook file and need openpyxl.
- `tests/test_plan_ledger_archive.py`: 19 tests.
- Every symbol, price and label in them is invented.

`ci.yml` 1.1.241:
- both files run in the lean job, where the three openpyxl cases skip;
- one new step of the blocking data-engine job runs the verifier's file again with openpyxl installed.

No other step changes.

## Not in this change

- No dispatch of the verifier.
- No download of the backup.
- No table, no load, no writer activation.
- No repository variable and no change to a frozen file.
