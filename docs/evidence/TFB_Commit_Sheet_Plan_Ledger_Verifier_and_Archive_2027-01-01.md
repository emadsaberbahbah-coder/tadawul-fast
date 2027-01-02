# Commit sheet — plan-ledger backup verifier 1.0.0 and plan-ledger archive 1.0.0 (1 Jan 2027, revised after the reviews of 6dee7951 and 9cd7e2f8)

## Why

The Daily Plan keeps its ledger on the hidden workbook tab `_Daily_Plan` and keeps 30 days of it.

The private plan table (`paper_book_plans`) copies the tab every day, but only 16 of its 29 columns. The 13 others are: Source Render, Name, Market, Sector, Alloc SAR, TP1, TP2, Risk SAR, Score, ROI 12M %, Waiting For, Last Price and Filled. They exist in the workbook and, for the few sessions that have one, in the day's decision receipt. When a day drops out of the 30, its 13 columns are gone.

The nightly workbook backup exports the whole workbook, and a monthly copy is kept for twelve months. Its restore test asserts the core tabs only. Nobody had read whether a kept backup holds the hidden ledger tab with all its columns.

The rows of 8 December leave the live tab after 7 January.

ChatGPT's review of 1 Jan approved one pull request with two isolated parts: a read-only verifier for the January monthly backup, and a separately disabled writer for a ledger table of its own. Its review of the first head (6dee7951) held the pull request: synthetic changes of a backup passed the verifier against unchanged evidence. Its review of the second head (9cd7e2f8) found those six closed and held it again for three gaps: the class of a receipt, the receipt side of the comparison, and the completeness of the archive. This sheet describes the third head. "What the reviews found" below lists each finding and how it is closed.

## The shared rule — `scripts/plan_ledger_shape.py` 1.0.0 (pure)

What a row of the ledger may hold, exactly. No file, no network, no clock, no import of another script. The verifier and the writer both judge a row by it, and neither imports the other.

- Plan Date is `YYYY-MM-DD`; Cut At is `YYYY-MM-DD HH:MM` on the plan date; Source Render and Status At are empty or such a clock.
- Cut Quality is VERIFIED or UNVERIFIED; Kind is PICK, PIPELINE or DIAGNOSTIC.
- Rank is a whole number from 1; Qty is empty or a whole number from 1. `40.0000003`, `1.9` and `040` are no whole numbers.
- Symbol matches the plan table's pattern as written; Ccy is empty or three capital letters.
- Every other number is empty or written plainly. `12.75x`, `1,275`, `1e3` and `012.75` are no numbers.
- A PICK has its entry, zone, stop, quantity, amount and risk, and waits for nothing.
- A PIPELINE row has no zone, stop, quantity, amount, target or risk.
- A DIAGNOSTIC row has its entry, no quantity, amount or risk, waits for nothing, and its labels begin with the technical-day label.
- A cell is text, a number or nothing. A date cell, a truth value and a cell that reads as a spreadsheet error are faults.
- A plan date never stands under a later one: the plan writes a new day's rows under the rows of the days before.
- A day is cut once: all its rows hold one cut time, one source render and one cut quality. No two rows hold the same plan date, kind and symbol.

These rules are a floor: they are the ones that held in every version of the Daily Plan since November 2026. Its ledger writer was read as of 30 November and of 8, 16 and 24 December to confirm that.

The module also names who may read what: the seven protected columns (Labels, Waiting For, Status, Status Reason, Last Price, Status At, Filled) and the 22 that ordinary research reads.

## Part 1 — `scripts/plan_ledger_backup_verify.py` 1.0.0 (read only)

It reads one backup, pinned in `config/plan_ledger_backup_pin_v1.json`, and writes nothing.

**Two acts, each asked for by name.**
- `--discover`: PIN DISCOVERY ONLY. One listing of the store. It checks that the file of the pinned name is the pinned object, and prints its version number and its head revision as a whole SHA-256. No byte of the file is read, BigQuery is not asked, and the run says "NOTHING IS VERIFIED".
- no flag: the verification. It is refused (exit 2, before any request) while the pin lacks the version number or the head revision.

**The pin.** The January 2027 monthly copy:
- its name, the SHA-256 of its object id (the id itself is not published), its size (88,438,278 bytes), its creation time and a last change equal to it;
- the whole SHA-256 of its bytes. The outside reviewer read all 64 digits in the audit file of the backup run that exported these bytes; the first 16 also stand in that run's public log. The monthly copy itself has not been read. The verifier compares the bytes it reads with all 64 digits, so a wrong digit fails the check;
- the ledger: plan dates 1 to 31 December, 516 rows, of which one diagnostic row on 26 December; 8 December with 20 rows and one pick;
- the plan table's snapshot by its date, its capture time and its run, and its 515 keys;
- the five receipt sessions, the kind of their body, the two seal kinds and their 57 rows.

Not pinned yet: the store's version number and the head revision. They are known from the store alone.

**The verification.** Steps 1 and 2 stop the run. From step 3 on every check runs and every fault is listed.
1. **The object.** The listing is read to its last page, and a listing the store calls incomplete is refused. Exactly one file has the pinned name, and it is the pinned object by id, size, times, version and head revision. Another object is not downloaded.
2. **The bytes.** Read once and never past the pinned size. Size and SHA-256 are the pinned ones. Other bytes are not opened as a workbook.
3. **The tab, read twice.** Once without the workbook library, row by row of the tab's own part: every row numbered once and in order, every cell placed once and in order. Once with the library, every row, whatever size the sheet declares. Then: the 29 headings, no formula, no error cell, no warning that is not on the list of harmless ones, no row after an empty row, no value beyond the 29 columns, every row in the ledger's form, no plan date under a later one, one cut and no repeated key per plan date, the pinned plan dates, the pinned 516 rows and the pinned diagnostic row.
4. **The pinned day.** 8 December holds 20 rows, one of them a pick.
5. **The plan table.** The backup's pick and pipeline rows are exactly the 515 keys of the pinned snapshot, on both sides, none twice. The cells as written are compared: cut time, cut quality and currency as text; rank and quantity exactly; entry, zone and stop by the plan's own rule for a number the workbook shows; labels by digest. The table's side is read as strictly: a value that is not an INTEGER or a FLOAT as BigQuery answers it differs.
6. **The receipts.** Each of the five sessions has exactly one receipt body that both expected seals name. That body says the pinned class and the pinned kind itself, exactly: `rehearsal` and `economic`. A missing class, any other class and a decision of record are all faults. Its layout is checked inside BigQuery before a cell is compared: 28 headings, each the ledger's own and compared by itself, and rows of 28 cells that are all JSON strings. The backup's rows of the day are the rows that body froze at the cut, in their order, in all 24 columns that no later run writes. A number is compared only when both cells are plain numbers as written: no comma, no leading zero, no blank. All five must reconcile, with 57 rows.

No forgiving reader is used anywhere. The plan table's own parser is no longer imported: it reads `12.75x` as 12.75 and fills a missing currency with a guess.

**What a pass does not show.**
- The receipts are the only second record of 11 of the 13 columns the plan table drops, and only for the five sessions. For every other day those 11 are shown to be in form, not to be right. A change of one of them that stays in form passes. (On a pipeline row four of the 11 must be empty, so seven are open: Source Render, Name, Market, Sector, Score, ROI 12M % and Waiting For.)
- Text is compared without the blanks around it, because both second records keep it that way. A number cell and a text cell that hold the same number are the same.
- Last Price and Filled are written by later runs. Nothing verifies them on any day. The same holds for Status, Status Reason and Status At.
- The one diagnostic row has no second record. It is shown to be in form and counted.
- The same number written with one more zero after the point (12.5 and 12.50) is the same number, on both sides, in the columns compared by what the workbook shows. Rank and quantity are compared exactly.
- In those columns the plan's own rule for a shown number (`plan_publication.same_cell`) also accepts a small difference: at most one part in a hundred million of the value, and never less than 0.00000001. 12.5 against 12.50000001 passes; 12.5 against 12.500001 does not. The workbook shows about ten digits of a number.
- The receipts are taken as sealed, not as proved.
- Nothing is verified until the script has run.

**Safety.**
- The store is reached through a session that refuses every method but GET. Signing in is the auth library's own request to the token service.
- BigQuery is asked two SELECTs through `evidence_board.bq_query`, which refuses anything else. That helper asks a SELECT again after a passing fault, twice at most; nothing else is tried again.
- No name, no label and no protected cell leaves BigQuery as text. Keys and those cells come as SHA-256. Of a receipt body nothing leaves as text but plain numbers: its cut rows are returned only when its layout is the ledger's, and then a cell in a number's place that is not a plain number comes as SHA-256 too. That holds for a sealed body and for an abandoned one.
- Whatever is said while the workbook is opened and read is caught and counted, never printed. Only what stands on an explicit list is a note:
  - four texts of the library about a file's dress, matched whole and in the library's own category: no default style, no stylesheet, one of its nine named sheet extensions not supported, a conditional-formatting rule discarded;
  - the interpreter's ResourceWarning: its notice that this process left a file or a connection of its own to the collector. It is raised wherever the program happens to be and says nothing about the workbook. The library raises none.
- Every other warning, of any category, withholds the verification. The log names its category and the place it was raised at, never its text. The library is loaded before the recording starts.
- The workbook is not opened. No folder, file, tab, table or artifact is created, and `_Run_Log` gets no line. The restore-test entry point is not used.
- The log holds counts and digests only. It does not count the five columns a later run writes.
- Exit codes: 0 = the act asked for was done and every check of it passed; 1 = at least one did not; 2 = it could not be read, or the act is refused.

**Workflow `.github/workflows/plan_ledger_backup_verify.yml` 1.0.0.**
- Manual dispatch only, with the act chosen by name (`discover` or `verify`; `discover` is the default).
- A dispatch that is not of `main` is refused before a secret is named.
- The checkout takes the dispatched commit itself, and a step asserts it.
- The discovery step gets the store's grant only, no key of BigQuery.
- No schedule, `contents: read`, no artifact. Nothing reads its result.
- It has not been dispatched. Each act is a reviewed dispatch of its own, by the owner.

## Part 2 — `scripts/plan_ledger_archive.py` 1.0.0 (writer off, called by no workflow)

A table of its own, `plan_ledger_snapshots`, for the ledger as a whole. The generic page archive is not the place for it:
- it names a table after a tab with the leading underscore dropped, so the ledger would take the table name of the visible Daily_Plan page;
- it stores a tab as a page, with no check of its headings or rows;
- its tab list also drives the coherent snapshot and the completion records of other jobs.

**Taken only when whole.** The tab is read twice: once as the cells are stored and once as they are valued. The two reads must be the same grid, cell for cell and type for type: a truth value is not the number 1, and a whole number is not a number with a fraction. Then the tab holds no formula and did not change between the reads. After that the same rules as the verifier's apply: the 29 headings, no row after an empty row, no value beyond the 29 columns, every row in the ledger's form, no plan date under a later one, one cut and no repeated key per plan date.

**A snapshot** is every row with its 29 cells as written, its sheet row, the cut and status times as the plan wrote them, the capture time, a digest of the row and a digest of the whole snapshot.

**Who may read it.**
- The table holds the complete 29-column record, labels included. A column kept apart is no access control.
- So the table lives in a private dataset of its own, named by `TFB_PLAN_LEDGER_DATASET`. The writer refuses the research dataset.
- Ordinary research reads the ledger only through the approved selection, `research_select()`: 22 columns and no digest. The digest of a row tells when a protected cell changed.
- This script creates neither the private dataset nor that view. Both are reviewed acts of the owner's, and both come before the writer may be turned on.

**One load, and a complete read-back.**
- The load job's name is the snapshot's whole digest. BigQuery takes a job name once, so two runs that overlap cannot both append the same snapshot.
- Before the load the table is asked what it holds of this snapshot, and after it again. One SELECT returns one row, always.
- The answer must show: the rows counted, and every one declaring that count; the sheet rows exactly 2, 3, … with none twice; every row naming its capture; one capture id, one capture time and one run; the capture id being the one its stored capture time and its stored run give (after this run's own load: this run's capture); the capture date equal to the date of the capture time; every row with 29 cells and its digest rebuilt from its stored cells; the plan date, cut time, kind and status time of every row equal to its own cells; and the snapshot's digest over the row digests in sheet order.
- An answer that is missing, malformed or not coherent stops the run. "No row of this snapshot" is believed only when every count is zero and every value is null.
- A snapshot the table already holds counts as archived only when it reads back whole in all of this. One that does not is a fault, and nothing is loaded over it.
- A load that fails or gives no answer is not tried again.

**Off.** Without `--write`, or with `TFB_PLAN_LEDGER_ARCHIVE` other than `on` (the default is off), nothing is created or loaded. With both and no private dataset, the write is refused. No workflow calls the script, names the switch or names the dataset, and the frozen operating registry knows none of them. Turning the writer on is a separate reviewed change.

## What the reviews found, and how each finding is closed

| Finding of the review of 9cd7e2f8 | Closed by |
|---|---|
| P1-1. Every class other than of record was read as rehearsal: a missing class and an invalid one were VERIFIED | The pin names the class and the kind of the document (`rehearsal`, `economic`) and must agree with the row kind. BigQuery answers whether the body says exactly those. Missing, invalid, another case, a list, a decision of record, a technical day: each is a fault. |
| P1-2. The receipt side forgave: `4,0` for 40, `1,2.5` for 12.5, `01` for 1, a JSON object read as an empty cell, 27 headings that joined to the same text | Each is a test. Headings are compared one by one inside BigQuery; a cell that is no JSON string is counted there; a number is compared only when both sides are plain numbers as written. |
| P1-2. A layout must never carry protected text out through a number's place | The cut rows are returned only when the layout is the ledger's, for sealed and abandoned bodies alike, and a cell in a number's place that is not a plain number is returned as SHA-256. The query was run on BigQuery against eighteen invented bodies; its answers are recorded in a test. |
| P1-3. A repeated first pick was archived; two cut times on one plan date were archived | The shared rule between rows. Both are NOT TAKEN, and the verifier applies the same rule to the backup. |
| P1-3. A truth value on the first read and the number 1 on the second were archived | The two reads are compared cell for cell and type for type. |
| P1-3. An answer of no rows with one capture and three distinct rows let the load proceed | Believed only when every count is zero and every value is null. Otherwise the run stops and nothing is loaded. |
| P1-3. A stored snapshot under the capture id INVALID was accepted as whole | The stored capture id must be the one its stored capture time and its stored run give, before a load and after it. A row that names no capture is counted. |
| Q2. Every warning without the cell prefix was classified as harmless | The explicit list above. The extension text names the library's own nine extension names and no other word. |

An unclosed workbook of one test reached the collector inside a later test's read and was recorded there as a ResourceWarning: once in the first runs, and in 299 of 300 runs of a loop on a frozen copy. That test now closes what it opens, and the category is on the list for the reason given above.


| Finding of the review of 6dee7951 (closed at 9cd7e2f8) | Closed by |
|---|---|
| P1-1. The verifier kept reading after an identity fault and after a byte fault | Identity fault: stop before the download. Byte fault: stop before the workbook is opened. Tests count the requests: one listing, no download, no query. |
| P1-1. Listing | Read to its last page; `incompleteSearch` refused; a listing that does not end in 20 pages refused. |
| P1-1. Checkout | The dispatched commit (`github.sha`), asserted; a dispatch not of `main` refused. |
| P1-2. Six changes passed: entry `12.75x`, rank `1.9`, currency removed, quantity `40.0000003`, a row of kind BROKEN, a row hidden by an understated sheet size | Each is a test, alone and through the whole run on a workbook file, against unchanged evidence. Each is NOT VERIFIED. A removed currency is in form (a page can lack one), and it differs from the plan table, whose value is then a guess. |
| P1-2. Formulas and error cells | Counted and a fault. The sheet's declared size is reset before reading. |
| P1-2. The same validation in the writer | Both use `plan_ledger_shape`. The writer adds the two-read rule for formulas. |
| P1-3. One seal accepted; duplicate receipt evidence accepted; a sealed body beside an abandoned one rejected | The two expected seal kinds, once each, naming one body by id and digest; the body's digest, id, session and kind checked; seals after the body. A conflict, a second seal of a kind, an orphan seal and a second copy of the sealed body are faults. A body no seal names is counted apart and is no fault. Five sessions and 57 rows required. |
| P1-4. The receipt query returned the labels as text | Every text cell and every protected cell of a receipt leaves BigQuery as SHA-256. The body itself is not returned. |
| P1-4. The library printed a cell's place and value | Warnings are caught while opening and while reading. A test with such a cell checks both output streams. |
| P1-5. An existing snapshot counted on a bare row count | The complete read-back, before and after. One row of three and six rows of three are both faults. A missing or malformed answer stops. The load job is named by the whole digest. |
| P1-6. Stored metadata | The read-back list above. |
| Q2. The pin | All 64 digits. A discovery act for the version and the head revision. |
| Q3. Exactly 515 | 515 keys on both sides, the snapshot named by date, capture time and run. 516 rows: the 515 and one diagnostic row. |
| Q4. Labels | The complete record in a private dataset; research through 22 columns and no digest. |
| Q5. Dispatch | Owner only. Two acts. No retry, no archive activation, no backfill. |

The two findings of the automated review on the first head are covered by the same changes: an unsealed body beside a sealed one no longer fails the receipts, and a stored snapshot is verified before it counts.

## Read before the build (private tables, counts only; no name was read)

- The pinned snapshot of the plan table: 515 rows, 515 keys, 31 plan dates (1 to 31 December); 8 December = 20 rows, one pick. Every row fits the shared rule in the fields the table keeps.
- Across the December snapshots, no ledger row of a day was added or removed after that day's snapshot, and none of the compared fields changed.
- The live tab, read on 1 January for its date, kind and currency columns only: 516 pick and pipeline rows and one diagnostic row, on 26 December. No currency cell is empty.
- The five sessions: one receipt body each, its digest its own, two seals on it, 57 rows together, every text cell hashed inside BigQuery. The verifier's two SELECTs were run as they are written.
- The 57 rows agree with the plan table on every compared field. So the two existing records agree with each other; the backup is the third, and it has not been read.
- The digests that Python computes equal BigQuery's: a key, a label with a middle dot, an empty cell, and a row with Arabic letters, quotes and a backslash.
- The writer's read-back SELECT was run on invented rows: a whole capture, a damaged one, one with rows that name no capture, one under an id no capture has, two captures together, one without a run, and none. BigQuery's seven answers equal the test model's.
- The receipts query of this head was run on the real table, counts only: five bodies, each saying the pinned session, class, kind, plan date and a cut; 28 headings, none off; no row and no cell off; 57 rows returned in all, every hashed cell 64 hex digits, every other cell a plain number or empty, the four later columns blank.
- The backup run that made the pinned file also opened those very bytes with the same library version and read every row of every tab. Its log holds no warning of the library.
- The numbers of the 57 receipt rows are all written plainly, with no leading zero.

**A check of the checker, outside the tests.** Every single cell of a synthetic backup was changed, in up to six ways each, against unchanged evidence. The only changes that still passed were the ones listed under "What a pass does not show". Rows removed, added, repeated, renamed, moved to another day or put out of order were all NOT VERIFIED. On the receipt side, every cell of a sealed receipt was changed against an unchanged workbook, 1,368 changes in all. The 16 that still passed are the same number with one more zero after the point.

## Tests

- `tests/test_plan_ledger_shape.py`: 79 cases.
- `tests/test_plan_ledger_backup_verify.py`: 131 cases. 17 of them open a workbook file and need openpyxl.
- `tests/test_plan_ledger_archive.py`: 44 cases.
- Every symbol, price and label in them is invented.

`ci.yml` 1.1.241:
- the three files run in the lean job, where the 17 openpyxl cases skip;
- one new step of the blocking data-engine job runs the verifier's file again with openpyxl installed.

No other step changes.

## Not in this change

- No dispatch of the verifier, in either act.
- No download of the backup.
- No dataset, no table, no view, no load, no writer activation.
- No repository variable and no change to a frozen file.

## After the merge — the discovery of 1 January, and what it pins

The pull request was merged as `63663227828c88ffa2df0d9126afa0a04fa2546e` after the review of its third head (cd9515f9). The merged tree is that head's tree, and none of the 36 frozen files changed.

The owner then dispatched the workflow once, on `main`, with the act `discover` (run 53212618436, attempt 1, 1 Jan 2027, 22:56 UTC). Its log shows:

- the dispatch was of `refs/heads/main`, and the commit that ran is the dispatched one, `63663227828c88ffa2df0d9126afa0a04fa2546e`;
- the act: PIN DISCOVERY ONLY;
- one file of the pinned name, the pinned object, not changed since it was made; size 88,438,278; made 2027-01-01T03:52:54.924Z;
- **version 2** and **head revision SHA-256 `7f9252ee6988bab629078fb0417467e34e9fb6586932d7df9cdec3ccc7ca5395`**;
- the store's own SHA-256 of the file equals all 64 digits of the pinned one;
- no byte of the file was read, BigQuery was not asked, nothing was written, and the verification step was skipped.

**Nothing is verified by this.** A discovery lists one file's metadata. It says which version and which revision the later verification must find, and no more.

This change pins those two values in `config/plan_ledger_backup_pin_v1.json` and corrects the pin test, which until now required them to be absent. No script and no workflow changes. The verification itself stays a separate dispatch, by the owner, after this change has been reviewed and merged.

## The verification of 2 January

After the pin change was merged (`9cd9f4d9e7a0606ffc48ad338a800b0a19cdf0d9`), the owner dispatched the workflow once more on `main`, with the act `verify`: run 53283540757, attempt 1, 2 Jan 2027, 10:17 UTC. The commit that ran is the dispatched one, `03cb40278c9c7793399f670a9620f5d6d9ffe768`, the head of `main` at that moment; the verifier, its shape file, the pin and the workflow are byte for byte those of `9cd9f4d9`. The discovery step was skipped and the verification step ran.

The log's last word is **VERIFIED**. What it counted, against what the review asked for:

| Evidence | Asked | Found |
|---|---|---|
| Ledger headings | 29 | 29 |
| December plan dates | 31 | 31 |
| Physical rows | 516 | 516 |
| Distinct keys that match the plan table | 515 | 515 |
| Diagnostic rows, 26 December | 1 | 1 |
| 8 December, rows / picks | 20 / 1 | 20 / 1 |
| Sealed receipt sessions | 5 | 5 |
| Receipt rows / compared columns | 57 / 24 | 57 / 24 |
| Differences and faults | 0 | 0 |

Nothing was written. The kept backup holds the December ledger with all its columns, within the limits listed under "What a pass does not show".

## plan_ledger_archive 1.0.1 — the table's answer must name every field

`stored_count()` read a value that the table's answer did not carry as a null, so an answer about "no row of this snapshot" that left out the digest, for one, passed for a whole one. Every count and every value that the query asks for must now be in the answer by name, null or not; otherwise the run stops before any load, or the read-back after a load fails. This is the reviewer's point of 1 January, due before the writer's activation review.

One limit: the shared reader of BigQuery's answers (`evidence_board.parse_result`) names a field for every column of the answer's schema, and gives a null where a row has fewer cells than the schema. Such a short row is therefore not seen here as an absent field.

The writer stays off: no workflow calls the script, no dataset, table or view is made, and no variable changes.

## plan_ledger_archive 1.0.2 — no field of a true answer is a null

The limit named under 1.0.1 was real: with the shared reader, an answer about an empty snapshot that lacked its seventeenth cell still passed for "no row of this snapshot", because the missing digest became a null like the query's own. Two changes close it, without touching the shared reader:

- the query says the word "none" where a value does not exist, so none of its seventeen fields is ever a null, and `stored_count()` refuses an answer with a null anywhere: a cell that did not arrive, or one that is not a cell, can no longer be taken for a value that does not exist;
- `projected_off`, a count, closes the row.

Tests: every length from 0 to 16 cells and every one of the seventeen cells spoiled in twelve ways, for an empty and for a full answer, through the archive's shared reader, before a load and after it. The query itself was also run once on BigQuery over two invented rows, with no table behind it: the full and the empty answer are as the tests have them.

The writer stays off.
