# research_sec_sets 1.0.0: what companies reported, as filed (study Y, stage 0)

Date: 22 Dec 2026. The owner asked on 22 Dec at 10:20 that the system choose by the rules of proven investors. Study Y tests six published ways to choose on past data. Stage 0 asks first whether they can be measured at all, and reads no return.

**Frozen before any count (ChatGPT, 22 Dec, ACCEPT TO FREEZE at aa82751f)**

| File | SHA-256 |
|---|---|
| `config/research_published_rules_coverage_v1.json` | 9564e584459507c1b13b93ff73bb44c263fd974f2b8bf44a90f038d8ec9417c6 |
| `config/sic_sectors_v1.json` | a96a9823bd63c0ca4e84d89689ac7da61142be2903d97e9f29fddd5a151fbd19 |

**The six rules:** the Magic Formula, the Acquirer's Multiple, an F-Score of 8 or 9 among the cheapest fifth by book-to-market, gross profitability, the Conservative Formula, and gross profitability with twelve-month strength.

**What this part does.** `scripts/research_sec_sets.py` fetches three public sources of the SEC and keeps what the registry names, in private tables of its own.

| Source | Files | What it is for |
|---|---|---|
| Financial Statement Data Sets | 71 quarters from 2009 | the filings; the registry's items; the balance sheet, the cash flow statement and, of an annual report, the statement of equity; what the SEC says of each tag |
| Insider Transactions Data Sets | 72 quarters from the end of 2008 | the issuer's number and symbol on dated Forms 3, 4 and 5 |
| Bulk filing histories | one file, once | acceptance times, covers (10-K, 10-Q, 8-K), and the forms that begin and end a listing |

- A file counts whole or not at all: the server's length, no member twice, every member's checksum, the documented columns, keys that are there once. Its row in `research_sec_files` is written last; rows without it are never read.
- Of a statement, each line is kept with its taxonomy and sign, and beside the lines every value of their tags with date, quarters, unit and segment. No value is chosen here.
- The bulk file is read only when all 143 quarterly files are recorded. It carries the digest of those files and of the issuers that they name. Every history of every filer must be whole: its own number, all its parts with as many filings as it says, no accession twice.
- Before a recorded file is relied on, the run checks that it is recorded once, with this registry and this parser, and counts its rows again. An answer of BigQuery other than yes or no stops the run.
- A file that does not pass is named with its cause, and the run goes on to the next one and ends as failed. A refusal by the SEC ends the run at once.
- A recorded quarter is not fetched again. `--again` says whether its bytes are still the same, and stops when they are not.
- What cannot be read is kept as filed and counted: an owner without a number, a date that no calendar has.
- Acceptance times are kept as printed. Some of the older ones are New York's although they end in Z. The audit settles what depends on it by the filing's own header.
- The field `prevrpt` (whether a filing was amended later) is not kept.
- The log holds counts, quarters and digests only.

**Gate.** Off. It runs by hand, and only after the owner sets the repository Variable `TFB_PUBLISHED_RULES_COVERAGE=on`. Nothing live reads any of it.

**Checks.** `tests/test_research_sec_sets.py`: 96, offline, on invented companies. `tests/test_published_rules_coverage_registry.py`: 5. The reader took 23 seconds and 1.5 GB for a made-up quarter of 2.7 million facts.

**ChatGPT's review of 6f72ccfc (HOLD, six findings and two smaller ones).** Each has its case as a test: the empty first quarter of 2009 as the SEC documents it; the bulk file before all quarters; a failed answer read as "no table", a file recorded twice, rows that do not add up; a renamed column, a broken or doubled member, a history with fewer filings than it says; a statement value that depended on the order of the file; 8-K covers, filers that only their history names, an owner without a readable number; a dry run of everything; the limit after a missing quarter.

**ChatGPT's review of 29882939 (HOLD, six findings and two smaller ones).** Each has its case as a test too: a filer whose only cover is an 8-K; a broken history of a filer that is then left out, and a part named twice; the issuers of a recorded bulk file counted again by their digest; a quarter that fails its new check keeps the bulk file out; a bulk file without one form of a named issuer; the same place of a report under two statements; the same checks of every row with and without writing; share counts by class and by part of equity at once.

**ChatGPT's review of fad84a5e (HOLD for recording, three findings).** Each has its case as a test: `02` and `2` are one place, and `00` and `0` quarters one period; the lists of a filing history must be lists of words, and its counts whole numbers; a record belongs to the load that is named after its set, its quarter and its file, and the issuers come from the loads of the 143 files alone. The run also says how long it took and how much memory it used.

**ChatGPT's review of 954024ec (HOLD, one finding and a smaller one).** Each has its case as a test: a space behind `10-K` lost seven of eight facts in silence. A form, a statement, an accession number or another word that decides is refused when there is a space around it or when it is written another way. The list of a history's parts must be there and be a list.

**ChatGPT's review of fd97a7f0 (HOLD, one finding).** Its case is a test for every table: an accession number without its first digit matched nothing, and its rows were lost in silence. Every row of every table must now have a whole accession number, and one that the file's own list of filings has.

**First run.** Approved by ChatGPT for one run that writes nothing, once this is on `main`. Its counts, refused files, issuers, time and memory are reviewed before anything is recorded.

**Not here:** the audit that counts coverage. It is the next part, on the same registry.

**Rollback.** Delete the workflow, or leave the Variable unset.
