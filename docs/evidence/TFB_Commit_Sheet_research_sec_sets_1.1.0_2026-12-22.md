# research_sec_sets 1.1.0: what the SEC's files really have, and what an 8-K is about

**Date:** 22 December 2026. **Repository:** tadawul-fast. **Live system:** nothing changes; nothing live reads any of this.

## The run without recording of 22 December (version 1.0.0, run 51054026770)

32 minutes, at most 1,434 MB of memory. All 72 files of Forms 3, 4 and 5 passed. Of the 71 financial statement files 52 passed and 19 did not, so the bulk file was not read. The causes:

| Cause | Quarters |
|---|---|
| A row of `num.txt` with 11 to 33 fields instead of 10 | 2022 Q4; 2023 Q1, Q2 and Q4; 2024 Q1 to 2026 Q3 |
| A value twice under one key | 2011 Q1, 2012 Q1, 2012 Q3 |
| A value of a filing that `sub.txt` does not have | 2013 Q1 |

## What changes

| Cause | What 1.1.0 does |
|---|---|
| More fields | The extra tabs are inside one field of `num.txt`, almost always the name of a loan in `segments`, and the SEC's writer puts such a field in quotation marks and doubles the marks inside it. Every row of `num.txt` with a quotation mark is read by that one rule: ten fields, each of them whole in marks or without any, and those before the footnote of their documented form (`segments` and `coreg` are names). Any other row stops the file: a tab without the marks, a mark without its pair, two rows in one line, one row in two. |
| Twice under one key | A value has to be a number as documented, NUMERIC(28,4), before two are compared. The same number once more is one number. Another number is kept beside the first; the audit reads two numbers under one key as ambiguous. |
| A filing that `sub.txt` does not have | Its lines and values are left out, because nobody says whose they are; the keys of its lines are checked first. More than one such filing in 200 stops the file. |

Each is counted by file, in the private record of the file and in the log; the lines and the values of filings that `sub.txt` does not have are counted apart. The log also counts the units in which dividends a share are given: USD, USD/shares, another unit, no unit. Which filings, and the units as filed, stand in the private record alone.

## The rows themselves

ChatGPT asked that the odd rows be looked at before the parser takes them (22 December 2026). They were read on sec.gov, by their form only; nothing was saved.

23 quarterly files were read whole: the 19 that 1.0.0 refused, and 2010 Q3, 2016 Q2, 2019 Q4 and 2021 Q3.

| `num.txt` of the 23 quarters | Rows |
|---|---|
| All rows | 72,478,314 |
| Rows with a quotation mark | 97,066 |
| of them, with the marks in the footnote alone | 95,065 |
| of them, with a tab inside a field in marks | 329 |
| Rows with a mark that the rule below reads, each field of its documented form | 97,066 |
| Rows without a mark that have another number of fields than ten | 0 |

- The 329 rows with a tab are in the 15 quarters that 1.0.0 refused for it, 2 to 57 a quarter. The tab is in a name of `segments`, mostly of a loan or an investment, and in six rows of 2026 Q3 in the footnote. No line break inside a field was found.
- A key twice, among all rows of the file and not only the kept ones: 1 row in 2011 Q1, 5 in 2012 Q1, 4 in 2012 Q3, 11 in 2013 Q1, and 35 in 2025 Q3, which 1.0.0 did not come to. They are ordinary rows of ten fields.
- 2013 Q1 has 1,953 values of four filings that `sub.txt` does not have, beside 6,788 filings that it has. `pre.txt` has no line of them.
- `tag.txt`, which 1.0.0 did not come to in those 19 quarters, has nine fields in every row of them.
- Every value of the eleven quarters where each one was looked at is a number as documented, or empty.

The first version of 1.1.0 took the extra tabs for part of the footnote. That was wrong, and is gone.

## What an 8-K is about

`research_sec_accessions` has two more columns, `items` and `report_date`, as the filing history prints them. A cell that is no text is NULL; a list that is not there, or has another length, gives NULL for all. The two columns never refuse a file. Three counts go to the log: 8-K forms, those with item 2.02, those without items.

They are for a later study of results, which gets its own registry. They stand in the bulk file, which is read once, is pinned, and changes every night, and nothing has been recorded from it yet.

**The acceptance time of an 8-K is not the time of the announcement.** The SEC allows four business days in general, and item 2.02 also covers updates of what was announced before. The time of the release itself has to be verified by that study. How often the two columns are filled is counted before anything relies on them (ChatGPT, 22 December 2026).

## What does not change

- Study Y's registry (SHA-256 `9564e584…`), its tags, its forms and its rules. Study Y does not read the two columns.
- The gate: the owner's Variable `TFB_PUBLISHED_RULES_COVERAGE`, a start by hand, and `write` off by default.
- Everything else that makes a file whole: its length, its members, their checksums, their columns, the keys of the other tables.

## Files

`scripts/research_sec_sets.py` 1.1.0 (parser 2), `tests/test_research_sec_sets.py`, `scripts/verify_deployment.py` (pin), `.github/workflows/ci.yml` 1.1.222 (note).

## Next

A second run without recording has to show that all 143 quarterly files and the bulk file pass, with their counts, before the first recorded run.
