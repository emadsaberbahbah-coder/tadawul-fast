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
| More fields | The last column of `num.txt` is the footnote, free text that is not kept. A row counts when each of its nine fields before the footnote is of the documented form; the rest is the footnote. A line that does not begin with an accession number goes on with the footnote of the row before it, and only when that row has one. Any other row stops the file as before. |
| Twice under one key | The same number once more is one number. Another number is kept beside the first; the audit reads two numbers under one key as ambiguous. |
| A filing that `sub.txt` does not have | Its lines and values are left out, because nobody says whose they are. More than one such filing in 200 stops the file. |

Each is counted by file, in the record of the file and in the log. The log also counts the units in which dividends a share are given, because the SEC's documentation does not name them.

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
