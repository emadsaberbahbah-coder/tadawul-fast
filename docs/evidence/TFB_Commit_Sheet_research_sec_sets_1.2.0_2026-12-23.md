# research_sec_sets 1.2.0: one filer left out, not the whole file

**Date:** 23 December 2026. **Repository:** tadawul-fast. **Live system:** nothing changes; nothing live reads any of this.

## The second run without recording (version 1.1.0, run 51156933522 of 22 December)

38 minutes, at most 1,865 MB of memory, 144 files asked, 1 not used.

| What was read | Result |
|---|---|
| Financial statement files | 71 of 71 quarters (the first run read 52). 16,202,833 facts of 440,233 filings, 1,350,034 statement lines, 3,037,389 tag rows |
| Rows with a field in quotation marks | 105,019, all read by the one rule; 78,127 of them in 2026 Q3 |
| A value twice under one key with two numbers | 7: 2012 Q1 five, 2011 Q1 one, 2012 Q3 one |
| Filings that `sub.txt` does not have | 4, with 1,953 values, all in 2013 Q1 |
| Dividends a share | 334,035 in USD, 888 in another unit, none in USD/shares |
| Files of Forms 3, 4 and 5 | 72 of 72 quarters, 3,753,839 rows |
| The bulk file of filing histories | **not used**: 43 histories out of step with themselves |

The 43: 27 without one of their parts or with another, 14 with a part that has another number of filings than the history says, 2 with an accession twice. Version 1.1.0 refused the whole file for one such history, so no 8-K was read.

## What changes

The SEC rebuilds the bulk file every night. ChatGPT's ruling of 22 December 2026, on the evidence above:

| Point | What 1.2.0 does |
|---|---|
| A filer whose history is out of step | Left out as a filer, for these three ways and no other: no row of it is kept. Every part that is there is checked first; anything else that is wrong with a history still refuses the file |
| How many | At most one filer in 5,000 of all the filer numbers that the file has, counted before anything is left out. More, and the file is not used |
| What is said of it | A row in the new private table `research_sec_histories`, with its cause, for every filer that was left out; and for every named issuer one of four words: `absent`, `quarantined`, `whole_without_a_form`, `whole_with_forms`. The four counts add up to the issuers asked, or the file is not used |
| Forms 3, 4 and 5 | The log counts those of issuers that have no usable history (absent or left out), and their amendments apart: nothing says when they were accepted |
| The log | The counts are printed also when the file is refused: filers, those left out by cause, the four counts, the 8-K apart from the 8-K/A, those with item 2.02, without items and without a day of report. A scan that was cut short says `scan partial` |
| A value | At most 24 digits before the point and four after it: NUMERIC(28,4) |

The rows of a load carry its name, and the load's name carries the file's SHA-256: the list of filers that were left out belongs to one file of one night. A recording run reads the file whole again and applies every check to it. Parser 3: what is kept has changed, and nothing was recorded under parser 2.

## What it does not do

- It does not say why the 43 histories are out of step. The log names no filer; the private table will.
- It does not compare the forms 3, 4 and 5 accession by accession with the histories that are whole. That is a join for the loader of study Y, which also has to read `research_sec_histories`: an issuer that is absent or left out has missing evidence, and is never an issuer without a contradicting form.
- The unit of a dividend a share is still not established from the original filings: 334,035 values carry bare USD. The existing restriction stays.

## After the review of the first head (0600089e): HOLD, two P1 and one P2

| Finding | What changed |
|---|---|
| A history that is not one could pass as a filer left out | A part has to be named as its own filer's part (`CIK` and the filer's ten digits, `-submissions-`, three digits, `.json`): no name, a number, another filer's part or another spelling refuses the file. A member of the archive whose name begins with `CIK` and is not a history's or a part's refuses the file. A key that is there twice in a history or a part refuses the file |
| The recorded words on the issuers could be changed afterwards | The lines `issuer, word, cause, named by` are sorted and hashed, and the digest stands in the bulk file's own record. Before a recorded bulk file is relied on, the rows of its load are read back: each issuer once, the named issuers all and no other, and the same digest |
| Two refusals lost their counts | The counts start before the archive's members are listed; a refusal there has them with `scan partial`. The refusal for no form of a named issuer has them with `scan whole` |

Checked with the limit as it is: a part that is really missing in one filer of 5,000 is accepted, in one of 4,999 it is refused.

## After the review of the second head (3685c838): HOLD, one P1 and one P2

| Finding | What changed |
|---|---|
| Another spelling of a history's name still escaped: `cik...`, a space before `CIK` | A member is a history or a part only under the one spelling, with the digits 0 to 9. Any other member whose name, trimmed and without regard to case or script, begins with `cik`, and any other JSON file, refuses the file: it may be the part that a history lacks, or the history of an issuer that would otherwise read as absent |
| A bulk file without any filing lost its counts | The refusal has them, with `scan whole` |

Checked with exactly 5,000 filers and a part that is no JSON: under its right name the history cannot be read and the file is refused; under the other spellings the file is refused for the name.

Not known yet: whether the SEC's file has a JSON member that is no history. The two runs so far did not print the count of other members. If it has one, the next run refuses the file for it and says so, and the rule is then narrowed with the reviewer.

## Tests

`tests/test_research_sec_sets.py`: 148 pass. 37 cases are new: 35 in `test_c15_*`, and two numbers of 25 digits in the test of a documented number. Mutations of the new lines: 63 of 67 are seen. The four that are left change nothing that can happen: a part that the history does not name already has its cause; the four counts add up by construction; each issuer is written once by construction, and a change of the named issuers is already caught by the digest of the issuers. These checks stay as guards. The frozen registry is unchanged.

## After the merge

One more run without recording by the owner (the workflow by hand, `Load into BigQuery?` not ticked). Its counts go to ChatGPT before anything is recorded.
