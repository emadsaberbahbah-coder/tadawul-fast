# research_sec_sets 1.1.0: what an 8-K is about, kept with the rest

**Date:** 22 December 2026. **Repository:** tadawul-fast. **Live system:** nothing changes; nothing live reads any of this.

## Why

The owner on 22 December 2026: news about a stock, its analysis, and its actual results against the expected ones matter most for the choice of a stock. The study that will test this on past dates needs the moment at which a company released its results. That is the acceptance time of the Form 8-K with item 2.02.

The collector already keeps every 8-K with its acceptance time. It did not keep the items. They stand in the SEC's bulk file of filing histories, which is read once, pinned, and changes every night. Nothing has been recorded from it yet, so the two columns are added before the first recorded load and not by a second file later.

## What changes

| File | Change |
|---|---|
| `scripts/research_sec_sets.py` 1.1.0 | `research_sec_accessions` has two more columns, `items` and `report_date`, as printed, NULL when the history does not say. Three counts in the log: 8-K forms, those with item 2.02, those without items. Parser 2. |
| `tests/test_research_sec_sets.py` | One test: as printed; not there, of another length, no list or something else in it gives NULL, and the file is as good as before. |
| `scripts/verify_deployment.py`, `ci.yml` 1.1.222 | The version pin and the note. |

## What does not change

- Study Y's registry (SHA-256 `9564e584…`), its tags, its forms and its rules. Study Y does not read the two columns.
- What makes a file good or refused. The two columns can never refuse a file.
- The gate: the owner's Variable `TFB_PUBLISHED_RULES_COVERAGE`, a start by hand, and `write` off by default.
- The run without recording of 22 December (1.0.0) stays valid for everything it counts.
