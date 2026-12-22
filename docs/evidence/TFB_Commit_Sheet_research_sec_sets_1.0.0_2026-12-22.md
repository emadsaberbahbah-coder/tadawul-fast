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
| Financial Statement Data Sets | 71 quarters from 2009 | the filings, the registry's items, and the balance sheet and cash flow statement line by line |
| Insider Transactions Data Sets | 72 quarters from the end of 2008 | the issuer's number and symbol on dated Forms 3, 4 and 5 |
| Bulk filing histories | one file, once | acceptance times, and the forms that begin and end a listing |

- A file counts whole or not at all: the server's length, every member's checksum, the needed columns by name, one of the two registered schemas. Its row in `research_sec_files` is written last; rows without it are never read.
- A recorded quarter is not fetched again. `--again` says whether its bytes are still the same, and stops when they are not.
- The field `prevrpt` (whether a filing was amended later) is not kept.
- The log holds counts, quarters and digests only.

**Gate.** Off. It runs by hand, and only after the owner sets the repository Variable `TFB_PUBLISHED_RULES_COVERAGE=on`. Nothing live reads any of it.

**Checks.** `tests/test_research_sec_sets.py`: 32, offline, on invented companies: what is kept and what is not, eight ways in which a file is broken, refusals, another schema, a file that changed, a filing history without one of its parts. `tests/test_published_rules_coverage_registry.py`: 5. The reader took 12 seconds and 500 MB for a made-up quarter of 3.1 million facts.

**Not here:** the audit that counts coverage. It is the next part, on the same registry.

**Rollback.** Delete the workflow, or leave the Variable unset.
