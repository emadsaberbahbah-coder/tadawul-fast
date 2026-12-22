# bulk_bars 1.0.0 and paper_recommendations 1.4.0: the daily bulk tables as a price source

Date: 22 Dec 2026. Agreed with ChatGPT as the next step after `paper_recommendations` 1.3.0: "connect that reader before relying on January coverage, respecting committed_at and corporate actions".

**Why.** The research history is a one-off copy. Each name's bars stop on the day it was read. Read on 22 Dec, none of the 3,660 names eligible on 14 Dec has a bar of 21 Dec or later there. So no four-week holding that ends from then on could be ranked.

**What.** `scripts/bulk_bars.py` turns the tables of `research_daily_bulk` into adjusted bars and returns. `paper_recommendations` reads them as its last price source, for the episodes, SPY, RSP and the eligible universe.

**Rules**
- A session counts only with exactly one manifest and a commit row that names it, written by the run's clock.
- A price joins two days only when every NYSE session between them is committed. A split or a dividend could have gone unseen in a missing one.
- A dividend multiplies earlier prices by 1 - D / the close before. A split multiplies them by old / new.
- An event that cannot be applied with certainty ends the name's chain: a split and a dividend on one day, two splits, another currency, no bar on or before the ex-date.
- The deep set and the history come first. The daily tables give prices only where neither holds every date needed.
- A day without volume in the daily tables is a verified halt, as in every other source.

**Checks on real data (read only)**
- The dividend formula was applied to the archive's own adjusted closes of five large companies. It gives back ten dividends to the cent, and they are in the tests.
- The pool query was run on BigQuery with stand-in rows, because the bulk tables do not exist yet. The rows of a refused answer and the names of another run were left out, as they should be. The run also showed that BigQuery writes a missing event list as the text `null`. The code reads that as an empty list, and a test covers it.

**Until the tables exist** nothing changes: the run asks for them only when `research_bulk_commits` is there.

**Tests.** `tests/test_bulk_bars.py` (19 tests), through the whole write path and the rehearsal.
