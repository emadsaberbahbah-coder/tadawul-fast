# bulk_bars 1.0.0 and paper_recommendations 1.4.0: the daily bulk tables as a price source

Date: 22 Dec 2026. Agreed with ChatGPT as the next step after `paper_recommendations` 1.3.0: "connect that reader before relying on January coverage, respecting committed_at and corporate actions".

**Why.** The research history is a one-off copy. Each name's bars stop on the day it was read. Read on 22 Dec, none of the 3,660 names eligible on 14 Dec has a bar of 21 Dec or later there. So no four-week holding that ends from then on could be ranked.

**What.** `scripts/bulk_bars.py` turns the tables of `research_daily_bulk` into returns. `paper_recommendations` reads them as its third price source, for the episodes, SPY, RSP and the eligible universe.

**Rules**
- **Sessions.** The collector's own checks run on every manifest and commit row: one manifest a session, digests that fit, one commit row that names its manifest and is not dated before it. Anything else stops the run. The stored bars, splits and dividends must be as many as the manifest says. A session counts from its commit on.
- **Halts.** A halt is a fact about one share and one day. It is read from every committed row on its own, before and apart from any price chain. It vetoes an entry, an exit or a mark, for the picks, SPY, RSP and every eligible name alike. A day without a bar is not known, and is no halt.
- **Prices.** They are measured from the entry, which reads as traded. The walk goes forward and ends at the first session that is not committed, or at the first ex-date that cannot be applied with certainty. What lies before the end stands, so an event after the exit changes nothing.
- **Events.** A dividend multiplies what came before by 1 - D / the close before. A split multiplies it by old / new.
- **Order.** The deep set and the history come first. An open holding takes the latest usable mark of any source before that order is asked. SPY and RSP are read on the holding's own two dates. A return always takes both prices from one source.
- **One basis.** A stored outcome is compared by its return over the stored days. A dividend since then moves the adjusted entry and is no restatement. A restated price is flagged.
- **Tolerance.** One source on one basis must repeat itself within 0.000001. Two adjustments of one price (two sources, or one whose basis has moved) must agree within 0.0001, because an adjusted close has four decimals.
- **Dry run.** A formation that was never recorded is read by the same query and the same rules as a recorded one.

**Review.** ChatGPT held 78cf7c08 with five P1 and two P2 findings. Each of its cases is in the tests, with its figures.

**Checks on real data (read only)**
- The dividend formula was applied to the archive's own adjusted closes of five large companies. It gives back ten dividends to the cent, and they are in the tests.
- The pool query was run on BigQuery with stand-in tables made of the archive's bars of 1 to 14 Dec, because the bulk tables do not exist yet. In eleven returns that cross a dividend, the result differs from the archive's adjusted closes by 0.0000009 at most. The rows of a refused answer were left out, as they should be.
- The names are given in the query's text. The earlier form asked the pages' view again for a formation that was not frozen. That took more than five minutes, so it was replaced.

**Known limit.** The daily tables begin on 1 Dec. The formations of 20 and 27 Nov (entries 23 and 30 Nov) end after the history does and begin before the daily tables. Their picks are priced by the deep set, but their universe is not.

**Until the tables exist** nothing changes: the run asks for them only when `research_bulk_commits` is there.

**Tests.** `tests/test_bulk_bars.py`, through the whole write path and the rehearsal.
