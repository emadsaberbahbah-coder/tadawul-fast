# bulk_bars 1.0.0 and paper_recommendations 1.4.0: the daily bulk tables as a price source

Date: 22 Dec 2026. Agreed with ChatGPT as the next step after `paper_recommendations` 1.3.0: "connect that reader before relying on January coverage, respecting committed_at and corporate actions".

**Why.** The research history is a one-off copy. Each name's bars stop on the day it was read. Read on 22 Dec, none of the 3,660 names eligible on 14 Dec has a bar of 21 Dec or later there. So no four-week holding that ends from then on could be ranked.

**What.** `scripts/bulk_bars.py` turns the tables of `research_daily_bulk` into returns. `paper_recommendations` reads them as its third price source, for the episodes, SPY, RSP and the eligible universe.

**Rules**
- **Sessions.** The collector's own checks run on every manifest and commit row: one manifest a session, digests that fit, one commit row that names its manifest and is not dated before it. The stored rows must give the manifest's own digests, every field of every row. Anything else stops the run. A session counts from its commit on. A run reads these tables as they were at one moment, so the rows it measures are the rows it verified.
- **Halts.** A halt is a fact about one share and one day. It is read from every committed row on its own, before and apart from any price chain. It vetoes an entry, an exit or a mark, for the picks, SPY, RSP and every eligible name alike. A day without a bar is not known, and is no halt.
- **Prices.** They are measured from the entry, which reads as traded. The walk goes forward and ends at the first session that is not committed, or at the first ex-date that cannot be applied with certainty. What lies before the end stands, so an event after the exit changes nothing.
- **Events.** A dividend multiplies what came before by 1 - D / the close before. A split multiplies it by old / new.
- **Order.** The deep set and the history come first. An open holding takes the latest usable mark of any source before that order is asked. SPY and RSP are read on the holding's own two dates. A return always takes both prices from one source.
- **Records.** An episode keeps its prices as traded, and its return is the total return. A later dividend moves neither price. A price that did move was restated: the recorded entry stands, the episode is flagged for good (`price_conflict`), and it gets no rank. Every source that can read the holding is recorded at first sight, and from then on it is held against its own first entry and its own last mark or exit, whichever source is asked now, and after the exit too. A rank rests on the source that is read today, so that source needs a record of its own, and the pick is ranked at the first return this source gave: a later dividend rounds the adjusted prices anew and must not carry it past a neighbour. A later end takes the place of the recorded one; an earlier one never does. That another source agrees proves nothing about it.
- **Splits.** The basis of a record changes only when one factor moved both recorded prices, of two different days. An entry that moved by less than 4 % is a correction: the recorded one stands, and the return is measured from it. An entry that moved by 4 % or more without that proof may be a split or an error: this source then gives no result. The 4 % is a modelling line, read in exact decimals. The days that showed splits are kept with the record, in the order the splits were seen. A day without trading shows nothing: when the halt comes to light later, that split and all after it are undone, a result that rested on them is withdrawn, and the source gives no result any more for this holding. A clean source still may.
- **Later halts.** A halt committed after an outcome was recorded contradicts it. The recorded run stays as it was written. From then on the outcome is in no figure. A contradicted exit releases nothing. A contradicted entry held nothing: the name stays taken until its recorded exit.
- **Past weeks.** A recorded week keeps its decisions. A name that was blocked in it is never bought in it later, whatever evidence arrives (`late_fill_withheld`). A buy that was recorded after an exit now contradicted stays in the ledger under its id as `withdrawn`, for good: it is in no figure and holds no place in the book. No other recorded episode may leave the ledger; that still stops the run.
- **Rehearsal.** Every answer that does not come from the rehearsal's own tables is kept for the second pass, the clock's included.
- **Codes.** The reader takes the collector's own rule for a ticker (20 characters).
- **Dividends.** An unadjusted value that is given and is not above zero ends the walk. It is not the same as none.
- **Tolerance.** A price as traded must repeat itself. Two adjustments of one price may differ by the rounding of their four decimals: about 0.000003 at 100 dollars, and never more than 0.0001.
- **Dry run.** A formation that was never recorded is read by the same query and the same rules as a recorded one.

**Collector.** `research_daily_bulk` 1.0.6 begins on 23 Nov, not 1 Dec (approved by ChatGPT before the first recorded read). The formations of 20 and 27 Nov end after the research history does; with five sessions more (1,500 calls) both are whole.

**Review.** ChatGPT held 78cf7c08 with five P1 and two P2 findings, 7cd84c60 with two P1 and three P2, 10d05982 with two P1 and two P2, 9a33874c with four P1, ac38762e with three P1 and one P2, and 010bdb32 with four P1 and one P2 (the order of split proofs, a source that loses its last days, the private record of a closed outcome, a rank moved by rounding, the entry of an unpriced holding). Each of its cases is in the tests, with its figures.

**Checks on real data (read only)**
- The dividend formula was applied to the archive's own adjusted closes of five large companies. It gives back ten dividends to the cent, and they are in the tests.
- The pool query was run on BigQuery with stand-in tables made of the archive's bars of 1 to 14 Dec, because the bulk tables do not exist yet. In eleven returns that cross a dividend, the result differs from the archive's adjusted closes by 0.0000009 at most. The rows of a refused answer were left out, as they should be.
- The digest query was run on 1,659 stored rows of one session, and on a dividend and a split with their empty fields. Both times it gave Python's digest of the same rows.
- The names are given in the query's text. The earlier form asked the pages' view again for a formation that was not frozen. That took more than five minutes, so it was replaced.

**Until the tables exist** nothing changes: the run asks for them only when `research_bulk_commits` is there.

**Tests.** `tests/test_bulk_bars.py`, through the whole write path and the rehearsal. Two of them draw random histories: 300 through whole ledgers with neighbours set closely around the first return, and 1,500 beside a plain list of the prices each source gave. 30,000 further histories of the first kind held.
