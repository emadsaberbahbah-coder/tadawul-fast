# paper_ledger 1.0.0 - what became of every sealed decision

- **Why:** O1 (sections O3 and O5) follows every decision, executed or not, from the start of the year. The receipt says what was decided and the portfolio engine how it executes; this runs both on the stored prices and appends the result.
- **Change:** `scripts/paper_ledger.py` and `.github/workflows/paper_ledger.yml` (Tuesday to Saturday, 09:41 UTC). Two accounts, never added together: the paper portfolio of each source with the registered sensitivities and the feasibility arm F1, and every name, bought or passed over, by one hypothetical ticket, after 1, 5, 20 and 60 sessions beside SPY and by the exit rule.
- **Append-only, in streams:** a portfolio by one way, or one name of one decision. A second run adds nothing. A figure that changed tells the whole stream again as its next revision, with the session from which it changed; the earlier telling stays. The highest revision counts, so no two events contradict each other.
- **Late is not missing:** a run tells only what happened up to the last session that every followed name is stored for; a name whose prices stopped is waited for ten sessions.
- **Rehearsals** are never in one portfolio with decisions of record.
- **Not here:** the comparison of selected names with the eligible names at equal weights.
- **Switch:** `TFB_PAPER_LEDGER_WRITE`, the owner's repository Variable, off by default: the run then says what it would append.
- **Unchanged:** every page, the plan, the exit rule, every order. **Tests:** `tests/test_paper_ledger.py`. **Rollback:** the Variable, or git revert.

## After the review of c138a6f8

1. A dividend or a split dated on a day without trading ends a horizon of a name and of SPY, as it ends the portfolio. A bar with a volume on a verified day without trading stays in the evidence, so the contradiction is told; it is no price of a name.
2. The hypothetical ticket is a tenth of the equity of the source's OWN portfolio at the last close before the session. When that portfolio has ended, the ticket is not measurable.
3. The ledger is bound (`row_kind = bound`) to its settings (start, limits, ways, horizons, exit rule, versions) and to the receipt and the withdrawals of each session. Other settings, a decision that cannot be proven any more, or another decision: the run stops and writes nothing. Prices may be told again; a decision may not.
4. A stream is not told again when the new telling would end before the one that stands, or lacks evidence that an earlier run had. The run says how many were left and why.
5. The read-back compares every column and the number of rows. A row twice in the table stops the run.
6. The summary keeps apart: rehearsal or of record, the source, recommended, recommended and withdrawn, not recommended, and what the SIMULATED order did.

7. One price source for a name: the deep history when it holds every one of the 22 days up to the first decision's session, else the research tables when they do, else the one that holds the most of them. Nothing after that session moves the choice. Measured on 23 December: in the days from 1 September that were asked for, the deep history holds 1,212 US names and SPY to 21 December; the research tables are one load that ends on 16 December. By "the most days" a name with a short deep history was followed on prices that stop there.
8. The entry of a name that waits (`PIPELINE`) is the plain price before the open, so the ticket takes off the dividend of that morning. A pick's entry has it off already.

9. The source of a name is bound at its first decision (`row_kind = bound`, event `source`) and read from there afterwards: a history that is filled in later does not move the name, and a bound source that holds nothing of the name any more leaves it without prices.

Still open before the freeze: the way a dated amendment changes the settings, the registry's list, and one rehearsal on the frozen configuration.

## After the review of 81057265 (P1-8 and P1-7)

10. **Bound before anything is said (P1-8).** Three cases went through: the only receipt's proofs were removed and the run said "no decision" and ended well; a session's receipt was left out and put back, and the session was bought afterwards with six streams told again; the settings row was removed and the capital changed, and the run ended well with seven streams told again. The run now reads the ledger first and holds it to its ties (`check()`) before the first return, the first figure and the first row:
    - a finished session that has no decision is bound as that (`missing`, or `conflict` when its seals contradict each other), once. A receipt that turns up for it later is never a purchase: the run stops;
    - each run that binds something adds one row that seals the ties (`ties`: how many they are, the digest of their ids, the seal before it). `verify()` needs nothing but the table's own rows: the seals are one chain and the last one seals exactly the ties that are there; the settings stand once; every order and every name has the decision of its session; every name has its price source. A tie that was taken away is therefore not made again: the run stops;
    - a decision that cannot be proven, another decision, other settings: as before, and now also when no receipt is left at all.
11. **Each class of evidence is a ledger of its own (P1-7).** A later decision of record changed the sizes of the rehearsal's names, and the counts were of both. A run now follows the decisions of record and the rehearsals one after the other, each with its own receipts, portfolios and equity, its own price source for each name, its own settings, sessions without a decision, ties and counts. What stops one class writes nothing of it and leaves the other as it is; the run then ends with a failure. The rehearsals begin at `TFB_PAPER_REHEARSAL_FROM` (blank: where the decisions of record begin).

Still open from that review: P1-1 to P1-6 and P1-9 to P1-11, the registered way to go on after a stop (an amendment), and what the ruling asked of evidence that stays away (marked at once, "withdrawn" after ten sessions).

## The other findings of the review of 81057265 (24 December)

| Finding | What was wrong | What it does now |
|---|---|---|
| P1-1 | A horizon held a part of a share after a split and went on to read prices: 19 shares, 1 for 25, then 2 for 1 were +99.64 %. | `held_return()` settles as the portfolio does (`paper_portfolio.after_split`): whole shares, the part of a share paid at that open; a position without a whole share ends there and reads no later price. |
| P1-2 | A split on a verified halted session was told a session later, after another name had been bought beside it. | A dividend or a split listed on a day without trading ends the telling on that very day, before any reservation; a halted split inside the 20 sessions of the volume leaves its basis unknown. |
| P1-3 | A dividend of unknown kind on a position sold at that open permitted a purchase that a special one refuses. | Where a line of the loss makes the stop decide, that purchase cannot be told ("a dividend of unknown kind decides ..."). Refused for another cause, or without such a line, nothing changes. |
| P1-4 | The feasibility arm ended as unresolved on a name without prices that its own commission ceiling excludes. | The ceiling is asked of the largest ticket that the lines allow, before any evidence of the name, and again of the final quantity. The burden never rises with the shares (a case holds it to 1,199). |
| P1-5 | A tenth of 20,892.01 was a hair under 2,089.201 and the ticket lost a share; 1 for 3 was 0.3333333333333333. | The equity, the room and the price stay decimals through the sizing (`run()` gives `exact` beside `values`); a split is two whole numbers (`paper_portfolio.parts`). |
| P1-6 | A name was bound to a source before a decision of it was told, and a bar without its adjustment counted. | A source is bound with the first decision of the name that is told; only a bar whose prices, adjustment and volume can be used counts. |
| P1-9 | A row that lacked the index was taken for one that may lose the share's return as well. | Each measured figure has evidence of its own (`_lacks`). |
| P1-10 | With the VIX missing the market's states still read as whole, and a stop stood at 90 in place of 92. | `state_rows()`: each session's state is bound once, with the closes, the figures, a digest of the 250 closes, the time of the reading and the rule's version, and is used as it was bound. A state whose inputs are not whole by the live rule's own test is waited for; after ten sessions it is bound as not read. |
| P1-11 | A name that waits was priced by the provider's list of today. | The plan's own sealed entry decides (`planned`, written by the daily plan's cut, in a pull request of its own). Without it the name is not measurable, and says so. |
| P2 | | The read-back compares the time of the writing; a load job that failed for good is followed by the next name, and rows that are in are not put in twice; a half day is over at its own close. |

**Rulings Q1 and Q2.** A contradiction (a decision that is another one now; a session held as without one that has one) is written
at once as `contradicted` and ends that class of evidence for good. A decision that cannot be proven is marked `absent` at once;
it goes on when it answers within ten sessions (`answers`), and after ten it is `withdrawn`, for good. Other settings and ties that
do not hold stop the run and write nothing. A stream of prices that lacks evidence keeps the measurement that stands, is marked
`absent`, later `withdrawn`, and `answers` when it is told again; while it is away no figure of today is said of it. Going on after
a stop for good needs a registered amendment (ruling Q4); none is written, and the program has no way past the stop.

Tests: `tests/test_paper_portfolio.py` P13, `tests/test_paper_ledger.py` L10 and L12 to L14. Twenty-five deliberate breaks of the
new lines are each caught.

## After the automatic review of 4eeb1055 (24 December)

A name that no source has one price of was told "not measurable" and bound to no source, because there is none. `verify()` asked a source of every name, so the class would have stopped on its second run and on every run after it, also when the prices had come - and any name of the list, bought or passed over, could do it. It now asks a source of every name that something was measured of. Such a name stops nothing; when its history is stored later it is bound to its source then, and told again as a revision. Cases L15; the case was reproduced before the change.

## After the review of 1724b16a (24 December; HOLD: 12 of the reviewer's 15 cases failed)

| Finding | What was wrong | What it does now |
|---|---|---|
| P1-1 | Two rehearsals that contradict each other stopped the decisions of record for good. | The classes are taken apart before any seal is looked at (`receipts_of`). |
| P1-1 | The proof of one source was away, the other's was there: a contradiction, for good. | `against()` tells a proof that does not answer (absent) from another receipt, one more, or another withdrawal (a contradiction). |
| P1-1 | A technical receipt could be replaced by another one. | Its name, which is made of all that it says, is bound with the decision. |
| P1-1 | A receipt that was read before its prices were stored could go again without a word. | Every finished decision is bound the same evening, whatever the prices do. |
| P1-2 | A proof that came back after its ten sessions was accepted when no run had looked in between. | The deadline is held first (`check`, `shut_streams`). The same for a stream of prices: withdrawn is for good, and nothing more is told of it. |
| P1-2 | A history that was cut off marked nothing, or let an absent stream answer, dated by its own last day. | Prices that reach less far than what stands are missing evidence. A mark carries how far the evidence had reached and is dated by the last session that is over. |
| P1-3 | A history without its adjustment, or of the days after the decision alone, was bound for good and shut out the whole one that came later. | `choose()` needs a usable bar in the window; a source is bound with the first thing that is measured (`measured`). |
| P1-3 | A name whose prices came while the index's were still missing was held for lost evidence. | `_lost()` asks what an earlier run HAD. The share's result is told, and the missing index beside it. |
| P1-4 | A state that was changed in the table from weak to calm passed. | The id of every row is made of all that it says (`_id`); `verify()` makes it again before anything is calculated or written. The seal covers the marks of the evidence too. |

The reviewer's suite stands byte for byte in `tests/test_paper_review_1724b16a.py`: all 15 pass. Own cases L14 and L15. Twenty-nine deliberate breaks of the new lines are each caught; what no case could tell apart was taken out.

## After the review of 7293e9cf (24 December; HOLD: 11 of the reviewer's 22 cases failed)

| Finding | What was wrong | What it does now |
|---|---|---|
| P1-1 | A finished decision was bound only when the whole calculation went through. With the market's states not read, or an older proof away, it could be replaced the next day. A first run without any decision, or with conflicting seals alone, bound nothing. | `observe()`: both classes bind what their receipts say before a price, a state or the live rule is read, from the configured first session on, and also while the class is suspended. That a session had no decision is said only while every older one answers. |
| P1-2 | A name whose source could not be chosen was bought and stopped on a source that nothing bound; the index's return too. | No source, no price (`one_source`). `verify()` asks a source of every purchase and of every return of the index, and holds the ledger as it would be before anything is appended. A name is followed from its first decision that has a usable history (`source_of`). |
| P1-3 | One bar bound the index for good. A new name with one stored bar took the ledger back, and seven streams were marked absent. | The index is bound with its first return. Only what the ledger was measured on can take it back (`settled`); a name with too few days before its decision holds nothing back. |
| P1-4 | A portfolio that had been withdrawn went on to size the orders of new names. | A portfolio that is not told today gives a size only by the close that stands of the session before (`equity_before`); without it the name is not measurable. |

The reviewer's suite stands byte for byte in `tests/test_paper_review_7293e9cf.py`: all 22 pass. Own cases L16. Twenty-seven deliberate breaks of the new lines are each caught; two rules that no case could tell apart were taken out.

## After the review of 4892dde7 (25 December; HOLD: 8 of the reviewer's 12 cases failed)

| Finding | What was wrong | What it does now |
|---|---|---|
| P1-1 | A proof was away, there, and away again on one evening. The second absence had the first one's name, was not written, and the proof was accepted after its ten sessions. | Each absence and each answer has its number in its name (`_again`). A look that finds what the last one found writes nothing. |
| P1-2 | The index was bound by a calculation whose streams were held back, so no figure of it was in the ledger; and it was looked for around the first decision alone. | The binding is made from what the ledger takes (`measured(told)`). `source_of()` goes through the decisions in their order for the index as for a share, and leaves a decision whose source cannot measure it. |
| P1-3 | The bar of the 6th came back and that of the 10th was still away: the new telling reached further, and was refused as evidence that was lost. | `_lost()` compares what the two tellings cover: a portfolio covers every session before the one that it cannot tell. |
| P2 | With the first session of record in January, a rehearsal that was proved in November was in no ledger. | The rehearsals begin with the first proved one, or where their ledger was begun (`first_rehearsal`). `TFB_PAPER_REHEARSAL_FROM` still names another. |

The reviewer's suite stands byte for byte in `tests/test_paper_review_4892dde7.py`: all 12 pass. Own cases L17: thirty chains of eight looks at the proofs and thirty chains of seven looks at the bars, each at random, beside the single cases. Twenty-four deliberate breaks of the new lines are each caught; one condition that no case could tell apart was taken out.

## After the review of 92256f6e (25 December; HOLD: 8 of the reviewer's 12 cases failed)

| Finding | What was wrong | What it does now |
|---|---|---|
| P1-1 | A decision without a sealed entry, or with a day missing in the deep history, chose the source of every later one. The deep history ended the next day, so the later result, or the index beside it, was lost. | `choose_sources()`: the decisions are taken in their order, and the first one that is measured on the source that `choose()` takes for it names the source. Measured means the ledger's own calculation of it: the name by itself, its order in a portfolio, or for the index a return. The source of a name that is measured on none is a diagnosis: it is bound to nothing and holds nothing back. The preference between the two tables, and that a bound name never changes its source, stand as they were. |
| P1-2 | The tie of a source bore the session that the choice began with, not the one of the first figure. An order that did not fill dated the index too. | `measured()` gives the session of the first decision that something was taken of, for a share from its first fill or order without a fill, for the index from its first return. |
| P1-3 | A first session that was moved past the last finished one ended the look at the class before its settings were compared. | `observe()` leaves early only when nothing of the class was ever written. |

Found on the way, by random ledgers:

- A purchase that cannot be told on one source leaves the worth of its portfolio unknown, and with it the size of every later name, on the other source too. A source is now looked at with the portfolios as they are on it, and two names that hold each other back are looked at together.
- What is not told today (a stream that is held back or withdrawn) chooses no source.
- A name that was measured without ten weeks of history was waited for from the next run on, and not from the first. The same evidence, read twice, then said that a source was away.

The reviewer's suite stands byte for byte in `tests/test_paper_review_92256f6e.py`: all 12 pass. Own cases L18: sixty random ledgers of up to four decisions, two tables with gaps and three runs, each held to a witness (the ledger given the rows of one table alone), and sixteen single cases. Outside the repository 7,000 more such ledgers were run without a difference. Seventeen of eighteen deliberate breaks of the new lines are each caught. The eighteenth makes the choice once in place of until it stands; the other starting points then gave the same choice in every case. The repetition stays, because the choice has to be the one that it was made with.

## After the review of 0e770cce (26 December; HOLD: 3 of the reviewer's 9 cases failed)

| Finding | What was wrong | What it does now |
|---|---|---|
| P1-1 | An order that did not fill at the open, with the low of the day missing, is told by one way of the portfolio alone. The choice of a source looked at the primary way; the tie was made from all of them. So the source depended on whether the ledger had run on that evening. | One definition of what is measured, `decided()`, for the choice and for the tie: the ledger's own telling (`compute()`), by every way of every portfolio, less the streams that are not told today. Such an order binds the share. It does not bind the index: that takes a return of it. |
| P1-2 | Two purchases that need two different tables held each other back, and neither was bound. | The decisions are read evening by evening. The names of one evening that stand between two tables and that a portfolio buys are looked at together, in every combination. Taken is the one in which the most of them are on the table of their own first measured decision, so the preference between the tables stands as it was registered; of several the one that measures the most names. |
| "An exhausted iteration limit must be distinguishable" | The search gave up after ten rounds without a word. | More than 256 combinations on one evening (more than eight purchases, each between two tables) are not looked through. `Unsettled`: nothing of that class is told or bound that day, the run says so and is red, and the other class goes on. |

Found on the way:

- A name was refused by the first list for its small volume, and weeks later passed over by the other one on a day that only the research table holds. Bound to that table, its older order could not be told: the portfolio of that order, whole until then, ended on its first day in all five ways and was withdrawn for good after ten sessions. The code of 0e770cce and of 55dea236 did that. A choice that takes away what a portfolio tells up to that evening is now taken only when every other one does too.
- `_lost()` counted a place that a portfolio had reserved in the very session that ended its telling. The next telling did not have it, and the stream was marked absent. Of that session only what was executed is covered.
- The choice asks nothing of what the ledger has written. The same decisions and bars give the same sources, whenever it ran.

The reviewer's suite stands byte for byte in `tests/test_paper_review_0e770cce.py`: all 9 pass. Own cases L19: seventy random ledgers, each run on the evening of every decision, on one of them and once at the end, with the same source, date and index each time; and fifty-seven single cases. Thirty deliberate breaks of the new lines: twenty-seven are each caught. The other three change no end in any case, nor in 3,000 random ledgers outside the repository: whether a look that moves a name to a table on which nothing of it is measured is left out before the looks are ranked, whether of two equal looks the first or the last is taken, and whether the session of the evening itself counts among what a portfolio has told. They stay as they are written: the first says a rule, the second makes the end definite, and the third is the plain reading of "up to that evening".

## After the review of c7b6b3be (26 December; HOLD: 4 of the reviewer's 8 cases failed)

| Finding | What was wrong | What it does now |
|---|---|---|
| P1-1 | The names that are looked at together were those that any portfolio had bought by the day of the run. A purchase of a later day was counted on an earlier evening: nine names that were bought one a day stood together on the first evening, 512 combinations, and a late run stopped at the limit where a daily one went on. | An evening knows the decisions, the windows and the purchases up to it, and no later one (`choose_sources()`: `buys.get(s) <= evening`, `standing(evening)`). The limit of 256, its plain failure and the other class's independence are as they were. |
| P1-2 | The sources were chosen with every price that there was, and then the prices of a name that was waited for ended the run's window earlier. A decision beyond that window had given a name, or the index, its table. | `follow()` chooses again on the window that is actually told, until the choice and the window agree. What is told and what it is told on are of the same days. |
| P1-3 | The index was bound by the order of the decisions, with every return that there was by the day of the run. A return that came later, of an older decision, moved the tie in a ledger that was begun late. | The index is bound by the first return of it that a run could have told (`_index()`): from the session of the return, from the evening on which the share beside it stands so, and from the first decision that has the table. Of one day the decision's own table goes first, then the first table of all, then the older decision; another table binds nothing. A tie of a share is dated by the first decision that was measured by the evening of the choice. |

Found by myself on the same day, before the ruling, by comparing whole ledgers: the code of c7b6b3be told another ledger when it was begun late in 6 of 250 random worlds in which the index stands between two tables with days without trading. It is the fault of P1-3.

`compute()` keeps what it has worked out of a name for the length of a run, by everything that moves it (`memo`), so that looking at every evening with every choice costs one telling and not many. It no longer takes a list of names.

## Evidence for it

The reviewer's suite stands byte for byte in `tests/test_paper_review_c7b6b3be.py`: its 8 cases pass.

Own cases:

- L20: sixty random ledgers in which the index, or the shares as well, stand between two tables with gaps, days that are gone and days without trading. Each is run on the evening of every decision and on the one after it, on three days at random, and once at the end: the sources, their dates and every row that stands are the same. Three single cases.
- L21: sixteen random ledgers in which one name's prices stop, so that decisions lie beyond the told window. The sources and every row that stands are those of a ledger that never had those decisions, run once or on every evening. Five of the sixteen are the worlds, of 240, that the code of c7b6b3be fails. Two cases in which the market's states end before the prices.
- L22: `_index()` is pure, and four cases hold its rule clause by clause.

Outside the repository: 720 more random worlds of the same kind, in which the index or the shares stand between two tables, give the same ledger however it is run.

Seeded faults of this correction: 22, of which 18 are caught. The other four are of three guards, which change no end in any case of the suites and stand because they are the ruling's own words: `standing()` takes a source only from a decision up to the evening (two of the four; nor in 100 random worlds outside the repository); `asked` holds the windows up to the told session; the choice is called with the told window and not with the day to which the prices are whole. What they keep out can be measured by nothing: a decision of after the evening, or of after the told session, has no price or state that the telling reads.

Two things of the first draft of this correction were taken out again, because no case and none of 520 random worlds showed a difference without them: a second look at an evening after a tie, and holding a choice back for a single name's figure as for a portfolio's. Both are as c7b6b3be had them.

## After the review of 80c66a4c (26 December; HOLD: 12 of the reviewer's 24 cases failed)

| Finding | What was wrong | What it does now |
|---|---|---|
| P1-1 | A name whose first decision had just come, and whose prices had stopped before it, held the whole ledger back to its own last bar. A ledger that had run the evening before kept those sessions by what it had told; one that was begun that evening lost them. | `settled()` takes the session of each new name's decision (`since`). Such a name holds back from that session on and no further, whatever the ledger ran on before. Names that the ledger is bound to, and the ten sessions, are as they were. |
| P1-2 | Names that stood together in more than 256 combinations, on an evening that the prices or the states ended before, stopped the run: it looked at the evening before it knew that it could not reach it. | The choice goes no further than the states reach. When the limit is met, `sure_to()` says how far the prices go whatever is chosen: by the bound names, and by each new name that is waited for on any choice, on the table that reaches furthest. Where that is before the evening, the names are chosen again within it. An evening that the run can tell stays red, and the limit stays 256. |
| P1-3 | The ten sessions of a state that did not come were counted to the session that was told, so a price that stopped, or a second state that lacked, began its wait again. | They are counted to the last session that is over. How far the states are told is another question, and `through` answers that one alone. |

The reviewer's suite stands byte for byte in `tests/test_paper_review_80c66a4c.py`: its 24 cases pass.

Own cases: L23 (`settled()` by itself; a new name's decision with its table ended before, at or after it, begun on any evening; forty random ledgers run once, on the evenings before the later decisions, and on every evening), L24 (what ends a run before such an evening and what does not; thirty random ledgers with three looks an evening, each red or equal to the ledger of a search without a limit), L25 (the wait of a state, with and without a second gap, begun late or run every evening). 23 deliberate faults, all caught. The registry's words on what is waited for say the same (0.11.0, draft).

## After the review of c7c524e8 (26 December; HOLD: 4 of the reviewer's 6 cases failed)
P1, the limit still made the result depend on when the ledger ran. At an evening with more than 256 combinations `sure_to()` asked how far the prices go whatever is chosen, and lost what the evenings before had already chosen: a share that its portfolio measured, one that a later decision measured, one whose earlier decision had taken the table that ends, and the index by its first return. A ledger that had run on such an evening had them bound and stopped before the limit; one that was begun later was red.

Where `sure_to()` finds no earlier end, the names are now chosen through the session before that evening, with the same market, portfolios, exclusions and memo. What was measured there, the index too, is held to its source and its decision beside the bindings, and its prices say how far the run can go. An evening that the run can tell stays red, and the limit stays 256.

The reviewer's suite stands byte for byte in `tests/test_paper_review_c7c524e8.py` (sha256 4fdfb02c...): its 6 cases pass. The case of L24 in which one of two tables goes on is now the two cases that it was: the table that measures the name goes on (red), or the other one does (told to the first one's end). L26: thirty worlds at random, each red exactly where a search without a limit tells that evening, once and in two runs. Outside the repository 500 more worlds, none different; the code of c7c524e8 fails in two of the first 250.

12 deliberate faults, 7 caught. Three change no result: a measured name has its prices to its decision, so the decision's date holds nothing back further; the bound names were asked by `sure_to()` already; and with them the session that the ledger had reached. Two left out the held-back streams and the closes that stand of them; the reviewer's next suite catches both.

## After the review of 2d8dfb61 (26 December; HOLD: 3 of the reviewer's 6 cases failed)
Both findings stopped a run that could go on; neither gave a wrong purchase.

P1-1, a portfolio that was withdrawn for good still took part in the first choice. The run found out after that choice, and the limit could stop it there. The streams that are withdrawn by the last finished session are now left out from the first choice on, with the closes that stand of a source's own portfolio, and stay out when another stream is held back later.

P1-2, a name that nothing measures. The ordinary path waits for it on the table of its first decision when it has enough days before that; the look at the evenings before the limit counted measured names alone. It now counts such a name too, by the same rule, unless a later decision within the states' reach could move it. It stays unbound.

The reviewer's suite stands byte for byte in `tests/test_paper_review_2d8dfb61.py` (sha256 2e212f73...): its 6 cases pass. L26 has forty more worlds at random: names with holes at their decisions, and ledgers that ran before with a price taken away. Outside the repository 440 more, none different; the code of 2d8dfb61 fails in six of them.

10 deliberate faults, 6 caught. The other four are the rule's own words where no case tells them apart: that the withdrawn closes are kept when another stream is held back later; that the index is left out of the names that nothing measures; exactly as many days before a decision as the average needs; and a decision beyond the states' reach.

## After the reviews of e9aebc11 (27 December; the evidence's first day BLOCKING, the search beyond the limit RECOVERY)
The reviewer found three more runs that the limit of 256 combinations stops although they could have gone on, none of them with a wrong purchase, and ruled on their class. A stop by itself may follow in recovery. What may not: a stopped run said nothing of the evidence that went missing on its own evening, so the ten sessions began with the next run, and a portfolio that an unlimited search withdraws for good was accepted again.

A run that ends without a choice of sources (`Unsettled`, on whatever path) now writes one thing: for every stream of that class that stands, that its evidence was not looked at on this session, as an absence, under the class's seal. An earlier absence keeps its first day, and one that has lasted more than ten sessions is withdrawn, as on any evening. No figure, source or state is written, and the run stays red. The next run that tells a stream says that it answers. The ordinary evening's calculation is as it was.

This is stricter than a search without a limit, never milder: a stream whose evidence was whole all the time is absent for the days of the interruption, and one that is not told again within ten sessions is withdrawn.

A run that stops for another cause, or that never starts, writes nothing, as before; what is missing then is dated by the next run that looks.

**The limitation**, in the registry as `an_interruption` in the reviewer's words: the search is limited to 256 combinations on an evening, and a class whose choice cannot be settled may stop even when an earlier reporting end could have been established. Three such cases are known: a stream that is held back for the first time on that day, a later decision that cannot be measured on any source, and an index of which no return can be measured. Their correction and the reviewer's suite for them follow in recovery.

The reviewer's suite is `tests/test_paper_recovery_e9aebc11.py` (sha256 03c848e4... as he gave it): its 4 cases pass, 2 of them failed before. L27 has runs that are stopped on the evening of the loss, after it, or on both.

## After the review of bc56c427 (27 December; HOLD: 3 of the reviewer's 7 cases failed)
P1, a shorter history could answer. The mark of a stopped run asked for no more evidence than what stood, so prices that ended before the stopped session answered it, and a loss that went on began its ten sessions anew. The mark now asks for evidence through its own session. As long as an absence that a stopped run is part of goes on, a later session that is stopped too, or on which the evidence is looked at and still missing, asks for more: one row more of the same absence, under the seal, with its first day. The end of the ten sessions is looked at first, and the same reading again writes nothing. An absence without an interruption is one row, as before. The registry says it: restoration must cover the interrupted session, and preserves the original absence date.

The reviewer's suite stands byte for byte in `tests/test_paper_review_bc56c427.py` (sha256 64408ef3...): its 7 cases pass; one of them catches the missing check before writing. 9 deliberate faults, all caught. The assertions at the end of his suite before it allow the further rows of the same absence, as he ruled; the first day and the end that it asks for are unchanged.

## After the review of 1c57ad26 (27 December; HOLD: 1 of the reviewer's 2 cases failed)
P1, a stopped run on the first day of an ordinary absence. It asked for no more evidence than the absence did, so it left no row, and the later runs did not know of it: a history to that day answered. The stop is now one row of the absence when the absence was an ordinary one until then, whatever it asks for. The same reading again writes nothing.

The reviewer's suite stands byte for byte in `tests/test_paper_review_1c57ad26.py` (sha256 032a1b09...): both cases pass.
