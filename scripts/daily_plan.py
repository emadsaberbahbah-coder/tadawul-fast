#!/usr/bin/env python3
"""
scripts/daily_plan.py - TFB Daily Plan
======================================
VERSION 1.0.0 (2026-11-10) - NEW SCRIPT

WHY (owner review, Tue 10 Nov 2026 13:05 Riyadh, verbatim: "my concern is
about recommdadtion stability and how is recommdadtions is change over hour
... at least should be between 2 or 3 recommdadtion to be invested as of each
day and other can be in the pipeline , also change of recommdadtion one hour
there is recommdadtions and after next hour it's removed ... also V2 of top
investment should be matching and alinged with the mian page").
Evidence (project doc TFB_Recommendation_Stability_Review_and_Daily_Plan_
Design_2026-11-10):
  - v_selection_log, 6-9 Nov: 32 board versions in 77 hours; 17 names over 10
    seats; 4 of 319 seat-slots carried a ticket; EXECUTABLE in 3 versions.
  - Main page, 10 Nov: 16 names qualified on merit, 0 seated as a plan; 9
    deferred for an analyst target held 1-5 h, 7 awaiting a 3-day confirmation.
  - The funded cockpit render (pdIbkrEvidenceFollowUp) timed out at the Apps
    Script 6-minute limit on all 7 logged attempts of 9-10 Nov.
  - v_board_episodes since 1 Oct: 61% of seats last one day or less.
A ticket existed only while six conditions held at the same moment, each one
re-tested on every render. Nothing recorded "this is today's plan".

WHAT: one decision per day, frozen.
  - CUT: once per Riyadh day, from the first FINISHED render of the main page
    (Top_10_Investments status 'ok', made today) whose source readiness reads
    VERIFIED; from TFB_PLAN_UNVERIFIED_AFTER_H o'clock on, a finished render
    that is not verified is accepted and every pick reads CHECK.
  - PICKS: the engine's own merit list ('ALL QUALIFIED - INVEST opportunity
    set', sorted by the engine's score) is walked in order; the first
    TFB_PLAN_PICKS names that pass the execution gates are the day's picks:
    not already held, not sold in the last TFB_PLAN_COOLDOWN_DAYS days, a
    fundable currency (TFB_PLAN_FUNDABLE_CCY), a price on its source page, no
    earnings inside TFB_PLAN_EARN_DAYS days, no ex-dividend of
    TFB_PLAN_EXDIV_PCT % or more inside TFB_PLAN_EXDIV_DAYS days, the sector
    cap, and no engine deferral other than the two soft ones (a held analyst
    target up to TFB_PLAN_HELD_TARGET_MAX_H hours; awaiting confirmation).
    Yesterday's unexecuted picks keep their place while they still qualify
    inside the first TFB_PLAN_KEEP_RANK ranks.
  - SIZING: deployable cash (panel cash less the cash floor) split equally
    over the picks, each capped at the smaller of the per-seat weight cap and
    the size at which the stop loses TFB_PLAN_RISK_PCT_NAV % of NAV; a pick
    below the minimum ticket goes to the pipeline.
  - FREEZE: a later run on the same day never changes a pick, its entry,
    quantity, stop or targets. It only refreshes the status: OPEN / WAIT /
    CHECK / EXECUTED / INVALIDATED (with the reason).
  - PIPELINE: every other qualified name with what it is waiting for.
Reads only: Top_10_Investments, Global_Markets, Market_Leaders,
Calendar_Events, Dividend_Events, _Portfolio_CostBasis. Writes only its own
two tabs: _Daily_Plan (the ledger) and Daily_Plan (the page). Never calls the
backend, never calls a broker, places no order.

1.0.1 (2026-11-10): the earnings and ex-dividend gates count days from the
DATE on the calendar row to the Riyadh plan date, not from the stored 'Days To'
column, which is as of the calendar sync (10 Nov: ZTO.US read 8 days from the
9 Nov sync while 17 Nov was 7 days away, so the 7-day gate passed it). A pick
without an engine 12-month ROI carries the label 'no 12-month target'.

1.1.0 (2026-11-10): THE EVIDENCE RULE (TFB_PLAN_EVIDENCE = off default |
observe | on). Measured on matured INVESTABLE records outside Tadawul, 1W-1M
horizons, one row per symbol and week (v_outcome_excess joined to
v_signal_history, entries 31 Aug - 10 Nov 2026): a name whose Risk Score was
under 30 AND whose analyst target stood 15% or more above its price finished
up in 72.2% of 72 symbol-weeks (34 names; beat its benchmark in 83.3%); the
other INVESTABLE names finished up in 43.6% of 110. By half: 77.2% and 66.4%
of records. The 11 records entered in November read 36.4%. This is an in-sample
reading over ten weeks, so the rule ships as a LABEL first:
  observe  every qualified name carries 'evidence rule PASS / FAIL / n/a' with
           its two numbers; picks are chosen exactly as before.
  on       a name that is not PASS is not picked (pipeline: 'evidence rule not
           met'); every other gate is unchanged.
Tadawul names read n/a: the rule was not measured as a pass there. Two more
columns are read from the source pages (Risk Score, Target Price); nothing new
is written outside the two tabs. Knobs: TFB_PLAN_EV_RISK_MAX (30),
TFB_PLAN_EV_UPSIDE_MIN (15).

1.2.0 (2026-11-11): HOURLY STATUS ON LIVE PRICES (owner, 12:52 Riyadh: the
outcome pages refresh at least every hour, automatically, with the new data).
The workflow runs every hour. The picks stay frozen; their status (OPEN /
WAIT / CHECK / INVALIDATED) is checked against the last traded price from the
Yahoo chart (TFB_PLAN_LIVE_PRICE = on) instead of the source pages' price,
which moves only when a sync lands (three times a day); the reason carries
'(live HH:MM Riyadh)'. A name with no live price keeps the page price. The cut
itself still uses the source pages, as before.

1.3.0 (2026-11-11): ACTIVE HOURS AND THE EARLIEST CUT (owner, 14:16 Riyadh:
one schedule for the outcome pages, every hour while a market is open). The
workflow runs at minute 20 from 07:20 to 23:20 Riyadh, plus after every sync.
No plan is cut before TFB_PLAN_CUT_FROM_H o'clock Riyadh (7): an after-sync
run that lands after midnight, or a manual run at night, waits for the morning
sync instead of cutting the new day's plan from a midnight render.

1.4.0 (2026-11-11): DIVIDEND TAX (owner, 17:01 Riyadh, on buying after the
ex-dividend drop: "need to consider that as well"). A Saudi resident keeps 70%
of a US dividend (30% withholding) while the price falls by the full amount
on the ex-date, so buying in the days before it costs 30% of that dividend
(SUPN, 2 Nov: 95 x 8.13 = 772 USD, about 232 withheld). With TFB_PLAN_DIV_TAX
= on (default), a US-listed name (.US / USD) whose ex-dividend falls within
TFB_PLAN_DIV_TAX_DAYS days (10) waits in the pipeline when the withholding
cost (TFB_PLAN_WHT_PCT, 30, of the dividend over the price) reaches
TFB_PLAN_DIV_TAX_MIN_PCT % of the price (0.25); it can be picked after the
ex-date. A smaller cost is a label on the pick. Tadawul names carry no US
withholding. The 3-day ex-dividend gate above is unchanged.

1.6.0 (2026-11-13): CASH FROM THE CASH LEDGER. The plan sized its picks from
the main page's "Cash Available (SAR)" cell, which the owner types. On 13 Nov
that cell still read 33,125 SAR the morning after two buys; the _Cash_Snapshot
tab already read 17,547 SAR (the broker's figure). The plan sized three buys
for about 21,700 SAR - more than the cash in the account. The cut now reads
the latest balance on _Cash_Snapshot as well: TFB_PLAN_CASH_SOURCE = lower
(default: the smaller of the two, so a stale cell can never over-size) |
snapshot | panel (as before). An unreadable snapshot leaves the panel figure.

1.7.0 (2026-11-13): CASH FROM THE BROKER (owner, 11:51 Riyadh: "the action plan
should be as per the cash available on IBKR"). TFB_PLAN_CASH_SOURCE = ibkr (the
new default): the cut sizes from the newest read-only IBKR capture
(scripts/ibkr_capture.py) when it is at most TFB_PLAN_IBKR_MAX_AGE_H hours old
(30) - the smaller of its cash and settled cash, less every working BUY order,
at the 3.75 peg. Without a usable capture the 1.6.0 rule stands (the smaller of
the typed cell and the cash ledger). The run log no longer prints a cash amount.

1.8.0 (2026-11-15): NO NEW MONEY AT THE FORECAST CAP (owner, 13:25 Riyadh:
"go with the best option and beneficial for the project as overall").
Board episodes of US names, 10 Jul - 15 Nov 2026 (v_board_episodes), split at
the engine's pre-registered cap line (opportunity_builder
RANK_CAP_ENGINE_ROI_PCT = 34, fixed on 27 Oct before any data):
                     up after 20 days        up after 5 days
  Jul-Aug  cap 34+   39% (28, avg -0.1%)     36% (28)
           below     63% (32, avg +2.0%)     47% (32)
  Sep-Nov  cap 34+   28% (46, avg -3.5%)     32% (73)
           below     52% (75, avg -1.0%)     60% (199)
The owner's own fills agree: of the purchases matched to a board row, the
ones at the cap won 2 of 7. The forecast is capped near 35%, so "at the cap"
means the model's highest forecast, and those names have done worst.
TFB_PLAN_ROI_CAP = on (default) | observe | off:
  on       a name whose Engine ROI % (12M) is at or above TFB_PLAN_ROI_CAP_PCT
           (34; a value outside 20..100 reads 34) is not picked; it waits in the pipeline with
           "12-month forecast X% is at the cap (34%+): no new money".
  observe  the same words as a label; picks are chosen as before.
A name without a 12-month forecast is not judged here. Today's frozen picks
are not touched: the rule applies from the next cut. Every other gate is
unchanged.

1.9.0 (2026-11-15): THE CUT WAITS FOR THE BROKER'S CASH FIGURE (owner, 11:42
Riyadh: the recommendation must be consistent; 14:44: review and improve).
Sunday 15 Nov, run 43676720706: the plan was cut at 07:36 Riyadh. The newest
IBKR capture was Friday's 23:06 one, 32.5 h old (limit 30 h; no capture is
written on Saturday and the daily one lands at 08:41), so the cut sized from
the cash ledger instead of the broker's figure and the plan froze for the day.
A usable capture arrived an hour later and was never used. All day the Top 10
pages carried a sized ticket that the Today Action Plan held back (PAGES
DISAGREE). The same gap opens every Sunday.
TFB_PLAN_IBKR_WAIT_UNTIL_H = 11 (default; 0 = off = 1.8.0 byte for byte):
with TFB_PLAN_CASH_SOURCE=ibkr, a run that READ the capture folder and could
not use the newest capture cuts nothing before that hour (Riyadh); the page
says what it waits for. With the reader off (TFB_IBKR_CAPTURE) or its folder
not set up, no capture can arrive and the cut does not wait. The hourly run cuts as soon as a usable capture is
there. From that hour the cut goes ahead on the 1.6.0 rule as before, and the
plan says so: every pick carries the label, and every name waiting for cash
the words, "cash from the cash ledger | typed cash cell, not the broker
(<why>)". A plan that
exists is never cut again; nothing else changes.

1.9.2 (2026-11-17): A DAY ORDER READ BEFORE THE US CLOSE DOES NOT SIZE THE CUT
(owner, 17 Nov 09:44 Riyadh: "there is no recommendation for investment - is
that correct, or a system deficiency?"). The cut of 17 Nov ran at 07:31 Riyadh
on the capture of 23:05 the evening before. That capture listed a day order
to buy that expired unfilled at the US close an hour later; capture_cash still
took its amount off the broker's cash, the figure fell under the cash floor
and every candidate read "cash: 0 SAR per pick". The capture of 08:41 showed
the full cash, and the plan was already frozen. With TFB_PLAN_DAY_ORDER = on
(default; off = 1.9.1 byte for byte) a capture that lists a working day order
to buy (ibkr_capture 1.1.0 "day_buys") and was read before a US session close
that has since passed gives no cash figure: the order may have filled or
expired, so the free cash is not known. The 1.9.0 rule then applies unchanged:
the cut waits for the next capture until TFB_PLAN_IBKR_WAIT_UNTIL_H, and from
that hour cuts from the cash ledger and says so. A capture without "day_buys",
a GTC buy, or a capture read after the close is used as before.

1.9.1 (2026-11-17): A PRICE WITHOUT A QUOTE TIME NEVER OPENS A PICK (review of
16 Nov: an isolated replay of the status refresh returned OPEN for a price
whose quote time was missing; confirmed in pick_status, where the 1.5.0 age
test ran only when a time was there). A price whose time is not known cannot
be shown to be current. With the age limit on (TFB_PLAN_QUOTE_MAX_AGE_H > 0)
and TFB_PLAN_QUOTE_TIME = required (default), such a price reads CHECK - "the
price X has no quote time: not shown to be current" - and can neither open
nor invalidate a pick, exactly like a price past the age limit. A live quote
(TFB_PLAN_LIVE_PRICE) always carries its time, so this bites only when the
live quote failed AND the source page's row has no 'Last Updated (UTC)'.
TFB_PLAN_QUOTE_TIME = optional restores 1.9.0 byte for byte. The cut itself,
the picks, their sizes and levels are unchanged.

1.10.0 (2026-11-18): NO NEW US BUY IN A WEAK MARKET, AND A SECTOR LIMIT THAT
COUNTS WHAT IS HELD (owner, 18 Nov 14:51 and 14:56 Riyadh, after two weeks of
market shocks: "do we need to change the limits ... or the scoring?" - "yes,
let's start building and activating"). Measured that day on the archive:
  - a USD pick made while the US market was 'weak' closed higher five sessions
    later 37.8% of the time, average -1.03% (143 picks); in a 'calm' market
    54.1%, average +0.29% (229). Picks in other currencies did not show it.
    The market was 'weak' or worse on every session since 30 Oct, and the four
    buys of 12 and 16 Nov were all made in it;
  - raising the score or the confidence limit would not have helped: neither
    ranks outcomes (v_signal_edge: no edge at 1 week, 2 weeks or 1 month);
  - five of the eight holdings sat in two groups (three banks, two shipping
    names) and each group lost the same amount in two sessions. The sector
    limit counted the day's picks only, never what was already held.
(a) TFB_PLAN_REGIME = off (default) | observe | enforce. The US market regime
    is read once per cut (scripts/market_regime.py: the same five labels and
    rules as the archive's v_market_regime). Under enforce, while the label is
    one of TFB_PLAN_REGIME_BLOCK (weak,stress,drawdown,crash_day) a candidate
    priced in TFB_PLAN_REGIME_CCY (USD) is not picked: it waits in the pipeline
    with "US market is <label> ...: no new US buy until the market is calm".
    Under observe the same words are a label and every pick is unchanged. A
    regime that cannot be read never blocks: the plan says "market regime not
    read: the rule is not applied". Holdings, stops and sells are untouched.
(b) TFB_PLAN_SECTOR_HELD_MAX = 0 (default: off) | n. With n > 0 a candidate is
    not picked while the names already held in its sector plus the day's picks
    in it reach n: "sector limit with holdings (<sector>: h held + p picked;
    the limit is n)". A held name's sector is read from the source pages; one
    that is not listed there is not counted. The day's own limit (the board's
    Max Per Sector) is unchanged.
Both are measured every week against outcomes (v_regime_outcomes); the words
of each rule are on the page, so a blocked name always says why.

1.40.4 (2026-12-27): A PICK IS A TICKET OF WHOLE SHARES [WHOLE-TICKET] (ChatGPT's review of ef1a6536).
(a) A pick kept from the previous plan keeps its shares, or as many as its own size limit still allows. Where that was not one share the pick
was published with a quantity of 0: a row that is no ticket, which the day's receipt refuses. It now waits and says so ("cash: kept from the
previous plan, but its size limit of ... SAR is below one share"). It takes no part in the split of the cash either: counted in it, it made every
share too small for a pick that then waited in its place. No name from outside the day's admitted ones takes its seat: that would be another
rule of selection.
(b) The minimum ticket (TFB_PLAN_MIN_TICKET_SAR) was tested on the shares that the source page's price buys, while the row is published at the
entry, which is that price less a dividend that leaves it on the session. Five shares at 108 passed at 2,025 SAR and were published at 106 as
1,987.50. It is now tested on what is published, shares_at(): the same shares at the same entry. That goes both ways: a ticket that a lower entry
brings to the minimum passes. A name without a dividend on the session is judged as before.
(c) One count of whole shares, whole_shares(), for every size. A sum that pays for its shares exactly bought one less wherever the machine's
division fell under the whole number: 2,007.00 SAR at 267.60 dollars was one share, and no ticket.
(d) The observed order (TFB_PLAN_RANKER = observe) is recorded at the source page's price while the commission test is off or observed. It is tested
at that price again: under (b) it could hold a ticket of no share, or one under the minimum.
No setting, limit, order or rule of selection changes. Rollback: git revert.

1.40.3 (2026-12-25): A BLANK FORECAST IS NOT UNDER THE CAP [CAP-BLANK] (the owner's request of 25 Dec to look for faults that hide in good runs).
The rule of 15 November - no new money for a name whose 12-month forecast is at the cap (TFB_PLAN_ROI_CAP, 34 %) - reads the main page's
"Engine ROI % (12M)". The pages leave that cell empty when the stored return and the row's own price and forecast price disagree
(core/sheet_presentation: sheet_tuple_conflict), which is so on one to eight of the qualified names on most days. An empty cell passed the
rule. From 16 November to 25 December two names stood on the list at 40 % and 41 % that way, on three days; neither was picked (another rule held
them). Now an empty cell is worked out from the source page's own row, Forecast Price 12M against Current Price, for this rule alone:
cap_reading(). The numbers are read whole, in every format of the sheet, and compared exactly; what stands there and is no complete number
holds the name, and says so. A name with no forecast price either stays as it was: not at the cap, and labelled. The cut's record keeps the two
cells, the figure and the verdict of each name that was judged that way. The table, the ranks, the evidence rule, the honest forecast and
the second list (its cap is off) are unchanged. The source price itself has that one reading too: the ticket is sized by the number that
the cap rule read, and a cell that is no whole positive number is no price (ChatGPT's review of 5a925119). Rollback: git revert.

1.40.2 (2026-12-24): A SESSION WITHOUT A ROW BREAKS THE CONFIRMATION [CONFIRM-SESSIONS] (ChatGPT's P2-1 of a66133c9: "Preserve empty sessions
explicitly throughout the confirmation window"). confirm_read() counted the last sessions that the ledger holds; a session on which no plan
was cut, or whose cut left no row, was passed over. It now walks the market's own calendar. TFB_PLAN_CONFIRM is observe: a label and the
READY words change, and no pick. Rollback: git revert.

1.40.1 (2026-12-24): A CALENDAR RUN THAT ASKED AND PUBLISHED NOTHING STANDS IN THE WAY [FAILED-PUBLICATION] (ChatGPT's ruling before the
freeze). A run whose record would not fit its cell published nothing, as it should - and had just read a report of 12 November, while
the page that was left said 24 December; the cut that followed bought on the older page. The cut now reads the mark that a run leaves
before it asks the provider (run_calendar_sync 1.3.7) beside the last run's record: when the two are not of ONE run the calendar is not
shown to be the whole of what is known, and the main list's day is technical, whatever its names say, until a run has published.
After ChatGPT's review of 0ee57970: what a run says after the cut counts too, until the day is sealed. calendar_since() holds the main list's
picks to the calendar as it stands at a later moment: a run that asked and published nothing, an answer that was no report, a nearer
report, another dividend inside the days of the two rules, a dividend tab that the run's record does not bear out (dividend_tab_fault: one
rule for the cut and for this). The receipt asks it (decision_receipt 1.0.5). The cut, its later looks and the status of a pick are as they
were: a near report withdraws a pick by the plan's own rule. After its review of eaf15b1a: the later reading looks the dividend tab up by
security, as the cut does, and stop_crossed() is the plan's own stop rule on a price, its time and the ticket alone, for the receipt.
After its review of 3b824b62: a damaged money column of the lots does not stand in the way of that rule; a look whose lots name a pick and do
not say whether it was bought takes nothing back (unsaid_lots). After its review of 27a64105: such a look gives that pick no verdict at all.
It reads CHECK - neither to be bought, nor withdrawn, nor said to be bought - and the next look that can tell decides. A lot that is Active
without a day on which it can have been bought is such a lot too, and of two columns of one name neither is believed (lot_day, lots_header).
After its review of 4c22b9b2: the cell of that day says one whole date or none (lot_date), and whose a lot is, is said by the security: under
another spelling of a pick's name a lot that is held is one that cannot tell, and at the cut the name is held already (lots_of).
After its review of ecee1f95: a name that was sold rests under every spelling of its security (lots_of); two rows of the main page that are one
security make the main list's day technical (plan_publication.repeated); and the rebound list buys no security that the main list has.
After its reviews of f24b1f11 and ad15fd36: a holding is counted in the sector of its security, however its lot spells it, and once in every
sector that the rows of that security name - no order of the rows decides which of two is so.
Pure: calendar_since, dividend_tab_fault, stop_crossed, unsaid_lots, lots_header, lot_date, lot_day, lots_of. Rollback: git revert.

1.40.0 (2026-12-24): A DIVIDEND REQUEST THAT FAILED IS NOT "NO DIVIDEND" [DIVIDEND-EVIDENCE] (the pre-freeze follow-up that ChatGPT's
reviews of #1359 kept apart). The calendar's run asks the provider for each name's next declared dividend. A request that timed out left
a row like that of a name without a dividend: the plan bought it at a price, a size and a stop that the dividend leaves the next morning.
With the record of the cut on (TFB_PLAN_PUBLICATION), a name of the main list is read against what the calendar's run KNOWS of its
dividend (run_calendar_sync 1.3.6, in the run's own record): dividend_evidence(). No answer that was due: the name waits, and a list that
had to judge it has decided nothing that day, as with an earnings answer. A provider that cannot answer for it: it waits by rule. A
dividend inside the days that the plan's two dividend rules look at, whose amount is not known in the price's own currency: it waits by
rule (it was bought with a note to lower the levels by hand). The tabs and the run's record have to agree. What is known and near is
judged by the plan's own rules as before, also where the day's request failed; a dividend that only the tab shows and the record does
not hold turns the name away and decides no day. After ChatGPT's review of 10c21c5a: only a name that the record says was ANSWERED is read as
answered; the tab's row has to be the record's in its day, its amount and its currency; and the rules read EVERY dividend that the run knows
(dividends_between) - what leaves the price inside a rule's days is their sum, and the entry gives up those alone whose ex-date is on or
before the session (0.05 on the session took 8.00 of two days later with it, and the name was bought). The names of the rebound list are not on the calendar's
pages; its own rules stand. The cut's record keeps it ("dividend"), and seals no entry for a name whose price a dividend of unknown size
may leave. After its review of 5bdf9f08: the sums and the two limits are read on exact decimals (exact), and the cut says of which names one
of the two rules took the seat ("decided"), so that the receipt holds that to the record too. After its review of 577ef970: the tab's rows are
held to a name by the calendar's own word for the security (plan_publication.security_key), not by the letters of the page.
Pure: dividend_rows, dividend_evidence, dividends_read, dividends_between, exact. Rollback: git revert (plan_publication 1.1.1, decision_receipt 1.0.4,
run_calendar_sync 1.3.6 and calendar_provider 1.6.0 go with it). Tests: tests/test_dividend_evidence.py.

1.39.0 (2026-12-24): THE CUT KEEPS THE ENTRY OF EVERY NAME [ENTRY-SEAL] (ChatGPT's ruling Q3 on the paper ledger: "seal the calculated
hypothetical entry and its adjustment inputs for every candidate before the freeze"). The record of the cut (sizing.names) holds for each
pick and each name that waits what 1.15.0's rule gives it: the entry, the price and its time, the dividend and the days to its ex-date as
the calendar had them, the days to the session, what was taken off and whether it was applied (planned_entry). The rule itself is the
same and stands in one place. Nothing else changes: no pick, size, level, order or page.

1.38.0 (2026-12-23): WHAT IS MISSING IS NOT A PASS [SELECTION-EVIDENCE] (an outside review of the selection criteria, 23 Dec
2026; ChatGPT reproduced each case on main 2a0746bb and ruled that they are corrected before the paper record starts: "the selection
freeze prevents performance-driven tuning; it still permits corrections that enforce the rules we intend to test"). Three places took
missing evidence for a pass:
  the forecast record  with TFB_PLAN_HONEST=enforce the record holds a name back and orders the candidates, and the profit test reads
                       it. With the tab absent, a column of it gone or a blank row before its bands the rule dropped out, another name
                       took the seat, and the day was still a decision on whole evidence. The cut now reads what the record was
                       (plan_publication.record_state): a record that a rule needs and that is not whole is not used at all, every
                       pick says so, and the publication record holds it, so the day of a source that needed it is technical
                       (decision_receipt.py 1.0.2). A name that a whole record does not measure is as before: never held, last in order.
  the score            under TFB_PLAN_STABLE=strict a name whose Score cell was blank passed the entry level, a kept pick too, and
                       "72abc" was read as 72. Strict now needs the cell to be a number from 0 to 100; else the name waits and says
                       why. The rebound list has no such score and is not asked for one, as before. prefer and off are 1.37.0 to the word.
  the earnings date    a name without a date passed the 7-day rule with a label, and a calendar whose provider had failed looked the
                       same. The rule itself is as it was (a report in 0 to TFB_PLAN_EARN_DAYS days holds the name). What changes is
                       what the plan says and keeps: each name of the main list is CLEAR (a date ahead, beyond the window), BLOCK, or
                       UNKNOWN - no date ahead, a date that is past, a day count without a date. UNKNOWN stays eligible on paper, says
                       so on the name ("on paper only") and is kept in the publication record with the calendar's health; a name
                       whose calendar had failed makes its source's day technical. The rebound list's own rule is unchanged.
No setting is added and none changes. The Calendar_Events page must carry its Source column to be whole (it does since 1.1.0 of the
calendar sync). Rollback: git revert, with plan_publication 1.1.0 and decision_receipt 1.0.2.
AFTER CHATGPT'S REVIEW OF THE FIRST CORRECTION (fa11e129, 23 Dec: the strict score accepted; five ways that missing evidence still
reached a decision, each reproduced through the plan and the receipt). All of the following holds with the record of the cut on
(TFB_PLAN_PUBLICATION, on in every workflow): it is with that record that a day is a decision at all. Off is NOT a rollback to 1.37.0
(ruling n on 5b57d31b): the strict score, the record that is not whole and the profit test's faults apply with it off too; what needs
the record of the cut - the technical day, the earnings evidence, the right to a kept pick - does not. A rollback is git revert.
  P1-1  A TECHNICAL DAY GIVES NOTHING TO THE NEXT. 10 Nov, the record missing: QQA picked, technical. 11 Nov, the record whole: QQA at
        68 kept its seat at the level of a pick that stays (67) and before every other name - an economic BUY that rested on a day
        which had recommended nothing. At the cut the plan now asks plan_publication.technical() which of its lists could decide: the
        main page verified and its table whole, every table that is read whole, the forecast record whole where a rule needs it, an
        earnings answer for every name that had to be judged, the numbers of a profit test that decides, and for the rebound list also
        the main list itself, whose seats it takes. A list that could not decide makes no pick: the names it would have picked are
        written as DIAGNOSTIC rows - their levels for a reader; no quantity, no amount, no risk, no status - and every row of the list
        begins its labels with "TECHNICAL DAY of the ...". The next cut reads kept picks and kept sizes from Kind PICK alone, and a row
        under that label is no listing in the history that the confirm rule counts: the day stands there as one on which no name was
        listed. The exit plan, the action plan, the paper book, the pre-open check and the consistency check read Kind PICK too, so
        none of them takes such a name for a recommendation. Lots that the broker reports are read from the cost-basis ledger, as
        before, whatever the plan said of the name. The page shows the names under "TECHNICAL TODAY - NOT PICKS".
  P1-2  A REQUEST THAT FAILED IS NOT AN EMPTY ANSWER (calendar_provider 1.5.0, run_calendar_sync 1.3.4). Each row of the calendar says
        how and when its own earnings request went. A name of the main list is CLEAR or BLOCK by a date that has its time and its
        source; UNKNOWN and eligible on paper when its request was answered, not more than 36 hours before the cut, with no report
        ahead; UNKNOWN and not eligible, by rule, when the provider cannot answer for it or when a fresh calendar was never asked
        about it (it came to the main page after the calendar ran); and UNKNOWN and FAILED in every other case - then the name waits
        ("not ready: its next report is not known - ...") and, if no other rule had already turned it away, its list is technical.
  P1-3  ONE TABLE OF THE FORECAST RECORD IS JUDGED AND READ. plan_publication.record_state() returns the rows that it judged, and a rule
        that decides reads those and no other parse of the page. It holds the table to its own shape - one header, the horizons the
        record has, the thirds beside their row of all calls and adding up to it, limits that agree and stand in order, readings that
        their own counts and results give, shares between 0 and 100 - and to what its producer wrote: the row count and the digest of
        the rows' keys (forecast_record 1.0.2). A record built more than 36 hours before the cut is none (ruling d).
  P1-4  A NUMBER OF THE PROFIT TEST THAT IS NOT THERE IS NO PASS. profit_reading() returns the verdict with every number it was read on;
        a share that is missing or is no share is a fault, the verdict is FAIL, and the record of the cut keeps the numbers, also with
        the labels off and on the rebound list's pass. A row that reads "no index read" is whole: FAIL, no fault. A test that only
        observes binds nothing (P2-2): record_needed() asks whether a rule DECIDES on the record.
  P1-5  A DATE THAT AN EARLIER RUN SAW counts with its time, not after the cut, and its source by name; without them it clears
        nothing, and inside the window it still blocks.
AFTER CHATGPT'S REVIEW OF THAT CORRECTION (5b57d31b, 23 Dec: "the original five corrections are substantial, and their supplied
regression cases pass"; ten more cases in which incomplete evidence still made an economic decision or reached the next day's
selection, and its rulings g to o). Still 1.38.0; no scoring weight, entry level or order of the candidates changes.
  P1-1  AN EMPTY OR TECHNICAL DAY IN BETWEEN ENDS A KEPT PICK'S RIGHT. 9 Nov QQA picked, 10 Nov a day that listed no name, 11 Nov QQA at
        68 against 80: QQA kept its place, because the plan reached back to the last day on which the ledger held a row.
  P1-2  A PICK ROW ALONE IS NO RIGHT. Inside the receipt's window a whole cut lists no name - the list's decision of the day is NO BUY -
        and five minutes later a name is cut as a PICK; or a pick is sized on a price stamped after the cut and the receipt holds the
        day technical. Both rows gave the name its place the next day.
        BOTH were first answered by the plan's own judgement of its record ("accepted"); the review of a66133c9 showed that this
        proves nothing - see P1-1 to P1-3 below. A day before that was cut and listed nothing stands in the confirm rule's history
        as a day without a name.
  P1-3  A ROW OF A TECHNICAL DAY CARRIES NO ORDER OF A PAPER ARM. A pipeline row of a technical list still said "[observe] trial 15: 22
        share(s), limit 50.5, stop 46" and arm L bought it. Such a row is written without its trial and upside-arm labels
        (ARM_LABELS), and paper_book 1.9.1 refuses every row under the technical label.
  P1-4 to P1-7, rulings i, j and k  THE EARNINGS EVIDENCE (calendar_provider 1.5.0, run_calendar_sync 1.3.4; earnings_evidence()).
        Each request answers for its own codes alone, and an answer is read whole or it has failed - a date that could be read from a
        failed answer still blocks. A decision page that came back empty or without its Symbol column stops the calendar's run. The
        earnings date has its OWN time, in its own note: when the answer that first gave it was seen - never the row's one time for
        two dates, never renewed by carrying. A date beyond the window clears only as such an answer, not after the cut and not more
        than 36 hours before it, from the named provider; a date inside the window blocks however old. And a name WITHOUT a row waits
        by rule only when the calendar is shown to be the whole work of one run that harvested the plan's page: the run's own record
        (_Run_calendar_sync), of this very page, inside 36 hours. A recent time on the page shows nothing.
  P1-8  THE FORECAST RECORD'S DIGEST BINDS EVERY CELL THAT THE PLAN READS (forecast_record 1.0.2, plan_publication.record_keys), and a
        listing suffix that the rows of two markets name is a fault: no name is read against two markets.
  P1-9  A ROW THAT SAYS "NO INDEX READ" CAN NEVER PASS THE PROFIT TEST; one that holds a share against an index beside those words
        contradicts itself and is a fault of the record. Calls that lost money may have no index beside them: FAIL, no fault.
  P1-10 ONE INSTANT FOR THE CUT. A look that began with the record 36 hours old cut 90 seconds later and was whole: the ages were taken
        at the run's start. The age of the record, of the calendar and of each answer is measured at the one time that the record
        keeps as the cut's (cut_moment), and the receipt measures them again at that time (plan_publication.technical).
  P2    A time of the calendar that is no time (31 November, 18:60) is a fault of the page, not an error of the run.
AFTER THE REVIEW OF a66133c9 (23 Dec: the ten cases above pass; eight more, two smaller ones, and its rulings A to H: "the plan's
accepted decision and the sealed decision can still select different stocks tomorrow"). Still 1.38.0; no weight, level or order changes.
  P1-1 to P1-3, rulings A to C  A PICK KEEPS ITS PLACE BY THE PROVED DECISION, AND BY NOTHING ELSE. The plan's own judgement of its record
        gave a pick its place where the day's receipt was sealed technical, and took it away where a whole receipt was sealed before a
        later look found a fault. The right is now read from the tab that the RECEIPT'S OWN STEP writes from its store
        (_Decision_Proved; decision_receipt.proved_of, leave_proved): of each list the first receipt that was sealed for it on whole
        evidence - a technical seal proves nothing and yields to the first whole one - with its picks, their decisions and their
        sealed quantities, and the purchases that were proved withdrawn before the open. At the cut (plan_publication.rights):
        the session is the scheduled US session BEFORE the plan day (a weekend's own look gives nothing; a session that was missed is
        not bridged); the class is this run's own (a rehearsal's decision gives a day of record nothing, and the other way round);
        the list is the PRIMARY one (the rebound list's purchase gives the main list no place and no size); the decision of the pick
        was BUY or WAIT (one whose plan was INVALIDATED, or that was withdrawn, has none); and the size that is kept is the sealed
        one, whatever the ledger shows since. The cut records the session, the class, the receipt, every right, what it kept and what
        it left out and why ("retention"); the day's receipt holds that to what ITS STORE says of the session before
        (decision_receipt.retention_fault) - a cut that kept without the proof, or did not keep where there was one, is no decision.
  P1-4 to P1-7  THE CALENDAR (run_calendar_sync 1.3.4, calendar_provider 1.5.0; earnings_evidence()). The plan's own page is harvested
        only with its table of qualified names whole, as the plan reads it. NOTHING BUT A BLOCK is taken from a calendar page that is
        not shown to be the one its run wrote - a date that was changed on the page cleared its name, because only a name without a
        row was held to the run's record; and the sync carries a date from such a page without its time. A date that a run read from
        an answer which failed, or that the fallback gave while the primary request did not answer, does not displace a NEARER
        report that was known; two readings of the fallback that disagree give the earlier one; and whose answer a date is, is said
        in the row's own note and kept in the record of the cut (earn_note). An answer is its request's own by every name it gives
        (symbols, code, symbol, ticker) and a report date is one whole date; the spellings of one share class have one report.
  P1-8  THE LEDGER AND THE SIMULATION TAKE THE CUT'S INSTANT TOO. The ledger's "Cut At" was the run's start: a run that began a minute
        before the open and cut after it gave the paper book an order of that day's open. One instant (cut_moment) for the record,
        the ledger, the page's line and - through the ledger - the paper book; an empty cut keeps the same one.
  P2-2  A number of the forecast record with more decimal places than its digest keeps (six) is a fault of the record: 65 and
        64.9999999 were one word to the digest and two verdicts to the profit test.
  NOT HERE (P2-1): the confirm rule's history still knows a day without a row only when it is the day before; it follows in its own
        change, before that rule binds (it observes today).

AFTER THE REVIEW OF da2b4d5e (23 Dec: "the proved-decision design is substantially better. The ordinary sealed purchase, pre-open
withdrawal, sealed quantity, missing receipt and separate-source cases now pass"; six more cases, three smaller ones, its rulings 1 to 7):
  P1-1  A PICK WHOSE PLAN WAS INVALIDATED KEEPS NO PLACE. QQA sealed WAIT at 11:05 and invalidated at 12:00 - or sealed BUY and
        invalidated at 15:00, after the open - kept its place and its 22 shares the next morning: neither is a withdrawal that the
        store proves. The ground is the ledger's own word for that session: the right is dropped, with the reason, and yesterday's
        sealed decision stays as it was sealed ("it removes tomorrow's privilege without rewriting yesterday's decision").
  P1-2  A RIGHT NEEDS ONE ROW OF THE MAIN LIST WITH A KNOWN STATUS (plan_publication.kept_of; decision_receipt.ledger_facts). Of each
        right the cut reads the ledger of that session: how many rows carry the name and, of one row, its kind, its list and its
        status. OPEN and WAIT keep the place and the sealed size. EXECUTED, INVALIDATED and CHECK (the last look could not say where
        the pick stood) drop it, each with its reason. Anything else - no row, two rows, a row of the rebound list, a row that is
        no pick, a status that is blank or that the plan does not write - is a ledger AGAINST the proved decision: nothing is kept,
        and no list decides anything that day (plan_publication.technical reads retention["fault"]). The cut records what it read
        ("rows"), what it kept, what it dropped and why; the day's receipt reads that ledger again for itself and takes the cut's
        word only when it is the ledger's (decision_receipt.retention_fault, read_ledger).
  Ruling 2  WHAT THE CUT CAN SEE FOR ITSELF IT REFUSES AT ONCE (plan_publication.rights): an entry of the tab whose receipt is not
        named by its session and its digest, or whose digest is none - a tab rewritten with its line's digest rebuilt - gives no
        right. The store's own comparison at the day's receipt stays.
  P1-3 to P1-6 and the smaller ones are the calendar's and the provider's (run_calendar_sync 1.3.4, calendar_provider 1.5.0) and
        plan_publication's (board_head: the table is read and judged by ONE header; producer_kept). read_qualified() takes its
        header from plan_publication.board_head().

AFTER THE REVIEW OF 49f8b279 (24 Dec: "the six previous corrections work"; four more - a fallback that took the primary's authority at
midnight in Riyadh, an unread report that went with its row, an issuer that could not be told, midnight inside the calendar's run): all
four are the calendar's and the provider's (run_calendar_sync (23) to (26), calendar_provider); nothing of the plan changes.

AFTER THE REVIEW OF ab5c4d2e (23 Dec: "the five previous cases pass"; six more, of "how evidence survives across dates, suppliers and
successive runs" - the calendar's and the provider's; ruling 2: no bound on the reports that a row names):
  P1-1  THE EARLIEST OF ALL THAT A ROW NAMES (earnings_evidence, read_earnings, read_calendar, next_after). A calendar is read for 36
        hours: one written late on the 9th still stands on the morning of the 11th, when two of its dates have passed. A row's note
        names EVERY report that is known after its date ("; then d1, d2, ..."), and the name's next report at the cut is the earliest
        of all of them that has not passed - wherever it stands: a day of the note that comes before the row's own date blocks like
        any other. Inside the window it BLOCKS, whoever named it; a day of the note never clears.
  The rest is run_calendar_sync's ((19) to (22) there) and calendar_provider's: every known report stays known until an answer of the
        provider's own names another (P1-2, P1-6), a time belongs to one date (P1-3), the fallback does not answer a reading that was
        no report - in the same run or in a later one (P1-4), and an entry that names two securities is no report (P1-5).

AFTER THE REVIEW OF 91494745 (23 Dec: "the retention corrections pass"; five more cases, all of the earnings calendar, one of them a
regression; rulings on eight points - "preserving earnings evidence across time and conflicting readings"):
  P1-1  THE EARLIEST REPORT THAT REMAINS AT THE CUT (earnings_evidence, read_earnings, read_calendar). The calendar held ONE date - the
        earliest on the day it ran. With reports on the 9th and the 12th it kept the 9th; on the 10th that had passed, the row read
        "nothing ahead", and the name was bought two days before its report. The row's note now names the report after its own
        ("; then YYYY-MM-DD"); when the row's date has passed at the cut that one is the name's next report - for the evidence rule
        and for every reader of the day count (the block, the status of a pick). It BLOCKS inside the window, whoever named it;
        beyond the window it clears nothing by itself, and the name is judged on its own request.
  P1-4  NO DATE CLEARS A NAME WHOSE LAST READING WAS NO REPORT. The request outcome "malformed" (a value that is no date, an entry
        without a report date, an entry that is nobody's) is not "failed": an outage leaves what was known standing for its time; an
        unreadable report may be a nearer one. A date that was known still blocks when it is near; beyond the window it clears
        nothing, carried or fresh (plan_publication.EARNINGS_UNREAD; names_fault refuses a record that says otherwise).
  The rest is the calendar's and the provider's: report_date alone is the report's day (P1-2), a damaged name field beside a readable
        one keeps its day for that one code (P1-3), a name that stands twice on the tab has its earliest date whatever the order of
        the rows (P1-5). And of the three that "may follow separately" one is here: a PICK that is OPEN under the technical day's
        label is of no list (decision_receipt.ledger_facts) - the ledger is against the proved decision.

1.37.0 (2026-12-23): THE PLAN SAYS WHAT IT WAS MADE OF [PUBLICATION] (ChatGPT's review of the decision receipt, 23 Dec 2026). The
page and the ledger are two writes, a cut that listed no name left no trace, and the settings, the code and the inputs of a
cut were kept nowhere. The record is one chain a day: the first cut is never replaced, and every later change of a status is kept with
its time and price. A purchase of the rebound list on a day whose main page lists no name was sized and then dropped; it is in the plan
now, as it is on every other day. With TFB_PLAN_PUBLICATION on (the workflow; off in the code) each run that writes also writes one
record, last, to the private tab _Plan_Publication (scripts/plan_publication.py): the cut with its settings, code and quote
times, made once a day; and the digest of the day's rows as the workbook gives them back. A read of the
ledger and one of the record more a run.
A record that cannot be written is said and changes nothing. No other pick, size, status or page changes. Rollback: git revert
(the record alone: set it to off).

1.36.1 (2026-12-23): THE WITHDRAWAL RULE GETS THE TWO COLUMNS IT READS [REVOKE-COLUMNS] (ChatGPT, 23 Dec 2026). A live run
fetches only named columns of the source pages, and "Recommendation" and "52W High" were not among them. So since 1.32.0
the rule could not see that the engine's call on a frozen pick had become STRONG_SELL or AVOID, nor that a pick of the
rebound list was no longer 20-50 % under its high; the tests gave it whole rows. Both columns are fetched now, and a
test holds the fetched names to every name that read_sources() takes. The rule itself, its switch and its calls are as
they were. What the two columns now reach is held to its own evidence: at the cut the page's call takes the place of the rebound
list's only when it is one of the engine's eight, the row is current and it was written after the minute the list was cut in, else the list's call stands, and the pick says both; the high
keeps the time of its row when a live price is laid over the row, and the 20-50 % band is judged on a price and a high that are both
current, the high a whole number; a fall of exactly 20 % or 50 % is inside the band.
Rollback: git revert.

1.36.0 (2026-12-23): THE EXCHANGE'S CLOSED DAYS ARE NO SESSION [US-CALENDAR] (ChatGPT's E3, 23 Dec 2026). The session a
plan is for, and the sessions the confirmation counts, were weekdays: a plan of 25 Dec was for a day with no trading.
Both now read scripts/us_sessions.py. A plan day that is a session, and every day before a table's holiday, reads as
1.35.2, value for value. Rollback: git revert.

1.35.2 (2026-12-18): Pending cuts have no stability comparison. Prior names appear as history only.

1.35.1 (2026-12-13): A PICK BOUGHT AFTER ITS PLAN DAY'S LAST RUN IS NOTED, IN ITS OWN COLUMN [FILL-NOTE] (the
    outside review R6 and its confirmation of 13 Dec 2026). A pick reads EXECUTED when the portfolio ledger shows
    its lot while the plan of its day is still being refreshed. The ledger learns of a buy when the owner records
    it; a buy recorded after the day's last run left the pick OPEN for good, and the plan's own record undercounted
    what was bought - three picks of one day in the record that was read. The status of an earlier day is NOT
    corrected: it is read by the next cut (the picks carried over, their sizes, the list of names the plan has
    bought), so changing it afterwards could change a later plan. Instead the ledger gains a last column, Filled:
    for a PICK of an earlier day that is neither EXECUTED nor INVALIDATED, a lot of the portfolio ledger with the
    same symbol and the pick's plan date as its buy date writes "bought <date>: <n> share(s), lot <key> - recorded
    after the plan day's last run; the status is left as cut". Nothing reads the column but a person and the
    reports: no gate, no size and no status. A ledger written by 1.35.0 (28 columns) is read as it is and gains
    the column at the next write; without this, the changed header would have read as an empty ledger.
    TFB_PLAN_FILL_NOTE = on (default) | off. Pure helpers: bought_lots, fill_notes, fill_note_mode.
    Tests: tests/test_daily_plan_v1351_fill_note.py.
1.35.0 (2026-12-08): THE UPSIDE TRIAL - THE SAME PLAN AT 15 % AND AT 30 %, WRITTEN DOWN AT EACH CUT (the outside
review's second round of 8 Dec, CG-31 and CG-34 to CG-38, and the reading of views 1.45.0: the 30 % limit of 1.30.0 was
chosen and scored on the same quarter, on 11 trades; whether it beats 15 % is not known. Registered on 8 Dec 2026 in
docs/evidence/TFB_Preregistration_Upside_Trial_15_vs_30_2026-12-08.md before any trial day).
  [TRIAL] TFB_PLAN_TRIAL off (the code's default: value for value 1.34.0) | observe. With observe, at each cut the
  engine's list goes through decide() twice more - once with the evidence rule enforced at an analyst upside of 15 %,
  once at 30 % (TRIAL_LIMITS: fixed here, not a Variable - a registered trial does not move with the live setting) -
  and nothing else changed: the same cash, holdings, state rule, sector limits, stops and previous picks. Each name
  an arm would buy is labelled on the plan's own row of it, pick or pipeline:
  "[observe] trial 15: N share(s), limit Z, stop S" (the arm's shares, the top of its entry zone, its stop). The
  second source is in neither arm: the trial measures the limit alone. The labels are frozen in the ledger with the
  cut; the Paper Book (1.8.0) buys them as arms L and M and counts every day, a day of one name or of none included.
  A trial pass that fails is said in the log and the plan is cut without it. It changes no pick, size or status.
  Rollback: TFB_PLAN_TRIAL=off.

1.34.0 (2026-12-08): A FILL IS A FACT; A WITHDRAWN PICK LEAVES THE MONEY LINE (the outside review's second round of
8 Dec, findings CG-22, CG-23, CG-24 / CG-48 and its note on the page's third line, each checked that day on this file).
  [FILL-WINS] TFB_PLAN_FILL_WINS off (the code's default = 1.33.0) | on. INVALIDATED was final: a pick withdrawn at
  14:00 whose order had been placed in the morning and filled at the open stayed "INVALIDATED" for good, and the
  ledger said a holding was never bought. With on, an INVALIDATED pick the cost basis shows bought on or after the
  plan's day reads EXECUTED - "bought <day> after it was withdrawn (<the reason>)". The broker's fact wins; the
  reason is kept. A withdrawn pick that is not bought stays withdrawn.
  [REVOKE-REPORT] TFB_PLAN_REVOKE_REPORT off (the code's default) | on, with TFB_PLAN_REVOKE on. A pick from the
  rebound list is withdrawn too when its last earnings report is TFB_REBOUND_EARN_DROP_D (20) days old or less and
  today's price is TFB_REBOUND_EARN_DROP_PCT (10) % or more under the last close before it - the list's own
  fresh-report rule (rebound_watch 1.2.0), which the withdrawal did not repeat. Read from the EODHD calendar and
  daily bars (the workflow passes the key to this step). A withdrawal is final, so only a report and a close that
  WERE read can withdraw: a failed read, a name the calendar does not date and a price that is not current change
  nothing.
  [MONEY-LINE] The page's third line summed the amount and the risk of every pick, a withdrawn one included. Now,
  when a pick of the day is INVALIDATED, the line says what was planned at the cut and what still stands. No
  switch: a plan with no withdrawn pick reads as 1.33.0.
  [EXEMPT] A pick from the rebound list carries a second label naming the rules of the plan that are NOT applied to
  it (the note of 1.31.0 said "the risk limit alone is lifted"; the second pass also runs without the forecast cap
  and the honest-forecast test - the list carries no forecast of the engine - and without the confirm, seat-wait,
  choice and keep-size rules and the upside order). Words only: the second pass is unchanged.
  Rollback: TFB_PLAN_FILL_WINS=off, TFB_PLAN_REVOKE_REPORT=off.

1.33.0 (2026-12-08): A NAME PRICED IN DOLLARS IS BOUGHT ONLY AS A US LISTING (the outside review of 8 Dec, CG-11,
checked that day on the archive: of the US-dollar rows of the pages, 4,911 are NYSE / NASDAQ rows with the '.US'
suffix, but 29 rows of the Global page priced in dollars carry a foreign suffix under an 'NASDAQ/NYSE' label (a '.VN'
row among them), four a Bahrain suffix, and the Commodities page carries coins, futures and FX pairs in dollars; the
plan's fundable test read the currency only).
  [US-LISTING] TFB_PLAN_US_LISTING off (the code's default = 1.32.0) | on (the workflow). With on, a candidate priced
  in USD whose symbol does not end in '.US' is not picked: "priced in USD but not a US listing (<symbol>)". A name in
  another fundable currency is untouched. Rollback: TFB_PLAN_US_LISTING=off.

1.32.0 (2026-12-08): ONE SAFETY RULE FOR EVERY SOURCE, A PICK WITHDRAWN AFTER THE CUT, AND THE BROKER ACCOUNT'S OWN
VALUE (owner, Tue 8 Dec 11:30 Riyadh: the outside review of that morning, to be checked and built where it holds).
The day's pick came from the rebound list (1.31.0) although the engine called it STRONG_SELL and its risk score was
91.3: the second source lifted the evidence rule's risk limit (101) and nothing re-read the frozen pick when the list's
code was corrected (rebound_watch 1.2.0). The Selection Audit's own month (3 Dec) read the names rated STRONG SELL or
AVOID 10.8 points under SPY - the largest gap it measured - and the high-risk names the gate kept out 3.0 points
under the investable ones, while the large REDUCE / SELL names of low or moderate risk were 5.2 points over SPY.
  [REBOUND-SAFE] TFB_PLAN_REBOUND_BAD_CALLS (the code's default: none) - a list name the engine calls one of these is
  not bought ("the engine's call is STRONG_SELL"); TFB_PLAN_REBOUND_RISK_MAX (the code's default 101 = 1.31.0) - a
  list name whose risk score is at or over it, or has none while the limit is under 101, is not bought, and the
  second pass's evidence rule reads the same limit in place of 101. The workflow sets STRONG_SELL,AVOID and 70 (the
  engine's own HIGH band starts at 70: core/data_engine_v2.py, risk bucket). The 20-50 % band is unchanged: the
  read of 7 Dec (59 weeks, weak or shocked markets) favoured it, the read of 3 Dec (all markets) did not.
  [REVOKE] TFB_PLAN_REVOKE off (the code's default) | on. On each status refresh of a frozen plan, a PICK not yet
  bought is withdrawn - status INVALIDATED, with the reason; the row and its numbers stay as cut - when the engine's
  call on it is now one of TFB_PLAN_REVOKE_CALLS (STRONG_SELL,AVOID), and a pick from the rebound list also when it
  fails the second source's checks of today (risk limit, bad call, the 20-50 % band). A bought pick is never touched.
  [NAV-SCOPE] TFB_PLAN_NAV_SCOPE all (the code's default = 1.31.0) | fundable. With fundable the account's value for
  the size, the weight cap and the risk per name counts the cash and the holdings in the fundable currencies only
  (TFB_PLAN_FUNDABLE_CCY): a holding kept elsewhere - the Saudi sukuk in the ledger - no longer swells the US
  account's sizes.
  Rollback: TFB_PLAN_REVOKE=off, TFB_PLAN_REBOUND_RISK_MAX=101, TFB_PLAN_REBOUND_BAD_CALLS=none,
  TFB_PLAN_NAV_SCOPE=all.

1.31.0 (2026-12-07): A SECOND SOURCE OF NAMES IN A WEAK OR SHOCKED MARKET - THE REBOUND LIST (owner, Mon 7 Dec 15:06
Riyadh, the same message as 1.30.0: apply every proposed update to the live system now and measure it; no purchase or
sale without a review first). At an analyst upside of 30 % and a risk score under 30 the engine's own list gives the
plan almost no name while the US market falls: its score keeps a fallen name at HOLD, REDUCE or SELL. The review of
that afternoon read 59 weeks of prices: the names 20 to 50 % under their high gave 2.1 to 2.6 points more than the
average name over four weeks in a weak or shocked market, and in November the names of the rebound list's screen gave
3.1 points more. The list's paper arm has five days of record, mixed: the rule is read back, not proven forward.
  [REBOUND] TFB_PLAN_REBOUND off (the code's default: no read, value for value 1.30.0) | on. With on, after the cut
  of the engine's list, the plan reads the Rebound_Watch page (scripts/rebound_watch.py: US names of 2 B USD or more,
  20 to 50 % under their 52-week high, an analyst target 25 % or more above the price, no earnings within 7 days, at
  most 2 a sector; frozen once a US weekday) and buys from it when ALL of these hold:
    - the state rule is enforced and reads the US market as weak or in a shock, and the deep-fall guard does not hold;
    - the list was cut TFB_PLAN_REBOUND_MAX_AGE_D (4) days ago or less;
    - the plan's own picks leave a seat (TFB_PLAN_REBOUND_PICKS, 1 a cut, inside the state rule's count).
  The first TFB_PLAN_REBOUND_TOP (5) names of the list are read in the list's order and re-checked on today's price:
  still TFB_PLAN_REBOUND_FALL_MIN to _MAX (20-50) % under the high, no earnings inside the plan's window, not on the
  engine's list, not a sector the day's picks already fill. TFB_PLAN_REBOUND_NEED_EARN on (default) | off: a name
  the list gives no earnings date for is not bought - its window cannot be checked. A date counts when it is the
  next report's and ahead, or the last report's ("reported YYYY-MM-DD", rebound_watch 1.1.0) and
  TFB_PLAN_REBOUND_EARN_CLEAR_D (60) days old or less on the plan's day: the next report is then weeks away. (Read
  on 7 Dec: the list's earnings calendar answered for under a quarter of its names on each of its six days, and
  none of the first five carried a date; the calendar lists a report only once it is announced.) What is left
  goes through decide() itself - a second
  pass with the cash and the holdings as the first pass left them - so every other rule of the plan applies as it
  stands: the evidence rule's analyst upside (the risk limit alone is lifted: the list's screen stands in for it),
  the regime rule's block list, the cool-down, the re-entry test, the dividend tax, the sector limit with holdings,
  the cash floor, the minimum ticket, the Exit Plan's stop. The size is TFB_PLAN_REBOUND_SIZE_PCT (50) % of the
  usual one, or the state rule's cut when that is smaller. The targets are the analyst target's (half way, and all
  of it). A pick from the list is a PICK row like any other, rank 900 + its place on the list, and its first label
  says where it came from and what the engine says of it. The names of the list that wait are not written to the
  ledger (they are not the engine's qualified names); the run log counts them by reason, with no symbol.
  Rollback: repository Variable TFB_PLAN_REBOUND=off.

1.30.0 (2026-12-07): ONE NAME A SECTOR A DAY; THE WORKFLOW ASKS FOR AN ANALYST UPSIDE OF 30 % (owner, Mon 7 Dec 15:06
Riyadh, in Arabic: apply every required and proposed update to the live system now, measure, and correct the live
system where it is wrong; no purchase or sale without a review first). The review of that afternoon read the buy list
of 1 Sep to 4 Dec back through the rules in force (the engine's archived calls, the market state of the day before,
the Exit Plan's stops on dividend-adjusted bars, commissions and the 30 % dividend tax; a book of the account's size):
  - of the lots the rules would have filled, the ones with an analyst upside of 15 to 30 % made money 33 % of the time
    (100 lots, -2.7 % a lot) and the ones at 30 % or more 55 % of the time (33 lots, +0.6 %; one name under a cash
    offer left out);
  - Financials were 72 of 156 lots (21 names) and made money 22 % of the time (-4.3 % a lot): the day's sector cap of
    two and the limit of three with holdings still let one sector fill the book;
  - the book: -0.7 % under the rules in force; +3.1 % at an upside of 30 %; +0.1 % at one name a sector a day and two
    with holdings; +4.3 % with both (+2.0 % without the name under the offer), on 11 trades and 36 % of the account
    invested on average, against -4.8 % for the S&P 500 fund. One falling quarter, read back: the weekly review
    measures it forward.
  [SECTOR-DAY] TFB_PLAN_SECTOR_DAY_MAX 0 (the code's default: the board's own "T10: Max Per Sector", value for value
  1.29.0) | n. With n > 0 the day's sector cap is the smaller of the board's and n. The workflow sets 1.
  The run log states the limits of each cut on one line ("rules in force: ..."): the evidence rule's upside, the
  day's sector cap and the limit with holdings.
  The other two changes are workflow defaults, no code: TFB_PLAN_EV_UPSIDE_MIN 30 (was 15: the evidence rule's
  analyst upside) and TFB_PLAN_SECTOR_HELD_MAX 2 (was 3). A name the rules hold waits in the pipeline with its reason,
  as before. Rollback: repository Variables TFB_PLAN_SECTOR_DAY_MAX=0, TFB_PLAN_EV_UPSIDE_MIN=15,
  TFB_PLAN_SECTOR_HELD_MAX=3.

1.29.0 (2026-12-07): A FIRST RISE FROM A DEEP FALL, AND A MARKET THAT WAS NOT READ, BUY HALF THE SIZE (owner, Mon 7
Dec 10:54 Riyadh: "let's move to the next update requirements" - the defects found in the review of that morning).
Two holes in the state rule of 1.27.0:
  (a) 20 % or more under the 250-session high, the rule held every new US buy while the market fell; the first
      session it rose (5-session change above zero, close above its 10-session average) it went straight back to
      the usual size and the calm risk limit 40. A first rise out of a deep fall is a bear-market rally as often as a
      turn: the three years measured never went deeper than 19 %, so no rule was ever tested there.
  (b) a state that was not read (the chart did not answer, or its last session was more than 5 days old) changed
      nothing: the cut ran at the full size with no state rule at all, on the days the plan knew least.
  [DEEP-RISE] TFB_PLAN_STATE_DEEP_RISE_PCT (100 = the code's default, value for value 1.28.0; 50 in the workflow):
  deep and rising buys that % of the size, TFB_PLAN_STATE_SHOCK_PICKS (1) new name a cut, at the risk limit
  TFB_PLAN_EV_RISK_MAX (30), until the market is no longer deep (above 20 % under its high).
  [STATE-UNREAD] TFB_PLAN_STATE_UNREAD ignore (the code's default, value for value 1.28.0) | cautious (the
  workflow): a state that was not read buys TFB_PLAN_STATE_HALF_PCT (50) % of the size, TFB_PLAN_STATE_SHOCK_PICKS
  (1) new name, at the risk limit TFB_PLAN_EV_RISK_MAX (30) - the falling-shock rule - and says so on each name.
  Both follow TFB_PLAN_STATE: observe labels the names, enforce cuts. The regime rule's block list is unchanged.
  Rollback: TFB_PLAN_STATE_DEEP_RISE_PCT=100, TFB_PLAN_STATE_UNREAD=ignore (repository Variables).

1.28.0 (2026-12-07): A PICK IS SIZED AND TICKETED ON THE STOP THE EXIT PLAN WILL SET FOR IT (owner, Mon 7 Dec 09:24
Riyadh: fix the defects an outside review found; ChatGPT's review of 7 Dec, confirmed in the code). The plan sized a
pick so that a stop TFB_PLAN_STOP_PCT (8) % under the entry loses TFB_PLAN_RISK_PCT_NAV (1) % of the account, and
printed that 8 % stop on the ticket. The Exit Plan sets the first stop of the same lot from the share's own ATR:
3 x ATR between 8 % and 12 %, and from 1.12.0, for a lot bought in a calm or rising US market, 4 x ATR between 10 %
and 15 %. A wide stop of 15 % on a lot sized for 8 % loses 1.9 % of the account, not 1 %, and the ticket's stop was
not the stop the Exit Plan then managed.
  [STOP-MATCH] TFB_PLAN_STOP_MATCH off (the code's default; value for value 1.27.0) | on. Each candidate priced in
  a fundable currency, other than a Tadawul share, takes its stop distance from scripts/exit_plan.pick_levels on its
  own daily bars, with the Exit Plan's knobs and its wide rule (the US market calm or rising, the state rule
  enforced, the plan date on or after TFB_EXIT_STATE_FROM). The size cap, the ticket's stop and its Risk SAR use
  that distance, so a stop still loses the same share of the account. A share whose bars cannot be read takes the
  top of its band (12 %, or 15 % when wide): the smaller size, never the larger. A Tadawul share keeps
  TFB_PLAN_STOP_PCT. The Exit Plan's TFB_EXIT_* knobs are passed to this workflow, so both read the same numbers.
1.27.0 (2026-12-06): THE BUY RULE AND THE RISK LIMIT FOLLOW THE MARKET'S STATE (owner, 6 Dec 16:17 Riyadh: build
and apply every improvement of the study of that day now; purchases wait for him). The study measured three years of
the S&P 500 fund and two years of the followed US shares: a buy made in a weak market was the worst entry, a buy made
in a shock (stress, drawdown, crash day) the best, and a risk score of 30 to 40 cost nothing in a calm market.
  [STATE] TFB_PLAN_STATE off (the code's default; value for value 1.26.0) | observe | enforce. One read of the US
  market per cut (scripts/market_regime.py 1.1.0) gives the state - calm, weak, shock - and whether it is rising (the
  5-session change above zero and the close above its 10-session average):
    calm, or a shock that is rising   the usual size; the evidence rule's risk limit is TFB_PLAN_EV_RISK_MAX_CALM (40)
    a shock that is still falling     TFB_PLAN_STATE_HALF_PCT (50) % of the size and TFB_PLAN_STATE_SHOCK_PICKS (1)
                                      new name(s) a cut; the risk limit stays TFB_PLAN_EV_RISK_MAX (30)
    weak                              nothing changes here: the regime rule's block list holds the buy
    TFB_PLAN_STATE_DEEP_PCT (20) % or more under the 250-session high and not rising: no new buy (the deep-fall
    guard; the three years measured never went deeper than 19 %)
  The size is the cut's own (the plan funds one currency); the names it covers are TFB_PLAN_REGIME_CCY. observe
  labels each name with what the rule would do and changes no pick, size or reason. A state that was not read
  changes nothing. For a shock to be open to a buy at all, the regime rule's block list (TFB_PLAN_REGIME_BLOCK, and
  TFB_MARKET_GATE_HOLD on Render) must hold weak alone: both are the owner's settings.
1.26.0 (2026-12-04): NO OPEN PICK ON A PRICE FROM THE FUTURE OR ON A TICKET THAT IS NOT WHOLE (owner, 4 Dec 19:37
Riyadh, passing on an outside audit of the decision path: fix the validity of the buy ticket and the correctness of the
price time before raising any risk limit or changing the selection weights). Reproduced on 1.25.0:
  (a) pick_status measured a price's age as (now - quote time) and tested only that it was not over
      TFB_PLAN_QUOTE_MAX_AGE_H. A quote time 24 hours AFTER the run gave an age of -24 h, which passed: the pick read
      OPEN on that price. The opportunity builder refuses the same quote ("quote as-of is in the future").
  (b) parse_utc read the first 19 characters of a time and called them UTC: "2026-12-04 16:00 +03:00" was read as
      16:00 UTC instead of 13:00 UTC.
  (c) refresh_status turned a blank stop or limit into 0.0: a ledger row with no stop never reached "at or below the
      stop" and a row with no lower limit read "inside the entry zone" - OPEN on a ticket that cannot be placed.
FIX:
  (a) [QUOTE-FUTURE] a quote time more than TFB_PLAN_QUOTE_FUTURE_MIN minutes (5; 0-60, 0 = no check) after the run
      reads CHECK - "the price X is dated <n> min after this run (clock tolerance 5 min): not a known quote" - and can
      neither open nor invalidate the pick, like a price past the age limit. The tolerance covers the clocks of the
      sync service and the runner; the builder allows 60 seconds on one clock.
  (b) parse_utc honours a trailing 'Z' or '+HH:MM' / '-HH:MM' / '+HHMM'; a time without one is UTC, as before.
  (c) [TICKET] with TFB_PLAN_TICKET = on (default) | off, a pick whose ledger row has shares that are not a positive
      number, a missing or non-positive limit or stop, an inverted range, or a stop not under the lower limit reads
      CHECK - "the ticket is not whole: <each fault>" - after EXECUTED and an earnings invalidation, before any price
      test. The Today Action Plan (1.11.0) holds the same ticket from its side.
The cut, the picks, their sizes and levels are unchanged; a whole ticket and a quote time at or before the run read
exactly as 1.25.0. The page price still carries the source row's sync time ('Last Updated (UTC)'), not a trade time:
the sheet has no trade-time column, so a price read from the page (live quote off or failed) is dated by its sync.

1.25.0 (2026-12-03): A TICKET WHOSE COMMISSION IS TOO LARGE A SHARE OF IT WAITS - OFF IN THE CODE, OBSERVE IN THE
WORKFLOW (owner, 3 Dec 09:29 Riyadh, after the external audit of 3 Dec: "we can start for the improvement also take
more check and analysis review before doing the update"). The broker's fills give the fee: USD 0.0199 a share, USD
1.99 at least an order, plus 15 % VAT. On the plan's 22 pick-days from 10 Nov, 14 tickets cost 0.24 % or less for the
buy and the sale together; four small tickets cost 0.60-0.67 %, and three in shares under USD 12 cost 0.40-0.52 %
whatever their size - against +1.14 % that US one-month buy calls of the middle band earned on average.
The plan's only floor was TFB_PLAN_MIN_TICKET_SAR (2,000 SAR, about USD 533).
[COST] TFB_PLAN_COST = off | observe | on, TFB_PLAN_COST_MAX_PCT (0.35), and the fee model TFB_PLAN_FEE_PER_SHARE_USD
(0.0199), TFB_PLAN_FEE_MIN_USD (1.99), TFB_PLAN_FEE_VAT_PCT (15), read for USD names only:
  - the round-trip commission of a ticket is 2 x max(minimum, per share x shares) x (1 + VAT), as a share of it;
  - a share so cheap that the per-share fee alone is over the limit waits at any size (at the defaults under
    USD 13.08): on makes it a waiting reason, observe a label;
  - in the split of the cash a pick whose whole-share ticket is over the limit gives way, the lowest-placed first,
    and the others are sized anew from the cash it leaves - the minimum ticket's own procedure (at the defaults a
    ticket under USD 1,308). on does it; observe shows on each name what on would do (would wait, would be bought,
    the shares it would have);
  - a kept pick's previous size is tested too: with keep-size on, a kept or new size over the limit sets keep-size
    aside for the cut and the equal split with the limit sizes the picks;
  - every USD pick ends with its round-trip commission as a share of the ticket.
A name in another currency is not read (no fee model) and is never held by this rule. off = 1.24.0, value for value.
The run log gives counts and the limit only.

1.24.0 (2026-12-03): THE RE-ENTRY TEST ASKS FOR A HIGHER CHANCE OF PROFIT, NOT ONLY A HIGHER PRICE - OFF IN THE
CODE, OBSERVE IN THE WORKFLOW (owner, 2 Dec 16:27 Riyadh: "more attractive" means a higher credibility of making a
profit, not only the price; profit is what matters). 1.22.0 passed a name back after a loss when its price stood above
the price it was last bought at. A price is not a chance of profit: a name can stand higher and still be a call of a
kind that has not made money.
[PROFIT-TEST] TFB_PLAN_REENTRY_BASIS = price (the code's default: 1.22.0, value for value) | profit. Under profit the
test that TFB_PLAN_REENTRY_TEST (off | observe | on) applies to the same names - not held, past the cool-down, latest
sale at a loss - reads the measured chance of profit:
  1. the losing streak: its last TFB_PLAN_REENTRY_LOSSES (2) sales in a row closed at a loss - not passed (1.22.0);
  2. the record now: the Forecast_Record row of buy calls like it at one month (honest_read) - the share that rose
     must be at least TFB_PLAN_REENTRY_ROSE_MIN (55) %, the share that beat the index at least
     TFB_PLAN_REENTRY_BEAT_MIN (50) %, on at least TFB_PLAN_REENTRY_MIN_CALLS (20) calls;
  3. the record then: the same reading in the honest label of the plan row the losing lot was bought from (the
     latest EXECUTED pick of the name in the ledger's 30 days) - now must stand at least TFB_PLAN_REENTRY_MARGIN (5)
     points above it, so the chance of profit is clearly higher than at the entry that lost;
  4. the main page: a seat it has not sized (fast-track, sizing suspended) is not a confirmation - not passed;
  5. the price is one factor: at or below the price it was last bought at, the margin of 3 is doubled, and with no
     reading kept from the losing entry the floor of 2 rises by that doubled margin (55 + 10 = 65 %).
Not measured now (no record row, too few calls, no forecast) is "not read" and holds nothing, as in 1.22.0. No reading
at the losing entry (an older entry, a cut without the honest label) leaves step 3 out and says so. The labels name
every number; the run log gives counts and the basis only.

1.23.0 (2026-12-02): A NAME THE MAIN PAGE HAS NOT SIZED WAITS - OFF IN THE CODE, OBSERVE IN THE WORKFLOW (owner, 2 Dec
16:07 Riyadh, pasting the Top_10_Investments page: "Still this page is not showing any investment which should be
aligned to show that there is one opportunity need to buy"). The main page held NMM.US as a research seat,
FAST-TRACK day 2 of 3 with its sizing suspended: no ticket, no shares, "0 EXECUTABLE TICKETS". The plan bought it the
same day, because engine_deferral() reads a held research seat as a label and never as a reason to wait. Two rules
gave two answers on one name, and the page the owner reads said the opposite of the order. The same happened on
29 Nov with two names; 31_Final_Decision_Column 1.5.0 then marked the page's sizing as research, which explained the
gap and did not close it.
[SEAT-WAIT] TFB_PLAN_SEAT_WAIT = off | observe | on. A qualified name whose main-page seat reads FAST-TRACK with its
sizing suspended - the engine has not confirmed it yet - is "a seat the main page has not sized". observe: one label,
"[observe] seat wait: the main page has not sized this seat (fast-track (sizing suspended)) - would wait", and no pick,
size or reason changes. on: the name waits with the reason "main page seat not sized yet: ...", so the plan buys a
name on the day the main page sizes it, and the two pages agree. A grace-held seat (already confirmed, missed since)
and every other seat state are left as they were. The run log gives counts only. off = 1.22.0, value for value.

1.22.0 (2026-12-02): A NAME BACK AFTER A LOSS HAS TO PASS A RE-ENTRY TEST - OFF IN THE CODE, OBSERVE IN THE WORKFLOW
(owner, 2 Dec 12:37 Riyadh: he does not mind buying again a share the account lost on, but it has to be more
attractive than before, and the account must not fall into the same trap). 1.21.0 says that a pick is a re-entry; it
does not ask whether anything is different. The record gives one difference that has counted: of the matured
one-month calls on INVESTABLE names, a name called again 10 to 60 days after an earlier call rose 38.7% of the time
when it stood at or below the earlier call's price and 48.9% when it stood above it (181 and 229 calls; the same
direction at one week, and not conclusive in the US alone: 46.2% against 50.8%, 78 and 132 calls). A second buy below
the first is the same trade made again at a lower price.
[RE-ENTRY-TEST] TFB_PLAN_REENTRY_TEST = off | observe | on. read_ledger_lots() returns 'last_trip': for each closed
name the share-weighted price paid for the lots of its latest sale, and how many of its latest sales in a row closed
at a loss. A qualified name that is not held, is past its cool-down and whose latest sale closed at a loss is tested:
not passed if its last TFB_PLAN_REENTRY_LOSSES (2) sales in a row closed at a loss; not passed if today's price is at
or below the price it was last bought at; otherwise passed. The first check reads the sales' results and needs no
price: it holds whatever the price fields say (Codex P2 on #1140 - the order is meant, the wording was too wide). When
the second check cannot be read - the ledger does not give the last buy price, or the name has no price today - the
name is "not read" and the test does not hold it. observe: one label on the name, "[observe] re-entry test: passed |
not passed | not read - ...", and no pick, size or reason changes. on: a name that did not pass waits with that
reason. The run log gives counts only. off = 1.21.0, value for value.

1.21.0 (2026-12-02): HOW MANY NAMES THE PICK WAS CHOSEN FROM, AND WHETHER IT IS A RE-ENTRY - TWO LABELS, OFF IN THE
CODE, OBSERVE IN THE WORKFLOW (full review of 2 Dec 2026, lessons 2 and 3; owner, 2 Dec 09:21 Riyadh: "the lessons
that can get and developed from today plan"). On 2 Dec the day's pick was the only qualified name the account could
buy: of the names that qualified on merit one was already held, one was inside its cool-down and the rest were priced
in a currency the account does not fund. The ticket read like a selection and was not one. The same pick had been
stopped out twelve days earlier and came back on the first morning its cool-down allowed; the cool-down is the only
thing the plan remembers about a sale, and nothing counts how second entries do.
[CHOICE] TFB_PLAN_CHOICE = off | observe ('on' reads as observe): each pick says "[observe] choice: N of M qualified name(s) could be bought
today (...)" with the count held, inside the cool-down, in a currency the account does not fund, and held by another
rule; "could be bought" is the picks plus the names left only for their place in line or for cash - a name next in
line counts only if the sector limit with holdings would let it in had it stood first (Codex P2 on #1139). When the
picks are all of them the label ends "- no other name to choose from".
[RE-ENTRY] TFB_PLAN_REENTRY = off | observe: read_ledger_lots() returns 'sold', each closed name's latest sale (days
ago, and the ledger's realised result of the lots sold that day). A qualified name that is not held and is past its
cool-down says "[observe] re-entry: last sold N day(s) ago at a loss | at a gain". Both are labels: no pick, size or
reason changes, and the run log gives counts only. They are the record a later rule, or a later decision not to make
one, will be measured on. off = 1.20.0, value for value.

1.20.0 (2026-12-02): A HOLDING WITH NO MARKET VALUE YET COUNTS AT ITS COST - OFF IN THE CODE, OBSERVE IN THE WORKFLOW
(full review of 2 Dec 2026; owner, 2 Dec 09:21 Riyadh: "let's make full review for what happend yesterday in IBKR And
the lessons that can get and developed from today plan"). The account value is the ledger's market value plus the
cash; the cash floor, the per-pick cap and the group shares are all taken from it. read_ledger_lots() read an empty
'Market Value SAR' cell as zero. On the morning after a buy the ledger lists the new holdings as Active before its own
refresh has priced them: at the cut of 1 Dec three holdings bought the session before had no market value (the ledger
priced them 21 minutes later), the account value was understated by about a quarter, the 10 % floor with it, and the
pick was sized at close to twice what the same plan gave it on 2 Dec with the same cash. Bought at that size, the cash
would have ended under the floor, with no page saying so. The group cap of 1.18.0 read the same zero, so a name bought
yesterday was missing from its group on exactly the morning the group had grown.
[LOT-AT-COST] TFB_PLAN_LOT_AT_COST = off | observe | on. An Active lot whose market value is empty, not a number, or
not above zero is costed at its shares x its buy price x its rate to SAR (the ledger's own 'FX→SAR' cell when it
holds one, else the plan's rate for the lot's currency, else the rate its listing implies: .US dollars, .SR riyals).
on adds that cost to the account value and to the holding's own value for the group cap, and says so on each pick.
observe changes no figure: each pick carries "[observe] account value: ..." with the two account values and the two
amounts of cash to spend, and the run log gives the count. A lot that cannot be costed (no shares, no price, or a
currency the plan has no rate for) is counted and said, never guessed. A below-zero figure in the cell is replaced by
the cost, not added to it (Codex P2 on #1138). off = 1.19.0, value for value: the three new keys of
read_ledger_lots() ('unvalued', 'replaced', 'unpriced') are read by no other rule.

1.19.0 (2026-12-01): A LOSS LIMIT ON THE ACCOUNT ITSELF - OFF IN THE CODE, OBSERVE IN THE WORKFLOW (full review of
1 Dec 2026, improvement plan: "no new buys after a set loss"; owner, 1 Dec 09:33 Riyadh: "ok let's build all needs and
requreimnts ... plus do other recommdadtions that you recommended"). Every rule of the plan reads a stock or the
market; none reads the account. [LOSS-LIMIT] TFB_PLAN_LOSS_LIMIT = off | observe | on reads the account's own
time-weighted return (_IBKR_NAV_History, written by scripts/ibkr_history.py from the broker's daily file) once per
cut and holds every new buy while either limit is passed:
  - the return over the last TFB_PLAN_LOSS_WINDOW_DAYS (30) days - the last reading against the reading at least
    that many days before it, or the start of the record - is TFB_PLAN_LOSS_WINDOW_PCT (4) % down or more;
  - the last reading is TFB_PLAN_LOSS_DD_PCT (10) % or more under the record's highest reading (its start counts).
observe labels every candidate "[observe] loss limit: the account is ... - would hold"; on keeps every candidate in
the pipeline with that reason. A record that is missing, empty, or ends more than TFB_PLAN_LOSS_MAX_AGE_DAYS (6)
days before the plan is said on the picks ("loss limit not read (...)") and never holds a buy: a rule that cannot be
read is not applied. The run log gives the state and a count, never a figure.
The return column is read with fraction(), not num(): a sheet shows a return near zero as "4.3E-05", which num()
reads as 4.3 - on the first replay that one cell made the account's high 430 % and held every day after it.
Measured on the account's record of 11 Aug - 27 Nov 2026 (79 readings) with the default limits, each plan day
reading the record up to the day before: the 30-day limit would have held on 15 plan days (29 Sep - 9 Oct and
20 - 23 Nov) and the drawdown limit on none (deepest 9.3 %). None of the account's 13 buy days in the broker's
fills fell on one of them, so on this record the rule changes no trade: it is a brake for a loss that has not
happened yet, not a rule with a measured gain. off = 1.18.0, value for value.

1.18.0 (2026-12-01): CONFIRMED IN MARKET SESSIONS, COUNTED BY ECONOMIC GROUP, READY OR NOT - OFF IN THE CODE, OBSERVE
IN THE WORKFLOW (full review of 1 Dec 2026; owner, 1 Dec 09:33 Riyadh: "ok let's build all needs and requreimnts").
Two names bought on Mon 30 Nov first read INVESTABLE on Sat 28 Nov, carried one unchanged score over the weekend and
lost the label on Tue 1 Dec: the main page's confirmation counts calendar days and the plan asked for none. And the
plan's sector limit files a mortgage lender under Real Estate and a ship owner under Industrials or Energy, so it
saw neither of the two groups that held about 64% of the stock value. Three rules, each off | observe | on:
  - [CONFIRM] TFB_PLAN_CONFIRM, TFB_PLAN_CONFIRM_SESSIONS (default 2): a new name is confirmed when the plan's own
    ledger lists it as qualified (a pick or a pipeline row) on each of the last N plan days that were sessions of
    its own market (Monday to Friday for a US listing, Sunday to Thursday for Tadawul; holidays not modelled). A
    weekend plan confirms nothing. A pick kept from the previous plan was already through the rule. observe labels
    "[observe] confirmation: qualified on k of the last N market session(s) - would wait"; on keeps the name in
    the pipeline with that reason.
  - [GROUP-CAP] TFB_PLAN_GROUP_CAP, TFB_PLAN_GROUP_MAX_PCT (default 30), TFB_PLAN_GROUP_MAP: each name is counted
    under an economic group read from its industry and name (econ_group: 'lenders and property' = banks, mortgage
    and credit lenders, REITs and the Real Estate sector; 'shipping' = marine shipping, tankers, ship lessors). A
    group at or above the limit, as a share of the account (holdings and cash, the basis of the page's position
    and sector caps), takes no new name, and a buy that would carry it above the limit waits. observe labels the name; on moves it to the pipeline and the next name takes its place.
  - [READY] TFB_PLAN_READY: every pick ends with one line, "readiness: READY" or "readiness: NOT READY - <why>"
    (not confirmed, over the group limit, an analyst target held from an earlier sync, no target at all). When the
    12-month forecast is blank and the source page carries an analyst target, observe says so and on sets TP1 and
    TP2 from that target instead of leaving them empty; on also keeps a name with no target of any kind in the
    pipeline.
  The run log prints counts only. All three off = 1.17.0, value for value.

1.17.0 (2026-12-01): THREE WARNINGS ON A PICK - OBSERVE ONLY (review of 30 Nov 2026; owner, 1 Dec 00:25 Riyadh: "if
there is any update in script required or news please add"). On 30 Nov the S&P 500 rose 0.5% while regional banks
fell 1.4% after the largest US bank failure in two years (27 Nov). The plan bought a bank and a mortgage lender next
to two banks already held; nothing on the picks said the market read "stress", that a bank had failed, or that
banks trailed the index. Three labels, none of which changes a pick, a size or a reason:
  - [REGIME-WATCH] TFB_PLAN_REGIME_WATCH (default weak,stress; off = none): when the regime rule is on and the US
    reads a watched state that TFB_PLAN_REGIME_BLOCK does not hold, every USD name carries "[observe] regime watch:
    the US market reads <STATE ...>; a watched state, not held (TFB_PLAN_REGIME_BLOCK)". The weekly review can then
    score stress-day buys apart from calm-day buys before the owner keeps or widens the block list of 28 Nov.
  - [SECTOR-WATCH] TFB_PLAN_SECTOR_WATCH = observe (default) | off: the latest _News_Gate row (no older than 36 h)
    whose Drivers carry news_macro_gate 1.15.0's "sector watch: <sector> (...) since <date> - ..." puts "[observe]
    sector watch: ..." on every pick and pipeline name of that sector (counted under its GICS name).
  - [GROUP-STRENGTH] TFB_PLAN_GROUP_STRENGTH = observe (default) | off: for each USD pick's sector, its SPDR sector
    fund (SECTOR_FUNDS) against SPY over 5 and 20 sessions (Yahoo daily closes, the regime reader's source); a
    sector behind SPY on both reads "[observe] group strength: <sector> (<fund>) trails the S&P 500 fund by <a>
    points over 5 sessions and <b> over 20". A fund that cannot be read leaves the label out. Only a live run reads
    the funds; tests pass the closes in.
  The run log prints counts only. off = 1.16.0.

1.16.0 (2026-11-30): A KEPT PICK KEEPS ITS SIZE - OBSERVE FIRST (owner, Mon 30 Nov 2026 13:13 Riyadh, in Arabic: start
all the improvements of that day's review). Sunday's plan had two picks; their DAY buys were queued at IBKR. Monday's
cut kept both and added a third, and split the same budget three ways: each kept pick shrank by a third, so both
queued orders had to be changed by hand, and that took ten instructions, eight cancellations, four rejections and
two duplicate orders. The rule, TFB_PLAN_KEEP_SIZE = off | observe (DEFAULT) | on:
  - A pick kept from the previous plan (not executed there) keeps that plan's shares - it neither shrinks nor grows -
    unless the position cap now allows fewer; then the cap's shares.
  - The new picks share the deployable cash that is left, each up to the cap. A new pick whose share is under one
    share or under the minimum ticket waits in the pipeline: "cash: the kept picks hold their size; <n> SAR is left
    for a new pick, below <the minimum>".
  - When the cash no longer covers the kept sizes, the rule does not apply that day and the plan splits as before.
  - The rule sizes every name that passed the checks before the cash, so a kept pick the equal split would leave out
    for cash stays when its own size is covered (Codex P2 on #1129).
  observe changes no size: each pick whose size would differ carries a label "[observe] keep-size: ...", and the run
  prints counts. on applies it, and a kept pick reads "kept at the previous plan's <n> share(s)". Sizing is a live
  rule: on needs the owner's approval. off = 1.15.0.

1.15.0 (2026-11-30): A PICK'S LEVELS FOLLOW ITS EX-DIVIDEND DATE (full review, Mon 30 Nov 2026 09:12 Riyadh). The cut
of 30 Nov 07:45 picked a name whose ex-dividend date was that day (Calendar_Events): its entry, zone and stop were
set on Friday's close, before the dividend, while the price opens lower by it (IBKR's prior close already read the
price less the dividend). The 3-day gate holds a name only for a dividend of 2 % or more, and the withholding gate
only when buying BEFORE the ex-date; neither moves the levels. Now:
  - The plan's session is each listing's first session on or after the plan day - the session the plan's orders
    are for. A US listing trades Monday to Friday (0 days on a weekday, 1 on Sunday, 2 on Saturday); a Tadawul
    listing trades Sunday to Thursday (0 days Sunday to Thursday, 2 on Friday, 1 on Saturday).
  - When a pick's ex-dividend date falls from the plan day to that session, buying in that session is after the
    ex-date, so the 3-day and withholding gates no longer hold the pick.
  - If its price is from before that session opened (09:30 New York, 10:00 Riyadh), the entry, zone, stop, targets
    and the shares are set on the price less the dividend, and the pick reads "ex-dividend on the plan's session:
    levels set on <price> less the <amount> dividend". A price from after the open already excludes the dividend:
    the levels stay and the pick says so.
  - When the amount is not on Dividend_Events, the levels stay and the pick reads "[check] ex-dividend on the plan's
    session: the amount is not on the calendar - lower the zone and stop by the dividend".
  - The hourly status refresh reads a quote from before that open on the price less the dividend.
TFB_PLAN_EXDIV_SHIFT = on (default) | off (= 1.14.0).

1.14.0 (2026-11-28): THE RECORD HOLDS WHAT LOST AND PUTS THE BEST THIRD FIRST (owner, 28 Nov 2026 21:40 Riyadh, in
Arabic: apply what was found, so the recommendations improve directly; he approves and executes). The record of the
scored buy calls (Forecast_Record, cuts fixed on 28 Nov): the US one-month calls of the lowest third of promises
lost 1.28 % on average (38 % rose), the middle third made 1.42 %, the highest third 3.26 % (72 % rose); every third
of the Saudi calls lost money. TFB_PLAN_HONEST gains a third word, enforce. In enforce (1) a candidate whose
one-month record reads 'lost money' - its own third, or its whole market when the third has too few calls - is not
picked: it waits with "the record: US buy calls like it lost money over 1M (-1.3% on 153 calls)"; (2) among the
others the highest third of promises comes first, then the middle third, then a name not measured, the engine's
rank (or the upside order) inside each - after a kept pick and before a name under the entry level, as before.
A name the record cannot measure is never held. observe and off are 1.13.0 to the word. The evidence is the record
the cuts were drawn from, not a test on later calls: the forward rows (calls from 29 Nov) and the paper book judge
it. Rollback: repository variable TFB_PLAN_HONEST=observe.

1.13.0 (2026-11-28): THE UPSIDE ARM IS PAID FOR LIKE THE PLAN (external audit of 28 Nov 2026, finding 04; owner,
28 Nov 18:30 Riyadh, in Arabic: a full review to improve the return and the recommendations). 1.11.0's observe read
the upside order under the day's sector cap alone and said so ("before the cash and held-sector checks"): the names
it listed were not the names the switch would buy, so the two orders could not be compared as portfolios. Now one
rule (choose) takes an order and returns what it buys - the picks count, the day's sector cap, the sector limit with
holdings, then the cash - and the plan and the upside arm both go through it. In observe each name the arm would buy
carries "[observe] upside arm: N share(s) at P (the plan's cash, sector and holdings checks)", frozen in the ledger
with the plan, and the run log counts them. The arm's list is, by construction, what TFB_PLAN_RANKER=upside would
pick with the same cash. No pick, size, stop, order or page of the plan changes (the 91 tests of 1.12.0 pass
unchanged); ranker engine and upside add nothing new. Rollback: git revert.

1.12.0 (2026-11-28): EACH NAME SHOWS WHAT CALLS LIKE IT DELIVERED (owner, 28 Nov 2026 01:02 Riyadh, in Arabic: a
return of at least 5 % a month on the capital, in all cases, or stop before the losses grow. 01:30: "Try to make full
review and engening restructured looking for better results"). The pages show each name's promise - the forecast
price over the price - and the record says what such promises delivered (v_forecast_record, the INVESTABLE buy calls
scored to 27 Nov 2026): the US one-month calls promised +3.66 % and delivered +1.13 %, and what they delivered rose
with the promise (the lowest third -1.28 %, the highest third +3.26 %, 72 % rose, 71 % beat SPY); every third of the
Saudi calls lost money (the highest third -8.53 %).
TFB_PLAN_HONEST = observe (default) | off. In observe the cut reads the Forecast_Record tab once (written nightly
by scripts/forecast_record.py from v_forecast_record) and every name it judges - pick or waiting - gets two labels,
one per horizon (1M, 3M): "[observe] honest 1M +3.3% vs page +5.6% (US buy calls like it: 72% rose, 71% beat SPY,
153 calls)". The promise is the source page's Forecast Price over its Current Price; "like it" is the band of the
record whose fixed range holds that promise (its third of the market's promises), or all the market's calls when the
third has too few; with neither, or no forecast price, or a listing with no scored call, the label says "not
measured" and why. The labels change no pick, order, size or level: the Today Action Plan shows them in a pick's
"why", as every Daily Plan label. A tab that cannot be read leaves the labels out and the cut goes on. The run log
gives counts only (how many names were measured and how many read under 0).
Rollback: repository variable TFB_PLAN_HONEST=off.

1.11.0 (2026-11-28): THE RANKER CAN BE THE ANALYST UPSIDE (owner, 28 Nov 2026 01:30 Riyadh: "Try to make
full review and engine restructured looking for better results"). Measured that night (v_signal_edge, signal days
to 26 Oct, US, 1 month, about 24-32 names a day, overlap-adjusted t): the engine's overall score, which orders the
merit list this plan picks from, has IC -0.01 (t -0.09; on the names with an analyst target -0.19, t -1.13); the
analyst target upside - the distance from the price to the source page's Target Price, the evidence rule's own
number - has IC 0.30 (t 2.59, 42 days, 0.31 and 0.30 in the two halves), the best record in the system. Its
forward evidence was fixed before any forward day: v_trial_c2 (calls from 20 Nov in the top half of their day by
the upside) and the upside's IC in v_signal_edge on the days after 19 Nov.
TFB_PLAN_RANKER = engine (default: the merit list's order, unchanged) | observe | upside.
  - upside: the eligible candidates priced in TFB_PLAN_RANKER_CCY (USD) that carry an analyst upside are ordered
    by it, highest first; every other candidate follows in the engine's order. The kept-pick rule, the two-level
    entry rule, the sector caps and the cash checks are unchanged. A pick says "ranked by analyst upside +x%
    (engine rank n)" and a waiting name "next in line (upside order n; engine rank m)".
  - observe: the order is the engine's; each candidate is labelled "[observe] analyst upside +x% - upside order
    n of m" (or why it has none), and the names the upside order would pick under the day's sector cap read
    "[observe] the upside ranker would pick this (before the cash and held-sector checks)".
  - The run log gives counts only: how many candidates carry an upside and how many of the day's picks the upside
    order would keep (the repository's logs are public).
The workflow arms observe; upside is the owner's switch once the forward test reads in its favour.
Rollback: repository variable TFB_PLAN_RANKER=engine.

1.10.3 (23 Nov 2026): OPENING THE WORKBOOK WAITS OUT THE QUOTA TOO. The Daily Plan run
45123566985 (23 Nov 06:3x UTC) ended "cannot open workbook: APIError" at its first call: opening the book reads its
metadata, which counts against the same per-minute Sheets quota, and it was the one read never retried. It now goes
through scripts/sheets_quota.call (a quota answer waits 65 s, twice at most), and the error line names the HTTP status
when there is one (no value of the workbook).

1.10.2 (2026-11-23): THE QUOTA IS WAITED OUT, AND THE RUN LOG NAMES NO PICK.
(owner, 23 Nov 2026 08:42 Riyadh: "review the full project and check
specially the workflows and if there is any failing or other issue please
update and try to improve"). Two of the last day's runs ended red on the
Google Sheets per-minute read quota, which every job shares through one
service account: 22 Nov 20:29 UTC "publication unconfirmed: APIError" and
23 Nov 05:21 UTC "cannot read the workbook: APIError" after three reads 20 s
apart - all inside the same quota minute. Now a read refused for the quota
(or a passing 5xx) waits 65 s, into a new quota minute
(scripts/sheets_quota.wait_for_transient), and the two page writes, which
overwrite their whole range and so are safe to repeat, are tried again on a
quota answer (sheets_quota.call, 65 / 65 s). Any other write error still
stops at "publication unconfirmed". The run log on GitHub Actions - public
for this repository - prints "plan pick 2 of 3: <status>" instead of the
symbol, quantity, entry and stop, and the count of live prices instead of
the names and prices (the owner's standing rule: no amounts, quantities or
holdings' symbols in run logs). Gate TFB_PLAN_LOG_DETAIL = auto (default:
no detail on GitHub Actions) | on | off. The page and the ledger are
unchanged.

1.10.1 (2026-11-19): ONE SECTOR VOCABULARY FOR THE SECTOR LIMITS (owner, 19 Nov
01:18 Riyadh: "make full review ... check data for better alignment").
Found in that review: a held name's sector comes from the source pages, which
use the data provider's names ("Financial Services", "Healthcare",
"Technology", "Basic Materials", "Consumer Cyclical", "Consumer Defensive"),
while a candidate's comes from the Top 10 board, which uses the GICS names
("Financials", "Health Care", "Information Technology", ...). On 18 Nov 32 of
the pages' 46 INVESTABLE names read "Financial Services" and 6 of the board's
10 rows "Financials". The sector limit with holdings (1.10.0 b) therefore never
counted the three banks held (IBOC, AX, MBIN) against a fourth bank on the
board - the concentration it was built to stop. The day's own sector cap could
split one sector in two the same way when a board row had no sector.
FIX: both limits count sectors under one name, the GICS one (the six provider
spellings folded as in core/sectors.py YAHOO_TO_GICS_SECTOR; every other name
unchanged). The page and the waiting words still show each row's own sector.
No knob: a wrong count is a fault, not a setting.

GATE: TFB_DAILY_PLAN = off (default) | observe (compute and print, write
nothing) | on. Rollback: set the repository variable TFB_DAILY_PLAN=off.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import os
from pathlib import Path
import re
import sys
import time
from decimal import Decimal
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from scripts import plan_publication  # noqa: E402
from scripts.us_sessions import is_session as us_is_session  # noqa: E402

__version__ = "1.40.4"

# 1.10.1: the provider's six sector spellings that differ from GICS, folded to GICS before any sector is counted
# (the same six as core/sectors.py YAHOO_TO_GICS_SECTOR; tests/test_daily_plan.py keeps the two equal).
SECTOR_FOLD: Dict[str, str] = {
    "Basic Materials": "Materials",
    "Healthcare": "Health Care",
    "Consumer Cyclical": "Consumer Discretionary",
    "Consumer Defensive": "Consumer Staples",
    "Technology": "Information Technology",
    "Financial Services": "Financials",
}


def sector_key(s: Any) -> str:
    """The name a sector is counted under: the GICS spelling; '' for none."""
    t = ("" if s is None else str(s)).strip()
    return SECTOR_FOLD.get(t, t)

UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
PAGE = "Top_10_Investments"
SOURCE_PAGES = ("Global_Markets", "Market_Leaders")
LEDGER_TAB = "_Daily_Plan"
PAGE_TAB = "Daily_Plan"
LEDGER_HEADERS = [
    "Plan Date", "Cut At (Riyadh)", "Source Render", "Cut Quality", "Kind", "Rank", "Symbol", "Name",
    "Market", "Sector", "Ccy", "Entry", "Zone Low", "Zone High", "Qty", "Alloc SAR", "Stop", "TP1", "TP2",
    "Risk SAR", "Score", "ROI 12M %", "Labels", "Waiting For", "Status", "Status Reason", "Last Price",
    "Status At (Riyadh)",
]
LEDGER_HEADERS_1350 = list(LEDGER_HEADERS)     # 1.35.1: the 28 columns 1.35.0 and earlier wrote - still read as valid
FILLED_COL = "Filled"                          # 1.35.1 [FILL-NOTE]: a record for people; no gate, size or status reads it
LEDGER_HEADERS = LEDGER_HEADERS_1350 + [FILLED_COL]
LEDGER_KEEP_DAYS = 30
MAX_LEDGER_ROWS = 2000
PAGE_WIDTH = 14
FX_TO_SAR = {"USD": 3.75, "SAR": 1.0}
QUAL_TITLE = "ALL QUALIFIED"
READ_ATTEMPTS = 3      # the workbook answers slowly under load; a transient read error is retried
READ_RETRY_S = 20
OK_OUTPUTS = ("EXECUTABLE", "QUALIFIED_UNFUNDED", "HELD", "WITHHELD", "NO_TRADE", "EMPTY")
RECORD_TAB = "Forecast_Record"                                                   # 1.12.0 [HONEST]
NEWS_GATE_TAB = "_News_Gate"                                                     # 1.17.0 [SECTOR-WATCH]
REBOUND_TAB = "Rebound_Watch"                                                    # 1.31.0 [REBOUND]
REBOUND_RANK = 900                                                               # a list pick's rank = this + its place
REBOUND_STATES = ("weak", "shock")                                               # the states the list is bought in
RECORD_NEED = ("Market", "Horizon", "Band", "Period", "Calls", "Days", "Delivered %", "Reading")
HONEST_HORIZONS = (("1M", "fp1m"), ("3M", "fp3m"))


_SLEEP = time.sleep
_NOW = lambda: _dt.datetime.now(UTC)  # noqa: E731 - 1.38.0: the run's clock, in one place (a look begins, and cuts later)


def log_detail() -> bool:
    """1.10.2: may the run log name the picks and their levels? TFB_PLAN_LOG_DETAIL = on | off | auto (default:
    not on GitHub Actions, whose logs are public for this repository)."""
    v = (os.environ.get("TFB_PLAN_LOG_DETAIL") or "auto").strip().lower()
    if v in ("on", "1", "true", "yes"):
        return True
    if v in ("off", "0", "false", "no"):
        return False
    return (os.environ.get("GITHUB_ACTIONS") or "").strip().lower() != "true"


def _status_of(e: BaseException) -> str:
    """1.10.3: the HTTP status of a Sheets error for the run log, e.g. " [429]" (never a value of the workbook)."""
    code = getattr(getattr(e, "response", None), "status_code", None) or getattr(getattr(e, "resp", None), "status", None)
    if code is None:
        m = re.search(r"\[(\d{3})\]", str(e))
        code = m.group(1) if m else None
    return " [%s]" % code if code else ""


def _out(msg: str) -> None:
    print(msg, flush=True)


def _env(name: str, default: str = "") -> str:
    return str(os.environ.get(name, default) or default).strip()


def _env_num(name: str, default: float, lo: float, hi: float) -> float:
    try:
        v = float(_env(name, str(default)))
    except ValueError:
        return default
    if v != v or v < lo or v > hi:
        return default
    return v


def mode() -> str:
    v = _env("TFB_DAILY_PLAN", "off").lower()
    return v if v in ("off", "observe", "on") else "off"


def ev_mode() -> str:
    v = _env("TFB_PLAN_EVIDENCE", "off").lower()
    return v if v in ("off", "observe", "on") else "off"


def roi_cap_mode() -> str:
    """1.8.0: on (default) | observe | off; any other word is on."""
    v = _env("TFB_PLAN_ROI_CAP", "on").lower()
    return v if v in ("on", "observe", "off") else "on"


RANKERS = ("engine", "observe", "upside")                                        # 1.11.0 [RANKER]


def ranker_mode() -> str:
    """1.11.0 [RANKER]: engine (default) | observe | upside; any other word is engine."""
    v = _env("TFB_PLAN_RANKER", "engine").lower()
    return v if v in RANKERS else "engine"


def honest_mode() -> str:
    """1.12.0 [HONEST]: observe (default) | off; any other word is observe (the mode only adds labels).
    1.14.0 [RECORD-RULE]: enforce - the record also holds and orders the candidates (record_hold, band_rank)."""
    word = _env("TFB_PLAN_HONEST", "observe").lower()
    return word if word in ("off", "enforce") else "observe"


def regime_mode() -> str:
    """1.10.0: off (default) | observe | enforce."""
    v = _env("TFB_PLAN_REGIME", "off").lower()
    return v if v in ("off", "observe", "enforce") else "off"


REGIME_LABELS = ("crash_day", "drawdown", "stress", "weak", "calm")


def regime_rule(reg: Optional[Dict[str, Any]], mode: str, block: Sequence[str], ccy: Sequence[str],
                watch: Sequence[str] = ()) -> Dict[str, Any]:
    """PURE (1.10.0). What the cut does with a market regime read: {"mode", "blocks", "ccy", "words", "note",
    "watch", "watch_words"}. `reg` = scripts.market_regime.read() or None. A regime that was not read never blocks.
    1.17.0 [REGIME-WATCH]: a watched state the block list does not hold sets "watch" (a label, never a reason)."""
    out = {"mode": mode, "blocks": False, "ccy": tuple(ccy), "words": "", "note": "", "watch": False,
           "watch_words": ""}
    if mode == "off":
        return out
    if not reg or not reg.get("ok"):
        out["note"] = "market regime not read (%s): the rule is not applied" % ((reg or {}).get("why") or "no read")
        return out
    out["note"] = "US market regime: %s" % reg["text"]
    if reg["label"] in block:
        out["blocks"] = True
        out["words"] = "US market is %s: no new US buy until the market is calm" % reg["text"]
    elif reg["label"] in watch:
        out["watch"] = True
        out["watch_words"] = ("regime watch: the US market reads %s; a watched state, not held "
                              "(TFB_PLAN_REGIME_BLOCK)" % reg["text"])
    return out


# 1.28.0 [STOP-MATCH] -------------------------------------------------------------
def stop_match_mode() -> str:
    """1.28.0 [STOP-MATCH]: off (default) | on; any other word is off."""
    return "on" if _env("TFB_PLAN_STOP_MATCH", "off").lower() in ("on", "1", "true", "yes") else "off"


def stop_wide(reg: Optional[Dict[str, Any]], exit_mode: str, plan_date: _dt.date, state_from: _dt.date) -> bool:
    """PURE (1.28.0). True when the Exit Plan gives a lot bought on `plan_date` its wide first stop: the Exit Plan's own
    state rule (TFB_EXIT_STATE, not this plan's) is enforced, the US market was read (`reg` = market_regime.read()) and
    is calm or in a shock that is rising, and the date is on or after TFB_EXIT_STATE_FROM (Codex P2 on #1202)."""
    r = reg or {}
    if exit_mode != "enforce" or not r.get("ok") or plan_date < state_from:
        return False
    return r.get("state") == "calm" or (r.get("state") == "shock" and bool(r.get("rising")))


def stop_pct_at(sb: Dict[str, Any], entry: float) -> float:
    """PURE (1.28.0). The Exit Plan's first-stop distance in % for an entry price - its own rule (init x ATR over the
    entry, kept inside the band) worked on the ticket's entry, not on the last close (Codex P2 on #1202). A share whose
    bars were not read, or an entry that is not a price, takes the band's top."""
    if not sb.get("read") or not sb.get("atr") or not entry or entry <= 0:
        return float(sb.get("hi") or sb.get("pct") or 0.0)
    return min(float(sb["hi"]), max(float(sb["lo"]), float(sb["init"]) * float(sb["atr"]) / entry * 100.0))


def pick_stops(rows: Sequence[Dict[str, Any]], ccy_of: Callable[[str], str], fundable: Sequence[str], wide: bool,
               bars_of: Callable[[str], Sequence[Any]]) -> Dict[str, Dict[str, Any]]:
    """1.28.0 [STOP-MATCH]: {symbol: {"atr", "init", "lo", "hi", "pct", "read", "wide"}} - the Exit Plan's first-stop
    rule for each candidate in a fundable currency (a Tadawul share is left to TFB_PLAN_STOP_PCT): its ATR, the band and
    the multiple (exit_plan.pick_levels), and "pct", the distance at the last close (for the run log; decide works it
    on the ticket's entry with stop_pct_at). `bars_of(symbol)` returns the share's completed daily bars or [] (it may
    raise; a share it cannot read takes the top of its band)."""
    from scripts import exit_plan as ep  # noqa: PLC0415 - exit_plan imports this module
    ek = ep.knobs()
    out: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        sym = text(r.get("symbol")).upper()
        if not sym or sym in out or sym.endswith(".SR") or ccy_of(sym) not in fundable:
            continue
        try:
            bars = list(bars_of(sym) or [])
        except Exception:  # noqa: BLE001 - a share that cannot be read takes the top of its band
            bars = []
        entry = float(bars[-1][4]) if bars else 0.0
        lv = ep.pick_levels(sym, entry, bars, ek, wide) if entry > 0 else {"ok": False}
        hi, init = (ek["wide_max_pct"], ek["wide_atr_init"]) if wide else (ek["max_pct"], ek["atr_init"])
        lo = min(ek["wide_min_pct"] if wide else ek["min_pct"], hi)
        band = {"init": float(init), "lo": float(lo), "hi": float(hi), "wide": wide}
        if lv.get("ok"):
            out[sym] = dict(band, atr=float(lv["atr_pct"]) * entry / 100.0, pct=round(float(lv["dist_pct"]), 4),
                            read=True)
        else:
            out[sym] = dict(band, atr=None, pct=float(hi), read=False)
    return out


# 1.27.0 [STATE] ------------------------------------------------------------------
def state_mode() -> str:
    """1.27.0 [STATE]: off (default) | observe | enforce; any other word is off."""
    v = _env("TFB_PLAN_STATE", "off").lower()
    return v if v in ("off", "observe", "enforce") else "off"


def rebound_mode() -> str:
    """1.31.0 [REBOUND]: off (default) | on; any other word is off."""
    return "on" if _env("TFB_PLAN_REBOUND", "off").strip().lower() == "on" else "off"


def state_unread_mode() -> str:
    """1.29.0 [STATE-UNREAD]: ignore (default) | cautious; any other word is ignore."""
    return "cautious" if _env("TFB_PLAN_STATE_UNREAD", "ignore").lower() == "cautious" else "ignore"


def state_rule(reg: Optional[Dict[str, Any]], mode: str, ccy: Sequence[str], half_pct: float = 50.0,
               shock_picks: int = 1, deep_pct: float = 20.0, risk_calm: float = 40.0,
               risk_other: float = 30.0, deep_rise_pct: float = 100.0, unread: str = "ignore") -> Dict[str, Any]:
    """PURE (1.27.0). What a cut does in each state of the US market: {"mode", "applies", "state", "rising", "deep",
    "size_mult", "picks", "risk_max", "hold", "words", "note", "ccy"}. `reg` = scripts.market_regime.read() or None;
    a regime that was not read changes nothing ("applies" False). Calm, or a shock that is rising: the usual size
    and `risk_calm`. A shock still falling: `half_pct` % of the size, `shock_picks` name(s), `risk_other`. Weak: no
    change here (the regime rule's block list holds the buy). `deep_pct` % or more under the high and not rising:
    "hold". Rising = 5-session change above zero and the close above its 10-session average; unknown is not rising.
    1.29.0: deep and rising buys `deep_rise_pct` % of the size (100 = 1.28.0), `shock_picks` name(s), `risk_other`
    [DEEP-RISE]; with `unread` "cautious" a state that was not read takes the falling-shock rule [STATE-UNREAD]."""
    out = {"mode": mode, "applies": False, "state": "", "rising": False, "deep": False, "size_mult": 1.0,
           "picks": None, "risk_max": risk_other, "hold": False, "words": "", "note": "", "ccy": tuple(ccy)}
    if mode == "off":
        return out
    if not reg or not reg.get("ok"):
        why = (reg or {}).get("why") or "no read"
        if unread != "cautious":
            out["note"] = "market state not read (%s): the state rule is not applied" % why
            return out
        out.update({"applies": True, "state": "unread", "size_mult": max(0.0, min(1.0, half_pct / 100.0)),
                    "picks": max(1, int(shock_picks))})
        out["words"] = ("US market state not read: %g%% of the size, %d new name(s) a cut, risk limit %g until it is "
                        "read" % (half_pct, out["picks"], risk_other))
        out["note"] = "market state not read (%s): the cautious rule applies" % why
        return out
    label, m = reg["label"], reg.get("metrics") or {}
    state = "calm" if label == "calm" else "weak" if label == "weak" else "shock"
    r5, vs10, dd = m.get("r5"), m.get("vs10"), m.get("dd")
    rising = r5 is not None and vs10 is not None and r5 > 0 and vs10 > 0
    deep = dd is not None and dd <= -abs(deep_pct)
    out.update({"applies": True, "state": state, "rising": rising, "deep": deep})
    if deep and not rising:
        out["hold"] = True
        out["words"] = ("US market is %.0f%% under its high and not rising: no new US buy until it turns up "
                        "(deep-fall guard, %g%%)" % (abs(dd), deep_pct))
    elif deep and deep_rise_pct < 100:                                            # 1.29.0 [DEEP-RISE]
        out["size_mult"] = max(0.0, min(1.0, deep_rise_pct / 100.0))
        out["picks"] = max(1, int(shock_picks))
        out["words"] = ("US market is %.0f%% under its high and rising: %g%% of the size, %d new name(s) a cut, risk "
                        "limit %g (a first rise from a deep fall)" % (abs(dd), deep_rise_pct, out["picks"],
                                                                     risk_other))
    elif state == "calm" or (state == "shock" and rising):
        out["risk_max"] = risk_calm
        out["words"] = "US market is %s: the usual size, risk limit %g" % (
            "calm" if state == "calm" else "in a shock and rising", risk_calm)
    elif state == "shock":
        out["size_mult"] = max(0.0, min(1.0, half_pct / 100.0))
        out["picks"] = max(1, int(shock_picks))
        out["words"] = ("US market is in a shock and still falling: %g%% of the size, %d new name(s) a cut, "
                        "risk limit %g" % (half_pct, out["picks"], risk_other))
    else:
        out["words"] = "US market is weak: the regime rule's block list decides the buy, risk limit %g" % risk_other
    out["note"] = "US market state: %s, %s (%s)" % (state, "rising" if rising else "not rising",
                                                     reg.get("text") or label)
    return out


# 1.19.0 [LOSS-LIMIT] -------------------------------------------------------------
NAV_TAB = "_IBKR_NAV_History"
LOSS_EPS = 1e-9                                         # percentage points: far under any return a sheet can show
LOSS_STATES = {"inside": "inside both limits", "window": "past the window limit", "drawdown": "past the drawdown limit",
               "both": "past both limits", "not_read": "not read"}


_FRACTION_RE = re.compile(r"[-+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?")


def fraction(v: Any) -> Optional[float]:
    """PURE (1.19.0). A return cell as a fraction: a number, its text ('-0.0206'), exponent notation ('4.3E-05' - how a
    sheet shows a return near zero, and num() would read 4.3), or a percent ('-2.06%' = -0.0206). None for anything
    else: a cell that is not wholly a number is not guessed at."""
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v) if v == v and abs(v) != float("inf") else None
    s = str(v).replace(",", "").replace("\u2212", "-").strip()
    pct = s.endswith("%")
    s = s[:-1].strip() if pct else s
    if not _FRACTION_RE.fullmatch(s):
        return None
    return float(s) / 100.0 if pct else float(s)


def read_twr(values: Sequence[Sequence[Any]]) -> List[Tuple[_dt.date, float]]:
    """PURE (1.19.0). The account's cumulative time-weighted return by day, oldest first, from _IBKR_NAV_History
    (date | twr_cum_since_inception, as a fraction). One reading a day (the later row wins); a row without a date or
    a number, or at -100 % or less, is left out."""
    h, col = table_index(values, ("date", "twr_cum_since_inception"))
    if h is None:
        return []
    by: Dict[_dt.date, float] = {}
    for r in list(values)[h + 1:]:
        d, v = parse_date(cell(r, col.get("date"))), fraction(cell(r, col.get("twr_cum_since_inception")))
        if d is not None and v is not None and v > -1.0:
            by[d] = v
    return sorted(by.items())


def loss_limit_rule(series: Sequence[Tuple[_dt.date, float]], today: _dt.date, mode: str, window_d: int = 30,
                    window_pct: float = 4.0, dd_pct: float = 10.0, max_age_d: int = 6) -> Dict[str, Any]:
    """PURE (1.19.0). What the cut does with the account's own return: {"mode", "blocks", "words", "note", "state",
    "as_of", "window_ret", "drawdown", "peak_day"}. state: off | not_read | inside | window | drawdown | both.
    A record that was not read, or is older than max_age_d days, never blocks."""
    out: Dict[str, Any] = {"mode": mode, "blocks": False, "words": "", "note": "", "state": "off", "as_of": None,
                           "window_ret": None, "drawdown": None, "peak_day": None}
    if mode == "off":
        return out
    rows = [(d, v) for d, v in series if d <= today]
    if not rows:
        out["state"] = "not_read"
        out["note"] = "loss limit not read (no account return on record): the rule is not applied"
        return out
    last_day, last = rows[-1]
    out["as_of"] = last_day
    age = (today - last_day).days
    if age > max_age_d:
        out["state"] = "not_read"
        out["note"] = ("loss limit not read (the account's return record ends %s, %d days before this plan; at most "
                       "%d): the rule is not applied" % (last_day.isoformat(), age, max_age_d))
        return out
    peak_day, peak = None, 0.0                           # the start of the record is a high too
    for d, v in rows:
        if v > peak:
            peak_day, peak = d, v
    dd = ((1.0 + last) / (1.0 + peak) - 1.0) * 100.0
    base = [v for d, v in rows if (last_day - d).days >= window_d]
    win = ((1.0 + last) / (1.0 + (base[-1] if base else 0.0)) - 1.0) * 100.0
    out.update({"window_ret": win, "drawdown": dd, "peak_day": peak_day})
    # "or more" holds at the limit itself: a return of exactly -10 % computes as -9.999999999999998 (Codex P2, #1137)
    over_w, over_d = win <= -window_pct + LOSS_EPS, dd <= -dd_pct + LOSS_EPS
    out["state"] = "both" if over_w and over_d else "window" if over_w else "drawdown" if over_d else "inside"
    out["note"] = "account return read to %s: %+.1f%% over %d days, %.1f%% under the high" % (
        last_day.isoformat(), win, window_d, -dd)
    said = []
    if over_w:
        said.append("down %.1f%% over the last %d days (limit %g%%)" % (-win, window_d, window_pct))
    if over_d:
        said.append("%.1f%% under its high%s (limit %g%%)" % (
            -dd, " of %s" % peak_day.isoformat() if peak_day else "", dd_pct))
    if said:
        out["blocks"] = True
        out["words"] = "loss limit: the account is %s, read to %s - no new buy until it is back inside the limit" % (
            " and ".join(said), last_day.isoformat())
    return out


# 1.17.0 [GROUP-STRENGTH]: the SPDR sector fund of each GICS sector (as sector_key names it)
SECTOR_FUNDS: Dict[str, str] = {
    "Financials": "XLF", "Energy": "XLE", "Information Technology": "XLK", "Industrials": "XLI",
    "Real Estate": "XLRE", "Consumer Discretionary": "XLY", "Consumer Staples": "XLP", "Health Care": "XLV",
    "Utilities": "XLU", "Communication Services": "XLC", "Materials": "XLB",
}
_WATCH_LINE_RE = re.compile(r"sector watch: ([A-Za-z][A-Za-z ]*?) \(([^)]*)\) since (\d{4}-\d{2}-\d{2}) - ([^|]*)")


def watch_mode(name: str) -> str:
    """1.17.0: observe (default) | off."""
    return "off" if _env(name, "observe").strip().lower() == "off" else "observe"


def sector_watch_read(values: Sequence[Sequence[Any]], now: _dt.datetime, max_age_h: float = 36.0
                      ) -> Optional[Dict[str, str]]:
    """PURE (1.17.0 [SECTOR-WATCH]). The latest _News_Gate row (Run At (Riyadh), Run ID, Verdict, Drivers) with a
    verdict; its sector-watch line when that row is no older than max_age_h. {"sector", "label"} or None."""
    rows = [list(r) for r in values or [] if r]
    last = None
    for r in rows:
        if len(r) > 3 and text(r[2]).upper() in ("GO", "CAUTION", "NO_NEW_ENTRY"):
            last = r
    if last is None:
        return None
    at = parse_utc(text(last[0]))
    if at is None:
        return None
    at = at.replace(tzinfo=RIYADH)                   # the gate writes Riyadh time
    age_h = (now - at).total_seconds() / 3600.0
    m = _WATCH_LINE_RE.search(text(last[3]))
    if not m or not -1.0 <= age_h <= max_age_h:
        return None
    line = " ".join(m.group(0).split()).rstrip(" -")
    return {"sector": sector_key(m.group(1).strip()),
            "label": "[observe] %s (News Gate %s)" % (line[:200], text(last[0])[:16])}


def group_strength(sector: str, fund: str, fund_closes: Sequence[float], spy_closes: Sequence[float]) -> str:
    """PURE (1.17.0 [GROUP-STRENGTH]). '' unless the sector fund trails SPY over both 5 and 20 sessions."""
    if len(fund_closes) < 21 or len(spy_closes) < 21:
        return ""

    def ret(c: Sequence[float], n: int) -> Optional[float]:
        a, b = c[-1 - n], c[-1]
        return (b / a - 1.0) * 100.0 if a else None

    f5, f20, s5, s20 = ret(fund_closes, 5), ret(fund_closes, 20), ret(spy_closes, 5), ret(spy_closes, 20)
    if None in (f5, f20, s5, s20) or not (f5 < s5 and f20 < s20):
        return ""
    return ("[observe] group strength: %s (%s) trails the S&P 500 fund by %s points over 5 sessions and %s over 20"
            % (sector, fund, fmt(s5 - f5, 1), fmt(s20 - f20, 1)))


def _read_closes(ysym: str, now: _dt.datetime) -> List[float]:  # pragma: no cover - network
    """1.17.0: daily closes of a fund from the regime reader's source; [] on any failure."""
    try:
        from scripts import market_regime  # noqa: PLC0415
        return [float(b[4]) for b in market_regime._bars(ysym, market_regime._default_opener, now.timestamp())]
    except Exception:  # noqa: BLE001
        return []


def stable_mode() -> str:
    """1.5.0 [TWO-LEVEL]: off | prefer (default: names at or above the entry level are picked first) | strict (a new
    name under the entry level waits in the pipeline)."""
    v = _env("TFB_PLAN_STABLE", "prefer").lower()
    return v if v in ("off", "prefer", "strict") else "prefer"


def label_mode(name: str) -> str:
    """1.21.0: off (the code's default) | observe - for a rule that only writes a label. 'on' reads as observe: such
    a rule has nothing more to switch on, and an owner who writes 'on' means the label."""
    return "observe" if _env(name, "off").strip().lower() in ("observe", "on") else "off"


def not_us_listing(symbol: str, ccy: str, k: Dict[str, Any]) -> str:
    """PURE (1.33.0 [US-LISTING], CG-11): why a name priced in US dollars is not bought as a US listing, or ''. With
    us_listing on, a USD name must carry the page's US suffix '.US' (every NYSE / NASDAQ row of the universe does):
    a USD price on a foreign venue (a '.BH' or '.VN' row in dollars), a coin, a future or an FX pair is left out."""
    if k.get("us_listing", "off") != "on" or text(ccy).upper() != "USD":
        return ""
    return "" if text(symbol).upper().endswith(".US") else "priced in USD but not a US listing (%s)" % text(symbol)


def call_list(name: str, default: str) -> List[str]:
    """1.32.0: an upper-case list of engine calls from a comma list; 'none' or empty = no call."""
    v = _env(name, default).strip()
    if v.lower() in ("", "none", "off"):
        return []
    return [x.strip().upper().replace(" ", "_") for x in v.split(",") if x.strip()]


def gate_mode(name: str) -> str:
    """1.18.0: off (the code's default) | observe | on."""
    v = _env(name, "off").strip().lower()
    return v if v in ("off", "observe", "on") else "off"


FEE_CCY = "USD"                                                                   # 1.25.0 [COST]: the fee model's


def round_trip_fee(qty: float, price: float, k: Dict[str, Any]) -> Tuple[float, float]:
    """1.25.0 [COST] PURE: (USD, percent of the ticket) the broker takes for the buy and the sale of `qty` shares at
    `price`: 2 x max(the order minimum, the per-share fee x shares) x (1 + VAT). (0, 0) for no shares or no price."""
    if not qty or qty <= 0 or not price or price <= 0:
        return 0.0, 0.0
    usd = 2.0 * max(k.get("fee_min", 1.99), k.get("fee_share", 0.0199) * qty) * (1.0 + k.get("fee_vat_pct", 15.0) / 100.0)
    return usd, 100.0 * usd / (qty * price)


def fee_over(qty: float, price: float, ccy: str, k: Dict[str, Any]) -> bool:
    """1.25.0 [COST] PURE: the ticket's round-trip commission is over the limit. Never for a currency the fee model
    does not cover, or for no shares (the minimum ticket's own test holds that)."""
    return ccy == FEE_CCY and bool(qty and qty > 0) and round_trip_fee(qty, price, k)[1] > k.get("cost_max_pct", 0.35) + 1e-9


def fee_share_pct(price: float, k: Dict[str, Any]) -> float:
    """1.25.0 [COST] PURE: the per-share fee alone, for the buy and the sale, as a percent of the share price - the
    least a ticket of any size costs."""
    if not price or price <= 0:
        return 0.0
    return 100.0 * 2.0 * k.get("fee_share", 0.0199) * (1.0 + k.get("fee_vat_pct", 15.0) / 100.0) / price


def record_needed(k: Dict[str, Any]) -> bool:
    """1.38.0 [SELECTION-EVIDENCE] PURE: does a rule of this cut DECIDE on the Forecast_Record - the record rule (enforce) or the profit test
    when it holds a name back (on)? The honest labels and a profit test that only says what it would do (observe) decide nothing (P2-2 of
    fa11e129: an observing test made a day technical)."""
    return k.get("honest", "off") == "enforce" or profit_decides(k)


def profit_needs_record(k: Dict[str, Any]) -> bool:
    """1.24.0 [PROFIT-TEST] PURE: the profit test reads the Forecast_Record whether or not the honest labels are on
    (Codex P2 on #1144: with TFB_PLAN_HONEST=off the test read nothing and every name was 'not read'). 1.38.0: reading
    is not deciding - profit_decides()."""
    return k.get("reentry_test", "off") != "off" and k.get("reentry_basis", "price") == "profit"


def profit_decides(k: Dict[str, Any]) -> bool:
    """1.38.0 PURE: the profit test decides on the Forecast_Record: it is on, and its basis is the chance of profit."""
    return k.get("reentry_test", "off") == "on" and k.get("reentry_basis", "price") == "profit"


def reentry_basis() -> str:
    """1.24.0 [PROFIT-TEST]: price (the code's default, 1.22.0) | profit; any other word is price."""
    return "profit" if _env("TFB_PLAN_REENTRY_BASIS", "price").strip().lower() == "profit" else "price"


GROUP_RATE = "lenders and property"                                               # 1.18.0 [GROUP-CAP]
GROUP_SHIP = "shipping"
_SHIP_NAME = ("tanker", "shipping", "maritime", "ship lease", "bulkers", "bulk carriers")
_RATE_INDUSTRY = ("bank", "reit", "mortgage", "credit services", "thrift", "savings")


def group_map(raw: Any) -> Dict[str, str]:
    """PURE (1.18.0 [GROUP-CAP]). 'AAA.US=shipping; BBB.US=' -> {AAA.US: 'shipping', BBB.US: ''}: the owner's own
    reading of a name, which wins over econ_group's; a name set to nothing is in no group."""
    out: Dict[str, str] = {}
    for part in re.split(r"[;\n]", text(raw)):
        if "=" in part:
            sym, grp = part.split("=", 1)
            if sym.strip():
                out[sym.strip().upper()] = grp.strip().lower()
    return out


def econ_group(symbol: Any, sector: Any, industry: Any, name: Any = "",
               overrides: Optional[Dict[str, str]] = None) -> str:
    """PURE (1.18.0 [GROUP-CAP]). The economic group a name is counted under; '' for none. The sector label does not
    carry it: a mortgage lender is filed under Real Estate, a container lessor under Industrials and a tanker
    owner under Energy. Shipping is read first (industry, then the company name), then lenders and property."""
    sym = text(symbol).upper()
    if overrides and sym in overrides:
        return overrides[sym]
    ind, nm = text(industry).lower(), text(name).lower()
    if "shipping" in ind or any(w in nm for w in _SHIP_NAME):
        return GROUP_SHIP
    if sector_key(text(sector)) == "Real Estate" or any(w in ind for w in _RATE_INDUSTRY):
        return GROUP_RATE
    return ""


def confirm_read(symbol: Any, ccy: Any, history: Optional[Dict[str, Sequence[str]]],
                 plan_date: Optional[_dt.date], need: int) -> Tuple[int, int]:
    """PURE (1.18.0 [CONFIRM]). (have, seen). The window is the last `need` SESSIONS of the name's own market before
    plan_date. seen: how many of them the ledger holds. have: on how many of them, counted back from the newest and
    stopping at the first one without it, the name was on the qualified list. A Saturday or a Sunday is no US session
    and a Friday or a Saturday no Tadawul session; 1.36.0: nor is a closed day of the US exchange.
    1.40.2 [CONFIRM-SESSIONS]: a session that the ledger does not hold - no plan was cut, or the cut left no row - is
    a session on which the name was not listed. It was passed over: of the 10th, an empty 11th and the 12th the rule
    counted two sessions in a row, and the 13th was confirmed."""
    if plan_date is None or need <= 0 or not history:
        return 0, 0
    market = session_market(symbol, ccy)
    sym = text(symbol).upper()
    by_day: Dict[_dt.date, set] = {}
    for key, names in history.items():
        d = parse_date(key)
        if d is not None and d < plan_date and in_session(d, market):
            by_day.setdefault(d, set()).update(text(n).upper() for n in names)
    days: List[_dt.date] = []                                 # the market's last sessions, by its calendar
    d = plan_date - _dt.timedelta(days=1)
    while len(days) < need and (plan_date - d).days <= 10 * need + 10:
        if in_session(d, market):
            days.append(d)
        d -= _dt.timedelta(days=1)
    have = 0
    for d in days:
        if sym not in by_day.get(d, ()):
            break
        have += 1
    return have, sum(1 for d in days if d in by_day)


def ready_read(c: Dict[str, Any]) -> List[str]:
    """PURE (1.18.0 [READY]). Why a name is not ready to be bought, in words; [] = ready. It reads what the other
    rules left on the name and changes nothing."""
    out: List[str] = []
    if c.get("unconfirmed"):
        out.append(c["unconfirmed"])
    if c.get("group_over"):
        out.append(c["group_over"])
    held = next((x for x in c.get("labels") or () if text(x).startswith("analyst target held")), "")
    if held:
        out.append("%s: the target is a copy from an earlier sync" % held)
    if not ((c.get("roi12") or 0.0) > 0 or (c.get("upside") or 0.0) > 0):
        out.append("no target: no 12-month forecast and no analyst target above the price")
    return out


_TZ_RE = re.compile(r"^(?:\.\d+)?\s*(Z|[+-]\d{2}:?\d{2})\b", re.I)


def parse_utc(v: Any) -> Optional[_dt.datetime]:
    """'2026-11-11 19:22:31' / '2026-11-11T19:22:31Z' / a datetime, as UTC; None when it is not a time.
    1.26.0: a trailing offset ('+03:00', '-0500', 'Z') is honoured; a time without one is UTC."""
    if isinstance(v, _dt.datetime):
        return v if v.tzinfo else v.replace(tzinfo=UTC)
    raw = text(v)
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})(?::(\d{2}))?", raw)
    if not m:
        return None
    try:
        at = _dt.datetime(*[int(x or 0) for x in m.groups()], tzinfo=UTC)
    except ValueError:
        return None
    z = _TZ_RE.match(raw[m.end():])
    if z and z.group(1).upper() != "Z":
        o = z.group(1).replace(":", "")
        off = _dt.timedelta(hours=int(o[1:3]), minutes=int(o[3:5]))
        at = at - off if o[0] == "+" else at + off
    return at


def knobs() -> Dict[str, Any]:
    ccy = [c.strip().upper() for c in _env("TFB_PLAN_FUNDABLE_CCY", "USD,SAR").split(",") if c.strip()]
    return {
        "picks": int(_env_num("TFB_PLAN_PICKS", 3, 1, 5)),
        "ccy": [c for c in ccy if c in FX_TO_SAR] or ["USD", "SAR"],
        "earn_days": int(_env_num("TFB_PLAN_EARN_DAYS", 7, 0, 30)),
        "exdiv_days": int(_env_num("TFB_PLAN_EXDIV_DAYS", 3, 0, 30)),
        "exdiv_pct": _env_num("TFB_PLAN_EXDIV_PCT", 2.0, 0.0, 100.0),
        "held_h": _env_num("TFB_PLAN_HELD_TARGET_MAX_H", 48, 0, 720),
        "stop_pct": _env_num("TFB_PLAN_STOP_PCT", 8, 1, 30),
        "risk_pct": _env_num("TFB_PLAN_RISK_PCT_NAV", 1.0, 0.1, 5),
        "weight_pct": _env_num("TFB_PLAN_MAX_WEIGHT_PCT", 15, 1, 50),
        "floor_pct": _env_num("TFB_PLAN_CASH_FLOOR_PCT", 10, 0, 90),
        "min_ticket": _env_num("TFB_PLAN_MIN_TICKET_SAR", 2000, 0, 1e7),
        "keep_rank": int(_env_num("TFB_PLAN_KEEP_RANK", 8, 0, 50)),
        "cooldown": int(_env_num("TFB_PLAN_COOLDOWN_DAYS", 10, 0, 90)),
        "unverified_h": _env_num("TFB_PLAN_UNVERIFIED_AFTER_H", 15, 0, 24),
        "cut_h": _env_num("TFB_PLAN_CUT_FROM_H", 7, 0, 23),
        "publication": _env("TFB_PLAN_PUBLICATION", "off").lower() == "on",       # 1.37.0 [PUBLICATION]
        "evidence": _env("TFB_PLAN_PUBLICATION", "off").lower() == "on",          # 1.38.0: with the record of the cut on, what is missing is no pass
        "quote_max_h": _env_num("TFB_PLAN_QUOTE_MAX_AGE_H", 96, 0, 720),          # 1.5.0: 0 = no age check
        "quote_time": _env("TFB_PLAN_QUOTE_TIME", "required").lower() not in ("optional", "off", "0", "false", "no"),  # 1.9.1
        "quote_future_min": _env_num("TFB_PLAN_QUOTE_FUTURE_MIN", 5, 0, 60),     # 1.26.0: 0 = no check
        "ticket": _env("TFB_PLAN_TICKET", "on").lower() not in ("off", "0", "false", "no"),                         # 1.26.0
        "day_order": _env("TFB_PLAN_DAY_ORDER", "on").lower() not in ("off", "0", "false", "no"),                    # 1.9.2
        "stable": stable_mode(),                                                  # 1.5.0 [TWO-LEVEL]
        "cash_source": cash_source_mode(),                                        # 1.6.0; 1.7.0 adds ibkr
        "ibkr_max_h": _env_num("TFB_PLAN_IBKR_MAX_AGE_H", 30, 0.5, 96),
        "ibkr_wait_h": _env_num("TFB_PLAN_IBKR_WAIT_UNTIL_H", 11, 0, 23),        # 1.9.0: 0 = the cut never waits
        "stable_enter": _env_num("TFB_PLAN_STABLE_ENTER", 72, 0, 100),
        "stable_exit": _env_num("TFB_PLAN_STABLE_EXIT", 67, 0, 100),
        "div_tax": _env("TFB_PLAN_DIV_TAX", "on").lower() in ("on", "1", "true", "yes"),
        "div_tax_days": int(_env_num("TFB_PLAN_DIV_TAX_DAYS", 10, 0, 60)),
        "div_tax_min": _env_num("TFB_PLAN_DIV_TAX_MIN_PCT", 0.25, 0.0, 100.0),
        "wht": _env_num("TFB_PLAN_WHT_PCT", 30.0, 0.0, 100.0),
        "ev_mode": ev_mode(),
        "live": _env("TFB_PLAN_LIVE_PRICE", "off").lower() in ("on", "1", "true", "yes"),
        "ev_risk_max": _env_num("TFB_PLAN_EV_RISK_MAX", 30, 1, 100),
        "ev_upside_min": _env_num("TFB_PLAN_EV_UPSIDE_MIN", 15, 0, 200),
        "roi_cap": roi_cap_mode(),                                                # 1.8.0
        "regime_mode": regime_mode(),                                             # 1.10.0
        "regime_block": [x for x in (p.strip().lower() for p in _env(
            "TFB_PLAN_REGIME_BLOCK", "weak,stress,drawdown,crash_day").split(",")) if x in REGIME_LABELS and x != "calm"],
        "regime_ccy": [c.strip().upper() for c in _env("TFB_PLAN_REGIME_CCY", "USD").split(",") if c.strip()],
        "regime_watch": [x for x in (p.strip().lower() for p in _env(                # 1.17.0 [REGIME-WATCH]
            "TFB_PLAN_REGIME_WATCH", "weak,stress").split(",")) if x in REGIME_LABELS and x != "calm"],
        "state_mode": state_mode(),                                               # 1.27.0 [STATE]
        "stop_match": stop_match_mode(),                                          # 1.28.0 [STOP-MATCH]
        "state_half_pct": _env_num("TFB_PLAN_STATE_HALF_PCT", 50, 0, 100),
        "state_shock_picks": int(_env_num("TFB_PLAN_STATE_SHOCK_PICKS", 1, 1, 5)),
        "state_deep_pct": _env_num("TFB_PLAN_STATE_DEEP_PCT", 20, 5, 60),
        "state_deep_rise_pct": _env_num("TFB_PLAN_STATE_DEEP_RISE_PCT", 100, 0, 100),   # 1.29.0 [DEEP-RISE]
        "state_unread": state_unread_mode(),                                      # 1.29.0 [STATE-UNREAD]
        "ev_risk_max_calm": _env_num("TFB_PLAN_EV_RISK_MAX_CALM", 40, 1, 100),
        "sector_watch": watch_mode("TFB_PLAN_SECTOR_WATCH"),                      # 1.17.0 [SECTOR-WATCH]
        "group_strength": watch_mode("TFB_PLAN_GROUP_STRENGTH"),                  # 1.17.0 [GROUP-STRENGTH]
        "ranker": ranker_mode(),                                                  # 1.11.0 [RANKER]
        "ranker_ccy": [c.strip().upper() for c in _env("TFB_PLAN_RANKER_CCY", "USD").split(",") if c.strip()]
        or ["USD"],
        "honest": honest_mode(),                                                  # 1.12.0 [HONEST]
        "sector_held_max": int(_env_num("TFB_PLAN_SECTOR_HELD_MAX", 0, 0, 20)),   # 1.10.0: 0 = off
        "sector_day_max": int(_env_num("TFB_PLAN_SECTOR_DAY_MAX", 0, 0, 20)),     # 1.30.0 [SECTOR-DAY]: 0 = the board's
        "rebound": rebound_mode(),                                                # 1.31.0 [REBOUND]
        "rebound_top": int(_env_num("TFB_PLAN_REBOUND_TOP", 5, 1, 20)),
        "rebound_picks": int(_env_num("TFB_PLAN_REBOUND_PICKS", 1, 1, 3)),
        "rebound_size_pct": _env_num("TFB_PLAN_REBOUND_SIZE_PCT", 50, 1, 100),
        "rebound_max_age_d": int(_env_num("TFB_PLAN_REBOUND_MAX_AGE_D", 4, 0, 10)),
        "rebound_fall_min": _env_num("TFB_PLAN_REBOUND_FALL_MIN", 20, 0, 95),
        "rebound_fall_max": _env_num("TFB_PLAN_REBOUND_FALL_MAX", 50, 0, 95),
        "rebound_need_earn": _env("TFB_PLAN_REBOUND_NEED_EARN", "on").strip().lower() not in ("off", "0", "false", "no"),
        "rebound_earn_clear_d": int(_env_num("TFB_PLAN_REBOUND_EARN_CLEAR_D", 60, 0, 90)),
        "rebound_risk_max": _env_num("TFB_PLAN_REBOUND_RISK_MAX", 101, 1, 101),   # 1.32.0 [REBOUND-SAFE]
        "rebound_bad_calls": call_list("TFB_PLAN_REBOUND_BAD_CALLS", ""),         # 1.32.0 [REBOUND-SAFE]
        "revoke": "on" if _env("TFB_PLAN_REVOKE", "off").strip().lower() == "on" else "off",   # 1.32.0 [REVOKE]
        "revoke_calls": call_list("TFB_PLAN_REVOKE_CALLS", "STRONG_SELL,AVOID"),
        "nav_scope": "fundable" if _env("TFB_PLAN_NAV_SCOPE", "all").strip().lower() == "fundable" else "all",
        "us_listing": "on" if _env("TFB_PLAN_US_LISTING", "off").strip().lower() == "on" else "off",   # 1.33.0
        "fill_wins": _env("TFB_PLAN_FILL_WINS", "off").strip().lower() == "on",                      # 1.34.0
        "trial": "observe" if _env("TFB_PLAN_TRIAL", "off").strip().lower() == "observe" else "off",   # 1.35.0
        "revoke_report": _env("TFB_PLAN_REVOKE_REPORT", "off").strip().lower() == "on",              # 1.34.0
        "report_drop_d": int(_env_num("TFB_REBOUND_EARN_DROP_D", 20, 0, 60)),      # rebound_watch's own Variables
        "report_drop_pct": _env_num("TFB_REBOUND_EARN_DROP_PCT", 10, 1, 60),
        "roi_cap_pct": _env_num("TFB_PLAN_ROI_CAP_PCT", 34, 20, 100),
        "exdiv_shift": _env("TFB_PLAN_EXDIV_SHIFT", "on").lower() not in ("off", "0", "false", "no"),  # 1.15.0
        "keep_size": (_env("TFB_PLAN_KEEP_SIZE", "observe").lower()                # 1.16.0 [KEEP-SIZE]
                      if _env("TFB_PLAN_KEEP_SIZE", "observe").lower() in ("off", "observe", "on") else "observe"),
        "confirm": gate_mode("TFB_PLAN_CONFIRM"),                                 # 1.18.0 [CONFIRM]
        "fill_note": fill_note_mode(),                                            # 1.35.1 [FILL-NOTE]
        "confirm_n": int(_env_num("TFB_PLAN_CONFIRM_SESSIONS", 2, 1, 5)),
        "group_cap": gate_mode("TFB_PLAN_GROUP_CAP"),                             # 1.18.0 [GROUP-CAP]
        "group_max": _env_num("TFB_PLAN_GROUP_MAX_PCT", 30, 5, 100),
        "group_map": group_map(_env("TFB_PLAN_GROUP_MAP", "")),
        "ready": gate_mode("TFB_PLAN_READY"),                                     # 1.18.0 [READY]
        "loss_limit": gate_mode("TFB_PLAN_LOSS_LIMIT"),                           # 1.19.0 [LOSS-LIMIT]
        "loss_window_d": int(_env_num("TFB_PLAN_LOSS_WINDOW_DAYS", 30, 7, 120)),
        "loss_window_pct": _env_num("TFB_PLAN_LOSS_WINDOW_PCT", 4.0, 1.0, 50.0),
        "loss_dd_pct": _env_num("TFB_PLAN_LOSS_DD_PCT", 10.0, 2.0, 80.0),
        "loss_max_age_d": int(_env_num("TFB_PLAN_LOSS_MAX_AGE_DAYS", 6, 1, 30)),
        "lot_at_cost": gate_mode("TFB_PLAN_LOT_AT_COST"),                         # 1.20.0 [LOT-AT-COST]
        "choice": label_mode("TFB_PLAN_CHOICE"),                                  # 1.21.0 [CHOICE]
        "reentry": label_mode("TFB_PLAN_REENTRY"),                                # 1.21.0 [RE-ENTRY]
        "reentry_test": gate_mode("TFB_PLAN_REENTRY_TEST"),                       # 1.22.0 [RE-ENTRY-TEST]
        "reentry_losses": int(_env_num("TFB_PLAN_REENTRY_LOSSES", 2, 1, 9)),
        "seat_wait": gate_mode("TFB_PLAN_SEAT_WAIT"),                             # 1.23.0 [SEAT-WAIT]
        "reentry_basis": reentry_basis(),                                         # 1.24.0 [PROFIT-TEST]
        "reentry_rose_min": _env_num("TFB_PLAN_REENTRY_ROSE_MIN", 55.0, 0.0, 100.0),
        "reentry_beat_min": _env_num("TFB_PLAN_REENTRY_BEAT_MIN", 50.0, 0.0, 100.0),
        "reentry_margin": _env_num("TFB_PLAN_REENTRY_MARGIN", 5.0, 0.0, 50.0),
        "reentry_min_calls": int(_env_num("TFB_PLAN_REENTRY_MIN_CALLS", 20, 1, 10000)),
        "cost": gate_mode("TFB_PLAN_COST"),                                       # 1.25.0 [COST]
        "cost_max_pct": _env_num("TFB_PLAN_COST_MAX_PCT", 0.35, 0.01, 5.0),
        "fee_share": _env_num("TFB_PLAN_FEE_PER_SHARE_USD", 0.0199, 0.0, 1.0),
        "fee_min": _env_num("TFB_PLAN_FEE_MIN_USD", 1.99, 0.0, 100.0),
        "fee_vat_pct": _env_num("TFB_PLAN_FEE_VAT_PCT", 15.0, 0.0, 50.0),
    }


# ----------------------------------------------------------------------------- #
# Pure parsers
# ----------------------------------------------------------------------------- #
def num(v: Any) -> Optional[float]:
    """A number from a sheet cell ('33,125 SAR', '31.2%', '▲ 5.62%', 12.5); None when it carries none."""
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v) if v == v else None
    s = str(v).replace(",", "").replace("−", "-").strip()
    m = re.search(r"-?\d+(?:\.\d+)?", s)
    if not m:
        return None
    x = float(m.group(0))
    if s.startswith("(") and s.endswith(")"):
        x = -x
    return x


_AMOUNTS = re.compile(r"-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?")


def dividend_amount(v: Any) -> Optional[float]:
    """1.40.0 [DIVIDEND-EVIDENCE] PURE: what a CELL OF THE DIVIDEND TAB says is paid for a share - the one reader of it for the plan (read_calendar,
    dividend_rows) and for the calendar's next run (run_calendar_sync). As num() reads a formatted cell ('$8.13', '8.13 USD', '(8.13)'), with two
    things that it does not know. A number has its exponent: the sheet shows ten as 1.00E+01, num() took the 1 of it, and a dividend of ten was
    less than the 5 of an older record (P1-1 of ChatGPT's review of 334dd86e). And of several numbers in the cell the largest one speaks, not the
    first: what is adverse stands. None when the cell carries none."""
    if not isinstance(v, str):
        return num(v)
    s = v.replace(",", "").replace("\u2212", "-").strip()
    x = max((max(-1e12, min(1e12, float(n))) for n in _AMOUNTS.findall(s)), key=abs, default=None)      # a finite number: the record is written with it
    return x if x is None or not (s.startswith("(") and s.endswith(")")) else -x


_FIGURE = re.compile(r"(?P<a>[+-]?)\s*(?:US\$|[$\u20ac\u00a3]|[A-Z]{3})?\s*(?P<b>[+-]?)(?P<n>(?:(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d{1,3})?)\s*(?:%|[A-Z]{3})?", re.ASCII)


def whole_cell(v: Any) -> Tuple[Optional[Decimal], bool]:
    """1.40.3 [CAP-BLANK] PURE: (the number that is the WHOLE cell, exactly as it is written; does the cell hold anything?). An amount with its
    currency, a percent and brackets for a negative one are numbers, in every format of the sheet, with an exponent too. What is no complete
    number, or none that a price or a return can be, is something that cannot be read, and never the absence of a number (ChatGPT's review of
    b4d509f9: "Distinguish a genuinely absent forecast from a supplied value that cannot be interpreted")."""
    if v is None or isinstance(v, str) and not v.strip():
        return None, False
    s = repr(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else str(v)
    s = s.replace("\u2212", "-").replace("\u00a0", " ").strip()
    m = _FIGURE.fullmatch(s[1:-1].strip() if s.startswith("(") and s.endswith(")") else s)
    if m is None or (m["a"] and m["b"]) or (s.startswith("(") and (m["a"] or m["b"])):
        return None, True
    x = Decimal(m["n"].replace(",", "")) * (-1 if "-" in (m["a"], m["b"]) or s.startswith("(") else 1)
    return (x, True) if x == 0 or Decimal("1E-9") <= abs(x) <= Decimal("1E+12") else (None, True)


_WHOLE_NUMBER = re.compile(r"(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?$")


def whole_number(v: Any) -> Optional[float]:
    """1.36.1: a number above zero that is the whole cell, its commas between thousands; else None. num() takes the first number it finds: 5 of
    "5.00E+01", 31 of "31abc" - too little to withdraw a pick on."""
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return float(v) if 0 < v < float("inf") else None
    x = float(text(v).replace(",", "")) if _WHOLE_NUMBER.match(text(v)) else 0.0
    return x if x > 0 else None


def text(v: Any) -> str:
    return str(v if v is not None else "").strip()


def cell(row: Sequence[Any], i: Optional[int]) -> Any:
    return row[i] if i is not None and 0 <= i < len(row) else ""


def riyadh_str(d: _dt.datetime) -> str:
    return d.astimezone(RIYADH).strftime("%Y-%m-%d %H:%M")


def parse_date(v: Any) -> Optional[_dt.date]:
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})", text(v))
    if m:
        try:
            return _dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            return None
    m = re.search(r"(\d{1,2})/(\d{1,2})/(\d{4})", text(v))
    if m:
        try:
            return _dt.date(int(m.group(3)), int(m.group(1)), int(m.group(2)))
        except ValueError:
            return None
    return None


def board_state(values: Sequence[Sequence[Any]], now: _dt.datetime) -> Dict[str, Any]:
    """The main page's status line: is there a FINISHED render made today, and is its source verified?"""
    line = ""
    for r in list(values)[:6]:
        for c in r:
            if text(c).startswith("Last run "):
                line = text(c)
                break
        if line:
            break
    out = {"line": line, "finished": False, "today": False, "verified": False, "output": "", "run_at": "",
           "reason": ""}
    m = re.match(r"Last run (\d{4}-\d{2}-\d{2}) (\d{2}:\d{2})(?::\d{2})?", line)
    if not m:
        out["reason"] = "no status line"
        return out
    out["run_at"] = m.group(1) + " " + m.group(2)
    out["render_at"] = m.group(0)[len("Last run "):]                      # 1.37.0: with its seconds, for the record of the cut
    st = re.search(r"\|\s*status:\s*([A-Za-z_]+)", line)
    op = re.search(r"\|\s*output:\s*([A-Z_]+)", line)
    out["output"] = op.group(1) if op else ""
    out["finished"] = bool(st and st.group(1).lower() == "ok" and out["output"] in OK_OUTPUTS)
    out["today"] = m.group(1) == now.astimezone(RIYADH).strftime("%Y-%m-%d")
    out["verified"] = "source readiness VERIFIED" in line and out["output"] != "WITHHELD"
    if not out["finished"]:
        out["reason"] = "the main page has no finished render (status %s)" % (st.group(1) if st else "?")
    elif not out["today"]:
        out["reason"] = "the main page's last finished render is from " + m.group(1)
    return out


def cash_source_mode() -> str:
    m = _env("TFB_PLAN_CASH_SOURCE", "ibkr").lower()
    return m if m in ("ibkr", "lower", "snapshot", "panel") else "ibkr"


def snapshot_cash(values: Sequence[Sequence[Any]]) -> Tuple[Optional[float], str]:
    """The latest balance on the _Cash_Snapshot tab: (SAR, "date · type"). (None, "") when the tab has no dated
    balance. A row's balance is its "Balance SAR" cell; a broker-read row that carries only an "Amount SAR" figure
    gives that. The LATEST dated balance stands even when it is negative - it then reads 0, never an older,
    larger figure (Codex P2, #971)."""
    rows = [list(r) for r in values if r]
    if not rows:
        return None, ""
    hdr = [text(c) for c in rows[0]]
    if "Date" not in hdr or "Balance SAR" not in hdr:
        return None, ""
    di, bi = hdr.index("Date"), hdr.index("Balance SAR")
    ai = hdr.index("Amount SAR") if "Amount SAR" in hdr else None
    ti = hdr.index("Type") if "Type" in hdr else None
    best: Tuple[Optional[float], str] = (None, "")
    for r in rows[1:]:
        if parse_date(cell(r, di)) is None:
            continue
        bal = num(cell(r, bi))
        if bal is None and ai is not None and "BROKER READ" in text(cell(r, ti)).upper():
            bal = num(cell(r, ai))
        if bal is not None:
            best = (max(0.0, bal), ("%s · %s" % (text(cell(r, di))[:10], text(cell(r, ti)))).strip(" ·"))
    return best


def capture_cash(cap: Optional[Dict[str, Any]], max_age_h: float, now: Optional[_dt.datetime] = None,
                 day_rule: bool = False) -> Tuple[Optional[float], str]:
    """(SAR the broker shows as free for new buys, why not) from a parsed IBKR capture: the smaller of cash and
    settled cash, less every working BUY order, at the peg. (None, reason) when the capture cannot be used.
    1.9.2: with day_rule and now, a capture that lists a working day order to buy and was read before a US
    session close that has since passed cannot be used - the order may have filled or expired."""
    if not cap:
        return None, "no capture"
    if not cap.get("ok"):
        return None, cap.get("reason") or "capture not read"
    if cap["age_h"] > max_age_h:
        return None, "the newest capture is %.0f h old (limit %.0f h)" % (cap["age_h"], max_age_h)
    day = sorted(sym for sym, q in (cap.get("day_buys") or {}).items() if q and q > 0)
    if day_rule and now is not None and day and cap.get("as_of") is not None:
        from scripts.today_action_plan import us_close_between  # noqa: PLC0415 - the one session table
        if us_close_between(cap["as_of"], now):
            return None, ("the newest capture was read before the last US close and lists a day order to buy "
                          "(%s) that may have filled or expired" % ", ".join(day))
    from scripts.ibkr_capture import reserved_usd  # noqa: PLC0415
    usd = min(x for x in (cap.get("cash_usd"), cap.get("settled_usd")) if x is not None)
    held, complete = reserved_usd(cap)
    if not complete:
        return None, "a working buy order has no limit price, so the cash it holds is not known"
    return max(0.0, usd - held) * 3.75, ""


def capture_expected() -> bool:
    """1.9.0: True when a live run can read a capture at all - TFB_IBKR_CAPTURE is on and the folder id is usable.
    With the reader switched off or not set up no capture will arrive, so the cut has nothing to wait for."""
    try:
        from scripts import ibkr_capture  # noqa: PLC0415
        return bool(ibkr_capture.enabled()
                    and ibkr_capture._FOLDER_RE.match(ibkr_capture._env("TFB_IBKR_CAPTURE_FOLDER_ID")))
    except Exception:  # noqa: BLE001 - an unreadable switch is not a reason to hold the plan
        return False


def sizing_cash(panel: float, snap: Optional[float], mode: str, ibkr: Optional[float] = None) -> Tuple[float, str]:
    """(cash to size from, which figure it is). The broker's figure rules in mode ibkr when there is one; else the
    smaller of the typed cell and the cash ledger; without a snapshot the panel figure stands."""
    if mode == "ibkr" and ibkr is not None:
        return ibkr, "IBKR capture"
    if snap is None or mode == "panel":
        return panel, "panel"
    if mode == "snapshot":
        return snap, "snapshot"
    return (snap, "snapshot (lower than the panel)") if snap < panel else (panel, "panel (not above the snapshot)")


def panel_value(values: Sequence[Sequence[Any]], label: str) -> Any:
    """The control-panel value in the cell right of `label` (first 16 rows)."""
    want = label.lower()
    for r in list(values)[:16]:
        for i, c in enumerate(r):
            if text(c).lower() == want and i + 1 < len(r):
                return r[i + 1]
    return ""


def read_qualified(values: Sequence[Sequence[Any]]) -> List[Dict[str, Any]]:
    """Rows of the main page's 'ALL QUALIFIED' table, in the engine's order."""
    rows = list(values)
    hdr = plan_publication.board_head(rows, QUAL_TITLE)                # 1.38.0: the one header selection, shared with the judgement of the table (board_state)
    if hdr is None:
        return []
    cells = [text(c) for c in rows[hdr]]
    col = {name: cells.index(name) for name in cells if name}
    out: List[Dict[str, Any]] = []
    for r in rows[hdr + 1:]:
        sym = text(cell(r, col.get("Symbol"))).upper()
        rank = num(cell(r, col.get("Rank")))
        if not sym or rank is None or " " in sym:
            break
        out.append({
            "rank": int(rank), "symbol": sym, "name": text(cell(r, col.get("Name"))),
            "market": text(cell(r, col.get("Market"))), "sector": text(cell(r, col.get("Sector"))),
            "roi12": roi12_of(cell(r, col.get("Engine ROI % (12M)"))), "roi12_cell": cell(r, col.get("Engine ROI % (12M)")),      # 1.40.3: and as it stands there
            "risk": text(cell(r, col.get("Risk"))),
            "score": num(cell(r, col.get("Score"))), "rel": num(cell(r, col.get("Rel"))),
            "score_ok": valid_score(cell(r, col.get("Score"))),                     # 1.38.0 [SELECTION-EVIDENCE]
            "selected": text(cell(r, col.get("Selected"))).lower() == "yes",
            "why": text(cell(r, col.get("Why Not Selected"))),
        })
    return out


def roi12_of(v: Any) -> Optional[float]:
    """1.40.3 [CAP-BLANK] PURE: the main page's 12-month figure for the pages: the whole number of the cell, else what num() finds in it."""
    x = whole_cell(v)[0]
    return num(v) if x is None else float(x)


def valid_score(v: Any) -> bool:
    """1.38.0 [SELECTION-EVIDENCE] PURE: is this cell a score - a number that is the whole cell, from 0 to 100? num() reads 72 of "72abc"."""
    return plan_publication.whole_number(v, 0.0, 100.0) is not None


def table_index(values: Sequence[Sequence[Any]], need: Sequence[str]) -> Tuple[Optional[int], Dict[str, int]]:
    """(header row index, {header: column}) for the first of the top 8 rows that carries every `need`."""
    for i, r in enumerate(list(values)[:8]):
        cells = [text(c) for c in r]
        if all(n in cells for n in need):
            return i, {name: cells.index(name) for name in cells if name}
    return None, {}


def sector_day_cap(board_value: Any, knob: Any) -> int:
    """1.30.0 [SECTOR-DAY] PURE: the most names of one sector a cut may pick - the board's "T10: Max Per Sector" (2
    when the board gives none), and with TFB_PLAN_SECTOR_DAY_MAX above zero the smaller of the two. Never under 1."""
    try:
        board = int(float(board_value)) if board_value not in (None, "") else 0
    except (TypeError, ValueError):
        board = 0
    board = board if board > 0 else 2
    try:
        n = int(knob or 0)
    except (TypeError, ValueError):
        n = 0
    return max(1, min(board, n) if n > 0 else board)


def rules_line(k: Dict[str, Any], mps: int) -> str:
    """1.30.0 [SECTOR-DAY] PURE: the run log's line of the limits a cut was made under - the evidence rule's analyst
    upside and the two sector limits (the risk limit follows the market's state: the state line names it). Limits
    only: no name, no amount."""
    held = int(k.get("sector_held_max", 0) or 0)
    return ("rules in force: evidence rule %s (analyst upside %g%% or more) | one sector: %d a day, %s with holdings%s"
            % (k.get("ev_mode", "off"), k.get("ev_upside_min", 0), int(mps), ("%d" % held) if held > 0 else "no limit",
               " | rebound list: on" if k.get("rebound", "off") == "on" else ""))           # 1.31.0 [REBOUND]


def read_sources(grids: Sequence[Sequence[Sequence[Any]]]) -> Dict[str, Dict[str, Any]]:
    """{SYMBOL: {price, ccy, sector, warnings, risk, target}} from the source pages; the first page that lists a
    symbol wins."""
    out: Dict[str, Dict[str, Any]] = {}
    for g in grids:
        h, col = table_index(g, ("Symbol", "Current Price", "Currency"))
        if h is None:
            continue
        for r in list(g)[h + 1:]:
            sym = text(cell(r, col.get("Symbol"))).upper()
            if not sym or sym in out:
                continue
            shown = cell(r, col.get("Current Price"))
            # 1.40.3: ONE reading of the source price at the cut - the ticket is sized by the number that the cap rule reads (whole_cell). num()
            # takes the mantissa of a figure with an exponent: the cap read 50 where the ticket was written for 5 or for 500 (P1 of ChatGPT's
            # review of 5a925119). A cell that is no whole positive number is no price
            value = whole_cell(shown)[0]
            out[sym] = {"price": float(value) if value is not None and value > 0 else None,
                        "ccy": text(cell(r, col.get("Currency"))).upper(),
                        "sector": text(cell(r, col.get("Sector"))),
                        "name": text(cell(r, col.get("Name"))),                         # 1.18.0 [GROUP-CAP]
                        "industry": text(cell(r, col.get("Industry"))),
                        "warnings": text(cell(r, col.get("Warnings"))),
                        "risk": num(cell(r, col.get("Risk Score"))),
                        "reco": text(cell(r, col.get("Recommendation"))).upper().replace(" ", "_"),   # 1.32.0
                        "high52": whole_number(cell(r, col.get("52W High"))),                    # 1.32.0 [REVOKE]
                        "target": num(cell(r, col.get("Target Price"))),
                        "fp1m": num(cell(r, col.get("Forecast Price 1M"))),             # 1.12.0 [HONEST]
                        "fp3m": num(cell(r, col.get("Forecast Price 3M"))),
                        "cap_cells": (shown, cell(r, col.get("Forecast Price 12M"))),      # 1.40.3 [CAP-BLANK]: as they stand there, whatever live price comes after
                        "quote_at": parse_utc(cell(r, col.get("Last Updated (UTC)")))}   # 1.5.0: the row's sync time
            out[sym]["row_at"] = out[sym]["quote_at"]                 # 1.36.1: of the call and the high, whatever live price comes after
    return out


def cap_reading(q: Dict[str, Any], src: Dict[str, Any], cap: Any) -> Dict[str, Any]:
    """1.40.3 [CAP-BLANK] PURE: what the rule "no new money at the forecast cap" reads of a name and what it comes to: {"at": is it held at the cap?,
    "roi12": the 12-month forecast in percent, "from_source": worked out here?, "read": None or what the cut's record keeps of it}. The main
    page's figure where it has one. Where its cell is empty the source row's own forecast price against its own price: the pages empty the
    cell when the two disagree, and an empty cell is not a low forecast. The comparison is exact, forecast * 100 >= price * (100 + cap), on the
    numbers as they are written; only what is shown is rounded (P1-2 of ChatGPT's review of b4d509f9: 33.9999 was rounded to 34 and held).
    A name without a forecast anywhere is not at the cap. One with something that cannot be read is held as if it were."""
    line = Decimal(repr(float(cap)))
    board = q["roi12_cell"] if "roi12_cell" in q else q.get("roi12")
    figure, said = whole_cell(board)
    if figure is not None:
        return {"at": figure >= line, "roi12": float(figure), "from_source": False, "unread": False, "read": None}
    (price, _p), (forecast, given) = (whole_cell(x) for x in (src.get("cap_cells") or (None, None)))
    whole = given and forecast is not None and price is not None and price > 0 and forecast > 0
    at = bool(whole and forecast * 100 >= price * (100 + line))
    unread = not whole and (given or said)                                     # something stands there, here or on the main page, and no reading of it gives a figure
    roi = float((forecast / price - 1) * 100) if whole else None
    cells = [text(x)[:40] for x in (board, *(src.get("cap_cells") or ("", "")))]
    return {"at": at or unread, "roi12": roi, "from_source": True, "unread": unread,
            "read": {"main_page": cells[0], "price": cells[1], "forecast": cells[2], "roi12": None if roi is None else round(roi, 6), "cap": float(line),
                     "verdict": "cannot be read" if unread else "no forecast" if not whole else "at the cap" if at else "under the cap"}}


def evidence_rule(symbol: str, src: Dict[str, Any], risk_max: float, upside_min: float) -> Tuple[str, str]:
    """1.1.0 PURE: (PASS | FAIL | NA, label). PASS = Risk Score under risk_max AND the analyst target
    upside_min % or more above the price. Tadawul and a name without both numbers read NA."""
    if symbol.upper().endswith(".SR"):
        return "NA", "evidence rule n/a (not measured for Tadawul)"
    price, risk, target = src.get("price"), src.get("risk"), src.get("target")
    if risk is None or target is None or target <= 0 or not price or price <= 0:
        missing = "risk score" if risk is None else "analyst target"
        return "NA", "evidence rule n/a (no %s)" % missing
    upside = round((target / price - 1.0) * 100.0, 4)      # 4 places, as v_signal_history.target_upside_pp
    facts = "risk %.1f, analyst upside %+.0f%%" % (risk, upside)
    if risk < risk_max and upside >= upside_min:
        return "PASS", "evidence rule PASS (%s)" % facts
    need = []
    if risk >= risk_max:
        need.append("risk under %g" % risk_max)
    if upside < upside_min:
        need.append("upside %+g%% or more" % upside_min)
    return "FAIL", "evidence rule FAIL (%s; needs %s)" % (facts, " and ".join(need))


def analyst_upside(src: Dict[str, Any]) -> Optional[float]:
    """1.11.0 [RANKER] PURE: the analyst target's distance above the price in percent, from the source page (the
    evidence rule's number and v_signal_edge's target_upside); None without a positive price and target."""
    price, target = num(src.get("price")), num(src.get("target"))
    if price is None or target is None or price <= 0 or target <= 0:
        return None
    return round((target / price - 1.0) * 100.0, 4)


def read_record(values: Sequence[Sequence[Any]]) -> Dict[str, Any]:
    """1.12.0 [HONEST] PURE: the Forecast_Record tab's rows of period 'all' - {"rows": {(market, horizon, band): row},
    "cuts": {(market, horizon): (low_to, mid_to)}, "suffix": {listing suffix: market}, "through": the last scored
    outcome day}; {} when the tab holds no such table."""
    h, col = table_index(values, RECORD_NEED)
    if h is None:
        return {}
    rows: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    cuts: Dict[Tuple[str, str], Tuple[Optional[float], Optional[float]]] = {}
    suffix: Dict[str, str] = {}
    through = ""
    for r in list(values)[h + 1:]:
        market, hz = text(cell(r, col.get("Market"))), text(cell(r, col.get("Horizon"))).upper()
        band, period = text(cell(r, col.get("Band"))).lower(), text(cell(r, col.get("Period"))).lower()
        if not market or not hz:
            break
        if period != "all" or band not in ("all", "low", "mid", "high"):
            continue
        calls = num(cell(r, col.get("Calls")))
        rows[(market, hz, band)] = {
            "market": market, "horizon": hz, "band": band, "calls": int(calls or 0),
            "days": int(num(cell(r, col.get("Days"))) or 0), "delivered": num(cell(r, col.get("Delivered %"))),
            "promised": num(cell(r, col.get("Promised %"))), "rose": num(cell(r, col.get("Rose %"))),
            "beat": num(cell(r, col.get("Beat %"))), "index": text(cell(r, col.get("Index"))),
            "reading": text(cell(r, col.get("Reading")))}
        if band == "all":
            cuts[(market, hz)] = (num(cell(r, col.get("Low To %"))), num(cell(r, col.get("Mid To %"))))
            for sfx in text(cell(r, col.get("Suffixes"))).upper().split():
                suffix.setdefault(sfx, market)
            through = max(through, text(cell(r, col.get("Scored Through"))))
    return {"rows": rows, "cuts": cuts, "suffix": suffix, "through": through} if rows else {}


def market_of(symbol: str, suffix: Dict[str, str]) -> Optional[str]:
    """1.12.0 [HONEST] PURE: the record's market of a symbol by its listing suffix; a bare ticker lists in the US
    (as v_outcome_engine reads it). None for a suffix the record has no scored call of."""
    s = text(symbol).upper()
    return suffix.get(s.rsplit(".", 1)[1] if "." in s else "US")


def band_of(p: float, low_to: Optional[float], mid_to: Optional[float]) -> Optional[str]:
    """1.12.0 [HONEST] PURE: the fixed third of the record that holds a promise p (v_forecast_record's own rule)."""
    if low_to is None:
        return None
    if p <= low_to:
        return "low"
    return "mid" if mid_to is None or p <= mid_to else "high"


def honest_read(symbol: str, src: Dict[str, Any], record: Dict[str, Any], h: str) -> Dict[str, Any]:
    """1.12.0 [HONEST] PURE: what the scored buy calls like this one delivered at horizon h -
    {"h", "market", "promise", "honest", "band", "row", "why"}; honest is None, and why says why, when not measured."""
    out: Dict[str, Any] = {"h": h, "market": None, "promise": None, "honest": None, "band": None, "row": None, "why": ""}
    market = market_of(symbol, record.get("suffix") or {})
    price, fp = num(src.get("price")), num(src.get(dict(HONEST_HORIZONS).get(h, "")))
    if market is None:
        out["why"] = "no scored buy call of this listing"
        return out
    out["market"] = market
    if not price or price <= 0 or fp is None or fp <= 0:
        out["why"] = "no %s forecast price on its source page" % h
        return out
    p = round((fp / price - 1.0) * 100.0, 4)
    out["promise"] = p
    band = band_of(p, *((record.get("cuts") or {}).get((market, h)) or (None, None)))
    for b in ([band] if band else []) + ["all"]:
        row = (record.get("rows") or {}).get((market, h, b))
        if row and row["reading"] != "too few calls" and row["calls"] > 0 and row["delivered"] is not None:
            out.update(honest=row["delivered"], band=b, row=row)
            return out
    out["why"] = "too few scored %s %s buy calls" % (market, h)
    return out


def _pct0(v: Optional[float]) -> str:
    return "?" if v is None else "%.0f%%" % v


def honest_label(r: Dict[str, Any]) -> str:
    """1.12.0 [HONEST] PURE: one name's label for one horizon."""
    if r["honest"] is None:
        return "[observe] honest %s: not measured (%s)" % (r["h"], r["why"])
    row = r["row"]
    like = ("%s buy calls like it" % r["market"]) if r["band"] != "all" else ("all %s buy calls" % r["market"])
    return "[observe] honest %s %+.1f%% vs page %+.1f%% (%s: %s rose, %s beat %s, %d calls)" % (
        r["h"], r["honest"], r["promise"], like, _pct0(row["rose"]), _pct0(row["beat"]), row["index"] or "its index",
        row["calls"])


def record_hold(reads: Sequence[Dict[str, Any]]) -> str:
    """1.14.0 [RECORD-RULE] PURE: why the record holds a name - the scored buy calls like it lost money at the plan's
    own horizon (the first of HONEST_HORIZONS, one month); '' when they made money or the name is not measured."""
    r = reads[0] if reads else None
    if not r or r.get("honest") is None or text((r.get("row") or {}).get("reading")) != "lost money":
        return ""
    like = ("%s buy calls like it" % r["market"]) if r["band"] != "all" else ("all %s buy calls" % r["market"])
    return "the record: %s lost money over %s (%+.1f%% on %d calls)" % (like, r["h"], r["honest"], r["row"]["calls"])


def band_rank(reads: Sequence[Dict[str, Any]]) -> int:
    """1.14.0 [RECORD-RULE] PURE: the order the record gives a candidate at one month - the highest third of
    promises first (0), the middle third (1), then a name with no third of its own or not measured (2)."""
    r = reads[0] if reads else None
    return {"high": 0, "mid": 1}.get((r or {}).get("band") if r and r.get("honest") is not None else None, 2)


def honest_line(names: Sequence[Dict[str, Any]], record: Dict[str, Any], mode: str) -> str:
    """1.12.0 [HONEST] PURE: the run-log line - counts only."""
    if not record:
        return "honest %s: the %s tab holds no record - no honest label" % (mode, RECORD_TAB)
    reads = [c["honest"] for c in names if c.get("honest")]
    parts = []
    for i, (h, _) in enumerate(HONEST_HORIZONS):
        got = [r[i]["honest"] for r in reads if len(r) > i and r[i]["honest"] is not None]
        parts.append("%s measured for %d (%d under 0)" % (h, len(got), sum(1 for x in got if x < 0)))
    held = sum(1 for c in names if text(c.get("waiting")).startswith("the record: "))
    return "honest %s: %d name(s) labelled; %s%s | record scored through %s" % (
        mode, len(reads), ", ".join(parts), ("; %d held by the record" % held) if mode == "enforce" else "",
        record.get("through") or "?")


def upside_order(cands: Sequence[Dict[str, Any]], ccy: Sequence[str]) -> List[Dict[str, Any]]:
    """1.11.0 [RANKER] PURE: the candidates priced in `ccy` that carry an upside, highest first (ties by the engine's
    rank), then every other candidate in the engine's order."""
    ranked = [c for c in cands if c.get("ccy") in ccy and c.get("upside") is not None]
    rest = [c for c in cands if not (c.get("ccy") in ccy and c.get("upside") is not None)]
    return sorted(ranked, key=lambda c: (-c["upside"], c["rank"])) + sorted(rest, key=lambda c: c["rank"])


def would_pick(order: Sequence[Dict[str, Any]], n: int, max_per_sector: int) -> List[Dict[str, Any]]:
    """1.11.0 [RANKER] PURE: the first n of `order` under the day's sector cap alone (no cash or held-sector check)."""
    out: List[Dict[str, Any]] = []
    per: Dict[str, int] = {}
    for c in order:
        if len(out) >= n:
            break
        sec = sector_key(c.get("sector") or "") or "?"
        if per.get(sec, 0) >= max(1, max_per_sector):
            continue
        per[sec] = per.get(sec, 0) + 1
        out.append(c)
    return out


def _days_until(date_cell: Any, days_cell: Any, today: Optional[_dt.date]) -> Optional[float]:
    """1.0.1: days from `today` to the date in `date_cell` when it parses; else the stored day count."""
    d = parse_date(date_cell)
    if d is not None and today is not None:
        return float((d - today).days)
    return num(days_cell)


def read_calendar(cal: Sequence[Sequence[Any]], div: Sequence[Sequence[Any]],
                  today: Optional[_dt.date] = None) -> Dict[str, Dict[str, Any]]:
    """{SYMBOL: {earn_days, exdiv_days, div_amount}} from Calendar_Events and Dividend_Events.
    With `today`, days are counted from the event DATE (the stored count is as of the calendar sync)."""
    out: Dict[str, Dict[str, Any]] = {}
    h, col = table_index(cal, ("Symbol", "Days To Earnings"))
    if h is not None:
        for r in list(cal)[h + 1:]:
            sym = text(cell(r, col.get("Symbol"))).upper()
            if sym:
                ed = _days_until(cell(r, col.get("Next Earnings Date")), cell(r, col.get("Days To Earnings")), today)
                # 1.38.0 (P1-1 of 91494745): the row's own date has passed since the calendar ran and its note names the report after
                # it - that one is the name's next report, for every reader of this count (the block, the status of a pick)
                after = next_after(plan_publication.earnings_answer(cell(r, col.get("Source"))).get("then"), today)
                if after is not None and (ed is None or ed < 0 or (after - today).days < ed):      # the EARLIEST of all that the row names and that has not passed
                    ed = float((after - today).days)
                out[sym] = {"earn_days": ed,
                            "exdiv_days": _days_until(cell(r, col.get("Next Ex-Div Date")),
                                                      cell(r, col.get("Days To ExDiv")), today),
                            "div_amount": None}
    h, col = table_index(div, ("Symbol", "Days To ExDiv", "Amount"))
    if h is not None:
        for r in list(div)[h + 1:]:
            sym = text(cell(r, col.get("Symbol"))).upper()
            if sym:
                e = out.setdefault(sym, {"earn_days": None, "exdiv_days": None, "div_amount": None})
                e["exdiv_days"] = _days_until(cell(r, col.get("Ex-Div Date")), cell(r, col.get("Days To ExDiv")), today)
                e["div_amount"] = dividend_amount(cell(r, col.get("Amount")))
    return out


def read_calendar_run(book: Any) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    """1.40.1 [FAILED-PUBLICATION]: (the record of the run that made the calendar, the mark of the last run that asked the provider). The mark is read
    LAST: a run that begins while this reads is seen. What could not be read is not known: no record, and a mark without a name."""
    from scripts import sheets_quota  # noqa: PLC0415
    read = lambda tab, rng: sheets_quota.call(lambda: _read(book, tab, rng), _SLEEP, _out, "reading the run of the calendar") or []  # noqa: E731
    try:
        made_by = plan_publication.read_producer(read(plan_publication.producer_tab("calendar_sync"), "A1:C2"), "calendar_sync")
        return made_by, plan_publication.read_attempt(read(plan_publication.ATTEMPT_TAB, plan_publication.ATTEMPT_RANGE))
    except Exception as e:  # noqa: BLE001 - a record that was not read shows nothing: names without a row cannot wait by rule
        _out("calendar: the record of the run that made it was not read (%s)" % type(e).__name__)
        return None, {"at": None, "run_id": None, "id": None}


def calendar_since(made: Dict[str, Any], grid: Sequence[Sequence[Any]], div: Sequence[Sequence[Any]], made_by: Optional[Dict[str, Any]], begun: Optional[Dict[str, Any]],
                   now: _dt.datetime) -> Dict[str, Any]:
    """1.40.1 [FAILED-PUBLICATION] PURE: the earnings calendar as it stands NOW against what the day's cut (made: its record) stands on - {"at",
    "page_sha256", "producer", "begun", "fault": '' when the page is shown to be the whole work of the last run that asked, "names":
    {SYMBOL: '' or why its purchase does not stand on it} of each pick of the main list}.
    P1-1 of ChatGPT's review of 0ee57970: "Preserve the cut. Require current publication evidence through the first economic seal". The cut is
    not changed and nothing is chosen anew. But a run that asked after the cut and published nothing, an answer that was no report, a
    nearer report or another dividend say something about a purchase that nobody has authorized yet: the receipt does not seal it
    (decision_receipt 1.0.5). A near report withdraws the pick by the plan's own rule at its next look.
    div: the dividend tab as it stands now. It is held to the run's record by the rule of the cut (dividend_tab_fault), and as a table of its own
    (plan_publication.table_state), as the cut holds it."""
    from scripts.decision_receipt import source_of  # noqa: PLC0415
    cal, part = ((made.get("evidence") or {}).get("calendar")) or {}, ((made.get("considered") or {}).get("primary")) or {}
    page, today = text(cal.get("page")), now.astimezone(RIYADH).date()
    state = plan_publication.calendar_state(grid, now, made_by, page or "-", begun)
    out = {"at": plan_publication.stamp(now), "page_sha256": state.get("page_sha256"), "producer": state.get("producer"), "begun": begun, "fault": state["complete_why"], "names": {}}
    if not out["fault"] and not plan_publication.table_state("Dividend_Events", div)["whole"]:
        out["fault"] = "its dividend tab is damaged, contradicts itself or was not read"
    rows, shown, wrote = read_earnings(grid), dividend_rows(div), plan_publication.dividend_tab_written(state.get("producer"))
    for row in plan_publication.originals(made):
        sym = text(row.get("Symbol")).upper()
        if row.get("Kind") != "PICK" or source_of(row.get("Labels")) != "primary":      # the rebound list has a rule of its own
            continue
        earn = earnings_evidence(rows.get(sym), today, num(cal.get("earn_days")) if num(cal.get("earn_days")) is not None else 7.0, state, now)
        x = (part.get(sym) or {}).get("dividend") or {}
        word, known = plan_publication.dividend_answer(state.get("producer"), sym)
        by = parse_date(x.get("on")) + _dt.timedelta(days=int(num(x["within"]))) if parse_date(x.get("on")) and num(x.get("within")) is not None else today
        near = lambda days: [list(d) for d in days if today <= parse_date(d[0]) <= by]  # noqa: B023,E731 - in the days that a rule looks at
        if out["fault"]:
            why = "the calendar is not shown to be the whole work of the last run that asked the provider: %s" % out["fault"]
        elif earn["state"] == "BLOCK" or not earn["eligible"]:
            why = earn["why"]
        elif word != "answered":
            why = "the calendar's last request for its dividend gave no answer (%s)" % word
        elif dividend_tab_fault(shown.get(plan_publication.security_key(sym)) or [], known, wrote, today):      # by the calendar's own word for the security (P1-4 of eaf15b1a)
            why = dividend_tab_fault(shown.get(plan_publication.security_key(sym)) or [], known, wrote, today)
        elif near([[a, b, c.upper()] for a, b, c in known]) != near(x.get("days") or []):
            why = "its dividends are no longer those that it was sized on"
        else:
            why = ""
        out["names"][sym] = why
    return out


def read_earnings(cal: Sequence[Sequence[Any]]) -> Dict[str, Dict[str, Any]]:
    """1.38.0 [SELECTION-EVIDENCE] PURE: what the calendar holds of each name's next report - {SYMBOL: {"date": its day or None, "count": the
    stored day count or None, "failed": its row says that the provider gave nothing, "answer": how the calendar's own request for it went
    and when its date was seen (plan_publication.earnings_answer, earnings_seen), "seen": the row's Updated At (Riyadh) or None - ONE
    time for the row's two dates, kept for a reader and read by no rule (P1-7 of 5b57d31b) - "source": whose answer its earnings date is,
    or '', "then": the report(s) after the row's own date that its note names - a list of days, when there are any}}. The first row of a
    symbol speaks for it."""
    out: Dict[str, Dict[str, Any]] = {}
    h, col = table_index(cal, ("Symbol", "Days To Earnings"))
    for r in list(cal)[h + 1:] if h is not None else []:
        sym = text(cell(r, col.get("Symbol"))).upper()
        if sym and sym not in out:
            src, at = cell(r, col.get("Source")), text(cell(r, col.get("Updated At (Riyadh)")))
            try:
                seen = _dt.datetime.strptime(at, "%Y-%m-%d %H:%M").replace(tzinfo=RIYADH) if at else None
            except ValueError:
                seen = None
            ans = plan_publication.earnings_answer(src)
            then = [d for d in (parse_date(x) for x in text(ans.get("then")).split(",")) if d is not None]      # the report(s) after the row's own, when its note names any (P1-1 of 91494745)
            out[sym] = {"date": parse_date(cell(r, col.get("Next Earnings Date"))), "count": num(cell(r, col.get("Days To Earnings"))),
                        "failed": plan_publication.calendar_failed(src), "answer": ans, "seen": seen,
                        "source": plan_publication.earnings_source(src), **({"then": then} if then else {})}
    return out


EARN_STATES = ("CLEAR", "BLOCK", "UNKNOWN")


def next_after(then: Any, today: Optional[_dt.date]) -> Optional[_dt.date]:
    """1.38.0 PURE (P1-1 of 91494745): of the reports that a calendar row names AFTER its own date - a day, a list of days, or the
    note's own text ("d1, d2") - the earliest that has not passed on `today`; None when none remains or the day is not known."""
    if today is None or then is None:
        return None
    days = [parse_date(x) for x in then.split(",")] if isinstance(then, str) else list(then) if isinstance(then, (list, tuple)) else [then]
    return min((d for d in days if isinstance(d, _dt.date) and d >= today), default=None)


def earnings_evidence(row: Optional[Dict[str, Any]], today: Optional[_dt.date], days_max: float, calendar: Optional[Dict[str, Any]],
                      cut_at: Optional[_dt.datetime]) -> Dict[str, Any]:
    """1.38.0 [SELECTION-EVIDENCE] PURE, after the reviews of fa11e129 (P1-2, P1-5) and 5b57d31b (P1-4 to P1-7, rulings i and j): one name
    of the main list against the calendar AND what stands behind the calendar's word - {"state": CLEAR | BLOCK | UNKNOWN, "why", "eligible":
    may it be bought on paper as far as its report goes, "failed": nothing can be said of it, because an answer that was due is not there,
    "answer", "asked": when its request was made, "kept", "seen": when its date was seen, "absent": it waits because the calendar was not
    asked about it}.
    A DATE INSIDE THE WINDOW BLOCKS, whatever stands behind it: an answer that failed, a time that is old or missing, a date that a later
    run kept. A report that may be days away is not bought into.
    NOTHING BUT A BLOCK is taken from a page that is not shown to be the whole work of the run its record speaks of (calendar["complete"]:
    the record of the run, the digest of the page as it was read, its time, its code, its harvest - P1-5 of a66133c9): no date clears on
    it, no answer excuses and no rule turns away - the name has no answer.
    THE EARLIEST REPORT THAT REMAINS AT THE CUT (P1-1 of 91494745, P1-1 of ab5c4d2e): of the row's own date and EVERY report that its
    note names after it ("then": a calendar is read for 36 hours and crosses two midnights), the earliest that has not passed - wherever
    it stands on the row. A day of the note BLOCKS inside the window, whoever named it; beyond the window it clears nothing by itself,
    and the name is judged on its own date, or on its own request.
    NO DATE CLEARS A NAME WHOSE LAST READING WAS NO REPORT (P1-4 of 91494745; "malformed": a value that is no date, an entry that is
    nobody's): what it stood for may be a nearer report. A date that was known before still blocks when it is near; an outage of the
    provider ("failed") is not this - what was known then stands for its time.
    A DATE BEYOND THE WINDOW CLEARS only as an answer that still stands at the cut: seen - by the row's own earnings note, never by the
    row's one time for two dates - not after the cut and not more than 36 hours before it, the last of them included, from the calendar's
    named provider. A date that a later run kept has the time of the answer that first gave it: carrying renews nothing.
    WITHOUT SUCH A DATE the name is judged on its own request. Answered, at a time that still stands, by the named provider: nothing is
    scheduled - UNKNOWN, eligible on paper. Rejected or not covered at such a time: not eligible, by rule. NOT ASKED AT ALL - no row, or a
    row that says the name was not on the calendar's pages - waits by rule only when the calendar is demonstrably the whole work of one
    run that harvested the plan's page (calendar["complete"]: plan_publication.harvest_fault); a recent time alone shows nothing. All
    else - a request that failed or was not made, a row that does not say, an answer that is old, of a later time than the cut or of
    nobody - is UNKNOWN and failed: the name is not bought, and a list that had to judge it has decided nothing."""
    cal = calendar or {}
    d, n = (row or {}).get("date"), (row or {}).get("count")
    ans = (row or {}).get("answer") or {"outcome": "not said", "at": None, "why": "", "kept": False, "kept_from": None}
    seen, source = plan_publication.earnings_seen(ans), bool((row or {}).get("source"))
    out = {"state": "UNKNOWN", "why": "", "eligible": False, "failed": False, "answer": ans["outcome"], "asked": ans.get("at"), "kept": bool(ans.get("kept")), "seen": seen, "absent": False,
           "note": text(ans.get("why"))}
    then, after = next_after((row or {}).get("then"), today), None
    if then is not None and d is not None and today <= d <= then:
        then = None                                                   # the row's own date is still the earliest of all that it names: it is judged below
    if then is not None:
        # P1-1 of 91494745: THE EARLIEST REPORT THAT REMAINS AT THE CUT. The row's own date has passed since the calendar ran (or the
        # row has none); the report that its note names after it has not - that one is the name's next report. Inside the window it
        # BLOCKS, whoever named it. Beyond the window it is known and clears nothing by itself: the name is judged on its own request.
        if (then - today).days <= days_max:
            out.update(state="BLOCK", why="its next report is on %s" % then.isoformat())
            return out
        if d is None or d < today:
            after, n = then, None                                     # the stored count is the passed date's
    unread = ans["outcome"] == plan_publication.EARNINGS_UNREAD      # P1-4 of 91494745: a report of the name was read and is no report
    days = (d - today).days if d is not None and today is not None else None
    beyond = ""                                                       # a date beyond the window that could not clear, in words
    if days is not None and days >= 0:
        wrong = ("the calendar's last reading of its report holds something that is no report (%s): what it stood for is not known" % (text(ans.get("why")) or "malformed") if unread else
                 "no source is named for it" if not source else plan_publication.answer_age(seen, cut_at) if seen else "its note does not say when it was seen")
        if days <= days_max:
            out.update(state="BLOCK", why="its next report is on %s%s" % (d.isoformat(), "" if not wrong else " - a date that could not clear (%s): it blocks" % wrong))
            return out
        if not wrong and cal.get("complete"):
            out.update(state="CLEAR", eligible=True, why="its next report is on %s" % d.isoformat())
            return out
        beyond = "the calendar's date for it (%s) clears nothing: %s" % (d.isoformat(), wrong or "the page is not shown to be its run's own")
    if d is None and n is not None and 0 <= n <= days_max:
        out.update(state="BLOCK", why="the calendar counts %d day(s) to its report" % n)
        return out
    if row is not None and ans["outcome"] != plan_publication.EARNINGS_ABSENT and not cal.get("complete"):
        # P1-5 of a66133c9: a row clears, excuses or turns away a name only on a page that is shown to be the one its run wrote. A date
        # or a note that was changed on the page after the run - and the record of the run not with it - is the word of nobody.
        out.update(failed=True, why="the calendar's row for it is on a page that is not shown to be the whole work of the run its record speaks of (%s)%s" % (
            text(cal.get("complete_why")) or text(cal.get("why")) or "its run left no record", "; " + beyond if beyond else ""))
        return out
    if row is None or ans["outcome"] == plan_publication.EARNINGS_ABSENT:
        if cal.get("complete"):
            out.update(absent=True, why="the calendar was not asked about it: it was not on the calendar's pages when it last ran%s" % ("; " + beyond if beyond else ""))
        else:
            out.update(failed=True, why="the calendar says nothing of it, and it is not shown to be the whole work of a run that read the plan's page (%s)%s" % (
                text(cal.get("complete_why")) or text(cal.get("why")) or "its run left no record", "; " + beyond if beyond else ""))
        return out
    old = plan_publication.answer_age(ans.get("at"), cut_at)
    words = "%s%s" % (ans["outcome"], (": " + ans["why"]) if ans.get("why") else "")
    if (row or {}).get("failed") or ans["outcome"] in ("failed", "malformed", "not asked", "not said"):
        out.update(failed=True, why="the calendar's request for it gave no answer (%s)" % ("the run fetched nothing" if (row or {}).get("failed") else words))
    elif old:
        out.update(failed=True, why="%sthe calendar's word on it (%s) does not stand: %s" % ("" if (beyond or after is not None) else "no date is known for it, and ", words, old))
    elif ans["outcome"] in plan_publication.EARNINGS_NEVER:
        out["why"] = "the calendar's provider cannot answer for it (%s)" % words
    elif not source:
        out.update(failed=True, why="the calendar's word on it names no provider: it is the answer of nobody")
    else:                                                             # its own request was answered, and that answer stands: nothing is scheduled in the provider's window
        out.update(eligible=True, why="the calendar's provider was asked and names no report%s" % (
            " inside the window - its next one is on %s" % after.isoformat() if after is not None else
            " ahead" if d is None else " after %s" % d.isoformat() if not beyond else " ahead - the date %s on its row is an earlier answer's and clears nothing by itself" % d.isoformat()))
    if beyond and not out["eligible"]:
        out["why"] = "%s; %s" % (out["why"], beyond)
    if after is not None and not out["eligible"]:
        out["why"] = "%s; its next report (%s) is beyond the window and clears nothing by itself" % (out["why"], after.isoformat())
    return out


def lot_rate(symbol: str, ccy: str, fx_cell: Any) -> Optional[float]:
    """1.20.0 [LOT-AT-COST]: SAR per unit of a lot's currency - the ledger's own rate when the row holds one, else the
    plan's rate for the lot's currency, else the rate the listing implies; None when none of them is known."""
    fx = num(fx_cell)
    if fx is not None and fx > 0:
        return fx
    c = text(ccy).upper()
    if c in FX_TO_SAR:
        return FX_TO_SAR[c]
    if c:                                                           # a currency the plan has no rate for: not guessed
        return None
    s = text(symbol).upper()
    return FX_TO_SAR["USD"] if s.endswith(".US") else FX_TO_SAR["SAR"] if s.endswith(".SR") else None


def lot_ccy(symbol: str, ccy: Any) -> str:
    """1.32.0 [NAV-SCOPE]: a lot's currency - its Ccy cell, else read from the symbol (.SR SAR, .US USD), else ''."""
    c = text(ccy).upper()
    if c:
        return c
    s = text(symbol).upper()
    return "SAR" if s.endswith(".SR") else "USD" if s.endswith(".US") else ""


LOT_SAYS = ("Symbol", "Status", "Buy Date")                         # what says whose a lot is, whether it is held, and since when


def lots_header(values: Sequence[Sequence[Any]]) -> Tuple[Optional[int], Dict[str, int]]:
    """1.40.1 PURE: table_index() of the lots when each of the three columns that say it stands there ONCE, else (None, {}): of two columns of
    one name the first was believed, and the same lots in another order said another thing (P1-2 of ChatGPT's review of 27a64105)."""
    h, col = table_index(values, LOT_SAYS)
    return (h, col) if h is not None and all([text(c) for c in values[h]].count(n) == 1 for n in LOT_SAYS) else (None, {})


def lot_date(v: Any) -> Optional[_dt.date]:
    """1.40.1 PURE: the ONE day that the purchase cell of a lot says: a whole date, with or without a time of day, and nothing else in the cell.
    parse_date() takes the first date that it finds in a text, so 2026-11-101 was the 10th, and "2026-11-09 or 2026-11-10" the 9th (P1-2
    of ChatGPT's review of 4c22b9b2). None too for a date that two people read as two days: 11/10/2026."""
    said, days = text(v), set()
    for form in ("%Y-%m-%d", "%m/%d/%Y", "%d/%m/%Y"):
        for time in ("", " %H:%M", " %H:%M:%S", "T%H:%M", "T%H:%M:%S"):
            try:
                days.add(_dt.datetime.strptime(said, form + time).date())
            except ValueError:
                continue
    return days.pop() if len(days) == 1 else None


def lot_day(v: Any, today: _dt.date) -> Optional[_dt.date]:
    """1.40.1 PURE: the day that a lot was bought. None for a cell that says none (lot_date), or one that is still to come."""
    d = lot_date(v)
    return d if d is not None and d <= today else None


def read_ledger_lots(values: Sequence[Sequence[Any]], today: _dt.date, cooldown: int) -> Dict[str, Any]:
    """Active lots (symbol -> buy date, sector unknown), their SAR value, and names sold inside the cool-down.
    1.20.0 [LOT-AT-COST]: 'unvalued' is the cost in SAR of each Active lot with no market value yet (by symbol),
    'replaced' the below-zero figure such a lot carried in its place (by symbol; the cost takes its place, it is not
    added to it), and 'unpriced' the number of such lots that cannot be costed; 'mv_sar' and 'mv_by' are as they
    always were."""
    h, col = table_index(values, ("Symbol", "Status", "Buy Date"))
    held: Dict[str, _dt.date] = {}
    recent: Dict[str, int] = {}
    mv = 0.0
    mv_by: Dict[str, float] = {}                                    # 1.18.0 [GROUP-CAP]: SAR value per holding
    mv_ccy: Dict[str, float] = {}                                   # 1.32.0 [NAV-SCOPE]: SAR value per lot currency
    ccy_by: Dict[str, str] = {}                                     # 1.32.0 [NAV-SCOPE]: each Active symbol's currency
    unvalued: Dict[str, float] = {}                                 # 1.20.0 [LOT-AT-COST]
    replaced: Dict[str, float] = {}
    unpriced = 0
    sold: Dict[str, Dict[str, Any]] = {}                            # 1.21.0 [RE-ENTRY]: each closed name's latest sale
    trips: Dict[str, Dict[int, Dict[str, Any]]] = {}                # 1.22.0 [RE-ENTRY-TEST]: every sale, by days ago
    if h is None:
        return {"held": held, "recent": recent, "mv_sar": 0.0, "found": False, "mv_by": mv_by, "mv_ccy": mv_ccy,
                "ccy_by": ccy_by,
                "unvalued": unvalued, "replaced": replaced, "unpriced": unpriced, "sold": sold, "last_trip": {}}
    for r in list(values)[h + 1:]:
        sym = text(cell(r, col.get("Symbol"))).upper()
        if not sym:
            continue
        status = text(cell(r, col.get("Status"))).lower()
        if status == "active":
            bd = lot_day(cell(r, col.get("Buy Date")), today) or _dt.date(1970, 1, 1)      # held, and no word on whether since the plan's day: unsaid_lots()
            held[sym] = max(bd, held.get(sym, bd))
            mv += num(cell(r, col.get("Market Value SAR"))) or 0.0
            mv_by[sym] = mv_by.get(sym, 0.0) + (num(cell(r, col.get("Market Value SAR"))) or 0.0)
            lc = lot_ccy(sym, cell(r, col.get("Ccy")))                    # 1.32.0 [NAV-SCOPE]
            mv_ccy[lc] = mv_ccy.get(lc, 0.0) + (num(cell(r, col.get("Market Value SAR"))) or 0.0)
            ccy_by[sym] = lc
            seen = num(cell(r, col.get("Market Value SAR")))
            if seen is None or seen <= 0:                           # 1.20.0: listed as held, not priced yet
                shares, paid = num(cell(r, col.get("Shares"))), num(cell(r, col.get("Buy Price")))
                rate = lot_rate(sym, cell(r, col.get("Ccy")), cell(r, col.get("FX\u2192SAR")))
                if shares is not None and shares > 0 and paid is not None and paid > 0 and rate is not None:
                    unvalued[sym] = unvalued.get(sym, 0.0) + shares * paid * rate
                    if seen is not None and seen < 0:               # the figure the cost takes the place of
                        replaced[sym] = replaced.get(sym, 0.0) + seen
                else:
                    unpriced += 1
        else:
            sd = parse_date(cell(r, col.get("Sell Date")))
            if sd is not None and 0 <= (today - sd).days <= cooldown:
                recent[sym] = min((today - sd).days, recent.get(sym, 10 ** 6))
            if sd is not None and (today - sd).days >= 0:           # 1.21.0: the latest sale, whatever its age
                days, result = (today - sd).days, num(cell(r, col.get("Realized G/L SAR")))
                last = sold.get(sym)
                if last is None or days < last["days"]:
                    sold[sym] = {"days": days, "result": result}
                elif days == last["days"] and result is not None:   # lots sold the same day are one sale
                    last["result"] = (last["result"] or 0.0) + result
                shares, paid = num(cell(r, col.get("Shares"))), num(cell(r, col.get("Buy Price")))
                trip = trips.setdefault(sym, {}).setdefault(days, {"result": None, "cost": 0.0, "shares": 0.0,
                                                                    "unread": 0})
                if result is not None:
                    trip["result"] = (trip["result"] or 0.0) + result
                if shares is not None and shares > 0 and paid is not None and paid > 0:
                    trip["cost"] += shares * paid
                    trip["shares"] += shares
                else:
                    trip["unread"] += 1
    return {"held": held, "recent": recent, "mv_sar": mv, "found": True, "mv_by": mv_by, "mv_ccy": mv_ccy,
            "ccy_by": ccy_by,
            "unvalued": unvalued, "replaced": replaced, "unpriced": unpriced, "sold": sold,
            "last_trip": last_trips(trips)}


def lots_of(lots: Dict[str, Any], symbol: str) -> Tuple[str, Optional[int], str]:
    """1.40.1 PURE: what the portfolio ledger (read_ledger_lots) says of the SECURITY of a name, however its lots spell it - (the name of a holding
    or '', the days since it was sold inside the cool-down or None, the name of that sale). A holding of QQA was none of QQA.US (P1-3 of
    ChatGPT's review of 4c22b9b2), and neither was its sale of yesterday (P1-3 of its review of ecee1f95: "The same security cannot regain
    eligibility through a spelling change"). The name's own letters go first."""
    own = plan_publication.security_key(symbol)
    of = lambda names: sorted((s for s in names if s == symbol or plan_publication.security_key(s) == own), key=lambda s: (s != symbol, s))  # noqa: E731
    recent = lots.get("recent") or {}
    held, sold = of(lots.get("held") or {}), min(of(recent), key=lambda s: recent[s], default="")
    return held[0] if held else "", recent.get(sold), sold


def last_trips(trips: Dict[str, Dict[int, Dict[str, Any]]]) -> Dict[str, Dict[str, Any]]:
    """1.22.0 [RE-ENTRY-TEST]: for each closed name, the share-weighted price paid for the lots of its latest sale
    (None when a lot of that sale has no shares or no buy price) and how many of its latest sales in a row closed at
    a loss. A sale is the lots sold on one day."""
    out: Dict[str, Dict[str, Any]] = {}
    for sym, by_day in trips.items():
        order = sorted(by_day)                                      # days ago: the latest sale first
        latest, losses = by_day[order[0]], 0
        for d in order:
            if by_day[d]["result"] is None or by_day[d]["result"] >= 0:
                break
            losses += 1
        out[sym] = {"bought": latest["cost"] / latest["shares"] if latest["shares"] > 0 and not latest["unread"]
                    else None, "losses": losses}
    return out


def held_target_hours(s: str) -> Optional[float]:
    m = re.search(r"analyst_lkg:(\d+(?:\.\d+)?)h", s or "")
    return float(m.group(1)) if m else None


def engine_deferral(why: str, held_max_h: float) -> Tuple[str, str]:
    """('', label) when the engine's reason does not block a pick, else (reason, '')."""
    w = text(why)
    lw = w.lower()
    # The cockpit's own non-reasons (16_Decision_Top10 dt10QualToRow_): a selected row reads '\u2014 selected';
    # a qualified row with no seat reads 'not selected \u2014 ...' or 'ranked below the Max Selected cut'.
    if (not w or lw.lstrip("\u2014- ").startswith("selected") or lw.startswith("not selected")
            or "max selected" in lw or lw.startswith("ranked") or "diversification cap" in lw):
        return "", ""
    if lw.startswith("held research seat"):
        m = re.search(r"\u2014\s*([A-Z][A-Z \-()]+?)\s*(?:;|$)", w)
        return "", "main page seat: %s" % (m.group(1).strip().lower() if m else "held")
    if lw.startswith("held target"):
        h = held_target_hours(w)
        if h is not None and h <= held_max_h:
            return "", "analyst target held %dh" % h
        return "analyst target held %s (limit %dh)" % ("%dh" % h if h is not None else "?", held_max_h), ""
    if lw.startswith("stability: awaiting confirmation"):
        m = re.search(r"\((\d+)/(\d+) days\)", w)
        return "", "confirmation %s/%s" % (m.group(1), m.group(2)) if m else "awaiting confirmation"
    return w[:120], ""


def seat_unsized(label: str) -> str:
    """1.23.0 [SEAT-WAIT]: the seat state of an engine_deferral() label when the main page holds the name as a
    research seat it has not sized yet - fast-track with its sizing suspended - else ''."""
    t = text(label).lower()
    if not t.startswith("main page seat:"):
        return ""
    state = t[len("main page seat:"):].strip()
    return state if ("fast-track" in state and "suspended" in state) else ""


_HONEST_1M = re.compile(r"honest 1M [^()]*\([^():]*: (\d+(?:\.\d+)?)% rose, (\d+(?:\.\d+)?)% beat [^,()]*, (\d+) calls\)")


def entry_reads(rows: Sequence[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """1.24.0 [PROFIT-TEST] PURE: per symbol, the one-month record reading on the plan row its latest bought lot came
    from - the newest EXECUTED pick in the ledger rows given - {"date", "rose", "beat", "calls"}; a name whose newest
    bought pick carries no honest 1M label is left out."""
    best: Dict[str, Tuple[_dt.date, Dict[str, Any]]] = {}
    for d in rows:
        day = parse_date(d.get("Plan Date"))
        sym = text(d.get("Symbol")).upper()
        if day is None or not sym or text(d.get("Kind")) != "PICK" or text(d.get("Status")) != "EXECUTED":
            continue
        if sym in best and best[sym][0] >= day:
            continue
        m = _HONEST_1M.search(text(d.get("Labels")))
        best[sym] = (day, {"date": day.isoformat(), "rose": float(m.group(1)), "beat": float(m.group(2)),
                           "calls": int(m.group(3))} if m else {})
    return {s: v for s, (_, v) in best.items() if v}


def _share(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and v == v and 0 <= v <= 100


def profit_reading(now: Optional[Dict[str, Any]], then: Optional[Dict[str, Any]], price: Optional[float],
                   paid: Optional[float], unsized: str, k: Dict[str, Any]) -> Dict[str, Any]:
    """1.24.0 [PROFIT-TEST] PURE: the test of a name back after a loss whose losing streak is under the limit, with what it was read on -
    {"verdict": PASS | FAIL | UNREAD, "words", "rose", "beat", "calls", "reading", "floor": the share that had to rise, "beat_min",
    "margin", "then_rose", "then_date", "low": at or below the price it was last bought at, "fault"}. now is honest_read() at one month;
    then is entry_reads()'s reading at the losing entry.
    1.38.0 (P1-4 of fa11e129): a number of the test that is not there is no pass. "fault" says which: the row of calls like it has no share
    that rose, no share that beat the index although its reading speaks of one, or a share outside 0 to 100, now or at the losing entry.
    The verdict is then FAIL - the name is not bought on a test that could not be made - and a list that had to judge it has decided
    nothing. A row whose reading is "no index read" is whole and says that there is no index to beat: FAIL, no fault. A name that the
    record does not measure, or measures on too few calls, is UNREAD as before."""
    row = (now or {}).get("row") or {}
    rose, beat, calls = row.get("rose"), row.get("beat"), int(row.get("calls") or 0)
    low = bool(price and paid and price <= paid)
    margin = k.get("reentry_margin", 5.0) * (2 if low else 1)
    floor = k.get("reentry_rose_min", 55.0) + (margin if low and not then else 0.0)   # no entry reading: the floor
    out = {"verdict": "UNREAD", "words": "", "rose": rose, "beat": beat, "calls": calls, "reading": text(row.get("reading")), "floor": floor,
           "beat_min": k.get("reentry_beat_min", 50.0), "margin": margin, "then_rose": (then or {}).get("rose"), "then_date": (then or {}).get("date"),
           "low": low, "fault": ""}
    if not now or now.get("honest") is None:
        out["words"] = "the record does not measure buy calls like it at one month (%s)" % ((now or {}).get("why") or "no reading")
        return out
    # P1-9 of 5b57d31b: which readings speak of an index. "beat its index" and "made money, behind its index" do, and their row holds the
    # share that beat it. "no index read" says that there is none: its row holds no such share, and it can never pass. "lost money" is
    # read before the index is (the view's own order): a row of calls that lost may have no index beside it, and that is no fault.
    said = text(row.get("reading"))
    index_less, of_index = said == "no index read", said in ("beat its index", "made money, behind its index")
    out["fault"] = ("the record's row of calls like it has no share that rose" if rose is None else
                    "the record's row of calls like it has no share that beat its index, and its reading speaks of one" if beat is None and of_index else
                    "the record's row of calls like it says that no index was read, and holds a share that beat one" if beat is not None and index_less else
                    "a share of the record's row of calls like it is not between 0 and 100" if not _share(rose) or (beat is not None and not _share(beat)) else
                    "the share kept from the losing entry is not between 0 and 100" if then and not _share(then.get("rose")) else "")
    if out["fault"]:
        out.update(verdict="FAIL", words="the test could not be made: " + out["fault"])
        return out
    if calls < k.get("reentry_min_calls", 20):
        out["words"] = "the record holds only %d buy call(s) like it (needs %d)" % (calls, k.get("reentry_min_calls", 20))
        return out
    fails = []
    if rose < floor:
        fails.append("only %s%% of buy calls like it rose (needs %s%%)" % (fmt(rose, 0), fmt(floor, 0)))
    if beat is None or index_less:                                 # no index was read: a test that needs one is not passed
        fails.append("the record has no index to set buy calls like it against")
    elif beat < k.get("reentry_beat_min", 50.0):
        fails.append("only %s%% beat %s (needs %s%%)" % (fmt(beat, 0), row.get("index") or "its index",
                                                      fmt(k.get("reentry_beat_min", 50.0), 0)))
    if then and rose < then["rose"] + margin:
        fails.append("%s%% rose now against %s%% at the losing entry of %s - not %s points higher" % (
            fmt(rose, 0), fmt(then["rose"], 0), then["date"], fmt(margin, 0)))
    if unsized:
        fails.append("the main page has not sized its seat (%s)" % unsized)
    where = ("at or below the price it was last bought at (%s against %s), so the margin is doubled" % (fmt(price), fmt(paid))
             if low else "above the price it was last bought at (%s against %s)" % (fmt(price), fmt(paid))
             if price and paid else "no price to set against the last buy")
    then_words = ("against %s%% at the losing entry of %s" % (fmt(then["rose"], 0), then["date"]) if then
                  else "no reading kept from the losing entry")
    if fails:
        out.update(verdict="FAIL", words="; ".join(fails) + "; " + where)
        return out
    out.update(verdict="PASS", words="%s%% of %d buy calls like it rose and %s%% beat %s, %s; %s" % (
        fmt(rose, 0), calls, fmt(beat, 0), row.get("index") or "its index", then_words, where))
    return out


def profit_test(now: Optional[Dict[str, Any]], then: Optional[Dict[str, Any]], price: Optional[float],
                paid: Optional[float], unsized: str, k: Dict[str, Any]) -> Tuple[str, str]:
    """1.24.0 [PROFIT-TEST] PURE: (PASS | FAIL | UNREAD, words) - profit_reading()'s verdict and words."""
    read = profit_reading(now, then, price, paid, unsized, k)
    return read["verdict"], read["words"]


def withholding_pct(symbol: str, ccy: str, wht: float) -> float:
    """1.4.0: the dividend withholding a Saudi-resident holder pays - the US rate for a US listing, none for Tadawul."""
    s, c = text(symbol).upper(), text(ccy).upper()
    if s.endswith(".SR") or c == "SAR":
        return 0.0
    return wht if (s.endswith(".US") or c == "USD") else 0.0


def exact(*xs: Any) -> Decimal:
    """1.40.0 PURE: the exact decimal sum of numbers as they are written. 0.02 and 0.12 in binary are a little less than 0.14, and a name whose two
    dividends stood ON a threshold passed under it (P1-2 of ChatGPT's review of 5bdf9f08)."""
    return sum((Decimal(repr(float(x))) for x in xs), Decimal(0))


def dividend_tax(symbol: str, ccy: str, price: Any, ev: Dict[str, Any], days: int, wht: float) -> Optional[Dict[str, float]]:
    """1.4.0 [DIV-TAX]: the next ex-dividend within `days` days and what buying before it costs in withholding, as a
    percent of the price. None when there is no known dividend in the window."""
    xd, amt, px = ev.get("exdiv_days"), ev.get("div_amount"), num(price)
    if xd is None or amt is None or amt <= 0 or not px or px <= 0 or xd < 0 or xd > days:
        return None
    w = withholding_pct(symbol, ccy, wht)
    return {"days": float(xd), "amount": float(amt), "yield_pct": amt / px * 100.0, "wht_pct": w,
            "cost_pct": amt / px * w}


DIV_STATES = ("CLEAR", "DUE", "UNKNOWN")


def dividend_rows(div: Sequence[Sequence[Any]]) -> Dict[str, List[Tuple[Optional[_dt.date], Optional[float], str]]]:
    """1.40.0 PURE: every row that the dividend tab holds of each security, as it stands there: (its ex-date or None, its amount or None, its
    currency) - by the one word for all of its spellings (plan_publication.security_key): a dividend under QQA is one of QQA.US, by which the
    calendar's run holds it, and none of QQAB.US (P1-3 of ChatGPT's review of 577ef970)."""
    out: Dict[str, List[Tuple[Optional[_dt.date], Optional[float], str]]] = {}
    h, col = table_index(div, ("Symbol", "Days To ExDiv", "Amount"))
    for r in list(div)[h + 1:] if h is not None else ():
        sym = text(cell(r, col.get("Symbol"))).upper()
        if sym:
            out.setdefault(plan_publication.security_key(sym), []).append((parse_date(cell(r, col.get("Ex-Div Date"))), dividend_amount(cell(r, col.get("Amount"))), text(cell(r, col.get("Currency"))).upper()))
    return out


def dividend_tab_fault(rows: Sequence[Tuple[Optional[_dt.date], Optional[float], str]], known: Sequence[Sequence[Any]], wrote: bool, today: _dt.date) -> str:
    """1.40.1 PURE: '' when what the dividend tab shows of a name (dividend_rows) is what the record of the calendar's run holds of it (known), else
    that the two do not agree. wrote: that run wrote the tab. One rule for the cut (dividend_evidence) and for every reading of the
    calendar after it (calendar_since; P1-3 of ChatGPT's review of b30e26fd)."""
    held = [(parse_date(x[0]), x[1], x[2].upper()) for x in known]
    same = lambda a, b: a[0] == b[0] and a[2] == b[2] and ((a[1] is None and b[1] is None) or (a[1] is not None and b[1] is not None and abs(a[1] - b[1]) <= 1e-6))  # noqa: E731
    strange = any(not any(same(r, x) for x in held) and (wrote or r[0] is None or r[0] >= today) for r in rows)
    return "the calendar's dividend tab and the record of its run do not agree on its dividends" if strange or (wrote and not rows and any(x[1] is not None for x in held)) else ""


def dividend_evidence(symbol: str, ccy: str, price: Any, rows: Sequence[Tuple[Optional[_dt.date], Optional[float], str]], today: Optional[_dt.date], days_max: float,
                      offset: int, calendar: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """1.40.0 [DIVIDEND-EVIDENCE] PURE: one name of the main list against what the calendar's run KNOWS of its dividends - {"state": CLEAR (none in
    the days that a rule looks at) | DUE (one is) | UNKNOWN, "why", "eligible": may it be bought as far as its dividends go, "failed": an
    answer that was due is not there, "answer", "asked": the time of the run's record, "days": every dividend ahead by that record, the
    earliest first, each [its day, its amount, its currency], "on": the day it is counted from, "within": the days that a rule looks at,
    "ex_date", "amount" (in the price's own currency, or None), "currency": the first of them, "entry": can the price it is bought at be
    known}.
    A dividend request that failed left a row like that of a name without a dividend, and the plan bought it: the limit, the stop and the
    size then stand on a price that the dividend leaves. So nothing but the run's own record says that no dividend is near - a record of
    the very page that the cut read, of a time that still stands (calendar["complete"]), that says the name's own request was ANSWERED
    (plan_publication.dividend_answer). A name that stands on no list of it was not asked about (P1-1 of 10c21c5a).
    What the dividend tab shows of the name has to be what that record holds - the day, the amount and the currency (P1-3). Where it is not,
    a cell was changed since, and nobody knows which is right.
    A DIVIDEND WITHOUT AN AMOUNT IN THE PRICE'S CURRENCY inside those days makes the name wait, by rule: what leaves the price is not
    known. Before this the plan bought it with a note to lower the levels by hand.
    A name that the provider cannot answer for waits by rule. A dividend that is known and near is judged by the plan's own two rules,
    also where its request failed: what is adverse stands whatever is behind it."""
    cal, px, own = calendar or {}, num(price), text(ccy).upper()
    out = {"state": "UNKNOWN", "why": "", "eligible": False, "failed": True, "answer": "not said", "asked": (cal.get("producer") or {}).get("at"), "ex_date": None, "amount": None, "currency": "",
           "entry": False, "days": [], "on": today.isoformat() if today is not None else None, "within": days_max}
    if not cal.get("complete"):
        out["why"] = "the calendar is not shown to be the whole work of one run (%s)" % (text(cal.get("complete_why")) or text(cal.get("why")) or "its run left no record")
        return out
    word, known = plan_publication.dividend_answer(cal.get("producer"), symbol)
    out["answer"] = word.split(":")[0]
    if today is None or word.startswith("not said"):
        out["why"] = "the record of the calendar's run does not say how its dividend requests went"
        return out
    ahead = [(day, amount, money.upper()) for day, amount, money in ((parse_date(x[0]), x[1], x[2]) for x in known) if day >= today]
    out["why"] = dividend_tab_fault(rows, known, plan_publication.dividend_tab_written(cal.get("producer")), today)
    if out["why"]:
        return out
    usable = lambda x: x[1] is not None and x[1] > 0 and x[2] == own  # noqa: E731
    left = lambda x: (x[0] - today).days  # noqa: E731
    near, before = [x for x in ahead if left(x) <= days_max], [x for x in ahead if left(x) <= offset]
    whole = lambda part: px is not None and all(usable(x) for x in part) and exact(*(x[1] for x in part)) < exact(px)  # noqa: E731
    out["days"] = [[x[0].isoformat(), x[1], x[2]] for x in ahead]
    if ahead:
        out.update(ex_date=out["days"][0][0], amount=ahead[0][1] if usable(ahead[0]) and px is not None and ahead[0][1] < px else None, currency=ahead[0][2])
    if word != "answered":
        out["failed"] = not word.startswith(plan_publication.DIVIDEND_NEVER)
        out["why"] = ("the calendar's request for its dividend gave no answer (%s)" if out["failed"] else "the calendar's provider cannot answer for its dividend (%s)") % word
        return out
    out["failed"] = False
    if not near:
        out.update(state="CLEAR", eligible=True, entry=True, why="its next dividend is on %s" % out["ex_date"] if ahead else "the calendar's provider was asked and names no dividend ahead")
        return out
    good = whole(near)
    out.update(state="DUE", eligible=good, entry=whole(before) if before else True,
               why="its next dividend is on %s%s%s" % (out["ex_date"], ", and %d more by %s" % (len(near) - 1, near[-1][0].isoformat()) if len(near) > 1 else "",
                                                       "" if good else ", and its amount is not known in %s" % (own or "the price's currency") if not all(usable(x) for x in near) else ", and it is no less than the price"))
    return out


def dividends_read(names: Sequence[Dict[str, Any]], sources: Dict[str, Dict[str, Any]], cal: Dict[str, Dict[str, Any]], k: Dict[str, Any],
                   tab: Optional[Dict[str, List[Tuple[Optional[_dt.date], Optional[float], str]]]] = None) -> Dict[str, Dict[str, Any]]:
    """1.40.0: dividend_evidence() of every name of the main list, once for the cut (tab: dividend_rows()) - and the dividends that it stands
    behind on the name's entry of `cal`: every rule and every price of the cut then reads the same ones, ALL of them ("divs": the days to
    each and its amount in the price's own currency, or None), and not the one row that the tab has room for."""
    out = {}
    for q in names:
        sym = q["symbol"]
        src = sources.get(sym) or {}
        off = listing_offset(k, sym, src.get("ccy"))
        d = dividend_evidence(sym, src.get("ccy") or "", src.get("price"), (tab or {}).get(plan_publication.security_key(sym)) or [], k.get("plan_date"),
                              max(k["exdiv_days"], k["div_tax_days"] if k.get("div_tax") else 0, off), off, k.get("calendar"))
        out[text(sym).upper()] = d
        if not d["failed"] or d["ex_date"]:
            own = text(src.get("ccy")).upper()
            divs = [(float((parse_date(day) - k["plan_date"]).days), amount if amount is not None and amount > 0 and money == own else None) for day, amount, money in d["days"]]
            cal[sym] = dict(cal.get(sym) or {"earn_days": None}, exdiv_days=divs[0][0] if divs else None, div_amount=divs[0][1] if divs else None, divs=divs)
    return out


def dividends_between(ev: Dict[str, Any], after: float, upto: float) -> List[Tuple[float, Optional[float]]]:
    """1.40.0 PURE: the dividends of a name whose ex-date is more than `after` and at most `upto` days ahead, the earliest first: (days, amount or
    None). ev: read_calendar()'s entry - with "divs" (dividends_read) every one that the calendar's run knows, else the one it shows."""
    divs = ev.get("divs")
    if divs is None:
        divs = [(ev["exdiv_days"], ev.get("div_amount"))] if ev.get("exdiv_days") is not None else []
    return [(d, a) for d, a in divs if d >= 0 and after < d <= upto]


try:                                                                # 1.15.0: the US session follows New York's clock
    from zoneinfo import ZoneInfo as _ZoneInfo  # noqa: E402
    _NEW_YORK: _dt.tzinfo = _ZoneInfo("America/New_York")
except Exception:  # noqa: BLE001 - no tz database: winter time
    _NEW_YORK = _dt.timezone(_dt.timedelta(hours=-5))
# 1.15.0 (Codex P2 on #1126): each listing's own session - (weekdays as date.weekday(), clock, open). Tadawul trades
# Sunday to Thursday from 10:00 Riyadh, the US market Monday to Friday from 09:30 New York.
_SESSIONS = {"SA": ((6, 0, 1, 2, 3), RIYADH, (10, 0)), "US": ((0, 1, 2, 3, 4), _NEW_YORK, (9, 30))}


def session_market(symbol: Any, ccy: Any = "") -> str:
    """1.15.0 (pure): 'SA' for a Tadawul listing (.SR or SAR), else 'US'."""
    return "SA" if str(symbol or "").upper().endswith(".SR") or str(ccy or "").upper() == "SAR" else "US"


def in_session(day: _dt.date, market: str = "US") -> bool:
    """1.36.0 [US-CALENDAR] (pure): the listing's market trades on `day`: the US by the exchange's calendar (us_sessions:
    its closed days are no session), Tadawul by its weekdays."""
    return us_is_session(day) if market != "SA" else day.weekday() in _SESSIONS["SA"][0]


def session_offset(plan_date: Optional[_dt.date], market: str = "US") -> int:
    """1.15.0 (pure): days from the plan day to the listing's first session on or after it - the session the plan's
    orders are for. US: 0 on a session, else the days to the next one (1.36.0: a closed day of the exchange is no
    session). Tadawul: 0 Sunday to Thursday, 2 on a Friday, 1 on a Saturday; its holidays are not modelled."""
    if plan_date is None:
        return 0
    for n in range(7):
        if in_session(plan_date + _dt.timedelta(days=n), market):
            return n
    return 0


def session_open_utc(day: _dt.date, market: str = "US") -> _dt.datetime:
    """1.15.0 (pure): when that listing's session opens on that day, in UTC (09:30 New York follows its summer time)."""
    _, tz, (h, m) = _SESSIONS.get(market, _SESSIONS["US"])
    return _dt.datetime(day.year, day.month, day.day, h, m, tzinfo=tz).astimezone(UTC)


def listing_offset(k: Dict[str, Any], symbol: Any, ccy: Any = "") -> int:
    """1.15.0: the session offset of one listing - per market from the plan day when the run gave it (k['plan_date']),
    else the one fixed k['session_offset'] (tests)."""
    if k.get("plan_date") is not None:
        return session_offset(k["plan_date"], session_market(symbol, ccy))
    return int(k.get("session_offset", 0))


def before_session(price_at: Optional[_dt.datetime], plan_date: Optional[_dt.date], offset: int,
                   market: str = "US") -> bool:
    """1.15.0 (Codex P2 on #1126, pure): the price is from before the plan's session opened, so it still carries a
    dividend that goes ex on that session. No time (or no plan day) reads as before: a cut and a quote are taken before
    the open in the normal case."""
    if price_at is None or plan_date is None:
        return True
    return price_at < session_open_utc(plan_date + _dt.timedelta(days=offset), market)


def exdiv_shift(ev: Dict[str, Any], price: Any, offset: int) -> Tuple[Optional[float], str]:
    """1.15.0 [EXDIV-SHIFT] (pure): (the dividend to take off the price, the pick's label) when the ex-dividend date
    falls between the plan day and the plan's session; (None, label) when the amount is not known; (None, '') when
    no ex-date falls there."""
    px, due = num(price), dividends_between(ev, -1, offset)                     # 1.40.0: every one that leaves the price by then
    if not due or not px or px <= 0:
        return None, ""
    amt = None if any(a is None or a <= 0 for _d, a in due) else float(exact(*(a for _d, a in due)))
    if amt is None or amt >= px:
        return None, ("[check] ex-dividend on the plan's session: the amount is not on the calendar - lower the zone "
                      "and stop by the dividend")
    return float(amt), "ex-dividend on the plan's session: levels set on %s less the %s dividend" % (fmt(px), fmt(amt))


def planned_entry(c: Dict[str, Any], ev: Dict[str, Any], quote_at: Optional[_dt.datetime], k: Dict[str, Any]) -> Dict[str, Any]:
    """1.39.0 [ENTRY-SEAL] PURE: the entry price of one name of the cut and all that it was made of - {"entry", "price": the price the plan
    read, "price_at", "amount" and "ex_days": the dividend and the days to its ex-date as the calendar had them, "offset": the days to
    the listing's session, "less": what was taken off the price, "applied", "word": the pick's label}. It is build_plan()'s own rule for a
    pick (1.15.0 [EXDIV-SHIFT]), in one place; the cut's record now keeps it for every name, a pick or one that waits."""
    price, word, less = c["price"], "", None
    off = listing_offset(k, c["symbol"], c.get("ccy"))
    if k.get("exdiv_shift"):
        less, word = exdiv_shift(ev, price, off)
        at = quote_at or k.get("cut_at")
        if word and not before_session(at, k.get("plan_date"), off, session_market(c["symbol"], c.get("ccy"))):
            less, word = None, EXDIV_AFTER_OPEN                             # the price is already ex-dividend
    return {"entry": round(price - less, 4) if less else price, "price": price, "price_at": plan_publication.stamp(quote_at) if isinstance(quote_at, _dt.datetime) and quote_at.tzinfo else None,
            "amount": ev.get("div_amount"), "ex_days": ev.get("exdiv_days"), "offset": off, "less": less or None, "applied": bool(less), "word": word}


_SHIFT_RE = re.compile(r"levels set on [0-9.,]+ less the ([0-9]+(?:\.[0-9]+)?) dividend")
EXDIV_AFTER_OPEN = ("ex-dividend on the plan's session: the price is from after the open, so it already excludes the "
                    "dividend (levels not moved)")


def pre_exdiv_amount(labels: str, quote_at: Optional[_dt.datetime], plan_date: Optional[_dt.date],
                     market: str = "US") -> Optional[float]:
    """1.15.0 [EXDIV-SHIFT] (pure): the dividend a pick's levels were lowered by, when its quote is still from before
    the listing's session opened on the session day (09:30 New York or 10:00 Riyadh) or has no time - that price still
    carries the dividend, so its status is read on the price less it. None otherwise."""
    m = _SHIFT_RE.search(labels or "")
    if not m or plan_date is None:
        return None
    if not before_session(quote_at, plan_date, session_offset(plan_date, market), market):
        return None
    return float(m.group(1))


def whole_shares(sar: float, price: float) -> int:
    """1.40.4 [WHOLE-TICKET] PURE: the whole shares that `sar` riyals buy at `price` riyals each; none at no price. The one count of the plan's
    sizing. A sum that pays for its shares exactly buys them: the machine's own division makes 2,007.00 at 1,003.50 one share."""
    return max(0, int((sar + 1e-6) // price)) if price > 0 else 0


def prior_shares(prior: Dict[str, Any], symbol: str) -> int:
    """The previous plan's whole shares of a name; 0 when it has none, or none that can be read."""
    try:
        return int(float(prior.get(symbol) or 0))
    except (TypeError, ValueError):
        return 0


def keep_size_plan(picks: Sequence[Dict[str, Any]], entries: Dict[str, float], prior: Dict[str, Any],
                   deployable: float, cap: float, min_ticket: float,
                   caps: Optional[Dict[str, float]] = None) -> Dict[str, Any]:
    """1.16.0 [KEEP-SIZE] (pure): the shares of each pick when a pick kept from the previous plan keeps that plan's
    shares. {"applies", "why", "qty": {symbol: shares}, "kept": [symbols], "wait": {symbol: (SAR left per new pick,
    what it is below)}}. A kept pick takes the cap's shares when the cap allows fewer, and waits when it allows none
    (1.40.4); the new picks share what is left, each up to the cap; a new pick under one share or under the minimum
    ticket waits (the last one first).
    1.27.0: `caps` = {symbol: its own cap} where a name's cap is under the plan's (the state rule's cut); None = `cap`
    for every name, value for value."""
    def px(p: Dict[str, Any]) -> float:
        return entries[p["symbol"]] * FX_TO_SAR[p["ccy"]]

    def own(p: Dict[str, Any]) -> float:
        return min(cap, (caps or {}).get(p["symbol"], cap))

    def shares(p: Dict[str, Any]) -> int:
        return prior_shares(prior, p["symbol"])

    out: Dict[str, Any] = {"applies": False, "why": "", "qty": {}, "kept": [], "wait": {}}
    kept = [p for p in picks if shares(p) > 0 and px(p) > 0]
    if not kept:
        out["why"] = "no pick is kept from the previous plan"
        return out
    qty = {p["symbol"]: (shares(p) if shares(p) * px(p) <= own(p) + 1e-6 else whole_shares(own(p), px(p))) for p in kept}
    # 1.40.4 [WHOLE-TICKET]: a kept pick whose cap is now under one share has no ticket: it waits, and the others are decided without it
    for p in [p for p in kept if not qty[p["symbol"]]]:
        out["wait"][p["symbol"]] = (own(p), "one share")
        kept.remove(p)
        del qty[p["symbol"]]
    used = sum(qty[p["symbol"]] * px(p) for p in kept)
    if not kept or used > deployable + 1e-6:
        out.update(why="the cash no longer covers the kept sizes" if kept else "no pick kept from the previous plan has room for one share", wait={})
        return out
    new = [p for p in picks if p["symbol"] not in qty and p["symbol"] not in out["wait"]]
    a = 0.0
    while new:
        a = min(cap, (deployable - used) / len(new))
        under = [p for p in new
                 if px(p) <= 0 or whole_shares(min(a, own(p)), px(p)) * px(p) < max(min_ticket, px(p)) - 1e-6]
        if not under:
            break
        drop = under[-1]
        out["wait"][drop["symbol"]] = (min(a, own(drop)), "the minimum ticket" if whole_shares(min(a, own(drop)), px(drop)) else "one share")
        new.remove(drop)
    for p in new:
        qty[p["symbol"]] = whole_shares(min(a, own(p)), px(p))
    out.update({"applies": True, "qty": qty, "kept": [p["symbol"] for p in kept]})
    return out


# ----------------------------------------------------------------------------- #
# The decision (pure)
# ----------------------------------------------------------------------------- #
def decide(qualified: List[Dict[str, Any]], sources: Dict[str, Dict[str, Any]], cal: Dict[str, Dict[str, Any]],
           lots: Dict[str, Any], cash_sar: float, max_per_sector: int, k: Dict[str, Any],
           prior_picks: Sequence[str] = ()) -> Dict[str, Any]:
    """Picks and pipeline from the engine's merit list. Never raises on a malformed row: it goes to the pipeline."""
    # 1.32.0 [NAV-SCOPE]: with fundable, a holding in a currency the plan does not fund is kept elsewhere - it is not
    # in the account the picks are sized from
    off_scope = (sum(v for c, v in (lots.get("mv_ccy") or {}).items() if c not in (k.get("ccy") or []))
                 if k.get("nav_scope") == "fundable" else 0.0)
    nav = max(0.0, lots.get("mv_sar", 0.0) - off_scope) + max(0.0, cash_sar)
    # 1.20.0 [LOT-AT-COST]: a holding the ledger lists and has not priced yet counts at its cost (on), or is only
    # said (observe); off reads none of the three keys. The cost takes the place of a below-zero figure the lot
    # carried: that figure leaves the total before the cost is added (Codex P2 on #1138)
    lmode = k.get("lot_at_cost", "off")
    at_cost = {s: v for s, v in (lots.get("unvalued") or {}).items() if v > 0} if lmode != "off" else {}
    if k.get("nav_scope") == "fundable":                       # 1.32.0 [NAV-SCOPE] (Codex P2 on #1211): the same scope
        at_cost = {s: v for s, v in at_cost.items()
                   if ((lots.get("ccy_by") or {}).get(s) or lot_ccy(s, "")) in (k.get("ccy") or [])}
    gone = {s: v for s, v in (lots.get("replaced") or {}).items() if s in at_cost and v < 0}
    nav_seen = nav
    nav_cost = (max(0.0, lots.get("mv_sar", 0.0) - off_scope - sum(gone.values())) + max(0.0, cash_sar)
                + sum(at_cost.values()))
    if lmode == "on":
        nav = nav_cost
    cands: List[Dict[str, Any]] = []
    pipeline: List[Dict[str, Any]] = []
    costm = k.get("cost", "off")                                                  # 1.25.0 [COST]
    cst = {"mode": costm, "limit": k.get("cost_max_pct", 0.35), "picks": 0, "over": 0, "price_low": 0, "unread": 0}
    for q in qualified:
        src = sources.get(q["symbol"]) or {}
        c = dict(q, price=src.get("price"), ccy=src.get("ccy") or "", labels=[], waiting="",
                 upside=analyst_upside(src))                                       # 1.11.0 [RANKER]
        if not c["sector"]:
            c["sector"] = src.get("sector") or ""
        ev = cal.get(q["symbol"]) or {}
        reason, label = ("", "") if q.get("selected") else engine_deferral(q.get("why", ""), k["held_h"])
        if label:
            c["labels"].append(label)
        # 1.23.0 [SEAT-WAIT]: a seat the main page has not sized yet (fast-track, sizing suspended) waits, so the plan
        # buys on the day the main page sizes it; observe says so on the name
        smode, unsized = k.get("seat_wait", "off"), seat_unsized(label)
        if smode != "off" and unsized:
            c["seat_wait"] = True
            if smode == "observe":
                c["labels"].append("[observe] seat wait: the main page has not sized this seat (%s) - would wait"
                                   % unsized)
        ed = ev.get("earn_days")
        # 1.15.0 [EXDIV-SHIFT]: an ex-date on or before the plan's session is not "before" it - the plan buys after the
        # dividend has left the price, so neither the 3-day gate nor the withholding gate holds it (its levels move)
        # 1.40.0 (P1-2 of 10c21c5a): that is said of each dividend, not of the name - 0.05 on the session took 8.00 of the next day with it.
        # What leaves the price in the days of a rule is the sum of its dividends there
        gone_by = listing_offset(k, q["symbol"], c["ccy"]) if k.get("exdiv_shift") else -1      # each listing's own session
        near = [(d, a) for d, a in dividends_between(ev, gone_by, k["exdiv_days"]) if a is not None]
        taxed = [(d, a) for d, a in dividends_between(ev, gone_by, k["div_tax_days"]) if a is not None] if k.get("div_tax") else []
        dt = dividend_tax(q["symbol"], c["ccy"], c["price"], {"exdiv_days": taxed[0][0], "div_amount": float(exact(*(a for _d, a in taxed)))}, k["div_tax_days"], k["wht"]) if taxed else None
        amt = exact(*(a for _d, a in near))
        # 1.21.0 [RE-ENTRY]: a name the account held and sold, back as a candidate once its cool-down is over
        back = (lots.get("sold") or {}).get(q["symbol"]) if k.get("reentry", "off") != "off" else None
        if back and q["symbol"] not in lots.get("held", {}) and q["symbol"] not in lots.get("recent", {}):
            res = back.get("result")
            c["reentry"] = True
            c["labels"].append("[observe] re-entry: last sold %d day(s) ago%s" % (
                back["days"], " at a loss" if res is not None and res < 0 else
                " at a gain" if res is not None and res > 0 else ""))
        # 1.22.0 [RE-ENTRY-TEST]: a name back after a loss must not have closed its last sales in a row at a loss, and
        # has to stand above the price it was last bought at. observe says it on the name; on makes the name wait.
        # The sales in a row are read first and need no price; "not read" is the price check alone (Codex P2, #1140)
        tmode, retest = k.get("reentry_test", "off"), ""
        trip = (lots.get("last_trip") or {}).get(q["symbol"]) if tmode != "off" else None
        sale = (lots.get("sold") or {}).get(q["symbol"]) if trip else None
        if (trip and sale and sale.get("result") is not None and sale["result"] < 0
                and q["symbol"] not in lots.get("held", {}) and q["symbol"] not in lots.get("recent", {})):
            paid, said = trip.get("bought"), "[observe] " if tmode == "observe" else ""
            priced = bool(c["price"] and c["price"] > 0)
            if trip.get("losses", 0) >= k.get("reentry_losses", 2):
                retest = "its last %d sale(s) in a row closed at a loss" % trip["losses"]
            elif k.get("reentry_basis", "price") == "profit":                     # 1.24.0 [PROFIT-TEST]
                now = honest_read(q["symbol"], src, k["record"], "1M") if k.get("record") else None
                c["retest_read"] = profit_reading(now, (k.get("entry_reads") or {}).get(text(q["symbol"]).upper()),       # 1.38.0: with what it was read on
                                                  c["price"] if priced else None, paid, unsized, k)
                verdict, words = c["retest_read"]["verdict"], c["retest_read"]["words"]
                if verdict == "FAIL":
                    retest = "the chance of profit is not clearly higher - " + words
                else:
                    c["retest"] = verdict
                    c["labels"].append("%sre-entry test: %s - %s" % (
                        said, "passed" if verdict == "PASS" else "not read", words))
            elif paid and priced and c["price"] <= paid:
                retest = "still at or below the price it was last bought at (%s against %s)" % (fmt(c["price"]),
                                                                                              fmt(paid))
            if retest:
                c["retest"] = "FAIL"
                c["labels"].append("%sre-entry test: not passed - %s" % (said, retest))
            elif c.get("retest"):                                                 # 1.24.0: said above
                pass
            elif paid and priced:
                c["retest"] = "PASS"
                c["labels"].append("%sre-entry test: passed - above the price it was last bought at (%s against %s)"
                                   % (said, fmt(c["price"]), fmt(paid)))
            else:
                c["retest"] = "UNREAD"
                c["labels"].append("%sre-entry test: not read - %s" % (
                    said, "no price today" if paid else "the ledger does not give the price it was last bought at"))
        # 1.38.0 [SELECTION-EVIDENCE]: with the evidence of the cut on record, a name of the main list is read against the calendar AND what
        # stands behind the calendar's word. "needed": the name came as far as the rules that read the calendar, and nothing of the engine's
        # own held it back - only then can a missing answer have changed the day
        earn = (earnings_evidence((k.get("earnings") or {}).get(text(q["symbol"]).upper()), k.get("plan_date"), k["earn_days"], k.get("calendar"),
                                  k.get("cut_at")) if k.get("evidence") and "earnings" in k and not q.get("rebound") else None)
        divd = (k.get("dividends") or {}).get(text(q["symbol"]).upper()) if not q.get("rebound") else None      # 1.40.0 [DIVIDEND-EVIDENCE]
        deferred, gate, by_div = bool(reason), False, False
        holding, sold_ago, sale_as = lots_of(lots, q["symbol"])                   # 1.40.1: by the security, however its lots spell it
        as_ = lambda name: "" if name == q["symbol"] else " (the portfolio ledger has it as %s)" % name  # noqa: E731
        if holding:
            reason = "already held" + as_(holding)
        elif sold_ago is not None:
            reason = "sold %d day(s) ago (cool-down %d days)%s" % (sold_ago, k["cooldown"], as_(sale_as))
        elif not c["price"] or c["price"] <= 0:
            reason = "no price on its source page"
        elif c["ccy"] not in k["ccy"]:
            reason = "currency %s is not fundable (%s)" % (c["ccy"] or "?", "/".join(k["ccy"]))
        elif not_us_listing(q["symbol"], c["ccy"], k):                            # 1.33.0 [US-LISTING]
            reason = not_us_listing(q["symbol"], c["ccy"], k)
        elif tmode == "on" and retest:                                            # 1.22.0: did not pass the test
            reason = "re-entry test: " + retest
        elif smode == "on" and unsized:                                           # 1.23.0: not sized yet
            reason = "main page seat not sized yet: " + unsized
        else:
            gate = True
            if ed is not None and 0 <= ed <= k["earn_days"]:
                reason = "earnings in %d day(s)" % ed
            elif earn is not None and not deferred and earn["state"] != "BLOCK" and not earn["eligible"]:      # 1.38.0: no answer, no purchase
                reason = "not ready: its next report is not known - %s" % earn["why"]
            elif near and amt * 100 >= exact(k["exdiv_pct"]) * exact(c["price"]):
                reason = "ex-dividend %.1f%% in %d day(s)%s" % (float(amt) / c["price"] * 100.0, near[0][0], " (%d dividends by day %d)" % (len(near), near[-1][0]) if len(near) > 1 else "")
            elif dt and dt["wht_pct"] > 0 and exact(dt["amount"]) * exact(dt["wht_pct"]) >= exact(k["div_tax_min"]) * exact(c["price"]):
                reason = ("ex-dividend in %d day(s): %s a share (%.1f%%); bought before it, %g%% is withheld = %.2f%% of the "
                          "price - buy after the ex-date" % (dt["days"], fmt(dt["amount"]), dt["yield_pct"], dt["wht_pct"],
                                                              dt["cost_pct"]))
            elif divd is not None and not deferred and not divd["eligible"]:      # 1.40.0: no answer, no purchase
                by_div, reason = True, "not ready: its next dividend is not known - %s" % divd["why"]
        if divd is not None:
            # what turned the name away was a dividend that the run's record does not hold: that rests on nothing either, and the name after it
            # is no answer to who should have had the seat (the automatic review of 28ebb2a5)
            held_by = gate and reason.startswith("ex-dividend ")
            loose = held_by and divd["failed"] and divd["ex_date"] is None
            c["divd"] = dict(divd, needed=by_div or loose or (gate and not reason), decided=held_by)      # decided: one of the two rules turned it away, and its seat went on
        if dt and not reason and dt["wht_pct"] > 0:
            c["labels"].append("ex-dividend in %d day(s): %g%% withholding costs %.2f%%" % (dt["days"], dt["wht_pct"],
                                                                                         dt["cost_pct"]))
        if earn is not None:
            c["earn"] = dict(earn, needed=gate and not deferred)
            if earn["state"] == "UNKNOWN" and earn["eligible"]:
                c["labels"].append("earnings UNKNOWN: %s - eligible on paper only, never for a funded purchase" % earn["why"])
        elif ed is None:
            c["labels"].append("earnings date not on the calendar")
        st = k.get("state") or {}                                                 # 1.27.0 [STATE]
        st_on = bool(st.get("applies")) and c["ccy"] in st.get("ccy", ())
        st_live = st_on and st.get("mode") == "enforce"
        if k.get("ev_mode", "off") != "off":
            c["ev"], ev_label = evidence_rule(q["symbol"], src, st["risk_max"] if st_live else k["ev_risk_max"],
                                              k["ev_upside_min"])
            c["labels"].append(ev_label)
            if st_on and not st_live and st["risk_max"] != k["ev_risk_max"]:
                alt = evidence_rule(q["symbol"], src, st["risk_max"], k["ev_upside_min"])[0]
                if alt != c["ev"]:
                    c["labels"].append("[observe] state rule: at risk limit %g the evidence rule would read %s" % (
                        st["risk_max"], alt))
            if k["ev_mode"] == "on" and c["ev"] != "PASS" and not reason:
                reason = "evidence rule not met"
        cap_mode, seen = k.get("roi_cap", "off"), cap_reading(q, src, k.get("roi_cap_pct", 34))      # 1.40.3 [CAP-BLANK]
        c["cap_read"] = seen["read"] if cap_mode != "off" else None
        if cap_mode != "off" and seen["at"]:
            words = "12-month forecast %s at the cap (%s%%+): no new money" % ("cannot be read, so it counts as" if seen["unread"] else fmt(seen["roi12"], 1) + "% is",
                                                                             fmt(k.get("roi_cap_pct", 34), 0))
            words += " (from the source page's forecast price: the main page gives no figure)" if seen["from_source"] and not seen["unread"] else ""
            if cap_mode == "on" and not reason:
                reason = words
            elif cap_mode == "observe":
                c["labels"].append("[observe] " + words)
        rg = k.get("regime") or {}                                                # 1.10.0 [REGIME]
        if rg.get("blocks") and c["ccy"] in rg.get("ccy", ()):
            if rg.get("mode") == "enforce" and not reason:
                reason = rg["words"]
            elif rg.get("mode") == "observe":
                c["labels"].append("[observe] " + rg["words"])
        elif rg.get("watch") and c["ccy"] in rg.get("ccy", ()):                  # 1.17.0 [REGIME-WATCH]: a label
            c["labels"].append("[observe] " + rg["watch_words"])
        if st_on and st.get("hold"):                                              # 1.27.0 [STATE]: the deep-fall guard
            if st_live and not reason:
                reason = st["words"]
            elif not st_live:
                c["labels"].append("[observe] state rule: " + st["words"])
        elif st_on and (st.get("size_mult", 1.0) < 1.0 or st["risk_max"] != k["ev_risk_max"]):
            c["labels"].append(("state rule: " if st_live else "[observe] state rule: ") + st["words"])
        ll = k.get("loss") or {}                                                  # 1.19.0 [LOSS-LIMIT]: the account
        if ll.get("blocks"):
            if ll.get("mode") == "on" and not reason:
                reason = ll["words"]
            elif ll.get("mode") == "observe":
                c["labels"].append("[observe] %s - would hold" % ll["words"])
        if k.get("honest", "off") != "off" and k.get("record"):                   # 1.12.0 [HONEST]: labels only
            c["honest"] = [honest_read(q["symbol"], src, k["record"], h) for h, _ in HONEST_HORIZONS]
            c["labels"].extend(honest_label(r) for r in c["honest"])
            if k["honest"] == "enforce" and not reason:                           # 1.14.0 [RECORD-RULE]
                reason = record_hold(c["honest"])
        # 1.25.0 [COST]: a share so cheap that the per-share fee alone is over the limit waits at any size
        if costm != "off" and c["ccy"] == FEE_CCY and c["price"] and c["price"] > 0:
            least = fee_share_pct(c["price"], k)
            if least > k.get("cost_max_pct", 0.35) + 1e-9:
                words = "a share at %s costs %.2f%% of a ticket of any size in round-trip commission (limit %s%%)" % (
                    fmt(c["price"]), least, fmt(k.get("cost_max_pct", 0.35)))
                cst["price_low"] += 1
                if costm == "on" and not reason:
                    reason = "cost: " + words
                elif costm == "observe":
                    c["fee_price"] = True
                    c["labels"].append("[observe] cost: %s - would wait" % words)
        if reason:
            c["waiting"] = reason
            pipeline.append(c)
        else:
            cands.append(c)
    keep = [s for s in prior_picks if s]
    # 1.18.0 [CONFIRM]: a new name waits until the plan's ledger has listed it on its market's last N sessions
    cmode, need = k.get("confirm", "off"), int(k.get("confirm_n", 2) or 2)
    conf = {"mode": cmode, "need": need, "short": 0, "of": 0}
    if cmode != "off":
        was_pick = {text(s).upper() for s in keep}
        still: List[Dict[str, Any]] = []
        for c in cands:
            if c["symbol"].upper() in was_pick:                 # the previous plan's pick was through the rule
                still.append(c)
                continue
            have, seen = confirm_read(c["symbol"], c["ccy"], k.get("confirm_history"), k.get("plan_date"), need)
            conf["of"] += 1
            if have >= need:
                still.append(c)
                continue
            conf["short"] += 1
            words = "confirmation: qualified on %d of the last %d market session(s)%s" % (
                have, need, "" if seen >= need else " (the plan's ledger holds %d)" % seen)
            if cmode == "on":
                c["waiting"] = "awaiting " + words
                pipeline.append(c)
            else:
                c["unconfirmed"] = words
                c["labels"].append("[observe] %s - would wait" % words)
                still.append(c)
        cands = still
    # 1.18.0 [GROUP-CAP]: the holdings' value by economic group, as a share of the account (holdings and cash,
    # the basis of the page's position and sector caps); a group at the limit takes no new name
    gmode, gmax = k.get("group_cap", "off"), float(k.get("group_max", 30.0) or 30.0)
    grp = {"mode": gmode, "over": 0}
    gmv: Dict[str, float] = {}
    gwait: List[Dict[str, Any]] = []
    if gmode != "off":
        gmap = k.get("group_map") or {}
        mv_held = dict(lots.get("mv_by") or {})
        if lmode == "on":                                           # 1.20.0: the unpriced holding is in its group
            for sym, cost_one in at_cost.items():
                mv_held[sym] = mv_held.get(sym, 0.0) - gone.get(sym, 0.0) + cost_one
        for sym, mv_one in mv_held.items():
            hsrc = sources.get(sym) or {}
            g = econ_group(sym, hsrc.get("sector"), hsrc.get("industry"), hsrc.get("name"), gmap)
            if g:
                gmv[g] = gmv.get(g, 0.0) + max(0.0, mv_one)
        still = []
        for c in cands:
            csrc = sources.get(c["symbol"]) or {}
            c["group"] = econ_group(c["symbol"], c.get("sector"), csrc.get("industry"),
                                    "%s %s" % (text(c.get("name")), text(csrc.get("name"))), gmap)
            share = gmv.get(c["group"], 0.0) / nav * 100.0 if c["group"] and nav > 0 else 0.0
            if c["group"] and share >= gmax:
                grp["over"] += 1
                words = "group limit: %s is %.1f%% of the account (limit %.0f%%)" % (c["group"], share, gmax)
                if gmode == "on":
                    c["waiting"] = words
                    pipeline.append(c)
                    continue
                c["group_over"] = words
                c["labels"].append("[observe] %s - would wait" % words)
            still.append(c)
        cands = still
    # 1.18.0 [READY] on: a name with no target of any kind is not bought
    rmode_ready = k.get("ready", "off")
    if rmode_ready == "on":
        still = []
        for c in cands:
            if (c.get("roi12") or 0.0) > 0 or (c.get("upside") or 0.0) > 0:
                still.append(c)
            else:
                c["waiting"] = "not ready: no 12-month forecast and no analyst target above the price"
                pipeline.append(c)
        cands = still
    smode, s_in, s_out = k.get("stable", "off"), k.get("stable_enter", 72.0), k.get("stable_exit", 67.0)

    def kept(c: Dict[str, Any]) -> bool:
        """A previous pick keeps its place while its rank holds and (1.5.0) its score is at or above the exit level."""
        return (c["symbol"] in keep and c["rank"] <= k["keep_rank"]
                and (smode == "off" or c.get("score") is None or c["score"] >= s_out))

    def low(c: Dict[str, Any]) -> bool:
        """1.5.0 [TWO-LEVEL]: a new name enters at s_in; a kept pick stays down to s_out. Measured 1 Sep-11 Nov
        outside Tadawul: the label held the next day 91.0% of the time under this rule against 79.4%."""
        return smode != "off" and not kept(c) and c.get("score") is not None and c["score"] < s_in

    def scored(c: Dict[str, Any]) -> bool:
        """1.38.0 [SELECTION-EVIDENCE]: the name carries a score that the two levels can be read on."""
        return c["score_ok"] if "score_ok" in c else valid_score(c.get("score"))

    if smode == "strict":
        for c in [c for c in cands if not scored(c)]:                            # a new name and a kept pick alike
            c["waiting"] = "not ready: no valid score on the main page - the entry level %s cannot be read on it (a pick stays down to %s)" % (
                fmt(s_in, 0), fmt(s_out, 0))                                       # "not ready": the action plan classes it with a missing score
            pipeline.append(c)
        cands = [c for c in cands if scored(c)]
        for c in [c for c in cands if low(c)]:
            c["waiting"] = "score %s is under the entry level %s (a pick stays down to %s)" % (
                fmt(c["score"], 1), fmt(s_in, 0), fmt(s_out, 0))
            pipeline.append(c)
        cands = [c for c in cands if not low(c)]
    rmode, rccy = k.get("ranker", "engine"), k.get("ranker_ccy") or ["USD"]       # 1.11.0 [RANKER]
    order = upside_order(cands, rccy) if rmode != "engine" else []
    upos = {id(c): i + 1 for i, c in enumerate(order)}

    hmode = k.get("honest", "off") if k.get("record") else "off"

    def band(c: Dict[str, Any]) -> int:
        """1.14.0 [RECORD-RULE]: enforce puts the highest third of promises first; any other mode orders nothing."""
        return band_rank(c.get("honest") or ()) if hmode == "enforce" else 0

    def by_upside(c: Dict[str, Any]) -> Tuple[int, int, int, int]:
        """1.11.0 [RANKER]: the upside switch's order - a kept pick first, a name under the entry level last."""
        return (0 if kept(c) else 1, 1 if low(c) else 0, band(c), upos[id(c)])

    if rmode == "upside":
        cands.sort(key=by_upside)
    else:
        cands.sort(key=lambda c: (0 if kept(c) else 1, 1 if low(c) else 0, band(c), c["rank"]))
    if rmode == "observe":
        for c in cands:
            if c.get("ccy") not in rccy:
                c["labels"].append("[observe] no upside order (priced in %s)" % (c.get("ccy") or "?"))
            elif c.get("upside") is None:
                c["labels"].append("[observe] no analyst upside (no target price on its source page)")
            else:
                c["labels"].append("[observe] analyst upside %+.0f%% - upside order %d of %d" % (
                    c["upside"], upos[id(c)], len(order)))
    held_max = int(k.get("sector_held_max", 0) or 0)                              # 1.10.0 [SECTOR-HELD]
    held_sec: Dict[str, int] = {}
    if held_max > 0:
        # 1.40.1 (P1-2 of ChatGPT's review of f24b1f11): a holding is counted in the sector of its SECURITY, however its lot spells it, and once.
        # Where the source rows of one security name different sectors, no order of the rows decides which one is so: the holding is counted
        # once in each of them (P1-2 of its review of ad15fd36: "withhold any purchase whose eligibility depends on resolving that
        # disagreement in its favor"). A row without a sector says nothing, and two spellings of one sector are one (sector_key: 1.10.1)
        said: Dict[str, set] = {}
        for sym, src_ in sources.items():
            hs = sector_key(text(src_.get("sector")))
            if hs:
                said.setdefault(plan_publication.security_key(sym), set()).add(hs)
        for own in sorted({plan_publication.security_key(sym) for sym in lots.get("held", {})}):
            for hs in sorted(said.get(own, ())):
                held_sec[hs] = held_sec.get(hs, 0) + 1
    deployable = max(0.0, cash_sar - k["floor_pct"] / 100.0 * nav)
    cap = min(k["weight_pct"] / 100.0 * nav, k["risk_pct"] / 100.0 * nav / (k["stop_pct"] / 100.0))
    max_picks = k["picks"]
    stop_by = (k.get("stop_by") or {}) if k.get("stop_match") == "on" else {}       # 1.28.0 [STOP-MATCH]

    def stop_pct_of(p: Dict[str, Any]) -> float:
        """The pick's first-stop distance in %: the Exit Plan's for it on the ticket's entry (1.28.0), else
        TFB_PLAN_STOP_PCT."""
        sb = stop_by.get(p.get("symbol"))
        if not sb:
            return float(k["stop_pct"])
        if "init" not in sb:                                                    # a bare distance (no ATR)
            return float(sb.get("pct") or k["stop_pct"])
        return stop_pct_at(sb, entry_of(p)[0])

    def base_cap(p: Dict[str, Any]) -> float:
        """The size at which the pick's own stop loses TFB_PLAN_RISK_PCT_NAV % of the account, under the weight cap."""
        if p.get("symbol") not in stop_by:
            return cap
        return min(k["weight_pct"] / 100.0 * nav, k["risk_pct"] / 100.0 * nav / (stop_pct_of(p) / 100.0))
    # 1.27.0 [STATE]: a falling shock cuts the size and the count of the names priced in the state rule's currencies
    # only - the US market's state does not size a name of another market (Codex P2 on #1199)
    stt = k.get("state") or {}
    st_cut = bool(stt.get("applies")) and stt.get("mode") == "enforce" and stt.get("size_mult", 1.0) < 1.0
    st_ccy = tuple(stt.get("ccy", ())) if st_cut else ()
    st_picks = min(max_picks, stt.get("picks") or max_picks) if st_cut else max_picks

    def cap_of(p: Dict[str, Any]) -> float:
        """The most one name may take, in SAR: the cap, cut by the state rule for a name in its currencies."""
        return base_cap(p) * stt["size_mult"] if p.get("ccy") in st_ccy else base_cap(p)

    def amt(p: Dict[str, Any], a: float) -> float:
        """What `p` takes of an equal share `a`: never over its own cap."""
        return min(a, cap_of(p))

    def entry_of(p: Dict[str, Any]) -> Tuple[float, str]:
        """(the entry price, the ex-dividend label or '') of one name; it changes nothing."""
        said = planned_entry(p, cal.get(p["symbol"]) or {}, (sources.get(p["symbol"]) or {}).get("quote_at"), k)      # 1.39.0: the one rule, 1.15.0's own
        return said["entry"], said["word"]

    def shares_at(p: Dict[str, Any], a: float, source: bool = False) -> Tuple[int, float]:
        """1.25.0 [COST] PURE: (the whole shares `a` SAR buys of p at its entry price, that price) - settle's sizing.
        1.40.4: `source` = at the price of the source page instead, by which the observed arm is recorded."""
        e = p["price"] if source else entry_of(p)[0]
        return (whole_shares(a, e * FX_TO_SAR[p["ccy"]]) if e and e > 0 else 0), e

    def whole(p: Dict[str, Any], a: float, source: bool = False) -> float:
        """What `a` SAR buys of p in whole shares, in SAR - at the entry that is published (1.40.4 [WHOLE-TICKET])."""
        n, e = shares_at(p, a, source)
        return n * e * FX_TO_SAR[p["ccy"]] if n else 0.0

    ksm = k.get("keep_size", "off")

    def choose(names: Sequence[Dict[str, Any]], fee: Optional[bool] = None, source: bool = False
               ) -> Tuple[List[Dict[str, Any]], List[Tuple[Dict[str, Any], Tuple]], float, List[Dict[str, Any]]]:
        """1.13.0 [ARMS] PURE (changes no candidate): the names bought from `names` in their order - the picks count,
        the day's sector cap, the sector limit with holdings, then the cash - with (the picks, the names left out
        and why, SAR per pick, the names that passed the sector checks before the cash). One rule for the plan's
        order and for the upside arm's, so the two differ by the order alone (audit of 28 Nov 2026, finding 04).
        `source`: every ticket is counted at the source page's price (shares_at)."""
        fee = (costm == "on") if fee is None else fee                           # 1.25.0 [COST]
        chosen: List[Dict[str, Any]] = []
        left: List[Tuple[Dict[str, Any], Tuple]] = []
        # 1.31.0 [REBOUND]: the second pass starts from the sectors the first pass's picks took that day
        per: Dict[str, int] = dict(k.get("sector_day_used") or {})
        n_cut = 0                                                               # 1.27.0: the names the state rule cut
        for c in names:
            shown = c["sector"] or "?"
            sec = sector_key(c["sector"]) or "?"                                    # 1.10.1: counted under GICS
            if len(chosen) >= max_picks or (c.get("ccy") in st_ccy and n_cut >= st_picks):
                left.append((c, ("next",)))
            elif per.get(sec, 0) >= max(1, max_per_sector):
                left.append((c, ("sector", shown, per[sec])))
            elif held_max > 0 and held_sec.get(sec, 0) + per.get(sec, 0) >= held_max:
                left.append((c, ("held", shown, held_sec.get(sec, 0), per.get(sec, 0))))
            else:
                per[sec] = per.get(sec, 0) + 1
                chosen.append(c)
                n_cut += 1 if c.get("ccy") in st_ccy else 0
        first = list(chosen)
        # 1.40.4 [WHOLE-TICKET]: where a kept pick keeps its shares, one whose own limit is now under one share takes no part in the split: it can
        # have no ticket at any split, and counted in it, it made the split too small for a pick that then waited in its place
        for p in [p for p in chosen if ksm == "on" and prior_shares(k.get("prior_sizes") or {}, p["symbol"]) > 0
                  and whole(p, cap_of(p), source) <= 0]:
            left.append((p, ("limit", cap_of(p))))
            chosen.remove(p)
        while chosen:
            a = min(max(cap_of(p) for p in chosen), deployable / len(chosen))
            # the ticket that is published is whole shares, so the minimum is tested on that amount
            under = [p for p in chosen if whole(p, amt(p, a), source) <= 0 or whole(p, amt(p, a), source) < k["min_ticket"] - 1e-6]
            if a < k["min_ticket"] - 1e-6:
                drop, what = chosen[-1], "the minimum ticket"
            elif under:
                drop = under[-1]
                what = "one share" if whole(drop, amt(drop, a), source) <= 0 else "the minimum ticket in whole shares"
            else:
                # 1.25.0 [COST]: the ticket's round-trip commission is tested as the minimum ticket is, on the shares
                # the plan would publish at the entry price; the lowest-placed pick over the limit gives way
                dear = [p for p in chosen if fee_over(*shares_at(p, amt(p, a), source), p["ccy"], k)] if fee else []
                if not dear:
                    break
                drop = dear[-1]
                n, e = shares_at(drop, amt(drop, a), source)
                left.append((drop, ("fee", round_trip_fee(n, e, k)[1], n)))
                chosen.remove(drop)
                continue
            left.append((drop, ("cash", amt(drop, a), what)))
            chosen.remove(drop)
        return chosen, left, (min(max(cap_of(p) for p in chosen), deployable / len(chosen)) if chosen else 0.0), first

    def kept_words(sar: float) -> str:
        return "cash: kept from the previous plan, but its size limit of %s SAR is below one share" % "{:,.0f}".format(sar)

    def why_not(c: Dict[str, Any], why: Tuple) -> str:
        if why[0] == "next":
            return ("next in line (upside order %d; engine rank %d)" % (upos[id(c)], c["rank"])
                    if rmode == "upside" else "next in line (rank %d)" % c["rank"])
        if why[0] == "sector":
            return "sector cap (%s already has %d)" % (why[1], why[2])
        if why[0] == "held":
            return "sector limit with holdings (%s: %d held + %d picked; the limit is %d)" % (
                why[1], why[2], why[3], held_max)
        if why[0] == "limit":                                                   # 1.40.4 [WHOLE-TICKET]
            return kept_words(why[1])
        if why[0] == "fee":                                                     # 1.25.0 [COST]
            return "cost: the round-trip commission would be %.2f%% of a %d-share ticket (limit %s%%)" % (
                why[1], why[2], fmt(k.get("cost_max_pct", 0.35)))
        return "cash: %s SAR per pick is below %s" % ("{:,.0f}".format(why[1]), why[2])

    # 1.13.0 [ARMS]: observe runs the upside order through the plan's own checks (kept and entry-level priorities
    # included - Codex P2 on #1112) and records what it would buy, so the two arms can be paid for alike
    arm: List[Dict[str, Any]] = []
    if rmode == "observe":
        plain = costm != "on"                       # 1.40.4: chosen and counted at the price at which it is recorded, or it holds a ticket that no test saw
        b_picks, _left, b_alloc, _first = choose(sorted(cands, key=by_upside), source=plain)
        for c in b_picks:
            # 1.25.0 [COST] (Codex P2 on #1146): with the commission test on, the arm records the ticket that test
            # read - the shares at the entry price - so it holds no ticket the test would have refused (an
            # ex-dividend entry buys more shares than the source price does). Off and observe record as 1.13.0 did.
            qty, at = shares_at(c, amt(c, b_alloc), plain)
            arm.append({"symbol": c["symbol"], "qty": qty, "entry": at})
            c["labels"].append("[observe] upside arm: %d share(s) at %s (the plan's cash, sector and holdings "
                               "checks)" % (qty, fmt(at)))

    def settle(names: Sequence[Dict[str, Any]], fee: Optional[bool] = None) -> Tuple:
        """1.18.0 PURE (writes no label, changes no candidate): the selection of `names`, each name's entry, the
        equal-split sizes, the keep-size plan (1.16.0: sized over every name that passed the checks before the cash,
        Codex P2 on #1129), and `final` - the (name, quantity) pairs the plan will publish, which are the keep-size
        ones when that rule is on and applies."""
        fee = (costm == "on") if fee is None else fee                           # 1.25.0 [COST]
        picks_, left_, alloc_, first_ = choose(names, fee)
        priced_ = {c["symbol"]: entry_of(c) for c in first_}
        entries_: Dict[str, float] = {s: e for s, (e, _) in priced_.items()}
        sized_ = {p["symbol"]: shares_at(p, amt(p, alloc_))[0] for p in picks_}
        ks_ = (keep_size_plan(first_, entries_, k.get("prior_sizes") or {}, deployable, cap, k["min_ticket"],
                              {c["symbol"]: cap_of(c) for c in first_} if (st_cut or stop_by) else None)
               if ksm in ("observe", "on") else None)
        if fee and ks_ and ks_["applies"] and any(                              # 1.25.0 [COST]: a kept or new size
                fee_over(ks_["qty"][c["symbol"]], entries_[c["symbol"]], c["ccy"], k)
                for c in first_ if c["symbol"] in ks_["qty"]):
            ks_ = dict(ks_, applies=False, why="a size it keeps is over the commission limit")
        if ks_ and ks_["applies"] and ksm == "on":
            final_ = [(c, ks_["qty"][c["symbol"]]) for c in first_ if c["symbol"] in ks_["qty"]]
        else:
            final_ = [(p, sized_[p["symbol"]]) for p in picks_]
        return picks_, left_, alloc_, first_, priced_, entries_, sized_, ks_, final_

    def group_breach(final_: Sequence[Tuple[Dict[str, Any], int]], entries_: Dict[str, float]
                     ) -> Optional[Tuple[Dict[str, Any], float]]:
        """PURE (1.18.0's test, a function since 1.25.0): the lowest-placed pick whose buy, at the quantity the plan
        publishes, carries its group over the limit - with the share - or None."""
        cost = {id(p): q * entries_[p["symbol"]] * FX_TO_SAR[p["ccy"]] for p, q in final_}
        over = None
        for p, _q in final_:
            g = p.get("group")
            if not g or p.get("group_over") or nav <= 0:
                continue
            share = (gmv.get(g, 0.0) + sum(cost[id(x)] for x, _ in final_ if x.get("group") == g)) / nav * 100.0
            if share > gmax:
                over = (p, share)                                   # the lowest-placed pick of the group gives way
        return over

    cands0 = list(cands)            # 1.25.0 [COST]: the candidates before the group cap takes any out (the preview's)
    picks, left, alloc, first, priced, entries, sized, ks, final = settle(cands)
    if gmode != "off":              # 1.18.0 [GROUP-CAP]: the buy itself counts, at the quantity the plan publishes
        while True:                 # (a kept pick's own size included - Codex P2 on #1134)
            over = group_breach(final, entries)
            if over is None:
                break
            p, share = over
            grp["over"] += 1
            words = "group cap: %s would be %.1f%% of the account with this buy (limit %.0f%%)" % (
                p["group"], share, gmax)
            if gmode == "on":
                p["waiting"] = words
                gwait.append(p)
                cands = [c for c in cands if c is not p]            # the next name takes its place, sized anew
                picks, left, alloc, first, priced, entries, sized, ks, final = settle(cands)
            else:
                p["group_over"] = words
                p["labels"].append("[observe] %s - would wait" % words)
    # 1.25.0 [COST] observe: what on would do, through the plan's own split (settle is pure) - a share under the
    # per-share floor left out, the picks over the limit giving way, and, with the group cap on, its test run anew on
    # what is left (a name it holds today can come back once a cheaper share of its group is out). Said on each name
    # whose place or size would change
    if costm == "observe":
        pc = [c for c in cands0 if not c.get("fee_price")]
        prev = settle(pc, True)
        gheld: Dict[str, float] = {}
        while gmode == "on":
            br = group_breach(prev[8], prev[5])
            if br is None:
                break
            gheld[br[0]["symbol"]] = br[1]
            pc = [c for c in pc if c is not br[0]]
            prev = settle(pc, True)
        would = {c["symbol"]: q for c, q in prev[8]}
        today = {c["symbol"]: q for c, q in final}
        gave = {c["symbol"]: why for c, why in prev[1]}
        lim = fmt(k.get("cost_max_pct", 0.35))
        for c, q in final:
            sym = c["symbol"]
            if sym in would and would[sym] != q:
                c["labels"].append("[observe] cost: would be %d share(s) (today's split: %d) once the picks over the "
                                   "commission limit give way" % (would[sym], q))
            elif sym not in would:
                cst["over"] += 1
                why = gave.get(sym)
                if c.get("fee_price"):
                    continue                                        # said on the name already
                c["labels"].append("[observe] cost: would wait - %s" % (
                    "the round-trip commission would be %.2f%% of a %d-share ticket (limit %s%%)" % (why[1], why[2], lim)
                    if why and why[0] == "fee" else
                    "with the picks over the commission limit out, its larger ticket would carry %s to %.1f%% of the "
                    "account (group cap %.0f%%)" % (c.get("group"), gheld[sym], gmax) if sym in gheld else
                    why_not(c, why) if why else "the split under the limit leaves it out"))
        for c, q in prev[8]:
            if c["symbol"] not in today:
                c["labels"].append("[observe] cost: would be bought, %d share(s), in place of a pick over the "
                                   "commission limit" % q)
    for c in first:
        if rmode == "upside" and c.get("ccy") in rccy and c.get("upside") is not None:
            c["labels"].append("ranked by analyst upside %+.0f%% (engine rank %d)" % (c["upside"], c["rank"]))
        if kept(c):
            c["labels"].append("kept from the previous plan")
        elif low(c):
            c["labels"].append("score %s is under the entry level %s" % (fmt(c["score"], 1), fmt(s_in, 0)))
    # priced, entries, sized and the keep-size plan (ks) are settle()'s, read above (1.18.0)
    keep_info = {"mode": ksm, "applies": bool(ks and ks["applies"]), "why": (ks or {}).get("why", ""),
                 "kept": len((ks or {}).get("kept") or []), "changed": 0, "wait": len((ks or {}).get("wait") or {})}
    if ks and ks["applies"]:
        split = {p["symbol"] for p in picks}

        def wait_words(sym: str) -> str:
            left_sar, what = ks["wait"][sym]
            if prior_shares(k.get("prior_sizes") or {}, sym) > 0:                    # 1.40.4: a kept pick, whose own limit left it no share
                return kept_words(left_sar)
            return "cash: the kept picks hold their size; %s SAR is left for a new pick, below %s" % (
                "{:,.0f}".format(left_sar), what)

        keep_info["changed"] = sum(1 for c in first if (c["symbol"] in ks["qty"]) != (c["symbol"] in split)
                                   or (c["symbol"] in split and ks["qty"].get(c["symbol"]) != sized[c["symbol"]]))
        if ksm == "on":
            for c in first:
                if c["symbol"] in ks["kept"] and (c["symbol"] not in split or ks["qty"][c["symbol"]] != sized[c["symbol"]]):
                    c["labels"].append("kept at the previous plan's %d share(s)" % ks["qty"][c["symbol"]])
            picks = [c for c in first if c["symbol"] in ks["qty"]]
            sized = dict(ks["qty"])
            # a name the equal split left out for cash is now sized or waits for the kept picks; other reasons stay
            left = [(c, why) for c, why in left if why[0] not in ("cash", "fee", "limit")] + [
                (c, ("keep", wait_words(c["symbol"]))) for c in first if c["symbol"] in ks["wait"]]
        else:
            for c in first:
                sym = c["symbol"]
                if sym in ks["wait"] and sym in split:
                    c["labels"].append("[observe] keep-size: would wait (%s)" % wait_words(sym))
                elif sym in ks["qty"] and sym not in split:
                    c["labels"].append("[observe] keep-size: would be bought, %d share(s) %s (today's split leaves it "
                                       "out)" % (ks["qty"][sym], "as the previous plan sized it" if sym in ks["kept"]
                                                 else "from the cash the kept picks leave"))
                elif sym in ks["qty"] and ks["qty"][sym] != sized[sym]:
                    c["labels"].append("[observe] keep-size: %d share(s) %s (today's split: %d)" % (
                        ks["qty"][sym], "as the previous plan sized it" if sym in ks["kept"] else
                        "from the cash the kept picks leave", sized[sym]))
    if costm == "on":                                               # 1.25.0 [COST]: the names the limit left out
        cst["over"] = sum(1 for _c, why in left if why[0] == "fee")
    for c, why in left:
        c["waiting"] = why[1] if why[0] == "keep" else why_not(c, why)
        pipeline.append(c)
    pipeline.extend(gwait)                                          # 1.18.0 [GROUP-CAP] on
    for p in picks:
        if priced[p["symbol"]][1]:
            p["labels"].append(priced[p["symbol"]][1])
    for p in picks:
        fx = FX_TO_SAR[p["ccy"]]
        entry = entries[p["symbol"]]
        qty = sized[p["symbol"]]
        stop = round(entry * (1 - stop_pct_of(p) / 100.0), 4)                  # 1.28.0: the Exit Plan's stop
        if p["symbol"] in stop_by:
            sb = stop_by[p["symbol"]]
            p["labels"].append("stop %s%% under the entry: %s" % (
                fmt(stop_pct_of(p), 1), ("the Exit Plan's first stop from its ATR%s" % (" (wide: the US market is calm or "
                                                                                   "rising)" if sb["wide"] else ""))
                if sb["read"] else "the top of the Exit Plan's band (its daily bars were not read)"))
        roi = (p.get("roi12") or 0.0) / 100.0
        if roi <= 0:
            p["labels"].append("no 12-month target")
            up = (p.get("upside") or 0.0) / 100.0                  # 1.18.0 [READY]: the analyst target stands in
            if up > 0 and rmode_ready == "on":
                roi = up
                p["labels"].append("targets from the analyst target (+%.0f%%)" % (up * 100.0))
            elif up > 0 and rmode_ready == "observe":
                p["labels"].append("[observe] target: the analyst target (+%.0f%%) would set TP1 and TP2" % (up * 100.0))
        if costm != "off":                                         # 1.25.0 [COST]: said on every pick
            said_c = "[observe] " if costm == "observe" else ""
            if p["ccy"] == FEE_CCY and qty > 0 and entry and entry > 0:
                cst["picks"] += 1
                p["labels"].append("%sround-trip commission %.2f%% of the ticket (limit %s%%)" % (
                    said_c, round_trip_fee(qty, entry, k)[1], fmt(k.get("cost_max_pct", 0.35))))
            else:
                cst["unread"] += 1
                p["labels"].append("%scost: not read - no fee model for %s" % (said_c, p["ccy"] or "?"))
        p.update({"entry": entry, "zone_low": round(entry * 0.97, 4), "zone_high": round(entry * 1.01, 4),
                  "qty": qty, "alloc_sar": round(qty * entry * fx, 2), "stop": stop,
                  "tp1": round(entry * (1 + roi / 2.0), 4) if roi > 0 else None,
                  "tp2": round(entry * (1 + roi), 4) if roi > 0 else None,
                  "risk_sar": round(qty * (entry - stop) * fx, 2)})
    floor = k["floor_pct"] / 100.0
    lac = {"mode": lmode, "lots": len(at_cost), "unpriced": int(lots.get("unpriced", 0) or 0) if lmode != "off" else 0,
           "nav_seen": nav_seen, "nav_cost": nav_cost, "spend_seen": max(0.0, cash_sar - floor * nav_seen),
           "spend_cost": max(0.0, cash_sar - floor * nav_cost)}
    for p in picks:                                                 # 1.20.0 [LOT-AT-COST]: said on every pick;
        if lac["lots"] and lmode == "on":                           # off counts nothing, so it says nothing
            p["labels"].append("account value: %d holding(s) with no market value at the cut counted at cost"
                               % lac["lots"])
        elif lac["lots"]:
            p["labels"].append("[observe] account value: %d holding(s) had no market value at the cut; at cost the "
                               "account is %s SAR, not %s, and the cash to spend %s SAR, not %s - this size may be "
                               "too large" % (lac["lots"], "{:,.0f}".format(nav_cost), "{:,.0f}".format(nav_seen),
                                              "{:,.0f}".format(lac["spend_cost"]), "{:,.0f}".format(lac["spend_seen"])))
        if lac["unpriced"]:
            p["labels"].append("account value: %d holding(s) could not be valued (no market value, and no shares, "
                               "price or rate to cost them) - the account value may be understated" % lac["unpriced"])
    # 1.21.0 [CHOICE]: how many names the picks were chosen from. "Could be bought" = the picks and the names left
    # only for their place in line or for cash; the sector checks, like every earlier gate, are another rule.
    # choose() says "next in line" before it reads a sector, so such a name is counted only when the sector limit
    # with holdings would let it in had it stood first (Codex P2 on #1139); the day's own sector cap counts picks
    # alone, so a name standing first always passes it
    def first_in_line(c: Dict[str, Any]) -> bool:
        return not (held_max > 0 and held_sec.get(sector_key(c["sector"]) or "?", 0) >= held_max)

    waits = [text(c.get("waiting")) for c in pipeline]
    ch = {"mode": k.get("choice", "off"), "qualified": len(qualified), "picked": len(picks),
          "could": len(picks) + sum(1 for c, why in left
                                    if why[0] in ("cash", "keep") or (why[0] == "next" and first_in_line(c))),
          "held": sum(1 for w in waits if w.startswith("already held")),
          "cooldown": sum(1 for w in waits if w.startswith("sold ")),
          "currency": sum(1 for w in waits if w.startswith("currency "))}
    ch["other"] = max(0, ch["qualified"] - ch["could"] - ch["held"] - ch["cooldown"] - ch["currency"])
    if ch["mode"] != "off":
        for p in picks:
            p["labels"].append(
                "[observe] choice: %d of %d qualified name(s) could be bought today (%d already held, %d sold inside "
                "the cool-down, %d in a currency the account does not fund, %d held by another rule)%s" % (
                    ch["could"], ch["qualified"], ch["held"], ch["cooldown"], ch["currency"], ch["other"],
                    " - no other name to choose from" if ch["could"] == ch["picked"] else ""))
    ren = {"mode": k.get("reentry", "off"), "picks": sum(1 for p in picks if p.get("reentry")),
           "names": sum(1 for c in picks + pipeline if c.get("reentry"))}
    tested = [c.get("retest") for c in picks + pipeline if c.get("retest")]       # 1.22.0 [RE-ENTRY-TEST]
    rtest = {"mode": k.get("reentry_test", "off"), "names": len(tested), "passed": tested.count("PASS"),
             "failed": tested.count("FAIL"), "unread": tested.count("UNREAD"),
             "picks_failed": sum(1 for p in picks if p.get("retest") == "FAIL")}
    if k.get("reentry_basis", "price") == "profit":                                # 1.24.0: price keeps 1.23.0's keys
        rtest["basis"] = "profit"
    swt = {"mode": k.get("seat_wait", "off"),                                       # 1.23.0 [SEAT-WAIT]
           "names": sum(1 for c in picks + pipeline if c.get("seat_wait")),
           "picks": sum(1 for p in picks if p.get("seat_wait"))}
    rdy = {"mode": rmode_ready, "picks": len(picks), "not_ready": 0}
    if rmode_ready != "off":                                        # 1.18.0 [READY]: one closing line per pick
        for p in picks:
            why_not_ready = ready_read(p)
            rdy["not_ready"] += 1 if why_not_ready else 0
            p["labels"].append(("%sreadiness: NOT READY - %s" % ("[observe] " if rmode_ready == "observe" else "",
                                                                 "; ".join(why_not_ready))) if why_not_ready
                               else "%sreadiness: READY" % ("[observe] " if rmode_ready == "observe" else ""))
    pipeline.sort(key=lambda c: c["rank"])
    ranker = {"mode": rmode, "candidates": len(cands),
              "with_upside": sum(1 for c in cands if c.get("ccy") in rccy and c.get("upside") is not None),
              "alt": [a["symbol"] for a in arm], "arm": arm}
    return {"picks": picks, "pipeline": pipeline, "nav": nav, "cash": cash_sar, "deployable": deployable,
            "per_pick": alloc, "ranker": ranker, "keep_size": keep_info,
            "confirm": conf, "group_cap": grp, "ready": rdy, "lot_at_cost": lac, "choice": ch, "reentry": ren,
            "reentry_test": rtest, "seat_wait": swt, "cost": cst}


# 1.31.0 [REBOUND] ----------------------------------------------------------------
_REBOUND_CUT_RE = re.compile(r"\bCut (\d{4}-\d{2}-\d{2})\b")


def read_rebound(values: Sequence[Sequence[Any]]) -> Dict[str, Any]:
    """PURE (1.31.0). The Rebound_Watch page as {"cut": the day the list was cut or None, "rows": [{"list", "symbol",
    "name", "sector", "high52", "engine", "earn", "earn_last"}] in the list's order}. "earn" is the next earnings
    date; "earn_last" the last report's, when the cell reads 'reported YYYY-MM-DD' (rebound_watch 1.1.0). A page
    with no list reads as no row."""
    rows = [list(r) for r in values]
    cut = cut_at = None
    for r in rows[:4]:
        m = _REBOUND_CUT_RE.search(text(cell(r, 0)))
        if m:
            cut = parse_date(m.group(1))
            t = re.match(r" ([01]\d|2[0-3]):([0-5]\d) Riyadh", text(cell(r, 0))[m.end():])
            if cut is not None and t:                               # 1.36.1: to the minute, as the page gives it
                cut_at = _dt.datetime(cut.year, cut.month, cut.day, int(t.group(1)), int(t.group(2)), tzinfo=RIYADH)
            break
    hdr = next((i for i, r in enumerate(rows) if text(cell(r, 0)) == "List" and "Symbol" in [text(c) for c in r]), None)
    out: List[Dict[str, Any]] = []
    if hdr is None:
        return {"cut": cut, "rows": out}
    col = {text(c): i for i, c in enumerate(rows[hdr]) if text(c)}
    for r in rows[hdr + 1:]:
        place, sym = num(cell(r, col.get("List"))), text(cell(r, col.get("Symbol"))).upper()
        if place is None or not sym or " " in sym:
            break
        earn = text(cell(r, col.get("Next earnings")))
        reported = earn.lower().startswith("reported ")
        out.append({"list": int(place), "symbol": sym, "name": text(cell(r, col.get("Name"))),
                    "sector": text(cell(r, col.get("Sector"))), "high52": whole_number(cell(r, col.get("52W high"))),
                    "engine": text(cell(r, col.get("Engine says"))), "cut_at": cut_at,
                    "earn": None if reported else parse_date(cell(r, col.get("Next earnings"))),
                    "earn_last": parse_date(earn[9:].strip()) if reported else None})
    return {"cut": cut, "rows": out}


# 1.35.0 [TRIAL]: the registered upside trial (docs/evidence/TFB_Preregistration_Upside_Trial_15_vs_30_2026-12-08.md)
TRIAL_LIMITS = (15, 30)                                # fixed with the registration: not a Variable


def _plain(v: Any) -> str:
    """A price as the Paper Book reads it back: up to 4 places, no thousands mark."""
    return ("%.4f" % float(v)).rstrip("0").rstrip(".")


def trial_arms(plan: Dict[str, Any], qualified: Sequence[Dict[str, Any]], sources: Dict[str, Dict[str, Any]],
               cal: Dict[str, Dict[str, Any]], lots: Dict[str, Any], cash_sar: float, max_per_sector: int,
               k: Dict[str, Any], prior_picks: Sequence[str] = ()) -> Dict[int, int]:
    """1.35.0 [TRIAL]. For each limit of TRIAL_LIMITS: decide() on a copy of the engine's list with the evidence rule
    enforced at that analyst upside and nothing else changed; each name it would buy is labelled on the plan's own
    row of it ("[observe] trial 15: N share(s), limit Z, stop S"). Returns {limit: names labelled}, -1 for a pass
    that failed (the other pass and the plan stand). Changes no pick, size, reason or order of the plan."""
    import copy  # noqa: PLC0415
    rows = {c["symbol"]: c for c in list(plan.get("picks") or []) + list(plan.get("pipeline") or [])}
    out: Dict[int, int] = {}
    for lim in TRIAL_LIMITS:
        kt = dict(k, ev_mode="on", ev_upside_min=float(lim), trial="off", rebound="off")
        try:
            p = decide(copy.deepcopy(list(qualified)), sources, cal, lots, cash_sar, max_per_sector, kt,
                       prior_picks=prior_picks)
        except Exception:  # noqa: BLE001 - a trial pass never costs the plan its cut
            out[lim] = -1
            continue
        n = 0
        for c in p.get("picks") or []:
            row = rows.get(c["symbol"])
            qty, top, stop = num(c.get("qty")), num(c.get("zone_high")), num(c.get("stop"))
            if row is None or not qty or qty <= 0 or not top or not stop:
                continue
            row.setdefault("labels", []).append("[observe] trial %d: %d share(s), limit %s, stop %s" % (
                lim, int(qty), _plain(top), _plain(stop)))
            n += 1
        out[lim] = n
    return out


# 1.34.0 [EXEMPT] (CG-22): the rules second_source() runs its pass without (k2), said on the pick
SECOND_SOURCE_EXEMPT = ("second source - rules of the plan not applied to this name: the forecast cap and the "
                        "honest-forecast test (the list carries no forecast of the engine), the confirm, seat-wait, "
                        "choice and keep-size rules, the upside order (the list's own order stands)")


def report_drop(symbol: str, price: Optional[float], today: _dt.date, k: Dict[str, Any],
                fetch_last: Optional[Callable[..., Dict[str, Any]]] = None,
                fetch_close: Optional[Callable[..., Dict[str, float]]] = None) -> str:
    """1.34.0 [REVOKE-REPORT] (CG-23): '' or why a rebound-list pick fails the list's fresh-report rule now - its last
    report is k['report_drop_d'] days old or less and `price` is k['report_drop_pct'] % or more under the last close
    before it. Positive evidence only: no price, a read that fails, a name the calendar does not date or a close that
    is not read gives '' (a withdrawal is final). The readers are rebound_watch's own."""
    days = int(k.get("report_drop_d", 0) or 0)
    if not price or price <= 0 or days <= 0:
        return ""
    try:
        if fetch_last is None or fetch_close is None:
            from scripts import rebound_watch as rw  # noqa: PLC0415 - rebound_watch reads this module's helpers
            fetch_last, fetch_close = fetch_last or rw.eodhd_last_earnings, fetch_close or rw.eodhd_close_before
        got = {text(s).upper(): v for s, v in (fetch_last([symbol]) or {}).items()}
        try:
            d0 = _dt.date.fromisoformat(text(got.get(symbol.upper()))[:10])
        except ValueError:
            return ""
        if not 0 <= (today - d0).days <= days:
            return ""
        closes = {text(s).upper(): v for s, v in (fetch_close([(symbol, d0)]) or {}).items()}
        base = num(closes.get(symbol.upper()))
        if base is None or base <= 0:
            return ""
        chg = round((float(price) / base - 1.0) * 100.0, 6)
        if chg <= -float(k.get("report_drop_pct", 10)):
            return "fell %.1f%% since its report of %s" % (-chg, d0.isoformat())
    except Exception:  # noqa: BLE001 - a read that fails withdraws nothing
        return ""
    return ""


def report_reader_fault() -> str:
    """1.34.0 [REVOKE-REPORT] (Codex P2 on #1218): '' when the calendar reader the fresh-report rule uses can answer,
    else why it cannot - said in the run log, so a rule that reads nothing is never taken for a rule that found
    nothing."""
    try:
        from core.providers import calendar_provider as cp  # noqa: PLC0415 - needs httpx: not every job installs it
    except Exception as e:  # noqa: BLE001
        return "the calendar reader could not be loaded (%s)" % type(e).__name__
    try:
        return "" if cp.is_enabled() else "the calendar reader is switched off or has no key"
    except Exception as e:  # noqa: BLE001
        return "the calendar reader could not be asked (%s)" % type(e).__name__


ENGINE_CALLS = ("STRONG_BUY", "BUY", "ACCUMULATE", "HOLD", "REDUCE", "SELL", "STRONG_SELL", "AVOID")      # core/scoring.py's eight


def is_current(at: Optional[_dt.datetime], now: Optional[_dt.datetime], k: Dict[str, Any]) -> bool:
    """PURE (1.36.1): a time that is known, not ahead of `now` by more than quote_future_min and not older than quote_max_h (0: any age)."""
    max_h = float(k.get("quote_max_h", 0) or 0)
    return bool(now is not None and at is not None and (at - now).total_seconds() <= max(0.0, float(k.get("quote_future_min", 0) or 0)) * 60
                and (max_h <= 0 or (now - at).total_seconds() <= max_h * 3600.0))


def fall_in_band(price: float, high: float, k: Dict[str, Any]) -> bool:
    """PURE (1.36.1): is the price rebound_fall_min to rebound_fall_max per cent under the high, both ends included, without the error of a
    division (30 under 37.50 is 20 %, not 19.999999999999996)?"""
    p, h, lo, hi = (Decimal(str(v)) for v in (price, high, k["rebound_fall_min"], k["rebound_fall_max"]))
    return h * (100 - hi) <= p * 100 <= h * (100 - lo)


def engine_call(src: Dict[str, Any], listed: Any, k: Dict[str, Any], now: Optional[_dt.datetime], listed_at: Optional[_dt.datetime] = None) -> Tuple[str, str]:
    """PURE (1.36.1): (the engine's call that governs, the words of both readings). The source page's call takes the place of the list's when it is
    one of ENGINE_CALLS, its row is current and it was written after the list was cut. The page gives that time to the minute: a row of
    that minute, or a list without a time, leaves the order open and the list's call in force. A page's call that is itself one of
    rebound_bad_calls is never set aside for being old."""
    page, other = (text(v).upper().replace(" ", "_") for v in (src.get("reco"), listed))
    known, row_at = page in ENGINE_CALLS, src.get("row_at")
    later = row_at is not None and listed_at is not None and row_at >= listed_at + _dt.timedelta(minutes=1)
    if known and (not other or (later and is_current(row_at, now, k)) or page in (k.get("rebound_bad_calls") or [])):
        return page, page if page == other or not other else "%s on today's page (%s on the list)" % (page, other)
    return other, other if page in ("", other) else "%s on the list (today's page: %s, %s)" % (other or "none", page, "of an old row, or not known to be later" if known else "no call of the engine")


def rebound_unsafe(r: Dict[str, Any], src: Dict[str, Any], k: Dict[str, Any]) -> str:
    """PURE (1.32.0 [REBOUND-SAFE]): why a rebound-list name fails the second source's safety rule, or ''. The engine's
    call is engine_call()'s; the risk score is the source page's."""
    call = engine_call(src, r.get("engine"), k, k.get("cut_at"), r.get("cut_at"))[0]
    if call and call in (k.get("rebound_bad_calls") or []):
        return "the engine's call is %s" % call
    lim = float(k.get("rebound_risk_max", 101) or 101)
    if lim < 101:
        risk = num(src.get("risk"))
        if risk is None:
            return "no risk score to read"
        if risk >= lim:
            return "risk score at or over %g" % lim
    return ""


def rebound_rows(reb: Dict[str, Any], sources: Dict[str, Dict[str, Any]], today: _dt.date, k: Dict[str, Any],
                 seen: Sequence[str], per: Dict[str, int], max_per_sector: int
                 ) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """PURE (1.31.0). The first TFB_PLAN_REBOUND_TOP names of the list, re-checked on today's source price, as rows
    decide() reads (rank 900 + the place on the list), with the count of the names left out by each reason. `seen` =
    the names the engine's list already carries (its own pass decided them); `per` = the day's picks by sector."""
    rows: List[Dict[str, Any]] = []
    left: Dict[str, int] = {}
    known = {plan_publication.security_key(x) for x in seen}                  # 1.40.1 (P1-2 of ecee1f95): by the security, however either list spells it

    def leave(why: str) -> None:
        left[why] = left.get(why, 0) + 1

    for r in list(reb.get("rows") or [])[:max(1, int(k.get("rebound_top", 5)))]:
        sym = r["symbol"]
        src = sources.get(sym) or {}
        price, high = num(src.get("price")), r.get("high52")
        sec = r.get("sector") or src.get("sector") or ""
        if plan_publication.security_key(sym) in known:
            leave("on the engine's list")
        elif not price or price <= 0 or not high or high <= 0:
            leave("no price today or no 52-week high")
        elif not fall_in_band(price, high, k):
            leave("no longer %g-%g%% under its high" % (k["rebound_fall_min"], k["rebound_fall_max"]))
        elif r.get("earn") is not None and 0 <= (r["earn"] - today).days <= k["earn_days"]:
            leave("earnings inside the window")
        elif k.get("rebound_need_earn", True) and not (
                (r.get("earn") is not None and r["earn"] >= today)
                or (r.get("earn_last") is not None
                    and 0 <= (today - r["earn_last"]).days <= int(k.get("rebound_earn_clear_d", 60)))):
            leave("no earnings date ahead on the list")              # the window cannot be checked: not bought
        elif rebound_unsafe(r, src, k):                              # 1.32.0 [REBOUND-SAFE]
            leave(rebound_unsafe(r, src, k))
        elif per.get(sector_key(sec) or "?", 0) >= max(1, max_per_sector):
            leave("sector cap")
        else:
            rows.append({"rank": REBOUND_RANK + r["list"], "symbol": sym,
                         "name": r.get("name") or src.get("name") or "", "market": "NYSE/NASDAQ", "sector": sec,
                         "roi12": None, "risk": "", "score": None, "rel": None,
                         "selected": True, "why": "",
                         "rebound": {"list": r["list"], "under": round((1.0 - price / high) * 100.0, 1),
                                     "engine": engine_call(src, r.get("engine"), k, k.get("cut_at"), r.get("cut_at"))[1] or "?", "earn": r.get("earn"),
                                     "earn_last": r.get("earn_last")}})
    return rows, left


def second_source(plan: Dict[str, Any], reb: Dict[str, Any], sources: Dict[str, Dict[str, Any]],
                  cal: Dict[str, Dict[str, Any]], lots: Dict[str, Any], cash_sar: float, max_per_sector: int,
                  k: Dict[str, Any], today: _dt.date,
                  stops_of: Optional[Callable[[Sequence[Dict[str, Any]]], Dict[str, Dict[str, Any]]]] = None
                  ) -> Dict[str, Any]:
    """1.31.0 [REBOUND]. The rebound list's names the plan buys beside the engine's: appended to plan["picks"]. It
    writes nothing else of the plan and never raises on a list it cannot use: it says why in "why". Returns {"mode",
    "read", "tried", "picked", "why", "left", "line"}; "line" is the run log's (counts and rule words, no symbol, no
    amount). The names go through decide() with the evidence rule's risk limit replaced by the list's and without
    the rules SECOND_SOURCE_EXEMPT names (1.34.0: said on the pick)."""
    out: Dict[str, Any] = {"mode": k.get("rebound", "off"), "read": 0, "tried": 0, "picked": 0, "why": "", "left": {}}

    def done(why: str = "") -> Dict[str, Any]:
        out["why"] = why
        left = "; ".join("%d %s" % (n, w) for w, n in sorted(out["left"].items()))
        out["line"] = "rebound source %s: %s" % (out["mode"], ("not read - " + why) if why and not out["read"] else (
            "%d name(s) read, %d through the re-check, %d bought%s%s" % (
                out["read"], out["tried"], out["picked"], (" - " + why) if why else "",
                (" | left out: " + left) if left else "")))
        return out

    if out["mode"] == "off":
        return done("switched off")
    st = k.get("state") or {}
    if not st.get("applies") or st.get("mode") != "enforce":
        return done("the state rule is not enforced or the market's state was not read")
    if st.get("state") not in REBOUND_STATES:
        return done("the US market reads %s: the list is bought only while it is weak or in a shock" % (
            st.get("state") or "?"))
    if st.get("hold"):
        return done("the deep-fall guard holds every new US buy")
    if reb.get("why"):
        return done(text(reb["why"]))
    cut = reb.get("cut")
    age = (today - cut).days if cut is not None else None
    if age is None or age < 0 or age > int(k.get("rebound_max_age_d", 4)):
        return done("the list %s (limit %d day(s))" % (
            "carries no cut date" if age is None else "is %d day(s) old" % age, int(k.get("rebound_max_age_d", 4))))
    ccy = tuple(st.get("ccy", ()))
    cut_count = float(st.get("size_mult", 1.0) or 1.0) < 1.0
    allowed = min(k["picks"], st.get("picks") or k["picks"]) if cut_count else k["picks"]
    seats = min(int(k.get("rebound_picks", 1)), allowed - sum(1 for p in plan["picks"] if p.get("ccy") in ccy),
                k["picks"] - len(plan["picks"]))
    if seats <= 0:
        return done("the plan's own pick(s) hold the day's seat(s)")
    per: Dict[str, int] = {}
    for p in plan["picks"]:
        sec = sector_key(p.get("sector")) or "?"
        per[sec] = per.get(sec, 0) + 1
    qual2, out["left"] = rebound_rows(reb, sources, today, k,
                                      [c.get("symbol") for c in plan["picks"] + plan["pipeline"]], per, max_per_sector)
    out["read"] = min(len(reb.get("rows") or []), max(1, int(k.get("rebound_top", 5))))
    out["tried"] = len(qual2)
    if not qual2:
        return done("no name of the list passed the re-check" if out["read"] else "the list is empty")
    size = max(0.01, min(1.0, float(k.get("rebound_size_pct", 50)) / 100.0, float(st.get("size_mult", 1.0) or 1.0)))
    lim = float(k.get("rebound_risk_max", 101) or 101)                        # 1.32.0 [REBOUND-SAFE]
    st2 = dict(st, risk_max=lim, size_mult=size, picks=seats, hold=False,
               words="the second source (the rebound list) buys %g%% of the usual size, %d name(s) a cut; %s" % (
                   size * 100.0, seats, "the list's own screen stands in for the risk limit" if lim >= 101 else
                   "its risk limit is %g" % lim))
    stops: Dict[str, Dict[str, Any]] = {}
    if stops_of is not None:
        try:
            stops = dict(stops_of(qual2) or {})
        except Exception:  # noqa: BLE001 - a stop that cannot be read is TFB_PLAN_STOP_PCT, as for any name
            stops = {}
    # the first pass's picks are in the second pass's account: their sectors count against the day's cap and, with
    # the holdings, against the limit with holdings ("sector_day_used"); their cost is out of the cash and in the
    # holdings' value, by symbol too, so the group cap reads them (Codex P2 x2 on #1206)
    k2 = dict(k, picks=seats, state=st2, ranker="engine", stable="off", confirm="off", ready="on", choice="off",
              seat_wait="off", roi_cap="off", keep_size="off", prior_sizes={}, confirm_history={},
              honest="observe" if k.get("honest") == "enforce" else k.get("honest", "off"),
              stop_by=dict(k.get("stop_by") or {}, **stops), sector_day_used=dict(per))
    spent = sum(float(p.get("alloc_sar") or 0.0) for p in plan["picks"])
    mv_by = dict(lots.get("mv_by") or {})
    for p in plan["picks"]:
        mv_by[p["symbol"]] = mv_by.get(p["symbol"], 0.0) + float(p.get("alloc_sar") or 0.0)
    lots2 = dict(lots, mv_sar=float(lots.get("mv_sar", 0.0) or 0.0) + spent, mv_by=mv_by)
    p2 = decide(qual2, sources, cal, lots2, max(0.0, cash_sar - spent), max_per_sector, k2)
    for p in p2["picks"][:seats]:
        rb = p.get("rebound") or {}
        p["labels"].insert(0, "SECOND SOURCE - the rebound list of %s, place %d: %s%% under its 52-week high; the "
                              "engine's own call on it is %s; %s. %g%% of the usual size. Review it before any "
                              "order" % (
                                  cut.isoformat(), rb.get("list", 0), fmt(rb.get("under"), 1), rb.get("engine", "?"),
                                  ("next earnings %s" % rb["earn"].isoformat()) if rb.get("earn") else
                                  ("last reported %s" % rb["earn_last"].isoformat()) if rb.get("earn_last") else
                                  "no earnings date on the list", size * 100.0))
        p["labels"].insert(1, SECOND_SOURCE_EXEMPT)                                # 1.34.0 [EXEMPT] (CG-22)
        plan["picks"].append(p)
        out["picked"] += 1
    for c in p2["pipeline"]:
        why = text(c.get("waiting")).split(":")[0].split("(")[0].strip() or "another rule"
        out["left"][why] = out["left"].get(why, 0) + 1
    out["judged"] = [*p2["picks"], *p2["pipeline"]]                               # 1.38.0: every name the second pass judged
    plan["second_source"] = {"mode": out["mode"], "picked": out["picked"], "tried": out["tried"]}
    return done()


def ticket_fault(qty: Any, low: Any, high: Any, stop: Any) -> str:
    """1.26.0 [TICKET] (pure): why a pick's ticket cannot be placed as a long buy, or "" when it can - the shares a
    positive number; the lower limit, the upper limit and the stop above zero; the lower limit at or under the upper;
    the stop under the lower limit. Every fault is named, joined by '; '."""
    out: List[str] = []
    q = num(qty)
    if q is None or q <= 0:
        out.append("the share count %s is not a positive number" % (fmt(qty, 0) or text(qty) or "(blank)"))
    lo, hi, st = num(low), num(high), num(stop)
    gone = [n for n, v in (("the lower limit", lo), ("the upper limit", hi), ("the stop", st)) if v is None or v <= 0]
    if gone:
        names = gone[0] if len(gone) == 1 else ", ".join(gone[:-1]) + " and " + gone[-1]
        out.append("%s %s missing or not above zero" % (names, "is" if len(gone) == 1 else "are"))
    if lo is not None and hi is not None and lo > 0 and hi > 0 and lo > hi:
        out.append("the buy range is inverted (lower limit %s above the upper limit %s)" % (fmt(lo), fmt(hi)))
    if st is not None and st > 0 and lo is not None and lo > 0 and st >= lo:
        out.append("the stop %s is not under the buy range (lower limit %s)" % (fmt(st), fmt(lo)))
    return "; ".join(out)


def pick_status(row: Dict[str, Any], price: Optional[float], held: Dict[str, _dt.date], plan_date: _dt.date,
                earn_days: Optional[float], earn_guard: int, quality: str,
                quote_at: Optional[_dt.datetime] = None, now: Optional[_dt.datetime] = None,
                max_age_h: float = 0.0, need_time: bool = False, fault: str = "",
                future_min: float = 0.0) -> Tuple[str, str]:
    """Status of a frozen pick now. Order: EXECUTED, INVALIDATED, WAIT, CHECK, OPEN.
    1.5.0 [QUOTE-AGE]: a price older than max_age_h reads CHECK - it can neither open nor invalidate a pick.
    1.9.1 [QUOTE-TIME]: with need_time and the age limit on, a price whose quote time is not known reads CHECK too.
    1.26.0 [TICKET]: a ticket fault (ticket_fault) reads CHECK before any price test. [QUOTE-FUTURE]: with future_min
    above 0, a quote time more than future_min minutes after `now` reads CHECK."""
    bd = held.get(row["symbol"])
    if bd is not None and bd >= plan_date:
        return "EXECUTED", "bought %s" % bd.isoformat()
    if earn_days is not None and 0 <= earn_days <= earn_guard:
        return "INVALIDATED", "earnings in %d day(s)" % earn_days
    if fault:
        return "CHECK", "the ticket is not whole: %s" % fault
    if price is None or price <= 0:
        return "CHECK", "no current price"
    if future_min > 0 and quote_at is not None and now is not None and (quote_at - now).total_seconds() > future_min * 60:
        ahead = (quote_at - now).total_seconds() / 60.0
        return "CHECK", "the price %s is dated %s after this run (clock tolerance %d min): not a known quote" % (
            fmt(price), ("%d h" % (ahead // 60)) if ahead >= 120 else ("%d min" % ahead), future_min)
    if need_time and max_age_h > 0 and now is not None and quote_at is None:      # 1.9.1: no time, no proof it is current
        return "CHECK", "the price %s has no quote time: not shown to be current" % fmt(price)
    if max_age_h > 0 and quote_at is not None and now is not None:
        age = (now - quote_at).total_seconds() / 3600.0
        if age > max_age_h:
            return "CHECK", "the price %s is %s old (limit %d h): not a current quote" % (
                fmt(price), ("%d days" % (age // 24)) if age >= 48 else ("%d h" % age), max_age_h)
    if price <= row["stop"]:
        return "INVALIDATED", "price %s is at or below the stop %s" % (fmt(price), fmt(row["stop"]))
    if price > row["zone_high"]:
        return "WAIT", "price %s is above the entry zone (up to %s)" % (fmt(price), fmt(row["zone_high"]))
    if quality != "VERIFIED":
        return "CHECK", "source pages were not verified at the cut"
    return "OPEN", "price %s is inside the entry zone" % fmt(price) if price >= row["zone_low"] else \
        "price %s is below the entry zone, above the stop" % fmt(price)


def stop_crossed(ticket: Dict[str, Any], price: Any, quote_at: Optional[_dt.datetime], used_at: Optional[_dt.datetime], max_age_h: Any) -> bool:
    """1.40.1 PURE: is this price, of quote_at and read at used_at, at or below the stop of the ledger's row (ticket)? pick_status() on the price
    alone, with nothing in front of it: a report that is near is named before the stop, and the words of a status say one of its reasons
    (P1-3 of ChatGPT's review of eaf15b1a: "The displayed reason must not determine whether a price crossed a stop"). A price without a
    time, of a later time than the look, or older than the plan's own limit (max_age_h) shows nothing; one from before the ex-date is
    read less the dividend that the levels were lowered by, as refresh_status() reads it."""
    px, day, stop = num(price), parse_date(ticket.get("Plan Date")), num(ticket.get("Stop"))
    if px is None or day is None or stop is None or stop <= 0 or quote_at is None or used_at is None or quote_at > used_at:
        return False
    amt = pre_exdiv_amount(text(ticket.get("Labels")), quote_at, day, session_market(ticket.get("Symbol"), text(ticket.get("Ccy"))))
    row = {"symbol": text(ticket.get("Symbol")).upper(), "stop": stop, "zone_low": num(ticket.get("Zone Low")) or 0.0, "zone_high": num(ticket.get("Zone High")) or 0.0}
    limit = num(max_age_h)
    return pick_status(row, round(px - amt, 4) if amt and px > amt else px, {}, day, None, 0, "VERIFIED", quote_at, used_at, 96.0 if limit is None else limit, True)[0] == "INVALIDATED"


def unsaid_lots(values: Sequence[Sequence[Any]], names: Sequence[str], today: _dt.date) -> List[str]:
    """1.40.1 PURE: those of `names`, the picks of `today`, that the cost table names while it does not say whether they were bought: it has no
    header that says whose its lots are (lots_header), or a lot of the name has a status that is none, or is Active without a day on
    which it can have been bought. EXECUTED comes before a stop, so a look that cannot tell it takes no purchase back (P1-2 of ChatGPT's
    review of 3b824b62) and gives no verdict at all (P1-1 and P1-2 of its review of 27a64105: "An ambiguous lot cannot establish EXECUTED").
    A lot that does say that the name was bought today decides for it, whatever stands beside it. Any other fault of the table, a money
    column that is gone, stands in the way of nothing.
    WHOSE A LOT IS, is said by the security and not by the letters (P1-3 of its review of 4c22b9b2; plan_publication.security_key): QQA is a lot
    of QQA.US, and QQAB.US is none. Only the pick's own spelling can say that it was bought; under another one a lot that is held says that
    nothing is known, whatever its day is: the pick may be a second purchase of what is held already."""
    key, h, col = plan_publication.security_key, *lots_header(values)
    if h is None:
        there = {key(c) for r in values for c in r if text(c)}                   # wherever the table names it
        return sorted(n for n in set(names) if key(n) in there)
    unsaid, bought, alike = set(), set(), {}
    for r in list(values)[h + 1:]:
        sym, status, day = text(cell(r, col["Symbol"])).upper(), text(cell(r, col["Status"])).lower(), lot_day(cell(r, col["Buy Date"]), today)
        if not sym or status == "inactive":
            continue
        alike.setdefault(key(sym), set()).add(sym)
        if status != "active" or day is None:
            unsaid.add(sym)
        elif day == today:
            bought.add(sym)
    return sorted(n for n in set(names) - bought if n in unsaid or alike.get(key(n), {n}) - {n})


def fmt(v: Any, nd: int = 2) -> str:
    x = num(v)
    return "" if x is None else ("{:,.%df}" % nd).format(x)


# ----------------------------------------------------------------------------- #
# Ledger rows
# ----------------------------------------------------------------------------- #
ARM_LABELS = ("[observe] trial ", "[observe] upside arm:")                # what scripts/paper_book.py reads an order from (TRIAL_RE, UPSIDE_RE)


def ledger_rows(plan: Dict[str, Any], plan_date: str, cut_at: str, render: str, quality: str,
                technical: Optional[Dict[str, str]] = None) -> List[List[Any]]:
    """1.38.0 (P1-1 of fa11e129): `technical` names the lists whose evidence was not whole at this cut, with the reason. A name such a list
    would have picked is written as a DIAGNOSTIC row - its levels for a reader, no quantity, no amount, no risk - and every row of the
    list begins its labels with plan_publication.technical_label(). No reader of the ledger takes a DIAGNOSTIC row for a pick: not the
    next cut (kept picks, kept sizes), not the exit plan, the action plan, the paper book or the receipt."""
    rows: List[List[Any]] = []
    technical = technical or {}
    for kind, items in (("PICK", plan["picks"]), ("PIPELINE", plan["pipeline"])):
        for c in items:
            pick = kind == "PICK"
            source = "rebound_list" if pick and c.get("rebound") else "primary"
            why = technical.get(source, "")
            sized = pick and not why
            said = " · ".join(c.get("labels") or [])
            if why:                                                            # the label that every reader knows the day by comes first
                # P1-3 of 5b57d31b: a row of a technical list carries no order of a paper arm - its trial and upside-arm labels are
                # left out (paper_book 1.9.1 refuses the row too); every other label stays, for a reader
                said = " · ".join(x for x in c.get("labels") or [] if not text(x).startswith(ARM_LABELS))
                said = plan_publication.technical_label(source, why) + (" · " + said if said else "")
            rows.append([
                plan_date, cut_at, render, quality, plan_publication.DIAGNOSTIC if pick and why else kind, c["rank"], c["symbol"], c.get("name", ""),
                c.get("market", ""), c.get("sector", ""), c.get("ccy", ""),
                c["entry"] if pick else (c.get("price") or ""), c["zone_low"] if pick else "",
                c["zone_high"] if pick else "", c["qty"] if sized else "", c["alloc_sar"] if sized else "",
                c["stop"] if pick else "", (c["tp1"] or "") if pick else "", (c["tp2"] or "") if pick else "",
                c["risk_sar"] if sized else "", c.get("score") if c.get("score") is not None else "",
                c.get("roi12") if c.get("roi12") is not None else "", said,
                "" if pick else c.get("waiting", ""), "", "", "", "",
                "",                                                            # 1.35.1: Filled - blank at the cut
            ])
    return rows


def parse_ledger(values: Sequence[Sequence[Any]]) -> List[Dict[str, Any]]:
    """1.35.1 [FILL-NOTE]: a ledger written by 1.35.0 or earlier (LEDGER_HEADERS_1350, no Filled column) is read as
    it is, with Filled blank - a header one column short must not read as an empty ledger, which would cut the
    day's plan a second time and drop the history the next cut reads."""
    rows = list(values)
    head = [text(c) for c in rows[0]] if rows else []
    if head[:len(LEDGER_HEADERS)] == LEDGER_HEADERS:
        width = len(LEDGER_HEADERS)
    elif head[:len(LEDGER_HEADERS_1350)] == LEDGER_HEADERS_1350:
        width = len(LEDGER_HEADERS_1350)
    else:
        return []
    out = []
    for r in rows[1:]:
        if not text(cell(r, 0)):
            continue
        d = {LEDGER_HEADERS[i]: (cell(r, i) if i < width else "") for i in range(len(LEDGER_HEADERS))}
        out.append(d)
    return out


def fill_note_mode() -> str:
    """1.35.1 [FILL-NOTE]: TFB_PLAN_FILL_NOTE = on (default; also an unknown word) | off."""
    return "off" if _env("TFB_PLAN_FILL_NOTE", "on").lower() in ("off", "0", "false", "no") else "on"


def bought_lots(values: Sequence[Sequence[Any]]) -> Dict[Tuple[str, str], Dict[str, Any]]:
    """1.35.1 [FILL-NOTE] (pure): every lot of the portfolio ledger, held or closed, by (symbol, buy date):
    {'shares': the shares bought that day (0 when the ledger does not say), 'lots': the lot keys
    'SYMBOL|date|price'}. A row without a symbol or a buy date is not a lot."""
    out: Dict[Tuple[str, str], Dict[str, Any]] = {}
    h, col = lots_header(values)
    if h is None:
        return out
    for r in list(values)[h + 1:]:
        sym = text(cell(r, col.get("Symbol"))).upper()
        bd = lot_date(cell(r, col.get("Buy Date")))
        if not sym or bd is None:
            continue
        shares = num(cell(r, col.get("Shares")))
        got = out.setdefault((sym, bd.isoformat()), {"shares": 0.0, "lots": []})
        got["shares"] += shares if shares and shares > 0 else 0.0
        price = num(cell(r, col.get("Buy Price")))
        got["lots"].append("%s|%s|%s" % (sym, bd.isoformat(), ("%.4f" % price) if price is not None else "?"))
    return out


def fill_notes(older: List[Dict[str, Any]], bought: Dict[Tuple[str, str], Dict[str, Any]]) -> int:
    """1.35.1 [FILL-NOTE]: write the Filled column of the earlier days' picks that were bought on their plan day
    after its last run, and return how many were written now. Only the Filled cell is touched: Status, Status
    Reason and every other cell stay as they were cut, because the next cut reads them. A pick that reads EXECUTED
    or INVALIDATED, a pipeline row and a row whose Filled cell is already written are left alone."""
    n = 0
    for d in older:
        if text(d.get("Kind")) != "PICK" or text(d.get("Status")) in ("EXECUTED", "INVALIDATED"):
            continue
        if text(d.get(FILLED_COL)):
            continue
        day = parse_date(d.get("Plan Date"))
        sym = text(d.get("Symbol")).upper()
        got = bought.get((sym, day.isoformat())) if (day is not None and sym) else None
        if not got:
            continue
        size = ("%g share(s), " % got["shares"]) if got["shares"] > 0 else ""
        d[FILLED_COL] = ("bought %s: %slot %s - recorded after the plan day's last run; the status is left as cut"
                         % (day.isoformat(), size, " + ".join(got["lots"])))
        n += 1
    return n


def live_overlay(day_rows: List[Dict[str, Any]], sources: Dict[str, Dict[str, Any]],
                 quote=None) -> Dict[str, str]:
    """1.2.0: the last traded price for each open pick, laid over its source-page price. Returns {SYMBOL: 'HH:MM'}
    (Riyadh) for the names that got one. `quote(symbol) -> (price, utc datetime) | None`."""
    if quote is None:
        from scripts.exit_plan import live_quote as quote  # noqa: PLC0415 - exit_plan imports this module
    out: Dict[str, str] = {}
    for d in day_rows:
        if text(d["Kind"]) != "PICK" or text(d["Status"]) in ("EXECUTED", "INVALIDATED"):
            continue
        sym = text(d["Symbol"]).upper()
        try:
            q = quote(sym)
        except Exception:  # noqa: BLE001 - a quote that fails keeps the page price
            q = None
        if not q or not q[0] or q[0] <= 0:
            continue
        sources[sym] = dict(sources.get(sym) or {}, price=float(q[0]), quote_at=q[1])
        out[sym] = q[1].astimezone(RIYADH).strftime("%H:%M")
    return out


def revocations(day_rows: Sequence[Dict[str, Any]], sources: Dict[str, Dict[str, Any]], k: Dict[str, Any],
                today: _dt.date, now: Optional[_dt.datetime] = None,
                fresh_report: Optional[Callable[[str, Optional[float]], str]] = None) -> Dict[str, str]:
    """PURE (1.32.0 [REVOKE]): {SYMBOL: why} for the frozen picks to withdraw on this refresh - the engine's call is now
    one of revoke_calls; a pick from the rebound list also when today's second-source checks fail it. Empty when the
    rule is off. A bought or already invalidated pick is left to refresh_status (it never reopens one). The 20-50 %
    band is read only on a price pick_status would accept as current (a known quote time, not older than
    quote_max_h, not ahead of `now`): a withdrawal is final (Codex P2 on #1211).
    1.34.0 [REVOKE-REPORT]: with k['revoke_report'], a rebound-list pick that passes those checks is asked
    `fresh_report(symbol, price)` (report_drop by default) on the same current price - the list's fresh-report rule."""
    out: Dict[str, str] = {}
    if k.get("revoke", "off") != "on":
        return out
    for d in day_rows:
        if text(d["Kind"]) != "PICK" or text(d["Status"]) in ("EXECUTED", "INVALIDATED"):
            continue
        sym = text(d["Symbol"]).upper()
        src = sources.get(sym) or {}
        call = text(src.get("reco")).upper()
        if call and call in (k.get("revoke_calls") or []):
            out[sym] = "withdrawn after the cut: the engine's call is now %s" % call
            continue
        if "SECOND SOURCE" in text(d.get("Labels")).upper():
            why = rebound_unsafe({}, src, k)
            price, high = num(src.get("price")), num(src.get("high52"))
            fresh = is_current(src.get("quote_at"), now, k)
            if not why and fresh and price and high and high > 0 and is_current(src.get("row_at"), now, k):      # 1.36.1: the high's own time too
                if not fall_in_band(price, high, k):
                    why = "no longer %g-%g%% under its high" % (k["rebound_fall_min"], k["rebound_fall_max"])
            if not why and fresh and price and k.get("revoke_report"):               # 1.34.0 [REVOKE-REPORT]
                ask = fresh_report or (lambda s, p: report_drop(s, p, today, k))
                try:
                    why = text(ask(sym, price))
                except Exception:  # noqa: BLE001 - a read that fails withdraws nothing
                    why = ""
            if why:
                out[sym] = "withdrawn after the cut: the rebound list's check of today fails (%s)" % why
    return out


UNSAID = "the portfolio ledger names it and does not say whether it was bought"


def refresh_status(day_rows: List[Dict[str, Any]], sources: Dict[str, Dict[str, Any]],
                   cal: Dict[str, Dict[str, Any]], held: Dict[str, _dt.date], plan_date: _dt.date,
                   earn_guard: int, stamp: str, live: Optional[Dict[str, str]] = None,
                   now: Optional[_dt.datetime] = None, max_age_h: float = 0.0, need_time: bool = False,
                   ticket: bool = False, future_min: float = 0.0,
                   revoke: Optional[Dict[str, str]] = None, fill_wins: bool = False, unsaid: Sequence[str] = ()) -> None:
    for d in day_rows:
        if text(d["Kind"]) != "PICK":
            continue
        sym = text(d["Symbol"]).upper()
        if sym in unsaid:                                              # 1.40.1: bought or not? This look cannot say (unsaid_lots), so it gives no verdict
            if text(d["Status"]) not in ("EXECUTED", "INVALIDATED"):
                d["Status"], d["Status Reason"], d["Status At (Riyadh)"] = "CHECK", UNSAID, stamp
            continue
        if fill_wins and text(d["Status"]) == "INVALIDATED":           # 1.34.0 [FILL-WINS] (CG-24, CG-48)
            bd = held.get(sym)
            if bd is not None and bd >= plan_date:                     # the broker's fact wins; the reason is kept
                was = text(d["Status Reason"])
                d["Status"], d["Status At (Riyadh)"] = "EXECUTED", stamp
                d["Status Reason"] = "bought %s after it was withdrawn%s" % (bd.isoformat(),
                                                                           (" (%s)" % was) if was else "")
        if text(d["Status"]) in ("EXECUTED", "INVALIDATED"):
            continue   # terminal: a later run never reopens or re-labels it
        price = (sources.get(sym) or {}).get("price")
        row = {"symbol": sym, "stop": num(d["Stop"]) or 0.0, "zone_low": num(d["Zone Low"]) or 0.0,
               "zone_high": num(d["Zone High"]) or 0.0}
        q_at = (sources.get(sym) or {}).get("quote_at")
        amt = pre_exdiv_amount(text(d.get("Labels")), q_at, plan_date, session_market(sym, text(d.get("Ccy"))))   # 1.15.0
        shifted = bool(amt and price is not None and price > amt)
        seen = round(price - amt, 4) if shifted else price
        fault = ticket_fault(d.get("Qty"), d["Zone Low"], d["Zone High"], d["Stop"]) if ticket else ""   # 1.26.0
        st, why = pick_status(row, seen, held, plan_date, (cal.get(sym) or {}).get("earn_days"), earn_guard,
                              text(d["Cut Quality"]), q_at, now, max_age_h, need_time, fault, future_min)
        if st != "EXECUTED" and revoke and sym in revoke:            # 1.32.0 [REVOKE]: a bought pick is never touched
            st, why = "INVALIDATED", revoke[sym]
        if shifted:
            why += " (%s before the %s dividend)" % (fmt(price), fmt(amt))
        if live and sym in live and price is not None:
            why += " (live %s Riyadh)" % live[sym]
        d["Status"], d["Status Reason"], d["Status At (Riyadh)"] = st, why, stamp
        d["Last Price"] = price if price is not None else ""


def money_line(day_rows: Sequence[Dict[str, Any]], stop_words: str) -> str:
    """PURE: the page's third line. 1.34.0 [MONEY-LINE]: a withdrawn (INVALIDATED) pick is no longer in the money the
    line says is planned - the cut's figures and what still stands are said apart. No withdrawn pick: as 1.33.0."""
    picks = [d for d in day_rows if text(d["Kind"]) == "PICK"]
    alloc = sum(num(d["Alloc SAR"]) or 0.0 for d in picks)
    risk = sum(num(d["Risk SAR"]) or 0.0 for d in picks)
    gone = [d for d in picks if text(d["Status"]) == "INVALIDATED"]
    if not gone:
        return "Planned %s SAR over the picks · loss if every stop is hit %s SAR · %s" % (
            fmt(alloc, 0), fmt(risk, 0), stop_words)
    a_now = alloc - sum(num(d["Alloc SAR"]) or 0.0 for d in gone)
    r_now = risk - sum(num(d["Risk SAR"]) or 0.0 for d in gone)
    return ("Planned at the cut %s SAR over %d pick(s) · %d withdrawn since · still standing %s SAR · loss if every "
            "standing stop is hit %s SAR (at the cut %s) · %s" % (
                fmt(alloc, 0), len(picks), len(gone), fmt(a_now, 0), fmt(r_now, 0), fmt(risk, 0), stop_words))


def page_rows(today_rows: List[Dict[str, Any]], prev_picks: Sequence[str], info: Dict[str, Any]) -> List[List[Any]]:
    """The Daily_Plan page as plain rows of PAGE_WIDTH cells."""
    def pad(r: List[Any]) -> List[Any]:
        return (list(r) + [""] * PAGE_WIDTH)[:PAGE_WIDTH]

    picks = [d for d in today_rows if text(d["Kind"]) == "PICK"]
    pipe = [d for d in today_rows if text(d["Kind"]) == "PIPELINE"]
    out: List[List[Any]] = [pad(["DAILY PLAN — decided once a day, frozen until the next cut"])]
    out.append(pad([info.get("headline", "")]))
    out.append(pad([info.get("money", "")]))
    now_syms = [text(d["Symbol"]) for d in picks]
    # Presentation only. Keep decision inputs and the append-only fill note independent.
    prev_picks = [s for s in prev_picks if s not in info.get("closed_previous", ())]
    kept = [s for s in now_syms if s in prev_picks]
    # Compare completed cuts only. A pending cut has no picks to compare yet.
    previous = info.get("previous_date", "")
    history = ""
    if not today_rows:
        stability = "Stability: awaiting today's cut · comparison pending · no new ticket"
        if previous and prev_picks:
            old_status = info.get("previous_status", {})
            labels = ["%s (was %s)" % (s, old_status[s]) if old_status.get(s) else s for s in prev_picks]
            history = "History only · %s · prior picks without a current fill confirmation: %s · no carry-over order" % (
                previous, ", ".join(labels))
    else:
        dropped = [s for s in prev_picks if s not in now_syms]
        stability = ("Stability: picks changed today after the cut: 0 (frozen) · versus the previous plan: "
                     "%d kept, %d new, %d dropped" % (len(kept), len(now_syms) - len(kept), len(dropped)))
        if previous and dropped:
            waits = {text(d["Symbol"]): text(d["Waiting For"]) for d in pipe}
            details = []
            for sym in dropped:
                reason = ("pipeline · " + (waits[sym] or "reason unrecorded")
                          if sym in waits else "absent from this cut · reason unrecorded")
                details.append("%s (%s)" % (sym, reason))
            history = "History only · %s · no longer picked: %s" % (previous, " | ".join(details))
    out.append(pad([stability]))
    out.append(pad([history]))
    out.append(pad(["TODAY'S PICKS (%d)" % len(picks)]))
    out.append(pad(["#", "Symbol", "Name", "Sector", "Entry", "Entry zone", "Qty", "Amount SAR", "Stop", "TP1",
                    "TP2", "Risk SAR", "Status", "Why / notes"]))
    for i, d in enumerate(picks, 1):
        zone = "%s – %s %s" % (fmt(d["Zone Low"]), fmt(d["Zone High"]), text(d["Ccy"]))
        note = " · ".join([s for s in (text(d["Status Reason"]), text(d["Labels"])) if s])
        out.append(pad([i, text(d["Symbol"]), text(d["Name"]), text(d["Sector"]),
                        "%s %s" % (fmt(d["Entry"]), text(d["Ccy"])), zone, fmt(d["Qty"], 0), fmt(d["Alloc SAR"], 0),
                        fmt(d["Stop"]), fmt(d["TP1"]), fmt(d["TP2"]), fmt(d["Risk SAR"], 0), text(d["Status"]),
                        note]))
    diag = [d for d in today_rows if text(d["Kind"]) == plan_publication.DIAGNOSTIC]         # 1.38.0: a technical day's names, said as that
    if not picks:
        out.append(pad(["", info.get("no_picks", "No recommendation today: the evidence of the list was not whole at the cut - see TECHNICAL TODAY below."
                                     if diag else "No name passed the execution gates today; see the pipeline.")]))
    if diag:
        out.append(pad([]))
        out.append(pad(["TECHNICAL TODAY (%d) — NOT PICKS: their list's evidence was not whole at the cut. No size, no order, no kept pick tomorrow" % len(diag)]))
        out.append(pad(["#", "Symbol", "Name", "Sector", "Entry", "Entry zone", "", "", "Stop", "TP1", "TP2", "", "", "Why / notes"]))
        for i, d in enumerate(diag, 1):
            out.append(pad([i, text(d["Symbol"]), text(d["Name"]), text(d["Sector"]), "%s %s" % (fmt(d["Entry"]), text(d["Ccy"])),
                            "%s – %s %s" % (fmt(d["Zone Low"]), fmt(d["Zone High"]), text(d["Ccy"])), "", "", fmt(d["Stop"]), fmt(d["TP1"]), fmt(d["TP2"]), "", "",
                            text(d["Labels"])]))
    out.append(pad([]))
    out.append(pad(["PIPELINE (%d) — qualified on merit, not picked today" % len(pipe)]))
    out.append(pad(["Rank", "Symbol", "Name", "Sector", "Price", "ROI 12M %", "Score", "Waiting for", "Labels"]))
    for d in pipe:
        out.append(pad([d["Rank"], text(d["Symbol"]), text(d["Name"]), text(d["Sector"]),
                        "%s %s" % (fmt(d["Entry"]), text(d["Ccy"])), fmt(d["ROI 12M %"], 1), fmt(d["Score"], 1),
                        text(d["Waiting For"]), text(d["Labels"])]))
    out.append(pad([]))
    out.append(pad(["Rules: picks = the engine's merit list in its own order, after the execution gates "
                    "(not held, fundable currency, earnings and ex-dividend dates, sector cap). TP1 = half-way to "
                    "the 12-month target, TP2 = the 12-month target. Not an order: nothing here places a trade."]))
    return out


# ----------------------------------------------------------------------------- #
# Workbook
# ----------------------------------------------------------------------------- #
def _col(n: int) -> str:
    s = ""
    while n > 0:
        n, r = divmod(n - 1, 26)
        s = chr(65 + r) + s
    return s


def _read(book, tab: str, rng: str) -> List[List[Any]]:
    try:
        return book.worksheet(tab).get(rng)
    except Exception as e:  # noqa: BLE001
        if type(e).__name__ == "WorksheetNotFound":
            return []
        raise


def read_source_page(book, tab: str, headers: Optional[Dict[str, List[Any]]] = None) -> List[List[Any]]:
    """Only the columns the plan needs from a source page (one header read, one batch read). headers (1.37.0): the page's own header row is
    left there under its name, for the record of what was read."""
    ws = book.worksheet(tab)
    head = ws.get("A1:EZ8")
    h, col = table_index(head, ("Symbol", "Current Price", "Currency"))
    if headers is not None and h is not None:
        headers[tab] = list(head[h])
    if h is None:
        return []
    names = [n for n in ("Symbol", "Current Price", "Currency", "Sector", "Warnings", "Risk Score", "Target Price",
                         "Last Updated (UTC)",       # 1.5.0: the row's sync time feeds the quote-age check
                         "Forecast Price 1M", "Forecast Price 3M",       # 1.12.0 [HONEST]: the page's promise
                         "Forecast Price 12M",       # 1.40.3 [CAP-BLANK]
                         "Name", "Industry",         # 1.18.0 [GROUP-CAP]: the economic group (Codex P1 on #1134)
                         "Recommendation", "52W High")                   # 1.36.1 [REVOKE-COLUMNS]
             if n in col]
    ranges = ["%s%d:%s" % (_col(col[n] + 1), h + 1, _col(col[n] + 1)) for n in names]
    cols = ws.batch_get(ranges)
    height = max((len(c) for c in cols), default=0)
    grid: List[List[Any]] = []
    for i in range(height):
        grid.append([(c[i][0] if i < len(c) and c[i] else "") for c in cols])
    return grid


def write_grid(book, tab: str, rows: List[List[Any]], width: int, min_rows: int) -> None:
    try:
        ws = book.worksheet(tab)
    except Exception as e:  # noqa: BLE001
        if type(e).__name__ != "WorksheetNotFound":
            raise
        ws = book.add_worksheet(title=tab, rows=max(min_rows, len(rows) + 5), cols=width)
    extent = max(min_rows, len(rows) + 5)
    if getattr(ws, "row_count", extent) < extent:
        ws.resize(rows=extent)
    if getattr(ws, "col_count", width) < width:
        ws.resize(cols=width)
    keep = max(extent, min(getattr(ws, "row_count", extent), MAX_LEDGER_ROWS + 50))
    values = [(list(r) + [""] * width)[:width] for r in rows] + [[""] * width for _ in range(keep - len(rows))]
    ws.update(values=values, range_name="A1:%s%d" % (_col(width), keep), value_input_option="RAW")
    plan_publication.leave_proof(tab, rows)                                # 1.37.0: what this process has put on a producer's page


def main(argv: Optional[Sequence[str]] = None, *, book=None, now: Optional[_dt.datetime] = None,
         sleep=None, capture: Optional[Dict[str, Any]] = None, regime: Optional[Dict[str, Any]] = None,
         closes=None) -> int:
    ap = argparse.ArgumentParser(description="Cut or refresh the frozen Daily Plan.")
    ap.add_argument("--dry-run", action="store_true", help="compute and print, write nothing")
    ap.add_argument("--wait-min", type=int, default=0,
                    help="while today has no plan, look again every 5 minutes for up to this many minutes")
    args = ap.parse_args(list(argv) if argv is not None else None)
    if mode() == "off":
        _out("TFB_DAILY_PLAN=off - nothing to do")
        return 0
    if sleep is None:
        import time as _time
        sleep = _time.sleep
    waited = 0
    while True:
        t = (now + _dt.timedelta(minutes=waited)) if now is not None else None
        code, has_plan = run_once(args.dry_run, book, t, capture, regime, closes)
        if code != 0 or has_plan or waited + 5 > max(0, min(args.wait_min, 180)):
            return code
        _out("no plan yet - looking again in 5 minutes (%d of %d waited)" % (waited, args.wait_min))
        sleep(300)
        waited += 5


def _read_stops(qualified: Sequence[Dict[str, Any]], sources: Dict[str, Dict[str, Any]], k: Dict[str, Any],
                today: _dt.date, now: _dt.datetime) -> Dict[str, Dict[str, Any]]:  # pragma: no cover - network
    """1.28.0 [STOP-MATCH]: the candidates' first stops, from their own daily bars (the Exit Plan's reader)."""
    from scripts import exit_plan as ep  # noqa: PLC0415
    wide = stop_wide(k.get("regime_read"), ep.state_mode(), today, ep.state_from())

    def bars_of(sym: str) -> Sequence[Any]:
        return ep.fetch_bars(ep.yahoo_symbol(sym), ep._default_opener, now.timestamp())[0]

    return pick_stops(qualified, lambda s: text((sources.get(s) or {}).get("ccy")).upper(), k["ccy"], wide, bars_of)


def _read_regime(now: _dt.datetime) -> Dict[str, Any]:  # pragma: no cover - network
    """1.10.0: the live read; any failure is a regime that was not read (the rule is then not applied)."""
    try:
        from scripts import market_regime  # noqa: PLC0415
        return market_regime.read(now)
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "why": type(e).__name__}


def run_once(dry_run: bool, book=None, now: Optional[_dt.datetime] = None,
             capture: Optional[Dict[str, Any]] = None, regime: Optional[Dict[str, Any]] = None,
             closes=None) -> Tuple[int, bool]:
    """One look at the workbook: cut today's plan if there is none, else refresh its status."""
    write = mode() == "on" and not dry_run
    given = now
    now = now or _NOW()
    clock = lambda: given or _NOW()  # noqa: E731 - 1.37.0: a look ends later than it begins
    k = knobs()
    today = now.astimezone(RIYADH).date()
    stamp = riyadh_str(now)
    own_book = book is None                                          # 1.7.0: only a live run reads the capture
    if book is None:
        from scripts.run_calendar_sync import _open_book  # noqa: PLC0415
        try:
            from scripts import sheets_quota  # noqa: PLC0415
            book = sheets_quota.call(_open_book, _SLEEP, _out, "opening the workbook")   # 1.10.3
        except Exception as e:  # noqa: BLE001
            _out("ERROR: cannot open workbook: %s%s" % (type(e).__name__, _status_of(e)))
            return 2, False
    for attempt in range(1, READ_ATTEMPTS + 1):
        try:
            board = book.worksheet(PAGE).get("A1:AZ120")
            own_headers: Dict[str, List[Any]] = {}
            grids = [read_source_page(book, t, own_headers) for t in SOURCE_PAGES]
            events = [_read(book, t, "A1:J") for t in ("Calendar_Events", "Dividend_Events")]      # 1.37.0: to the last row, however many
            cal = read_calendar(events[0], events[1], today)
            lot_grid = _read(book, "_Portfolio_CostBasis", "A1:Z")
            lots = read_ledger_lots(lot_grid, today, k["cooldown"])
            ledger_grid = _read(book, LEDGER_TAB, "A1:%s%d" % (_col(len(LEDGER_HEADERS)), MAX_LEDGER_ROWS + 1))
            ledger = parse_ledger(ledger_grid)
            break
        except Exception as e:  # noqa: BLE001
            missing = type(e).__name__ == "WorksheetNotFound"
            if missing or attempt == READ_ATTEMPTS:
                _out("ERROR: cannot read the workbook: %s; nothing written" % type(e).__name__)
                return 2, False
            from scripts.sheets_quota import wait_for_transient  # noqa: PLC0415
            wait = wait_for_transient(e, attempt) or READ_RETRY_S      # 1.10.2: the quota is counted per minute
            _out("read failed (%s) - attempt %d of %d, retrying in %d s" % (
                type(e).__name__, attempt, READ_ATTEMPTS, wait))
            _SLEEP(wait)
    tables: Dict[str, Any] = {}
    if k.get("publication"):                                          # 1.37.0 [PUBLICATION]: what every look rests on, the cut's and the later ones
        tables = {t: plan_publication.table_state(t, g or [], own_headers.get(t)) for t, g in [*zip(SOURCE_PAGES, grids), ("Calendar_Events", events[0]),
                                                                                             ("Dividend_Events", events[1]), ("_Portfolio_CostBasis", lot_grid)]}
    sources = read_sources(grids)
    day = today.isoformat()
    today_rows = [d for d in ledger if text(d["Plan Date"]) == day]
    older = [d for d in ledger if text(d["Plan Date"]) != day and parse_date(d["Plan Date"]) is not None
             and (today - parse_date(d["Plan Date"])).days <= LEDGER_KEEP_DAYS]
    prev_dates = sorted({text(d["Plan Date"]) for d in older})
    prev_day = prev_dates[-1] if prev_dates else ""
    # 1.38.0 (P1-1 to P1-3 of ChatGPT's review of a66133c9; its rulings A to C): with the publication record on, a name keeps its place
    # and its size only by the PROVED decision of the scheduled session before this plan day (decision_receipt.preceding_session - a
    # weekend's own look gives nothing, and no missed session is bridged): the first receipt that was sealed for the PRIMARY list on whole
    # evidence, less the purchases that were proved withdrawn before the open, as the receipt's own step left it in the workbook from its
    # store (plan_publication.PROVED_TAB, rights()). A pick of the rebound list gives the primary list nothing; the size that is kept is
    # the sealed one, whatever the ledger shows since; and a row of the ledger alone is no right. What the cut kept, by which receipt,
    # and what it left out, is in the record of the cut, and the day's receipt holds it to the store. With the record of the cut off
    # there is no such word to read, and the rule is the ledger's last day, as it was.
    rights: Optional[Dict[str, float]] = None
    retention: Dict[str, Any] = {}
    eve_cut = False                                                   # did the plan cut the calendar day before (its record still in the tab)?
    if k.get("evidence"):
        from scripts import decision_receipt  # noqa: PLC0415
        from scripts import sheets_quota as _quota  # noqa: PLC0415
        session_before = decision_receipt.preceding_session(today)
        prev_day = session_before.isoformat() if session_before else ""
        root_ = Path(__file__).resolve().parents[1]
        klass = decision_receipt.klass_of(decision_receipt.registry_stamp(root_), root_, today)
        try:
            proved = plan_publication.proved_entry(plan_publication.proved_read(_quota.call(
                lambda: _read(book, plan_publication.PROVED_TAB, plan_publication.PROVED_RANGE), _SLEEP, _out, "reading the proved decision of the session before") or []), prev_day, klass)
            rights, why_not = plan_publication.rights(proved, "primary")
        except Exception as e:  # noqa: BLE001 - a decision that was not read gives no right (a quota answer is waited out first)
            proved, rights, why_not = None, {}, "the proved decisions were not read (%s)" % type(e).__name__
        by = (((proved or {}).get("sources") or {}).get("primary") or {}) if rights else {}
        retention = {"session": prev_day or None, "class": klass, "source": "primary", "receipt_id": by.get("receipt_id"), "sha256": by.get("sha256"),
                     "why": why_not, "rights": dict(rights)}
        try:
            eve = plan_publication.read(_quota.call(lambda: _read(book, plan_publication.TAB, "A1:D60"), _SLEEP, _out, "reading the record of the plan day before") or [])
            eve_cut = bool(eve) and eve.get("plan_date") == (today - _dt.timedelta(days=1)).isoformat()
        except Exception:  # noqa: BLE001 - the confirm rule then reads the ledger alone, as it did
            eve_cut = False
    prev_picks = [text(d["Symbol"]) for d in older if prev_day and text(d["Plan Date"]) == prev_day
                  and text(d["Kind"]) == "PICK" and text(d["Status"]) != "EXECUTED"]
    prior_sizes = {text(d["Symbol"]).upper(): num(d.get("Qty")) for d in older                # 1.16.0 [KEEP-SIZE]
                   if prev_day and text(d["Plan Date"]) == prev_day and text(d["Kind"]) == "PICK"
                   and text(d["Status"]) != "EXECUTED" and (num(d.get("Qty")) or 0) > 0}
    if rights is not None:
        # P1-1 and P1-2 of da2b4d5e: what the ledger of that session makes of each right - ONE row for the name, a pick of the main
        # list, with a status that the plan writes. OPEN and WAIT keep the place; EXECUTED and INVALIDATED drop it, with the reason;
        # anything else contradicts the proved decision, and the list decides nothing today (plan_publication.kept_of, technical).
        of_session = [d for d in older if text(d["Plan Date"]) == prev_day]
        seen_rows = decision_receipt.ledger_facts(of_session, rights)
        ledger_qty = {text(d["Symbol"]).upper(): num(d.get("Qty")) for d in of_session}
        kept_names, dropped_names, kept_fault = plan_publication.kept_of(rights, seen_rows)
        prev_picks, prior_sizes = sorted(kept_names), dict(kept_names)
        differs = sorted(s for s in kept_names if ledger_qty.get(s) != kept_names[s])      # the ledger's quantity is not the sealed one: the sealed one is kept (P1-3 of a66133c9)
        retention.update(names=dict(kept_names), dropped=dropped_names, rows=seen_rows, fault=kept_fault, ledger_differs=differs)
        _out("kept picks: %d name(s) of the session before carry their place and their sealed size over%s%s%s%s" % (
            len(prev_picks), " (the ledger's quantity of %d of them is not the sealed one)" % len(differs) if differs else "",
            "; %d right(s) dropped (%s)" % (len(dropped_names), "; ".join("%d: %s" % (list(dropped_names.values()).count(w), w) for w in sorted(set(dropped_names.values())))) if dropped_names else "",
            " - %s" % retention["why"] if retention["why"] else "", " - LEDGER AGAINST THE PROVED DECISION: %s" % kept_fault if kept_fault else ""))
    # 1.38.0 (P1-1 of fa11e129): a day of a list that was technical gave no recommendation. Its names are DIAGNOSTIC rows, so they are no
    # previous picks and keep no size (both read Kind PICK); and no row under the technical label counts as a day on which a name was
    # listed - the day stands in the history as one on which nothing was, as the confirm rule reads a day without the name
    history: Dict[str, List[str]] = {}                                # 1.18.0 [CONFIRM]: plan day -> names listed
    for d in older:
        pday = parse_date(d["Plan Date"])
        if pday is not None and text(d["Symbol"]):
            names = history.setdefault(pday.isoformat(), [])
            if text(d["Kind"]) != plan_publication.DIAGNOSTIC and not plan_publication.is_technical(d.get("Labels")):
                names.append(text(d["Symbol"]).upper())
    if eve_cut:
        history.setdefault((today - _dt.timedelta(days=1)).isoformat(), [])      # the day before was cut and its ledger holds no row: a day on which nothing was listed
    info: Dict[str, Any] = {}
    reb_seen: Dict[str, Any] = {}                                     # 1.37.0 [PUBLICATION]: what became of the second source's page
    cut_kind, at_cut = "", {}                                         # 1.37.0 [PUBLICATION]: what this run decided (cut | empty), on what
    state = board_state(board, now)
    if today_rows:
        _out("plan of %s exists (%d rows) - frozen; refreshing the status only" % (day, len(today_rows)))
    else:
        hour = now.astimezone(RIYADH).hour + now.astimezone(RIYADH).minute / 60.0
        quality = "VERIFIED" if state["verified"] else "UNVERIFIED"
        if hour < k["cut_h"]:                                   # 1.3.0: wait for the morning sync
            info["no_picks"] = ("No plan yet today: the plan is cut from %02d:00 Riyadh, after the morning sync."
                                % int(k["cut_h"]))
        elif not (state["finished"] and state["today"]):
            info["no_picks"] = "No plan yet today: %s." % state["reason"]
        elif quality != "VERIFIED" and hour < k["unverified_h"]:
            info["no_picks"] = ("No plan yet today: the main page's source pages are not verified (%s); an "
                                "unverified cut is allowed from %02d:00." % (state["output"], int(k["unverified_h"])))
        else:
            # 1.38.0 (P1-10 of 5b57d31b): ONE instant for the cut - the time that the record keeps as the cut's, to the second as it keeps
            # it. Everything that the cut measures a time against is measured at it: the age of the forecast record, of the calendar and
            # of each earnings answer (the receipt measures those again at the same instant: plan_publication.technical), the broker's
            # capture, the market's state, the stops and the sector watch. A look that began inside a limit and cut past it is past it.
            cut_moment = _dt.datetime.strptime(plan_publication.stamp(clock()), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
            qualified = read_qualified(board)
            panel_cash = num(panel_value(board, "Cash Available (SAR)")) or 0.0
            snap, snap_at = None, ""
            if k.get("cash_source", "ibkr") != "panel":                      # 1.6.0: the cash ledger's own figure
                try:
                    snap, snap_at = snapshot_cash(_read(book, "_Cash_Snapshot", "A1:G2000"))
                except Exception as e:  # noqa: BLE001 - the panel figure stands
                    _out("cash snapshot not read (%s): sizing from the panel" % type(e).__name__)
            ibkr_cash, ibkr_why, cap = None, "", None
            if k.get("cash_source", "ibkr") == "ibkr":                       # 1.7.0: the broker's own figure
                cap = capture
                if cap is None and own_book:
                    from scripts import ibkr_capture  # noqa: PLC0415
                    cap = ibkr_capture.latest(cut_moment, out=_out)
                ibkr_cash, ibkr_why = capture_cash(cap, k.get("ibkr_max_h", 30.0), cut_moment, k.get("day_order", False))
                if ibkr_cash is None:
                    _out("IBKR capture not used for sizing: %s" % ibkr_why)
            # 1.9.0: a capture was looked for and gave no usable figure. cap is None when nothing was looked for;
            # a live run with the reader off or not set up (Codex P2, #993) has nothing to wait for either.
            looked = cap is not None and (capture is not None or capture_expected())
            no_broker = looked and ibkr_cash is None and k.get("ibkr_wait_h", 0) > 0
            cash, cash_from = sizing_cash(panel_cash, snap, k.get("cash_source", "ibkr"), ibkr_cash)
            mps = sector_day_cap(num(panel_value(board, "T10: Max Per Sector")), k.get("sector_day_max", 0))
            waits = no_broker and hour < k["ibkr_wait_h"]
            plan = None
            if waits:
                info["no_picks"] = ("No plan yet today: waiting for the broker's cash figure (%s). The plan is cut "
                                    "when an IBKR capture arrives, or from %02d:00 Riyadh without it."
                                    % (ibkr_why, int(k["ibkr_wait_h"])))
            else:
                _out("cash for sizing: from the %s | snapshot %s" % (             # no amount in the run log
                    cash_from, snap_at if snap is not None else "not read"))
                _out(rules_line(k, mps))                                 # 1.30.0 [SECTOR-DAY]
                reg = None
                if k.get("regime_mode", "off") != "off" or k.get("state_mode", "off") != "off":
                    reg = regime if regime is not None else _read_regime(cut_moment)   # one read per cut for both rules
                if k.get("state_mode", "off") != "off":                  # 1.27.0 [STATE]
                    k["state"] = state_rule(reg, k["state_mode"], k["regime_ccy"], k["state_half_pct"],
                                            k["state_shock_picks"], k["state_deep_pct"], k["ev_risk_max_calm"],
                                            k["ev_risk_max"], k.get("state_deep_rise_pct", 100.0),
                                            k.get("state_unread", "ignore"))
                    _out("%s%s - %s" % (k["state"]["note"], (": " + k["state"]["words"]) if k["state"]["words"]
                                        else "", k["state_mode"]))
                if k.get("regime_mode", "off") != "off":                 # 1.10.0 [REGIME]: one read per cut
                    k["regime"] = regime_rule(reg, k["regime_mode"], k["regime_block"], k["regime_ccy"],
                                              k.get("regime_watch", ()))
                    _out(k["regime"]["note"] + (" - %s" % k["regime_mode"] if k["regime"]["blocks"] else ""))
                if k.get("honest", "off") != "off" or profit_needs_record(k):   # 1.12.0 [HONEST]; 1.24.0: the test
                    try:
                        rec_grid = _read(book, RECORD_TAB, "A1:Z400")
                        k["record_state"] = plan_publication.record_state(rec_grid or [], cut_moment)
                        # 1.38.0 (P1-3 of fa11e129): a rule that decides reads the very rows that were judged whole - never a second parse
                        k["record"] = k["record_state"]["table"] if k["record_state"]["whole"] else read_record(rec_grid)
                    except Exception as e:  # noqa: BLE001 - the labels are left out; the cut goes on
                        k["record"] = {}
                        k["record_state"] = {"whole": False, "why": "the %s tab was not read (%s)" % (RECORD_TAB, type(e).__name__), "faults": [], "table": {}}
                        _out("honest %s: the %s tab was not read (%s%s)" % (k["honest"], RECORD_TAB,
                                                                          type(e).__name__, _status_of(e)))
                    # 1.38.0 [SELECTION-EVIDENCE]: a record that a rule needs and that is not whole is not used at all
                    if record_needed(k) and not k["record_state"]["whole"]:
                        k["record"], k["record_fault"] = {}, text(k["record_state"].get("why")) or "not whole"
                        _out("FORECAST RECORD NOT WHOLE (%s): the record rule and the profit test are not applied, the picks say "
                             "so, and the day of a source that needs the record is no decision of record" % k["record_fault"])
                    elif record_needed(k):
                        _out("forecast record whole: built %s (%s h before the cut), scored through %s (%s US session(s) behind), %d row(s)" % (
                            k["record_state"].get("built"), k["record_state"].get("age_h"), k["record_state"].get("through"),
                            k["record_state"].get("sessions_behind"), k["record_state"].get("rows") or 0))
                made_by, begun = None, None                            # ruling i on 5b57d31b: the calendar's own run, by its record
                if k.get("evidence"):
                    made_by, begun = read_calendar_run(book)             # 1.40.1 [FAILED-PUBLICATION]
                k["earnings"], k["calendar"] = read_earnings(events[0]), dict(plan_publication.calendar_state(events[0], cut_moment, made_by, PAGE, begun), earn_days=k["earn_days"])      # 1.38.0
                if k.get("loss_limit", "off") != "off":                  # 1.19.0 [LOSS-LIMIT]: one read per cut
                    try:
                        twr = read_twr(_read(book, NAV_TAB, "A1:B3000"))
                    except Exception as e:  # noqa: BLE001 - a rule that cannot be read is not applied; the cut goes on
                        twr = []
                        _out("loss limit %s: the %s tab was not read (%s%s)" % (k["loss_limit"], NAV_TAB,
                                                                              type(e).__name__, _status_of(e)))
                    k["loss"] = loss_limit_rule(twr, today, k["loss_limit"], k["loss_window_d"],
                                                k["loss_window_pct"], k["loss_dd_pct"], k["loss_max_age_d"])
                k["plan_date"], k["cut_at"] = today, cut_moment     # 1.15.0 [EXDIV-SHIFT]: each listing's session; 1.38.0: the cut's one instant
                if k.get("evidence"):                                # 1.40.0 [DIVIDEND-EVIDENCE]: once, before any rule or price of the cut reads a dividend
                    k["dividends"] = dividends_read(qualified, sources, cal, k, dividend_rows(events[1]))
                k["retention"] = retention
                if k.get("stop_match") == "on":                          # 1.28.0 [STOP-MATCH]: one read per cut
                    if reg is None:                                      # the wide band needs the market's state
                        reg = regime if regime is not None else _read_regime(cut_moment)
                    k["regime_read"] = reg
                    k["stop_by"] = _read_stops(qualified, sources, k, today, cut_moment)
                    sb = k["stop_by"]
                    _out("stop match on: %d candidate(s) take the Exit Plan's first stop (%d wide, %d not read: the "
                         "top of the band)" % (len(sb), sum(1 for v in sb.values() if v["wide"]),
                                                sum(1 for v in sb.values() if not v["read"])))
                k["prior_sizes"] = prior_sizes                       # 1.16.0 [KEEP-SIZE]
                k["confirm_history"] = history                       # 1.18.0 [CONFIRM]
                if k.get("reentry_basis", "price") == "profit":            # 1.24.0 [PROFIT-TEST]: the entries
                    k["entry_reads"] = entry_reads(older)
                plan = decide(qualified, sources, cal, lots, cash, mps, k, prior_picks=prev_picks)
                if k.get("trial") == "observe":                          # 1.35.0 [TRIAL]: counts only in the log
                    try:
                        tr = trial_arms(plan, qualified, sources, cal, lots, cash, mps, k, prev_picks)
                        _out("upside trial observe: " + "; ".join(
                            "at %d %%: %s" % (lim, "%d name(s)" % n if n >= 0 else "the pass failed")
                            for lim, n in sorted(tr.items())))
                    except Exception as e:  # noqa: BLE001 - the plan is never lost to the trial
                        _out("upside trial observe: failed (%s) - the plan is cut without it" % type(e).__name__)
                if k.get("rebound", "off") != "off":                     # 1.31.0 [REBOUND]: the second source
                    try:
                        reb_grid = _read(book, REBOUND_TAB, "A1:P60")
                        reb = read_rebound(reb_grid)
                        reb_seen.update(grid=reb_grid, read=[x["symbol"] for x in reb["rows"]], cut=reb["cut"])
                        reb_seen["asked"] = [x["symbol"] for x in reb["rows"]][: max(1, int(k.get("rebound_top", 5)))]
                    except Exception as e:  # noqa: BLE001 - a list that cannot be read is not bought; the cut goes on
                        reb = {"cut": None, "rows": [], "why": "the %s tab was not read (%s%s)" % (
                            REBOUND_TAB, type(e).__name__, _status_of(e))}
                    if k.get("publication") and "grid" in reb_seen:      # 1.37.0: who made the page that is read here; it never costs a purchase
                        try:
                            reb_seen["producer"] = plan_publication.read_producer(_read(book, plan_publication.producer_tab("rebound_watch"), "A1:C2") or [], "rebound_watch")
                        except Exception as e:  # noqa: BLE001
                            _out("publication record: the run that made the %s page was not read (%s)" % (REBOUND_TAB, type(e).__name__))
                    n_own = len(plan["picks"])
                    try:
                        second = second_source(plan, reb, sources, cal, lots, cash, mps, k, today,
                                               (lambda rows: _read_stops(rows, sources, k, today, cut_moment))
                                               if k.get("stop_match") == "on" else None)
                        _out(second["line"])
                        reb_seen["done"], reb_seen["tried"] = True, int(second.get("tried") or 0)
                        reb_seen["judged"] = second.get("judged") or []       # 1.38.0: as decide() read them, for the record of the cut
                    except Exception as e:  # noqa: BLE001 - the engine's own plan is never lost to the second source
                        del plan["picks"][n_own:]
                        _out("rebound source on: failed (%s) - the plan is cut without it" % type(e).__name__)
                cf, gp, rd = plan.get("confirm") or {}, plan.get("group_cap") or {}, plan.get("ready") or {}
                if cf.get("mode", "off") != "off":                     # 1.18.0: counts only
                    _out("confirm %s: %d of %d new candidate(s) short of %d market session(s); the ledger holds "
                         "%d plan day(s)" % (cf["mode"], cf["short"], cf["of"], cf["need"], len(history)))
                if gp.get("mode", "off") != "off":
                    _out("group cap %s: %d name(s) at or over the %s%% limit" % (
                        gp["mode"], gp["over"], fmt(k.get("group_max", 30), 0)))
                if rd.get("mode", "off") != "off":
                    _out("ready %s: %d of %d pick(s) not ready" % (rd["mode"], rd["not_ready"], rd["picks"]))
                lc = plan.get("lot_at_cost") or {}
                if lc.get("mode", "off") != "off":                     # 1.20.0: counts only - no figure, no symbol
                    _out("lot at cost %s: %d holding(s) with no market value at the cut%s; %d could not be valued" % (
                        lc["mode"], lc["lots"], " counted at cost" if lc["mode"] == "on" else "", lc["unpriced"]))
                cc, rn = plan.get("choice") or {}, plan.get("reentry") or {}
                if cc.get("mode", "off") != "off":                     # 1.21.0: counts only - no symbol
                    _out("choice %s: %d of %d qualified name(s) could be bought today; %d held, %d inside the "
                         "cool-down, %d not fundable, %d held by another rule" % (
                             cc["mode"], cc["could"], cc["qualified"], cc["held"], cc["cooldown"], cc["currency"],
                             cc["other"]))
                if rn.get("mode", "off") != "off":
                    _out("re-entry %s: %d of %d pick(s) were held and sold before; %d qualified name(s) in all" % (
                        rn["mode"], rn["picks"], len(plan["picks"]), rn["names"]))
                sw = plan.get("seat_wait") or {}
                if sw.get("mode", "off") != "off":                     # 1.23.0: counts only - no symbol
                    _out("seat wait %s: %d qualified name(s) on a main-page seat not sized yet; %d of them a pick "
                         "today" % (sw["mode"], sw["names"], sw["picks"]))
                rt = plan.get("reentry_test") or {}
                if rt.get("mode", "off") != "off":                     # 1.22.0: counts only - no symbol, no price
                    _out("re-entry test %s%s: %d name(s) back after a loss; %d passed, %d not passed, %d not read; "
                         "%d pick(s) today did not pass" % (
                             rt["mode"], " (chance of profit)" if rt.get("basis") == "profit" else "", rt["names"],
                             rt["passed"], rt["failed"], rt["unread"], rt["picks_failed"]))
                co = plan.get("cost") or {}
                if co.get("mode", "off") != "off":                     # 1.25.0: counts and the limit - no symbol,
                    _out("cost %s: %d pick(s) read against the %s%% round-trip commission limit; %d %s; %d "   # no amount
                         "qualified name(s) priced under the per-share floor; %d pick(s) not read" % (
                             co["mode"], co["picks"], fmt(co["limit"]), co["over"],
                             "would wait" if co["mode"] == "observe" else "left out by it", co["price_low"],
                             co["unread"]))
                ls = k.get("loss") or {}
                if ls.get("mode", "off") != "off":                     # 1.19.0: the state and a count, no figure
                    hit = (sum(1 for c in plan["pipeline"] if text(c.get("waiting")).startswith("loss limit:"))
                           if ls["mode"] == "on" else
                           sum(1 for c in plan["picks"] + plan["pipeline"]
                               if any(text(x).startswith("[observe] loss limit:") for x in c["labels"])))
                    _out("loss limit %s: %s; %d name(s) %s" % (ls["mode"], LOSS_STATES.get(ls["state"], ls["state"]),
                                                              hit, "held" if ls["mode"] == "on" else "labelled"))
                    if ls["state"] == "not_read":                      # a rule that could not be applied is said
                        for c in plan["picks"]:
                            c["labels"].append(ls["note"])
                kz = plan.get("keep_size") or {}
                if kz.get("mode", "off") != "off":                     # 1.16.0 [KEEP-SIZE]: counts only
                    _out("keep-size %s: %s" % (kz["mode"], "%d kept pick(s), %d size(s) would differ, %d new pick(s) "
                                               "would wait" % (kz["kept"], kz["changed"], kz["wait"])
                                               if kz.get("applies") else "not applied (%s)" % kz.get("why")))
                if k.get("honest", "off") != "off":
                    _out(honest_line(plan["picks"] + plan["pipeline"], k.get("record") or {}, k["honest"]))
                rk = plan.get("ranker") or {}
                if rk.get("mode", "engine") != "engine":                 # 1.11.0 [RANKER]: counts only
                    line = "ranker %s: %d of %d candidate(s) carry an analyst upside" % (
                        rk["mode"], rk["with_upside"], rk["candidates"])
                    if rk["mode"] == "observe":
                        same = len(set(rk["alt"]) & {c["symbol"] for c in plan["picks"]})
                        line += ("; the upside arm would buy %d name(s) under the plan's cash and sector checks, "
                                 "%d of them among today's %d pick(s)") % (
                            len(rk["alt"]), same, len(plan["picks"]))
                    _out(line)
                if (k.get("regime") or {}).get("watch"):                 # 1.17.0 [REGIME-WATCH]: counts only
                    _out("regime watch: %d of %d pick(s) labelled" % (
                        sum(1 for c in plan["picks"] if c["ccy"] in k["regime"]["ccy"]), len(plan["picks"])))
                if k.get("sector_watch", "off") != "off":                 # 1.17.0 [SECTOR-WATCH]
                    try:
                        sw = sector_watch_read(_read(book, NEWS_GATE_TAB, "A2:D"), cut_moment)
                    except Exception as e:  # noqa: BLE001 - the label is left out; the cut goes on
                        sw = None
                        _out("sector watch: %s was not read (%s)" % (NEWS_GATE_TAB, type(e).__name__))
                    hit = [c for c in plan["picks"] + plan["pipeline"]
                           if sw and sector_key(c.get("sector")) == sw["sector"]]
                    for c in hit:
                        c["labels"].append(sw["label"])
                    _out("sector watch: %s" % ("%s, %d pick(s) and %d pipeline name(s) labelled" % (
                        sw["sector"], sum(1 for c in hit if c in plan["picks"]),
                        sum(1 for c in hit if c not in plan["picks"])) if sw else "none standing"))
                if k.get("group_strength", "off") != "off" and (closes is not None or own_book):   # 1.17.0
                    read = closes or (lambda y: _read_closes(y, cut_moment))
                    secs = sorted({sector_key(c.get("sector")) for c in plan["picks"]
                                   if c["ccy"] == "USD" and sector_key(c.get("sector")) in SECTOR_FUNDS})
                    spy = read("SPY") if secs else []
                    lbl = {s: group_strength(s, SECTOR_FUNDS[s], read(SECTOR_FUNDS[s]), spy) for s in secs}
                    for c in plan["picks"]:
                        got = lbl.get(sector_key(c.get("sector"))) if c["ccy"] == "USD" else ""
                        if got:
                            c["labels"].append(got)
                    _out("group strength: %d of %d pick sector(s) trail the S&P 500 fund" % (
                        sum(1 for v in lbl.values() if v), len(secs)))
                if k.get("record_fault"):                  # 1.38.0 [SELECTION-EVIDENCE]: a rule that could not be applied is said
                    for c in plan["picks"]:
                        c["labels"].append("the forecast record was not whole (%s): the record rule and the profit test were not "
                                           "applied to this cut" % k["record_fault"])
                earned = [c["earn"] for c in plan["picks"] + plan["pipeline"] if c.get("earn")]
                if k.get("evidence"):
                    _out("earnings evidence: calendar %s row(s), last run %s (%s; %s); of %d name(s) of the main list %s; %d not eligible by rule, "
                         "%d without an answer that was due (%d of them had to be judged)" % (
                             k["calendar"].get("rows"), k["calendar"].get("newest") or "not said",
                             "fresh" if k["calendar"].get("fresh") else text(k["calendar"].get("why")) or "not fresh",
                             "shown to be the whole work of one run" if k["calendar"].get("complete") else "not shown whole: %s" % (text(k["calendar"].get("complete_why")) or "not said"),
                             len(earned),
                             ", ".join("%d %s" % (sum(1 for e in earned if e["state"] == st_), st_) for st_ in EARN_STATES),
                             sum(1 for e in earned if e["state"] == "UNKNOWN" and not e["eligible"] and not e["failed"]),
                             sum(1 for e in earned if e["failed"]), sum(1 for e in earned if e["failed"] and e["needed"])))
                paying = [c["divd"] for c in plan["picks"] + plan["pipeline"] if c.get("divd")]
                if k.get("evidence"):
                    _out("dividend evidence: of %d name(s) of the main list %s; %d wait by rule, %d without an answer that was due (%d of them had to be judged)" % (
                        len(paying), ", ".join("%d %s" % (sum(1 for d in paying if d["state"] == st_), st_) for st_ in DIV_STATES),
                        sum(1 for d in paying if not d["eligible"] and not d["failed"]), sum(1 for d in paying if d["failed"]),
                        sum(1 for d in paying if d["failed"] and d["needed"])))
                if text((k.get("regime") or {}).get("note")).startswith("market regime not read"):
                    for c in plan["picks"]:                # 1.10.0: a rule that could not be applied is said
                        c["labels"].append(k["regime"]["note"])
                if no_broker:                              # cut on the 1.6.0 rule: the plan says so
                    note = "cash from the %s, not the broker (%s)" % (
                        "cash ledger" if cash_from.startswith("snapshot") else "typed cash cell", ibkr_why)
                    for c in plan["picks"]:
                        c["labels"].append(note)
                    for c in plan["pipeline"]:
                        if text(c.get("waiting")).startswith("cash:"):
                            c["waiting"] = "%s · %s" % (c["waiting"], note)
            technical: Dict[str, str] = {}                               # 1.38.0 (P1-1 of fa11e129): the lists whose day is technical, and why
            if plan is not None and k.get("publication"):                # 1.37.0: before the live prices are laid over these
                names = [c["symbol"] for c in plan["picks"] + plan["pipeline"]]
                judged = {text(c["symbol"]).upper(): c for c in plan["picks"] + plan["pipeline"] if not c.get("rebound")}      # 1.38.0: as decide() read them
                judged2 = {text(c["symbol"]).upper(): c for c in reb_seen.get("judged") or []}                                # and the second pass
                at_cut = {"at": plan_publication.stamp(cut_moment), "sources": {
                              "primary": plan_publication.board_state(board, QUAL_TITLE, [q["symbol"] for q in qualified]), "rebound_list": rebound_evidence(k, reb_seen)},
                          "considered": {"primary": evidence_of([q["symbol"] for q in qualified], sources, cal, judged, k),
                                         "rebound_list": evidence_of(reb_seen.get("asked") or [], sources, cal, judged2, k)},
                          "evidence": cut_evidence(k, [q["symbol"] for q in qualified], reb_seen),
                          "tables": tables,
                          "sizing": {"names": sealed_entries(evidence_of(names, sources, cal), plan["picks"] + plan["pipeline"], sources, cal, k), "quote_max_h": k.get("quote_max_h"), "cash": cash_evidence(
                              cash, cash_from, num(panel_value(board, "Cash Available (SAR)")), snap, snap_at, cap, ibkr_why)}}
                at_cut["disposition"] = plan_publication.technical(dict(at_cut, quality=quality))
                technical = {src_: why for src_, why in at_cut["disposition"].items() if why}
                for src_, why in technical.items():                      # words of rules and tables: no symbol, no amount
                    n_diag = sum(1 for c in plan["picks"] if ("rebound_list" if c.get("rebound") else "primary") == src_)
                    _out("TECHNICAL DAY of the %s: %s - %d name(s) it would have picked are written as %s rows: no pick, no size, no kept "
                         "pick tomorrow" % (plan_publication.LISTS.get(src_, src_), why, n_diag, plan_publication.DIAGNOSTIC))
            if plan is None:
                pass
            elif not qualified and not plan["picks"]:                    # 1.37.0: a purchase of the rebound list is a plan too
                info["no_picks"] = "No plan yet today: the main page lists no qualified name."
                cut_kind = "empty" if quality == "VERIFIED" else ""  # 1.37.0: at_cut says whether its table was whole and empty
            else:
                rows = ledger_rows(plan, day, riyadh_str(cut_moment), state["run_at"], quality, technical)      # P1-8 of a66133c9: the cut's one instant, not the run's start
                cut_kind = "cut" if rows else "empty"
                today_rows = [{LEDGER_HEADERS[i]: r[i] for i in range(len(LEDGER_HEADERS))} for r in rows]
                at_cut["rows"] = [list(r)[:plan_publication.COLUMNS] for r in rows]      # 1.37.0: as decided, before any status
                # 1.7.0: the account's totals stay out of the run log (the repository's logs are public)
                n_diag = sum(1 for r in rows if r[4] == plan_publication.DIAGNOSTIC)      # 1.38.0: a technical list's names are no picks
                _out("CUT %s from the render of %s (%s): %d pick(s), %s%d in the pipeline | cash from the %s" % (
                    day, state["run_at"], quality, len(plan["picks"]) - n_diag, ("%d shown as diagnostic, " % n_diag) if n_diag else "",
                    len(plan["pipeline"]), cash_from))
    if today_rows:
        live = live_overlay(today_rows, sources) if k["live"] else {}
        if live and log_detail():
            _out("live prices for %s" % ", ".join("%s %s" % (s, fmt((sources.get(s) or {}).get("price")))
                                                  for s in sorted(live)))
        elif live:
            _out("live prices for %d plan row(s)" % len(live))                       # 1.10.2 [LOG-PRIVACY]
        if k.get("revoke") == "on" and k.get("revoke_report"):                  # 1.34.0: a blind rule says so
            fault = report_reader_fault()
            if fault:
                _out("WARNING: the fresh-report rule reads nothing in this run - %s; no pick is withdrawn by it" % fault)
        revoke = revocations(today_rows, sources, k, today, now)                # 1.32.0 [REVOKE]
        if revoke:
            _out("revoke: %d pick(s) withdrawn after the cut" % len(revoke))     # counts only: the logs are public
        used_at = clock()                                                       # 1.37.0: no price of this look may be of a later time
        unsaid = unsaid_lots(lot_grid, [text(d["Symbol"]).upper() for d in today_rows if text(d["Kind"]) == "PICK"], today)      # 1.40.1: before anything is said to be bought
        refresh_status(today_rows, sources, cal, lots["held"], today, k["earn_days"], stamp, live,
                       now=now, max_age_h=k["quote_max_h"], need_time=k["quote_time"],
                       ticket=k["ticket"], future_min=k["quote_future_min"], revoke=revoke,    # 1.26.0
                       fill_wins=bool(k.get("fill_wins")), unsaid=unsaid)                      # 1.34.0
        first = today_rows[0]
        info["headline"] = "Plan of %s · cut %s Riyadh from the main page's render of %s (%s) · status " \
                           "checked %s" % (day, text(first["Cut At (Riyadh)"]), text(first["Source Render"]),
                                           text(first["Cut Quality"]), stamp)
        info["money"] = money_line(today_rows, "each stop is the Exit Plan's first stop for the pick"
                                   if k.get("stop_match") == "on" else "stop %s%% under the entry" % fmt(k["stop_pct"], 0))
    else:
        used_at, unsaid = clock(), []
        info["headline"] = "Plan of %s · not cut yet · checked %s Riyadh" % (day, stamp)
        _out(info.get("no_picks", "no plan"))
    detail = log_detail()                                                            # 1.10.2 [LOG-PRIVACY]
    picks_now = [d for d in today_rows if text(d["Kind"]) == "PICK"]
    for i, d in enumerate(picks_now, 1):
        if detail:
            _out("  PICK %s qty %s entry %s stop %s -> %s (%s)" % (
                text(d["Symbol"]), fmt(d["Qty"], 0), fmt(d["Entry"]), fmt(d["Stop"]), text(d["Status"]),
                text(d["Status Reason"])))
        else:
            _out("  plan pick %d of %d: %s" % (i, len(picks_now), text(d["Status"]) or "-"))
    info["previous_date"] = prev_day
    if prev_picks:
        # Read the lot facts directly so the optional fill annotation never drives the display.
        purchases = bought_lots(lot_grid)
        info["previous_status"] = {
            text(d["Symbol"]): text(d["Status"]) for d in older
            if text(d["Plan Date"]) == info["previous_date"] and text(d["Kind"]) == "PICK"
        }
        info["closed_previous"] = {
            text(d["Symbol"]) for d in older
            if text(d["Plan Date"]) == info["previous_date"] and text(d["Kind"]) == "PICK"
            and (text(d["Status"]) == "INVALIDATED"
                 or (text(d["Symbol"]).upper(), info["previous_date"]) in purchases)
        }
    page = page_rows(today_rows, prev_picks, info)
    if not write:
        _out("%s - nothing written" % ("dry run" if dry_run else "observe"))
        return 0, bool(today_rows)
    # 1.35.1 [FILL-NOTE]: after every decision of this run is made - the note changes no status and nothing reads it
    noted = fill_notes(older, bought_lots(lot_grid)) if k.get("fill_note", "on") == "on" else 0
    _out("fill notes (1.35.1): %d earlier pick(s) newly noted as bought on their plan day after its last run "
         "(TFB_PLAN_FILL_NOTE=%s); the status of an earlier day is left as cut" % (noted, k.get("fill_note", "on")))
    all_rows = older + today_rows
    grid = [list(LEDGER_HEADERS)] + [[d[h] for h in LEDGER_HEADERS] for d in all_rows][-MAX_LEDGER_ROWS:]
    from scripts import sheets_quota  # noqa: PLC0415

    def publish() -> None:                     # both writes overwrite their whole range: safe to repeat (1.10.2)
        write_grid(book, LEDGER_TAB, grid, len(LEDGER_HEADERS), 200)
        write_grid(book, PAGE_TAB, page, PAGE_WIDTH, 80)
    try:
        sheets_quota.call(publish, _SLEEP, _out, "writing the Daily Plan")
    except Exception as e:  # noqa: BLE001
        _out("ERROR: publication unconfirmed: %s; read back before retrying" % type(e).__name__)
        return 3, bool(today_rows)
    _out("wrote %d ledger row(s) and the %s page" % (len(all_rows), PAGE_TAB))
    if k.get("publication"):
        write_publication(book, day, clock(), cut_kind, state, today_rows, sources, cal, at_cut, plan_publication.day_rows(ledger_grid, day),
                          plan_publication.board_state(board, QUAL_TITLE, [q["symbol"] for q in read_qualified(board)]), used_at, tables, unsaid)
    return 0, bool(today_rows)


def evidence_of(symbols: Sequence[str], sources: Dict[str, Dict[str, Any]], cal: Dict[str, Dict[str, Any]],
                judged: Optional[Dict[str, Dict[str, Any]]] = None, k: Optional[Dict[str, Any]] = None) -> Dict[str, Dict[str, Any]]:
    """1.37.0 [PUBLICATION] PURE: {SYMBOL: its price, the time of that price, the time of its row (the call and the high), the days to its report and its ex-date} as they stand now.
    1.38.0: with `judged` (the cut's own candidates), also what the earnings evidence of each was (earn, earn_why, earn_failed, and after the
    review of fa11e129 whether the name had to be judged on it - earn_needed - with the answer, its time and whether the date was kept),
    whether its score was one, what the forecast record read for it at one month (record: its third and that third's reading, or None
    when it is not measured), and the profit test of a name back after a loss with every number it was read on (retest; "decides": the
    test is on, so a number that was not there is a fault of the day)."""
    iso = lambda v: plan_publication.stamp(v) if isinstance(v, _dt.datetime) and v.tzinfo else None  # noqa: E731
    out = {}
    for sym in (text(x).upper() for x in symbols):
        src, ev = sources.get(sym) or {}, cal.get(sym) or {}
        out[sym] = {"price": src.get("price"), "quote_at": iso(src.get("quote_at")), "row_at": iso(src.get("row_at")), "earn_days": ev.get("earn_days"), "exdiv_days": ev.get("exdiv_days")}
        if judged is not None:
            c = judged.get(sym) or {}
            earn, read, test = c.get("earn") or {}, (c.get("honest") or [None])[0], c.get("retest_read")
            out[sym].update(earn=earn.get("state"), earn_why=earn.get("why"), earn_failed=earn.get("failed"), earn_needed=earn.get("needed"), earn_eligible=earn.get("eligible"),
                            earn_answer=earn.get("answer"), earn_asked=earn.get("asked"), earn_kept=earn.get("kept"), earn_seen=earn.get("seen"), earn_absent=earn.get("absent"),
                            earn_note=earn.get("note"),                # P1-6 of a66133c9: whose answer it is, in the row's own words (the fallback's, and what the primary request did)
                            dividend=dict(c["divd"]) if c.get("divd") else None,                 # 1.40.0
                            cap=dict(c["cap_read"]) if c.get("cap_read") else None,              # 1.40.3: the page's price and forecast price, and what the cap rule made of them, where the main page gave no figure
                            score_ok=c.get("score_ok"),
                            record={"band": read.get("band"), "reading": text((read.get("row") or {}).get("reading"))} if read and read.get("honest") is not None else None,
                            retest=dict({x: test.get(x) for x in ("verdict", "rose", "beat", "calls", "reading", "floor", "beat_min", "margin", "then_rose", "then_date", "low", "fault")},
                                        decides=(k or {}).get("reentry_test", "off") == "on") if test else None)
    return out


def sealed_entries(said: Dict[str, Dict[str, Any]], names: Sequence[Dict[str, Any]], sources: Dict[str, Dict[str, Any]], cal: Dict[str, Dict[str, Any]],
                   k: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    """1.39.0 [ENTRY-SEAL] PURE: evidence_of()'s words with "planned", the entry that the plan's own rule gives each name of the cut
    (planned_entry). A name that waits is shown at its plain price and has no levels; what it would have cost beside the picks was left
    to a later reading of the provider's dividends, which may class one otherwise. None where the cut had no price of the name, or (1.40.0)
    where the dividend that may leave that price on the session is not known."""
    for c in names:
        sym = text(c["symbol"]).upper()
        if sym in said and "planned" not in said[sym]:
            known = ((k.get("dividends") or {}).get(sym) or {"entry": True})["entry"]      # 1.40.0: a price that a dividend of unknown size may leave is no entry
            said[sym]["planned"] = planned_entry(c, cal.get(c["symbol"]) or {}, (sources.get(c["symbol"]) or {}).get("quote_at"), k) if num(c.get("price")) and known else None
    return said


def cut_evidence(k: Dict[str, Any], primary: Sequence[str], reb_seen: Dict[str, Any]) -> Dict[str, Any]:
    """1.38.0 [SELECTION-EVIDENCE] PURE: what the cut's rules rested on beside the pages' tables - the forecast record (when it was built, through
    which day it is scored, its digest, what is wrong with it, which source needed it, and the rows of it that the names of this cut were read
    against) and the health of the earnings calendar. A source needs the record when a rule that decides reads it for a name of that source:
    the main list under the record rule or the profit test, the rebound list under the profit test."""
    st, rec = k.get("record_state") or {}, k.get("record") or {}
    need = {"primary": record_needed(k) and bool(primary), "rebound_list": profit_decides(k) and int(reb_seen.get("tried") or 0) > 0}
    markets = sorted({m for m in (market_of(x, rec.get("suffix") or {}) for x in [*primary, *(reb_seen.get("asked") or [])]) if m})
    applied = {"%s|%s" % (m, h): {"cuts": list((rec.get("cuts") or {}).get((m, h)) or (None, None)),
                                  "bands": {b: [row["calls"], row["days"], row["delivered"], row["reading"]] for b in plan_publication.RECORD_BANDS
                                            for row in [(rec.get("rows") or {}).get((m, h, b))] if row}}
               for m in markets for h, _ in HONEST_HORIZONS}
    return {"forecast_record": {"mode": k.get("honest", "off"), "profit_test": k.get("reentry_test", "off") if profit_needs_record(k) else "off", "required": need, "read": bool(st),
                                "whole": st.get("whole") if st else None, "why": text(st.get("why")), "faults": list(st.get("faults") or [])[:8], "built": st.get("built"),
                                "age_h": st.get("age_h"), "max_age_h": plan_publication.RECORD_MAX_H, "sessions_behind": st.get("sessions_behind"),
                                "columns": {"read": list(plan_publication.RECORD_COLUMNS), "missing": list(st.get("missing") or []), "twice": list(st.get("twice") or [])},
                                "through": st.get("through"), "sha256": st.get("sha256"), "keys": st.get("keys"), "rows": st.get("rows"), "markets": st.get("markets"), "applied": applied},
            "calendar": dict(k.get("calendar") or {"said": False}, max_age_h=plan_publication.CALENDAR_MAX_H),
            "retention": dict(k.get("retention") or {})}                      # which picks of the day before kept their place, and on what right


def rebound_evidence(k: Dict[str, Any], seen: Dict[str, Any]) -> Dict[str, Any]:
    """1.37.0 [PUBLICATION] PURE: was the second source whole at the cut? Switched off is no fault; a market in which the list is not bought
    is an answer without the page; else its page must have been read whole, with the day it was cut."""
    if k.get("rebound", "off") == "off":
        return {"mode": "off"}
    st = k.get("state") or {}
    if st.get("mode") != "enforce":
        return {"mode": "on", "whole": True, "why": "", "said": "the state rule is not enforced: the list is not bought"}
    if not st.get("applies"):
        return {"mode": "on", "whole": False, "why": "the market's state was not read"}
    if st.get("state") not in REBOUND_STATES or st.get("hold"):
        return {"mode": "on", "whole": True, "why": "", "said": "the market's state does not buy the list"}
    if "grid" not in seen or not seen.get("done"):
        return {"mode": "on", "whole": False, "why": "its page was not read, or its picker failed"}
    table, cut = plan_publication.rebound_state(seen["grid"], seen["read"]), seen.get("cut")
    today = k.get("plan_date")
    age = (today - cut).days if cut is not None and today is not None else None
    fresh = age is not None and 0 <= age <= int(k.get("rebound_max_age_d", 4))
    return dict(table, mode="on", page_sha256=plan_publication.page_sha(seen["grid"], "rebound_watch"), producer=seen.get("producer"), whole=table["whole"] and fresh, cut=cut.isoformat() if cut else None,
                why="" if table["whole"] and fresh else "its table is damaged" if not table["whole"] else "it has no day, or an old one")


def cash_evidence(cash: float, source: str, panel: Optional[float], snap: Optional[float], snap_at: str, cap: Optional[Dict[str, Any]], why: str) -> Dict[str, Any]:
    """1.37.0 [PUBLICATION] PURE: the cash of the cut and where it is from. A cell that is blank or no number is no cash of zero: "sar" is None."""
    at = (cap or {}).get("as_of")
    known = True if source.startswith("IBKR") else snap is not None if source.startswith("snapshot") else panel is not None
    return {"from": source, "sar": cash if known else None, "snapshot_day": text(snap_at)[:10] if source.startswith("snapshot") else None,
            "capture_as_of": plan_publication.stamp(at) if source.startswith("IBKR") and isinstance(at, _dt.datetime) and at.tzinfo else None, "capture_not_used": why}


def write_publication(book, day: str, at: _dt.datetime, cut_kind: str, state: Dict[str, Any], today_rows: Sequence[Dict[str, Any]],
                      sources: Dict[str, Dict[str, Any]], cal: Dict[str, Dict[str, Any]], at_cut: Dict[str, Any], before: Sequence[Sequence[str]],
                      board_now: Dict[str, Any], used_at: Optional[_dt.datetime] = None, tables: Optional[Dict[str, Any]] = None,
                      unsaid: Sequence[str] = ()) -> bool:
    """1.37.0 [PUBLICATION]: the record of this publication (scripts/plan_publication.py), written last and made from the day's record before
    it. A fault is said and changes nothing: the page and the ledger are written."""
    from scripts import sheets_quota  # noqa: PLC0415
    who = {"at": plan_publication.stamp(at), "run_id": _env("GITHUB_RUN_ID") or None, "version": __version__}
    root, env = Path(__file__).resolve().parents[1], dict(os.environ)
    look = dict(who, tables=tables, used_at=plan_publication.stamp(used_at or at), names=evidence_of([text(d["Symbol"]) for d in today_rows], sources, cal), board=dict(board_now, whole=bool(
        board_now["whole"] and state["verified"] and state["finished"] and state["today"])))
    look["crossed"] = [text(d["Symbol"]).upper() for d in today_rows if stop_crossed(d, (sources.get(text(d["Symbol"]).upper()) or {}).get("price"),
                       (sources.get(text(d["Symbol"]).upper()) or {}).get("quote_at"), used_at or at, knobs()["quote_max_h"])]      # 1.40.1: also of a pick that has another reason already
    look["unsaid"] = list(unsaid)                                              # 1.40.1: bought or not? EXECUTED comes before a stop
    try:
        cut: Optional[Dict[str, Any]] = None
        if cut_kind:
            cut = dict(who, at=at_cut["at"], state=cut_kind, cut_at=text(today_rows[0]["Cut At (Riyadh)"]) if today_rows else riyadh_str(_dt.datetime.strptime(at_cut["at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)), render=text(state["run_at"]), render_at=text(state.get("render_at")), tables=at_cut["tables"],
                       evidence=at_cut.get("evidence"), disposition=at_cut.get("disposition"),      # 1.38.0 [SELECTION-EVIDENCE]
                       quality="VERIFIED" if state["verified"] else "UNVERIFIED", commit=_env("GITHUB_SHA") or None, sources=at_cut["sources"], sizing=at_cut["sizing"], considered=at_cut["considered"],
                       settings=plan_publication.settings(env), files=plan_publication.files(root))
        there = sheets_quota.call(lambda: _read(book, plan_publication.TAB, "A1:D60"), _SLEEP, _out, "reading the publication record")
        grid = sheets_quota.call(lambda: _read(book, LEDGER_TAB, "A1:%s%d" % (_col(plan_publication.COLUMNS), MAX_LEDGER_ROWS + 1)), _SLEEP, _out,
                                 "reading the ledger back")
        record = plan_publication.follow(there, day, cut, before, grid, at_cut.get("rows") or [], look, env, root,
                                         [{h: d[h] for h in plan_publication.MUTABLE} for d in today_rows])
        cells = plan_publication.cells(record)
        sheets_quota.call(lambda: write_grid(book, plan_publication.TAB, cells, 4, 60), _SLEEP, _out, "writing the publication record")
    except Exception as e:  # noqa: BLE001
        _out("publication record not written: %s%s" % (type(e).__name__, _status_of(e)))
        return False
    _out("publication record: %s, %d row(s), look %d of the day%s" % ((record["cut"] or {}).get("state") or ("not cut" if not today_rows else "cut without a record"), record["status"]["rows"],
                                                                    len(record["looks"]), " - THE DAY'S CHAIN IS BROKEN" if record["broken"] else ""))
    return True


if __name__ == "__main__":
    sys.exit(main())
