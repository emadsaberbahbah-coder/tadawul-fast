#!/usr/bin/env python3
"""
scripts/exit_plan.py - TFB Exit Plan
====================================
VERSION 1.17.0 (2026-12-23) - first written 2026-11-11 (1.0.0)
1.15.0 (23 Dec 2026): [US-CALENDAR] us_session_open() reads the exchange's closed days and half days (scripts/us_sessions.py):
    the shorter age limit of a capture during a session no longer applies on a day, or in hours, without trading.
    split_open_session() reads a US stock's bars by the same calendar, not by the provider's session times: with those missing
    a half day's midday price was judged as a close (SELL), with a 16:00 end the real close waited until 16:00 (ChatGPT P1).
    No stop, target or action rule changes. Rollback: git revert.
1.14.2 (17 Dec 2026): THE WORKBOOK'S ORDERS TAB COUNTS ONLY WITH THE CAPTURE TIME OF ITS OWN ORDERS
    [TAB-ORDERS-CAPTURE] (joint review by ChatGPT and Claude, 17 Dec 2026, holdings' exits). When the IBKR capture
    is missing or too old, the broker stops fall back to the _IBKR_Account / _IBKR_Orders tabs. read_broker_stops()
    dated that fallback by _IBKR_Account's as_of alone; nothing dated the orders: the orders tab holds orders of
    28 Sep, so a refreshed account tab would have made those old orders read as today's working stops. The orders
    tab now counts only when it carries an as_of column and every order row's as_of is the account tab's as_of
    (one capture, inside the age limit, compared with its zone and never dated in the future), an order counts as
    working only under the capture's exact status allowlist (scripts/ibkr_capture.py, 1.5.1), and a tab without a
    readable header is unknown too (ChatGPT's recheck); otherwise the stops are "broker orders unknown". The tab carries no such
    column today and the account tab is of 17 Oct, so today's page is unchanged: the fallback already read
    "unknown". TFB_EXIT_TAB_ORDERS capture (default) | legacy (1.14.1's reading). Rollback: TFB_EXIT_TAB_ORDERS=legacy.
1.14.1 (13 Dec 2026): A STOP OF RECORD NO LONGER RISES BY A ROUNDING OF ITS DIVIDEND BASIS
    [BASIS-EXACT] (found in the owner's review of the workbook, 13 Dec 2026). The ledger (_Exit_Plan) stores each
    row's Stop and its dividend Basis to four decimals. prior_row() turned the record back into a normalised stop by
    dividing the stored Stop by the stored - rounded - Basis, and exit_levels() multiplied it by the exact factor of
    today's bars. For a lot whose factor rounds DOWN (say 0.978134 stored as 0.9781) the product is the stored stop
    times 1.000035, "the stop never moves down" kept it, and the next run did the same to the new figure: the stop
    of record of every such lot rose a little on every run - about twenty runs a day, weekends included, with no
    new close, no new high and no rule asking for it. A lot whose factor is 1 (no dividend since the buy) never
    moved, which is how the two kinds sat side by side in the ledger. The drift also issued RAISE STOP on closes
    whose only change was the drift, and in time took the broker's working stop past the stop check's tolerance.
    Now prior_row() takes the lot's exact factor (run() passes factor_at(bars, the lot's buy date), carried_row()
    the earlier lot's): a row whose stored Basis is the four-decimal rounding of that factor (BASIS_SNAP) is read
    on the exact factor, so its stop comes back as the figure that was stored - the same on every run. A row
    stored on another basis (a dividend was paid since) is rebased as before, once. Stop, Was and the stop without
    the news take the same path. The stops already in the ledger stay where they are: nothing is lowered, the
    rise stops. The run log says how many lots read their record on the exact factor.
    TFB_EXIT_BASIS_SNAP = on (default) | off (1.14.0's arithmetic). Pure helpers: _row_basis, basis_snap_mode.
    Tests: tests/test_exit_plan_v1141_basis_exact.py.
1.14.0 (11 Dec 2026): THE STOP CHECK COUNTS ONLY WHAT THE BROKER CONFIRMS, FROM A CAPTURE OF THIS SESSION
    [COVER-CONFIRMED] (outside review by ChatGPT, R4 of 11 Dec 2026, question B1; built with ibkr_capture 1.5.0 and
    today_action_plan 1.16.1 under the owner's standing instruction to go ahead with the recommended step). Two
    ways the word could read ALIGNED with no proof behind it:
    (a) a stop order the capture lists without confirming it works - one being cancelled, one not yet accepted,
        one whose status is a word the reader does not know, one whose remaining shares are not stated - counted
        as cover. ibkr_capture 1.5.0 keeps those apart ("stops_unsure"), so the cover, the word and the
        "Broker stop" column are judged on confirmed stops alone. The row's sentence names the unconfirmed order
        and why ("..., and IBKR also lists a stop order at 50.00 on 10 share(s) that the capture does not confirm
        as working (its status reads PENDING_CANCEL): it is not counted as cover - check it at the broker"). With
        no shares held and no closing record, such an order reads OVER COVERED, as a working one does: if it works
        it could open a short.
    (b) a capture up to TFB_EXIT_IBKR_MAX_AGE_H (30) hours old was evidence at any hour, so in the middle of a US
        session yesterday's orders could stand for today's. While a regular US session is open (weekdays 09:30 to
        16:00 New York, the table of consistency_check.SESSIONS, so a holiday counts as one) the capture must be at
        most TFB_EXIT_IBKR_SESSION_MAX_AGE_H (2.5) hours old - the hourly capture with one of them missed. An
        older one makes every word NOT KNOWN with the reason, as any unusable capture does. Outside a session the
        30 hours stand, so the last capture of a session is evidence until the next one opens.
    No level, action, column or price of a row changes; "Broker stop" keeps its own rule (capture_stops). The risk
    watch (1.1.0) reads the word as before. Rollback of (b): TFB_EXIT_IBKR_SESSION_MAX_AGE_H=30.
1.13.2 (9 Dec 2026): AN ALIGNED ROW THE STATE RULE HOLDS SAYS WHERE ITS STOP IS [STOP-CHECK] (outside review of 9 Dec
    2026; built with today_action_plan 1.15.0). Since 1.13.1 a stop at the state rule's floor reads ALIGNED on a row that rule
    holds, and the row's Why still carried the 1.0.0 note "broker stop x is under the plan's y" - true, and beside
    the word a second reading: read on the live page of 9 Dec, an ALIGNED row said in its own Why that its stop was
    under the plan's. On such a row the note now reads "broker stop x is at the state rule's floor f (the stop of
    record y is held)". The rule line says that a held row is set beside the floor. Every other row keeps its
    note; no word, level, action, column or knob changes. today_action_plan 1.15.0 reads the word.
1.13.1 (8 Dec 2026): ON A ROW THE STATE RULE HOLDS, THE STOP IS SET BESIDE THE FLOOR [STOP-CHECK]. The first live
    run of 1.13.0 named a holding CONFLICT: the state rule held it down to a close of its floor while a stop worked
    at IBKR above the floor. The owner moved the broker's stop to the floor, the level the page then sells on,
    and 1.13.0 would have named that row BROKER LOOSER beside the stop of record the rule holds - with a sentence
    saying only the page's close rule sells between the two levels, which the page does not while it holds. On a
    held row the working stops are now set beside the floor, under the same tolerance: above it by more, CONFLICT
    (as before, now with the tolerance); under it by more, BROKER LOOSER beside the floor; within it, ALIGNED (or
    SHARES DIFFER). The cover, the facts and every row the rule does not hold are judged as in 1.13.0. No level,
    action, column or knob changes.
1.13.0 (8 Dec 2026): ONE WORD SAYS WHETHER THE BROKER'S STOP MATCHES THE STOP OF RECORD [STOP-CHECK] (outside review
    round 2, uploaded by the owner on 8 Dec 2026 15:20 Riyadh, findings CG-46 and CG-47; built under the owner's
    standing instruction to go ahead with the recommended step). A holding has up to four levels that mean four
    different things: the stop of record (this page's rule, acting on a close), the state rule's floor (a reading:
    above it a first stop is not sold while the market is in a shock and still falling), the stop order working
    at the broker (the only one that sells by itself, intraday) and the fill. The page showed the first and the
    third as two numbers and left the comparison to the reader; a floor could be read as an order, and a broker
    stop last read a day ago looked like a working one.
    TFB_EXIT_STOP_CHECK = off (default; the 1.12.0 page, value for value - its 17th column is written blank, so
    switching the rule off clears it) | on. With on, HOLDINGS gains a last column, "Stop check", and each row
    that has a stop gets one of:
      ALIGNED         stop orders at IBKR cover every share, each within TFB_EXIT_STOP_CHECK_TOL_PCT (1) % of the
                      stop of record;
      BROKER TIGHTER  every share covered; the highest working stop is above the stop of record by more than
                      that: the broker sells first;
      BROKER LOOSER   every share covered; the lowest working stop is under the stop of record by more than that:
                      between the two only this page's close rule sells;
      CONFLICT        the row reads HOLD under the state rule and a sell stop works at IBKR above the rule's
                      floor (1.13.1: by more than the tolerance; on such a row every price word is set beside the
                      floor, the close the page then sells on): the broker would sell where the page would not.
                      The floor is named as a reading, never as an order;
      PART COVERED    stop orders cover fewer shares than IBKR holds;
      OVER COVERED    stop orders cover more shares than IBKR holds - after a part sale, or with no shares left
                      and no closing record of today (Codex P2 on #1220: the capture names a position closed
                      today only when it carries a profit or loss for the day): the extra could open a short;
      PRICE NOT READ  a stop works on every share and the price of one could not be read;
      NO STOP         IBKR holds the shares and no sell stop works on them;
      BY DECISION     the holding is under a cash offer whose sale is the owner's own: no stop is asked for;
      SHARES DIFFER   the stop matches, and IBKR's share count is not this page's (a buy or a part sale that the
                      ledger does not carry yet). Every other word is judged on IBKR's own count and names both;
      SOLD AT BROKER  IBKR shows the position closed today: the sale is a fact, whatever the row's action reads;
      NOT AT IBKR     a usable capture holds none of it and shows no stop on it (a share kept at another
                      broker is not read here);
      NOT KNOWN       no usable capture (missing, unreadable, or older than TFB_EXIT_IBKR_MAX_AGE_H): protection
                      is not confirmed. A fill record, or the workbook's older broker tab, is no evidence of a
                      working order - the tab's price is still shown in "Broker stop" and named an older record.
    The evidence is the hourly IBKR capture alone (the orders as IBKR returned them, with the shares each stop
    covers). When it is usable it already is the page's broker source (1.3.2), so a newer capture wins over the
    older tab, and the tab is never written. Every word but ALIGNED adds one sentence to the row's Why ("stop
    check <WORD>: ...") with the levels, the shares and the capture's time, in place of the 1.0.0 note "broker
    stop x is under the plan's y" (which stays on an ALIGNED row). The summary counts the words, and the
    _Exit_Plan ledger records each booked lot's word in a new last column, "Stop Check" (blank with off and on
    rows written before 1.13.0), so the days a holding stood without a matching stop can be counted. A ledger of
    20 columns is read as before.
    No level, action, stop of record or broker floor changes: the word reads what the row already carries. Nothing
    here places, changes or cancels an order. The run log gives the counts only.
1.12.0 (6 Dec 2026): THE EXITS FOLLOW THE US MARKET'S STATE [STATE] (owner, 6 Dec 2026 16:17 Riyadh: build and apply
    every improvement of the study of that day now). The study replayed 45,209 entries on 523 US shares over two
    years: the rule below kept +1.78 % a trade, and the same rule with a wider trail and no half sale while the
    market is calm or rising out of a shock kept +2.30 %, with the worst 5 % of trades unchanged (-12 %) for entries
    made in a weak or shocked market. A first stop reached on a day the whole market is in a shock and still
    falling was the costliest sale. (A replay of the last falling quarter did worse with it; the weekly review
    measures it.)
    TFB_EXIT_STATE = off (default; value for value 1.11.0) | observe | enforce. One read of the US market's state
    on every session (scripts/market_regime.py 1.1.0: calm, weak, shock; rising = the 5-session change above zero
    and the close above its 10-session average). For a US share:
      - the market is calm, or in a shock and rising: the trail is TFB_EXIT_WIDE_TRAIL_ATR (4) x ATR (a tightening
        reason still tightens it) and reaching the first target sells no half - TAKE PROFIT waits for a close above
        the first target in a weak or falling market;
      - a lot bought on or after TFB_EXIT_STATE_FROM (2026-12-07) in such a market has a first stop of
        TFB_EXIT_WIDE_ATR_INIT (4) x ATR kept between TFB_EXIT_WIDE_MIN_PCT (10) and TFB_EXIT_WIDE_MAX_PCT (15) % of
        the entry; a lot bought earlier, or in a weak or falling market, keeps the rule below;
      - the market is in a shock and still falling: a close at or below a FIRST stop (the lot never reached +1R)
        is not a SELL while it stays above TFB_EXIT_STATE_FLOOR_PCT (15) % under the entry - it reads HOLD and says
        so. The stop of record does not move; a stop order working at the broker still fills intraday.
    observe adds the notes and changes no level or action. A state that was not read changes nothing. The stop
    still never moves down, so a market that turns weak can only raise it.
1.11.0 (6 Dec 2026): A US SHARE'S FALL IS ALSO READ AGAINST ITS SECTOR FUND [SJ-SECTOR] (owner, 6 Dec 2026 10:48
    Riyadh: build the five improvements of the morning review; one was "the stop judgment compares the share with its
    sector fund, e.g. KRE for regional banks, beside SPY"). The 1.7.0 stop judgment names a fall WITH ITS MARKET, ON
    ITS OWN or mixed against the S&P 500 fund only. A regional bank that falls with the regional banks while SPY holds
    read ON ITS OWN, and the note then said the rule under test keeps the stop - though the fall was the industry's.
    FIX: TFB_EXIT_SJ_SECTOR = observe (default) | off (= 1.10.0). For a US share that fell (the judgment's cause is
    not 'no fall'), the note adds its sector fund over the same sessions, and one sentence:
        "[observe] against its sector fund (KRE, Banks - Regional, -6.0%) it fell WITH ITS SECTOR (3.0 points worse
         than it) - read against the sector, the rule under test would wait"
    The fund is chosen from My_Portfolio / Global_Markets 'Industry' first (a short list of industry funds: KRE, XBI,
    SMH, XOP, OIH, XPH, GDX, REM, KIE, ITA, XHB, IGV, IHI), then 'Sector' (the eleven Select Sector SPDR funds); a
    share with neither, or outside the US, gets no sector reading. The fund's closes are read as the market's are
    (core.market_condition.series), once per fund and run, and only for a share that fell. The cause, the verdict,
    the ledger's Judgment code and every action are those of 1.10.0: the sector is a reading beside the rule, kept in
    the note until its record has been reviewed. The run log names no fund and no symbol.
1.10.0 (4 Dec 2026): NO NEWS FROM AFTER THE RUN, TIME ZONES READ, AND THE STOP OF A LOT THAT GREW [NEWS-ASOF]
    [LOT-CARRY] (owner, 4 Dec 2026 19:37 Riyadh, passing on an outside audit of the decision path). Reproduced on 1.9.0:
      (a) read_news dropped an item published before the window and kept one dated AFTER the run: one item dated the
          next day tightened the trail and the stop rose from 108.5125 to 112.6750 on the same prices. It did not read
          the item's 'First Seen (Riyadh)' either.
      (b) _parse_ts read the first 16 characters and called them UTC: "2026-12-04 16:00 +03:00" read 16:00 UTC, not
          13:00 UTC.
      (c) a lot's ledger key is symbol | latest buy date | weighted buy price. Buying 10 more shares changes both, so
          prior_row() finds no row: the stop record of the position (the highest stop recommended, the TP1 state) is
          not read, and the new key starts again from its initial stop.
      (d) a lot bought before the first daily bar takes its first ATR from the 14 bars after the history starts -
          bars from after the buy date - with nothing on the page saying so.
    FIX:
      (a) [NEWS-ASOF] TFB_EXIT_NEWS_ASOF = on (default) | off (= 1.9.0). An item whose 'Published (UTC)' or 'First Seen
          (Riyadh)' is more than 5 minutes after the run is left out of the count, and the row says so: "<n> news
          item(s) dated after this run left out". 'First Seen (Riyadh)' is read when the tab has it.
      (b) _parse_ts honours a trailing 'Z' or '+HH:MM' / '-HH:MM' / '+HHMM'; a time without one is in the column's own
          zone (UTC, or Riyadh for 'First Seen (Riyadh)'), as before.
      (c) [LOT-CARRY] TFB_EXIT_LOT_CARRY = off | observe (default) | on. When a lot's key has no ledger row, the
          position's earlier record is the latest row of the same symbol under another key whose latest buy date is
          the buy date of a lot held now - the lots it was written for are still held, so shares were added or some
          sold. A position closed and bought again holds none of its old lots and starts afresh in every mode (Codex
          P2 on #1173: a run with no holdings writes no row, so the ledger's last day could not tell). The record's
          stops are rebased from the old lot's dividend basis to the new lot's (Codex P1 on #1173). observe: the stop
          is unchanged and, where the record's stop is above it, the row says "[observe] the position's earlier lot
          record carries the stop X (key ...): this lot's key starts at Y - carrying it would keep X". on: the record
          is used as the lot's own (the stop never moves down; TP1 reached stays reached).
      (d) the row says "the first stop uses the ATR of the bars to <date>, after the buy date of <date>: an estimate
          made when the history became available" (wording only).
    Stops, targets and actions are unchanged with news dated before the run and in observe mode.
1.9.0 (1 Dec 2026): A POSITION THE BROKER HOLDS AND THE LEDGER DOES NOT YET [CAPTURE-LOTS] (owner, 1 Dec 2026 09:33
    Riyadh, on the review of that morning: "build all needs and requirements"). This page reads its lots from the
    portfolio ledger (_Portfolio_CostBasis), which learns of a buy when the owner records it. On 30 Nov three buys
    filled in the US session; the next morning the page listed none of them. The risk watch
    (apps_script/32_Risk_Watch.gs) and the Today Action Plan read their holdings from this page's HOLDINGS table, so
    for those hours nothing watched the new positions and nothing asked for their stops - the hours in which a
    position has no stop at the broker at all.
    The hourly IBKR capture already says what the account holds. Now a share the capture holds (ibkr_capture 1.3.0:
    a plain ticker, in USD or with no currency stated; the position's class is not read - a capture can omit it,
    and an option or a bond is told by its description, which is no plain ticker) and the ledger does not list is
    read as a PROVISIONAL lot:
      - shares: the capture's; entry: the broker's own average price, else the entry of the newest Daily Plan pick
        of the symbol in the last TFB_EXIT_CAPTURE_LOT_DAYS (7) days, else none (the row reads CHECK: no stop can
        be set without an entry);
      - its buy date is not known to this page, so the close rules wait - whatever the date of the last bar: no
        SELL, RAISE STOP, TAKE PROFIT or market-turn sale is issued on it (Codex P2 on #1136: a completed bar can
        carry today's Riyadh date, and a close before the fill is not a close of this lot). The initial stop and
        the first target apply until the ledger carries the buy and its date; a last close already at or under
        that stop is said in the Why, as a note;
      - its Why opens with PROVISIONAL and the capture's time, and - when the plan's ticket carried a stop - sets
        that stop beside this page's first stop (the two rules differ: the ticket's is a fixed percent, this
        page's follows the share's own ATR; shown side by side, nothing is decided here);
      - it is NEVER written to the _Exit_Plan ledger: the stop of record starts when the ledger lists the lot, so
        the measured history holds booked lots only.
    A ledger symbol and a capture symbol are the same share when their letters and digits agree without the US
    suffix. A provisional lot is listed under the workbook's spelling of its symbol - the source pages' or the
    plan's when they list the share, else the broker's class-share dot as a hyphen with the US suffix - so its
    price history, its page data and its plan pick are found (Codex P2 on #1136); the broker's stops are still
    read under the broker's own spelling. The capture must be the one the broker stops are read from (at most TFB_EXIT_IBKR_MAX_AGE_H old);
    without it the summary says that the broker's positions were not read.
    Gate: TFB_EXIT_CAPTURE_LOTS = off (the code's default: the 1.8.0 page) | observe (the provisional lots are
    listed in their own table under the plan picks: HOLDINGS, the e-mail's table and every reader of HOLDINGS are
    unchanged) | on (they are rows of HOLDINGS, so the risk watch watches them and the Today Action Plan asks for
    their stops). The run log gives counts only. Nothing here places, changes or cancels an order.
1.8.0 (27 Nov 2026): THE STOP WITHOUT THE NEWS, RECORDED BESIDE THE STOP [NEWS-SHADOW] (outside engineering audit the
    owner uploaded on 26 Nov 2026, finding C1; owner, 26 Nov 2026 19:13 Riyadh, in Arabic: "if it is ready, build
    it now"). A negative name item of severity H or M and information grade 1-3 tightens the trail to
    TFB_EXIT_TRAIL_TIGHT_ATR x ATR. Grade 3 is a story with few or unconfirmed sources, and the rule has never been
    measured: it may sell holdings on news that did not matter. The rule is NOT changed. Each ledger row now also
    records "Stop Without News": the same stop, from the same entry, ATR, highest close, floors and frozen offers,
    with the negative-news reason taken out (any other reason still tightens it). It follows its own history (the
    highest one recorded for the lot, never down) and is read nowhere: the page, the mail, the actions and the stop
    of record are unchanged. Once enough lots have had news, the two can be compared on what the price did next,
    and the owner decides whether grade 3 keeps tightening. A ledger written before 1.8.0 (19 columns) is read as
    before, its rows' own Stop standing in for the shadow. The run log gives the counts only.
1.7.1 (26 Nov 2026): THE NEWS ROWS ARE READ FROM THE BOTTOM OF THE TAB (found while adding news sources; owner,
    26 Nov 12:42 Riyadh, in Arabic: review what else needs changing so the news reaches the decision). The run read
    _News_Items as "A1:M12000" - the FIRST 12,000 rows - while the news gate appends at the bottom. The tab passed
    12,000 rows on 20 Nov 2026 at 22:42 Riyadh (19:42 UTC) and held 19,526 on 26 Nov, so no headline recorded after
    that hour reached this page: 7,527 rows, 65 of them about a name, among them a negative item of severity M on a
    holding (an 8-K of 24 Nov, tier A) that the rule "negative news tightens the trail" never saw. Nothing failed
    and nothing said so: the page went on showing the news it could see.
    read_newest() reads the columns the rule needs (NEWS_COLS) from the NEWEST NEWS_ROWS (20,000) rows: the header
    row, the length of column A, then one batch of column tails - about the same number of cells as before. The
    run log states which rows were read (numbers only). The Holding Read (1.0.3) reads its items the same way. No
    rule, page layout, ledger column or ENV changes; a holding with a negative item of the last TFB_EXIT_NEWS_DAYS
    days now shows it again, and its trail tightens as the rule always said.
1.7.0 (26 Nov 2026): A HOLDING UNDER A CASH OFFER, AND WHY A PRICE FELL (owner, 26 Nov 01:07 Riyadh, in Arabic, the
    day after a stop filled in the first seconds of a session that closed higher: "is this fall temporary or lasting
    ... is it better to adjust the stop points or keep them ... that is why the stop on the tender holding was
    removed: the fear that the price falls in the wave and a sell order is executed while a purchase offer stands
    at a fixed price, so we lose for no reason. The system must have reason, wisdom and flexibility"; 01:15: "the
    sale there will mostly be a manual decision, waiting for the best price before the final offer"; 01:37: "please
    do the required build now"). Read on the 00:42 run: the tender holding's stop had trailed to 1.8 % under the
    price (its ATR shrinks as the price pins to the offer), its target stood above the offer price, the market-turn
    note asked to sell it with the market, and the Today Action Plan asked to place the stop the owner had removed.
    (a) [OFFER] config/corporate_offers.json (core/corporate_offers.py 1.0.0) lists the cash offers standing on
        listed shares. A holding with a standing offer whose sale is "manual" is read on the offer's own terms: the
        stop of record is FROZEN at its last value (it stays in the ledger and applies again when the offer
        lapses), the target is the offer price, no RAISE STOP, TAKE PROFIT or price-rule SELL is issued and the
        market-turn rule does not apply. Its Why opens with the offer: price, last day, days left, how far the last
        close is under it and what that prices about completion against the close before the offer (a rough
        reading). The action is HOLD, or REVIEW when (i) the price implies under TFB_EXIT_OFFER_DOUBT_PCT (50) that
        it completes - or, with no close before the offer, stands more than TFB_EXIT_OFFER_GAP_PCT (8) under it;
        (ii) the last close is within TFB_EXIT_OFFER_NEAR_PCT (0.5) of the offer or above it (the market pays it
        now); (iii) TFB_EXIT_OFFER_WARN_DAYS (5) or fewer days remain. An offer whose sale is "rule" keeps the
        price rule; its target is capped at the offer and its Why names it. An offer whose last day has passed
        reads "record its outcome" and the price rule is back in force.
        TFB_EXIT_OFFERS = on (default) | off (= 1.6.3 for every holding).
    (b) [STOP-JUDGMENT] (observe only: a note and a ledger column, never an action). For each holding with a price
        rule: its move over TFB_EXIT_SJ_WINDOW (15) sessions beside its market's own reading (core.market_condition:
        SPY, TASI ...). A fall of TFB_EXIT_SJ_DROP_PCT (8) or more is named: WITH ITS MARKET (the market fell
        TFB_EXIT_SJ_MARKET_PCT (5) or more), ON ITS OWN (the market fell TFB_EXIT_SJ_ALONE_PCT (1) or less), or
        mixed. The rule under test - the ladder shown to the owner on 26 Nov - would WAIT instead of selling at the
        stop on a fall with the market, while the stock stays within TFB_EXIT_SJ_MARGIN_PCT (5) points of its market
        and the loss from the entry stays under TFB_EXIT_SJ_HARD_PCT (15); in every other case the stop stands. The
        note shows when there is a fall to judge, the stop is within TFB_EXIT_SJ_NEAR_PCT (3) of the close, or the
        action is SELL. Measured on the archive that night (US shares with bars, Oct 2024 - Nov 2026, one event per
        share in 20 sessions; the SQL of sql/bigquery v_stop_cause_events): fell with the market inside the margin,
        379 cases on 22 days - 73.4 % higher 20 sessions later, mean +6.8 %, but level with the market itself (+0.2
        points) and t 1.0 by day (the gain was the market's rebound, not the share's); fell on their own, 1,767
        cases on 359 days - 51.3 %, +0.7 %; fell 15 % on their own, 112 cases - 39.3 %, -9.7 %. Twenty-two days is
        one kind of market, not proof: the judgment is logged and scored (v_stop_cause_learning) before it may
        control anything (owner's ground rules, 21 Nov).
        TFB_EXIT_STOP_JUDGMENT = observe (default) | off.
    The ledger gains a 19th column, Judgment ("with_market:wait:-9.2:-6.1", "offer:manual"); 1.6.x and 1.5.0
    ledgers are read as before. Nothing here places, changes or cancels an order.
1.6.3 (23 Nov 2026): OPENING THE WORKBOOK WAITS OUT THE QUOTA TOO. The Daily Plan run
    45123566985 (23 Nov 06:3x UTC) ended "cannot open workbook: APIError" at its first call: opening the book reads its
    metadata, which counts against the same per-minute Sheets quota, and it was the one read never retried. It now goes
    through scripts/sheets_quota.call (a quota answer waits 65 s, twice at most), and the error line names the HTTP status
    when there is one (no value of the workbook).
1.6.2 (2026-11-23): A QUOTA REFUSAL OF THE WRITE IS WAITED OUT (owner, 23 Nov
    08:42 Riyadh: "check specially the workflows ... if there is any failing
    ... update and try to improve"). The page jobs share one Google service
    account and its per-minute quota; the reads already wait it out (1.3.1),
    the two page writes did not. Both overwrite their whole range, so a quota
    answer is now waited out and the writes tried again
    (scripts/sheets_quota.call, 65 / 65 s); any other write error still stops
    at "publication unconfirmed". Nothing else changes.
1.6.1 (2026-11-22): THE RUN LOG NAMES NO HOLDING (the owner's standing rule:
    "Repo logs are public: no amounts, quantities, account numbers or
    holdings' symbols in run logs"). Since 1.0.0 every run printed one line
    per holding - its symbol, last close, stop, target and reasons - and the
    plan picks with their levels, into the GitHub Actions log of a public
    repository; the e-mail subject printed there named the holdings with an
    action. Seen on the first 1.6.0 run (22 Nov 06:10 UTC). Now, on GitHub
    Actions, each holding prints as "holding 3 of 8: HOLD (market not calm)",
    each pick as "plan pick 1 of 2: levels computed", and the subject as its
    count of actions; the page, the ledger and the e-mail are unchanged.
    Gate: TFB_EXIT_LOG_DETAIL = auto (default: no detail on GitHub Actions,
    the full lines elsewhere) | on | off.
1.6.0 (2026-11-21): A HOLDING WHOSE MARKET IS NOT CALM IS FLAGGED FOR SALE
    (owner, 21 Nov 22:45 Riyadh: "in the crash phase I think the system had
    better say sell before the loss, and also wait for the better time to
    buy"; 22:51: "consider my approval your choice of the best decision").
    Measured that evening on the matured INVESTABLE Performance_Log records,
    selling at the next close after the first close on which the stock's
    market was not calm (weak, stress, drawdown or crash_day; the labels of
    sql 99_v_market_condition), against holding to the target:
      entered in a calm market (1,166): won 52.2% -> 54.1%, mean +0.49% ->
        +0.61%, the worst 5% -13.6% -> -7.8%;
      entered in a market not calm (1,367): 45.0% -> 47.6%, -1.24% ->
        -0.27%, the worst 5% -16.1% -> -5.2%.
    Selling only on drawdown / crash_day changed little for calm entries.
    On the indices themselves, staying out whenever the market is not calm
    halved the US drawdown over three years (-19% -> -8.7%) but cut its gain
    from +53% to +31%: the rule protects a holding; it is not a reason to
    sit in cash.
    Now each holding of the US, Saudi, European, Japanese or Hong Kong /
    China market (core.market_condition 1.0.0, read live from Yahoo on the
    last completed session) carries its market's label. When the label is in
    TFB_EXIT_MARKET_TURN_LABELS (default weak,stress,drawdown,crash_day):
      observe (default): a note "market not calm (observe): ..." - the
        action, the stop and the target do not change;
      on: the action is SELL ("the market turned: ...").
    Commodities, currencies, indices, bonds, sukuk, crypto and futures carry
    no market label; a lot with no close since its purchase waits for one.
    The ledger gains the column Market (market:label:date of the close
    read), so the rule can be scored on the real book; a ledger written by
    1.5.0 (17 columns) is read as before.
    Gate: TFB_EXIT_MARKET_TURN = observe (default) | on | off (no read, the
    1.5.0 page).
1.5.0 (2026-11-18): THE STOP OF RECORD IS NEVER BELOW THE STOP WORKING AT THE
    BROKER (owner, 18 Nov 10:32 Riyadh: "do the best from your side", on the
    review of that morning). Read on the 09:22 Today Action Plan against the
    broker's orders: on five holdings the plan's stop was under the stop
    working at IBKR - 82.78 against 83.88, 14.99 against 15.22, 47.37 against
    48.69, 79.33 against 80.98, 71.23 against 75.50. The two newest were bought
    two days before with the Daily Plan's stop on the order; this page then
    started its own, lower, initial stop. Nothing was at risk (the broker's
    stop is the tighter one), but the page stated a stop that was not the one
    in the market, its "stop n% under the last close" overstated the room, and
    following its figure would have LOWERED a stop - against the rule above
    ("the stop never moves down").
    Now, when the broker's stop for a holding is known, above the rule's stop
    and under the last close, it IS the stop of record: it is stored in the
    ledger, so it holds from then on whatever happens to the order. Such a row
    never reads RAISE STOP on that account (the broker already carries it);
    its note says "the stop of record is the stop working at IBKR (x), above
    the rule's y". A broker stop under the rule's is the 1.0.0 note, unchanged.
    The floor is taken from the IBKR capture only (its lowest working stop for
    the symbol); the workbook's older broker tabs never set it. A raise the
    broker already carries is not a RAISE STOP on a re-run of the same close
    either (review of #1021).
    Gate: TFB_EXIT_BROKER_FLOOR = on (default) | off (the 1.4.0 levels).
1.4.0 (2026-11-17): DIVIDEND NET OF THE TAX WITHHELD (owner, 17 Nov 10:33
    Riyadh: "go with the best option"). The entry was lowered by the whole
    dividend, as Yahoo's adjusted close does. A Saudi resident does not receive
    the whole dividend of a US company: tax is withheld. On a large special
    dividend the difference is material - the page counted the gain and the
    break-even from a price the owner's cash never reached, and a stop placed
    from that entry allowed a larger loss of capital than the rule states.
    Now, when the dividend log (_Dividend_Log, written by the portfolio ledger)
    carries a tax row for a holding's dividend - a negative Amount for the same
    symbol and ex-date - the bars before that ex-date are rescaled so the step
    is the dividend the owner kept (net_of_tax). The entry, the stop of record
    (rebased through its Basis, as after any dividend), the target and the
    R figures follow. A dividend with no tax row stays gross: nothing is
    guessed from the listing (a foreign company listed in New York may carry
    no US tax at all). Only a kept share from 50% up to 99.5% is applied.
    Gate: TFB_EXIT_DIV_NET = on (default) | off (the 1.3.2 behaviour; the stop
    of record returns to its gross basis because it is stored normalised).
1.3.2 (2026-11-14): ONLY TODAY'S PLAN PICKS. On 14 Nov the Daily Plan was cut
    with pipeline rows and no pick, and this page still listed INSW 18, EFC 180
    and AX 21 - the picks of 13 Nov - as today's plan picks, because the newest
    date was taken among PICK rows only. The plan's date is now the newest date
    of any row (as the Today Action Plan reads it), and its picks are listed
    only when that date is today in Riyadh: before the morning cut, or on a day
    cut with no pick, the section is empty instead of showing older picks.
    ONE BROKER SOURCE. The broker stops came from the _IBKR_Account /
    _IBKR_Orders tabs, last written 17 Oct, so this page said "broker orders
    unknown" while the Today Action Plan read the hourly IBKR capture. The
    stops now come from the same capture (scripts/ibkr_capture.py) when it is
    at most TFB_EXIT_IBKR_MAX_AGE_H hours old (30); the tabs stay the
    fallback. Each stop is the lowest working stop price on the symbol.

1.3.1 (2026-11-13): THE SHEETS QUOTA IS WAITED OUT. Two runs of 13 Nov (16:21
and 17:41 Riyadh) ended red on Sheets HTTP 429: the read was retried twice,
20 s apart, inside the same quota minute. After a quota answer the wait is now
65 s (scripts/sheets_quota.py), so each retry falls in a new quota minute;
every other read error keeps the 20 s wait. Nothing else changes.

WHY (owner, Wed 11 Nov 2026 09:30 Riyadh): fixed stop-loss and take-profit
levels do not fit every stock. Each holding needs its own levels from its own
volatility, the engine's forecast and confidence, and the news; and every day
after the close the stop and the target should be reviewed and raised, so a
stock that has climbed well above its entry does not fall back to the stop set
at the purchase. The recommendation is shown in the workbook and sent by
e-mail every morning.

Evidence for the numbers (project doc TFB_Stop_Loss_and_Take_Profit_Review_
2026-11-11; INVESTABLE records outside Tadawul, next-open entry, daily bars):
  - stop -5% or 2xATR: 43-46% of entries stopped, win rate about 45%;
    stop -8%: 22% stopped, -10%: 15%, -12%: 12% (20 sessions, n=190);
  - a trail of 3xATR after +1R had the best 45-session result (+2.50%, win
    59.3%, n=108); a 2xATR trail ended 66-94% of entries;
  - the engine's 12-month target (about +30%) was never reached in 20
    sessions; +8% was reached by 38% of entries;
  - the real book's broker stops sat 4.7-8.4% under cost; AER, SBAC and DDI
    rose 14-25% after their stops filled.

THE RULE (per holding, recomputed after every close):
  - R (the initial risk) = TFB_EXIT_ATR_INIT x ATR14 at the purchase, kept
    between TFB_EXIT_MIN_PCT and TFB_EXIT_MAX_PCT % of the entry (Tadawul
    names at most TFB_EXIT_SR_MAX_PCT %). Initial stop = entry - R.
  - Once the highest close since the purchase is 1 R above the entry, the
    stop is at least the entry plus TFB_EXIT_BE_PCT % and trails
    TFB_EXIT_TRAIL_ATR x ATR14 (today's) under that highest close.
  - The trail tightens to TFB_EXIT_TRAIL_TIGHT_ATR x ATR14 when any of these
    holds: negative news on the symbol in the last TFB_EXIT_NEWS_DAYS days
    (direction -1, severity H or M); the engine's 1-month forecast is below
    the last close with forecast reliability TFB_EXIT_FC_REL_MIN or more; the
    gain at the high reached 2 R and the last close is under the 20-day
    average. The tightening rules are judgment, not yet measured; they only
    ever raise a stop.
  - The stop never moves down: it is at least yesterday's recommended stop
    for the same lot.
  - Target: the next whole R step above the highest close (the first is
    entry + 1 R, where half the position is sold); each step crossed raises
    the target one step.
  - Actions: SELL (the last close is at or below the stop), TAKE PROFIT (the
    first target was reached for the first time: sell half), RAISE STOP (the
    stop moved up), REVIEW (TFB_EXIT_TIME_SESSIONS sessions without +1 R),
    HOLD. Earnings inside TFB_EXIT_EARN_WARN_DAYS days add a warning: an
    earnings gap can jump any stop.
  - Fixed income (sukuk, bonds, funds) has no stop rule.
  - Prices are dividend-adjusted (Yahoo's adjusted close), and so is the
    entry (the buy price times the adjustment factor on the buy date), so a
    dividend - 10 Nov: SUPN's 8.13 special dividend - neither reads as a loss
    nor leaves a pre-dividend high that would put the stop above the price.
    1.4.0: a dividend whose tax is recorded in _Dividend_Log is counted net of
    that tax (TFB_EXIT_DIV_NET), so the tax does read as the loss it is.
TODAY'S PLAN PICKS: the same initial stop and first target for the Daily
Plan's open picks, beside the plan's fixed stop.

Reads only: _Portfolio_CostBasis, My_Portfolio, Global_Markets,
Market_Leaders, Calendar_Events, Dividend_Events, _Dividend_Log, _News_Items,
_IBKR_Account, _IBKR_Orders, _Daily_Plan and its own ledger. Daily bars from the Yahoo chart
API. Writes only its own two tabs: _Exit_Plan (the ledger) and Exit_Plan (the
page). Sends one e-mail when TFB_EXIT_MAIL=1. Never calls a broker, places,
changes or cancels no order.

1.0.1 (2026-11-11): the HOLD note 'stop X% under the last close' measured the gap
against the stop (first live dry run: SUPN read 18.5% for a stop 15.7% under
28.75); it is now measured against the last close.

1.2.0 (2026-11-11): DIVIDEND TAX (owner, 17:01 Riyadh). A holding whose
ex-dividend falls within TFB_EXIT_DIV_WARN_DAYS days (10) gets a note: the
dividend a share and as a percent of the price, that the price falls by the
full amount, and - on a US listing - the withholding a Saudi resident pays
(TFB_EXIT_WHT_PCT, 30) on the lot: selling before the ex-date avoids it when a
sale is planned anyway. A note only: no stop, target or action changes.

1.1.0 (2026-11-11): HOURLY (owner, 12:52 Riyadh: "the outcome pages should be
updated and refreshed to capture the new data at least each hour and that
should be automatic"). The workflow now runs every hour; the e-mail still goes
once, after the 07:30 run. Three changes make an hourly run safe:
  - completed bars only: while a market is open, Yahoo's last daily bar is the
    session so far; it is set aside (its price shows as Live) and the stop, the
    target and the action are computed on completed closes, so an intraday
    spike cannot ratchet a stop that never moves down;
  - a live price at or under the stop is noted (a broker stop fills intraday;
    the rule acts on the close);
  - an action belongs to the completed close it was computed on (ledger
    'Bars To'), not to the hour of the run: every run on the same close shows
    the same RAISE STOP (with the stop it was before that close) and the same
    TAKE PROFIT, so the 07:30 e-mail carries what the 23:35 run issued on the
    US close; TAKE PROFIT is not repeated on a later close;
  - a lot bought in a session that has not closed yet has no close to judge:
    it reads HOLD with its initial stop and first target until the first
    close after the purchase (Codex P2 on #959).

1.16.0 (2026-12-23): WHAT WAS NOT READ GIVES NO ACTION. On 23 Dec from 04:31 UTC the provider's daily bar of the
session of 22 Dec carried an open, a high, a low and NO close, on every US share and on the market's fund. A bar
without a close is dropped, so the page went back to the close of 21 Dec and said nothing: the market read "in a
shock and rising" where the two runs after the close had read "weak"; a TAKE PROFIT issued on the close of 22 Dec
became a RAISE STOP on the close before it; and the day's ledger row was replaced by one of the older close.
  [EVIDENCE] TFB_EXIT_EVIDENCE = on (default) | observe | off. A row gives no action when what its calculation
    needs was not read:
      - a holding whose daily bars were not read, or are too few; a position only the broker knows that has no
        entry price;
      - a US share whose completed bars end before the last session the exchange's calendar has closed - or after
        it, on a session that has not closed - or lack a session of that calendar between 45 days before the
        purchase and their last bar, inside the answer or before its first bar: a later bar does not stand in for
        a close that is missing, and the day an answer begins on does not say what is whole (a day the calendar
        holds closed is no session). The purchase is the lot's own and, where the position's earlier record is
        read, the one that record was written for. What the request cannot return is not established: there is
        no bound of the request's own;
      - a holding of any market whose bars end before a close this page has already recorded for the security, or
        carry no adjusted close for a session in that span - or none at all: such a bar is read on the factor
        1.0, a lot bought on that day is rebased by it, and a series that is missing whole establishes no factor;
      - a US share while TFB_EXIT_STATE=enforce and the market's states were not read, end before that session, or
        stand on inputs that are not whole. A state reads the fund's closes of 250 sessions and the VIX's close of
        its own day: with one of those fund sessions missing - inside the answer or before its first bar - with a
        close among them of a day the calendar holds closed, with an adjusted close missing among them or the
        whole series of them, or with the day's VIX close missing, a state of that date is still given - another
        one (market_regime 1.1.2 says which sessions it read). The 250 sessions are the calendar's, not the
        answer's;
      - a US lot bought on or after TFB_EXIT_STATE_FROM while the state of the session BEFORE its purchase was not
        read, or does not stand on its own 250 sessions: that state sets the lot's first stop, and an earlier
        session's does not stand in for it;
      - a position whose ledger marks a TAKE PROFIT as issued on a row that is not a TAKE PROFIT row: the row that
        issued it is not in the ledger (the night above), so the history cannot be relied on. It is a matter of
        the position: it stays under another lot key. A row written for shares that have all been sold belongs to
        an earlier position, and neither its marks nor its dispute run on into the next;
      - a position on a run of the close a TAKE PROFIT was issued on, with another number of shares than it was
        issued on - in the workbook, or at IBKR by a usable capture while the workbook still holds the old count:
        half of what is held now may be a second sale, and this page does not read executions. And a
        position the rule would give a TAKE PROFIT while the ledger holds one for it on an earlier close: it is
        issued once, and a lot whose record does not carry the mark (a new lot key with TFB_EXIT_LOT_CARRY not on)
        is not given it again;
      - a lot the workbook spells another way than the ledger's rows for the same security ('QQA', 'QQA.US'): its
        record is not read under the new spelling, and is not begun again. And a security the workbook holds
        under two symbols at once: neither row is calculated on until it is one position.
    One security has one name in these checks, however a tab writes it (security_key): the calendar - also for the
    bar of a session still open - the last close recorded and what was issued are asked by it; a class share
    stays its own ('QQA.B' is 'QQA-B', never 'QQAB'). The broker's capture is read the same way (_plain_key): the
    positions and stops of 'QQA-B' and of 'QQAB' are no longer added up as one holding, and a class share only the
    broker holds is listed under any of those spellings. The lots are read to the table's last row (600 rows
    before): a second symbol of a security further down is seen.
    Such a row reads CHECK and opens with "NOT READ - ": what was not read, and nothing of the calculation - no
    action, no new stop, no target of it. Its Stop and its Was are the stop of record as the ledger holds it (the
    highest for the lot or for the position's earlier lot, on the basis of the ledger's last row: no factor of a
    run that lacked something rebases it), blank when the ledger holds none; its Target is the ledger's last. No working stop is set beside
    a level on it: the last column keeps the words that are judged on the shares and their cover alone (no stop,
    part covered, over covered, sold at the broker, not at IBKR, price not read, not known), also on a row with
    no stop at all. No action of an earlier run is kept on such a row: whether it still holds for the position
    cannot be told from here.
    `observe` writes the words in front of the calculation and changes nothing; `off` is 1.15.0, value for value.
  THE LEDGER: a row of the day gives way only to a row this run calculated whole, of the same security and the
    same close. A holding that was NOT READ leaves its rows as they are, and so does a second close on the same
    Riyadh day (a half day, summer time): the action issued on the first stays in the ledger. A TAKE PROFIT row
    gives way to a TAKE PROFIT row alone: before any other action of its close it stays, and that row is written
    after it. (1.15.0 dropped every row of the day that the run did not write again: one empty answer of the
    provider emptied the day.) A ledger tab whose first row is not, cell for cell, a header this module wrote, or
    whose rows hold a cell beyond that header's last column, stops the run before anything is calculated.
    [LOT-CARRY] of the rows on the last day of the position's earlier record, the one published last is the
    predecessor (max() answered with the first).
  Not in this version: the recovery of a close the provider does not give, and a record of the close a TAKE
    PROFIT was issued on, of its execution and of its withdrawal. Until the first, a US holding stays CHECK while
    a session its levels read, or one of the 250 its market state reads, has no close; until the second, the
    position whose ledger carries the mark without its row stays CHECK - the original decision and the broker's
    executions are to be verified before any further sale. A share listed fewer than 45 days before its purchase
    has no bars for part of that span and reads CHECK: its listing day is not known here from anything but the
    answer itself. A year of bars is asked for: a lot bought more than about ten months ago lacks the sessions
    before its purchase and reads CHECK until the recovery asks for two years. The exchange's calendar on this
    page ends on 31 Dec 2027. The table of today's picks (information: no page takes an instruction from it) is
    still calculated on the bars as they were read.

1.17.0 (2026-12-23): A MISSING LAST CLOSE IS READ A SECOND TIME, AS EVIDENCE BESIDE A ROW THAT STAYS CHECK. Since 1.16.0 a
US holding whose last close the provider did not give reads CHECK with "NOT READ" until the daily bar is whole. That
stays exactly so. This version adds, beside it, a PROVISIONAL reading of that one close - and nothing it reads can
become an action, a stop, a target, a ledger row, an instruction of the action page or a line of the receipt.
  [RECOVERY] scripts/exit_recovery.py 1.0.0 (new, rule "recovery 1.0.0") accepts a close of the last closed session
    only when two independently delivered readings agree within 5 basis points: for a share, the primary's own
    closing quote - stamped at the exchange's closing second of that session (13:00 New York on a half day; a
    trade stamped later is not the close) - and a second vendor's end-of-day record; for the index, its provider's
    own daily file and a second vendor's record (an index quote is never taken). Refused: another security,
    currency or venue; a reading of another session; a record with a hole in the 20 sessions before, on either
    side; a dividend or a split that goes ex at the missing session or at the next one; a corporate-action record
    that was not read; two endpoints of one vendor (one channel is one reading); readings apart by more than the
    limit (each pair is recorded). Only the last closed session is ever filled.
  [WHAT-IF] What an admissible reading would lead to is worked out by running THIS run again as a what-if on the
    very answers and sheet reads the pass itself got (recorded in order, refusals included), with the close put
    into the one missing bar and nothing else changed: the same clock, settings, broker capture and offers - or
    their absence. The what-if cannot write, print, send, or read anything the pass did not read: an attempt voids
    it. A what-if with nothing put in must first give the pass's own rows value for value, or no reading is given.
    The market's state is rebuilt from closes alone (no range is made up for the index). Every combination of
    admissible readings is run and the structured results are compared before any formatting.
  [PAGE] In mode `on` one sentence is added LAST to the row's Why, after the NOT READ sentence and whatever else
    stands there: "RECOVERED PROVISIONAL - two sources agree within X basis points." (X rounded up) and one of:
    "All tested readings give the same calculation." / "The tested readings do not give one calculation." / "The
    calculation could not be completed for every tested reading." / "The row lacks more than this close." - then
    "Awaiting the primary daily bar." Without two agreeing readings: "... no second reading stands for the close
    of <session>." The sentence carries no action word and no level. The row's action, stop, target, stop check
    and the page's summary are those of 1.16.0.
  [EVIDENCE TAB] The readings and what each would lead to are kept apart from the ledger, in the tab
    `_Exit_Recovery` (rows only ever added; a record is known by a hash of its content, so a repeated or an
    interrupted run leaves each observation once; a RESULT names the readings it stands on, so a revised reading
    is a new result). The authoritative ledger `_Exit_Plan` is not read for this, not written by this and not
    attached to it. When the primary's whole bar is back, the run that calculates on it adds one COMPARED record
    per earlier result: the primary's close, its distance from the recovered value, and whether the calculation
    is the one each reading led to - also when the closes agree within the limit, since a close inside it can
    still move a cent-rounded stop, a target crossing or the market's state.
  [MODES] TFB_EXIT_RECOVERY = observe (default: the readings are taken and one count line is logged; the page, the
    ledger, the mail, the action page and the receipt are those of `off`, byte for byte) | on (the sentence and
    the evidence tab) | off. The second vendor's key is read from the environment by name; without it the
    sentence says no second reading was available. No address, key, body, symbol's candidate action or level is
    logged or mailed.
  [LOG] Two lines counted two populations ("2 of 0 lot(s)"): the dividend-basis line and the news-shadow line now
    count the rows written. A stop that is not given is not compared: "no stop-level comparison available (N
    holding(s) not read)" stands where "no holding with a stop" was printed.
  Not in this version: VERIFIED recovery - no recovered close gives an action; the record of the close a TAKE PROFIT
    was issued on; the two-year request; a close older than the last closed session.

GATE: TFB_EXIT_PLAN = off (default) | observe (compute and print, write and
send nothing) | on. Rollback: repository variable TFB_EXIT_PLAN=off.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import html
import json
import math
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

if __package__ in (None, ""):
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scripts import us_sessions  # noqa: E402
from scripts.daily_plan import (  # noqa: E402
    _col, _read, cell, dividend_tax, fmt, num, parse_date, read_calendar, riyadh_str, table_index, text, write_grid,
)

__version__ = "1.17.0"

UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
LEDGER_TAB = "_Exit_Plan"
PAGE_TAB = "Exit_Plan"
PAGE_WIDTH = 17                                      # 1.13.0: + "Stop check" (a blank column with the rule off)
MAX_LEDGER_ROWS = 3000
LEDGER_HEADERS = [
    "Date", "Run At (Riyadh)", "Symbol", "Lot", "Entry", "Shares", "Last", "Highest Close", "ATR", "R",
    "Stop", "Target", "TP1 Reached", "Action", "Tighten", "Bars To", "Basis", "Market", "Judgment",
    "Stop Without News",                              # 1.8.0 [NEWS-SHADOW]: recorded, read nowhere
    "Stop Check",                                     # 1.13.0 [STOP-CHECK]: the word of the day, read nowhere
]
LEDGER_HEADERS_V112 = LEDGER_HEADERS[:20]            # 1.13.0: a 1.8.0 - 1.12.0 ledger has no Stop Check column
LEDGER_HEADERS_V17 = LEDGER_HEADERS[:19]             # 1.8.0: a 1.7.x ledger has no Stop Without News column
LEDGER_HEADERS_V16 = LEDGER_HEADERS[:18]             # 1.7.0: a 1.6.x ledger has no Judgment column
LEDGER_HEADERS_V15 = LEDGER_HEADERS[:17]             # 1.6.0: a 1.5.0 ledger has no Market column
MARKET_TURN_LABELS_DEFAULT = "weak,stress,drawdown,crash_day"
MARKET_TURN_HOLDABLE = ("crash_day", "drawdown", "stress", "weak")      # calm never turns
# instruments no stock-market label describes (data_engine_v2 5.161.0 _MARKET_HOLD_EXEMPT_TOKENS)
MARKET_TURN_EXEMPT = ("commodity", "fx", "currency", "forex", "index", "fixed income", "sukuk", "bond", "crypto",
                      "future")
INFO_COLS = ("Symbol", "Name", "Asset Class", "Current Price", "Forecast Price (1M)", "Forecast Reliability Score",
             "Confidence Score", "Target Price", "Sector", "Industry")                  # 1.11.0: Sector, Industry
YAHOO_HOSTS = ("query1.finance.yahoo.com", "query2.finance.yahoo.com")
YAHOO_PATH = "/v8/finance/chart/{sym}?range=1y&interval=1d"
YAHOO_UA = "Mozilla/5.0 (tfb-exit-plan)"
READ_ATTEMPTS = 3
READ_RETRY_S = 20
_SLEEP = time.sleep
_CLOCK = time.monotonic                      # 1.17.0: what the recovery's time budget is counted by
NO_STOP_CLASSES = ("fixed income", "sukuk", "bond", "fund", "money market")


def _status_of(e: BaseException) -> str:
    """1.6.3: the HTTP status of a Sheets error for the run log, e.g. " [429]" (never a value of the workbook)."""
    code = getattr(getattr(e, "response", None), "status_code", None) or getattr(getattr(e, "resp", None), "status", None)
    if code is None:
        m = re.search(r"\[(\d{3})\]", str(e))
        code = m.group(1) if m else None
    return " [%s]" % code if code else ""


_QUIET = [0]                                         # 1.17.0 [RECOVERY]: inside a what-if nothing is printed (its actions are hypothetical)


def _out(msg: str) -> None:
    if _QUIET[0]:
        return
    print("[exit_plan %s] %s" % (__version__, msg), flush=True)


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def _env_num(name: str, default: float, lo: float, hi: float) -> float:
    try:
        v = float(_env(name, str(default)))
    except ValueError:
        return default
    return min(hi, max(lo, v)) if math.isfinite(v) else default


def mode() -> str:
    v = _env("TFB_EXIT_PLAN", "off").lower()
    return v if v in ("off", "observe", "on") else "off"


def log_detail() -> bool:
    """1.6.1: may the run log name holdings and their levels? TFB_EXIT_LOG_DETAIL = on | off | auto (default:
    not on GitHub Actions, whose logs are public for this repository)."""
    v = _env("TFB_EXIT_LOG_DETAIL", "auto").lower()
    if v in ("on", "1", "true", "yes"):
        return True
    if v in ("off", "0", "false", "no"):
        return False
    return (os.environ.get("GITHUB_ACTIONS") or "").strip().lower() != "true"


def market_turn_mode() -> str:
    """1.6.0: TFB_EXIT_MARKET_TURN = observe (default; also an unknown word) | on | off."""
    v = _env("TFB_EXIT_MARKET_TURN", "observe").lower()
    if v in ("on", "enforce", "1", "true", "yes"):
        return "on"
    if v in ("off", "0", "false", "no"):
        return "off"
    return "observe"


def stop_judgment_mode() -> str:
    """1.7.0: TFB_EXIT_STOP_JUDGMENT = observe (default; also an unknown word) | off. There is no 'on': the judgment
    is a note until its record has been reviewed with the owner."""
    return "off" if _env("TFB_EXIT_STOP_JUDGMENT", "observe").lower() in ("off", "0", "false", "no") else "observe"


def sj_sector_mode() -> str:
    """1.11.0 [SJ-SECTOR]: TFB_EXIT_SJ_SECTOR = observe (default; also an unknown word) | off (= 1.10.0)."""
    return "off" if _env("TFB_EXIT_SJ_SECTOR", "observe").lower() in ("off", "0", "false", "no") else "observe"


def capture_lots_mode() -> str:
    """1.9.0 [CAPTURE-LOTS]: off (the code's default) | observe (their own table) | on (rows of HOLDINGS)."""
    v = _env("TFB_EXIT_CAPTURE_LOTS", "off").lower()
    return v if v in ("off", "observe", "on") else "off"


def lot_carry_mode() -> str:
    """1.10.0 [LOT-CARRY]: TFB_EXIT_LOT_CARRY = observe (default; also an unknown word) | on | off."""
    v = _env("TFB_EXIT_LOT_CARRY", "observe").lower()
    if v in ("on", "1", "true", "yes"):
        return "on"
    if v in ("off", "0", "false", "no"):
        return "off"
    return "observe"


def basis_snap_mode() -> str:
    """1.14.1 [BASIS-EXACT]: TFB_EXIT_BASIS_SNAP = on (default; also an unknown word) | off (1.14.0's arithmetic)."""
    return "off" if _env("TFB_EXIT_BASIS_SNAP", "on").lower() in ("off", "0", "false", "no") else "on"


def state_mode() -> str:
    """1.12.0 [STATE]: TFB_EXIT_STATE = off (default; also an unknown word) | observe | enforce."""
    v = _env("TFB_EXIT_STATE", "off").lower()
    return v if v in ("observe", "enforce") else "off"


def evidence_mode() -> str:
    """1.16.0 [EVIDENCE]: TFB_EXIT_EVIDENCE = on (default; also an unknown word) | observe | off."""
    v = _env("TFB_EXIT_EVIDENCE", "on").lower()
    return v if v in ("observe", "off") else "on"


def recovery_mode() -> str:
    """1.17.0 [RECOVERY]: TFB_EXIT_RECOVERY = observe (default; also an unknown word) | on | off. observe: the recovered
    readings are worked out and counted in the log, and nothing else of the run differs from off."""
    v = _env("TFB_EXIT_RECOVERY", "observe").lower()
    return v if v in ("on", "off") else "observe"


def stop_check_mode() -> str:
    """1.13.0 [STOP-CHECK]: TFB_EXIT_STOP_CHECK = off (default; also an unknown word: the 1.12.0 page) | on."""
    return "on" if _env("TFB_EXIT_STOP_CHECK", "off").lower() in ("on", "1", "true", "yes") else "off"


def state_from() -> _dt.date:
    """1.12.0 [STATE]: the first purchase date whose first stop the state rule sets (TFB_EXIT_STATE_FROM, ISO date;
    2026-12-07 by default and for a word that is not a date). An earlier lot keeps the first stop it was given."""
    try:
        return _dt.date.fromisoformat(_env("TFB_EXIT_STATE_FROM", "2026-12-07"))
    except ValueError:
        return _dt.date(2026, 12, 7)


def _state_wide(s: Optional[Dict[str, Any]]) -> bool:
    """1.12.0 [STATE]: calm, or a shock that is rising - the states in which the wide rule applies."""
    return bool(s) and (s.get("state") == "calm" or (s.get("state") == "shock" and bool(s.get("rising"))))


def _state_words(s: Dict[str, Any]) -> str:
    if s.get("state") == "shock":
        return "in a shock and %s" % ("rising" if s.get("rising") else "still falling")
    return text(s.get("state")) or "not read"


def market_turn_labels() -> frozenset:
    """1.6.0: TFB_EXIT_MARKET_TURN_LABELS, the labels that turn a market (calm and unknown words skipped)."""
    raw = os.environ.get("TFB_EXIT_MARKET_TURN_LABELS")
    if raw is None:
        raw = MARKET_TURN_LABELS_DEFAULT
    return frozenset(w for w in (p.strip().lower() for p in raw.split(",")) if w in MARKET_TURN_HOLDABLE)


def knobs() -> Dict[str, Any]:
    k = {
        "atr_init": _env_num("TFB_EXIT_ATR_INIT", 3.0, 1.0, 6.0),
        "min_pct": _env_num("TFB_EXIT_MIN_PCT", 8.0, 2.0, 30.0),
        "max_pct": _env_num("TFB_EXIT_MAX_PCT", 12.0, 2.0, 30.0),
        "sr_max_pct": _env_num("TFB_EXIT_SR_MAX_PCT", 8.0, 2.0, 30.0),
        "trail": _env_num("TFB_EXIT_TRAIL_ATR", 3.0, 1.0, 6.0),
        "trail_tight": _env_num("TFB_EXIT_TRAIL_TIGHT_ATR", 2.0, 1.0, 6.0),
        "be_pct": _env_num("TFB_EXIT_BE_PCT", 0.3, 0.0, 5.0),
        "time_sessions": int(_env_num("TFB_EXIT_TIME_SESSIONS", 45, 5, 250)),
        "news_days": int(_env_num("TFB_EXIT_NEWS_DAYS", 3, 0, 30)),
        "fc_rel_min": _env_num("TFB_EXIT_FC_REL_MIN", 70, 0, 100),
        "earn_warn_days": int(_env_num("TFB_EXIT_EARN_WARN_DAYS", 5, 0, 30)),
        "div_warn_days": int(_env_num("TFB_EXIT_DIV_WARN_DAYS", 10, 0, 60)),
        "wht": _env_num("TFB_EXIT_WHT_PCT", 30.0, 0.0, 100.0),
        "mail": _env("TFB_EXIT_MAIL", "0") in ("1", "true", "on", "yes"),
        "ibkr_max_h": _env_num("TFB_EXIT_IBKR_MAX_AGE_H", 30.0, 1.0, 240.0),      # 1.3.2
        "tab_orders": "legacy" if _env("TFB_EXIT_TAB_ORDERS", "capture").lower() == "legacy" else "capture",  # 1.14.2
        "ibkr_session_max_h": _env_num("TFB_EXIT_IBKR_SESSION_MAX_AGE_H", 2.5, 0.25, 240.0),   # 1.14.0
        "div_net": _env("TFB_EXIT_DIV_NET", "on").lower() not in ("off", "0", "false", "no"),   # 1.4.0
        "broker_floor": _env("TFB_EXIT_BROKER_FLOOR", "on").lower() not in ("off", "0", "false", "no"),   # 1.5.0
        "market_turn": market_turn_mode(),                                                              # 1.6.0
        "market_turn_labels": market_turn_labels(),
        "offers": _env("TFB_EXIT_OFFERS", "on").lower() not in ("off", "0", "false", "no"),             # 1.7.0
        "offer_doubt_pct": _env_num("TFB_EXIT_OFFER_DOUBT_PCT", 50.0, 0.0, 100.0),
        "offer_gap_pct": _env_num("TFB_EXIT_OFFER_GAP_PCT", 8.0, 0.5, 50.0),
        "offer_near_pct": _env_num("TFB_EXIT_OFFER_NEAR_PCT", 0.5, 0.0, 5.0),
        "offer_warn_days": int(_env_num("TFB_EXIT_OFFER_WARN_DAYS", 5, 0, 60)),
        "stop_judgment": stop_judgment_mode(),                                                          # 1.7.0
        "sj_window": int(_env_num("TFB_EXIT_SJ_WINDOW", 15, 5, 60)),
        "sj_drop": _env_num("TFB_EXIT_SJ_DROP_PCT", 8.0, 1.0, 50.0),
        "sj_market": _env_num("TFB_EXIT_SJ_MARKET_PCT", 5.0, 0.5, 50.0),
        "sj_alone": _env_num("TFB_EXIT_SJ_ALONE_PCT", 1.0, 0.0, 50.0),
        "sj_margin": _env_num("TFB_EXIT_SJ_MARGIN_PCT", 5.0, 0.0, 50.0),
        "sj_hard": _env_num("TFB_EXIT_SJ_HARD_PCT", 15.0, 2.0, 80.0),
        "sj_near": _env_num("TFB_EXIT_SJ_NEAR_PCT", 3.0, 0.0, 30.0),
        "sj_sector": sj_sector_mode(),                                                                  # 1.11.0
        "capture_lots": capture_lots_mode(),                                                            # 1.9.0
        "capture_lot_days": int(_env_num("TFB_EXIT_CAPTURE_LOT_DAYS", 7, 1, 30)),
        "news_asof": _env("TFB_EXIT_NEWS_ASOF", "on").lower() not in ("off", "0", "false", "no"),       # 1.10.0
        "lot_carry": lot_carry_mode(),                                                                  # 1.10.0
        "basis_snap": basis_snap_mode(),                                                                # 1.14.1
        "state_mode": state_mode(),                                                                     # 1.12.0
        "evidence": evidence_mode(),                                                                    # 1.16.0
        "recovery": recovery_mode(),                                                                    # 1.17.0
        "wide_atr_init": _env_num("TFB_EXIT_WIDE_ATR_INIT", 4.0, 1.0, 8.0),
        "wide_min_pct": _env_num("TFB_EXIT_WIDE_MIN_PCT", 10.0, 2.0, 30.0),
        "wide_max_pct": _env_num("TFB_EXIT_WIDE_MAX_PCT", 15.0, 2.0, 30.0),
        "wide_trail": _env_num("TFB_EXIT_WIDE_TRAIL_ATR", 4.0, 1.0, 8.0),
        "state_floor_pct": _env_num("TFB_EXIT_STATE_FLOOR_PCT", 15.0, 5.0, 50.0),
        "state_from": state_from(),
        "stop_check": stop_check_mode(),                                                                # 1.13.0
        "stop_check_tol": _env_num("TFB_EXIT_STOP_CHECK_TOL_PCT", 1.0, 0.0, 20.0),
    }
    k["sj_alone"] = min(k["sj_alone"], k["sj_market"])
    k["min_pct"] = min(k["min_pct"], k["max_pct"])
    k["wide_min_pct"] = min(k["wide_min_pct"], k["wide_max_pct"])                                      # 1.12.0
    k["trail_tight"] = min(k["trail_tight"], k["trail"])
    return k


# ----------------------------------------------------------------------------- #
# Bars and the rule (pure)
# ----------------------------------------------------------------------------- #
Bar = Tuple[_dt.date, float, float, float, float, float]   # date, open, high, low, close, adjustment factor


def parse_chart(payload: Dict[str, Any]) -> List[Bar]:
    """Daily bars from a Yahoo v8 chart payload, dividend-adjusted when the payload carries the adjusted
    close (factor = adjusted close / close, applied to all four prices); a bar without all four prices is
    dropped."""
    try:
        r = payload["chart"]["result"][0]
        ts = r.get("timestamp") or []
        q = r["indicators"]["quote"][0]
        off = int((r.get("meta") or {}).get("gmtoffset") or 0)
    except (KeyError, IndexError, TypeError, ValueError):
        return []
    try:
        adj = r["indicators"]["adjclose"][0]["adjclose"]
    except (KeyError, IndexError, TypeError):
        adj = None
    out: Dict[_dt.date, Bar] = {}
    for i, t in enumerate(ts):
        try:
            o, h, lo, c = (float(q[key][i]) for key in ("open", "high", "low", "close"))
        except (TypeError, ValueError, KeyError, IndexError):
            continue
        if not all(math.isfinite(x) and x > 0 for x in (o, h, lo, c)) or h < lo:
            continue
        f = 1.0
        try:
            a = float(adj[i]) if adj is not None else None
            if a is not None and math.isfinite(a) and a > 0:
                f = a / c
        except (TypeError, ValueError, IndexError):
            f = 1.0
        if not 0.2 <= f <= 1.5:
            f = 1.0                                      # an implausible factor is not applied
        d = _dt.datetime.fromtimestamp(int(t) + off, UTC).date()
        out[d] = (d, o * f, h * f, lo * f, c * f, f)
    return [out[d] for d in sorted(out)]


def split_open_session(payload: Dict[str, Any], bars: List[Bar], now_ts: float,
                       ysym: Optional[str] = None) -> Tuple[List[Bar], Optional[float]]:
    """(completed bars, live price). While the venue's regular session is open (Yahoo's currentTradingPeriod), the
    last daily bar is the session so far: it is set aside and its close is the live price.
    1.15.0 [US-CALENDAR]: a US stock or fund (`ysym`, else the payload's own symbol) is read by the exchange's calendar
    and not by the provider's session times, which can be missing or say 16:00 on a half day (ChatGPT P1, 23 Dec 2026):
    a bar counts when its session has closed; a bar of a closed day, or of a session not begun, is no bar at all."""
    try:
        meta = payload["chart"]["result"][0].get("meta") or {}
    except (KeyError, IndexError, TypeError, AttributeError):
        meta = {}
    if us_sessions.us_stock(urllib.parse.unquote(str(ysym or meta.get("symbol") or ""))):
        now = _dt.datetime.fromtimestamp(now_ts, UTC)
        state = [us_sessions.bar_state(b[0], now) for b in bars]
        live = [b[4] for b, s in zip(bars, state) if s == "open"]
        return [b for b, s in zip(bars, state) if s == "done"], live[-1] if live else None
    try:
        reg = (meta.get("currentTradingPeriod") or {}).get("regular") or {}
        start, end = int(reg["start"]), int(reg["end"])
        off = int(meta.get("gmtoffset") or 0)
    except (KeyError, IndexError, TypeError, ValueError):
        return bars, None
    if bars and start <= now_ts < end and bars[-1][0] == _dt.datetime.fromtimestamp(start + off, UTC).date():
        return bars[:-1], bars[-1][4]
    return bars, None


DIV_KEEP_MIN, DIV_KEEP_MAX = 0.5, 0.995      # 1.4.0: the kept share of a dividend that is applied


def read_dividend_tax(values: Sequence[Sequence[Any]]) -> Dict[str, Dict[_dt.date, float]]:
    """1.4.0 [DIV-NET]: {SYMBOL: {ex-date: kept share}} from _Dividend_Log. Rows with a positive Amount are the
    dividend; rows with a negative Amount are the tax recorded against the same symbol and ex-date. Listed only when
    the kept share (net / gross) lies in [DIV_KEEP_MIN, DIV_KEEP_MAX): a dividend with no tax row stays gross, and an
    implausible ratio (a typing error, a reversal) is not applied."""
    h, col = table_index(values, ("Symbol", "Ex-Date", "Amount"))
    if h is None:
        return {}
    sums: Dict[Tuple[str, _dt.date], List[float]] = {}
    for r in list(values)[h + 1:]:
        sym, ex, amt = text(cell(r, col.get("Symbol"))).upper(), parse_date(cell(r, col.get("Ex-Date"))), num(
            cell(r, col.get("Amount")))
        if not sym or ex is None or amt is None or not math.isfinite(amt) or amt == 0:
            continue
        g = sums.setdefault((sym, ex), [0.0, 0.0])           # [gross, net]
        g[0] += max(0.0, amt)
        g[1] += amt
    out: Dict[str, Dict[_dt.date, float]] = {}
    for (sym, ex), (gross, net) in sums.items():
        if gross > 0 and DIV_KEEP_MIN <= net / gross < DIV_KEEP_MAX:
            out.setdefault(sym, {})[ex] = net / gross
    return out


def net_of_tax(bars: Sequence[Bar], kept: Optional[Dict[_dt.date, float]],
               after: _dt.date) -> Tuple[List[Bar], List[float]]:
    """1.4.0 [DIV-NET]: (the bars with each listed dividend counted net of its tax, [tax percent of each one
    applied]). Across an ex-date Yahoo's factor steps by g = 1 - dividend / previous close; the bars before it are
    rescaled so the step is 1 - kept x dividend / previous close. Only an ex-date after `after` (the purchase)
    counts - the lot received nothing of an earlier dividend - and only where the history shows the step on the
    first bar at or within a week after that date."""
    out = list(bars)
    applied: List[float] = []
    for ex in sorted(kept or {}):
        keep = (kept or {})[ex]
        if ex <= after or not DIV_KEEP_MIN <= keep < DIV_KEEP_MAX:
            continue
        idx = next((i for i, b in enumerate(out) if b[0] >= ex), None)
        if not idx or (out[idx][0] - ex).days > 7 or len(out[idx]) <= 5 or len(out[idx - 1]) <= 5:
            continue
        g = out[idx - 1][5] / out[idx][5]
        if not 0.2 <= g < 1 - 1e-6:
            continue                                          # the history carries no dividend step there
        m = (1 - keep * (1 - g)) / g
        out[:idx] = [(b[0], b[1] * m, b[2] * m, b[3] * m, b[4] * m, b[5] * m) if len(b) > 5 else b for b in out[:idx]]
        applied.append((1 - keep) * 100.0)
    return out, applied


def atr(bars: Sequence[Bar], end: int, n: int = 14) -> Optional[float]:
    """Average true range of the n bars ending at index `end` (inclusive); None with fewer than n/2."""
    trs = []
    for i in range(max(1, end - n + 1), end + 1):
        h, lo = bars[i][2], bars[i][3]
        pc = bars[i - 1][4]
        trs.append(max(h - lo, abs(h - pc), abs(lo - pc)))
    return sum(trs) / len(trs) if len(trs) >= max(2, n // 2) else None


def yahoo_symbol(symbol: str) -> str:
    s = text(symbol).upper()
    if s.endswith(".US"):
        return s[:-3].replace(".", "-")
    return s


def _round(x: Optional[float]) -> Optional[float]:
    return None if x is None else round(x, 4)


def exit_levels(symbol: str, entry: float, entry_date: _dt.date, bars: Sequence[Bar], info: Dict[str, Any],
                prev: Dict[str, Any], k: Dict[str, Any], today: _dt.date) -> Dict[str, Any]:
    """The stop, target and action for one lot. `prev` = the last ledger row for the same lot (or {})."""
    res: Dict[str, Any] = {"symbol": symbol, "entry": entry, "ok": False, "why": [], "tighten": []}
    if not bars or entry <= 0:
        res["action"], res["why"] = "CHECK", ["no daily price history"]
        return res
    idx_e = max((i for i, b in enumerate(bars) if b[0] <= entry_date), default=None)
    f_e = bars[idx_e][5] if idx_e is not None and len(bars[idx_e]) > 5 else 1.0
    buy = entry
    entry = buy * f_e
    res["entry"] = entry
    a_e = atr(bars, idx_e) if idx_e is not None else None
    if a_e is None:
        a_e = atr(bars, min(len(bars) - 1, 14))      # bought before the history starts: the earliest ATR
        if a_e is not None and bars[min(len(bars) - 1, 14)][0] > entry_date:                      # 1.10.0
            res["atr_note"] = ("the first stop uses the ATR of the bars to %s, after the buy date of %s: an estimate "
                               "made when the history became available" % (
                                   bars[min(len(bars) - 1, 14)][0].isoformat(), entry_date.isoformat()))
    a_now = atr(bars, len(bars) - 1)
    if a_e is None or a_now is None:
        res["action"], res["why"] = "CHECK", ["not enough daily bars for an ATR"]
        return res
    sm = k.get("state_mode", "off")                                                # 1.12.0 [STATE]
    s_now, s_entry = info.get("state_now") or {}, info.get("state_entry") or {}
    st_live, wide_now = sm == "enforce", _state_wide(s_now)
    wide_first = sm != "off" and _state_wide(s_entry) and entry_date >= k.get("state_from", _dt.date.max)
    hi_pct = k["sr_max_pct"] if symbol.upper().endswith(".SR") else k["max_pct"]
    lo_pct = min(k["min_pct"], hi_pct)
    atr_init = k["atr_init"]
    if wide_first and st_live:                          # bought in a calm or rising market: the wide first stop
        hi_pct, atr_init = k["wide_max_pct"], k["wide_atr_init"]
        lo_pct = min(k["wide_min_pct"], hi_pct)
    dist_pct = min(hi_pct, max(lo_pct, atr_init * a_e / entry * 100.0))
    r = entry * dist_pct / 100.0
    init_stop = entry - r
    since = [b for b in bars if b[0] >= entry_date] or [bars[-1]]
    hc = max(b[4] for b in since)
    after = [b for b in bars if b[0] > entry_date]      # the buy day's high may come before the fill
    hh = max((b[2] for b in after), default=0.0)
    last = bars[-1]
    closes = [b[4] for b in bars[-20:]]
    sma20 = sum(closes) / len(closes)
    # 1.1.0: bought in a session that has not closed yet. 1.9.0: or a lot whose buy date is not known (a provisional
    # lot): no close can be judged against it, whatever the date of the last bar
    fresh = last[0] < entry_date or bool(info.get("no_buy_date"))
    if fresh:
        hc = entry
    r_high = (hc - entry) / r
    news_neg = int(info.get("news_neg") or 0)
    if news_neg:
        res["tighten"].append("negative news (%d item%s in %d days)" % (
            news_neg, "" if news_neg == 1 else "s", k["news_days"]))
    fc, rel = info.get("forecast_1m"), info.get("reliability")
    if fc is not None and rel is not None and rel >= k["fc_rel_min"] and fc < last[4]:
        res["tighten"].append("1-month forecast %s is below the last close (reliability %.0f)" % (fmt(fc), rel))
    if r_high >= 2 and last[4] < sma20:
        res["tighten"].append("close under its 20-day average after +%.1fR" % r_high)
    trail_base = k["wide_trail"] if (st_live and wide_now) else k["trail"]        # 1.12.0 [STATE]
    trail_k = k["trail_tight"] if res["tighten"] else trail_base
    stop = init_stop
    if r_high >= 1:
        stop = max(stop, entry * (1 + k["be_pct"] / 100.0), hc - trail_k * a_now)
    # 1.8.0 [NEWS-SHADOW]: the same stop with the negative-news reason taken out (any other reason still tightens)
    news_reasons = [t for t in res["tighten"] if t.startswith("negative news")]
    trail_nn = k["trail_tight"] if len(res["tighten"]) > len(news_reasons) else trail_base
    stop_nn = init_stop
    if r_high >= 1:
        stop_nn = max(stop_nn, entry * (1 + k["be_pct"] / 100.0), hc - trail_nn * a_now)
    prev_stop = was_stop = None
    if prev:
        # a dividend paid since the last run re-adjusts the history (and the entry); the stop is rebased with it
        norm = num(prev.get("StopNorm"))
        prev_stop = norm * f_e if norm is not None else num(prev.get("Stop"))
        if "Was" in prev:                                  # 1.1.0: the stop before this close (prior_row)
            wnorm = num(prev.get("WasNorm"))
            was_stop = wnorm * f_e if wnorm is not None else num(prev.get("Was"))
        else:
            was_stop = prev_stop
    if prev_stop is not None and prev_stop > stop:
        stop = prev_stop                                   # the stop never moves down
    if prev:                                               # 1.8.0: the shadow follows its own history
        nn_norm = num(prev.get("StopNNNorm"))
        prev_nn = nn_norm * f_e if nn_norm is not None else num(prev.get("StopNN"))
        prev_nn = prev_stop if prev_nn is None else prev_nn
        if prev_nn is not None and prev_nn > stop_nn:
            stop_nn = prev_nn
    bs = info.get("broker_stop")                           # 1.5.0 [BROKER-FLOOR]
    # The floor is the LOWEST working stop of the IBKR capture ("broker_stop_floor", set by run()); the workbook's
    # older broker tabs keep the highest per symbol and never set it. A direct caller's broker_stop is its floor.
    fl = info.get("broker_stop_floor", bs) if k.get("broker_floor") else None
    rule_stop, floored = stop, False
    if fl is not None and stop * 1.0025 < fl < last[4]:
        stop, floored = fl, True                           # never below the stop working at the broker
    if fl is not None and stop_nn * 1.0025 < fl < last[4]:
        stop_nn = fl                                       # 1.8.0: the shadow takes the same floor
    # the broker already carries the stop of record (on a re-run of the same close the ledger holds the floor, so
    # `floored` is False while the earlier stop is still the one "before this close"): never a RAISE STOP to-do
    carried = floored or (fl is not None and fl >= stop * 0.9975 and fl < last[4])
    step = max(1, int(math.floor(r_high)) + 1)
    target = entry + step * r
    tp1 = hh >= entry + r
    touch = next((b for b in after if b[2] >= entry + r), None)
    tp1_now = last[4] >= entry + r                      # the report runs after the close: the close decides
    sessions = sum(1 for b in bars if b[0] > entry_date)
    offer = info.get("offer") if k.get("offers") and not fresh else None          # 1.7.0 [OFFER]
    held = bool(offer) and offer.get("sale") == "manual"
    if held:
        # the stop of record is frozen at its value before this close: a price pinned to an offer has a shrinking
        # ATR, and a trail that follows it sells on noise
        frozen = was_stop if was_stop is not None else prev_stop
        if frozen is not None:
            stop = frozen
        stop_nn = stop                                     # 1.8.0: a frozen stop has no news to take out
        floored = carried = False
        res["tighten"] = []                              # nothing tightens a stop that is not in force
        target = offer["price"]                          # Codex P2 on #1084: the offer price itself, also above the next R step
    elif offer:
        target = min(target, offer["price"])             # sale = rule: the price rule's target, capped at the offer
    res.update({"ok": True, "basis": f_e, "atr": a_now, "atr_entry": a_e, "atr_pct": a_now / last[4] * 100.0, "r": r,
                "dist_pct": dist_pct, "init_stop": init_stop, "hc": hc, "last": last[4], "bars_to": last[0],
                "r_high": r_high, "stop": stop, "prev_stop": was_stop, "target": target, "tp1": tp1,
                "trail_k": trail_k, "sessions": sessions, "stop_no_news": min(stop_nn, stop),
                "news_tightened": bool(news_reasons) and not held, "pl_pct": (last[4] / entry - 1) * 100.0,
                "stop_gap_pct": (1 - stop / last[4]) * 100.0, "fresh": fresh})
    if fresh:
        live_px = info.get("live")
        res["pl_pct"] = (live_px / entry - 1) * 100.0 if live_px else None
    tp1_before = text(prev.get("TP1 Before", prev.get("TP1 Reached"))).lower() == "yes" if prev else False
    tp1_today = text(prev.get("TP1 Today")).lower() == "yes" if prev else False
    if fresh:                                             # Codex P2 on #959: no close since the purchase yet
        res["action"] = "HOLD"
        res["why"].append("bought on %s: no close since the purchase yet, so the close rules wait for the first one; "
                          "the initial stop %s and the first target %s apply" % (entry_date.isoformat(), fmt(stop),
                                                                                 fmt(entry + r)))
    elif held:
        offer_action(res, offer, bars, k, today)
    elif last[4] <= stop:
        # 1.12.0 [STATE]: a first stop reached on a day the whole market is in a shock and still falling
        floor = entry * (1 - k.get("state_floor_pct", 15.0) / 100.0)
        pause = (sm != "off" and s_now.get("state") == "shock" and not s_now.get("rising") and r_high < 1
                 and last[4] > floor)
        if pause and st_live:
            res["action"] = "HOLD"
            res["state_pause"] = True
            res["state_floor"] = floor                 # 1.13.0 [STOP-CHECK]: a reading of this page, never an order
            res["why"].append("last close %s is at or below the first stop %s on a day the US market is in a shock "
                              "and still falling: the state rule does not sell it while the close stays above %s "
                              "(%g%% under the entry); the stop of record is unchanged, and a stop order working at "
                              "the broker still fills" % (fmt(last[4]), fmt(stop), fmt(floor),
                                                          k.get("state_floor_pct", 15.0)))
        else:
            res["action"] = "SELL"
            res["why"].append("last close %s is at or below the stop %s" % (fmt(last[4]), fmt(stop)))
            if pause:
                res["why"].append("[observe] state rule: the US market is in a shock and still falling - a first "
                                  "stop would not be sold while the close stays above %s" % fmt(floor))
    elif tp1_today:                                       # issued on this close by an earlier run: it stays
        res["action"] = "TAKE PROFIT"
        res["why"].append("first target %s reached (+1R): sell half (issued on the close of %s); the stop rises to "
                          "at least the entry" % (fmt(entry + r), last[0].isoformat()))
    elif tp1 and not tp1_before and tp1_now and not (st_live and wide_now):
        res["action"] = "TAKE PROFIT"
        res["why"].append("first target %s reached (+1R): sell half; the stop rises to at least the entry"
                          % fmt(entry + r))
        if sm == "observe" and wide_now:
            res["why"].append("[observe] state rule: the US market is %s - no half would be sold at the first target"
                              % _state_words(s_now))
    elif was_stop is not None and stop > was_stop * 1.0025 and not carried:
        res["action"] = "RAISE STOP"
        res["why"].append("raise the stop %s -> %s" % (fmt(was_stop), fmt(stop)))
    elif was_stop is None and r_high >= 1 and not carried:
        res["action"] = "RAISE STOP"
        res["why"].append("the stop belongs at %s (+%.1fR at the high)" % (fmt(stop), r_high))
    elif sessions >= k["time_sessions"] and r_high < 1:
        res["action"] = "REVIEW"
        res["why"].append("%d sessions without +1R" % sessions)
    else:
        res["action"] = "HOLD"
        res["why"].append("+%.1fR at the high; stop %.1f%% under the last close" % (
            max(0.0, r_high), res["stop_gap_pct"]))
    if st_live and not held and not fresh and res["action"] != "SELL":             # 1.12.0 [STATE]: what it changed
        if wide_now and tp1 and not tp1_before and tp1_now and not tp1_today:
            res["why"].append("state rule: first target %s reached (+1R) while the US market is %s - no half is sold; "
                              "the half sale waits for a weak or falling market" % (fmt(entry + r),
                                                                                    _state_words(s_now)))
        if wide_now and r_high >= 1 and not res["tighten"]:
            res["why"].append("state rule: the US market is %s - the trail is %gxATR" % (_state_words(s_now),
                                                                                         trail_base))
        if wide_first:
            res["why"].append("state rule: bought in a market that was %s - the first stop is %gxATR, kept between "
                              "%g%% and %g%% of the entry" % (_state_words(s_entry), k["wide_atr_init"],
                                                              k["wide_min_pct"], k["wide_max_pct"]))
    elif sm == "observe" and wide_first and not held and not fresh:
        res["why"].append("[observe] state rule: bought in a market that was %s - the first stop would be %gxATR, "
                          "kept between %g%% and %g%% of the entry" % (_state_words(s_entry), k["wide_atr_init"],
                                                                       k["wide_min_pct"], k["wide_max_pct"]))
    if tp1 and not tp1_now and not tp1_before and touch is not None and not held:
        res["why"].append("the first target %s was touched on %s (high %s) and the price is back under it" % (
            fmt(entry + r), touch[0].isoformat(), fmt(touch[2])))
    if offer and not held:                                # 1.7.0: sale = rule - the price rule stays in force
        res["offer"] = _offer_view(offer, bars, last[4], today)
        res["why"].append("%s: the target is capped at the offer price; if its shares were tendered, a sell order "
                          "on them can open a short position" % offer_words(res["offer"]))
    if f_e < 0.995:
        tax = info.get("div_tax_pct") or []                # 1.4.0 [DIV-NET]
        res["why"].append("entry %s is the buy price %s adjusted for the dividends paid since%s" % (
            fmt(entry), fmt(buy), (", net of the %s%% tax withheld (dividend log)" % "/".join(
                "%g" % round(t, 1) for t in tax)) if tax else ""))
    if res["tighten"] and not held:
        res["why"].append("trail tightened to %gxATR: %s" % (trail_k, "; ".join(res["tighten"])))
    ed = info.get("earn_days")
    if ed is not None and 0 <= ed <= k["earn_warn_days"] and not held:
        res["why"].append("earnings %s: a gap can jump the stop - decide to hold through or sell half" % (
            "today" if ed == 0 else "in %d day(s)" % ed))
    live = info.get("live")
    res["live"] = live
    if held:
        return res                                        # no stop is in force: nothing to compare with a stop
    if live is not None and live <= stop:
        res["why"].append("live price %s is at or under the stop %s (a broker stop fills intraday; the rule acts on "
                          "the close)" % (fmt(live), fmt(stop)))
    if floored:                                           # 1.5.0 [BROKER-FLOOR]
        res["why"].append("the stop of record is the stop working at IBKR (%s), above the rule's %s: a stop never "
                          "falls back" % (fmt(fl), fmt(rule_stop)))
    elif carried and was_stop is not None and stop > was_stop * 1.0025:
        res["why"].append("the stop working at IBKR (%s) already carries the stop of record %s: nothing to raise"
                          % (fmt(fl), fmt(stop)))
    if bs is not None and bs < stop * 0.9975:
        res["why"].append("broker stop %s is under the plan's %s" % (fmt(bs), fmt(stop)))
    return res


# 1.7.0 [OFFER] -------------------------------------------------------------------
def _offer_view(offer: Dict[str, Any], bars: Sequence[Bar], last: float, today: _dt.date) -> Dict[str, Any]:
    """The offer with its reading for the page: days left, the gap to the offer and what the price implies about
    completion against the close before it (that close as printed on its day: adjusted close / its factor)."""
    from core import corporate_offers as co  # noqa: PLC0415 - stdlib only
    before = co.close_before(offer, [(b[0], b[4] / (b[5] if len(b) > 5 and b[5] else 1.0)) for b in bars])
    out = dict(offer)
    out.update(co.reading(offer, last, today, before))
    out["label"] = co.label(offer)
    return out


def offer_words(o: Dict[str, Any]) -> str:
    """'cash offer 16.25 a share (cash tender by X, conditional), open until 2026-12-10 - 14 day(s) left ...'."""
    days = o["days_left"]
    out = "cash offer %s a share (%s), open until %s - %s, and the broker's cut-off comes earlier" % (
        fmt(o["price"]), o["label"], o["expires"].isoformat(),
        "the last day" if days == 0 else "%d day%s left" % (days, "" if days == 1 else "s"))
    gap = o.get("gap_pct")
    if gap is not None:
        out += "; the last close is %.1f%% %s it" % (abs(gap), "under" if gap >= 0 else "above")
        if o.get("implied_pct") is not None:
            out += (", which against the close before the offer (%s) prices about %.0f%% that it completes (a rough "
                    "reading)" % (fmt(o["before"]), o["implied_pct"]))
    return out


def offer_action(res: Dict[str, Any], offer: Dict[str, Any], bars: Sequence[Bar], k: Dict[str, Any],
                 today: _dt.date) -> None:
    """HOLD or REVIEW for a holding under a standing cash offer whose sale is the owner's manual decision: the offer's
    own terms decide - the gap to it, what the price implies about completion, the days left - never the price stop."""
    o = _offer_view(offer, bars, res["last"], today)
    res["offer"], res["offer_held"] = o, True
    gap, implied, days = o.get("gap_pct"), o.get("implied_pct"), o["days_left"]
    flags: List[str] = []
    if gap is not None and gap <= k["offer_near_pct"]:
        flags.append("the market pays the offer now (the last close is within %g%% of it or above it): a sale in the "
                     "market takes that price without the wait or the conditions" % k["offer_near_pct"])
    if implied is not None and implied < k["offer_doubt_pct"]:
        flags.append("the price puts the offer in doubt (it prices under %g%% that it completes): read today's news "
                     "on it before anything else" % k["offer_doubt_pct"])
    elif implied is None and gap is not None and gap > k["offer_gap_pct"]:
        flags.append("the price puts the offer in doubt (the last close is more than %g%% under it): read today's "
                     "news on it before anything else" % k["offer_gap_pct"])
    if days <= k["offer_warn_days"]:
        flags.append("%s: decide - sell in the market, tender at the broker, or keep the shares" % (
            "the offer closes today" if days == 0 else "%d day%s to the last day" % (days, "" if days == 1 else "s")))
    res["action"] = "REVIEW" if flags else "HOLD"
    res["why"].append(offer_words(o))
    res["why"] += flags
    res["why"].append("the sale is the owner's manual decision: no stop order is asked for; the stop of record %s is "
                      "frozen while the offer stands and the target is the offer price; the market-turn rule does "
                      "not apply (the price follows the offer, not the market)" % fmt(res["stop"]))


# 1.7.0 [STOP-JUDGMENT] -----------------------------------------------------------
SJ_WORDS = {"with_market": "WITH ITS MARKET", "alone": "ON ITS OWN", "mixed": "partly with its market", "no_fall": ""}
SJ_MARKET_MAX_GAP_DAYS = 4
# 1.11.0 [SJ-SECTOR]: the fund a US share's fall is read against - its industry's when one is listed, else its sector's
SJ_SECTOR_FUNDS = {
    "technology": "XLK", "financial services": "XLF", "financials": "XLF", "healthcare": "XLV", "health care": "XLV",
    "industrials": "XLI", "consumer cyclical": "XLY", "consumer discretionary": "XLY", "consumer defensive": "XLP",
    "consumer staples": "XLP", "basic materials": "XLB", "materials": "XLB", "real estate": "XLRE", "energy": "XLE",
    "communication services": "XLC", "utilities": "XLU",
}
SJ_INDUSTRY_FUNDS = {
    "banks - regional": "KRE", "biotechnology": "XBI", "semiconductors": "SMH", "semiconductor equipment & materials": "SMH",
    "oil & gas e&p": "XOP", "oil & gas equipment & services": "OIH", "drug manufacturers - specialty & generic": "XPH",
    "gold": "GDX", "reit - mortgage": "REM", "insurance - property & casualty": "KIE", "insurance - life": "KIE",
    "insurance - diversified": "KIE", "aerospace & defense": "ITA", "residential construction": "XHB",
    "software - application": "IGV", "software - infrastructure": "IGV", "medical devices": "IHI",
}
SJ_SECTOR_WORDS = {"with_market": "WITH ITS SECTOR", "alone": "ON ITS OWN while its sector held",
                   "mixed": "partly with its sector"}


def _label_key(v: Any) -> str:
    """'Banks - Regional', written with an en or em dash or extra spaces, -> 'banks - regional'."""
    t = re.sub(r"\s*[-\u2013\u2014]\s*", " - ", text(v).lower())
    return re.sub(r"\s+", " ", t).strip()


def sector_fund(symbol: str, sector: Any, industry: Any) -> Optional[Tuple[str, str]]:
    """1.11.0: (fund, the label it stands for) for a US share - its industry's fund, else its sector's; None for a
    share outside the US, with neither label listed, or that is itself the fund."""
    if not text(symbol).upper().endswith(".US"):
        return None
    for label, table in ((industry, SJ_INDUSTRY_FUNDS), (sector, SJ_SECTOR_FUNDS)):
        fund = table.get(_label_key(label))
        if fund and text(symbol).upper() != fund + ".US":
            return fund, text(label)
    return None


def _close_at(series: Sequence[Tuple[_dt.date, float]], day: _dt.date) -> Optional[float]:
    prior = [(d, c) for d, c in series if d <= day and c and c > 0]
    if not prior or (day - prior[-1][0]).days > SJ_MARKET_MAX_GAP_DAYS:
        return None
    return prior[-1][1]


def stop_judgment(bars: Sequence[Bar], market: Sequence[Tuple[_dt.date, float]], res: Dict[str, Any],
                  k: Dict[str, Any], market_name: str = "",
                  sector: Optional[Tuple[str, str, Sequence[Tuple[_dt.date, float]]]] = None
                  ) -> Optional[Dict[str, Any]]:
    """{"cause", "verdict", "stock_pct", "market_pct", "code", "show", "text"} - observe only. The holding's move over
    the window beside its market's over the same days; a fall is named with the market, on its own or mixed, and the
    rule under test would wait only on a fall with the market that stays within the margin and above the hard limit.
    None when the holding has no rule result, the history is shorter than the window, or the market reading has no
    close within SJ_MARKET_MAX_GAP_DAYS days of either end.
    1.11.0: `sector` = (fund, label, its closes): a fall is also read against the fund (keys "sector_fund",
    "sector_pct", "sector_cause", "sector_verdict" and one sentence in the text); the cause, the verdict, the code and
    "show" are those of the market reading. A fund with no close near either end adds nothing."""
    n = k["sj_window"]
    if not res.get("ok") or res.get("fresh") or len(bars) <= n or not market:
        return None
    (d1, c1), (d0, c0) = (bars[-1][0], bars[-1][4]), (bars[-1 - n][0], bars[-1 - n][4])

    def at(day: _dt.date) -> Optional[float]:
        return _close_at(market, day)
    m1, m0 = at(d1), at(d0)
    if not (c0 and c0 > 0 and c1 and c1 > 0 and m1 and m0):
        return None
    s, m = (c1 / c0 - 1.0) * 100.0, (m1 / m0 - 1.0) * 100.0
    x = s - m
    loss = res.get("pl_pct")
    if s > -k["sj_drop"]:
        cause = "no_fall"
    elif m <= -k["sj_market"]:
        cause = "with_market"
    elif m >= -k["sj_alone"]:
        cause = "alone"
    else:
        cause = "mixed"
    if loss is not None and loss <= -k["sj_hard"]:
        verdict = "hard_limit"
    elif cause == "no_fall":
        verdict = "none"
    elif cause == "with_market" and x >= -k["sj_margin"]:
        verdict = "wait"
    else:
        verdict = "stands"
    near = res.get("stop_gap_pct") is not None and res["stop_gap_pct"] <= k["sj_near"]
    head = "stop judgment (a note under test): over %d sessions the stock %+.1f%% and %s %+.1f%%" % (
        n, s, market_name or "its market", m)
    if verdict == "hard_limit":
        body = ("the loss from the entry (%.1f%%) is past the hard limit of %g%% - the rule under test sells whatever "
                "the cause" % (loss, k["sj_hard"]))
    elif cause == "no_fall":
        body = "no fall of %g%% to judge - the stop is close because it trails the price" % k["sj_drop"]
    elif verdict == "wait":
        body = ("it fell %s (%.1f points %s) - the rule under test would wait rather than sell at the stop, while it "
                "stays within %g points of its market and the loss from the entry stays under %g%%" % (
                    SJ_WORDS[cause], abs(x), "worse than it" if x < 0 else "better than it", k["sj_margin"],
                    k["sj_hard"]))
    elif cause == "with_market":
        body = ("its market fell too, but it fell %.1f points more (the margin is %g) - the rule under test keeps "
                "the stop" % (abs(x), k["sj_margin"]))
    elif cause == "alone":
        body = "it fell %s while its market held - the rule under test keeps the stop" % SJ_WORDS[cause]
    else:
        body = "it fell %s, partly on its own - the rule under test keeps the stop" % SJ_WORDS[cause]
    out = {"cause": cause, "verdict": verdict, "stock_pct": s, "market_pct": m,
           "code": "%s:%s:%+.1f:%+.1f" % (cause, verdict, s, m),
           "show": cause != "no_fall" or near or res.get("action") == "SELL" or verdict == "hard_limit",
           "text": "%s: %s. Nothing changes: the stop of record and the stop at the broker stand" % (head, body)}
    if sector and cause != "no_fall":                                                  # 1.11.0 [SJ-SECTOR]
        fund, label, closes = sector
        f1, f0 = _close_at(closes or [], d1), _close_at(closes or [], d0)
        if f1 and f0:
            sp = (f1 / f0 - 1.0) * 100.0
            xs = s - sp
            sc = "with_market" if sp <= -k["sj_market"] else ("alone" if sp >= -k["sj_alone"] else "mixed")
            if verdict == "hard_limit":
                sv, tail = "hard_limit", "the loss from the entry is past the hard limit whatever the sector did"
            elif sc == "with_market" and xs >= -k["sj_margin"]:
                sv, tail = "wait", "read against the sector, the rule under test would wait"
            else:
                sv, tail = "stands", "read against the sector, the rule under test keeps the stop"
            sentence = "[observe] against its sector fund (%s, %s, %+.1f%%) it fell %s (%.1f points %s) - %s" % (
                fund, label, sp, SJ_SECTOR_WORDS[sc], abs(xs), "worse than it" if xs < 0 else "better than it", tail)
            out.update({"sector_fund": fund, "sector_pct": sp, "sector_cause": sc, "sector_verdict": sv,
                        "text": "%s: %s. %s. Nothing changes: the stop of record and the stop at the broker stand" % (
                            head, body, sentence)})
    return out


def read_market_closes(market_id: str, now: _dt.datetime, opener: Callable[..., Any]
                       ) -> List[Tuple[_dt.date, float]]:
    """The completed daily closes of a market's own reading (core.market_condition: SPY, ^TASI.SR ...); [] on any
    fault - then no holding of that market gets a judgment."""
    try:
        from core import market_condition as mc  # noqa: PLC0415 - stdlib only
        return list(mc.series(mc.MARKETS[market_id][0], now.timestamp(), opener, _SLEEP))
    except Exception as e:  # noqa: BLE001
        _out("market closes not read (%s): no stop judgment for that market this run" % type(e).__name__)
        return []


def read_fund_closes(fund: str, now: _dt.datetime, opener: Callable[..., Any]) -> List[Tuple[_dt.date, float]]:
    """1.11.0: the completed daily closes of a sector fund, read as a market's are; [] on any fault (the log names no
    fund: it would tell the holding's industry)."""
    try:
        from core import market_condition as mc  # noqa: PLC0415 - stdlib only
        return list(mc.series(fund, now.timestamp(), opener, _SLEEP))
    except Exception as e:  # noqa: BLE001
        _out("a sector fund's closes not read (%s): no sector reading for it this run" % type(e).__name__)
        return []


def market_reading_name(market_id: str) -> str:
    try:
        from core import market_condition as mc  # noqa: PLC0415
        return "its market (%s)" % mc.MARKETS[market_id][1]
    except Exception:  # noqa: BLE001
        return "its market"


# 1.6.0 [MARKET-TURN] -------------------------------------------------------------
def read_market(now: _dt.datetime, opener: Callable[..., Any]) -> Dict[str, Dict[str, Any]]:
    """The label of each read market on its last completed session (core.market_condition 1.0.0, the rules of
    sql 99_v_market_condition); {} on any fault - then no holding gets a market note."""
    try:
        from core import market_condition as mc  # noqa: PLC0415 - stdlib only
        return mc.read(now=now, opener=opener, sleep=_SLEEP)
    except Exception as e:  # noqa: BLE001
        _out("market labels not read (%s): no market-turn note this run" % type(e).__name__)
        return {}


def market_of(symbol: str) -> str:
    try:
        from core import market_condition as mc  # noqa: PLC0415
        return mc.market_of(symbol)
    except Exception:  # noqa: BLE001
        return ""


def market_turn(symbol: str, asset: str, labels: Dict[str, Dict[str, Any]], k: Dict[str, Any]
                ) -> Optional[Dict[str, Any]]:
    """{"market", "label", "day", "text", "turned"} for a holding of a read market; None for an instrument no
    stock-market label describes (MARKET_TURN_EXEMPT), a symbol of no read market, or a market not read."""
    if any(tok in (asset or "").lower() for tok in MARKET_TURN_EXEMPT):
        return None
    mid = market_of(symbol)
    info = labels.get(mid) if mid else None
    if not info or not info.get("label"):
        return None
    label = str(info["label"])
    day = info.get("day")
    return {"market": mid, "label": label, "day": day.isoformat() if hasattr(day, "isoformat") else text(day),
            "text": text(info.get("text")) or "%s %s" % (mid, label), "turned": label in k["market_turn_labels"]}


def apply_market_turn(res: Dict[str, Any], mt: Optional[Dict[str, Any]], k: Dict[str, Any]) -> None:
    """res["market"] for the ledger; for a turned market the note (observe) or the SELL (on). A lot with no close
    since its purchase waits for the first one, as the close rules do."""
    if not mt or not res.get("ok"):
        return
    res["market"] = "%s:%s:%s" % (mt["market"], mt["label"], mt["day"])
    if not mt["turned"] or res.get("fresh") or res.get("offer_held"):         # 1.7.0: an offer pins the price
        return
    res["market_turned"] = True
    if k["market_turn"] == "on":
        res["action"] = "SELL"
        res["why"].insert(0, "the market turned: %s - sell (market-turn rule)" % mt["text"])
    else:
        res["why"].append("market not calm (observe): %s - the market-turn rule would sell; nothing changes until "
                          "TFB_EXIT_MARKET_TURN=on" % mt["text"])


def dividend_note(symbol: str, shares: Any, last: Any, ev: Dict[str, Any], k: Dict[str, Any]) -> str:
    """1.2.0 [DIV-TAX]: a holding with an ex-dividend inside TFB_EXIT_DIV_WARN_DAYS days. The price falls by the full
    dividend on the ex-date; a Saudi resident keeps it less the US withholding (TFB_EXIT_WHT_PCT on a US listing).
    '' when there is no known dividend in the window."""
    dt = dividend_tax(symbol, "", last, ev, k["div_warn_days"], k["wht"])   # the listing decides the withholding
    if not dt:
        return ""
    qty = num(shares) or 0.0
    when = "today" if dt["days"] == 0 else "in %d day(s)" % dt["days"]
    msg = "ex-dividend %s: %s a share (%.1f%% of the price) - the price falls by the full dividend" % (
        when, fmt(dt["amount"]), dt["yield_pct"])
    if dt["wht_pct"] > 0:
        msg += ("; you keep %g%% after the %g%% US withholding (%s withheld on %d shares) - if you plan to sell "
                "within weeks, selling before the ex-date avoids it" % (100 - dt["wht_pct"], dt["wht_pct"],
                                                                         fmt(qty * dt["amount"] * dt["wht_pct"] / 100.0),
                                                                         int(qty)))
    return msg


def pick_levels(symbol: str, entry: float, bars: Sequence[Bar], k: Dict[str, Any], wide: bool = False
                ) -> Dict[str, Any]:
    """Initial stop and first target for a new pick, from its own ATR. `wide` (1.12.0 [STATE]): the pick's market is
    calm or rising out of a shock and the state rule is enforced - the wide first stop."""
    if not bars or entry <= 0:
        return {"ok": False}
    a = atr(bars, len(bars) - 1)
    if a is None:
        return {"ok": False}
    hi_pct = k["sr_max_pct"] if symbol.upper().endswith(".SR") else k["max_pct"]
    lo_pct, init = min(k["min_pct"], hi_pct), k["atr_init"]
    if wide and not symbol.upper().endswith(".SR"):
        hi_pct, init = k["wide_max_pct"], k["wide_atr_init"]
        lo_pct = min(k["wide_min_pct"], hi_pct)
    dist = min(hi_pct, max(lo_pct, init * a / entry * 100.0))
    r = entry * dist / 100.0
    return {"ok": True, "stop": entry - r, "dist_pct": dist, "target": entry + r, "atr_pct": a / entry * 100.0}


# ----------------------------------------------------------------------------- #
# Workbook parsers (pure)
# ----------------------------------------------------------------------------- #
def read_lots(values: Sequence[Sequence[Any]]) -> Dict[str, Dict[str, Any]]:
    """Active lots per symbol: shares, the weighted buy price, the latest buy date."""
    h, col = table_index(values, ("Symbol", "Status", "Buy Date", "Buy Price", "Shares"))
    out: Dict[str, Dict[str, Any]] = {}
    if h is None:
        return out
    for r in list(values)[h + 1:]:
        sym = text(cell(r, col.get("Symbol"))).upper()
        if not sym or text(cell(r, col.get("Status"))).lower() != "active":
            continue
        px, sh = num(cell(r, col.get("Buy Price"))), num(cell(r, col.get("Shares")))
        bd = parse_date(cell(r, col.get("Buy Date")))
        if not px or not sh or px <= 0 or sh <= 0 or bd is None:
            continue
        o = out.setdefault(sym, {"symbol": sym, "name": text(cell(r, col.get("Name"))), "shares": 0.0,
                                 "cost": 0.0, "date": bd, "ccy": text(cell(r, col.get("Ccy"))), "lots": 0,
                                 "dates": []})
        o["lots"] += 1
        o["dates"].append(bd)                                    # 1.10.0 [LOT-CARRY]: every lot's buy date
        o["shares"] += sh
        o["cost"] += px * sh
        o["date"] = max(o["date"], bd)
    for o in out.values():
        o["buy"] = o["entry"] = o["cost"] / o["shares"]
    return out


def read_info(grids: Sequence[Sequence[Sequence[Any]]]) -> Dict[str, Dict[str, Any]]:
    """{SYMBOL: name, asset class, forecast 1M, reliability, confidence, target}; the first page listing it wins."""
    out: Dict[str, Dict[str, Any]] = {}
    for g in grids:
        h, col = table_index(g, ("Symbol",))
        if h is None:
            continue
        rel_col = next((c for name, c in col.items() if name.startswith("Forecast Reliability")), None)
        for r in list(g)[h + 1:]:
            sym = text(cell(r, col.get("Symbol"))).upper()
            if not sym or sym in out:
                continue
            out[sym] = {"name": text(cell(r, col.get("Name"))), "asset": text(cell(r, col.get("Asset Class"))),
                        "price": num(cell(r, col.get("Current Price"))),
                        "forecast_1m": num(cell(r, col.get("Forecast Price (1M)"))),
                        "reliability": num(cell(r, rel_col)), "confidence": num(cell(r, col.get("Confidence Score"))),
                        "target": num(cell(r, col.get("Target Price"))),
                        "sector": text(cell(r, col.get("Sector"))), "industry": text(cell(r, col.get("Industry")))}
    return out


NEWS_NOISE_RE = re.compile(
    r"shareholder (alert|update|notice|investigation)|notif(ying|ies) investors|investors? who lost|"
    r"investigations? on behalf|law (firm|offices?)|"
    r"class action (lawsuit has been filed|deadline|reminder|notice|alert)|"
    r"securities (litigation|fraud) (alert|investigation|class action|notice|reminder|deadline)|"
    r"deadline (alert|reminder)|brodsky|rosen law|pomerantz|levi & korsinsky|bragar eagel|bronstein|faruqi|"
    r"hagens berman|glancy|kessler topaz|robbins geller|schall law|johnson fistel", re.I)


def news_is_noise(event_type: Any, headline: Any, grade: Any) -> bool:
    """1.3.0 [NEWS-NOISE]: a law-firm solicitation (they go out on tier-A wires and read 'negative'), or a cluster
    that is rumour-only, denied or social-only (information grade 4-6), never tightens a stop. The legal terms match
    solicitation wording only: 'SEC charges X with securities fraud' or 'X hit with class action' still counts."""
    if text(event_type).lower() == "law_firm_noise" or NEWS_NOISE_RE.search(text(headline)):
        return True
    g = num(grade)
    return g is not None and g >= 4


NEWS_CLOCK_TOL = _dt.timedelta(minutes=5)              # 1.10.0: the clocks of the news run and this run


def read_news(values: Sequence[Sequence[Any]], now: _dt.datetime, days: int,
              asof: bool = False) -> Dict[str, Dict[str, Any]]:
    """Negative symbol news (direction -1, severity H or M) published in the last `days` days. 1.3.0: items that
    news_is_noise() are counted under 'ignored' and never under 'n'. 1.10.0 [NEWS-ASOF] (asof): an item published or
    first seen more than NEWS_CLOCK_TOL after `now` is counted under 'future' and never under 'n'."""
    h, col = table_index(values, ("Scope", "Direction", "Severity"))
    out: Dict[str, Dict[str, Any]] = {}
    if h is None or days <= 0:
        return out
    since, until = now - _dt.timedelta(days=days), now + NEWS_CLOCK_TOL
    for r in list(values)[h + 1:]:
        scope = text(cell(r, col.get("Scope"))).upper()
        if not scope or scope == "MACRO":
            continue
        if num(cell(r, col.get("Direction"))) != -1 or text(cell(r, col.get("Severity"))).upper() not in ("H", "M"):
            continue
        pub = _parse_ts(cell(r, col.get("Published (UTC)")))
        if pub is None or pub < since:
            continue
        seen = _parse_ts(cell(r, col.get("First Seen (Riyadh)")), RIYADH) if asof else None
        if asof and (pub > until or (seen is not None and seen > until)):
            out.setdefault(scope, {"n": 0, "headline": "", "at": None, "ignored": 0, "future": 0})
            out[scope]["future"] = out[scope].get("future", 0) + 1
            continue
        o = out.setdefault(scope, {"n": 0, "headline": "", "at": None, "ignored": 0})
        if news_is_noise(cell(r, col.get("Event Type")), cell(r, col.get("Headline")), cell(r, col.get("Cluster Grade"))):
            o["ignored"] += 1
            continue
        o["n"] += 1
        if o["at"] is None or pub > o["at"]:
            o["at"], o["headline"] = pub, text(cell(r, col.get("Headline")))[:90]
    return out


_TZ_TAIL = re.compile(r"^(?::\d{2}(?:\.\d+)?)?\s*(Z|[+-]\d{2}:?\d{2})\b", re.I)


def _parse_ts(v: Any, tz: _dt.tzinfo = UTC) -> Optional[_dt.datetime]:
    """'2026-11-10 16:30' / '2026-11-10T16:30...' / '2026-11-10' in `tz` (UTC); None otherwise.
    1.10.0: a trailing offset ('+03:00', '-0500', 'Z') after the minutes or seconds wins over `tz`."""
    s = text(v)
    for f, n in (("%Y-%m-%d %H:%M", 16), ("%Y-%m-%dT%H:%M", 16), ("%Y-%m-%d", 10)):
        try:
            at = _dt.datetime.strptime(s[:n], f)
        except ValueError:
            continue
        z = _TZ_TAIL.match(s[n:]) if n == 16 else None
        if not z:
            return at.replace(tzinfo=tz)
        if z.group(1).upper() == "Z":
            return at.replace(tzinfo=UTC)
        o = z.group(1).replace(":", "")
        off = _dt.timedelta(hours=int(o[1:3]), minutes=int(o[3:5]))
        return at.replace(tzinfo=_dt.timezone(off if o[0] == "+" else -off))
    return None


_STAMP_RE = re.compile(r"^\s*(\d{4}-\d{2}-\d{2})[ T](\d{2}):(\d{2})(?::(\d{2}))?\s*"
                       r"(Riyadh|AST|UTC|GMT|Z|[+-]\d{2}:?\d{2})?\s*$", re.I)


def parse_stamp(value: Any) -> Optional[_dt.datetime]:
    """1.14.2: a broker-tab time with its zone - "Riyadh"/"AST" (or no zone: the tabs' own convention), "UTC"/"GMT"/
    "Z", or an offset such as +03:00. Anything else is unreadable (None), so 11:27 Riyadh never equals 11:27 UTC."""
    m = _STAMP_RE.match(text(value))
    if not m:
        return None
    day, hh, mm, ss, zone = m.groups()
    z = (zone or "").upper()
    if z in ("", "RIYADH", "AST"):
        tz = RIYADH
    elif z in ("UTC", "GMT", "Z"):
        tz = _dt.timezone.utc
    else:                                     # ChatGPT: +02:60 is no offset and +24:00 is out of range - unknown
        sign = -1 if z[0] == "-" else 1
        digits = z[1:].replace(":", "")
        oh, om = int(digits[:2]), int(digits[2:])
        if oh > 23 or om > 59:
            return None
        try:
            tz = _dt.timezone(sign * _dt.timedelta(hours=oh, minutes=om))
        except ValueError:
            return None
    try:
        d = _dt.date.fromisoformat(day)
        return _dt.datetime(d.year, d.month, d.day, int(hh), int(mm), int(ss or 0), tzinfo=tz)
    except ValueError:
        return None


def read_broker_stops(account: Sequence[Sequence[Any]], orders: Sequence[Sequence[Any]],
                      now: _dt.datetime, max_age_h: float = 30.0,
                      same_capture: bool = True) -> Tuple[Dict[str, float], str]:
    """Working SELL STOP prices per symbol when the _IBKR_Account read is fresh, else ({}, why).
    1.14.2 [TAB-ORDERS-CAPTURE]: with `same_capture` the orders count only when every order row carries the account
    read's own as_of (one capture, compared with its zone, never in the future), an order is working only under the
    capture's exact status allowlist (scripts/ibkr_capture.py), and an orders tab without a readable header or its
    own capture time is "broker orders unknown". same_capture=False is 1.14.1's reading, for the rollback."""
    if not same_capture:
        return _read_broker_stops_legacy(account, orders, now, max_age_h)
    from scripts.ibkr_capture import _WORKING_STATUSES  # noqa: PLC0415 - one allowlist for the capture and the tabs
    as_of = None
    for r in account:
        if text(cell(r, 0)).lower() == "as_of":
            as_of = parse_stamp(cell(r, 1))
    if as_of is None:
        return {}, "broker orders unknown (no readable _IBKR_Account read time)"
    shown = as_of.astimezone(RIYADH).strftime("%Y-%m-%d %H:%M")
    age = (now - as_of).total_seconds() / 3600.0
    if age < -5.0 / 60.0:
        return {}, "broker orders unknown (the account read of %s Riyadh is dated in the future)" % shown
    if age > max_age_h:
        return {}, "broker orders unknown (last read %s, %.0f h old)" % (shown, age)
    h, col = table_index(orders, ("symbol", "side", "type", "price", "status"))
    if h is None:
        return {}, "broker orders unknown (_IBKR_Orders has no readable header)"
    if "as_of" not in col:
        return {}, ("broker orders unknown (_IBKR_Orders carries no capture time of its own; the account read "
                    "of %s does not date its orders)" % shown)
    out: Dict[str, float] = {}
    for r in list(orders)[h + 1:]:
        if not text(cell(r, col.get("symbol"))):
            continue
        if parse_stamp(cell(r, col.get("as_of"))) != as_of:
            return {}, ("broker orders unknown (_IBKR_Orders holds orders of another capture than the account "
                        "read of %s)" % shown)
        if text(cell(r, col.get("side"))).upper() != "SELL" or "STOP" not in text(cell(r, col.get("type"))).upper():
            continue
        if re.sub(r"[^A-Z]", "", text(cell(r, col.get("status"))).upper()) not in _WORKING_STATUSES:
            continue
        sym = text(cell(r, col.get("symbol"))).upper()
        sym = sym if "." in sym else sym + ".US"
        px = num(cell(r, col.get("price")))
        if px:
            out[sym] = max(px, out.get(sym, 0.0))
    return out, "broker orders read %s" % shown


def _read_broker_stops_legacy(account: Sequence[Sequence[Any]], orders: Sequence[Sequence[Any]],
                              now: _dt.datetime, max_age_h: float = 30.0) -> Tuple[Dict[str, float], str]:
    """1.14.1's reading, unchanged (TFB_EXIT_TAB_ORDERS=legacy)."""
    as_of = None
    for r in account:
        if text(cell(r, 0)).lower() == "as_of":
            s = text(cell(r, 1))
            try:
                as_of = _dt.datetime.strptime(s[:16], "%Y-%m-%d %H:%M").replace(tzinfo=RIYADH)
            except ValueError:
                as_of = None
    if as_of is None:
        return {}, "broker orders unknown (no _IBKR_Account read)"
    age = (now - as_of).total_seconds() / 3600.0
    if age > max_age_h:
        return {}, "broker orders unknown (last read %s, %.0f h old)" % (as_of.strftime("%Y-%m-%d %H:%M"), age)
    h, col = table_index(orders, ("symbol", "side", "type", "price", "status"))
    out: Dict[str, float] = {}
    if h is None:
        return out, "broker orders read %s" % as_of.strftime("%Y-%m-%d %H:%M")
    for r in list(orders)[h + 1:]:
        if text(cell(r, col.get("side"))).upper() != "SELL" or "STOP" not in text(cell(r, col.get("type"))).upper():
            continue
        if text(cell(r, col.get("status"))).upper() in ("CANCELLED", "FILLED", "INACTIVE"):
            continue
        sym = text(cell(r, col.get("symbol"))).upper()
        sym = sym if "." in sym else sym + ".US"
        px = num(cell(r, col.get("price")))
        if px:
            out[sym] = max(px, out.get(sym, 0.0))
    return out, "broker orders read %s" % as_of.strftime("%Y-%m-%d %H:%M")

def capture_stops(cap: Optional[Dict[str, Any]], now: _dt.datetime,
                  max_age_h: float = 30.0) -> Optional[Tuple[Dict[str, float], str]]:
    """1.3.2: the broker stops from a parsed IBKR capture (scripts.ibkr_capture.parse), or None when the capture
    is missing, unusable or older than `max_age_h` (the caller then reads the workbook tabs)."""
    if not cap or not cap.get("ok") or cap.get("as_of") is None:
        return None
    age = (now - cap["as_of"]).total_seconds() / 3600.0
    if age > max_age_h:
        return None
    out: Dict[str, float] = {}
    for sym, rows in (cap.get("stops") or {}).items():
        prices = [px for px, _q in rows if px]
        if prices:
            out[text(sym).upper()] = min(prices)
    return out, "broker orders from the IBKR capture of %s Riyadh" % cap["as_of"].astimezone(RIYADH).strftime(
        "%Y-%m-%d %H:%M")


# 1.13.0 [STOP-CHECK] -------------------------------------------------------------
STOP_CHECK_WORDS = ("ALIGNED", "BROKER TIGHTER", "BROKER LOOSER", "CONFLICT", "PART COVERED", "OVER COVERED",
                    "PRICE NOT READ", "NO STOP", "BY DECISION", "SHARES DIFFER", "SOLD AT BROKER", "NOT AT IBKR",
                    "NOT KNOWN")
STOP_CHECK_COLUMN = "Stop check"


def us_session_open(now: _dt.datetime) -> bool:
    """1.14.0 [COVER-CONFIRMED] (pure): `now` lies inside a regular US session - the table of
    consistency_check.SESSIONS (weekdays, 09:30 to 16:00 New York), the one the Today Action Plan reads its closes
    from. 1.15.0 [US-CALENDAR]: a closed day is no session and a half day ends at 13:00."""
    from scripts.consistency_check import SESSIONS, _NEW_YORK, session_hours  # noqa: PLC0415
    for tz, days, opens, closes in SESSIONS:
        if tz is not _NEW_YORK:
            continue
        t = now.astimezone(tz)
        hours = session_hours(tz, days, opens, closes, t.date())
        if hours:
            start = _dt.datetime(t.year, t.month, t.day, *hours[0], tzinfo=tz)
            end = _dt.datetime(t.year, t.month, t.day, *hours[1], tzinfo=tz)
            return start <= t < end
    return False


def broker_evidence(cap: Optional[Dict[str, Any]], now: _dt.datetime, max_age_h: float = 30.0,
                    session_max_h: Optional[float] = None) -> Dict[str, Any]:
    """1.13.0 [STOP-CHECK] (pure): what a usable IBKR capture says of each share, keyed by _plain_key():
    {"ok": True, "at" (Riyadh), "positions": {key: shares}, "stops": {key: [(price or None, shares)]},
    "closed": {keys closed today}, "unsure": {key: [(price or None, shares, why)]} (1.14.0: the stop orders the
    capture lists without confirming them as working cover - ibkr_capture 1.5.0's "stops_unsure")}. Without a
    usable capture - none, unreadable, or older than `max_age_h`, the conditions under which capture_stops() gives
    None - it is {"ok": False, "why": ...}: a working order is evidenced by a current capture only, never by a
    fill record or an older tab (outside review, CG-47). 1.14.0: while a regular US session is open
    (us_session_open) the capture must also be at most `session_max_h` hours old (None = no such limit); a capture
    refused for that alone is marked "late": True - it was read, and it is too old to confirm anything now."""
    if not cap:
        return {"ok": False, "why": "no IBKR capture was read"}
    if not cap.get("ok") or cap.get("as_of") is None:
        return {"ok": False, "why": "the IBKR capture could not be used (%s)" % (text(cap.get("reason")) or "unreadable")}
    age = (now - cap["as_of"]).total_seconds() / 3600.0
    if age > max_age_h:
        return {"ok": False, "why": "the newest IBKR capture is %.0f h old (limit %.0f h)" % (age, max_age_h)}
    if session_max_h is not None and age > session_max_h and us_session_open(now):      # 1.14.0 [COVER-CONFIRMED]
        return {"ok": False, "late": True,           # "late": readable, and too old for an open session (a reader's cue)
                "why": "the newest IBKR capture is %.1f h old while the US session is open (limit %.1f h in a "
                       "session)" % (age, session_max_h)}
    pos: Dict[str, float] = {}
    for sym, q in (cap.get("positions") or {}).items():
        pos[_plain_key(sym)] = pos.get(_plain_key(sym), 0.0) + (num(q) or 0.0)
    stops: Dict[str, List[Tuple[Optional[float], float]]] = {}
    for sym, rows in (cap.get("stops") or {}).items():
        for px, q in rows:
            if num(q) and num(q) > 0:
                stops.setdefault(_plain_key(sym), []).append((num(px) if px else None, num(q)))
    unsure: Dict[str, List[Tuple[Optional[float], float, str]]] = {}                    # 1.14.0 [COVER-CONFIRMED]
    for sym, rows in (cap.get("stops_unsure") or {}).items():
        for px, q, why in rows:
            if num(q) and num(q) > 0:
                unsure.setdefault(_plain_key(sym), []).append((num(px) if px else None, num(q), text(why)))
    return {"ok": True, "why": "", "at": cap["as_of"].astimezone(RIYADH).strftime("%Y-%m-%d %H:%M"),
            "positions": pos, "stops": stops, "unsure": unsure,
            "closed": set(_plain_key(sym) for sym in (cap.get("closed_today") or {}))}


def _unsure_words(rows: Sequence[Tuple[Optional[float], float, str]]) -> str:
    """1.14.0 [COVER-CONFIRMED]: the unconfirmed stop orders of one share in words, each with its own reason:
    'a stop order at 50.00 on 10 share(s) that the capture does not confirm as working (its status reads X)'."""
    return " and ".join("a stop order %son %s share(s) that the capture does not confirm as working (%s)" % (
        "at %s " % fmt(px) if px else "", fmt(q, 0), why or "no reason given") for px, q, why in rows)


def _working_words(rows: Sequence[Tuple[Optional[float], float]]) -> str:
    """The stop orders of one share in words: 'no stop', 'a stop at 50.00 on 10 share(s)', 'stops from 48.00 to
    50.00 on 10 share(s)'; a stop whose price was not read is said so."""
    cover = sum(q for _px, q in rows)
    if cover <= 1e-9:
        return "no stop"
    prices = sorted(px for px, _q in rows if px)
    unread = sum(q for px, q in rows if not px)
    if not prices:
        return "a stop on %s share(s), its price not read" % fmt(cover, 0)
    span = ("a stop at %s" % fmt(prices[0]) if prices[-1] - prices[0] < 0.005
            else "stops from %s to %s" % (fmt(prices[0]), fmt(prices[-1])))
    return "%s on %s share(s)%s" % (span, fmt(cover, 0),
                                    ", the price not read on %s of them" % fmt(unread, 0) if unread > 1e-9 else "")


def stop_check(symbol: str, res: Dict[str, Any], ev: Optional[Dict[str, Any]], k: Dict[str, Any],
               older_stop: Optional[float] = None) -> Tuple[str, str]:
    """1.14.0 [COVER-CONFIRMED] (pure): (word, sentence) of the row. The word is judged on the confirmed stops
    (_stop_check_confirmed, the 1.13.x rule, unchanged); a stop order the capture lists without confirming it is
    then named in the sentence and never counted as cover. One word changes: with no shares at IBKR and no
    closing record, NOT AT IBKR becomes OVER COVERED - an order that may work on shares that are not there."""
    word, said = _stop_check_confirmed(symbol, res, ev, k, older_stop)
    if not word or not ev or not ev.get("ok"):
        return word, said
    key = _plain_key(symbol)
    rows = list((ev.get("unsure") or {}).get(key) or [])
    if sum(q for _px, q, _why in rows) <= 1e-9:
        return word, said
    listed = _unsure_words(rows)                    # no ";" in what is added: a row's Why is read sentence by sentence
    if word == "NOT AT IBKR":
        return "OVER COVERED", (
            "the IBKR capture of %s Riyadh holds none of it and lists %s: if that order works, with no shares under "
            "it, it could open a short when it fills - check it at the broker, and if the position was sold record "
            "the sale in the ledger" % (ev["at"], listed))
    if ((ev.get("positions") or {}).get(key) or 0.0) <= 1e-9:
        return word, ("%s, and IBKR also lists %s: if it works, with no shares under it, it could open a short - "
                      "check it at the broker" % (said, listed))
    return word, "%s, and IBKR also lists %s: it is not counted as cover - check it at the broker" % (said, listed)


def _stop_check_confirmed(symbol: str, res: Dict[str, Any], ev: Optional[Dict[str, Any]], k: Dict[str, Any],
                          older_stop: Optional[float] = None) -> Tuple[str, str]:
    """1.13.0 [STOP-CHECK] (pure): (word, sentence) - how the stop orders working at IBKR stand against the row's
    stop of record. ("", "") for a row with no stop (no rule, no price history, no entry). `ev` is
    broker_evidence(); `older_stop` is a price the workbook's older broker tab gave when no capture could be used:
    it is named, and proves nothing. The words and their order are those of the module's header: the share count
    of IBKR is the fact the cover is judged on, and a position IBKR closed is a sale whatever the row reads."""
    unread = bool(res.get("not_read"))                  # 1.16.0 [EVIDENCE]: such a row is still judged on its shares and their cover
    if (not res.get("ok") or res.get("stop") is None) and not unread:
        return "", ""
    stop = float(res["stop"]) if res.get("stop") is not None else None
    listed = float(res.get("shares") or 0.0)
    record = "the stop of record is %s" % fmt(stop) if stop is not None else "this row shows no stop of record"
    if not ev or not ev.get("ok"):
        return "NOT KNOWN", "%s: no working order at the broker is confirmed%s" % (
            (ev or {}).get("why") or "no IBKR capture was read",
            "; the workbook's older broker tab shows %s, a record and not a reading of today" % fmt(older_stop)
            if older_stop is not None else "")
    key, at = _plain_key(symbol), ev["at"]
    rows = list((ev.get("stops") or {}).get(key) or [])
    held = (ev.get("positions") or {}).get(key) or 0.0
    cover = sum(q for _px, q in rows)
    working = _working_words(rows)
    if held <= 1e-9:
        if key in (ev.get("closed") or ()):
            return "SOLD AT BROKER", (
                "IBKR shows the position closed today (0 shares, capture of %s Riyadh): the sale is a fact, whatever "
                "this row's action reads - record it in the ledger%s" % (at, (
                    "; %s is still working on it, and with no shares left it could open a short" % working)
                    if cover > 1e-9 else ""))
        if cover > 1e-9:                                   # Codex P2 on #1220: a stop with no shares under it
            return "OVER COVERED", (
                "at IBKR %s, and IBKR holds none of it (capture of %s Riyadh): with no shares under it the stop "
                "could open a short when it fills - if the position was sold, record the sale in the ledger" % (
                    working, at))
        return "NOT AT IBKR", ("the IBKR capture of %s Riyadh holds none of it and shows no stop on it: a stop on "
                               "it, if there is one, is at another broker and is not read here" % at)
    counts = ("" if abs(held - listed) <= 1e-6 else
              "; IBKR holds %s share(s) and this page lists %s" % (fmt(held, 0), fmt(listed, 0)))
    seen = "capture of %s Riyadh" % at
    if res.get("offer_held"):
        return "BY DECISION", ("the holding is under a cash offer and its sale is the owner's own: no stop is asked "
                               "for; working at IBKR: %s (%s)%s" % (working, seen, counts))
    if cover <= 1e-9:
        return "NO STOP", "no sell stop is working at IBKR on its %s share(s) (%s); %s%s" % (
            fmt(held, 0), seen, record, counts)
    if cover < held - 1e-6:
        return "PART COVERED", ("at IBKR %s, of %s held: %s share(s) have no stop (%s); %s%s" % (
            working, fmt(held, 0), fmt(held - cover, 0), seen, record, counts))
    if cover > held + 1e-6:
        return "OVER COVERED", ("at IBKR %s, and %s held: a stop that fills on the other %s could open a short "
                                "(%s)%s" % (working, fmt(held, 0), fmt(cover - held, 0), seen, counts))
    prices = sorted(px for px, _q in rows if px)
    if len(prices) < len(rows):
        return "PRICE NOT READ", ("at IBKR %s (%s): it cannot be set beside the stop of record %s%s" % (
            working, seen, fmt(stop), counts) if stop is not None else
            "at IBKR %s (%s): its price was not read%s" % (working, seen, counts))
    if stop is None:                                   # 1.16.0: the shares and their cover are whole, and the row has no level to set the stop beside
        return "", ""
    low, high, tol = prices[0], prices[-1], float(k.get("stop_check_tol", 1.0)) / 100.0
    floor = res.get("state_floor")
    if res.get("state_pause") and floor is not None:
        # 1.13.1: while the state rule holds the row, the level this page sells on is a close under the floor, so
        # the working stops are set beside the floor, not beside the stop of record the rule holds
        if high > floor * (1.0 + tol):
            return "CONFLICT", (
                "this page holds it under the state rule down to a close of %s - a reading of this page, not an "
                "order - while at IBKR %s: the broker sells there, during the session, where this page would not; "
                "the stop of record is %s (%s)%s" % (fmt(floor), working, fmt(stop), seen, counts))
        if low < floor * (1.0 - tol):
            return "BROKER LOOSER", (
                "at IBKR %s, %.1f%% under the state rule's floor %s, the close this page sells on while the US market "
                "is in a shock and still falling: between the two levels only this page's close rule sells "
                "(%s)%s" % (working, (1.0 - low / floor) * 100.0, fmt(floor), seen, counts))
        if counts:
            return "SHARES DIFFER", ("at IBKR %s, at the state rule's floor %s (%s)%s: a buy or a part sale the "
                                     "ledger does not carry yet" % (working, fmt(floor), seen, counts))
        return "ALIGNED", ("at IBKR %s, at the state rule's floor %s, the close this page sells on while the US "
                           "market is in a shock and still falling; the stop of record %s is held (%s)" % (
                               working, fmt(floor), fmt(stop), seen))
    if low < stop * (1.0 - tol):
        return "BROKER LOOSER", (
            "at IBKR %s, %.1f%% under the stop of record %s: between the two levels only this page's close rule "
            "sells (%s)%s" % (working, (1.0 - low / stop) * 100.0, fmt(stop), seen, counts))
    if high > stop * (1.0 + tol):
        return "BROKER TIGHTER", (
            "at IBKR %s, %.1f%% above the stop of record %s: the broker sells first, during the session (%s)%s" % (
                working, (high / stop - 1.0) * 100.0, fmt(stop), seen, counts))
    if counts:
        return "SHARES DIFFER", ("at IBKR %s, at the stop of record %s (%s)%s: a buy or a part sale the ledger does "
                                 "not carry yet" % (working, fmt(stop), seen, counts))
    return "ALIGNED", "at IBKR %s, at the stop of record %s (%s)" % (working, fmt(stop), seen)


def held_stop_note(res: Dict[str, Any]) -> str:
    """1.13.2 [STOP-CHECK] (pure): the note of an ALIGNED row the state rule holds, in place of the 1.0.0 "broker stop
    x is under the plan's y" - the working stop is at the rule's floor, the level the word is judged beside."""
    return "broker stop %s is at the state rule's floor %s (the stop of record %s is held)" % (
        fmt(res.get("broker_stop")), fmt(res.get("state_floor")), fmt(res.get("stop")))


def stop_check_counts(results: Sequence[Dict[str, Any]]) -> str:
    """'5 aligned, 1 broker looser, 1 no stop' - the words of the rows, in the order of STOP_CHECK_WORDS; ''
    when no row has one. Counts only: no symbol, no price."""
    seen: Dict[str, int] = {}
    for r in results:
        if r.get("stop_check"):
            seen[r["stop_check"]] = seen.get(r["stop_check"], 0) + 1
    return ", ".join("%d %s" % (seen[w], w.lower()) for w in STOP_CHECK_WORDS if w in seen)


# 1.9.0 [CAPTURE-LOTS] ------------------------------------------------------------
_SHARE_RE = re.compile(r"^[A-Z0-9]{1,6}(\.[A-Z]{1,2})?\.US$|^[A-Z0-9]{1,6}\.[A-Z]$")
# 1.16.0 [EVIDENCE]: the same shares, a class written with any of the separators _plain_key reads as one ('QQA-B.US', 'QQA B')
_SHARE_CLASS_RE = re.compile(r"^[A-Z0-9]{1,6}([.\- ][A-Z]{1,2})?\.US$|^[A-Z0-9]{1,6}[.\- ][A-Z]$")
PROVISIONAL = "PROVISIONAL"


def _plain_key(symbol: Any) -> str:
    """A listing's letters and digits without the US suffix: 'AAA-B.US' and the broker's 'AAA.B' are one share.
    1.16.0 [EVIDENCE]: the class stays apart - 'AAA-B.US', 'AAA.B' and 'AAA B' are 'AAA-B', and 'AAAB' is another share. (1.15.0, and
    TFB_EXIT_EVIDENCE=off, drop the separator: the positions and the stops of the two were then added up as one holding.)"""
    s = text(symbol).upper()
    if s.endswith(".US"):
        s = s[:-3]
    if evidence_mode() == "off":
        return re.sub(r"[^A-Z0-9]", "", s)
    return "-".join(part for part in re.split(r"[^A-Z0-9]+", s) if part)


def book_symbol(symbol: Any, known: Sequence[str] = ()) -> str:
    """The workbook's spelling of a broker symbol: a known US symbol with the same letters and digits, else the
    broker's own with a class-share dot as a hyphen and the US suffix ('AAA.B' -> 'AAA-B.US')."""
    s, key = text(symbol).upper(), _plain_key(symbol)
    same = sorted(k for k in (text(x).upper() for x in known) if k.endswith(".US") and _plain_key(k) == key)
    if same:
        return same[0]
    return s if s.endswith(".US") else s.replace(".", "-") + ".US"


def read_plan_buys(values: Sequence[Sequence[Any]], today: _dt.date, days: int = 7) -> Dict[str, Dict[str, Any]]:
    """1.9.0: {SYMBOL: {"date", "entry", "stop"}} - the newest PICK row of each symbol in the Daily Plan ledger, of
    the last `days` days up to today, whatever its status (the plan learns of a fill from the portfolio ledger, so
    the pick of a buy the ledger does not carry yet never reads EXECUTED)."""
    h, col = table_index(values, ("Plan Date", "Kind", "Symbol", "Entry"))
    out: Dict[str, Dict[str, Any]] = {}
    if h is None:
        return out
    for r in list(values)[h + 1:]:
        if text(cell(r, col.get("Kind"))) != "PICK":
            continue
        d, sym = parse_date(cell(r, col.get("Plan Date"))), text(cell(r, col.get("Symbol"))).upper()
        if not sym or d is None or d > today or (today - d).days > days:
            continue
        if sym not in out or d >= out[sym]["date"]:
            out[sym] = {"date": d, "entry": num(cell(r, col.get("Entry"))), "stop": num(cell(r, col.get("Stop")))}
    return out


def capture_lots(cap: Optional[Dict[str, Any]], lots: Dict[str, Dict[str, Any]],
                 plan_buys: Dict[str, Dict[str, Any]], today: _dt.date, known: Sequence[str] = ()
                 ) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, int]]:
    """1.9.0 [CAPTURE-LOTS]: the shares the broker's capture holds and the portfolio ledger does not list, as
    provisional lots in read_lots()' shape, and the counts {"found", "no_entry", "not_share"}. PURE.
    The entry is the broker's average price, else the plan's entry; with neither it is None and the caller's row
    reads CHECK. The date is today and the buy date is not known: the caller sets info["no_buy_date"], so the close
    rules wait. Each lot is keyed by the workbook's spelling (book_symbol over `known` and the plan's symbols) and
    keeps the broker's own as "broker_symbol"."""
    out: Dict[str, Dict[str, Any]] = {}
    stats = {"found": 0, "no_entry": 0, "not_share": 0}
    if not cap or not cap.get("ok"):
        return out, stats
    booked = {_plain_key(s) for s in lots}
    at = cap["as_of"].astimezone(RIYADH).strftime("%Y-%m-%d %H:%M") if cap.get("as_of") else "unknown time"
    detail = cap.get("lots") or {}
    for sym, qty in sorted((cap.get("positions") or {}).items()):
        sym, q = text(sym).upper(), num(qty)
        if not sym or q is None or q <= 0 or _plain_key(sym) in booked:
            continue
        d = detail.get(sym) or {}
        ccy = text(d.get("ccy")).upper()
        # 1.16.0: _plain_key now keeps 'QQA-B' apart from a booked 'QQAB' - it has to be listed as the share it is, or it is on no row
        if (ccy and ccy != "USD") or not (_SHARE_RE if evidence_mode() == "off" else _SHARE_CLASS_RE).match(sym):
            stats["not_share"] += 1
            continue
        stats["found"] += 1
        bsym, sym = sym, book_symbol(sym, list(known) + list(plan_buys))
        pb = plan_buys.get(sym) or {}
        avg, plan_entry = num(d.get("avg")), num(pb.get("entry"))
        if avg is not None and avg > 0:
            entry, said = avg, "entry is the broker's average price"
        elif plan_entry is not None and plan_entry > 0:
            entry, said = plan_entry, "entry is the Daily Plan's entry of %s (the capture gives no average price)" % (
                pb["date"].isoformat())
        else:
            entry, said = None, "no entry price in the capture or in the Daily Plan, so no stop can be set here"
            stats["no_entry"] += 1
        out[sym] = {"symbol": sym, "broker_symbol": bsym, "name": "", "shares": q, "cost": (entry or 0.0) * q,
                    "date": today, "ccy": "USD", "lots": 1, "buy": entry, "entry": entry, "provisional": True,
                    "plan_stop": num(pb.get("stop")), "plan_date": pb.get("date"),
                    "note": "%s - held at the broker (capture of %s Riyadh) and not yet in the portfolio ledger: "
                            "%s; record the buy in the ledger" % (PROVISIONAL, at, said)}
    return out, stats


def provisional_reading(res: Dict[str, Any], lot: Dict[str, Any]) -> None:
    """1.9.0: a provisional lot's row says what it is, first. The sentence about its buy day is replaced (the day is
    not known here), and the stop of the plan's ticket is set beside this page's first stop."""
    res["provisional"] = True
    if res.get("not_read"):                            # 1.16.0 [EVIDENCE]: the row opens with NOT READ and names no level of this calculation
        res["why"].insert(1, lot["note"])
        return
    if res.get("ok") and res.get("fresh"):
        res["why"] = [w for w in res["why"] if not w.startswith("bought on ")]
        res["why"].insert(0, "the buy date is not in the ledger yet, so the close rules wait: the initial stop %s "
                             "and the first target %s apply until the buy is recorded" % (
                                 fmt(res["stop"]), fmt(res["entry"] + res["r"])))
    res["why"].insert(0, lot["note"])
    if res.get("ok") and res.get("last") is not None and res["last"] <= res["stop"]:
        res["why"].append("the last close %s is at or under this stop: check the position at the broker" % fmt(
            res["last"]))
    ps = num(lot.get("plan_stop"))
    if res.get("ok") and ps is not None and ps > 0 and lot.get("plan_date") is not None:
        gap = (res["init_stop"] / ps - 1.0) * 100.0
        res["ticket_gap_pct"] = gap
        if abs(gap) > 0.25:
            res["why"].append("the Daily Plan's ticket of %s carried the stop %s; this page's first stop is %s "
                              "(%.1f%% %s): two rules, shown side by side" % (
                                  lot["plan_date"].isoformat(), fmt(ps), fmt(res["init_stop"]), abs(gap),
                                  "lower" if gap < 0 else "higher"))
        else:
            res["why"].append("the Daily Plan's ticket stop %s agrees with this page's first stop" % fmt(ps))


def read_plan_picks(values: Sequence[Sequence[Any]], today: Optional[_dt.date] = None) -> List[Dict[str, Any]]:
    """The latest plan's PICK rows that are still open (not EXECUTED / INVALIDATED). 1.3.2: the plan's date is the
    newest date of any of its rows, and with `today` its picks count only when that date is today."""
    h, col = table_index(values, ("Plan Date", "Kind", "Symbol", "Entry"))
    if h is None:
        return []
    every = list(values)[h + 1:]
    dates = sorted({text(cell(r, col.get("Plan Date"))) for r in every if parse_date(cell(r, col.get("Plan Date")))})
    if not dates or (today is not None and parse_date(dates[-1]) != today):
        return []
    rows = [r for r in every if text(cell(r, col.get("Kind"))) == "PICK"]
    out = []
    for r in rows:
        if text(cell(r, col.get("Plan Date"))) != dates[-1]:
            continue
        if text(cell(r, col.get("Status"))).upper() in ("EXECUTED", "INVALIDATED"):
            continue
        out.append({"date": dates[-1], "symbol": text(cell(r, col.get("Symbol"))).upper(),
                    "entry": num(cell(r, col.get("Entry"))), "qty": num(cell(r, col.get("Qty"))),
                    "stop": num(cell(r, col.get("Stop"))), "ccy": text(cell(r, col.get("Ccy"))).upper()})
    return out


def tp1_flag(r: Dict[str, Any]) -> str:
    """'yes' once TAKE PROFIT was issued for the lot (on this run or an earlier one): it is issued once. A touch
    that the price has already left does not count, so the action still comes if the price climbs back."""
    return "yes" if r.get("action") == "TAKE PROFIT" or text((r.get("prev") or {}).get("TP1 Reached")).lower() == \
        "yes" else "no"


def _ledger_names(first: Sequence[Any]) -> Optional[List[str]]:
    """The column names of a ledger whose first row is `first`: the 21 of today or one of the four older forms; None for any other row."""
    head = [text(c) for c in first]
    for names in (LEDGER_HEADERS, LEDGER_HEADERS_V112, LEDGER_HEADERS_V17, LEDGER_HEADERS_V16, LEDGER_HEADERS_V15):
        if head[:len(names)] == names:                               # the longest first: each older form is a beginning of the next
            return names
    return None


def ledger_unreadable(values: Sequence[Sequence[Any]]) -> bool:
    """1.16.0 (pure): the ledger tab holds something and its first row is not, cell for cell, a header this module ever wrote (blank
    cells at its end aside) - or a row under it holds a cell beyond that header's last column. parse_ledger() answers [] for such
    a tab, or reads it as an older, shorter ledger and drops its last columns: a run that went on would read lots as new, or write
    the rows back without those columns. A header that has lost its last name alone is the header of an older ledger, cell for
    cell: the rows that still carry that column say it is not."""
    rows = [r for r in values if any(text(c) for c in r)]
    head = [text(c) for c in list(values)[0]] if rows else []
    while head and not head[-1]:
        head.pop()
    if not rows:
        return False
    if head not in (LEDGER_HEADERS, LEDGER_HEADERS_V112, LEDGER_HEADERS_V17, LEDGER_HEADERS_V16, LEDGER_HEADERS_V15):
        return True
    return any(text(c) for r in list(values)[1:] for c in list(r)[len(head):])


def parse_ledger(values: Sequence[Sequence[Any]]) -> List[Dict[str, Any]]:
    """1.13.0: the 21-column ledger, a 1.8.0 - 1.12.0 one (20 columns, no Stop Check), a 1.7.x one (19, no Stop
    Without News), a 1.6.x one (18, no Judgment) or a 1.5.0 one (17, no Market): a column the ledger does not have
    reads as ''."""
    rows = list(values)
    names = _ledger_names(rows[0]) if rows else None
    if names is None:
        return []
    out = []
    for r in rows[1:]:
        if not any(text(c) for c in r):
            continue
        d = {h: (r[i] if i < len(r) else "") for i, h in enumerate(names)}
        for h in LEDGER_HEADERS[len(names):]:
            d[h] = ""
        out.append(d)
    return out


def lot_key(symbol: str, lot: Dict[str, Any]) -> str:
    return "%s|%s|%.4f" % (symbol, lot["date"].isoformat(), lot["buy"])


BASIS_SNAP = 0.00005          # 1.14.1: half a unit of the ledger's fourth decimal - the rounding of a stored Basis


def _row_basis(d: Dict[str, Any], factor: Optional[float] = None) -> float:
    """1.14.1 [BASIS-EXACT] (pure): the dividend basis a ledger row's stop stands on. The ledger stores it to four
    decimals; when the lot's exact `factor` on today's bars rounds to the stored figure, the exact one is returned,
    so that stop / basis x factor gives the stored stop back and not a figure a rounding higher or lower. A row
    stored on another basis (a dividend was paid since it was written) keeps its own."""
    b = num(d.get("Basis")) or 1.0
    if factor is not None and factor > 0 and abs(b - factor) <= BASIS_SNAP + 1e-9:
        return factor
    return b


def prior_row(ledger: Sequence[Dict[str, Any]], key: str, today: _dt.date,
              bars_to: Optional[_dt.date] = None, factor: Optional[float] = None) -> Dict[str, Any]:
    """The lot's last ledger row up to today (a same-day re-run keeps what was already published), carrying the
    highest stop ever recommended for it. StopNorm = that stop divided by the dividend basis it was computed on,
    so a later dividend adjustment can rebase it.
    1.1.0: `bars_to` = the last completed close of this run. 'Was'/'WasNorm' = the highest stop recorded on an
    earlier close (the RAISE STOP of this close compares with it, on every run of the close); 'TP1 Today' = TAKE
    PROFIT was issued on this close; 'TP1 Before' = it was issued on an earlier one. Without `bars_to` the
    calendar day of the run stands in for the close.
    1.14.1 [BASIS-EXACT]: `factor` = the lot's exact dividend factor on today's bars; each row is normalised on
    _row_basis(row, factor), and 'BasisExact' says whether any row was read on the exact factor. Without `factor`
    the stored Basis is used as it is (1.14.0)."""
    rows = [d for d in ledger if text(d["Lot"]) == key and (parse_date(d["Date"]) or today) <= today]
    if not rows:
        return {}

    def close_of(d: Dict[str, Any]) -> Optional[_dt.date]:
        return parse_date(d.get("Bars To")) if bars_to is not None else (parse_date(d["Date"]) or today)
    mark = bars_to if bars_to is not None else today
    same = [d for d in rows if close_of(d) == mark]
    older = [d for d in rows if (close_of(d) or _dt.date.min) < mark]

    def high(rs: Sequence[Dict[str, Any]]) -> Tuple[Optional[float], Optional[float]]:
        st = [(num(d["Stop"]), _row_basis(d, factor)) for d in rs if num(d["Stop"]) is not None]
        return (max(a for a, _ in st), max(a / b for a, b in st)) if st else (None, None)
    last = dict(rows[-1])
    stop, norm = high(rows)
    if stop is not None:
        last["Stop"], last["StopNorm"] = stop, norm
    # 1.8.0 [NEWS-SHADOW]: the highest stop without the news; a row written before 1.8.0 lends its own Stop
    nn = [(num(d.get("Stop Without News")) if num(d.get("Stop Without News")) is not None else num(d["Stop"]),
           _row_basis(d, factor)) for d in rows]
    nn = [(a, b) for a, b in nn if a is not None]
    if nn:
        last["StopNN"], last["StopNNNorm"] = max(a for a, _ in nn), max(a / b for a, b in nn)
    last["Was"], last["WasNorm"] = high(older)
    last["BasisExact"] = bool(factor is not None and any(                              # 1.14.1: for the run log
        _row_basis(d, factor) != (num(d.get("Basis")) or 1.0) for d in rows if num(d["Stop"]) is not None))
    if any(text(d["TP1 Reached"]).lower() == "yes" for d in rows):
        last["TP1 Reached"] = "yes"
    issued = [d for d in same if text(d.get("Action")).upper() == "TAKE PROFIT"]
    last["TP1 Today"] = "yes" if issued else "no"
    last["TP1 Before"] = "yes" if any(text(d["TP1 Reached"]).lower() == "yes" for d in rows
                                      if not any(d is i for i in issued)) else "no"
    return last


def _key_day(key: str) -> Optional[_dt.date]:
    """The latest buy date written in a lot key (lot_key: symbol | date | buy price)."""
    parts = text(key).split("|")
    return parse_date(parts[1]) if len(parts) >= 3 else None


def carried_row(ledger: Sequence[Dict[str, Any]], symbol: str, key: str, today: _dt.date,
                bars_to: Optional[_dt.date] = None, held: Optional[Sequence[_dt.date]] = None,
                factor_of: Optional[Any] = None) -> Tuple[str, Dict[str, Any]]:
    """1.10.0 [LOT-CARRY] (pure): (the other key, its prior_row) when `key` has no ledger row up to today and the
    position's earlier record is known; ('', {}) otherwise - the position starts afresh.
    `held` = the buy dates of the lots held now: the earlier key's latest buy date must be one of them, so the lots
    it was written for are still held (shares were added or some sold); a row of an earlier run today counts. A
    position closed and bought again holds none of its old lots, whatever the ledger's last day says - a run with no
    holdings writes no row (Codex P2 on #1173). Without `held`, the symbol must have a row on the ledger's last day
    before today."""
    if any(text(d["Lot"]) == key and (parse_date(d["Date"]) or today) <= today for d in ledger):
        return "", {}
    earlier = [d for d in ledger if text(d["Symbol"]).upper() == symbol.upper()
               and parse_date(d["Date"]) is not None and parse_date(d["Date"]) <= today]
    if held is not None:
        mine = [d for d in earlier if _key_day(text(d["Lot"])) in set(held)]
    else:
        days = [x for x in (parse_date(d["Date"]) for d in ledger) if x is not None and x < today]
        mine = [d for d in earlier if days and parse_date(d["Date"]) == max(days)]
    if not mine:
        return "", {}
    last_day = max(parse_date(d["Date"]) for d in mine)
    other = text([d for d in mine if parse_date(d["Date"]) == last_day][-1]["Lot"])     # 1.16.0: of that day's rows, the one published last
    # 1.14.1 [BASIS-EXACT]: the earlier lot's rows stand on ITS factor - `factor_of`(its buy date), when given
    return other, prior_row(ledger, other, today, bars_to,
                            factor_of(_key_day(other)) if factor_of is not None else None)


def factor_at(bars: Sequence[Bar], day: Optional[_dt.date]) -> float:
    """The dividend factor of the last bar on or before `day` (1.0 when there is none) - exit_levels' f_e."""
    idx = max((i for i, b in enumerate(bars) if day is not None and b[0] <= day), default=None)
    return bars[idx][5] if idx is not None and len(bars[idx]) > 5 else 1.0


def rebase_carried(prev: Dict[str, Any], bars: Sequence[Bar], old_day: Optional[_dt.date],
                   new_day: _dt.date) -> Dict[str, Any]:
    """1.10.0 (Codex P1 on #1173, pure): a carried record with its normalised stops on the NEW lot's basis.
    exit_levels multiplies StopNorm by the factor at the lot's own buy date; the record was normalised on the old
    lot's, so a dividend between the two buy dates would scale the carried stop. Each *Norm becomes
    norm x f(old) / f(new), which exit_levels turns back into norm x f(old) - the old stop on today's bars."""
    f_old, f_new = factor_at(bars, old_day), factor_at(bars, new_day)
    out = dict(prev)
    for name in ("StopNorm", "WasNorm", "StopNNNorm"):
        v = num(out.get(name))
        if v is not None and f_new > 0:
            out[name] = v * f_old / f_new
    return out


# ----------------------------------------------------------------------------- #
# Output
# ----------------------------------------------------------------------------- #
ORDER = {"SELL": 0, "TAKE PROFIT": 1, "RAISE STOP": 2, "REVIEW": 3, "CHECK": 4, "HOLD": 5, "NO RULE": 6}


EVIDENCE = "NOT READ - "                             # 1.16.0: how the Why of a row opens that gives no action (the action page reads it)
# 1.16.0: the words of the stop check that are judged on the shares and the orders alone, and on no level of this page
LEVEL_FREE = ("NOT KNOWN", "SOLD AT BROKER", "OVER COVERED", "NOT AT IBKR", "BY DECISION", "NO STOP", "PART COVERED", "PRICE NOT READ")
BARS_FAULTS = ("no daily price history", "not enough daily bars for an ATR")       # exit_levels' two answers without a calculation
CONTINUITY_DAYS = 45                         # 1.16.0: calendar days before a lot's purchase whose sessions its levels also read (the ATR at the entry)
STATE_SESSIONS = 250                         # 1.16.0: the fund sessions one market state reads (market_regime.metrics: the fall from the highest of 250 closes)


def security_key(symbol: Any) -> str:
    """1.16.0 [EVIDENCE] (pure): one name for one security, however a tab writes it. A US share stands without the US suffix and
    with a class share's dot as a hyphen: 'QQA' and 'QQA.US' are 'QQA'; 'QQA.B', 'QQA.B.US', 'QQA-B' and 'QQA-B.US' are 'QQA-B' -
    and never 'QQAB', which is another share. A symbol of another market, or of none, stands as it is written ('2222.SR'). The
    exchange's calendar, the last close recorded and what was issued are asked by this name: a lot the workbook spells another
    way than the ledger is the same position."""
    s = text(symbol).upper()
    if market_of(s) != "us":
        return s
    return (s[:-3] if s.endswith(".US") else s).replace(".", "-")


def sessions_to(day: _dt.date, n: int) -> Optional[List[_dt.date]]:
    """1.16.0 [EVIDENCE] (pure): the `n` US sessions of the exchange's calendar that end on `day`, oldest first. None when they
    reach before the calendar's first day or `day` lies after its last (us_sessions.TABLE_FROM, TABLE_TO): outside its table the
    calendar reads a day by its weekday alone, and a closed day is not known there."""
    first, out, d = _dt.date.fromisoformat(us_sessions.TABLE_FROM), [], day
    if day > _dt.date.fromisoformat(us_sessions.TABLE_TO):
        return None
    while len(out) < n:
        if d < first:
            return None
        if us_sessions.is_session(d):
            out.append(d)
        d -= _dt.timedelta(days=1)
    return out[::-1]


def unadjusted_days(payload: Dict[str, Any]) -> Optional[List[_dt.date]]:
    """1.16.0 [EVIDENCE] (pure): the days of the bars parse_chart() keeps whose dividend adjustment it did not read, in a chart
    that carries adjusted closes: the adjusted close is missing, is no number, or gives a factor parse_chart() does not apply.
    parse_chart() gives such a bar the factor 1.0 without a word, so its prices stand on another basis than the bars beside it -
    and a lot bought on that day is rebased by 1.0. None: the chart carries no adjusted close at all - every bar then stands on
    1.0, which says nothing of the factor it should have."""
    try:
        r = payload["chart"]["result"][0]
        ts = r.get("timestamp") or []
        q = r["indicators"]["quote"][0]
        off = int((r.get("meta") or {}).get("gmtoffset") or 0)
        adj = r["indicators"]["adjclose"][0]["adjclose"]
    except (KeyError, IndexError, TypeError, ValueError, AttributeError):
        return None

    def number(v: Any) -> Optional[float]:
        try:
            f = float(v)
        except (TypeError, ValueError):
            return None
        return f if math.isfinite(f) and f > 0 else None
    if not isinstance(adj, (list, tuple)) or not isinstance(ts, (list, tuple)):      # not a series (a number, a word, a mapping): no adjusted close was read
        return None
    if not any(number(a) is not None for a in adj):
        return None
    unread: Dict[_dt.date, bool] = {}
    try:
        for i, t in enumerate(ts):
            try:
                o, h, lo, c = (float(q[key][i]) for key in ("open", "high", "low", "close"))
            except (TypeError, ValueError, KeyError, IndexError):
                continue
            if not all(math.isfinite(x) and x > 0 for x in (o, h, lo, c)) or h < lo:
                continue
            a = number(adj[i]) if i < len(adj) else None
            unread[_dt.datetime.fromtimestamp(int(t) + off, UTC).date()] = a is None or not 0.2 <= a / c <= 1.5
    except Exception:  # noqa: BLE001 - an answer of any shape: what cannot be read is not read, and no other holding waits on it
        return None
    return sorted(d for d, lost in unread.items() if lost)


def last_close_due(now: _dt.datetime) -> Optional[_dt.date]:
    """1.16.0 [EVIDENCE] (pure): the last US session that has closed by `now`, by the exchange's calendar."""
    day = now.astimezone(us_sessions.NEW_YORK).date()
    for back in range(0, 11):
        d = day - _dt.timedelta(days=back)
        if us_sessions.bar_state(d, now) == "done":
            return d
    return None


def session_before(day: Optional[_dt.date]) -> Optional[_dt.date]:
    """1.16.0 [EVIDENCE] (pure): the US session before `day`, by the exchange's calendar."""
    for back in range(1, 11):
        d = day - _dt.timedelta(days=back) if day is not None else None
        if d is not None and us_sessions.is_session(d):
            return d
    return None


def record_stop(prev: Dict[str, Any], entry: Any, buy: Any) -> Optional[float]:
    """1.16.0 [EVIDENCE] (pure): the stop of record on today's basis - the highest stop the ledger holds for the lot (prior_row's
    StopNorm) times the lot's dividend factor, the adjusted entry over the buy price, as exit_levels rebases it. With no
    calculation today (no bars) it is that stop on the basis of the ledger's last row, the last one verified: the highest raw
    Stop may stand on an older basis, from before a dividend. None: the ledger holds no stop for the lot.
    exit_levels itself is the registered rule of the exit replay and is not touched."""
    if not prev:
        return None
    norm, e, b, basis = num(prev.get("StopNorm")), num(entry), num(buy), num(prev.get("Basis"))
    if norm is None:
        return num(prev.get("Stop"))
    if e and b:
        return norm * (e / b)
    return norm * basis if basis else num(prev.get("Stop"))    # no bars today: the basis the ledger's last row was written on


def missing_sessions(days: Sequence[_dt.date], since: _dt.date, until: _dt.date) -> List[_dt.date]:
    """1.16.0 [EVIDENCE] (pure): the US sessions of the exchange's calendar from `since` to `until`, both included, that are not
    among `days`. A day the calendar holds closed is no session; any other weekday is one."""
    have, out, d = set(days), [], since
    while d <= until:
        if us_sessions.is_session(d) and d not in have:
            out.append(d)
        d += _dt.timedelta(days=1)
    return out


def _days_words(days: Sequence[_dt.date]) -> str:
    return days[-1].isoformat() + (" and %d earlier" % (len(days) - 1) if len(days) > 1 else "")


def fund_window_gap(fund_days: Sequence[_dt.date], day: _dt.date, unadjusted: Any = ...) -> str:
    """1.16.0 [EVIDENCE] (pure): why the fund closes behind the market state of `day` are not the ones the state is defined on, or
    "". market_regime.metrics() reads the last 250 closes up to the day (the fall from their highest, the 50-day average, the
    returns of 20 and 5 sessions). They have to be the closes of the 250 sessions the exchange's calendar ends on that day: no
    fewer, on whichever day the provider's answer begins, no close of a day the calendar holds closed among them, and none whose
    adjustment was not read. `unadjusted` = unadjusted_days() of the fund's answer: the days without an adjusted close, or None
    when the answer carries none at all - a series that is missing whole establishes no factor of 1. Not given (...): the reading
    does not say, and the adjustment is not asked."""
    want = sessions_to(day, STATE_SESSIONS)
    if want is None:
        return "its inputs are not whole: the %d sessions it reads do not all lie in the exchange's calendar on this page, which runs from %s to %s" % (
            STATE_SESSIONS, us_sessions.TABLE_FROM, us_sessions.TABLE_TO)
    have, asked = set(fund_days), set(want)
    lost = [d for d in want if d not in have]
    if lost:
        return "its inputs are not whole: the S&P 500 fund has no close for the session of %s" % _days_words(lost)
    odd = sorted(d for d in have if want[0] <= d <= day and d not in asked)
    if odd:
        return "its inputs are not whole: the S&P 500 fund carries a close dated %s, a day the exchange's calendar holds closed" % _days_words(odd)
    if unadjusted is None:
        return "its inputs are not whole: the S&P 500 fund's answer carries no adjusted close at all"
    plain = sorted(d for d in (() if unadjusted is ... else unadjusted) if d in asked)
    if plain:
        return "its inputs are not whole: the S&P 500 fund carries no adjusted close for the session of %s" % _days_words(plain)
    return ""


def state_inputs_gap(sread: Dict[str, Any], st_by: Dict[_dt.date, Dict[str, Any]], day: Optional[_dt.date]) -> str:
    """1.16.0 [EVIDENCE] (pure): why the market state of the session `day` does not stand on whole inputs, or "". The state is
    calculated from the S&P 500 fund's closes of 250 sessions and from the VIX's own close of that day. With one of those fund
    sessions missing - inside the answer or before its first bar - or with the day's VIX close missing, a state dated `day` is
    still given: another one. The days come from the reading itself (market_regime 1.1.2: fund_days, vix_days) and are held
    against the exchange's calendar (fund_window_gap). States handed in without their days, as a test hands them in, are judged
    on the sessions that carry a state."""
    if day is None or not st_by:
        return ""
    if sread.get("fund_days") is None:           # states handed in without their days: the sessions that carry a state, from the first of them
        have = sorted(st_by)
        lost = missing_sessions(have, have[0], day)
        if lost:
            return "its inputs are not whole: the S&P 500 fund has no close for the session of %s" % _days_words(lost)
    else:
        gap = fund_window_gap(sread["fund_days"], day, sread.get("fund_unadjusted", ...))
        if gap:
            return gap
    vix = sread.get("vix_days")
    if vix is not None and day not in set(vix):
        return "its inputs are not whole: the VIX has no close for the session of %s" % day.isoformat()
    return ""


def entry_state_gap(day: Optional[_dt.date], st_by: Dict[_dt.date, Dict[str, Any]], k: Dict[str, Any],
                    vix_days: Optional[Sequence[_dt.date]] = None, fund_days: Optional[Sequence[_dt.date]] = None,
                    fund_unadjusted: Any = ...) -> str:
    """1.16.0 [EVIDENCE] (pure): what a US lot's first stop lacks, or "". The state rule in force sets the first stop of a lot
    bought on or after its starting date by the market's state on the session BEFORE the purchase. state_before() answers with
    an earlier session when that one was not read; the first stop it gives is another one, and the ledger then keeps it for
    good. So the state of that very session is asked for, with that day's own VIX close and with the fund closes of the 250
    sessions that end on it (fund_window_gap), when the reading says which days it had."""
    if k.get("state_mode") != "enforce" or day is None or day < k.get("state_from", _dt.date.max):
        return ""
    before = session_before(day)
    said = "the US market's state on %s, the session before the purchase of %s, which sets the lot's first stop" % (
        before.isoformat() if before is not None else "the session", day.isoformat())
    if before is None or before not in st_by or (vix_days is not None and before not in set(vix_days)):
        return said
    gap = fund_window_gap(fund_days, before, fund_unadjusted) if fund_days is not None else ""
    return "%s (%s)" % (said, gap) if gap else ""


def unrecorded_take_profit(ledger: Sequence[Dict[str, Any]], symbol: str, held: Optional[Sequence[_dt.date]] = None) -> Dict[str, Any]:
    """1.16.0 [EVIDENCE] (pure): the row that opens the symbol's last run of rows carrying "TP1 Reached = yes", when it is not a
    TAKE PROFIT row; {} when it is one, or no row carries the mark. tp1_flag() sets the mark on the row that issues the TAKE
    PROFIT and on every row after it, whichever lot key the position is then written under. A run that opens on any other row says
    a TAKE PROFIT was issued and the row that issued it is not in the ledger (23 Dec: a later run of the day replaced it with a row
    of the older close). It is a matter of the POSITION, under whichever spelling of the symbol (security_key): a changed lot key
    does not end it. `held` = the buy dates of the lots held now. A row dated before the first of them was written for shares
    that have all been sold: it belongs to another position, and a run of marks does not reach across that day - the marks of the
    earlier position are not this one's, and its dispute neither. A row of that very day belongs to the earlier position when its
    lot key is of an earlier purchase. Without `held` (a position only the broker knows) nothing says so, and every row counts."""
    first: Dict[str, Any] = {}
    before = False
    for d in position_rows(ledger, symbol, held):
        if d is None:
            before = False                             # the earlier position's row: no mark of it runs on into this one
            continue
        marked = text(d["TP1 Reached"]).lower() == "yes"
        if marked and not before:
            first = d
        before = marked
    if not first or text(first.get("Action")).upper() == "TAKE PROFIT":
        return {}
    return dict(first)


def position_rows(ledger: Sequence[Dict[str, Any]], symbol: str, held: Optional[Sequence[_dt.date]] = None) -> List[Optional[Dict[str, Any]]]:
    """1.16.0 [EVIDENCE] (pure): the ledger's rows of the security (security_key) in their order, None in the place of a row that
    was written for an earlier position: one dated before the first purchase of the lots held now (`held`), or dated on that day
    under the lot key of an earlier purchase. Without `held` every row is the position's."""
    key, since, out = security_key(symbol), (min(held) if held else None), []
    for d in ledger:
        if security_key(d["Symbol"]) != key:
            continue
        day, bought = parse_date(d.get("Date")), _key_day(text(d.get("Lot")))
        earlier = since is not None and day is not None and (day < since or (day == since and bought is not None and bought < since))
        out.append(None if earlier else d)
    return out


def issued_before(ledger: Sequence[Dict[str, Any]], symbol: str, bars_to: Optional[_dt.date],
                  held: Optional[Sequence[_dt.date]] = None) -> str:
    """1.16.0 [EVIDENCE] (pure): what stands against a TAKE PROFIT on this position today, or "": the ledger holds one for it on
    an earlier close. The rule issues it once on a lot, and the lot's record carries the mark; a lot whose record does not - a
    new lot key that is not carried (TFB_EXIT_LOT_CARRY not on), rows that are gone - would be given the half sale a second
    time."""
    rows = [d for d in position_rows(ledger, symbol, held) if d is not None and text(d.get("Action")).upper() == "TAKE PROFIT"
            and bars_to is not None and (parse_date(d.get("Bars To")) or _dt.date.max) < bars_to]
    if not rows:
        return ""
    was = num(rows[-1].get("Shares"))
    return ("what became of the TAKE PROFIT this page issued on this position on the close of %s, on %s share(s): this lot's record "
            "does not carry its mark, and the half sale is not given a second time. Verify what was sold before any further sale" % (
                text(rows[-1].get("Bars To")), "%g" % was if was is not None else "a number the ledger does not give"))


def issued_on_close(ledger: Sequence[Dict[str, Any]], symbol: str, bars_to: Optional[_dt.date], shares: Any,
                    at_broker: Optional[float] = None) -> str:
    """1.16.0 [EVIDENCE] (pure): what stands between this run and the TAKE PROFIT the ledger holds for the security on the close
    `bars_to`, or "". A TAKE PROFIT is the instruction to sell half of the shares it was issued on. On a run of the same close
    the rule gives it again - on the shares held NOW. With another number of shares than the first row of that close carries,
    part of it may have been sold, or shares added: half of what is left is a second sale, and this page does not read the
    broker's executions. So such a run gives no action, and the ledger keeps the row that issued it (the writer). `at_broker` =
    the shares a usable capture shows at IBKR (None: not known): with another number there the half sale may be done while the
    workbook still holds the old count, and the instruction is not repeated either."""
    if bars_to is None:
        return ""
    key = security_key(symbol)
    rows = [d for d in ledger if security_key(d["Symbol"]) == key and text(d.get("Action")).upper() == "TAKE PROFIT"
            and parse_date(d.get("Bars To")) == bars_to]
    if not rows:
        return ""
    was, now = num(rows[0].get("Shares")), num(shares)
    same = was is not None and now is not None and abs(was - now) <= 1e-6
    if same and (at_broker is None or abs(at_broker - was) <= 1e-6):
        return ""
    holds = ("the workbook still holds %g and IBKR holds %g" % (now, at_broker) if same else
             "the position now holds %s" % ("%g" % now if now is not None else "a number that was not read"))
    return ("what became of the TAKE PROFIT this page issued on the close of %s: it was issued on %s share(s) and %s, and this page "
            "does not read the broker's executions. Verify what was sold before any further sale" % (
                bars_to.isoformat(), "%g" % was if was is not None else "a number the ledger does not give", holds))


def evidence_gaps(res: Dict[str, Any], due: Optional[_dt.date], read_to: Optional[_dt.date], state_gap: str, entry_gap: str = "",
                  lost: Optional[Dict[str, Any]] = None, holes: Sequence[_dt.date] = (),
                  more: Sequence[Tuple[str, str]] = ()) -> List[Tuple[str, str]]:
    """1.16.0 [EVIDENCE] (pure): [(kind, what the row's calculation lacked)], [] when it lacked nothing. `due` = the last session
    the calendar has closed (a US share; None for another market), `read_to` = the last close the ledger holds for the symbol,
    `state_gap` = why the enforced market state does not stand for this run, `entry_gap` = entry_state_gap(), `lost` =
    unrecorded_take_profit(), `holes` = the sessions inside the bars that have no complete bar. Kinds: "bars" - no calculation at
    all; "close" - the bars end before a close that counts, or lack one inside: a later bar does not stand in for it; "state" -
    the bars are whole and the market's state for their last close is not; "entry" - the state that sets the lot's first stop;
    "record" - the ledger's own history of the position. `more` = what the run found beside these, each with its kind: "basis" -
    the dividend adjustment the bars stand on; "issued" - a TAKE PROFIT of this close issued on another number of shares; "name" -
    a record under another spelling of the symbol. No sentence carries a ';' or a ' - ': the row's Why is read by them."""
    out: List[Tuple[str, str]] = []
    if not res.get("ok"):
        first = text((res.get("why") or [""])[0])
        out.append(("bars", "the daily bars this row is calculated on (%s)" % (first if first in BARS_FAULTS else "no calculation")))
    else:
        want = max([d for d in (due, read_to) if d is not None], default=None)
        late = want is not None and bool(res.get("bars_to")) and res["bars_to"] < want
        if late:
            out.append(("close", "the close of %s: the daily bars end on %s%s" % (
                want.isoformat(), res["bars_to"].isoformat(),
                ", and this page had already recorded a later close" if read_to is not None and res["bars_to"] < read_to else "")))
        ahead = due is not None and bool(res.get("bars_to")) and res["bars_to"] > due
        if ahead:
            out.append(("close", "the close of %s: the daily bars end on that day, a session the exchange's calendar has not closed" % res["bars_to"].isoformat()))
        if holes:
            out.append(("close", "the close of %s: the daily bars carry no complete bar for that session" % _days_words(holes)))
        if not late and not holes and not ahead:
            if state_gap and res.get("bars_to"):
                out.append(("state", "the US market's state for the close of %s (%s)" % (res["bars_to"].isoformat(), state_gap)))
            elif entry_gap:
                out.append(("entry", entry_gap))
    if lost:
        out.append(("record", "the decision behind the TAKE PROFIT that this page's ledger marks as issued: the mark first stands on the "
                              "row of %s (bars to %s), which is not a TAKE PROFIT row, so the row that issued it is not in the ledger "
                              "and the history is inconsistent. Verify the original decision and the broker's executions before any "
                              "further sale" % (text(lost.get("Date")) or "an unknown day", text(lost.get("Bars To")) or "an unknown close")))
    out.extend((kind, words) for kind, words in more if words)
    return out


def no_action(res: Dict[str, Any], gaps: Sequence[Tuple[str, str]], mode: str) -> None:
    """1.16.0 [EVIDENCE] (in place): the row of a lot whose calculation lacked `gaps`. `observe`: the words, in front of the
    calculation. `on`: CHECK and one sentence. Nothing of the calculation stays - its action, its stop and its target are set
    aside under "calculated" - and nothing of an earlier run's action either: whether a recorded SELL, half sale or hold still
    applies to the position as it is now (its shares, its lots, the close it was issued on, the state that held it) is not known
    here. Stop and Was = the stop of record, None when the ledger holds no stop for the lot: a stop this run calculated is not
    shown as one. Target = the ledger's last. `not_read` keeps the row out of the ledger."""
    words = ", and ".join(w for _kind, w in gaps)
    if mode != "on":
        res["evidence_gap"] = words
        res["why"].insert(0, "[observe] %s%s - the row would give no action and show only the stop of record" % (EVIDENCE, words))
        return
    prev = res.get("prev") or {}
    stop = res.get("record_stop")
    res["calculated"] = {key: res.get(key) for key in ("action", "stop", "target")}
    res["evidence_gap"], res["not_read"], res["action"] = words, True, "CHECK"
    res["stop"], res["prev_stop"], res["target"], res["tighten"] = stop, stop, num(prev.get("Target")), []
    for key in ("state_pause", "state_floor", "market_turned", "news_tightened", "sj", "judgment", "atr_note"):
        res.pop(key, None)
    res["why"] = [EVIDENCE + words + " - " + (
        "no action is given until then and the stop of record stands" if stop is not None else
        "no action is given until then and no stop is shown, since the ledger holds none for this lot")]


def market_turn_rule(k: Dict[str, Any]) -> str:
    """1.6.0: the page's words for the market-turn rule ('' while it is off)."""
    if k.get("market_turn", "off") == "off":
        return ""
    labels = ", ".join(w for w in MARKET_TURN_HOLDABLE if w in k["market_turn_labels"]) or "none"
    return (" Market turn (%s): a holding whose market is not calm (%s) %s." % (
        k["market_turn"], labels, "is a SELL" if k["market_turn"] == "on" else "is flagged; its action does not change"))


def offer_rule(k: Dict[str, Any], results: Sequence[Dict[str, Any]]) -> str:
    """1.7.0: the page's words for the offer rule ('' while it is off or no holding has an offer)."""
    if not k.get("offers") or not any(r.get("offer") for r in results):
        return ""
    return (" Cash offer: a holding under a standing cash offer whose sale is manual has no stop in force - its stop "
            "of record is frozen, its target is the offer price, and it reads REVIEW when the price doubts the "
            "offer, reaches it, or %d days or fewer remain." % k["offer_warn_days"])


def stop_judgment_rule(k: Dict[str, Any]) -> str:
    """1.7.0: the page's words for the stop judgment ('' while it is off)."""
    if k.get("stop_judgment", "off") == "off":
        return ""
    return (" Stop judgment, under test: a fall of %g%% or more in %d sessions is named with its market or on its "
            "own; it is a note and changes no action." % (k["sj_drop"], k["sj_window"]) +
            (" A US share's fall is also read against its sector fund, a reading beside the market's." if k.get("sj_sector", "off") != "off"
             else ""))


def state_rule_words(k: Dict[str, Any]) -> str:
    """1.12.0 [STATE]: the page's words for the state rule ('' while it is off)."""
    if k.get("state_mode", "off") == "off":
        return ""
    return (" Market state (%s): for a US share, while the US market is calm or rising out of a shock the trail is "
            "%gxATR and no half is sold at the first target, and a share bought then (from %s) has a first stop of "
            "%gxATR between %g%% and %g%%; in a weak or falling market the rule above applies; a first stop reached "
            "on a day the market is in a shock and still falling is not sold unless the close is %g%% under the "
            "entry.%s" % (k["state_mode"], k["wide_trail"], k["state_from"].isoformat(), k["wide_atr_init"],
                          k["wide_min_pct"], k["wide_max_pct"], k["state_floor_pct"],
                          "" if k["state_mode"] == "enforce" else " It is a note and changes no level or action."))


def stop_check_rule(k: Dict[str, Any]) -> str:
    """1.13.0 [STOP-CHECK]: the rule line's sentence on the last column, '' with the rule off."""
    if k.get("stop_check") != "on":
        return ""
    return (" Stop check: the stop orders working at IBKR (the hourly capture) against the stop of record - ALIGNED "
            "within %g%% on every share; otherwise the word says what differs and the Why gives the levels. A state-"
            "rule floor is a reading of this page, never an order; on a row that rule holds, the stops are set "
            "beside the floor, the close this page then sells on." % k.get("stop_check_tol", 1.0))


def state_before(st_by: Dict[_dt.date, Dict[str, Any]], day: Optional[_dt.date]) -> Dict[str, Any]:
    """1.12.0 [STATE] PURE: the state of the last session strictly BEFORE `day` - what was known when a lot was bought
    on `day`. The buy day's own close was not known at the purchase, and reading it would change the lot's first stop
    and target on the run after that close (Codex P2 on #1199). {} when no earlier session was read."""
    past = [d for d in st_by if day is not None and d < day]
    return st_by[max(past)] if past else {}


def read_states(now: _dt.datetime, opener: Callable[..., Any]) -> Dict[str, Any]:
    """1.12.0 [STATE]: the US market's state on every session read (scripts.market_regime 1.1.0 read_states);
    {"ok": False, "why"} on any fault - then the state rule changes nothing this run."""
    try:
        from scripts import market_regime  # noqa: PLC0415 - stdlib only; it imports this module's chart parser
        return market_regime.read_states(now, opener)
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "why": type(e).__name__}


def page_rows(results: List[Dict[str, Any]], picks: List[Dict[str, Any]], info: Dict[str, Any],
              k: Dict[str, Any], shadow: Optional[List[Dict[str, Any]]] = None) -> List[List[Any]]:
    """`shadow` (1.9.0, observe): the provisional lots, in their own table under the plan picks. Its header shares
    no stop, quantity, action or reason column name with HOLDINGS, so no reader of HOLDINGS can take it for one."""
    w = PAGE_WIDTH
    check = k.get("stop_check") == "on"                                               # 1.13.0 [STOP-CHECK]
    rows: List[List[Any]] = [
        ["EXIT PLAN - stop and target per holding, reviewed after every close"],
        [info["headline"]],
        ["Rule: initial stop %gxATR at the purchase, kept between %g%% and %g%% of the entry (Tadawul at most %g%%); "
         "after +1R the stop is at least the entry and trails %gxATR under the highest close (%gxATR on negative "
         "news, a falling forecast or a lost 20-day average after +2R); the stop never moves down; target = the "
         "next +1R step (sell half at the first)." % (k["atr_init"], k["min_pct"], k["max_pct"], k["sr_max_pct"],
                                                      k["trail"], k["trail_tight"])
         + market_turn_rule(k) + offer_rule(k, results) + stop_judgment_rule(k) + state_rule_words(k)
         + stop_check_rule(k)],
        [info["summary"]],
        [],
        ["HOLDINGS (%d)" % len(results)],
        ["Symbol", "Name", "Qty", "Entry", "Last close", "Live", "P/L %", "Highest close", "ATR %",
         "Gain at high (R)", "Stop", "Was", "Target", "Action", "Why", "Broker stop"]
        + ([STOP_CHECK_COLUMN] if check else []),
    ]
    for r in sorted(results, key=lambda x: (ORDER.get(x["action"], 9), x["symbol"])):
        tail = [r.get("stop_check", "")] if check else []
        if not r.get("ok"):
            kept = fmt(r.get("stop")) if r.get("not_read") else ""                    # 1.16.0: the stop of record, when the ledger holds one
            rows.append([r["symbol"], r.get("name", ""), fmt(r.get("shares"), 0), fmt(r.get("entry")), "", "", "", "",
                         "", "", kept, kept, fmt(r.get("target")) if r.get("not_read") else "", r["action"], "; ".join(r["why"]), ""] + tail)
            continue
        rows.append([r["symbol"], r.get("name", ""), fmt(r.get("shares"), 0), fmt(r["entry"]), fmt(r["last"]),
                     fmt(r.get("live")) if r.get("live") is not None else "—", "%+.1f" % r["pl_pct"] if r.get("pl_pct") is not None else "—", fmt(r["hc"]), "%.1f" % r["atr_pct"], "%+.1f" % r["r_high"],
                     fmt(r["stop"]), fmt(r["prev_stop"]) if r["prev_stop"] is not None else "—",
                     fmt(r["target"]), r["action"], "; ".join(r["why"]),
                     fmt(r.get("broker_stop")) if r.get("broker_stop") is not None else "unknown"] + tail)
    rows += [[], ["TODAY'S PLAN PICKS - per-stock levels (%d)" % len(picks)],
             ["Symbol", "Entry", "Plan stop", "Per-stock stop", "Stop %", "First target", "Target %", "ATR %",
              "Plan qty", "Risk at plan qty", "Note"]]
    for p in picks:
        lv = p.get("levels") or {}
        if not lv.get("ok"):
            rows.append([p["symbol"], fmt(p.get("entry")), fmt(p.get("stop")), "", "", "", "", "", fmt(p.get("qty"), 0),
                         "", "no daily price history"])
            continue
        risk = (p["entry"] - lv["stop"]) * (p.get("qty") or 0.0)
        rows.append([p["symbol"], fmt(p["entry"]), fmt(p.get("stop")), fmt(lv["stop"]), "-%.1f" % lv["dist_pct"],
                     fmt(lv["target"]), "+%.1f" % lv["dist_pct"], "%.1f" % lv["atr_pct"], fmt(p.get("qty"), 0),
                     "%s %s" % (fmt(risk, 0), p.get("ccy", "")), "sell half at the first target"])
    if shadow:                                                                       # 1.9.0 [CAPTURE-LOTS], observe
        rows += [[], ["AT THE BROKER, NOT YET IN THE LEDGER (%d) - observe: listed here only; "
                      "TFB_EXIT_CAPTURE_LOTS=on makes them rows of HOLDINGS" % len(shadow)],
                 ["Symbol", "Name", "Shares", "Entry price", "Last", "First stop", "First target", "Reading", "Note"]]
        for r in sorted(shadow, key=lambda x: x["symbol"]):
            ok = bool(r.get("ok"))
            rows.append([r["symbol"], r.get("name", ""), fmt(r.get("shares"), 0), fmt(r.get("entry")),
                         fmt(r.get("last")) if ok else "", fmt(r.get("stop")) if ok else "",
                         fmt(r.get("target")) if ok else "", r["action"], "; ".join(r["why"])])
    rows += [[], ["Advisory only: nothing here places, changes or cancels an order. Evidence: project doc "
                  "TFB_Stop_Loss_and_Take_Profit_Review_2026-11-11. exit_plan %s" % __version__]]
    return [(list(r) + [""] * w)[:w] for r in rows]


def mail_bodies(results: List[Dict[str, Any]], picks: List[Dict[str, Any]], info: Dict[str, Any]
                ) -> Tuple[str, str, str]:
    acts = [r for r in results if r["action"] in ("SELL", "TAKE PROFIT", "RAISE STOP", "REVIEW", "CHECK")]
    subject = "TFB Exit Plan %s - %s" % (info["date"], ("%d action%s: " % (len(acts), "" if len(acts) == 1 else "s")
                                                       + ", ".join("%s %s" % (r["symbol"], r["action"].lower())
                                                                   for r in sorted(acts, key=lambda x: ORDER.get(
                                                                       x["action"], 9)))) if acts else "hold all")
    lines = [info["headline"], info["summary"], ""]
    trs = []
    for r in sorted(results, key=lambda x: (ORDER.get(x["action"], 9), x["symbol"])):
        stop = fmt(r.get("stop")) if r.get("ok") or r.get("not_read") else ""
        tgt = fmt(r.get("target")) if r.get("ok") or r.get("not_read") else ""
        last = fmt(r.get("last")) if r.get("ok") else ""
        lines.append("%-8s %-11s last %-9s stop %-9s target %-9s %s" % (r["symbol"], r["action"], last, stop, tgt,
                                                                         "; ".join(r["why"])))
        color = {"SELL": "#b42318", "TAKE PROFIT": "#027a48", "RAISE STOP": "#b54708"}.get(r["action"], "#344054")
        trs.append("<tr><td><b>%s</b></td><td style='color:%s'><b>%s</b></td><td>%s</td><td>%s</td><td>%s</td>"
                   "<td>%s</td></tr>" % (html.escape(r["symbol"]), color, html.escape(r["action"]), last, stop, tgt,
                                         html.escape("; ".join(r["why"]))))
    ptrs = []
    for p in picks:
        lv = p.get("levels") or {}
        if lv.get("ok"):
            lines.append("PICK %-8s entry %s stop %s (-%.1f%%) first target %s" % (
                p["symbol"], fmt(p["entry"]), fmt(lv["stop"]), lv["dist_pct"], fmt(lv["target"])))
            ptrs.append("<tr><td><b>%s</b></td><td>%s</td><td>%s (-%.1f%%)</td><td>%s</td><td>%s</td></tr>" % (
                html.escape(p["symbol"]), fmt(p["entry"]), fmt(lv["stop"]), lv["dist_pct"], fmt(lv["target"]),
                fmt(p.get("stop"))))
    lines += ["", "Advisory only: no order is placed or changed."]
    th = "style='text-align:left;padding:4px 8px;border-bottom:1px solid #d0d5dd'"
    body = ("<div style='font-family:Arial,sans-serif;font-size:14px;color:#101828'><h2 style='margin:0 0 6px'>"
            "Exit Plan - %s</h2><p style='margin:0 0 4px'>%s</p><p style='margin:0 0 12px'>%s</p>"
            "<table style='border-collapse:collapse'><tr><th %s>Symbol</th><th %s>Action</th><th %s>Last</th>"
            "<th %s>Stop</th><th %s>Target</th><th %s>Why</th></tr>%s</table>" % (
                html.escape(info["date"]), html.escape(info["headline"]), html.escape(info["summary"]),
                th, th, th, th, th, th, "".join(trs)))
    if ptrs:
        body += ("<h3 style='margin:16px 0 6px'>Today's plan picks - per-stock levels</h3><table style='border-"
                 "collapse:collapse'><tr><th %s>Symbol</th><th %s>Entry</th><th %s>Stop</th><th %s>First target"
                 "</th><th %s>Plan stop</th></tr>%s</table>" % (th, th, th, th, th, "".join(ptrs)))
    body += "<p style='color:#667085;font-size:12px'>Advisory only: no order is placed or changed. exit_plan %s</p>" \
            "</div>" % __version__
    return subject, "\n".join(lines), body


# ----------------------------------------------------------------------------- #
# IO
# ----------------------------------------------------------------------------- #
def _default_opener(req: urllib.request.Request, timeout: float):  # pragma: no cover - network
    return urllib.request.urlopen(req, timeout=timeout)


def fetch_chart(ysym: str, opener: Callable[..., Any], timeout: float = 20.0) -> Dict[str, Any]:
    """The Yahoo v8 chart payload ({} when no host answers with bars; a 404 is final)."""
    for host in YAHOO_HOSTS:
        req = urllib.request.Request("https://" + host + YAHOO_PATH.format(sym=ysym),
                                     headers={"User-Agent": YAHOO_UA, "Accept": "application/json"})
        try:
            with opener(req, timeout) as resp:
                payload = json.loads(resp.read().decode("utf-8", "replace"))
            if parse_chart(payload):
                return payload
        except Exception as exc:  # noqa: BLE001
            if getattr(exc, "code", None) == 404:
                return {}
        _SLEEP(1.0)
    return {}


def fetch_bars_read(ysym: str, opener: Callable[..., Any], now_ts: Optional[float] = None, timeout: float = 20.0,
                    session_as: Optional[str] = None) -> Tuple[List[Bar], Optional[float], Optional[List[_dt.date]]]:
    """1.16.0: (completed bars, live price, unadjusted_days() of the same answer) - one read of the chart. `session_as` = the
    security's own name (security_key) for the split of the open session: a US share is read by the exchange's calendar however
    the workbook spells it ('QQA.B' was asked of the provider's session times, and with none its session so far was a close)."""
    payload = fetch_chart(ysym, opener, timeout)
    bars = parse_chart(payload)
    done, live = (bars, None) if now_ts is None else split_open_session(payload, bars, now_ts, session_as or ysym)
    return done, live, unadjusted_days(payload)


def fetch_bars(ysym: str, opener: Callable[..., Any], now_ts: Optional[float] = None,
               timeout: float = 20.0) -> Tuple[List[Bar], Optional[float]]:
    """(completed bars, live price) - see split_open_session."""
    payload = fetch_chart(ysym, opener, timeout)
    bars = parse_chart(payload)
    if now_ts is None:
        return bars, None
    return split_open_session(payload, bars, now_ts, ysym)


def live_quote(symbol: str, opener: Optional[Callable[..., Any]] = None) -> Optional[Tuple[float, _dt.datetime]]:
    """(last traded price, its time UTC) from the chart's meta, for the Daily Plan's hourly status; None when absent."""
    payload = fetch_chart(yahoo_symbol(symbol), opener or _default_opener)
    try:
        meta = payload["chart"]["result"][0]["meta"]
        px, ts = float(meta["regularMarketPrice"]), int(meta["regularMarketTime"])
    except (KeyError, IndexError, TypeError, ValueError):
        return None
    if not (math.isfinite(px) and px > 0):
        return None
    return px, _dt.datetime.fromtimestamp(ts, UTC)


# 1.7.1: _News_Items is append-only (the news gate adds up to 200 rows a run at the bottom); the newest rows are
# the ones a page needs. 20,000 rows are about a month at the rate of November 2026 (650 a day) and eleven days
# at the gate's ceiling (200 rows x 9 runs a day).
NEWS_ROWS = 20000
NEWS_COLS = ("Published (UTC)", "Scope", "Event Type", "Direction", "Severity", "Cluster Grade", "Headline",
             "First Seen (Riyadh)")                         # 1.10.0 [NEWS-ASOF]


def read_newest(book, tab: str, names: Sequence[str], rows: int = NEWS_ROWS
                ) -> Tuple[List[List[Any]], Optional[Tuple[int, int]]]:
    """1.7.1: (the named columns of the NEWEST `rows` rows of an append-only tab under their header, (first,
    last) sheet row read). The header is row 1 and column A is filled on every row, as the news gate writes it. A
    range fixed from the top ("A1:M12000") stops seeing new rows the day the tab outgrows it, without an error.
    A missing tab, or one without any of the names, reads as [] / None."""
    try:
        ws = book.worksheet(tab)
    except Exception as e:  # noqa: BLE001
        if type(e).__name__ == "WorksheetNotFound":
            return [], None
        raise
    head = ws.get("A1:P1")                                 # the width the pages always read (16 columns)
    header = [text(c) for c in (head[0] if head else [])]
    have = [n for n in names if n in header]
    if not have:
        return [], None
    last = len(ws.batch_get(["A1:A"])[0])                 # column A = the row's id: its length is the last row
    if last < 2:
        return [list(have)], None
    first = max(2, last - int(rows) + 1)
    letters = [_col(header.index(n) + 1) for n in have]
    cols = ws.batch_get(["%s%d:%s" % (c, first, c) for c in letters])
    height = max((len(c) for c in cols), default=0)
    grid = [list(have)] + [[(c[i][0] if i < len(c) and c[i] else "") for c in cols] for i in range(height)]
    return grid, (first, first + height - 1) if height else None


def read_columns(book, tab: str, names: Sequence[str]) -> List[List[Any]]:
    """Only the named columns of a page (one header read, one batch read)."""
    ws = book.worksheet(tab)
    head = ws.get("A1:EZ8")
    h, col = table_index(head, ("Symbol",))
    if h is None:
        return []
    have = [n for n in names if n in col]
    rel = next((n for n in col if n.startswith("Forecast Reliability")), None)
    if rel and rel not in have:
        have.append(rel)
    ranges = ["%s%d:%s" % (_col(col[n] + 1), h + 1, _col(col[n] + 1)) for n in have]
    cols = ws.batch_get(ranges)
    height = max((len(c) for c in cols), default=0)
    return [[(c[i][0] if i < len(c) and c[i] else "") for c in cols] for i in range(height)]


def _mail(subject: str, text_body: str, html_body: str) -> None:  # pragma: no cover - network
    from scripts.run_daily_brief import _mail_config, send_email  # noqa: PLC0415
    send_email(html_body, text_body, subject, _mail_config())


# ----------------------------------------------------------------------------- #
# 1.17.0 [RECOVERY]: a missing last close as PROVISIONAL evidence (scripts/exit_recovery.py holds the rule)
# ----------------------------------------------------------------------------- #
RECOVERY_TAB = "_Exit_Recovery"
RECOVERY_HEADERS = ["Recorded At", "Recovery Id", "Kind", "Session", "Security", "Position", "Accepted", "Value", "Readings",
                    "Apart bp", "Reasons", "Agreement", "Results", "Rule"]
RECOVERY_WORDS = {2: "two", 3: "three", 4: "four"}
MAX_RECOVERY_ROWS = 5000
RECOVERY_BUDGET_S = 90.0                     # the second readings and their what-ifs together: past it nothing more is asked or run


def _shape(r: Dict[str, Any]) -> Tuple[Any, ...]:
    """What a row of the run comes to, as values (before any wording): what two calculations are compared by."""
    return (r.get("action"), _round(r.get("stop")), _round(r.get("target")), tp1_flag(r), bool(r.get("not_read")),
            tuple(r.get("gap_kinds") or ()), bool(r.get("state_pause")), _round(r.get("state_floor")), r.get("stop_check", ""),
            r.get("bars_to").isoformat() if r.get("bars_to") else "")


def _row_key(r: Dict[str, Any]) -> Tuple[str, str]:
    """A row of the page by its share and its lot: two rows of one share are two rows."""
    return (r["symbol"], text(r.get("lot")))


def _recovery_id(rec: Dict[str, Any]) -> Dict[str, Any]:
    """The record with its id: sixteen hex digits of everything it says, so the same observation is the same record."""
    rec["Recovery Id"] = hashlib.sha256(json.dumps([rec[h] for h in RECOVERY_HEADERS if h not in ("Recorded At", "Recovery Id")],
                                                   sort_keys=True).encode("utf-8")).hexdigest()[:16]
    return rec


def _shape_words(shape: Sequence[Any]) -> Dict[str, Any]:
    return dict(zip(("action", "stop", "target", "tp1", "not_read", "lacks", "state_pause", "state_floor", "stop_check", "bars_to"), shape))


def recovery_readings(k: Dict[str, Any], now: _dt.datetime, results: Sequence[Dict[str, Any]], close_due: Optional[_dt.date],
                      rec_open: Any, rec_book: Any, args: Dict[str, Any],
                      sources: Optional[Dict[str, Callable[..., Any]]],
                      clock: Optional[Callable[[], float]] = None) -> Dict[str, Any]:
    """1.17.0 [RECOVERY]: {"notes": {symbol: one sentence}, "records": [evidence rows], "log": counts} for the rows that lack the
    close of the last closed session (their own, or the market's) - {} when no row does. Nothing of `results` is changed here.
    The close is judged by exit_recovery.accept(); what it would lead to is worked out by replaying THIS run as a what-if
    (run(dry_run, collect=...)) on the answers and sheet reads this pass itself got, with the close put in, once for every
    combination of admissible readings. A what-if that reads anything the pass did not read, or writes, is void. A replay
    with nothing put in must first give this pass's own rows, value for value - or no reading is given at all. The page
    never gets an action word, a stop or a target from here: those stay in the evidence records. The whole of it has
    RECOVERY_BUDGET_S by `clock`: past it no source is asked and no what-if is run (what is missing reads as not read, or
    not completed), and a what-if never waits - its retries have nothing to wait for."""
    from scripts import exit_recovery as xr  # noqa: PLC0415
    from scripts import market_regime as mr  # noqa: PLC0415
    if close_due is None:
        return {}
    rows = [r for r in results if r.get("gap_kinds") and market_of(r["symbol"]) == "us" and set(r["gap_kinds"]) & {"close", "state"}]
    if not rows:
        return {}
    session = close_due
    clock = clock or _CLOCK
    until = clock() + RECOVERY_BUDGET_S
    notes: Dict[Any, str] = {}
    records: List[Dict[str, Any]] = []
    wait = "Awaiting the primary daily bar."
    if not sources or not rec_book.faithful:
        return {"notes": {_row_key(r): "%s \u2014 no second reading of the close of %s was available. %s" % (
            xr.PROVISIONAL, session.isoformat(), wait) for r in rows}, "records": [],
            "log": "%d row(s) lack the close of %s; no second source this run" % (len(rows), session.isoformat())}

    def asked(fn: str, sym: str) -> Any:
        if clock() > until:
            return None
        try:
            return sources[fn](sym)
        except Exception:  # noqa: BLE001 - a source that fails for one security does not interrupt another
            return None

    verdicts: Dict[str, Any] = {}

    def judge(sym: str, kind: str) -> Any:
        if sym not in verdicts:
            ysym = urllib.parse.unquote(yahoo_symbol(sym))
            body = rec_open.body_of(ysym)
            try:
                payload = json.loads(body.decode("utf-8", "replace")) if body else None
            except ValueError:
                payload = None
            readings = []
            if kind == "share":
                quote, _why = xr.primary_quote(payload, "yahoo", now)
                if quote is not None:
                    readings.append(quote)
                acts = xr.actions_record(*(asked("actions", sym) or (None, None)))
            else:
                official, _closes, _why = xr.index_history(asked("index", sym), session, "cboe", ysym, now)
                if official is not None:
                    readings.append(official)
                acts = []
            second, closes2, _why = xr.daily_record(asked("daily", sym), session, "second_source", "eodhd", ysym, "USD", "US", now)
            if second is not None:
                readings.append(second)
            verdicts[sym] = xr.accept(session, ysym, "USD", "US", readings, xr.raw_closes(payload), closes2, acts, kind=kind,
                                      key_of=security_key)
        return verdicts[sym]

    def replay(patches: Dict[str, Any], states: Optional[Dict[str, Any]]) -> Optional[List[Dict[str, Any]]]:
        global _SLEEP
        if clock() > until:
            return None
        bucket: List[Dict[str, Any]] = []
        view, op = rec_book.what_if(), xr.ReplayOpener(rec_open.calls, patches)
        waits = (_SLEEP, mr._SLEEP)
        _QUIET[0] += 1
        _SLEEP = mr._SLEEP = lambda _s: None                 # every answer is already here: a what-if has nothing to wait for
        try:
            code = run(True, False, book=view, now=now, opener=op, capture=args["capture"], market=args["market"],
                       offers=args["offers"], market_closes=args["market_closes"], states=states, collect=bucket)
        except Exception:  # noqa: BLE001 - a what-if that fails is void
            return None
        finally:
            _SLEEP, mr._SLEEP = waits
            _QUIET[0] -= 1
        return bucket if code == 0 and not op.violations and not view.violations else None

    own = [(_row_key(r), _shape(r)) for r in results]
    null = replay({}, args["states"])
    if null is None or [(_row_key(r), _shape(r)) for r in null] != own:
        return {"notes": {}, "records": [], "log": "%d row(s) lack the close of %s; the what-if did not reproduce this run, so no "
                                                 "reading is given" % (len(rows), session.isoformat())}
    need_state = any("state" in r["gap_kinds"] or ("close" in r["gap_kinds"] and k["state_mode"] != "off") for r in rows) and args["states"] is None
    fund = judge("SPY", "share") if need_state else None
    fear = judge("^VIX", "index") if need_state else None
    market_ok = not need_state or (fund.accepted and fear.accepted)

    def states_with(fund_close: Any, fear_close: Any) -> Optional[Dict[str, Any]]:
        op = xr.ReplayOpener(rec_open.calls)
        _sleep, mr._SLEEP = mr._SLEEP, (lambda s: None)
        try:
            spy, vix = mr._bars("SPY", op, now.timestamp()), mr._bars("%5EVIX", op, now.timestamp())
        finally:
            mr._SLEEP = _sleep
        if op.violations or len(spy) < 50:
            return None
        spy2 = list(spy) + ([(session, None, None, None, float(fund_close), 1.0)] if spy[-1][0] < session else [])
        vix2 = list(vix) + ([(session, None, None, None, float(fear_close), 1.0)] if not vix or vix[-1][0] < session else [])   # the close alone: no range is made up
        out = {"ok": True, "by_day": mr.states_by_day(spy2, vix2), "last": spy2[-1][0], "fund_days": [b[0] for b in spy2],
               "vix_days": [b[0] for b in vix2]}
        if isinstance(spy, mr._Bars):
            out["fund_unadjusted"] = spy.unadjusted
        return out

    mine: Dict[str, Any] = {}                                # the rows whose own last bar is the one lacking
    for r in rows:
        if r.get("ok") is not False and r.get("bars_to") and r["bars_to"] < session and us_sessions.us_stock(security_key(r["symbol"])):
            mine[r["symbol"]] = judge(r["symbol"], "share")
    seen: Dict[Any, List[Optional[Tuple[Any, ...]]]] = {_row_key(r): [] for r in rows}
    usable = [r for r in rows if market_ok and (r["symbol"] not in mine or mine[r["symbol"]].accepted)]
    if usable:
        width = max([len(mine[r["symbol"]].readings) for r in usable if r["symbol"] in mine] or [1])
        for i in range(width):
            for a in (fund.readings if need_state else [None]):
                for b in (fear.readings if need_state else [None]):
                    failed: Dict[str, str] = {}
                    patches: Dict[str, Any] = {}
                    for r in usable:
                        v = mine.get(r["symbol"])
                        if v is None:
                            continue
                        pick = v.readings[min(i, len(v.readings) - 1)]

                        def fix(payload: Any, _pick: Any = pick, _sym: str = r["symbol"]) -> Any:
                            new, why = xr.patch_chart(payload, session, session, _pick.close, (_pick.open, _pick.high, _pick.low))
                            if new is None:
                                failed[_sym] = why
                                return payload
                            return new
                        patches[urllib.parse.unquote(yahoo_symbol(r["symbol"]))] = fix
                    states = states_with(a.close, b.close) if need_state else args["states"]
                    got = replay(patches, states) if (states is not None or not need_state) else None
                    by_row = {_row_key(x): _shape(x) for x in got or []}
                    for r in usable:
                        seen[_row_key(r)].append(None if got is None or r["symbol"] in failed else by_row.get(_row_key(r)))
    tally = {"same": 0, "different": 0, "indeterminate": 0, "refused": 0, "more": 0}
    for r in rows:
        sym, v = r["symbol"], mine.get(r["symbol"])
        needed = [x for x in (v, fund, fear) if x is not None]
        refused = [x for x in needed if not x.accepted]
        shapes = seen[_row_key(r)]
        if refused or not shapes:
            word, said = "refused", "no second reading stands for the close of %s." % session.isoformat()
        else:
            apart = max((x.apart_bp for x in needed), default=None)
            n = max(len(x.readings) for x in needed)
            lead = "%s sources agree within %s basis points." % (RECOVERY_WORDS.get(n, str(n)),
                                                               apart.quantize(xr.Decimal("0.1"), rounding="ROUND_UP"))
            if any(x is None for x in shapes):
                word, said = "indeterminate", lead + " The calculation could not be completed for every tested reading."
            elif len(set(shapes)) > 1:
                word, said = "different", lead + " The tested readings do not give one calculation."
            elif shapes[0][4]:
                word, said = "more", lead + " The row lacks more than this close."
            else:
                word, said = "same", lead + " All tested readings give the same calculation."
        tally[word] += 1
        notes[_row_key(r)] = "%s \u2014 %s %s" % (xr.PROVISIONAL, said, wait)
        on: List[str] = []                                 # the readings this row's result stands on, by their ids
        for name, x in (("own", v), ("fund", fund), ("index", fear)):
            if x is not None:
                records.append(_recovery_id({
                    "Kind": "READING " + name, "Session": session.isoformat(), "Security": security_key(sym),
                    "Position": r.get("lot", ""), "Accepted": "yes" if x.accepted else "no",
                    "Value": str(x.value) if x.value is not None else "",
                    "Readings": ", ".join("%s %s=%s" % (y.source, xr.channel(y.vendor), y.close) for y in x.readings),
                    "Apart bp": str(x.apart_bp.quantize(xr.Decimal("0.001"))) if x.apart_bp is not None else "",
                    "Reasons": " | ".join(x.reasons + x.contradictions + x.set_aside), "Agreement": "", "Results": "", "Rule": x.rule}))
                on.append("%s %s" % (name, records[-1]["Recovery Id"]))
        records.append(_recovery_id({
            "Kind": "RESULT", "Session": session.isoformat(), "Security": security_key(sym), "Position": r.get("lot", ""),
            "Accepted": "", "Value": "", "Readings": ", ".join(on), "Apart bp": "", "Reasons": "", "Agreement": word,
            "Results": json.dumps([None if x is None else _shape_words(x) for x in shapes], sort_keys=True), "Rule": xr.RULE}))
    return {"notes": notes, "records": records,
            "log": "%d row(s) lack the close of %s; second readings: %d refused; of the rest, one calculation %d, different %d, "
                   "not completed %d, lacking more %d" % (len(rows), session.isoformat(), tally["refused"], tally["same"],
                                                          tally["different"], tally["indeterminate"], tally["more"])}


def append_recovery(book: Any, records: Sequence[Dict[str, Any]], stamp: str) -> int:
    """The evidence records added under the _Exit_Recovery tab, each once: a record whose Recovery Id (its whole content) is
    already there is not written again, so a repeated or an interrupted run leaves one record of each observation. Rows are
    only ever added; the authoritative ledger is not touched. Returns how many were added."""
    try:
        have = [list(r) for r in _read(book, RECOVERY_TAB, "A1:%s%d" % (_col(len(RECOVERY_HEADERS)), MAX_RECOVERY_ROWS + 1))]
    except Exception as e:  # noqa: BLE001
        if type(e).__name__ != "WorksheetNotFound":
            raise
        have = []
    if have and [text(c) for c in have[0][:len(RECOVERY_HEADERS)]] != RECOVERY_HEADERS:
        raise ValueError("the %s tab stands under another header" % RECOVERY_TAB)
    body = [r for r in have[1:] if any(text(c) for c in r)]
    known = {text(r[1]) for r in body if len(r) > 1}
    new = []
    for rec in records:
        if rec["Recovery Id"] not in known:
            known.add(rec["Recovery Id"])
            new.append([stamp] + [rec.get(h, "") for h in RECOVERY_HEADERS[1:]])
    if new:
        grid = [list(RECOVERY_HEADERS)] + ([(list(r) + [""] * len(RECOVERY_HEADERS))[:len(RECOVERY_HEADERS)] for r in body] + new)[-MAX_RECOVERY_ROWS:]
        write_grid(book, RECOVERY_TAB, grid, len(RECOVERY_HEADERS), 200)
    return len(new)


CALC_FIELDS = ("action", "stop", "target", "tp1", "state_pause", "state_floor")     # what a calculation comes to, without the broker's side


def compare_recovery(book: Any, results: Sequence[Dict[str, Any]], stamp: str) -> int:
    """1.17.0 [RECOVERY]: the primary's whole bar is back - what this run calculated on it, against what each recovered reading
    would have led to. For every row calculated whole whose close has RESULT records in the evidence tab and no comparison
    yet: one COMPARED record with the primary's close, its distance from the recovered value, and `same` or `different`
    with the fields that differ - also when the two closes are within the limit, since a close inside the limit can still
    move a stop, a target or the state. Rows are only added. Returns how many."""
    from scripts import exit_recovery as xr  # noqa: PLC0415
    try:
        have = [list(r) for r in _read(book, RECOVERY_TAB, "A1:%s%d" % (_col(len(RECOVERY_HEADERS)), MAX_RECOVERY_ROWS + 1))]
    except Exception as e:  # noqa: BLE001
        if type(e).__name__ != "WorksheetNotFound":
            raise
        return 0
    if not have or [text(c) for c in have[0][:len(RECOVERY_HEADERS)]] != RECOVERY_HEADERS:
        return 0
    recs = [dict(zip(RECOVERY_HEADERS, (list(r) + [""] * len(RECOVERY_HEADERS))[:len(RECOVERY_HEADERS)])) for r in have[1:]]
    by_id = {text(d["Recovery Id"]): d for d in recs}
    done = {text(d["Readings"]) for d in recs if text(d["Kind"]) == "COMPARED"}
    new: List[Dict[str, Any]] = []
    for r in results:
        if not r.get("ok") or r.get("not_read") or not r.get("bars_to"):
            continue
        mine = {key: value for key, value in _shape_words(_shape(r)).items() if key in CALC_FIELDS}
        for d in recs:
            if (text(d["Kind"]) != "RESULT" or text(d["Security"]) != security_key(r["symbol"]) or text(d["Position"]) != text(r.get("lot"))
                    or text(d["Session"]) != r["bars_to"].isoformat() or "result " + text(d["Recovery Id"]) in done):
                continue
            try:
                tried = json.loads(text(d["Results"]) or "[]")
            except ValueError:
                tried = []
            differs = []
            for i, cand in enumerate(tried, 1):
                if cand is None:
                    differs.append("reading %d was not completed" % i)
                    continue
                off = [key for key in CALC_FIELDS if cand.get(key) != mine[key]]
                if off:
                    differs.append("reading %d differs on %s" % (i, ", ".join(off)))
            own = next((by_id[x.split(" ", 1)[1]] for x in text(d["Readings"]).split(", ") if x.startswith("own ") and x.split(" ", 1)[1] in by_id), None)
            was, now_ = xr.dec(text(own["Value"])) if own else None, xr.dec(r.get("raw_last") if r.get("raw_last") is not None else r.get("last"))
            new.append(_recovery_id({
                "Kind": "COMPARED", "Session": text(d["Session"]), "Security": text(d["Security"]), "Position": r.get("lot", ""),
                "Accepted": "", "Value": str(now_) if now_ is not None else "", "Readings": "result " + text(d["Recovery Id"]),
                "Apart bp": str(xr.apart_bp(was, now_, was).quantize(xr.Decimal("0.001"))) if was is not None and now_ is not None else "",
                "Reasons": " | ".join(differs), "Agreement": "different" if differs or not tried else "same",
                "Results": json.dumps(mine, sort_keys=True), "Rule": xr.RULE}))
    return append_recovery(book, new, stamp) if new else 0


def recovery_sources(opener: Optional[Callable[..., Any]] = None, timeout: float = 10.0) -> Optional[Dict[str, Callable[..., Any]]]:
    """The live second readings: a vendor's end-of-day record and corporate actions (its key is read from the environment by
    name; None - no second source - without it) and the index provider's own daily file. Each answers the decoded body or
    None; no address, key or body is ever printed."""
    key = _env("EODHD_API_KEY") or _env("EODHD_API_TOKEN")
    if not key:
        return None
    base = (_env("EODHD_BASE_URL") or "https://eodhd.com/api").rstrip("/")
    opener = opener or _default_opener

    def code(sym: str) -> str:
        name = security_key(sym)
        return "VIX.INDX" if name == "^VIX" else name + ".US"

    def get(url: str, as_json: bool = True) -> Any:
        req = urllib.request.Request(url, headers={"User-Agent": YAHOO_UA, "Accept": "application/json" if as_json else "text/csv"})
        with opener(req, timeout) as resp:
            body = resp.read().decode("utf-8", "replace")
        return json.loads(body) if as_json else body

    def since() -> str:
        return (_dt.datetime.now(UTC).date() - _dt.timedelta(days=60)).isoformat()

    return {
        "daily": lambda sym: get("%s/eod/%s?from=%s&period=d&fmt=json&api_token=%s" % (base, urllib.parse.quote(code(sym)), since(), key)),
        "actions": lambda sym: (get("%s/div/%s?from=%s&fmt=json&api_token=%s" % (base, urllib.parse.quote(code(sym)), since(), key)),
                                get("%s/splits/%s?from=%s&fmt=json&api_token=%s" % (base, urllib.parse.quote(code(sym)), since(), key))),
        "index": lambda sym: get("https://cdn.cboe.com/api/global/us_indices/daily_prices/VIX_History.csv", as_json=False)
        if security_key(sym) == "^VIX" else None,
    }


def run(dry_run: bool, send: bool, book=None, now: Optional[_dt.datetime] = None,
        opener: Optional[Callable[..., Any]] = None, mailer: Optional[Callable[[str, str, str], None]] = None,
        capture: Optional[Dict[str, Any]] = None, market: Optional[Dict[str, Dict[str, Any]]] = None,
        offers: Optional[Sequence[Dict[str, Any]]] = None,
        market_closes: Optional[Dict[str, Sequence[Tuple[_dt.date, float]]]] = None,
        states: Optional[Dict[str, Any]] = None, collect: Optional[List[Dict[str, Any]]] = None,
        sources: Optional[Dict[str, Callable[..., Any]]] = None) -> int:
    """`capture` (1.3.2): a parsed IBKR capture; left out, the live run (no `book` given) reads the newest one.
    `market` (1.6.0): the market labels ({market id: {"label", "day", "text"}}); left out, they are read live.
    `offers` (1.7.0): the parsed offers registry; left out, the live run reads config/corporate_offers.json.
    `market_closes` (1.7.0): {market id: [(day, close)]} for the stop judgment; left out, each market a holding
    belongs to is read live - unless `market` was given (a caller that supplies the labels supplies the closes).
    `collect` (1.17.0 [RECOVERY]): a what-if - the rows are put into this list after the holdings are calculated, and the
    run ends there: nothing is printed, written or sent. `sources` (1.17.0): the second readings of a missing close
    ({"daily", "actions", "index"}: functions of a symbol); left out, only the live run reads them."""
    k = knobs()
    own_book = book is None
    write = mode() == "on" and not dry_run
    now = now or _dt.datetime.now(UTC)
    today = now.astimezone(RIYADH).date()
    stamp = riyadh_str(now)
    opener = opener or _default_opener
    rec_open = rec_book = None                                    # 1.17.0 [RECOVERY]: what this pass reads, kept for a what-if
    if collect is None and k["recovery"] != "off" and k["evidence"] != "off":
        from scripts import exit_recovery as _xr  # noqa: PLC0415 - stdlib only
        rec_open = _xr.RecordingOpener(opener)
        opener = rec_open
    if book is None:
        from scripts.run_calendar_sync import _open_book  # noqa: PLC0415
        try:
            from scripts import sheets_quota  # noqa: PLC0415
            book = sheets_quota.call(_open_book, _SLEEP, _out, "opening the workbook")   # 1.6.3
        except Exception as e:  # noqa: BLE001
            _out("ERROR: cannot open workbook: %s%s" % (type(e).__name__, _status_of(e)))
            return 2
    if rec_open is not None:
        rec_book = _xr.RecordingBook(book)
        book = rec_book
    for attempt in range(1, READ_ATTEMPTS + 1):
        try:
            # 1.16.0 [EVIDENCE]: every row of the table, as the Daily Plan reads it - a lot under row 600 was no lot (1.15.0, and off)
            lots = read_lots(_read(book, "_Portfolio_CostBasis", "A1:Z600" if k["evidence"] == "off" else "A1:Z"))
            grids = []
            for tab in ("My_Portfolio", "Global_Markets", "Market_Leaders"):
                try:
                    grids.append(read_columns(book, tab, INFO_COLS))
                except Exception as e:  # noqa: BLE001
                    if type(e).__name__ != "WorksheetNotFound":
                        raise
            cal = read_calendar(_read(book, "Calendar_Events", "A1:J4000"), _read(book, "Dividend_Events", "A1:J4000"),
                                today)
            taxes = read_dividend_tax(_read(book, "_Dividend_Log", "A1:J3000")) if k["div_net"] else {}   # 1.4.0
            news_grid, news_span = read_newest(book, "_News_Items", NEWS_COLS)        # 1.7.1: the newest rows
            news = read_news(news_grid, now, k["news_days"], k["news_asof"])             # 1.10.0 [NEWS-ASOF]
            stops, broker_note = read_broker_stops(_read(book, "_IBKR_Account", "A1:B40"),
                                                   _read(book, "_IBKR_Orders", "A1:I200"), now,
                                                   same_capture=k["tab_orders"] != "legacy")       # 1.14.2
            plan_grid = _read(book, "_Daily_Plan", "A1:AB2001")
            picks = read_plan_picks(plan_grid, today)
            ledger_grid = _read(book, LEDGER_TAB, "A1:%s%d" % (_col(len(LEDGER_HEADERS)), MAX_LEDGER_ROWS + 1))
            ledger = parse_ledger(ledger_grid)
            break
        except Exception as e:  # noqa: BLE001
            if type(e).__name__ == "WorksheetNotFound" or attempt == READ_ATTEMPTS or collect is not None:   # 1.17.0: a what-if does not try again
                _out("ERROR: cannot read the workbook: %s; nothing written" % type(e).__name__)
                return 2
            from scripts.sheets_quota import wait_for  # noqa: PLC0415
            wait = wait_for(e, attempt) or READ_RETRY_S             # 1.3.1: a quota answer waits into a new minute
            _out("read failed (%s) - attempt %d of %d, retrying in %d s" % (type(e).__name__, attempt,
                                                                          READ_ATTEMPTS, wait))
            _SLEEP(wait)
    if ledger_unreadable(ledger_grid) and k["evidence"] != "off":     # 1.16.0: before anything is calculated on a history that was not read
        _out("ERROR: the %s tab holds rows under a header this module does not know: its record cannot be read and would be "
             "overwritten; nothing calculated, nothing written - restore the header row" % LEDGER_TAB)
        return 2
    if news_span:                                                 # 1.7.1: row numbers only - no name, no headline
        _out("news: rows %d-%d of _News_Items read (the newest %d)" % (news_span[0], news_span[1],
                                                                      news_span[1] - news_span[0] + 1))
        later = sum(int(v.get("future", 0)) for v in news.values())
        if later:                                                 # 1.10.0 [NEWS-ASOF]: a count, no name
            _out("news: %d item(s) dated after this run left out" % later)
    if capture is None and own_book:                              # 1.3.2: the broker's own working stops
        from scripts import ibkr_capture  # noqa: PLC0415
        capture = ibkr_capture.latest(now, out=_out)
    from_capture = capture_stops(capture, now, k["ibkr_max_h"])
    if from_capture is not None:
        stops, broker_note = from_capture
    elif capture:
        _out("IBKR capture not used for stops (%s); the workbook's broker tabs decide" % (
            capture.get("reason") or "older than %.0f h" % k["ibkr_max_h"]))
    # 1.13.0 [STOP-CHECK]: the working orders as the capture gave them - the same capture, under the same age limit
    evidence = (broker_evidence(capture, now, k["ibkr_max_h"], k.get("ibkr_session_max_h"))    # 1.14.0: in session
                if k["stop_check"] == "on" else None)
    info_map = read_info(grids)
    prov: Dict[str, Dict[str, Any]] = {}                                           # 1.9.0 [CAPTURE-LOTS]
    cl_stats = {"found": 0, "no_entry": 0, "not_share": 0}
    if k["capture_lots"] != "off" and from_capture is not None:
        prov, cl_stats = capture_lots(capture, lots, read_plan_buys(plan_grid, today, k["capture_lot_days"]), today,
                                      list(info_map))
    shadow: List[Dict[str, Any]] = []                # observe: the provisional rows, kept out of HOLDINGS
    labels: Dict[str, Dict[str, Any]] = {}
    if k["market_turn"] != "off":                                                  # 1.6.0 [MARKET-TURN]
        labels = market if market is not None else read_market(now, opener)
    close_due = last_close_due(now)                                                # 1.16.0 [EVIDENCE]
    state_gap = ""
    sread: Dict[str, Any] = {}
    st_by: Dict[_dt.date, Dict[str, Any]] = {}                                     # 1.12.0 [STATE]
    if k["state_mode"] != "off":
        sread = states if states is not None else read_states(now, opener)
        st_by = (sread.get("by_day") or {}) if sread.get("ok") else {}
        if st_by:
            _out("US market state: %s on %s - state rule %s" % (_state_words(st_by[max(st_by)]),
                                                                max(st_by).isoformat(), k["state_mode"]))
        else:
            _out("US market states not read (%s): the state rule changes nothing this run" % (
                sread.get("why") or "no read"))
        if k["state_mode"] == "enforce" and k["evidence"] != "off":                # 1.16.0 [EVIDENCE]: a rule in force needs its state
            if not st_by:
                state_gap = "not read"
            elif close_due is not None and max(st_by) < close_due:
                state_gap = "read to %s, the session of %s has closed" % (max(st_by).isoformat(), close_due.isoformat())
            else:                                                                  # dated today, and on what does it stand
                state_gap = state_inputs_gap(sread, st_by, max(st_by))             # the state the rows are given: the last one read
            if state_gap:
                _out("evidence (1.16.0, %s): the US market's state does not stand for this run - %s" % (k["evidence"], state_gap))
    st_days = sorted(st_by)

    from core import corporate_offers as _co  # noqa: PLC0415 - stdlib only
    if not k["offers"]:                                                            # 1.7.0 [OFFER]
        offers = []
    elif offers is None:
        offers = _co.load() if own_book else []          # as with `capture`: only the live run reads the registry
    live_closes = market_closes is None and market is None                         # 1.7.0 [STOP-JUDGMENT]
    closes_cache: Dict[str, Sequence[Tuple[_dt.date, float]]] = dict(market_closes or {})

    def closes_of(mid: str) -> Sequence[Tuple[_dt.date, float]]:
        if mid and mid not in closes_cache:
            if not live_closes:
                closes_cache[mid] = []
            elif mid.startswith("fund:"):                                              # 1.11.0: a sector fund
                closes_cache[mid] = read_fund_closes(mid[5:], now, opener)
            else:
                closes_cache[mid] = read_market_closes(mid, now, opener)
        return closes_cache.get(mid) or []
    bars_cache: Dict[str, Tuple[List[Bar], Optional[float]]] = {}
    now_ts = now.timestamp()

    adj_unread: Dict[str, Optional[List[_dt.date]]] = {}                           # 1.16.0 [EVIDENCE]: the bars whose adjustment was not read

    def fetched(sym: str) -> Tuple[List[Bar], Optional[float]]:
        if sym not in bars_cache and k["evidence"] == "off":
            bars_cache[sym] = fetch_bars(yahoo_symbol(sym), opener, now_ts)
        elif sym not in bars_cache:
            done, live, adj_unread[sym] = fetch_bars_read(yahoo_symbol(sym), opener, now_ts,
                                                          session_as=security_key(sym) if market_of(sym) == "us" else None)
            bars_cache[sym] = (done, live)
        return bars_cache[sym]

    def bars_for(sym: str) -> List[Bar]:
        return fetched(sym)[0]

    read_to: Dict[str, _dt.date] = {}                                              # 1.16.0 [EVIDENCE]: the last close recorded for each security
    for d in ledger:
        seen, name = parse_date(d.get("Bars To")), security_key(d["Symbol"])
        if seen is not None and seen > read_to.get(name, _dt.date.min):
            read_to[name] = seen
    # 1.16.0 [EVIDENCE]: one security under two symbols of the workbook - two rows, two records, one position at the broker
    twice: Dict[str, List[str]] = {}
    for other in list(lots) + list(prov):
        twice.setdefault(security_key(other), []).append(text(other).upper())
    seen_ev = evidence if evidence is not None else (broker_evidence(capture, now, k["ibkr_max_h"], k.get("ibkr_session_max_h"))
                                                     if k["evidence"] != "off" else None)
    results: List[Dict[str, Any]] = []
    for sym, lot in sorted(lots.items()) + sorted(prov.items()):
        inf = dict(info_map.get(sym) or {})
        is_prov = bool(lot.get("provisional"))                                         # 1.9.0 [CAPTURE-LOTS]
        sink = shadow if is_prov and k["capture_lots"] != "on" else results
        if any(c in inf.get("asset", "").lower() for c in NO_STOP_CLASSES):
            sink.append({"symbol": sym, "name": inf.get("name") or lot["name"], "shares": lot["shares"],
                         "entry": lot["entry"], "ok": False, "action": "NO RULE", "provisional": is_prov,
                         "why": ([lot["note"]] if is_prov else []) + [
                             "%s: no stop rule for fixed income" % inf["asset"]]})
            continue
        if is_prov and not lot.get("entry"):               # no average price and no plan entry: nothing to set
            res = {"symbol": sym, "name": inf.get("name") or "", "shares": lot["shares"], "entry": None,
                   "ok": False, "action": "CHECK", "provisional": True, "why": [lot["note"]]}
            if k["evidence"] != "off":                     # 1.16.0 [EVIDENCE]: said as what it is, and its cover at the broker with it
                no_action(res, [("price", "the entry price of this position, which neither the broker's capture nor the Daily Plan gives")],
                          k["evidence"])
                if res.get("not_read"):
                    res["why"].append(lot["note"])
                    word, said = stop_check(lot.get("broker_symbol") or sym, res, evidence, k) if k["stop_check"] == "on" else ("", "")
                    res["stop_check"] = word if word in LEVEL_FREE else ""
                    if res["stop_check"]:
                        res["why"].append("stop check %s: %s" % (word, said))
            sink.append(res)
            continue
        inf["news_neg"] = (news.get(sym) or {}).get("n", 0)
        inf["earn_days"] = (cal.get(sym) or {}).get("earn_days")
        # 1.9.0: a provisional lot is listed under the workbook's spelling; the broker's stops under the broker's
        bstop = stops.get(sym) if sym in stops else stops.get(lot.get("broker_symbol") or sym)
        inf["broker_stop"] = bstop
        inf["broker_stop_floor"] = bstop if from_capture is not None else None            # 1.5.0: capture only
        if is_prov:
            inf["no_buy_date"] = True                      # the close rules wait, whatever the last bar's date
        inf["live"] = fetched(sym)[1]
        if st_days and market_of(sym) == "us":                                         # 1.12.0 [STATE]
            inf["state_now"] = st_by[st_days[-1]]
            inf["state_entry"] = state_before(st_by, lot.get("date"))
        if offers:                                                                     # 1.7.0 [OFFER]
            inf["offer"] = _co.standing(offers, sym, today)
        sym_bars = bars_for(sym)
        if taxes.get(sym):                                                             # 1.4.0 [DIV-NET]
            sym_bars, inf["div_tax_pct"] = net_of_tax(sym_bars, taxes[sym], lot["date"])
        # 1.9.0: a provisional lot has no history - it is never in the ledger
        snap = k.get("basis_snap", "on") == "on" and bool(sym_bars)                    # 1.14.1 [BASIS-EXACT]
        prev = {} if is_prov else prior_row(ledger, lot_key(sym, lot), today, sym_bars[-1][0] if sym_bars else None,
                                            factor_at(sym_bars, lot["date"]) if snap else None)
        c_key, c_prev = ("", {}) if is_prov or prev or k["lot_carry"] == "off" else carried_row(
            ledger, sym, lot_key(sym, lot), today, sym_bars[-1][0] if sym_bars else None,
            lot.get("dates"),                                                          # 1.10.0 [LOT-CARRY]
            (lambda day, _b=sym_bars: factor_at(_b, day)) if snap else None)
        if c_prev:
            c_prev = rebase_carried(c_prev, sym_bars, _key_day(c_key), lot["date"])
        if c_prev and k["lot_carry"] == "on":
            prev = c_prev
        res = exit_levels(sym, lot["entry"], lot["date"], sym_bars, inf, prev, k, today)
        if res.get("atr_note") and res.get("ok"):                                     # 1.10.0
            res["why"].append(res["atr_note"])
        if c_prev and res.get("ok"):
            norm = num(c_prev.get("StopNorm"))                 # the old stop on today's bars (rebased above)
            carried = norm * factor_at(sym_bars, lot["date"]) if norm is not None else num(c_prev.get("Stop"))
            if k["lot_carry"] == "on":
                res["why"].append("the position's earlier lot record (key %s) is carried: shares were bought or sold "
                                  "since" % c_key)
            elif carried is not None and res.get("stop") is not None and carried > res["stop"] * 1.0005:
                res["why"].append("[observe] the position's earlier lot record carries the stop %s (key %s): this lot's "
                                  "key starts at %s - carrying it would keep %s" % (
                                      fmt(carried), c_key, fmt(res["stop"]), fmt(carried)))
        res.update({"name": inf.get("name") or lot["name"], "shares": lot["shares"], "lot": lot_key(sym, lot),
                    "broker_stop": bstop, "prev": prev,
                    "basis_exact": bool(prev.get("BasisExact"))})                      # 1.14.1 [BASIS-EXACT]
        if labels:                                                                     # 1.6.0 [MARKET-TURN]
            apply_market_turn(res, market_turn(sym, inf.get("asset", ""), labels, k), k)
        if res.get("offer_held"):                                                      # 1.7.0 [OFFER]
            res["judgment"] = "offer:manual"
        elif k["stop_judgment"] != "off" and res.get("ok") and not any(
                tok in inf.get("asset", "").lower() for tok in MARKET_TURN_EXEMPT):     # 1.7.0 [STOP-JUDGMENT]
            mid = market_of(sym)
            sj = stop_judgment(sym_bars, closes_of(mid), res, k, market_reading_name(mid)) if mid else None
            sf = sector_fund(sym, inf.get("sector"), inf.get("industry")) if (
                sj and sj["cause"] != "no_fall" and k["sj_sector"] != "off") else None    # 1.11.0 [SJ-SECTOR]
            if sf:
                sj = stop_judgment(sym_bars, closes_of(mid), res, k, market_reading_name(mid),
                                   sector=(sf[0], sf[1], closes_of("fund:" + sf[0]))) or sj
            if sj:
                res["judgment"], res["sj"] = sj["code"], sj
                if sj["show"]:
                    res["why"].append(sj["text"])
        if offers and not inf.get("offer"):                                            # 1.7.0: a passed last day
            gone = _co.lapsed(offers, sym, today)
            if gone:
                res["why"].append("the cash offer at %s on it had its last day on %s: record its outcome in "
                                  "config/corporate_offers.json; the price rule is in force" % (
                                      fmt(gone["price"]), gone["expires"].isoformat()))
        if (news.get(sym) or {}).get("headline"):
            res["why"].append("latest negative item: %s" % news[sym]["headline"])
        if (news.get(sym) or {}).get("ignored"):                                       # 1.3.0 [NEWS-NOISE]
            res["why"].append("%d news item(s) ignored: law-firm notice or unconfirmed" % news[sym]["ignored"])
        if (news.get(sym) or {}).get("future"):                                        # 1.10.0 [NEWS-ASOF]
            res["why"].append("%d news item(s) dated after this run left out" % news[sym]["future"])
        if lot.get("lots", 1) > 1:                                                     # 1.3.0: the merged basis, stated
            res["why"].append("entry is the weighted price of %d buys; days are counted from the latest buy"
                              % lot["lots"])
        note = dividend_note(sym, lot["shares"], res.get("last"), cal.get(sym) or {}, k)   # 1.2.0 [DIV-TAX]
        if note:
            res["why"].append(note)
        if k["evidence"] != "off":                                                     # 1.16.0 [EVIDENCE]: before the broker's orders are read against the stop
            us, name = market_of(sym) == "us", security_key(sym)
            seen_to = None if is_prov else read_to.get(name)
            listed = us and us_sessions.us_stock(name)                                 # read by the exchange's calendar
            bought = None if is_prov else lot.get("dates") or [lot["date"]]            # the purchases of the lots held now: where the position begins
            lost = unrecorded_take_profit(ledger, sym, bought)
            holes: List[_dt.date] = []
            found: List[Tuple[str, str]] = []
            if sym_bars:
                # every session its levels read, from before the purchase to the last bar - on whichever day the answer begins, and
                # however far back that lies: what the request cannot return is not established. The purchase is the lot's own
                # and, where the position's earlier record is read, the one that record was written for (its factor rebases it).
                first = [d for d in (lot.get("date"), _key_day(c_key) if c_prev else None) if d is not None]
                since = min(first + [sym_bars[-1][0]]) - _dt.timedelta(days=CONTINUITY_DAYS)
                if listed:
                    holes = missing_sessions([b[0] for b in sym_bars], since, sym_bars[-1][0])
                plain = adj_unread.get(sym, [])            # None: the answer carries no adjusted close at all
                if plain is None:
                    found.append(("basis", "the dividend adjustment of its daily bars: the answer carries no adjusted close at all"))
                unread = [d for d in plain or [] if since <= d <= sym_bars[-1][0]]
                if unread:
                    found.append(("basis", "the dividend adjustment of the session of %s: the daily bars carry no adjusted close for it, "
                                           "so its prices and the basis of a lot bought then are not known" % _days_words(unread)))
            if res.get("ok"):
                there, bkey = None, _plain_key(lot.get("broker_symbol") or sym)          # the shares a usable capture shows at IBKR
                if seen_ev and seen_ev.get("ok"):
                    there = (seen_ev.get("positions") or {}).get(bkey, 0.0 if bkey in (seen_ev.get("closed") or ()) else None)
                found.append(("issued", issued_on_close(ledger, sym, res.get("bars_to"), lot.get("shares"), there)))
            if len(twice.get(name, ())) > 1:
                found.append(("name", "which of the workbook's rows is this position: it holds the security under the symbols %s, and "
                                      "one position is written under one symbol. Until it is, neither row is calculated on" % (
                                          " and ".join(sorted(twice[name])))))
            if res.get("ok") and res.get("action") == "TAKE PROFIT":
                found.append(("issued", issued_before(ledger, sym, res.get("bars_to"), bought)))
            # the position's own rows (an earlier position's are not its record), and the spellings they stand under
            written = {text(d["Symbol"]).upper() for d in position_rows(ledger, sym, bought) if d is not None}
            if written and not is_prov and sym.upper() not in written:
                found.append(("name", "the record of this position: the ledger holds it under the symbol %s and the workbook now writes "
                                      "%s, so its stop of record and what was issued on it are not read. Write the symbol as the ledger "
                                      "has it" % (" and ".join(sorted(written)), sym.upper())))
            lacks = evidence_gaps(res, close_due if listed else None, seen_to, state_gap if us else "",
                                  entry_state_gap(lot.get("date"), st_by, k, sread.get("vix_days"), sread.get("fund_days"), sread.get("fund_unadjusted", ...))
                                  if us and st_by else "", lost, holes, found)
            if lacks:
                # the stop of record as the ledger last verified it: the highest it holds, on the basis of its last row. Nothing
                # of today's bars rebases it - a factor of a run that lacked something is not one to rebase by
                asis: Dict[str, Any] = {}
                if not is_prov:
                    to = sym_bars[-1][0] if sym_bars else None
                    asis = prior_row(ledger, lot_key(sym, lot), today, to)             # each row on its own stored basis
                    if not asis and k["lot_carry"] == "on":                           # the position's earlier record, as it was written
                        asis = carried_row(ledger, sym, lot_key(sym, lot), today, to, lot.get("dates"))[1]
                res["record_stop"] = record_stop(asis, None, None)
                no_action(res, lacks, k["evidence"])
                if res.get("not_read"):                    # 1.17.0 [RECOVERY]: which things were lacking, as kinds
                    res["gap_kinds"] = [kind for kind, _w in lacks]
        if k["stop_check"] == "on":                                                    # 1.13.0 [STOP-CHECK]
            word, said = stop_check(lot.get("broker_symbol") or sym, res, evidence, k,
                                    bstop if from_capture is None else None)
            if res.get("not_read") and word not in LEVEL_FREE:   # 1.16.0: no working stop is judged beside a level this run did not calculate
                word, said = "", ""
            res["stop_check"] = word
            if word and word != "ALIGNED":             # the sentence carries both levels: the 1.0.0 note gives way
                res["why"] = [w for w in res["why"] if not (w.startswith("broker stop ")
                                                              and " is under the plan's " in w)]
                res["why"].append("stop check %s: %s" % (word, said))
            elif word == "ALIGNED" and res.get("state_pause") and res.get("state_floor") is not None:
                # 1.13.2: the word sets the stop beside the floor on this row, so the note does too
                res["why"] = [held_stop_note(res) if (w.startswith("broker stop ") and " is under the plan's " in w)
                              else w for w in res["why"]]
        if is_prov:                                        # last, so the row's Why always opens with PROVISIONAL
            provisional_reading(res, lot)
        sink.append(res)
    if collect is not None:                                # 1.17.0 [RECOVERY]: a what-if ends here, with its rows and nothing else
        collect.extend(results)
        return 0
    recovered: Dict[str, Any] = {}
    if rec_open is not None and rec_book is not None:
        try:
            recovered = recovery_readings(k, now, results, close_due, rec_open, rec_book,
                                          {"capture": capture, "market": market, "offers": offers, "market_closes": market_closes,
                                           "states": states}, sources if sources is not None else (recovery_sources() if own_book else None))
        except Exception as e:  # noqa: BLE001 - evidence beside the page: its fault changes nothing of the run
            _out("recovery (1.17.0, %s): not worked out this run (%s)" % (k["recovery"], type(e).__name__))
        if recovered:
            _out("recovery (1.17.0, %s): %s" % (k["recovery"], recovered["log"]))
            if k["recovery"] == "on":
                for r in results:
                    if _row_key(r) in recovered["notes"]:
                        r["why"].append(recovered["notes"][_row_key(r)])
    for p in picks:
        p_wide = (k["state_mode"] == "enforce" and bool(st_days) and market_of(p["symbol"]) == "us"
                  and _state_wide(st_by[st_days[-1]]))                                # 1.12.0 [STATE]
        p["levels"] = (pick_levels(p["symbol"], p["entry"] or 0.0, bars_for(p["symbol"]), k, p_wide)
                       if p.get("entry") else {})
    counts: Dict[str, int] = {}
    for r in results:
        counts[r["action"]] = counts.get(r["action"], 0) + 1
    bars_to = max((r["bars_to"] for r in results if r.get("bars_to")), default=None)
    info = {"date": today.isoformat(),
            "headline": "As of %s Riyadh · daily bars to %s · %s" % (
                stamp, bars_to.isoformat() if bars_to else "n/a", broker_note),
            "summary": "Today: " + (" · ".join("%s %d" % (a, counts[a]) for a in sorted(counts, key=lambda x: ORDER.get(
                x, 9))) or "no holdings")}
    gaps = sum(1 for r in results if r.get("evidence_gap"))                            # 1.16.0 [EVIDENCE]
    if gaps:
        info["summary"] += " · NOT READ: %d holding%s%s" % (gaps, "" if gaps == 1 else "s", " (observe)" if k["evidence"] != "on" else "")
    if k["evidence"] != "off":
        _out("evidence (1.16.0, %s): %d of %d holding(s) lacked what the calculation needs" % (k["evidence"], gaps, len(results)))
    turned = sum(1 for r in results if r.get("market_turned"))
    if turned and k["market_turn"] == "observe":                                       # 1.6.0 [MARKET-TURN]
        info["summary"] += " · market not calm: %d holding%s (observe)" % (turned, "" if turned == 1 else "s")
    n_offer = sum(1 for r in results if r.get("offer_held"))                           # 1.7.0 [OFFER]
    if n_offer:
        info["summary"] += " · under a cash offer, manual sale: %d" % n_offer
    waits = sum(1 for r in results if (r.get("sj") or {}).get("verdict") == "wait")    # 1.7.0 [STOP-JUDGMENT]
    if waits:
        info["summary"] += " · stop judgment: %d would wait (a note under test)" % waits
    listed = [r for r in results if r.get("provisional")]                              # 1.9.0 [CAPTURE-LOTS]
    if listed:
        info["summary"] += " · at the broker, not yet in the ledger: %d (provisional row%s)" % (
            len(listed), "" if len(listed) == 1 else "s")
    elif shadow:
        info["summary"] += " · at the broker, not yet in the ledger: %d (observe: listed under the plan picks)" % (
            len(shadow))
    elif k["capture_lots"] != "off" and from_capture is None:
        info["summary"] += " · the broker's positions were not read: a buy the ledger lacks cannot be listed"
    if k["stop_check"] == "on":                                                        # 1.13.0 [STOP-CHECK]
        tally = stop_check_counts(results)
        if tally:
            info["summary"] += " · stop check: %s" % tally
        held_back = sum(1 for r in results if r.get("not_read"))                        # 1.17.0: a level that is not given is not compared
        _out("stop check (1.13.0, on): %s%s" % (tally or (
            "no stop-level comparison available (%d holding(s) not read)" % held_back if held_back else "no holding with a stop"), (
            "" if (evidence or {}).get("ok") else " - %s" % ((evidence or {}).get("why") or "no capture"))))
    detail = log_detail()                                                              # 1.6.1 [LOG-PRIVACY]
    for i, r in enumerate(results, 1):
        if detail:
            _out("%-9s %-11s last %s stop %s (was %s) target %s | %s" % (
                r["symbol"], r["action"], fmt(r.get("last")), fmt(r.get("stop")), fmt(r.get("prev_stop")),
                fmt(r.get("target")), "; ".join(r["why"])))
        else:
            _out("holding %d of %d: %s%s%s%s" % (i, len(results), r["action"],
                                                 " (market not calm)" if r.get("market_turned") else "",
                                                 " (cash offer)" if r.get("offer_held") else "",
                                                 " (provisional)" if r.get("provisional") else ""))
    for i, p in enumerate(picks, 1):
        lv = p.get("levels") or {}
        if detail:
            _out("PICK %-8s entry %s plan stop %s per-stock stop %s target %s" % (
                p["symbol"], fmt(p.get("entry")), fmt(p.get("stop")), fmt(lv.get("stop")), fmt(lv.get("target"))))
        else:
            _out("plan pick %d of %d: levels %s" % (i, len(picks), "computed" if lv.get("ok") else "not computed"))
    if k["capture_lots"] != "off":                                                    # 1.9.0: counts only
        seen = listed or shadow
        _out("capture lots (1.9.0, %s): %s" % (k["capture_lots"], (
            "%d share position(s) at the broker and not in the ledger - %d %s, %d of them without an entry price; "
            "%d other position(s) not a plain share; the ticket's stop differs from the first stop on %d" % (
                cl_stats["found"], len(seen), "listed in HOLDINGS" if listed or k["capture_lots"] == "on"
                else "listed in their own table", cl_stats["no_entry"], cl_stats["not_share"],
                sum(1 for r in seen if abs(r.get("ticket_gap_pct") or 0.0) > 0.25)))
            if from_capture is not None else "no usable IBKR capture - the broker's positions were not read"))
    page = page_rows(results, picks, info, k, shadow)
    subject, text_body, html_body = mail_bodies(results, picks, info)
    n_act = sum(1 for r in results if r["action"] in ("SELL", "TAKE PROFIT", "RAISE STOP", "REVIEW", "CHECK"))
    log_subject = subject if detail else "TFB Exit Plan %s - %d action%s" % (info["date"], n_act,
                                                                           "" if n_act == 1 else "s")
    if not write:
        _out("%s - nothing written, nothing sent | %s" % ("dry run" if dry_run else "observe", log_subject))
        return 0
    day = today.isoformat()
    whole = [r for r in results if r.get("ok") and not r.get("provisional") and not r.get("not_read")]     # 1.9.0: booked lots only; 1.16.0: calculated whole
    if k["evidence"] == "off":
        keep = [d for d in ledger if text(d["Date"]) != day]
    else:
        # 1.16.0 [EVIDENCE]: a row of the day gives way only to a row this run calculated whole, of the same security AND the same
        # close. A TAKE PROFIT row gives way to a TAKE PROFIT row alone - the same instruction, on the same shares (issued_on_close
        # lets no other through): before any other action of that close it stays, and the new row is written after it.
        again = {(security_key(r["symbol"]), r.get("bars_to")): r["action"] for r in whole}

        def gives_way(d: Dict[str, Any]) -> bool:
            action = again.get((security_key(d["Symbol"]), parse_date(d.get("Bars To")))) if text(d["Date"]) == day else None
            return action is not None and (text(d.get("Action")).upper() != "TAKE PROFIT" or action == "TAKE PROFIT")
        keep = [d for d in ledger if not gives_way(d)]
    new = [[day, stamp, r["symbol"], r.get("lot", ""), _round(r.get("entry")), r.get("shares"), _round(r.get("last")),
            _round(r.get("hc")), _round(r.get("atr")), _round(r.get("r")), _round(r.get("stop")),
            _round(r.get("target")), tp1_flag(r), r["action"], "; ".join(r.get("tighten") or []),
            r["bars_to"].isoformat() if r.get("bars_to") else "", _round(r.get("basis")), r.get("market", ""),
            r.get("judgment", ""), _round(r.get("stop_no_news")), r.get("stop_check", "")]     # 1.13.0: the word
           for r in whole]
    tight = [r for r in whole if r.get("news_tightened")]                              # 1.17.0: of the rows written, as the count beside it
    _out("news shadow (1.8.0): %d of %d lot(s) tightened by negative news; %d of them with a stop above the stop "
         "without the news" % (len(tight), len(new),
                               sum(1 for r in tight if (r.get("stop") or 0) > (r.get("stop_no_news") or 0) * 1.0005)))
    _out("dividend basis (1.14.1): %d of %d lot(s) read their stop record on the exact factor of today's bars "
         "(TFB_EXIT_BASIS_SNAP=%s): a stored Basis is that factor to four decimals, and the stop is no longer "
         "moved by the rounding" % (sum(1 for r in whole if r.get("basis_exact")), len(new), k.get("basis_snap", "on")))
    grid = [list(LEDGER_HEADERS)] + ([[d.get(h, "") for h in LEDGER_HEADERS] for d in keep] + new)[-MAX_LEDGER_ROWS:]
    from scripts import sheets_quota  # noqa: PLC0415

    def publish() -> None:                     # both writes overwrite their whole range: safe to repeat (1.6.2)
        write_grid(book, LEDGER_TAB, grid, len(LEDGER_HEADERS), 200)
        write_grid(book, PAGE_TAB, page, PAGE_WIDTH, 60)
    try:
        sheets_quota.call(publish, _SLEEP, _out, "writing the Exit Plan")
    except Exception as e:  # noqa: BLE001
        _out("ERROR: publication unconfirmed: %s; read back before retrying" % type(e).__name__)
        return 3
    _out("wrote %d ledger row(s) for %s and the %s page" % (len(new), day, PAGE_TAB))
    if k["recovery"] == "on" and recovered.get("records"):                             # 1.17.0 [RECOVERY]: after the page, beside it
        try:
            added = sheets_quota.call(lambda: append_recovery(book, recovered["records"], stamp), _SLEEP, _out, "writing the recovery evidence")
            _out("recovery (1.17.0, on): %d evidence record(s) added to %s" % (added, RECOVERY_TAB))
        except Exception as e:  # noqa: BLE001 - the page and the ledger are written: the evidence is added by the next run
            _out("recovery (1.17.0, on): evidence not written (%s): the next run adds it" % type(e).__name__)
    if k["recovery"] == "on" and rec_book is not None:                                 # the primary is back: what it gives, against what was recovered
        try:
            compared = sheets_quota.call(lambda: compare_recovery(book, results, stamp), _SLEEP, _out, "comparing the recovery evidence")
            if compared:
                _out("recovery (1.17.0, on): %d earlier recovery result(s) compared with the primary's bar" % compared)
        except Exception as e:  # noqa: BLE001
            _out("recovery (1.17.0, on): comparison not written (%s): the next run adds it" % type(e).__name__)
    if send and k["mail"]:
        try:
            (mailer or _mail)(subject, text_body, html_body)
            _out("e-mail sent: %s" % log_subject)
        except Exception as e:  # noqa: BLE001
            _out("ERROR: e-mail not sent: %s" % type(e).__name__)
            return 4
    elif send:
        _out("e-mail skipped: TFB_EXIT_MAIL is not 1")
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Review the stop and the target of every holding.")
    ap.add_argument("--dry-run", action="store_true", help="compute and print, write and send nothing")
    ap.add_argument("--send", action="store_true", help="send the e-mail (needs TFB_EXIT_MAIL=1)")
    args = ap.parse_args(list(argv) if argv is not None else None)
    if mode() == "off":
        _out("TFB_EXIT_PLAN=off - nothing to do")
        return 0
    return run(args.dry_run, args.send)


if __name__ == "__main__":
    sys.exit(main())
