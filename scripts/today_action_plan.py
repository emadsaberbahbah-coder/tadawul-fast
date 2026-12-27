#!/usr/bin/env python3
"""
scripts/today_action_plan.py
================================================================================
TFB Today Action Plan - one page that says what to do today, and why
--------------------------------------------------------------------------------
v1.20.3 (2026-12-27)
  1.20.3: [DAY-STOP] what the page and the day's receipt are given of the broker keeps the time in force of a stop and what is
    not stated of a purchase (scripts/ibkr_capture.py 1.6.0: "day_stops", "buys_unsure"). A stop that was a day order is no
    cover once its session has closed, whichever of the two reads it. [ONE-SECURITY] The broker's lists are read under one word a
    security, as the receipt reads them: a class share's own stop, which the broker writes QQA B and the workbook QQA-B.US, was not
    seen here, and the page asked for a second one; the plan's own purchase of such a share was counted as a stranger's. What is
    shown keeps the workbook's spelling, and QQAB.US is another company. [POSSIBLE-SALE] While an order that is or may be a sale could not
    be read, no second stop is asked for on the holding that it names, or on any when it names none: the page asks to check that
    order first, as it does for a stop that is not confirmed. The stop of a working
    purchase, and a position closed today, are spoken of with the same care. A purchase whose row does not say plainly what it still buys is
    listed and to be verified: it is called working nowhere, not cut to the plan's size, and counts at all that it can still cost; without
    a price of its own the cash is not known. A pick that an unread order may already buy is not asked for again, nor any pick while an
    order that may be a purchase names no share. A plain order beside one in doubt is in doubt with it, and so is one a part of which was for a closed
    day. A second order that may sell the shares is said beside the first, and one whose kind is not read is not called a stop.
    A pick that a listed order may sell, with no holding that explains it, waits for the check. A sale of a holding begins with the check of
    whatever else may sell the same shares - an order in doubt, a sale limit, stops for more than is held - and is asked for as a total; the decision and
    its urgency stay. An order larger than the plan's size is not cut, and frees no money, while the sales listed on it would exceed what is left. The Exit
    Plan's word on a stop is not taken over for a stop that has ended with its session since that run, though both pages read one capture. Stops for more shares than are held and bought are to be checked,
    on a working purchase and on a holding. Rollback: git revert.
v1.20.2 (2026-12-25)
  1.20.2: [CALENDAR-WORDS] A NAME THE CALENDAR HOLDS BACK IS SAID TO WAIT FOR THE CALENDAR (found on 25 Dec 2026 in a review of the whole
    workbook). Since daily_plan 1.38.0 "not ready:" opens two kinds of reasons: no score or no target on the main page, and a next
    report whose date is not known (a next dividend too, in the version under review). The table DO THE PAGES AGREE ON A NAME? put
    both into the words of the first, "the score or the target is missing or too low" - on 25 Dec for eight of its twelve names,
    each with a score over the plan's entry level. The two calendar reasons now have their own words, read before every
    other pattern, because their sentence can name a date or a dividend that a later pattern would take for its own. And the final
    decision of a name that is not a pick gives the plan's reason as it stands: "Not today's pick: waiting for not ready: ..." and
    "... waiting for already held" read as if the name waited for the reason itself.
    Words only: no decision, level (both stay STRONG), order, count, tab or archive column changes. Rollback: git revert.
v1.20.1 (2026-12-23)
  1.20.1: [NOT-READ] A ROW THE EXIT PLAN COULD NOT CALCULATE IS VERIFIED, NOT ACTED ON. exit_plan 1.16.0 gives CHECK and
    a Why sentence "NOT READ - <what> - <what follows>" when the bars, the last close, the market state its rule needs or
    the ledger's own history of the lot could not be relied on; the row then carries the ledger's stop of record, or no
    stop, and nothing of a calculation. Such a holding reads HOLD - Verify with what was not read, and gets one step: no
    stop is placed, raised or added on it (exit_not_read, row_fault). The sentence is found wherever it stands in the
    Why, so a row that another note opens is verified too. With it the page says what the broker's capture shows of the
    shares and their stops when they do not match (cover_words) - in the shares IBKR holds, not the workbook's, and only of
    a capture that confirms an order now by the Exit Plan's own rule (exit_plan.broker_evidence): on a capture too old for
    an open session it says that which orders work is not known. The order column counts the same way on every row: in
    the shares IBKR holds when they are not the workbook's, and "not known" on such a capture. The holding carries
    exit_not_read for the day's receipt.
    No other decision, page or archive row changes. Rollback: git revert.
v1.20.0 (2026-12-23)
  1.20.0: [RECEIPT] THIS RUN, FOR THE DAY'S DECISION RECEIPT. With TFB_RECEIPT_OUT set to a path (the workflow), a live run
    leaves there, on the runner, what it read and decided: its own data and today's rows of the plan's ledger, word for
    word. scripts/decision_receipt.py reads it in the next step. It is written after the page; a fault is said and changes
    nothing. A dry run and a preview leave nothing. No decision, page or archive row changes. Rollback: git revert.
v1.19.3 (2026-12-23)
  1.19.3: THE EXIT PLAN PAGE IS READ WHOLE OR NOTHING IS SOLD ON IT (ChatGPT, 23 Dec 2026, on invented rows; no such page is known: the Exit Plan
    writes one row a security and counts them in its title). [TWO-ROWS] Each row was held against the broker's whole position, so two
    rows of five shares and five at the broker read OK and asked for the sale of five and of two. Every row of a security that stands
    on more than one now reads VERIFY, however its symbol is written. [WHOLE-TABLE] The reader stopped at the first blank row and at a
    symbol with a space, and did not see the rows after it. It now reads to the next section's own heading, and when the title, the
    header, the rows or that heading are not as the Exit Plan writes them, each once and in their order, the page says INCOMPLETE and every holding on it reads VERIFY. Both hold on a fresh page and
    on an old one; no order is given for a part. [STOP-READ] A half sale, a raised stop, a review or a hold whose Stop cell is
    not one whole price above zero read OK, without a price or with another one; it reads VERIFY. So does a half sale whose price is at or
    under the stop for the shares that remain, and a sale on a holding under a cash offer whose sale is the owner's manual decision. A page that is whole reads as before. Rollback: git revert.
v1.19.2 (2026-12-23)
  1.19.2: [NEWS-WORD] WHAT THE NEWS GATE DOES NOT KNOW IS NOT A GO (joint review with ChatGPT, 23 Dec 2026). A gate row dated
    after this run counted as just written, a GO older than the limit was shown as GO, a latest row without a verdict let an
    earlier GO stand, and a BLOCK on one company (an 8-K of a bankruptcy, a default, a delisting or false accounts, or a
    graded event) stayed in the gate's own tab. Now the latest row alone counts: with a verdict, a real time that is not
    after this run, and inside TFB_TAP_NEWS_MAX_H; else the tile says NOT CURRENT. What the gate knows about a company comes
    whole from _News_Gate_Names (news_macro_gate 1.16.0), by the run's id, its time and the digest in the gate's row, never from
    the shortened cell. A GO speaks of a company only when its SEC filings were read and two news sources had an article about it;
    a search without a match is said apart from one that failed. The tile reads GO when every company looked at and every open
    pick is so covered, GO, PART READ when some are, GO, MACRO ONLY when none is or the record is missing; the BLOCKs that are known stand
    beside it. A purchase working at IBKR without an open pick gets a step of its own when there is a BLOCK on it, and counts among the companies the tile speaks of. Both tabs are read
    to their last row. A paper pick names each of these among the checks that fail; an order that is working and a ticket that waits
    for verification keep their own instruction, with a BLOCK after it and the rest among the reasons, in the paper mode and outside it. Words only: the gate stays observe-only and no decision, order or size changes.
    Rollback: git revert.
v1.19.1 (2026-12-23)
  1.19.1: [US-CALENDAR] THE EXCHANGE'S CLOSED DAYS AND HALF DAYS (ChatGPT's E3, 23 Dec 2026). The two readers of a US session's
    close and trading time take a day's hours from consistency_check.session_hours (scripts/us_sessions.py): no close and no
    trading on a closed day, a close at 13:00 New York on a half day. No decision, step or size rule changes.
    [WORDS] Orders that are part day, part good-till-cancelled are named with both parts, and section B reads VERIFY for a
    first target on one share, as its final decision does (ChatGPT's notes on 9417b145).
    Rollback: git revert. Tests: tests/test_us_sessions.py.
v1.19.0 (2026-12-23)
  1.19.0: [PAPER-MODE] A NEW BUY IS RECORDED ON PAPER, NEVER ASKED FOR AS A REAL ORDER (owner, 23 Dec 2026 01:08 Riyadh:
    turn what is under test into production where it can be; joint ruling of Claude and ChatGPT of the same night: new
    purchases stay on paper until a funded mode is reviewed and named by the owner). The page said "Before buying X:
    the checks under test say wait ... they do not bind ... Then: Buy ...", and every page that reads Final_Decisions
    listed X as today's BUY, while the ruling was that no new pick is bought with real money.
    In paper mode an OPEN pick reads PAPER BUY: its shares, limit and stop are recorded and measured by the paper
    book, no real order is asked for, no cash is set aside for it, and the checks that fail are named (the plan's own
    checks under test and the news gate). Its final decision is WATCH, one of the five words every page already
    reads, so no page lists it as an order. A pick whose ticket is not valid, or that has to be verified first, reads
    as before. An order for a pick that is already working at IBKR keeps its step and its stop; the page adds that
    new buys are on paper and that keeping or cancelling it is the owner's decision.
    The Daily Plan, its ledger, the paper book and every action on a holding are unchanged, value for value.
    [NO-OLD-BUY] The readers in the workbook do not all look at the age of Final_Decisions. Each run first turns a BUY
    left there by an earlier run into WATCH, before any page is read, so a run that then fails leaves no order behind;
    and a run that decides on no stock writes the empty table instead of leaving the last one.
    [SALE-QTY] The Qty column of Final_Decisions gives the shares a decision touches: a half sale of 11 shares said "Sell half
    (5 shares)" beside a Qty of 11 (ChatGPT's P1, 23 Dec 2026). A position the broker
    has already sold carries none, and a single share, which cannot be halved, asks for a check and no sale.
    The page's holdings table keeps the position's own count.
    TFB_OPERATING_MODE (a repository Variable, the owner's alone): absent, paper or any unknown word = paper. stage_0
    and owner_limits are the names of the funded modes of config/operating_registry_v1.json; their controls are not
    built or reviewed, so this version answers them with paper too and says so. No setting turns the paper mode
    off. Rollback: git revert. Tests: tests/test_tap_v1190_paper_mode.py.
v1.18.1 (2026-12-22)
  1.18.1: [CLOSED-MARKET] A HOLD IS NOT A TASK WHEN THE MARKET HAS NOT OPENED SINCE. Seen live on 22 Dec 2026 at 07:22
    Riyadh: "4 step(s) on holdings", one "Verify ... at IBKR before acting: Exit_Plan is 6.6 h old" for every US
    holding, all of them HOLD. The Exit Plan had been written after Monday's close and no US session had opened since,
    so there was nothing to verify and nothing the page could have missed; this can come back every morning.
    Now a US-listed holding whose Exit Plan action is HOLD stays a plain HOLD, with no step, when the only thing
    against it is the age of the Exit_Plan page and nothing at all is left to do on it (closed_market_ok):
    - the page's own "As of" time is known (never the time of the capture it names: ChatGPT P1, 22 Dec), and no part of
      a regular US session lies between it and now, nor between the IBKR capture and now, the opening minute included;
    - the capture is current and holds the same number of shares;
    - one confirmed stop cover at IBKR stands on exactly those shares at the plan's stop, within the tolerance on
      either side, and the Exit Plan's own rule calls it ALIGNED on this capture (ChatGPT P1, 22 Dec: a stop that is
      missing, on part of the shares, lower, or on more shares than are held kept its VERIFY in 1.18.0 and must here);
    - the price is known, and above the plan's stop and every trigger at IBKR (ChatGPT P1, 22 Dec);
    - no order of the capture is without a symbol, no stop is unconfirmed, no tender offer and no decision of the
      owner's stands on it, and the holding alone would ask for no step.
    The page is then not named under OLD SOURCE, and the table of source pages reads "current - no US session since".
    Everything else keeps its VERIFY as before, word for word.
    The age of the Exit_Plan page is now read from its own "As of" time in every rule of this page. The time of the
    capture named in the same line made a page of unknown or older age look fresh, and an order could be asked from it
    (ChatGPT P1, 22 Dec; older than this version). With no readable "As of" the age is unknown and nothing is asked
    but VERIFY.
    TFB_TAP_CLOSED_MARKET = on (default) | off (= 1.18.0, row for row). Rollback: that, or git revert.
    Tests: tests/test_tap_v1181_closed_market.py.
v1.18.0 (2026-12-22)
  1.18.0: [AGREE] DO THE PAGES AGREE ON A NAME, AND IF NOT, IS THE REASON STRONG? (owner, 22 Dec 2026 01:19 Riyadh:
    every investment page should agree on buying the same stock, or a strong reason should explain the difference; a
    three-day wait may be unsuitable for some deals.) The main Top 10 page had funded no ticket since 22 Nov, and on
    21 Dec the plan held back all 11 names with enough upside, so the pages agreed on nothing and no page said
    whether what stood between them mattered.
    A new table under PAGE ALIGNMENT, "DO THE PAGES AGREE ON A NAME?", has one row for each pick of today's plan and
    each name that both the plan and the main page qualify: what the plan says, what the main page says (its own
    "Why Not Selected"), and a reading:
      AGREE              the plan buys it, the main page qualifies it, and nothing speaks against it;
      ONE PAGE ONLY      the plan buys it and the main page does not qualify it, or it is a pick of the rebound list;
      MAIN PAGE NOT READ the main page's table was not read whole, so its silence says nothing;
      EXECUTED           the pick is bought already;
      WEAK DIFFERENCE    the plan buys it; the main page only waits (the three-day confirmation, an analyst target
                         held a few hours, a research seat);
      STRONG REASON      a page gives a reason that stops a purchase (reason_class lists them), or a live rule of
                         the plan holds it;
      WEAK REASONS ONLY  no page buys it, and nothing strong stands against it: the row to look at;
      NOT EXPLAINED      a reason this script does not know: strong until it is explained, never counted as weak.
    Information only: no decision, step, tile, order, size or gate changes, and a WEAK row is not an order.
    TFB_TAP_AGREE = on (default) | off (= 1.17.2, row for row). Rollback: that, or git revert.
    Tests: tests/test_tap_v1180_agree.py.
v1.17.2 (2026-12-18)
  1.17.2: [SKILL-UNPROVEN] THE PAGE SAYS THE PICKS ARE NOT YET PROVEN (ChatGPT's P3 ruling, 18 Dec 2026, after the
    owner asked at 00:58 Riyadh whether the buys earn the best return). The audit of 31 Oct-17 Dec found the buy label
    lasts a median of two sessions and, held four weeks from each weekly formation, the 108 new buys of the three
    closed formations ranked at a mean percentile of 0.50, 0.44 and 0.29 in their own eligible universe over the
    same opens (14 of 108 in the top quartile). Until the registered historical and forward checks say otherwise,
    the subtitle under the title carries one more clause: "selection skill unproven: historical and forward
    validation in progress". Wording only: no step, tile, pick, check, gate or order changes.
    Tests: tests/test_tap_v1172_skill_unproven.py.
v1.17.1 (2026-12-13)
  1.17.1: [PLAN-CAUTION] THE LOSS LIMIT'S NOTE IS A CAUTION TOO (owner's review of the workbook, 13 Dec 2026).
    The first pick to carry cautions on the live page showed four of its five. The plan's loss limit under test
    writes "[observe] loss limit: the account is down ... - no new buy until it is back inside the limit - would
    hold": it ends "would hold", not "would wait", so plan_cautions() of 1.17.0 passed it by and the line that
    gives the order said nothing of a check that would hold every buy. A note that ends " - would hold" is now a
    caution: the loss limit in a few words with its own figures (the date its record was read to and the rule's
    own sentence are left to the reason cell, which carries the whole note), any other in the plan's words. The
    buy stays listed and the checks still do not bind. A pick without such a note reads as 1.17.0.
    Tests: tests/test_tap_v1171_loss_limit_caution.py.
v1.17.0 (2026-12-12)
  1.17.0: [PLAN-CAUTION] THE BUY LINE SAYS WHAT THE PLAN'S CHECKS UNDER TEST SAY (owner, 12 Dec 2026 00:23
          Riyadh: learn from the buy of 10 Dec and adopt what is needed). On 10 Dec the Daily Plan's row for its one
          pick carried three notes of its checks under test - "confirmation: qualified on 0 of the last 2 market
          session(s) - would wait", "cost: would wait - the round-trip commission would be <x>% of a <n>-share
          ticket (limit 0.35%)" and "readiness: NOT READY". Those checks are in observe by earlier decisions, so the
          plan listed the buy, and this page wrote "Buy <n> <SYM> with a limit between ... ; place the stop at ..."
          with the three notes at the end of the Why cell, after some twenty others. The buy was made; nobody was
          shown the notes where the order is read.
          Now plan_cautions() reads, from the pick's plan row, every note of a check under test that says "would
          wait" and the readiness line when it says NOT READY, and a buy whose row carries one says so first, in
          the line that gives the order: "Before buying <SYM>: the plan's checks under test say wait or not ready -
          not confirmed (qualified on 0 of the last 2 market session(s)); round-trip commission <x>% of the ticket
          (limit 0.35%); readiness NOT READY. They do not bind, so the buy stays listed and the decision is yours.
          Then: Buy ...". The Levels cell ends "checks under test: wait or not ready". The Final Decision cell (the
          one other pages show) carries the step word for word, as it does for every step, so the main page's
          orders line, the v2 pages and the plan of record show the notes with the order; a pick's own decision
          sentence, used where it has no step, opens with "Checks under test say wait or not ready (...).". An
          order already at IBKR - working, or larger than the plan - is told the same, and the run log counts such
          buys (a count, no name).
          A display of what the plan already wrote: no pick, size, level, order of steps, chip or status changes,
          and a pick whose row carries no such note reads exactly as in 1.16.1. The notes are the Daily Plan's
          (1.18.0 [CONFIRM], [GROUP-CAP] and [READY], 1.23.0 [SEAT-WAIT], 1.25.0 [COST]); with a check switched on
          the plan itself holds the name and there is no note to show.
v1.16.1 (2026-12-11)
  1.16.1: [COVER-CONFIRMED] A SELL STOP THE BROKER DOES NOT CONFIRM STILL COUNTS AS AN ORDER LEFT ON A CLOSED POSITION
          (built with ibkr_capture 1.5.0 and exit_plan 1.14.0; outside review R4 of 11 Dec 2026, question B1).
          ibkr_capture 1.5.0 keeps under "stops" only the sell stops whose row confirms a working order with shares
          left, and the others under "stops_unsure". This page's protection figures (the broker's stop, the shares
          it covers, the stop attached to a working buy) read "stops", so an unconfirmed order no longer reads as
          protection. The one place that asks the opposite question - what may still sell on a position the broker
          closed today (Codex P1, #1039: such an order can open a short) - now reads both keys, as it did before
          1.5.0 split them. Two more, from the review of that change (Codex P2 x2, #1242):
          (a) a holding IBKR still holds, with a stop order the capture does not confirm, was told "No stop order
          is working ... place one ... for all N shares" - and the unconfirmed order may still sell, so following
          the step could leave two stops on the same shares. The order is now carried on the holding
          ("broker_unsure") and the step says to check it first: "No stop order is confirmed working at IBKR for
          <SYM>, and IBKR lists a stop order at <p> on <n> share(s) that the capture does not confirm as working
          (<why>). Check that order at IBKR first: if it is working, it is the stop on those shares - place another
          only on shares no order covers; if it is gone, place a stop at <stop> for all <N> shares." (the same for
          a part cover). Every other step that places, raises or keeps a stop on such a holding is preceded by
          one VERIFY step naming the order.
          (b) this page judged its own capture with exit_plan.broker_evidence() under the 30-hour limit alone, so
          in a US session it could show a word from a capture the Exit Plan (1.14.0) no longer accepts. It now
          passes the same session limit (TFB_EXIT_IBKR_SESSION_MAX_AGE_H, the Exit Plan's own variable, mapped
          in this page's workflow). A capture refused for that is too old to confirm any order, and the Exit
          Plan's word rests on the same capture or an older one, so the page then shows NOT KNOWN as its own
          reading and names the word the Exit Plan read.
          No level, action, size, row or sentence changes when every stop is confirmed and the capture is fresh.
  1.16.0: [EXIT-SET] A BUY ROW SHOWS THE EXIT PLAN'S FIRST TARGET, AND CALLS THE FORECAST A FORECAST (full review of
         11 Dec 2026, item D3; built under the owner's "start the next"). The page showed a pick's "first target" in
         two places - the levels of its buy step and the First target column of section C - and both carried the
         Daily Plan's TP1: half-way to the 12-month forecast. The Exit Plan, which is the exit rule of record from
         the moment the buy is recorded, has another first target: one risk unit above the entry (as far above it
         as the first stop is below). On 10 Dec the TP1 of the day's pick was 16.5% above its entry - the level
         this page's buy step calls "first target" - and the Exit Plan's first target after the buy was 8.0% above
         the price paid: one stock, two first targets, and the larger one was passed on as the level to act on.
         The stop had the same seam: the step names the stop at the plan's entry, and the Exit Plan sets it again
         from the price actually paid.
         Now, for a pick with an entry and a stop under it:
           - the levels of the buy step read "stop S · first target T (one risk unit each side of the entry E: the
             Exit Plan's first levels, set again from the fill price) · 12-month forecast half-way F";
           - the First target column of section C carries T, and one line under the table says what the two
             columns are and where the forecast's levels are (the Daily_Plan page).
         T = E + (E - S). With daily_plan [STOP-MATCH] on (the workflow's setting) S is the first stop the Exit
         Plan gives the pick, so T is its first target for the same entry. The "do" sentence, every decision,
         size, status and order text are unchanged; the Daily Plan's ledger and its TP1 / TP2 columns are not
         touched (the paper books read them). A pick with no entry or no stop under it has no first target to
         show: its levels read "12-month forecast half-way F" and its First target cell is left empty - the
         forecast is never shown under that name.
         TFB_TAP_EXIT_SET = on (default) | off (= 1.15.0, text for text). Rollback: that, or git revert.
v1.15.0 (2026-12-09)
  1.15.0: [STOP-WORD] THE HOLDINGS TABLE SHOWS THE EXIT PLAN'S OWN STOP-CHECK WORD (outside review of 9 Dec 2026;
         built under the owner's standing instruction to go ahead with the recommended step). exit_plan 1.13.0 writes one word per holding - "Stop check", the 17th column of its HOLDINGS table -
         that says how the stop orders working at IBKR stand against the stop of record, and since 1.13.1 it sets
         them beside the state rule's floor on a row that rule holds. This page read columns A to P only and made
         its own note from the broker stop and the stop of record. Read on the live page of 9 Dec 16:42 Riyadh: a
         holding the state rule held, with its stop moved to the rule's floor, read ALIGNED on the Exit Plan and
         "broker stop below the plan" here - two pages, two readings of one working order.
         Now the page reads A1:Q80 and carries the word. In section B the Note is the Exit Plan's word with what it
         means in this page's words ("ALIGNED: stop in place", "NO STOP: no stop at IBKR"), and on a row the state
         rule holds it names the floor ("ALIGNED: stop at the state rule's floor 85.00"). One line under the tiles
         counts the words with the time of the capture the Exit Plan judged them on, so the working protection is
         on the page also when the decision feed is not released.
         The word stands while it is what the Exit Plan's own rule still says. When this page reads the very
         capture the Exit Plan judged (the two pages name one capture time), the word is shown as it is. When it
         reads a later capture, it puts the Exit Plan's rule itself - exit_plan.stop_check(), the one
         implementation - on that capture: the same word stands; another word is shown in its place with the one
         the Exit Plan read ("NO STOP: no stop at IBKR (this page's own capture; the Exit Plan read ALIGNED)"),
         and the line counts that holding apart. So a newer capture is never hidden behind an older word, whatever
         changed - a stop cancelled, placed twice, moved, or its price no longer read (Codex P2 on #1227: the first
         draft set only the cover class and the lowest price beside the word, and an extra stop passed). The rule
         is given this page's tolerance (TFB_TAP_STOP_TOL_PCT, 1 = the Exit Plan's TFB_EXIT_STOP_CHECK_TOL_PCT).
         With no usable capture of its own the page shows the Exit Plan's words and says at the end of the line
         that it has not read them again. A holding to verify, or one sold at the broker, keeps the Note it had.
         A column that is absent or empty (TFB_EXIT_STOP_CHECK off, or an older page) leaves every Note as 1.14.1
         wrote it - the one place the page's own derivation is kept.
         Steps: unchanged, but for the one that contradicted the word. On a row the state rule holds, the page
         no longer asks to raise the broker stop to the stop of record: on ALIGNED (the stop is at
         the floor) and on CONFLICT (a stop already above the floor) it asks nothing, and on BROKER LOOSER it asks
         to raise it to the floor - the close the Exit Plan sells on while it holds the row - where 1.14.1 asked
         for the stop of record, a level the Exit Plan's next run would call CONFLICT. An ALIGNED row the rule does
         not hold is not asked to raise either. The Final_Decisions order text of an ALIGNED held row reads "at the
         state rule's floor" in place of "below the plan's". Nothing places, changes or cancels an order; the
         decision is the Exit Plan's, as before. The run log gives the counts only.
         TFB_TAP_STOP_WORD = on (default) | off (= 1.14.1: columns A to P, the page's own Note). Rollback: that, or
         git revert.
v1.14.1 (2026-12-06)
  1.14.1: [STATE-PAUSE] THE AT-THE-STOP STEP SAYS WHAT THE EXIT PLAN'S STATE RULE DOES (owner, Sun 6 Dec 2026 19:10
         Riyadh: a full health check after the state rules went live). exit_plan 1.12.0 does not sell a first stop
         reached on a day the US market is in a shock and still falling while the close stays above a floor (15 %
         under the entry). The step for a holding at or under its stop still read "if <symbol> closes at or under
         <stop>, its next run asks for the sale" - on 6 Dec a US holding had already closed under it and the Exit
         Plan read HOLD. When the Exit Plan's Why carries the state rule's pause, the step now says the plan holds it while the
         close stays above the floor, and that the stop working at IBKR still fills. Nothing else changes; the
         decision is the Exit Plan's, as before. Rollback: TFB_TAP_STOP_UNDER=off (= 1.11.0) or git revert.
v1.14.0 (2026-12-06)
  1.14.0: [OWNER-HOLD] A HOLD BY THE OWNER'S OWN DECISION, WITH ITS REASON, ITS REVIEW DATE AND ITS RESULT (owner, Sun 6
         Dec 2026 10:48 Riyadh: build the five improvements of the morning review; one was "Hold by the owner's
         decision": a recorded choice with its reason and a review date, measured afterwards). Until now a holding the
         Exit Plan sells reads SELL here on every run; an owner who chooses to keep it had no place to say so, so the
         page asked for the sale every hour and the choice was nowhere on record.
         Now the owner writes one row in the workbook tab Owner_Decisions (this run creates it with its header when it
         is missing): Symbol | Decision (HOLD) | Reason | Decided On | Review By | Price At Decision (optional). For a
         holding whose final decision would be the Exit Plan's sale (SELL or TAKE PROFIT, also a kept sale of 1.13.0),
         the newest HOLD row of that symbol makes the final decision HOLD, rule of record "Owner", while:
           - it was decided on or before today (Riyadh) and today is on or before its review date - the Review By date,
             at most TFB_TAP_OWNER_HOLD_MAX_DAYS (14) days after Decided On (an empty Review By reads that limit);
           - the loss from the entry is under TFB_TAP_OWNER_HOLD_MAX_LOSS_PCT (15%): at that loss the hold ends and the
             sale is the decision again, whatever the row says.
         The step reads OWNER HOLD: hold by the owner's decision of <date> until <date>, with the reason; the Exit
         Plan's reading is named; a stop at or above the loss limit's price is asked to stay working at IBKR. The Why
         measures the choice: the price at the decision (the row's own, when given) against the last price, so the
         archive of this page (rule "Owner") keeps what the hold did. A hold that has ended (the date passed or the
         loss limit) reads SELL again and says so. A sale that is not the decision anyway - a holding to verify for
         another reason, one sold at the broker, a cash offer's manual sale - is untouched. Nothing places, changes or
         cancels an order. TFB_TAP_OWNER_HOLD = on (default; nothing changes until the owner writes a row) | observe
         (the decision stays the sale; the row is named in the Why) | off (= 1.13.0: the tab is neither read nor
         created). The run log gives counts only.
  1.13.0: [KEEP-DECISION] AN OLD SOURCE HOLDS BACK THE STEP, NOT THE DECISION (owner, Sun 6 Dec 2026 09:25 Riyadh:
         "full review ... audit scan health check"). Read in the archive of this page (table today_action_plan): the
         Exit Plan asked for the sale of a holding on the US close of Fri 4 Dec, and the FINAL DECISION read SELL on
         every run - except the first morning runs of each day, where it read HOLD: 5 Dec 07:22 ("Exit_Plan is 4.9 h
         old"), 6 Dec 07:22 ("5.9 h old"), 6 Dec 07:32 and 08:22 ("the newest capture is 31 h / 32 h old (limit 30
         h)"), then SELL again at 08:42. The Exit Plan does not run between 00:35 and 07:30 Riyadh, and no capture is
         taken on a Saturday, so every morning opened with the decision of record replaced by HOLD while nothing had
         traded; a page built in that window (the v2 Top 10 of 6 Dec 08:41) showed no sale at all. The owner's
         rule since 16 Nov is one final decision per stock, and since 10 Nov that it does not change from one hour to
         the next without a reason.
         Now, for a US-listed holding whose Exit Plan action is SELL or TAKE PROFIT, a source that is only OLD keeps
         the decision: SELL, with the words "... - after verifying it at IBKR: <what is old>". The step keeps its
         VERIFY chip and its control status VERIFY, and it is listed with the sales; no instruction to place or
         change an order is given until the sources are current. "Only old" means the US market cannot have moved
         what the source said: (a) an old Exit_Plan page whose build time is known, with no US session close since
         it was built (its action belongs to the last completed close, and there is none after it); (b) a capture
         that exists but is older than TFB_TAP_IBKR_MAX_AGE_H, with no part of a regular US session since it was
         taken (no stop can have filled). Everything else reads HOLD - Verify, as before: a page whose time is
         unknown, a US close or a session since the old source, no capture or an unreadable one, a holding absent
         from the capture, a quantity that differs ("never a sale on an unverified book" stands - also when the page
         is old and a current capture disagrees with the book: Codex P2 on #1194), a holding listed
         outside the US, a sale that is the owner's manual decision under a cash offer, and every action that is
         not a sale. Session hours are consistency_check.SESSIONS (a holiday counts as a session: the answer errs
         toward HOLD). TFB_TAP_KEEP_DECISION = on (default) | off (= 1.12.1).
  1.12.1: [LATE-COPY] THE V2 PAGE'S COPY OF THIS PAGE'S EARLIER ORDER IS A LATE COPY, NOT A DISAGREEMENT (owner, Fri
         4 Dec 2026 21:54 Riyadh: "full review and analysis check audit for all update that we make today"). Found
         live the same evening: at 21:22 NMM.US went from BUY to WAIT (price 86.47 above the entry zone), and the
         runs of 21:22 and 21:42 read PAGES "DISAGREE - do not buy: NMM.US", with a step whose reason said "The Top
         10 pages size from their own rules and times". Since 1.11.0 the only sized ticket was the v2 page's own copy
         of this page's order (27_Decision_Pages_v2 fills 'Alloc SAR' / 'Buy qty' from Final_Decisions when it is
         built), still showing the BUY of this page's earlier run: one decision shown late, not a second opinion. The
         step stays (the v2 page is the one the owner reads, and it must not be bought from) and so does the red
         tone, but the words are true now: the tile reads "COPY IS LATE - Top_10_Investments_v2 still shows this
         page's earlier order - do not buy from it: NMM.US", the step's levels "still shown there: 9 shares, 2,917
         SAR - this page's earlier order", and its reason says that the v2 page copies this page's order when it is
         built and that its next build replaces it. A ticket the main Top 10 page sizes on its own, or any other
         page's sell reading, reads DISAGREE exactly as before. TFB_TAP_LATE_COPY = on (default) | off (= 1.12.0).
         [AT-THE-STOP] The first live run of 1.12.0 (22:22) showed its new step for AX.US under the chip RAISE STOP:
         the step carried no kind of its own, and an urgency of 2.0 falls in the family whose chip is RAISE STOP -
         over a sentence that says a stop there would be a sale. The step now has its own kind, "atstop", and its
         chip reads AT THE STOP (the same colour). Nothing else of the step changes.
  1.12.0: [STOP-UNDER] A STOP ABOVE THE PRICE IS A SALE, AND THE STEP SAYS SO (owner, Fri 4 Dec 2026 21:23 Riyadh,
         full review of the workbook: "see the state of the recommendations"). Reproduced on 4 Dec: AX.US was at
         83.65 on the Exit Plan's live quote (83.45 at 21:19), under the plan's stop of 83.88, with the broker stop at
         82.00; the step and the FINAL DECISION read "The broker stop on AX.US (82.00) is below the plan's stop
         (83.88): raise it for all 10 shares." A sell stop placed above the price triggers at once, so that step asks
         for a sale at market while the Exit Plan's own rule acts on the close ("a broker stop fills intraday; the
         rule acts on the close"). Now, when the holding's price (the Exit Plan's live quote, else its last close) is
         at or under the plan's stop, every step that would raise or place a sell stop at the plan's stop (RAISE
         STOP, no stop working, a stop on part of the shares, a broker stop below the plan's) reads instead: "<sym>
         is at <price>, at or under the plan's stop <stop>: a sell stop at <stop> now would fill at once - placing it
         is a sale at market today, not a protective stop. The Exit Plan's rule acts on the close: if <sym> closes at
         or under <stop>, its next run asks for the sale." followed by what is working at IBKR. The decision stays the
         Exit Plan's (HOLD until its rule says SELL); the colour is a stop step. A price above the stop, and a holding
         whose sale is the owner's manual decision under a cash offer (the Exit Plan does not sell it on its stop),
         read exactly as 1.11.0. TFB_TAP_STOP_UNDER = on (default) | off (= 1.11.0).
  1.11.0: [TICKET] A BUY IS PUBLISHED ONLY ON A WHOLE TICKET (owner, Fri 4 Dec 2026 19:37 Riyadh, passing on an
         outside audit of the decision path: "fix two conditions before raising risk limits or changing the stock
         selection weights: the validity of the buy ticket, and the correctness of the price time"). Reproduced:
         _pick_decision tested only that the share count was not zero, so an OPEN pick of the ledger with -2 shares,
         with no upper limit and no stop, or with the range 98 - 95 and a stop of 110 above it, each read BUY with
         control OK, and the FINAL DECISION said "Buy -2 shares", "... between 98.00 and ; place the stop at ." or
         "... between 98.00 and 95.00; place the stop at 110.00". The plan's normal cut writes positive whole shares
         and a stop under the range; an old, partial or damaged ledger row did not. Now an OPEN pick with a share
         count is checked before anything else (ticket_problem): the shares must be a positive number, the lower
         limit, upper limit and stop must be there and above zero, the lower limit at or under the upper, and the
         stop under the lower limit (a long buy). A ticket that fails reads WATCH - "Do not buy: the plan's ticket
         is not valid - <each fault>." - its control VERIFY, its step a VERIFY step, no cash is set aside for it and
         a Top 10 page that sizes it reads DO NOT BUY. A buy already working at IBKR for it stays named, with "confirm
         at IBKR what was ordered before any new buy". A whole ticket reads exactly as 1.10.1. TFB_TAP_TICKET = on
         (default) | off (= 1.10.1).
         [MIRROR] With the final decisions on, Top_10_Investments_v2 fills 'Alloc SAR' / 'Buy qty' from THIS page's
         Final_Decisions (27_Decision_Pages_v2 1.4.0, "ONE DECISION PER STOCK ... show the plan's order on a BUY
         only"). This page read that copy back as the v2 page's own ticket: on 4 Dec the alignment row of NMM.US said
         "one Top 10 page shows no ticket" while the tile said "Top 10 pages size no ticket for NMM.US" - two
         descriptions of one name, and the copy was counted as a page that agreed. Now the v2 page is read as a
         mirror when its status lines say so: its seat reads "a copy of this page's order: <n> shares, <x> SAR",
         an OPEN buy is ALIGNED only when the main page sizes it on its own, and the tile and the alignment row
         name the same thing per stock ("NMM.US: neither Top 10 page sizes it on its own (Top_10_Investments_v2
         shows this page's order)"). A copy of an earlier BUY on a name this page no longer buys still reads DO NOT BUY. Wording and
         alignment only: no step, size or cash changes.
         [STOP-UNREAD] (second outside audit, 4 Dec 20:07, item E02): a holding of 10 shares with a plan stop of 95,
         one stop order of 1 share at 96 and one of 9 shares whose trigger price IBKR's text did not give, read "stop
         in place" (OK): stop_cover() summed the shares and took the lowest price it could read. Now the shares whose
         stop price is not read are counted apart (broker_unread); while any are, the stop reads "unpriced" - "Check
         the stop on <SYM> at IBKR: the trigger price of the stop on 9 of 10 shares could not be read (1 share at
         96.00). The plan's stop is 95.00." - and the order status adds "price not read on 9". A stop read below the
         plan still reads "low" first. And when the capture (ibkr_capture 1.4.0) holds working orders whose text
         could not be read at all, one VERIFY step says so before any stop is placed or changed: such an order may be
         a stop already working.
v1.10.1 (2026-11-30)
  1.10.1: [DUPLICATE] TWO WORKING BUYS FOR ONE PICK READ "CANCEL THE DUPLICATE" (owner, Mon 30 Nov 2026 13:13 Riyadh,
         in Arabic: start all the improvements). That day one instruction was submitted twice, 9 seconds apart, on
         two occasions: the pick had two working DAY buys, each of the plan's size. 1.10.0 added them up and read
         "Reduce the buy order ... from <2n> to <n> shares", which asks to edit an order when the remedy is to cancel
         one. Now, when a pick has two or more working buys that together are over the plan's size, the same ONE
         step (kind REDUCE ORDER) reads "Cancel the duplicate: <k> buy orders for <SYM> are working at IBKR (<total>
         shares in all); the plan sizes <n>. Keep one order of <n> shares and cancel the other <k-1>." When no
         single order is of the plan's size it ends "Keep one order, reduce it to <n> shares, and cancel the other
         <k-1>" - or "raise it to <n> shares" when every order is smaller than the plan (Codex P2 on #1128). The
         order status reads "<k> WORKING orders at IBKR: <total> share(s) ... - duplicate, keep <n>".
         The cash still counts the plan's shares. Two orders that together are within the plan's size are a split
         order and are unchanged. Wording only; the switch is 1.10.0's TFB_TAP_ORDER_SIZE.
v1.10.0 (2026-11-30)
  1.10.0: [ORDER-SIZE] A WORKING BUY BIGGER THAN TODAY'S PLAN READS REDUCE (full review, Mon 30 Nov 2026 09:12
         Riyadh). On Sunday the plan had two picks of about 10,700 SAR each and their DAY buys were queued at IBKR
         for Monday's session. Monday's cut (07:45) kept both and added a third, so each pick was now about 7,100
         SAR - but the page said "The buy order is working at IBKR: <n> shares" with the plan's smaller size beside
         it, counted the bigger orders in the cash and showed 2% cash left after the three buys: nothing asked for
         the order to be cut. Now a working buy (not a stale day order) for more shares than the plan sizes is ONE
         step, kind REDUCE ORDER: "Reduce the buy order for <SYM> at IBKR from <n> to <plan> shares - today's plan
         size (the limit stays). After it fills, place the stop at <stop>." Its cash counts the plan's shares at
         the order's own limit, section C reads REDUCE ORDER and the order status names the plan's size. A smaller
         working order is unchanged (it is a commitment the plan covers). TFB_TAP_ORDER_SIZE = on (default) | off
         (= 1.9.0).
         [PRE-CUT] Between midnight and the morning cut the page has no plan for the day. A name that was an OPEN
         pick of the last plan and is sized on a Top 10 page read "DO NOT BUY ...: no plan has been cut today" -
         also on the Sunday night when that pick's order was already queued for Monday. Now it reads WAIT FOR
         TODAY'S CUT (level soft, no DO NOT BUY step): "it was an OPEN pick of the plan of <date>; today's plan is
         cut from 07:20 Riyadh - an order already queued at IBKR stays until the cut keeps or drops it". Any other
         sized name still reads DO NOT BUY. TFB_TAP_PRECUT = on (default) | off (= 1.9.0).
v1.9.0 (2026-11-26)
  1.9.0: A HOLDING UNDER A CASH OFFER WHOSE SALE IS MANUAL IS NOT ASKED FOR A STOP (owner, 26 Nov 2026 01:07 Riyadh,
         in Arabic: the stop on the tender holding was removed on purpose - "the fear that the price falls in the
         wave and a sell order is executed while a purchase offer stands at a fixed price, so we lose for no reason";
         01:15: "the sale there will mostly be a manual decision, waiting for the best price before the final
         offer"). Read on the 00:42 run of that night: step 1 of the page, the FINAL DECISION and both portfolio
         pages said "No stop order is working at IBKR for <SYM>: place one at <stop> for all <n> shares" - the
         opposite of the owner's decision. 1.8.0 knew the offer only while Holding_Read read PINNED BY AN OFFER,
         which lasts as long as the news of the day carries it.
         Now the page also reads config/corporate_offers.json (core/corporate_offers.py 1.0.0, the registry the
         Exit Plan 1.7.0 reads). For a holding with a standing offer there whose sale is "manual":
           - no step asks to place, add to, raise or check a stop on it, and it is left out of the "confirm each
             holding's stop in IBKR" step;
           - a REVIEW from the Exit Plan (the price doubts the offer, reaches it, or the last days) is one step:
             "Review <SYM> today: the cash offer on it (<price> until <day>) needs a decision ...";
           - a stop order that IS working on it is one step that says so (a sell order on tendered shares can open
             a short position) - nothing is asked to be cancelled;
           - its FINAL DECISION reads "Hold; cash offer <price> until <day>: the sale is the owner's manual
             decision - no stop order is asked for.", its order status "no stop at IBKR - by the owner's decision
             (cash offer, manual sale)" and its note in section B "cash offer: manual sale, no stop asked for".
         Every holding with a standing offer in the registry (manual or not) carries the 1.8.0 tender caution on
         its sell-side steps, whatever Holding_Read says that day. A holding with no entry in the registry reads
         as 1.8.2. The registry is read by the live run only (no workbook given), as the IBKR capture is.
         TFB_TAP_OFFERS = on (default) | off (= 1.8.2).
  1.8.2: THE RUN LOG NAMES NO HOLDING (owner, 23 Nov 2026 08:42 Riyadh: "review the full project and check specially
         the workflows and if there is any failing or other issue please update and try to improve"; his standing
         rule: "Repo logs are public: no amounts, quantities, account numbers or holdings' symbols in run logs").
         Every run printed one FINAL line per stock - every holding among them - with its decision (18 lines on the
         23 Nov 05:42 UTC run), and the ALIGN, STEP and picks lines named their symbols. On GitHub Actions they now
         print as "final 3 of 18: HOLD (rule: Exit Plan)", "step 1 of 2: <kind>", "align 1 of 3: hard" and the count
         of picks by status. Gate TFB_TAP_LOG_DETAIL = auto (default: no detail on GitHub Actions) | on | off. The
         page, the Final_Decisions tab and every decision are unchanged.
v1.8.1 (2026-11-20)
  1.8.1: A PASSING GOOGLE SERVER FAULT IS WAITED OUT LIKE THE QUOTA. The 20 Nov 20:22 UTC run (44810684039) stopped
         with "APIError [503]: The service is currently unavailable.; nothing written" and the page kept its older
         content; the next scheduled run was green. HTTP 500/502/503/504 from the Sheets API now take the same
         20 / 40 / 65 s waits and TFB_TAP_RETRIES budget as the quota answer (scripts/sheets_quota.py 1.1.0
         is_server_transient). Every other error (a 4xx, a layout or a value fault) still stops the run at once.
         Nothing on the page, no rule and no number changes.
  1.8.0: A HOLDING THE BROKER SOLD TODAY, AND A HOLDING UNDER A TENDER OFFER (owner, 20 Nov 2026 22:40 Riyadh, in
         Arabic: "a full review of the file against the market ... and if something is missing we can develop it").
         Read on the 22:22 run of 20 Nov:
           - the GTC stop on NMM.US had filled at the US open (17:30 Riyadh, 24 shares). The IBKR capture listed
             NMM at 0 shares with the day's P&L, the page said "Verify NMM.US at IBKR before acting: the holding is
             absent from the broker capture", and Final_Decisions read HOLD - for shares the account no longer had;
           - DDI.US is under a cash tender offer (Holding_Read: PINNED BY AN OFFER). Its stop at IBKR was cancelled
             37 minutes after the broker's tender notice, and the page said "place one at 15.22 for all 240 shares".
             If the shares were tendered, a sell order on them can open a short position.
         Now:
           (a) a holding at 0 shares in a capture that carries its day's P&L (ibkr_capture 1.2.0, "closed_today") is
               SOLD AT IBKR: one step "IBKR shows <SYM> sold today: the position is 0 and no stop is working on it.
               Record the sale in the ledger (_Portfolio_CostBasis) from the broker's confirmation; nothing to
               place.", its final decision is SELL with those words, its control status reads VERIFY (the ledger
               still holds it) and its order status "SOLD at IBKR today (position 0)". When the capture still shows a
               sell order working on it (Codex P1, #1039), the step says so and comes first: "... but a sell order is
               still working on it (stop 80.98 for 24 shares). Cancel it at IBKR - with no shares it can open a short
               position - then record the sale in the ledger ...". A holding absent with no day's P&L reads as before.
               TFB_TAP_SOLD_AT_BROKER = on (default) | off (= 1.7.1).
           (b) the page reads Holding_Read (optional). A holding whose next-session read is PINNED BY AN OFFER and has
               no stop at IBKR gets: "No stop order is working at IBKR for <SYM>, which is under a cash tender
               offer: if its shares were tendered, place no sell order on them (selling tendered shares can open a
               short position); if not, place a stop at <stop> for all <n> shares." Every other step on such a
               holding (raise, add or repair a stop, sell) ends with the same caution. Any other holding reads as
               before.
         Every other step, tile, decision and archive row is the 1.7.1 one.
  1.7.1: [ALIGN-TEXT] THE HOLDINGS ALIGNMENT LINE NAMES THE OTHER PAGES' OWN READINGS (owner, 20 Nov 2026 01:21 Riyadh:
         "Please check if there is any room for improvement let's do that"). The workbook of 20 Nov 00:42 read, under
         HOLDINGS ON THE OTHER PAGES, "No holding has another exit reading on a portfolio page that was read", while
         the ONE DECISION PER STOCK table of the same page, and Final_Decisions, listed "Analysis differs on
         Portfolio_Decision_v2" for DDI.US, GLPI.US, IBOC.US and SUPN.US (its own trailing rule read SELL NOW). Both
         were right about the decision - HOLD by the Exit Plan, the v2 rule is analysis since 1.6.0 - but the line
         said the readings did not exist. When a holding's final row carries another page's own reading, the line now
         says no page shows another decision and names each such holding with that page's reading, as analysis; the
         stop of record and the broker stop stand. Without such a row the line is the 1.7.0 one, word for word.
         Display only: no decision, step, tile, tab or archive row changes.
  1.7.0: THE DECISION, ITS CONTROL STATUS AND ITS ORDER STATUS ARE THREE THINGS (review of 16 Nov; owner, 17 Nov
         00:10: "if you need to make any update or revised please do that"). Read on the 16 Nov 23:42 Riyadh run:
           - a holding's final row read HOLD with "Verify ... plan quantity 14 differs from broker quantity 15" and
             was archived with tone ok: one label carried the assessment and an open reconciliation;
           - a pick's final row read "the buy order is working at IBKR: 30 shares" beside Qty 25: the plan's
             quantity and the order's were one unlabelled figure;
           - that order was a DAY order. It expired unfilled at the US close (00:00 Riyadh). The session's last
             capture (23:05) still listed it, and the next capture is at 08:40: for those hours the newest capture
             says "working" about an order that no longer exists.
         Now:
           (a) Final_Decisions has two more columns, written last so every reader of the first thirteen is
               unchanged: "Control status" - OK | VERIFY: <what to check> | n/a - and "Order status" - what the
               capture shows at IBKR: a holding's working stop and the shares it covers, a pick's working buy with
               its own shares (and the plan's, when they differ), NOT PLACED, or FILLED. The decision words are
               the 1.6.3 ones. A row whose control status is VERIFY is archived with tone warn (plan_archive
               1.1.1), and its levels carry "order_qty" when the order's shares are not the plan's.
           (b) TFB_TAP_DAY_ORDER = on (default) | off. A working BUY read from a capture that is a day order
               (ibkr_capture 1.1.0, "day_buys") is no longer called working once a US session close lies between
               the capture and now (us_close_between; the session table is consistency_check's, so a holiday
               counts as a session: the rule errs toward asking). The pick then reads VERIFY - "the day order read
               at IBKR at <time> was for a US session that has since closed - confirm at IBKR whether it filled or
               expired before placing it again" - its final decision is WATCH, it is not counted as placed, and its
               cash stays reserved until a capture shows otherwise. Nothing is called expired without a broker
               read. A capture without "day_buys", a GTC buy, or off = 1.6.3.
         Sections A to E of the page are the 1.6.3 ones except for that pick's own words.
  1.6.3: THE FINAL DECISIONS GO TO THE PLAN ARCHIVE TOO (plan_archive 1.1.0). The IBKR dashboard reads the archive and
         showed the plan's steps only, so a holding whose decision is "hold, nothing to change" was not on it at all.
         archive_rows now passes the run's final decisions; each is kept as a row_type "final" row of the same run.
         The page, the Final_Decisions tab and every decision are the 1.6.2 ones.
  1.6.2: A RAISE THE BROKER ALREADY CARRIES IS NOT AN INSTRUCTION (16 Nov 13:43 Riyadh run, read on the sheet at 14:25:
         the Final_Decisions row of one holding said "Hold; raise the stop to <plan stop> for all <n> shares" while
         section A had no step for it and the summary read "0 step(s) on holdings" - the stop working at IBKR was
         already a cent above the plan's, on every share. Since 1.3.0 section A gives no raise step when the broker's
         stop is at or above the plan's on every share; the final row did not know that and repeated the Exit Plan's
         RAISE STOP as a to-do, which the FINAL DECISION column, both v2 pages and the Top 10 line then showed.
         Followed to the letter it would have LOWERED the stop). Now the final row of such a holding reads "Hold; the
         stop working at IBKR (9.60) already covers the plan's 9.50 on all 100 shares - nothing to change." (invented
         figures). One rule for both places: raise_covered(h) (pure). A raise the broker does not carry is unchanged
         (section A's own words).
  1.6.1: A PAGE THAT SHOWS THE FINAL DECISION AGREES (16 Nov 08:41 Riyadh run: Portfolio_Decision_v2 1.4.0 reads
         "FINAL: HOLD (Today Action Plan) . v2 rule: SELL ..." and this page still made it an OTHER PAGE step and a
         PAGES DISAGREE tile, because it compared the v2 rule). A row that starts with FINAL shows this page's own
         decision: its v2 rule is analysis - kept in Final_Decisions ("Analysis differs on"), never a step or a
         disagreement. A page that still shows its own verb (1.3.1) is compared as before. Final_Decisions also feeds
         the FINAL DECISION column of Top_10_Investments, Portfolio_Decision and My_Portfolio (31_Final_Decision_
         Column.gs 1.0.0).
  1.6.0: ONE DECISION PER STOCK (owner, 16 Nov 01:01: "different pages ... in the end they should provide the same
         recommendations ... the final decision should be one decision: buy, hold, sell or watchlist or don't
         invest"). Until now each page wrote its own verb and this page listed where they differed: on 16 Nov
         Portfolio_Decision_v2 read SELL NOW on SUPN.US ("stop 33.76 hit": its own trailing rule, run on prices not
         adjusted for the 8.13 USD special dividend of 3 Nov) while the Exit Plan read HOLD. Now every run also
         writes the Final_Decisions tab: ONE row per stock named on any page - each holding, today's picks and
         pipeline, and every seat on either Top 10 page - with ONE decision out of five:
           SELL           the Exit Plan sells (all, or half at a take-profit);
           BUY            an OPEN, funded, verified pick of today's plan (or its order already working at IBKR);
           HOLD           a holding the Exit Plan keeps (its stop, a raise, or a check named in "Do today");
           WATCH          a candidate that is not today's order: waiting for price, cash, a check or the plan;
           DO NOT INVEST  a pick the plan invalidated today (earnings in the window, price under the stop).
         The decision follows the rules of record already in force: the Exit Plan for holdings, the Daily Plan for
         new buys, with the broker capture and the cash as gates. What the other pages' own rules say is kept in
         the row as analysis ("Other pages' own rules", "Analysis differs on") - it never changes the decision.
         The other pages read this tab and show the decision as theirs (Decision Pages v2 1.4.0 first). Section
         "ONE DECISION PER STOCK" on this page shows the same rows. Off with TFB_TAP_FINAL=off (then nothing of
         1.6.0 is written). read_pf_v2 reads the v2 rule from its new "· v2 rule: ..." text, so a v2 page that
         shows the final decision still has its own rule compared.
v1.4.0 (2026-11-13)
  1.4.0: THE RUN IS KEPT IN BIGQUERY FOR THE DASHBOARD (owner, 13 Nov 22:44: "add action plan to the IBKR Dashboard").
         After the live page is written (never for a preview or a dry run), scripts/plan_archive.py appends the run's
         steps (with their chip), the five tiles and the summary line to <dataset>.today_action_plan, so the IBKR
         dashboard shows this page's own words. Off unless TFB_TAP_BQ is on (the workflow maps on); an archive fault
         is reported and never changes or fails the page. The summary line and the tile counts moved into
         day_counts() / summary_line() so the page and the archive share them; the page is unchanged.
  1.3.3: A STOP ALREADY ATTACHED TO A WORKING BUY IS RECOGNISED; NO AMOUNT IN THE RUN LOG (owner, 13 Nov 19:12: "full
         check ... another improvement"). Read on the live page at 19:16 Riyadh: both working buys carried their
         stop as an attached order at IBKR, and the page still said "After it fills, place the stop at ...".
           - when the capture shows a working stop on a placed pick covering the order's shares at the plan's stop
             (within TFB_TAP_STOP_TOL_PCT), the step says the stop is attached; a lower, partial or unpriced stop is
             named as such; no stop keeps the old sentence. Stops on the symbol are counted against shares already
             held first, and only shares stopped at a read price count as protected (Codex P2 x2, #975).
           - the run log is public: a step's sentence is printed without its SAR amounts ("... SAR" -> "(amount on
             the page)"). The page is unchanged.
  1.3.2: A NEW BUY NEEDS A CAPTURE FROM THIS SESSION (owner, 13 Nov 18:33: "other approval you can select the best
         options"; the 13 Nov review asked for one capture-age policy). Holdings and stops keep the 30-hour limit
         (TFB_TAP_IBKR_MAX_AGE_H): a stop protects shares the account already holds. A NEW BUY also needs the capture to
         be at most TFB_TAP_BUY_CAPTURE_MARKET_H (2) market-open hours old - the hours Tadawul or the US market was
         in session since it was taken (consistency_check.open_hours) - because cash and working orders change only
         while a market trades. An older capture gives VERIFY on the buy, with the research levels; a working order
         stays visible. A capture taken overnight therefore still approves a buy before the next open, and the
         hourly capture keeps it current during a session.
  1.3.2: PAGE ALIGNMENT IS AN INTERNAL CONTROL (owner, 13 Nov 18:35). The section is headed "Internal control - page
         alignment (Consistency_Check)", counts "control exception(s)" and shows each control's rule (which page
         rules) after the detail, read from the check's new 'Control rule' column.
  1.3.2: A POSITION OVER THE CAP IS SHOWN, AND IS NOT A PAGE DIFFERENCE (owner, 13 Nov 12:34, on the Consistency_Check
         rows: "need to solve it"). consistency_check 1.2.0 reports a Portfolio_Decision TRIM on a holding above
         'PF: Max Position %' as C12 position cap (status OVER CAP) instead of a C10 mismatch. The page lists that row
         with the differences, does not count it as one, and says OVER THE POSITION CAP in the summary line.
  1.3.1: Action advice requires current source pages and a usable broker capture. Missing custody, a position
         quantity mismatch, or an unpriced external buy reservation gives a VERIFY step with the research levels.
         Working orders remain visible. Ledger cash alone does not approve a new buy.
  1.3.0: THE BROKER'S OWN CASH AND ORDERS, AND A CLEARER PAGE (owner, 13 Nov 11:51: "the action plan should be as per
         the cash available on IBKR ... full review for the action plan formatting").
         BROKER. The page reads the newest read-only IBKR capture (scripts/ibkr_capture.py; the file the scheduled
         tasks write to Drive every hour of the session) when it is at most TFB_TAP_IBKR_MAX_AGE_H hours old (30):
           - cash for the funding check = the capture's cash (the smaller of cash and settled cash), less working BUY
             orders on names that are not today's picks; the workbook's cash ledger is the fallback;
           - each holding's broker stop and the shares it covers come from the capture's working orders, so the page no
             longer says "broker orders not read": a holding with no stop, or one that covers only part of the
             position (DDI, 12 Nov: 120 of 240 shares), gets its own step; a raise the broker already carries is
             not asked for again;
           - a buy whose order is already working at IBKR reads PLACED, with the order's own shares and limit.
         PAGE. A row of five tiles under the title (cash at the broker, today's buys, cash after them, the news gate,
         page alignment); the tab is coloured; section B says where its broker stops come from.
         Nothing here prints a cash amount: the run log names the capture file, its age and two counts.
  1.5.0: ONE ANSWER PER HOLDING (review of 15 Nov, P0 "one holding, several instructions"; owner, 15 Nov: the
         recommendation must be consistent). On 15 Nov this page said "nothing to do today" and PAGES ALIGNED while
         Portfolio_Decision_v2 read "SELL SUPN.US (95 sh)" from an exit latched under its own 2xATR rule, and asked
         for three other stops than the Exit Plan's. The alignment test covered new buys only. Now, with
         TFB_TAP_HOLD_ALIGN = on (default; off = 1.4.0 byte for byte, the two pages are not read):
           - Portfolio_Decision and Portfolio_Decision_v2 are read (optional: a page that cannot be read changes no
             step and is named "not read");
           - a holding the Exit Plan does not sell while another page says SELL or EXIT is an OTHER PAGE step that
             names both readings, the PAGES tile reads DISAGREE and the summary line names the holding;
           - a holding for which Portfolio_Decision_v2 asks for another stop than the Exit Plan's (beyond
             TFB_TAP_STOP_TOL_PCT) reads THIS PAGE LEADS;
           - HOLDINGS ON THE OTHER PAGES (new table under PAGE ALIGNMENT): each such holding with the three readings.
         A TRIM to the position cap stays what 1.3.1 made it: a control exception, not a difference. The Exit Plan
         stays the exit rule of record; nothing here sells, raises or changes an order.
  1.2.0: ALIGNED WITH THE TOP 10 PAGES, THE NEWS GATE AND THE CASH LEDGER (owner, 13 Nov 11:05: "between top investment
         and V2 top investment and today action misalignment need to be matching and aligned to avoid mistake").
         On 13 Nov three pages gave three answers: this page said buy EFC, INSW and AX; Top_10_Investments_v2 read
         EXECUTABLE with a 29-share ticket on TEN (earnings in 6 days - the plan holds it back); the main page sized
         nothing. Two more facts never reached this page: the News & Macro Gate read NO_NEW_ENTRY (Hormuz), and the
         three buys cost about 21,700 SAR against 17,547 SAR of cash. Now:
           - PAGE ALIGNMENT (new section): every name that is a pick here or a sized ticket on either Top 10 page, with
             what each page says and one reading. This page is the order of record.
           - a ticket on a Top 10 page that is not an OPEN pick here becomes a DO NOT BUY step;
           - buys are funded in rank order from the latest _Cash_Snapshot balance; one that does not fit reads
             NOT FUNDED instead of BUY;
           - a News & Macro Gate verdict other than GO, at most TFB_TAP_NEWS_MAX_H hours old (24), is a READ FIRST step
             ahead of the buys (the gate is observe-only: the plan does not obey it yet).
         The four new reads are optional: a tab that cannot be read is named "not read" and changes no step.
  1.1.0: THE PAGE'S DESIGN (owner, 12 Nov 12:07: "this page need to improve formatting ... to get better design").
         Until now the page was a plain grid: one font, no colour, ten equal columns, text running under its
         neighbours. Now:
           - section A shows each step as a card of two rows: a coloured number with the kind of step under it (SELL,
             TAKE PROFIT, RAISE STOP, CONFIRM, REVIEW, BUY), the instruction in bold across the page, and under it
             the levels and the reason;
           - a title bar, a summary band (red when a source is old or was not read), section bands, table headers,
             right-aligned figures, coloured actions / statuses / P-L, sized columns, wrapped text, row lines,
             no gridlines, the title frozen, and the sheet cut to the page's own size;
           - section E in four small tables; a learning-gate row reads as a label and its figures.
         The values are the same copies as before; only their cells in sections A and E moved.
         ONE WRITE: values, looks, merges and sizes go out as a single Sheets batch, applied whole or not at all.
         If Sheets refuses the styled batch for any reason but its quota, the page is written as the plain grid
         (and the run says so) - a formatting fault never costs the day's instructions. TFB_TAP_STYLE=off writes the
         plain grid on purpose.
         PREVIEW: TFB_TAP_PREVIEW=true writes the tab Today_Action_Plan_Preview and leaves the live page alone; the
         next normal run hides that tab.
         EVIDENCE BOARD AGE: the board is rebuilt at most every 6 hours and not overnight, so the 3-hour limit made
         the live page read "OLD SOURCE: Evidence_Board" at 3.1 hours. It now has its own limit,
         TFB_TAP_STALE_EVIDENCE_H (18).
  1.0.2: WAIT AND TRY AGAIN WHEN GOOGLE SHEETS REPORTS ITS PER-MINUTE QUOTA. On 12 Nov 11:04 the Daily Plan and the
         Exit Plan were started together from the workbook menu; both finished in the same second and the two runs
         of this page that followed stopped with "APIError [429]: Quota exceeded for quota metric 'Read requests'"
         (runs 43179925808 and 43179929297; nothing written, the page stayed as it was). A quota answer is now
         followed by a wait of 20, 40, then 65 seconds and another try (TFB_TAP_RETRIES, default 3, 0 = none);
         every other error stops the run at once, as before.
  1.0.1: ONE LINE WHEN THE BROKER ORDERS WERE NOT READ. The first live run (12 Nov 10:42) gave three steps
         "Check the broker stop on X: none was read for it" - the Exit Plan's broker read was stale ("broker orders
         unknown"), while the stops were in place at the broker. When the Exit_Plan page says its broker orders are
         unknown, the page now gives ONE step ("confirm the stops in IBKR against section B") instead of one per
         holding, and section B says "broker orders not read" instead of "no broker stop read".

WHY (owner, 12 Nov 2026 08:59 Riyadh)
    The Daily Plan (new buys) and the Exit Plan (holdings) are two pages, and
    the context that qualifies them sits on two more (Evidence Board,
    Consistency Check). The owner asked for one sheet, "Today Action Plan",
    with clearer instructions that come from the other pages and stay aligned
    with them, and noticed "duplicate" Daily Plan / Exit Plan tabs - those are
    the two ledgers (_Daily_Plan, _Exit_Plan) the pages are built from.

WHAT
    Today_Action_Plan (one tab, rewritten on every run):
      A. DO TODAY   numbered steps, most urgent first: sells, profit-taking and
                    stop changes on holdings, a broker stop that is missing or
                    below the plan's level, then the new buys that are OPEN.
      B. HOLDINGS   every holding: action, the plan's stop, the broker's stop.
      C. NEW BUYS   every pick of today's plan with its status, levels and the
                    Evidence Board's figures.
      D. PIPELINE   the first names waiting, and what they wait for.
      E. CONTEXT    market state, the learning gate, consistency mismatches,
                    and the age of every source page.
    It COPIES: every level and action on it is read from Exit_Plan, _Daily_Plan,
    Evidence_Board and Consistency_Check, and each row names its source, so the
    page cannot disagree with them - a source older than TFB_TAP_STALE_H hours
    is flagged instead. It computes no level of its own.
    The ledger tabs listed in TFB_TAP_HIDE_TABS are hidden (not deleted: they
    hold the history the pages and the forward record are built from).

SAFETY
    Reads four tabs, writes one; with TFB_TAP_BQ on, also appends the run to
    BigQuery (1.4.0). No order is placed, changed or cancelled.
    TFB_TODAY_PLAN = on (default) | off. --dry-run prints and writes nothing.

ENV
    DEFAULT_SPREADSHEET_ID, GOOGLE_SHEETS_CREDENTIALS, TFB_TODAY_PLAN,
    TFB_TAP_STALE_H (3), TFB_TAP_STOP_TOL_PCT (1), TFB_TAP_PIPELINE (5),
    TFB_TAP_HIDE_TABS (_Daily_Plan,_Exit_Plan,_Evidence_Log,_Plan_Publication; "none" = hide none),
    TFB_TAP_RETRIES (3; tries after a Sheets quota answer, 0 = none),
    TFB_TAP_STYLE (on | off = plain grid), TFB_TAP_PREVIEW (false | true = write the preview tab),
    TFB_TAP_STALE_EVIDENCE_H (18), TFB_TAP_ALIGN (on | off), TFB_TAP_HOLD_ALIGN (on | off; 1.5.0), TFB_TAP_NEWS_MAX_H (24),
    TFB_TAP_IBKR_MAX_AGE_H (30), TFB_IBKR_CAPTURE (on | off), TFB_IBKR_CAPTURE_FOLDER_ID,
    TFB_TAP_BUY_CAPTURE_MARKET_H (2; 1.3.2), TFB_TAP_BQ (off | on; 1.4.0), TFB_TAP_BQ_TABLE (today_action_plan),
    TFB_TAP_FINAL (on | off; 1.6.0), TFB_TAP_DAY_ORDER (on | off; 1.7.0), TFB_TAP_SOLD_AT_BROKER (on | off; 1.8.0),
    TFB_TAP_ORDER_SIZE (on | off; 1.10.0), TFB_TAP_PRECUT (on | off; 1.10.0), TFB_TAP_TICKET (on | off; 1.11.0),
    TFB_TAP_STOP_UNDER (on | off; 1.12.0), TFB_TAP_LATE_COPY (on | off; 1.12.1), TFB_TAP_AGREE (on | off; 1.18.0),
    TFB_TAP_CLOSED_MARKET (on | off; 1.18.1),
    TFB_BQ_PROJECT, TFB_BQ_DATASET.
================================================================================
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import math
import json
import os
import re
import sys
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

__version__ = "1.20.3"

UTC = _dt.timezone.utc
SKILL_UNPROVEN = "selection skill unproven: historical and forward validation in progress"   # 1.17.2 [SKILL-UNPROVEN]
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
TAB = "Today_Action_Plan"
PREVIEW_TAB = "Today_Action_Plan_Preview"                    # written instead of TAB when TFB_TAP_PREVIEW is true
WIDTH = 10
DEFAULT_HIDE = "_Daily_Plan,_Exit_Plan,_Evidence_Log,_Plan_Publication"
URGENCY = {"SELL": 0, "TAKE PROFIT": 1, "RAISE STOP": 2, "REVIEW": 3, "CHECK": 4}
_TAB_RE = re.compile(r"^[A-Za-z0-9_ ]{1,60}$")
_TS_RE = re.compile(r"(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})")


def _out(msg: str) -> None:
    print("[today_plan %s] %s" % (__version__, msg), flush=True)


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def _env_num(name: str, default: float, lo: float, hi: float) -> float:
    try:
        v = float(_env(name, str(default)))
    except ValueError:
        return default
    return v if lo <= v <= hi else default


QUOTA_WAITS = (20.0, 40.0, 65.0)                       # seconds; the Sheets quota is counted per minute


def quota_error(e: BaseException) -> bool:
    """True for the Sheets per-minute quota answer (HTTP 429); every other error is not retried."""
    code = getattr(getattr(e, "response", None), "status_code", None)
    s = "%s %s" % (type(e).__name__, e)
    return code == 429 or "[429]" in s or "Quota exceeded" in s or "RESOURCE_EXHAUSTED" in s


def server_transient(e: BaseException) -> bool:
    """1.8.1: True for a passing Sheets server fault (HTTP 500/502/503/504); never a 4xx."""
    code = getattr(getattr(e, "response", None), "status_code", None)
    if str(code) in ("500", "502", "503", "504"):
        return True
    s = "%s %s" % (type(e).__name__, e)
    return any(("[%s]:" % c) in s for c in ("500", "502", "503", "504"))


def with_retry(fn: Callable[[], Any], retries: int, sleep: Callable[[float], None], what: str) -> Any:
    """Run fn; after a quota answer wait and run it again, at most `retries` more times."""
    n = 0
    while True:
        try:
            return fn()
        except Exception as e:  # noqa: BLE001 - re-raised unless it is the quota answer and tries remain
            quota = quota_error(e)
            if n >= retries or not (quota or server_transient(e)):
                raise
            wait = QUOTA_WAITS[min(n, len(QUOTA_WAITS) - 1)]
            n += 1
            _out("Sheets %s while %s: waiting %d s, then try %d of %d"
                 % ("quota reached" if quota else "server fault (%s)" % type(e).__name__, what, wait, n, retries))
            sleep(wait)


def enabled() -> bool:
    return _env("TFB_TODAY_PLAN", "on").lower() not in ("off", "0", "false", "no")


def text(v: Any) -> str:
    return "" if v is None else str(v).strip()


def num(v: Any) -> Optional[float]:
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v) if math.isfinite(float(v)) else None
    try:
        x = float(text(v).replace(",", "").replace("%", "").split(" ")[0])
    except (ValueError, IndexError):
        return None
    return x if math.isfinite(x) else None


def fmt(v: Any, nd: int = 2) -> str:
    x = num(v)
    return "" if x is None else ("{:,.%df}" % nd).format(x)


def cell(row: Sequence[Any], i: Optional[int]) -> Any:
    return row[i] if i is not None and 0 <= i < len(row) else ""


def find_table(values: Sequence[Sequence[Any]], need: Sequence[str], start: int = 0) -> Tuple[Optional[int], Dict[str, int]]:
    """(header row index, {header: column}) of the first row at or after `start` that carries every `need`."""
    rows = list(values)
    for i in range(start, len(rows)):
        cells = [text(c) for c in rows[i]]
        if all(n in cells for n in need):
            return i, {name: cells.index(name) for name in cells if name}
    return None, {}


def page_time(values: Sequence[Sequence[Any]], now: _dt.datetime, rows: int = 3) -> Optional[_dt.datetime]:
    """The latest 'YYYY-MM-DD HH:MM' in the top rows of a page that is not in the future, read as Riyadh time (a page
    header carries its cut time and its last-checked time; the later one is the page's age)."""
    best: Optional[_dt.datetime] = None
    for r in list(values)[:rows]:
        for c in r:
            for m in _TS_RE.finditer(text(c)):
                try:
                    t = _dt.datetime(*[int(x) for x in m.groups()], tzinfo=RIYADH)
                except ValueError:
                    continue
                if t <= now + _dt.timedelta(minutes=5) and (best is None or t > best):
                    best = t
    return best


# ----------------------------------------------------------------------------- #
# Readers (pure)
# ----------------------------------------------------------------------------- #
_HOLDINGS_END = re.compile(r"TODAY'S PLAN PICKS - per-stock levels \(\d+\)$")     # exit_plan.page_rows(): the heading after the table, on every page
EXIT_ACTIONS = ("SELL", "TAKE PROFIT", "RAISE STOP", "REVIEW", "CHECK", "HOLD", "NO RULE")      # exit_plan.ORDER
KEEPS_A_STOP = ("TAKE PROFIT", "RAISE STOP", "REVIEW", "HOLD")                # what is asked for keeps shares under the plan's stop


def holdings_rows(values: Sequence[Sequence[Any]], header: int) -> Tuple[List[Sequence[Any]], bool]:
    """1.19.3 [WHOLE-TABLE] (pure): (the filled rows of the HOLDINGS section, whether its end was found): down to the next section's own heading,
    alone in its row and with that section's header under it.
    Nothing else ends it - no blank row, no symbol with a space, no row of one cell (ChatGPT P1s, 23 Dec: the rows after each of them
    were not seen, and a sale was asked for as if the page had been read whole)."""
    out: List[Sequence[Any]] = []
    rows = list(values)
    for n, r in enumerate(rows[header + 1:], header + 1):
        if _HOLDINGS_END.match(text(cell(r, 0))) and not any(text(c) for c in list(r)[1:]):
            under = [text(c) for c in rows[n + 1]] if n + 1 < len(rows) else []
            if under[:3] == ["Symbol", "Entry", "Plan stop"]:
                return out, True
        if any(text(c) for c in r):
            out.append(r)
    return out, False


def holdings_fault(values: Sequence[Sequence[Any]]) -> str:
    """1.19.3 [WHOLE-TABLE] (pure): "" when the HOLDINGS table is whole: one title that counts its rows, the header right under it with no column
    twice, that many rows, each with a symbol and an action, and the next section's heading; else what is wrong with it."""
    need = ("Symbol", "Qty", "Stop", "Action", "Why")
    h, col = find_table(values, need)
    if h is None:
        return "its HOLDINGS table was not found"
    said = [(n, int(m.group(1))) for n, r in enumerate(values) for m in [re.match(r"HOLDINGS \((\d+)\)$", text(cell(r, 0)))] if m]
    if len(said) != 1:
        return "it has %s HOLDINGS title that counts its rows" % ("no" if not said else "more than one")
    if said[0][0] != h - 1:
        return "its HOLDINGS title does not stand over the header"
    names = [text(c) for c in list(values)[h] if text(c)]
    if len(names) != len(set(names)):
        return "a column of its HOLDINGS table stands twice"
    if find_table(values, need, h + 1)[0] is not None:
        return "it has more than one HOLDINGS table"
    rows, ended = holdings_rows(values, h)
    if not ended:
        return "the end of its HOLDINGS table was not found"
    if sum(1 for r in values if _HOLDINGS_END.match(text(cell(r, 0)))) != 1:
        return "the heading after its HOLDINGS table stands twice"
    syms = [text(cell(r, col.get("Symbol"))).upper() for r in rows]
    if any(not x or x == "SYMBOL" for x in syms):
        return "a row of its HOLDINGS table has no symbol"
    if any(not text(cell(r, col.get("Action"))) for r in rows):
        return "a row of its HOLDINGS table has no action"
    if any(text(cell(r, col.get("Action"))).upper() not in EXIT_ACTIONS for r in rows):
        return "a row of its HOLDINGS table has an action that the Exit Plan does not give"
    if len(rows) != said[0][1]:
        return "its HOLDINGS table counts %d holding(s) and lists %d" % (said[0][1], len(rows))
    return ""


def read_holdings(values: Sequence[Sequence[Any]]) -> List[Dict[str, Any]]:
    """The HOLDINGS table of the Exit_Plan page."""
    h, col = find_table(values, ("Symbol", "Qty", "Stop", "Action", "Why"))
    out: List[Dict[str, Any]] = []
    if h is None:
        return out
    fault = holdings_fault(values)
    rows, ended = holdings_rows(values, h)
    for r in rows:
        sym = text(cell(r, col.get("Symbol"))).upper()
        if not sym or sym == "SYMBOL" or (not ended and not text(cell(r, col.get("Action")))):
            continue                                                # holdings_fault() has seen it, and no holding is sold on such a page
        out.append({"symbol": sym, "table_fault": fault, "name": text(cell(r, col.get("Name"))), "qty": num(cell(r, col.get("Qty"))),
                    "entry": num(cell(r, col.get("Entry"))),
                    "last": num(cell(r, col.get("Live"))) or num(cell(r, col.get("Last close"))),
                    "pl_pct": text(cell(r, col.get("P/L %"))), "stop": price_cell(cell(r, col.get("Stop"))),
                    "was": num(cell(r, col.get("Was"))), "target": num(cell(r, col.get("Target"))),
                    "action": text(cell(r, col.get("Action"))).upper(), "why": text(cell(r, col.get("Why"))),
                    "broker_stop": num(cell(r, col.get("Broker stop"))),
                    # 1.15.0 [STOP-WORD]: the Exit Plan's own word
                    "stop_check": stop_check_word(cell(r, col.get(STOP_WORD_COLUMN)))})
    return out


# 1.16.0 [EXIT-SET] ----------------------------------------------------------------
def exit_set_on() -> bool:
    """1.16.0 [EXIT-SET]: a pick's first target is the Exit Plan's, the TP1 is called a forecast (off = 1.15.0)."""
    return _env("TFB_TAP_EXIT_SET", "on").lower() not in ("off", "0", "false", "no")




def pick_exit_set(p: Dict[str, Any]) -> Optional[Dict[str, float]]:
    """1.16.0 [EXIT-SET] (pure): the Exit Plan's first levels for a pick at the plan's entry - {"entry", "stop",
    "target", "pct"} with target = entry + (entry - stop), its first-target rule (exit_plan.pick_levels: one risk
    unit each side of the entry). None when the plan carries no entry or no stop under it."""
    entry, stop = p.get("entry"), p.get("stop")
    if not entry or not stop or not 0 < stop < entry:
        return None
    return {"entry": entry, "stop": stop, "target": 2 * entry - stop, "pct": (entry - stop) / entry * 100.0}


def exit_set_levels(p: Dict[str, Any]) -> str:
    """1.16.0 [EXIT-SET] (pure): the levels of a pick's buy step - one stop, one first target, and the forecast
    under its own name. "" when the setting is off: build() then leaves the pick without the key and the caller
    writes its 1.15.0 levels. A pick with the key and no exit set (no entry, or no stop under it) gets the forecast
    alone, under its own name."""
    if "exit_set" not in p:
        return ""
    es, forecast = p["exit_set"], ("12-month forecast half-way %s" % fmt(p["tp1"]) if p.get("tp1") else "")
    if not es:
        return forecast or "no stop or target on the plan's row"
    out = ("stop %s · first target %s (one risk unit each side of the entry %s: the Exit Plan's first levels, set "
           "again from the fill price)" % (fmt(es["stop"]), fmt(es["target"]), fmt(es["entry"])))
    return out + (" · " + forecast if forecast else "")


EXIT_SET_NOTE = ("Stop and First target are the Exit Plan's first levels at the plan's entry: one risk unit each side "
                 "of it. Both are set again from the fill price once the buy is recorded. The 12-month forecast's "
                 "levels (half-way and full) are on the Daily_Plan page.")


# 1.15.0 [STOP-WORD] ---------------------------------------------------------------
STOP_WORD_COLUMN = "Stop check"                       # exit_plan 1.13.0: the 17th column (Q) of its HOLDINGS table
_STOP_WORD_RE = re.compile(r"^[A-Z][A-Z ]{1,24}[A-Z]$")
_EXIT_CAPTURE_RE = re.compile(r"IBKR capture of (\d{4}-\d{2}-\d{2} \d{2}:\d{2}) Riyadh")
# The Exit Plan's words, in its own order (exit_plan.STOP_CHECK_WORDS): what each says in this page's words, and the
# tone of the Note cell.
STOP_WORDS: Dict[str, Tuple[str, str]] = {
    "ALIGNED": ("stop in place", "ok"),
    "BROKER TIGHTER": ("broker stop above the plan - the broker sells first", "warn"),
    "BROKER LOOSER": ("broker stop below the plan", "warn"),
    "CONFLICT": ("a broker stop works above the state rule's floor - the broker sells where the plan holds", "bad"),
    "PART COVERED": ("the stop covers part of the shares", "bad"),
    "OVER COVERED": ("stops cover more shares than IBKR holds", "bad"),
    "PRICE NOT READ": ("stop price not read", "warn"),
    "NO STOP": ("no stop at IBKR", "bad"),
    "BY DECISION": ("cash offer, manual sale - no stop asked for", "warn"),
    "SHARES DIFFER": ("stop in place, IBKR's share count is not the plan's", "warn"),
    "SOLD AT BROKER": ("sold at IBKR today - record it in the ledger", "warn"),
    "NOT AT IBKR": ("not at IBKR", "warn"),
    "NOT KNOWN": ("no usable IBKR capture - protection not confirmed", "warn"),
}
_LESS_COVER = frozenset(("NO STOP", "PART COVERED", "OVER COVERED", "PRICE NOT READ", "BROKER LOOSER", "CONFLICT"))      # 1.20.3: readings that no other capture of the same minute answers


def stop_word_on() -> bool:
    """1.15.0 [STOP-WORD]: the Exit Plan's stop-check word is read and shown (off = 1.14.1)."""
    return _env("TFB_TAP_STOP_WORD", "on").lower() not in ("off", "0", "false", "no")


def stop_check_word(value: Any) -> str:
    """1.15.0 [STOP-WORD] (pure): the cell of the Exit Plan's "Stop check" column as a word - capital letters and
    spaces only, so a number, a formula error or a sentence is never taken for one; "" otherwise."""
    word = " ".join(text(value).upper().split())
    return word if _STOP_WORD_RE.match(word) else ""


def exit_capture_at(values: Sequence[Sequence[Any]]) -> str:
    """1.15.0 [STOP-WORD] (pure): the time of the IBKR capture the Exit Plan page read, from its own headline
    ("... broker orders from the IBKR capture of 2026-12-09 14:05 Riyadh"); "" when the page names none."""
    for r in list(values)[:4]:
        for c in r:
            m = _EXIT_CAPTURE_RE.search(text(c))
            if m:
                return m.group(1)
    return ""


_EXIT_AS_OF_RE = re.compile(r"^\s*As of (\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2}) Riyadh\b")


def exit_page_at(values: Sequence[Sequence[Any]], now: _dt.datetime) -> Optional[_dt.datetime]:
    """1.18.1 [CLOSED-MARKET] (pure; ChatGPT P1): the Exit_Plan page's OWN time, the "As of <time> Riyadh" its headline
    begins with. None when the page gives none, one that cannot be read or one in the future - the time of the IBKR
    capture named later in the same line says when the broker was read, not when the page was written."""
    for r in list(values)[:4]:
        for c in r:
            m = _EXIT_AS_OF_RE.match(text(c))
            if m:
                try:
                    t = _dt.datetime(*[int(x) for x in m.groups()], tzinfo=RIYADH)
                except ValueError:
                    return None
                return t if t <= now + _dt.timedelta(minutes=5) else None
    return None


def broker_unknown(values: Sequence[Sequence[Any]]) -> str:
    """The Exit_Plan page's own words when it could not read the broker orders ('broker orders unknown (...)'), else ''."""
    for r in list(values)[:6]:
        for c in r:
            m = re.search(r"broker orders unknown(?: \([^)]*\))?", text(c))
            if m:
                return m.group(0)
    return ""


def read_plan(values: Sequence[Sequence[Any]], today: _dt.date) -> Dict[str, Any]:
    """Today's rows of the Daily Plan ledger: {"date", "cut_at", "quality", "picks", "pipeline", "is_today"}."""
    rows = [list(r) for r in values if r]
    out: Dict[str, Any] = {"date": "", "cut_at": "", "quality": "", "picks": [], "pipeline": [], "is_today": False}
    if not rows:
        return out
    hdr = [text(c) for c in rows[0]]
    if not {"Plan Date", "Kind", "Symbol", "Status"} <= set(hdr):
        return out
    col = {n: hdr.index(n) for n in hdr if n}
    days = sorted({text(cell(r, col["Plan Date"])) for r in rows[1:] if text(cell(r, col["Plan Date"]))})
    if not days:
        return out
    last = days[-1]
    out["date"], out["is_today"] = last, last[:10] == today.isoformat()
    for r in rows[1:]:
        if text(cell(r, col["Plan Date"])) != last:
            continue
        d = {"symbol": text(cell(r, col["Symbol"])).upper(), "name": text(cell(r, col.get("Name"))),
             "rank": num(cell(r, col.get("Rank"))), "ccy": text(cell(r, col.get("Ccy"))),
             "entry": num(cell(r, col.get("Entry"))), "zone_low": num(cell(r, col.get("Zone Low"))),
             "zone_high": num(cell(r, col.get("Zone High"))), "qty": num(cell(r, col.get("Qty"))),
             "stop": num(cell(r, col.get("Stop"))), "tp1": num(cell(r, col.get("TP1"))),
             "score": num(cell(r, col.get("Score"))), "labels": text(cell(r, col.get("Labels"))),
             "waiting": text(cell(r, col.get("Waiting For"))), "status": text(cell(r, col.get("Status"))).upper(),
             "reason": text(cell(r, col.get("Status Reason"))), "price": num(cell(r, col.get("Last Price"))),
             "alloc": num(cell(r, col.get("Alloc SAR")))}
        out["cut_at"] = out["cut_at"] or text(cell(r, col.get("Cut At (Riyadh)")))
        out["quality"] = out["quality"] or text(cell(r, col.get("Cut Quality")))
        kind = text(cell(r, col["Kind"])).upper()
        if d["symbol"] and kind in ("PICK", "PIPELINE"):
            out["picks" if kind == "PICK" else "pipeline"].append(d)
    out["pipeline"].sort(key=lambda d: d["rank"] if d["rank"] is not None else 1e9)
    return out


def read_evidence(values: Sequence[Sequence[Any]]) -> Dict[str, Any]:
    """{"states": [...], "names": {SYMBOL: {...}}, "gate": [[...]]} from the Evidence_Board page."""
    rows = [list(r) for r in values]
    out: Dict[str, Any] = {"states": [], "names": {}, "gate": []}
    h, col = find_table(rows, ("Market", "Above 50-day avg", "State"))
    if h is not None:
        for r in rows[h + 1:]:
            if not text(cell(r, col["Market"])):
                break
            out["states"].append({"market": text(cell(r, col["Market"])), "bars_to": text(cell(r, col.get("Bars to"))),
                                  "above50": text(cell(r, col["Above 50-day avg"])), "state": text(cell(r, col["State"])),
                                  "all_up": text(cell(r, col.get("After this state: all names up"))),
                                  "weeks": text(cell(r, col.get("Weeks seen")))})
    h, col = find_table(rows, ("Symbol", "Shadow score", "Chance up, 21 bars"))
    if h is not None:
        for r in rows[h + 1:]:
            raw = text(cell(r, col["Symbol"]))
            if not raw:
                break
            out["names"][raw.split(" ")[0].upper()] = {"shadow": text(cell(r, col["Shadow score"])),
                                                       "chance": text(cell(r, col["Chance up, 21 bars"])),
                                                       "basis": text(cell(r, col.get("Based on")))}
    for i, r in enumerate(rows):
        if text(cell(r, 0)).startswith("6. LEARNING GATE"):
            for g in rows[i + 1:i + 9]:
                cells = [text(c) for c in g[:6]]
                if not any(cells):
                    break
                out["gate"].append(cells)
            break
    return out


def read_consistency(values: Sequence[Sequence[Any]]) -> List[Dict[str, str]]:
    """Rows of the Consistency_Check page whose status is MISMATCH, STALE or (1.3.1) OVER CAP."""
    h, col = find_table(values, ("Check", "Status", "Detail"))
    out: List[Dict[str, str]] = []
    if h is None:
        return out
    for r in list(values)[h + 1:]:
        st = text(cell(r, col["Status"])).upper()
        if st in ("MISMATCH", "STALE", "OVER CAP"):
            item = {"check": text(cell(r, col["Check"])), "status": st, "detail": text(cell(r, col["Detail"]))}
            rule = text(cell(r, col.get("Control rule"))) if col.get("Control rule") is not None else ""
            if rule:                                                # 1.3.2: which page rules
                item["rule"] = rule
            out.append(item)
    return out


# ----------------------------------------------------------------------------- #
# 1.2.0 [ALIGN]: the Top 10 pages, the news gate, the cash ledger (pure)
# ----------------------------------------------------------------------------- #
PEG = 3.75
NEWS_TAB, CASH_TAB = "_News_Gate", "_Cash_Snapshot"
NEWS_NAMES_TAB = "_News_Gate_Names"                              # 1.19.2 [NEWS-WORD]: news_macro_gate 1.16.0
T10_TAB, V2_TAB = "Top_10_Investments", "Top_10_Investments_v2"
HR_TAB, HR_RANGE = "Holding_Read", "A1:L60"                                        # 1.8.0
OFFER_READ = "PINNED BY AN OFFER"


def sold_on() -> bool:
    """1.8.0: a holding the broker sold today reads SOLD AT IBKR (off = the 1.7.1 'absent from the capture' check)."""
    return _env("TFB_TAP_SOLD_AT_BROKER", "on").lower() not in ("off", "0", "false", "no")


def keep_decision_on() -> bool:
    """1.13.0 [KEEP-DECISION]: a source that is only old keeps the Exit Plan's sale as the decision (off = 1.12.1)."""
    return _env("TFB_TAP_KEEP_DECISION", "on").lower() not in ("off", "0", "false", "no")


def kept_sale(h: Dict[str, Any]) -> bool:
    """1.13.0 [KEEP-DECISION]: the holding's review reason is only the age of a source (build() says so), its Exit
    Plan action is a sale, it is listed in the US (the session table read is the US one) and the sale is not the
    owner's manual decision under a cash offer."""
    if one_share_half(h):                                           # 1.19.0 [SALE-QTY]: no half, so no sale to keep
        return False
    return bool(h.get("review_reason") and h.get("review_kind") == "age" and h.get("action") in ("SELL", "TAKE PROFIT")
                and text(h.get("symbol")).upper().endswith(".US") and not offer_manual(h) and keep_decision_on())


def closed_market_on() -> bool:
    """1.18.1 [CLOSED-MARKET]: TFB_TAP_CLOSED_MARKET = on (default; also an unknown word) | off (= 1.18.0)."""
    return _env("TFB_TAP_CLOSED_MARKET", "on").lower() not in ("off", "0", "false", "no")


def us_shut_since(at: Optional[_dt.datetime], now: _dt.datetime) -> bool:
    """1.18.1 [CLOSED-MARKET] (pure): `at` is known, no part of a regular US session lies between it and `now`, and none
    is open now - from the opening minute itself, the reading of exit_plan.us_session_open()."""
    from scripts import exit_plan  # noqa: PLC0415 - one reading of an open session
    return bool(at is not None and not us_traded_between(at, now) and not exit_plan.us_session_open(now))


def _broker_key(symbol: Any) -> str:
    """The name under which the Exit Plan's reading of the capture (broker_evidence) keeps a holding's stops."""
    from scripts import exit_plan  # noqa: PLC0415 - one spelling
    return exit_plan._plain_key(symbol)


def closed_market_ok(h: Dict[str, Any], broker: Dict[str, Any], ev: Optional[Dict[str, Any]], tol_pct: float) -> bool:
    """1.18.1 [CLOSED-MARKET] (pure; ChatGPT P1): this HOLD is protected at IBKR exactly as the plan has it, so an old
    Exit_Plan page is no reason to look at it before the next session: a US listing, the same shares there, one
    confirmed stop cover on exactly those shares at the plan's stop (within the tolerance on either side), ALIGNED by
    the Exit Plan's own rule on the capture read here, a known price above the plan's stop and every trigger there, and
    nothing uncertain - an order without a symbol, a stop not confirmed or not priced, a tender offer, a decision of the
    owner's. Anything not
    known is not matched."""
    qty, stop, cover, bs = h.get("qty"), h.get("stop"), h.get("broker_cover"), h.get("broker_stop")
    if h.get("action") != "HOLD" or not text(h.get("symbol")).upper().endswith(".US") or not broker.get("used"):
        return False
    if custody_differs(h, True) or not qty or not stop or cover is None or bs is None:
        return False
    if broker.get("unread") or h.get("offer") or h.get("owner") or h.get("rows_of_it") or h.get("table_fault") or unsure_text(h):
        return False
    # the price must be known and above the plan's stop AND every trigger at the broker: the tolerance between the two
    # stops says they are one stop, never that a price between them is above it (ChatGPT P1 on 7cd84c60)
    last = h.get("last")
    triggers = [px for px, _q in ((ev or {}).get("stops") or {}).get(_broker_key(h["symbol"])) or []]
    if last is None or not triggers or any(px is None for px in triggers) or not last > max([stop, bs] + triggers) > 0:
        return False
    if abs(cover - qty) > 1e-6 or abs(bs - stop) > stop * tol_pct / 100.0 or stop_state(h, tol_pct) != "ok":
        return False
    return (own_stop_word(h, ev, tol_pct) == "ALIGNED"
            and (h.get("stop_seen") or h.get("stop_own") or "ALIGNED") == "ALIGNED")          # the word the page shows


_PRICE_CELL = re.compile(r"(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?$")


def price_cell(v: Any) -> Optional[float]:
    """1.19.3 [STOP-READ] (pure): a price as the Exit Plan writes it - the whole cell is one number, its commas stand between thousands - that is
    still above zero with two decimals; else None ("35,74" was read as 3,574, "35.74%" and "35.74 unknown" as 35.74)."""
    x = v if isinstance(v, (int, float)) and not isinstance(v, bool) else float(text(v).replace(",", "")) if _PRICE_CELL.match(text(v)) else None
    return float(x) if x is not None and math.isfinite(x) and round(x, 2) > 0 else None


EXIT_NOT_READ = "NOT READ - "                                                    # exit_plan.EVIDENCE (1.16.0): the row's calculation was not given


def exit_not_read(h: Dict[str, Any]) -> str:
    """1.20.1 [NOT-READ] (pure): what the Exit Plan says it did not read for this row, or "". Such a row reads CHECK and its Why carries a
    sentence "NOT READ - <what> - <what follows>": the first of the Why, or - on a row another note opens - one that follows a '; '. The
    sentence itself carries no ';', and its last ' - ' stands before what follows."""
    why = text(h.get("why"))
    at = 0 if why.startswith(EXIT_NOT_READ) else why.find("; " + EXIT_NOT_READ)
    if h.get("action") != "CHECK" or at < 0:
        return ""
    said = why[at:].lstrip("; ")[len(EXIT_NOT_READ):].split("; ")[0]
    return said.rsplit(" - ", 1)[0].strip()


def cover_words(h: Dict[str, Any]) -> str:
    """1.20.1 [NOT-READ] (pure): what the broker's capture says of the shares and their confirmed stops when they do not match, or "" -
    said on a holding whose level is not known, where no stop can be held against a price. The shares are the ones IBKR holds
    (broker_qty), not the workbook's: an order covers shares at the broker. With a capture that confirms nothing now
    (cover_unknown: the Exit Plan's own rule on the capture this page read, exit_plan.broker_evidence) no stop is called confirmed."""
    unknown = text(h.get("cover_unknown"))
    if unknown:
        return "which stop orders work at IBKR is not known (%s)" % unknown
    cover, qty = h.get("broker_cover"), h.get("broker_qty") if h.get("broker_qty") is not None else h.get("qty")
    if cover is None or not qty:
        return ""
    if cover <= 1e-9:
        return "no stop order is confirmed working at IBKR on the %s shares held there" % fmt(qty, 0)
    if cover < qty - 1e-6:
        return "the confirmed stop at IBKR covers %s of the %s shares held there, and %s have none" % (fmt(cover, 0), fmt(qty, 0), fmt(qty - cover, 0))
    if cover > qty + 1e-6:
        return "the stop orders at IBKR cover %s shares and %s are held there, %s more than it holds" % (fmt(cover, 0), fmt(qty, 0), fmt(cover - qty, 0))
    return ""


def row_fault(h: Dict[str, Any]) -> str:
    """1.19.3 [STOP-READ] (pure): why what this row asks for cannot be done as it stands, or "". A cash offer whose sale is the owner's manual
    decision needs no stop and allows no sale of the rule; any other offer changes nothing here."""
    act, om = h.get("action"), offer_manual(h)
    if exit_not_read(h):                                                        # 1.20.1 [NOT-READ]
        cover = cover_words(h)
        return "the Exit Plan gave no action because it did not read %s%s" % (exit_not_read(h), ", and %s" % cover if cover else "")
    if om:
        return "a cash offer stands on it and its sale is your manual decision, but its row on the Exit Plan asks for a sale" if act in ("SELL", "TAKE PROFIT") else ""
    if act in KEEPS_A_STOP and price_cell(h.get("stop")) is None:
        return "its row on the Exit Plan has no stop that can be read"
    if act == "TAKE PROFIT" and stop_under_on() and under_stop(h):
        return "its price %s is at or under the stop %s that the shares left after the half sale are to keep: placed now, that stop sells them too" % (fmt(h.get("last")), fmt(h.get("stop")))
    return ""


def mark_two_rows(holdings: Sequence[Dict[str, Any]]) -> None:
    """1.19.3 [TWO-ROWS]: "rows_of_it" on every holding whose security stands on more than one row of the page. The broker knows the shares, the
    stop and the cover of a security, not of a row, so no row can be held against them. A row without a rule is of that
    security too: it is held and verified with the others."""
    def words(h: Dict[str, Any]) -> set:
        """1.20.3: by the word of the security, and by the letters alone: a row whose symbol is mistyped is still a second row of it."""
        return {_broker_key(h["symbol"]), "-".join(x for x in re.split(r"[^A-Z0-9]+", re.sub(r"\.US$", "", text(h["symbol"]).upper())) if x)}

    seen: Dict[str, int] = {}
    for h in holdings:
        for w in words(h):
            seen[w] = seen.get(w, 0) + 1
    for h in holdings:
        h.pop("rows_of_it", None)
        n = max(seen[w] for w in words(h))
        if n > 1:
            h["rows_of_it"] = n
            if h.get("action") == "NO RULE":
                h["action"] = "HOLD"


def custody_differs(h: Dict[str, Any], broker_used: bool) -> bool:
    """1.13.0 [KEEP-DECISION] (Codex P2, #1194): a capture that was read disagrees with the plan's book on this
    holding - absent from it, or another quantity. Such a holding is never "only old": it reads HOLD - Verify."""
    if not broker_used:
        return False                                                # no capture applied: nothing to compare
    if h.get("at_broker") is False:
        return True
    qty, held = h.get("qty"), h.get("broker_qty")
    return qty is None or held is None or abs(qty - held) > 1e-6


def kept_sale_text(h: Dict[str, Any], named: bool) -> str:
    """The words of a kept sale: what the Exit Plan asked for, then what has to be checked first."""
    qty = h.get("qty") or 0
    of = " of %s" % h["symbol"] if named else ""
    if h["action"] == "SELL":
        what = "Sell all %s%s" % ("%s shares" % fmt(qty, 0) if qty else "the position", of)
    else:
        half = int(qty // 2) if qty else 0
        what = "Sell half%s (%s)" % (of, "%d shares" % half if half else "half the position")
        if half:                                                    # 1.19.0 [SALE-QTY]
            what += " and keep the stop on the %d that remain" % (qty - half)
    return "%s - after verifying it at IBKR: %s.%s" % (what, h["review_reason"], _also_listed(h["symbol"], sales_there(h)))      # 1.20.3


# 1.14.0 [OWNER-HOLD] ---------------------------------------------------------------
OWNER_TAB = "Owner_Decisions"
OWNER_HEAD = ["Symbol", "Decision", "Reason", "Decided On", "Review By", "Price At Decision"]
OWNER_RANGE = "A1:F300"


def owner_hold_mode() -> str:
    """1.14.0: TFB_TAP_OWNER_HOLD = on (default; also an unknown word) | observe | off (= 1.13.0)."""
    v = _env("TFB_TAP_OWNER_HOLD", "on").lower()
    return "off" if v in ("off", "0", "false", "no") else ("observe" if v == "observe" else "on")


def read_owner_decisions(values: Sequence[Sequence[Any]]) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, int]]:
    """({SYMBOL: its HOLD row}, counts) from the Owner_Decisions tab. A row needs a symbol, a decision and a Decided On
    date; the newest Decided On of a symbol wins (a later row on the same date wins a tie), and only a newest row that
    reads HOLD holds - a later row with another decision ends an earlier hold (Codex P2 on #1198)."""
    from scripts.daily_plan import parse_date  # noqa: PLC0415
    h, col = find_table(values, ("Symbol", "Decision", "Decided On"))
    latest: Dict[str, Dict[str, Any]] = {}
    counts = {"rows": 0, "ignored": 0, "other": 0}
    if h is None:
        return {}, counts
    for r in list(values)[h + 1:]:
        sym = text(cell(r, col.get("Symbol"))).upper()
        if not sym:
            continue
        counts["rows"] += 1
        dec = text(cell(r, col.get("Decision"))).upper()
        day = parse_date(cell(r, col.get("Decided On")))
        if not dec or day is None or " " in sym:
            counts["ignored"] += 1
            continue
        row = {"decision": dec, "decided": day, "review": parse_date(cell(r, col.get("Review By"))),
               "reason": text(cell(r, col.get("Reason"))), "price": num(cell(r, col.get("Price At Decision")))}
        if sym not in latest or day >= latest[sym]["decided"]:
            latest[sym] = row
    out: Dict[str, Dict[str, Any]] = {}
    for sym, row in latest.items():
        if row.pop("decision") == "HOLD":
            out[sym] = row
        else:
            counts["other"] += 1
    return out, counts


def owner_state(h: Dict[str, Any], row: Optional[Dict[str, Any]], today: _dt.date, mode: str, max_days: float,
                max_loss: float) -> Optional[Dict[str, Any]]:
    """1.14.0: the owner's row as it stands today for a holding whose decision would be the Exit Plan's sale -
    {"state": "active" | "ended" | "lapsed", "mode", "decided", "until", "capped", "reason", "price", "loss"} -
    or None (no row, a row not yet in force, mode off, or a decision that is not the rule's sale anyway)."""
    if mode == "off" or not row or h.get("action") not in ("SELL", "TAKE PROFIT") or h.get("sold_at_broker"):
        return None
    if offer_manual(h) or (h.get("review_reason") and not kept_sale(h)):
        return None                                                 # not the rule's sale: HOLD - Verify, or the offer
    decided = row["decided"]
    if decided > today:
        return None
    limit = decided + _dt.timedelta(days=int(max_days))
    until = min(row["review"], limit) if row.get("review") and row["review"] >= decided else limit
    loss = num(h.get("pl_pct"))
    out = {"mode": mode, "decided": decided, "until": until, "capped": bool(row.get("review") and row["review"] > limit),
           "reason": row.get("reason") or "", "price": row.get("price"), "loss": loss,
           "state": "active"}
    if loss is not None and loss <= -max_loss:
        out["state"] = "lapsed"
    elif today > until:
        out["state"] = "ended"
    return out


def owner_floor(h: Dict[str, Any], max_loss: float) -> Optional[float]:
    entry = h.get("entry")
    return round(entry * (1.0 - max_loss / 100.0), 2) if entry else None


def owner_hold_text(h: Dict[str, Any], oh: Dict[str, Any], named: bool, max_loss: float) -> str:
    """The words of an owner's hold: the decision, its reason and date, what the rule reads, the stop to keep."""
    of = " %s" % h["symbol"] if named else ""
    floor = owner_floor(h, max_loss)
    return ("Hold%s by your decision of %s, until %s%s: %s. The Exit Plan reads %s - its sale is set aside until then. "
            "Keep a stop working at IBKR at or above %s: at a loss of %g%% the hold ends and the sale returns." % (
                of, oh["decided"].isoformat(), oh["until"].isoformat(), " (capped at the limit)" if oh["capped"] else "",
                oh["reason"] or "no reason written", h["action"],
                fmt(floor) if floor else "the loss limit's price", max_loss))


def owner_measure(h: Dict[str, Any], oh: Dict[str, Any]) -> str:
    """The result of the choice so far: the price at the decision against the last price."""
    p0, p1 = oh.get("price"), h.get("last")
    if p0 and p1:
        return "since the decision of %s: %s -> %s (%+.1f%% against selling then)" % (
            oh["decided"].isoformat(), fmt(p0), fmt(p1), (p1 / p0 - 1.0) * 100.0)
    return "the price at the decision is not recorded: add it to Owner_Decisions to measure the hold"


def owner_note(h: Dict[str, Any], oh: Dict[str, Any], max_loss: float) -> str:
    """The note on a sale the owner's row no longer holds, or holds only in observe."""
    if oh["state"] == "lapsed":
        return "Your hold of %s has ended: the loss from the entry (%s%%) reached the %g%% limit, so the Exit Plan's " \
               "sale is the decision again." % (oh["decided"].isoformat(), fmt(oh["loss"], 1), max_loss)
    if oh["state"] == "ended":
        return "Your hold of %s ended on %s: the Exit Plan's sale is the decision again (write a new row in %s to hold " \
               "longer)." % (oh["decided"].isoformat(), oh["until"].isoformat(), OWNER_TAB)
    return "[observe] %s holds it until %s by your decision of %s (%s); with TFB_TAP_OWNER_HOLD=on it would read " \
           "HOLD." % (OWNER_TAB, oh["until"].isoformat(), oh["decided"].isoformat(), oh["reason"] or "no reason written")


def owner_holding(h: Dict[str, Any]) -> bool:
    oh = h.get("owner")
    return bool(oh and oh["state"] == "active" and oh["mode"] == "on")


def offers_on() -> bool:
    """1.9.0: the offers registry (config/corporate_offers.json) is read (off = 1.8.2)."""
    return _env("TFB_TAP_OFFERS", "on").lower() not in ("off", "0", "false", "no")


def offer_book(offers: Sequence[Dict[str, Any]], symbols: Sequence[str], today: _dt.date) -> Dict[str, Dict[str, Any]]:
    """1.9.0: {SYMBOL: its standing offer} for the holdings that have one in the registry on `today`."""
    from core import corporate_offers as co  # noqa: PLC0415 - stdlib only
    out: Dict[str, Dict[str, Any]] = {}
    for sym in symbols:
        o = co.standing(offers, sym, today)
        if o:
            out[text(sym).upper()] = o
    return out


def offer_manual(h: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """1.9.0: the holding's standing offer when its sale is the owner's manual decision, else None."""
    o = h.get("offer_info")
    return o if o and o.get("sale") == "manual" else None


def offer_until(o: Dict[str, Any]) -> str:
    return "%s until %s" % (fmt(o["price"]), o["expires"].isoformat())


def read_offers(values: Sequence[Sequence[Any]]) -> List[str]:
    """1.8.0: the holdings whose Holding_Read next-session read is PINNED BY AN OFFER (a cash tender or merger stands)."""
    hi, col = find_table(values, ("Symbol", "Next session read"))
    if hi is None:
        return []
    out = []
    for r in values[hi + 1:]:
        sym = text(cell(r, col["Symbol"])).upper()
        if sym and text(cell(r, col["Next session read"])).upper().startswith(OFFER_READ):
            out.append(sym)
    return out


def _stamp(s: str, after: str = "") -> str:
    """The first 'YYYY-MM-DD HH:MM' in s (after the word `after` when given), or ''."""
    if after:
        if after not in s:
            return ""
        s = s[s.index(after):]
    m = _TS_RE.search(s)
    return "%s-%s-%s %s:%s" % m.groups() if m else ""


def _squash(v: Any) -> str:
    """Cell text with every run of white space (a line break inside a header cell, a no-break space) as one space."""
    return " ".join(text(v).replace("\u00a0", " ").split())


def _header(rows: Sequence[Sequence[Any]], need: Sequence[str]) -> Tuple[Optional[int], Dict[str, int]]:
    """find_table on squashed header text: the live pages break header cells over two lines."""
    for i, r in enumerate(rows):
        cells = [_squash(c) for c in r]
        if all(n in cells for n in need):
            col: Dict[str, int] = {}
            for j, name in enumerate(cells):
                if name and name not in col:
                    col[name] = j
            return i, col
    return None, {}


def read_top10(values: Sequence[Sequence[Any]]) -> Dict[str, Any]:
    """The main Top 10 page: {"read", "banner", "built", "seats": {SYMBOL: {"ticket", "shares", "seat"}}}.
    A seat is a ticket when both its Ticket SAR and its Shares are above zero."""
    rows = [list(r) for r in values]
    out: Dict[str, Any] = {"read": False, "banner": "", "built": "", "seats": {}}
    h, col = _header(rows, ("Rank", "Symbol", "Ticket SAR", "Shares"))
    if h is None:
        return out
    out["read"] = True
    out["banner"] = " ".join(_squash(c) for c in rows[h - 1] if text(c)) if h else ""
    for r in rows[:4]:
        for c in r:
            out["built"] = out["built"] or _stamp(text(c), "Last run")
    for r in rows[h + 1:]:
        sym = text(cell(r, col["Symbol"])).upper()
        if not sym:
            break
        out["seats"][sym] = {"ticket": num(cell(r, col["Ticket SAR"])) or 0.0, "shares": num(cell(r, col["Shares"])) or 0.0,
                             "seat": text(cell(r, col.get("Funds From"))) or text(cell(r, col.get("Stability")))}
    return out


def read_top10_v2(values: Sequence[Sequence[Any]]) -> Dict[str, Any]:
    """The v2 Top 10 page, in the same shape as read_top10 (its headline is the banner). The page has two forms:
    with the engine's tickets its columns read "Alloc SAR" / "Buy qty"; without one they read "Preview SAR" /
    "Preview qty" - a research sizing, kept as seat["preview"] and never counted as a ticket."""
    rows = [list(r) for r in values]
    out: Dict[str, Any] = {"read": False, "banner": "", "built": "", "seats": {}}
    sar, qty = "Alloc SAR", "Buy qty"
    h, col = _header(rows, ("Symbol · name", "Seat status", sar, qty))
    if h is None:
        sar, qty = "Preview SAR", "Preview qty"
        h, col = _header(rows, ("Symbol · name", "Seat status", sar, qty))
    if h is None:
        return out
    preview = sar.startswith("Preview")
    out["read"] = True
    # 1.11.0 [MIRROR]: with the final decisions on, the page's Alloc SAR / Buy qty are THIS page's order, copied back
    out["mirror"] = not preview and any(MIRROR_MARK in text(c).upper() for r in rows[:h] for c in r)
    top = [text(c) for c in (rows[0] if rows else []) if text(c)]
    out["banner"] = top[1] if len(top) > 1 else ""
    out["built"] = _stamp(" ".join(top), "page built")
    for r in rows[h + 1:]:
        name = text(cell(r, col["Symbol · name"]))
        if not name:
            break
        a, q = num(cell(r, col[sar])) or 0.0, num(cell(r, col[qty])) or 0.0
        seat = {"ticket": 0.0 if preview else a, "shares": 0.0 if preview else q, "seat": text(cell(r, col["Seat status"]))}
        if preview and a > 0 and q > 0:
            seat["preview"] = (a, q)
        out["seats"][name.split("·")[0].strip().upper()] = seat
    return out


MIRROR_MARK = "ONE DECISION PER STOCK"                           # 27_Decision_Pages_v2 1.4.0's status line


NEWS_VERDICTS = ("GO", "CAUTION", "NO_NEW_ENTRY")                  # scripts/news_macro_gate.evaluate


def read_news_gate(values: Sequence[Sequence[Any]], now: _dt.datetime, names: Sequence[Sequence[Any]] = ()) -> Dict[str, Any]:
    """The latest row of the _News_Gate tab, and what that run knows about each company (the row of _News_Gate_Names with its
    id and its time): {"read", "verdict", "drivers", "at", "age_h", "fault", "companies"}.
    1.19.2 [NEWS-WORD]: the latest row counts, whole or not - an earlier GO never stands in for it. "fault" is why it is no
    evidence ("" = it is); age_h is None without a real time and for one after `now`; "companies" is None when that run
    left no record of the names (then no company is known to be clear)."""
    rows = [list(r) for r in values if any(text(c) for c in r)]
    out: Dict[str, Any] = {"read": False, "verdict": "", "drivers": "", "at": "", "age_h": None, "fault": "the news gate was not read", "companies": None}
    h, col = find_table(rows, ("Run At (Riyadh)", "Verdict"))
    if h is None or len(rows) <= h + 1:
        return out
    r = rows[-1]
    v, run, when = text(cell(r, col["Verdict"])).upper(), text(cell(r, col.get("Run ID"))), text(cell(r, col["Run At (Riyadh)"]))
    out.update({"read": bool(v), "verdict": v, "drivers": text(cell(r, col.get("Drivers"))), "at": _stamp(when),
                "fault": "" if v in NEWS_VERDICTS else "the news gate's latest row has no verdict"})
    try:
        t = _dt.datetime.strptime(when if re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d", when) else "", "%Y-%m-%d %H:%M:%S").replace(tzinfo=RIYADH)
    except ValueError:                                              # no time, or no such day
        t = None
    if t is not None and t <= now:
        out["age_h"] = (now - t).total_seconds() / 3600.0
    elif not out["fault"]:
        out["fault"] = "the news gate's latest row has no usable time" if t is None else "the news gate's latest row is dated after this run"
    out["companies"] = _news_companies(names, run, when, text(cell(r, col.get("Names Record"))))
    return out


def _news_companies(names: Sequence[Sequence[Any]], run: str, at: str, sha: str) -> Optional[Dict[str, Any]]:
    """1.19.2 (pure): the record that the gate's run `run` left about the companies, or None: not that run's, not the text whose digest
    the gate's row carries, or not whole. {"checked": set, "filings": set, "blocks": {symbol: [reason]}, "names_read", "news": {symbol:
    {source: articles about it}}, "news_failed": {symbol: [source]}}."""
    def once(pairs: List[Tuple[str, Any]]) -> Dict[str, Any]:
        if len({k for k, _v in pairs}) != len(pairs):
            raise ValueError("a key twice")
        return dict(pairs)
    rows = [list(r) for r in names if r]
    h, col = find_table(rows, ("Run ID", "Record"))
    if h is None or not run or not at or not sha:
        return None
    mine = [r for r in rows[h + 1:] if text(cell(r, col["Run ID"])) == run and text(cell(r, col.get("Run At (Riyadh)"))) == at]
    if len(mine) != 1 or hashlib.sha256(str(cell(mine[0], col["Record"]) or "").encode("utf-8")).hexdigest() != sha:
        return None
    try:
        d = json.loads(str(cell(mine[0], col["Record"])), object_pairs_hook=once)
        if not all(isinstance(d[k], dict) for k in ("news", "news_failed", "blocks")):
            return None
        checked, filings = _names_once(d["checked"]), _names_once(d["filings_read"])
        news, failed, blocks = [{s: d[k][full] for full, s in zip(d[k], _names_once(list(d[k])))} for k in ("news", "news_failed", "blocks")]
        if (d["format"] != "2" or type(d["names_read"]) is not bool or not {*filings, *news, *failed} <= {*checked}
                or not all(isinstance(x, list) and x and all(isinstance(w, str) for w in x) for x in blocks.values())
                or not all(isinstance(x, dict) and {*x} <= NEWS_SOURCES and all(type(n) is int and n >= 0 for n in x.values()) for x in news.values())
                or not all(isinstance(x, list) and len({*x}) == len(x) and {*x} <= NEWS_SOURCES and not {*x} & {*news.get(s, {})} for s, x in failed.items())):
            return None
    except (ValueError, KeyError, TypeError):
        return None
    return {"checked": set(checked), "filings": set(filings), "names_read": d["names_read"], "news": news, "news_failed": failed,
            "blocks": {s: [text(w) for w in x] for s, x in blocks.items()}}


def _names_once(names: Any) -> List[str]:
    """The names of one list of the record without their .US; ValueError for one that is no text or stands twice."""
    if not isinstance(names, list) or not all(isinstance(x, str) and x for x in names) or len({_bare(x) for x in names}) != len(names):
        raise ValueError("a name twice")
    return [_bare(x) for x in names]


NEWS_SOURCES = frozenset(("google_news", "bing_news", "finnhub", "marketaux", "eodhd_news", "yahoo_rss", "gdelt"))      # news_macro_gate.COMPANY_SOURCES less the SEC
NEWS_SOURCES_LEAST = 2                                              # 1.19.2: company news beside the SEC's filings, from sources with an article about the company


def news_covered(news: Dict[str, Any], symbol: Any) -> List[str]:
    """1.19.2 (pure): [] when the run looked at this company well enough for a GO to speak of it, else why not: it was on the run's list, its
    SEC filings were read, and NEWS_SOURCES_LEAST sources gave news of it. A search that found none is said apart from one that failed."""
    c, s = news.get("companies"), _bare(symbol)
    if c is None:
        return ["the news gate left no whole record of the companies it checked"]
    if not c["names_read"]:
        return ["the news gate could not read its list of companies"]
    if s not in c["checked"]:
        return ["the news gate did not look at this company"]
    out = [] if s in c["filings"] else ["the news gate did not read this company's SEC filings"]
    found = c["news"].get(s, {})
    n = sum(1 for x in found.values() if x)
    if n < NEWS_SOURCES_LEAST:
        none, bad = sorted(k for k, x in found.items() if not x), sorted(c["news_failed"].get(s, []))
        out.append("%d of the %d news sources needed had news of this company in 72 h (searched, no match: %s; failed: %s)" % (
            n, NEWS_SOURCES_LEAST, ", ".join(none) or "none", ", ".join(bad) or "none"))
    return out


def news_reach(news: Dict[str, Any], picks: Sequence[Any]) -> Tuple[int, int]:
    """1.19.2 (pure): (companies a GO speaks of, companies it should speak of): those the run looked at and today's open picks."""
    c = news.get("companies")
    every = {_bare(x) for x in picks} | (c["checked"] if c else set())
    return sum(1 for x in every if not news_covered(news, x)), len(every)


def _bare(s: Any) -> str:
    return re.sub(r"\.US$", "", text(s).upper())


def news_current(news: Dict[str, Any], max_h: float) -> bool:
    """1.19.2 [NEWS-WORD] (pure): the latest row is evidence, and its time is known, not in the future and inside the limit."""
    return bool(news.get("read") and not news.get("fault") and news.get("age_h") is not None and news["age_h"] <= max_h)


NEWS_BLOCK = "news gate BLOCK on this company: "


def news_checks(news: Dict[str, Any], symbol: Any, max_h: float) -> List[str]:
    """1.19.2 [NEWS-WORD] (pure): what the news gate says against a purchase of `symbol`, and what it does not know."""
    if not news_current(news, max_h):
        return [news.get("fault") or "the news gate is not current (%s)" % ("no usable time" if news.get("age_h") is None else "%.0f h old" % news["age_h"])]
    out = [] if news.get("verdict") == "GO" else ["news gate %s" % text(news.get("verdict")).replace("_", " ")]
    blocks = (news.get("companies") or {}).get("blocks", {}).get(_bare(symbol), [])
    return out + [NEWS_BLOCK + "%s" % (why[:160] or "no reason recorded") for why in blocks] + news_covered(news, symbol)


def news_said(step: Dict[str, Any], said: Sequence[str]) -> None:
    """1.19.2 [NEWS-WORD]: a pick's step without a paper line. Its instruction stays; a BLOCK on the company follows it, the rest goes to its reasons."""
    block = [x for x in said if x.startswith(NEWS_BLOCK)]
    rest = [x for x in said if x not in block]
    if block:
        step["do"] += " %s. It is observe-only: no order changes for it, the decision is yours." % ("; ".join(block)[:1].upper() + "; ".join(block)[1:])
    if rest:
        step["why"] = "; ".join(x for x in (step.get("why"), "news gate (observe-only): " + "; ".join(rest)) if x)


def orders_words(sym: str, orders: Sequence[Tuple[Optional[float], float]], day_part: float) -> str:
    """1.19.2: the purchase orders of a name as the capture has them; day_part: the shares of them whose session has closed since."""
    each, total = ", ".join("%s shares at %s" % (fmt(q, 0), fmt(px) if px is not None else "no limit") for px, q in orders), sum(q for _, q in orders)
    if day_part <= 0:
        return "A purchase order for %s is working at IBKR: %s." % (sym, each)
    if day_part >= total - 1e-6:
        return ("A day order to buy %s was read at IBKR before the US close: %s. Confirm at IBKR whether it filled or expired." % (sym, each))
    return ("Orders to buy %s were read at IBKR before the US close: %s; %s shares of them in day orders, %s in orders that stay. Confirm at IBKR "
            "whether the day part filled or expired." % (sym, each, fmt(day_part, 0), fmt(total - day_part, 0)))


def news_of_orders(news: Dict[str, Any], buys: Dict[str, Any], told: Sequence[Dict[str, Any]], max_h: float,
                   closed: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    """1.19.2 [NEWS-WORD] (pure): one step for each purchase working at IBKR on a company that no open pick's step speaks of - its pick waits,
    was withdrawn, or there is none - when the news gate has a BLOCK on it. The order and its cash stay as they are. closed: the shares in day
    orders of a US session that has closed since the capture: those are to be verified, not called working."""
    out: List[Dict[str, Any]] = []
    for sym in sorted(set(buys) - {p["symbol"] for p in told}):
        said = news_checks(news, sym, max_h)
        if not buys[sym] or not any(x.startswith(NEWS_BLOCK) for x in said):
            continue                                                # what the gate does not know of it is counted on the tile
        step = {"urgency": 4.7, "symbol": sym, "kind": "placed", "source": "IBKR",
                "do": orders_words(sym, buys[sym], (closed or {}).get(sym) or 0.0),
                "levels": "today's plan has no open pick for it", "why": ""}
        news_said(step, said)
        out.append(step)
    return out


def pick_cost(p: Dict[str, Any]) -> Optional[float]:
    """What a pick can cost in SAR: its shares at the highest price the step allows (the top of the entry zone, or
    the last price when that is higher), at the peg (USD) or at par (SAR) - and never less than the plan's own
    allocation, which was computed at the entry price (Codex P2, #971). Another currency: the allocation alone."""
    alloc = float(p["alloc"]) if p.get("alloc") else None
    fx = {"USD": PEG, "SAR": 1.0}.get(text(p.get("ccy")).upper())
    top = max(float(p.get("zone_high") or 0.0), float(p.get("price") or 0.0))
    if not (fx and p.get("qty") and top > 0):
        return alloc
    return max(alloc or 0.0, float(p["qty"]) * top * fx)


def commit_cost(p: Dict[str, Any]) -> Optional[float]:
    """What a pick takes from cash. An order already working at the broker counts at ITS OWN shares and limit (a
    market order at the highest price the plan allows), whatever the frozen ticket said (Codex P1, #972); a pick
    with no order counts as pick_cost."""
    if not p.get("placed"):
        return pick_cost(p)
    fx = {"USD": PEG, "SAR": 1.0}.get(text(p.get("ccy")).upper())
    top = max(float(p.get("zone_high") or 0.0), float(p.get("price") or 0.0))
    placed = [(px if px is not None and px > 0 else None, q) for px, q in p["placed"]]      # 1.20.3: a price of zero or below is none
    if not fx or any(px is None and top <= 0 for px, _ in placed):
        return pick_cost(p)
    if p.get("order_excess"):                                       # 1.10.0: the order is to be cut to the plan's size
        px = max((px if px is not None else top) for px, _ in placed)
        return float(p["order_excess"][1]) * px * fx
    return sum(q * (px if px is not None else top) for px, q in placed) * fx


def cut_waits_text(p: Dict[str, Any]) -> str:
    """1.20.3 (pure): why an order that is larger than the plan's size is not cut yet, and its money is not free; "" when nothing holds the cut back."""
    return (" Today's plan sizes %s, and IBKR lists sales of %s shares being bought: check there which of them is meant, before the order is cut. Until then it "
            "counts at all its %s shares." % (fmt(p["cut_waits"][1], 0), "%s of the" % fmt(p["cut_waits"][2], 0) if p["cut_waits"][2] < 1e12 else "an unknown number of the", fmt(p["cut_waits"][0], 0))) if p.get("cut_waits") else ""


def _in_doubt(p: Dict[str, Any]) -> bool:
    """1.20.3 (pure): what IBKR lists on the pick is to be verified: a day order read before a close (1.7.0), one whose row does not say plainly what it
    still buys, or a plain order beside which an unread one may buy the same share. It is not called working anywhere, not cut to the plan's size, and
    counts at all that it can still cost."""
    return bool(p.get("placed") and (p.get("placed_stale") or p.get("placed_unsure") or p.get("maybe_placed")))


def fund(picks: Sequence[Dict[str, Any]], cash: Optional[float]) -> Optional[float]:
    """Fund the OPEN picks from `cash`: first the orders already working at the broker (they are commitments), then
    the rest in rank order. A pick that does not fit gets p["unfunded"] = (cost, left). Returns the cash left (None
    when the cash is not known - then nothing is marked)."""
    if cash is None:
        return None
    left = float(cash)
    live = sorted([p for p in picks if p["status"] == "OPEN" and p.get("qty")], key=lambda p: p.get("rank") or 1e9)
    for p in [p for p in live if p.get("placed")] + [p for p in live if not p.get("placed")]:
        cost = commit_cost(p)
        if cost is None:
            continue
        if cost <= left + 0.5:
            left -= cost
        else:
            p["unfunded"] = (cost, left)
            if p.get("placed"):
                left = 0.0                                          # the order stands at the broker: nothing is left
    return left


def _seat_text(page: Dict[str, Any], sym: str) -> Tuple[str, bool]:
    """(what the page says about sym, whether it sizes a ticket)."""
    if not page.get("read"):
        return "page not read", False
    s = page["seats"].get(sym)
    if s is None:
        return "not seated", False
    if s["ticket"] > 0 and s["shares"] > 0 and page.get("mirror"):  # 1.11.0 [MIRROR]
        return "a copy of this page's order: %s shares, %s SAR" % (fmt(s["shares"], 0), fmt(s["ticket"], 0)), True
    if s["ticket"] > 0 and s["shares"] > 0:
        return "ticket: %s shares, %s SAR" % (fmt(s["shares"], 0), fmt(s["ticket"], 0)), True
    if s.get("preview"):
        return "%s · preview only (%s shares), not a ticket" % (s["seat"] or "seated", fmt(s["preview"][1], 0)), False
    return s["seat"] or "seated, not sized", False


def align(plan: Dict[str, Any], t10: Dict[str, Any], v2: Dict[str, Any], precut: bool = False) -> List[Dict[str, Any]]:
    """One row for every name that is a pick of today's plan or a sized ticket on either Top 10 page:
    {symbol, plan, main, v2, reading, level} with level ok | soft (this page buys, a Top 10 page does not size) |
    hard (a Top 10 page sizes a ticket this page does not hold as an OPEN buy).
    1.10.0 [PRE-CUT] (precut): before the day's cut, a name that was an OPEN pick of the last plan reads WAIT FOR
    TODAY'S CUT (soft) instead of DO NOT BUY."""
    picks = {p["symbol"]: p for p in (plan["picks"] if plan.get("is_today") else [])}
    last = ({p["symbol"]: p for p in plan.get("picks") or [] if p.get("status") == "OPEN"}
            if precut and not plan.get("is_today") else {})
    pipe = {p["symbol"]: p for p in (plan["pipeline"] if plan.get("is_today") else [])}
    names = list(picks)
    for page in (t10, v2):
        names += sorted(s for s, y in (page.get("seats") or {}).items() if y["ticket"] > 0 and y["shares"] > 0 and s not in names)
    out: List[Dict[str, Any]] = []
    for sym in names:
        p = picks.get(sym)
        buys = bool(p and p["status"] == "OPEN" and p.get("qty") and not p.get("unfunded") and not p.get("review_reason")
                    and not p.get("paper") and not p.get("paper_placed"))
        if p and p.get("review_reason"):
            mine, held = "VERIFY - " + p["review_reason"], p["review_reason"]
        elif p and p.get("paper_placed"):                           # 1.19.0 [PAPER-MODE]: no new buy of this page
            mine, held = "ORDER WORKING at IBKR", "its order is already working at IBKR and new buys are on paper"
        elif p and p.get("paper"):
            mine, held = "PAPER BUY - recorded, not ordered", "new buys are on paper"
        elif p and p.get("unfunded"):
            mine, held = "OPEN, not funded today", "it is not funded today"
        elif buys:
            mine, held = "OPEN - buy %s" % fmt(p["qty"], 0), ""
        elif p:
            mine = "%s%s" % (p["status"] or "PICK", " - " + p["reason"] if p.get("reason") else "")
            held = "it reads %s here" % (p["status"] or "not open")
        elif sym in pipe:
            mine = "pipeline: %s" % (pipe[sym].get("waiting") or "waiting")
            held = "the plan holds it back (%s)" % (pipe[sym].get("waiting") or "pipeline")
        elif plan.get("is_today"):
            mine, held = "not in today's plan", "it is not in today's plan"
        elif sym in last:                                           # 1.10.0 [PRE-CUT]
            mine = "OPEN pick of the plan of %s; today's cut not made yet" % (plan.get("date") or "the last day")
            held = "today's plan is not cut yet"
        else:
            mine, held = "no plan cut today", "no plan has been cut today"
        (a, a_buy), (b, b_buy) = _seat_text(t10, sym), _seat_text(v2, sym)
        sized = [n for n, y in ((T10_TAB, a_buy), (V2_TAB, b_buy)) if y]
        copy = [n for n in sized if n == V2_TAB and v2.get("mirror")]         # 1.11.0 [MIRROR]: this page's own order
        own = [n for n in sized if n not in copy]
        note = ""
        if sized and not buys and sym in last:                      # 1.10.0 [PRE-CUT]: no DO NOT BUY step
            level, reading = "soft", ("WAIT FOR TODAY'S CUT: it was an OPEN pick of the plan of %s; today's plan is cut "
                                      "from 07:20 Riyadh - an order already queued at IBKR stays until the cut keeps or "
                                      "drops it." % (plan.get("date") or "the last day"))
        elif sized and not buys:
            level, reading = "hard", "DO NOT BUY from %s: %s." % (" or ".join(sized), held)
            if copy:                                                # 1.11.0 [MIRROR]: an earlier BUY of this page
                reading = reading[:-1] + " (%s shows an earlier order of this page)." % copy[0]
        elif buys and len(own) == 2:
            level, reading = "ok", "ALIGNED: all three pages size it."
        elif buys and own and copy:                                 # 1.11.0 [MIRROR]
            level, reading = "ok", "ALIGNED: %s sizes it on its own; %s shows this page's order." % (own[0], copy[0])
        elif buys:
            unread = [n for n, pg in ((T10_TAB, t10), (V2_TAB, v2)) if not pg.get("read")]
            level = "ok" if len(unread) == 2 else "soft"
            note = ("the Top 10 pages show no ticket" if not sized else
                    "only %s sizes a ticket" % own[0] if own else
                    "neither Top 10 page sizes it on its own (%s shows this page's order)" % copy[0])
            reading = "Top 10 pages not read." if len(unread) == 2 else (
                "FOLLOW THIS PAGE: the plan is the order of record; %s." % note)
        else:
            level, reading = "ok", "ALIGNED: no page sizes it."
        out.append({"symbol": sym, "plan": mine, "main": a, "v2": b, "reading": reading, "level": level,
                    "sized": sized, "held": held, "precut": bool(sized and not buys and sym in last),
                    "note": note, "copy": copy,                                                     # 1.11.0
                    "late_copy": bool(level == "hard" and copy and not own)})                       # 1.12.1 [LATE-COPY]
    return out


# ----------------------------------------------------------------------------- #
# 1.18.0 [AGREE]: do the pages agree on a name, and is what stands between them strong or weak? (pure)
# ----------------------------------------------------------------------------- #
QUALIFIED_MARK = "ALL QUALIFIED"
STRONG, WEAK, UNCLASSED = "STRONG", "WEAK", "NOT CLASSED"
AGREE_MAX = 12                                                  # rows shown; the rest are counted in one line
# The first pattern that matches wins: what cannot be funded is read before the word "research" beside it.
# 1.20.2 [CALENDAR-WORDS]: the calendar's two come first - what they say of a date or a dividend is no other rule's reason.
_REASONS: Tuple[Tuple[str, str, str], ...] = (
    (r"^not ready: its next report is not known", STRONG, "the date of its next report is not confirmed"),
    (r"^not ready: its next dividend is not known", STRONG, "its next dividend is not confirmed"),
    (r"earnings in \d+ day", STRONG, "earnings are close"),
    (r"ex-dividend", STRONG, "a taxed dividend is close"),
    (r"already held|^portfolio: held|held vs exclude", STRONG, "already in the portfolio"),
    (r"^sold \d+ day|cool-?down", STRONG, "sold a few days ago"),
    (r"re-entry test", STRONG, "the re-entry test is not passed"),
    (r"^loss limit", STRONG, "the account is past its loss limit"),
    (r"no new (us )?buy until|\bweak\b", STRONG, "the market state holds buying"),
    (r"no price|not a us listing|not fundable", STRONG, "it cannot be bought from this account"),
    (r"evidence rule", STRONG, "upside or risk is outside the plan's rule"),
    (r"at the cap", STRONG, "the 12-month forecast is at the cap"),
    (r"^the record:", STRONG, "past calls like it lost money"),
    (r"^unfunded|minimum ticket|board lot|kept in cash|funding withheld", STRONG, "the ticket cannot be funded"),
    (r"sector (cap|limit)|group (cap|limit)|diversification|market cap reached", STRONG, "a sector, market or group limit is full"),
    (r"^cash:|^cost:", STRONG, "cash or cost"),
    (r"under the entry level|^not ready", STRONG, "the score or the target is missing or too low"),
    (r"^structural:", STRONG, "a structural rule of the main page"),
    (r"analyst target held .*\(limit", STRONG, "the analyst target is too old"),
    (r"seat not sized", STRONG, "a live rule waits for the main page to size its seat"),
    (r"awaiting confirmation|^confirmation", WEAK, "it waits for days on the list"),
    (r"^held research seat", WEAK, "a research seat there, not sized"),
    (r"ranked below the max selected cut", WEAK, "ranked under the seats that are full"),
    (r"^next in line", WEAK, "next in line after today's picks"),
)
_HELD_H = re.compile(r"analyst_lkg:(\d+(?:\.\d+)?)h", re.I)       # as daily_plan.held_target_hours reads it
_REBOUND_RE = re.compile(r"SECOND SOURCE\b(?:.*?the engine's own call on it is ([A-Z][A-Z _]*[A-Z]))?", re.S)


def agree_on() -> bool:
    """1.18.0 [AGREE]: the page shows whether the plan and the main page agree on a name (off = 1.17.2)."""
    return _env("TFB_TAP_AGREE", "on").lower() not in ("off", "0", "false", "no")


def held_target_max_h() -> float:
    """The Daily Plan's own limit on the age of a held analyst target, read from the plan's variable."""
    return _env_num("TFB_PLAN_HELD_TARGET_MAX_H", 48, 0, 720)


def reason_class(why: Any) -> Tuple[str, str]:
    """(STRONG | WEAK | NOT CLASSED | '', the reason in a few words). '' = no reason given. A reason that no pattern
    knows is NOT CLASSED: it is shown, and never read as weak. A held analyst target is weak only when its age is
    known and inside the plan's limit."""
    w = _squash(why)
    lw = w.lower().lstrip("\u2014- ")
    if not lw or lw.startswith("selected"):
        return "", ""
    if lw.startswith("held target"):
        m = _HELD_H.search(w)
        if m is None:
            return STRONG, "the age of the analyst target is not known"
        if float(m.group(1)) > held_target_max_h():
            return STRONG, "the analyst target is too old"
        return WEAK, "the analyst target was not fetched again today: check the news since"
    for pat, level, words in _REASONS:
        if re.search(pat, lw):
            return level, words
    return UNCLASSED, w[:80]


def read_qualified(values: Sequence[Sequence[Any]]) -> Dict[str, Any]:
    """The main page's ALL QUALIFIED table: {"read", "complete", "why": {SYMBOL: 'Why Not Selected'}}. `complete` is
    False when the table runs to the last row that was read, or holds fewer names than its own title counts: a name
    that is missing from it then says nothing."""
    out: Dict[str, Any] = {"read": False, "complete": False, "why": {}}
    rows = [list(r) for r in values]
    start = next((i for i, r in enumerate(rows) if any(_squash(c).upper().startswith(QUALIFIED_MARK) for c in r)), None)
    if start is None:
        return out
    h, col = _header(rows[start:start + 4], ("Rank", "Symbol", "Why Not Selected"))
    if h is None:
        return out
    out["read"], ended = True, False
    for r in rows[start + h + 1:]:
        sym = text(cell(r, col["Symbol"])).upper()
        if not sym or num(cell(r, col["Rank"])) is None:
            ended = True
            break
        out["why"][sym] = _squash(cell(r, col["Why Not Selected"]))
    m = re.search(r"\((\d+)\)\s*$", next(_squash(c) for c in rows[start] if _squash(c).upper().startswith(QUALIFIED_MARK)))
    out["complete"] = len(out["why"]) >= int(m.group(1)) if m else ended
    return out


def agree_blocks(d: Dict[str, Any]) -> Dict[str, str]:
    """{SYMBOL: '' when this page buys the pick today, else why it does not}, for every pick of the plan. By the same
    tests the page's own steps and final decisions use: not a holding, nothing to verify, a whole ticket, OPEN, and
    cash that was read and covers it. Cash that could not be checked, or a ticket whose cost is not known, is a
    reason, never a pass. Holdings are read from the Exit Plan's own rows, so TFB_TAP_FINAL=off changes nothing here."""
    held = {h["symbol"]: text(h.get("action")) or "HOLD" for h in d.get("holdings") or []}
    final = {r["symbol"]: r for r in d.get("final") or []}
    unread = text(d.get("funding_reason")) or ("" if d.get("cash") is not None else "the cash at the broker was not read")
    out: Dict[str, str] = {}
    for p in d.get("picks") or []:
        f = final.get(p["symbol"]) or {}
        dec = f.get("decision", "")
        out[p["symbol"]] = (
            "already in the portfolio: %s" % ("the final decision is %s (%s)" % (dec, f.get("rule") or "Exit Plan") if dec
                                              else "the Exit Plan says %s" % held[p["symbol"]])
            if p["symbol"] in held or f.get("held") or dec in ("HOLD", "SELL") else
            text(p.get("review_reason")) or ("no cash is left for it today" if p.get("unfunded") else "")
            or (ticket_problem(p) if p.get("status") == "OPEN" else "")
            or (" - ".join(x for x in (p.get("status") or "not open", text(p.get("reason"))) if x)
                if p.get("status") != "OPEN" else "")
            or ("the cash for it is not verified: " + unread if unread else "")
            or ("the cost of its ticket is not known" if commit_cost(p) is None else "")
            or (("the final decision is %s" % dec if dec else "it has no final decision") if final and dec != "BUY" and not p.get("paper") and not p.get("paper_placed") else ""))   # 1.19.0
    return out


def agreement(plan: Dict[str, Any], main: Dict[str, Any], blocks: Dict[str, str],
              seats: Sequence[str] = ()) -> List[Dict[str, Any]]:
    """One row per pick of today's plan, then per name both pages qualify: {symbol, plan, main, reading, level,
    reasons}. `main` = read_qualified(); `blocks` = agree_blocks(); `seats` = the symbols the main page seats.
    A name the main page does not qualify, or that came from the rebound list, is never an agreement; a name missing
    from a table that was not read whole says nothing about the main page."""
    if not plan.get("is_today"):
        return []
    why, whole = main.get("why") or {}, bool(main.get("read") and main.get("complete"))
    out: List[Dict[str, Any]] = []
    picks = [p["symbol"] for p in plan["picks"]]
    rows = [(p, True) for p in plan["picks"]] + [(p, False) for p in plan["pipeline"]
                                                 if p["symbol"] in why and p["symbol"] not in picks]
    for p, is_pick in rows:
        sym, done = p["symbol"], is_pick and p.get("status") == "EXECUTED"
        if not is_pick:
            own = reason_class(p.get("waiting"))
            own = own if own[0] else (UNCLASSED, "held back without a reason")
        elif done or blocks.get(sym) == "":
            own = ("", "")
        else:                                                       # the page's own word on its pick is never weak
            own = (STRONG, blocks.get(sym) or "not judged on this page")
        rebound = _REBOUND_RE.match(text(p.get("labels"))) if is_pick else None
        level = {STRONG: [], WEAK: [], UNCLASSED: []}               # type: Dict[str, List[str]]
        for n, (lv, words) in (("this plan", own), (T10_TAB, reason_class(why.get(sym, "")))):
            if lv:
                level[lv].append("%s: %s" % (n, words))
        if done:
            read, tone = "EXECUTED", "ok"
        elif level[STRONG]:
            read, tone = "STRONG REASON", "bad"
        elif level[UNCLASSED]:                                      # unexplained: strong until it is explained
            read, tone = "NOT EXPLAINED", "bad"
        elif not is_pick:
            read, tone = "WEAK REASONS ONLY", "warn"
        elif sym not in why and not whole:
            read, tone = "MAIN PAGE NOT READ", "warn"
        elif sym not in why or rebound:
            read, tone = "ONE PAGE ONLY", "bad"
        else:
            read, tone = ("WEAK DIFFERENCE", "warn") if level[WEAK] else ("AGREE", "ok")
        words = (["this plan: " + (text(p.get("reason")) or "bought")] if done else []) + (
            level[STRONG] + level[UNCLASSED] + level[WEAK])
        if is_pick and sym not in why:
            words.append("%s: %s" % (T10_TAB, "its table of qualified names was not read whole" if not whole else
                                     "it keeps a seat there but does not qualify today" if sym in seats
                                     else "it is not among its qualified names"))
        if rebound:                                                 # the second source: the engine did not pick it
            words.append("it comes from the rebound list; the engine's own call is %s" % (rebound.group(1) or "not read"))
        out.append({"symbol": sym, "plan": "EXECUTED" if done else "PAPER BUY" if (
                        is_pick and blocks.get(sym) == "" and p.get("paper")) else "ORDER WORKING" if (
                        is_pick and p.get("paper_placed")) else "BUY" if is_pick and blocks.get(sym) == "" else (
                        "pick, not bought" if is_pick else "held back"),
                    "main": "qualified" if sym in why else "not read" if not whole else (
                        "seat, not qualified" if sym in seats else "not listed"),
                    "reading": read, "level": tone, "reasons": words or ["the main page qualifies it too"]})
    order = {"AGREE": 0, "WEAK DIFFERENCE": 1, "ONE PAGE ONLY": 2, "MAIN PAGE NOT READ": 3, "EXECUTED": 4,
             "WEAK REASONS ONLY": 5, "NOT EXPLAINED": 6, "STRONG REASON": 7}
    return sorted(out, key=lambda r: (0 if r["plan"] in ("BUY", "PAPER BUY") else 1, order[r["reading"]]))


# ----------------------------------------------------------------------------- #
# 1.5.0 [HOLD-ALIGN]: what the two portfolio pages say about each holding (pure)
# ----------------------------------------------------------------------------- #
PFD_TAB, PF2_TAB = "Portfolio_Decision", "Portfolio_Decision_v2"
# the v2 table starts under the tiles and charts and has one row per lot: read well past a full book (Codex P2, #998)
PFD_RANGE, PF2_RANGE = "A1:AA150", "A1:P200"
_SELL_WORDS = ("SELL", "EXIT")
_V2_RANK = {"SELL": 3, "RAISE STOP": 2, "HOLD": 1, "": 0}
_RAISE_RE = re.compile(r"(?:\u2192|->)\s*([0-9][0-9,]*(?:\.[0-9]+)?)")


def hold_align_on() -> bool:
    return _env("TFB_TAP_HOLD_ALIGN", "on").lower() not in ("off", "0", "false", "no")


def read_pf_main(values: Sequence[Sequence[Any]]) -> Dict[str, Any]:
    """Portfolio_Decision: {read, built, rows: {SYMBOL: ACTION}} from its ACTIONS table."""
    rows = [list(r) for r in values]
    out: Dict[str, Any] = {"read": False, "built": "", "rows": {}}
    h, col = _header(rows, ("Action", "Symbol"))
    if h is None:
        return out
    out["read"] = True
    out["built"] = _stamp(" ".join(text(c) for r in rows[:3] for c in r), "Last run")
    for r in rows[h + 1:]:
        sym = text(cell(r, col["Symbol"])).upper()
        if not sym or " " in sym:
            break
        act = _squash(cell(r, col["Action"])).upper()
        if sym not in out["rows"] or any(act.startswith(w) for w in _SELL_WORDS):   # a repeated symbol: a sale stands
            out["rows"][sym] = act
    return out


def read_pf_v2(values: Sequence[Sequence[Any]]) -> Dict[str, Any]:
    """Portfolio_Decision_v2: {read, built, rows: {SYMBOL: {verb, signal, level}}} from its "Exit signal" column.
    verb is SELL (SELL NOW / SELL - rule exit), RAISE STOP (level = the stop it asks for), HOLD, or "" for any
    other text (a row the page excludes). The page has one row per ledger lot (Codex P2, #998): for a symbol with
    several lots a SELL on any lot stands, then the highest stop asked for, then HOLD."""
    rows = [list(r) for r in values]
    out: Dict[str, Any] = {"read": False, "built": "", "rows": {}}
    h, col = _header(rows, ("Symbol", "Exit signal"))
    if h is None:
        return out
    out["read"] = True
    out["built"] = _stamp(" ".join(text(c) for r in rows[:2] for c in r), "page built")
    for r in rows[h + 1:]:
        sym = text(cell(r, col["Symbol"])).upper()
        if not sym or " " in sym:
            break
        sig = _squash(cell(r, col["Exit signal"]))
        rule = re.search(r"v2 rule:\s*(.+)$", sig, re.I)            # 1.6.0: "FINAL: HOLD ... · v2 rule: SELL NOW ..."
        shows_final = sig.upper().startswith("FINAL")              # 1.6.1: the page already shows the final decision
        if rule:
            sig = rule.group(1).strip()
        elif sig.upper().startswith("FINAL"):
            sig = ""                                                # the page shows the final decision and no rule of its own
        up = sig.upper()
        verb = "SELL" if up.startswith("SELL") else "RAISE STOP" if up.startswith("RAISE STOP") else \
            "HOLD" if up.startswith("HOLD") else ""
        m = _RAISE_RE.search(sig) if verb == "RAISE STOP" else None
        new = {"verb": verb, "signal": sig, "level": num(m.group(1)) if m else None, "final": shows_final}
        old = out["rows"].get(sym)
        if old is None or _V2_RANK[verb] > _V2_RANK[old["verb"]] or (
                verb == old["verb"] == "RAISE STOP" and (new["level"] or 0.0) > (old["level"] or 0.0)):
            out["rows"][sym] = new
    return out


def align_holdings(holdings: Sequence[Dict[str, Any]], main: Dict[str, Any], v2: Dict[str, Any],
                   tol_pct: float) -> List[Dict[str, Any]]:
    """One row for every holding on which a portfolio page gives another exit reading than the Exit Plan, the exit
    rule of record: {symbol, plan, main, v2, reading, level, pages, shown}. level hard = another page says SELL or
    EXIT and the Exit Plan does not sell; soft = Portfolio_Decision_v2 asks for another stop (beyond tol_pct).
    A TRIM on Portfolio_Decision is a position size, not a price exit: it is shown and never a difference."""
    out: List[Dict[str, Any]] = []
    for h in holdings:
        sym, act, stop = h["symbol"], h["action"], h.get("stop")
        if act == "NO RULE":
            continue
        m = (main.get("rows") or {}).get(sym, "") if main.get("read") else ""
        y = ((v2.get("rows") or {}).get(sym) or {}) if v2.get("read") else {}
        sells = act in ("SELL", "TAKE PROFIT")
        pages, shown = [], []
        if not sells and any(m.startswith(w) for w in _SELL_WORDS):
            pages.append(PFD_TAB)
            shown.append("%s: %s" % (PFD_TAB, m))
        if not sells and y.get("verb") == "SELL" and not y.get("final"):   # 1.6.1: a page that shows FINAL agrees
            pages.append(PF2_TAB)
            shown.append("%s: %s" % (PF2_TAB, y["signal"]))
        other_stop = bool(y.get("verb") == "RAISE STOP" and not y.get("final") and y.get("level") and stop
                          and abs(y["level"] - stop) / stop * 100.0 > tol_pct)
        if not pages and not other_stop:
            continue
        mine = "%s%s%s" % (act, " · stop %s" % fmt(stop) if stop else "",
                           " (broker %s)" % fmt(h["broker_stop"]) if h.get("broker_stop") else "")
        if pages:
            level = "hard"
            reading = "NOT A STEP HERE: %s read%s SELL under %s own rule; the Exit Plan reads %s." % (
                " and ".join(pages), "s" if len(pages) == 1 else "", "its" if len(pages) == 1 else "their", act)
        else:
            level = "soft"
            reading = "FOLLOW THIS PAGE: %s asks for the stop %s under its own rule; the Exit Plan's stop is %s." % (
                PF2_TAB, fmt(y["level"]), fmt(stop))
        out.append({"symbol": sym, "plan": mine, "level": level, "reading": reading, "pages": pages, "shown": shown,
                    "main": (m or "not listed") if main.get("read") else "page not read",
                    "v2": (y.get("signal") or "not listed") if v2.get("read") else "page not read"})
    out.sort(key=lambda r: r["level"] != "hard")                    # a page that says sell first; the order holds otherwise
    return out


# ----------------------------------------------------------------------------- #
# 1.6.0 [ONE-DECISION]: one decision per stock, from the rules of record (pure)
# ----------------------------------------------------------------------------- #
FINAL_TAB = "Final_Decisions"
FINAL_HEAD = ["Symbol", "Decision", "Do today", "Qty", "Limit", "Stop", "Cost SAR", "Why", "Rule of record",
              "Other pages' own rules", "Analysis differs on", "Decided At (Riyadh)", "Version",
              "Control status", "Order status"]         # 1.7.0: the last two; the readers of the first 13 are unchanged
DECISIONS = ("SELL", "BUY", "HOLD", "WATCH", "DO NOT INVEST")
_DEC_ORDER = {d: i for i, d in enumerate(DECISIONS)}


def log_detail() -> bool:
    """1.8.2: may the run log name the stocks? TFB_TAP_LOG_DETAIL = on | off | auto (default: not on GitHub Actions,
    whose logs are public for this repository)."""
    v = _env("TFB_TAP_LOG_DETAIL", "auto").lower()
    if v in ("on", "1", "true", "yes"):
        return True
    if v in ("off", "0", "false", "no"):
        return False
    return (os.environ.get("GITHUB_ACTIONS") or "").strip().lower() != "true"


def final_on() -> bool:
    return _env("TFB_TAP_FINAL", "on").lower() not in ("off", "0", "false", "no")


def raise_covered(h: Dict[str, Any]) -> bool:
    """1.6.2: the broker's working stop is at or above the plan's stop on every share (so a RAISE STOP asks nothing)."""
    cover, qty, stop, bs = h.get("broker_cover"), h.get("qty") or 0, h.get("stop"), h.get("broker_stop")
    return bool(cover is not None and qty and cover >= qty - 1e-6 and bs is not None and stop and bs >= stop - 0.005)


def one_share_half(h: Dict[str, Any]) -> bool:
    """1.19.0 [SALE-QTY]: a half sale is due on a position that has no half: no rule is registered for it."""
    qty = h.get("qty")
    return bool(h.get("action") == "TAKE PROFIT" and qty and not int(qty // 2))


def sale_quantity(h: Dict[str, Any], dec: str) -> Optional[float]:
    """1.19.0 [SALE-QTY]: the Qty of a holding's final row - the shares the decision touches: half the position in a half
    sale, none when the broker has sold it already, else the whole position."""
    qty = h.get("qty")
    if h.get("sold_at_broker"):
        return None
    if dec == "SELL" and h.get("action") == "TAKE PROFIT" and qty:
        return float(int(qty // 2)) or None
    return qty


ONE_SHARE = ("Verify before any sale: the first target is reached and the position is %s share, which has no half - the exit "
             "rule has no order for it. The stop to keep is %s.")


def _holding_decision(h: Dict[str, Any]) -> Tuple[str, str]:
    """(decision, what it means today) for one holding, from the Exit Plan's action - the exit rule of record."""
    act, qty, stop = h["action"], h.get("qty") or 0, h.get("stop")
    shares = "%s shares" % fmt(qty, 0) if qty else "the position"
    if h.get("sold_at_broker"):                                     # 1.8.0
        if open_sells_text(h):                                      # Codex P1, #1039
            return "SELL", ("Sold at IBKR today, but a sell order is still working on it: cancel it at IBKR (with no "
                            "shares it can open a short position), then record the sale in the ledger." + _also_listed(h["symbol"], open_doubts_text(h)))
        if open_doubts_text(h):                                     # 1.20.3
            return "SELL", ("Sold at IBKR today. The capture also lists %s: check at IBKR whether it sells %s - with no shares it could open a short position - "
                            "then record the sale in the ledger." % (open_doubts_text(h), h["symbol"]))
        return "SELL", ("Sold at IBKR today: the position is 0 and no stop is working on it - nothing to place. Record "
                        "the sale in the ledger from the broker's confirmation.")
    if owner_holding(h):                                            # 1.14.0 [OWNER-HOLD]
        return "HOLD", owner_hold_text(h, h["owner"], False, h["owner"]["max_loss"]) + _also_listed(h["symbol"], sales_there(h, False))      # 1.20.3
    if kept_sale(h):                                                # 1.13.0 [KEEP-DECISION]
        return "SELL", kept_sale_text(h, False)
    if h.get("review_reason") and act != "NO RULE":
        return "HOLD", "Hold. Verify at IBKR before any change: %s.%s" % (h["review_reason"], _also_listed(h["symbol"], sales_there(h, False)))
    om = offer_manual(h)                                            # 1.9.0
    if om and act in ("REVIEW", "CHECK"):
        return "HOLD", ("Hold; review today: the cash offer (%s) needs a decision - sell in the market, tender at the "
                        "broker, or keep the shares. No stop order is asked for." % offer_until(om))
    if om and act in ("HOLD", "RAISE STOP"):
        return "HOLD", ("Hold; cash offer %s: the sale is the owner's manual decision - no stop order is asked for."
                        % offer_until(om))
    first = sale_first(h)                                           # 1.20.3: nothing is sold twice
    if act == "SELL":
        return "SELL", "%sThen sell what is left: %s in total, with what those orders sell counted in." % (first, shares) if first else "Sell all %s." % shares
    if act == "TAKE PROFIT":
        if one_share_half(h):                                       # 1.19.0 [SALE-QTY]
            return "HOLD", ONE_SHARE % (fmt(qty, 0), fmt(stop))
        half = int(qty // 2) if qty else 0
        return "SELL", ("%sThen sell half in total, with what those orders sell counted in " % first if first else "Sell half ") + "(%s); keep a stop at %s on the rest%s." % (
            "%d shares" % half if half else "half the position", fmt(stop), " (%s shares)" % fmt(qty - half, 0) if half else "")
    if act == "RAISE STOP":
        first = sale_first(h, False)
        if raise_covered(h) and not first:          # 1.6.2: never an instruction the broker already carries
            return "HOLD", "Hold; the stop working at IBKR (%s) already covers the plan's %s on all %s - nothing to change." % (
                fmt(h.get("broker_stop")), fmt(stop), shares)
        return "HOLD", "Hold. %sThen the stop belongs at %s on all %s." % (first, fmt(stop), shares) if first else "Hold; raise the stop to %s for all %s." % (fmt(stop), shares)
    if act in ("REVIEW", "CHECK"):
        return "HOLD", "Hold; review today: the exit rule could not decide on its own."
    if act == "NO RULE":
        return "HOLD", "Hold; the Exit Plan has no rule for this holding."
    return "HOLD", ("Hold; stop %s." % fmt(stop) if stop else "Hold.") + (
        " The stop orders at IBKR cover %s shares, and %s are held: check there which of them is meant." % (fmt(h["broker_cover"], 0), fmt(qty, 0)) if over_stopped(h) > 1e-6 else "")


_CAUTION_CONFIRM = re.compile(r"^confirmation: qualified on (\d+) of the last (\d+) market session\(s\).* - would wait$")
_CAUTION_COST = re.compile(r"(\d+(?:\.\d+)?)% of a (?:\d+-share ticket|ticket of any size)[^(]*\(limit (\d+(?:\.\d+)?)%\)")
_CAUTION_OTHER = re.compile(r"^([a-z][a-z -]{1,24}): would wait\b\s*(.*)$")
_WAIT_TAIL = " - would wait"
_HOLD_TAIL = " - would hold"                                   # 1.17.1: the loss limit under test ends this way
_CAUTION_LOSS = re.compile(r"^(loss limit: the account is .+?)(?:, read to \d{4}-\d\d-\d\d)?"
                           r"(?: - no new buy until it is back inside the limit)?$")


def plan_cautions(labels: Any) -> List[str]:
    """1.17.0 [PLAN-CAUTION] (pure): what the Daily Plan's checks under test say against a pick, read from its
    plan row's notes (the plan joins them with " · "): one short clause per note that says "would wait",
    "would hold" (1.17.1: the loss limit) or "NOT READY", in the plan's order, with or without the "[observe]"
    mark. The confirmation and commission notes
    are put in a few words with their own figures; any other check's wait note is given in the plan's words; the
    readiness line says NOT READY and, when it is about the target, which way. A note that says neither (READY,
    a size the cost rule would give, the market's state, the rank) is not a caution. [] when there is none."""
    out: List[str] = []
    for note in text(labels).split(" · "):
        plain = re.sub(r"^\[observe\]\s*", "", note.strip())
        m = _CAUTION_CONFIRM.match(plain)
        if m:
            out.append("not confirmed (qualified on %s of the last %s market session(s))" % (m.group(1), m.group(2)))
        elif plain.startswith("cost:") and "would wait" in plain:
            c = _CAUTION_COST.search(plain)
            out.append("round-trip commission %s%% of the ticket (limit %s%%)" % (c.group(1), c.group(2)) if c
                       else "the plan's cost check would wait")
        elif plain.startswith("readiness: NOT READY"):
            tail = [w for w, mark in (("no target above the price", "no target:"),
                                      ("its analyst target is a copy from an earlier sync",
                                       "the target is a copy from an earlier sync")) if mark in plain]
            out.append("readiness NOT READY" + (" (%s)" % " and ".join(tail) if tail else ""))
        elif plain.endswith(_WAIT_TAIL):
            out.append(plain[:-len(_WAIT_TAIL)])
        elif plain.endswith(_HOLD_TAIL):                           # 1.17.1: a check that would hold the buy
            held = plain[:-len(_HOLD_TAIL)]
            lm = _CAUTION_LOSS.match(held)
            out.append(lm.group(1) if lm else held)
        else:
            o = _CAUTION_OTHER.match(plain)
            if o:
                out.append(("%s would wait %s" % (o.group(1), o.group(2))).strip())
    return out


_CAUTION_LEVEL = " · checks under test: wait or not ready"


def _placed_caution(said: str) -> str:
    """1.17.0 [PLAN-CAUTION]: the sentence an order already at IBKR ends with when its pick carries a caution."""
    return (" The plan's checks under test say wait or not ready: %s. They do not bind - the decision to keep the "
            "order is yours." % said) if said else ""


def caution_text(p: Dict[str, Any]) -> str:
    """1.17.0 [PLAN-CAUTION]: the clauses of plan_cautions() for a pick as one phrase, "" when there is none."""
    return "; ".join(plan_cautions(p.get("labels")))


FUNDED_MODES = ("stage_0", "owner_limits")
PAPER_ONLY = True                                                  # 1.19.0: no setting turns it off; the older suites compare with it off


def operating_mode() -> Tuple[str, str]:
    """1.19.0 [PAPER-MODE]: (the mode in force, a sentence when another was asked for). Always paper in this version."""
    asked = _env("TFB_OPERATING_MODE", "paper").strip().lower()
    if asked in FUNDED_MODES:
        return "paper", "%s was asked for: its controls are not built and reviewed yet, so paper stays in force." % asked
    return "paper", ""


def paper_text(p: Dict[str, Any]) -> str:
    """1.19.0 [PAPER-MODE]: what a paper pick means today - never an order."""
    return "PAPER BUY - no real order: %s shares, limit %s - %s, stop %s are recorded and measured as if bought.%s%s" % (
        fmt(p["qty"], 0), fmt(p.get("zone_low")), fmt(p.get("zone_high")), fmt(p.get("stop")),
        " Checks that fail: %s." % p["paper"]["checks"] if p["paper"]["checks"] else "",
        " " + p["paper"]["note"] if p["paper"]["note"] else "")


PAPER_PLACED = (" New buys are on paper: this page asks for no real purchase. Keeping or cancelling the order at IBKR is "
                "your decision.")


def paper_placed_text(p: Dict[str, Any]) -> str:
    """1.19.0 [PAPER-MODE]: what is added to the words of an order already at the broker; "" outside the paper mode."""
    if not p.get("paper_placed"):
        return ""
    ex = p.get("paper_excess")
    return PAPER_PLACED + (" Verify it: IBKR shows %s shares in %d order(s) and the paper size is %s. This page asks for no change "
                           "of an order at IBKR." % (fmt(ex[0], 0), len(p["placed"]), fmt(ex[1], 0)) if ex else "")


def _pick_decision(p: Dict[str, Any]) -> Tuple[str, str]:
    """(decision, what it means today) for a pick of today's plan - the buy rule of record."""
    st = p.get("status") or ""
    if st == "OPEN" and p.get("qty") and p.get("ticket_problem"):    # 1.11.0 [TICKET]
        return "WATCH", "Do not buy: the plan's ticket is not valid - %s.%s" % (p["ticket_problem"], (
            " A buy order for %s shares was read at IBKR: confirm at IBKR what was ordered before any new buy." % fmt(
                sum(q for _, q in p["placed"]), 0)) if p.get("placed") else "")
    if st == "OPEN" and p.get("qty"):
        if p.get("placed") and not _in_doubt(p):
            return "WATCH" if p.get("paper_placed") else "BUY", "The buy order is working at IBKR (%s shares); nothing new to place.%s%s" % (
                fmt(sum(q for _, q in p["placed"]), 0),
                " The plan's checks under test say wait or not ready (%s)." % caution_text(p) if caution_text(p) else "",
                paper_placed_text(p) + cut_waits_text(p))
        if p.get("paper"):                                          # 1.19.0 [PAPER-MODE]
            return "WATCH", paper_text(p)
        if p.get("review_reason"):
            return "WATCH", "Do not buy yet: verify first - %s." % p["review_reason"]
        if p.get("unfunded"):
            return "WATCH", "Do not buy today: not funded (needs %s SAR, %s SAR left)." % (
                fmt(p["unfunded"][0], 0), fmt(p["unfunded"][1], 0))
        said = caution_text(p)                                      # 1.17.0 [PLAN-CAUTION]: the cell other pages show
        return "BUY", "%sBuy %s shares with a limit between %s and %s; place the stop at %s." % (
            "Checks under test say wait or not ready (%s). " % said if said else "",
            fmt(p["qty"], 0), fmt(p.get("zone_low")), fmt(p.get("zone_high")), fmt(p.get("stop")))
    if st == "OPEN":
        return "WATCH", "Do not buy yet: the plan gave it no share count."
    if st == "INVALIDATED":
        return "DO NOT INVEST", "Do not buy: the plan invalidated it today (%s)." % (p.get("reason") or "rule")
    if st == "EXECUTED":
        return "HOLD", "Bought; the Exit Plan takes it over from the next run."
    return "WATCH", "Do not buy yet: %s%s." % (st or "pick", " - " + p["reason"] if p.get("reason") else "")


def _holding_control(h: Dict[str, Any]) -> str:
    """1.7.0: OK | VERIFY: <reason> | n/a - whether the holding's figures were checked against the broker capture."""
    if h.get("action") == "NO RULE" and not (h.get("rows_of_it") or h.get("table_fault")):
        return "n/a"                                                # no exit rule: nothing here is checked at IBKR
    if h.get("sold_at_broker"):                                     # 1.8.0
        return "VERIFY: sold at IBKR today - %sthe ledger still holds it" % (
            "a sell order is still working%s and " % (", an order that may sell it is to be checked" if open_doubts_text(h) else "") if open_sells_text(h) else "an order that may sell it is to be checked and " if open_doubts_text(h) else "")
    if one_share_half(h) and not h.get("review_reason"):            # 1.19.0 [SALE-QTY]
        return "VERIFY: a half sale is due on a position without a half"
    return "VERIFY: %s" % h["review_reason"] if h.get("review_reason") else "OK"


def _holding_order(h: Dict[str, Any], tol_pct: float) -> str:
    """1.7.0: what the capture shows working at IBKR for a holding - its stop, and the shares it covers."""
    if h.get("action") == "NO RULE":
        return ""
    if h.get("sold_at_broker"):                                     # 1.8.0
        left = open_sells_text(h)
        return "SOLD at IBKR today (position 0)" + ("; sell order still working: %s" % left if left else "") + (
            "; to be verified: %s" % open_doubts_text(h) if open_doubts_text(h) else "")
    if h.get("at_broker") is False:
        return "not in the IBKR capture"
    if h.get("cover_unknown"):                                      # 1.20.1: a capture that confirms no order now - the same word as the verification
        return "stop orders at IBKR not known (%s)" % h["cover_unknown"]
    state = stop_state(h, tol_pct)
    if not state:
        return "broker orders not read" if h.get("broker_cover") is None else ""
    if state == "none" and offer_manual(h):                         # 1.9.0
        return "no stop at IBKR - by the owner's decision (cash offer, manual sale)"
    if state == "none":
        return "NO STOP WORKING at IBKR"
    cover, qty, bs = h.get("broker_cover") or 0, h.get("qty") or 0, h.get("broker_stop")
    out = "stop %s working on %s share(s)" % (fmt(bs) if bs is not None else "(price not read)", fmt(cover, 0))
    if bs is not None and (h.get("broker_unread") or 0) > 1e-6:      # 1.11.0 [STOP-UNREAD]
        out += ", price not read on %s" % fmt(h["broker_unread"], 0)
    there = h.get("broker_qty")                                     # 1.20.1: an order covers shares at IBKR - counted in the shares held there
    differs = there is not None and abs(there - qty) > 1e-6         # ... when they are not the workbook's
    if differs:
        out += (" of the %s held at IBKR" % fmt(there, 0) if cover < there - 1e-6 else
                ", %s more than the %s held at IBKR" % (fmt(cover - there, 0), fmt(there, 0)) if cover > there + 1e-6 else
                ", all %s held at IBKR" % fmt(there, 0))
    if state == "partial" and not differs:
        out += " of %s" % fmt(qty, 0)
    elif state == "low" and h.get("stop_word") == "ALIGNED" and state_pause_floor(h):   # 1.15.0 [STOP-WORD]
        out += ", at the state rule's floor %s (Exit Plan stop check: ALIGNED)" % state_pause_floor(h)
    elif state == "low" and not h.get("exit_not_read"):             # 1.20.1 [NOT-READ]: no level of today to set it beside
        out += ", below the plan's %s" % fmt(h.get("stop"))
    return out


def _pick_control(p: Dict[str, Any], dec: str) -> str:
    """1.7.0: OK | VERIFY: <reason> | n/a for a pick of today's plan (n/a: no order is asked for, so none is checked)."""
    if p.get("review_reason"):
        return "VERIFY: %s" % p["review_reason"]
    return "OK" if dec == "BUY" else "n/a"


def _pick_order(p: Dict[str, Any], dec: str) -> Tuple[str, Optional[float]]:
    """1.7.0: (what the capture shows at IBKR for a pick, the shares of its working order or None)."""
    st = p.get("status") or ""
    if st == "EXECUTED":
        return "FILLED (bought today)", None
    if st != "OPEN" or not p.get("qty"):
        return "", None
    if p.get("placed"):
        o_qty = sum(q for _, q in p["placed"])
        o_px = ", ".join(sorted(set(fmt(px) if px is not None else "no limit" for px, _ in p["placed"])))
        plan = "" if abs(o_qty - p["qty"]) < 1e-6 else " (the plan sized %s)" % fmt(p["qty"], 0)
        if p.get("placed_stale"):
            part = p.get("placed_day") or o_qty                     # 1.20.3: it may be a part of what is listed
            return "%s read before a US close: %s share(s) at %s%s - not confirmed since" % (
                "DAY ORDER" if part >= o_qty - 1e-6 else "DAY ORDER FOR %s OF THEM" % fmt(part, 0), fmt(o_qty, 0), o_px, plan), o_qty
        if p.get("placed_unsure"):                                  # 1.20.3
            return "LISTED at IBKR: up to %s share(s) at %s%s - to be verified there" % (fmt(o_qty, 0), o_px, plan), o_qty
        if p.get("maybe_placed"):
            return "LISTED at IBKR: %s share(s) at %s%s, and an order that may buy it as well and could not be read - to be verified there" % (fmt(o_qty, 0), o_px, plan), o_qty
        if p.get("order_excess") and order_duplicate(p["placed"], p["qty"]):      # 1.10.1 [DUPLICATE]
            return "%d WORKING orders at IBKR: %s share(s) at %s - duplicate, keep %s" % (
                len(p["placed"]), fmt(o_qty, 0), o_px, fmt(p["qty"], 0)), o_qty
        if p.get("order_excess"):                                   # 1.10.0
            return "WORKING at IBKR: %s share(s) at %s - reduce it to the plan's %s" % (
                fmt(o_qty, 0), o_px, fmt(p["qty"], 0)), o_qty
        return "WORKING at IBKR: %s share(s) at %s%s" % (fmt(o_qty, 0), o_px, plan), o_qty
    if p.get("maybe_placed"):                                       # 1.20.3
        return "an order that may already buy it could not be read: to be verified at IBKR", None
    return ("NOT PLACED" if dec == "BUY" else ""), None


def _page_views(sym: str, d: Dict[str, Any]) -> List[Tuple[str, str, str]]:
    """What each other page's own rule says about sym: [(page, its words, the verb those words imply)].
    The verb is SELL, HOLD, BUY, WATCH, or SIZE (a trim to the position cap - a size, never a decision)."""
    out: List[Tuple[str, str, str]] = []
    pf, pf2 = d.get("pf") or {}, d.get("pf2") or {}
    if pf.get("read") and sym in (pf.get("rows") or {}):
        m = pf["rows"][sym]
        out.append((PFD_TAB, m, "SELL" if any(m.startswith(w) for w in _SELL_WORDS) else
                    "SIZE" if m.startswith("TRIM") else "BUY" if m.startswith(("BUY", "ADD")) else "HOLD"))
    if pf2.get("read") and sym in (pf2.get("rows") or {}) and (pf2["rows"][sym] or {}).get("signal"):
        y = pf2["rows"][sym]
        out.append((PF2_TAB, y["signal"], "SELL" if y["verb"] == "SELL" else "HOLD"))
    for tab, page in ((T10_TAB, d.get("t10") or {}), (V2_TAB, d.get("v2") or {})):
        if page.get("read") and sym in (page.get("seats") or {}):
            words, sized = _seat_text(page, sym)
            out.append((tab, words, "BUY" if sized else "WATCH"))
    return out


def _differs(dec: str, held: bool, h: Optional[Dict[str, Any]], views: Sequence[Tuple[str, str, str]],
             tol_pct: float, pf2: Dict[str, Any]) -> List[str]:
    """The pages whose own rule implies another decision than the final one (analysis only)."""
    out: List[str] = []
    for page, _, verb in views:
        if verb == "SIZE":
            continue
        if held and page in (T10_TAB, V2_TAB):
            implied = "BUY" if verb == "BUY" else "HOLD"            # a held name seated on a Top 10 page is a hold
        else:
            implied = verb
        if implied != dec:
            out.append(page)
        elif page == PF2_TAB and dec == "HOLD" and h is not None:   # the same verb with another stop
            y = (pf2.get("rows") or {}).get(h["symbol"]) or {}
            stop = h.get("stop")
            if y.get("verb") == "RAISE STOP" and y.get("level") and stop and abs(y["level"] - stop) / stop * 100.0 > tol_pct:
                out.append(page + " (stop %s)" % fmt(y["level"]))
    return out


def analysis_readings(final: Sequence[Dict[str, Any]]) -> List[str]:
    """1.7.1 [ALIGN-TEXT] PURE: '<symbol> (<page>: <its own reading>)' for each held stock whose final row carries
    another page's own reading (its "Analysis differs on"), in the order of the final rows; [] when none."""
    out: List[str] = []
    for r in final or []:
        if not r.get("held") or not r.get("differs"):
            continue
        pages = [text(p).split(" (")[0] for p in r["differs"]]
        said = ["%s: %s" % (p, text(w)) for p, w, _ in r.get("views") or [] if p in pages and text(w)]
        out.append("%s (%s)" % (r["symbol"], "; ".join(said) or ", ".join(r["differs"])))
    return out


def final_decisions(d: Dict[str, Any], tol_pct: float = 1.0) -> List[Dict[str, Any]]:
    """One row per stock named by this run's sources: every holding (Exit Plan), every pick and pipeline name of
    today's plan, every seat on either Top 10 page. Each row has ONE decision out of DECISIONS, decided by the rule
    of record; the other pages' own readings ride along as analysis. Sorted SELL, BUY, HOLD, WATCH, DO NOT INVEST."""
    rows: Dict[str, Dict[str, Any]] = {}
    pf2 = d.get("pf2") or {}
    pf = d.get("pf") or {}
    news_note = ("; the News & Macro Gate reads %s (observe-only: it does not change the decision yet)" %
                 d["news"]["verdict"].replace("_", " ")) if d.get("news_live") else ""

    def put(sym: str, dec: str, do: str, rule: str, why: str, held: bool, h: Optional[Dict[str, Any]] = None,
            qty: Any = None, limit: str = "", stop: Any = None, cost: Optional[float] = None,
            control: str = "n/a", order: str = "", order_qty: Optional[float] = None) -> None:
        views = _page_views(sym, d)
        rows[sym] = {"symbol": sym, "decision": dec, "do": do, "qty": qty, "limit": limit, "stop": stop, "cost": cost,
                     "why": why, "rule": rule, "views": views, "held": held,
                     "differs": _differs(dec, held, h, views, tol_pct, pf2),
                     "control": control, "order": order, "order_qty": order_qty}             # 1.7.0

    def put_lot(sym: str, dec: str, do: str, rule: str, why: str, h: Dict[str, Any], qty: Any, control: str, order: str) -> None:
        """1.20.0 [LOTS]: one row a stock whatever its lots (the last lot's shares stood for all): a sale of any lot is the decision, with
        the shares that every sale touches; else the whole position. The highest stop, each lot's words and any VERIFY stay."""
        was = rows.get(sym)
        if was is None:
            put(sym, dec, do, rule, why, True, h, qty=qty, stop=h.get("stop"), control=control, order=order)
            return
        lots = [(was["decision"], was["qty"]), (dec, qty)]
        first = min((x for x, _q in lots), key=lambda x: _DEC_ORDER[x])
        part = [q for x, q in lots if x == first or first != "SELL"]
        both = lambda a, b, sep: a if not b or b in a else b if not a else a + sep + b  # noqa: E731
        put(sym, first, both(was["do"], do, " "), rule if dec == first else was["rule"], both(was["why"], why, "; "), True, h,
            qty=None if any(q is None for q in part) else sum(part), stop=max((x for x in (was["stop"], h.get("stop")) if x is not None), default=None),
            control=next((c for c in (was["control"], control) if c.startswith("VERIFY")), control), order=both(was["order"], order, "; "))

    # the steps section A already gives (Codex P1 x2, #1000): a stop to place or repair, a verification, a working buy's
    # stop and funding - the final row carries them word for word, so no page drops an instruction the plan gives
    own_steps: Dict[Tuple[str, str], List[str]] = {}                # 1.19.0: by source too - a pick's step is no holding's
    for st in d.get("steps") or []:
        if st.get("source") in ("Exit_Plan", "Daily_Plan") and st.get("symbol") not in (None, "ALL"):
            own_steps.setdefault((st["source"], st["symbol"]), []).append(st["do"])
    for h in d.get("holdings") or []:
        dec, do = _holding_decision(h)
        if own_steps.get(("Exit_Plan", h["symbol"])):
            do = " ".join(own_steps[("Exit_Plan", h["symbol"])])
        if pf.get("read") and (pf.get("rows") or {}).get(h["symbol"], "").startswith("TRIM") and dec == "HOLD":
            do += " Above the position cap: no new buys of it (a trim is the owner's call)."
        rule, why, oh = "Exit Plan", h.get("why", ""), h.get("owner")           # 1.14.0 [OWNER-HOLD]
        if owner_holding(h):
            rule, why = "Owner", "%s. Exit Plan: %s" % (owner_measure(h, oh), why)
        elif oh:
            why = "%s %s" % (owner_note(h, oh, oh["max_loss"]), why)
        put_lot(h["symbol"], dec, do, rule, why, h, sale_quantity(h, dec), _holding_control(h), _holding_order(h, tol_pct))
    plan_rows = [(p, False) for p in d.get("picks") or []] + [(p, True) for p in d.get("pipeline") or []]
    for p, in_pipe in plan_rows:
        sym = p["symbol"]
        if sym in rows:
            continue                                                # a holding, or a pick listed before: decided
        control, order, o_qty = "n/a", "", None
        if in_pipe:
            dec, do = "WATCH", "Not today's pick: %s." % (text(p.get("waiting")).rstrip(". ") or "waiting for the plan")      # 1.20.2
            why = p.get("reason") or ""
        else:
            dec, do = _pick_decision(p)
            if own_steps.get(("Daily_Plan", sym)):
                do = " ".join(own_steps[("Daily_Plan", sym)])
            why = (p.get("reason") or "") + (news_note if dec == "BUY" else "")
            control = _pick_control(p, dec)
            order, o_qty = _pick_order(p, dec)
        put(sym, dec, do, "Daily Plan", why.strip("; "), False,
            qty=p.get("qty") if dec == "BUY" else None,
            limit="%s - %s" % (fmt(p.get("zone_low")), fmt(p.get("zone_high"))) if dec == "BUY" else "",
            stop=p.get("stop") if dec == "BUY" else None,
            cost=commit_cost(p) if dec == "BUY" else None,
            control=control, order=order, order_qty=o_qty)
    for tab, page in ((T10_TAB, d.get("t10") or {}), (V2_TAB, d.get("v2") or {})):
        for sym in sorted((page.get("seats") or {}) if page.get("read") else {}):
            if sym in rows:
                continue
            _, sized = _seat_text(page, sym)
            put(sym, "WATCH", ("Do not buy from the Top 10 pages: it is not a pick of today's plan." if sized else
                               "On the Top 10 list; not a pick of today's plan."), "Daily Plan",
                "The Top 10 pages rank and research; only the Daily Plan's cut is an order.", False)
    out = list(rows.values())
    out.sort(key=lambda r: (_DEC_ORDER[r["decision"]], r["symbol"]))
    return out


def final_rows(decisions: Sequence[Dict[str, Any]], stamp: str) -> List[List[Any]]:
    """The Final_Decisions tab: a header and one row per stock (plain values; read by the other pages)."""
    out: List[List[Any]] = [list(FINAL_HEAD)]
    for r in decisions:
        out.append([r["symbol"], r["decision"], r["do"], "" if r["qty"] is None else round(float(r["qty"]), 4), r["limit"],
                    "" if r["stop"] is None else round(float(r["stop"]), 4),
                    "" if r["cost"] is None else round(float(r["cost"])),
                    r["why"][:400], r["rule"], " · ".join("%s: %s" % (p, w) for p, w, _ in r["views"])[:600],
                    ", ".join(r["differs"]) or "none", stamp, __version__,
                    (r.get("control") or "n/a")[:300], (r.get("order") or "")[:300]])                 # 1.7.0
    return out


OLD_BUY = "No order: this BUY was decided by an earlier run, before new buys were kept on paper or before today's page was built."


def retired_buys(rows: Sequence[Sequence[Any]]) -> Optional[List[List[Any]]]:
    """1.19.0 [NO-OLD-BUY] PURE: Final_Decisions with every BUY turned into WATCH and its order cells emptied; None when it
    holds no BUY (or is not that table), so nothing is written."""
    if not rows or [text(c) for c in list(rows[0])[:3]] != FINAL_HEAD[:3]:
        return None
    out, found = [list(rows[0])], False
    for row in rows[1:]:
        row = list(row)
        if len(row) > 1 and text(row[1]).upper() == "BUY":
            found = True
            row += [""] * (len(FINAL_HEAD) - len(row))
            row[1], row[2] = "WATCH", OLD_BUY
            row[3] = row[4] = row[5] = row[6] = ""
        out.append(row)
    return out if found else None


# ----------------------------------------------------------------------------- #
# 1.3.0 [IBKR]: the broker's own cash and working orders, from the read-only capture (pure)
# ----------------------------------------------------------------------------- #
def day_order_on() -> bool:
    return _env("TFB_TAP_DAY_ORDER", "on").lower() not in ("off", "0", "false", "no")


def order_size_on() -> bool:
    """1.10.0 [ORDER-SIZE]: a working buy bigger than the plan's size reads REDUCE ORDER (off = 1.9.0)."""
    return _env("TFB_TAP_ORDER_SIZE", "on").lower() not in ("off", "0", "false", "no")


def precut_on() -> bool:
    """1.10.0 [PRE-CUT]: before the day's cut, the last plan's OPEN picks read WAIT FOR TODAY'S CUT (off = 1.9.0)."""
    return _env("TFB_TAP_PRECUT", "on").lower() not in ("off", "0", "false", "no")


def ticket_on() -> bool:
    """1.11.0 [TICKET]: an OPEN pick whose ticket is not whole reads WATCH (off = 1.10.1)."""
    return _env("TFB_TAP_TICKET", "on").lower() not in ("off", "0", "false", "no")


def stop_under_on() -> bool:
    """1.12.0 [STOP-UNDER]: a holding priced at or under the plan's stop is not asked to raise or place a sell stop
    there without saying that it is a sale now (off = 1.11.0)."""
    return _env("TFB_TAP_STOP_UNDER", "on").lower() not in ("off", "0", "false", "no")


def under_stop(h: Dict[str, Any]) -> bool:
    """1.12.0 [STOP-UNDER] (pure): the holding's price (the Exit Plan's live quote, else its last close) is at or
    under the plan's stop, so a sell stop at the plan's stop would trigger at once."""
    last, stop = h.get("last"), h.get("stop")
    return bool(last and stop and 0 < last <= stop)                # a price above zero at or under the stop


STATE_PAUSE = re.compile(r"the state rule does not sell it while the close stays above ([0-9][0-9,]*(?:\.[0-9]+)?)")


def state_pause_floor(h: Dict[str, Any]) -> Optional[str]:
    """1.14.1 [STATE-PAUSE] (pure): the floor exit_plan 1.12.0's state rule holds a first stop above, read from the
    Exit Plan's Why ("... the state rule does not sell it while the close stays above 77.69 ..."); None without it.
    Its "[observe]" note ("a first stop would not be sold") changes nothing and is not read."""
    m = STATE_PAUSE.search(text(h.get("why")))
    return m.group(1) if m else None


def under_text(h: Dict[str, Any], tail: str) -> str:
    """1.12.0 [STOP-UNDER] (pure): the step for a holding at or under its plan stop. The Exit Plan's rule acts on
    the close; a sell stop placed above the price fills at once, so placing it is the decision to sell today.
    1.14.1 [STATE-PAUSE]: when the Exit Plan holds the stop under the state rule, the step says so."""
    sym, stop = h["symbol"], fmt(h.get("stop"))
    head = ("%s is at %s, at or under the plan's stop %s: a sell stop at %s now would fill at once - placing it is a "
            "sale at market today, not a protective stop. " % (sym, fmt(h.get("last")), stop, stop))
    floor = state_pause_floor(h)
    if floor:
        return (head + "The Exit Plan holds it under the state rule: the US market is in a shock and still falling, "
                "so the plan does not sell while %s closes above %s; a close at or under %s, or any other market state, "
                "returns the sale. A stop working at IBKR still fills. %s" % (sym, floor, floor, tail)).strip()
    return (head + "The Exit Plan's rule acts on the close: if %s closes at or under %s, its next run asks for the "
            "sale. %s" % (sym, stop, tail)).strip()


def ticket_problem(p: Dict[str, Any]) -> str:
    """1.11.0 [TICKET] (pure): why the ticket of a pick cannot be published as a long buy, or "" when it can. The
    shares are a positive number; the lower limit, the upper limit and the stop are there and above zero; the lower
    limit is at or under the upper; the stop is under the lower limit. Every fault is named, joined by '; '."""
    out: List[str] = []
    q = num(p.get("qty"))
    if q is None or q <= 0:
        out.append("the share count %s is not a positive number" % (fmt(p.get("qty"), 0) or text(p.get("qty")) or "(blank)"))
    lo, hi, st = num(p.get("zone_low")), num(p.get("zone_high")), num(p.get("stop"))
    gone = [n for n, v in (("the lower limit", lo), ("the upper limit", hi), ("the stop", st)) if v is None or v <= 0]
    if gone:
        names = gone[0] if len(gone) == 1 else ", ".join(gone[:-1]) + " and " + gone[-1]
        out.append("%s %s missing or not above zero" % (names, "is" if len(gone) == 1 else "are"))
    if lo is not None and hi is not None and lo > 0 and hi > 0 and lo > hi:
        out.append("the buy range is inverted (lower limit %s above the upper limit %s)" % (fmt(lo), fmt(hi)))
    if st is not None and st > 0 and lo is not None and lo > 0 and st >= lo:
        out.append("the stop %s is not under the buy range (lower limit %s)" % (fmt(st), fmt(lo)))
    return "; ".join(out)


def order_excess(placed: Sequence[Tuple[Optional[float], float]], plan_qty: Any) -> Optional[Tuple[float, float]]:
    """1.10.0 [ORDER-SIZE] (pure): (the working order's shares, the plan's shares) when the order is bigger than the
    plan by one share or more, else None."""
    try:
        oq, pq = sum(float(q) for _, q in placed or []), float(plan_qty or 0)
    except (TypeError, ValueError):
        return None
    return (oq, pq) if pq > 0 and oq >= pq + 1 - 1e-9 else None


def order_duplicate(placed: Sequence[Tuple[Optional[float], float]], plan_qty: Any) -> Optional[Tuple[int, str]]:
    """1.10.1 [DUPLICATE] (pure): (how many working buys, what to do with the one that is kept) when a pick has two
    or more working buys that together are over the plan's size (order_excess), else None. The kept order: "keep"
    when one of them is of the plan's size, "reduce" when one is bigger than the plan, "raise" when every one is
    smaller than the plan (Codex P2 on #1128: two orders of 15 against a plan of 24 cannot be "reduced" to 24)."""
    if not order_excess(placed, plan_qty) or len(placed) < 2:
        return None
    pq = float(plan_qty)
    if any(abs(float(q) - pq) < 1 - 1e-9 for _, q in placed):
        return len(placed), "keep"
    return len(placed), ("reduce" if any(float(q) > pq for _, q in placed) else "raise")


def duplicate_text(symbol: str, placed: Sequence[Tuple[Optional[float], float]], plan_qty: float) -> str:
    """1.10.1 [DUPLICATE] (pure): the step's first sentence for a duplicated buy."""
    n, what = order_duplicate(placed, plan_qty) or (0, "keep")
    rest = "the other %d" % (n - 1) if n > 2 else "the other"
    keep = ("Keep one order of %s shares and cancel %s." % (fmt(plan_qty, 0), rest) if what == "keep" else
            "Keep one order, %s it to %s shares, and cancel %s." % (what, fmt(plan_qty, 0), rest))
    return "Cancel the duplicate: %d buy orders for %s are working at IBKR (%s shares in all); the plan sizes %s. %s" % (
        n, symbol, fmt(sum(q for _, q in placed), 0), fmt(plan_qty, 0), keep)


def us_close_between(a: _dt.datetime, b: _dt.datetime) -> bool:
    """1.7.0: a US session close lies in (a, b]. The session table is consistency_check.SESSIONS (weekdays, 16:00
    New York). 1.19.1 [US-CALENDAR]: a closed day has no close and a half day closes at 13:00."""
    if b <= a:
        return False
    from scripts.consistency_check import SESSIONS, _NEW_YORK, session_hours  # noqa: PLC0415
    for tz, days, opens, closes in SESSIONS:
        if tz is not _NEW_YORK:                                     # the capture is the IBKR (US) account's
            continue
        d, last = a.astimezone(tz).date(), b.astimezone(tz).date()
        while d <= last:
            hours = session_hours(tz, days, opens, closes, d)
            if hours:
                close = _dt.datetime(d.year, d.month, d.day, *hours[1], tzinfo=tz)
                if a < close <= b:
                    return True
            d += _dt.timedelta(days=1)
    return False


def us_traded_between(a: _dt.datetime, b: _dt.datetime) -> bool:
    """1.13.0 [KEEP-DECISION]: some part of a regular US session lies in (a, b] - a close in it, or b inside a
    session, its opening minute included (1.19.1). The same table as us_close_between."""
    if b <= a:
        return False
    if us_close_between(a, b):
        return True
    from scripts.consistency_check import SESSIONS, _NEW_YORK, session_hours  # noqa: PLC0415
    for tz, days, opens, closes in SESSIONS:
        if tz is not _NEW_YORK:
            continue
        t = b.astimezone(tz)
        hours = session_hours(tz, days, opens, closes, t.date())
        if hours:
            start = _dt.datetime(t.year, t.month, t.day, *hours[0], tzinfo=tz)
            end = _dt.datetime(t.year, t.month, t.day, *hours[1], tzinfo=tz)
            if start <= t <= end:                                   # 1.19.1: from the opening minute itself, as us_session_open()
                return True
    return False


def apply_capture(holdings: List[Dict[str, Any]], plan: Dict[str, Any], cap: Optional[Dict[str, Any]],
                  max_age_h: float, now: Optional[_dt.datetime] = None) -> Dict[str, Any]:
    """Put the capture's working stops on the holdings and return the broker view:
    {"used", "why", "at", "cash", "reserved", "open_orders": {SYM: [(limit, qty)]}}. Not used (holdings untouched)
    when there is no capture, it could not be read, or it is older than max_age_h."""
    out: Dict[str, Any] = {"used": False, "why": "", "at": "", "cash": None, "reserved": 0.0, "open_orders": {}}
    if not cap:
        out["why"] = "no capture given"
        return out
    if not cap.get("ok"):
        out["why"] = cap.get("reason") or "capture not read"
        return out
    if cap["age_h"] > max_age_h:
        out["why"] = "the newest capture is %.0f h old (limit %.0f h)" % (cap["age_h"], max_age_h)
        at = cap.get("as_of")                                       # 1.13.0 [KEEP-DECISION]: only old, market shut since
        out["quiet"] = bool(now is not None and isinstance(at, _dt.datetime) and at.tzinfo is not None
                            and us_shut_since(at, now))                  # 1.19.1: one reading of an open session
        return out
    from core.symbols.security import security_key  # noqa: PLC0415
    from scripts.ibkr_capture import believed_at, by_security, reserved_usd, sale_doubt, security_of, stop_cover  # noqa: PLC0415
    cap = believed_at(cap, now) if now is not None else cap              # 1.20.3 [DAY-STOP]
    # 1.20.3 [ONE-SECURITY]: the broker's lists under one word a security, as the receipt reads them: a class share's own stop, written QQA.B by the
    # broker and QQA-B.US by the workbook, was not seen, and the page asked for a second one. Each side by its own rule: the broker's "QQA N" is a class of QQA, the workbook's QQA.N is QQA of the New York
    # exchange. What is shown keeps the workbook's spelling
    cap = by_security(cap)
    picks = {p["symbol"]: security_key(p["symbol"]) for p in (plan["picks"] if plan.get("is_today") else []) if p["status"] == "OPEN"}
    shown = {**cap["spelt"], **{security_key(h["symbol"]): h["symbol"] for h in holdings}, **{k: sym for sym, k in picks.items()}}
    usd = min(x for x in (cap.get("cash_usd"), cap.get("settled_usd")) if x is not None)
    held_back, complete = reserved_usd(cap, set(picks.values()))
    # 1.20.3: a pick's own order is counted at its own price when the buys are funded; one whose price does not stand costs what nobody knows. (A plain
    # market order is counted at the highest price that the plan allows, as before.)
    complete = complete and not any(px is None or px <= 0 for k in picks.values() if cap["buys_unsure"].get(k) for px, _q in cap["buys"].get(k) or [])
    # [POSSIBLE-SALE] an order that is or may be a sale and could not be read may be the stop of a holding: of the one that it names, or of any
    unread = [dict(o, key=security_of(o["symbol"]) if o.get("symbol") else "") for o in cap.get("unread") or []]
    sales = [o for o in unread if sale_doubt(o)]

    def doubts(key: str) -> List[Tuple[Optional[float], float, str]]:
        return cap["stops_unsure"].get(key, []) + [(None, o.get("qty") or cap["positions"].get(key) or 1.0, sale_doubt(o)) for o in sales if o["key"] in ("", key)]

    def most_sold(key: str) -> float:
        """The most that the sales listed on a share may sell: its stops, or its limits, each with every order in doubt that may be of that kind. A
        size that nobody knows is no size."""
        loose = sum(o.get("qty") or float("inf") for o in sales if o["key"] in ("", key))
        return max(sum(q for _px, q in cap["stops"].get(key, [])) + sum(q for _px, q, _why in cap["stops_unsure"].get(key, [])), sum(q for _px, q in cap["limits"].get(key, []))) + loose
    # a working buy on another name without a limit price holds an unknown amount: the broker's cash is then not
    # used for the funding check at all (Codex P1, #972) - the page falls back to the cash ledger and says why
    out.update({"used": True, "at": cap["as_of"].astimezone(RIYADH).strftime("%Y-%m-%d %H:%M"),
                "cash": max(0.0, usd - held_back) * PEG if complete else None,
                "reserved": held_back * PEG, "complete": complete,
                "open_orders": {sym: cap["buys"][k] for sym, k in picks.items() if k in cap["buys"]},
                "all_buys": {shown[k]: rows for k, rows in cap["buys"].items()},      # 1.19.2 [NEWS-WORD]: every working purchase, a pick's or not
                # 1.3.3: the stop orders already working on a pick (an attached bracket stop):
                # (lowest read price, shares at a read price, shares at an unread price, shares already held).
                # The capture does not say which order a stop belongs to, so stops are counted against the
                # shares already held first (Codex P2 x2, #975).
                "open_stops": {sym: stop_summary(cap, k) for sym, k in picks.items() if cap["stops"].get(k)},
                "stop_doubts": {sym: doubts(k) for sym, k in picks.items() if doubts(k)},
                "listed_sales": {sym: most_sold(k) - (cap["positions"].get(k) or 0.0) for sym, k in picks.items()},
                # sales of a pick that no purchase and no holding explains: of more shares than are held
                "bare_sales": {sym: rows for sym, k in picks.items() for rows in [[(w, px, q) for w, part in (("stop", "stops"), ("limit", "limits")) for px, q in cap[part].get(k, [])]]
                               if rows and sum(q for _w, _px, q in rows) > (cap["positions"].get(k) or 0.0) + 1e-6},
                # an unread order that may be this purchase: one that names it, or one whose share nobody can tell
                "maybe_buys": {sym: next(iter(sorted((o["key"] for o in unread if o["key"] in ("", k) and o.get("side") != "SELL"), reverse=True)), None) for sym, k in picks.items()},
                "unsure_buys": {sym: cap["buys_unsure"][k] for sym, k in picks.items() if cap["buys_unsure"].get(k)},      # 1.20.3: what it still buys is not said plainly
                "unread": list(cap.get("unread") or [])})                  # 1.11.0: ibkr_capture 1.4.0's unread orders
    if now is not None:                                             # 1.3.2: market-open hours since the capture
        from scripts.consistency_check import open_hours  # noqa: PLC0415
        out["market_h"] = open_hours(cap["as_of"], now)
        # 1.7.0: the working buys that are day orders, and whether their session has closed since the capture
        out["day_buys"] = {sym: cap["day_buys"][k] for sym, k in picks.items() if k in cap["day_buys"]}
        out["all_day_buys"] = {shown[k]: q for k, q in cap["day_buys"].items()}        # 1.19.2 [NEWS-WORD]
        out["us_closed"] = us_close_between(cap["as_of"], now)
        out["shut"] = us_shut_since(cap["as_of"], now)              # 1.18.1 [CLOSED-MARKET]
    closed = cap.get("closed_today") or {}                          # 1.8.0
    for h in holdings:
        key = security_key(h["symbol"])
        h["at_broker"] = key in cap["positions"]
        h.pop("closed_at_broker", None)
        h.pop("broker_unread", None)
        h.pop("broker_unsure", None)
        h.pop("open_doubts", None)
        h.pop("broker_limits", None)
        if h["at_broker"]:
            h["broker_stop"], h["broker_cover"] = stop_cover(cap, key)
            if cap["limits"].get(key):                              # 1.20.3
                h["broker_limits"] = cap["limits"][key]
            if doubts(key):                                         # 1.16.1 [COVER-CONFIRMED] (Codex P2, #1242)
                h["broker_unsure"] = doubts(key)
            h["broker_qty"] = cap["positions"][key]
            h["broker_unread"] = stop_summary(cap, key)[2]          # 1.11.0 [STOP-UNREAD]
        elif key in closed:
            h["closed_at_broker"] = True                            # 0 shares, with a P&L for the day
            # a sell order still working on a closed position can open a short (Codex P1, #1039)
            h["open_sells"] = ([("stop", px, q) for px, q in cap["stops"].get(key, [])] +
                               # 1.16.1 [COVER-CONFIRMED]: a stop that is not confirmed may still sell
                               [("stop", px, q) for px, q, _why in cap["stops_unsure"].get(key, [])] +
                               [("limit", px, q) for px, q in cap["limits"].get(key, [])] +
                               [("order", None, o.get("qty") or 1.0) for o in sales if o["key"] == key and o.get("side") == "SELL"])
            # 1.20.3: one that may be a sale, or may be a sale of it: to be verified, and neither cancelled nor passed over
            h["open_doubts"] = [(None, o.get("qty") or 1.0, sale_doubt(o)) for o in sales if not o["key"] or (o["key"] == key and o.get("side") != "SELL")]
    return out


def unsure_text(h: Dict[str, Any]) -> str:
    """1.16.1 [COVER-CONFIRMED] (pure): the stop orders IBKR lists on a holding without confirming them as working
    cover, in the Exit Plan's own words ("a stop order at 50.00 on 10 share(s) that the capture does not confirm
    as working (its status reads X)"); "" when there is none."""
    rows = [r for r in (h.get("broker_unsure") or []) if len(r) == 3 and (num(r[1]) or 0) > 0]
    if not rows:
        return ""
    from scripts import exit_plan  # noqa: PLC0415 - one wording for one fact
    return exit_plan._unsure_words(rows)


def over_stopped(h: Dict[str, Any]) -> float:
    """1.20.3 (pure): the shares that the confirmed stops of a holding would sell beyond what is held."""
    return max(0.0, (h.get("broker_cover") or 0.0) - (h.get("qty") or 0.0)) if h.get("qty") else 0.0


def sales_there(h: Dict[str, Any], limits: bool = True) -> str:
    """1.20.3 (pure): the one answer to whether another instruction may be given on a holding: the orders at IBKR that sell its shares, or may sell them, and
    that the holding's own stop does not explain - working sale limits, stops for more than is held, and every order in doubt. "" when there is none. limits=False: for what is no sale, where a target order beside the stop is nothing to check."""
    return " and ".join(x for x in (open_sells_text({"open_sells": [("a sale limit at", px, q) for px, q in (h.get("broker_limits") or [] if limits else [])]}),
                                    "stops for %s shares of the %s that are held" % (fmt(h["broker_cover"], 0), fmt(h["qty"], 0)) if over_stopped(h) > 1e-6 else "", unsure_text(h)) if x)


def sale_first(h: Dict[str, Any], limits: bool = True) -> str:
    """1.20.3 (pure): what stands before an instruction on a holding while another order may sell its shares; "" when there is none. The decision and its
    urgency stay; what is asked for is a total, with what those orders sell counted in."""
    said = sales_there(h, limits)
    return "First check at IBKR %s: which share it sells, whether it works and what is left of it - no share is sold twice. " % said if said else ""


def _unread_sale(rows: Optional[Sequence[Any]]) -> bool:
    """1.20.3 (pure): whether one of the orders in doubt is of no proved kind: it may be a sale at the market, and nobody may call it a stop."""
    return any(text(r[2]).startswith("its row ") for r in rows or [])


def open_sells_text(h: Dict[str, Any]) -> str:
    """1.8.0 (Codex P1, #1039): the sell orders the capture still shows working on a position IBKR closed today,
    e.g. "stop 80.98 for 24 shares; limit 99.50 for 24 shares" ("" when none)."""
    return "; ".join("%s %s for %s shares" % (kind, fmt(px) if px is not None else "(price not read)", fmt(q, 0))
                     for kind, px, q in h.get("open_sells") or [])


def open_doubts_text(h: Dict[str, Any]) -> str:
    """1.20.3 [POSSIBLE-SALE] (pure): the orders that may still sell a position that IBKR closed today, in the exit plan's words; "" when there is none."""
    if not h.get("open_doubts"):
        return ""
    from scripts import exit_plan  # noqa: PLC0415
    return exit_plan._unsure_words(h["open_doubts"])


def _also_listed(sym: str, doubts: str) -> str:
    """1.20.3 (pure): a second order that may sell the shares is said beside the first, never dropped for it."""
    return " IBKR also lists %s: check there whether it sells %s." % (doubts, sym) if doubts else ""


def stop_state(h: Dict[str, Any], tol_pct: float) -> str:
    """How the broker's stop orders stand against the plan's stop, when the capture gave them:
    "" (not known) | none | partial | unpriced | low | ok. 1.11.0: shares whose stop price was not read
    (broker_unread) keep it from "ok" - a read price on some shares says nothing of the others."""
    cover, qty, stop, bs = h.get("broker_cover"), h.get("qty") or 0, h.get("stop"), h.get("broker_stop")
    if cover is None or not stop:
        return ""
    if cover <= 0:
        return "none"
    if qty and cover < qty - 1e-6:
        return "partial"
    if bs is None:
        return "unpriced"
    if bs < stop * (1 - tol_pct / 100.0):
        return "low"
    return "unpriced" if (h.get("broker_unread") or 0) > 1e-6 else "ok"     # 1.11.0 [STOP-UNREAD]


def own_stop_word(h: Dict[str, Any], ev: Optional[Dict[str, Any]], tol_pct: float) -> str:
    """1.15.0 [STOP-WORD] (pure): the word the Exit Plan's own rule gives this holding on the capture THIS page read -
    exit_plan.stop_check(), the one rule, on exit_plan.broker_evidence() of that capture. What the rule takes from
    the Exit Plan's decision is read from its page: the stop of record, the share count, the state rule's floor
    (from the Why) and the owner's manual sale under a cash offer (the word BY DECISION itself). "" when there is
    no usable evidence or no stop of record."""
    if not ev or not ev.get("ok") or not h.get("stop"):
        return ""
    from scripts import exit_plan  # noqa: PLC0415 - the one rule
    floor = num(state_pause_floor(h))
    res = {"ok": True, "stop": h["stop"], "shares": h.get("qty") or 0.0,
           "offer_held": text(h.get("stop_check")) == "BY DECISION",
           "state_pause": floor is not None, "state_floor": floor}
    return exit_plan.stop_check(h["symbol"], res, ev, {"stop_check_tol": tol_pct})[0]


def settle_stop_word(h: Dict[str, Any], ev: Optional[Dict[str, Any]], same: bool, tol_pct: float) -> Tuple[str, str]:
    """1.15.0 [STOP-WORD] (pure): (the Exit Plan's word when it stands, else ""; the word this page's own capture
    gives when the Exit Plan's does not stand, else "").
    The word stands when this page read no usable capture of its own (the word is then the only reading), when it
    read the very capture the Exit Plan judged (`same`: the two pages name one capture time), or when the Exit
    Plan's own rule gives the same word on the capture read here. A capture on which that rule gives another word
    is newer than the Exit Plan's run: the page then shows that word, and says which one the Exit Plan read. A word
    this version does not know is shown as it is."""
    word = text(h.get("stop_check"))
    if not word:
        return "", ""
    from scripts import exit_plan  # noqa: PLC0415 - one identity for one share
    if (same and exit_plan._plain_key(h["symbol"]) not in ((ev or {}).get("ended") or ())) or word not in STOP_WORDS:      # 1.20.3: not where a day stop has ended since that run
        return word, ""
    if ev and not ev.get("ok") and ev.get("late"):
        # 1.16.1 [COVER-CONFIRMED] (Codex P2, #1242): this page's newest capture is too old for an open US session,
        # and the Exit Plan's word rests on that capture or an older one - neither confirms an order now
        return (word, "") if word == "NOT KNOWN" else ("", "NOT KNOWN")
    own = own_stop_word(h, ev, tol_pct)
    return (word, "") if not own or own == word else ("", own)


def stop_word_note(h: Dict[str, Any], word: str) -> Tuple[str, str]:
    """1.15.0 [STOP-WORD] (pure): (the Note of section B for a word that stands, its cell style ok | warn | bad).
    On a row the state rule holds, the words about the price name the rule's floor, as the Exit Plan judges them."""
    say, tone = STOP_WORDS.get(word, ("", "warn"))
    floor = state_pause_floor(h)
    if floor:
        say = {"ALIGNED": "stop at the state rule's floor %s" % floor,
               "BROKER LOOSER": "broker stop below the state rule's floor %s" % floor,
               "CONFLICT": "a broker stop works above the state rule's floor %s - the broker sells where the plan "
                           "holds" % floor,
               "SHARES DIFFER": "stop at the state rule's floor %s, IBKR's share count is not the plan's" % floor,
               }.get(word, say)
    return ("%s: %s" % (word, say) if say else word), tone


def own_stop_note(h: Dict[str, Any], d: Dict[str, Any], tol_pct: float) -> str:
    """The Note this page makes from its own reading of the broker stop (1.14.1's, word for word)."""
    bs, state = h.get("broker_stop"), stop_state(h, tol_pct)
    if offer_manual(h) and (state == "none" or (not state and bs is None)):
        return "cash offer: manual sale, no stop asked for"
    if state:
        return {"none": "no stop at IBKR",
                "partial": "stop covers %s of %s shares" % (fmt(h.get("broker_cover"), 0), fmt(h.get("qty"), 0)),
                "unpriced": "stop price not read", "low": "broker stop below the plan", "ok": "stop in place"}[state]
    if h.get("at_broker") is False and h.get("stop"):
        return "not at IBKR"
    if bs is None:
        return "broker orders not read" if d.get("broker_note") else "no broker stop read"
    return "broker stop below the plan" if h.get("stop") and bs < h["stop"] * (1 - tol_pct / 100.0) else "stop in place"


def holding_note(h: Dict[str, Any], d: Dict[str, Any], tol_pct: float) -> Tuple[str, str]:
    """(the Note of a holding in section B, its cell style). 1.15.0 [STOP-WORD]: the Exit Plan's word when it stands;
    when this page's own capture gives another word by the Exit Plan's rule, that word, and the one the Exit Plan
    read (h["stop_word"] and h["stop_own"], set by build()). The page's own derivation is kept for a page with no
    word. A holding with no rule, one sold at the broker and one to verify keep the Note they had."""
    state = stop_state(h, tol_pct)

    def style(note: str) -> str:
        return "ok" if note == "stop in place" else ("bad" if state in ("none", "partial") else ("warn" if note else "cell"))
    if h["action"] == "NO RULE":
        return "", style("")
    if h.get("sold_at_broker"):
        return "sold at IBKR today - record it in the ledger", style("sold at IBKR today - record it in the ledger")
    if h.get("review_reason"):
        return h["review_reason"], style(h["review_reason"])
    if h.get("stop_word"):
        note, tone = stop_word_note(h, h["stop_word"])
        if h.get("stop_own"):                       # the Exit Plan's word does not stand on the capture read here
            note = "%s (this page's own capture; the Exit Plan read %s)" % (note, h.get("stop_check"))
            tone = "warn" if tone == "ok" else tone
        return note, tone
    note = own_stop_note(h, d, tol_pct)
    return note, style(note)


def stop_word_line(d: Dict[str, Any]) -> Tuple[str, bool]:
    """1.15.0 [STOP-WORD] (pure): (the line under the tiles, whether it is an alert) - the Exit Plan's words, counted
    in its own order (h["stop_seen"], set by build()), with the time of the capture it judged them on; "" when no
    holding carries a word. A holding this page's own capture reads otherwise (h["stop_own"]) is counted apart,
    and a page with no capture of its own says so. Counts only: no symbol, no price."""
    rows = [h for h in d.get("holdings") or [] if h.get("stop_check") and h.get("action") != "NO RULE"]
    if not rows or not d.get("stop_word_on", True):
        return "", False
    seen: Dict[str, int] = {}
    for h in rows:
        if h.get("stop_seen"):
            seen[h["stop_seen"]] = seen.get(h["stop_seen"], 0) + 1
    order = [w for w in STOP_WORDS if w in seen] + sorted(w for w in seen if w not in STOP_WORDS)
    own = [h.get("stop_own") or "" for h in rows if not h.get("stop_seen")]
    at = text(d.get("exit_cap_at"))
    parts = ["%d %s" % (seen[w], w.lower()) for w in order]
    if own:
        parts.append("%d read otherwise by this page's own capture (see the Note)" % len(own))
    line = "STOP CHECK - the Exit Plan's word per holding%s: %s" % (
        " · IBKR capture of %s Riyadh" % at if at else "", " · ".join(parts))
    if not (d.get("broker") or {}).get("used"):
        line += " - not read again here: this page has no usable IBKR capture of its own"
    return line, any(STOP_WORDS.get(w, ("", "warn"))[1] == "bad" for w in list(seen) + own)


def word_holds_raise(h: Dict[str, Any]) -> bool:
    """1.15.0 [STOP-WORD] (pure): the Exit Plan's word stands and a step that asks to raise the broker stop to the
    stop of record would contradict it - an ALIGNED row (the Exit Plan calls the working stop right), and, on a row
    the state rule holds, CONFLICT and BROKER LOOSER (the Exit Plan sets the stop beside the rule's floor there)."""
    word = h.get("stop_word")
    return word == "ALIGNED" or (word in ("CONFLICT", "BROKER LOOSER") and state_pause_floor(h) is not None)


def floor_step(h: Dict[str, Any], step: Callable[[float, str, str], None], shares: str) -> None:
    """1.15.0 [STOP-WORD]: in place of "raise it to the plan's stop" on a row word_holds_raise() names - nothing on
    ALIGNED and on CONFLICT; on BROKER LOOSER beside the state rule's floor, the raise to the floor."""
    floor = state_pause_floor(h)
    if h.get("stop_word") != "BROKER LOOSER" or not floor:
        return
    sym, bs = h["symbol"], h.get("broker_stop")
    step(2.5, "The broker stop on %s (%s) is below the state rule's floor (%s), the close the Exit Plan sells on while "
              "it holds %s: raise it to %s for all %s. Not to the stop of record %s - the Exit Plan holds %s above the "
              "floor, and a stop there would sell where the plan does not." % (
                  sym, fmt(bs), floor, sym, floor, shares, fmt(h.get("stop")), sym),
         "state rule's floor %s · broker stop %s · stop of record %s" % (floor, fmt(bs), fmt(h.get("stop"))))


# ----------------------------------------------------------------------------- #
# The plan (pure)
# ----------------------------------------------------------------------------- #
def holding_steps(h: Dict[str, Any], tol_pct: float, broker_known: bool = True) -> List[Dict[str, Any]]:
    """The steps one holding asks for today, each {urgency, symbol, do, levels, why, source}."""
    sym, qty, stop, bs, act = h["symbol"], h.get("qty") or 0, h.get("stop"), h.get("broker_stop"), h["action"]
    steps: List[Dict[str, Any]] = []
    shares = "%s shares" % fmt(qty, 0) if qty else "the position"
    if h.get("sold_at_broker"):                                     # 1.8.0
        left = open_sells_text(h)
        if left:                                                    # Codex P1, #1039: an order still working
            return [{"urgency": 0.5, "symbol": sym, "kind": "sold", "source": "Exit_Plan",
                     "do": "IBKR shows %s sold today: the position is 0, but a sell order is still working on it (%s). "
                           "Cancel it at IBKR - with no shares it can open a short position - then record the sale in "
                           "the ledger (_Portfolio_CostBasis) from the broker's confirmation.%s" % (sym, left, _also_listed(sym, open_doubts_text(h))),
                     "levels": "plan stop %s · last %s · sell order still working" % (fmt(stop), fmt(h.get("last"))),
                     "why": h.get("why", "")}]
        if open_doubts_text(h):                                     # 1.20.3
            return [{"urgency": 0.5, "symbol": sym, "kind": "sold", "source": "Exit_Plan",
                     "do": "IBKR shows %s sold today: the position is 0. The capture also lists %s: check at IBKR whether it sells %s - with no shares it could "
                           "open a short position - then record the sale in the ledger (_Portfolio_CostBasis) from the broker's confirmation." % (
                               sym, open_doubts_text(h), sym),
                     "levels": "plan stop %s · last %s · an order to be verified" % (fmt(stop), fmt(h.get("last"))),
                     "why": h.get("why", "")}]
        return [{"urgency": 2.6, "symbol": sym, "kind": "sold", "source": "Exit_Plan",
                 "do": "IBKR shows %s sold today: the position is 0 and no stop is working on it. Record the sale in "
                       "the ledger (_Portfolio_CostBasis) from the broker's confirmation; nothing to place." % sym,
                 "levels": "plan stop %s · last %s" % (fmt(stop), fmt(h.get("last"))), "why": h.get("why", "")}]
    if owner_holding(h):                                            # 1.14.0 [OWNER-HOLD]
        oh = h["owner"]
        return [{"urgency": 2.7, "symbol": sym, "kind": "owner", "source": "Exit_Plan",
                 "do": owner_hold_text(h, oh, True, oh["max_loss"]) + _also_listed(sym, sales_there(h, False)),
                 "levels": "last %s · entry %s · loss limit %s (%g%%) · plan stop %s" % (
                     fmt(h.get("last")), fmt(h.get("entry")), fmt(owner_floor(h, oh["max_loss"])) or "-",
                     oh["max_loss"], fmt(stop)),
                 "why": "%s. Exit Plan: %s" % (owner_measure(h, oh), h.get("why", ""))}]
    if kept_sale(h):                                                # 1.13.0 [KEEP-DECISION]: listed with the sales
        return [{"urgency": 0.6, "symbol": sym, "kind": "verify", "source": "Exit_Plan",
                 "do": kept_sale_text(h, True),
                 "levels": "research: %s shares · last %s · plan stop %s" % (fmt(qty, 0), fmt(h.get("last")), fmt(stop)),
                 "why": h.get("why", "")}]
    if h.get("review_reason") and act != "NO RULE":
        return [{"urgency": 2.6, "symbol": sym, "kind": "verify", "source": "Exit_Plan",
                 "do": "Verify %s at IBKR before acting: %s.%s" % (sym, h["review_reason"], _also_listed(sym, sales_there(h, False))),
                 "levels": "research: %s shares · last %s · plan stop %s" % (fmt(qty, 0), fmt(h.get("last")), fmt(stop)),
                 "why": h.get("why", "")}]

    def step(urg: float, do: str, levels: str) -> None:
        steps.append({"urgency": urg, "symbol": sym, "do": do, "levels": levels, "why": h.get("why", ""),
                      "source": "Exit_Plan"})
    # 1.12.0 [STOP-UNDER]; a sale that is the owner's manual decision under a cash offer is not a stop sale, so it
    # keeps 1.11.0's steps (Codex P2, #1176: the raise was filtered out there, a stop-under step would not be)
    under = stop_under_on() and under_stop(h) and not offer_manual(h)

    def under_step(tail: str, broker: str) -> None:
        """1.12.0 [STOP-UNDER]: the price is at or under the plan's stop, so a sell stop there is a sale now."""
        step(2.0, under_text(h, tail), "last %s · plan stop %s · broker stop %s" % (fmt(h.get("last")), fmt(stop), broker))
        steps[-1]["kind"] = "atstop"                # 1.12.1: its own chip - an urgency of 2.0 alone reads RAISE STOP
    if one_share_half(h):                                           # 1.19.0 [SALE-QTY]: no half to sell, no order
        step(1, "%s: %s" % (sym, ONE_SHARE % (fmt(qty, 0), fmt(stop))), "last %s" % fmt(h.get("last")))
        steps[-1]["kind"] = "verify"
        act = "HOLD"                                                # the share stays: its protection is checked as a hold's
    if act == "SELL":
        step(0, "%sThen sell what is left of %s: %s in total, with what those orders sell counted in." % (sale_first(h), sym, shares) if sale_first(h) else
             "Sell all %s of %s." % (shares, sym), "last %s · stop %s" % (fmt(h.get("last")), fmt(stop)))
    elif act == "TAKE PROFIT":
        half = int(qty // 2) if qty else 0
        rest = "the %d shares that remain" % (qty - half) if half else "the shares that remain"
        do = "Sell half of %s (%s) and keep a stop at %s on %s." % (
            sym, "%d shares" % half if half else "half the position", fmt(stop), rest if half else "the rest")
        if stop and (bs is None or bs < stop * (1 - tol_pct / 100.0)):
            # one step, sized for what is left after the sale (Codex P1, #966): never "raise it for all N shares"
            do = "Sell half of %s (%s); then set the stop at %s for %s (broker stop now: %s)." % (
                sym, "%d shares" % half if half else "half the position", fmt(stop), rest, fmt(bs) or "none read")
        if sale_first(h):                                           # 1.20.3: the same sale as a total, after the check
            do = sale_first(h) + do.replace("Sell half of %s (" % sym, "Then sell half of %s in total, with what those orders sell counted in (" % sym, 1)
        step(1, do, "last %s · next target %s" % (fmt(h.get("last")), fmt(h.get("target"))))
    elif act == "RAISE STOP":
        cover = h.get("broker_cover")
        if raise_covered(h):
            pass                                    # 1.3.0: the broker already carries this stop on every share
        elif under:
            under_step("The broker stop now: %s." % (fmt(bs) or ("none" if cover is not None else "not read")),
                       fmt(bs) or ("none" if cover is not None else "not read"))
        else:
            at_ib = "" if cover is None else " on %s of %s shares" % (fmt(cover, 0), fmt(qty, 0))
            step(2, "Raise the stop on %s to %s for all %s." % (sym, fmt(stop), shares),
                 "was %s · broker stop %s%s" % (fmt(h.get("was")) or "-", fmt(bs) or (
                     ("none" if cover is not None else "not read") if broker_known else "orders not read"), at_ib))
    elif act in ("REVIEW", "CHECK") and offer_manual(h):            # 1.9.0: the offer's own terms ask for it
        step(3, "Review %s today: the cash offer on it (%s) needs a decision - sell in the market, tender at the "
                "broker, or keep the shares. The Exit Plan's note says why today." % (sym, offer_until(offer_manual(h))),
             "last %s · cash offer %s" % (fmt(h.get("last")), offer_until(offer_manual(h))))
    elif act in ("REVIEW", "CHECK"):
        step(3, "Review %s today: the exit rule could not decide on its own." % sym,
             "last %s · stop %s" % (fmt(h.get("last")), fmt(stop)))
    state = stop_state(h, tol_pct)                  # 1.3.0: "" unless the IBKR capture gave the orders
    om = offer_manual(h)                            # 1.9.0: no stop is asked for while the offer stands
    # 1.16.1 [COVER-CONFIRMED]: a listed stop that is not confirmed; 1.20.3: beside a sale it is said in the sale's own step, before it
    doubt = "" if act in ("SELL", "TAKE PROFIT") else unsure_text(h)
    if om and act != "SELL":
        if state in ("partial", "unpriced", "low", "ok") and act in ("HOLD", "REVIEW", "CHECK", "RAISE STOP"):
            step(2.6, "A stop order is working at IBKR on %s (%s on %s of %s shares), and its sale is set to manual "
                      "under the cash offer (%s): if its shares were tendered, a sell order on them can open a short "
                      "position. Nothing is asked for; keep it only if it is meant." % (
                          sym, fmt(bs) if bs is not None else "price not read", fmt(h.get("broker_cover"), 0),
                          fmt(qty, 0), offer_until(om)),
                 "broker stop %s · cash offer %s" % (fmt(bs) or "price not read", offer_until(om)))
        steps[:] = [st for st in steps if not st["do"].startswith("Raise the stop")]
    elif act in ("HOLD", "REVIEW", "CHECK") and stop and state:
        if doubt and state in ("none", "partial") and not under and not h.get("offer"):
            # 1.16.1 [COVER-CONFIRMED] (Codex P2, #1242): never a second stop on shares an unconfirmed one may sell
            none = state == "none"
            step(2.4, "%s, and IBKR lists %s. " % (
                          "No stop order is confirmed working at IBKR for %s" % sym if none else
                          "The confirmed stop on %s covers %s of %s shares" % (sym, fmt(h["broker_cover"], 0), fmt(qty, 0)), doubt) +
                      ("Check that order at IBKR first: if it is working, it is the stop on those shares - %s another only on shares no order covers; "
                       "if it is gone, %s a stop at %s for %s." if not _unread_sale(h.get("broker_unsure")) else
                       "Check at IBKR first which share it sells, its kind and what is left of it - %s a stop only on shares that no order may sell; "      # 1.20.3
                       "if it is gone, %s a stop at %s for %s.") % (
                          "place" if none else "add", "place" if none else "add", fmt(stop),
                          "all %s" % shares if none else "the other %s" % fmt(qty - h["broker_cover"], 0)),
                 "plan stop %s · broker stop %s · an order not confirmed" % (fmt(stop), fmt(bs) or "none confirmed"))
            steps[-1]["kind"] = "verify"
            doubt = ""                                              # said: no second step for it
        elif state == "none" and h.get("offer"):                   # 1.8.0: a tendered share is not sold twice
            step(2.4, "No stop order is working at IBKR for %s, which is under a cash tender offer: if its shares were "
                      "tendered, place no sell order on them (selling tendered shares can open a short position); if "
                      "not, place a stop at %s for all %s." % (sym, fmt(stop), shares),
                 "plan stop %s · no stop at the broker · tender offer" % fmt(stop))
        elif state == "none" and under:
            under_step("No stop order is working at IBKR for %s." % sym, "none")
        elif state == "none":
            step(2.4, "No stop order is working at IBKR for %s: place one at %s for all %s." % (sym, fmt(stop), shares),
                 "plan stop %s · no stop at the broker" % fmt(stop))
        elif state == "partial" and under:
            under_step("The stop at IBKR covers %s of %s shares." % (fmt(h["broker_cover"], 0), fmt(qty, 0)),
                       fmt(bs) or "price not read")
        elif state == "partial":
            step(2.4, "The stop on %s covers %s of %s shares: add a stop at %s for the other %s." % (
                sym, fmt(h["broker_cover"], 0), fmt(qty, 0), fmt(stop), fmt(qty - h["broker_cover"], 0)),
                "plan stop %s · broker stop %s" % (fmt(stop), fmt(bs) or "price not read"))
        elif state == "unpriced" and bs is not None:                 # 1.11.0 [STOP-UNREAD]: some prices read
            unread = h.get("broker_unread") or 0.0
            read = (h.get("broker_cover") or 0.0) - unread
            step(2.5, "Check the stop on %s at IBKR: the trigger price of the stop on %s of %s shares could not be read "
                      "(%s share%s at %s). The plan's stop is %s." % (
                          sym, fmt(unread, 0), fmt(qty, 0), fmt(read, 0), "" if abs(read - 1) < 1e-9 else "s", fmt(bs),
                          fmt(stop)),
                 "plan stop %s · broker stop %s on %s share(s), price not read on %s" % (
                     fmt(stop), fmt(bs), fmt(read, 0), fmt(unread, 0)))
        elif state == "unpriced":
            step(2.5, "Check the stop on %s at IBKR: its price could not be read. The plan's stop is %s." % (sym, fmt(stop)),
                 "plan stop %s" % fmt(stop))
        elif state == "low" and under:
            under_step("The broker stop at %s stays working on %s until then." % (fmt(bs), shares), fmt(bs))
        elif state == "low" and word_holds_raise(h):
            floor_step(h, step, shares)             # 1.15.0 [STOP-WORD]: not to the stop of record on such a row
        elif state == "low":
            step(2.5, "The broker stop on %s (%s) is below the plan's stop (%s): raise it for all %s." % (
                sym, fmt(bs), fmt(stop), shares), "plan stop %s · broker stop %s" % (fmt(stop), fmt(bs)))
    elif act in ("HOLD", "REVIEW", "CHECK") and stop and h.get("at_broker") is False:
        step(2.5, "%s is not in the IBKR account: check its stop (%s) where it is held." % (sym, fmt(stop)),
             "plan stop %s · not at IBKR" % fmt(stop))
    elif act in ("HOLD", "REVIEW", "CHECK") and stop:
        if bs is None and not broker_known:
            pass                                    # 1.0.1: one step for all holdings, added in build()
        elif bs is None:
            step(2.5, "Check the broker stop on %s: none was read for it. The plan's stop is %s." % (sym, fmt(stop)),
                 "plan stop %s · broker stop not read" % fmt(stop))
        elif bs < stop * (1 - tol_pct / 100.0) and under:
            under_step("The broker stop at %s stays working on %s until then." % (fmt(bs), shares), fmt(bs))
        elif bs < stop * (1 - tol_pct / 100.0) and word_holds_raise(h):
            floor_step(h, step, shares)             # 1.15.0 [STOP-WORD]
        elif bs < stop * (1 - tol_pct / 100.0):
            step(2.5, "The broker stop on %s (%s) is below the plan's stop (%s): raise it for all %s." % (
                sym, fmt(bs), fmt(stop), shares), "plan stop %s · broker stop %s" % (fmt(stop), fmt(bs)))
    if over_stopped(h) > 1e-6 and act not in ("SELL", "TAKE PROFIT"):      # 1.20.3: the Exit Plan's OVER COVERED, as something to do; a sale has said it already
        step(1.95, "The stop orders on %s at IBKR cover %s shares, and %s are held: a stop that fills on the other %s could open a short position. Check there which of them "
                   "is meant before anything is changed." % (sym, fmt(h["broker_cover"], 0), fmt(qty, 0), fmt(h["broker_cover"] - qty, 0)),
             "plan stop %s · broker stop %s" % (fmt(stop), fmt(bs) or "price not read"))
        steps[-1]["kind"] = "verify"
    if doubt:                                       # 1.16.1 [COVER-CONFIRMED] (Codex P2, #1242): before any stop step
        steps.append({"urgency": 1.9, "symbol": sym, "kind": "verify", "source": "Exit_Plan", "why": h.get("why", ""),
                      "do": "Check %s on %s at IBKR before placing or changing any stop on it: IBKR lists "
                            "%s. If it is working, it already sells those shares, and a second stop on them can open "
                            "a short position." % ("an order" if _unread_sale(h.get("broker_unsure")) else "a stop order", sym, doubt),
                      "levels": "plan stop %s · broker stop %s · an order not confirmed" % (
                          fmt(stop), fmt(bs) or "none confirmed")})
    if h.get("offer"):                                              # 1.8.0: every sell-side step of a tendered name
        for st in steps:
            if "tender offer" not in st["do"] and "cash offer" not in st["levels"]:   # 1.9.0: the offer steps say it
                st["do"] += (" %s is under a cash tender offer: if its shares were tendered, place no sell order on them "
                             "(selling tendered shares can open a short position)." % sym)
                st["levels"] += " · tender offer"
    return steps


def stop_summary(cap: Dict[str, Any], symbol: str) -> Tuple[Optional[float], float, float, float]:
    """(lowest read stop price, shares stopped at a read price, shares stopped at an unread price, shares already
    held) for a symbol of the capture."""
    rows = (cap.get("stops") or {}).get(symbol) or []
    prices = [px for px, _ in rows if px]
    return (min(prices) if prices else None, sum(q for px, q in rows if px), sum(q for px, q in rows if not px),
            float((cap.get("positions") or {}).get(symbol) or 0.0))


def placed_stop_text(p: Dict[str, Any], o_qty: float) -> str:
    """What to say about the stop of a working buy (1.3.3): attached at IBKR, or still to place. Stops on the symbol
    protect the shares already held first; only what is left counts for the new shares, and only shares stopped at a
    read price count as protected at that price."""
    plan, at = p.get("stop"), p.get("placed_stop")
    todo, also = "After it fills, place the stop at %s." % fmt(plan), ""
    if p.get("stop_doubt"):                                         # 1.20.3 [POSSIBLE-SALE]: it may be there already, or be a second one
        from scripts import exit_plan  # noqa: PLC0415 - one wording for one fact
        words = exit_plan._unsure_words(p["stop_doubt"])
        todo = "Before a stop is placed on it, check at IBKR %s: if it works, it %s; the plan's stop is %s." % (
            words, "may sell these shares" if _unread_sale(p["stop_doubt"]) else "may be the stop of these shares", fmt(plan))
        also = _also_listed(p["symbol"], words)
    if not at:
        return todo
    low, priced, unpriced, held = at
    free = priced + unpriced - held                                 # stop shares left for the new order
    if free <= 1e-6:
        return todo
    if free > o_qty + 1e-6:                                         # 1.20.3: more than is held and bought would be sold
        return "The stop orders at IBKR cover %s shares, and %s are held or being bought: check there which of them is meant before anything is changed; the plan's stop is %s.%s" % (
            fmt(priced + unpriced, 0), fmt(held + o_qty, 0), fmt(plan), also)
    if priced - held + 1e-6 >= o_qty:                               # read-price stops cover the held and the new shares
        if plan and low < plan * (1 - (p.get("stop_tol") or 0.0) / 100.0):
            return "The stop attached at IBKR is %s, below the plan's %s.%s" % (fmt(low), fmt(plan), also)
        return "Its stop at %s is attached at IBKR; nothing more to place.%s" % (fmt(low), also)
    if free + 1e-6 >= o_qty:                                        # covered only by counting an unread price
        return "A stop order is attached at IBKR but its price was not read; the plan's stop is %s.%s" % (fmt(plan), also)
    return "The stop attached at IBKR covers %s of %s shares; the plan's stop is %s.%s" % (fmt(free, 0), fmt(o_qty, 0), fmt(plan), also)


_AMOUNT = re.compile(r"\d[\d,]*(?:\.\d+)? SAR")


def _step_kind(s: Dict[str, Any]) -> str:
    """1.8.2: a step in the public run log - its first words up to the symbol, never the symbol or an amount."""
    do = text(s.get("do"))
    sym = text(s.get("symbol"))
    head = do.split(sym, 1)[0] if sym and sym in do else " ".join(do.split(" ")[:3])
    head = re.sub(r"[A-Z0-9]{1,6}\.[A-Z]{1,3}\b|\d[\d,.]*", "#", head).strip(" :-·#")
    return head[:40] or "action"


def log_text(s: str) -> str:
    """A step's sentence for the public run log: SAR amounts are not printed (1.3.3)."""
    return _AMOUNT.sub("(amount on the page)", s)


def pick_step(p: Dict[str, Any], ev: Dict[str, Any], verified: bool) -> Optional[Dict[str, Any]]:
    """The buy step of an OPEN pick; None for every other status."""
    if p["status"] != "OPEN" or not p.get("qty"):
        return None
    if p.get("review_reason"):
        working = ""
        if p.get("placed") and p.get("placed_stale"):               # 1.7.0: not called working, not called expired
            total, day_part = sum(q for _, q in p["placed"]), p.get("placed_day") or 0.0
            working = ("Orders for %s shares were read at IBKR before the US close: %s in day orders, %s in other listed orders. " % (
                fmt(total, 0), fmt(day_part, 0), fmt(total - day_part, 0)) if 0 < day_part < total - 1e-6 else     # 1.19.1
                "A day order for %s shares was read at IBKR before the US close. " % fmt(total, 0))
        elif p.get("placed_unsure"):                                # 1.20.3
            working = "IBKR lists an order for up to %s shares. " % fmt(sum(q for _, q in p["placed"]), 0)
        elif p.get("placed"):
            working = "An order for %s shares is already working at IBKR. " % fmt(sum(q for _, q in p["placed"]), 0)
        return {"urgency": 4.8, "symbol": p["symbol"],
                "kind": "placed" if working and not _in_doubt(p) else "verify", "source": "Daily_Plan",
                "do": working + "Verify %s before any new buy or stop change: %s." % (p["symbol"], p["review_reason"]),
                "levels": "research: %s shares · limit %s - %s · stop %s" % (
                    fmt(p["qty"], 0), fmt(p.get("zone_low")), fmt(p.get("zone_high")), fmt(p.get("stop"))),
                "why": p.get("reason", "")}
    if p.get("paper"):                                              # 1.19.0 [PAPER-MODE]: recorded, never asked for
        return {"urgency": 6 + (p.get("rank") or 0) / 1000.0, "symbol": p["symbol"], "kind": "paper", "source": "Daily_Plan",
                "do": "%s: %s" % (p["symbol"], paper_text(p)),
                "levels": "price %s · %s" % (fmt(p.get("price")),
                                             exit_set_levels(p) or "first target %s" % (fmt(p.get("tp1")) or "-")),
                "why": "; ".join(x for x in (p.get("reason", ""), p.get("labels")) if x)}
    if p.get("unfunded") and not p.get("placed"):                   # 1.2.0: the cash does not cover it
        cost, left = p["unfunded"]
        return {"urgency": 6 + (p.get("rank") or 0) / 1000.0, "symbol": p["symbol"], "kind": "nofund", "source": "Daily_Plan",
                "do": "%s is not funded today: its %s shares need %s SAR and %s SAR of cash is left after the buys above." % (
                    p["symbol"], fmt(p["qty"], 0), fmt(cost, 0), fmt(left, 0)),
                "levels": "plan: limit %s - %s · stop %s" % (fmt(p.get("zone_low")), fmt(p.get("zone_high")), fmt(p.get("stop"))),
                "why": "The plan was sized before this cash figure was read; the cash now available is less. "
                       "Buying it would use margin."}
    e = ev.get(p["symbol"]) or {}
    why = p.get("reason", "")
    if e.get("chance"):
        why += "; names like it finished up %s of the time over 21 bars (%s)" % (e["chance"], e.get("basis", ""))
    if p.get("labels"):
        why += "; " + p["labels"]
    do = "Buy %s %s with a limit between %s and %s; place the stop at %s." % (
        fmt(p["qty"], 0), p["symbol"], fmt(p.get("zone_low")), fmt(p.get("zone_high")), fmt(p.get("stop")))
    said = caution_text(p)                                          # 1.17.0 [PLAN-CAUTION]
    if p.get("placed") and p.get("order_excess"):                   # 1.10.0 [ORDER-SIZE]: cut it to the plan's size
        o_qty, plan_qty = p["order_excess"]
        o_px = ", ".join(sorted(set(fmt(px) if px is not None else "no limit" for px, _ in p["placed"])))
        return {"urgency": 4.85 + (p.get("rank") or 0) / 1000.0, "symbol": p["symbol"], "kind": "reduce",
                "source": "Daily_Plan",
                "do": "%s %s%s%s" % (
                    duplicate_text(p["symbol"], p["placed"], plan_qty) if order_duplicate(p["placed"], plan_qty) else
                    "Reduce the buy order for %s at IBKR from %s to %s shares - today's plan size (the limit %s "
                    "stays)." % (p["symbol"], fmt(o_qty, 0), fmt(plan_qty, 0), o_px),
                                        placed_stop_text(p, plan_qty),
                                        " Cash does not cover it: it needs %s SAR and %s SAR is left." % (
                                            fmt(p["unfunded"][0], 0), fmt(p["unfunded"][1], 0)) if p.get("unfunded") else "",
                                        _placed_caution(said) + paper_placed_text(p)),   # 1.17.0, 1.19.0
                "levels": "plan: %s shares · limit %s - %s · the order at IBKR: %s shares at %s%s" % (
                    fmt(plan_qty, 0), fmt(p.get("zone_low")), fmt(p.get("zone_high")), fmt(o_qty, 0), o_px,
                    _CAUTION_LEVEL if said else ""),
                "why": (("The same buy is working more than once; filled together they would buy more than the plan "
                         "sizes. " if order_duplicate(p["placed"], plan_qty) else
                         "The order was queued for an earlier plan; today's plan splits the same budget over its "
                         "picks, so each is smaller. ") + why).strip("; ")}
    if p.get("placed"):                                             # 1.3.0: the order is already working at IBKR
        o_qty = sum(q for _, q in p["placed"])
        o_px = ", ".join(sorted(set(fmt(px) if px is not None else "no limit" for px, _ in p["placed"])))
        return {"urgency": 5 + (p.get("rank") or 0) / 1000.0, "symbol": p["symbol"], "kind": "placed", "source": "Daily_Plan",
                "do": "The buy order for %s is working at IBKR: %s shares at %s. %s%s%s" % (
                    p["symbol"], fmt(o_qty, 0), o_px, placed_stop_text(p, o_qty) + cut_waits_text(p),
                    " Cash does not cover it: it needs %s SAR and %s SAR is left." % (
                        fmt(p["unfunded"][0], 0), fmt(p["unfunded"][1], 0)) if p.get("unfunded") else "",
                    _placed_caution(said) + paper_placed_text(p)),   # 1.17.0 [PLAN-CAUTION], 1.19.0
                "levels": "plan: %s shares · limit %s - %s · %s%s" % (
                    fmt(p["qty"], 0), fmt(p.get("zone_low")), fmt(p.get("zone_high")),
                    exit_set_levels(p) or "first target %s" % (fmt(p.get("tp1")) or "-"),      # 1.16.0 [EXIT-SET]
                    _CAUTION_LEVEL if said else ""),
                "why": why.strip("; ")}
    if said:                                    # 1.17.0 [PLAN-CAUTION]: said where the order is read, before the order
        do = ("Before buying %s: the plan's checks under test say wait or not ready - %s. They do not bind, so the "
              "buy stays listed and the decision is yours. Then: " % (p["symbol"], said)) + do
    if not verified:
        do = "Before buying, check the main page: its source pages were not verified at the cut. Then: " + do
    return {"urgency": 5 + (p.get("rank") or 0) / 1000.0, "symbol": p["symbol"], "do": do,
            "levels": "price %s · %s%s" % (fmt(p.get("price")),                                  # 1.16.0 [EXIT-SET]
                                           exit_set_levels(p) or "first target %s" % (fmt(p.get("tp1")) or "-"),
                                           _CAUTION_LEVEL if said else ""),
            "why": why.strip("; "), "source": "Daily_Plan"}


def stale_limit(name: str, k: Dict[str, float]) -> float:
    """Hours after which a source page reads OLD. The Evidence Board is rebuilt at most every 6 hours, from daily bars,
    and not overnight - so it has its own, longer limit (1.1.0: it read OLD on the live page at 3.1 hours)."""
    return max(k["stale_h"], k.get("stale_ev", 0.0)) if name == "Evidence_Board" else k["stale_h"]


def action_source_reason(name: str, ages: Dict[str, Optional[float]], k: Dict[str, float]) -> str:
    age = ages.get(name)
    if age is None:
        return "%s update time is unknown" % name
    if age > stale_limit(name, k):
        return "%s is %.1f h old; refresh it first" % (name, age)
    return ""


def build(holdings: List[Dict[str, Any]], plan: Dict[str, Any], evidence: Dict[str, Any], issues: List[Dict[str, str]],
          ages: Dict[str, Optional[float]], k: Dict[str, float], missing: Sequence[str] = (),
          broker_note: str = "", extra: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """`extra` (1.2.0): {"t10", "v2", "news", "cash", "cash_at"} - the Top 10 pages, the news gate and the cash ledger."""
    x = extra or {}
    broker = x.get("broker") or {}
    custody_reason = "" if broker.get("used") else "broker cash and orders are unverified (%s)" % (broker.get("why") or "no capture")
    exit_reason = action_source_reason("Exit_Plan", ages, k) or custody_reason
    # 1.13.0 [KEEP-DECISION]: the reason is only an age when each failing source is old with a known time and the
    # US market has not moved it since (run_once and apply_capture say so); anything else is not "only old"
    page_old = bool(action_source_reason("Exit_Plan", ages, k))
    only_age = bool(exit_reason) and (
        not page_old or (ages.get("Exit_Plan") is not None and bool(x.get("exit_quiet")))) and (
        not custody_reason or bool(broker.get("quiet")))
    steps: List[Dict[str, Any]] = []
    offers = set(x.get("offers") or ())                             # 1.8.0
    book = x.get("offer_book") or {}                                # 1.9.0
    # 1.15.0 [STOP-WORD]: the evidence of the capture this page read, and whether it is the Exit Plan's own capture
    stop_ev = x.get("stop_ev") if broker.get("used") else None
    same_cap = bool(stop_ev and stop_ev.get("ok") and stop_ev.get("at") and stop_ev["at"] == x.get("exit_cap_at"))
    # 1.18.1 [CLOSED-MARKET]: the page is only old, and no part of a US session came after it or after the capture
    shut_since = (page_old and not custody_reason and ages.get("Exit_Plan") is not None and bool(x.get("exit_shut"))
                  and bool(broker.get("shut")) and closed_market_on())
    mark_two_rows(holdings)                                         # 1.19.3 [TWO-ROWS]
    for h in holdings:
        h.pop("review_reason", None)
        h.pop("review_kind", None)
        h.pop("sold_at_broker", None)
        h.pop("owner", None)
        h["exit_not_read"] = bool(exit_not_read(h))                # 1.20.1 [NOT-READ]: its stop is the ledger's, not a level of today's calculation
        h.pop("cover_unknown", None)
        if stop_ev is not None and not stop_ev.get("ok"):          # 1.20.1: the capture read here confirms no order now, by the Exit Plan's own rule
            h["cover_unknown"] = text(stop_ev.get("why")) or "the IBKR capture cannot be used"
        h["offer_info"] = book.get(h["symbol"])                    # 1.9.0: the registry's standing offer
        h["offer"] = h["symbol"] in offers or bool(h["offer_info"])
        if exit_reason:
            h["review_reason"] = exit_reason
            if only_age and not custody_differs(h, bool(broker.get("used"))):
                h["review_kind"] = "age"                            # 1.13.0: a sale keeps its decision (kept_sale)
        elif h.get("at_broker") is False and h.get("closed_at_broker") and sold_on():
            h["sold_at_broker"] = True                              # 1.8.0: the broker sold it today
        elif h.get("at_broker") is False:
            h["review_reason"] = "the holding is absent from the broker capture"
        elif h.get("qty") is None or h.get("broker_qty") is None or abs(h["qty"] - h["broker_qty"]) > 1e-6:
            h["review_reason"] = "plan quantity %s differs from broker quantity %s" % (fmt(h.get("qty"), 0), fmt(h.get("broker_qty"), 0))
        odd = ("it stands on %d rows of the Exit Plan, so the whole position has to be checked and no part of it sold" % h["rows_of_it"]
               if h.get("rows_of_it") else "", "the Exit Plan page is not whole: %s" % h["table_fault"] if h.get("table_fault") else "",
               row_fault(h))
        if any(odd) and not h.get("sold_at_broker"):                # 1.19.3: also over an age, which would keep a sale
            h["review_reason"] = "; ".join(w for w in (h.get("review_reason"), *odd) if w)
            h.pop("review_kind", None)
        oh = owner_state(h, (x.get("owner") or {}).get(h["symbol"]), x.get("today") or _dt.date.min,
                         x.get("owner_mode", "off"), k.get("owner_days", 14), k.get("owner_loss", 15))   # 1.14.0
        if oh:
            oh["max_loss"] = k.get("owner_loss", 15)
            h["owner"] = oh
        # 1.15.0 [STOP-WORD]: the Exit Plan's word, or - when the capture read here gives another by the Exit Plan's
        # rule - that one; for the Note and the steps only on a holding this page does not ask to verify
        one_minute = same_cap and own_stop_word(h, stop_ev, k["stop_tol"]) not in _LESS_COVER      # 1.20.3: two captures can carry one minute; what this one lacks is not in place
        h["stop_seen"], h["stop_own"] = (settle_stop_word(h, stop_ev, one_minute, k["stop_tol"])
                                         if k.get("stop_word", True) else ("", ""))
        h["stop_word"] = ("" if h.get("review_reason") or h.get("sold_at_broker")
                          else (h["stop_seen"] or h["stop_own"]))
        h_steps = holding_steps(h, k["stop_tol"], not broker_note)
        if shut_since and closed_market_ok(h, broker, stop_ev, k["stop_tol"]):        # 1.18.1 [CLOSED-MARKET]
            calm = {kk: v for kk, v in h.items() if kk not in ("review_reason", "review_kind")}
            if not holding_steps(calm, k["stop_tol"], not broker_note):               # it alone would ask for nothing
                for kk in ("review_reason", "review_kind"):
                    h.pop(kk, None)
                h["stop_word"], h_steps = h["stop_seen"] or h["stop_own"], []
        if oh and not owner_holding(h):                             # 1.14.0: the sale says the hold has ended
            for st in h_steps:
                st["why"] = "%s %s" % (owner_note(h, oh, oh["max_loss"]), st.get("why", ""))
        steps += h_steps
    unread = (broker.get("unread") or []) if broker.get("used") else []
    if unread:                                                      # 1.11.0 [STOP-UNREAD]
        steps.append({"urgency": 2.55, "symbol": "ALL", "kind": "verify", "source": "IBKR",
                      "do": "%d working order%s at IBKR could not be read from the capture (%s): open the order list at "
                            "IBKR and check %s before placing or changing any stop or buy." % (
                                len(unread), "" if len(unread) == 1 else "s",
                                ", ".join("%s %s %s" % (o.get("side") or "side?", o.get("type") or "type?",
                                                        fmt(o.get("qty"), 0) or "?") for o in unread[:5]),
                                "it" if len(unread) == 1 else "them"),
                      "levels": "the capture gives no symbol for %s" % ("it" if len(unread) == 1 else "them"),
                      "why": "An order the capture cannot tie to a symbol may be a stop already working on a holding; "
                             "placing another could sell more shares than are held."})
    # a SELL row is leaving in full: no stop to confirm on it (Codex P2, #967)
    unread = [h["symbol"] for h in holdings
              if h.get("stop") and h.get("broker_stop") is None and h["action"] not in ("NO RULE", "SELL") and not h.get("review_reason")
              and not offer_manual(h)]                              # 1.9.0: no stop is asked for on it
    if broker_note and unread:
        steps.append({"urgency": 2.6, "symbol": "ALL", "source": "Exit_Plan",
                      "do": "Confirm in IBKR that each holding's stop matches the plan's stop in section B (%s)."
                            % ", ".join(unread),
                      "levels": "broker orders were not read into the workbook",
                      "why": "The Exit Plan reports: %s. A stop may be in place at the broker; the workbook could not "
                             "compare it." % broker_note})
    picks = plan["picks"] if plan.get("is_today") else []
    funding_reason = custody_reason or ("a working buy reservation has no limit price" if broker.get("complete") is False else "")
    buy_h = k.get("buy_market_h")
    if not funding_reason and buy_h is not None and (broker.get("market_h") or 0.0) > buy_h:   # 1.3.2
        funding_reason = ("the IBKR capture of %s Riyadh is %.1f market hours old; a new buy needs one within %g - "
                          "check cash and orders at IBKR" % (broker.get("at") or "?", broker["market_h"], buy_h))
    plan_reason = action_source_reason("Daily_Plan", ages, k) or ("source pages were unverified at the cut" if plan.get("quality", "").upper() != "VERIFIED" else "")
    for p in picks:
        p.pop("review_reason", None)
        p.pop("exit_set", None)
        if k.get("exit_set"):                                       # 1.16.0 [EXIT-SET]: the Exit Plan's first levels;
            p["exit_set"] = pick_exit_set(p)                        # the key is absent when the setting is off
        p.pop("placed", None)
        p.pop("unfunded", None)
        p.pop("placed_stop", None)
        p.pop("placed_stale", None)
        p.pop("placed_day", None)
        for kk in ("placed_unsure", "maybe_placed", "stop_doubt", "bare_sale", "cut_waits"):
            p.pop(kk, None)
        if p["status"] == "OPEN" and (broker.get("maybe_buys") or {}).get(p["symbol"]) is not None:     # 1.20.3
            p["maybe_placed"] = "names it" if broker["maybe_buys"][p["symbol"]] else "names no share"
        if p["status"] == "OPEN" and (broker.get("stop_doubts") or {}).get(p["symbol"]):
            p["stop_doubt"] = broker["stop_doubts"][p["symbol"]]
        if p["status"] == "OPEN" and (broker.get("bare_sales") or {}).get(p["symbol"]):
            p["bare_sale"] = broker["bare_sales"][p["symbol"]]
        p.pop("order_excess", None)
        p.pop("paper_excess", None)
        p.pop("ticket_problem", None)
        if k.get("ticket", True) and p["status"] == "OPEN" and p.get("qty"):     # 1.11.0 [TICKET]
            tp = ticket_problem(p)
            if tp:
                p["ticket_problem"] = tp
        if p["status"] == "OPEN" and (broker.get("open_orders") or {}).get(p["symbol"]):
            p["placed"] = broker["open_orders"][p["symbol"]]
            if (broker.get("open_stops") or {}).get(p["symbol"]):   # 1.3.3
                p["placed_stop"] = broker["open_stops"][p["symbol"]]
            # 1.7.0: a working buy on it is a day order, and a US session has closed since the capture; 1.20.3: any part of it, on paper or not
            day_q = (broker.get("day_buys") or {}).get(p["symbol"]) or 0.0
            if k.get("day_order", True) and broker.get("us_closed") and day_q > 0:
                p["placed_stale"] = True
                p["placed_day"] = day_q                             # 1.19.1: how much of it was for that day
            if (broker.get("unsure_buys") or {}).get(p["symbol"]):  # 1.20.3: it stays an order at the broker - how much of it is left is to be verified
                p["placed_unsure"] = broker["unsure_buys"][p["symbol"]]
            if k.get("order_size") and not _in_doubt(p) and not p.get("ticket_problem"):  # 1.10.0 [ORDER-SIZE]
                ex = order_excess(p["placed"], p.get("qty"))
                if ex and k.get("paper"):                           # 1.19.0: a paper size changes no order at the broker
                    p["paper_excess"] = ex
                elif ex and ((broker.get("listed_sales") or {}).get(p["symbol"]) or 0.0) > ex[1] + 1e-6:      # 1.20.3: cut now, the sales would sell more than is bought
                    p["cut_waits"] = (ex[0], ex[1], broker["listed_sales"][p["symbol"]])
                elif ex:
                    p["order_excess"] = ex
        p["stop_tol"] = k["stop_tol"]
        day_reason = ("the day order read at IBKR at %s Riyadh was for a US session that has since closed - confirm "
                      "at IBKR whether it filled or expired before placing it again" % (broker.get("at") or "?")
                      ) if p.get("placed_stale") else (
                      "the order read at IBKR at %s Riyadh for up to %s shares does not say plainly what it still buys (what is left of it, its price, "
                      "its kind, or whether it still works) - confirm it at IBKR before placing anything" % (broker.get("at") or "?", fmt(p["placed_unsure"], 0))) if p.get("placed_unsure") else ""
        if p.get("maybe_placed") and not day_reason:
            day_reason = ("IBKR lists an order that may be this purchase already (its row, read at %s Riyadh, %s) - check it at IBKR before placing the buy" % (
                broker.get("at") or "?", "does not say plainly what it does with this share" if p["maybe_placed"] == "names it" else "names no share that can be read"))
        if not p.get("placed") and not day_reason and (p.get("bare_sale") or p.get("stop_doubt")):      # 1.20.3: no purchase and no second stop beside a sale that is there
            from scripts import exit_plan  # noqa: PLC0415 - one wording for one fact
            day_reason = "IBKR lists %s, and no purchase of it - check there whether it sells %s before placing the buy or its stop" % (" and ".join(
                [x for x in (open_sells_text({"open_sells": p.get("bare_sale")}), exit_plan._unsure_words(p["stop_doubt"]) if p.get("stop_doubt") else "") if x]), p["symbol"])
        reason = (("the plan's ticket is not valid: " + p["ticket_problem"]) if p.get("ticket_problem") else
                  plan_reason or custody_reason or day_reason or (funding_reason if not p.get("placed") else ""))
        if reason and p["status"] == "OPEN" and p.get("qty"):
            p["review_reason"] = reason
        p.pop("paper", None)
        p.pop("paper_placed", None)
        p.pop("news_checks", None)
        said = news_checks(x["news"], p["symbol"], k.get("news_max_h", 24.0)) if "news" in x and p["status"] == "OPEN" and p.get("qty") else []
        if k.get("paper") and p["status"] == "OPEN" and p.get("qty"):                # 1.19.0 [PAPER-MODE]
            if p.get("placed"):
                if not _in_doubt(p):                                # a day order of a closed session is to be verified, and one of unknown size
                    p["paper_placed"] = True
            elif not p.get("review_reason"):
                p["paper"] = {"note": k["paper"][1], "checks": "; ".join(     # 1.19.2 [NEWS-WORD]
                    plan_cautions(p.get("labels")) + said)}
        if said and not p.get("paper"):                             # with the paper mode or without: an order at work, a ticket to verify
            p["news_checks"] = said
    cash_left = fund([p for p in picks if (not p.get("review_reason") or p.get("placed")) and not p.get("paper")], None if funding_reason else x.get("cash"))
    for p in picks:
        s = pick_step(p, evidence.get("names") or {}, plan.get("quality", "").upper() == "VERIFIED")
        if s:
            news_said(s, p.get("news_checks") or [])
            steps.append(s)
    steps += news_of_orders(x["news"], broker.get("all_buys") or {}, [p for p in picks if p["status"] == "OPEN" and p.get("qty")],
                            k.get("news_max_h", 24.0), (broker.get("all_day_buys") or {}) if broker.get("us_closed") else {}) if "news" in x else []
    rows = align(plan, x.get("t10") or {}, x.get("v2") or {}, precut=bool(k.get("precut"))) if x else []
    for a in rows:
        if a["level"] == "hard":
            src = x["t10"] if T10_TAB in a["sized"] else x["v2"]
            seat = src["seats"][a["symbol"]]
            late = bool(a.get("late_copy") and k.get("late_copy", True))                # 1.12.1 [LATE-COPY]
            steps.append({"urgency": 4.6, "symbol": a["symbol"], "kind": "skip", "source": " / ".join(a["sized"]),
                          "do": "Do not buy %s from %s: %s." % (a["symbol"], " or ".join(a["sized"]), a["held"]),
                          "levels": ("still shown there: %s shares, %s SAR - this page's earlier order" if late else
                                     "shown there: %s shares, %s SAR") % (fmt(seat["shares"], 0), fmt(seat["ticket"], 0)),
                          "why": LATE_COPY_WHY % a["copy"][0] if late else
                                 "Orders come from this page only. The Top 10 pages size from their own rules and "
                                 "times; the Daily Plan is the one cut for the day."})
    hold_rows = (align_holdings(holdings, x.get("pf") or {}, x.get("pf2") or {}, k["stop_tol"])
                 if x.get("hold_align") else [])
    for a in hold_rows:
        if a["level"] == "hard":
            steps.append({"urgency": 4.7, "symbol": a["symbol"], "kind": "other", "source": " / ".join(a["pages"]),
                          "do": "%s: %s read%s SELL; the Exit Plan, which this page follows, reads %s. No sale is "
                                "asked for here." % (a["symbol"], " and ".join(a["pages"]),
                                                     "s" if len(a["pages"]) == 1 else "", a["plan"]),
                          "levels": "shown there: %s" % " · ".join(a["shown"])[:300],
                          "why": "Orders come from this page only. The portfolio pages apply their own rules; the "
                                 "Exit Plan is the exit rule of record. To let the other rule decide, change the "
                                 "rule of record, not one page."})
    news = x.get("news") or {}
    news_live = bool(news.get("read") and news.get("verdict") not in ("", "GO") and news.get("age_h") is not None
                     and news["age_h"] <= k.get("news_max_h", 24.0))
    if news_live and any(step_kind(s) in ("buy", "placed", "reduce") for s in steps):
        steps.append({"urgency": 4.9, "symbol": "NEWS", "kind": "news", "source": NEWS_TAB,
                      "do": "Read before buying: the News & Macro Gate reads %s (%s Riyadh)." % (
                          news["verdict"].replace("_", " "), news["at"]),
                      "levels": "observe-only gate: the plan does not obey it yet",
                      "why": news.get("drivers") or "no driver recorded"})
    steps.sort(key=lambda s: (s["urgency"], s["symbol"]))
    stale = sorted(n for n, a in ages.items() if a is not None and a > stale_limit(n, k))
    shut_ok = shut_since and not any(h.get("review_reason") and h.get("action") != "NO RULE" for h in holdings)
    if shut_ok:                                                     # 1.18.1: no holding is held back by the page's age
        stale = [n for n in stale if n != "Exit_Plan"]
    return {"steps": steps, "holdings": holdings, "picks": picks, "pipeline": (plan["pipeline"] if plan.get("is_today") else []),
            "exit_set": bool(k.get("exit_set")),                    # 1.16.0 [EXIT-SET]
            "paper": bool(k.get("paper")),                          # 1.19.0 [PAPER-MODE]
            "plan": plan, "evidence": evidence, "issues": issues, "ages": ages, "stale": stale, "shut_ok": shut_ok,
            "missing": sorted(missing), "broker_note": broker_note, "align": rows, "news": news, "all_buys": sorted(broker.get("all_buys") or {}),
            "news_live": news_live, "news_known": news_current(news, k.get("news_max_h", 24.0)), "cash": x.get("cash"), "cash_at": x.get("cash_at", ""), "cash_left": cash_left,
            "t10": x.get("t10") or {}, "v2": x.get("v2") or {}, "aligned": bool(x), "broker": broker,
            "align_hold": hold_rows, "hold_align": bool(x.get("hold_align")),
            "pf": x.get("pf") or {}, "pf2": x.get("pf2") or {},
            "cash_src": x.get("cash_src", ""), "funding_reason": funding_reason,
            "late_copy": bool(k.get("late_copy", True)),                               # 1.12.1 [LATE-COPY]
            "stop_word_on": bool(k.get("stop_word", True)), "exit_cap_at": x.get("exit_cap_at", "")}   # 1.15.0


# ----------------------------------------------------------------------------- #
# The page: values, styles, merges and row heights (pure)
# ----------------------------------------------------------------------------- #
COL_PX = (95, 180, 80, 125, 90, 115, 90, 120, 95, 290)         # A..J; C holds a status chip (MISMATCH needs 80)
PLAIN_COL_PX = 130                                             # every column, when the page is written plain
INK, MUTE, LINE, HAIR = "1F2933", "6B7785", "C5CDD8", "E8ECF1"
_GOOD, _WARN, _BAD, _INFO = ("E6F4EA", "2E7D32"), ("FFF3E0", "B45309"), ("FDECEA", "B3261E"), ("F1F3F4", "4A5568")
STYLES: Dict[str, Dict[str, Any]] = {
    "title": {"bg": "1B2A41", "fg": "FFFFFF", "bold": True, "size": 16},
    "sub": {"bg": "F7F9FC", "fg": MUTE, "italic": True, "size": 9},
    "summary": {"bg": "E8F0FE", "fg": "1B2A41", "bold": True, "size": 11},
    "alert": {"bg": _BAD[0], "fg": _BAD[1], "bold": True, "size": 11},
    "band_a": {"bg": "0F5C63", "fg": "FFFFFF", "bold": True, "size": 12},
    "band": {"bg": "3E4C59", "fg": "FFFFFF", "bold": True, "size": 11},
    "subhead": {"bg": "F7F9FC", "fg": "1B2A41", "bold": True, "top": True},
    "head": {"bg": "EEF1F5", "fg": "4A5568", "bold": True, "size": 9, "bottom": True},
    "head_num": {"bg": "EEF1F5", "fg": "4A5568", "bold": True, "size": 9, "bottom": True, "align": "RIGHT"},
    "card_sym": {"fg": INK, "bold": True, "size": 11, "top": True},
    "card_do": {"fg": INK, "bold": True, "size": 11, "top": True},
    "card_src": {"fg": "8A94A3", "italic": True, "size": 9, "valign": "TOP"},
    "card_note": {"fg": "4A5568", "valign": "TOP"},
    "msg": {"fg": "4A5568", "italic": True},
    "msg_alert": {"bg": _BAD[0], "fg": _BAD[1], "bold": True},
    "cell": {"fg": INK, "bottom": "thin"},
    "cell_b": {"fg": INK, "bold": True, "bottom": "thin"},
    "num": {"fg": INK, "align": "RIGHT", "bottom": "thin"},
    "pos": {"fg": _GOOD[1], "align": "RIGHT", "bottom": "thin"},
    "neg": {"fg": "C62828", "align": "RIGHT", "bottom": "thin"},
    "act_sell": {"bg": _BAD[0], "fg": "C62828", "bold": True, "align": "CENTER", "bottom": "thin"},
    "act_profit": {"bg": _GOOD[0], "fg": _GOOD[1], "bold": True, "align": "CENTER", "bottom": "thin"},
    "act_stop": {"bg": _WARN[0], "fg": _WARN[1], "bold": True, "align": "CENTER", "bottom": "thin"},
    "act_review": {"bg": "F3E8FD", "fg": "6A1B9A", "bold": True, "align": "CENTER", "bottom": "thin"},
    "act_hold": {"fg": "4A5568", "align": "CENTER", "bottom": "thin"},
    "act_none": {"fg": "9AA5B1", "align": "CENTER", "bottom": "thin"},
    "st_good": {"bg": _GOOD[0], "fg": _GOOD[1], "bold": True, "size": 9, "align": "CENTER", "bottom": "thin"},
    "st_warn": {"bg": _WARN[0], "fg": _WARN[1], "bold": True, "size": 9, "align": "CENTER", "bottom": "thin"},
    "st_bad": {"bg": _BAD[0], "fg": _BAD[1], "bold": True, "size": 9, "align": "CENTER", "bottom": "thin"},
    "st_info": {"bg": _INFO[0], "fg": _INFO[1], "size": 9, "align": "CENTER", "bottom": "thin"},
    "ok": {"fg": _GOOD[1], "bottom": "thin"},
    "warn": {"fg": _WARN[1], "bold": True, "bottom": "thin"},
    "bad": {"fg": _BAD[1], "bold": True, "bottom": "thin"},
    "foot": {"fg": MUTE, "italic": True, "size": 9, "valign": "TOP"},
    "tile_label": {"bg": "F7F9FC", "fg": MUTE, "bold": True, "size": 8, "align": "CENTER", "valign": "BOTTOM"},
    "tile_plain": {"bg": "F7F9FC", "fg": "1B2A41", "bold": True, "size": 14, "align": "CENTER"},
    "tile_good": {"bg": "F7F9FC", "fg": _GOOD[1], "bold": True, "size": 14, "align": "CENTER"},
    "tile_warn": {"bg": "F7F9FC", "fg": _WARN[1], "bold": True, "size": 14, "align": "CENTER"},
    "tile_bad": {"bg": "F7F9FC", "fg": _BAD[1], "bold": True, "size": 14, "align": "CENTER"},
    "tile_note": {"bg": "F7F9FC", "fg": MUTE, "size": 8, "align": "CENTER", "valign": "TOP", "bottom": True},
}
CHIP = {"sell": ("C62828", "SELL"), "profit": ("2E7D32", "TAKE PROFIT"), "stop": ("EF6C00", "RAISE STOP"),
        "broker": ("B26A00", "CONFIRM"), "review": ("6A1B9A", "REVIEW"), "buy": ("1565C0", "BUY"),
        "skip": ("7B1F1F", "DO NOT BUY"), "news": ("8E5A00", "READ FIRST"), "nofund": ("5F6B7A", "NOT FUNDED"),
        "paper": ("5F6B7A", "PAPER BUY"),                           # 1.19.0
        "placed": ("00695C", "PLACED"), "verify": ("B26A00", "VERIFY"), "other": ("7B1F1F", "OTHER PAGE"),
        "sold": ("455A64", "SOLD"),                                 # 1.8.0
        "owner": ("37474F", "OWNER HOLD"),                          # 1.14.0
        "reduce": ("B26A00", "REDUCE ORDER"),                       # 1.10.0
        "atstop": ("EF6C00", "AT THE STOP")}                        # 1.12.1
for _k, (_bg, _label) in CHIP.items():                         # the step number, and the kind's name under it
    STYLES["chip_" + _k] = {"bg": _bg, "fg": "FFFFFF", "bold": True, "size": 15, "align": "CENTER", "valign": "BOTTOM"}
    STYLES["chiplabel_" + _k] = {"bg": _bg, "fg": "FFFFFF", "bold": True, "size": 8, "align": "CENTER", "valign": "TOP"}
ACTION_STYLE = {"SELL": "act_sell", "TAKE PROFIT": "act_profit", "RAISE STOP": "act_stop", "REVIEW": "act_review",
                "CHECK": "act_review", "HOLD": "act_hold", "NO RULE": "act_none"}
DECISION_STYLE = {"SELL": "act_sell", "BUY": "act_profit", "HOLD": "act_hold", "WATCH": "act_stop",   # 1.6.0
                  "DO NOT INVEST": "st_bad"}
STATUS_STYLE = {"OPEN": "st_good", "WAIT": "st_warn", "MATCH": "st_good", "MISMATCH": "st_warn", "STALE": "st_warn",
                "OVER CAP": "st_warn",
                "INFO": "st_info", "none": "st_good", "not read": "st_bad", "PASS": "st_good", "FAIL": "st_bad",
                "BROAD": "st_good", "MIXED": "st_info", "WASHED OUT": "st_warn", "WASHED_OUT": "st_warn"}


def step_kind(s: Dict[str, Any]) -> str:
    """The colour family of a step: its own "kind" when it names one, else from the urgency its source gave it."""
    if s.get("kind") in CHIP:
        return s["kind"]
    u = float(s.get("urgency") or 0)
    return ("sell" if u < 1 else "profit" if u < 2 else "stop" if u < 2.5 else "broker" if u < 3 else
            "review" if u < 5 else "buy")


def text_px(value: Any, width_px: float, pt: float = 10, bold: bool = False) -> int:
    """Row height (px) that shows `value` wrapped in a cell `width_px` wide. Merged cells get no automatic height in
    Sheets, so the height is estimated - on the generous side: a little white space, never clipped text."""
    per_line = max(8, int((width_px - 14) / (pt * (0.70 if bold else 0.64))))
    lines = 0
    for part in (text(value).split("\n") or [""]):
        used, n = 0, 1
        for word in part.split(" "):                                # greedy word wrap, as the sheet does it
            w = len(word)
            if used and used + 1 + w > per_line:
                n, used = n + 1, 0
            if w > per_line:                                        # a word longer than the line is broken
                n, w = n + (w - 1) // per_line, ((w - 1) % per_line) + 1
            used = used + (1 if used else 0) + w
        lines += n
    return int(max(21, round(lines * pt * 1.55 + 9)))


class _Page(object):
    def __init__(self) -> None:
        self.rows: List[List[Any]] = []
        self.styles: List[List[str]] = []
        self.merges: List[Tuple[int, int, int, int]] = []          # (row0, row1, col0, col1), ends exclusive
        self.heights: Dict[int, int] = {}

    def add(self, cells: Sequence[Any] = (), style: Any = "", spans: Sequence[Tuple[int, int]] = (),
            height: Optional[int] = None) -> int:
        """One row. `style`: one name for every cell, or a list (missing cells: none). `spans`: (col0, col1) merges."""
        r = len(self.rows)
        self.rows.append((list(cells) + [""] * WIDTH)[:WIDTH])
        st = [style] * WIDTH if isinstance(style, str) else (list(style) + [""] * WIDTH)[:WIDTH]
        for c0, c1 in spans:
            self.merges.append((r, r + 1, c0, c1))
            for c in range(c0 + 1, c1):
                st[c] = st[c0]                                      # the merged area takes the anchor's look
        self.styles.append(st)
        need = int(height or 0)
        if spans:
            # Sheets sizes a row from its unmerged cells only, so a row that has a merge gets its height here:
            # the tallest of its cells, each wrapped in its own (merged) width
            anchors = dict((c0, c1) for c0, c1 in spans)
            covered = set(c for c0, c1 in spans for c in range(c0 + 1, c1))
            for c, v in enumerate(self.rows[r]):
                if c in covered or not text(v):
                    continue
                sp = STYLES.get(st[c]) or {}
                need = max(need, text_px(v, sum(COL_PX[c:anchors.get(c, c + 1)]), sp.get("size", 10), bool(sp.get("bold"))))
        if need:
            self.heights[r] = need
        return r

    def full(self, value: Any, style: str, height: Optional[int] = None) -> int:
        """One value across the whole width (the height given is a floor)."""
        return self.add([value], style, [(0, WIDTH)], height)


def day_tiles(d: Dict[str, Any], n_buy: int, hard: Sequence[str], unfunded: Sequence[str]) -> List[Tuple[str, str, str, str]]:
    """Five (label, value, note, tone) tiles; tone is plain | good | warn | bad."""
    cash, src = d.get("cash"), d.get("cash_src") or "ledger"
    open_cost = sum(commit_cost(p) or 0.0 for p in d["picks"] if p["status"] == "OPEN" and p.get("qty") and not p.get("unfunded") and not p.get("review_reason") and not p.get("paper")
                    and not p.get("paper_placed"))
    on_paper = sum(1 for p in d["picks"] if p.get("paper"))         # 1.19.0 [PAPER-MODE]
    placed = sum(1 for p in d["picks"] if p.get("placed") and not _in_doubt(p) and not p.get("paper_placed"))   # 1.7.0
    working = sum(1 for p in d["picks"] if p.get("paper_placed"))   # 1.19.0: an order that is there, never a new buy
    news = d.get("news") or {}
    # 1.19.2 [NEWS-WORD]: the companies a GO should speak of, and the BLOCKs that are known, each said by itself
    reach = news_reach(news, [p["symbol"] for p in d["picks"] if p["status"] == "OPEN" and p.get("qty")] + list(d.get("all_buys") or []))
    blocks = sorted((news.get("companies") or {}).get("blocks") or {})
    blocked = " · BLOCK on %d compan%s: %s" % (len(blocks), "y" if len(blocks) == 1 else "ies", ", ".join(blocks)) if blocks else ""
    where = {"ibkr": "CASH AT IBKR", "ledger": "CASH (LEDGER)"}.get(src, "CASH")
    other = len(set(d.get("all_buys") or []) - {p["symbol"] for p in d["picks"] if p["status"] == "OPEN" and p.get("qty")})      # 1.19.2
    t: List[Tuple[str, str, str, str]] = []
    t.append((where, "%s SAR" % fmt(cash, 0) if cash is not None else "not read",
              ("research only: " + d["funding_reason"]) if d.get("funding_reason") else (d.get("cash_at") or "the buys were not checked against cash"),
              "plain" if cash is not None and not d.get("funding_reason") else "warn"))
    t.append(("BUYS TODAY", "%d of %d" % (n_buy + placed, sum(1 for p in d["picks"] if p["status"] == "OPEN" and p.get("qty"))),
              ("%s SAR" % fmt(open_cost, 0) if open_cost else "no open buy" if not other else
               "no open buy of the plan · %d other name(s) with a purchase order at IBKR" % other) +
              (" · %d placed" % placed if placed else "") + (" · %d not funded" % len(unfunded) if unfunded else "") +
              (" · %d on paper" % on_paper if on_paper else "") + (" · %d order(s) working" % working if working else "") +
              (" · funding unverified" if d.get("funding_reason") else ""),
              "bad" if unfunded else "plain"))
    t.append(("CASH AFTER THE BUYS", "%s SAR" % fmt(d.get("cash_left"), 0) if d.get("cash_left") is not None else "-",
              "after every funded buy fills at its top limit", "plain"))
    if not news.get("read"):
        t.append(("NEWS GATE", "not read", news.get("fault") or "_News_Gate", "warn"))
    elif news.get("fault") or (news["verdict"] == "GO" and not d.get("news_known", True)):     # 1.19.2 [NEWS-WORD]
        t.append(("NEWS GATE", "NOT CURRENT", news.get("fault") or "the last GO is of %s Riyadh" % (news.get("at") or "an unknown time"), "warn"))
    elif news["verdict"] == "GO" and (news.get("companies") is None or not news["companies"]["names_read"]):
        t.append(("NEWS GATE", "GO, MACRO ONLY", news_covered(news, "")[0] + blocked, "warn"))
    elif news["verdict"] == "GO" and (reach[0] < reach[1] or not reach[1]):
        t.append(("NEWS GATE", "GO, PART READ" if reach[0] else "GO, MACRO ONLY", "%d of %d companies read whole: SEC filings and news of %d sources" % (*reach, NEWS_SOURCES_LEAST) + blocked, "warn"))
    elif news["verdict"] == "GO" and blocks:
        t.append(("NEWS GATE", "GO, WITH A BLOCK", blocked[3:], "warn"))
    else:
        t.append(("NEWS GATE", news["verdict"].replace("_", " "), "%s Riyadh · observe-only%s" % (news.get("at") or "-", blocked),
                  "bad" if d.get("news_live") else ("good" if news["verdict"] == "GO" else "plain")))
    soft = [a["symbol"] for a in d.get("align") or [] if a["level"] == "soft" and not a.get("precut")]
    soft_text = soft_note(d.get("align") or [])                                              # 1.11.0 [MIRROR]
    wait = [a["symbol"] for a in d.get("align") or [] if a.get("precut")]                     # 1.10.0 [PRE-CUT]
    h_hard = [a["symbol"] for a in d.get("align_hold") or [] if a["level"] == "hard"]      # 1.5.0
    h_soft = [a["symbol"] for a in d.get("align_hold") or [] if a["level"] == "soft"]
    if wait and not hard and not soft and not h_hard and not h_soft:
        t.append(("PAGES", "WAITING FOR THE CUT", "today's plan is cut from 07:20 Riyadh: " + ", ".join(wait), "warn"))
        return t
    late = late_copies(d.get("align") or [], hard) if d.get("late_copy", True) else []     # 1.12.1 [LATE-COPY]
    only_late = bool(hard) and len(late) == len(hard)
    do_not = (late_note(d.get("align") or [], late) if only_late else "do not buy: " + ", ".join(hard)) if hard else ""
    if not h_hard and not h_soft:                                   # 1.4.0, word for word
        t.append(("PAGES", ("COPY IS LATE" if only_late else "DISAGREE") if hard else (
            "THIS PAGE LEADS" if soft else "ALIGNED"),
                  do_not if hard else
                  (soft_text if soft else "no page sizes anything else"),
                  "bad" if hard else ("warn" if soft else "good")))
        return t
    bad = bool(hard or h_hard)
    notes = (([do_not] if hard else []) +
             (["another page says sell: " + ", ".join(h_hard)] if h_hard else []))
    if not bad:
        notes = (([soft_text] if soft else []) +
                 ["another stop on Portfolio v2: " + ", ".join(h_soft)])
    t.append(("PAGES", ("COPY IS LATE" if only_late and not h_hard else "DISAGREE") if bad else "THIS PAGE LEADS",
              " · ".join(notes), "bad" if bad else "warn"))
    return t


LATE_COPY_WHY = ("Orders come from this page only. %s copies this page's order when it is built: what it shows is this "
                 "page's earlier decision, and its next build replaces it. It is one decision shown late, not a second "
                 "opinion.")


def late_copy_on() -> bool:
    """1.12.1 [LATE-COPY]: a buy shown only by the v2 page's copy of this page's earlier order is named a late copy,
    not a disagreement (off = 1.12.0's words)."""
    return _env("TFB_TAP_LATE_COPY", "on").lower() not in ("off", "0", "false", "no")


def late_copies(rows: Sequence[Dict[str, Any]], hard: Sequence[str]) -> List[str]:
    """1.12.1 [LATE-COPY] (pure): the names of `hard` whose only sized ticket is the v2 page's copy of this page's own
    earlier order, in the order of `hard`."""
    late = set(a["symbol"] for a in rows if a.get("level") == "hard" and a.get("late_copy"))
    return [s for s in hard if s in late]


def late_note(rows: Sequence[Dict[str, Any]], late: Sequence[str]) -> str:
    """1.12.1 [LATE-COPY] (pure): the tile's words when every do-not-buy name is a late copy."""
    page = next((a["copy"][0] for a in rows if a.get("late_copy") and a.get("copy")), V2_TAB)
    return "%s still shows this page's earlier order - do not buy from it: %s" % (page, ", ".join(late))


def soft_note(rows: Sequence[Dict[str, Any]]) -> str:
    """1.11.0 [MIRROR] (pure): the tile's words for the names this page buys and the Top 10 pages do not size on their
    own - the same words as each name's alignment row. All unsized: 1.10.1's words."""
    soft = [a for a in rows if a["level"] == "soft" and not a.get("precut")]
    if all(not a.get("sized") for a in soft):
        return "Top 10 pages size no ticket for " + ", ".join(a["symbol"] for a in soft)
    return " · ".join("%s: %s" % (a["symbol"], a.get("note") or "the Top 10 pages show no ticket") for a in soft)


def day_counts(d: Dict[str, Any]) -> Dict[str, Any]:
    """The counts the summary line and the tiles are made of (1.4.0: shared by the page and the plan archive)."""
    hard = [a["symbol"] for a in d.get("align") or [] if a["level"] == "hard"]
    unfunded = [p["symbol"] for p in d["picks"] if p.get("unfunded")]
    h_hard = [a["symbol"] for a in d.get("align_hold") or [] if a["level"] == "hard"]      # 1.5.0
    flags = ((" · PAGES DISAGREE: " + ", ".join(hard + h_hard) if hard or h_hard else "") +
             (" · NOT FUNDED: " + ", ".join(unfunded) if unfunded else "") +
             (" · NEWS GATE: " + d["news"]["verdict"].replace("_", " ") if d.get("news_live") else "") +
             (" · NEW BUYS ON PAPER" if d.get("paper") else ""))    # 1.19.0 [PAPER-MODE]
    return {"n_hold": sum(1 for s in d["steps"] if s["source"] == "Exit_Plan"),
            "n_buy": sum(1 for s in d["steps"] if s["source"] == "Daily_Plan" and step_kind(s) == "buy"),
            "hard": hard, "unfunded": unfunded, "flags": flags,
            "waiting": sum(1 for p in d["picks"] if p["status"] == "WAIT")}


def summary_line(d: Dict[str, Any]) -> Tuple[str, bool]:
    """The page's summary band: its text, and whether it is an alert."""
    c = day_counts(d)
    line = ("%d step(s) on holdings · %d new buy(s) open · %d pick(s) waiting for price · %d control exception(s) to "
            "know about%s" % (c["n_hold"], c["n_buy"], c["waiting"], len([x for x in d["issues"] if x["status"] != "OVER CAP"]),
                              c["flags"] + (" · OVER THE POSITION CAP" if any(x["status"] == "OVER CAP" for x in d["issues"])
                                            else "") + (" · OLD SOURCE: " + ", ".join(d["stale"]) if d["stale"] else "") +
                              (" · NOT READ: " + ", ".join(d["missing"]) if d.get("missing") else "")))
    return line, bool(d["stale"] or (d.get("missing") or []) or c["flags"])


def archive_rows(d: Dict[str, Any], now: _dt.datetime, rid: str) -> List[Dict[str, Any]]:
    """1.4.0: the run as rows for the plan archive - the steps with their chip, the five tiles, the summary line;
    1.6.3: and the final decisions, one per stock."""
    from scripts import plan_archive  # noqa: PLC0415
    c = day_counts(d)
    steps = [dict(s, kind=step_kind(s), label=CHIP[step_kind(s)][1]) for s in d["steps"]]
    tiles = day_tiles(d, c["n_buy"], c["hard"], c["unfunded"]) if d.get("aligned") else []
    line, alert = summary_line(d)
    return plan_archive.plan_rows(steps, tiles, line, d["stale"], d.get("missing") or [], now, rid, __version__,
                                  alert=alert, finals=d.get("final") or [])


def page_layout(d: Dict[str, Any], stamp: str, day: str, k: Dict[str, float]) -> _Page:
    """The whole page: values (every one copied from a source page), a style name per cell, merges, row heights."""
    ev, plan = d["evidence"], d["plan"]
    miss = d.get("missing") or []
    c = day_counts(d)
    n_buy, hard, unfunded = c["n_buy"], c["hard"], c["unfunded"]
    pg = _Page()
    pg.full("TODAY ACTION PLAN - %s" % day, "title", 44)
    pg.full("Built %s Riyadh · today_action_plan %s · copied from Exit_Plan, Daily_Plan, Evidence_Board and "
            "Consistency_Check · not an order: nothing here places, changes or cancels a trade · %s" % (
                stamp, __version__, SKILL_UNPROVEN), "sub")
    line, alert = summary_line(d)
    pg.full(line, "alert" if alert else "summary", 30)
    if d.get("aligned"):                                            # 1.3.0: five tiles - the day at a glance
        tiles = day_tiles(d, n_buy, hard, unfunded)
        pg.add(height=8)
        pg.add([c for t in tiles for c in (t[0], "")], "tile_label", [(i, i + 2) for i in range(0, WIDTH, 2)], 22)
        pg.add([c for t in tiles for c in (t[1], "")], [st for t in tiles for st in ("tile_" + t[3], "")],
               [(i, i + 2) for i in range(0, WIDTH, 2)], 34)
        pg.add([c for t in tiles for c in (t[2], "")], "tile_note", [(i, i + 2) for i in range(0, WIDTH, 2)])
    word_line, word_alert = stop_word_line(d)                       # 1.15.0 [STOP-WORD]
    if word_line:
        pg.add(height=6)
        pg.full(word_line, "msg_alert" if word_alert else "msg")
    pg.add(height=10)

    # ---- A. the day's steps: two rows each - the instruction, then its levels and reason
    pg.full("A. DO TODAY - in this order", "band_a", 32)
    pg.add(["Step", "Symbol · from", "What to do, with its levels and reason underneath"], "head", [(2, WIDTH)])
    for i, s in enumerate(d["steps"], 1):
        kind = step_kind(s)
        pg.add([i, s["symbol"], s["do"]], ["chip_" + kind, "card_sym", "card_do"], [(2, WIDTH)], 34)
        pg.add([CHIP[kind][1], s["source"], s["levels"], "", "", "", s["why"]],
               ["chiplabel_" + kind, "card_src", "card_note", "", "", "", "card_note"], [(2, 6), (6, WIDTH)], 28)
    if not d["steps"]:
        # a source that could not be read is never an all-clear (Codex P2, #966)
        unread = "Exit_Plan" in miss or "_Daily_Plan" in miss
        msg = ("No step can be given: %s could not be read. Refresh the plan pages, then this page." % ", ".join(miss)
               if unread else "Nothing to do today: every holding reads HOLD with its broker stop in place, and no new "
                              "buy is open.")
        pg.add(["", "", msg], ["", "", "msg_alert" if unread else "msg"], [(2, WIDTH)])
    elif "Exit_Plan" in miss or "_Daily_Plan" in miss:
        pg.add(["", "", "INCOMPLETE: %s could not be read, so steps may be missing." % ", ".join(
            m for m in miss if m in ("Exit_Plan", "_Daily_Plan"))], ["", "", "msg_alert"], [(2, WIDTH)])

    # ---- 1.6.0 [ONE-DECISION]: every stock on any page, one decision each
    if d.get("final"):
        pg.add(height=10)
        pg.full("ONE DECISION PER STOCK - every page shows this decision (written to the %s tab)" % FINAL_TAB, "band_a", 30)
        pg.full("Holdings follow the Exit Plan, new buys the Daily Plan; another page's own rule is analysis and never "
                "changes the decision.", "msg")
        pg.add(["Symbol", "Decision", "Do today", "", "", "", "Rule of record", "Analysis differs on"], "head",
               [(2, 6), (7, WIDTH)])
        for r in d["final"]:
            pg.add([r["symbol"], r["decision"], r["do"], "", "", "", r["rule"], ", ".join(r["differs"]) or "none"],
                   ["cell_b", DECISION_STYLE[r["decision"]], "cell", "", "", "", "cell", "warn" if r["differs"] else "ok"],
                   [(2, 6), (7, WIDTH)])

    if d.get("agree") is not None:                                  # 1.18.0 [AGREE]
        rows_ag = d["agree"]
        pg.add(height=10)
        pg.full("DO THE PAGES AGREE ON A NAME? - and is what stands between them strong or weak", "band", 30)
        if rows_ag:
            pg.add(["Symbol", "This plan", "Top 10 (main)", "", "Reading", "", "Why"], "head",
                   [(2, 4), (4, 6), (6, WIDTH)])
            for a in rows_ag[:AGREE_MAX]:
                pg.add([a["symbol"], a["plan"], a["main"], "", a["reading"], "", " \u00b7 ".join(a["reasons"])],
                       ["cell_b", "cell", "cell", "", a["level"], "", "cell"], [(2, 4), (4, 6), (6, WIDTH)])
            if len(rows_ag) > AGREE_MAX:
                pg.add(["", "%d more name(s) are not shown." % (len(rows_ag) - AGREE_MAX)], ["", "msg"], [(1, WIDTH)])
            pg.add(["", "A strong reason stops a purchase. A weak one (days on the list, a target held up to %g hours, a "
                        "research seat) does not by itself, and it never lifts a live rule. Orders come from section A."
                    % held_target_max_h()], ["", "msg"], [(1, WIDTH)])
        else:
            pg.add(["", "No plan has been cut today yet: nothing to compare." if not (d.get("plan") or {}).get("is_today")
                    else "MAIN PAGE NOT READ: its table of qualified names was not read whole, so nothing can be said "
                         "about it. The plan has no pick today." if not d.get("agree_whole")
                    else "The plan has no pick today and shares no name with the main page."], ["", "msg"], [(1, WIDTH)])

    # ---- 1.2.0 [ALIGN]: the same names on the Top 10 pages and here
    if d.get("aligned"):
        t10, v2 = d["t10"], d["v2"]
        pg.add(height=10)
        pg.full("PAGE ALIGNMENT - the same names on Top 10, Top 10 v2 and this plan", "band", 30)
        pg.full("Orders come from section A only. The Top 10 pages rank and research; a ticket there that is not an OPEN "
                "pick here is not an order.", "msg")
        for label, page in (("Top 10 (main)", t10), ("Top 10 v2", v2)):
            pg.add([label, "", ("%s · built %s" % (page.get("banner") or "no banner", page.get("built") or "time not read"))
                    if page.get("read") else "page not read"], ["cell_b", "", "cell"], [(0, 2), (2, WIDTH)])
        pg.add(["Symbol", "This plan (order of record)", "", "Top 10 (main)", "", "Top 10 v2", "", "", "Reading"], "head",
               [(1, 3), (3, 5), (5, 8), (8, WIDTH)])
        for a in d["align"]:
            pg.add([a["symbol"], a["plan"], "", a["main"], "", a["v2"], "", "", a["reading"]],
                   ["cell_b", "cell", "", "cell", "", "cell", "", "", {"hard": "bad", "soft": "warn"}.get(a["level"], "ok")],
                   [(1, 3), (3, 5), (5, 8), (8, WIDTH)])
        if not d["align"]:
            pg.add(["", "No pick today and no sized ticket on either Top 10 page."], ["", "msg"], [(1, WIDTH)])
        if d.get("hold_align"):                                     # 1.5.0: the same holdings on the portfolio pages
            pf, pf2 = d.get("pf") or {}, d.get("pf2") or {}
            pg.add(height=6)
            pg.full("HOLDINGS ON THE OTHER PAGES - the Exit Plan is the exit rule of record", "band", 30)
            for label, page in ((PFD_TAB, pf), (PF2_TAB, pf2)):
                pg.add([label, "", ("built %s" % (page.get("built") or "time not read")) if page.get("read")
                        else "page not read"], ["cell_b", "", "cell"], [(0, 2), (2, WIDTH)])
            if d.get("align_hold"):
                pg.add(["Symbol", "Exit Plan (rule of record)", "", PFD_TAB, "", PF2_TAB, "", "", "Reading"], "head",
                       [(1, 3), (3, 5), (5, 8), (8, WIDTH)])
                for a in d["align_hold"]:
                    pg.add([a["symbol"], a["plan"], "", a["main"], "", a["v2"], "", "", a["reading"]],
                           ["cell_b", "cell", "", "cell", "", "cell", "", "", {"hard": "bad", "soft": "warn"}[a["level"]]],
                           [(1, 3), (3, 5), (5, 8), (8, WIDTH)])
            else:
                own = analysis_readings(d.get("final") or [])             # 1.7.1 [ALIGN-TEXT]
                if own:
                    pg.add(["", "No portfolio page shows another decision. Their own exit rules read differently on %d "
                                "holding(s), as analysis only: %s. The Exit Plan's stop of record and the broker stop "
                                "stand. A trim to the position cap is a control exception, listed under the checks."
                            % (len(own), "; ".join(own))], ["", "msg"], [(1, WIDTH)])
                else:
                    pg.add(["", "No holding has another exit reading on a portfolio page that was read. A trim to the "
                                "position cap is a control exception, listed under the checks."], ["", "msg"], [(1, WIDTH)])

    # ---- B. holdings
    pg.add(height=10)
    broker = d.get("broker") or {}
    pg.full("B. HOLDINGS (%d)%s" % (len(d["holdings"]), " - broker stops from the IBKR capture of %s Riyadh" % broker["at"]
                                    if broker.get("used") else ""), "band", 30)
    pg.add(["Symbol", "Name", "Shares", "Last", "P/L %", "Action", "Plan stop", "Broker stop", "Target", "Note"],
           ["head", "head", "head_num", "head_num", "head_num", "head", "head_num", "head_num", "head_num", "head"])
    for h in d["holdings"]:
        bs = h.get("broker_stop")
        note, note_style = holding_note(h, d, k["stop_tol"])        # 1.15.0 [STOP-WORD]: the Exit Plan's word first
        pl = text(h.get("pl_pct", ""))
        shown_action = "VERIFY" if (h.get("review_reason") and h["action"] != "NO RULE") or one_share_half(h) else h["action"]
        if h.get("sold_at_broker"):                                 # 1.8.0
            shown_action = "SOLD"
        pg.add([h["symbol"], h["name"], fmt(h.get("qty"), 0), fmt(h.get("last")), h.get("pl_pct", ""), shown_action,
                fmt(h.get("stop")), fmt(bs), fmt(h.get("target")), note],
               ["cell_b", "cell", "num", "num", "neg" if pl.startswith("-") else ("pos" if pl else "num"),
                "act_review" if shown_action == "VERIFY" else ("act_sell" if shown_action == "SOLD" else
                                                               ACTION_STYLE.get(h["action"], "act_hold")), "num", "num", "num",
                note_style])
    if not d["holdings"]:
        pg.add(["", "The Exit_Plan page lists no holding (or could not be read)."], ["", "msg"], [(1, WIDTH)])

    # ---- C. new buys
    title = "C. NEW BUYS - plan of %s, cut %s (%s)" % (plan.get("date") or "-", plan.get("cut_at") or "-", plan.get("quality") or "-")
    pg.add(height=10)
    pg.full(title, "band", 30)
    pg.add(["Symbol", "Status", "Shares", "Entry zone", "Price now", "Stop", "First target", "Chance up, 21 bars",
            "Shadow score", "Reason"],
           ["head", "head", "head_num", "head_num", "head_num", "head_num", "head_num", "head_num", "head_num", "head"])
    for p in d["picks"]:
        e = (ev.get("names") or {}).get(p["symbol"]) or {}
        # 1.3.0: the status says what section A says (an OPEN pick that is not funded, or whose order is working)
        shown = "REDUCE ORDER" if p.get("placed") and p.get("order_excess") else "PLACED" if p.get("placed") and not _in_doubt(p) else ("VERIFY" if p.get("review_reason") and p["status"] == "OPEN" and p.get("qty") else ("PAPER BUY" if p.get("paper") else "NOT FUNDED" if p.get("unfunded") else p["status"]))
        pg.add([p["symbol"], shown, fmt(p.get("qty"), 0),
                "%s - %s" % (fmt(p.get("zone_low")), fmt(p.get("zone_high"))), fmt(p.get("price")), fmt(p.get("stop")),
                # 1.16.0 [EXIT-SET]: the Exit Plan's first target; never the forecast under this heading
                (fmt(p["exit_set"]["target"]) if p.get("exit_set") else "") if d.get("exit_set") else fmt(p.get("tp1")),
                e.get("chance", ""), e.get("shadow", ""), p.get("review_reason") or p.get("reason", "")],
               ["cell_b", {"PLACED": "st_good", "PAPER BUY": "st_info", "VERIFY": "st_warn", "NOT FUNDED": "st_bad", "REDUCE ORDER": "st_warn"}.get(shown) or STATUS_STYLE.get(p["status"], "st_info"),
                "num", "num", "num", "num", "num", "num", "num", "cell"])
    if not d["picks"]:
        pg.add(["", "No plan has been cut today yet." if not plan.get("is_today") else
                "Today's plan has no pick: no name passed the execution gates."], ["", "msg"], [(1, WIDTH)])
    elif d.get("exit_set"):                                         # 1.16.0 [EXIT-SET]: what the two columns are
        pg.full(EXIT_SET_NOTE, "msg")

    # ---- D. pipeline
    pg.add(height=10)
    pg.full("D. PIPELINE - next in line (%d of %d)" % (min(len(d["pipeline"]), int(k["pipeline"])), len(d["pipeline"])),
            "band", 30)
    pg.add(["Symbol", "Name", "Rank", "Score", "Waiting for"], ["head", "head", "head_num", "head_num", "head"], [(4, WIDTH)])
    for p in d["pipeline"][:int(k["pipeline"])]:
        pg.add([p["symbol"], p["name"], fmt(p.get("rank"), 0), fmt(p.get("score"), 1), p.get("waiting", "")],
               ["cell_b", "cell", "num", "num", "cell"], [(4, WIDTH)])

    # ---- E. context
    pg.add(height=10)
    pg.full("E. CONTEXT", "band", 30)
    pg.full("Market state (Evidence_Board)", "subhead")
    pg.add(["Market", "Bars to", "Above 50-day avg", "State", "After this state: names up", "Weeks seen"],
           ["head", "head", "head_num", "head", "head_num", "head_num", "head", "head", "head", "head"])
    for s in ev.get("states") or []:
        pg.add([s["market"], s["bars_to"], s["above50"], s["state"], s["all_up"], s["weeks"]],
               ["cell_b", "cell", "num", STATUS_STYLE.get(text(s["state"]).upper(), "st_info"), "num", "num", "cell",
                "cell", "cell", "cell"])
    if not ev.get("states"):
        pg.add(["", "The Evidence_Board page has no market state yet."], ["", "msg"], [(1, WIDTH)])
    pg.full("Learning gate (copied from S1_Gate)", "subhead")
    for g in (ev.get("gate") or [["", "not on the Evidence Board yet"]])[:4]:
        # a gate row is a label and its figures; its bracketed run-log cells ("[S1-...]") are left on the source page
        cells = [text(c) for c in g if text(c) and not text(c).startswith("[")]
        if not cells:
            continue
        if len(cells) == 1:
            pg.add([cells[0]], "cell_b" if text(g[0]) else "msg", [(0, WIDTH)])
            continue
        rest = " · ".join(cells[1:])
        verdict = "bad" if re.search(r"\bFAIL\b", rest) else ("ok" if re.search(r"\bPASS\b", rest) else "cell")
        pg.add([cells[0], "", rest], ["cell_b", "", verdict], [(0, 2), (2, WIDTH)])
    pg.full("Internal control - page alignment (Consistency_Check)", "subhead")
    pg.add(["Check", "", "Status", "Detail"], "head", [(0, 2), (3, WIDTH)])
    issues = [[x["check"], "", x["status"], x["detail"] + (" · RULE: " + x["rule"] if x.get("rule") else "")]
              for x in d["issues"]]
    if not issues:
        issues = [["", "", "not read", "The Consistency_Check page could not be read."] if "Consistency_Check" in miss else
                  ["", "", "none", "Every control holds: the pages agree on every checked figure."]]
    for x in issues:
        pg.add(x, ["cell_b", "", STATUS_STYLE.get(x[2], "st_info"), "cell"], [(0, 2), (3, WIDTH)])
    if d.get("aligned"):                                            # 1.2.0: the news gate and the cash ledger
        news = d.get("news") or {}
        pg.full("News & Macro Gate (_News_Gate; observe-only)", "subhead")
        if news.get("read"):
            old = news.get("age_h") is not None and not d.get("news_live") and news["verdict"] != "GO"
            # 1.3.0: verdict | when and why, in one wide cell (a date no longer wraps in an 80 px column)
            pg.add([news["verdict"].replace("_", " "), "", "%s Riyadh%s · %s" % (
                news["at"], " (older than the limit)" if old else "" if d.get("news_known", True) else " (not current)", news.get("drivers") or "no driver recorded")],
                ["bad" if d.get("news_live") else "cell_b", "", "cell"], [(0, 2), (2, WIDTH)])
        else:
            pg.add(["", "The _News_Gate tab was not read."], ["", "msg"], [(1, WIDTH)])
        pg.full("Cash (%s)" % {"ibkr": "IBKR read-only capture"}.get(d.get("cash_src"), "_Cash_Snapshot"), "subhead")
        if d.get("cash") is not None:
            open_cost = sum(commit_cost(p) or 0.0 for p in d["picks"] if p["status"] == "OPEN" and p.get("qty") and not p.get("paper"))
            pg.add(["%s SAR" % fmt(d["cash"], 0), "", "%s · every open pick costs %s SAR · left after the funded buys %s SAR" % (
                d.get("cash_at", ""), fmt(open_cost, 0), fmt(d.get("cash_left"), 0))],
                ["cell_b", "", "bad" if any(p.get("unfunded") for p in d["picks"]) else "cell"], [(0, 2), (2, WIDTH)])
        else:
            pg.add(["", "No cash figure was read: the buys were not checked against cash."], ["", "msg"], [(1, WIDTH)])
        if not broker.get("used"):
            pg.add(["", "IBKR capture not used: %s." % (broker.get("why") or "not read")], ["", "msg"], [(1, WIDTH)])
        elif not broker.get("complete", True):
            pg.add(["", "IBKR cash not used: a working buy order on another name has no limit price, so the cash it "
                        "holds is not known. Ledger cash is research only; verify the reservation before a new buy."], ["", "msg_alert"], [(1, WIDTH)])
        elif broker.get("reserved"):
            pg.add(["", "%s SAR is held by working buy orders on other names and is not counted." % fmt(broker["reserved"], 0)],
                   ["", "msg"], [(1, WIDTH)])
    pg.full("Source pages", "subhead")
    pg.add(["Source page", "", "Age (hours)", "Reading"], ["head", "", "head_num", "head"], [(0, 2), (3, WIDTH)])
    for name in sorted(d["ages"]):
        a = d["ages"][name]
        reading = "no time found" if a is None else (
            "current - no US session since" if name == "Exit_Plan" and d.get("shut_ok") else
            "OLD - refresh it before acting" if a > stale_limit(name, k) else "current")
        pg.add([name, "", "" if a is None else "%.1f" % a, reading],
               ["cell_b", "", "num", "ok" if reading.startswith("current") else ("bad" if reading.startswith("OLD") else "warn")],
               [(0, 2), (3, WIDTH)])
    pg.add(height=10)
    pg.full("How to read: section A is the whole instruction; B to E show where each step comes from. A level on "
            "this page is always the level on its source page. Trading decisions and every order are the "
            "owner's; this page is information, not investment advice.", "foot")
    return pg


def page_rows(d: Dict[str, Any], stamp: str, day: str, k: Dict[str, float]) -> List[List[Any]]:
    return page_layout(d, stamp, day, k).rows


def _rgb(h: str) -> Dict[str, float]:
    return {"red": int(h[0:2], 16) / 255.0, "green": int(h[2:4], 16) / 255.0, "blue": int(h[4:6], 16) / 255.0}


def cell_format(name: str) -> Dict[str, Any]:
    """The Sheets userEnteredFormat of one style name ("" = a plain cell)."""
    sp = STYLES.get(name) or {}
    f: Dict[str, Any] = {"wrapStrategy": "WRAP", "verticalAlignment": sp.get("valign", "MIDDLE"),
                         "hyperlinkDisplayType": "PLAIN_TEXT",
                         "padding": {"top": 3, "bottom": 3, "left": 7, "right": 7},
                         "textFormat": {"fontSize": sp.get("size", 10), "bold": bool(sp.get("bold")),
                                        "italic": bool(sp.get("italic")), "underline": False,
                                        "foregroundColor": _rgb(sp.get("fg", INK))}}
    if sp.get("bg"):
        f["backgroundColor"] = _rgb(sp["bg"])
    if sp.get("align"):
        f["horizontalAlignment"] = sp["align"]
    borders = {}
    for side in ("top", "bottom"):
        if sp.get(side):                                            # "thin" = the hairline between table rows
            borders[side] = {"style": "SOLID", "color": _rgb(HAIR if sp[side] == "thin" else LINE)}
    if borders:
        f["borders"] = borders
    return f


def cell_data(value: Any, style: str) -> Dict[str, Any]:
    out: Dict[str, Any] = {"userEnteredFormat": cell_format(style)}
    if isinstance(value, bool) or value is None or value == "":
        return out
    if isinstance(value, (int, float)) and math.isfinite(float(value)):
        out["userEnteredValue"] = {"numberValue": value}
    else:
        out["userEnteredValue"] = {"stringValue": str(value)}       # as typed: never parsed into a date or a formula
    return out


def page_requests(sheet_id: int, pg: _Page) -> List[Dict[str, Any]]:
    """ONE batch for the whole page - values, looks, merges, sizes. Sheets applies a batch whole or not at all, so a
    reader never meets new values under an old layout."""
    n = max(len(pg.rows) + 1, 12)

    def rng(r0: int, r1: int, c0: int, c1: int) -> Dict[str, int]:
        return {"sheetId": sheet_id, "startRowIndex": r0, "endRowIndex": r1, "startColumnIndex": c0, "endColumnIndex": c1}

    def size(dim: str, i: int, px: int) -> Dict[str, Any]:
        return {"updateDimensionProperties": {"range": {"sheetId": sheet_id, "dimension": dim, "startIndex": i,
                                                        "endIndex": i + 1},
                                              "properties": {"pixelSize": int(px)}, "fields": "pixelSize"}}
    reqs: List[Dict[str, Any]] = [
        {"unmergeCells": {"range": {"sheetId": sheet_id}}},
        {"updateSheetProperties": {
            "properties": {"sheetId": sheet_id, "tabColorStyle": {"rgbColor": _rgb("0F5C63")},
                           "gridProperties": {"rowCount": n, "columnCount": WIDTH, "frozenRowCount": 1, "hideGridlines": True}},
            "fields": "tabColorStyle,gridProperties.rowCount,gridProperties.columnCount,gridProperties.frozenRowCount,"
                      "gridProperties.hideGridlines"}},
        {"updateCells": {"range": rng(0, n, 0, WIDTH), "fields": "userEnteredValue,userEnteredFormat",
                         "rows": [{"values": [cell_data(v, s) for v, s in zip(row, st)]}
                                  for row, st in zip(pg.rows, pg.styles)]}}]
    for r0, r1, c0, c1 in pg.merges:
        reqs.append({"mergeCells": {"range": rng(r0, r1, c0, c1), "mergeType": "MERGE_ALL"}})
    for i, px in enumerate(COL_PX):
        reqs.append(size("COLUMNS", i, px))
    reqs.append({"autoResizeDimensions": {"dimensions": {"sheetId": sheet_id, "dimension": "ROWS", "startIndex": 0,
                                                         "endIndex": len(pg.rows)}}})
    for r in sorted(pg.heights):
        reqs.append(size("ROWS", r, pg.heights[r]))
    return reqs


def plain_requests(sheet_id: int, n_rows: int) -> List[Dict[str, Any]]:
    """Take a styled page's looks off the sheet, so the plain grid that follows is readable: no merges, no formats,
    every row at the default height (a spacer row was 10 px), even columns (Codex P2, #969)."""
    whole = {"sheetId": sheet_id}
    return [{"unmergeCells": {"range": whole}},
            {"repeatCell": {"range": whole, "cell": {}, "fields": "userEnteredFormat"}},
            {"updateDimensionProperties": {"range": {"sheetId": sheet_id, "dimension": "ROWS", "startIndex": 0,
                                                     "endIndex": int(n_rows)},
                                           "properties": {"pixelSize": 21}, "fields": "pixelSize"}},
            {"updateDimensionProperties": {"range": {"sheetId": sheet_id, "dimension": "COLUMNS", "startIndex": 0,
                                                     "endIndex": WIDTH},
                                           "properties": {"pixelSize": PLAIN_COL_PX}, "fields": "pixelSize"}}]


def write_page(book: Any, tab: str, pg: _Page, styled: bool, retries: int, sleep: Callable[[float], None],
               show: bool = False) -> str:
    """Write the page; return "styled" or "plain". A styled write that Sheets refuses (anything but its quota) falls
    back to the plain grid, so a formatting fault never costs the day's instructions."""
    from scripts.daily_plan import write_grid  # noqa: PLC0415

    def target() -> Any:
        try:
            return book.worksheet(tab)
        except Exception as e:  # noqa: BLE001
            if type(e).__name__ != "WorksheetNotFound":
                raise
            return book.add_worksheet(title=tab, rows=max(80, len(pg.rows) + 5), cols=WIDTH)
    ws = with_retry(target, retries, sleep, "opening the page's tab")   # the quota can answer here too (Codex P2, #969)
    if show and (getattr(ws, "isSheetHidden", False) or getattr(ws, "is_hidden", False)):
        try:                                                        # a preview hidden by a normal run is shown again
            with_retry(ws.show, retries, sleep, "showing the tab")
        except Exception as e:  # noqa: BLE001 - the page is still written; only its tab stays hidden
            if quota_error(e):
                raise
            _out("could not show %s: %s" % (tab, type(e).__name__))
    if styled:
        try:
            with_retry(lambda: book.batch_update({"requests": page_requests(ws.id, pg)}), retries, sleep,
                       "writing the page")
            return "styled"
        except Exception as e:  # noqa: BLE001 - the plain page below still carries every instruction
            if quota_error(e):
                raise
            print("::warning::Today Action Plan: the styled write was refused (%s); the page was written plain"
                  % type(e).__name__, flush=True)
            _out("styled write refused: %s: %s" % (type(e).__name__, text(e)[:300]))
    try:                                                            # an earlier styled page's looks would hide values
        rows_now = max(1, min(int(getattr(ws, "row_count", 0) or 0) or len(pg.rows) + 5, 5000))
        with_retry(lambda: book.batch_update({"requests": plain_requests(ws.id, rows_now)}),
                   retries, sleep, "clearing the page's looks")
    except Exception as e:  # noqa: BLE001
        if quota_error(e):
            raise
        _out("could not clear the page's looks: %s" % type(e).__name__)
    with_retry(lambda: write_grid(book, tab, pg.rows, WIDTH, 80), retries, sleep, "writing the page")
    return "plain"


# ----------------------------------------------------------------------------- #
def hide_list(spec: str) -> List[str]:
    if spec.strip().lower() in ("none", "off", "-"):
        return []
    out: List[str] = []
    for t in spec.split(","):
        t = t.strip()
        if t and _TAB_RE.match(t) and t != TAB and t not in out:
            out.append(t)
    return out


def hide_tabs(book: Any, names: Sequence[str]) -> List[str]:
    """Hide each named tab that exists and is visible. Never deletes; a failure is reported, not raised."""
    done: List[str] = []
    for n in names:
        try:
            ws = book.worksheet(n)
            if getattr(ws, "isSheetHidden", False) or getattr(ws, "is_hidden", False):
                continue
            ws.hide()
            done.append(n)
        except Exception as e:  # noqa: BLE001 - housekeeping must not fail the page
            if type(e).__name__ != "WorksheetNotFound":
                _out("could not hide %s: %s" % (n, type(e).__name__))
    return done


def run_once(dry_run: bool, book=None, now: Optional[_dt.datetime] = None,
             sleep: Optional[Callable[[float], None]] = None, capture: Optional[Dict[str, Any]] = None,
             bq_session: Any = None, offers: Optional[Sequence[Dict[str, Any]]] = None) -> int:
    """`capture` (1.3.0): a parsed IBKR capture (scripts.ibkr_capture.parse). Left out, the live run reads the newest
    one from Drive; a run on an injected workbook reads none.
    `offers` (1.9.0): the parsed offers registry (core.corporate_offers.parse). Left out, the live run reads
    config/corporate_offers.json; a run on an injected workbook reads none."""
    now = now or _dt.datetime.now(UTC)
    own_book = book is None
    if not enabled():
        _out("TFB_TODAY_PLAN is off: nothing read, nothing written")
        return 0
    k = {"stale_h": _env_num("TFB_TAP_STALE_H", 3, 0.25, 72), "stop_tol": _env_num("TFB_TAP_STOP_TOL_PCT", 1, 0, 20),
         "pipeline": _env_num("TFB_TAP_PIPELINE", 5, 0, 30),
         "stale_ev": _env_num("TFB_TAP_STALE_EVIDENCE_H", 18, 0.25, 96),
         "news_max_h": _env_num("TFB_TAP_NEWS_MAX_H", 24, 1, 168),
         "ibkr_max_h": _env_num("TFB_TAP_IBKR_MAX_AGE_H", 30, 0.5, 96),
         # 1.16.1 [COVER-CONFIRMED] (Codex P2, #1242): the Exit Plan's own variable - one limit for one rule
         "ibkr_session_max_h": _env_num("TFB_EXIT_IBKR_SESSION_MAX_AGE_H", 2.5, 0.25, 240),
         "buy_market_h": _env_num("TFB_TAP_BUY_CAPTURE_MARKET_H", 2, 0.25, 48),
         "day_order": day_order_on(),                               # 1.7.0
         "order_size": order_size_on(), "precut": precut_on(),      # 1.10.0
         "ticket": ticket_on(),                                     # 1.11.0
         "late_copy": late_copy_on(),                               # 1.12.1
         "owner_days": _env_num("TFB_TAP_OWNER_HOLD_MAX_DAYS", 14, 1, 60),          # 1.14.0 [OWNER-HOLD]
         "owner_loss": _env_num("TFB_TAP_OWNER_HOLD_MAX_LOSS_PCT", 15, 1, 80),
         "stop_word": stop_word_on(),                               # 1.15.0 [STOP-WORD]
         "paper": operating_mode() if PAPER_ONLY else None,                  # 1.19.0 [PAPER-MODE]
         "exit_set": exit_set_on()}                                 # 1.16.0 [EXIT-SET]
    aligned = _env("TFB_TAP_ALIGN", "on").lower() not in ("off", "0", "false", "no")
    hold_align = aligned and hold_align_on()                        # 1.5.0
    retries, sleep = int(_env_num("TFB_TAP_RETRIES", 3, 0, 5)), sleep or time.sleep
    held = {"book": book}

    def load() -> Tuple[Dict[str, List[List[Any]]], List[List[Any]]]:
        if held["book"] is None:
            from scripts.run_calendar_sync import _open_book  # noqa: PLC0415
            held["book"] = _open_book()
        from scripts.daily_plan import _read, write_grid  # noqa: PLC0415
        b = held["book"]
        if k["paper"] and not dry_run and _env("TFB_TAP_PREVIEW").lower() not in ("1", "true", "yes", "on"):   # 1.19.0 [NO-OLD-BUY]
            old = retired_buys(_read(b, FINAL_TAB, "A1:O400"))
            if old:
                write_grid(b, FINAL_TAB, old, len(FINAL_HEAD), 60)
                _out("an earlier run's BUY on %s was retired before the pages were read" % FINAL_TAB)
        # 1.15.0 [STOP-WORD]: column Q is the Exit Plan's "Stop check" (exit_plan 1.13.0)
        got = {"Exit_Plan": _read(b, "Exit_Plan", "A1:Q80" if k["stop_word"] else "A1:P80"),
               "Daily_Plan": _read(b, "Daily_Plan", "A1:N6"),
               "Evidence_Board": _read(b, "Evidence_Board", "A1:L120"),
               "Consistency_Check": _read(b, "Consistency_Check", "A1:G60")}
        more: Dict[str, List[List[Any]]] = {}
        tabs = ((T10_TAB, "A1:AE120" if agree_on() else "A1:AE60"), (V2_TAB, "A1:P70"), (NEWS_TAB, "A1:M"), (NEWS_NAMES_TAB, "A1:C"), (CASH_TAB, "A1:G2000"),
                (HR_TAB, HR_RANGE)) if aligned else ()               # 1.8.0: Holding_Read (optional)
        if aligned and hold_align:                                  # 1.5.0
            tabs = tabs + ((PFD_TAB, PFD_RANGE), (PF2_TAB, PF2_RANGE))
        if aligned and owner_hold_mode() != "off":                  # 1.14.0 [OWNER-HOLD]
            tabs = tabs + ((OWNER_TAB, OWNER_RANGE),)
        for tab, rng in tabs:
            try:                                                    # optional: a tab that cannot be read changes no step
                more[tab] = _read(b, tab, rng)
            except Exception as e:  # noqa: BLE001
                if quota_error(e):
                    raise
                _out("%s not read: %s" % (tab, type(e).__name__))
        held["more"] = more
        return got, _read(b, "_Daily_Plan", "A1:AB2100")
    try:
        pages, ledger = with_retry(load, retries, sleep, "reading the source pages")
    except Exception as e:  # noqa: BLE001 - a failed read leaves the previous page in place
        _out("ERROR: %s: %s; nothing written" % (type(e).__name__, text(e)[:300]))
        return 2
    book = held["book"]
    local = now.astimezone(RIYADH)
    ages: Dict[str, Optional[float]] = {}
    for name, vals in pages.items():
        # 1.18.1 [CLOSED-MARKET]: the Exit Plan's own time only - never that of the capture its headline names
        t = exit_page_at(vals, now) if name == "Exit_Plan" and closed_market_on() else page_time(vals, now)
        ages[name] = None if t is None else max(0.0, (now - t).total_seconds() / 3600.0)
    missing = [n for n, need in (("Exit_Plan", ("Symbol", "Qty", "Stop", "Action", "Why")),
                                 ("Consistency_Check", ("Check", "Status", "Detail")),
                                 ("Evidence_Board", ("Market", "Above 50-day avg", "State")))
               if find_table(pages[n], need)[0] is None or (n == "Exit_Plan" and holdings_fault(pages[n]))]      # 1.19.3 [WHOLE-TABLE]
    plan = read_plan(ledger, local.date())
    if not plan["date"]:
        missing.append("_Daily_Plan")
    extra: Optional[Dict[str, Any]] = None
    qualified: Optional[Dict[str, Any]] = None                      # 1.18.0 [AGREE]
    if aligned:
        from scripts.daily_plan import snapshot_cash  # noqa: PLC0415
        more = held.get("more") or {}
        cash, cash_at = snapshot_cash(more.get(CASH_TAB) or [])
        extra = {"t10": read_top10(more.get(T10_TAB) or []), "v2": read_top10_v2(more.get(V2_TAB) or []),
                 "news": read_news_gate(more.get(NEWS_TAB) or [], now, more.get(NEWS_NAMES_TAB) or []), "cash": cash, "cash_at": cash_at,
                 "cash_src": "ledger" if cash is not None else "", "offers": read_offers(more.get(HR_TAB) or [])}
        if agree_on():                                              # 1.18.0 [AGREE]: judged after the final decisions
            qualified = read_qualified(more.get(T10_TAB) or [])
        if hold_align:                                              # 1.5.0
            extra.update(hold_align=True, pf=read_pf_main(more.get(PFD_TAB) or []),
                         pf2=read_pf_v2(more.get(PF2_TAB) or []))
        omode = owner_hold_mode()                                   # 1.14.0 [OWNER-HOLD]
        if omode != "off":
            owner_rows, owner_counts = read_owner_decisions(more.get(OWNER_TAB) or [])
            extra.update(owner=owner_rows, owner_mode=omode, today=local.date(),
                         owner_read=bool(more.get(OWNER_TAB)), owner_counts=owner_counts)
        exit_age = ages.get("Exit_Plan")                            # 1.13.0 [KEEP-DECISION]: no US close since the page
        extra["exit_quiet"] = bool(exit_age is not None and not us_close_between(
            now - _dt.timedelta(hours=exit_age), now))
        extra["exit_shut"] = us_shut_since(exit_page_at(pages["Exit_Plan"], now), now)       # 1.18.1 [CLOSED-MARKET]
    holdings, broker_note = read_holdings(pages["Exit_Plan"]), broker_unknown(pages["Exit_Plan"])
    if k["stop_word"] and extra is not None:                        # 1.15.0 [STOP-WORD]: the capture it was judged on
        extra["exit_cap_at"] = exit_capture_at(pages["Exit_Plan"])
    if extra is not None and offers_on():                           # 1.9.0: the offers registry
        if offers is None and own_book:
            from core import corporate_offers as _co  # noqa: PLC0415 - stdlib only
            offers = _co.load()
        extra["offer_book"] = offer_book(offers or [], [h["symbol"] for h in holdings], local.date())
    if aligned:                                                     # 1.3.0: the broker's own cash and orders
        if capture is None and own_book:
            from scripts import ibkr_capture  # noqa: PLC0415
            capture = ibkr_capture.latest(now, out=_out)
        broker = apply_capture(holdings, plan, capture, k["ibkr_max_h"], now)
        extra["broker"] = broker
        if broker["used"] and k["stop_word"]:                       # 1.15.0 [STOP-WORD]: the Exit Plan's own reading
            from scripts import exit_plan as _ep  # noqa: PLC0415
            extra["stop_ev"] = _ep.broker_evidence(capture, now, k["ibkr_max_h"], k["ibkr_session_max_h"])   # 1.16.1
        if broker["used"]:
            broker_note = ""                                        # the orders are known: each holding is checked
            if broker["cash"] is not None:                          # None: a reservation could not be priced
                extra.update({"cash": broker["cash"], "cash_at": "IBKR capture of %s Riyadh" % broker["at"],
                              "cash_src": "ibkr"})
            else:
                _out("IBKR cash not used: a working buy order has no limit price")
        else:
            _out("IBKR capture not used: %s" % broker["why"])
    d = build(holdings, plan, read_evidence(pages["Evidence_Board"]),
              read_consistency(pages["Consistency_Check"]), ages, k, missing, broker_note, extra)
    if k["stop_word"]:                                              # 1.15.0 [STOP-WORD]: counts only, no symbol
        _out("stop word (1.15.0, on): %s" % (stop_word_line(d)[0] or "the Exit Plan page carries no stop-check word: "
                                                                    "the Notes are this page's own reading"))
    cautioned = [p for p in plan.get("picks") or [] if p.get("status") == "OPEN" and p.get("qty") and caution_text(p)]
    if cautioned:                                                   # 1.17.0 [PLAN-CAUTION]: a count, no symbol
        _out("plan cautions (1.17.0): %d open pick(s) carry a wait or not-ready note of the plan's checks under test - "
             "said in the buy line" % len(cautioned))
    if extra is not None and extra.get("owner_mode"):               # 1.14.0 [OWNER-HOLD]: counts only, no symbol
        st = [h["owner"]["state"] for h in d["holdings"] if h.get("owner")]
        _out("owner decisions (%s): %s · %d row(s), %d ignored, %d symbol(s) whose newest row is not a hold · %d hold(s) "
             "in force, %d ended, %d past the loss limit" % (
                 extra["owner_mode"], "read" if extra.get("owner_read") else "tab missing or empty",
                 extra["owner_counts"]["rows"], extra["owner_counts"]["ignored"], extra["owner_counts"]["other"],
                 st.count("active"), st.count("ended"), st.count("lapsed")))
    for tab, page in (((T10_TAB, d["t10"]), (V2_TAB, d["v2"])) if aligned else ()):
        if not page.get("read"):                                    # say what was read, so a moved header is visible
            got = (held.get("more") or {}).get(tab) or []
            near = [" | ".join(_squash(c) for c in r if text(c))[:160] for r in got
                    if any(_squash(c) in ("Seat status", "Ticket SAR") for c in r)]
            _out("%s: no seats table found in %d row(s)%s" % (tab, len(got), "; nearest header: " + near[0] if near else ""))
    detail = log_detail()                                                            # 1.8.2 [LOG-PRIVACY]
    for i, a in enumerate(d["align"], 1):
        if detail:
            _out("ALIGN %-9s %-5s plan: %s | main: %s | v2: %s" % (a["symbol"], a["level"], a["plan"],
                                                                     log_text(a["main"]), log_text(a["v2"])))
        else:
            _out("align %d of %d: %s" % (i, len(d["align"]), a["level"]))
    if aligned:
        _out("news gate %s (%s) · cash %s (%s)" % (                  # no amount in the run log
            d["news"].get("verdict") or "not read", d["news"].get("at") or "-",
            "read" if d["cash"] is not None else "not read", d["cash_at"] or "-"))
    for i, s in enumerate(d["steps"], 1):
        if detail:
            _out("STEP %d %-9s %s | %s" % (i, s["symbol"], log_text(s["do"]), log_text(s["levels"])))
        else:
            _out("step %d of %d: %s" % (i, len(d["steps"]), _step_kind(s)))
    if not d["steps"]:
        _out("no step today")
    by_status: Dict[str, int] = {}
    for p in d["picks"]:
        by_status[p["status"]] = by_status.get(p["status"], 0) + 1
    _out("holdings %d · picks %d (%s) · pipeline %d · differences %d · old sources: %s · not read: %s" % (
        len(d["holdings"]), len(d["picks"]),
        (", ".join("%s %s" % (p["symbol"], p["status"]) for p in d["picks"]) if detail
         else ", ".join("%s %d" % (k_, n_) for k_, n_ in sorted(by_status.items()))) or "-",
        len(d["pipeline"]), len(d["issues"]), ", ".join(d["stale"]) or "none", ", ".join(d["missing"]) or "none"))
    d["final"] = final_decisions(d, k["stop_tol"]) if aligned and final_on() else []      # 1.6.0
    d["agree"] = (agreement(d["plan"], qualified, agree_blocks(d), list((d.get("t10") or {}).get("seats") or {}))
                  if qualified is not None else None)               # 1.18.0 [AGREE]
    d["agree_whole"] = bool(qualified and qualified["read"] and qualified["complete"])
    if d.get("agree") is not None:                                  # 1.18.0 [AGREE]: counts only, the log is public
        tally: Dict[str, int] = {}
        for a in d["agree"]:
            tally[a["reading"]] = tally.get(a["reading"], 0) + 1
        _out("agree: %d name(s) - %s" % (len(d["agree"]), ", ".join("%s %d" % kv for kv in sorted(tally.items())) or "none"))
    for i, r in enumerate(d["final"], 1):
        if detail:
            _out("FINAL %-9s %-13s rule: %s | analysis differs on: %s" % (r["symbol"], r["decision"], r["rule"],
                                                                         ", ".join(r["differs"]) or "none"))
        else:
            _out("final %d of %d: %s (rule: %s)" % (i, len(d["final"]), r["decision"], r["rule"]))
    pg = page_layout(d, local.strftime("%Y-%m-%d %H:%M"), local.strftime("%a %d %b %Y"), k)
    rows = pg.rows
    if dry_run:
        _out("dry run: %d page row(s) computed, nothing written" % len(rows))
        return 0
    preview = _env("TFB_TAP_PREVIEW").lower() in ("1", "true", "yes", "on")
    tab = PREVIEW_TAB if preview else TAB                           # a preview never touches the live page
    how = write_page(book, tab, pg, _env("TFB_TAP_STYLE", "on").lower() not in ("off", "0", "false", "no", "plain"),
                     retries, sleep, show=preview)
    hidden = [] if preview else hide_tabs(book, hide_list(_env("TFB_TAP_HIDE_TABS", DEFAULT_HIDE)) + [PREVIEW_TAB])
    _out("wrote the %s page (%d rows, %d step(s), %s)%s" % (tab, len(rows), len(d["steps"]), how,
                                                            "; hid " + ", ".join(hidden) if hidden else ""))
    if (d["final"] or (k.get("paper") and final_on())) and not preview:     # 1.6.0; 1.19.0: an empty result is written too: the one decision per stock, for every page
        try:
            from scripts.daily_plan import write_grid  # noqa: PLC0415
            body = final_rows(d["final"], local.strftime("%Y-%m-%d %H:%M"))
            with_retry(lambda: write_grid(book, FINAL_TAB, body, len(FINAL_HEAD), 60), retries, sleep,
                       "writing the final decisions")
            _out("wrote the %s tab (%d stock(s))" % (FINAL_TAB, len(d["final"])))
        except Exception as e:  # noqa: BLE001 - the page above already carries every decision
            if quota_error(e):
                raise
            print("::warning::Today Action Plan: the %s tab was not written (%s)" % (FINAL_TAB, type(e).__name__),
                  flush=True)
            _out("%s not written: %s: %s" % (FINAL_TAB, type(e).__name__, text(e)[:300]))
    if not preview and extra is not None and extra.get("owner_mode") and not extra.get("owner_read"):   # 1.14.0
        try:
            try:
                book.worksheet(OWNER_TAB)                           # there, but not read this run: leave it alone
            except Exception as e0:  # noqa: BLE001
                if type(e0).__name__ != "WorksheetNotFound":
                    raise
                ws = book.add_worksheet(title=OWNER_TAB, rows=300, cols=len(OWNER_HEAD))
                ws.update(values=[OWNER_HEAD], range_name="A1")
                _out("created the %s tab (header only)" % OWNER_TAB)
        except Exception as e:  # noqa: BLE001 - the plan stands without it
            if quota_error(e):
                raise
            _out("%s not created: %s" % (OWNER_TAB, type(e).__name__))
    if not preview:                                                 # 1.4.0: the run, kept for the dashboard
        from scripts import plan_archive  # noqa: PLC0415
        plan_archive.archive(archive_rows(d, now, plan_archive.run_id(now)), _out, session=bq_session)
        leave_receipt(d, ledger, now, book, capture, pages["Exit_Plan"])      # 1.20.0 [RECEIPT]
    return 0


def leave_receipt(d: Dict[str, Any], ledger: Sequence[Sequence[Any]], now: _dt.datetime, book: Any = None,
                  capture: Optional[Dict[str, Any]] = None, exit_page: Sequence[Sequence[Any]] = ()) -> None:
    """1.20.0 [RECEIPT]: the run as a file for scripts/decision_receipt.py: what this page read and decided, today's rows of the
    plan's ledger, the plan's own publication record and its producers' (three reads more) and the broker's capture with a digest. Never raises;
    never says a name or an amount."""
    path = _env("TFB_RECEIPT_OUT")
    if not path:
        return
    try:
        from scripts import decision_receipt as dr  # noqa: PLC0415
        from scripts import plan_publication  # noqa: PLC0415
        from scripts.daily_plan import _read  # noqa: PLC0415
        today = now.astimezone(RIYADH).date().isoformat()
        grid = [list(r) for n, r in enumerate(ledger) if n == 0 or (r and text(r[0])[:10] == today)]      # with its header, as the workbook gave it
        cap = {k: (capture or {}).get(k) for k in ("ok", "reason", "name", "as_of", "positions", "stops", "limits", "buys", "stops_unsure", "unread", "day_buys", "session_buys", "day_stops", "buys_unsure")}
        cap["sha256"] = dr.digest(dr.canonical(capture)) if capture and capture.get("ok") else None
        def tab(name: str, rng: str) -> List[List[Any]]:
            """Each of these is evidence of one thing: one that cannot be read takes nothing from the others."""
            try:
                return _read(book, name, rng) or []
            except Exception as e:  # noqa: BLE001
                _out("%s was not read for the decision receipt: %s" % (name, type(e).__name__))
                return []
        with open(path, "w", encoding="utf-8") as f:
            f.write(dr.canonical({"at": now.isoformat(), "version": __version__, "d": d, "ledger_grid": grid,
                                  "publication": tab(plan_publication.TAB, "A1:D60"), "capture": cap,
                                  "exit_page_sha256": plan_publication.page_sha(exit_page, "exit_plan"), "producers": {p: tab(plan_publication.producer_tab(p), "A1:C2") for p in ("exit_plan", "rebound_watch")}}))
        _out("left this run for the decision receipt (%d row(s) of the plan)" % max(0, len(grid) - 1))
    except Exception as e:  # noqa: BLE001 - the page is written; a receipt without this file is a technical one
        _out("the run was not left for the decision receipt: %s" % type(e).__name__)


def main(argv: Optional[Sequence[str]] = None, **kw) -> int:
    ap = argparse.ArgumentParser(description="TFB Today Action Plan (one page; copies the plan pages)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(list(argv) if argv is not None else None)
    return run_once(a.dry_run, **kw)


if __name__ == "__main__":
    sys.exit(main())
