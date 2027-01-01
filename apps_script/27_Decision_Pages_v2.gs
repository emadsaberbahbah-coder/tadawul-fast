/**
 * 27_Decision_Pages_v2.gs
 * Emad Bahbah Financial Advisor — Decision Pages v2 renderer
 * Version: 1.4.18 (2026-12-28)
 *   1.4.18: [FEED-GUARD] NOTHING ON THESE PAGES READS AS THE PLAN'S DECISION AFTER IT HAS CHANGED OR ENDED (the reviewer's
 *          rulings of 28 Dec 2026 on 28_Plan_Of_Record 1.0.3 and 31_Final_Decision_Column 1.7.0). Found in 1.4.17: (a) the
 *          time of the first row stood for the whole table, a time ahead of the clock had the age 0, another day passed
 *          within the limit, of two rows of a stock the last one won, and a word that is no decision was passed over; (b)
 *          both pages are built by slots and written as plain text: a BUY with its shares and its cost stayed on them until
 *          the next build, whatever the table said meanwhile. Now:
 *            - the decisions are read and checked by 31_Final_Decision_Column 1.7.0 itself (fdcReadSource_, fdcFeed_): one
 *              rule for every page, no copy of it here. Without that file, or with an older one, the pages say so and name
 *              no decision. PASTE FILE 31 FIRST. Its limit FDC_STALE_H counts; DP2_FINAL_MAX_H is no longer read. On top of
 *              it: Symbol, Decision and Do today are the columns A:C that it checks, and a heading that is read here twice, a
 *              BUY or a SELL without its instruction, or a number that is none withholds the whole table.
 *            - a decision belongs to a SECURITY (dp2SecKey_, a proven identity only): QQA and QQA.US are one share, QQA-B.US
 *              is another. Its lots are one position (shares, protective orders), and it has one instruction in ACTIONS TODAY
 *              and in an e-mail and one ticket on the seats, however many rows carry it: on its last seat, under the plan's own
 *              spelling, as today_action_plan reads this page back. A sale of a holding that this page cannot match to a row of
 *              its own is shown as such, and steps that do not fit into the five lines are counted.
 *            - the broker's orders count only by what their rows prove (dp2BrokerRows_, the rule of scripts/ibkr_capture.py 1.6.0,
 *              which it may exceed and never falls short of): the whole name (dp2BrokerKey_: its QQA B, QQA.B and QQA-B are
 *              QQA-B.US), a working status, shares that are left, one kind and one price, good till cancelled, and no second
 *              row that may be the same order. They come from a capture alone that is whole, dated and recent
 *              (dp2CaptureWhy_, the rule of parse()); the _IBKR_* tabs never stand in for one.
 *            - what does not add up stands before the plan's words for the security on every surface, VERIFY AT IBKR FIRST
 *              (dp2FinBroker_): the broker's side is not known; an order that may be of it and proves less; stops for more
 *              shares than are held; other shares at IBKR than in the ledger. Never 'place a stop' then, and no all-clear:
 *              only the plan's two plain sentences ask for nothing (its warning about too many stops was swallowed here
 *              before).
 *            - the plan writes its own page, Today_Action_Plan, before this table. A decision stands only while the two are of one
 *              mind (dp2FinPlan_: one run, one capture, the same symbol, decision and words line by line), whatever is known of
 *              the broker and on every market: else there is none. The guard of every cell and colour asks it too
 *              (dp2PlanGuard_: to the open end of the page), so a new page of the
 *              plan takes the old decisions off this one at once.
 *            - a step is repeated only beside the facts that it was decided on: the IBKR capture of this build has to be the
 *              one that the plan names. Two captures can carry one minute, so what the plan has read is compared as well, and
 *              before anything that is only in doubt (dp2StepClash_): the position, the stop of its Order status, the sale
 *              limits and the orders in doubt that its words count in, one by one; a position sold today that is still closed
 *              there, with no line beside it that may be more of it, and with each sale that is to be cancelled proven; for a
 *              purchase (dp2BuyClash_) its orders, size, price and stop, the sales beside it, or that nothing of it is there.
 *              Else its words, its size and its price are left out, the decision stays, and the page says what has moved. The
 *              last look before an e-mail asks the same capture, its age, the ledger and the plan's own page again.
 *            - the ledger of this build is asked on every market, with a capture or without (dp2LedgerClash_): the position of a
 *              sale or a holding, both parts of a half sale, that what was sold today still stands in it, that nothing of a
 *              purchase does. On other shares the step is not repeated either; what is not to be read there (dp2LedgerOpen_)
 *              proves nothing.
 *            - the stop cell asks for no stop that the plan itself warns of, and for none beside a whole sale (dp2NoStopNow_).
 *            - every text and number that rests on the decisions is a formula that shows it only while 31's check tab
 *              (_Decision_Check) says CURRENT and holds the very copy that this build has read (fdcGuards_): the chips, the
 *              lines of TODAY'S DECISIONS with their counts, a seat's status, Alloc SAR, Buy qty, Risk SAR and gain of a
 *              buy, its flag, the engine tile's sentence, the last column of ALL QUALIFIED, the Exit signal, the stop of
 *              record, the plan's lines of ACTIONS TODAY and the line that nothing is asked, 'SELL NOW signals open'.
 *              When anything of the table changes, or its validity ends, they read DECISION UNAVAILABLE - CHECK ACTION
 *              PLAN at once, with no script running, until the next build. What the page itself computes stays: the v2
 *              rule, the seats, the engine's sizing as analysis, the broker's orders.
 *            - the colours go with the words: one rule of the page greys every cell that reads UNAVAILABLE, a second one the
 *              cells whose colour alone said BUY or SELL.
 *            - this page's own stop is analysis and asks for nothing while the final decisions are on; every holding falls
 *              back to the same words, with a stop of record, without one, or without a row. A page that is BUILT without the
 *              decisions reads as one whose decisions have ended (chip, engine tile, ALL QUALIFIED, SELL NOW signals open).
 *            - a SELL e-mail goes out only when the table, read again inside the alert lock right before the sending, is
 *              still valid and the one of the build, file 31's check tab holds that copy and says CURRENT, and the clock
 *              after those reads is before its end; one that is held back uses up no cooldown. It carries the plan's words or
 *              none, never this page's own order.
 *          With DP2_FINAL = off the pages are the 1.4.17 ones, cell for cell. No seat, size, gate, stop, ledger or status
 *          changes. Added: dp2SecKey_, dp2FinRow_, dp2FinLit_, dp2FinLive_, dp2FinT_, dp2FinN_, dp2FinQuiet_, dp2FinLoose_,
 *          dp2FinOffRule_, dp2FinInk_, dp2FinStill_, dp2Put_, dp2FinalVerdict_,
 *          dp2OrderName_, dp2BrokerKey_, dp2OrderTerms_, dp2OrderCount_, dp2OrderDoubt_, dp2BrokerRows_, dp2PosBracket_,
 *          dp2Said_, dp2Amount_, dp2CaptureWhy_, dp2BrokerShare_, dp2PlanSaw_, dp2PlanGuard_, dp2FinPlan_, dp2BookId_, dp2Shares_, dp2LedgerOpen_,
 *          dp2PlanShares_, dp2LedgerOf_, dp2LedgerClash_, dp2NoStopNow_, dp2SaleWords_,
 *          dp2SaleWord_, dp2SameSales_, dp2StepClash_, dp2BuyClash_, dp2FinBroker_; gone: dp2FinalAgeH_, dp2FinalState_. Rollback: Project History -> 1.4.17.
 *   1.4.17: [INCEPTION-TWR] THE RETURN SINCE INCEPTION IS THE BROKER'S FIGURE OF ITS LAST DAY, NOT ONE TYPED IN OCTOBER
 *          (found in the review of the owner's workbook of 25 Dec 2026). The tile RETURN (TWR) of Portfolio_Decision_v2
 *          shows two figures: the return since the first day of _IBKR_NAV_History, computed from that tab, and
 *          'inception', read from the cell twr_inception_pct of _IBKR_Account. That tab was filled by hand on 17 Oct and
 *          nothing writes the cell, so the second figure stood still while the first one moved. _IBKR_NAV_History holds
 *          IBKR's cumulative return since inception itself (twr_cum_since_inception, written every day by
 *          scripts/ibkr_history.py and carried over IBKR's yearly reset), so its last row is the figure. No other cell,
 *          tile, chart, limit, gate, alert or e-mail changes and Top_10_Investments_v2 is untouched; _IBKR_Account keeps
 *          its other uses. Rollback: Project History -> 1.4.16.
 *   1.4.16: [EVIDENCE-REST] THE EVIDENCE TILE IS READ AGAINST THE REST OF THE LIST (owner, Wed 16 Dec 2026 16:13 Riyadh,
 *          on the tile '45.00% INVESTABLE hit rate ... since 2026-11-10: 26.3% (n 391) ... targets of the last 30 days:
 *          30.9% (n 947)': 'is learning curve going down?', then 'go with the best recommended possible way'). The
 *          tile counts the INVESTABLE calls whose price was higher at the target date, so it falls with the market:
 *          read that afternoon, the weekly rate went from 53-63% to 28-38% in the week the US index fell 8.6%, and
 *          the names without the label fell with it. The tile could not show whether the label still chose better.
 *          Script Property DP2_EVIDENCE_REST (default ON; 0 / off / false / no = the 1.4.15 page exactly; it reads the
 *          window of DP2_EVIDENCE_RECENT_DAYS and is off with it). Each of the tile's records of that window that
 *          carries a Realized ROI % is set beside the matured records WITHOUT the label in the same market (the
 *          symbol's suffix), horizon and target week (Monday to Sunday) - at least 5 of them, or the record is left
 *          out. The tile adds ' . against the rest of the list, like for like: <gap> pts (<reading>; n <records>[ of
 *          <the window's>], <names> names)': the share of the label's records that rose, less the mean share of
 *          their groups. The reading is a yardstick, not a test: 'within noise' while the gap is inside twice
 *          sqrt(p(1-p)/names), a name counted once because its records overlap; 'outside noise' beyond it; 'too few
 *          names to read' under 10 names. The MODEL EVIDENCE chart gains two bars (the label's matched records and
 *          the rest of the list) and its title says what like for like means. Display only: no rank, seat, size,
 *          gate, alert, e-mail or other cell changes, and Portfolio_Decision_v2 is untouched. PURE dp2MarketKey_,
 *          dp2WeekKey_, dp2EvidenceRestCore_, dp2EvidenceRestRead_, dp2EvidenceRestTxt_, dp2EvidenceRestCoreOk_;
 *          dp2EvidenceRestOn_. dp2SelfTest adds one line. Rollback: DP2_EVIDENCE_REST = off, or Project History ->
 *          1.4.15.
 *   1.4.15: [PICK-PLACE] A BUY OF THE PLAN IS SHOWN WHERE ITS NAME STANDS ON THE PAGE (owner, Sun 13 Dec 2026: 'this
 *          why the recommended is not showing in other investment pages'). The Today Action Plan's buy was the
 *          engine's 7th qualified name: the engine withholds a seat until a name has qualified on three days, the
 *          Daily Plan cuts its picks from ALL QUALIFIED without waiting for the seat. So the header read 'BUY' for a
 *          name that was not among the seats, and its row in ALL QUALIFIED read 'awaiting 1/3' with no word of the
 *          order. Script Property DP2_PICK_PLACE (default ON; 0 / off / false / no = the 1.4.14 page exactly). With
 *          the final decisions on and current: (a) the header's BUY line of a name without a seat ends 'no seat
 *          below yet: rank 7 in ALL QUALIFIED (awaiting confirmation (1/3 days)), marked FINAL: BUY there', or 'on
 *          none of this page's lists'; (b) the last column of ALL QUALIFIED is headed 'Final decision / why not
 *          selected / tags' and every row starts with its decision on Final_Decisions ('FINAL: BUY', 'FINAL:
 *          WATCH', 'FINAL: n/a' for a name without a row); (c) the '#', name and last cells of a BUY row are green
 *          and bold, of a SELL row red and bold. Display only: no seat, size, alert, e-mail, decision or other cell
 *          changes, Portfolio_Decision_v2 is untouched, and with the final decisions off or not current the page
 *          is the 1.4.14 page. PURE dp2PickPlaces_, dp2PickPlaceCoreOk_; dp2PickPlaceOn_; dp2FinalToday_ takes the
 *          places as a second argument. dp2SelfTest adds one line. Rollback: DP2_PICK_PLACE = off, or Project
 *          History -> 1.4.14.
 *   1.4.14: [STOP-CONTROL] THE BROKER-STOP LINE OF LIMITS AND GATES IS COUNTED FROM THE LEVELS (outside review R6 and
 *          the workbook review of Sun 13 Dec 2026: Portfolio_Decision_v2 read 'Broker stop >= dynamic stop on every
 *          lot, full quantity: pass' while lots had a working stop under this page's own stop). The line counted
 *          lots by their signal code, and a lot carries ONE code: STOP HIT, SELL NOW, STOP NEAR and a latched rule
 *          exit outrank RAISE STOP, and unread broker orders read HOLD, so such a lot was never counted. Script
 *          Property DP2_STOP_CONTROL (default ON; 0 / off / false / no = the 1.4.13 line exactly). For every lot
 *          with a dynamic stop the line now compares the stop that the lot's signal was given: under the page's
 *          stop by the RAISE STOP margin (DP2X.RAISE_MIN_PCT), no working stop, a stop on part of the lot and
 *          orders not read are each counted and named, as is a lot without a dynamic stop ('3 of 7 lot(s): 3 below
 *          it'). It reads 'pass' only when every lot was compared and none is open, and 'n/a' without an equity
 *          lot. With ONE DECISION PER STOCK on, the label reads 'v2 rule stop (analysis)' and an open line ends
 *          'analysis, no order': the stop of record is the Today Action Plan's and the line asks for nothing. A
 *          value over 34 characters wraps as every value of the panel does. No decision, action line, alert, e-mail
 *          or other cell changes. PURE dp2StopControlCore_, dp2StopControlCoreOk_; dp2StopControlOn_. dp2SelfTest
 *          adds one line. Rollback: DP2_STOP_CONTROL = off, or Project History -> 1.4.13.
 *   1.4.13: [PD-FOLLOW] PORTFOLIO_DECISION_V2 IS BUILT AGAIN WHEN PORTFOLIO_DECISION FINISHES AFTER IT (full review of
 *          Sun 6 Dec 2026: in a slot hour the v2 page can be built before that hour's Portfolio_Decision run has
 *          finished - the slot waits for the main page (Top_10_Investments) only - and it then shows the run before
 *          until the next slot, two hours later). Script Property DP2_PD_FOLLOW (default ON; 0 / off / false / no = the
 *          1.4.12 slots exactly). Under the slot trigger, once per slot: when Portfolio_Decision_v2 was built in the
 *          slot and Portfolio_Decision's status line (B2) then shows a FINISHED run ('Last run <time> | status: ok')
 *          later than the start of that build, the next tick builds Portfolio_Decision_v2 again - in the slot hour, or
 *          in the hour after it when that hour is no slot hour. The busy and claim rules of the slot stand (a running
 *          render or a v2 build under 7 minutes old makes it wait); the follow-up is recorded before it starts
 *          (DP2_SLOT_DONE 'follow') and the build start of each Portfolio_Decision_v2 slot build is kept ('pdAt'), so
 *          there is at most one follow-up per slot (10 a day with the default hours). The drawing-step limit and the
 *          run guard apply as to every slot build. Log line: 'rebuilt after the Portfolio_Decision run of HH:mm (the
 *          HH:mm build read the run before)'; no symbol and no amount. Portfolio_Decision's 'Last run' is read in the
 *          script's own time zone, as pdStatusLine_ writes it (Codex P2 on #1196). PURE dp2ZoneMsCore_,
 *          dp2RiyadhMsCore_, dp2OffsetMinCore_, dp2RiyadhHmCore_, dp2PdRunMsCore_, dp2PdFollowCore_, dp2PdFollowCoreOk_. dp2SlotStatus adds one line; dp2SelfTest's
 *          refresh-slots line also checks the follow rule. Nothing on either page changes. Rollback: DP2_PD_FOLLOW =
 *          off, or Project History -> 1.4.12.
 *   1.4.12: [RUN-GUARD] A PAGE IS CLEARED ONLY WHEN ITS DRAWING CAN FINISH, AND THE LAST STEP FITS THE LIMIT (review of
 *          the Apps Script project, Sat 5 Dec 2026: buildDecisionPagesV2 stopped at the 6-minute limit on 16 hourly
 *          runs from 1 to 5 Dec, 11.3% of its runs. The 1.4.11 step lines place each stop: 6 after both pages were
 *          done or skipped, in the stale-row flags step that no budget covered; 9 inside the run's first page, whose
 *          price-history step ended at 93-157 s against about 55 s on a normal run; 1 inside a second page that the
 *          run budget had admitted). Script Property DP2_RUN_GUARD (default ON; 0 / off / false / no = the 1.4.11
 *          run). In a 'both pages' run (the render-priority or run-budget path of buildDecisionPagesV2):
 *          (a) the run's first page clears and draws only when its drawing step starts by DP2_RUN_DRAW_START_MAX_S
 *              seconds (default 150; 30-330); the second page only when the time used plus its own longest recent
 *              drawing time (x 1.15; DP2X.DRAW_MS_DEFAULT while none is recorded) fits under DP2X.RUN_HARD_MS (330 s).
 *              Otherwise nothing on the page is cleared: the previous page stays, the page is stamped as tried (so the
 *              other page goes first at the next run, as after a failed page) and no build time is recorded. A run
 *              whose first page was kept builds no second page and no flags (a slow run). Each drawing time is
 *              recorded (DP2_PAGE_MS keys pd_draw / t10_draw, the last 5); each drawing writes a 'draw start' line.
 *          (b) the stale-row flags step (the live red-row rule on the four market pages) runs at most once every
 *              DP2X.FLAGS_EVERY_MS (6 h; Script Property DP2_FLAGS_AT = its last full pass), only when it starts by
 *              DP2X.FLAGS_START_MAX_MS (240 s), without the red-row count (the menu item still shows it), and checks
 *              no further market page once DP2X.RUN_HARD_MS is passed; one step line per market page.
 *          A page built from the menu, the slot trigger and the legacy order are unchanged. dp2SelfTest adds one
 *          line. Nothing on either page changes. Rollback: DP2_RUN_GUARD = off, or Project History -> 1.4.11.
 *   1.4.11: [STEP-LOG] A RUN THAT IS STOPPED SAYS WHERE IT WAS (full review of 30 Nov: of the 9 hourly runs after 1.4.10
 *          went live, the 02:40 run was still stopped at the 6-minute limit and the 04:40 run took 328 s, while the
 *          recorded page builds took 33-144 s; the stopped run's log held only 'Exceeded maximum execution time').
 *          Now each step of a run writes one console line with the seconds used so far: the run's start and path,
 *          each page's start, end or skip, the price-history download (a fetch of 20 s or more, and the total:
 *          names, fetched, cached) and a wait of 5 s or more for the bars cache lock. A stopped run's Cloud log then
 *          ends at the step it was in. No symbol and no amount is written. Script Property DP2_STEP_LOG = 0 / off /
 *          false / no = no lines. Nothing on either page changes.
 *          [OFFER-STOP] The 'Dyn stop' cell of a holding under a cash offer whose sale is manual read 'no broker stop
 *          - place <stop>' while its final decision (Today Action Plan 1.9.0) asks for no stop order. When the final
 *          row says 'no stop order is asked for', the cell reads 'no broker stop - none asked (cash offer, manual
 *          sale)'. PURE dp2FinalNoStop_.
 *   1.4.10: [RUN-BUDGET] THE SECOND PAGE STARTS ONLY WHEN IT CAN FINISH (full review of 29 Nov: buildDecisionPagesV2 ran
 *          past Apps Script's 6-minute limit on 15 of its hourly runs in 7 days, about 9.6%, 'Exceeded maximum
 *          execution time'). The second page started whenever the first had used under DP2X.RUN_SOFT_LIMIT_MS (4.5 min),
 *          so a first page of 4.4 min left 1.6 min for a page that takes longer, and the run was stopped mid-write.
 *          Now each page's build time is recorded (Script Property DP2_PAGE_MS, the last 5 per page) and the second page
 *          starts only when the time used plus its own longest recent build (x 1.15; 150 s while nothing is recorded)
 *          fits under DP2X.RUN_HARD_MS (330 s); otherwise it is skipped as before and, built longest ago, goes first
 *          at the next hourly run. PURE dp2BudgetAdmitCore_. With render priority off, buildDecisionPagesV2 now takes the
 *          same path without its yield, so the page built longest ago goes first there too and a skipped page is
 *          never starved (Codex P2 on #1123). Script Property DP2_RUN_BUDGET = 0 / off / false / no = the 1.4.9 rule
 *          (the 4.5-minute soft limit; with render priority off, Portfolio_Decision_v2 first). Nothing on either page
 *          changes.
 *   1.4.9: [ONE-WORD] THE ENGINE'S TILES NAME THEMSELVES (owner, Sun 29 Nov 2026 14:50 Riyadh: "there is recommdadtions
 *          of 2 investable symboles I need all pages to be alinged"). Top_10_Investments_v2 of 14:41 led with 'BUY 2
 *          TODAY' and the two orders of the Today Action Plan, and two tiles further down said the opposite: a red
 *          'Executable 0' (the engine's tickets: its feed HELD, fast-track sizing suspended) and 'Sizing preview only'
 *          with 'preview only - nothing executable today'. Now, while the final decisions are read (DP2_FINAL on and
 *          Final_Decisions current), dp2OneWordTiles_ (pure) relabels the first 'Engine tickets', adds "research
 *          sizing; today's orders: BUY n (above)" to its line and colours it amber when the engine's count is not the
 *          plan's buys (green when both size the same buys, navy when neither buys); the second reads "the engine's
 *          preview, not an order" instead of "nothing executable today" when the plan buys. Display only: the seats,
 *          the allocation, the stop rules and every value another page or script reads are unchanged. Script
 *          Property DP2_ONE_WORD = 0 / off / false / no = the 1.4.8 tiles.
 *   1.4.8: [EMPTY-FINISHED] A TOP 10 RENDER THAT FINISHED WITH NO SEAT IS THE LIVE BOARD (owner, Wed 25 Nov 2026 15:59
 *          Riyadh: Top_10_Investments_v2 built 15:42 still showed the 02:17:42 run although the main page held the
 *          15:22:11 run of the released sync 45602592475). Read at 16:05: Top_10_Investments read 'Last run 2026-11-25
 *          15:22:11 | status: ok | output: EMPTY | sheets pool 9727 rows', Selected 0 / 10, Scanned 9,727, Passed 0 -
 *          a render that ran to its end and seated nobody. The 1.4.1 [LAST-GOOD] rule read ANY board with no seat as a
 *          render Google stopped, so this page printed the 02:17:42 board, its status line, 'output HELD' and the
 *          amber 'did not finish' line. Now dp2T10LastGoodAction_ takes a second argument: with it, a board with no
 *          seat whose status reads 'status: ok' and 'output: EMPTY' (and not 'running') is read live; the copy still
 *          stands in for a board left 'running', in error or without a status. Script Property DP2_T10_EMPTY_LIVE =
 *          0 / off / false / no = the 1.4.7 rule; anything else, absent or unreadable = on. Display only: no gate,
 *          verdict, ticket, sizing, alert, order or broker call changes.
 *   1.4.7: [DIV-LOG] THE EXIT ENGINE READS THE LEDGER'S OWN DIVIDEND RECORD (full audit, Wed 25 Nov 2026 09:36
 *          Riyadh). The workbook exported that morning held, on _DP2_Exit_State, SUPN.US 'SELL NOW - stop 33.76 hit'
 *          with entry 35.45 and source 'yahoo (cached)', while the Exit Plan (entry 29.87, dividend-adjusted), the
 *          Today Action Plan and Final_Decisions read HOLD. Cause: the dividend adjustment (1.2.33, on since 1.4.0)
 *          takes its dividends from the chart's own events and from Dividend_Events; a CACHED history carries no
 *          events, and Dividend_Events lists only coming ex-dates, so the 8.13 USD special of 3 Nov reached neither
 *          source and the ex-dividend gap read as a stop hit. The ledger already records every dividend the lots
 *          were paid (_Dividend_Log, positive Amount/Share per symbol and ex-date). Now:
 *          - dp2DivLogFromValues_ (pure): _Dividend_Log -> { SYMBOL: [{ date, amount per share, currency }] } from
 *            the positive rows only (a tax row is negative), one entry per symbol and ex-date.
 *          - dp2ExitDivsFor_ takes it as a third source: an ex-date already listed (within DP2_EXIT_DIV_NEAR_D days)
 *            is not added twice; it must have arrived (<= today) and carry the quote's own currency (a blank log
 *            currency is never guessed). The net-of-tax rule of 1.4.5 then applies as before.
 *          - dp2CachedCcy_ (pure): the bars cache keeps no quote currency, so a cached history came back with a
 *            blank one, and a blank currency refused every dividend source in exactly the cached case this fixes
 *            (Codex review of PR #1079). A cached history now takes the currency its market fixes: a US listing
 *            USD (as the Stooq path already states), a .SR listing SAR; any other market stays blank, so no
 *            dividend is applied there (the 1.4.6 rule). Gated by DP2_DIV_LOG with the rest (off = blank, as before).
 *          On the SUPN lot this gives entry 29.89 and a stop in today's price terms (the Exit Plan's own figures),
 *          and STNG's 0.75 of 13 Nov is counted the same way. Script Property DP2_DIV_LOG = 0 / off / false / no =
 *          the 1.4.6 engine; anything else, absent or unreadable = on. Analysis only: the final decision (Final_
 *          Decisions) and the SELL e-mail rule of 1.4.0 are unchanged; no gate, ticket, sizing, order or broker call.
 *   1.4.6: [RETURN-COL] A HOLDING'S RETURN CELL COUNTS THE DIVIDENDS IT RECEIVED (owner, Thu 19 Nov 2026 10:04 Riyadh:
 *          "still in some pages I see that SUPN.US showing high loss but the impact of the dividends received is not
 *          effective ... check and solve that now and in the future as well"). The holdings table's 'Unreal.' cell
 *          printed the price-only loss of a lot that had been paid a large special dividend (-18.3%), and only the name
 *          cell, in small text, said the ledger's total return (-2.2%). The cell now carries the total for such a lot
 *          and the name cell names the price-only figure instead:
 *          - dp2LotReturn_ (pure): Total Return SAR over the lot's cost in SAR when the ledger lot carries dividends
 *            received; otherwise the 1.4.5 price-only figure, the same expression as before.
 *          - dp2ReturnNameTxt_ (pure): ' . with dividends <amount> <ccy> (ledger) . price only <p>%' for such a lot;
 *            otherwise the 1.4.4 text (dp2TotalReturnTxt_, unchanged).
 *          - the column is headed 'Return' (a fixed-income row already showed its return with coupons there).
 *          The figure is the ledger's own: _Portfolio_CostBasis 'Total Return SAR', which counts 'Dividends Recv' from
 *          _Dividend_Log, a tax row as its negative amount. Every future dividend reaches the cell the same way.
 *          Script Property DP2_RETURN_WITH_DIV: 0 / off / false / no = the 1.4.5 table; anything else, absent or
 *          unreadable = on. A lot without dividends shows the same figure as in 1.4.5. Analysis only: no gate,
 *          ticket, sizing, order or broker call reads it.
 *   1.4.5: [DIV-NET] A DIVIDEND COUNTS NET OF THE TAX RECORDED FOR IT (owner, Tue 17 Nov 2026 10:33 Riyadh, asked whether
 *          the entry should count a dividend net of the tax withheld: "go with the best option"). The exit engine cell
 *          lowered the entry by the whole dividend. A Saudi resident does not receive the whole dividend of a US
 *          company, so after a large special dividend the cell counted the gain and the break-even from a price the
 *          owner's cash never reached, while the name cell (1.4.4) showed the ledger's real return beside it. The Exit
 *          Plan (exit_plan 1.4.0) now counts such a dividend net; this page follows the same rule and the same record.
 *          The dividend log (_Dividend_Log, written by the portfolio ledger) carries the dividend as a positive Amount
 *          and the tax as a negative Amount for the same symbol and ex-date. dp2DivTaxFromValues_ (pure) reads the kept
 *          share per symbol and ex-date, only from 50% up to 99.5%; dp2ExitDivsNet_ (pure) scales a dividend the lot
 *          was paid (ex-date after the purchase) whose log ex-date lies within DP2_EXIT_DIV_NEAR_D days; the engine
 *          cell reads 'dividend-adjusted (<gross> ex <date>, net of <p>% tax (dividend log))'. A dividend with no tax
 *          row stays gross: nothing is guessed from the listing. Script Property DP2_DIV_NET: 0 / off / false / no =
 *          the 1.4.4 cells; anything else, absent or unreadable = on. With no tax row in the log every cell is the
 *          1.4.4 one. Analysis only, as before: no gate, ticket, sizing, order or broker call reads it.
 *   1.4.4: [PLAN-ACCEPT / TOTAL-RETURN / EVIDENCE-RECENT] THREE CELLS THAT MISLED (owner, Tue 17 Nov 2026 09:44 Riyadh:
 *          "be sure that correct information is provided ... avoid misleading and inconsistent recommendation
 *          delivery"). Read that morning on one holding's row and on the Model evidence tile:
 *          (a) the Exit signal cell read 'FINAL: HOLD' and the Today Action Plan asked for nothing, while the 'Dyn stop'
 *              cell read 'broker <x> - raise to <y>' for a broker stop a few cents under the stop of record. The plan
 *              accepts a broker stop inside its own tolerance; this page compared to half a cent. When the final row is
 *              a HOLD that asks for no stop change (dp2FinalHoldsStop_, pure: no 'raise', 'place' or 'verify' in its
 *              words), a working broker stop under the stop of record now reads 'broker <x> - accepted by the plan
 *              (<p>% under the stop of record)'. A row that says raise, place or verify, a stop on part of the position
 *              and a missing stop read as in 1.4.3.
 *          (b) the 'Unreal.' cell showed the price loss of a lot that had been paid a large cash dividend, with no sign
 *              of the dividend. A lot whose ledger row carries Dividends Recv now adds to its name cell ' . total return
 *              <p>% with dividends <amount> <ccy> (ledger)' (dp2TotalReturnTxt_, pure: the ledger's Total Return SAR
 *              over the lot's cost). The figure is the ledger's own; the 'Unreal.' cell is unchanged.
 *          (c) the Model evidence tile is an all-time average, so it could not show why it falls day after day. It adds
 *              ' . targets of the last <N> days: <rate> (n <records>)' - the same WIN / LOSS count for the INVESTABLE
 *              records whose 'Target Date (Riyadh)' lies in the last N days. Script Property DP2_EVIDENCE_RECENT_DAYS:
 *              absent or unreadable = 30; 1 to 365 = that many days; 0 / off / false / no = the 1.4.3 tile.
 *          With DP2_EVIDENCE_RECENT_DAYS = off, no lot with dividends and no broker stop under the stop of record, every
 *          cell is the 1.4.3 one. No gate, ticket, sizing, order or broker call reads any of it.
 *   1.4.3: [STOP-OF-RECORD] ONE STOP PER HOLDING ON PORTFOLIO_DECISION_v2 (owner, Mon 16 Nov 2026 14:19 Riyadh: "check
 *          ... consistent outcome and recommendations ... or still some alignments need to be done"). Read at 14:25: the
 *          Exit signal cell of a holding read 'FINAL: HOLD' while the 'Dyn stop' cell beside it showed this page's own
 *          trailing stop with an arrow telling the owner to raise the broker stop to a level the decision of record
 *          (the Exit Plan's stop, already working at IBKR) does not ask for; another holding showed three stops on
 *          three pages. With the final decisions on and a stop on the symbol's Final_Decisions row, the cell now reads
 *          (dp2StopOfRecordText_, pure; invented figures):
 *            '9.50 (-5.0%) stop of record' / 'broker 9.50 - in place' (or 'broker 9.20 - raise to 9.50', 'no broker
 *            stop - place 9.50', 'broker orders not read', 'broker 9.50 on 40 of 100 sh only') / 'v2 rule 9.80
 *            (analysis)'. A final row that says to verify before any change gets the levels with 'verify first', never
 *            a raise or place instruction.
 *          The arrow appears only when the broker stop is below the stop of record. No final row or no stop on it (or
 *          DP2_FINAL off) = the 1.4.2 cell. Also: a final HOLD whose words end 'nothing to change.' (today_action_plan
 *          1.6.2: the broker already carries the raised stop) is not listed under ACTIONS TODAY.
 *   1.4.2: [STATUS-LINE] THE STATUS ROW OF TOP_10_INVESTMENTS_v2 IS ONE SHORT LINE (owner, Mon 16 Nov 2026 11:23 Riyadh:
 *          "review and improve"). Row 3 copied the main page's whole status line - 600 to 900 characters of tokens
 *          (pool, route, builder, epoch, earnings, SelLog ...) in 8-point type - so the facts that matter (when the board
 *          was rendered, did it finish, is the source verified, how many tickets) were not readable. Now
 *          dp2StatusShortCore_ (pure) reads them out of that line: 'Status: Last run <time> . status <x> . output <X> .
 *          source verified | withheld (<reason>) . <n> executable . <n> held by the ticket guard . <s> s', plus, when the
 *          main page kept its board after a render that ran out of time (16_Decision_Top10 1.30.0), ' - a later render
 *          (<HH:MM>) ran out of time at <s> s; this board was kept'. The full line goes to the cell's note. The row still
 *          starts 'Status: Last run <time>', so readers keyed on that text (scripts/consistency_check.py C3) read the same
 *          time. A line that does not start 'Last run <time> | status:' is shown whole, as before. Script Property
 *          DP2_STATUS_SHORT = 0 / off / false / no = the 1.4.1 row.
 *   1.4.1: TOP_10_INVESTMENTS_v2 NEVER EMPTY, AND IT LEADS WITH TODAY'S DECISIONS (owner, Mon 16 Nov 2026 09:55 Riyadh:
 *          "Top_10_Investments_v2 is not ok, please review and improve"). Read at 09:56: the page built at 09:53 showed
 *          SEATS 0, MERIT-QUALIFIED 0, EXECUTABLE 0 under a green EXECUTABLE chip, and no word of the three buys of the
 *          day. Cause: the cockpit render of Top_10_Investments that started 08:44 was stopped by Google at the 6-minute
 *          limit after it had cleared the board, so the main page held only its panel and KPIs ('status: running...')
 *          and this page mirrored the empty board. Now:
 *          (a) [LAST-GOOD] every read of a finished render (seats present, status not 'running') keeps a copy of
 *              Top_10_Investments in the hidden tab _DP2_T10_LastGood; when the main page holds no seats, both v2 pages
 *              read that copy and say so in an amber line ('SEATS FROM THE LAST FINISHED RENDER ...'), naming the
 *              render that did not finish. Script Property DP2_T10_LAST_GOOD = 0 / off / false / no = the 1.4.0 reader.
 *          (b) [TODAY] with the final decisions on (DP2_FINAL), the header chip reads the day's decision - 'BUY n TODAY'
 *              or 'NO NEW BUY TODAY' - instead of the feed state (which moves to the right of the title bar), and a
 *              TODAY'S DECISIONS block under the status lines lists every BUY and SELL of Final_Decisions with its
 *              instruction, and the HOLD / WATCH / DO NOT INVEST names. A buy that is not a Top 10 seat (16 Nov: GTY.US)
 *              is on the page.
 *          (c) a seat whose final decision is BUY is the plan's order: its columns read 'Alloc SAR' / 'Buy qty' and it is
 *              not flagged 'preview . not a ticket' (16 Nov: MBIN.US read FINAL: BUY and 'preview only, not a ticket').
 *          Rollback: Project History -> 1.4.0, or DP2_T10_LAST_GOOD = off (a) and DP2_FINAL = off (b, c).
 *   1.4.0: ONE DECISION PER STOCK (owner, Mon 16 Nov 2026 01:01 Riyadh: "different pages ... in the end they should
 *          provide the same recommendations ... the final decision should be one decision buy hold sale or watchlist or
 *          don't invest"). On 16 Nov this page read SELL NOW on SUPN.US ('stop 33.76 hit') while the Exit Plan and
 *          the Today Action Plan read HOLD: the trailing rule here ran on prices not adjusted for the 8.13 USD special
 *          dividend of 3 Nov (the 1.2.33 adjustment was off by default). Now:
 *          (a) [ONE-DECISION] both pages read the Final_Decisions tab that the Today Action Plan (today_action_plan
 *              1.6.0) writes on every run - one decision per stock: SELL / BUY / HOLD / WATCH / DO NOT INVEST. The
 *              holdings' 'Exit signal' cell reads 'FINAL: <decision> (Today Action Plan) . v2 rule: <this page's own
 *              rule>'; ACTIONS TODAY lists the final decision's step, and the page's own exit, SWITCH and CHECK lines
 *              are no longer actions (they stay in the row as analysis). A SELL e-mail goes out only when the final
 *              decision is SELL. On Top_10_Investments_v2 the 'Seat status' starts with the final decision; 'Alloc
 *              SAR' / 'Buy qty' show the plan's order on a BUY and are empty otherwise (the engine sizing moves to
 *              Flags as analysis). A Final_Decisions table older than DP2_FINAL_MAX_H hours (6; 1-48), missing or
 *              unreadable reads 'FINAL: n/a (why)' and still gives no order. Script Property DP2_FINAL = 0 / off /
 *              false / no restores the 1.3.1 pages exactly.
 *          (b) the 1.2.33 history checks (DP2_EXIT_SANITY) are ON unless the property reads 0 / off / false / no, so
 *              an ex-dividend gap is no longer a stop hit by default.
 *          Rollback: Project History -> 1.3.1, or DP2_FINAL = off and DP2_EXIT_SANITY = off.
 *   1.3.1: A SLOT LEFT UNFINISHED GOES ON IN THE NEXT HOUR (first slot, Wed 11 Nov 2026 17:00 Riyadh): the main page did
 *          not render in the 17:00 hour (its last render 15:31), so the slot waited for minute 40 and its ticks had room
 *          for one page: Portfolio_Decision_v2 was built at 17:50, Top_10_Investments_v2 not at all. [SLOT-CARRY]: in an
 *          hour that is not a slot hour, dp2SlotTick goes on with the slot of the hour before when that slot still has a
 *          page to build with tries left (DP2_SLOT_DONE); the build waits for no main-page render, and the rules on a
 *          running decision render, a fresh slot claim and the 2 tries per page stand. Its log reads 'carried over from
 *          the HH:00 slot'. Without the slot trigger nothing changes; inside a slot hour every tick is that of 1.3.0.
 *          dp2SelfTest's refresh-slots line also checks the carry rule. Rollback: Project History -> 1.3.0.
 *   1.3.0: THE V2 PAGES ON A DAILY SCHEDULE, ONE PAGE PER EXECUTION (owner, Wed 11 Nov 2026 14:15 Riyadh: both v2 pages
 *          10 times a day or more). Until 10 Nov the hourly buildDecisionPagesV2 built both pages in one execution: 15
 *          of its runs stopped at the 6-minute limit (7-10 Nov), a run stopped while drawing left its page blank, and it
 *          ran beside the cockpit render. [REFRESH-SLOTS]: dp2InstallSlotTrigger (menu 'Install v2 refresh slots')
 *          installs ONE time trigger, dp2SlotTick every 10 minutes, and removes the hourly one. In each slot hour (Script
 *          Property DP2_REFRESH_HOURS, Riyadh hours; default 7,9,11,13,15,17,19,21,23,0 = 10 a day; 'off' = none) each
 *          page is built once, ONE page per execution, the page built longest ago first: after the main page's render of
 *          that hour has finished (its status line 'Last run <that hour> | status: ok'), or from minute 40 when there is
 *          none; never while a Top_10 / Portfolio_Decision render runs (the 1.2.34 marker or claim) or another slot build
 *          is under 7 minutes old (DP2_SLOT_CLAIM); at most 2 tries per page and slot (DP2_SLOT_DONE). A slot build that
 *          reaches its drawing step after DP2_SLOT_DRAW_START_MAX_S seconds (150; 30-330) clears nothing: the previous
 *          page stays and the next tick tries again. dp2SlotStatus reports the schedule; dp2InstallTrigger removes the
 *          slot trigger. Without the slot trigger nothing changes: every page, cell, call and return value of 1.2.36
 *          (dp2SelfTest adds one line while the slot trigger is installed). Rollback: menu 'Remove v2 refresh slots', or
 *          Project History -> 1.2.36.
 *   1.2.36: THE EVIDENCE TILE SHOWS WHAT THE RULE CHANGE DID (owner, Mon 9 Nov 2026 11:44 Riyadh: 'MODEL EVIDENCE 48.70%
 *           INVESTABLE hit rate, matured records - still our system is less than 49% I need to improve it between 60% -55%
 *           at least'). The tile pools every matured Performance_Log WIN / LOSS record since June, so the engine rule that
 *           answers it (data_engine_v2 5.160.0 [EVIDENCE-COHORT]: overall score floor 70, and a Tadawul name whose
 *           forecast confidence is 0.75 or more is no longer INVESTABLE - 58.8% on the same matured records, 48.7% today)
 *           cannot move that figure for months. Script Property DP2_EVIDENCE_SINCE (default OFF = the 1.2.35 pages byte for
 *           byte) = 'YYYY-MM-DD' or 'YYYY-MM-DD HH:MM' (Riyadh time, compared with each record's 'Date Recorded (Riyadh)';
 *           anything else reads off): Top_10_Investments_v2's Model evidence tile adds ' . since <when>: <rate> (n <records>)'
 *           - or ' . since <when>: none matured yet' - for the INVESTABLE records made at or after that time, and the
 *           MODEL EVIDENCE chart adds the bar 'INVESTABLE since <when> (n N)' under the INVESTABLE bar once one of them has
 *           matured. The all-time figure and every other bar are unchanged. dp2SelfTest adds one line while the gate is on.
 *           Read once per execution; a property fault reads off. No gate, ticket, sizing, alert, order or broker call
 *           changes. Rollback: delete the property, or Project History -> 1.2.35.
 *   1.2.35: ONE STOP RULE FOR EVERY NEW TICKET (owner decision B6, Sun 8 Nov 2026): a replay of 269 Top-10 entries
 *           (2 Sep - 4 Nov, tfb_archive.v_board_episodes + symbol_bars_daily) put the 2xATR fixed stop at mean -0.60%,
 *           median -1.65%, 42% stopped and 10.4% stopped within 3 sessions (3 of the 6 November entries); -8% hard +
 *           a 45-session time stop had the same mean, the best median (+0.06%) and win rate (50.6%) and 23% stopped.
 *           The owner chose it as the one rule; the cockpit's tickets already carry it (Render TFB_OPP_STOP_VOL_MULT=0,
 *           every stop 8% under the price). This page's exit engine still trailed 2xATR under the highest close and
 *           would have advised 'RAISE STOP' over the -8% stop on the first new lot. Script Property DP2_STOP_RULE
 *           (default OFF = the 1.2.34 engine byte for byte): 'fixed' (or 'fixed:YYYY-MM-DD'; default start 2026-11-08)
 *           -> a lot entered on/after the start date replays a FIXED stop DP2X.FIXED_STOP_PCT (8) % under its entry
 *           (no trailing, no breakeven lock, no profit-protection exit) plus a time stop DP2X.TIME_STOP_SESSIONS (45)
 *           sessions after the entry bar, an exit episode that latches like a stop touch ('SELL - rule exit ... (time
 *           stop, 45 sessions held ...)'); older lots keep the trailing rule; Top_10_Investments_v2 seats show the
 *           initial stop 8% under the price. The texts name the fixed rule. dp2SelfTest adds one line while the gate is
 *           on. Rollback: delete the property.
 *   1.2.34: THE SECOND PAGE IS NEVER STARVED AND A STOPPED RENDER IS NAMED (owner review, Thu 5 Nov 2026 01:48 Riyadh):
 *           Top_10_Investments_v2 still read 'Status: Last run 2026-11-05 00:03:55 | status: running...' at 01:48. The
 *           hourly buildDecisionPagesV2 always built Portfolio_Decision_v2 first and skipped this page whenever that
 *           one alone used DP2X.RUN_SOFT_LIMIT_MS (about 329 s on 4 Nov), so the page kept the snapshot it took while a
 *           cockpit render was running - a render Apps Script then stopped at its 6-minute limit. The same hourly
 *           build ran beside the decision chain's renders and the Plan of Record refresh, the contention that stopped
 *           the Top_10 renders of sync run 41901407829. Script Property TFB_RENDER_PRIORITY (default OFF; 1 / on /
 *           true / yes; shared with 26_Decision_Chain 1.0.5 and 28_Plan_Of_Record 1.0.1), gate on:
 *           (a) buildDecisionPagesV2 yields - writes no page, returns {yielded: true} - while a Top_10 /
 *               Portfolio_Decision render runs (the cockpit marker DT10_RUN_MARKER or the decision chain claim is
 *               younger than 7 minutes);
 *           (b) it builds the page built longest ago first (Script Property DP2_LAST_BUILT {pd, t10}, epoch ms; a page
 *               never stamped counts as oldest; no stamps keep the v1.2.33 order) and the other only inside
 *               RUN_SOFT_LIMIT_MS; a page that throws is stamped too, the other page is still built and the first
 *               error is rethrown, so one failing page cannot starve the other; a short (six-month) fetch for a
 *               seat keeps the older cached bars of the same symbol (dp2RpKeepOlder_), so building Top_10 first never
 *               truncates the history a holding's exit replay needs, and a cached entry is no longer cut to
 *               KEEP_BARS at every cache write (dp2RpKeepLengths_; Codex P2 on PR #920);
 *           (c) Top_10_Investments_v2 prints its own build time and, when the cockpit status it copies reads
 *               'running', says whether that render is in progress (started under 7 minutes ago) or did not finish.
 *           Gate off: one property read per execution and nothing else - every page, cell, call, toast and return
 *           value of v1.2.33. No gate, verdict, ticket, sizing, alert, order or broker call changes. Rollback:
 *           TFB_RENDER_PRIORITY off (all three files) or Project History -> 1.2.33 (this file only).
 *   1.2.33: AN EXIT SIGNAL NEEDS THE LOT'S OWN PRICES (owner portfolio, Tue 3 Nov 2026 16:15 Riyadh, dp2ExitStatus:
 *           'SUPN.US . SELL NOW -- stop 38.32 hit . last 36.28 . dyn stop 38.32 . high 41.92'). IBKR moved the 95 INDV
 *           shares (bought 2 Nov at 35.45) to the new contract SUPN (Supernus Inc) and the ledger row was renamed
 *           SUPN.US, but the chart key SUPN and the feed's SUPN.US still carried the OLD Supernus Pharmaceuticals line
 *           (41.92 on 2 Nov). The replay took that line's 2 Nov close as the highest close since the entry, its 2 x ATR
 *           trail (38.32) as the stop and the price of the shares actually held (36.28) as the last: STOP_HIT, an
 *           immediate SELL NOW e-mail once the alerts are on. The same day the shares went ex-dividend 8.13 USD (a
 *           special, about 22 % of the price): even a correct history would have read the ex-dividend price (30.00
 *           pre-market) as a stop hit. Now, with Script Property DP2_EXIT_SANITY = 1 / on / true / yes (default OFF:
 *           absent, blank or any other word = the 1.2.32 engine byte for byte), on Portfolio_Decision_v2:
 *           (a) dp2ExitAnchorMiss_ (pure): the first bar on or after the lot's entry date (within 5 days) must hold the
 *           entry price inside its low-high range widened by 8 %. A history of another listing (a ticker change),
 *           another unit (GBp vs GBP) or a split the ledger does not carry fails: the lot gets no exit signal and no
 *           alert ('HOLD -- exit engine n/a'), its engine cell says why and a CHECK action names the bar and the entry.
 *           (b) dp2ExitDivAdjust_ (pure): cash dividends inside the history are back-adjusted (every bar before an
 *           ex-date x (1 - amount / the cum-dividend close), the entry too when the lot was bought before the
 *           ex-date), so an ex-dividend gap is not a fall and the stop stays in today's price terms. The amounts come
 *           from the chart's own dividend events (the Yahoo request adds events=div) and, for an ex-date the chart
 *           does not list yet, from the Dividend_Events row of the same symbol in the quote's own currency
 *           (calendar_sync TFB_CAL_DIVIDENDS). The engine cell names each adjustment ('dividend-adjusted (8.13 ex
 *           2026-11-03)'). dp2SelfTest adds one line while the gate is on. Nothing else changes: no number on the
 *           board, no gate, ticket, order or broker call. Rollback: delete DP2_EXIT_SANITY, or Project History ->
 *           1.2.32.
 *   1.2.32: A PREVIEW READS AS A PREVIEW (owner, Tue 3 Nov 2026 12:14 Riyadh: 'my top 10 investment page 2 showing that
 *           there is cash allocated to symbols but the page at top showing red no execution'). On 3 Nov the release of
 *           run 41566014627 was withdrawn at 10:08 and the cockpit finished WITHHELD (Executable 0); Top_10_Investments_v2
 *           then sized the active seats with the research water-fill and printed each seat's 'Alloc SAR' / 'Buy qty' in
 *           bold green under the red NOT ACTIONABLE header. 1.2.26 greyed the Allocated tile only; the seat table, its
 *           section line and the ALLOCATION block still read like tickets. Now, with Script Property DP2_PREVIEW_LABEL =
 *           1 / on / true / yes (default OFF: absent, blank or any other word = the 1.2.31 page byte for byte), a page
 *           that cannot be acted on -- no engine ticket on the board, or the release is not live (EXPIRED, SYNC RUNNING,
 *           NOT ACTIONABLE): dp2PreviewWhy_, pure -- labels its sizing as a preview: the seat columns read 'Preview SAR' /
 *           'Preview qty', a sized seat's cells are grey italic (not bold green) and its Flags start 'preview . not a
 *           ticket', the SEATS line starts 'PREVIEW ONLY -- not tickets (<why>).' and the ALLOCATION block title reads
 *           'SIZING PREVIEW (not tickets) -- ..' (research mirror) or 'ENGINE TICKETS NOT LIVE (<why>) -- ..' (an engine
 *           board whose release is no longer live). A live EXECUTABLE release with engine tickets is unchanged; no
 *           number, seat, class, tile, chart, gate, ticket, order or broker call changes. DP2_COHORT_LEGACY keeps the
 *           1.2.30 page whatever this property says. Rollback: delete DP2_PREVIEW_LABEL, or Project History -> 1.2.31.
 *   1.2.31: THE MIRROR SIZES WHAT THE ENGINE SIZES (owner review, Mon 2 Nov 2026, the 09:24 build of the 08:49 cockpit:
 *           'there is no allocation but the investment page top 10 show FEED ACTIONABLE - EXECUTABLE ... 6 EXECUTABLE
 *           TICKETS + 1 RESEARCH (NO ALLOCATION) + 3 GRACE-HELD (NO PLAN TODAY)'). Top_10_Investments_v2 read EXECUTABLE 6
 *           beside ALLOCATED (RESEARCH) 0 SAR '0 of 0 plans funded', the header 'SEATS - 10 . 0 plans . 3 grace-held',
 *           'grace-held . not sized' on every seat (the six engine tickets included) and 'Plans in the sizing cohort: 0 -
 *           none (no fast-track seats)'. Cause: since 1.2.0 the research mirror took its sizing cohort from /FAST-TRACK/,
 *           but the cockpit's strict stability mode (16_Decision_Top10, B2 'stab[strict]') SUSPENDS sizing on FAST-TRACK
 *           seats and the engine funds the ACTIVE ones - the mirror sized exactly the seats the engine does not size and
 *           labelled the funded ones grace-held. Now one pure helper, dp2SeatClass_, reads each seat the way the cockpit
 *           counts it (dt10TicketClasses_ / dt10HeldSeatReason_ precedence): engine (Ticket SAR > 0) > grace (Stability
 *           GRACE..) > suspended (FAST-TRACK under stab[strict], or 'sizing suspended') > research (Funds From 'Held ..'
 *           - 16_Decision_Top10 v1.20.0 earnings / owner rule / ticket cap - or 'Research ..' while the board carries an
 *           engine ticket; the cockpit writes that label on EVERY unfunded seat, so on a board without one it says
 *           nothing about the seat) > active. dp2Cohort_ picks the sizing cohort once per Top_10 read: a board with any
 *           engine ticket is MIRRORED ticket for ticket (dp2Allocate_ mode 'engine': alloc = Ticket SAR, qty = Shares, no
 *           re-sizing, no research needs or rotation over the engine's tickets); a board without one sizes the 'active'
 *           seats (FAST-TRACK only when the cockpit is not strict) by the unchanged conviction water-fill. Surfaces: the
 *           SEATS header ('SEATS - 10 . 6 engine tickets . 1 research . 3 grace-held', or '. N plans .' on the research
 *           mirror), one class flag per seat ('engine ticket' / 'research . not sized (<Funds From>)' / 'grace-held . not
 *           sized' / 'fast-track . sizing suspended (strict)' / 'not funded by the engine'), the status colour (navy =
 *           engine / active), the Held seats tile ('A active . F fast-track . G grace-held'), the funnel stage 'Seats ->
 *           plans', the ALLOCATION block ('Engine tickets: N . X SAR (feed ..)', the basis named on the cohort row), and
 *           Portfolio_Decision_v2 action 3: on a live EXECUTABLE feed with engine tickets it states 'Board: N engine
 *           tickets (X SAR, feed valid until HH:MM). S-1 gate .. - the tickets are not S-1 authorised; size under your
 *           interim rule (1-2 tickets).' instead of 'No board-originated capital .. stays Tranche 0' (the two pages
 *           contradicted each other). Review finding (Codex P1 on #896): the IBKR capture rows took an order's TOTAL
 *           quantity as its coverage, so a partly filled stop overstated the protected shares and suppressed the
 *           place-a-stop advice; coverage is now the remaining quantity (dp2CoverQty_, capped at the total). Display /
 *           research only: nothing sizes a seat the engine did not fund, the Executable count is untouched, no gate,
 *           ticket, order or broker call. Kill switch: Script Property DP2_COHORT_LEGACY = 1 / on / true / yes restores
 *           the 1.2.30 behaviour of every line touched here (cohort, wording and the coverage quantity).
 *           Rollback: the property, or Project History -> 1.2.30 / 1.2.28.
 *   1.2.30 (prepared 28 Oct 2026, never installed - the live file was still 1.2.28 on 2 Nov; installed with 1.2.31 as the
 *           eleven steps of that day's sheet, unchanged): certification expires with its evidence (IBKR capture + 14 min,
 *           measured when the page is built) and needs a live EXECUTABLE feed for the same run and a Portfolio_Decision
 *           status of ok; the header shows the page build time and the decision time separately.
 *   1.2.29 (D4; prepared 28 Oct 2026 with 1.2.30, never installed): an order the IBKR capture still lists as working with
 *           remaining shares counts as working even when IBKR labels it REPLACED (edited order). Rollback: Project History
 *           -> 1.2.28.
 *   1.2.28: THE FEED CHIP SAYS WHY (owner question 26 Oct 13:27: 'NOT ACTIONABLE again?'). The pages read the release
 *           vocabulary of release_decision_feed.py as if it were the old ACTIONABLE one: a valid EXECUTABLE feed rendered
 *           amber on the T10 chip and red on the PD 'Feed / S-1' KPI and LIMITS row; an EXECUTABLE value past its
 *           expires= stamp (11:10 on 26 Oct) still read EXECUTABLE at 11:33; and the supersede downgrade a new sync
 *           writes at its start ('NOT_ACTIONABLE(final_publication) | run=N | .. | superseded_by_run=M.A', 13:16 on
 *           26 Oct) read as a red NOT ACTIONABLE with the raw token 'final_publication'. dp2ParseFeed_ also reads
 *           expires= and superseded_by_run= now, and one helper dp2FeedView_ labels every feed surface on both pages:
 *           EXECUTABLE (green, 'valid until HH:MM'), EXPIRED (amber, past expires=), SYNC RUNNING (amber, 'a new sync
 *           (run M) withdrew run N by design'), NOT ACTIONABLE (red, blocker and reasons as before). Display only; the
 *           cockpit, the release and every gate are untouched.
 *   1.2.27: CHARTS WITH INFORMATION + TWO DATA-QUALITY FIXES (owner request 26 Oct). (a) dp2Chart_ passes every
 *           option through except chartArea: a 28-chart probe on a scratch sheet (26 Oct 11:06) showed chartArea alone
 *           blanks the renderer, while title, subtitle, axis titles, min/max, gridlines, text styles, data labels
 *           (series dataLabel), legend, is3D and pieHole all render; axis number formats follow the data cells, so
 *           dp2ChartData_ takes a number format. Every chart now carries a title; bars carry their values; the
 *           funnel carries the stage counts as its subtitle; Composition of NAV and the Global_Markets investability
 *           mix are 3-D pies (Sheets offers 3-D for pies only; bars cannot be 3-D); sector weights vs the cap and the
 *           audited-pool gates are their own bar charts beside the pies. (b) The 'ibkr evidence SENT (capture ..)'
 *           form written by 10_My_Portfolio v1.5.12+ was not parsed, so a certified Portfolio_Decision read
 *           UNKNOWN / UNCERTIFIED here and raised a false 'no fresh IBKR evidence' action; it is parsed now.
 *           (c) KV rows: a long value wraps left-aligned on two lines instead of being clipped at its start; the
 *           'Risk if every stop is hit' row says 'no plans in the sizing cohort' when that is the reason; the
 *           'Plans in the sizing cohort' row no longer prints an empty separator; action 2 names the 10% PF floor
 *           behind its deployable figure. Display only; no decision input.
 *   1.2.26: NO GREEN CASH ON A NOT-ACTIONABLE DAY (owner finding 25 Oct). The Top-10 'Allocated (research)' tile
 *          was green with a SAR amount while the Executable tile read 0 and the feed chip read NOT ACTIONABLE. The
 *          research allocation is a sizing preview, not cash committed. Now: executable 0 -> label 'Sizing preview only'
 *          (label shortened to fit the tile), grey value, sub starts 'preview only - nothing executable today', 'plans sized' instead
 *          of 'plans funded'. executable > 0 -> unchanged (green, 'plans funded'). Display only, no decision input.
 *   1.2.25: CHARTS RENDER AGAIN. dp2Chart_ builds every EmbeddedChart with the minimal option set (see the
 *          function); the previous set left a blank canvas on every chart of both pages. Display only.
 *   1.2.24: RED ROWS FOR UNREAD DATA (owner request): a conditional-format rule on Market_Leaders, Global_Markets,
 *          Commodities_FX and Mutual_Funds paints the whole row red when the sync could not read it (no price, kept
 *          last good / identity not verified, or no successful update for 2 days) and clears by itself on the next good
 *          read. Re-applied on every v2 build and from the menu; other rules on the pages are kept.
 *   1.2.23: NO TIMEOUTS. (a) Every notice is non-blocking (dp2Notify_: a modeless dialog, a toast without a UI, always the
 *          log) — Ui.alert waited for OK in the spreadsheet tab when a function ran from the script editor, until
 *          'Exceeded maximum execution time'. (b) One run clock per execution: price-history downloads stop after
 *          DP2X.FETCH_BUDGET_MS (2 min; every provider call is checked) and use the cached bars; 'Refresh both' skips
 *          Top_10_v2 when Portfolio_Decision_v2 alone used DP2X.RUN_SOFT_LIMIT_MS (4.5 min). (c) Owner setup from the
 *          📊 Decision v2 menu without dialogs: install the Decision Chain + IBKR capture watcher triggers (the files' own
 *          helpers) and a read-only status checklist.
 *   1.2.22: FULL-WORKBOOK REVIEW (20 Oct export). (a) Cash: the cockpit's 'Entered cash (SAR)' KPI is the engine's
 *          kpis.deployable_sar (cash + proceeds less the absolute reserve), so it is no longer read as the cash — the
 *          cash is the panel input 'Cash Available (SAR)' (the per-seat cap's budget base and NAV move with it), and
 *          without a paste or an alert the reserve the last build took is read from the difference (treated as
 *          binding). With DP2_ENGINE_ENV pasted the reserve is no longer taken twice. (b) IBKR: the daily read-only
 *          capture (10_My_Portfolio pdIbkrLatestCapture_) supersedes older _IBKR_Account / _IBKR_Orders tabs — cash,
 *          NAV, stock value, leverage and the working orders — so brackets and the cash cross-check use the morning
 *          read instead of a manual snapshot. (c) The coverage blocker names the failing page from a recount of blank
 *          Names (it said Global_Markets for every coverage failure; on 20 Oct it is Mutual_Funds 97.98 %), and the
 *          path to the first executable board names the owner steps (chain, cohort bind, capture watcher, S-1 c4).
 *          (d) A cockpit run still in progress ('status: running…') no longer hides the engine version: the last
 *          completed run's line on _Status is read instead.
 *   1.2.21: TWO REVIEW FINDINGS. (a) With DP2_ENGINE_ENV present, the cash floor comes from it (the current production
 *          configuration) — a last-sync cash_floor alert may predate an ENV change and is only compared (noted when it
 *          differs). (b) The capital call is the engine's: the first TFB_OPP_CAPITAL_CALL_TOPN funding plans (any state),
 *          their shortfalls summed, the names with a shortfall listed (dp2CapitalCall_); rotation_insufficient is noted
 *          once per run. (c) The Portfolio page's "Unfunded plans / capital call" action is computed once after the lot
 *          loop — it was chained after lot 0's rotation branch and never shown when lot 0 was a rotation candidate; it
 *          names an eligible holding that is too small (rotation insufficient) instead of saying none trails the plans.
 *          (d) The rotation basis follows the same rule as the cash floor: with DP2_ENGINE_ENV present the pasted
 *          TFB_OPP_ROTATION_BASIS decides and the last sync's Rotation Basis KPI is only compared (noted when it differs).
 *   1.2.20: TWO REVIEW FINDINGS (tilt parity, sector-cap denominator) and the class behind them. The production
 *          configuration comes from ONE Script Property, DP2_ENGINE_ENV — the TFB_OPP_* / TFB_T10_* variables of the
 *          Render service as KEY=VALUE lines (absent = unset = engine default; other lines ignored). dp2ProdConfig_
 *          parses it as the engine's readers and mirrors: sizing mode (cap | conviction), tilt, cap (panel wins),
 *          minimum ticket + venue floors, lot size + venue lots, entry-high sizing, sector cap % and basis (budget | pd |
 *          legacy), sector normalization, required ROI (panel), funding-plan switch, rotation basis / hurdles / cost /
 *          exclude / holding days / TP1 proximity, the synthetic-forecast tokens (degraded holdings never rotate) and
 *          the cash floor fallback. Switches are planned only with the paste present, no unmodelled setting off its
 *          default (floor guard, held-target, settled-only, canon market, price-check enforce) and an engine version
 *          new enough for the rules in use. The research view stays the conviction rule; the funding plans use
 *          production's mode. Replaces the DP2_ROTATION_* / DP2_CASH_FLOOR_* / DP2_MIN_TICKET_SAR / DP2_VENUE_FLOORS /
 *          DP2_MAX_WEIGHT_PCT / DP2_SIZING_TILT / DP2_ROTATION_BASIS properties of 1.2.14–1.2.19.
 *   1.2.19: TWO REVIEW FINDINGS. (a) The per-seat cap is production's max_weight_pct (Top_10 panel 'Max Weight %' →
 *          DP2_MAX_WEIGHT_PCT mirroring TFB_OPP_MAX_WEIGHT_PCT → 15) and the tilt TFB_OPP_SIZING_TILT (DP2_SIZING_TILT); switches
 *          are planned only when the minimum ticket AND the cap are mirrored. (b) Before a funding need is recorded, the
 *          seat's minimum ticket is tested against the post-action sector cap (the engine's replay guard) — SECTOR_CAP, no need.
 *   1.2.18: REVIEW FINDING. The minimum ticket is production's (dp2TicketPolicy_): Script Properties DP2_MIN_TICKET_SAR
 *          and DP2_VENUE_FLOORS mirror TFB_OPP_MIN_TICKET_SAR / TFB_OPP_VENUE_FLOORS; the water-fill releases on the operator
 *          floor, a seat below its effective (venue-raised) floor is deferred with that floor as the need (no need when it
 *          is 0), the remnant rule uses the operator floor. Unset → research floor for the sizing, rotation plans withheld.
 *   1.2.17: TWO REVIEW FINDINGS. (a) The rotation test uses PRODUCTION's parameters: hurdles, cost, minimum holding
 *          days, TP1 proximity and the exclude list come from Script Properties DP2_ROTATION_* mirroring the Render ENV
 *          (dp2RotParams_; engine defaults otherwise) and are carried on every plan and printed with their source.
 *          (b) A percent cash-floor alert that names a lower absolute reserve (engine v1.27.4) keeps max(absolute,
 *          pct × NAV) when the rule is re-applied to the current NAV; an older alert falls back to DP2_CASH_FLOOR_SAR.
 *   1.2.16: REVIEW FINDING. The episode of the last sell alert is read back as RAW TEXT (dp2EpisodeStr_) — a live key
 *          '<last bar> live' was cut to its date and re-sent the same alert on every build. dp2SellAlertDue_ /
 *          dp2EpisodeIsLater_ also treat that live break and the stop touch the next bar records as ONE episode.
 *   1.2.15: TWO REVIEW FINDINGS. (a) The cash reserve taken before sizing is the ENGINE's (dp2CashReserve_), never a
 *          hard-coded 10 %: inputs are the engine's cash_floor alert on the Top_10 sheet (ENFORCED → the floor, a percent
 *          re-applied to the current NAV; observe → none) → Script Properties DP2_CASH_FLOOR_SAR/_PCT/_MODE (bind only
 *          with MODE=enforce, as the engine) → none. The PF 10 % floor stays a LIMITS check. The Top_10 reader also
 *          finds the KPI row by its current 'Deployable (SAR)' heading and parses the ALERTS table.
 *          (b) STOP_HIT / SELL_NOW / EXIT_LATCHED form one SELL alert family keyed to the exit episode (state col 24):
 *          a code change about the same episode never resets the cooldown; a new episode alerts at once.
 *   1.2.14: THREE REVIEW FINDINGS. (a) The PRODUCTION rotation basis (Top_10 KPI 'Rotation Basis' → Script Property
 *          DP2_ROTATION_BASIS → '12m') gates the SWITCH actions and advisories; the other basis is a research note.
 *          (b) A rotation's surplus is recorded, never recycled to later needs in the same run (engine semantics).
 *          (c) Lots of one symbol are aggregated into one rotation holding (value summed, oldest entry), as the engine
 *          evaluates the My_Portfolio position.
 *   1.2.13: THREE REVIEW FINDINGS (several lots / several stop levels). (a) dp2BracketFor_ keeps every active stop
 *          level (stops[]) and reports the LOWEST as `stop`; a RAISE names the shares resting below the rule. (b) Rule-exit
 *          acknowledgements are keyed by LOT (symbol@entry); a bare symbol is honoured only for a single-lot symbol.
 *          (c) The position's active stop quantity is allocated to the lots oldest-first, so the uncovered shares are
 *          instructed once in total — each lot reports its own covered quantity (a lot with none → NO WORKING STOP for
 *          its shares).
 *   1.2.12: THREE REVIEW FINDINGS (several lots per symbol). (a) Stop coverage is judged on the POSITION — the sum of
 *          the symbol's active lots — against the active stop quantity. (b) The exit-alert state is keyed per LOT
 *          (symbol@entry#n, state column 23) so two lots of one symbol never overwrite each other's alert state.
 *          (c) On stale bars the rendered page carries the verify-only action, never a priority-0 SELL.
 *   1.2.11: THREE REVIEW FINDINGS. (a) Stop QUANTITY coverage: an active stop covering part of the lot is
 *          STOP_PARTIAL (advisory: place a stop for the uncovered shares), never full protection; dp2BracketFor_
 *          returns stopQty / tpQty. (b) The history must REACH THE ENTRY: dp2LoadBars_(symbols, sinceDate) widens
 *          the fetch range (6mo / 1y / 2y / 5y) and the bars kept to the oldest equity entry; dp2ExitCompute_ returns
 *          null when the first bar is after the entry (engine n/a with the reason); an approximated entry ATR is
 *          flagged. (c) Per-seat cap and the sector denominator use the engine's budget_base = portfolio + cash
 *          BEFORE the reserve (the reserve shrinks the sizing budget, not NAV).
 *   1.2.10: TWO REVIEW FINDINGS. (a) A stale-bar item in the advisory e-mail carries a VERIFY-ONLY action (never
 *          'Sell now') and a 'stale bars — verify' subject label. (b) dp2ExitLine_ is null-safe when a lot has no
 *          price history (ENGINE_NA rotation candidate) — one such item can no longer abort the whole e-mail.
 *   1.2.9: THREE REVIEW FINDINGS. (a) STALE bars never produce an actionable alert: the engine runs on the cockpit
 *          quote, a sell signal is downgraded to a flagged advisory ('STALE BARS … verify the quote'). (b) The
 *          allocation and the top-up honour the engine's post-action PORTFOLIO sector cap (PF: Max Sector %, held
 *          SAR per sector from the ledger) — a breaching seat is SECTOR_CAP (deferred, no need). (c) A script lock
 *          serialises the alert read → send → write transition and the bars-cache write (manual refresh vs hourly
 *          trigger): the loser skips alerts/state for that run, so no duplicate e-mail and no competing writes.
 *   1.2.8: TWO REVIEW FINDINGS. (a) An empty cohort with cash available and a per-seat cap below the minimum ticket
 *          is CAP_INFEASIBLE (deferred, no need) — never capital exhaustion (engine v1.27.3 does the same).
 *          (b) dp2RotationPick_ no longer drops a holding smaller than the minimum ticket outright: eligibility
 *          depends on the shortfall (R1) and a small holding exits in full under the remnant rule (R2), as the engine.
 *   1.2.7: FOUR REVIEW FINDINGS. (a) The replay records every rule-exit EPISODE (hits / moms); an acknowledgement
 *          covers the episodes up to its date and the earliest later episode latches again. (b) _DP2_Exit_State gains
 *          column 22 'Latched exit' and the reader returns the signal text, so Acknowledge rule exit records the real
 *          exit date (never today). (c) dp2Allocate_ runs the engine's lot-rounding top-up pass (conviction order,
 *          within the per-seat cap) before totals and funding plans. (d) The capital-call action sums the SEQUENTIAL
 *          shortfalls of the plan list (cash left counted once), not the independent per-need shorts.
 *   1.2.6: THREE REVIEW FINDINGS — the engine's funding-need semantics exactly. (a) A need is the MINIMUM TICKET and
 *          arises only for a capital-exhausted seat (whole cohort unfunded, or a sub-floor ticket from the cash left);
 *          a seat released while other seats kept a target is a deferral (RELEASED), never a rotation target.
 *          (Backend v1.27.2 in the same PR makes conviction mode treat a whole-cohort release as capital exhaustion
 *          too — before it recorded no need at all with zero cash.) (b) FUNDABLE NOW only when the cash left covers
 *          the whole need; a partial amount is a shortfall for the rotation / capital-call path. (c) The holding's
 *          plan TP1 for the 3% proximity guard comes from the cockpit row (TP1 SAR, else price × (1 + ROI % (TP1))),
 *          independent of broker-order freshness; the broker TP1 is the fallback.
 *   1.2.5: THREE REVIEW FINDINGS. (a) Rule exits LATCH: the first stop touch / profit-protection close since entry
 *          recorded by the replay keeps the lot on 'SELL — rule exit <date> not acted' (EXIT_LATCHED, alerting) until
 *          it is sold or the owner acknowledges it (menu: Acknowledge rule exit → Script Property DP2_EXIT_ACK); a
 *          recovery before the next build never silently reverts to HOLD. (b) The holding-side 3M ROI for the
 *          rotation is the plan-TP1 ROI (cockpit ladder, else working broker TP1), as the engine's plan3m basis —
 *          never the My_Portfolio model forecast, which is display-only. (c) Broker orders are KNOWN only from a
 *          dated snapshot within DP2.IBKR_TABS_STALE_H; a stale or undated snapshot = unknown (levels shown as
 *          UNVERIFIED, no stop advisories, no protection assumed).
 *   1.2.4: FIVE REVIEW FINDINGS. (a) A rotation sells only the SHORTFALL (cash left funds the rest). (b) Exit-signal
 *          precedence: RAISE STOP / broker-unknown / NO WORKING STOP outrank TP WATCH; the TP proximity is carried in
 *          the text (out.tpWatch). (c) Conviction weights use the engine's roi_pct = valuation (TP2) upside from
 *          TP2 SAR / Price SAR (2 × TP1 ROI as fallback), not the TP1 plan ROI. (d) Cohort caps (max seats / per
 *          sector / per market) come from the Top_10 panel (dp2CohortCaps_), DP2A only as fallback. (e) Max drawdown
 *          is the worst decline from a preceding (running) peak, dated.
 *   1.2.3: TWO MORE REVIEW FINDINGS. (a) A rotation must COVER the shortfall (dp2RotationPick_ gets the shortfall as
 *          minValue, as the engine's floor guard does); a smaller eligible holding is reported as rotation-insufficient
 *          and the seat stays a CAPITAL CALL — the page never advises a sale that cannot fund the advertised seat.
 *          (b) Exit-alert actions are specific to the signal code: a stop instruction only for RAISE_STOP /
 *          NO_BROKER_STOP; HOLD / HOLD_BE / TP_WATCH / broker-unknown never say 'raise' to a lower level ('No stop
 *          change — never lower a stop'); a rotation-only mail carries the switch action instead.
 *   1.2.2: TWO REVIEW FINDINGS. (a) ONE CASH BASIS: both pages and the shared allocation memo use dp2CashBasis_ —
 *          Top_10 'Entered cash' → _IBKR_Account cash (STALE-flagged) → _Cash_Snapshot; the memo is keyed on
 *          cash|fx so a different balance recomputes; each page discloses the other reading and flags a gap
 *          > DP2.CASH_DIFF_WARN_PCT. (b) ACTIVE ORDERS ONLY: dp2BracketFor_ takes broker TP / stop levels only
 *          from active-status orders (dp2OrderActive_); REPLACED / CANCELLED / FILLED rows keep lastTp / lastStop
 *          for the wording but never protect a lot; new 'inactive' state; 'partial' says which side is missing.
 *   1.2.1: NO SEEDING ON REFRESH (review finding). buildDecisionPagesV2 / buildPortfolioDecisionV2 no longer call
 *          dp2EnsureIbkrTabs_; the 17 Oct connector sample is written only by the explicit menu action Seed IBKR
 *          Tabs. Missing or empty _IBKR_Orders = broker orders UNKNOWN ('HOLD — broker orders unknown'), never
 *          'NO WORKING STOP'; the pages label the _IBKR_* snapshot's age and STALE (> 30 h) and say so when the
 *          tabs are missing (cash then comes from _Cash_Snapshot). Readers unchanged otherwise.
 *   1.2.0: MENU BAR + RESEARCH ALLOCATION + ROTATION. (a) dp2_addTopMenu(ui): a top-level '📊 Decision v2' menu
 *          (refresh either page or both, open the tabs, dynamic-exit controls, hourly trigger, self-test) — one
 *          guarded line in 01_Menu.gs onOpen (v2.20.3). (b) Top_10_Investments_v2 SEATS: the flat 5%-NAV reference
 *          ticket is replaced by a research allocation that mirrors the engine's conviction-weighted sizing
 *          (opportunity_builder v1.27.0, TFB_OPP_SIZING_MODE=conviction): weight = plan ROI × risk multiplier ×
 *          reliability, water-filled against the deployable cash (cash − 10% NAV floor) with a per-seat cap of 15% of
 *          (portfolio + deployable) and a 2,000 SAR minimum ticket; only FAST-TRACK plans are sized. New ALLOCATION
 *          block (deployable, allocated, expected 3M gain, risk at stops, EV/risk) and FUNDING PLANS & ROTATION block.
 *          (c) Rotation (switch) advisory on both pages — a mirror of the engine's funding plans (v1.18.0+): when cash
 *          does not cover a plan, the held equity with the lowest forward ROI that trails the opportunity by ≥ 8 pp
 *          (engine 12M, production rule; ≥ 5 pp on the proposed plan-3M basis) after 1.1% round-trip cost is proposed
 *          as TRIM/EXIT → fund the plan; held ≥ 7 d, not within 3% of TP1, sukuk excluded. Shown in ACTIONS TODAY,
 *          LIMITS, the holdings' Exit engine cell and the advisory e-mail ('SWITCH candidate'). Research only.
 *   1.1.0: DYNAMIC EXITS. (a) Top_10_Investments_v2 SEATS table gains the 3-month close sparkline, a Buy qty /
 *          Ticket SAR pair (engine ticket when published, else the 5% NAV reference), the initial dynamic stop
 *          (entry − 2 × ATR14) and the SAR at risk if that stop is hit. (b) Portfolio_Decision_v2 holdings gain a
 *          trailing dynamic stop (ratchet: never loosens; breakeven lock after +1R; 2 × ATR under the highest close,
 *          1.5 × ATR after +2R), a profit-protection exit (in profit, close < SMA10, ≥ 1 ATR given back from the
 *          high) and an Exit signal chip: SELL NOW / STOP NEAR / TP WATCH / RAISE STOP / HOLD. (c) E-mail alerts
 *          (MailApp, to the script owner; 20 h cooldown per symbol+signal) when a SELL NOW appears, and at most
 *          once a day for advisories (stop near / raise the broker stop / no working stop). (d) Price history from
 *          the Yahoo chart API via UrlFetchApp
 *          (Stooq fallback for US names, optional DP2_HISTORY_URL backend route), cached in _DP2_Exit_Engine;
 *          signal state in _DP2_Exit_State. (e) GOOGLEFINANCE sparkline keys mapped per venue (LON:, TADAWUL:…).
 *          Nothing here places, changes or cancels a broker order.
 *   1.0.2: Top 10 cash read made robust (KPI row in any column → panel 'Cash Available' → _IBKR_Account → _Cash_Snapshot),
 *          so NAV / deployable / 5% reference ticket are right; tile and key/value text kept literal (no percent auto-parse);
 *          sukuk tile wording; '—' for seats without an FX rate.
 *   1.0.1: dp2_addMenuItems is safe to run without an argument (shows a hint).
 *
 * PURPOSE
 * Renders the two redesigned decision pages — Portfolio_Decision_v2 and
 * Top_10_Investments_v2 — INSIDE the workbook, from data the workbook already
 * holds, plus four small IBKR tabs (_IBKR_Account, _IBKR_Orders, _IBKR_Trades,
 * _IBKR_NAV_History). The production cockpits (Portfolio_Decision,
 * Top_10_Investments) are READ, never written. Nothing here touches gates,
 * tickets, triggers or _Lists_Config. Default-off: nothing runs until an
 * operator (or the optional hourly trigger) calls buildDecisionPagesV2().
 *
 * SOURCES READ
 *   Top_10_Investments   status (B2), KPI row, seat rows, ALL QUALIFIED rows,
 *                        DATA GAPS rows, control-panel values
 *   Portfolio_Decision   status (B2) — evidence / receipt facts
 *   _Portfolio_CostBasis active lots (qty, cost, price, MV, days held), totals
 *   My_Portfolio         RSI, 52W position, expected ROI, scores, asset class
 *   _Cash_Snapshot       latest broker cash (fallback when _IBKR_Account absent)
 *   _Status              Global Key / Value pairs (Decision Feed, Calibration…)
 *   Global_Markets       'Investability Status' distribution
 *   Performance_Log      matured records → hit rate by label
 *   S1_Gate              verdict + criteria
 *   Shadow_Board         switch-scan candidates
 *   _IBKR_*              account, working orders, closed trades, TWR series
 *   Yahoo chart API      daily OHLC + last price per held / seated symbol (UrlFetchApp);
 *                        Stooq CSV fallback for US names; DP2_HISTORY_URL (Script
 *                        Property, optional) is tried first when set
 *
 * OUTPUT
 *   Portfolio_Decision_v2, Top_10_Investments_v2 (rebuilt wholesale on each
 *   run), _DP2_Charts_* (hidden chart data), _DP2_Exit_Engine (hidden OHLC
 *   cache), _DP2_Exit_State (hidden signal / alert state). Charts are
 *   EmbeddedCharts; cell visuals are SPARKLINE formulas. E-mail alerts via
 *   MailApp (first run after pasting asks for the send-mail permission).
 *
 * ENTRY POINTS
 *   buildDecisionPagesV2()   both pages        buildPortfolioDecisionV2()
 *   buildTop10V2()           dp2SeedIbkrTabs() (explicit menu action only: seeds the four
 *   IBKR tabs with the 17 Oct 2026 connector read when they are empty; a refresh never seeds)
 *   dp2InstallTrigger() / dp2RemoveTrigger()  hourly rebuild (+ exit alerts)
 *   dp2ExitStatus() / dp2ExitTestAlert() / dp2ExitAlertsToggle()
 *   dp2SelfTest()            dp2_addMenuItems(menu) (Today submenu, 01_Menu v2.20.2)
 *   dp2_addTopMenu(ui)       '📊 Decision v2' menu-bar entry (01_Menu v2.20.3 hook)
 *
 * SCRIPT PROPERTIES (optional)
 *   DP2_EXIT_ALERTS   on|off   (default on — alerts only go out from a build / the hourly trigger)
 *   DP2_EXIT_ALERT_TO e-mail   (default: the script owner)
 *   DP2_HISTORY_URL   template with {symbol}, e.g. https://…/v1/history?symbol={symbol}&days=130
 *   DP2_HISTORY_KEY   value sent as X-API-Key with DP2_HISTORY_URL
 *   DP2_COHORT_LEGACY 1|on|true|yes (v1.2.31 kill switch: the 1.2.30 FAST-TRACK sizing cohort, seat labels,
 *                     Portfolio_Decision_v2 action wording and IBKR coverage by the order total; default absent =
 *                     the engine-ticket mirror and coverage by the remaining quantity)
 *   DP2_PREVIEW_LABEL 1|on|true|yes (v1.2.32, default off: on a page that cannot be acted on, the seat sizing reads as
 *                     a preview -- 'Preview SAR' / 'Preview qty', grey cells, 'preview . not a ticket')
 *
 * CONVENTIONS: ES5 only; no onOpen here (01_Menu owns the menu).
 */
'use strict';
var DP2_VERSION = '1.4.18';   // lockstep with the header
var DP2 = {
  SHEET_PD: 'Portfolio_Decision_v2',
  SHEET_T10: 'Top_10_Investments_v2',
  SHEET_CHARTS: '_DP2_Charts',
  SHEET_CHARTS_PD: '_DP2_Charts_PD',
  SHEET_CHARTS_T10: '_DP2_Charts_T10',
  SRC_T10: 'Top_10_Investments',
  SRC_PD: 'Portfolio_Decision',
  SRC_MP: 'My_Portfolio',
  SRC_LEDGER: '_Portfolio_CostBasis',
  SRC_CASH: '_Cash_Snapshot',
  SRC_STATUS: '_Status',
  SRC_PERF: 'Performance_Log',
  SRC_GM: 'Global_Markets',
  FLAG_STALE_DAYS: 2,        // v1.2.24: a market row not refreshed for this many days turns red (see dp2EnsureStaleFlags_)
  FLAG_BG: '#f4c7c3',        // v1.2.24: red row fill
  FLAG_FG: '#7f0000',        // v1.2.24: dark red text
  SRC_S1: 'S1_Gate',
  SRC_SHADOW: 'Shadow_Board',
  IB_ACCOUNT: '_IBKR_Account',
  IB_ORDERS: '_IBKR_Orders',
  IB_TRADES: '_IBKR_Trades',
  IB_NAV: '_IBKR_NAV_History',
  COLS: 16,
  COL_WIDTH: 86,
  ROW_HEIGHT: 21,
  FX_DEFAULT: 3.75,
  CASH_FLOOR_PCT: 0.10,
  REF_SIZE_PCT: 0.05,
  EVIDENCE_LIMIT_MIN: 14,
  IBKR_TABS_STALE_H: 30,   // _IBKR_* snapshot older than this is labelled STALE on the page (it is a manual read, not the Flex capture)
  CASH_DIFF_WARN_PCT: 5,   // v1.2.2: the other cash balance (IBKR snapshot / _Cash_Snapshot) differing from the basis by more than this is flagged
  TZ: 'Asia/Riyadh'
};
var DP2C = {
  navy: '#14202b', navyText: '#0b2a4a', surface: '#ffffff', page: '#f3f5f8', border: '#d5dde7',
  headerBg: '#e6edf5', zebra: '#f7f9fc', ink: '#14202b', ink2: '#4a5a6b', muted: '#898781',
  red: '#b42318', redBg: '#fde8e6', amber: '#8a5a00', amberBg: '#fff4e5', green: '#1a7f37', greenBg: '#e8f5ec',
  blue: '#2a78d6', orange: '#eb6834', seriesRed: '#e34948', grey: '#898781', gold: '#ffd166',
  ramp: ['#86b6ef', '#6da7ec', '#5598e7', '#3987e5', '#2a78d6', '#1c5cab']
};
/* Dynamic-exit rule parameters (long positions). Distances are in ATR14 units or in R (= initial risk per share). */
var DP2X = {
  SHEET_BARS: '_DP2_Exit_Engine',
  SHEET_STATE: '_DP2_Exit_State',
  ATR_N: 14,
  ATR_MULT_STOP: 2.0,        // initial stop = entry − 2 × ATR14; trail distance under the highest close
  TRAIL_MULT_TIGHT: 1.5,     // trail distance once the highest close is ≥ TIGHTEN_R × R above entry
  TIGHTEN_R: 2.0,
  PROFIT_LOCK_R: 1.0,        // once the highest close is ≥ 1R above entry the stop is at least breakeven + BREAKEVEN_ATR × ATR
  BREAKEVEN_ATR: 0.1,
  MOMENTUM_SMA: 10,          // profit protection: in profit, close < SMA10, ≥ MOM_GIVEBACK_ATR × ATR given back, move at the high ≥ MOM_MIN_R × R
  MOM_GIVEBACK_ATR: 1.0,
  MOM_MIN_R: 1.0,
  NEAR_STOP_PCT: 1.0,        // STOP NEAR when the last price is within 1% above the dynamic stop
  RAISE_MIN_PCT: 1.0,        // RAISE STOP when the dynamic stop is ≥ 1% above the working broker stop
  TP_WATCH_PCT: 1.5,
  RISK_WARN_PCT_NAV: 1.0,    // Top 10: SAR at risk on the initial stop above 1% NAV is flagged
  COOLDOWN_H: 20,            // e-mail cooldown per symbol + signal
  ALERT_RAISE: true,         // daily e-mail when the broker stop should be raised / is missing
  RANGE: '6mo',            // default fetch range; v1.2.11: dp2LoadBars_(symbols, sinceDate) widens it (1y / 2y / 5y) so the history reaches the oldest entry
  KEEP_BARS: 130,          // bars kept per symbol at the default range; widened ranges keep up to KEEP_BARS_MAX
  KEEP_BARS_MAX: 1300,
  ATR_WARMUP_BARS: 14,     // bars wanted BEFORE the entry so the initial ATR is the entry-date ATR
  FETCH_SLEEP_MS: 200,
  FETCH_BUDGET_MS: 120000,   // v1.2.23: price-history downloads stop after 2 min per execution; the rest use the cached bars
  RUN_SOFT_LIMIT_MS: 270000, // v1.2.23: 'Refresh both' skips Top_10_v2 when Portfolio_Decision_v2 alone took 4.5 min (limit 6 min)
  RUN_HARD_MS: 330000,       // v1.4.10 [RUN-BUDGET]: the second page must be expected to finish by 5.5 min (limit 6 min)
  PAGE_MS_DEFAULT: 150000,   // v1.4.10: a page's expected build time while none is recorded
  DRAW_MS_DEFAULT: 90000,    // v1.4.12 [RUN-GUARD]: a second page's expected drawing time while none is recorded
  FLAGS_START_MAX_MS: 240000, // v1.4.12: the stale-row flags step of a 'both pages' run starts by 4 min
  FLAGS_EVERY_MS: 21600000,  // v1.4.12: ... and runs at most once every 6 h (the red-row rule is a live conditional format)
  FIXED_STOP_PCT: 8,         // v1.2.35 [STOP-RULE]: the fixed stop under the entry (DP2_STOP_RULE on)
  TIME_STOP_SESSIONS: 45,    // v1.2.35 [STOP-RULE]: sessions after the entry bar
  PROP_ALERTS: 'DP2_EXIT_ALERTS',
  PROP_ALERT_TO: 'DP2_EXIT_ALERT_TO',
  PROP_HISTORY_URL: 'DP2_HISTORY_URL',
  PROP_HISTORY_KEY: 'DP2_HISTORY_KEY',
  PROP_EXIT_ACK: 'DP2_EXIT_ACK',     // v1.2.5: JSON { symbol: 'yyyy-MM-dd' } — rule exits acknowledged (hold by decision)
  PROP_ENGINE_ENV: 'DP2_ENGINE_ENV'      // v1.2.20: the production configuration — the TFB_OPP_* / TFB_T10_* variables of the Render service as KEY=VALUE lines
};
/* Research allocation + rotation (v1.2.0) — a faithful mirror of the backend's conviction-weighted seat sizing
 * (opportunity_builder v1.27.0, TFB_OPP_SIZING_MODE=conviction) and its rotation funding plans (v1.18.0+):
 * weight = plan ROI % × risk multiplier × reliability factor (0.5..1), tilt 1; water-filled against the deployable
 * cash with a per-seat cap of MAX_WEIGHT_PCT × (portfolio value + deployable) and a minimum ticket; when cash runs
 * out, ONE rotation per run: the held equity with the lowest forward ROI that trails the opportunity by ≥ edge after
 * round-trip cost (held ≥ 7 d, not within 3% of its TP1, sukuk excluded). Research view only — the engine's tickets
 * are the executable ones. */
var DP2A = {
  MAX_WEIGHT_PCT: 15,            // TFB_OPP_MAX_WEIGHT_PCT engine DEFAULT — v1.2.20: the value in use comes from dp2ProdConfig_ (panel → DP2_ENGINE_ENV → 15)
  MIN_TICKET_SAR: 2000,          // research floor, used only while DP2_ENGINE_ENV is unset (v1.2.20: production = TFB_OPP_MIN_TICKET_SAR via dp2ProdConfig_)
  TILT: 1.0,                     // TFB_OPP_SIZING_TILT
  RISK_MULT: { Low: 1.0, Medium: 0.7, High: 0.4 }, RISK_DEFAULT: 0.7, REL_MIN: 0.5,
  REQUIRED_ROI_PCT: 12,          // T10: Required ROI % — fallback weight when a plan ROI is missing
  MAX_SELECTED: 10, MAX_PER_SECTOR: 2, MAX_PER_MARKET: 10,   // fallbacks only — v1.2.4 reads T10: Max Selected / Max Per Sector / Max Per Market from the Top_10 panel
  ROT_EDGE_PP_12M: 8,            // TFB_OPP_ROTATION_EDGE_PP (engine 12M basis — production) · the ROT_* values are the engine DEFAULTS; v1.2.20: production values from DP2_ENGINE_ENV
  ROT_EDGE_PP_3M: 5,             // TFB_OPP_ROTATION_EDGE_PP_3M (plan 3M basis — proposed, PR)
  ROT_COST_PCT: 1.1,             // TFB_OPP_ROTATION_COST_PCT — round-trip cost
  ROT_MIN_HELD_DAYS: 7,          // TFB_OPP_ROTATION_MIN_HELD_DAYS
  ROT_TP1_PROX_PCT: 3,           // TFB_OPP_ROTATION_TP1_PROXIMITY_PCT
  ROT_EXCLUDE: ['5023.SR']       // TFB_OPP_ROTATION_EXCLUDE (sukuk / outside execution scope)
};
/* GOOGLEFINANCE exchange prefixes by TFB venue suffix (sparklines only). Unknown venues fall back to the bare ticker inside IFERROR. */
var DP2_GF_EXCH_ = { L: 'LON', SR: 'TADAWUL', HK: 'HKG', T: 'TYO', PA: 'EPA', AS: 'AMS', BR: 'EBR', DE: 'ETR', MI: 'BIT', MC: 'BME', LS: 'ELI', VI: 'VIE', SW: 'SWX', TO: 'TSE', AX: 'ASX', SI: 'SGX', MX: 'BMV' };
var DP2X_MEMO_ = {};
/* v1.2.23: ONE run clock per execution (Apps Script stops an execution at 6 minutes). Every entry point starts it;
 * the price-history fetch stops at DP2X.FETCH_BUDGET_MS and 'Refresh both' skips the second page past
 * DP2X.RUN_SOFT_LIMIT_MS, so a slow provider ends in cached bars instead of 'Exceeded maximum execution time'. */
var DP2_RUN_T0_ = 0;
function dp2RunStart_() { if (!DP2_RUN_T0_) DP2_RUN_T0_ = new Date().getTime(); return DP2_RUN_T0_; }
function dp2RunElapsed_() { return DP2_RUN_T0_ ? new Date().getTime() - DP2_RUN_T0_ : 0; }
/* v1.2.34 [RENDER-PRIORITY]: Script Property TFB_RENDER_PRIORITY (default OFF; 1 / on / true / yes, any case), read once
 * per execution; shared with 26_Decision_Chain 1.0.5 and 28_Plan_Of_Record 1.0.1. */
var DP2_RP_PROP_ = 'TFB_RENDER_PRIORITY';
var DP2_RP_BUILT_PROP_ = 'DP2_LAST_BUILT';
var DP2_RP_BUSY_MIN_ = 7;   // a render older than this was stopped (the 6-minute limit + skew); the window of 26_ / 28_
var DP2_RP_MEMO_ = null;
function dp2RpOnCore_(raw) {
  var v = String(raw === null || raw === undefined ? '' : raw).replace(/^\s+|\s+$/g, '').toLowerCase();
  return v === 'on' || v === '1' || v === 'true' || v === 'yes';
}
function dp2RpOn_() {
  if (DP2_RP_MEMO_ === null) {
    var raw = '';
    try { raw = PropertiesService.getScriptProperties().getProperty(DP2_RP_PROP_); } catch (e) { raw = ''; }
    DP2_RP_MEMO_ = dp2RpOnCore_(raw);
  }
  return DP2_RP_MEMO_;
}
/* PURE: a Top_10 / Portfolio_Decision render is running - the cockpit marker {started} (or a bare timestamp) or the
 * decision chain claim {claim: {at_ms}} is younger than DP2_RP_BUSY_MIN_ minutes. Never throws. */
function dp2RpBusyCore_(markerRaw, stateRaw, nowMs) {
  var lim = DP2_RP_BUSY_MIN_ * 60000;
  try {
    var m = String(markerRaw || '').replace(/^\s+|\s+$/g, '');
    if (m) {
      var started = m;
      try { var o = JSON.parse(m); if (o && o.started) started = String(o.started); } catch (eJ) {}
      var ms = Date.parse(started);
      if (isFinite(ms) && nowMs - ms >= 0 && nowMs - ms < lim) return true;
    }
  } catch (eM) {}
  try {
    var st = JSON.parse(String(stateRaw || ''));
    var c = st && st.claim;
    if (c && typeof c.at_ms === 'number' && nowMs - c.at_ms >= 0 && nowMs - c.at_ms < lim) return true;
  } catch (eS) {}
  return false;
}
function dp2RpBusy_(nowMs) {
  try {
    var p = PropertiesService.getScriptProperties();
    return dp2RpBusyCore_(p.getProperty('DT10_RUN_MARKER'), p.getProperty('TFB_DECISION_CHAIN_STATE'), nowMs);
  } catch (e) { return false; }
}
/* PURE: the page built longest ago goes first ('pd' | 't10'); a page never stamped counts as oldest; no stamps (or a
 * tie) keep the v1.2.33 order, Portfolio_Decision_v2 first. */
function dp2RpOrderCore_(builtRaw) {
  var b = null;
  try { b = JSON.parse(String(builtRaw || '')); } catch (e) { b = null; }
  if (!b || typeof b !== 'object') return ['pd', 't10'];
  var pd = typeof b.pd === 'number' ? b.pd : 0, t10 = typeof b.t10 === 'number' ? b.t10 : 0;
  return t10 < pd ? ['t10', 'pd'] : ['pd', 't10'];
}
function dp2RpStamp_(page, nowMs) {
  try {
    var p = PropertiesService.getScriptProperties(), b = null;
    try { b = JSON.parse(String(p.getProperty(DP2_RP_BUILT_PROP_) || '')); } catch (eJ) { b = null; }
    if (!b || typeof b !== 'object') b = {};
    b[page] = nowMs;
    p.setProperty(DP2_RP_BUILT_PROP_, JSON.stringify(b));
  } catch (e) {}
}
/* v1.4.10 [RUN-BUDGET]: Script Property DP2_RUN_BUDGET (default ON; 0 / off / false / no = the 1.4.9 soft limit) and
 * DP2_PAGE_MS = JSON { pd: [ms, ...], t10: [ms, ...] }, the last 5 build times of each page. */
var DP2_BUDGET_PROP_ = 'DP2_RUN_BUDGET';
var DP2_PAGE_MS_PROP_ = 'DP2_PAGE_MS';
function dp2BudgetOn_() { return !/^\s*(0|off|false|no)\s*$/i.test(dp2Prop_(DP2_BUDGET_PROP_)); }
/* PURE: may the second page start? elapsed = ms used so far in this execution; hist = that page's recorded build times.
 * on: start when elapsed + need <= hardMs, need = the longest recorded time x 1.15 (defaultMs while none is recorded).
 * off: the 1.4.9 rule, start when elapsed <= softMs. Returns { admit, need, left }. Never throws. */
function dp2BudgetAdmitCore_(elapsed, hist, on, hardMs, softMs, defaultMs) {
  var e = Number(elapsed) || 0;
  if (!on) return { admit: e <= softMs, need: null, left: softMs - e };
  var mx = 0, n = 0, i;
  for (i = 0; hist && i < hist.length; i++) { var v = Number(hist[i]); if (isFinite(v) && v > 0) { n++; if (v > mx) mx = v; } }
  var need = Math.round((n ? mx : defaultMs) * 1.15);
  return { admit: e + need <= hardMs, need: need, left: hardMs - e };
}
/* PURE: the recorded times after one more build (the last 5 kept). Never throws. */
function dp2PageMsAddCore_(raw, page, ms) {
  var b = null;
  try { b = JSON.parse(String(raw || '')); } catch (e) { b = null; }
  if (!b || typeof b !== 'object') b = {};
  var arr = (b[page] && b[page].length) ? b[page].slice(0) : [];
  if (isFinite(Number(ms)) && Number(ms) > 0) arr.push(Math.round(Number(ms)));
  b[page] = arr.slice(-5);
  return b;
}
function dp2PageMsRecord_(page, ms) {
  try { var p = PropertiesService.getScriptProperties(); p.setProperty(DP2_PAGE_MS_PROP_, JSON.stringify(dp2PageMsAddCore_(p.getProperty(DP2_PAGE_MS_PROP_), page, ms))); } catch (e) {}
}
function dp2PageMsHist_(page) {
  try { var b = JSON.parse(dp2Prop_(DP2_PAGE_MS_PROP_) || '{}'); return (b && b[page] && b[page].length) ? b[page] : []; } catch (e) { return []; }
}
/* The second page's admission now; the reason it was skipped goes into the run message. */
function dp2BudgetAdmit_(page) {
  return dp2BudgetAdmitCore_(dp2RunElapsed_(), dp2PageMsHist_(page), dp2BudgetOn_(), DP2X.RUN_HARD_MS, DP2X.RUN_SOFT_LIMIT_MS, DP2X.PAGE_MS_DEFAULT);
}
function dp2BudgetSkipNote_(adm) {
  return adm && adm.need !== null ? 'it needs about ' + Math.round(adm.need / 1000) + ' s and ' + Math.max(0, Math.round(adm.left / 1000)) + ' s were left before 5.5 min' : 'the first page used ' + Math.round(dp2RunElapsed_() / 1000) + ' s of the 6-minute limit';
}
/* v1.4.11 [STEP-LOG]: Script Property DP2_STEP_LOG (default ON; 0 / off / false / no = no step lines). One console line
 * per step of a run with the seconds used so far, so a run stopped at 6 minutes shows in its Cloud log which step it
 * was in. No symbol and no amount. */
var DP2_STEP_LOG_PROP_ = 'DP2_STEP_LOG';
function dp2StepLogOn_() { return !/^\s*(0|off|false|no)\s*$/i.test(dp2Prop_(DP2_STEP_LOG_PROP_)); }
/* PURE: the line of one step. */
function dp2StepLine_(label, elapsedMs) { return '[DP2 ' + DP2_VERSION + '] ' + dp2Str_(label) + ' @' + Math.round((Number(elapsedMs) || 0) / 1000) + 's'; }
function dp2StepLog_(label) {
  try { if (dp2StepLogOn_()) console.log(dp2StepLine_(label, dp2RunElapsed_())); } catch (e) {}
}
/* PURE (v1.4.11 [OFFER-STOP]): the final row asks for no stop order (a cash offer whose sale is manual). */
function dp2FinalNoStop_(r) { return !!r && /no stop order is asked for/i.test(dp2Str_(r.todo)); }
/* PURE (v1.4.11): the self-test line of the two rules on fixed inputs. */
function dp2StepCoreOk_() {
  try {
    var line = dp2StepLine_('pd start', 12400) === '[DP2 ' + DP2_VERSION + '] pd start @12s';
    var no = dp2FinalNoStop_({ todo: 'Hold; cash offer 16.25 until 2026-12-10: the sale is the owner\'s manual decision - no stop order is asked for.' }) &&
             !dp2FinalNoStop_({ todo: 'Hold; stop 35.74.' }) && !dp2FinalNoStop_(null);
    var cell = dp2StopOfRecordText_(15.22, 15.54, null, true, null, 15.37, { noStopAsked: true }).indexOf('no broker stop \u2014 none asked (cash offer, manual sale)') > 0 &&
               dp2StopOfRecordText_(15.22, 15.54, null, true, null, null, {}).indexOf('no broker stop \u2014 place 15.22') > 0;
    return line && no && cell;
  } catch (e) { return false; }
}
/* v1.4.12 [RUN-GUARD]: Script Property DP2_RUN_GUARD (default ON; 0 / off / false / no = the 1.4.11 run). Inside a
 * 'both pages' run (dp2RpBuildBoth_) a page clears and draws only when its drawing can be expected to finish, and the
 * stale-row flags step runs only when it fits. A page built from the menu always draws. No symbol and no amount. */
var DP2_GUARD_PROP_ = 'DP2_RUN_GUARD';
var DP2_GUARD_DRAW_PROP_ = 'DP2_RUN_DRAW_START_MAX_S';   // seconds (30-330, default 150): the first page's latest drawing start
var DP2_FLAGS_AT_PROP_ = 'DP2_FLAGS_AT';                 // epoch ms of the last full stale-row flags pass of such a run
var DP2_GUARD_RUN_ = false, DP2_GUARD_FIRST_ = false, DP2_GUARD_NOTE_ = '', DP2_DRAW_T0_ = 0;
function dp2GuardOn_() { return !/^\s*(0|off|false|no)\s*$/i.test(dp2Prop_(DP2_GUARD_PROP_)); }
/* PURE: may this page clear and draw now? first = the run's first page: it draws when its drawing step starts by
 * startMaxMs. The second page draws when the time used plus its longest recent drawing time x 1.15 (defaultMs while
 * none is recorded) fits under hardMs. Returns { admit, need, left, first }. Never throws. */
function dp2DrawAdmitCore_(elapsed, first, hist, startMaxMs, hardMs, defaultMs) {
  var e = Number(elapsed) || 0;
  if (first) return { admit: e <= startMaxMs, need: null, left: startMaxMs - e, first: true };
  var a = dp2BudgetAdmitCore_(e, hist, true, hardMs, hardMs, defaultMs);
  return { admit: a.admit, need: a.need, left: a.left, first: false };
}
/* PURE: why a page was kept as it was. */
function dp2DrawKeptNote_(adm, elapsed, startMaxMs) {
  if (!adm) return '';
  if (adm.first) return 'its drawing step would have started at ' + Math.round((Number(elapsed) || 0) / 1000) + ' s (limit ' + Math.round((Number(startMaxMs) || 0) / 1000) + ' s)';
  return 'its drawing needs about ' + Math.round((Number(adm.need) || 0) / 1000) + ' s and ' + Math.max(0, Math.round((Number(adm.left) || 0) / 1000)) + ' s were left before 5.5 min';
}
/* PURE: is a stale-row flags pass due? lastRaw = DP2_FLAGS_AT; blank, unreadable or later than now = due. */
function dp2FlagsDueCore_(nowMs, lastRaw, everyMs) {
  var t = String(lastRaw === null || lastRaw === undefined ? '' : lastRaw).replace(/^\s+|\s+$/g, '');
  var last = t === '' ? NaN : Number(t);
  if (!isFinite(last) || last <= 0 || last > nowMs) return true;
  return nowMs - last >= everyMs;
}
/* The drawing step's admission, called where a page would clear itself: the v1.3.0 slot rule in a slot build, the run
 * guard inside a guarded 'both pages' run, nothing otherwise. Admitted inside a guarded run, it marks the drawing start. */
function dp2DrawLate_(page) {
  DP2_DRAW_T0_ = 0;
  if (dp2SlotTooLate_()) return true;   // v1.3.0 [REFRESH-SLOTS]
  if (!DP2_GUARD_RUN_) return false;
  var e = dp2RunElapsed_(), startMax = dp2SlotDrawMaxMsCore_(dp2Prop_(DP2_GUARD_DRAW_PROP_));
  var adm = dp2DrawAdmitCore_(e, DP2_GUARD_FIRST_, dp2PageMsHist_(page + '_draw'), startMax, DP2X.RUN_HARD_MS, DP2X.DRAW_MS_DEFAULT);
  if (!adm.admit) { DP2_GUARD_NOTE_ = dp2DrawKeptNote_(adm, e, startMax); return true; }
  DP2_DRAW_T0_ = new Date().getTime();
  dp2StepLog_(page + ' draw start');
  return false;
}
/* The stale-row flags step of a guarded 'both pages' run: the red-row rule is a live conditional format, so a pass
 * every DP2X.FLAGS_EVERY_MS keeps it in place. It starts by DP2X.FLAGS_START_MAX_MS, skips the red-row count and checks
 * no further market page past DP2X.RUN_HARD_MS; DP2_FLAGS_AT is stamped only after every page was checked. */
function dp2GuardFlags_(slow) {
  var why = '', e = dp2RunElapsed_();
  if (slow) why = 'the first page was kept (a slow run)';
  else if (!dp2FlagsDueCore_(new Date().getTime(), dp2Prop_(DP2_FLAGS_AT_PROP_), DP2X.FLAGS_EVERY_MS)) why = 'a pass ran in the last ' + Math.round(DP2X.FLAGS_EVERY_MS / 3600000) + ' h';
  else if (e > DP2X.FLAGS_START_MAX_MS) why = Math.round(e / 1000) + ' s used (it starts by ' + Math.round(DP2X.FLAGS_START_MAX_MS / 1000) + ' s)';
  if (why) { dp2StepLog_('stale-row flags skipped: ' + why); return null; }
  var out = null, done = false;
  try { out = dp2EnsureStaleFlags_({ count: false, deadlineMs: DP2X.RUN_HARD_MS }); } catch (eF) { out = null; Logger.log('stale-row flags skipped: ' + eF); }
  if (out) { done = true; for (var i = 0; i < out.length; i++) if (out[i].late) done = false; }
  if (done) { try { PropertiesService.getScriptProperties().setProperty(DP2_FLAGS_AT_PROP_, String(new Date().getTime())); } catch (eS) {} }
  dp2StepLog_('stale-row flags ' + (done ? 'done' : 'stopped'));
  return out;
}
/* PURE (v1.4.12): the dp2SelfTest line of the run-guard rules on fixed inputs. */
function dp2GuardCoreOk_() {
  try {
    var f1 = dp2DrawAdmitCore_(150000, true, [999999], 150000, 330000, 90000), f2 = dp2DrawAdmitCore_(150001, true, [], 150000, 330000, 90000);
    var s1 = dp2DrawAdmitCore_(200000, false, [100000, 40000], 150000, 330000, 90000);
    var s2 = dp2DrawAdmitCore_(226500, false, [], 150000, 330000, 90000), s3 = dp2DrawAdmitCore_(226501, false, [], 150000, 330000, 90000);
    var nt = dp2DrawKeptNote_(f2, 151000, 150000) === 'its drawing step would have started at 151 s (limit 150 s)' &&
             dp2DrawKeptNote_(s3, 226501, 150000) === 'its drawing needs about 104 s and 103 s were left before 5.5 min';
    var t = 1764900000000, h6 = 21600000;
    var due = dp2FlagsDueCore_(t, '', h6) && dp2FlagsDueCore_(t, 'x', h6) && dp2FlagsDueCore_(t, String(t - h6), h6) &&
              !dp2FlagsDueCore_(t, String(t - h6 + 1), h6) && dp2FlagsDueCore_(t, String(t + 60000), h6);
    return f1.admit && !f2.admit && s1.admit && s1.need === 115000 && s2.admit && !s3.admit && nt && due;
  } catch (e) { return false; }
}
/* PURE: the note for a copied cockpit status whose state reads 'running' ('' otherwise). lastRun is that line's
 * 'Last run yyyy-MM-dd HH:mm:ss' (Riyadh), which a running render stamps with its start. */
function dp2RpRunningNoteCore_(status, lastRun, nowMs) {
  var s = /\|\s*status:\s*([A-Za-z_]+)/.exec(String(status || ''));
  if (!s || s[1].toLowerCase() !== 'running') return '';
  var m = /^(\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2})(?::(\d{2}))?/.exec(String(lastRun || ''));
  var age = m ? (nowMs - Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4] - 3, +m[5], +(m[6] || 0))) / 60000 : null;
  var at = m ? ' started ' + m[4] + ':' + m[5] : '';
  if (age !== null && age < DP2_RP_BUSY_MIN_) return 'a cockpit render' + at + ' is in progress; until it finishes, read the seats below as the previous render\'s';
  return 'the cockpit render' + at + ' did not finish (Apps Script stops an execution at 6 minutes; it wrote no receipt); read the seats below as the previous render\'s until the cockpit shows a finished run';
}
/* v1.2.34 [RENDER-PRIORITY] (gate on): yield while a decision render runs; otherwise the page built longest ago first. */
function dp2RpBuildBoth_(ss, t0, noYield) {
  if (!noYield && dp2RpBusy_(new Date().getTime())) {
    var ym = 'Decision Pages v2 yielded: a Top_10 / Portfolio_Decision render is running (TFB_RENDER_PRIORITY); both pages are rebuilt at the next hourly run';
    try { Logger.log(ym); } catch (eL) {}
    try { ss.toast(ym, 'Decision Pages v2 ' + DP2_VERSION, 8); } catch (eT) {}
    return { ok: true, yielded: true, ms: Date.now() - t0 };
  }
  var order = dp2RpOrderCore_(dp2Prop_(DP2_RP_BUILT_PROP_));
  var res = { pd: null, t10: null }, skipped = '', firstErr = null, skipNote = '';
  var guard = dp2GuardOn_(), keptFirst = false, kept = '';   // v1.4.12 [RUN-GUARD]
  DP2_GUARD_RUN_ = guard;
  for (var i = 0; i < order.length; i++) {
    var page = order[i];
    if (keptFirst) { res[page] = { rows: 0, skipped: true, slow: true }; skipped = page; dp2StepLog_(page + ' skipped: the first page was kept (a slow run)'); continue; }   // v1.4.12
    var adm = i > 0 ? dp2BudgetAdmit_(page) : null;   // v1.4.10 [RUN-BUDGET]
    if (adm && !adm.admit) { res[page] = { rows: 0, skipped: true }; skipped = page; skipNote = dp2BudgetSkipNote_(adm); dp2StepLog_(page + ' skipped: ' + skipNote); continue; }
    var pageT0 = new Date().getTime();
    dp2StepLog_(page + ' start');   // v1.4.11 [STEP-LOG]
    DP2_GUARD_FIRST_ = i === 0; DP2_GUARD_NOTE_ = ''; DP2_DRAW_T0_ = 0;   // v1.4.12
    try { res[page] = page === 'pd' ? buildPortfolioDecisionV2() : buildTop10V2(); }
    catch (eB) { res[page] = { rows: 0, error: String(eB && eB.message || eB) }; if (!firstErr) firstErr = eB; }
    if (guard && res[page] && res[page].late) {   // v1.4.12: nothing on the page was cleared; stamped as tried, like a failed page
      res[page].note = DP2_GUARD_NOTE_; kept = page; if (i === 0) keptFirst = true;
      dp2StepLog_(page + ' kept: ' + DP2_GUARD_NOTE_);
      dp2RpStamp_(page, new Date().getTime());
      continue;
    }
    if (res[page] && res[page].error === undefined) dp2PageMsRecord_(page, new Date().getTime() - pageT0);   // a failed build is not a build time
    if (guard && DP2_DRAW_T0_ && res[page] && res[page].error === undefined) dp2PageMsRecord_(page + '_draw', new Date().getTime() - DP2_DRAW_T0_);   // v1.4.12
    dp2StepLog_(page + (res[page] && res[page].error !== undefined ? ' failed' : ' done') + ' in ' + Math.round((new Date().getTime() - pageT0) / 1000) + 's');
    dp2RpStamp_(page, new Date().getTime());
  }
  DP2_GUARD_RUN_ = false;   // v1.4.12
  var name = function (p) { return p === 'pd' ? DP2.SHEET_PD : DP2.SHEET_T10; };
  var part = function (p) {
    var r = res[p];
    if (r.late) return name(p) + ' kept as it was (' + r.note + '; nothing on it was cleared)';   // v1.4.12
    if (r.slow) return name(p) + ' NOT rebuilt (the first page was kept: a slow run)';   // v1.4.12
    if (r.skipped) return name(p) + ' NOT rebuilt (' + skipNote + '; it goes first at the next hourly run)';
    if (r.error) return name(p) + ' FAILED (' + r.error + ')';
    return name(p) + ' (' + r.rows + ' rows)';
  };
  var msg = 'Decision Pages v2 built in ' + Math.round((Date.now() - t0) / 1000) + 's - ' + part(order[0]) + ' \u00b7 ' + part(order[1]);
  if (guard) dp2GuardFlags_(keptFirst);   // v1.4.12 [RUN-GUARD]
  else {
    try { dp2EnsureStaleFlags_(); } catch (eF) { Logger.log('stale-row flags skipped: ' + eF); }
    dp2StepLog_('stale-row flags done');   // v1.4.11 [STEP-LOG]
  }
  try { ss.toast(msg, 'Decision Pages v2 ' + DP2_VERSION, skipped || kept || firstErr ? 20 : 8); } catch (e) {}
  if (firstErr) throw firstErr;
  return { ok: true, pd: res.pd, t10: res.t10, ms: Date.now() - t0, order: order.join(',') };
}
/* PURE (v1.2.34, gate on): a fresh series that starts after the cached one keeps the cached bars before its first
 * date, capped at the longer of the two, so a six-month fetch for a Top_10 seat that is also a holding (Top_10 may now
 * be built first) never truncates the longer history the holding's exit replay needs; the fresh bars win from their
 * first date on. Codex P2 on PR #920. Returns fresh itself when there is nothing older to keep. Never throws. */
function dp2RpKeepOlder_(cached, fresh) {
  try {
    if (!cached || !cached.bars || !cached.bars.length || !fresh || !fresh.bars || !fresh.bars.length) return fresh;
    var first = fresh.bars[0].date, older = [];
    for (var i = 0; i < cached.bars.length; i++) if (cached.bars[i].date < first) older.push(cached.bars[i]);
    if (!older.length) return fresh;
    var o = {};
    for (var k in fresh) if (fresh.hasOwnProperty(k)) o[k] = fresh[k];
    var cap = Math.max(cached.bars.length, fresh.bars.length);
    o.bars = older.concat(fresh.bars);
    if (o.bars.length > cap) o.bars = o.bars.slice(o.bars.length - cap);
    o.keep = Math.max(fresh.keep || 0, o.bars.length);   // the cache writer keeps max(KEEP_BARS, keep) bars
    return o;
  } catch (e) { return fresh; }
}
/* (v1.2.34, gate on): the cache writer keeps max(KEEP_BARS, keep) bars per entry, and an entry read back from the sheet
 * carries no keep, so every write cut it to KEEP_BARS (130) - the history a holding fetched with a wider range was lost
 * at the next write. Each cached entry keeps the bars it holds (the writer still caps at KEEP_BARS_MAX). */
function dp2RpKeepLengths_(cache) {
  try { for (var k in cache) if (cache.hasOwnProperty(k) && cache[k] && cache[k].bars) cache[k].keep = Math.max(cache[k].keep || 0, cache[k].bars.length); } catch (e) {}
  return cache;
}
/* v1.2.34: the dp2SelfTest line while the gate is on - the three PURE rules on fixed inputs. */
function dp2RpCoreOk_() {
  try {
    var now = Date.UTC(2026, 10, 5, 0, 0, 0);   // 03:00 Riyadh
    var iso = function (minAgo) { return new Date(now - minAgo * 60000).toISOString(); };
    var busy = dp2RpBusyCore_(JSON.stringify({ started: iso(2) }), '', now) && dp2RpBusyCore_('', JSON.stringify({ claim: { at_ms: now - 60000 } }), now) &&
               !dp2RpBusyCore_(JSON.stringify({ started: iso(9) }), JSON.stringify({ claim: { at_ms: now - 8 * 60000 } }), now) && !dp2RpBusyCore_('junk', 'junk', now);
    var ord = dp2RpOrderCore_('').join(',') === 'pd,t10' && dp2RpOrderCore_(JSON.stringify({ pd: 5, t10: 3 })).join(',') === 't10,pd' &&
              dp2RpOrderCore_(JSON.stringify({ pd: 5 })).join(',') === 't10,pd' && dp2RpOrderCore_(JSON.stringify({ pd: 3, t10: 5 })).join(',') === 'pd,t10';
    var run = function (hm) { return dp2RpRunningNoteCore_('Last run 2026-11-05 ' + hm + ' | status: running\u2026', '2026-11-05 ' + hm, now); };
    var note = /did not finish/.test(run('02:40:00')) && /in progress/.test(run('02:58:00')) &&
               dp2RpRunningNoteCore_('Last run 2026-11-05 02:40:00 | status: OK | output: WITHHELD', '2026-11-05 02:40:00', now) === '';
    return busy && ord && note;
  } catch (e) { return false; }
}
/* v1.3.0 [REFRESH-SLOTS]: the v2 pages on a daily schedule, one page per execution. Runs only from the time trigger
 * dp2InstallSlotTrigger installs; without it nothing below runs. */
var DP2_SLOT_HOURS_PROP_ = 'DP2_REFRESH_HOURS';         // Riyadh hours, e.g. '7,9,11,13,15,17,19,21,23,0'; 'off' = none
var DP2_SLOT_DONE_PROP_ = 'DP2_SLOT_DONE';              // {slot: 'yyyy-MM-dd HH', pd: 0|1, t10: 0|1, tries: {pd, t10}}
var DP2_SLOT_CLAIM_PROP_ = 'DP2_SLOT_CLAIM';            // epoch ms while a slot build runs ('' = none)
var DP2_SLOT_DRAW_PROP_ = 'DP2_SLOT_DRAW_START_MAX_S';  // seconds; a later drawing step keeps the previous page
var DP2_SLOT_HANDLER_ = 'dp2SlotTick';
var DP2_SLOT_EVERY_MIN_ = 10;
var DP2_SLOT_DEFAULT_ = [0, 7, 9, 11, 13, 15, 17, 19, 21, 23];
var DP2_SLOT_FALLBACK_MIN_ = 40;    // without a finished main-page render in the slot hour, build from this minute on
var DP2_SLOT_MAX_TRIES_ = 2;        // per page and slot
var DP2_SLOT_DRAW_DEFAULT_S_ = 150;
var DP2_SLOT_RUN_ = false, DP2_SLOT_DRAW_MS_ = 0;
/* PURE: the slot hours, sorted and unique. Blank or nothing readable -> the default ten; 'off' / 'none' -> none. */
function dp2SlotHoursCore_(raw) {
  var s = String(raw === null || raw === undefined ? '' : raw).replace(/^\s+|\s+$/g, '').toLowerCase();
  if (s === 'off' || s === 'none') return [];
  var out = [], parts = s.split(/[\s,;]+/);
  for (var i = 0; i < parts.length; i++) {
    if (!/^\d{1,2}$/.test(parts[i])) continue;
    var h = +parts[i];
    if (h >= 0 && h <= 23 && out.indexOf(h) < 0) out.push(h);
  }
  return (out.length ? out : DP2_SLOT_DEFAULT_.slice()).sort(function (a, b) { return a - b; });
}
/* PURE: the state of slot `key` ('yyyy-MM-dd HH', Riyadh); a state of another slot, or an unreadable one, starts empty. */
function dp2SlotStateCore_(raw, key) {
  var st = null;
  try { st = JSON.parse(String(raw || '')); } catch (e) { st = null; }
  if (!st || typeof st !== 'object' || st.slot !== key) st = { slot: key, pd: 0, t10: 0, tries: { pd: 0, t10: 0 } };
  if (!st.tries || typeof st.tries !== 'object') st.tries = { pd: 0, t10: 0 };
  st.pd = st.pd ? 1 : 0; st.t10 = st.t10 ? 1 : 0;
  st.tries.pd = +st.tries.pd || 0; st.tries.t10 = +st.tries.t10 || 0;
  return st;
}
/* PURE: the hour ('yyyy-MM-dd HH') of the main page's last FINISHED render, from its status line in the first six rows
 * ('Last run yyyy-MM-dd HH:mm:ss | status: ok ...'); '' when there is none or that render is running or failed. */
function dp2SlotMainKeyCore_(values) {
  for (var r = 0; r < values.length && r < 6; r++) {
    for (var c = 0; c < values[r].length; c++) {
      var s = String(values[r][c] === null || values[r][c] === undefined ? '' : values[r][c]);
      if (s.indexOf('Last run ') !== 0) continue;
      var m = /^Last run (\d{4}-\d{2}-\d{2}) (\d{2}):\d{2}/.exec(s), st = /\|\s*status:\s*([A-Za-z_]+)/.exec(s);
      return (m && st && st[1].toLowerCase() === 'ok') ? m[1] + ' ' + m[2] : '';
    }
  }
  return '';
}
/* PURE: the drawing-step limit in ms (DP2_SLOT_DRAW_START_MAX_S; 30-330 s, otherwise the default 150 s). */
function dp2SlotDrawMaxMsCore_(raw) {
  var t = String(raw === null || raw === undefined ? '' : raw).replace(/^\s+|\s+$/g, '');
  var n = t === '' ? NaN : Number(t);
  if (!isFinite(n) || n < 30 || n > 330) n = DP2_SLOT_DRAW_DEFAULT_S_;
  return Math.round(n * 1000);
}
/* PURE: what one tick does. key / minute = the Riyadh hour ('yyyy-MM-dd HH') and minute now; mainKey = dp2SlotMainKeyCore_;
 * busy = a Top_10 / Portfolio_Decision render runs; claimAgeMin = minutes since a slot build claimed the run (null = no
 * claim); builtRaw = DP2_LAST_BUILT. Returns {act: 'idle' | 'wait' | 'build', page: 'pd' | 't10' | '', why}. */
function dp2SlotPlanCore_(hours, key, minute, stateRaw, mainKey, busy, claimAgeMin, builtRaw) {
  var hour = +String(key).slice(11, 13);
  if (hours.indexOf(hour) < 0) return { act: 'idle', page: '', why: 'not a refresh hour (' + (hours.length ? hours.join(',') : 'off') + ')' };
  var st = dp2SlotStateCore_(stateRaw, key), order = dp2RpOrderCore_(builtRaw), fresh = [], retry = [];
  for (var i = 0; i < order.length; i++) {
    var pg = order[i];
    if (!st[pg] && st.tries[pg] < DP2_SLOT_MAX_TRIES_) (st.tries[pg] ? retry : fresh).push(pg);
  }
  var due = fresh.concat(retry);   // a page not yet tried in this slot goes before a retry (Codex P2 on #961)
  if (!due.length) return { act: 'idle', page: '', why: (st.pd && st.t10) ? 'both pages built in this slot' : 'the tries of this slot are used up' };
  if (claimAgeMin !== null && claimAgeMin >= 0 && claimAgeMin < DP2_RP_BUSY_MIN_) return { act: 'wait', page: due[0], why: 'a v2 build started ' + Math.floor(claimAgeMin) + ' min ago' };
  if (busy) return { act: 'wait', page: due[0], why: 'a Top_10 / Portfolio_Decision render is running' };
  if (mainKey !== key && minute < DP2_SLOT_FALLBACK_MIN_) return { act: 'wait', page: due[0], why: 'waiting for the main-page render of this hour (until minute ' + DP2_SLOT_FALLBACK_MIN_ + ')' };
  return { act: 'build', page: due[0], why: mainKey === key ? 'after the main-page render of this hour' : 'no finished main-page render this hour; built from minute ' + DP2_SLOT_FALLBACK_MIN_ };
}
/* PURE (v1.3.1): the slot to go on with in an hour that is not a slot hour - prevKey ('yyyy-MM-dd HH', the hour before)
 * when that hour is a slot hour whose state still has a page to build with tries left; '' otherwise. */
function dp2SlotCarryCore_(hours, key, prevKey, stateRaw) {
  if (hours.indexOf(+String(key).slice(11, 13)) >= 0 || hours.indexOf(+String(prevKey).slice(11, 13)) < 0) return '';
  var st = dp2SlotStateCore_(stateRaw, prevKey);
  for (var i = 0; i < 2; i++) {
    var pg = i ? 't10' : 'pd';
    if (!st[pg] && st.tries[pg] < DP2_SLOT_MAX_TRIES_) return prevKey;
  }
  return '';
}
/* v1.4.13 [PD-FOLLOW]: Script Property DP2_PD_FOLLOW (default ON; 0 / off / false / no = the 1.4.12 slots). */
var DP2_PD_FOLLOW_PROP_ = 'DP2_PD_FOLLOW';
function dp2PdFollowOn_() { return !/^\s*(0|off|false|no)\s*$/i.test(dp2Prop_(DP2_PD_FOLLOW_PROP_)); }
/* PURE: epoch ms of 'yyyy-MM-dd HH[:mm[:ss]]' read as local time `offMin` minutes east of UTC; NaN when unreadable. */
function dp2ZoneMsCore_(s, offMin) {
  var m = /^(\d{4})-(\d{2})-(\d{2}) (\d{2})(?::(\d{2}))?(?::(\d{2}))?/.exec(String(s === null || s === undefined ? '' : s));
  if (!m || typeof offMin !== 'number' || !isFinite(offMin)) return NaN;
  return Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +(m[5] || 0), +(m[6] || 0)) - offMin * 60000;
}
/* PURE: the same, read as Riyadh time (UTC+3, no daylight saving): the slot keys. */
function dp2RiyadhMsCore_(s) { return dp2ZoneMsCore_(s, 180); }
/* PURE: minutes east of UTC of a 'Z' offset ('+0300', '-0430'); NaN when unreadable. */
function dp2OffsetMinCore_(z) {
  var m = /^([+-])(\d{2})(\d{2})$/.exec(String(z === null || z === undefined ? '' : z));
  return m ? (m[1] === '-' ? -1 : 1) * (+m[2] * 60 + +m[3]) : NaN;
}
/* Codex P2 on #1196: Portfolio_Decision writes its 'Last run' in the script's own time zone (pdStatusLine_ in
 * 10_My_Portfolio.gs); its offset at nowMs, in minutes east of UTC - Riyadh's 180 when it cannot be read. */
function dp2ScriptOffsetMin_(nowMs) {
  try {
    var z = Session.getScriptTimeZone();
    var off = (typeof z === 'string' && z) ? dp2OffsetMinCore_(Utilities.formatDate(new Date(nowMs), z, 'Z')) : NaN;
    return isFinite(off) ? off : 180;
  } catch (e) { return 180; }
}
/* PURE: 'HH:mm' in Riyadh time of epoch ms; '?' when unreadable. */
function dp2RiyadhHmCore_(ms) {
  if (typeof ms !== 'number' || !isFinite(ms)) return '?';
  var t = new Date(ms + 3 * 3600000), p = function (n) { return (n < 10 ? '0' : '') + n; };
  return p(t.getUTCHours()) + ':' + p(t.getUTCMinutes());
}
/* PURE: the FINISHED Portfolio_Decision run in its status line (B2: 'Last run yyyy-MM-dd HH:mm:ss | status: ok ...'),
 * epoch ms, its time read `offMin` minutes east of UTC (the script's zone; Riyadh's 180 when not given); NaN when there
 * is none, or that run is running or failed. */
function dp2PdRunMsCore_(status, offMin) {
  var s = String(status === null || status === undefined ? '' : status);
  var m = /Last run (\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})/.exec(s), st = /\|\s*status:\s*([A-Za-z_]+)/.exec(s);
  return (m && st && st[1].toLowerCase() === 'ok') ? dp2ZoneMsCore_(m[1], typeof offMin === 'number' && isFinite(offMin) ? offMin : 180) : NaN;
}
/* PURE: the one follow-up build of Portfolio_Decision_v2 in slot `key` ('yyyy-MM-dd HH'). stateRaw = DP2_SLOT_DONE;
 * builtRaw = DP2_LAST_BUILT (its pd time stands in for a slot state without 'pdAt'); pdStatus = Portfolio_Decision!B2;
 * busy / claimAgeMin as for dp2SlotPlanCore_; pdOffMin = the script zone's offset (dp2ScriptOffsetMin_; 180 when not
 * given). Returns {act: 'follow' | 'wait' | 'none', why}. Never throws. */
function dp2PdFollowCore_(on, key, stateRaw, builtRaw, pdStatus, busy, claimAgeMin, pdOffMin) {
  try {
    if (!on) return { act: 'none', why: 'off' };
    var st = dp2SlotStateCore_(stateRaw, key);
    if (!st.pd) return { act: 'none', why: 'not built in this slot' };
    if (st.follow) return { act: 'none', why: 'already built again in this slot' };
    var b = null;
    try { b = JSON.parse(String(builtRaw || '')); } catch (eJ) { b = null; }
    var at = typeof st.pdAt === 'number' ? st.pdAt : (b && typeof b === 'object' && typeof b.pd === 'number' ? b.pd : NaN);
    var slotMs = dp2RiyadhMsCore_(key);
    if (!isFinite(at) || !isFinite(slotMs) || at < slotMs) return { act: 'none', why: 'no build time in this slot' };
    var run = dp2PdRunMsCore_(pdStatus, pdOffMin);
    if (!isFinite(run)) return { act: 'none', why: 'no finished Portfolio_Decision run' };
    if (run <= at) return { act: 'none', why: 'built after the last Portfolio_Decision run' };
    if (claimAgeMin !== null && claimAgeMin >= 0 && claimAgeMin < DP2_RP_BUSY_MIN_) return { act: 'wait', why: 'a v2 build started ' + Math.floor(claimAgeMin) + ' min ago' };
    if (busy) return { act: 'wait', why: 'a Top_10 / Portfolio_Decision render is running' };
    return { act: 'follow', why: 'rebuilt after the Portfolio_Decision run of ' + dp2RiyadhHmCore_(run) + ' (the ' + dp2RiyadhHmCore_(at) + ' build read the run before)' };
  } catch (e) { return { act: 'none', why: 'unreadable' }; }
}
/* v1.4.13: the follow rule on fixed inputs (dp2SelfTest's refresh-slots line). */
function dp2PdFollowCoreOk_() {
  try {
    var k = '2026-12-06 09', at = Date.UTC(2026, 11, 6, 6, 3, 0);
    var st = function (o) { var s = { slot: k, pd: 1, t10: 0, tries: { pd: 1, t10: 0 }, pdAt: at }; for (var x in o) if (o.hasOwnProperty(x)) s[x] = o[x]; return JSON.stringify(s); };
    var ln = function (t, s) { return 'Last run 2026-12-06 ' + t + ' | status: ' + s; };
    var f = function (stRaw, line, busy, claim) { return dp2PdFollowCore_(true, k, stRaw, '', line, busy, claim).act; };
    return f(st({}), ln('09:20:00', 'ok'), false, null) === 'follow' && f(st({}), ln('09:02:59', 'ok'), false, null) === 'none' &&
           f(st({}), ln('09:20:00', 'running\u2026'), false, null) === 'none' && f(st({ follow: 1 }), ln('09:20:00', 'ok'), false, null) === 'none' &&
           f(st({ pd: 0 }), ln('09:20:00', 'ok'), false, null) === 'none' && f(st({}), ln('09:20:00', 'ok'), true, null) === 'wait' &&
           f(st({}), ln('09:20:00', 'ok'), false, 3) === 'wait' && dp2PdFollowCore_(false, k, st({}), '', ln('09:20:00', 'ok'), false, null).act === 'none' &&
           dp2RiyadhMsCore_('2026-12-06 09') === Date.UTC(2026, 11, 6, 6, 0, 0) && dp2RiyadhHmCore_(at) === '09:03' &&
           dp2PdFollowCore_(true, k, st({}), '', 'Last run 2026-12-06 06:20:00 | status: ok', false, null, 0).act === 'follow' &&
           dp2PdFollowCore_(true, k, st({}), '', 'Last run 2026-12-06 06:02:00 | status: ok', false, null, 0).act === 'none';
  } catch (e) { return false; }
}
/* (v1.3.0) a slot build that reaches the drawing step late keeps the page it would clear. False outside a slot build. */
function dp2SlotTooLate_() { return DP2_SLOT_RUN_ && dp2RunElapsed_() > DP2_SLOT_DRAW_MS_; }
/* The time trigger: at most ONE page per execution. */
function dp2SlotTick() {
  dp2RunStart_();
  var now = new Date(), nowMs = now.getTime(), p = null;
  try { p = PropertiesService.getScriptProperties(); } catch (eP) { return { act: 'idle', page: '', why: 'Script Properties unreadable' }; }
  var key = Utilities.formatDate(now, DP2.TZ, 'yyyy-MM-dd HH'), minute = +Utilities.formatDate(now, DP2.TZ, 'mm');
  var hours = dp2SlotHoursCore_(p.getProperty(DP2_SLOT_HOURS_PROP_)), carry = '', follow = '', followOn = dp2PdFollowOn_();
  if (hours.indexOf(+key.slice(11, 13)) < 0) {   // v1.3.1 [SLOT-CARRY]: a slot left unfinished goes on in the next hour
    var prevKey = Utilities.formatDate(new Date(nowMs - 3600000), DP2.TZ, 'yyyy-MM-dd HH');
    carry = dp2SlotCarryCore_(hours, key, prevKey, p.getProperty(DP2_SLOT_DONE_PROP_));
    if (!carry) {   // v1.4.13 [PD-FOLLOW]: the slot of the hour before may still owe Portfolio_Decision_v2 its follow-up
      if (!followOn || hours.indexOf(+prevKey.slice(11, 13)) < 0) return { act: 'idle', page: '', why: 'not a refresh hour' };
      follow = prevKey;
    }
    key = carry || follow; minute = 60;
  }
  var mainKey = '';
  if (!follow) { try { var src = dp2Sheet_(DP2.SRC_T10, false); if (src) mainKey = dp2SlotMainKeyCore_(src.getRange(1, 1, 6, Math.min(26, Math.max(1, src.getMaxColumns()))).getValues()); } catch (eM) { mainKey = ''; } }
  var claimRaw = String(p.getProperty(DP2_SLOT_CLAIM_PROP_) || ''), claimMs = Number(claimRaw);
  var claimAge = (claimRaw !== '' && isFinite(claimMs)) ? (nowMs - claimMs) / 60000 : null, busyNow = dp2RpBusy_(nowMs);
  var plan = follow ? { act: 'idle', page: '', why: 'not a refresh hour' } : dp2SlotPlanCore_(hours, key, minute, p.getProperty(DP2_SLOT_DONE_PROP_), mainKey, busyNow, claimAge, p.getProperty(DP2_RP_BUILT_PROP_));
  plan.slot = key;
  if (carry && plan.act === 'build') plan.why = 'carried over from the ' + carry.slice(11, 13) + ':00 slot';   // v1.3.1
  if (plan.act !== 'build' && followOn && dp2SlotStateCore_(p.getProperty(DP2_SLOT_DONE_PROP_), key).pd && !dp2SlotStateCore_(p.getProperty(DP2_SLOT_DONE_PROP_), key).follow) {   // v1.4.13
    var pdStatus = '';
    try { var pdSh = dp2Sheet_(DP2.SRC_PD, false); if (pdSh) pdStatus = pdSh.getRange(2, 2).getValue(); } catch (eS) { pdStatus = ''; }
    var fl = dp2PdFollowCore_(true, key, p.getProperty(DP2_SLOT_DONE_PROP_), p.getProperty(DP2_RP_BUILT_PROP_), pdStatus, busyNow, claimAge, dp2ScriptOffsetMin_(nowMs));
    if (fl.act === 'follow') plan = { act: 'build', page: 'pd', why: fl.why, slot: key, follow: true };
    else if (fl.act === 'wait' && follow) plan = { act: 'wait', page: 'pd', why: 'follow-up: ' + fl.why, slot: key };
  }
  if (follow && plan.act === 'idle') return { act: 'idle', page: '', why: 'not a refresh hour' };   // v1.4.13: nothing to do: no line, as before
  if (plan.act !== 'build') { try { Logger.log('v2 refresh slot ' + key + ': ' + plan.act + ' - ' + plan.why); } catch (eL) {} return plan; }
  // the try is recorded first: Apps Script stops an execution at 6 minutes and runs nothing after that
  var st = dp2SlotStateCore_(p.getProperty(DP2_SLOT_DONE_PROP_), key);
  if (plan.follow) st.follow = 1; else st.tries[plan.page]++;   // v1.4.13: a follow-up spends no try
  p.setProperty(DP2_SLOT_DONE_PROP_, JSON.stringify(st));
  p.setProperty(DP2_SLOT_CLAIM_PROP_, String(nowMs));
  DP2_SLOT_DRAW_MS_ = dp2SlotDrawMaxMsCore_(p.getProperty(DP2_SLOT_DRAW_PROP_));
  DP2_SLOT_RUN_ = true;
  DP2X_MEMO_ = {};
  var res = null, err = null;
  try { res = plan.page === 'pd' ? buildPortfolioDecisionV2() : buildTop10V2(); }
  catch (eB) { err = eB; }
  DP2_SLOT_RUN_ = false;
  try { p.setProperty(DP2_SLOT_CLAIM_PROP_, ''); } catch (eC) {}
  var name = plan.page === 'pd' ? DP2.SHEET_PD : DP2.SHEET_T10, out = { act: 'built', page: plan.page, why: plan.why, slot: key };
  if (plan.follow) out.follow = true;   // v1.4.13
  if (err) {
    out.act = 'failed'; out.why = String(err && err.message || err);
  } else if (res && res.late) {
    out.act = 'kept'; out.why = 'its drawing step would have started at ' + Math.round(res.ms / 1000) + ' s (limit ' + Math.round(DP2_SLOT_DRAW_MS_ / 1000) + ' s); the previous page stays and the next tick tries again';
  } else {
    st = dp2SlotStateCore_(p.getProperty(DP2_SLOT_DONE_PROP_), key);
    st[plan.page] = 1;
    if (plan.page === 'pd' && followOn) st.pdAt = nowMs;   // v1.4.13 [PD-FOLLOW]: when this build began
    p.setProperty(DP2_SLOT_DONE_PROP_, JSON.stringify(st));
    dp2RpStamp_(plan.page, new Date().getTime());
    out.rows = res && res.rows;
    try { dp2EnsureStaleFlags_(); } catch (eF) { Logger.log('stale-row flags skipped: ' + eF); }
  }
  try { Logger.log('v2 refresh slot ' + key + ': ' + name + ' ' + out.act + ' - ' + out.why); } catch (eL2) {}
  if (err) throw err;
  return out;
}
function dp2RemoveSlotTrigger_() {
  var trs = ScriptApp.getProjectTriggers(), n = 0;
  for (var i = 0; i < trs.length; i++) if (trs[i].getHandlerFunction() === DP2_SLOT_HANDLER_) { ScriptApp.deleteTrigger(trs[i]); n++; }
  return n;
}
function dp2InstallSlotTrigger() {
  var hourly = dp2RemoveTrigger(), old = dp2RemoveSlotTrigger_();
  ScriptApp.newTrigger(DP2_SLOT_HANDLER_).timeBased().everyMinutes(DP2_SLOT_EVERY_MIN_).create();
  var hours = dp2SlotHoursCore_(dp2Prop_(DP2_SLOT_HOURS_PROP_));
  var msg = 'v2 refresh slots installed: ' + DP2_SLOT_HANDLER_ + ' checks every ' + DP2_SLOT_EVERY_MIN_ + ' min and builds each v2 page once in each slot hour, one page per execution, after the main-page render of that hour.\n' +
    'Slot hours (Riyadh, Script Property ' + DP2_SLOT_HOURS_PROP_ + '): ' + (hours.length ? hours.join(', ') + ' = ' + hours.length + ' a day per page' : 'off') + '.' +
    (hourly ? '\nRemoved the hourly buildDecisionPagesV2 trigger (' + hourly + ').' : '') + (old ? '\nReplaced ' + old + ' earlier slot trigger(s).' : '');
  dp2Notify_(msg, 'Decision Pages v2 ' + DP2_VERSION);
  return msg;
}
function dp2RemoveSlotTrigger() {
  var n = dp2RemoveSlotTrigger_();
  var msg = n ? 'Removed ' + n + ' v2 refresh-slot trigger(s). The pages stay; they refresh only from the menu until a trigger is installed again.' : 'No v2 refresh-slot trigger was installed.';
  dp2Notify_(msg, 'Decision Pages v2 ' + DP2_VERSION);
  return n;
}
/* read-only: the schedule, this slot's state and the last builds. */
function dp2SlotStatus() {
  var props = {}, n = 0;
  try { props = PropertiesService.getScriptProperties().getProperties() || {}; } catch (eP) { props = {}; }
  try { ScriptApp.getProjectTriggers().forEach(function (tr) { if (tr.getHandlerFunction() === DP2_SLOT_HANDLER_) n++; }); } catch (eT) {}
  var hours = dp2SlotHoursCore_(props[DP2_SLOT_HOURS_PROP_]), built = null;
  try { built = JSON.parse(String(props[DP2_RP_BUILT_PROP_] || '')); } catch (eB) { built = null; }
  var at = function (ms) { return typeof ms === 'number' ? Utilities.formatDate(new Date(ms), DP2.TZ, 'yyyy-MM-dd HH:mm') : 'never'; };
  var lines = [
    (n ? 'ON' : 'OFF') + ': ' + n + ' ' + DP2_SLOT_HANDLER_ + ' trigger(s), every ' + DP2_SLOT_EVERY_MIN_ + ' min',
    'Slot hours (Riyadh): ' + (hours.length ? hours.join(', ') + ' = ' + hours.length + ' a day per page' : 'off') + (props[DP2_SLOT_HOURS_PROP_] ? '' : ' (default)'),
    'Last slot: ' + String(props[DP2_SLOT_DONE_PROP_] || 'none'),
    'Last builds: ' + DP2.SHEET_PD + ' ' + at(built && built.pd) + ' \u00b7 ' + DP2.SHEET_T10 + ' ' + at(built && built.t10),
    'Drawing-step limit: ' + Math.round(dp2SlotDrawMaxMsCore_(props[DP2_SLOT_DRAW_PROP_]) / 1000) + ' s',
    'Follow Portfolio_Decision (' + DP2_PD_FOLLOW_PROP_ + '): ' + (/^\s*(0|off|false|no)\s*$/i.test(String(props[DP2_PD_FOLLOW_PROP_] || '')) ? 'off' : 'on - ' + DP2.SHEET_PD + ' is built once more in a slot when ' + DP2.SRC_PD + ' finishes after it')   // v1.4.13
  ];
  var msg = lines.join('\n');
  dp2Notify_(msg, 'Decision Pages v2 ' + DP2_VERSION + ' - refresh slots');
  return msg;
}
/* v1.3.0: the dp2SelfTest line while the slot trigger is installed - the PURE rules on fixed inputs. */
function dp2SlotCoreOk_() {
  try {
    var hrs = dp2SlotHoursCore_('').join(',') === DP2_SLOT_DEFAULT_.join(',') && dp2SlotHoursCore_('off').length === 0 &&
              dp2SlotHoursCore_(' 23, 7;7 x 25 ').join(',') === '7,23';
    var k = '2026-11-11 15', mk = dp2SlotMainKeyCore_([['TOP'], ['Status', 'Last run 2026-11-11 15:07:09 | status: ok | output: EXECUTABLE']]);
    var plan = function (min, st, mkey, busy, claim) { return dp2SlotPlanCore_([15], k, min, st, mkey, busy, claim, ''); };
    var done = JSON.stringify({ slot: k, pd: 1, t10: 0, tries: { pd: 1, t10: 0 } });
    var pl = mk === k && dp2SlotMainKeyCore_([['Status', 'Last run 2026-11-11 15:07:09 | status: running']]) === '' &&
             plan(10, '', k, false, null).page === 'pd' && plan(10, done, k, false, null).page === 't10' &&
             plan(10, '', '2026-11-11 14', false, null).act === 'wait' && plan(41, '', '', false, null).act === 'build' &&
             plan(10, '', k, true, null).act === 'wait' && plan(10, '', k, false, 3).act === 'wait' && plan(10, '', k, false, 8).act === 'build' &&
             dp2SlotPlanCore_([16], k, 10, '', k, false, null, '').act === 'idle' &&
             plan(10, JSON.stringify({ slot: k, pd: 1, t10: 1, tries: { pd: 1, t10: 1 } }), k, false, null).act === 'idle' &&
             plan(10, JSON.stringify({ slot: k, pd: 0, t10: 0, tries: { pd: 2, t10: 2 } }), k, false, null).act === 'idle' &&
             plan(41, JSON.stringify({ slot: k, pd: 0, t10: 0, tries: { pd: 1, t10: 0 } }), '', false, null).page === 't10';
    var dr = dp2SlotDrawMaxMsCore_('') === 150000 && dp2SlotDrawMaxMsCore_('90') === 90000 && dp2SlotDrawMaxMsCore_('5') === 150000;
    var cy = dp2SlotCarryCore_([15], '2026-11-11 16', k, done) === k && dp2SlotCarryCore_([15], '2026-11-11 16', k, '') === k &&
             dp2SlotCarryCore_([15, 16], '2026-11-11 16', k, done) === '' && dp2SlotCarryCore_([14], '2026-11-11 16', '2026-11-11 15', done) === '' &&
             dp2SlotCarryCore_([15], '2026-11-11 16', k, JSON.stringify({ slot: k, pd: 1, t10: 1, tries: { pd: 1, t10: 1 } })) === '';   // v1.3.1
    return hrs && pl && dr && cy;
  } catch (e) { return false; }
}
/* v1.2.23: NON-BLOCKING notices. Ui.alert waits for OK — run from the script editor, the box opens in the spreadsheet
 * tab and the execution sits there until the 6-minute limit. A modeless dialog returns at once; without a UI (time
 * trigger) the notice goes to a toast, and always to the execution log. */
function dp2Esc_(t) { return String(t).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;'); }
function dp2Notify_(msg, title) {
  title = title || 'Decision Pages v2';
  try { Logger.log(title + ': ' + msg); } catch (eL) {}
  try {
    var lines = String(msg).split('\n').length;
    var html = HtmlService.createHtmlOutput('<div style="font:13px/1.45 Arial,sans-serif;white-space:pre-wrap;color:#1a1a1a">' + dp2Esc_(msg) + '</div>')
      .setWidth(620).setHeight(Math.min(560, 90 + lines * 20));
    SpreadsheetApp.getUi().showModelessDialog(html, title);
    return 'dialog';
  } catch (eD) {}
  try { SpreadsheetApp.getActive().toast(String(msg).slice(0, 250), title, 15); return 'toast'; } catch (eT) {}
  return 'log';
}

/* ========================================================= seeds (17 Oct 2026) */
var DP2_SEED_ACCOUNT_ = [["as_of", "2026-10-17 18:15 Riyadh"], ["source", "IBKR read-only connector (manual read) — replace by Flex capture parsing (B2)"], ["nav_usd", 22187.54], ["cash_usd", 14338.47], ["stock_mv_usd", 7847.29], ["unrealized_usd", 423.5], ["leverage", 0.35], ["fx_usd_sar", 3.75], ["twr_inception_pct", 0.99], ["twr_mtd_pct", 1.33]];
var DP2_SEED_ORDERS_ = [["CWBC", "SELL", "LIMIT", 100, 29.6, "NEW", "2026-09-28 13:07Z"], ["CWBC", "SELL", "STOP", 100, 25.09, "NEW", "2026-09-28 13:07Z"], ["DDI", "SELL", "LIMIT", 229, 15.03, "NEW", "2026-09-28 13:05Z"], ["DDI", "SELL", "STOP", 229, 12.49, "NEW", "2026-09-28 13:05Z"], ["KRP", "SELL", "LIMIT", 130, 16.4, "REPLACED", "2026-09-28 12:37Z"], ["KRP", "SELL", "STOP", 130, 13.95, "REPLACED", "2026-09-28 12:37Z"]];
var DP2_SEED_TRADES_ = [["SHG", "Shinhan Financial", "USD", "limit TP", "24 Aug→3 Sep", 693.32], ["T82U", "Suntec REIT (SGD)", "SGD", "limit TP", "12→21 Aug", 82.9], ["PFLT", "PennantPark Floating", "USD", "limit TP", "6→10 Aug", 59.6], ["CTO", "CTO Realty", "USD", "market exit", "5→6 Aug", -6.28], ["PFS", "Provident Financial", "USD", "market exit", "28 Jul→8 Sep", -6.65], ["VEL", "Velocity Financial", "USD", "stop", "9→16 Sep", -29.3], ["ARCO", "Arcos Dorados", "USD", "market exit", "6→7 Aug", -76.37], ["AER", "AerCap", "USD", "stop", "28 Sep→8 Oct", -111.54], ["HCI", "HCI Group", "USD", "market exit", "3→8 Sep", -156.38], ["EPRT", "Essential Properties", "USD", "stop", "27 Aug→11 Sep", -168.08], ["UVV", "Universal Corp", "USD", "market exit", "6→7 Aug", -188.78], ["CARE", "Carter Bankshares", "USD", "stop", "10→29 Sep", -192.58], ["OTIS", "Otis Worldwide", "USD", "limit exit", "12 Aug→10 Sep", -208.63], ["YUM", "Yum! Brands", "USD", "stop", "12 Aug→1 Oct", -210.98], ["SBAC", "SBA Communications", "USD", "stop", "12 Aug→24 Sep", -289.33]];
var DP2_SEED_NAV_ = [["2026-08-11", 0.01088036], ["2026-08-12", 0.02029201], ["2026-08-13", 0.02308486], ["2026-08-14", 0.01874209], ["2026-08-17", 0.00663677], ["2026-08-18", 0.00334145], ["2026-08-19", 0.01117834], ["2026-08-20", 0.02145295], ["2026-08-21", 0.02582668], ["2026-08-24", 0.03766559], ["2026-08-25", 0.04315257], ["2026-08-26", 0.04409669], ["2026-08-27", 0.03875485], ["2026-08-28", 0.05143286], ["2026-08-31", 0.04598747], ["2026-09-01", 0.04530575], ["2026-09-02", 0.04699249], ["2026-09-03", 0.06199355], ["2026-09-04", 0.05327767], ["2026-09-07", 0.05327767], ["2026-09-08", 0.04764731], ["2026-09-09", 0.03799457], ["2026-09-10", 0.0321522], ["2026-09-11", 0.02788503], ["2026-09-14", 0.02978219], ["2026-09-15", 0.0251003], ["2026-09-16", 0.01477026], ["2026-09-17", 0.01339792], ["2026-09-18", 0.01505565], ["2026-09-21", 0.0170493], ["2026-09-22", 0.01422178], ["2026-09-23", 0.00605919], ["2026-09-24", 0.00422813], ["2026-09-25", 0.00859595], ["2026-09-28", 0.00163031], ["2026-09-29", -0.00218851], ["2026-09-30", -0.0033451], ["2026-10-01", -0.00291763], ["2026-10-02", 0.00093722], ["2026-10-05", 0.00100868], ["2026-10-06", 0.00441609], ["2026-10-07", 0.00176017], ["2026-10-08", 0.00245983], ["2026-10-09", 0.00212847], ["2026-10-12", 0.00551085], ["2026-10-13", 0.00582901], ["2026-10-14", 0.0045955], ["2026-10-15", 0.00732561], ["2026-10-16", 0.01002796], ["2026-10-17", 0.00991269]];
/* YUM daily bars, IBKR price history 20 Apr – 16 Oct 2026: self-test fixture for the dynamic-exit rule (24 sh @ 144.61 on 12 Aug; fixed stop 136.01). */
var DP2_FIXTURE_YUM_ = {"t":["2026-04-20","2026-04-21","2026-04-22","2026-04-23","2026-04-24","2026-04-27","2026-04-28","2026-04-29","2026-04-30","2026-05-01","2026-05-04","2026-05-05","2026-05-06","2026-05-07","2026-05-08","2026-05-11","2026-05-12","2026-05-13","2026-05-14","2026-05-15","2026-05-18","2026-05-19","2026-05-20","2026-05-21","2026-05-22","2026-05-26","2026-05-27","2026-05-28","2026-05-29","2026-06-01","2026-06-02","2026-06-03","2026-06-04","2026-06-05","2026-06-08","2026-06-09","2026-06-10","2026-06-11","2026-06-12","2026-06-15","2026-06-16","2026-06-17","2026-06-18","2026-06-22","2026-06-23","2026-06-24","2026-06-25","2026-06-26","2026-06-29","2026-06-30","2026-07-01","2026-07-02","2026-07-06","2026-07-07","2026-07-08","2026-07-09","2026-07-10","2026-07-13","2026-07-14","2026-07-15","2026-07-16","2026-07-17","2026-07-20","2026-07-21","2026-07-22","2026-07-23","2026-07-24","2026-07-27","2026-07-28","2026-07-29","2026-07-30","2026-07-31","2026-08-03","2026-08-04","2026-08-05","2026-08-06","2026-08-07","2026-08-10","2026-08-11","2026-08-12","2026-08-13","2026-08-14","2026-08-17","2026-08-18","2026-08-19","2026-08-20","2026-08-21","2026-08-24","2026-08-25","2026-08-26","2026-08-27","2026-08-28","2026-08-31","2026-09-01","2026-09-02","2026-09-03","2026-09-04","2026-09-08","2026-09-09","2026-09-10","2026-09-11","2026-09-14","2026-09-15","2026-09-16","2026-09-17","2026-09-18","2026-09-21","2026-09-22","2026-09-23","2026-09-24","2026-09-25","2026-09-28","2026-09-29","2026-09-30","2026-10-01","2026-10-02","2026-10-05","2026-10-06","2026-10-07","2026-10-08","2026-10-09","2026-10-12","2026-10-13","2026-10-14","2026-10-15","2026-10-16"],"o":[163.67,161.64,160.68,160.05,160,159,156.28,158.53,159.67,160.48,157.28,153.91,155.77,155.5,158.34,151.67,151.69,151.92,150.39,151.39,150.45,152.01,152.28,151.18,154.24,154.87,152.57,151.39,149.23,147.56,147.27,148.9,150,148.84,149.75,147.23,152.7,151.19,154.56,154.22,158.75,155.75,154.12,150.5,151.27,151.75,152.42,152.64,156.84,158.09,160.42,161.29,164.5,167.75,167.41,165.26,163.51,163.46,159.84,156.48,151.27,151,148.98,145.75,147.25,146.56,148.1,148.84,150.02,151.2,162,158.05,153.15,148.5,148.18,152.67,151.5,149.6,145.16,144.61,152,150.8,147.31,146.38,145.42,145.65,152.08,154.16,156.68,156.02,152.65,151.64,153.44,153.64,151.98,151.7,151.78,150.02,147.68,146.2,145.2,142.9,144.76,141.15,138.94,135.5,138.7,140.44,139.66,139.54,136.99,138.78,137.63,138.56,136.89,136.7,136.63,137.03,139.8,140.4,144,144.5,147.47,146.82,149.2,151.98],"h":[164.16,162.45,161.7,161.67,160.61,159.15,158.35,163.54,161.03,161.53,157.98,155.18,158,158.09,159.16,152.23,154.24,153.82,151.66,152.83,153.2,153.7,154.03,154.7,155.63,155.7,154.75,152.09,150.18,149.1,148.19,151.1,150.37,151.41,150.7,152.6,153.37,154.35,155.1,155.45,160.24,157.26,154.71,152,153.5,153.39,153.11,156.87,158.44,160.16,161.64,164.95,166.04,170.14,167.41,167.54,166.31,164.97,161.26,158.04,152.98,156.6,149,148.38,150.09,149.39,149.39,150.75,151.57,153.93,166.16,158.05,155.61,150.35,153.16,153.51,151.95,149.87,145.76,150.39,154.78,150.99,148.07,146.97,148.16,152.4,153.39,158.05,157.54,156.19,152.84,154.57,155,154.59,153,153.93,153.23,151.17,148.64,147.01,145.69,147.11,145,141.35,140.95,138.32,139.95,141.15,141.22,140.62,139.63,140.3,138.57,138.57,137.45,137.88,138.06,139.97,141.18,144.08,145.47,147.1,148.67,147.06,151.38,152.42],"l":[161.47,159.47,158.8,159.7,158.82,154.65,155.06,158.52,158.22,157.11,153.78,153.39,154.61,155.23,151.71,149.39,150.11,149.69,150.33,149.93,150.26,150.67,151,150.54,153.68,153.85,151.49,149.32,147.33,145.44,145.9,148.21,147.53,147.9,147.16,146.6,150.74,150.69,153.01,153.56,156.71,153.73,151.2,149.51,150.78,151.2,150.77,151.54,154.96,157.03,158.63,160.98,162.32,166.63,163.02,158.25,162.44,161.58,154.44,152.01,149.67,147.67,146.36,144.64,145.07,146.35,147.69,147.7,149.03,150.83,155.47,152.21,148,146.71,148.13,150.4,150.24,145.14,143,144.42,150.72,148.08,143.26,144.77,143.88,145.32,149.58,154.15,155.8,154.1,150.05,151.44,152.85,151.93,150.89,149.84,150.22,148.54,142.26,143.42,140.85,142.79,140.68,137.78,135.69,134.26,137.79,138.86,138.15,137.25,136.4,137.55,137.03,136.3,135.89,135.95,135.35,136.75,139.8,140,143.04,143.93,145.98,144.2,149.2,149.52],"c":[161.82,160.34,159.06,160.73,160.28,155.17,156.46,159.84,159.65,158.36,154.4,153.89,156.02,157.25,151.95,150.29,152.86,149.77,150.63,149.97,152.31,152.19,152.71,154.32,155.15,154.01,152.02,150.03,147.95,147.51,146.58,148.44,148.08,150.87,147.37,151.63,151.08,153.27,154.31,154.67,157.67,154.07,151.99,150.74,151.6,153.02,151.14,156.41,158.24,159.86,161.59,164.73,165.99,167.49,165.25,162.39,163.54,161.68,158.18,152.57,152.1,147.92,147.37,147.17,147.57,147.37,148.92,147.8,150.28,151.92,157,153.28,148.8,147.68,152.37,152.28,150.76,145.33,144.75,150.34,150.85,148.11,145.14,144.86,145.93,152.33,152.99,157.35,156.27,154.41,150.75,153.86,153.31,152.03,151.27,152.54,150.71,149.51,145.16,143.89,140.87,146.33,140.77,137.96,135.75,137.99,139.33,139.71,140.63,137.34,138.63,138.28,137.73,136.34,136.69,136.12,136.97,139.84,140.35,143,144.82,146.75,147.06,146.69,150.83,150.51]};


/* ========================================================= entry points */
function buildDecisionPagesV2() {
  var t0 = dp2RunStart_();
  var ss = SpreadsheetApp.getActive();
  DP2X_MEMO_ = {};
  dp2StepLog_('run start: ' + (dp2RpOn_() ? 'render priority' : (dp2BudgetOn_() ? 'run budget' : 'v1.4.9 order')));   // v1.4.11
  if (dp2RpOn_()) return dp2RpBuildBoth_(ss, t0);   // v1.2.34 [RENDER-PRIORITY] (gate on only)
  if (dp2BudgetOn_()) return dp2RpBuildBoth_(ss, t0, true);   // v1.4.10 [RUN-BUDGET]: the page built longest ago first, no yield (Codex P2 on #1123)
  // v1.2.1: a refresh never seeds the _IBKR_* tabs — missing broker inputs are reported as unknown (menu: Seed IBKR Tabs)
  var pd = buildPortfolioDecisionV2();
  // v1.2.23: never start the second page this close to the 6-minute limit — it is refreshed on its own instead
  var t10 = dp2RunElapsed_() > DP2X.RUN_SOFT_LIMIT_MS ? { rows: 0, skipped: true } : buildTop10V2();
  var msg = 'Decision Pages v2 built in ' + Math.round((Date.now() - t0) / 1000) + 's — ' + DP2.SHEET_PD + ' (' + pd.rows + ' rows) · ' + (t10.skipped ? DP2.SHEET_T10 + ' NOT rebuilt (the first page used ' + Math.round(dp2RunElapsed_() / 1000) + ' s of the 6-minute limit — refresh it on its own)' : DP2.SHEET_T10 + ' (' + t10.rows + ' rows)');
  try { dp2EnsureStaleFlags_(); } catch (eF) { Logger.log('stale-row flags skipped: ' + eF); }   // v1.2.24
  try { ss.toast(msg, 'Decision Pages v2 ' + DP2_VERSION, t10.skipped ? 20 : 8); } catch (e) {}
  return { ok: true, pd: pd, t10: t10, ms: Date.now() - t0 };
}

function dp2SeedIbkrTabs() {
  var ss = SpreadsheetApp.getActive();
  var seeded = dp2EnsureIbkrTabs_(ss);
  var msg = 'IBKR tabs: ' + seeded.join(', ');
  dp2Notify_(msg);
  return seeded;
}

function dp2InstallTrigger() {
  dp2RemoveTrigger();
  dp2RemoveSlotTrigger_();   // v1.3.0: one schedule at a time
  ScriptApp.newTrigger('buildDecisionPagesV2').timeBased().everyHours(1).create();
  var msg = 'Hourly trigger installed: buildDecisionPagesV2 rebuilds both v2 pages every hour and sends the dynamic-exit alerts (' + (dp2ExitAlertsEnabled_() ? 'alerts ON → ' + (dp2ExitAlertTo_() || 'no recipient') : 'alerts OFF') + ').';
  dp2Notify_(msg);
  return true;
}
function dp2RemoveTrigger() {
  var trs = ScriptApp.getProjectTriggers();
  var n = 0;
  for (var i = 0; i < trs.length; i++) {
    if (trs[i].getHandlerFunction() === 'buildDecisionPagesV2') { ScriptApp.deleteTrigger(trs[i]); n++; }
  }
  return n;
}

/* Hook for 01_Menu.gs (v2.20.2 Today submenu): if (typeof dp2_addMenuItems === 'function') dp2_addMenuItems(m);
 * Not a button: running it from the IDE without a menu argument shows a hint instead of throwing. */
function dp2_addMenuItems(menu) {
  if (!menu || typeof menu.addItem !== 'function') {
    var hint = 'dp2_addMenuItems(menu) is the hook 01_Menu.gs (v2.20.2 or later) calls while it builds the Today submenu; it is not meant to be run on its own.\n\n' +
      'To build the pages run buildDecisionPagesV2 (both), buildPortfolioDecisionV2 or buildTop10V2 — or, after pasting 01_Menu v2.20.2 and reloading the spreadsheet, use Today ▸ 📊 Build Decision Pages v2.';
    dp2Notify_(hint);
    return null;
  }
  return menu
    .addItem('📊 Build Decision Pages v2 (both)', 'buildDecisionPagesV2')
    .addItem('📊 Build Portfolio_Decision_v2', 'buildPortfolioDecisionV2')
    .addItem('📊 Build Top_10_Investments_v2', 'buildTop10V2')
    .addItem('🌱 Seed IBKR Tabs (first run)', 'dp2SeedIbkrTabs')
    .addItem('🧭 Dynamic Exits — status', 'dp2ExitStatus')
    .addItem('✉️ Dynamic Exits — send test alert', 'dp2ExitTestAlert')
    .addItem('🔔 Dynamic Exits — alerts on/off', 'dp2ExitAlertsToggle')
    .addItem('🧪 Self-Test: Decision Pages v2', 'dp2SelfTest');
}

/* v1.2.0 — top-level menu bar entry. Hook for 01_Menu.gs (v2.20.3) onOpen:
 *   if (typeof dp2_addTopMenu === 'function') { try { dp2_addTopMenu(ui); } catch (e) {} }
 * Builds '📊 Decision v2' next to the other menus: refresh either page or both, open the tabs,
 * dynamic-exit controls, the hourly trigger and the self-test. */
function dp2_addTopMenu(ui) {
  ui = ui || SpreadsheetApp.getUi();
  var m = ui.createMenu('📊 Decision v2')
    .addItem('🔄 Refresh both v2 pages', 'buildDecisionPagesV2')
    .addItem('🔄 Refresh Portfolio_Decision_v2', 'buildPortfolioDecisionV2')
    .addItem('🔄 Refresh Top_10_Investments_v2', 'buildTop10V2')
    .addSeparator()
    .addItem('↗ Open Portfolio_Decision_v2', 'dp2OpenPD')
    .addItem('↗ Open Top_10_Investments_v2', 'dp2OpenT10')
    .addSeparator()
    .addItem('🧭 Dynamic Exits — status', 'dp2ExitStatus')
    .addItem('✉️ Dynamic Exits — send test alert', 'dp2ExitTestAlert')
    .addItem('🔔 Dynamic Exits — alerts on/off', 'dp2ExitAlertsToggle')
    .addItem('✅ Acknowledge rule exit (hold by decision)', 'dp2ExitAckLatched')
    .addSeparator()
    .addItem('⏱ Install hourly refresh + alerts', 'dp2InstallTrigger')
    .addItem('⏹ Remove hourly refresh', 'dp2RemoveTriggerUi')
    .addItem('\u23F1 Install v2 refresh slots (DP2_REFRESH_HOURS)', 'dp2InstallSlotTrigger')
    .addItem('\u23F9 Remove v2 refresh slots', 'dp2RemoveSlotTrigger')
    .addItem('\u2139 v2 refresh slots - status', 'dp2SlotStatus')
    .addItem('🌱 Seed IBKR Tabs (first run)', 'dp2SeedIbkrTabs')
    .addItem('🧪 Self-Test: Decision Pages v2', 'dp2SelfTest')
    .addSeparator()
    .addItem('🔴 Market pages — flag unread rows red', 'dp2FlagUnreadRows')
    .addItem('🧰 Owner setup — status', 'dp2OwnerSetupStatus')
    .addItem('🧰 Owner setup — install Decision Chain + IBKR capture watcher', 'dp2InstallOwnerTriggers');
  m.addToUi();
  return m;
}
function dp2OpenSheet_(name) {
  var ss = dp2Ss_();
  var sh = ss.getSheetByName(name);
  if (!sh) { dp2Notify_(name + ' does not exist yet — run 📊 Decision v2 ▸ Refresh first.'); return false; }
  ss.setActiveSheet(sh);
  return true;
}
function dp2OpenPD() { return dp2OpenSheet_(DP2.SHEET_PD); }
function dp2OpenT10() { return dp2OpenSheet_(DP2.SHEET_T10); }
function dp2RemoveTriggerUi() {
  var n = dp2RemoveTrigger();
  var msg = n ? 'Removed ' + n + ' hourly trigger(s) for buildDecisionPagesV2. The pages stay; nothing refreshes or alerts until you install it again.' : 'No hourly trigger was installed.';
  dp2Notify_(msg);
  return n;
}

/* v1.2.23: owner setup without blocking dialogs. tfbInstallDecisionChain (26_Decision_Chain) and pdInstallCaptureWatcher
 * (10_My_Portfolio) end in Ui.alert — run from the script editor that box waits in the spreadsheet tab until the 6-minute
 * limit (the trigger itself is already created by then). These wrappers call the files' OWN remove helpers and handler
 * constants, create the same time triggers and report with a non-blocking notice. Nothing else is changed: modes stay in
 * the Script Properties the owner sets (TFB_DECISION_CHAIN, PD_IBKR_EVIDENCE). */
function dp2InstallOwnerTriggers() {
  var out = [];
  try {
    if (typeof tfbDcRemove_ === 'function' && typeof TFB_DC_HANDLER !== 'undefined') {
      var every1 = (typeof TFB_DC_EVERY_MIN !== 'undefined' && TFB_DC_EVERY_MIN) ? TFB_DC_EVERY_MIN : 5;
      var r1 = tfbDcRemove_();
      ScriptApp.newTrigger(TFB_DC_HANDLER).timeBased().everyMinutes(every1).create();
      out.push('✓ Decision Chain: ' + TFB_DC_HANDLER + ' every ' + every1 + ' min' + (r1 ? ' (replaced ' + r1 + ')' : '') + ' · mode ' + (typeof tfbDcMode_ === 'function' ? tfbDcMode_() : '?') + ' (Script Property TFB_DECISION_CHAIN: observe → on after one sync)');
    } else out.push('✗ Decision Chain: 26_Decision_Chain.gs is not in this project — paste it from GitHub main, then run this again');
  } catch (e1) { out.push('✗ Decision Chain: ' + dp2Str_(e1 && e1.message || e1)); }
  try {
    if (typeof pdRemoveCaptureWatcher_ === 'function' && typeof PD_IBKR_WATCH_HANDLER !== 'undefined') {
      var every2 = (typeof PD_IBKR_WATCH_EVERY_MIN !== 'undefined' && PD_IBKR_WATCH_EVERY_MIN) ? PD_IBKR_WATCH_EVERY_MIN : 5;
      var r2 = pdRemoveCaptureWatcher_();
      ScriptApp.newTrigger(PD_IBKR_WATCH_HANDLER).timeBased().everyMinutes(every2).create();
      out.push('✓ IBKR capture watcher: ' + PD_IBKR_WATCH_HANDLER + ' every ' + every2 + ' min' + (r2 ? ' (replaced ' + r2 + ')' : '') + ' · mode ' + (typeof pdIbkrMode_ === 'function' ? pdIbkrMode_() : '?') + ' (Script Property PD_IBKR_EVIDENCE: observe or enforce)');
    } else out.push('✗ IBKR capture watcher: needs 10_My_Portfolio v1.5.12 or later');
  } catch (e2) { out.push('✗ IBKR capture watcher: ' + dp2Str_(e2 && e2.message || e2)); }
  var msg = out.join('\n');
  dp2Notify_(msg, 'Decision Pages v2 — owner setup');
  return msg;
}
/* v1.2.23: read-only checklist of the owner steps (triggers, Script Properties, files) — nothing is changed. */
function dp2OwnerSetupStatus() {
  var props = {}, trig = {}, lines = [];
  try { props = PropertiesService.getScriptProperties().getProperties() || {}; } catch (eP) { props = {}; }
  try { ScriptApp.getProjectTriggers().forEach(function (tr) { var h = tr.getHandlerFunction(); trig[h] = (trig[h] || 0) + 1; }); } catch (eT) {}
  var has = function (k) { return props.hasOwnProperty(k) && dp2Str_(props[k]).trim() !== ''; };
  var val = function (k) { return has(k) ? dp2Str_(props[k]).trim() : '(not set)'; };
  var envL = has('DP2_ENGINE_ENV') ? dp2EngineEnv_() : null;
  lines.push((envL && envL.present ? '✓' : '✗') + ' DP2_ENGINE_ENV: ' + (envL && envL.present ? envL.keys.length + ' TFB settings pasted' : 'not set — paste the Render TFB_OPP_* / TFB_T10_* lines'));
  lines.push((typeof tfbDecisionChainTick === 'function' ? '✓' : '✗') + ' 26_Decision_Chain.gs ' + (typeof TFB_DC_VERSION !== 'undefined' ? 'v' + TFB_DC_VERSION : 'not found'));
  var dcH = (typeof TFB_DC_HANDLER !== 'undefined') ? TFB_DC_HANDLER : 'tfbDecisionChainTick';
  lines.push((trig[dcH] ? '✓' : '✗') + ' Decision Chain trigger (' + dcH + '): ' + (trig[dcH] || 0) + ' · TFB_DECISION_CHAIN = ' + val('TFB_DECISION_CHAIN'));
  lines.push((val('DT10_FEED_COHORT_BIND').toLowerCase() === 'on' ? '✓' : '✗') + ' DT10_FEED_COHORT_BIND = ' + val('DT10_FEED_COHORT_BIND'));
  var pwH = (typeof PD_IBKR_WATCH_HANDLER !== 'undefined') ? PD_IBKR_WATCH_HANDLER : 'pdIbkrCaptureWatch';
  lines.push((trig[pwH] ? '✓' : '✗') + ' IBKR capture watcher trigger (' + pwH + '): ' + (trig[pwH] || 0) + ' · PD_IBKR_EVIDENCE = ' + val('PD_IBKR_EVIDENCE'));
  lines.push((trig.buildDecisionPagesV2 ? '✓' : '·') + ' Hourly v2 refresh trigger (buildDecisionPagesV2): ' + (trig.buildDecisionPagesV2 || 0) + ' (optional)');
  lines.push('· Decision Pages v2 ' + DP2_VERSION + (typeof DP2_MENU_VERSION !== 'undefined' ? '' : ''));
  var msg = lines.join('\n');
  dp2Notify_(msg, 'Decision Pages v2 — owner setup status');
  return msg;
}

/* v1.2.24: RED ROWS FOR UNREAD DATA, CLEARED BY THE NEXT GOOD READ. A conditional-format rule on the four market pages
 * paints the WHOLE row red when the sync could not read it: no price (acquisition_status:unavailable,
 * quote_current_price_missing), a kept-last-good row (acquisition_status:preserved, identity_quarantined), or no
 * successful update for DP2.FLAG_STALE_DAYS days (Last Updated (UTC)). It is a live rule, not a fill: the moment a
 * sync writes a good row the red disappears by itself. One rule per page, marked TFB-STALE-v1 and placed first so it
 * wins; every other rule on the page is kept. Re-applied on every v2 build and from the menu (idempotent). */
var DP2_FLAG_PAGES_ = ['Market_Leaders', 'Global_Markets', 'Commodities_FX', 'Mutual_Funds'];
var DP2_FLAG_MARK_ = 'TFB-STALE-v1';
var DP2_FLAG_RE_ = 'acquisition_status:(unavailable|preserved)|identity_quarantined|quote_current_price_missing';
function dp2ColLetter_(n) { var t = ''; while (n > 0) { var m = (n - 1) % 26; t = String.fromCharCode(65 + m) + t; n = Math.floor((n - 1) / 26); } return t; }
function dp2StaleFlagFormula_(wCol, uCol) {
  return '=AND(N("' + DP2_FLAG_MARK_ + '")=0,$A2<>"",OR(REGEXMATCH($' + wCol + '2,"' + DP2_FLAG_RE_ + '"),IFERROR(DATEVALUE(LEFT($' + uCol + '2,10))<TODAY()-' + DP2.FLAG_STALE_DAYS + ',TRUE)))';
}
/* The same predicate in script (for the counts in the notice and the harness): warnings text, Last Updated (UTC) text,
 * today as yyyy-MM-dd. A blank or unreadable timestamp counts as unread, as IFERROR(…, TRUE) does in the rule. */
function dp2StaleRow_(warnings, lastUtc, today) {
  if (new RegExp(DP2_FLAG_RE_).test(dp2Str_(warnings))) return true;
  var d = /^(\d{4})-(\d{2})-(\d{2})/.exec(dp2Str_(lastUtc).trim());
  if (!d) return true;
  var t = /^(\d{4})-(\d{2})-(\d{2})/.exec(dp2Str_(today));
  if (!t) return false;
  var days = (Date.UTC(+t[1], +t[2] - 1, +t[3]) - Date.UTC(+d[1], +d[2] - 1, +d[3])) / 86400000;
  return days > DP2.FLAG_STALE_DAYS;
}
function dp2EnsureStaleFlags_(opts) {
  var ss = dp2Ss_(), out = [], noCount = !!opts && opts.count === false, deadline = (opts && opts.deadlineMs) || 0;   // v1.4.12 [RUN-GUARD]
  for (var p = 0; p < DP2_FLAG_PAGES_.length; p++) {
    if (deadline && dp2RunElapsed_() > deadline) { out.push({ page: DP2_FLAG_PAGES_[p], note: 'not checked (time)', late: true }); dp2StepLog_('stale-row flags: ' + DP2_FLAG_PAGES_[p] + ' not checked (time)'); continue; }   // v1.4.12
    var page = DP2_FLAG_PAGES_[p], sh = ss.getSheetByName(page), pT0 = new Date().getTime();
    if (!sh) continue;
    var lc = sh.getLastColumn(), lr = sh.getLastRow();
    if (lc < 2 || lr < 2) { out.push({ page: page, note: 'empty' }); continue; }
    var hdr = sh.getRange(1, 1, 1, lc).getValues()[0], w = -1, u = -1;
    for (var c = 0; c < hdr.length; c++) { var h = dp2Str_(hdr[c]).trim(); if (h === 'Warnings' && w < 0) w = c + 1; else if (h === 'Last Updated (UTC)' && u < 0) u = c + 1; }
    if (w < 0 || u < 0) { out.push({ page: page, note: 'Warnings / Last Updated (UTC) header not found — not flagged' }); continue; }
    var formula = dp2StaleFlagFormula_(dp2ColLetter_(w), dp2ColLetter_(u));
    var rng = sh.getRange(2, 1, Math.max(1, sh.getMaxRows() - 1), sh.getMaxColumns());
    var rules = sh.getConditionalFormatRules() || [], keep = [], same = false;
    for (var i = 0; i < rules.length; i++) {
      var bc = null; try { bc = rules[i].getBooleanCondition(); } catch (eB) { bc = null; }
      var vals = bc ? bc.getCriteriaValues() : [], f = (vals && vals.length) ? String(vals[0]) : '';
      if (f.indexOf(DP2_FLAG_MARK_) >= 0) {
        var rs = rules[i].getRanges() || [];
        if (i === 0 && f === formula && rs.length === 1 && rs[0].getA1Notation() === rng.getA1Notation()) same = true;
        continue;
      }
      keep.push(rules[i]);
    }
    if (!same) {
      var rule = SpreadsheetApp.newConditionalFormatRule().whenFormulaSatisfied(formula).setBackground(DP2.FLAG_BG).setFontColor(DP2.FLAG_FG).setRanges([rng]).build();
      sh.setConditionalFormatRules([rule].concat(keep));
    }
    if (noCount) { out.push({ page: page, note: same ? 'rule in place' : 'rule set' }); dp2StepLog_('stale-row flags: ' + page + ' ' + (same ? 'rule in place' : 'rule set') + ' in ' + Math.round((new Date().getTime() - pT0) / 1000) + 's'); continue; }   // v1.4.12: the count is the menu item's
    // count today's red rows with the same predicate (Symbol, Warnings, Last Updated (UTC) only)
    var n = lr - 1, sv = sh.getRange(2, 1, n, 1).getValues(), wv = sh.getRange(2, w, n, 1).getValues(), uv = sh.getRange(2, u, n, 1).getValues(), red = 0, rows = 0, today = dp2Today_();
    for (var r = 0; r < n; r++) { if (!dp2Str_(sv[r][0]).trim()) continue; rows++; if (dp2StaleRow_(wv[r][0], uv[r][0], today)) red++; }
    out.push({ page: page, rows: rows, red: red, note: same ? 'rule in place' : 'rule set' });
  }
  return out;
}
function dp2FlagUnreadRows() {
  var res = [];
  try { res = dp2EnsureStaleFlags_(); } catch (e) { dp2Notify_('Flagging failed: ' + dp2Str_(e && e.message || e)); return null; }
  var msg = 'Rows the sync could not read are now red on the market pages (whole row). The red clears by itself on the next good read.\n\n' +
    res.map(function (x) { return x.page + ': ' + (x.rows !== undefined ? x.red + ' red of ' + x.rows + ' rows · ' : '') + x.note; }).join('\n') +
    '\n\nRed = no price, identity not verified (kept last good), or no successful update for ' + DP2.FLAG_STALE_DAYS + ' days.';
  dp2Notify_(msg, 'Decision Pages v2 — unread rows');
  return res;
}

/* ========================================================= generic helpers */
function dp2Ss_() { return SpreadsheetApp.getActive(); }
function dp2Sheet_(name, create) {
  var ss = dp2Ss_();
  var sh = ss.getSheetByName(name);
  if (!sh && create) sh = ss.insertSheet(name);
  return sh;
}
function dp2Num_(v) {
  if (typeof v === 'number') return isNaN(v) ? null : v;
  if (v === null || v === undefined) return null;
  var s = String(v).trim();
  if (!s || s === '—' || s === '-' || s === 'n/a') return null;
  var neg = /^\(.*\)$/.test(s) || /^−/.test(s);
  s = s.replace(/[,%\s()]/g, '').replace(/^−/, '-').replace(/SAR|USD|p$/g, '');
  var n = parseFloat(s);
  if (isNaN(n)) return null;
  return neg && n > 0 ? -n : n;
}
function dp2Str_(v) { return (v === null || v === undefined) ? '' : String(v); }
function dp2Fmt_(n, d) {
  if (n === null || n === undefined || isNaN(n)) return '—';
  var f = Number(n).toFixed(d === undefined ? 0 : d);
  var parts = f.split('.');
  parts[0] = parts[0].replace(/\B(?=(\d{3})+(?!\d))/g, ',');
  return parts.join('.');
}
function dp2Pct_(n, d) { return (n === null || n === undefined || isNaN(n)) ? '—' : ((n >= 0 ? '+' : '−') + Math.abs(n).toFixed(d === undefined ? 1 : d) + '%'); }
function dp2Signed_(n, d) { if (n === null || n === undefined || isNaN(n)) return '—'; return (n >= 0 ? '+' : '−') + dp2Fmt_(Math.abs(n), d === undefined ? 0 : d); }
function dp2PctPlain_(n, d) { return (n === null || n === undefined || isNaN(n)) ? '—' : (Number(n).toFixed(d === undefined ? 1 : d) + '%'); }
function dp2Today_() { return Utilities.formatDate(new Date(), DP2.TZ, 'yyyy-MM-dd HH:mm'); } function dp2EvidenceExpiry_(pd, nowMs) { try { var ev = pd && pd.evidence; var cap = /^(\d{1,2}):(\d{2})$/.exec(String((ev && ev.capture) || '')); var lr = /^(\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2})/.exec(String((pd && pd.lastRun) || '')); if (!cap || !lr) return null; var limit = typeof ev.limit === 'number' && ev.limit > 0 ? ev.limit : DP2.EVIDENCE_LIMIT_MIN; var capMs = Date.UTC(+lr[1], +lr[2] - 1, +lr[3], +cap[1] - 3, +cap[2], 0); var runMs = Date.UTC(+lr[1], +lr[2] - 1, +lr[3], +lr[4] - 3, +lr[5], 0); if (capMs > runMs) capMs -= 86400000; var expMs = capMs + limit * 60000; var e = new Date(expMs + 10800000); var p2 = function (n) { return (n < 10 ? '0' : '') + n; }; return { live: typeof nowMs === 'number' && nowMs < expMs, expiresMs: expMs, hm: p2(e.getUTCHours()) + ':' + p2(e.getUTCMinutes()), capture: p2(+cap[1]) + ':' + cap[2], limit: limit }; } catch (x) { return null; } }   // v1.2.30: evidence expires at capture + limit, measured now
function dp2ColLetter_(c) { var s = ''; while (c > 0) { var m = (c - 1) % 26; s = String.fromCharCode(65 + m) + s; c = Math.floor((c - 1) / 26); } return s; }
function dp2HeaderMap_(row) {
  var map = {};
  for (var i = 0; i < row.length; i++) { var k = dp2Str_(row[i]).trim(); if (k && map[k] === undefined) map[k] = i; }
  return map;
}
function dp2FindRow_(vals, pred, from) {
  for (var r = (from || 0); r < vals.length; r++) { if (pred(vals[r], r)) return r; }
  return -1;
}
function dp2Days_(fromDate) {
  if (!fromDate) return null;
  var d = (fromDate instanceof Date) ? fromDate : new Date(fromDate);
  if (isNaN(d.getTime())) return null;
  return Math.max(0, Math.round((Date.now() - d.getTime()) / 86400000));
}

/* ========================================================= sheet canvas helpers */
function dp2ResetSheet_(sh) {
  var charts = sh.getCharts();
  for (var i = 0; i < charts.length; i++) sh.removeChart(charts[i]);
  var maxR = Math.max(sh.getMaxRows(), 1), maxC = Math.max(sh.getMaxColumns(), 1);
  sh.getRange(1, 1, maxR, maxC).breakApart();
  sh.clear();
  sh.clearConditionalFormatRules();
  if (sh.getFrozenRows() > 0) sh.setFrozenRows(0);
  if (sh.getMaxColumns() < DP2.COLS) sh.insertColumnsAfter(sh.getMaxColumns(), DP2.COLS - sh.getMaxColumns());
  if (sh.getMaxColumns() > DP2.COLS) sh.deleteColumns(DP2.COLS + 1, sh.getMaxColumns() - DP2.COLS);
  if (sh.getMaxRows() < 170) sh.insertRowsAfter(sh.getMaxRows(), 170 - sh.getMaxRows());
  for (var c = 1; c <= DP2.COLS; c++) sh.setColumnWidth(c, DP2.COL_WIDTH);
  sh.setHiddenGridlines(true);
  sh.getRange(1, 1, sh.getMaxRows(), DP2.COLS).setBackground(DP2C.page).setFontFamily('Arial').setFontSize(10).setFontColor(DP2C.ink).setVerticalAlignment('middle');
}
function dp2Range_(sh, row, c1, c2, rows) { return sh.getRange(row, c1, rows || 1, (c2 || c1) - c1 + 1); }
function dp2Box_(rng) {
  rng.setBackground(DP2C.surface);
  rng.setBorder(true, true, true, true, false, false, DP2C.border, SpreadsheetApp.BorderStyle.SOLID);
}
function dp2Header_(sh, row, title, chipText, chipKind, rightText) {
  var left = dp2Range_(sh, row, 1, 10).merge();
  left.setValue(title).setBackground(DP2C.navy).setFontColor('#ffffff').setFontWeight('bold').setFontSize(14).setHorizontalAlignment('left');
  var chip = dp2Range_(sh, row, 11, 12).merge();
  dp2Chip_(chip, chipText, chipKind, true);
  var right = dp2Range_(sh, row, 13, 16).merge();
  right.setValue(rightText || '').setBackground(DP2C.navy).setFontColor('#d5dde7').setFontSize(9).setHorizontalAlignment('right');
  sh.setRowHeight(row, 34);
}
function dp2Chip_(rng, text, kind, onNavy) {
  var bg, fg;
  if (kind === 'red') { bg = '#b42318'; fg = '#ffffff'; }
  else if (kind === 'amber') { bg = onNavy ? DP2C.gold : DP2C.amberBg; fg = onNavy ? DP2C.navy : DP2C.amber; }
  else if (kind === 'green') { bg = onNavy ? '#1a7f37' : DP2C.greenBg; fg = onNavy ? '#ffffff' : DP2C.green; }
  else if (kind === 'navy') { bg = DP2C.headerBg; fg = DP2C.navyText; }
  else { bg = '#eef0f3'; fg = DP2C.ink2; }
  rng.setValue(text).setBackground(bg).setFontColor(fg).setFontWeight('bold').setFontSize(10).setHorizontalAlignment('center').setVerticalAlignment('middle');
}
function dp2Line_(sh, row, text, opts) {
  opts = opts || {};
  var c1 = opts.c1 || 1, c2 = opts.c2 || DP2.COLS;
  var rng = dp2Range_(sh, row, c1, c2).merge();
  rng.setValue(text).setFontColor(opts.color || DP2C.ink2).setFontSize(opts.size || 9.5).setWrap(opts.wrap !== false).setHorizontalAlignment(opts.align || 'left').setVerticalAlignment('middle');
  if (opts.bold) rng.setFontWeight('bold');
  if (opts.bg) rng.setBackground(opts.bg);
  if (opts.height) sh.setRowHeight(row, opts.height);
  return rng;
}
function dp2Section_(sh, row, c1, c2, title, sub) {
  var rng = dp2Range_(sh, row, c1, c2).merge();
  rng.setValue(title).setFontWeight('bold').setFontSize(10).setFontColor(DP2C.navyText).setBackground(DP2C.surface).setHorizontalAlignment('left');
  if (sub) { var s = dp2Range_(sh, row + 1, c1, c2).merge(); s.setValue(sub).setFontSize(8.5).setFontColor(DP2C.ink2).setBackground(DP2C.surface).setWrap(true); sh.setRowHeight(row + 1, 30); }
  return row + (sub ? 2 : 1);
}
/* tiles: array of {label, value, sub, color}; each tile = 2 columns × 3 rows */
function dp2Tiles_(sh, row, tiles) {
  var c = 1;
  for (var i = 0; i < tiles.length && c + 1 <= DP2.COLS; i++) {
    var t = tiles[i];
    var box = dp2Range_(sh, row, c, c + 1, 3);
    dp2Box_(box);
    var l = dp2Range_(sh, row, c, c + 1).merge(); l.setNumberFormat('@').setValue(dp2Str_(t.label).toUpperCase()).setFontSize(8).setFontColor(DP2C.ink2).setHorizontalAlignment('left');
    var v = dp2Range_(sh, row + 1, c, c + 1).merge(); if (t.fin) dp2FinInk_(sh, t.fin, [v], true); v.setNumberFormat('@').setValue(t.value).setFontSize(16).setFontWeight('bold').setFontColor(t.color || DP2C.ink).setHorizontalAlignment('left');
    var s = dp2Range_(sh, row + 2, c, c + 1).merge(); dp2Put_(s, t.sub || '').setFontSize(8).setFontColor(DP2C.ink2).setWrap(true).setHorizontalAlignment('left');
    c += 2;
  }
  sh.setRowHeight(row, 18); sh.setRowHeight(row + 1, 28); sh.setRowHeight(row + 2, 30);
  return row + 3;
}
/* table: headers[], rows[][], opts {c1, widths (array of column spans), align: ['l','r',...], fmt: ['', '#,##0', ...], wrap: [bool], rowHeight} */
function dp2Table_(sh, row, headers, rows, opts) {
  opts = opts || {};
  var c1 = opts.c1 || 1;
  var spans = opts.spans || [];
  var cols = [];
  var c = c1;
  for (var i = 0; i < headers.length; i++) { var w = spans[i] || 1; cols.push([c, c + w - 1]); c += w; }
  var lastCol = c - 1;
  var hdr = dp2Range_(sh, row, c1, lastCol);
  hdr.setBackground(DP2C.headerBg).setFontColor(DP2C.navyText).setFontWeight('bold').setFontSize(9);
  for (i = 0; i < headers.length; i++) {
    var hr = dp2Range_(sh, row, cols[i][0], cols[i][1]);
    if (cols[i][1] > cols[i][0]) hr.merge();
    hr.setValue(headers[i]).setHorizontalAlignment((opts.align && opts.align[i] === 'r') ? 'right' : 'left').setWrap(true);
  }
  sh.setRowHeight(row, 30);
  for (var r = 0; r < rows.length; r++) {
    var rr = row + 1 + r;
    var band = dp2Range_(sh, rr, c1, lastCol);
    band.setBackground(r % 2 === 1 ? DP2C.zebra : DP2C.surface).setFontSize(9.5);
    for (i = 0; i < headers.length; i++) {
      var cell = dp2Range_(sh, rr, cols[i][0], cols[i][1]);
      if (cols[i][1] > cols[i][0]) cell.merge();
      var val = rows[r][i];
      if (typeof val === 'string' && val.charAt(0) === '=') cell.setFormula(val); else cell.setValue(val === undefined ? '' : val);
      cell.setHorizontalAlignment((opts.align && opts.align[i] === 'r') ? 'right' : ((opts.align && opts.align[i] === 'c') ? 'center' : 'left'));
      if (opts.fmt && opts.fmt[i]) cell.setNumberFormat(opts.fmt[i]);
      if (opts.wrap && opts.wrap[i]) cell.setWrap(true);
    }
    sh.setRowHeight(rr, opts.rowHeight || 24);
  }
  var all = dp2Range_(sh, row, c1, lastCol, rows.length + 1);
  all.setBorder(true, true, true, true, false, true, DP2C.border, SpreadsheetApp.BorderStyle.SOLID);
  return row + 1 + rows.length;
}
/* v1.4.18 [FEED-GUARD]: a value into a cell: a guarded one (dp2FinT_, dp2FinN_) as the formula that it is, any other as plain text. */
function dp2Put_(rng, x) {
  return (typeof x === 'string' && x.charAt(0) === '=') ? rng.setNumberFormat('General').setFormula(x) : rng.setNumberFormat('@').setValue(x);
}
/* key/value block: pairs [[k, v, color?]] within columns c1..c2 (value in the last 2 columns) */
function dp2KV_(sh, row, c1, c2, pairs) {
  for (var i = 0; i < pairs.length; i++) {
    var rr = row + i;
    var band = dp2Range_(sh, rr, c1, c2); band.setBackground(DP2C.surface).setFontSize(9.5);
    var k = dp2Range_(sh, rr, c1, c2 - 3).merge(); k.setValue(pairs[i][0]).setFontColor(DP2C.ink2).setWrap(true);
    var v = dp2Range_(sh, rr, c2 - 2, c2).merge(); dp2Put_(v, pairs[i][1]).setFontFamily('Roboto Mono').setFontSize(9).setFontColor(pairs[i][2] || DP2C.ink);
    // 1.2.27: a long value used to overflow leftwards under the label and was clipped at its start; it now wraps on two
    // lines, left-aligned, so the leading figure is always visible. Short values stay right-aligned on one line.
    var vLong = String(pairs[i][3] !== undefined ? pairs[i][3] : (pairs[i][1] === null || pairs[i][1] === undefined ? '' : pairs[i][1])).length > 34;   // v1.4.18: [3] = the words of a guarded value
    v.setHorizontalAlignment(vLong ? 'left' : 'right').setWrap(vLong);
    // wrapped cells auto-grow past setRowHeight; setRowHeightsForced pins three lines (the rest stays in the cell).
    if (vLong && typeof sh.setRowHeightsForced === 'function') sh.setRowHeightsForced(rr, 1, 40); else sh.setRowHeight(rr, vLong ? 40 : 22);
  }
  dp2Range_(sh, row, c1, c2, pairs.length).setBorder(true, true, true, true, false, false, DP2C.border, SpreadsheetApp.BorderStyle.SOLID);
  return row + pairs.length;
}
/* chart data: each page owns a hidden data sheet (_DP2_Charts_PD / _DP2_Charts_T10), reset by its builder */
var DP2_CHART_ROW_ = 1;
var DP2_CHART_SHEET_ = null;
function dp2ChartsBegin_(name) {
  var sh = dp2Sheet_(name, true);
  sh.clear();
  DP2_CHART_SHEET_ = sh;
  DP2_CHART_ROW_ = 1;
  try { sh.hideSheet(); } catch (e) {}
  return sh;
}
function dp2ChartData_(title, header, rows, fmt) {
  var sh = DP2_CHART_SHEET_ || dp2ChartsBegin_(DP2.SHEET_CHARTS);
  sh.getRange(DP2_CHART_ROW_, 1).setValue('## ' + title);
  var start = DP2_CHART_ROW_ + 1;
  var data = [header].concat(rows);
  var width = header.length;
  for (var i = 0; i < data.length; i++) { while (data[i].length < width) data[i].push(''); }
  sh.getRange(start, 1, data.length, width).setValues(data);
  DP2_CHART_ROW_ = start + data.length + 1;
  // 1.2.27: axis and data-label number formats follow the data cells (hAxis.format is ignored by the renderer).
  if (fmt && rows.length && width > 1) sh.getRange(start + 1, 2, rows.length, width - 1).setNumberFormat(fmt);
  return sh.getRange(start, 1, data.length, width);
}
function dp2Chart_(sh, type, range, row, col, opts) {
  opts = opts || {};
  // 1.2.25 (2026-10-25): every EmbeddedChart on both pages rendered as a blank canvas and the option set was cut to
  // the minimum. 1.2.27 (2026-10-26): a 28-chart probe on a scratch sheet isolated the cause -- chartArea (nested or
  // dotted) alone blanks Sheets' renderer. Title, subtitle, hAxis/vAxis (title, min/max, gridlines, textStyle,
  // slantedText), bar.groupWidth, backgroundColor, fontName, titleTextStyle, annotations, legend, series data labels,
  // is3D and pieHole all render, so every option except chartArea is passed through. Axis number formats follow the
  // DATA CELLS (hAxis.format is ignored): dp2ChartData_ takes a format. offsetX/offsetY place a chart inside a slot.
  // setNumHeaders(1): the first data row is the header (series names in legends; no phantom 'Bucket'/'Stage' category).
  var b = sh.newChart().addRange(range).setNumHeaders(1).setPosition(row, col, opts.offsetX || 0, opts.offsetY || 0)
      .setOption('width', opts.width || 640).setOption('height', opts.height || 250)
      .setOption('legend', opts.legend || { position: 'none' });
  var skip = { width: 1, height: 1, legend: 1, chartArea: 1, offsetX: 1, offsetY: 1 };
  for (var k in opts) {
    if (opts.hasOwnProperty(k) && !skip[k] && opts[k] !== undefined && opts[k] !== null) b.setOption(k, opts[k]);
  }
  if (type === 'BAR') b.setChartType(Charts.ChartType.BAR);
  else if (type === 'COLUMN') b.setChartType(Charts.ChartType.COLUMN);
  else if (type === 'LINE') b.setChartType(Charts.ChartType.LINE);
  else if (type === 'SCATTER') b.setChartType(Charts.ChartType.SCATTER);
  else if (type === 'AREA') b.setChartType(Charts.ChartType.AREA);
  else if (type === 'PIE') b.setChartType(Charts.ChartType.PIE);
  sh.insertChart(b.build());
}

/* ========================================================= readers: workbook */
function dp2ReadStatusKV_() {
  var sh = dp2Sheet_(DP2.SRC_STATUS, false);
  var out = {};
  if (!sh) return out;
  var vals = sh.getDataRange().getValues();
  if (!vals.length) return out;
  var hdr = dp2HeaderMap_(vals[0]);
  var kc = hdr['Global Key'], vc = hdr['Value'];
  if (kc === undefined) return out;
  for (var r = 1; r < vals.length; r++) { var k = dp2Str_(vals[r][kc]).trim(); if (k) out[k] = dp2Str_(vals[r][vc]); }
  return out;
}
function dp2ParseFeed_(kv) {
  var s = kv['TFB Decision Feed'] || '';
  var m = /^([A-Z_]+)(?:\(([^)]*)\))?/.exec(s);
  var run = /run=(\d+)/.exec(s);
  var when = /\|\s*(\d{4}-\d{2}-\d{2} \d{2}:\d{2})/.exec(s);
  var reasons = s.split('|').pop().trim();
  // 1.2.28: the release vocabulary (scripts/release_decision_feed.py): 'EXECUTABLE | run=N | .. | expires=YYYY-MM-DDTHH:MM:SS+03:00 | ..'
  // and the supersede downgrade a new sync writes at its start: 'NOT_ACTIONABLE(final_publication) | run=N | .. | superseded_by_run=M.A'.
  var exp = /\|\s*expires=(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})\+03:00/.exec(s);
  var sup = /\|\s*superseded_by_run=(\d+)\.\d+/.exec(s);
  return { raw: s, state: m ? m[1] : '', blocker: m && m[2] ? m[2] : '', run: run ? run[1] : '', at: when ? when[1] : '', reasons: /failed|passed|ok/i.test(reasons) ? reasons : '',
           expiresMs: exp ? Date.UTC(+exp[1], +exp[2] - 1, +exp[3], +exp[4] - 3, +exp[5], +exp[6]) : null, expiresHm: exp ? exp[4] + ':' + exp[5] : '', supersededBy: sup ? sup[1] : '' };
}
/** 1.2.28: one reading of the decision feed for every chip, KPI, row and alert on both pages. */
function dp2FeedView_(feed, nowMs) {
  var st = String((feed && feed.state) || '');
  if (/^EXECUTABLE/.test(st)) {
    if (typeof feed.expiresMs === 'number' && nowMs >= feed.expiresMs) {
      return { label: 'EXPIRED', kind: 'amber', color: DP2C.amber, live: false,
               note: 'the release of run ' + (feed.run || 'n/a') + ' expired at ' + feed.expiresHm + ' Riyadh (480-minute clock); the next sync\'s cohort is released after its final audit' };
    }
    return { label: 'EXECUTABLE', kind: 'green', color: DP2C.green, live: true,
             note: 'released for run ' + (feed.run || 'n/a') + (feed.expiresHm ? ', valid until ' + feed.expiresHm + ' Riyadh' : '') };
  }
  if (/^NOT_ACTIONABLE/.test(st) && feed.supersededBy) {
    return { label: 'SYNC RUNNING', kind: 'amber', color: DP2C.amber, live: false,
             note: 'a new sync (run ' + feed.supersededBy + ') withdrew run ' + (feed.run || 'n/a') + ' by design; the feed returns to EXECUTABLE when that run is released (scheduled release after the sync)' };
  }
  if (/^ACTIONABLE|^OK/.test(st)) return { label: 'ACTIONABLE', kind: 'green', color: DP2C.green, live: true, note: '' };
  if (/^NOT_ACTIONABLE/.test(st)) {
    return { label: 'NOT ACTIONABLE', kind: 'red', color: DP2C.red, live: false,
             note: (feed.blocker || 'blocked') + (feed.reasons ? ' - ' + feed.reasons : '') };
  }
  return { label: st || 'n/a', kind: 'amber', color: DP2C.amber, live: false, note: '' };
}
/* v1.4.1 [LAST-GOOD]: a finished render of Top_10_Investments is kept in a hidden tab; a page with no seats (a render
 * stopped by Google after it cleared the board) is read from that copy. */
var DP2_T10_LAST_GOOD_PROP = 'DP2_T10_LAST_GOOD';   // 0 / off / false / no = the 1.4.0 reader; default on
var DP2_T10_LAST_GOOD_SHEET = '_DP2_T10_LastGood';
var DP2_T10_LG_MEMO_ = null;   // one read (and at most one copy) per execution
function dp2T10LastGoodOn_() { return !/^(0|off|false|no)$/i.test(dp2Str_(dp2Prop_(DP2_T10_LAST_GOOD_PROP)).trim()); }
/* v1.4.8 [EMPTY-FINISHED]: a render that ran to its end and seated nobody is the live board, not a stopped render. */
var DP2_T10_EMPTY_LIVE_PROP = 'DP2_T10_EMPTY_LIVE';   // 0 / off / false / no = the 1.4.7 rule; default on
function dp2T10EmptyLiveOn_() { return !/^(0|off|false|no)$/i.test(dp2Str_(dp2Prop_(DP2_T10_EMPTY_LIVE_PROP)).trim()); }
/* PURE: the cockpit's status line of a finished render with no candidate to seat. */
function dp2T10EmptyFinished_(status) {
  var s = dp2Str_(status);
  return /\|\s*status:\s*ok\b/i.test(s) && /\|\s*output:\s*EMPTY\b/i.test(s) && !/running/i.test(s);
}
/* PURE: what to do with a read of the main page -> 'keep' (copy it), 'use' (read the copy instead) or 'live'.
 * v1.4.8: emptyLive (DP2_T10_EMPTY_LIVE) reads a finished empty board live; without it, the 1.4.7 rule. */
function dp2T10LastGoodAction_(parsed, emptyLive) {
  if (!parsed || !parsed.ok) return 'live';
  if (parsed.seats.length > 0 && !/running/i.test(parsed.status)) return 'keep';
  if (parsed.seats.length === 0) return emptyLive && dp2T10EmptyFinished_(parsed.status) ? 'live' : 'use';
  return 'live';
}
function dp2ReadTop10_() {
  var sh = dp2Sheet_(DP2.SRC_T10, false);
  if (!sh) return dp2ParseTop10_(null);
  var vals = sh.getDataRange().getValues();
  var live = dp2ParseTop10_(vals);
  if (!dp2T10LastGoodOn_()) return live;
  if (DP2_T10_LG_MEMO_ && DP2_T10_LG_MEMO_.liveStatus === live.status && DP2_T10_LG_MEMO_.liveSeats === live.seats.length) return DP2_T10_LG_MEMO_.out;
  var act = dp2T10LastGoodAction_(live, dp2T10EmptyLiveOn_()), out = live;
  try {
    var lg = dp2Sheet_(DP2_T10_LAST_GOOD_SHEET, act === 'keep');
    if (act === 'keep' && lg) {
      var w = 0; for (var r0 = 0; r0 < vals.length; r0++) w = Math.max(w, vals[r0].length);
      var grid = vals.map(function (row) { var o = row.slice(); while (o.length < w) o.push(''); return o; });
      lg.clear();
      if (lg.getMaxColumns() < w) lg.insertColumnsAfter(lg.getMaxColumns(), w - lg.getMaxColumns());   // a new tab has 26 columns, the board 30 (Codex P1, #1002)
      if (lg.getMaxRows() < grid.length) lg.insertRowsAfter(lg.getMaxRows(), grid.length - lg.getMaxRows());
      if (grid.length && w) lg.getRange(1, 1, grid.length, w).setValues(grid);
      try { lg.hideSheet(); } catch (eH) {}
    } else if (act === 'use' && lg && lg.getLastRow() > 1) {
      var kept = dp2ParseTop10_(lg.getDataRange().getValues());
      if (kept.ok && kept.seats.length > 0) { out = kept; out.fromLastGood = { liveStatus: live.status, liveRun: live.lastRun, keptRun: kept.lastRun }; }
    }
  } catch (eLg) { out = live; }
  DP2_T10_LG_MEMO_ = { liveStatus: live.status, liveSeats: live.seats.length, out: out };
  return out;
}
function dp2ParseTop10_(vals) {   // v1.4.1: the 1.4.0 reader, on given values
  var out = { ok: false, status: '', kpi: {}, panel: {}, seats: [], qualified: [], gaps: [], banner: '', alerts: {} };
  if (!vals) return out;
  out.ok = true;
  // v1.2.15: the engine's ALERTS table (type · count · required action) — the cash_floor row states the reserve the engine took
  (function () {
    var inA = false;
    for (var ra = 0; ra < vals.length; ra++) {
      var c0 = dp2Str_(vals[ra][0]).trim();
      if (/^ALERTS/.test(c0)) { inA = true; continue; }
      if (!inA) continue;
      if (!c0) { if (Object.keys(out.alerts).length) break; else continue; }
      if (c0 === 'Type') continue;
      if (/^[a-z][a-z0-9_]*$/.test(c0)) out.alerts[c0] = { count: dp2Num_(vals[ra][1]), text: dp2Str_(vals[ra][2]) };
      else if (Object.keys(out.alerts).length) break;
    }
  })();
  out.status = dp2Str_(vals.length > 1 ? vals[1][1] : '');
  // control panel: scan the first 16 rows for label/value pairs
  for (var r = 0; r < Math.min(16, vals.length); r++) {
    for (var c = 0; c + 1 < vals[r].length; c++) {
      var lab = dp2Str_(vals[r][c]).trim();
      if (/^T10: |^Cash Available|^Pending Proceeds|^Pool /.test(lab)) out.panel[lab] = vals[r][c + 1];
    }
  }
  // KPI row: the label row that holds 'Entered cash' in any column; values sit in the next row
  var kr = dp2FindRow_(vals, function (row) { for (var c = 0; c < row.length; c++) { var cl = dp2Str_(row[c]).trim(); if (/^entered cash/i.test(cl) || /^deployable \(sar\)$/i.test(cl)) return true; } return false; });   // v1.2.15: current layout heads the KPI row with 'Deployable (SAR)'
  if (kr >= 0 && kr + 1 < vals.length) { for (var i = 0; i < vals[kr].length; i++) { var k = dp2Str_(vals[kr][i]).trim(); if (k) out.kpi[k] = vals[kr + 1][i]; } }
  // v1.2.22: the cockpit's first KPI slot ('Entered cash (SAR)', formerly 'Deployable (SAR)') carries the engine's
  // kpis.deployable_sar = cash + pending proceeds LESS the absolute reserve (_select_and_size). The operator's cash is
  // the panel input 'Cash Available (SAR)'; the KPI is kept as the engine's deployable (dp2CashReserve_ reads the
  // reserve the last build took from the difference).
  out.enteredCash = null; out.kpiDeployable = null; out.panelCash = null; out.panelProceeds = null;
  for (var kk in out.kpi) { if (out.kpi.hasOwnProperty(kk) && (/^entered cash/i.test(kk) || /^deployable \(sar\)$/i.test(kk))) { out.kpiDeployable = dp2Num_(out.kpi[kk]); } }
  for (kk in out.panel) { if (out.panel.hasOwnProperty(kk)) { if (/^cash available/i.test(kk)) out.panelCash = dp2Num_(out.panel[kk]); else if (/^pending proceeds/i.test(kk)) out.panelProceeds = dp2Num_(out.panel[kk]); } }
  out.enteredCash = out.panelCash !== null ? out.panelCash : out.kpiDeployable;
  // banner
  var br = dp2FindRow_(vals, function (row) { var s = dp2Str_(row[0]); return /FEED|SELECTED|EXECUTABLE/.test(s) && s.length > 20 && !/^Status/.test(s); }, kr >= 0 ? kr : 0);
  if (br >= 0) out.banner = dp2Str_(vals[br][0]);
  // seats: first header row with Rank/Symbol
  var sr = dp2FindRow_(vals, function (row) { return dp2Str_(row[0]).trim() === 'Rank' && dp2Str_(row[1]).trim() === 'Symbol'; });
  if (sr >= 0) {
    var h = dp2HeaderMap_(vals[sr]);
    for (r = sr + 1; r < vals.length; r++) {
      var sym = dp2Str_(vals[r][h['Symbol']]).trim();
      if (!sym) break;
      out.seats.push(dp2RowObj_(vals[r], h));
    }
  }
  // all qualified
  var qr = dp2FindRow_(vals, function (row) { return /^ALL QUALIFIED/.test(dp2Str_(row[0])); });
  if (qr >= 0 && qr + 1 < vals.length) {
    var hq = dp2HeaderMap_(vals[qr + 1]);
    for (r = qr + 2; r < vals.length; r++) {
      var qs = dp2Str_(vals[r][hq['Symbol']]).trim();
      if (!qs) break;
      out.qualified.push(dp2RowObj_(vals[r], hq));
    }
    var mq = /\((\d+)\)/.exec(dp2Str_(vals[qr][0]));
    out.qualifiedCount = mq ? parseInt(mq[1], 10) : out.qualified.length;
  }
  // data gaps
  var gr = dp2FindRow_(vals, function (row) { return /^DATA GAPS/.test(dp2Str_(row[0])); });
  if (gr >= 0 && gr + 1 < vals.length) {
    var mg = /(\d+) of (\d+) passed/.exec(dp2Str_(vals[gr][0]));
    out.gapsPassed = mg ? parseInt(mg[1], 10) : null;
    out.gapsTotal = mg ? parseInt(mg[2], 10) : null;
    var hg = dp2HeaderMap_(vals[gr + 1]);
    for (r = gr + 2; r < vals.length; r++) {
      var g = dp2Str_(vals[r][0]).trim();
      if (!g) break;
      out.gaps.push({ gate: g, failed: dp2Num_(vals[r][hg['Candidates Failed'] !== undefined ? hg['Candidates Failed'] : 1]), share: dp2Num_(vals[r][hg['Share %'] !== undefined ? hg['Share %'] : 2]), examples: dp2Str_(vals[r][3]) });
    }
  }
  // status parsing
  var st = out.status;
  var mpool = /sheets pool (\d+) rows/.exec(st); out.scanned = mpool ? parseInt(mpool[1], 10) : null;
  var mout = /output: ([A-Z_]+)/.exec(st); out.output = mout ? mout[1] : '';
  var mrun = /Last run (\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})/.exec(st); out.lastRun = mrun ? mrun[1] : '';
  var mstab = /stab\[[^\]]*\]: (\d+) grace, (\d+) ft-carried/.exec(st); out.grace = mstab ? parseInt(mstab[1], 10) : null; out.fastTrack = mstab ? parseInt(mstab[2], 10) : null;
  var mep = /epoch=([^|]+)/.exec(st); out.epoch = mep ? mep[1].trim() : '';
  var mearn = /earn ⚠(\d+)\/(\d+)/.exec(st); out.earnFlagged = mearn ? parseInt(mearn[1], 10) : null;
  var mdup = /\((\d+) duplicate symbols removed\)/.exec(st); out.duplicates = mdup ? parseInt(mdup[1], 10) : null;
  return out;
}
function dp2RowObj_(row, h) {
  var o = {};
  for (var k in h) if (h.hasOwnProperty(k)) o[k] = row[h[k]];
  return o;
}
function dp2ReadPortfolioDecision_() {
  var sh = dp2Sheet_(DP2.SRC_PD, false);
  var out = { ok: false, status: '', panel: {} };
  if (!sh) return out;
  var vals = sh.getDataRange().getValues();
  out.ok = true;
  out.status = dp2Str_(vals.length > 1 ? vals[1][1] : '');
  for (var r = 0; r < Math.min(10, vals.length); r++) {
    for (var c = 0; c + 1 < vals[r].length; c++) { var lab = dp2Str_(vals[r][c]).trim(); if (/^PF: /.test(lab)) out.panel[lab] = vals[r][c + 1]; }
  }
  var mrun = /source readiness ([A-Z_]+)(?: \(run (\d+)\))?/.exec(out.status); out.readiness = mrun ? mrun[1] : ''; out.receiptRun = mrun && mrun[2] ? mrun[2] : '';
  var mev = /ibkr evidence ([A-Z_ ]+?):\s*capture ([0-9:]+) is ([0-9hm ]+) old \(limit ([0-9]+)m\)/.exec(out.status);
  out.evidence = mev ? { state: mev[1].trim(), capture: mev[2], age: mev[3].trim(), limit: parseInt(mev[4], 10) } : null;
  var mev2 = /ibkr evidence ([A-Z_ ]+?)(?:;|\|)/.exec(out.status); if (!out.evidence && mev2) out.evidence = { state: mev2[1].trim(), capture: '', age: '', limit: DP2.EVIDENCE_LIMIT_MIN };
  // 1.2.27: 10_My_Portfolio v1.5.12+ writes the SENT form with a parenthesis -- 'ibkr evidence SENT (capture 08:41 age 5m; ...)' --
  // which neither pattern above matched, so a certified run read UNKNOWN / UNCERTIFIED on this page.
  var mev3 = /ibkr evidence SENT \(capture ([0-9:]+) age ([0-9hm ]+?)[;)]/.exec(out.status);
  if (!out.evidence && mev3) out.evidence = { state: 'SENT', capture: mev3[1], age: mev3[2].trim(), limit: DP2.EVIDENCE_LIMIT_MIN };
  var mfx = /USD ([0-9.]+)/.exec(out.status); out.fx = mfx ? parseFloat(mfx[1]) : null;
  var mlr = /Last run (\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})/.exec(out.status); out.lastRun = mlr ? mlr[1] : ''; var mst = /\|\s*status:\s*([A-Za-z_]+)/.exec(out.status); out.state = mst ? mst[1].toUpperCase() : '';   // v1.2.30
  var mex = /excluded ([A-Z0-9., ]+?)(?: \||$)/.exec(out.status); out.excluded = mex ? mex[1].trim() : '';
  return out;
}
function dp2ReadLedger_() {
  var sh = dp2Sheet_(DP2.SRC_LEDGER, false);
  var out = { ok: false, lots: [], totals: {}, status: '' };
  if (!sh) return out;
  var vals = sh.getDataRange().getValues();
  out.ok = true;
  out.status = dp2Str_(vals.length > 1 ? vals[1][1] : '');
  var mt = /closed (-?[\d,.]+) · active (-?[\d,.]+) · lifetime (-?[\d,.]+)/.exec(out.status);
  if (mt) out.totals = { closed: dp2Num_(mt[1]), active: dp2Num_(mt[2]), lifetime: dp2Num_(mt[3]) };
  var mc = /(\d+) active · (\d+) closed/.exec(out.status); if (mc) { out.totals.activeCount = parseInt(mc[1], 10); out.totals.closedCount = parseInt(mc[2], 10); }
  out.open = dp2LedgerOpen_(vals);   // v1.4.18: for the decisions, by what stands there
  var any = dp2FinalOn_();   // v1.4.18: with the final decisions on a lot is active in any case, as they count it
  var hr = dp2FindRow_(vals, function (row) { return dp2Str_(row[0]).trim() === 'Symbol' && dp2Str_(row[3]).trim() === 'Status'; });
  if (hr < 0) return out;
  var h = dp2HeaderMap_(vals[hr]);
  for (var r = hr + 1; r < vals.length; r++) {
    var sym = dp2Str_(vals[r][h['Symbol']]).trim();
    if (!sym) continue;
    if (dp2Str_(vals[r][h['Status']]).trim() !== 'Active' && !(any && /^\s*active\s*$/i.test(dp2Str_(vals[r][h['Status']])))) continue;
    var o = dp2RowObj_(vals[r], h);
    out.lots.push({
      symbol: sym, name: dp2Str_(o['Name']), ccy: dp2Str_(o['Ccy']), buyDate: o['Buy Date'], buyPrice: dp2Num_(o['Buy Price']), shares: any ? (out.open ? dp2Shares_(o['Shares']) : null) : dp2Num_(o['Shares']),
      costBasis: dp2Num_(o['Cost Basis']), price: dp2Num_(o['Current Price']), fx: dp2Num_(o['FX→SAR']), mvSar: dp2Num_(o['Market Value SAR']),
      unrealSar: dp2Num_(o['Unrealized G/L SAR']), dividends: dp2Num_(o['Dividends Recv']), totalReturnSar: dp2Num_(o['Total Return SAR']), returnPct: dp2Num_(o['Return %']),
      holdingDays: dp2Num_(o['Holding Days'])
    });
  }
  return out;
}
function dp2ReadMyPortfolio_() {
  var sh = dp2Sheet_(DP2.SRC_MP, false);
  var out = {};
  if (!sh) return out;
  var vals = sh.getDataRange().getValues();
  if (vals.length < 2) return out;
  var h = dp2HeaderMap_(vals[0]);
  for (var r = 1; r < vals.length; r++) {
    var sym = dp2Str_(vals[r][h['Symbol']]).trim();
    if (!sym) continue;
    out[sym] = {
      assetClass: dp2Str_(vals[r][h['Asset Class']]), sector: dp2Str_(vals[r][h['Sector']]), industry: dp2Str_(vals[r][h['Industry']]), exchange: dp2Str_(vals[r][h['Exchange']]),
      price: dp2Num_(vals[r][h['Current Price']]), w52hi: dp2Num_(vals[r][h['52W High']]), w52lo: dp2Num_(vals[r][h['52W Low']]), w52pos: dp2Num_(vals[r][h['52W Position %']]),
      rsi: dp2Num_(vals[r][h['RSI (14)']]), roi1m: dp2Num_(vals[r][h['Expected ROI 1M']]), roi3m: dp2Num_(vals[r][h['Expected ROI 3M']]), roi12m: dp2Num_(vals[r][h['Expected ROI 12M']]),
      overall: dp2Num_(vals[r][h['Overall Score']]), risk: dp2Str_(vals[r][h['Risk Bucket']]), reco: dp2Str_(vals[r][h['Recommendation']]), recoDetail: dp2Str_(vals[r][h['Recommendation Detail']]),
      qty: dp2Num_(vals[r][h['Position Qty']]), avgCost: dp2Num_(vals[r][h['Avg Cost']]), vol30: dp2Num_(vals[r][h['Volatility 30D']]),
      forecastSource: h['Forecast Source'] !== undefined ? dp2Str_(vals[r][h['Forecast Source']]) : '', warnings: h['Warnings'] !== undefined ? dp2Str_(vals[r][h['Warnings']]) : ''   // v1.2.20: the rotation floor guard's provenance inputs
    };
  }
  return out;
}
function dp2ReadCash_() {
  var sh = dp2Sheet_(DP2.SRC_CASH, false);
  if (!sh) return null;
  var vals = sh.getDataRange().getValues();
  if (vals.length < 2) return null;
  var h = dp2HeaderMap_(vals[0]);
  var bc = h['Balance SAR'] !== undefined ? h['Balance SAR'] : 4;
  var dc = h['Date'] !== undefined ? h['Date'] : 0;
  for (var r = vals.length - 1; r >= 1; r--) { var b = dp2Num_(vals[r][bc]); if (b !== null) return { balance: b, date: vals[r][dc] }; }
  return null;
}
/* v1.2.2 — ONE cash basis for both pages and the shared allocation memo (Codex P1): the Top_10 panel cash
   (v1.2.22: the panel input 'Cash Available (SAR)'; the KPI slot is the engine's deployable after its reserve and is
   used only when no panel cash is found) → the IBKR cash (v1.2.22: the daily read-only capture when it is newer than
   the _IBKR_* tabs) × fx (STALE-flagged past DP2.IBKR_TABS_STALE_H) → _Cash_Snapshot → none. The balances not chosen
   are kept so the pages can disclose a discrepancy. */
function dp2CashBasis_(t, ib, fx) {
  var out = { sar: null, source: 'n/a', basis: 'none', entered: null, ibkrSar: null, snapSar: null, snapDate: '', other: null, otherLabel: '', diffPct: null, warn: false };
  var cashUsd = dp2Num_(ib && ib.account ? ib.account['cash_usd'] : null);
  if (cashUsd !== null) out.ibkrSar = cashUsd * (fx || DP2.FX_DEFAULT);
  var snap = null; try { snap = dp2ReadCash_(); } catch (eC) { snap = null; }
  if (snap) { out.snapSar = dp2Num_(snap.balance); out.snapDate = dp2DateStr_(snap.date) || dp2Str_(snap.date); }
  out.entered = (t && t.enteredCash !== null && t.enteredCash !== undefined) ? dp2Num_(t.enteredCash) : null;
  out.kpiDeployable = (t && t.kpiDeployable !== undefined) ? t.kpiDeployable : null;   // v1.2.22
  if (out.entered !== null) { out.sar = out.entered; out.basis = 'top10'; out.source = (t && t.panelCash !== null && t.panelCash !== undefined) ? 'Top_10 panel (Cash Available)' : 'Top_10 KPI (the engine\'s deployable; no panel cash found)'; }
  else if (out.ibkrSar !== null) { out.sar = out.ibkrSar; out.basis = 'ibkr'; out.source = 'IBKR ' + dp2Str_(ib.account['as_of']) + (ib.stale ? ' — STALE snapshot' : ''); }
  else if (out.snapSar !== null) { out.sar = out.snapSar; out.basis = 'snapshot'; out.source = '_Cash_Snapshot ' + out.snapDate; }
  if (out.basis !== 'ibkr' && out.ibkrSar !== null) { out.other = out.ibkrSar; out.otherLabel = 'IBKR snapshot ' + dp2Str_(ib.account['as_of']) + (ib.ageH !== null ? ' (' + dp2Fmt_(ib.ageH, 0) + ' h old' + (ib.stale ? ', STALE' : '') + ')' : ''); }
  else if (out.snapSar !== null && out.basis !== 'snapshot') { out.other = out.snapSar; out.otherLabel = '_Cash_Snapshot ' + out.snapDate; }
  if (out.sar !== null && out.other !== null && out.sar > 0) { out.diffPct = (out.other - out.sar) / out.sar * 100; out.warn = Math.abs(out.diffPct) > DP2.CASH_DIFF_WARN_PCT; }
  return out;
}
/* One line for the pages: which balance the allocation uses and how far the other reading is from it. */
function dp2CashBasisText_(cb) {
  if (!cb || cb.sar === null) return 'no cash figure — enter it in the Top_10 panel';
  var t = dp2Fmt_(cb.sar) + ' SAR from ' + cb.source;
  if (cb.other !== null) t += ' · ' + cb.otherLabel + ' reads ' + dp2Fmt_(cb.other) + ' SAR (' + (cb.diffPct >= 0 ? '+' : '') + dp2Fmt_(cb.diffPct, 1) + '%)' + (cb.warn ? ' — RECONCILE before placing orders' : '');
  return t;
}
/* v1.2.22: the coverage blocker names the page that fails. The sync's Name floor (final publication D3) allows at
 * most 1 % blank Names per market page (Mutual_Funds 2,474 rows → 24); recounted here from the four source sheets
 * (Symbol and Name columns only). A blank Name is filled by the sync from the reviewed captions in
 * data/verified_name_labels.json, which expire after seven days unless the Verified Name Label Renewal workflow
 * renews them. */
var DP2_NAME_PAGES_ = ['Market_Leaders', 'Global_Markets', 'Commodities_FX', 'Mutual_Funds'];
var DP2_NAME_COV_MEMO_ = null;
function dp2NameCoverage_() {
  if (DP2_NAME_COV_MEMO_) return DP2_NAME_COV_MEMO_;
  var res = [];
  for (var p = 0; p < DP2_NAME_PAGES_.length; p++) {
    var sh = dp2Sheet_(DP2_NAME_PAGES_[p], false);
    if (!sh || sh.getLastRow() < 2) continue;
    var hdr = sh.getRange(1, 1, 1, sh.getLastColumn()).getValues()[0], si = -1, ni = -1;
    for (var c = 0; c < hdr.length; c++) { var h = dp2Str_(hdr[c]).trim(); if (h === 'Symbol' && si < 0) si = c; else if (h === 'Name' && ni < 0) ni = c; }
    if (si < 0 || ni < 0) continue;
    var n = sh.getLastRow() - 1, sv = sh.getRange(2, si + 1, n, 1).getValues(), nv = sh.getRange(2, ni + 1, n, 1).getValues(), rows = 0, blank = 0;
    for (var r = 0; r < n; r++) { if (!dp2Str_(sv[r][0]).trim()) continue; rows++; if (!dp2Str_(nv[r][0]).trim()) blank++; }
    var allowed = Math.floor(rows * 0.01 + 1e-9);
    res.push({ page: DP2_NAME_PAGES_[p], rows: rows, blank: blank, allowed: allowed, pct: rows ? (rows - blank) / rows * 100 : null, fail: blank > allowed });
  }
  DP2_NAME_COV_MEMO_ = res;
  return res;
}
function dp2CoverageNote_() {
  var nc = [];
  try { nc = dp2NameCoverage_(); } catch (eN) { nc = []; }
  var bad = nc.filter(function (x) { return x.fail; });
  if (!bad.length) return 'a market page is below its coverage floor — see the sync\'s final publication';
  return bad.map(function (x) { return x.page + ' Name coverage ' + dp2Fmt_(x.pct, 2) + '% (' + x.blank + ' blank Names, ' + x.allowed + ' allowed)'; }).join('; ') + ' — below the 99% floor; renew the reviewed Name captions (workflow Verified Name Label Renewal)';
}
function dp2ReadGmInvestability_() {
  var sh = dp2Sheet_(DP2.SRC_GM, false);
  var out = { total: 0, counts: {} };
  if (!sh) return out;
  var last = sh.getLastColumn();
  var hdr = sh.getRange(1, 1, 1, last).getValues()[0];
  var h = dp2HeaderMap_(hdr);
  var ic = h['Investability Status'];
  if (ic === undefined) return out;
  var n = sh.getLastRow() - 1;
  if (n <= 0) return out;
  var col = sh.getRange(2, ic + 1, n, 1).getValues();
  for (var r = 0; r < col.length; r++) { var v = dp2Str_(col[r][0]).trim().toUpperCase(); if (!v) continue; out.total++; out.counts[v] = (out.counts[v] || 0) + 1; }
  return out;
}
/* v1.2.36 [EVIDENCE-SINCE]: Script Property DP2_EVIDENCE_SINCE = 'YYYY-MM-DD' or 'YYYY-MM-DD HH:MM' (Riyadh; default OFF =
 * the 1.2.35 pages), read once per execution. The INVESTABLE hit rate of the matured records made at or after that time
 * (Performance_Log 'Date Recorded (Riyadh)') is shown beside the all-time figure; see dp2ReadHitRates_. */
var DP2_EVIDENCE_SINCE_PROP = 'DP2_EVIDENCE_SINCE';
var DP2_ES_READ_ = false, DP2_ES_ = null;
/* PURE: null (off) | { label: 'YYYY-MM-DD' or 'YYYY-MM-DD HH:MM', key: 'YYYY-MM-DD HH:MM:SS' } */
function dp2EvidenceSinceParse_(raw) {
  var m = /^(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2}))?$/.exec(dp2Str_(raw).trim());
  if (!m) return null;
  var y = +m[1], mo = +m[2], d = +m[3], t = new Date(Date.UTC(y, mo - 1, d));
  if (t.getUTCFullYear() !== y || t.getUTCMonth() !== mo - 1 || t.getUTCDate() !== d) return null;
  if (m[4] !== undefined && (+m[4] > 23 || +m[5] > 59)) return null;
  var day = m[1] + '-' + m[2] + '-' + m[3];
  return m[4] === undefined ? { label: day, key: day + ' 00:00:00' } : { label: day + ' ' + m[4] + ':' + m[5], key: day + ' ' + m[4] + ':' + m[5] + ':00' };
}
function dp2EvidenceSince_() {
  if (!DP2_ES_READ_) { DP2_ES_ = dp2EvidenceSinceParse_(dp2Prop_(DP2_EVIDENCE_SINCE_PROP)); DP2_ES_READ_ = true; }
  return DP2_ES_;
}
/* A 'Date Recorded (Riyadh)' cell -> 'YYYY-MM-DD HH:MM:SS' ('' when it holds no date); a date-typed cell is formatted
 * in Riyadh time (DP2.TZ), a text cell is read as written. */
function dp2RecordedKey_(v) {
  if (Object.prototype.toString.call(v) === '[object Date]') return isNaN(v.getTime()) ? '' : Utilities.formatDate(v, DP2.TZ, 'yyyy-MM-dd HH:mm:ss');
  var m = /^(\d{4}-\d{2}-\d{2})(?:[ T](\d{2}):(\d{2})(?::(\d{2}))?)?/.exec(dp2Str_(v).trim());
  if (!m) return '';
  return m[1] + ' ' + (m[2] === undefined ? '00:00:00' : m[2] + ':' + m[3] + ':' + (m[4] === undefined ? '00' : m[4]));
}
/* PURE: '' (off) | ' . since <when>: <rate> (n <records>)' | ' . since <when>: none matured yet' |
 * ' . since <when>: n/a (no Date Recorded column)' */
function dp2EvidenceSinceTxt_(s) {
  if (!s) return '';
  var head = ' \u00b7 since ' + s.label + ': ';
  if (!s.col) return head + 'n/a (no Date Recorded column)';
  return s.n ? head + dp2PctPlain_(s.wins / s.n * 100, 1) + ' (n ' + dp2Fmt_(s.n) + ')' : head + 'none matured yet';
}
/* The dp2SelfTest core: the parser, the record key and the tile text. */
function dp2EvidenceSinceCoreOk_() {
  try {
    var a = dp2EvidenceSinceParse_('2026-11-09 13:05'), b = dp2EvidenceSinceParse_('2026-11-10');
    var okP = !!a && a.key === '2026-11-09 13:05:00' && !!b && b.key === '2026-11-10 00:00:00' && dp2EvidenceSinceParse_('2026-02-30') === null && dp2EvidenceSinceParse_('on') === null;
    var okK = dp2RecordedKey_('2026-11-09 13:04:59') < a.key && dp2RecordedKey_('2026-11-09 13:05:00') >= a.key && dp2RecordedKey_('n/a') === '';
    var okT = dp2EvidenceSinceTxt_({ label: 'x', col: true, wins: 3, n: 5 }) === ' \u00b7 since x: 60.0% (n 5)' && dp2EvidenceSinceTxt_({ label: 'x', col: true, wins: 0, n: 0 }) === ' \u00b7 since x: none matured yet' && dp2EvidenceSinceTxt_(null) === '';
    return okP && okK && okT;
  } catch (e) { return false; }
}
/* v1.4.4 [EVIDENCE-RECENT]: Script Property DP2_EVIDENCE_RECENT_DAYS -> days (absent, blank or unreadable = 30; 1 to 365 =
 * that many; 0 / off / false / no = 0 = the 1.4.3 tile). Read once per execution. */
var DP2_EVIDENCE_RECENT_PROP = 'DP2_EVIDENCE_RECENT_DAYS';
var DP2_ER_ = 0, DP2_ER_READ_ = false;
/* PURE */
function dp2EvidenceRecentParse_(raw) {
  var t = dp2Str_(raw).replace(/^\s+|\s+$/g, '').toLowerCase();
  if (t === '') return 30;
  if (/^(0|off|false|no)$/.test(t)) return 0;
  var n = /^\d{1,3}$/.test(t) ? parseInt(t, 10) : 30;
  return n >= 1 && n <= 365 ? n : 30;
}
function dp2EvidenceRecentDays_() {
  if (!DP2_ER_READ_) { DP2_ER_ = dp2EvidenceRecentParse_(dp2Prop_(DP2_EVIDENCE_RECENT_PROP)); DP2_ER_READ_ = true; }
  return DP2_ER_;
}
/* PURE: '' (off) | ' . targets of the last <N> days: <rate> (n <records>)' | '... none matured' |
 * '... n/a (no Target Date column)' */
function dp2EvidenceRecentTxt_(s) {
  if (!s || !s.days) return '';
  var head = ' \u00b7 targets of the last ' + s.days + ' days: ';
  if (!s.col) return head + 'n/a (no Target Date column)';
  return s.n ? head + dp2PctPlain_(s.wins / s.n * 100, 1) + ' (n ' + dp2Fmt_(s.n) + ')' : head + 'none matured';
}
/* v1.4.16 [EVIDENCE-REST]: Script Property DP2_EVIDENCE_REST (default ON; 0 / off / false / no = the 1.4.15 tile). The
 * tile's records of the recent window are read against the rest of the list, like for like. */
function dp2EvidenceRestOn_() { return !/^(0|off|false|no)$/i.test(dp2Str_(dp2Prop_('DP2_EVIDENCE_REST')).trim()); }
/* PURE: the market of a symbol is its suffix ('ABC.US' -> 'US'); a symbol without one is read as US. */
function dp2MarketKey_(sym) {
  var s = dp2Str_(sym).trim().toUpperCase(), i = s.lastIndexOf('.');
  if (!s) return '';
  return i > 0 && i < s.length - 1 ? s.slice(i + 1) : 'US';
}
/* PURE: the week of a 'yyyy-MM-dd ...' key, Monday to Sunday, as a number; '' when the key is not a date. */
function dp2WeekKey_(key) {
  var m = /^(\d{4})-(\d{2})-(\d{2})/.exec(dp2Str_(key));
  if (!m) return '';
  return Math.floor((Date.UTC(parseInt(m[1], 10), parseInt(m[2], 10) - 1, parseInt(m[3], 10)) / 86400000 + 3) / 7);
}
/* PURE: rows = [symbol, horizon, target key, realized ROI, investability, outcome] of the matured records of the
 * window. A record of the label (INVESTABLE with a WIN or a LOSS, as the tile counts) is set beside the records
 * without the label in its own market, horizon and target week; a group of fewer than 5 leaves it out. */
function dp2EvidenceRestCore_(rows, days, of) {
  var rest = {}, inv = [], i, k, roi, mk, hz, wk, up, o;
  for (i = 0; i < (rows ? rows.length : 0); i++) {
    roi = dp2Num_(rows[i][3]); mk = dp2MarketKey_(rows[i][0]); hz = dp2Str_(rows[i][1]).trim().toUpperCase(); wk = dp2WeekKey_(rows[i][2]);
    if (roi === null || !mk || !hz || wk === '') continue;
    k = mk + '|' + hz + '|' + wk; up = roi > 0 ? 1 : 0;
    if (dp2Str_(rows[i][4]).toUpperCase() === 'INVESTABLE') {
      o = dp2Str_(rows[i][5]).toUpperCase();
      if (o === 'WIN' || o === 'LOSS') inv.push([k, up, dp2Str_(rows[i][0]).trim().toUpperCase()]);
      continue;
    }
    if (!rest.hasOwnProperty(k)) rest[k] = [0, 0];
    rest[k][0] += up; rest[k][1]++;
  }
  var out = { days: days, col: true, n: 0, of: of, ups: 0, base: 0, names: 0 }, seen = {}, g;
  for (i = 0; i < inv.length; i++) {
    g = rest.hasOwnProperty(inv[i][0]) ? rest[inv[i][0]] : null;
    if (!g || g[1] < 5) continue;
    out.n++; out.ups += inv[i][1]; out.base += g[0] / g[1];
    if (!seen.hasOwnProperty(inv[i][2])) { seen[inv[i][2]] = true; out.names++; }
  }
  return out;
}
/* PURE: the reading of the gap - a yardstick, not a test. A name is counted once: its records overlap. */
function dp2EvidenceRestRead_(s) {
  if (!s || !s.n || s.names < 10) return 'too few names to read';
  var p = Math.min(1, Math.max(0, s.base / s.n)), gap = (s.ups - s.base) / s.n;
  return Math.abs(gap) <= 2 * Math.sqrt(p * (1 - p) / s.names) + 1e-9 ? 'within noise' : 'outside noise';
}
/* PURE: '' (off) | ' . against the rest of the list, like for like: <gap> pts (<reading>; n <records>[ of <N>],
 * <names> names)' | '... none to compare' | '... n/a (no <name> column)' */
function dp2EvidenceRestTxt_(s) {
  if (!s || !s.days) return '';
  var head = ' \u00b7 against the rest of the list, like for like: ';
  if (!s.col) return head + 'n/a (no ' + dp2Str_(s.miss) + ' column)';
  if (!s.n) return head + 'none to compare';
  var g = Math.round((s.ups - s.base) / s.n * 1000) / 10;
  return head + (g > 0 ? '+' : (g < 0 ? '\u2212' : '')) + Math.abs(g).toFixed(1) + ' pts (' + dp2EvidenceRestRead_(s) + '; n ' + dp2Fmt_(s.n) + (s.n < s.of ? ' of ' + dp2Fmt_(s.of) : '') + ', ' + dp2Fmt_(s.names) + (s.names === 1 ? ' name)' : ' names)');
}
/* PURE (v1.4.16): the dp2SelfTest line of the rules above on fixed inputs. */
function dp2EvidenceRestCoreOk_() {
  try {
    var rows = [], i, head = ' \u00b7 against the rest of the list, like for like: ';
    for (i = 0; i < 6; i++) rows.push(['R' + i + '.US', '1M', '2026-11-03 10:00:00', i < 3 ? 1.5 : -2, 'WATCHLIST', i < 3 ? 'WIN' : 'LOSS']);   // the group: 3 of 6 rose
    rows.push(['AAA.US', '1M', '2026-11-05 09:00:00', 4, 'INVESTABLE', 'WIN'], [' aaa.us', '1m', '2026-11-08', '-1.2', 'INVESTABLE', 'LOSS']);   // its week: Mon 2 to Sun 8 Nov; one name twice
    rows.push(['CCC.US', '1M', '2026-11-09', 3, 'INVESTABLE', 'WIN'], ['DDD.SR', '1M', '2026-11-03', 3, 'INVESTABLE', 'WIN'], ['EEE.US', '2W', '2026-11-03', 3, 'INVESTABLE', 'WIN']);   // another week, market, horizon
    rows.push(['FFF.US', '1M', '2026-11-03', '', 'INVESTABLE', 'WIN'], ['GGG.US', '1M', '2026-11-03', 2, 'INVESTABLE', 'OPEN'], ['HHH.US', '1M', '2026-11-03', 9, '', '']);   // no return; not the tile's; a 7th of the group
    var s = dp2EvidenceRestCore_(rows, 30, 7);
    var a = s.n === 2 && s.of === 7 && s.ups === 1 && Math.abs(s.base - 8 / 7) < 1e-12 && s.names === 1 && s.col === true && s.days === 30;
    var b = dp2MarketKey_(' abc.us ') === 'US' && dp2MarketKey_('1120.SR') === 'SR' && dp2MarketKey_('ABC') === 'US' && dp2MarketKey_('ABC.') === 'US' && dp2MarketKey_('') === '';
    var c = dp2WeekKey_('2026-11-02 00:00:00') === dp2WeekKey_('2026-11-08 23:59:59') && dp2WeekKey_('2026-11-09') === dp2WeekKey_('2026-11-02') + 1 && dp2WeekKey_('2026-11-01') === dp2WeekKey_('2026-11-02') - 1 && dp2WeekKey_('x') === '';
    var d = dp2EvidenceRestTxt_(null) === '' && dp2EvidenceRestTxt_({ days: 0 }) === '' &&
            dp2EvidenceRestTxt_(s) === head + '\u22127.1 pts (too few names to read; n 2 of 7, 1 name)' &&
            dp2EvidenceRestTxt_({ days: 30, col: true, n: 200, of: 200, ups: 50, base: 70, names: 40 }) === head + '\u221210.0 pts (within noise; n 200, 40 names)' &&
            dp2EvidenceRestTxt_({ days: 30, col: true, n: 200, of: 250, ups: 110, base: 70, names: 100 }) === head + '+20.0 pts (outside noise; n 200 of 250, 100 names)' &&
            dp2EvidenceRestTxt_({ days: 30, col: true, n: 40, of: 40, ups: 10, base: 10, names: 12 }) === head + '0.0 pts (within noise; n 40, 12 names)' &&
            dp2EvidenceRestTxt_({ days: 7, col: true, n: 0, of: 5, ups: 0, base: 0, names: 0 }) === head + 'none to compare' &&
            dp2EvidenceRestTxt_({ days: 7, col: false, miss: 'Realized ROI %' }) === head + 'n/a (no Realized ROI % column)';
    return a && b && c && d;
  } catch (x) { return false; }
}
/* PURE (v1.4.4 [PLAN-ACCEPT]): the final row is a HOLD that asks for no change to the stop ('Hold; stop 9.50.', 'Hold;
 * the stop working at IBKR ... nothing to change.'). A row that says raise, place or verify is not. */
function dp2FinalHoldsStop_(r) {
  return !!r && r.decision === 'HOLD' && !/\b(raise|place|verify)\b/i.test(dp2Str_(r.todo));
}
/* PURE (v1.4.4 [TOTAL-RETURN]): '' unless the ledger lot carries dividends received; else ' . total return <p>% with
 * dividends <amount> <ccy> (ledger)' - the lot's Total Return SAR over its cost in SAR (cost x fx). */
function dp2TotalReturnTxt_(l, fx) {
  if (!l || !(l.dividends > 0) || typeof l.totalReturnSar !== 'number' || !(l.costBasis > 0) || !(fx > 0)) return '';
  return ' \u00b7 total return ' + dp2Pct_(l.totalReturnSar / (l.costBasis * fx) * 100, 1) + ' with dividends ' + dp2Fmt_(l.dividends, 2) + ' ' + dp2Str_(l.ccy) + ' (ledger)';
}
/* v1.4.6 [RETURN-COL]: Script Property DP2_RETURN_WITH_DIV (default on), read once per execution. */
var DP2_RETURN_COL_PROP = 'DP2_RETURN_WITH_DIV';
var DP2_RC_ = null;
function dp2ReturnColOn_() {
  if (DP2_RC_ === null) DP2_RC_ = !/^(0|off|false|no)$/i.test(dp2Str_(dp2Prop_(DP2_RETURN_COL_PROP)).trim());
  return DP2_RC_;
}
/* PURE (v1.4.6 [RETURN-COL]): does the lot's ledger row carry dividends received and a total return to show? */
function dp2LotHasTotal_(l, fx) {
  return !!l && l.dividends > 0 && typeof l.totalReturnSar === 'number' && isFinite(l.totalReturnSar) && l.costBasis > 0 && fx > 0;
}
/* PURE (v1.4.6 [RETURN-COL]): the table's return cell, a fraction: the total with dividends for such a lot when on,
 * else the price-only figure of 1.4.5 (unrealized SAR over the cost in SAR; blank without both). */
function dp2LotReturn_(l, fx, on) {
  if (on && dp2LotHasTotal_(l, fx)) return l.totalReturnSar / (l.costBasis * fx);
  return l && l.unrealSar && l.costBasis ? (l.unrealSar / (l.costBasis * fx)) : null;
}
/* PURE (v1.4.6 [RETURN-COL]): the name cell's tail. On, for a lot with dividends: what the return cell counts and the
 * price-only figure; otherwise the 1.4.4 text. */
function dp2ReturnNameTxt_(l, fx, on) {
  if (!(on && dp2LotHasTotal_(l, fx))) return dp2TotalReturnTxt_(l, fx);
  var price = l.unrealSar !== null && l.unrealSar !== undefined && isFinite(l.unrealSar) ? ' \u00b7 price only ' + dp2Pct_(l.unrealSar / (l.costBasis * fx) * 100, 1) : '';
  return ' \u00b7 with dividends ' + dp2Fmt_(l.dividends, 2) + ' ' + dp2Str_(l.ccy) + ' (ledger)' + price;
}
function dp2V146CoreOk_() {
  try {
    var l = { dividends: 12.5, totalReturnSar: -9.375, unrealSar: -56.25, costBasis: 100, ccy: 'USD' };
    var a = Math.abs(dp2LotReturn_(l, 3.75, true) + 0.025) < 1e-12 && Math.abs(dp2LotReturn_(l, 3.75, false) + 0.15) < 1e-12 &&
            Math.abs(dp2LotReturn_({ dividends: 0, totalReturnSar: 5, unrealSar: 5, costBasis: 100 }, 3.75, true) - 5 / 375) < 1e-12 &&
            dp2LotReturn_({ unrealSar: 0, costBasis: 100 }, 3.75, true) === null && dp2LotReturn_(null, 3.75, true) === null;
    var b = dp2ReturnNameTxt_(l, 3.75, true) === ' \u00b7 with dividends 12.50 USD (ledger) \u00b7 price only \u221215.0%' &&
            dp2ReturnNameTxt_(l, 3.75, false) === dp2TotalReturnTxt_(l, 3.75) && dp2ReturnNameTxt_({ dividends: 0 }, 3.75, true) === '';
    return a && b;
  } catch (x) { return false; }
}
function dp2V144CoreOk_() {
  try {
    var a = dp2EvidenceRecentParse_('') === 30 && dp2EvidenceRecentParse_(' OFF ') === 0 && dp2EvidenceRecentParse_('0') === 0 && dp2EvidenceRecentParse_('14') === 14 && dp2EvidenceRecentParse_('999') === 30 && dp2EvidenceRecentParse_('x') === 30;
    var b = dp2EvidenceRecentTxt_(null) === '' && dp2EvidenceRecentTxt_({ days: 30, col: true, wins: 3, n: 5 }) === ' \u00b7 targets of the last 30 days: 60.0% (n 5)' && dp2EvidenceRecentTxt_({ days: 7, col: true, wins: 0, n: 0 }) === ' \u00b7 targets of the last 7 days: none matured' && dp2EvidenceRecentTxt_({ days: 7, col: false, wins: 0, n: 0 }) === ' \u00b7 targets of the last 7 days: n/a (no Target Date column)';
    var c = dp2FinalHoldsStop_({ decision: 'HOLD', todo: 'Hold; stop 9.50.' }) === true && dp2FinalHoldsStop_({ decision: 'HOLD', todo: 'Hold; raise the stop to 9.50 for all 100 shares.' }) === false && dp2FinalHoldsStop_({ decision: 'HOLD', todo: 'Hold. Verify at IBKR before any change: x' }) === false && dp2FinalHoldsStop_({ decision: 'SELL', todo: 'Sell.' }) === false && dp2FinalHoldsStop_(null) === false;
    var d = dp2TotalReturnTxt_({ dividends: 0, totalReturnSar: 5, costBasis: 100, ccy: 'USD' }, 3.75) === '' && dp2TotalReturnTxt_({ dividends: 12.5, totalReturnSar: 18.75, costBasis: 100, ccy: 'USD' }, 3.75) === ' \u00b7 total return +5.0% with dividends 12.50 USD (ledger)' && dp2TotalReturnTxt_({ dividends: 12.5, totalReturnSar: null, costBasis: 100, ccy: 'USD' }, 3.75) === '';
    var e = dp2StopOfRecordText_(9.5, 10, 9.47, true, null, null, { covered: 100, shares: 100, planHolds: true }).indexOf('broker 9.47 \u2014 accepted by the plan (0.3% under the stop of record)') > 0 && dp2StopOfRecordText_(9.5, 10, 9.47, true, null, null, { covered: 100, shares: 100 }).indexOf('raise to 9.50') > 0;
    return a && b && c && d && e;
  } catch (x) { return false; }
}
function dp2ReadHitRates_() {
  var sh = dp2Sheet_(DP2.SRC_PERF, false);
  var out = { ok: false, labels: [] };
  if (!sh) return out;
  var vals = sh.getDataRange().getValues();
  var hr = dp2FindRow_(vals, function (row) { return dp2Str_(row[0]).trim() === 'Record ID'; });
  if (hr < 0) return out;
  var h = dp2HeaderMap_(vals[hr]);
  var cStatus = h['Status'], cOut = h['Outcome'], cInv = h['Entry Investability'], cReco = h['Entry Recommendation'], cHor = h['Horizon'];
  var agg = { 'INVESTABLE': [0, 0], 'WATCHLIST': [0, 0], 'ACCUMULATE / 1M': [0, 0], 'ALL': [0, 0] };
  var es = dp2EvidenceSince_(), cRec = es ? (h['Date Recorded (Riyadh)'] !== undefined ? h['Date Recorded (Riyadh)'] : h['Date Recorded']) : undefined, esW = 0, esN = 0;   // v1.2.36
  var rd = dp2EvidenceRecentDays_(), cTgt = rd ? (h['Target Date (Riyadh)'] !== undefined ? h['Target Date (Riyadh)'] : h['Target Date']) : undefined, rW = 0, rN = 0;   // v1.4.4
  var rFrom = rd ? Utilities.formatDate(new Date(new Date().getTime() - rd * 86400000), DP2.TZ, 'yyyy-MM-dd HH:mm:ss') : '';
  var er = !!rd && cTgt !== undefined && dp2EvidenceRestOn_(), cSym = h['Symbol'], cRoi = h['Realized ROI %'], erMiss = !er ? '' : (cSym === undefined ? 'Symbol' : (cHor === undefined ? 'Horizon' : (cRoi === undefined ? 'Realized ROI %' : ''))), erRows = [], erKey = '';   // v1.4.16 [EVIDENCE-REST]
  for (var r = hr + 1; r < vals.length; r++) {
    if (dp2Str_(vals[r][cStatus]).toLowerCase() !== 'matured') continue;
    if (er && !erMiss) { erKey = dp2RecordedKey_(vals[r][cTgt]); if (erKey >= rFrom) erRows.push([vals[r][cSym], vals[r][cHor], erKey, vals[r][cRoi], vals[r][cInv], vals[r][cOut]]); }   // v1.4.16: the window's matured records, whatever their outcome
    var o = dp2Str_(vals[r][cOut]).toUpperCase();
    if (o !== 'WIN' && o !== 'LOSS') continue;
    var win = o === 'WIN' ? 1 : 0;
    agg['ALL'][0] += win; agg['ALL'][1]++;
    var inv = dp2Str_(vals[r][cInv]).toUpperCase();
    if (agg[inv]) { agg[inv][0] += win; agg[inv][1]++; }
    if (es && inv === 'INVESTABLE' && cRec !== undefined && dp2RecordedKey_(vals[r][cRec]) >= es.key) { esW += win; esN++; }   // v1.2.36
    if (rd && inv === 'INVESTABLE' && cTgt !== undefined && dp2RecordedKey_(vals[r][cTgt]) >= rFrom) { rW += win; rN++; }   // v1.4.4
    if (/ACCUMULATE/.test(dp2Str_(vals[r][cReco]).toUpperCase()) && dp2Str_(vals[r][cHor]) === '1M') { agg['ACCUMULATE / 1M'][0] += win; agg['ACCUMULATE / 1M'][1]++; }
  }
  out.ok = true;
  var order = ['INVESTABLE', 'WATCHLIST', 'ACCUMULATE / 1M', 'ALL'];
  for (var i = 0; i < order.length; i++) { var a = agg[order[i]]; out.labels.push({ label: order[i], wins: a[0], n: a[1], rate: a[1] ? a[0] / a[1] : null }); }
  if (es) out.since = { label: es.label, key: es.key, col: cRec !== undefined, wins: esW, n: esN, rate: esN ? esW / esN : null };   // v1.2.36
  if (rd) out.recent = { days: rd, col: cTgt !== undefined, wins: rW, n: rN };   // v1.4.4
  if (er && rN) out.rest = erMiss ? { days: rd, col: false, miss: erMiss } : dp2EvidenceRestCore_(erRows, rd, rN);   // v1.4.16
  return out;
}
function dp2ReadS1_() {
  var sh = dp2Sheet_(DP2.SRC_S1, false);
  var out = { ok: false, verdict: '', criteria: [] };
  if (!sh) return out;
  var vals = sh.getDataRange().getValues();
  out.ok = true;
  var mv = /verdict: ([A-Z_]+)/.exec(dp2Str_(vals[0] ? vals[0].join(' ') : ''));
  out.verdict = mv ? mv[1] : '';
  var hr = dp2FindRow_(vals, function (row) { return dp2Str_(row[1]).trim() === 'Criterion'; });
  if (hr >= 0) for (var r = hr + 1; r < vals.length; r++) { if (!dp2Str_(vals[r][1])) break; out.criteria.push({ n: dp2Num_(vals[r][0]), name: dp2Str_(vals[r][1]), status: dp2Str_(vals[r][2]), detail: dp2Str_(vals[r][3]) }); }
  return out;
}
function dp2ReadShadowSwitch_() {
  var sh = dp2Sheet_(DP2.SRC_SHADOW, false);
  var out = [];
  if (!sh) return out;
  var vals = sh.getRange(1, 1, Math.min(12, sh.getLastRow()), Math.min(4, sh.getLastColumn())).getValues();
  for (var r = 0; r < vals.length; r++) {
    if (/^switch scan/.test(dp2Str_(vals[r][0]))) {
      try { var arr = JSON.parse(dp2Str_(vals[r][1])); for (var i = 0; i < arr.length; i++) out.push({ sell: arr[i].sell, buy: arr[i].buy, delta: dp2Num_(arr[i].delta_pct), hurdle: dp2Num_(arr[i].hurdle_pct) }); } catch (e) {}
    }
  }
  return out;
}

/* ========================================================= readers: IBKR tabs */
function dp2EnsureIbkrTabs_(ss) {
  var seeded = [];
  var specs = [
    [DP2.IB_ACCOUNT, ['key', 'value'], DP2_SEED_ACCOUNT_],
    [DP2.IB_ORDERS, ['symbol', 'side', 'type', 'qty', 'price', 'status', 'placed_utc'], DP2_SEED_ORDERS_],
    [DP2.IB_TRADES, ['symbol', 'name', 'ccy', 'exit_type', 'span', 'realized_usd'], DP2_SEED_TRADES_],
    [DP2.IB_NAV, ['date', 'twr_cum_since_inception'], DP2_SEED_NAV_]
  ];
  for (var i = 0; i < specs.length; i++) {
    var sh = ss.getSheetByName(specs[i][0]);
    var fresh = false;
    if (!sh) { sh = ss.insertSheet(specs[i][0]); fresh = true; }
    if (fresh || sh.getLastRow() === 0) {
      var data = [specs[i][1]].concat(specs[i][2]);
      sh.getRange(1, 1, data.length, specs[i][1].length).setValues(data);
      sh.getRange(1, 1, 1, specs[i][1].length).setFontWeight('bold').setBackground(DP2C.headerBg);
      sh.setFrozenRows(1);
      seeded.push(specs[i][0] + ' (seeded ' + specs[i][2].length + ' rows)');
    } else {
      seeded.push(specs[i][0] + ' (kept, ' + (sh.getLastRow() - 1) + ' rows)');
    }
  }
  return seeded;
}
function dp2IbkrAgeHours_(asOf) {
  // '2026-10-17 18:15 Riyadh' | '2026-10-17 18:15' | Date → hours since, or null
  if (asOf === null || asOf === undefined || asOf === '') return null;
  var ms = null;
  if (asOf instanceof Date) ms = asOf.getTime();
  else {
    var m = /^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})/.exec(dp2Str_(asOf).trim());
    if (m) ms = Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4] - 3, +m[5]);   // Riyadh = UTC+3
  }
  return ms === null || isNaN(ms) ? null : Math.max(0, (Date.now() - ms) / 3600000);
}
function dp2ReadIbkr_() {
  var out = { account: {}, orders: [], trades: [], nav: [], tabs: {}, ordersKnown: false, ageH: null, stale: false };
  var a = dp2Sheet_(DP2.IB_ACCOUNT, false);
  out.tabs.account = !!(a && a.getLastRow() > 1);
  out.tabs.orders = !!(dp2Sheet_(DP2.IB_ORDERS, false) && dp2Sheet_(DP2.IB_ORDERS, false).getLastRow() > 1);
  out.tabs.trades = !!(dp2Sheet_(DP2.IB_TRADES, false) && dp2Sheet_(DP2.IB_TRADES, false).getLastRow() > 1);
  out.tabs.nav = !!(dp2Sheet_(DP2.IB_NAV, false) && dp2Sheet_(DP2.IB_NAV, false).getLastRow() > 1);
  if (a && a.getLastRow() > 1) { var av = a.getRange(2, 1, a.getLastRow() - 1, 2).getValues(); for (var i = 0; i < av.length; i++) { var k = dp2Str_(av[i][0]).trim(); if (k) out.account[k] = av[i][1]; } }
  var o = dp2Sheet_(DP2.IB_ORDERS, false);
  if (o && o.getLastRow() > 1) { var ov = o.getRange(2, 1, o.getLastRow() - 1, 7).getValues(); for (i = 0; i < ov.length; i++) { if (!dp2Str_(ov[i][0])) continue; out.orders.push({ symbol: dp2Str_(ov[i][0]).trim().toUpperCase(), side: dp2Str_(ov[i][1]), type: dp2Str_(ov[i][2]).toUpperCase(), qty: dp2Num_(ov[i][3]), price: dp2Num_(ov[i][4]), status: dp2Str_(ov[i][5]).toUpperCase(), placed: dp2Str_(ov[i][6]) }); } }
  var t = dp2Sheet_(DP2.IB_TRADES, false);
  if (t && t.getLastRow() > 1) { var tv = t.getRange(2, 1, t.getLastRow() - 1, 6).getValues(); for (i = 0; i < tv.length; i++) { if (!dp2Str_(tv[i][0])) continue; out.trades.push({ symbol: dp2Str_(tv[i][0]), name: dp2Str_(tv[i][1]), ccy: dp2Str_(tv[i][2]), exit: dp2Str_(tv[i][3]), span: dp2Str_(tv[i][4]), pnl: dp2Num_(tv[i][5]) }); } }
  var n = dp2Sheet_(DP2.IB_NAV, false);
  if (n && n.getLastRow() > 1) { var nv = n.getRange(2, 1, n.getLastRow() - 1, 2).getValues(); for (i = 0; i < nv.length; i++) { var d = nv[i][0]; var c = dp2Num_(nv[i][1]); if (d && c !== null) out.nav.push({ date: (d instanceof Date) ? Utilities.formatDate(d, DP2.TZ, 'yyyy-MM-dd') : dp2Str_(d), cps: c }); } }
  try { dp2IbkrOverlayCapture_(out); } catch (eCap) { out.captureNote = 'capture not read (' + dp2Str_(eCap && eCap.message || eCap).slice(0, 80) + ')'; }   // v1.2.22
  out.ageH = dp2IbkrAgeHours_(out.account['as_of']);
  out.stale = out.ageH === null ? out.tabs.account : out.ageH > DP2.IBKR_TABS_STALE_H;
  // v1.2.5 (review finding): broker orders are KNOWN only from a dated, fresh snapshot. An absent/empty orders tab, a
  // missing _IBKR_Account (no as_of) or a snapshot older than DP2.IBKR_TABS_STALE_H = unknown — cached NEW/SUBMITTED
  // rows are never read as live protection.
  out.ordersKnown = !!(out.tabs.orders && out.tabs.account && out.ageH !== null && !out.stale);
  out.unknownWhy = !out.tabs.orders ? '_IBKR_Orders tab missing or empty' : (!out.tabs.account || out.ageH === null ? '_IBKR_Account has no as_of for the orders snapshot' : (out.stale ? 'snapshot ' + dp2Fmt_(out.ageH, 0) + ' h old (limit ' + DP2.IBKR_TABS_STALE_H + ' h) — order statuses unverified' : ''));
  return out;
}
/* v1.2.22: the daily READ-ONLY IBKR capture (the scheduled task writes 'TFB_IBKR_Capture_*.json', schema
 * tfb.ibkr-capture/v1, to Drive; read through 10_My_Portfolio pdIbkrLatestCapture_, the same reader Portfolio_Decision
 * uses) supersedes _IBKR_Account / _IBKR_Orders when it is newer: cash (settled), NAV, stock value and unrealized from
 * the USD (else BASE) balance, gross leverage = stock value / NAV, and the WORKING orders as captured. Trades, the NAV
 * history and the TWR stay on the tabs. Read-only: nothing is written; without the reader or a capture the tabs are
 * used exactly as before. */
function dp2IbkrOverlayCapture_(out) {
  if (typeof pdIbkrLatestCapture_ !== 'function') { out.captureNote = 'capture reader not installed (10_My_Portfolio v1.5.12+)'; return false; }
  var cap = pdIbkrLatestCapture_(new Date().getTime());
  out.cap = cap;   // v1.4.18: as it was read, for dp2FinBroker_
  if (!cap || !cap.ok || !cap.json) { out.captureNote = 'no capture (' + dp2Str_(cap && cap.reason || 'unknown') + ')'; return false; }
  var j = cap.json;
  if (dp2Str_(j.schema) !== 'tfb.ibkr-capture/v1') { out.captureNote = 'capture schema not recognised'; return false; }
  var capMs = Date.parse(dp2Str_(j.captured_at));
  if (isNaN(capMs)) { out.captureNote = 'capture time unreadable'; return false; }
  var tabAge = dp2IbkrAgeHours_(out.account['as_of']);
  var tabMs = tabAge === null ? null : new Date().getTime() - tabAge * 3600000;
  if (tabMs !== null && tabMs >= capMs) { out.captureNote = 'the _IBKR_* tabs are newer than the capture'; return false; }
  var bals = (j.balances && j.balances.balances) || [], usd = null, base = null, i;
  for (i = 0; i < bals.length; i++) { var cc = dp2Str_(bals[i] && bals[i].currency).toUpperCase(); if (cc === 'USD') usd = bals[i]; else if (cc === 'BASE') base = bals[i]; }
  var b = usd || base;
  if (!b) { out.captureNote = 'capture has no USD balance'; return false; }
  var acct = {}, k;
  for (k in out.account) if (out.account.hasOwnProperty(k)) acct[k] = out.account[k];
  var nav = dp2Num_(b.net_liquidation_value), stk = dp2Num_(b.stock_market_value), settled = dp2Num_(b.settled_cash), cashB = dp2Num_(b.cash_balance);
  if (settled === null && cashB === null) { out.captureNote = 'capture balance has no cash'; return false; }
  acct['as_of'] = Utilities.formatDate(new Date(capMs), DP2.TZ, 'yyyy-MM-dd HH:mm') + ' Riyadh';
  acct['source'] = 'IBKR read-only capture ' + dp2Str_(cap.name);
  acct['cash_usd'] = settled !== null ? settled : cashB;
  if (nav !== null) acct['nav_usd'] = nav;
  if (stk !== null) acct['stock_mv_usd'] = stk;
  if (dp2Num_(b.unrealized_pnl) !== null) acct['unrealized_usd'] = dp2Num_(b.unrealized_pnl);
  if (nav && stk !== null) acct['leverage'] = Math.round(stk / nav * 100) / 100;
  var ords = (j.orders && j.orders.orders) || [], mapped = [];
  var coverRem = !dp2CohortLegacy_();   // v1.2.31 (Codex P1 on #896): coverage = the shares an order can still sell (dp2CoverQty_)
  for (i = 0; i < ords.length; i++) {
    var o = ords[i] || {}, pdsc = dp2Str_(o.primary_description), sdsc = dp2Str_(o.secondary_description);
    var mo = /^(buy|sell)\s+[\d,\.]+\s+(\S+)/i.exec(pdsc);
    var typ = dp2Str_(o.order_type).toUpperCase().replace(/\s+/g, '_');
    if (typ === 'STP') typ = 'STOP'; else if (typ === 'LMT') typ = 'LIMIT'; else if (typ === 'STP_LMT') typ = 'STOP_LIMIT';
    var px = null;
    if (/STOP/.test(typ)) { var mstp = /STP\s+(?:LMT\s+)?([\d,]*\.?\d+)/i.exec(sdsc); px = mstp ? dp2Num_(mstp[1].replace(/,/g, '')) : null; }
    else px = dp2Num_(o.limit_price);
    mapped.push({ symbol: mo ? mo[2].toUpperCase() : '', side: dp2Str_(o.side).toUpperCase() || (mo ? mo[1].toUpperCase() : ''), type: typ, qty: dp2CoverQty_(o, coverRem), total: dp2Num_(o.total_shares_qty), price: px, status: dp2Str_(o.order_status).toUpperCase(), placed: dp2Str_(o.order_time), remaining: dp2Num_(o.remaining_shares_qty), working: true });
  }
  out.account = acct; out.orders = mapped;
  out.tabs.account = true; out.tabs.orders = true;
  out.capture = { name: dp2Str_(cap.name), ms: capMs, positions: ((j.positions && j.positions.positions) || []).length, orders: mapped.length };
  out.captureNote = 'IBKR read-only capture ' + Utilities.formatDate(new Date(capMs), DP2.TZ, 'yyyy-MM-dd HH:mm') + ' Riyadh';
  return true;
}
/* v1.2.31 (Codex P1 on #896): an IBKR order protects only the shares it can still sell. A partly filled stop for 100
 * shares with 20 remaining covers 20, not 100 - its total made a 50-share holding read fully covered and suppressed
 * the place-a-stop advice for the 30 unprotected shares. Coverage = the remaining quantity (capped at the order
 * total) when the capture carries it, the total otherwise; DP2_COHORT_LEGACY keeps the 1.2.30 total. Pure. */
function dp2CoverQty_(o, useRemaining) {
  var tot = dp2Num_(o && o.total_shares_qty), rem = dp2Num_(o && o.remaining_shares_qty);
  if (useRemaining !== true || rem === null) return tot;
  return Math.max(0, tot !== null ? Math.min(rem, tot) : rem);
}
/* v1.2.2 (Codex P1): broker TP / stop levels come ONLY from orders in an active status. Historical REPLACED,
   CANCELLED, FILLED or unknown-status rows never supply a level, so a replaced stop can no longer make an
   unprotected lot look protected; their last prices are kept separately (lastTp / lastStop) for the wording. */
function dp2OrderActive_(status) {
  var st = dp2Str_(status).toUpperCase();
  if (/CANCEL|REPLACED|INACTIVE|REJECT|EXPIRED/.test(st)) return false;
  if (st === 'FILLED') return false;
  return /NEW|SUBMITTED|PRESUBMITTED|PENDING_SUBMIT|WORKING|PARTIALLY/.test(st);
}
/* PURE (v1.4.18): the whole name of the security in an order's description ('Sell 25 ZQA B STP 15.00' -> 'ZQA B'); '' = none is read. */
function dp2OrderName_(text) {
  var m = /^\s*(?:buy|sell)\s+[\d,.]+\s+(\S.*?)(?:\s+(?:STP|STOP|LMT|LIMIT|MKT|MARKET)\b.*)?\s*$/i.exec(dp2Str_(text));
  return m ? m[1].replace(/\s+/g, ' ').toUpperCase() : '';
}
/* PURE (v1.4.18): the security that the BROKER calls by a name, in the words of dp2SecKey_; '' = not proven. As scripts/ibkr_capture.py
 * security_of() reads it: a US ticker, with a class of one letter behind a space, a dot, a dash or a stroke - its QQA.L is the class L,
 * never London. Held to that function by a test. */
function dp2BrokerKey_(name) {
  var m = /^([A-Z][A-Z0-9]{0,4})(?:[ .\-\/]([A-Z]))?(?:\.US)?$/.exec(dp2Str_(name).trim().toUpperCase());
  return m ? m[1] + (m[2] ? '-' + m[2] : '') + '.US' : '';
}
/* PURE (v1.4.18): the same for a POSITION of the capture, whose name may carry its US exchange (ZQA.NYSE is ZQA; security_of() again). */
function dp2BrokerShare_(name) {
  var m = /^(.*\S)(?:[ .]US|\.(?:NYSE|NASDAQ|NG|NM|OQ))$|^(.*[ .\-\/][A-Z])\.N$/.exec(dp2Str_(name).trim().toUpperCase());
  return (m && dp2BrokerKey_(m[1] || m[2])) || dp2BrokerKey_(name);
}
/* PURE (v1.4.18): what a field of the capture says as a text: '' = nothing, null = no plain text (a list, a number, a line break, another script). */
function dp2Said_(v) {
  if (v === null || v === undefined) return '';
  return typeof v === 'string' && /^[\x20-\x7e]*$/.test(v) ? v.trim() : null;
}
/* PURE (v1.4.18): the terms that one description of an order states -> { kind, prices, gtc }; null = anything but the plain terms of one
 * stop, stop limit or limit order that is good till cancelled ('STP 15.00, GTC'; an empty text states nothing). */
function dp2OrderTerms_(text) {
  var said = dp2Said_(text); if (said === null) return null;
  var t = said.toUpperCase(), m = /^(?:(?:STP|STOP)(?:[ _](LMT|LIMIT))?|(LMT|LIMIT))\b/.exec(t);
  var kind = m ? (m[2] ? 'LIMIT' : (m[1] ? 'STOP_LIMIT' : 'STOP')) : '', prices = [];
  var w = (m ? t.slice(m[0].length) : t).split(/[\s;]+|,(?!\d)/).filter(function (x) { return !!x; });
  while (w.length && /\d/.test(w[0])) { var px = dp2OrderCount_(w.shift()); if (!px) return null; prices.push(px); }
  if (prices.length > (kind === 'STOP_LIMIT' ? 2 : (kind ? 1 : 0)) || (w.length && !/^(GTC|GOOD[ -]TILL?[ -]CANCELL?ED)$/.test(w.join(' ')))) return null;
  return { kind: kind, prices: prices, gtc: w.length > 0 };
}
/* PURE (v1.4.18): a count of shares or a price as a field of an order states it: undefined = nothing is stated, null = no number. */
function dp2OrderCount_(v) {
  if (v === null || v === undefined || (typeof v === 'string' && !v.trim())) return undefined;
  if (typeof v === 'string') return /^(\d{1,3}(,\d{3})+|\d+)(\.\d+)?$/.test(v.trim()) ? Number(v.trim().replace(/,/g, '')) : null;
  return typeof v === 'number' && isFinite(v) && v >= 0 ? v : null;
}
/* PURE (v1.4.18): why a row of the capture is no proof of a working sale; '' = it is one: its status is one of the working words, its
 * shares and its terms are stated and agree wherever they are said twice, some are left, and it is good till cancelled. It may ask for
 * more than scripts/ibkr_capture.py does, never for less (held to it by a test). r gets its kind, its price and its shares. */
function dp2OrderDoubt_(o, r, told, terms) {
  var st = r.status.replace(/[\s_-]/g, ''), typed = (dp2Said_(o.order_type) || '').toUpperCase().replace(/[ _-]/g, ''), a = dp2OrderTerms_(terms), b = dp2OrderTerms_(o.secondary_description);
  var known = { STOP: 'STOP', STP: 'STOP', STOPLIMIT: 'STOP_LIMIT', STPLMT: 'STOP_LIMIT', STOPLMT: 'STOP_LIMIT', STPLIMIT: 'STOP_LIMIT', LIMIT: 'LIMIT', LMT: 'LIMIT' };
  var kinds = [known[typed] || '?', a ? a.kind : '?', b ? b.kind : '?'].filter(function (x, i, all) { return x && all.indexOf(x) === i; });
  if (kinds.length === 1 && kinds[0] !== '?') r.type = kinds[0];
  var why = /^(NEW|SUBMITTED|PRESUBMITTED|WORKING|PARTIALLYFILLED|REPLACED)$/.test(st) ? '' : (st ? 'its status reads ' + r.status : 'its status is not stated');   // what it says of its shares and its price is read all the same
  var tot = dp2OrderCount_(o.total_shares_qty), rem = dp2OrderCount_(o.remaining_shares_qty), cum = dp2OrderCount_(o.cum_shares_qty), said = dp2OrderCount_(told);
  var left = typeof tot === 'number' && typeof cum === 'number' ? Math.round((tot - cum) * 1e9) / 1e9 : undefined;
  if (tot === null || rem === null || cum === null || !said || !(rem === undefined ? left > 0 : rem > 0)) why = why || 'its remaining shares are not stated';
  else if ((left !== undefined && left < 0) || rem > (left !== undefined ? left : tot) || [tot, rem, left].indexOf(said) < 0) why = why || 'its shares contradict each other';
  else r.qty = rem === undefined ? left : rem;
  if (!r.type) return why || 'its terms are not those of one plain order';
  var field = dp2OrderCount_(o.limit_price), stops = [], limits = field === undefined || (field === 0 && r.type === 'STOP') ? [] : [field];
  [a, b].forEach(function (t) { if (t.kind && t.prices.length) { if (t.kind !== 'LIMIT') stops.push(t.prices[0]); if (t.kind === 'LIMIT' || t.prices.length === 2) limits.push(t.prices[t.prices.length - 1]); } });
  var one = function (list) { return list.length > 0 && list[0] > 0 && list.every(function (x) { return x === list[0]; }); };
  if (r.type === 'STOP' ? !one(stops) || limits.length : (r.type === 'LIMIT' ? !one(limits) : !one(stops) || !one(limits))) return why || 'its prices are not those of one plain order';
  r.price = r.type === 'LIMIT' ? limits[0] : stops[0];
  return why || (a.gtc || b.gtc ? '' : 'it is not said to be good till cancelled');
}
/* PURE (v1.4.18): what the rows of the capture's orders prove, each { key: the security or '', name, side: BUY, SELL or '' (either), over: it can no
 * longer trade, why: '' = a proven working sale, ... }. */
function dp2BrokerRows_(orders) {
  var word = function (v) { var t = dp2Said_(v); return t === null ? '?' : t.toUpperCase(); };
  var number = function (o, names) {   // an order's number, as every spelling of it; two names that say two numbers say none
    var had = [];
    names.forEach(function (n) { var v = typeof o[n] === 'number' || typeof o[n] === 'string' ? String(o[n]).trim() : '', m = /^([+-]?)0*(\d+)(\.0+)?$/.exec(v), x = m ? (m[1] === '-' && m[2] !== '0' ? '-' : '') + m[2] : ''; if (x && had.indexOf(x) < 0) had.push(x); });
    return had;
  };
  var rows = orders.map(function (raw) {
    var o = raw && typeof raw === 'object' && !Array.isArray(raw) ? raw : {}, text = dp2Said_(o.primary_description) || '';
    var r = { key: '', name: '', side: word(o.side), status: word(o.order_status), type: '', qty: null, price: null, placed: dp2Said_(o.order_time) || '', named: false, left: dp2OrderCount_(o.remaining_shares_qty) || dp2OrderCount_(o.total_shares_qty) || null, why: '', perm: '', client: '', number: '' };
    r.over = /^(FILLED|(API_?)?CANCELL?ED|EXPIRED|INACTIVE|REJECTED)$/.test(r.status.replace(/[\s-]+/g, '_'));
    if (r.status === 'FILLED') text = text.replace(/^\s*sold\b/i, 'Sell').replace(/^\s*bought\b/i, 'Buy');   // how a finished row says its side
    var first = /^\s*(buy|sell)\b/i.exec(text), said = first ? first[1].toUpperCase() : '';
    var d = /^\s*(?:buy|sell)\s+((?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?)\s+([A-Z0-9]{1,6}(?:[ .\-\/][A-Z])?(?:\.US)?)(?:\s+((?:STP|STOP|LMT|LIMIT|MKT|MARKET)\b.*))?\s*$/i.exec(text);
    r.side = (r.side && r.side !== 'BUY' && r.side !== 'SELL') || (r.side && said && r.side !== said) || dp2Said_(o.primary_description) === null ? '' : (r.side || said);
    r.name = d ? d[2].toUpperCase() : dp2OrderName_(text); r.key = d ? dp2BrokerKey_(d[2]) : ''; r.named = !!d;
    r.why = d ? dp2OrderDoubt_(o, r, d[1], d[3]) : 'its row names no share that can be read';
    var perm = number(o, ['perm_id', 'permanent_id']).filter(function (x) { return x !== '0'; }), num = number(o, ['order_id']);
    r.perm = perm.length === 1 ? perm[0] : ''; r.number = num.length && num[0] !== '0' ? num[0] : ''; r.client = number(o, ['client_id'])[0] || '';
    return r;
  });
  var two = function (a, b) {   // two rows are two orders only where what both of them say makes them two (ibkr_capture.py _two_orders)
    if (a.perm && b.perm) return a.perm !== b.perm;
    if (a.key && b.key && a.key !== b.key) return true;
    if (a.client && b.client && a.client !== b.client) return true;
    if (a.number && b.number) return a.number !== b.number;
    if (a.side && b.side && a.side !== b.side) return true;
    return !!a.type && !!b.type && a.type !== b.type && (a.type === 'LIMIT' || b.type === 'LIMIT');
  };
  rows.forEach(function (a, i) { if (!a.why && rows.some(function (b, j) { return i !== j && !two(a, b); })) a.why = 'another row may be the same order'; });
  return rows;
}
/* PURE (v1.4.18): an amount or a signed count of the capture: undefined = nothing is stated, null = no number (never 0). */
function dp2Amount_(v) {
  if (v === null || v === undefined || (typeof v === 'string' && !v.trim())) return undefined;
  var t = typeof v === 'number' ? v : (typeof v === 'string' && /^[+-]?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?$/i.test(v.trim().replace(/,/g, '')) ? Number(v.trim().replace(/,/g, '')) : NaN);
  return isFinite(t) ? t : null;
}
/* v1.4.18: the plan's own page beside its table -> { no: '' = both are of one run, say each of the two times once and show the very same decisions, line by
 * line (the plan writes the page first and the table after it), else why not; at: the IBKR capture that this run has read, in Riyadh time, '' = none; where:
 * [the line of the run, the line of the capture, the heading of the decisions, the filled cells of A:C]; built, line: the first two of them, whole }. copy = the
 * checked table as text (fdcCopy_). */
function dp2PlanSaw_(at, copy) {
  var sh = dp2Sheet_('Today_Action_Plan', false), n = sh ? sh.getLastRow() : 0, built = [], saw = [], head = [], full = 0, vals, r, c, no = function (why) { return { no: why, at: '', where: [], built: '', line: '' }; };
  if (!(n > 0 && n <= 600)) return no('the page Today_Action_Plan is not to be read');
  vals = sh.getRange(1, 1, n, 3).getDisplayValues().map(function (x) { return x.map(dp2Str_); });
  vals.forEach(function (x, i) {
    var b = /^Built (\d{4}-\d\d-\d\d \d\d:\d\d) Riyadh\b/.exec(x[0]), h = /^B\. HOLDINGS \(\d+\)(?: - broker stops from the IBKR capture of (\d{4}-\d\d-\d\d \d\d:\d\d) Riyadh)?$/.exec(x[0]);
    if (x[0].slice(0, 6) === 'Built ') built.push([i, b ? b[1] : '']); if (x[0].slice(0, 12) === 'B. HOLDINGS ') saw.push([i, h ? h[1] || '' : null]);
    if (x.join('|') === 'Symbol|Decision|Do today') head.push(i);
    x.forEach(function (v) { if (v !== '') full++; });
  });
  if (built.length !== 1 || built[0][1] !== at) return no('the page Today_Action_Plan is ' + (built.length === 1 && built[0][1] ? 'that of ' + built[0][1] : 'not to be read'));
  if (head.length !== 1 || saw.length !== 1 || saw[0][1] === null || head[0] + copy.length >= Math.max(n, sh.getMaxRows())) return no('the page Today_Action_Plan is not whole');   // and a line under the decisions, to be watched
  for (r = 0; r <= copy.length; r++) for (c = 0; c < 3; c++) if (((vals[head[0] + r] || ['', '', ''])[c]) !== (r < copy.length ? dp2Str_(copy[r][c]) : '')) return no('the page Today_Action_Plan shows ' + (r < copy.length && r > 0 && copy[r][0] ? 'another decision for ' + copy[r][0] : 'other decisions'));
  return { no: '', at: saw[0][1], where: [built[0][0] + 1, saw[0][0] + 1, head[0] + 1, full], built: vals[built[0][0]][0], line: vals[saw[0][0]][0] };
}
/* PURE (v1.4.18): the same question as a formula, for every cell that rests on the decisions: TRUE = the plan's page is no longer the one of the build. The page is
 * asked by whole columns, to its open end, and by its line numbers (INDIRECT, in a cell too), which no line put in or taken out moves along: one line of the run
 * and one of the capture, each to the letter, one heading, every line of the decisions, an empty line after the last, and as many filled cells as there were. range =
 * the checked table A:C on file 31's check tab, rows = its lines; indirect = for a conditional rule, which cannot name another sheet. */
function dp2PlanGuard_(saw, range, rows, indirect) {
  var w = saw.where, end = w[2] + rows, T = function (x) { return 'INDIRECT("Today_Action_Plan!' + x + '")'; };
  var one = function (text) { return 'SUMPRODUCT(--EXACT(LEFT(' + T('$A:$A') + ',' + text.length + '),"' + text + '"))<>1,'; };   // said once
  var is = function (row, text) { return 'NOT(EXACT(' + T('$A$' + row) + ',' + dp2FinLit_(text) + ')),'; }, col = function (c, text) { return '--EXACT(' + T('$' + c + ':$' + c) + ',"' + text + '")'; };
  return 'IFERROR(OR(' + one('Built ') + one('B. HOLDINGS ') + is(w[0], saw.built) + is(w[1], saw.line) + 'SUMPRODUCT(' + col('A', 'Symbol') + ',' + col('B', 'Decision') + ',' + col('C', 'Do today') + ')<>1,' +
    'SUMPRODUCT(--EXACT(' + T('$A$' + end + ':$C$' + end) + ',""))<>3,3*ROWS(' + T('$A:$A') + ')-SUMPRODUCT(--EXACT(' + T('$A:$C') + ',""))<>' + w[3] +
    ',SUMPRODUCT(--EXACT(TO_TEXT(' + T('$A$' + w[2] + ':$C$' + (end - 1)) + '),' + (indirect ? 'INDIRECT("' + range + '")' : range) + '))<>' + 3 * rows + '),TRUE)';
}
/* v1.4.18: a decision stands only while the table and the plan's page are of one mind, whatever is known of the broker, on every market: else there is none. */
function dp2FinPlan_(fin, copy, range) {
  if (!fin.ok) return fin;
  var saw = dp2PlanSaw_(fin.at, copy);
  if (saw.no) { fin.ok = false; fin.rows = {}; fin.guard = fin.rule = fin.id = ''; fin.why = saw.no; return fin; }
  fin.saw = JSON.stringify(saw); fin.plan = saw.at;
  if (fin.guard) { fin.guard = 'OR(' + fin.guard + ',' + dp2PlanGuard_(saw, range, copy.length, false) + ')'; fin.rule = 'OR(' + fin.rule + ',' + dp2PlanGuard_(saw, range, copy.length, true) + ')'; }
  return fin;
}
/* PURE (v1.4.18): why the capture is no evidence of the broker's side now; '' = it is. The envelope as scripts/ibkr_capture.py parse() asks for it: its
 * schema, a time with its zone that is not ahead of the clock and is that of its file, a balance in USD, a list of positions and a list of orders ([] is
 * one, a missing one is none). The ages as exit_plan.py broker_evidence(): 30 h, and 2.5 h while the US market is open (a holiday counts as open). */
function dp2CaptureWhy_(cap, nowMs) {
  var obj = function (x) { return !!x && typeof x === 'object' && !Array.isArray(x); }, num = dp2Amount_;
  if (!obj(cap) || cap.ok !== true) return 'no capture: ' + (dp2Str_(cap && cap.reason) || 'none was read');
  var j = cap.json, bal = null;
  if (!obj(j) || j.schema !== 'tfb.ibkr-capture/v1') return 'the schema of the capture is not recognised';
  var t = dp2Said_(j.captured_at), m = /^(\d{4})-(\d\d)-(\d\d)T([01]\d|2[0-3]):[0-5]\d:[0-5]\d(\.\d+)?(Z|[+-]([01]\d|2[0-3]):[0-5]\d)$/.exec(t || ''), at = m ? Date.parse(t) : NaN;
  if (isNaN(at) || new Date(Date.UTC(+m[1], +m[2] - 1, +m[3])).getUTCDate() !== +m[3]) return 'the time of the capture cannot be read';
  if (at - nowMs > 300000) return 'the time of the capture is in the future';
  if (cap.createdMs !== null && cap.createdMs !== undefined && !(Math.abs(at - cap.createdMs) <= 600000)) return 'the time of the capture is not that of its file';
  var rows = obj(j.balances) && Array.isArray(j.balances.balances) ? j.balances.balances.filter(obj) : [], ccy = function (b) { return typeof b.currency === 'string' ? b.currency.toUpperCase() : '?'; };
  if (rows.some(function (b) { var cash = num(b.cash_balance); return ccy(b) !== 'USD' && ccy(b) !== 'BASE' && !(cash === undefined || (cash !== null && Math.abs(cash) <= 0.005)); })) return 'the capture holds cash in another currency';
  ['BASE', 'USD'].forEach(function (c) { rows.forEach(function (b) { if (ccy(b) === c) bal = b; }); });
  if (!bal || (typeof num(bal.cash_balance) !== 'number' && typeof num(bal.settled_cash) !== 'number')) return 'the capture has no USD balance';
  if (!obj(j.positions) || !Array.isArray(j.positions.positions)) return 'the capture has no list of positions';
  if (!obj(j.orders) || !Array.isArray(j.orders.orders)) return 'the capture has no list of orders';
  var age = (nowMs - at) / 3600000, ny = Utilities.formatDate(new Date(nowMs), 'America/New_York', 'yyyy-MM-dd HH:mm'), day = new Date(ny.slice(0, 10) + 'T00:00:00Z').getUTCDay();
  if (age > DP2.IBKR_TABS_STALE_H) return 'the capture is ' + dp2Fmt_(age, 0) + ' h old (limit ' + DP2.IBKR_TABS_STALE_H + ' h)';
  return age > 2.5 && day > 0 && day < 6 && ny.slice(11) >= '09:30' && ny.slice(11) <= '16:00' ? 'the capture is ' + dp2Fmt_(age, 1) + ' h old while the US market is open (limit 2.5 h)' : '';
}
/* PURE (v1.4.18): the broker's sales of one position -> dp2BracketFor_ of those that are proven to be its own and to work, and doubt = what is to be
 * verified first: an order of it that proves no working sale; one that may be of it (a name that is not read may be of any holding, as in ibkr_capture.py
 * sale_doubt); stops for more shares than are held (today_action_plan.py sales_there); another number of shares at IBKR than in the ledger. An order that is
 * proven to be of another security, or a purchase, is no doubt. ib.sales = dp2BrokerRows_, ib.held and ib.there = the shares by the security, in the
 * ledger and at IBKR (null = not known). A Tadawul share is not held at IBKR. */
function dp2PosBracket_(ib, sym) {
  var key = dp2SecKey_(sym), us = /^[A-Z][A-Z0-9]{0,4}(-[A-Z])?\.US$/.test(key), home = /\.SR$/i.test(dp2Str_(sym).trim()), own = [], doubt = [], unsure = [];
  var root = function (t) { return dp2Str_(t).trim().toUpperCase().replace(/^.*:\s*/, '').split(/[ .\-\/]/)[0]; };
  (home ? [] : ib.sales).forEach(function (r) {
    var mine = us && r.key === key;
    if (mine && r.side === 'SELL' && (r.over || !r.why)) own.push({ symbol: key, side: 'SELL', type: r.type, qty: r.over ? null : r.qty, price: r.over ? null : r.price, status: r.over ? r.status : r.status.replace(/[\s_-]/g, ''), placed: r.placed, remaining: r.over ? 0 : r.qty, working: !r.over });
    else if (r.over || r.side === 'BUY' || (r.key && !mine && (us || root(r.key) !== root(sym)))) return;
    else { unsure.push(!mine ? (r.named ? undefined : { type: '? names', qty: r.left }) : (r.side === 'SELL' && r.type && r.type !== 'LIMIT' ? { type: r.type, qty: r.qty === null ? r.left : r.qty, price: r.price } : { type: '? proves', qty: r.left })); doubt.push(mine ? 'the order on ' + r.name + ' proves no working sale (' + (r.side ? r.why : 'its row does not say one side') + ')' : 'an order on ' + (r.name || 'an unnamed share') + ' may be of this holding'); }
  });
  var br = dp2BracketFor_(own, key), mine_ = !home ? dp2LedgerOf_(ib.held, key) : null, held = mine_ && !mine_.doubt ? mine_.n : 0, listed = !!ib.there && ib.there.hasOwnProperty(key), there = listed ? ib.there[key] : 0;
  var odd = home ? [] : (ib.odd || []).filter(function (n) { return n ? n !== key && root(n) === root(key) : !(listed && there > 0); });   // a position that is not read cannot prove that there is none, and a line of zero shares beside it neither
  if (odd.length) doubt.push('a position there on ' + (odd[0] || 'an unnamed share') + ' may be of it');
  if (us && held > 0 && ib.there && !(Math.abs(there - held) <= 1e-6)) doubt.push('IBKR lists ' + (there === null ? 'no readable number of' : dp2Fmt_(there)) + ' shares of it, the ledger ' + dp2Fmt_(held));
  if (held > 0 && br.stopQty > held + 1e-6) doubt.push('the stop orders there cover ' + dp2Fmt_(br.stopQty) + ' shares, and ' + dp2Fmt_(held) + ' are held');
  br.doubt = doubt.filter(function (t, i) { return doubt.indexOf(t) === i; }).join('; ');
  unsure.forEach(function (o) { if (o && o.qty === null) o.qty = there > 0 ? there : 1; });   // a size that is not read: as the plan writes it (its doubts())
  br.live = own.filter(function (o) { return o.working; }); br.unsure = unsure; br.closed = !!ib.closed && ib.closed[key] === true; br.there = !home && ib.there && (us || listed || !odd.length) ? there : undefined; br.odd = odd.length ? ['a position there on ' + (odd[0] || 'an unnamed share') + ' may be it already'] : [];
  return br;
}
/* PURE (v1.4.18): why the stop cell asks for no new stop although none stands at the stop of record; '' = it may. The plan says so itself where the
 * price is at or under its stop (today_action_plan.py under_text: such an order is a sale at the market); a whole sale leaves nothing to be stopped. */
function dp2NoStopNow_(r) {
  if (r.decision === 'SELL' && !/\bhalf\b/i.test(dp2Str_(r.todo))) return 'none is asked for beside the sale';
  return /\bnow would fill at once\b/.test(dp2Str_(r.todo)) ? 'the price is at or under it: read the decision' : '';
}
/* PURE (v1.4.18): the sell orders that the plan's words name, one word each ("limit 22.00 for 25"; '?' = a price not read); those in doubt are said another way.
 * dp2SaleWord_ = the same word for an order that this page reads. */
function dp2SaleWords_(text, only) {
  var out = [], m, re = only === '?' ? /\b(stop) order (?:at ([\d,]+(?:\.\d+)?) )?on ([\d,]+) share\(s\) that the capture does not confirm as working \(|\ban order that may sell, on ([\d,]+) share\(s\) that the capture does not confirm as working \(its row (names|proves)/g :
    /\b(stop|limit|order|sale limit at) (\(price not read\)|[\d,]+(?:\.\d+)?) for ([\d,]+) shares/g, num = function (x) { return Number(x.replace(/,/g, '')); };
  while ((m = re.exec(text)) !== null) out.push(m[4] ? '? ' + m[5] + ' for ' + num(m[4]) : (/limit/.test(m[1]) ? 'limit' : m[1]) + ' ' + (!m[2] || /^\(/.test(m[2]) ? '?' : num(m[2]).toFixed(2)) + ' for ' + num(m[3]));
  return only === 'limit' ? out.filter(function (x) { return /^limit/.test(x); }) : out;
}
function dp2SaleWord_(o) { return (o.type.charAt(0) === '?' ? o.type + ' for ' + Math.round(o.qty) : (o.type === 'LIMIT' ? 'limit' : 'stop') + ' ' + (o.price === null ? '?' : o.price.toFixed(2)) + ' for ' + Math.round(o.qty)); }
/* PURE (v1.4.18): whether the orders that the words name are those that are there: as many, and each by its word. rows: undefined = one that names another
 * share, which the plan may have counted or not and which stands for no other. */
function dp2SameSales_(told, rows) {
  var left = told.slice(), must = rows.filter(function (o) { return o !== undefined; });
  return told.length >= must.length && told.length <= rows.length && must.every(function (o) { var w = dp2SaleWord_(o), i = left.indexOf(w); if (i < 0) i = left.indexOf(w.replace(/ [\d.]+ for /, ' ? for ')); if (i >= 0) left.splice(i, 1); return i >= 0; });
}
/* PURE (v1.4.18): a number of shares: a plain number or its plain text, never what dp2Num_ makes of '100x', '5,0', '50%' or '(50)'; else null. */
function dp2Shares_(v) {
  var t = dp2Str_(v).trim(), n = typeof v === 'number' || /^(\d+|\d{1,3}(,\d{3})+)(\.\d+)?$/.test(t) ? Number(t.replace(/,/g, '')) : NaN;
  return n >= 0 && isFinite(n) ? n : null;
}
/* PURE (v1.4.18): the open lots of the ledger as they are written, before anything is made a number of it (dp2Num_ reads 50 out of '50x') -> { held: { the security:
 * its shares, null = no plain number; '' : null = a lot whose security is not to be told }, id: these lots, to be compared at the last look }; null = the table is
 * not to be read: no heading, or one that is needed or the whole of it twice. Only the word Inactive closes a lot, as the ledger itself has it
 * (21_Portfolio_Ledger); Active counts in any case, as exit_plan.py read_lots() takes it; a lot under any other word is there and proves no shares. A symbol is
 * a text: a tick box is none. */
function dp2LedgerOpen_(vals) {
  var name = function (v) { return dp2Str_(v).trim().toLowerCase(); }, heads = [], at = {}, seen = {}, held = {}, id = [], twice = false;
  vals.forEach(function (x, r) { if (name(x[0]) === 'symbol' && name(x[3]) === 'status') heads.push(r); });
  if (heads.length !== 1) return null;
  vals[heads[0]].forEach(function (v, c) { v = name(v); if (seen[v] && /^(symbol|status|shares)$/.test(v)) twice = true; seen[v] = true; });
  at = dp2HeaderMap_(vals[heads[0]]);   // by the very names that dp2ReadLedger_ looks for: both read the same columns, or this one none
  if (twice || at.Symbol !== 0 || at.Status !== 3 || at.Shares === undefined) return null;
  vals.slice(heads[0] + 1).forEach(function (x) {
    var sym = dp2Str_(x[at.Symbol]).trim(), status = name(x[at.Status]), n = x[at.Shares], text = dp2Str_(n).trim(), key = typeof x[at.Symbol] === 'string' ? dp2SecKey_(sym) : '';
    if (status === 'inactive' || (!sym && !status && !text)) return;
    n = status === 'active' ? dp2Shares_(n) : null; held[key] = !key || held[key] === null || n === null ? null : (held[key] || 0) + n;
    id.push([x[at.Symbol], status, text, dp2Str_(x[at['Buy Price']]), dp2DateStr_(x[at['Buy Date']])]);
  });
  return { held: held, id: JSON.stringify(id) };
}
/* PURE (v1.4.18): the whole position that the plan's step for a holding was decided on: its Qty, in a half sale with the shares that remain; null = none is named. */
function dp2PlanShares_(r) {
  var t = dp2Str_(r.todo), rest = /\b(?:rest \(|(?:on|for) the )([\d,]+(?:\.\d+)?) shares(?:\)| that remain)/.exec(t) || /\bkeep the stop on the ([\d,]+(?:\.\d+)?) that remain\b/.exec(t);
  return typeof r.qty !== 'number' ? null : (r.decision === 'HOLD' || !/\bhalf\b/i.test(t) ? r.qty : (rest ? r.qty + Number(rest[1].replace(/,/g, '')) : null));
}
/* PURE (v1.4.18): the position of one security in the open lots -> { n: its shares, null = not to be read; doubt: '' = that is all of it, else why it may be more }.
 * The narrow name (dp2SecKey_) gives a lot to a security; the wider one of file 31 says which other lot may be of it as well (QQA-WS beside QQA-WS.US). What is
 * known is then the least that is held and not the whole position. held = the shares of dp2LedgerOpen_, null = there are none to be read. */
function dp2LedgerOf_(held, key) {
  if (!held) return { n: null, doubt: 'the ledger is not to be read here' };
  var n = held.hasOwnProperty(key) ? held[key] : 0, wide = function (k) { return typeof fdcSecurity_ === 'function' ? fdcSecurity_(k) : k; }, name = wide(key);
  var kin = Object.keys(held).filter(function (k) { return k && k !== key && held[k] !== 0 && name && wide(k) === name; });
  return { n: n, doubt: n === null ? 'the ledger has no readable number of shares of it' : kin.length ? 'the ledger has a lot of ' + kin.join(' and ') + ', which may be of it' : held.hasOwnProperty('') ? 'the ledger has a lot whose security is not to be told' : '' };
}
/* PURE (v1.4.18): why the plan's step was decided on another position than the one of this build's ledger; '' = on the same. It is asked on every market, with a
 * capture or without: what the ledger holds needs no proof from IBKR. Every step of the plan is one for a whole position (all of it, a half, the shares that no
 * stop covers yet) or for a purchase of what is not held, so a lot that may be of it withholds each of them. One stands beside such a lot: what is sold at IBKR
 * today is to be recorded and its orders cancelled, because IBKR itself proves the position of zero and the orders (dp2StepClash_). r = its row, held as in dp2LedgerOf_. */
function dp2LedgerClash_(r, held, key) {
  if (/^(Hold\. )?Verify\b/.test(dp2Str_(r.todo)) && dp2FinalVerifyOnly_(r)) return '';   // it asks for nothing but the check
  var own = dp2LedgerOf_(held, key), whole;
  if (own.n === null) return own.doubt;
  if (r.decision === 'BUY') return own.n > 0 ? 'the ledger holds ' + dp2Fmt_(own.n) + ' shares of it already' : own.doubt;
  if (/^SOLD at IBKR today \(position 0\)/.test(r.order || '')) return own.n > 0 ? '' : 'the plan has it sold at IBKR and still in the ledger, and the ledger holds none';
  if (own.doubt) return own.doubt;   // what is known is the least of it: no total is named
  whole = dp2PlanShares_(r);
  if (whole === null) return 'the plan names no position that this page could compare';
  return Math.abs(whole - own.n) <= 1e-6 ? '' : 'the plan counted on ' + dp2Fmt_(whole) + ' shares, and ' + dp2Fmt_(own.n) + ' are held';
}
/* PURE (v1.4.18): where the plan's step for a holding and what this page itself reads of it do not go together -> { clash: the step rests on other
 * facts and is not to be repeated, whatever else is in doubt; doubt: it may stand, after a check }. The facts are the plan's own record of them: the
 * position of its Qty (what is sold and what remains, in a half sale), its Order status (the stop that it has read at IBKR, or that the position is
 * closed there), and the sell orders that its words name. r = its row, held = the shares of the ledger, br = dp2PosBracket_. */
function dp2StepClash_(r, held, br) {
  var t = dp2Str_(r.todo), hold = r.decision === 'HOLD', order = r.order || '', out = { clash: '', doubt: '' }, say = function (why) { out.clash = why; return out; };
  var num = function (x) { return Number(x.replace(/,/g, '')); }, told, now, there = br.there === null ? 'an unreadable number of' : dp2Fmt_(br.there || 0);
  if (/^(Hold\. )?Verify\b/.test(t) && dp2FinalVerifyOnly_(r)) return out;   // it asks for nothing but the check
  if (/^SOLD at IBKR today \(position 0\)/.test(order)) {   // it stands while the position is closed there, and the orders that it names are those that work
    if (!(br.there === 0 && br.closed)) return say('the plan has it sold at IBKR today, and IBKR ' + (br.there === 0 ? 'does not list it as closed today' : 'lists ' + there + ' shares'));
    if (br.odd.length) return say('the plan has it sold at IBKR today, and ' + br.odd[0]);
    if (dp2SameSales_(dp2SaleWords_(order, ''), br.live) && dp2SameSales_(dp2SaleWords_(order, '?'), br.unsure)) return out;   // each order that it names is proven here: one in doubt stands for none
    return say('the plan has it sold at IBKR today, and the sell orders that this page reads there are others: ' + (br.live.map(dp2SaleWord_).join('; ') || 'none is proven') + (br.unsure.length ? ', with ' + br.unsure.length + ' in doubt' : ''));
  }
  var whole = dp2PlanShares_(r);   // the ledger has been asked before (dp2LedgerClash_)
  if (br.there !== undefined && !(br.there !== null && Math.abs(whole - br.there) <= 1e-6)) return say('the plan counted on ' + dp2Fmt_(whole) + ' shares, and IBKR lists ' + there);
  var m = /^stop ([\d,]+(?:\.\d+)?) working on ([\d,]+) share\(s\)(?!, price not read)/.exec(order);
  var same = m ? br.stop !== null && Math.abs(num(m[1]) - br.stop) <= 0.00501 && Math.abs(num(m[2]) - br.stopQty) <= 0.5 : (/^(NO STOP WORKING at IBKR$|no stop at IBKR )/.test(order) ? !(br.stopQty > 0) : !r.stop && !order);
  if (!same) return say('the plan has read ' + (order ? '"' + order + '"' : 'no stop order') + ' at IBKR, and this page ' + (br.stopQty > 0 ? 'a stop ' + (br.stop === null ? '' : 'at ' + dp2Fmt_(br.stop, 2) + ' ') + 'on ' + dp2Fmt_(br.stopQty) : 'no working stop'));
  told = dp2SaleWords_(t, 'limit'); now = br.live.filter(function (o) { return o.type === 'LIMIT'; });   // a target beside a stop is nothing for a holding; a sale counts it in
  if (!hold && !dp2SameSales_(told, now)) return say('the plan names ' + (told.join('; ') || 'no sale limit') + ' at IBKR, and this page ' + (now.map(dp2SaleWord_).join('; ') || 'none'));
  told = dp2SaleWords_(t, '?');   // the orders in doubt that the words speak of, and those that are there
  if (!dp2SameSales_(told, br.unsure)) return say('the plan speaks of ' + (told.length || 'no') + ' unconfirmed order(s) at IBKR, and this page reads ' + (br.unsure.length ? 'others' : 'none'));
  if (hold && r.stop && !dp2FinalNoStop_(r) && dp2FinalAction_('', r) === null && !br.doubt) {   // the plan asks for nothing
    if (br.stopQty < held - 1e-6) out.doubt = 'the stops there cover ' + dp2Fmt_(br.stopQty) + ' of the ' + dp2Fmt_(held) + ' shares, and the plan asks for none';
    else if (br.stop !== null && br.stop < r.stop * 0.99) out.doubt = 'the stop there is ' + dp2Fmt_(br.stop, 2) + ', more than 1% under the ' + dp2Fmt_(r.stop, 2) + ' of the plan, and the plan asks for no change';
  }
  return out;
}
/* PURE (v1.4.18): the same for a purchase. Its words and its size stand while the plan calls it not placed and nothing of it is there, or while the orders
 * that the plan calls working are there, for as many shares, at that price, beside the very sales that its words count on: its stop, for as many
 * shares as are bought; the orders in doubt; and, where it asks to cut the order, no more shares sold than stay bought. */
function dp2BuyClash_(r, k, ib, br) {
  var t = dp2Str_(r.todo), order = r.order || '', out = { clash: '', doubt: '' }, key = dp2SecKey_(k), live = ib.sales.filter(function (o) { return !o.over; }), name = function (o) { return 'an order on ' + (o.name || 'an unnamed share'); };
  var mine = live.filter(function (o) { return (o.key || o.name) === key; }), odd = live.filter(function (o) { return !o.key && o.name !== key; }), num = function (x) { return Number(x.replace(/,/g, '')); }, near = function (a, b) { return Math.abs(a - b) <= 0.5; };
  var w = /^(?:WORKING|(\d+) WORKING orders) at IBKR: ([\d,]+) share\(s\) at ([\d,]+(?:\.\d+)?)(?: \(the plan sized [\d,]+\)| - reduce it to the plan's ([\d,]+)| - duplicate, keep ([\d,]+))?$/.exec(order), qty = 0, most, m, said;
  var buys = mine.filter(function (o) { return o.side === 'BUY' && !o.why && o.type === 'LIMIT'; }), sum = function (limit) { return br.live.reduce(function (n, o) { return n + ((o.type === 'LIMIT') === limit ? o.qty : 0); }, 0); };
  buys.forEach(function (o) { qty += o.qty; });
  if (order !== 'NOT PLACED' && !w) out.clash = order ? 'the plan says of its order: ' + order : 'the plan does not say whether its order is placed';
  else if (br.there) out.clash = 'IBKR lists ' + dp2Fmt_(br.there) + ' shares of it already';
  else if (!w) { if (mine.length) out.clash = name(mine[0]) + (mine[0].side === 'SELL' ? ' may sell it' : ' may already buy it'); }
  else if (!near(qty, num(w[2])) || (w[1] && buys.length !== Number(w[1])) || !buys.every(function (o) { return Math.abs(o.price - num(w[3])) <= 0.00501; }) || mine.some(function (o) { return o.side !== 'SELL' && buys.indexOf(o) < 0; })) out.clash = 'the plan has read "' + order + '", and this page ' + (buys.length ? buys.map(function (o) { return dp2Fmt_(o.qty) + ' at ' + dp2Fmt_(o.price, 2); }).join(' and ') : 'no such purchase');
  else {
    most = Math.max(sum(true), sum(false)); said = '';
    if ((m = /\b(?:stop at|stop attached at IBKR is) ([\d,]+(?:\.\d+)?)(?: is attached at IBKR|, below)/.exec(t))) said = near(br.stopQty, qty) && br.stop !== null && Math.abs(br.stop - num(m[1])) <= 0.00501 ? '' : 'its stop';
    else if ((m = /\bstop attached at IBKR covers ([\d,]+) of\b/.exec(t) || /\bThe stop orders at IBKR cover ([\d,]+) shares, and\b/.exec(t))) said = near(br.stopQty, num(m[1])) ? '' : 'its stops';
    else if (/\bstop\b/i.test(t)) said = /\b(After it fills, place the stop at|Before a stop is placed on it, check at IBKR)\b/.test(t) && !(br.stopQty > 0) ? '' : 'its stop';
    if (!said && !dp2SameSales_(dp2SaleWords_(t, '?'), br.unsure)) said = 'the orders in doubt';
    if (!said && (m = /\bIBKR lists sales of ([\d,]+) of the shares being bought\b/.exec(t)) && !near(most, num(m[1]))) said = 'the sales of what is being bought';
    if (!said && (w[4] || w[5]) && most > num(w[4] || w[5]) + 1e-6) said = 'the sales of what would stay bought';
    if (said) out.clash = 'the plan\'s words on ' + said + ' are not what IBKR lists: ' + (br.live.map(dp2SaleWord_).join('; ') || 'no sale') + (br.unsure.length ? ', with ' + br.unsure.length + ' in doubt' : '');
  }
  out.doubt = odd.map(function (o) { return name(o) + (o.side === 'SELL' ? ' may sell it' : ' may already buy it'); }).concat(br.there === null ? ['IBKR lists an unreadable number of shares of it already'] : [], br.odd || []).filter(function (t, n, all) { return all.indexOf(t) === n; }).join('; ');
  return out;
}
/* v1.4.18: the decisions of a build beside the broker's side, which only a capture proves while they are on (never the _IBKR_* tabs): where it is not
 * known, or an order may already sell or buy the security, the plan's words for it start with the verification - on every surface, since each of
 * them shows these words; a holding that the plan leaves alone then has a line of its own. A step that was decided on another capture than the one that this
 * page reads, or on other shares or stops, is not repeated at all: its size, its price and its words are the plan's to give again. */
function dp2FinBroker_(fin, ib, led) {
  if (!fin || !fin.on) return fin;
  var bad = dp2CaptureWhy_(ib.cap, Date.now()), key, mine = '', other = '';
  ib.ordersKnown = !bad; ib.unknownWhy = bad; ib.sales = bad ? [] : dp2BrokerRows_(ib.cap.json.orders.orders); ib.there = bad ? null : {}; ib.odd = []; ib.held = led && led.open ? led.open.held : null; ib.closed = {};
  fin.book = dp2BookId_(ib.cap, bad); fin.lots = led && led.open ? led.open.id : '';
  if (!bad) ib.cap.json.positions.positions.forEach(function (p) {
    var name = p && typeof p.contract_description === 'string' ? p.contract_description.trim() : '', n = dp2Amount_(p ? p.position : null); key = dp2BrokerShare_(name) || (/^[A-Z0-9]+(?:[ .\-\/][A-Z0-9]+)*$/i.test(name) ? name.toUpperCase() : '');   // proven, else by its very letters
    if (key && key !== dp2BrokerShare_(name) && n !== 0 && n !== undefined) ib.odd.push(key);
    if (key) ib.there[key] = typeof n === 'number' && ib.there[key] !== null ? (ib.there[key] || 0) + n : null;
    else if (n !== 0 && n !== undefined) ib.odd.push('');
    if (key && n === 0 && Math.abs(dp2Amount_(p.daily_pnl) || 0) > 0.005) ib.closed[key] = true;   // 0 shares and a P&L for the day: sold today (ibkr_capture.py closed_today)
  });
  if (!bad && fin.ok) {
    mine = Utilities.formatDate(new Date(Date.parse(ib.cap.json.captured_at.trim())), DP2.TZ, 'yyyy-MM-dd HH:mm');
    if (fin.plan !== mine) other = 'this page reads the IBKR capture of ' + mine + ', the plan ' + (fin.plan ? 'that of ' + fin.plan : 'names none');
  }
  for (var k in fin.rows) if (fin.rows.hasOwnProperty(k)) {
    var r = fin.rows[k], why = '', c = {}, home = /\.SR$/i.test(k), step = { clash: '', doubt: '' }, mineOf = dp2SecKey_(k), moved, br;
    if (r.decision !== 'BUY' && r.decision !== 'SELL' && r.decision !== 'HOLD') continue;
    moved = dp2LedgerClash_(r, ib.held, mineOf);
    if (!home) {   // a Tadawul security is not at IBKR
      br = dp2PosBracket_(ib, k); why = r.decision === 'BUY' ? '' : br.doubt;
      if (!bad) step = r.decision === 'BUY' ? dp2BuyClash_(r, k, ib, br) : dp2StepClash_(r, ib.held ? ib.held[mineOf] : null, br);
      else if (/^SOLD at IBKR today/.test(r.order || '')) step.clash = 'the plan has it sold at IBKR today, and nothing here proves that it still is';
      if (step.doubt) why += (why ? '; ' : '') + step.doubt;
      if (bad) why = 'its orders are not known here: ' + bad;
    }
    var gone = (home ? '' : other) || moved || step.clash;
    if (!gone && (!why || (/^(Hold\. )?Verify\b/.test(r.todo) && dp2FinalVerifyOnly_(r)))) continue;   // the plan's own words start with it
    for (var f in r) if (r.hasOwnProperty(f)) c[f] = r[f];
    if (gone) { c.qty = null; c.cost = null; c.limit = ''; }
    c.todo = (home ? DP2_FIN_VERIFY_HOME : DP2_FIN_VERIFY) + ' (' + [gone, why].filter(function (x) { return !!x; }).join('; ') + '). ' + (gone ? 'The plan\'s step rests on other facts and is not repeated here: see Today_Action_Plan after its next run.' : 'Then: ' + r.todo); fin.rows[k] = c;
  }
  return fin;
}
/* PURE (v1.4.18): the name of the broker's side as a build or a last look has it: the whole capture, or why there is none. */
function dp2BookId_(cap, bad) { return bad ? 'none: ' + bad.replace(/[\d.]+ h old/, 'h old') : dp2Str_(cap.name) + ' ' + JSON.stringify(cap.json); }
function dp2BracketFor_(orders, symbolKey) {
  var tp = null, stop = null, lastTp = null, lastStop = null, statuses = [], placed = '', active = 0, replaced = 0, stopQty = 0, tpQty = 0, stops = [];
  for (var i = 0; i < orders.length; i++) {
    var o = orders[i];
    if (o.symbol !== symbolKey || o.side.toUpperCase() !== 'SELL') continue;
    statuses.push(o.status);
    var isTp = (o.type === 'LIMIT' || o.type === 'LMT'), isStop = (o.type === 'STOP' || o.type === 'STP' || o.type === 'STOP_LIMIT' || o.type === 'STP LMT');
    if (isTp) lastTp = o.price;
    if (isStop) lastStop = o.price;
    if (/REPLACED/.test(dp2Str_(o.status).toUpperCase())) replaced++;
    if (!dp2OrderActive_(o.status) && !(o.working === true && /REPLACED/.test(o.status) && typeof o.remaining === 'number' && o.remaining > 0)) continue;   // v1.2.29 (D4)
    active++;
    if (isTp) { tp = o.price; tpQty += (o.qty || 0); }
    if (isStop) { stopQty += (o.qty || 0); stops.push({ price: o.price, qty: o.qty || 0 }); if (stop === null || (o.price !== null && o.price < stop)) stop = o.price; }   // v1.2.11/13: quantities per level; `stop` = the LOWEST active level (weakest protection)
    placed = o.placed || placed;
  }
  var state;
  if (statuses.length === 0) state = 'none';
  else if (tp !== null && stop !== null) state = 'working';
  else if (tp !== null || stop !== null) state = 'partial';
  else if (replaced > 0) state = 'replaced';
  else state = 'inactive';
  return { tp: tp, stop: stop, lastTp: lastTp, lastStop: lastStop, state: state, placed: placed, n: statuses.length, active: active, statuses: statuses, stopQty: stopQty, tpQty: tpQty, stops: stops };
}

/* ========================================================= dynamic exits (v1.1.0): price history */
function dp2YahooKey_(symbol) { return dp2Str_(symbol).trim().toUpperCase().replace(/\.US$/, ''); }
function dp2IsUs_(symbol) { var s = dp2Str_(symbol).trim().toUpperCase(); return /\.US$/.test(s) || !/\./.test(s); }
function dp2GfKey_(symbol) {
  var s = dp2Str_(symbol).trim().toUpperCase();
  var m = /^(.+)\.([A-Z]{1,3})$/.exec(s);
  if (!m) return s;
  if (m[2] === 'US') return m[1];
  var ex = DP2_GF_EXCH_[m[2]];
  return ex ? ex + ':' + m[1] : m[1];
}
function dp2SparkFormula_(symbol) {
  return '=IFERROR(SPARKLINE(GOOGLEFINANCE("' + dp2GfKey_(symbol) + '","price",TODAY()-91,TODAY(),"DAILY"),{"charttype","line";"color","' + DP2C.blue + '";"linewidth",1.5}),"n/a")';
}
function dp2DateStr_(v) {
  if (v === null || v === undefined || v === '') return '';
  if (v instanceof Date) return isNaN(v.getTime()) ? '' : Utilities.formatDate(v, DP2.TZ, 'yyyy-MM-dd');
  var s = dp2Str_(v).trim();
  var m = /^(\d{4}-\d{2}-\d{2})/.exec(s);
  if (m) return m[1];
  var d = new Date(s);
  return isNaN(d.getTime()) ? '' : Utilities.formatDate(d, DP2.TZ, 'yyyy-MM-dd');
}
function dp2DedupeBars_(bars) {
  var out = [], seen = {};
  for (var i = bars.length - 1; i >= 0; i--) { if (seen[bars[i].date]) continue; seen[bars[i].date] = true; out.unshift(bars[i]); }
  return out;
}
function dp2Prop_(name) { try { return PropertiesService.getScriptProperties().getProperty(name) || ''; } catch (e) { return ''; } }
/* Optional TFB-native route: DP2_HISTORY_URL template → JSON {bars:[{date,o,h,l,c}], last} or [[date,o,h,l,c],…] */
function dp2FetchBackend_(symbol, range) {
  var tpl = dp2Prop_(DP2X.PROP_HISTORY_URL);
  if (!tpl) return null;
  var url = tpl.replace('{symbol}', encodeURIComponent(symbol)).replace('{range}', encodeURIComponent(range || DP2X.RANGE));
  var opts = { muteHttpExceptions: true, followRedirects: true, headers: {} };
  var key = dp2Prop_(DP2X.PROP_HISTORY_KEY); if (key) opts.headers['X-API-Key'] = key;
  var resp = UrlFetchApp.fetch(url, opts);
  if (resp.getResponseCode() !== 200) throw new Error('backend HTTP ' + resp.getResponseCode());
  var j = JSON.parse(resp.getContentText());
  var arr = j && j.bars ? j.bars : j;
  var bars = [];
  for (var i = 0; i < (arr || []).length; i++) {
    var b = arr[i];
    var row = Array.isArray(b) ? { date: dp2DateStr_(b[0]), o: dp2Num_(b[1]), h: dp2Num_(b[2]), l: dp2Num_(b[3]), c: dp2Num_(b[4]) }
                               : { date: dp2DateStr_(b.date), o: dp2Num_(b.o !== undefined ? b.o : b.open), h: dp2Num_(b.h !== undefined ? b.h : b.high), l: dp2Num_(b.l !== undefined ? b.l : b.low), c: dp2Num_(b.c !== undefined ? b.c : b.close) };
    if (!row.date || row.c === null || row.h === null || row.l === null) continue;
    if (row.o === null) row.o = row.c;
    bars.push(row);
  }
  if (!bars.length) throw new Error('backend: no bars');
  return { bars: bars, last: j && j.last !== undefined ? dp2Num_(j.last) : null, ccy: (j && j.currency) || '', marketState: '', source: 'backend' };
}
/* v1.2.11: fetch range / bars-to-keep from the oldest entry date the caller needs (plus the ATR warm-up). */
function dp2RangeFor_(sinceDate) {
  var d = dp2DateStr_(sinceDate);
  if (!d) return { range: DP2X.RANGE, keep: DP2X.KEEP_BARS, days: null };
  var days = Math.round((Date.now() - new Date(d + 'T00:00:00Z').getTime()) / 86400000) + Math.round(DP2X.ATR_WARMUP_BARS * 1.5);
  if (days <= 150) return { range: '6mo', keep: DP2X.KEEP_BARS, days: days };
  if (days <= 330) return { range: '1y', keep: 270, days: days };
  if (days <= 700) return { range: '2y', keep: 530, days: days };
  return { range: '5y', keep: DP2X.KEEP_BARS_MAX, days: days };
}
function dp2FetchYahoo_(key, range) {
  var url = 'https://query1.finance.yahoo.com/v8/finance/chart/' + encodeURIComponent(key) + '?interval=1d&range=' + (range || DP2X.RANGE) + '&includePrePost=false';
  if (dp2ExitSanityOn_()) url += '&events=div';   // v1.2.33 [EXIT-SANITY]: the chart's own dividend events (gate on only)
  var resp = UrlFetchApp.fetch(url, { muteHttpExceptions: true, followRedirects: true, headers: { 'User-Agent': 'Mozilla/5.0 (compatible; TFB-DecisionPages/' + DP2_VERSION + ')', 'Accept': 'application/json' } });
  var code = resp.getResponseCode();
  if (code !== 200) throw new Error('yahoo HTTP ' + code);
  var j = JSON.parse(resp.getContentText());
  var r = j && j.chart && j.chart.result && j.chart.result[0];
  if (!r || !r.timestamp) throw new Error('yahoo: ' + ((j && j.chart && j.chart.error && j.chart.error.description) || 'no result'));
  var q = (r.indicators && r.indicators.quote && r.indicators.quote[0]) || {};
  var tz = (r.meta && r.meta.exchangeTimezoneName) || 'America/New_York';
  var bars = [];
  for (var i = 0; i < r.timestamp.length; i++) {
    var c = q.close ? q.close[i] : null, h = q.high ? q.high[i] : null, l = q.low ? q.low[i] : null, o = q.open ? q.open[i] : null;
    if (c === null || c === undefined || h === null || h === undefined || l === null || l === undefined) continue;
    bars.push({ date: Utilities.formatDate(new Date(r.timestamp[i] * 1000), tz, 'yyyy-MM-dd'), o: (o === null || o === undefined) ? c : o, h: h, l: l, c: c });
  }
  if (!bars.length) throw new Error('yahoo: empty series');
  var outY = { bars: bars, last: r.meta ? dp2Num_(r.meta.regularMarketPrice) : null, ccy: (r.meta && r.meta.currency) || '', marketState: (r.meta && r.meta.marketState) || '', source: 'yahoo' };
  if (dp2ExitSanityOn_()) outY.divs = dp2YahooDivs_(r, tz);   // v1.2.33 [EXIT-SANITY] (gate on only)
  return outY;
}
function dp2FetchStooq_(key, keep) {
  var url = 'https://stooq.com/q/d/l/?s=' + encodeURIComponent(key.toLowerCase() + '.us') + '&i=d';
  var resp = UrlFetchApp.fetch(url, { muteHttpExceptions: true, followRedirects: true });
  if (resp.getResponseCode() !== 200) throw new Error('stooq HTTP ' + resp.getResponseCode());
  var lines = resp.getContentText().split(/\r?\n/);
  if (!/^Date,Open,High,Low,Close/.test(lines[0] || '')) throw new Error('stooq: ' + (lines[0] || 'empty').slice(0, 60));
  var bars = [];
  for (var i = 1; i < lines.length; i++) {
    var p = lines[i].split(',');
    if (p.length < 5) continue;
    var o = parseFloat(p[1]), h = parseFloat(p[2]), l = parseFloat(p[3]), c = parseFloat(p[4]);
    if (isNaN(c) || isNaN(h) || isNaN(l)) continue;
    bars.push({ date: p[0], o: isNaN(o) ? c : o, h: h, l: l, c: c });
  }
  if (!bars.length) throw new Error('stooq: empty series');
  bars = bars.slice(-(keep || DP2X.KEEP_BARS));
  return { bars: bars, last: bars[bars.length - 1].c, ccy: 'USD', marketState: '', source: 'stooq' };
}
function dp2BarsCacheRead_() {
  var sh = dp2Sheet_(DP2X.SHEET_BARS, false);
  var out = {};
  if (!sh || sh.getLastRow() < 2) return out;
  var tz = dp2Ss_().getSpreadsheetTimeZone() || DP2.TZ;
  var vals = sh.getRange(2, 1, sh.getLastRow() - 1, 9).getValues();
  for (var i = 0; i < vals.length; i++) {
    var sym = dp2Str_(vals[i][0]).trim(); if (!sym) continue;
    var e = out[sym] || (out[sym] = { bars: [], source: '', fetched: '', key: '' });
    e.key = dp2Str_(vals[i][1]); e.source = dp2Str_(vals[i][7]); e.fetched = dp2Str_(vals[i][8]);
    var d = vals[i][2];
    var c = dp2Num_(vals[i][6]), h = dp2Num_(vals[i][4]), l = dp2Num_(vals[i][5]);
    if (c === null || h === null || l === null) continue;
    e.bars.push({ date: (d instanceof Date) ? Utilities.formatDate(d, tz, 'yyyy-MM-dd') : dp2Str_(d), o: dp2Num_(vals[i][3]) !== null ? dp2Num_(vals[i][3]) : c, h: h, l: l, c: c });
  }
  for (var s in out) if (out.hasOwnProperty(s)) out[s].bars = dp2DedupeBars_(out[s].bars.sort(function (a, b) { return a.date < b.date ? -1 : (a.date > b.date ? 1 : 0); }));
  return out;
}
function dp2BarsCacheWrite_(map) {
  var lkT0 = new Date().getTime();
  var lock = dp2Lock_(10000);   // v1.2.9: never two writers on the cache sheet
  if (new Date().getTime() - lkT0 >= 5000) dp2StepLog_('bars cache lock waited ' + Math.round((new Date().getTime() - lkT0) / 1000) + 's' + (lock ? '' : ', not written'));   // v1.4.11
  if (!lock) return false;
  try { return dp2BarsCacheWriteLocked_(map); } finally { dp2Unlock_(lock); }
}
function dp2BarsCacheWriteLocked_(map) {
  var sh = dp2Sheet_(DP2X.SHEET_BARS, true);
  var rows = [];
  var syms = Object.keys(map).sort();
  for (var i = 0; i < syms.length; i++) {
    var e = map[syms[i]]; if (!e || !e.bars || !e.bars.length) continue;
    var bars = e.bars.slice(-Math.min(DP2X.KEEP_BARS_MAX, Math.max(DP2X.KEEP_BARS, e.keep || 0)));
    for (var j = 0; j < bars.length; j++) rows.push([syms[i], e.key || '', bars[j].date, bars[j].o, bars[j].h, bars[j].l, bars[j].c, e.source || '', e.fetched || '']);
  }
  sh.clear();
  var hdr = ['Symbol', 'Key', 'Date', 'Open', 'High', 'Low', 'Close', 'Source', 'Fetched (Riyadh)'];
  if (sh.getMaxRows() < rows.length + 2) sh.insertRowsAfter(sh.getMaxRows(), rows.length + 2 - sh.getMaxRows());
  sh.getRange(1, 1, 1, hdr.length).setValues([hdr]).setFontWeight('bold').setBackground(DP2C.headerBg);
  if (rows.length) {
    sh.getRange(2, 3, rows.length, 1).setNumberFormat('@');
    sh.getRange(2, 9, rows.length, 1).setNumberFormat('@');
    sh.getRange(2, 1, rows.length, hdr.length).setValues(rows);
  }
  sh.setFrozenRows(1);
  try { sh.hideSheet(); } catch (e) {}
  return rows.length;
}
/* Loads daily bars for a list of TFB symbols: backend route (if configured) → Yahoo → Stooq (US) → cached rows (stale). */
function dp2LoadBars_(symbols, sinceDate) {
  var cache = null, out = {}, changed = false;
  var lbT0 = new Date().getTime(), nFetched = 0, nCached = 0;   // v1.4.11 [STEP-LOG]
  var rg = dp2RangeFor_(sinceDate);   // v1.2.11: the history must reach the oldest entry the caller replays
  for (var i = 0; i < symbols.length; i++) {
    var sym = dp2Str_(symbols[i]).trim();
    if (!sym || out[sym]) continue;
    if (DP2X_MEMO_[sym] && (DP2X_MEMO_[sym].keep || DP2X.KEEP_BARS) >= rg.keep) { out[sym] = DP2X_MEMO_[sym]; continue; }
    var key = dp2YahooKey_(sym), res = null, err = [], fT0 = new Date().getTime();
    // v1.2.23: each provider call is skipped once the run's download budget is spent → the cached bars below
    var over = function () { return DP2X.FETCH_BUDGET_MS > 0 && dp2RunElapsed_() > DP2X.FETCH_BUDGET_MS; };
    if (over()) err.push('download time budget used (' + Math.round(DP2X.FETCH_BUDGET_MS / 1000) + ' s) — cached bars');
    else { try { res = dp2FetchBackend_(sym, rg.range); } catch (e0) { err.push(String(e0 && e0.message || e0)); } }
    if (!res && !over()) { try { res = dp2FetchYahoo_(key, rg.range); } catch (e1) { err.push(String(e1 && e1.message || e1)); } }
    if (!res && !over() && dp2IsUs_(sym)) { try { res = dp2FetchStooq_(key, rg.keep); } catch (e2) { err.push(String(e2 && e2.message || e2)); } }
    if (res && res.bars && res.bars.length) {
      res.bars = dp2DedupeBars_(res.bars).slice(-rg.keep);
      res.key = key; res.fetched = dp2Today_(); res.stale = false; res.error = ''; res.range = rg.range; res.keep = rg.keep;
      changed = true;
    } else {
      if (cache === null) cache = dp2BarsCacheRead_();
      var c = cache[sym];
      res = (c && c.bars.length) ? { bars: c.bars, last: c.bars[c.bars.length - 1].c, ccy: dp2DivLogOn_() ? dp2CachedCcy_(sym) : '', marketState: '', source: (c.source || 'cache') + ' (cached)', key: c.key, fetched: c.fetched, stale: true, error: err.join(' · ') }
                                 : { bars: [], last: null, ccy: '', marketState: '', source: '', key: key, fetched: '', stale: true, error: err.join(' · ') || 'no data' };
    }
    if (res.stale) nCached++; else nFetched++;   // v1.4.11 [STEP-LOG]
    if (new Date().getTime() - fT0 >= 20000) dp2StepLog_('bars: name ' + (i + 1) + ' of ' + symbols.length + ' took ' + Math.round((new Date().getTime() - fT0) / 1000) + 's');
    DP2X_MEMO_[sym] = res;
    out[sym] = res;
    if (i < symbols.length - 1 && DP2X.FETCH_SLEEP_MS && !over()) Utilities.sleep(DP2X.FETCH_SLEEP_MS);
  }
  if (changed) {
    if (cache === null) cache = dp2BarsCacheRead_();
    if (dp2RpOn_()) dp2RpKeepLengths_(cache);   // v1.2.34 (gate on only): no cached entry is cut below the bars it holds
    for (var s in out) if (out.hasOwnProperty(s) && !out[s].stale) cache[s] = dp2RpOn_() ? dp2RpKeepOlder_(cache[s], out[s]) : out[s];   // v1.2.34 (gate on only)
    try { dp2BarsCacheWrite_(cache); } catch (e3) {}
  }
  if (nFetched + nCached) dp2StepLog_('bars: ' + (nFetched + nCached) + ' names, ' + nFetched + ' fetched, ' + nCached + ' cached, ' + Math.round((new Date().getTime() - lbT0) / 1000) + 's');   // v1.4.11
  return out;
}

/* ========================================================= dynamic exits (v1.1.0): the rule */
function dp2Atr_(bars, n) {
  var out = new Array(bars.length), tr = new Array(bars.length);
  for (var i = 0; i < bars.length; i++) {
    var b = bars[i];
    if (i === 0) tr[i] = b.h - b.l;
    else { var pc = bars[i - 1].c; tr[i] = Math.max(b.h - b.l, Math.abs(b.h - pc), Math.abs(b.l - pc)); }
    out[i] = null;
  }
  if (bars.length < n) return out;
  var s = 0; for (i = 0; i < n; i++) s += tr[i]; s = s / n; out[n - 1] = s;
  for (i = n; i < bars.length; i++) { s = (s * (n - 1) + tr[i]) / n; out[i] = s; }
  return out;
}
function dp2Sma_(bars, i, n) { if (i + 1 < n) return null; var s = 0; for (var k = i - n + 1; k <= i; k++) s += bars[k].c; return s / n; }
/* Replays the rule from the entry bar to the last bar. entryDate 'yyyy-MM-dd' (or '' → last bar). lastOverride = live price if known. */
function dp2ExitCompute_(bars, entry, entryDate, lastOverride, rule) {
  if (!bars || bars.length < DP2X.ATR_N + 1 || !entry) return null;
  // v1.2.11 (review finding): the replay is only valid when the history reaches the entry — a series that starts
  // after the entry would rebuild the trade from the wrong bar (highs, episodes and the entry ATR all lost).
  if (entryDate && bars[0].date > entryDate) return null;
  var atr = dp2Atr_(bars, DP2X.ATR_N);
  var e = -1, i;
  if (entryDate) { for (i = 0; i < bars.length; i++) { if (bars[i].date >= entryDate) { e = i; break; } } }
  if (e < 0) e = bars.length - 1;
  var a0 = atr[e], atrApprox = false;
  if (a0 === null) { atrApprox = true; for (i = 0; i < atr.length; i++) { if (atr[i] !== null) { a0 = atr[i]; break; } } }
  if (a0 === null || !(a0 > 0)) return null;
  if (rule === 'fixed') return dp2ExitFixed_(bars, entry, e, a0, atr, atrApprox, lastOverride);   // v1.2.35 [STOP-RULE]
  var s0 = entry - DP2X.ATR_MULT_STOP * a0, R = entry - s0;
  var stop = s0, hi = bars[e].c, a = a0, gainR = 0, trailMult = DP2X.ATR_MULT_STOP, beLocked = false, mom = false, sma = null;
  var firstHit = null, firstMom = null, hits = [], moms = [], prevHit = false, prevMom = false;
  for (i = e; i < bars.length; i++) {
    a = atr[i] !== null ? atr[i] : a0;
    // v1.2.7: every trigger EPISODE is recorded (a bar where the condition holds after a bar where it did not), so an
    // exit that re-arms after an acknowledged one can latch again; firstHit / firstMom stay the first episodes.
    var hitNow = (i > e && bars[i].l <= stop);
    if (hitNow && !prevHit) hits.push({ date: bars[i].date, stop: stop });
    prevHit = hitNow;
    if (bars[i].c > hi) hi = bars[i].c;
    gainR = R > 0 ? (hi - entry) / R : 0;
    trailMult = gainR >= DP2X.TIGHTEN_R ? DP2X.TRAIL_MULT_TIGHT : DP2X.ATR_MULT_STOP;
    stop = Math.max(stop, s0, hi - trailMult * a);
    beLocked = gainR >= DP2X.PROFIT_LOCK_R;
    if (beLocked) stop = Math.max(stop, entry + DP2X.BREAKEVEN_ATR * a);
    sma = dp2Sma_(bars, i, DP2X.MOMENTUM_SMA);
    mom = bars[i].c > entry && sma !== null && bars[i].c < sma && (hi - bars[i].c) >= DP2X.MOM_GIVEBACK_ATR * a && gainR >= DP2X.MOM_MIN_R;
    if (mom && !prevMom) moms.push({ date: bars[i].date, price: bars[i].c });
    prevMom = mom;
  }
  firstHit = hits.length ? hits[0] : null; firstMom = moms.length ? moms[0] : null;
  var hitNow = prevHit, momNow = prevMom;   // v1.2.15: is the last bar inside the latest episode?
  var lastBar = bars[bars.length - 1];
  var last = (lastOverride !== null && lastOverride !== undefined && lastOverride > 0) ? lastOverride : lastBar.c;
  return { entry: entry, entryBar: bars[e].date, atrEntry: a0, s0: s0, R: R, hi: hi, gainR: gainR, atr: a, sma: sma, stop: stop, trailMult: trailMult,
           beLocked: beLocked, momentum: mom, last: last, lastDate: lastBar.date, barsSinceEntry: bars.length - e, firstHit: firstHit, firstMom: firstMom,
           hits: hits, moms: moms, hitNow: hitNow, momNow: momNow, atrApprox: atrApprox, barsBeforeEntry: e, lastR: R > 0 ? (last - entry) / R : null };
}
/* Signal for a held lot. x = dp2ExitCompute_ result (or null), br = { tp, stop } working broker levels (null when none), fallbackLast.
 * alert = immediate e-mail (SELL NOW); advisory = at most one e-mail per cooldown (stop near / raise / missing broker stop). */
function dp2ExitSignal_(x, br, fallbackLast, ackDate) {
  var out = { code: 'HOLD', kind: 'navy', text: 'HOLD — trailing', alert: false, advisory: false, dist: null, last: x ? x.last : fallbackLast, latched: null, latchedAck: false };
  if (!x) { out.code = 'ENGINE_NA'; out.kind = 'grey'; out.text = 'HOLD — exit engine n/a'; return out; }
  if (x.rule === 'fixed') out.text = 'HOLD - fixed stop ' + dp2Fmt_(x.stop, 2) + ', ' + dp2StopTimeTxt_(x);   // v1.2.35
  var last = x.last;
  out.dist = last ? (last / x.stop - 1) * 100 : null;
  var tpDist = (br && br.tp && last) ? (br.tp / last - 1) * 100 : null;
  if (last !== null && last <= x.stop) { out.code = 'STOP_HIT'; out.kind = 'red'; out.text = 'SELL NOW — stop ' + dp2Fmt_(x.stop, 2) + ' hit'; out.alert = true; }
  else if (x.momentum) { out.code = 'SELL_NOW'; out.kind = 'red'; out.text = 'SELL NOW — protect profit'; out.alert = true; }
  else if (out.dist !== null && out.dist <= DP2X.NEAR_STOP_PCT) { out.code = 'STOP_NEAR'; out.kind = 'amber'; out.text = 'STOP NEAR — ' + dp2PctPlain_(out.dist, 1) + ' above ' + dp2Fmt_(x.stop, 2); out.advisory = true; }
  // v1.2.4 (review finding): a missing or low broker stop outranks the take-profit watch — an unprotected lot near its
  // target is still unprotected; the TP proximity is carried alongside (out.tpWatch, text suffix).
  // v1.2.11 (review finding): an active stop that covers only part of the lot is not full protection
  else if (br && br.stop && br.shares && br.stopQty !== undefined && br.stopQty !== null && br.stopQty > 0 && br.stopQty < br.shares - 1e-9) { out.code = 'STOP_PARTIAL'; out.kind = 'amber'; out.advisory = true; out.uncovered = br.shares - br.stopQty; out.text = 'STOP COVERS ' + dp2Fmt_(br.stopQty) + ' of ' + dp2Fmt_(br.shares) + ' sh at ' + dp2Fmt_(br.stop, 2) + ' — place a stop for ' + dp2Fmt_(out.uncovered) + ' sh at ' + dp2Fmt_(x.stop, 2) + (x.stop >= br.stop * (1 + DP2X.RAISE_MIN_PCT / 100) ? ' · raise the existing one to ' + dp2Fmt_(x.stop, 2) : ''); }
  else if (br && br.stop && x.stop >= br.stop * (1 + DP2X.RAISE_MIN_PCT / 100)) {
    out.code = 'RAISE_STOP'; out.kind = 'amber'; out.advisory = true;
    // v1.2.13: with several active stop levels the raise applies to the shares resting below the rule
    var lowQty = 0, lvls = 0; if (br.stops && br.stops.length > 1) { for (var si = 0; si < br.stops.length; si++) { lvls++; if (br.stops[si].price !== null && x.stop >= br.stops[si].price * (1 + DP2X.RAISE_MIN_PCT / 100)) lowQty += br.stops[si].qty || 0; } }
    out.text = 'RAISE STOP ' + dp2Fmt_(br.stop, 2) + ' → ' + dp2Fmt_(x.stop, 2) + (lvls > 1 ? ' (' + dp2Fmt_(lowQty) + ' sh resting below the rule across ' + lvls + ' stop levels)' : '');
  }
  else if (br && br.known === false) { out.code = 'HOLD_BROKER_UNKNOWN'; out.kind = 'navy'; out.text = 'HOLD — broker orders unknown · rule stop ' + dp2Fmt_(x.stop, 2); }
  else if (!br || !br.stop) { out.code = 'NO_BROKER_STOP'; out.kind = 'amber'; out.lotOfMany = !!(br && br.lotOfMany); out.lotShares = br ? br.shares : null; out.text = 'NO WORKING STOP — place ' + dp2Fmt_(x.stop, 2) + (br && br.lotOfMany && br.shares ? ' for this lot\'s ' + dp2Fmt_(br.shares) + ' sh' : ''); out.advisory = true; }
  else if (tpDist !== null && tpDist <= DP2X.TP_WATCH_PCT) { out.code = 'TP_WATCH'; out.kind = 'amber'; out.text = 'TP WATCH — broker TP ' + dp2Fmt_(br.tp, 2) + ' ' + dp2Pct_(tpDist, 1); }
  else if (x.beLocked) { out.code = 'HOLD_BE'; out.kind = 'green'; out.text = 'HOLD — breakeven locked'; }
  out.tpDist = tpDist;
  out.tpWatch = (tpDist !== null && tpDist <= DP2X.TP_WATCH_PCT);
  if (out.tpWatch && out.code !== 'TP_WATCH' && (out.code === 'RAISE_STOP' || out.code === 'NO_BROKER_STOP')) out.text += ' · TP ' + dp2Fmt_(br.tp, 2) + ' ' + dp2Pct_(tpDist, 1) + ' away';
  // v1.2.5 (review finding): a rule exit recorded by the replay (first stop touch / first profit-protection close since
  // entry) stays LATCHED while the lot is open — a recovery before the next build never silently reverts it to HOLD.
  // The owner can acknowledge a dated exit (menu: Acknowledge rule exit) to hold by decision; it is then shown, not alerted.
  var episodes = [], ei;
  var hitsArr = x.hits || (x.firstHit ? [x.firstHit] : []), momsArr = x.moms || (x.firstMom ? [x.firstMom] : []);
  for (ei = 0; ei < hitsArr.length; ei++) episodes.push({ date: hitsArr[ei].date, kind: 'stop', price: hitsArr[ei].stop });
  for (ei = 0; ei < momsArr.length; ei++) episodes.push({ date: momsArr[ei].date, kind: 'momentum', price: momsArr[ei].price });
  var timesArr = x.times || [];   // v1.2.35 [STOP-RULE]: the time stop is an exit episode
  for (ei = 0; ei < timesArr.length; ei++) episodes.push({ date: timesArr[ei].date, kind: 'time', price: timesArr[ei].price });
  episodes.sort(function (p1, p2) { return p1.date < p2.date ? -1 : (p1.date > p2.date ? 1 : (p1.kind < p2.kind ? -1 : 1)); });
  if (episodes.length && out.code !== 'STOP_HIT' && out.code !== 'SELL_NOW') {
    // v1.2.7: the acknowledgement covers every episode up to its date; the earliest episode AFTER it latches again
    var ack = ackDate ? String(ackDate) : '';
    var trig = null, covered = null;
    for (ei = 0; ei < episodes.length; ei++) { if (ack && episodes[ei].date <= ack) covered = episodes[ei]; else if (!trig) trig = episodes[ei]; }
    var fmtEp = function (ep) { return ep.date + ' (' + (ep.kind === 'time' ? 'time stop, ' + DP2X.TIME_STOP_SESSIONS + ' sessions held, close ' + dp2Fmt_(ep.price, 2) : ep.kind === 'momentum' ? 'profit protection, close ' + dp2Fmt_(ep.price, 2) : 'stop ' + dp2Fmt_(ep.price, 2) + ' touched') + ')'; };
    if (trig) {
      out.latched = { date: trig.date, kind: trig.kind, price: trig.price, text: fmtEp(trig), episodes: episodes.length };
      out.code = 'EXIT_LATCHED'; out.kind = 'red'; out.alert = true; out.advisory = false;
      out.text = 'SELL — rule exit ' + fmtEp(trig) + ' not acted' + (covered ? ' (after the acknowledged ' + covered.date + ' exit)' : '') + ' · last ' + dp2Fmt_(last, 2);
    } else if (covered) {
      out.latched = { date: covered.date, kind: covered.kind, price: covered.price, text: fmtEp(covered), episodes: episodes.length };
      out.latchedAck = true; out.text += ' · rule exit ' + covered.date + ' acknowledged';
    }
  }
  return out;
}
/* v1.2.11: one line explaining why the exit engine is unavailable for a lot. */
function dp2EngineNaWhy_(xb, entryDate) {
  if (!xb || !xb.bars || !xb.bars.length) return 'no price history' + (xb && xb.error ? ' — ' + dp2Str_(xb.error).slice(0, 90) : '');
  if (entryDate && xb.bars[0].date > entryDate) return 'exit engine n/a — history starts ' + xb.bars[0].date + ', after the entry ' + entryDate + ' (fetched ' + (xb.range || DP2X.RANGE) + '); widen the range or check the entry date';
  if (xb.bars.length < DP2X.ATR_N + 1) return 'exit engine n/a — only ' + xb.bars.length + ' bars';
  return 'exit engine n/a';
}
/* ========================================================= v1.2.33 [EXIT-SANITY]: the lot's own prices, dividends */
var DP2_EXIT_SANITY_PROP = 'DP2_EXIT_SANITY';   // v1.4.0: default ON; 0 / off / false / no = the 1.2.32 engine
var DP2_EXIT_ANCHOR_PCT = 8;                    // the entry may sit at most 8 % outside the entry day's low-high range
var DP2_EXIT_ANCHOR_GAP_D = 5;                  // a first bar more than 5 days after the entry cannot judge the fill
var DP2_EXIT_DIV_MAX = 0.6;                     // a distribution above 60 % of the close before it is not adjusted
var DP2_EXIT_DIV_NEAR_D = 3;                    // a tab ex-date within 3 days of a chart dividend is that dividend
var DP2_DIVIDEND_SHEET = 'Dividend_Events';     // calendar_sync TFB_CAL_DIVIDENDS (the 16_Decision_Top10 guard's tab)
var DP2_EXIT_SUBUNIT_ = { GBp: true, GBX: true, ZAc: true, ZAC: true, ILA: true, ILa: true };   // quote units the upper-cased tab cannot match
var DP2X_SAN_ = null;                           // the gate, read once per execution
function dp2ExitSanityOn_() {
  if (DP2X_SAN_ === null) DP2X_SAN_ = !/^(0|off|false|no)$/i.test(dp2Str_(dp2Prop_(DP2_EXIT_SANITY_PROP)).trim());   // v1.4.0: default on
  return DP2X_SAN_;
}
/* v1.4.0 [ONE-DECISION]: the Today Action Plan's Final_Decisions tab - one decision per stock - read by both pages. */
var DP2_FINAL_SHEET = 'Final_Decisions';
var DP2_FINAL_PROP = 'DP2_FINAL';               // 0 / off / false / no = the 1.3.1 pages; default on
var DP2_FIN_OFF = 'DECISION UNAVAILABLE \u2014 CHECK ACTION PLAN';   // v1.4.18 [FEED-GUARD]: the words of files 28 and 31
var DP2_FIN_VERIFY = 'VERIFY AT IBKR FIRST';   // v1.4.18: before a step of the plan where the broker's side is in doubt
var DP2_FIN_VERIFY_HOME = 'VERIFY THE SHARES HELD FIRST';   // v1.4.18: the same for Tadawul, which IBKR does not hold
var DP2_FINAL_DECISIONS = ['SELL', 'BUY', 'HOLD', 'WATCH', 'DO NOT INVEST'];
var DP2_STATUS_SHORT_PROP = 'DP2_STATUS_SHORT';   // 1.4.2: 0 / off / false / no = the 1.4.1 status row; default on
function dp2StatusShortOn_() { return !/^(0|off|false|no)$/i.test(dp2Str_(dp2Prop_(DP2_STATUS_SHORT_PROP)).trim()); }
/* PURE (1.4.2 [STATUS-LINE]): the main page's status line as one short line ('' = not a 'Last run <time> | status:' line). */
function dp2StatusShortCore_(raw) {
  var s = dp2Str_(raw).replace(/^\s+|\s+$/g, '');
  var m = /^Last run (\d{4}-\d{2}-\d{2} \d{2}:\d{2}(?::\d{2})?)\s*\|\s*status:\s*([^|]+?)\s*(?:\||$)/.exec(s);
  if (!m) return '';
  var parts = ['Status: Last run ' + m[1], 'status ' + m[2]];
  var out = /\|\s*output:\s*([A-Z_]+)/.exec(s);
  if (out) parts.push('output ' + out[1]);
  var src = /source readiness (VERIFIED|WITHHELD)(?::\s*([^|]{1,80}))?/.exec(s);
  if (src) parts.push('source ' + (src[1] === 'VERIFIED' ? 'verified' : 'withheld' + (src[2] ? ' (' + src[2].replace(/\s+$/, '') + ')' : '')));
  var ex = /funding=final\/(\d+)exec/.exec(s);
  if (ex) parts.push(ex[1] + ' executable');
  var tg = /tguard: held (\d+)/.exec(s);
  if (tg) parts.push(tg[1] + ' held by the ticket guard');
  var sec = /\|\s*(\d+(?:\.\d+)?)s\s*(?:\||$)/.exec(s), ms = /\|\s*(\d+)ms\s*(?:\||$)/.exec(s);
  if (sec) parts.push(sec[1] + ' s'); else if (ms) parts.push(Math.round(+ms[1] / 100) / 10 + ' s');
  var line = parts.join(' \u00b7 ');
  var sk = /\| SKIPPED render \d{4}-\d{2}-\d{2} (\d{2}:\d{2})(?::\d{2})? \(out of time: t\+([\d.]+)s/.exec(s);
  if (sk) line += ' \u2014 a later render (' + sk[1] + ') ran out of time at ' + sk[2] + ' s; this board was kept';
  return line + ' (full status line in this cell\'s note)';
}
function dp2FinalOn_() { return !/^(0|off|false|no)$/i.test(dp2Str_(dp2Prop_(DP2_FINAL_PROP)).trim()); }
/* PURE (v1.4.18): the one name of a security, by which a decision is given to a row; '' = a spelling that is matched to nothing. File
 * 31's fdcSecurity_ tells possible doubles, which is wider than being the same: two spellings are one security here only when it is
 * proven - a US ticker with .US or without, and its class of ONE letter after a dash, a dot or a stroke (QQA/B is QQA-B.US). Any
 * other spelling, a longer class too (QQA/WS, QQA-WS.US), is matched to itself alone. Held to core/symbols/security.py by a test.
 * Without file 31 (no decision is shown then, but the lots of a position are still counted together) a class after a dot is not read. */
function dp2SecKey_(sym) {
  var s = dp2Str_(sym).trim().toUpperCase(), m = /^([A-Z][A-Z0-9]{0,4})(?:[-\/]([A-Z]))?(?:\.US)?$/.exec(s);
  var k = typeof fdcSecurity_ === 'function' ? fdcSecurity_(s) : (m ? m[1] + (m[2] ? '-' + m[2] : '') + '.US' : s);
  return !k ? '' : (k === s || /^[A-Z][A-Z0-9]{0,4}(-[A-Z])?\.US$/.test(k) ? k : s);
}
/* PURE: Final_Decisions values, checked before by file 31 (fdcFeed_) -> { ok, at 'yyyy-MM-dd HH:mm', why, rows: { SYMBOL: { decision,
 * todo, qty, limit, stop, cost, differs } } }, SYMBOL as the table spells it. v1.4.18 [FEED-GUARD]: the headings stand in the first
 * row, Symbol / Decision / Do today in the very columns A:C that file 31 checks; ok is false (why says it, no row is given) when a
 * heading that is read here stands twice, a stock stands twice under any spelling, a BUY or a SELL carries no instruction, or a
 * number is none (fdcNum_: 5,002 is one, 5,2 is not). A row with a decision outside DP2_FINAL_DECISIONS is skipped. */
function dp2FinalFromValues_(vals) {
  var out = { ok: false, at: '', rows: {}, why: DP2_FINAL_SHEET + ' has no decisions table' }, col = {}, seen = {}, c, r, k;
  var read = ['Symbol', 'Decision', 'Do today', 'Qty', 'Limit', 'Stop', 'Cost SAR', 'Analysis differs on', 'Decided At (Riyadh)', 'Order status'], head = (vals || [])[0] || [];
  var no = function (why) { out.ok = false; out.at = ''; out.rows = {}; out.why = why; return out; };
  for (c = 0; c < head.length; c++) {
    k = dp2Str_(head[c]).trim();
    if (read.indexOf(k) < 0) continue;
    if (col.hasOwnProperty(k)) return no('the heading ' + k + ' stands twice in ' + DP2_FINAL_SHEET);
    col[k] = c;
  }
  if (col['Symbol'] !== 0 || col['Decision'] !== 1 || col['Do today'] !== 2 || !col.hasOwnProperty('Decided At (Riyadh)')) return out;
  var get = function (row, name) { return col.hasOwnProperty(name) ? row[col[name]] : ''; }, bad = '';
  var num = function (row, name) {
    var v = get(row, name), n = typeof fdcNum_ === 'function' ? fdcNum_(v) : dp2Num_(v);
    if (n === null && dp2Str_(v).trim() !== '') bad = bad || 'the ' + name + ' of a decision is no number';
    return n;
  };
  for (r = 1; r < vals.length; r++) {
    var row = vals[r] || [], sym = dp2Str_(get(row, 'Symbol')).trim().toUpperCase(), dec = dp2Str_(get(row, 'Decision')).trim().toUpperCase(), todo = dp2Str_(get(row, 'Do today')).trim(), key = dp2SecKey_(sym);
    if (!sym || DP2_FINAL_DECISIONS.indexOf(dec) < 0) continue;
    if (!key || seen.hasOwnProperty(key)) return no('a stock of the decisions cannot be told apart (row ' + (r + 1) + ')');
    if ((dec === 'BUY' || dec === 'SELL') && !todo) return no('a ' + dec + ' without its instruction (row ' + (r + 1) + ')');
    seen[key] = true;
    out.rows[sym] = { decision: dec, todo: todo, qty: num(row, 'Qty'), limit: dp2Str_(get(row, 'Limit')), stop: num(row, 'Stop'), cost: num(row, 'Cost SAR'), differs: dp2Str_(get(row, 'Analysis differs on')), order: dp2Str_(get(row, 'Order status')).trim() };
    if (bad) return no(bad + ' (row ' + (r + 1) + ')');
    if (!out.at) out.at = dp2Str_(get(row, 'Decided At (Riyadh)')).trim();
  }
  out.ok = true; out.why = '';
  return out;
}
/* PURE (v1.4.18): the decision of a security, whatever way its symbol is written on this page: { sym (as the table spells it), row }, or null. */
function dp2FinRow_(fin, sym) {
  var key = dp2SecKey_(sym);
  if (key && fin && fin.rows) for (var k in fin.rows) if (fin.rows.hasOwnProperty(k) && dp2SecKey_(k) === key) return { sym: k, row: fin.rows[k] };
  return null;
}
/* PURE (v1.4.18 [FEED-GUARD]): what the pages work on -> { on, ok, at, ageH, rows, why, guard, rule, id }. src = file 31's reading
 * (fdcReadSource_), guards = its fdcGuards_ for that reading, id = the name of the copy (fdcId_). ok only when file 31 calls the
 * table valid AND the checked copy stands on its tab; else why says what is wrong and no row is given out. guard / rule: the
 * test of that copy for a cell and for a conditional rule. */
function dp2FinalVerdict_(src, guards, id, on) {
  var out = { on: on !== false, ok: false, at: '', ageH: null, rows: {}, why: '', guard: '', rule: '', id: '' };
  if (!out.on) { out.why = 'off (Script Property ' + DP2_FINAL_PROP + ')'; return out; }
  if (!src || !src.feed) { out.why = DP2_FINAL_SHEET + ' is checked by 31_Final_Decision_Column 1.7.0 or later: paste that file first'; return out; }
  out.at = dp2Str_(src.feed.at); out.ageH = src.feed.ageH;
  if (src.feed.ok !== true || !guards || !guards.cell || !guards.rule || !id) { out.why = dp2Str_(src.feed.why) || 'the decisions could not be checked'; return out; }
  var parsed = dp2FinalFromValues_(src.vals);
  if (!parsed.ok) { out.why = parsed.why; return out; }
  out.ok = true; out.rows = parsed.rows; out.guard = guards.cell; out.rule = guards.rule; out.id = id;
  return out;
}
/* v1.4.18: the decisions as file 31 reads and checks them now; its check tab is brought up to this reading, so what is written next
 * is shown at once. A file 31 without that rule (before 1.7.0) or none: no decision. */
function dp2ReadFinal_() {
  if (!dp2FinalOn_()) return dp2FinalVerdict_(null, null, '', false);
  if (typeof fdcReadSource_ !== 'function' || typeof fdcGuards_ !== 'function' || typeof fdcCopy_ !== 'function' || typeof fdcId_ !== 'function') return dp2FinalVerdict_(null, null, '', true);
  try {
    var ss = dp2Ss_(), src = fdcReadSource_(ss), guards = fdcGuards_(ss, src);
    var copy = guards ? fdcCopy_(src.vals, src.feed) : [];
    return dp2FinPlan_(dp2FinalVerdict_(src, guards, guards ? fdcId_(copy) : '', true), copy, guards ? guards.range : '');
  } catch (e) { var bad = dp2FinalVerdict_({ feed: { ok: false, at: '', why: '' } }, null, '', true); bad.why = DP2_FINAL_SHEET + ' not read: ' + String(e && e.message || e).slice(0, 80); return bad; }
}
/* PURE (v1.4.18): a text as a formula's literal; a line break as CHAR(10). */
function dp2FinLit_(s) { return '"' + dp2Str_(s).replace(/"/g, '""').split('\n').join('"&CHAR(10)&"') + '"'; }
function dp2FinLive_(fin) { return !!(fin && fin.on && fin.ok && fin.guard); }
/* PURE (v1.4.18): a text that rests on the decisions, as the formula that shows it only while they stand as this build read them; off
 * (optional) = what it reads otherwise. Final decisions off or not valid: the text as it is - it then names no decision. */
function dp2FinT_(fin, text, off) {
  if (!dp2FinLive_(fin)) return text;
  return '=IF(' + fin.guard + ',' + dp2FinLit_(off === undefined ? DP2_FIN_OFF + ' (the decisions of ' + fin.at + ' are no longer current)' : off) + ',' + dp2FinLit_(text) + ')';
}
/* PURE (v1.4.18): the same for a number; off (optional) = what a cell without an order reads, else empty. */
function dp2FinN_(fin, n, off) { return dp2FinLive_(fin) && typeof n === 'number' && isFinite(n) ? '=IF(' + fin.guard + ',' + dp2FinLit_(off) + ',' + n + ')' : n; }
/* PURE (v1.4.18): the line of ACTIONS TODAY when the plan asks for no action on a holding; a holding without a row is named. */
function dp2FinQuiet_(fin, symbols) {
  var miss = symbols.filter(function (s, i) { return symbols.indexOf(s) === i && !dp2FinalCell_(fin, s, '').row; });
  return 'The Today Action Plan of ' + fin.at + ' asks for no action on ' + (miss.length < symbols.length ? 'the holdings it lists' : 'any holding') + '.' + (miss.length ? ' It has no decision for ' + miss.join(', ') + '.' : '');
}
/* PURE (v1.4.18): the steps of the plan for a holding that has no row with its decision on this page: they are not left out. shown =
 * the symbols of the rows that carry one; others = the page's fixed income (a sale of one is a step like any other). */
function dp2FinLoose_(fin, shown, others) {
  var held = {}, out = [], k, a, key;
  for (k = 0; k < others.length; k++) held[dp2SecKey_(others[k])] = 'fixed income';
  for (k = 0; k < shown.length; k++) held[dp2SecKey_(shown[k])] = 'shown';
  if (dp2FinLive_(fin)) for (k in fin.rows) if (fin.rows.hasOwnProperty(k)) {
    key = dp2SecKey_(k); a = dp2FinalAction_(k, fin.rows[k]);
    if (!a || held[key] === 'shown' || !(fin.rows[k].decision === 'SELL' || (fin.rows[k].decision === 'HOLD' && !held[key]))) continue;
    a.fin = true; if (!held[key]) a.t += ' No holding of this page carries this symbol: check the ledger.';
    out.push(a);
  }
  return out;
}
/* v1.4.18: the page's rule that greys every cell that reads UNAVAILABLE, whatever colour it was given. First thing on a cleared page. */
function dp2FinOffRule_(sh, fin) {
  if (!fin || !fin.on) return;
  var all = sh.getRange(1, 1, sh.getMaxRows(), DP2.COLS);
  sh.setConditionalFormatRules([SpreadsheetApp.newConditionalFormatRule().whenFormulaSatisfied('=ISNUMBER(SEARCH("DECISION UNAVAILABLE",A1))')
    .setBackground('#f1f3f4').setFontColor('#6b7785').setBold(false).setRanges([all]).build()].concat(sh.getConditionalFormatRules()));
}
/* v1.4.18: cells whose colour alone says BUY or SELL lose it with the decisions (and their weight, unless bold = always bold). Called
 * before the colour is painted. */
function dp2FinInk_(sh, fin, ranges, bold) {
  if (!dp2FinLive_(fin) || !ranges.length) return;
  var rule = SpreadsheetApp.newConditionalFormatRule().whenFormulaSatisfied('=' + fin.rule).setFontColor(DP2C.ink);
  sh.setConditionalFormatRules(sh.getConditionalFormatRules().concat([(bold ? rule : rule.setBold(false)).setRanges(ranges).build()]));
}
/* v1.4.18: the last look before an e-mail of a final SELL: the table, read again, is valid and the very one that this build read; file
 * 31's check tab is its own, says CURRENT by its own formula and holds that copy; the broker's side is the one of the build, by the whole
 * capture and by its age; the ledger has the lots of the build; and the validity has not ended while this was read. */
function dp2FinStill_(fin) {
  if (!dp2FinLive_(fin)) return false;
  try {
    var cap = typeof pdIbkrLatestCapture_ === 'function' ? pdIbkrLatestCapture_(Date.now()) : null, now;
    var ss = dp2Ss_(), src = fdcReadSource_(ss), sh = ss.getSheetByName(FDC.CHECK);
    if (src.feed.ok !== true || fdcId_(fdcCopy_(src.vals, src.feed)) !== fin.id || !sh || !fdcOwnTab_(sh)) return false;
    var tab = sh.getRange(2, 1, 2, 1).getDisplayValues();
    if (tab[0][0] !== 'CURRENT' || tab[1][0] !== fin.id || sh.getRange(2, 1).getFormula() !== fdcCheckFormula_(src.feed)) return false;
    if (JSON.stringify(dp2PlanSaw_(fin.at, fdcCopy_(src.vals, src.feed))) !== fin.saw) return false;   // the plan's page after its table: the plan writes it first
    var led = dp2ReadLedger_(); if (!fin.lots || !led.open || led.open.id !== fin.lots) return false;   // the shares that the step was decided on, on every market
    now = Date.now();   // the clock last, after every read
    return now < src.feed.untilMs && dp2BookId_(cap, dp2CaptureWhy_(cap, now)) === fin.book;
  } catch (e) { return false; }
}
/* PURE: what a page shows for one symbol -> { text, kind, row }. Off: the page's own text, unchanged. */
function dp2FinalCell_(fin, sym, ownText) {
  var own = dp2Str_(ownText);
  if (!fin || !fin.on) return { text: own, kind: null, row: null, off: own };
  var off = 'FINAL: ' + DP2_FIN_OFF + ' \u00b7 v2 rule: ' + own;   // v1.4.18: when the decisions no longer stand ('FINAL', so that the plan does not take the v2 rule for an order)
  var hit = fin.ok ? dp2FinRow_(fin, sym) : null, r = hit ? hit.row : null;   // v1.4.18: by the security, not by the spelling; sym = as the table spells it
  if (!r) return { text: 'FINAL: n/a (' + (fin.ok ? 'not on ' + DP2_FINAL_SHEET : fin.why) + ') \u00b7 v2 rule: ' + own, kind: 'grey', row: null, off: off };
  var kind = (r.decision === 'SELL' || r.decision === 'DO NOT INVEST') ? 'red' : (r.decision === 'BUY' ? 'green' : (r.decision === 'HOLD' ? 'navy' : 'amber'));
  return { text: 'FINAL: ' + r.decision + ' (Today Action Plan) \u00b7 v2 rule: ' + own, kind: kind, row: r, off: off, sym: hit.sym };
}
/* PURE (1.4.3 [STOP-OF-RECORD]): the 'Dyn stop' cell of a holding whose final row carries a stop.
 * recStop: the stop of record; last: the price; brokerStop: the working stop (null = none or unknown); known: the broker
 * orders were read; lastStop: a stop listed but not working; v2Stop: this page's own stop (null = none);
 * cov (optional): { covered, shares } = shares the working stop covers / shares of the position, and verifyOnly = the
 * final row says to verify before any change. A stop that covers part of the position is never 'in place', and a
 * verify-only row gets the levels without a raise / place instruction (Codex P2 x2, #1007). */
function dp2StopOfRecordText_(recStop, last, brokerStop, known, lastStop, v2Stop, cov) {
  cov = cov || {};
  var pct = (recStop && last) ? ' (' + dp2Pct_((recStop / last - 1) * 100, 1) + ')' : '';
  var verify = cov.verifyOnly === true || !!cov.bare, rec = dp2Fmt_(recStop, 2), line2;
  var partial = typeof cov.covered === 'number' && typeof cov.shares === 'number' && cov.covered > 0 && cov.covered < cov.shares - 1e-9;
  if (brokerStop) {
    var low = brokerStop < recStop - 0.005;
    line2 = 'broker ' + dp2Fmt_(brokerStop, 2);
    if (cov.bare) line2 += ' \u2014 ' + cov.bare + ', verify first';   // v1.4.18: no cover is claimed for shares that are not certain, or for none
    else if (partial) line2 += ' on ' + dp2Fmt_(cov.covered) + ' of ' + dp2Fmt_(cov.shares) + ' sh only' + (low ? ', below the stop of record' : '') + (verify ? ' \u2014 verify first' : '');
    else if (!low) line2 += ' \u2014 in place';
    else if (cov.planHolds === true && !verify) line2 += ' \u2014 accepted by the plan (' + dp2PctPlain_((1 - brokerStop / recStop) * 100, 1) + ' under the stop of record)';   // 1.4.4
    else line2 += verify ? ' below the stop of record \u2014 verify first' : (cov.instead ? ' below the stop of record \u2014 ' + cov.instead : ' \u2191 raise to ' + rec);   // v1.4.18: why neither is asked for
  }
  else if (cov.doubt) line2 = cov.doubt + ' \u2014 verify first';   // v1.4.18
  else if (!known) line2 = 'broker orders not read';
  else if (lastStop) line2 = 'broker ' + dp2Fmt_(lastStop, 2) + ' not working \u2014 ' + (verify ? 'verify first' : cov.instead || 'place ' + rec);
  else if (cov.noStopAsked === true) line2 = 'no broker stop \u2014 none asked (cash offer, manual sale)';   // v1.4.11 [OFFER-STOP]
  else line2 = 'no broker stop \u2014 ' + (verify ? 'verify first' : cov.instead || 'place ' + rec);
  return rec + pct + ' stop of record\n' + line2 + (v2Stop ? '\nv2 rule ' + dp2Fmt_(v2Stop, 2) + ' (analysis)' : '');
}
/* PURE (1.4.3): the final row asks to verify before any change (today_action_plan: 'Hold. Verify at IBKR before any
 * change: ...', 'Verify X at IBKR before acting: ...', 'Verify X before any new buy or stop change: ...'). */
function dp2FinalVerifyOnly_(r) {
  return !!r && /\bVerify\b.*\bbefore (any change|acting|any new buy)/i.test(dp2Str_(r.todo));
}
/* PURE: the ACTIONS TODAY line of a final decision, or null when it asks nothing beyond holding at the stop. */
function dp2FinalAction_(sym, r) {
  if (!r) return null;
  // v1.4.18: the two sentences that ask nothing, to the letter; whatever the plan says beside them is shown (stops for more shares than are held)
  if (r.decision === 'HOLD' && /^Hold(; stop \d[\d,]*(\.\d+)?)?\.?$/.test(dp2Str_(r.todo).trim())) return null;
  if (r.decision === 'HOLD' && /^Hold; the stop working at IBKR \([\d.,]+\) already covers the plan's [\d.,]+ on all ([\d.,]+ shares|the position) - nothing to change\.$/.test(dp2Str_(r.todo).trim())) return null;   // 1.4.3
  return { p: r.decision === 'SELL' ? 0 : 2, t: r.decision + ' ' + sym + ' (Today Action Plan): ' + dp2Str_(r.todo) };
}
/* PURE (v1.4.1 [TODAY]): the day's decisions for the Top_10_Investments_v2 header -> null (final off or not current) |
 * { chip, kind, lines: [{ t, color, bold }] }. Every BUY and SELL with its instruction; the other decisions by name. */
function dp2FinalToday_(fin, places) {   // v1.4.15 [PICK-PLACE]: places = { SYM: where a buy without a seat stands }
  if (!fin || !fin.on || !fin.ok) return null;
  var by = { 'SELL': [], 'BUY': [], 'HOLD': [], 'WATCH': [], 'DO NOT INVEST': [] };
  for (var k in fin.rows) if (fin.rows.hasOwnProperty(k) && by[fin.rows[k].decision]) by[fin.rows[k].decision].push(k);
  var nb = by.BUY.length, ns = by.SELL.length, lines = [];
  lines.push({ t: 'TODAY\'S DECISIONS \u2014 Today Action Plan ' + fin.at + ' Riyadh: ' + nb + ' BUY \u00b7 ' + ns + ' SELL \u00b7 ' + by.HOLD.length + ' HOLD \u00b7 ' + by.WATCH.length + ' WATCH \u00b7 ' + by['DO NOT INVEST'].length + ' DO NOT INVEST. Orders come from the Today_Action_Plan page; the seats below are the engine\'s research.', color: DP2C.navyText, bold: true });
  var each = function (d, color) { for (var i = 0; i < by[d].length; i++) { var r = fin.rows[by[d][i]]; lines.push({ t: d + '  ' + by[d][i] + ' \u2014 ' + r.todo + (r.cost ? ' (\u2248 ' + dp2Fmt_(r.cost) + ' SAR)' : '') + (d === 'BUY' && places && places.hasOwnProperty(by[d][i]) ? ' \u00b7 ' + places[by[d][i]] : ''), color: color, bold: true }); } };   // v1.4.15 [PICK-PLACE]
  each('SELL', DP2C.red); each('BUY', DP2C.green);
  var names = function (d) { var n = by[d]; return n.length ? d + ' (' + n.length + '): ' + n.slice(0, 14).join(', ') + (n.length > 14 ? ' +' + (n.length - 14) : '') : ''; };
  var rest = [names('HOLD'), names('WATCH'), names('DO NOT INVEST')].filter(function (x) { return !!x; }).join('  \u00b7  ');
  if (rest) lines.push({ t: rest, color: DP2C.ink2, bold: false });
  return { chip: nb ? 'BUY ' + nb + ' TODAY' : 'NO NEW BUY TODAY', kind: nb ? 'green' : 'navy', lines: lines };
}
/* v1.4.15 [PICK-PLACE]: Script Property DP2_PICK_PLACE (0 / off / false / no = the 1.4.14 page; default on). */
function dp2PickPlaceOn_() { return !/^(0|off|false|no)$/i.test(dp2Str_(dp2Prop_('DP2_PICK_PLACE')).trim()); }
/* PURE (v1.4.15 [PICK-PLACE]): where the names of the Today Action Plan stand on the Top 10 page. The plan cuts its
 * picks from ALL QUALIFIED and does not wait for the engine's stability rule, so a buy can be a name without a seat:
 * the header said BUY and the name's row in ALL QUALIFIED said 'awaiting 1/3', with nothing joining the two.
 * fin: dp2ReadFinal_'s result; seats, qualified: the main page's rows by header name.
 * Returns { on, by: { SYM: text for the header's BUY line of a buy without a seat },
 *           rows: { SYM: the decision of a qualified name, 'n/a' without a row on Final_Decisions } };
 * on = false (final decisions off or not current) leaves the page as it was. */
function dp2PickPlaces_(fin, seats, qualified) {
  var out = { on: false, by: {}, rows: {} }, seated = {}, q = {}, i, s, k;
  if (!fin || !fin.on || !fin.ok) return out;
  out.on = true; seats = seats || []; qualified = qualified || [];
  for (i = 0; i < seats.length; i++) { s = dp2SecKey_(seats[i]['Symbol']); if (s) seated[s] = true; }   // v1.4.18: by the security, not by the spelling
  for (i = 0; i < qualified.length; i++) {
    s = dp2SecKey_(qualified[i]['Symbol']);
    if (!s || q.hasOwnProperty(s)) continue;
    var hit = dp2FinRow_(fin, s);
    q[s] = qualified[i]; out.rows[s] = hit ? hit.row.decision : 'n/a';
  }
  for (k in fin.rows) {
    s = dp2SecKey_(k);
    if (!fin.rows.hasOwnProperty(k) || fin.rows[k].decision !== 'BUY' || seated.hasOwnProperty(s)) continue;
    if (!q.hasOwnProperty(s)) { out.by[k] = 'on none of this page\'s lists'; continue; }
    var rk = dp2Num_(q[s]['Rank']), why = dp2Str_(q[s]['Why Not Selected']).split(/\s+[\u2014\u2013-]\s+/)[0].replace(/^stability:\s*/i, '').trim();
    if (why.length > 90) why = why.slice(0, 87) + '...';
    out.by[k] = 'no seat below yet: ' + (rk !== null ? 'rank ' + rk + ' ' : '') + 'in ALL QUALIFIED' + (why ? ' (' + why + ')' : '') + ', marked FINAL: BUY there';
  }
  return out;
}
/* v1.4.15: the places on fixed inputs (dp2SelfTest). */
function dp2PickPlaceCoreOk_() {
  try {
    var fin = { on: true, ok: true, at: 'x', rows: { 'AAA.US': { decision: 'BUY', todo: 'Buy 1.' }, 'PPP.US': { decision: 'BUY', todo: 'Buy 2.' },
      'ZZZ.US': { decision: 'BUY', todo: 'Buy 3.' }, 'QQQ.US': { decision: 'WATCH', todo: '' }, 'RRR.US': { decision: 'SELL', todo: 'Sell all.' } } };
    var seats = [{ 'Symbol': 'AAA.US' }], qual = [{ 'Rank': 1, 'Symbol': 'AAA.US', 'Why Not Selected': 'selected' },
      { 'Rank': 2, 'Symbol': ' ppp.us', 'Why Not Selected': 'stability: awaiting confirmation (1/3 days) \u2014 qualified on merit' },
      { 'Rank': 3, 'Symbol': 'QQQ.US', 'Why Not Selected': '' }, { 'Rank': 4, 'Symbol': 'NNN.US', 'Why Not Selected': '' }, { 'Rank': 5, 'Symbol': 'RRR.US', 'Why Not Selected': '' }];
    var p = dp2PickPlaces_(fin, seats, qual), old = dp2PickPlaces_({ on: true, ok: false, rows: fin.rows }, seats, qual), off = dp2PickPlaces_({ on: false, ok: false, rows: {} }, seats, qual);
    var line = function (x, sym) { for (var i = 0; i < x.lines.length; i++) if (x.lines[i].t.indexOf('BUY  ' + sym + ' ') === 0 || x.lines[i].t.indexOf('SELL  ' + sym + ' ') === 0) return x.lines[i].t; return ''; };
    var t = dp2FinalToday_(fin, p.by), t0 = dp2FinalToday_(fin), place = 'no seat below yet: rank 2 in ALL QUALIFIED (awaiting confirmation (1/3 days)), marked FINAL: BUY there';
    return p.on === true && !p.by.hasOwnProperty('AAA.US') && p.by['PPP.US'] === place && p.by['ZZZ.US'] === 'on none of this page\'s lists' && !p.by.hasOwnProperty('RRR.US') &&
      p.rows['AAA.US'] === 'BUY' && p.rows['PPP.US'] === 'BUY' && p.rows['QQQ.US'] === 'WATCH' && p.rows['NNN.US'] === 'n/a' && p.rows['RRR.US'] === 'SELL' && !p.rows.hasOwnProperty('ZZZ.US') &&
      old.on === false && !old.by.hasOwnProperty('PPP.US') && !old.rows.hasOwnProperty('PPP.US') && off.on === false &&
      line(t, 'PPP.US') === 'BUY  PPP.US \u2014 Buy 2. \u00b7 ' + place && line(t, 'ZZZ.US') === 'BUY  ZZZ.US \u2014 Buy 3. \u00b7 on none of this page\'s lists' &&
      line(t, 'AAA.US') === 'BUY  AAA.US \u2014 Buy 1.' && line(t, 'RRR.US') === 'SELL  RRR.US \u2014 Sell all.' && line(t0, 'PPP.US') === 'BUY  PPP.US \u2014 Buy 2.' &&
      JSON.stringify(dp2FinalToday_(fin, {})) === JSON.stringify(t0);
  } catch (e) { return false; }
}
/* v1.4.14 [STOP-CONTROL]: Script Property DP2_STOP_CONTROL (0 / off / false / no = the 1.4.13 line; default on). */
function dp2StopControlOn_() { return !/^(0|off|false|no)$/i.test(dp2Str_(dp2Prop_('DP2_STOP_CONTROL')).trim()); }
/* PURE (v1.4.14 [STOP-CONTROL]): the LIMITS AND GATES line on the broker stops, counted from the levels of every lot
 * and not from its signal code. A lot carries ONE code: STOP HIT, SELL NOW, STOP NEAR and a latched rule exit outrank
 * RAISE STOP, and unread broker orders read HOLD, so such a lot was never counted and the line read 'pass' with
 * working stops under this page's own stop, or with no order read at all.
 * items: [{ x: { stop }, ctl: { stop, known, covered, shares } }], ctl being what the lot's signal was given;
 * raiseMinPct: the margin of the lot's own RAISE STOP; finOn: the final decision is the Today Action Plan's, so this
 * page's stop is analysis and the line says so. Returns { label, text, kind: 'green' | 'amber' | 'grey' }. */
function dp2StopControlCore_(items, raiseMinPct, finOn) {
  var n = 0, low = 0, none = 0, part = 0, unread = 0, na = 0, k, bits = [], text, kind;
  items = items || [];
  for (k = 0; k < items.length; k++) {
    var it = items[k] || {}, x = it.x, c = it.ctl || {};
    if (!x || !(x.stop > 0)) { na++; continue; }   // no dynamic stop to compare with
    n++;
    if (c.known === false) unread++;
    else if (!c.stop) none++;
    else if (typeof c.covered === 'number' && typeof c.shares === 'number' && c.covered > 0 && c.covered < c.shares - 1e-9) part++;
    else if (x.stop >= c.stop * (1 + (raiseMinPct || 0) / 100)) low++;
  }
  var open = low + none + part + unread;
  if (low) bits.push(low + ' below it');
  if (none) bits.push(none + ' no working stop');
  if (part) bits.push(part + ' covered in part');
  if (unread) bits.push(unread + ' orders not read');
  if (na) bits.push(na + ' no dynamic stop');
  if (!n && !na) { text = 'n/a \u2014 no equity lot'; kind = 'grey'; }
  else if (!open && !na) { text = 'pass'; kind = 'green'; }
  else { text = (open + na) + ' of ' + (n + na) + ' lot(s): ' + bits.join(', '); kind = 'amber'; }
  if (finOn && kind === 'amber') text += ' \u00b7 analysis, no order';
  return { label: 'Broker stop \u2265 ' + (finOn ? 'v2 rule stop (analysis)' : 'dynamic stop') + ' on every lot, full quantity', text: text, kind: kind };
}
/* v1.4.14: the stop control on fixed inputs (dp2SelfTest). */
function dp2StopControlCoreOk_() {
  try {
    var x = { stop: 10 }, lot = function (stop, known, covered) { return { x: x, ctl: { stop: stop, known: known, covered: covered, shares: 5 } }; };
    var a = dp2StopControlCore_([lot(9.95, true, 5), lot(10.4, true, 5)], 1, false);
    var b = dp2StopControlCore_([lot(9.95, true, 5), lot(9, true, 5), lot(null, true, 0), lot(9.95, true, 2), lot(null, false, null), { x: null, ctl: {} }], 1, true);
    var c = dp2StopControlCore_([], 1, false), d = dp2StopControlCore_([lot(9.9, true, 5)], 1, false), e = dp2StopControlCore_([lot(10.4, true, 5), { x: null }], 1, false);
    return a.text === 'pass' && a.kind === 'green' && a.label === 'Broker stop \u2265 dynamic stop on every lot, full quantity' &&
      b.text === '5 of 6 lot(s): 1 below it, 1 no working stop, 1 covered in part, 1 orders not read, 1 no dynamic stop \u00b7 analysis, no order' &&
      b.kind === 'amber' && b.label === 'Broker stop \u2265 v2 rule stop (analysis) on every lot, full quantity' &&
      c.kind === 'grey' && c.text === 'n/a \u2014 no equity lot' && d.text === '1 of 1 lot(s): 1 below it' && d.kind === 'amber' &&
      e.text === '1 of 2 lot(s): 1 no dynamic stop' && e.kind === 'amber';
  } catch (e) { return false; }
}
/* v1.4.9 [ONE-WORD]: Script Property DP2_ONE_WORD (0 / off / false / no = the 1.4.8 tiles; default on). */
function dp2OneWordOn_() { return !/^(0|off|false|no)$/i.test(dp2Str_(dp2Prop_('DP2_ONE_WORD')).trim()); }
/* PURE (v1.4.9): the plan's BUY count in the final decisions read. */
function dp2FinalBuyCount_(fin) {
  var n = 0;
  if (fin && fin.rows) for (var k in fin.rows) if (fin.rows.hasOwnProperty(k) && fin.rows[k].decision === 'BUY') n++;
  return n;
}
/* PURE (v1.4.9 [ONE-WORD]): the KPI tiles with the engine's two sizing tiles named as the engine's research next to the
 * plan's buys (planBuys null = final decisions not read: the tiles as they were). A new array; the input is not changed. */
function dp2OneWordTiles_(tiles, executable, planBuys, on) {
  var out = [];
  for (var i = 0; i < (tiles || []).length; i++) {
    var t = tiles[i], c = {};
    for (var k in t) if (t.hasOwnProperty(k)) c[k] = t[k];
    if (on && planBuys !== null && planBuys !== undefined) {
      if (c.label === 'Executable') {
        c.label = 'Engine tickets';
        c.sub = dp2Str_(c.sub) + ' \u00b7 research sizing; today\'s orders: ' + (planBuys ? 'BUY ' + planBuys + ' (above)' : 'no buy');
        c.color = executable !== planBuys ? DP2C.amber : (executable > 0 ? DP2C.green : DP2C.navyText);
      } else if (c.label === 'Sizing preview only' && planBuys > 0) {
        c.sub = dp2Str_(c.sub).replace('preview only - nothing executable today - ', 'the engine\'s preview, not an order - ');
      }
    }
    out.push(c);
  }
  return out;
}
/* The v1.4.9 core for dp2SelfTest (pure). */
function dp2OneWordCoreOk_() {
  try {
    var base = [{ label: 'Executable', value: '0', sub: 'of 9 \u00b7 HELD', color: DP2C.red },
                { label: 'Sizing preview only', value: '0 SAR', sub: 'preview only - nothing executable today - of deployable 21,615', color: DP2C.grey }];
    var a = dp2OneWordTiles_(base, 0, 2, true), b = dp2OneWordTiles_(base, 0, null, true), c = dp2OneWordTiles_(base, 0, 2, false), d = dp2OneWordTiles_(base, 0, 0, true);
    return a[0].label === 'Engine tickets' && a[0].sub === 'of 9 \u00b7 HELD \u00b7 research sizing; today\'s orders: BUY 2 (above)' && a[0].color === DP2C.amber &&
      a[1].sub === 'the engine\'s preview, not an order - of deployable 21,615' && base[0].label === 'Executable' &&
      b[0].label === 'Executable' && c[0].label === 'Executable' && d[0].color === DP2C.navyText && d[1].sub === base[1].sub &&
      dp2FinalBuyCount_({ rows: { 'A.US': { decision: 'BUY' }, 'B.US': { decision: 'HOLD' } } }) === 1;
  } catch (e) { return false; }
}
/* PURE (v1.4.1 [LAST-GOOD]): the amber line of a page read from the kept copy. */
function dp2LastGoodLine_(t) {
  var f = t.fromLastGood || {};
  return 'SEATS FROM THE LAST FINISHED RENDER (' + (f.keptRun || 'time n/a') + '): Top_10_Investments holds no seats now - its render' + (f.liveRun ? ' of ' + f.liveRun : '') + ' did not finish (' + dp2Str_(f.liveStatus).replace(/^Last run [0-9: -]+\| /, '').slice(0, 60) + '). Re-run the Top 10 refresh from the menu to rebuild it.';
}
/* The dp2SelfTest core (pure): the reader, the stale rule, the cell and the action. */
function dp2FinalCoreOk_() {   // v1.4.18: rewritten with invented names
  try {
    var v = [['Symbol', 'Decision', 'Do today', 'Qty', 'Limit', 'Stop', 'Cost SAR', 'Why', 'Rule of record', 'Other', 'Analysis differs on', 'Decided At (Riyadh)', 'Version'],
             ['ZQA.US', 'HOLD', 'Hold; stop 24.25.', '1,095', '', '24.25', '', '', 'Exit Plan', '', 'Portfolio_Decision_v2', '2026-11-16 00:41', '1.6.0'],
             ['ZQB.US', 'BUY', 'Buy 24 shares', '24', '84.50 - 88.01', '80.17', '7,920', '', 'Daily Plan', '', 'none', '2026-11-16 00:41', '1.6.0'],
             ['ZQC.US', 'MAYBE', 'x', '', '', '', '', '', '', '', '', '2026-11-16 00:41', '1.6.0']];
    var p = dp2FinalFromValues_(v), feed = { ok: true, at: '2026-11-16 00:41', ageH: 1, why: '' }, G = { cell: 'IFERROR(OR(x),TRUE)', rule: 'IFERROR(OR(y),TRUE)' };
    var f = dp2FinalVerdict_({ vals: v, feed: feed }, G, 'ab12', true), old = dp2FinalVerdict_({ vals: v, feed: { ok: false, at: '2026-11-16 00:41', ageH: 8, why: 'the decisions of 2026-11-16 00:41 are 8 h old (limit 6 h)' } }, null, '', true);
    var c = dp2FinalCell_(f, 'zqa.us', 'SELL NOW'), n = dp2FinalCell_(old, 'ZQA.US', 'SELL NOW'), none = dp2FinalVerdict_(null, null, '', true);
    return p.ok && !p.rows['ZQC.US'] && p.rows['ZQA.US'].qty === 1095 && p.rows['ZQB.US'].cost === 7920 && f.ok && f.guard === G.cell && f.rule === G.rule && f.id === 'ab12' && !old.ok && !old.guard && Object.keys(old.rows).length === 0 && !none.ok && /paste that file first/.test(none.why) &&
      !dp2FinalVerdict_({ vals: v, feed: feed }, null, 'ab12', true).ok && !dp2FinalVerdict_({ vals: v, feed: feed }, G, '', true).ok &&
      c.row && c.text === 'FINAL: HOLD (Today Action Plan) \u00b7 v2 rule: SELL NOW' && c.off === 'FINAL: ' + DP2_FIN_OFF + ' \u00b7 v2 rule: SELL NOW' &&
      n.row === null && /^FINAL: n\/a \(the decisions of 2026-11-16 00:41 are 8 h old/.test(n.text) && dp2FinalAction_('ZQA.US', p.rows['ZQA.US']) === null &&
      dp2FinT_(f, 'a "b"\nc', 'z') === '=IF(IFERROR(OR(x),TRUE),"z","a ""b""' + '"&CHAR(10)&"' + 'c")' && dp2FinT_(old, 'a') === 'a' && dp2FinN_(f, 5.5) === '=IF(IFERROR(OR(x),TRUE),"",5.5)' && dp2FinN_(f, null) === null && dp2FinN_(old, 5) === 5 &&
      dp2FinalAction_('ZQB.US', p.rows['ZQB.US']).p === 2 && dp2FinalCell_(dp2FinalVerdict_(null, null, '', false), 'ZQA.US', 'SELL NOW').text === 'SELL NOW';
  } catch (e) { return false; }
}
/* v1.2.35 [STOP-RULE]: Script Property DP2_STOP_RULE = 'fixed' or 'fixed:YYYY-MM-DD' (any case; default OFF = the
 * 1.2.34 trailing engine). Read once per execution. Lots entered on/after the start date (default DP2X_SR_FROM_) and
 * the Top_10_Investments_v2 seats use the fixed rule; older lots keep the trailing rule. */
var DP2_STOP_RULE_PROP = 'DP2_STOP_RULE';
var DP2X_SR_FROM_ = '2026-11-08';
var DP2X_SR_READ_ = false, DP2X_SR_ = null;
/* PURE: null (off) | { from: 'YYYY-MM-DD' } */
function dp2StopRuleParse_(raw) {
  var m = /^fixed(?:\s*[:=\s]\s*(\d{4}-\d{2}-\d{2}))?$/i.exec(dp2Str_(raw).trim());
  return m ? { from: m[1] || DP2X_SR_FROM_ } : null;
}
function dp2StopRule_() {
  if (!DP2X_SR_READ_) { DP2X_SR_ = dp2StopRuleParse_(dp2Prop_(DP2_STOP_RULE_PROP)); DP2X_SR_READ_ = true; }
  return DP2X_SR_;
}
/* 'fixed' for a lot entered on/after the start date while the gate is on; else undefined (the trailing engine). */
function dp2StopRuleFor_(entryDate) {
  var r = dp2StopRule_(), d = dp2Str_(entryDate);
  return (r && d && d >= r.from) ? 'fixed' : undefined;
}
/* PURE: the fixed replay - a stop FIXED_STOP_PCT % under the entry, no trailing, no breakeven lock, no profit
 * protection; a time-stop episode on the bar TIME_STOP_SESSIONS sessions after the entry bar. Same keys as the
 * trailing replay (sma null, trailMult null, moms []) plus rule, times, sessionsHeld, sessionsLeft. */
function dp2ExitFixed_(bars, entry, e, a0, atr, atrApprox, lastOverride) {
  var s0 = entry * (1 - DP2X.FIXED_STOP_PCT / 100), R = entry - s0, hi = bars[e].c, a = a0;
  var hits = [], times = [], prevHit = false;
  for (var i = e; i < bars.length; i++) {
    a = atr[i] !== null ? atr[i] : a0;
    var hitNow = (i > e && bars[i].l <= s0);
    if (hitNow && !prevHit) hits.push({ date: bars[i].date, stop: s0 });
    prevHit = hitNow;
    if (bars[i].c > hi) hi = bars[i].c;
    if (i - e === DP2X.TIME_STOP_SESSIONS) times.push({ date: bars[i].date, price: bars[i].c });
  }
  var lastBar = bars[bars.length - 1];
  var last = (lastOverride !== null && lastOverride !== undefined && lastOverride > 0) ? lastOverride : lastBar.c;
  var held = bars.length - 1 - e;
  return { entry: entry, entryBar: bars[e].date, atrEntry: a0, s0: s0, R: R, hi: hi, gainR: R > 0 ? (hi - entry) / R : 0, atr: a, sma: null, stop: s0, trailMult: null,
           beLocked: false, momentum: false, last: last, lastDate: lastBar.date, barsSinceEntry: bars.length - e, firstHit: hits.length ? hits[0] : null, firstMom: null,
           hits: hits, moms: [], hitNow: prevHit, momNow: false, atrApprox: atrApprox, barsBeforeEntry: e, lastR: R > 0 ? (last - entry) / R : null,
           rule: 'fixed', times: times, sessionsHeld: held, sessionsLeft: Math.max(0, DP2X.TIME_STOP_SESSIONS - held) };
}
/* PURE: 'time stop reached YYYY-MM-DD' | 'time stop in N sessions' */
function dp2StopTimeTxt_(x) {
  return 'time stop ' + (x && x.times && x.times.length ? 'reached ' + x.times[0].date : 'in ' + (x ? x.sessionsLeft : '?') + ' sessions');
}
/* The dp2SelfTest core (pure): the fixed stop, a stop touch, the time stop and its latch; the trailing engine without
 * the rule; the parser. */
function dp2StopRuleCoreOk_() {
  try {
    var bars = [], t0 = Date.UTC(2026, 0, 1);
    for (var q = 0; q < 70; q++) { var c = 100 + (q % 5); bars.push({ date: new Date(t0 + q * 86400000).toISOString().slice(0, 10), o: c, h: c + 1, l: c - 1, c: c }); }
    var x = dp2ExitCompute_(bars, 100, bars[20].date, null, 'fixed');
    var okF = !!x && Math.abs(x.stop - 92) < 1e-9 && x.hits.length === 0 && x.times.length === 1 && x.times[0].date === bars[65].date && x.sessionsLeft === 0;
    var sig = dp2ExitSignal_(x, { tp: null, stop: 92, known: true, stopQty: null, shares: 10, stops: null, lotOfMany: false }, null, '');
    var okS = sig.code === 'EXIT_LATCHED' && sig.latched.kind === 'time' && sig.text.indexOf('time stop, ' + DP2X.TIME_STOP_SESSIONS + ' sessions held') > 0;
    var y = dp2ExitCompute_(bars, 100, bars[60].date, null, 'fixed');
    var okY = !!y && y.times.length === 0 && y.sessionsLeft === 36 && dp2ExitSignal_(y, { tp: null, stop: 92, known: true, stopQty: null, shares: 10, stops: null, lotOfMany: false }, null, '').code === 'HOLD';
    var crash = bars.slice(0, 69).concat([{ date: bars[69].date, o: 90, h: 91, l: 89, c: 90 }]);
    var z = dp2ExitCompute_(crash, 100, bars[60].date, null, 'fixed');
    var okZ = !!z && z.hits.length === 1 && z.hits[0].date === bars[69].date;
    var a = dp2ExitCompute_(bars, 100, bars[20].date, null);
    var okA = !!a && a.rule === undefined && a.trailMult !== null;
    var okP = dp2StopRuleParse_('fixed').from === DP2X_SR_FROM_ && dp2StopRuleParse_(' Fixed:2026-12-01 ').from === '2026-12-01' &&
              dp2StopRuleParse_('atr') === null && dp2StopRuleParse_('') === null && dp2StopRuleParse_('fixed:2026-1-1') === null;
    return okF && okS && okY && okZ && okA && okP;
  } catch (e) { return false; }
}
function dp2DayMs_(d) { return new Date(String(d) + 'T00:00:00Z').getTime(); }
/* PURE: does this history belong to the lot? The first bar on or after the entry date (within DP2_EXIT_ANCHOR_GAP_D
 * days) must hold the entry price inside its low-high range widened by DP2_EXIT_ANCHOR_PCT %. A history of another
 * listing (3 Nov: SUPN charted the old Supernus line at 41.92 for a lot bought at 35.45), another unit or a split the
 * ledger does not carry fails. -> null (it matches, or it cannot be judged) | { date, low, high, close, entry, pct } */
function dp2ExitAnchorMiss_(bars, entry, entryDate) {
  if (!bars || !bars.length || !(entry > 0) || !entryDate) return null;
  var b = null;
  for (var i = 0; i < bars.length; i++) { if (bars[i].date >= entryDate) { b = bars[i]; break; } }
  if (!b) return null;
  var gap = (dp2DayMs_(b.date) - dp2DayMs_(entryDate)) / 86400000;
  if (!(gap >= 0) || gap > DP2_EXIT_ANCHOR_GAP_D) return null;
  var lo = Math.min(b.l, b.o, b.c), hi = Math.max(b.h, b.o, b.c);
  if (!(lo > 0) || !(hi >= lo)) return null;
  var tol = DP2_EXIT_ANCHOR_PCT / 100;
  if (entry >= lo * (1 - tol) && entry <= hi * (1 + tol)) return null;
  return { date: b.date, low: lo, high: hi, close: b.c, entry: entry, pct: (b.c / entry - 1) * 100 };
}
function dp2ExitAnchorWhy_(m) {
  return 'exit engine n/a \u2014 the price history does not match this lot: the ' + m.date + ' bar (low ' + dp2Fmt_(m.low, 2) + ', high ' + dp2Fmt_(m.high, 2) + ', close ' + dp2Fmt_(m.close, 2) + ') is ' + dp2Pct_(m.pct, 1) + ' from the entry ' + dp2Fmt_(m.entry, 2) + ' (a ticker change, another listing, another unit or a split); check the symbol';
}
/* Yahoo chart events.dividends -> [{ date 'yyyy-MM-dd' (exchange zone), amount, source }] sorted by date. */
function dp2YahooDivs_(r, tz) {
  var out = [], ev = r && r.events && r.events.dividends;
  if (!ev || typeof ev !== 'object') return out;
  for (var k in ev) {
    if (!Object.prototype.hasOwnProperty.call(ev, k)) continue;
    var d = ev[k] || {}, amt = dp2Num_(d.amount), ts = dp2Num_(d.date !== undefined ? d.date : k);
    if (amt === null || !(amt > 0) || ts === null || !(ts > 0)) continue;
    out.push({ date: Utilities.formatDate(new Date(ts * 1000), tz, 'yyyy-MM-dd'), amount: amt, source: 'chart' });
  }
  out.sort(function (a, b) { return a.date < b.date ? -1 : (a.date > b.date ? 1 : 0); });
  return out;
}
/* PURE: Dividend_Events values -> { SYMBOL: { date 'yyyy-MM-dd', amount, currency } }: the header row is found by
 * name (Symbol, Ex-Div Date, Amount, Currency), the first row per symbol counts. */
function dp2DivTabFromValues_(vals) {
  var out = {}, hdr = -1, iS = -1, iD = -1, iA = -1, iC = -1, r, c, h;
  vals = vals || [];
  for (r = 0; r < vals.length && hdr < 0; r++) {
    var s0 = -1, d0 = -1, a0 = -1, c0 = -1;
    for (c = 0; c < (vals[r] || []).length; c++) {
      h = dp2Str_(vals[r][c]).toLowerCase().replace(/[^a-z]/g, '');
      if (h === 'symbol') s0 = c; else if (h === 'exdivdate') d0 = c; else if (h === 'amount') a0 = c; else if (h === 'currency') c0 = c;
    }
    if (s0 >= 0 && d0 >= 0 && a0 >= 0) { hdr = r; iS = s0; iD = d0; iA = a0; iC = c0; }
  }
  if (hdr < 0) return out;
  for (r = hdr + 1; r < vals.length; r++) {
    var row = vals[r] || [], sym = dp2Str_(row[iS]).trim().toUpperCase();
    if (!sym || Object.prototype.hasOwnProperty.call(out, sym)) continue;
    var date = dp2DateStr_(row[iD]), amt = dp2Num_(row[iA]);
    if (!date || amt === null || !(amt > 0)) continue;
    out[sym] = { date: date, amount: amt, currency: iC >= 0 ? dp2Str_(row[iC]).trim().toUpperCase() : '' };
  }
  return out;
}
/* Dividend_Events read once per Portfolio_Decision_v2 build; any failure or an absent tab -> {} (no fallback). */
function dp2DivTab_() {
  try {
    var sh = dp2Sheet_(DP2_DIVIDEND_SHEET, false);
    if (!sh || sh.getLastRow() < 2) return {};
    return dp2DivTabFromValues_(sh.getRange(1, 1, Math.min(sh.getLastRow(), 2000), Math.min(Math.max(sh.getLastColumn(), 1), 12)).getValues());
  } catch (e) { return {}; }
}
/* v1.4.7 [DIV-LOG]: the ledger's dividend log as a dividend SOURCE for the exit engine (a cached chart carries none). */
var DP2_DIV_LOG_PROP = 'DP2_DIV_LOG';           // 0 / off / false / no = the 1.4.6 engine; default on
function dp2DivLogOn_() { return !/^(0|off|false|no)$/i.test(dp2Str_(dp2Prop_(DP2_DIV_LOG_PROP)).trim()); }
/* PURE: the quote currency of a CACHED history (the cache sheet keeps none). Only the two whole-unit markets the book
 * holds are named: a US listing quotes in USD, a .SR listing in SAR; anything else is blank (never guessed). */
function dp2CachedCcy_(sym) {
  var s = dp2Str_(sym).trim().toUpperCase();
  if (!s) return '';
  if (/\.SR$/.test(s)) return 'SAR';
  return dp2IsUs_(s) ? 'USD' : '';
}
/* PURE: _Dividend_Log values -> { SYMBOL: [{ date 'yyyy-MM-dd', amount (per share), currency }] }, sorted by date. The
 * header row (one of the first 8) is found by name (Symbol, Ex-Date, Amount/Share; Ccy optional). Only a positive
 * per-share amount is a dividend (a tax row is negative); the first row per symbol and ex-date counts. */
function dp2DivLogFromValues_(vals) {
  var out = {}, seen = {}, hdr = -1, iS = -1, iD = -1, iA = -1, iC = -1, r, c, h, k;
  vals = vals || [];
  for (r = 0; r < vals.length && r < 8 && hdr < 0; r++) {
    var s0 = -1, d0 = -1, a0 = -1, c0 = -1;
    for (c = 0; c < (vals[r] || []).length; c++) {
      h = dp2Str_(vals[r][c]).toLowerCase().replace(/[^a-z]/g, '');
      if (h === 'symbol') s0 = c; else if (h === 'exdate') d0 = c; else if (h === 'amountshare') a0 = c; else if (h === 'ccy' || h === 'currency') c0 = c;
    }
    if (s0 >= 0 && d0 >= 0 && a0 >= 0) { hdr = r; iS = s0; iD = d0; iA = a0; iC = c0; }
  }
  if (hdr < 0) return out;
  for (r = hdr + 1; r < vals.length; r++) {
    var row = vals[r] || [], sym = dp2Str_(row[iS]).trim().toUpperCase(), date = dp2DateStr_(row[iD]), amt = dp2Num_(row[iA]);
    if (!sym || !date || amt === null || !(amt > 0)) continue;
    k = sym + '|' + date;
    if (Object.prototype.hasOwnProperty.call(seen, k)) continue;
    seen[k] = true;
    if (!Object.prototype.hasOwnProperty.call(out, sym)) out[sym] = [];
    out[sym].push({ date: date, amount: amt, currency: iC >= 0 ? dp2Str_(row[iC]).trim().toUpperCase() : '' });
  }
  for (k in out) { if (Object.prototype.hasOwnProperty.call(out, k)) out[k].sort(function (a, b) { return a.date < b.date ? -1 : (a.date > b.date ? 1 : 0); }); }
  return out;
}
/* _Dividend_Log read once per Portfolio_Decision_v2 build for the exit engine; the gate off, any failure or an absent
 * tab -> {} (the 1.4.6 sources only). */
function dp2DivLog_() {
  try {
    if (!dp2DivLogOn_()) return {};
    var sh = dp2Sheet_(DP2_DIVLOG_SHEET, false);
    if (!sh || sh.getLastRow() < 2) return {};
    return dp2DivLogFromValues_(sh.getRange(1, 1, Math.min(sh.getLastRow(), 3000), Math.min(Math.max(sh.getLastColumn(), 1), 12)).getValues());
  } catch (e) { return {}; }
}
/* v1.4.5 [DIV-NET]: the portfolio ledger's dividend log. A positive Amount is a dividend, a negative Amount the tax
 * recorded for the same symbol and ex-date. */
var DP2_DIVLOG_SHEET = '_Dividend_Log';
var DP2_DIV_NET_PROP = 'DP2_DIV_NET';           // 0 / off / false / no = the 1.4.4 cells; default on
var DP2_DIV_KEEP_MIN = 0.5, DP2_DIV_KEEP_MAX = 0.995;   // the kept share of a dividend that is applied
function dp2DivNetOn_() { return !/^(0|off|false|no)$/i.test(dp2Str_(dp2Prop_(DP2_DIV_NET_PROP)).trim()); }
/* PURE: _Dividend_Log values -> { SYMBOL: { 'yyyy-MM-dd': kept share } }. The header row (one of the first 8) is found
 * by name (Symbol, Ex-Date, Amount). Per symbol and ex-date: kept = sum of all amounts / sum of the positive ones,
 * listed only inside [DP2_DIV_KEEP_MIN, DP2_DIV_KEEP_MAX) - no tax row, a typing error or a reversal lists nothing. */
function dp2DivTaxFromValues_(vals) {
  var out = {}, sums = {}, hdr = -1, iS = -1, iD = -1, iA = -1, r, c, h, k;
  vals = vals || [];
  for (r = 0; r < vals.length && r < 8 && hdr < 0; r++) {
    var s0 = -1, d0 = -1, a0 = -1;
    for (c = 0; c < (vals[r] || []).length; c++) {
      h = dp2Str_(vals[r][c]).toLowerCase().replace(/[^a-z]/g, '');
      if (h === 'symbol') s0 = c; else if (h === 'exdate') d0 = c; else if (h === 'amount') a0 = c;
    }
    if (s0 >= 0 && d0 >= 0 && a0 >= 0) { hdr = r; iS = s0; iD = d0; iA = a0; }
  }
  if (hdr < 0) return out;
  for (r = hdr + 1; r < vals.length; r++) {
    var row = vals[r] || [], sym = dp2Str_(row[iS]).trim().toUpperCase(), date = dp2DateStr_(row[iD]), amt = dp2Num_(row[iA]);
    if (!sym || !date || amt === null || amt === 0) continue;
    k = sym + '|' + date;
    if (!Object.prototype.hasOwnProperty.call(sums, k)) sums[k] = { sym: sym, date: date, gross: 0, net: 0 };
    if (amt > 0) sums[k].gross += amt;
    sums[k].net += amt;
  }
  for (k in sums) {
    if (!Object.prototype.hasOwnProperty.call(sums, k)) continue;
    var g = sums[k], keep = g.gross > 0 ? g.net / g.gross : 1;
    if (!(g.gross > 0) || !(keep >= DP2_DIV_KEEP_MIN) || !(keep < DP2_DIV_KEEP_MAX)) continue;
    if (!Object.prototype.hasOwnProperty.call(out, g.sym)) out[g.sym] = {};
    out[g.sym][g.date] = keep;
  }
  return out;
}
/* _Dividend_Log read once per Portfolio_Decision_v2 build; the gate off, any failure or an absent tab -> {}. */
function dp2DivTax_() {
  try {
    if (!dp2DivNetOn_()) return {};
    var sh = dp2Sheet_(DP2_DIVLOG_SHEET, false);
    if (!sh || sh.getLastRow() < 2) return {};
    return dp2DivTaxFromValues_(sh.getRange(1, 1, Math.min(sh.getLastRow(), 3000), Math.min(Math.max(sh.getLastColumn(), 1), 12)).getValues());
  } catch (e) { return {}; }
}
/* PURE: the dividends with each amount net of the tax recorded for it. A dividend is scaled only when the lot was paid
 * it (its ex-date is after entryDate) and the log lists a kept share for an ex-date within DP2_EXIT_DIV_NEAR_D days:
 * the same ex-date first, else the nearest one (the earlier of two equally near), so two distributions a few days apart
 * each take their own record (Codex P2 on #1014). The scaled entry carries gross (the whole dividend) and taxPct.
 * Nothing to scale -> the input itself. */
function dp2ExitDivsNet_(divs, tax, entryDate) {
  if (!divs || !divs.length || !tax || !entryDate) return divs;
  var out = [], hit = false, i, k;
  for (i = 0; i < divs.length; i++) {
    var d = divs[i], keep = null, best = '', bestGap = -1;
    if (d && d.date && d.amount > 0 && d.date > entryDate) {
      for (k in tax) {
        if (!Object.prototype.hasOwnProperty.call(tax, k) || !(tax[k] >= DP2_DIV_KEEP_MIN) || !(tax[k] < DP2_DIV_KEEP_MAX)) continue;
        var gap = Math.abs(dp2DayMs_(k) - dp2DayMs_(d.date));
        if (!(gap <= DP2_EXIT_DIV_NEAR_D * 86400000)) continue;
        if (bestGap < 0 || gap < bestGap || (gap === bestGap && k < best)) { best = k; bestGap = gap; }
      }
      if (bestGap >= 0) keep = tax[best];
    }
    if (keep === null) out.push(d);
    else { hit = true; out.push({ date: d.date, amount: d.amount * keep, source: d.source, gross: d.amount, taxPct: (1 - keep) * 100 }); }
  }
  return hit ? out : divs;
}
/* PURE: one applied dividend as the engine cell names it. */
function dp2ExitDivTxt_(a) {
  return dp2Fmt_(a.taxPct ? a.gross : a.amount, 2) + ' ex ' + a.date + (a.taxPct ? ', net of ' + dp2PctPlain_(a.taxPct, 0) + ' tax (dividend log)' : '');
}
function dp2V145CoreOk_() {
  try {
    var log = [['Logged At', 'Type', 'Symbol', 'Lot Buy Date', 'Ex-Date', 'Amount/Share', 'Shares', 'Amount', 'Ccy', 'Note'],
               ['', 'AUTO', 'aaa.us', '2026-03-02', '2026-03-10', 2, 50, 100, 'USD', ''], ['', 'MANUAL', 'AAA.US', '2026-03-02', '2026-03-10', -0.6, 50, -30, 'USD', ''],
               ['', 'AUTO', 'BBB.US', '2026-03-02', '2026-03-10', 1, 10, 10, 'USD', ''], ['', 'AUTO', 'CCC.US', '2026-03-02', '2026-03-10', 1, 10, 10, 'USD', ''],
               ['', 'MANUAL', 'CCC.US', '2026-03-02', '2026-03-10', -0.9, 10, -9, 'USD', '']];
    var t = dp2DivTaxFromValues_(log);
    var a = Math.abs(t['AAA.US']['2026-03-10'] - 0.7) < 1e-9 && !t.hasOwnProperty('BBB.US') && !t.hasOwnProperty('CCC.US') && JSON.stringify(dp2DivTaxFromValues_([['Symbol', 'Amount']])) === '{}';
    var divs = [{ date: '2026-03-10', amount: 2, source: 'chart' }];
    var n = dp2ExitDivsNet_(divs, t['AAA.US'], '2026-03-02');
    var b = n !== divs && Math.abs(n[0].amount - 1.4) < 1e-9 && n[0].gross === 2 && Math.abs(n[0].taxPct - 30) < 1e-9 && dp2ExitDivsNet_(divs, t['AAA.US'], '2026-03-10') === divs && dp2ExitDivsNet_(divs, null, '2026-03-02') === divs && dp2ExitDivsNet_(divs, { '2026-03-20': 0.7 }, '2026-03-02') === divs && Math.abs(dp2ExitDivsNet_(divs, { '2026-03-08': 0.9, '2026-03-10': 0.7, '2026-03-12': 0.8 }, '2026-03-02')[0].amount - 1.4) < 1e-9 && Math.abs(dp2ExitDivsNet_(divs, { '2026-03-12': 0.8, '2026-03-08': 0.9 }, '2026-03-02')[0].amount - 1.8) < 1e-9;
    var c = dp2ExitDivTxt_(n[0]) === '2.00 ex 2026-03-10, net of 30% tax (dividend log)' && dp2ExitDivTxt_(divs[0]) === '2.00 ex 2026-03-10';
    var bars = [{ date: '2026-03-09', o: 10, h: 10, l: 10, c: 10 }, { date: '2026-03-10', o: 8, h: 8, l: 8, c: 8 }];
    var adj = dp2ExitDivAdjust_(bars, 10, '2026-03-02', n, '2026-03-10');
    var d = Math.abs(adj.entry - 8.6) < 1e-9 && Math.abs(adj.bars[0].c - 8.6) < 1e-9 && adj.applied[0].gross === 2 && Math.abs(dp2ExitDivAdjust_(bars, 10, '2026-03-02', divs, '2026-03-10').entry - 8) < 1e-9;
    return a && b && c && d;
  } catch (x) { return false; }
}
/* PURE: the dividends to adjust one lot's history by: the chart's own (xb.divs) first; the Dividend_Events row of the
 * same symbol fills an ex-date the chart does not list yet (none within DP2_EXIT_DIV_NEAR_D days of it), once it has
 * arrived (<= today) and only in the quote's own currency (a subunit quote never matches the upper-cased tab). */
function dp2ExitDivsFor_(xb, sym, tab, today, log) {
  var out = (xb && xb.divs) ? xb.divs.slice() : [];
  var t = tab ? tab[dp2Str_(sym).trim().toUpperCase()] : null;
  var ccy = xb ? dp2Str_(xb.ccy) : '';
  if (t && t.date && today && t.date <= today && ccy && !DP2_EXIT_SUBUNIT_.hasOwnProperty(ccy) && t.currency === ccy.toUpperCase()) {
    var near = false;
    for (var i = 0; i < out.length; i++) { if (Math.abs(dp2DayMs_(out[i].date) - dp2DayMs_(t.date)) <= DP2_EXIT_DIV_NEAR_D * 86400000) near = true; }
    if (!near) out.push({ date: t.date, amount: t.amount, source: 'Dividend_Events' });
  }
  var lg = log ? log[dp2Str_(sym).trim().toUpperCase()] : null;   // v1.4.7 [DIV-LOG]: the ledger's record, last
  for (var j = 0; lg && j < lg.length; j++) {
    var e = lg[j];
    if (!e || !e.date || !today || e.date > today || !ccy || DP2_EXIT_SUBUNIT_.hasOwnProperty(ccy) || e.currency !== ccy.toUpperCase()) continue;
    var dup = false;
    for (var q = 0; q < out.length; q++) { if (Math.abs(dp2DayMs_(out[q].date) - dp2DayMs_(e.date)) <= DP2_EXIT_DIV_NEAR_D * 86400000) dup = true; }
    if (!dup) out.push({ date: e.date, amount: e.amount, source: 'dividend log' });
  }
  out.sort(function (a, b) { return a.date < b.date ? -1 : (a.date > b.date ? 1 : 0); });
  return out;
}
/* PURE: back-adjusts a daily history for cash dividends (total-return view). Every bar BEFORE an ex-date is scaled by
 * f = 1 - amount / the cum-dividend close (the bar before the ex-date; the last bar when the ex-date has arrived but
 * its bar has not), and the entry by the same f when the lot was bought before the ex-date, so an ex-dividend gap is
 * not a fall and the stop stays in today's price terms. A dividend with no bar before it, or above DP2_EXIT_DIV_MAX
 * of that close, is skipped. -> { bars, entry, applied: [{ date, amount, factor, source }] }; none applied = the input. */
function dp2ExitDivAdjust_(bars, entry, entryDate, divs, today) {
  var n = bars ? bars.length : 0, applied = [], f = [], entryF = 1, i, j;
  if (!n || !divs || !divs.length) return { bars: bars, entry: entry, applied: applied };
  for (i = 0; i < n; i++) f.push(1);
  for (j = 0; j < divs.length; j++) {
    var d = divs[j], k = -1;
    if (!d || !d.date || !(d.amount > 0)) continue;
    for (i = 0; i < n; i++) { if (bars[i].date >= d.date) { k = i; break; } }
    if (k < 0) { if (today && d.date <= today) k = n; else continue; }
    if (k === 0) continue;
    var prev = bars[k - 1].c;
    if (!(prev > 0) || d.amount / prev > DP2_EXIT_DIV_MAX) continue;
    var fac = 1 - d.amount / prev;
    for (i = 0; i < k; i++) f[i] *= fac;
    if (entryDate ? d.date > entryDate : k === n) entryF *= fac;
    var ap = { date: d.date, amount: d.amount, factor: fac, source: d.source || '' };
    if (d.taxPct) { ap.gross = d.gross; ap.taxPct = d.taxPct; }   // v1.4.5 [DIV-NET]
    applied.push(ap);
  }
  if (!applied.length) return { bars: bars, entry: entry, applied: applied };
  var out = [];
  for (i = 0; i < n; i++) { var b = bars[i], m = f[i]; out.push(m === 1 ? b : { date: b.date, o: b.o * m, h: b.h * m, l: b.l * m, c: b.c * m }); }
  return { bars: out, entry: entry * entryF, applied: applied };
}
/* The dp2SelfTest core (pure): the 3 Nov shape (a history of another listing), a GBp history for a GBP entry, and the
 * 8.13 USD ex-dividend gap (the raw replay reads it as a stop hit, the adjusted one does not; also before its bar). */
function dp2ExitSanityCoreOk_() {
  try {
    var mk = function (from, n, base, step) {
      var out = [], t0 = dp2DayMs_(from);
      for (var q = 0; q < n; q++) { var c = Math.round((base + (q % 3) * step) * 100) / 100; out.push({ date: new Date(t0 + q * 86400000).toISOString().slice(0, 10), o: c, h: c + 0.5, l: c - 0.5, c: c }); }
      return out;
    };
    var old = mk('2026-10-14', 20, 41.5, 0.2);   // the old listing: 41.5-41.9 through 2 Nov
    var own = mk('2026-10-14', 20, 35.5, 0.39);  // the shares held: 35.5-36.28 through 2 Nov
    var okA = dp2ExitAnchorMiss_(old, 35.45, '2026-11-02') !== null && dp2ExitAnchorMiss_(own, 35.45, '2026-11-02') === null &&
              dp2ExitAnchorMiss_(mk('2026-10-14', 20, 510, 2), 5.10, '2026-11-02') !== null && dp2ExitAnchorMiss_(own, 35.45, '') === null;
    var ex = own.concat([{ date: '2026-11-03', o: 29.6, h: 30.4, l: 29.4, c: 30.0 }]);
    var divs = [{ date: '2026-11-03', amount: 8.13, source: 'chart' }];
    var raw = dp2ExitCompute_(ex, 35.45, '2026-11-02', 30.0);
    var adj = dp2ExitDivAdjust_(ex, 35.45, '2026-11-02', divs, '2026-11-03');
    var xa = dp2ExitCompute_(adj.bars, adj.entry, '2026-11-02', 30.0);
    var pre = dp2ExitDivAdjust_(own, 35.45, '2026-11-02', divs, '2026-11-03');   // the ex-day before its bar
    var xp = dp2ExitCompute_(pre.bars, pre.entry, '2026-11-02', 30.0);
    var fut = dp2ExitDivAdjust_(own, 35.45, '2026-11-02', [{ date: '2026-11-06', amount: 0.1 }], '2026-11-03');
    var okD = !!(raw && raw.last <= raw.stop && adj.applied.length === 1 && xa && xa.last > xa.stop && xp && xp.last > xp.stop && fut.applied.length === 0);
    return okA && okD;
  } catch (e) { return false; }
}
function dp2RFmt_(r) { return (r === null || r === undefined || isNaN(r)) ? '—' : ((r >= 0 ? '+' : '−') + Math.abs(r).toFixed(1) + 'R'); }

/* ========================================================= dynamic exits (v1.1.0): state + alerts */
var DP2X_STATE_HDR_ = ['Symbol', 'Name', 'Qty', 'Entry', 'Entry date', 'Initial stop', 'R', 'Highest close', 'ATR14', 'SMA10', 'Last', 'Dyn stop', 'Signal', 'Signal text', 'Signal since', 'Last alert signal', 'Last alert at (ms)', 'Last raise alert (ms)', 'Bars as of', 'Source', 'Updated (Riyadh)', 'Latched exit', 'Lot', 'Last alert episode'];   // v1.2.7: col 22 = the latched rule-exit date · v1.2.12: col 23 = lot key (symbol@entry#n) · v1.2.15: col 24 = episode date of the last sell alert
function dp2ExitStateRead_() {
  var sh = dp2Sheet_(DP2X.SHEET_STATE, false);
  var out = {};
  if (!sh || sh.getLastRow() < 2) return out;
  var vals = sh.getRange(2, 1, sh.getLastRow() - 1, DP2X_STATE_HDR_.length).getValues();
  for (var i = 0; i < vals.length; i++) {
    var sym = dp2Str_(vals[i][0]).trim(); if (!sym) continue;
    var lotKey = dp2Str_(vals[i][22]).trim() || sym;   // v1.2.12: one state row per LOT; legacy rows (no lot column) key by symbol
    out[lotKey] = { symbol: sym, signal: dp2Str_(vals[i][12]), text: dp2Str_(vals[i][13]), since: dp2Str_(vals[i][14]), lastAlertSignal: dp2Str_(vals[i][15]), lastAlertAt: dp2Num_(vals[i][16]) || 0, lastRaiseAt: dp2Num_(vals[i][17]) || 0, latched: dp2DateStr_(vals[i][21]) || dp2Str_(vals[i][21]), lastAlertEpisode: dp2EpisodeStr_(vals[i][23]) };   // v1.2.16: raw text, so a '<date> live' key survives
  }
  return out;
}
function dp2ExitStateWrite_(rows) {
  var sh = dp2Sheet_(DP2X.SHEET_STATE, true);
  sh.clear();
  if (sh.getMaxRows() < rows.length + 2) sh.insertRowsAfter(sh.getMaxRows(), rows.length + 2 - sh.getMaxRows());
  if (sh.getMaxColumns() < DP2X_STATE_HDR_.length) sh.insertColumnsAfter(sh.getMaxColumns(), DP2X_STATE_HDR_.length - sh.getMaxColumns());
  sh.getRange(1, 1, 1, DP2X_STATE_HDR_.length).setValues([DP2X_STATE_HDR_]).setFontWeight('bold').setBackground(DP2C.headerBg);
  if (rows.length) {
    sh.getRange(2, 5, rows.length, 1).setNumberFormat('@');
    sh.getRange(2, 15, rows.length, 1).setNumberFormat('@');
    sh.getRange(2, 19, rows.length, 6).setNumberFormat('@');
    sh.getRange(2, 1, rows.length, DP2X_STATE_HDR_.length).setValues(rows);
  }
  sh.setFrozenRows(1);
  try { sh.hideSheet(); } catch (e) {}
}
function dp2ExitAlertsEnabled_() { var v = dp2Prop_(DP2X.PROP_ALERTS); return !v || /^(on|true|1|yes)$/i.test(v); }
function dp2ExitAlertTo_() {
  var v = dp2Prop_(DP2X.PROP_ALERT_TO);
  if (v && /@/.test(v)) return v;
  var u = '';
  try { u = Session.getEffectiveUser().getEmail(); } catch (e) {}
  if (!u) { try { u = Session.getActiveUser().getEmail(); } catch (e2) {} }
  return u || '';
}
/* items: [{ symbol, name, qty, entry, entryDate, x, sig, brokerStop, brokerTp, fx, mvSar, source, barsAsOf }] */
/* v1.2.9: a script lock serialises the read → send → write transition (a manual refresh may overlap the hourly trigger). */
function dp2Lock_(ms) { try { var lk = LockService.getScriptLock(); return lk.tryLock(ms) ? lk : null; } catch (e) { return null; } }
function dp2Unlock_(lk) { try { if (lk) lk.releaseLock(); } catch (e) {} }
function dp2ExitAlerts_(items, fx, fin) {   // v1.4.18: fin = the final decisions of the build
  var lock = dp2Lock_(20000);
  if (!lock) return { enabled: dp2ExitAlertsEnabled_(), to: dp2ExitAlertTo_(), due: 0, sent: 0, signals: 0, error: 'another build holds the alert lock — alerts and state skipped this run (no duplicate e-mail)', skipped: true };
  try { return dp2ExitAlertsLocked_(items, fx, fin); } finally { dp2Unlock_(lock); }
}
function dp2ExitAlertsLocked_(items, fx, fin) {
  var prev = dp2ExitStateRead_();
  var now = Date.now(), nowStr = dp2Today_();
  var cooldown = DP2X.COOLDOWN_H * 3600000;
  var send = [], rows = [], states = {};
  for (var i = 0; i < items.length; i++) {
    var it = items[i], k0 = it.lotKey || it.symbol, p = prev[k0] || prev[it.symbol] || {};
    var since = (p.signal === it.sig.code && p.since) ? p.since : nowStr;
    var st = { signal: it.sig.code, since: since, lastAlertSignal: p.lastAlertSignal || '', lastAlertAt: p.lastAlertAt || 0, lastRaiseAt: p.lastRaiseAt || 0, lastAlertEpisode: p.lastAlertEpisode || '', sendKind: '' };
    // v1.2.15 (review finding): STOP_HIT / SELL_NOW / EXIT_LATCHED are one SELL family keyed to the exit EPISODE — a
    // presentation change between them never resets the cooldown; a genuinely new episode alerts at once.
    // v1.2.16 (review finding): the decision is dp2SellAlertDue_ — a live break keyed '<last bar> live' is the same
    // episode as the stop touch the next bar records (no second e-mail when the bars catch up).
    var episode = dp2ExitEpisode_(it);
    if (dp2SellAlertDue_(st, it, now, cooldown)) { st.sendKind = 'sell'; st.episode = episode; }
    else if (DP2X.ALERT_RAISE && it.sig.advisory && (!st.lastRaiseAt || now - st.lastRaiseAt >= cooldown)) st.sendKind = 'advisory';
    if (st.sendKind) send.push(it);
    states[k0] = st;
  }
  var result = { enabled: dp2ExitAlertsEnabled_(), to: dp2ExitAlertTo_(), due: send.length, sent: 0, signals: 0, error: '' };
  if (send.length && result.enabled) {
    try {
      dp2ExitSendMail_(send, fx, result.to, fin);
      result.sent = 1; result.signals = send.length;
      for (i = 0; i < send.length; i++) {
        var s2 = states[send[i].lotKey || send[i].symbol];
        if (s2.sendKind === 'sell') { s2.lastAlertSignal = send[i].sig.code; s2.lastAlertAt = now; s2.lastAlertEpisode = s2.episode || s2.lastAlertEpisode || ''; } else { s2.lastRaiseAt = now; }
      }
    } catch (e) { result.error = String(e && e.message || e); }
  }
  for (i = 0; i < items.length; i++) {
    var it2 = items[i], x = it2.x, s3 = states[it2.lotKey || it2.symbol];
    rows.push([it2.symbol, it2.name || '', it2.qty, it2.entry, it2.entryDate || '', x ? x.s0 : '', x ? x.R : '', x ? x.hi : '', x ? x.atr : '', x ? (x.sma === null ? '' : x.sma) : '', it2.sig.last, x ? x.stop : '', it2.sig.code, it2.sig.text, s3.since, s3.lastAlertSignal, s3.lastAlertAt || '', s3.lastRaiseAt || '', it2.barsAsOf || '', it2.source || '', nowStr, (it2.sig.latched && !it2.sig.latchedAck) ? it2.sig.latched.date : '', it2.lotKey || it2.symbol, s3.lastAlertEpisode || '']);
  }
  try { dp2ExitStateWrite_(rows); } catch (e4) { result.error = (result.error ? result.error + ' · ' : '') + 'state: ' + String(e4 && e4.message || e4); }
  return result;
}
/* v1.2.16 (review finding): the stored episode key is read as RAW TEXT — dp2DateStr_ would cut '2026-10-20 live' to
 * '2026-10-20', and the next build's live key would then compare as a later episode and re-send on every run. A Date
 * (a legacy row, or a sheet that converted a date-like cell) is formatted back to yyyy-MM-dd. */
function dp2EpisodeStr_(v) {
  if (v === null || v === undefined || v === '') return '';
  if (v instanceof Date) return isNaN(v.getTime()) ? '' : Utilities.formatDate(v, DP2.TZ, 'yyyy-MM-dd');
  return dp2Str_(v).trim();
}
/* v1.2.16: is exit episode `ep` LATER than the episode `prev` the last sell alert named (keys from dp2ExitEpisode_)?
 * A dated key is the start of a replay episode; 'D live' is a stop break the live quote shows after the bar D that the
 * bars do not record yet — it is the FIRST stop episode the replay records after D, so when the bars catch up and the
 * key becomes that episode's date it is the same episode, not a later one. */
function dp2EpisodeIsLater_(ep, prev, x) {
  if (!ep || !prev || ep === prev) return false;
  var re = /^(\d{4}-\d{2}-\d{2}) live$/, mp = re.exec(prev), me = re.exec(ep);
  var pd = mp ? mp[1] : prev, ed = me ? me[1] : ep;
  if (!(ed > pd)) return false;
  if (mp && !me) {
    var hh = (x && x.hits) || [];
    for (var i = 0; i < hh.length; i++) { if (hh[i].date > pd) return hh[i].date !== ed; }
  }
  return true;
}
/* v1.2.16: the SELL alert decision for one lot — st = its state (last alert signal / time / episode), it = the item.
 * Sent when the signal alerts and: no earlier sell alert, the cooldown has passed, or the episode is a later one. */
function dp2SellAlertDue_(st, it, now, cooldown) {
  if (!it || !it.sig || !it.sig.alert) return false;
  var prevSell = /^(STOP_HIT|SELL_NOW|EXIT_LATCHED)$/.test(dp2Str_(st && st.lastAlertSignal));
  if (!prevSell || !st.lastAlertAt || now - st.lastAlertAt >= cooldown) return true;
  return dp2EpisodeIsLater_(dp2ExitEpisode_(it), st.lastAlertEpisode || '', it.x);
}
/* v1.2.15: the exit EPISODE a sell signal belongs to — the latched date, else the start of the current stop / momentum
 * episode from the replay, else the bar date. Two sell codes about the same episode are the same alert. */
function dp2ExitEpisode_(it) {
  var s = it.sig, x = it.x;
  if (s.code === 'EXIT_LATCHED' && s.latched && s.latched.date) return s.latched.date;
  if (!x) return '';
  if (s.code === 'SELL_NOW') { var mm = x.moms || []; return mm.length ? mm[mm.length - 1].date : (x.lastDate || ''); }
  if (s.code === 'STOP_HIT') {
    // the live quote may break the stop before the bar shows it: that is a NEW episode dated by the last bar + ' live'
    var hh = x.hits || [];
    return (x.hitNow && hh.length) ? hh[hh.length - 1].date : ((x.lastDate || '') + ' live');
  }
  return x.lastDate || '';
}
function dp2ExitLine_(it, fx) {
  var x = it.x, s = it.sig;
  // v1.2.10 (review finding): x is null when the lot has no usable price history (ENGINE_NA); every reference below
  // must survive that, or one rotation candidate without bars would abort the whole e-mail.
  var lastPx = x ? x.last : (s.last !== null && s.last !== undefined ? s.last : null);
  var pnl = (lastPx !== null && it.qty && it.entry) ? (lastPx - it.entry) * it.qty * (it.fx || fx) : null;
  var why = '';
  if (s.code === 'STOP_HIT' && x.rule === 'fixed') why = 'last ' + dp2Fmt_(x.last, 2) + ' is at or below the fixed stop ' + dp2Fmt_(x.stop, 2) + ' (' + DP2X.FIXED_STOP_PCT + '% under the entry ' + dp2Fmt_(x.entry, 2) + ').';   // v1.2.35
  else if (s.code === 'STOP_HIT') why = 'last ' + dp2Fmt_(x.last, 2) + ' is at or below the dynamic stop ' + dp2Fmt_(x.stop, 2) + ' (highest close ' + dp2Fmt_(x.hi, 2) + ', ' + x.trailMult + ' × ATR ' + dp2Fmt_(x.atr, 2) + ' under it' + (x.beLocked ? ', breakeven locked' : '') + ').';
  else if (s.code === 'SELL_NOW') why = 'in profit, close ' + dp2Fmt_(x.last, 2) + ' is below the 10-day average ' + dp2Fmt_(x.sma, 2) + ' after giving back ' + dp2Fmt_((x.hi - x.last) / x.atr, 1) + ' ATR from the high ' + dp2Fmt_(x.hi, 2) + ' (the move at the high was ' + dp2RFmt_(x.gainR) + ').';
  else if (s.code === 'STOP_NEAR') why = 'last ' + dp2Fmt_(x.last, 2) + ' is only ' + dp2PctPlain_(s.dist, 1) + ' above the dynamic stop ' + dp2Fmt_(x.stop, 2) + ' (highest close ' + dp2Fmt_(x.hi, 2) + ', ATR ' + dp2Fmt_(x.atr, 2) + ')' + (it.brokerStop ? '; the fixed broker stop ' + dp2Fmt_(it.brokerStop, 2) + ' is ' + dp2Pct_((it.brokerStop / x.last - 1) * 100, 1) + ' away.' : '; no working broker stop is listed.');
  else if (s.code === 'RAISE_STOP') why = 'the ' + (x.rule === 'fixed' ? 'fixed ' + DP2X.FIXED_STOP_PCT + '% rule' : 'trailing rule') + ' puts the stop at ' + dp2Fmt_(x.stop, 2) + ' (highest close ' + dp2Fmt_(x.hi, 2) + ', ' + dp2RFmt_(x.gainR) + ' at the high); the working broker stop is ' + dp2Fmt_(it.brokerStop, 2) + '.';
  else if (s.code === 'NO_BROKER_STOP') why = 'no working stop order is listed in _IBKR_Orders; the rule\'s stop is ' + dp2Fmt_(x.stop, 2) + '.';
  else if (s.code === 'STOP_PARTIAL') why = 'the active stop covers only part of the lot (' + dp2Fmt_(s.uncovered) + ' sh unprotected); the rule\'s stop is ' + dp2Fmt_(x.stop, 2) + '.';
  else if (s.code === 'EXIT_LATCHED') why = 'the rule exited this lot on ' + s.latched.text + ' and the position is still open; the alert for that day was never acted on, and a later recovery does not reinstate the trade. Today: last ' + dp2Fmt_(x.last, 2) + ', ' + (x.rule === 'fixed' ? 'fixed' : 'trailing') + ' stop ' + dp2Fmt_(x.stop, 2) + '.';
  else why = s.text;
  if (s.staleBars) why += ' PRICE HISTORY IS STALE (fetch failed; cached bars) — the engine ran on the cockpit quote; confirm the live price before any order.';
  // v1.2.3 (review finding): the action is specific to the signal code — a stop instruction only for RAISE_STOP /
  // NO_BROKER_STOP; HOLD-type codes never say "raise" to a lower level; a rotation-only mail carries the switch action.
  var action = null;
  var trailTxt = (x && x.rule === 'fixed') ? ' (a fixed stop: no trailing order).' : ' — or a trailing stop order, trail amount ' + (x ? dp2Fmt_(x.trailMult * x.atr, 2) + ' (' + x.trailMult + ' × ATR)' : 'n/a') + '.';
  if (s.code === 'STOP_HIT' || s.code === 'SELL_NOW') action = 'Sell now (market, or a limit no lower than ' + dp2Fmt_(x.last - 0.25 * x.atr, 2) + ').';
  else if (s.code === 'EXIT_LATCHED') action = 'Sell now (market, or a limit no lower than ' + dp2Fmt_(x.last - 0.25 * x.atr, 2) + ') — or, to hold by decision, acknowledge the ' + s.latched.date + ' exit (📊 Decision v2 ▸ ✅ Acknowledge rule exit); the ' + (x.rule === 'fixed' ? 'fixed' : 'trailing') + ' stop ' + dp2Fmt_(x.stop, 2) + ' then governs and must be working at the broker.';
  else if (s.code === 'STOP_NEAR') action = 'Decide now: pre-empt at ' + dp2Fmt_(x.last, 2) + ', or let the dynamic stop ' + dp2Fmt_(x.stop, 2) + ' decide — and make sure a broker stop at least that high is working.';
  else if (s.code === 'RAISE_STOP') action = 'Raise the IBKR stop from ' + dp2Fmt_(it.brokerStop, 2) + ' to ' + dp2Fmt_(x.stop, 2) + trailTxt;
  else if (s.code === 'NO_BROKER_STOP') action = 'Place a stop at ' + dp2Fmt_(x.stop, 2) + (s.lotOfMany && s.lotShares ? ' for this lot\'s ' + dp2Fmt_(s.lotShares) + ' sh' : '') + ' (no working stop is listed' + (s.lotOfMany ? ' for this lot' : '') + ')' + trailTxt;
  else if (s.code === 'STOP_PARTIAL') action = 'Place a stop for the uncovered ' + dp2Fmt_(s.uncovered) + ' sh at ' + dp2Fmt_(x.stop, 2) + (it.brokerStop && x.stop >= it.brokerStop * (1 + DP2X.RAISE_MIN_PCT / 100) ? ', and raise the existing stop from ' + dp2Fmt_(it.brokerStop, 2) + ' to ' + dp2Fmt_(x.stop, 2) : '') + trailTxt;
  else if (s.code === 'TP_WATCH') action = 'No stop change. The broker take-profit ' + dp2Fmt_(it.brokerTp, 2) + ' is close: keep it to bank the gain, or cancel it to ' + (x.rule === 'fixed' ? 'hold to the time stop (fixed stop ' + dp2Fmt_(x.stop, 2) + ').' : 'let the trail (' + dp2Fmt_(x.stop, 2) + ') run the winner.');
  else if (s.code === 'HOLD_BROKER_UNKNOWN') action = 'No stop change from this page — the broker orders are unknown here; confirm at the broker that a stop at or above ' + (x ? dp2Fmt_(x.stop, 2) : 'the rule\'s level') + ' is working.';
  else if (s.code === 'HOLD' || s.code === 'HOLD_BE') action = 'No stop change — the working broker stop ' + (it.brokerStop && x ? dp2Fmt_(it.brokerStop, 2) + ' is at or above the rule\'s ' + dp2Fmt_(x.stop, 2) : 'is where the rule puts it') + '; keep it. Never lower a stop.';
  else action = s.text + ' — no stop change.';
  // v1.2.10 (review finding): on STALE bars no liquidation instruction leaves this page — verification wording only.
  if (s.staleBars) action = 'VERIFY ONLY — the price history is stale (fetch failed; cached bars to ' + (x ? x.lastDate : 'n/a') + '), so this signal was computed on the cockpit quote ' + dp2Fmt_(lastPx, 2) + '. Check the live price and the working stop at the broker; no sale or stop change is instructed by this message. The next successful fetch re-evaluates the rule.';
  if (it.finalOn || it.finalTodo) {   // v1.4.0 [ONE-DECISION]: a final SELL - the Today Action Plan's instruction, the v2 rule as analysis; v1.4.18: with the final decisions on never this page's own instruction
    why = 'v2 rule (analysis): ' + why;
    action = (it.finalTodo ? 'FINAL DECISION SELL (Today Action Plan): ' + it.finalTodo : 'NO INSTRUCTION in this message.') + ' Follow the Today_Action_Plan page; the v2 rule above is analysis.';
  }
  if (it.rotation && it.rotation.plan) {
    var rp = it.rotation.plan, rr = rp.rotation;
    var rtxt = ' SWITCH (research): ' + rr.action.toLowerCase() + ' ' + dp2Fmt_(rr.proceeds) + ' SAR to fund ' + rp.sym + ' — ' + (rp.basis === '3m' ? 'plan 3M' : 'engine 12M') + ' ' + dp2PctPlain_(rp.oppRoi, 1) + ' vs this holding ' + dp2PctPlain_(rr.roi, 1) + ' (edge +' + dp2Fmt_(rr.edge, 1) + ' pp after ' + (rp.cost !== undefined ? rp.cost : DP2A.ROT_COST_PCT) + '% cost).';
    why += rtxt;
    var switchAct = 'SWITCH (research): ' + rr.action.toLowerCase() + ' ' + it.symbol + ' ' + dp2Fmt_(rr.proceeds) + ' SAR to fund ' + rp.sym + ' when the feed is released — the engine will carry the same plan. Research only; no order is placed by this page.';
    if (s.staleBars) action += ' ' + switchAct;
    else if (s.code === 'STOP_HIT' || s.code === 'SELL_NOW' || s.code === 'EXIT_LATCHED' || s.code === 'STOP_NEAR' || s.code === 'RAISE_STOP' || s.code === 'NO_BROKER_STOP' || s.code === 'STOP_PARTIAL' || s.code === 'TP_WATCH') action += ' Then: ' + switchAct;   // v1.2.14: a latched exit's sell instruction leads, the switch follows
    else action = switchAct + ' Stop: ' + action;
  }
  return { head: it.symbol + ' — ' + (it.name || '') + ' · ' + dp2Fmt_(it.qty) + ' × ' + dp2Fmt_(it.entry, 2) + ' → last ' + dp2Fmt_(lastPx, 2) + (pnl !== null ? ' (' + dp2Signed_(pnl) + ' SAR unrealized)' : '') + (x ? '' : ' · no price history'), signal: s.text + (it.rotation ? ' · SWITCH candidate' : ''), why: why, action: action };
}
function dp2ExitSendMail_(items, fx, to, fin) {   // v1.4.18: fin = the final decisions of the build
  var told = {}, once = function (list) {   // v1.4.18: a security once in the subject, whatever its lots are called
    var had = {}; return !(fin && fin.on) ? list : list.filter(function (it) { var k = dp2SecKey_(it.symbol) || it.symbol, is = had.hasOwnProperty(k); had[k] = true; return !is; });
  };
  if (!to) throw new Error('no recipient — set Script Property ' + DP2X.PROP_ALERT_TO);
  var sells = items.filter(function (it) { return it.sig.alert; });
  var subject = 'TFB exit alert' + (sells.some(function (it) { return dp2Str_(it.finalTodo).indexOf(DP2_FIN_VERIFY) === 0; }) ? ' (verify at IBKR first)' : (sells.some(function (it) { return dp2Str_(it.finalTodo).indexOf(DP2_FIN_VERIFY_HOME) === 0; }) ? ' (verify the shares held first)' : '')) + ' — ' + (sells.length ? once(sells).map(function (it) { return it.symbol + ' ' + (it.sig.code === 'STOP_HIT' ? 'STOP HIT' : (it.sig.code === 'EXIT_LATCHED' ? 'RULE EXIT ' + it.sig.latched.date + ' not acted' : 'SELL NOW')); }).join(', ') : items.map(function (it) { return it.symbol + ' ' + (it.sig.staleBars ? 'stale bars — verify' : (it.rotation ? 'switch candidate' : (it.sig.code === 'STOP_NEAR' ? 'stop near' : (it.sig.code === 'NO_BROKER_STOP' ? 'no broker stop' : (it.sig.code === 'STOP_PARTIAL' ? 'stop covers part of the lot' : (it.sig.code === 'RAISE_STOP' ? 'raise stop' : 'advisory')))))); }).join(', ')) + ' · ' + dp2Today_();
  var text = [], html = ['<div style="font-family:Arial,sans-serif;font-size:13px;color:#14202b">', '<p><b>Decision Pages v2 ' + DP2_VERSION + '</b> · dynamic exit signals · ' + dp2Today_() + ' Riyadh</p>'];
  for (var i = 0; i < items.length; i++) {
    var L = dp2ExitLine_(items[i], fx), pos = dp2SecKey_(items[i].symbol) || items[i].symbol;
    if (items[i].finalOn && told[pos]) L.action = 'See the single instruction above for this security (' + told[pos] + '). Do not repeat it for this lot.';   // v1.4.18
    told[pos] = told[pos] || items[i].symbol;
    var red = items[i].sig.alert;
    text.push(L.head, '  SIGNAL: ' + L.signal, '  WHY: ' + L.why, '  DO: ' + L.action, '');
    html.push('<div style="border:1px solid #d5dde7;border-left:6px solid ' + (red ? '#b42318' : '#8a5a00') + ';padding:8px 12px;margin:8px 0">',
      '<div style="font-weight:bold">' + L.head + '</div>',
      '<div style="margin-top:4px"><span style="background:' + (red ? '#b42318' : '#fff4e5') + ';color:' + (red ? '#fff' : '#8a5a00') + ';padding:2px 8px;font-weight:bold">' + L.signal + '</span></div>',
      '<div style="margin-top:6px;color:#4a5a6b">Why: ' + L.why + '</div>',
      '<div style="margin-top:4px"><b>Do:</b> ' + L.action + '</div></div>');
  }
  var foot = (dp2StopRule_() ? 'Lots entered from ' + dp2StopRule_().from + ': a fixed stop ' + DP2X.FIXED_STOP_PCT + '% under the entry and a time stop after ' + DP2X.TIME_STOP_SESSIONS + ' sessions. Older lots: ' : '') + 'Rule: initial stop entry − 2 × ATR14; breakeven lock after +1R; trail 2 × ATR under the highest close (1.5 × ATR after +2R); profit protection when a profitable name closes below its 10-day average after giving back ≥ 1 ATR. Prices: daily bars + last from the chart API (may lag the tape by minutes). This page placed no order — act at the broker. Pause: Today ▸ 🔔 Dynamic Exits — alerts on/off.';
  text.push(foot);
  html.push('<p style="font-size:11px;color:#898781">' + foot + '</p></div>');
  if (fin && fin.on && !dp2FinStill_(fin)) throw new Error('held back: the decisions changed or ended since this build');   // v1.4.18 [FEED-GUARD]: right before the sending; no cooldown is used up
  MailApp.sendEmail({ to: to, subject: subject, body: text.join('\n'), htmlBody: html.join('') });
}
function dp2ExitStatus() {
  var sh = dp2Sheet_(DP2X.SHEET_STATE, false);
  var lines = ['Dynamic exits · ' + DP2_VERSION, 'alerts ' + (dp2ExitAlertsEnabled_() ? 'ON' : 'OFF') + ' → ' + (dp2ExitAlertTo_() || '(no recipient)'), 'cooldown ' + DP2X.COOLDOWN_H + ' h · rule 2×ATR / BE after +1R / trail 2×ATR (1.5×ATR after +2R) / SMA10 profit protection', ''];
  if (!sh || sh.getLastRow() < 2) lines.push('No state yet — run Build Portfolio_Decision_v2 first.');
  else {
    var vals = sh.getRange(2, 1, sh.getLastRow() - 1, DP2X_STATE_HDR_.length).getValues();
    for (var i = 0; i < vals.length; i++) {
      if (!dp2Str_(vals[i][0])) continue;
      lines.push(dp2Str_(vals[i][0]) + ' · ' + dp2Str_(vals[i][13]) + ' · last ' + dp2Fmt_(dp2Num_(vals[i][10]), 2) + ' · dyn stop ' + dp2Fmt_(dp2Num_(vals[i][11]), 2) + ' · high ' + dp2Fmt_(dp2Num_(vals[i][7]), 2) + ' · ATR ' + dp2Fmt_(dp2Num_(vals[i][8]), 2) + ' · since ' + dp2Str_(vals[i][14]) + (dp2Str_(vals[i][15]) ? ' · last alert ' + dp2Str_(vals[i][15]) : '') + ' · bars ' + dp2Str_(vals[i][18]) + ' (' + dp2Str_(vals[i][19]) + ')');
    }
    lines.push('', 'Updated ' + dp2Str_(vals[0][20]));
  }
  var msg = lines.join('\n');
  dp2Notify_(msg);
  return msg;
}
function dp2ExitTestAlert() {
  var to = dp2ExitAlertTo_();
  var msg;
  try {
    if (!to) throw new Error('no recipient — set Script Property ' + DP2X.PROP_ALERT_TO);
    MailApp.sendEmail({ to: to, subject: 'TFB exit alert — TEST · ' + dp2Today_(), body: 'This is a test of the Decision Pages v2 ' + DP2_VERSION + ' exit alerts. Alerts are ' + (dp2ExitAlertsEnabled_() ? 'ON' : 'OFF') + '. Real alerts go out from Build Portfolio_Decision_v2 / the hourly trigger when a holding shows SELL NOW, and at most once a day for advisories (stop near, raise the broker stop, no working stop).' });
    msg = 'Test alert sent to ' + to + ' (remaining daily quota ' + MailApp.getRemainingDailyQuota() + ').';
  } catch (e) { msg = 'Test alert FAILED: ' + String(e && e.message || e); }
  dp2Notify_(msg);
  return msg;
}
function dp2ExitAlertsToggle() {
  var on = dp2ExitAlertsEnabled_();
  try { PropertiesService.getScriptProperties().setProperty(DP2X.PROP_ALERTS, on ? 'off' : 'on'); } catch (e) {}
  var msg = 'Dynamic exit e-mail alerts are now ' + (on ? 'OFF' : 'ON') + ' (Script Property ' + DP2X.PROP_ALERTS + '). The Exit signal chips on Portfolio_Decision_v2 keep updating either way.';
  dp2Notify_(msg);
  return !on;
}
/* v1.2.5: acknowledged rule exits — Script Property DP2_EXIT_ACK = JSON { '<lot key>': 'yyyy-MM-dd' }; v1.2.13: keyed by LOT
 * (symbol@entry), e.g. { 'CWBC.US@2026-09-10': '2026-10-14' }; a bare-symbol key is honoured only for a symbol held in one lot. */
function dp2ExitAckMap_() { var v = dp2Prop_(DP2X.PROP_EXIT_ACK); if (!v) return {}; try { var o = JSON.parse(v); return (o && typeof o === 'object') ? o : {}; } catch (e) { return {}; } }
function dp2ExitAckSet_(symbol, date) {
  var m = dp2ExitAckMap_(); if (date) m[symbol] = date; else delete m[symbol];
  try { PropertiesService.getScriptProperties().setProperty(DP2X.PROP_EXIT_ACK, JSON.stringify(m)); } catch (e) {}
  return m;
}
function dp2ExitAckLatched() {
  var ui = null; try { ui = SpreadsheetApp.getUi(); } catch (e) {}
  var st = dp2ExitStateRead_(), latched = [], k;
  for (k in st) { if (st.hasOwnProperty(k) && st[k].signal === 'EXIT_LATCHED') { var dm = /rule exit (\d{4}-\d{2}-\d{2})/.exec(st[k].text || ''); latched.push({ key: k, symbol: st[k].symbol || k, date: st[k].latched || (dm ? dm[1] : '') }); } }   // v1.2.13: one entry per LOT
  var ack = dp2ExitAckMap_();
  var cur = Object.keys(ack).map(function (s2) { return s2 + ' (' + ack[s2] + ')'; }).join(', ') || 'none';
  if (!latched.length) {
    var msg0 = 'No latched rule exit on the last build. Acknowledged so far: ' + cur + '. Type a symbol to clear its acknowledgement, or Cancel.';
    if (!ui) { Logger.log(msg0); return null; }
    var r0 = ui.prompt('Decision Pages v2 — rule exits', msg0, ui.ButtonSet.OK_CANCEL);
    if (r0.getSelectedButton() !== ui.Button.OK) return null;
    var c0 = dp2Str_(r0.getResponseText()).trim().toUpperCase();
    if (c0) { dp2ExitAckSet_(c0, null); ui.alert('Decision Pages v2', 'Acknowledgement cleared for ' + c0 + '. Refresh Portfolio_Decision_v2.', ui.ButtonSet.OK); }
    return c0 || null;
  }
  var list = latched.map(function (x) { return x.key + ' (exit ' + (x.date || 'date n/a') + ')'; }).join(', ');
  var msg = 'Latched rule exits (one per lot): ' + list + '.\nAcknowledged so far: ' + cur + '.\n\nType ONE lot key exactly as listed (a bare symbol is accepted only when that symbol has a single latched lot) to acknowledge its exit and hold by decision (the signal becomes an advisory and the trailing stop governs). This is your decision, recorded in Script Property ' + DP2X.PROP_EXIT_ACK + '.';
  if (!ui) { Logger.log(msg); return null; }
  var r = ui.prompt('Decision Pages v2 — acknowledge rule exit', msg, ui.ButtonSet.OK_CANCEL);
  if (r.getSelectedButton() !== ui.Button.OK) return null;
  var typed = dp2Str_(r.getResponseText()).trim().toUpperCase(); if (!typed) return null;
  var hit = null, matches = [];
  for (var i = 0; i < latched.length; i++) { if (latched[i].key.toUpperCase() === typed) { hit = latched[i]; break; } if (latched[i].symbol.toUpperCase() === typed) matches.push(latched[i]); }
  if (!hit && matches.length === 1) hit = matches[0];
  if (!hit) { ui.alert('Decision Pages v2', matches.length > 1 ? typed + ' has ' + matches.length + ' latched lots — type the exact lot key (' + matches.map(function (m) { return m.key; }).join(', ') + ').' : typed + ' is not a latched exit on the last build.', ui.ButtonSet.OK); return null; }
  if (!hit.date) { ui.alert('Decision Pages v2', hit.key + ': the latched exit has no date in _DP2_Exit_State — refresh Portfolio_Decision_v2 first, then acknowledge.', ui.ButtonSet.OK); return null; }
  dp2ExitAckSet_(hit.key, hit.date);
  ui.alert('Decision Pages v2', hit.key + ': rule exit ' + (hit.date || '') + ' acknowledged — refresh Portfolio_Decision_v2 to see the advisory state.', ui.ButtonSet.OK);
  return hit.symbol;
}
function dp2FixtureBars_(f) { var out = []; for (var i = 0; i < f.t.length; i++) out.push({ date: f.t[i], o: f.o[i], h: f.h[i], l: f.l[i], c: f.c[i] }); return out; }

/* ========================================================= research allocation + rotation (v1.2.0) */
function dp2PctNum_(v) { var n = dp2Num_(v); if (n === null) return null; return Math.abs(n) < 1.5 ? n * 100 : n; }
/* PURE — mirror of opportunity_builder._conviction_weight: plan ROI % × risk multiplier × reliability factor, tilted. */
function dp2ConvWeight_(roiPct, risk, rel, tilt, reqRoi) {
  var roi = (roiPct !== null && roiPct !== undefined && isFinite(roiPct) && roiPct > 0) ? roiPct : (reqRoi > 0 ? reqRoi : DP2A.REQUIRED_ROI_PCT);   // v1.2.20: the panel's Required ROI %
  var rm = DP2A.RISK_MULT.hasOwnProperty(risk) ? DP2A.RISK_MULT[risk] : DP2A.RISK_DEFAULT;
  var relm = (rel !== null && rel !== undefined && isFinite(rel)) ? Math.min(1, Math.max(DP2A.REL_MIN, rel / 100)) : DP2A.REL_MIN;
  var base = roi * rm * relm;
  var t = (tilt === undefined || tilt === null) ? DP2A.TILT : tilt;
  if (base <= 0) return 0;
  return t === 0 ? 1 : Math.pow(base, t);
}
/* PURE — mirror of opportunity_builder._conviction_targets (water-filling with per-seat cap and minimum ticket). */
/* v1.2.18: venue floors = the engine's _VENUE_COSTS floor_sar (raise the operator floor when TFB_OPP_VENUE_FLOORS is on). */
var DP2_VENUE_FLOOR_SAR_ = { '': 5000, '.US': 5000, '.SR': 4000, '.T': 13200, '.KL': 45000, '.HK': 27200, '.L': 27700,
  '.PA': 24500, '.AS': 24500, '.BR': 24500, '.DE': 24500, '.MI': 24500, '.MC': 24500, '.LS': 24500, '.VI': 24500,
  '.SW': 24200, '.TO': 15500, '.AX': 14100, '.OL': 20100, '.SI': 16700, '.MX': 11000 };   // = _VENUE_COSTS floor_sar (opportunity_builder v1.16.0+)
function dp2VenueFloor_(sym) {
  var s = dp2Str_(sym).trim().toUpperCase(), suf = s.indexOf('.') >= 0 ? '.' + s.split('.').pop() : '';
  return DP2_VENUE_FLOOR_SAR_.hasOwnProperty(suf) ? DP2_VENUE_FLOOR_SAR_[suf] : null;
}
/* v1.2.20 (review findings — tilt parity and the sector-cap denominator — and the class they belong to): this page
 * re-implements the engine's sizing and funding, so EVERY production setting on that path must be mirrored, or no
 * switch is planned. One Script Property carries them all: DP2_ENGINE_ENV = the TFB_OPP_* / TFB_T10_* variables of the
 * Render service as KEY=VALUE lines (or one JSON object). A key that is absent is unset in production — the engine
 * default — so the paste is the whole configuration by construction; lines that are not TFB_OPP_/TFB_T10_ are ignored
 * (never paste secrets). Parsing follows the engine's readers (_env_str: blank = default; _env_float / _env_int /
 * _env_flag01 / the default-ON kill switches). A Top_10 panel row the route maps onto a criterion (Max Weight %,
 * Min Ticket SAR, Lot Size, Required ROI %) wins over the ENV, as make_criteria. Switches are planned only when
 * (1) the paste is present, (2) every sizing/funding setting it carries is modelled here or sits at its engine default,
 * (3) production's engine (Top_10 status "builder vX") is recent enough for the rules in use, (4) the funding layer is
 * on. Otherwise the plans are withheld and the page says which condition failed. */
var DP2_GICS_SECTOR_ = { 'Basic Materials': 'Materials', 'Healthcare': 'Health Care', 'Consumer Cyclical': 'Consumer Discretionary',
  'Consumer Defensive': 'Consumer Staples', 'Technology': 'Information Technology', 'Financial Services': 'Financials' };   // = core.sectors.YAHOO_TO_GICS_SECTOR
var DP2_DEFAULT_VENUE_LOTS_ = { T: 100, SI: 100, KL: 100 };                                   // = _DEFAULT_VENUE_LOTS
var DP2_DEFAULT_SYNTHETIC_ = ['phaseiisynthetic'];                                            // = _DEFAULT_SYNTHETIC_SOURCES, normalized (_norm_token)
var DP2_DEGRADED_WARN_ = ['rank_skipped_low_trust', 'momentum_only_fallback'];                // = _ROTATION_DEGRADED_TOKENS
var DP2_ENGINE_NEED_ = { base: '1.26.0', conviction: '1.27.3', plan3m: '1.27.1' };            // engine versions whose rules this page mirrors
// sizing / funding settings this page does NOT model: switches are withheld unless they sit at the engine default
var DP2_ENV_UNMODELLED_ = [
  { k: 'TFB_OPP_ROTATION_FLOOR_GUARD', def: 'on', isDef: function (v) { return !/^(0|false|off|no)$/.test(v); } },
  { k: 'TFB_OPP_HELD_TARGET_NO_NEW_MONEY', def: 'off', isDef: function (v) { return !/^(1|true|yes|on)$/.test(v); } },
  { k: 'TFB_OPP_FUNDING_SETTLED_ONLY', def: 'off', isDef: function (v) { return !/^(1|true|yes|on)$/.test(v); } },
  { k: 'TFB_T10_PRICE_XCHECK', def: 'off / observe', isDef: function (v) { return v !== 'enforce'; } }
];
var DP2_NUM_RE_ = /^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$/;
function dp2Int_(x) { return x < 0 ? Math.ceil(x) : Math.floor(x); }   // Python int() on a float
function dp2NormToken_(s) { return dp2Str_(s).toLowerCase().replace(/[^a-z0-9]/g, ''); }   // _norm_token
function dp2VerCmp_(a, b) { var x = dp2Str_(a).split('.'), y = dp2Str_(b).split('.'); for (var i = 0; i < 3; i++) { var d = (parseInt(x[i], 10) || 0) - (parseInt(y[i], 10) || 0); if (d) return d < 0 ? -1 : 1; } return 0; }
function dp2EngineEnv_() {
  var raw = dp2Str_(dp2Prop_(DP2X.PROP_ENGINE_ENV));
  var out = { present: false, map: {}, keys: [], ignored: 0 };
  if (!raw.trim()) return out;
  out.present = true;
  var put = function (k, v) {
    k = dp2Str_(k).trim().replace(/^export\s+/i, '').toUpperCase();
    if (!/^TFB_(OPP|T10)_[A-Z0-9_]+$/.test(k)) { out.ignored++; return; }
    v = dp2Str_(v).trim(); var q = /^(['"])([\s\S]*)\1$/.exec(v); if (q) v = q[2].trim();
    if (!out.map.hasOwnProperty(k)) out.keys.push(k);
    out.map[k] = v;
  };
  var obj = null;
  if (/^\s*\{/.test(raw)) { try { obj = JSON.parse(raw); } catch (eJ) { obj = null; } }
  if (obj && typeof obj === 'object') { for (var k in obj) if (obj.hasOwnProperty(k)) put(k, obj[k]); return out; }
  var lines = raw.split(/\r?\n/);
  for (var i = 0; i < lines.length; i++) {
    var line = lines[i].trim(); if (!line || /^#/.test(line)) continue;
    var m = /^([A-Za-z_][A-Za-z0-9_ ]*?)\s*[=:]\s*([\s\S]*)$/.exec(line);
    if (m) put(m[1], m[2]); else out.ignored++;
  }
  return out;
}
/* The Top_10 control-panel rows the route maps onto a sizing criterion (_opp_criteria_from_body → make_criteria). */
function dp2PanelCriteria_(t) {
  var pnl = (t && t.panel) || {}, out = {};
  var alias = { maxweightpct: 'max_weight_pct', maxweight: 'max_weight_pct', lotsize: 'lot_size', requiredroi: 'required_roi_pct', requiredroipct: 'required_roi_pct' };
  for (var k in pnl) {
    if (!pnl.hasOwnProperty(k)) continue;
    var tok = dp2Str_(k).trim().replace(/^t10:\s*/i, ''), compact = tok.toLowerCase().replace(/[^a-z0-9]+/g, '');
    var key = alias[compact] || tok.toLowerCase().replace(/[^a-z0-9]+/g, '_').replace(/^_+|_+$/g, '');
    if (key !== 'max_weight_pct' && key !== 'min_ticket_sar' && key !== 'lot_size' && key !== 'required_roi_pct' && key !== 'pf_max_sector_pct') continue;
    var v = dp2Num_(pnl[k]); if (v !== null) out[key] = key === 'lot_size' ? dp2Int_(v) : v;
  }
  return out;
}
/* v1.2.22: the last completed cockpit run's status line as _Status records it (row 'Top_10_Investments', Message). */
var DP2_T10_STATUS_MEMO_ = null;
function dp2T10StatusMsg_() {
  if (DP2_T10_STATUS_MEMO_ !== null) return DP2_T10_STATUS_MEMO_;
  var msg = '';
  try { var sh = dp2Sheet_(DP2.SRC_STATUS, false); if (sh && sh.getLastRow() > 1) { var v = sh.getRange(1, 1, Math.min(sh.getLastRow(), 40), 4).getValues(); for (var i = 0; i < v.length; i++) { if (dp2Str_(v[i][0]).trim() === 'Top_10_Investments') { msg = dp2Str_(v[i][3]); break; } } } } catch (eS) { msg = ''; }
  DP2_T10_STATUS_MEMO_ = msg;
  return msg;
}
function dp2ProdConfig_(t) {
  var env = dp2EngineEnv_(), M = env.map;
  var raw = function (k) { return M.hasOwnProperty(k) ? dp2Str_(M[k]).trim() : ''; };
  var low = function (k) { return raw(k).toLowerCase(); };
  var flt = function (k, d) { var v = raw(k); return (v !== '' && DP2_NUM_RE_.test(v)) ? Number(v) : d; };                       // _env_float
  var nonneg = function (k, d) { var v = raw(k); if (v === '' || !DP2_NUM_RE_.test(v)) return d; var x = Number(v); return x >= 0 ? x : d; };   // _env_rotation_*
  var c = { known: env.present, envPresent: env.present, envKeys: env.keys.slice(), envIgnored: env.ignored, unmodelled: [], issues: [] };
  var pc = dp2PanelCriteria_(t);
  // sizing (_select_and_size, _size_one, _conviction_targets)
  c.sizingMode = low('TFB_OPP_SIZING_MODE') === 'conviction' ? 'conviction' : 'cap';
  var tr = raw('TFB_OPP_SIZING_TILT'), tn = tr === '' ? 1 : (DP2_NUM_RE_.test(tr) ? Number(tr) : NaN);
  c.tilt = (isFinite(tn) && tn >= 0 && tn <= 3) ? tn : 1;
  c.maxWeightPct = pc.max_weight_pct !== undefined ? pc.max_weight_pct : flt('TFB_OPP_MAX_WEIGHT_PCT', DP2A.MAX_WEIGHT_PCT);
  c.capSource = pc.max_weight_pct !== undefined ? 'Top_10 panel' : (raw('TFB_OPP_MAX_WEIGHT_PCT') !== '' ? 'TFB_OPP_MAX_WEIGHT_PCT' : 'engine default');
  c.opFloor = env.present ? Math.max(0, pc.min_ticket_sar !== undefined ? pc.min_ticket_sar : flt('TFB_OPP_MIN_TICKET_SAR', 0)) : DP2A.MIN_TICKET_SAR;
  c.venueOn = env.present && /^(1|true|yes|on)$/.test(low('TFB_OPP_VENUE_FLOORS'));
  var lsRaw = raw('TFB_OPP_LOT_SIZE'), ls = pc.lot_size !== undefined ? pc.lot_size : ((lsRaw !== '' && DP2_NUM_RE_.test(lsRaw)) ? dp2Int_(Number(lsRaw)) : 1);
  c.lotSize = Math.max(1, ls);
  c.venueLots = {};
  var vl = raw('TFB_T10_VENUE_LOTS');
  if (vl.toLowerCase() === 'default') { for (var dl in DP2_DEFAULT_VENUE_LOTS_) if (DP2_DEFAULT_VENUE_LOTS_.hasOwnProperty(dl)) c.venueLots[dl] = DP2_DEFAULT_VENUE_LOTS_[dl]; }
  else if (vl) { vl.replace(/;/g, ',').split(',').forEach(function (tok) { tok = tok.trim(); var ix = tok.indexOf(':'); if (ix < 0) return; var suf = tok.slice(0, ix).trim().toUpperCase().replace(/^\.+/, ''), val = tok.slice(ix + 1).trim(); if (!DP2_NUM_RE_.test(val)) return; var lot = dp2Int_(Number(val)); if (suf && lot > 1) c.venueLots[suf] = lot; }); }
  c.entryHigh = /^(1|true|yes|on)$/.test(low('TFB_OPP_SIZE_AT_ENTRY_HIGH'));
  var scb = low('TFB_OPP_SECTOR_CAP_BASIS') || 'budget';
  c.sectorBasis = (scb === 'budget' || scb === 'legacy' || scb === 'pd') ? scb : 'budget';
  c.pfMaxSectorPct = pc.pf_max_sector_pct !== undefined ? pc.pf_max_sector_pct : flt('TFB_OPP_PF_MAX_SECTOR_PCT', 30);
  var sn = low('TFB_OPP_SECTOR_NORMALIZE'); c.sectorNormalize = sn === '' ? true : /^(1|true|yes|on|enabled|enable)$/.test(sn);
  var rr = pc.required_roi_pct !== undefined ? pc.required_roi_pct : DP2A.REQUIRED_ROI_PCT; c.requiredRoiPct = rr > 0 ? rr : 1;
  // funding layer (build_opportunity_payload → _funding_plans → _rotation_pick)
  c.fundingPlan = !/^(0|false|off|no)$/.test(low('TFB_OPP_FUNDING_PLAN'));
  c.rotBasis = low('TFB_OPP_ROTATION_BASIS') === 'plan3m' ? 'plan3m' : '12m';
  var rot = dp2RotParamsDefault_();
  rot.edge12 = nonneg('TFB_OPP_ROTATION_EDGE_PP', DP2A.ROT_EDGE_PP_12M); rot.edge3 = nonneg('TFB_OPP_ROTATION_EDGE_PP_3M', DP2A.ROT_EDGE_PP_3M);
  rot.cost = nonneg('TFB_OPP_ROTATION_COST_PCT', DP2A.ROT_COST_PCT); rot.minHeld = nonneg('TFB_OPP_ROTATION_MIN_HELD_DAYS', DP2A.ROT_MIN_HELD_DAYS);
  rot.tp1Prox = nonneg('TFB_OPP_ROTATION_TP1_PROXIMITY_PCT', DP2A.ROT_TP1_PROX_PCT);
  var exr = raw('TFB_OPP_ROTATION_EXCLUDE');
  rot.exclude = (exr === '' ? DP2A.ROT_EXCLUDE.join(',') : exr).toUpperCase().replace(/;/g, ',').split(',').map(function (x) { return x.trim(); }).filter(function (x) { return !!x; });
  var syn = raw('TFB_T10_SYNTHETIC_SOURCES').replace(/;/g, ',').split(',').map(dp2NormToken_).filter(function (x) { return !!x; });
  rot.synthetic = syn.length ? syn : DP2_DEFAULT_SYNTHETIC_.slice();
  rot.remnantFloor = c.opFloor;   // _funding_plans(floor_sar=_min_floor): the operator floor
  var tnr = raw('TFB_OPP_CAPITAL_CALL_TOPN'), tnv = (tnr !== '' && DP2_NUM_RE_.test(tnr)) ? dp2Int_(Number(tnr)) : 3; c.capitalCallTopN = tnv > 0 ? tnv : 3;   // _env_capital_call_topn
  rot.source = env.present ? 'DP2_ENGINE_ENV' : 'engine defaults';
  c.rot = rot;
  // what the page does not model
  for (var u = 0; u < DP2_ENV_UNMODELLED_.length; u++) { var U = DP2_ENV_UNMODELLED_[u], uv = low(U.k); if (uv !== '' && !U.isDef(uv)) c.unmodelled.push(U.k + '=' + raw(U.k) + ' (engine default ' + U.def + ')'); }
  // the production engine's version (Top_10 status line) against the rules in use
  // v1.2.22: a cockpit run still in progress shows 'status: running…' without the builder version — fall back to the
  // last completed run's line on _Status (row Top_10_Investments, Message)
  var mv = /builder v(\d+\.\d+\.\d+)/.exec(dp2Str_(t && t.status)) || /builder v(\d+\.\d+\.\d+)/.exec(dp2T10StatusMsg_()); c.engineVersion = mv ? mv[1] : '';
  var need = DP2_ENGINE_NEED_.base, why = 'the funding rules this page mirrors';
  if (c.sizingMode === 'conviction' && dp2VerCmp_(DP2_ENGINE_NEED_.conviction, need) > 0) { need = DP2_ENGINE_NEED_.conviction; why = 'conviction sizing (capital exhaustion and cap infeasibility, PR #803)'; }
  if (c.rotBasis === 'plan3m' && dp2VerCmp_(DP2_ENGINE_NEED_.plan3m, need) > 0) { need = DP2_ENGINE_NEED_.plan3m; why = 'the plan3m rotation basis'; }
  c.engineNeed = need;
  if (!env.present) c.issues.push('Script Property DP2_ENGINE_ENV is not set — paste the TFB_OPP_* and TFB_T10_* variables of the Render service as KEY=VALUE lines (no secrets)');
  if (!c.fundingPlan) c.issues.push('TFB_OPP_FUNDING_PLAN is off in production — the engine plans no funding');
  if (c.unmodelled.length) c.issues.push('production settings this page does not model: ' + c.unmodelled.join(', '));
  if (!c.engineVersion) c.issues.push('the production engine version is not on the Top_10 status line');
  else if (dp2VerCmp_(c.engineVersion, need) < 0) c.issues.push('production runs opportunity_builder ' + c.engineVersion + ', older than ' + need + ' needed for ' + why);
  c.planReady = c.issues.length === 0;
  c.floorFor = function (sym) {
    if (!c.envPresent) return { sar: DP2A.MIN_TICKET_SAR, src: 'research' };
    var f = c.opFloor, src = 'operator';
    if (c.venueOn) { var vf = dp2VenueFloor_(sym); if (vf && vf > f) { f = vf; src = 'venue'; } }
    return { sar: f, src: src };
  };
  c.venueLot = function (sym) { var s = dp2Str_(sym).trim().toUpperCase(); if (s.indexOf('.') < 0) return 0; return c.venueLots[s.split('.').pop()] || 0; };
  c.sector = function (s) { var x = dp2Str_(s).trim(); x = (c.sectorNormalize && DP2_GICS_SECTOR_.hasOwnProperty(x)) ? DP2_GICS_SECTOR_[x] : x; return x || 'Unknown'; };   // candidate / holding sector, as the engine
  c.canonMarket = !/^(0|false|no|off)$/.test(low('TFB_OPP_CANON_MARKET'));
  c.marketKey = function (m) { var x = dp2Str_(m); if (!c.canonMarket) return x; var parts = x.split('/').map(function (q) { return q.trim().toUpperCase(); }).filter(function (q) { return !!q; }); if (!parts.length) return x.trim().toUpperCase(); parts.sort(); return parts.join('/'); };   // _market_cap_key
  var vlTxt = Object.keys(c.venueLots).length ? Object.keys(c.venueLots).map(function (k) { return k + ':' + c.venueLots[k]; }).join(',') : 'off';
  c.summary = env.present
    ? 'DP2_ENGINE_ENV (' + env.keys.length + ' TFB settings' + (env.ignored ? ', ' + env.ignored + ' other lines ignored' : '') + '): mode ' + c.sizingMode + (c.sizingMode === 'conviction' ? ' (tilt ' + c.tilt + ')' : '') +
      ' · cap ' + c.maxWeightPct + '% (' + c.capSource + ') · minimum ticket ' + dp2Fmt_(c.opFloor) + ' SAR' + (c.venueOn ? ' + venue floors' : '') + ' · lots ' + (c.lotSize > 1 ? c.lotSize + ' / ' : '') + vlTxt +
      (c.entryHigh ? ' · sized at the entry high' : '') + ' · sector cap ' + c.pfMaxSectorPct + '% on the ' + c.sectorBasis + ' basis · rotation ' + (c.rotBasis === 'plan3m' ? 'plan 3M' : 'engine 12M') + ' ' + rot.edge12 + ' / ' + rot.edge3 + ' pp, cost ' + rot.cost + '%' +
      ' · engine ' + (c.engineVersion || '?') + (c.planReady ? '' : ' — SWITCHES WITHHELD: ' + c.issues.join('; '))
    : 'production configuration NOT mirrored (Script Property DP2_ENGINE_ENV unset) — research sizing on engine defaults with a ' + dp2Fmt_(DP2A.MIN_TICKET_SAR) + ' SAR research floor; rotation plans withheld';
  return c;
}
function dp2TicketPolicy_(t) { return dp2ProdConfig_(t); }   // v1.2.18/19 name, kept for callers

function dp2WaterFill_(weights, budget, cap, floor) {
  budget = Math.max(0, budget || 0); cap = Math.max(0, cap || 0); floor = Math.max(0, floor || 0);
  var active = {}, any = false, sym;
  for (sym in weights) if (weights.hasOwnProperty(sym)) { any = true; var w = Number(weights[sym]); if (isFinite(w) && w > 0) active[sym] = w; }
  if (!Object.keys(active).length && any) { for (sym in weights) if (weights.hasOwnProperty(sym)) active[sym] = 1; }
  if (budget <= 0 || cap <= 0 || !Object.keys(active).length) return {};
  while (Object.keys(active).length) {
    var targets = {}, pool = {}, left = budget, k;
    for (k in active) if (active.hasOwnProperty(k)) pool[k] = active[k];
    for (var guard = 0; guard <= Object.keys(active).length; guard++) {
      var total = 0; for (k in pool) if (pool.hasOwnProperty(k)) total += pool[k];
      if (total <= 0 || left <= 0 || !Object.keys(pool).length) break;
      var capped = []; for (k in pool) if (pool.hasOwnProperty(k) && left * pool[k] / total >= cap - 1e-9) capped.push(k);
      if (capped.length) { for (var c = 0; c < capped.length; c++) { targets[capped[c]] = cap; delete pool[capped[c]]; } left = budget; for (k in targets) if (targets.hasOwnProperty(k)) left -= targets[k]; continue; }
      for (k in pool) if (pool.hasOwnProperty(k)) targets[k] = left * pool[k] / total;
      break;
    }
    var below = []; for (k in targets) if (targets.hasOwnProperty(k) && targets[k] < floor - 1e-9) below.push(k);
    if (!below.length) { var out = {}; for (k in targets) if (targets.hasOwnProperty(k) && targets[k] > 0) out[k] = Math.round(targets[k] * 100) / 100; return out; }
    below.sort(function (a, b) { return (active[a] - active[b]) || (a < b ? -1 : 1); });
    delete active[below[0]];
  }
  return {};
}
/* FX to SAR for a seat currency: USD = the account rate, SAR = 1, GBX = GBP/100, otherwise the live cross via the
 * chart API (CCYSAR=X, cached like any bar series) and, as a last resort, an approximate table flagged 'approx'. */
var DP2A_FX_APPROX_ = { EUR: 4.35, GBP: 5.05, JPY: 0.0248, HKD: 0.482, CHF: 4.72, CAD: 2.72, AUD: 2.50, SGD: 2.90, NOK: 0.37, SEK: 0.39, DKK: 0.58, MXN: 0.20, CNY: 0.52, INR: 0.045 };
function dp2FxToSar_(ccy, fx) {
  var c = dp2Str_(ccy).trim().toUpperCase();
  if (!c || c === 'SAR') return { rate: 1, source: 'peg' };
  if (c === 'USD') return { rate: fx, source: 'account' };
  var pence = (c === 'GBX' || c === 'GBP');
  var base = pence ? 'GBP' : c;
  var live = null;
  try { var b = dp2LoadBars_([base + 'SAR=X']); var e = b[base + 'SAR=X']; if (e && !e.stale && e.last) live = e.last; else if (e && e.bars && e.bars.length) live = e.bars[e.bars.length - 1].c; } catch (eF) { live = null; }
  if (live) return { rate: pence && c === 'GBX' ? live / 100 : live, source: 'chart API' };
  if (DP2A_FX_APPROX_.hasOwnProperty(base)) return { rate: c === 'GBX' ? DP2A_FX_APPROX_[base] / 100 : DP2A_FX_APPROX_[base], source: 'approx' };
  return { rate: null, source: 'none' };
}
/* ========================================================= v1.2.31: seat classes and the sizing cohort */
/* v1.2.31: THE SEAT CLASSES THE COCKPIT'S OWN BOARD IMPLIES. 16_Decision_Top10 (dt10FinalizeBoard_) keeps Ticket SAR > 0
 * only on a seat the engine funded; every other seat - grace, suspended fast-track or research - is written with Ticket 0
 * and Funds From 'Research - no allocation'. So the Stability text is read before Funds From, in the cockpit's own
 * precedence (dt10TicketClasses_ / dt10HeldSeatReason_):
 *   engine    Ticket SAR > 0 - the engine's ticket
 *   grace     Stability starts with GRACE - held, not sized
 *   suspended FAST-TRACK while B2 carries 'stab[strict]', or 'sizing suspended' in the Stability text (or, on a
 *             FAST-TRACK seat, in its Advisor Note) - sizing suspended by the cockpit
 *   research  Funds From 'Held ..' (16_Decision_Top10 v1.20.0: 'Held - earnings in Nd' / 'Held - owner rule' /
 *             'Held - ticket cap N'), or 'Research ..' while the board carries an engine ticket (the engine funded
 *             other seats and not this one; on a board without any engine ticket that label is on every seat)
 *   active    otherwise - ACTIVE / NEW, and FAST-TRACK when the cockpit is not strict
 * Pure (no service call); never throws. */
function dp2SeatClass_(seat, strict, engineBoard) {
  var s = seat || {};
  var tk = dp2Num_(s['Ticket SAR']);
  if (tk !== null && tk > 0) return 'engine';
  var stab = dp2Str_(s['Stability']).trim(), ff = dp2Str_(s['Funds From']).trim();
  if (/^GRACE/i.test(stab)) return 'grace';
  if (/sizing suspended/i.test(stab) || (/FAST-TRACK/i.test(stab) && (strict === true || /sizing suspended/i.test(dp2Str_(s['Advisor Note']))))) return 'suspended';
  if (/^Held\b/i.test(ff) || (engineBoard === true && /^Research\b/i.test(ff))) return 'research';
  return 'active';
}
var DP2_COHORT_LEGACY_PROP = 'DP2_COHORT_LEGACY';   // v1.2.31 kill switch: 1 / on / true / yes = the 1.2.30 cohort, wording and coverage
function dp2CohortLegacy_() { return /^(1|on|true|yes)$/i.test(dp2Str_(dp2Prop_(DP2_COHORT_LEGACY_PROP)).trim()); }
var DP2_PREVIEW_LABEL_PROP = 'DP2_PREVIEW_LABEL';   // v1.2.32 gate: 1 / on / true / yes = a page that cannot be acted on labels its sizing a preview
function dp2PreviewLabelOn_() { return /^(1|on|true|yes)$/i.test(dp2Str_(dp2Prop_(DP2_PREVIEW_LABEL_PROP)).trim()); }
/* v1.2.32 PURE: why the seat sizing of this Top-10 page is a preview, or '' when it can be acted on (an engine ticket on
 * the board AND a live EXECUTABLE release, dp2FeedView_ live). 'nothing executable today' (+ the feed when it is not live)
 * / 'feed EXPIRED' / 'feed SYNC RUNNING' / 'feed NOT ACTIONABLE'. */
function dp2PreviewWhy_(executable, fv) {
  var live = !!(fv && fv.live === true), lbl = (fv && fv.label) || 'n/a';
  if (executable > 0 && live) return '';
  if (executable > 0) return 'feed ' + lbl;
  return 'nothing executable today' + (live ? '' : ' \u00b7 feed ' + lbl);
}
/* v1.2.31: the board's sizing cohort, worked out once per Top_10 read (kept on the reader object). basis:
 *   'engine'   the board carries at least one engine ticket - the cohort IS those tickets, mirrored as issued
 *   'research' no engine ticket - the 'active' seats, sized by the conviction water-fill (dp2Allocate_)
 *   'legacy'   DP2_COHORT_LEGACY - the FAST-TRACK seats (1.2.0 - 1.2.30) */
function dp2Cohort_(t) {
  if (t && t.cohort_) return t.cohort_;
  var seats = (t && t.seats) || [], i;
  var co = { legacy: dp2CohortLegacy_(), strict: /stab\[strict\]/.test(dp2Str_(t && t.status)), engineBoard: false, basis: '',
             n: { engine: 0, research: 0, grace: 0, suspended: 0, active: 0 }, engineSar: 0, engineSyms: [] };
  for (i = 0; i < seats.length; i++) { var tk0 = dp2Num_(seats[i]['Ticket SAR']); if (tk0 !== null && tk0 > 0) co.engineBoard = true; }
  for (i = 0; i < seats.length; i++) {
    var c = dp2SeatClass_(seats[i], co.strict, co.engineBoard);
    co.n[c]++;
    if (c === 'engine') { co.engineSar += dp2Num_(seats[i]['Ticket SAR']); co.engineSyms.push(dp2Str_(seats[i]['Symbol']).trim()); }
  }
  co.basis = co.legacy ? 'legacy' : (co.engineBoard ? 'engine' : 'research');
  co.cls = function (seat) { return dp2SeatClass_(seat, co.strict, co.engineBoard); };
  co.member = function (seat) {
    if (co.basis === 'legacy') return /FAST-TRACK/.test(dp2Str_(seat && seat['Stability']));
    return co.cls(seat) === (co.basis === 'engine' ? 'engine' : 'active');
  };
  if (t) t.cohort_ = co;
  return co;
}
/* v1.2.31: the one class flag a seat carries on the SEATS table ('' = none: an active seat the research mirror sizes). */
function dp2SeatFlag_(cls, seat, co, inPlans) {
  if (cls === 'engine') return 'engine ticket';
  if (cls === 'research') return 'research \u00b7 not sized (' + (dp2Str_(seat && seat['Funds From']).trim() || 'no allocation') + ')';
  if (cls === 'grace') return 'grace-held \u00b7 not sized';
  if (cls === 'suspended') return 'fast-track \u00b7 sizing suspended' + (co.strict ? ' (strict)' : '');
  if (co.basis === 'engine') return 'not funded by the engine';
  return inPlans ? '' : 'outside the sizing cohort (cohort caps)';
}
/* v1.2.31: the SEATS section title and subtitle (DP2_COHORT_LEGACY keeps the 1.2.30 text at the call site). */
function dp2SeatsTitle_(nSeats, co, nPlans) {
  var parts = ['SEATS \u2014 ' + nSeats];
  parts.push(co.basis === 'engine' ? co.n.engine + ' engine ticket' + (co.n.engine === 1 ? '' : 's') : nPlans + ' plan' + (nPlans === 1 ? '' : 's'));
  if (co.basis === 'engine' && co.n.active) parts.push(co.n.active + ' not funded');
  if (co.basis !== 'engine' && co.n.active > nPlans) parts.push((co.n.active - nPlans) + ' outside the cohort caps');
  if (co.n.research) parts.push(co.n.research + ' research');
  if (co.n.suspended) parts.push(co.n.suspended + ' fast-track suspended');
  parts.push(co.n.grace + ' grace-held');
  return parts.join(' \u00b7 ');
}
function dp2FeedTag_(feed, fv) {   // 'EXECUTABLE, valid until 10:42 Riyadh' / 'EXPIRED, expiry 10:42 Riyadh' / 'NOT ACTIONABLE'
  return fv.label + (feed && feed.expiresHm ? (fv.live ? ', valid until ' : ', expiry ') + feed.expiresHm + ' Riyadh' : '');
}
function dp2SeatsSub_(co, alloc, feed, fv) {
  if (co.basis === 'engine') return 'Alloc / Buy qty = the engine\'s own tickets as Top_10_Investments issued them (Ticket SAR / Shares; feed ' + dp2FeedTag_(feed, fv) + ') \u2014 mirrored, never re-sized. Research, grace-held and suspended fast-track seats carry no allocation (the flag names the class). Dyn. stop = entry \u2212 2 \u00d7 ATR14; Risk SAR = loss if that stop is hit; Exp. gain 3M = ticket \u00d7 plan ROI.';
  var cfg = alloc && alloc.cfg;
  return 'Alloc / Buy qty = research allocation of the deployable cash across the active seats (FAST-TRACK only when the cockpit is not strict), mirroring the engine\'s conviction sizing (weight = plan ROI \u00d7 risk \u00d7 reliability, per-seat cap ' + (cfg ? cfg.maxWeightPct : DP2A.MAX_WEIGHT_PCT) + '% of portfolio + cash (pre-reserve, the engine\'s budget_base), minimum ticket ' + (cfg && cfg.envPresent ? dp2Fmt_(cfg.opFloor) + ' SAR' + (cfg.venueOn ? ' raised to the venue floor' : '') : dp2Fmt_(DP2A.MIN_TICKET_SAR) + ' SAR research floor (DP2_ENGINE_ENV unset)') + ', the engine\'s own cash reserve). Grace-held, suspended fast-track and research (held) seats are not sized. Dyn. stop = entry \u2212 2 \u00d7 ATR14; Risk SAR = loss if that stop is hit; Exp. gain 3M = allocation \u00d7 plan ROI. The engine\'s own tickets (when the feed is released) are the executable ones.';
}
/* v1.2.31: Portfolio_Decision_v2 action 3 follows the feed. On a live EXECUTABLE release with engine tickets on the board,
 * 'No board-originated capital .. stays Tranche 0' contradicted Top_10_Investments_v2 (EXECUTABLE, N tickets); the action
 * states the board and the S-1 gate side by side. null = keep the 1.2.28 wording (DP2_COHORT_LEGACY, a feed that is not
 * a live EXECUTABLE release, or no engine ticket on the board). */
function dp2BoardTicketsAction_(t10, feed, s1) {
  var co = dp2Cohort_(t10);
  if (co.legacy || co.n.engine < 1) return null;
  var fv = dp2FeedView_(feed, new Date().getTime());
  if (fv.label !== 'EXECUTABLE') return null;
  var pend = ((s1 && s1.criteria) || []).filter(function (c) { return c.status !== 'PASS'; }).map(function (c) { return c.n + ' ' + c.status; }).join(', ');
  return { p: 4, t: 'Board: ' + co.n.engine + ' engine ticket' + (co.n.engine === 1 ? '' : 's') + ' (' + dp2Fmt_(co.engineSar) + ' SAR, ' + (feed.expiresHm ? 'feed valid until ' + feed.expiresHm : 'feed EXECUTABLE') + '). S-1 gate ' + ((s1 && s1.verdict) || 'n/a') + (pend ? ' (criteria ' + pend + ')' : '') + ' \u2014 the tickets are not S-1 authorised; size under your interim rule (1\u20132 tickets).' };
}
/* Plan seats = the sizing cohort (v1.2.31 dp2Cohort_: the engine's tickets, else the active seats; FAST-TRACK seats under
 * DP2_COHORT_LEGACY, as 1.2.0 - 1.2.30) in rank order within the sector / market caps (an engine ticket is taken as issued). */
/* v1.2.4: the cohort caps come from the Top_10 panel (T10: Max Selected / Max Per Sector / Max Per Market), DP2A only as fallback. */
function dp2CohortCaps_(t) {
  var pnl = (t && t.panel) || {};
  var n = function (k, d) { var v = dp2Num_(pnl[k]); return (v !== null && v > 0) ? Math.round(v) : d; };
  return { maxSelected: n('T10: Max Selected', DP2A.MAX_SELECTED), maxPerSector: n('T10: Max Per Sector', DP2A.MAX_PER_SECTOR), maxPerMarket: n('T10: Max Per Market', DP2A.MAX_PER_MARKET), fromPanel: dp2Num_(pnl['T10: Max Per Sector']) !== null };
}
function dp2PlanSeats_(t, fx, xbars, qmap, cfg) {
  var out = [], sectors = {}, markets = {};
  var caps = dp2CohortCaps_(t);
  cfg = cfg || dp2ProdConfig_(t);   // v1.2.20: _sizing_cohort — normalized sectors (the Unknown bucket exempt from the count cap) and canonical market keys
  var co = dp2Cohort_(t);   // v1.2.31: the sizing cohort (engine tickets / active seats; DP2_COHORT_LEGACY = the FAST-TRACK seats)
  for (var i = 0; i < t.seats.length; i++) {
    var s = t.seats[i];
    var stability = dp2Str_(s['Stability']);
    if (!co.member(s)) continue;   // v1.2.31 (was /FAST-TRACK/: the seats strict mode does NOT size)
    if (co.basis !== 'engine' && out.length >= caps.maxSelected) break;   // v1.2.31: an engine ticket is mirrored as issued (the engine applied the caps)
    var sym = dp2Str_(s['Symbol']).trim(), sec = cfg.sector(s['Sector']), mkt = dp2Str_(s['Market']).trim() || 'Unknown', mkey = cfg.marketKey(mkt);
    if (co.basis !== 'engine' && (((sectors[sec] || 0) >= caps.maxPerSector && !(cfg.sectorNormalize && sec === 'Unknown')) || (markets[mkey] || 0) >= caps.maxPerMarket)) continue;
    var q = (qmap && qmap[sym]) || {};
    var ccy = dp2Str_(s['Ccy']);
    var fxRow = dp2Num_(s['FX→SAR']);
    var fxUse = fxRow !== null ? fxRow : null, fxSource = fxRow !== null ? 'cockpit' : '';
    if (fxUse === null) { var fxr = dp2FxToSar_(ccy, fx); fxUse = fxr.rate; fxSource = fxr.source; }
    var xb = xbars && xbars[sym];
    var price = (xb && !xb.stale && xb.last) ? xb.last : dp2Num_(s['Price']);
    var atr = null;
    if (xb && xb.bars && xb.bars.length > DP2X.ATR_N) { var a = dp2Atr_(xb.bars, DP2X.ATR_N); atr = a[a.length - 1]; }
    var roi3 = dp2Num_(s['ROI % (TP1)']); if (roi3 === null) roi3 = dp2Num_(q['ROI % (TP1)']);
    var roi12 = dp2Num_(s['Engine ROI % (12M)']); if (roi12 === null) roi12 = dp2Num_(q['Engine ROI % (12M)']);
    // v1.2.4 (review finding): the conviction WEIGHT uses the engine's roi_pct = valuation (TP2) upside, (TP2 − price)/price,
    // read from the cockpit's TP2 SAR / Price SAR; TP1 sits at the midpoint by construction, so 2 × ROI % (TP1) is the fallback.
    var tp2Sar = dp2Num_(s['TP2 SAR']), pxSar = dp2Num_(s['Price SAR']);
    var roiVal = (tp2Sar !== null && pxSar !== null && pxSar > 0) ? (tp2Sar / pxSar - 1) * 100 : (roi3 !== null ? roi3 * 2 : null);
    var roiValSource = (tp2Sar !== null && pxSar !== null && pxSar > 0) ? 'tp2' : (roi3 !== null ? 'tp1x2' : 'none');
    var rel = dp2Num_(s['Rel']); if (rel === null) rel = dp2Num_(q['Rel']);
    var risk = dp2Str_(q['Risk']) || dp2Str_(s['Conf']) || '';
    sectors[sec] = (sectors[sec] || 0) + 1; markets[mkey] = (markets[mkey] || 0) + 1;
    out.push({ sym: sym, name: dp2Str_(s['Name']), sector: sec, market: mkt, ccy: ccy, fxUse: fxUse, fxSource: fxSource, price: price, priceSar: (price !== null && fxUse !== null) ? price * fxUse : null,
               roi3: roi3, roi12: roi12, roiVal: roiVal, roiValSource: roiValSource, rel: rel, dq: dp2Num_(s['DQ']), risk: risk, rank: dp2Num_(s['Rank']), stability: stability, atr: atr,
               stop0: dp2StopRule_() ? (price !== null ? price * (1 - DP2X.FIXED_STOP_PCT / 100) : null) : ((price !== null && atr !== null) ? price - DP2X.ATR_MULT_STOP * atr : null), ticketEngine: dp2Num_(s['Ticket SAR']),
               sharesEngine: dp2Num_(s['Shares']) });   // v1.2.31: the engine's Shares (mirrored with Ticket SAR on an engine board)
  }
  return out;
}
/* Allocation of the deployable cash across the plan seats (research). pvSar = holdings value; cashSar = cash; navSar = pv + cash. */
/* v1.2.31: mode 'engine' = an engine board mirrored: each plan is FUNDED at its Ticket SAR / Shares (no water-fill, no
 * top-up, no floor or sector test, no funding need) - the totals, gain and risk rows then describe the engine's tickets. */
function dp2Allocate_(plans, cashSar, pvSar, secCtx, reserveSar, cfg, mode) {
  var cash = Math.max(0, cashSar || 0), pv = Math.max(0, pvSar || 0), nav = cash + pv;
  cfg = cfg || dp2ProdConfig_(null);   // v1.2.20: the production configuration (DP2_ENGINE_ENV), engine defaults + a research floor when unset
  mode = mode || 'conviction';          // the research view is the conviction rule; the funding plans use production's mode
  var opFloor = cfg.opFloor;
  // v1.2.9 / v1.2.20: the engine's post-action PORTFOLIO sector cap (criteria pf_max_sector_pct = TFB_OPP_PF_MAX_SECTOR_PCT)
  // on the configured basis (TFB_OPP_SECTOR_CAP_BASIS): budget = portfolio + cash before the reserve (budget_base),
  // pd = portfolio value, legacy = portfolio value + the ticket. Available when the portfolio has holdings.
  var secSar = (secCtx && secCtx.sectors) ? secCtx.sectors : null;
  var secMax = (secCtx && secCtx.maxPct !== undefined && secCtx.maxPct !== null) ? secCtx.maxPct : cfg.pfMaxSectorPct;
  var secAvail = !!(secSar && (!secCtx || secCtx.available !== false));
  var basis = cfg.sectorBasis || 'budget', budgetBase = pv + cash;
  var postTotal = function (add) { return basis === 'budget' ? budgetBase : (basis === 'pd' ? pv : pv + add); };
  var capBaseOk = basis === 'budget' ? budgetBase > 0 : pv > 0;
  var secPct = function (sec, add) { return ((secSar[sec] || 0) + add) / postTotal(add) * 100; };
  var secOk = function (sec, add) { if (!secAvail || !capBaseOk || !(add > 0)) return true; return secPct(sec, add) <= secMax + 1e-9; };                 // the funded-ticket check
  var secOkFloor = function (sec, floor) { if (!secAvail) return true; var tot = postTotal(floor); if (!(tot > 0)) return true; return ((secSar[sec] || 0) + floor) / tot * 100 <= secMax + 1e-9; };   // the replay guard before a need
  var secOkTop = function (sec, add) { if (!secAvail) return true; var tot = postTotal(add); if (!(tot > 0)) return true; return ((secSar[sec] || 0) + add) / tot * 100 <= secMax + 1e-9; };       // the top-up check
  // v1.2.15: the reserve is the ENGINE's (dp2CashReserve_); the PF 10 % figure is kept only when no reserve is given (legacy callers)
  var floorSar = (reserveSar !== undefined && reserveSar !== null) ? Math.max(0, reserveSar) : nav * DP2.CASH_FLOOR_PCT;
  var deployable = Math.max(0, cash - floorSar);
  var cap = Math.max(0, cfg.maxWeightPct / 100 * budgetBase);   // _size_one: max_weight_pct × budget_base (pre-reserve)
  // _size_one: shares floored to max(lot_size, venue lot), sized at price (× 1.01 with TFB_OPP_SIZE_AT_ENTRY_HIGH)
  var sizeOne = function (p, alloc) {
    var lot = Math.max(1, cfg.lotSize || 1, cfg.venueLot(p.sym)), px = p.priceSar * (cfg.entryHigh ? 1.01 : 1), sh = 0;
    alloc = Math.max(0, alloc);
    if (px > 0 && alloc >= px * lot) sh = Math.floor(alloc / (px * lot)) * lot;
    return { qty: sh, amt: sh * px };
  };
  var weights = {}, i, p;
  for (i = 0; i < plans.length; i++) { p = plans[i]; if (p.priceSar) weights[p.sym] = dp2ConvWeight_(p.roiVal, p.risk, p.rel, cfg.tilt, cfg.requiredRoiPct); }
  var targets = mode === 'conviction' ? dp2WaterFill_(weights, deployable, cap, opFloor) : {};   // _conviction_targets on the OPERATOR floor
  var rows = [], allocated = 0, gain3 = 0, riskSum = 0, riskKnown = 0, remaining = deployable, needs = [];
  var anyTarget = false; for (var tk in targets) if (targets.hasOwnProperty(tk)) anyTarget = true;
  for (i = 0; i < plans.length; i++) {
    p = plans[i];
    var sec = cfg.sector(p.sector);
    var target = targets.hasOwnProperty(p.sym) ? targets[p.sym] : 0;
    var r = { sym: p.sym, weight: weights[p.sym] || 0, target: target, qty: 0, alloc: 0, gain3: null, riskSar: null, state: '', note: '', sector: sec };
    if (mode === 'engine') { r.weight = 0; r.qty = (p.sharesEngine !== null && p.sharesEngine > 0) ? p.sharesEngine : 0; r.alloc = p.ticketEngine; r.state = 'FUNDED'; r.plan = p; r.engine = true; if (secSar) secSar[sec] = (secSar[sec] || 0) + r.alloc; remaining -= r.alloc; rows.push(r); continue; }   // v1.2.31: the engine's own ticket (Ticket SAR / Shares), never re-sized
    if (!p.priceSar) { r.state = 'NO_FX'; r.note = 'no FX→SAR for ' + p.ccy; rows.push(r); continue; }
    var sized;
    if (mode === 'conviction') {
      if (target <= 0 && anyTarget) {
        r.state = 'RELEASED'; r.note = 'conviction sizing: weighted share below the minimum ticket ' + dp2Fmt_(opFloor) + ' SAR — budget released to higher-conviction seats (deferred, no funding need — as the engine)';
        rows.push(r); continue;
      }
      if (target <= 0 && remaining > 0 && remaining >= opFloor && cap < opFloor) {
        // v1.2.8 (engine v1.27.3): the cohort is empty because the per-seat cap is below the minimum ticket while cash is there
        r.state = 'CAP_INFEASIBLE'; r.note = 'per-seat cap ' + dp2Fmt_(cap) + ' SAR below the minimum ticket ' + dp2Fmt_(opFloor) + ' SAR — infeasible under the cap (raise Max Weight % or the cash); deferred, no funding need';
        rows.push(r); continue;
      }
      sized = target > 0 ? sizeOne(p, Math.min(cap, Math.min(remaining, target))) : { qty: 0, amt: 0 };   // an empty cohort = capital exhaustion (v1.27.2): a 0-SAR pick
    } else {
      sized = sizeOne(p, Math.min(cap, remaining));   // cap mode: the first seats take the cap, the rest the remainder
    }
    // v1.11.0 [F-1]: a venue board lot alone priced the name out (one share affordable, one lot not) — deferral, no need
    var vlot = cfg.venueLot(p.sym);
    if (vlot > 1 && sized.qty === 0) {
      var lotAlloc = Math.max(0, Math.min(cap, remaining));
      if (p.priceSar > 0 && lotAlloc >= p.priceSar) { r.state = 'LOT_DEFERRED'; r.note = 'one board lot (' + dp2Fmt_(vlot) + ' sh ≈ ' + dp2Fmt_(p.priceSar * vlot) + ' SAR) exceeds the sized allocation ' + dp2Fmt_(lotAlloc) + ' SAR — deferred, no funding need (as the engine)'; rows.push(r); continue; }
    }
    var ef = cfg.floorFor(p.sym);
    if (ef.sar > sized.amt && !secOkFloor(sec, ef.sar)) { r.state = 'SECTOR_CAP'; r.note = dp2SectorFloorNote_(sec, ef.sar, secSar, postTotal(ef.sar), secMax); rows.push(r); continue; }   // v1.2.19: the replay guard before a need
    if (ef.sar > 0 && sized.amt > 0 && sized.amt < ef.sar - 1e-9) {
      r.state = 'NEED'; r.need = ef.sar; r.short = Math.max(0, ef.sar - remaining);
      r.note = 'sized ticket ' + dp2Fmt_(sized.amt) + ' SAR below minimum ticket floor ' + dp2Fmt_(ef.sar) + ' SAR' + dp2FloorNote_(ef, cfg);
      needs.push({ sym: p.sym, need: ef.sar, short: r.short, roi12: p.roi12, roi3: p.roi3, plan: p, why: r.note });
      rows.push(r); continue;
    }
    if (sized.amt > 0 && !secOk(sec, sized.amt)) {
      r.state = 'SECTOR_CAP'; r.note = 'post-action sector weight ' + dp2PctPlain_(secPct(sec, sized.amt), 1) + ' would exceed the sector cap ' + secMax + '% (' + sec + ', ' + basis + ' basis) — deferred, as the engine; no funding need';
      rows.push(r); continue;
    }
    if (!(sized.amt > 0)) {   // a 0-SAR pick: capital exhausted — the need is the seat's effective floor, none when it is 0
      if (!(ef.sar > 0)) { r.state = 'UNFUNDED'; r.note = 'capital exhausted — no minimum ticket in force (TFB_OPP_MIN_TICKET_SAR 0), so the engine records no funding need'; rows.push(r); continue; }
      r.state = 'NEED'; r.need = ef.sar; r.short = Math.max(0, ef.sar - remaining);
      r.note = (remaining > 0 ? 'the sized amount ' + dp2Fmt_(Math.min(cap, remaining)) + ' SAR buys no ' + (vlot > 1 ? 'lot' : 'share') : 'capital exhausted — deployable ' + dp2Fmt_(deployable) + ' SAR below one minimum ticket') + dp2FloorNote_(ef, cfg);
      needs.push({ sym: p.sym, need: ef.sar, short: r.short, roi12: p.roi12, roi3: p.roi3, plan: p, why: r.note });
      rows.push(r); continue;
    }
    r.qty = sized.qty; r.alloc = sized.amt; r.state = 'FUNDED'; r.plan = p;
    if (secSar) secSar[sec] = (secSar[sec] || 0) + r.alloc;
    remaining -= r.alloc;
    rows.push(r);
  }
  // v1.2.7: the conviction TOP-UP pass (engine v1.27.0) — the remainder goes to the funded seats in conviction order
  // (weight desc, symbol), each within the per-seat cap and the sector cap, through the same sizing (lots, entry high).
  var topup = 0;
  if (mode === 'conviction' && remaining > 0) {
    var funded = rows.filter(function (r0) { return r0.state === 'FUNDED'; }).sort(function (a1, b1) { return (b1.weight - a1.weight) || (a1.sym < b1.sym ? -1 : 1); });
    for (i = 0; i < funded.length && remaining > 0; i++) {
      var fr = funded[i], room = cap - fr.alloc; if (room <= 0) continue;
      var add = sizeOne(fr.plan, Math.min(cap, Math.min(remaining, room))); if (add.qty <= 0 || add.amt <= 0) continue;
      if (!secOkTop(fr.sector, add.amt)) continue;
      fr.qty += add.qty; fr.alloc += add.amt; fr.topup = (fr.topup || 0) + add.amt; remaining -= add.amt; topup += add.amt;
      if (secSar) secSar[fr.sector] = (secSar[fr.sector] || 0) + add.amt;
    }
  }
  for (i = 0; i < rows.length; i++) {
    var rr = rows[i]; if (rr.state !== 'FUNDED') continue;
    rr.gain3 = rr.plan.roi3 !== null ? rr.alloc * rr.plan.roi3 / 100 : null;
    rr.riskSar = rr.plan.stop0 !== null ? rr.qty * (rr.plan.price - rr.plan.stop0) * rr.plan.fxUse : null;
    allocated += rr.alloc; if (rr.gain3 !== null) gain3 += rr.gain3; if (rr.riskSar !== null) { riskSum += rr.riskSar; riskKnown++; }
  }
  var byRow = {}; for (i = 0; i < rows.length; i++) byRow[rows[i].sym] = rows[i];
  return { cash: cash, pv: pv, nav: nav, floorSar: floorSar, deployable: deployable, cap: cap, weights: weights, targets: targets, rows: rows, byRow: byRow,
           allocated: allocated, cashAfter: cash - allocated, gain3: gain3, riskSar: riskKnown ? riskSum : null, riskKnown: riskKnown, needs: needs, plans: plans, topup: topup, remaining: remaining,
           ticketPolicy: cfg, cfg: cfg, opFloor: opFloor, mode: mode, sectorMax: secMax };
}
/* v1.2.19 (review finding): _select_and_size (replay) tests the MINIMUM TICKET against the post-action sector cap before it
 * records a funding need; an inadmissible ticket is a diversification deferral with no funding plan. */
function dp2SectorFloorNote_(sec, floorSar, secSar, tot, secMax) {
  return 'Diversification: the minimum ticket ' + dp2Fmt_(floorSar) + ' SAR would take ' + sec + ' to ' + dp2PctPlain_(((secSar[sec] || 0) + floorSar) / tot * 100, 1) + ' > the sector cap ' + secMax + '% — deferred, no funding need (as the engine)';
}
function dp2FloorNote_(ef, cfg) {
  if (ef.src === 'venue') return ' (venue floor; operator floor ' + dp2Fmt_(cfg.opFloor) + ' SAR)';
  if (ef.src === 'research') return ' (research floor — DP2_ENGINE_ENV not set)';
  return '';
}
/* Rotation candidates — mirror of _rotation_pick / _funding_plans. holdings: [{symbol, valueSar, roi12, roi3, holdingDays, tp1, price, isFI}].
 * basis '12m' uses engine 12M forecasts (production rule); '3m' uses the plan / expected 3M ROI (proposed TFB_OPP_ROTATION_BASIS=plan3m). */
/* v1.2.17: the rotation test uses PRODUCTION's parameters — v1.2.20: read from DP2_ENGINE_ENV by dp2ProdConfig_ (hurdles,
 * cost, minimum holding days, TP1 proximity, exclude list, synthetic-forecast tokens); dp2RotParamsDefault_ = engine defaults. */
function dp2RotParamsDefault_() {
  var p = { edge12: DP2A.ROT_EDGE_PP_12M, edge3: DP2A.ROT_EDGE_PP_3M, cost: DP2A.ROT_COST_PCT, minHeld: DP2A.ROT_MIN_HELD_DAYS, tp1Prox: DP2A.ROT_TP1_PROX_PCT, exclude: DP2A.ROT_EXCLUDE.slice(), synthetic: DP2_DEFAULT_SYNTHETIC_.slice(), source: 'engine defaults' };
  p.hurdle = function (basis) { return (basis === '3m' || basis === 'plan3m') ? p.edge3 : p.edge12; };
  return p;
}
function dp2RotParams_(cfg) { return (cfg || dp2ProdConfig_(null)).rot; }
function dp2RotationPick_(oppRoi, holdings, basis, minValue, P) {
  if (oppRoi === null || oppRoi === undefined) return null;
  P = P || dp2RotParams_();   // v1.2.17 / v1.2.20: production parameters (DP2_ENGINE_ENV), engine defaults otherwise
  var edgeMin = P.hurdle(basis);
  var best = null;
  for (var i = 0; i < holdings.length; i++) {
    var h = holdings[i];
    if (h.isFI || !h.valueSar || h.valueSar <= 0) continue;
    if (h.degraded) continue;   // v1.2.20: the floor guard drops a holding whose forecast is synthesized or degraded (_holding_roi_map)
    if (P.exclude.indexOf(dp2Str_(h.symbol).trim().toUpperCase()) >= 0) continue;
    if (h.holdingDays !== null && h.holdingDays !== undefined && h.holdingDays < P.minHeld) continue;
    if (h.tp1 && h.price && h.tp1 > 0) { var gap = (h.tp1 - h.price) / h.tp1 * 100; if (gap >= 0 && gap <= P.tp1Prox) continue; }
    if (minValue && h.valueSar < minValue - 0.5) continue;   // v1.2.8: eligibility depends on the shortfall only (engine R1); the remnant rule (R2) handles a small holding
    var r = basis === '3m' ? h.roi3 : h.roi12;
    if (r === null || r === undefined) continue;
    var edge = oppRoi - r - P.cost;
    if (edge < edgeMin) continue;
    if (best === null || r < best.roi) best = { symbol: h.symbol, valueSar: h.valueSar, roi: r, edge: Math.round(edge * 10) / 10, basis: basis };
  }
  return best;
}
/* Funding plans for the unfunded plan seats (rank order). need = a full seat (per-seat cap). Cash left after the
 * allocation covers needs first; then ONE rotation per run with swap semantics: the proceeds of the exited (or, above
 * the cap, trimmed) holding plus the cash left form the ticket; the rest are capital calls. */
function dp2FundingPlans_(needs, remaining, holdings, basis, P) {
  P = P || dp2RotParams_();   // v1.2.17 / v1.2.20
  var plans = [], avail = Math.max(0, remaining || 0), used = false, insNoted = false;   // v1.2.21: rotation_insufficient is noted once per run, as the engine
  for (var i = 0; i < needs.length; i++) {
    var n = needs[i], need = n.need || 0; if (need <= 0) continue;
    var opp = basis === '3m' ? n.roi3 : n.roi12;
    var plan = { sym: n.sym, need: need, short: 0, state: 'FUNDABLE_NOW', rotation: null, basis: basis, oppRoi: opp, why: n.why || '', hurdle: P.hurdle(basis), cost: P.cost };
    // v1.2.6 (review finding): FUNDABLE_NOW only when the cash left covers the WHOLE need (engine: short = need − avail;
    // avail −= need); a partial amount is a shortfall that goes to the rotation / capital-call path, never a smaller ticket.
    var short = Math.max(0, need - avail);
    var cashUsed = Math.min(avail, need);
    avail = Math.max(0, avail - need);
    if (short <= 0) { plan.ticket = need; plans.push(plan); continue; }
    plan.short = short;
    // v1.2.3 (review finding): the holding must cover the shortfall (the engine's floor guard passes the shortfall as
    // min_value_sar); a smaller eligible holding is reported as rotation-insufficient and the seat stays a capital call.
    var rot = used ? null : dp2RotationPick_(opp, holdings, basis, short, P);
    if (rot) {
      used = true;
      var proceeds = Math.min(rot.valueSar, short);   // v1.2.4: sell only the shortfall — the cash left funds the rest (engine semantics)
      rot.action = proceeds >= rot.valueSar - 0.5 ? 'EXIT' : 'TRIM';
      var remFloor = (P.remnantFloor !== undefined && P.remnantFloor !== null) ? P.remnantFloor : DP2A.MIN_TICKET_SAR;   // v1.2.18: the OPERATOR floor (engine floor_sar=_min_floor)
      if (rot.action === 'TRIM' && (rot.valueSar - proceeds) < remFloor - 0.5) { rot.action = 'EXIT'; proceeds = rot.valueSar; rot.remnantExit = true; }
      rot.proceeds = proceeds;
      plan.ticket = Math.min(need, proceeds + cashUsed);
      rot.surplus = Math.max(0, proceeds + cashUsed - plan.ticket);
      // v1.2.14 (review finding): the engine records the surplus but does not recycle it to later needs in the same run
      plan.rotation = rot; plan.short = Math.max(0, need - plan.ticket); plan.state = 'FUNDABLE_BY_ROTATION';
    } else {
      plan.state = 'CAPITAL_CALL';
      plan.ticket = 0;
      plan.cashHeld = cashUsed;   // the cash left that this seat would have used stays reserved for it (engine: avail −= need)
      plan.rotationTaken = used;
      var ins = null;
      if (!used) { for (var k = 0; k < holdings.length; k++) { var h = holdings[k]; if (h.isFI || !h.valueSar || h.degraded) continue; var rr = basis === '3m' ? h.roi3 : h.roi12; if (rr === null || rr === undefined || opp === null) continue; var e = opp - rr - P.cost; if (ins === null || e > ins.edge) ins = { symbol: h.symbol, edge: Math.round(e * 10) / 10, roi: rr }; } }
      if (ins) plan.bestHolding = ins;
      // an eligible holding that clears the hurdle but is worth less than the shortfall (engine: rotation_insufficient)
      var small = (used || insNoted) ? null : dp2RotationPick_(opp, holdings, basis, 0, P);
      if (small && small.valueSar < short - 0.5) { plan.rotationInsufficient = { symbol: small.symbol, covers: small.valueSar, short: short, edge: small.edge, roi: small.roi }; insNoted = true; }
    }
    plans.push(plan);
  }
  return plans;
}
/* v1.2.21 (review finding): the engine's capital call — the KPI capital_call_topn_sar and the capital_call alert take the
 * FIRST TFB_OPP_CAPITAL_CALL_TOPN plans of the rank-ordered funding plans (any state) and sum their shortfalls; the alert
 * names those with a shortfall. */
function dp2CapitalCall_(plans, topN) {
  var n = topN > 0 ? topN : 3, first = (plans || []).slice(0, n), sum = 0, syms = [];
  for (var i = 0; i < first.length; i++) { var sh = Math.round(Math.max(0, first[i].short || 0)); sum += sh; if (sh > 0) syms.push(first[i].sym); }
  return { sum: sum, syms: syms, topN: n };
}
/* v1.2.21 (review finding on 736ccd6): the Portfolio page's unfunded-plans / capital-call action, computed ONCE per page —
 * it used to hang off lot 0's rotation branch and was skipped whenever lot 0 was itself a rotation candidate. Production
 * basis only; the capital call is the engine's top-N (dp2CapitalCall_); an eligible holding that clears the hurdle but
 * cannot cover the shortfall is named (rotation insufficient); no action when the cash left covers every need. */
function dp2UnfundedAction_(alloc) {
  var needs = alloc ? (alloc.needsProd || alloc.needs || []) : [];
  if (!needs.length) return null;
  var needSyms = needs.map(function (n) { return n.sym; }).join(', ');
  if (alloc.fundingWithheld) return { p: 4, t: 'Unfunded plans ' + needSyms + ': ' + alloc.fundingWithheld + '.' };   // v1.2.18
  var plans = alloc.plansProd || [];
  var anyShort = plans.some(function (pl) { return (pl.short || 0) > 0.5; });
  if (!anyShort) return null;   // the cash left covers every need (FUNDABLE_NOW) — nothing is asked of the operator
  var ccA = dp2CapitalCall_(plans, alloc.cfg ? alloc.cfg.capitalCallTopN : 3);   // top-N, as the engine's KPI and alert
  var ccTxt = ccA.sum > 0 ? 'capital call (top-' + ccA.topN + ', as the engine): deposit ≥ ' + dp2Fmt_(ccA.sum) + ' SAR to take ' + ccA.syms.join(', ') : '';
  if (alloc.rotationProd) return ccTxt ? { p: 4, t: 'Unfunded plans beyond this run\'s single rotation: ' + ccTxt + ', or wait for cash.' } : null;
  var insP = null; plans.forEach(function (pl) { if (!insP && pl.rotationInsufficient) insP = pl.rotationInsufficient; });
  var hurdleTxt = dp2RotationBasisLabel_(alloc.basis) + ', ' + (alloc.rotParams ? alloc.rotParams.hurdle(alloc.basis) : (alloc.basis === 'plan3m' ? DP2A.ROT_EDGE_PP_3M : DP2A.ROT_EDGE_PP_12M)) + ' pp after cost';
  if (insP) return { p: 4, t: 'Unfunded plans ' + needSyms + ': ' + insP.symbol + ' clears the rotation hurdle (edge +' + dp2Fmt_(insP.edge, 1) + ' pp, ' + hurdleTxt + ') but is worth ' + dp2Fmt_(insP.covers) + ' SAR against a ' + dp2Fmt_(insP.short) + ' SAR shortfall — rotation insufficient, no sale advised' + (ccTxt ? ' → ' + ccTxt : '') + ', or wait for cash.' };
  return { p: 4, t: 'Unfunded plans ' + needSyms + ': no holding trails them by the rotation hurdle on the production basis (' + hurdleTxt + ')' + (ccTxt ? ' → ' + ccTxt : '') + ', or wait for cash.' };
}
function dp2PlanText_(pl) {
  var b = pl.basis === '3m' ? 'plan 3M' : 'engine 12M';
  var hurdle = pl.hurdle !== undefined ? pl.hurdle : (pl.basis === '3m' ? DP2A.ROT_EDGE_PP_3M : DP2A.ROT_EDGE_PP_12M);
  var costP = pl.cost !== undefined ? pl.cost : DP2A.ROT_COST_PCT;   // v1.2.17: the production parameters the plan was built with
  if (pl.state === 'FUNDABLE_NOW') return pl.sym + ' — FUNDABLE NOW from the cash left: ticket ' + dp2Fmt_(pl.ticket) + ' SAR (the minimum ticket, as the engine)' + (pl.why ? ' (' + pl.why + ')' : '');
  if (pl.state === 'FUNDABLE_BY_ROTATION') {
    var r = pl.rotation;
    return pl.sym + ' — FUNDABLE BY ROTATION: ' + r.action.toLowerCase() + ' ' + r.symbol + ' (' + dp2Fmt_(r.proceeds) + ' SAR' + (pl.cashHeld || (pl.ticket - r.proceeds) > 0.5 ? ' + ' + dp2Fmt_(pl.ticket - r.proceeds) + ' SAR cash left' : '') + ') → ticket ' + dp2Fmt_(pl.ticket) + ' SAR (minimum ticket) · ' + b + ': ' + pl.sym + ' ' + dp2PctPlain_(pl.oppRoi, 1) + ' vs ' + r.symbol + ' ' + dp2PctPlain_(r.roi, 1) + ' → edge +' + dp2Fmt_(r.edge, 1) + ' pp after ' + costP + '% cost (hurdle ' + hurdle + ')' +
      (pl.short > 0 ? '; a full seat would need ' + dp2Fmt_(pl.short) + ' SAR more' : '') + (r.remnantExit ? ' (a trim would leave a sub-floor remnant → full exit' + (r.surplus ? ', surplus ' + dp2Fmt_(r.surplus) + ' SAR to cash' : '') + ')' : '');
  }
  if (pl.state === 'CAPITAL_CALL') return pl.sym + ' — CAPITAL CALL: ' + (pl.rotationTaken ? 'no cash left and this run\'s single rotation is already assigned (one switch per run, as in the engine)' : (pl.rotationInsufficient ? pl.rotationInsufficient.symbol + ' clears the hurdle (edge +' + dp2Fmt_(pl.rotationInsufficient.edge, 1) + ' pp, ' + b + ') but is worth ' + dp2Fmt_(pl.rotationInsufficient.covers) + ' SAR against a ' + dp2Fmt_(pl.rotationInsufficient.short) + ' SAR shortfall — rotation insufficient (floor guard), no sale advised' : 'no cash and no holding trails it by ≥ ' + hurdle + ' pp (' + b + ') after cost' + (pl.bestHolding ? ' — closest: ' + pl.bestHolding.symbol + ' ' + dp2PctPlain_(pl.bestHolding.roi, 1) + ' (edge ' + (pl.bestHolding.edge >= 0 ? '+' : '') + dp2Fmt_(pl.bestHolding.edge, 1) + ' pp)' : ''))) + '; a seat needs ' + dp2Fmt_(pl.need) + ' SAR';
  return pl.sym + ' — ' + pl.state;
}
/* Holdings for the rotation rule, from the ledger lots + My_Portfolio forward ROI + the working broker TP. */
function dp2RotationHoldings_(eq, fi, ib, qmap, seatMap, cfg) {
  var out = [], i;
  var rotP = (cfg && cfg.rot) || dp2RotParamsDefault_();
  // v1.2.14 (review finding): one rotation holding per SYMBOL — the engine evaluates the My_Portfolio position; lots of
  // one symbol are aggregated (value summed, the oldest entry for the min-held-days rule, the lot count kept for the text)
  var bySym = {}, order = [];
  for (i = 0; i < eq.length; i++) {
    var e0 = eq[i], k0 = e0.symbol;
    if (!bySym[k0]) { bySym[k0] = { symbol: k0, name: e0.name, mp: e0.mp, fx: e0.fx, price: e0.price, mvSar: 0, holdingDays: null, lots: 0, buyDate: null }; order.push(k0); }
    var agg = bySym[k0]; agg.mvSar += (e0.mvSar || 0); agg.lots++;
    if (e0.holdingDays !== null && e0.holdingDays !== undefined && (agg.holdingDays === null || e0.holdingDays > agg.holdingDays)) agg.holdingDays = e0.holdingDays;
    if (!agg.price && e0.price) agg.price = e0.price; if (!agg.fx && e0.fx) agg.fx = e0.fx; if (!agg.mp && e0.mp) agg.mp = e0.mp;
  }
  var eqAgg = []; for (i = 0; i < order.length; i++) eqAgg.push(bySym[order[i]]);
  for (i = 0; i < eqAgg.length; i++) {
    var l = eqAgg[i], m = l.mp || {};
    var br = dp2BracketFor_(ib.orders, dp2YahooKey_(l.symbol));
    var tp1 = ib.ordersKnown ? br.tp : null;
    // v1.2.5 (review finding): the 3M figure is the PLAN-TP1 ROI, as _tp1_plan_roi on both sides of the engine's plan3m
    // basis — the cockpit's own TP1 ladder for the held name first, the working broker TP1 second; a holding with
    // neither has no 3M figure and never rotates on that basis. The My_Portfolio model forecast is display-only.
    var row = (qmap && qmap[l.symbol]) || (seatMap && seatMap[l.symbol]) || null;
    var roi3 = row ? dp2Num_(row['ROI % (TP1)']) : null, roi3Src = roi3 !== null ? 'cockpit TP1' : '';
    // v1.2.6 (review finding): the plan TP1 for the proximity guard comes from the cockpit row (TP1 SAR via the lot's
    // FX, else price × (1 + ROI % (TP1))) independently of broker-order freshness; the working broker TP1 is the fallback.
    var planTp1 = null;
    if (row) { var tp1Sar = dp2Num_(row['TP1 SAR']); var lfx1 = l.fx || null; if (tp1Sar !== null && lfx1) planTp1 = tp1Sar / lfx1; else if (roi3 !== null && l.price) planTp1 = l.price * (1 + roi3 / 100); }
    if (planTp1 === null) planTp1 = tp1;
    if (roi3 === null && tp1 && l.price) { roi3 = (tp1 / l.price - 1) * 100; roi3Src = 'broker TP1'; }
    // v1.2.20: _holding_forecast_degraded — a synthesized forecast source or a degraded-forecast warning never serves as a rotation baseline
    var fsrc = dp2NormToken_(m.forecastSource), wtxt = dp2Str_(m.warnings).toLowerCase();
    var degraded = (fsrc !== '' && rotP.synthetic.indexOf(fsrc) >= 0) || DP2_DEGRADED_WARN_.some(function (w) { return wtxt.indexOf(w) >= 0; });
    out.push({ symbol: l.symbol, valueSar: l.mvSar || 0, lots: l.lots || 1, roi12: dp2PctNum_(m.roi12m), roi3: roi3, roi3Src: roi3Src, roi3Model: dp2PctNum_(m.roi3m), holdingDays: l.holdingDays, tp1: planTp1, brokerTp1: tp1, price: l.price, isFI: false, degraded: degraded, forecastSource: dp2Str_(m.forecastSource) });
  }
  for (i = 0; i < fi.length; i++) out.push({ symbol: fi[i].symbol, valueSar: fi[i].mvSar || 0, roi12: null, roi3: null, holdingDays: fi[i].holdingDays, tp1: null, price: fi[i].price, isFI: true });
  return out;
}
/* v1.2.14 (review finding): the PRODUCTION rotation basis. Read from the Top_10 KPI row when the cockpit publishes
 * it ('Rotation Basis' = 'engine 12M' | 'plan 3M'), else TFB_OPP_ROTATION_BASIS from DP2_ENGINE_ENV (v1.2.20), else
 * '12m' — the engine's default when TFB_OPP_ROTATION_BASIS is unset. Set the property together with the Render ENV. */
/* v1.2.21: the production rotation basis. With DP2_ENGINE_ENV present the CURRENT configuration decides
 * (TFB_OPP_ROTATION_BASIS, unset = 12m) — the last sync's "Rotation Basis" KPI may predate an ENV change and is only
 * compared, as the cash floor (dp2CashReserve_); without the paste the KPI is used, else the engine default. */
function dp2RotationBasisInfo_(t, cfg) {
  cfg = cfg || dp2ProdConfig_(t);
  var k = (t && t.kpi) || {}, v = '';
  for (var kk in k) { if (k.hasOwnProperty(kk) && /^rotation basis/i.test(kk)) v = dp2Str_(k[kk]); }
  var kb = v ? ((/3m|plan3m|plan 3m/.test(v.trim().toLowerCase())) ? 'plan3m' : '12m') : '';
  if (cfg.envPresent) return { basis: cfg.rotBasis, src: 'env', kpi: kb, differs: !!kb && kb !== cfg.rotBasis };
  if (kb) return { basis: kb, src: 'kpi', kpi: kb, differs: false };
  return { basis: cfg.rotBasis, src: 'default', kpi: '', differs: false };
}
function dp2RotationBasis_(t, cfg) { return dp2RotationBasisInfo_(t, cfg).basis; }
function dp2RotationBasisSrcTxt_(bi) {
  if (!bi) return 'engine default';
  var kv = bi.basis === 'plan3m' ? 'TFB_OPP_ROTATION_BASIS=plan3m' : 'TFB_OPP_ROTATION_BASIS unset / 12m';
  if (bi.src === 'env') return kv + ', from DP2_ENGINE_ENV' + (bi.differs ? ' — the last sync\'s Rotation Basis KPI reports ' + dp2RotationBasisLabel_(bi.kpi) + '; the next sync will match' : '');
  if (bi.src === 'kpi') return 'the last sync\'s Rotation Basis KPI — DP2_ENGINE_ENV not set';
  return 'engine default — DP2_ENGINE_ENV not set';
}
function dp2RotationBasisLabel_(b) { return b === 'plan3m' ? 'plan 3M' : 'engine 12M'; }
/* v1.2.15 (review finding): the CASH RESERVE the engine takes from the SIZING budget — never a hard-coded 10 %.
 * Engine rule (_select_and_size / _cash_floor_pct_ctx): the reserve binds sizing only in ENFORCE mode —
 *   pct set   → floor = max(TFB_OPP_CASH_FLOOR_SAR, pct × NAV), NAV = holdings + cash; reserve = min(cash, floor)
 *   pct unset → an absolute TFB_OPP_CASH_FLOOR_SAR binds only with an explicit TFB_OPP_CASH_FLOOR_MODE=enforce
 *   observe / off → nothing is taken from sizing (an absolute reserve then only relabels funding).
 * Inputs, in order: the engine's own cash_floor alert on the Top_10 sheet (mode, pct, absolute floor — emitted on
 * every build that has a floor in observe/enforce) → TFB_OPP_CASH_FLOOR_SAR / _PCT / _MODE from DP2_ENGINE_ENV (v1.2.20), mirroring
 * the Render ENV → none. The rule is re-applied to the CURRENT cash and NAV. The PF page's 10 % floor stays a
 * LIMITS check on Portfolio_Decision_v2, not a sizing input. */
function dp2CashReserve_(t, cashSar, navSar, cfg) {
  var cash = Math.max(0, cashSar || 0), nav = Math.max(0, navSar || 0);
  var out = { sar: 0, floor: 0, mode: 'off', abs: null, pct: null, source: '', pfFloor: nav * DP2.CASH_FLOOR_PCT };
  var num = function (v) { var n = dp2Num_(dp2Str_(v).replace(/,/g, '')); return n; };
  var cf = (t && t.alerts && t.alerts.cash_floor) ? dp2Str_(t.alerts.cash_floor.text) : '';
  // the last sync's alert (mode, pct, absolute floor)
  var al = null;
  if (cf) {
    al = { mode: /ENFORCED/i.test(cf) ? 'enforce' : (/\(observe\)/i.test(cf) ? 'observe' : null), abs: null, pct: null };
    var mAbs = /^Cash floor\s+([\d,\.]+)\s*SAR\s*\(absolute reserve/i.exec(cf);
    var mPct = /^Cash floor\s+([\d\.]+)%\s+of NAV\s+([\d,\.]+)\s*SAR\s*=\s*([\d,\.]+)\s*SAR/i.exec(cf);
    if (mAbs) al.abs = num(mAbs[1]);
    else if (mPct) {
      al.pct = num(mPct[1]);
      if (/absolute reserve TFB_OPP_CASH_FLOOR_SAR is the stricter/i.test(cf)) al.abs = num(mPct[3]);
      else { var mLo = /absolute reserve TFB_OPP_CASH_FLOOR_SAR\s+([\d,\.]+)\s*SAR\s+is lower/i.exec(cf); if (mLo) al.abs = num(mLo[1]); }   // v1.2.17: engine v1.27.4 names a lower absolute reserve
    }
  }
  // v1.2.21 (review finding): with DP2_ENGINE_ENV present, the CURRENT production configuration decides — a last-sync
  // alert may predate an ENV change. Parsed as _cash_floor_sar / _env_cash_floor_pct / _env_cash_floor_mode /
  // _cash_floor_pct_ctx: a percent floor follows its mode (observe by default); an absolute floor alone binds only with
  // an explicit enforce; floor = max(absolute, pct × NAV). Without the paste, the alert is used as before.
  var env = dp2EngineEnv_(), abs = null, pct = null, mode = null, src = '';
  if (env.present) {
    var ev = function (k) { return env.map.hasOwnProperty(k) ? dp2Str_(env.map[k]).trim() : ''; };
    var ra = ev('TFB_OPP_CASH_FLOOR_SAR'), rp = ev('TFB_OPP_CASH_FLOOR_PCT').replace(/,/g, '').replace(/%$/, ''), rm = ev('TFB_OPP_CASH_FLOOR_MODE').toLowerCase();
    var av = ra === '' ? 0 : num(ra); abs = (av !== null && av > 0) ? av : null;
    var pv0 = (rp !== '' && DP2_NUM_RE_.test(rp)) ? Number(rp) : null; pct = (pv0 !== null && pv0 > 0 && pv0 < 100) ? pv0 : null;
    var em = rm === 'enforce' ? 'enforce' : 'observe';
    mode = pct !== null ? em : ((abs !== null && em === 'enforce') ? 'enforce' : null);
    src = 'DP2_ENGINE_ENV (current production configuration)';
    if (al) {
      var same = (al.mode || null) === mode && ((al.pct === null && pct === null) || al.pct === pct) && (mode === null || al.pct !== null || (al.abs || 0) === (abs || 0));
      if (!same) { out.alertDiffers = true; src += ' — the last sync\'s cash_floor alert describes a different floor; the next sync will match'; }
    }
  } else if (al) {
    abs = al.abs; pct = al.pct; mode = al.mode; src = 'engine cash_floor alert (last sync)';
  } else if (t && t.kpiDeployable !== null && t.kpiDeployable !== undefined && t.panelCash !== null && t.panelCash !== undefined) {
    // v1.2.22: no paste and no alert — the last build's own deployable KPI shows the reserve it took (deployable =
    // cash + proceeds − reserve). The build does not show whether that reserve binds sizing, so it is treated as
    // binding (conservative: research never spends cash production may keep).
    var obs = Math.max(0, (t.panelCash || 0) + Math.max(0, t.panelProceeds || 0) - t.kpiDeployable);
    if (obs > 0.5) { abs = Math.round(obs); mode = 'enforce'; out.observed = true; src = 'the last build\'s deployable KPI (panel cash ' + dp2Fmt_(t.panelCash) + (t.panelProceeds ? ' + proceeds ' + dp2Fmt_(t.panelProceeds) : '') + ' − deployable ' + dp2Fmt_(t.kpiDeployable) + '; its mode is not shown — treated as binding)'; }
  }
  out.absUnstated = !!(!env.present && cf && pct !== null && abs === null);
  out.abs = abs; out.pct = pct; out.mode = mode || 'off';
  if (mode === 'enforce') {
    out.floor = pct !== null ? Math.max(abs || 0, pct / 100 * nav) : (abs || 0);
    out.sar = Math.min(cash, out.floor);
    out.source = src + ': ' + (pct !== null ? pct + '% of NAV ' + dp2Fmt_(nav) + (abs ? ' or the absolute ' + dp2Fmt_(abs) + ', the stricter' : '') : 'absolute reserve ' + dp2Fmt_(abs || 0)) + ' ENFORCED → ' + dp2Fmt_(out.sar) + ' SAR kept out of sizing' + (out.absUnstated ? ' (the alert names no absolute reserve; an engine before 1.27.4 omits a lower one — paste DP2_ENGINE_ENV to use the configured value)' : '');
  } else if (mode === 'observe') {
    out.source = src + ': floor in OBSERVE mode — nothing taken from the sizing budget';
  } else {
    out.source = src ? src + ': no binding reserve' : 'no cash_floor alert on the Top_10 sheet and no DP2_ENGINE_ENV — the engine takes no reserve';
  }
  return out;
}
/* One shared research allocation per execution: plans → allocation → funding plans on both bases. */
var DP2A_MEMO_ = null;   // { key: '<cash>|<fx>', alloc } — v1.2.2: a different cash figure or fx recomputes instead of returning the memo
function dp2ResearchAllocation_(t, led, mp, ib, cashSar, fx, xbars) {
  var memoKey = String(Math.round((cashSar || 0) * 100) / 100) + '|' + String(Math.round((fx || 0) * 10000) / 10000);
  if (DP2A_MEMO_ && DP2A_MEMO_.key === memoKey) return DP2A_MEMO_.alloc;
  var eq = [], fi = [], i;
  for (i = 0; i < led.lots.length; i++) {
    var lot = led.lots[i], m = mp[lot.symbol] || {};
    var isFI = /fixed income|sukuk/i.test(m.assetClass || '') || /sukuk/i.test(lot.name || '');
    if (!lot.mp) lot.mp = m;
    (isFI ? fi : eq).push(lot);
  }
  var pv = 0; for (i = 0; i < led.lots.length; i++) pv += led.lots[i].mvSar || 0;
  var qmap = {}; for (i = 0; i < t.qualified.length; i++) qmap[dp2Str_(t.qualified[i]['Symbol']).trim()] = t.qualified[i];
  var seatMap = {}; for (i = 0; i < t.seats.length; i++) seatMap[dp2Str_(t.seats[i]['Symbol']).trim()] = t.seats[i];
  var cfg0 = dp2ProdConfig_(t);
  var plans = dp2PlanSeats_(t, fx, xbars, qmap, cfg0);
  // v1.2.20: ONE production configuration for the whole build (DP2_ENGINE_ENV + the Top_10 panel + the engine version)
  var cfg = cfg0;
  // the engine's portfolio sector context: every holding (sukuk included, as pf["holdings"]), sector names normalized
  // like the engine (TFB_OPP_SECTOR_NORMALIZE), cap = criteria pf_max_sector_pct (TFB_OPP_PF_MAX_SECTOR_PCT, default 30)
  var mkSec = function () { var o = { sectors: {}, maxPct: cfg.pfMaxSectorPct, available: led.lots.length > 0 }; for (var j = 0; j < led.lots.length; j++) { var lj = led.lots[j], mj = lj.mp || mp[lj.symbol] || {}; var sName = cfg.sector(mj.sector || 'Unknown'); o.sectors[sName] = (o.sectors[sName] || 0) + (lj.mvSar || 0); } return o; };
  var secCtx = mkSec();
  var reserve = dp2CashReserve_(t, cashSar, (cashSar || 0) + pv, cfg);   // v1.2.15: the engine's reserve, not a hard-coded 10 %
  // the research view is the conviction rule (the owner's target); the funding plans follow production's mode
  var cohortA = dp2Cohort_(t);   // v1.2.31: an engine board is mirrored ticket for ticket (mode 'engine': no re-sizing, no research needs)
  var alloc = dp2Allocate_(plans, cashSar, pv, secCtx, reserve.sar, cfg, cohortA.basis === 'engine' ? 'engine' : 'conviction');
  alloc.secCtx = secCtx; alloc.reserve = reserve; alloc.cfg = cfg; alloc.cohort = cohortA;
  var allocP = (cfg.sizingMode === 'conviction' || cohortA.basis === 'engine') ? alloc : dp2Allocate_(plans, cashSar, pv, mkSec(), reserve.sar, cfg, 'cap');
  alloc.prod = allocP; alloc.needsProd = allocP.needs;
  var holdings = dp2RotationHoldings_(eq, fi, ib, qmap, seatMap, cfg);
  alloc.holdings = holdings;
  var rotParams = cfg.rot;
  alloc.rotParams = rotParams;
  if (cfg.planReady) {
    alloc.plans12 = dp2FundingPlans_(allocP.needs, allocP.deployable - allocP.allocated, holdings, '12m', rotParams);
    alloc.plans3 = dp2FundingPlans_(allocP.needs, allocP.deployable - allocP.allocated, holdings, '3m', rotParams);
  } else {
    // v1.2.18 / v1.2.20: no switch is planned unless production's sizing and funding configuration is mirrored
    alloc.plans12 = []; alloc.plans3 = [];
    alloc.fundingWithheld = 'rotation plans withheld — ' + cfg.issues.join('; ');
  }
  alloc.rotation12 = null; alloc.rotation3 = null;
  for (i = 0; i < alloc.plans12.length; i++) if (alloc.plans12[i].rotation) { alloc.rotation12 = alloc.plans12[i]; break; }
  for (i = 0; i < alloc.plans3.length; i++) if (alloc.plans3[i].rotation) { alloc.rotation3 = alloc.plans3[i]; break; }
  // v1.2.14: the production basis decides which plan list is executable; the other is shown as research only
  alloc.basisInfo = dp2RotationBasisInfo_(t, cfg);   // v1.2.21: the current configuration decides when pasted
  alloc.basis = alloc.basisInfo.basis;
  alloc.rotationProd = alloc.basis === 'plan3m' ? alloc.rotation3 : alloc.rotation12;
  alloc.rotationOther = alloc.basis === 'plan3m' ? alloc.rotation12 : alloc.rotation3;
  alloc.plansProd = alloc.basis === 'plan3m' ? alloc.plans3 : alloc.plans12;
  alloc.cashKey = memoKey;
  DP2A_MEMO_ = { key: memoKey, alloc: alloc };
  return alloc;
}

/* ========================================================= PORTFOLIO_DECISION_v2 */
function buildPortfolioDecisionV2() {
  dp2RunStart_();   // v1.2.23
  var ss = dp2Ss_();
  var kv = dp2ReadStatusKV_();
  var feed = dp2ParseFeed_(kv);
  var pd = dp2ReadPortfolioDecision_();
  var led = dp2ReadLedger_();
  var mp = dp2ReadMyPortfolio_();
  var ib = dp2ReadIbkr_();
  var s1 = dp2ReadS1_();
  var switches = dp2ReadShadowSwitch_();
  var t10 = dp2ReadTop10_();   // v1.4.1: the last finished render when the main page holds no seats
  var fin = dp2FinBroker_(dp2ReadFinal_(), ib, led);   // v1.4.0 [ONE-DECISION]

  var fx = dp2Num_(ib.account['fx_usd_sar']) || pd.fx || DP2.FX_DEFAULT;
  // v1.2.2: the same cash basis as Top_10_Investments_v2 (dp2CashBasis_), so NAV, floor, deployable and the shared allocation agree
  var cb = dp2CashBasis_(t10, ib, fx);
  var cashSar = cb.sar;
  var cashSource = cb.source;

  // lots: equities vs fixed income
  var eq = [], fi = [];
  for (var i = 0; i < led.lots.length; i++) {
    var lot = led.lots[i];
    var m = mp[lot.symbol] || {};
    var isFI = /fixed income|sukuk/i.test(m.assetClass || '') || /sukuk/i.test(lot.name || '');
    lot.mp = m;
    (isFI ? fi : eq).push(lot);
  }
  // price history for the dynamic exits (backend route → Yahoo → Stooq → cache); never fatal for the page
  var xbars = {};
  var oldestEntry = '';
  for (var oe = 0; oe < eq.length; oe++) { var od = dp2DateStr_(eq[oe].buyDate); if (od && (!oldestEntry || od < oldestEntry)) oldestEntry = od; }
  try { xbars = dp2LoadBars_(eq.map(function (l) { return l.symbol; }), oldestEntry); } catch (eX) { xbars = {}; }   // v1.2.11: history back to the oldest entry
  // v1.2.33 [EXIT-SANITY]: the gate (read once per execution); the dividend tab and today's date only while it is on
  var xSan = dp2ExitSanityOn_(), divTab = xSan ? dp2DivTab_() : null, divTax = xSan ? dp2DivTax_() : null, xToday = xSan ? dp2Today_().slice(0, 10) : '';
  var divLog = xSan ? dp2DivLog_() : null;   // v1.4.7 [DIV-LOG]
  // research allocation + rotation (shared with Top_10_Investments_v2; seat bars are memoized for that page)
  var alloc = null;
  try {
    var planSyms = [], coPd = dp2Cohort_(t10); for (var pi = 0; pi < t10.seats.length; pi++) { if (coPd.member(t10.seats[pi])) planSyms.push(dp2Str_(t10.seats[pi]['Symbol']).trim()); }   // v1.2.31: the sizing cohort's bars (legacy: the FAST-TRACK seats)
    var seatBars = {}; try { seatBars = dp2LoadBars_(planSyms); } catch (eS) { seatBars = {}; }
    alloc = dp2ResearchAllocation_(t10, led, mp, ib, cashSar || 0, fx, seatBars);
  } catch (eA) { alloc = null; }
  var eqSar = 0, fiSar = 0, unrealEqSar = 0, activeTotal = 0;
  for (i = 0; i < eq.length; i++) { eqSar += eq[i].mvSar || 0; unrealEqSar += eq[i].unrealSar || 0; activeTotal += eq[i].totalReturnSar || 0; }
  for (i = 0; i < fi.length; i++) { fiSar += fi[i].mvSar || 0; activeTotal += fi[i].totalReturnSar || 0; }
  var navSar = (cashSar || 0) + eqSar + fiSar;
  var floorSar = navSar * DP2.CASH_FLOOR_PCT;
  var deploySar = (cashSar || 0) - floorSar;

  // TWR
  var twr = null, twrPeak = null, twrTrough = null, twrPeakDate = '', twrTroughDate = '', twrRows = [], twrMaxDD = null, twrMaxDDDate = '';
  if (ib.nav.length > 1) {
    var base = 1 + ib.nav[0].cps, runPeak = null;
    for (i = 0; i < ib.nav.length; i++) {
      var v = (1 + ib.nav[i].cps) / base - 1;
      twrRows.push([ib.nav[i].date, v]);
      if (twrPeak === null || v > twrPeak) { twrPeak = v; twrPeakDate = ib.nav[i].date; }
      if (twrTrough === null || v < twrTrough) { twrTrough = v; twrTroughDate = ib.nav[i].date; }
      // v1.2.4 (review finding): max drawdown = worst decline from a PRECEDING peak (running peak), not global trough / global peak
      if (runPeak === null || v > runPeak) runPeak = v;
      var dd = (1 + v) / (1 + runPeak) - 1;
      if (twrMaxDD === null || dd < twrMaxDD) { twrMaxDD = dd; twrMaxDDDate = ib.nav[i].date; }
    }
    twr = twrRows[twrRows.length - 1][1];
  }
  var twrInception = ib.nav.length ? ib.nav[ib.nav.length - 1].cps * 100 : null;   // v1.4.17 [INCEPTION-TWR]: the broker's own series, its last day

  // evidence
  var evState = pd.evidence ? pd.evidence.state : 'UNKNOWN';
  var evSent = /SENT|OK|FRESH/.test(evState) && !/NOT/.test(evState); var evExp = evSent ? dp2EvidenceExpiry_(pd, new Date().getTime()) : null; var evFresh = evSent && evExp !== null && evExp.live === true; if (evSent && !evFresh) evState = evExp === null ? 'SENT, capture time unknown' : 'EXPIRED at ' + evExp.hm + ' (capture ' + evExp.capture + ' + ' + evExp.limit + ' min)';   // v1.2.30
  var certified = evFresh && pd.readiness === 'VERIFIED' && pd.state === 'OK' && !!feed.run && pd.receiptRun === feed.run && dp2FeedView_(feed, new Date().getTime()).live === true;   // v1.2.30: a blocked, superseded or expired feed never certifies
  var stateChip = certified ? ['CERTIFIED', 'green'] : ['UNCERTIFIED', 'amber'];

  // trades
  var wins = [], losses = [], net = 0;
  for (i = 0; i < ib.trades.length; i++) { var p = ib.trades[i].pnl; if (p === null) continue; net += p; (p >= 0 ? wins : losses).push(ib.trades[i]); }
  var avgWin = wins.length ? wins.reduce(function (a, t) { return a + t.pnl; }, 0) / wins.length : null;
  var avgLoss = losses.length ? losses.reduce(function (a, t) { return a + t.pnl; }, 0) / losses.length : null;
  var winRate = ib.trades.length ? wins.length / ib.trades.length : null;
  var expectancy = (winRate !== null && avgWin !== null && avgLoss !== null) ? winRate * avgWin + (1 - winRate) * avgLoss : null;
  var stopOuts = 0; for (i = 0; i < losses.length; i++) if (/stop/i.test(losses[i].exit)) stopOuts++;

  // ---------------------------------------------------------------- render
  if (dp2DrawLate_('pd')) return { rows: 0, late: true, ms: dp2RunElapsed_() };   // v1.3.0 [REFRESH-SLOTS]; v1.4.12 [RUN-GUARD]
  var sh = dp2Sheet_(DP2.SHEET_PD, true);
  dp2ResetSheet_(sh); dp2FinOffRule_(sh, fin);   // v1.4.18 [FEED-GUARD]
  dp2ChartsBegin_(DP2.SHEET_CHARTS_PD);
  var row = 1;
  var reason = 'source readiness ' + (pd.readiness || 'n/a') + (pd.receiptRun ? ' (run ' + pd.receiptRun + ')' : '') +
    ' \u00b7 IBKR evidence ' + evState + (pd.evidence && pd.evidence.age ? ' \u2014 capture ' + pd.evidence.capture + ', ' + pd.evidence.age + ' old when Portfolio_Decision ran (limit ' + pd.evidence.limit + ' m)' : '') +   // v1.2.30
    ' · feed ' + (feed.state ? dp2FeedView_(feed, new Date().getTime()).label : 'n/a') + (feed.blocker && !feed.supersededBy ? ' (' + feed.blocker + ')' : '') + (feed.reasons ? ' → ' + feed.reasons : '');
  dp2Header_(sh, row, 'PORTFOLIO DECISION — v2', stateChip[0], stateChip[1], 'page built ' + dp2Today_() + ' \u00b7 decision (Portfolio_Decision run) ' + (pd.lastRun || 'n/a') + (evExp ? ' \u00b7 IBKR capture ' + evExp.capture + (evExp.live ? ' valid to ' : ' expired ') + evExp.hm : '') + ' \u00b7 FX ' + fx);
  row++;
  dp2Line_(sh, row, reason, { color: DP2C.ink, size: 9.5, bg: DP2C.surface, height: 30 }); row++;
  if (fin.on) { dp2Line_(sh, row, dp2FinT_(fin, 'ONE DECISION PER STOCK: the Exit signal column and ACTIONS TODAY show the Today Action Plan\'s final decision (' + DP2_FINAL_SHEET + (fin.ok ? ' of ' + fin.at + ' Riyadh' : ': ' + fin.why) + '). This page\'s own trailing rule is analysis ("v2 rule") and gives no order.', 'ONE DECISION PER STOCK \u2014 ' + DP2_FIN_OFF + ': the decisions of ' + fin.at + ' changed or ended after this page was built. Take orders from the Today_Action_Plan page only; nothing on this page is an order.'), { color: fin.ok ? DP2C.navyText : DP2C.amber, size: 9.5, bg: fin.ok ? DP2C.surface : DP2C.amberBg, height: 30, bold: true }); row++; }   // v1.4.0
  dp2Line_(sh, row, 'Sources: ledger ' + (led.status ? led.status.split('|')[0].replace('Last refresh', '').trim() : 'n/a') + ' · cash ' + cashSource + (ib.capture ? ' · IBKR cash and working orders from the read-only capture ' + dp2Str_(ib.account['as_of'] || 'n/a') + (ib.ageH !== null ? ' (' + dp2Fmt_(ib.ageH, 0) + ' h old' + (ib.stale ? ', STALE' : '') + ')' : '') + '; trades and TWR from the _IBKR_* tabs' : ' · IBKR orders/trades/TWR from the _IBKR_* tabs (' + (ib.tabs.account ? dp2Str_(ib.account['as_of'] || 'n/a') + (ib.ageH !== null ? ', ' + dp2Fmt_(ib.ageH, 0) + ' h old' : '') + (ib.stale ? ' — STALE manual snapshot' : '') : 'MISSING — no broker snapshot; cash from ' + cashSource) + ')' + (ib.captureNote ? ' — capture: ' + ib.captureNote : '')) + ' · My_Portfolio quotes', { size: 8.5, bg: DP2C.surface, height: 20 }); row++;
  sh.setFrozenRows(row - 1);
  row++;

  // tiles
  var tiles = [
    { label: 'NAV', value: dp2Fmt_(navSar) + ' SAR', sub: 'equities ' + dp2Fmt_(eqSar) + ' + sukuk ' + dp2Fmt_(fiSar) + ' + cash ' + dp2Fmt_(cashSar) },
    { label: 'Equities', value: dp2Fmt_(eqSar) + ' SAR', sub: dp2PctPlain_(navSar ? eqSar / navSar * 100 : null) + ' · ' + eq.length + ' lots · unrealized ' + dp2Signed_(unrealEqSar) + ' SAR' },
    { label: 'Sukuk', value: dp2Fmt_(fiSar) + ' SAR', sub: dp2PctPlain_(navSar ? fiSar / navSar * 100 : null) + ' · ' + (fi.length ? fi.map(function (l) { return l.symbol + (pd.excluded && pd.excluded.indexOf(l.symbol) >= 0 ? ' (outside execution scope)' : ''); }).join(', ') : 'none') },
    { label: 'Cash', value: dp2Fmt_(cashSar) + ' SAR', sub: dp2PctPlain_(navSar ? (cashSar || 0) / navSar * 100 : null) + ' · floor 10% = ' + dp2Fmt_(floorSar) },
    { label: 'Deployable', value: dp2Fmt_(alloc ? alloc.deployable : deploySar) + ' SAR', sub: (alloc && alloc.reserve ? 'engine reserve ' + dp2Fmt_(alloc.floorSar) + ' SAR (' + alloc.reserve.mode + ') · PF 10% policy floor ' + dp2Fmt_(floorSar) : 'after PF 10% floor ' + dp2Fmt_(floorSar)) + ' · Tranche 0 (S-1 ' + (s1.verdict || 'n/a') + ')' },
    { label: 'Unrealized', value: dp2Signed_(unrealEqSar) + ' SAR', sub: 'equity lots, ledger · active lots total ' + dp2Signed_(activeTotal) + ' SAR', color: unrealEqSar >= 0 ? DP2C.green : DP2C.red },
    { label: 'Return (TWR)', value: twr === null ? 'n/a' : dp2Pct_(twr * 100, 1), sub: twr === null ? 'add rows to _IBKR_NAV_History' : 'since ' + (twrRows[0][0]) + ' · inception ' + dp2Pct_(twrInception, 1) + ' · max DD ' + (twrMaxDD === null ? 'n/a' : dp2Pct_(twrMaxDD * 100, 1) + ' (to ' + (dp2DateStr_(twrMaxDDDate) || dp2Str_(twrMaxDDDate)) + ')'), color: (twr !== null && twr >= 0) ? DP2C.green : DP2C.red },
    { label: 'Feed / S-1', value: feed.state ? dp2FeedView_(feed, new Date().getTime()).label : 'n/a', sub: 'S-1 ' + (s1.verdict || 'n/a') + ' · calibration ' + (/as_of=([0-9-]+)/.exec(kv['TFB Calibration'] || '') || ['', 'n/a'])[1], color: feed.state ? dp2FeedView_(feed, new Date().getTime()).color : DP2C.red }
  ];
  row = dp2Tiles_(sh, row, tiles); row++;

  // charts row
  var cTop = row;
  dp2Section_(sh, row, 1, 8, 'ACCOUNT RETURN — IBKR, time-weighted', twrRows.length ? ('Rebased to ' + twrRows[0][0] + '. Peak ' + dp2Pct_(twrPeak * 100, 1) + ' (' + twrPeakDate + '), trough ' + dp2Pct_(twrTrough * 100, 1) + ' (' + twrTroughDate + '), now ' + dp2Pct_(twr * 100, 1) + '. Deposits do not move this line.') : 'No rows in _IBKR_NAV_History yet.');
  dp2Section_(sh, row, 9, 16, 'ALLOCATION AND LIMITS', 'Composition of NAV; sector weights vs the 15% position / 30% sector caps (PF panel).');
  row += 2;
  var chartRow = row;
  for (i = 0; i < 12; i++) { dp2Range_(sh, row + i, 1, 16).setBackground(DP2C.surface); }
  row += 12;
  if (twrRows.length) {
    var rngTwr = dp2ChartData_('TWR', ['Date', 'TWR since funded'], twrRows, '0.0%');
    dp2Chart_(sh, 'AREA', rngTwr, chartRow, 1, { width: 680, height: 250, colors: [DP2C.blue], lineWidth: 2,
      title: 'Account return - IBKR, time-weighted (deposits excluded)', titleTextStyle: { color: DP2C.ink, fontSize: 11, bold: true },
      vAxis: { title: 'TWR since funded', gridlines: { color: '#e1e0d9' }, textStyle: { color: DP2C.muted, fontSize: 9 }, titleTextStyle: { color: DP2C.ink2, fontSize: 9, italic: false } },
      hAxis: { textStyle: { color: DP2C.muted, fontSize: 9 }, slantedText: true, slantedTextAngle: 30 } });
  }
  var allocRows = [['Equities', eqSar], ['Sukuk', fiSar], ['Cash', cashSar || 0]];
  var sectorRows = [];
  var capPos = dp2Num_(pd.panel['PF: Max Position %']) || 15, capSec = dp2Num_(pd.panel['PF: Max Sector %']) || 30;
  var secMap = {};
  for (i = 0; i < eq.length; i++) { var sec = (eq[i].mp && eq[i].mp.sector) || 'Other'; secMap[sec] = (secMap[sec] || 0) + (eq[i].mvSar || 0); }
  for (var sk in secMap) if (secMap.hasOwnProperty(sk)) sectorRows.push([sk, navSar ? secMap[sk] / navSar : 0, capSec / 100]);
  sectorRows.sort(function (a, b) { return b[1] - a[1]; });
  var compRows = [['Equities', navSar ? eqSar / navSar : 0], ['Sukuk', navSar ? fiSar / navSar : 0], ['Cash', navSar ? (cashSar || 0) / navSar : 0]].concat([['— cash floor', DP2.CASH_FLOOR_PCT]]);
  // 1.2.27: composition of NAV as a 3-D pie (slice = share of NAV); sector weights vs the cap as bars beside it.
  var pieRows = [['Equities', navSar ? eqSar / navSar : 0], ['Sukuk', navSar ? fiSar / navSar : 0], ['Cash', navSar ? (cashSar || 0) / navSar : 0]].filter(function (r) { return r[1] > 0; });
  var rngPie = dp2ChartData_('Allocation', ['Bucket', 'Share of NAV'], pieRows, '0.0%');
  dp2Chart_(sh, 'PIE', rngPie, chartRow, 9, { width: sectorRows.length ? 330 : 680, height: 250, is3D: true, pieSliceText: 'percentage',
    colors: [DP2C.blue, DP2C.orange, DP2C.grey], legend: { position: 'right', textStyle: { color: DP2C.ink2, fontSize: 9 } },
    title: 'Composition of NAV ' + dp2Fmt_(navSar) + ' SAR - cash floor ' + dp2PctPlain_(DP2.CASH_FLOOR_PCT * 100, 0) + ' of NAV',
    titleTextStyle: { color: DP2C.ink, fontSize: 11, bold: true } });
  if (sectorRows.length) {
    var rngSec = dp2ChartData_('Sectors', ['Sector', 'Weight of NAV', 'Cap'], sectorRows, '0%');
    dp2Chart_(sh, 'BAR', rngSec, chartRow, 9, { offsetX: 340, width: 340, height: 250, colors: [DP2C.blue, DP2C.seriesRed],
      title: 'Sector weight vs the ' + capSec + '% cap', titleTextStyle: { color: DP2C.ink, fontSize: 11, bold: true },
      legend: { position: 'top', textStyle: { color: DP2C.ink2, fontSize: 9 } }, series: { 0: { dataLabel: 'value' } },
      hAxis: { minValue: 0, gridlines: { color: '#e1e0d9' }, textStyle: { color: DP2C.muted, fontSize: 9 } },
      vAxis: { textStyle: { color: DP2C.ink2, fontSize: 9 } }, bar: { groupWidth: '60%' } });
  }
  row++;

  // holdings table — dynamic exits
  row = dp2Section_(sh, row, 1, 16, 'HOLDINGS — ledger lots, dynamic exits and IBKR order status', 'Dyn. stop = trailing rule: entry − 2 × ATR14 at entry; breakeven lock after +1R; 2 × ATR under the highest close (1.5 × ATR after +2R); never loosens. SELL NOW = last at/below the dynamic stop, or a profitable name closing below its 10-day average after giving back ≥ 1 ATR. Broker levels from _IBKR_Orders; the fixed broker stop is only a floor — RAISE STOP tells you when to move it.' + (dp2StopRule_() ? ' DP2_STOP_RULE: lots entered from ' + dp2StopRule_().from + ' use a fixed stop ' + DP2X.FIXED_STOP_PCT + '% under the entry and a time stop after ' + DP2X.TIME_STOP_SESSIONS + ' sessions.' : ''));
  var hdrs = ['Symbol', 'Name · sector', '3-month close', 'Qty', 'Avg cost', 'Last', 'Value SAR', '% NAV', dp2ReturnColOn_() ? 'Return' : 'Unreal.', 'Broker TP / stop', 'Dyn. stop (trail)', 'Exit engine', 'Order status (IBKR)', 'Exit signal'];
  var spans = [1, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 1, 1];
  var trows = [], sigKinds = [], exitItems = [];
  var brackets = {};
  var actions = [];
  var limitsRows = [];
  var workingBrackets = 0, xFresh = 0, xTotal = 0, xSources = {}, xBarsAsOf = '';
  var exitAck = dp2ExitAckMap_();   // v1.2.5: acknowledged rule exits { symbol: 'yyyy-MM-dd' }
  // v1.2.12: the ledger may hold several lots per symbol — stop coverage is judged on the POSITION (sum of the lots'
  // shares) and the alert state is keyed per lot (symbol@entry#n)
  // v1.4.18: with the final decisions on a position is a security, whatever its lots are called: its shares, its lots and its protective
  // orders are counted once (dp2SecKey_). Its orders are those whose own name is proven to be it (dp2PosBracket_); one that may be it and is
  // not proven leaves the broker's side unknown: verify, never place.
  var bracketOf = function (sy) { return fin.on ? dp2PosBracket_(ib, sy) : dp2BracketFor_(ib.orders, dp2YahooKey_(sy)); };
  var posOf = function (sy) { return fin.on ? (dp2SecKey_(sy) || sy) : sy; }, acted = {};
  var sharesBySym = {}, lotSeq = {}, lotsBySym = {};
  for (var sb = 0; sb < eq.length; sb++) { var pk = posOf(eq[sb].symbol); sharesBySym[pk] = (sharesBySym[pk] || 0) + (eq[sb].shares || 0); lotsBySym[pk] = (lotsBySym[pk] || 0) + 1; }
  // v1.2.13 (review finding): the position's active stop quantity is ALLOCATED to the lots oldest-first, so the uncovered
  // shares are instructed once in total (never once per lot) and each lot knows its own covered quantity
  var lotCover = {}, coverLeft = {};
  (function () {
    var order = eq.slice().sort(function (a1, b1) { var da = dp2DateStr_(a1.buyDate), db = dp2DateStr_(b1.buyDate); return da < db ? -1 : (da > db ? 1 : 0); });
    for (var ci = 0; ci < order.length; ci++) {
      var lc = order[ci], ck = posOf(lc.symbol), bq = bracketOf(lc.symbol);
      if (!ib.ordersKnown) { lotCover[lc.symbol + '|' + ci] = null; continue; }
      if (coverLeft[ck] === undefined) coverLeft[ck] = bq.stopQty || 0;
      var cov = Math.min(lc.shares || 0, coverLeft[ck]); coverLeft[ck] -= cov;
      lc.__cover = cov;   // attached to the lot object (same object the main loop iterates)
    }
  })();
  for (i = 0; i < eq.length; i++) {
    var l = eq[i], m2 = l.mp || {};
    var br = bracketOf(l.symbol), known = ib.ordersKnown && !br.doubt;   // v1.4.18
    brackets[l.symbol] = br;
    var cost = l.shares ? (l.costBasis / l.shares) : l.buyPrice;
    var lfx = l.fx || fx;
    var xb = xbars[l.symbol] || null;
    var entryDate = dp2DateStr_(l.buyDate);
    // v1.2.9 (review finding): on STALE bars the live last is the cockpit quote (never the cached close), and no
    // actionable alert is issued — the signal is shown and flagged, mailed at most as an advisory.
    var lastOv = (xb && xb.last !== null && !xb.stale) ? xb.last : ((xb && xb.stale && l.price) ? l.price : null);
    var x = (xb && xb.bars && xb.bars.length) ? dp2ExitCompute_(xb.bars, cost, entryDate, lastOv, dp2StopRuleFor_(entryDate)) : null;
    // v1.2.33 [EXIT-SANITY] (gate on only): a history that is not this lot's gives no signal; a dividend is not a fall
    var xMiss = null, xDiv = null;
    if (xSan && xb && xb.bars && xb.bars.length) {
      xMiss = dp2ExitAnchorMiss_(xb.bars, cost, entryDate);
      if (xMiss) x = null;
      else {
        xDiv = dp2ExitDivAdjust_(xb.bars, cost, entryDate, dp2ExitDivsNet_(dp2ExitDivsFor_(xb, l.symbol, divTab, xToday, divLog), divTax ? divTax[dp2Str_(l.symbol).trim().toUpperCase()] : null, entryDate), xToday);   // v1.4.5 [DIV-NET] + v1.4.7 [DIV-LOG]
        if (xDiv.applied.length) x = dp2ExitCompute_(xDiv.bars, xDiv.entry, entryDate, lastOv, dp2StopRuleFor_(entryDate)); else xDiv = null;
      }
    }
    xTotal++;
    if (xb && !xb.stale && x) xFresh++;
    if (xb && xb.source) xSources[xb.source] = true;
    if (x && x.lastDate > xBarsAsOf) xBarsAsOf = x.lastDate;
    var brokerWorking = ib.ordersKnown && br.active > 0;
    var brokerStop = known ? br.stop : null;   // active-status orders only (v1.2.2), from a fresh dated snapshot only (v1.2.5)
    var brokerTp = known ? br.tp : null;
    var posShares = sharesBySym[posOf(l.symbol)] || l.shares, lotOfMany = (lotsBySym[posOf(l.symbol)] || 1) > 1, own = fin.on ? dp2LedgerOf_(ib.held, posOf(l.symbol)) : null;
    if (own && own.n !== null) posShares = own.n;   // v1.4.18: the very position that the decision is compared with (dp2LedgerClash_)
    var bare = !own ? '' : (own.doubt ? 'the shares held are not certain in the ledger' : (own.n > 0 ? '' : 'the ledger holds no shares of it'));   // v1.4.18: then no cover is claimed
    var lotKeyBase = l.symbol + '@' + (entryDate || 'na'); lotSeq[lotKeyBase] = (lotSeq[lotKeyBase] || 0) + 1; var lotKey = lotKeyBase + (lotSeq[lotKeyBase] > 1 ? '#' + lotSeq[lotKeyBase] : '');
    // v1.2.13: acknowledgements are keyed by LOT; a symbol-level acknowledgement is honoured only when the symbol has one lot
    var ackDate = exitAck[lotKey] || (!lotOfMany ? (exitAck[l.symbol] || null) : null);
    var lotCov = known && !bare ? (l.__cover !== undefined ? l.__cover : Math.min(l.shares || 0, br.stopQty || 0)) : null;   // this lot's share of the position's active stop quantity
    var stopForLot = (known && brokerStop && lotCov !== null && lotCov > 0) ? brokerStop : null;
    var sig = dp2ExitSignal_(x, { tp: brokerTp, stop: stopForLot, known: known && !bare, stopQty: lotCov, shares: l.shares, stops: br.stops, lotOfMany: lotOfMany }, l.price, ackDate);
    if (xb && xb.stale && x) { sig.staleBars = true; if (sig.alert) { sig.alert = false; sig.advisory = true; sig.kind = 'amber'; sig.text += ' · STALE BARS (' + dp2Str_(xb.fetched) + ') — verify the quote before acting'; } }
    var last = (x && x.last) ? x.last : l.price;
    var tpPct = (br.tp && last) ? (br.tp / last - 1) * 100 : null;
    var stopEff = x ? x.stop : brokerStop;
    var stopPct = (stopEff && last) ? (stopEff / last - 1) * 100 : null;
    var spark = dp2SparkFormula_(l.symbol);
    var dynTxt = x ? (dp2Fmt_(x.stop, 2) + ' (' + dp2Pct_(stopPct, 1) + ')\n' + (brokerStop ? 'broker ' + dp2Fmt_(brokerStop, 2) + (x.stop >= brokerStop * (1 + DP2X.RAISE_MIN_PCT / 100) ? ' ↑ raise' : '') : (br.lastStop ? 'broker ' + dp2Fmt_(br.lastStop, 2) + ' not working' : 'no broker stop')))
                   : ('—\n' + (brokerStop ? 'broker ' + dp2Fmt_(brokerStop, 2) : (br.lastStop ? 'broker ' + dp2Fmt_(br.lastStop, 2) + ' not working' : 'no broker stop')));
    var engTxt = x ? ('ATR ' + dp2Fmt_(x.atr, 2) + ' · high ' + dp2Fmt_(x.hi, 2) + ' (' + dp2RFmt_(x.gainR) + ' at the high) · now ' + dp2RFmt_(x.lastR) + (x.sma !== null ? ' · SMA10 ' + dp2Fmt_(x.sma, 2) : '') + (x.rule === 'fixed' ? ' \u00b7 fixed stop -' + DP2X.FIXED_STOP_PCT + '%, ' + dp2StopTimeTxt_(x) : ' · trail ' + x.trailMult + '×ATR') + (x.beLocked ? ' · BE locked' : '') + ' · R ' + dp2Fmt_(x.R, 2) + '\n' + (xb.stale ? 'STALE bars (' + dp2Str_(xb.fetched) + ') — ' + dp2Str_(xb.error).slice(0, 60) : dp2Str_(xb.source) + ' · bars to ' + x.lastDate + (xb.marketState ? ' · ' + xb.marketState.toLowerCase() : '')))
                   : (dp2EngineNaWhy_(xb, entryDate) + (m2.rsi !== null && m2.rsi !== undefined ? ' · RSI ' + Math.round(m2.rsi) : ''));
    if (x && x.atrApprox) engTxt += ' · entry ATR approximated (' + x.barsBeforeEntry + ' bars before the entry)';
    if (xMiss) engTxt = dp2ExitAnchorWhy_(xMiss);   // v1.2.33 [EXIT-SANITY]
    else if (xDiv && x) engTxt += ' \u00b7 dividend-adjusted (' + xDiv.applied.map(dp2ExitDivTxt_).join(', ') + ')';
    var ostat;
    if (br.doubt) ostat = 'VERIFY at the broker: ' + br.doubt + (br.n ? ' \u00b7 matched: ' + br.statuses.join(', ') : '');   // v1.4.18
    else if (bare && br.active) ostat = 'VERIFY: working at the broker: ' + [br.stopQty > 0 ? 'a stop on ' + dp2Fmt_(br.stopQty) + ' sh' : '', br.tpQty > 0 ? 'a sale limit on ' + dp2Fmt_(br.tpQty) + ' sh' : ''].filter(function (t) { return !!t; }).join(', ') + '; ' + bare;   // v1.4.18
    else if (!ib.ordersKnown && br.n > 0) { ostat = 'UNVERIFIED — ' + ib.unknownWhy + ' · last listed: ' + br.statuses.join(', ') + ' → paste a fresh connector read'; }
    else if (br.state === 'working' && posShares && br.stopQty > 0 && br.stopQty < posShares - 1e-9) { ostat = 'working since ' + br.placed + ' — stop covers ' + dp2Fmt_(br.stopQty) + ' of the position\'s ' + dp2Fmt_(posShares) + ' sh (partial' + (lotOfMany ? '; this lot ' + dp2Fmt_(l.shares) + ' sh, covered ' + dp2Fmt_(lotCov || 0) : '') + ')'; }   // v1.2.11/12/13
    else if (br.state === 'working') { ostat = 'working since ' + br.placed; workingBrackets++; }
    else if (br.state === 'replaced') { ostat = 'REPLACED — no working successor listed → verify at the broker'; actions.push({ p: 1, t: l.symbol + ' bracket: IBKR lists the ' + dp2Fmt_(br.lastTp, 2) + ' / ' + dp2Fmt_(br.lastStop, 2) + ' pair as REPLACED with no working successor. If nothing is working, ' + dp2Fmt_(l.mvSar) + ' SAR is unprotected — verify before the next US open' + (x ? '; the rule\'s stop is ' + dp2Fmt_(x.stop, 2) : '') + '.' }); }
    else if (br.state === 'inactive') { ostat = 'no active sell order — ' + br.n + ' listed (' + br.statuses.join(', ') + ') → verify at the broker'; actions.push({ p: 1, t: l.symbol + ': every sell order in _IBKR_Orders is ' + br.statuses.join(' / ') + ' — nothing active protects ' + dp2Fmt_(l.mvSar) + ' SAR' + (x ? '; the rule\'s stop is ' + dp2Fmt_(x.stop, 2) : '') + '. Verify at the broker.' }); }
    else if (br.state === 'none') { ostat = ib.ordersKnown ? 'no orders in _IBKR_Orders' : 'broker orders unknown — ' + ib.unknownWhy + (fin.on ? '' : ' (🌱 Seed IBKR Tabs, or paste the connector read)'); }
    else { ostat = 'partial — ' + (brokerStop ? 'stop working, no take-profit' : 'take-profit working, NO STOP') + ' (' + br.active + ' active of ' + br.n + ')'; }
    var actLen0 = actions.length;   // v1.4.0 [ONE-DECISION]: the page's own exit lines below are analysis when the final decision is on
    // actions from the exit signal
    var item = { symbol: l.symbol, lotKey: lotKey, name: l.name, qty: l.shares, entry: cost, entryDate: entryDate, x: x, sig: sig, brokerStop: brokerStop, brokerTp: brokerTp, fx: lfx, mvSar: l.mvSar, source: xb ? xb.source : '', barsAsOf: x ? x.lastDate : '' };
    item.ctl = { stop: stopForLot, known: known && !bare, covered: lotCov, shares: l.shares };   // v1.4.14 [STOP-CONTROL]: what this lot's signal was given
    exitItems.push(item);
    if (sig.staleBars && (sig.code === 'STOP_HIT' || sig.code === 'SELL_NOW' || sig.code === 'EXIT_LATCHED')) {
      // v1.2.12 (review finding): on stale bars the PAGE carries the same verify-only wording as the mail — never a SELL
      actions.push({ p: 1, t: 'VERIFY ' + l.symbol + ' (' + dp2Fmt_(l.shares) + ' sh): the rule reads "' + sig.text.replace(/ · STALE BARS.*$/, '') + '" on CACHED bars (' + dp2Str_(xb && xb.fetched) + '; fetch failed: ' + dp2Str_(xb && xb.error).slice(0, 80) + ') and the cockpit quote ' + dp2Fmt_(last, 2) + '. Confirm the live price and the working stop at the broker — no sale is instructed while the history is stale; the next successful fetch re-evaluates.' });
    } else if (sig.code === 'EXIT_LATCHED') {
      actions.push({ p: 0, t: 'SELL ' + l.symbol + ' (' + dp2Fmt_(l.shares) + ' sh) — rule exit ' + sig.latched.text + ' was never acted on; the lot is outside the rule. Unrealized ' + dp2Signed_((last - cost) * l.shares * lfx) + ' SAR now. Sell, or acknowledge the exit (📊 Decision v2 ▸ ✅ Acknowledge rule exit) to hold by decision under the trailing stop ' + (x ? dp2Fmt_(x.stop, 2) : '—') + '. No order was placed by this page — act at the broker.' });
    } else if (sig.code === 'STOP_HIT' || sig.code === 'SELL_NOW') {
      actions.push({ p: 0, t: 'SELL NOW ' + l.symbol + ' (' + dp2Fmt_(l.shares) + ' sh): ' + dp2ExitLine_(item, fx).why + ' Unrealized ' + dp2Signed_((last - cost) * l.shares * lfx) + ' SAR now' + (brokerStop ? ' vs ' + dp2Signed_((brokerStop - cost) * l.shares * lfx) + ' SAR if the fixed broker stop ' + dp2Fmt_(brokerStop, 2) + ' is left to fill' : '') + '. No order was placed by this page — act at the broker.' });
    } else if (sig.code === 'STOP_NEAR') {
      actions.push({ p: 1, t: l.symbol + ' is ' + dp2PctPlain_(sig.dist, 1) + ' above its dynamic stop ' + dp2Fmt_(x.stop, 2) + ' — a print at or below it is a SELL NOW; decide now whether to pre-empt at ' + dp2Fmt_(last, 2) + (brokerStop ? ' (fixed broker stop ' + dp2Fmt_(brokerStop, 2) + ' is ' + dp2Pct_((brokerStop / last - 1) * 100, 1) + ' away)' : '') + '.' });
    } else if (sig.code === 'STOP_PARTIAL') {
      actions.push({ p: 2, t: l.symbol + (lotOfMany ? ' (lot ' + entryDate + ')' : '') + ': the active stop covers ' + dp2Fmt_(br.stopQty) + ' of the position\'s ' + dp2Fmt_(posShares) + ' sh — place a stop for the uncovered ' + dp2Fmt_(sig.uncovered) + ' sh at ' + dp2Fmt_(x.stop, 2) + (brokerStop && x.stop >= brokerStop * (1 + DP2X.RAISE_MIN_PCT / 100) ? ' and raise the existing stop from ' + dp2Fmt_(brokerStop, 2) + ' to ' + dp2Fmt_(x.stop, 2) : '') + '.' });
    } else if (sig.code === 'RAISE_STOP' || sig.code === 'NO_BROKER_STOP') {
      actions.push({ p: 2, t: l.symbol + ': ' + (sig.code === 'RAISE_STOP' ? 'raise the IBKR stop from ' + dp2Fmt_(brokerStop, 2) + ' to ' + dp2Fmt_(x.stop, 2) : 'place a stop at ' + dp2Fmt_(x.stop, 2) + (sig.lotOfMany && sig.lotShares ? ' for this lot\'s ' + dp2Fmt_(sig.lotShares) + ' sh' : '') + ' (no working stop listed' + (sig.lotOfMany ? ' for this lot' : '') + ')') + (x.rule === 'fixed' ? ' (the fixed rule: ' + DP2X.FIXED_STOP_PCT + '% under the entry, no trailing order; ' + dp2StopTimeTxt_(x) + ').' : ' — or use a trailing stop order, trail amount ' + dp2Fmt_(x.trailMult * x.atr, 2) + ' (' + x.trailMult + ' × ATR); the move at the high is ' + dp2RFmt_(x.gainR) + (x.beLocked ? ', breakeven is locked' : '') + '.') });
    } else if (sig.code === 'TP_WATCH') {
      actions.push({ p: 2, t: l.symbol + ' is ' + dp2Pct_(tpPct, 1) + ' from the broker take-profit ' + dp2Fmt_(br.tp, 2) + '; a fill returns ≈ ' + dp2Fmt_(l.shares * br.tp * lfx) + ' SAR to cash. ' + (x.rule === 'fixed' ? 'Under the fixed rule the stop stays at ' + dp2Fmt_(x.stop, 2) + ' (' + dp2StopTimeTxt_(x) + '): keep the TP to bank the gain, or cancel it and let the time stop close the trade.' : 'Under the trailing rule the TP is optional: cancel it to let the trail (' + dp2Fmt_(x.stop, 2) + ') run the winner, or keep it and bank the gain.') });
    }
    if (xb && xb.stale && x) actions.push({ p: 3, t: l.symbol + ' exit engine is running on cached bars (' + dp2Str_(xb.fetched) + '): ' + dp2Str_(xb.error || 'fetch failed').slice(0, 120) + '.' });
    if (xMiss) actions.push({ p: 1, t: 'CHECK ' + l.symbol + ' (' + dp2Fmt_(l.shares) + ' sh): ' + dp2ExitAnchorWhy_(xMiss).replace(/^exit engine n\/a \u2014 /, '') + '. No exit signal or alert is given for this lot until its symbol prices the shares the broker holds.' });   // v1.2.33
    // rotation (switch) advisory — research mirror of the engine's funding plans
    // v1.2.14 (review finding): only the PRODUCTION basis (dp2RotationBasis_) raises a SWITCH action / advisory; the
    // other basis is a research note on the row, never an instruction
    var rotP = (alloc && alloc.rotationProd && alloc.rotationProd.rotation.symbol === l.symbol) ? alloc.rotationProd : null;
    var rotO = (alloc && alloc.rotationOther && alloc.rotationOther.rotation.symbol === l.symbol) ? alloc.rotationOther : null;
    var bLbl = alloc ? dp2RotationBasisLabel_(alloc.basis) : 'engine 12M', oLbl = alloc && alloc.basis === 'plan3m' ? 'engine 12M' : 'plan 3M';
    if (rotP) {
      item.rotation = { plan: rotP, alt: rotO };
      if (!sig.alert) sig.advisory = true;
      engTxt += '\n↻ rotation candidate → ' + rotP.sym + ' (' + bLbl + ' edge +' + dp2Fmt_(rotP.rotation.edge, 1) + ' pp after cost' + (rotO ? '; ' + oLbl + ' agrees' : '; ' + oLbl + ' does not reach its hurdle') + ')';
      actions.push({ p: 2, t: 'SWITCH (research, ' + bLbl + ' = production basis): ' + rotP.rotation.action.toLowerCase() + ' ' + l.symbol + ' ' + dp2Fmt_(rotP.rotation.proceeds) + ' SAR to fund ' + rotP.sym + ' (' + dp2PctPlain_(rotP.oppRoi, 1) + ' vs ' + l.symbol + ' forward ' + dp2PctPlain_(rotP.rotation.roi, 1) + ' → edge +' + dp2Fmt_(rotP.rotation.edge, 1) + ' pp after ' + (rotP.cost !== undefined ? rotP.cost : DP2A.ROT_COST_PCT) + '% round-trip cost)' + (rotO ? '; the ' + oLbl + ' basis agrees (edge +' + dp2Fmt_(rotO.rotation.edge, 1) + ' pp)' : '; the ' + oLbl + ' basis does not reach its hurdle') + '. Research only — the engine issues the executable plan when the feed is released.' });
    } else if (rotO) {
      engTxt += '\n↻ ' + oLbl + ' basis would rotate → ' + rotO.sym + ' (edge +' + dp2Fmt_(rotO.rotation.edge, 1) + ' pp) — not the production basis (' + bLbl + '), no action';
    }
    var decision = sig.text;
    if (sig.code === 'HOLD' && !certified) decision = 'HOLD · ' + (x && x.rule === 'fixed' ? 'fixed stop' : 'trailing') + ' · uncertified';
    var fc = dp2FinalCell_(fin, l.symbol, decision);   // v1.4.0 [ONE-DECISION]
    if (fin.on) {
      decision = dp2FinT_(fin, fc.text, fc.off);   // v1.4.18 [FEED-GUARD]
      actions.length = actLen0;
      item.rotation = null;   // a switch is the Today Action Plan's call
      item.finalOn = true;   // v1.4.18
      if (fc.row && fc.row.decision === 'SELL' && fc.row.todo) { item.finalTodo = fc.row.todo; sig.advisory = false; }   // the e-mail carries the plan's words (Codex P1, #1000)
      else { sig.alert = false; sig.advisory = false; }
      var fAct = dp2FinalAction_(l.symbol, fc.row); if (fAct && !acted[posOf(l.symbol)]) { acted[posOf(l.symbol)] = true; fAct.fin = true; actions.push(fAct); }   // v1.4.18: one instruction a security, whatever its lots
      // v1.4.18 [FEED-GUARD]: this page's own stop is analysis and asks for nothing; every holding falls back to the same words
      var ownStop = (x ? dp2Fmt_(x.stop, 2) + ' (' + dp2Pct_(stopPct, 1) + ') v2 rule, analysis' : '\u2014') + '\n' + (brokerStop ? 'broker ' + dp2Fmt_(brokerStop, 2) + (bare ? ' \u2014 ' + bare : br.stopQty > 0 && br.stopQty < posShares - 1e-9 ? ' on ' + dp2Fmt_(br.stopQty) + ' of ' + dp2Fmt_(posShares) + ' sh only' : '') : (br.doubt ? br.doubt + ' \u2014 verify first' : !known ? 'broker orders not read' : (br.lastStop ? 'broker ' + dp2Fmt_(br.lastStop, 2) + ' not working' : 'no broker stop')));
      dynTxt = !dp2FinLive_(fin) ? DP2_FIN_OFF + '\n' + ownStop : dp2FinT_(fin, !(fc.row && fc.row.stop) ? ownStop : dp2StopOfRecordText_(fc.row.stop, last, brokerStop, known, br.lastStop, x ? x.stop : null,
          { covered: known ? br.stopQty : null, doubt: br.doubt, shares: posShares, bare: bare, verifyOnly: dp2FinalVerifyOnly_(fc.row) || dp2Str_(fc.row.todo).indexOf(DP2_FIN_VERIFY) === 0 || dp2Str_(fc.row.todo).indexOf(DP2_FIN_VERIFY_HOME) === 0, instead: dp2NoStopNow_(fc.row), planHolds: dp2FinalHoldsStop_(fc.row), noStopAsked: dp2FinalNoStop_(fc.row) }), DP2_FIN_OFF + '\n' + ownStop);   // 1.4.3 [STOP-OF-RECORD]; 1.4.4 planHolds; 1.4.11 noStopAsked; 1.4.18 guarded
    }
    sigKinds.push(fin.on && fc.kind ? fc.kind : sig.kind);
    trows.push([l.symbol, dp2Str_(l.name) + ' · ' + dp2Str_(m2.sector || '') + ' · ' + (l.holdingDays !== null ? l.holdingDays + ' d' : '') + (m2.rsi !== null && m2.rsi !== undefined ? ' · RSI ' + Math.round(m2.rsi) : '') + dp2ReturnNameTxt_(l, lfx, dp2ReturnColOn_()), spark, l.shares, cost, last, l.mvSar, navSar ? l.mvSar / navSar : null, dp2LotReturn_(l, lfx, dp2ReturnColOn_()), (!ib.ordersKnown && br.n > 0 ? (br.lastTp ? dp2Fmt_(br.lastTp, 2) : '—') + ' / ' + (br.lastStop ? dp2Fmt_(br.lastStop, 2) : '—') + '\n(UNVERIFIED — stale/undated snapshot)' : (br.tp ? dp2Fmt_(br.tp, 2) : '—') + ' / ' + (br.stop ? dp2Fmt_(br.stop, 2) : '—') + (br.active === 0 && (br.lastTp || br.lastStop) ? '\n(last ' + (br.lastTp ? dp2Fmt_(br.lastTp, 2) : '—') + ' / ' + (br.lastStop ? dp2Fmt_(br.lastStop, 2) : '—') + ' not working)' : (br.state === 'partial' ? (br.stop ? '\nno active TP' : '\nNO ACTIVE STOP' + (br.lastStop ? ' (last ' + dp2Fmt_(br.lastStop, 2) + ')' : '')) : (tpPct !== null ? '\nTP ' + dp2Pct_(tpPct, 1) : '')))), dynTxt, engTxt, ostat, decision]);
  }
  // v1.2.21 (review finding on 736ccd6): the unfunded-plans / capital-call action is computed once per page (dp2UnfundedAction_)
  var unfundedAct = dp2UnfundedAction_(alloc);
  if (unfundedAct && !fin.on) actions.push(unfundedAct);   // v1.4.0: funding plans are the Top 10 page's analysis
  actions = actions.concat(dp2FinLoose_(fin, exitItems.map(function (it) { return it.symbol; }), fi.map(function (f) { return f.symbol; })));   // v1.4.18 [FEED-GUARD]
  if (dp2FinLive_(fin) && !actions.some(function (a) { return a.fin; })) actions.push({ p: 2, fin: true, quiet: true, t: dp2FinQuiet_(fin, exitItems.map(function (it) { return it.symbol; })) });   // v1.4.18 [FEED-GUARD]: that nothing is asked is a decision too
  if (fin.on && !fin.ok) actions.unshift({ p: 0, t: 'Final decisions not available (' + fin.why + '): take orders from the Today_Action_Plan page only; nothing on this page is an order.' });   // v1.4.0
  for (i = 0; i < fi.length; i++) {
    var f = fi[i];
    sigKinds.push('grey');
    trows.push([f.symbol, dp2Str_(f.name) + ' · fixed income · ' + (f.holdingDays !== null ? f.holdingDays + ' d' : ''), 'no broker series', f.shares, f.shares ? f.costBasis / f.shares : f.buyPrice, f.price, f.mvSar, navSar ? f.mvSar / navSar : null, f.returnPct, '—', '—', 'held for yield · coupons ' + dp2Fmt_(f.dividends) + ' SAR', 'n/a', 'EXCLUDED (PD_EXECUTION_EXCLUDE)']);
  }
  var tableTop = row;
  row = dp2Table_(sh, row, hdrs, trows, { spans: spans, align: ['l', 'l', 'c', 'r', 'r', 'r', 'r', 'r', 'r', 'r', 'r', 'l', 'l', 'l'], fmt: ['', '', '', '#,##0', '0.00', '0.00', '#,##0', '0.0%', '+0.0%;-0.0%', '', '', '', '', ''], wrap: [false, true, false, false, false, false, false, false, false, true, true, true, true, true], rowHeight: 52 });
  // colour: unrealized (col 10), dyn stop (col 12), engine (13-14), order status (15), exit-signal chip (16)
  for (i = 0; i < trows.length; i++) {
    var rr = tableTop + 1 + i;
    var uc = sh.getRange(rr, 10); var uv = trows[i][8];
    if (typeof uv === 'number') uc.setFontColor(uv >= 0 ? DP2C.green : DP2C.red).setFontWeight('bold');
    sh.getRange(rr, 10, 1, 2).setFontSize(8.5);
    var dcol = sh.getRange(rr, 12).setFontSize(8.5).setFontWeight('bold');
    if (sigKinds[i] === 'red') dcol.setFontColor(DP2C.red); else if (sigKinds[i] === 'amber') dcol.setFontColor(DP2C.amber); else if (sigKinds[i] === 'green') dcol.setFontColor(DP2C.green);
    sh.getRange(rr, 13).setFontSize(8).setFontColor(DP2C.ink2);
    var oc = sh.getRange(rr, 15).setFontSize(8.5); var otext = dp2Str_(trows[i][12]);
    oc.setFontColor(/REPLACED|partial/.test(otext) ? DP2C.amber : (/working/.test(otext) ? DP2C.green : DP2C.ink2)).setFontWeight(/REPLACED/.test(otext) ? 'bold' : 'normal');
    var chip = sh.getRange(rr, 16);
    dp2Chip_(chip, dp2Str_(trows[i][13]), sigKinds[i]);
    chip.setFontSize(8.5).setWrap(true);
  }
  // e-mail alerts + state (never fatal for the page)
  var alertRes = { enabled: dp2ExitAlertsEnabled_(), to: dp2ExitAlertTo_(), due: 0, sent: 0, signals: 0, error: exitItems.length ? '' : 'no equity lots' };
  if (exitItems.length) { try { alertRes = dp2ExitAlerts_(exitItems, fx, fin); } catch (eA) { alertRes.error = String(eA && eA.message || eA); } }
  var srcList = Object.keys(xSources).join(', ') || 'none';
  dp2Line_(sh, row, 'Exit engine: ' + xFresh + ' of ' + xTotal + ' lots on fresh bars (' + srcList + (xBarsAsOf ? ', bars to ' + xBarsAsOf : '') + ') · e-mail alerts ' + (alertRes.enabled ? 'ON → ' + (alertRes.to || '(no recipient)') : 'OFF') + ' · ' + (alertRes.sent ? '1 e-mail sent this run (' + alertRes.signals + ' signal' + (alertRes.signals === 1 ? '' : 's') + ')' : (alertRes.due ? alertRes.due + ' signal(s) due, e-mail not sent' : 'nothing new to send')) + (alertRes.error ? ' · ' + alertRes.error : '') + ' · cooldown ' + DP2X.COOLDOWN_H + ' h · state in ' + DP2X.SHEET_STATE + ' · rule parameters in DP2X.', { size: 8.5, color: alertRes.error ? DP2C.amber : DP2C.ink2, bg: DP2C.surface, height: 24 });
  row += 2;

  // trade record + what it means
  row = dp2Section_(sh, row, 1, 8, 'TRADE RECORD — IBKR closed positions (_IBKR_Trades)', 'Realized P&L per closed name after commissions; blue = gain, red = loss.');
  dp2Section_(sh, row - 2, 9, 16, 'WHAT THE TRADE RECORD MEANS', 'Computed from _IBKR_Trades; the ledger total is shown for reconciliation.');
  var tradeTop = row;
  var tRows = ib.trades.slice().sort(function (a, b) { return (b.pnl || 0) - (a.pnl || 0); }).map(function (t) { return [t.symbol + ' · ' + t.exit, t.pnl >= 0 ? t.pnl : 0, t.pnl < 0 ? t.pnl : 0]; });
  var tradeHeight = Math.max(220, 40 + tRows.length * 18);
  var tradeRowsNeeded = Math.ceil(tradeHeight / DP2.ROW_HEIGHT) + 1;
  for (i = 0; i < tradeRowsNeeded; i++) dp2Range_(sh, row + i, 1, 16).setBackground(DP2C.surface);
  if (tRows.length) {
    var rngTr = dp2ChartData_('Trades', ['Closed name', 'Gain USD', 'Loss USD'], tRows.map(function (r) { return [r[0], r[1] ? r[1] : '', r[2] ? r[2] : '']; }));   // 1.2.27: blanks, not zeros -> no '0' labels
    dp2Chart_(sh, 'BAR', rngTr, tradeTop, 1, { width: 680, height: tradeHeight, colors: [DP2C.blue, DP2C.seriesRed], isStacked: true, title: 'Closed trades - realized P&L per name after commissions (USD)', titleTextStyle: { color: DP2C.ink, fontSize: 11, bold: true }, series: { 0: { dataLabel: 'value' }, 1: { dataLabel: 'value' } }, legend: { position: 'top', textStyle: { color: DP2C.ink2, fontSize: 9 } }, hAxis: { gridlines: { color: '#e1e0d9' }, textStyle: { color: DP2C.muted, fontSize: 9 } }, vAxis: { textStyle: { color: DP2C.ink2, fontSize: 9 } }, chartArea: { left: 160, top: 28, width: '68%', height: '80%' }, bar: { groupWidth: '60%' } });
  }
  var statTiles = [
    { label: 'Win rate', value: ib.trades.length ? wins.length + ' / ' + ib.trades.length : 'n/a', sub: winRate !== null ? dp2PctPlain_(winRate * 100, 0) + ' of closed positions' : '', color: (winRate !== null && winRate < 0.45) ? DP2C.red : DP2C.ink },
    { label: 'Payoff ratio', value: (avgWin !== null && avgLoss) ? Math.abs(avgWin / avgLoss).toFixed(2) : 'n/a', sub: (avgWin !== null && avgLoss !== null) ? 'avg win ' + dp2Signed_(avgWin) + ' vs avg loss ' + dp2Signed_(avgLoss) + ' USD' : '' },
    { label: 'Expectancy', value: expectancy !== null ? dp2Signed_(expectancy) + ' USD' : 'n/a', sub: 'per closed trade', color: (expectancy !== null && expectancy < 0) ? DP2C.red : DP2C.ink },
    { label: 'Stop-outs', value: losses.length ? stopOuts + ' / ' + losses.length : 'n/a', sub: 'losses closed by the stop' }
  ];
  // tiles into columns 9..16 (4 tiles × 2 cols)
  var tc = 9;
  for (i = 0; i < statTiles.length; i++) {
    var box = dp2Range_(sh, tradeTop, tc, tc + 1, 3); dp2Box_(box);
    dp2Range_(sh, tradeTop, tc, tc + 1).merge().setNumberFormat('@').setValue(statTiles[i].label.toUpperCase()).setFontSize(8).setFontColor(DP2C.ink2);
    dp2Range_(sh, tradeTop + 1, tc, tc + 1).merge().setNumberFormat('@').setValue(statTiles[i].value).setFontSize(14).setFontWeight('bold').setFontColor(statTiles[i].color || DP2C.ink);
    dp2Range_(sh, tradeTop + 2, tc, tc + 1).merge().setNumberFormat('@').setValue(statTiles[i].sub).setFontSize(8).setFontColor(DP2C.ink2).setWrap(true);
    tc += 2;
  }
  var meaning = 'Net ' + dp2Signed_(net) + ' USD (≈ ' + dp2Signed_(net * fx) + ' SAR) over ' + ib.trades.length + ' closed names. ' +
    (winRate !== null && winRate < 0.45 ? 'Stops sit a few percent below entry while the names move 1–1.5% a day, so the stop is reached far more often than the target: a payoff ratio near 2 cannot carry a ' + dp2PctPlain_(winRate * 100, 0) + ' win rate. ' : '') +
    'D-stop is live on this page as the dynamic exit rule (initial stop 2 × ATR-14, breakeven lock after +1R, trailing stop, SMA10 profit protection); the broker brackets still have to be moved by hand — follow the RAISE STOP actions or replace fixed stops with trailing stop orders.' + (dp2StopRule_() ? ' Lots entered from ' + dp2StopRule_().from + ' follow DP2_STOP_RULE instead: a fixed stop ' + DP2X.FIXED_STOP_PCT + '% under the entry and a time stop after ' + DP2X.TIME_STOP_SESSIONS + ' sessions; keep their stop fixed (no trailing order).' : '') +
    (led.totals.closed !== undefined && led.totals.closed !== null ? ' Ledger closed total (lifetime) ' + dp2Fmt_(led.totals.closed) + ' SAR vs broker realized here ' + dp2Fmt_(net * fx) + ' SAR — reconcile in Broker_Reconciliation.' : '');
  var mRng = dp2Range_(sh, tradeTop + 3, 9, 16, Math.max(3, tradeRowsNeeded - 3)).merge();
  mRng.setValue(meaning).setWrap(true).setVerticalAlignment('top').setFontSize(9.5).setBackground(DP2C.surface).setBorder(true, true, true, true, false, false, DP2C.border, SpreadsheetApp.BorderStyle.SOLID);
  row = tradeTop + tradeRowsNeeded + 1;

  // actions + limits
  if (!evFresh) actions.push({ p: 0, t: 'Portfolio_Decision carries no fresh IBKR evidence (' + evState + (pd.evidence && pd.evidence.age ? ', ' + pd.evidence.age : '') + '): it certifies only when it runs within 14 min of the morning capture — install the capture watcher once (Apps Script editor: run pdInstallCaptureWatcher; Script Property PD_IBKR_EVIDENCE = observe or enforce), or refresh Portfolio_Decision right after the 08:40 capture. The figures above come from the ledger and ' + (ib.capture ? 'the IBKR capture ' : 'the _IBKR_* tabs ') + '(' + dp2Str_(ib.account['as_of'] || 'n/a') + ').' });   // v1.2.22
  var boardAct = dp2BoardTicketsAction_(t10, feed, s1);   // v1.2.31: action 3 follows the feed (null = the 1.2.28 wording below)
  if (fin.on) { /* v1.4.0 [ONE-DECISION]: new buys and switches are the Today Action Plan's (Final_Decisions) */ }
  else if (s1.verdict !== 'PASS' && boardAct) actions.push(boardAct);
  else   // the 1.2.28 wording: DP2_COHORT_LEGACY, a feed that is not a live EXECUTABLE release, or no engine ticket on the board
  if (s1.verdict !== 'PASS') actions.push({ p: 4, t: 'No board-originated capital: S-1 gate ' + (s1.verdict || 'n/a') + (s1.criteria.length ? ' (' + s1.criteria.filter(function (c) { return c.status !== 'PASS'; }).map(function (c) { return c.n + ' ' + c.status; }).join(', ') + ')' : '') + '; deployable ' + dp2Fmt_(deploySar) + ' SAR (after the 10% PF cash floor) stays Tranche 0.' });
  for (i = 0; !fin.on && i < switches.length && i < 1; i++) actions.push({ p: 5, t: 'Switch advisory (Shadow_Board, research only): sell ' + switches[i].sell + ' → buy ' + switches[i].buy + ' Δ ' + dp2Pct_(switches[i].delta, 1) + ' vs hurdle ' + dp2PctPlain_(switches[i].hurdle, 1) + '; not executable while the feed is ' + (feed.state || 'n/a') + '.' });
  // v1.2.12: two lots of one symbol can raise the identical position-level action — show it once
  (function () { var seen = {}, u = []; for (var ai = 0; ai < actions.length; ai++) { if (!seen[actions[ai].t]) { seen[actions[ai].t] = true; u.push(actions[ai]); } } actions = u; })();
  actions.sort(function (a, b) { return a.p - b.p; });
  row = dp2Section_(sh, row, 1, 9, 'ACTIONS TODAY — what is actually asked of the operator', 'Generated from the rules on this page; at most five.');
  dp2Section_(sh, row - 2, 10, 16, 'LIMITS AND GATES', 'Pass / fail against the panel caps and the chain.');
  var actTop = row;
  var maxA = Math.min(5, actions.length), hid = actions.slice(maxA).filter(function (a) { return a.fin && !a.quiet; }).length;
  if (hid) actions.splice(maxA++, 0, { p: 9, fin: true, t: hid + ' more step(s) of the Today Action Plan do not fit here: read all of them on its page.' });   // v1.4.18: a step is never left out in silence
  for (i = 0; i < maxA; i++) { dp2Line_(sh, row + i, actions[i].fin ? dp2FinT_(fin, (i + 1) + '. ' + actions[i].t, (i + 1) + '. ' + DP2_FIN_OFF + ' (the decisions of ' + fin.at + ' are no longer current)') : (i + 1) + '. ' + actions[i].t, { c1: 1, c2: 9, size: 9.5, color: DP2C.ink, bg: DP2C.surface, height: 44 }); }
  var maxEq = 0; for (var s2 in secMap) if (secMap.hasOwnProperty(s2)) maxEq = Math.max(maxEq, secMap[s2]);
  var maxPos = 0; for (i = 0; i < eq.length; i++) maxPos = Math.max(maxPos, eq[i].mvSar || 0);
  limitsRows = [
    ['Position cap ' + capPos + '% NAV', navSar ? dp2PctPlain_(maxPos / navSar * 100, 1) + ' max · ' + (maxPos / navSar * 100 <= capPos ? 'pass' : 'FAIL') : 'n/a', navSar && maxPos / navSar * 100 <= capPos ? DP2C.green : DP2C.red],
    ['Sector cap ' + capSec + '% NAV', navSar ? dp2PctPlain_(maxEq / navSar * 100, 1) + ' max · ' + (maxEq / navSar * 100 <= capSec ? 'pass' : 'FAIL') : 'n/a', navSar && maxEq / navSar * 100 <= capSec ? DP2C.green : DP2C.red],
    ['Cash floor 10% NAV', navSar ? dp2PctPlain_((cashSar || 0) / navSar * 100, 1) + ' · ' + ((cashSar || 0) >= floorSar ? 'pass' : 'FAIL') : 'n/a', (cashSar || 0) >= floorSar ? DP2C.green : DP2C.red],
    ['Cash basis (shared with Top_10_v2)', dp2CashBasisText_(cb), cb.sar === null ? DP2C.red : (cb.warn ? DP2C.amber : DP2C.green)],
    ['Brackets working on every equity lot', workingBrackets + ' of ' + eq.length + (workingBrackets < eq.length ? ' · verify' : ' · pass'), workingBrackets === eq.length ? DP2C.green : DP2C.amber],
    ['Dynamic exit engine on fresh bars', xFresh + ' of ' + xTotal + ' lots · ' + srcList, (xTotal > 0 && xFresh === xTotal) ? DP2C.green : DP2C.amber],
    dp2StopControlOn_() ? (function (c) { return [c.label, c.text, c.kind === 'green' ? DP2C.green : (c.kind === 'grey' ? DP2C.grey : DP2C.amber)]; })(dp2StopControlCore_(exitItems, DP2X.RAISE_MIN_PCT, fin.on)) :   // v1.4.14 [STOP-CONTROL]
    ['Broker stop ≥ dynamic stop on every lot, full quantity', (function () { var n = 0; for (var k = 0; k < exitItems.length; k++) if (exitItems[k].sig.code === 'RAISE_STOP' || exitItems[k].sig.code === 'NO_BROKER_STOP' || exitItems[k].sig.code === 'STOP_PARTIAL') n++; return n ? n + ' lot(s) to raise / place / complete' : 'pass'; })(), (function () { for (var k = 0; k < exitItems.length; k++) if (exitItems[k].sig.code === 'RAISE_STOP' || exitItems[k].sig.code === 'NO_BROKER_STOP' || exitItems[k].sig.code === 'STOP_PARTIAL') return DP2C.amber; return DP2C.green; })()],
    ['SELL NOW signals open', fin.on && !dp2FinLive_(fin) ? 'DECISION UNAVAILABLE' : dp2FinT_(fin, (function () { var n = []; for (var k = 0; k < exitItems.length; k++) if (exitItems[k].sig.alert && !(fin.on && n.some(function (s) { return posOf(s) === posOf(exitItems[k].symbol); }))) n.push(exitItems[k].symbol); return n.length ? n.join(', ') : 'none'; })(), 'DECISION UNAVAILABLE'), fin.on && !dp2FinLive_(fin) ? DP2C.grey : (function () { for (var k = 0; k < exitItems.length; k++) if (exitItems[k].sig.alert) return DP2C.red; return DP2C.green; })(), dp2FinLive_(fin) ? 'none' : undefined],   // v1.4.18: guarded
    ['Rotation candidate (research, ' + (alloc ? dp2RotationBasisLabel_(alloc.basis) : 'engine 12M') + ' = production basis)', alloc && alloc.fundingWithheld ? 'withheld — ' + (alloc.cfg && alloc.cfg.issues.length ? alloc.cfg.issues[0] : 'production configuration not mirrored') : alloc && alloc.rotationProd ? alloc.rotationProd.rotation.action + ' ' + alloc.rotationProd.rotation.symbol + ' → ' + alloc.rotationProd.sym + ' (+' + dp2Fmt_(alloc.rotationProd.rotation.edge, 1) + ' pp)' + (alloc.rotationOther ? '' : ' · other basis: none') : (alloc && alloc.rotationOther ? 'none on the production basis · ' + (alloc.basis === 'plan3m' ? 'engine 12M' : 'plan 3M') + ' would rotate ' + alloc.rotationOther.rotation.symbol + ' → ' + alloc.rotationOther.sym + ' (research only)' : (alloc && (alloc.needsProd || alloc.needs).length ? 'none — capital call' : 'none needed')), alloc && alloc.rotationProd ? DP2C.amber : DP2C.ink],
    ['IBKR evidence freshness \u2264 ' + DP2.EVIDENCE_LIMIT_MIN + ' min', evState + (pd.evidence && pd.evidence.age ? ' \u00b7 ' + pd.evidence.age + ' old at the decision' : ''), evFresh ? DP2C.green : DP2C.red],   // v1.2.30
    ['Source receipt = sync run', (pd.receiptRun || 'n/a') + (feed.run ? ' vs ' + feed.run : '') + ' · ' + (feed.run && pd.receiptRun === feed.run ? 'pass' : 'fail'), feed.run && pd.receiptRun === feed.run ? DP2C.green : DP2C.red],
    ['Decision feed', feed.state ? (function (v) { return v.label + (v.note ? ' - ' + v.note : ''); })(dp2FeedView_(feed, new Date().getTime())) : 'n/a', feed.state ? dp2FeedView_(feed, new Date().getTime()).color : DP2C.red],
    ['S-1 gate', (s1.verdict || 'n/a') + (s1.criteria.length ? ' · pending: ' + s1.criteria.filter(function (c) { return c.status !== 'PASS'; }).map(function (c) { return c.n; }).join(', ') : ''), s1.verdict === 'PASS' ? DP2C.green : DP2C.amber],
    ['Leverage (IBKR)', ib.account['leverage'] !== undefined ? dp2Str_(ib.account['leverage']) + ' · no margin used' : 'n/a', DP2C.green]
  ];
  var limEnd = dp2KV_(sh, actTop, 10, 16, limitsRows);
  row = Math.max(actTop + Math.max(maxA, 1), limEnd) + 1;

  // evidence + ledger
  row = dp2Section_(sh, row, 1, 8, 'EVIDENCE TRAIL', null);
  dp2Section_(sh, row - 1, 9, 16, 'LEDGER AND RECONCILIATION', null);
  var evRows = [
    ['IBKR tabs (_IBKR_Account/Orders/Trades/NAV)', ib.tabs.account ? dp2Str_(ib.account['as_of'] || 'n/a') + (ib.ageH !== null ? ' · ' + dp2Fmt_(ib.ageH, 0) + ' h old' : '') + (ib.stale ? ' · STALE' : '') : 'missing — not seeded (manual snapshot; refresh never seeds it)', ib.tabs.account && !ib.stale ? DP2C.ink : DP2C.amber],
    ['TFB Flex capture (PD_IBKR_EVIDENCE)', evState + (pd.evidence && pd.evidence.capture ? ' · ' + pd.evidence.capture + ' (' + pd.evidence.age + ')' : ''), evFresh ? DP2C.green : DP2C.red],
    ['Source receipt (daily_sync)', pd.receiptRun ? 'run ' + pd.receiptRun : 'n/a'],
    ['Latest sync run (TFB Decision Feed)', feed.run ? 'run ' + feed.run + ' · ' + feed.at : 'n/a'],
    ['Portfolio_Decision last run', pd.lastRun || 'n/a'],
    ['Ledger (_Portfolio_CostBasis)', led.status ? led.status.split('|')[0].replace('Last refresh', '').trim() + ' · ' + (led.totals.activeCount || '?') + ' active · ' + (led.totals.closedCount || '?') + ' closed' : 'n/a'],
    ['Price history (' + DP2X.SHEET_BARS + ')', srcList + (xBarsAsOf ? ' · bars to ' + xBarsAsOf : '') + ' · ' + xFresh + '/' + xTotal + ' fresh', (xTotal > 0 && xFresh === xTotal) ? DP2C.green : DP2C.amber],
    ['Exit alerts (' + DP2X.SHEET_STATE + ')', (alertRes.enabled ? 'ON → ' + (alertRes.to || '(no recipient)') : 'OFF') + (alertRes.sent ? ' · e-mail sent (' + alertRes.signals + ')' : '') + (alertRes.error ? ' · ' + alertRes.error.slice(0, 40) : ''), alertRes.error ? DP2C.amber : DP2C.ink],
    ['Calibration (TFB Calibration)', (kv['TFB Calibration'] || 'n/a').split('|').pop().trim()]
  ];
  var ledRows = [
    ['Realized, closed lots (ledger, lifetime)', led.totals.closed !== undefined ? dp2Fmt_(led.totals.closed) + ' SAR' : 'n/a', (led.totals.closed || 0) < 0 ? DP2C.red : DP2C.green],
    ['Realized, IBKR closed names (_IBKR_Trades)', ib.trades.length ? dp2Fmt_(net * fx) + ' SAR · reconcile' : 'n/a', net < 0 ? DP2C.red : DP2C.green],
    ['Active lots (unrealized + coupons, ledger)', led.totals.active !== undefined ? dp2Fmt_(led.totals.active) + ' SAR' : 'n/a', (led.totals.active || 0) >= 0 ? DP2C.green : DP2C.red],
    ['Lifetime result (ledger)', led.totals.lifetime !== undefined ? dp2Fmt_(led.totals.lifetime) + ' SAR' : 'n/a'],
    ['Switch candidates (Shadow_Board)', switches.length ? switches.map(function (s) { return s.sell + '→' + s.buy + ' ' + dp2Pct_(s.delta, 1); }).join(' · ') : 'none'],
    ['Trade Notes', (function () { var t = dp2Sheet_('_Trade_Notes', false); return t ? Math.max(0, t.getLastRow() - 1) + ' entries' : 'tab missing'; })(), DP2C.amber]
  ];
  var e1 = dp2KV_(sh, row, 1, 8, evRows);
  var e2 = dp2KV_(sh, row, 9, 16, ledRows);
  row = Math.max(e1, e2) + 1;
  dp2Line_(sh, row, 'Decision Pages v2 ' + DP2_VERSION + ' · built ' + dp2Today_() + ' · read-only view over Portfolio_Decision, _Portfolio_CostBasis, My_Portfolio, _Status, S1_Gate, Shadow_Board, the _IBKR_* tabs and the price-history cache (' + DP2X.SHEET_BARS + ') — nothing on this sheet feeds a gate or a ticket, and no broker order is placed, changed or cancelled.', { size: 8, color: DP2C.muted });
  return { rows: row, nav: navSar, cash: cashSar, certified: certified, exits: exitItems.map(function (it) { return { symbol: it.symbol, signal: it.sig.code, stop: it.x ? it.x.stop : null, last: it.sig.last }; }), alerts: alertRes };
}

/* ========================================================= TOP_10_INVESTMENTS_v2 */
function buildTop10V2() {
  dp2RunStart_();   // v1.2.23
  var kv = dp2ReadStatusKV_();
  var feed = dp2ParseFeed_(kv);
  var t = dp2ReadTop10_();
  var gm = dp2ReadGmInvestability_();
  var hit = dp2ReadHitRates_();
  var s1 = dp2ReadS1_();
  var led = dp2ReadLedger_();
  var ib = dp2ReadIbkr_();
  var fin = dp2FinBroker_(dp2ReadFinal_(), ib, led);   // v1.4.0 [ONE-DECISION]
  var fx = dp2Num_(ib.account['fx_usd_sar']) || DP2.FX_DEFAULT;
  // v1.2.2: the same cash basis as Portfolio_Decision_v2 (dp2CashBasis_); the allocation memo is keyed on it
  var cb = dp2CashBasis_(t, ib, fx);
  var cashSar = cb.sar;
  var cashSource = cb.source;
  var navSar = 0;
  for (var i = 0; i < led.lots.length; i++) navSar += led.lots[i].mvSar || 0;
  navSar += cashSar || 0;
  var refSize = navSar * DP2.REF_SIZE_PCT;
  var deploy = (cashSar || 0) - navSar * DP2.CASH_FLOOR_PCT;

  // seats
  var seats = t.seats, fast = [], grace = [];
  for (i = 0; i < seats.length; i++) { var st = dp2Str_(seats[i]['Stability']); if (/FAST-TRACK/.test(st)) fast.push(seats[i]); else if (/GRACE/.test(st)) grace.push(seats[i]); }
  var executable = 0; for (i = 0; i < seats.length; i++) if (dp2Num_(seats[i]['Ticket SAR']) > 0) executable++;
  // price history for the seats (initial dynamic stop = entry − 2 × ATR14); never fatal for the page
  var seatSyms = []; for (i = 0; i < seats.length; i++) { var ssym = dp2Str_(seats[i]['Symbol']).trim(); if (ssym) seatSyms.push(ssym); }
  var xbars = {};
  try { xbars = dp2LoadBars_(seatSyms); } catch (eX) { xbars = {}; }
  // research allocation (conviction mirror) + rotation funding plans
  var mp = dp2ReadMyPortfolio_();
  var alloc = null;
  try { alloc = dp2ResearchAllocation_(t, led, mp, ib, cashSar || 0, fx, xbars); } catch (eA) { alloc = null; }
  var cohort = dp2Cohort_(t), coN = cohort.legacy ? fast.length : (alloc ? alloc.plans.length : (cohort.basis === 'engine' ? cohort.n.engine : cohort.n.active));   // v1.2.31: the sizing cohort and its size (legacy: the FAST-TRACK seats)
  var qualified = t.qualified;
  var qCount = t.qualifiedCount || qualified.length;
  var inv = gm.counts['INVESTABLE'] || null;
  var capSector = dp2Num_(t.panel['T10: Max Per Sector']) || 2;
  var fv = dp2FeedView_(feed, new Date().getTime());   // 1.2.28: release vocabulary (EXECUTABLE / EXPIRED / SYNC RUNNING)
  var pvWhy = (!cohort.legacy && dp2PreviewLabelOn_()) ? dp2PreviewWhy_(executable, fv) : '';   // v1.2.32: '' = the 1.2.31 page
  var state = feed.state ? fv.label : (t.output || 'n/a');
  var chipKind = feed.state ? fv.kind : 'amber';

  if (dp2DrawLate_('t10')) return { rows: 0, late: true, ms: dp2RunElapsed_() };   // v1.3.0 [REFRESH-SLOTS]; v1.4.12 [RUN-GUARD]
  var sh = dp2Sheet_(DP2.SHEET_T10, true);
  dp2ResetSheet_(sh); dp2FinOffRule_(sh, fin);   // v1.4.18 [FEED-GUARD]
  dp2ChartsBegin_(DP2.SHEET_CHARTS_T10);
  var row = 1;
  var pickPl = dp2PickPlaceOn_() ? dp2PickPlaces_(fin, seats, qualified) : { on: false, by: {}, rows: {} };   // v1.4.15 [PICK-PLACE]
  var today = dp2FinalToday_(fin, pickPl.by);   // v1.4.1 [TODAY]
  var unav = fin.on && !fin.ok;   // v1.4.18 [FEED-GUARD]: a page built without the decisions reads as one whose decisions have ended
  if (today || unav) dp2Header_(sh, row, 'TOP 10 INVESTMENTS — DECISION v2', today ? dp2FinT_(fin, today.chip, 'DECISION UNAVAILABLE') : 'DECISION UNAVAILABLE', today ? today.kind : 'grey', 'feed ' + state + ' \u00b7 run ' + (feed.run || 'n/a') + ' \u00b7 cockpit ' + (t.lastRun || 'n/a'));
  else
  dp2Header_(sh, row, 'TOP 10 INVESTMENTS — DECISION v2', state, chipKind, 'run ' + (feed.run || 'n/a') + ' · epoch ' + (t.epoch || 'n/a') + ' · cockpit ' + (t.lastRun || 'n/a'));
  if (dp2RpOn_()) { var rpHr = sh.getRange(row, 13); rpHr.setValue(dp2Str_(rpHr.getValues()[0][0]) + ' \u00b7 page built ' + dp2Today_()); }   // v1.2.34 [RENDER-PRIORITY]
  row++;
  dp2Line_(sh, row, (fv.label === 'SYNC RUNNING' || fv.label === 'EXPIRED' || fv.label === 'EXECUTABLE') ? 'Feed: ' + fv.note : 'Blocker: ' + (feed.blocker || 'none') + (feed.reasons ? ' → ' + feed.reasons : '') + (feed.reasons && /coverage_failed/.test(feed.reasons) ? ' (' + dp2CoverageNote_() + ')' : '') + (feed.reasons && /decision_failed/.test(feed.reasons) ? ' (decision pages ran before the sync landed: receipt run ≠ sync run)' : ''), { color: DP2C.ink, bg: DP2C.surface, height: 30 }); row++;
  var rpNote = dp2RpOn_() ? dp2RpRunningNoteCore_(t.status, t.lastRun, new Date().getTime()) : '';   // v1.2.34 [RENDER-PRIORITY] (gate on only)
  var stShort = dp2StatusShortOn_() ? dp2StatusShortCore_(t.status) : '';   // 1.4.2 [STATUS-LINE]: '' = the 1.4.1 row
  dp2Line_(sh, row, (stShort || 'Status: ' + t.status) + (rpNote ? ' \u2014 ' + rpNote : ''), { size: stShort ? 9 : 8, bg: rpNote ? DP2C.amberBg : DP2C.surface, height: rpNote ? 30 : (stShort ? 22 : 20) });
  if (stShort) { try { sh.getRange(row, 1).setNote(dp2Str_(t.status)); } catch (eNt) {} }   // the full line, on the row's first cell
  row++;
  if (t.fromLastGood) { dp2Line_(sh, row, dp2LastGoodLine_(t), { color: DP2C.amber, size: 9.5, bg: DP2C.amberBg, height: 30, bold: true }); row++; }   // v1.4.1 [LAST-GOOD]
  if (today) { for (var td = 0; td < today.lines.length; td++) { dp2Line_(sh, row, dp2FinT_(fin, today.lines[td].t), { color: today.lines[td].color, size: td === 0 ? 11 : 9.5, bg: td === 0 ? DP2C.headerBg : DP2C.surface, height: td === 0 ? 26 : 22, bold: td === 0 || today.lines[td].bold }); row++; } }   // v1.4.1 [TODAY]
  if (fin.on) { dp2Line_(sh, row, dp2FinT_(fin, 'ONE DECISION PER STOCK: each seat\'s status starts with the Today Action Plan\'s final decision (' + DP2_FINAL_SHEET + (fin.ok ? ' of ' + fin.at + ' Riyadh' : ': ' + fin.why) + '). Alloc SAR / Buy qty show the plan\'s order on a BUY only; the engine sizing is analysis (Flags).', 'ONE DECISION PER STOCK \u2014 ' + DP2_FIN_OFF + ': the decisions of ' + fin.at + ' changed or ended after this page was built. Take orders from the Today_Action_Plan page only; nothing on this page is an order.'), { color: fin.ok ? DP2C.navyText : DP2C.amber, size: 9.5, bg: fin.ok ? DP2C.surface : DP2C.amberBg, height: 30, bold: true }); row++; }   // v1.4.0
  sh.setFrozenRows(row - 1);
  row++;

  var tiles = [
    { label: 'Scanned', value: dp2Fmt_(t.scanned), sub: '4 pages' + (t.duplicates !== null ? ' · ' + t.duplicates + ' duplicates removed' : '') },
    { label: 'Engine INVESTABLE', value: inv !== null ? dp2Fmt_(inv) : 'n/a', sub: gm.total ? dp2PctPlain_(inv / gm.total * 100, 1) + ' of Global_Markets ' + dp2Fmt_(gm.total) : 'Global_Markets column not found' },
    { label: 'Merit-qualified', value: dp2Fmt_(qCount), sub: (t.gapsTotal ? 'of ' + t.gapsTotal + ' audited · ' : '') + (function () { var f = 0; for (var i = 0; i < qualified.length; i++) if (dp2Str_(qualified[i]['Sector']) === 'Financials') f++; return f + ' Financials'; })() },
    { label: 'Held seats', value: dp2Fmt_(seats.length), sub: fast.length + ' fast-track · ' + grace.length + ' grace-held' },
    { label: 'Executable', value: dp2Fmt_(executable), sub: 'of ' + seats.length + ' · ' + (t.output || ''), color: executable > 0 ? DP2C.green : DP2C.red },
    { label: 'Entered cash', value: dp2Fmt_(cashSar) + ' SAR', sub: cashSource + ' · deployable after the engine\'s reserve ' + dp2Fmt_(alloc ? alloc.deployable : deploy) + (alloc && alloc.reserve ? ' (' + (alloc.floorSar > 0 ? 'reserve ' + dp2Fmt_(alloc.floorSar) : 'no reserve') + ')' : '') },
    { label: executable > 0 ? 'Allocated (research)' : 'Sizing preview only', value: alloc ? dp2Fmt_(alloc.allocated) + ' SAR' : 'n/a', sub: alloc ? ((executable > 0 ? '' : 'preview only - nothing executable today - ') + 'of deployable ' + dp2Fmt_(alloc.deployable) + ' - ' + alloc.rows.filter(function (r) { return r.state === 'FUNDED'; }).length + ' of ' + alloc.plans.length + ' plans ' + (executable > 0 ? 'funded' : 'sized') + ' - cap ' + dp2Fmt_(alloc.cap) + '/seat') : 'allocation unavailable', color: alloc && alloc.allocated > 0 && executable > 0 ? DP2C.green : DP2C.grey },
    { label: 'Model evidence', value: (function () { for (var i = 0; i < hit.labels.length; i++) if (hit.labels[i].label === 'INVESTABLE' && hit.labels[i].rate !== null) return dp2PctPlain_(hit.labels[i].rate * 100, 1); return 'n/a'; })(), sub: 'INVESTABLE hit rate, matured records' + dp2EvidenceSinceTxt_(hit.since) + dp2EvidenceRecentTxt_(hit.recent) + dp2EvidenceRestTxt_(hit.rest), color: DP2C.amber }
  ];
  // v1.2.31: the Held seats tile splits the seats by their Stability (active / fast-track / grace-held); an engine board's allocation tile is the
  // engine's, grey and prefixed with the feed state once the release is no longer live (expired, superseded or withdrawn)
  if (!cohort.legacy) { for (var tq = 0; tq < tiles.length; tq++) { if (tiles[tq].label === 'Held seats') tiles[tq].sub = (seats.length - fast.length - grace.length) + ' active \u00b7 ' + fast.length + ' fast-track \u00b7 ' + grace.length + ' grace-held'; else if (tiles[tq].label === 'Allocated (research)' && alloc && alloc.mode === 'engine') { tiles[tq].label = 'Allocated (engine)'; if (!fv.live) { tiles[tq].color = DP2C.grey; tiles[tq].sub = 'feed ' + fv.label + ' - ' + tiles[tq].sub; } } } }
  tiles = dp2OneWordTiles_(tiles, executable, (fin && fin.on && fin.ok) ? dp2FinalBuyCount_(fin) : null, dp2OneWordOn_());   // v1.4.9 [ONE-WORD]
  for (var tf = 0; fin.on && dp2OneWordOn_() && tf < tiles.length; tf++) {   // v1.4.18 [FEED-GUARD]: today's orders, or that there is none
    if (unav && tiles[tf].label === 'Executable') { tiles[tf].label = 'Engine tickets'; tiles[tf].color = DP2C.ink; }
    if (tiles[tf].label === 'Engine tickets' || tiles[tf].label === 'Sizing preview only') tiles[tf].sub = unav ? 'research sizing \u00b7 DECISION UNAVAILABLE' : dp2FinT_(fin, tiles[tf].sub, 'research sizing \u00b7 DECISION UNAVAILABLE');
    if (tiles[tf].label === 'Engine tickets') tiles[tf].fin = fin;
  }
  row = dp2Tiles_(sh, row, tiles); row++;

  // charts: funnel + universe/gates
  row = dp2Section_(sh, row, 1, 8, 'DECISION FUNNEL — where the day stops', 'Each bar = share of the previous stage that survives (not the absolute count).');
  dp2Section_(sh, row - 2, 9, 16, 'UNIVERSE AND GATES', 'Global_Markets investability split and the audited-pool gates (DATA GAPS block).');
  var chartRow = row;
  for (i = 0; i < 12; i++) dp2Range_(sh, row + i, 1, 16).setBackground(DP2C.surface);
  row += 12;
  var stages = [['Scanned → engine INVESTABLE', (inv !== null && t.scanned) ? inv / t.scanned : null, inv],
                ['INVESTABLE → merit-qualified', (inv && qCount) ? qCount / inv : null, qCount],
                ['Qualified → held seats', (qCount && seats.length) ? seats.length / qCount : null, seats.length],
                ['Seats → fast-track plans', seats.length ? fast.length / seats.length : null, fast.length],
                ['Plans → executable', fast.length ? executable / fast.length : 0, executable]];
  if (!cohort.legacy) { stages[3] = ['Seats \u2192 plans', seats.length ? coN / seats.length : null, coN]; stages[4] = ['Plans \u2192 executable', coN ? executable / coN : 0, executable]; }   // v1.2.31: the funnel counts the sizing cohort (engine tickets / active seats), not the FAST-TRACK seats
  var fRows = stages.filter(function (s) { return s[1] !== null; }).map(function (s) { return [s[0] + ' (' + dp2Fmt_(s[2]) + ')', s[1]]; });
  var fSub = stages.map(function (s) { var p = s[0].split('\u2192'); return (p[1] || p[0]).replace(/^\s+|\s+$/g, '') + ' ' + dp2Fmt_(s[2]); }).join('  >  ');   // 1.2.27
  var rngF = dp2ChartData_('Funnel', ['Stage', 'Conversion'], fRows, '0%');
  dp2Chart_(sh, 'BAR', rngF, chartRow, 1, { width: 680, height: 250, colors: [DP2C.blue], series: { 0: { dataLabel: 'value' } },
    title: 'Decision funnel - share of the previous stage that survives', subtitle: fSub, titleTextStyle: { color: DP2C.ink, fontSize: 11, bold: true },
    hAxis: { minValue: 0, maxValue: 1, gridlines: { color: '#e1e0d9' }, textStyle: { color: DP2C.muted, fontSize: 9 } },
    vAxis: { textStyle: { color: DP2C.ink2, fontSize: 9 } }, bar: { groupWidth: '55%' } });
  // 1.2.27: the Global_Markets investability mix as a 3-D pie; the audited-pool gates as their own bars beside it.
  var gmRows = [], gateRows = [];
  var order = ['WATCHLIST', 'INVESTABLE', 'BLOCKED'];
  for (i = 0; i < order.length; i++) if (gm.counts[order[i]]) gmRows.push([order[i].charAt(0) + order[i].slice(1).toLowerCase() + ' (' + dp2Fmt_(gm.counts[order[i]]) + ')', gm.total ? gm.counts[order[i]] / gm.total : 0]);
  for (i = 0; i < t.gaps.length; i++) gateRows.push([t.gaps[i].gate + ' failed (' + dp2Fmt_(t.gaps[i].failed) + ')', t.gapsTotal ? t.gaps[i].failed / t.gapsTotal : 0]);
  if (t.gapsPassed !== null && t.gapsTotal) gateRows.push(['Passed all gates (' + t.gapsPassed + ')', t.gapsPassed / t.gapsTotal]);
  var rngGm = dp2ChartData_('Universe', ['Bucket', 'Share'], gmRows, '0.0%');
  dp2Chart_(sh, 'PIE', rngGm, chartRow, 9, { width: gateRows.length ? 320 : 680, height: 250, is3D: true, pieSliceText: 'percentage',
    colors: [DP2C.grey, DP2C.blue, DP2C.seriesRed], legend: { position: 'bottom', textStyle: { color: DP2C.ink2, fontSize: 9 } },
    title: 'Global_Markets ' + dp2Fmt_(gm.total) + ' - investability mix', titleTextStyle: { color: DP2C.ink, fontSize: 11, bold: true } });
  if (gateRows.length) {
    var rngU = dp2ChartData_('Gates', ['Gate', 'Share of the audited pool'], gateRows, '0%');
    dp2Chart_(sh, 'BAR', rngU, chartRow, 9, { offsetX: 330, width: 350, height: 250, colors: [DP2C.orange], series: { 0: { dataLabel: 'value' } },
      title: 'Audited pool ' + dp2Fmt_(t.gapsTotal) + ' - gates', titleTextStyle: { color: DP2C.ink, fontSize: 11, bold: true },
      hAxis: { minValue: 0, maxValue: 1, gridlines: { color: '#e1e0d9' }, textStyle: { color: DP2C.muted, fontSize: 9 } },
      vAxis: { textStyle: { color: DP2C.ink2, fontSize: 9 } }, bar: { groupWidth: '55%' } });
  }
  row++;

  // seats table — 3-month close, research allocation (conviction mirror), initial dynamic stop
  if (!cohort.legacy) row = dp2Section_(sh, row, 1, 16, dp2SeatsTitle_(seats.length, cohort, coN), (pvWhy ? 'PREVIEW ONLY \u2014 not tickets (' + pvWhy + '). ' : '') + dp2SeatsSub_(cohort, alloc, feed, fv));   // v1.2.31: engine tickets / research mirror, every class counted; v1.2.32: the preview prefix
  else   // the 1.2.30 wording (DP2_COHORT_LEGACY)
  row = dp2Section_(sh, row, 1, 16, 'SEATS — ' + seats.length + ' · ' + fast.length + ' plans · ' + grace.length + ' grace-held', 'Alloc / Buy qty = research allocation of the deployable cash across the FAST-TRACK plans, mirroring the engine\'s conviction sizing (weight = plan ROI × risk × reliability, per-seat cap ' + (alloc && alloc.cfg ? alloc.cfg.maxWeightPct : DP2A.MAX_WEIGHT_PCT) + '% of portfolio + cash (pre-reserve, the engine\'s budget_base), minimum ticket ' + (alloc && alloc.cfg && alloc.cfg.envPresent ? dp2Fmt_(alloc.cfg.opFloor) + ' SAR' + (alloc.cfg.venueOn ? ' raised to the venue floor' : '') : dp2Fmt_(DP2A.MIN_TICKET_SAR) + ' SAR research floor (DP2_ENGINE_ENV unset)') + ', the engine\'s own cash reserve). GRACE seats are not sized. Dyn. stop = entry − 2 × ATR14; Risk SAR = loss if that stop is hit; Exp. gain 3M = allocation × plan ROI. The engine\'s own tickets (when the feed is released) are the executable ones.');
  var sHdr = ['#', 'Symbol · name', '3-month close', 'Seat status', 'Price', 'Alloc SAR', 'Buy qty', 'Dyn. stop (2×ATR)', 'Risk SAR', 'Exp. gain 3M', 'ROI 3M plan', 'ROI 12M eng.', 'Rel · DQ · score', 'Flags'];
  if (pvWhy && !fin.on) { sHdr[5] = 'Preview SAR'; sHdr[6] = 'Preview qty'; }   // v1.2.32; v1.4.1: with the final decisions the columns are the plan's order
  var sSp = [1, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2];
  var sRows = [], sRisk = [], sState = [];
  var sCl = [];   // v1.2.31: each seat's class (dp2SeatClass_)
  var secSeats = {};
  var qmap = {};
  var seatFresh = 0, seatSources = {}, lastSeat = {};
  for (i = 0; i < seats.length; i++) lastSeat[dp2SecKey_(seats[i]['Symbol'])] = i;   // v1.4.18: where a security stands last in the table
  for (i = 0; i < qualified.length; i++) qmap[dp2Str_(qualified[i]['Symbol']).trim()] = qualified[i];
  for (i = 0; i < seats.length; i++) {
    var s = seats[i];
    var sym = dp2Str_(s['Symbol']).trim(), sec = dp2Str_(s['Sector']), called = sym;   // v1.4.18: called = the name that the plan has for it
    var qrow = qmap[sym] || {};
    secSeats[sec] = (secSeats[sec] || 0) + 1;
    var price = dp2Num_(s['Price']);
    var xb = xbars[sym] || null;
    var xatr = null, xlast = null;
    if (xb && xb.bars && xb.bars.length > DP2X.ATR_N) {
      var atrArr = dp2Atr_(xb.bars, DP2X.ATR_N); xatr = atrArr[atrArr.length - 1];
      if (!xb.stale) { seatFresh++; if (xb.last) xlast = xb.last; }
      if (xb.source) seatSources[xb.source] = true;
    }
    var entry = (xlast !== null && xlast > 0) ? xlast : price;
    var roi3 = dp2Num_(s['ROI % (TP1)']); if (roi3 === null) roi3 = dp2Num_(qrow['ROI % (TP1)']);
    var roi12 = dp2Num_(s['Engine ROI % (12M)']); if (roi12 === null) roi12 = dp2Num_(qrow['Engine ROI % (12M)']);
    var rrCol = dp2Num_(qrow['R/R (TP2)']);
    var riskQ = dp2Str_(qrow['Risk']);
    var ccy = dp2Str_(s['Ccy']);
    var fxRow = dp2Num_(s['FX→SAR']);
    var fxUse = fxRow !== null ? fxRow : (ccy === 'USD' ? fx : (ccy === 'SAR' ? 1 : null));
    var stability = dp2Str_(s['Stability']);
    var isPlan = cohort.member(s), sCls = cohort.cls(s); sCl.push(sCls);   // v1.2.31: in the sizing cohort (legacy: /FAST-TRACK/) and the seat's class
    var ar = (alloc && alloc.byRow[sym]) || null;
    var planObj = null; if (alloc) { for (var pj = 0; pj < alloc.plans.length; pj++) if (alloc.plans[pj].sym === sym) planObj = alloc.plans[pj]; }
    if (fxUse === null && planObj && planObj.fxUse !== null) fxUse = planObj.fxUse;
    var shares = ar && ar.state === 'FUNDED' ? ar.qty : null;
    var allocSar = ar && ar.state === 'FUNDED' ? ar.alloc : null;
    var stop0 = dp2StopRule_() ? (entry !== null ? entry * (1 - DP2X.FIXED_STOP_PCT / 100) : null) : ((entry !== null && xatr !== null) ? entry - DP2X.ATR_MULT_STOP * xatr : null);   // v1.2.35
    var riskSar = (stop0 !== null && shares !== null && fxUse !== null) ? shares * (entry - stop0) * fxUse : null;
    var gain3 = (allocSar !== null && roi3 !== null) ? allocSar * roi3 / 100 : null;
    var note = dp2Str_(s['Advisor Note']);
    var flags = [];
    if (ar && ar.state === 'NEED') flags.push('UNFUNDED — need ' + dp2Fmt_(ar.need) + ' SAR (' + ar.note + ') → see FUNDING PLANS');   // v1.2.18: the shortfall is the funding plan's (cash left after every seat), not the row's
    if (ar && ar.state === 'RELEASED') flags.push('released: ' + ar.note);
    if (ar && ar.state === 'CAP_INFEASIBLE') flags.push('cap-infeasible: ' + ar.note);
    if (ar && ar.state === 'SECTOR_CAP') flags.push('sector cap: ' + ar.note);
    if (ar && ar.state === 'UNFUNDED') flags.push('unfunded: ' + ar.note);
    if (ar && ar.state === 'NO_FX') flags.push(ar.note);
    if (!cohort.legacy) { var cflag = dp2SeatFlag_(sCls, s, cohort, !!planObj); if (cflag) flags.push(cflag); }   // v1.2.31: the seat's class (engine / research / grace / suspended / not funded)
    else   // the 1.2.30 flag (DP2_COHORT_LEGACY)
    if (!isPlan) flags.push('grace-held · not sized');
    var mearn = /earnings ≤\s?(\d+)d/.exec(note); if (mearn) flags.push('earnings ≤ ' + mearn[1] + ' d');
    if (/52W/.test(note)) flags.push(/low/.test(note) ? '52W near low' : '52W flag');
    if (riskQ && riskQ !== 'Low') flags.push('risk ' + riskQ);
    if (secSeats[sec] > capSector) flags.push(sec + ' ' + secSeats[sec] + ' > cap ' + capSector);
    if (rrCol !== null) flags.push('R/R ' + dp2Fmt_(rrCol, 2));
    if (ar && ar.weight) flags.push('weight ' + dp2PctPlain_(alloc.deployable ? ar.target / alloc.deployable * 100 : null, 0) + ' of deployable');
    if (planObj && planObj.fxSource === 'approx') flags.push('FX ' + ccy + '→SAR approximate (' + dp2Fmt_(planObj.fxUse, 4) + ')');
    if (planObj && planObj.fxSource === 'chart API') flags.push('FX ' + ccy + '→SAR live ' + dp2Fmt_(planObj.fxUse, 4));
    if (riskSar !== null && navSar && riskSar / navSar * 100 > DP2X.RISK_WARN_PCT_NAV) flags.push('risk ' + dp2PctPlain_(riskSar / navSar * 100, 2) + ' NAV > ' + DP2X.RISK_WARN_PCT_NAV + '%');
    if (xb && xb.stale && xatr !== null) flags.push('ATR from cached bars');
    if (xb && !xb.bars.length) flags.push('no price history');
    var fFlag = '';   // v1.4.18 [FEED-GUARD]: the flag that rests on the decision
    if (fin.on) {   // v1.4.0 [ONE-DECISION]
      var tfc = dp2FinalCell_(fin, sym, stability), tfr = tfc.row;
      if (tfc.sym) called = tfc.sym;   // v1.4.18: the plan reads this page back by its own spelling
      if (tfr && tfr.decision === 'BUY' && lastSeat[dp2SecKey_(sym)] !== i) { shares = null; allocSar = null; fFlag = 'one order for this security: it stands on its last seat, below'; }   // v1.4.18: never the whole ticket twice; the plan reads this page back and takes the last row of a symbol
      else if (tfr && tfr.decision === 'BUY' && !(tfr.qty > 0 && tfr.cost > 0)) { shares = null; allocSar = null; fFlag = 'the Today Action Plan\'s order (its size is on that page): ' + tfr.todo; }
      else if (tfr && tfr.decision === 'BUY') { shares = tfr.qty; allocSar = tfr.cost; fFlag = 'the Today Action Plan\'s order: ' + tfr.todo; }
      else { if (shares !== null) fFlag = 'engine sizing ' + dp2Fmt_(shares) + ' sh / ' + dp2Fmt_(allocSar) + ' SAR \u2014 analysis, not today\'s order'; shares = null; allocSar = null; }
      riskSar = (stop0 !== null && shares !== null && fxUse !== null) ? shares * (entry - stop0) * fxUse : null;
      gain3 = (allocSar !== null && roi3 !== null) ? allocSar * roi3 / 100 : null;
      stability = dp2FinT_(fin, tfc.text.replace(' \u00b7 v2 rule: ', ' \u00b7 seat: '), tfc.off.replace(' \u00b7 v2 rule: ', ' \u00b7 seat: '));
    }
    if (pvWhy && shares !== null && !fin.on) flags.unshift('preview \u00b7 not a ticket');   // v1.4.1: on, only a final BUY carries a quantity   // v1.2.32: a sized seat on a page that cannot be acted on
    sRisk.push(riskSar); sState.push(ar ? ar.state : (isPlan ? '' : 'GRACE'));
    var fText = (fFlag ? [fFlag] : []).concat(flags).join(' \u00b7 ');
    sRows.push([dp2Num_(s['Rank']) !== null ? dp2Num_(s['Rank']) : '—', called + ' · ' + dp2Str_(s['Name']) + (called !== sym ? ' (listed here as ' + sym + ')' : '') + '\n' + sec + ' · ' + dp2Str_(s['Market']), dp2SparkFormula_(sym), stability, entry !== null ? dp2Fmt_(entry, 2) + ' ' + ccy : '—', allocSar !== null ? dp2FinN_(fin, allocSar, isPlan ? '\u2014' : '') : (isPlan ? '—' : ''), shares !== null ? dp2FinN_(fin, shares, isPlan ? '\u2014' : '') : (isPlan ? '—' : ''), stop0 !== null ? dp2Fmt_(stop0, 2) + ' (' + dp2Pct_((stop0 / entry - 1) * 100, 1) + ')\nATR ' + dp2Fmt_(xatr, 2) : 'n/a', riskSar !== null ? dp2FinN_(fin, riskSar, '\u2014') : '—', gain3 !== null ? dp2FinN_(fin, gain3, '\u2014') : '—', roi3 !== null ? roi3 / 100 : null, roi12 !== null ? roi12 / 100 : null, dp2Fmt_(dp2Num_(s['Rel']), 1) + ' · ' + dp2Fmt_(dp2Num_(s['DQ']), 0) + ' · ' + dp2Fmt_(dp2Num_(s['Sm Score']), 1), fFlag ? dp2FinT_(fin, fText, flags.join(' \u00b7 ')) : fText]);
  }
  var seatTop = row;
  row = dp2Table_(sh, row, sHdr, sRows, { spans: sSp, align: ['r', 'l', 'c', 'l', 'r', 'r', 'r', 'r', 'r', 'r', 'r', 'r', 'r', 'l'], fmt: ['0', '', '', '', '', '#,##0', '#,##0', '', '#,##0', '#,##0', '0.0%', '0.0%', '', ''], wrap: [false, true, false, true, false, false, false, true, false, false, false, false, false, true], rowHeight: 36 });
  for (i = 0; i < sRows.length; i++) {
    var srr = seatTop + 1 + i;
    var sc = sh.getRange(srr, 5); var stxt = dp2Str_(sRows[i][3]); sc.setFontColor((cohort.legacy ? /FAST-TRACK/.test(stxt) : (sCl[i] === 'engine' || sCl[i] === 'active')) ? DP2C.navyText : DP2C.amber).setFontWeight('bold').setFontSize(8.5);   // v1.2.31: navy = engine / active seats (legacy: FAST-TRACK)
    sh.getRange(srr, 2, 1, 2).setFontSize(8.5);
    sh.getRange(srr, 9).setFontSize(8.5).setFontColor(DP2C.ink2);
    var rk = sRisk[i]; if (rk !== null && navSar && rk / navSar * 100 > DP2X.RISK_WARN_PCT_NAV) { dp2FinInk_(sh, fin, [sh.getRange(srr, 10)]); sh.getRange(srr, 10).setFontColor(DP2C.red).setFontWeight('bold'); }   // v1.4.18: the risk of a buy
    var ac = sh.getRange(srr, 7, 1, 2).setFontWeight('bold');
    if (sState[i] === 'FUNDED' && pvWhy && !fin.on) ac.setFontColor(DP2C.grey).setFontWeight('normal').setFontStyle('italic');   // v1.2.32: a preview, not cash
    else if (sState[i] === 'FUNDED') ac.setFontColor(DP2C.green); else if (sState[i] === 'NEED') ac.setFontColor(DP2C.amber);
  }
  dp2Line_(sh, row, 'Price history for the stops: ' + seatFresh + ' of ' + seats.length + ' seats on fresh bars (' + (Object.keys(seatSources).join(', ') || 'none') + ') · prices = live last when available, else the cockpit price · dynamic stops for HELD names run on Portfolio_Decision_v2 with e-mail alerts.', { size: 8.5, color: DP2C.ink2, bg: DP2C.surface, height: 22 });
  row += 2;

  // allocation + funding plans / rotation
  if (cohort.basis === 'engine') row = dp2Section_(sh, row, 1, 8, (pvWhy ? 'ENGINE TICKETS NOT LIVE (' + pvWhy + ')' : 'ALLOCATION') + ' \u2014 the engine\'s tickets, mirrored', 'Ticket SAR / Shares exactly as Top_10_Investments issued them (feed ' + dp2FeedTag_(feed, fv) + '): nothing is re-sized while the board carries engine tickets; the conviction water-fill applies only to a board without them.');   // v1.2.31
  else   // the research mirror (no engine ticket on the board) and DP2_COHORT_LEGACY
  row = dp2Section_(sh, row, 1, 8, (pvWhy ? 'SIZING PREVIEW (not tickets)' : 'ALLOCATION') + ' \u2014 research mirror of the engine\'s conviction sizing', 'Same formula as opportunity_builder v1.27.0 (TFB_OPP_SIZING_MODE=conviction): weights water-filled against the deployable cash. The engine sizes only when the feed is released.');
  var rpH = (alloc && alloc.rotParams) || dp2RotParams_();   // v1.2.17: the production parameters in use
  dp2Section_(sh, row - 2, 9, 16, 'FUNDING PLANS & ROTATION — when cash does not cover the plans', 'One rotation per run: the held equity with the lowest forward ROI that trails the opportunity by ≥ ' + rpH.edge12 + ' pp (engine 12M) or ≥ ' + rpH.edge3 + ' pp (plan 3M) after ' + rpH.cost + '% cost, on the production basis (TFB_OPP_ROTATION_BASIS).');
  var aTop = row;
  if (alloc) {
    var evr = (alloc.riskSar !== null && alloc.riskSar > 0) ? alloc.gain3 / alloc.riskSar : null;
    var aRows = [
      ['Cash available (' + cashSource + ')', dp2Fmt_(alloc.cash) + ' SAR'],
      ['Cash check (other reading)', cb.other !== null ? cb.otherLabel + ': ' + dp2Fmt_(cb.other) + ' SAR (' + (cb.diffPct >= 0 ? '+' : '') + dp2Fmt_(cb.diffPct, 1) + '%)' + (cb.warn ? ' — RECONCILE before placing orders' : ' · consistent') : 'no second reading', cb.warn ? DP2C.amber : DP2C.ink2],
      ['Cash reserve taken before sizing (engine)', dp2Fmt_(alloc.floorSar) + ' SAR — ' + (alloc.reserve ? alloc.reserve.source : 'n/a') + ' · PF policy floor ' + Math.round(DP2.CASH_FLOOR_PCT * 100) + '% of NAV ' + dp2Fmt_(alloc.nav) + ' = ' + dp2Fmt_(alloc.reserve ? alloc.reserve.pfFloor : alloc.nav * DP2.CASH_FLOOR_PCT) + ' SAR is a LIMITS check, not a sizing input', alloc.floorSar > 0 ? DP2C.ink : DP2C.ink2],
      ['Deployable', dp2Fmt_(alloc.deployable) + ' SAR', DP2C.green],
      ['Per-seat cap ' + (alloc.cfg ? alloc.cfg.maxWeightPct : DP2A.MAX_WEIGHT_PCT) + '% × (portfolio ' + dp2Fmt_(alloc.pv) + ' + cash ' + dp2Fmt_(alloc.cash) + ', pre-reserve — the engine\'s budget_base)', dp2Fmt_(alloc.cap) + ' SAR · ' + (alloc.cfg ? alloc.cfg.capSource : ''), alloc.cfg && alloc.cfg.envPresent ? DP2C.ink : DP2C.amber],
      ['Plans in the sizing cohort', alloc.plans.length + (alloc.plans.length ? ' · ' : ' - none (no fast-track seats)') + alloc.plans.map(function (p) { return p.sym + ' (' + (p.roiVal !== null ? dp2PctPlain_(p.roiVal, 1) + ' val' + (p.roiValSource === 'tp1x2' ? '≈' : '') : 'ROI n/a → ' + DP2A.REQUIRED_ROI_PCT + '%') + ')'; }).join(', ') + ' · weight = valuation ROI × risk × reliability (engine roi_pct) · caps ' + (function () { var c = dp2CohortCaps_(t); return c.maxSelected + ' seats / ' + c.maxPerSector + ' per sector / ' + c.maxPerMarket + ' per market (' + (c.fromPanel ? 'Top_10 panel' : 'defaults') + ')'; })()],
      ['Allocated · cash after', dp2Fmt_(alloc.allocated) + ' SAR · ' + dp2Fmt_(alloc.cashAfter) + ' SAR left' + (alloc.topup ? ' · incl. lot-rounding top-up ' + dp2Fmt_(alloc.topup) + ' SAR (engine pass)' : ''), alloc.allocated > 0 ? DP2C.green : DP2C.amber],
      ['Expected gain, 3-month plan', dp2Signed_(alloc.gain3) + ' SAR', alloc.gain3 > 0 ? DP2C.green : DP2C.ink],
      ['Risk if every initial stop is hit', alloc.riskSar !== null ? dp2Signed_(-alloc.riskSar) + ' SAR' + (alloc.nav ? ' (' + dp2PctPlain_(alloc.riskSar / alloc.nav * 100, 2) + ' NAV)' : '') + (alloc.riskKnown < alloc.rows.filter(function (r) { return r.state === 'FUNDED'; }).length ? ' · ' + alloc.riskKnown + ' of the funded seats have ATR' : '') : (alloc.plans.length ? 'n/a - no price history for the seats yet' : 'n/a - no plans in the sizing cohort (0 fast-track seats)'), alloc.riskSar !== null ? DP2C.red : DP2C.ink2],
      ['Reward per riyal at risk (EV / risk)', evr !== null ? dp2Fmt_(evr, 2) + 'x' : 'n/a', evr !== null && evr >= 1.5 ? DP2C.green : DP2C.amber],
      ['Production configuration (DP2_ENGINE_ENV)', alloc.cfg ? alloc.cfg.summary : 'n/a', alloc.cfg && alloc.cfg.planReady ? DP2C.ink : DP2C.amber],
      ['Unfunded plans — production rule' + (alloc.cfg && alloc.cfg.envPresent ? ' (' + alloc.cfg.sizingMode + ' mode)' : '') + ' — need = the seat\'s effective minimum ticket', (alloc.needsProd || alloc.needs).length ? (alloc.needsProd || alloc.needs).map(function (n) { return n.sym + ' ' + dp2Fmt_(n.need); }).join(' · ') + (alloc.fundingWithheld ? ' · research floor — ' + alloc.fundingWithheld : ' · a rotation funds that minimum ticket (raise TFB_OPP_MIN_TICKET_SAR for a larger switch)') : (alloc.rows.some(function (r) { return r.state === 'RELEASED'; }) ? 'none — ' + alloc.rows.filter(function (r) { return r.state === 'RELEASED'; }).map(function (r) { return r.sym; }).join(', ') + ' released by the floor rule (deferred, no need)' : 'none')]
    ];
    // v1.2.31: the cohort row names its basis (engine tickets / research mirror); the n/a and needs rows follow the cohort
    if (!cohort.legacy) {
      for (var ak = 0; ak < aRows.length; ak++) {
        if (aRows[ak][0] === 'Plans in the sizing cohort') {
          aRows[ak] = cohort.basis === 'engine'
            ? ['Plans in the sizing cohort (basis: engine tickets)', 'Engine tickets: ' + alloc.plans.length + ' \u00b7 ' + dp2Fmt_(alloc.allocated) + ' SAR (feed ' + dp2FeedTag_(feed, fv) + ') \u00b7 ' + alloc.rows.map(function (r) { return r.sym + ' ' + dp2Fmt_(r.alloc); }).join(', ') + ' \u00b7 mirrored from Top_10_Investments (Ticket SAR / Shares), not re-sized']
            : ['Plans in the sizing cohort (basis: research mirror)', String(aRows[ak][1]).replace(' - none (no fast-track seats)', ' - none (no active seats)') + ' \u00b7 active seats' + (cohort.strict ? ', fast-track sizing suspended (strict)' : ', fast-track included (not strict)')];
        } else if (aRows[ak][0] === 'Risk if every initial stop is hit' && alloc.riskSar === null && !alloc.plans.length) {
          aRows[ak][1] = 'n/a - no plans in the sizing cohort (' + (cohort.basis === 'engine' ? '0 engine tickets' : '0 active seats') + ')';
        } else if (/^Unfunded plans/.test(aRows[ak][0]) && alloc.mode === 'engine') {
          aRows[ak][1] = 'not re-planned \u2014 the engine\'s tickets are mirrored; its own funding plans and capital call are in the Top_10_Investments ALERTS';
        }
      }
    }
    var a1 = dp2KV_(sh, aTop, 1, 8, aRows);
    var pLines = [];
    pLines.push('Production basis: ' + dp2RotationBasisLabel_(alloc.basis) + ' (' + dp2RotationBasisSrcTxt_(alloc.basisInfo) + ') — only its plans drive SWITCH actions; the other basis is research.' + (alloc.rotParams ? ' Rotation rule: hurdle ' + alloc.rotParams.edge12 + ' pp (12M) / ' + alloc.rotParams.edge3 + ' pp (3M) after ' + alloc.rotParams.cost + '% cost, held ≥ ' + alloc.rotParams.minHeld + ' d, not within ' + alloc.rotParams.tp1Prox + '% of TP1, excluded ' + (alloc.rotParams.exclude.join(', ') || 'none') + ' (' + alloc.rotParams.source + ').' : '') + (alloc.prod && alloc.prod !== alloc ? ' Needs come from production\'s ' + alloc.prod.mode + '-mode sizing; the ALLOCATION block shows the conviction rule.' : ''));
    if (alloc.fundingWithheld) pLines.push('ROTATION PLANS WITHHELD — ' + alloc.fundingWithheld + '.');
    for (i = 0; i < alloc.plans12.length; i++) pLines.push('• 12M basis' + (alloc.basis === '12m' ? ' (production)' : ' (research)') + ': ' + dp2PlanText_(alloc.plans12[i]));
    for (i = 0; i < alloc.plans3.length; i++) pLines.push('• 3M basis' + (alloc.basis === 'plan3m' ? ' (production)' : ' (research)') + ': ' + dp2PlanText_(alloc.plans3[i]));
    if (!alloc.fundingWithheld) { var ccP = dp2CapitalCall_(alloc.plansProd, alloc.cfg ? alloc.cfg.capitalCallTopN : 3); if (ccP.sum > 0) pLines.push('Capital call on the production basis (top-' + ccP.topN + ' plans, TFB_OPP_CAPITAL_CALL_TOPN — as the engine\'s KPI and alert): deposit ≥ ' + dp2Fmt_(ccP.sum) + ' SAR to take ' + ccP.syms.join(', ') + '.'); }
    if (alloc.mode === 'engine') pLines.push('Engine tickets mirrored (' + alloc.plans.length + ', ' + dp2Fmt_(alloc.allocated) + ' SAR): no rotation, funding plan or capital call is re-planned over them here \u2014 the engine\'s own are in the Top_10_Investments ALERTS.');   // v1.2.31
    else   // the research mirror and DP2_COHORT_LEGACY
    if (!(alloc.needsProd || alloc.needs).length && !alloc.fundingWithheld) pLines.push('No funding need on the production rule — no rotation today' + (alloc.rows.some(function (r) { return r.state === 'RELEASED' || r.state === 'UNFUNDED'; }) ? ' (released / unfunded seats are deferrals, not needs — as the engine).' : '.'));
    var holdTxt = alloc.holdings.filter(function (h) { return !h.isFI; }).map(function (h) { return h.symbol + ' fwd 12M ' + dp2PctPlain_(h.roi12, 1) + ' · 3M plan ' + (h.roi3 !== null ? dp2PctPlain_(h.roi3, 1) + ' (' + h.roi3Src + ')' : 'n/a — no TP1 ladder, never rotates on 3M') + (h.roi3Model !== null ? ' · model 3M ' + dp2PctPlain_(h.roi3Model, 1) : '') + ' · ' + dp2Fmt_(h.valueSar) + ' SAR · ' + (h.holdingDays !== null ? h.holdingDays + ' d' : '—'); }).join('\n');
    pLines.push('Holdings (12M = My_Portfolio engine forecast · 3M = plan-TP1 ROI, as the engine; the model 3M is shown, not used):\n' + (holdTxt || 'none'));
    var pRng = dp2Range_(sh, aTop, 9, 16, Math.max(aRows.length, 6)).merge();
    pRng.setValue(pLines.join('\n')).setWrap(true).setVerticalAlignment('top').setFontSize(9).setBackground(DP2C.surface).setBorder(true, true, true, true, false, false, DP2C.border, SpreadsheetApp.BorderStyle.SOLID);
    for (i = 0; i < Math.max(aRows.length, 6); i++) sh.setRowHeight(aTop + i, 24);
    row = Math.max(a1, aTop + Math.max(aRows.length, 6)) + 1;
  } else {
    dp2Line_(sh, row, 'Allocation unavailable (Top_10 read or ledger missing).', { bg: DP2C.surface });
    row += 2;
  }

  // scatter + concentration
  row = dp2Section_(sh, row, 1, 8, 'THE ' + qCount + ' QUALIFIED — risk/reward vs stability score', 'Blue = Financials, orange = other sectors. Hover a point for the symbol.');
  dp2Section_(sh, row - 2, 9, 16, 'CONCENTRATION vs the per-sector cap (' + capSector + ')', 'Qualified set by sector, and held seats by sector; the cap applies at selection.');
  chartRow = row;
  for (i = 0; i < 14; i++) dp2Range_(sh, row + i, 1, 16).setBackground(DP2C.surface);
  row += 14;
  var scRows = [];
  var secQ = {};
  for (i = 0; i < qualified.length; i++) {
    var q = qualified[i];
    var qsec = dp2Str_(q['Sector']);
    secQ[qsec] = (secQ[qsec] || 0) + 1;
    var qrr = dp2Num_(q['R/R (TP2)']), qsc = dp2Num_(q['Score']);
    if (qrr === null || qsc === null) continue;
    scRows.push([qrr, qsec === 'Financials' ? qsc : null, qsec === 'Financials' ? null : qsc]);
  }
  if (scRows.length) {
    var rngS = dp2ChartData_('Scatter', ['R/R (TP2)', 'Financials', 'Other sectors'], scRows.map(function (r) { return [r[0], r[1] === null ? '' : r[1], r[2] === null ? '' : r[2]]; }));
    dp2Chart_(sh, 'SCATTER', rngS, chartRow, 1, { width: 680, height: 290, colors: [DP2C.blue, DP2C.orange], pointSize: 7, title: 'The qualified set - risk/reward (TP2) vs stability score', titleTextStyle: { color: DP2C.ink, fontSize: 11, bold: true }, legend: { position: 'top', textStyle: { color: DP2C.ink2, fontSize: 9 } }, hAxis: { title: 'Risk / reward (TP2)', minValue: 1.8, gridlines: { color: '#e1e0d9' }, textStyle: { color: DP2C.muted, fontSize: 9 }, titleTextStyle: { color: DP2C.ink2, fontSize: 9, italic: false } }, vAxis: { title: 'Stability score', gridlines: { color: '#e1e0d9' }, textStyle: { color: DP2C.muted, fontSize: 9 }, titleTextStyle: { color: DP2C.ink2, fontSize: 9, italic: false } }, chartArea: { left: 50, top: 30, width: '88%', height: '70%' } });
  }
  // 1.2.27: one row per sector with both series side by side (was two rows per sector, one series each; blanks, not zeros).
  var cRows = [];
  var secAll = {};
  for (var sq in secQ) if (secQ.hasOwnProperty(sq)) secAll[sq] = true;
  for (var ss2 in secSeats) if (secSeats.hasOwnProperty(ss2)) secAll[ss2] = true;
  var secKeys = Object.keys(secAll).sort(function (a, b) { return (secQ[b] || 0) - (secQ[a] || 0); });
  for (i = 0; i < secKeys.length; i++) cRows.push([secKeys[i], secQ[secKeys[i]] || '', secSeats[secKeys[i]] || '']);
  var rngC = dp2ChartData_('Concentration', ['Sector', 'Qualified (' + qCount + ')', 'Held seats (' + seats.length + ')'], cRows);
  dp2Chart_(sh, 'BAR', rngC, chartRow, 9, { width: 680, height: 290, colors: [DP2C.blue, DP2C.orange], title: 'Qualified vs held seats by sector (cap 2 per sector)', titleTextStyle: { color: DP2C.ink, fontSize: 11, bold: true }, series: { 0: { dataLabel: 'value' }, 1: { dataLabel: 'value' } }, legend: { position: 'top', textStyle: { color: DP2C.ink2, fontSize: 9 } }, hAxis: { minValue: 0, gridlines: { color: '#e1e0d9' }, textStyle: { color: DP2C.muted, fontSize: 9 } }, vAxis: { textStyle: { color: DP2C.ink2, fontSize: 9 } }, chartArea: { left: 190, top: 28, width: '66%', height: '72%' }, bar: { groupWidth: '60%' } });
  row++;

  // model evidence + alerts/next step
  row = dp2Section_(sh, row, 1, 8, 'MODEL EVIDENCE — does the label predict anything?', 'Hit rate of matured Performance_Log records by engine label; 50% is a coin flip.');
  dp2Section_(sh, row - 2, 9, 16, 'ALERTS, GUARDS IN OBSERVE, NEXT STEP', 'From _Status and the cockpit status line.');
  chartRow = row;
  for (i = 0; i < 9; i++) dp2Range_(sh, row + i, 1, 16).setBackground(DP2C.surface);
  var hRows = [];
  for (i = 0; i < hit.labels.length; i++) if (hit.labels[i].rate !== null) hRows.push([hit.labels[i].label + ' (n ' + dp2Fmt_(hit.labels[i].n) + ')', hit.labels[i].rate, 0.5]);
  if (hit.since && hit.since.n > 0) { var esAt = 0; for (var ej = 0; ej < hRows.length; ej++) if (/^INVESTABLE \(/.test(hRows[ej][0])) esAt = ej + 1; hRows.splice(esAt, 0, ['INVESTABLE since ' + hit.since.label + ' (n ' + dp2Fmt_(hit.since.n) + ')', hit.since.rate, 0.5]); }   // v1.2.36
  var hTitle = 'Hit rate by engine label - 50% is a coin flip';   // v1.4.16 [EVIDENCE-REST]: two bars, and the title says what like for like means
  if (hit.rest && hit.rest.col && hit.rest.n > 0) { var erAt = 0; for (var rj = 0; rj < hRows.length; rj++) if (/^INVESTABLE /.test(hRows[rj][0])) erAt = rj + 1; hRows.splice(erAt, 0, ['INVESTABLE, last ' + hit.rest.days + ' d (n ' + dp2Fmt_(hit.rest.n) + ')', hit.rest.ups / hit.rest.n, 0.5], ['Rest of list, like for like', hit.rest.base / hit.rest.n, 0.5]); hTitle += ' - like for like: same market, horizon and target week'; }
  if (hRows.length) {
    var rngH = dp2ChartData_('HitRate', ['Label', 'Hit rate', 'Coin flip'], hRows, '0%');
    dp2Chart_(sh, 'BAR', rngH, chartRow, 1, { width: 680, height: 185, colors: [DP2C.blue, '#c3c2b7'], title: hTitle, titleTextStyle: { color: DP2C.ink, fontSize: 11, bold: true }, series: { 0: { dataLabel: 'value' } }, legend: { position: 'top', textStyle: { color: DP2C.ink2, fontSize: 9 } }, hAxis: { format: '0%', minValue: 0, maxValue: 1, gridlines: { color: '#e1e0d9' }, textStyle: { color: DP2C.muted, fontSize: 9 } }, vAxis: { textStyle: { color: DP2C.ink2, fontSize: 9 } }, chartArea: { left: 170, top: 28, width: '68%', height: '66%' }, bar: { groupWidth: '60%' } });
  }
  var alerts = [];
  if (feed.state) alerts.push('feed ' + dp2FeedView_(feed, new Date().getTime()).label + (feed.blocker && !feed.supersededBy ? ' · ' + feed.blocker : ''));
  var ma = /\| earn ⚠(\d+)\/(\d+)/.exec(t.status); if (ma) alerts.push('earnings ≤ 12 d on ' + ma[1] + ' of ' + ma[2] + ' seats (advisory)');
  for (i = 0; i < t.gaps.length; i++) alerts.push('gate ' + t.gaps[i].gate + ': ' + dp2Fmt_(t.gaps[i].failed) + ' failed (' + dp2PctPlain_(t.gaps[i].share, 1) + ')');
  if (kv['TFB Feed Global_Markets']) alerts.push('GM feed ' + kv['TFB Feed Global_Markets'].split('|').slice(0, 2).join(' ·').trim());
  if (kv['TFB Grid Capacity']) alerts.push('grid ' + kv['TFB Grid Capacity'].split('|')[1].trim());
  var pendingS1 = s1.criteria.filter(function (c) { return c.status !== 'PASS'; }).map(function (c) { return c.n + ' (' + c.detail.split('·')[0].trim() + ')'; }).join('; ');
  var covBad = []; try { covBad = dp2NameCoverage_().filter(function (x) { return x.fail; }); } catch (eNc) { covBad = []; }
  var next = 'Path to the first executable board: (1) Name coverage ≥ 99% on every market page (D3' + (covBad.length ? ': ' + dp2CoverageNote_() : '') + '); (2) the decision pages refreshed after the sync lands so receipt = sync run (26_Decision_Chain, TFB_DECISION_CHAIN=on; DT10_FEED_COHORT_BIND=on); (3) Portfolio_Decision refreshed within 14 min of the morning IBKR capture (pdInstallCaptureWatcher). Then the stability rule (3 confirmed days) and the S-1 gate (' + (s1.verdict || 'n/a') + (pendingS1 ? ' — pending ' + pendingS1 : '') + ') decide whether capital moves' + (s1.criteria.some(function (c) { return String(c.n) === '4' && c.status !== 'PASS'; }) ? '; S-1 criterion 4 is refreshed only by an audited Performance Clock run (scheduled runs are record-only since 12 Oct)' : '') + '.';
  var alertRng = dp2Range_(sh, chartRow, 9, 16, 4).merge();
  alertRng.setValue(alerts.join('\n')).setWrap(true).setVerticalAlignment('top').setFontSize(9).setBackground(DP2C.surface).setBorder(true, true, true, true, false, false, DP2C.border, SpreadsheetApp.BorderStyle.SOLID);
  var nextRng = dp2Range_(sh, chartRow + 4, 9, 16, 5).merge();
  nextRng.setValue(next).setWrap(true).setVerticalAlignment('top').setFontSize(9.5).setBackground(DP2C.surface).setBorder(true, true, true, true, false, false, DP2C.border, SpreadsheetApp.BorderStyle.SOLID);
  row += 9; row++;

  // all qualified table
  row = dp2Section_(sh, row, 1, 16, 'ALL QUALIFIED — INVEST opportunity set (' + qCount + ')', 'FLIP(strict) = the 3-month plan ROI is below the requirement when measured strictly (F-1 observe).');
  var qHdr = ['#', 'Symbol · name', 'Sector', 'Score', 'ROI 3M plan', 'ROI 12M eng.', 'Ann. ROI', 'R/R', 'Rel', 'DQ', 'Risk', 'Stability', 'Why not selected / tags'];
  var qSp = [1, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 2];
  var qRows = [];
  for (i = 0; i < qualified.length; i++) {
    var qq = qualified[i];
    var why = dp2Str_(qq['Why Not Selected']);
    var tags = [];
    if (/FLIP\(strict\)/.test(why)) tags.push('FLIP(strict)');
    if (/52W/.test(why)) tags.push(/low/.test(why) ? '52W near low' : '52W flag');
    var stabM = /awaiting confirmation \((\d\/\d) days\)/.exec(why); var stab = stabM ? 'awaiting ' + stabM[1] : (/FAST-TRACK/.test(why) ? 'FAST-TRACK' : (/GRACE/.test(why) ? 'GRACE' : ''));
    var r3 = dp2Num_(qq['ROI % (TP1)']), r12 = dp2Num_(qq['Engine ROI % (12M)']), ann = dp2Num_(qq['Ann ROI %']);
    qRows.push([dp2Num_(qq['Rank']), dp2Str_(qq['Symbol']) + ' · ' + dp2Str_(qq['Name']), dp2Str_(qq['Sector']), dp2Num_(qq['Score']), r3 !== null ? r3 / 100 : null, r12 !== null ? r12 / 100 : null, ann !== null ? ann / 100 : null, dp2Num_(qq['R/R (TP2)']), dp2Num_(qq['Rel']), dp2Num_(qq['DQ']), dp2Str_(qq['Risk']), stab, tags.join(' · ') || why.replace(/stability: /, '').slice(0, 90)]);
    if (pickPl.on || (unav && dp2PickPlaceOn_())) qRows[qRows.length - 1][12] = (function (own) { return unav ? 'FINAL: DECISION UNAVAILABLE \u00b7 ' + own : dp2FinT_(fin, 'FINAL: ' + (pickPl.rows[dp2SecKey_(qq['Symbol'])] || 'n/a') + ' \u00b7 ' + own, 'FINAL: DECISION UNAVAILABLE \u00b7 ' + own); })(qRows[qRows.length - 1][12]);   // v1.4.15 [PICK-PLACE]
  }
  if (pickPl.on || (unav && dp2PickPlaceOn_())) qHdr[12] = 'Final decision / why not selected / tags';   // v1.4.15 [PICK-PLACE]
  var qTop = row;   // v1.4.15: the table's header row
  row = dp2Table_(sh, row, qHdr, qRows, { spans: qSp, align: ['r', 'l', 'l', 'r', 'r', 'r', 'r', 'r', 'r', 'r', 'l', 'l', 'l'], fmt: ['0', '', '', '0.0', '0.0%', '0.0%', '0.0%', '0.00', '0.0', '0', '', '', ''], wrap: [false, true, false, false, false, false, false, false, false, false, false, false, true], rowHeight: 22 });
  for (i = 0; pickPl.on && i < qualified.length; i++) {   // v1.4.15 [PICK-PLACE]: a BUY row green, a SELL row red - the '#', name and last cells
    var qDec = pickPl.rows[dp2SecKey_(qualified[i]['Symbol'])];
    if (qDec !== 'BUY' && qDec !== 'SELL') continue;
    dp2FinInk_(sh, fin, [dp2Range_(sh, qTop + 1 + i, 1, 3)]);   // v1.4.18 [FEED-GUARD]: before the colour
    dp2Range_(sh, qTop + 1 + i, 1, 3).setFontColor(qDec === 'BUY' ? DP2C.green : DP2C.red).setFontWeight('bold');
    dp2Range_(sh, qTop + 1 + i, 15, 16).setFontColor(qDec === 'BUY' ? DP2C.green : DP2C.red).setFontWeight('bold');
  }
  row++;

  // control panel
  row = dp2Section_(sh, row, 1, 16, 'CONTROL PANEL — operator inputs as read from Top_10_Investments (edit them there; blanks re-seed from _Lists_Config)', null);
  var keys = Object.keys(t.panel);
  var pr = row, pc = 1;
  for (i = 0; i < keys.length; i++) {
    var kcell = dp2Range_(sh, pr, pc, pc + 2).merge(); kcell.setValue(keys[i].replace(/^T10: /, '')).setFontSize(9).setFontColor(DP2C.ink2).setBackground(DP2C.surface);
    var vcell = sh.getRange(pr, pc + 3); vcell.setValue(t.panel[keys[i]]).setFontSize(9).setFontColor('#0b5fff').setBackground(DP2C.surface).setHorizontalAlignment('right');
    pc += 4;
    if (pc > 13) { pc = 1; pr++; }
  }
  row = pr + (pc > 1 ? 1 : 0) + 1;
  dp2Line_(sh, row, 'Decision Pages v2 ' + DP2_VERSION + ' · built ' + dp2Today_() + ' · read-only view over Top_10_Investments, Global_Markets, Performance_Log, _Status, S1_Gate, the ledger and the price-history cache (' + DP2X.SHEET_BARS + ') — nothing on this sheet feeds a gate or a ticket.', { size: 8, color: DP2C.muted });
  return { rows: row, seats: seats.length, qualified: qCount, executable: executable, seatBarsFresh: seatFresh };
}

/* ========================================================= self-test */
/* v1.4.7 [DIV-LOG]: the pure core on a synthetic ledger (header, a dividend, its tax row, a duplicate lot row). */
function dp2V147CoreOk_() {
  try {
    var log = dp2DivLogFromValues_([['Logged At', 'Type', 'Symbol', 'Lot Buy Date', 'Ex-Date', 'Amount/Share', 'Shares', 'Amount', 'Ccy'],
      ['', 'AUTO', 'aaa.us', '2026-03-01', '2026-03-10', 2, 10, 20, 'USD'], ['', 'MANUAL', 'AAA.US', '2026-03-01', '2026-03-10', -0.6, 10, -6, 'USD'],
      ['', 'AUTO', 'AAA.US', '2026-02-01', '2026-03-10', 2, 5, 10, 'USD']]);
    var a = log['AAA.US'] && log['AAA.US'].length === 1 && log['AAA.US'][0].amount === 2 && log['AAA.US'][0].date === '2026-03-10';
    var d = dp2ExitDivsFor_({ divs: [], ccy: 'USD' }, 'AAA.US', {}, '2026-03-12', log);
    var b = d.length === 1 && d[0].source === 'dividend log' && dp2ExitDivsFor_({ divs: [], ccy: 'USD' }, 'AAA.US', {}, '2026-03-09', log).length === 0 &&
      dp2ExitDivsFor_({ divs: [{ date: '2026-03-11', amount: 2, source: 'chart' }], ccy: 'USD' }, 'AAA.US', {}, '2026-03-12', log).length === 1 &&
      dp2ExitDivsFor_({ divs: [], ccy: 'SAR' }, 'AAA.US', {}, '2026-03-12', log).length === 0;
    var c = dp2CachedCcy_('aaa.us') === 'USD' && dp2CachedCcy_('AAA') === 'USD' && dp2CachedCcy_('2222.SR') === 'SAR' &&
      dp2CachedCcy_('VOD.L') === '' && dp2CachedCcy_('') === '';
    return !!(a && b && c);
  } catch (e) { return false; }
}
/* v1.4.8 [EMPTY-FINISHED]: the pure core on the 25 Nov status lines. */
function dp2V148CoreOk_() {
  try {
    var done = 'Last run 2026-11-25 15:22:11 | status: ok | output: EMPTY | sheets pool 9727 rows';
    var a = dp2T10EmptyFinished_(done) && !dp2T10EmptyFinished_('Last run 2026-11-25 08:44:11 | status: running\u2026') &&
      !dp2T10EmptyFinished_('Last run 2026-11-25 02:17:42 | status: ok | output: HELD') && !dp2T10EmptyFinished_('');
    var b = dp2T10LastGoodAction_({ ok: true, seats: [], status: done }, true) === 'live' &&
      dp2T10LastGoodAction_({ ok: true, seats: [], status: done }, false) === 'use' &&
      dp2T10LastGoodAction_({ ok: true, seats: [], status: 'Last run x | status: running\u2026' }, true) === 'use' &&
      dp2T10LastGoodAction_({ ok: true, seats: [1], status: 'Last run x | status: ok | output: HELD' }, true) === 'keep';
    return !!(a && b);
  } catch (e) { return false; }
}
/* v1.4.10 [RUN-BUDGET]: the self-test core (pure). */
function dp2BudgetCoreOk_() {
  try {
    var a = dp2BudgetAdmitCore_(200000, [], true, 330000, 270000, 150000), b = dp2BudgetAdmitCore_(100000, [180000, 120000], true, 330000, 270000, 150000);
    var c = dp2BudgetAdmitCore_(200000, [100000], true, 330000, 270000, 150000), d = dp2BudgetAdmitCore_(260000, [999999], false, 330000, 270000, 150000);
    var m = dp2PageMsAddCore_('{"pd":[1,2,3,4,5]}', 'pd', 6), z = dp2PageMsAddCore_('not json', 't10', 7000);
    return !a.admit && a.need === 172500 && b.admit && b.need === 207000 && c.admit && d.admit && d.need === null &&
      m.pd.join(',') === '2,3,4,5,6' && z.t10.join(',') === '7000';
  } catch (e) { return false; }
}
function dp2SelfTest() {
  dp2RunStart_();   // v1.2.23
  var checks = [];
  var ss = dp2Ss_();
  var need = [DP2.SRC_T10, DP2.SRC_PD, DP2.SRC_MP, DP2.SRC_LEDGER, DP2.SRC_STATUS, DP2.SRC_GM, DP2.SRC_PERF, DP2.SRC_S1];
  for (var i = 0; i < need.length; i++) checks.push({ name: 'source tab ' + need[i], ok: !!ss.getSheetByName(need[i]) });
  var t = dp2ReadTop10_(); checks.push({ name: 'Top_10 status parsed (scanned ' + t.scanned + ', seats ' + t.seats.length + ', qualified ' + t.qualified.length + ')', ok: t.ok && t.seats.length > 0 && t.qualified.length > 0 });
  var led = dp2ReadLedger_(); checks.push({ name: 'ledger active lots ' + led.lots.length, ok: led.ok && led.lots.length > 0 });
  var mp = dp2ReadMyPortfolio_(); checks.push({ name: 'My_Portfolio rows ' + Object.keys(mp).length, ok: Object.keys(mp).length > 0 });
  var gm = dp2ReadGmInvestability_(); checks.push({ name: 'Global_Markets Investability Status (' + gm.total + ' rows)', ok: gm.total > 0 });
  var hit = dp2ReadHitRates_(); checks.push({ name: 'Performance_Log matured hit rates', ok: hit.ok && hit.labels.length > 0 && hit.labels[3].n > 0 });
  var kv = dp2ReadStatusKV_(); checks.push({ name: '_Status Decision Feed key', ok: !!kv['TFB Decision Feed'] });
  var ib = dp2ReadIbkr_(); checks.push({ name: 'IBKR tabs (orders ' + ib.orders.length + ', trades ' + ib.trades.length + ', nav ' + ib.nav.length + (ib.ageH !== null ? ', snapshot ' + dp2Fmt_(ib.ageH, 0) + ' h old' + (ib.stale ? ' STALE' : '') : '') + ')' + (ib.ordersKnown ? '' : ' — _IBKR_Orders missing/empty: refresh renders "broker orders unknown" (🌱 Seed IBKR Tabs or paste the connector read)'), ok: ib.ordersKnown && !ib.stale });
  // dynamic exits: the rule replayed on the embedded YUM fixture (24 sh @ 144.61, 12 Aug 2026; fixed stop 136.01 filled 1 Oct)
  var yb = dp2FixtureBars_(DP2_FIXTURE_YUM_);
  var yx = dp2ExitCompute_(yb, 144.61, '2026-08-12', null);
  var yOk = !!(yx && yx.firstMom && yx.firstMom.date === '2026-08-27' && Math.abs(yx.firstMom.price - 150.75) < 0.01 && Math.abs(yx.s0 - 135.27) < 0.02 && yx.firstHit && yx.firstHit.date === '2026-09-08');
  checks.push({ name: 'exit rule on YUM fixture: S0 ' + (yx ? dp2Fmt_(yx.s0, 2) : '—') + ' · SELL NOW ' + (yx && yx.firstMom ? yx.firstMom.date + ' @ ' + dp2Fmt_(yx.firstMom.price, 2) + ' (' + dp2Signed_((yx.firstMom.price - 144.61) * 24 * 3.75) + ' SAR)' : '—') + ' · trail hit ' + (yx && yx.firstHit ? yx.firstHit.date + ' @ ' + dp2Fmt_(yx.firstHit.stop, 2) : '—') + ' vs fixed stop 136.01 (' + dp2Signed_((136.01 - 144.61) * 24 * 3.75) + ' SAR)', ok: yOk });
  var wf = dp2WaterFill_({ A: 2, B: 1, C: 1 }, 100, 45, 10);
  var wfOk = Math.abs(wf.A - 45) < 0.01 && Math.abs(wf.B - 27.5) < 0.01 && Math.abs(wf.C - 27.5) < 0.01;
  var wf2 = dp2WaterFill_({ A: 10, B: 1 }, 100, 60, 20);   // A capped at 60, the surplus re-spread → B 40 (above the floor)
  var wf3 = dp2WaterFill_({ A: 10, B: 1 }, 100, 95, 20);   // A 90.9, B 9.1 < floor → B released → A capped at 95
  wfOk = wfOk && Math.abs(wf2.A - 60) < 0.01 && Math.abs(wf2.B - 40) < 0.01 && Math.abs(wf3.A - 95) < 0.01 && wf3.B === undefined;
  var rot = dp2RotationPick_(34.6, [{ symbol: 'CWBC.US', valueSar: 9664, roi12: 15.3, roi3: 5.4, holdingDays: 37, tp1: 29.6, price: 25.75, isFI: false }, { symbol: 'DDI.US', valueSar: 11860, roi12: 30.7, roi3: 12.9, holdingDays: 39, tp1: 15.03, price: 13.8, isFI: false }, { symbol: '5023.SR', valueSar: 9850, roi12: null, roi3: null, holdingDays: 328, tp1: null, price: 98.5, isFI: true }], '12m', 5600, dp2RotParamsDefault_());   // v1.2.17: engine defaults, whatever the properties say
  var rotOk = !!(rot && rot.symbol === 'CWBC.US' && Math.abs(rot.edge - 18.2) < 0.05);
  var rotNone = dp2RotationPick_(20, [{ symbol: 'DDI.US', valueSar: 11860, roi12: 30.7, roi3: 12.9, holdingDays: 39, tp1: null, price: 13.8, isFI: false }], '12m', 0, dp2RotParamsDefault_());
  checks.push({ name: 'research allocation: water-fill ' + JSON.stringify(wf) + ' · rotation pick ' + (rot ? rot.symbol + ' +' + rot.edge + 'pp' : 'none') + ' · no pick when the holding is better', ok: wfOk && rotOk && rotNone === null });
  var cfgS = dp2ProdConfig_(t);   // v1.2.20: the production configuration this workbook mirrors (informational)
  checks.push({ name: 'production configuration: ' + cfgS.summary, ok: true });
  var gfOk = dp2GfKey_('AZN.L') === 'LON:AZN' && dp2GfKey_('1120.SR') === 'TADAWUL:1120' && dp2GfKey_('DDI.US') === 'DDI' && dp2YahooKey_('DDI.US') === 'DDI' && dp2YahooKey_('AZN.L') === 'AZN.L';
  checks.push({ name: 'symbol keys (GOOGLEFINANCE / chart API)', ok: gfOk });
  checks.push({ name: 'one word on the engine tiles (DP2_ONE_WORD): ' + (dp2OneWordOn_() ? 'on' : 'off') + ' \u00b7 core ' + (dp2OneWordCoreOk_() ? 'ok' : 'FAIL'), ok: dp2OneWordCoreOk_() });   // v1.4.9
  checks.push({ name: 'run budget (DP2_RUN_BUDGET): ' + (dp2BudgetOn_() ? 'on' : 'off') + ' \u00b7 recorded pd ' + dp2PageMsHist_('pd').length + ', t10 ' + dp2PageMsHist_('t10').length + ' \u00b7 core ' + (dp2BudgetCoreOk_() ? 'ok' : 'FAIL'), ok: dp2BudgetCoreOk_() });   // v1.4.10
  checks.push({ name: 'step log (DP2_STEP_LOG): ' + (dp2StepLogOn_() ? 'on' : 'off') + ' \u00b7 offer stop wording \u00b7 core ' + (dp2StepCoreOk_() ? 'ok' : 'FAIL'), ok: dp2StepCoreOk_() });   // v1.4.11
  checks.push({ name: 'run guard (DP2_RUN_GUARD): ' + (dp2GuardOn_() ? 'on' : 'off') + ' \u00b7 recorded draws pd ' + dp2PageMsHist_('pd_draw').length + ', t10 ' + dp2PageMsHist_('t10_draw').length + ' \u00b7 stale-row flags every ' + Math.round(DP2X.FLAGS_EVERY_MS / 3600000) + ' h \u00b7 core ' + (dp2GuardCoreOk_() ? 'ok' : 'FAIL'), ok: dp2GuardCoreOk_() });   // v1.4.12
  var fOk = dp2FinalCoreOk_(), fNow = dp2ReadFinal_(); checks.push({ name: 'one decision per stock (DP2_FINAL): ' + (fNow.on ? 'on' : 'off') + ' \u00b7 core ' + (fOk ? 'ok' : 'FAIL') + ' \u00b7 ' + (fNow.ok ? DP2_FINAL_SHEET + ' of ' + fNow.at + ' (' + Object.keys(fNow.rows).length + ' stocks)' : fNow.why), ok: fOk && (!fNow.on || fNow.ok) });   // v1.4.0
  if (dp2ExitSanityOn_()) { var xsOk = dp2ExitSanityCoreOk_(); checks.push({ name: 'exit sanity (DP2_EXIT_SANITY): on \u00b7 core ' + (xsOk ? 'ok' : 'FAIL') + ' (a history of another listing gives no signal; an ex-dividend gap is not a stop)', ok: xsOk }); }   // v1.2.33
  if (dp2StopRule_()) { var srOk = dp2StopRuleCoreOk_(); checks.push({ name: 'stop rule (DP2_STOP_RULE): fixed from ' + dp2StopRule_().from + ' \u00b7 core ' + (srOk ? 'ok' : 'FAIL') + ' (' + DP2X.FIXED_STOP_PCT + '% under the entry, time stop after ' + DP2X.TIME_STOP_SESSIONS + ' sessions)', ok: srOk }); }   // v1.2.35
  if (dp2EvidenceSince_()) { var esOk = dp2EvidenceSinceCoreOk_(); checks.push({ name: 'evidence since (DP2_EVIDENCE_SINCE): ' + dp2EvidenceSince_().label + ' \u00b7 ' + (hit.since && hit.since.col ? dp2Fmt_(hit.since.n) + ' matured INVESTABLE records since' + (hit.since.n ? ', hit rate ' + dp2PctPlain_(hit.since.rate * 100, 1) : '') : 'no Date Recorded column in Performance_Log') + ' \u00b7 core ' + (esOk ? 'ok' : 'FAIL'), ok: esOk && !!(hit.since && hit.since.col) }); }   // v1.2.36
  checks.push({ name: 'v1.4.4 cores: plan accept, total return, evidence recent (DP2_EVIDENCE_RECENT_DAYS: ' + (dp2EvidenceRecentDays_() ? dp2EvidenceRecentDays_() + ' d' : 'off') + ')', ok: dp2V144CoreOk_() });
  checks.push({ name: 'v1.4.5 core: a dividend net of the tax recorded for it (DP2_DIV_NET: ' + (dp2DivNetOn_() ? 'on' : 'off') + ')', ok: dp2V145CoreOk_() });
  checks.push({ name: 'v1.4.6 core: the return cell counts dividends received (DP2_RETURN_WITH_DIV: ' + (dp2ReturnColOn_() ? 'on' : 'off') + ')', ok: dp2V146CoreOk_() });
  checks.push({ name: 'v1.4.7 core: the exit engine reads the dividend log (DP2_DIV_LOG: ' + (dp2DivLogOn_() ? 'on' : 'off') + ')', ok: dp2V147CoreOk_() });
  checks.push({ name: 'v1.4.8 core: a finished empty Top 10 render is the live board (DP2_T10_EMPTY_LIVE: ' + (dp2T10EmptyLiveOn_() ? 'on' : 'off') + ')', ok: dp2V148CoreOk_() });
  checks.push({ name: 'v1.4.15 core: a buy of the plan is shown where its name stands on the Top 10 page (DP2_PICK_PLACE: ' + (dp2PickPlaceOn_() ? 'on' : 'off') + ')', ok: dp2PickPlaceCoreOk_() });
  checks.push({ name: 'v1.4.16 core: the evidence tile is read against the rest of the list, like for like (DP2_EVIDENCE_REST: ' + (dp2EvidenceRestOn_() ? 'on' : 'off') + ')', ok: dp2EvidenceRestCoreOk_() });
  checks.push({ name: 'v1.4.14 core: the broker-stop control is counted from the levels (DP2_STOP_CONTROL: ' + (dp2StopControlOn_() ? 'on' : 'off') + ')', ok: dp2StopControlCoreOk_() });
  if (dp2RpOn_()) { var rpOk = dp2RpCoreOk_(); checks.push({ name: 'render priority (TFB_RENDER_PRIORITY): on \u00b7 core ' + (rpOk ? 'ok' : 'FAIL') + ' (yields to a running decision render; the page built longest ago goes first; a stopped cockpit render is named)', ok: rpOk }); }   // v1.2.34
  var slotN = 0; try { ScriptApp.getProjectTriggers().forEach(function (tr) { if (tr.getHandlerFunction() === DP2_SLOT_HANDLER_) slotN++; }); } catch (eSl) { slotN = 0; }
  if (slotN) { var slOk = dp2SlotCoreOk_() && dp2PdFollowCoreOk_(); checks.push({ name: 'refresh slots (' + DP2_SLOT_HANDLER_ + ' every ' + DP2_SLOT_EVERY_MIN_ + ' min): ' + dp2SlotHoursCore_(dp2Prop_(DP2_SLOT_HOURS_PROP_)).join(',') + ' \u00b7 core ' + (slOk ? 'ok' : 'FAIL') + ' (one page per execution, after the main-page render of the hour)', ok: slOk }); }   // v1.3.0
  var probe = null;
  var probeSym = 'SPY';
  for (var li = 0; li < led.lots.length; li++) { if (/\.US$/i.test(led.lots[li].symbol)) { probeSym = led.lots[li].symbol; break; } }
  try { var pb = dp2LoadBars_([probeSym]); var pk = Object.keys(pb)[0]; probe = pb[pk]; checks.push({ name: 'price history fetch ' + pk + ': ' + (probe ? probe.bars.length + ' bars via ' + (probe.source || 'none') + (probe.stale ? ' (STALE: ' + dp2Str_(probe.error).slice(0, 60) + ')' : '') : 'none'), ok: !!(probe && probe.bars.length > DP2X.ATR_N && !probe.stale) }); }
  catch (eP) { checks.push({ name: 'price history fetch: ' + String(eP && eP.message || eP).slice(0, 80), ok: false }); }
  var to = dp2ExitAlertTo_(); var quota = -1; try { quota = MailApp.getRemainingDailyQuota(); } catch (eQ) {}
  checks.push({ name: 'exit alerts ' + (dp2ExitAlertsEnabled_() ? 'ON' : 'OFF') + ' → ' + (to || '(no recipient)') + ' · mail quota ' + (quota >= 0 ? quota : 'n/a (grant the send-mail permission)'), ok: !!to && quota !== 0 });
  var ok = checks.every(function (c) { return c.ok; });
  var lines = checks.map(function (c) { return (c.ok ? 'PASS' : 'FAIL') + ' — ' + c.name; });
  var msg = 'Decision Pages v2 ' + DP2_VERSION + ' self-test: ' + (ok ? 'PASS' : 'FAIL') + '\n\n' + lines.join('\n');
  dp2Notify_(msg);
  return { ok: ok, checks: checks };
}
