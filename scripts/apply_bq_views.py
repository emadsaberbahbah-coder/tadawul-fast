#!/usr/bin/env python3
# scripts/apply_bq_views.py
"""
================================================================================
TFB BigQuery Looker views - v1.49.0 (program register C8, Phase 2)
================================================================================
v1.49.0 (9 Dec 2026, a lead that leans on one name is not proof). WHY
(owner, 9 Dec 2026 14:30 Riyadh, after the replay of today's rules on the
longest record and the outside review's own replay: "please look to improve
the program as per the recommendations" - keep deal names out of the
performance figures, let the forward days decide, find out why losing names
pass the screen): two new views, research only. v_deal_names (162): the
names whose price a deal has pinned, found from v_bars_clean alone - a close
10 % or more above the close before, after 20 sessions that moved 0.8 % a
day or more, followed by 5 traded sessions that moved 1.2 % a day or less
and 0.4 times the range before or less, every close within 3 % - with the
day of the deal, the session before it, the day it is confirmed (the fifth
session after) and the first close more than 10 % away. No symbol is written anywhere. Read on 9
Dec: two deals in the bar archive. v_screen_robust (163): the first 3 names
by analyst upside that today's screen passes each US signal day, on any day
and after a calm close, read four ways - all names, no deal names (with
hindsight on purpose: the list without the windfall), no earnings week (the
plan's own gate, from the calendar of the day before) and no top name (the
one name that added most) - per sample (in-sample to 9 Dec, forward from 10
Dec) and horizon (1W / 2W) with the fixed verdict of v_state_rank_trial;
the 'all names' row reads 'works' only when the three other arms are ahead
too (a gap above zero and a t_adj of 1 or more). Two rules from the review
of #1226 (Codex P2): a day counts for an arm only when at least 4 in 5 of
its list's names carry a result (with 3 names or fewer, all of them), and a
window touches a deal when it ends after the session BEFORE the day of the
deal, because a result is priced on the first bar on or after its nominal
end. Read on 9 Dec, 2W, any
day: +2.29 pp with every name (t_adj 0.96), +1.35 without deal names,
+1.40 without the best name, which carries 72 % of the list's sum - nothing
is proven with it or without it. The same record answers why losers pass:
a third of the screened calls that ended 10 pp behind sat in an earnings
week the plan's gate already holds; the rest share no mark, so no rule is
added. Learning Watch 1.4.0 reads the view. No existing view changes; no
gate, rank or order changes. Rollback: git revert, then bq_views write (the
two views can be dropped by hand; nothing in the live system reads them).

v1.48.0 (9 Dec 2026, the hit rate of the Decision page, split and put on
trial). WHY (owner, 9 Dec 2026 11:02 Riyadh, on the MODEL EVIDENCE tile:
"46.40% INVESTABLE hit rate ... since 2026-11-10: 28.9% (n 253) ... I need
improve this rate to be more better"): one new view, research only.
v_hit_rate_trial (161): every INVESTABLE record the sheet scored (the
tile's own count), split into arms - A the tile, B without Tadawul, C US, D
US after a calm close (the state of the last US session before the record,
at most 5 days old), E D with BUY and risk LOW, F the US names the
selection chose, G the ones it left - per sample (in-sample to 9 Dec,
forward from 10 Dec) and horizon, with two trials on the same days (E
against D, F against G) read by the fixed verdict of v_state_rank_trial
(thin / ahead / behind / no edge / unstable; ahead also needs the hit gap at
or above zero). Read on 9 Dec: the tile is 46.4 %, 50.3 % without Tadawul,
51.7 % for US after a calm close; E reads 64.0 % but only 'unstable' or
'thin' against D on the same days; F is below G at every horizon without
proof. The overlap adjustment counts calendar days (7 / 14 / 30 / 91, as
v_signal_edge_daily: the records fall on calendar days; Codex P2 on
#1225). Learning Watch 1.3.0 reads the trial rows. No existing view changes;
no gate, rank or order changes. Rollback: git revert, then bq_views write
(the view can be dropped by hand; nothing in the live system reads it).

v1.47.0 (8 Dec 2026, the 30 % screen begins with the plan of 8 Dec). WHY
(the outside review's second round of 8 Dec 2026, CG-30, checked on the
plan's own frozen rows): views 1.45.0 put the change of the Daily Plan's
upside screen on 7 Dec, the day daily_plan 1.30.0 was merged (15:38
Riyadh). The plan of 7 Dec had been cut at 07:29 that morning under 15 % -
its rows pass a name at +29 % - and a plan is cut once a day; the first plan
cut under 30 % is 8 Dec's (07:58). v_state_names (157): 30 from 8 Dec, 15 up
to 7 Dec. v_state_rank_trial (159) and v_state_limits (158): words only (the
trial's SQL is unchanged; it reads the corrected list). On 7 Dec the screened
list is then the 5 names of the 15 % screen, not 2. Also restored: the notes
of 1.46.0 below, which the merge of #1216 had cut out of this header (the
code and the views were whole). Rollback: git revert, then bq_views write.

v1.46.0 (8 Dec 2026, India, South Korea, Taiwan and Malaysia). WHY (owner,
8 Dec 2026 01:05 and 01:12 Riyadh, in Arabic: why not Europe, Asia, India
and Malaysia - approve adding the other markets in dollars). Four markets in
v_market_condition (99), read with its rules unchanged: in (Nifty 50 ^NSEI,
fund INDA), kr (KOSPI ^KS11, EWY), tw (Taiwan Weighted ^TWII, EWT), my
(the fund EWM is the reading and the fund: no index of Malaysia is
archived; market_series 1.6.0 adds EWM, so Malaysia has no row until that
job has run). v_market_rank (100) ranks them from 8 Dec 2026, the day they
were added: the days before keep the eleven markets they were ranked on, so
the forward records of v_market_trial and v_ready_trial (from 23 Nov) are
not re-read with markets chosen after they began. v_market_trial (101)
reads the four funds as outcomes; v_ready_list (103) maps INDA / EWY / EWT /
EWM and the listings of India (NS), Korea (KS), Taiwan (TW) and Malaysia
(KL) to them from 8 Dec 2026 too (Codex P2 on #1216: a day before maps as
it did, so v_ready_trial's record is not rewritten). The news and event
views (105, 110) keep the eleven markets: no news place of the four is
archived, and the event trial's forward record began on 23 Nov.
Read on 8 Dec: India calm with the highest trend score of the page; Korea
42 % and Taiwan 22 % under their 250-close highs (drawdown). The live
system never reads BigQuery; the Daily Plan's market gate and its US rule do
not change. Rollback: git revert, then bq_views write.

v1.45.0 (8 Dec 2026, a research cohort is read with its own day's rules).
WHY (outside review of 8 Dec 2026, finding CG-8: the state-ranking SQL
screened the analyst upside at 15 % although the live Daily Plan asks 30 %
since daily_plan 1.30.0, merged 7 Dec 15:38 Riyadh; owner, 8 Dec 2026: "if
there is still any improvement that is required let's move to do that").
v_state_names (157): the screened list uses the screen in force on the
signal day - an analyst upside of 15 % or more up to 6 Dec 2026, 30 % or
more from 7 Dec - and shows it in a new column, screen_upside_min. The risk
limits and the INVESTABLE test did not change; the sector caps, the limits
with holdings, the second source and the rebound pipeline are not replayed.
A change of the Variable TFB_PLAN_EV_UPSIDE_MIN needs a new WHEN line.
v_state_rank_trial (159): no SQL change; it reads the new screened list, so
the whole forward sample (from 7 Dec) is read against the 30 % screen the
plan buys on (read 8 Dec: 2 names on 7 Dec, 1 on 8 Dec - a forward day
counts only when 2 carry a result). v_state_limits (158): the upside band is
split at both limits - 30 or more | 15 to under 30 | under 15 | no target
(was 15 or more | under 15). Read on 8 Dec over every tracked US name: the
30 % band did not beat the 15-to-30 band over a week in a calm or a weak
market and was ahead in a shock - a description of overlapping results;
the plan's 30 % rule was read on the lots the full rules fill, and the
forward trial is its test. Nothing live reads BigQuery; no rule changes.
Rollback: git revert, then bq_views write.

v1.44.0 (7 Dec 2026, the analyst target's revision). WHY (owner, 7 Dec
2026 11:53 Riyadh: "we can move to the next step ... make your check and if
required update"; defect 7 of the morning's review: the upside ranker of
daily_plan 1.11.0 orders by the distance to the analyst target and never
asks how old the target is): one new view, research only.
v_target_revision (160): for the US names of v_state_names with an analyst
upside, the age and direction of the target's last change in Signal_History
(raised / cut within 14 days or longer ago, or unchanged since the name was
first seen), each band's excess against its list's that day (top 5 by
upside; upside 15+), per sample (in-sample up to 7 Dec, forward from 8 Dec),
with the fixed verdict of v_state_rank_trial. Read on 7 Dec: no band reads
ahead or behind; an old target was not the weak case; a recent raise was the
strong one on few names. The ranker is not changed. No existing view
changes. Rollback: git revert, then bq_views write (the view can be dropped
by hand; nothing reads it).

v1.43.0 (7 Dec 2026, the state views read as the plans do). WHY (owner,
7 Dec 2026 10:54 Riyadh: "let's move to the next update requirements" -
the defects of the morning's review): three views of 1.42.0 did not count
as the plans now decide. v_market_state (155): from daily_plan 1.29.0 a
first rise from a deep fall (20 % or more under the high, rising) buys
half the size, so its rule_set is 'half', not 'usual'. v_state_scorecard
(156) and v_state_names (157): a close served the signal days up to 7 days
after it; scripts/market_regime.py refuses a state more than 5 days old, so
a view could give a day a state no plan read - now 5. v_state_rank_trial
(159): a list counted on a day when 2 of its top 5 carried a result, so a
day could be the mean of the 2 names whose result had come in; now at
least 2 and at least 4 in 5 of the names it holds that day. Fixed before
the first forward result (forward days begin 7 Dec; a 1W result comes in
from 14 Dec). Rollback: git revert, then bq_views write.

v1.42.0 (6 Dec 2026, the market's state). WHY (owner, 6 Dec 2026 15:43
Riyadh, in Arabic: the risk limit stops the losses and the profits alike -
one rule for a collapsing or stumbling market, another for a growing or
normal one; 16:17: "start building now all updates"): from 6 Dec the Daily
Plan (1.27.0) and the Exit Plan (1.12.0) choose their rules by the state of
the US market, and the study's two measurements had no view. Five new views,
research only. v_market_state (155): per US close, the state the plans read
(calm / weak / shock), rising, deep and the rule set at the default settings.
v_state_scorecard (156): the signal scorecard of v_signal_edge for the US
names, split by the state at the newest close before the signal day.
v_state_names (157): per signal day and US name, the state, the scores,
three ranks (upside: analyst upside with no risk or investability test;
screened: the plan's screen and ranker; score: the order before it) and the
realized 1W / 2W result. v_state_limits (158): what each band of the risk
score, the analyst upside and the investability was followed by, per state.
v_state_rank_trial (159): the top 5 by unscreened upside against the top 5
of each rival, per sample (in-sample up to 6 Dec, forward from 7 Dec), state
group and horizon, with the fixed verdict. Read on 6 Dec: 705 closes, 86 of
them in a shock (21 rising), none deep; the overall score ranks the US names
forwards in a calm market (+0.10) and backwards in a shock (-0.14); the
unscreened upside list is behind both rivals in the sample so far and stays
a trial. These views read the names the engine tracks; the Rebound Watch
(arm E of the paper book) keeps its own frozen list and record.
Each view reads every source once (a CTE is worked again at every use). No
existing view changes. Rollback: git revert, then bq_views write (the five
views can be dropped by hand; nothing reads them).

v1.41.0 (5 Dec 2026, cash as the floor). WHY (owner, 5 Dec 2026 16:28
Riyadh: two videos to review "and if can take any benfit from that"; the
review's first addition, observe only): v_hold_vs_switch holds each holding
against the best other stock of its market and never against cash, while a
US Treasury bill pays a known yield without a stock's risk. Two new views,
research only. v_cash_hurdle_eval (153): per horizon (1W, 2W, 1M, 3M), the
US engine records of v_outcome_excess whose forecast was under what the
13-week bill (^IRX, as of the record's day) paid over the same days against
the rest - each group's result less the bill, how often it beat the bill,
and the daily gap (days with 3 names or more on each side) with its
overlap-adjusted t, both halves and the fixed reading of v_signal_edge.
v_hold_vs_cash (154): per holding and horizon (1M, 3M, 12M), its own price
forecast, the bill over the same days (its newest quote on or before the
snapshot, 0 to 7 days old - Codex P2 on #1188; a discount rate d returns
d x 91/360 / (1 - d x 91/360) over 91 days, pro rata), the dividend it paid
over the last year read from its own bars (v_bars_clean: close / adjusted
close a year back against the newest bar, one price basis, 0-30 %), the
margins and a fixed verdict: ABOVE CASH, DIVIDEND COVERS, BELOW CASH, or NO
CASH RATE outside the US. Read on 5 Dec: the bill at 4.218 % (4.32 % a year);
every horizon of the evidence is thin (1M: 210 records under cash returned
-1.82 pp against it, the other 1,243 +1.65 pp, but over 24 days with both
groups the daily gap's t is 0.30 and its halves disagree). scripts/
markets_board.py 1.4.0 shows both views in its section 5b. No existing view
changes. Rollback: git revert, then bq_views write (the two views can be
dropped by hand; nothing reads them but the board, which says when they are
missing).

v1.40.0 (28 Nov 2026, the thirds are constants). WHY (external audit of 28 Nov
2026, finding 08; owner, 28 Nov 18:30 Riyadh, in Arabic: a full review to
improve the return and the recommendations): v_forecast_record 1.39.0 worked
out the cuts of its thirds again on every read, from the calls scored by
27 Nov. A late correction of one old record (a duplicate expired, a bar
restated) could move a cut, and with it the band of every call - after the
forward test of the thirds began on 29 Nov. The same day the owner switched
TRACK_DEDUP_MATURED to enforce and 27 old records were expired. The cuts held
(US one-month 2.6724 and 4.2143), by luck. WHAT: the 37 pairs of cuts
1.39.0 read on 28 Nov at 18:30 Riyadh are written into the view as constants.
The view's 133 rows are unchanged, row for row (compared in BigQuery before the
change). No other object changes. Rollback: git revert, then bq_views write.

v1.39.0 (28 Nov 2026, the forecast record). WHY (owner, 28 Nov 2026 01:02
Riyadh, in Arabic: at least 5 % a month on the capital, in all cases. 01:30:
"make full review and engening restructured looking for better results"):
the pages show each name's promise, and the record says what such promises
delivered - the US one-month buy calls promised +3.66 % and delivered
+1.13 %, the Saudi ones promised +4.64 % and delivered -4.37 %. One new view,
research only. v_forecast_record (152): per market, horizon and promise third
(the thirds cut once, on the calls scored by 27 Nov 2026, so they do not move)
and for all calls and the calls from 29 Nov 2026, the scored INVESTABLE buy
calls' mean promise and result, the share of the promise, how often they rose
and how often they beat their own index (SPY, ^TASI.SR, ^HSI, ^STOXX, ^FTSE,
^N225, 000300.SS, else ACWI) over the same dates, and a fixed reading. Read
on 28 Nov: the US one-month calls of the highest third of promises (4.24 %
and up) made +3.26 % on average, 72 % rose and 71 % beat SPY, those of the
lowest third (2.67 % and under) lost 1.28 %, and every Saudi third lost money.
scripts/forecast_record.py 1.0.0 copies the view into the Forecast_Record tab,
and scripts/daily_plan.py 1.12.0 shows each name's honest forecast from it
(observe). No existing view changes.

v1.38.0 (28 Nov 2026, one shadow regime rule). WHY (week plan of 23 Nov
2026, package 6: "the audit's bull / choppy / risk-off regime and our
adverse-state count become one shadow rule", exit test "regime labels are
logged daily"; the market-state count was folded into it): the live gate
reads one test per market (v_market_condition's five labels), and nothing
says whether a market's trend, breadth and volatility agree. Two new views,
research only. v_regime_shadow (150): per equity market (us, sa, eu, jp,
cn) and close - the index against its rising or falling 200-close average,
the share of TFB's followed names over their own 50-close average (their
archived closes up to that day only; Codex P2 on #1113), the volatility
percentile over 252 closes, the US adverse-state count (as
v_projection_scorecard counts it) and one label, rule_version 1 fixed on
28 Nov before any forward close: RISK_OFF (trend down, volatility
percentile 80+, breadth under 30, or 3+ adverse US states), BULL (trend up,
volatility percentile under 60, breadth 50+ or unknown, at most 1 adverse
US state), CHOPPY otherwise. No later close is read. scripts/
regime_shadow.py 1.0.0 freezes each final close's row once into
regime_shadow_log, the forward record. v_regime_shadow_insample (151):
each shadow label and each condition label against the index 5 and 21
closes later, per market, on the closes before 29 Nov - labelled in-sample,
not evidence. Read on 28 Nov: no label sorts the next month the expected
way with a t of 1 or more; the US RISK_OFF closes were followed by +2.62 %
(BULL +0.47 %), and the condition labels stress, drawdown and crash_day by
+6.11, +4.10 and +4.85 % (weak -0.42 %). No existing view changes.

v1.37.0 (27 Nov 2026, clean bars for the return maths). WHY (the same plan
item as 1.36.0, whose exit test reads "the challenger re-read"): v_bar_jumps
found the jumps; nothing kept them out of a return. 27 of the 29 symbols are
in the shadow challenger's books, and a result that spans one of them
averaged 302 points of excess in the US and 98 in Saudi (7 and 6 for the
rest). The challenger's first forward book forms on Mon 30 Nov 2026, so the
fix lands before it. WHAT: v_bar_jumps (43) and v_bar_jump_symbols (44)
move from 148 and 149 to the front of the return views (bodies unchanged),
and v_bars_clean (45) is new: symbol_bars_daily less the bars of the
one-to-three-bar spikes (8 bars on 7 symbols on 27 Nov), with a price basis
per bar that starts anew at every detour jump and every unexplained jump of
3 times or more (23 breaks on 10 symbols). v_challenger_v0_features (144)
reads it and runs every window inside one basis; v_challenger_v0_ranks (145)
measures the result inside one basis, so a result that spans a break is
left empty. Model, ranks, weights and reading rules are unchanged. Re-read
on 27 Nov: HK, JP and OTHER identical (HK still 'CANDIDATE (forward test)');
SA and US move in the third decimal and keep 'NO EDGE'.

v1.36.0 (27 Nov 2026, the bar archive check). WHY (full project review of
27 Nov 2026, plan item 'Split and bad-print check on the nightly bars';
owner, 27 Nov 2026 16:30 Riyadh: "ok let's start do your recommdadtions and
optimzation phase"): every return in the research views is a ratio of two
archived closes, and no view listed the bars that sit on another price
basis or the splits recorded without adjustment. Two new views, research
only: v_bar_jumps (148) - every session whose close is 1.5 times the
previous archived close or more, or two thirds of it or less, paired with
the next jump that undid it (product of the two ratios 0.8 to 1.25, at most
60 days apart): 'spike' (back within 3 bars), 'detour' (back later), 'step'
(nothing undid it) or 'too new' (fewer than 3 later bars);
v_bar_jump_symbols (149) - one row per symbol with a fixed reading: two
price bases, bad bar, large step (3 times or more), too new, steps under 3
times; is_new marks a jump within 7 days of the archive's newest bar. On
the archive of 27 Nov: 107 jumps on 29 symbols - 3 symbols on two price
bases, 5 with a bad bar, 6 with a large step, 15 with steps under 3 times.
No existing view changes; nothing reads the new ones yet. Review of PR
1107: v_bar_jumps carries 'factor' (not rounded) and the symbol view tests
that against 3, so a step of 2.9994 times is not read as a large step.

v1.35.0 (27 Nov 2026, a reading needs its test). WHY (full project review
of 27 Nov 2026, approved by the owner at 14:06 Riyadh: "ok approved and start
doing the need"): the Learning Watch page listed 15 PROVEN rows, all from
v_outcome_sector (86) - 'beats its market' at an average edge of +0.5 points
with 55% of calls ahead, on calls that overlap (a name is counted once per
day) and with no test. The view now carries t_adj - the mean over distinct
recording dates over its standard error, divided by SQRT of the horizon in
days, as v_forward_signal_gates does - and 'beats its market' / 'loses to
its market' also need t_adj of 2 or more either way. On the data of 27 Nov:
2 of the 15 cells keep the reading (t 2.11 and 2.46), 13 read 'no clear
edge' (t 0.22 to 1.87). One new column (t_adj, before reading). Research
only. Review of PR 1106: the divisor was 91 days for every horizon past 1M,
which would overstate the t of a 6M or 1Y cohort (by about 1.4 and 2). Each
horizon is now divided by its own days (7 / 14 / 30 / 91 / 182 / 365) in both
views that carry the adjusted t - v_outcome_sector (86) and
v_forward_signal_gates (138) - and a horizon outside that list has no t and
so no claim. The archive holds only 1W, 2W, 1M and 3M today, so no number on
either view moves.

v1.34.0 (27 Nov 2026, the shadow challenger v0). WHY (week plan of 23 Nov
2026, package 5; owner, 23 Nov 2026: "go and Start build"): the 23 Nov deep
audit asks for a challenger to the live score, built only from data TFB
holds - two years of daily prices - and judged per market, net of cost, on
dates it never saw. Four new views, research only: v_challenger_v0_features
(144) - per share and session, 12-1 and 6-1 month momentum over 63-session
volatility, the 63-session return and the 126-session downside volatility,
from that close and earlier ones only; v_challenger_v0_ranks (145) - the
first session of each ISO week of each market, each input ranked inside its
market and sector (at least 20 peers, else the market, else neutral), and the next 21 sessions
from the NEXT close against the market's benchmark; v_challenger_v0_walkforward
(146) - each market's weights learned from earlier dates whose results had
all closed (purged), the score, a shadow action and a shadow size per name;
v_challenger_v0_scorecard (147) - rank correlation, top fifth against the
benchmark net of cost and top minus bottom fifth, with overlap-adjusted t
and a reading fixed before the first read. check_objects() now refuses a
challenger view that could look ahead (lookahead_problems): an input view
with a forward window, a result taken from any CTE but the label one, an
entry at the formation close, or weights trained on a result still running.

v1.33.0 (27 Nov 2026, the reading before the entry). WHY (outside
engineering audit the owner uploaded on 26 Nov 2026, finding D1; owner, 26
Nov 2026 19:13 Riyadh, in Arabic: "if it is ready, build it now"):
v_news_llm_days (141) entered at the first close after the news day, but the
language model reads the gate's 72-hour name window, so 90 of the first 108
name headlines were read one to three days after their news day - their
entry close came before the reading. The entry is now the first close after
both the news day and the New York date of the day's last reading
(last_read_at, a new column), within 6 calendar days of that date. Both
readers keep the same entry, so the duel stays fair. No other file changes.

v1.32.0 (26 Nov 2026, the news read twice). WHY (owner, 26 Nov 2026 15:34
Riyadh, in Arabic: "let us start with this too and see how we can develop
the system, linked with BigQuery and the other files"): the gate's headlines
are now also read by a language model in observe mode (news_llm_reader
1.0.0, tab _News_LLM), and it earns a place only if its reading says more
about the next sessions than the word lists' does. A new source table,
news_llm (archive_to_bigquery 1.2.0 copies the tab nightly), and four new
views, research only: v_news_llm (140) - one row per labelled headline, both
readings side by side; v_news_llm_days (141) - each reading summed per
name-day (COMPANY, US names, against the same-day US names) and per news day
(MACRO, against SPY), over the next 1 and 5 sessions from the first close
after the news day (the method of v_company_news_eval); v_news_llm_eval
(142) - each reading's scoreboard with a fixed reading; v_news_llm_duel
(143) - the days the two part, and which was right. No file of 1.31.0
changes.

v1.31.0 (26 Nov 2026, the forward signal ledger). WHY (week plan of 23 Nov
2026, package 4; owner, 23 Nov 2026: "go and Start build and daily in the
moring start to build the remaing"): a rise is not a win when the market rose
more, and a gate is judged by what it kept out as well as by what it let in.
Three new views, research only: v_forward_signals (137) - one row per signal
and horizon from v_outcome_engine, with its gate and block reason, the
benchmark of its own market over the same dates (SPY total return, ^TASI.SR
price only, ACWI otherwise; anchored on the last session closed when the
record was made), the return above it net of 0.50 points of cost, benchmark
beat and status - HOLD records included, with the long-side outcome the
engine does not give them; v_forward_signal_gates (138) - per period, market,
horizon, gate and block reason, the blocked winners and the admitted losers,
with a reading fixed on 26 Nov 2026 (earlier rows in-sample);
v_forward_signal_recon (139) - the ledger's counts against the engine's, with
a verdict. No file of 1.30.0 changes.

v1.30.0 (26 Nov 2026, the stop judgment, the value screen and the cash
entry). WHY (owner, 26 Nov 2026, Riyadh, in Arabic - 01:07: is the fall
temporary or lasting, adjust the stops or keep them, "the system must have
reason, wisdom and flexibility"; 01:22: "there is cash and the market is
falling, so there are big chances ... but that is not used"; 01:37: "please
do the required build now"). Six new views, research only, each rule fixed
on 26 Nov 2026 and read as in-sample before that day:
v_stop_cause_events (131) - US and Saudi shares falling 8 % in 15 sessions,
the cause (with the market, on its own, mixed), the verdict of the ladder
under test and the next 5, 10 and 20 sessions; v_stop_cause_learning (132) -
its record against selling at the fall; v_value_screen (133) - the US shares
passing a plain value screen each archived night, beside the engine's label;
v_trial_value_screen (134) - that list and the engine's INVESTABLE names
against all liquid US names, 1W and 2W on; v_cash_entry_events (135) - cash
entered into SPY after the market's first not-calm reading, all at once, in
three parts or after the first calm close; v_cash_entry_trial (136) - its
record against cash. No file of 1.29.0 changes.

v1.29.0 (24 Nov 2026, snapshots of the heavy views). WHY (owner, 24 Nov 2026
13:07 Riyadh: BigQuery more, faster, more accurate; 13:53 "Let's go with
next"). scripts/bq_snapshots.py 1.0.0 computes v_universe_latest,
v_news_understanding and v_news_trend_learning once after each collector into
snap_* tables (SNAP_TABLES, declared as sources). One file changes:
v_symbol_news_class_now (128) joins snap_universe_latest instead of
v_universe_latest - the hourly read no longer recomputes the universe (about
0.24 GB a read). The snapshots are refreshed before this version is applied.

v1.28.0 (24 Nov 2026, the hourly news reading scored). WHY (owner, 24 Nov
2026 12:17 Riyadh: "ok let's start the next stage" - the interim daily
reading of the news record). Two new views, research only:
v_news_now_eval (129) - per US symbol and session, the FIRST News Now reading
with refreshed news and an expected move, then the stock against SPY for the
rest of that session, the next session and the next five (every outcome
starts at or after the reading); v_news_now_learning (130) - that record per
state and horizon with the measure and the fixed reading of
v_news_trend_learning. No file of 1.27.0 changes.

v1.27.0 (24 Nov 2026, the hourly news reading). WHY (owner, 24 Nov 2026
10:10 Riyadh, in Arabic: the news analysis should act on the reading of a
stock's price now, through gathering, comparing and forecasting - not only in
the 8 Dec review; 10:20: "let us start"). scripts/news_now.py 1.0.0 reads the
company news of the holdings and the Top 10 names every hour of the US
session into a new source table, symbol_news_intraday (with its own log,
news_now_log). One new view, research only: v_symbol_news_class_now (128) -
file 97's rules, unchanged, over the hourly table (the test holds that the two
files differ only in the name, the source table and the description). The two
tables are created by the job's first run; this view is applied after it. No
file of 1.26.0 changes.

v1.26.0 (24 Nov 2026, confidence calibration and the shock-drop shadow rule).
WHY (owner, 24 Nov 2026 01:07 Riyadh: "check now we are able to achieve our
target" - the INVESTABLE hit rate above 70 %; 00:58: NVDA fell 39 % on its
CEO's resignation and rose 31 % when he returned - "the stock became
attractive to buy"; 01:11 "ok, no objection"; 01:18 "Ok let's start"). The
check of that night: 47.7 % of the 2,389 scored INVESTABLE records rose, but
58.0 % beat their own market; Saudi HIGH-confidence calls rose 23.8 % of the
time against 53.8 % for Saudi MEDIUM. Three new views, research only:
v_confidence_calibration (125) - the tile's population by market, confidence
and month, the share that rose, the market's own return over the same dates
(SPY, ^TASI.SR, ACWI), the share that beat it, and whether HIGH did better
than MEDIUM; v_shock_drop_events (126) - the 100 largest US companies with
bars falling 30 % within 15 sessions, entered at the first close of the fall
(A) or after the first confirmed turn (B), scored against SPY over 5, 10 and
20 sessions; v_shock_drop_learning (127) - that rule's record with a fixed
reading (history is in-sample; forward from 24 Nov 2026). No file of 1.25.1
changes.

v1.25.1 (23 Nov 2026, the news understanding kept lean). After the 1.25.0
deploy, BigQuery refused to plan a read of v_news_understanding ("too many
subqueries or query is too complex"): it joined v_news_trend_learning and
v_projection_context, which expanded v_news_trend_daily a second time beside
the market views. v_news_understanding (124) now reads v_news_trend_daily and
v_universe_latest only; each state's record (v_news_trend_learning) and the
projection (v_projection_context) are read beside it, as the strategist's
price_drivers tool does. No other file changes.

v1.25.0 (23 Nov 2026, news and trend read together). WHY (owner, 23 Nov
2026 12:34 Riyadh): "deep understanding of information ... analysis news ...
using data and information and in same time use strategy and trend". A
headline alone carried no edge in TFB's record (v_company_news_eval) and a
price alone is a trend; research reads them together (Chan 2003: a move with
news continues, a large move without news reverses; Tetlock 2011 and
Lopez-Lira and Tang 2023: news the price has not answered drifts its way).
Three new views, research only: v_news_trend_daily (122) - per US stock TFB
follows the company news of and per session from 1 Oct 2026, the company
news score from both feeds, the price answer against SPY over two sessions
and its z, the trend before, a state fixed from that research before the
data was read, its expected direction and fit with the trend, and the
returns against SPY over the next 1 / 5 / 10 / 20 sessions; v_news_trend_
learning (123) - each state's record by period, trend fit and horizon, with
an overlap-adjusted t over dates and a fixed reading (only sessions from 24
Nov 2026 count as evidence); v_news_understanding (124) - per stock today:
the latest state, headlines, trend, the expected move and its record, TFB's
own view, the agreement between them and the projection context, in one
line. No file of 1.24.0 changes.

v1.24.0 (23 Nov 2026, the projection context). WHY (owner, 23 Nov 2026 10:03
Riyadh): "make more deep analysis ... link the last updates ... news, future
options, financial derivatives, any other related data and information that
can support the projection accuracy". The review of that day found, on the
2,569 scored INVESTABLE buy calls, that the promised return and the result
were uncorrelated (r = -0.04), that a one-sigma range from realised
volatility held about 57-59 % of the results instead of 68 %, and that the
count of adverse US market states at the call (VIX 20 or more, VIX curve
inverted, VVIX high, MOVE high, credit weakening, 10-year yield jumping)
sorted the US calls (0 -> 62 % hit, 3 or more -> 30 %; in-sample). Two new
views, research only: v_projection_context (120) - per stock the promise
against its own one-sigma move (Cboe implied volatility when read, else
realised), the one-month range, an observe-only shadow projection capped at
0.7 sigma and the adverse states now; v_projection_scorecard (121) - five
rules fixed on 23 Nov (B0 baseline, P1 at most 1 adverse state, P2 promise
within 0.7 sigma, P3 both, P4 3 or more adverse states) on the scored US
calls, in-sample and forward from 24 Nov, with a within-day lift for the
stock rule, a between-days lift for the market rules and a kept-against-
left-out lift clustered by call day for P3, every t overlap-adjusted (Codex
P2 x2 on #1064). No file of 1.23.0 changes.

v1.23.0 (22 Nov 2026, the price drivers). WHY (owner, 22 Nov 2026 19:53
Riyadh): "add how future options and other options affect the current price
and recommendations ... add this effect to our score and analysis, also check
other factors that effect current price and add them to our project". Five new
views, research only, and one new source table, options_daily (scripts/
archive_options_reading.py v1.0.0: Cboe's delayed chain and FINRA's daily
short volume, read once a night for the names TFB holds, rates and the largest
US names). v_options_reading (115): per name and day the implied volatility,
its 1-year percentile and term ratio, the implied move to the front expiry and
whether an event is priced, 25-delta put skew, call-minus-put IV, put/call
volume and open interest, short volume and its z against 20 days, and an
options tilt from the cross-section. v_market_drivers (116): the US market's
forces per day from market_series_daily - the VIX curve (VIX9D, VIX3M, VIX6M),
VVIX, SKEW, MOVE, index futures against cash, the 10y-3m curve, the dollar,
credit (HYG/IEF), breadth (RSP/SPY), small caps - each with a state, and SPY's
next 5 and 20 sessions. v_market_driver_learning (117): each driver state's
record against SPY over about three years, in-sample. v_price_drivers (118):
every stock on TFB's pages with its options reading, implied over realised
volatility, the week against its sector ETF, volume against average, analysts'
monthly change, days to earnings and the market's state, plus an observe-only
score with drivers beside TFB's overall score. v_driver_learning (119): each
stock-level driver's daily rank IC and quintile spread against the next week's
excess return, read 'too few weeks' under 8 weeks. Nothing decides, gates or
counts from them. No file of 1.22.0 changes.

v1.22.0 (22 Nov 2026, the learning scorecard). WHY (owner, 22 Nov 2026): "check
the system is getting learning day over day and how we can improve and
accelerate the learning ... how system can learn from the previous loss". The
full review of that day found that the hit rate follows the market's
condition, that stops caused most of the real loss, and that no rule is ever
re-tested by itself: every finding so far was a one-off query. One new view,
research only: v_learning_scorecard (114) - a list of ten rule variants fixed
on 22 Nov before any forward data (the armed market hold list, the same
without 'weak', without Tadawul, the selection gate, both gates, stops at 5 /
8 / 10 % on daily closes, and the sell side against the buy side), each
against its baseline on the scored calls of v_outcome_engine, the market
label of v_market_condition at the last close BEFORE the call and the signal
v_signal_history recorded on the day of the call. Per period ('in-sample,
not evidence' / 'forward from 2026-11-23'), horizon and arm: calls, call
days, hit rate, mean result, worst 5 %, the baseline's, the mean daily lift
and its t; a forward row is read only at 20 call days and 40 calls (t >= 2
BETTER, t <= -2 WORSE). A rule needs about 20 call days to be judged and that
clock cannot be shortened; ten variants now run on it at once. No file of
1.21.0 changes.

v1.21.0 (21 Nov 2026, the forward event scenarios). WHY (owner, 21 Nov 2026
11:03 Riyadh, item 5 of the build list): "News: a news reading per market;
forward event scenarios; momentum/surprise; influential figures of 19 Nov;
score every news signal"; the design of 16 Nov 2026: each scenario carries
its probability, is logged before the outcome and scored after it (Brier).
Five new views, observe only, over econ_calendar (archive_econ_calendar
1.0.0, a new source table): v_event_calendar (109) - the Fed, ECB, Bank of
Japan and OPEC+ meetings on their official dates (2023-2027) and the tracked
releases of the US, the euro area, Japan, China and Saudi Arabia, each figure
against its forecast in units of the family's earlier misses (above / in line
/ below); v_event_reactions (110) - each market's move from the close before
an event to the first close after it, at each market's own close time, over 5
closes, and after the event close, against its normal daily move;
v_event_scenarios (111) - for each event, held or ahead, what the earlier
events of its family did: the band of the event-day moves, the chance of a
big move, the median move after a figure above / below its forecast, and the
chances of the figure itself; v_event_trial (112) - each scenario against
what came ('forward' from 23 Nov 2026); v_event_trial_summary (113) - the
scorecard: the band against 80 %, the big-move chance against any day's, the
direction and the drift after a figure against a coin (each event counted
once over its markets), the figure chances of the releases against equal
thirds. A forward event is scored on the scenario logged last before it
(event_scenario_log, appended by archive_econ_calendar 1.1.0 after each
calendar run), never on one rebuilt later (Codex P2 on #1050); the backtest
is rebuilt from today's calendar. One event per release: EODHD lists some releases twice ("Oct" and
"Oct. 2026") and a first estimate with its revisions (US GDP, a flash and its
final) under the same period, so a family's same period within 120 days is
one release. First read (backtest, the history loaded on 21 Nov 2026, run
44914578389: 27,886 releases of six economies since November 2023; 544
events with 5,805 event-market rows): the band of the earlier moves held
72.9 % of 4,342 rows (a true band 80 %: a band read off 8 to 35 earlier
events is narrower than the truth); event days moved a normal day or more
25.7 % of the time against 25.2 % for any day, and the families' chance of
it did not beat any day's (skill -0.08); the direction after a figure held
52.1 % of 1,502 rows over 148 events (z 1.38, not proven), the drift after
the close 52.4 % (z 1.59); the figure chances scored -0.01 against equal
thirds over 342 figures. No family reaches 20 events scored for direction
yet. Research views: the live system never reads BigQuery.

v1.20.0 (21 Nov 2026, the news by market and by person). WHY (owner, 21 Nov
2026 11:03 Riyadh, item 5 of the build list): "News: a news reading per
market; forward event scenarios; momentum/surprise; influential figures of
19 Nov; score every news signal." Four new views, observe only, over the
three sources archive_news_themes 1.1.0 merges into its new table
news_entity_daily (kept apart from news_theme_daily, whose every feature the
news loop of 19 Nov 2026 reads): v_market_news (105) - each
news day, each market's place (the US, Saudi Arabia, the war zone around the
Gulf for gold and oil, Europe, Japan, China / Hong Kong) against its own
previous 250 news days: the share and tone of the news naming it and the
fighting located there, a 5-day score signed for the market (favourable /
neutral / unfavourable), its momentum and a surprise flag; v_people_news
(106) - the same for 17 people who move markets, with a spike flag and the
markets each is expected to move; v_news_trial (107) - each US session, each
market's reading of the day before and what its fund did over the next 5,
10 and 20 closes (v_market_trial; 'forward' from 23 Nov 2026); and
v_news_trial_summary (108) - the scorecard: each reading against its
signal's own mean, an overlap-adjusted t, and the signal's rank correlation
with the markets' next changes. First read (backtest, about 690 sessions
from Feb 2024; the windows overlap): no news reading is proven - favourable
news was followed by -0.15 / -0.40 / -0.87 pp against the signal's mean over
5 / 10 / 20 closes (t -0.77 / -1.04 / -1.51), unfavourable news by +0.01 /
+0.33 / +0.74, the rank correlation -0.02 / -0.06 / -0.11 (t -0.79 / -1.50 /
-1.86); improving news +0.18 pp over 5 closes (t 1.09); an unfavourable
surge +0.47 / +0.68 / +1.17 pp; no person's spike reached a t of 1.1 over 10
closes. If anything, bad news has been followed by rebounds; the forward
sessions decide. Research views: the live system never reads BigQuery.

v1.19.0 (21 Nov 2026, the ready list). WHY (owner, 21 Nov 2026 11:03 Riyadh,
items 3 and 4 of the build list): "A ready list: each day the 2-3 best
qualified names from the top-ranked markets, each labelled with what it is
waiting for (cash / calmer market / switch)" and "The Daily Plan's hold then
works market by market. It follows the market an asset tracks, not the
currency it trades in." Two new views, observe only: v_ready_list (103) - on
each archived day every qualified name (INVESTABLE, INVEST, the panel floors,
not held that day; the day's last copy first, then the floors) with the
market it tracks (the market funds by name, US REITs, Tadawul REITs,
Hong Kong / China, Tokyo, Europe; anything else not read yet), that market's
state that day, the ready order (open markets first, two names per market,
then the market's rank and the name's 1-month expected return; the top 3 are
the ready list), what it waits for, and the live US rule beside it;
v_ready_trial (104) - what those names did over the next week and two weeks
(v_forward_universe), by the state of their market, on and off the ready list,
and held or not by each rule. First read (names of 31 Oct - 14 Nov, 1 week,
a falling stretch; windows overlap): the names the live US rule held moved
-1.11 % against +0.69 % for the others (720 and 428 name-days); the market
rule's held names -0.84 % against +0.38 % (768 and 380); the ready list's 43
name-days -1.73 % against -0.39 % for the other qualified names - the list
is not proven. The worst 5 % is exact (PERCENTILE_CONT). The switch check of
item 4 is v_hold_vs_switch (1.9.0), shown beside them by markets_board 1.1.0.
Research views: the live system never reads BigQuery.

v1.18.0 (21 Nov 2026, a condition reading for every market). WHY (owner, 21
Nov 2026 11:03 Riyadh, the build list after the voice call): "A condition
reading for every market, with the same tests as v_market_regime ... A daily
ranking of the markets by trend and risk ... When every market is weak, cash
stays cash ... Accuracy: log and score everything. Observe for two weeks (10
sessions), then review with the owner." Four new views, observe only:
v_market_condition (99) - the five v_market_regime labels for eleven markets
(US, Saudi Arabia, Europe, Japan, China / Hong Kong, gold, oil, bonds, sukuk,
US REITs, Saudi REITs), the limits scaled to each market's normal volatility
(k = normal yearly volatility / 16; the US unchanged: its labels equal
v_market_regime's on all 755 sessions of the archive), what each is waiting
for, and a trend score; v_market_rank (100) - each calendar day, each
market's latest condition, open (calm) or hold, the day's order and the
verdict (ALL ON HOLD - cash stays cash when none is open); v_market_trial
(101) - each US session, each market's state and what its fund did over the
next 5 and 10 closes from the first close after the day ('forward' from 23
Nov 2026, 'backtest' before it); v_market_trial_summary (102) - the scorecard
the 10-session review reads. File numbers may now have three digits
(NNN_<object>.sql) and the files are applied in number order (99 before 100);
the two-digit files keep their order. Research views: the live system never
reads BigQuery; nothing in a score, a pick, a gate or an order changes.

v1.17.0 (21 Nov 2026, the company news against its peers). WHY (owner, 21 Nov
2026 02:20 Riyadh, in Arabic: "let us also review the news analysis and review
the updates for 6 hours"). The review found every class of v_company_news_eval
beating the S&P 500 - neutral as much as positive - because the US names of the
archive beat the index in a falling market, not because of their news: the
comparison with SPY was measuring the names, not the news. v_company_news_eval
now also sets each name-day against the same-day average of every US name in
symbol_bars_daily over the same 1 and 5 sessions from the same close (about 490
names; new columns mean_1d_peer_pp, mean_5d_peer_pp, matured_5d_peer,
beat_5d_peer_pct, corr_5d_peer and peers, added after the old ones), and the
reading is taken from the peer columns (THIN from the peer matured count); a day
with no SPY bar now keeps its peer figures instead of being dropped (none was,
since 15 Sep). First peer read (news days 2 Oct - 18 Nov): positive +0.69 pp
on 52 matured days, neutral +0.67 pp on 186, negative +2.55 pp on 5, correlation
0.019 - still NO EDGE, and the index had added about half a point to every
class. The SPY columns stay for continuity. scripts/news_board.py 1.3.0 shows
the peer figures, with SPY beside them. Nothing in a score, a pick or an order
changes. Research view: the live system never reads BigQuery.

v1.16.0 (20 Nov 2026, the company news re-read). WHY (owner, 20 Nov 2026 12:54
Riyadh, in Arabic: "let us do the expected improvement to the news
classification, improve it and re-classify it"). The news scoreboard showed the
provider's sentiment says "positive" on 97 % of name-days and carries nothing;
reading the 1,306 archived headlines found that four in ten of those filed
under a symbol are about another company. New v_symbol_news_class: every
headline re-read from its own text - relevance (company / actor / roundup /
noise / other), event type, direction, weight and score - with the provider
polarity beside it; the same rules written in Python gave the same reading on
all 1,306 headlines (a plain US ticker never counts right after a colon:
"XTRA:CBK" is Commerzbank, not CBK.US - found by the worked examples in the
tests; and the company counts as the one speaking about others only for a
rating, target or view - never for its own dividend, guidance or results:
"Star Bulk Carriers raises dividend" is company news - review P2 on PR 1038).
New v_company_news_eval: the scoreboard of the new classes
(entry the first close after the news day, 1 and 5 sessions against the S&P
500, US names), the provider's sentiment scored the same way beside it. First
read: the classes are balanced at last (positive 21 %, neutral 77 %, negative
2 %, against the provider's 98 % positive) but carry no edge yet (correlation
0.02; reading NO EDGE). scripts/news_board.py 1.2.0 shows each holding's
re-read news in a new section 7. Nothing in a score, a pick or an order
changes. Research views: the live system never reads BigQuery.

v1.15.0 (19 Nov 2026, the trial labels on the pages). WHY (owner, 19 Nov 2026
18:46 Riyadh, verbatim: "This new updat for news is linked with the
recommdadtions pages like protofilo or investment pages"; 18:50, in Arabic:
"do the best and most suitable for the project"). The two open trials - C-2 and
the news overlay - lived only in BigQuery and on News_Board, away from the
pages where the owner decides. New v_c2_calls: every buy call with what C-2
does with it (kept or not, its upside rank in the day, the conditions it
fails), built on v_trial_c2's own WITH block, character for character, so a
label cannot disagree with the trial. scripts/trial_labels.py reads it for the
observe-only Trial_Labels tab. Research view: the live system never reads
BigQuery; no decision depends on it.

v1.14.0 (19 Nov 2026, the news learning loop). WHY (owner, 19 Nov 2026: world
news - wars, politics, the economy, AI fear, elections, summits - must be
classified, weighted by kind, tested on the past and able to correct itself;
then 13:06 Riyadh, verbatim: "Let's Start build the new news and it's effect in
the file by the best way that you propse and before doing that make more final
test then apply the changes by the best possible and effective way"). The final
test of that day (three years of GDELT against the US sector ETFs, no
look-ahead, 75 scored weeks) found no news weight that beats chance yet: the
favoured-minus-avoided sector spread was 0.15 - 0.17 points a week with a t of
0.5 - 0.7, and the same method fed news 8 to 40 weeks old did as well. So the
news is built to learn and to be measured, not to move a recommendation. New
source table news_theme_daily (scripts/archive_news_themes.py). New
v_news_theme_weekly (weekly themes and their surprise), v_news_sector_weights
(walk-forward weight of every theme for every US sector, switching itself off
when its own record turns bad), v_news_sector_tilt (favoured / avoided
sectors per news week, two arms), v_news_overlay_list (the investable list
beside its news version, a shadow) and v_trial_news_overlay (the trial, forward
evidence from 20 Nov 2026, promotion rule fixed now). Nothing on a page, in a
score or in a pick changes. Research views: the live system never reads
BigQuery. APPLY ORDER: the news table must exist before these views are
created - run the BigQuery News Themes workflow (write) first.

v1.13.0 (19 Nov 2026, the standing lost-opportunity comparison). WHY (owner,
19 Nov 2026 10:04 Riyadh, verbatim: "make better compsion between the ROI as
the investable recommdadtion and the best avalaible in the market as actual
result and what we are missed to be consider in the future as well"). The
review of that morning had to rebuild the comparison by hand. New
v_forward_universe: every liquid market-page equity and archived day with its
forward 1W / 2W price return, status, call, sector and volatility tercile. New
v_investable_vs_market: the investable list and the buy calls beside the
market median, the best tenth, sectors and volatility terciles, per day. New
v_missed_winners: the day's 20 best risers with the cause each was not a pick.
In-sample read (31 Oct - 19 Nov): the investable list 0.18 points under the
market median at one week (48.5% above it), the low-volatility tercile 0.37
over and the high one 1.51 under, the best tenth 11.6 over. Nothing on a page,
in a score or in a pick changes. Research views: the live system never reads
BigQuery.

v1.12.0 (19 Nov 2026, the second trial and outcomes by sector). WHY (owner,
19 Nov 2026 01:18 Riyadh: full review - compare the calls with what the market
did, how many investable names gained or lost, how to improve forecasting and
recommendations, check the data for alignment; then 01:49, verbatim: "start
building the plan that helps outperform and make sure the recommendations
beat the market by a much bigger margin"). The review found the champion (all
buy calls) level with its markets, HIGH-confidence buy calls losing 5.3% in a
month, Tadawul buy calls losing to TASI at every horizon, the analyst target
upside the only input ranking the next month the right way, and no view able
to read outcomes by sector because Performance_Log records carry no sector.
New v_symbol_sector: one GICS sector per symbol (the market pages' latest,
else the Top 10 board's; the six provider spellings folded as in
core/sectors.py). New v_outcome_sector: buy calls by market group, sector and
horizon against the market benchmark, with a fixed reading (100-call floor).
New v_trial_c2: C-2 keeps a buy call that is not HIGH confidence or
reliability 80+, not a Tadawul call, and in the top half of its day by analyst
target upside; it is measured against the champion like C-1, with the
overlap-adjusted t of v_trial_shadow_v2. Rule and promotion test fixed on
19 Nov before any forward day; only calls from 20 Nov 2026 are evidence.
C-2 membership is decided over every buy call of the day, scored or not, and
only scored calls enter the statistics (Codex P2 on #1026). In-sample (not
evidence): one month, C-2 +3.8 points a call against the market (215 calls,
76% ahead), the champion +0.7 (980 calls); overlap-adjusted t 0.35. Nothing on
a page, in a score or in a pick changes. Research views: the live system never
reads BigQuery.

v1.11.0 (18 Nov 2026, the shadow score). WHY (owner, 18 Nov 2026, after two
weeks of market shocks: do the risk and confidence parameters or the Scoring
need adjusting; forecast "on a scientific basis with continuous learning";
then "let us start building"). On 18 Nov v_signal_edge read overall_score,
confidence and reliability as carrying no edge in any market at any horizon;
the analyst target upside and the engine's 1M forecast ROI were the two
signals ranking the next month in the right direction (both still 'thin').
v_signal_edge_daily gains one feature, shadow_v2 = 0.6 x day rank of the
target upside + 0.4 x day rank of the 1M engine ROI, ranked within the signal
day and market group among the names carrying both inputs, so it is measured
every day beside overall_score by the same method. New v_trial_shadow_v2: the
daily rank-IC difference shadow - current with its overlap-adjusted t, each
score's top-third excess return and a reading. Both sides are taken over the
SAME names (the features shadow_v2_matched / overall_score_matched keep each
score only on the names carrying both; Codex P2 on #1023: the plain
overall_score also covers names with no analyst target). The rule and the
promotion test were fixed on 18 Nov before any forward day; only signal days
from 19 Nov 2026 are evidence (a reading needs the larger of 20 days and two
horizon lengths). In-sample read on 18 Nov (US, 1M, 34 days, 23.6 names a
day): shadow IC 0.32, every day positive, top third +3.9 pp; overall_score
on the same names -0.22, top third -2.1 pp - one six-week stretch, the days
the weights were chosen on, not evidence.
Nothing on a page, in a score or in a pick changes. Research views: the live
system never reads BigQuery.

v1.10.0 (16 Nov 2026, the news layer's scoreboard). WHY (owner, 16 Nov 2026:
read all news, measure every recommendation against what happened, learn and
correct itself; design TFB_News_Scenarios_and_Continuous_Learning_Design,
phase 0). New v_news_signal_eval: the News & Macro Gate verdict against the
next 1 and 5 SPY sessions, and each name's news sentiment against its own next
5 sessions (total return), with a reading per signal: NOT MEASURABLE (one
class), BIASED (one class > 90 %), NO EDGE, THIN, or CANDIDATE (forward test).
Read on 16 Nov: gate NO EDGE (NO_NEW_ENTRY 14 days, CAUTION 3, GO none);
sentiment BIASED (98 % positive), correlation -0.10. No news signal moves a
decision until this view shows it adds something. Research view: the live
system never reads BigQuery.

v1.9.1 (15 Nov 2026, review of #991). v_hold_vs_switch scaled the 1M forecast
to one and two weeks by 0.16 and 0.27, the ratio of two averages taken over
different record sets. The performance tracker records its 1W and 2W
forecasts as the 1M price forecast x days/30 (track_performance
_derive_checkpoint_target), and v_switch_calibration measured what a gap is
worth in those units. The view now uses x 7/30 and x 14/30. Read on 15 Nov:
no verdict changes (no horizon is proven; every holding reads KEEP).

v1.9.0 (15 Nov 2026, hold or switch). WHY (owner, 15 Nov 2026: a holding
should be kept only while it is better than the best available opportunity
over the same period - 1 week, 2 weeks, 1 month or more - after the
transaction cost of both trades, "accurate and intelligent"). Two research
views. v_switch_calibration: per market group and horizon, what one point of
forecast gap has been worth in outcome points on the matured records (pooled
within-day slope), the spread of outcomes across names, and the fixed
v_signal_edge verdict on the daily forecast/outcome correlation; k_used is 0
unless the verdict is 'proven'. v_hold_vs_switch: each holding against the
best INVESTABLE candidate of its market per horizon - forecast gap, what such
a gap has been worth, the cost of both trades (0.10 commission + 0.15 spread
per side; the commission measured on the owner's own fills), the net, the
chance the switch ends ahead, and a verdict that reads SWITCH CANDIDATE only
when the signal is proven, the net is positive and the chance is 60% or more.
On 15 Nov no horizon is proven in any market (US: 1W and 2W 'no edge', 1M
and 3M 'thin'), so every holding reads KEEP with indicative figures.
Research views: the live system never reads BigQuery; never an order.
v1.8.0 (14 Nov 2026, the first controlled trial). WHY (owner, 14 Nov 2026:
"make full review ... which area still least improved ... let's work to
improve it"; the full review of that day found the project's HIGH
confidence, reliability 80+ and Tadawul buy calls losing to their market).
New v_trial_c1: challenger C-1, its rule fixed on 14 Nov before any forward
data - keep a buy call unless its confidence is HIGH or its reliability is
80+, or it is a Tadawul call whose own 1-month return did not beat TASI's -
against the champion (every buy call), per horizon, with the calls left out,
the mean daily difference and its t, and a reading. Only calls recorded from
15 Nov 2026 count as evidence (period 'forward'); the earlier calls are shown
as in-sample, which is why the rule was chosen. Promotion rule fixed now: 20
call days, 40 matured C-1 calls, t >= 2; the owner decides even then.
Research view: the live system never reads BigQuery; no decision, gate,
count or broker action depends on it.
v1.7.0 (8 Nov 2026, total return, benchmarks and regimes). WHY (owner, 8
Nov 2026, after the week of 2-6 Nov: "how we can avoid that in the future";
"let's do the requirement and implement it"): three lessons from that week
belong in the learning loop. (1) Supernus went ex an $8.13 special dividend
on 3 Nov (22 % of the price) the day after the owner bought it; the engine
scored raw closes, so it would have learned a -22 % loss that was mostly a
dividend, and the stale 41.92 pre-merger SUPN quote recorded on 3 Nov would
have scored -37 %. v_outcome_engine 1.6.0: every return is a total return
(adj_close restated in entry-day terms, raw close when adj is missing),
engine_roi_raw_pp / dividend_adj_pp disclose the difference, a record's
bars come from its alias (INDV.US -> SUPN.US) and an entry price more than
35 % from the base bar's close is entry_price_mismatch, never scored (226
of 25,715 records on 8 Nov: splits, stale quotes, another security's
price). (2) The 5 Nov -4.4 % day took three stops; an absolute win rate
reads that as five bad picks. New v_outcome_excess: each engine-scored
forecast beside its market benchmark (SPY / TASI / HSI / FTSE / Euro Stoxx /
Nikkei / ACWI by market) with an excess return and verdict at the target
and on the ladder. (3) Nothing said what kind of day a seat was taken on.
New v_market_regime (SPY changes, 50-day and 250-day distance, 20-day
volatility, VIX, one label crash_day / drawdown / stress / weak / calm),
v_seat_regime (every board seat tagged with the regime at the last US close
before it) and v_regime_outcomes (seat outcomes per regime and currency
group with sample sizes). Research views: the live system never reads
BigQuery; no decision, gate, count or broker action depends on them.
v1.6.0 (8 Nov 2026, the signal edge). WHY (owner, 8 Nov 2026: "make full
review for the Project and need to improve the outcome and analysis"): the
October review and the 8 Nov archive study (8,230 symbol-days, 28 Jun - 8
Nov) found that the engine's ROI forecast does not rank the next weeks
(its top fifth trails the middle), that forecast reliability and confidence
carry no edge, and that overall_score is the one signal with a stable
positive rank correlation with the next week (US names). Those were one-off
queries; owner rules, the ranking challenger and the fundable-currency choice
need the same test kept current. New: v_signal_edge_daily (per signal day,
market group ALL / US / Tadawul / Other markets, feature and horizon: the
Spearman rank IC between each live signal - engine ROI forecasts 1W / 2W / 1M
/ 3M, reliability, data quality, confidence, recommendation, investability,
stance, overall / risk score, target upside - and the realized 1W / 2W / 1M /
3M return, from the day's first recording time and with the scoring signals
taken AS OF the forecast, plus the top / bottom-third excess return) and
v_signal_edge (days, mean IC, the overlap-adjusted t, first- and second-half
IC, share of positive days and a fixed verdict: thin / edge / inverse / no
edge / unstable). Research views: the live system never reads BigQuery; no
decision, gate, count or broker action depends on them.
v1.5.0 (2 Nov 2026, the learning loop from the archive). WHY (owner, 2 Nov
2026: "learning is slow ... improve today, results tomorrow"; "layers for
recommendations so the system still issues them when one is available"):
the tracker closes a forecast only when an audit holds a live quote of
exactly the target session, so 5,759 overdue records waited on 1 Nov while
the bar archive already held those sessions' closes. New: v_outcome_engine
(every Performance_Log record scored from the archived daily close of the
first session on/after its target - engine_state, engine ROI and verdict,
best / worst excursion, touched target, a 1W / 2W / 1M / 3M ladder, the
first engine-scored record per key as the cohort, and the sheet's own
outcome beside it with agree / disagree), v_outcome_calibration (engine win
rate, realized ROI, ROI capture, excursions and the sheet's rate by
confidence, reliability tier, data-quality tier, sector, market, horizon,
origin, risk, recommendation and week, with a calibration flag) and
v_board_archive (recommendation layer 2: the Top-10 panel's default gates
re-run over the archived universe, research only, executable = FALSE).
Changed: v_outcome_coverage adds the engine's scored / wins / rate and
backlog states per horizon (file renumbered 69 -> 73, after the engine it
reads). Research views: the live system never reads BigQuery; no decision,
gate, count or broker action depends on them.
v1.4.1 (1 Nov 2026, review follow-up on #886): v_outcome_coverage counts
scored calls and wins over the sheet's outcome cohort only (in_outcome_cohort:
the first valid matured record per stable key, as track_performance's
_summary_outcome_cohort counts them) and publishes matured_cohort and
matured_excluded beside the raw matured count, so a key archived twice can
never count twice in the win rate; v_portfolio_insight publishes
weight_sar_pct only when every holding has a riyal value (NULL for all rows
otherwise, with holdings_without_value saying how many), so a holding with no
rate can no longer leave the others sharing 100 % of a partial book. No other
object changes.
v1.4.0 (1 Nov 2026, full review: data accuracy and honest presentation on the
Looker pages). New: v_fx_sar (currency -> riyal from the Commodities_FX page)
and v_outcome_coverage (how much of the Performance_Log has matured, per
horizon, so a win rate always sits next to its denominator). Changed:
v_symbol_rating adds rating_gate / tfb_rating_display (the engine's verdict
beside every rating: blocked, do not invest, watch only, below the floors,
none - a Positive rating never overrides it) and the analyst / news sources;
v_top10_insight adds seat_kind and allocation (a row without a ticket reads
'none - research board', never an order); v_portfolio_insight gives riyal
value, cost, P&L and weight for every holding (the decision page's figures
first, else the sheet's values times v_fx_sar) with value_source. WHY (owner
request 1 Nov 2026): "avoid any data presentation interpretation ...
continuous presenting recommendation, avoid misleading".
v1.3.1 (1 Nov 2026, the one-symbol page): v_symbol_candles also gives
last_close (the symbol's newest close) and open / high / low /
close_vs_last_pct, every candle in percent points against that close. The
Looker candlestick chart always draws its axis from zero, so candles in
prices sit squeezed in a thin band at the top; against the newest close
they straddle zero and fill the chart. No other object changes.
v1.3.0 (31 Oct 2026, owner request: candles, news and an IBKR-like rating
in My Portfolio and on the one-symbol page): the three tables of
scripts/archive_symbol_deep.py (symbol_bars_daily, symbol_analyst_daily,
symbol_news) are source tables, for v_symbol_candles, v_symbol_analyst,
v_symbol_news, v_symbol_rating (the TFB rating) and the symbol-picker views
v_dive_signals / v_dive_board / v_dive_events; v_top10_insight and
v_portfolio_insight (now files 67 / 68, after the rating) carry the rating
and an 'analyst consensus below Hold' caution, and the portfolio's
bearish-call flag reads the market pages' STRONG_SELL spelling too.
v1.2.0 (31 Oct 2026, Looker pages 3-6): the seven tabs archive_to_bigquery
v1.1.0 adds (four market pages, three news gate tabs) are source tables, for
v_universe / v_universe_latest / f_universe_return (World Top-25 ROI),
v_news_items / v_econ_events / v_news_gate / v_calendar_events, the
v_top10_insight and v_portfolio_insight evidence views and f_symbol_pick
(the one-symbol page). Two helpers, f_col and f_at, read a wide tab by
position after one header lookup per snapshot; header_names_used() reports
the headers a view looks up either way (f_cell or f_col). WHY (owner request
31 Oct 2026): "the top companies that have best ROI world wide ... the page
of my portfolio and the page of top 10 ... insights ... that will make the
decision more reliable ... deep analysis for one selected symbol".
v1.1.0 (29 Oct 2026, global markets page): table functions (CREATE OR REPLACE
TABLE FUNCTION - the Looker date range reaches them through a custom query)
and market_series_daily (scripts/archive_market_series.py) as a source
table, for v_market_daily, f_market_window and f_market_summary. Scalar
functions still come before every view and table function.
WHY (owner request 29 Oct 2026, "can we also build Google Looker Studio"):
the nightly archive (scripts/archive_to_bigquery.py, C8 Phase 1) keeps each
learning tab as raw rows - cells[] plus record_json - one partition per day.
Looker Studio needs typed columns, one row per record and stated units. The
SQL in sql/bigquery/ turns the raw rows into those columns (three helper
functions, views, table functions); this script is how that SQL reaches BigQuery and
how anyone can prove the live objects are the reviewed ones.

WHAT:
  --dry-run (default)  checks every file (one CREATE OR REPLACE VIEW, FUNCTION
                       or TABLE FUNCTION, the {{DS}} placeholder, no data-
                       changing statement, scalar functions before views,
                       every referenced object defined earlier or a source
                       table) and prints
                       the plan with each object's body hash. When the
                       service-account key is configured it also asks
                       BigQuery to dry-run each statement (a broken key
                       exits 2); without one the checks stay offline.
                       Nothing is created.
  --write              creates or replaces every object in file order.
  --verify             reads the live definitions (INFORMATION_SCHEMA VIEWS
                       and ROUTINES, table functions included) and compares
                       their SHA-256 with the files;
                       exit 1 on any missing or different object.
Views and functions only: no table is created, changed or deleted, nothing
is written to the workbook, and the live system never reads BigQuery.

ENV: TFB_BQ_PROJECT (default project-2e3530e6-2311-4aa3-b36), TFB_BQ_DATASET
(default tfb_archive), TFB_BQ_LOCATION (default US), GOOGLE_SHEETS_CREDENTIALS
(the archive's service account: BigQuery Data Editor + Job User).
Exit: 0 done / everything matches, 1 a check, statement or comparison failed,
2 configuration missing (credentials for --write / --verify).

Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import os
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

__version__ = "1.49.0"

PLACEHOLDER = "{{DS}}"
DEFAULT_PROJECT = "project-2e3530e6-2311-4aa3-b36"
DEFAULT_DATASET = "tfb_archive"
DEFAULT_LOCATION = "US"
SQL_DIR = Path(__file__).resolve().parent.parent / "sql" / "bigquery"
BQ_API = "https://bigquery.googleapis.com/bigquery/v2"
# the tables scripts/archive_to_bigquery.py v1.2.0 creates (TABS -> table_name)
ARCHIVE_TABLES = frozenset({
    "top_10_investments", "selection_log", "shadow_rank_log", "board_scorecard",
    "calendar_events", "signal_history", "performance_log", "my_portfolio",
    "portfolio_decision", "run_log",
    # v1.2.0: the market pages and the news gate tabs (archive v1.1.0)
    "market_leaders", "global_markets", "mutual_funds", "commodities_fx",
    "news_items", "news_gate", "econ_events",
    # v1.32.0: the language model's reading of the gate's headlines (archive v1.2.0)
    "news_llm",
})
# the table scripts/archive_market_series.py v1.0.0 loads (global markets page)
MARKET_TABLES = frozenset({"market_series_daily"})
# the tables scripts/archive_symbol_deep.py v1.0.0 loads (v1.3.0)
DEEP_TABLES = frozenset({"symbol_bars_daily", "symbol_analyst_daily", "symbol_news"})
# the table scripts/archive_news_themes.py merges (v1.14.0, the news loop; its 1.1.0 sources since v1.20.0)
NEWS_TABLES = frozenset({"news_theme_daily", "news_entity_daily"})   # v1.20.0: the places and the people apart
# the change log scripts/archive_econ_calendar.py v1.0.0 appends, and the scenarios it logs before their events
# from v1.1.0 (v1.21.0, the event scenarios)
ECON_TABLES = frozenset({"econ_calendar", "event_scenario_log"})
# the table scripts/archive_options_reading.py v1.0.0 loads (v1.23.0, the price drivers)
OPTIONS_TABLES = frozenset({"options_daily"})
# the tables scripts/news_now.py v1.0.0 creates and loads (v1.27.0, the hourly news reading)
NOW_TABLES = frozenset({"symbol_news_intraday", "news_now_log"})
# the snapshot tables scripts/bq_snapshots.py v1.0.0 writes (v1.29.0)
SNAP_TABLES = frozenset({"snap_universe_latest", "snap_news_understanding", "snap_news_trend_learning"})
SOURCE_TABLES = (ARCHIVE_TABLES | MARKET_TABLES | DEEP_TABLES | NEWS_TABLES | ECON_TABLES
                 | OPTIONS_TABLES | NOW_TABLES | SNAP_TABLES)
_CREATE = re.compile(
    r"CREATE OR REPLACE (VIEW|TABLE FUNCTION|FUNCTION) `\{\{DS\}\}\.([a-z][a-z0-9_]*)`")
_REF = re.compile(r"`\{\{DS\}\}\.([a-z][a-z0-9_]*)`")
_FORBIDDEN = re.compile(
    r"\b(INSERT\s+INTO|UPDATE\s+`|DELETE\s+FROM|MERGE\s+`|TRUNCATE\s+TABLE|"
    r"DROP\s+(?:TABLE|VIEW|SCHEMA|FUNCTION)|ALTER\s+(?:TABLE|VIEW|SCHEMA)|"
    r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:TABLE(?!\s+FUNCTION)|SCHEMA|MATERIALIZED)|GRANT|REVOKE|"
    r"EXPORT\s+DATA|LOAD\s+DATA|CALL)\b", re.IGNORECASE)


class SqlObject:
    __slots__ = ("path", "kind", "name", "template")

    def __init__(self, path: Path, kind: str, name: str, template: str):
        self.path, self.kind, self.name, self.template = path, kind, name, template

    def render(self, project: str, dataset: str) -> str:
        return render(self.template, project, dataset)

    def body(self, project: str, dataset: str) -> str:
        return object_body(self.render(project, dataset), self.kind)


def _out(msg: str) -> None:
    sys.stderr.write(f"[bq_views v{__version__}] {msg}\n")


def _env(name: str, default: str = "") -> str:
    return (os.getenv(name) or default).strip()


def _has_credentials() -> bool:
    """The archive's service-account key is configured (raw JSON or base64)."""
    return bool(_env("GOOGLE_SHEETS_CREDENTIALS") or _env("GOOGLE_CREDENTIALS"))


def _code(sql: str) -> str:
    """The SQL without its comment lines (checks must not read the prose)."""
    return "\n".join(ln for ln in sql.splitlines() if not ln.lstrip().startswith("--"))


def render(template: str, project: str, dataset: str) -> str:
    if not re.fullmatch(r"[a-z][a-z0-9\-]{4,61}[a-z0-9]", project or ""):
        raise ValueError(f"bad project id {project!r}")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,1023}", dataset or ""):
        raise ValueError(f"bad dataset id {dataset!r}")
    return template.replace(PLACEHOLDER, f"{project}.{dataset}")


def object_body(rendered: str, kind: str) -> str:
    """The text BigQuery keeps as the definition: for a view or a table
    function the query after the line 'AS' (INFORMATION_SCHEMA.VIEWS
    .view_definition / ROUTINES.routine_definition), for a scalar SQL
    function the expression inside 'AS ( ... )' before OPTIONS, stripped
    (INFORMATION_SCHEMA.ROUTINES.routine_definition)."""
    if kind in ("VIEW", "TABLE FUNCTION"):
        if "\nAS\n" not in rendered:
            raise ValueError(f"{kind.lower()} without an 'AS' line")
        body = rendered.split("\nAS\n", 1)[1].rstrip()
        return body[:-1] if body.endswith(";") else body
    start = rendered.index("\nAS (") + len("\nAS (")
    end = rendered.rindex(")\nOPTIONS")
    return rendered[start:end].strip()


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def file_order(path: Path) -> Tuple[int, str]:
    """1.18.0: the files are applied in the order of their number (99 before
    100), then by name; a name without a leading number sorts last (and fails
    check_objects)."""
    m = re.match(r"(\d+)_", path.name)
    return (int(m.group(1)) if m else 10 ** 9, path.name)


def load_objects(sql_dir: Path = SQL_DIR) -> List[SqlObject]:
    objs: List[SqlObject] = []
    for path in sorted(sql_dir.glob("*.sql"), key=file_order):
        text = path.read_text(encoding="utf-8")
        found = _CREATE.findall(_code(text))
        if len(found) != 1:
            raise ValueError(f"{path.name}: expected exactly one CREATE OR REPLACE "
                             f"VIEW|FUNCTION|TABLE FUNCTION, found {len(found)}")
        kind, name = found[0]
        objs.append(SqlObject(path, kind, name, text))
    return objs


# v1.34.0: the shadow challenger's views may look forward only for the result, and only from its label CTE.
CHALLENGER_PREFIX = "v_challenger_"
# the columns that carry the result (from the label CTE on): never an input, a rank or a score
LABEL_TOKENS = re.compile(r"\b(entry_date|entry_p|exit_date|exit_p|fwd_pp|bench_pp|excess_pp|excess_w_pp|label_pr)\b")


def cte_bodies(code: str) -> Dict[str, str]:
    """PURE: {cte name: its body} for the CTEs of a view whose CTE names start a line ('name AS ('), and '' for
    the final SELECT after the last one (comments already removed)."""
    out: Dict[str, str] = {}
    end = 0
    for m in re.finditer(r"(?m)^(?:WITH )?([a-z][a-z0-9_]*) AS \(\s*$", code):
        if m.start() < end:
            continue
        depth, i = 1, m.end()
        while i < len(code) and depth:
            depth += {"(": 1, ")": -1}.get(code[i], 0)
            i += 1
        out[m.group(1)] = code[m.end():i - 1]
        end = i
    out[""] = code[end:]
    return out


def lookahead_problems(objs: Sequence[SqlObject]) -> List[str]:
    """PURE, v1.34.0: the shadow challenger views (v_challenger_*) must not look ahead. Rules: no FOLLOWING frame
    and no clock (CURRENT_...) in any of them; LEAD only in v_challenger_v0_ranks' label CTE 'lab', which must buy
    at the NEXT close (LEAD(p, 1)); no result column in the inputs view, nor in the CTEs that rank (f, cal, form,
    ranked), nor in a dev_* or score_eq expression; and the walk-forward weights train only on dates whose LAST
    result closed before the date they are used on (i.exit_max < f.d)."""
    problems: List[str] = []
    for o in objs:
        if not o.name.startswith(CHALLENGER_PREFIX):
            continue
        code, label = _code(o.template), o.path.name
        if "FOLLOWING" in code or "CURRENT_" in code:
            problems.append(f"{label}: a forward window frame or a clock in a challenger view")
        ctes = cte_bodies(code)
        leads = [n for n, b in ctes.items() if "LEAD(" in b]
        if o.name == "v_challenger_v0_ranks":
            if leads != ["lab"]:
                problems.append(f"{label}: LEAD outside the label CTE 'lab': {leads}")
            if "LEAD(p, 1) OVER w AS entry_p" not in ctes.get("lab", "") or "LEAD(date, 1) OVER w AS entry_date" not in ctes.get("lab", ""):
                problems.append(f"{label}: the result must be bought at the next close (LEAD(p, 1))")
            for n in ("f", "cal", "form", "ranked"):
                if LABEL_TOKENS.search(ctes.get(n, "")):
                    problems.append(f"{label}: a result column in the ranking CTE '{n}'")
            exprs = re.findall(r"CASE\s+WHEN.*?END AS dev_[a-z0-9]+", ctes.get("devs", ""), re.S)
            exprs += re.findall(r"50 \+ 100 \*[^\n]*AS score_eq", ctes.get("ex", ""))
            if len(exprs) != 5 or any(LABEL_TOKENS.search(e) for e in exprs):
                problems.append(f"{label}: a dev_* or score_eq expression reads a result (or is missing)")
        elif leads:
            problems.append(f"{label}: LEAD in a challenger view other than the label CTE of v_challenger_v0_ranks")
        if o.name == "v_challenger_v0_features" and LABEL_TOKENS.search(code):
            problems.append(f"{label}: a result column in the inputs view")
        if o.name == "v_challenger_v0_walkforward":
            if "LEFT JOIN ic AS i ON i.market = f.market AND i.exit_max < f.d" not in ctes.get("learned", "") \
                    or "MAX(exit_date) AS exit_max" not in ctes.get("ic", ""):
                problems.append(f"{label}: the weights must train only on dates whose last result closed before "
                                "the date (i.exit_max < f.d)")
    return problems


def check_objects(objs: Sequence[SqlObject]) -> List[str]:
    """Static checks; [] when every file is safe to apply in this order."""
    problems: List[str] = []
    defined: Dict[str, str] = {}
    seen_view = False
    for o in objs:
        code = _code(o.template)
        label = o.path.name
        if not re.fullmatch(r"\d{2,3}_[a-z0-9_]+\.sql", label):
            problems.append(f"{label}: file name must be NN_<object>.sql or NNN_<object>.sql")
        elif label.split("_", 1)[1][:-4] != o.name:
            problems.append(f"{label}: defines {o.name}, file name says {label.split('_', 1)[1][:-4]}")
        if PLACEHOLDER not in code:
            problems.append(f"{label}: no {PLACEHOLDER} placeholder")
        if re.search(r"project-[0-9a-f]{8}-|tfb_archive\.", code):
            problems.append(f"{label}: hard-coded project or dataset (use {PLACEHOLDER})")
        bad = _FORBIDDEN.search(code)
        if bad:
            problems.append(f"{label}: forbidden statement {bad.group(1)!r}")
        if code.count(";") != 1 or not code.rstrip().endswith(";"):
            problems.append(f"{label}: exactly one statement ending in ';'")
        if o.kind == "FUNCTION" and seen_view:
            problems.append(f"{label}: functions must come before every view and table function")
        if o.kind in ("VIEW", "TABLE FUNCTION"):
            seen_view = True
            if "\nAS\n" not in o.template:
                problems.append(f"{label}: the {o.kind.lower()} body must follow a line 'AS'")
        else:
            if "\nAS (" not in o.template or ")\nOPTIONS" not in o.template:
                problems.append(f"{label}: function layout must be 'AS (' ... ')' then 'OPTIONS'")
        if o.name in defined:
            problems.append(f"{label}: {o.name} already defined in {defined[o.name]}")
        for ref in _REF.findall(code):
            if ref == o.name:
                continue
            if ref not in SOURCE_TABLES and ref not in defined:
                problems.append(f"{label}: references {ref} before it is defined")
        defined[o.name] = label
    problems.extend(lookahead_problems(objs))        # v1.34.0
    return problems


def header_names_used(template: str) -> List[str]:
    """Every header literal a view looks up - with f_cell, or once per
    snapshot with f_col (v1.2.0) - for the header tests."""
    return (re.findall(r"\.f_cell`\(h, (?:s\.cells|c), '([^']+)'\)", template)
            + re.findall(r"\.f_col`\(h, '([^']+)'\)", template))


# --------------------------------------------------------------------- BigQuery
def _archive_module():  # pragma: no cover - thin loader
    path = Path(__file__).resolve().parent / "archive_to_bigquery.py"
    spec = importlib.util.spec_from_file_location("_tfb_archive_to_bigquery", path)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def make_session():  # pragma: no cover - needs google-auth and a real key
    return _archive_module().make_session()


def _err(resp: Any) -> str:
    try:
        body = resp.json()
        msg = ((body or {}).get("error") or {}).get("message") or ""
    except Exception:
        msg = ""
    return f"HTTP {getattr(resp, 'status_code', '?')}" + (f": {msg[:300]}" if msg else "")


def run_query(session: Any, project: str, location: str, sql: str,
              dry_run: bool = False) -> Dict[str, Any]:
    payload = {"query": sql, "useLegacySql": False, "location": location,
               "dryRun": bool(dry_run), "timeoutMs": 60000,
               "labels": {"tfb": "looker-views"}}
    resp = session.post(f"{BQ_API}/projects/{project}/queries", json=payload, timeout=120)
    if resp.status_code != 200:
        raise RuntimeError(_err(resp))
    body = resp.json() or {}
    errs = body.get("errors") or []
    if errs:
        raise RuntimeError(str(errs[0].get("message") or errs[0])[:300])
    return body


def live_definitions(session: Any, project: str, dataset: str,
                     location: str) -> Dict[str, str]:
    """{object name: sha256 of its live definition} for views and routines."""
    sql = (f"SELECT table_name AS name, TO_HEX(SHA256(view_definition)) AS sha "
           f"FROM `{project}.{dataset}.INFORMATION_SCHEMA.VIEWS` "
           f"UNION ALL SELECT routine_name, TO_HEX(SHA256(routine_definition)) "
           f"FROM `{project}.{dataset}.INFORMATION_SCHEMA.ROUTINES`")
    body = run_query(session, project, location, sql)
    out: Dict[str, str] = {}
    for row in body.get("rows") or []:
        f = row.get("f") or []
        if len(f) >= 2:
            out[str(f[0].get("v"))] = str(f[1].get("v"))
    return out


def compare(objs: Sequence[SqlObject], project: str, dataset: str,
            live: Dict[str, str]) -> List[Tuple[str, str]]:
    """[(name, 'match' | 'missing' | 'different')] for every file."""
    rows = []
    for o in objs:
        want = sha256(o.body(project, dataset))
        got = live.get(o.name)
        rows.append((o.name, "match" if got == want else ("missing" if got is None else "different")))
    return rows


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         sql_dir: Optional[Path] = None) -> int:
    ap = argparse.ArgumentParser(description="TFB BigQuery Looker views")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="check and print the plan (default)")
    mode.add_argument("--write", action="store_true", help="create or replace every object")
    mode.add_argument("--verify", action="store_true", help="compare live definitions with the files")
    args = ap.parse_args(list(argv) if argv is not None else None)

    project = _env("TFB_BQ_PROJECT", DEFAULT_PROJECT)
    dataset = _env("TFB_BQ_DATASET", DEFAULT_DATASET)
    location = _env("TFB_BQ_LOCATION", DEFAULT_LOCATION)
    try:
        objs = load_objects(sql_dir or SQL_DIR)
        problems = check_objects(objs)
        for o in objs:
            o.render(project, dataset)
    except (OSError, ValueError) as exc:
        _out(f"FAIL {exc}")
        return 1
    if problems:
        for p in problems:
            _out(f"FAIL {p}")
        return 1
    for o in objs:
        _out(f"plan {o.kind.lower():14s} {o.name:22s} sha {sha256(o.body(project, dataset))[:12]}")

    if args.write or args.verify:
        if session is None:
            try:
                session = make_session()
            except Exception as exc:  # noqa: BLE001
                _out(f"CONFIG {exc}")
                return 2
        if args.write:
            for o in objs:
                try:
                    run_query(session, project, location, o.render(project, dataset))
                except Exception as exc:  # noqa: BLE001
                    _out(f"FAIL {o.name}: {exc}")
                    return 1
                _out(f"applied {o.name}")
        try:
            live = live_definitions(session, project, dataset, location)
        except Exception as exc:  # noqa: BLE001
            _out(f"FAIL reading live definitions: {exc}")
            return 1
        rows = compare(objs, project, dataset, live)
        for name, state in rows:
            _out(f"verify {name:22s} {state}")
        bad = [r for r in rows if r[1] != "match"]
        print(f"[bq_views v{__version__}] {len(rows) - len(bad)}/{len(rows)} objects match "
              f"{project}.{dataset}" + ("" if not bad else f"; mismatch: {', '.join(n for n, _ in bad)}"))
        return 1 if bad else 0

    if session is None and _has_credentials():
        try:
            session = make_session()
        except Exception as exc:  # noqa: BLE001
            _out(f"CONFIG {exc}")
            return 2
    if session is not None:
        for o in objs:
            try:
                run_query(session, project, location, o.render(project, dataset), dry_run=True)
            except Exception as exc:  # noqa: BLE001
                _out(f"FAIL dry-run {o.name}: {exc}")
                return 1
    checked = "static checks and BigQuery dry-run" if session is not None else "static checks only (no credentials)"
    print(f"[bq_views v{__version__}] dry run: {len(objs)} objects, {checked}, for "
          f"{project}.{dataset}; nothing created")
    return 0


if __name__ == "__main__":
    sys.exit(main())
