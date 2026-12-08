-- v_state_names: the US names of each signal day with the state of the US
-- market, the scores of the forecast, three ranks and what followed. WHY (the
-- study of 6 Dec 2026): in the rebound of 20 to 27 Nov the overall score
-- ranked the US names backwards (rank link -0.31, its top fifth 2.6 points
-- behind) while the risk score (+0.38) and the analyst upside (+0.27) ranked
-- them forwards - the names the score and the risk limit set aside led the
-- recovery. One rebound is not a rule. This view is the base on which the
-- question is counted per state: v_state_limits reads what each limit kept
-- and set aside, v_state_rank_trial whether the analyst upside WITHOUT the
-- plan's screen beats the plan's own ranking.
-- NOT the Rebound Watch: scripts/rebound_watch.py (arm E of the paper book,
-- since 29 Nov 2026) screens the whole Global page for fallen names and
-- freezes its own list in rebound_watch_log. This view reads only the names
-- the engine tracks and freezes nothing.
-- RULE: one row per US symbol and recording day of v_outcome_excess, taken
-- from the day's FIRST recording (as v_signal_edge_daily). The scores are
-- those of the forecast's own observation in v_signal_history: the earliest
-- signal recorded 0-60 s after the forecast, else the newest one before it,
-- at most 3 days older (the join of v_signal_edge_daily; nothing from a
-- later run is read). The state is v_market_state at the newest US close
-- BEFORE the signal day, at most 5 days old, as scripts/market_regime.py
-- refuses an older one (views 1.43.0; was 7) (each close serves the days after
-- it up to the next close). Every source view is read once.
-- THE THREE RANKS (1 = first; ties by symbol; NULL = not on that list):
--   upside_rank    by target_upside_pp, among every name with an analyst
--                  target - no investability, risk or score test
--   screened_rank  by target_upside_pp, among the names the plan's screen
--                  passes ON THAT DAY: INVESTABLE, an analyst upside at or
--                  over screen_upside_min, risk score under the state's limit
--                  (40 under rule set 'usual', else 30)
--   score_rank     by overall_score, among the INVESTABLE names - the order
--                  before the upside ranker
-- THE SCREEN BY DATE (views 1.45.0; outside review of 8 Dec 2026, CG-8: a
-- research cohort is read with the rules in force on its own day, not
-- today's). screen_upside_min, the Daily Plan's evidence-rule upside
-- (TFB_PLAN_EV_UPSIDE_MIN in .github/workflows/daily_plan.yml):
--   15  signal days up to 7 Dec 2026 (daily_plan 1.27.0 to 1.29.0)
--   30  from 8 Dec 2026 (daily_plan 1.30.0)
--   (views 1.47.0, the outside review's second round, CG-30: 1.45.0 put the
--   change on 7 Dec, the day 1.30.0 was merged at 15:38 Riyadh. The plan of
--   7 Dec had been cut at 07:29 that morning under the 15 % rule - its frozen
--   rows pass a name at an upside of +29 % - and a plan is cut once a day:
--   the first plan cut under 30 % is 8 Dec's, at 07:58. A date is still a
--   stand-in for the configuration a cut really ran with; the plan's own
--   frozen rows are the record it was checked against.)
-- The risk limits (40 / 30) and the INVESTABLE test did not change. Not
-- replayed here: the day's sector caps (1.30.0), the limits with holdings,
-- the second source and the rebound pipeline. A change of the repository
-- Variable needs a new WHEN line below: the view cannot read it.
-- WHAT FOLLOWED: roi_1w_pp / roi_2w_pp, the realized ladder of the record (the
--   close of the first archived bar 7 / 14 days after the recording against
--   the entry price; NULL until reached) and excess_1w_pp / excess_2w_pp, the
--   same less the S&P 500 fund over the same dates. A one- or two-week change
--   beyond +/-100 % is a data error and is left out (12 of 6,283 symbol-days
--   on 6 Dec 2026).
-- COLUMNS: d, symbol, state_date, state, rising, state_group, rule_set,
--   overall_score, risk_score, target_upside_pp, investability,
--   screen_upside_min, upside_rank, screened_rank, score_rank, roi_1w_pp,
--   roi_2w_pp, excess_1w_pp, excess_2w_pp, is_newest (the newest signal day).
-- Research view: the live system never reads BigQuery; no decision, gate,
-- count or broker action depends on it. Observe only: never an order.
CREATE OR REPLACE VIEW `{{DS}}.v_state_names`
OPTIONS (description = "TFB market state v1 (6 Dec 2026): per signal day and US name - the state of the US market (v_market_state, the newest close before the day), the scores of the forecast's own observation, three ranks (upside = analyst upside among every name with a target, no risk or investability test / screened = analyst upside among the names the screen of the Daily Plan in force that day passes - upside 15 % to 7 Dec 2026, 30 % from 8 Dec / score = overall score among the INVESTABLE names) and the realized 1W / 2W return and excess over the S&P 500 fund. It controls no buy. Research only.")
AS
WITH rec AS (
  SELECT
    symbol,
    recorded_date AS d,
    recorded_at AS rec_at,
    MAX(roi_1w_pp) AS r_1w,
    MAX(roi_2w_pp) AS r_2w,
    MAX(excess_1w_pp) AS x_1w,
    MAX(excess_2w_pp) AS x_2w
  FROM `{{DS}}.v_outcome_excess`
  WHERE market = 'US'
  GROUP BY symbol, recorded_date, recorded_at
  QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, recorded_date ORDER BY recorded_at) = 1
),
ms AS (
  SELECT date, state, rising, state_group, rule_set, LEAD(date) OVER (ORDER BY date) AS next_date
  FROM `{{DS}}.v_market_state`
),
st AS (
  SELECT d, ms.date AS state_date, ms.state, ms.rising, ms.state_group, ms.rule_set
  FROM ms,
    UNNEST(GENERATE_DATE_ARRAY(
      DATE_ADD(ms.date, INTERVAL 1 DAY),
      LEAST(IFNULL(ms.next_date, DATE_ADD(ms.date, INTERVAL 5 DAY)), DATE_ADD(ms.date, INTERVAL 5 DAY)))) AS d
),
sig AS (
  SELECT
    r.symbol, r.d, r.r_1w, r.r_2w, r.x_1w, r.x_2w,
    s.overall_score, s.risk_score, s.target_upside_pp, UPPER(TRIM(s.investability)) AS investability
  FROM rec AS r
  LEFT JOIN `{{DS}}.v_signal_history` AS s
    ON s.symbol = r.symbol
   AND s.recorded_at <= TIMESTAMP_ADD(r.rec_at, INTERVAL 60 SECOND)
   AND s.recorded_at >= TIMESTAMP_SUB(r.rec_at, INTERVAL 3 DAY)
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY r.symbol, r.d
    ORDER BY IF(s.recorded_at >= r.rec_at, 0, 1),
      IF(s.recorded_at >= r.rec_at, UNIX_MICROS(s.recorded_at), -UNIX_MICROS(s.recorded_at))) = 1
),
j AS (
  SELECT
    g.d, g.symbol, st.state_date, st.state, st.rising, st.state_group, st.rule_set,
    g.overall_score, g.risk_score, g.target_upside_pp,
    IF(g.investability IN ('INVESTABLE', 'WATCHLIST', 'BLOCKED'), g.investability, NULL) AS investability,
    IF(ABS(g.r_1w) <= 100, g.r_1w, NULL) AS roi_1w_pp,
    IF(ABS(g.r_2w) <= 100, g.r_2w, NULL) AS roi_2w_pp,
    IF(ABS(g.r_1w) <= 100, g.x_1w, NULL) AS excess_1w_pp,
    IF(ABS(g.r_2w) <= 100, g.x_2w, NULL) AS excess_2w_pp
  FROM sig AS g
  JOIN st ON st.d = g.d
),
c AS (
  SELECT
    j.*,
    CASE
      WHEN j.d >= DATE '2026-12-08' THEN 30
      ELSE 15
    END AS screen_upside_min
  FROM j
),
k AS (
  SELECT
    c.*,
    c.target_upside_pp IS NOT NULL AS on_upside,
    IFNULL(c.investability = 'INVESTABLE' AND c.target_upside_pp >= c.screen_upside_min
           AND c.risk_score < IF(c.rule_set = 'usual', 40, 30), FALSE) AS on_screened,
    IFNULL(c.investability = 'INVESTABLE' AND c.overall_score IS NOT NULL, FALSE) AS on_score
  FROM c
)
SELECT
  d, symbol, state_date, state, rising, state_group, rule_set,
  overall_score, risk_score, target_upside_pp, investability, screen_upside_min,
  IF(on_upside,
     ROW_NUMBER() OVER (PARTITION BY d, on_upside ORDER BY target_upside_pp DESC, symbol), NULL) AS upside_rank,
  IF(on_screened,
     ROW_NUMBER() OVER (PARTITION BY d, on_screened ORDER BY target_upside_pp DESC, symbol), NULL) AS screened_rank,
  IF(on_score,
     ROW_NUMBER() OVER (PARTITION BY d, on_score ORDER BY overall_score DESC, symbol), NULL) AS score_rank,
  roi_1w_pp, roi_2w_pp, excess_1w_pp, excess_2w_pp,
  d = MAX(d) OVER () AS is_newest
FROM k;
