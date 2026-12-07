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
--                  passes: INVESTABLE, upside 15 % or more, risk score under
--                  the state's limit (40 under rule set 'usual', else 30) -
--                  the defaults of daily_plan 1.27.0
--   score_rank     by overall_score, among the INVESTABLE names - the order
--                  before the upside ranker
-- WHAT FOLLOWED: roi_1w_pp / roi_2w_pp, the realized ladder of the record (the
--   close of the first archived bar 7 / 14 days after the recording against
--   the entry price; NULL until reached) and excess_1w_pp / excess_2w_pp, the
--   same less the S&P 500 fund over the same dates. A one- or two-week change
--   beyond +/-100 % is a data error and is left out (12 of 6,283 symbol-days
--   on 6 Dec 2026).
-- COLUMNS: d, symbol, state_date, state, rising, state_group, rule_set,
--   overall_score, risk_score, target_upside_pp, investability, upside_rank,
--   screened_rank, score_rank, roi_1w_pp, roi_2w_pp, excess_1w_pp,
--   excess_2w_pp, is_newest (the newest signal day).
-- Research view: the live system never reads BigQuery; no decision, gate,
-- count or broker action depends on it. Observe only: never an order.
CREATE OR REPLACE VIEW `{{DS}}.v_state_names`
OPTIONS (description = "TFB market state v1 (6 Dec 2026): per signal day and US name - the state of the US market (v_market_state, the newest close before the day), the scores of the forecast's own observation, three ranks (upside = analyst upside among every name with a target, no risk or investability test / screened = analyst upside among the names the screen of the Daily Plan passes / score = overall score among the INVESTABLE names) and the realized 1W / 2W return and excess over the S&P 500 fund. It controls no buy. Research only.")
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
k AS (
  SELECT
    j.*,
    j.target_upside_pp IS NOT NULL AS on_upside,
    IFNULL(j.investability = 'INVESTABLE' AND j.target_upside_pp >= 15
           AND j.risk_score < IF(j.rule_set = 'usual', 40, 30), FALSE) AS on_screened,
    IFNULL(j.investability = 'INVESTABLE' AND j.overall_score IS NOT NULL, FALSE) AS on_score
  FROM j
)
SELECT
  d, symbol, state_date, state, rising, state_group, rule_set,
  overall_score, risk_score, target_upside_pp, investability,
  IF(on_upside,
     ROW_NUMBER() OVER (PARTITION BY d, on_upside ORDER BY target_upside_pp DESC, symbol), NULL) AS upside_rank,
  IF(on_screened,
     ROW_NUMBER() OVER (PARTITION BY d, on_screened ORDER BY target_upside_pp DESC, symbol), NULL) AS screened_rank,
  IF(on_score,
     ROW_NUMBER() OVER (PARTITION BY d, on_score ORDER BY overall_score DESC, symbol), NULL) AS score_rank,
  roi_1w_pp, roi_2w_pp, excess_1w_pp, excess_2w_pp,
  d = MAX(d) OVER () AS is_newest
FROM k;
