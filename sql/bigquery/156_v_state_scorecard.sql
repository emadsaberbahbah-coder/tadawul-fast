-- v_state_scorecard: the signal scorecard of v_signal_edge, split by the
-- state of the US market on the signal day. WHY (the study of 6 Dec 2026,
-- "what to add": split the weekly signal scorecard by market state, so each
-- criterion is read for calm, weak and shock markets every Saturday): in the
-- fall of 2 to 13 Nov and the rebound of 20 to 27 Nov the same criteria
-- ranked the US names in opposite directions (the overall score against the
-- rebound, the risk score and the analyst upside with it), and one scorecard
-- over all days averages the two away. The weights of the score are not
-- changed on one fall and one rebound; this view is where the evidence for a
-- weight by state collects.
-- RULE: every US row of v_signal_edge_daily (one per signal day, feature and
-- horizon, with its rank IC and its top- and bottom-third excess) takes the
-- state of v_market_state at the newest US close BEFORE the signal day, at
-- most 5 days old, as scripts/market_regime.py refuses an older one (views
-- 1.43.0; was 7) - the state a plan run on that day read (each close serves
-- the days after it up to the next close; the source views are read once
-- each). Then, per state,
-- feature and horizon, the figures and the fixed verdict of v_signal_edge,
-- worked within the state:
--   days, first_day, last_day, avg_n
--   mean_ic, sd_ic, pct_days_positive, top_ex_pp, bottom_ex_pp, spread_pp
--   t_adj     mean_ic / sd_ic x SQRT(days / horizon_days): the days of a
--             state are not one run, so this is the careful side
--   mean_ic_first_half / mean_ic_second_half  the state's days in two halves
--   verdict   thin (under 10 days or under two horizons of days) / edge /
--             inverse / no edge / unstable - the rule of v_signal_edge
-- The US market group only: the state is the US market's.
-- READ ON 6 DEC 2026 (1W): the overall score's rank link is +0.10 in a calm
-- market (64 days), -0.09 in a weak one (31) and -0.14 in a shock (14, positive
-- on 2 days); the risk score's is -0.06, -0.06 and +0.23; the analyst
-- upside's is +0.09 in a calm market (2W +0.15, positive on 85 % of 33 days)
-- and -0.02 in a shock. No verdict is 'edge' yet.
-- Research view: the live system never reads BigQuery; no decision, gate,
-- count or broker action depends on it. Observe only: a weight changes on
-- the owner's word, after the evidence is no longer thin.
CREATE OR REPLACE VIEW `{{DS}}.v_state_scorecard`
OPTIONS (description = "TFB market state v1 (6 Dec 2026): the signal scorecard of v_signal_edge for the US names, split by the state of the US market (calm / weak / shock, v_market_state) at the newest close before the signal day - per state, feature and horizon: days, mean daily rank IC, overlap-adjusted t, both halves, share of positive days, top/bottom-third excess and the fixed verdict (thin / edge / inverse / no edge / unstable). Research only.")
AS
WITH ms AS (
  SELECT date, state, LEAD(date) OVER (ORDER BY date) AS next_date
  FROM `{{DS}}.v_market_state`
),
st AS (
  SELECT signal_day, ms.date AS state_date, ms.state
  FROM ms,
    UNNEST(GENERATE_DATE_ARRAY(
      DATE_ADD(ms.date, INTERVAL 1 DAY),
      LEAST(IFNULL(ms.next_date, DATE_ADD(ms.date, INTERVAL 5 DAY)), DATE_ADD(ms.date, INTERVAL 5 DAY)))) AS signal_day
),
d AS (
  SELECT
    st.state, e.feature, e.horizon, e.horizon_days, e.signal_day, e.n, e.ic,
    e.top_ex_pp, e.bottom_ex_pp, e.spread_pp,
    NTILE(2) OVER (PARTITION BY st.state, e.feature, e.horizon ORDER BY e.signal_day) AS half
  FROM `{{DS}}.v_signal_edge_daily` AS e
  JOIN st ON st.signal_day = e.signal_day
  WHERE e.market_group = 'US' AND e.ic IS NOT NULL
),
s AS (
  SELECT
    state,
    feature,
    horizon,
    MIN(horizon_days) AS horizon_days,
    COUNT(*) AS days,
    MIN(signal_day) AS first_day,
    MAX(signal_day) AS last_day,
    AVG(n) AS avg_n,
    AVG(ic) AS m,
    STDDEV(ic) AS sd,
    AVG(IF(half = 1, ic, NULL)) AS m1,
    AVG(IF(half = 2, ic, NULL)) AS m2,
    AVG(IF(ic > 0, 1, 0)) AS pos,
    AVG(top_ex_pp) AS top_ex,
    AVG(bottom_ex_pp) AS bottom_ex,
    AVG(spread_pp) AS spread
  FROM d
  GROUP BY state, feature, horizon
),
t AS (
  SELECT s.*, SAFE_DIVIDE(m, sd) * SQRT(days / horizon_days) AS t_adj
  FROM s
)
SELECT
  state,
  CASE state WHEN 'calm' THEN 1 WHEN 'weak' THEN 2 ELSE 3 END AS state_order,
  feature,
  horizon,
  days,
  first_day,
  last_day,
  ROUND(avg_n, 1) AS avg_n,
  ROUND(m, 4) AS mean_ic,
  ROUND(sd, 4) AS sd_ic,
  ROUND(t_adj, 2) AS t_adj,
  ROUND(m1, 4) AS mean_ic_first_half,
  ROUND(m2, 4) AS mean_ic_second_half,
  ROUND(pos * 100, 1) AS pct_days_positive,
  ROUND(top_ex, 2) AS top_ex_pp,
  ROUND(bottom_ex, 2) AS bottom_ex_pp,
  ROUND(spread, 2) AS spread_pp,
  CASE
    WHEN days < 10 OR days < 2 * horizon_days THEN 'thin'
    WHEN t_adj >= 2 AND m1 > 0 AND m2 > 0 THEN 'edge'
    WHEN t_adj <= -2 AND m1 < 0 AND m2 < 0 THEN 'inverse'
    WHEN ABS(t_adj) < 1 THEN 'no edge'
    ELSE 'unstable'
  END AS verdict
FROM t;
