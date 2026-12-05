-- v_cash_hurdle_eval: has a forecast under what cash pays been followed by a result under it?
-- WHY (owner, 5 Dec 2026 16:28 Riyadh: two videos, "review this session and if can take any benfit from that"; the
-- review's first addition, observe only): a holding is held against the best other stock of its market
-- (v_hold_vs_switch) and never against cash, while a US Treasury bill pays a known yield without a stock's risk.
-- Before a page holds a holding to that yield, the archive is asked whether the rule sorts anything.
-- CASH: the US 13-week Treasury bill - ^IRX in market_series_daily, Yahoo's quote of its discount rate in % - as of
--   the record's day: the last close on or before it, not more than 7 days old. Bought at discount rate d, the bill
--   returns d x 91/360 / (1 - d x 91/360) over its 91 days; cash over h days is that return x h / 91 (h = 7, 14, 30,
--   91), so over 91 days it is the bill itself and over 365 its bond-equivalent yield.
-- RECORDS: v_outcome_excess, the engine cohort, US names (the bill is a dollar rate), forecast and result present and
--   under 100 pp - the records v_switch_calibration reads; one row per horizon, day and name (the mean of a name
--   recorded twice that day). The forecast is the engine's price forecast for the horizon; the result is the
--   dividend-adjusted return the engine scores (v_outcome_engine 1.6.0).
-- SPLIT: under cash = the forecast is below cash over the same days; over = the rest.
-- PER DAY with 3 names or more in each group: the mean of (result - cash) in each, and gap = over - under.
-- READING per horizon, the fixed rule of v_signal_edge on the daily gap:
--   thin      fewer than 10 such days, or fewer than two horizon lengths of days
--   proven    t_adj >= 2 and the gap positive in both halves of the days
--   inverse   t_adj <= -2 and the gap negative in both halves
--   no edge   |t_adj| < 1
--   unstable  anything else
--   t_adj = mean gap / sd gap x SQRT(days / horizon_days): overlapping windows count once per horizon length.
--   Judged before rounding.
-- ALSO, over every record: each group's mean result less cash and how often it beat cash.
-- Research view: the live system never reads BigQuery; no page, gate or order depends on it.
CREATE OR REPLACE VIEW `{{DS}}.v_cash_hurdle_eval`
OPTIONS (description = "TFB cash hurdle evidence: per horizon (1W, 2W, 1M, 3M), the US engine records whose forecast was under what the 13-week Treasury bill pays over the same days against the rest - each group's result less cash, how often it beat cash, the daily gap with its overlap-adjusted t and a fixed reading. Research only.")
AS
WITH bill AS (
  SELECT date AS d, ARRAY_AGG(close ORDER BY captured_at DESC LIMIT 1)[OFFSET(0)] AS rate_pct
  FROM `{{DS}}.market_series_daily`
  WHERE symbol = '^IRX' AND close > 0 AND close < 25
  GROUP BY date
),
cal AS (
  SELECT d
  FROM UNNEST(GENERATE_DATE_ARRAY((SELECT MIN(d) FROM bill),
                                  DATE_ADD((SELECT MAX(d) FROM bill), INTERVAL 7 DAY))) AS d
),
asof AS (
  SELECT
    c.d,
    LAST_VALUE(b.d IGNORE NULLS) OVER w AS bill_date,
    LAST_VALUE(b.rate_pct IGNORE NULLS) OVER w AS rate_pct
  FROM cal AS c
  LEFT JOIN bill AS b ON b.d = c.d
  WINDOW w AS (ORDER BY c.d ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
),
cash AS (
  SELECT d, 100 * (rate_pct / 100 * 91 / 360) / (1 - rate_pct / 100 * 91 / 360) AS bill_91d_pp
  FROM asof
  WHERE DATE_DIFF(d, bill_date, DAY) <= 7
),
hz AS (
  SELECT '1W' AS horizon, 1 AS horizon_order, 7 AS horizon_days UNION ALL
  SELECT '2W', 2, 14 UNION ALL
  SELECT '1M', 3, 30 UNION ALL
  SELECT '3M', 4, 91
),
rec AS (
  SELECT horizon, recorded_date AS d, symbol, AVG(target_roi_pp) AS f, AVG(engine_roi_pp) AS r
  FROM `{{DS}}.v_outcome_excess`
  WHERE in_engine_cohort
    AND market = 'US'
    AND engine_roi_pp IS NOT NULL AND target_roi_pp IS NOT NULL
    AND ABS(target_roi_pp) < 100 AND ABS(engine_roi_pp) < 100
  GROUP BY horizon, d, symbol
),
x AS (
  SELECT
    rec.horizon, z.horizon_order, z.horizon_days, rec.d, rec.symbol, rec.f, rec.r,
    k.bill_91d_pp * z.horizon_days / 91 AS cash_pp,
    rec.f < k.bill_91d_pp * z.horizon_days / 91 AS under,
    rec.r - k.bill_91d_pp * z.horizon_days / 91 AS rc
  FROM rec
  JOIN hz AS z ON z.horizon = rec.horizon
  JOIN cash AS k ON k.d = rec.d
),
day AS (
  SELECT
    horizon, d,
    COUNTIF(under) AS n_under,
    COUNTIF(NOT under) AS n_over,
    AVG(IF(under, rc, NULL)) AS m_under,
    AVG(IF(NOT under, rc, NULL)) AS m_over
  FROM x
  GROUP BY horizon, d
),
q AS (
  SELECT
    day.*,
    m_over - m_under AS gap,
    NTILE(2) OVER (PARTITION BY horizon ORDER BY d) AS half
  FROM day
  WHERE n_under >= 3 AND n_over >= 3
),
s AS (
  SELECT
    horizon,
    COUNT(*) AS days,
    MIN(d) AS first_day,
    MAX(d) AS last_day,
    AVG(n_under) AS avg_under,
    AVG(n_over) AS avg_over,
    AVG(gap) AS m,
    STDDEV_SAMP(gap) AS sd,
    AVG(IF(half = 1, gap, NULL)) AS m1,
    AVG(IF(half = 2, gap, NULL)) AS m2
  FROM q
  GROUP BY horizon
),
p AS (
  SELECT
    horizon,
    ANY_VALUE(horizon_order) AS horizon_order,
    ANY_VALUE(horizon_days) AS horizon_days,
    COUNTIF(under) AS records_under,
    COUNT(DISTINCT IF(under, d, NULL)) AS days_under,
    AVG(IF(under, rc, NULL)) AS under_less_cash,
    SAFE_DIVIDE(COUNTIF(under AND rc > 0), COUNTIF(under)) * 100 AS under_beat_cash,
    COUNTIF(NOT under) AS records_over,
    AVG(IF(NOT under, rc, NULL)) AS over_less_cash,
    SAFE_DIVIDE(COUNTIF(NOT under AND rc > 0), COUNTIF(NOT under)) * 100 AS over_beat_cash,
    MIN(d) AS first_record,
    MAX(d) AS last_record
  FROM x
  GROUP BY horizon
),
t AS (
  SELECT
    p.*,
    s.days, s.first_day, s.last_day, s.avg_under, s.avg_over, s.m, s.m1, s.m2,
    SAFE_DIVIDE(s.m, s.sd) * SQRT(s.days / p.horizon_days) AS t_adj
  FROM p
  LEFT JOIN s ON s.horizon = p.horizon
)
SELECT
  horizon,
  horizon_order,
  horizon_days,
  records_under,
  days_under,
  ROUND(under_less_cash, 2) AS under_less_cash_pp,
  ROUND(under_beat_cash, 1) AS under_beat_cash_pct,
  records_over,
  ROUND(over_less_cash, 2) AS over_less_cash_pp,
  ROUND(over_beat_cash, 1) AS over_beat_cash_pct,
  first_record,
  last_record,
  IFNULL(days, 0) AS days,
  first_day,
  last_day,
  ROUND(avg_under, 1) AS avg_under,
  ROUND(avg_over, 1) AS avg_over,
  ROUND(m, 2) AS mean_gap_pp,
  ROUND(t_adj, 2) AS t_adj,
  ROUND(m1, 2) AS gap_first_half_pp,
  ROUND(m2, 2) AS gap_second_half_pp,
  CASE
    WHEN days IS NULL OR days < 10 OR days < 2 * horizon_days THEN 'thin'
    WHEN t_adj >= 2 AND m1 > 0 AND m2 > 0 THEN 'proven'
    WHEN t_adj <= -2 AND m1 < 0 AND m2 < 0 THEN 'inverse'
    WHEN ABS(t_adj) < 1 THEN 'no edge'
    ELSE 'unstable'
  END AS verdict
FROM t;
