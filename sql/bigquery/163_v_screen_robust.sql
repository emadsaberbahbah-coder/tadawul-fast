-- v_screen_robust: the plan's screen read four ways - with every name, and
-- with each thing a lead can lean on taken out: the deal names, the names
-- of an earnings week, and its own best name.
-- WHY (owner, 9 Dec 2026 14:30 Riyadh: "please look to improve the program
-- as per the recommendations" - the three of that afternoon's reply: keep
-- deal names out of the performance figures, let the forward days decide,
-- and find out why losing names pass the screen). The replay of 9 Dec read
-- today's rules +3.7 % against -4.4 % for the S&P 500 fund from 8 Sep; with
-- one name under a tender offer left out, +1.2 %. No figure of the program
-- said so by itself. From this view on, a list reads 'works' only when it
-- is also ahead without the names below - so one windfall can no longer
-- carry a rule.
-- THE LIST: per US signal day of v_state_names, the names today's screen
-- passes - INVESTABLE, an analyst upside of 30 % or more, a risk score under
-- 40 - in the order of the upside; the first 3 are the day's list (the
-- plan's count). Two sets of days: 'any day', and 'after a calm close' (the
-- state of the US market at the last close before the day: the plan buys
-- USD names only then).
-- THE FOUR ARMS (each ranked again after its names are taken out, so the
-- next name takes the place):
--   all names          the list as it is
--   no deal names      without a name whose result window touches a deal of
--                      v_deal_names: the window ends after the session
--                      BEFORE the day of the deal (the result is priced on
--                      the first bar on or after its nominal end, so a
--                      window that ends on a weekend or a holiday just
--                      before the deal is priced on the day of the deal -
--                      Codex P2 on #1226), and the signal day is before the
--                      deal broke. This reads the deal with
--                      hindsight ON PURPOSE - it measures the list without
--                      the windfall; nobody could have left the name out
--                      before the offer.
--   no earnings week   without a name whose next earnings date, on the
--                      newest calendar snapshot BEFORE the signal day (at
--                      most 5 days older), is 0 to 7 days ahead - the plan's
--                      own earnings gate (TFB_PLAN_EARN_DAYS 7), which the
--                      replay of 9 Dec had left out. No look-ahead.
--   no top name        without the one name that added most to the 'all
--                      names' list of the same sample, horizon and set of
--                      days (the sum over days of its excess over the
--                      list's count that day). top_name and top_share_pct
--                      (its share of the list's whole sum, when that is
--                      above zero) stand on this row.
-- A DAY COUNTS for an arm when at least 4 in 5 of the names on its list
-- carry a result for the horizon - with a list of 3 or fewer, every one of
-- them (the coverage rule of v_state_rank_trial; Codex P2 on #1226): a list
-- is never read from the one name whose result happens to be in. A list of
-- 1 or 2 names is a list (the screen passed no more that day). The best
-- name is found on the counted days only.
-- Per sample (in-sample to 9 Dec 2026 / forward from 10 Dec 2026), horizon
-- (1W / 2W), set of days and arm: days, name_days, names, left_out (the
-- name-days the arm took out of the screen's names), the mean daily excess
-- of the list over the S&P 500 fund (gap_pp), delta_pp (the arm less 'all
-- names'), the share of days above zero, t_adj (mean / sd x SQRT(days /
-- horizon_days), 7 and 14 calendar days, as v_signal_edge_daily), both
-- halves and the fixed word:
--   thin      under 10 days or under two horizons of days
--   ahead     t_adj >= 2 and both halves above zero
--   behind    t_adj <= -2 and both halves under zero
--   no edge   |t_adj| < 1
--   unstable  the rest
-- THE READING. In-sample rows read 'in-sample: <word>'. A forward row reads
-- 'collecting' (thin), 'fails: behind the market', 'no edge' or 'unstable';
-- an arm that is 'ahead' reads 'works: ahead of the market'. The 'all
-- names' row is held to more: it reads 'works: ahead of the market, also
-- without deal names, earnings week and its best name' only when each of
-- the three other arms has a gap above zero and a t_adj of 1 or more;
-- otherwise 'ahead, but not proven without what was left out'.
-- READ ON 9 DEC 2026 (this view's rule, in-sample; mean daily excess of the
-- list, 2W). Any day, 61 days and 22 names: all names +2.29 pp (t_adj
-- 0.96); no deal names +1.35 (0.53, 17 name-days out); no earnings week
-- +2.23 (0.80, 23 out); no top name +1.40 (0.35) - the best name is the
-- deal name, 72 % of the list's whole sum at 2W and 95 % at 1W. After a calm
-- close, 29 days: +2.29 (0.69); +2.05; +3.11 (0.90); +1.73 on 18 days
-- (thin). Every row reads 'no edge', 'unstable' or 'thin': nothing is
-- proven with the name and nothing without it.
-- WHY LOSERS PASS, from the same record (the 2W result of the 120 screened
-- calls of 24 names that are not the deal name): 21 calls ended more than 10
-- pp behind the fund. 7 of them sat in an earnings week, which the plan's
-- gate already holds - the replay had not applied it; the other 14 fall on
-- six names with no common mark. A falling price under a high target did
-- not single them out: the screened names 15 % or more under their 60-day
-- high ran ahead of the others (+5.0 pp on 47 calls against -1.4 on 73),
-- and among all INVESTABLE US names the same split changed sign between
-- the halves of the record. No new rule is earned.
-- A change to the plan is earned only on the forward rows and only on the
-- owner's word.
-- Research view: the live system never reads BigQuery; no decision, gate,
-- count or broker action depends on it. Observe only: never an order.
CREATE OR REPLACE VIEW `{{DS}}.v_screen_robust`
OPTIONS (description = "TFB screen robustness v1 (9 Dec 2026): the first 3 names by analyst upside that today's screen passes each US signal day (INVESTABLE, upside 30 % or more, risk under 40), on any day and after a calm close, read four ways - all names, no deal names (v_deal_names, with hindsight on purpose), no earnings week (the plan's gate, from the calendar of the day before) and no top name (the name that added most) - per sample (in-sample to 9 Dec 2026 / forward from 10 Dec), horizon (1W / 2W), set of days and arm: days, name-days, the mean daily excess over the S&P 500 fund, the arm less all names, its overlap-adjusted t, both halves and a fixed reading - 'works' on all names only when the three other arms are ahead too. Research only.")
AS
WITH sn AS (
  SELECT d, symbol, state, target_upside_pp AS u, excess_1w_pp, excess_2w_pp
  FROM `{{DS}}.v_state_names`
  WHERE investability = 'INVESTABLE' AND target_upside_pp >= 30 AND risk_score < 40
),
se AS (
  SELECT s.d, s.symbol, s.state, s.u, s.excess_1w_pp, s.excess_2w_pp, c.next_earnings_date AS ned
  FROM sn s
  LEFT JOIN `{{DS}}.v_calendar_events` c
    ON c.symbol = s.symbol AND c.snapshot_date < s.d AND c.snapshot_date >= DATE_SUB(s.d, INTERVAL 5 DAY)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY s.d, s.symbol ORDER BY c.snapshot_date DESC, c.captured_at DESC) = 1
),
sd AS (
  SELECT
    e.d, e.symbol, e.state, e.u, e.excess_1w_pp, e.excess_2w_pp, e.ned,
    LOGICAL_OR(g.jump_date IS NOT NULL AND DATE_ADD(e.d, INTERVAL 7 DAY) > g.before_date) AS deal_1w,
    LOGICAL_OR(g.jump_date IS NOT NULL) AS deal_2w
  FROM se e
  LEFT JOIN `{{DS}}.v_deal_names` g
    ON g.symbol = e.symbol AND DATE_ADD(e.d, INTERVAL 14 DAY) > g.before_date
      AND e.d < IFNULL(g.break_date, DATE '9999-12-31')
  GROUP BY e.d, e.symbol, e.state, e.u, e.excess_1w_pp, e.excess_2w_pp, e.ned
),
base AS (
  SELECT
    IF(s.d >= DATE '2026-12-10', 'forward from 10 Dec 2026', 'in-sample to 9 Dec 2026') AS period,
    hz.horizon,
    hz.horizon_days,
    ds AS days_set,
    s.d,
    s.symbol,
    s.u,
    hz.xs,
    hz.deal,
    IFNULL(DATE_DIFF(s.ned, s.d, DAY) BETWEEN 0 AND 7, FALSE) AS earn_week
  FROM sd s,
    UNNEST([
      STRUCT('1W' AS horizon, 7 AS horizon_days, s.excess_1w_pp AS xs, s.deal_1w AS deal),
      ('2W', 14, s.excess_2w_pp, s.deal_2w)
    ]) AS hz,
    UNNEST(['any day', 'after a calm close']) AS ds
  WHERE ds = 'any day' OR IFNULL(s.state = 'calm', FALSE)
),
r0 AS (
  SELECT base.*,
    ROW_NUMBER() OVER (PARTITION BY period, horizon, days_set, d ORDER BY u DESC, symbol) AS rk0
  FROM base
),
r1 AS (
  SELECT r0.*,
    COUNTIF(rk0 <= 3) OVER dw AS sel0,
    COUNTIF(rk0 <= 3 AND xs IS NOT NULL) OVER dw AS res0
  FROM r0
  WINDOW dw AS (PARTITION BY period, horizon, days_set, d)
),
r1p AS (
  SELECT r1.*,
    IF(rk0 <= 3 AND xs IS NOT NULL AND res0 * 5 >= sel0 * 4, SAFE_DIVIDE(xs, res0), NULL) AS part
  FROM r1
),
r2 AS (
  SELECT r1p.*,
    SUM(part) OVER (PARTITION BY period, horizon, days_set, symbol) AS name_sum,
    SUM(part) OVER (PARTITION BY period, horizon, days_set) AS list_sum,
    COUNT(part) OVER (PARTITION BY period, horizon, days_set, symbol) AS name_n
  FROM r1p
),
r3 AS (
  SELECT r2.*,
    FIRST_VALUE(IF(name_n > 0, symbol, NULL) IGNORE NULLS)
      OVER (PARTITION BY period, horizon, days_set ORDER BY IF(name_n > 0, name_sum, NULL) DESC, symbol
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS top_name,
    MAX(IF(name_n > 0, name_sum, NULL)) OVER (PARTITION BY period, horizon, days_set) AS top_sum
  FROM r2
),
armed AS (
  SELECT r.period, r.horizon, r.horizon_days, r.days_set, r.d, r.symbol, r.u, r.xs, r.top_name, r.top_sum,
    r.list_sum, a.arm, a.arm_order, a.take
  FROM r3 r,
    UNNEST([
      STRUCT('all names' AS arm, 1 AS arm_order, TRUE AS take),
      ('no deal names', 2, NOT IFNULL(r.deal, FALSE)),
      ('no earnings week', 3, NOT r.earn_week),
      ('no top name', 4, r.top_name IS NULL OR r.symbol != r.top_name)
    ]) AS a
),
ranked AS (
  SELECT armed.*,
    IF(take, ROW_NUMBER() OVER (PARTITION BY period, horizon, days_set, arm, d, take ORDER BY u DESC, symbol),
       NULL) AS rk
  FROM armed
),
cov AS (
  SELECT ranked.*,
    COUNTIF(rk <= 3) OVER aw AS sel,
    COUNTIF(rk <= 3 AND xs IS NOT NULL) OVER aw AS res
  FROM ranked
  WINDOW aw AS (PARTITION BY period, horizon, days_set, arm, d)
),
seen AS (
  SELECT cov.*,
    IF(rk <= 3 AND xs IS NOT NULL AND res * 5 >= sel * 4,
       ROW_NUMBER() OVER (PARTITION BY period, horizon, days_set, arm, symbol,
                          (rk <= 3 AND xs IS NOT NULL AND res * 5 >= sel * 4) ORDER BY d),
       NULL) AS nth
  FROM cov
),
day AS (
  SELECT
    period, horizon, horizon_days, days_set, arm, arm_order, d,
    AVG(IF(rk <= 3, xs, NULL)) AS m,
    ANY_VALUE(res) AS k,
    ANY_VALUE(sel) AS sel,
    COUNTIF(NOT take) AS left_out,
    COUNTIF(nth = 1) AS new_names,
    ANY_VALUE(top_name) AS top_name,
    ANY_VALUE(top_sum) AS top_sum,
    ANY_VALUE(list_sum) AS list_sum
  FROM seen
  GROUP BY period, horizon, horizon_days, days_set, arm, arm_order, d
),
dh AS (
  SELECT day.*,
    NTILE(2) OVER (PARTITION BY period, horizon, days_set, arm ORDER BY d) AS half
  FROM day
  WHERE k >= 1 AND k * 5 >= sel * 4
),
agg AS (
  SELECT
    period, horizon, horizon_days, days_set, arm, arm_order,
    COUNT(*) AS days,
    SUM(k) AS name_days,
    SUM(new_names) AS names,
    SUM(left_out) AS left_out,
    MIN(d) AS first_day,
    MAX(d) AS last_day,
    AVG(m) AS m,
    STDDEV(m) AS sd,
    AVG(IF(m > 0, 1, 0)) AS ahead,
    AVG(IF(half = 1, m, NULL)) AS m1,
    AVG(IF(half = 2, m, NULL)) AS m2,
    ANY_VALUE(top_name) AS top_name,
    ANY_VALUE(top_sum) AS top_sum,
    ANY_VALUE(list_sum) AS list_sum
  FROM dh
  GROUP BY period, horizon, horizon_days, days_set, arm, arm_order
),
tv AS (
  SELECT agg.*, SAFE_DIVIDE(m, sd) * SQRT(days / horizon_days) AS t_adj
  FROM agg
),
tw AS (
  SELECT tv.*,
    CASE
      WHEN days < 10 OR days < 2 * horizon_days THEN 'thin'
      WHEN t_adj >= 2 AND m1 > 0 AND m2 > 0 THEN 'ahead'
      WHEN t_adj <= -2 AND m1 < 0 AND m2 < 0 THEN 'behind'
      WHEN ABS(t_adj) < 1 THEN 'no edge'
      ELSE 'unstable'
    END AS word,
    MAX(IF(arm = 'all names', m, NULL)) OVER (PARTITION BY period, horizon, days_set) AS m_all,
    COUNTIF(arm != 'all names' AND m > 0 AND t_adj >= 1) OVER (PARTITION BY period, horizon, days_set) AS arms_ok
  FROM tv
),
grid AS (
  SELECT period, horizon, days_set, arm, arm_order + 1 AS arm_order
  FROM UNNEST(['in-sample to 9 Dec 2026', 'forward from 10 Dec 2026']) AS period,
    UNNEST(['1W', '2W']) AS horizon,
    UNNEST(['any day', 'after a calm close']) AS days_set,
    UNNEST(['all names', 'no deal names', 'no earnings week', 'no top name']) AS arm WITH OFFSET AS arm_order
)
SELECT
  g.period,
  g.horizon,
  g.days_set,
  g.arm,
  g.arm_order,
  IFNULL(w.days, 0) AS days,
  IFNULL(w.name_days, 0) AS name_days,
  IFNULL(w.names, 0) AS names,
  IFNULL(w.left_out, 0) AS left_out,
  w.first_day,
  w.last_day,
  ROUND(w.m, 2) AS gap_pp,
  IF(g.arm = 'all names', NULL, ROUND(w.m - w.m_all, 2)) AS delta_pp,
  ROUND(100 * w.ahead, 1) AS pct_days_ahead,
  ROUND(w.t_adj, 2) AS t_adj,
  ROUND(w.m1, 2) AS gap_first_half,
  ROUND(w.m2, 2) AS gap_second_half,
  IF(g.arm = 'no top name', w.top_name, NULL) AS top_name,
  IF(g.arm = 'no top name' AND w.list_sum > 0, ROUND(100 * SAFE_DIVIDE(w.top_sum, w.list_sum), 1), NULL)
    AS top_share_pct,
  CASE
    WHEN STARTS_WITH(g.period, 'in-sample') THEN CONCAT('in-sample: ', IFNULL(w.word, 'thin'))
    WHEN w.word IS NULL OR w.word = 'thin' THEN 'collecting'
    WHEN w.word = 'behind' THEN 'fails: behind the market'
    WHEN w.word = 'ahead' AND g.arm != 'all names' THEN 'works: ahead of the market'
    WHEN w.word = 'ahead' AND w.arms_ok = 3
      THEN 'works: ahead of the market, also without deal names, earnings week and its best name'
    WHEN w.word = 'ahead' THEN 'ahead, but not proven without what was left out'
    ELSE w.word
  END AS reading
FROM grid g
LEFT JOIN tw w
  ON w.period = g.period AND w.horizon = g.horizon AND w.days_set = g.days_set AND w.arm = g.arm;
