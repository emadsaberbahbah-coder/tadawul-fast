-- v_target_revision: does the age and the direction of the analyst target's
-- last change say anything about the names the upside list ranks first.
-- WHY (owner, 7 Dec 2026 10:54 and 11:53 Riyadh: "let's move to the next
-- update requirements" - defect 7 of the morning's review: the upside
-- ranker of daily_plan 1.11.0 orders by the distance to the analyst target
-- and never asks how old that target is). The October review found that a
-- large gap to a lagging target often follows a fall the analysts had not
-- absorbed; the program review of 26 Sep found that the change of a target
-- carries the information, not its level. Neither was measured on the names
-- the plan ranks. The archive check of 7 Dec did not support a penalty for an
-- old target (READ ON 7 DEC below), so the live ranker stays as it is and
-- this view keeps the count, with a verdict fixed before any forward day.
-- RULE: per US name and signal day of v_state_names with an analyst upside,
-- the revision as of the day BEFORE the signal day (each day's target is the
-- day's last Signal_History record; a change is a move of more than 0.5 %
-- from the day before), so no target recorded on or after the signal day is
-- read (Codex P2 on #1204). The revision band:
--   raised, 0-14d / cut, 0-14d    the last change was 14 days ago or less
--   raised, 15d+ / cut, 15d+      the last change was longer ago
--   unchanged, first seen 0-14d / unchanged, first seen 15d+
--                                 no change since the name's first record
--                                 (Signal_History records targets from 31
--                                 Aug 2026, so an age is at most that old)
--   no earlier target             the name has no target before that day
-- Per signal day, list and horizon, the band's mean excess over the S&P 500
-- fund against the whole list's mean that day (the gap). A day counts only
-- when at least 2 of the list's names, at least 4 in 5 of them, and at least
-- 4 in 5 of the band's names carry a result for the horizon (the coverage
-- rule of v_state_rank_trial; Codex P2 on #1204):
--   list 'top 5 by upside'   upside_rank 1-5 (the plan's upside order before
--                            its screen)
--   list 'upside 15+'        every name 15 % or more under its target
-- Then per sample (in-sample up to 7 Dec 2026 / forward from 8 Dec 2026),
-- list, horizon (1W / 2W) and band: days, rows, the band's and the list's
-- mean, the mean daily gap, the share of days above zero, t_adj (mean / sd x
-- SQRT(days / horizon_days), as v_signal_edge), both halves and the verdict:
-- thin (under 10 days or under two horizons of days) / ahead (t_adj >= 2,
-- both halves above zero) / behind (t_adj <= -2, both under) / no edge
-- (|t_adj| < 1) / unstable.
-- READ ON 7 DEC 2026 (in-sample, 1W, gap to the list's mean that day, the
-- revision as of the day before; few names, overlapping weeks - direction
-- only). Top 5 by upside: a target raised in the last 14 days +7.75 pp (16
-- days, t 1.84, unstable), cut in the last 14 days +0.17 (45 days, no edge),
-- cut longer ago -1.13 (44, no edge), unchanged since the name was first seen
-- 15+ days ago +1.89 (56, t 1.21, unstable), unchanged and first seen in the
-- last 14 days -1.54 (49, t -1.19, unstable), no earlier target -2.28 (17, no
-- edge). Upside 15+: raised in the last 14 days +2.56 (61 days, t 1.99,
-- unstable). No band reads ahead or behind. An old target was not the weak
-- case; a recent raise was the strong one, on few names. No rule is drawn from
-- it: a band reaches the ranker only on the owner's word, after its forward
-- rows read 'ahead' or 'behind'.
-- Research view: the live system never reads BigQuery; no decision, gate,
-- count or broker action depends on it. Observe only: never an order.
CREATE OR REPLACE VIEW `{{DS}}.v_target_revision`
OPTIONS (description = "TFB target revision v1 (7 Dec 2026): for the US names of v_state_names with an analyst upside, the age and direction of the analyst target's last change as of the day before the signal day (more than 0.5 % day to day in Signal_History: raised / cut within 14 days or longer ago, unchanged since the name was first seen, or no earlier target) - per sample (in-sample up to 7 Dec 2026 / forward from 8 Dec), list (top 5 by upside / upside 15+), horizon (1W / 2W) and band, on the days where 4 in 5 of the list's and of the band's names carry a result: days, name-days, the band's and the list's mean excess over the S&P 500 fund, the mean daily gap, its overlap-adjusted t, both halves and a fixed verdict (thin / ahead / behind / no edge / unstable). Research only.")
AS
WITH t AS (
  SELECT
    symbol,
    signal_date AS day,
    ARRAY_AGG(target_price ORDER BY recorded_at DESC LIMIT 1)[OFFSET(0)] AS tp
  FROM `{{DS}}.v_signal_history`
  WHERE target_price > 0 AND signal_date IS NOT NULL
  GROUP BY symbol, signal_date
),
e AS (
  SELECT
    symbol, day, tp,
    LAG(tp) OVER (PARTITION BY symbol ORDER BY day) AS prev,
    LEAD(day) OVER (PARTITION BY symbol ORDER BY day) AS next_day,
    MIN(day) OVER (PARTITION BY symbol) AS first_day
  FROM t
),
a AS (
  SELECT
    symbol, day, next_day, first_day,
    LAST_VALUE(IF(prev IS NOT NULL AND ABS(tp / prev - 1) > 0.005, day, NULL) IGNORE NULLS) OVER w AS last_chg,
    LAST_VALUE(IF(prev IS NOT NULL AND ABS(tp / prev - 1) > 0.005, IF(tp > prev, 1, -1), NULL) IGNORE NULLS)
      OVER w AS last_dir
  FROM e
  WINDOW w AS (PARTITION BY symbol ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
),
r AS (
  SELECT
    n.d, n.symbol, n.upside_rank, n.target_upside_pp, n.excess_1w_pp, n.excess_2w_pp,
    CASE
      WHEN a.day IS NULL THEN 'no earlier target'
      WHEN a.last_chg IS NULL AND DATE_DIFF(n.d, a.first_day, DAY) <= 14 THEN 'unchanged, first seen 0-14d'
      WHEN a.last_chg IS NULL THEN 'unchanged, first seen 15d+'
      WHEN DATE_DIFF(n.d, a.last_chg, DAY) <= 14 AND a.last_dir > 0 THEN 'raised, 0-14d'
      WHEN DATE_DIFF(n.d, a.last_chg, DAY) <= 14 THEN 'cut, 0-14d'
      WHEN a.last_dir > 0 THEN 'raised, 15d+'
      ELSE 'cut, 15d+'
    END AS revision
  FROM `{{DS}}.v_state_names` AS n
  LEFT JOIN a
    ON a.symbol = n.symbol AND a.day < n.d AND (a.next_day IS NULL OR a.next_day >= n.d)
  WHERE n.target_upside_pp IS NOT NULL
),
long AS (
  SELECT
    r.d, r.revision, x.list, x.horizon, x.horizon_days, x.xs,
    AVG(x.xs) OVER p AS list_xs,
    COUNT(*) OVER p AS list_k,
    COUNT(x.xs) OVER p AS list_n
  FROM r,
    UNNEST([
      STRUCT('top 5 by upside' AS list, '1W' AS horizon, 7 AS horizon_days, r.upside_rank <= 5 AS member,
             r.excess_1w_pp AS xs),
      STRUCT('top 5 by upside', '2W', 14, r.upside_rank <= 5, r.excess_2w_pp),
      STRUCT('upside 15+', '1W', 7, r.target_upside_pp >= 15, r.excess_1w_pp),
      STRUCT('upside 15+', '2W', 14, r.target_upside_pp >= 15, r.excess_2w_pp)
    ]) AS x
  WHERE x.member
  WINDOW p AS (PARTITION BY r.d, x.list, x.horizon)
),
dm AS (
  SELECT
    d, revision, list, horizon, horizon_days,
    COUNT(*) AS band_k,
    COUNT(xs) AS n,
    AVG(xs) AS band_pp,
    ANY_VALUE(list_xs) AS list_pp,
    ANY_VALUE(list_k) AS list_k,
    ANY_VALUE(list_n) AS list_n
  FROM long
  GROUP BY d, revision, list, horizon, horizon_days
),
g AS (
  SELECT
    IF(d >= DATE '2026-12-08', 'forward', 'in-sample') AS sample,
    d, revision, list, horizon, horizon_days, n, band_pp, list_pp, band_pp - list_pp AS gap,
    NTILE(2) OVER (PARTITION BY d >= DATE '2026-12-08', revision, list, horizon ORDER BY d) AS half
  FROM dm
  WHERE list_n >= 2 AND list_n * 5 >= list_k * 4 AND n >= 1 AND n * 5 >= band_k * 4
),
s AS (
  SELECT
    sample, list, horizon, MIN(horizon_days) AS horizon_days, revision,
    COUNT(*) AS days,
    SUM(n) AS rows_n,
    MIN(d) AS first_day,
    MAX(d) AS last_day,
    AVG(band_pp) AS band_pp,
    AVG(list_pp) AS list_pp,
    AVG(gap) AS m,
    STDDEV(gap) AS sd,
    AVG(IF(gap > 0, 1, 0)) AS ahead,
    AVG(IF(half = 1, gap, NULL)) AS m1,
    AVG(IF(half = 2, gap, NULL)) AS m2
  FROM g
  GROUP BY sample, list, horizon, revision
),
v AS (
  SELECT s.*, SAFE_DIVIDE(m, sd) * SQRT(days / horizon_days) AS t_adj
  FROM s
)
SELECT
  sample,
  list,
  horizon,
  revision,
  CASE revision
    WHEN 'raised, 0-14d' THEN 1 WHEN 'cut, 0-14d' THEN 2 WHEN 'raised, 15d+' THEN 3 WHEN 'cut, 15d+' THEN 4
    WHEN 'unchanged, first seen 0-14d' THEN 5 WHEN 'unchanged, first seen 15d+' THEN 6 ELSE 7
  END AS revision_order,
  days,
  rows_n AS name_days,
  first_day,
  last_day,
  ROUND(band_pp, 2) AS band_pp,
  ROUND(list_pp, 2) AS list_pp,
  ROUND(m, 2) AS gap_pp,
  ROUND(ahead * 100, 1) AS pct_days_ahead,
  ROUND(t_adj, 2) AS t_adj,
  ROUND(m1, 2) AS gap_first_half,
  ROUND(m2, 2) AS gap_second_half,
  CASE
    WHEN days < 10 OR days < 2 * horizon_days THEN 'thin'
    WHEN t_adj >= 2 AND m1 > 0 AND m2 > 0 THEN 'ahead'
    WHEN t_adj <= -2 AND m1 < 0 AND m2 < 0 THEN 'behind'
    WHEN ABS(t_adj) < 1 THEN 'no edge'
    ELSE 'unstable'
  END AS verdict
FROM v;
