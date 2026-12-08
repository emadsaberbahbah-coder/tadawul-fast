-- v_state_rank_trial: does the analyst upside WITHOUT the plan's screen beat
-- the plan's own ranking, and in which state of the US market. WHY (the study
-- of 6 Dec 2026, the test of its trial list: "its top names beat the plan's
-- picks over 5 and 10 sessions in the next recovery from a shock"): the idea
-- rests on one rebound (20 to 27 Nov 2026). The test was fixed on 6 Dec
-- before any forward day, and this view is its count on the names the
-- engine tracks. Signal days up to 6 Dec 2026 are in-sample; only days from
-- 7 Dec 2026 are evidence. (The Rebound Watch, arm E of the paper book, is
-- the same idea on the fallen names of the whole Global page, with its own
-- frozen list and its own record.)
-- RULE: per signal day of v_state_names, the mean realized change of the top
-- 5 names of each list (upside_rank, screened_rank, score_rank; a list counts
-- on a day when at least 2 of its names, and at least 4 in 5 of the names it
-- holds that day, carry a result - views 1.43.0, fixed on 7 Dec 2026 before
-- the first forward result; it was 2 or more of 5, so a day of a 5-name list
-- could count on the 2 names whose result had come in):
--   gap = the unscreened upside list - the other list, in percent points, for
--   the 1W and the 2W result, against the screened list (the plan's screen
--   and ranker in force on the signal day: an analyst upside of 15 % or more
--   to 7 Dec 2026, 30 % or more from 8 Dec - views 1.45.0, outside review of
--   8 Dec 2026, CG-8; the day corrected in 1.47.0, CG-30: the plan of 7 Dec
--   was cut under 15 %) and against the score list (the order before it).
--   The 30 % screen holds few names (read 8 Dec 2026: 1 on 8 Dec; 5 passed
--   the 15 % screen on 7 Dec), so a forward day counts against it only when
--   2 of its names carry a result - a day of one name, or of none, is not
--   scored here (CG-31): the paper book's trial arms count every day.
-- Then per sample (in-sample / forward), state group (calm / weak / 'shock,
-- rising' / 'shock, falling'), horizon and rival list:
--   days            signal days with both lists
--   upside_pp / rival_pp / all_pp   mean of the daily means (all = every US
--                   name of the day with a result)
--   gap_pp          mean daily gap; pct_days_ahead: share of days above zero
--   t_adj           mean / sd x SQRT(days / horizon_days), as v_signal_edge
--   gap_first_half / gap_second_half   the days in two halves
--   verdict         thin (under 10 days or under two horizons of days) /
--                   ahead (t_adj >= 2, both halves above zero) / behind
--                   (t_adj <= -2, both under) / no edge (|t_adj| < 1) /
--                   unstable
-- The unscreened list earns a place only on the forward rows of a shock, and
-- only on the owner's word.
-- READ ON 6 DEC 2026 (in-sample, before the first forward day): the list is
-- BEHIND both rivals wherever it can be read - calm 1W -0.87 pp against the
-- score list over 33 days and -0.65 pp against the screened list over 30,
-- weak 1W -1.79 and -3.00 pp, a falling shock 1W -0.31 and -0.74 pp (9 and 7
-- days, thin) - and no rising-shock day has a result yet. One rebound made
-- the idea; the record so far does not support it. It stays a trial.
-- Research view: the live system never reads BigQuery; no decision, gate,
-- count or broker action depends on it. Observe only: never an order.
CREATE OR REPLACE VIEW `{{DS}}.v_state_rank_trial`
OPTIONS (description = "TFB market state v1 (6 Dec 2026): the analyst upside without the screen of the Daily Plan against the ranking of the plan - per sample (in-sample up to 6 Dec 2026 / forward from 7 Dec), state group of the US market, horizon (1W / 2W) and rival list (screened = the screen and ranker of the Daily Plan in force that day - upside 15 % to 7 Dec 2026, 30 % from 8 Dec / score = the INVESTABLE names by overall score), the mean realized change of the top 5 by analyst upside among every name with a target against the top 5 of the rival, the daily gap, its overlap-adjusted t, both halves and a fixed verdict (thin / ahead / behind / no edge / unstable). Research only.")
AS
WITH day AS (
  SELECT
    d,
    ANY_VALUE(state_group) AS state_group,
    AVG(roi_1w_pp) AS all_1w,
    AVG(roi_2w_pp) AS all_2w,
    AVG(IF(upside_rank <= 5, roi_1w_pp, NULL)) AS ups_1w,
    AVG(IF(upside_rank <= 5, roi_2w_pp, NULL)) AS ups_2w,
    COUNT(IF(upside_rank <= 5, roi_1w_pp, NULL)) AS ups_n1,
    COUNT(IF(upside_rank <= 5, roi_2w_pp, NULL)) AS ups_n2,
    AVG(IF(screened_rank <= 5, roi_1w_pp, NULL)) AS scr_1w,
    AVG(IF(screened_rank <= 5, roi_2w_pp, NULL)) AS scr_2w,
    COUNT(IF(screened_rank <= 5, roi_1w_pp, NULL)) AS scr_n1,
    COUNT(IF(screened_rank <= 5, roi_2w_pp, NULL)) AS scr_n2,
    AVG(IF(score_rank <= 5, roi_1w_pp, NULL)) AS sco_1w,
    AVG(IF(score_rank <= 5, roi_2w_pp, NULL)) AS sco_2w,
    COUNT(IF(score_rank <= 5, roi_1w_pp, NULL)) AS sco_n1,
    COUNT(IF(score_rank <= 5, roi_2w_pp, NULL)) AS sco_n2,
    COUNTIF(upside_rank <= 5) AS ups_k,
    COUNTIF(screened_rank <= 5) AS scr_k,
    COUNTIF(score_rank <= 5) AS sco_k
  FROM `{{DS}}.v_state_names`
  GROUP BY d
),
long AS (
  SELECT day.d, day.state_group, x.horizon, x.horizon_days, x.rival, x.all_pp, x.ups, x.riv, x.ups_n, x.riv_n,
    x.ups_k, x.riv_k
  FROM day,
    UNNEST([
      STRUCT('1W' AS horizon, 7 AS horizon_days, 'screened' AS rival, day.all_1w AS all_pp,
             day.ups_1w AS ups, day.scr_1w AS riv, day.ups_n1 AS ups_n, day.scr_n1 AS riv_n,
             day.ups_k AS ups_k, day.scr_k AS riv_k),
      STRUCT('2W', 14, 'screened', day.all_2w, day.ups_2w, day.scr_2w, day.ups_n2, day.scr_n2, day.ups_k, day.scr_k),
      STRUCT('1W', 7, 'score', day.all_1w, day.ups_1w, day.sco_1w, day.ups_n1, day.sco_n1, day.ups_k, day.sco_k),
      STRUCT('2W', 14, 'score', day.all_2w, day.ups_2w, day.sco_2w, day.ups_n2, day.sco_n2, day.ups_k, day.sco_k)
    ]) AS x
),
g AS (
  SELECT
    IF(d >= DATE '2026-12-07', 'forward', 'in-sample') AS sample,
    state_group, horizon, horizon_days, rival, d, all_pp, ups, riv, ups - riv AS gap,
    NTILE(2) OVER (
      PARTITION BY d >= DATE '2026-12-07', state_group, horizon, rival ORDER BY d) AS half
  FROM long
  WHERE ups_n >= 2 AND riv_n >= 2 AND ups_n * 5 >= ups_k * 4 AND riv_n * 5 >= riv_k * 4
),
s AS (
  SELECT
    sample, state_group, horizon, MIN(horizon_days) AS horizon_days, rival,
    COUNT(*) AS days,
    MIN(d) AS first_day,
    MAX(d) AS last_day,
    AVG(ups) AS ups,
    AVG(riv) AS riv,
    AVG(all_pp) AS all_pp,
    AVG(gap) AS m,
    STDDEV(gap) AS sd,
    AVG(IF(gap > 0, 1, 0)) AS ahead,
    AVG(IF(half = 1, gap, NULL)) AS m1,
    AVG(IF(half = 2, gap, NULL)) AS m2
  FROM g
  GROUP BY sample, state_group, horizon, rival
),
t AS (
  SELECT s.*, SAFE_DIVIDE(m, sd) * SQRT(days / horizon_days) AS t_adj
  FROM s
)
SELECT
  sample,
  state_group,
  CASE state_group WHEN 'calm' THEN 1 WHEN 'weak' THEN 2 WHEN 'shock, rising' THEN 3 ELSE 4 END AS state_order,
  horizon,
  rival,
  days,
  first_day,
  last_day,
  ROUND(ups, 2) AS upside_pp,
  ROUND(riv, 2) AS rival_pp,
  ROUND(all_pp, 2) AS all_pp,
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
FROM t;
