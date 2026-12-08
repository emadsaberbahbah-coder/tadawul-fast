-- v_state_limits: what each limit of the buy rule set aside and what it
-- kept, split by the state of the US market. WHY (owner, 6 Dec 2026 15:43
-- Riyadh, in Arabic: the risk limit was raised to a level that stops the
-- losses and also stops the profits): the study of 6 Dec read each limit
-- once, by hand. This view keeps the reading current, per state, so a limit
-- is judged where it acts - the risk limit of a calm market (40 from 6 Dec)
-- apart from the limit of a weak or falling one (30).
-- RULE: the rows of v_state_names (one per US name and signal day, with the
-- state at the newest close before the day), in the bands of three limits:
--   risk score         under 30 | 30 to under 40 | 40 or more
--                      (the evidence rule passes a risk score UNDER its limit)
--   analyst upside     30 or more | 15 to under 30 | under 15 | no target
--                      (views 1.45.0, outside review of 8 Dec 2026, CG-8:
--                      the plan asks for 30 from 7 Dec 2026, 15 before; was
--                      15 or more | under 15 - the old limit's split is the
--                      sum of the first two bands)
--   investability      INVESTABLE | WATCHLIST | BLOCKED
-- and for each state (calm / weak / shock), limit and band:
--   names         symbol-days in the band (names_1w / names_2w: with a result)
--   days          signal days with a name in the band and a 1W result
--   roi_1w_pp / roi_2w_pp        mean realized change after 7 / 14 days
--   excess_1w_pp / excess_2w_pp  the same less the S&P 500 fund
--   pct_up_1w / pct_beat_1w      share that rose / that beat the fund (1W)
--   reading       'thin' under 10 days or under 100 results, else 'read'
-- The results of neighbouring days overlap (a name is counted on every day
-- it is recorded), so a mean here is a description, not a test: the test of
-- a criterion is v_state_scorecard's daily rank link.
-- READ ON 6 DEC 2026: in a calm market the names with a risk score of 30 to
-- under 40 did better than those under 30 (2W +0.40 % against -0.25 %, less
-- the fund +0.77 against -0.07 pp, 86 days) and those of 40 or more did
-- worse (-1.44 %); an analyst upside under 15 % was followed by -2.45 % in a
-- week; INVESTABLE names beat the fund by 1.04 pp a week, WATCHLIST by 0.
-- In a weak market a risk score of 40 or more lost 2.56 % in a week.
-- READ ON 8 DEC 2026 (the split at 30, every tracked US name - not only the
-- lots the full rules would fill, on which the 30 % limit of 7 Dec was read):
-- the 30 % band did not beat the 15-to-30 band over a week in a calm market
-- (excess -0.06 against +0.55 pp, 44 days) or a weak one (-1.27 against
-- +0.08); over two weeks they were level in a calm market (+0.34 / +0.35);
-- in a shock the 30 % band was ahead (1W +0.12 against -0.50, 2W +0.95
-- against -1.26, 17 days). Overlapping results, a description: the forward
-- rows of v_state_rank_trial are the test of the plan's 30 % screen.
-- Research view: the live system never reads BigQuery; no decision, gate,
-- count or broker action depends on it. Observe only: a limit changes on the
-- owner's word.
CREATE OR REPLACE VIEW `{{DS}}.v_state_limits`
OPTIONS (description = "TFB market state v1 (6 Dec 2026): per state of the US market (calm / weak / shock), limit (risk score, analyst upside, investability) and band - the US symbol-days of v_state_names in the band, their mean realized 1W / 2W change and excess over the S&P 500 fund, the share that rose and that beat the fund, and a reading (thin / read). A description of what each limit kept and set aside, not a test. Research only.")
AS
WITH b AS (
  SELECT
    d, state, roi_1w_pp, roi_2w_pp, excess_1w_pp, excess_2w_pp,
    [
      STRUCT('risk score' AS limit_name, 1 AS limit_order,
             CASE
               WHEN risk_score IS NULL THEN CAST(NULL AS STRING)
               WHEN risk_score < 30 THEN 'under 30'
               WHEN risk_score < 40 THEN '30 to under 40'
               ELSE '40 or more'
             END AS band,
             CASE WHEN risk_score < 30 THEN 1 WHEN risk_score < 40 THEN 2 ELSE 3 END AS band_order),
      STRUCT('analyst upside', 2,
             CASE
               WHEN target_upside_pp IS NULL THEN 'no target'
               WHEN target_upside_pp >= 30 THEN '30 or more'
               WHEN target_upside_pp >= 15 THEN '15 to under 30'
               ELSE 'under 15'
             END,
             CASE
               WHEN target_upside_pp IS NULL THEN 4
               WHEN target_upside_pp >= 30 THEN 1
               WHEN target_upside_pp >= 15 THEN 2
               ELSE 3
             END),
      STRUCT('investability', 3, investability,
             CASE investability WHEN 'INVESTABLE' THEN 1 WHEN 'WATCHLIST' THEN 2 ELSE 3 END)
    ] AS limits
  FROM `{{DS}}.v_state_names`
),
u AS (
  SELECT b.d, b.state, l.limit_name, l.limit_order, l.band, l.band_order,
    b.roi_1w_pp, b.roi_2w_pp, b.excess_1w_pp, b.excess_2w_pp
  FROM b, UNNEST(b.limits) AS l
  WHERE l.band IS NOT NULL
),
a AS (
  SELECT
    state, limit_name, MIN(limit_order) AS limit_order, band, MIN(band_order) AS band_order,
    COUNT(*) AS names,
    COUNT(roi_1w_pp) AS names_1w,
    COUNT(roi_2w_pp) AS names_2w,
    COUNT(DISTINCT IF(roi_1w_pp IS NOT NULL, d, NULL)) AS days,
    AVG(roi_1w_pp) AS r1, AVG(roi_2w_pp) AS r2, AVG(excess_1w_pp) AS x1, AVG(excess_2w_pp) AS x2,
    AVG(IF(roi_1w_pp IS NULL, NULL, IF(roi_1w_pp > 0, 1, 0))) AS up1,
    AVG(IF(excess_1w_pp IS NULL, NULL, IF(excess_1w_pp > 0, 1, 0))) AS beat1
  FROM u
  GROUP BY state, limit_name, band
)
SELECT
  state,
  CASE state WHEN 'calm' THEN 1 WHEN 'weak' THEN 2 ELSE 3 END AS state_order,
  limit_name, limit_order, band, band_order,
  names, names_1w, names_2w, days,
  ROUND(r1, 2) AS roi_1w_pp,
  ROUND(r2, 2) AS roi_2w_pp,
  ROUND(x1, 2) AS excess_1w_pp,
  ROUND(x2, 2) AS excess_2w_pp,
  ROUND(up1 * 100, 1) AS pct_up_1w,
  ROUND(beat1 * 100, 1) AS pct_beat_1w,
  IF(days < 10 OR names_1w < 100, 'thin', 'read') AS reading
FROM a;
