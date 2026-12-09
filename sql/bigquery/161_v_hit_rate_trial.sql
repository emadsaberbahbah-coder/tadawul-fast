-- v_hit_rate_trial: what the INVESTABLE hit rate of the Decision page is made
-- of, and two forward tests of what could raise it honestly.
-- WHY (owner, 9 Dec 2026 11:02 Riyadh, on the MODEL EVIDENCE tile - "46.40%
-- INVESTABLE hit rate ... since 2026-11-10: 28.9% (n 253) ... I need improve
-- this rate to be more better"). The tile (27_Decision_Pages_v2.gs,
-- dp2ReadHitRates_) counts every matured INVESTABLE record of
-- Performance_Log in every market, horizon and state of the market, and a
-- record wins when its price rose. The archive check of 9 Dec (READ ON 9 DEC
-- below) found three things under the number: the Saudi records (not
-- invested) win far less often; the US market has not closed calm since 29
-- Oct 2026, so every record since 10 Nov was made in a weak or shocked
-- market, where the plan's regime rule already holds every USD buy; and the
-- names the selection put on the list did worse than the other INVESTABLE US
-- names of the same days. A higher number by changing what is counted would
-- say nothing about the money; this view keeps the count of each part and
-- fixes, before the first forward day, how two candidate improvements will
-- be judged.
-- RULE: every INVESTABLE record of v_outcome_excess the sheet scored (the
-- tile's own count: sheet_win_flag), horizons 1W / 2W / 1M / 3M. The state
-- of the US market is v_market_regime's label of the last US session BEFORE
-- the record's date and at most 5 days older (no look-ahead; an older or
-- missing state counts as not calm). Arms:
--   A tile               every record (the tile as it reads)
--   B no Tadawul         every record outside the Saudi market
--   C US                 the US records
--   D US calm            US, after a calm close (the plan buys USD only then)
--   E US calm BUY LOW    D with the recommendation BUY and risk LOW - the
--                        candidate filter (in-sample only so far)
--   F US selected        US records the selection put on the list (YES)
--   G US not selected    US records it left off (NO)
-- Per sample (in-sample to 9 Dec 2026 / forward from 10 Dec 2026), horizon
-- (and 'all') and arm: records, names, days, hit_pct (the tile's measure),
-- beat_pct (share above the benchmark of the record's market) and the mean
-- excess. Two arms are trials against a rival on the same days:
--   E against D (the list it is cut from)
--   F against G (does the selection add anything to the names it chose from)
-- A day counts when each side holds 2 or more records with an excess for the
-- horizon. Per sample, horizon and trial: days, the mean daily gap of the
-- excess (gap_pp) and of the hit share (hit_gap_pp), the share of days above
-- zero, t_adj (mean / sd x SQRT(days / horizon_days), horizon_days 7 / 14 /
-- 30 / 91 calendar days - the records fall on calendar days, weekends
-- included, and their targets are calendar steps, as v_signal_edge_daily;
-- Codex P2 on #1225), both halves and the fixed reading:
--   thin      under 10 days or under two horizons of days
--   ahead     t_adj >= 2, both halves above zero and hit_gap_pp >= 0
--   behind    t_adj <= -2 and both halves under zero
--   no edge   |t_adj| < 1
--   unstable  the rest
-- In-sample rows read 'in-sample: <word>'; forward rows read 'collecting'
-- (thin), 'works: ahead of its rival', 'fails: behind its rival', 'no edge'
-- or 'unstable'. Learning Watch reads the trial rows.
-- READ ON 9 DEC 2026 (this view's rule, in-sample, before the first forward
-- day; horizon 'all' unless named): A tile 46.4 % on 3,084 records, 56.1 %
-- above the market, +0.80 pp; B without Tadawul 50.3 % (Tadawul alone 32.0
-- %); C US 47.0 %; D US after a calm close 51.7 % on 1,025 records, 57.0 %
-- above the market (the check of the same day's state read 53.2 %, and 51.4
-- % Jul-Sep against 54.8 % Oct-Dec); E 64.0 % on 458 records and 52 names,
-- but against D on the same days only 'unstable' at 1W (+0.92 pp, t_adj
-- 1.40) and 2W (+1.96 pp, t_adj 1.33) and 'thin' at 1M (+3.60 pp over 43
-- days, t_adj 0.83, halves -0.51 / +7.91) - the check by period had it at 50.2 % Jul-Sep
-- against 80.4 % Oct-Dec: a candidate, not a rule. F selected 27.0 % on 248
-- records (25 Oct to 29 Nov) against G not selected 47.5 %; on the same days
-- the excess gap is below zero at every horizon - 1W -0.62 pp ('no edge',
-- t_adj -0.41, hit +4.5 pp), 2W -1.67 pp and 1M -4.59 pp (both 'thin') -
-- the direction is against the selection, the proof is not there. The
-- ranker changed on 7 Dec 2026 (the analyst upside, daily_plan 1.30.0); the
-- forward rows of F are its first test on this measure.
-- A trial earns a change only on its forward rows and only on the owner's
-- word: E would narrow the plan's US buys, and F reads the ranker in force.
-- Research view: the live system never reads BigQuery; no decision, gate,
-- count or broker action depends on it. Observe only: never an order.
CREATE OR REPLACE VIEW `{{DS}}.v_hit_rate_trial`
OPTIONS (description = "TFB hit rate v1 (9 Dec 2026): the INVESTABLE hit rate of the Decision page split into its parts and two forward trials - per sample (in-sample to 9 Dec 2026 / forward from 10 Dec), horizon (1W / 2W / 1M / 3M and all) and arm (A tile / B no Tadawul / C US / D US calm / E US calm BUY LOW / F US selected / G US not selected, the state being the US market's label of the last session before the record, at most 5 days old): records, names, days, the hit share, the share above the market and the mean excess - the trials E against D and F against G on the same days with the mean daily gap, its overlap-adjusted t, both halves and a fixed reading (thin / ahead / behind / no edge / unstable). Research only.")
AS
WITH mr AS (
  SELECT date, regime
  FROM `{{DS}}.v_market_regime`
  WHERE regime IS NOT NULL
),
cal AS (
  SELECT d
  FROM (SELECT MIN(date) AS lo, MAX(date) AS hi FROM mr),
    UNNEST(GENERATE_DATE_ARRAY(lo, DATE_ADD(hi, INTERVAL 7 DAY))) AS d
),
asof AS (
  SELECT
    cal.d,
    LAST_VALUE(mr.date IGNORE NULLS) OVER w AS state_date,
    LAST_VALUE(mr.regime IGNORE NULLS) OVER w AS state
  FROM cal
  LEFT JOIN mr ON mr.date = cal.d
  WINDOW w AS (ORDER BY cal.d ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
),
rec AS (
  SELECT
    IF(e.recorded_date >= DATE '2026-12-10', 'forward from 10 Dec 2026', 'in-sample to 9 Dec 2026') AS period,
    e.recorded_date AS d,
    e.horizon,
    e.symbol,
    IFNULL(e.market = 'US', FALSE) AS us,
    IFNULL(e.market = 'Tadawul', FALSE) AS tadawul,
    IFNULL(a.state_date IS NOT NULL AND DATE_DIFF(e.recorded_date, a.state_date, DAY) <= 5 AND a.state = 'calm',
           FALSE) AS calm,
    IFNULL(e.entry_recommendation = 'BUY' AND e.risk_bucket = 'LOW', FALSE) AS buy_low,
    e.entry_selected AS selected,
    CAST(e.sheet_win_flag AS FLOAT64) AS win,
    e.excess_pp
  FROM `{{DS}}.v_outcome_excess` e
  LEFT JOIN asof a ON a.d = e.recorded_date
  WHERE e.entry_investability = 'INVESTABLE'
    AND e.sheet_scored
    AND e.horizon IN ('1W', '2W', '1M', '3M')
    AND e.recorded_date IS NOT NULL
),
tagged AS (
  SELECT r.period, r.d, r.horizon, r.symbol, r.win, r.excess_pp, f.arm
  FROM rec r,
    UNNEST([
      STRUCT('A tile' AS arm, TRUE AS take),
      ('B no Tadawul', NOT r.tadawul),
      ('C US', r.us),
      ('D US calm', r.us AND r.calm),
      ('E US calm BUY LOW', r.us AND r.calm AND r.buy_low),
      ('F US selected', r.us AND IFNULL(r.selected = 'YES', FALSE)),
      ('G US not selected', r.us AND IFNULL(r.selected = 'NO', FALSE))
    ]) AS f
  WHERE f.take
),
lvl AS (
  SELECT
    period,
    hz AS horizon,
    arm,
    COUNT(*) AS records,
    COUNT(DISTINCT symbol) AS names,
    COUNT(DISTINCT d) AS days,
    MIN(d) AS first_day,
    MAX(d) AS last_day,
    AVG(win) AS hit,
    SAFE_DIVIDE(COUNTIF(excess_pp > 0), COUNT(excess_pp)) AS beat,
    AVG(excess_pp) AS excess
  FROM tagged, UNNEST([horizon, 'all']) AS hz
  GROUP BY period, hz, arm
),
tday AS (
  SELECT
    t.period,
    t.horizon,
    t.d,
    p.trial,
    p.rival,
    COUNT(IF(p.side = 'arm', t.excess_pp, NULL)) AS ka,
    COUNT(IF(p.side = 'rival', t.excess_pp, NULL)) AS kr,
    AVG(IF(p.side = 'arm', t.excess_pp, NULL)) AS ea,
    AVG(IF(p.side = 'rival', t.excess_pp, NULL)) AS er,
    AVG(IF(p.side = 'arm' AND t.excess_pp IS NOT NULL, t.win, NULL)) AS ha,
    AVG(IF(p.side = 'rival' AND t.excess_pp IS NOT NULL, t.win, NULL)) AS hr
  FROM tagged t,
    UNNEST([
      STRUCT('E US calm BUY LOW' AS trial, 'D US calm' AS rival, 'arm' AS side, 'E US calm BUY LOW' AS src),
      ('E US calm BUY LOW', 'D US calm', 'rival', 'D US calm'),
      ('F US selected', 'G US not selected', 'arm', 'F US selected'),
      ('F US selected', 'G US not selected', 'rival', 'G US not selected')
    ]) AS p
  WHERE p.src = t.arm
  GROUP BY t.period, t.horizon, t.d, p.trial, p.rival
),
tgap AS (
  SELECT
    period,
    horizon,
    trial,
    rival,
    ea - er AS gap,
    100 * (ha - hr) AS hit_gap,
    NTILE(2) OVER (PARTITION BY period, horizon, trial ORDER BY d) AS half
  FROM tday
  WHERE ka >= 2 AND kr >= 2
),
tsum AS (
  SELECT
    period,
    horizon,
    trial,
    rival,
    CASE horizon WHEN '1W' THEN 7 WHEN '2W' THEN 14 WHEN '1M' THEN 30 ELSE 91 END AS horizon_days,
    COUNT(*) AS t_days,
    AVG(gap) AS m,
    STDDEV(gap) AS sd,
    AVG(hit_gap) AS hm,
    AVG(IF(gap > 0, 1, 0)) AS ahead,
    AVG(IF(half = 1, gap, NULL)) AS m1,
    AVG(IF(half = 2, gap, NULL)) AS m2
  FROM tgap
  GROUP BY period, horizon, trial, rival
),
tv AS (
  SELECT
    tsum.*,
    SAFE_DIVIDE(m, sd) * SQRT(t_days / horizon_days) AS t_adj
  FROM tsum
),
tw AS (
  SELECT
    tv.*,
    CASE
      WHEN t_days < 10 OR t_days < 2 * horizon_days THEN 'thin'
      WHEN t_adj >= 2 AND m1 > 0 AND m2 > 0 AND hm >= 0 THEN 'ahead'
      WHEN t_adj <= -2 AND m1 < 0 AND m2 < 0 THEN 'behind'
      WHEN ABS(t_adj) < 1 THEN 'no edge'
      ELSE 'unstable'
    END AS word
  FROM tv
),
grid AS (
  SELECT period, horizon, arm, arm_order,
    IF(horizon != 'all' AND arm = 'E US calm BUY LOW', 'D US calm',
       IF(horizon != 'all' AND arm = 'F US selected', 'G US not selected', NULL)) AS rival
  FROM UNNEST(['in-sample to 9 Dec 2026', 'forward from 10 Dec 2026']) AS period,
    UNNEST(['1W', '2W', '1M', '3M', 'all']) AS horizon,
    UNNEST(['A tile', 'B no Tadawul', 'C US', 'D US calm', 'E US calm BUY LOW', 'F US selected',
            'G US not selected']) AS arm WITH OFFSET AS arm_order
)
SELECT
  g.period,
  g.horizon,
  g.arm,
  g.arm_order + 1 AS arm_order,
  g.rival,
  IFNULL(l.records, 0) AS records,
  IFNULL(l.names, 0) AS names,
  IFNULL(l.days, 0) AS days,
  l.first_day,
  l.last_day,
  ROUND(100 * l.hit, 1) AS hit_pct,
  ROUND(100 * l.beat, 1) AS beat_pct,
  ROUND(l.excess, 2) AS mean_excess_pp,
  IF(g.rival IS NULL, NULL, IFNULL(w.t_days, 0)) AS trial_days,
  ROUND(w.m, 2) AS gap_pp,
  ROUND(w.hm, 1) AS hit_gap_pp,
  ROUND(100 * w.ahead, 1) AS pct_days_ahead,
  ROUND(w.t_adj, 2) AS t_adj,
  ROUND(w.m1, 2) AS gap_first_half,
  ROUND(w.m2, 2) AS gap_second_half,
  CASE
    WHEN g.rival IS NULL THEN 'level only'
    WHEN STARTS_WITH(g.period, 'in-sample') THEN CONCAT('in-sample: ', IFNULL(w.word, 'thin'))
    WHEN w.word IS NULL OR w.word = 'thin' THEN 'collecting'
    WHEN w.word = 'ahead' THEN 'works: ahead of its rival'
    WHEN w.word = 'behind' THEN 'fails: behind its rival'
    ELSE w.word
  END AS reading
FROM grid g
LEFT JOIN lvl l ON l.period = g.period AND l.horizon = g.horizon AND l.arm = g.arm
LEFT JOIN tw w ON w.period = g.period AND w.horizon = g.horizon AND w.trial = g.arm;
