-- v_market_state: the state of the US market at each of its closes, as the
-- state rules of scripts/daily_plan.py 1.27.0 and scripts/exit_plan.py 1.12.0
-- read it. WHY (owner, 6 Dec 2026 15:43 Riyadh, in Arabic: the risk limit now
-- stops the losses and the profits alike - one rule for a collapsing or
-- stumbling market and another for a growing or normal one; 16:17: "start
-- building now all updates"): the study of 6 Dec found that the market's
-- state decides more than any criterion of a single stock, and from 6 Dec the
-- two plans choose their rules by it. This view writes the same state for
-- every close of the archive, so a scorecard, a trial or a page can split
-- its evidence by the state the rules were in.
-- THE STATE (from v_market_condition, market 'us': SPY and the VIX):
--   state    calm   = label calm
--            weak   = label weak (under its 50-close average, nothing worse)
--            shock  = label stress, drawdown or crash_day
--   rising   the 5-close change is above zero AND the close is above its
--            10-close average (10 closes needed; unknown = not rising)
--   deep     20 % or more under the 250-close high
-- THE RULE SET at the plans' default settings (a setting changes the size,
-- the limits and the dates, never the state):
--   usual    calm, or a shock that is rising: the usual size, risk limit 40,
--            the wide trail, no half sale at the first target
--   half     a shock that is not rising: half the size, one new name a cut,
--            risk limit 30, a first stop is not sold above the floor; and
--            from daily_plan 1.29.0 (7 Dec 2026) deep and rising: a first
--            rise from a deep fall buys half the size, one name, risk limit 30
--   weak     a weak market: the regime rule's block list decides the buy
--            (weak is on it), the usual exits
--   hold     deep and not rising: no new buy until it turns up
-- A row needs the 50-close average (the first 49 closes of the archive have
-- none). Every figure of a row comes from that close and the closes before
-- it (no look-ahead).
-- COLUMNS: date, close, label, state, rising, deep, state_group (calm / weak /
--   'shock, rising' / 'shock, falling'), rule_set, vs_10d_pct, r1_pct, r5_pct,
--   vs_50d_pct, dd_from_high_pct, vix_close.
-- Research view: the live system never reads BigQuery; no decision, gate,
-- count or broker action depends on it. The plans read the state themselves,
-- from the same two series (scripts/market_regime.py 1.1.0).
CREATE OR REPLACE VIEW `{{DS}}.v_market_state`
OPTIONS (description = "TFB market state v1 (6 Dec 2026): one row per US close - the label of v_market_condition, the state the rules of daily_plan 1.27.0 and exit_plan 1.12.0 read (calm / weak / shock), rising (5-close change above zero and the close above its 10-close average), deep (20 % or more under the 250-close high) and the rule set that applies at the default settings (usual / half / weak / hold). Research only.")
AS
WITH c AS (
  SELECT
    date, close, label, r1_pct, r5_pct, vs_50d_pct, dd_from_high_pct, vix_close,
    COUNT(*) OVER w10 AS n10,
    AVG(close) OVER w10 AS ma10
  FROM `{{DS}}.v_market_condition`
  WHERE market_id = 'us'
  WINDOW w10 AS (ORDER BY date ROWS BETWEEN 9 PRECEDING AND CURRENT ROW)
),
s AS (
  SELECT
    c.*,
    CASE c.label WHEN 'calm' THEN 'calm' WHEN 'weak' THEN 'weak' ELSE 'shock' END AS state,
    IFNULL(c.r5_pct > 0 AND c.n10 = 10 AND c.close > c.ma10, FALSE) AS rising,
    IFNULL(c.dd_from_high_pct <= -20, FALSE) AS deep
  FROM c
  WHERE c.label IS NOT NULL AND c.vs_50d_pct IS NOT NULL
)
SELECT
  date, close, label, state, rising, deep,
  CASE
    WHEN state = 'shock' AND rising THEN 'shock, rising'
    WHEN state = 'shock' THEN 'shock, falling'
    ELSE state
  END AS state_group,
  CASE
    WHEN deep AND NOT rising THEN 'hold'
    WHEN deep THEN 'half'
    WHEN state = 'calm' OR (state = 'shock' AND rising) THEN 'usual'
    WHEN state = 'shock' THEN 'half'
    ELSE 'weak'
  END AS rule_set,
  IF(n10 = 10, ROUND((SAFE_DIVIDE(close, ma10) - 1) * 100, 4), NULL) AS vs_10d_pct,
  r1_pct, r5_pct, vs_50d_pct, dd_from_high_pct, vix_close
FROM s;
