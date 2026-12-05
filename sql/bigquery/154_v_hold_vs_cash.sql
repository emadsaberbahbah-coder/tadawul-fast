-- v_hold_vs_cash: each holding's own forecast against what cash pays over the same period. One row per holding and
-- horizon (1M, 3M, 12M).
-- WHY (owner, 5 Dec 2026 16:28 Riyadh: two videos, "review this session and if can take any benfit from that"; the
-- review's first addition, observe only): v_hold_vs_switch holds a holding against the best other stock of its
-- market and never against cash. A US Treasury bill pays a known yield without a stock's risk, so a holding whose
-- own forecast, with its dividend, pays less than the bill over the same days is paid nothing for its risk.
-- INPUTS:
--   holdings   the newest My_Portfolio snapshot (v_my_portfolio), quantity > 0 - as v_hold_vs_switch
--   forecasts  the holding's own price forecasts for 1M, 3M and 12M (the engine's columns). For most names the 1M
--              and 3M figures are fixed shares of the 12M (0.18 and 0.42), so the horizons can read differently:
--              each is held against cash over its own days.
--   cash       the US 13-week Treasury bill (^IRX in market_series_daily): its newest close on or before the
--              snapshot's date, used only when it is at most 7 days older (Codex P2 on #1188: a later quote, from
--              a market archive that ran on while the portfolio's did not, is never used). Bought at discount rate
--              d it returns d x 91/360 / (1 - d x 91/360) over its 91 days; over h days that return x h / 91
--              (h = 30, 91, 365), as v_cash_hurdle_eval: over 365 days it is the bill's bond-equivalent yield.
--   dividend   what the name paid over the last year, read from its own bars (v_bars_clean): the ratio of close
--              to adjusted close on the bar nearest a year before the newest bar (358 to 372 days back, on the
--              same price basis) against the same ratio on the newest bar - the dividends of the year, reinvested.
--              Unread with under a year of bars, across a price-basis break, or outside -0.5 to 30 % (a small
--              negative reads 0). Over h days: x h / 365. A special dividend of the year counts as if paid again.
-- ARITHMETIC (percentage points of the holding's value):
--   cash_pp          the bill over the horizon's days
--   price_margin_pp  price forecast - cash_pp
--   total_margin_pp  price forecast + the dividend over the horizon (0 when unread) - cash_pp
--   No trade cost: the sale is paid whether it is made now or at the end of the period.
-- VERDICT, in this order:
--   NO CASH RATE     not a US name: no cash rate of its currency is archived (the bill is a dollar rate)
--   NO DATA          no forecast for the horizon, or no bill rate in the 7 days up to the snapshot
--   ABOVE CASH       the price forecast alone is above cash - not proof: the engine's forecasts have run above
--                    their results (v_forecast_record, v_switch_calibration)
--   DIVIDEND COVERS  the price forecast is under cash; with the year's dividend it is not
--   BELOW CASH       under cash with its dividend, or with no dividend read
-- What the rule has been worth is v_cash_hurdle_eval (per horizon; nothing for 12M until 12-month records mature).
-- Research view: never an order; the Today Action Plan is the only page that gives orders.
CREATE OR REPLACE VIEW `{{DS}}.v_hold_vs_cash`
OPTIONS (description = "TFB hold or cash: per holding and horizon (1M, 3M, 12M) - its own price forecast, what the US 13-week Treasury bill pays over the same days, the dividend it paid over the last year (read from its bars), the margins and a fixed verdict (ABOVE CASH, DIVIDEND COVERS or BELOW CASH, and NO CASH RATE outside the US). Research only: never an order.")
AS
WITH bill AS (
  SELECT date AS bill_date, close AS rate_pct
  FROM `{{DS}}.market_series_daily`
  WHERE symbol = '^IRX' AND close > 0 AND close < 25
    AND date <= (SELECT MAX(snapshot_date) FROM `{{DS}}.v_my_portfolio`)
  QUALIFY ROW_NUMBER() OVER (ORDER BY date DESC, captured_at DESC) = 1
),
hz AS (
  SELECT '1M' AS horizon, 1 AS horizon_order, 30 AS horizon_days UNION ALL
  SELECT '3M', 2, 91 UNION ALL
  SELECT '12M', 3, 365
),
hold AS (
  SELECT
    p.snapshot_date,
    p.symbol,
    p.name,
    p.currency,
    p.position_qty,
    p.position_value,
    CASE REGEXP_EXTRACT(UPPER(p.symbol), r'\.([A-Z]{1,5})$')
      WHEN 'US' THEN 'US' WHEN 'SR' THEN 'Tadawul' ELSE 'Other markets'
    END AS market_group,
    p.expected_roi_1m_pp AS f_1m,
    p.expected_roi_3m_pp AS f_3m,
    p.expected_roi_12m_pp AS f_12m
  FROM `{{DS}}.v_my_portfolio` AS p
  WHERE p.snapshot_date = (SELECT MAX(snapshot_date) FROM `{{DS}}.v_my_portfolio`)
    AND p.position_qty > 0
),
bars AS (
  SELECT c.symbol, c.date, c.close, c.adj_close, c.basis
  FROM `{{DS}}.v_bars_clean` AS c
  WHERE c.symbol IN (SELECT symbol FROM hold) AND c.close > 0 AND c.adj_close > 0
),
b1 AS (
  SELECT symbol, date AS d1, close AS c1, adj_close AS a1, basis AS k1
  FROM bars
  QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY date DESC) = 1
),
b0 AS (
  SELECT n.symbol, b.date AS d0, b.close AS c0, b.adj_close AS a0, b.basis AS k0
  FROM b1 AS n
  JOIN bars AS b
    ON b.symbol = n.symbol
   AND b.date BETWEEN DATE_SUB(n.d1, INTERVAL 372 DAY) AND DATE_SUB(n.d1, INTERVAL 358 DAY)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY n.symbol
                             ORDER BY ABS(DATE_DIFF(b.date, DATE_SUB(n.d1, INTERVAL 365 DAY), DAY)), b.date DESC) = 1
),
dv AS (
  SELECT
    n.symbol,
    o.d0 AS dividend_from,
    n.d1 AS dividend_to,
    IF(o.symbol IS NULL OR o.k0 != n.k1, NULL, 100 * ((o.c0 / o.a0) / (n.c1 / n.a1) - 1)) AS raw_pct
  FROM b1 AS n
  LEFT JOIN b0 AS o ON o.symbol = n.symbol
),
j AS (
  SELECT
    h.*,
    z.horizon,
    z.horizon_order,
    z.horizon_days,
    CASE z.horizon WHEN '1M' THEN h.f_1m WHEN '3M' THEN h.f_3m ELSE h.f_12m END AS price_f,
    (SELECT bill_date FROM bill) AS bill_date,
    (SELECT rate_pct FROM bill) AS rate_pct,
    d.dividend_from,
    d.dividend_to,
    CASE WHEN d.raw_pct BETWEEN -0.5 AND 30 THEN GREATEST(d.raw_pct, 0) END AS dividend_12m
  FROM hold AS h
  CROSS JOIN hz AS z
  LEFT JOIN dv AS d ON d.symbol = h.symbol
),
c AS (
  SELECT
    j.*,
    IF(DATE_DIFF(snapshot_date, bill_date, DAY) BETWEEN 0 AND 7,
       100 * (rate_pct / 100 * 91 / 360) / (1 - rate_pct / 100 * 91 / 360) * horizon_days / 91, NULL) AS cash,
    dividend_12m * horizon_days / 365 AS dividend
  FROM j
),
v AS (
  SELECT
    c.*,
    price_f - cash AS price_margin,
    price_f + IFNULL(dividend, 0) - cash AS total_margin
  FROM c
)
SELECT
  snapshot_date,
  symbol,
  name,
  market_group,
  currency,
  position_qty,
  position_value,
  horizon,
  horizon_order,
  horizon_days,
  ROUND(price_f, 2) AS price_forecast_pp,
  ROUND(dividend_12m, 2) AS dividend_12m_pct,
  dividend_from,
  dividend_to,
  ROUND(dividend, 2) AS dividend_pp,
  bill_date,
  ROUND(rate_pct, 3) AS bill_rate_pct,
  ROUND(cash, 2) AS cash_pp,
  ROUND(price_margin, 2) AS price_margin_pp,
  ROUND(total_margin, 2) AS total_margin_pp,
  CASE
    WHEN market_group != 'US' THEN 'NO CASH RATE'
    WHEN price_f IS NULL OR cash IS NULL THEN 'NO DATA'
    WHEN price_margin >= 0 THEN 'ABOVE CASH'
    WHEN dividend IS NOT NULL AND total_margin >= 0 THEN 'DIVIDEND COVERS'
    ELSE 'BELOW CASH'
  END AS verdict,
  CASE
    WHEN market_group != 'US' THEN CONCAT('no cash rate of ', IFNULL(currency, 'its currency'),
                                          ' is archived: the bill is a dollar rate')
    WHEN price_f IS NULL THEN 'the holding has no forecast for this period'
    WHEN cash IS NULL THEN 'no bill rate in the 7 days up to the snapshot'
    WHEN price_margin >= 0 THEN 'its own price forecast is above what the bill pays over the same days - not proof: engine forecasts have run above their results'
    WHEN dividend IS NOT NULL AND total_margin >= 0 THEN 'its price forecast is under the bill, but not with the dividend it paid over the last year'
    WHEN dividend IS NULL THEN 'its price forecast is under what the bill pays over the same days, and no dividend could be read from its bars'
    WHEN dividend = 0 THEN 'its price forecast is under what the bill pays over the same days, and it paid no dividend over the last year'
    ELSE 'its price forecast and its dividend together pay less than the bill over the same days'
  END AS reason
FROM v;
