-- v_deal_names: the names whose price a deal has pinned - found from the
-- bars alone, with no list of symbols.
-- WHY (owner, 9 Dec 2026 12:51 and 14:30 Riyadh: a replay of today's rules
-- on the longest record, then "please look to improve the program as per the
-- recommendations"). The replay of 9 Dec put today's rules ahead of the S&P
-- 500 fund from 8 Sep, and most of that lead was one name: it stood among
-- the first three of the screen on 40 of 61 days and rose 16 % in one
-- session on a tender offer. A screen cannot know of an offer before it is
-- made, so a result that needs one is a windfall, not proof of the screen -
-- and after the offer the price sits at the bid, so the name's "upside" is
-- no longer the analysts' to give. The outside review of the same day found
-- the same thing from its own sample. Recommendation 1 of the reply: keep
-- such names out of every performance figure that is read as proof. This
-- view finds them; v_screen_robust (163) reads the plan's screen without
-- them.
-- THE RULE (fixed on 9 Dec 2026, on v_bars_clean, per symbol and price
-- basis): a session is the day of a deal when
--   its close is 10 % or more above the close before;
--   the 20 sessions before it (15 or more on record) moved 0.8 % or more a
--     day on average (high less low over the close) - a line that never
--     moved is illiquid, not pinned;
--   the 5 sessions after it all traded (a range above zero), moved 1.2 % a
--     day or less on average and 0.4 times the range before or less;
--   every close of those 5 sessions stayed within 3 % of the day's close.
-- before_date is the session before the day of the deal: a result whose
-- window ends after it was priced on the deal (the outcome engine takes the
-- first bar on or after its nominal end, so a window that ends on a weekend
-- or a holiday just before the deal is priced on the day of the deal - Codex
-- P2 on #1226). The deal is CONFIRMED on the fifth session after
-- (confirmed_date): no reader could know it from the bars before that day. It stands until the
-- first close more than 10 % from the day's close (break_date: the deal
-- failed, was re-priced or the bars went elsewhere); pinned_now marks a deal
-- with no such close. A name bought out leaves the archive with its last
-- bar (last_bar_date).
-- WHAT IT DOES NOT FIND: an offer paid in shares (the price follows the
-- buyer), a contested or doubted offer (the price keeps moving), a deal of
-- under 10 %, and any deal younger than five sessions.
-- READ ON 9 DEC 2026: two deals in the whole bar archive, both offers for
-- US names - one of Nov 2025 (+27 %, range 4.2 % before and 0.6 % after,
-- broken in Aug 2026) and one of Nov 2026 (+16 %, 2.4 % and 0.5 %, pinned
-- now). Loosening the rule to 8 %, 2 % and no ratio brings in
-- illiquid lines and price-limit days, not deals. Two cases fix nothing: the
-- numbers are a starting rule, to be checked against each new deal.
-- This view reads later bars on purpose (whether the price stayed): it
-- marks a windfall for the MEASURE, it is not a signal.
-- Research view: the live system never reads BigQuery; no decision, gate,
-- count or broker action depends on it. Observe only: never an order.
CREATE OR REPLACE VIEW `{{DS}}.v_deal_names`
OPTIONS (description = "TFB deal names v1 (9 Dec 2026): the names whose price a cash deal has pinned, found from v_bars_clean alone - a close 10 % or more above the close before, after 20 sessions that moved 0.8 % a day or more, followed by 5 traded sessions that moved 1.2 % a day or less and 0.4 times the range before or less, every close within 3 % of the day's close - with the day of the deal, the session before it (before_date), the day it is confirmed (the fifth session after), the first close more than 10 % away (break_date) and pinned_now. Marks a windfall for the performance measures, never a signal. Research only.")
AS
WITH b AS (
  SELECT symbol, basis, date, close AS c, SAFE_DIVIDE(high - low, close) AS rng
  FROM `{{DS}}.v_bars_clean`
),
f AS (
  SELECT
    symbol,
    date,
    c,
    SAFE_DIVIDE(c, LAG(c) OVER w) - 1 AS jump,
    LAG(date) OVER w AS before_date,
    AVG(rng) OVER (w ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING) AS rng_before,
    COUNT(rng) OVER (w ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING) AS n_before,
    AVG(rng) OVER (w ROWS BETWEEN 1 FOLLOWING AND 5 FOLLOWING) AS rng_after,
    MIN(rng) OVER (w ROWS BETWEEN 1 FOLLOWING AND 5 FOLLOWING) AS rng_after_min,
    COUNT(rng) OVER (w ROWS BETWEEN 1 FOLLOWING AND 5 FOLLOWING) AS n_after,
    MAX(c) OVER (w ROWS BETWEEN 1 FOLLOWING AND 5 FOLLOWING) AS c_max5,
    MIN(c) OVER (w ROWS BETWEEN 1 FOLLOWING AND 5 FOLLOWING) AS c_min5,
    LEAD(date, 5) OVER w AS confirmed_date,
    MAX(date) OVER (PARTITION BY symbol) AS last_bar_date
  FROM b
  WINDOW w AS (PARTITION BY symbol, basis ORDER BY date)
),
hit AS (
  SELECT symbol, date AS jump_date, before_date, confirmed_date, c AS deal_close, jump, rng_before, rng_after,
    last_bar_date
  FROM f
  WHERE jump >= 0.10
    AND n_before >= 15 AND rng_before >= 0.008
    AND n_after = 5 AND rng_after_min > 0
    AND rng_after <= 0.012 AND rng_after <= 0.4 * rng_before
    AND c_max5 <= c * 1.03 AND c_min5 >= c * 0.97
),
brk AS (
  SELECT h.symbol, h.jump_date, MIN(x.date) AS break_date
  FROM hit h
  JOIN b AS x
    ON x.symbol = h.symbol AND x.date > h.jump_date AND ABS(SAFE_DIVIDE(x.c, h.deal_close) - 1) > 0.10
  GROUP BY h.symbol, h.jump_date
)
SELECT
  h.symbol,
  h.jump_date,
  h.before_date,
  h.confirmed_date,
  ROUND(100 * h.jump, 1) AS jump_pct,
  h.deal_close,
  ROUND(100 * h.rng_before, 2) AS range_before_pct,
  ROUND(100 * h.rng_after, 2) AS range_after_pct,
  k.break_date,
  h.last_bar_date,
  k.break_date IS NULL AS pinned_now
FROM hit h
LEFT JOIN brk k ON k.symbol = h.symbol AND k.jump_date = h.jump_date;
