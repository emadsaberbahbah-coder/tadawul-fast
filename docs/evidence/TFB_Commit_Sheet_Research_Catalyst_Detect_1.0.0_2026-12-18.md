# Commit sheet · research_catalyst_detect 1.0.0 (catalyst path 2: the abnormal-mover screen's core)

Date: 18 Dec 2026. Branch `claude/research-catalyst-detect`, stacked on PR #1303 (and #1302).

## What

`scripts/research_catalyst_detect.py` 1.0.0 implements the "detection" block of the frozen `config/research_catalysts_v1.json` 1.0.0 (SHA-256 pinned) as pure functions. There is no input or output: no request, no table, no log. It exists so the screen can be executed and tested independently, as C2 requires.

`screen(t, sessions, bars, actions, spy, spy_actions)` returns, for one security on one research session:
- eligibility and its reason;
- the metrics: r, e, z, rv and r3;
- the reason for each metric that is unavailable;
- the window observation counts;
- every tier that applies.

| Item | Rule (from the conventions) |
|---|---|
| sessions | dates with a stored SPY bar; t-1 is the session before t; a gap is never bridged |
| r | close(t)/close(t-1) − 1, valid traded closes, adjusted only by VERIFIED actions dated in (t-1, t]; an unverified action makes r unavailable |
| e | r − r_SPY on the same session |
| z | fixed window t-63 .. t-1, at least 50 observations, never extended backwards, sample sd (ddof = 1), zero sd unavailable |
| rv | volume(t) / median over the fixed window t-20 .. t-1 with valid bars, at least 15, volumes made comparable with verified splits; an unverified split (or unknown action) in the window makes rv unavailable; dividends do not change a share |
| r3 | close(t)/close(t-3) − 1 with valid closes on t-3 .. t, verified actions only |
| tiers | critical, high, investigate and volume_anomaly, each evaluated alone; every one that applies is kept (C2) |
| eligibility | valid closes on t and t-1, and close(t-1) ≥ 1.00 |

**Exact arithmetic.** Prices and volumes must arrive as decimal text and are held as fractions; a float is refused. Every comparison with a threshold is exact. For z, |z| ≥ k is tested as (e − mean)² ≥ k²·variance, never through a rounded square root. The values reported are rounded text for reading only.

The runner that binds the names list (C3), reads the forward bulk tables (C1) and writes triggers (C4) is a later build. It will call `screen` and nothing else.

## Tests

`tests/test_research_catalyst_detect.py` has 48 tests (T0–T6) on synthetic series. No December 2026 fixture is used. They cover:
- exact boundaries: r at exactly 10%, z at exactly 4, z at exactly 3 with r at 5.1%, z at 2.5 with rv at 2, and rv at 5;
- the z window: 50 observations against 49, and never extended backwards;
- ddof = 1, checked against an independent `statistics.stdev`;
- an even-count median;
- splits for volume, verified and unverified;
- an action dated on a day between two sessions;
- every tier kept together;
- input checks.

Each of 15 guards was removed in turn, and each removal failed a test. The guards: ddof, the 50 minimum, the fixed window, zero sd, the exact z comparison, the 15 minimum, split adjustment of volume, unverified volume, unverified return, minimum price, the high-tier conjunction, r3 closes, SPY excess, the inclusive boundary, and session order. A sixteenth (the float refusal) is also covered by the decimal-text check.

`ci.yml` header is 1.1.198 and runs the new file.
