# Commit sheet: exit_plan 1.11.0 [SJ-SECTOR]

Sunday 6 December 2026, Riyadh. Owner request of 10:48: build the five improvements of the morning review; this is
improvement 2, "the stop judgment compares the share with its sector fund (e.g. KRE for regional banks) beside SPY".

## What was wrong

The 1.7.0 stop judgment names a holding's fall of 8% or more in 15 sessions as with its market, on its own or mixed,
against one fund: SPY. A regional bank that falls with the regional banks while SPY holds reads ON ITS OWN, and the note
says the rule under test keeps the stop, even though the fall was the industry's.

## What changed

For a US share that fell (the judgment's cause is not "no fall"), the note adds its sector fund over the same sessions
and one sentence, for example:

    [observe] against its sector fund (KRE, Banks - Regional, -6.0%) it fell WITH ITS SECTOR (4.0 points worse than
    it) - read against the sector, the rule under test would wait

- The fund comes from the share's `Industry` first, then its `Sector`. Both are read from My_Portfolio /
  Global_Markets, and `INFO_COLS` gains the two columns.
  - Industry funds: KRE (regional banks), XBI, SMH, XOP, OIH, XPH, GDX, REM, KIE, ITA, XHB, IGV, IHI.
  - Sector funds: the eleven Select Sector SPDR funds (XLK, XLF, XLV, XLI, XLY, XLP, XLB, XLRE, XLE, XLC, XLU).
  - Labels are matched without regard to case, spacing or the kind of dash (Yahoo writes "Banks—Regional").
- No sector reading is made for a share outside the US, a share with neither label listed, or the fund itself.
- The fund's closes are read the way the market's are (`core.market_condition.series`): once per fund and run, and
  only for a share that fell.
- The sector reading uses the same limits as the market reading (`TFB_EXIT_SJ_MARKET_PCT`, `_ALONE_PCT`,
  `_MARGIN_PCT`, `_HARD_PCT`).
- What stays exactly as in 1.10.0: the cause, the verdict, the ledger's `Judgment` code, whether the note shows, and
  every action, stop and target. The sector reading stays in the note until its record has been reviewed.
- The page's rule line adds one sentence. The run log names no fund and no symbol (a fund would tell a holding's
  industry).

## Switch and rollback

- `TFB_EXIT_SJ_SECTOR` = `observe` (default) | `off` (= 1.10.0). A repository variable, passed by
  `.github/workflows/exit_plan.yml` (header 1.11.0); no Render change.
- Rollback: set the variable to `off`.

## Verification

- New tests: `tests/test_exit_plan_v1110_sj_sector.py`, 8 tests, invented symbols (KD1-KD3.US), no network:
  - choosing the fund: industry first, dashes, spaces, non-US, the fund itself;
  - the reading and its exact text;
  - inclusive edges (exact binary fractions);
  - nothing added without a fall or without closes near both ends;
  - the run: the same actions and Judgment with the switch on and off;
  - the live run reads each fund once, and only for a fall;
  - a fund that cannot be read: no sentence, and the log names nothing;
  - knobs, workflow, manifest and CI.
- Hand mutants: 25 of 25 caught (4 survived the first pass; tests were added for each).
- 500 tests passed in the 20 test files that touch the exit plan, plus the manifest pins.
- Pins moved: `verify_deployment` to 1.11.0; two older test pins accept 1.11.0.

## Limits

- The sector reading is a note only. It is not written to the ledger, so `v_stop_cause_events` does not score it
  yet. A sector view in BigQuery can be added once the owner wants it measured.
- Industries with no well-known fund (marine shipping, midstream, specialty REITs, gaming) are read against their
  sector's fund, which is a broader comparison.
