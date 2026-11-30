# Commit sheet: news_macro_gate 1.15.0 [SECTOR-WATCH] + daily_plan 1.17.0 [REGIME-WATCH][SECTOR-WATCH][GROUP-STRENGTH]

Date: 2026-12-01 · Branch `sector-watch-1dec` from `main` 67cce42

## Why

On Monday 30 Nov 2026 the S&P 500 rose about 0.5%, but regional banks fell (KRE -1.4%). The OCC had closed United
Fidelity Bank on 27 Nov, the largest US bank failure in two years. On the day:

- a held bank fell 5.8% and its stop sold it;
- the plan bought a bank and a mortgage lender beside two banks already held;
- the account lost about 0.6% while the index gained 0.5%.

The review of that day found three things:

- **The news was collected.** The gate stored the failure on 28 Nov from several sources as `credit_stress`.
- **The news was not used.** A credit story counts only on a market anchor (Gulf, oil, Fed, China, tariff), so it
  raised nothing. The gate's macro window is 24 h, so by Monday the weekend story was out of reach.
- **Nothing on the picks said the market read "stress".** On 28 Nov the owner narrowed `TFB_PLAN_REGIME_BLOCK` to
  drawdown and crash days. The regime rule then went silent on stress days, so stress-day buys cannot be scored
  apart.

At 00:25 Riyadh on 1 Dec the owner said (in English) "if there is any update in script required or news please
add". He had already lowered `TFB_PLAN_SECTOR_HELD_MAX` to 2.

## What it does

### `scripts/news_macro_gate.py` 1.15.0 [SECTOR-WATCH]

- `sector_watch_now()` (pure) looks at the run's MACRO items, fresh and carried, for a US bank credit story. An item
  counts when:
  - its event type is `credit_stress` and it is falling;
  - its headline names a bank, a lender, the FDIC or the OCC, and names the US;
  - it was published within 24 h.
- It needs 2 independent domains; a reprinted copy counts once.
- A denial or a rumour never counts, and "United States" spelled out names the US (Codex P2s on #1132).
- A hit writes one line **first** in the Drivers:
  `sector watch: Financials (banks) since <Riyadh date> - credit stress named by <n> independent sources: <headline>`.
  It goes first because the Drivers cell is cut at 1,500 characters.
- `sector_watch_carry()` (pure) reads the gate's own log and repeats a standing line for `TFB_NEWS_SECTOR_WATCH_DAYS`
  (default 7) days after the date it names. A weekend story therefore still stands on Monday.
- A new hit keeps the date of a watch that is still standing.
- The line **never moves the verdict**.
- `TFB_NEWS_SECTOR_WATCH` = on (default) | off.

### `scripts/daily_plan.py` 1.17.0: three labels, observe only

None of the three changes a pick, a size or a waiting reason.

| Label | Knob | When |
|---|---|---|
| `[observe] regime watch: the US market reads <STATE ...>; a watched state, not held (TFB_PLAN_REGIME_BLOCK)` | `TFB_PLAN_REGIME_WATCH` (default `weak,stress`; `off` = none) | The regime rule is on, and the US reads a watched state the block list does not hold. Every USD name gets the label. |
| `[observe] sector watch: ... (News Gate <time>)` | `TFB_PLAN_SECTOR_WATCH` (observe \| off) | The latest `_News_Gate` row, no older than 36 h, carries a sector-watch line. Every pick and pipeline name of that sector gets the label (GICS name: Financial Services counts as Financials). |
| `[observe] group strength: <sector> (<fund>) trails the S&P 500 fund by <a> points over 5 sessions and <b> over 20` | `TFB_PLAN_GROUP_STRENGTH` (observe \| off) | A USD pick's SPDR sector fund (XLF, XLE, XLK, ... 11 funds) is behind SPY over both 5 and 20 sessions. Closes come from Yahoo, the regime reader's source. A fund that cannot be read leaves the label out. Only a live run reads the funds. |

The run log prints counts only: "regime watch: n of m pick(s) labelled", "sector watch: <sector>, n pick(s) and m
pipeline name(s) labelled", and "group strength: n of m pick sector(s) trail the S&P 500 fund". A sector name is not
a holding.

## Files

| File | Change |
|---|---|
| `scripts/news_macro_gate.py` | 1.14.0 -> 1.15.0: `sector_watch_mode`, `sector_watch_now`, `sector_watch_carry`, `sector_watch_line`; the gate log is read when either the ongoing rule or the watch is on |
| `scripts/daily_plan.py` | 1.16.0 -> 1.17.0: `regime_rule(..., watch)`, `SECTOR_FUNDS`, `watch_mode`, `sector_watch_read`, `group_strength`, `_read_closes`; the labels after the cut; `run_once` / `main` take `closes` |
| `.github/workflows/news_macro_gate.yml` | 1.2.0: `TFB_NEWS_SECTOR_WATCH`, `TFB_NEWS_SECTOR_WATCH_DAYS` |
| `.github/workflows/daily_plan.yml` | 1.14.0: `TFB_PLAN_REGIME_WATCH`, `TFB_PLAN_SECTOR_WATCH`, `TFB_PLAN_GROUP_STRENGTH` |
| `.github/workflows/ci.yml` | 1.1.113: the two new test files in the lane after `tests/test_ipo_watch.py` |
| `scripts/verify_deployment.py` | pins `news_macro_gate` 1.15.0, `daily_plan` 1.17.0 |
| `tests/test_news_gate_sector_watch.py` | new: S1-S5 |
| `tests/test_daily_plan_v1170_watch.py` | new: W1-W6 |
| `tests/test_daily_plan.py`, `tests/test_daily_plan_v1150_exdiv_shift.py`, `tests/test_daily_plan_v1160_keep_size.py`, `tests/test_news_macro_gate.py`, `tests/test_news_gate_ongoing.py` | the regime rule's two new keys; version checks |

## Tests

- New: 5 gate tests and 6 plan tests.
- 23 hand mutants across both scripts: all killed (11 in the gate, 12 in the plan).
- Every news and Daily Plan test file passes, and the whole suite passes (the two tests that fail on clean `main` are
  deselected).
- The gate's `evaluate()` is unchanged, so its pinned hash in `tests/test_news_macro_gate.py` still holds.

## After the merge

- The next News & Macro Gate run reads its own log and starts or carries the watch. United Fidelity was named
  28 Nov. With 7 days the watch would stand until 5 Dec, but only if a run names it; the first run after the merge
  can only start it from news inside 24 h.
- The next Daily Plan cut shows the labels. The weekly review on Saturday can start counting stress-day buys.
- Rollback: `TFB_NEWS_SECTOR_WATCH=off`, `TFB_PLAN_REGIME_WATCH=off`, `TFB_PLAN_SECTOR_WATCH=off`,
  `TFB_PLAN_GROUP_STRENGTH=off`, or revert.

Not a licensed financial adviser; the owner decides and executes every trade.
