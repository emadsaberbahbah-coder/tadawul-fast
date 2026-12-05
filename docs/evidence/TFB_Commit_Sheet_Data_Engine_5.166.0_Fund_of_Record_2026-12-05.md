# Commit sheet: data_engine_v2 5.166.0 [FUND-OF-RECORD]

Date: Sat 5 Dec 2026, afternoon, Riyadh.

Observe only, behind a switch that is off by default. With `TFB_FUND_OF_RECORD` unset or `off` the engine is
byte-identical to 5.165.0. No value, score, rating, gate or column changes in either mode. The engine runs on Render:
this change takes effect only after the owner deploys it and sets the switch.

## Why

Outside review by ChatGPT, 5 Dec 2026, finding 7: the fundamentals have no value of record. Checked on the archive the
same day (BigQuery, the tradable US names of the Global_Markets page, 31 Oct to 4 Dec 2026):

| Check | Result |
|---|---|
| Revenue TTM changes | 9,381 changes of more than 1% in 35 days across 3,049 names; a company's TTM revenue changes at most once a quarter. 3,192 of the changes went back to the value of two days before; 632 names flip-flopped twice or more. |
| What switches | The provenance tags on the rows: the Yahoo pass fills the fundamentals block when Yahoo answers (`yahoo_enrichment_applied`); when it does not, the EODHD fallback (`eodhd_fundamentals_fallback_applied`) or the fund cache (`fund_cache:hit:...`) fills it. The declared row provider does not change. |
| How often the sources disagree | 2,862 names were filled by each source on some day. On 1,970 of them (69%) the usual figure differs by source: revenue by more than 2% (822 names), gross margin by more than half a point (1,819), revenue growth by more than half a point (988). |
| What it does to the label | On replays of the same US session, with no new price, 75 of 134 INVEST label changes came with the growth score moving 8 points or more (about 20 on average) on such a switch (decision_ledger 1.1.1). |

Every fundamentals pass is fill-only, so the figure a row carries depends on which source answered first that day.
The outside review's order puts this before any smoothing of the INVEST label; the archive agrees.

## What changes

1. **Labels.** The quote factory labels each of eight fields - revenue, revenue growth, gross, operating and profit
   margin, EPS, free cash flow, debt to equity - with the pass that filled it: the quote provider (yahoo or eodhd;
   a snapshot or history price: a copy), the Yahoo pass, the EODHD fallback (live, or the fund cache when that pass
   added a `fund_cache:hit:` tag), the LKG restore.
2. **The value of record.** After every source has spoken (after the LKG block, before the phase-BB sanity and the
   scoring), `_fund_of_record_pass` keeps per symbol and field `[value, source, time]`:
   - a source adopts the record when no live record exists (younger than `TFB_FUND_OF_RECORD_TTL_D`, default 10
     days), or when its rank is at least the record's: yahoo 2 (the designed primary) over eodhd 1;
   - a lower-ranked source, or a copy (fund cache, LKG restore, snapshot), never adopts it: it is compared with it.
     Margins are compared in points through their unit receipts (within half a point), the growth rate within 0.005
     or 2%, debt to equity within 5%, EPS and amounts within 2%.
3. **The tag.** A field that differs from a higher-ranked live record is named on the row:
   `fund_of_record:observe:revenue_ttm@eodhd~yahoo+gross_margin@cache~yahoo` (field @ the source that filled it today
   ~ the source of the record). The tag rides the warnings column into the archive.
4. **The store.** Per worker, written through to Redis on the fund-LKG client when that layer is on
   (`TFB_ENGINE_FUND_LKG_REDIS`); without it the records live in memory and restart with each deploy. A failure of the
   store never fails a row.

## How to read it once it runs

After the deploy with `TFB_FUND_OF_RECORD=observe`, the archive's warnings column answers, per day and field: how many
rows carry a figure that differs from the value of record, and from which source pair. That count is the size of the
next step: an enforce mode that serves the value of record (with its unit receipt) in place of the switched figure.

## Checks

| Check | Result |
|---|---|
| tests/test_de_fund_of_record_v5166.py | new, 59 passed (the real quote factory with fake providers included) |
| The 65 test files that touch the engine | 1,803 passed, 11 skipped |
| The 39 test files that read `ci.yml` | 985 passed, 2 skipped |
| Hand mutants | 27 of 27 caught |
| ruff `E9,F63,F7,F82`; `py_compile` | clean |
| `scripts/audit_repository_workflows.py` | errors=0 warnings=0 |

Mutants caught: the switch's words, the TTL (default, floor), margins read raw, each tolerance (margins, growth,
debt to equity, EPS, amounts), the TTL edge, a same-rank update, a copy seeding a record, the ranks swapped, a label
overwritten, a snapshot taken for EODHD, the fund-cache label, a held value written to the record, the tag separator,
the Redis TTL, an unknown source accepted from Redis, the size cap, the missing Yahoo label in the factory, the switch
ignored in the factory, the version, the adopted count, each margin field.

Seven older test files pin the engine version exactly; their pins move from 5.165.0 to 5.166.0.

## Owner steps

1. Merge the pull request.
2. On the Render web service: set `TFB_FUND_OF_RECORD=observe`, then deploy (Save, rebuild and deploy).
3. Rollback: remove the variable (or set `off`) and deploy; or revert the commit.

## Files

| File | Change |
|---|---|
| core/data_engine_v2.py | 5.165.0 -> 5.166.0: the helpers, the factory labels and the observe pass, the WHY block |
| tests/test_de_fund_of_record_v5166.py | new, 59 tests |
| seven engine test files | the exact version pin: 5.166.0 |
| scripts/verify_deployment.py | the pin: data_engine_v2 5.166.0 |
| .github/workflows/ci.yml | 1.1.134: the new test file in the heavy job |
| docs/evidence/ (this sheet) | new |
