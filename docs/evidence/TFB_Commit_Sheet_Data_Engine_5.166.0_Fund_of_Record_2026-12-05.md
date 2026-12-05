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
   added a `fund_cache:hit:` tag), the LKG restore. The provider's label is read right after the provider loop;
   whatever the history and snapshot fallbacks fill after that is a copy. A field that goes missing (the sentry's
   quarantine) loses its label, so a later refill carries the refilling pass's label.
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

## Codex review of the pull request, checked and fixed

Two automated findings (P2), both confirmed on the code; a third case of the same kind found while checking them.

| Finding | Checked | Fix |
|---|---|---|
| A snapshot filling an unpriced provider shell is labeled as the live provider | Confirmed. When every quote attempt is unpriced, the factory keeps the last provider's shell, and a canonical shell carries `data_provider` (it is a canonical field). The snapshot fallback keeps a live provider's name (v5.109.0 AU-2a relabels only a row no provider claimed), and the first label was read after that fill: the snapshot's copied figures were labeled eodhd or yahoo and could seed a record or refresh an old one. | The provider label is read right after the provider loop, before the fallbacks; what the history and snapshot fallbacks fill is labeled a copy. |
| A margin the sentry quarantines and the LKG restore refills keeps the first source's label | Confirmed. In enforce the sentry sets `profit_margin` to None; the LKG restore then fills it from the cache, and "a field keeps its first label" attributed the cached figure to Yahoo or EODHD, which would adopt it as a fresh live record. | A field found missing loses its label, and the factory takes the labels once more right after the sentry: an LKG refill is labeled `lkg` (a copy). The sentry's in-place scale repair keeps the field present, so the repaired figure stays with its source. |
| Found while checking: the bar-age failover renames `data_provider` | With `TFB_GATE_PROVIDER_BAR_AGE` and `TFB_BAR_AGE_FAILOVER` on, the failover copies only the price fields from another provider but sets `data_provider` to it, so EODHD's figures could have been labeled yahoo. | The same fix: the label is read before the failover. |

Tests added on the real factory (F10): the snapshot copy seeds no record and does not refresh a nine-day-old one
(`gross_margin@copy~eodhd`); with the failover renaming the provider, EODHD's figures are still compared with Yahoo's
record (`revenue_ttm@eodhd~yahoo...`); a quarantined and refilled margin is compared, not adopted
(`profit_margin@lkg~yahoo`). Five hand mutants of the fixes are caught by the behaviour tests alone.

## How to read it once it runs

After the deploy with `TFB_FUND_OF_RECORD=observe`, the archive's warnings column answers, per day and field: how many
rows carry a figure that differs from the value of record, and from which source pair. That count is the size of the
next step: an enforce mode that serves the value of record (with its unit receipt) in place of the switched figure.

## Checks

| Check | Result |
|---|---|
| tests/test_de_fund_of_record_v5166.py | new, 62 passed (the real quote factory with fake providers included) |
| The 65 test files that touch the engine | 1,806 passed, 11 skipped (after the review fixes) |
| The 39 test files that read `ci.yml` | 985 passed, 2 skipped |
| Hand mutants | 27 of 27 caught; after the review fixes 5 of 5 more |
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
| tests/test_de_fund_of_record_v5166.py | new, 62 tests |
| seven engine test files | the exact version pin: 5.166.0 |
| scripts/verify_deployment.py | the pin: data_engine_v2 5.166.0 |
| .github/workflows/ci.yml | 1.1.134: the new test file in the heavy job |
| docs/evidence/ (this sheet) | new |
