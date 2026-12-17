# Commit sheet: score_v6_capture 1.0.9, the table specs, 18 Dec 2026

## What failed

The 17 Dec 16:33 UTC scheduled run of `🧪 Score v6 Capture` (run 50102314600) was the daily dry run before window 1. It read every input:
- the snapshot: 7,503 listed;
- bars: 7,503 read;
- fundamentals: 5,995 read, 6 failed;
- funnel: 1,337 eligible, 1,142 scored.

It then stopped on its first write:

```
stopped: ValueError: not enough values to unpack (expected 4, got 2)
at archive_symbol_deep.py:749 ensure_table < score_v6_capture.py:571 ensure_tables
```

`archive_symbol_deep.ensure_table` unpacks four parts from a spec: schema, partition field, clustering, description. The three v6 table specs gave two. The test suite replaced `ensure_table` with a stand-in, so it never ran the real helper.

## Why it matters

Window 1 forms at the close of 31 Dec 2026. A capture that cannot create its tables cannot be stored, so the first formation of the v6 shadow test would have been lost.

## The change

- `TABLES` in `scripts/score_v6_capture.py` now gives each table four parts. The clustering follows the January test's tables:

  | Table | Clustering |
  |---|---|
  | attempts | `mode` |
  | raw | `capture_id`, `grp` |
  | names | `capture_id` |

- No table is partitioned. That is the layout 1.0.8 meant (`None`).
- Version 1.0.9. No rule, input, output, count or manifest field changes.

## Tests

K21 drives the real `ensure_table` against a stand-in of BigQuery's tables endpoint, for all three tables:
- the specs have four parts;
- the clustering fields exist in each schema;
- the tables are created with the asked layout;
- a second run finds them and accepts them.

Results:
- `tests/test_score_v6_capture.py`: 28 tests pass.
- The January test, v6 shadow and v6 protocol suites: 155 tests pass.

Two mutations were tried, and K21 caught both:
- one spec back to two parts;
- a clustering field renamed to one absent from the schema.

## Rollback

Revert the commit. The workflow's kill switch is unchanged: repository Variable `TFB_V6_CAPTURE=off`.
