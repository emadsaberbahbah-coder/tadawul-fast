# Commit sheet — research news collector 1.0.0 (news programme N9 step 2)

Date: 18 December 2026
Script: `scripts/research_news.py` 1.0.0
Workflow: `.github/workflows/research_news.yml` 1.0.0 (23:17 UTC daily; `TFB_RESEARCH_NEWS` on by default)
Conventions bound by SHA-256:

| File | Version | SHA-256 |
|---|---|---|
| `config/research_news_v1.json` | 1.0.0 | `f30916a85ef038095e896d3b391ed21910d902c03df139254548ba0cd42dc56f` |
| `config/research_news_sources_v1.json` | 1.0.0 | `ed08a50b3eefd538b3ec4b3145900bb294fcb061becd4db556ae5f535a242ddd` |

## What it does

1. Refuses to run unless both frozen files match their pins and the registry entry `eodhd_news` is `approved` with
   `retention_mode = metadata_only`.
2. Binds the eligible list before any request is made (N2). The list is the newest research names list, US common
   stocks of tier 1 that are not delisted: 5,821 names in list `rl-20261217T072551Z-d20c92bb`. The list id and
   the SHA-256 of the sorted names are stored in the run row.
3. Reads the provider's own usage counter first. The news ceiling is 10% of the verified daily allowance, and the
   provider's total is never taken above 90% of the allowance (N8). The sweep is planned first. A name the budget
   cannot reach is recorded as `budget_skipped`, never dropped without a record.
4. Asks the provider's news for each bound name for the window from the run's UTC date − 1 to that date. A full
   page (100) is followed, up to 5 pages. A fifth full page gives `partial`. A retry or a further page uses budget
   left after the planned first requests; without that budget the name is `failed` or `partial`.
5. Accepts an answer only through the reviewed consensus path: a complete HTTP 200, the strict decode, and the
   credential scan.
6. Keeps metadata only. Each item keeps only the permitted fields, so the `content` field (the full article)
   leaves memory with the answer. Publisher links are never followed. The provider's sentiment is kept apart as
   given (N6).
7. Writes seven append-only tables in this order: sources, fetches, items, matches, clusters, coverage. Each is
   read back and compared with what was kept (row count and digest). Only then is `research_news_runs` written,
   and it is read back too.

## Rows

- **Item.** The stable `item_id` is the SHA-256 of the source id and the canonical URL. The canonical URL lower-cases
  the scheme and host and drops the fragment and `utm_*` parameters. The `revision_id` is the SHA-256 of the
  retained fields. A revision stored in the last 7 days is not stored again.
- **Match.** One row per provider `.US` tag, with method `provider_tag` and matcher `provider-tag-1`. `in_bound`
  says whether the tag is in the bound list. Tags on other venues are not matched.
- **Cluster.** The SHA-256 of the normalised title, version `title-1`.
- **Coverage.** One row per bound name with one of `found | none_found | partial | failed | budget_skipped |
  rights_blocked`. Only `found` and `none_found` count as covered (binding N2).
- **Run.** The bound list id and its SHA-256, the budget (allowance, used before, ceiling, room, planned names,
  calls spent), the report with the private operational scorecard (N7), and the digests of the six other tables as
  read back.

## Operational scorecard (private, N7)

The scorecard is kept in the run row only:

- statuses;
- collection coverage: (found + none_found) / bound;
- news availability: found / (found + none_found) (binding N2);
- latency from published to first seen: median, p90, and the count of unknown times;
- items returned, new revisions and the duplicate rate;
- the fetch failure rate.

There is no predictive measure. Predictive measurement stays behind its own protocol (N1: full C7).

## Public surface

The log, the step summary and the uploaded report hold counts only. They show no symbol, no title, no link and no
key. A stop prints its own message or the exception's type, and the file and line.

## Tests

`tests/test_research_news.py` has 37 tests, all synthetic, with no network and no BigQuery:

- W0: the pins, each on its own, and the registry entry;
- W1: items, with the article body never kept;
- W2: pages and statuses;
- W3: the budget;
- W4: the bound list;
- W5: the whole run, read-back failures in each table, known revisions, no write, off, and the read guards.

Mutation check: 35 guards removed one at a time, and 34 were caught. The survivor is the row-count comparison on
read-back. It is layered behind the digest comparison, which any dropped or added row also changes.

## Not done here

- No score, page, decision or AI classification (Q5).
- No other source: wires and social sources stay pending or on hold in the registry.
- No predictive claim.
