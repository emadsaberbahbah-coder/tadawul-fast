# Commit sheet · research news conventions 1.0.0 (frozen)

Date: 18 Dec 2026. Branch `claude/research-news-conventions`, commit 3e02780cd3120a66937747477ed8d13b0c802642.

## What this adds

| File | SHA-256 |
|---|---|
| `config/research_news_v1.json` 1.0.0 | `f30916a85ef038095e896d3b391ed21910d902c03df139254548ba0cd42dc56f` |
| `config/research_news_sources_v1.json` 1.0.0 | `ed08a50b3eefd538b3ec4b3145900bb294fcb061becd4db556ae5f535a242ddd` |

The owner asked on 18 Dec 2026 at 18:31 Riyadh for news on every symbol and from every possible source: newspapers, magazines, podcasts, posts, banks, official and unofficial. He also asked for learning that improves daily.

Baseline measured the same day: `symbol_news` held about 100–114 symbols a session, from 4–7 domains. It covered a core set of at most 200 names and none of the three December movers.

No code reads these files. Nothing changes a page, score, rank, recommendation, order, size, cash or holding.

## Review

ChatGPT ruled FREEZE WITH AMENDMENTS on the proposal, with N1–N9 and Q1–Q5. The two files were written exactly as ruled. ChatGPT then gave FREEZE CONFIRMED for both SHA-256 values at the commit above:
- strict JSON validation passed;
- the catalyst conventions are unchanged;
- the registry holds 17 unique sources: 3 approved, 7 pending and 7 on hold;
- all 14 inactive sources are disabled.

## Binding implementation interpretations

ChatGPT gave these with the freeze. They are recorded here without changing either frozen JSON.

- **N1:** Full C7 applies: at least 30 independent actionable episodes, an identical baseline net of costs, and controls for issuer and calendar dependence. News keeps its separate hypothesis family.
- **N2:** News availability = found / (found + none_found). Partial collections enter neither side. A zero denominator gives "unavailable".
- **N3:** The 13 null terms URLs are acceptable only while those sources stay disabled. Every activated source needs its terms URL and reviewed permissions before collection. BLS automation must respect its access restrictions and identify the collector.
- **N4:** The item fields are minimum requirements. Across the seven tables, also keep permitted titles, language, source tags, matched entities, the matching method and version, the cluster id and the permitted-content hash.
- **N6:** External AI permission stays subject to every privacy restriction. Registry approval alone never authorises sending holdings, credentials or restricted content.
- **N8:** Enough capacity is reserved for the independent all-name sweep before any of the news allocation is spent on frequent general-feed polling.

## Next

ChatGPT authorised N9 step 2, the all-name EODHD news collector, under these conditions:
- pin both frozen hashes;
- keep `metadata_only`;
- discard article bodies before persistence;
- publish the operational scorecard privately;
- keep predictive measurement behind its own protocol.
