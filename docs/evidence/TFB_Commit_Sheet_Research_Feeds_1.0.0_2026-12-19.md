# Commit sheet: research_feeds 1.0.0 (official T1 feeds)

Date: 19 Dec 2026 (UTC). Branch `claude/research-feeds-1.0.0`. Research data only: nothing here matches a symbol, scores, ranks, trades or changes a page (P7).

## What the owner asked

On 18 Dec the owner asked for news from every kind of source, "official and nonofficial", and for daily learning. Registry 1.1.0 (#1308) approved thirteen official endpoints. This script collects them.

| Source | Endpoints | Format (verified 19 Dec) | Retention |
|---|---|---|---|
| federal_reserve_board | press_monetary, press_enforcement, speeches_and_testimony | RSS 2.0; the guid is the release URL | raw_permitted |
| bis_press | all_pressrels.rss | RSS 1.0 (RDF); the id is rdf:about | metadata_only |
| bis_cb_speeches | cbspeeches.rss | RSS 1.0 with `cb:` (institution, speaker, occurrence date) | metadata_only |
| bis_statistics | data.bis.org/feed.xml | RSS 2.0; the guid is a topic page repeated across releases | metadata_only |
| bls | bls_latest (RSS 2.0, one rolling item without a guid), empsit, cpi, ppi, jolts, eci, prod2 | Atom; the entry id and the archive link are release-specific | raw_permitted |

## Design rulings (ChatGPT, 19 Dec 2026): FREEZE WITH AMENDMENTS

**P1, validation**
- Validations go to `research_feed_validation`: append-only, separate from the registry, each row with its own SHA-256 and read back.
- Each row binds: registry hash, source, exact endpoint, final URL, status, content type, response hash, bytes, transport completeness, format, item count, newest and oldest dates, parser version, User-Agent token, robots status, hash, decision and rule, and the failure reason.
- An endpoint is collected only when its latest *verified* validation under the current registry passed within seven days.
- A later failed validation suspends the endpoint at once.
- A run revalidates an endpoint whose validation is six days old.
- `--validate` validates only.

**P2, robots.txt**
- Matching is this script's own RFC 9309 matcher, not `urllib.robotparser`. Every group naming `TFBFeed` is combined (else every `*` group); the longest pattern wins; allow wins a tie; `*` and `$` are supported; `/robots.txt` itself is always allowed.
- The HTTP policy:

| robots.txt answer | Decision |
|---|---|
| 200 | apply the rules |
| 404 or 410 | no restrictions |
| 401 or 403 | block |
| other 4xx | block pending review |
| 429 | suspend the host and honour Retry-After |
| 3xx | not followed; block |
| 5xx, network failure, malformed, over 512 KB | block |

- Host cooldowns persist across runs (read from the recorded fetches and validations).

**P3, continuity.** The coverage table records three facts per endpoint:
- `fetch_complete`;
- `overlap_observed`: identities shared with the predecessor's snapshot, where the predecessor is the latest run whose evidence verifies;
- `window_complete`: never asserted in 1.0.0, because no publisher guarantees completeness.

The window status is one of:
- `partial_no_predecessor`;
- `unproven`: overlap, and nothing newer than this fetch's oldest item is missing;
- `gap_possible`: no overlap, or a predecessor item no older than this fetch's oldest item has vanished. This is the "pinned old item" case.

Rows are append-only, so a gap is never cleared later.

**P4, schedule**
- Every three hours at minute 17; concurrency group `tfb-feeds`, never cancelled.
- At most one request a second.
- The slot, the previous run and missed sweeps are recorded.
- Scheduled runs are skipped until `TFB_FEED_USER_AGENT` is set.

**P5, identity**
- `item_id` is the source plus a native id that is present and unique in the fetch, or a release-specific fallback (native id, link, stated date, title).
  - `bis_statistics` always uses the fallback, because its guid is a topic page.
- `revision_id` covers the permitted substantive fields only, never a collection time. A correction is a new revision of the same item.
- `announcement_key` is "authority|type|period" or a validated release id; ambiguous associations stay NULL:
  - Board: the release URL.
  - BIS: rdf:about.
  - BIS statistics: category and the reference period in the title.
  - BLS: only when the entry id and the archive link agree (`bls|cpi|2026-12-10`).
  - `bls_latest`: unresolved.
- `receipt_id` is run, endpoint, item and occurrence.
- GUIDs are opaque, Atom ids keep their case, and relative links are resolved. Nothing is inferred from entry order. A date without a zone is not placed in time.

**P6, tables.** Six append-only tables. Each is read back and compared before the run row is written last: `research_feed_validation`, `research_feed_fetches`, `research_feed_items`, `research_feed_receipts`, `research_feed_coverage`, `research_feed_runs`.
- raw_permitted feed bodies are kept (gzip, base64), with `replayable=true`.
- metadata_only sources keep the permitted fields and the response hash only, with `replayable=false`. Their descriptions never leave memory.
- A known revision is not stored again when an origin run verifies whole; otherwise it is stored again (recovered).
- A run's registry must be a version in `REGISTRY_HISTORY`.

**P8, User-Agent**
- The repository Variable `TFB_FEED_USER_AGENT` must have the form `TFBFeed/<version> (<name> <e-mail>)`. Without it, there is no network access.
- The contact never reaches a row, the report or the log.

**From the #1308 review**
- One UTC instant (`started`) decides the registry permission (`review_by`), validation freshness and the slot.
- The current registry is parsed from the exact bytes hashed.

## Fetching

- Requests use one GET, with completeness proven as in the reviewed EDGAR fetch:
  - identity: exactly one matching Content-Length;
  - gzip: one whole member, by length or a completed chunked transfer.
- Redirects are never followed (`final_url` is always the requested URL).
- XML is bounded: any DTD or entity declaration is refused, and the size is capped. Only RSS 2.0, RSS 1.0 and Atom are accepted; anything else fails explicitly.

## Tests

`tests/test_research_feeds.py` has 62 tests.

| Group | What the tests cover |
|---|---|
| F0, pins | the 13 endpoints, the deployment list, CI and the workflow |
| F0, columns | no GoogleSQL reserved words |
| F1, User-Agent | six bad User-Agents read nothing; the contact never leaks |
| F2, robots matching | the four reproduced robotparser errors and 9 further RFC cases |
| F2, robots HTTP | 13 answers of the HTTP policy |
| F2, robots in use | a block at validation; a block at collection; an oversized file |
| F3, cooldown | robots 429 cools the host across runs; a feed 429 |
| F4, validation | first, read back; revalidation at six days; a failed revalidation suspends; validate-only; tampered, stale and superseded validations |
| F5, bad answers | malformed XML, DTD, unsupported format, broken framing, a 301 not followed, truncated gzip |
| F6, identity | repeated guid; lone guid; consecutive CPI releases on one URL; id and link disagree; `bls_latest`; duplicate guid; relative link and `rel="self"`; one announcement in two BLS feeds; a corrected item |
| F7, retention | metadata-only leakage (ZZLEAK) absent everywhere; raw bodies kept |
| F8, continuity | partial, unproven, pinned old item, and no-overlap states |
| F9, evidence | known revisions; damaged history recovered; failed item read-back; run-row read-back; whole-origin verification |
| F10, timing | review_by across midnight under one instant; slots and missed sweeps; the off switch |

- All research suites pass: 1,373 tests. The workflow and pin suites pass: 435 tests. The known sandbox-only `libsmoke` failure is unrelated.
- Mutations: 30 checked, 27 killed. Two survivors were closed with tests, and one was dead code, now removed.
- Lint is clean. Workflow audit: errors=0, warnings=0.

## Owner action after merge

Set the repository Variable `TFB_FEED_USER_AGENT` (Settings, Secrets and variables, Actions, Variables). Until then, nothing runs.

## Not in this change

- No symbol matching, scoring or prediction (P7).
- No publisher feeds: they stay pending until each is approved under Q4.
- No live-system change and no workflow dispatch.
