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

## Review of e7ddcf14 (ChatGPT): HOLD R1–R8, fixed

The reviewer's regression file `tests/test_research_feeds_review_e7ddcf14.py` (SHA-256 `bd2717d0fd606cda50dc5d3611392cca9d34cde9948af78580149c17d7efc180`) is added unchanged. It had 34 failing tests and 7 passing controls; all 41 now pass.

| Ruling | Fix |
|---|---|
| R1, retention | Each source's registry `retained_fields` is applied before persistence and before the revision hash: <ul><li>BIS press keeps no speech fields, and BLS keeps no categories;</li><li>`cb:` fields are read only outside the description, so markup there is never metadata;</li><li>an item naming a third party's copyright (raw_permitted sources) is excluded, and that fetch's body is not kept for replay. A new coverage column, `excluded`, counts such items.</li></ul> |
| R2, cooldowns | 429s go to a new append-only table, `research_feed_cooldowns`, written in every mode (validate-only included). A long Retry-After is honoured; the only bound is 366 days, against overflow. |
| R3, robots.txt | <ul><li>A UTF-8 signature is ignored.</li><li>An HTML page is malformed, so it blocks.</li><li>Percent-encodings of unreserved characters are decoded; every other encoding is kept, so an encoded `/` is never a separator.</li></ul> |
| R4, XML and isolation | <ul><li>Expat pre-scans in the document's own encoding (UTF-16 included) and refuses any DOCTYPE, entity declaration or external reference.</li><li>Unknown encodings, malformed links and out-of-range instants stay local to their item or endpoint.</li><li>Any unexpected processing error fails only its endpoint.</li></ul> |
| R5, timing and requests | <ul><li>A validation dated after the run does not qualify.</li><li>A response validated in the run is reused for collection, so each endpoint gets one GET a sweep: 17 requests with 4 hosts.</li></ul> |
| R6, identity | <ul><li>Atom `updated` is never publication.</li><li>A link-level `xml:base` is honoured.</li><li>BLS keys require a real calendar day.</li><li>Native ids are counted over the whole fetch, rejected entries included.</li><li>BIS reference periods are whole and real: a day is never cut to a month, and `2026-13` is refused.</li></ul> |
| R7, continuity | <ul><li>A gap is judged against the exact revisions the predecessor received.</li><li>Predecessors are searched without a row limit or a cap on origins.</li></ul> |
| R8, integrity | <ul><li>The stored `manifest_sha256` is compared on read-back.</li><li>Every evidence table is read back even when empty.</li><li>An origin verifies only when its registry version approved every endpoint it recorded, and every validation it relied on exists once, verifies, matches the endpoint and registry, and passed for each collected endpoint. A collected endpoint without a validation fails.</li></ul> |

- Three further isolated tests (F11) close the survivors of the new guards: an unexpected processing error, the registry authorising the endpoints, and a passed validation.
- Feed tests: 106 pass (65 own and 41 review). Mutations of the new guards: 32 checked, all killed or equivalent. The one equivalent case is loading an empty table.

## Review of a6851b26 (ChatGPT): HOLD R1–R8, fixed

The reviewer's second regression file `tests/test_research_feeds_review_a6851b26.py` (SHA-256 `d8dc52db8bd4b43ac6ec493f901c4210c5f9c8a3ef23c8484f54a9574c407d98`) is added unchanged. It had 18 failing tests and 9 passing; all 27 now pass.

| Ruling | Fix |
|---|---|
| R1, retention | <ul><li>A body is attached only after the WHOLE response is screened (rejected entries and Atom `rights` included), and only when nothing was excluded.</li><li>A response fetched before a later host cooldown is still screened before its bytes may be kept.</li><li>Every item from a fetch whose bytes are not kept has `replayable=false`.</li><li>An Atom entry with third-party `rights` is excluded.</li><li>`cb:` fields ignore `content` and `summary` as well.</li></ul> |
| R2, cooldowns | <ul><li>Each 429 is written to `research_feed_cooldowns` at once and read back. This happens in every mode, dry runs included, because the table is operational. A later validation, collection or publication failure cannot lose it.</li><li>The deadline is never shortened: past the representable range it is the last representable instant.</li></ul> |
| R3, robots specificity | Specificity is measured on the normalised pattern, the same octets that are matched. |
| R4, isolation | <ul><li>Validation isolates its own processing failures.</li><li>An RSS date representable locally but not in UTC is not placed in time, and the item stays.</li></ul> |
| R5, first-seen | `first_seen_at` is the earliest receipt of the revision anywhere in the run. |
| R6, Atom base | An explicit `xml:base` that cannot be resolved leaves its links unresolved, never inheriting the outer base. |
| R7, continuity | A predecessor revision's date is used only from a holder run that verifies. A vanished revision whose date cannot be proven makes the window `gap_possible`. |
| R8, publication | <ul><li>A duplicated validation id is not a verified validation, so the endpoint is revalidated.</li><li>Before anything is published, every validation the run relies on must exist once, verify and, for a collected endpoint, have passed. Otherwise nothing is published.</li></ul> |

- Six isolated F12 tests close the survivors: an unrepresentable wait, a UTC-overflow date, Atom rights, a duplicated id being revalidated, publication refusing a non-unique validation, and a host that cools during collection not being asked again in that sweep.
- One redundant branch was removed: it repeated the cooldown check that the start of the same loop iteration already makes.
- Feed tests: 139 pass (71 own and 68 review). Mutations of the new guards: 19 checked; all killed except the defensive "collected without a validation" check, which is unreachable and kept.

## Review of a2b1d346 (ChatGPT): HOLD R1, R6, R7, R8, fixed

R2–R5 were cleared and Codex thread 4983621326 was resolved by agreement. The reviewer's third regression file `tests/test_research_feeds_review_a2b1d346.py` (SHA-256 `4715521c5ec16b00adf8cadc827401221c65ca50d411ecd98003b913c3d26832`) is added unchanged. It had 10 failing tests and 12 passing; all 22 now pass.

| Ruling | Fix |
|---|---|
| R1, retention | The whole response is screened as a decoded XML tree, in the document's own encoding and with character references expanded. The screen covers every element's text and tail, every attribute value, comments and processing instructions. `&#169;` and `&#xA9;` in a rejected entry now keep the bytes out. A UTF-8 `é` no longer looks like a `©` byte. A body the pre-scan refuses, one over the size limit, or one that is not well-formed is never kept. |
| R6, Atom identity | Before `urljoin`, an address that states a scheme, or a network-path reference (`//x`), must carry its own host. Without one it cannot borrow the base's host: `https:///x`, `https:/x`, `https://` and `///x` resolve to nothing, as an `xml:base` or an `href`. The result must be HTTP(S) with a host. |
| R7, continuity | A vanished item is an ordinary roll-off only when a verified holder proves it older than this fetch's oldest stated item. Each of these makes the window `gap_possible`: a vanished revision without a stated date, one with no verified holder date, one no older than the oldest current item, and any vanished item when this fetch states no date at all. When nothing vanished, nothing is compared. |
| R8, validation precedence | For each endpoint, the newest validation row is found first, over every row with a readable time. That row decides only if it verifies and its id is unique. Otherwise the endpoint is validated afresh, so a newer failed, duplicated or tampered row never revives an older pass. |

Own F13 tests cover:
- markers in comments, processing instructions and attributes;
- clean UTF-8 and UTF-16 bodies;
- a table of addresses, including `mailto:`, `ftp:`, a hostless base and an upper-case scheme;
- a forged newer row;
- a body the pre-scan refuses, and one over the size limit;
- a direct test of every `_missing` case.

Results:
- Feed tests: 179 pass (89 own, 90 review).
- 17 mutations of the round-3 guards were checked, and all are killed.

## Review of 6b6cdff1 (ChatGPT): HOLD on R1, fixed

R6, R7 and R8 were cleared. The reviewer's fourth regression file `tests/test_research_feeds_review_6b6cdff1.py` (SHA-256 `16959a709d473ef542df5fa1c4c8a8488a09d44d59aa0f833a431a9a7cf3e5ab`) is added unchanged. It had 8 failing tests and 8 passing; all 16 now pass.

R1 needed one more fix. A comment or processing instruction placed before or after the root element is not part of the tree, so the screen missed it. `body_restricted()` now reads every comment and PI in the document as `ET.iterparse` events, whether it sits before, inside or after the root. It then screens the decoded tree as before.

Results:
- Feed tests: 195 pass (89 own and 106 review).
- Mutations of the new screen were checked. One defensive branch could never be reached, so it was removed; every other mutation is killed.
