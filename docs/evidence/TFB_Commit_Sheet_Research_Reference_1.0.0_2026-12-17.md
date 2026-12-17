# Commit sheet - the research reference series (research_reference 1.0.0)

Date: 2026-12-17. Request: the owner, 17 Dec 2026 13:44 Riyadh: what is agreed with ChatGPT is built. ChatGPT's C1 rulings of the same day: step 2 of the build order (the bill series and the split events) in parallel with the reconciliation's corrections; the Treasury itself is the primary bill source and the provider an independent cross-check; split events approved as proposed.

## Why

The research registry's cash rule is the US Treasury 4-week bill's coupon-equivalent (investment) yield, the last quote on or before each formation date, and `before_the_run` says the bill series is archived with its source and date. Its dollar volume is price as traded times shares as traded; the provider's volume is reported adjusted for later splits (not on every split - see the reconciliation's findings), so the documented split events are needed. Without both, the first return calculation stays blocked.

Data only. Nothing here ranks a name, computes a factor or a return, or tests a rule. Nothing live reads these tables.

## What this adds

| File | What it is |
|---|---|
| `config/research_reference_v1.json` 1.0.0 | Bills from 2002, the Treasury first and primary, the provider second; splits from 1990; the run's limits. |
| `scripts/research_reference.py` 1.0.0 | The collector: a year a request for each bill source, a name a request for splits. Resumes. |
| `.github/workflows/research_reference.yml` 1.0.0 | Twice a day from 18 to 31 Dec 2026 (03:41 and 15:41 UTC, between the bars collector's runs), and the final split sweep on 1 Jan 2027 at 02:41 UTC; every other date closed by the first step. A manual run loads nothing unless write is ticked. |
| `tests/test_research_reference.py` | 70 tests (F1 to F16), invented symbols only; every correction's mutations caught but one equivalent. |
| `scripts/verify_deployment.py` | Pin `("research_reference", "1.0.0")`. |
| `.github/workflows/ci.yml` 1.1.179 | Runs the new test file. |

## Tables (BigQuery, research only, append-only)

- `research_reference_raw`: every attempt of every page exactly as it arrived - the original bytes (base64), their SHA-256 and size, the HTTP status, page and attempt numbers, outcome, and the address asked without the key. Failed and rejected attempts are kept too.
- `research_bill_rates`: one row a source, date and tenor of an accepted answer - bank discount, coupon equivalent, the source's averages where given, maturity and CUSIP, as given.
- `research_split_events`: one row a split of an accepted answer - the ratio text, and its two numbers read as new shares / old shares. No factor is derived here.
- `research_reference_fetches`: one row a request, written last so that it makes its rows count: part, key, status, attempts, rows kept, problems found, first and last date, pages, the address and the answer's SHA-256 (one page: its SHA-256; several: the SHA-256 of their SHA-256s, one a line, in page order).

A key's rows are those of its latest `ok` fetch - the rule of the research history.

## What is accepted (ChatGPT's corrections, 17 Dec)

1. Year and layout. A bill answer is `ok` only when every day is in the year asked, days and tenors are unique, every rate is a number or absent, and at least one 4-week coupon equivalent is usable. For the Treasury each entry needs an explicit `INDEX_DATE`, agreeing with `QUOTE_DATE` where one is given. The element names are the ones ChatGPT read on the live feed (entry of 2 Jan 2003): `INDEX_DATE`, `QUOTE_DATE`, `ROUND_B1_CLOSE_4WK_2` (discount), `ROUND_B1_YIELD_4WK_2` (coupon equivalent), `MATURITY_DATE_4WK`, `CUSIP_4WK`, `CS_4WK_CLOSE_AVG`, `CS_4WK_YIELD_AVG`. The registered cash series is `INDEX_DATE` with `ROUND_B1_YIELD_4WK_2`, never the average (on 31 Dec 2003: 0.90 daily against 0.85 average - a test). Anything else is `unreadable`, stores no rate, and is read again: an unknown layout never becomes a rate.
2. Splits. An empty list is `ok` with no event; the provider's 404 is `no_data`; an answer that is not a list is `unreadable` and read again; a malformed event or two events on one day makes the answer `quarantined` - kept raw, no event stored, finished, and listed for review.
3. Raw evidence. Bytes are kept as they arrived, per page and per attempt, and decoded as strict UTF-8 only to parse: an answer that is not UTF-8 is `unreadable`, never repaired. Pages are never joined.
4. Budget and schedule. The provider's day is checked for the requests the run plans (provider bill years and split names); every attempt to the provider, a retry included, then uses one, and the run stops when they are used. The Treasury is not the provider and is not counted. A final split sweep runs on 1 Jan 2027 at 02:41 UTC, after the bars collector's last December run.

## The recheck (ChatGPT, 17 Dec), four more corrections

5. Pages and budget: the day is checked for two pages a provider bill year plus one request a split name, so a year of 1,001 rows is approved and read whole. `next` is followed until it is empty; a year cut between pages by the budget keeps what arrived as a failed fetch and is read again.
6. Raw evidence: every attempt carries its own address and its own time of arrival.
7. Ambiguity: an entry that gives a recognised element twice (two daily yields, 1.18 and 9.99), pages that state different totals, and `next` links that do not match the pages given all keep no rate.
8. The final sweep: on 1 Jan 2027 the run is `--part splits --write --final`; afterwards no name whose bars count may be left without a finished splits fetch, or the run fails. A reader never falls back to an older `ok` splits fetch when the latest finished one is quarantined or `no_data`.

## The second recheck (ChatGPT, 17 Dec), three more corrections

9. Pagination: `links.next` is validated, never read as a yes or no and never followed. It must be the bill-rates address of the year asked with a whole-number `page[offset]` equal to where the rows given end; the next request is rebuilt against the trusted address with that offset. ChatGPT's page advertising offset 1 after 1,000 rows, a link elsewhere, another year, a fractional or boolean total (`total=1.9` with one row), missing meta and malformed links all make the year unreadable. A page shorter than the limit is followed from where it ends.
10. Budget: when the planned requests are used, the provider's live budget is asked again for ten more, then one (at most thirty times a run, `refill_requests` and `refill_checks` in the config), so a year of three pages is read whole; the run stops when the day has no room.
11. Treasury completeness: every Atom entry must hold exactly one properties block, each entry must be in the year asked before empty tenors are passed over, and no properties block may sit outside an entry. ChatGPT's valid 2024 entry beside an empty entry, or beside a 2025 entry of nulls, keeps no rate.

70 tests; mutations of every new check caught (two first survived and got tests: the advertised offset of a short page, and links without `next`).

The provider's bill rates are a separate delivery channel of the same official Treasury data: a cross-check of delivery, not an independent measurement.

## How a run resumes

- Bills: a year is done for a source once it has an `ok` fetch made more than ten days after the year ended. Until then (this year included) every run reads it again.
- Splits: a name is done once it has an `ok`, `no_data` or `quarantined` splits fetch made after its latest `ok` bars fetch.
- A run stops when its minutes are used, when the provider's budget is used, or when requests keep failing (after keeping what it read).

## Not done here (the acceptance record's work)

The comparison of every formation-date Treasury quote with the provider's, the one-basis-point investigation, the ten-day freshness check, the split-event reconciliation (three sessions, compatible ratios, a unique match) and the volume convention per split.

## Rollback

Repository Variable `TFB_RESEARCH_REFERENCE=off` stops it reading anything. Nothing else reads its tables.
