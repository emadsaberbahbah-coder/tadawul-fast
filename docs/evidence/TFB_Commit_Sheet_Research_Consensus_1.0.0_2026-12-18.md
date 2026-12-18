# Commit sheet · research_consensus 1.0.0 (catalyst step 2: prospective consensus archiving)

Date: 18 Dec 2026. Branch `claude/research-consensus-archive`, based on PR #1302 (the frozen catalyst conventions).

## Why

`config/research_catalysts_v1.json` 1.0.0 (frozen) sets the rule for hypothesis E1 and ruling Q1. An earnings surprise counts only against a **provable** pre-release consensus: "our own archived snapshot captured before the earliest public earnings release". A report-date estimate alone is not enough, and consensus archiving "starts now, prospectively".

The provider's calendar always shows today's estimate, never what it showed before. Every day that is not archived is lost for good. For that reason this step comes before the EDGAR collector: filings can be fetched later, a past estimate cannot.

## What

`scripts/research_consensus.py` 1.0.0 pins the conventions by SHA-256 (`2488283627ac…`). Each run asks the provider's earnings calendar once, for report dates from the run's date in New York to that date plus `--days` (default 21, allowed 1–45).

An answer is accepted only if all of these hold:
- It is a complete HTTP 200: no Content-Range, and a Content-Length equal to the bytes read.
- It is UTF-8 JSON. NaN and Infinity are refused.
- Its top level is an object whose `from` and `to` are the window asked.
- It has an `earnings` list of objects.

Up to three attempts are made, and every attempt is recorded.

Three append-only tables:

| Table | Row | Content |
|---|---|---|
| `research_consensus_snapshots` | one per accepted answer | the bytes (gzip with mtime 0, then base64), SHA-256, length, the address without the key, the window, HTTP status, `retrieved_at` (the instant the last byte was read), record counts; day-partitioned on `retrieved_at` |
| `research_consensus_rows` | one per US record (code ends `.US`) | ordinal in the answer, every provider field as given, numbers as their exact JSON text, null as NULL; partitioned on `retrieved_at`, clustered by code |
| `research_consensus_runs` | one per run, written last | window, outcome (`recorded` or `refused: <reason>`), every attempt's status, the counts-only report and its SHA-256, the two tables' row counts and digests as read back, conventions SHA-256, version, commit, run id |

Order of writes and checks:
1. The snapshot and its rows are loaded first and read back. Their digests must equal what was kept, and the stored bytes must unpack to their own SHA-256 and length.
2. Only then is the run row loaded, and it is read back too.
3. A difference at any point leaves no run row.

A refused answer still writes a run row, with no snapshot, so collection failures are on record for the QA step (C6).

Records are counted, never repaired:
- **Malformed:** no code, a blank or padded code, or a report date that is not YYYY-MM-DD. These are kept only in the bytes.
- **Not a number:** a string or a structure where a number belongs. Stored as NULL.
- **Not text:** a number where text belongs. Stored as NULL.
- **Unknown fields, outside the window, duplicates:** kept and counted.

## Not done here

- Nothing decides whether a snapshot preceded a release. That needs the release's own time (the EDGAR acceptance of the 8-K, or the issuer's release) and belongs to the event study under the C7 protocol.
- No basis (GAAP or adjusted), fiscal period or currency is inferred.
- Nothing is ranked, no return is measured, and nothing live reads these tables.
- Logs and the report are counts only: no code, no estimate. The key never appears in an address, a row, a report or a log.
- Revenue estimates and analyst counts (the provider's earnings trends, a request per symbol) are not in 1.0.0. They wait for a cost check against the daily budget.

## Workflow

`.github/workflows/research_consensus.yml` 1.0.0.
- Runs every day at 03:17 UTC (after the day's after-market releases, before the next day's before-market ones) and at 19:17 UTC (before the same day's after-market releases).
- Makes one provider request per run.
- Armed with `TFB_RESEARCH_CONSENSUS` (default on; kill with the repository Variable set to off).
- A dispatch loads nothing unless write=true.
- `contents: read`. The counts-only report is uploaded as an artifact.

## Other files

| File | Change |
|---|---|
| `tests/test_research_consensus.py` | New: 50 tests (K0–K5). |
| `scripts/verify_deployment.py` | Pin `research_consensus 1.0.0`. |
| `ci.yml` | Header 1.1.197; runs the new test file. |

## Tests

- 50 new tests pass.
- 818 pass across the research, flag, pin and workflow-audit suites. The workflow audit reports 0 errors and 0 warnings.
- Every guard was removed in turn, and each removal failed a test. The 19 guards: window, Content-Length, Content-Range, status, NaN, number type, text type, malformed date, US filter, duplicates, outside-window count, read-back digest, stored-bytes check, run-row read-back, key-free address, New York date, retries, refused-run row, conventions pin.

## Review of f414424d (ChatGPT HOLD: R1, R2, R3)

ChatGPT's package `TFB_1303_f414424d_review.zip` (SHA-256 `df748a48dffed9e8a2ca982ec8d4eba15e4eb1512d4b21f57dce4c8743cbb34f`) is added unchanged as `tests/test_research_consensus_review_f414424d.py` (SHA-256 `0029b0b0…`). At f414424d it had 21 failing tests and 5 controls; all 26 pass now.

**R1 · Credential echoes.** `carries_secret` checks every answer before it is parsed or kept. An answer is refused if it carries the key in any of these forms:
- raw;
- URL-encoded (quote or quote_plus);
- an echoed `api_token` parameter;
- after JSON decoding (which undoes escapes), inside any member name or string value.

Such an answer is never stored and never edited. The attempt is recorded only as "the answer carries the credential" and retried within the three-attempt limit. A clean later answer is kept as it arrived.

**R2 · Transport and parsing.**
- Framing: exactly one Content-Length equal to the bytes read. Or, with no Content-Length, exactly one `Transfer-Encoding: chunked`; http.client checks that framing to the final zero-length chunk and raises IncompleteRead on a cut stream. Anything else is refused. The request asks for `Accept-Encoding: identity`.
- Any exception, including on the context's exit, clears success.
- `retrieved_at` is sampled the moment the read returns.
- A JSON object that names a member twice, at any depth, refuses the answer.
- Report dates must be ASCII YYYY-MM-DD and name a real day.
- A padded code is malformed, and this is checked before the market suffix.

**R3 · Publication.**
- Digests keep NULL apart from empty text. A REST number is compared as its text.
- Every selected field must be present in every row.
- The run row's id is checked.
- The bytes are unpacked from the same snapshot rows whose count, run and digest were checked: one read, compared with the answer kept.
- A final read-back failure leaves the report at recorded=false.

New tests (K6): framing (chunked, a length with chunked, two lengths, no framing, a cut chunked stream), the credential in each form, and NULL versus empty text in the digest. K5's corrupt-hash test now injects its fault in the single read.

Every new guard was removed in turn, and each removal failed a test. Two guards are layered behind another check, so removing either alone fails nothing: the ASCII date shape (the calendar check also refuses it) and the byte comparison in the single read (the digest also catches it). The suite gives 87 consensus tests (50 + 26 + 11) and 917 across the research, flag and pin suites.
