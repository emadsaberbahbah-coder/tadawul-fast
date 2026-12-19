# Commit sheet: research_consensus 1.0.1 (2026-12-19)

## Why

The first scheduled run of `research_consensus.yml` (18 Dec, 22:50 UTC) was refused three times. The run row in `research_consensus_runs` records each attempt as HTTP 200 with the outcome "not a complete HTTP 200". With a 200, 1.0.0 refuses only on a Content-Range, a cut read, an oversize answer or the framing rule, and its framing rule accepts nothing but one matching Content-Length with no Transfer-Encoding. The likely cause is that the provider sends this calendar chunked, without a Content-Length. The run row cannot prove that, because 1.0.0 did not record which condition failed.

A day not archived is lost for good: the provider shows today's estimate, never what it showed before. So every refused run is a lost consensus snapshot.

## What changes

`scripts/research_consensus.py` 1.0.0 → 1.0.1. Only the fetch changes.

| Item | 1.0.0 | 1.0.1 |
|---|---|---|
| Fixed length | One Content-Length equal to the bytes read, no Transfer-Encoding | Unchanged |
| Chunked | Refused | Accepted only when `dechunk()` proves the framing on the wire bytes as sent: bare-hex sizes (no sign, space or extension) each ended by CRLF, each chunk's data followed by exactly CRLF, the last chunk, trailer lines that are header fields, the empty line, and nothing after it |
| Two framings, other transfer codings, an empty token, Content-Range | Refused | Refused |
| Size | 50 MB decoded | 50 MB decoded, and 100 MB as sent for a chunked answer |
| Refusal record | Outcome only | Outcome plus `why`: framing, chunks, partial, oversize, status or error. It is a single word, never a header value |

### Why the wire bytes and not http.client

The review of 20d99556 (R2) showed that http.client's own chunk decoding accepts a truncated or malformed end without raising:
- EOF inside the last chunk's line;
- EOF before the final empty line;
- EOF inside a trailer;
- a chunk not followed by CRLF;
- a signed size.

1.0.1 therefore bypasses it. For a chunked answer the response's underlying stream (`resp.fp`) is read to the end of the connection; urllib always asks for `Connection: close`. `dechunk()` then checks the framing strictly. A response without that stream is refused.

## Tests

- **`tests/test_research_consensus_v101.py`** (new, 34 tests). It uses real `http.client` responses on in-memory wire bytes, plus one loopback socket round trip through urllib with proxies bypassed. It covers:
  - the accepted forms: one chunk, three chunks, a trailer, and fixed length;
  - every refused framing, each with its `why`;
  - eleven incomplete or malformed chunked ends, including all five from the R2 review;
  - an oversize wire and an oversize decoded answer;
  - a non-200;
  - an exit that raises;
  - a response without wire access;
  - a chunked answer recorded end to end;
  - the `why` of each refused attempt in the run row.
- **`tests/test_research_consensus.py`**: the version pin is now 1.0.1. The K6 framing table keeps its cases, with the comment on the bare chunked header updated.
- **Reviewer files `tests/test_research_consensus_review_f414424d.py` and `tests/test_research_consensus_review_20d99556.py`**: unchanged, and all pass. The 20d99556 control test allows either policy for valid chunking. With 1.0.1 both chunk-boundary variants give the same decision: the first answer, accepted.
- **Mutations**: every new guard was mutated, and all mutations are killed except one equivalent. That mutant drops `i + size + 2 > n` from `dechunk()`; the CRLF slice comparison already refuses an overrun.

## Who else gains

`scripts/research_news.py` uses this same fetch (`rc.fetch`) for the provider's news and user endpoints, so its first runs get the same framing rule. Its own attempt records do not yet keep `why`: the word is returned by the fetch but news drops it when it records a failed attempt, so news diagnostics are unchanged for now. Its suites, and the feeds and EDGAR suites that import this module, pass unchanged (531 tests).

## Not changed

- The decode, the credential screen, the record checks, the tables, the read-back and the workflow are all unchanged.
- No live table is read or written.
- Nothing is ranked or traded.

## Review of 51c65812 (ChatGPT): HOLD R1–R3, fixed

The reviewer's file `tests/test_research_consensus_review_51c65812.py` (SHA-256 `3d70c39cdf541aec523e98708e8e521582718529e006c37023b77627da5f4e62`) is added unchanged. At 51c65812 it had 13 failures and 4 passes; all 17 now pass.

| Ruling | Fix |
|---|---|
| R1, contradictory trailers | A trailer named Content-Length, Content-Range or Transfer-Encoding, in any case and in any position, refuses the answer (`why` = chunks), in line with RFC 9110's limits on trailer fields. Harmless trailers are kept out of the body as before, and a name that only resembles one of these (`X-Content-Length`) is harmless. |
| R2, receipt time | `retrieved_at` is sampled immediately after the wire read returns, before `dechunk()`. Parsing time no longer shifts it, and news inherits the fix. |
| R3, protocol version | Chunked is accepted only from an HTTP/1.1 answer (`resp.version == 11`). RFC 9112 makes chunked framing in HTTP/1.0 faulty. A fixed-length HTTP/1.0 answer stays valid. |

Design rulings:
- **Q(a), approved.** Reading `resp.fp` to connection close, within a bound, and verifying the framing independently is accepted for this collector.
- **Q(b), extensions.** Chunk extensions stay refused in 1.0.1. This is a deliberately restricted ingestion policy: HTTP allows extensions, but this archive does not accept them. The policy is written into `dechunk()`'s docstring.

Non-blocking items:
- `dechunk()` now builds the body in a bytearray through a memoryview, so it no longer keeps a list of slices.
- The section above now says that news drops `why`.
- The original scheduled failure stays unexplained until the new `why` record produces evidence.

Own tests add the forbidden trailers in four spellings, three look-alike names, chunked HTTP/1.0, and a 30-second parse that leaves `retrieved_at` at the last byte. Each new guard was mutated and every mutation is killed.
