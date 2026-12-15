# Commit sheet - january_test_seal 1.0.2: what the first complete dry run showed

Date: 2026-12-15. The second manual dry run (50 names, write on, version 1.0.1) completed in 27 seconds with no failed request and loaded 101 answers, the funnel of the whole list and one capture row.

## Read back from the tables

- The manifest digest printed in the public log equals the stored one, and equals the SHA-256 of the stored manifest.
- All 101 stored answers match their stored SHA-256.
- Every fundamentals answer carries the EPS trend under the filtered key, so the five-part filter is accepted in one request.
- Six of the 50 answers hold a section as a text instead of an object: the cause of the first run's stop, now seen in the stored answers.
- Four of the 50 carry more than one record under the next-fiscal-year code: the latest-record rule of 1.0.1 is needed.
- One name recomputed from a second price provider: close, 30-session dollar volume, momentum, revision and upside all equal the stored values.
- A full capture is estimated at 18 minutes and 119 MB.

## Three rules the data corrected

| Rule | What the data showed | 1.0.2 |
|---|---|---|
| Issuer country | The provider's country code is the country of the listing. All 50 read "US", among them issuers of Canada, France, Ireland, the Netherlands, China and Bermuda. Three foreign issuers were ranked. | The contract reads the country of the headquarters address. The listing country is kept in `extra`. |
| Primary ticker | Of three names refused, two had a foreign primary listing and one carried another US ticker that is a stale provider value. | A name is refused only when its primary ticker is listed outside the US. Share classes stay with the issuer-number rule. |
| A zero estimate | One of 48 records read 0.0000 ninety days ago, 1.4500 sixty days ago and 1.6825 now, with four analysts: the provider's filler for a period that had no estimate yet. It gave the name the second-highest revision of its sector and a place in the challenger book. | A record whose current or 90-day value is exactly zero has no revision and leaves both rankings (rule `eps_zero_unverified`). The value is kept as downloaded. Negative estimates stay valid. A 60- or 30-day value is never substituted. |

Protocol 0.9.2 (draft) states the three rules. The tables' columns are unchanged.

The third rule is the outside reviewer's. Claude first proposed a narrower exception (zero at 90 days beside a non-zero current value). The reviewer pointed to its two gaps: zero at both ends can be two fillers, and a non-zero value followed by an unverified zero can be a false downward revision. Nothing the provider sends can establish a zero as an observed consensus at either end, so every exact zero is unverified and excluded. It is a conservative coverage restriction and is reported as one, with the count of names it removes.

## Checks

- `tests/test_january_test_seal.py`: 96 passed.
- Five undo checks of the new rules, each caught; the eight of 1.0.1 and the thirteen of 1.0.0 still caught.
- Not run here: the live providers. The scheduled dry runs of 16 to 19 December read the full list.

## Rollback

Repository Variable `TFB_JT_SEAL=off`, or revert this commit.
