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
| A zero 90 days ago | One of 48 records read 0.0000 ninety days ago, 1.4500 sixty days ago and 1.6825 now, with four analysts. The zero is the provider's filler for a period that had no estimate yet. It gave the name the second-highest revision of its sector and a place in the challenger book. | A 90-day value of exactly zero beside a current value that is not zero is treated as absent (rule `eps_zero_placeholder`). Zero at both ends and every negative value stay valid. |

Protocol 0.9.2 (draft) states the three rules. The third narrows an agreed rule (a zero estimate is a value) and is put to the outside reviewer before the protocol is frozen. The tables' columns are unchanged.

## Checks

- `tests/test_january_test_seal.py`: 95 passed (8 new cases).
- Five undo checks of the new rules, each caught; the eight of 1.0.1 and the thirteen of 1.0.0 still caught.
- Not run here: the live providers. The scheduled dry runs of 16 to 19 December read the full list.

## Rollback

Repository Variable `TFB_JT_SEAL=off`, or revert this commit.
