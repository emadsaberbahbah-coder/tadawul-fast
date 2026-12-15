# Commit sheet - january_test_seal 1.0.1: what the first live dry run showed

Date: 2026-12-15. The first run against the live providers (a manual dry run limited to 50 names, write on) stopped seven seconds in. Nothing was loaded.

## What the run proved

- The archive answered: the universe list came back with 7,507 names.
- The provider's daily budget was read and was enough.
- The run then stopped at one of its first names with `AttributeError: 'str' object has no attribute 'get'`.

## Cause

The fundamentals provider answers a filtered section it does not hold with the text `"NA"`, not with an empty object. Checked on the provider directly: a company listed this year, with no split on record, returns `"NA"` for its last split date. Version 1.0.0 read every section as an object, and one such answer stopped the whole capture.

## What 1.0.1 changes

| Change | Why |
|---|---|
| A section that is not an object is read as absent. | The provider's real answer for a section it does not hold. |
| An answer that cannot be read fails its own name only. | One name must never stop a capture. The name counts toward the 1.0% limit of failed names; the count is logged and kept in the manifest as `unreadable`. |
| The first unreadable answer of each request group is logged by the kind of its error and where it was raised. | The next surprise is located from the log, with no value printed. |
| The EPS record is the latest record carrying the period code, and one whose fiscal period has ended is stale (rule `eps_stale`). | The provider keeps old records under their old codes; a real answer showed records back to 2017. |
| A stop prints where it happened and masks anything shaped like a symbol. | Version 1.0.0 printed the error text only, so the place had to be inferred. |
| Protocol 0.9.1 (draft) states the EPS record rule. | The rule belongs to the protocol, not only to the code. |

The tables' columns are unchanged.

## Checks

- `tests/test_january_test_seal.py`: 87 passed (9 new).
- Eight undo checks of the new behaviour, each caught; the thirteen of 1.0.0 still caught.
- Not run here: the live providers. The proof is the next dry run.

## Rollback

Repository Variable `TFB_JT_SEAL=off`, or revert this commit.
