# Commit sheet - 27_Decision_Pages_v2 1.4.18 [NO-SAMPLE]

1 January 2027. Item D9 of the joint review of that day: a figure that is not a read of the account must not be able to
reach an operational page. One menu action of the Decision Pages could put such rows under a page. It no longer can.
No decision, order, size, stop, gate, count or record changes.

## What was wrong

`dp2SeedIbkrTabs` (menu: Seed IBKR Tabs, first run) calls `dp2EnsureIbkrTabs_`. For each of `_IBKR_Account`,
`_IBKR_Orders`, `_IBKR_Trades` and `_IBKR_NAV_History` that was missing or empty it wrote the heading row and, under it,
the rows of a connector read typed into the file in October.

Two earlier versions had already narrowed this:

| Version | What it did |
|---|---|
| 1.2.1 | a refresh never calls the action; only the menu does |
| 1.2.5 | broker orders count as known only from a dated snapshot younger than `DP2.IBKR_TABS_STALE_H`; older rows never protect a lot |

What was left: after the action the four tabs held rows that no read of the account had written, and
`Portfolio_Decision_v2` is built from those tabs. The rows were marked as an old snapshot, but they were there.

## What changes

| File | Change |
|---|---|
| `apps_script/27_Decision_Pages_v2.gs` | 1.4.18. `dp2EnsureIbkrTabs_` writes the heading row of a missing or empty tab and nothing else. A tab that holds rows is kept as it is, as before. The action's notice says that no sample row is written. The two hints that named the action as a way out of "broker orders unknown" (one cell of `Portfolio_Decision_v2`, one line of the self-test) name the connector read and the IBKR capture instead. |
| `tests/js/dp2_edits_v14180.json` | the seven enumerated hunks |
| `tests/js/dp2_history.js` | the 1.4.17 file is pinned and rebuilt by reversing the 1.4.18 hunks; the older harnesses chain through it |
| `tests/test_dp2_v14170_inception_twr.js` | reads the 1.4.17 file rebuilt from the delivered one |
| `tests/test_dp2_v14180_no_sample.js`, `.py` | the harness of this change |

No function is added or removed. No cell, tile, chart, limit, gate, alert or e-mail changes apart from the hint, and
`Top_10_Investments_v2` is untouched.

## What is deliberately left

The four `DP2_SEED_*` constants are read by no code any more, and their lines are unchanged. The harness history rebuilds
every reviewed version of this file from the delivered one by reversing enumerated hunks, each pinned by SHA-256. A hunk
that removed the constants would have to carry their text, so removing them here would only move them to another file.
Taking them out of the tree is a separate piece of work on the pinned history and is not part of this change.

The menu label is unchanged.

## Proof

`node tests/test_dp2_v14180_no_sample.js` - `PASS 14/14`; the battery runs twice and the digests match.

| Check | What it shows |
|---|---|
| C0 | reversing the seven hunks gives the pinned 1.4.17 file; versions in lockstep; no function added or removed; the 25 new or changed lines are ASCII and ES5 and add no write to a sheet; each sample constant is named once, where it is defined |
| C1 | on a workbook without the tabs, and on one with empty tabs, 1.4.17 wrote rows under the headings and 1.4.18 writes the heading row alone, frozen, with no cell beside it |
| C2 | a tab that holds rows is kept cell for cell, in both versions |
| C3 | after the action every page is the page of a workbook without the tabs, and the reader finds no account figure, order, trade or day; in 1.4.17 the page changed |
| C4 | golden negative: without the action, every cell, layout, chart, e-mail, log, toast and call on the workbook equals the 1.4.17 build but for the version and the hint, with and without a capture |
| C5 | the hint stands where it stood and no cell names the action; every self-test check passes or fails as before |
| C6 | seven mutants, each caught |

All 27 Decision Pages harnesses pass on the delivered file, so every pinned version back to 1.2.34 still rebuilds.

## Deployment

`apps_script/` is a copy: the live workbook changes only when the file is pasted into its script project. Until then
the live action behaves as in 1.4.17. In the live workbook the four tabs hold rows, so the action keeps them in both
versions.
