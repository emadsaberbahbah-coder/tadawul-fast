# Commit sheet: 27_Decision_Pages_v2.gs v1.4.14 [STOP-CONTROL]

Sunday 13 December 2026, Riyadh. From the workbook review of the morning and the outside review R6: on
Portfolio_Decision_v2 the LIMITS AND GATES line "Broker stop >= dynamic stop on every lot, full quantity" read
**pass** while lots had a working stop under the page's own stop.

## What was wrong

The line counted lots by their signal code: RAISE STOP, NO WORKING STOP and STOP COVERS PART. A lot carries one code,
and the codes have an order. STOP HIT, SELL NOW, STOP NEAR and a latched rule exit come before RAISE STOP, and unread
broker orders read HOLD. A lot under one of those was never counted, whatever its stop. So the line read "pass":

- for a lot whose price was already under the page's stop, with a working stop well below that stop;
- for a lot whose broker orders had not been read at all;
- for a lot with no dynamic stop to compare with.

## What changed

The line is counted from the levels. For every lot with a dynamic stop it compares the stop that the lot's signal was
given (the lot's own share of the working stop quantity):

| Kind | Rule |
|---|---|
| below it | the page's stop >= the working stop x (1 + `DP2X.RAISE_MIN_PCT` %), the margin of the lot's own RAISE STOP |
| no working stop | the orders were read and no active stop covers the lot |
| covered in part | an active stop covers fewer shares than the lot |
| orders not read | the broker's orders are unknown |
| no dynamic stop | the exit engine gave the lot no stop |

One kind per lot, in the order orders not read, no working stop, covered in part, below it. The value reads
`3 of 7 lot(s): 3 below it`, naming each kind that occurs; `pass` only when every lot was compared and none is open;
`n/a` when there is no equity lot. Amber when open, green on pass, grey on n/a.

With ONE DECISION PER STOCK on (the default) the label reads "Broker stop >= v2 rule stop (analysis) on every lot,
full quantity" and an open value ends "analysis, no order": the stop of record is the Today Action Plan's and this
line asks for nothing. With it off the label is the 1.4.13 one.

A value over 34 characters wraps on a taller row, as every value of the panel has done since 1.2.27.

Nothing else changes: no decision, no ACTIONS TODAY line, no alert, no e-mail and no other cell (tested against the
1.4.13 page cell for cell).

New functions: `dp2StopControlOn_`, and the pure `dp2StopControlCore_`, `dp2StopControlCoreOk_`. Each lot's item keeps
what its signal was given (`item.ctl`). `dp2SelfTest` adds one line.

## Switch and rollback

- Script Property `DP2_STOP_CONTROL`: absent or anything else = on; `0` / `off` / `false` / `no` = the 1.4.13 line
  exactly (the whole build equals 1.4.13 cell for cell and call for call; tested).
- Rollback: set `DP2_STOP_CONTROL` to `off`, or Project History -> 1.4.13.

## Apply (owner)

Apps Script is not deployed from the repository. After the merge, paste the whole file
`apps_script/27_Decision_Pages_v2.gs` over the project's file of the same name and save. The next build of
Portfolio_Decision_v2 shows the new line. Check: the footer reads `Decision Pages v2 1.4.14`, and
📊 Decision v2 ▸ self-test lists `v1.4.14 core: the broker-stop control is counted from the levels (DP2_STOP_CONTROL: on)`
as PASS.

## Verification

- New harness: `tests/test_dp2_v14140_stop_control.js` (pytest wrapper `tests/test_dp2_v14140_stop_control.py`), the
  REAL file in a vm: 7 checks run twice, a determinism check, and 23 of 23 hand mutants killed (16/16).
  - C0: the delivered file = the v1.4.13 file + 6 enumerated hunks (`tests/js/dp2_edits_v14140.json`), SHA-256
    pinned; three functions added, none removed; ES5 and ASCII.
  - C1: the pure rule - every kind, the margin, one kind per lot, the count, both labels, the lots whose code hid
    them.
  - C2: the defect on the rendered page - a lot under STOP HIT with a working stop below the page's stop: 1.4.13
    reads "pass", 1.4.14 counts it.
  - C3: against the 1.4.13 build, only the line's text, colour, wrapping and row height differ; the return, the
    e-mails and every other cell are equal.
  - C4: `DP2_STOP_CONTROL` off = the 1.4.13 build, in every scenario and with the final decision on and off.
  - C5 / C6: every kind on the page, with the final decision on and off; the line adds no action.
  - C7: the property's spellings, the self-test line, and that the self-check fails on a broken rule.
- The 22 older v2-page harnesses pass through the history chain (`tests/js/dp2_history.js` gains `v14130Source`; the
  v1.4.13 harness reads the v1.4.13 file rebuilt).
- The other tests that read the Apps Script files pass.

## Limits

- The line compares with this page's own stop. Whether the working stop matches the stop of record is the Today
  Action Plan's stop check, with its own tolerance, shown in each lot's "Dyn. stop" cell.
- A lot whose price is already under the page's stop cannot have its stop raised to it; the line still counts the
  lot as "below it" - that is what the label says it measures.
