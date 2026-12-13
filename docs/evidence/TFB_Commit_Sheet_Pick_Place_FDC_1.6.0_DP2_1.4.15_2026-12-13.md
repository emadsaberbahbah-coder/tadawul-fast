# Commit sheet: a buy of the plan is shown where its name stands on the Top 10 pages

Apps Script `31_Final_Decision_Column` 1.6.0 and `27_Decision_Pages_v2` 1.4.15, both tagged [PICK-PLACE].

Sunday 13 December 2026, Riyadh. The owner pasted row 3 of Top_10_Investments, which named the day's one BUY, and
asked why the recommended name was not showing on the other investment pages.

## What was wrong

Nothing was computed wrongly. Two rules, each working as written, met on one name:

- the engine gives a new name a seat on the Top 10 page only after it has qualified on three days. Until then the name
  is a row of ALL QUALIFIED reading "stability: awaiting confirmation (1/3 days) - qualified on merit, seat withheld
  until confirmed";
- the Daily Plan cuts its picks from ALL QUALIFIED and does not wait for the seat. Its own confirmation rule has been
  on "observe" since 12 December: it writes a caution and does not block.

So the order of record (Today_Action_Plan, Final_Decisions) said BUY for a name that held none of the ten seats. On the
main page the FINAL DECISION column stands beside the seats only, so no cell carried the decision; the name's own row,
further down, said "awaiting". On the v2 page the header said `BUY  <name> - ...` and the name's row in ALL QUALIFIED
said `awaiting 1/3`. Nothing on either page joined the two. Consistency_Check already recorded it as INFO ("open pick,
main page says 'not seated' - the Today Action Plan is the order of record"), which is a line on another tab.

This is a display gap against the owner's standing requirement that a stock shows one final decision, the same on
every page.

## What changed

### Top_10_Investments (31_Final_Decision_Column 1.6.0)

On every tick, with the final decisions current:

1. **Row 3** says, for each BUY of the plan that holds no seat, where it stands, directly after "These are today's
   orders (Today_Action_Plan).":
   `AAA.US holds no seat on this page yet: it is rank 7 in ALL QUALIFIED below (awaiting confirmation (1/3 days)),
   marked green there. The plan's order stands: the seats follow the engine's stability rule, the order follows the
   Daily Plan.`
   A buy on neither list reads `AAA.US is on none of this page's lists`. The engine's reason is quoted up to its dash,
   without the word "stability:", at most 90 characters. While the decisions are OLD nothing is coloured, and the
   words "marked green there" are left out.
2. **ALL QUALIFIED**: the Rank and Symbol of a name read green and bold when its final decision is BUY, red and bold
   when it is SELL. These are two conditional-format rules that look the decision up in Final_Decisions for their own
   row, as the seats' rules of 1.5.0 do, and they carry the same marker.

With every buy seated, or no buy, row 3 is the 1.5.0 line byte for byte.

**Formats and one sentence of this file's own cell only.** No value, formula, row or column of the engine's tables
changes. That is deliberate: daily_plan, pre_open_check, run_daily_brief, run_shadow_board, tfb_acceptance,
tfb_export_audit, tfb_workbook_dq_audit, track_performance, validate_dashboard and both Apps Script pages read the
ALL QUALIFIED table, and each of them reads exactly what the engine wrote. A FINAL DECISION column beside that table
was considered and not built for this reason.

New pure functions: `fdcPlaceOn_`, `fdcQualTable_`, `fdcPickPlaces_`, `fdcPlaceText_`, `fdcPlaceCoreOk_` (part of
`fdcCoreOk_`). `fdcTodayLine_` takes the sentence as a fifth argument.

### Top_10_Investments_v2 (27_Decision_Pages_v2 1.4.15)

With the final decisions on and current:

1. The header's BUY line of a name without a seat ends
   `· no seat below yet: rank 7 in ALL QUALIFIED (awaiting confirmation (1/3 days)), marked FINAL: BUY there`, or
   `· on none of this page's lists`.
2. The last column of ALL QUALIFIED is headed `Final decision / why not selected / tags`, and every row starts with
   its decision on Final_Decisions: `FINAL: BUY · ...`, `FINAL: WATCH · ...`, `FINAL: n/a · ...` for a name without a
   row there. The engine's reason and tags follow, as before.
3. The `#`, name and last cells of a BUY row are green and bold, of a SELL row red and bold.

Against the 1.4.14 build only those cells differ: seats, sizes, alerts, e-mails, the return, the charts and
Portfolio_Decision_v2 are equal (tested cell for cell and call for call). This page is a read-only view; no script
reads its ALL QUALIFIED table or its header lines.

New functions: `dp2PickPlaceOn_`, and the pure `dp2PickPlaces_`, `dp2PickPlaceCoreOk_`. `dp2FinalToday_` takes the
places as a second argument. `dp2SelfTest` adds one line. Nine enumerated hunks (`tests/js/dp2_edits_v14150.json`).

## What does not change

Which names are seated, picked, sized, bought or sold. The seats follow the engine's stability rule and the order
follows the Daily Plan, as before. Whether the plan should wait for the seat is a question about returns; it belongs to
the entry-gate test proposed for January and is not touched here.

## Switches and rollback

| Script Property | Default | Off (`0` / `off` / `false` / `no`) |
|---|---|---|
| `FDC_PICK_PLACE` | on | the 1.5.0 main page exactly: row 3 and the four rules of 1.5.0 (tested) |
| `DP2_PICK_PLACE` | on | the 1.4.14 v2 build exactly, cell for cell and call for call (tested) |

`FDC_ONE_WORD` off, OLD decisions and `fdcRemoveColumn` take the two new rules off with the others. Rollback by
Project History: 31 -> 1.5.0, 27 -> 1.4.14.

## Apply (owner)

Apps Script is not deployed from the repository. After the merge, paste the two whole files over the project's files
of the same names and save: `apps_script/31_Final_Decision_Column.gs` and `apps_script/27_Decision_Pages_v2.gs`.
Check: row 3 of Top_10_Investments within ten minutes (the tick), the footer of Top_10_Investments_v2 reading
`Decision Pages v2 1.4.15` after its next build, and 📊 Decision v2 ▸ self-test listing
`v1.4.15 core: a buy of the plan is shown where its name stands on the Top 10 page (DP2_PICK_PLACE: on)` as PASS.

## Verification

- `tests/test_fdc_v100_final_decision_column.js`: **25/25** (S1-S21 of 1.0.0-1.5.0 unchanged apart from the version
  pin; S22 the sentence in every case; S23 the two rules, their ranges and formulas, one set per tick, and that no
  value or formula of the page changes; S24 `FDC_PICK_PLACE` off = the 1.5.0 page, and the rules leave with one word
  off, OLD decisions and the rollback; S25 the pure rules and a self-test that fails on four broken rules).
  23 of 23 undo checks caught.
- `tests/test_dp2_v14150_pick_place.js`: **16/16** (seven checks run twice, determinism, 30 of 30 mutants killed):
  oracle (the 1.4.14 file is rebuilt from the nine hunks, SHA-256 `8c79b242...7bd4`; three functions added, none
  removed; new lines ES5 and ASCII), the pure rules, the gap on the page, "only those cells differ" in six scenarios,
  the golden negatives (the property off in five spellings, the final decisions off, old, missing, empty), the other
  kinds (a seated buy, a buy on no list, a sale, no order, three orders, the engine's own words).
- `tests/js/dp2_history.js` gains `v14140Source`; the 1.4.14 harness reads the 1.4.14 file rebuilt (16/16) and the
  older v2-page harnesses pass through the chain.
- The 68 test files that read the Apps Script sources pass, and `tests/js/apps_script_syntax.test.js` compiles all 34
  sources.
- Every Final_Decisions row in the tests is synthetic; names are the fixture's qualified names and invented ones.
