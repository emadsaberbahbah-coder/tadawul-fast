# Commit sheet: the 11 live Apps Script files that had no copy in the repository

Date: Sun 29 Nov 2026, Riyadh. Owner's request (16:47): "تمام لا مانع من حفظ الملفات الاخري 11" (in Arabic: go ahead
and save the other 11 files).

## Why

A full review of the bound Apps Script project that afternoon compared all 35 live files with `main`:

- 21 matched `main` byte for byte.
- 3 were behind and were updated in the editor the same afternoon (27_Decision_Pages_v2 1.4.9, 28_Plan_Of_Record
  1.0.2, 31_Final_Decision_Column 1.5.0, from #1121).
- 11 existed only in the live project. They had no copy in the repository, so a lost or broken edit could not be
  restored, and no test could compile them.

`tests/js/apps_script_syntax.test.js` says it already: "Missing bound-project files require an owner export; their code
is not guessed." This change is that export.

## What

The 11 files are copied into `apps_script/` exactly as they run today. Not one character is changed. Nothing live
changes either: these files are already the live code, so there is nothing to paste after the merge.

| File | Version | Lines | SHA-256 (first 16) |
|---|---|---|---|
| apps_script/09_Mutual_Funds.gs | 1.4.0 | 1280 | 3f58091a9cc79116 |
| apps_script/13_AutoRefresh.gs | 1.11.0 | 3215 | 5dd84a57356d5c83 |
| apps_script/14_Portfolio_PnL.gs | 2.5.1 | 1442 | 86bbfb5749678079 |
| apps_script/15_Lists_Config.gs | 1.3.3 | 866 | 76b87a970c18f621 |
| apps_script/18_Decision_Diagnostics.gs | 1.4.1 | 1152 | bc75aad288bddf07 |
| apps_script/19_Portfolio_Economics.gs | 1.1.0 | 425 | a0baab85b0c5d8b6 |
| apps_script/20_Portfolio_Reconcile.gs | 2.0.0 | 852 | dd76cb9f7a0711f3 |
| apps_script/22_Cash_Ledger.gs | 1.0.1 | 383 | afe659fb07ae1c3c |
| apps_script/25_Trade_Notes.gs | 1.0.0 | 442 | 2e72fc4c321af210 |
| apps_script/99_Data_Audit.gs | 1.4.1 | 1685 | 8ecd6d9bb3c58dc5 |
| apps_script/99_Diag.gs | 2.6.0 | 2641 | f7f26300165dc220 |

## How they were captured

- Read from the open Apps Script editor (each file's editor model) at about 16:55 Riyadh.
- The SHA-256 of each file was computed in the browser, and again after the transfer. All 11 match.

## Safety check (public repository)

- Every file was scanned for tokens, API keys, passwords, bearer headers, JWTs, key-bearing URLs, account numbers and
  e-mail addresses. Nothing was found.
- The only identifier is the workbook ID used as a fallback in 15_Lists_Config. That ID is already in six files of
  this repository.

## Findings from the review (no change in this PR)

- **12 top-level function names are defined in more than one file.** Apps Script keeps the file loaded last, which
  today is:
  - the eight `menu*AutoRefresh*` entries in 01_Menu (thin dispatchers) and 13_AutoRefresh (full versions);
  - `tfbAutomaticYieldPoint_` in 02_Core and 11_Manual_Refresh_Coordinator;
  - `diagnoseSchemaContractStatus`, twice in 03_Schema and once in 12_Diagnostics;
  - `_isCandlestickFieldHeader_` and `_isScoringErrorsHeader_` in 13_AutoRefresh and 99_Diag. These two are identical.

  This is how the project runs today, so it is not a new risk. It is a candidate for a later clean-up.
- **`apps_script/zz_Property_Tool` has no `.gs` extension in the repository**, so the syntax test skips it. The live
  file is `zz_Property_Tool.gs` and matches the repository text.
- **`buildDecisionPagesV2` exceeds the 6-minute limit on about 9.6% of its hourly runs** (15 in the last 7 days). The
  page is completed on a later run. This is for a separate change.

## Tests

- `node tests/js/apps_script_syntax.test.js` compiles 34 sources, the 11 new ones included.
- All `tests/js/*.test.js` pass.
- `pytest tests/test_rw_v100_risk_watch.py tests/test_s1_significance.py` passes (19). Both read every `apps_script/*.gs`.

## Deploy

None. The files are the live code.
