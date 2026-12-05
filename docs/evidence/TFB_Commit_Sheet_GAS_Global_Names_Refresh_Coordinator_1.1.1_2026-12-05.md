# Commit sheet: Apps Script global names - 11_Manual_Refresh_Coordinator.gs 1.1.1

Date: Sat 5 Dec 2026, afternoon, Riyadh. Found by the deep audit of the scripts the owner asked for the same day.

## Why

Every .gs file of the bound project shares one global scope. A later top-level declaration of a name replaces the
earlier one, and which one is "later" depends on the order of the files in the project. The audit parsed all 34 files
(2,995 top-level declarations) and found 12 names declared twice. Eleven are harmless (identical bodies, or wrappers that
call the same helper). One is not:

| Declared in | Returns | Read by |
|---|---|---|
| 02_Core.gs `tfbAutomaticYieldPoint_(context)` | an object `{yield, action, reason, ...}` from the manual priority the menu claims (`withManualRefreshPriority_`) | 02_Core.gs `withAutomaticRefreshPriorityLock_` (`if (pre.yield)`), used by the automatic cockpit refresh in 13_AutoRefresh.gs; the 13_AutoRefresh.gs probe (`result.yield === true`); 05_Refresh.gs (either shape) |
| 11_Manual_Refresh_Coordinator.gs `tfbAutomaticYieldPoint_(label)` | `true` / `false` from its own pause and the backend hold | its own `tfbRunAutomaticRefresh_`, which no entrypoint calls |

With 11 loaded after 02 (its name sorts after), `pre.yield` reads `undefined` on a boolean. The automatic refresh then
never skips for a manual refresh it was designed to make way for. Both runs contend for the document lock, and the
manual run can wait or be skipped. With 02 loaded last, 11's callback would get an always-truthy object.

## What changes

- 11_Manual_Refresh_Coordinator.gs 1.1.0 -> 1.1.1: its yield point is renamed `tfbCoordinatorYieldPoint_`, used only by
  its own `tfbRunAutomaticRefresh_`. The global `tfbAutomaticYieldPoint_` is 02_Core.gs's, whatever the file order.
  `tfbAutomaticRefreshAllowed_`, used by 26_Decision_Chain.gs, is unchanged.
- tests/test_gas_global_names_unique.py, new. It checks that every file parses back to the top level, that no new
  duplicate top-level name appears outside the 11 reviewed ones, that the identical pairs stay identical, and that
  `tfbAutomaticYieldPoint_` has one declaration and returns an object.
- tests/test_manual_refresh_priority_contract.py: the new name and version.
- ci.yml 1.1.136 runs both tests in the lean job, beside the Apps Script syntax check.

## Checks

| Check | Result |
|---|---|
| The two Python tests | 17 passed |
| tests/js/decision_chain.test.js (runs the real 11 file) | 47 of 47 |
| tests/js/apps_script_syntax.test.js | 34 sources compiled |
| Mutants: the old name put back in 11; a new duplicate function; a new duplicate variable | all three caught |
| The test files that read ci.yml; scripts/audit_repository_workflows.py | 1,204 passed; errors=0 warnings=0 |

## Owner steps

1. Merge after #1186 (this branch is stacked on it).
2. In the Apps Script editor, replace the content of `11_Manual_Refresh_Coordinator.gs` with the file from main, then
   save. There is nothing to deploy on Render for this file.
3. Rollback: paste the previous file back.
