# Commit sheet - forecast_record 1.0.1

13 December 2026. Share Of Promise is left blank where the promise is under 0.10 points.

## What was wrong

The view `v_forecast_record` divides Delivered % by Promised % whenever the promise is above zero. Several weekly
bands have a mean promise of a hundredth of a point, and their cells showed ratios in the hundreds, positive and
negative. The figure is arithmetic on almost nothing, printed on a page that is read for a verdict. The review of the
workbook and the outside review R6 both named it.

## What changes

`shown_share()` returns the view's ratio, or nothing where the row's Promised % is missing, unreadable or under
`MIN_PROMISE_PP` (0.10). The page writes that. Promised %, Delivered %, Excess %, Beat % and the Reading are as the
view gave them and carry the row. The "how to read" line says so. The view is not changed, the table keeps its rows
and columns, and no other script reads the column (a test holds that).

## Checks

| Check | Result |
|---|---|
| `tests/test_forecast_record_v101_share.py` | 19 cases pass |
| `tests/test_forecast_record.py` | pass |
| Undo checks | 10 of 10 changes undone one at a time are caught by a test |

## Read-back after the merge

The next Forecast Record build shows blank Share Of Promise cells on the rows whose Promised % is under 0.10 and the
ratio on the others.

## Rollback

Revert the commit; no setting is involved and no data is changed.
