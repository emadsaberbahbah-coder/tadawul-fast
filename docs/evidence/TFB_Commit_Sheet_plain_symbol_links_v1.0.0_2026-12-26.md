# Commit sheet: plain_symbol_links 1.0.0 (26 December 2026)

**A symbol is not a web address.** A new script and a workflow that is started by hand. The report is the default and writes nothing. No decision, order, page value, formula, schedule or setting changes. No file that the operating registry freezes changes.

## Why

Google shows the owner a banner on the workbook: it "looks suspicious", with links that might be used to steal personal information. Google's help page says that a file found in violation can no longer be shared. Every job of this project reaches the workbook by a share, so a wrong verdict would stop all of them at once.

Nobody wrote those links. Google Sheets makes a web link of any text that reads like an address. `.US`, `.SR`, `.PA` and `.HK` are real domain endings, so a symbol such as `QQA.US` becomes a link to `http://QQA.US`.

| Owner's export of 25 December | |
|---|---|
| Cells with a link that Google made of the cell's own text | 200,685 in 78 columns |
| of them symbols | 134,650 of 140,689 symbol cells |
| of them names of news sites | 63,103 |
| Cells with a link that somebody wrote (news) | 64,393 |
| Columns that hold both kinds | none |
| Symbol cells with a link on Today_Action_Plan | 0 of 47 |

The last line is the way out. `today_action_plan.py` writes its cells with `hyperlinkDisplayType: PLAIN_TEXT`. Read on the live workbook on 25 December: on that page the cell's field `hyperlink` is absent; on Global_Markets, Mutual_Funds and Signal_History, whose cells have no such format, it reads `http://` and the symbol.

## What it does

- **Report** (default): names the columns in which Google made links, tab by tab, with counts.
- **Apply** (`apply=true`, `confirm=PLAIN`): sets that one field of the cell format on those columns, whole, and reads the same cells again. A column that still shows a made link, or a tab that refuses the write, ends the run red and is named.
- **Undo**: takes the field off again.
- A column that also holds a link that somebody wrote is named and left alone.
- An armed run refuses while a Daily Sync, a page recovery or a grid repair is queued or running.

The log is public. It holds tab names, column letters and counts, no symbol and no address.

## Limits

- The jobs that write values alone leave the format. A page that a page script clears and builds again comes back with its links: a few hundred cells of the smaller pages. A second run finds them.
- Whether Google takes its banner away for this is not known. The owner has been asked to request Google's review as well.
- The effect is read on a page that writes the format with its values. For a format that is set on cells that stand there already it is to be read on one hidden tab first (`only=`).

## Tests

`tests/test_plain_symbol_links.py`: 43 cases on a small model of what was read on the live workbook, 150 random workbooks among them. 20 faults put into the script on purpose, all caught. On the export the script's own pieces see all 78 columns.

## Way back

`undo=true` with the same gates, or revert.
