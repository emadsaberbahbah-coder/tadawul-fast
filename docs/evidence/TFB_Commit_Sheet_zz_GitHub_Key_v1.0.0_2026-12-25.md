# Commit sheet - zz_GitHub_Key 1.0.0, a box that stores the GitHub key

25 December 2026. The repository's copy of a small page script that the owner had put into his script project on this day.
Operations only: no page, order, size, stop, gate, schedule or record changes.

## Why

The page scripts start the page refresh and the sync with a GitHub key in the Script Property TFB_GH_DISPATCH_TOKEN. A key
has an end date. After it every start is refused, and only a log tab says so.

The owner asked how to renew it, and the known way did not work:

- Project Settings is read-only above 50 properties, and the project has more ("The above list shows the first 50 and is
  read-only", read on the page on 25 December).
- `zz_Property_Tool` refuses names that look like a secret's, rightly: its value stands in code and stays in the history.
- "Regenerate" on GitHub ends the old key at once. With no place to put the new one, every refresh would have stopped.

## What it does

`apps_script/zz_GitHub_Key.gs`, two functions, called from the workbook's menu:

| Menu: Configuration, GitHub Dispatch | Function | What it does |
|---|---|---|
| GitHub key: check the one in use | `tfbGitHubKeyCheck` | tries the key and shows the day it ends; changes nothing |
| GitHub key: store a new one | `tfbGitHubKeyNew` | asks for a key in a box, tries it, stores it only if it works |

A key is tried with two questions that start nothing. GitHub has to know it (the record of a workflow answers 200). And it
has to have the right to start a workflow: the start is asked for on a branch that does not exist, so 422 can only be the
answer to a key that has the right; without it the answer is 403 or 404. The repository is public, so the first question
alone, which is all the older probe asks, says nothing about the right.

Whatever happens - cancelled, cut short, refused, no answer, not taken by the store - the old key stays. No key is shown or
logged; the log holds one word on what happened.

`apps_script/01_Menu.gs`: three lines in the submenu GitHub Dispatch. The box needs the workbook: from the script editor the
call is refused ("Cannot call SpreadsheetApp.getUi() from this context").

## Evidence

24 cases on the real file in a vm context. In the live project on 25 December: the other 34 files unchanged by their
digests, the timers after the change completed, the check said that the key in use works and until when, and the box
was opened and cancelled with nothing stored. Both files here are the live ones, byte for byte but for the line end at the
end of the file, which the editor does not keep.

Rollback: delete the file and the three menu lines in the script project, and git revert here.
