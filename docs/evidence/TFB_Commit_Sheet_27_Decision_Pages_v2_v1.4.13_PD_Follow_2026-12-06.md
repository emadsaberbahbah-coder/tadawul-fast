# Commit sheet: 27_Decision_Pages_v2.gs v1.4.13 [PD-FOLLOW]

Sunday 6 December 2026, Riyadh. Owner request of 10:48: build the five improvements of the morning review; this is
improvement 5, "build Portfolio_Decision_v2 after Portfolio_Decision, so it does not read the previous run".

## What was wrong

The v2 refresh slots (1.3.0) build each v2 page once in each slot hour, after the main page's render of that hour
(Top_10_Investments, `Last run <hour> | status: ok`). Portfolio_Decision_v2 reads Portfolio_Decision, which is
rendered by its own triggers. When the slot built Portfolio_Decision_v2 before that hour's Portfolio_Decision run had
finished, the v2 page showed the run before, until the next slot two hours later.

## What changed

Under the slot trigger, once per slot:

- When Portfolio_Decision_v2 was built in the slot, and Portfolio_Decision's status line (B2) then shows a finished
  run (`Last run <time> | status: ok`) later than the start of that build, the next tick builds Portfolio_Decision_v2
  again.
- The follow-up is made in the slot hour, or in the hour after it when that hour is not a slot hour.
- The busy rule (a Top_10 / Portfolio_Decision render running) and the claim rule (a v2 build under 7 minutes old)
  make it wait for a later tick.
- It is recorded before it starts (`DP2_SLOT_DONE` key `follow`) and spends no try. The start of each
  Portfolio_Decision_v2 slot build is kept (`pdAt`). So there is at most one follow-up per slot: 10 a day with the
  default hours.
- The drawing-step limit and the run guard apply as to every slot build: a late follow-up keeps the previous page.
- Log line: `rebuilt after the Portfolio_Decision run of HH:mm (the HH:mm build read the run before)`. No symbol and
  no amount.
- An hour after a slot with nothing to do writes no line, as in 1.4.12. It reads one cell (Portfolio_Decision!B2), and
  only while the slot's Portfolio_Decision_v2 is built and not yet followed.
- `dp2SlotStatus` adds one line; `dp2SelfTest`'s refresh-slots line also checks the follow rule.

- Portfolio_Decision writes its `Last run` in the script's own time zone (`pdStatusLine_` in 10_My_Portfolio.gs). The
  follow rule reads it in that zone (`Session.getScriptTimeZone()`; Riyadh when it cannot be read). Codex P2 on #1196.

New functions: `dp2PdFollowOn_`, `dp2ScriptOffsetMin_`, and the pure `dp2ZoneMsCore_`, `dp2RiyadhMsCore_`,
`dp2OffsetMinCore_`, `dp2RiyadhHmCore_`, `dp2PdRunMsCore_`, `dp2PdFollowCore_`, `dp2PdFollowCoreOk_`. Nothing on either
page changes.

## Switch and rollback

- Script Property `DP2_PD_FOLLOW`: absent or anything else = on; `0` / `off` / `false` / `no` = the 1.4.12 slots
  exactly (same returns, properties, log lines and sheet reads; tested).
- Rollback: set `DP2_PD_FOLLOW` to `off`, or Project History -> 1.4.12.

## Apply (owner)

Apps Script is not deployed from the repository. After the merge, paste the whole file
`apps_script/27_Decision_Pages_v2.gs` over the project's file of the same name and save. The slot trigger already
installed picks it up at its next tick; nothing to reinstall. Check: 📊 Decision v2 ▸ ℹ v2 refresh slots - status shows the
line `Follow Portfolio_Decision (DP2_PD_FOLLOW): on - ...`.

## Verification

- New harness: `tests/test_dp2_v14130_pd_follow.js` (pytest wrapper `tests/test_dp2_v14130_pd_follow.py`), the REAL
  file in a vm: 10 checks and 21 of 21 hand mutants killed (31/31).
  - B0: the delivered file = the v1.4.12 file + 8 enumerated hunks (`tests/js/dp2_edits_v14130.json`), SHA-256
    pinned; ES5 and ASCII.
  - F1-F9: the pure rules, the slot hour, the hour after, waiting, no follow-up cases, off = 1.4.12, the follow-up's
    try, a late or failed follow-up, the status and self-test lines, the script's time zone (UTC, Riyadh, New York).
- The 21 older v2-page harnesses pass through the history chain (`tests/js/dp2_history.js` gains `v14120Source`; the
  v1.4.12 harness reads the v1.4.12 file rebuilt).
- 558 other tests that read the Apps Script files pass (13 skipped).

## Limits

- One follow-up per slot. A Portfolio_Decision run that finishes after the follow-up is shown at the next slot.
- A follow-up the hour after the slot is not made when that hour is itself a slot hour: that slot builds the page anyway.
