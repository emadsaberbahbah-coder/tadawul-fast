# Apps Script source prerequisites

Updated 19 Dec 2026 (backlog B9 of the 4 Dec 2026 audit): the earlier text
said five bound-project files were missing from `apps_script/`. They are now
in the repository, so that statement no longer holds.

`apps_script/` holds the repository copies of every bound-project source,
including `10_My_Portfolio.gs`, `14_Portfolio_PnL.gs`, `15_Lists_Config.gs`,
`21_Portfolio_Ledger.gs` and `25_Trade_Notes.gs`.
`node tests/js/apps_script_syntax.test.js` compiles every `.gs` found there
with `vm.Script`, without calling Google services. It picks up new sources
automatically.

The repository copy is not the deployed code. Apps Script is deployed by
hand: the owner pastes a file into the bound project. A file changed in the
repository goes live only after that paste and the file's own self-test or
status readback (for example `plSelfTest` for the ledger or
`tfbRiskWatchStatus` for the risk watch), which shows the version in the
header.

When you paste or export a file:

- keep the version header;
- keep tokens and credentials in Script Properties, never in source;
- check a file exported from the bound project for embedded credentials
  before you commit it.

Syntax coverage does not prove that functions execute correctly, that FX
values stay in lockstep, that reconciliation evidence is forwarded, or that
the deployed version matches the repository. Only the owner's readback from
the bound project can show that.
