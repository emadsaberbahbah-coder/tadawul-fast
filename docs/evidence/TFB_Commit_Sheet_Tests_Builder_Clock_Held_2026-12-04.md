# Commit sheet: Tests: the opportunity builder's clock stands still during a test

Date: Fri 4 Dec 2026, night, to Sat 5 Dec, morning, Riyadh.

Tests and CI only. No production file changes, and nothing to deploy.

## Why

PR #1177's head (`307bee5f`) had two whole-suite runs of the same commit, started one second apart. One passed. The
other failed with one test:

```
FAILED tests/test_ob_cash_floor_pct.py::test_t7_idempotent
>       assert _digest(_build(pct="10")) == _digest(_build(pct="10"))
1 failed, 8957 passed, 48 skipped in 816.82s
```

#1177 changes the Today Action Plan only. Main after the merge (`33463a2d`) passed.

## Cause

The opportunity builder writes the age of every quote at the time of a build:

| Field in the payload | Rounded to | Changes every |
|---|---|---|
| `candidates_rows[].gates[].freshness_detail.age_min` | 0.1 minute | 6 seconds |
| `candidates_rows[].gates[].current`, "live Nm old" | 1 minute | 60 seconds |
| `candidates_rows[].gates[].trust_detail.age_hours` | 0.1 hour | 6 minutes |

Two builds of the same input are equal except for these fields. T7 builds twice, a few milliseconds apart, and
compares digests. It fails when one of the steps above falls between the two builds.

Moving only the builder's clock on the T7 input (6 candidate rows):

| Clock moved by | Leaves that differ | Which |
|---|---|---|
| 40 s | 12 | `age_min`, "live Nm old" |
| 400 s | 18 | the same two, and `age_hours` |
| 800 s | 18 | the same three |

Nothing else in the payload moved.

## Which tests compared two builds this way

Found by running the tests with a clock that moves, not by reading them. A pytest plugin (appendix) made every
reading of the builder's clock 7 seconds later than the one before, starting again at each test. With that clock two
builds in one test are never made at one instant, so a comparison that depends on it fails every time.

Main (`33463a2d`), whole suite, 8,952 collected: 8 failed. Six are of this kind, and a seventh runs as its own
process, where the plugin cannot reach, and was measured separately:

| Test | CI lane | Quotes stamped | With the real clock it fails when |
|---|---|---|---|
| test_ob_cash_floor_pct `test_t7_idempotent` | whole suite only (advisory) | when the file is imported | a 6-second step falls between two builds made milliseconds apart. Failed on 4 Dec |
| test_ob_cash_floor_pct `test_t2_off_identity` | whole suite only (advisory) | when the file is imported | the same |
| test_ob_board_funding `test_same_frozen_allocation_is_idempotent` | lean (blocking) | inside the test | the test is 3 seconds old between its two builds |
| test_ob_research_quote `test_b4b_...same_with_the_switch_on_or_off` | lean (blocking) | inside the test | the same |
| test_mem_probe_v100 `test_r3_...` and `test_r7_...` | contract (blocking) | inside the test | the same |
| test_opp_rank_challenger_a2 `test_all` | lean (blocking) | at the start of its own process | the steps before its first build (a `git show` and an import) take about 2.8 to 3.0 seconds |

For the last one, the start was delayed on purpose by 2.80 to 3.05 seconds in steps of 0.01: 13 of 26 runs failed on
main.

The other two failures of that run are not of this kind:

- test_ob_risk_sizing `test_r1_default_is_cap_and_byte_identical`: the plugin had moved the clock 7 minutes by the
  test's sixth build, the file's quotes were 8 minutes old by then, and together they passed the 15-minute quote
  limit. Alone, it fails the same way once the plugin's step is 16 seconds or more. See "Not fixed here".
- test_security_pins_libsmoke `test_l17_...`: fails on the machine used for this sweep without the plugin as well
  (its installed library differs from the pinned one). It passes in CI.

## What changed

1. `tests/decision_evidence_fixtures.py`:
   - `held_clock(running, instant=None)`: a copy of a clock class whose `now()` is one instant.
   - `held_layers(clock)`: how many held clocks a clock class is made of. 1 during a test; more than 1 means a held
     clock was left behind by an earlier test.
   - `hold_clock(builder, *more)`: holds `datetime.now()` inside the given builder modules at one instant and returns
     the call that lets it run again. Several modules get the same instant. The instant is read from the first
     module's own clock, so a clock that a test installed is respected.
   - `one_instant(...)`: the same as a `with` block.
2. `tests/conftest.py`: a fixture holds the clock of `core.analysis.opportunity_builder` during every test, at the
   instant the test began. T2, T7 and the four other in-process tests are unchanged and no longer depend on timing.
   The hold is made through the test's own `monkeypatch` (see "What the whole-suite run found").
3. `tests/test_opp_rank_challenger_a2.py`: it runs as its own process, where `conftest.py` holds nothing, so it holds
   the clocks of the new builder and of the v1.27.2 base copy itself, at one instant, before its first build. One new
   check (37 instead of 36) proves both read that instant.
4. `tests/test_ob_cash_floor_pct.py`, four new tests (8 -> 12):
   - `test_t7a`: during a test the builder's clock stands still, held once (`held_layers` is 1) at the test's own
     start. This is the check that `conftest.py` is wired in.
   - `test_t7b`: with a clock that this test moves by 40 seconds between two builds, the builds differ (the failure
     of 4 Dec, made certain); inside `one_instant` they are equal although the clock underneath moves again.
   - `test_t7c`: the helpers themselves: one instant for every module given, the zone asked for, the naive reading,
     the rest of the class, release after an error, release twice.
   - `test_t7d`: after T7b and T7c, which install a clock of their own, no held clock is left under this test's
     hold (`held_layers` is 1).
5. `.github/workflows/ci.yml` 1.1.129 -> 1.1.130: `tests/test_ob_cash_floor_pct.py` joins the lean lane, so these
   checks are in a blocking lane.

No switch: this is how the tests run, not a behaviour of the product.

## What the whole-suite run found

The first version of the fixture released the hold itself (`with one_instant(module): yield`). The files changed and
the 30 builder files passed with it. The whole suite did not: 27 tests failed that pass on main, 24 in four
`test_portfolio_*` files and 3 in `test_switch_scan_wiring`. The portfolio tests read BLOCK where HOLD, TRIM, EXIT or
ADD was expected, or a result that was not ready for execution. In the reproduction below the builder's own words for
it were "UNVERIFIED_PRICE: quote as-of is in the future".

Cause: three existing test files install a clock of their own on the builder with `monkeypatch`
(`test_intraday_quote_refresh_contract`, `test_learning_guards`, `test_quote_epoch_producer`), and so do the new T7b
and T7c. `monkeypatch` is set up before this fixture, by the fixtures above it in `conftest.py`, so it is undone after
it. The fixture released its hold first, and the undo then put back what it had saved: the held clock. From that test
on the builder read a clock that had stopped, and it rejects a quote stamped more than 60 seconds ahead of its clock.
The 30 builder files together run for 27 seconds, which is why they passed.

Reproduced with `test_intraday_quote_refresh_contract`, then a 70-second wait, then six builder and portfolio files
(232 tests):

| Version | Result |
|---|---|
| First (the fixture releases the hold itself) | 60 failed, 172 passed |
| This one (the hold goes through `monkeypatch`) | 232 passed |

Now the hold is one more entry on the test's own `monkeypatch` list. One undo list puts everything back in reverse
order and ends at the real clock. `test_t7d` fails with the first version, every time.

A probe that checks after every test whether the builder's clock is the real one again:

| Run | Tests after which the clock was not the real one |
|---|---|
| First version, `test_intraday_quote_refresh_contract` and two more builder files | every test from the first one on |
| This version, the four files that install a clock and one more | none |
| This version, whole suite (8,956 tests) | none |

## Checks

| Check | Before (main) | After |
|---|---|---|
| The five test files named above, real clock | 131 passed | 135 passed |
| The 30 test files that use the builder, real clock | 751 passed, 2 skipped | 755 passed, 2 skipped |
| The same 30 files, clock moving 7 s at every reading | 6 failed, 745 passed, 2 skipped | 755 passed, 2 skipped |
| The own-process test, start delayed 2.80 to 3.05 s | 13 of 26 runs failed | 0 of 26 |
| The same, around the 9-second and 30-second steps too | - | 0 of 78 |
| Whole suite, real clock (local, Python 3.13) | CI: passed on main | 8,890 passed, 65 skipped, 1 failed: test_security_pins_libsmoke `test_l17_...`, which fails on this machine on main too (see above) |
| The 50 test files that read `ci.yml` | - | 1009 passed, 7 skipped |
| ruff `E9,F63,F7,F82` on `tests/` | - | clean |
| `scripts/audit_repository_workflows.py` | - | errors=0 warnings=0 |

Hand mutants, each run against the tests:

| Mutant | Caught by |
|---|---|
| The clock is not held (`now()` reads the running clock) | t7a |
| The instant comes from the real clock, not the module's own | t7c |
| `held_clock` without an instant reads the real clock, not the running one | t7c |
| Release does not put the clock back | t7b |
| Only the first module is held | t7c |
| Every module gets its own instant | t7c |
| The naive reading keeps its zone | t7c |
| The zone asked for is ignored | t7c |
| `one_instant` does not release after an error | t7c |
| The naive reading is UTC wall time, not local | t7c, on a machine whose zone is not UTC only |
| `conftest.py`: the fixture holds nothing | t7a |
| `conftest.py`: the fixture looks for another module name | t7a |
| `conftest.py`: the fixture is not autouse | t7a |
| `conftest.py`: the fixture releases the hold itself (the first version) | t7d |
| `conftest.py`: the clock is held twice, not directly on the running one | t7a |
| `held_layers` counts a layer that a class only inherits | t7c |
| `held_layers` counts only the class itself | t7c |
| Own-process test: no clock is held | its new check |
| Own-process test: only the new builder's clock is held | its new check |
| Own-process test: each builder is held separately | its new check |

20 of 20 caught. The one on the naive reading is equal to the original on a UTC machine such as the CI runner.

## Limits

- Only `datetime.now()` inside the builder stops. A quote that a test stamps later is ahead of the held clock by the
  test's own run time. The freshness rule accepts 60 seconds, so a test that stamps a quote more than 60 seconds
  after it began would read "quote as-of is in the future".
- A builder module that is not loaded yet when a test starts is not held for that test.
- A test that runs as its own process, or that also builds with a second copy of the builder, must call
  `hold_clock` itself. The docstring says so.
- A test that needs another clock installs its own (`monkeypatch.setattr(builder, "datetime", ...)`). That
  replaces the held one for that test.
- `hold_clock` and `one_instant` release by putting back the clock that was running at the hold. Inside such a block
  a module's clock must only be replaced in a way that is undone before the release. The docstring says so.
- Only the builder was examined. Other modules that write an age were not.

## Not fixed here

1. Five test files stamp their quotes when the file is imported, not inside a test: `test_ob_cap_no_new_money`,
   `test_ob_cash_floor_pct`, `test_ob_conviction_sizing`, `test_ob_research_diversify`, `test_ob_risk_sizing`. The
   builder treats a quote older than 15 minutes as not live. In both whole-suite runs of 4 Dec these files ran about
   7 minutes after pytest started. Measured by making the import-time stamps older:

   | Age of the import-time stamps | Result over the five files |
   |---|---|
   | 14 minutes | 62 passed |
   | 16 minutes | 26 failed (5, 4, 4, 7 and 6), 36 passed |

   So when the tests that run before them take more than 15 minutes, 26 tests fail together. The margin today is
   about 8 minutes. The fix is to stamp inside each test. (`test_ob_board_funding` and `test_ob_research_quote` stamp
   only their portfolio packet at import and pass at 16 minutes.)
2. test_ob_research_quote `test_q1`, `test_q2` and `test_b1` assert texts such as "3.0h old" against a quote stamped
   from the real clock. They would fail only if a test stood still for 3 minutes between two of its lines.

## Files

| File | Change |
|---|---|
| tests/conftest.py | the fixture that holds the builder's clock during every test |
| tests/decision_evidence_fixtures.py | `held_clock`, `hold_clock`, `one_instant` |
| tests/test_ob_cash_floor_pct.py | 4 new tests (8 -> 12) |
| tests/test_opp_rank_challenger_a2.py | holds both builders' clocks; 1 new check (36 -> 37) |
| .github/workflows/ci.yml | 1.1.129 -> 1.1.130: one test file in the lean lane |
| docs/evidence/ (this sheet) | new |

## Appendix: the plugin used for the sweep

Not part of the repository. Saved as `drift_clock.py` on `PYTHONPATH`, then
`python -m pytest -q -p drift_clock tests/...`.

```python
import datetime as _dt, importlib, sys
import pytest

STEP_S, MAX_STEPS = 7, 80
_state = {"n": 0}
_REAL = _dt.datetime


class _Moving(_REAL):
    @classmethod
    def now(cls, tz=None):
        _state["n"] += 1
        return _REAL.now(tz) + _dt.timedelta(seconds=STEP_S * min(_state["n"], MAX_STEPS))


def _install():
    mod = sys.modules.get("core.analysis.opportunity_builder")
    if mod is not None and getattr(mod, "datetime", None) is _REAL:   # never replace a clock a test installed
        mod.datetime = _Moving


def pytest_sessionstart(session):
    importlib.import_module("core.analysis.opportunity_builder")
    _install()


@pytest.hookimpl(tryfirst=True)       # before the fixtures: a held clock is held on top of this one
def pytest_runtest_setup(item):
    _state["n"] = 0
    _install()
```
