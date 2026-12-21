"""Synthetic, attributable price observations for decision contract tests.

The HTTP acquisition boundary has separate tests. These fixtures represent
its successful output without calling a provider or disabling ticket guards.
"""
from datetime import datetime, timezone
import contextlib
import copy
import json

_PORTFOLIO_CAPTURES = {}


def observed_price_fields():
    instant = datetime.now(timezone.utc).isoformat()
    return {"data_provider": "yahoo", "last_updated_utc": instant,
            "acquisition_status": "success", "acquisition_provider": "yahoo",
            "acquisition_acquired_at": instant, "acquisition_quote_asof": instant}


PRICE_TIMES = ("last_updated_utc", "acquisition_acquired_at", "acquisition_quote_asof", "Last Updated (UTC)")


def refresh_observed(module):
    """Give the evidence a test module names in IMPORT_EVIDENCE the time of this test, in place; returns how many
    rows and portfolios were given it.

    A module that builds its rows once (ROWS = [_row(...)]) stamps them when pytest COLLECTS it. The builder rejects
    a price, and the reconciliation a portfolio capture, that is more than 15 minutes old, so in a long run the
    module's tests fail although nothing in them changed: ten did on 21 Dec 2026, in a lane that reached these
    modules about 18 minutes after collection. tests/conftest.py calls this at the start of every test.

    IMPORT_EVIDENCE is the module's own list of what may be refreshed: lists of rows, and portfolios made by
    observed_portfolio(). Nothing else in the module is touched, so a row a test made stale stays stale. In what is
    named only times change: the provider fields, the prices and every other value stay as the module wrote them."""
    now = datetime.now(timezone.utc).isoformat()
    done = {"rows": 0, "portfolios": 0}

    def fresh(rows):
        for row in rows:
            for field in PRICE_TIMES:
                if field in row:
                    row[field] = now
        return len(rows)

    for value in getattr(module, "IMPORT_EVIDENCE", ()):
        if isinstance(value, list):
            done["rows"] += fresh(value)
            continue
        evidence = value["reconciliation_evidence"]
        fresh(value["holdings"])
        evidence["captured_at"] = now
        for account in evidence["accounts"]:
            account["positions_asof"] = account["cash_asof"] = now
        for proof in evidence["fx_rates"]:
            proof["asof"] = now
        done["portfolios"] += 1
    _PORTFOLIO_CAPTURES.clear()          # a capture kept from an earlier module ages the same way
    return done


def observed_portfolio(portfolio, fx_rates=None):
    """Complete synthetic custody/cash/valuation state for allocator tests.

    Reuse one immutable capture for an identical research/allocation input.
    Supplied evidence is never repaired, so adversarial packet tests remain
    adversarial. These fixtures do not represent a connected account.
    """
    if portfolio.get("reconciliation_evidence") is not None:
        return copy.deepcopy(portfolio)
    rates = {"SAR": 1, **(fx_rates or {})}
    key = json.dumps([portfolio, rates], sort_keys=True, default=str)
    if key in _PORTFOLIO_CAPTURES:
        return copy.deepcopy(_PORTFOLIO_CAPTURES[key])
    out = copy.deepcopy(portfolio)
    out["holdings_input_incomplete"] = False
    holdings = out.setdefault("holdings", [])
    remainder = out.get("portfolio_value_sar", 0) - sum(h.get("value_sar", 0) for h in holdings)
    if remainder > 0:
        holdings.append({"symbol": "SYNTHHELD.SR", "sector": "Unknown",
                         "currency": "SAR", "quantity": 1,
                         "value_sar": remainder})
    instant = datetime.now(timezone.utc).isoformat()
    positions, links = [], []
    for index, holding in enumerate(holdings):
        holding.setdefault("currency", "SAR")
        holding.setdefault("quantity", 1)
        holding.setdefault("current_price", holding["value_sar"] / holding["quantity"] / float(rates[holding["currency"]]))
        holding.update(observed_price_fields())
        positions.append({"instrument_id": "synthetic-" + str(index),
                          "symbol": holding["symbol"], "currency": holding["currency"],
                          "quantity": holding["quantity"]})
        links.append({"row_index": index, "account_id": "synthetic-account",
                      "instrument_id": "synthetic-" + str(index), "position_symbol": holding["symbol"],
                      "symbol": holding["symbol"], "currency": holding["currency"]})
    # Price fixture creation can occur just after the first instant. Capture
    # the complete packet after its component observations.
    instant = datetime.now(timezone.utc).isoformat()
    out["reconciliation_evidence"] = {
        "schema_version": 1, "source_ref": "synthetic://allocator-test",
        "captured_at": instant,
        "accounts": [{"account_id": "synthetic-account", "positions_asof": instant,
                      "positions_complete": True, "positions": positions,
                      "cash_asof": instant, "cash_complete": True,
                      "cash": [{"currency": "SAR", "settled_cash": out.get("cash_available_sar", 0),
                                "reserved_cash": 0, "reservations_complete": True}]}],
        "holding_links": links, "funding_accounts": ["synthetic-account"],
        "fx_rates": [{"currency": currency, "rate_to_sar": rate,
                      "asof": instant, "source_ref": "synthetic://allocator-FX"}
                     for currency, rate in rates.items() if currency != "SAR"],
    }
    _PORTFOLIO_CAPTURES[key] = copy.deepcopy(out)
    return out


def build_with_observed_inputs(builder, rows, criteria=None, portfolio=None,
                               fx_rates=None, upstream_meta=None):
    return builder.build_opportunity_payload(
        rows, criteria=criteria,
        portfolio=observed_portfolio(portfolio or {}, fx_rates),
        fx_rates=fx_rates, upstream_meta=upstream_meta)


def held_clock(running, instant=None):
    """A copy of the clock class `running` whose `now()` is one instant (by default: its reading at this call)."""
    if instant is None:
        instant = running.now(timezone.utc)

    class Held(running):
        _tfb_held_clock = True

        @classmethod
        def now(cls, tz=None):
            return instant.astimezone(tz) if tz is not None else instant.astimezone().replace(tzinfo=None)

    return Held


def held_layers(clock) -> int:
    """How many held clocks a clock class is made of: 1 during a test, 0 outside one. More than 1 means a held
    clock was left behind by an earlier test and the current hold sits on top of it."""
    return sum(1 for cls in getattr(clock, "__mro__", ()) if cls.__dict__.get("_tfb_held_clock"))


def hold_clock(builder, *more):
    """Hold `datetime.now()` of the given builder modules at one instant; returns the call that lets it run again.

    Two builds of one input agree in everything except what the wall clock sets: the build's own stamp and the age
    of each quote at that build (`freshness_detail.age_min` to 0.1 minute, the gate text "live Nm old",
    `trust_detail.age_hours` to 0.1 hour). Builds that are compared must be made at one instant; otherwise a
    rounding step of an age can fall between them. On 4 Dec 2026 `test_ob_cash_floor_pct::test_t7_idempotent` failed
    that way on one of two runs of one commit, and six more tests compared builds the same way.

    tests/conftest.py does this for `core.analysis.opportunity_builder` during every test, through `monkeypatch`.
    Call this yourself where that cannot reach: a test that runs as its own process, or one that also builds with a
    second copy of the builder (pass both modules: they get the same instant).

    The instant is read from the first module's own clock, so a clock a test installed is respected. Only
    `datetime.now()` inside the given modules stops: a fixture stamp taken after the hold is ahead of that clock,
    which the freshness rule accepts for 60 seconds.

    Release puts back the clock that was running at the hold. Inside the block, replace a module's clock only in a
    way that is undone before the release: an undo that runs later would put the held clock back for good."""
    instant = builder.datetime.now(timezone.utc)
    held = []
    for module in (builder,) + more:
        held.append((module, module.datetime))
        module.datetime = held_clock(module.datetime, instant)

    def release():
        while held:
            module, running = held.pop()
            module.datetime = running
    return release


@contextlib.contextmanager
def one_instant(builder, *more):
    """Every build made inside the block reads one clock instant (see hold_clock)."""
    release = hold_clock(builder, *more)
    try:
        yield
    finally:
        release()
