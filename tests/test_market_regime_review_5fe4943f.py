import json
from urllib.error import HTTPError

import pytest

from scripts import daily_plan as dp
from tests.test_market_regime import CUT, TUE, Resp, _at, _fast, _hosts, _said, mr  # noqa: F401


@pytest.mark.parametrize("quote", [None, (701, 21, 0), (701, 23, 0), (683, 21, 0)])
def test_complete_bar_wins(quote):
    head = (quote[0], _at(12, 22, *quote[1:])) if quote else None
    hosts = _hosts(_said(TUE, empty=[TUE], head=head), _said(TUE))
    state = mr.read(CUT, hosts)
    assert dp.regime_rule(state, "enforce", ["weak"], ["USD"])["blocks"]


@pytest.mark.parametrize("minutes", [1, 59])
def test_no_future_quote(minutes):
    head = (701, _at(12, 22, 21, minutes))
    got = mr.read(_at(12, 22, 21, 0), _hosts(_said(TUE, empty=[TUE], head=head)))
    assert not got["ok"]


@pytest.mark.parametrize("code", [404, 503])
def test_other_host(code):
    hosts = _hosts(_said(TUE))

    def opener(req, timeout):
        if mr.YAHOO_HOSTS[0] in req.full_url:
            raise HTTPError(req.full_url, code, "no bar", {}, None)
        return hosts(req, timeout)

    assert mr.read(CUT, opener) == mr.read(CUT, hosts)


@pytest.mark.parametrize("quote", [None, 26.0])
def test_open_vix(quote):
    tick = _at(12, 22, 21, 5)
    hosts = _hosts(_said(TUE, vix=26, vix_head=(quote, tick) if quote else None))

    def opener(req, timeout):
        data = json.loads(hosts(req, timeout).read())
        if "VIX" in req.full_url:
            meta = data["chart"]["result"][0]["meta"]
            meta["currentTradingPeriod"] = {"regular": {
                "start": _at(12, 22, 14, 30).timestamp(), "end": _at(12, 22, 21, 15).timestamp()}}
        return Resp(json.dumps(data).encode())

    got = mr.read(_at(12, 22, 21, 6), opener)
    assert not got["ok"] or got["metrics"]["vix"] is None


@pytest.mark.parametrize("n", [250, 249, 51])
def test_high(n):
    full = [1000.0] + [700.0] * 249
    got = mr.read(CUT, _hosts(_said(TUE, full[-n:]), _said(TUE, full)))
    assert got["ok"] and got["deep"] and got["label"] == "drawdown"


@pytest.mark.parametrize("h", [21, 23])
def test_quote_only(h):
    quotes = _said(TUE, empty=[TUE], head=(701, _at(12, 22, h, 0)))
    assert not mr.read(CUT, _hosts(quotes))["ok"]


@pytest.mark.parametrize("hole", [False, True])
def test_one_basis(hole):
    hosts = _hosts(_said(TUE, [703.0] * 249 + [700.0]))

    def opener(req, timeout):
        data = json.loads(hosts(req, timeout).read())
        if "/SPY?" in req.full_url:
            prices = [700.0] * 250
            if hole and mr.YAHOO_HOSTS[0] in req.full_url:
                prices[-2] = None
            data["chart"]["result"][0]["indicators"]["adjclose"] = [{"adjclose": prices}]
        return Resp(json.dumps(data).encode())

    assert mr.read(CUT, opener)["label"] == "calm"
