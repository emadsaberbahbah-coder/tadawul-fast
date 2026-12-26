import json

import pytest

from tests.test_market_regime import Resp, TUE, _at, _fast, _hosts, _said, mr  # noqa: F401


@pytest.mark.parametrize("second", ["open", "missing", "incomplete", "previous"])
@pytest.mark.parametrize("minute", [6, 16])
@pytest.mark.parametrize("baseline", ["weak", "calm"])
def test_live_index(second, minute, baseline):
    closes = None if baseline == "weak" else [700.0] * 250
    hosts = _hosts(_said(TUE, closes=closes, vix=26.0))

    def opener(req, timeout):
        data = json.loads(hosts(req, timeout).read())
        if "VIX" in req.full_url:
            meta = data["chart"]["result"][0]["meta"]
            how = "open" if mr.YAHOO_HOSTS[0] in req.full_url else second
            day = 21 if how == "previous" else 22
            times = {"start": _at(12, day, 14, 30).timestamp(),
                     "end": _at(12, day, 21, 15).timestamp()}
            if how == "incomplete":
                del times["start"]
            if how != "missing":
                meta["currentTradingPeriod"] = {"regular": times}
        return Resp(json.dumps(data).encode())

    got = mr.read(_at(12, 22, 21, minute), opener)
    assert got["label"] == (baseline if minute < 15 else "stress")
    assert got["metrics"]["vix"] == (None if minute < 15 else 26.0)
