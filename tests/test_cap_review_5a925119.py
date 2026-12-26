import pytest

from tests import test_selection_evidence as S
from tests.test_selection_evidence import _calendar_day, _env  # noqa: F401


@pytest.mark.parametrize("board", ["", "30"])
@pytest.mark.parametrize("price", ["50", "$50.00", "5.00E+01", "5.00E+01 USD", "500E-1"])
def test_one_price(monkeypatch, tmp_path, board, price):
    S.one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_STABLE", "strict")
    monkeypatch.setenv("TFB_PLAN_ROI_CAP", "on")
    qual = S.both(80, 60)
    qual[0][S.QH.index("Engine ROI % (12M)")] = board
    b = S.tabs(qual=qual)
    row = b.tabs["Global_Markets"].values[1]
    row[S.HEAD.index("Current Price")] = price
    row[S.HEAD.index("Forecast Price 12M")] = "65"
    assert S.run(b, now=S.utc("11:00"), monkeypatch=monkeypatch) == 0
    store = S.T.Store()
    assert S.receipt_step(b, store, S.utc("11:05"), tmp_path) == 0
    primary = S.R.decision_of(S.stored(store), "2026-11-10", True)["sources"]["primary"]
    assert primary["day"] == "BUY"
    ticket = primary["decisions"][0]["recommended"]
    seen = S.record(b)["cut"]["considered"]["primary"]["QQA.US"]
    if not board:
        assert seen["cap"]["roi12"] == 30.0
    assert (seen["price"], float(ticket["Entry"]), int(ticket["Qty"]), float(ticket["Stop"])) == (50, 50, 22, 46)
