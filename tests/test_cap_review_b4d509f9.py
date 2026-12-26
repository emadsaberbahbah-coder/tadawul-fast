import pytest

from tests import test_selection_evidence as S
from tests.test_selection_evidence import _env, _calendar_day  # noqa: F401


@pytest.mark.parametrize("price,forecast,pick", [
    ("50", "70", False), ("50", "7.00E+01", False),
    ("50", "66", True), ("50", "6.60E+01", True),
    ("50", "67", False), ("50", "6.70E+01", False),
    ("50.0003", "67.0004", True), ("50.0003", "67.0005", False),
])
def test_blank_cap(monkeypatch, price, forecast, pick):
    S.one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_STABLE", "strict")
    monkeypatch.setenv("TFB_PLAN_ROI_CAP", "on")
    qual = S.both(80, 60)
    qual[0][S.QH.index("Engine ROI % (12M)")] = ""
    b = S.tabs(qual=qual)
    row = b.tabs["Global_Markets"].values[1]
    row[S.HEAD.index("Current Price")] = price
    row[S.HEAD.index("Forecast Price 12M")] = forecast
    assert S.run(b, monkeypatch=monkeypatch) == 0
    assert S.held(b)["primary"] == []
    assert (S.kinds(b)["QQA.US"] == "PICK") is pick
