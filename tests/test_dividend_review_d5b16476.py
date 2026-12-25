import pytest
from tests.test_dividend_evidence import S, cut, ran, _env, _calendar_day  # noqa: F401
from tests.test_dividend_review_5bdf9f08 import NEAR, turn, plan, paying

B = "QQB.US"


@pytest.mark.parametrize("case", ["blank", "edited", "part", "whole"])
def test_unknown(monkeypatch, tmp_path, case):
    missing, small = paying(NEAR, None), paying(NEAR, .05)
    old = turn(monkeypatch, tmp_path, {B: [missing, small] if case == "part" else [missing]})
    if case == "edited":
        old[1][1][3] = .05
    now = turn(monkeypatch, tmp_path, {B: [small if case == "whole" else missing]}, old)
    assert (plan(monkeypatch, now) == "PICK") == (case == "whole")


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("suffix", ["IS", "LS", "TO"])
def test_listing(monkeypatch, tmp_path, suffix, reverse):
    monkeypatch.setenv("TFB_CALENDAR_SUFFIX_MAP", "on")
    s = "QQA." + suffix
    pair = (s, s + ".US")
    _, _, _, said, _, asked, _ = ran(monkeypatch, tmp_path, {s: [paying(NEAR, 8.13)]},
                                     main=pair[::-1] if reverse else pair)
    assert said["known"] == {s: [[NEAR, 8.13, "USD"]]}, (asked, said)


@pytest.mark.parametrize("other", ["QQA", "QQA.US", "QQAB"])
def test_conflict(monkeypatch, other):
    kinds, _, _, book = cut(monkeypatch, change={"unread": {other: "failed: timeout"}})
    assert (kinds["QQA.US"] == "PICK") == (other == "QQAB")
    assert bool(S.held(book)["primary"]) == (other != "QQAB")


@pytest.mark.parametrize("short,long", [("L", "LSE"), ("KL", "KLSE"), ("NS", "NSE")])
def test_one_request(monkeypatch, tmp_path, short, long):
    monkeypatch.setenv("TFB_CALENDAR_SUFFIX_MAP", "on")
    pair = ("QQA." + short, "QQA." + long)
    _, _, _, _, _, asked, _ = ran(monkeypatch, tmp_path, {}, main=pair)
    assert [s for s, _ in asked] == [pair[1]]
