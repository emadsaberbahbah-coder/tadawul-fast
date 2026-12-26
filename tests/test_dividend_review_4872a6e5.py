import pytest
from tests.test_dividend_evidence import _calendar_day, _env, dp, sync, drow, pp, ran  # noqa: F401
from tests.test_dividend_review_5bdf9f08 import NEAR, turn, plan, paying

B = "QQB.US"


@pytest.mark.parametrize("shape", ["as_is", "title", "second_date", "second_symbol"])
def test_tab(monkeypatch, tmp_path, shape):
    prior = turn(monkeypatch, tmp_path, {})
    read = sync.dividend_read

    def edited(book, *a):
        grid = book.tabs["Dividend_Events"].values
        grid.append(drow(B, NEAR))
        if shape == "title":
            grid.insert(0, ["Upcoming distributions"])
        if shape.startswith("second"):
            grid[0][7] = "Ex-Div Date" if shape == "second_date" else "Symbol"
            grid[1][7] = "2026-12-21" if shape == "second_date" else "QQX.US"
        assert dp.dividend_rows(grid)[B][0][0].isoformat() == NEAR
        return read(book, *a)

    monkeypatch.setattr(sync, "dividend_read", edited)
    now = turn(monkeypatch, tmp_path, {}, prior)
    assert now is None or plan(monkeypatch, now) != "PICK"


@pytest.mark.parametrize("listing,endpoint", [("L", "LSE"), ("KL", "KLSE"), ("NS", "NSE"), ("TO", "TO")])
def test_own_code(monkeypatch, tmp_path, listing, endpoint):
    monkeypatch.setenv("TFB_CALENDAR_SUFFIX_MAP", "on")
    name = "QQA." + listing
    by = {"QQA." + endpoint: [paying(NEAR, 8.13, code=name)]}
    old = turn(monkeypatch, tmp_path, by, names=(name,))
    now = turn(monkeypatch, tmp_path, {}, old, names=(name,))
    assert pp.security_key(name) == pp.security_key("QQA." + endpoint)
    if now is not None:
        producer = pp.read_producer(now[2], "calendar_sync")
        word, known = pp.dividend_answer(producer, name)
        assert word != "answered" or NEAR in [r[0] for r in known], (word, known)


@pytest.mark.parametrize("suffix", ["IS", "LS", "TO", "L"])
def test_two_listings(monkeypatch, tmp_path, suffix):
    monkeypatch.setenv("TFB_CALENDAR_SUFFIX_MAP", "on")
    listing = "QQA." + suffix
    share = listing + ".US"
    assert pp.security_key(share) != pp.security_key(listing)
    by = {"QQA-" + suffix + ".US": [paying(NEAR, .05, code=listing)]}
    _, _, _, said, *_ = ran(monkeypatch, tmp_path, by, main=(listing, share))
    assert share not in said["answered"] and share not in said["known"], said
