import pytest

from core.symbols.security import security_key
from scripts.exit_plan import book_symbol
from tests.test_dividend_evidence import S, Sheet, _calendar_day, _env, drow  # noqa: F401
from tests.test_dividend_review_5bdf9f08 import NEAR, turn

SPELLINGS = ["QQA B", "QQA/B", "QQA.B", "QQA-B", "QQAB"]


@pytest.mark.parametrize("broker", SPELLINGS)
def test_key(broker):
    expected = "QQAB.US" if broker == "QQAB" else "QQA-B.US"
    assert security_key(book_symbol(broker)) == security_key(expected)


@pytest.mark.parametrize("broker", SPELLINGS)
@pytest.mark.parametrize("again", [False, True])
def test_day(monkeypatch, tmp_path, broker, again):
    S.one_seat(monkeypatch)
    names = ("QQA-B.US", "QQB.US")
    old = turn(monkeypatch, tmp_path, {}, names=names)
    old[1].append(drow(book_symbol(broker), NEAR))
    grid, tab, saved = turn(monkeypatch, tmp_path, {}, old, names=names) if again else old

    def edit(rows):
        return [[names[0] if x == "QQA.US" else x for x in row] for row in rows]

    monkeypatch.setattr(S, "SOURCES", edit(S.SOURCES))
    b = S.tabs(qual=edit(S.both(80, 60)), cal=grid, run_of=saved, Dividend_Events=Sheet(tab))
    assert S.run(b, monkeypatch=monkeypatch) == 0
    assert (S.kinds(b)[names[0]] == "PICK") == (broker == "QQAB")
