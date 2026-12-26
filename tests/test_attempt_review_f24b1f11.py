import pytest

from scripts.exit_plan import book_symbol
from tests import test_decision_receipt as T
from tests.test_calendar_attempts import R, S, SECOND, listed, lot, sealed, table
from tests.test_calendar_attempts import _calendar_day, _env, fills  # noqa: F401


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("other", ["QQA-B.US", "QQA.B.US", "QQAB.US"])
@pytest.mark.parametrize("status", ["OPEN", "WAIT"])
def test_two_seals(reverse, other, status):
    cuts = [[T.row("QQA-B.US", status=status), T.row("QQB.US", status="CHECK", labels=SECOND, Rank=901)],
            [T.row("QQB.US", status="CHECK"), T.row(other, labels=SECOND, Rank=901)]]
    s = T.Store()
    for i, rows in enumerate(reversed(cuts) if reverse else cuts):
        page = [*T.REB_PAGE[:-1], ["1", rows[1]["Symbol"]]]
        reb = dict(T.listed(page=page), page_sha256=T.pp.page_sha(page, "rebound_watch"))
        r = T.receipt(T.bound(rows, reb=reb))
        assert sum(x["day"] == "technical" for x in r["sources"].values()) == 1
        R.record(s, r, str(i))
    end = R.decision_of(s.data, T.DAY1.isoformat(), True)
    names = [T.pp.security_key(x["symbol"]) for v in end["sources"].values()
             for x in v["decisions"] if x["decision"] in T.pp.RETAINED]
    assert len(names) == len(set(names)) == (2 if other == "QQAB.US" else 1)


@pytest.mark.parametrize("code", ["QQZ-B.US", "QQZ.B.US", "QQZB.US"])
def test_sector(fills, monkeypatch, tmp_path, code):
    S.one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_SECTOR_HELD_MAX", "2")
    held = [S.src(s, "50", "70", "51", "Technology") for s in ("QQZ-B.US", "QQC.US")]
    monkeypatch.setattr(S, "SOURCES", [*S.SOURCES, *held])
    b = S.tabs(qual=S.both(80, 60), _Portfolio_CostBasis=table(lot(code), lot("QQC.US")))
    day, _ = sealed(b, monkeypatch, tmp_path)
    assert day == "BUY"
    assert (S.kinds(b)["QQA.US"] == "PICK") == (code == "QQZB.US")


@pytest.mark.parametrize("broker", ["QQA B", "QQA/B", "QQA.B", "QQA-B", "QQAB"])
def test_held(fills, monkeypatch, tmp_path, broker):
    name = book_symbol(broker)
    b = listed(monkeypatch, "QQA-B.US", "QQB.US",
               _Portfolio_CostBasis=table(lot(name, day="2026-10-01")))
    day, _ = sealed(b, monkeypatch, tmp_path)
    assert day == "BUY"
    assert (S.kinds(b)["QQA-B.US"] == "PICK") == (broker == "QQAB")
