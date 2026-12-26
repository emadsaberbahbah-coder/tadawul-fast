import datetime as dt

import pytest

from tests.test_calendar_attempts import DAY_, LIST2, MAIN, R, S, Stuck, _both, _taken


@pytest.mark.parametrize("failure", [None, "body", "seal", "proof", "slow"])
@pytest.mark.parametrize("of_record", [False, True])
def test_due_before_unrelated_grant(monkeypatch, failure, of_record):
    class Store(Stuck):
        def add(self, row, job_id):
            if failure == "slow" and row["row_kind"] == "proof" and row["kind"].endswith(MAIN):
                self.now = R.window_of(DAY_)[1]
            return super().add(row, job_id)

    s = Store(now=S.T.NOW + dt.timedelta(minutes=84))
    _, opened, gone = _both(monkeypatch, s, of_record)
    R.record(s, opened, "1", lambda: ["calendar"])
    late = gone(1)
    assert R.withdrawn_since(opened, late, LIST2, s.now) == ["QQB.US"]
    if failure:
        s.stuck = (failure, MAIN)
    try:
        R.record(s, late, "2")
    except ConnectionError:
        pass
    assert _taken(s, of_record) == [(LIST2, "QQB.US")]


@pytest.mark.parametrize("busy", [MAIN, LIST2])
def test_two_withdrawals(monkeypatch, busy):
    s = Stuck()
    pair, opened, _ = _both(monkeypatch, s)
    R.record(s, opened, "1")
    s.now += dt.timedelta(minutes=5)
    monkeypatch.setattr(S.T, "NOW", s.now)
    late = S.T.gone([dict(r, Status="INVALIDATED") for r in pair], at="2027-01-04T13:04:00Z")
    assert R.withdrawn_since(opened, late, MAIN, s.now) == ["QQA.US"]
    assert R.withdrawn_since(opened, late, LIST2, s.now) == ["QQB.US"]
    s.stuck = ("withdrawal", busy)
    with pytest.raises(ConnectionError):
        R.record(s, late, "2")
    with pytest.raises(R.Pending):
        R.record(s, late, "3")
    assert _taken(s) == ([(LIST2, "QQB.US")] if busy == MAIN else [(MAIN, "QQA.US")])
