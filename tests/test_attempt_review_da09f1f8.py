import datetime as dt

import pytest

from tests.test_calendar_attempts import DAY_, FIRST, LIST2, MAIN, Landing, R, S, Stuck, _all_gone, _both, _taken


@pytest.mark.parametrize("of_record", [False, True])
@pytest.mark.parametrize("when", ["before", "during"])
@pytest.mark.parametrize("end", ["ok", "stuck", "dead"])
def test_new_work_during_withdrawal(monkeypatch, of_record, when, end):
    s = Landing(now=S.T.NOW + dt.timedelta(minutes=84))
    pair, opened, _ = _both(monkeypatch, s, of_record)
    ns = "" if of_record else R.REHEARSAL
    R.record(s, opened, "1", lambda: ["calendar"])
    s.hold = 1
    with pytest.raises(ConnectionError):
        R.record(s, opened, "2")
    assert set(R.sealed(s.data, DAY_)) == {ns + LIST2} and len(s.pending) == 1
    late = _all_gone(monkeypatch, s, pair, of_record)
    if when == "before":
        s.land()
    else:
        s.lands = "withdrawal"
    if end == "ok":
        R.record(s, late, "3")
    else:
        setattr(s, end, ("withdrawal_proof", LIST2))
        with pytest.raises(ConnectionError if end == "stuck" else RuntimeError):
            R.record(s, late, "3")
    assert s.now < R.window_of(DAY_)[1]
    assert set(R.sealed(s.data, DAY_)) == {ns + MAIN, ns + LIST2}
    assert R.withdrawn_since(opened, late, MAIN, s.now) == ["QQA.US"]
    expected = {(MAIN, "QQA.US")}
    if end == "ok":
        expected.add((LIST2, "QQB.US"))
    assert set(_taken(s, of_record)) == expected
    assert s.kinds().count("withdrawal_proof") == len(expected)


@pytest.mark.parametrize("failure", ["final_read", "withdrawal", None])
def test_original_grant_stop(monkeypatch, failure):
    class Lands(Stuck):
        def add(self, r, job_id):
            if self.pending and job_id == FIRST + "_1":
                self.land()
            return super().add(r, job_id)

        def rows(self, day):
            if failure == "final_read" and "withdrawal_proof" in self.kinds():
                raise TimeoutError("last check")
            return super().rows(day)

    s = Lands(hold=1)
    _, opened, gone = _both(monkeypatch, s)
    with pytest.raises(ConnectionError):
        R.record(s, opened, "1")
    if failure == "withdrawal":
        s.stuck = ("withdrawal", MAIN)
    with pytest.raises(R.Pending, match="the first proof of the session was written by another job"):
        R.record(s, gone(0), "2")
