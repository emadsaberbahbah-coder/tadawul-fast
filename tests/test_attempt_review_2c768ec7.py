import datetime as dt

import pytest

from tests.test_calendar_attempts import DAY_, LIST2, MAIN, Landing, R, S, _both, _taken


@pytest.mark.parametrize("of_record", [False, True])
@pytest.mark.parametrize("changed", [False, True])
@pytest.mark.parametrize("completed_by_other", [False, True])
def test_calendar_after_intervening_withdrawal(monkeypatch, of_record, changed, completed_by_other):
    class Store(Landing):
        delay = 0

        def add(self, r, job_id):
            if r["row_kind"] == "withdrawal_proof" and r["run_id"] == "other" and not self.delay:
                if completed_by_other:
                    self.pending.append((r, job_id))
                    self.names[job_id] = "running"
                    self.delay = 2
                raise ConnectionError("lost reply")
            return super().add(r, job_id)

        def rows(self, day):
            if self.delay:
                if self.delay == 1:
                    self.now += dt.timedelta(seconds=6)
                    self.land()
                self.delay -= 1
            return super().rows(day)

    s = Store(now=S.T.NOW + dt.timedelta(minutes=80))
    _, opened, gone = _both(monkeypatch, s, of_record)
    R.record(s, opened, "first", lambda: ["calendar"])
    ns = "" if of_record else R.REHEARSAL
    assert set(R.sealed(s.data, DAY_)) == {ns + LIST2}
    late, calls = gone(1), []

    def still():
        calls.append(s.now)
        if len(calls) == 2:
            with pytest.raises(ConnectionError, match="lost reply"):
                R.record(s, late, "other")
        return ["calendar"] if changed and "withdrawal_proof" in s.kinds() else []

    word = R.record(s, opened, "current", still)
    assert _taken(s, of_record) == [(LIST2, "QQB.US")]
    assert s.kinds().count("withdrawal_proof") == 1
    assert (ns + MAIN in R.sealed(s.data, DAY_)) is not changed, (word, calls)
    assert len(calls) == 3
    assert ("withdrawn since" in word) is not completed_by_other
