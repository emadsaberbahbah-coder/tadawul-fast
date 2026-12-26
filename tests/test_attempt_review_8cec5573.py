import datetime as dt

import pytest

from tests.test_calendar_attempts import DAY_, FIRST, R, S, SECOND, Slow


@pytest.mark.parametrize("job", ["seal", "first"])
@pytest.mark.parametrize("race", [False, True])
@pytest.mark.parametrize("offset", [0, 84])
def test_pending_must_not_skip_a_due_withdrawal(monkeypatch, job, race, offset):
    T = S.T
    start = T.NOW + dt.timedelta(minutes=offset)
    monkeypatch.setattr(T, "NOW", start)
    pair = [T.row(), T.row("QQB.US", Rank=901, labels=SECOND)]
    opened = T.receipt(T.run(pair))

    class Store(Slow):
        def add(self, r, job_id):
            if self.pending and job_id == FIRST + "_1":
                self.land()
            if (job == "seal" and race and r["kind"] == R.REHEARSAL + "primary"
                    and r["row_kind"] == "seal" and job_id not in self.names):
                self.names[job_id] = "running"
                raise ConnectionError()
            return super().add(r, job_id)

    s = Store(now=start, hold=int(job == "first"))
    if job == "first":
        with pytest.raises(ConnectionError):
            R.record(s, opened, "1")
        if not race:
            s.land()
        i = 0
    else:
        R.record(s, opened, "1", lambda: ["calendar"])
        if race:
            with pytest.raises(ConnectionError):
                R.record(s, opened, "2")
        i = 1
    s.now += dt.timedelta(minutes=5)
    monkeypatch.setattr(T, "NOW", s.now)
    after = pair.copy()
    after[i] = dict(pair[i], Status="INVALIDATED")
    at = s.now - dt.timedelta(minutes=1)
    gone = T.gone(after, at=at.strftime("%Y-%m-%dT%H:%M:%SZ"))
    src, sym = R.SOURCES[i], pair[i]["Symbol"]
    assert R.withdrawn_since(opened, gone, src, s.now) == [sym]
    try:
        R.record(s, gone, "3")
    except R.Pending:
        pass
    assert R.REHEARSAL + src in R.sealed(s.data, DAY_)
    assert list(R.withdrawals_of(s.data, DAY_, True)) == [(src, sym)]
