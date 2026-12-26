import datetime as dt

import pytest

from tests.test_calendar_attempts import DAY_, LIST2, MAIN, Landing, R, S, Stuck, _all_gone, _both, _taken


@pytest.mark.parametrize("of_record", [False, True])
@pytest.mark.parametrize("when", ["initial", "body", "seal", "calendar"])
@pytest.mark.parametrize("end", ["ok", "lost", "open", "blocked"])
def test_due_before_next_grant(monkeypatch, of_record, when, end):
    grant = "seal" if when in ("initial", "body") else "proof"

    class Store(Landing):
        def add(self, r, job_id):
            if end == "open" and self._is(r, (grant, MAIN)):
                self.now = R.window_of(DAY_)[1]
            return super().add(r, job_id)

    s = Store(hold=1, now=S.T.NOW + dt.timedelta(minutes=84))
    _, opened, gone = _both(monkeypatch, s, of_record)
    with pytest.raises(ConnectionError):
        R.record(s, opened, "1", lambda: ["calendar"])
    assert not R.sealed(s.data, DAY_) and len(s.pending) == 1
    late, s.lands = gone(1), when
    if when == "initial":
        s.land()

    def still():
        if when == "calendar" and s.pending and any(s._is(r, ("seal", MAIN)) for r in s.data):
            s.land()
        return []

    if end in ("lost", "blocked"):
        s.stuck = (grant, MAIN) if end == "lost" else ("withdrawal", LIST2)
        with pytest.raises(ConnectionError, match="the load is under way"):
            R.record(s, late, "2", still)
    else:
        R.record(s, late, "2", still)
    ns = "" if of_record else R.REHEARSAL
    have = R.sealed(s.data, DAY_)
    assert ns + LIST2 in have
    if end == "blocked":
        assert ns + MAIN not in have
    else:
        assert _taken(s, of_record) == [(LIST2, "QQB.US")]
        if end == "ok":
            assert ns + MAIN in have


def test_keep_first_failure(monkeypatch):
    class Store(Stuck):
        def rows(self, day):
            if "withdrawal_proof" in self.kinds():
                raise TimeoutError("final read")
            return super().rows(day)

    s = Store()
    pair, opened, _ = _both(monkeypatch, s)
    R.record(s, opened, "1")
    late, s.stuck = _all_gone(monkeypatch, s, pair), ("withdrawal", MAIN)
    with pytest.raises(ConnectionError, match="the load is under way"):
        R.record(s, late, "2")
