import datetime as dt

import pytest

from tests.test_calendar_attempts import DAY_, LIST2, MAIN, R, S, SECOND, Stuck, _taken


@pytest.mark.parametrize("of_record", [False, True])
@pytest.mark.parametrize("count", [1, 2])
@pytest.mark.parametrize("when", ["before", "during"])
@pytest.mark.parametrize("tight", [False, True])
def test_completed_proof_leaves_time_for_the_next_purchase(monkeypatch, of_record, count, when, tight):
    class Store(Stuck):
        left = reads = 0
        held = None
        ticking = False

        def add(self, r, job_id):
            if self.left and r["row_kind"] == "withdrawal_proof":
                self.left -= 1
                if not self.left:
                    self.held = r, job_id
                    self.names[job_id] = "running"
                raise ConnectionError("lost reply")
            if self.ticking:
                self.now += dt.timedelta(seconds=2)
            return super().add(r, job_id)

        def rows(self, day):
            if self.ticking:
                self.reads += 1
                self.now += dt.timedelta(seconds=1)
                if self.reads == (1 if when == "before" else 2):
                    r, job_id = self.held
                    del self.names[job_id]
                    assert super().add(r, job_id)
            return super().rows(day)

    def cls(doc):
        return dict(doc, **{"class": "of record", "rehearsal_because": []}) if of_record else doc

    t, s = S.T, Store()
    opens = R.window_of(DAY_)[1]
    picks = [t.row(), t.row("QQB.US", Rank=2)][:count] + [t.row("QQF.US", Rank=901, labels=SECOND)]
    first = cls(t.receipt(t.run(picks)))
    R.record(s, first, "1")
    s.now = opens - dt.timedelta(minutes=1)
    monkeypatch.setattr(t, "NOW", s.now)
    old = [dict(x, Status="INVALIDATED") for x in picks[:-1]] + picks[-1:]
    prior = cls(t.gone(old, at="2027-01-04T14:27:00Z"))
    s.left = count
    with pytest.raises(ConnectionError):
        R.record(s, prior, "2")
    assert s.held and not _taken(s, of_record)

    s.now = opens - dt.timedelta(seconds=5 + 2 * count if tight else 45)
    monkeypatch.setattr(t, "NOW", s.now)
    gone = [dict(x, Status="INVALIDATED") for x in picks]
    a = prior["evidence"]["publication"]
    b = t.gone(gone, at="2027-01-04T14:29:00Z")["evidence"]["publication"]
    b["looks"].insert(1, a["looks"][-1])
    b["transitions"] = a["transitions"] + b["transitions"][-1:]
    late = cls(t.receipt(t.run(gone, pub=t.pp.cells(b))))
    assert R.withdrawn_since(first, late, LIST2, s.now) == ["QQF.US"]
    s.ticking = True
    word = R.record(s, late, "3")
    expected = {(MAIN, x["Symbol"]) for x in picks[:-1]} | {(LIST2, "QQF.US")}
    assert set(_taken(s, of_record)) == expected, word
    assert s.kinds().count("withdrawal_proof") == len(expected), word
