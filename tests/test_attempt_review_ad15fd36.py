import datetime as dt

import pytest

from tests.test_calendar_attempts import R, S, _receipts, lot, sealed, table
from tests.test_calendar_attempts import _calendar_day, _env, fills  # noqa: F401


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("status", ["OPEN", "WAIT", "EXECUTED"])
@pytest.mark.parametrize("other", ["QQA-B.US", "QQA.B.US", "QQAB.US"])
def test_late_proof(reverse, status, other):
    slow, fast = _receipts(status, other)[::-1 if reverse else 1]
    day = S.T.DAY1.isoformat()

    class PendingLoad(S.T.Store):
        pending = None

        def add(self, r, job_id):
            if r["row_kind"] == "proof" and self.pending is None:
                self.pending = r, job_id
                self.names[job_id] = "running"
                raise ConnectionError("load job still running")
            return super().add(r, job_id)

    s = PendingLoad()
    with pytest.raises(ConnectionError):
        R.record(s, slow, "slow")
    s.now += dt.timedelta(minutes=1)
    try:
        R.record(s, fast, "fast")
    except R.Pending:
        pass
    first = set(R.proved_of(s.data, day, True)["sources"])
    visible = R.decision_of(s.data, day, True) or {}
    assert set(visible.get("parts", {})) == first
    del s.names[s.pending[1]]
    s.add(*s.pending)
    R.record(s, fast, "retry")
    expect = first or {"rebound_list" if reverse else "primary"}
    if other == "QQAB.US":
        expect = set(R.SOURCES)
    assert set(R.decision_of(s.data, day, True)["parts"]) == expect
    assert set(R.proved_of(s.data, day, True)["sources"]) == expect


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("other", ["Energy", "Technology", "Information Technology", ""])
def test_sector_alias(fills, monkeypatch, tmp_path, reverse, other):
    S.one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_SECTOR_HELD_MAX", "2")
    sources = [S.src("QQZ.B.US", "50", "70", "51", other),
               S.src("QQZ-B.US", "50", "70", "51", "Technology")]
    if reverse:
        sources.reverse()
    monkeypatch.setattr(S, "SOURCES", [*S.SOURCES, *sources,
                                      S.src("QQC.US", "50", "70", "51", "Technology")])
    b = S.tabs(qual=S.both(80, 60),
               _Portfolio_CostBasis=table(lot("QQZ-B.US"), lot("QQC.US")))
    day, _ = sealed(b, monkeypatch, tmp_path)
    assert day != "BUY" or S.kinds(b)["QQA.US"] != "PICK"
    if other != "Energy":
        assert day == "BUY" and S.kinds(b)["QQB.US"] == "PICK"
