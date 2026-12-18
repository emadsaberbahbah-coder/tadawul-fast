"""Offline synthetic review cases for #1289. Run adjacent to test_research_history.py."""
import io
import sqlite3
from test_research_history import FakeSource, cfg, fetches, rh, store  # noqa: F401


def test_retry_after_two_identical_provider_errors(store):
    class TemporaryError(FakeSource):
        def bars(self, code, start):
            if code != "ZQA":
                return super().bars(code, start)
            def opener(req, timeout):
                return io.BytesIO(b'{"error":"temporarily unavailable"}')
            return rh.LiveSource("fake", cfg(), opener=opener, sleep=lambda *_: None).bars(code, start)

    for _ in range(2):
        assert store.go(TemporaryError(), write=True) == 0
    recovered = FakeSource()
    assert store.go(recovered, write=True) == 0
    assert recovered.read() == ["ZQA"], "the two service errors suppressed a valid third response"


def test_one_receipt_copied_twice_is_one_observation(store, monkeypatch):
    # Execute the production GROUP BY, bypassing the fake store's hard-coded SQL expectation.
    assert store.go(FakeSource({"ZQA": [{"date": "2020-01-02", "close": 0}]}), write=True) == 0
    receipt, = fetches(store, "unreadable")
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.execute("CREATE TABLE `p.d.research_fetches` (" + ",".join(receipt) + ")")
    con.executemany("INSERT INTO `p.d.research_fetches` VALUES (" + ",".join("?" for _ in receipt) + ")",
                    [list(receipt.values())] * 2)
    def rows(_session, _project, _location, sql):
        return [dict(row) for row in con.execute(sql.replace("COUNTIF(", "SUM("))]
    monkeypatch.setattr(rh.asd, "run_query", rows)
    get_repeats = getattr(rh, "repeat_unreadable", None) or rh.settled_unreadable
    assert not get_repeats(None, "p", "d", "US")


def test_58_unresolved_are_never_reported_as_done(store, capsys):
    """Synthetic reported mix. Use with the suggested rotating-batch patch."""
    from test_research_history import entry, mk_bars
    names = [f"Q{i:03d}" for i in range(58)]
    listed = [entry(code) for code in names]
    errors = {code: [{"date": "2020-01-02", "close": 0}] for code in names}
    source = FakeSource(errors, listed=listed, delisted=[])
    # Seed one unreadable receipt per name. Only the synthetic seeding runs use a higher limit.
    assert store.go(source, c=cfg(stop_after_failed=100), write=True, track="stocks") == 0
    assert len(fetches(store, "unreadable")) == 58
    again = dict(errors)
    again[names[-1]] = [{"date": "2020-02-01", "close": 0}]
    assert store.go(FakeSource(again), c=cfg(stop_after_failed=100), write=True, track="stocks") == 0
    receipts = store.tables[rh.TABLE_FETCHES]
    receipts[:] = receipts[:58] + receipts[58:107] + receipts[-1:]
    capsys.readouterr()
    third = FakeSource(errors)
    assert store.go(third, write=True, track="stocks") == 0
    assert third.read() == names[49:] + names[:10]
    assert "58 names left" in capsys.readouterr().err
    # Complete the backlog with valid responses. No symbol was silently removed.
    for _ in range(6):
        assert store.go(FakeSource({n: mk_bars() for n in names}), write=True, track="stocks") == 0
    assert len(fetches(store, "ok")) == 58
