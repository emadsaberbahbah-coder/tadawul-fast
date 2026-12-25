"""The whole chain on one day, every link by its own code: the calendar's requests -> its run and its record -> the plan's cut and its looks -> the
day's receipt -> the freeze of the registry -> a decision of record -> the paper portfolio and the ledger. Invented symbols and prices.

Each script has its suite, and each suite makes the input of its script by hand. What one script writes and the next one reads is held here:
a field that is renamed, a word that a reader does not know, a class that two of them judge otherwise.
"""
import copy
import datetime as dt
import json
import random
import shutil
from pathlib import Path

import pytest

pytest.importorskip("httpx")

from scripts import decision_receipt as R  # noqa: E402
from scripts import freeze_registry as F  # noqa: E402
from scripts import paper_ledger as L  # noqa: E402
from scripts import paper_portfolio as P  # noqa: E402
from scripts import plan_publication as pp  # noqa: E402
from tests import test_calendar_attempts as A  # noqa: E402
from tests import test_dividend_evidence as D  # noqa: E402
from tests import test_freeze_registry as Z  # noqa: E402
from tests import test_paper_ledger as W  # noqa: E402
from tests import test_paper_portfolio as Q  # noqa: E402
from tests import test_selection_evidence as S  # noqa: E402
from tests.test_calendar_attempts import bench  # noqa: E402,F401 - the workbook of a day whose calendar ran and whose plan was cut
from tests.test_calendar_request_outcomes import _calendar_day, _env  # noqa: E402,F401 - the environment and the clock of those tests
from tests.test_daily_plan import Sheet  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
UTC = dt.timezone.utc
DAY = dt.date(2026, 11, 10)                                                   # a Tuesday: the cut at 10:00 Riyadh, the open at 17:30
LOOK, SEAL = dt.datetime(2026, 11, 10, 12, 55, tzinfo=UTC), dt.datetime(2026, 11, 10, 13, 0, tzinfo=UTC)
EXIT = [["EXIT PLAN"], ["Symbol", "Qty"], ["QQH.US", "10"]]
REB = [["REBOUND WATCH"], ["Funnel | on the list 0"], list(pp.REBOUND_COLUMNS)]
pytestmark = pytest.mark.skipif(json.loads((ROOT / R.REGISTRY).read_text(encoding="utf-8"))["status"] != "draft", reason="the chain freezes a copy of the draft")


def the_day(monkeypatch, tmp_path, by, root=None):
    """(the receipt of the day, the plan's workbook): the calendar's sync on the provider's answers `by`, the cut, a look before the open, the
    action plan's run, the receipt. root: the checkout whose registry the day is under."""
    with monkeypatch.context() as m:
        code, grid, tab, said, *_rest = D.ran(m, tmp_path, by)
    assert code == 0
    page = [S.CAL_HEAD] + [list(r) for r in grid[1:]]
    run_of = S.made(page, harvest={"at": "2026-11-09 15:16", "pages": {"Top_10_Investments": 2}, "symbols": 2, "keys": "ab" * 32, "reports": True, "dividends": said})
    with monkeypatch.context() as m:
        if root is not None:
            stamp = R.registry_stamp
            m.setattr(R, "registry_stamp", lambda _root=None: stamp(root))    # the plan and the receipt read one registry
        m.setenv("TFB_PLAN_PICKS", "2")
        m.setenv("GITHUB_SHA", "c0ffee")
        b = S.tabs(forecast=False, cal=page, run_of=run_of, Dividend_Events=Sheet([list(r) for r in tab]))
        assert S.run(b, monkeypatch=m) == 0 and S.run(b, now=LOOK, monkeypatch=m) == 0
        rows = S.ledger(b)
        picks = [r["Symbol"] for r in rows if r["Kind"] == "PICK"]
        run = {"at": SEAL.isoformat(), "ledger_grid": b.tabs["_Daily_Plan"].values, "publication": b.tabs[pp.TAB].values, "exit_page_sha256": pp.page_sha(EXIT, "exit_plan"),
               "producers": {"exit_plan": pp.producer_record("exit_plan", {"TFB_EXIT_A": "1"}, ROOT, SEAL - dt.timedelta(minutes=20), EXIT),
                             "rebound_watch": pp.producer_record("rebound_watch", {"TFB_REBOUND_A": "1"}, ROOT, SEAL - dt.timedelta(hours=9), REB)},
               "capture": {"ok": True, "as_of": "2026-11-10T12:30:00+00:00", "positions": {}, "stops": {}, "limits": {}, "buys": {}, "stops_unsure": {}, "unread": [], "sha256": "ab" * 32},
               "d": {"missing": [], "ages": {"Daily_Plan": 0.2, "Exit_Plan": 0.4}, "broker": {"used": True, "at": "2026-11-10 15:00", "unread": []}, "holdings": [], "paper": True,
                     "picks": [{"symbol": s, "placed": []} for s in picks], "final": [{"symbol": s, "decision": "WATCH", "do": "PAPER BUY"} for s in picks],
                     "agree": [{"symbol": s, "reading": "AGREE"} for s in picks], "news": {"read": True, "verdict": "GO"}}}
        env = {"RECEIPT_SETTINGS": "TFB_TAP_A", "TFB_TAP_A": "1", "GITHUB_SHA": "c0ffee"}
        proved = {"tab": None, "ledger": R.ledger_facts([], [])}
        got = R.build(run, DAY, SEAL, env, root or ROOT, proved)
    return json.loads(R.canonical(got)), b


def frozen(tmp_path, receipt):
    """The checkout of the day of record: the registry frozen by its own tool from that receipt, for a first session that is this very day."""
    root = tmp_path / "tree"
    draft = json.loads((ROOT / R.REGISTRY).read_text(encoding="utf-8"))
    for f in {*draft["parents"], R.REGISTRY}:
        (root / f).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / f, root / f)
    store = S.T.Store(SEAL)
    assert R.record(store, receipt, "1") == "sealed"
    said, why = F.receipt_of(Z.asked(S.stored(store), DAY.isoformat())[0])    # what the store holds of the rehearsal, by the freeze's own query
    assert why == ""
    new, why = F.freeze(draft, [said], root, dt.datetime(2026, 12, 31, 18, 0, tzinfo=UTC), ("a", "b"))
    assert why == []
    new["starts"] = dict(new["starts"], first_session=DAY.isoformat())
    (root / R.REGISTRY).write_text(json.dumps(new), encoding="utf-8")
    return root


def told(receipt, price=50.0, days=45):
    """What the ledger tells of the receipt on flat prices: {(symbol, event): body}, and the portfolio's rows."""
    names = {s: Q.name(Q.flat(price)) for s in ("QQA.US", "QQB.US", L.SPY)}
    got = L.compute([receipt], Q.market(names), 20000.0, Q.DAYS[days])
    return got, {r["symbol"]: (r["event"], json.loads(r["body"])) for r in got["rows"] if r["row_kind"] == "name" and r["event"] in ("filled", "not_filled", "not_measurable")}


def test_c1_a_rehearsal_a_freeze_and_a_day_of_record(monkeypatch, tmp_path):
    by = {"QQA.US": [D.paying("2026-11-10", 0.8)], "QQB.US": [D.paying("2026-11-11", 8.0)]}      # QQA leaves 0.80 on the session; QQB pays 16 % tomorrow and waits
    first, b = the_day(monkeypatch, tmp_path, by)
    assert first["class"] == "rehearsal" and first["kind"] == "economic", first["faults"]
    assert {s: x["day"] for s, x in first["sources"].items()} == {"primary": "BUY", "rebound_list": "OFF"}, first["faults"]
    root = frozen(tmp_path, first)
    again, b = the_day(monkeypatch, tmp_path, by, root)
    assert again["class"] == "of record" and again["kind"] == "economic" and again["sources"]["primary"]["day"] == "BUY", (again["faults"], again["rehearsal_because"])
    assert again["registry"]["status"] == "frozen" and again["rehearsal_because"] == []
    row = next(r for r in S.ledger(b) if r["Symbol"] == "QQA.US")
    got, names = told(again)
    assert set(names) == {"QQA.US", "QQB.US"}
    event, body = names["QQA.US"]
    assert event == "filled" and L.names_of(again)[0]["entry"] == pytest.approx(49.2) == float(row["Entry"])
    waits = next(n for n in L.names_of(again) if n["symbol"] == "QQB.US")
    assert waits["planned"]["entry"] == 50.0 and waits["planned"]["amount"] == 8.0 and waits["reason"].startswith("ex-dividend ") and names["QQB.US"][0] in ("filled", "not_filled")
    bought = [r for r in got["rows"] if r["row_kind"] == "portfolio" and r["symbol"] == "QQA.US"]
    assert bought and all(r["class"] == "of record" for r in got["rows"]) and P.SOURCES[0] == "primary"


def test_c2_a_setting_that_moves_after_the_freeze_ends_the_record(monkeypatch, tmp_path):
    first, _b = the_day(monkeypatch, tmp_path, {})
    root = frozen(tmp_path, first)
    reg = json.loads((root / R.REGISTRY).read_text())
    for p in R.PRODUCERS:
        other = copy.deepcopy(reg)
        name = sorted(other["settings"][p])[0]
        other["settings"][p][name] = "moved"
        (root / R.REGISTRY).write_text(json.dumps(other))
        got, _b = the_day(monkeypatch, tmp_path, {}, root)
        whole = got["class"] == "of record" and got["kind"] == "economic" and got["sources"]["primary"]["day"] in R.WHOLE_DAYS
        assert whole is (p not in ("daily_plan", "calendar_sync")), (p, got["faults"])      # the main list rests on those two
        assert bool(got["holdings_faults"]) is (p in ("exit_plan", "today_action_plan")), (p, got["holdings_faults"])      # the holdings on these; the second list, switched off here, on its own


def test_c3_a_day_without_an_answer_is_a_technical_day_everywhere(monkeypatch, tmp_path):
    first, _b = the_day(monkeypatch, tmp_path, {})
    got, _b = the_day(monkeypatch, tmp_path, {"QQB.US": 503}, frozen(tmp_path, first))
    assert got["class"] == "of record" and got["sources"]["primary"]["day"] == "technical" and "dividend request" in json.dumps(got["faults"])
    assert [n for n in L.names_of(got) if n["source"] == "primary"] == []      # no name of a technical day is followed


# ---------------------------------------------------------------- the store between the receipt and the ledger
def followed(monkeypatch, capsys, store, evening, ledger=None, prices=None):
    """The ledger's own run on the rows that the receipt's own step stored: (the exit code, what it said, its rows). QQA and QQB trade at 50."""
    bars = [{"source": "deep", "symbol": s, "date": d.isoformat(), "open": p, "high": p + 0.5, "low": p - 0.5, "close": p, "adj_close": p, "volume": 1e6}
            for s in ("QQA.US", "QQB.US", L.SPY) for d in Q.DAYS if d <= evening for p in [(prices or {}).get((s, d), 50.0)]]
    t = W.Tables([{"row_json": json.dumps(r, default=lambda d: int(d.timestamp() * 1e6))} for r in S.stored(store)], bars, ledger)
    rc, said = W._run(monkeypatch, capsys, t, dt.datetime.combine(evening, dt.time(23, 50), tzinfo=UTC), TFB_PAPER_LEDGER_WRITE="on", TFB_PAPER_REHEARSAL_FROM=DAY.isoformat(), TFB_PAPER_LEDGER_FROM="2027-01-04")
    return rc, said, t.ledger or []


@pytest.mark.parametrize("name", ["bought", "a stop that was crossed and came back", "a seal that nobody proved", "no receipt at all"])
def test_c4_what_the_receipt_stores_is_what_the_ledger_follows(bench, monkeypatch, tmp_path, capsys, name):
    """The plan's looks, the receipt's step with its store, the ledger's run on those very rows, two evenings after each other."""
    store = S.T.Store()
    if name == "a seal that nobody proved":
        real = S.T.Store.add

        def add(self, r, job):
            if r["row_kind"] == "proof":
                raise RuntimeError("503")
            return real(self, r, job)
        with monkeypatch.context() as m:
            m.setattr(S.T.Store, "add", add)
            assert S.run(bench, now=S.utc("11:00"), monkeypatch=monkeypatch) == 0
            S.receipt_step(bench, store, S.utc("11:05"), tmp_path)
    elif name != "no receipt at all":
        assert A.sealed(bench, monkeypatch, tmp_path, store)[0] == "BUY"
    if name.startswith("a stop"):
        for at, price in (("12:00", "40"), ("12:20", "50")):
            A.prices(bench, price, "%s:%02d" % (at[:2], max(0, int(at[3:]) - 5)) if at[3:] != "00" else "11:55")
            assert S.run(bench, now=S.utc(at), monkeypatch=monkeypatch) == 0
        assert S.receipt_step(bench, store, S.utc("12:30"), tmp_path) == 0
    rc, said, rows = followed(monkeypatch, capsys, store, DAY)
    assert rc == 0, said
    events = {(r["row_kind"], r["event"]) for r in rows if r["symbol"] == "QQA.US" and r["source"] == "primary" and r["way"] in ("primary", "one convention")}
    tie = [r["event"] for r in rows if r["row_kind"] == "bound" and r["session"] == DAY.isoformat() and r["event"] in ("decision", "missing", "conflict")]
    if name in ("a seal that nobody proved", "no receipt at all"):
        assert events == set() and tie == ["missing"], said
    else:
        assert tie == ["decision"] and ("name", "filled") in events and (("portfolio", "bought") in events) is (name == "bought"), (events, said)
        body = json.loads(next(r["body"] for r in rows if r["row_kind"] == "name" and r["event"] == "filled" and r["symbol"] == "QQA.US"))
        assert body["class"] == "rehearsal" and bool(body["withdrawn"]) is (name != "bought") and body["ticket"]["stop"] == 46.0
    later = Q.DAYS[Q.DAYS.index(DAY) + 6]
    rc, said, again = followed(monkeypatch, capsys, store, later, rows)
    assert rc == 0 and again[:len(rows)] == rows and not L.verify([r for r in again if r["class"] == "rehearsal"]), said
    n = len(again)
    rc, said, third = followed(monkeypatch, capsys, store, later, again)
    assert rc == 0 and len(third) == n
    assert {r["event"] for r in third if r["row_kind"] == "name" and r["symbol"] == "QQA.US"} >= ({"filled", "after_1", "after_5"} if events else set())


@pytest.mark.parametrize("seed", range(24))
def test_c5_on_any_day_the_ledger_buys_what_stands_and_nothing_else(bench, monkeypatch, tmp_path, capsys, seed):
    """Days at random: a store that fails before or after any write, looks with the price under or over the stop, a calendar run in between. The ledger's
    paper portfolio holds the purchase when, and only when, the store holds it as one of record that nothing withdrew; a day whose decision nobody
    proved is bound as one without a decision, and stays so."""
    rnd, store, minute, real = random.Random(seed), S.T.Store(), 11 * 60, S.T.Store.add
    clock = lambda m: "%02d:%02d" % (m // 60, m % 60)  # noqa: E731
    for n in range(rnd.choice([1, 2, 3, 5])):
        A.prices(bench, rnd.choice(["50", "50", "49", "40"]), clock(minute - 5))
        assert S.run(bench, now=S.utc(clock(minute)), monkeypatch=monkeypatch) == 0
        if rnd.random() < 0.3:
            A.step(monkeypatch, tmp_path, clock(minute + 1), 20 + n, dates=rnd.choice([None, "2026-11-12"]))
        fails, after = rnd.choice([None, None, "body", "seal", "proof", "withdrawal", "withdrawal_proof"]), rnd.random() < 0.5

        def add(self, r, job):
            if r["row_kind"] == fails and not after:
                raise RuntimeError("503")
            done = real(self, r, job)
            if r["row_kind"] == fails:
                raise RuntimeError("no answer")
            return done
        with monkeypatch.context() as m:
            m.setattr(S.T.Store, "add", add)
            S.receipt_step(bench, store, S.utc(clock(minute + 3)), tmp_path)
        minute += 18
    said_by_the_store = R.decision_of(S.stored(store), DAY.isoformat(), True) if S.stored(store) else None
    rc, said, rows = followed(monkeypatch, capsys, store, Q.DAYS[Q.DAYS.index(DAY) + 1])
    bought = [r for r in rows if r["row_kind"] == "portfolio" and r["event"] == "bought" and r["way"] == "primary" and r["source"] == "primary"]
    assert rc == 0 and [r["event"] for r in rows if r["row_kind"] == "bound" and r["session"] == DAY.isoformat() and r["event"] in ("decision", "missing", "conflict")] == [
        "decision" if said_by_the_store else "missing"], said
    assert bool(bought) is A.standing(store) and not L.verify([r for r in rows if r["class"] == "rehearsal"]), (seed, said)


def test_c6_the_first_day_of_record_from_the_freeze_to_the_ledger(monkeypatch, tmp_path, capsys):
    """What 4 January is: the registry is frozen from the rehearsal, the day's receipt is one of record and is stored, and on that evening the ledger's
    own run follows it as one of record. The rehearsal of another day beside it is another ledger, and buys nothing in this one."""
    by = {"QQA.US": [D.paying("2026-11-10", 0.8)], "QQB.US": [D.paying("2026-11-11", 8.0)]}
    first, _b = the_day(monkeypatch, tmp_path, by)
    again, _b = the_day(monkeypatch, tmp_path, by, frozen(tmp_path, first))
    store = S.T.Store(SEAL)
    assert again["class"] == "of record" and R.record(store, again, "1") == "sealed" and R.decision_of(S.stored(store), DAY.isoformat()) is not None
    assert R.decision_of(S.stored(store), DAY.isoformat(), True) is None      # and no rehearsal
    bars = lambda evening: [{"source": "deep", "symbol": s, "date": d.isoformat(), "open": 49.0, "high": 49.5, "low": 48.5, "close": 49.0, "adj_close": 49.0, "volume": 1e6}  # noqa: E731
                            for s in ("QQA.US", "QQB.US", L.SPY) for d in Q.DAYS if d <= evening]
    ledger, on = None, dict(TFB_PAPER_LEDGER_WRITE="on", TFB_PAPER_LEDGER_FROM=DAY.isoformat())
    for n in (0, 1, 6):
        evening = Q.DAYS[Q.DAYS.index(DAY) + n]
        t = W.Tables([{"row_json": json.dumps(r, default=lambda d: int(d.timestamp() * 1e6))} for r in S.stored(store)], bars(evening), ledger)
        rc, said = W._run(monkeypatch, capsys, t, dt.datetime.combine(evening, dt.time(23, 50), tzinfo=UTC), **on)
        assert rc == 0 and "rehearsal: no decision of a finished session" in said, said
        ledger = t.ledger
        assert {r["class"] for r in ledger} == {"of record"} and not L.verify(ledger)
        mine = [r for r in ledger if r["symbol"] == "QQA.US" and r["row_kind"] == "portfolio" and r["way"] == "primary" and r["event"] == "bought"]
        assert len(mine) == 1 and mine[0]["decision_session"] == DAY.isoformat() and json.loads(mine[0]["body"])["price"] == 49.0
        assert not any(r["symbol"] == "QQB.US" and r["row_kind"] == "portfolio" for r in ledger)      # it waited: followed as a name, never bought
        assert [r["event"] for r in ledger if r["row_kind"] == "bound" and r["event"] in ("decision", "missing")].count("decision") == 1
    assert {r["event"] for r in ledger if r["row_kind"] == "name" and r["symbol"] == "QQA.US"} >= {"filled", "after_1", "after_5"}
    moved = W.Tables([{"row_json": json.dumps(r, default=lambda d: int(d.timestamp() * 1e6))} for r in S.stored(store)], bars(evening), ledger)      # and what was begun is held to its beginning
    rc, said = W._run(monkeypatch, capsys, moved, dt.datetime.combine(evening, dt.time(23, 50), tzinfo=UTC), **dict(on, TFB_PAPER_LEDGER_FROM="2027-01-04"))
    assert rc == 1 and "of record: stopped: Unbound: the settings are not those that the ledger was begun with" in said, said
