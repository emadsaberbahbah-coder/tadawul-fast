"""The whole chain on one day, every link by its own code: the calendar's requests -> its run and its record -> the plan's cut and its looks -> the
day's receipt -> the freeze of the registry -> a decision of record -> the paper portfolio and the ledger. Invented symbols and prices.

Each script has its suite, and each suite makes the input of its script by hand. What one script writes and the next one reads is held here:
a field that is renamed, a word that a reader does not know, a class that two of them judge otherwise. Then days that follow each other (Week):
what a day leaves to the next one - a mark, a record, a proved decision, a place that is kept, a row of the ledger - and the freeze between them.
"""
import copy
import datetime as dt
import json
import os
import random
import shutil
from pathlib import Path

import pytest

pytest.importorskip("httpx")

import httpx  # noqa: E402

from scripts import daily_plan as dp  # noqa: E402
from scripts import decision_receipt as R  # noqa: E402
from scripts import freeze_registry as F  # noqa: E402
from scripts import paper_ledger as L  # noqa: E402
from scripts import paper_portfolio as P  # noqa: E402
from scripts import plan_publication as pp  # noqa: E402
from scripts import run_calendar_sync as sync  # noqa: E402
from tests import registry_draft  # noqa: E402
from tests import test_calendar_attempts as A  # noqa: E402
from tests import test_calendar_request_outcomes as C  # noqa: E402
from tests import test_daily_plan_v1310_rebound as V31  # noqa: E402
from tests import test_dividend_evidence as D  # noqa: E402
from tests import test_freeze_registry as Z  # noqa: E402
from tests import test_paper_ledger as W  # noqa: E402
from tests import test_paper_portfolio as Q  # noqa: E402
from tests import test_selection_evidence as S  # noqa: E402
from tests.test_calendar_attempts import bench  # noqa: E402,F401 - the workbook of a day whose calendar ran and whose plan was cut
from tests.test_calendar_request_outcomes import _calendar_day, _env  # noqa: E402,F401 - the environment and the clock of those tests
from tests.test_daily_plan import Sheet  # noqa: E402
from tests.test_daily_plan_v1270_state import FALLING  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
UTC = dt.timezone.utc
DAY = dt.date(2026, 11, 10)                                                   # a Tuesday: the cut at 10:00 Riyadh, the open at 17:30
LOOK, SEAL = dt.datetime(2026, 11, 10, 12, 55, tzinfo=UTC), dt.datetime(2026, 11, 10, 13, 0, tzinfo=UTC)
EXIT = [["EXIT PLAN"], ["Symbol", "Qty"], ["QQH.US", "10"]]
REB = [["REBOUND WATCH"], ["Funnel | on the list 0"], list(pp.REBOUND_COLUMNS)]
EXIT_SET, REB_SET = {"TFB_EXIT_MAX_PCT": "12"}, {"TFB_REBOUND_LIST": "20"}      # settings that their workflows declare


@pytest.fixture(autouse=True)
def _as_a_workflow(monkeypatch, _env):  # noqa: F811
    """No setting but those that a workflow declares: the ones that the tests' own process has are nobody's."""
    for name in [n for n in os.environ if n.startswith("TFB_") and n not in F.declared(ROOT)["daily_plan"]]:
        monkeypatch.delenv(name)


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
        m.setenv("GITHUB_SHA", Z.COMMIT)
        b = S.tabs(forecast=False, cal=page, run_of=run_of, Dividend_Events=Sheet([list(r) for r in tab]))
        assert S.run(b, monkeypatch=m) == 0 and S.run(b, now=LOOK, monkeypatch=m) == 0
        rows = S.ledger(b)
        picks = [r["Symbol"] for r in rows if r["Kind"] == "PICK"]
        run = {"at": SEAL.isoformat(), "ledger_grid": b.tabs["_Daily_Plan"].values, "publication": b.tabs[pp.TAB].values, "exit_page_sha256": pp.page_sha(EXIT, "exit_plan"),
               "producers": {"exit_plan": pp.producer_record("exit_plan", EXIT_SET, ROOT, SEAL - dt.timedelta(minutes=20), EXIT),
                             "rebound_watch": pp.producer_record("rebound_watch", REB_SET, ROOT, SEAL - dt.timedelta(hours=9), REB)},
               "capture": {"ok": True, "as_of": "2026-11-10T12:30:00+00:00", "positions": {}, "stops": {}, "limits": {}, "buys": {}, "stops_unsure": {}, "unread": [], "sha256": "ab" * 32},
               "d": {"missing": [], "ages": {"Daily_Plan": 0.2, "Exit_Plan": 0.4}, "broker": {"used": True, "at": "2026-11-10 15:00", "unread": []}, "holdings": [], "paper": True,
                     "picks": [{"symbol": s, "placed": []} for s in picks], "final": [{"symbol": s, "decision": "WATCH", "do": "PAPER BUY"} for s in picks],
                     "agree": [{"symbol": s, "reading": "AGREE"} for s in picks], "news": {"read": True, "verdict": "GO"}}}
        env = {"RECEIPT_SETTINGS": "TFB_TAP_STALE_H", "TFB_TAP_STALE_H": "3", "GITHUB_SHA": Z.COMMIT}
        proved = {"tab": None, "ledger": R.ledger_facts([], [])}
        got = R.build(run, DAY, SEAL, env, root or ROOT, proved)
    return json.loads(R.canonical(got)), b


def drafted(*days):
    """The draft, with the days of these tests in the place of the rehearsals that it designates (test_c9 leaves it as it is)."""
    draft = registry_draft.data()
    return dict(draft, starts=dict(draft["starts"], rehearsals=list(days)))


REG_OF_THE_DAY = drafted(DAY.isoformat())


def frozen(tmp_path, receipt):
    """The checkout of the day of record: the registry frozen by its own tool from that receipt, for a first session that is this very day."""
    root, draft = tmp_path / "tree", REG_OF_THE_DAY
    for f in {*draft["parents"], R.REGISTRY}:
        (root / f).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / f, root / f)
    store = S.T.Store(SEAL)
    assert Z.record(store, receipt, "1") == "sealed"
    said, why = F.receipt_of(Z.asked(S.stored(store), DAY.isoformat())[0])    # what the store holds of the rehearsal, by the freeze's own query
    assert why == ""
    new, why = F.freeze(draft, [said], ROOT, Z.NOW, Z.PASSED, Z.ARMS, Z.was)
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
    assert again["class"] == "of record" and Z.record(store, again, "1") == "sealed" and R.decision_of(S.stored(store), DAY.isoformat()) is not None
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


# ---------------------------------------------------------------- C7, C8: days that follow each other
SESSIONS = (0, 1, 2, 3, 6, 7)                                                 # 10 to 13, 16 and 17 November
TAP_ENV = {"TFB_RECEIPT_WRITE": "on", "GITHUB_SHA": Z.COMMIT, "RECEIPT_SETTINGS": "TFB_TAP_STALE_H", "TFB_TAP_STALE_H": "3"}


def on(n):
    return (DAY + dt.timedelta(days=n)).isoformat()


class Week:
    """The system on one workbook and one store, day after day, by its own code and at its own hours: the calendar's run at 12:16 UTC, on weekends too;
    the cut at 07:00; three looks before the open, each with the receipt's step after it, and one step after the open; the ledger's run in the
    evening. rnd: what goes wrong (None: nothing does). second: the rebound list is on, in a falling market, and the two lists share two seats.
    `told` is the witness: what the provider has said to a run that read its answer."""

    def __init__(self, monkeypatch, tmp_path, capsys, rnd=None, seed=0, second=False, begins=0, reports=("2026-12-24", "2026-12-28", "2026-12-20", "2027-01-15")):
        self.mp, self.path, self.capsys, self.wrong, self.rnd = monkeypatch, tmp_path, capsys, rnd is not None, rnd or random.Random(seed)
        self.reports, self.pays, self.told, self.begins, self.ahead = dict(zip(("QQA.US", "QQB.US"), reports)), {}, {"reports": {}, "pays": {}}, begins, reports[2:]
        S.one_seat(monkeypatch)
        self.second, self.seats, self.script = second, 2 if second else 1, {}      # script: {(day, minute): (prices, the write that fails, after it)}
        if second:
            V31.on(monkeypatch)
            monkeypatch.setenv("TFB_PLAN_PICKS", "2")
            monkeypatch.setenv("TFB_PLAN_STATE", "enforce")
        monkeypatch.setenv("TFB_PLAN_STABLE", "strict")
        monkeypatch.setenv("TFB_PLAN_PUBLICATION", "on")
        self.b = S.tabs(qual=S.both(80, 60), cal=[list(sync.HEADERS)], run_of=False, My_Portfolio=Sheet([["Symbol"], ["QQH.US"]]))
        self.store, self.runs, self.ledger, self.days, self.left_well, self.first = S.T.Store(), 0, None, [], True, "2027-01-04"
        self.calendar(begins - 1)

    def calendar(self, n):
        """One run of the calendar with the step that writes its record. how: what goes wrong with it."""
        self.runs += 1
        how = self.rnd.choice([None, None, None, None, None, "refused", "reports fail", "dividends fail", "no record"]) if self.wrong else None
        when, env = S.utc("12:16", n), {"TFB_CALENDAR_ENABLED": "1", "TFB_PLAN_PUBLICATION": "on", "TFB_CAL_DIVIDENDS": "on", "GITHUB_RUN_ID": str(self.runs), pp.PROOF: str(self.path / ("proof%d.json" % self.runs))}
        reports, pays = dict(self.reports), copy.deepcopy(self.pays)

        async def respond(request):
            path = str(request.url.path)
            if "/div/" in path:
                code = path.rsplit("/", 1)[1]
                bad = how == "dividends fail" and code == "QQB.US"
                return httpx.Response(503 if bad else 200, json={} if bad else pays.get(code, []), request=request)
            codes = str(request.url.params.get("symbols")).split(",")
            said = {"type": "Earnings", "symbols": ",".join(codes), "earnings": [{"code": c, "report_date": reports[c]} for c in codes if c in reports]}
            return httpx.Response(503 if how == "reports fail" else 200, json={} if how == "reports fail" else said, request=request)

        class Clock(dt.datetime):
            @classmethod
            def now(cls, tz=None):
                return when.astimezone(tz)

        def refused(**kw):
            raise RuntimeError("quota")
        with self.mp.context() as m:
            for k, v in env.items():
                m.setenv(k, v)
            m.setattr(sync._dt, "datetime", Clock)
            m.setattr(sync, "_today_riyadh", lambda: when.astimezone(dp.RIYADH).date())
            m.setattr(sync, "_open_book", lambda: self.b)
            m.setattr(sync, "_PAGE_WAIT_S", 0)
            C.provider(m, respond, today=when.date())
            m.setattr(D.cp, "fetch_next_exdiv_report", D.REAL)
            m.setattr(D.cp, "_DIV_WAIT_S", 0.0)
            if how == "refused":
                m.setattr(self.b.tabs["Calendar_Events"], "update", refused)
            code = sync.main(["--write"])
        assert code == (3 if how == "refused" else 0), how
        if code == 0 and how != "no record":
            assert pp.main(["--producer", "calendar_sync"], book=self.b, env=env, now=when + dt.timedelta(seconds=3)) == 0
        if how != "reports fail":
            self.told["reports"] = reports
        self.told["pays"] = dict(self.told["pays"], **{s_: v for s_, v in pays.items() if not (how == "dividends fail" and s_ == "QQB.US")})
        self.last = how

    def plan(self, n, minute):
        assert dp.run_once(False, book=self.b, now=S.utc("%02d:%02d" % divmod(minute, 60), n), regime=FALLING if self.second else None)[0] == 0

    def quotes(self, n, hhmm, prices):
        cell = lambda name, c, sym: prices.get(sym, c) if name == "Current Price" else c.replace("2026-11-10 06:30:00", "%s %s:00" % (on(n), hhmm))  # noqa: E731
        more = [{"Symbol": s_, "Current Price": prices.get(s_, p), "Currency": "USD", "Sector": sector, "Name": s_[:4], "Target Price": target, "Forecast Price 1M": p, "Last Updated (UTC)": "%s %s:00" % (on(n), hhmm),
                 "Risk Score": "50", "52W High": high} for s_, sector, p, target, high in (("FALA.US", "Technology", "30", "45", "50"), ("FALC.US", "Health Care", "40", "60", "60"))] if self.second else []
        self.b.tabs["Global_Markets"] = Sheet([S.HEAD] + [[cell(name, c, r[0]) for name, c in zip(S.HEAD, r)] for r in S.SOURCES[1:]] + [[m.get(name, "") for name in S.HEAD] for m in more])

    def receipt(self, n, minute, fails=None, after=False):
        when, real = S.utc("%02d:%02d" % divmod(minute, 60), n), S.T.Store.add

        def add(store, r, job):
            this = fails in (r["row_kind"], (r["row_kind"], r["kind"]))
            if this and not after:
                raise RuntimeError("503")
            done = real(store, r, job)
            if this:
                raise RuntimeError("no answer")
            return done
        grid, made = self.b.tabs["_Daily_Plan"].values, when - dt.timedelta(minutes=20)
        run = dict(S.T.run(), at=(when - dt.timedelta(minutes=1)).isoformat(), publication=self.b.tabs[pp.TAB].values, ledger_grid=[list(r) for i, r in enumerate(grid) if i == 0 or str(r[0])[:10] == on(n)],
                   exit_page_sha256=pp.page_sha(EXIT, "exit_plan"), capture=dict(S.T.CAPTURE, as_of=(when - dt.timedelta(minutes=30)).isoformat()),
                   producers={"exit_plan": pp.producer_record("exit_plan", EXIT_SET, ROOT, made, EXIT), "rebound_watch": pp.producer_record("rebound_watch", REB_SET, ROOT, made, REB)})
        (self.path / "run.json").write_text(json.dumps(run))
        self.store.now = when
        with self.mp.context() as m:
            m.setattr(S.T.Store, "add", add)
            return R.main(["--input", str(self.path / "run.json")], now=when, store=self.store, env=TAP_ENV, book=self.b)

    def day(self, n):
        rnd, day = self.rnd, on(n)
        while self.days and self.days[-1]["n"] + 1 < n and self.weekend < n - 1:      # the runs of the days in between
            self.weekend += 1
            self.calendar(self.weekend)
        sound, told = self.last is None and self.left_well, copy.deepcopy(self.told)
        self.b.tabs["Top_10_Investments"] = Sheet(S.board(line=S.OK_LINE.replace("2026-11-10", day), qual=S.both(*rnd.choice([(80, 60), (68, 80), (77, 80), (60, 68), (80, 80), (50, 50)]))))
        self.b.tabs["Forecast_Record"] = Sheet(S.page(S.view(through=on(n - 1)), stamp=day + " 03:10"))
        self.quotes(n, "06:30", {})
        if self.second:
            page = V31.page(cut=day, rows=[V31.prow(1, "FALA.US", "Technology", 30, 50, 45, "HOLD", self.ahead[0]), V31.prow(2, "FALC.US", "Health Care", 40, 60, 60, "HOLD", self.ahead[1])])
            self.b.tabs["Rebound_Watch"] = Sheet(page)
            self.b.tabs[pp.producer_tab("rebound_watch")] = Sheet(pp.producer_record("rebound_watch", REB_SET, ROOT, S.utc("04:20", n), page))
        self.plan(n, 7 * 60)
        cut, first, crossed, must = S.record(self.b)["cut"], {}, {}, set()    # first: the provider's words when the decision of each list was first proved
        for minute in (11 * 60, 12 * 60 + 30, 13 * 60 + 30):
            prices = {s_: rnd.choice(p) for s_, p in (("QQA.US", ("50", "50", "50", "49", "40")), ("QQB.US", ("50", "50", "50", "49", "40")), ("FALA.US", ("30", "30", "30", "24")), ("FALC.US", ("40", "40", "40", "32")))} if self.wrong else {}
            prices, fails, after = self.script.get((n, minute), (prices, rnd.choice([None, None, None, None, "body", "seal", "proof", "withdrawal", "withdrawal_proof"]) if self.wrong else None, rnd.random() < 0.5))
            self.quotes(n, "%02d:%02d" % divmod(minute - 5, 60), prices)
            self.plan(n, minute)
            for source in first:
                crossed.setdefault(source, set()).update(s_ for s_, p in prices.items() if (s_[:2], p) in (("QQ", "40"), ("FA", "24"), ("FA", "32")))
            self.receipt(n, minute + 4, fails, after)
            for source in R.SOURCES:
                if source not in first and any(r["row_kind"] == "proof" and r["kind"].endswith(source) and r["session"] == day for r in self.store.data):
                    first[source] = copy.deepcopy(self.told)
            must |= {(source, s_) for source in crossed for s_ in crossed[source]} if fails is None else set()      # a step that went well after the price had crossed the stop of what was decided
            if minute == 11 * 60:
                sound = sound and fails is None
                for s_ in ("QQA.US", "QQB.US") if self.wrong else ():         # a company says another day
                    if rnd.random() < 0.3:
                        self.reports[s_] = rnd.choice(["2026-11-%02d" % rnd.randint(11 + n, 20 + n), "2026-12-24", "2026-12-24"])
                    if rnd.random() < 0.4:
                        self.pays[s_] = [D.paying("2026-11-%02d" % rnd.randint(11 + n, 14 + n), rnd.choice([0.05, 8.13]))]
                self.calendar(n)
        self.left_well = self.receipt(n, 14 * 60 + 40) == 0                   # after the open nothing is sealed; what was proved is left for the next cut
        self.weekend, rows = n, S.stored(self.store, day)
        klass = "of record" if day >= self.first else "rehearsal"
        got = R.decision_of(rows, day, klass == "rehearsal")
        assert R.decision_of(rows, day, klass != "rehearsal") is None, "a decision of the other class"
        for part in (got or {}).get("parts", {}).values():                     # read off the store: the body, a seal of it and a proof of the seal
            assert {r["row_kind"] for r in rows if r["receipt_id"] == part["receipt_id"]} >= {"body", "seal", "proof"}, "a decision that nobody read back"
        self.days.append({"n": n, "sound": sound, "told": [told] + ([first["primary"]] if "primary" in first else []), "must": must, "cut": cut, "class": klass,
                          "lists": got["sources"] if got else {source: {"day": None, "decisions": []} for source in R.SOURCES}, "gone": set(R.withdrawals_of(rows, day, klass == "rehearsal"))})
        self.ledger = self.evening(n, self.ledger)

    def evening(self, n, ledger):
        bars = [{"source": "deep", "symbol": s_, "date": d.isoformat(), "open": 50.0, "high": 50.5, "low": 49.5, "close": 50.0, "adj_close": 50.0, "volume": 1e6}
                for s_ in ("QQA.US", "QQB.US", "FALA.US", "FALC.US", L.SPY) for d in Q.DAYS if d.isoformat() <= on(n)]
        t = W.Tables([{"row_json": json.dumps(r, default=lambda d: int(d.timestamp() * 1e6))} for r in self.store.data], bars, copy.deepcopy(ledger))
        rc, said = W._run(self.mp, self.capsys, t, S.utc("23:50", n), TFB_PAPER_LEDGER_WRITE="on", TFB_PAPER_REHEARSAL_FROM=on(self.begins), TFB_PAPER_LEDGER_FROM=self.first)
        assert rc == 0, said
        return t.ledger or []

    def judged(self):
        """What has to be true of any week. The witnesses are the provider's words, the prices, the store and the plan's own record - not the page."""
        before, days, away = {}, self.days, lambda text, day: (dt.date.fromisoformat(text) - day).days
        bought = lambda x, source: {d["symbol"] for d in x["lists"][source]["decisions"] if d["decision"] == "BUY"} if x["lists"][source]["day"] in R.WHOLE_DAYS else set()  # noqa: E731
        for x in days:
            day, main = dt.date.fromisoformat(on(x["n"])), x["lists"]["primary"]
            for source in R.SOURCES:                                          # whatever went wrong on the days before
                assert not x["sound"] or x["lists"][source]["day"] in (*R.WHOLE_DAYS, *(("OFF",) if source != "primary" and not self.second else ())), (day, source, "nothing went wrong, and it decided nothing", x["lists"][source].get("faults"))
                for s_ in bought(x, source):
                    assert (source, s_) not in x["must"] or (source, s_) in x["gone"] or any(away(p["date"], day) == 0 for told in x["told"] for p in told["pays"].get(s_, [])), (day, s_, "its price crossed the stop, and it stands")
            assert sum(len(bought(x, source)) for source in R.SOURCES) <= self.seats, (day, "more purchases than seats")
            for s_, told in ((s_, told) for s_ in bought(x, "primary") for told in x["told"]):      # by what was known at the cut, and when the decision was first proved
                report, ahead = told["reports"].get(s_), [(away(p["date"], day), p["value"]) for p in told["pays"].get(s_, [])]
                assert not report or not 0 <= away(report, day) <= 7, (day, s_, "bought before its report of", report)
                assert not any(1 <= days_ <= 3 and value > 5 for days_, value in ahead), (day, s_, "bought before a dividend of 16 %", ahead)      # on the session itself the entry is less the dividend (daily_plan.exdiv_shift)
            kept = set((x["cut"]["evidence"]["retention"] or {}).get("names") or {})
            assert kept <= before.get(x["class"], set()), (day, "a place was kept without a proved right", kept)
            before = {x["class"]: {d["symbol"] for d in main["decisions"] if d["decision"] in pp.RETAINED and ("primary", d["symbol"]) not in x["gone"]} if main["day"] in R.WHOLE_DAYS else set()}
        key = lambda rows: sorted(json.dumps([str(r[k]) for k in ("class", "row_kind", "event", "session", "decision_session", "symbol", "source", "way", "body")]) for r in rows if r["row_kind"] in ("name", "portfolio"))  # noqa: E731
        assert key(self.ledger) == key(self.evening(days[-1]["n"], None)), "evening by evening is not what one run at the end says"
        for c in ("rehearsal", "of record"):
            mine = [r for r in self.ledger if r["class"] == c]
            assert not mine or not L.verify(mine)
            for source in R.SOURCES:
                ours = [r for r in mine if r["source"] == source and r["way"] in ("primary", "one convention")]
                had = {(str(r["decision_session"]), r["symbol"]) for r in ours if r["row_kind"] == "portfolio" and r["event"] == "bought"}
                assert had <= {(on(x["n"]), s_) for x in days if x["class"] == c for s_ in bought(x, source) if (source, s_) not in x["gone"]}, "the portfolio holds what no decision bears out"
                told = {(str(r["decision_session"]), r["symbol"]) for r in ours if r["row_kind"] == "name" and r["event"] in ("filled", "not_filled", "not_measurable")}
                assert {(on(x["n"]), s_) for x in days if x["class"] == c for s_ in bought(x, source)} <= told, "a decision that the ledger does not follow"
        return {source: [x["lists"][source]["day"] for x in days] for source in R.SOURCES}


@pytest.mark.parametrize("second", [False, True])
@pytest.mark.parametrize("seed", range(3))
def test_c7_a_week_on_which_nothing_goes_wrong_decides_every_day(monkeypatch, tmp_path, capsys, seed, second):
    w = Week(monkeypatch, tmp_path, capsys, seed=seed, second=second)
    for n in SESSIONS:
        w.day(n)
    says = w.judged()
    assert all(x["sound"] for x in w.days) and "BUY" in says["primary"] and ("BUY" in says["rebound_list"]) is second


def test_c7_the_last_word_of_a_day_reaches_the_next_one(monkeypatch, tmp_path, capsys):
    """The last step before the open withdraws the purchase and gets no answer to its proof: the workbook does not hear of it. The step after the open says
    it, or the next day's cut takes the purchase for one that stands, its receipt does not, and a day on which nothing went wrong decides nothing."""
    w = Week(monkeypatch, tmp_path, capsys, seed=2)
    w.script = {(n, 13 * 60 + 30): ({"QQA.US": "40", "QQB.US": "40"}, "withdrawal_proof", True) for n in SESSIONS}
    for n in SESSIONS:
        w.day(n)
    says = w.judged()["primary"]
    assert any(x["gone"] for x in w.days[:-1]) and all(d in R.WHOLE_DAYS for d in says)


WEEKS = [(n, False) for n in (*range(8), 178, 330)] + [(n, True) for n in (*range(8), 209, 243)]      # the last two of each: weeks on which the last look at the calendar, or its mark and record, are missed when they are taken out


@pytest.mark.parametrize("seed,second", WEEKS)
def test_c7_whatever_goes_wrong_in_a_week(monkeypatch, tmp_path, capsys, seed, second):
    """Reports and dividends that move, calendar runs that are refused, half answered or never recorded, prices that cross a stop and come back, a store
    that fails before or after any write. No purchase before a report or a dividend that a run has read, no place kept without a proved right, a
    portfolio of what stands and nothing else - and the first day on which nothing goes wrong decides, whatever the days before it were."""
    w = Week(monkeypatch, tmp_path, capsys, random.Random(seed), second=second)
    for n in SESSIONS:
        w.day(n)
    w.judged()


@pytest.mark.parametrize("wrong", [False, True])
@pytest.mark.parametrize("seed", range(3))
def test_c8_two_rehearsals_a_freeze_and_the_days_of_record(monkeypatch, tmp_path, capsys, seed, wrong):
    """The road to the first session, with both lists: two days of rehearsal on one store, the registry frozen by its tool from what the store proves of them, and the
    days after it by the same code, now of record. The first of them inherits nothing from the rehearsals."""
    w = Week(monkeypatch, tmp_path, capsys, seed=seed, second=True)
    for n in SESSIONS[:2]:
        w.day(n)
    draft = drafted(*(on(n) for n in SESSIONS[:2]))
    basis = [F.receipt_of(q) for q in Z.asked(w.store.data, *(on(n) for n in SESSIONS[:2]))]
    assert [why for _r, why in basis] == ["", ""]
    new, why = F.freeze(draft, [r for r, _why in basis], ROOT, Z.NOW, Z.PASSED, Z.ARMS, Z.was)
    assert why == [], why
    new["starts"] = dict(new["starts"], first_session=on(2))
    (tmp_path / "registry.json").write_text(json.dumps(new), encoding="utf-8")
    monkeypatch.setattr(R, "REGISTRY", str(tmp_path / "registry.json"))
    w.first, w.wrong = on(2), wrong
    for n in SESSIONS[2:]:
        w.day(n)
    says = w.judged()
    assert w.days[2]["cut"]["evidence"]["retention"]["names"] == {} and (wrong or all(d in R.WHOLE_DAYS for days in says.values() for d in days))


# ---------------------------------------------------------------- C9: the road itself, on its own days
ROAD, FEBRUARY = 48, ("2027-02-10", "2027-02-16", "2027-02-12", "2027-02-18")      # on(48) is Monday 28 December; no report of these companies is near
WRITES = ("body", *(("seal", R.REHEARSAL + x) for x in R.SOURCES), *(("proof", R.REHEARSAL + x) for x in R.SOURCES))      # what the receipt's step writes of a day with both lists


def proved(w, *days):
    """What the freeze reads of these sessions in the store, by its own query."""
    return [F.receipt_of(q) for q in Z.asked(w.store.data, *days)]


@pytest.mark.parametrize("seed", range(2))
def test_c9_from_the_rehearsal_of_28_december_to_the_first_days_of_record(monkeypatch, tmp_path, capsys, seed):
    """One line of time (ChatGPT's review of 15a0899f: "the receipt step's actual stored rows, a genuine proved basis, the unchanged first session of the
    frozen registry and the first day of record"): the calendar's run of the 27th; Monday, Tuesday and Wednesday as rehearsals, each by the receipt's
    own step; the registry of this very checkout, not a word of it changed, frozen on Wednesday after the close from what the store proves;
    Thursday, still a rehearsal, under it; the closed Friday and the weekend; and 4 and 5 January, of record."""
    w = Week(monkeypatch, tmp_path, capsys, seed=seed, second=True, begins=ROAD, reports=FEBRUARY)
    for n in (ROAD, ROAD + 1, ROAD + 2):
        w.day(n)
    draft, days = registry_draft.data(), [on(ROAD + k) for k in range(3)]
    assert days == ["2026-12-28", "2026-12-29", "2026-12-30"] and draft["starts"]["rehearsals"] == days[:1]
    basis = proved(w, *days)
    assert [why for _r, why in basis] == ["", "", ""] and F.receipt_of(Z.asked(w.store.data, *days[:2])[0])[0]["proved"] == days
    after = lambda h, m: dt.datetime(2026, 12, 30, h, m, tzinfo=UTC)  # noqa: E731
    asked = lambda now, rows=basis: F.freeze(draft, [r for r, _why in rows], ROOT, now, Z.PASSED, Z.ARMS, Z.was)  # noqa: E731
    assert asked(after(20, 59))[0] is None and "the session of 2026-12-30 is not over" in asked(after(20, 59))[1] and asked(after(21, 5), basis[:0] + basis[1:])[0] is None      # not before the close, and not without Monday
    new, why = asked(after(21, 5))
    assert why == [] and new["starts"] == draft["starts"] and new["starts"]["first_session"] == "2027-01-04"
    for r in new["frozen_from"]["receipts"]:                                  # every receipt that it names stands in the store: its body, whole, and a seal and a proof of each list
        for source, part in r["parts"].items():
            mine = [x for x in w.store.data if (x["session"], x["receipt_id"], x["sha256"]) == (r["session"], part["receipt_id"], part["sha256"])]
            assert {x["row_kind"] for x in mine if x["kind"] == R.REHEARSAL + source} >= {"seal", "proof"} and [R.digest(x["body"]) for x in mine if x["row_kind"] == "body"] == [part["sha256"]]
    (tmp_path / "registry.json").write_text(F.text_of(registry_draft.text(), new), encoding="utf-8")
    monkeypatch.setattr(R, "REGISTRY", str(tmp_path / "registry.json"))
    for n in (ROAD + 3, ROAD + 7, ROAD + 8):
        w.day(n)
    says = w.judged()
    assert [on(x["n"]) for x in w.days[3:]] == ["2026-12-31", "2027-01-04", "2027-01-05"] and [x["class"] for x in w.days] == ["rehearsal"] * 4 + ["of record"] * 2
    assert all(d in R.WHOLE_DAYS for days_ in says.values() for d in days_) and w.days[4]["cut"]["evidence"]["retention"]["names"] == {}      # it inherits nothing from a rehearsal
    first = [r for r in w.store.data if r["session"] == "2027-01-04" and r["row_kind"] == "body"]
    assert first and all((b["class"], b["registry"]["status"], b["rehearsal_because"]) == ("of record", "frozen", []) for b in (json.loads(r["body"]) for r in first))
    assert {r["class"] for r in w.ledger if r["decision_session"] == "2027-01-04" and r["symbol"]} == {"of record"}      # the rehearsal's own portfolio goes on beside it, and decides nothing more


@pytest.mark.parametrize("after", [False, True], ids=["refused", "written without an answer"])
@pytest.mark.parametrize("write", range(len(WRITES)))
def test_c9_a_write_that_failed_leaves_the_freeze_without_its_rehearsal(monkeypatch, tmp_path, capsys, write, after):
    """"A failure at any earlier store write must leave that freeze without its prerequisite." On 28 December each step before the open fails at the same write. The
    registry is frozen in the evening where the store proves a decision of both lists, and nowhere else; without it 4 January is a rehearsal."""
    w = Week(monkeypatch, tmp_path, capsys, seed=1, second=True, begins=ROAD, reports=FEBRUARY)
    w.script = {(ROAD, minute): ({}, WRITES[write], after) for minute in (11 * 60, 12 * 60 + 30, 13 * 60 + 30)}
    w.day(ROAD)
    truth = R.decision_of(S.stored(w.store, on(ROAD)), on(ROAD), True)
    whole = truth is not None and all(truth["sources"][x]["day"] in R.WHOLE_DAYS for x in R.SOURCES)
    assert whole is (after and write > 0)                                     # a seal or a proof that is there counts, once a later step has read it back; a body alone never does
    (got, why), = proved(w, on(ROAD))
    draft = registry_draft.data()
    draft["starts"]["freeze_window"]["from"] = "2026-12-28T21:00:00Z"          # on the evening of this one day; the registered window begins after the session of the 30th
    new, no = F.freeze(draft, [got] if got else [], ROOT, dt.datetime(2026, 12, 28, 21, 5, tzinfo=UTC), Z.PASSED, Z.ARMS, Z.was)
    own = whole and Z.by_itself(S.stored(w.store, on(ROAD)), on(ROAD))
    assert (new is not None) is own, (why, no)                                # a later step completed another one's seal or proof: the decision stands, and the freeze has not the evidence of the run that granted it
    if whole and not own:
        assert all("it was granted by the run of another receipt" in x for x in no)
    if not whole:
        assert "no rehearsal of 2026-12-28 counts" in why or "the rehearsal of 2026-12-28, which the registry designates, did not decide every list that is on" in " | ".join(no)
        assert R.klass_of(R.registry_stamp(ROOT), ROOT, dt.date(2027, 1, 4)) == "rehearsal"
