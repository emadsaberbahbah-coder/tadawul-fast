"""The whole chain on one day, every link by its own code: the calendar's requests -> its run and its record -> the plan's cut and its looks -> the
day's receipt -> the freeze of the registry -> a decision of record -> the paper portfolio and the ledger. Invented symbols and prices.

Each script has its suite, and each suite makes the input of its script by hand. What one script writes and the next one reads is held here:
a field that is renamed, a word that a reader does not know, a class that two of them judge otherwise. Then days that follow each other (Week):
what a day leaves to the next one - a mark, a record, a proved decision, a place that is kept, a row of the ledger - and the freeze between them.
"""
import copy
import datetime as dt
import json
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
from tests import test_calendar_attempts as A  # noqa: E402
from tests import test_calendar_request_outcomes as C  # noqa: E402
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


# ---------------------------------------------------------------- C7, C8: days that follow each other
SESSIONS = (0, 1, 2, 3, 6, 7)                                                 # 10 to 13, 16 and 17 November
TAP_ENV = {"TFB_RECEIPT_WRITE": "on", "GITHUB_SHA": "c0ffee", "RECEIPT_SETTINGS": "TFB_TAP_A", "TFB_TAP_A": "1"}


def on(n):
    return dt.date(2026, 11, 10 + n).isoformat()


class Week:
    """The system on one workbook and one store, day after day, by its own code and at its own hours: the calendar's run at 12:16 UTC, on weekends too;
    the cut at 07:00; three looks before the open, each with the receipt's step after it, and one step after the open; the ledger's run in the
    evening. rnd: what goes wrong (None: nothing does). `told` is the witness: what the provider has said to a run that read its answer."""

    def __init__(self, monkeypatch, tmp_path, capsys, rnd=None, seed=0):
        self.mp, self.path, self.capsys, self.wrong, self.rnd = monkeypatch, tmp_path, capsys, rnd is not None, rnd or random.Random(seed)
        self.reports, self.pays, self.told = {"QQA.US": "2026-12-24", "QQB.US": "2026-12-28"}, {}, {"reports": {}, "pays": {}}
        S.one_seat(monkeypatch)
        monkeypatch.setenv("TFB_PLAN_STABLE", "strict")
        monkeypatch.setenv("TFB_PLAN_PUBLICATION", "on")
        self.b = S.tabs(qual=S.both(80, 60), cal=[list(sync.HEADERS)], run_of=False, My_Portfolio=Sheet([["Symbol"], ["QQH.US"]]))
        self.store, self.runs, self.ledger, self.days, self.left_well, self.first = S.T.Store(), 0, None, [], True, "2027-01-04"
        self.calendar(-1)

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

    def quotes(self, n, hhmm, prices):
        cell = lambda name, c, sym: prices.get(sym, c) if name == "Current Price" else c.replace("2026-11-10 06:30:00", "%s %s:00" % (on(n), hhmm))  # noqa: E731
        self.b.tabs["Global_Markets"] = Sheet([S.HEAD] + [[cell(name, c, r[0]) for name, c in zip(S.HEAD, r)] for r in S.SOURCES[1:]])

    def receipt(self, n, minute, fails=None, after=False):
        when, real = S.utc("%02d:%02d" % divmod(minute, 60), n), S.T.Store.add

        def add(store, r, job):
            if r["row_kind"] == fails and not after:
                raise RuntimeError("503")
            done = real(store, r, job)
            if r["row_kind"] == fails:
                raise RuntimeError("no answer")
            return done
        grid, made = self.b.tabs["_Daily_Plan"].values, when - dt.timedelta(minutes=20)
        run = dict(S.T.run(), at=(when - dt.timedelta(minutes=1)).isoformat(), publication=self.b.tabs[pp.TAB].values, ledger_grid=[list(r) for i, r in enumerate(grid) if i == 0 or str(r[0])[:10] == on(n)],
                   exit_page_sha256=pp.page_sha(EXIT, "exit_plan"), capture=dict(S.T.CAPTURE, as_of=(when - dt.timedelta(minutes=30)).isoformat()),
                   producers={"exit_plan": pp.producer_record("exit_plan", {"TFB_EXIT_A": "1"}, ROOT, made, EXIT), "rebound_watch": pp.producer_record("rebound_watch", {"TFB_REBOUND_A": "1"}, ROOT, made, REB)})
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
        assert S.run(self.b, now=S.utc("07:00", n), monkeypatch=self.mp) == 0
        cut, first, crossed, must = S.record(self.b)["cut"], None, set(), set()      # first: the provider's words when the decision was first proved
        for minute in (11 * 60, 12 * 60 + 30, 13 * 60 + 30):
            prices = {s_: rnd.choice(["50", "50", "50", "49", "40"]) for s_ in ("QQA.US", "QQB.US")} if self.wrong else {}
            self.quotes(n, "%02d:%02d" % divmod(minute - 5, 60), prices)
            assert S.run(self.b, now=S.utc("%02d:%02d" % divmod(minute, 60), n), monkeypatch=self.mp) == 0
            fails = rnd.choice([None, None, None, None, "body", "seal", "proof", "withdrawal", "withdrawal_proof"]) if self.wrong else None
            crossed |= {s_ for s_, p in prices.items() if p == "40"} if first is not None else set()
            self.receipt(n, minute + 4, fails, rnd.random() < 0.5)
            if first is None and any(r["row_kind"] == "proof" and r["kind"].endswith("primary") and r["session"] == day for r in self.store.data):
                first = copy.deepcopy(self.told)
            must |= crossed if fails is None else set()                       # a step that went well after the price had crossed the stop of what was decided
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
        self.days.append({"n": n, "sound": sound, "told": [told] + ([first] if first else []), "must": must, "cut": cut, "class": klass, "main": got["sources"]["primary"] if got else {"day": None, "decisions": []},
                          "gone": {s_ for src, s_ in R.withdrawals_of(rows, day, klass == "rehearsal") if src == "primary"}})
        self.ledger = self.evening(n, self.ledger)

    def evening(self, n, ledger):
        bars = [{"source": "deep", "symbol": s_, "date": d.isoformat(), "open": 50.0, "high": 50.5, "low": 49.5, "close": 50.0, "adj_close": 50.0, "volume": 1e6}
                for s_ in ("QQA.US", "QQB.US", L.SPY) for d in Q.DAYS if d.isoformat() <= on(n)]
        t = W.Tables([{"row_json": json.dumps(r, default=lambda d: int(d.timestamp() * 1e6))} for r in self.store.data], bars, copy.deepcopy(ledger))
        rc, said = W._run(self.mp, self.capsys, t, S.utc("23:50", n), TFB_PAPER_LEDGER_WRITE="on", TFB_PAPER_REHEARSAL_FROM=on(0), TFB_PAPER_LEDGER_FROM=self.first)
        assert rc == 0, said
        return t.ledger or []

    def judged(self):
        """What has to be true of any week. The witnesses are the provider's words, the store and the plan's own record - not the page."""
        before, days = {}, self.days
        bought = lambda x: {d["symbol"] for d in x["main"]["decisions"] if d["decision"] == "BUY"} if x["main"]["day"] in R.WHOLE_DAYS else set()  # noqa: E731
        for x in days:
            day = dt.date.fromisoformat(on(x["n"]))
            assert not x["sound"] or x["main"]["day"] in R.WHOLE_DAYS, (day, "nothing went wrong, and the day decided nothing", x["main"].get("faults"))      # whatever went wrong on the days before
            for s_, told in ((s_, told) for s_ in bought(x) for told in x["told"]):      # by what was known at the cut, and when the decision was first proved
                report, ahead = told["reports"].get(s_), [((dt.date.fromisoformat(p["date"]) - day).days, p["value"]) for p in told["pays"].get(s_, [])]
                assert not report or not 0 <= (dt.date.fromisoformat(report) - day).days <= 7, (day, s_, "bought before its report of", report)
                assert not any(1 <= days_ <= 3 and value > 5 for days_, value in ahead), (day, s_, "bought before a dividend of 16 %", ahead)      # on the session itself the entry is less the dividend (daily_plan.exdiv_shift)
                assert s_ not in x["must"] or s_ in x["gone"] or any(days_ == 0 for days_, _v in ahead), (day, s_, "its price crossed the stop, and it stands")
            kept = set((x["cut"]["evidence"]["retention"] or {}).get("names") or {})
            assert kept <= before.get(x["class"], set()), (day, "a place was kept without a proved right", kept)
            before = {x["class"]: {d["symbol"] for d in x["main"]["decisions"] if d["decision"] in pp.RETAINED} - x["gone"] if x["main"]["day"] in R.WHOLE_DAYS else set()}
        key = lambda rows: sorted(json.dumps([str(r[k]) for k in ("class", "row_kind", "event", "session", "decision_session", "symbol", "source", "way", "body")]) for r in rows if r["row_kind"] in ("name", "portfolio"))  # noqa: E731
        assert key(self.ledger) == key(self.evening(days[-1]["n"], None)), "evening by evening is not what one run at the end says"
        for c in ("rehearsal", "of record"):
            mine = [r for r in self.ledger if r["class"] == c]
            assert not mine or not L.verify(mine)
            ours = [r for r in mine if r["source"] == "primary" and r["way"] in ("primary", "one convention")]
            had = {(str(r["decision_session"]), r["symbol"]) for r in ours if r["row_kind"] == "portfolio" and r["event"] == "bought"}
            assert had <= {(on(x["n"]), s_) for x in days if x["class"] == c for s_ in bought(x) - x["gone"]}, "the portfolio holds what no decision bears out"
            told = {(str(r["decision_session"]), r["symbol"]) for r in ours if r["row_kind"] == "name" and r["event"] in ("filled", "not_filled", "not_measurable")}
            assert {(on(x["n"]), s_) for x in days if x["class"] == c for s_ in bought(x)} <= told, "a decision that the ledger does not follow"
        return [x["main"]["day"] for x in days]


@pytest.mark.parametrize("seed", range(3))
def test_c7_a_week_on_which_nothing_goes_wrong_decides_every_day(monkeypatch, tmp_path, capsys, seed):
    w = Week(monkeypatch, tmp_path, capsys, seed=seed)
    for n in SESSIONS:
        w.day(n)
    assert all(x["sound"] for x in w.days) and "BUY" in w.judged()


WEEKS = (*range(8), 106, 123, 139, 164, 197, 293, 581)                        # the last seven: weeks on which a protection that is taken out is missed


@pytest.mark.parametrize("seed", WEEKS)
def test_c7_whatever_goes_wrong_in_a_week(monkeypatch, tmp_path, capsys, seed):
    """Reports and dividends that move, calendar runs that are refused, half answered or never recorded, prices that cross a stop and come back, a store
    that fails before or after any write. No purchase before a report or a dividend that a run has read, no place kept without a proved right, a
    portfolio of what stands and nothing else - and the first day on which nothing goes wrong decides, whatever the days before it were."""
    w = Week(monkeypatch, tmp_path, capsys, random.Random(seed))
    for n in SESSIONS:
        w.day(n)
    w.judged()


@pytest.mark.parametrize("wrong", [False, True])
@pytest.mark.parametrize("seed", range(3))
def test_c8_two_rehearsals_a_freeze_and_the_days_of_record(monkeypatch, tmp_path, capsys, seed, wrong):
    """The road to the first session: two days of rehearsal on one store, the registry frozen by its tool from what the store proves of them, and the
    days after it by the same code, now of record. The first of them inherits nothing from the rehearsals."""
    w = Week(monkeypatch, tmp_path, capsys, seed=seed)
    for n in SESSIONS[:2]:
        w.day(n)
    draft = json.loads((ROOT / R.REGISTRY).read_text(encoding="utf-8"))
    basis = [F.receipt_of(q) for q in Z.asked(w.store.data, *(on(n) for n in SESSIONS[:2]))]
    assert [why for _r, why in basis] == ["", ""]
    new, why = F.freeze(draft, [r for r, _why in basis], ROOT, dt.datetime(2026, 12, 31, 18, 0, tzinfo=UTC), ("a", "b"))
    assert why == [], why
    new["starts"] = dict(new["starts"], first_session=on(2))
    (tmp_path / "registry.json").write_text(json.dumps(new), encoding="utf-8")
    monkeypatch.setattr(R, "REGISTRY", str(tmp_path / "registry.json"))
    w.first, w.wrong = on(2), wrong
    for n in SESSIONS[2:]:
        w.day(n)
    says = w.judged()
    assert w.days[2]["cut"]["evidence"]["retention"]["names"] == {} and (wrong or all(d in R.WHOLE_DAYS for d in says))
