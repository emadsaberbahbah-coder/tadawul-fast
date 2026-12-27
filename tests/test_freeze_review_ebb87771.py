import datetime as dt
import pytest
from tests import test_chain_o1 as C, test_decision_receipt as T
from tests import test_freeze_registry as Z, test_selection_arms_record as A
from tests.test_chain_o1 import _env, _calendar_day, _as_a_workflow  # noqa: F401
from tests.test_selection_arms_record import lake  # noqa: F401


@pytest.mark.parametrize("case", ["ok", "rebound", "calendar", "look"])
def test_producers(monkeypatch, tmp_path, capsys, case):
    make = C.pp.producer_record

    def changed(name, env, root, now, *args, **kw):
        if case == "rebound" and name == "rebound_watch" and now.day == 28 and now.hour == 4:
            env = dict(env, TFB_REBOUND_LIST="10")
        if case == "calendar" and name == "calendar_sync" and now.day == 30:
            env = dict(env, TFB_CAL_LAST_REPORT="on")
        return make(name, env, root, now, *args, **kw)

    monkeypatch.setattr(C.pp, "producer_record", changed)
    w = C.Week(monkeypatch, tmp_path, capsys, seed=1, second=True, begins=C.ROAD, reports=C.FEBRUARY)
    if case == "calendar":
        w.script = {(C.ROAD + 2, 660): ({}, "body", False)}
    plan, files = w.plan, C.pp.files

    def look(n, minute):
        with monkeypatch.context() as m:
            if case == "look" and n == C.ROAD and minute == 660:
                m.setattr(C.pp, "files", lambda root: dict(files(root), **{"scripts/daily_plan.py": "b" * 64}))
            plan(n, minute)

    w.plan = look
    days = range(C.ROAD, C.ROAD + 3)
    for n in days:
        w.day(n)
    receipts = [r for r, why in C.proved(w, *map(C.on, days))]
    assert bool(all(receipts) and Z.go(receipts)[0]) == (case == "ok")


@pytest.mark.parametrize("picks", ["3", "4"])
def test_settled_cut(picks):
    rows = [T.row(), T.row("QQR.US", labels="SECOND SOURCE - the rebound list", Rank=901)]
    reb = T.listed(env={"TFB_REBOUND_LIST": "20"})
    old = T.stood(cut={"settings": {"TFB_PLAN_PICKS": picks},
                       "sources": {"primary": dict(T.WHOLE, declared=0, read=0), "rebound_list": reb}})
    pub = T.publication(rows, earlier=[old], cut={"sources": {"primary": dict(T.WHOLE), "rebound_list": reb}})
    run = T.run(rows, pub=pub)
    run["producers"] = {
        "exit_plan": T.pp.producer_record("exit_plan", C.EXIT_SET, T.ROOT, T.NOW, T.EXIT_PAGE),
        "rebound_watch": T.pp.producer_record("rebound_watch", C.REB_SET, T.ROOT, T.AT_CUT, T.REB_PAGE)}
    env = dict(GITHUB_SHA=Z.COMMIT, RECEIPT_SETTINGS="TFB_TAP_STALE_H", TFB_TAP_STALE_H="3")
    doc = T.R.build(run, T.DAY1, T.NOW, env)
    assert [v["day"] for v in doc["sources"].values()] == ["NO BUY"] * 2
    day = T.DAY1.isoformat()
    r, why = Z.F.receipt_of(Z.asked(Z.store_of(doc, at="13:05").data, day)[0])
    starts = dict(Z.REG["starts"], first_session="2027-01-05", rehearsals=[day], freeze_by=day + "T23:00:00Z",
                  freeze_window={"from": day + "T21:00:00Z", "to": day + "T22:00:00Z"})
    now = dt.datetime(2027, 1, 4, 21, 30, tzinfo=T.UTC)
    assert bool(r and Z.go([r], reg=dict(Z.REG, starts=starts), now=now)[0]) == (picks == "3")


@pytest.mark.parametrize("field", ["ok", "job_id", "ended_at", "made_at"])
def test_rejected_commit(lake, monkeypatch, capsys, field):  # noqa: F811
    A._both_readings(lake)
    lake.week.update(entry="2026-12-28")
    monkeypatch.setenv("GITHUB_REPOSITORY", Z.F.REPOSITORY)
    monkeypatch.setenv("GITHUB_RUN_ID", "51300000001")
    io = A.shelf(True)
    append = io.append

    def write(table, row):
        if table == A.x.PASSES:
            lake.now = A.CHRISTMAS + dt.timedelta(seconds=41)
        if field != "ok" and table == io.commits and len(lake.weeks(table)) == 2:
            v = "another" if field == "job_id" else A.pr._iso(A.pr._ts(row[field]) - dt.timedelta(seconds=1))
            row = dict(row, **{field: v})
        return append(table, row)

    lake.now += dt.timedelta(seconds=1)
    monkeypatch.setattr(io, "append", write)
    if field == "ok":
        assert A.x.rehearse(io, A.REG, A.PROTO, A._clock(0, 40, 43))
    else:
        with pytest.raises(A.x.Stop, match="does not say what its load's answer said"):
            A.x.rehearse(io, A.REG, A.PROTO, A._clock(0, 40, 43))
    assert ("REHEARSAL PASSED" in capsys.readouterr().out) == (field == "ok")
    A.fixed(lake)
    lake.week.update(status="final")
    monkeypatch.setenv("GITHUB_RUN_ID", "51300000002")
    verdict = A.x.reconcile(A.shelf(True), A.REG, A.PROTO, lambda: dt.datetime(2026, 12, 29, 9, tzinfo=A.UTC))
    assert verdict == {"2026-12-24": "kept (the same)"}
    assert can_freeze(lake.tables) == (field == "ok")


def can_freeze(t):
    held, why = Z.F.arms_of(Z.arms_asked(t), Z.NOW, Z.F.REPOSITORY)
    return bool(Z.go([Z.TWO[1]], held=held)[0])


@pytest.mark.parametrize("case", ["ok", "before", "after", "repeat", "reuse"])
def test_pass_order_and_identity(case):
    t = Z.arms_tables()
    weeks, commits, passes = (t[k] for k in (*Z.F.ARMS[:2], Z.F.PASSES))
    if case == "before":
        commits[-1]["ended_at"] = "2026-12-26T13:01:01.000000Z"
    if case == "after":
        commits[-1]["ended_at"] = "2026-12-28T14:29:59.000000Z"
    if case == "repeat":
        weeks.append(dict(weeks[-1]))
    if case == "reuse":
        passes.append(dict(passes[0], weekly_run="old1", v6_run="old2"))
    assert can_freeze(t) == (case == "ok")
