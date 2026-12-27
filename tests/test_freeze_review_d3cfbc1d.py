import datetime as dt

import pytest

from tests import test_chain_o1 as C, test_decision_receipt as T, test_freeze_registry as Z
from tests.test_chain_o1 import _as_a_workflow, _calendar_day, _env  # noqa: F401


@pytest.mark.parametrize("case", ["ok", "build", "seal", "proof", "retry_cal", "retry_plan"])
def test_authorizing_run(monkeypatch, tmp_path, capsys, case):
    w = C.Week(monkeypatch, tmp_path, capsys, seed=1, second=True, begins=C.ROAD, reports=C.FEBRUARY)
    last = C.ROAD + 2
    if case.startswith("retry"):
        w.script = {(last, 660): ({}, "proof", False)}
    plan, files, make = w.plan, C.pp.files, C.pp.producer_record
    real, utc, seen = C.R.calendar_now, C.S.utc, []

    def changed(name, env, root, now, *args, **kw):
        if name == "calendar_sync" and now.day == 30:
            env = dict(env, TFB_CAL_LAST_REPORT="on")
        return make(name, env, root, now, *args, **kw)

    def look(n, minute):
        with monkeypatch.context() as m:
            if case == "retry_plan" and n == last and minute == 750:
                m.setattr(C.pp, "files", lambda root: {**files(root), "scripts/daily_plan.py": "b" * 64})
            plan(n, minute)

    def read(made, book, now):
        if now.day == 30 and now.hour == 11:
            if len(seen) == {"build": 0, "seal": 1, "proof": 2}.get(case):
                with monkeypatch.context() as m:
                    m.setattr(C.S, "utc", lambda t, n: utc("11:03" if t == "12:16" else t, n))
                    m.setattr(C.pp, "producer_record", changed)
                    w.calendar(last)
            seen.append(now)
        return real(made, book, now)

    w.plan = look
    if case == "retry_cal":
        monkeypatch.setattr(C.pp, "producer_record", changed)
    monkeypatch.setattr(C.R, "calendar_now", read)
    days = range(C.ROAD, last + 1)
    for n in days:
        w.day(n)
    receipts = [r for r, _ in C.proved(w, *map(C.on, days))]
    assert bool(all(receipts) and Z.go(receipts)[0]) == (case == "ok")


@pytest.mark.parametrize("case", ["settled", "later", "calendar", "rebound"])
def test_real_cut(case):
    rows = [T.row(), T.row("QQR.US", labels="SECOND SOURCE - the rebound list", Rank=901)]
    reb = T.listed(env={"TFB_REBOUND_LIST": "20"})
    old = T.stood(cut={"sources": {"primary": dict(T.WHOLE, declared=0, read=0), "rebound_list": reb}})
    before = old["cut"]["evidence"]["retention"]
    prior, sha = before["session"], "a" * 64
    rid = T.pp.receipt_name(prior, sha)
    ledger = {"QQZ.US": dict(count=1, kind="PICK", source="primary", status="OPEN")}
    primary = dict(day="BUY", receipt_id=rid, sha256=sha, withdrawn={},
                   picks=[dict(symbol="QQZ.US", decision="BUY", qty=1)])
    proved = {"store": dict(session=prior, sources={"primary": primary}), "ledger": ledger}
    ret = dict(before, receipt_id=rid, sha256=sha, rights={"QQZ.US": 1}, names={"QQZ.US": 1}, rows=ledger)
    if case == "settled":
        before.update(ret)
    if case == "rebound":
        reb = T.listed(env={"TFB_REBOUND_LIST": "10"})
    cut = {"evidence": dict(T.EVIDENCE, retention=ret), "sources": {"primary": dict(T.WHOLE), "rebound_list": reb}}
    run = T.run(rows, pub=T.publication(rows, earlier=[old], cut=cut))
    run["producers"] = {
        "exit_plan": T.pp.producer_record("exit_plan", C.EXIT_SET, T.ROOT, T.NOW, T.EXIT_PAGE),
        "rebound_watch": T.pp.producer_record("rebound_watch", C.REB_SET, T.ROOT, T.AT_CUT, T.REB_PAGE)}
    env = dict(GITHUB_SHA=Z.COMMIT, RECEIPT_SETTINGS="TFB_TAP_STALE_H", TFB_TAP_STALE_H="3")
    cal = dict(T.CAL_RUN, settings={"TFB_CAL_DIVIDENDS": "off"}) if case == "calendar" else T.CAL_RUN
    doc = T.R.build(run, T.DAY1, T.NOW, env, proved=proved, since={"producer": cal, "fault": "", "names": {}})
    day = T.DAY1.isoformat()
    r, why = Z.F.receipt_of(Z.asked(Z.store_of(doc, at="13:05").data, day)[0])
    assert r and set(r["days"].values()) == ({"NO BUY"} if case == "settled" else {"BUY"}), why
    starts = dict(Z.REG["starts"], first_session="2027-01-05", rehearsals=[day], freeze_by=day + "T23:00:00Z",
                  freeze_window={"from": day + "T21:00:00Z", "to": day + "T22:00:00Z"})
    now = dt.datetime(2027, 1, 4, 21, 30, tzinfo=T.UTC)
    new, why = Z.go([r], reg=dict(Z.REG, starts=starts), now=now)
    assert bool(new) == (case in ("settled", "later")), why


@pytest.mark.parametrize("case", ["ok", "equal", "before", "skew", "weekly", "runner", "late"])
def test_arms_order(case):
    t = Z.arms_tables()
    c, p, d = (t[k] for k in (Z.F.ARMS[1], Z.F.PASSES, Z.F.COMPLETIONS))
    if case == "equal":
        d[0]["_loaded"] = c[2]["ended_at"]
    if case == "before":
        d[0]["_loaded"] = "2026-12-26T13:05:00.000000Z"
    if case == "skew":
        c[2]["ended_at"] = "2026-12-26T13:11:20.000000Z"
        d[0] = Z.done_row(p[0], c[2], loaded="2026-12-26T13:01:21.000000Z")
    if case == "weekly":
        c[0]["ended_at"] = "2026-12-26T13:05:01.000000Z"
    if case == "runner":
        p[0]["made_at"] = "2026-12-26T13:04:30.000000Z"
    if case == "late":
        c[1]["made_at"] = "2026-12-28T14:31:00.000000Z"
    held, why = Z.F.arms_of(Z.arms_asked(t), Z.NOW, Z.F.REPOSITORY)
    assert bool(Z.go([Z.TWO[1]], held=held)[0]) == (case in ("ok", "equal")), why
