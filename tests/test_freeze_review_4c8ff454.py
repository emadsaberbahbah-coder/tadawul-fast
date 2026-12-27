import datetime as dt
import json

import pytest

from tests import test_freeze_registry as Z

R = Z.R
D = "2026-12-28"


def frozen(rows, *days):
    out = []
    for q in Z.asked(rows, *days):
        r, why = Z.F.receipt_of(q)
        if why:
            return False
        out.append(r)
    return Z.go(out)[0] is not None


@pytest.mark.parametrize("mode", ["off", "technical", "whole"])
def test_designated_off(mode):
    a = Z.body_of(Z.rec(D, days=dict(primary="technical", rebound_list="OFF")), kind="technical")
    a["sources"]["primary"]["faults"] = ["x"]
    b = Z.body_of(Z.rec(D, days=dict(primary="NO BUY", rebound_list={
        "off": "OFF", "technical": "technical", "whole": "NO BUY"}[mode])), built_at=D + "T12:18:00Z")
    if mode == "technical":
        b["kind"] = "technical"
        b["sources"]["rebound_list"]["faults"] = ["x"]
    for d, setting in ((a, "off"), (b, "off" if mode == "off" else "on")):
        cut = d["evidence"]["publication"]["cut"]
        cut["settings"]["TFB_PLAN_REBOUND"] = setting
        cut["sources"] = {"rebound_list": {"mode": setting}}
    t = Z.store_of(a)
    Z.store_of(b, "12:20", t, "2")
    got = R.decision_of(t.data, D, True)
    assert got["sources"]["rebound_list"]["day"] == ("NO BUY" if mode == "whole" else "OFF")
    assert frozen(t.data, D) == (mode != "technical")


@pytest.mark.parametrize("mode", ["own", "retry", "missing"])
def test_later_technical(mode):
    day = "2026-12-29"
    doc = Z.body_of(Z.rec(day, days=dict.fromkeys(R.SOURCES, "technical")), kind="technical")
    for s in doc["sources"].values():
        s["faults"] = ["x"]
    t = Z.store_of(doc, cut=(5, "before") if mode == "retry" else None)
    if mode == "retry":
        assert t.kinds() == ["body", "seal"]
        doc["built_at"] = day + "T12:18:00Z"
        Z.store_of(doc, "12:20", Z.store_uncut(t), "2")
    p = t.data[-1]
    assert p["row_kind"] == "proof"
    body = json.loads(p["body"])
    assert (body["by"]["receipt_id"] != p["receipt_id"]) == (mode == "retry")
    if mode == "missing":
        del body["by"]
        p["body"] = R.canonical(body)
    assert R.decision_of(t.data, day, True)["kind"] == "technical"
    assert frozen(Z.store_of(Z.body_of(Z.TWO[1])).data + t.data, D, day) == (mode == "own")


@pytest.mark.parametrize("source", R.SOURCES)
@pytest.mark.parametrize("good_read,bad_read,bad_write,ok", [
    (0, 1, 1, False), (1, 2, 2, True), (2, 1, 3, False), (1, 1, 3, False)])
def test_first_read(source, good_read, bad_read, bad_write, ok):
    def at(n):
        return dt.datetime.fromisoformat(f"{D}T12:0{n}:00+00:00")

    rows = Z.store_of(Z.body_of(Z.TWO[1])).data
    k = R.REHEARSAL + source
    p = next(r for r in rows if r["row_kind"] == "proof" and r["kind"] == k)
    good, bad = json.loads(p["body"]), json.loads(p["body"])
    bad["by"]["receipt_id"] = "other"
    bad["job"] = "other"
    good["read_at"], bad["read_at"] = at(good_read).isoformat(), at(bad_read).isoformat()
    p.update(body=R.canonical(good), written_at=at(good_read))
    rows.append(dict(p, body=R.canonical(bad), written_at=at(bad_write)))
    assert R._proved(rows, D)[k][1] == at(1)
    assert frozen(rows, D) == ok


@pytest.mark.parametrize("i", [0, 1])
@pytest.mark.parametrize("early", [False, True])
def test_read_back(i, early):
    t = Z.arms_tables()
    weeks, commits = (t[k] for k in Z.F.ARMS[:2])
    for w, c in zip(weeks, commits):
        c["made_at"] = w["made_at"]
    if early:
        commits[i]["made_at"] = "2026-12-26T13:0" + ("4:59" if i == 0 else "5:00") + ".999999Z"
    held, why = Z.F.arms_of(Z.arms_asked(t), Z.NOW, Z.F.REPOSITORY)
    assert bool(Z.go([Z.TWO[1]], held=held)[0]) == (not early), why
