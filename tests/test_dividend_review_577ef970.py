"""Offline checks of dividend continuity at 577ef970."""
import pytest
from tests.test_dividend_evidence import cut, pp, _env, _calendar_day  # noqa: F401
from tests.test_dividend_review_5bdf9f08 import DAY, NEAR, C, turn, plan, paying

B = "QQB.US"


@pytest.mark.parametrize("roll", [False, True])
@pytest.mark.parametrize("saved", [False, True])
def test_interrupted(monkeypatch, tmp_path, roll, saved):
    prior = turn(monkeypatch, tmp_path, {})
    both = turn(monkeypatch, tmp_path, {B: [paying("2026-11-09", .05), paying(NEAR, 8.13)]}, prior)
    assert NEAR in both[1][1][9]
    if not saved:
        both = (*both[:2], prior[2])
    if roll:
        synced = C.synced
        monkeypatch.setattr(C, "synced", lambda *a, **k: synced(*a, day=DAY, **k))
    final = turn(monkeypatch, tmp_path, {}, both)
    assert final is None or plan(monkeypatch, final) != "PICK"


@pytest.mark.parametrize("middle", ["same", "currency", "unknown", "larger", "smaller"])
def test_amount(monkeypatch, tmp_path, middle):
    old = turn(monkeypatch, tmp_path, {B: [paying(NEAR, 8.13)]})
    event = {
        "same": [paying(NEAR, .05)],
        "currency": [paying(NEAR, .05, "CAD")],
        "unknown": [paying(NEAR, None, None)],
        "larger": [paying(NEAR, 9), paying("bad", 1)],
        "smaller": [paying(NEAR, .05), paying("bad", 1)],
    }[middle]
    second = turn(monkeypatch, tmp_path, {B: event}, old)
    final = turn(monkeypatch, tmp_path, {B: [paying(NEAR, .05)]}, second)
    assert final is None or plan(monkeypatch, final) != "PICK"


@pytest.mark.parametrize("name", ["QQA.US", "QQA", "QQAB.US", "QQX"])
def test_alias(monkeypatch, name):
    kinds, _, made, _ = cut(monkeypatch, ev={name: [NEAR, 8.0, "USD"]}, paid={})
    affected = name in ("QQA.US", "QQA")
    assert bool(pp.technical(made)["primary"]) == affected, kinds
    assert (kinds["QQA.US"] != "PICK") == affected


@pytest.mark.parametrize("kind", ["error", "message", "separate", "foreign"])
def test_day(monkeypatch, tmp_path, kind):
    event = [paying(NEAR, 8.13, code=B)]
    if kind == "separate":
        event.append({"error": "quota"})
    elif kind == "foreign":
        event[0].update(code="QQX.US", error="quota")
    else:
        event[0][kind] = "quota"
    old = turn(monkeypatch, tmp_path, {B: event})
    final = turn(monkeypatch, tmp_path, {}, old)
    assert (plan(monkeypatch, final) == "PICK") == (kind == "foreign")
