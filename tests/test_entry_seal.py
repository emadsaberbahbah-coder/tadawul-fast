"""daily_plan 1.39.0 [ENTRY-SEAL] and decision_receipt 1.0.3: what each name of a cut would have been bought at, as the plan's own rule
gives it, and the first session from which a decision is one of record. Invented symbols and prices.

  E1 planned_entry() is the rule of a pick, in one place
  E2 the record of the cut holds it for a pick and for a name that waits
  E3 nothing else of the plan changes
  E4 a decision before the registry's first session is a rehearsal
"""
import datetime as dt
import json
from pathlib import Path

import pytest

from scripts import daily_plan as dp
from scripts import decision_receipt as R
from scripts import plan_publication as pp
from tests import test_plan_publication as T
from tests.test_daily_plan import Sheet, _env  # noqa: F401 - the environment of the plan's tests
from tests.test_decision_receipt import ENV, NOW, bound, frozen_root, ofr

ROOT, UTC = Path(__file__).resolve().parents[1], dt.timezone.utc
MON, SUN = dt.date(2026, 11, 30), dt.date(2026, 11, 29)
C = {"symbol": "QQA.US", "ccy": "USD", "price": 50.0}
FRI = dt.datetime(2026, 11, 27, 21, 0, tzinfo=UTC)


def k(day=MON, **more):
    return dict({"plan_date": day, "exdiv_shift": True, "cut_at": dt.datetime(2026, 11, 30, 5, 0, tzinfo=UTC)}, **more)


@pytest.mark.parametrize("name,ev,at,how,want", [
    ("no ex-date", {}, FRI, k(), (50.0, None, False, "")),
    ("the ex-date is the plan's session", {"exdiv_days": 0, "div_amount": 0.75}, FRI, k(), (49.25, 0.75, True, "levels set on")),
    ("Sunday's cut for Monday's ex-date", {"exdiv_days": 1, "div_amount": 0.75}, FRI, k(SUN), (49.25, 0.75, True, "levels set on")),
    ("the ex-date is after the session", {"exdiv_days": 1, "div_amount": 0.75}, FRI, k(), (50.0, None, False, "")),
    ("the amount is not on the calendar", {"exdiv_days": 0, "div_amount": None}, FRI, k(), (50.0, None, False, "[check]")),
    ("the price is from after the open", {"exdiv_days": 0, "div_amount": 0.75}, dt.datetime(2026, 11, 30, 15, 0, tzinfo=UTC), k(), (50.0, None, False, "already excludes")),
    ("no time of the price: the cut's own", {"exdiv_days": 0, "div_amount": 0.75}, None, k(), (49.25, 0.75, True, "levels set on")),
    ("no time of the price, and a cut after the open", {"exdiv_days": 0, "div_amount": 0.75}, None, k(cut_at=dt.datetime(2026, 11, 30, 15, 0, tzinfo=UTC)), (50.0, None, False, "already excludes")),
    ("the rule is off", {"exdiv_days": 0, "div_amount": 0.75}, FRI, k(exdiv_shift=False), (50.0, None, False, ""))])
def test_e1_the_entry_and_what_it_was_made_of(name, ev, at, how, want):
    got = dp.planned_entry(C, ev, at, how)
    assert (got["entry"], got["less"], got["applied"]) == want[:3] and (want[3] in got["word"] if want[3] else got["word"] == ""), (name, got)
    assert got["price"] == 50.0 and (got["amount"], got["ex_days"]) == (ev.get("div_amount"), ev.get("exdiv_days")) and got["price_at"] == (pp.stamp(at) if at else None)
    json.dumps(got)


def _cut(monkeypatch, amount=0.8, ex="2026-11-10", picks="1"):
    monkeypatch.setenv("TFB_PLAN_PICKS", picks)
    head = list(pp.TABLES["Dividend_Events"])
    row = lambda s: [{"Symbol": s, "Ex-Div Date": ex, "Days To ExDiv": 0, "Amount": amount, "Currency": "USD"}.get(c, "") for c in head]  # noqa: E731
    b = T.tabs(**({} if ex is None else {"paid": {s: [ex, amount, "USD"] for s in ("QQA.US", "QQB.US")}, "Dividend_Events": Sheet([head, row("QQA.US"), row("QQB.US")])}))
    assert T.run(b, monkeypatch=monkeypatch) == 0
    one = T.record(b)
    return one["cut"], {r["Symbol"]: r for r in pp.originals(one["cut"])}


def test_e2_the_record_holds_the_entry_of_a_pick_and_of_a_name_that_waits(monkeypatch):
    cut, rows = _cut(monkeypatch)
    names = cut["sizing"]["names"]
    kinds = {s: r["Kind"] for s, r in rows.items()}
    assert sorted(kinds.values()) == ["PICK", "PIPELINE"] and set(names) == set(rows)
    for sym, r in rows.items():
        said = names[sym]["planned"]
        assert said["applied"] and said["less"] == 0.8 and said["ex_days"] == 0 and said["entry"] == round(names[sym]["price"] - 0.8, 4) and said["price"] == names[sym]["price"]
        if r["Kind"] == "PICK":
            assert said["entry"] == dp.num(r["Entry"]) and said["word"] in r["Labels"]              # the very entry of the pick's row
        else:
            assert dp.num(r["Entry"]) in (None, said["price"])                                      # the row of a name that waits shows the plain price
    plain, _rows = _cut(monkeypatch, ex=None)
    assert all(v["planned"]["entry"] == v["price"] and not v["planned"]["applied"] and v["planned"]["word"] == "" for v in plain["sizing"]["names"].values())


def test_e3_the_plan_is_the_same(monkeypatch):
    """Every row of the cut, its size and its levels: with the record of the entry taken out, the cut is the one that was."""
    cut, rows = _cut(monkeypatch, picks="2")
    real = dp.sealed_entries
    monkeypatch.setattr(dp, "sealed_entries", lambda said, *a: said)
    was, before = _cut(monkeypatch, picks="2")
    assert before == rows and [r["Kind"] for r in rows.values()] == ["PICK", "PICK"]
    for v in cut["sizing"]["names"].values():
        v.pop("planned")
    assert cut["sizing"] == was["sizing"] and cut["sources"] == was["sources"] and real is not dp.sealed_entries


def test_e3_a_name_without_a_price_has_none():
    got = dp.sealed_entries({"QQA.US": {"price": None}, "QQB.US": {"price": 50.0}}, [dict(C, price=None), dict(C, symbol="QQB.US")], {}, {}, k())
    assert got["QQA.US"]["planned"] is None and got["QQB.US"]["planned"]["entry"] == 50.0


@pytest.mark.parametrize("first,day,want", [
    ("2027-01-04", dt.date(2027, 1, 4), []), ("2027-01-04", dt.date(2027, 1, 5), []), ("2027-01-05", dt.date(2027, 1, 4), ["the session is before the registry's first one"]),
    ("2027-01-04", dt.date(2026, 12, 24), ["the session is before the registry's first one"]), (None, dt.date(2027, 1, 4), ["the registry names no first session"]),
    ("soon", dt.date(2027, 1, 4), ["the registry names no first session"]), ("2027-01-03", dt.date(2027, 1, 4), ["the registry names no first session"])])
def test_e4_a_decision_is_of_record_from_the_first_session_on(tmp_path, first, day, want):
    """ChatGPT's requirement: a frozen registry that says 4 January classed a receipt of 24 December as one of record. (3 January 2027 is a Sunday.)"""
    root = frozen_root(tmp_path, {"starts": {"first_session": first} if first else {}})
    reg = R.registry_stamp(root)
    assert R.registry_fault(reg, root, day) == want and R.klass_of(reg, root, day) == ("rehearsal" if want else "of record")


def test_e4_the_receipt_and_its_seal_follow_the_class(tmp_path):
    day1 = dt.date(2027, 1, 4)
    for first, cls in (("2027-01-04", "of record"), ("2027-01-05", "rehearsal")):
        root = frozen_root(tmp_path / first, {"starts": {"first_session": first}})
        got = R.build(bound(cut=ofr() if cls == "of record" else None), day1, NOW, ENV, root)
        assert got["class"] == cls and R.row_kind_of(got).startswith("rehearsal-") is (cls == "rehearsal") and got["registry"]["first_session"] == first
    draft = R.registry_stamp(frozen_root(tmp_path / "draft", {"status": "draft"}))
    assert R.registry_fault(draft, tmp_path / "draft", day1) == ["the operating registry is not frozen"]      # a draft says that, and nothing of its day


def test_e5_the_calendar_s_run_is_held_to_the_frozen_registry(tmp_path):
    """The registry has to list the calendar's producer: its page is what the earnings rule of the main list reads."""
    from tests.test_decision_receipt import EVIDENCE
    day1, root = dt.date(2027, 1, 4), frozen_root(tmp_path / "a")
    at = lambda **more: bound(cut={"evidence": dict(EVIDENCE, retention=dict(EVIDENCE["retention"], **{"class": "of record"}), calendar=dict(EVIDENCE["calendar"], producer=dict(EVIDENCE["calendar"]["producer"], **more)))})  # noqa: E731
    got = R.build(at(), day1, NOW, ENV, root)
    assert (got["class"], got["kind"], got["faults"]) == ("of record", "economic", [])
    files = EVIDENCE["calendar"]["producer"]["files"]
    for change, why in ((dict(settings={"TFB_CALENDAR_ENABLED": "0"}), "calendar_sync ran with other settings or code"), (dict(files=dict(files, **{"scripts/run_calendar_sync.py": "0" * 64})), "calendar_sync ran with other settings or code"),
                        (dict(settings={}), "the settings or the code of calendar_sync are not known")):
        bad = R.build(at(**change), day1, NOW, ENV, root)
        assert bad["class"] == "of record" and bad["sources"]["primary"]["day"] == "technical" and any(why in f for f in bad["sources"]["primary"]["faults"]), (change, bad["faults"])
        assert not any("calendar_sync ran" in f for f in R.build(at(**change), day1, NOW, ENV, frozen_root(tmp_path / "b", {"status": "draft"}))["faults"])      # a draft binds nothing
    reg = json.loads((root / R.REGISTRY).read_text())
    short = frozen_root(tmp_path / "c", {"settings": {k: v for k, v in reg["settings"].items() if k != "calendar_sync"}})
    assert R.registry_fault(R.registry_stamp(short), short, day1) == ["the registry does not hold the settings of every producer"]


def test_e5_the_registry_names_the_files_of_every_producer(tmp_path):
    """A finding of the bot on #1364: with the calendar's settings and without its files, the day was of record and every one of its runs a technical day."""
    day1, root = dt.date(2027, 1, 4), frozen_root(tmp_path)
    whole = json.loads((root / R.REGISTRY).read_text())
    for name, files in pp.PRODUCERS.items():
        for f in files:
            (root / R.REGISTRY).write_text(json.dumps(dict(whole, parents={k: v for k, v in whole["parents"].items() if k != f})))
            reg = R.registry_stamp(root)
            assert R.klass_of(reg, root, day1) == "rehearsal" and R.registry_fault(reg, root, day1) == ["the registry does not name every file of the decision"], (name, f)
    (root / R.REGISTRY).write_text(json.dumps(whole))
    assert R.klass_of(R.registry_stamp(root), root, day1) == "of record"


def test_e5_pins_and_ci():
    pins, ci = ((ROOT / f).read_text(encoding="utf-8") for f in ("scripts/verify_deployment.py", ".github/workflows/ci.yml"))
    assert '("daily_plan", "%s", ' % dp.__version__ in pins and '("decision_receipt", "%s", ' % R.__version__ in pins and "tests/test_entry_seal.py" in ci
    assert "1.39.0 (2026-12-24): THE CUT KEEPS THE ENTRY OF EVERY NAME" in dp.__doc__ and "v1.0.3 (2026-12-24)" in R.__doc__
