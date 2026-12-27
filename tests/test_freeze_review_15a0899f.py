"""ChatGPT's review suite of 15a0899f (26 Dec 2026, 10 of its 12 cases failed there). Its own word: "When replacing the basis interface, adapt its positive
controls to provide the genuine proved export. Preserve the interrupted-store cases." So the basis is what the store itself proves of the session
(freeze_registry.receipt_of on the rows of the query), the day is the one that the registry designates, and the prerequisites have the runs
that the store names for them. Since the review of d3cfbc1d a proof carries the calendar's readings of its run, so the receipt is recorded as the step records it (Z.record). The cases, their inputs and what they expect are the reviewer's."""
import json
import shutil

import pytest

from tests.test_chain_o1 import REG_OF_THE_DAY, DAY, SEAL, S, Z, _as_a_workflow, _calendar_day, _env, the_day  # noqa: F401
from tests.test_freeze_registry import ARMS, F, NOW, PASSED, R, REG, ROOT, rec, was


def basis_of(rows, day=DAY.isoformat()):
    """The genuine proved export of a session: the query's row, as the tool reads it."""
    return F.receipt_of(Z.asked(rows, day)[0])


@pytest.mark.parametrize("cut", [2, 4, None])
def test_store(monkeypatch, tmp_path, cut):
    doc, _ = the_day(monkeypatch, tmp_path, {})
    store = S.T.Store(SEAL, (cut, "after"))
    if cut:
        with pytest.raises(ConnectionError):
            Z.record(store, doc, "1")
    else:
        Z.record(store, doc, "1")
    rows = S.stored(store)
    proved = R.decision_of(rows, DAY.isoformat(), True)
    assert bool(proved) == (cut is None)
    r = next(x for x in rows if x["row_kind"] == "body")
    assert json.loads(r["body"])["session"] == DAY.isoformat()
    basis, _why = basis_of(rows)
    new, why = F.freeze(REG_OF_THE_DAY, [basis] if basis else [], ROOT, NOW, PASSED, ARMS, was)
    assert bool(new) == bool(proved), why


def test_producer(monkeypatch, tmp_path):
    doc, _ = the_day(monkeypatch, tmp_path, {})
    doc["evidence"]["publication"]["cut"]["files"].pop("scripts/daily_plan.py")
    store = S.T.Store(SEAL)
    assert Z.record(store, json.loads(R.canonical(doc)), "1") == "sealed"
    basis, why = basis_of(S.stored(store))
    assert why == "" and F.freeze(REG_OF_THE_DAY, [basis], ROOT, NOW, PASSED, ARMS, was)[0] is None


@pytest.mark.parametrize("case", ["ok", "holiday", "future", "id", "blank", "private", "symbol", "parent"])
def test_boundary(tmp_path, case):
    day = {"holiday": "2026-12-25", "future": "2027-01-04"}.get(case, "2026-12-28")
    r = rec(day, commit="c" * 40)
    if case == "id":
        r["parts"]["primary"]["receipt_id"] = R.receipt_id("2026-12-24", r["parts"]["primary"]["sha256"])
    root, evidence = ROOT, PASSED
    if case == "blank":
        evidence = ("", *PASSED)
    if case == "private":
        evidence = ("private@example.invalid", PASSED[1])
    if case == "symbol":
        r["settings"]["daily_plan"]["TFB_PLAN_GROUP_MAP"] = "qqa.us=1"
    if case == "parent":
        root = tmp_path
        for f in {*REG["parents"], *(str(x.relative_to(ROOT)) for x in (ROOT / ".github/workflows").glob("*.yml"))}:
            (root / f).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / f, root / f)
        with (root / "scripts/paper_ledger.py").open("a") as out:
            out.write("\n# changed after the rehearsal\n")
    new, why = F.freeze(REG, [r], root, NOW, evidence, ARMS, was)
    assert bool(new) == (case == "ok"), why
