import datetime as dt
import json

import pytest

from tests import test_freeze_registry as Z
from tests import test_selection_arms_record as A
from tests.test_freeze_registry import tree  # noqa: F401
from tests.test_selection_arms_record import lake  # noqa: F401


@pytest.mark.parametrize("case", ["whole", "split", "skew", "empty_job"])
def test_week(lake, monkeypatch, capsys, case):  # noqa: F811
    lake.week.update(status="provisional", origin="replay", entry="2026-12-28",
                     captures=A.page("2026-12-27T02:21:52.547923Z", "2026-12-27T02:35:10.000000Z"))
    lake.reading("sa-20261226T131700Z-0a1b2c3d", "2026-12-26T13:20:00Z",
                 A.x.LIMITED, "2026-12-24", {"counts": {"listed": 3240, "read": 60},
                 "reason": "limited to 60 names"}, mode="weekly")

    def run(n):
        monkeypatch.setenv("GITHUB_RUN_ID", str(51300000000 + n) if case == "split" else "51300000002")
        lake.now = A.CHRISTMAS + A.hours(n)
        A.x.rehearse(A.shelf(True), A.REG, A.PROTO, lambda: lake.now)

    if case != "whole":
        if case == "skew":
            lake.ended = A.CHRISTMAS + A.hours(1) - dt.timedelta(minutes=6)
            with pytest.raises(A.x.Stop, match="times_out_of_order"):
                run(1)
            lake.ended = None
        else:
            run(1)
            if case == "empty_job":
                lake.tables[A.x.REHEARSAL[1]][0]["job_id"] = ""
        lake.tables[A.x.LIMITED[0]].clear()
    lake.reading(price_date="2026-12-24", finished="2026-12-26T11:00:00Z")
    run(2)
    assert ("REHEARSAL PASSED with both readings" in capsys.readouterr().out) == (case == "whole")
    A.fixed(lake)
    lake.week.update(status="final")
    monkeypatch.setenv("GITHUB_RUN_ID", "51300000009")
    assert A.x.reconcile(A.shelf(True), A.REG, A.PROTO, lambda: dt.datetime(2026, 12, 29, 9, tzinfo=A.UTC)) == {"2026-12-24": "kept (the same)"}
    held, why = Z.F.arms_of(Z.arms_asked(lake.tables))
    registry, errors = Z.go([Z.TWO[1]], passed=("run:51300000002", "run:51300000009"), held=held)
    assert bool(registry) == (case == "whole"), (held, why, errors)


@pytest.mark.parametrize("case", ["whole", "lost", "old-first", "old-last", "future"])
def test_export(tree, tmp_path, case):  # noqa: F811
    data = json.loads(Z.basis_of(tree, Z.TWO[1]))
    fresh = Z.arms_tables()
    if case == "future":
        fresh[Z.F.ARMS[2]][0]["made_at"] = "2027-01-05T16:00:00Z"
    elif case != "whole":
        verdicts = fresh[Z.F.ARMS[2]]
        verdicts.append(dict(verdicts[0], run="sa-4", run_id="51300000005",
                             made_at="2026-12-30T11:00:00Z", verdict="lost", reason="other_names"))
    old = data["arms"][0]
    data["arms"] = [Z.arms_asked(fresh)]
    if case.startswith("old-"):
        data["arms"].insert(int(case == "old-last"), old)
    path = tmp_path / "export.json"
    path.write_text(json.dumps(data))
    rc = Z.F.main(["--basis", str(path), *Z.ASKED], root=tree, now=Z.NOW)
    assert (rc == 0) == (case == "whole")


DAYS = ("2026-12-28", "2026-12-29", "2026-12-30")


@pytest.mark.parametrize("case", [
    "whole", "omit_query", "drop_last", "drop_middle", "changed",
    "no_settings", "other_commit", "other_code",
])
def test_basis(case):
    docs = [Z.body_of(Z.rec(d)) for d in DAYS]
    if case == "other_commit":
        docs[1]["code"]["commit"] = "f" * 40
    if case == "other_code":
        docs[1]["code"]["files"][Z.R.FILES[0]] = "0" * 64
    if case == "no_settings":
        docs[1]["evidence"]["producers"]["exit_plan"]["settings"] = {}
    if case in ("changed", "omit_query", "drop_last", "drop_middle"):
        docs[2 if case == "drop_last" else 1]["settings_now"]["TFB_PLAN_PICKS"] = "4"
    rows = [r for doc in docs for r in Z.store_of(doc).data]
    query = Z.asked(rows, *(DAYS[::2] if case == "omit_query" else DAYS))
    if case in ("drop_last", "drop_middle"):
        del query[2 if case == "drop_last" else 1]
    read = [Z.F.receipt_of(row) for row in query]
    new = None
    if all(not why for _, why in read):
        new, _ = Z.go([r for r, _ in read])
    assert bool(new) == (case == "whole")
