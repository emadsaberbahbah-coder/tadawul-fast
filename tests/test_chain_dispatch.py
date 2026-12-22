"""scripts/chain_dispatch.py v1.0.0 [BOT-CHAIN] and the chain jobs of the four upstream workflows.

WHY (8 Dec 2026): Collector Catch-up started the archive at 04:32 UTC (run 47987359946, success) because its
23:05 UTC cron had not been delivered, and nothing chained after it: GitHub raises no workflow_run event for a
run started with the workflow token. The Decision Ledger, Adaptive Book, Selection Audit and Snapshots of the
day did not run. The run ids are the real 8 Dec ones; the script reads and logs workflow file names only.
  K1 the table mirrors every workflow_run trigger on the four upstreams, in both directions
  K2 each chained step can be dispatched, and the inputs sent exist in its form and make it write
  K3 the chain job runs only after a successful full write run started by the workflow token
  K4 main: on dispatches every step once (decision ledger -> adaptive book carries one step further)
  K5 main: a person's or a cron's run, observe and off start nothing; one failed dispatch makes it red
  K6 selftest, version and the deployment pin
"""
from __future__ import annotations

import importlib.util
import pathlib

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]
WF = ROOT / ".github" / "workflows"


def _load():
    spec = importlib.util.spec_from_file_location("chain_dispatch", ROOT / "scripts" / "chain_dispatch.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


cd = _load()


def _wf(name: str):
    return yaml.safe_load((WF / name).read_text(encoding="utf-8"))


def _on(d):
    return d.get(True) or d.get("on") or {}


def _names():
    out = {}
    for p in WF.glob("*.yml"):
        d = yaml.safe_load(p.read_text(encoding="utf-8"))
        out[d.get("name")] = p.name
    return out


def test_k1_table_mirrors_workflow_run_triggers():
    names = _names()
    ups = {names[_wf(u)["name"]]: _wf(u)["name"] for u in cd.CHAIN}
    expected = {}
    for p in WF.glob("*.yml"):
        on = _on(yaml.safe_load(p.read_text(encoding="utf-8")))
        if isinstance(on, dict) and "workflow_run" in on:
            for wname in on["workflow_run"].get("workflows") or []:
                if wname in ups.values():
                    expected.setdefault(names[wname], set()).add(p.name)
    got = {u: {f for f, _ in steps} for u, steps in cd.CHAIN.items()}
    for u, left in cd.NOT_CHAINED.items():                                  # 1.1.0: left out on purpose, with a reason
        assert left and all(r for r in left.values()) and not set(left) & got[u]
        got[u] |= set(left)
    assert got == expected


def test_k2_steps_dispatchable_and_write():
    for up, steps in cd.CHAIN.items():
        for f, inp in steps:
            on = _on(_wf(f))
            assert "workflow_dispatch" in on, f
            form = (on.get("workflow_dispatch") or {}).get("inputs") or {}
            for k, v in inp.items():
                assert k in form and v == {"run_id": "{run_id}", "run_attempt": "{run_attempt}"}.get(k, "true"), (f, k)
            if "dry_run" in form:
                assert form["dry_run"].get("default") is False and "dry_run" not in inp, f
            if "write" in form:
                assert inp.get("write") == "true", f


def test_k3_chain_job_condition():
    jobs = {"bq_archive.yml": "archive", "bq_symbol_deep.yml": "deep", "bq_markets.yml": "markets",
            "decision_ledger.yml": "ledger"}
    assert set(jobs) | {"daily_sync.yml"} == set(cd.CHAIN)
    # 1.1.0: the sync's chain job - after the sync job ran (success or failure) and the final job, always()
    ch = _wf("daily_sync.yml")["jobs"]["chain"]
    assert ch["needs"] == ["sync-dashboard", "verify-final-decision-publication"]
    cond = " ".join(str(ch["if"]).split())
    for part in ("always()", "github.event_name == 'workflow_dispatch'",
                 "github.triggering_actor == 'github-actions[bot]'",
                 """contains(fromJSON('["success", "failure"]'), needs.sync-dashboard.result)"""):
        assert part in cond, part
    assert ch["permissions"] == {"contents": "read", "actions": "write"}
    assert ch["steps"][-1]["run"] == "python scripts/chain_dispatch.py --upstream daily_sync.yml"
    assert _wf("daily_sync.yml")["permissions"] == {"contents": "read", "actions": "read"}
    for f, job in jobs.items():
        d = _wf(f)
        ch = d["jobs"]["chain"]
        assert ch["needs"] == [job]
        cond = " ".join(str(ch["if"]).split())
        assert f"needs.{job}.result == 'success'" in cond
        assert "github.event_name == 'workflow_dispatch'" in cond
        assert "github.triggering_actor == 'github-actions[bot]'" in cond
        assert ch["permissions"] == {"contents": "read", "actions": "write"}
        step = ch["steps"][-1]
        assert step["run"] == f"python scripts/chain_dispatch.py --upstream {f}"
        assert step["env"]["TFB_CHAIN_DISPATCH"] == "${{ vars.TFB_CHAIN_DISPATCH || 'on' }}"
        assert step["env"]["GITHUB_TOKEN"] == "${{ github.token }}"
        # the main job keeps the workflow's read-only token
        assert d["permissions"].get("actions") in (None, "read")
    assert "inputs.write && inputs.tabs == '' && inputs.staging_dataset == ''" in \
        " ".join(str(_wf("bq_archive.yml")["jobs"]["chain"]["if"]).split())
    assert "inputs.write && inputs.only == 'all' && inputs.extra == ''" in \
        " ".join(str(_wf("bq_symbol_deep.yml")["jobs"]["chain"]["if"]).split())
    assert "inputs.write && inputs.symbols == ''" in " ".join(str(_wf("bq_markets.yml")["jobs"]["chain"]["if"]).split())
    assert "!inputs.dry_run" in " ".join(str(_wf("decision_ledger.yml")["jobs"]["chain"]["if"]).split())


class Api:
    def __init__(self, fail=()):
        self.calls, self.fail = [], set(fail)

    def __call__(self, method, path, token, body=None):
        self.calls.append((method, path, body))
        f = path.split("/workflows/")[1].split("/")[0]
        if f in self.fail:
            return 422, {"message": "no"}
        return 204, None


def _env(monkeypatch, mode="on", actor="github-actions[bot]", event="workflow_dispatch"):
    monkeypatch.setenv("TFB_CHAIN_DISPATCH", mode)
    monkeypatch.setenv("GITHUB_TRIGGERING_ACTOR", actor)
    monkeypatch.setenv("GITHUB_EVENT_NAME", event)
    monkeypatch.setenv("GITHUB_REPOSITORY", "owner/repo")
    monkeypatch.setenv("GITHUB_TOKEN", "t")
    monkeypatch.delenv("TFB_CHAIN_DISPATCH_REF", raising=False)


def test_k4_on_dispatches_each_step_once(monkeypatch, capsys):
    _env(monkeypatch)
    api = Api()
    assert cd.main(["--upstream", "bq_archive.yml"], api=api) == 0
    assert [c[1] for c in api.calls] == [f"/repos/owner/repo/actions/workflows/{f}/dispatches"
                                         for f in ("decision_ledger.yml", "selection_audit.yml", "bq_snapshots.yml", "selection_arms_record.yml")]
    assert api.calls[0][2] == {"ref": "main"}
    assert api.calls[2][2] == {"ref": "main", "inputs": {"write": "true"}}
    api2 = Api()
    assert cd.main(["--upstream", "decision_ledger.yml"], api=api2) == 0
    assert [c[1].split("/workflows/")[1] for c in api2.calls] == ["adaptive_book.yml/dispatches"]
    api3 = Api()
    assert cd.main(["--upstream", "bq_symbol_deep.yml"], api=api3) == 0
    assert len(api3.calls) == 8
    out = capsys.readouterr().out
    assert "4 of 4 step(s) started" in out and "8 of 8 step(s) started" in out


def test_k5_no_dispatch_outside_bot_runs_and_failure_is_red(monkeypatch, capsys):
    for actor, event in (("someone", "workflow_dispatch"), ("github-actions[bot]", "schedule"),
                         ("someone", "schedule")):
        _env(monkeypatch, actor=actor, event=event)
        api = Api()
        assert cd.main(["--upstream", "bq_archive.yml"], api=api) == 0 and api.calls == []
    _env(monkeypatch, mode="observe")
    api = Api()
    assert cd.main(["--upstream", "bq_markets.yml"], api=api) == 0 and api.calls == []
    assert "observe: bq_markets.yml would start 7 step(s)" in capsys.readouterr().out
    _env(monkeypatch, mode="off")
    assert cd.main(["--upstream", "bq_markets.yml"], api=Api()) == 0
    _env(monkeypatch, mode="bogus")
    assert cd.mode() == "off"
    _env(monkeypatch)
    assert cd.main(["--upstream", "unknown.yml"], api=Api()) == 1
    api = Api(fail={"selection_audit.yml"})
    assert cd.main(["--upstream", "bq_archive.yml"], api=api) == 1
    assert len(api.calls) == 4          # the failure does not stop the others
    assert "not started: selection_audit.yml" in capsys.readouterr().out

    def boom(*a, **k):
        raise OSError("down")
    assert cd.main(["--upstream", "decision_ledger.yml"], api=boom) == 1
    monkeypatch.delenv("GITHUB_TOKEN")
    assert cd.main(["--upstream", "bq_archive.yml"], api=Api()) == 1


def test_k6_selftest_version_pin():
    assert cd.selftest() == 0
    assert cd.__version__ == cd.SCRIPT_VERSION == "1.3.0"
    assert "v1.0.0 (2026-12-08) [BOT-CHAIN]" in (cd.__doc__ or "") and "v1.1.0 (2026-12-08) [SYNC-CHAIN]" in cd.__doc__
    assert "v1.1.1 (2026-12-18) [SEL-Q4-NOT-CHAINED]" in cd.__doc__ and "v1.2.0 (2026-12-18) [SEL-Q4-CHAIN]" in cd.__doc__
    assert "v1.2.1 (2026-12-19) [V6-BIND-NOT-CHAINED]" in cd.__doc__
    assert "v1.3.0 (2026-12-22) [SELECTION-ARMS-CHAIN]" in cd.__doc__
    assert '("chain_dispatch", "1.3.0", "chain dispatch")' in (ROOT / "scripts" / "verify_deployment.py").read_text(
        encoding="utf-8")
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_chain_dispatch.py" in ci


def test_k7_the_sync_chain_and_its_run_id(monkeypatch, capsys):
    """1.1.0 [SYNC-CHAIN]: a sync the watchdog started starts the plan and the three audits, the outcome audit with
    this run's id; the archive and Release After Sync are left to their own slots. 1.2.0 [SEL-Q4-CHAIN]: and the
    trial sealer, as a writing run with this run's id and attempt (it waits for this exact run to complete)."""
    _env(monkeypatch)
    monkeypatch.setenv("GITHUB_RUN_ID", "48000000001")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "2")
    api = Api()
    assert cd.main(["--upstream", "daily_sync.yml"], api=api) == 0
    assert [(c[1].split("/workflows/")[1].split("/")[0], c[2]) for c in api.calls] == [
        ("daily_plan.yml", {"ref": "main", "inputs": {"post_sync": "true"}}),
        ("decision_surface_freshness.yml", {"ref": "main"}),
        ("full_refresh_coverage.yml", {"ref": "main"}),
        ("sync_outcome_audit.yml", {"ref": "main", "inputs": {"run_id": "48000000001"}}),
        ("sel_q4_seal.yml", {"ref": "main", "inputs": {"write": "true", "run_id": "48000000001", "run_attempt": "2"}})]
    assert cd.plan("daily_sync.yml", "7", "1")[-2:] == [("sync_outcome_audit.yml", {"run_id": "7"}),
                                                        ("sel_q4_seal.yml", {"write": "true", "run_id": "7",
                                                                             "run_attempt": "1"})]
    assert set(cd.NOT_CHAINED["daily_sync.yml"]) == {"bq_archive.yml", "release_after_sync.yml",
                                                     "v6_bind_publication.yml"}
    # no attempt: nothing is started (the sealer would wait for an attempt it cannot name)
    monkeypatch.delenv("GITHUB_RUN_ATTEMPT")
    api = Api()
    assert cd.main(["--upstream", "daily_sync.yml"], api=api) == 1 and api.calls == []
    assert "needs this run's id and attempt" in capsys.readouterr().out
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "2")
    # no run id: nothing is started (an audit of an unknown run would read the wrong one)
    monkeypatch.delenv("GITHUB_RUN_ID")
    api = Api()
    assert cd.main(["--upstream", "daily_sync.yml"], api=api) == 1 and api.calls == []
    assert "needs this run's id" in capsys.readouterr().out


def test_k8_a_chained_daily_plan_waits_for_the_render():
    """Codex P2 on #1214: a Daily Plan dispatched after a sync waits as a workflow_run does (--wait-min 45)."""
    d = _wf("daily_plan.yml")
    form = _on(d)["workflow_dispatch"]["inputs"]
    assert form["post_sync"]["default"] is False and form["post_sync"]["type"] == "boolean"
    run = [s for s in d["jobs"]["daily_plan"]["steps"] if "daily_plan.py" in str(s.get("run", ""))][0]["run"]
    assert ('if [[ "${{ github.event_name }}" == "workflow_run" || "${{ github.event.inputs.post_sync }}" == "true" ]]'
            in run) and "--wait-min 45" in run
