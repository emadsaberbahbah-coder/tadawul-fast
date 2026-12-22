"""archive_symbol_deep 1.5.2 [NO-CLUSTER]: every table of the research scripts can be created.

The EDGAR collector's first scheduled run (21 Dec 2026) stopped at a table whose spec has no clustering column: the
helper sent an empty clustering, which BigQuery refuses. The suites replace the helper, so none of them saw it. Here
the real helper talks to a server that refuses what BigQuery refuses.
"""
from __future__ import annotations

import importlib
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import archive_symbol_deep as asd  # noqa: E402

CLUSTERABLE = {"STRING", "INTEGER", "INT64", "DATE", "TIMESTAMP", "BOOLEAN", "BOOL", "DATETIME", "NUMERIC", "BIGNUMERIC"}


class Answer:
    def __init__(self, code, body=None):
        self.status_code, self._body, self.text = code, body or {}, str(body or "")

    def json(self):
        return self._body


class Server:
    """BigQuery's tables endpoint: 404 before a table exists, 400 for a clustering or partition it does not take."""

    def __init__(self):
        self.made = {}

    def get(self, url, timeout=None):
        name = url.rsplit("/", 1)[1]
        return Answer(200, self.made[name]) if name in self.made else Answer(404)

    def post(self, url, json=None, timeout=None):
        fields = {f["name"]: f for f in json["schema"]["fields"]}
        if "clustering" in json:
            cols = json["clustering"]["fields"]
            if not cols or len(cols) > 4 or any(c not in fields or fields[c]["type"] not in CLUSTERABLE or fields[c]["mode"] == "REPEATED" for c in cols):
                return Answer(400, {"error": {"message": "invalid clustering"}})
        part = (json.get("timePartitioning") or {}).get("field")
        if part and fields.get(part, {}).get("type") not in ("DATE", "TIMESTAMP"):
            return Answer(400, {"error": {"message": "invalid partitioning"}})
        if len(fields) != len(json["schema"]["fields"]) or len(json["description"]) > 16384 or any(len(f.get("description", "")) > 1024 for f in fields.values()):
            return Answer(400, {"error": {"message": "invalid schema"}})
        self.made[json["tableReference"]["tableId"]] = json
        return Answer(200, json)


def specs():
    """Every spec of the research scripts: a SPECS mapping, a SPEC_* tuple, or the EDGAR collector's function."""
    for path in sorted((ROOT / "scripts").glob("research_*.py")):
        mod = importlib.import_module(path.stem)
        for name, v in sorted(vars(mod).items()):
            if name == "SPECS" and isinstance(v, dict):
                yield from ((f"{path.stem}:{t}", spec) for t, spec in v.items())
            elif name.startswith("SPEC_") and isinstance(v, tuple) and len(v) == 4:
                yield f"{path.stem}:{name}", v
        if callable(getattr(mod, "_spec", None)):
            yield from ((f"{path.stem}:{t}", mod._spec(t)) for t in mod.SCHEMAS)


ALL = dict(specs())


def test_the_scan_sees_the_tables():
    assert len(ALL) >= 20 and "research_catalyst_edgar:research_catalyst_runs" in ALL and "research_notices:research_notice_runs" in ALL
    assert [k for k, s in ALL.items() if not s[2]] == ["research_catalyst_edgar:research_catalyst_runs", "research_notices:research_notice_runs"]


@pytest.mark.parametrize("name", sorted(ALL))
def test_every_table_is_created_and_then_recognised(name):
    server = Server()
    assert asd.ensure_table(server, "p-1", "d", "t_1", spec=ALL[name]) is True
    assert ("clustering" in server.made["t_1"]) is bool(ALL[name][2])
    assert asd.ensure_table(server, "p-1", "d", "t_1", spec=ALL[name]) is False


def test_a_table_with_a_cluster_is_sent_as_before():
    server = Server()
    schema = [{"name": "a", "type": "STRING", "mode": "REQUIRED", "description": "x"}]
    asd.ensure_table(server, "p-1", "d", "t_2", spec=(schema, None, ["a"], "text"))
    assert server.made["t_2"] == {"tableReference": {"projectId": "p-1", "datasetId": "d", "tableId": "t_2"}, "schema": {"fields": schema},
                                  "clustering": {"fields": ["a"]}, "description": "text"}
