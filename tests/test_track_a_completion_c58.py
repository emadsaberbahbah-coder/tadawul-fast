"""Synthetic readbacks for Track A c58b3c03. Run beside its existing archive tests."""
import datetime as dt
import sys
from pathlib import Path
import pytest
sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_track_a_archive_review import archive, asd, ta, cs  # noqa: E402,F401


def test_bigquery_epoch_strings_and_new_workflow_id(archive, monkeypatch, tmp_path):
    state, _, invoke = archive
    monkeypatch.setenv('GITHUB_RUN_ID','56101035156')
    monkeypatch.setenv('GITHUB_SHA','a'*40)
    query = cs.query_all

    def epoch(*args, **kw):
        rows = query(*args, **kw)
        for row in rows:
            for field in ['checked_at','reserved_at','run_at']:
                if row.get(field):
                    value = dt.datetime.fromisoformat(row[field].replace('Z','+00:00')).timestamp()
                    row[field] = format(value, ".9E").replace("E+0","E")
        return rows

    monkeypatch.setattr(cs, 'query_all', epoch)
    assert invoke("run") == 0
    (tmp_path / "run").unlink()
    monkeypatch.setenv('GITHUB_RUN_ID', '56101111111')
    monkeypatch.setenv('GITHUB_SHA', 'b'*40)
    assert invoke("run") == 0 and state['measurements'] == 1
    assert not (tmp_path / "run").exists()


def test_completion_for_different_accepted_report_is_not_success(archive, monkeypatch, tmp_path):
    state, _, invoke = archive
    load = asd.load

    def wrong_report(session, project, dataset, location, table, day, rows, *a, **kw):
        if table == ta.TABLE_RESERVATIONS and rows[0]["kind"] == "complete":
            rows = [dict(rows[0], check_report_sha256="0" * 64)]
        return load(session, project, dataset, location, table, day, rows, *a, **kw)

    monkeypatch.setattr(asd, "load", wrong_report)
    initial, retry = invoke("run"), invoke("run")
    assert initial != 0 and retry != 0
    assert state["measurements"] == 1 and not (tmp_path / "run").exists()
