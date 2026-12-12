"""evidence_board 1.3.1 (12 Dec 2026): the public run log counts the board's names and does not list them.

WHY. Each build printed one "NAME <symbol> ..." line a name and one "SR-SHADOW <symbol> ..." line a Saudi shadow
name. The repository is public, so its run logs are, and the board's names are the day's picks and the engine's
INVESTABLE names - some of which the account holds. The owner's rule: a public log names no holding.

Pinned here:
  L1 log_detail: on, off, auto; auto lists the names only when the run is not on GitHub Actions
  L2 a run on GitHub Actions: two count lines, no symbol of the board anywhere in the log
  L3 a run off GitHub Actions, or with the setting on: the lines of 1.3.0, one a name
  L4 the page and the ledger are the same either way
  L5 the other lines (STATE, the page line) are unchanged, and the counts are right when there is a pick
  L6 version, header and pins

Offline fakes only (the harness of tests/test_evidence_board.py); its symbols are the suite's own invented set.
Run: pytest -q tests/test_evidence_board_v131_log_names.py
"""
from __future__ import annotations

import re

import pytest

from scripts import evidence_board as eb
from tests.test_evidence_board import LEDGER, NAMES, NOW, ROOT, SR_SHADOW, Book, Sheet, fake_query

SYMBOL = re.compile(r"\b[A-Z0-9]{1,6}\.(?:US|SR)\b")


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for name in list(__import__("os").environ):
        if name.startswith("TFB_EVIDENCE") or name.startswith("TFB_BQ_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TFB_BQ_PROJECT", "proj-1")
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)


def build(capsys, plan=True):
    tabs = {"_Daily_Plan": Sheet(LEDGER)} if plan else {}
    book, sqls = Book(tabs), []
    assert eb.run_once(False, book=book, session=sqls, now=NOW, query=fake_query) == 0
    return book, capsys.readouterr().out


# ----------------------------------------------------------------------------- L1
@pytest.mark.parametrize("setting, actions, want", [
    (None, None, True), (None, "true", False), (None, "TRUE", False), (None, " true ", False), (None, "false", True),
    ("auto", "true", False), ("auto", None, True), ("", "true", False), ("something", "true", False),
    ("on", "true", True), ("1", "true", True), ("true", "true", True), ("YES", "true", True), (" On ", "true", True),
    ("off", None, False), ("0", None, False), ("false", None, False), ("No", None, False),
])
def test_l1_log_detail(setting, actions, want, monkeypatch):
    if setting is not None:
        monkeypatch.setenv("TFB_EVIDENCE_LOG_DETAIL", setting)
    if actions is not None:
        monkeypatch.setenv("GITHUB_ACTIONS", actions)
    assert eb.log_detail() is want


# ----------------------------------------------------------------------------- L2
def test_l2_a_public_run_names_no_stock(monkeypatch, capsys):
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    book, out = build(capsys)
    lines = [ln for ln in out.splitlines() if ln.startswith("[evidence")]
    assert not SYMBOL.search(out), SYMBOL.findall(out)                           # no symbol anywhere in the log
    assert not any(" NAME " in ln for ln in lines)
    names = [ln for ln in lines if "] NAMES " in ln]
    shadow = [ln for ln in lines if "] SR-SHADOW " in ln]
    picks = sum(1 for d in eb.collect([], "proj-1", "tfb_archive", "US", eb.plan_picks(LEDGER, NOW.astimezone(eb.RIYADH).date()),
                                      {"enter": 72, "leave": 67, "min_weeks": 4}, query=fake_query)["names"] if d.get("pick"))
    assert len(names) == 1 and len(shadow) == 1
    assert re.fullmatch(r"\[evidence %s\] NAMES \d+ on the board: \d+ of today's plan, \d+ by shadow score" % re.escape(eb.__version__), names[0])
    n, p, s = [int(x) for x in re.findall(r"\d+", names[0].split("] ", 1)[1])]
    assert n == p + s and p == picks and n >= 1 and n <= len(NAMES) + picks
    assert shadow[0] == "[evidence %s] SR-SHADOW %d name(s)" % (eb.__version__, len(SR_SHADOW))


def test_l2_the_setting_off_is_the_same_anywhere(monkeypatch, capsys):
    monkeypatch.setenv("TFB_EVIDENCE_LOG_DETAIL", "off")
    _, out = build(capsys)
    assert not SYMBOL.search(out) and out.count("] NAMES ") == 1 and out.count("] SR-SHADOW ") == 1


# ----------------------------------------------------------------------------- L3
def test_l3_a_run_by_hand_lists_the_names_as_before(capsys):
    _, out = build(capsys)
    lines = [ln for ln in out.splitlines() if ln.startswith("[evidence")]
    name_lines = [ln for ln in lines if "] NAME " in ln]
    shadow_lines = [ln for ln in lines if "] SR-SHADOW " in ln]
    assert name_lines and all(SYMBOL.search(ln) for ln in name_lines)
    assert len(shadow_lines) == len(SR_SHADOW) and all(SYMBOL.search(ln) for ln in shadow_lines)
    assert not any("] NAMES " in ln for ln in lines) and not any(ln.endswith("name(s)") and "SR-SHADOW" in ln for ln in lines)
    assert re.search(r"NAME \S+ +(PICK|    ) engine \S+ shadow \S+ chance-up \S+ range \S+-\S+ \| ", name_lines[0])


def test_l3_the_setting_on_lists_them_on_github_actions(monkeypatch, capsys):
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    monkeypatch.setenv("TFB_EVIDENCE_LOG_DETAIL", "on")
    _, out = build(capsys)
    assert "] NAME " in out and SYMBOL.search(out) and "] NAMES " not in out


# ----------------------------------------------------------------------------- L4
def test_l4_the_page_and_the_ledger_are_the_same_either_way(monkeypatch, capsys):
    by_hand, _ = build(capsys)
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    public, _ = build(capsys)
    assert public.tabs["Evidence_Board"].values == by_hand.tabs["Evidence_Board"].values
    assert public.tabs["_Evidence_Log"].values == by_hand.tabs["_Evidence_Log"].values
    assert any(SYMBOL.search(str(c)) for r in public.tabs["Evidence_Board"].values for c in r)   # the page still names them


# ----------------------------------------------------------------------------- L5
def test_l5_the_other_lines_are_unchanged(monkeypatch, capsys):
    _, by_hand = build(capsys)
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    _, public = build(capsys)

    def rest(out):
        return [ln for ln in out.splitlines() if "] NAME" not in ln and "] SR-SHADOW" not in ln]
    assert rest(public) == rest(by_hand)
    assert any("] STATE " in ln for ln in rest(public)) and any("wrote the Evidence_Board page" in ln for ln in rest(public))


def test_l5_the_counts_without_a_plan(monkeypatch, capsys):
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    _, out = build(capsys, plan=False)
    line = [ln for ln in out.splitlines() if "] NAMES " in ln][0]
    n, p, s = [int(x) for x in re.findall(r"\d+", line.split("] ", 1)[1])]
    assert n == p + s and not SYMBOL.search(out)


# ----------------------------------------------------------------------------- L6
def test_l6_version_header_and_pins():
    doc = eb.__doc__ or ""
    assert eb.__version__ == "1.3.1" and "v1.3.1 (2026-12-12)" in doc
    assert "1.3.1: THE PUBLIC RUN LOG COUNTS THE BOARD'S NAMES AND DOES NOT LIST THEM" in doc
    assert "1.3.0: A NEWER SESSION IN THE ARCHIVE REBUILDS THE BOARD INSIDE ITS GAP" in doc   # the history stays
    assert '("evidence_board", "1.3.1", "evidence board")' in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    src = (ROOT / "scripts/evidence_board.py").read_text(encoding="utf-8")
    assert src.count('_out("NAME %-9s') == 1 and src.count('_out("SR-SHADOW %-8s') == 1
    assert "TFB_EVIDENCE_LOG_DETAIL" in src
