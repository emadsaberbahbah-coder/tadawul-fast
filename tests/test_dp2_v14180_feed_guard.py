"""27_Decision_Pages_v2 v1.4.18 [FEED-GUARD]: run the native harness (the REAL files 27 and 31 in one vm, their formulas
and rules evaluated; the v1.4.17 base rebuilt from tests/js/dp2_edits_v14180.json, SHA-256 pinned) so the whole-suite CI
job collects it. Mirrors tests/test_dp2_v14170_inception_twr.py."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "tests" / "test_dp2_v14180_feed_guard.js"


def node_binary():
    for candidate in (os.environ.get("TFB_TEST_NODE", ""), shutil.which("node") or "", "/opt/node22/bin/node"):
        if candidate and os.path.exists(candidate):
            return candidate
    return None


def test_dp2_v14180_feed_guard_native_harness():
    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    result = subprocess.run([node, str(HARNESS)], cwd=ROOT, capture_output=True, text=True, timeout=600)
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.rstrip().endswith("PASS 24/24"), result.stdout[-2000:]


def test_the_plan_reads_a_page_that_no_longer_stands_as_a_page_without_an_order():
    """The Today Action Plan reads both v2 pages back. After the decisions table has changed the pages show no decision:
    they stay a mirror of the plan (no size of their own), and this page's own rule, which stays on show as analysis,
    is not taken for a second opinion that asks for a sale."""
    from scripts import today_action_plan as tap

    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    result = subprocess.run([node, str(HARNESS)], cwd=ROOT, capture_output=True, text=True, timeout=300,
                            env={**os.environ, "DP2_PAGES": "1"})
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-2000:]
    pages = json.loads(result.stdout)
    top, gone = tap.read_top10_v2(pages["standing"]["t10"]), tap.read_top10_v2(pages["ended"]["t10"])
    assert top["read"] and top["mirror"] and gone["read"] and gone["mirror"]
    assert (top["seats"][pages["buy"]]["ticket"], top["seats"][pages["buy"]]["shares"]) == (63131.0, 6313.0)
    assert list(gone["seats"]) == list(top["seats"]) and set(pages["seats"]) <= set(gone["seats"])
    assert all(s["ticket"] == 0.0 and s["shares"] == 0.0 for s in gone["seats"].values())
    ours, held = tap.read_pf_v2(pages["standing"]["pd"]), tap.read_pf_v2(pages["ended"]["pd"])
    assert ours["built"] == held["built"] == "2026-11-02 09:24"
    for rows in (ours["rows"], held["rows"]):
        assert all(rows[s]["final"] for s in pages["hold"])
    dropped = pages["hold"][1]
    assert held["rows"][dropped]["verb"] == "SELL"          # its own rule reads a stop hit, and stays readable as analysis
    assert "DECISION UNAVAILABLE" in " ".join(c for r in pages["ended"]["pd"] for c in r)
    holdings = [{"symbol": s, "action": "HOLD", "stop": 14.0, "broker_stop": None} for s in pages["hold"]]
    assert tap.align_holdings(holdings, {"read": False}, held, 1.0) == []


@pytest.mark.parametrize("files", [("31_Final_Decision_Column.gs", "27_Decision_Pages_v2.gs"), ("27_Decision_Pages_v2.gs",)], ids=["with file 31", "without file 31"])
def test_a_decision_goes_from_one_spelling_to_another_only_where_core_symbols_security_says_the_same(files):
    """dp2SecKey_ gives a decision to a row that spells the security another way. File 31's fdcSecurity_ only tells possible doubles
    (it may be too wide); here every pair of spellings that is taken for one security must be one by security_key() too."""
    from core.symbols.normalize import EXCHANGE_SUFFIXES
    from core.symbols.security import security_key

    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    same = [("ZQA", "ZQA.US"), ("zqa", "ZQA.US"), ("ZQA/B", "ZQA-B.US"), ("ZQA/B.US", "ZQA-B.US"), ("ZQA.B", "ZQA-B"), ("ZQA.B.US", "ZQA/B")]
    if len(files) == 1:
        same = same[:4]                      # a class after a dot may be an exchange: file 31 has the list
    other = [("ZQA/WS", "ZQA-WS.US"), ("ZQA/AA.US", "ZQA-AA.US"), ("ZQAB.US", "ZQA-B.US"), ("ZQA.L", "ZQA-L.US"), ("ZQA", "ZQA-B")]
    tickers = ["ZQA", "ZQAB", "Q", "QQ1", "ZQABC", "ZQABCD", "NG", "PL", "LINK", "BTC", "GC", "EUR", "DJI", "2222", "0440", "US", "NYSE"]
    classes = ["", *(sign + c for sign in "-./ " for c in ("A", "B", "C", "F", "K", "L", "N", "P", "V", "X", "AA", "WS", "WT", "RT", "UN", "PR", "PRC", "USD", "US", "EUR", "BTC"))]
    venues = ["", ".US", ".PRC", ".INDX", ".CC", ".IS", ".LS", ".X", ".PK", ".STOCK", ".ETF", "=F", *sorted(EXCHANGE_SUFFIXES)]
    words = sorted({w for pair in same + other for w in pair} | {b + t + c + v for b in ("", "NYSE:", "LSE:", "COMM:", "^") for t in tickers for c in classes for v in venues})
    code = ("const vm=require('vm'),fs=require('fs');const c={Logger:{log(){}}};vm.createContext(c);"
            "for(const f of %s)vm.runInContext(fs.readFileSync('apps_script/'+f,'utf8'),c);"
            "console.log(JSON.stringify(%s.map(w=>c.dp2SecKey_(w))));" % (json.dumps(files), json.dumps(words)))
    done = subprocess.run([node, "-"], input=code, cwd=ROOT, capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stderr
    said = dict(zip(words, json.loads(done.stdout)))
    assert all(said[a] and said[a] == said[b] for a, b in same), {w: said[w] for pair in same for w in pair}
    assert all(said[a] != said[b] for a, b in other), {w: said[w] for pair in other for w in pair}
    groups: dict = {}
    for w in words:
        if said[w]:
            groups.setdefault(said[w], []).append(w)
    crossed = {k: v for k, v in groups.items() if len(v) > 1}
    wrong = {k: {w: security_key(w) for w in v} for k, v in crossed.items() if len({security_key(w) for w in v}) > 1}
    assert not wrong, dict(list(wrong.items())[:12])
    assert len(words) > 50_000 and len(crossed) > 60 and sum(map(len, crossed.values())) > 150, (len(words), len(crossed), sum(map(len, crossed.values())))
