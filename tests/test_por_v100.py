"""28_Plan_Of_Record v1.0.0 (one locked plan per market session, tracked to execution): run the native
harness (the REAL Apps Script source in a vm with a recording GAS shim and the live 2 Nov board in
tests/fixtures/por_board_2026-11-02.json) so the whole-suite CI job collects it. Mirrors
tests/test_dp2_v1231_engine_tickets.py."""
from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "tests" / "test_por_v100.js"


def node_binary():
    for candidate in (os.environ.get("TFB_TEST_NODE", ""), shutil.which("node") or "",
                      "/opt/node22/bin/node"):
        if candidate and os.path.exists(candidate):
            return candidate
    return None


def test_por_v100_native_harness():
    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    result = subprocess.run([node, str(HARNESS)], cwd=ROOT, capture_output=True, text=True, timeout=600)
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.rstrip().endswith("PASS 111/111"), result.stdout[-2000:]


def test_por_v100_source_is_ascii_es5():
    src = (ROOT / "apps_script" / "28_Plan_Of_Record.gs").read_text(encoding="utf-8")
    assert all(ord(ch) < 127 for ch in src.replace("\r", "")), "28_Plan_Of_Record.gs must be ASCII"
    for token in ("=>", "`", ".startsWith(", ".includes(", "Object.assign", ".padStart("):
        assert token not in src, token
    assert "var POR_VERSION = '1.0.3';" in src   # v1.0.3 [FEED-GUARD] (v1.0.2: the engine's lock named, today's orders in row 3)


def test_one_share_under_every_spelling_is_one_stock_as_in_core_symbols_security():
    """v1.0.3 / 31_Final_Decision_Column 1.7.0 [FEED-GUARD]: the two files see a stock that stands twice under the spellings that
    core.symbols.security.security_key() reads as one security, and never take QQAB for QQA-B."""
    import itertools
    import json
    from core.symbols.security import security_key
    node = node_binary()
    if node is None:
        pytest.skip("node is not installed")
    from core.symbols.normalize import EXCHANGE_SUFFIXES
    taken = ["QQA", "QQA.US", "qqa.us", "QQA-B", "QQA.B", "QQA/B", "QQA-B.US", "QQA.B.US", "QQA/B.US", "QQAB", "QQAB.US", "QQA-WS", "QQA.WS.US",
             "QQA.L", "QQA-L", "QQA-L.US", "QQA-C", "2222.SR", "0440.HK", "QQA.BR"]
    refused = ["", " ", "-", "NYSE:QQA", "NASDAQ:QQA-B", "QQA US", "QQA B", "QQA B.US", "QQA.N", "QQA.NYSE", "QQA.NASDAQ", "QQA.OQ", "QQA.LSE", "2222",
               "TADAWUL:2222", "2222.SAU", "2222.TADAWUL", "QQA.AU", "QQA.KO", "QQA.XETRA", "QQA..US", ".US"]
    tickers = ["QQA", "QQAB", "Q", "QQ1", "QQAZZ", "NG", "PL", "LINK", "BTC", "GC", "2222", "0440", "US", "NYSE"]
    classes = ["", "-A", "-B", "-L", "-C", "-N", "-WS", "-PRC", "-USD", "-US", ".A", ".B", ".L", ".C", ".N", ".PRC", ".WS", "/A", "/B", " B"]
    venues = ["", ".US", ".PRC", ".INDX", ".CC", ".IS", ".LS", ".X", ".PK", ".STOCK", *sorted(EXCHANGE_SUFFIXES)]
    words = taken + refused + [prefix + t + c + v for prefix in ("", "NYSE:") for t in tickers for c in classes for v in venues]
    code = ("const vm=require('vm'),fs=require('fs');const out=[];"
            "for(const [f,n] of [['28_Plan_Of_Record.gs','porSecurity_'],['31_Final_Decision_Column.gs','fdcSecurity_']]){"
            "const c={Logger:{log(){}}};vm.createContext(c);vm.runInContext(fs.readFileSync('apps_script/'+f,'utf8'),c);"
            "out.push(%s.map(w=>c[n](w)));}console.log(JSON.stringify(out));" % json.dumps(words))
    done = subprocess.run([node, "-"], input=code, cwd=ROOT, capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr
    ours = json.loads(done.stdout)
    assert ours[0] == ours[1], "one rule in both files"
    said = dict(zip(words, ours[0]))
    assert all(said[w] for w in taken) and not any(said[w] for w in refused), {w: said[w] for w in taken + refused}
    for a, b in itertools.combinations(taken, 2):
        assert (said[a] == said[b]) == (security_key(a) == security_key(b)), (a, b, said[a], said[b])
    # over the whole grid: no security that is taken stands under two names, so it cannot carry two decisions on a page
    names = {}
    for w in words:
        if said[w]:
            names.setdefault(security_key(w), set()).add(said[w])
    assert len(names) > 500 and not {k: v for k, v in names.items() if len(v) > 1}
