"""track_performance v6.56.0 [LEDGER-MASK] + scripts/public_symbol_mask.py 1.0.0 (11 Dec 2026).

This repository is public, so the log of every Actions run and every uploaded file is public. The tracker's log
of 11 Dec printed the trend line of each recorded holding and "[v6.40.0 COVERAGE] ... cut=<closed-lot symbols>";
its upload carried the per-symbol exports for 14 days.

Every symbol below is invented (PFnn = a lot of the ledger, MKnn = a market or board name); none is a real position.
"""
from __future__ import annotations

import io
import logging
import subprocess
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import scripts.public_symbol_mask as psm  # noqa: E402
import scripts.track_performance as tp  # noqa: E402

LEDGER = ["PF01.SR", "PF02.US", "PFTHREE", "1234.SR", "ALL.US"]


def _no_private(text: str) -> bool:
    return "PF0" not in text and "PFTHREE" not in text and "1234" not in text and "ALL.US" not in text


@pytest.fixture
def fresh(monkeypatch):
    """A tracker whose mask is new, with the standard streams and root handlers as they were."""
    mask = psm.SymbolMask()
    monkeypatch.setattr(tp, "_LEDGER_MASK", mask)
    monkeypatch.setattr(tp, "_LEDGER_MASK_STATE", {"state": "idle"})
    monkeypatch.delenv("TFB_TRACK_LEDGER_MASK", raising=False)
    root = logging.getLogger()
    before = {id(h): list(h.filters) for h in root.handlers}
    out, err = sys.stdout, sys.stderr
    yield mask
    sys.stdout, sys.stderr = out, err
    for handler in root.handlers:
        handler.filters[:] = before.get(id(handler), [f for f in handler.filters if not isinstance(f, psm.MaskFilter)])


# --------------------------------------------------------------------------- the helper
def test_helper_version_and_marker():
    assert psm.VERSION == "1.0.0" and psm.MASKED == "[holding]"
    assert "VERSION 1.0.0 (2026-12-11)" in (psm.__doc__ or "")


def test_nothing_registered_changes_nothing():
    mask = psm.SymbolMask()
    assert not mask.active and len(mask) == 0
    assert mask.mask("PF01.SR HOLD") == "PF01.SR HOLD"
    assert mask.mask(None) is None and mask.mask(7) == 7 and mask.mask("") == ""


def test_symbols_are_replaced_as_given_and_by_their_code():
    mask = psm.SymbolMask()
    assert mask.register(LEDGER + ["", None, "  ", "not a symbol!", "pf01.sr"]) == 5 and mask.active
    assert mask.mask("PF01.SR   HOLD - stable 31d") == "[holding]   HOLD - stable 31d"
    assert mask.mask("cut=PF02.US,PFTHREE,pf01.sr...") == "cut=[holding],[holding],[holding]..."
    assert mask.mask("PF02 alone and (PF02) and PF02, too") == "[holding] alone and ([holding]) and [holding], too"
    assert mask.mask("1234.SR and 1234 and row=1234") == "[holding] and [holding] and row=[holding]"
    assert _no_private(mask.mask(" ".join(LEDGER)))


def test_longer_tokens_and_ordinary_words_are_left_alone():
    mask = psm.SymbolMask()
    mask.register(LEDGER)
    for text in ("XPF02 PF02X PF02_A a.PF02 PF02.py", "12345 01234 1234.5 v1234.SR.bak", "pfthree lower-case bare code",
                 "ALL rows done; ALL of them", "MK01.US BUY, MK02 HOLD", "PF02.USD PF01.SRA XPF02.US 9PF01.SR"):
        assert mask.mask(text) == text, text
    assert mask.mask("ALL.US and ALL") == "[holding] and ALL"            # the word stays where it is a word
    assert mask.mask("all.us") == "[holding]"                             # a suffixed form in any letter case


def test_a_symbol_given_in_lower_case_is_kept_in_capitals():
    mask = psm.SymbolMask()
    assert mask.register([" pf05.us "]) == 1
    assert mask.mask("PF05.US and pf05.us and PF05") == "[holding] and [holding] and [holding]"


def test_an_active_mask_returns_what_is_not_text_as_it_came():
    mask = psm.SymbolMask()
    mask.register(LEDGER)
    payload = {"PF01.SR": 1}
    assert mask.mask(7) == 7 and mask.mask(None) is None and mask.mask(payload) is payload
    assert mask.mask(b"PF01.SR") == b"PF01.SR" and mask.mask("") == ""


def test_filter_masks_the_stack_and_drops_the_raw_exception():
    mask = psm.SymbolMask()
    mask.register(LEDGER)
    try:
        raise KeyError("PF02.US")
    except KeyError:
        info = sys.exc_info()
    record = logging.LogRecord("n", logging.ERROR, "f", 1, "lookup failed", None, info)
    record.stack_info = "Stack (most recent call last):\n  row PF01.SR of PFTHREE"
    assert psm.MaskFilter(mask).filter(record) is True
    assert record.exc_info is None                                        # no later formatter can print the raw one
    assert "KeyError: '[holding]'" in record.exc_text and _no_private(record.exc_text)
    assert record.stack_info == "Stack (most recent call last):\n  row [holding] of [holding]"


def test_the_longest_form_wins():
    mask = psm.SymbolMask()
    mask.register(["PF.US", "PF.USX", "PFA", "PFAB"])
    assert mask.mask("PF.USX PF.US PFAB PFA") == "[holding] [holding] [holding] [holding]"


def test_a_large_ledger_is_masked_symbol_by_symbol():
    symbols = ["Q%04d.US" % i for i in range(1300)] + ["Z%04d" % i for i in range(300)]
    mask = psm.SymbolMask()
    assert mask.register(symbols) == 1600
    assert len(psm.build_patterns(symbols)) >= 4                          # chunks of 400
    for symbol in symbols:
        assert mask.mask("x %s y" % symbol) == "x [holding] y", symbol
    assert mask.mask("Q0007 Q1299 Q1300.US") == "[holding] [holding] Q1300.US"


def test_overflow_fails_closed():
    mask = psm.SymbolMask(max_forms=2)
    mask.register(["PF01.US", "PF02.US", "PF09.US"])
    assert len(mask) == 2 and mask.closed and mask.active
    assert mask.mask("PF09.US and MK01.SR and BARE") == "[holding] and [holding] and BARE"


def test_fail_closed_hides_every_suffixed_symbol():
    mask = psm.SymbolMask()
    assert not mask.closed
    mask.fail_closed()
    assert mask.closed and mask.active
    assert mask.mask("MK01.US BUY, 9876.SR HOLD, MK-B.US x") == "[holding] BUY, [holding] HOLD, [holding] x"
    for text in ("score 3.5 at v1.2.3", "file.py and a.b.c", "BARE CAPITALS stay", "ratio 0.75x"):
        assert mask.mask(text) == text, text


def test_every_shape_the_tracker_accepts_is_registered_and_masked():
    """Review of #1239: the tracker's shape accepts a caret-prefixed symbol; the mask must keep it too."""
    import random
    shapes = ["^ZZ225", "^Z", "ZZ=F", "ZZZYYY=X", "ZZ-YYY", "ZZ.B", "0005.HK", "ZZ-A.US", "Z", "9", "ZZ.YY.XX", "^ZZ.Q-1"]
    rng = random.Random(20261211)
    first, rest = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789^", "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-=^"
    shapes += [rng.choice(first) + "".join(rng.choice(rest) for _ in range(rng.randint(0, 14))) for _ in range(600)]
    for shape in shapes:
        assert tp._valid_symbol_shape(shape), shape
        mask = psm.SymbolMask()
        assert mask.register([shape]) == 1, shape
        assert mask.mask("x %s y" % shape) == "x [holding] y", shape
        assert mask.mask("cut=%s,MK01.US" % shape) == "cut=[holding],MK01.US", shape
    assert psm.FORM_RE.pattern.startswith("[A-Z0-9^]")


def test_a_caret_symbol_in_a_mixed_ledger_is_masked_in_the_table():
    mask = psm.SymbolMask()
    mask.register(["PF01.SR", "^PF225", "PF=F"])
    assert mask.mask("^PF225       HOLD - stable 3d") == "[holding]       HOLD - stable 3d"
    assert mask.mask("PF=F BUY; ^pf225; x^PF225; ^PF2250") == "[holding] BUY; [holding]; x^PF225; ^PF2250"


def test_fail_closed_hides_caret_and_equals_forms_too():
    mask = psm.SymbolMask()
    mask.fail_closed()
    assert mask.mask("^MK225 up, MK=F down, MKAAA=X flat") == "[holding] up, [holding] down, [holding] flat"
    for text in ("a^b and x^2", "key=value", "TFB_TRACK_LEDGER_MASK=ON", "ratio=0.5 n=3", "2^10",
                 "ABC.DEf DATA.CSVx MK01.US_1 MK01.US-1 MK01.US.x", "^MK225x ^MK225_1 MK=Fx MK=F_1"):
        assert mask.mask(text) == text, text                             # a longer token is not a symbol


def test_register_never_throws():
    mask = psm.SymbolMask()

    class Bad:
        def __iter__(self):
            raise RuntimeError("no")

    assert mask.register(Bad()) == 0 and mask.closed                      # a list that cannot be kept hides more
    assert psm.SymbolMask().register(None) == 0


def test_masking_twice_changes_nothing_more():
    mask = psm.SymbolMask()
    mask.register(LEDGER)
    once = mask.mask("PF01.SR PF02 PFTHREE 1234")
    assert mask.mask(once) == once == "[holding] [holding] [holding] [holding]"


def test_filter_rewrites_message_exception_and_stack():
    mask = psm.SymbolMask()
    mask.register(LEDGER)
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
    handler.addFilter(psm.MaskFilter(mask))
    log = logging.getLogger("ledger-mask-test")
    log.addHandler(handler)
    log.propagate = False
    log.setLevel(logging.INFO)
    try:
        log.info("cut=%s closed=%d", "PF01.SR,PFTHREE", 2)
        log.info("plain %s", "MK01.US")
        try:
            raise ValueError("bad row for PF02.US")
        except ValueError:
            log.exception("failed on %s", "PF02")
        log.warning("with stack", stack_info=True)
    finally:
        log.removeHandler(handler)
    text = stream.getvalue()
    assert "INFO cut=[holding],[holding] closed=2" in text and "INFO plain MK01.US" in text
    assert "ERROR failed on [holding]" in text and "ValueError: bad row for [holding]" in text
    assert "WARNING with stack" in text and _no_private(text)


def test_filter_never_drops_and_never_throws():
    class Broken(psm.SymbolMask):
        def mask(self, text):
            raise RuntimeError("no")

    broken = Broken()
    broken.register(["PF01.US"])
    record = logging.LogRecord("n", logging.INFO, "f", 1, "x %s", ("PF01.US",), None)
    assert psm.MaskFilter(broken).filter(record) is True
    idle = logging.LogRecord("n", logging.INFO, "f", 1, "x %s", ("PF01.US",), None)
    assert psm.MaskFilter(psm.SymbolMask()).filter(idle) is True and idle.args == ("PF01.US",)


def test_masked_stream_masks_writes_and_passes_the_rest():
    mask = psm.SymbolMask()
    mask.register(LEDGER)
    inner = io.StringIO()
    stream = psm.MaskedStream(inner, mask)
    stream.write("PF01.SR up\n")
    stream.writelines(["a PF02\n", "b MK01.US\n"])
    print("printed PFTHREE", file=stream)
    stream.flush()
    assert inner.getvalue() == "[holding] up\na [holding]\nb MK01.US\nprinted [holding]\n"
    assert stream.getvalue() == inner.getvalue()                          # everything else is the stream's own


def test_install_is_idempotent_and_reversible(fresh):
    handler = logging.StreamHandler(io.StringIO())
    assert psm.install(fresh, streams=False, handlers=[handler]) == 1
    assert psm.install(fresh, streams=False, handlers=[handler]) == 1
    assert sum(isinstance(f, psm.MaskFilter) for f in handler.filters) == 1
    out = sys.stdout
    psm.install(fresh, handlers=[])
    wrapped = sys.stdout
    psm.install(fresh, handlers=[])
    assert isinstance(wrapped, psm.MaskedStream) and sys.stdout is wrapped and wrapped._stream is out
    assert isinstance(sys.stderr, psm.MaskedStream)


def test_importing_installs_nothing():
    code = ("import sys, logging\n"
            "import scripts.track_performance as tp, scripts.public_symbol_mask as psm\n"
            "assert not isinstance(sys.stdout, psm.MaskedStream) and not isinstance(sys.stderr, psm.MaskedStream)\n"
            "assert not [f for h in logging.getLogger().handlers for f in h.filters if isinstance(f, psm.MaskFilter)]\n"
            "assert len(tp._LEDGER_MASK) == 0 and tp._LEDGER_MASK_STATE == {'state': 'idle'}\n"
            "print('clean')\n")
    done = subprocess.run([sys.executable, "-c", code], cwd=str(ROOT), capture_output=True, text=True, timeout=180)
    assert done.returncode == 0 and done.stdout.strip().endswith("clean"), done.stderr[-600:]


# --------------------------------------------------------------------------- the tracker
def test_tracker_version_title_manifest_and_switch():
    assert tp.SCRIPT_VERSION == "6.56.0" and tp._LEDGER_MASK_TAG == "[LEDGER-MASK v6.56.0]"
    src = (ROOT / "scripts" / "track_performance.py").read_text(encoding="utf-8")
    assert "ADVANCED PERFORMANCE ANALYTICS ENGINE (v6.56.0)" in src[:400]
    assert "# v6.56.0 (2026-12-11) [LEDGER-MASK]: THE PUBLIC LOG NAMES NO LOT OF THE LEDGER." in src
    manifest = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("track_performance", "6.56.0", "track performance")' in manifest


@pytest.mark.parametrize("value,expected", [(None, True), ("", True), ("1", True), ("on", True), ("observe", True),
                                            ("0", False), ("false", False), (" OFF ", False), ("no", False)])
def test_switch_default_on(monkeypatch, value, expected):
    if value is None:
        monkeypatch.delenv("TFB_TRACK_LEDGER_MASK", raising=False)
    else:
        monkeypatch.setenv("TFB_TRACK_LEDGER_MASK", value)
    assert tp._ledger_mask_enabled() is expected


def test_prepare_reads_the_ledger_and_masks_every_channel(fresh, monkeypatch, capsys):
    monkeypatch.setattr(tp.logger, "level", logging.INFO)                 # under pytest the root level is WARNING
    calls = []

    def by_status(sid):
        calls.append(("by_status", sid))
        tp._ledger_mask_register(["PF01.SR", "PF02.US"] + ["PFTHREE", "1234.SR"])
        return ["PF01.SR", "PF02.US"], ["PFTHREE", "1234.SR"]

    monkeypatch.setattr(tp, "_load_costbasis_symbols_by_status", by_status)
    monkeypatch.setattr(tp, "_load_costbasis_symbols", lambda sid: pytest.fail("second read not needed"))
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(logging.Formatter("%(message)s"))
    root = logging.getLogger()
    root.addHandler(handler)
    try:
        assert tp._ledger_mask_prepare("sheet-1") == "ledger_read"
        assert calls == [("by_status", "sheet-1")] and tp._LEDGER_MASK_STATE == {"state": "ledger_read"}
        tp.logger.info("[v6.40.0 COVERAGE] scope=all active=2 closed=2 extras=0 forced=4 cut=%s skipped_closed=0",
                       "PFTHREE,1234.SR...")
        tp._out("PF01.SR      HOLD - stable 31d - score down")
        tp._out("MK01.US      BUY - strengthening 1d")
        print("::error::[SELFTEST] guard failed on PF02")
        sys.stderr.write("[tracker] WARN PF02.US\n")
    finally:
        root.removeHandler(handler)
    logged = stream.getvalue()
    printed = capsys.readouterr()
    assert "[LEDGER-MASK v6.56.0] on | ledger symbols known=4 | every line of this run" in logged
    assert "cut=[holding],[holding]... skipped_closed=0" in logged and _no_private(logged)
    assert "[holding]      HOLD - stable 31d - score down" in printed.out
    assert "MK01.US      BUY - strengthening 1d" in printed.out             # a board name is not a lot
    assert "::error::[SELFTEST] guard failed on [holding]" in printed.out
    assert "[tracker] WARN [holding]" in printed.err
    assert _no_private(printed.out) and _no_private(printed.err)


def test_prepare_falls_back_to_the_plain_ledger_read(fresh, monkeypatch):
    monkeypatch.setattr(tp, "_load_costbasis_symbols_by_status", lambda sid: None)

    def flat(sid):
        tp._ledger_mask_register(["PF09.US"])
        return ["PF09.US"]

    monkeypatch.setattr(tp, "_load_costbasis_symbols", flat)
    assert tp._ledger_mask_prepare("s") == "ledger_read" and len(fresh) == 1
    assert tp._ledger_mask_text("PF09.US MK01.US") == "[holding] MK01.US"


@pytest.mark.parametrize("by_status,flat", [(lambda sid: None, lambda sid: []),
                                            (lambda sid: (_ for _ in ()).throw(RuntimeError("quota")), lambda sid: []),
                                            (lambda sid: None, lambda sid: (_ for _ in ()).throw(OSError("net")))])
def test_an_unread_ledger_hides_every_suffixed_symbol(fresh, monkeypatch, caplog, by_status, flat):
    monkeypatch.setattr(tp, "_load_costbasis_symbols_by_status", by_status)
    monkeypatch.setattr(tp, "_load_costbasis_symbols", flat)
    with caplog.at_level(logging.INFO):
        assert tp._ledger_mask_prepare("s") == "ledger_unread"
    assert fresh.closed and tp._LEDGER_MASK_STATE == {"state": "ledger_unread"}
    assert "the ledger could not be read: every symbol with an exchange suffix is hidden in this run" in caplog.text
    assert tp._ledger_mask_text("PF01.SR HOLD, MK01.US BUY") == "[holding] HOLD, [holding] BUY"


def test_switch_off_installs_nothing_and_prints_as_before(fresh, monkeypatch, capsys, caplog):
    monkeypatch.setenv("TFB_TRACK_LEDGER_MASK", "0")
    monkeypatch.setattr(tp, "_load_costbasis_symbols_by_status", lambda sid: pytest.fail("no read when off"))
    out = sys.stdout
    with caplog.at_level(logging.INFO):
        assert tp._ledger_mask_prepare("s") == "off"
    assert sys.stdout is out and "[LEDGER-MASK v6.56.0] off (TFB_TRACK_LEDGER_MASK)" in caplog.text
    tp._ledger_mask_register(["PF01.SR"])                                 # the tracker's own later read
    tp._out("PF01.SR HOLD")
    assert capsys.readouterr().out == "PF01.SR HOLD\n" and tp._ledger_mask_text("PF01.SR") == "PF01.SR"


def test_a_missing_helper_says_so_and_never_throws(monkeypatch, capsys):
    monkeypatch.setattr(tp, "_LEDGER_MASK", None)
    monkeypatch.setattr(tp, "_psm", None)
    monkeypatch.setattr(tp, "_LEDGER_MASK_STATE", {"state": "idle"})
    monkeypatch.delenv("TFB_TRACK_LEDGER_MASK", raising=False)
    assert tp._ledger_mask_prepare("s") == "unavailable"
    assert "::warning::[LEDGER-MASK v6.56.0] helper not available: the log of this run is NOT masked" in capsys.readouterr().out
    assert tp._ledger_mask_register(["PF01.SR"]) == 0 and tp._ledger_mask_text("PF01.SR") == "PF01.SR"


class _Sheet:
    def __init__(self, rows):
        self.rows = rows

    def get_all_values(self):
        return self.rows

    def col_values(self, index):
        assert index == 1
        return [row[0] if row else "" for row in self.rows]


def _fake_sheets(monkeypatch, rows):
    sheet = _Sheet(rows)
    book = types.SimpleNamespace(worksheet=lambda tab: sheet)
    client = types.SimpleNamespace(open_by_key=lambda sid: book)
    monkeypatch.setattr(tp, "gspread", types.SimpleNamespace(authorize=lambda creds: client))
    monkeypatch.setattr(tp, "GSPREAD_AVAILABLE", True)
    credentials = types.SimpleNamespace(from_service_account_info=lambda info, scopes=None: object())
    monkeypatch.setattr(tp, "service_account", types.SimpleNamespace(Credentials=credentials))
    monkeypatch.setenv("GOOGLE_SHEETS_CREDENTIALS", '{"type": "service_account"}')


ROWS = [["Cost basis ledger"], ["Status:", "ok"], ["Symbol", "Qty", "Status"],
        ["PF01.SR", "1", "Active"], ["PF02.US", "1", "Closed"], ["PFTHREE", "1", "closed"], ["PF01.SR", "1", "Closed"]]


def test_both_ledger_reads_register_what_they_return(fresh, monkeypatch):
    _fake_sheets(monkeypatch, ROWS)
    assert tp._load_costbasis_symbols_by_status("sid") == (["PF01.SR"], ["PF02.US", "PFTHREE"])
    assert len(fresh) == 3
    assert tp._ledger_mask_text("PF01.SR PF02 PFTHREE MK01.US") == "[holding] [holding] [holding] MK01.US"


@pytest.mark.parametrize("guard", ["1", "0"])
def test_the_plain_ledger_read_registers_too(fresh, monkeypatch, guard):
    _fake_sheets(monkeypatch, [["Symbol"], ["PF01.SR"], ["PF02.US"]])
    monkeypatch.setattr(tp, "_symbol_guard_enabled", lambda: guard == "1")
    assert tp._load_costbasis_symbols("sid") == ["PF01.SR", "PF02.US"]
    assert len(fresh) == 2 and tp._ledger_mask_text("PF02.US") == "[holding]"


def test_the_whole_prepare_path_on_a_real_shaped_ledger(fresh, monkeypatch, capsys):
    _fake_sheets(monkeypatch, ROWS)
    assert tp._ledger_mask_prepare("sid") == "ledger_read" and len(fresh) == 3
    tp._out("cut=PF02.US,PFTHREE")
    assert capsys.readouterr().out == "cut=[holding],[holding]\n"


def test_the_entry_point_prepares_before_it_runs():
    src = (ROOT / "scripts" / "track_performance.py").read_text(encoding="utf-8")
    body = src.split("async def async_main() -> int:", 1)[1].split("\ndef main() -> int:", 1)[0]
    prepare = body.index("_ledger_mask_prepare(app.spreadsheet_id)")
    assert body.index("if not app.spreadsheet_id:") < prepare
    for later in ("app.run_backtest_mode()", "app.run_daemon()", "app.run_once()"):
        assert prepare < body.index(later), later
    assert src.count("_ledger_mask_prepare(app.spreadsheet_id)") == 1 and src.count("def _ledger_mask_prepare(") == 1
    assert src.count("_ledger_mask_register(") == 4                       # its definition and the three reads


def test_out_is_masked_without_the_streams():
    src = (ROOT / "scripts" / "track_performance.py").read_text(encoding="utf-8")
    assert ("def _out(s: str) -> None:\n    s = _ledger_mask_text(s)                # v6.56.0 [LEDGER-MASK]\n"
            "    sys.stdout.write(s + \"\\n\")\n") in src


# --------------------------------------------------------------------------- the workflows
def _text(name):
    return (ROOT / ".github" / "workflows" / name).read_text(encoding="utf-8")


def test_the_switch_is_mapped_in_both_tracker_steps_with_one_value():
    line = "          TFB_TRACK_LEDGER_MASK: ${{ vars.TFB_TRACK_LEDGER_MASK || '1' }}\n"
    for name in ("track_performance.yml", "daily_sync.yml"):
        text = _text(name)
        assert text.count(line) == 1 and text.count("TFB_TRACK_LEDGER_MASK:") == 1, name
        before = text.split(line, 1)[0][-700:]
        assert "(2026-12-11) v6.56.0 [LEDGER-MASK]" in before and "ROLLBACK: set the" in before, name


def test_the_clock_uploads_the_log_and_receipts_only():
    import yaml
    doc = yaml.safe_load(_text("track_performance.yml"))
    uploads = [step for job in doc["jobs"].values() for step in job.get("steps", [])
               if "upload-artifact" in str(step.get("uses", ""))]
    assert len(uploads) == 1
    paths = [p.strip() for p in str(uploads[0]["with"]["path"]).splitlines() if p.strip()]
    assert paths == ["perf_clock_*.log", "tracker_activation_receipt.json", "tracker_cli_help.txt"]
    head = _text("track_performance.yml")[:1500]
    assert "# VERSION 1.0.8 (2026-12-11) -- THE LOG NAMES NO LOT OF THE LEDGER; PER-SYMBOL FILES STAY HOME" in head
    assert head.index("# VERSION 1.0.8") < head.index("# VERSION 1.0.7")


def test_this_file_runs_in_ci():
    assert "tests/test_tracker_ledger_mask.py" in _text("ci.yml")
