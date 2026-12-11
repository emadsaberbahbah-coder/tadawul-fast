#!/usr/bin/env python3
"""scripts/public_symbol_mask.py - known private symbols never reach a public text
================================================================================
VERSION 1.0.0 (2026-12-11) - PURE HELPER. Reads nothing, writes nothing.

WHY. This repository is public, so the log of every Actions run and every file a
run uploads is public. What the owner holds is not. A script that reads the
ledger knows which symbols are private; this module replaces them by
"[holding]" in the text that script prints or logs.

WHAT.
  SymbolMask        the symbols known to be private (kept for the life of the
                    process only) and the patterns that find them in a text.
  SymbolMask.mask   one text with every known symbol replaced. A symbol is
                    matched as it was given (a suffixed form in any letter
                    case; a bare code where it stands alone in capitals). The
                    code before an exchange suffix is matched too when it
                    stands alone and is a number, or capitals that are not an
                    ordinary word of a log line ("ALL", "ON", "KEY": replacing
                    such a word where it stands would point at the holding).
  fail_closed()     for a run that could not read the ledger: every capital
                    token with an exchange suffix, every caret-prefixed token
                    and every "CODE=X" token is replaced, known or not.
  MaskFilter        a logging filter for handlers: rewrites a record's message,
                    exception text and stack text; never drops a record.
  MaskedStream      a text stream whose writes are masked (print, sys.stdout).
  install()         puts the filter on the root handlers and wraps the two
                    standard streams. Called from a script's entry point, never
                    at import.

The rules are those of run_dashboard_sync.py v6.76.0 [HOLDINGS-MASK], which
keeps its own copy for its page-scoped use.
"""
from __future__ import annotations

import logging
import re
import sys
import threading
from typing import Any, Iterable, Optional, Tuple

VERSION = "1.0.0"
MASKED = "[holding]"
MAX_FORMS = 50000
CHUNK = 400
# Every shape a ledger reader accepts as a symbol must be accepted here too: an index or a rate
# may be written with a leading caret ("^ZZ225"), a future or a pair with "=" ("ZZ=F").
FORM_RE = re.compile(r"[A-Z0-9^][A-Z0-9.=^:-]{0,23}")
# The fail-closed rule: every capital token that carries an exchange suffix, every caret-prefixed
# token and every "CODE=X" token.
ANY_SUFFIXED_RE = re.compile(
    r"(?<![A-Za-z0-9._-])(?:[A-Z0-9][A-Z0-9-]{0,11}\.[A-Z]{1,4}|\^[A-Z0-9][A-Z0-9.-]{0,13}|[A-Z0-9]{1,10}=[A-Z]{1,2})"
    r"(?![A-Za-z0-9_-]|\.[A-Za-z0-9])")
# Capitals that stand in log lines as ordinary words. A symbol whose bare code is
# one of them is masked in the form it was given, not as the bare word.
PLAIN_WORDS = frozenset("""
    A ABOUT AFTER ALL AM AN AND ANY API ARE AS AT AVG BAD BE BUT BUY BY CAN CSV DAY DID DO DONE EOD
    ERROR FAIL FAST FOR FROM GET GO GOOD HAS HIGH HOLD HTTP ID IF IN INFO INTO IS IT ITS JSON KEY LAST
    LIVE LOG LOW MAX MAY MIN NA NAN NET NEW NEXT NO NONE NOT NOW NULL OF OFF OK OLD ON ONE ONLY OPEN OR
    OUT PAGE PASS PCT PM POST PUT REAL ROW ROWS RUN SAFE SAR SEE SELL SET SKIP SO STOP SUM SYNC TEST
    THE TO TOP TRUE TWO UP URL US USD USE UTC WARN WAS WATCH WE WITH YES
""".split())


def build_patterns(forms: Iterable[str]) -> Tuple["re.Pattern[str]", ...]:
    """PURE: the compiled patterns for a set of symbols. The given forms first and the longest
    first, so that "ZZAA.US" is replaced whole before the code "ZZAA" is looked for. One pattern
    holds up to CHUNK alternatives, so a ledger of thousands stays a few passes over a line."""
    full = sorted({str(f) for f in (forms or ()) if f}, key=lambda f: (-len(f), f))
    alone_l, alone_r = r"(?<![A-Za-z0-9._-])", r"(?![A-Za-z0-9_-]|\.[A-Za-z0-9])"
    alone = [form for form in full if form.isalnum()]
    suffixed = [form for form in full if not form.isalnum()]
    stems = {f.rsplit(".", 1)[0] for f in full if "." in f} - set(full) - {""}
    alone += [stem for stem in stems if not (stem.isalpha() and (len(stem) < 2 or stem in PLAIN_WORDS))]
    alone.sort(key=lambda f: (-len(f), f))
    out = []
    for group, left, right, flags in ((suffixed, r"(?<![A-Za-z0-9])", r"(?![A-Za-z0-9])", re.I),
                                      (alone, alone_l, alone_r, 0)):
        for start in range(0, len(group), CHUNK):
            body = "|".join(re.escape(form) for form in group[start:start + CHUNK])
            out.append(re.compile(left + "(?:" + body + ")" + right, flags))
    return tuple(out)


class SymbolMask:
    """The private symbols of one process and the text filter built from them."""

    def __init__(self, masked: str = MASKED, max_forms: int = MAX_FORMS) -> None:
        self.masked = masked
        self.max_forms = max(1, int(max_forms))
        self._forms: set = set()
        self._patterns: Tuple["re.Pattern[str]", ...] = ()
        self._closed = False
        self._overflow = False
        self._lock = threading.Lock()

    def __len__(self) -> int:
        return len(self._forms)

    @property
    def closed(self) -> bool:
        """True when every suffixed symbol is replaced, known or not."""
        return self._closed or self._overflow

    @property
    def active(self) -> bool:
        return bool(self._patterns) or self.closed

    def register(self, symbols: Any) -> int:
        """Keep the given symbols as private. Returns how many forms are known. Never throws."""
        try:
            with self._lock:
                forms = set(self._forms)
                for value in symbols or ():
                    text = str(value if value is not None else "").strip().upper()
                    if not FORM_RE.fullmatch(text) or text in forms:
                        continue
                    if len(forms) < self.max_forms:
                        forms.add(text)
                    else:
                        self._overflow = True          # not kept: the mask now fails closed
                if len(forms) != len(self._forms):
                    patterns = build_patterns(forms)
                    self._forms, self._patterns = forms, patterns
                return len(self._forms)
        except Exception:
            self._closed = True                        # a list that cannot be kept hides more, not less
            return len(self._forms)

    def fail_closed(self) -> None:
        """The private symbols are not known in this run: hide every suffixed symbol."""
        self._closed = True

    def mask(self, text: Any) -> Any:
        """One public text with the private symbols replaced. Anything that is not text, and
        every text while nothing is registered and the mask is open, is returned as it came."""
        if not isinstance(text, str) or not text or not self.active:
            return text
        for pattern in self._patterns:
            text = pattern.sub(self.masked, text)
        if self.closed:
            text = ANY_SUFFIXED_RE.sub(self.masked, text)
        return text


class MaskFilter(logging.Filter):
    """For handlers, so it sees every record whatever logger made it. Rewrites the message, the
    exception text and the stack text; never drops a record and never throws."""

    def __init__(self, mask: SymbolMask) -> None:
        super().__init__()
        self.mask = mask

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            if self.mask.active:
                message = record.getMessage()
                masked = self.mask.mask(message)
                if masked != message:
                    record.msg, record.args = masked, None
                if record.exc_info and not record.exc_text:
                    record.exc_text = logging.Formatter().formatException(record.exc_info)
                if record.exc_text:
                    record.exc_text = self.mask.mask(record.exc_text)
                    record.exc_info = None             # the masked text stands for it
                if record.stack_info:
                    record.stack_info = self.mask.mask(record.stack_info)
        except Exception:
            pass
        return True


class MaskedStream:
    """A text stream whose writes are masked. Everything else is the stream's own."""

    def __init__(self, stream: Any, mask: SymbolMask) -> None:
        self._stream = stream
        self._mask = mask

    def write(self, text: Any) -> Any:
        try:
            text = self._mask.mask(text)
        except Exception:
            pass
        return self._stream.write(text)

    def writelines(self, lines: Any) -> None:
        for line in lines:
            self.write(line)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._stream, name)


def install(mask: SymbolMask, *, streams: bool = True, handlers: Optional[Iterable[logging.Handler]] = None) -> int:
    """Put the mask on the root logger's handlers (or the given ones) and, with `streams`, wrap
    sys.stdout and sys.stderr. Safe to call again: nothing is added twice. Returns the number of
    handlers that carry the filter."""
    count = 0
    for handler in (list(handlers) if handlers is not None else list(logging.getLogger().handlers)):
        if not any(isinstance(f, MaskFilter) and f.mask is mask for f in handler.filters):
            handler.addFilter(MaskFilter(mask))
        count += 1
    if streams:
        for name in ("stdout", "stderr"):
            stream = getattr(sys, name, None)
            if stream is not None and not (isinstance(stream, MaskedStream) and stream._mask is mask):
                setattr(sys, name, MaskedStream(stream, mask))
    return count
