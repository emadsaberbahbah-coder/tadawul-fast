#!/usr/bin/env python3
"""
core/mem_probe.py
================================================================================
Process memory probe -- v1.0.0 [MEM]
================================================================================

WHY (v1.0.0, 2026-12-03)
------------------------
The web service runs two workers. A worker idles small, and the first Top-10
build it serves adds well over a gigabyte in about a minute; the memory then
stays until the worker is recycled. The platform's own chart shows the total
only. It cannot say which part of the build takes the memory, or how much of
what stays is live data and how much is heap the allocator already got back
from Python and is only holding.

That second share matters: glibc keeps freed heap for reuse and returns it to
the operating system only from the top of the heap. A synthetic run on the
service's Python (3.11) and on 3.13 showed the same picture: of ~940 MB after
a build-and-drop of row copies, ~250 MB went back the moment malloc_trim(0)
ran (7 ms) and not before, although every one of those objects was already
freed.

WHAT THIS MODULE DOES
---------------------
  read()      one cheap reading of this process: resident size, its peak, the
              allocator's used / free-but-held / mapped bytes, live blocks.
  rss_mb()    resident size alone (one small /proc read) for phase marks.
  release()   gc.collect() then malloc_trim(0); returns what it measured
              before and after. It frees nothing that is still referenced.
  schedule_release()  runs release() once, a few seconds later, on a daemon
              timer thread; at most one is pending per process. The caller
              starts it once its response has been sent, so the request's
              own objects are no longer referenced when it runs.
  mode()      TFB_MEM_RELEASE = off | observe | on.
                off      nothing is read; callers add nothing.
                observe  (the code's default) read and report only.
                on       also hand freed heap back after a build.

SAFETY
------
  * stdlib only; nothing here raises. A platform without /proc or without
    glibc reads as None / "trimmed": None, never as an error.
  * release() changes no data: gc.collect() frees unreachable cycles the
    interpreter would free anyway, and malloc_trim(0) returns pages of heap
    that are already free. The cost is measured and reported (gc_ms, trim_ms).
  * No row, symbol, amount or token is read or logged: sizes and counts only.
================================================================================
"""

from __future__ import annotations

import ctypes
import gc
import os
import sys
import threading
import time
from typing import Any, Callable, Dict, Optional

__version__ = "1.0.0"

ENV_MODE = "TFB_MEM_RELEASE"
ENV_DELAY = "TFB_MEM_RELEASE_DELAY_S"
MODES = ("off", "observe", "on")
DEFAULT_MODE = "observe"
DEFAULT_DELAY_S = 5.0
MAX_DELAY_S = 120.0

_MB = 1048576.0
_STATM = "/proc/self/statm"
_STATUS = "/proc/self/status"
_STARTED = time.time()

_OFF_WORDS = ("off", "0", "false", "no", "disabled", "none")
_ON_WORDS = ("on", "1", "true", "yes", "enforce")

_lock = threading.Lock()
_pending = False
_last_release: Optional[Dict[str, Any]] = None
_counts: Dict[str, int] = {}


# --------------------------------------------------------------------------- #
# settings                                                                    #
# --------------------------------------------------------------------------- #
def mode(value: Optional[str] = None) -> str:
    """off | observe | on. Unset, blank or an unknown word is observe: a typo
    must never switch the release on, and must not switch the reading off."""
    raw = os.getenv(ENV_MODE) if value is None else value
    word = str(raw or "").strip().lower()
    if word in _OFF_WORDS:
        return "off"
    if word in _ON_WORDS:
        return "on"
    return DEFAULT_MODE


def delay_s(value: Optional[str] = None) -> float:
    """Seconds between the sent response and the release: 0..120, default 5."""
    raw = os.getenv(ENV_DELAY) if value is None else value
    try:
        got = float(str(raw).strip())
    except (TypeError, ValueError):
        return DEFAULT_DELAY_S
    if got != got or got < 0.0:          # NaN or negative
        return DEFAULT_DELAY_S
    return min(MAX_DELAY_S, got)


# --------------------------------------------------------------------------- #
# readings                                                                    #
# --------------------------------------------------------------------------- #
def _page_size() -> int:
    try:
        return int(os.sysconf("SC_PAGE_SIZE"))
    except (AttributeError, ValueError, OSError):
        return 4096


def rss_mb(path: str = _STATM, page: Optional[int] = None) -> Optional[float]:
    """Resident size of this process in MB (statm field 2 x page size)."""
    try:
        with open(path, "r", encoding="ascii") as fh:
            fields = fh.read().split()
        pages = int(fields[1])
    except (OSError, IndexError, ValueError):
        return None
    if pages < 0:
        return None
    return round(pages * float(page or _page_size()) / _MB, 1)


def peak_mb(path: str = _STATUS) -> Optional[float]:
    """Highest resident size this process has reached, in MB (VmHWM, kB)."""
    try:
        with open(path, "r", encoding="ascii", errors="replace") as fh:
            for line in fh:
                if line.startswith("VmHWM:"):
                    return round(int(line.split()[1]) / 1024.0, 1)
    except (OSError, IndexError, ValueError):
        return None
    return None


class _Mallinfo2(ctypes.Structure):
    _fields_ = [(name, ctypes.c_size_t) for name in (
        "arena", "ordblks", "smblks", "hblks", "hblkhd",
        "usmblks", "fsmblks", "uordblks", "fordblks", "keepcost")]


_libc_cache: Dict[str, Any] = {}


def _libc() -> Any:
    """glibc, or None. Loaded once; a failed load is remembered as None."""
    if "lib" not in _libc_cache:
        try:
            _libc_cache["lib"] = ctypes.CDLL("libc.so.6")
        except OSError:
            _libc_cache["lib"] = None
    return _libc_cache["lib"]


def heap(lib: Any = None) -> Optional[Dict[str, float]]:
    """The allocator's own account, in MB, or None when it cannot be read.

    used_mb  bytes handed out and not yet freed (uordblks)
    free_mb  bytes freed by the program but still held by the allocator
             (fordblks) - the share malloc_trim can give back
    mmap_mb  bytes in separately mapped large blocks (hblkhd)
    """
    lib = lib if lib is not None else _libc()
    try:
        fn = lib.mallinfo2
        fn.restype = _Mallinfo2
        fn.argtypes = []
        info = fn()
        return {
            "used_mb": round(info.uordblks / _MB, 1),
            "free_mb": round(info.fordblks / _MB, 1),
            "mmap_mb": round(info.hblkhd / _MB, 1),
        }
    except Exception:  # no glibc, or one older than 2.33
        return None


def _blocks() -> Optional[int]:
    try:
        return int(sys.getallocatedblocks())
    except Exception:
        return None


def read(rss: Callable[[], Optional[float]] = rss_mb,
         peak: Callable[[], Optional[float]] = peak_mb,
         heap_of: Callable[[], Optional[Dict[str, float]]] = heap,
         now: Callable[[], float] = time.time) -> Dict[str, Any]:
    """One reading of this process. Never raises; a missing part is None."""
    h = heap_of() or {}
    return {
        "pid": os.getpid(),
        "worker_age_s": round(max(0.0, now() - _STARTED), 1),
        "rss_mb": rss(),
        "peak_mb": peak(),
        "heap_used_mb": h.get("used_mb"),
        "heap_free_mb": h.get("free_mb"),
        "heap_mmap_mb": h.get("mmap_mb"),
        "blocks": _blocks(),
    }


def bump(name: str) -> int:
    """Count an event in this process (a build served); returns the new count."""
    with _lock:
        _counts[name] = _counts.get(name, 0) + 1
        return _counts[name]


# --------------------------------------------------------------------------- #
# release                                                                     #
# --------------------------------------------------------------------------- #
def _trim(lib: Any = None) -> Optional[bool]:
    """malloc_trim(0): True = pages went back, False = none to give, None =
    not available here."""
    lib = lib if lib is not None else _libc()
    try:
        fn = lib.malloc_trim
        fn.restype = ctypes.c_int
        fn.argtypes = [ctypes.c_size_t]
        return bool(fn(0))
    except Exception:
        return None


def release(collect: Callable[[], int] = gc.collect,
            trim: Callable[[], Optional[bool]] = _trim,
            rss: Callable[[], Optional[float]] = rss_mb,
            clock: Callable[[], float] = time.perf_counter,
            now: Callable[[], float] = time.time) -> Dict[str, Any]:
    """Collect, trim, and report what moved. Never raises."""
    before = rss()
    t0 = clock()
    try:
        collected: Optional[int] = int(collect())
    except Exception:
        collected = None
    t1 = clock()
    try:
        trimmed = trim()
    except Exception:
        trimmed = None
    t2 = clock()
    after = rss()
    freed = None
    if before is not None and after is not None:
        freed = round(before - after, 1)
    return {
        "at": round(now(), 1),
        "pid": os.getpid(),
        "collected": collected,
        "gc_ms": round((t1 - t0) * 1000.0, 1),
        "trimmed": trimmed,
        "trim_ms": round((t2 - t1) * 1000.0, 1),
        "before_mb": before,
        "after_mb": after,
        "freed_mb": freed,
    }


def last_release() -> Optional[Dict[str, Any]]:
    """The last release this process ran (a copy), or None."""
    with _lock:
        return dict(_last_release) if _last_release else None


def release_pending() -> bool:
    with _lock:
        return _pending


def _run_release(on_done: Optional[Callable[[Dict[str, Any]], None]],
                 run: Callable[[], Dict[str, Any]]) -> None:
    global _pending, _last_release
    result: Optional[Dict[str, Any]] = None
    try:
        result = run()
    except Exception:
        result = None
    finally:
        with _lock:
            _pending = False
            if result is not None:
                _last_release = dict(result)
    if result is not None and on_done is not None:
        try:
            on_done(dict(result))
        except Exception:
            pass


def schedule_release(delay: Optional[float] = None,
                     on_done: Optional[Callable[[Dict[str, Any]], None]] = None,
                     run: Callable[[], Dict[str, Any]] = release,
                     timer: Callable[..., Any] = threading.Timer) -> bool:
    """Run release() once, `delay` seconds from now, off the request path.

    True when this call scheduled it; False when one is already pending in
    this process or the timer could not start (nothing is left pending).
    """
    global _pending
    wait = delay_s() if delay is None else max(0.0, min(MAX_DELAY_S, float(delay)))
    with _lock:
        if _pending:
            return False
        _pending = True
    try:
        t = timer(wait, _run_release, args=(on_done, run))
        t.daemon = True
        t.start()
        return True
    except Exception:
        with _lock:
            _pending = False
        return False


__all__ = [
    "__version__", "ENV_MODE", "ENV_DELAY", "MODES", "DEFAULT_MODE",
    "DEFAULT_DELAY_S", "MAX_DELAY_S",
    "mode", "delay_s", "rss_mb", "peak_mb", "heap", "read", "bump",
    "release", "last_release", "release_pending", "schedule_release",
]
