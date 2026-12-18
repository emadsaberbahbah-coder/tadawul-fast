#!/usr/bin/env python3
# scripts/research_catalyst_detect.py
"""
================================================================================
TFB Research Catalyst Detect - v1.0.0 (catalyst programme, path 2: the abnormal-mover screen's core)
================================================================================
WHY: config/research_catalysts_v1.json 1.0.0 (frozen; SHA-256 pinned below) defines the screen exactly - its
  sessions, return, excess return, z, relative volume, three-session return, tiers, eligibility, and C2: every
  threshold evaluated on its own with the metrics available, every unavailable metric kept with its reason. This
  module is that definition as pure functions, so the screen is independently executable (C2) and testable without
  any data source. The runner that binds the names list (C3), reads the forward bulk tables (C1) and writes the
  triggers (C4) is a later build; it calls `screen` and nothing else decides.
WHAT (all from the conventions' "detection" block):
  sessions   the dates on which SPY has a bar as stored; t-1 is the research session before t.
  r          close(t)/close(t-1) - 1 on two consecutive sessions, both with a valid traded close, adjusted only by
             VERIFIED corporate actions between them; an unverified action between them makes r unavailable.
  e          r - r_SPY on the same session.
  z          (e(t) - mean)/sd over the FIXED 63 preceding sessions (t-63 .. t-1) where both the security and SPY
             have r; sd the sample deviation (ddof=1); at least 50 observations; never extended backwards; a zero
             sd makes z unavailable.
  rv         volume(t)/median(volume) over the FIXED 20 preceding sessions (t-20 .. t-1) with a valid bar, at least
             15, volumes made comparable with VERIFIED splits; never extended; a missing or zero median makes rv
             unavailable.
  r3         close(t)/close(t-3) - 1 over three consecutive sessions with valid traded closes (t-3, t-2, t-1, t),
             adjusted only by verified actions.
  tiers      critical |r| >= 10% or |z| >= 4; high (|r| >= 5% and |z| >= 3) or (|z| >= 2.5 and rv >= 2);
             investigate |r3| >= 15%; volume_anomaly rv >= 5. Each is evaluated alone; every one that applies is
             kept (C2).
  eligible   a valid traded close on t and t-1 and close(t-1) >= 1.00 USD; a name failing this is recorded with its
             reason, never dropped.
EXACT: closes and volumes enter as decimal text and are held as fractions, so every comparison with a threshold is
  exact - z against 4, 3 and 2.5 is compared through its square against the variance, never through a rounded root.
  The values reported (r, e, z, rv, r3) are decimal text rounded for reading only; the tiers never use them.
A VALID BAR: a close above zero (a traded close); for volume, a volume above zero as well (the research convention).
CORPORATE ACTIONS: each is {date, kind, price_factor, verified}: price_factor multiplies every price BEFORE date to
  make it comparable with prices on and after it (a 2-for-1 split: 1/2; a 3-for-1 split: exactly Fraction(1, 3) -
  decimal text, an int or an exact Fraction, never a float). An action dated in (a, b] lies between sessions a and b.
  The kind is one of ACTION_KINDS (split, dividend, unknown); anything else stops. Volume uses only verified splits
  (volume x 1/price_factor before the split); an unverified split or any unknown action in the window withholds rv.
  Dates are ASCII YYYY-MM-DD naming a real day. Revised before merge on ChatGPT's review of 66e904c2 (D1, D2).
DECIDES NOTHING: no score, rank, recommendation, order or holding reads this; no return is measured on a trigger.
  December 2026 fixtures are never part of its tests (conventions, "fixtures").
Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import math
import re
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

__version__ = "1.0.0"

ROOT = Path(__file__).resolve().parents[1]
CONVENTIONS_PATH = ROOT / "config" / "research_catalysts_v1.json"
CONVENTIONS_SHA256 = "2488283627ace4603ad3c622e19df4eccb17cdf2b0bb0cbe990937dfcd1a6733"

Z_WINDOW, Z_MIN = 63, 50
RV_WINDOW, RV_MIN = 20, 15
MIN_PRICE = Fraction(1)
R_CRITICAL, R_HIGH, R3_INVESTIGATE = Fraction(1, 10), Fraction(1, 20), Fraction(15, 100)
Z_CRITICAL, Z_HIGH, Z_HIGH_VOL = Fraction(4), Fraction(3), Fraction(5, 2)
RV_HIGH, RV_ANOMALY = Fraction(2), Fraction(5)
TIERS = ("critical", "high", "investigate", "volume_anomaly")
ACTION_KINDS = ("split", "dividend", "unknown")   # D2: closed; "unknown" is an action whose nature is not established
VOLUME_KINDS = ("split", "unknown")     # the actions that can change what a share is; dividends do not
_DAY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_NUM = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")


class Stop(RuntimeError):
    """A condition this module does not continue past."""


def check_conventions(path: Path = CONVENTIONS_PATH) -> str:
    try:
        got = hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        raise Stop("the catalyst conventions are missing") from None
    if got != CONVENTIONS_SHA256:
        raise Stop("the catalyst conventions are not the frozen 1.0.0")
    return got


def exact(v: Any) -> Optional[Fraction]:
    """Decimal text, an int or an exact Fraction (review of 66e904c2, D1: a verified 3-for-1 split is exactly 1/3,
    which no decimal text can carry) as an exact fraction; None, a bool, a float or anything else is not accepted -
    a float has already lost the text it came from."""
    if v is None:
        return None
    if isinstance(v, bool) or isinstance(v, float):
        raise Stop("a price or volume must arrive as decimal text, never as a float")
    if isinstance(v, Fraction):
        return v
    if isinstance(v, int):
        return Fraction(v)
    if isinstance(v, (str, Decimal)) and _NUM.fullmatch(str(v).strip()):
        try:
            return Fraction(Decimal(str(v).strip()))
        except (InvalidOperation, ValueError):
            pass
    raise Stop("a price or volume is not decimal text")


def _close(bar: Optional[Dict[str, Any]]) -> Optional[Fraction]:
    c = exact((bar or {}).get("close"))
    return c if c is not None and c > 0 else None


def _volume(bar: Optional[Dict[str, Any]]) -> Optional[Fraction]:
    if _close(bar) is None:
        return None
    v = exact((bar or {}).get("volume"))
    return v if v is not None and v > 0 else None


def _real_day(v: Any) -> bool:
    if not (isinstance(v, str) and _DAY.fullmatch(v)):
        return False
    try:
        _dt.date.fromisoformat(v)
    except ValueError:
        return False
    return True


def check_actions(actions: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """D2: a closed vocabulary - an action whose kind is not one of ACTION_KINDS stops; a date must be a real day."""
    out = []
    for a in actions:
        if not _real_day(a.get("date")) or not isinstance(a.get("verified"), bool) \
                or a.get("kind") not in ACTION_KINDS:
            raise Stop("a corporate action needs a real date, a known kind and a verified flag")
        f = exact(a.get("price_factor")) if a["verified"] else None
        if a["verified"] and (f is None or f <= 0):
            raise Stop("a verified corporate action needs a positive price factor")
        out.append(dict(a, factor=f))
    return out


def between(actions: Sequence[Dict[str, Any]], a: str, b: str) -> Tuple[Optional[Fraction], Optional[str]]:
    """The product of the price factors of the actions dated in (a, b], or a reason it cannot be had."""
    f = Fraction(1)
    for x in actions:
        if a < x["date"] <= b:
            if not x["verified"]:
                return None, "unresolved corporate action"
            f *= x["factor"]
    return f, None


def ret(bars: Dict[str, Dict[str, Any]], actions: Sequence[Dict[str, Any]], a: str, b: str
        ) -> Tuple[Optional[Fraction], Optional[str]]:
    ca, cb = _close(bars.get(a)), _close(bars.get(b))
    if ca is None or cb is None:
        return None, "no valid traded close"
    f, why = between(actions, a, b)
    if f is None:
        return None, why
    return cb / (ca * f) - 1, None


def _median(xs: List[Fraction]) -> Fraction:
    s = sorted(xs)
    n = len(s)
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2


def _text(x: Optional[Fraction], places: int = 6) -> Optional[str]:
    if x is None:
        return None
    q = Decimal(x.numerator) / Decimal(x.denominator)
    return str(q.quantize(Decimal(1).scaleb(-places)))


def screen(t: str, sessions: Sequence[str], bars: Dict[str, Dict[str, Any]], actions: Sequence[Dict[str, Any]],
           spy: Dict[str, Dict[str, Any]], spy_actions: Sequence[Dict[str, Any]] = ()) -> Dict[str, Any]:
    """One security on one session: {eligible, reason, metrics, unavailable, tiers, flags}."""
    if not all(_real_day(s) for s in sessions) or list(sessions) != sorted(set(sessions)):
        raise Stop("the research sessions must be distinct, ordered dates")
    pos = {s: i for i, s in enumerate(sessions)}
    if t not in pos:
        raise Stop("the session screened is not a research session")
    acts, sacts = check_actions(actions), check_actions(spy_actions)
    i = pos[t]
    out: Dict[str, Any] = {"session": t, "eligible": False, "reason": None, "metrics": {}, "unavailable": {},
                           "tiers": [], "observations": {}}
    if i == 0:
        out["reason"] = "no previous research session"
        return out
    prev = sessions[i - 1]
    c_t, c_p = _close(bars.get(t)), _close(bars.get(prev))
    if c_t is None or c_p is None:
        out["reason"] = "no valid traded close on t and t-1"
        return out
    if c_p < MIN_PRICE:
        out["reason"] = "close(t-1) below 1.00"
        return out
    out["eligible"] = True
    m, un = out["metrics"], out["unavailable"]

    r, why = ret(bars, acts, prev, t)
    if r is None:
        un["r"] = why
    rs, why_s = ret(spy, sacts, prev, t)
    e = None
    if r is not None and rs is None:
        un["e"] = "SPY: " + str(why_s)
    elif r is not None:
        e = r - rs
    elif "r" in un:
        un["e"] = "r unavailable"

    z_sq_ok = None
    if e is None:
        un["z"] = "e unavailable"
    elif i < Z_WINDOW:
        un["z"] = "fewer than 63 preceding research sessions"
    else:
        xs = []
        for k in range(i - Z_WINDOW, i):
            a, b = sessions[k - 1] if k else None, sessions[k]
            if a is None:
                continue
            rk, _ = ret(bars, acts, a, b)
            sk, _ = ret(spy, sacts, a, b)
            if rk is not None and sk is not None:
                xs.append(rk - sk)
        out["observations"]["z"] = len(xs)
        if len(xs) < Z_MIN:
            un["z"] = "fewer than 50 observations in the window"
        else:
            mean = sum(xs, Fraction(0)) / len(xs)
            var = sum(((x - mean) ** 2 for x in xs), Fraction(0)) / (len(xs) - 1)
            if var == 0:
                un["z"] = "zero standard deviation"
            else:
                dev = e - mean
                z_sq_ok = (dev, var)
                m["z"] = f"{float(dev) / math.sqrt(float(var)):.4f}"      # for reading only

    rv = None
    v_t = _volume(bars.get(t))
    if v_t is None:
        un["rv"] = "no valid volume on t"
    elif i < RV_WINDOW:
        un["rv"] = "fewer than 20 preceding research sessions"
    else:
        vols, broken = [], False
        for k in range(i - RV_WINDOW, i):
            s = sessions[k]
            v = _volume(bars.get(s))
            if v is None:
                continue
            f = Fraction(1)
            for x in acts:
                if not s < x["date"] <= t or x["kind"] not in VOLUME_KINDS:
                    continue
                if not x["verified"] or x["kind"] == "unknown":
                    broken = True              # an unverified split, or any unknown action: comparability unproven
                else:
                    f *= x["factor"]           # a verified split, exactly
            vols.append(v / f)                                   # before a 2-for-1 split: twice the shares
        out["observations"]["rv"] = len(vols)
        if broken:
            un["rv"] = "unresolved split or unknown action in the window"
        elif len(vols) < RV_MIN:
            un["rv"] = "fewer than 15 valid bars in the window"
        else:
            med = _median(vols)
            if med == 0:
                un["rv"] = "zero median"
            else:
                rv = v_t / med

    r3, why3 = None, None
    if i < 3:
        why3 = "fewer than 3 preceding research sessions"
    elif any(_close(bars.get(sessions[k])) is None for k in range(i - 3, i + 1)):
        why3 = "no valid traded close on every session t-3 .. t"
    else:
        r3, why3 = ret(bars, acts, sessions[i - 3], t)
    if r3 is None:
        un["r3"] = why3

    m.update({k: v for k, v in (("r", _text(r)), ("e", _text(e)), ("rv", _text(rv, 4)), ("r3", _text(r3)))
              if v is not None})

    def z_at_least(level: Fraction) -> bool:
        if z_sq_ok is None:
            return False
        dev, var = z_sq_ok
        return dev * dev >= level * level * var          # |z| >= level, exactly
    tiers = []
    if (r is not None and abs(r) >= R_CRITICAL) or z_at_least(Z_CRITICAL):
        tiers.append("critical")
    if (r is not None and abs(r) >= R_HIGH and z_at_least(Z_HIGH)) or \
            (z_at_least(Z_HIGH_VOL) and rv is not None and rv >= RV_HIGH):
        tiers.append("high")
    if r3 is not None and abs(r3) >= R3_INVESTIGATE:
        tiers.append("investigate")
    if rv is not None and rv >= RV_ANOMALY:
        tiers.append("volume_anomaly")
    out["tiers"] = tiers
    return out
