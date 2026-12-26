"""Pure successful-price acquisition evidence shared by refresh and audits.

Last Updated is the established retrieval/engine stamp, never quote as-of.
Legacy rows can prove bounded acquisition from that stamp and valid price
provenance; actual quote age stays separately UNKNOWN when not supplied.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import math
import re
from typing import Any, Callable, Iterable, Mapping, Sequence
from core.provider_capabilities import provider_supports_instrument

MAX_CLOCK_SKEW_SECONDS = 900  # Match the decision audit's existing 15 min allowance.
DATA_VALIDITY_VERSION = "1.0.3"
# v1.0.3 (2026-12-26): a price is not stale because its exchange was closed.
#   The engine counts weekdays as sessions, so two closed weekdays in a row tag
#   every name of an exchange price_bar_stale. On 26 December that alone put
#   Global_Markets at 93.8 % (limit 95 %): main page withheld, no daily plan.
#   The CENSUS now counts such a row when that tag, a word of its own, is all
#   that speaks against it, its receipt is a whole one of a successful
#   acquisition without it (status, time, provider and the price's own time, on
#   the tag's day; ChatGPT's review of 10459636), the price was made
#   once that day's session of its own exchange had opened, and no session of
#   that exchange (core/exchange_sessions.py) opened after it and was over by
#   its retrieval. One price of the same exchange, under any of its spellings
#   and also in a row that is not acquired itself, on a later day that the
#   calendar calls closed proves the calendar wrong, and then nobody of that
#   exchange is counted (ChatGPT's review of 7c802854). No calendar, no
#   answer: as before. row_acquisition(), the tag in the row, the limit and
#   every rule that keeps a tagged name out of a ranking are unchanged. The
#   number is disclosed among the reasons as exchange_closed_counted.
#   Rollback: revert this block and _closed_exchange_rows.
# v1.0.2 (2026-10-10): every provider alias and observed market-time alias
# participates in the acquisition verdict. A fresh receipt cannot conceal
# a nonlive primary provider or a contradictory supplier quote instant.
# v1.0.1 (2026-10-07): invalid-warning tokens must start a token. The
#   unanchored v1.0.0 pattern matched 'identity_quarantined' inside the
#   engine's fundamentals-only tag 'fund_identity_quarantined' (data_engine_v2
#   AW-2: display identity stripped from the EODHD fundamentals side channel),
#   so a row whose price was successfully acquired from Yahoo was classed
#   INVALID, under-counting acquisition coverage on the sync stamp and in the
#   full-refresh / decision-surface audits. Every real failure tag in the
#   repo begins a token ('identity_quarantined:...', 'fetch_failed:...'), so
#   the lookbehind only stops the fund_ collision. Not env-gated: the v1.0.0
#   behaviour is a same-day defect with no safe use, and the change can only
#   move a row from INVALID to its true state. Rollback: revert this block.
# Fundamentals-only margin quarantine is retained for its own controls; it
# does not invalidate a successfully acquired price or its provider evidence.
_INVALID_WARNINGS = re.compile(
    r"(?<![a-z0-9_])(?:"
    r"fetch_failed|empty_row_no_provider_data|identity_quarantined|"
    r"kept_last_good|no_data_stub|placeholder_stub|price_unverified_live|"
    r"price_bar_stale|operator_quarantine|pl1_quarantined|"
    r"persist_sanity_quarantined|xprovider_price_conflict)", re.I,
)
_NONLIVE_PROVIDER = re.compile(
    r"fallback_error|placeholder|unavailable|history|snapshot|cache|last_good", re.I,
)
_TOKEN_KEYS = frozenset({
    "acquisition_status", "acquisition_acquired_at", "acquisition_quote_asof",
    "acquisition_provider",
})
_PROVIDER_KEYS = frozenset({"dataprovider", "provider", "datasource", "source", "primaryprovider"})
_QUOTE_TIME_KEYS = frozenset({"pricebarts", "quotetimestamp", "regularmarkettime"})
_WARNING_KEYS = frozenset({"warnings", "warning", "flags", "rowwarnings", "error", "errors", "errormessage"})
_STALE_BAR = re.compile(r"(?:^|(?<=;))\s*price_bar_stale:(\d{4}-\d{2}-\d{2}):\d+s\s*(?=;|$)", re.I)      # a token of its own, never a part of another
_QUOTE_SAID = re.compile(r"(?<![a-z0-9_])acquisition_quote_asof:([^;]+)", re.I)
_SYMBOL_DOMAIN_RE = re.compile(r"^[A-Z0-9^][A-Z0-9.\-=^&/]{0,23}$")


def symbol_domain_ok(value: Any) -> bool:
    return bool(_SYMBOL_DOMAIN_RE.fullmatch(_text(value).upper()))


def _text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def _key(value: Any) -> str:
    return re.sub(r"[^a-z0-9]", "", _text(value).lower())


def _warning_text(value: Any) -> str:
    if isinstance(value,(list,tuple)):
        return "; ".join(_text(item) for item in value)
    return _text(value)


def acquisition_tokens(warnings: Any) -> dict[str, str]:
    """Read semicolon-delimited typed tokens, preserving ISO colons/offsets.

    Conflicting repeated tokens invalidate the proof instead of selecting
    the last token. Direct internal fields are handled by row_acquisition.
    """
    out: dict[str, str] = {}
    for token in _warning_text(warnings).split(";"):
        name, sep, value = token.strip().partition(":")
        name = name.lower()
        if sep and name in _TOKEN_KEYS:
            if name in out and out[name] != value.strip():
                out["acquisition_status"] = "conflict"
                return out
            out[name] = value.strip()
    return out


def precise_utc(value: Any) -> datetime | None:
    """Acquisition evidence must carry an instant and an explicit timezone."""
    try:
        if isinstance(value, datetime):
            stamp = value
        else:
            raw = _text(value)
            if ":" not in raw:
                return None
            stamp = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if stamp.tzinfo is None:
            return None
        return stamp.astimezone(timezone.utc)
    except (ValueError, TypeError, OverflowError):
        return None


def source_quote_instant(value: Any) -> datetime | None:
    """Read supplier market time as precise ISO or epoch seconds/milliseconds.

    EODHD serializes its integer epoch as a digit string; the engine mints
    quote-asof from that same source. Accept that declared supplier encoding,
    retaining strict agreement with the receipt. This parser never supplies
    an acquisition/retrieval time or infers a timezone for an ISO value.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, str) and re.fullmatch(r"[0-9]+", value.strip()):
        try:
            value = float(value.strip())
        except (ValueError, OverflowError):
            return None
    if isinstance(value, (int, float)):
        try:
            if not math.isfinite(value) or value <= 0:
                return None
            return datetime.fromtimestamp(value / 1000 if value > 1e12 else value, timezone.utc)
        except (ValueError, TypeError, OverflowError, OSError):
            return None
    return precise_utc(value)


def retrieval_timestamp(row: Mapping[str, Any]) -> tuple[datetime | None, str]:
    """Read the established retrieval stamp using its declared UTC/Riyadh basis."""
    grouped: dict[str, list[Any]] = {}
    for name,value in row.items():
        grouped.setdefault(_key(name), []).append(value)
    for name,values in grouped.items():
        if name.startswith("lastupdated") and len({_text(value) for value in values}) > 1:
            return None,"none"
    normalized = {_key(name): value for name, value in row.items()}
    for key, tz in (("lastupdatedutc", timezone.utc),
                    ("lastupdatedriyadh", timezone(timedelta(hours=3))),
                    ("lastupdated", timezone(timedelta(hours=3)))):
        raw = normalized.get(key)
        if not _text(raw):
            continue
        try:
            if isinstance(raw, datetime):
                stamp, precision = raw, "datetime"
            elif isinstance(raw, (int, float)) and not isinstance(raw, bool):
                if not math.isfinite(raw) or not 20000 < raw < 80000:
                    continue
                stamp = datetime(1899, 12, 30) + timedelta(days=raw)
                precision = "date" if raw == int(raw) else "datetime"
            else:
                stamp = datetime.fromisoformat(_text(raw).replace("Z", "+00:00"))
                precision = "datetime" if ":" in _text(raw) else "date"
            return (stamp.replace(tzinfo=tz) if stamp.tzinfo is None else stamp).astimezone(timezone.utc), precision
        except (ValueError, TypeError, OverflowError):
            return None, "none"
    return None, "none"


def timestamp_freshness(
    timestamp: datetime | None, now: datetime, *, precision: str = "datetime",
    max_age_seconds: float, clock_skew_seconds: float = MAX_CLOCK_SKEW_SECONDS,
) -> tuple[bool, float | None, str]:
    if timestamp is None or precision != "datetime":
        return False, None, "timestamp_precision_unknown"
    try:
        if (not math.isfinite(max_age_seconds) or max_age_seconds < 0
                or not math.isfinite(clock_skew_seconds) or clock_skew_seconds < 0):
            return False, None, "timestamp_policy_invalid"
        age = (now - timestamp).total_seconds()
    except (TypeError, ValueError, AttributeError):
        return False, None, "timestamp_basis_invalid"
    if age < -clock_skew_seconds:
        return False, age, "timestamp_future"
    if age > max_age_seconds:
        return False, age, "timestamp_stale"
    return True, age, ""


@dataclass(frozen=True)
class CoverageValidity:
    requested: int
    fresh: int | None
    valid: bool
    reasons: tuple[str, ...]

    @property
    def percent(self) -> float | None:
        if (type(self.requested) is not int or self.requested <= 0
                or type(self.fresh) is not int or not 0 <= self.fresh <= self.requested):
            return None
        return float(Decimal(self.fresh) * 100 / Decimal(self.requested))


def coverage_validity(requested: int, fresh: int | None, minimum_percent: Any = 95) -> CoverageValidity:
    reasons: list[str] = []
    try:
        minimum = Decimal(str(minimum_percent))
        if not minimum.is_finite() or not 0 <= minimum <= 100:
            raise ValueError("invalid threshold")
    except (ValueError, InvalidOperation):
        minimum = Decimal(95)
        reasons.append("invalid_threshold")
    if type(requested) is not int or requested <= 0:
        return CoverageValidity(0, None, False, tuple(reasons + ["requested_unknown"]))
    if fresh is None:
        reasons.append("acquisition_unknown")
    elif type(fresh) is not int or not 0 <= fresh <= requested:
        reasons.append("invalid_fresh_count")
    elif Decimal(fresh) * 100 < minimum * requested:
        reasons.append("coverage_below_minimum")
    return CoverageValidity(requested, fresh, not reasons, tuple(reasons))


@dataclass(frozen=True)
class AcquisitionValidity:
    status: str
    reason: str = ""
    acquired_at: datetime | None = None
    quote_asof: datetime | None = None

    @property
    def successful(self) -> bool:
        return self.status == "SUCCESS"


def row_acquisition(row: Mapping[str, Any], now: datetime, max_age_seconds: float) -> AcquisitionValidity:
    """Prove a live successful price acquisition; failures override success tags."""
    grouped: dict[str, list[Any]] = {}
    for name,value in row.items():
        grouped.setdefault(_key(name), []).append(value)
    warning_values = [value for name,values in grouped.items()
                      if name in {"warnings", "warning", "flags", "rowwarnings"} for value in values]
    warning_values += [value for name,values in grouped.items()
                      if name in {"error", "errors", "errormessage"} for value in values]
    warnings = "; ".join(_warning_text(value) for value in warning_values)
    if _INVALID_WARNINGS.search(warnings):
        return AcquisitionValidity("INVALID", "failed_or_quarantined_or_preserved")
    for name, values in grouped.items():
        if name in {"dataprovider", "currentprice", "symbol", "ticker", "lastupdatedutc", "lastupdatedriyadh", "lastupdated"} | {_key(key) for key in _TOKEN_KEYS}:
            if len({_text(value) for value in values}) > 1:
                return AcquisitionValidity("INVALID", "column_alias_conflict")
    normalized = {_key(name): value for name, value in row.items()}
    identity_values={_text(value).upper() for name,values in grouped.items()
                     if name in {"symbol","ticker"} for value in values}
    if len(identity_values)>1:
        return AcquisitionValidity("INVALID", "symbol_alias_conflict")
    symbol = normalized.get("symbol", normalized.get("ticker", ""))
    if _text(symbol) and not symbol_domain_ok(symbol):
        return AcquisitionValidity("INVALID", "symbol_domain_invalid")
    providers = [_text(value) for name,values in grouped.items()
                 if name in _PROVIDER_KEYS for value in values if _text(value)]
    if any(_NONLIVE_PROVIDER.search(value) or value.lower() in {"none", "error", "unknown"} for value in providers):
        return AcquisitionValidity("INVALID", "nonlive_provider")
    if len({_key(value) for value in providers}) > 1:
        return AcquisitionValidity("INVALID", "column_alias_conflict")
    provider = providers[0] if providers else ""
    if provider and (_NONLIVE_PROVIDER.search(provider) or provider.lower() in {"none", "error", "unknown"}):
        return AcquisitionValidity("INVALID", "nonlive_provider")
    try:
        raw_prices = [value for name,values in grouped.items()
                      if name in {"currentprice", "price", "lastprice"} for value in values if _text(value)]
        prices = [float(_text(value).replace(",", "")) if not isinstance(value,bool) else float("nan") for value in raw_prices]
        if not prices or any(not math.isfinite(price) or price <= 0 for price in prices):
            raise ValueError("invalid price")
        if len(set(prices)) > 1:
            return AcquisitionValidity("INVALID", "column_alias_conflict")
    except (TypeError, ValueError):
        return AcquisitionValidity("INVALID", "price_missing_or_invalid")
    if not provider:
        return AcquisitionValidity("UNKNOWN", "provider_unknown")
    if _text(symbol) and not provider_supports_instrument(provider.lower(),_text(symbol)):
        return AcquisitionValidity("INVALID", "provider_instrument_unsupported")
    tokens = acquisition_tokens(warnings)
    for name in _TOKEN_KEYS:
        if _key(name) in normalized:
            value = _text(normalized[_key(name)])
            if name in tokens and tokens[name] != value:
                return AcquisitionValidity("INVALID", "acquisition_proof_conflict")
            tokens[name] = value
    status = tokens.get("acquisition_status", "").lower()
    if status in {"preserved", "unavailable", "failed", "conflict"}:
        return AcquisitionValidity("INVALID", "acquisition_" + status)
    if status and status != "success":
        return AcquisitionValidity("UNKNOWN", "acquisition_proof_missing")
    source = tokens.get("acquisition_provider", "")
    if status == "success" and not source:
        return AcquisitionValidity("UNKNOWN", "acquisition_provider_unknown")
    if _NONLIVE_PROVIDER.search(source) or source.lower() in {"none", "error", "unknown"}:
        return AcquisitionValidity("INVALID", "acquisition_provider_invalid")
    if source and _key(source) != _key(provider):
        return AcquisitionValidity("INVALID", "acquisition_provider_conflict")
    if status == "success":
        acquired = precise_utc(tokens.get("acquisition_acquired_at"))
        precision = "datetime" if acquired is not None else "none"
    else:
        acquired, precision = retrieval_timestamp(row)
    quote = precise_utc(tokens.get("acquisition_quote_asof"))
    source_quotes = []
    for name, values in grouped.items():
        if name not in _QUOTE_TIME_KEYS:
            continue
        for value in values:
            if value in (None, ""):
                continue
            stamp = source_quote_instant(value)
            if stamp is None:
                return AcquisitionValidity("INVALID", "quote_timestamp_invalid", acquired, quote)
            source_quotes.append(stamp)
    if (len(set(source_quotes)) > 1
            or (quote is not None and any(stamp != quote for stamp in source_quotes))):
        return AcquisitionValidity("INVALID", "quote_timestamp_conflict", acquired, quote)
    if acquired is None or precision != "datetime":
        return AcquisitionValidity("UNKNOWN", "acquisition_time_unknown", acquired, quote)
    ok, _age, reason = timestamp_freshness(acquired, now, max_age_seconds=max_age_seconds)
    if not ok:
        return AcquisitionValidity("INVALID", "acquired_" + reason, acquired, quote)
    # Quote age is separate evidence; absent quote-asof cannot be inferred
    # from retrieval. Existing explicit stale/unverified guards remain binding.
    if quote is not None and quote > acquired + timedelta(seconds=MAX_CLOCK_SKEW_SECONDS):
        return AcquisitionValidity("INVALID", "quote_after_acquisition", acquired, quote)
    return AcquisitionValidity("SUCCESS", "", acquired, quote)


def _receipt(row: Mapping[str, Any]) -> dict[str, str]:
    """The acquisition receipt of a row: the tokens of its warning cells and the direct fields, as row_acquisition() reads them."""
    said = acquisition_tokens("; ".join(_warning_text(value) for name, value in row.items() if _key(name) in _WARNING_KEYS))
    said.update({token: _text(value) for token in _TOKEN_KEYS for name, value in row.items() if _key(name) == _key(token)})
    return said


def _but_for_bar_age(row: Mapping[str, Any], now: datetime, max_age_seconds: float) -> AcquisitionValidity | None:
    """The row's verdict without its one price_bar_stale:<day>:<N>s tag; None unless that is SUCCESS for a price of that day,
    by a whole receipt: the older stamp of the sheet, which an ordinary row may be judged by, says no hour of retrieval here."""
    days: list[str] = []
    rest = dict(row)
    for name, value in row.items():
        if _key(name) in _WARNING_KEYS:
            text = _warning_text(value)
            days += _STALE_BAR.findall(text)
            rest[name] = _STALE_BAR.sub("", text)
    said = _receipt(rest)
    if len(days) != 1 or not all(said.get(token) for token in _TOKEN_KEYS) or said["acquisition_status"].lower() != "success":
        return None
    verdict = row_acquisition(rest, now, max_age_seconds)
    quote = verdict.quote_asof
    return verdict if verdict.successful and quote is not None and quote.date().isoformat() == days[0] else None


def _quote_times(row: Mapping[str, Any], now: datetime) -> list[datetime]:
    """Every time of a price that the row states, whatever became of the row since: a price that is kept from an earlier run, or
    beside a fault, was made at its hour all the same. It speaks of the exchange and not of the row's own acquisition."""
    text = "; ".join(_warning_text(value) for name, value in row.items() if _key(name) in _WARNING_KEYS)
    times = [precise_utc(said) for said in _QUOTE_SAID.findall(text)]
    times += [precise_utc(value) for name, value in row.items() if _key(name) == "acquisitionquoteasof"]
    times += [source_quote_instant(value) for name, value in row.items() if _key(name) in _QUOTE_TIME_KEYS]
    return [at for at in times if at is not None and at <= now + timedelta(seconds=MAX_CLOCK_SKEW_SECONDS)]


def _closed_exchange_rows(behind: Sequence[tuple[str, int, AcquisitionValidity]],
                          prices: Iterable[tuple[str, Sequence[datetime]]]) -> list[tuple[str, int, AcquisitionValidity]]:
    """The rows of `behind` that carry the newest price of an exchange that has held no session since (1.0.3). prices: the times
    of every row's prices (_quote_times), the evidence against a calendar."""
    if not behind:
        return []
    from core.exchange_sessions import market_day, venue_of
    kept = []
    for symbol, place, verdict in behind:
        at = market_day(symbol, verdict.quote_asof, verdict.acquired_at)
        if at is not None and at.opened and at.held == 0:
            kept.append((symbol, place, verdict, at))
    venues = {at.venue for *_row, at in kept}
    off: dict[str, Any] = {}                         # the newest price made on a day that its calendar calls closed
    for symbol, times in prices if venues else ():
        if venue_of(symbol) not in venues:
            continue
        for quote in times:
            at = market_day(symbol, quote, quote)
            if at is not None and not at.session:
                off[at.venue] = max(at.day, off.get(at.venue, at.day))
    return [(symbol, place, verdict) for symbol, place, verdict, at in kept if at.venue not in off or off[at.venue] < at.day]


@dataclass
class AcquisitionCensus:
    requested: set[str] = field(default_factory=set)
    returned: set[str] = field(default_factory=set)
    successful: set[str] = field(default_factory=set)
    unknown: set[str] = field(default_factory=set)
    invalid: set[str] = field(default_factory=set)
    reasons: dict[str, str] = field(default_factory=dict)
    duplicates: set[str] = field(default_factory=set)
    timestamp_fresh: set[str] = field(default_factory=set)
    quote_asof_known: set[str] = field(default_factory=set)
    exchange_closed: set[str] = field(default_factory=set)          # 1.0.3: successful, for no session was held since

    @property
    def reason_counts(self) -> dict[str, int]:
        counts = Counter(self.reasons.values())
        if self.exchange_closed & self.successful:
            counts["exchange_closed_counted"] = len(self.exchange_closed & self.successful)
        return dict(sorted(counts.items()))


def acquisition_census(
    headers: Sequence[Any], rows: Iterable[Sequence[Any]], *, now: datetime,
    max_age_seconds: float, requested: Iterable[str] | None = None,
    symbol_key: Callable[[Any], str] = lambda value: _text(value).upper(),
) -> AcquisitionCensus:
    """Count identities once; conflicting failed duplicate cannot be hidden."""
    out = AcquisitionCensus()
    indexes = {_key(name): i for i, name in enumerate(headers)}
    symbol_indexes = [i for i,name in enumerate(headers) if _key(name) in {"symbol","ticker"}]
    si = symbol_indexes[0] if symbol_indexes else -1
    out.requested = {symbol_key(symbol) for symbol in requested or () if _text(symbol)}
    if si < 0:
        return out
    evidence: dict[str, list[AcquisitionValidity]] = {}
    behind: list[tuple[str, int, AcquisitionValidity]] = []
    prices: list[tuple[str, list[datetime]]] = []
    for row in rows:
        if si >= len(row) or not _text(row[si]):
            continue
        symbol = symbol_key(row[si])
        identities = {symbol_key(row[i]) for i in symbol_indexes if i<len(row) and _text(row[i])}
        identity_conflict = len(identities)>1
        if identity_conflict and requested is not None:
            matching = sorted(identities & out.requested)
            if matching:
                symbol = matching[0]
        mapped: dict[str, Any] = {}
        # Preserve even identical duplicate headers for conservative alias
        # checking; an ordinary dict would hide the earlier cell.
        for i,name in enumerate(headers):
            label=str(name)
            while label in mapped:
                label += " "
            mapped[label]=row[i] if i<len(row) else None
        if not identity_conflict:                    # 1.0.3: every row on the page speaks of its exchange, asked for or not
            prices.append((symbol, _quote_times(mapped, now)))
        if requested is not None and symbol not in out.requested:
            continue
        out.returned.add(symbol)
        verdict = (AcquisitionValidity("INVALID","symbol_alias_conflict") if identity_conflict
                   else row_acquisition(mapped, now, max_age_seconds))
        evidence.setdefault(symbol, []).append(verdict)
        if verdict.status == "INVALID" and not identity_conflict:
            other = _but_for_bar_age(mapped, now, max_age_seconds)
            if other is not None:
                behind.append((symbol, len(evidence[symbol]) - 1, other))
        stamp, precision = retrieval_timestamp(mapped)
        if timestamp_freshness(stamp, now, precision=precision, max_age_seconds=max_age_seconds)[0]:
            out.timestamp_fresh.add(symbol)
        if verdict.quote_asof is not None:
            out.quote_asof_known.add(symbol)
    for symbol, place, verdict in _closed_exchange_rows(behind, prices):
        evidence[symbol][place] = verdict
        out.exchange_closed.add(symbol)
        out.quote_asof_known.add(symbol)
    if requested is None:
        out.requested = set(out.returned)
    for symbol, verdicts in evidence.items():
        if len(verdicts) > 1:
            out.duplicates.add(symbol)
        failed = next((verdict for verdict in verdicts if verdict.status=="INVALID"),None)
        failed = failed or next((verdict for verdict in verdicts if not verdict.successful), None)
        if failed is None:
            out.successful.add(symbol)
        else:
            (out.unknown if failed.status == "UNKNOWN" else out.invalid).add(symbol)
            out.reasons[symbol] = failed.reason
    for symbol in out.requested - out.returned:
        out.invalid.add(symbol)
        out.reasons[symbol] = "response_missing"
    return out
