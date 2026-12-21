#!/usr/bin/env python3
# core/producer_receipt.py
"""
================================================================================
TFB Producer Receipt - v1.0.0 (score v6 producer observability, PR1, default off)
================================================================================
v1.0.0 (19 Dec 2026) - NEW. WHY: the frozen acceptance contract
docs/evidence/TFB_v6_Producer_Observability_Acceptance_Contract_v1_2026-12-19.md
(SHA-256 0942755a...; owner approval 19 Dec 2026 13:38 Riyadh) asks every
published market-page row to be provable for research: which worker scored it,
with which code and settings, on which inputs, and what the route delivered.
This module is the producer side of that evidence (contract sections 2, 3, 5
and 7). It decides nothing: no row, score, rank, page or trade depends on it.

WHAT. A caller of POST /v1/analysis/sheet-rows may opt in with two request
headers:
    X-TFB-Producer-Receipt: v1
    X-TFB-Receipt-Context: base64url(canonical JSON), at most 4 KiB, carrying
        v, run_id, run_attempt, workflow_head, writer_leg, recovery_cycle, page,
        request_sha256 (SHA-256 of the canonical request body), batch_ordinal,
        transport_attempt, client_nonce, client_time_utc.
With TFB_PRODUCER_RECEIPTS=on, a signing key (TFB_PRODUCER_RECEIPT_KEY, at
least 32 bytes, created by the owner; never logged, never returned) and a key
id (TFB_PRODUCER_RECEIPT_KEY_ID), the route returns its usual response plus
meta.producer_receipt (the signed receipt) and meta.producer_receipt_status.
An opt-in without a usable flag, key or context gets only the status
(disabled, no_key, unsupported_version, context_invalid); a failure while the
receipt is built gets failed:<class> or oversize. A caller without the header
gets the response byte for byte as before: the route reads one header and
takes its old path.

The receipt (schema tfb.v6.producer_receipt.v1) holds, under one HMAC-SHA256
signature over its canonical form:
    context     the caller's context as received and verified
    request     the server's own request digest, page, request id, shape
    batch       UTC start and finish (microseconds)
    e1          worker identity: RENDER_* deployment ids, pid, boot time, a
                per-process random worker token, continuity over the batch
    e2          the scorer as loaded (version, SHA-256, git blob id, baseline
                flag against 5.12.0 / 167307a7), the effective configuration
                (an explicit allowlist of non-secret settings with their raw
                values and the scorer's and engine's own resolved readings) and
                the source manifest (SHA-256 of each module on the path)
    selection   dispatch, best_source, preferred_order, status (from meta)
    output      digests of the delivered envelope, headers, keys, rows_matrix
                and row_objects (or the compact contract and rows), the row
                count, and whether every row object agrees with its matrix row
    rows        each published row: ordinal, symbol, digest of its cells, E3 as
                published, its scoring and cache events, a classification
    events      every scoring, cache-hit, single-flight join and snapshot event
                the engine reported for this request, in order
    evidence    zlib+base64 of the canonical map of scorer input records and
                scorer output patches, keyed by their digests (replayable)
    coverage    counts per classification; scorer_verifiable is TRUE only when
                every published row is scored_here or cached_stamped by the
                registered scorer and configuration, with no conflict
The producer never sets scorer_verified: B1.1 (PR3) decides it from stored
receipts. common_vintage_verified is not computed here (PR1b / B2).

ENGINE HOOKS (core/data_engine_v2.py) read current(), one ContextVar read; it
is set only for an opted-in request and reset when the request ends. Each
published row's score is resolved uniquely (identity-test amendment A5): its
scored fields must equal exactly one item of authenticated evidence, either a
scoring event of this request (the fields as written after scoring, selected
by settlement's recorded publication choice) or, for a cached or joined row,
the provenance stamp bound to the cache-entry generation actually returned.
The optional stamps (TFB_PRODUCER_PROVENANCE=on, separate research flag,
default off) live in a bounded side table keyed by cache key and generation
(at most 60,000 entries, twice the cache window); nothing is ever written into
a row. The receipt binds the complete effective request (A11); a credential in
the query string or body, or a key outside the allowlist, gets status only.

FAILURE never reaches the route: every entry point catches, counts the failure
class in a module counter and logs the class only (never content, never the
key, never the context). Research qualification fails closed on a missing,
failed or unverifiable receipt.

verify() is the reference verifier used by the registered tests, and later by
the sync transport (PR2) and B1.1 (PR3).

Nothing in this module runs unless a request opts in or the provenance flag is
on: no work at import beyond constants.
================================================================================
"""
from __future__ import annotations

import asyncio
import base64
import binascii
import codecs
import contextvars
import hashlib
import heapq
import hmac
import importlib.util
import inspect
import itertools
import json
import reprlib
import logging
import math
import os
import re
import secrets
import sys
import threading
import time
import types
import weakref
import zlib
from collections import OrderedDict
from collections.abc import Mapping as _ABC_MAPPING     # the class itself (typing.Mapping is only an alias)
from dataclasses import dataclass, field
from dataclasses import replace as _dc_replace
from datetime import date, datetime, timedelta, timezone

try:
    from zoneinfo import ZoneInfo as _ZONEINFO
except Exception:  # pragma: no cover - Python 3.9+ always has it
    _ZONEINFO = None
from decimal import Decimal
from enum import Enum
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

__version__ = "1.0.0"
PRODUCER_RECEIPT_VERSION = __version__

logger = logging.getLogger("core.producer_receipt")

# --------------------------------------------------------------------------
# Constants
# --------------------------------------------------------------------------
RECEIPT_SCHEMA = "tfb.v6.producer_receipt.v1"
STAMP_SCHEMA = 1
CONTEXT_VERSION = "1"

ASK_HEADER = "x-tfb-producer-receipt"
ASK_VALUE = "v1"
WITNESS_VALUE = "witness"                       # the T2 rehearsal's cache witness (registered; served later)
CONTEXT_HEADER = "x-tfb-receipt-context"

FLAG_ENV = "TFB_PRODUCER_RECEIPTS"
KEY_ENV = "TFB_PRODUCER_RECEIPT_KEY"            # secret: read per request, never stored in a receipt or a log
KEY_ID_ENV = "TFB_PRODUCER_RECEIPT_KEY_ID"
PROVENANCE_ENV = "TFB_PRODUCER_PROVENANCE"

STATUS_OK = "ok"
STATUS_DISABLED = "disabled"
STATUS_NO_KEY = "no_key"
STATUS_UNSUPPORTED = "unsupported_version"
STATUS_CONTEXT_INVALID = "context_invalid"
STATUS_OVERSIZE = "oversize"
# Not qualifying: status only, business payload unchanged (identity-test amendment A1 and A11).
STATUS_EMERGENCY_FALLBACK = "not_qualifying:emergency_fallback"
STATUS_CREDENTIAL_IN_QUERY = "not_qualifying:credential_in_query"
STATUS_QUERY_KEY = "not_qualifying:unsupported_query_key"
STATUS_QUERY_REPEATED = "not_qualifying:repeated_query_key"
STATUS_REQUEST_KEY = "not_qualifying:unsupported_request_key"
STATUS_CREDENTIAL_IN_BODY = "not_qualifying:credential_in_body"
STATUS_REQUEST_VALUE = "not_qualifying:unrepresentable_request_value"

META_RECEIPT = "producer_receipt"
META_STATUS = "producer_receipt_status"

MIN_KEY_BYTES = 32
MAX_CONTEXT_BYTES = 4096
MAX_RECEIPT_BYTES = 512 * 1024                  # amendment 1, M3
MAX_STAMP_BYTES = 2048                          # amendment 1, M2
MAX_EVENTS = 4000
MAX_EVIDENCE_RAW_BYTES = 6 * 1024 * 1024        # uncompressed scorer inputs + outputs per batch
MAX_RECORD_RAW_BYTES = 1024 * 1024              # one evidence record; a larger one is not kept (M1)
# compressed evidence any receipt could carry (base64 of it within MAX_RECEIPT_BYTES); beyond it the receipt is
# certain to be oversize and no evidence is held (M1)
MAX_PACKED_EVIDENCE_BYTES = (MAX_RECEIPT_BYTES * 3) // 4
MAX_EVIDENCE_DECODED_BYTES = 16 * 1024 * 1024   # verifier's decompression ceiling
MAX_ENCODE_DEPTH = 16
MAX_KEY_CONVERSIONS = 4096                      # mapping keys that are not strings, per mapping (M1)
MAX_STREAMED_KEYS = 262144                      # entries of one mapping encoded in sorted order (M1: the sorted
                                                # name list is its one copy, about 2 MiB at this bound)
MAX_SET_MEMBER_BYTES = 256 * 1024               # a set member's estimated encoding (larger: set refused, M1)
MAX_SUPPLY_SNAPSHOTS = 4096                     # served or derived rows held while a request runs
MAX_SUPPLY_PER_SYMBOL = 16
MAX_LINEAGE_SERVES = 64                         # serves one held row may name; more is denied (M1)
MAX_WARNING_PARTS = 40
MAX_TEXT = 400

BASELINE_SCORER_VERSION = "5.12.0"
BASELINE_SCORER_COMMIT = "167307a7bf9a14ecbd9296a7e38221f14d6bde80"
BASELINE_SCORER_SHA256 = "e16cd6ebaa348e56fe88c12d898f3226ed00bb57dd70abd73569e6dd7f6e5b35"
BASELINE_SCORER_GIT_BLOB = "58733799161a9a9a48c5378194750ff3110f6170"
# The registered monthly weights (contract section 3), as core.scoring's factor map names them; any other factor
# in the map (technical, flow) must weigh 0.
REGISTERED_MONTHLY_WEIGHTS = {"valuation_score": 0.30, "momentum_score": 0.20, "quality_score": 0.20,
                              "growth_score": 0.15, "opportunity_score": 0.15}
# Patch fields the scorer stamps with the wall clock: kept in the evidence, left out of the replay digest.
OUTPUT_CLOCK_FIELDS = ("scoring_updated_utc", "scoring_updated_riyadh")

CLASSIFICATIONS = ("scored_here", "cached_stamped", "cached_unstamped", "substitute_scorer", "fallback_row",
                   "unresolved", "unscored", "no_event")
# The published fields a row's score is resolved by (identity-test amendment A5).
SCORED_FIELDS: Tuple[str, ...] = ("overall_score", "overall_score_raw", "overall_penalty_factor",
                                  "scoring_schema_version", "scoring_recommendation_source")
# The published fields that bind a row to the candidate its evidence scored (A5): a published row whose
# price differs from the price its evidence recorded was not produced by that evidence.
IDENTITY_FIELDS: Tuple[str, ...] = ("current_price",)
# Settlement publication choices, recorded where the engine's settlement returns the row (A5, S7).
CHOICE_PASS1 = "pass1"
CHOICE_SETTLED = "settled"
CHOICE_HOLDBACK = "holdback"
CHOICE_UNRESOLVED = "unresolved_publish"
# Provenance side table (design 8.1): entries live twice the scored-row cache window, at most this many.
MAX_SIDE_TABLE_ENTRIES = 60_000
MAX_PENDING_STAMPS_PER_TASK = 256
FALLBACK_DISPATCHES = frozenset({
    "analysis_wrapper_fail_soft", "analysis_wrapper_fail_soft_nonempty",
    "analysis_sheet_rows_emergency_fallback", "schema_only",
})
FALLBACK_PROVIDERS = frozenset({"fallback_error", "placeholder_no_live_data"})

# The effective request (identity-test amendment A11): every key the route or the sync uses. A merged key or a
# decoded query key outside this list makes the request not qualifying; a new key needs an approved amendment.
REQUEST_ALLOWLIST = frozenset({
    # page aliases
    "sheet", "page", "sheet_name", "sheetName", "page_name", "pageName", "worksheet", "name", "tab",
    # symbol aliases
    "symbols", "tickers", "tickers_list", "selected_symbols", "selected_tickers", "direct_symbols", "symbol",
    "ticker", "code", "requested_symbol",
    # keys the sync sends today
    "refresh", "include_meta", "request_id",
    # paging, criteria and shape
    "limit", "offset", "top_n", "include_matrix", "risk_level", "risk_profile", "confidence_level",
    "investment_period_days", "horizon_days", "min_expected_roi", "min_roi", "min_confidence", "schema_only",
    "headers_only", "mode", "response_shape",
})
# Credential names: never bound, hashed or echoed. In the query string or the body they disqualify the request.
CREDENTIAL_KEYS = frozenset({"token", "x_app_token", "x_api_key", "authorization", "api_key", "app_token"})
# Query keys the route reads as one scalar (a repeated one is ambiguous). Symbol lists may repeat.
_REPEATABLE_QUERY_KEYS = frozenset({"symbols", "tickers", "tickers_list", "selected_symbols", "selected_tickers",
                                    "direct_symbols", "symbol", "ticker", "code", "requested_symbol"})

# The non-secret settings that shape scoring, settlement and caching (contract section 3, "Frozen
# configuration"). A name outside this list never enters a receipt. The signing key is never listed.
CONFIG_ALLOWLIST: Tuple[str, ...] = (
    # core/scoring.py 5.12.0
    "SCORING_ASSET_CLASS_AWARE", "SCORING_CONFIDENCE_HIGH", "SCORING_CONFIDENCE_MODERATE",
    "SCORING_CONFIDENCE_NEUTRAL", "SCORING_CONFIDENCE_PENALTY", "SCORING_DAY_THRESHOLD",
    "SCORING_MONTH_THRESHOLD", "SCORING_RECO_ACCUM_FLOOR", "SCORING_RECO_HOLD_FLOOR", "SCORING_RISK_HIGH",
    "SCORING_RISK_LOW", "SCORING_RISK_NEUTRAL", "SCORING_RISK_PENALTY", "SCORING_SCORE_ONLY_FALLBACK",
    "SCORING_WEEK_THRESHOLD", "SCORING_W_GROWTH", "SCORING_W_MOMENTUM", "SCORING_W_OPPORTUNITY",
    "SCORING_W_QUALITY", "SCORING_W_TECHNICAL", "SCORING_W_VALUATION",
    "TFB_CANDLE_STRUCTURE", "TFB_CANDLE_STRUCTURE_STSIGNAL", "TFB_FLOW",
    "TFB_CANDLE_STRUCTURE_MOMENTUM", "TFB_CANDLE_STRUCTURE_MOMENTUM_WEIGHT", "TFB_FLOW_SCORE",
    "TFB_FLOW_SCORE_WEIGHT", "TFB_LABEL_TRUTH", "TFB_SCORE_ROI_SOFTCAP", "TFB_SCORING_NULLABLE_OVERALL",
    "TFB_SCORING_REASON_FORMAT", "TFB_SCORING_ROI_PARSE_LEGACY", "TFB_SCORING_STRICT_BUCKET_LOGS",
    # core/analysis/insights_builder.py (called by the scorer for top_factors)
    "TFB_INSIGHTS_COMMODITIES_FX", "TFB_INSIGHTS_DECISION_MAX_SYMBOLS", "TFB_INSIGHTS_DECISION_SCOPE",
    "TFB_INSIGHTS_EQUITY_MAX_SYMBOLS", "TFB_INSIGHTS_EQUITY_PAGES", "TFB_INSIGHTS_EQUITY_UNIVERSE",
    "TFB_INSIGHTS_FLOW", "TFB_INSIGHTS_INDICES", "TFB_INSIGHTS_STRUCTURE",
    # core/data_engine_v2.py: scorer inputs, settlement and the scored-row cache
    "TFB_FC_TUPLE_COHERENT", "TFB_SANITIZE_PRIMARY_PATH", "TFB_SANITIZE_SIGN_AWARE", "TFB_SCORING_SETTLE",
    "TFB_SCORING_SETTLE_MAX_PASSES", "TFB_SCORING_SETTLE_PAGES", "TFB_SETTLE_UNRESOLVED",
    "ENGINE_CACHE_TTL_SECONDS",
    # this module (the key id is public; the key is not listed)
    "TFB_PRODUCER_RECEIPTS", "TFB_PRODUCER_PROVENANCE", "TFB_PRODUCER_RECEIPT_KEY_ID",
)

# Readers whose results are the effective (resolved) values: (label, module, attribute, call).
_EFFECTIVE_READERS: Tuple[Tuple[str, str, str, bool], ...] = (
    ("scoring.version", "core.scoring", "__version__", False),
    ("scoring.recommendation_source_tag", "core.scoring", "RECOMMENDATION_SOURCE_TAG", False),
    ("scoring.schema_version", "core.scoring", "SCORING_SCHEMA_VERSION", False),
    ("scoring.nullable_overall", "core.scoring", "_nullable_overall_enabled", True),
    ("scoring.structured_reason", "core.scoring", "_structured_reason_enabled", True),
    ("scoring.asset_class_aware", "core.scoring", "_asset_class_aware_scoring_enabled", True),
    ("scoring.strict_bucket_logs", "core.scoring", "_strict_bucket_logs_enabled", True),
    ("scoring.score_only_fallback", "core.scoring", "_score_only_fallback_mode", True),
    ("scoring.roi_softcap", "core.scoring", "_roi_softcap_enabled", True),
    ("scoring.label_truth_enforced", "core.scoring", "_label_truth_enforced", True),
    ("scoring.candle_structure_momentum", "core.scoring", "_candle_structure_momentum_enabled", True),
    ("scoring.candle_structure_momentum_weight", "core.scoring", "_candle_structure_momentum_weight", True),
    ("scoring.flow_score", "core.scoring", "_flow_score_enabled", True),
    ("scoring.flow_score_weight", "core.scoring", "_flow_score_weight", True),
    ("scoring.reco_hold_floor", "core.scoring", "_RECO_HOLD_FLOOR", False),
    ("scoring.reco_accum_floor", "core.scoring", "_RECO_ACCUM_FLOOR", False),
    ("scoring.risk_bucket_thresholds", "core.scoring", "RISK_BUCKET_THRESHOLDS", False),
    ("scoring.confidence_bucket_thresholds", "core.scoring", "CONFIDENCE_BUCKET_THRESHOLDS", False),
    # resolved once at import (an environment restored later does not undo them)
    ("scoring.resolved_config", "core.scoring", "_CONFIG", False),
    ("scoring.horizon_days_cutoffs", "core.scoring", "_HORIZON_DAYS_CUTOFFS", False),
    ("engine.version", "core.data_engine_v2", "__version__", False),
    ("engine.fc_tuple_mode", "core.data_engine_v2", "_fc_tuple_mode", True),
    ("engine.sanitize_primary_path", "core.data_engine_v2", "_sanitize_primary_path_enabled", True),
    ("engine.settle_mode", "core.data_engine_v2", "_f7_settle_mode", True),
    ("engine.settle_max_passes", "core.data_engine_v2", "_f7_settle_max_passes", True),
    ("engine.settle_pages", "core.data_engine_v2", "_f7_settle_pages", True),
    ("engine.settle_unresolved", "core.data_engine_v2", "_f7_unresolved_mode", True),
    ("engine.label_truth_mode", "core.data_engine_v2", "_label_truth_mode", True),
    ("engine.candle_structure_momentum", "core.data_engine_v2", "_candle_structure_momentum_enabled", True),
    ("engine.flow_score", "core.data_engine_v2", "_flow_score_enabled", True),
    ("engine.flow", "core.data_engine_v2", "_flow_enabled", True),
    ("engine.candle_structure", "core.data_engine_v2", "_candle_structure_enabled", True),
    ("engine.candle_structure_stsignal", "core.data_engine_v2", "_candle_structure_stsignal_enabled", True),
)

# The modules on the publication path (contract section 3, "source manifest").
SOURCE_MODULES: Tuple[str, ...] = (
    "core.scoring", "core.data_engine_v2", "core.data_engine", "routes.analysis_sheet_rows",
    "routes.advanced_analysis", "routes.advanced_sheet_rows", "core.analysis.insights_builder",
    "core.producer_receipt",
)

# E3 as published: the row fields the receipt copies for each published row (when the page has them).
E3_FIELDS: Tuple[str, ...] = (
    "horizon_days", "invest_period_label", "top_factors", "overall_score", "overall_score_raw",
    "overall_penalty_factor", "recommendation", "scoring_recommendation_source", "scoring_schema_version",
    "opportunity_source", "forecast_source", "data_provider", "provider_secondary", "last_updated_utc",
    "row_source",
)
# The scorer patch fields an event summarizes (the full patch is in the evidence block).
PATCH_SUMMARY_FIELDS: Tuple[str, ...] = (
    "overall_score", "overall_score_raw", "overall_penalty_factor", "horizon_label", "horizon_days_effective",
    "invest_period_label", "recommendation_source", "scoring_schema_version", "opportunity_source",
    "valuation_score", "momentum_score", "quality_score", "growth_score", "opportunity_score",
    "technical_score", "risk_score", "confidence_score",
)

_CONTEXT_FIELDS: Dict[str, str] = {
    "v": "str", "run_id": "id", "run_attempt": "pos", "workflow_head": "sha40", "writer_leg": "id",
    "recovery_cycle": "nonneg", "page": "id", "request_sha256": "sha64", "batch_ordinal": "nonneg",
    "transport_attempt": "pos", "client_nonce": "nonce", "client_time_utc": "time",
}
_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 ._:/@+=-]{0,199}$")
_NONCE_RE = re.compile(r"^[A-Za-z0-9_-]{16,128}$")
_SHA40_RE = re.compile(r"^[0-9a-f]{40}$")
_SHA64_RE = re.compile(r"^[0-9a-f]{64}$")
_KEY_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_TIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]\d{2}:\d{2})$")
_TRUTHY = frozenset({"on", "1", "true", "yes", "enabled", "enable"})

# --------------------------------------------------------------------------
# Test seams (monkeypatched by the registered tests; production uses the defaults)
# --------------------------------------------------------------------------
_now_ns = time.time_ns
_mono_ns = time.monotonic_ns
_token_hex = secrets.token_hex

# Module counters: statuses and failure classes (never content).
_COUNTERS: Dict[str, int] = {}
_COUNTER_LOCK = threading.Lock()


def _count(name: str) -> None:
    with _COUNTER_LOCK:
        _COUNTERS[name] = _COUNTERS.get(name, 0) + 1


def counters() -> Dict[str, int]:
    """A copy of the status and failure counters of this process."""
    with _COUNTER_LOCK:
        return dict(_COUNTERS)


def _fail_class(exc: BaseException) -> str:
    return _type_name(type(exc))[:60] or "Exception"


# --------------------------------------------------------------------------
# Canonical form and digests
# --------------------------------------------------------------------------
def canonical_bytes(value: Any) -> bytes:
    """THE canonical serialization: sorted keys, compact separators, ASCII, no NaN or infinity.

    Used for every digest and for the signature. Raises on a value JSON cannot carry exactly. The bytes are
    json.dumps' own; the encoder is entered directly (iterencode), because JSONEncoder.encode first runs
    isinstance on the value, which reads an application __class__ (the C encoder dispatches on actual type)."""
    return "".join(_CANONICAL_ENCODER.iterencode(value, True)).encode("ascii")


_CANONICAL_ENCODER = json.JSONEncoder(sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# M1: a value whose canonical form may exceed this is serialized in parts, byte for byte the same as
# canonical_bytes(value), so no single allocation holds a large response or scorer input whole. For text
# values the estimate is never below half the real length (printable ASCII: escaped quotes double at most;
# control characters 6 bytes; any other character at most 12); keys count by length, numbers as 16 bytes.
_ONE_SHOT_BYTES = 512 * 1024
_STR_SLICE = 32 * 1024
_LIST_SLICE = 1024
_MAX_STREAM_DEPTH = 64                # nesting through which large containers are streamed member by member
_MAX_MEMO_ENTRIES = 4096              # size decisions kept for containers met again within one serialization


class _CanonicalLimit(ValueError):
    """A value too large to stream canonically within M1 (nesting past _MAX_STREAM_DEPTH, or more sorted names
    held at once than MAX_STREAMED_KEYS)."""
_BYTES_SLICE = 48 * 1024        # a multiple of 3: base64 slices join without padding in between


def _scalar_cost(v: Any) -> int:
    """A non-container value's estimated encoding cost: an integer by its digit count, a Decimal by the digits
    its memory can hold (its text and JSON form), anything else a small constant. Read without conversion."""
    tv = type(v)
    if tv is int or (tv is not bool and _subtype(tv, int)):
        # an int subclass converts through int's own digits too (int.bit_length runs no override)
        return 16 + 2 * ((int.bit_length(v) * 30103) // 100000 + 1)
    if tv is Decimal:
        return 64 + 6 * sys.getsizeof(v)
    return 32


def _text_cost(v: str) -> int:
    """A text's estimated canonical size, read through str's own methods (a subclass's overrides never run, and
    nothing is copied)."""
    n = str.__len__(v)
    if str.isascii(v):
        return n + 2 if str.isprintable(v) else 6 * n + 2
    return 12 * n + 2


MAX_ISSUES_KEPT = 32


class _Issues(list):
    """Diagnostic paths of one encoding: the first MAX_ISSUES_KEPT are kept, the rest only counted (M1: a
    value with many unrepresentable members never accumulates their paths). True once any issue is seen."""

    __slots__ = ("dropped",)

    def __init__(self) -> None:
        super().__init__()
        self.dropped = 0

    def append(self, item: Any) -> None:
        if len(self) < MAX_ISSUES_KEPT:
            super().append(item)
        else:
            self.dropped += 1


def _fits(value: Any, limit: int = _ONE_SHOT_BYTES) -> bool:
    """Whether serializing value in one call stays within `limit` bytes: its canonical length (an estimate
    never below half the real length of a text value) plus the Python objects an encoded copy allocates
    (a container's own header and slots; binary data as its base64 text). Stops as soon as the estimate
    passes the limit, before visiting the members of a container whose own size passes it (M1)."""
    total = 0
    stack = [value]
    pop, push = stack.pop, stack.append
    while stack:
        v = pop()
        tv = type(v)
        if tv is str or _subtype(tv, str):      # a text subclass costs what its text does (it encodes as text)
            total += _text_cost(v)
            members = ()
        elif tv is dict or tv is _ContentView:
            n = len(v)
            total += 2 + 2 * n + 64 + 40 * n                   # separators; the dict an encoded copy allocates
            if total > limit:
                return False
            if n > 1:
                for k in v:
                    if type(k) is not str:
                        return False    # sorting would compare a key through its own type's methods: streamed
            for k in v:                                        # every key's own cost, text or converted
                tk = type(k)
                total += (_text_cost(k) if tk is str or _subtype(tk, str) else
                          36 + _scalar_cost(k) if tk is int else 36 + _text_cost(_type_name(tk)))
                if total > limit:
                    return False
            members = v.values()
        elif tv is list or tv is tuple:
            total += 2 + len(v) + 56 + 8 * len(v)              # the list an encoded copy allocates
            members = v
        elif tv is bytes or tv is bytearray:
            total += 2 * ((len(v) * 4) // 3) + 64              # base64 text, then its JSON
            members = ()
        elif tv is set or tv is frozenset:
            # {"$set": [...]}: the wrapper, the members list and one sort key per member
            total += 64 + 40 + 2 + len(v) + 56 + 8 * len(v) + 48 * len(v)
            members = v
        else:
            total += _scalar_cost(v)
            members = ()
        if total > limit:
            return False                # decided by the container's own size: its members are never visited
        for x in members:
            tx = type(x)
            if tx is str:
                total += _text_cost(x)
            elif tx is float or tx is bool or x is None:
                total += 16
            elif tx is int or (tx is not bool and _subtype(tx, int)):
                total += _scalar_cost(x)
            else:
                total += 8              # a pending member's slot: the stack can never outgrow the limit
                push(x)
            if total > limit:
                return False
    return True


def _canonical_iter(value: Any, depth: int = 0, memo: Optional[Dict[int, bool]] = None) -> Any:
    """canonical_bytes(value) in parts: identical bytes when joined. A large string is escaped in slices; a
    large dict (string keys) or list is serialized member by member; everything small in one call. `memo`
    keeps the size decision for a container met again within one serialization (the envelope's aliases)."""
    tv = type(value)                    # actual type: a subclass's __class__ is never read
    if tv is str or _subtype(tv, str):
        # str's own length and slices (exact text, a slice at a time): a subclass's overrides never run and the
        # text is never copied whole (M1)
        n = str.__len__(value)
        if n <= _STR_SLICE:
            yield canonical_bytes(value if type(value) is str else str.__str__(value))
            return
        yield b'"'
        for i in range(0, n, _STR_SLICE):
            yield json.dumps(str.__getitem__(value, slice(i, i + _STR_SLICE)), ensure_ascii=True)[1:-1].encode("ascii")
        yield b'"'
        return
    small = True
    if tv is dict or tv is list or tv is tuple or _subtype_any(tv, (dict, list, tuple)):
        # the size check continues at every depth (a deep subtree is never serialized whole unchecked, M1);
        # past _MAX_STREAM_DEPTH a container too large for one call is refused
        if memo is None:
            memo = {}
        small = memo.get(id(value))
        if small is None:
            small = _fits(value)
            if len(memo) < _MAX_MEMO_ENTRIES:   # bounded (M1): past it, decisions are recomputed, not kept
                memo[id(value)] = small
        if not small and depth >= _MAX_STREAM_DEPTH:
            raise _CanonicalLimit("canonical depth")
    if not small:
        if (tv is dict or _subtype(tv, dict)) and all(type(k) is str for k in dict.keys(value)):
            # the sorted name lists of this mapping and of every mapping enclosing it share one budget (M1)
            active = getattr(_STREAM_STATE, "canon_keys", 0)
            size = dict.__len__(value)
            if active + size > MAX_STREAMED_KEYS:
                raise _CanonicalLimit("canonical keys")
            _STREAM_STATE.canon_keys = active + size
            try:
                yield b"{"
                first = True
                for k in sorted(value):
                    if not first:
                        yield b","
                    first = False
                    yield from _canonical_iter(k)
                    yield b":"
                    yield from _canonical_iter(dict.__getitem__(value, k), depth + 1, memo)
                yield b"}"
            finally:
                _STREAM_STATE.canon_keys = getattr(_STREAM_STATE, "canon_keys", size) - size
            return
        if tv is dict or _subtype(tv, dict):
            # a large mapping whose keys are not all exact text is never serialized whole (M1)
            raise _CanonicalLimit("canonical keys")
        if tv is list or tv is tuple or _subtype_any(tv, (list, tuple)):
            # in slices: a slice that fits is serialized in one call (without its brackets), so a long list
            # of numbers is a few parts, not one per element
            yield b"["
            for start in range(0, len(value), _LIST_SLICE):
                part = list(value[start:start + _LIST_SLICE])
                if start:
                    yield b","
                if _fits(part):
                    yield canonical_bytes(part)[1:-1]
                    continue
                for i, item in enumerate(part):
                    if i:
                        yield b","
                    yield from _canonical_iter(item, depth + 1, memo)
            yield b"]"
            return
    yield canonical_bytes(value)


def _digest_and_bytes(value: Any, cap: int) -> Tuple[str, Optional[bytearray], int]:
    """The canonical digest of value, its canonical bytes when they are at most `cap` long (else None), and
    their length; never holds more than `cap` bytes of it, in one buffer (M1)."""
    return _digest_parts(_canonical_iter(value), cap)


def _encoded_iter(value: Any, issues: List[str], path: str = "$", depth: int = 0) -> Any:
    """canonical_bytes(encode_value(value)) in parts, without materializing a large encoded copy (M1): a value
    estimated small is encoded in one call; a large dict, list, tuple or set is encoded member by member (a
    list in slices, a mapping's keys in sorted slices, a set's members merged from sorted runs). The bytes are
    identical, depth rules included; `issues` gets every unreplayable path (for a large container, in key or
    member order rather than insertion order)."""
    if _capture_refuses(type(value)) and depth < MAX_ENCODE_DEPTH:
        yield from _canonical_iter(encode_value(value, issues, path, depth))      # refused: never iterated
        return
    if _type_in(type(value), (bytes, bytearray)) and len(value) > _BYTES_SLICE and depth < MAX_ENCODE_DEPTH:
        # {"$bytes": base64}, the base64 text streamed in slices of whole 3-byte groups
        yield b'{"$bytes":"'
        view = memoryview(value)
        for start in range(0, len(value), _BYTES_SLICE):
            yield base64.b64encode(view[start:start + _BYTES_SLICE])
        yield b'"}'
        return
    tv = type(value)
    big = (_type_in(tv, _PLAIN_CONTAINERS) or tv is _ContentView) and depth < MAX_ENCODE_DEPTH and not _fits(value)
    if not big:
        yield from _canonical_iter(encode_value(value, issues, path, depth))
        return
    if tv is dict or tv is _ContentView:
        yield from _encoded_mapping_iter(value, issues, path, depth)
        return
    if tv is set or tv is frozenset:
        yield from _encoded_set_iter(value, issues, path, depth)
        return
    tagged = tv is tuple
    sub = path + ("()" if tagged else "[]")
    if tagged:
        yield b'{"$tuple":'
    yield b"["
    for start in range(0, len(value), _LIST_SLICE):
        part = list(value[start:start + _LIST_SLICE])
        if start:
            yield b","
        if _fits(part):
            yield canonical_bytes([encode_value(v, issues, sub, depth + 1) for v in part])[1:-1]
            continue
        for i, item in enumerate(part):
            if i:
                yield b","
            yield from _encoded_iter(item, issues, sub, depth + 1)
    yield b"]"
    if tagged:
        yield b"}"


_SAFE_KEY_TYPES = (str, int, float, bool, type(None))
_CAPTURE_REFUSED = (Decimal, datetime, date, bytes, bytearray, set, frozenset)


def _capture_refuses(t: Any) -> bool:
    """In a scorer-input capture (this thread), a type outside the ZQ-26 verify set that the encoding would
    otherwise tag (exact types only: a subclass is refused on its own path)."""
    return bool(getattr(_STREAM_STATE, "capture", False)) and any(t is r for r in _CAPTURE_REFUSED)


_TYPE_MRO = type.__dict__["__mro__"]
_TYPE_DICT = type.__dict__["__dict__"]


_NUMPY_SCALARS: Dict[int, Any] = {}


def _numpy_scalar_type(t: Any) -> bool:
    """Whether `t` is exactly one of NumPy's own scalar types (by identity, never by a module name a subclass
    can declare): only then are NumPy's own conversions the ones that run."""
    np = sys.modules.get("numpy")
    if np is None:
        return False
    if not _NUMPY_SCALARS:
        try:
            for value in list(getattr(np, "sctypeDict", {}).values()):
                if isinstance(value, type) and issubclass(value, np.generic):
                    _NUMPY_SCALARS[id(value)] = value
        except Exception:
            return False
    return _NUMPY_SCALARS.get(id(t)) is t


def _numpy_own(t: Any) -> bool:
    """A scalar subclass a capture may record as its built-in value: only NumPy's float64, whose conversions
    are the built-in float's. Every other NumPy text or number subclass (np.str_ drops trailing NULs when
    converted, for one) is outside the verify set: its record is unreplayable."""
    np = sys.modules.get("numpy")
    return np is not None and t is getattr(np, "float64", None)


def _subtype_any(t: Any, bases: Tuple[Any, ...]) -> bool:
    return any(_subtype(t, b) for b in bases)


def _subtype(t: Any, base: Any) -> bool:
    """Whether type t has `base` in its method resolution order, read through type's own descriptor:
    isinstance() could read an application __class__ and an ABC check could hash an application type, but
    this runs no application code. A registered virtual subclass is not one."""
    try:
        for klass in _TYPE_MRO.__get__(t):
            if klass is base:
                return True
    except Exception:
        return False
    return False


def _mapping_type(t: Any) -> bool:
    """A dict, a class that inherits Mapping, or any type whose classes define both keys and __getitem__ (a
    registered mapping such as mappingproxy); decided from the MRO and the namespaces' keys only, never by an
    ABC check (which could hash an application type)."""
    if _subtype(t, dict) or _subtype(t, _ABC_MAPPING):
        return True
    if t is str or t is bytes or t is list or t is tuple or t is int or t is float or t is bool:
        return False
    return _static_names(t, "keys") and _static_names(t, "__getitem__")


def _static_names(t: Any, name: str) -> bool:
    """Whether any class in t's order defines `name`, read from the namespaces' keys (exact text compared with
    exact text only: no key's __eq__ or __hash__ runs)."""
    try:
        for klass in _TYPE_MRO.__get__(t):
            for key in _TYPE_DICT.__get__(klass):
                # a key that is not exact text may stand for the name: it counts as defining it (unsupported
                # types are then refused rather than read as if they lacked the method)
                if type(key) is not str or key == name:
                    return True
    except Exception:
        return True
    return False


_TYPE_NAME = type.__dict__["__name__"]
_TYPE_QUALNAME = type.__dict__["__qualname__"]
_TYPE_MODULE = type.__dict__["__module__"]


def _type_text(descriptor: Any, t: Any) -> str:
    """A type's name, read through type's own descriptor (a metaclass's __getattribute__ or property never
    runs); "?" unless it is exact text (a name assigned as a text subclass is never used)."""
    try:
        text = descriptor.__get__(t)
    except Exception:
        return "?"
    return text if type(text) is str else "?"


def _type_name(t: Any) -> str:
    return _type_text(_TYPE_NAME, t)


def _type_qualname(t: Any) -> str:
    return _type_text(_TYPE_QUALNAME, t)


def _type_module(t: Any) -> str:
    """The module name a heap type keeps in its namespace: read only when every key of that namespace is
    exact text (the descriptor's lookup then compares no application key)."""
    try:
        for key in _TYPE_DICT.__get__(t):
            if type(key) is not str:
                return "?"
    except Exception:
        return "?"
    return _type_text(_TYPE_MODULE, t)


def _type_in(t: Any, types: Tuple[type, ...]) -> bool:
    """Whether a type is one of these exact types, by identity: `t in types` would compare with ==, which a
    metaclass can define (application code)."""
    for x in types:
        if t is x:
            return True
    return False


def _unsafe_keys(value: Mapping) -> bool:
    """A mapping with a key of any type but exact text or a built-in scalar (a text subclass, an application
    object) is not encoded at all, by either encoder: reading its entries by name could run that key's
    __hash__ or __eq__, and naming it its __str__. Iterating the keys runs neither."""
    for k in value:
        if not _type_in(type(k), _SAFE_KEY_TYPES):
            return True
    return False


def _key_conversions(value: Mapping) -> int:
    """How many of a mapping's keys are not exact text (counted up to MAX_KEY_CONVERSIONS + 1)."""
    n = 0
    for k in value:
        if type(k) is not str:
            n += 1
            if n > MAX_KEY_CONVERSIONS:
                break
    return n


def _too_many_key_conversions(value: Mapping) -> bool:
    """A mapping whose converted key names, together with those of every mapping enclosing it (each level's names
    stay alive while its children are written), would pass MAX_KEY_CONVERSIONS is not encoded (M1): encode_value
    and the streamed encoder both write it unrepresentable."""
    return getattr(_STREAM_STATE, "conv", 0) + _key_conversions(value) > MAX_KEY_CONVERSIONS


def _mapping_key_plan(value: Mapping, issues: Optional[List[str]], path: str) -> Optional[Dict[str, Any]]:
    """How encode_value names a mapping's entries, without copying it (M1): None when every key is a string,
    else {written name: original key} for the entries a key that is not a string supplies (the entry written
    last wins, exactly as encode_value's dict assignment)."""
    conv: Dict[str, int] = {}
    for i, k in enumerate(value):
        if type(k) is not str:
            if issues is not None:
                issues.append(path + ":key:" + _type_name(type(k)))
            conv[_key_name(k)] = i
        elif k[:1] == "$" and issues is not None:
            issues.append(path + ":key:$")              # as encode_value: indistinguishable from a marker
    if not conv:
        return None
    out: Dict[str, Any] = {}
    # the values read by position through the mapping's own items: no key is hashed or compared again
    for i, (k, v) in enumerate(value.items()):
        if type(k) is str:
            if k in conv and i > conv[k]:
                del conv[k]                # a string key written after the converted one keeps its value
                out.pop(k, None)
        else:
            name = _key_name(k)
            if conv.get(name) == i:
                out[name] = v
    return out


def _key_name(key: Any) -> str:
    """How the encodings name a mapping key that is not exact text: a built-in scalar by its built-in text, any
    other key (a text subclass, an application object) by its type only, never converted (its __str__ or
    __format__ could change what production reads next). Either way the mapping is not replayable."""
    tk = type(key)
    if tk is int and int.bit_length(key) > _MAX_KEY_INT_BITS:
        # a large integer key is named by its size and its built-in hash, never converted to text or bytes (M1);
        # a mapping with a key that is not text is never replayable nor matched, so the name only has to be short
        return "$key:int:bits%d:h%d" % (int.bit_length(key), int.__hash__(key))
    if key is None or tk is int or tk is float or tk is bool:
        return "$key:" + _type_name(tk) + ":" + repr(key)
    return "$key:" + _type_name(tk)[:60] + ":?"


_MAX_KEY_INT_BITS = 128              # an integer mapping key longer than this is named without conversion (M1)
_STREAM_STATE = threading.local()      # sorted name lists held by the mapping encodings now running (M1)
_PLAIN_CONTAINERS = (dict, list, tuple, set, frozenset)


def _encoded_mapping_iter(value: Mapping, issues: List[str], path: str, depth: int) -> Any:
    """A large mapping's encoding, keys in sorted slices: the sorted key list is the only copy (M1). Past
    MAX_STREAMED_KEYS entries, or MAX_KEY_CONVERSIONS converted keys, it is encode_value's marker. The bound
    holds for the name lists of all enclosing mappings together (each parent's list stays alive while its
    children are written): a nested mapping that would pass it is written as the same size marker."""
    active = getattr(_STREAM_STATE, "keys", 0)
    if active + len(value) > MAX_STREAMED_KEYS or _unsafe_keys(value) or _too_many_key_conversions(value):
        yield from _canonical_iter(encode_value(value, issues, path, depth))     # its marker, same issue
        return
    conv_active = getattr(_STREAM_STATE, "conv", 0)
    _STREAM_STATE.keys = active + len(value)
    _STREAM_STATE.conv = conv_active + _key_conversions(value)
    try:
        yield from _encoded_mapping_body(value, issues, path, depth)
    finally:
        _STREAM_STATE.keys = active
        _STREAM_STATE.conv = conv_active


def _encoded_mapping_body(value: Mapping, issues: List[str], path: str, depth: int) -> Any:
    conv = _mapping_key_plan(value, issues, path)
    # the exact-text keys and the plan's names alone (never a lookup into the mapping): a name the plan keeps
    # was written after the text key it equals, so it replaces that key
    names = [k for k in value if type(k) is str and not (conv and k in conv)]
    if conv:
        names.extend(conv)
    names.sort()

    def entry(name: str) -> Any:
        return conv[name] if conv and name in conv else value[name]

    yield b"{"
    for start in range(0, len(names), _LIST_SLICE):
        part = names[start:start + _LIST_SLICE]
        if start:
            yield b","
        sub = {name: entry(name) for name in part}
        if _fits(sub):
            # the slice's members exactly as encode_value writes them (same paths and depths), sorted alike
            enc = {name: encode_value(v, issues, path + "." + name[:40], depth + 1) for name, v in sub.items()}
            yield canonical_bytes(enc)[1:-1]
            continue
        for i, name in enumerate(part):
            if i:
                yield b","
            yield from _canonical_iter(name)
            yield b":"
            yield from _encoded_iter(sub[name], issues, path + "." + name[:40], depth + 1)
    yield b"}"


_SET_RUN_KEY_BYTES = 256 * 1024     # sort keys held at once while a large set's runs are sorted


class _SetTooLarge(Exception):
    """The members' canonical bytes exceed MAX_RECORD_RAW_BYTES (encode_value's set_size rule)."""


def _set_member_too_large(value: Any) -> bool:
    """A set member whose encoding is estimated over MAX_SET_MEMBER_BYTES (its sort key would be as large)."""
    return any(not _fits(v, MAX_SET_MEMBER_BYTES) for v in value)


def _encoded_set_iter(value: Any, issues: List[str], path: str, depth: int) -> Any:
    """A large set's encoding: {"$set": members in canonical order}, byte for byte encode_value's. Members are
    sorted in runs (a run's sort keys at most _SET_RUN_KEY_BYTES) and merged lazily (one key per run held), so
    neither the encoded members nor all their sort keys are held at once (M1). The merge is stable, so ties
    keep iteration order, as encode_value's stable sort does; a sort key that cannot be computed leaves the
    members in iteration order, as there."""
    sub = path + "{}"
    if _set_member_too_large(value):
        issues.append(path + ":set_member")
        yield canonical_bytes({"$unrepresentable": "set_member"})
        return
    members = list(value)

    def key(v: Any) -> bytes:
        return canonical_bytes(encode_value(v, None, sub, depth + 1))

    order: Any = members
    if members:
        try:
            runs: List[List[Any]] = []
            run: List[Tuple[bytes, int, Any]] = []
            held = total = 0
            for i, v in enumerate(members):
                k = key(v)
                total += len(k)
                if total > MAX_RECORD_RAW_BYTES:
                    raise _SetTooLarge()
                run.append((k, i, v))
                held += len(k) + 64
                if held >= _SET_RUN_KEY_BYTES:
                    run.sort(key=lambda item: (item[0], item[1]))
                    runs.append([item[2] for item in run])
                    run, held = [], 0
            if run:
                run.sort(key=lambda item: (item[0], item[1]))
                runs.append([item[2] for item in run])
            run = []
            order = heapq.merge(*runs, key=key) if len(runs) > 1 else runs[0]
        except _SetTooLarge:
            issues.append(path + ":set_size")
            yield canonical_bytes({"$unrepresentable": "set_size"})
            return
        except Exception:
            issues.append(path + ":set_order")
            order = members
    yield b'{"$set":['
    for i, v in enumerate(order):
        if i:
            yield b","
        yield from _encoded_iter(v, issues, sub, depth + 1)
    yield b"]}"


def _digest_parts(parts: Any, cap: int) -> Tuple[str, Optional[bytearray], int]:
    """The digest of a canonical form given in parts, its bytes in one buffer when at most `cap` long (else
    None), and its length (M1)."""
    h = hashlib.sha256()
    buf: Optional[bytearray] = bytearray()
    size = 0
    for part in parts:
        h.update(part)
        size += len(part)
        if buf is not None:
            if size > cap:
                buf = None
            else:
                buf += part
    return h.hexdigest(), buf, size


def digest(value: Any, memo: Optional[Dict[int, bool]] = None) -> str:
    """sha256 of canonical_bytes(value), streamed. `memo` may be shared by digests of objects that all stay
    alive and unchanged meanwhile (one envelope and its parts); never for temporaries."""
    h = hashlib.sha256()
    for part in _canonical_iter(value, 0, memo):
        h.update(part)
    return h.hexdigest()


def _git_blob_id(data: bytes) -> str:
    return hashlib.sha1(b"blob %d\x00" % len(data) + data).hexdigest()


def _utc_iso_ns(ns: int) -> str:
    seconds, rem = divmod(int(ns), 1_000_000_000)
    return datetime.fromtimestamp(seconds, timezone.utc).replace(
        microsecond=rem // 1000).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _encode_scalar_float(v: float) -> Any:
    if type(v) is not float:
        v = float.__float__(v)          # the built-in value: no subclass comparison runs below
    if math.isnan(v):
        return {"$float": "nan"}
    if math.isinf(v):
        return {"$float": "inf" if v > 0 else "-inf"}
    return v


def encode_value(value: Any, issues: Optional[List[str]] = None, _path: str = "$", _depth: int = 0) -> Any:
    """A replayable JSON form of a scorer input: JSON values as they are, other types tagged.

    NaN and infinity -> {"$float": "nan" | "inf" | "-inf"}; datetime -> {"$datetime": iso}; date ->
    {"$date": iso}; Decimal -> {"$decimal": text}; Enum -> {"$enum": [type, value]}; bytes -> {"$bytes": b64};
    set -> {"$set": [sorted canonical members]}; tuple -> {"$tuple": [...]}. A set with a member estimated over
    MAX_SET_MEMBER_BYTES, or whose members' canonical bytes total more than MAX_RECORD_RAW_BYTES, is written
    {"$unrepresentable": "set_member" | "set_size"} (M1: its sort keys are never built). Only the built-in
    containers themselves (dict, list, tuple, set, frozenset, exactly those types) are read; any other
    container (a subclass, a proxy, a view) is {"$unrepresentable": its type} and never iterated or
    converted. The name lists of a mapping and its enclosing mappings share one MAX_STREAMED_KEYS budget, in
    this one-shot encoding exactly as in the streamed one. A dict key that is not a string,
    a value of another type, or nesting deeper than MAX_ENCODE_DEPTH is written as {"$unrepresentable": type}
    and its path is added to issues; a text key starting with "$" is kept but added to issues too (an
    application mapping such as {"$decimal": "1"} would otherwise encode like Decimal("1")). The record is
    then not replayable; so is a mapping with more than
    MAX_STREAMED_KEYS entries ({"$unrepresentable": "size"}, M1: its sorted name list is never built) or with
    more than MAX_KEY_CONVERSIONS keys that are not strings ({"$unrepresentable": "keys"})."""
    tv0 = type(value)                   # dispatched on the actual type: no application __class__ is read
    if value is None or tv0 is bool or tv0 is str:
        return value
    if tv0 is int:
        return value
    if tv0 is float:
        return _encode_scalar_float(value)
    if _subtype(tv0, str) or _subtype(tv0, float) or _subtype(tv0, int):
        # a scalar subclass (an Enum member over text or a number included): the scorer and the route consume
        # the object's own conversions (the sheet ranks by float(x), joins text by str(x)) while the encoding
        # records only the built-in value, so neither a scorer capture nor a row's content digest can stand for
        # it: the record is unreplayable and the row is never matched (NumPy's float64 converts like its base).
        if issues is not None and not _numpy_own(tv0):
            issues.append(_path + ":scalar:" + _type_name(tv0)[:60])
        if _subtype(tv0, str):
            return value                # text: written through str's own methods (_canonical_iter, json)
        if _subtype(tv0, float):
            return _encode_scalar_float(_builtin_scalar(value))
        return _builtin_scalar(value)
    if _depth >= MAX_ENCODE_DEPTH:
        if issues is not None:
            issues.append(_path + ":depth")
        return {"$unrepresentable": "depth"}
    tv = type(value)
    if _capture_refuses(tv):
        # ZQ-26: a scorer input is verified only over the exact built-in containers and JSON scalars (and NumPy's
        # int64 and float64); a Decimal, date, datetime, byte string or set in it makes the record unreplayable
        # and the row is refused. Outside a capture (a content digest) these keep their tagged encodings.
        if issues is not None:
            issues.append(_path + ":capture:" + _type_name(tv)[:40])
        return {"$unrepresentable": _type_name(tv)[:60]}
    if tv is dict or tv is _ContentView:
        active = getattr(_STREAM_STATE, "keys", 0)
        if active + len(value) > MAX_STREAMED_KEYS:
            if issues is not None:
                issues.append(_path + ":size")
            return {"$unrepresentable": "size"}
        if _unsafe_keys(value) or _too_many_key_conversions(value):
            if issues is not None:
                issues.append(_path + ":keys")
            return {"$unrepresentable": "keys"}
        conv_active = getattr(_STREAM_STATE, "conv", 0)
        _STREAM_STATE.keys = active + len(value)
        _STREAM_STATE.conv = conv_active + _key_conversions(value)
        try:
            out: Dict[str, Any] = {}
            for k, v in value.items():
                if type(k) is not str:
                    if issues is not None:
                        issues.append(_path + ":key:" + _type_name(type(k)))
                    k = _key_name(k)                        # never converted unless a built-in scalar
                elif k[:1] == "$" and issues is not None:
                    issues.append(_path + ":key:$")         # indistinguishable from a typed marker
                out[k] = encode_value(v, issues, _path + "." + k[:40], _depth + 1)
            return out
        finally:
            _STREAM_STATE.keys = active
            _STREAM_STATE.conv = conv_active
    if tv is list:
        return [encode_value(v, issues, _path + "[]", _depth + 1) for v in value]
    if tv is tuple:
        return {"$tuple": [encode_value(v, issues, _path + "()", _depth + 1) for v in value]}
    if (_mapping_type(tv) or _subtype(tv, list) or _subtype(tv, tuple) or _subtype(tv, set)
            or _subtype(tv, frozenset)) and tv is not set and tv is not frozenset:
        # a container of any other type (a subclass, a proxy, a view) is never read by the receipt: its own
        # methods could answer differently each time, or change what production later reads from it
        if issues is not None:
            issues.append(_path + ":" + _type_name(tv))
        return {"$unrepresentable": _type_name(tv)[:60]}
    if tv is set or tv is frozenset:
        if _set_member_too_large(value):
            if issues is not None:
                issues.append(_path + ":set_member")
            return {"$unrepresentable": "set_member"}
        members = [encode_value(v, issues, _path + "{}", _depth + 1) for v in value]
        try:
            keys = [canonical_bytes(m) for m in members]
        except Exception:
            if issues is not None:
                issues.append(_path + ":set_order")
            return {"$set": members}
        if sum(map(len, keys)) > MAX_RECORD_RAW_BYTES:
            if issues is not None:
                issues.append(_path + ":set_size")
            return {"$unrepresentable": "set_size"}
        order = sorted(range(len(members)), key=keys.__getitem__)       # stable: ties keep iteration order
        return {"$set": [members[i] for i in order]}
    if tv is datetime or tv is date:
        # exact types only, and a datetime's offset only from a built-in time zone: a subclass's isoformat or an
        # application tzinfo's utcoffset could change what production reads next (never called)
        if _builtin_temporal(value):
            return {"$datetime" if tv is datetime else "$date": value.isoformat()}
        if issues is not None:
            issues.append(_path + ":tzinfo")
        return {"$unrepresentable": "tzinfo"}
    if tv is Decimal:
        if sys.getsizeof(value) > _MAX_DECIMAL_BYTES:
            # never converted to text (M1): its digits stay unread
            if issues is not None:
                issues.append(_path + ":decimal_size")
            return {"$unrepresentable": "decimal_size"}
        return {"$decimal": str(value)}
    if _subtype(tv, Enum):
        # an Enum member is never encoded (its value is never read or sized here, M1): the scorer consumes the
        # object, which a replay cannot rebuild
        if issues is not None:
            issues.append(_path + ":enum")
        return {"$unrepresentable": "enum"}
    if tv is bytes or tv is bytearray:      # a subclass is never read: its own methods could answer differently
        return {"$bytes": base64.b64encode(bytes(value)).decode("ascii")}
    # numpy scalars keep their type name and value (a replayer rebuilds them; their arithmetic is the float's).
    # Only numpy's own scalar types: an array of one element (shape (), (1,) or (1, 1)) publishes differently
    _np = sys.modules.get("numpy")
    if _np is not None and _numpy_scalar_type(tv) \
            and (_subtype(tv, _np.number) or tv is getattr(_np, "bool_", None)) \
            and not (_subtype(tv, _np.datetime64) or _subtype(tv, _np.timedelta64)):   # .item() drops their unit
        # numeric and boolean scalars only: a variable-length NumPy type (bytes_, str_, void) is never converted
        if issues is not None and getattr(_STREAM_STATE, "capture", False) \
                and tv is not getattr(_np, "int64", None) and tv is not getattr(_np, "float64", None):
            # ZQ-26: in a scorer input only NumPy's int64 and float64 are inside the verify set; every other NumPy
            # scalar (int32, float32, uint64, bool_ ...) makes the record unreplayable, so the row is refused
            issues.append(_path + ":numpy:" + _type_name(tv)[:40])
            return {"$unrepresentable": "numpy"}
        try:
            item = _np.generic.item(value)          # NumPy's own conversion (the type is NumPy's own, exactly)
            ti = type(item)
            if ti is bool or ti is int or ti is float:
                return {"$numpy": [_type_name(tv), _encode_scalar_float(item) if ti is float else item]}
        except Exception:
            pass
    if issues is not None:
        issues.append(_path + ":" + _type_name(type(value)))
    return {"$unrepresentable": _type_name(type(value))[:60]}


# --------------------------------------------------------------------------
# Flags and key
# --------------------------------------------------------------------------
def _env_truthy(name: str) -> bool:
    return (os.getenv(name) or "").strip().lower() in _TRUTHY


def receipts_enabled() -> bool:
    return _env_truthy(FLAG_ENV)


_STAMPING: List[Optional[bool]] = [None]          # cached TFB_PRODUCER_PROVENANCE reading


def stamping_enabled() -> bool:
    """TFB_PRODUCER_PROVENANCE, read once per process (Render restarts the service on any env change)."""
    v = _STAMPING[0]
    if v is None:
        v = _env_truthy(PROVENANCE_ENV)
        _STAMPING[0] = v
    return v


def _signing_key() -> Tuple[Optional[bytes], Optional[str]]:
    raw = os.getenv(KEY_ENV)
    key_id = (os.getenv(KEY_ID_ENV) or "").strip()
    if not raw or not key_id or not _KEY_ID_RE.match(key_id):
        return None, None
    key = raw.encode("utf-8")
    if len(key) < MIN_KEY_BYTES:
        return None, None
    return key, key_id


def sign(body: Mapping[str, Any], key: bytes) -> str:
    return hmac.new(key, canonical_bytes(body), hashlib.sha256).hexdigest()


# --------------------------------------------------------------------------
# E1 - worker identity (per process; a pid change re-mints the token)
# --------------------------------------------------------------------------
_WORKER_LOCK = threading.Lock()
_WORKER: Dict[str, Any] = {}


def worker_identity() -> Dict[str, Any]:
    pid = os.getpid()
    with _WORKER_LOCK:
        if _WORKER.get("pid") != pid:
            boot = None
            main_mod = sys.modules.get("main")
            if main_mod is not None:
                boot = getattr(main_mod, "_PROCESS_BOOT_UTC", None)
            _WORKER.clear()
            _WORKER.update({
                "pid": pid,
                "worker_token": _token_hex(16),
                "worker_boot_utc": str(boot) if boot else _utc_iso_ns(_now_ns()),
                "worker_boot_source": "main._PROCESS_BOOT_UTC" if boot else "first_use",
            })
        ident = dict(_WORKER)
    for name in ("RENDER_INSTANCE_ID", "RENDER_SERVICE_ID", "RENDER_GIT_COMMIT", "RENDER_GIT_BRANCH"):
        ident[name.lower()] = os.getenv(name) or None
    return ident


# --------------------------------------------------------------------------
# E2 - scorer as loaded, configuration, source manifest
# --------------------------------------------------------------------------
_FILE_DIGESTS: Dict[str, Dict[str, Any]] = {}
_FILE_LOCK = threading.Lock()


def _module_file(name: str) -> Optional[str]:
    mod = sys.modules.get(name)
    path = getattr(mod, "__file__", None) if mod is not None else None
    if not path:
        try:
            spec = importlib.util.find_spec(name)
            path = getattr(spec, "origin", None) if spec is not None else None
        except Exception:
            path = None
    if path and str(path).endswith(".py"):
        return str(path)
    return None


def _file_record(name: str) -> Dict[str, Any]:
    """SHA-256 and git blob id of a module's file, read once per process."""
    with _FILE_LOCK:
        cached = _FILE_DIGESTS.get(name)
        if cached is not None:
            return dict(cached)
    path = _module_file(name)
    rec: Dict[str, Any] = {"module": name, "loaded": name in sys.modules}
    if path is None:
        rec.update({"sha256": None, "git_blob": None, "bytes": None, "status": "not_found"})
    else:
        try:
            with open(path, "rb") as fh:
                data = fh.read()
            rec.update({"sha256": sha256_hex(data), "git_blob": _git_blob_id(data), "bytes": len(data),
                        "status": "read"})
        except Exception as exc:
            rec.update({"sha256": None, "git_blob": None, "bytes": None, "status": "error:" + _fail_class(exc)})
    with _FILE_LOCK:
        _FILE_DIGESTS[name] = dict(rec)
    return rec


def scorer_identity() -> Dict[str, Any]:
    rec = _file_record("core.scoring")
    mod = sys.modules.get("core.scoring")
    version = getattr(mod, "__version__", None) if mod is not None else None
    matches = (rec.get("sha256") == BASELINE_SCORER_SHA256 and rec.get("git_blob") == BASELINE_SCORER_GIT_BLOB
               and version == BASELINE_SCORER_VERSION)
    return {
        "version": version,
        "sha256": rec.get("sha256"),
        "git_blob": rec.get("git_blob"),
        "loaded": bool(mod is not None),
        "baseline": {"version": BASELINE_SCORER_VERSION, "commit": BASELINE_SCORER_COMMIT,
                     "sha256": BASELINE_SCORER_SHA256, "git_blob": BASELINE_SCORER_GIT_BLOB},
        "matches_baseline": bool(matches),
    }


_UNREADABLE_VALUES = itertools.count(1)
_TEXT_SAFE = (Decimal, datetime, date)      # built-in conversions to text, no application code


def _builtin_temporal(value: Any) -> bool:
    """Whether an exact date, datetime or Decimal converts without application code: a datetime's offset comes
    only from no time zone, a built-in fixed offset or the standard library's zone database."""
    if type(value) is not datetime:
        return True
    return _zone_parts(value.tzinfo) is not None


def _zone_parts(tz: Any) -> Optional[Tuple[Any, ...]]:
    """A datetime's time zone as the plain values it holds, read without application code, or None for a time
    zone that may run any (an application tzinfo, or a built-in one holding a subclass): no zone -> ();
    a built-in fixed offset -> ("T", days, seconds, microseconds, name or None, is UTC); a standard-library
    zone -> ("Z", key or None)."""
    if tz is None:
        return ()
    if type(tz) is timezone:
        args = tz.__getinitargs__()             # the stored offset and, when one was given, the stored name
        offset = args[0]
        name = args[1] if len(args) > 1 else None
        if type(offset) is not timedelta or (name is not None and type(name) is not str):
            return None
        return ("T", offset.days, offset.seconds, offset.microseconds, name, tz is timezone.utc)
    if _ZONEINFO is not None and type(tz) is _ZONEINFO:
        key = tz.key
        return ("Z", key) if key is None or type(key) is str else None
    return None


def _plain_key(key: Any) -> str:
    """A row mapping's key for comparison: exact text as it is, a built-in scalar by its built-in text, any other
    key a marker that equals no other (never converted)."""
    tk = type(key)
    if tk is str:
        return key
    if key is None or tk is int or tk is float or tk is bool:
        return str(key)
    return "<unreadable-key:%s:%d>" % (_type_name(tk)[:40], next(_UNREADABLE_VALUES))


_ENUM_META = type(Enum)                # the standard library's Enum metaclass, exactly
MAX_SCALAR_TEXT = 64 * 1024        # a text subclass longer than this is never copied for comparison (M1)


class _NEVER_EQUAL:
    """A value that equals nothing, itself included (an unreadable scalar)."""

    __slots__ = ()

    def __eq__(self, other: Any) -> bool:
        return False

    __hash__ = object.__hash__


def _enum_value(member: Any) -> Any:
    """An Enum member's stored value, from its own instance namespace through the standard descriptor (no
    application property, metaclass or key method runs); _ABSENT when it cannot be read that way."""
    chain = _class_chain(type(member), (type, _ENUM_META))
    if chain is None:
        return _ABSENT
    ns = _instance_namespace(member, chain)
    if not ns or "_value_" not in ns:
        return _ABSENT
    return ns["_value_"]


_MAX_SCALAR_INT_BITS = 1 << 16       # an integer subclass larger than this is never copied (M1)


def _builtin_scalar(value: Any) -> Any:
    """A scalar as the exact built-in value it holds: a subclass of int, float or str (numpy's included) is
    read through the base type's own conversion (int.__index__, float.__float__, str.__str__ called on the
    base, so no override runs), so its __eq__, __hash__ or __repr__ never decides a comparison."""
    tv = type(value)
    if value is None or tv is bool or tv is int or tv is float or tv is str:
        return value
    if _subtype(tv, int):
        if int.bit_length(value) > _MAX_SCALAR_INT_BITS:
            return _NEVER_EQUAL()           # never copied whole (M1); equals nothing
        return int.__index__(value)
    if _subtype(tv, float):
        return float.__float__(value)
    if _subtype(tv, str):
        if str.__len__(value) > MAX_SCALAR_TEXT:
            return _NEVER_EQUAL()           # never copied whole (M1); equals nothing
        return str.__str__(value)
    return value


def _plain(value: Any, strict: bool = True) -> Any:
    """A value as plain JSON for comparison and the receipt. Built-in containers and scalars as they are; a
    dataclass by its fields. For a row value (`strict`), any other value is never converted or read (its
    __str__ or other methods could change what production publishes): it becomes a marker that equals no
    other, so it never matches. For the process's own configuration (not strict), another container is a
    constant marker and another value its text, so a configuration reads the same each time."""
    tv = type(value)
    if _subtype(tv, Enum):
        if not strict:
            return value.value          # the process's own configuration
        member = _enum_value(value)     # a row value: its stored value, read without application code
        if member is _ABSENT or not _type_in(type(member), _SAFE_KEY_TYPES):
            # a member whose value is not a built-in scalar is never expanded (M1): its payload is not read
            return "<unreadable:%s:%d>" % (_type_name(tv)[:40], next(_UNREADABLE_VALUES))
        value = member
        tv = type(value)
    if tv is list or tv is tuple or tv is set or tv is frozenset:
        return [_plain(v, strict) for v in value]
    if tv is dict:
        if strict:
            pairs = [(_plain_key(k), v) for k, v in value.items()]
            return {k: _plain(v, strict) for k, v in sorted(pairs, key=lambda kv: kv[0])}
        return {str(k): _plain(v, strict) for k, v in sorted(value.items(), key=lambda kv: str(kv[0]))}
    if value is None or tv is bool or _subtype(tv, int) or _subtype(tv, float) or _subtype(tv, str):
        value = _builtin_scalar(value)          # a subclass's own value, through the base type's method
        if type(value) is _NEVER_EQUAL:
            return "<unreadable:text:%d>" % next(_UNREADABLE_VALUES)
        if type(value) is float and not math.isfinite(value):
            return {"$float": str(value)}
        return value
    # a dataclass is traversed only for the process's own configuration (never for a row value: its fields
    # and attribute reads are application code)
    fields_of = getattr(tv, "__dataclass_fields__", None) if not strict else None
    if isinstance(fields_of, dict):
        # a dataclass (the scorer's resolved ScoringConfig): its fields as resolved at import
        return {str(name): _plain(getattr(value, name, None), strict) for name in sorted(fields_of)}
    if _type_in(tv, _TEXT_SAFE) and _builtin_temporal(value):
        return str(value)[:MAX_TEXT]
    if strict:
        return "<unreadable:%s:%d>" % (_type_name(tv)[:40], next(_UNREADABLE_VALUES))
    if isinstance(value, (Mapping, list, tuple, set, frozenset)):
        return "<unreadable:" + _type_name(tv)[:40] + ">"
    return str(value)[:MAX_TEXT]


def _effective_readings() -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for label, module, attr, call in _EFFECTIVE_READERS:
        mod = sys.modules.get(module)
        if mod is None:
            out[label] = {"status": "not_loaded"}
            continue
        try:
            obj = getattr(mod, attr)
            out[label] = {"value": _plain(obj() if call else obj, strict=False)}
        except Exception as exc:
            out[label] = {"status": "error:" + _fail_class(exc)}
    weights = None
    try:
        scoring = sys.modules.get("core.scoring")
        if scoring is not None:
            w = scoring.get_weights_for_horizon(scoring.Horizon.MONTH).as_factor_weights_map()
            weights = {str(k): float(v) for k, v in dict(w).items()}
    except Exception as exc:
        out["scoring.monthly_weights"] = {"status": "error:" + _fail_class(exc)}
    if weights is not None:
        reg_ok = all(abs(weights.get(k, -1.0) - v) < 1e-9 for k, v in REGISTERED_MONTHLY_WEIGHTS.items()) and \
            all(abs(v) < 1e-12 for k, v in weights.items() if k not in REGISTERED_MONTHLY_WEIGHTS)
        out["scoring.monthly_weights"] = {"value": weights, "matches_registered": bool(reg_ok)}
    return out


def configuration_unreadable(manifest: Any) -> bool:
    """Whether a resolved reading of this manifest failed (its configuration is then not fully known)."""
    effective = manifest.get("effective") if isinstance(manifest, Mapping) else None
    if not isinstance(effective, Mapping):
        return True
    return any(isinstance(v, Mapping) and str(v.get("status") or "").startswith("error")
               for v in effective.values())


def configuration_manifest() -> Dict[str, Any]:
    """The allowlisted settings (raw value or null) and the resolved readings, with their digest."""
    names = {name: (os.getenv(name) if os.getenv(name) is not None else None) for name in CONFIG_ALLOWLIST}
    body = {"allowlist": list(CONFIG_ALLOWLIST), "env": names, "effective": _effective_readings()}
    body_digest = digest(body)
    return {**body, "sha256": body_digest}


_CONFIG_CACHE: List[Optional[str]] = [None]


def configuration_digest() -> str:
    """The configuration digest now (the manifest's sha256), from the allowlisted settings and every resolved
    reading's current value, computed afresh on each call (no memo: a reading can change without its reader
    object changing). Used at scoring time and at settlement's publication decision."""
    return configuration_manifest()["sha256"]


def _config_digest_cached() -> str:
    v = _CONFIG_CACHE[0]
    if v is None:
        v = configuration_manifest()["sha256"]
        _CONFIG_CACHE[0] = v
    return v


def source_manifest() -> Dict[str, Any]:
    files = {name: _file_record(name) for name in SOURCE_MODULES}
    return {"files": files, "sha256": digest(files)}


def _reset_caches() -> None:
    """Tests only: forget the per-process readings (worker, files, flags, configuration)."""
    with _WORKER_LOCK:
        _WORKER.clear()
    with _FILE_LOCK:
        _FILE_DIGESTS.clear()
    _STAMPING[0] = None
    _CONFIG_CACHE[0] = None


# --------------------------------------------------------------------------
# The collector (one per opted-in request; the engine reports into it)
# --------------------------------------------------------------------------
_COLLECTOR: "contextvars.ContextVar[Optional[Collector]]" = contextvars.ContextVar(
    "tfb_producer_receipt_collector", default=None)

current = _COLLECTOR.get        # the engine's hook: one ContextVar read; None unless a request opted in

# The route candidate (root_proxy, advanced_proxy, adapter) being fetched, set by the route only for an
# opted-in request. Child tasks inherit it, so every event names the candidate it served; only the selected
# candidate's events can be evidence for a published row (A5).
_CANDIDATE: "contextvars.ContextVar[Optional[str]]" = contextvars.ContextVar("tfb_producer_receipt_candidate",
                                                                             default=None)


# An engine fetch whose result its caller may still discard on an exception (the external-rows merge path):
# events recorded inside it name the attempt, and a discarded attempt's events are never evidence (A5).
_ATTEMPTS: "contextvars.ContextVar[Tuple[int, ...]]" = contextvars.ContextVar("tfb_producer_receipt_attempts",
                                                                            default=())
_ATTEMPT_SEQ = itertools.count(1)


def begin_attempt() -> Tuple[Any, int]:
    attempt = next(_ATTEMPT_SEQ)
    return _ATTEMPTS.set(_ATTEMPTS.get() + (attempt,)), attempt


def end_attempt(token: Any) -> None:
    try:
        _ATTEMPTS.reset(token)
    except Exception:  # pragma: no cover - a token from another context
        _ATTEMPTS.set(())


def set_candidate(label: Optional[str]) -> Any:
    return _CANDIDATE.set(label)


def reset_candidate(token: Any) -> None:
    try:
        _CANDIDATE.reset(token)
    except Exception:  # pragma: no cover - a token from another context
        _CANDIDATE.set(None)


_SCORER_CHECK: Dict[Tuple[int, int], bool] = {}


def executing_scorer_is_baseline() -> bool:
    """Whether the callable the engine actually invokes for scoring is core.scoring.compute_scores as defined
    in the loaded core/scoring.py (whose file the baseline check hashes); a substitute never is (E2)."""
    eng = sys.modules.get("core.data_engine_v2")
    scoring = sys.modules.get("core.scoring")
    fn = getattr(eng, "_scoring_compute_scores", None) if eng is not None else None
    base = getattr(scoring, "compute_scores", None) if scoring is not None else None
    key = (id(fn), id(base))
    hit = _SCORER_CHECK.get(key)
    if hit is not None:
        return hit
    ok = False
    try:
        code = getattr(fn, "__code__", None)
        ok = bool(fn is not None and fn is base and code is not None
                  and getattr(fn, "__module__", None) == "core.scoring"
                  and os.path.abspath(code.co_filename) == os.path.abspath(getattr(scoring, "__file__", "") or ""))
    except Exception:
        ok = False
    if len(_SCORER_CHECK) > 64:
        _SCORER_CHECK.clear()
    _SCORER_CHECK[key] = ok
    return ok


def _readable_row(row: Any) -> bool:
    """A row the receipt may read fields of by name: an exact dict whose keys are all exact text or built-in
    scalars (a lookup then compares built-in keys only: no application __hash__ or __eq__ runs)."""
    return type(row) is dict and not _unsafe_keys(row)


def _settling(row: Any, decided: Any = None) -> bool:
    """Whether this scoring is a settlement iterate. `decided`: the engine's own branch decision, carried from
    the scorer (exactly True or False). Without it, the flag's truth value when it is a built-in scalar; any
    other value, or a row whose keys cannot be read safely, counts as settling (a publication choice is then
    required: never verified by default). The flag is never truth-tested on an application object."""
    if type(decided) is bool:
        return decided
    if not _readable_row(row):
        return True
    truth = _flag_truth(row.get("_f7_settlement_active"))
    return True if truth is None else truth


def _flag_truth(v: Any) -> Optional[bool]:
    """The settlement flag's truth value exactly as the engine reads it (`if row.get(flag)`), for the exact types
    that can be truth-tested without application code: None, bool, int, float, str, list, tuple, dict, and
    NumPy's int64 and float64 (C-level truth). None for any other value: it is never truth-tested here, a
    scoring with it counts as settling, and a row carrying it has no guard."""
    t = type(v)
    if v is None:
        return False
    if t is bool or t is int or t is float or t is str:
        return bool(v)
    if t is list:
        return list.__len__(v) > 0
    if t is tuple:
        return tuple.__len__(v) > 0
    if t is dict:
        return dict.__len__(v) > 0
    np = sys.modules.get("numpy")
    if np is not None and (t is getattr(np, "int64", None) or t is getattr(np, "float64", None)):
        return bool(v)
    return None


def _plain_scalar(value: Any) -> Any:
    """A projected A5 field (a score, a source label, a price): every one is a scalar, so a container or any
    other structured value is never expanded (M1) and becomes a marker that equals no other (the row is then
    refused). Scalars, scalar subclasses and Enum members go through _plain."""
    tv = type(value)
    if value is None or tv is bool or _subtype(tv, int) or _subtype(tv, float) or _subtype(tv, str) \
            or _subtype(tv, Enum):
        return _plain(value)
    return "<unreadable:%s:%d>" % (_type_name(tv)[:40], next(_UNREADABLE_VALUES))


def identity_fields(row: Any) -> Dict[str, Any]:
    if not _readable_row(row):
        return {}
    return {k: _plain_scalar(row.get(k)) for k in IDENTITY_FIELDS if row.get(k) is not None}


def _row_symbol(row: Any) -> str:
    if not _readable_row(row):
        return ""
    for key in ("symbol", "requested_symbol", "ticker"):
        v = row.get(key)
        if not _type_in(type(v), (str, int, float, bool)):
            continue                    # any other value is never converted (its methods could run)
        if v:
            return _symbol_text(v)[:64]     # bounded: a long text is never stripped or upper-cased whole (M1)
    return ""


def _symbol_form(x: Any) -> str:
    """A symbol named by a caller, as a bounded name (_symbol_text, cut to 64 characters): None and empty or
    false scalars name nothing; no value is converted whole or through application code (M1)."""
    if x is None or (_type_in(type(x), (str, int, float, bool)) and not x):
        return ""
    return _symbol_text(x)[:64]


def _patch_summary(patch: Any) -> Dict[str, Any]:
    if not isinstance(patch, Mapping):
        return {}
    out: Dict[str, Any] = {}
    for key in PATCH_SUMMARY_FIELDS:
        if key in patch:
            v = patch.get(key)
            out[key] = _plain(v.value if isinstance(v, Enum) else v)
    return out


def _weights_for(patch: Any, captured_row: Optional[Mapping[str, Any]]) -> Optional[Dict[str, Any]]:
    """The weights core.scoring actually used for this patch (design 7.3): the horizon preset (settings=None,
    as the engine calls it), with the flow weight when the scorer's own flow conditions hold and a flow read
    exists, then only the factors with a positive weight and a non-blank component score, renormalized to sum
    to 1. Also whether those weights and the patch's component scores reproduce overall_score_raw within its
    0.01 rounding."""
    scoring = sys.modules.get("core.scoring")
    if scoring is None or not isinstance(patch, Mapping):
        return None
    try:
        label = patch.get("horizon_label")
        label = label.value if isinstance(label, Enum) else label
        horizon = scoring.Horizon(label) if label is not None else scoring.Horizon.MONTH
        weights = scoring.get_weights_for_horizon(horizon)
        flow_score: Optional[float] = None
        flow_conditions = False
        try:
            flow_conditions = bool(scoring._flow_score_enabled() and captured_row is not None
                                   and scoring._is_decision_symbol_row(captured_row))
            if flow_conditions:
                flow_score = scoring.compute_flow_score(captured_row)
        except Exception:
            flow_conditions, flow_score = False, None
        if flow_score is not None and float(weights.w_flow) <= 0.0:
            weights = _dc_replace(weights, w_flow=scoring._flow_score_weight()).normalize()
        preset = {str(k): float(v) for k, v in dict(weights.as_factor_weights_map()).items()}
        components: Dict[str, Optional[float]] = {}
        for name in preset:
            if name == "flow_score":
                components[name] = flow_score
            else:
                v = patch.get(name)
                components[name] = float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) \
                    and math.isfinite(float(v)) else None
        used = {k: w for k, w in preset.items() if w > 0 and components.get(k) is not None}
        total = sum(used.values())
        # the scorer's own sufficiency rule (core.scoring: at least two weighted parts, or 0.40 of weight)
        insufficient = not (used and (len(used) >= 2 or total >= 0.40))
        if insufficient:
            # the scorer's own insufficient-input fallback: recorded as such, never as contributing weights
            return {"horizon": horizon.value, "status": "insufficient_inputs", "flow_conditions": flow_conditions,
                    "preset": preset, "contributing": {}, "overall_score_raw": _plain(patch.get("overall_score_raw")),
                    "reproduced_raw": None, "reproduces_raw": None}
        normalized = {k: (w / total) for k, w in used.items()} if total > 0 else {}
        reproduced: Optional[float] = None
        raw = patch.get("overall_score_raw")
        check: Any = None
        if normalized:
            base01 = sum(normalized[k] * float(components[k] or 0.0) / 100.0 for k in normalized)
            reproduced = round(100.0 * min(1.0, max(0.0, base01)), 2)
            if isinstance(raw, (int, float)) and not isinstance(raw, bool):
                check = abs(float(raw) - reproduced) <= 0.01 + 1e-9
        return {"horizon": horizon.value, "status": "computed", "flow_conditions": flow_conditions,
                "flow_score": _plain(flow_score), "preset": preset,
                "contributing": {k: {"score": components[k], "weight": normalized[k]} for k in sorted(normalized)},
                "overall_score_raw": _plain(raw), "reproduced_raw": reproduced, "reproduces_raw": check,
                "risk_penalty_strength": float(weights.risk_penalty_strength),
                "confidence_penalty_strength": float(weights.confidence_penalty_strength),
                "risk_penalty_neutral": float(weights.risk_penalty_neutral),
                "confidence_penalty_neutral": float(weights.confidence_penalty_neutral)}
    except Exception as exc:
        return {"status": "error:" + _fail_class(exc)}


def scoring_proof(row: Any, patch: Any, captured: Any, consumed: Optional[Mapping[str, Any]] = None,
                  choice_required: bool = False, config_before: Optional[str] = None,
                  env_before: Optional[int] = None) -> Dict[str, Any]:
    """The proof of one canonical scoring, computed ONCE from the actual scorer input (the row object as the
    scorer received it, before the patch is written) and shared by the receipt event and the provenance
    stamp, so a fresh check and a later reuse can never disagree.

    `consumed`: settings the scoring path read before the scorer ran, as it read them; each must equal its
    reading in the very manifest whose digest this proof records (one read of the configuration), or the
    proof is incomplete. `config_before`: the configuration digest read right before the scorer ran; a
    different digest after it (a setting changed while it ran) makes the proof incomplete, and so does any
    resolved reading the manifest could not read. `env_before`: the environment change count read with it;
    any environment change while the scorer ran (even one restored before the second read) makes the proof
    incomplete. `choice_required`: the engine's pipeline scored this row and a publication choice must
    follow before the scoring can be evidence. Never raises."""
    proof: Dict[str, Any] = {"input_sha256": captured[0] if captured else None,
                             "unreplayable": bool(captured[2]) if captured and len(captured) > 2 else False,
                             "scorer_callable_ok": executing_scorer_is_baseline(),
                             "config_sha256": None, "output_sha256": None, "output_replay_sha256": None,
                             "pdata": None, "weights": None, "choice_required": bool(choice_required)}
    manifest: Optional[Mapping[str, Any]] = None
    try:
        manifest = configuration_manifest()
        proof["config_sha256"] = manifest["sha256"]
        if configuration_unreadable(manifest):
            proof["config_unreadable"] = True
        if config_before is not None and config_before != manifest["sha256"]:
            proof["config_changed"] = True
        if env_before is not None and (env_before < 0 or env_before != env_generation()):
            proof["config_changed"] = True  # a change while the scorer ran, or the observer is not active
    except Exception as exc:
        proof["config_error"] = _fail_class(exc)
    if consumed is not None:
        proof["consumed"] = _plain_json(dict(consumed))
        proof["consumed_ok"] = _consumed_as_configured(consumed, manifest)
    if isinstance(patch, Mapping):
        try:
            encoded_patch = encode_value(dict(patch))
            # in parts (M1): the bytes are kept only when one evidence record can hold them; a larger output
            # leaves the proof incomplete (never stamped, never verified)
            out_sha, pdata, _n = _digest_and_bytes(encoded_patch, MAX_RECORD_RAW_BYTES)
            proof["output_sha256"] = out_sha
            if pdata is None:
                proof["patch_error"] = "oversize"
            else:
                proof["pdata"] = bytes(pdata)
            proof["output_replay_sha256"] = replay_digest(encoded_patch)
        except Exception as exc:
            proof["patch_error"] = _fail_class(exc)
        # the scorer's flow conditions are read again only from an input that is replayable (exact built-in
        # values: no application conversion can run twice); otherwise the proof stays incomplete
        if captured is not None and not proof["unreplayable"]:
            proof["weights"] = _weights_for(patch, row if type(row) is dict else None)
    return proof


_CONSUMED_READINGS = {"settle_mode": "engine.settle_mode"}


def _effective_value(effective: Any, label: str) -> Tuple[bool, Any]:
    """(found, value) of one resolved reading of a configuration manifest."""
    entry = effective.get(label) if isinstance(effective, Mapping) else None
    if not isinstance(entry, Mapping) or "value" not in entry:
        return False, None
    return True, entry["value"]


def _consumed_as_configured(consumed: Mapping[str, Any], manifest: Optional[Mapping[str, Any]]) -> bool:
    """Whether every setting the scoring path consumed equals its reading in this manifest (the one whose
    digest the proof records). An unknown setting, or one the manifest could not read, is False."""
    if not isinstance(manifest, Mapping):
        return False
    try:
        for name, value in consumed.items():
            label = _CONSUMED_READINGS.get(str(name))
            found, configured = _effective_value(manifest.get("effective"), label) if label else (False, None)
            if not found or _plain(value, strict=False) != configured:
                return False
        return True
    except Exception:
        return False


def proof_complete(proof: Any) -> bool:
    """Whether a scoring's proof is complete and sound enough to stamp (and to verify fresh)."""
    if not isinstance(proof, Mapping) or proof.get("failed") or proof.get("records_ok") is False:
        return False
    if proof.get("consumed_ok") is False:
        return False            # a setting the scoring path read differs from the configuration it records
    if proof.get("config_changed") or proof.get("config_unreadable") or proof.get("config_error"):
        return False            # the configuration moved while the scorer ran, or a reading of it failed
    weights = proof.get("weights")
    if not isinstance(weights, Mapping):
        return False
    status = weights.get("status")
    if status == "insufficient_inputs":
        # the scorer's own explicit fallback: no contributing weights, nothing to reproduce
        weights_ok = weights.get("contributing") == {} and weights.get("reproduces_raw") is None
    else:
        # computed weights must affirmatively reproduce overall_score_raw
        weights_ok = status == "computed" and weights.get("reproduces_raw") is True
    return bool(proof.get("input_sha256") and proof.get("output_sha256") and proof.get("output_replay_sha256")
                and proof.get("config_sha256") and proof.get("scorer_callable_ok") is True
                and not proof.get("unreplayable") and not proof.get("patch_error") and weights_ok)


def scored_fields(row: Any) -> Dict[str, Any]:
    """The published scored fields of a row (A5), as plain JSON values; a field the row lacks is absent."""
    out: Dict[str, Any] = {}
    if not _readable_row(row):
        return out                      # any other row type, or keys of other types: never read
    for key in SCORED_FIELDS:
        if key in row:
            out[key] = _plain_scalar(row.get(key))      # an Enum member's stored value, read without app code
    return out


def _same_identity(published: Mapping[str, Any], recorded: Any) -> bool:
    """The published row's identity fields (its price) equal what the evidence recorded for its candidate, in
    both directions: a field present on one side only (a price published empty, or removed, against a recorded
    price) is a difference, and values compare by type and exact value."""
    recorded = recorded if isinstance(recorded, Mapping) else {}
    return _typed_mapping_equal(published or {}, recorded)


def _typed_mapping_equal(a: Any, b: Any) -> bool:
    """Two mappings with the same keys and typed-equal values (_typed_equal)."""
    if not isinstance(a, Mapping) or not isinstance(b, Mapping) or len(a) != len(b):
        return False
    for key, value in a.items():
        if key not in b or not _typed_equal(value, b.get(key)):
            return False
    return True


def _typed_equal(a: Any, b: Any) -> bool:
    """Equal values of the same JSON kind: a number equals a number of exactly equal value (int or float, no
    rounding: 2**53 + 1 never equals 2**53), never text or a boolean; text equals text; a boolean equals a
    boolean; None equals None."""
    numeric = (int, float)
    a, b = _builtin_scalar(a), _builtin_scalar(b)   # exact values: no subclass's __eq__ ever decides
    if isinstance(a, bool) or isinstance(b, bool):
        return isinstance(a, bool) and isinstance(b, bool) and a == b
    if isinstance(a, numeric) and isinstance(b, numeric):
        return a == b                   # exact: int and float compare by value, without rounding to a float
    if isinstance(a, numeric) or isinstance(b, numeric):
        return False
    if isinstance(a, str) or isinstance(b, str):
        return isinstance(a, str) and isinstance(b, str) and a == b
    try:
        return type(a) is type(b) and a == b
    except Exception:
        return False


def _same_scored(published: Mapping[str, Any], recorded: Any) -> bool:
    """Every scored field the published row has equals the recorded value (missing on either side: no match)."""
    if not isinstance(recorded, Mapping) or not published:
        return False
    for key, value in published.items():
        if key not in recorded or not _typed_equal(value, recorded.get(key)):
            return False
    return True


# every name the routes' projections accept for a row's symbol (field names compared lower-case, letters and
# digits only: "Requested Symbol", "requested-symbol" and "requested_symbol" are one field)
_SYMBOL_FIELDS = frozenset({"symbol", "requestedsymbol", "ticker", "code", "instrument", "security",
                            "symbolcode", "symbolnormalized"})
_SYMBOL_NEST_DEPTH = 3          # the projections read nested mappings (quote, snapshot, ...) this deep
_SYMBOL_FIELD_NAMES: Dict[str, bool] = {}
_SCALARS = (str, int, float, bool, type(None))


_ASCII_ALNUM = frozenset("abcdefghijklmnopqrstuvwxyz0123456789")
_LONGEST_SYMBOL_FIELD = max(map(len, _SYMBOL_FIELDS))


def _is_symbol_field(name: Any) -> bool:
    """Whether the routes' projections read this field as a symbol alias (lower-cased, letters and digits
    only). A long name is scanned without being copied or cached (M1), stopping once it has more letters and
    digits than any alias, so padding cannot hide an alias. Exact text only: a text subclass's lower() is
    application code, and its answer is never cached (row_symbols names such a field unchecked)."""
    if type(name) is not str:
        return False
    if len(name) > 64:
        kept: List[str] = []
        for ch in name:
            for c in ch.lower():
                if c in _ASCII_ALNUM:
                    kept.append(c)
                    if len(kept) > _LONGEST_SYMBOL_FIELD:
                        return False
        return "".join(kept) in _SYMBOL_FIELDS
    hit = _SYMBOL_FIELD_NAMES.get(name)
    if hit is None:
        hit = re.sub(r"[^a-z0-9]+", "", name.lower()) in _SYMBOL_FIELDS
        if len(_SYMBOL_FIELD_NAMES) < 8192:
            _SYMBOL_FIELD_NAMES[name] = hit
    return hit


def row_symbols(row: Any, _depth: int = 0) -> set:
    """Every symbol a row names, upper-cased: under any alias the routes' projections accept for its symbol
    (symbol, requested_symbol, ticker, code, instrument, security, symbol_code, symbol_normalized, in any
    spelling), including the nested mappings a projection reads fields from; any mapping type."""
    names: set = set()
    if type(row) is not dict:
        if _mapping_type(type(row)):    # any other mapping type is never read: it cannot name one symbol
            names.add("<UNCHECKED:" + _type_name(type(row))[:40].upper() + ">")
        return names
    for field_name, value in row.items():
        tf = type(field_name)
        if tf is not str and not (field_name is None or tf is int or tf is float or tf is bool):
            # a field name of another type (a text subclass, an application object): production may read
            # it as any alias, so it may name any symbol (never converted or classified)
            names.add("<UNCHECKED:FIELD>")
            continue
        if _is_symbol_field(field_name):
            # a symbol field names its value, whatever its type: a mapping, a sequence or any other
            # value is a marker (never read)
            text = _symbol_text(value)
            if text:
                names.add(text)
            continue
        if type(value) is dict:
            if _depth < _SYMBOL_NEST_DEPTH:
                names |= row_symbols(value, _depth + 1)
            continue
        if not _type_in(type(value), _SCALARS) and _mapping_type(type(value)):
            if _depth < _SYMBOL_NEST_DEPTH:
                names.add("<UNCHECKED:" + _type_name(type(value))[:40].upper() + ">")
            continue
    return names


_MAX_SYMBOL_TEXT = 1024


def _symbol_text(value: Any) -> str:
    """A symbol field's value as a name: text and scalars stripped and upper-cased whole, up to
    _MAX_SYMBOL_TEXT characters. A longer value, or any other type, cannot be checked conclusively within
    bounded memory and is named by a marker no real symbol has: it can never supply a symbol's lineage, and
    beside any other name it makes the row ambiguous."""
    tv = type(value)
    if value is None or (tv is str and value == ""):
        return ""
    if tv is str:
        return value.strip().upper() if len(value) <= _MAX_SYMBOL_TEXT else "<UNCHECKED:TEXT>"
    if tv is int or tv is float or tv is bool:
        return str(value).strip().upper()
    return "<UNCHECKED:" + _type_name(tv)[:40].upper() + ">"     # never converted or read


_ROW_LIST_KEYS = ("row_objects", "rows", "data", "items", "records", "quotes", "results")


def _rows_of(value: Any) -> List[Mapping[str, Any]]:
    """The rows of a list, or of the row lists an envelope carries (its row_objects, rows, data, items,
    records, quotes or results, when they are lists of mappings); a keyed result's rows."""
    tv = type(value)                    # dispatched on the actual type: no application __class__ is read
    if _subtype(tv, list) or _subtype(tv, tuple):
        return [r for r in (_plain_rows(value) or ()) if _mapping_type(type(r))]
    if _subtype(tv, dict):
        # an envelope: only a dict that reads like the built-in (a subclass iterating other rows than its
        # storage holds is never read) and whose keys are safe to look up
        if (tv is not dict and not _reads_like(value, dict, _MAPPING_READS)) or _unsafe_keys(value):
            raise ReceiptUnreadable(_type_name(tv))
        out: List[Mapping[str, Any]] = []
        for key in _ROW_LIST_KEYS:
            rows = dict.get(value, key)             # dict's own lookup: a subclass's overrides never run
            tr = type(rows)
            if _subtype(tr, list) or _subtype(tr, tuple):
                out.extend(r for r in (_plain_rows(rows) or ()) if _mapping_type(type(r)))
            elif _mapping_type(tr) or _subtype(tr, set) or _subtype(tr, frozenset):
                raise ReceiptUnreadable(_type_name(tr))
        return out
    if _mapping_type(tv) or _subtype(tv, set) or _subtype(tv, frozenset):
        raise ReceiptUnreadable(_type_name(tv))      # never read: the caller's guard poisons the evidence
    return []


def _ambiguous(entries: Any) -> set:
    counts: Dict[str, int] = {}
    out: set = set()
    unchecked = False
    for names in entries:
        if len(names) > 1:
            out |= names                       # one entry naming several symbols
        for name in names:
            counts[name] = counts.get(name, 0) + 1
            if name.startswith("<UNCHECKED"):
                unchecked = True
    out.update(name for name, n in counts.items() if n > 1)
    if unchecked:
        out.update(counts)                     # an entry that could not be read may name any of them
    return out


def ambiguous_symbols(rows: Any) -> set:
    """The symbols of a row list no served evidence can be bound to, decided before any projection, mapping,
    slice or de-duplication can discard which row named what: a symbol two rows name, and every symbol of a
    row that names several (conflicting aliases)."""
    return _ambiguous(row_symbols(row) for row in (_plain_rows(rows) or ()))


def ambiguous_keyed(result: Any) -> set:
    """The same for a keyed result (symbol -> row): each entry names its key and every symbol its row names."""
    if not isinstance(result, Mapping):
        return set()
    return ambiguous_pairs(_base_items(result))     # dict's own entries; any other mapping type raises, unread


def ambiguous_pairs(pairs: Any) -> set:
    """The same for (key, row) pairs recorded as they were read (no mapping is built from them, so no key is
    hashed again): each pair names its key (exact text or a scalar; any other key is a marker, never
    converted) and every symbol its row names."""

    def names(key: Any, row: Any) -> set:
        out = row_symbols(row)
        text = _symbol_text(key)
        if text:
            out.add(text)
        return out

    return _ambiguous(names(k, v) for k, v in pairs)


def ambiguous_maps(payload: Any, is_meta: Any, is_token: Any, _depth: int = 0) -> set:
    """The ambiguous symbols of every symbol map inside a payload, before an extractor reads its rows and
    drops the keys: a mapping whose keys (meta keys aside) all look like symbols (`is_token`) and whose values
    are all mappings; each entry names its key and its row's symbols (ambiguous_keyed). A numeric index map
    is not a symbol map."""
    found: set = set()
    if _depth > 8:
        return found
    if isinstance(payload, (list, tuple)):
        for item in payload:
            if isinstance(item, (Mapping, list, tuple)):
                found |= ambiguous_maps(item, is_meta, is_token, _depth + 1)
        return found
    if not isinstance(payload, Mapping):
        return found
    keyed = True
    for k, v in payload.items():
        if (_type_in(type(v), _SCALARS) or not isinstance(v, Mapping)) and not is_meta(k):
            keyed = False                   # a row, or any other mapping: not a symbol map
            break
    if keyed:
        entries = {k: v for k, v in payload.items() if not is_meta(k)}
        if entries and not all(str(k).isdigit() for k in payload) and \
                all(isinstance(v, Mapping) and is_token(k) for k, v in entries.items()):
            found |= ambiguous_keyed(entries)
    for v in payload.values():
        if not _type_in(type(v), _SCALARS) and isinstance(v, (Mapping, list, tuple)):
            found |= ambiguous_maps(v, is_meta, is_token, _depth + 1)
    return found


_SUPPLY_EXEMPT = frozenset({"last_updated_utc", "last_updated_riyadh"})
_MAX_TIMESTAMP_TEXT = 64


def _scalar_timestamp(v: Any) -> bool:
    """A value the timestamp exemptions may skip: None, or exact text of at most _MAX_TIMESTAMP_TEXT characters
    (the engine's own ISO stamps). Any other value under a timestamp name (a mapping, a list, a long text) is
    content like any other field: production can read it (nested values, aliases), so it is never skipped."""
    return v is None or (type(v) is str and str.__len__(v) <= _MAX_TIMESTAMP_TEXT)
_DENIED = frozenset((-1,))          # a lineage no serve has: never admissible (denied or truncated provenance)


_INCOMPLETE_DIGESTS = itertools.count(1)


def row_content_digest(row: Mapping[str, Any], exclude: frozenset = frozenset()) -> str:
    """A row's content as one digest, taken when it is held: canonical and type-preserving (True, 1 and 1.0
    differ), every nested value by value, timestamps aside; streamed, so its memory is bounded (M1). A later
    change to the row, in place or by replacement, gives another digest. A row the encoding cannot represent
    completely (nesting past MAX_ENCODE_DEPTH, a mapping past MAX_STREAMED_KEYS, a key that is not text, a
    value of an unknown type, a refused set) gets a digest that equals no other, not even its own next one:
    such a row can never be matched, by its object or by its content; so does a row of any type but dict
    (never read). The digest is the canonical content, then "|", then the order of every mapping's keys
    (`_key_order_digest`): the content index compares the first part across orders, publication the whole.
    `exclude`: further fields left out."""
    body = _ContentView(row, exclude)
    if not body.plain:
        return "incomplete-%d" % next(_INCOMPLETE_DIGESTS)
    issues: List[str] = _Issues()
    if _fits(body):
        value = sha256_hex(canonical_bytes(encode_value(body, issues)))     # the view itself: no key re-hashed
    else:
        value = _digest_parts(_encoded_iter(body, issues), 0)[0]
    if issues:
        return "incomplete-%d" % next(_INCOMPLETE_DIGESTS)
    order = _key_order_digest(body)
    if order is None:
        return "incomplete-%d" % next(_INCOMPLETE_DIGESTS)
    return value + "|" + order


def _key_order_digest(value: Any) -> Optional[str]:
    """What the canonical encoding leaves out of a row's published form, as one digest: the order of every
    mapping's keys (the route's projections read aliases in iteration order, the last of two spellings of a
    field winning), a set's iteration order and whether it is a set or a frozenset, and whether binary data is
    bytes or bytearray (each publishes differently). Two rows that differ in any of these never match.
    Streamed over the row in place (M1); None for a shape the encoding refused anyway (too deep)."""
    h = hashlib.sha256()

    def enter(v: Any) -> Optional[Any]:
        """Write a container's own order mark (a mapping's keys) and return an iterator over its children."""
        tv = type(v)
        if tv is dict or tv is _ContentView:
            h.update(b"{")
            for k in v:
                _feed_order_key(h, k)
            h.update(b"}")
            return iter(v.values())
        if tv is list or tv is tuple:
            h.update(b"[")
            return iter(v)
        return None                     # scalars; sets are written sorted, so their order is not observable

    stack: List[Any] = [enter(value)]
    while stack:
        child = next(stack[-1], _ORDER_END)
        if child is _ORDER_END:
            stack.pop()
            h.update(b"]")
            continue
        tc = type(child)
        if tc is set or tc is frozenset:
            # published as its iteration order shows, and a set and a frozenset publish differently
            h.update(b"S(" if tc is set else b"F(")
            for member in child:
                data = canonical_bytes(encode_value(member))
                h.update(len(data).to_bytes(8, "big"))
                h.update(data)
                del data                # released before descending: one member's bytes at a time (M1)
                _feed_member_order(h, member, 0, tc is frozenset)
            h.update(b")")
            continue
        if tc is bytes or tc is bytearray:
            h.update(b"B" if tc is bytes else b"A")     # same encoded content, different published forms
            continue
        if not _type_in(tc, (dict, list, tuple)):
            continue
        if len(stack) > MAX_ENCODE_DEPTH:
            return None
        it = enter(child)
        if it is not None:
            stack.append(it)            # one iterator per open level: bounded by the depth, never the width
    return h.hexdigest()


_ORDER_END = object()


_TEXT_MEMBER_TYPES = (str, int, float, bool, type(None), bytes, Decimal, datetime, date, tuple, frozenset)


def _feed_member_order(h: Any, member: Any, depth: int, textual: bool = False) -> None:
    """The iteration order inside a set member (a tuple or frozenset, recursively): the canonical encoding
    sorts a nested frozenset, but its published form shows the order it iterates in. `textual`: the member is
    inside a frozenset, which the route publishes as its text (repr), so what that text shows beyond the
    canonical encoding is fed too: a datetime's fold and time zone, and every member's exact type (a numpy
    scalar's text is not its float's). A set is published as a list of its members' values: none of this."""
    tm = type(member)
    if textual:
        h.update(b"Y" + _type_module(tm)[:80].encode("utf-8", "replace")[:80] + b"." +
                 _type_qualname(tm)[:80].encode("utf-8", "replace")[:80] + b";")
        if not (_type_in(tm, _TEXT_MEMBER_TYPES) or _type_module(tm) == "numpy"):
            # an application type's text can show state its value does not (21 USD, 21 SAR): such a member's
            # frozenset never matches
            h.update(b"app:%d;" % next(_INCOMPLETE_DIGESTS))
        if tm is datetime:
            # what its text shows of fold and zone, from the plain values the zone holds (never its repr:
            # a long zone name is streamed in bounded slices, M1)
            h.update(b"D" + bytes((member.fold,)))
            parts = _zone_parts(member.tzinfo)
            if parts == ("Z", None):
                # a zone loaded from a file has no key, and its text names the file, which it does not hold:
                # a mark that equals no other, so such a frozenset never matches
                h.update(b"unkeyed:%d;" % next(_INCOMPLETE_DIGESTS))
            for part in (parts if parts is not None else ("?",)):
                if part is None or type(part) is bool or type(part) is int:
                    h.update(b"v" + repr(part).encode("ascii") + b";")
                else:
                    _feed_order_key(h, part)
    if (tm is not tuple and tm is not frozenset) or depth > MAX_ENCODE_DEPTH:
        return
    inner = textual or tm is frozenset
    h.update(b"T[" if tm is tuple else b"F[")
    h.update(len(member).to_bytes(8, "big"))
    for obj in member:
        data = canonical_bytes(encode_value(obj))
        h.update(len(data).to_bytes(8, "big"))
        h.update(data)
        del data                        # released before descending (M1)
        _feed_member_order(h, obj, depth + 1, inner)
    h.update(b"]")


def _feed_order_key(h: Any, key: Any) -> None:
    """One key into the order digest: its length in characters, then its text in bounded slices (M1)."""
    text = key if type(key) is str else _key_name(key)
    h.update(len(text).to_bytes(8, "big"))
    for start in range(0, len(text), _STR_SLICE):
        h.update(text[start:start + _STR_SLICE].encode("utf-8", "surrogatepass"))


class ReceiptUnreadable(Exception):
    """A receipt step met a container it may not read (any type but the built-in containers themselves). Raised
    inside an instrumentation call, whose guard then poisons the evidence; business data is never read."""


def _plain_rows(value: Any) -> Optional[Sequence[Any]]:
    """The members of a list or tuple, read through the built-in type's own iteration only (a subclass's
    overrides never run); None for None. A subclass that overrides how it iterates, indexes or sizes itself
    could show production other rows than its storage holds, so it raises ReceiptUnreadable like any other
    container (never read)."""
    if value is None:
        return None
    tv = type(value)
    if tv is list or tv is tuple:
        return value
    # dispatched on the actual type (never isinstance, which could read an application __class__)
    base = list if _subtype(tv, list) else tuple if _subtype(tv, tuple) else None
    if base is not None and _reads_like(value, base, _SEQUENCE_READS):
        # a subclass that reads like the built-in: what the receipt reads is what production iterates
        return base(base.__iter__(value))
    if base is not None or _mapping_type(tv) or _subtype(tv, set) or _subtype(tv, frozenset) \
            or _static_names(tv, "__iter__") or _static_names(tv, "__getitem__"):
        # a subclass that iterates, indexes or sizes itself differently (production may see other rows than
        # its storage holds), or any other container: never read
        raise ReceiptUnreadable(_type_name(tv))
    return None


_SEQUENCE_READS = ("__iter__", "__getitem__", "__len__", "__reversed__", "__bool__", "__contains__")
_ABSENT = object()


_ATTRIBUTE_READS = ("__getattribute__", "__getattr__")
_CLASS_DICT = type.__dict__["__dict__"]
_CLASS_MRO = type.__dict__["__mro__"]


def _class_chain(tv: type, metas: Tuple[Any, ...] = (type,)) -> Optional[List[Tuple[Any, Any]]]:
    """A subclass's classes with their own namespaces, read through type's descriptors (no metaclass code
    runs), or None when it cannot be inspected safely: a metaclass other than type itself (it could supply
    its own namespace or attribute hooks), a namespace key that is not exact text (a lookup could run its
    __hash__ or __eq__), or an instance namespace descriptor replaced by anything but the standard one.
    `metas`: the exact metaclasses accepted (type itself; for an Enum member, the standard library's too)."""
    if not _type_in(type(tv), metas):
        return None
    chain: List[Tuple[Any, Any]] = []
    for klass in _CLASS_MRO.__get__(tv):
        if not _type_in(type(klass), metas):
            return None
        own = _CLASS_DICT.__get__(klass)
        for key in own:
            if type(key) is not str:
                return None
        if "__dict__" in own:
            entry = own["__dict__"]
            if not (type(entry) is types.GetSetDescriptorType and entry.__name__ == "__dict__"
                    and entry.__objclass__ is klass):
                return None
        chain.append((klass, own))
    return chain


def _instance_namespace(value: Any, chain: List[Tuple[Any, Any]]) -> Optional[Any]:
    """The instance's own attribute dict, through the standard descriptor the chain holds (no application
    code runs), {} when its classes give it none; None when its keys are not all exact text."""
    for klass, own in chain:
        if "__dict__" in own:
            ns = own["__dict__"].__get__(value, klass)
            if ns is None:
                return {}
            if type(ns) is not dict:
                return None
            for key in ns:
                if type(key) is not str:
                    return None
            return ns
    return {}


def _reads_like(value: Any, base: type, names: Tuple[str, ...]) -> bool:
    """Whether an instance of a subclass reads like its built-in base, decided from namespaces read without
    running any descriptor, metaclass or key method: each named method, as the instance's own attributes and
    its classes' namespaces hold it (the first class in its order that names it), is the base's own, an
    absent one absent on both sides (list has no __bool__, tuple no __reversed__); no attribute is assigned
    on the instance under that name; and its classes do not intercept attribute access (__getattribute__,
    __getattr__), through which any view could be supplied. A class that cannot be inspected this way is
    never read (_class_chain)."""
    chain = _class_chain(type(value))
    if chain is None:
        return False
    ns = _instance_namespace(value, chain)
    if ns is None:
        return False
    for name in names + _ATTRIBUTE_READS:
        want = inspect.getattr_static(base, name, _ABSENT)     # a built-in type: nothing to run
        found = _ABSENT
        for _klass, own in chain:
            if name in own:
                found = own[name]
                break
        if found is not want:
            return False
        if name in ns:
            return False                # assigned on the instance itself
    return True


_MAPPING_READS = ("__iter__", "__getitem__", "__len__", "__contains__", "__reversed__", "__bool__",
                  "keys", "items", "values")


def _base_items(value: Any) -> List[Tuple[Any, Any]]:
    """The entries of a dict, read through dict's own method only (a subclass's overrides never run). A dict
    subclass that overrides how it iterates, lists, sizes or indexes its entries could show production other
    keys than its storage holds (a duplicate only its view adds), so it raises ReceiptUnreadable like any
    other mapping (never read). One that overrides only get() reads like the built-in for every view, and
    production's one lookup through it stays its own."""
    tv = type(value)
    if tv is dict:
        return list(dict.items(value))
    if isinstance(value, dict) and _reads_like(value, dict, _MAPPING_READS):
        return list(dict.items(value))
    raise ReceiptUnreadable(_type_name(tv))


_SYMBOL_ONLY = frozenset({"symbol"})
# a route's extraction made this row from a source the receipt cannot read and changed it (inserted its
# symbol): the row supplies nothing
UNREADABLE_SOURCE = object()


def _inserted_digest(row: Any) -> Optional[str]:
    """For a row the extraction made by inserting a symbol into a copy of its source (recorded as
    SymbolInserted only when the copy had no symbol field just before the insertion): the digest of the row
    without that symbol, which is the copy as it was made; None unless the row's keys are all exact text and
    the inserted symbol is exact non-empty text (never truth-tested or converted). The caller compares it
    with what the source held (lineage_of), never with the source as it is now."""
    if type(row) is not dict or not _text_keys(row):
        return None
    sym = row.get("symbol")
    if type(sym) is not str or not sym.strip():
        return None
    return row_content_digest(row, _SYMBOL_ONLY)


def _text_keys(value: Mapping) -> bool:
    """Every key is exact text (iterating runs no application code)."""
    return all(type(k) is str for k in value)


class SymbolInserted:
    """A recorded source whose extracted row is not a copy: the extraction inserted the row's symbol (from a
    symbol map's key) into a copy that had no symbol field just before (the route records it only then).
    Every other recorded dict source is a genuine dict(source) copy."""

    __slots__ = ("source",)

    def __init__(self, source: Any) -> None:
        self.source = source


class _ContentView(Mapping):
    """A row without its timestamps, read in place (no copy of a wide row, M1)."""

    __slots__ = ("_row", "_n", "_skip", "plain")

    def __init__(self, row: Mapping[str, Any], exclude: frozenset = frozenset()) -> None:
        self.plain = type(row) is dict          # any other row type is never read (its methods may lie)
        self._row = row if self.plain else {}
        self._skip = exclude
        # exclusions counted by iterating the row's own entries (exact text keys only): no lookup into the row,
        # so no application key's __eq__ or __hash__ runs
        self._n = len(self._row) - sum(1 for k, v in self._row.items() if self._skips(k, v))

    def _skips(self, k: Any, v: Any) -> bool:
        """An excluded name, or a timestamp name holding a scalar timestamp (_scalar_timestamp): a timestamp
        name holding anything else is content. A key that is not exact text is never hashed against a set."""
        if type(k) is not str:
            return False
        return k in self._skip or (k in _SUPPLY_EXEMPT and _scalar_timestamp(v))

    def __getitem__(self, key: Any) -> Any:
        value = self._row[key]
        if self._skips(key, value):
            raise KeyError(key)
        return value

    def __iter__(self) -> Any:
        return (k for k, v in self._row.items() if not self._skips(k, v))

    def items(self) -> Any:
        """The row's own entries in order, read once (no key is looked up again, so none is hashed)."""
        return ((k, v) for k, v in self._row.items() if not self._skips(k, v))

    def values(self) -> Any:
        return (v for k, v in self._row.items() if not self._skips(k, v))

    def __len__(self) -> int:
        return self._n


# Publication lineage (rounds 10-11): rows a consumer receives are bound to the serve events whose rows they
# are, by the object itself wherever production code passes it on (an engine copy carries it), by content
# only for a copy no production step made, and only among rows held for the same candidate. A derive scope
# collects, for one engine call, the lineage of the accepted rows it built from, by symbol.
_DERIVE_SCOPE: "contextvars.ContextVar[Optional[Dict[str, frozenset]]]" = contextvars.ContextVar(
    "tfb_producer_receipt_derive_scope", default=None)


_SERVE_CALL: "contextvars.ContextVar[Optional[int]]" = contextvars.ContextVar(
    "tfb_producer_receipt_serve_call", default=None)
_SERVE_CALLS = itertools.count(1)


def serve_call_begin() -> Tuple[Any, int]:
    """One engine call that serves rows and copies them (its child tasks inherit it): (token, call id)."""
    call = next(_SERVE_CALLS)
    return _SERVE_CALL.set(call), call


def serve_call_end(token: Any) -> None:
    """The engine call is over."""
    _SERVE_CALL.reset(token)


def derive_begin() -> Tuple[Any, Dict[str, frozenset]]:
    """Open a derive scope for one engine call: (token, the scope's lineage by symbol)."""
    scope: Dict[str, frozenset] = {}
    return _DERIVE_SCOPE.set(scope), scope


def derive_end(token: Any) -> None:
    try:
        _DERIVE_SCOPE.reset(token)
    except Exception:  # pragma: no cover - a token from another context
        _DERIVE_SCOPE.set(None)


def derive_add(symbol: Any, lineage: Any) -> None:
    """The open derive scope's call accepted a row of this symbol with this lineage."""
    scope = _DERIVE_SCOPE.get()
    name = _symbol_text(symbol)
    if scope is not None and name and lineage:
        scope[name] = scope.get(name, frozenset()) | frozenset(lineage)


# Environment changes are counted process-wide (audit events os.putenv / os.unsetenv), so a setting changed and
# restored while the scorer runs is seen even when every configuration read before and after agrees.
_ENV_GENERATION = [0]
_ENV_HOOK: List[bool] = []          # [confirmed]: the hook was added and seen to run
_ENV_HOOK_LOCK = threading.Lock()
_ENV_PROBE = "tfb.producer_receipt.env_probe"
_ENV_PROBE_SEEN = [0]


def _env_audit(event: str, args: Any) -> None:
    if event == "os.putenv" or event == "os.unsetenv":
        _ENV_GENERATION[0] += 1
    elif event == _ENV_PROBE:
        _ENV_PROBE_SEEN[0] += 1


def env_generation() -> Optional[int]:
    """The count of environment changes since observation began, or None when the observer cannot be shown
    to be active. The audit hook is added on first use and confirmed by a probe event it must see (an existing
    hook may decline a new one silently); every later read confirms it again."""
    if not _ENV_HOOK:
        with _ENV_HOOK_LOCK:
            if not _ENV_HOOK:
                try:
                    sys.addaudithook(_env_audit)
                except Exception:
                    return None
                _ENV_HOOK.append(True)
    before = _ENV_PROBE_SEEN[0]
    try:
        sys.audit(_ENV_PROBE)
    except Exception:
        return None
    if _ENV_PROBE_SEEN[0] == before:
        return None                 # the hook is not running: environment changes cannot be seen
    return _ENV_GENERATION[0]


def _current_task() -> Any:
    try:
        return asyncio.current_task()
    except RuntimeError:
        return None


class Collector:
    """Scoring, settlement and cache events of one request. Thread-safe; closed once the receipt is built."""

    def __init__(self, started_ns: int) -> None:
        self._lock = threading.Lock()
        self.started_ns = int(started_ns)
        self.closed = False
        self.events: List[Dict[str, Any]] = []
        self.inputs: Dict[str, bytes] = {}       # input digest -> canonical bytes of the encoded scorer input
        self.outputs: Dict[str, bytes] = {}      # output digest -> canonical bytes of the encoded scorer patch
        self.evidence_bytes = 0
        self.dropped_events = 0
        self.dropped_records = 0
        self.unreplayable: List[str] = []
        self.errors: Dict[str, int] = {}
        self._seq = 0
        self._settle_index: Dict[str, int] = {}
        self._run_seq = 0
        self._runs: Dict[str, Tuple[int, str, int]] = {}   # symbol -> (run id, role, scorings so far)
        # lineage (design 8, round 3): the scoring event whose written fields an object carries, and the
        # settlement choice recorded for it, by object identity while the request runs (never serialized)
        # by object id, each entry holding the object itself (checked with `is`, so a released object's reused
        # id never inherits its evidence) and bounded (the oldest entry is dropped: that object then has none)
        self._lineage: "OrderedDict[int, Tuple[Any, int]]" = OrderedDict()
        self._choices: "OrderedDict[int, Tuple[Any, Tuple[Any, ...]]]" = OrderedDict()
        self.discarded: set = set()             # attempts whose result their caller discarded
        self.discarded_symbols: set = set()     # (attempt, symbol): that attempt did not supply the symbol
        self.attempt_symbols: Dict[int, set] = {}   # attempt -> the only symbols its result supplied
        self.instrumentation_failed = False     # an instrumentation call failed: nothing here is evidence
        self.failed_records: set = set()        # records that failed (not merely over the receipt's room)
        self.packed_bytes = 0                   # compressed evidence held
        self.evidence_oversize = False          # the evidence cannot fit any receipt: none is held or built
        self.ambiguous: set = set()             # symbols several candidate rows named before a reduction
        # publication lineage (round 10): every row the engine served, held with its serve's seq, and every row
        # an engine call or route derived from checked rows, held with the lineage of those rows; a row a
        # consumer receives must be one of them (unsupplied otherwise), and the rows the route publishes keep
        # the lineage of the held rows they are (published_lineage), which must name an admissible serve
        self._supplied: Dict[int, Tuple[Any, str, frozenset, Optional[str]]] = {}   # id -> (row, digest, ...)
        # content (order aside) -> (lineage, candidate, key order) of every row held with it
        self._supplied_content: Dict[str, List[Tuple[frozenset, Optional[str], str]]] = {}
        self._supplied_n = 0
        # engine call -> served object -> (object, ((serve seq, content digest at serve), ...)), until call_done
        self._call_serves: Dict[int, Dict[int, Tuple[Any, Tuple[Tuple[int, str], ...]]]] = {}
        self._content_overflow: set = set()     # digests held more often than recorded: provenance truncated
        self.unreadable_served = False          # a served row could not be read: no content copy verifies
        self._supply_overflow = False           # more rows than recorded: every content match is uncertain
        self.unsupplied: set = set()
        self.published_lineage: Dict[str, frozenset] = {}
        # registered once complete: any context's rescoring of a buffer can invalidate its evidence
        with _COLLECTORS_LOCK:
            _ACTIVE_COLLECTORS.add(self)

    # -- internal -----------------------------------------------------------
    def _err(self, where: str, exc: BaseException) -> None:
        name = where + ":" + _fail_class(exc)
        with self._lock:
            if self.closed:
                return
            self.errors[name] = self.errors.get(name, 0) + 1

    def _offset_us(self) -> int:
        return max(0, (_now_ns() - self.started_ns) // 1000)

    def _append(self, event: Dict[str, Any]) -> int:
        candidate = _CANDIDATE.get()
        if candidate is not None:
            event["candidate"] = candidate
        attempts = _ATTEMPTS.get()
        if attempts:
            event["attempts"] = list(attempts)
        with self._lock:
            if self.closed:
                return 0
            if len(self.events) >= MAX_EVENTS:
                self.dropped_events += 1
                return 0
            self._seq += 1
            event["seq"] = self._seq
            self.events.append(event)
            return self._seq

    def _keep_record(self, store: Dict[str, bytes], key: str, data: Optional[bytes]) -> bool:
        """Keep one evidence record, compressed on its own (M1: the request holds compressed records only; the
        receipt streams them back out). The budget counts uncompressed bytes. False when the record is not
        kept (over the record or batch budget, or its compression failed): the scoring it belongs to can then
        never be stamped."""
        with self._lock:
            if self.closed:
                return False
            if key in store:
                return True
            if self.evidence_oversize:
                return False
            if data is None:
                self.failed_records.add(key)
                self.dropped_records += 1
                return False
            if self.evidence_bytes + len(data) > MAX_EVIDENCE_RAW_BYTES:
                self.dropped_records += 1
                return False
        try:
            packed = zlib.compress(data, 1)
        except Exception as exc:
            self._err("record", exc)
            with self._lock:
                self.failed_records.add(key)
            return False
        with self._lock:
            if self.closed or self.evidence_oversize:
                return False
            if key not in store:
                store[key] = packed
                self.evidence_bytes += len(data)
                self.packed_bytes += len(packed)
                if self.packed_bytes > MAX_PACKED_EVIDENCE_BYTES:
                    # M1: compressed evidence beyond what any receipt can carry: the receipt is certain to be
                    # oversize, so nothing more is held (records kept so far are released)
                    self.evidence_oversize = True
                    self.inputs.clear()
                    self.outputs.clear()
                    self.packed_bytes = 0
                    return False
            return True

    def record_ok(self, kind: str, key: Any) -> bool:
        """Whether a record is held, or was set aside only because the evidence cannot fit any receipt."""
        if not key:
            return False
        with self._lock:
            if key in self.failed_records:
                return False
            return key in (self.inputs if kind == "inputs" else self.outputs) or self.evidence_oversize

    def record(self, kind: str, key: str) -> Optional[bytes]:
        """One evidence record as captured (uncompressed): kind "inputs" or "outputs"."""
        with self._lock:
            packed = (self.inputs if kind == "inputs" else self.outputs).get(key)
        return zlib.decompress(packed) if packed is not None else None

    # -- capture ------------------------------------------------------------
    def capture(self, row: Any) -> Optional[Tuple[str, Any]]:
        """The scorer input exactly as received: (digest, decoded-safe copy). None on failure (counted) or once
        the collector is closed (a late child task of an abandoned request writes nothing)."""
        try:
            if self.closed:
                return None
            issues: List[str] = _Issues()
            key, data, size = _capture_parts(row, issues, 0 if self.evidence_oversize else MAX_RECORD_RAW_BYTES)
            if size > MAX_RECORD_RAW_BYTES:
                with self._lock:
                    self.failed_records.add(key)       # over the record limit: never kept, never stampable
            if issues:
                with self._lock:
                    if not self.closed and len(self.unreplayable) < 50:
                        self.unreplayable.append(key[:16] + ":" + ";".join(issues[:5])[:200])
            if data is not None:
                try:
                    self._keep_record(self.inputs, key, data)
                except Exception as exc:
                    self._err("record", exc)
                    with self._lock:
                        self.failed_records.add(key)
            data = None
            return key, None, bool(issues)
        except Exception as exc:
            self._err("capture", exc)
            return None

    def scoring(self, row: Any, path: str, patch: Any = None, captured: Optional[Tuple[str, Any]] = None,
                error: Optional[BaseException] = None, proof: Optional[Mapping[str, Any]] = None,
                settling: Optional[bool] = None) -> int:
        """One scorer call (path canonical | canonical_failed | local_fallback | holdback). Returns its seq."""
        try:
            if self.closed:
                return 0
            sym = _row_symbol(row)
            settling = _settling(row, settling)
            with self._lock:     # this scoring (a holdback included) supersedes any evidence the object carried
                self._lineage.pop(id(row), None)
                self._choices.pop(id(row), None)
            run: Optional[Tuple[int, str, int]] = None
            with self._lock:
                if settling:
                    self._settle_index[sym] = self._settle_index.get(sym, 0) + 1
                    settle_index = self._settle_index[sym]
                    cur = self._runs.get(sym)
                    if cur is not None:
                        run = (cur[0], cur[1], cur[2] + 1)
                        self._runs[sym] = run
                else:
                    if path in ("canonical", "local_fallback"):
                        self._settle_index[sym] = 0
                    settle_index = 0
            event: Dict[str, Any] = {"kind": "score", "symbol": sym, "path": path,
                                     "settlement_active": settling, "settle_index": settle_index,
                                     "t_us": self._offset_us()}
            if run is not None:
                # pass 1 is the row as it entered settlement; a run's n-th scoring is pass n + 1
                event["run"] = run[0]
                event["run_role"] = run[1]
                event["run_pass"] = run[2] + 1
            if captured is not None:
                event["input_sha256"] = captured[0]
            event["identity"] = identity_fields(row)
            if path in ("canonical", "canonical_failed"):
                event["scorer_callable_ok"] = executing_scorer_is_baseline()
                try:
                    event["config_sha256"] = configuration_digest()    # the configuration at scoring time
                except Exception as exc:
                    self._err("config", exc)
                    event["config_sha256"] = None
            if path == "canonical" and isinstance(patch, Mapping):
                if proof is None:
                    proof = scoring_proof(row, patch, captured)
                pdata = proof.get("pdata")
                if pdata is not None and proof.get("output_sha256"):
                    try:
                        self._keep_record(self.outputs, proof["output_sha256"], pdata)
                    except Exception as exc:
                        self._err("record", exc)
                        with self._lock:
                            self.failed_records.add(proof["output_sha256"])
                out_ok = self.record_ok("outputs", proof.get("output_sha256"))
                in_ok = bool(captured) and self.record_ok("inputs", captured[0])
                # both evidence records kept, or this scoring is neither verifiable nor stampable
                if isinstance(proof, dict):
                    proof["records_ok"] = bool(in_ok and out_ok)
                else:
                    proof = dict(proof, records_ok=bool(in_ok and out_ok))
                event["records_ok"] = bool(in_ok and out_ok)
                if proof.get("patch_error"):
                    self._err("patch", RuntimeError(proof["patch_error"]))
                event["output_sha256"] = proof.get("output_sha256")
                event["output_replay_sha256"] = proof.get("output_replay_sha256")
                event["scorer_callable_ok"] = proof.get("scorer_callable_ok")
                event["config_sha256"] = proof.get("config_sha256")
                event["summary"] = _patch_summary(patch)
                event["weights"] = proof.get("weights")
                event["proof_complete"] = proof_complete(proof)
                event["choice_required"] = bool(proof.get("choice_required"))
                if "consumed" in proof:
                    event["consumed"] = proof.get("consumed")
            elif path == "canonical":
                event["output_sha256"] = None
                event["summary"] = {"patch": "empty"}
            if error is not None:
                event["error_class"] = _fail_class(error)
            return self._append(event)
        except Exception as exc:
            self._err("scoring", exc)
            return 0

    def _lineage_seq(self, obj: Any) -> Optional[int]:
        """The scoring this exact object carries, while its settlement source fields are still the ones it had
        then (a buffer whose inputs were replaced without a rescoring carries none). Caller holds the lock."""
        item = _bounded_get(self._lineage, obj)
        if item is None:
            return None
        seq, src = item
        return seq if src is not None and src == _source_digest(obj) else None

    def invalidate(self, row: Any) -> None:
        """A scoring attempt of this object begins: whatever evidence it carried from an earlier scoring (its
        lineage and settlement choice) is dropped first, so a refused, failed or substitute rescoring can never
        leave the earlier evidence standing. Never raises."""
        try:
            with self._lock:
                self._lineage.pop(id(row), None)
                self._choices.pop(id(row), None)
                held = self._supplied.get(id(row))
                if held is not None and held[0] is row:
                    # a rescoring can leave the same published bytes: the serves this buffer was held with no
                    # longer describe it (copies already made and held keep their own record), and no row of
                    # its earlier content may be attributed by content any more
                    self._supplied[id(row)] = (row, held[1], _DENIED, held[3])
                    self._content_overflow.add(held[1].partition("|")[0])
                for per_call in self._call_serves.values():
                    mine = per_call.get(id(row))
                    if mine is not None and mine[0] is row:
                        per_call.pop(id(row), None)
        except Exception as exc:
            self._err("invalidate", exc)

    def retire_mismatch(self, row: Any, current: Optional[str]) -> None:
        """A transformation of this exact object begins and its guard no longer equals the one its lineage was
        recorded with (the buffer was replaced first): the lineage and choice are dropped, so a later
        transformation that happens to restore the recorded names can never restore the evidence."""
        with self._lock:
            item = _bounded_get(self._lineage, row)
            if item is not None and (current is None or item[1] != current):
                self._lineage.pop(id(row), None)
                self._choices.pop(id(row), None)

    def advance_guard(self, row: Any, before: str, after: str) -> None:
        """note_enrichment: this exact object's lineage guard advances across the engine's own enrichment."""
        with self._lock:
            item = _bounded_get(self._lineage, row)
            if item is not None and item[1] == before:
                _bounded_put(self._lineage, row, (item[0], after))

    def written(self, seq: int, row: Any) -> None:
        """The scored fields as the engine wrote them into the row after scoring event `seq` (A5 evidence)."""
        try:
            if not seq:
                return
            fields = scored_fields(row)
            with self._lock:
                if self.closed:
                    return
                _bounded_put(self._lineage, row, (int(seq), _source_digest(row)))
                self._choices.pop(id(row), None)     # a choice made for an earlier scoring is superseded
                for e in reversed(self.events):
                    if e.get("seq") == seq:
                        e["written"] = fields
                        return
        except Exception as exc:
            self._err("written", exc)

    def discard_attempt(self, attempt: int) -> None:
        with self._lock:
            if not self.closed:
                self.discarded.add(int(attempt))

    def limit_attempt(self, attempt: int, symbols: Any) -> None:
        """The attempt's result supplied only these symbols (a per-symbol call, or the rows a batch returned):
        what it served for any other symbol is not evidence."""
        forms = {_symbol_form(x) for x in (symbols or ())}
        forms.discard("")
        with self._lock:
            if not self.closed:
                self.attempt_symbols.setdefault(int(attempt), set()).update(forms)

    def mark_ambiguous(self, symbols: Any) -> None:
        """Several candidate rows named these symbols before a reduction kept one: never verifiable."""
        forms = {_symbol_form(x) for x in (symbols or ())}
        forms.discard("")
        with self._lock:
            if not self.closed:
                self.ambiguous.update(forms)

    def _hold(self, row: Any, lineage: frozenset, candidate: Optional[str] = None,
              digest_now: Optional[str] = None) -> None:
        """Hold a row (served, carried, derived, or denied) with its lineage: by the object (kept alive while the
        request runs, so its identity cannot be reused; a later hold of the same object adds to its lineage,
        so a reused dict keeps every read it came from, and a denial is never lost) and by its content digest
        taken now. Nothing is dropped silently: past a bound, provenance is marked truncated, and content
        matching then fails closed."""
        if not _mapping_type(type(row)) or not lineage:
            return
        if digest_now is None:
            digest_now = row_content_digest(row)
        if digest_now.startswith("incomplete-"):
            # its content cannot be indexed, so a copy of it would find only other rows' lineage
            with self._lock:
                if not self.closed:
                    self.unreadable_served = True
        cand = candidate if candidate is not None else _CANDIDATE.get()
        lineage = frozenset(lineage)
        if len(lineage) > MAX_LINEAGE_SERVES:
            lineage = _DENIED
        with self._lock:
            if self.closed:
                return
            prior = self._supplied.get(id(row))
            if prior is not None and prior[0] is row:
                # the same object held again (one dict reused across reads): it keeps every origin it had, a
                # denial included, and takes the latest content; recorded even past the bound (the object
                # already has its entry). Past MAX_LINEAGE_SERVES origins it is denied (the denial stays)
                lineage = lineage | prior[2]
                if len(lineage) > MAX_LINEAGE_SERVES:
                    lineage = _DENIED
                self._supplied[id(row)] = (row, digest_now, lineage, prior[3] if cand is None else cand)
            if self._supplied_n >= MAX_SUPPLY_SNAPSHOTS:
                self._supply_overflow = True    # content matching fails closed from now on
                return
            self._supplied_n += 1
            if prior is None or prior[0] is not row:
                self._supplied[id(row)] = (row, digest_now, frozenset(lineage), cand)
            content, _sep, order = digest_now.partition("|")
            held = self._supplied_content.setdefault(content, [])
            if len(held) < MAX_SUPPLY_PER_SYMBOL:
                held.append((frozenset(lineage), cand, order))
            else:
                self._content_overflow.add(content)

    def _unreadable_serve(self, kind: str, cache_key: Optional[str] = None, generation: Optional[int] = None) -> None:
        """The engine served a row of another type than dict: the receipt never reads it, so it cannot tell
        which symbol it supplied or what it held. Rows traced to their own serves still verify; no untracked
        copy can verify by content for the rest of the request (it could be this row's)."""
        with self._lock:
            if not self.closed:
                self.unreadable_served = True
        self._append({"kind": kind, "symbol": "", "t_us": self._offset_us(), "unreadable": True,
                      "cache_key_sha256": sha256_hex(str(cache_key).encode("utf-8")) if cache_key is not None
                      else None, "generation": int(generation) if generation is not None else None,
                      "served": {}, "stamp": lookup_stamp(cache_key, generation)
                      if cache_key is not None and generation is not None and kind != "fresh" else None})

    def note_served(self, row: Any, seq: int) -> None:
        """The engine served this row in serve event `seq`: the root of its lineage. Inside an engine call
        (serve_call_begin) the serve is also kept with that call, with the content it saw, until the call's
        assembly is over, independently of the object's capped lineage."""
        if seq and _mapping_type(type(row)):
            call = _SERVE_CALL.get()
            digest_now = row_content_digest(row)
            with self._lock:
                if not self.closed and call is not None:
                    # kept until the call's assembly is over (call_done): every active call keeps its own
                    # serves, with the content each one saw
                    per_call = self._call_serves.setdefault(call, {})
                    prev = per_call.get(id(row))
                    if prev is None and len(per_call) >= MAX_SUPPLY_SNAPSHOTS:
                        per_call = None
                    if per_call is not None:
                        serves = prev[1] if prev is not None and prev[0] is row else ()
                        per_call[id(row)] = (row, serves + ((int(seq), digest_now),))
            self._hold(row, frozenset((int(seq),)), digest_now=digest_now)

    def carry_held(self, old: Any, new: Any, call: Optional[int] = None) -> None:
        """Production code just made a shallow copy of a held row before passing it on: the copy is the same row
        (same candidate and content digest; any later change to either is seen when it is bound). With `call`
        (the engine call that made the copy, serve_call_begin), the copy's lineage is the serves of that
        object made by that call that saw its current content: a copy the engine made for its own read
        inherits neither earlier nor concurrent reads of a shared object, and a change another read made
        before the copy leaves it denied. With no serve by that call, or no call, it is the object's whole
        lineage."""
        with self._lock:
            item = self._supplied.get(id(old))
            per_call = self._call_serves.get(call) if call is not None else None
            mine = per_call.get(id(old)) if per_call is not None else None
        if item is None or item[0] is not old or not _mapping_type(type(new)) or len(new) != len(old):
            return
        lineage = item[2]
        digest_new = item[1]
        if mine is not None and mine[0] is old:
            # the serves this call made of the object whose content the copy actually has; a copy whose
            # content none of them saw is denied
            digest_new = row_content_digest(new)
            seen = frozenset(seq for seq, d in mine[1] if d == digest_new)
            lineage = seen or _DENIED
        self._hold(new, lineage, item[3], digest_new)

    def call_done(self, call: Any) -> None:
        """The engine call's assembly is over: its serve records are no longer needed."""
        with self._lock:
            self._call_serves.pop(call, None)

    def note_derived(self, rows: Any, lineage: Mapping[str, frozenset]) -> None:
        """Rows one engine call or route built from the rows it accepted: each is held with the lineage of the
        accepted rows of its symbol. A row with none (a retained historical score, a failed or skipped
        refresh) is held as denied: neither it nor a copy of its content can ever supply a symbol."""
        for row in _rows_of(rows):
            names = row_symbols(row)
            lin = lineage.get(next(iter(names))) if len(names) == 1 else None
            self._hold(row, frozenset(lin) if lin else _DENIED)

    def lineage_of(self, row: Any, candidate: Optional[str] = None, digest_now: Optional[str] = None) -> frozenset:
        """The lineage of a received row: the held object itself, while its content is still the held content
        (a row changed after it was held has none). Otherwise, for a copy no production step made: a row with
        this content in this same key order must have been held (the projection reads keys in order), and the
        lineage is the union of every row held with this content in any order, whatever its candidate (a
        rejected copy reordered to look like an accepted one still names the rejected read); truncated
        provenance is never admissible. The build then requires every serve named to be admissible, so a copy whose content
        could have come from a rejected or discarded read fails closed. `digest_now`: the row's content as
        already compared by the caller (the row is then never read again, so what was compared is what is
        attributed)."""
        if not _mapping_type(type(row)):
            return frozenset()
        if digest_now is None:
            digest_now = row_content_digest(row)
        with self._lock:
            item = self._supplied.get(id(row))
            if item is not None and item[0] is row:
                return item[2] if item[1] == digest_now else frozenset()
            content, _sep, order = digest_now.partition("|")
            if self._supply_overflow or content in self._content_overflow or self.unreadable_served \
                    or not order:
                return _DENIED
            entries = self._supplied_content.get(content, ())
            if not any(held_order == order for _lin, _cand, held_order in entries):
                return frozenset()              # no row with this content in this key order was held
            found: frozenset = frozenset()
            for lin, _held_cand, _held_order in entries:
                found = found | lin             # every row of this content, in any order: a rejected one too
            return found

    def _bind(self, entries: Any, final: bool, candidate: Optional[str]) -> Dict[str, frozenset]:
        found: Dict[str, frozenset] = {}
        for entry in entries:
            row, names = entry[0], entry[1]
            given = entry[2] if len(entry) > 2 else None
            if len(names) > 1:
                self.mark_ambiguous(names)          # several identities: never verifiable, whichever is kept
                continue
            if not names:
                continue
            name = next(iter(names))
            lin = self.lineage_of(row, candidate, given) if row is not None else frozenset()
            if not lin:
                with self._lock:
                    if not self.closed:
                        self.unsupplied.add(name[:64])
            found[name] = found.get(name, frozenset()) | lin
        if final:
            with self._lock:
                if not self.closed:
                    for name, lin in found.items():
                        self.published_lineage[name[:64]] = lin
        return found

    def check_supplied(self, rows: Any, final: bool = False,
                       candidate: Optional[str] = None) -> Dict[str, frozenset]:
        """Rows a consumer received from a source that can substitute them. Each must be a held row of its
        symbol for this candidate; a row naming several symbols is ambiguous; otherwise its symbol is
        unsupplied. Returns the lineage by symbol. `final`: these are the rows the route publishes, and their
        lineage is the publication's."""
        return self._bind(((row, row_symbols(row)) for row in _rows_of(rows)), final, candidate)

    def check_supplied_sequence(self, rows: Any, final: bool = False,
                                candidate: Optional[str] = None) -> Dict[str, frozenset]:
        """check_supplied for a consumer that iterates the result itself as a sequence of rows: only a list or
        tuple read like the built-in is accepted (anything else raises, unread: an envelope-like mapping could
        expose stored rows other than the ones production iterates)."""
        seq = _plain_rows(rows)
        return self.check_supplied(list(seq) if seq is not None else [], final, candidate)

    def bind_rows(self, pairs: Any, final: bool = False, candidate: Optional[str] = None) -> Dict[str, frozenset]:
        """Rows a route received as (source object, extracted row) pairs, the source captured by the extraction
        itself. A dict source is one the extraction copied (dict(source), in that pass): the copy is
        attributed as it is, through its source (lineage_of with the copy's own digest: a held source lends its
        lineage only when the copy has the content it held, so a change made before the copy is caught and one
        made after it does not matter; a source not held binds the copy by its content). A SymbolInserted
        source is one whose row the extraction changed by inserting its symbol into a copy without one: the row
        without that symbol is the copy as made, attributed through the source the same way (_inserted_digest). A source of any other type is never read: its row
        is bound by its own (plain, published) content, unless the extraction inserted its symbol
        (UNREADABLE_SOURCE: nothing). A row with no source (synthesized from a symbol, or from a matrix) is
        bound by its own content."""
        entries = []
        for source, row in pairs:
            if not _mapping_type(type(row)):
                continue
            if source is UNREADABLE_SOURCE:
                entries.append((None, row_symbols(row)))            # supplies nothing
            elif type(source) is SymbolInserted:
                compared = _inserted_digest(row)        # the copy as made, compared with what its source held
                entries.append((source.source if compared else None, row_symbols(row), compared))
            elif type(source) is dict:
                entries.append((source, row_symbols(row), row_content_digest(row)))     # a genuine copy
            else:
                # no source, or one of another type (never read): the row the extraction made, which is
                # what is published, is bound by its own content
                entries.append((row, row_symbols(row)))
        return self._bind(entries, final, candidate)

    def bind_published(self, key: Any, source: Any, row: Any, candidate: Optional[str] = None) -> None:
        """One row the route publishes for `key`: `source` is the object it received, `row` the mapping the
        route's own conversion made of it (never converted here). Bound by the source object when it is a held
        row with this content, otherwise by the converted row's content; key and identity are checked
        together."""
        if not _mapping_type(type(row)):
            return
        names = row_symbols(row)
        text = _symbol_text(key)
        if text:
            names = names | {text}
        d_row = row_content_digest(row)
        d_src = row_content_digest(source) if _mapping_type(type(source)) else None
        if d_src is not None and d_src == d_row:
            self._bind([(source, names, d_src)], True, candidate)     # attributed as compared: never re-read
        else:
            self._bind([(row, names, d_row)], True, candidate)

    def discard_symbol(self, attempt: int, symbol: Any) -> None:
        """The attempt's result was kept, but not for this symbol: the published row did not take its score
        from what the attempt served, so nothing the attempt served for the symbol is evidence."""
        sym = _symbol_form(symbol)
        with self._lock:
            if not self.closed and sym:
                self.discarded_symbols.add((int(attempt), sym))

    def clear(self) -> None:
        """Abandonment: close and drop every piece of request state (A7)."""
        with _COLLECTORS_LOCK:
            _ACTIVE_COLLECTORS.discard(self)
        with self._lock:
            self.closed = True
            self.events.clear()
            self.inputs.clear()
            self.outputs.clear()
            self.evidence_bytes = 0
            self.unreplayable.clear()
            self.errors.clear()
            self._settle_index.clear()
            self._runs.clear()
            self._lineage.clear()
            self._choices.clear()
            self.discarded.clear()
            self.discarded_symbols.clear()
            self.attempt_symbols.clear()
            self.failed_records.clear()
            self.ambiguous.clear()
            self._supplied.clear()
            self._supplied_content.clear()
            self._content_overflow.clear()
            self._supply_overflow = False
            self.unreadable_served = False
            self._supplied_n = 0
            self._call_serves.clear()
            self.unsupplied.clear()
            self.published_lineage.clear()
            self.packed_bytes = 0

    def carry(self, old: Any, new: Any) -> None:
        """The engine copied the scored object before serving it: the copy carries the same evidence."""
        try:
            with self._lock:
                if self.closed or old is new:
                    return
                # the copy's own earlier evidence is invalid first; then it carries exactly the original's
                self._lineage.pop(id(new), None)
                self._choices.pop(id(new), None)
                item = _bounded_get(self._lineage, old)
                if item is not None and item[1] is not None and item[1] == _source_digest(old):
                    # the copy carries the original's scoring, guarded by the copy's own source fields
                    _bounded_put(self._lineage, new, (item[0], _source_digest(new)))
                choice = _bounded_get(self._choices, old)
                if choice is not None:
                    _bounded_put(self._choices, new, choice)
        except Exception as exc:
            self._err("carry", exc)

    def served_fresh(self, obj: Any, cache_key: Optional[str] = None, generation: Optional[int] = None) -> None:
        """This request's own fetch served this exact object: its evidence is the scoring event the object
        carries by lineage (None when it was never scored), with the settlement choice recorded for it."""
        try:
            if type(obj) is not dict:
                self._unreadable_serve("fresh", cache_key, generation)
                return
            with self._lock:
                if self.closed:
                    return
                seq = self._lineage_seq(obj)
                choice = _bounded_get(self._choices, obj)
            seq_serve = self._append({"kind": "fresh", "symbol": _row_symbol(obj), "t_us": self._offset_us(),
                          "evidence_seq": seq, "settle_choice": choice[0] if choice else None,
                          "settle_pass": choice[1] if choice else None,
                          "decision_config_sha256": choice[2] if choice and len(choice) > 2 else None,
                          "settle_params": choice[3] if choice and len(choice) > 3 else None,
                          "cache_key_sha256": sha256_hex(str(cache_key).encode("utf-8"))
                          if cache_key is not None else None,
                          "generation": int(generation) if generation is not None else None})
            self.note_served(obj, seq_serve)
        except Exception as exc:
            self._err("served_fresh", exc)

    def settle_run(self, row: Any, role: Optional[str]) -> None:
        """Settlement starts (role "published" or "shadow") or ends (None) a trajectory for this row's symbol."""
        try:
            sym = _row_symbol(row)
            with self._lock:
                if self.closed:
                    return
                if role is None:
                    self._runs.pop(sym, None)
                    return
                self._run_seq += 1
                self._runs[sym] = (self._run_seq, str(role), 0)
                run_id = self._run_seq
                entry = self._lineage_seq(row)               # the scoring this exact object entered with
            # an object without a scoring of its own (or an explicit transfer of one) has no pass 1: matching
            # another scoring's input never proves that scoring's output was consumed
            self._append({"kind": "settle_run", "symbol": sym, "run": run_id, "role": str(role),
                          "t_us": self._offset_us(), "entry_seq": entry})
        except Exception as exc:
            self._err("settle_run", exc)

    def settle_choice(self, row: Any, choice: str, run_pass: Optional[int] = None,
                      params: Optional[Mapping[str, Any]] = None) -> None:
        """What settlement actually published for this symbol (A5, S7): pass1, settled (pass k of the
        published run), holdback or unresolved_publish, with the parameters it consumed. Recorded where the
        settlement returns the row."""
        try:
            sym = _row_symbol(row)
            event: Dict[str, Any] = {"kind": "settle_choice", "symbol": sym, "choice": str(choice),
                                     "t_us": self._offset_us(), "settle_params": _settle_params(params)}
            if choice == CHOICE_SETTLED:
                event["run_pass"] = int(run_pass) if run_pass is not None else None
            try:
                decision_config = configuration_digest()    # the configuration the decision was made under
            except Exception as exc:
                self._err("config", exc)
                decision_config = "unavailable"
            event["decision_config_sha256"] = decision_config
            with self._lock:
                if self.closed:
                    return
                event["evidence_seq"] = self._lineage_seq(row)
                _bounded_put(self._choices, row, (str(choice), int(run_pass) if run_pass is not None else None,
                                                  decision_config, event["settle_params"]))
            # the published run: for a settled choice, the run its evidence came from (the last published run of
            # the symbol); for any other choice, only a run that this very object entered (its own evidence),
            # so a settlement-off decision never imports another row's run
            with self._lock:
                for e in reversed(self.events):
                    if e.get("kind") == "settle_run" and e.get("symbol") == sym and e.get("role") == "published":
                        if choice == CHOICE_SETTLED or (event["evidence_seq"] is not None
                                                        and e.get("entry_seq") == event["evidence_seq"]):
                            event["run"] = e.get("run")
                        break
            self._append(event)
        except Exception as exc:
            self._err("settle_choice", exc)

    def cache_event(self, kind: str, row: Any, cache_key: Optional[str] = None,
                    generation: Optional[int] = None) -> None:
        """A row served without scoring in this call: cache_hit | join. The stamp is the one bound to the
        cache-entry generation actually returned (design 8.1); never one found by the row's values."""
        try:
            if self.closed:
                return
            if type(row) is not dict:
                self._unreadable_serve(kind, cache_key, generation)
                return
            event: Dict[str, Any] = {"kind": kind, "symbol": _row_symbol(row), "t_us": self._offset_us(),
                                     "cache_key_sha256": sha256_hex(str(cache_key).encode("utf-8"))
                                     if cache_key is not None else None,
                                     "generation": int(generation) if generation is not None else None,
                                     "served": scored_fields(row)}
            st = lookup_stamp(cache_key, generation, row) if cache_key is not None and generation is not None else None
            event["stamp"] = st
            self.note_served(row, self._append(event))
        except Exception as exc:
            self._err("cache_event", exc)


def replay_digest(encoded_patch: Any) -> str:
    """The digest a replay of the scorer reproduces: the encoded patch without the scorer's clock fields."""
    if isinstance(encoded_patch, Mapping):
        encoded_patch = {k: v for k, v in encoded_patch.items() if k not in OUTPUT_CLOCK_FIELDS}
    return digest(encoded_patch)


# --------------------------------------------------------------------------
# Provenance stamps (TFB_PRODUCER_PROVENANCE): a bounded side table bound to the cache-entry generation
# (design 8.1). Nothing is ever written into a row.
# --------------------------------------------------------------------------
MAX_TRACKED_OBJECTS = 8192          # per request: lineage and choices held with their objects (bounded)


def _bounded_put(table: "OrderedDict[int, Tuple[Any, Any]]", obj: Any, value: Any) -> None:
    table.pop(id(obj), None)
    table[id(obj)] = (obj, value)
    while len(table) > MAX_TRACKED_OBJECTS:
        table.popitem(last=False)       # the oldest object loses its evidence (fail closed)


def _bounded_get(table: "OrderedDict[int, Tuple[Any, Any]]", obj: Any) -> Any:
    item = table.get(id(obj))
    return item[1] if item is not None and item[0] is obj else None


_COLLECTORS_LOCK = threading.Lock()
_ACTIVE_COLLECTORS: "weakref.WeakSet[Any]" = weakref.WeakSet()


def _observers() -> List[Any]:
    """The active collectors, snapshotted under their lock (a collector registers itself only once it is
    complete, and a concurrent registration or clear never changes the set while it is iterated)."""
    with _COLLECTORS_LOCK:
        return list(_ACTIVE_COLLECTORS)


_BOUND: "OrderedDict[int, List[Tuple[str, int]]]" = OrderedDict()   # object id -> bound side-table keys


def invalidate_everywhere(row: Any) -> None:
    """A scoring attempt of this object begins, in whatever task or context: every request's lineage and
    choice for it (a detached context's child included), the serves already held for it, every task's pending
    stamp for it (which is also its only pass-1 record), and every stamp already bound to a cache generation
    that stored it (the cache keeps the object by reference) are retired first. Cheap when nothing is
    observed. Never raises; a failure poisons."""
    try:
        for collector in _observers():
            collector.invalidate(row)
        if _PENDING:
            _drop_pending(row)
        if _BOUND:
            _retire_bound(row)
    except Exception as exc:
        _count("invalidate_failed:" + _fail_class(exc))
        poison()


def _retire_bound(row: Any) -> None:
    """Remove the stamps bound to cache generations that stored this object (by id: retiring one too many only
    makes a row unverifiable)."""
    with _PENDING_LOCK:
        keys = _BOUND.pop(id(row), ())
    if keys:
        with _SIDE_LOCK:
            for key in keys:
                _SIDE.pop(key, None)


def stamp_invalidate(row: Any) -> None:
    """A scoring attempt of this object begins: a stamp any task holds for it from an earlier scoring is
    dropped first, before any capture, refusal, fallback or early return. Never raises; a failure poisons the
    task (none of its stamps may stand)."""
    try:
        _drop_pending(row)
    except Exception as exc:
        _count("stamp_invalidate_failed:" + _fail_class(exc))
        poison()


def _drop_pending(row: Any) -> None:
    """Drop every pending stamp held for this exact object, in any task (a child task's rescoring must not
    leave the parent's earlier stamp standing). One lookup per task holding stamps (bounded by the tasks in
    flight)."""
    with _PENDING_LOCK:
        for pending in list(_PENDING.values()):
            item = pending.get(id(row))
            if item is not None and item[0] is row:
                pending.pop(id(row), None)


_GENERATIONS = itertools.count(1)
_SIDE_LOCK = threading.Lock()
_SIDE: "OrderedDict[Tuple[str, int], Tuple[float, Dict[str, Any]]]" = OrderedDict()
_PENDING: "weakref.WeakKeyDictionary[Any, Dict[int, Tuple[Any, Dict[str, Any]]]]" = weakref.WeakKeyDictionary()
_FLIGHTS: "weakref.WeakKeyDictionary[Any, Tuple[str, int]]" = weakref.WeakKeyDictionary()
_PENDING_LOCK = threading.Lock()
# tasks in which an instrumentation call failed: they hold no stamp and bind none (fail closed)
_POISONED: "weakref.WeakSet[Any]" = weakref.WeakSet()
# per task, per symbol: the configuration and proof completeness of pass 1 and of each settlement run's
# scorings (role published or shadow), so a stamp's publication choice can bind every contributing pass
_TRAJ: "weakref.WeakKeyDictionary[Any, OrderedDict[str, Dict[str, Any]]]" = weakref.WeakKeyDictionary()
MAX_TRAJ_SYMBOLS = 512


def poison(collector: Any = None) -> None:
    """An instrumentation call failed. Nothing of this request may verify (its collector is marked), and the
    current task's pending stamps are dropped and it binds no more. Business results are untouched. Never
    raises."""
    try:
        c = collector if collector is not None else current()
        if c is not None:
            c.instrumentation_failed = True
    except Exception:
        pass
    try:
        task = _current_task()
        if task is not None:
            with _PENDING_LOCK:
                _PENDING.pop(task, None)
                _TRAJ.pop(task, None)
                _POISONED.add(task)
    except Exception:
        pass
    try:
        _count("instrumentation_error")
    except Exception:
        pass


def _task_poisoned(task: Any) -> bool:
    try:
        return task is not None and task in _POISONED
    except Exception:
        return True


def trajectory_scored(row: Any, proof: Any, settling: Optional[bool] = None) -> None:
    """One canonical scoring (complete proof or not) for the provenance trajectory of its symbol: a scoring
    outside settlement starts a new trajectory (its pass 1 is owned by the stamp this task holds for that exact
    object, never by an id-keyed table that could outlive it); a settlement scoring joins the current run."""
    task = _current_task()
    if task is None or not _readable_row(row):
        return
    sym = _row_symbol(row)
    rec = ((proof.get("config_sha256"), proof_complete(proof), proof.get("input_sha256"),
            proof.get("output_replay_sha256")) if isinstance(proof, Mapping) else (None, False, None, None))
    with _PENDING_LOCK:
        per = _TRAJ.get(task)
        if per is None:
            per = _TRAJ[task] = OrderedDict()
        if not _settling(row, settling):
            per[sym] = {"pass1": None, "runs": [], "current": None}
        else:
            t = per.get(sym)
            if t is None:
                t = per[sym] = {"pass1": None, "runs": [], "current": None}
            if t["current"] is not None:
                t["runs"][t["current"]]["passes"].append(rec)
            else:
                t.setdefault("orphans", []).append(rec)     # a settlement scoring outside any run
        per.move_to_end(sym)
        while len(per) > MAX_TRAJ_SYMBOLS:
            per.popitem(last=False)


def trajectory_run(row: Any, role: Optional[str]) -> None:
    """Settlement starts (published or shadow) or ends (None) a run for this row's symbol."""
    task = _current_task()
    if task is None:
        return
    sym = _row_symbol(row)
    with _PENDING_LOCK:
        per = _TRAJ.get(task)
        t = per.get(sym) if per is not None else None
        if t is None:
            return
        if role is None:
            t["current"] = None
        else:
            if role == "published":
                # the run settles this exact object: its own pass 1, never another row's of the same symbol
                t["pass1"] = _pass1_of(task, row)
            t["runs"].append({"role": str(role), "passes": [], "owner": (id(row), _source_digest(row))})
            t["current"] = len(t["runs"]) - 1


_DIAGNOSTIC_KEYS = ("last_error_class", "lastErrorClass", "errorClass", "error_class")


def _capture_parts(row: Any, issues: List[str], cap: int) -> Tuple[str, Optional[bytearray], int]:
    """A scorer input's canonical form in parts (digest, bytes when at most `cap`, length), as a capture
    records it. The scorer embeds its error-class diagnostic as text: one of another type cannot be replayed
    exactly (a canonical form reorders a mapping), so the record is unreplayable."""
    if _readable_row(row):
        for key in _DIAGNOSTIC_KEYS:
            value = row.get(key)
            if value is not None:
                if not _type_in(type(value), _SAFE_KEY_TYPES):
                    issues.append("$." + key + ":diagnostic")
                break
    with _capturing():
        return _digest_parts(_encoded_iter(row, issues), cap)


class _capturing:
    """While active (this thread), encode_value encodes a scorer input: a scalar whose conversions a replay
    cannot reproduce makes the record unreplayable."""

    def __enter__(self) -> None:
        self._prev = getattr(_STREAM_STATE, "capture", False)
        _STREAM_STATE.capture = True

    def __exit__(self, *exc: Any) -> None:
        _STREAM_STATE.capture = self._prev


# Every row name core.scoring.compute_scores can read: each literal of the _get, _get_float and .get calls and
# each name list in compute_scores and every module function it reaches (aliases and camelCase included),
# beyond the settlement source fields. The guard covers them all, generated forecasts and warnings included:
# the engine's own synchronous transformations after scoring advance it explicitly (note_enrichment, guard
# spans), so nothing is excluded to make room for them. tests/test_v6_receipt_guard_inventory.py derives the
# same inventory from the scorer's source and requires every name to be guarded.
_OBSERVED_SCORER_INPUTS: Tuple[str, ...] = (
    "3M", "52w_position_pct", "_decision_symbol", "ai_confidence", "asset_class", "avg_volume_10d",
    "avg_volume_30d", "beta", "beta_5y", "candle_structure", "change_pct", "change_percent", "confidence",
    "confidence_score", "currency", "current_price", "data_quality", "data_sources", "day_high", "day_low",
    "day_range_position", "debtToEquity", "debt_equity", "debt_to_equity", "decision_symbol", "dividend_yield",
    "drawdown_30d", "errorClass", "error_class", "ev_ebitda", "ev_to_ebitda", "exchange", "expected_price_12m",
    "expected_price_1m", "expected_price_3m", "expected_return_12m", "expected_return_1m",
    "expected_return_3m", "expected_roi_12m", "expected_roi_1m", "expected_roi_3m", "fair_value", "flow",
    "flow_bias", "forecast_confidence", "forecast_price_12m", "forecast_price_1m", "forecast_price_3m",
    "forecast_unavailable", "growth_yoy", "horizon", "horizon_days", "horizon_days_effective", "industry",
    "industry_name", "intrinsic_value", "invest_period_days", "is_forecast_unavailable", "last",
    "lastErrorClass", "last_error_class", "last_price", "market_cap", "max_drawdown_1y", "max_drawdown_30d",
    "name", "net_margin", "operatingMarginTTM", "operating_margin", "pb", "pb_ratio", "pe_ratio", "pe_ttm",
    "peg", "peg_ratio", "percent_change", "position_52w_pct", "previous_close", "price", "price_change_5d",
    "price_to_book", "price_to_sales", "profitMargins", "profit_margin", "providers", "ps", "ps_ratio",
    "requested_symbol", "returnOnAssets", "returnOnEquity", "return_on_assets", "return_on_equity",
    "revenue_growth", "revenue_growth_yoy", "roa", "roe", "rsi", "rsi14", "rsi_14", "sector_industry",
    "sharpe_1y", "symbol", "target_mean_price", "target_price", "ticker", "upside_pct", "var_95_1d", "vol_30d",
    "volatility_30d", "volatility_90d", "volume", "volume_ratio", "warnings", "week52_position_pct",
    "week_52_high", "week_52_low", "week_52_position_pct", "yield",
)
# Row names the scorer reads through an imported helper (core.financial_units.margin_value reads
# MARGIN_UNIT_KEY), and the row state a publication's evidence depends on beyond the scorer's inputs: the
# settlement's confidence-provenance markers (they decide what a settle iterate scores), the raw model basis
# behind a capped displayed intrinsic value, and the scored fields themselves. A buffer whose state differs
# here was not produced by the evidence it would otherwise carry. The transient in-settlement flag is not a
# guarded name: the stamp records it at scoring (settlement_active, never a pass 1), and what it changes in a
# scoring is the derived-confidence marker, which is guarded.
_GUARDED_STATE: Tuple[str, ...] = (
    "_margin_unit_basis", "_f7_conf_derived", "_f7_conf_synthetic", "_intrinsic_display_basis",
) + SCORED_FIELDS
_SOURCE_FIELDS_CACHE: Dict[int, Tuple[Tuple[str, ...], Tuple[str, ...]]] = {}


MAX_SETTLEMENT_DIAGNOSTIC = 16384    # characters of a scoring_settlement diagnostic that are ever decoded
_MAX_DECIMAL_BYTES = 4096           # a Decimal larger in memory than this is never converted to text (M1)
_GUARD_TAGGED_TYPES = (Decimal, datetime, date, set, frozenset)


def _guard_tagged(t: Any) -> bool:
    """Exact types the guard reads through the tagged content encoding: Decimal, datetime, date, set, frozenset,
    and NumPy's int64 and float64. A subclass of any type, or any other type, leaves the row without a guard."""
    if any(t is g for g in _GUARD_TAGGED_TYPES):
        return True
    np = sys.modules.get("numpy")
    return np is not None and (t is getattr(np, "int64", None) or t is getattr(np, "float64", None))


def _source_fields() -> Tuple[str, ...]:
    """The guarded names: the engine's settlement source fields and the observed scorer inputs."""
    eng = sys.modules.get("core.data_engine_v2")
    base = getattr(eng, "_F7_SETTLE_SOURCE_FIELDS", None) if eng is not None else None
    if type(base) is not tuple or not base:
        return ()
    hit = _SOURCE_FIELDS_CACHE.get(id(base))
    if hit is not None and hit[0] is base:
        return hit[1]
    merged = tuple(sorted({k for k in base + _OBSERVED_SCORER_INPUTS + _GUARDED_STATE if type(k) is str}))
    _SOURCE_FIELDS_CACHE.clear()
    _SOURCE_FIELDS_CACHE[id(base)] = (base, merged)
    return merged


class _Unguardable(Exception):
    """A guarded value of a type the guard does not read: the row keeps no evidence by identity."""


_GUARD_TEXT_SLICE = 16 * 1024
_GUARD_BYTES_SLICE = 64 * 1024


def _guard_parts(value: Any, depth: int = 0, held: Optional[List[int]] = None) -> Any:
    """A value's guard form in parts: a type tag, then its content, every text and byte value streamed in
    slices (M1: a long field is never copied whole, whatever its size). Exact built-in containers and scalars
    are read directly; any other value goes through the capture's own encoding (which never runs application
    code) and raises _Unguardable when a capture could not replay it. A mapping's sorted name list is held
    while its entries stream, so a mapping and the mappings enclosing it share one MAX_STREAMED_KEYS budget
    (`held`), the capture's own rule: nested mappings never hold more names than one capture could (M1), and
    a value past the budget leaves the row without a guard. The form is internal: it is compared only with
    another guard."""
    if held is None:
        held = [0]
    tv = type(value)
    if value is None:
        yield b"N"
    elif tv is bool:
        yield b"T" if value else b"F"
    elif tv is int:
        yield b"i" + int.__repr__(value).encode("ascii") + b";"
    elif tv is float:
        yield b"f" + float.__repr__(value).encode("ascii") + b";"
    elif tv is str:
        n = str.__len__(value)
        yield b"s%d:" % n
        for start in range(0, n, _GUARD_TEXT_SLICE):
            yield str.encode(value[start:start + _GUARD_TEXT_SLICE], "utf-8", "surrogatepass")
    elif tv is bytes or tv is bytearray:
        yield (b"b" if tv is bytes else b"a") + b"%d:" % len(value)
        view = memoryview(value)
        for start in range(0, len(value), _GUARD_BYTES_SLICE):
            yield view[start:start + _GUARD_BYTES_SLICE]
    elif tv is list or tv is tuple:
        if depth >= MAX_ENCODE_DEPTH:
            raise _Unguardable("depth")
        yield (b"l" if tv is list else b"t") + b"%d[" % len(value)
        for item in value:
            yield from _guard_parts(item, depth + 1, held)
        yield b"]"
    elif tv is dict:
        size = dict.__len__(value)
        if depth >= MAX_ENCODE_DEPTH or held[0] + size > MAX_STREAMED_KEYS:
            raise _Unguardable("mapping")
        held[0] += size
        try:
            # insertion order, never sorted: production selects aliases and nested provider values by iteration
            # order, so two mappings that differ only in order are different states (and no name list is held)
            yield b"d%d{" % size
            for k, item in dict.items(value):
                if type(k) is not str:
                    raise _Unguardable("key")
                yield from _guard_parts(k, depth + 1, held)
                yield from _guard_parts(item, depth + 1, held)
            yield b"}"
        finally:
            held[0] -= size
    else:
        # any other value (a Decimal, a date, a set, a NumPy scalar ...) in the receipt's tagged content
        # encoding, which never runs application code: the guard compares the same object's state over time,
        # so a replay rule does not apply here (the scorer capture refuses such inputs on its own). A value the
        # encoding cannot represent (an application object, an Enum member) leaves the row without a guard.
        if not _guard_tagged(tv):
            raise _Unguardable("type")     # a scalar subclass or other type: its conversions could differ (C)
        if tv is Decimal and sys.getsizeof(value) > _MAX_DECIMAL_BYTES:
            raise _Unguardable("decimal")  # never converted to text (M1)
        issues: List[str] = _Issues()
        yield b"e" + str.encode(_type_name(tv)[:60], "ascii", "replace") + b";"
        for part in _encoded_iter(value, issues, "$", depth):
            yield part
        if issues:
            raise _Unguardable("type")


_SETTLE_FLAG = "_f7_settlement_active"
_CACHE_CLOCK = "last_updated_utc"


def _source_digest(row: Any, finishing: bool = False, without_clock: bool = False) -> Optional[str]:
    """The guard of an object-identity record: the digest of the row's complete readable state, every field
    (scorer inputs, the engine's own post-scoring state, the scored fields), streamed in slices however large
    a field is. Two scorings with different histories can leave equal scorer-read names after the engine's
    own transformations, but never an equal complete state unless the published content is the same. The
    settlement state enters in its effective form: the flag absent, False or 0 is inactive and any other value
    active (_settling), so only a real change of state changes the guard; `finishing` takes the state as
    active (a settled candidate whose only change is the flag's removal, stamp_choice). `without_clock` leaves
    out the cache timestamp (cache_written: one added after the stamp, when it was absent then). None when the
    row or a field cannot be read without application code: such a row keeps no evidence by identity. A buffer
    whose state changed without a rescoring no longer matches; only the engine's own transformations advance a
    guard (note_enrichment, guard spans)."""
    if not _source_fields() or not _readable_row(row):
        return None
    try:
        size = dict.__len__(row)
        if size > MAX_STREAMED_KEYS:
            return None
        if _SETTLE_FLAG in row and _flag_truth(dict.__getitem__(row, _SETTLE_FLAG)) is None:
            return None        # a flag value the engine would truth-test with application code
        h = hashlib.sha256()
        h.update(b"settle:active;" if finishing or _settling(row) else b"settle:inactive;")
        held = [size]          # the row's own names count against the mappings' shared budget (M1)
        for k in dict.keys(row):           # insertion order: alias and nested-value selection depend on it
            if type(k) is not str:
                return None
            if k == _SETTLE_FLAG or (without_clock and k == _CACHE_CLOCK
                                     and _scalar_timestamp(dict.__getitem__(row, k))):
                continue
            for part in _guard_parts(k):
                h.update(part)
            for part in _guard_parts(dict.__getitem__(row, k), 0, held):
                h.update(part)
        return h.hexdigest()
    except (_Unguardable, ValueError, OverflowError, UnicodeError):
        return None
    except Exception:
        return None


def _pass1_of(task: Any, row: Any) -> Any:
    """The pass 1 this exact object carries: the stamp this task holds for it (made by its own scoring, or
    transferred to it explicitly by carry_stamp), while its observed inputs are still the ones that stamp was
    guarded with. A matching input elsewhere never proves that its output was consumed. The caller holds
    _PENDING_LOCK."""
    pending = _PENDING.get(task)
    item = pending.get(id(row)) if pending else None
    if item is None or item[0] is not row or item[2] is None or item[2] != _source_digest(row):
        return None
    st = item[1]
    if st.get("settlement_active") or st.get("conflicts"):
        return None
    return (st.get("config_sha256"), True, st.get("input_sha256"), st.get("output_replay_sha256"))


def _advance_guard(obj: Any, before: str, after: str) -> None:
    """The engine's own synchronous transformation changed this exact object's guarded names: every guard it
    holds that still equals `before` advances to `after`: the request's lineage, this task's pending stamp,
    this task's settlement-run owners, and the stamps bound to cache generations that store it. A guard that
    already differed (the buffer was replaced first) stays as it was. The caller took `before` immediately
    before the transformation, with no await in between."""
    observer = current()
    if observer is not None:
        observer.advance_guard(obj, before, after)
    task = _current_task()
    with _PENDING_LOCK:
        if task is not None:
            pending = _PENDING.get(task)
            item = pending.get(id(obj)) if pending else None
            if item is not None and item[0] is obj and item[2] == before:
                pending[id(obj)] = (obj, item[1], after)
            per = _TRAJ.get(task)
            if per is not None:
                was, now = (id(obj), before), (id(obj), after)
                for t in per.values():
                    for run in t.get("runs") or ():
                        if run.get("owner") == was:
                            run["owner"] = now
        keys = list(_BOUND.get(id(obj), ()))
    if keys:
        with _SIDE_LOCK:
            for key in keys:
                entry = _SIDE.get(key)
                if entry is not None and entry[2] == before:
                    _SIDE[key] = (entry[0], entry[1], after)


_RETIRED_OWNER = "retired"            # a run owner guard no digest equals


def _retire_mismatched(obj: Any, now: Optional[str]) -> None:
    """At the entry of one of the engine's own transformations of this exact object: every guard it holds that
    no longer equals the object's current guard `now` (the buffer was replaced, or can no longer be guarded)
    retires its evidence: the request's lineage and choice, every task's pending stamp for it, its settlement-run
    ownership, and the stamps bound to cache generations that store it. A transformation then advances only
    evidence that described the object as it entered, and can never restore evidence by reproducing the
    recorded names (ZQ-26 C: false verification). Retiring one too many only makes a row unverifiable."""
    for collector in _observers():
        collector.retire_mismatch(obj, now)
    with _PENDING_LOCK:
        for pending in list(_PENDING.values()):
            item = pending.get(id(obj))
            if item is not None and item[0] is obj and (now is None or item[2] != now):
                pending.pop(id(obj), None)
        for per in list(_TRAJ.values()):
            for t in per.values():
                for run in t.get("runs") or ():
                    owner = run.get("owner")
                    if type(owner) is tuple and len(owner) == 2 and owner[0] == id(obj) \
                            and (now is None or owner[1] != now):
                        run["owner"] = (id(obj), _RETIRED_OWNER)
        keys = list(_BOUND.get(id(obj), ()))
    if keys:
        with _SIDE_LOCK:
            for key in keys:
                entry = _SIDE.get(key)
                if entry is not None and (now is None or entry[2] != now):
                    _SIDE.pop(key, None)


def transform_begin(row: Any) -> Optional[str]:
    """One of the engine's own synchronous transformations of a scored row begins (phase DD): the row's guard
    now, which note_enrichment needs at the end, after every guard the row holds that no longer matches it has
    retired its evidence (_retire_mismatched). Never raises (None: no advancement; a failure poisons)."""
    try:
        now = _source_digest(row)
        _retire_mismatched(row, now)
        return now
    except Exception as exc:
        _count("transform_failed:" + _fail_class(exc))
        poison()
        return None


def note_enrichment(row: Any, before: Optional[str]) -> None:
    """The engine's own synchronous enrichment of a scored row (phase DD: a synthesized market cap, a captured
    provider rating, regenerated forecasts) changed guarded names it does not rescore: the guards this exact
    object holds advance from `before` to its current names (_advance_guard). Never raises."""
    try:
        if before is None:
            return
        after = _source_digest(row)
        if after is None or after == before:
            return
        _advance_guard(row, before, after)
    except Exception as exc:
        _count("note_enrichment_failed:" + _fail_class(exc))
        poison()


_GUARD_SPAN: "contextvars.ContextVar[Optional[List[List[Any]]]]" = contextvars.ContextVar(
    "tfb_receipt_guard_span", default=None)


def span_begin(*rows: Any) -> Any:
    """A synchronous span of the engine's own transformations begins (no await until span_end): each row's
    guard is taken now. Returns the token span_end needs. Never raises (None: no span)."""
    try:
        items: List[List[Any]] = []
        for row in rows:
            if row is not None and not any(item[0] is row for item in items):
                now = _source_digest(row)
                _retire_mismatched(row, now)
                items.append([row, now])
        return _GUARD_SPAN.set(items)
    except Exception as exc:
        _count("span_failed:" + _fail_class(exc))
        poison()
        return None


def span_add(row: Any) -> None:
    """A row the span's transformations will change next (a settled candidate), its guard taken now."""
    try:
        items = _GUARD_SPAN.get()
        if items is not None and row is not None and not any(item[0] is row for item in items):
            now = _source_digest(row)
            _retire_mismatched(row, now)
            items.append([row, now])
    except Exception as exc:
        _count("span_failed:" + _fail_class(exc))
        poison()


def span_advance() -> None:
    """Advance every row of the current span across what the engine changed since its guard was last taken
    (before a publication choice consumes the evidence, and at the span's end). Never raises."""
    try:
        items = _GUARD_SPAN.get()
        if not items:
            return
        for item in items:
            before = item[1]
            after = _source_digest(item[0])
            if before is not None and after is not None and after != before:
                _advance_guard(item[0], before, after)
            item[1] = after
    except Exception as exc:
        _count("span_failed:" + _fail_class(exc))
        poison()


def span_end(token: Any) -> None:
    """The span ends: its rows advance one last time and the previous span (if any) is current again."""
    if token is None:
        return
    try:
        span_advance()
    finally:
        try:
            _GUARD_SPAN.reset(token)
        except Exception as exc:
            _count("span_failed:" + _fail_class(exc))
            poison()


def _contributing_recs(task: Any, sym: str, choice: str, run_pass: Optional[int],
                       params: Optional[Mapping[str, Any]] = None, owner: Any = None) -> Optional[List[Any]]:
    """The (configuration, proof complete, input digest, replay-output digest) record of every pass the
    publication depends on, from this task's trajectory (the engine scores and settles a row in one task);
    None when any is missing. Pass 1 always; the published run, if one ran, must hold exactly the passes the
    settlement reports it ran (passes_run); a settled publication depends on its first k-1 scorings, any other
    choice on the whole run (its stability decided what was published). Shadow runs never count. The caller
    holds _PENDING_LOCK."""
    per = _TRAJ.get(task)
    t = per.get(sym) if per is not None else None
    if t is None or t.get("pass1") is None or t.get("orphans"):
        return None
    # `owner`: a choice that publishes the object itself counts only the runs that settled that object (a
    # settlement-off decision has none of its own, so it never imports another row's run)
    published = [r for r in t["runs"] if r["role"] == "published"
                 and (owner is None or r.get("owner") == owner)]
    ran = params.get("passes_run") if isinstance(params, Mapping) else None
    if ran is not None:
        # the published run holds exactly the scorings the settlement reports it ran
        held = len(published[-1]["passes"]) if published else 0
        if held != int(ran):
            return None
    if choice == CHOICE_SETTLED:
        need = max(0, int(run_pass) - 1) if run_pass is not None else None
        if not published or need is None or len(published[-1]["passes"]) < need:
            return None
        return [t["pass1"]] + published[-1]["passes"][:need]
    return [t["pass1"]] + (published[-1]["passes"] if published else [])


def contributing_digest(recs: Optional[Sequence[Any]]) -> Optional[str]:
    """The identity of a publication's contributing passes: their configurations and proof completeness."""
    if recs is None:
        return None
    return digest([[rec[0], bool(rec[1]), rec[2] if len(rec) > 2 else None, rec[3] if len(rec) > 3 else None]
                   for rec in recs])


_mono = time.monotonic          # test seam


def _side_ttl_seconds() -> float:
    try:
        ttl = float(os.getenv("ENGINE_CACHE_TTL_SECONDS") or 30)
    except ValueError:
        ttl = 30.0
    return 2.0 * max(1.0, ttl)


def capture_for_stamp(row: Any) -> Optional[Tuple[str, Any]]:
    """The input digest for a provenance stamp when no request collector is active; None when the input
    cannot be replayed exactly (such a scoring is never stamped)."""
    try:
        issues: List[str] = _Issues()
        key, _data, size = _capture_parts(row, issues, 0)
        if issues:
            _count("stamp_refused:unreplayable")
            return None
        if size > MAX_RECORD_RAW_BYTES:
            # the same record limit as a receipt's: such an input is never stampable, whoever scored it
            _count("stamp_refused")
            return None
        return key, None, False
    except Exception as exc:
        _count("stamp_capture_failed:" + _fail_class(exc))
        return None


def stamp(row: Any, patch: Any, captured: Optional[Tuple[str, Any]],
          proof: Optional[Mapping[str, Any]] = None, settling: Optional[bool] = None) -> None:
    """A canonically scored row's provenance, held for the task that scored it until the row is cached (then
    bound to that cache entry's generation). Nothing is written into the row. A scoring that could not be
    verified fresh is never stamped, so reuse can never make it verifiable: an unreplayable input, a
    substitute scorer, or weights that contradict overall_score_raw. Never raises."""
    try:
        if not isinstance(row, dict) or captured is None:
            return
        if proof is None:
            proof = scoring_proof(row, patch, captured)
        if not proof_complete(proof):
            _count("stamp_refused")                              # incomplete or failed proof: never stamped
            return
        task = _current_task()
        if task is None:
            _count("stamp_no_task")
            return
        if _task_poisoned(task):
            _count("stamp_refused")
            return
        out_digest = proof.get("output_replay_sha256")
        ident = worker_identity()
        st = {
            "v": STAMP_SCHEMA,
            "worker_token": ident.get("worker_token"),
            "pid": ident.get("pid"),
            "scorer_sha256": scorer_identity().get("sha256"),
            "config_sha256": proof.get("config_sha256"),            # the configuration at scoring time
            "symbol": _row_symbol(row),
            "input_sha256": captured[0],
            "output_replay_sha256": out_digest,
            "settlement_active": _settling(row, settling),
            # the engine's pipeline scored it: no reuse without the publication choice that followed
            "choice_required": bool(proof.get("choice_required")),
            "scored": scored_fields(row),
            "identity": identity_fields(row),
            "scorer_callable_ok": proof.get("scorer_callable_ok"),
            "scored_utc": _utc_iso_ns(_now_ns()),
            # this scoring alone, until a publication choice binds the passes it depends on
            "contributing_sha256": contributing_digest([(proof.get("config_sha256"), True, captured[0],
                                                         proof.get("output_replay_sha256"))]),
        }
        if len(canonical_bytes(st)) > MAX_STAMP_BYTES:
            _count("stamp_oversize")
            return
        with _PENDING_LOCK:
            pending = _PENDING.get(task)
            if pending is None:
                pending = {}
                _PENDING[task] = pending
            pending.pop(id(row), None)
            while len(pending) >= MAX_PENDING_STAMPS_PER_TASK:
                pending.pop(next(iter(pending)))
                _count("stamp_pending_evicted")
            pending[id(row)] = (row, st, _source_digest(row))
    except Exception as exc:
        _count("stamp_failed:" + _fail_class(exc))


def stamp_choice(obj: Any, choice: str, run_pass: Optional[int] = None,
                 params: Optional[Mapping[str, Any]] = None) -> None:
    """Settlement's publication choice for this object, kept in the stamp the scoring task holds for it, so a
    later cache hit or join carries the original choice, pass and conflicts (S7). For every leader, opted in
    or not. Never raises."""
    try:
        task = _current_task()
        if task is None or not isinstance(obj, dict):
            return
        with _PENDING_LOCK:
            pending = _PENDING.get(task)
            item = pending.get(id(obj)) if pending else None
            if item is None or item[0] is not obj:
                return
            st = item[1]
            if (str(choice) == CHOICE_SETTLED and st.get("settlement_active") and not _settling(obj)
                    and item[2] is not None and item[2] == _source_digest(obj, finishing=True)):
                # the explicit settled choice completes an active candidate whose only change since its scoring
                # is the end of settlement: its guard takes the inactive state (the stamp keeps
                # settlement_active, so it is never a pass 1)
                item = (obj, st, _source_digest(obj))
                pending[id(obj)] = item
            st["settle_choice"] = str(choice)
            st["settle_params"] = _settle_params(params)
            if run_pass is not None:
                st["settle_pass"] = int(run_pass)
            try:
                st["decision_config_sha256"] = configuration_digest()
            except Exception:
                st["decision_config_sha256"] = "unavailable"
            # every pass the published values depend on must be bound too (S7); a choice that publishes the
            # object itself depends on that object's own pass 1
            owner = None
            if str(choice) != CHOICE_SETTLED:
                per = _TRAJ.get(task)
                t = per.get(_row_symbol(obj)) if per is not None else None
                if t is not None:
                    t["pass1"] = _pass1_of(task, obj)
                owner = (id(obj), _source_digest(obj))
            recs = _contributing_recs(task, _row_symbol(obj), str(choice), run_pass, st["settle_params"], owner)
            st["contributing_sha256"] = contributing_digest(recs)
            if recs is None or not all(rec[1] and rec[0] == st["decision_config_sha256"] for rec in recs):
                st["conflicts"] = sorted(set(st.get("conflicts") or []) | {"contributing_pass_unverified"})
            if choice == CHOICE_UNRESOLVED:
                st["conflicts"] = sorted(set(st.get("conflicts") or []) | {"settlement_unresolved"})
            if len(canonical_bytes(st)) > MAX_STAMP_BYTES:
                # M2: a stamp that no longer fits after its settlement metadata is dropped, never kept large
                pending.pop(id(obj), None)
                _count("stamp_oversize")
    except Exception as exc:
        _count("stamp_choice_failed:" + _fail_class(exc))
        poison()     # a choice that could not be recorded: no stamp of this task may stand


def carry_stamp(old: Any, new: Any) -> None:
    """The engine replaced the scored row object with a copy before caching it: the stamp this task holds for
    the old object (with the pass 1 it owns) now belongs to the copy, an explicit transfer, while the old
    object still has the observed inputs the stamp was guarded with; the copy's own inputs guard it from then
    on (cache_written still requires equal scored fields). A transfer moves the one entry: nothing grows.
    Never raises."""
    try:
        if old is new or type(new) is not dict:
            return
        # the destination's own earlier evidence never survives a replacement: its pending stamp and any stamp
        # bound to a cache generation that stored it
        _drop_pending(new)
        _retire_bound(new)
        for collector in _observers():
            collector.invalidate(new)
        task = _current_task()
        if task is None:
            return
        with _PENDING_LOCK:
            pending = _PENDING.get(task)
            item = pending.pop(id(old), None) if pending else None
            if item is not None and item[0] is old and item[2] is not None and item[2] == _source_digest(old):
                pending[id(new)] = (new, item[1], _source_digest(new))
    except Exception as exc:
        _count("carry_stamp_failed:" + _fail_class(exc))


def _prune_side(now: float) -> None:
    while _SIDE:
        key, item = next(iter(_SIDE.items()))
        expires = item[0]
        if expires > now and len(_SIDE) <= MAX_SIDE_TABLE_ENTRIES:
            break
        _SIDE.pop(key, None)


def cache_written(cache_key: str, value: Any) -> Optional[int]:
    """The engine's scored-row cache wrote `value` under `cache_key`: a new generation. When the task that
    wrote it holds a stamp for this exact object, the object still has the observed inputs the stamp was
    guarded with, and the stamp's scored fields still equal the object's, the stamp is bound to
    (cache_key, generation) with that guard. The flight (this task) remembers the generation it shared.
    Never raises; None on failure."""
    try:
        generation = next(_GENERATIONS)
        task = _current_task()
        st = None
        if task is not None:
            with _PENDING_LOCK:
                pending = _PENDING.get(task)
                item = pending.pop(id(value), None) if pending else None
            if item is not None and item[0] is value and not _task_poisoned(task):
                st = item[1]
                now_guard = _source_digest(value)
                if (item[2] is not None and now_guard is not None and item[2] != now_guard
                        and _CACHE_CLOCK in value and item[2] == _source_digest(value, without_clock=True)):
                    # the only change since the stamp is a cache timestamp added where there was none (the
                    # digest without it equals the stamp's, which a timestamp present then would not): bound
                    # with the current guard
                    item = (value, st, now_guard)
                if (item[2] is None or item[2] != now_guard
                        or not _typed_mapping_equal(st.get("scored"), scored_fields(value))):
                    _count("stamp_stale_at_write")
                    st = None
            with _PENDING_LOCK:
                _FLIGHTS[task] = (str(cache_key), generation)
        if st is not None:
            now = _mono()
            with _SIDE_LOCK:
                _SIDE[(str(cache_key), generation)] = (now + _side_ttl_seconds(), dict(st), item[2])
                _SIDE.move_to_end((str(cache_key), generation))
                _prune_side(now)
            with _PENDING_LOCK:     # the generation stores this object by reference: a rescoring retires it
                _BOUND.setdefault(id(value), []).append((str(cache_key), generation))
                _BOUND.move_to_end(id(value))
                while len(_BOUND) > MAX_SIDE_TABLE_ENTRIES:
                    _BOUND.popitem(last=False)
        return generation
    except Exception as exc:
        _count("cache_written_failed:" + _fail_class(exc))
        return None


def lookup_stamp(cache_key: Any, generation: Any, row: Any = _ABSENT) -> Optional[Dict[str, Any]]:
    """The stamp bound to exactly this cache key and generation, while it lives; else None (unverifiable).
    With `row` (the object the cache served), only while that object still has the observed inputs the stamp
    was guarded with when it was bound: a buffer whose contents were replaced after caching has none."""
    try:
        if cache_key is None or generation is None:
            return None
        guard = _source_digest(row) if row is not _ABSENT else None
        now = _mono()
        with _SIDE_LOCK:
            item = _SIDE.get((str(cache_key), int(generation)))
            if item is None:
                return None
            if item[0] <= now:
                _SIDE.pop((str(cache_key), int(generation)), None)
                return None
            if row is not _ABSENT and (guard is None or item[2] != guard):
                return None
            return dict(item[1])
    except Exception as exc:
        _count("lookup_stamp_failed:" + _fail_class(exc))
        return None


def flight_result(task: Any) -> Optional[Tuple[str, int]]:
    """The (cache key, generation) a single-flight leader's task cached and shared, if any."""
    try:
        with _PENDING_LOCK:
            return _FLIGHTS.get(task)
    except Exception:
        return None


def _reset_side_table() -> None:
    """Tests only."""
    with _SIDE_LOCK:
        _SIDE.clear()
    with _PENDING_LOCK:
        _BOUND.clear()
        _PENDING.clear()
        _FLIGHTS.clear()


# --------------------------------------------------------------------------
# Sessions (route side)
# --------------------------------------------------------------------------
@dataclass
class Session:
    status: str
    ready: bool = False
    key: Optional[bytes] = field(default=None, repr=False)
    key_id: Optional[str] = None
    context: Optional[Dict[str, Any]] = field(default=None, repr=False)
    request: Optional[Dict[str, Any]] = None
    started_ns: int = 0
    e1: Optional[Dict[str, Any]] = None
    e2_start: Optional[Dict[str, Any]] = None
    collector: Optional[Collector] = field(default=None, repr=False)
    receipt_bytes: int = 0
    added_response_bytes: int = 0
    pre_compaction: Optional[Dict[str, Any]] = None
    finish_started_ns: int = 0


_B64URL_RE = re.compile(r"^[A-Za-z0-9_-]+={0,2}$")


def _b64url_decode(text: str) -> bytes:
    """Strict base64url: any character outside the alphabet is an error (the stdlib decoder drops them)."""
    if not _B64URL_RE.match(text):
        raise ValueError("base64url")
    text = text.rstrip("=")
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def encode_context(context: Mapping[str, Any]) -> str:
    """The header value a caller sends: base64url (no padding) of the canonical JSON context."""
    return base64.urlsafe_b64encode(canonical_bytes(dict(context))).decode("ascii").rstrip("=")


def request_digest(body: Any) -> str:
    """The ordered request digest: SHA-256 of the canonical request body as the route received it."""
    return digest(body if body is not None else {})


def _is_credential_name(name: Any) -> bool:
    return str(name or "").strip().lower().replace("-", "_") in CREDENTIAL_KEYS


def check_query(items: Sequence[Tuple[str, str]]) -> Optional[str]:
    """The decoded query string, checked on its own before anything is hashed (A11): a credential-named key
    first, then keys outside the allowlist, then a repeated scalar key. None when it qualifies."""
    keys = [str(k) for k, _ in items]
    if any(_is_credential_name(k) for k in keys):
        return STATUS_CREDENTIAL_IN_QUERY
    seen: Dict[str, int] = {}
    for k in keys:
        if k not in REQUEST_ALLOWLIST:
            return STATUS_QUERY_KEY
        seen[k] = seen.get(k, 0) + 1
    if any(n > 1 and k not in _REPEATABLE_QUERY_KEYS for k, n in seen.items()):
        return STATUS_QUERY_REPEATED
    return None


def _supported_value(value: Any, depth: int = 0) -> bool:
    """A request value the receipt can bind (A11): a scalar (text, number, boolean, null) or a flat list of
    scalars. Mappings and nested lists are never bound: a credential could hide in them."""
    if value is None or isinstance(value, (bool, str)):
        return True
    if isinstance(value, (int, float)):
        return not (isinstance(value, float) and not math.isfinite(value))
    if isinstance(value, (list, tuple)) and depth == 0:
        return all(_supported_value(v, depth + 1) for v in value)
    return False


def effective_request(merged_body: Any, *, mode: Any, include_matrix_q: Any,
                      response_shape: str) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """The complete effective request (A11): the merged request after query values fill the body (the route's
    own merge rule), with the mode and include_matrix arguments and the response shape. (request, None), or
    (None, not-qualifying status) for a credential-named key, a key outside the allowlist, or a value with no
    canonical JSON form. Also used by the verifier and, in PR2, by the sync."""
    merged = dict(merged_body) if isinstance(merged_body, Mapping) else {}
    if any(_is_credential_name(k) for k in merged):
        return None, STATUS_CREDENTIAL_IN_BODY
    if any(str(k) not in REQUEST_ALLOWLIST for k in merged):
        return None, STATUS_REQUEST_KEY
    # validated recursively before anything is hashed: no mapping or nested structure anywhere
    if not all(_supported_value(v) for v in merged.values()):
        return None, STATUS_REQUEST_VALUE
    eff = {"merged": {str(k): merged[k] for k in sorted(merged, key=str)},
           "mode": "" if mode is None else str(mode),
           "include_matrix_query": include_matrix_q if isinstance(include_matrix_q, bool) else None,
           "response_shape": str(response_shape or "legacy")}
    try:
        canonical_bytes(eff)
    except (TypeError, ValueError):
        return None, STATUS_REQUEST_VALUE
    return eff, None


def query_digest(raw_query: Any) -> str:
    """The digest of the query string's original bytes as received (computed only after check_query), so two
    encodings of the same values never share a digest."""
    raw = raw_query if isinstance(raw_query, (bytes, bytearray)) else str(raw_query or "").encode("latin-1")
    return sha256_hex(bytes(raw))


def _valid_context_value(kind: str, value: Any) -> bool:
    if kind == "str":
        return isinstance(value, str) and value == CONTEXT_VERSION
    if kind == "id":
        return isinstance(value, str) and bool(_ID_RE.match(value))
    if kind in ("pos", "nonneg"):
        if isinstance(value, bool) or not isinstance(value, int):
            return False
        return value >= (1 if kind == "pos" else 0) and value < 10 ** 9
    if kind == "sha40":
        return isinstance(value, str) and bool(_SHA40_RE.match(value))
    if kind == "sha64":
        return isinstance(value, str) and bool(_SHA64_RE.match(value))
    if kind == "nonce":
        return isinstance(value, str) and bool(_NONCE_RE.match(value))
    if kind == "time":
        return isinstance(value, str) and len(value) <= 40 and bool(_TIME_RE.match(value))
    return False


def parse_context(header_value: Any, *, page: str, body_digest: str) -> Optional[Dict[str, Any]]:
    """The verified context, or None when the header is absent, too large, malformed, incomplete, carries an
    unknown field, or disagrees with the page served or the server's own request digest."""
    if not isinstance(header_value, str) or not header_value.strip():
        return None
    text = header_value.strip()
    if len(text) > (MAX_CONTEXT_BYTES * 4) // 3 + 4:
        return None
    try:
        raw = _b64url_decode(text)
    except (binascii.Error, ValueError):
        return None
    if len(raw) > MAX_CONTEXT_BYTES:
        return None
    try:
        ctx = json.loads(raw.decode("utf-8"))
    except Exception:
        return None
    if not isinstance(ctx, dict) or set(ctx.keys()) != set(_CONTEXT_FIELDS.keys()):
        return None
    for name, kind in _CONTEXT_FIELDS.items():
        if not _valid_context_value(kind, ctx.get(name)):
            return None
    if ctx["page"] != page or ctx["request_sha256"] != body_digest:
        return None
    return {name: ctx[name] for name in _CONTEXT_FIELDS}


def open_session(*, ask: str, context_header: Any, raw_body: Any, page: str, compact: bool, mode: str,
                 include_matrix_q: Optional[bool], method: str, merged_body: Any = None,
                 query_items: Sequence[Tuple[str, str]] = (), query_bytes: bytes = b"") -> Session:
    """Decide whether this opted-in request gets a receipt. Never raises; reads the key, never logs it. A
    credential-bearing or unsupported query string is refused before anything is hashed (A11)."""
    try:
        if str(ask).strip().lower() != ASK_VALUE:
            return Session(status=STATUS_UNSUPPORTED)
        if not receipts_enabled():
            return Session(status=STATUS_DISABLED)
        key, key_id = _signing_key()
        if key is None:
            return Session(status=STATUS_NO_KEY)
        items = [(str(k), str(v)) for k, v in (query_items or ())]
        refused = check_query(items)
        if refused is not None:
            return Session(status=refused)
        shape = "market-objects.v1" if compact else "legacy"
        # the original body is validated as received (response_shape included) before anything is hashed
        _raw_eff, refused = effective_request(raw_body, mode=mode, include_matrix_q=include_matrix_q,
                                              response_shape=shape)
        if refused is not None:
            return Session(status=refused)
        eff, refused = effective_request(merged_body if merged_body is not None else raw_body, mode=mode,
                                         include_matrix_q=include_matrix_q, response_shape=shape)
        if eff is None:
            return Session(status=refused or STATUS_REQUEST_KEY)
        body_digest = request_digest(raw_body)
        ctx = parse_context(context_header, page=page, body_digest=body_digest)
        if ctx is None:
            return Session(status=STATUS_CONTEXT_INVALID)
        started = _now_ns()
        return Session(
            status=STATUS_OK, ready=True, key=key, key_id=key_id, context=ctx,
            request={"sha256": body_digest, "page": page, "method": str(method or "")[:10],
                     "mode": str(mode or "")[:60], "include_matrix_query": include_matrix_q,
                     "response_shape": shape, "query_sha256": query_digest(query_bytes),
                     "effective": eff, "effective_sha256": digest(eff)},
            started_ns=started, e1=worker_identity(),
            e2_start={"scorer": scorer_identity(), "configuration_sha256": configuration_manifest()["sha256"]},
            collector=Collector(started),
        )
    except Exception as exc:
        _count("open_failed:" + _fail_class(exc))
        return Session(status="failed:" + _fail_class(exc))


def check_before_compaction(session: Optional[Session], result: Any) -> None:
    """Ruling (a): before the compact cut, every legacy row object must agree with its rows_matrix row. A legacy
    response is delivered uncut, and the output section runs this same check on it, so only a compact one is
    checked here."""
    if session is None or not session.ready:
        return
    if (session.request or {}).get("response_shape") != "market-objects.v1":
        return
    try:
        if not isinstance(result, Mapping):
            raise TypeError("envelope")
        reasons = _legacy_inconsistencies(result)
        session.pre_compaction = {"checked": True, "consistent": not reasons, "inconsistencies": reasons[:50],
                                  "envelope_sha256": digest(result)}
    except Exception as exc:
        session.pre_compaction = {"checked": False, "consistent": False, "error": _fail_class(exc)}


def abandon(session: Optional[Session]) -> None:
    """The request failed before its response (an exception, a cancelled task, a client disconnect): no
    receipt is built and the collector holds nothing afterwards (identity-test amendment A7, PR1's part)."""
    if session is None:
        return
    session.ready = False
    collector = session.collector
    if collector is not None:
        collector.clear()


def mark_emergency_fallback(session: Optional[Session]) -> None:
    """The route's emergency fallback served this request: no receipt, no evidence, never qualifying (A1)."""
    if session is None:
        return
    session.ready = False
    session.status = STATUS_EMERGENCY_FALLBACK
    collector = session.collector
    if collector is not None:
        collector.clear()


def activate(session: Session) -> Any:
    return _COLLECTOR.set(session.collector)


def deactivate(token: Any) -> None:
    try:
        _COLLECTOR.reset(token)
    except Exception as exc:  # pragma: no cover - a token from another context
        _count("reset_failed:" + _fail_class(exc))
        _COLLECTOR.set(None)


_RESERVED_META = (META_RECEIPT, META_STATUS)
_NONE_TYPE = type(None)
MAX_META_GROWTH_BYTES = 4 * 1024 * 1024     # what attaching receipt fields may allocate (M1: half of its 8 MiB)
_BUILTIN_BASES = (str, int, float)
_BASE_SLOTS = {(base, name): base.__dict__[name] for base in _BUILTIN_BASES
               for name in ("__hash__", "__eq__", "__ne__") if name in base.__dict__}


def _own_names(t: Any, names: Tuple[str, ...]) -> Optional[bool]:
    """Whether a class of t before its built-in base (str, int or float) defines one of `names`, read from the
    namespaces' keys only; None when t derives from none of them."""
    try:
        for klass in _TYPE_MRO.__get__(t):
            if klass is str or klass is int or klass is float:
                return False
            namespace = _TYPE_DICT.__get__(klass)
            for key in namespace:
                if type(key) is not str:
                    return True
                if key in names:
                    value = namespace[key]
                    # `__hash__ = str.__hash__` (the base's own slot, assigned again) is not the class's own method
                    if not any(value is _BASE_SLOTS.get((base, key)) for base in _BUILTIN_BASES):
                        return True
    except Exception:
        return True
    return None


def _builtin_hash(key: Any) -> Optional[int]:
    """A key's stored hash, computed by the built-in itself, when its type keeps its built-in base's hash."""
    t = type(key)
    if _own_names(t, ("__hash__",)) is not False:
        return None
    for base in _BUILTIN_BASES:
        if _subtype(t, base):
            return base.__hash__(key)
    return None


def _compare_safe(key: Any, hashes: Tuple[int, ...]) -> bool:
    """Whether looking up or inserting the receipt's exact text keys (whose hashes are `hashes`) can compare
    with this stored key only through built-in comparisons: an exact scalar, tuple or frozenset; a subclass of
    str, int or float without its own __eq__ or __ne__; or one with its own comparison but its base's hash, when
    that hash differs from the receipt keys' (it is then never compared). Any other key is not safe."""
    t = type(key)
    if t is str or t is int or t is float or t is bool or t is _NONE_TYPE or t is tuple or t is frozenset:
        return True
    own = _own_names(t, ("__eq__", "__ne__"))
    if own is None:
        return False
    if not own:
        return True
    stored = _builtin_hash(key)
    return stored is not None and stored not in hashes


def _growth_bytes(used: int, unicode_keys: bool) -> int:
    """At most what one insertion into a dict of `used` entries allocates: a full table grows to the smallest
    power of two of at least 3 x used slots (CPython's GROWTH_RATE), two thirds of them entries (16 bytes with
    text-only keys, else 24), plus its index (1 to 4 bytes a slot)."""
    size = 8
    while size < used * 3:
        size <<= 1
    index = 1 if size < 256 else 2 if size < 65536 else 4
    return 64 + size * index + (size * 2 // 3) * (16 if unicode_keys else 24)


def _can_insert(value: Dict[Any, Any], names: Tuple[str, ...], removed: Optional[int] = None) -> bool:
    """Whether `names` (exact text) can be inserted into this dict with built-in comparisons only and within
    MAX_META_GROWTH_BYTES of new allocation (one pass over the keys; nothing copied). A dict the route built for
    this response (`removed` known: the entries it took out since) whose table already has room for them
    allocates nothing; any other dict, whose allocation history is unknown, is held to the worst-case growth."""
    hashes = tuple(hash(name) for name in names)
    unicode_keys = True
    for key in dict.__iter__(value):
        if not _compare_safe(key, hashes):
            return False
        if type(key) is not str:
            unicode_keys = False
            # a non-exact text key whose own characters spell a name would take the insertion (built-in equality)
            # while the framework writes it differently (an Enum member's value): never inserted beside it
            if _subtype(type(key), str) and any(str.__eq__(key, name) is True for name in names):
                return False
    used = dict.__len__(value) + 1       # unknown history: the second insertion may be the one that grows it
    if removed is not None:
        free = _free_slots(value, removed)
        if free is not None:
            if free >= len(names):
                return True
            used = dict.__len__(value) + free    # known room: the table grows when that room is used up
    return _growth_bytes(used, unicode_keys) <= MAX_META_GROWTH_BYTES


class _ProjectionState:
    """One opted-in request's projection scope: the task that owns it, whether it is open, the one meta the route
    last built for the response (and the entries since removed from it), and the meta, if any, whose reserved
    entries could not be removed and are withheld when the response is written (withheld_chunks)."""
    __slots__ = ("owner", "open", "meta", "removed", "withheld", "origin", "budget")

    def __init__(self, owner: Any) -> None:
        self.owner = owner
        self.open = True
        self.meta: Any = None
        self.removed = 0
        self.withheld: Any = None
        self.origin: Any = None
        self.budget = MAX_META_GROWTH_BYTES     # all metadata copies of this response together


_PROJECTION: "contextvars.ContextVar[Optional[_ProjectionState]]" = contextvars.ContextVar(
    "tfb_producer_receipt_projection", default=None)


def begin_projection() -> Any:
    """[route] Open an opted-in request's projection scope (ready or not), owned by the current task: its
    envelope's meta leaves upstream receipt fields out (the route withholds them inside the meta's own JSON
    projection), and the meta the route builds for the response is noted (note_fresh_meta)."""
    state = _ProjectionState(_current_task())
    return _PROJECTION.set(state), state


def end_projection(token: Any) -> None:
    """[route] Close the scope: closed and emptied first (no meta, no owner task), so a task that inherited the
    context keeps nothing of the request and never filters again; then the context is reset."""
    context_token, state = token
    state.open = False
    state.meta = None
    state.withheld = None
    state.origin = None
    state.owner = None          # a finished owner task (and its result) is never kept alive by an inherited context
    try:
        _PROJECTION.reset(context_token)
    except Exception:  # pragma: no cover - a token from another context
        _PROJECTION.set(None)


def _active_projection() -> Optional[_ProjectionState]:
    state = _PROJECTION.get()
    if state is None or not state.open or state.owner is not _current_task():
        return None
    return state


def projecting() -> bool:
    """Whether an open projection scope is owned by the current task (False in any other task, even one that
    inherited the context, and after the scope is closed)."""
    return _active_projection() is not None


def withhold_reserved(meta: Any) -> Tuple[Any, int, bool]:
    """[route] The projected meta to deliver without its entries whose published key names a reserved receipt
    field as the framework's typed serializer writes it (_key_written): (meta, entries removed from it in place,
    whether it verifies). No lookup is made with a non-exact key, nothing is allocated before its size is charged
    against the request's copy allowance (_spend), and unrelated metadata is always kept, in order.

    One pass over the keys (no lookup, no list) counts the reserved entries. With every key exact text, at most two
    are deleted by exact-text lookup (built-in hashing and comparison only); their slots stay used, so the
    capacity is still known from the count. With any other key, the other entries are copied in order into a new
    dict keyed by exact copies of their written text, when every key's text can be read, the copies and the
    table fit what remains of the allowance and no two kept keys write the same text; otherwise the meta is
    returned unchanged with False: the caller then withholds the reserved entries when the response is written
    (withheld_chunks) and the request does not verify."""
    if type(meta) is not dict:
        return meta, 0, False
    exact = True
    readable = True
    reserved = 0
    charge = 0
    for key in dict.__iter__(meta):
        if type(key) is str:
            if key == META_RECEIPT or key == META_STATUS:      # exact text: str's own comparison
                reserved += 1
            continue
        exact = False
        text = _key_written(key)
        if text is None:
            readable = False
        elif _names_reserved(text):
            reserved += 1
        else:
            charge += _copy_charge(text)
    if reserved == 0 and readable:
        return meta, 0, True
    if exact:
        removed = 0
        for name in _RESERVED_META:
            if dict.__contains__(meta, name):
                dict.__delitem__(meta, name)
                removed += 1
        return meta, removed, True
    retained = dict.__len__(meta) - reserved
    if readable and _spend(2 * _growth_bytes(retained, True) + charge):
        kept: Dict[str, Any] = {}
        for key, value in dict.items(meta):
            text = key if type(key) is str else _key_written(key)
            if text is None or _names_reserved(text):
                continue
            dict.__setitem__(kept, _exact_text(text), value)
        if dict.__len__(kept) == retained:
            return kept, 0, True
    return meta, 0, False


class _Serialized:
    """A key's text as the framework's serializer wrote it: one JSON string literal (quotes included)."""

    __slots__ = ("data",)

    def __init__(self, data: bytes) -> None:
        self.data = data


_SERIALIZER_HOOKS = ("__pydantic_serializer__", "__pydantic_core_schema__", "__dataclass_fields__")
_RESERVED_LITERALS = (b'"' + META_RECEIPT.encode() + b'"', b'"' + META_STATUS.encode() + b'"')
_ENUM_EXPANSION = 8


def _plain_for_framework(value: Any, extra: Tuple[str, ...] = (), instance: bool = True) -> bool:
    """Whether the framework's typed serializer reads this object as its built-in base (an Enum member by its
    stored value): no class of its own (the standard library's builtins and enum modules aside) defines a hook
    that serializer reads (`extra`: more such names, `value` for an Enum member), and (`instance`) the object has
    no such attribute of its own. Classes are read through type's descriptors; the object's own attributes through
    object.__getattribute__ only once no class defines the name (so no descriptor or __getattr__ of the
    application runs, and an instance dict that does not exist yet is never created)."""
    chain = _class_chain(type(value), (type, _ENUM_META))
    if chain is None:
        return False
    names = _SERIALIZER_HOOKS + extra
    has_dict = False
    for klass, own in chain:
        if "__dict__" in own:
            has_dict = True
        module = own["__module__"] if "__module__" in own else None
        if type(module) is str and (module == "builtins" or module == "enum"):
            continue
        for name in names:
            if name in own:
                return False
    if instance and has_dict:
        for name in _SERIALIZER_HOOKS:
            try:
                object.__getattribute__(value, name)
            except AttributeError:
                continue
            except Exception:
                return False
            return False
    return True


def _key_written(key: Any, depth: int = 0) -> Any:
    """The text the framework's typed serializer writes for a dict key: exact text as it is; a text subclass by its
    own characters (the object, read only through str's methods; the serializer reads no hook for a key); True/False/None as true/false/None; an
    int by its digits; a plain Enum member by what its stored value writes. Any other key is written by the
    framework's own serializer (_Serialized), exactly as the legacy response writes it; None when that fails."""
    tk = type(key)
    if tk is str:
        return key
    if tk is bool:
        return "true" if key else "false"
    if key is None:
        return "None"
    if tk is int:
        return int.__repr__(key)
    if _subtype(tk, Enum):
        # a key: the serializer writes an Enum member by its `value` (its stored value unless a class redefines it)
        if depth < _ENUM_EXPANSION and _plain_for_framework(key, ("value",), instance=False):
            value = _enum_value(key)
            if value is not _ABSENT:
                return _key_written(value, depth + 1)
    elif _subtype(tk, str):
        return key          # a text key is written by its own characters (the serializer reads no key hook)
    try:
        data = _framework_json(key)
    except Exception:
        return None
    if data[:1] == b'"':
        return _Serialized(data)
    if data == b"null":
        return "None"
    try:
        return data.decode("ascii")
    except Exception:
        return None


def _names_reserved(text: Any) -> bool:
    """Whether a key's written text (from _key_written) names a reserved receipt field."""
    if text is None:
        return False
    tt = type(text)
    if tt is _Serialized:
        return text.data == _RESERVED_LITERALS[0] or text.data == _RESERVED_LITERALS[1]
    if tt is str:
        return text == META_RECEIPT or text == META_STATUS
    return str.__eq__(text, META_RECEIPT) is True or str.__eq__(text, META_STATUS) is True


def _copy_charge(text: Any) -> int:
    """What writing a kept key's text as an exact key allocates, at most (charged before the copy is made)."""
    try:
        if type(text) is _Serialized:
            return 4 * len(text.data) + 96
        return str.__sizeof__(text) + 16
    except Exception:
        return MAX_META_GROWTH_BYTES + 1


def _exact_text(text: Any) -> str:
    if type(text) is str:
        return text
    if type(text) is _Serialized:
        return json.loads(text.data)
    return str.__str__(text)


def _spend(amount: int) -> bool:
    """Charge a metadata copy against the request's allowance (MAX_META_GROWTH_BYTES for all its copies together,
    the envelope's and the compact shape's); outside a projection scope, against one allowance."""
    state = _active_projection()
    if state is None:
        return amount <= MAX_META_GROWTH_BYTES
    if amount > state.budget:
        return False
    state.budget -= amount
    return True


def note_withheld(meta: Any) -> None:
    """[route] Record the meta (an exact dict) whose reserved entries are withheld when the response is written,
    because they cannot be removed without an application key method. Only while the owning task's scope is open."""
    state = _active_projection()
    if state is not None and type(meta) is dict:
        state.withheld = meta


def withheld_meta() -> Any:
    """[route] The meta recorded by note_withheld for this response, else None."""
    state = _active_projection()
    return state.withheld if state is not None else None


def note_origin(origin: Any, delivered: Any) -> None:
    """[route] Record the meta as projected (its published keys as they are) behind the copy delivered in its place
    (keys as exact text), so that a later step that writes into the meta (the compact shape) does so with the
    published keys' own semantics, exactly as the legacy request does."""
    state = _active_projection()
    if state is not None and type(origin) is dict and type(delivered) is dict:
        state.origin = (origin, delivered)


def compaction_source(meta: Any) -> Any:
    """[route] The meta the compact shape copies: the projection behind a delivered copy (note_origin), else the
    meta itself."""
    state = _active_projection()
    if state is not None and state.origin is not None and state.origin[1] is meta:
        return state.origin[0]
    return meta


_WRITER_CHUNK = 64 * 1024
_WRITER_SLICE = 8 * 1024
_WRITER_ADAPTER: Any = None


def _framework_json(value: Any) -> bytes:
    """A value written by the framework's own serializer (FastAPI's typed response: pydantic's dump_json under
    Any), so its serializer hooks, numbers, escapes and non-finite floats match the legacy response exactly."""
    global _WRITER_ADAPTER
    if _WRITER_ADAPTER is None:
        from pydantic import TypeAdapter
        _WRITER_ADAPTER = TypeAdapter(Any)
    return _WRITER_ADAPTER.dump_json(value)


def _text_pieces(text: Any) -> Iterator[bytes]:
    """A text written as a JSON string, in slices (no copy of the whole text): read through str's own methods."""
    yield b'"'
    size = str.__len__(text)
    start = 0
    while start < size:
        yield _framework_json(str.__getitem__(text, slice(start, start + _WRITER_SLICE)))[1:-1]
        start += _WRITER_SLICE
    yield b'"'


def _bytes_pieces(data: Any) -> Iterator[bytes]:
    """Bytes written as the framework writes them (UTF-8 text), decoded and escaped in slices; invalid UTF-8 is
    handed to the framework's serializer, which refuses it as it does on the legacy response."""
    decoder = codecs.getincrementaldecoder("utf-8")("strict")
    size = bytes.__len__(data)
    try:
        yield b'"'
        start = 0
        while start < size:
            chunk = bytes.__getitem__(data, slice(start, start + _WRITER_SLICE))
            start += _WRITER_SLICE
            text = decoder.decode(chunk, final=start >= size)
            if text:
                yield _framework_json(text)[1:-1]
        yield b'"'
    except UnicodeDecodeError:
        yield _framework_json(data)          # raises exactly as the framework does for these bytes


def withheld_chunks(result: Dict[str, Any], withheld: Dict[Any, Any]) -> Iterator[bytes]:
    """[route] The response written as JSON (UTF-8 bytes, in chunks of about 64 KiB), as the framework writes the
    typed body (pydantic's dump_json), except that the `withheld` meta (the same object, wherever it is) leaves
    out every entry whose key, as written, names a reserved receipt field. Containers are walked through the
    built-in types' own iteration; text, bytes and plain Enum members over them are written in slices (never whole);
    every other value and key is written by the framework's serializer itself, its hooks included, exactly as the
    legacy response writes it. Types are read from the object itself, never through an application __class__."""
    def write_key(key: Any) -> Iterator[bytes]:
        text = _key_written(key)
        if text is None:
            yield _framework_json(key)               # raises as the framework does for this key
        elif type(text) is _Serialized:
            yield text.data
        else:
            yield from _text_pieces(text)

    def write(v: Any, expansion: int) -> Iterator[bytes]:
        tv = type(v)
        if v is None:
            yield b"null"
        elif tv is bool:
            yield b"true" if v else b"false"
        elif tv is str:
            yield from _text_pieces(v)
        elif tv is dict or (_subtype(tv, dict) and not _subtype(tv, Enum) and _plain_for_framework(v)):
            skip = v is withheld
            yield b"{"
            first = True
            for key, item in dict.items(v):
                if skip and _reserved_text(key):
                    continue
                if not first:
                    yield b","
                first = False
                yield from write_key(key)
                yield b":"
                yield from write(item, 0)
            yield b"}"
        elif (tv is list or tv is tuple or tv is set or tv is frozenset
              or (_subtype_any(tv, (list, tuple, set, frozenset)) and not _subtype(tv, Enum)
                  and _plain_for_framework(v))):
            iterate = (list.__iter__ if _subtype(tv, list) else tuple.__iter__ if _subtype(tv, tuple)
                       else set.__iter__ if _subtype(tv, set) else frozenset.__iter__)
            yield b"["
            first = True
            for item in iterate(v):
                if not first:
                    yield b","
                first = False
                yield from write(item, 0)
            yield b"]"
        elif _subtype(tv, Enum):
            value = _enum_value(v) if (expansion < _ENUM_EXPANSION
                                       and _plain_for_framework(v, ("value",))) else _ABSENT
            if value is _ABSENT:
                yield _framework_json(v)
            else:
                yield from write(value, expansion + 1)
        elif _subtype(tv, str) and _plain_for_framework(v):
            yield from _text_pieces(v)
        elif (tv is bytes or _subtype(tv, bytes)) and _plain_for_framework(v):
            yield from _bytes_pieces(v)
        else:
            yield _framework_json(v)

    buffer = bytearray()
    for piece in write(result, 0):
        buffer += piece
        if len(buffer) >= _WRITER_CHUNK:
            yield bytes(buffer)
            del buffer[:]
    if buffer:
        yield bytes(buffer)


def note_fresh_meta(meta: Any, removed: int = 0) -> None:
    """[route] Record the meta dict the route has just built for the response by insertion only, from which it then
    removed `removed` entries (each still occupies a slot of the table), so that its free capacity can be read
    from its size (_free_slots). Only the latest is kept, and only while the owning task's scope is open."""
    state = _active_projection()
    if state is not None and type(meta) is dict and type(removed) is int and removed >= 0:
        state.meta = meta
        state.removed = removed


def _fresh(meta: Any) -> Optional[int]:
    """The number of entries removed from this meta since the route built it, when the route built it for this
    response (its allocation history is known); None otherwise."""
    state = _active_projection()
    return state.removed if state is not None and state.meta is meta else None


def _free_slots(value: Dict[Any, Any], removed: int = 0) -> Optional[int]:
    """Insertions an exact dict built by insertion only, then `removed` entries taken out, takes without growing:
    its table's usable entries less the slots used (its entries plus the removed ones, whose slots CPython does
    not reuse). The table is read from the dict's own size (CPython's layout: an 80-byte object
    and keys header, a 1, 2 or 4-byte index per slot, two thirds of the slots as entries of 16 or 24 bytes); None
    when the size matches no table (an empty or shared table, another layout)."""
    if type(value) is not dict:
        return None
    total = dict.__sizeof__(value)
    used = dict.__len__(value)
    size = 8
    while size <= (1 << 32):
        index = 1 if size < 256 else 2 if size < 65536 else 4
        usable = (size << 1) // 3
        for entry in (16, 24):
            if 80 + index * size + usable * entry == total:
                return usable - used - removed if usable >= used + removed else None
        size <<= 1
    return None


def _rehash_safe(key: Any) -> bool:
    """A key that can be inserted into a new dict with built-in operations only: an exact scalar, or a subclass of
    str, int or float none of whose own classes defines __hash__, __eq__ or __ne__."""
    t = type(key)
    if t is str or t is int or t is float or t is bool or t is _NONE_TYPE:
        return True
    return _own_names(t, ("__hash__", "__eq__", "__ne__")) is False


def _reserved_text(key: Any) -> bool:
    """Whether a key names a reserved receipt field as the framework's typed serializer writes it (_key_written)."""
    if type(key) is str:
        return key == META_RECEIPT or key == META_STATUS
    return _names_reserved(_key_written(key))


def _envelope_meta(result: Dict[Any, Any]) -> Any:
    """The envelope's meta, found by its exact text key in one pass over the envelope (no lookup), else None."""
    for key, value in dict.items(result):
        if type(key) is str and key == "meta":
            return value
    return None


def _prepare_meta(result: Any, names: Tuple[str, ...] = _RESERVED_META) -> Tuple[str, Optional[Dict[Any, Any]]]:
    """This response's meta made ready, in place, for the producer's own receipt fields. Only an opted-in
    response reaches here; a response without the opt-in is never touched, and unrelated metadata is always kept.

    The route's projection has already left every upstream receipt field out (withhold_reserved) and noted the
    meta it built (note_fresh_meta). A meta that still carries a reserved name (one not built by that
    projection) is rebuilt without it only when every other key can be re-inserted with built-in operations and
    the copy fits MAX_META_GROWTH_BYTES; otherwise it is left exactly as it is, with neither status nor receipt.
    Then ("ready", meta) when the receipt fields can be inserted with built-in comparisons only and within the
    growth allowance (_can_insert); an absent or None meta is replaced by a new empty one. Otherwise ("stripped"
    or "unchanged", None): no status or receipt (ZQ-26 B)."""
    if type(result) is not dict:
        return "unchanged", None
    meta = _envelope_meta(result)
    if meta is None:
        if not _can_insert(result, ("meta",)):
            return "unchanged", None
        meta = {}
        dict.__setitem__(result, "meta", meta)
        return "ready", meta
    tm = type(meta)
    if tm is not dict and not _subtype(tm, dict):
        return "unchanged", None
    history = _fresh(meta)
    removed = False
    if any(_reserved_text(key) for key in dict.__iter__(meta)):
        if not all(_rehash_safe(key) for key in dict.__iter__(meta) if not _reserved_text(key)) \
                or 2 * _growth_bytes(dict.__len__(meta), False) > MAX_META_GROWTH_BYTES \
                or not _can_insert(result, ("meta",)):
            return "unchanged", None
        meta = {k: v for k, v in dict.items(meta) if not _reserved_text(k)}
        dict.__setitem__(result, "meta", meta)      # replaces the existing value: no growth
        history, removed = 0, True
    if _can_insert(meta, names, history):
        return "ready", meta
    return ("stripped" if removed else "unchanged"), None


def with_status(result: Any, status: str) -> Any:
    """The response with its receipt fields replaced by meta.producer_receipt_status only (an opted-in request
    without a receipt: an upstream producer_receipt is removed); see _prepare_meta for what is never edited."""
    _count("status:" + str(status).split(":", 1)[0])
    try:
        state, meta = _prepare_meta(result, (META_STATUS,))      # only the status is attached here
        if meta is None:
            _count("status:meta_" + state)
            return result
        dict.__setitem__(meta, META_STATUS, status)
    except Exception as exc:  # pragma: no cover - built-in dict operations only, but never fatal to the rows
        _count("status_failed:" + _fail_class(exc))
    return result


class ReceiptOversize(Exception):
    """The receipt would exceed amendment 1, M3, before it is complete (building stops at once)."""


class SecretInReceipt(Exception):
    """A configured credential value was found in the receipt or its evidence (the message never carries it)."""


def _secret_values() -> Tuple[bytes, ...]:
    values = set()
    try:
        from core.secret_redaction import configured_secret_values
        values.update(v for v in configured_secret_values() if isinstance(v, str))
    except Exception:
        pass
    raw_key = os.getenv(KEY_ENV)
    if raw_key:
        values.add(raw_key)
    out = set()
    for value in values:
        value = value.strip()
        if len(value) >= 8:
            out.add(value.encode("utf-8"))
            out.add(json.dumps(value, ensure_ascii=True)[1:-1].encode("ascii"))
    return tuple(out)


def _guard_secrets(*blobs: bytes) -> None:
    secret_values = _secret_values()
    for blob in blobs:
        for value in secret_values:
            if value in blob:
                raise SecretInReceipt("credential")


def finish(result: Any, session: Session) -> Any:
    """Build and attach the signed receipt. On any failure: the status only. Never raises."""
    collector = session.collector
    if collector is not None:
        with collector._lock:
            collector.closed = True
    if not session.ready:
        return with_status(result, session.status)
    # The receipt describes the envelope as delivered without receipt fields (strip_receipt): upstream ones are
    # removed in place before its output digest is taken, and the producer's own are attached in place after.
    try:
        state, meta = _prepare_meta(result)
    except Exception as exc:  # pragma: no cover - only built-in dict operations on plain keys run there
        state, meta = "unchanged", None
        _count("status_failed:" + _fail_class(exc))
    if state != "ready" or meta is None:
        _count("status:meta_" + state)
        if collector is not None:
            collector.clear()
        return result
    session.finish_started_ns = _mono_ns()
    try:
        receipt = build_receipt(result, session)
        if session.added_response_bytes > MAX_RECEIPT_BYTES:
            _count("status:" + STATUS_OVERSIZE)
            dict.__setitem__(meta, META_STATUS, STATUS_OVERSIZE)
            return result
        _count("status:ok")
        dict.__setitem__(meta, META_RECEIPT, receipt)
        dict.__setitem__(meta, META_STATUS, STATUS_OK)
        return result
    except ReceiptOversize:
        _count("status:" + STATUS_OVERSIZE)
        dict.__setitem__(meta, META_STATUS, STATUS_OVERSIZE)
        return result
    except Exception as exc:
        cls = _fail_class(exc)
        try:
            logger.warning("[producer_receipt v%s] receipt not built: %s", __version__, cls)
        except Exception:  # pragma: no cover
            pass
        _count("status:failed")
        dict.__setitem__(meta, META_STATUS, "failed:" + cls)
        return result


# --------------------------------------------------------------------------
# Building the receipt
# --------------------------------------------------------------------------
_SETTLEMENT_MARK = "scoring_settlement:"
MAX_SETTLEMENT_ALLOCATION = 2 * 1024 * 1024    # estimated decoded size of every settlement diagnostic of a receipt


def _settlement_start(text: str) -> int:
    """Where the engine's settlement diagnostic begins in a scoring_errors text: the marker at the start of the
    text or right after the engine's own "; " separator (the engine appends each error that way). The marker
    inside other text (a provider's error message quoting it) is not a diagnostic. -1 when there is none."""
    # Only at the very start: the scorer's own errors begin with their own names, and any later "; " may be one
    # a provider's error text brought in. A diagnostic the engine appended after earlier errors is therefore not
    # projected (its text stays in the published scoring_errors): an optional projection is never decided by
    # text a provider could have written.
    return len(_SETTLEMENT_MARK) if str.startswith(text, _SETTLEMENT_MARK) else -1


def _settlement_strict(start: int) -> bool:
    """A diagnostic at the very start of scoring_errors is the engine's own (the scorer's errors begin with
    their own names): one the receipt cannot decode or carry refuses the receipt. After a "; " separator the
    marker may sit inside a provider's error text that the scorer joined in: such a diagnostic that cannot be
    decoded within the bounds is a parse error, never the loss of a valid receipt."""
    return start == len(_SETTLEMENT_MARK)


_MAX_DIAGNOSTIC_DEPTH = 16


def _response_safe(obj: Any) -> bool:
    """Whether a decoded diagnostic can always travel in the HTTP response: nesting at most
    _MAX_DIAGNOSTIC_DEPTH, every text encodable as UTF-8 (a decoded JSON escape can produce a lone surrogate),
    only JSON's own value types. Iterative; bounded by the decoded slice."""
    stack = [(obj, 0)]
    while stack:
        v, depth = stack.pop()
        tv = type(v)
        if tv is str:
            try:
                str.encode(v, "utf-8")
            except UnicodeEncodeError:
                return False
        elif tv is dict or tv is list:
            if depth >= _MAX_DIAGNOSTIC_DEPTH:
                return False
            if tv is dict:
                for k, item in v.items():
                    stack.append((k, depth + 1))
                    stack.append((item, depth + 1))
            else:
                stack.extend((item, depth + 1) for item in v)
        elif not (v is None or tv is bool or tv is int or tv is float):
            return False
    return True


def _parse_settlement(scoring_errors: Any, budget: Optional[List[int]] = None,
                      allocation: Optional[List[int]] = None) -> Optional[Dict[str, Any]]:
    """The engine's settlement diagnostic in a scoring_errors text, parsed. Decoded only from a bounded slice
    (MAX_SETTLEMENT_DIAGNOSTIC characters), and only after its estimated decoded size has been charged to the
    receipt's shared `allocation` (M1, across every row): containers are never materialized past either bound.
    Only a complete JSON object counts. A diagnostic that cannot be decoded within the slice, or whose decoded
    form would pass the shared allocation, refuses the receipt as oversize; a short malformed one is a parse
    error."""
    if type(scoring_errors) is not str:     # actual type only: a subclass's __class__ is never read
        return None
    start = _settlement_start(scoring_errors)
    if start < 0:
        return None
    piece = str.lstrip(str.__getitem__(scoring_errors, slice(start, start + MAX_SETTLEMENT_DIAGNOSTIC)))
    longer = str.__len__(scoring_errors) - start > MAX_SETTLEMENT_DIAGNOSTIC
    # the decoded form's estimated size, before decoding: every container and member slot, and the text itself
    cost = (96 * (str.count(piece, "{") + str.count(piece, "["))
            + 40 * (str.count(piece, ",") + str.count(piece, ":")) + 2 * str.__len__(piece))
    strict = _settlement_strict(start)
    if allocation is not None:
        if cost > allocation[0]:
            if strict:
                raise ReceiptOversize("settlement")
            return {"parse_error": True}         # never decoded: the shared allocation stays as it was
        allocation[0] -= cost
    try:
        obj, _end = json.JSONDecoder().raw_decode(piece)
    except Exception:
        if longer and strict:
            raise ReceiptOversize("settlement")
        return {"parse_error": True}
    if type(obj) is not dict:
        return {"parse_error": True}        # only a complete object: a cut number or text is never recorded
    if not _response_safe(obj):
        return {"parse_error": True}        # a lone surrogate or deep nesting the response serializer cannot carry
    try:
        return {"parsed": _plain_json(obj, budget)}
    except ReceiptOversize:
        raise
    except Exception:
        return {"parse_error": True}


def _plain_json(obj: Any, budget: Optional[List[int]] = None) -> Any:
    """`obj` when JSON can carry it exactly, else its text (cut). With `budget` (the receipt's remaining M3
    room, in canonical bytes) the value is checked in parts against it and charged to it: a value that would
    not fit stops the receipt at once (ReceiptOversize), so an oversize receipt is refused without its fields
    ever being serialized whole (M1)."""
    try:
        if budget is None:
            canonical_bytes(obj)
            return obj
        n = 0
        for part in _canonical_iter(obj):
            n += len(part)
            if n > budget[0]:
                raise ReceiptOversize("field")
        budget[0] -= n
        return obj
    except ReceiptOversize:
        raise
    except _CanonicalLimit:
        if budget is not None:
            raise ReceiptOversize("field")      # a value no receipt can carry within M1
        return _bounded_str(obj)
    except Exception:
        return _bounded_str(obj)


def _bounded_str(obj: Any) -> str:
    """str(obj) cut to MAX_TEXT, built whole only when its size is bounded (M1); otherwise a bounded repr."""
    try:
        if _fits(obj, 64 * 1024):
            return str(obj)[:MAX_TEXT]
        r = reprlib.Repr()
        r.maxlevel, r.maxstring, r.maxother, r.maxlong = 4, MAX_TEXT, 200, 200
        r.maxdict = r.maxlist = r.maxtuple = r.maxset = r.maxfrozenset = 20
        return r.repr(obj)[:MAX_TEXT]
    except Exception:
        return "<" + _type_name(type(obj))[:60] + ">"


_NON_SPACE = re.compile(r"\S")       # str.strip's whitespace (the same Unicode table), searched in place


def _warning_parts(value: Any) -> List[str]:
    """The first MAX_WARNING_PARTS non-blank ';' parts of a warnings text, each stripped and cut to 200
    characters: the same list as splitting and stripping the whole text, found incrementally (M1: no part
    longer than 200 characters and no list of every part is ever built, and the scan stops at the limit)."""
    if type(value) is not str:              # actual type only: a subclass's __class__ is never read
        return []
    parts: List[str] = []
    n = str.__len__(value)
    pos = 0
    while len(parts) < MAX_WARNING_PARTS:
        end = str.find(value, ";", pos)
        if end < 0:
            end = n
        first = _NON_SPACE.search(value, pos, end)
        if first is not None:
            start = first.start()
            if end - start <= 200:
                parts.append(str.rstrip(str.__getitem__(value, slice(start, end))))
            elif _NON_SPACE.search(value, start + 200, end) is not None:
                parts.append(str.__getitem__(value, slice(start, start + 200)))
            else:
                parts.append(str.rstrip(str.__getitem__(value, slice(start, start + 200))))
        if end >= n:
            break
        pos = end + 1
    return parts


def _e3(row: Mapping[str, Any], budget: Optional[List[int]] = None,
        allocation: Optional[List[int]] = None) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for key in E3_FIELDS:
        if key in row:
            out[key] = _plain_json(row.get(key), budget)
    if "scoring_errors" in row:
        out["scoring_errors"] = _plain_json(row.get("scoring_errors"), budget)
        settlement = _parse_settlement(row.get("scoring_errors"), budget, allocation)
        if settlement is not None:
            out["scoring_settlement"] = settlement
    if "warnings" in row:
        out["warning_parts"] = _warning_parts(row.get("warnings"))
    return out


def _envelope_list(value: Any) -> List[Any]:
    """An envelope list read without application code: a list or tuple as it is, anything else empty."""
    tv = type(value)
    return value if tv is list else list(value) if tv is tuple else []


def _same_list(a: List[Any], b: List[Any], memo: Optional[Dict[int, bool]]) -> bool:
    """Whether two envelope lists hold the same content: the same objects in order, else equal canonical digests
    (streamed); never by == (which would compare application-defined keys and values). A list that cannot be
    digested is not the same."""
    if a is b:
        return True
    if len(a) != len(b):
        return False
    if all(x is y for x, y in zip(a, b)):
        return True
    try:
        return digest(a, memo) == digest(b, memo)
    except Exception:
        return False


def _project_row(row: Any, keys: List[str], wanted: set) -> Optional[List[Any]]:
    """A row object's values in key order, read without application code: the row must be an exact dict, and only
    its exact-text keys are matched (a key of any other type is never hashed or compared, and leaves its column
    unmatched). One pass over the row; nothing is copied but the values' references."""
    if type(row) is not dict:
        return None
    found: Dict[str, Any] = {}
    for key, value in dict.items(row):
        if type(key) is str and key in wanted and key not in found:
            found[key] = value
    return [found.get(k) for k in keys]


def _legacy_inconsistencies(result: Mapping[str, Any], memo: Optional[Dict[int, bool]] = None) -> List[str]:
    """Where a legacy envelope disagrees with itself: row objects against rows_matrix, and the alias lists. Every
    comparison is by identity or by canonical digest, on actual types: no application code runs (C)."""
    reasons: List[str] = []
    keys = _envelope_list(result.get("keys"))
    keys_exact = all(type(k) is str for k in keys)
    if not keys_exact:
        reasons.append("keys")      # a key that is not exact text is never looked up (no application hash or ==)
        keys = []
    matrix = _envelope_list(result.get("rows_matrix"))
    rows = _envelope_list(result.get("row_objects"))
    if len(matrix) != len(rows):
        reasons.append("matrix_rows:%d!=%d" % (len(matrix), len(rows)))
    # The aliases are copies of the same lists (the envelope digest binds their exact bytes).
    for alias in ("rows", "matrix"):
        if not _same_list(_envelope_list(result.get(alias)), matrix, memo):
            reasons.append("alias:" + alias)
    for alias in ("items", "records", "data", "quotes"):
        if not _same_list(_envelope_list(result.get(alias)), rows, memo):
            reasons.append("alias:" + alias)
    wanted = set(keys)          # exact text only
    for i, r in enumerate(rows):
        projected = _project_row(r, keys, wanted) if keys_exact else None
        matrix_row = matrix[i] if i < len(matrix) else None
        try:
            matrix_digest = digest(matrix_row, memo) if matrix_row is not None else sha256_hex(b"null")
            same = projected is not None and digest(projected) == matrix_digest
        except Exception:
            same = False
        if not same:
            reasons.append("row:%d" % i)
    return reasons


def _output_section(result: Mapping[str, Any]) -> Tuple[Dict[str, Any], List[Mapping[str, Any]], List[str],
                                                         List[str]]:
    """Digests of what the route delivers, the published row objects, the keys, and each row's cell digest
    (M1: digests streamed, no row's or envelope's canonical bytes kept)."""
    compact = result.get("response_shape") == "market-objects.v1"
    reasons: List[str] = []
    memo: Dict[int, bool] = {}     # one envelope, unchanged while its digests are taken
    if compact:
        contract = result.get("contract") if isinstance(result.get("contract"), Mapping) else {}
        keys = [str(k) for k in (contract.get("keys") or [])]
        headers = list(contract.get("headers") or [])
        rows = [r for r in (result.get("rows") or [])]
        cells = []
        for i, r in enumerate(rows):
            if not isinstance(r, Mapping) or list(r.keys()) != keys:
                reasons.append("row_keys:%d" % i)
            cells.append(digest([r.get(k) if isinstance(r, Mapping) else None for k in keys]))   # a temporary
        section = {
            "shape": "market-objects.v1",
            "headers_sha256": digest(headers, memo),
            "keys_sha256": digest(keys, memo),
            "rows_sha256": digest(rows, memo),
            "row_count": len(rows),
        }
    else:
        keys = [str(k) for k in (result.get("keys") or [])]
        headers = list(result.get("headers") or [])
        matrix = list(result.get("rows_matrix") or [])
        rows = list(result.get("row_objects") or [])
        reasons.extend(_legacy_inconsistencies(result, memo))
        cells = [digest(matrix[i], memo) if i < len(matrix) and matrix[i] is not None else sha256_hex(b"null")
                 for i in range(len(rows))]
        section = {
            "shape": "legacy",
            "headers_sha256": digest(headers, memo),
            "keys_sha256": digest(keys, memo),
            "rows_matrix_sha256": digest(matrix, memo),
            "row_objects_sha256": digest(rows, memo),
            "row_count": len(rows),
        }
    section["envelope_sha256"] = digest(result, memo)
    section["consistent"] = not reasons
    section["inconsistencies"] = reasons[:50]
    return section, [r if isinstance(r, Mapping) else {} for r in rows], keys, cells


def _selection(result: Mapping[str, Any], budget: Optional[List[int]] = None) -> Dict[str, Any]:
    """The response's selection fields, each checked in parts against the receipt budget (M1, M3)."""
    meta = result.get("meta") if isinstance(result.get("meta"), Mapping) else {}
    if budget is None:
        budget = [MAX_RECEIPT_BYTES]
    return {
        "status": _plain_json(result.get("status"), budget),
        "count": _plain_json(result.get("count"), budget),
        "page": _plain_json(result.get("page"), budget),
        "route_version": _plain_json(result.get("version"), budget),
        "request_id": _plain_json(result.get("request_id"), budget),
        "dispatch": _plain_json(meta.get("dispatch"), budget),
        "best_source": _plain_json(meta.get("best_source"), budget),
        "preferred_order": _plain_json(meta.get("preferred_order"), budget),
        "best_status": _plain_json(meta.get("best_status"), budget),
        "best_has_rows": _plain_json(meta.get("best_has_rows"), budget),
    }


def _evidence_identity(kind: str, ev: Mapping[str, Any], serve: Optional[Mapping[str, Any]] = None,
                       contributing: Optional[str] = None) -> str:
    """Two serves name the same evidence only when they record the same scorer input and output AND the same
    provenance: configuration at scoring time, executing callable, a complete proof, and the same settlement
    outcome and conflicts. A fresh scoring and the stamp written from it compare equal; anything else differs,
    so evidence never collapses in a read-order-dependent way. The publication obligations (a choice required,
    a settlement iterate) are part of the identity too: a serve that owes a publication choice never merges
    with one that does not."""
    if kind == "stamp":
        st = ev.get("stamp") if isinstance(ev.get("stamp"), Mapping) else {}
        return digest([st.get("input_sha256"), st.get("output_replay_sha256"), st.get("config_sha256"),
                       st.get("scorer_callable_ok"), True, st.get("settle_choice"), st.get("settle_pass"),
                       st.get("decision_config_sha256"), st.get("contributing_sha256"), st.get("settle_params"),
                       sorted(str(c) for c in (st.get("conflicts") or [])),
                       bool(st.get("choice_required")), bool(st.get("settlement_active"))])
    if not (ev.get("input_sha256") and ev.get("output_replay_sha256")):
        return "seq:%s" % ev.get("seq")
    serve = serve or {}
    choice = serve.get("settle_choice")
    conflicts = ["settlement_unresolved"] if choice == CHOICE_UNRESOLVED else []
    return digest([ev.get("input_sha256"), ev.get("output_replay_sha256"), ev.get("config_sha256"),
                   ev.get("scorer_callable_ok"), bool(ev.get("proof_complete")), choice, serve.get("settle_pass"),
                   serve.get("decision_config_sha256"), contributing, serve.get("settle_params"), conflicts,
                   bool(ev.get("choice_required")), bool(ev.get("settlement_active"))])


def _serve_origin(item: Tuple[str, str, Mapping[str, Any], Mapping[str, Any]]) -> Tuple[Any, ...]:
    """Where a serve's row came from: the cache entry generation it was written to or read from (a fresh
    scoring and a later hit of the generation it wrote are one origin), else the scoring itself."""
    _kind, _ident, ev, serve = item
    if serve.get("generation") is not None:
        return ("generation", serve.get("cache_key_sha256"), int(serve.get("generation")))
    return ("event", int((ev if _kind == "score" else serve).get("seq") or 0))


_MAX_NAME_TEXT = 64


def _short_name(value: Any, strip: bool = True) -> Optional[str]:
    """A provider or dispatch name for comparison with the fixed fallback names, as exact text: text (a subclass
    read through str's own operations only) found in place, stripped when asked, at most _MAX_NAME_TEXT
    characters (a longer one names no fallback: ""), never copied whole (M1); "" when absent. Any other value is
    not text: None (_names_fallback decides what other values name)."""
    tv = type(value)
    if value is None:
        return ""
    if tv is not str and not _subtype(tv, str):
        return None
    n = str.__len__(value)
    if not strip:
        return str.__getitem__(value, slice(0, n)) if n <= _MAX_NAME_TEXT else ""
    first = _NON_SPACE.search(value)
    if first is None:
        return ""
    start = first.start()
    piece = str.__getitem__(value, slice(start, start + _MAX_NAME_TEXT + 1))     # exact text (base slicing)
    core = str.rstrip(piece)
    if str.__len__(core) > _MAX_NAME_TEXT or _NON_SPACE.search(value, start + str.__len__(core)) is not None:
        return ""
    return core


_SCAN_END = object()


def _numpy_numeric(tv: Any) -> bool:
    """NumPy's own numeric or boolean scalar type (by identity): a number, never a name."""
    np = sys.modules.get("numpy")
    return np is not None and _numpy_scalar_type(tv) \
        and (_subtype(tv, np.number) or tv is getattr(np, "bool_", None))


def _mapping_parts(value: Dict[Any, Any]) -> Iterator[Any]:
    for key, item in dict.items(value):
        yield key
        yield item


def _names_fallback(value: Any, names: frozenset, strip: bool, lower: bool, max_items: int = MAX_RECORD_RAW_BYTES,
                    max_depth: int = MAX_ENCODE_DEPTH) -> Optional[bool]:
    """Whether a provider or dispatch value names one of the fixed fallback `names`: True or False, or None when
    it cannot be read without application code or within the evidence limits (classification then refuses the
    row).

    Text (a subclass read through str's own operations only, _short_name) is its exact text, stripped and
    lowered when asked. A built-in scalar (None, bool, int, float, NumPy's own numeric scalars) names none and is
    never converted. Structured information in exact built-in containers (dict, list, tuple) names a fallback
    when any text in it, key or value, does. It is read in one pass, without recursion, within the limits of
    where the value comes from: a provider is part of the published row, the scorer's input record, so the
    defaults are the scorer capture's own (at most MAX_ENCODE_DEPTH nested containers and MAX_RECORD_RAW_BYTES
    keys and values, each costing at least one byte of a kept record); a dispatch is selection metadata, read
    within the selection's limits (_DISPATCH_LIMITS). A value past its limits could not be carried by the record
    or the receipt it belongs to. Anything else (an application object, bytes, a set, a Decimal) is
    unsupported."""
    budget = max_items
    stack: List[Iterator[Any]] = [iter((value,))]
    try:
        while stack:
            element = next(stack[-1], _SCAN_END)
            if element is _SCAN_END:
                stack.pop()
                continue
            budget -= 1
            if budget < 0:
                return None
            tv = type(element)
            if element is None or tv is bool or tv is int or tv is float or _numpy_numeric(tv):
                continue
            if tv is str or _subtype(tv, str):
                name = _short_name(element, strip)
                if name is None:
                    return None
                if (str.lower(name) if lower else name) in names:
                    return True
                continue
            if tv is not dict and tv is not list and tv is not tuple:
                return None
            if len(stack) > max_depth:
                return None
            stack.append(_mapping_parts(element) if tv is dict else iter(element))
    except Exception:       # a container changed while read: refused, never guessed
        return None
    return False


def _dispatch_limits() -> Tuple[int, int]:
    """(keys and values, nesting) a dispatch carried exactly in the selection can have: it fits the receipt's
    M3 room (each item costs at least one canonical byte) and the serializer's own nesting (the interpreter's
    recursion limit, which the canonical JSON encoder enforces)."""
    return MAX_RECEIPT_BYTES, max(1, sys.getrecursionlimit())


_UNREADABLE_NAME = object()     # a selection value the selection could not carry exactly: never a name


def _exact_name(value: Any) -> Optional[str]:
    """A selection name (dispatch, best source) as exact text for comparison: text or a text subclass read through
    str's own operations (at most _MAX_NAME_TEXT characters), None when absent; anything else, or a longer text,
    is a name no candidate has, so it is never compared through application code."""
    tv = type(value)
    if value is None:
        return None
    if tv is str or _subtype(tv, str):
        n = str.__len__(value)
        if n <= _MAX_NAME_TEXT:
            return str.__getitem__(value, slice(0, n))
    return _UNSUPPORTED_NAME


_UNSUPPORTED_NAME = "\x00unsupported"


def _classify(row: Mapping[str, Any], dispatch: Any, events: Sequence[Mapping[str, Any]], scorer_sha: Any,
              config_sha: Any, effective: Optional[Mapping[str, Any]] = None,
              lineage: Optional[frozenset] = None) -> Tuple[str, List[str], List[int], Optional[int]]:
    """(classification, conflicts, event seqs, seq of the evidence it resolved to) for one published row.

    The winning score resolves uniquely (identity-test amendment A5), bound to what was actually served: each
    time the engine served this symbol to the selected candidate (its own fresh fetch, a cache hit, or a
    single-flight join) is one serve, and a serve's evidence is the scoring the served object carries by
    lineage (fresh) or the stamp of the cache generation actually returned (hit, join). Every serve must
    name the same evidence; a serve without evidence, or two different items, leaves the row unresolved. The
    published row must then equal that evidence in its scored fields and its price. Values alone never select
    evidence. With the publication's `lineage`, the evidence reported is the serve the published row came
    from (two cache generations with equal evidence are told apart by which one was returned); a lineage that
    names serves of different generations or scorings is ambiguous."""
    seqs = [int(e.get("seq") or 0) for e in events]
    conflicts: List[str] = []
    provider_fallback = _names_fallback(row.get("data_provider"), FALLBACK_PROVIDERS, strip=True, lower=True)
    items, depth = _dispatch_limits()
    dispatch_fallback = _names_fallback(dispatch, FALLBACK_DISPATCHES, strip=False, lower=False, max_items=items,
                                        max_depth=depth)
    if provider_fallback is not False or dispatch_fallback is not False:
        # an explicit fallback label, or a value that cannot be read safely (refused, never compared)
        return "fallback_row", conflicts, seqs, None
    if not _row_symbol(row):
        return "no_event", conflicts, seqs, None
    overall = row.get("overall_score")
    to = type(overall)
    if overall is None or ((to is str or _subtype(to, str)) and _NON_SPACE.search(overall) is None):
        return "unscored", conflicts, seqs, None        # blank text found in place: never stripped or copied
    published = scored_fields(row)
    identity = identity_fields(row)
    by_seq = {int(e.get("seq") or 0): e for e in events}
    serves = [e for e in events if e.get("kind") in ("fresh", "cache_hit", "join")]
    if not serves:
        return "unresolved", ["no_serve"], seqs, None
    items: List[Optional[Tuple[str, str, Mapping[str, Any], Mapping[str, Any]]]] = []
    for e in serves:
        if e.get("kind") == "fresh":
            ev = by_seq.get(int(e.get("evidence_seq") or 0)) if e.get("evidence_seq") is not None else None
            if ev is None:
                items.append(None)
                continue
            # every contributing trajectory is part of the evidence's identity, before duplicates collapse
            contrib = _contributing_events(events, ev, e)
            cdigest = contributing_digest([(c.get("config_sha256"), c.get("proof_complete") is True,
                                            c.get("input_sha256") or c.get("input_unrecorded_sha256"),
                                            c.get("output_replay_sha256")) for c in contrib]) \
                if contrib is not None else None
            items.append(("score", _evidence_identity("score", ev, e, cdigest), ev, e))
        else:
            st = e.get("stamp")
            items.append(("stamp", _evidence_identity("stamp", e), e, e) if isinstance(st, Mapping) else None)
    if all(item is None for item in items):
        if any(e.get("kind") in ("cache_hit", "join") for e in serves):
            return "cached_unstamped", conflicts, seqs, None
        return "unresolved", ["no_evidence"], seqs, None
    if any(item is None for item in items) or len({item[1] for item in items if item is not None}) > 1:
        return "unresolved", ["ambiguous_serves"], seqs, None
    present = [item for item in items if item is not None]
    if lineage:
        named = [item for item in present if int(item[3].get("seq") or 0) in lineage]
        if named:
            origins = {_serve_origin(item) for item in named}
            if len(origins) > 1:
                return "unresolved", ["ambiguous_serves"], seqs, None
            present = named
    kind, _ident, ev, serve = present[0]
    if kind == "score":
        if not (_same_scored(published, ev.get("written")) and _same_identity(identity, ev.get("identity"))):
            return "unresolved", ["published_differs_from_evidence"], seqs, None
        choice = serve.get("settle_choice")
        if choice == CHOICE_HOLDBACK:
            return "unresolved", ["settlement_withheld"], seqs, None
        if choice == CHOICE_UNRESOLVED:
            conflicts.append("settlement_unresolved")
        if choice is None and (ev.get("choice_required") or ev.get("settlement_active")):
            conflicts.append("publication_choice_missing")
        if ev.get("path") == "local_fallback":
            return "substitute_scorer", conflicts, seqs, int(ev.get("seq") or 0)
        if ev.get("output_sha256") is None:
            conflicts.append("no_output_digest")
        if ev.get("input_sha256") is None:
            conflicts.append("no_input_record")
        if ev.get("scorer_callable_ok") is not True:
            conflicts.append("scorer_callable_not_baseline")
        weights = ev.get("weights") if isinstance(ev.get("weights"), Mapping) else {}
        if weights.get("reproduces_raw") is False or str(weights.get("status") or "").startswith("error"):
            conflicts.append("weights_contradict_raw")
        if ev.get("config_sha256") != config_sha:
            conflicts.append("configuration_at_scoring_differs")
        if serve.get("decision_config_sha256") is not None and serve.get("decision_config_sha256") != config_sha:
            conflicts.append("configuration_at_decision_differs")
        if _settle_params_expected(serve.get("settle_params"), effective) is False:
            conflicts.append("settlement_parameters_differ")
        contributing = _contributing_events(events, ev, serve)
        if contributing is None:
            conflicts.append("contributing_pass_unverified")
        else:
            if any(c.get("config_sha256") != config_sha for c in contributing):
                conflicts.append("contributing_pass_configuration_differs")
            if any(c.get("proof_complete") is not True for c in contributing):
                conflicts.append("contributing_pass_proof_incomplete")
        if ev.get("proof_complete") is False:
            conflicts.append("proof_incomplete")
        return "scored_here", conflicts, seqs, int(ev.get("seq") or 0)
    st = ev.get("stamp") if isinstance(ev.get("stamp"), Mapping) else {}
    if not (_same_scored(published, st.get("scored")) and _same_identity(identity, st.get("identity"))):
        return "unresolved", ["published_differs_from_evidence"], seqs, None
    if st.get("settle_choice") == CHOICE_HOLDBACK:
        return "unresolved", ["settlement_withheld"], seqs, None
    if st.get("settle_choice") is None and (st.get("choice_required") or st.get("settlement_active")):
        conflicts.append("publication_choice_missing")
    if st.get("scorer_sha256") != scorer_sha:
        conflicts.append("stamp_scorer_differs")
    if st.get("config_sha256") != config_sha:
        conflicts.append("stamp_configuration_differs")
    if st.get("decision_config_sha256") is not None and st.get("decision_config_sha256") != config_sha:
        conflicts.append("configuration_at_decision_differs")
    if _settle_params_expected(st.get("settle_params"), effective) is False:
        conflicts.append("settlement_parameters_differ")
    if str(st.get("symbol") or "") != _row_symbol(row):
        conflicts.append("stamp_symbol_differs")
    if st.get("scorer_callable_ok") is not True:
        conflicts.append("scorer_callable_not_baseline")
    for c in st.get("conflicts") or []:
        conflicts.append(str(c))
    return "cached_stamped", conflicts, seqs, int(ev.get("seq") or 0)


_SETTLE_PARAM_KEYS = ("mode", "in_scope", "scope_page", "max_passes", "passes_run", "status", "unresolved")


def _settle_params(params: Any) -> Optional[Dict[str, Any]]:
    """The settlement parameters a publication consumed, as plain values (None when none were given)."""
    if not isinstance(params, Mapping):
        return None
    return {k: _plain_json(params.get(k)) for k in _SETTLE_PARAM_KEYS if k in params}


def _settle_params_expected(params: Optional[Mapping[str, Any]],
                            effective: Optional[Mapping[str, Any]] = None) -> Optional[bool]:
    """Whether consumed settlement parameters are what the receipt's configuration implies: the mode, the
    page-scope decision (enforce), the pass limit (a run) and the unresolved mode (non-converged). With
    `effective` (the readings of the receipt's own configuration manifest) every value comes from that one
    read, so the comparison and the configuration digest can never disagree. None when nothing was
    recorded."""
    if not isinstance(params, Mapping):
        return None
    engine = sys.modules.get("core.data_engine_v2")
    if engine is None:
        return False
    try:
        if isinstance(effective, Mapping):
            def reading(label: str) -> Any:
                found, value = _effective_value(effective, label)
                if not found:
                    raise LookupError(label)
                return value

            mode = reading("engine.settle_mode")
            max_passes = reading("engine.settle_max_passes")
            unresolved = reading("engine.settle_unresolved")
            pages = reading("engine.settle_pages")

            def in_scope(page: Any) -> bool:
                if pages is None:
                    return True
                return engine._canonicalize_sheet_name(engine._safe_str(page).strip()) in set(pages)
        else:
            mode, max_passes, unresolved = (engine._f7_settle_mode(), engine._f7_settle_max_passes(),
                                            engine._f7_unresolved_mode())
            in_scope = engine._f7_settle_page_in_scope
        if params.get("mode") != mode:
            return False
        if mode == "off":
            return True
        if mode == "enforce" and params.get("in_scope") != bool(in_scope(params.get("scope_page"))):
            return False
        if "max_passes" in params and params.get("max_passes") != max_passes:
            return False
        if params.get("status") == "non_converged" and params.get("unresolved") != unresolved:
            return False
        return True
    except Exception:
        return False


def _contributing_events(events: Sequence[Mapping[str, Any]], ev: Mapping[str, Any],
                         serve: Mapping[str, Any]) -> Optional[List[Mapping[str, Any]]]:
    """The scoring events the published values depend on (S7): the evidence itself; for a settled
    publication, pass 1 (the scoring the row entered settlement with) plus the published run's scorings up to
    the settled pass; for any other choice after a run, the whole published run (its stability decided what
    was published). The published run must hold exactly the scorings the settlement reports it ran. Shadow
    runs are diagnostic and never count. None when that trajectory is incomplete."""
    chosen = serve.get("settle_choice")
    if chosen is None:
        return [ev]
    seq = int(ev.get("seq") or 0)
    choice = None
    for e in events:
        if e.get("kind") == "settle_choice" and e.get("choice") == chosen and e.get("evidence_seq") == seq:
            choice = e
    if choice is None:
        return None
    params = serve.get("settle_params") if isinstance(serve.get("settle_params"), Mapping) \
        else choice.get("settle_params")
    ran = params.get("passes_run") if isinstance(params, Mapping) else None
    run_id = choice.get("run")

    def published_run(after: Optional[int] = None) -> List[Mapping[str, Any]]:
        if run_id is None:
            return []
        return [e for e in events if e.get("kind") == "score" and e.get("run") == run_id
                and e.get("run_role") == "published" and (after is None or int(e.get("seq") or 0) > after)]

    if chosen != CHOICE_SETTLED:
        if ev.get("settlement_active"):
            return None     # a settlement iterate is never a pass 1, whatever choice follows it (S7)
        run = published_run(after=seq)
        if ran is not None and len(run) != int(ran):
            return None
        return [ev] + run
    if run_id is None:
        return None
    run_all = published_run()
    if ran is not None and len(run_all) != int(ran):
        return None
    k = serve.get("settle_pass")
    if k is None:
        k = choice.get("run_pass")
    if k is None:
        return None
    run = [e for e in run_all if int(e.get("run_pass") or 0) <= int(k)]
    if len(run) != max(0, int(k) - 1):
        return None
    first = min((int(e.get("seq") or 0) for e in run), default=int(choice.get("seq") or 0))
    # pass 1 is the scoring the very object entering settlement carried (recorded when the run started),
    # never whichever scoring of the symbol happened last
    entry = None
    run_symbol = choice.get("symbol")
    for e in events:
        if e.get("kind") == "settle_run" and e.get("run") == run_id:
            entry = e.get("entry_seq")
            run_symbol = e.get("symbol", run_symbol)
    if entry is None:
        return None     # the object entered settlement without a scoring of its own: no pass 1
    pass1 = [e for e in events if e.get("kind") == "score" and not e.get("settlement_active")
             and e.get("path") in ("canonical", "canonical_failed", "local_fallback")
             and e.get("symbol") == run_symbol and int(e.get("seq") or 0) < first
             and int(e.get("seq") or 0) == int(entry)]
    if not pass1:
        return None
    return [pass1[-1]] + run


_INFLATE_CHUNK = 64 * 1024


def _evidence_block(collector: Collector, secret_values: Sequence[bytes] = ()) -> Dict[str, Any]:
    """The evidence map, streamed record by record into SHA-256 and zlib (amendment 1, M1: the uncompressed
    map is never held whole). Each record is checked for a configured credential before it is fed."""
    with collector._lock:
        inputs = dict(collector.inputs)
        outputs = dict(collector.outputs)
    h = hashlib.sha256()
    comp = zlib.compressobj(6)
    packed: List[bytes] = []
    size = 0
    packed_size = 0

    def feed(chunk: bytes) -> None:
        nonlocal size, packed_size
        h.update(chunk)
        size += len(chunk)
        out = comp.compress(chunk)
        if out:
            packed.append(out)
            packed_size += len(out)
            # M1/M3: once the compressed evidence alone (base64-encoded) cannot fit, stop accumulating it
            if (packed_size * 4) // 3 > MAX_RECEIPT_BYTES:
                raise ReceiptOversize("evidence")

    for label, store, lead in ((b"inputs", inputs, b'{"'), (b"outputs", outputs, b'},"')):
        feed(lead + label + b'":{')
        for i, k in enumerate(sorted(store)):
            feed((b"," if i else b"") + b'"' + k.encode("ascii") + b'":')
            # streamed: one record is never held decompressed whole (M1); the credential check spans the
            # boundary between chunks
            inflater = zlib.decompressobj()
            overlap = max((len(v) for v in secret_values), default=1) - 1
            tail = b""
            chunk = inflater.decompress(store[k], _INFLATE_CHUNK)
            while chunk:
                window = tail + chunk
                for value in secret_values:
                    if value in window:
                        raise SecretInReceipt("credential")
                tail = window[-overlap:] if overlap > 0 else b""
                feed(chunk)
                chunk = inflater.decompress(inflater.unconsumed_tail, _INFLATE_CHUNK) \
                    if inflater.unconsumed_tail else b""
            rest = inflater.flush()
            if rest:
                for value in secret_values:
                    if value in tail + rest:
                        raise SecretInReceipt("credential")
                feed(rest)
    feed(b"}}")
    packed.append(comp.flush())
    data = base64.b64encode(b"".join(packed)).decode("ascii")
    return {"encoding": "zlib+base64", "sha256": h.hexdigest(), "raw_bytes": size,
            "inputs": len(inputs), "outputs": len(outputs), "data": data}


def build_receipt(result: Any, session: Session) -> Dict[str, Any]:
    """The signed receipt for a finished envelope. Raises on failure (finish() catches)."""
    if not isinstance(result, Mapping):
        raise TypeError("envelope")
    collector = session.collector or Collector(session.started_ns)
    if collector.evidence_oversize:
        raise ReceiptOversize("evidence")       # M1: no receipt could carry this evidence; none was held
    output, rows, keys, cells = _output_section(result)
    # ruling (a): the legacy envelope was checked before the compact cut; a compact receipt requires it
    if session.pre_compaction is not None:
        output["pre_compaction"] = dict(session.pre_compaction)
    if output.get("shape") == "market-objects.v1" and not (session.pre_compaction or {}).get("consistent"):
        output["consistent"] = False
        output["inconsistencies"] = list(output.get("inconsistencies") or []) + ["pre_compaction"]
    selection = _selection(result)
    # the dispatch classification reads: the value itself when the selection carries it exactly, else a value
    # that names nothing readable (refused), never the text the selection fell back to
    selected_meta = result.get("meta") if isinstance(result.get("meta"), Mapping) else {}
    dispatch_read = selection.get("dispatch")
    if dispatch_read is not selected_meta.get("dispatch"):
        dispatch_read = _UNREADABLE_NAME
    scorer = scorer_identity()
    config = configuration_manifest()
    sources = source_manifest()
    with collector._lock:
        events = [dict(e) for e in collector.events]
        dropped_events = collector.dropped_events
        dropped_records = collector.dropped_records
        unreplayable = list(collector.unreplayable)
        errors = dict(collector.errors)
        kept = {"input_sha256": set(collector.inputs), "output_sha256": set(collector.outputs)}
    # a record that was not kept (over budget, or its compression failed) is named, never referenced: such an
    # event has no input or output record, so it is never verifiable (and its scoring was never stamped)
    for e in events:
        for field_name, keys in kept.items():
            ref = e.get(field_name)
            if ref is not None and ref not in keys:
                e[field_name] = None
                e[field_name.replace("_sha256", "_unrecorded_sha256")] = ref
    # only events of the path that produced the published rows can be evidence: the selected candidate, or
    # the instrument fallback; never a discarded candidate, nor an attempt whose result its caller discarded
    with collector._lock:
        discarded = set(collector.discarded)
        discarded_symbols = set(collector.discarded_symbols)
        attempt_symbols = {a: set(v) for a, v in collector.attempt_symbols.items()}
    # exact names only: a dispatch or source value is never compared through application equality
    admissible = "instrument" if _exact_name(selection.get("dispatch")) == "instrument_mode" \
        else _exact_name(selection.get("best_source"))
    by_symbol: Dict[str, List[Dict[str, Any]]] = {}
    for e in events:
        cand = e.get("candidate")
        if cand is not None and not (type(cand) is str and type(admissible) is str and cand == admissible):
            continue
        e_sym = str(e.get("symbol") or "")
        if any(a in discarded or (a, e_sym) in discarded_symbols
               or (a in attempt_symbols and e_sym not in attempt_symbols[a]) for a in (e.get("attempts") or [])):
            e["discarded"] = True
            continue
        by_symbol.setdefault(str(e.get("symbol") or ""), []).append(e)
    counts = {c: 0 for c in CLASSIFICATIONS}
    conflict_rows = 0
    row_entries: List[Dict[str, Any]] = []
    e3_budget = [MAX_RECEIPT_BYTES]     # the rows' E3 fields together never exceed what one receipt may carry (M3)
    settle_allocation = [MAX_SETTLEMENT_ALLOCATION]     # every row's decoded settlement diagnostic together (M1)
    with collector._lock:
        ambiguous_symbols = set(collector.ambiguous)
        unsupplied_symbols = set(collector.unsupplied)
        published_lineage = dict(collector.published_lineage)
    config_unreadable = configuration_unreadable(config)
    published_counts: Dict[str, int] = {}
    for row in rows:
        published_counts[_row_symbol(row)] = published_counts.get(_row_symbol(row), 0) + 1
    ambiguous_symbols.update(s for s, n in published_counts.items() if s and n > 1)
    for i, row in enumerate(rows):
        sym = _row_symbol(row)
        cls, conflicts, seqs, evidence_seq = _classify(row, dispatch_read, by_symbol.get(sym, []),
                                                       scorer.get("sha256"), config.get("sha256"),
                                                       config.get("effective"), published_lineage.get(sym))
        if config_unreadable and cls in ("scored_here", "cached_stamped"):
            cls, conflicts, evidence_seq = "unresolved", list(conflicts) + ["configuration_unreadable"], None
        if collector.instrumentation_failed and cls in ("scored_here", "cached_stamped"):
            # an instrumentation call failed during this request: no row may verify
            cls, conflicts, evidence_seq = "unresolved", list(conflicts) + ["instrumentation_error"], None
        if sym in ambiguous_symbols and cls in ("scored_here", "cached_stamped"):
            # several candidate rows named this symbol before a reduction kept one
            cls, conflicts, evidence_seq = "unresolved", list(conflicts) + ["ambiguous_publication"], None
        if cls in ("scored_here", "cached_stamped"):
            # publication lineage: the published row must be a held row whose lineage names only serves of
            # this symbol that are admissible here (selected candidate, attempt not discarded): a row that may
            # have come from a rejected or discarded read is uncertain; and no row received for the symbol
            # may have been unsupplied
            lineage = published_lineage.get(sym, frozenset())
            admissible_serves = {int(e.get("seq") or 0) for e in by_symbol.get(sym, [])
                                 if e.get("kind") in ("fresh", "cache_hit", "join")}
            if sym in unsupplied_symbols or not lineage or not lineage <= admissible_serves:
                cls, conflicts, evidence_seq = "unresolved", list(conflicts) + ["row_not_supplied"], None
        counts[cls] += 1
        if conflicts:
            conflict_rows += 1
        row_entries.append({"ordinal": i, "symbol": sym, "cells_sha256": cells[i] if i < len(cells)
                            else None, "e3": _e3(row, e3_budget, settle_allocation), "classification": cls, "conflicts": conflicts,
                            "events": seqs, "evidence_seq": evidence_seq})
    secret_values = _secret_values()
    evidence = _evidence_block(collector, secret_values)
    e1_end = worker_identity()
    continuity = all(session.e1.get(k) == e1_end.get(k) for k in ("pid", "worker_token", "worker_boot_utc")) \
        if session.e1 else False
    config_stable = (session.e2_start or {}).get("configuration_sha256") == config.get("sha256")
    scorer_stable = ((session.e2_start or {}).get("scorer") or {}).get("sha256") == scorer.get("sha256")
    reasons: List[str] = []
    if collector.instrumentation_failed:
        reasons.append("instrumentation_error")
    if not rows:
        reasons.append("no_rows")
    if any(counts[c] for c in CLASSIFICATIONS if c not in ("scored_here", "cached_stamped")):
        reasons.append("rows_not_covered")
    if conflict_rows:
        reasons.append("conflicts")
    if not output.get("consistent"):
        reasons.append("output_inconsistent")
    if not scorer.get("matches_baseline"):
        reasons.append("scorer_not_baseline")
    weights = (config.get("effective") or {}).get("scoring.monthly_weights") or {}
    if weights.get("matches_registered") is not True:
        reasons.append("weights_not_registered")
    if not config_stable:
        reasons.append("configuration_changed")
    if not scorer_stable:
        reasons.append("scorer_changed")
    if not continuity:
        reasons.append("worker_continuity")
    if dropped_events or dropped_records:
        reasons.append("truncated")
    if unreplayable:
        reasons.append("unreplayable_inputs")
    if errors:
        reasons.append("collector_errors")
    finished = _now_ns()
    body: Dict[str, Any] = {
        "schema": RECEIPT_SCHEMA,
        "module_version": __version__,
        "receipt_id": _token_hex(16),
        "key_id": session.key_id,
        "server_nonce": _token_hex(16),
        "context": dict(session.context or {}),
        "request": dict(session.request or {}),
        "batch": {"started_utc": _utc_iso_ns(session.started_ns), "finished_utc": _utc_iso_ns(finished),
                  "duration_us": max(0, (finished - session.started_ns) // 1000)},
        "e1": {**(session.e1 or {}), "continuity": bool(continuity)},
        "e2": {"scorer": scorer, "scorer_stable": bool(scorer_stable), "configuration": config,
               "configuration_stable": bool(config_stable), "sources": sources},
        "selection": selection,
        "output": output,
        "rows": row_entries,
        "events": events,
        "evidence": evidence,
        "coverage": {"rows": len(rows), **counts, "conflict_rows": conflict_rows,
                     "scorer_verifiable": not reasons, "reasons": reasons},
        "limits": {"events_dropped": dropped_events, "records_dropped": dropped_records,
                   "unreplayable": unreplayable, "collector_errors": errors},
    }
    # The server's measured receipt time (amendment A8: PR2's diagnostic), signed with the rest: from the start
    # of finish() to the canonical form below. Serialization of the response is measured by the caller.
    body["timing"] = {"receipt_build_us": max(0, (_mono_ns() - (session.finish_started_ns or _mono_ns())) // 1000)}
    # M3 while serializing (M1): the canonical form is built one top-level section at a time (the same bytes as
    # canonical_bytes(body): sorted keys, compact separators) and refused as soon as it would exceed the receipt
    # limit, so an oversize receipt is never serialized whole. Each section is bounded on its own: the rows' E3
    # fields share one budget, the evidence block and the events have their own limits.
    body_bytes = bytearray(b"{")

    def emit(part: bytes) -> None:
        if len(body_bytes) + len(part) + 1 > MAX_RECEIPT_BYTES:
            raise ReceiptOversize("body")
        body_bytes.extend(part)

    for i, name in enumerate(sorted(body)):
        value = body[name]
        emit((b"," if i else b"") + canonical_bytes(name) + b":")
        if type(value) is list:
            # a variable-size section (events, rows): one element at a time, each element itself in parts, so
            # a section is never serialized whole before the budget is checked (M1)
            emit(b"[")
            for j, item in enumerate(value):
                if j:
                    emit(b",")
                for part in _canonical_iter(item):
                    emit(part)
            emit(b"]")
        else:
            for part in _canonical_iter(value):
                emit(part)
    emit(b"}")
    body_bytes = bytes(body_bytes)
    # A configured credential must never travel in a receipt: refuse the receipt rather than redact (a redacted
    # input would no longer replay).
    for value in secret_values:
        if value in body_bytes:
            raise SecretInReceipt("credential")
    signature = {"alg": "HMAC-SHA256",
                 "value": hmac.new(session.key or b"", body_bytes, hashlib.sha256).hexdigest()}
    body["signature"] = signature
    # the canonical size of the signed receipt: the body plus ',"signature":{...}'
    session.receipt_bytes = len(body_bytes) + len(b',"signature":') + len(canonical_bytes(signature))
    # M3: an upper bound of what the receipt adds to the served response, without encoding it again (M1): the
    # canonical form is ASCII-escaped, so it is never shorter than FastAPI's UTF-8 rendering, plus the two meta
    # entries' names, the status and their commas.
    session.added_response_bytes = session.receipt_bytes + _META_OVERHEAD_BYTES
    return body


# ',"producer_receipt":' + ',"producer_receipt_status":"ok"'
_META_OVERHEAD_BYTES = len(',"%s":' % META_RECEIPT) + len(',"%s":"%s"' % (META_STATUS, STATUS_OK))


# --------------------------------------------------------------------------
# The reference verifier (registered tests; PR2 transport; PR3 B1.1)
# --------------------------------------------------------------------------
@dataclass
class Verification:
    ok: bool
    reasons: List[str]


def strip_receipt(response: Mapping[str, Any]) -> Dict[str, Any]:
    """The response as the receipt describes it: meta.producer_receipt and meta.producer_receipt_status out."""
    out = dict(response)
    meta = out.get("meta")
    if isinstance(meta, Mapping):
        out["meta"] = {k: v for k, v in meta.items() if not _reserved_text(k)}
    return out


def decode_evidence(evidence: Mapping[str, Any]) -> Dict[str, Any]:
    if evidence.get("encoding") != "zlib+base64":
        raise ValueError("encoding")
    packed = base64.b64decode(str(evidence.get("data") or ""), validate=True)
    d = zlib.decompressobj()
    raw = d.decompress(packed, MAX_EVIDENCE_DECODED_BYTES)
    if d.unconsumed_tail:
        raise ValueError("evidence_too_large")
    if sha256_hex(raw) != evidence.get("sha256"):
        raise ValueError("evidence_digest")
    obj = json.loads(raw.decode("ascii"))
    if not isinstance(obj, dict) or set(obj.keys()) != {"inputs", "outputs"}:
        raise ValueError("evidence_shape")
    return obj


def verify(receipt: Any, keys: Mapping[str, bytes], *, response: Optional[Mapping[str, Any]] = None,
           expected: Optional[Mapping[str, Any]] = None, seen: Optional[set] = None,
           expected_request: Optional[Mapping[str, Any]] = None) -> Verification:
    """Check a receipt. keys: key id -> key bytes. response: the delivered response (with or without the
    receipt keys). expected: context fields the caller sent. seen: receipt ids and nonces already accepted
    (updated when the receipt passes). expected_request: the caller's own request digests (A11): any of
    effective_sha256, query_sha256 and sha256."""
    reasons: List[str] = []
    if not isinstance(receipt, Mapping):
        return Verification(False, ["not_a_receipt"])
    if receipt.get("schema") != RECEIPT_SCHEMA:
        reasons.append("schema")
    sig = receipt.get("signature")
    key = keys.get(str(receipt.get("key_id") or ""))
    if key is None:
        reasons.append("unknown_key_id")
    elif not isinstance(sig, Mapping) or sig.get("alg") != "HMAC-SHA256":
        reasons.append("signature_missing")
    else:
        body = {k: v for k, v in receipt.items() if k != "signature"}
        try:
            good = hmac.compare_digest(sign(body, key), str(sig.get("value") or ""))
        except Exception:
            good = False
        if not good:
            reasons.append("signature_invalid")
    ctx = receipt.get("context") if isinstance(receipt.get("context"), Mapping) else {}
    if expected:
        for name, value in expected.items():
            if ctx.get(name) != value:
                reasons.append("context:" + str(name))
    request = receipt.get("request") if isinstance(receipt.get("request"), Mapping) else {}
    if request.get("sha256") != ctx.get("request_sha256"):
        reasons.append("request_digest")
    if request.get("page") != ctx.get("page"):
        reasons.append("request_page")
    if expected_request:
        for name in ("effective_sha256", "query_sha256", "sha256"):
            if name in expected_request and request.get(name) != expected_request.get(name):
                reasons.append("request:" + name)
    if seen is not None:
        for tag, value in (("receipt_id", receipt.get("receipt_id")), ("client_nonce", ctx.get("client_nonce")),
                           ("server_nonce", receipt.get("server_nonce"))):
            if (tag, value) in seen:
                reasons.append("replayed:" + tag)
    try:
        evidence = decode_evidence(receipt.get("evidence") or {})
        for e in receipt.get("events") or []:
            for field_name, store in (("input_sha256", "inputs"), ("output_sha256", "outputs")):
                ref = e.get(field_name) if isinstance(e, Mapping) else None
                if ref is not None:
                    rec = evidence[store].get(ref)
                    if rec is None:
                        reasons.append("evidence_missing:" + field_name)
                        break
                    if digest(rec) != ref:
                        reasons.append("evidence_record_digest")
                        break
    except Exception as exc:
        reasons.append("evidence:" + (str(exc) if isinstance(exc, ValueError) else _fail_class(exc))[:60])
    if response is not None:
        try:
            delivered = strip_receipt(response)
            out, rows, _keys, cells = _output_section(delivered)
            claimed = receipt.get("output") if isinstance(receipt.get("output"), Mapping) else {}
            if out.get("shape") == "market-objects.v1":
                pre = claimed.get("pre_compaction") if isinstance(claimed.get("pre_compaction"), Mapping) else {}
                out["consistent"] = bool(out.get("consistent") and pre.get("consistent"))
            for name, value in out.items():
                if name in ("inconsistencies",):
                    continue
                if claimed.get(name) != value:
                    reasons.append("output:" + name)
            listed = receipt.get("rows") or []
            if len(listed) != len(rows):
                reasons.append("rows:count")
            else:
                for i, entry in enumerate(listed):
                    if not isinstance(entry, Mapping) or entry.get("cells_sha256") != cells[i] \
                            or entry.get("symbol") != _row_symbol(rows[i]):
                        reasons.append("rows:%d" % i)
                        break
        except Exception as exc:
            reasons.append("response:" + _fail_class(exc))
    ok = not reasons
    if ok and seen is not None:
        seen.add(("receipt_id", receipt.get("receipt_id")))
        seen.add(("client_nonce", ctx.get("client_nonce")))
        seen.add(("server_nonce", receipt.get("server_nonce")))
    return Verification(ok, reasons)


__all__ = [
    "__version__", "PRODUCER_RECEIPT_VERSION", "RECEIPT_SCHEMA", "ASK_HEADER", "ASK_VALUE", "CONTEXT_HEADER",
    "FLAG_ENV", "KEY_ENV", "KEY_ID_ENV", "PROVENANCE_ENV", "CONFIG_ALLOWLIST", "SOURCE_MODULES",
    "Collector", "Session", "Verification", "canonical_bytes", "digest", "encode_value", "encode_context",
    "request_digest", "parse_context", "open_session", "activate", "deactivate", "finish", "with_status",
    "build_receipt", "verify", "strip_receipt", "decode_evidence", "replay_digest", "current", "stamping_enabled",
    "capture_for_stamp", "stamp", "worker_identity", "scorer_identity", "configuration_manifest",
    "source_manifest", "counters",
]
