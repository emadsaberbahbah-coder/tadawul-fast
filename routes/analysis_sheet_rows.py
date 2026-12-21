#!/usr/bin/env python3
# routes/analysis_sheet_rows.py
"""
================================================================================
Analysis Sheet-Rows Router — v4.9.0  (V2.15.0-ALIGNED / 118-COL TOP10 / WAVE 3)
================================================================================
ENGINE-FIRST • ADAPTER-SECOND • ROOT-PROXY COMPAT • PLACEHOLDER FILTER
SCHEMA-FIRST • STABLE ENVELOPE • GET+POST MERGED • FAIL-SOFT • JSON-SAFE
DIAGNOSTIC-VISIBLE • ENGINE-V2-PREFERRED • PROXY-TIMEOUT-SAFE • GLOBAL-RANK
GLOBAL-DEDUP

v4.9.0 + [V6-RECEIPT] (2026-12-19, VERSION STRING UNCHANGED ON PURPOSE): an
opt-in producer receipt for score v6 research (core/producer_receipt.py 1.0.0;
the frozen acceptance contract of 19 Dec 2026, SHA-256 0942755a..., owner
approval 19 Dec 13:38 Riyadh). WHAT: a request carrying
X-TFB-Producer-Receipt: v1 and a valid X-TFB-Receipt-Context, with
TFB_PRODUCER_RECEIPTS=on and the signing key set, gets its usual response plus
meta.producer_receipt (the signed batch receipt over the response exactly as
returned: the selected candidate after normalization, projection, coherence,
rank and the compact cut) and meta.producer_receipt_status; an opt-in without
a usable flag, key or context gets only the status. The handler body moved
verbatim into _analysis_sheet_rows_serve; the wrapper reads one header and,
without it, calls that body exactly as before - no candidate, selection,
tie-break, fallback, timeout, projection or auth code changed, and the
receipt is built only after the core returned (auth already passed). WHY THE
VERSION STAYS 4.9.0: "version" is a field of every response, and the
registered identity tests (tests/test_v6_receipt_identity_golden.py, 45
digests recorded from main before this change) require a caller without the
header to receive the pre-change response byte for byte; the deploy is
identified by core.producer_receipt 1.0.0 in scripts/verify_deployment.py and
by the receipt's own source manifest. Functions added 4 (_receipt_ask,
_receipt_context, _request_method, _analysis_sheet_rows_serve), removed 0.
Rollback: git revert, or stop sending the header.

v4.9.0 (2026-11-25) [COMPACT-SHAPE]: an opt-in compact response. WHY (week
plan, package 3): the default envelope carries every row as objects five
times over (row_objects / items / records / data / quotes are one list,
written out again keyed by header as display_row_objects / display_items /
display_records / rows_dict_display) plus the matrix three times (rows /
rows_matrix / matrix) and the contract seven times (headers,
display_headers, sheet_headers, column_headers, keys, columns, fields). For a
25-row page of 115 fields most of the bytes a caller receives are repeats.
WHAT: a request carrying response_shape=market-objects.v1 (query string, GET
or POST, or the POST body) gets {response_shape, status, request_id, version,
page, route_family, contract: {keys, headers, count}, rows: [one object per
row, keyed by the contract keys in contract order], count, detail, error,
meta}. rows are the legacy row_objects, field for field: the compact form is
cut from the finished legacy envelope (same projection, coherence pass and
rank pass), nothing is recomputed; meta is the legacy meta plus
"response_shape". The parameter is taken out of the body before the request
is served, so the engine sees what it saw before. A request without the
parameter, or with any other value, gets the v4.8.4 envelope byte for byte.
No caller uses it yet; no ENV gate is needed because nothing changes unless a
caller asks. Functions added 3 (_requested_response_shape,
_without_response_shape, _compact_market_objects), removed 0. Rollback: git
revert, or stop sending the parameter.

v4.8.4 (2026-10-13, SECURITY): _auth_passed reads the routed path. It
matched _is_public_path, and built the path it hands to auth_ok, from
request.url.path, which Starlette 0.41.3 re-parses from
f"{scheme}://{Host header}{scope['path']}" while the router dispatches on
scope["path"]. A crafted Host such as "x/health?x=" made url.path read
"/health" for a request routed to /v1/analysis/sheet-rows, so with
REQUIRE_AUTH on and no token _auth_passed returned True. main.py v8.14.5's
global wall answers such a request with 401 first, but with
TFB_GLOBAL_AUTH_ENFORCE falsy this layer is the only check. FIX: new
_request_scope_path(request) (the ASGI scope path, root_path included; ""
without a scope, which matches no built-in public path). INERT FOR VALID
TRAFFIC: a valid Host cannot contain "/", "?" or "#", so url.path equals
scope["path"] byte for byte and every decision is unchanged
(tests/test_auth_wall_scope_path.py W14-W18). No ENV gate. The health
payload's "path" field is an echo only and keeps request.url.path. Functions
added 1 (_request_scope_path), removed 0. Rollback: git revert.

v4.8.3: raw symbol fallback rows cross the engine's shared strict publication
boundary before serialization. Internal tuple and margin evidence survives
until that boundary; a failed finalizer cannot publish an unguarded raw row.

v4.8.2 (2026-10-11) [WP-2b]: the per-request GLOBAL-RANK pass withholds a
row the engine itself withheld from Rank (Overall). EVIDENCE (export
2026-10-10, run 38071484709): the daily sync fetches the four market pages
through this router (daily_sync.yml TFB_SYNC_MARKET_GATEWAY "analysis") in
25-row batches, so _apply_global_rank_overall is the LAST ranker before the
sheet; its predicate read only "numeric score and no low_data_trust". Under
data_engine_v2 5.153.0 TFB_SETTLE_UNRESOLVED=enforce the 46 non-converged
rows (GM 45 + CFX 1 today, all f7_settle_failed:non_converged) publish a
numeric pass-1 score tagged settle_unresolved:enforce:..., and this pass
would stamp them a within-batch rank over the engine's withheld one. FIX
(tag-driven, exact token prefix, never a substring): a warning part starting
with f7_settle_failed: or settle_unresolved: blanks the rank like a LOW-trust
row (_RANK_WITHHELD_PREFIXES). Today every f7_settle_failed row already has
a blank score, so the predicate changes nothing until the engine gate is
armed: rows without either tag are byte-identical (ranked 1..N exactly as
v4.8.1). This module is not pinned in scripts/verify_deployment.py MODULES.
Functions added 1 (_rank_withheld_by_tag), removed 0; constants added 1. Rollback: git revert.

v4.8.1: redact credentials from caught route, engine, and proxy diagnostics.

WHY v4.8.0 — route-level P/E coherence [ROUTE-COHERENCE / Fix RC]
--------------------------------------------------------------------------
Live conviction (2026-07-13): Global_Markets served through THIS router on
07-12/07-13 carried 63.6–89.2% transposed enrichment (price from the QUOTE
block correct; name/EPS/PE from the ENRICHMENT block foreign — GOOG named
"Gulfport Energy", implied P/E 11.7 vs stated 5.5), while the small-batch
GAS pulls stayed at 0.4%. Engine v5.116.0 (Fix AY) now blocks the class at
the source; this router — the single funnel BOTH writers pull through
(GitHub daily_sync AND GAS refreshPageInBatches) — gains the independent
second layer so a future engine regression can never ship a poisoned page
silently again. Three pieces, all inside _payload_envelope (the one
function every tier's response passes through, on the ORIGINAL row dicts
BEFORE projection/matrix so rows, matrix and display stay consistent),
scoped to the four cross-sectional market pages exactly like GLOBAL-RANK/
GLOBAL-DEDUP:

  RC-1 per-row CLEAR (TFB_ROUTE_PE_COHERENCE, default ON): P/E == Price/
  EPS by construction; ratio (cp/eps)/pe coherent in [0.5, 2.0] or in the
  LSE-pence band [50, 200] (same carve-out as engine AY-2 and sync L3b).
  A definite break clears eps_ttm + pe_ttm in place (the pair is mutually
  contradictory and unattributable) and tags the row
  pe_incoherent_cleared:route (substring-safe; idempotent — a row the
  engine already cleared has eps None and is simply not testable here).

  RC-2 per-request TELEMETRY (always on): one [ROUTE-COHERENCE] log line
  and a meta.route_coherence block (tested / incoherent / pct / cleared /
  engine_cleared) on every market-page response — every pull by every
  writer becomes server-side evidence in the Render log.

  RC-3 page TRIPWIRE (TFB_ROUTE_COHERENCE_TRIPWIRE, default ON;
  TFB_ROUTE_COHERENCE_MAX_BAD_PCT=25, TFB_ROUTE_COHERENCE_MIN_ROWS=50):
  when a page's PRE-clear incoherence exceeds the threshold with enough
  testable rows, the request is REFUSED with HTTP 409 (detail carries the
  counts) BEFORE any clearing — the sibling fields on those rows (name/
  sector/market cap) are equally foreign and no math can repair them.
  Clearing-and-serving would still write foreign names; refusal is the
  only honest response. Consumers fail safe by construction: daily_sync
  treats non-200 as a failed fetch and preserves last-good (its own L3b
  semantics); GAS keep-last-good withholds; and GAS's small batches sit
  under MIN_ROWS so they are never page-judged. The wrapper's explicit
  `except HTTPException: raise` guarantees the 409 propagates — the
  emergency fallback only catches non-HTTP failures. Kill-switches
  restore v4.7.0 byte-identically. ZERO functions removed.

WHY v4.5.1 — Top_10 contract no longer clamped to the stale 93-col width
-----------------------------------------------------------------------

`_resolve_contract` read the live registry correctly (118 columns for
Top_10_Investments via schema_registry.helpers) but then passed the result
through `_ensure_top10_contract`, whose `_pad_contract(..., 93)` TRUNCATED the
118 columns to a hardcoded 93-column width left over from the schema_registry
v2.6.0 era. The truncated 93 then failed the `expected_len` (=118) guard, so the
function silently fell back to the static 93-column Top_10 contract -- dropping
`recommendation`, `recommendation_reason`, and the entire analyst/decision block
from /v1/analysis/sheet-rows (GET + POST). Every other sheet-rows endpoint
(advisor, advanced, enriched, root) already returned the full 118; only this
router clamped. v4.5.1 keeps the registry-resolved Top_10 contract intact: it
ensures the three Top10 special fields are present (defensive; the registry
already includes them) and pads to the registry-derived `expected_len` (118)
rather than the hardcoded 93. Registry-hit path only; the static fallback
(registry-unavailable degraded mode) is unchanged. No other page is affected and
no functions were added or removed.

WHY v4.5.0 — page-level symbol de-duplication [GLOBAL-DEDUP]
-----------------------------------------------------------

Same root cause as the v4.4.0 rank bug, one layer over: the engine de-dupes
symbols only WITHIN each upstream batch, never across the whole page. So a
symbol that lands in two different batches survives to the sheet twice -- the
2026-06-15 audit found three Market_Leaders symbols duplicated (3092.SR,
7030.SR, 4200.SR), each as a stale cached row PLUS a fresh fetch (two distinct
snapshots, different prices and timestamps -- the signature of a pipeline
emitting both, not a copy/paste artifact). A financial advisor seeing the same
instrument twice, at two prices and two ranks, is a visible correctness defect.
This router is the single funnel where the COMPLETE page exists before
pagination, so v4.5.0 collapses duplicate-symbol rows here, keeping the FRESHEST
copy of each symbol (by last_updated_utc; a dated row beats an undated one;
ties keep the first appearance). It runs in _normalize_external_payload
immediately BEFORE the global rank pass and BEFORE the slice -- so the rank pass
never counts a symbol twice, and the surviving row keeps its first-appearance
slot. The dedup key is the symbol only; rows without a symbol are never merged.
Restricted to the four cross-sectional market pages (Market_Leaders /
Global_Markets / Commodities_FX / Mutual_Funds) -- My_Portfolio (which may hold
the same symbol in multiple lots) and Top_10 (own selector/dedup) are excluded,
matching the rank pass's scope exactly. When dedup actually drops a row it logs
one INFO line ([GLOBAL-DEDUP]) so the upstream anomaly is visible in Render logs
without a sheet diff. Reversible: TFB_ANALYSIS_GLOBAL_DEDUP=0 passes all rows
through unchanged -> byte-identical to v4.4.0.

WHY v4.4.0 — page-level Rank (Overall) [GLOBAL-RANK]
----------------------------------------------------

Market pages are assembled/served upstream in batches, and the engine's
_apply_rank_overall ranks each batch independently. The sheet therefore
showed the SAME Rank (Overall) value (1..N) repeated once per batch instead
of a single cross-sectional ranking -- the 2026-06-15 audit found rank 1 on
nine different Market_Leaders rows whose overall scores ran 41.7..74.3. This
router is the single funnel where the COMPLETE page exists before pagination,
so v4.4.0 re-ranks Rank (Overall) here, authoritatively, in one pass over the
whole page (in _normalize_external_payload, immediately BEFORE the limit/offset
slice). Eligibility mirrors the engine's own rule so the two never disagree: a
row is ranked iff it has a numeric overall_score AND is not demoted by the
engine's data-trust gate (the low_data_trust warnings tag, the only trust
signal projected to this layer -- the engine's schema stays 115). Eligible
rows are sorted by overall_score descending (stable on ties) and numbered
1..N; every ineligible row's Rank (Overall) is blanked, preserving the
engine's no-score AND v5.88.0 LOW-trust drops. Restricted to the four
cross-sectional market pages (Market_Leaders / Global_Markets / Commodities_FX
/ Mutual_Funds); My_Portfolio keeps its holding order and Top_10 uses
top10_rank. rank_overall is the only field mutated. Reversible:
TFB_ANALYSIS_GLOBAL_RANK=0 passes upstream rank_overall through unchanged ->
byte-identical to v4.3.1.

WHY v4.3.1 — diagnostic visibility + proxy hardening
----------------------------------------------------

This router is a multi-tier dispatcher: root_proxy (advanced_analysis) →
adapter (core.data_engine_v2.get_sheet_rows) → engine-direct → local
fail-soft. Each tier has its own failure modes, but in v4.3.0 the
dispatcher's response only said which tier "won" — not WHY the tiers
that lost lost. When the response was a placeholder fallback, debugging
required reading server logs to find out which tier failed and how.

v4.3.1 makes every tier's outcome visible in `meta` so you can see the
full delegation chain from one request without log access. The same
hardening pattern we applied to advanced_analysis v4.3.4, data_engine_v2
v5.51.0, enriched_quote v8.4.0, and investment_advisor v2.15.0.

v4.3.1 changes (from v4.3.0)
----------------------------

[FIX-1] Module-level CORE_ENGINE_SOURCE constant + explicit `_get_engine`
    cascade. Previously `_get_engine` returned `(engine, source)` tuple
    but the source string was constructed inline and didn't survive
    across requests. v4.3.1 stores the live binding in CORE_ENGINE_SOURCE
    (separate from the existing CORE_GET_SHEET_ROWS_SOURCE for the
    adapter) and uses an explicit cascade that prefers
    `core.data_engine_v2.get_engine()` first, then `get_engine_if_ready()`,
    then legacy. Mirrors the pattern from advanced_analysis v4.3.1.

[FIX-2] `_call_core_sheet_rows_best_effort` now returns
    `(payload, source, call_summary, outcome_label)`. v4.3.0 returned
    just `(payload, source)` and discarded all per-attempt diagnostic.
    v4.3.1 captures each call attempt's outcome (success | typeerror |
    error) with full error_class + error_message. Surfaces in
    `meta.adapter_call_summary` and `meta.adapter_call_outcome`.

[FIX-3] `_proxy_callable` adds asyncio.wait_for timeout. v4.3.0 had no
    timeout — a hung downstream proxy (advanced_analysis,
    advanced_sheet_rows) would hang the entire request indefinitely.
    Configurable via TFB_ANALYSIS_PROXY_TIMEOUT_SEC env (default 25s).
    Also captures full exception class + message (was just str(e)).

[FIX-4] `_fetch_analysis_rows` returns `(results, diagnostic)` tuple
    with `engine_method_used` and `engine_method_summary` (per-method
    outcome with error_class and error_message). v4.3.0 returned just
    the results dict and lost which method actually produced data —
    making it impossible to tell from the response whether the engine
    used `get_enriched_quotes_batch` (preferred) or fell through to
    per-symbol `get_quote_dict` (slower path).

[FIX-5] `_normalize_external_payload` and the dispatcher tier-handling
    code preserve `upstream_call_summary`, `upstream_call_outcome`,
    `upstream_call_status` from advanced_analysis v4.3.4's bridge
    metadata. v4.3.0 used `final_meta = dict(ext_meta or {})` which
    preserved them already, but v4.3.1 makes the preservation explicit
    and also copies `bridge_call_outcome`, `bridge_call_summary`,
    `bridge_error` from investment_advisor v2.15.0's response shape.

[FIX-6] Diagnostic logging. `[analysis_sheet_rows v4.3.1]` prefix on
    warnings. ANALYSIS_SHEET_ROWS_DEBUG=1 enables DEBUG level.

[FIX-7] (v4.6.0) ENGINE-CALL TIMEOUT. FIX-3 bounded the downstream PROXY
    calls with asyncio.wait_for, but the ENGINE adapter call inside
    `_call_core_sheet_rows_best_effort` (core_get_sheet_rows) still had
    NO timeout. A hung engine get_sheet_rows (e.g. an awaited-but-untimed
    provider call, or a heavy concurrent batch) therefore hung the whole
    request until Render's gateway 502'd it -- the exact production symptom
    seen in the scheduled-sync logs (POST /v1/analysis/sheet-rows -> 502
    Bad Gateway, ~70s after the request, on all market pages at once,
    leaving every page on stale last-good data). FIX-7 wraps the engine
    call in asyncio.wait_for when TFB_ANALYSIS_ENGINE_TIMEOUT_SEC > 0; on
    timeout it STOPS probing the other call signatures (each would hang
    the same way) and returns payload=None with a distinct `engine_timeout`
    outcome, so the caller falls through to the existing proxy/failsoft
    fallback and returns a clean 200 instead of a gateway 502. DEFAULT 0 =
    DISABLED = byte-identical to v4.5.1 (no wait_for wrap, no behaviour
    change). NOTE: asyncio.wait_for can only interrupt at an await point,
    so a hang inside SYNCHRONOUS engine code is NOT bounded by this -- that
    class of hang must be fixed in the engine (provider-call timeouts).
    This is the request-path resilience layer, not a data-source fix.

NO BUSINESS LOGIC CHANGED. v4.3.0 callers continue to work unchanged.
v4.3.0's schema-alignment work (90/93/7/9 column counts, view + insights
columns, Wave 3 alignment) is preserved verbatim. Conservative
placeholders, internal-field stripping, density-aware quality scoring,
"warn" status handling — all preserved.

Verification after deploy
-------------------------
1. `/v1/analysis/health` will show `adapter_source` (existed in v4.3.0)
   plus a new `engine_source` showing the live engine binding.
2. `/v1/analysis/sheet-rows?sheet=Market_Leaders&limit=1` — when the
   root_proxy fails, the response now contains:
     - `meta.proxy_call_outcome` (success | timeout | raised | missing)
     - `meta.proxy_error` (full message, not just class name)
     - `meta.adapter_call_summary` (per-attempt outcomes)
     - `meta.adapter_call_outcome`
     - `meta.engine_method_used` (which engine method actually worked)
     - `meta.engine_method_summary`
3. When advanced_analysis v4.3.4 returns rows, its
   `meta.upstream_call_summary` / `meta.upstream_call_outcome` continue
   to flow through unchanged.

WHY v4.3.0 (preserved verbatim)
-------------------------------
- BUMP: static fallback contract widened from 85 → 90 columns to align
    with `core.sheets.schema_registry` v2.6.0 (Wave 1).
- BUMP: `_EXPECTED_SHEET_LENGTHS` instrument pages 85 → 90, Top10 88 → 93.
- BUMP: `_static_contract` instrument padding 85 → 90.
- BUMP: `_ensure_top10_contract` padding 88 → 93.
- BUMP: `_expected_len` default 85 → 90.
- KEEP: every v4.2.0 fix preserved unchanged.

WHY v4.2.0 (preserved verbatim)
-------------------------------
- FIX [HIGH]: static fallback contract widened from 80 → 85 columns
    aligned with `core.sheets.schema_registry` v2.5.0+.

WHY v4.1.2 (preserved verbatim)
-------------------------------
- FIX [HIGH]: v5.47.4 engine alias mappings; conservative placeholder
    values (no fake numerics); internal-field stripping; "warn" status
    handling; page+body context to engine; density-aware quality scoring.

Co-deployment matrix (Wave 2A + Wave 3)
---------------------------------------
  Module                                Version    Notes
  -------                               -------    -----
  core/sheets/schema_registry.py        2.6.0      90/93/7/9 column layout
  core/scoring.py                       5.1.0      View + Insights producer
  core/reco_normalize.py                7.1.0      conviction-floor gating
  core/insights_builder.py              1.0.0      pure-function module
  core/investment_advisor.py            5.2.0      v2.6.0 fallback schemas
  core/data_engine_v2.py                5.51.0     hardened structured errors
  routes/advanced_analysis.py           4.3.4      diagnostic-emitting bridge
  routes/enriched_quote.py              8.4.0      v2-binding cascade
  routes/investment_advisor.py          2.15.0     bridge-error capture
  routes/analysis_sheet_rows.py         4.6.0      this file
================================================================================
"""

from __future__ import annotations

import asyncio
import contextvars
import copy
import importlib
import inspect
import json
import logging
import math
import os
import re
import time
import uuid
from dataclasses import is_dataclass
from datetime import date, datetime, time as dt_time, timezone
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from fastapi import APIRouter, Body, Header, HTTPException, Query, Request, Response, status

from core.secret_redaction import redact_text, safe_error_text

logger = logging.getLogger("routes.analysis_sheet_rows")
logger.addHandler(logging.NullHandler())

# -----------------------------------------------------------------------------
# Optional imports
# -----------------------------------------------------------------------------
try:
    from core.sheets.schema_registry import (  # type: ignore
        get_sheet_headers,
        get_sheet_keys,
        get_sheet_len,
        get_sheet_spec,
    )
except Exception:
    get_sheet_headers = None  # type: ignore
    get_sheet_keys = None  # type: ignore
    get_sheet_len = None  # type: ignore
    get_sheet_spec = None  # type: ignore

try:
    from core.sheets.page_catalog import (  # type: ignore
        CANONICAL_PAGES,
        FORBIDDEN_PAGES,
        allowed_pages,
        get_route_family,
        normalize_page_name,
    )
except Exception:
    CANONICAL_PAGES = []  # type: ignore
    FORBIDDEN_PAGES = {"KSA_Tadawul", "Advisor_Criteria"}  # type: ignore

    def allowed_pages() -> List[str]:  # type: ignore
        return list(CANONICAL_PAGES) if CANONICAL_PAGES else []

    def normalize_page_name(name: str, allow_output_pages: bool = True) -> str:  # type: ignore
        return (name or "").strip().replace(" ", "_")

    def get_route_family(name: str) -> str:  # type: ignore
        if name == "Top_10_Investments":
            return "top10"
        if name == "Insights_Analysis":
            return "insights"
        if name == "Data_Dictionary":
            return "dictionary"
        return "instrument"

try:
    from core.config import auth_ok, get_settings_cached, is_open_mode, mask_settings  # type: ignore
except Exception:
    auth_ok = None  # type: ignore
    is_open_mode = None  # type: ignore
    mask_settings = None  # type: ignore

    def get_settings_cached(*args: Any, **kwargs: Any) -> Any:  # type: ignore
        return None

# [V6-RECEIPT] score v6 producer receipts (core/producer_receipt.py). Unavailable -> the opt-in header is ignored.
try:
    from core import producer_receipt as _producer_receipt  # type: ignore
except Exception:  # pragma: no cover - the module ships with this route
    _producer_receipt = None  # type: ignore

CORE_GET_SHEET_ROWS_SOURCE = "unavailable"
# v4.1.1: prefer core.data_engine_v2 (the primary engine) over the legacy
# core.data_engine. Previously this tried data_engine first, which always
# succeeded because the legacy module still exists in the repo.
try:
    from core.data_engine_v2 import get_sheet_rows as core_get_sheet_rows  # type: ignore
    CORE_GET_SHEET_ROWS_SOURCE = "core.data_engine_v2.get_sheet_rows"
except Exception:
    try:
        from core.data_engine import get_sheet_rows as core_get_sheet_rows  # type: ignore
        CORE_GET_SHEET_ROWS_SOURCE = "core.data_engine.get_sheet_rows"
    except Exception:
        core_get_sheet_rows = None  # type: ignore


# v4.8.4 (2026-10-13, SECURITY): _auth_passed reads the ASGI scope path,
# not the Host-derived request.url.path (see the module docstring).
ANALYSIS_SHEET_ROWS_VERSION = "4.9.0"

def _pair_rows_to_symbols(symbols, rows):
    """v4.7.0 TRANSPOSITION FIREWALL (2026-07-07): pair engine rows to the
    requested symbols by each row's OWN declared symbol — NEVER by position.
    WHY: the previous positional zip stamped Symbol=X onto row-Y's full payload
    whenever the engine list came back shorter, reordered, or universe-shaped.
    Live evidence (workbook export v31): 94.7% of Global_Markets names foreign,
    whole 25-row response blocks sitting under other batches' symbols at
    constant offsets — rows born crossed at exactly this pairing. A row that
    does not declare a symbol is never guessed; its requested symbol is
    returned in `unmatched` so the caller's per-symbol fallback (or the sync's
    symbol-persistence) covers it honestly. Returns (mapping, unmatched)."""
    want = {}
    order = []
    for s in symbols or []:
        t = str(s or "").strip().upper()
        if t and t not in want:
            want[t] = s
            order.append(t)
    by_sym = {}
    for r in rows or []:
        if not isinstance(r, Mapping):
            continue
        raw = r.get("symbol") or r.get("requested_symbol") or r.get("Symbol") or r.get("ticker")
        t = str(raw or "").strip().upper()
        if t and t in want and t not in by_sym:
            by_sym[t] = r
    out = {}
    unmatched = []
    for t in order:
        if t in by_sym:
            out[want[t]] = by_sym[t]
        else:
            unmatched.append(want[t])
    return out, unmatched



# v4.3.1 [FIX-1]: tracks which engine binding actually loaded. Updated at
# request time inside _get_engine(). Surfaced in meta.engine_source on
# every response and in /health. Mirrors v4.3.1's CORE_GET_SHEET_ROWS_SOURCE
# pattern but for the engine factory rather than the get_sheet_rows adapter.
CORE_ENGINE_SOURCE: str = "unresolved"


def _analysis_sheet_rows_debug_enabled() -> bool:
    """v4.3.1 [FIX-6]: cheap env-flag check for diagnostic logging."""
    raw = (os.getenv("ANALYSIS_SHEET_ROWS_DEBUG", "") or "").strip().lower()
    return raw in {"1", "true", "yes", "y", "on"}


def _analysis_proxy_timeout_sec() -> float:
    """v4.3.1 [FIX-3]: configurable proxy timeout (default 25s)."""
    try:
        raw = (os.getenv("TFB_ANALYSIS_PROXY_TIMEOUT_SEC", "") or "").strip()
        if raw:
            v = float(raw)
            return max(1.0, min(120.0, v))
    except Exception:
        pass
    return 25.0


def _analysis_engine_timeout_sec() -> float:
    """v4.6.0 [FIX-7]: configurable ENGINE-call timeout (seconds).

    DEFAULT 0.0 = DISABLED -> the engine call is NOT wrapped in
    asyncio.wait_for and behaviour is byte-identical to v4.5.1. Set
    TFB_ANALYSIS_ENGINE_TIMEOUT_SEC to a positive value (clamped 1..120) to
    bound a hung engine get_sheet_rows so it falls through to the
    proxy/failsoft fallback instead of hanging until the gateway 502s.
    Recommended: a few seconds UNDER Render's gateway timeout (e.g. 75-90).
    """
    try:
        raw = (os.getenv("TFB_ANALYSIS_ENGINE_TIMEOUT_SEC", "") or "").strip()
        if raw:
            v = float(raw)
            if v <= 0:
                return 0.0
            return max(1.0, min(120.0, v))
    except Exception:
        pass
    return 0.0


router = APIRouter(prefix="/v1/analysis", tags=["Analysis Sheet Rows"])

_TOP10_PAGE = "Top_10_Investments"
_INSIGHTS_PAGE = "Insights_Analysis"
_DICTIONARY_PAGE = "Data_Dictionary"
_SPECIAL_PAGES = {_TOP10_PAGE, _INSIGHTS_PAGE, _DICTIONARY_PAGE}

# v4.4.0 [GLOBAL-RANK]: the four cross-sectional market pages that carry a
# page-wide Rank (Overall). My_Portfolio keeps its holding order, Top_10 uses
# top10_rank, and Insights / Data_Dictionary are not ranked -- all excluded.
_RANKED_MARKET_PAGES = {
    "Market_Leaders", "Global_Markets", "Commodities_FX", "Mutual_Funds",
}
# v4.4.0 [GLOBAL-RANK]: data_engine_v2 v5.88.0 tags a LOW-trust row with this
# token in `warnings`; this router preserves that row's blank Rank (Overall)
# instead of re-ranking it (keeps the engine's trust drop intact).
_LOW_TRUST_TAG = "low_data_trust"
# v4.8.2 (WP-2b): engine-withheld ranks are never re-ranked per request. Exact
# token-prefix match on each ';' part of the warnings cell (never a substring:
# margin_publish receipts end ':unresolved').
_RANK_WITHHELD_PREFIXES = ("f7_settle_failed:", "settle_unresolved:")

_EXPECTED_SHEET_LENGTHS: Dict[str, int] = {
    "Market_Leaders": 90,
    "Global_Markets": 90,
    "Commodities_FX": 90,
    "Mutual_Funds": 90,
    "My_Portfolio": 90,
    _TOP10_PAGE: 93,
    _INSIGHTS_PAGE: 7,
    _DICTIONARY_PAGE: 9,
}

_TOP10_REQUIRED_FIELDS: Tuple[str, ...] = (
    "top10_rank",
    "selection_reason",
    "criteria_snapshot",
)

_TOP10_REQUIRED_HEADERS: Dict[str, str] = {
    "top10_rank": "Top10 Rank",
    "selection_reason": "Selection Reason",
    "criteria_snapshot": "Criteria Snapshot",
}

# v4.1.2: extended with v5.47.4 engine output mirrored aliases.
_FIELD_ALIAS_HINTS: Dict[str, List[str]] = {
    "symbol": ["ticker", "code", "instrument", "security", "requested_symbol", "symbol_code", "symbol_normalized"],
    "ticker": ["symbol", "code", "instrument", "security", "requested_symbol", "symbol_code"],
    "name": ["short_name", "long_name", "display_name", "instrument_name", "security_name", "shortName", "longName"],
    "asset_class": ["asset_type", "quote_type", "instrument_type", "security_type", "type", "quoteType"],
    "exchange": ["exchange_name", "full_exchange_name", "market", "market_name", "mic", "exchangeName"],
    "currency": ["currency_code", "ccy", "fx_currency", "financialCurrency", "quoteCurrency"],
    "country": ["country_name", "region_country", "domicile_country", "countryName"],
    "sector": ["sector_name", "gics_sector", "sectorDisp"],
    "industry": ["industry_name", "gics_industry", "industryDisp"],
    "current_price": ["price", "last_price", "last", "close", "market_price", "nav", "spot", "regularMarketPrice", "lastPrice", "latestPrice"],
    "previous_close": ["prev_close", "prior_close", "regularMarketPreviousClose", "previousClose"],
    "open_price": ["open", "day_open", "regularMarketOpen", "dayOpen"],
    "day_high": ["high", "session_high", "regularMarketDayHigh", "dayHigh"],
    "day_low": ["low", "session_low", "regularMarketDayLow", "dayLow"],
    "week_52_high": ["fiftyTwoWeekHigh", "fifty_two_week_high", "year_high", "52_week_high", "52WeekHigh"],
    "week_52_low": ["fiftyTwoWeekLow", "fifty_two_week_low", "year_low", "52_week_low", "52WeekLow"],
    "week_52_position_pct": ["position_52w_pct", "fifty_two_week_position_pct", "52w_position_pct"],
    "price_change": ["change", "net_change", "regularMarketChange"],
    "percent_change": ["pct_change", "change_pct", "changePercent", "percentChange", "regularMarketChangePercent"],
    "volume": ["trade_volume", "traded_volume", "volume_traded", "regularMarketVolume"],
    "avg_volume_10d": ["averageDailyVolume10Day", "avg10_volume", "ten_day_avg_volume", "average_volume_10d", "avg_vol_10d"],
    "avg_volume_30d": ["averageDailyVolume3Month", "averageVolume3Month", "avg30_volume", "thirty_day_avg_volume", "averageVolume", "avg_vol_30d"],
    "market_cap": ["marketCap", "market_capitalization", "MarketCapitalization"],
    "float_shares": ["floatShares", "sharesFloat", "free_float_shares", "FloatShares"],
    "beta_5y": ["beta", "Beta"],
    "pe_ttm": ["trailingPE", "peRatio", "PERatio", "pe"],
    "pe_forward": ["forwardPE", "forward_pe", "ForwardPE", "ForwardPERatio"],
    "eps_ttm": ["trailingEps", "eps", "EarningsShare"],
    "dividend_yield": ["dividendYield", "trailingAnnualDividendYield", "DividendYield"],
    "payout_ratio": ["payoutRatio", "PayoutRatio"],
    "revenue_ttm": ["totalRevenue", "RevenueTTM", "Revenue"],
    "revenue_growth_yoy": ["revenueGrowth", "RevenueGrowthYOY", "QuarterlyRevenueGrowthYOY"],
    "gross_margin": ["grossMargins", "GrossMargin"],
    "operating_margin": ["operatingMargins", "OperatingMargin"],
    "profit_margin": ["profitMargins", "netMargin", "ProfitMargin"],
    "debt_to_equity": ["debtToEquity", "DebtToEquity", "d_e_ratio"],
    "free_cash_flow_ttm": ["freeCashflow", "fcf_ttm", "FreeCashFlow"],
    "rsi_14": ["rsi", "rsi14"],
    "volatility_30d": ["vol30d", "volatility30d"],
    "volatility_90d": ["vol90d", "volatility90d"],
    "max_drawdown_1y": ["maxDrawdown1y", "drawdown1y"],
    "var_95_1d": ["var95_1d", "valueAtRisk95_1d"],
    "sharpe_1y": ["sharpe1y", "sharpeRatio"],
    "pb_ratio": ["pb", "priceToBook"],
    "ps_ratio": ["ps", "priceToSalesTrailing12Months"],
    "ev_ebitda": ["ev_to_ebitda", "evToEbitda", "enterpriseToEbitda"],
    "peg_ratio": ["peg", "pegRatio"],
    "intrinsic_value": ["fairValue", "fair_value", "dcf", "intrinsicValue"],
    "overall_score": ["score", "composite_score", "total_score", "compositeScore"],
    "opportunity_score": ["opportunity", "opportunity_rank_score", "conviction_score"],
    "forecast_confidence": ["confidence", "confidence_pct", "ai_confidence", "modelConfidence"],
    "confidence_score": ["confidence", "confidence_pct", "modelConfidenceScore"],
    "expected_roi_1m": ["roi_1m", "expected_return_1m", "target_return_1m", "expected_roi_1m_pct"],
    "expected_roi_3m": ["roi_3m", "expected_return_3m", "target_return_3m", "expected_roi_3m_pct"],
    "expected_roi_12m": ["roi_12m", "expected_return_12m", "target_return_12m", "expected_roi_12m_pct"],
    "forecast_price_1m": ["target_price_1m", "projected_price_1m"],
    "forecast_price_3m": ["target_price_3m", "projected_price_3m", "targetMeanPrice"],
    "forecast_price_12m": ["target_price_12m", "projected_price_12m", "targetMedianPrice"],
    "recommendation": ["signal", "rating", "action", "reco"],
    "recommendation_reason": ["rationale", "reasoning", "signal_reason", "reason", "thesis"],
    "data_provider": ["provider", "source_provider", "primary_provider", "provider_primary", "dataProvider"],
    "last_updated_utc": ["updated_at", "timestamp_utc", "as_of_utc", "last_updated", "updated_at_utc", "asOf"],
    "last_updated_riyadh": ["timestamp_riyadh", "as_of_riyadh", "last_update_riyadh", "updated_at_riyadh"],
    "warnings": ["warning", "messages", "errors", "issues"],
    "top10_rank": ["rank", "top_rank", "position_rank"],
    "selection_reason": ["reason", "selection_notes", "selector_reason"],
    "criteria_snapshot": ["criteria", "criteria_json", "snapshot"],
    "group": ["section"],
    "fmt": ["format"],
    "dtype": ["type", "data_type"],
    "notes": ["description", "commentary"],
    "volume_ratio": ["volumeRatio"],
    "day_range_position": ["dayRangePosition", "intraday_position"],
    "upside_pct": ["upsidePct", "upside_percent"],
    "data_quality_score": ["dataQualityScore", "quality_score_numeric"],
    "horizon_days": ["horizon", "days_horizon"],
    "invest_period_label": ["periodLabel", "horizonLabel"],
}

_CANONICAL_80_HEADERS: List[str] = [
    "Symbol", "Name", "Asset Class", "Exchange", "Currency", "Country", "Sector", "Industry",
    "Current Price", "Previous Close", "Open", "Day High", "Day Low", "52W High", "52W Low",
    "Price Change", "Percent Change", "52W Position %", "Volume", "Avg Volume 10D", "Avg Volume 30D",
    "Market Cap", "Float Shares", "Beta (5Y)", "P/E (TTM)", "P/E (Forward)", "EPS (TTM)",
    "Dividend Yield", "Payout Ratio", "Revenue (TTM)", "Revenue Growth YoY", "Gross Margin",
    "Operating Margin", "Profit Margin", "Debt/Equity", "Free Cash Flow (TTM)", "RSI (14)",
    "Volatility 30D", "Volatility 90D", "Max Drawdown 1Y", "VaR 95% (1D)", "Sharpe (1Y)",
    "Risk Score", "Risk Bucket", "P/B", "P/S", "EV/EBITDA", "PEG", "Intrinsic Value",
    "Upside %",
    "Valuation Score", "Forecast Price 1M", "Forecast Price 3M", "Forecast Price 12M",
    "Expected ROI 1M", "Expected ROI 3M", "Expected ROI 12M", "Forecast Confidence",
    "Confidence Score", "Confidence Bucket", "Value Score", "Quality Score", "Momentum Score",
    "Growth Score", "Overall Score",
    "Fundamental View", "Technical View", "Risk View", "Value View",
    "Opportunity Score", "Rank (Overall)", "Recommendation",
    "Recommendation Reason", "Horizon Days", "Invest Period Label", "Position Qty", "Avg Cost",
    "Position Cost", "Position Value", "Unrealized P/L", "Unrealized P/L %", "Data Provider",
    "Last Updated (UTC)", "Last Updated (Riyadh)", "Warnings",
    # v2.6.0 Insights group (Wave 3) — produced by core.insights_builder v1.0.0
    "Sector-Adj Score", "Conviction Score", "Top Factors", "Top Risks", "Position Size Hint",
]

_CANONICAL_80_KEYS: List[str] = [
    "symbol", "name", "asset_class", "exchange", "currency", "country", "sector", "industry",
    "current_price", "previous_close", "open_price", "day_high", "day_low", "week_52_high",
    "week_52_low", "price_change", "percent_change", "week_52_position_pct", "volume",
    "avg_volume_10d", "avg_volume_30d", "market_cap", "float_shares", "beta_5y", "pe_ttm",
    "pe_forward", "eps_ttm", "dividend_yield", "payout_ratio", "revenue_ttm", "revenue_growth_yoy",
    "gross_margin", "operating_margin", "profit_margin", "debt_to_equity", "free_cash_flow_ttm",
    "rsi_14", "volatility_30d", "volatility_90d", "max_drawdown_1y", "var_95_1d", "sharpe_1y",
    "risk_score", "risk_bucket", "pb_ratio", "ps_ratio", "ev_ebitda", "peg_ratio",
    "intrinsic_value", "upside_pct", "valuation_score", "forecast_price_1m", "forecast_price_3m",
    "forecast_price_12m", "expected_roi_1m", "expected_roi_3m", "expected_roi_12m",
    "forecast_confidence", "confidence_score", "confidence_bucket", "value_score", "quality_score",
    "momentum_score", "growth_score", "overall_score",
    "fundamental_view", "technical_view", "risk_view", "value_view",
    "opportunity_score", "rank_overall",
    "recommendation", "recommendation_reason", "horizon_days", "invest_period_label", "position_qty",
    "avg_cost", "position_cost", "position_value", "unrealized_pl", "unrealized_pl_pct",
    "data_provider", "last_updated_utc", "last_updated_riyadh", "warnings",
    # v2.6.0 Insights group (Wave 3) — produced by core.insights_builder v1.0.0
    "sector_relative_score", "conviction_score", "top_factors", "top_risks", "position_size_hint",
]

_INSIGHTS_HEADERS = ["Section", "Item", "Symbol", "Metric", "Value", "Notes", "Last Updated (Riyadh)"]
_INSIGHTS_KEYS = ["section", "item", "symbol", "metric", "value", "notes", "last_updated_riyadh"]

_DICTIONARY_HEADERS = ["Sheet", "Group", "Header", "Key", "DType", "Format", "Required", "Source", "Notes"]
_DICTIONARY_KEYS = ["sheet", "group", "header", "key", "dtype", "fmt", "required", "source", "notes"]

EMERGENCY_PAGE_SYMBOLS: Dict[str, List[str]] = {
    "Market_Leaders": ["2222.SR", "1120.SR", "2010.SR", "7010.SR", "AAPL", "MSFT", "NVDA", "GOOGL"],
    "Global_Markets": ["AAPL", "MSFT", "NVDA", "AMZN", "META", "GOOGL", "TSLA", "AVGO"],
    "Commodities_FX": ["GC=F", "BZ=F", "SI=F", "EURUSD=X", "GBPUSD=X", "JPY=X", "SAR=X", "CL=F"],
    "Mutual_Funds": ["SPY", "QQQ", "VTI", "VOO", "IWM"],
    "My_Portfolio": ["2222.SR", "AAPL", "MSFT", "QQQ", "GC=F"],
    "Insights_Analysis": ["2222.SR", "AAPL", "GC=F"],
    "Top_10_Investments": ["2222.SR", "1120.SR", "AAPL", "MSFT", "NVDA"],
}

_INTERNAL_FIELD_PREFIXES: Tuple[str, ...] = ("_skip_", "_internal_", "_meta_", "_debug_", "_trace_")
_INTERNAL_FIELDS_TO_STRIP: set = {
    "_skip_recommendation_synthesis",
    "_placeholder",
    "unit_normalization_warnings",
    "intrinsic_value_source",
}


def _strip_internal_fields(row: Any) -> Any:
    """v4.1.2: Remove engine internal coordination flags from output rows."""
    if not isinstance(row, dict):
        return row
    keys_to_remove: List[str] = []
    for k in list(row.keys()):
        ks = str(k)
        if ks in _INTERNAL_FIELDS_TO_STRIP:
            keys_to_remove.append(k)
            continue
        if any(ks.startswith(prefix) for prefix in _INTERNAL_FIELD_PREFIXES):
            keys_to_remove.append(k)
    for k in keys_to_remove:
        try:
            del row[k]
        except Exception:
            pass
    return row


# =============================================================================
# Generic helpers
# =============================================================================
def _strip(v: Any) -> str:
    try:
        s = str(v).strip()
        return "" if s.lower() in {"none", "null"} else s
    except Exception:
        return ""


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return None if (math.isnan(value) or math.isinf(value)) else value
    if isinstance(value, Decimal):
        try:
            f = float(value)
            return None if (math.isnan(f) or math.isinf(f)) else f
        except Exception:
            return str(value)
    if isinstance(value, (datetime, date, dt_time)):
        try:
            return value.isoformat()
        except Exception:
            return str(value)
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8", errors="replace")
        except Exception:
            return str(value)
    if isinstance(value, Mapping):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(v) for v in value]
    try:
        if hasattr(value, "model_dump") and callable(getattr(value, "model_dump")):
            return _json_safe(value.model_dump(mode="python"))  # type: ignore[attr-defined]
    except Exception:
        pass
    try:
        if hasattr(value, "dict") and callable(getattr(value, "dict")):
            return _json_safe(value.dict())  # type: ignore[attr-defined]
    except Exception:
        pass
    try:
        return _json_safe(vars(value))
    except Exception:
        return str(value)


def _to_plain_dict(obj: Any) -> Dict[str, Any]:
    if obj is None:
        return {}
    if isinstance(obj, dict):
        return dict(obj)
    try:
        if hasattr(obj, "model_dump") and callable(getattr(obj, "model_dump")):
            d = obj.model_dump(mode="python")  # type: ignore[attr-defined]
            return d if isinstance(d, dict) else {}
    except Exception:
        pass
    try:
        if hasattr(obj, "dict") and callable(getattr(obj, "dict")):
            d = obj.dict()  # type: ignore[attr-defined]
            return d if isinstance(d, dict) else {}
    except Exception:
        pass
    try:
        if is_dataclass(obj):
            dd = getattr(obj, "__dict__", None)
            if isinstance(dd, dict):
                return {k: v for k, v in dd.items() if not str(k).startswith("_")}
    except Exception:
        pass
    try:
        dd = getattr(obj, "__dict__", None)
        if isinstance(dd, dict):
            return dict(dd)
    except Exception:
        pass
    return {}


async def _maybe_await(x: Any) -> Any:
    try:
        if inspect.isawaitable(x):
            return await x
    except Exception:
        pass
    return x


def _as_list(v: Any) -> List[Any]:
    if v is None:
        return []
    if isinstance(v, list):
        return v
    if isinstance(v, tuple):
        return list(v)
    if isinstance(v, set):
        return list(v)
    if isinstance(v, str):
        return [v]
    if isinstance(v, Iterable) and not isinstance(v, Mapping):
        try:
            return list(v)
        except Exception:
            return [v]
    return [v]


def _request_id(request: Request, x_request_id: Optional[str]) -> str:
    if x_request_id and _strip(x_request_id):
        return _strip(x_request_id)
    try:
        rid = _strip(getattr(request.state, "request_id", ""))
        if rid:
            return rid
    except Exception:
        pass
    return str(uuid.uuid4())[:12]


def _maybe_int(v: Any, default: int) -> int:
    try:
        if v is None or isinstance(v, bool):
            return default
        if isinstance(v, int):
            return v
        if isinstance(v, float):
            return int(v)
        s = _strip(v)
        return default if not s else int(float(s))
    except Exception:
        return default


def _maybe_bool(v: Any, default: bool) -> bool:
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        try:
            return bool(int(v))
        except Exception:
            return default
    s = _strip(v).lower()
    if s in {"1", "true", "yes", "y", "on"}:
        return True
    if s in {"0", "false", "no", "n", "off"}:
        return False
    return default


def _split_symbols_string(v: str) -> List[str]:
    raw = (v or "").replace(";", ",").replace("\n", ",").replace("\t", ",").replace(" ", ",")
    out: List[str] = []
    seen = set()
    for p in [x.strip() for x in raw.split(",") if x.strip()]:
        if p not in seen:
            seen.add(p)
            out.append(p)
    return out


def _normalize_symbol_token(sym: Any) -> str:
    s = _strip(sym).upper().replace(" ", "")
    if not s:
        return ""
    if s.startswith("TADAWUL:"):
        s = s.split(":", 1)[1].strip()
    if s.endswith(".SA"):
        s = s[:-3] + ".SR"
    if s.isdigit() and 3 <= len(s) <= 6:
        return f"{s}.SR"
    return s


def _get_list(body: Mapping[str, Any], *keys: str) -> List[str]:
    for k in keys:
        v = body.get(k)
        if isinstance(v, list):
            out: List[str] = []
            seen = set()
            for item in v:
                s = _normalize_symbol_token(item) if "symbol" in k or "ticker" in k or k in {"code", "requested_symbol"} else _strip(item)
                if s and s not in seen:
                    seen.add(s)
                    out.append(s)
            if out:
                return out
        if isinstance(v, str) and v.strip():
            parts = _split_symbols_string(v)
            if "symbol" in k or "ticker" in k or k in {"code", "requested_symbol"}:
                parts = [_normalize_symbol_token(x) for x in parts if _normalize_symbol_token(x)]
            if parts:
                return parts
    return []


def _extract_requested_symbols(body: Mapping[str, Any], limit: int) -> List[str]:
    symbols: List[str] = []
    for key in (
        "symbols", "tickers", "tickers_list", "selected_symbols", "selected_tickers", "direct_symbols",
        "symbol", "ticker", "code", "requested_symbol",
    ):
        symbols.extend(_get_list(body, key))
    criteria = body.get("criteria") if isinstance(body.get("criteria"), Mapping) else None
    if criteria:
        for key in (
            "symbols", "tickers", "tickers_list", "selected_symbols", "selected_tickers", "direct_symbols",
            "symbol", "ticker", "code", "requested_symbol",
        ):
            symbols.extend(_get_list(criteria, key))
    out: List[str] = []
    seen = set()
    for sym in symbols:
        s = _normalize_symbol_token(sym)
        if s and s not in seen:
            seen.add(s)
            out.append(s)
        if len(out) >= limit:
            break
    return out


def _pick_page_from_body(body: Mapping[str, Any]) -> str:
    for k in ("sheet", "page", "sheet_name", "sheetName", "page_name", "pageName", "worksheet", "name", "tab"):
        s = _strip(body.get(k))
        if s:
            return s
    return ""


def _collect_get_body(request: Request) -> Dict[str, Any]:
    qp = request.query_params
    body: Dict[str, Any] = {}
    for key in ("sheet", "page", "sheet_name", "sheetName", "page_name", "pageName", "worksheet", "name", "tab"):
        v = _strip(qp.get(key))
        if v:
            body[key] = v
    for key in ("symbols", "tickers", "tickers_list", "selected_symbols", "selected_tickers", "direct_symbols", "symbol", "ticker", "code", "requested_symbol"):
        vals = qp.getlist(key)
        if vals:
            body[key] = _split_symbols_string(vals[0]) if len(vals) == 1 else [s.strip() for s in vals if _strip(s)]
    for key in (
        "limit", "offset", "top_n", "include_matrix", "risk_level", "risk_profile", "confidence_level",
        "investment_period_days", "horizon_days", "min_expected_roi", "min_roi", "min_confidence",
        "schema_only", "headers_only",
    ):
        v = qp.get(key)
        if v is not None:
            body[key] = v
    return body


def _merge_body_with_query(body: Optional[Dict[str, Any]], request: Request) -> Dict[str, Any]:
    out = dict(body or {})
    for k, v in _collect_get_body(request).items():
        if k not in out or out.get(k) in (None, "", []):
            out[k] = v
    return out


# =============================================================================
# Auth
# =============================================================================
def _is_public_path(settings: Any, path: str) -> bool:
    p = _strip(path)
    if p in {"/", "/health", "/readyz", "/livez", "/meta"} or p.endswith("/health"):
        return True
    public_paths_env = os.getenv("PUBLIC_PATHS", "") or os.getenv("AUTH_PUBLIC_PATHS", "")
    for candidate in [x.strip() for x in public_paths_env.split(",") if x.strip()]:
        if candidate.endswith("*") and p.startswith(candidate[:-1]):
            return True
        if p == candidate:
            return True
    if settings is None:
        return False
    for attr in ("public_paths", "PUBLIC_PATHS", "auth_public_paths", "AUTH_PUBLIC_PATHS"):
        try:
            value = getattr(settings, attr, None)
            for candidate in _as_list(value):
                c = _strip(candidate)
                if not c:
                    continue
                if c.endswith("*") and p.startswith(c[:-1]):
                    return True
                if p == c:
                    return True
        except Exception:
            continue
    return False


def _allow_query_token(settings: Any, request: Request) -> bool:
    try:
        if settings is not None:
            return bool(getattr(settings, "ALLOW_QUERY_TOKEN", False) or getattr(settings, "allow_query_token", False))
    except Exception:
        pass
    if (os.getenv("ALLOW_QUERY_TOKEN", "") or "").strip().lower() in {"1", "true", "yes", "y", "on"}:
        return True
    try:
        if _strip(request.headers.get("X-Allow-Query-Token")).lower() in {"1", "true", "yes"}:
            return True
    except Exception:
        pass
    return False


def _extract_auth_token(*, token_query: Optional[str], x_app_token: Optional[str], x_api_key: Optional[str], authorization: Optional[str], settings: Any, request: Request) -> str:
    auth_token = _strip(x_app_token) or _strip(x_api_key)
    if authorization and authorization.strip().lower().startswith("bearer "):
        auth_token = authorization.strip().split(" ", 1)[1].strip()
    if token_query and not auth_token and _allow_query_token(settings, request):
        auth_token = _strip(token_query)
    return auth_token


def _request_scope_path(request: Any) -> str:
    """v4.8.4 (2026-10-13, SECURITY): the ASGI scope path of a request.

    This is the path the router dispatched on. request.url.path is not: it
    is re-parsed from f"{scheme}://{Host header}{scope['path']}", so a Host
    carrying "/", "?" or "#" rewrites it. For every valid Host the two are
    byte-identical. Never raises; "" (no scope path) matches no built-in
    public path, so such a request still needs a token (fail-closed).
    """
    try:
        scope = getattr(request, "scope", None)
        if isinstance(scope, Mapping):
            value = scope.get("path")
            if isinstance(value, str):
                return value
    except Exception:
        pass
    return ""


def _auth_passed(*, request: Request, settings: Any, auth_token: str, authorization: Optional[str]) -> bool:
    if auth_ok is None:
        return True
    try:
        if callable(is_open_mode) and bool(is_open_mode()):
            return True
    except Exception:
        pass
    # v4.8.4: the routed (scope) path, never the Host-derived request.url.path.
    path = _request_scope_path(request)
    if _is_public_path(settings, path):
        return True
    headers_dict = dict(request.headers)
    attempts = [
        {"token": auth_token, "authorization": authorization, "headers": headers_dict, "path": path, "request": request, "settings": settings},
        {"token": auth_token, "authorization": authorization, "headers": headers_dict, "path": path, "request": request},
        {"token": auth_token, "authorization": authorization, "headers": headers_dict, "path": path},
        {"token": auth_token, "authorization": authorization, "headers": headers_dict},
        {"token": auth_token, "authorization": authorization},
        {"token": auth_token},
    ]
    for kwargs in attempts:
        try:
            return bool(auth_ok(**kwargs))
        except TypeError:
            continue
        except Exception:
            return False
    return False


# =============================================================================
# Schema / contract helpers
# =============================================================================
def _normalize_page_flexible(page_raw: str) -> str:
    raw = _strip(page_raw)
    if not raw:
        return "Market_Leaders"
    for kwargs in ({"allow_output_pages": True}, {}):
        try:
            value = normalize_page_name(raw, **kwargs)  # type: ignore[misc]
            normalized = _strip(value)
            if normalized:
                return normalized
        except TypeError:
            continue
        except Exception:
            break
    return raw.replace(" ", "_")


def _route_family_flexible(page: str) -> str:
    try:
        family = _strip(get_route_family(page))
        if family:
            return family
    except Exception:
        pass
    if page == _TOP10_PAGE:
        return "top10"
    if page == _INSIGHTS_PAGE:
        return "insights"
    if page == _DICTIONARY_PAGE:
        return "dictionary"
    return "instrument"


def _safe_allowed_pages() -> List[str]:
    try:
        pages = allowed_pages()
        if isinstance(pages, list):
            return pages
        if isinstance(pages, tuple):
            return list(pages)
    except Exception:
        pass
    return list(CANONICAL_PAGES or [])


def _ensure_page_allowed(page: str) -> None:
    forbidden = set(FORBIDDEN_PAGES or set())
    if page in forbidden:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={"error": f"Forbidden/removed page: {page}", "forbidden_pages": sorted(list(forbidden))},
        )
    ap = _safe_allowed_pages()
    if ap and page not in set(ap):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={"error": f"Unknown page: {page}", "allowed_pages": ap},
        )


def _normalize_key_name(header: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", _strip(header).lower()).strip("_")


def _complete_schema_contract(headers: Sequence[str], keys: Sequence[str]) -> Tuple[List[str], List[str]]:
    raw_headers = list(headers or [])
    raw_keys = list(keys or [])
    max_len = max(len(raw_headers), len(raw_keys))
    hdrs: List[str] = []
    ks: List[str] = []
    for i in range(max_len):
        h = _strip(raw_headers[i]) if i < len(raw_headers) else ""
        k = _strip(raw_keys[i]) if i < len(raw_keys) else ""
        if h and not k:
            k = _normalize_key_name(h)
        elif k and not h:
            h = k.replace("_", " ").title()
        elif not h and not k:
            h = f"Column {i + 1}"
            k = f"column_{i + 1}"
        hdrs.append(h)
        ks.append(k)
    return hdrs, ks


def _pad_contract(headers: Sequence[str], keys: Sequence[str], expected_len: int, *, header_prefix: str = "Column", key_prefix: str = "column") -> Tuple[List[str], List[str]]:
    hdrs, ks = _complete_schema_contract(headers, keys)
    while len(hdrs) < expected_len:
        i = len(hdrs) + 1
        hdrs.append(f"{header_prefix} {i}")
        ks.append(f"{key_prefix}_{i}")
    return hdrs[:expected_len], ks[:expected_len]


def _ensure_top10_contract(headers: Sequence[str], keys: Sequence[str]) -> Tuple[List[str], List[str]]:
    hdrs, ks = _complete_schema_contract(headers, keys)
    for field in _TOP10_REQUIRED_FIELDS:
        if field not in ks:
            ks.append(field)
            hdrs.append(_TOP10_REQUIRED_HEADERS[field])
    return _pad_contract(hdrs, ks, 93)


def _static_contract(page: str) -> Tuple[List[str], List[str], str]:
    if page == _TOP10_PAGE:
        h, k = _ensure_top10_contract(_CANONICAL_80_HEADERS, _CANONICAL_80_KEYS)
        return h, k, "static_canonical_top10"
    if page == _INSIGHTS_PAGE:
        h, k = _pad_contract(_INSIGHTS_HEADERS, _INSIGHTS_KEYS, 7)
        return h, k, "static_canonical_insights"
    if page == _DICTIONARY_PAGE:
        h, k = _pad_contract(_DICTIONARY_HEADERS, _DICTIONARY_KEYS, 9)
        return h, k, "static_canonical_dictionary"
    h, k = _pad_contract(_CANONICAL_80_HEADERS, _CANONICAL_80_KEYS, 90)
    return h, k, "static_canonical_instrument"


def _expected_len(page: str) -> int:
    if callable(get_sheet_len):
        try:
            n = int(get_sheet_len(page))  # type: ignore[misc]
            if n > 0:
                return n
        except Exception:
            pass
    return _EXPECTED_SHEET_LENGTHS.get(page, 90)


def _schema_columns_from_any(spec: Any) -> List[Any]:
    if spec is None:
        return []
    if isinstance(spec, dict) and len(spec) == 1 and "columns" not in spec and "fields" not in spec:
        first_val = list(spec.values())[0]
        if isinstance(first_val, dict) and ("columns" in first_val or "fields" in first_val):
            spec = first_val
    cols = getattr(spec, "columns", None)
    if isinstance(cols, list) and cols:
        return cols
    if isinstance(cols, tuple) and cols:
        return list(cols)
    fields = getattr(spec, "fields", None)
    if isinstance(fields, list) and fields:
        return fields
    if isinstance(fields, tuple) and fields:
        return list(fields)
    if isinstance(spec, Mapping):
        cols2 = spec.get("columns") or spec.get("fields")
        if isinstance(cols2, list) and cols2:
            return cols2
        if isinstance(cols2, tuple) and cols2:
            return list(cols2)
    return []


def _extract_headers_keys_from_spec(spec: Any) -> Tuple[List[str], List[str]]:
    headers: List[str] = []
    keys: List[str] = []
    for c in _schema_columns_from_any(spec):
        if isinstance(c, Mapping):
            h = _strip(c.get("header") or c.get("display_header") or c.get("displayHeader") or c.get("label") or c.get("title"))
            k = _strip(c.get("key") or c.get("field") or c.get("name") or c.get("id"))
        else:
            h = _strip(getattr(c, "header", getattr(c, "display_header", getattr(c, "displayHeader", getattr(c, "label", getattr(c, "title", None))))))
            k = _strip(getattr(c, "key", getattr(c, "field", getattr(c, "name", getattr(c, "id", None)))))
        if h or k:
            headers.append(h or k.replace("_", " ").title())
            keys.append(k or _normalize_key_name(h))
    if not headers and not keys and isinstance(spec, Mapping):
        headers2 = spec.get("headers") or spec.get("display_headers") or spec.get("sheet_headers")
        keys2 = spec.get("keys") or spec.get("fields") or spec.get("columns")
        if isinstance(headers2, list):
            headers = [_strip(x) for x in headers2 if _strip(x)]
        if isinstance(keys2, list):
            keys = [_strip(x) for x in keys2 if _strip(x)]
    return _complete_schema_contract(headers, keys)


def _schema_from_registry(page: str) -> Tuple[List[str], List[str], Any, str]:
    spec = None
    if callable(get_sheet_headers) and callable(get_sheet_keys):
        try:
            headers = [_strip(x) for x in get_sheet_headers(page) if _strip(x)]  # type: ignore[misc]
            keys = [_strip(x) for x in get_sheet_keys(page) if _strip(x)]  # type: ignore[misc]
            if headers and keys:
                if callable(get_sheet_spec):
                    try:
                        spec = get_sheet_spec(page)  # type: ignore[misc]
                    except Exception:
                        spec = None
                h, k = _complete_schema_contract(headers, keys)
                return h, k, spec, "schema_registry.helpers"
        except Exception:
            pass
    if get_sheet_spec is None:
        return [], [], None, "registry_unavailable"
    try:
        spec = get_sheet_spec(page)  # type: ignore[misc]
    except Exception as e:
        return [], [], None, f"registry_error:{redact_text(e)}"
    headers, keys = _extract_headers_keys_from_spec(spec)
    return headers, keys, spec, "schema_registry.spec"


def _resolve_contract(page: str) -> Tuple[List[str], List[str], Any, str]:
    expected_len = _expected_len(page)
    headers, keys, spec, source = _schema_from_registry(page)
    if headers and keys:
        headers, keys = _complete_schema_contract(headers, keys)
        if page == _TOP10_PAGE:
            # v4.5.1 FIX: the registry now provides the FULL Top_10 contract
            # (118 columns incl. the Top10 special fields). The legacy
            # _ensure_top10_contract() padded/clamped to a hardcoded 93-column
            # width, which TRUNCATED the registry's 118 columns and then failed
            # the expected_len (=118) guard below -- silently falling back to the
            # stale 93-column static contract, dropping recommendation /
            # recommendation_reason / the analyst block on /v1/analysis/sheet-rows.
            # Ensure the required Top10 fields exist (defensive; the registry
            # already includes them), then pad to the registry-derived length.
            for _f in _TOP10_REQUIRED_FIELDS:
                if _f not in keys:
                    keys.append(_f)
                    headers.append(_TOP10_REQUIRED_HEADERS[_f])
            headers, keys = _pad_contract(headers, keys, expected_len)
        else:
            headers, keys = _pad_contract(headers, keys, expected_len)
        if len(headers) == expected_len and len(keys) == expected_len:
            return headers, keys, spec, source
    sh, sk, ssrc = _static_contract(page)
    return sh, sk, {"source": ssrc, "page": page}, ssrc


# =============================================================================
# Payload extraction / normalization helpers
# =============================================================================
def _rows_to_matrix(rows: Sequence[Mapping[str, Any]], keys: Sequence[str]) -> List[List[Any]]:
    return [[_json_safe(r.get(k)) for k in keys] for r in rows]


def _slice(rows: List[Dict[str, Any]], *, limit: int, offset: int) -> List[Dict[str, Any]]:
    start = max(0, int(offset))
    if limit <= 0:
        return rows[start:]
    return rows[start:start + max(0, int(limit))]


def _coerce_rank_score(value: Any) -> Optional[float]:
    """v4.4.0 [GLOBAL-RANK]: parse overall_score to float for ranking.
    None / blank / non-numeric / NaN -> None (row is then not ranked)."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        f = float(value)
        return f if f == f else None  # reject NaN
    s = str(value).strip()
    if not s:
        return None
    try:
        f = float(s.replace(",", ""))
    except (TypeError, ValueError):
        return None
    return f if f == f else None


def _rank_withheld_by_tag(warnings: Any) -> bool:
    """v4.8.2 [GLOBAL-RANK] (WP-2b): True when any ';' part of the warnings
    cell (a string, or a list/tuple of strings) starts with one of
    _RANK_WITHHELD_PREFIXES. Exact token prefix, case-insensitive; a cell
    without such a part (every cell before the engine gate is armed) -> False."""
    if warnings is None:
        return False
    items = warnings if isinstance(warnings, (list, tuple)) else (warnings,)
    for item in items:
        for part in str(item if item is not None else "").lower().split(";"):
            if part.strip().startswith(_RANK_WITHHELD_PREFIXES):
                return True
    return False


def _global_rank_enabled() -> bool:
    """v4.4.0 [GLOBAL-RANK]: master switch for the page-level Rank (Overall)
    pass (default ON). When OFF, rank_overall is passed through from upstream
    unchanged so the response is byte-identical to v4.3.1. Set
    TFB_ANALYSIS_GLOBAL_RANK to 0/false/off to disable."""
    raw = (os.getenv("TFB_ANALYSIS_GLOBAL_RANK", "") or "").strip().lower()
    return raw not in {"0", "false", "no", "n", "off", "f", "disabled", "disable"}


def _apply_global_rank_overall(rows: List[Dict[str, Any]], page: str) -> int:
    """v4.4.0 [GLOBAL-RANK]: recompute Rank (Overall) ACROSS THE WHOLE PAGE in
    one pass, in-place. Returns the number of rows ranked (for telemetry).

    Must be called on the COMPLETE page BEFORE any limit/offset slice. A row is
    ranked iff it has a numeric overall_score AND is not demoted by the engine's
    data-trust gate (the low_data_trust warnings tag) -- mirroring the engine's
    own _apply_rank_overall rule so the two layers never disagree. Eligible rows
    are sorted by overall_score descending (stable on ties) and numbered 1..N;
    every ineligible row's rank_overall is blanked, preserving the engine's
    no-score and LOW-trust drops. Only rank_overall is mutated. No-op unless the
    feature is enabled AND the page is one of the cross-sectional market pages."""
    if not _global_rank_enabled() or page not in _RANKED_MARKET_PAGES:
        return 0
    eligible: List[Tuple[float, Dict[str, Any]]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        score = _coerce_rank_score(row.get("overall_score"))
        warns = str(row.get("warnings") or "").lower()
        if score is None or _LOW_TRUST_TAG in warns or _rank_withheld_by_tag(row.get("warnings")):
            # Not rankable -> clear any per-batch rank it arrived with so the
            # blank correctly signals "not ranked" (engine no-score / LOW-trust).
            if "rank_overall" in row:
                row["rank_overall"] = ""
            continue
        eligible.append((score, row))
    # Stable sort by score descending (key is the float only -- never compares
    # dict rows -- so ties preserve arrival order, matching the engine).
    eligible.sort(key=lambda t: t[0], reverse=True)
    for rank, (_score, row) in enumerate(eligible, start=1):
        row["rank_overall"] = rank
    return len(eligible)


def _row_dedup_key(row: Dict[str, Any]) -> str:
    """v4.5.0 [GLOBAL-DEDUP]: canonical symbol key for collapsing duplicate rows
    on a market page. Empty when the row has no symbol -- such rows are never
    merged (a missing symbol is not evidence two rows are the same instrument)."""
    sym = row.get("symbol")
    if sym is None:
        return ""
    return str(sym).strip().upper()


def _row_freshness(row: Dict[str, Any]) -> Optional[datetime]:
    """v4.5.0 [GLOBAL-DEDUP]: parse last_updated_utc to an aware datetime, used
    to choose the freshest of two same-symbol rows. None when missing or
    unparseable. Falls back to the `last_updated` alias; tolerates a trailing
    'Z'; naive timestamps are assumed UTC so comparisons never raise."""
    raw = row.get("last_updated_utc")
    if raw in (None, ""):
        raw = row.get("last_updated")
    if raw in (None, ""):
        return None
    s = str(raw).strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _dedup_is_fresher(candidate: Dict[str, Any], incumbent: Dict[str, Any]) -> bool:
    """v4.5.0 [GLOBAL-DEDUP]: True iff `candidate` should replace `incumbent` as
    the surviving row for a shared symbol. Freshness is by last_updated_utc; a
    row with a known timestamp beats one without; equal/both-unknown keeps the
    incumbent (stable -- the first appearance wins ties)."""
    c = _row_freshness(candidate)
    i = _row_freshness(incumbent)
    if c is None and i is None:
        return False
    if i is None:
        return True
    if c is None:
        return False
    return c > i


def _global_dedup_enabled() -> bool:
    """v4.5.0 [GLOBAL-DEDUP]: master switch for page-level symbol de-duplication
    (default ON). When OFF, every row passes through unchanged so the response is
    byte-identical to v4.4.0. Set TFB_ANALYSIS_GLOBAL_DEDUP to 0/false/off."""
    raw = (os.getenv("TFB_ANALYSIS_GLOBAL_DEDUP", "") or "").strip().lower()
    return raw not in {"0", "false", "no", "n", "off", "f", "disabled", "disable"}


def _apply_global_symbol_dedup(rows: List[Dict[str, Any]], page: str) -> int:
    """v4.5.0 [GLOBAL-DEDUP]: collapse duplicate-symbol rows ACROSS THE WHOLE
    PAGE, keeping the freshest copy (by last_updated_utc) of each symbol, in
    place on the supplied list. Returns the number of rows dropped (telemetry).

    Must run on the COMPLETE page BEFORE the global rank pass and BEFORE any
    slice. The engine de-dupes only within each upstream batch, so a symbol that
    lands in two batches (typically a stale cached row plus a fresh fetch)
    survives to here as a visible duplicate; collapsing first also stops the rank
    pass from counting a symbol twice. The surviving row keeps the slot of the
    symbol's FIRST appearance; only same-symbol duplicates are removed, and rows
    without a symbol are never merged. No-op unless enabled AND the page is one of
    the cross-sectional market pages."""
    if not _global_dedup_enabled() or page not in _RANKED_MARKET_PAGES:
        return 0
    seen: Dict[str, int] = {}            # symbol key -> index in `kept`
    kept: List[Dict[str, Any]] = []
    dropped = 0
    for row in rows:
        if not isinstance(row, dict):
            kept.append(row)
            continue
        key = _row_dedup_key(row)
        if not key:
            kept.append(row)
            continue
        if key not in seen:
            seen[key] = len(kept)
            kept.append(row)
            continue
        # Duplicate symbol: keep whichever copy is fresher, at the original slot.
        idx = seen[key]
        if _dedup_is_fresher(row, kept[idx]):
            kept[idx] = row
        dropped += 1
    if dropped:
        rows[:] = kept                   # mutate the caller's list in place
    return dropped


# =============================================================================
# v4.8.0 [ROUTE-COHERENCE / Fix RC] helpers — see header WHY block
# =============================================================================
_RC_TAG = "pe_incoherent_cleared:route"
_RC_ENGINE_TAG = "pe_incoherent_cleared"  # matches engine AY-2 (any suffix)
_RC_FALSY = {"0", "false", "no", "n", "off", "f", "disabled", "disable"}


def _route_pe_coherence_enabled() -> bool:
    """v4.8.0 [RC-1]: master switch for per-row eps/pe clearing (default ON).
    Set TFB_ROUTE_PE_COHERENCE to 0/false/off to pass rows through unchanged
    (telemetry still counts; the tripwire still judges)."""
    raw = (os.getenv("TFB_ROUTE_PE_COHERENCE", "") or "").strip().lower()
    return raw not in _RC_FALSY


def _route_coherence_tripwire_enabled() -> bool:
    """v4.8.0 [RC-3]: master switch for the page-level 409 refusal
    (default ON). Set TFB_ROUTE_COHERENCE_TRIPWIRE to 0/false/off to serve
    (and, with RC-1, clear) even a systemically incoherent page."""
    raw = (os.getenv("TFB_ROUTE_COHERENCE_TRIPWIRE", "") or "").strip().lower()
    return raw not in _RC_FALSY


def _route_coh_max_bad_pct() -> float:
    """v4.8.0 [RC-3]: trip threshold in percent (default 25, clamped to
    [1, 95]) — same separation logic as run_dashboard_sync v6.23.0 L3b
    (live measurement: poisoned GM 89.2% vs clean ML 1.0%)."""
    try:
        v = float(os.getenv("TFB_ROUTE_COHERENCE_MAX_BAD_PCT", "") or 25.0)
    except Exception:
        v = 25.0
    return min(95.0, max(1.0, v))


def _route_coh_min_rows() -> int:
    """v4.8.0 [RC-3]: minimum TESTABLE rows before a page may be judged
    (default 50, floor 10) — GAS small batches sit under this by design and
    are never page-judged, exactly like L3b's MIN_ROWS rule."""
    try:
        v = int(float(os.getenv("TFB_ROUTE_COHERENCE_MIN_ROWS", "") or 50))
    except Exception:
        v = 50
    return max(10, v)


def _rc_float(v: Any) -> Optional[float]:
    """v4.8.0: tolerant scalar->float; None on blank/unparseable/non-finite."""
    if v is None or isinstance(v, bool):
        return None
    try:
        f = float(str(v).strip().replace(",", ""))
    except (TypeError, ValueError):
        return None
    if math.isnan(f) or math.isinf(f):
        return None
    return f


def _rc_row_verdict(row: Mapping[str, Any]) -> int:
    """v4.8.0: one row's coherence verdict. Returns 0 = not testable,
    1 = coherent, 2 = incoherent. Testable iff current_price, eps_ttm and
    pe_ttm are all present and > 0 (missing/zero/negative -> no judgement,
    the L3b rule). Coherent when ratio (cp/eps)/pe lies in [0.5, 2.0] or in
    the LSE-pence band [50, 200]."""
    cp = _rc_float(row.get("current_price"))
    eps = _rc_float(row.get("eps_ttm"))
    pe = _rc_float(row.get("pe_ttm"))
    if cp is None or eps is None or pe is None:
        return 0
    if cp <= 0 or eps <= 0 or pe <= 0:
        return 0
    ratio = (cp / eps) / pe
    if 0.5 <= ratio <= 2.0 or 50.0 <= ratio <= 200.0:
        return 1
    return 2


def _rc_append_warning(row: Dict[str, Any], tag: str) -> None:
    """v4.8.0: append a warnings tag using the engine's string convention
    ('a; b'); idempotent — a tag already present is never doubled."""
    existing = str(row.get("warnings") or "").strip()
    if tag in existing:
        return
    row["warnings"] = (existing + "; " + tag) if existing else tag


def _rc_scan_rows(rows: Sequence[Any]) -> Tuple[int, int, int, List[int]]:
    """v4.8.0 [RC-2]: pure count pass. Returns (tested, incoherent,
    engine_cleared, incoherent_indices). engine_cleared counts rows already
    tagged by the engine's AY-2 pass (those rows carry eps None and are not
    testable here — the two layers never double-count)."""
    tested = incoherent = engine_cleared = 0
    bad_idx: List[int] = []
    for i, row in enumerate(rows):
        if not isinstance(row, Mapping):
            continue
        if _RC_ENGINE_TAG in str(row.get("warnings") or ""):
            engine_cleared += 1
        verdict = _rc_row_verdict(row)
        if verdict == 0:
            continue
        tested += 1
        if verdict == 2:
            incoherent += 1
            bad_idx.append(i)
    return tested, incoherent, engine_cleared, bad_idx


def _rc_clear_rows(rows: Sequence[Any], bad_idx: Sequence[int]) -> int:
    """v4.8.0 [RC-1]: clear the mutually-contradictory eps_ttm/pe_ttm pair on
    each incoherent row IN PLACE (before projection, so rows/matrix/display
    all agree) and tag it. Returns rows cleared. current_price is never
    touched."""
    cleared = 0
    for i in bad_idx:
        row = rows[i]
        if not isinstance(row, dict):
            continue
        row["eps_ttm"] = None
        row["pe_ttm"] = None
        _rc_append_warning(row, _RC_TAG)
        cleared += 1
    return cleared


def _apply_route_coherence(page: str, row_objects: Sequence[Any], request_id: str) -> Optional[Dict[str, Any]]:
    """v4.8.0 [ROUTE-COHERENCE]: the funnel hook. Scoped to the four
    cross-sectional market pages (same set as GLOBAL-RANK/GLOBAL-DEDUP).
    Counts first; TRIPS (HTTP 409, pre-clear — the sibling identity fields
    on those rows are equally foreign and unrepairable) when the page is
    judgeable and over threshold; otherwise clears the bad pairs (RC-1) and
    returns the telemetry block for meta.route_coherence. Returns None off
    scope. Never raises anything except the deliberate HTTPException."""
    if page not in _RANKED_MARKET_PAGES:
        return None
    tested, incoherent, engine_cleared, bad_idx = _rc_scan_rows(row_objects or [])
    pct = round((100.0 * incoherent / tested), 1) if tested else 0.0
    trip_on = _route_coherence_tripwire_enabled()
    min_rows = _route_coh_min_rows()
    max_pct = _route_coh_max_bad_pct()
    if trip_on and tested >= min_rows and pct > max_pct:
        try:
            logger.warning(
                "[analysis_sheet_rows v%s] ROUTE-COHERENCE TRIP page=%r req=%s "
                "tested=%d incoherent=%d (%.1f%% > %.1f%%, min_rows=%d) — "
                "refusing to serve (HTTP 409); upstream enrichment is "
                "systemically transposed",
                ANALYSIS_SHEET_ROWS_VERSION, page, request_id,
                tested, incoherent, pct, max_pct, min_rows,
            )
        except Exception:
            pass
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "page_coherence_tripwire",
                "page": page,
                "tested": tested,
                "incoherent": incoherent,
                "incoherent_pct": pct,
                "threshold_pct": max_pct,
                "min_rows": min_rows,
                "request_id": request_id,
                "version": ANALYSIS_SHEET_ROWS_VERSION,
            },
        )
    cleared = _rc_clear_rows(row_objects or [], bad_idx) if (_route_pe_coherence_enabled() and bad_idx) else 0
    if tested or engine_cleared:
        try:
            logger.info(
                "[analysis_sheet_rows v%s] ROUTE-COHERENCE page=%r req=%s "
                "tested=%d incoherent=%d (%.1f%%) cleared=%d engine_cleared=%d",
                ANALYSIS_SHEET_ROWS_VERSION, page, request_id,
                tested, incoherent, pct, cleared, engine_cleared,
            )
        except Exception:
            pass
    return {
        "tested": tested,
        "incoherent": incoherent,
        "incoherent_pct": pct,
        "cleared": cleared,
        "engine_cleared": engine_cleared,
        "tripwire": "on" if trip_on else "off",
    }


def _key_variants(key: str) -> List[str]:
    k = _strip(key)
    if not k:
        return []
    variants = [k, k.lower(), k.upper(), k.replace("_", " "), k.replace("_", "").lower()]
    for alias in _FIELD_ALIAS_HINTS.get(k, []):
        variants.extend([alias, alias.lower(), alias.upper(), alias.replace("_", " "), alias.replace("_", "").lower()])
    seen = set()
    out: List[str] = []
    for v in variants:
        if v and v not in seen:
            seen.add(v)
            out.append(v)
    return out


def _extract_from_raw(raw: Dict[str, Any], candidates: Sequence[str]) -> Any:
    raw_ci = {str(k).strip().lower(): v for k, v in raw.items()}
    raw_comp = {re.sub(r"[^a-z0-9]+", "", str(k).lower()): v for k, v in raw.items()}
    for candidate in candidates:
        if candidate in raw:
            return raw.get(candidate)
        lc = candidate.lower()
        if lc in raw_ci:
            return raw_ci.get(lc)
        cc = re.sub(r"[^a-z0-9]+", "", candidate.lower())
        if cc in raw_comp:
            return raw_comp.get(cc)
    return None


def _extract_from_nested_raw(raw: Any, candidates: Sequence[str], depth: int = 0) -> Any:
    if raw is None or depth > 3:
        return None
    if isinstance(raw, Mapping):
        direct = _extract_from_raw(dict(raw), candidates)
        if direct is not None:
            return direct
        preferred_nested_keys = (
            "quote", "analysis", "fundamentals", "forecast", "scores", "metrics", "summary", "snapshot",
            "payload", "data", "item", "record", "row", "meta", "stats", "price", "market_data",
        )
        for nk in preferred_nested_keys:
            nv = raw.get(nk)
            if isinstance(nv, Mapping):
                found = _extract_from_nested_raw(nv, candidates, depth + 1)
                if found is not None:
                    return found
        for nv in raw.values():
            if isinstance(nv, Mapping):
                found = _extract_from_nested_raw(nv, candidates, depth + 1)
                if found is not None:
                    return found
    return None


def _normalize_to_schema_keys(*, schema_keys: Sequence[str], schema_headers: Sequence[str], raw: Mapping[str, Any]) -> Dict[str, Any]:
    raw = dict(raw or {})
    raw = _strip_internal_fields(raw)
    header_by_key = {str(k): str(h) for k, h in zip(schema_keys, schema_headers)}
    out: Dict[str, Any] = {}
    for k in schema_keys:
        ks = str(k)
        v = _extract_from_nested_raw(raw, _key_variants(ks))
        if v is None:
            h = header_by_key.get(ks, "")
            if h:
                v = _extract_from_nested_raw(raw, [h, h.lower(), h.upper()])
        if ks in {"warnings", "recommendation_reason", "selection_reason"} and isinstance(v, (list, tuple, set)):
            v = "; ".join([_strip(x) for x in v if _strip(x)])
        out[ks] = _json_safe(v)
    if "symbol" in out and not out.get("symbol"):
        out["symbol"] = _normalize_symbol_token(_extract_from_nested_raw(raw, _key_variants("symbol")))
    if "current_price" in out and out.get("current_price") is None:
        out["current_price"] = _extract_from_nested_raw(raw, _key_variants("current_price"))
    return out


def _finalize_raw_instrument_row(*, schema_keys: Sequence[str], schema_headers: Sequence[str], raw: Mapping[str, Any], requested_symbol: str) -> Dict[str, Any]:
    """Use the same publication boundary as the engine's sheet adapter.

    Normalize aliases without discarding the raw row's private unit/tuple
    receipts before finalization. Work on a copy so publication does not mutate
    an enriched-quote cache. Already published adapter/proxy payloads bypass
    this helper: presentation seams must run once per raw publication.
    """
    from core.data_engine_v2 import _strict_project_row

    candidate = copy.deepcopy(dict(raw))
    canonical = _normalize_to_schema_keys(
        schema_keys=schema_keys, schema_headers=schema_headers, raw=candidate,
    )
    if "symbol" in schema_keys and not canonical.get("symbol"):
        canonical["symbol"] = requested_symbol
    candidate.update(canonical)
    # Do not fail open here. The route's outer guard returns an empty partial
    # response if the canonical finalizer is unavailable or fails.
    return _strict_project_row(schema_keys, candidate)


def _to_number(value: Any) -> float:
    if value is None:
        return float("-inf")
    if isinstance(value, bool):
        return float(int(value))
    if isinstance(value, (int, float)):
        try:
            f = float(value)
            return f if math.isfinite(f) else float("-inf")
        except Exception:
            return float("-inf")
    s = _strip(value)
    if not s:
        return float("-inf")
    s = s.replace("%", "").replace(",", "")
    try:
        f = float(s)
        return f if math.isfinite(f) else float("-inf")
    except Exception:
        return float("-inf")


def _top10_sort_key(row: Mapping[str, Any]) -> Tuple[float, ...]:
    return (
        _to_number(row.get("overall_score")),
        _to_number(row.get("opportunity_score")),
        _to_number(row.get("expected_roi_3m")),
        _to_number(row.get("expected_roi_1m")),
        _to_number(row.get("forecast_confidence")),
        _to_number(row.get("confidence_score")),
        _to_number(row.get("value_score")),
        _to_number(row.get("quality_score")),
        _to_number(row.get("momentum_score")),
        _to_number(row.get("growth_score")),
        _to_number(row.get("current_price")),
    )


def _top10_selection_reason(row: Mapping[str, Any]) -> str:
    parts: List[str] = []
    labels = (
        ("overall_score", "Overall"),
        ("opportunity_score", "Opportunity"),
        ("expected_roi_3m", "Exp ROI 3M"),
        ("forecast_confidence", "Forecast Conf"),
        ("confidence_score", "Confidence"),
        ("recommendation", "Reco"),
    )
    for key, label in labels:
        value = row.get(key)
        if value in (None, "", [], {}, ()):
            continue
        parts.append(f"{label} {round(value, 2) if isinstance(value, float) else value}")
        if len(parts) >= 3:
            break
    return " | ".join(parts) if parts else "Top10 fallback selection based on strongest available composite signals."


def _top10_criteria_snapshot(row: Mapping[str, Any]) -> str:
    snapshot = {}
    for key in (
        "overall_score", "opportunity_score", "expected_roi_1m", "expected_roi_3m", "expected_roi_12m",
        "forecast_confidence", "confidence_score", "risk_bucket", "recommendation", "symbol",
    ):
        value = row.get(key)
        if value not in (None, "", [], {}, ()):
            snapshot[key] = _json_safe(value)
    try:
        return json.dumps(snapshot, ensure_ascii=False, sort_keys=True)
    except Exception:
        return str(snapshot)


def _ensure_top10_rows(rows: Sequence[Mapping[str, Any]], *, requested_symbols: Sequence[str], top_n: int, schema_keys: Sequence[str], schema_headers: Sequence[str]) -> List[Dict[str, Any]]:
    normalized_rows: List[Dict[str, Any]] = []
    for raw_row in rows or []:
        normalized = _normalize_to_schema_keys(schema_keys=schema_keys, schema_headers=schema_headers, raw=(raw_row or {}))
        normalized_rows.append(normalized)

    deduped: List[Dict[str, Any]] = []
    seen = set()
    for row in sorted(normalized_rows, key=_top10_sort_key, reverse=True):
        sym = _strip(row.get("symbol"))
        name = _strip(row.get("name"))
        key = sym or name or f"row_{len(deduped)+1}"
        if key in seen:
            continue
        seen.add(key)
        deduped.append(row)

    if requested_symbols:
        requested = {_strip(s): idx for idx, s in enumerate(requested_symbols) if _strip(s)}
        deduped.sort(
            key=lambda r: (
                0 if _strip(r.get("symbol")) in requested else 1,
                requested.get(_strip(r.get("symbol")), 10**6),
                -_top10_sort_key(r)[0], -_top10_sort_key(r)[1], -_top10_sort_key(r)[2],
                -_top10_sort_key(r)[3], -_top10_sort_key(r)[4], -_top10_sort_key(r)[5],
                -_top10_sort_key(r)[6], -_top10_sort_key(r)[7], -_top10_sort_key(r)[8],
                -_top10_sort_key(r)[9], -_top10_sort_key(r)[10],
            )
        )

    final_rows = deduped[: max(1, int(top_n))]
    for idx, row in enumerate(final_rows, start=1):
        row["top10_rank"] = idx
        if not _strip(row.get("selection_reason")):
            row["selection_reason"] = _top10_selection_reason(row)
        if not _strip(row.get("criteria_snapshot")):
            row["criteria_snapshot"] = _top10_criteria_snapshot(row)
    return final_rows


def _looks_like_symbol_token(x: Any) -> bool:
    s = _strip(x).upper()
    if not s or " " in s or len(s) > 24:
        return False
    return bool(re.fullmatch(r"[A-Z0-9\.\=\-\^:_/]{1,24}", s))


def _looks_like_explicit_row_dict(d: Any) -> bool:
    if not isinstance(d, Mapping) or not d:
        return False
    keyset = {str(k) for k in d.keys()}
    if keyset & {"symbol", "ticker", "code", "requested_symbol"}:
        return True
    if {"sheet", "header", "key"}.issubset(keyset):
        return True
    if {"section", "item"}.issubset(keyset):
        return True
    if {"top10_rank", "selection_reason"}.issubset(keyset):
        return True
    return False


def _is_meta_wrapper_key(key: Any) -> bool:
    s = _strip(key).lower()
    return s in {
        "status", "ok", "success", "error", "detail", "message", "meta", "request_id", "requestid",
        "version", "count", "total", "returned", "page", "sheet", "sheet_name", "sheetname",
        "page_name", "pagename", "route_family", "schema_source", "engine_source", "duration_ms",
        "duration", "elapsed_ms", "elapsed",
    }


def _page_aliases(page: str) -> List[str]:
    raw = _strip(page)
    if not raw:
        return []
    variants = {
        raw,
        raw.lower(),
        raw.upper(),
        raw.replace(" ", "_"),
        raw.replace("_", " "),
        raw.replace("-", "_"),
        raw.replace("_", "-"),
        raw.replace(" ", ""),
        raw.replace("_", "").lower(),
        raw.replace("-", "").lower(),
    }
    return [v for v in variants if v]


def _extract_contract_from_payload(payload: Any, depth: int = 0) -> Tuple[List[str], List[str]]:
    if payload is None or depth > 8:
        return [], []
    if isinstance(payload, Mapping):
        headers: List[str] = []
        keys: List[str] = []
        for h_name in ("headers", "display_headers", "sheet_headers", "column_headers"):
            hv = payload.get(h_name)
            if isinstance(hv, list):
                headers = [_strip(x) for x in hv if _strip(x)]
                if headers:
                    break
        for k_name in ("keys", "columns", "fields"):
            kv = payload.get(k_name)
            if isinstance(kv, list):
                keys = [_strip(x) for x in kv if _strip(x)]
                if keys:
                    break
        if headers or keys:
            return _complete_schema_contract(headers, keys)
        for nested_name in ("schema", "spec", "payload", "result", "response", "output", "data"):
            nested = payload.get(nested_name)
            if isinstance(nested, Mapping):
                hh, kk = _extract_contract_from_payload(nested, depth + 1)
                if hh or kk:
                    return hh, kk
        for v in payload.values():
            if isinstance(v, Mapping):
                hh, kk = _extract_contract_from_payload(v, depth + 1)
                if hh or kk:
                    return hh, kk
    return [], []


# [V6-RECEIPT] opted-in requests only: while set, each extraction step that returns rows records the object
# each row was made from (None for a row it synthesizes), so the receipt binds exactly the rows extracted,
# from the one read the extraction made. Unset (None) for every other request: nothing is recorded.
_RC_EXTRACT_SOURCES: "contextvars.ContextVar[Optional[List[Any]]]" = contextvars.ContextVar(
    "tfb_receipt_extract_sources", default=None)


_RC_RECORD_FAILED = object()
_RC_UNREADABLE_SOURCE = getattr(_producer_receipt, "UNREADABLE_SOURCE", None) or object()
_RC_SYMBOL_INSERTED = getattr(_producer_receipt, "SymbolInserted", None)
# the recording's slots: [sources of the returned rows (or _RC_RECORD_FAILED), ambiguous symbols of the symbol
# map the rows came from]
_RC_SOURCES, _RC_MAP_AMBIGUOUS = 0, 1


def _rc_new_recording() -> List[Any]:
    return [None, set()]


def _rc_note_sources(sources: List[Any]) -> None:
    """[V6-RECEIPT] The sources of the rows this extraction step returns (the last step that returns rows is
    the one whose rows the extraction returns)."""
    holder = _RC_EXTRACT_SOURCES.get()
    if holder is not None and holder[_RC_SOURCES] is not _RC_RECORD_FAILED:
        holder[_RC_SOURCES] = sources
        holder[_RC_MAP_AMBIGUOUS] = set()


def _rc_failed() -> None:
    """[V6-RECEIPT] The recording failed: the receipt cannot verify (the extraction itself is unchanged)."""
    try:
        holder = _RC_EXTRACT_SOURCES.get()
        if holder is not None:
            holder[_RC_SOURCES] = _RC_RECORD_FAILED
            return
    except Exception:
        pass
    try:
        _producer_receipt.poison()
    except Exception:
        pass


def _rc_active() -> bool:
    """[V6-RECEIPT] Whether this extraction is recorded (an opted-in request); never raises: a failure to tell
    poisons the receipt and the extraction takes the default path."""
    try:
        return _RC_EXTRACT_SOURCES.get() is not None
    except Exception:
        _rc_failed()
        return False


def _rc_symbol_absent(row: Any) -> bool:
    """[V6-RECEIPT] Whether an extracted copy has no symbol field at all (its keys all exact text, so the lookup
    runs no application code); never raises (a failure marks the recording failed)."""
    try:
        return bool(_producer_receipt._text_keys(row) and "symbol" not in row)
    except Exception:
        _rc_failed()
        return False


def _rc_map_source(map_sources: List[Any], source: Any, inserted: bool, absent: bool) -> bool:
    """[V6-RECEIPT] One symbol-map row's source, recorded only during an opted-in extraction: the source of a
    copy; SymbolInserted(source) when this step inserted the symbol into a plain-dict copy that had no symbol
    field; otherwise, for an inserted symbol, a source that supplies nothing. A failure marks the recording
    failed and stops recording (False); the extraction is unchanged."""
    try:
        if not inserted:
            map_sources.append(source)
        elif type(source) is dict and absent and _RC_SYMBOL_INSERTED is not None:
            map_sources.append(_RC_SYMBOL_INSERTED(source))
        else:
            map_sources.append(_RC_UNREADABLE_SOURCE)
        return True
    except Exception:
        _rc_failed()
        return False


def _rc_record(sources: List[Any], keyed: Optional[Tuple[List[Any], List[Dict[str, Any]]]] = None) -> None:
    """[V6-RECEIPT] Record sources without ever affecting the extraction: a failure marks the recording failed
    (the receipt then cannot verify) and the extraction goes on unchanged. `keyed`: a symbol map's keys and the
    rows extracted from it, in the same pass; every symbol a key and its row (or two keys) name differently is
    ambiguous (decided here, so the receipt never reads the payload again)."""
    try:
        if _rc_active():
            _rc_note_sources(sources)
            if keyed is not None:
                # decided on the pairs as read: no mapping is built from them, so no key is hashed again
                found = _producer_receipt.ambiguous_pairs(zip(keyed[0], keyed[1]))
                holder = _RC_EXTRACT_SOURCES.get()
                if found and holder is not None and holder[_RC_SOURCES] is not _RC_RECORD_FAILED:
                    holder[_RC_MAP_AMBIGUOUS] = set(found)
    except Exception:
        _rc_failed()


def _rows_from_index_map(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    if not payload or not all(str(k).isdigit() for k in payload.keys()):
        return []
    out: List[Dict[str, Any]] = []
    sources: List[Any] = []
    for k in sorted(payload.keys(), key=lambda x: int(str(x))):
        v = payload[k]
        if isinstance(v, Mapping):
            out.append(dict(v))
            sources.append(v)
        else:
            s = _strip(v)
            if s:
                out.append({"symbol": s})
                sources.append(None)
    if out:
        _rc_record(sources)
    return out


def _rows_from_matrix(rows_matrix: Any, cols: Sequence[str]) -> List[Dict[str, Any]]:
    if not isinstance(rows_matrix, list) or not cols:
        return []
    keys = [_strip(c) for c in cols if _strip(c)]
    if not keys:
        return []
    out: List[Dict[str, Any]] = []
    for row in rows_matrix:
        if not isinstance(row, (list, tuple)):
            continue
        vals = list(row)
        out.append({keys[i]: (vals[i] if i < len(vals) else None) for i in range(len(keys))})
    return out


def _extract_rows_like(payload: Any, depth: int = 0, page: str = "") -> List[Dict[str, Any]]:
    if payload is None or depth > 8:
        return []
    if isinstance(payload, list):
        if not payload:
            return []
        if all(isinstance(x, dict) for x in payload):
            if not _rc_active():
                return [_to_plain_dict(r) for r in payload]
            converted: List[Dict[str, Any]] = []
            read: List[Any] = []
            for r in payload:               # one pass, each row converted as it is yielded (as above)
                converted.append(_to_plain_dict(r))
                read.append(r)
            _rc_record(read)
            return converted
        if payload and isinstance(payload[0], (list, tuple)):
            return []
        out: List[Dict[str, Any]] = []
        for item in payload:
            s = _strip(item)
            if s:
                out.append({"symbol": s})
        if out:
            _rc_record([None] * len(out))
        return out
    if not isinstance(payload, Mapping):
        d = _to_plain_dict(payload)
        if _looks_like_explicit_row_dict(d):
            _rc_record([payload])
            return [d]
        return []
    if _looks_like_explicit_row_dict(payload):
        _rc_record([payload])
        return [dict(payload)]

    index_rows = _rows_from_index_map(payload)
    if index_rows:
        return index_rows

    maybe_symbol_map = True
    rows_from_symbol_map: List[Dict[str, Any]] = []
    map_sources: List[Any] = []
    map_keys: List[Any] = []
    _rc_on = _rc_active()       # [V6-RECEIPT] never raises; False for every request that is not opted in
    for k, v in payload.items():
        if _is_meta_wrapper_key(k):
            continue
        if not isinstance(v, Mapping) or not _looks_like_symbol_token(k):
            maybe_symbol_map = False
            break
        row = dict(v)
        inserted = not row.get("symbol")
        # [V6-RECEIPT] opted-in requests only: whether the copy genuinely had no symbol field, decided on the
        # copy itself right before the insertion (never on the source later)
        absent = _rc_symbol_absent(row) if _rc_on and inserted else False
        if inserted:
            row["symbol"] = _strip(k)
        rows_from_symbol_map.append(row)
        if _rc_on:
            _rc_on = _rc_map_source(map_sources, v, inserted, absent)
        map_keys.append(k)
    if maybe_symbol_map and rows_from_symbol_map:
        _rc_record(map_sources, (map_keys, rows_from_symbol_map))
        return rows_from_symbol_map

    if page:
        for alias in _page_aliases(page):
            nested = payload.get(alias)
            if isinstance(nested, (Mapping, list)):
                rows = _extract_rows_like(nested, depth + 1, page=page)
                if rows:
                    return rows

    for name in (
        "row_objects", "rowObjects", "rows", "data", "items", "records", "quotes", "recommendations",
        "results", "sheet_rows", "sheetRows", "page_rows", "pageRows", "sheet_payload", "sheetPayload",
        "sheet_result", "sheetResult", "dataset", "value", "content", "body", "payload", "result",
        "response", "output",
    ):
        value = payload.get(name)
        if isinstance(value, (list, Mapping)):
            rows = _extract_rows_like(value, depth + 1, page=page)
            if rows:
                return rows

    non_meta_children = [(k, v) for k, v in payload.items() if not _is_meta_wrapper_key(k) and isinstance(v, (Mapping, list))]
    if len(non_meta_children) == 1:
        rows = _extract_rows_like(non_meta_children[0][1], depth + 1, page=page)
        if rows:
            return rows
    for _, child in non_meta_children:
        rows = _extract_rows_like(child, depth + 1, page=page)
        if rows:
            return rows
    return []


def _extract_matrix_like(payload: Any, depth: int = 0, page: str = "") -> Optional[List[List[Any]]]:
    if payload is None or depth > 8:
        return None
    if isinstance(payload, dict):
        for name in ("rows_matrix", "matrix", "values"):
            value = payload.get(name)
            if isinstance(value, list):
                return [list(r) if isinstance(r, (list, tuple)) else [r] for r in value]
        rows_value = payload.get("rows")
        if isinstance(rows_value, list) and rows_value and isinstance(rows_value[0], (list, tuple)):
            return [list(r) if isinstance(r, (list, tuple)) else [r] for r in rows_value]
        if page:
            for alias in _page_aliases(page):
                nested = payload.get(alias)
                if isinstance(nested, Mapping):
                    mx = _extract_matrix_like(nested, depth + 1, page=page)
                    if mx is not None:
                        return mx
        for name in ("data", "payload", "result", "response", "output", "content", "body", "value", "dataset", "sheet_rows", "page_rows"):
            nested = payload.get(name)
            if isinstance(nested, dict):
                mx = _extract_matrix_like(nested, depth + 1, page=page)
                if mx is not None:
                    return mx
            if isinstance(nested, list) and nested and isinstance(nested[0], (list, tuple)):
                return [list(r) if isinstance(r, (list, tuple)) else [r] for r in nested]
        non_meta_children = [v for k, v in payload.items() if not _is_meta_wrapper_key(k) and isinstance(v, Mapping)]
        if len(non_meta_children) == 1:
            mx = _extract_matrix_like(non_meta_children[0], depth + 1, page=page)
            if mx is not None:
                return mx
    return None


def _extract_status_error(payload: Any) -> Tuple[str, Optional[str], Dict[str, Any]]:
    if not isinstance(payload, dict):
        return "success", None, {}
    status_out = _strip(payload.get("status")) or "success"
    error_out = payload.get("error") or payload.get("detail") or payload.get("message")
    meta_out = payload.get("meta") if isinstance(payload.get("meta"), dict) else {}
    return status_out, (str(error_out) if error_out is not None else None), meta_out


def _payload_has_real_rows(payload: Any, page: str = "") -> bool:
    return bool(_extract_rows_like(payload, page=page) or _extract_matrix_like(payload, page=page))


def _row_data_density(row: Mapping[str, Any]) -> int:
    """v4.1.2: Count meaningful (non-empty, non-zero, non-placeholder) fields."""
    if not isinstance(row, Mapping):
        return 0
    count = 0
    for k, v in row.items():
        ks = str(k).lower()
        if ks.startswith("_") or ks in {"warnings", "data_provider", "last_updated_utc", "last_updated_riyadh"}:
            continue
        if v in (None, "", [], {}, ()):
            continue
        if isinstance(v, str) and v.strip().lower() in {"placeholder", "n/a", "na", "-", "--", "none", "null"}:
            continue
        count += 1
    return count


def _payload_quality_score(payload: Any, page: str = "") -> int:
    if payload is None:
        return -100
    if isinstance(payload, list):
        return 100 + min(25, len(payload))
    if not isinstance(payload, Mapping):
        return 0
    score = 0
    rows_like = _extract_rows_like(payload, page=page)
    matrix_like = _extract_matrix_like(payload, page=page)
    headers_like, keys_like = _extract_contract_from_payload(payload)
    if rows_like:
        score += 100 + min(25, len(rows_like))
        sampled = rows_like[: min(8, len(rows_like))]
        avg_density = sum(_row_data_density(r) for r in sampled) / max(1, len(sampled))
        if avg_density < 5:
            score -= 60
        elif avg_density < 12:
            score -= 25
        elif avg_density >= 25:
            score += 15
    if matrix_like:
        score += 85 + min(15, len(matrix_like))
    if headers_like:
        score += 8
    if keys_like:
        score += 8
    if page == _TOP10_PAGE and rows_like:
        for field in _TOP10_REQUIRED_FIELDS:
            if any(isinstance(r, Mapping) and r.get(field) not in (None, "", [], {}) for r in rows_like):
                score += 10
    status_out, error_out, _ = _extract_status_error(payload)
    status_lc = _strip(status_out).lower()
    if status_lc == "success":
        score += 4
    elif status_lc in {"warn", "partial"}:
        score += 2
    elif status_lc in {"error", "failed", "fail"}:
        score -= 4
    if _strip(error_out):
        score -= 6
    return score


def _project_row(keys: Sequence[str], row: Dict[str, Any]) -> Dict[str, Any]:
    return {str(k): _json_safe(row.get(k)) for k in keys}


# v4.9.0 [COMPACT-SHAPE]: the one opt-in compact response shape.
RESPONSE_SHAPE_COMPACT = "market-objects.v1"


def _requested_response_shape(request: Any, body: Any) -> str:
    """The response_shape a caller asked for ('' when none): the query string first, then the POST body."""
    value: Any = ""
    try:
        value = request.query_params.get("response_shape") or ""
    except Exception:
        value = ""
    if not value and isinstance(body, Mapping):
        value = body.get("response_shape") or ""
    return str(value or "").strip().lower()


def _without_response_shape(body: Any) -> Any:
    """The body as served before v4.9.0: the response_shape key taken out (a copy; the caller's dict is untouched)."""
    if isinstance(body, Mapping) and "response_shape" in body:
        return {k: v for k, v in body.items() if k != "response_shape"}
    return body


def _compact_market_objects(envelope: Mapping[str, Any]) -> Dict[str, Any]:
    """market-objects.v1: one contract and one list of row objects, cut from a finished legacy envelope."""
    env = dict(envelope or {})
    keys = [str(k) for k in (env.get("keys") or [])]
    headers = [str(h) for h in (env.get("headers") or [])]
    rows = [r for r in (env.get("row_objects") or []) if isinstance(r, Mapping)]
    source_meta = env.get("meta")
    projecting = False
    if _producer_receipt is not None:
        try:
            # [V6-RECEIPT] a declined request is the legacy one from here on: nothing more is withheld
            projecting = bool(_producer_receipt.projecting()) and not _producer_receipt.declined()
            if projecting:
                # [V6-RECEIPT] the projection as published, keys as they are (not a delivered exact-text copy), so the
                # assignment below compares and merges exactly as the legacy request's does
                source_meta = _producer_receipt.compaction_source(source_meta)
        except Exception:
            projecting = False
    meta = dict(source_meta or {})
    meta["response_shape"] = RESPONSE_SHAPE_COMPACT
    if projecting:
        # [V6-RECEIPT] the completed compact meta is withheld as the envelope's was (withhold_reserved)
        removed, clean = 0, True
        try:
            meta, removed, clean = _producer_receipt.withhold_reserved(meta)
        except Exception:
            removed, clean = 0, False
        try:
            if clean:
                _producer_receipt.note_fresh_meta(meta, removed)    # built for this response; its history is known
            else:
                _receipt_poison(None)
                _producer_receipt.note_declined()
        except Exception:
            pass
    return {
        "response_shape": RESPONSE_SHAPE_COMPACT,
        "status": env.get("status"),
        "request_id": env.get("request_id"),
        "version": env.get("version"),
        "page": env.get("page"),
        "route_family": env.get("route_family"),
        "contract": {"keys": keys, "headers": headers, "count": len(keys)},
        "rows": [{k: r.get(k) for k in keys} for r in rows],
        "count": len(rows),
        "detail": env.get("detail", ""),
        "error": env.get("error"),
        "meta": meta,
    }


def _payload_envelope(*, page: str, route_family: str, headers: Sequence[str], keys: Sequence[str], row_objects: Sequence[Mapping[str, Any]], include_matrix: bool, request_id: str, started_at: float, mode: str, status_out: str, error_out: Optional[str], meta: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    hdrs = list(headers or [])
    ks = list(keys or [])
    # v4.8.0 [ROUTE-COHERENCE]: judge/clear on the ORIGINAL row dicts BEFORE
    # projection, so rows / matrix / display all agree. May raise HTTP 409
    # (RC-3) — the impl wrapper's `except HTTPException: raise` propagates it.
    _rc_meta = _apply_route_coherence(page, row_objects or [], request_id)
    rows_dict = [_strip_internal_fields(_project_row(ks, dict(r))) for r in (row_objects or [])]
    if page == _TOP10_PAGE:
        for idx, row in enumerate(rows_dict, start=1):
            row.setdefault("top10_rank", idx)
            row.setdefault("selection_reason", "Selected by analysis_sheet_rows.")
            row.setdefault("criteria_snapshot", "{}")
    matrix = _rows_to_matrix(rows_dict, ks) if include_matrix else []
    display_rows = [{hdrs[i]: _json_safe(row.get(ks[i])) for i in range(len(ks))} for row in rows_dict]
    meta_block = {
        "duration_ms": round((time.time() - started_at) * 1000.0, 3),
        "mode": mode,
        "count": len(rows_dict),
        "row_object_count": len(rows_dict),
        "matrix_row_count": len(matrix),
        **({"route_coherence": _rc_meta} if _rc_meta is not None else {}),
        **(meta or {}),
    }
    # [V6-RECEIPT] an opted-in request (its projection scope open in this task): the meta's own JSON projection
    # below leaves out every entry whose published key text names a reserved receipt field, so none reaches the
    # receipt or the client. A legacy request: exactly as before.
    projecting = False
    if _producer_receipt is not None:
        try:
            projecting = bool(_producer_receipt.projecting())
        except Exception:
            projecting = False
    body = {
        "status": status_out,
        "page": page,
        "sheet": page,
        "sheet_name": page,
        "route_family": route_family,
        "headers": hdrs,
        "display_headers": hdrs,
        "sheet_headers": hdrs,
        "column_headers": hdrs,
        "keys": ks,
        "columns": ks,
        "fields": ks,
        "rows": matrix,
        "rows_matrix": matrix,
        "matrix": matrix,
        "row_objects": rows_dict,
        "items": rows_dict,
        "records": rows_dict,
        "data": rows_dict,
        "quotes": rows_dict,
        "display_row_objects": display_rows,
        "display_items": display_rows,
        "display_records": display_rows,
        "rows_dict_display": display_rows,
        "count": len(rows_dict),
        "detail": error_out or "",
        "error": error_out,
        "version": ANALYSIS_SHEET_ROWS_VERSION,
        "request_id": request_id,
    }
    if not projecting:
        body["meta"] = meta_block
        return _json_safe(body)
    envelope = _json_safe(body)
    # The legacy projection of the meta, step for step, in order and into one dict (one str() per key, the value
    # projected, the published key inserted), so every key comparison and merge is exactly the legacy one. Then
    # the entries whose surviving key names a reserved receipt field (compared locally with str's own comparison)
    # are withheld from delivery without calling any application key method again.
    projected: Dict[str, Any] = {}
    for key, value in meta_block.items():
        published = str(key)
        projected[published] = _json_safe(value)
    # Withheld without calling any application key method again (one bounded pass; no lookup on such a key).
    removed, clean = 0, True
    origin = projected
    try:
        projected, removed, clean = _producer_receipt.withhold_reserved(projected)
    except Exception:
        removed, clean = 0, False
    if projected is not origin:
        try:
            _producer_receipt.note_origin(origin, projected)    # the compact shape writes into the projection
        except Exception:
            pass
    if not clean:
        # The metadata cannot be withheld safely: the request declines (final). Its response is delivered exactly as
        # the legacy request delivers it, with no producer field and the declined:meta status header.
        _receipt_poison(None)
        try:
            _producer_receipt.note_declined()
        except Exception:
            pass
    envelope["meta"] = projected
    try:
        _producer_receipt.note_fresh_meta(projected, removed)    # built for this response; its history is known
    except Exception:
        pass
    return envelope


# v4.3.1 [FIX-5]: explicit list of upstream meta keys to preserve from
# advanced_analysis v4.3.4 and investment_advisor v2.15.0 responses. We
# preserve them in _normalize_external_payload so the diagnostic chain
# stays visible end-to-end.
_UPSTREAM_DIAGNOSTIC_META_KEYS: Tuple[str, ...] = (
    "upstream_call_outcome",
    "upstream_call_summary",
    "upstream_call_status",
    "upstream_status",
    "upstream_error",
    "upstream_error_class",
    "engine_payload_diagnostic",
    "bridge_call_outcome",
    "bridge_call_summary",
    "bridge_error",
    "bridge_error_class",
    "bridge_source_module",
    "bridge_callable",
    "engine_method_used",
    "engine_method_summary",
    "engine_source",
)


def _normalize_external_payload(*, external_payload: Mapping[str, Any], page: str, headers: Sequence[str], keys: Sequence[str], include_matrix: bool, request_id: str, started_at: float, mode: str, route_family: str, meta_extra: Optional[Dict[str, Any]] = None, limit: int = 2000, offset: int = 0, top_n: int = 2000, requested_symbols: Optional[Sequence[str]] = None) -> Dict[str, Any]:
    ext = dict(external_payload or {})
    payload_headers, payload_keys = _extract_contract_from_payload(ext)
    hdrs = list(headers or payload_headers or [])
    ks = list(keys or payload_keys or [])

    if page == _TOP10_PAGE:
        # v4.5.1 FIX: do NOT clamp to the hardcoded 93-col width here either
        # (this is the path that actually shapes the emitted payload). The
        # caller passes the registry-resolved 118-col contract; ensure the three
        # Top10 special fields exist, then pad to the registry-derived
        # expected length rather than the stale 93. (See header WHY v4.5.1.)
        for _f in _TOP10_REQUIRED_FIELDS:
            if _f not in ks:
                ks.append(_f)
                hdrs.append(_TOP10_REQUIRED_HEADERS[_f])
        hdrs, ks = _pad_contract(hdrs, ks, _expected_len(page))
    else:
        hdrs, ks = _pad_contract(hdrs, ks, _expected_len(page))

    # [V6-RECEIPT] opted-in requests only: the extraction records, in its one pass, the object each row came
    # from and the ambiguity of the symbol map it read; then the rows as received, before the projection drops
    # their aliases (ambiguity, and whether a served row supplied them). The receipt never reads the payload.
    _rc_dup = _receipt_attempt_collector()
    _rc_sources: Optional[List[Any]] = None
    _rc_token = None
    if _rc_dup is not None:
        _rc_sources = _receipt_guard(_rc_dup, _rc_new_recording)
        if _rc_sources is None:
            _rc_sources = [_RC_RECORD_FAILED, set()]   # initialization failed: poisoned by the guard
        else:
            _rc_token = _receipt_guard(_rc_dup, _RC_EXTRACT_SOURCES.set, _rc_sources)
            if _rc_token is None:
                _rc_sources[_RC_SOURCES] = _RC_RECORD_FAILED
    try:
        rows = _extract_rows_like(ext, page=page)
    finally:
        if _rc_token is not None:
            _receipt_guard(_rc_dup, _RC_EXTRACT_SOURCES.reset, _rc_token)
    matrix = _extract_matrix_like(ext, page=page)
    if not rows and matrix:
        rows = _rows_from_matrix(matrix, ks)
        if _rc_sources is not None and _rc_sources[_RC_SOURCES] is not _RC_RECORD_FAILED:
            _rc_sources = [None, set()]        # rows built from a matrix: bound by their own content
    if _rc_dup is not None:
        _receipt_guard(_rc_dup, _receipt_mark_recorded_maps, _rc_dup, _rc_sources)
        _receipt_guard(_rc_dup, _receipt_mark_duplicates, _rc_dup, rows)
        _receipt_guard(_rc_dup, _receipt_check_supply, _rc_dup, _rc_sources, rows,
                       (meta_extra or {}).get("best_source") if isinstance(meta_extra, Mapping) else None)

    normalized_rows = [_normalize_to_schema_keys(schema_keys=ks, schema_headers=hdrs, raw=(r or {})) for r in rows]
    if page == _TOP10_PAGE:
        normalized_rows = _ensure_top10_rows(normalized_rows, requested_symbols=requested_symbols or [], top_n=top_n, schema_keys=ks, schema_headers=hdrs)

    # v4.5.0 [GLOBAL-DEDUP]: collapse duplicate-symbol rows over the FULL page,
    # keeping the freshest copy of each symbol, BEFORE the rank pass (so a symbol
    # is never ranked twice) and BEFORE the slice. The engine de-dupes only
    # within each upstream batch, so cross-batch duplicates (typically a stale
    # cached row + a fresh fetch) only collapse here. No-op off market pages or
    # when TFB_ANALYSIS_GLOBAL_DEDUP is disabled. When it drops a row it logs one
    # INFO line so the upstream anomaly is visible without a sheet diff.
    if _rc_dup is not None:      # [V6-RECEIPT] the projected identity again, before the de-duplication and slice
        _receipt_guard(_rc_dup, _receipt_mark_duplicates, _rc_dup, normalized_rows)
    _deduped_n = _apply_global_symbol_dedup(normalized_rows, page)
    if _deduped_n:
        try:
            logger.info(
                "[analysis_sheet_rows v%s] GLOBAL-DEDUP page=%r dropped=%d duplicate-symbol row(s)",
                ANALYSIS_SHEET_ROWS_VERSION, page, _deduped_n,
            )
        except Exception:
            pass

    # v4.4.0 [GLOBAL-RANK]: authoritative page-wide Rank (Overall) over the FULL
    # page, BEFORE the limit/offset slice -- so the whole page is ranked as one
    # cross-section instead of per upstream batch. No-op off market pages or
    # when TFB_ANALYSIS_GLOBAL_RANK is disabled.
    _ranked_n = _apply_global_rank_overall(normalized_rows, page)
    if _analysis_sheet_rows_debug_enabled() and _ranked_n:
        try:
            logger.debug(
                "[analysis_sheet_rows v%s] GLOBAL-RANK page=%r ranked=%d of %d rows",
                ANALYSIS_SHEET_ROWS_VERSION, page, _ranked_n, len(normalized_rows),
            )
        except Exception:
            pass

    normalized_rows = _slice(normalized_rows, limit=limit, offset=offset)
    status_out, error_out, ext_meta = _extract_status_error(ext)

    # v4.3.1 [FIX-5]: explicitly preserve upstream diagnostic keys.
    # `dict(ext_meta or {})` already copied them, but being explicit makes
    # the contract visible and survives any future refactor of meta merging.
    final_meta = dict(ext_meta or {})
    if isinstance(meta_extra, Mapping):
        final_meta.update(meta_extra)
    final_meta["source_route_family"] = _strip(ext.get("route_family")) or None
    final_meta.setdefault("dispatch", "external_proxy")

    effective_status = (status_out or "").lower()
    if effective_status == "warn":
        effective_status = "success" if normalized_rows else "warn"
    elif not effective_status:
        effective_status = "success" if normalized_rows else "partial"
    return _payload_envelope(
        page=page,
        route_family=route_family,
        headers=hdrs,
        keys=ks,
        row_objects=normalized_rows,
        include_matrix=include_matrix,
        request_id=request_id,
        started_at=started_at,
        mode=mode,
        status_out=effective_status,
        error_out=error_out,
        meta=final_meta,
    )


def _placeholder_value_for_key(page: str, key: str, symbol: str, row_index: int) -> Any:
    """v4.1.2: Conservative placeholder — no fake numerics."""
    kk = _normalize_key_name(key)

    # IDENTITY columns — safe to populate
    if kk in {"symbol", "ticker"}:
        return symbol
    if kk == "name":
        return symbol
    if kk == "asset_class":
        if symbol.endswith("=F"):
            return "Commodity"
        if symbol.endswith("=X"):
            return "FX"
        if page == "Mutual_Funds":
            return "Fund"
        return "Equity"
    if kk == "exchange":
        if symbol.endswith(".SR"):
            return "Tadawul"
        if symbol.endswith("=F"):
            return "Futures"
        if symbol.endswith("=X"):
            return "FX"
        return "NASDAQ/NYSE"
    if kk == "currency":
        if symbol.endswith(".SR"):
            return "SAR"
        if symbol.endswith("=X") and len(symbol) >= 8:
            pair = symbol.rstrip("=X")
            if len(pair) >= 6:
                return pair[3:6]
        return "USD"
    if kk == "country":
        if symbol.endswith(".SR"):
            return "Saudi Arabia"
        if symbol.endswith("=F") or symbol.endswith("=X"):
            return "Global"
        return "USA"

    # PROVENANCE
    if kk == "data_provider":
        return "placeholder_no_live_data"
    if kk in {"last_updated_utc", "last_updated_riyadh"}:
        return datetime.utcnow().isoformat()
    if kk == "warnings":
        return "Placeholder fallback — no live data available for this symbol"

    # TOP10 metadata
    if kk == "top10_rank":
        return row_index
    if kk == "selection_reason":
        return "Placeholder — upstream returned no usable rows; no real ranking applied"
    if kk == "criteria_snapshot":
        return json.dumps({"symbol": symbol, "row_index": row_index, "source": "placeholder_no_live_data"}, ensure_ascii=False)

    # CATEGORICAL — leave empty rather than fake
    if kk in {"sector", "industry"}:
        return None
    if kk in {"recommendation", "recommendation_reason"}:
        return None
    if kk in {"risk_bucket", "confidence_bucket"}:
        return None
    if kk in {"invest_period_label"}:
        return None

    # NOTES (Data_Dictionary)
    if kk == "notes":
        return "Placeholder fallback row"

    # ALL OTHER FIELDS — return None instead of fabricating values.
    return None


def _build_placeholder_rows(*, page: str, keys: Sequence[str], requested_symbols: Sequence[str], limit: int, offset: int) -> List[Dict[str, Any]]:
    symbols = [_normalize_symbol_token(x) for x in requested_symbols if _normalize_symbol_token(x)]
    if not symbols:
        symbols = [_normalize_symbol_token(x) for x in EMERGENCY_PAGE_SYMBOLS.get(page, []) if _normalize_symbol_token(x)]
    symbols = symbols[offset : offset + limit] if (offset or len(symbols) > limit) else symbols[:limit]
    rows: List[Dict[str, Any]] = []
    for idx, sym in enumerate(symbols, start=offset + 1):
        row = {str(k): _placeholder_value_for_key(page, str(k), sym, idx) for k in keys}
        if "warnings" in row and not row.get("warnings"):
            row["warnings"] = "Placeholder fallback — no live data available for this symbol"
        rows.append(row)
    if page == _TOP10_PAGE:
        for idx, row in enumerate(rows, start=offset + 1):
            row["top10_rank"] = idx
            row.setdefault("selection_reason", "Placeholder — upstream returned no usable rows; no real ranking applied")
            row.setdefault("criteria_snapshot", "{}")
    return rows


def _build_dictionary_fallback_rows(*, page: str, headers: Sequence[str], keys: Sequence[str], limit: int, offset: int) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for idx, (header, key) in enumerate(zip(headers, keys), start=1):
        rows.append({
            "sheet": page,
            "group": "Core Contract",
            "header": header,
            "key": key,
            "dtype": "number" if any(token in key for token in ("price", "score", "roi", "qty", "value", "cap", "volume", "margin")) else "text",
            "fmt": "" if "score" not in key and "roi" not in key else "0.00",
            "required": key in {"sheet", "header", "key", "symbol", "name", "current_price"},
            "source": "analysis_sheet_rows.local_dictionary_fallback",
            "notes": f"Auto-generated fallback row {idx} from schema contract",
        })
    return _slice(rows, limit=limit, offset=offset)


def _build_insights_fallback_rows(*, requested_symbols: Sequence[str], limit: int, offset: int) -> List[Dict[str, Any]]:
    symbols = [_normalize_symbol_token(x) for x in requested_symbols if _normalize_symbol_token(x)]
    if not symbols:
        symbols = [_normalize_symbol_token(x) for x in EMERGENCY_PAGE_SYMBOLS.get(_INSIGHTS_PAGE, []) if _normalize_symbol_token(x)]
    stamp = datetime.utcnow().isoformat()
    rows: List[Dict[str, Any]] = [
        {
            "section": "Coverage",
            "item": "Requested symbols",
            "symbol": "",
            "metric": "count",
            "value": len(symbols),
            "notes": "Local insights fallback summary — no live engine data",
            "last_updated_riyadh": stamp,
        },
        {
            "section": "Coverage",
            "item": "Universe sample",
            "symbol": "",
            "metric": "symbols",
            "value": ", ".join(symbols[:5]),
            "notes": "Sample of the symbols used by fallback mode",
            "last_updated_riyadh": stamp,
        },
        {
            "section": "Status",
            "item": "Engine availability",
            "symbol": "",
            "metric": "warning",
            "value": "Engine returned no usable rows",
            "notes": "Live engine and upstream proxies all returned empty/error payloads",
            "last_updated_riyadh": stamp,
        },
    ]
    for idx, sym in enumerate(symbols[: max(1, limit + offset)], start=1):
        rows.append({
            "section": "Pending Analysis",
            "item": f"Symbol {idx}",
            "symbol": sym,
            "metric": "status",
            "value": "no_live_data",
            "notes": "Symbol is in the requested universe but the engine returned no live row for it",
            "last_updated_riyadh": stamp,
        })
    return _slice(rows, limit=limit, offset=offset)


def _build_nonempty_failsoft_rows(*, page: str, headers: Sequence[str], keys: Sequence[str], requested_symbols: Sequence[str], limit: int, offset: int, top_n: int) -> List[Dict[str, Any]]:
    if page == _DICTIONARY_PAGE:
        return _build_dictionary_fallback_rows(page=page, headers=headers, keys=keys, limit=limit, offset=offset)
    if page == _INSIGHTS_PAGE:
        return _build_insights_fallback_rows(requested_symbols=requested_symbols, limit=limit, offset=offset)
    if page == _TOP10_PAGE:
        rows = _build_placeholder_rows(page=page, keys=keys, requested_symbols=requested_symbols or EMERGENCY_PAGE_SYMBOLS.get(page, []), limit=max(limit, top_n), offset=0)
        rows = _ensure_top10_rows(rows, requested_symbols=requested_symbols, top_n=top_n, schema_keys=keys, schema_headers=headers)
        return _slice(rows, limit=limit, offset=offset)
    return _build_placeholder_rows(page=page, keys=keys, requested_symbols=requested_symbols or EMERGENCY_PAGE_SYMBOLS.get(page, []), limit=limit, offset=offset)


def _ordered_payload_candidates(page: str, root_payload: Optional[Dict[str, Any]], root_meta: Dict[str, Any], adv_payload: Optional[Dict[str, Any]], adv_meta: Dict[str, Any], adapter_payload: Optional[Dict[str, Any]], adapter_meta: Dict[str, Any]) -> List[Tuple[Optional[Dict[str, Any]], Dict[str, Any], str]]:
    mapping = {
        "root_proxy": (root_payload, root_meta, "root_proxy"),
        "advanced_proxy": (adv_payload, adv_meta, "advanced_proxy"),
        "adapter": (adapter_payload, adapter_meta, "adapter"),
    }
    if page == _TOP10_PAGE:
        order = ("root_proxy", "advanced_proxy", "adapter")
    elif page in {_INSIGHTS_PAGE, _DICTIONARY_PAGE}:
        order = ("root_proxy", "advanced_proxy", "adapter")
    else:
        order = ("root_proxy", "adapter", "advanced_proxy")
    return [mapping[name] for name in order]


# =============================================================================
# v4.3.1 [FIX-1] Engine binding cascade with source tracking
# =============================================================================
async def _get_engine(request: Request) -> Tuple[Optional[Any], str]:
    """v4.3.1 [FIX-1]: explicit engine binding with source tracking.

    v4.3.0 walked through bindings with a generic loop. v4.3.1 explicitly
    probes core.data_engine_v2 FIRST (the v5.51.0 engine with hardening),
    tracks the live binding in module-level CORE_ENGINE_SOURCE, and
    returns it via tuple. Surfaced via meta.engine_source on every
    response. Mirrors the pattern from advanced_analysis v4.3.1,
    enriched_quote v8.4.0, and investment_advisor v2.15.0.

    Cascade order (most-preferred first):
      1. request.app.state.engine|data_engine|quote_engine|cache_engine
      2. core.data_engine_v2.get_engine() — async factory
      3. core.data_engine_v2.get_engine_if_ready() — sync ready-check
      4. core.data_engine.get_engine() — legacy fallback (BUG INDICATOR)

    Returns: (engine, source_string) where source_string is the live
    binding identifier (also stored in module-level CORE_ENGINE_SOURCE).
    """
    global CORE_ENGINE_SOURCE

    # Path 1: app.state — instance shared across requests
    try:
        st = getattr(request.app, "state", None)
        if st is not None:
            for attr in ("engine", "data_engine", "quote_engine", "cache_engine"):
                value = getattr(st, attr, None)
                if value is not None:
                    src = "app.state." + attr
                    CORE_ENGINE_SOURCE = src
                    return value, src
    except Exception:
        pass

    # Path 2: core.data_engine_v2.get_engine() — preferred async factory
    try:
        mod = importlib.import_module("core.data_engine_v2")
        get_engine = getattr(mod, "get_engine", None)
        if callable(get_engine):
            eng = get_engine()
            eng = await _maybe_await(eng)
            if eng is not None:
                src = "core.data_engine_v2.get_engine().result"
                CORE_ENGINE_SOURCE = src
                return eng, src
    except Exception as v2_err:
        try:
            logger.info(
                "[analysis_sheet_rows v%s] core.data_engine_v2.get_engine() unavailable: %s: %s",
                ANALYSIS_SHEET_ROWS_VERSION, v2_err.__class__.__name__, v2_err,
            )
        except Exception:
            pass

    # Path 3: core.data_engine_v2.get_engine_if_ready() — sync ready-check
    try:
        mod = importlib.import_module("core.data_engine_v2")
        get_ready = getattr(mod, "get_engine_if_ready", None)
        if callable(get_ready):
            eng = get_ready()
            if eng is not None:
                src = "core.data_engine_v2.get_engine_if_ready().result"
                CORE_ENGINE_SOURCE = src
                return eng, src
    except Exception as ready_err:
        try:
            logger.info(
                "[analysis_sheet_rows v%s] core.data_engine_v2.get_engine_if_ready() unavailable: %s: %s",
                ANALYSIS_SHEET_ROWS_VERSION, ready_err.__class__.__name__, ready_err,
            )
        except Exception:
            pass

    # Path 4: legacy fallback — bug indicator if reached
    try:
        mod = importlib.import_module("core.data_engine")
        get_engine = getattr(mod, "get_engine", None)
        if callable(get_engine):
            eng = get_engine()
            eng = await _maybe_await(eng)
            if eng is not None:
                src = "core.data_engine.get_engine"
                CORE_ENGINE_SOURCE = src
                try:
                    logger.warning(
                        "[analysis_sheet_rows v%s] all v2 binding patterns failed; using legacy "
                        "core.data_engine (this loses v5.51.0 enrichment — investigate v2 exports)",
                        ANALYSIS_SHEET_ROWS_VERSION,
                    )
                except Exception:
                    pass
                return eng, src
    except Exception:
        pass

    CORE_ENGINE_SOURCE = "unavailable"
    return None, "unavailable"


async def _call_engine(fn: Any, *args: Any, **kwargs: Any) -> Any:
    return await _maybe_await(fn(*args, **kwargs))


def _receipt_poison(collector: Any = None) -> None:
    """[V6-RECEIPT] An instrumentation call failed: this request's receipt cannot verify (business unchanged)."""
    try:
        _producer_receipt.poison(collector)
    except Exception:  # pragma: no cover - poison() never raises
        pass


def _receipt_withdraw(session: Any, emergency: bool = False) -> None:
    """[V6-RECEIPT] A1 and A7 enforced directly, whatever the convenience hooks did: the session is no longer
    ready (no receipt can be built; an emergency fallback keeps only its status) and its collector is closed
    and emptied."""
    try:
        session.ready = False
    except Exception:
        pass
    if emergency:
        try:
            session.status = _producer_receipt.STATUS_EMERGENCY_FALLBACK
        except Exception:
            pass
    collector = getattr(session, "collector", None)
    if collector is None:
        return
    try:
        collector.closed = True
    except Exception:
        pass
    for name, empty in (("events", list), ("inputs", dict), ("outputs", dict), ("unreplayable", list),
                        ("errors", dict), ("_settle_index", dict), ("_runs", dict), ("_lineage", dict),
                        ("_choices", dict), ("discarded", set), ("discarded_symbols", set),
                        ("attempt_symbols", dict), ("failed_records", set), ("ambiguous", set),
                        ("_supplied", dict), ("_supplied_content", dict), ("unsupplied", set),
                        ("published_lineage", dict), ("_content_overflow", set), ("_call_serves", dict)):
        try:
            setattr(collector, name, empty())
        except Exception:
            pass
    for name in ("evidence_bytes", "packed_bytes", "_supplied_n"):
        try:
            setattr(collector, name, 0)
        except Exception:
            pass
    try:
        collector._supply_overflow = False
    except Exception:
        pass


def _receipt_unbind() -> None:
    """[V6-RECEIPT] No collector stays bound to this context (an activation or deactivation that failed)."""
    try:
        _producer_receipt._COLLECTOR.set(None)
    except Exception:
        pass


def _receipt_guard(collector: Any, fn: Any, *args: Any, **kwargs: Any) -> Any:
    """[V6-RECEIPT] One instrumentation call; its exception invalidates the evidence, never the response."""
    try:
        return fn(*args, **kwargs)
    except Exception:
        _receipt_poison(collector)
        return None


def _receipt_row_aliases(row: Any) -> set:
    """[V6-RECEIPT] Every symbol a row names, under any spelling of symbol, requested_symbol or ticker
    (case, underscores and spaces ignored in the field name), upper-cased; any mapping type."""
    return _producer_receipt.row_symbols(row)


def _receipt_symbol_forms(rows: Any, raw: Any = None) -> List[str]:
    """[V6-RECEIPT] The symbols a fetch result unambiguously supplied: a key whose row names only that symbol,
    that no other key of the result names in another case, and that occurs in one row of the raw result. A
    conflicting alias or any duplicate supplies nothing (never verifiable)."""
    counts: Dict[str, int] = {}
    for row in (_producer_receipt._plain_rows(raw) or ()):     # any other container type raises, unread
        for name in _receipt_row_aliases(row):
            counts[name] = counts.get(name, 0) + 1
    keys: Dict[str, int] = {}
    # dict's own entries (a subclass's overrides never run); any other mapping type raises, unread
    items = _producer_receipt._base_items(rows) if isinstance(rows, Mapping) else []
    # a key's name with the receipt's exact-type rule: a key of any other type is a marker (never converted),
    # which no requested symbol equals
    wants = [_producer_receipt._symbol_text(key) for key, _row in items]
    for want in wants:
        if want:
            keys[want] = keys.get(want, 0) + 1
    forms: List[str] = []
    for want, (_key, row) in zip(wants, items):
        if not want or want.startswith("<UNCHECKED") or keys.get(want, 0) > 1 or counts.get(want, 0) > 1:
            continue
        names = _receipt_row_aliases(row)
        if names and names != {want}:
            continue
        forms.append(want)
    return forms


def _receipt_mark_duplicates(collector: Any, rows: Any) -> None:
    """[V6-RECEIPT] Before a projection, slice or reduction can discard which row named what, an opted-in
    request records every ambiguous symbol (named by several rows, or a row naming several): whichever row is
    kept, no served evidence can be bound to it. Called only for an opted-in request, through _receipt_guard
    (a failure invalidates the evidence, never the rows)."""
    found = _producer_receipt.ambiguous_symbols(list(rows or []))
    if found:
        collector.mark_ambiguous(found)


def _receipt_mark_recorded_maps(collector: Any, recorded: Optional[List[Any]]) -> None:
    """[V6-RECEIPT] The ambiguous symbols of the symbol map the extraction read, decided during that read."""
    if recorded and recorded[_RC_MAP_AMBIGUOUS]:
        collector.mark_ambiguous(set(recorded[_RC_MAP_AMBIGUOUS]))


def _receipt_mark_maps(collector: Any, payload: Any) -> None:
    """[V6-RECEIPT] Before _extract_rows_like drops a symbol map's keys: every symbol a key and its row (or two
    keys) name differently is ambiguous. A numeric index map is not a symbol map. Opted-in requests only,
    through _receipt_guard."""
    found = _producer_receipt.ambiguous_maps(payload, _is_meta_wrapper_key, _looks_like_symbol_token)
    if found:
        collector.mark_ambiguous(found)


def _receipt_check_supply(collector: Any, recorded: Optional[List[Any]], rows: Any, candidate: Any) -> None:
    """[V6-RECEIPT] The rows this route publishes from a candidate's payload, each bound by the object the
    extraction itself made it from (recorded during that one read, never by reading the payload again);
    a row with no source, or every row when the sources were not recorded one per row, by its own content.
    A recording that failed invalidates the receipt (raised here, so _receipt_guard poisons it). Their
    lineage becomes the publication's. Opted-in requests only, through _receipt_guard."""
    rows = list(rows or [])
    if recorded and recorded[_RC_SOURCES] is _RC_RECORD_FAILED:
        raise RuntimeError("receipt source recording failed")
    sources = recorded[_RC_SOURCES] if recorded else None
    if sources is None or len(sources) != len(rows):
        sources = [None] * len(rows)
    collector.bind_rows(list(zip(sources, rows)), final=True, candidate=candidate)


def _receipt_bind_published(collector: Any, key: Any, source: Any, row: Any) -> None:
    """[V6-RECEIPT] One instrument row as published: the object received for `key` and the mapping the
    route's own conversion made of it (the object is never converted here). Opted-in requests only, through
    _receipt_guard."""
    collector.bind_published(key, source, row, "instrument")


def _receipt_attempt_collector() -> Any:
    """[V6-RECEIPT] The opted-in request's collector, or None (a legacy request: nothing below runs)."""
    if _producer_receipt is None:
        return None
    try:
        return _producer_receipt.current()
    except Exception:
        return None


async def _receipt_engine_call(collector: Any, attempts: List[int], fn: Any, *args: Any, **kwargs: Any) -> Any:
    """[V6-RECEIPT] One engine call of the instrument fetch as one attempt (its events name it). A call that
    raises (a signature retry included) is discarded at once; a call whose result is then not used is
    discarded by the caller. Off: exactly _call_engine."""
    if collector is None:
        return await _call_engine(fn, *args, **kwargs)
    try:
        token, attempt = _producer_receipt.begin_attempt()
    except Exception:
        _receipt_poison(collector)
        return await _call_engine(fn, *args, **kwargs)
    try:
        result = await _call_engine(fn, *args, **kwargs)
        attempts.append(attempt)
        return result
    except BaseException:
        _receipt_discard(collector, [attempt])
        raise
    finally:
        try:
            _producer_receipt.end_attempt(token)
        except Exception:  # pragma: no cover - a token from another context
            _receipt_poison(collector)


def _receipt_discard(collector: Any, attempts: List[int]) -> None:
    """[V6-RECEIPT] Nothing these attempts served can be evidence for the published rows."""
    if collector is None:
        return
    for attempt in attempts:
        _receipt_guard(collector, collector.discard_attempt, attempt)
    attempts.clear()


def _receipt_supplied(collector: Any, attempts: List[int], rows: Any, raw: Any = None) -> None:
    """[V6-RECEIPT] The kept attempts supplied only the symbols their result unambiguously names: what they
    served for others is not evidence (a per-symbol call that also read another symbol cannot lend it that
    read). Computed only for an opted-in request; a failure here invalidates the evidence, never the rows."""
    if collector is None or not attempts:
        return
    try:
        symbols = _receipt_symbol_forms(rows, raw)
        # keys and rows that name the same symbol, or an entry naming several: never verifiable, whichever
        # entry a later lookup, projection or slice keeps
        ambiguous = _producer_receipt.ambiguous_keyed(rows) | _producer_receipt.ambiguous_symbols(raw)
    except Exception:
        _receipt_poison(collector)
        return
    if ambiguous:
        _receipt_guard(collector, collector.mark_ambiguous, ambiguous)
    for attempt in attempts:
        _receipt_guard(collector, collector.limit_attempt, attempt, symbols)


def _dict_is_symbol_map(d: Dict[str, Any], symbols: Sequence[str]) -> bool:
    if not isinstance(d, dict) or not symbols:
        return False
    symset = set(symbols)
    keys = [k for k in d.keys() if isinstance(k, str)]
    if not keys:
        return False
    hit = sum(1 for k in keys if k in symset)
    return hit == len(symset) if symset else False


# =============================================================================
# v4.3.1 [FIX-4] _fetch_analysis_rows returns (results, diagnostic) tuple
# =============================================================================
async def _fetch_analysis_rows(engine: Any, symbols: List[str], *, mode: str, settings: Any, schema: Any, page: str = "", body: Optional[Dict[str, Any]] = None) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """v4.3.1 [FIX-4]: now returns (results_map, diagnostic) tuple.

    diagnostic has:
      - engine_method_used (str | None) — which method actually returned data
      - engine_method_summary (list[dict]) — per-method outcome:
          {method, outcome: success_*/missing/typeerror/empty/raised,
           error_class?, error_message?}
      - engine_source (str) — the live engine binding from CORE_ENGINE_SOURCE

    Mirrors the pattern from enriched_quote v8.4.0's _fetch_analysis_rows.
    Same preferred-method order and per-symbol fallback logic as v4.3.0,
    just with full per-attempt diagnostic capture.
    """
    diagnostic: Dict[str, Any] = {
        "engine_method_used": None,
        "engine_method_summary": [],
        "engine_source": CORE_ENGINE_SOURCE,
    }
    if not symbols or engine is None:
        diagnostic["engine_method_summary"].append({
            "method": "(none)",
            "outcome": "engine_unavailable" if engine is None else "no_symbols",
        })
        return {}, diagnostic

    preferred = [
        "get_analysis_rows_batch", "get_analysis_quotes_batch", "get_enriched_quotes_batch",
        "get_quotes_batch", "quotes_batch", "get_enriched_quotes", "get_quotes",
    ]
    # [V6-RECEIPT] an opted-in request: every engine call below is one attempt; only the call whose rows are
    # returned keeps its events as evidence (a raise, a signature retry, an empty or unused result discards).
    _rc = _receipt_attempt_collector()
    _rc_attempts: List[int] = []
    kwarg_candidates = (
        {"mode": mode, "schema": schema, "page": page, "body": body},
        {"mode": mode, "schema": schema, "page": page},
        {"mode": mode, "schema": schema},
        {"schema": schema, "page": page},
        {"schema": schema},
        {"page": page, "mode": mode},
        {"mode": mode},
        {},
    )
    for method in preferred:
        fn = getattr(engine, method, None)
        if not callable(fn):
            diagnostic["engine_method_summary"].append({"method": method, "outcome": "missing"})
            continue
        method_outcome = "untried"
        method_error_class: Optional[str] = None
        method_error_msg: Optional[str] = None
        try:
            res = None
            matched_signature = False
            for kwargs in kwarg_candidates:
                kw = {k: v for k, v in kwargs.items() if v not in (None, "")}
                try:
                    res = await _receipt_engine_call(_rc, _rc_attempts, fn, symbols, **kw)
                    matched_signature = True
                    break
                except TypeError:
                    res = None
                    continue

            if not matched_signature:
                method_outcome = "all_signatures_typed_mismatch"
                diagnostic["engine_method_summary"].append({"method": method, "outcome": method_outcome})
                continue

            if isinstance(res, dict):
                if _dict_is_symbol_map(res, symbols):
                    diagnostic["engine_method_used"] = method
                    diagnostic["engine_method_summary"].append({"method": method, "outcome": "success_symbol_map"})
                    _receipt_supplied(_rc, _rc_attempts, res)
                    return res, diagnostic
                data = res.get("data") or res.get("rows") or res.get("items") or res.get("quotes")
                if isinstance(data, dict) and _dict_is_symbol_map(data, symbols):
                    diagnostic["engine_method_used"] = method
                    diagnostic["engine_method_summary"].append({"method": method, "outcome": "success_nested_symbol_map"})
                    _receipt_supplied(_rc, _rc_attempts, data)
                    return data, diagnostic
                if isinstance(data, list):
                    out, _unpaired = _pair_rows_to_symbols(symbols, data)
                    _rc_raw = data
                    if _unpaired:
                        logger.warning(
                            "[analysis_sheet_rows v%s] TRANSPOSITION FIREWALL: engine.%s returned %d row(s) for %d symbol(s); %d requested symbol(s) had no self-declared row and fall to per-symbol/persistence: %r",
                            ANALYSIS_SHEET_ROWS_VERSION, method, len(data), len(symbols), len(_unpaired), _unpaired[:8],
                        )
                    if out:
                        diagnostic["engine_method_used"] = method
                        diagnostic["engine_method_summary"].append({"method": method, "outcome": "success_nested_list"})
                        _receipt_supplied(_rc, _rc_attempts, out, _rc_raw)
                        return out, diagnostic
                method_outcome = "empty_or_unrecognized_dict"
            elif isinstance(res, list):
                out, _unpaired = _pair_rows_to_symbols(symbols, res)
                _rc_raw = res
                if _unpaired:
                    logger.warning(
                        "[analysis_sheet_rows v%s] TRANSPOSITION FIREWALL: engine.%s returned %d row(s) for %d symbol(s); %d requested symbol(s) had no self-declared row and fall to per-symbol/persistence: %r",
                        ANALYSIS_SHEET_ROWS_VERSION, method, len(res), len(symbols), len(_unpaired), _unpaired[:8],
                    )
                if out:
                    diagnostic["engine_method_used"] = method
                    diagnostic["engine_method_summary"].append({"method": method, "outcome": "success_list"})
                    _receipt_supplied(_rc, _rc_attempts, out, _rc_raw)
                    return out, diagnostic
                method_outcome = "empty_list"
            elif res is None:
                method_outcome = "returned_none"
            else:
                method_outcome = f"non_mapping_non_list_{type(res).__name__}"
        except Exception as exc:
            method_outcome = "raised"
            method_error_class = exc.__class__.__name__
            method_error_msg = redact_text(exc, limit=200)
            try:
                logger.warning(
                    "[analysis_sheet_rows v%s] engine.%s raised: %s: %s",
                    ANALYSIS_SHEET_ROWS_VERSION, method, method_error_class, method_error_msg,
                )
            except Exception:
                pass

        _receipt_discard(_rc, _rc_attempts)   # [V6-RECEIPT] this method's result is not used
        entry = {"method": method, "outcome": method_outcome}
        if method_error_class:
            entry["error_class"] = method_error_class
        if method_error_msg:
            entry["error_message"] = method_error_msg
        diagnostic["engine_method_summary"].append(entry)

    # Per-symbol fallback path
    out: Dict[str, Any] = {}
    per_dict_fn = getattr(engine, "get_enriched_quote_dict", None) or getattr(engine, "get_analysis_row_dict", None) or getattr(engine, "get_quote_dict", None)
    per_fn = getattr(engine, "get_enriched_quote", None) or getattr(engine, "get_analysis_row", None) or getattr(engine, "get_quote", None)
    per_method_used: Optional[str] = None
    per_failures = 0
    for s in symbols:
        try:
            if callable(per_dict_fn):
                per_method_used = per_method_used or "get_enriched_quote_dict|get_quote_dict"
                row_set = False
                for kwargs in kwarg_candidates:
                    kw = {k: v for k, v in kwargs.items() if v not in (None, "")}
                    try:
                        _rc_one: List[int] = []
                        out[s] = await _receipt_engine_call(_rc, _rc_one, per_dict_fn, s, **kw)
                        _receipt_supplied(_rc, _rc_one, {s: out[s]})
                        row_set = True
                        break
                    except TypeError:
                        continue
                if not row_set:
                    out[s] = {"symbol": s, "error": "per_symbol_dict_call_failed"}
                    per_failures += 1
            elif callable(per_fn):
                per_method_used = per_method_used or "get_enriched_quote|get_quote"
                row_set = False
                for kwargs in kwarg_candidates:
                    kw = {k: v for k, v in kwargs.items() if v not in (None, "")}
                    try:
                        _rc_one = []
                        out[s] = await _receipt_engine_call(_rc, _rc_one, per_fn, s, **kw)
                        _receipt_supplied(_rc, _rc_one, {s: out[s]})
                        row_set = True
                        break
                    except TypeError:
                        continue
                if not row_set:
                    out[s] = {"symbol": s, "error": "per_symbol_call_failed"}
                    per_failures += 1
            else:
                out[s] = {"symbol": s, "error": "engine_missing_quote_method"}
                per_failures += 1
        except Exception as e:
            out[s] = {"symbol": s, "error": safe_error_text(e, limit=200)}
            per_failures += 1

    if per_method_used and out:
        diagnostic["engine_method_used"] = per_method_used + " (per-symbol)"
        diagnostic["engine_method_summary"].append({
            "method": per_method_used + " (per-symbol)",
            "outcome": "partial" if per_failures else "success_per_symbol",
            "failures": per_failures,
            "total": len(symbols),
        })
    elif not out:
        try:
            logger.warning(
                "[analysis_sheet_rows v%s] no engine method produced rows for symbols=%r summary=%r",
                ANALYSIS_SHEET_ROWS_VERSION, symbols[:10], diagnostic["engine_method_summary"],
            )
        except Exception:
            pass
    return out, diagnostic


# =============================================================================
# v4.3.1 [FIX-2] Adapter call with full per-attempt summary
# =============================================================================
async def _call_core_sheet_rows_best_effort(*, page: str, limit: int, offset: int, mode: str, body: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], Optional[str], List[Dict[str, Any]], str]:
    """v4.3.1 [FIX-2]: returns (payload, source, call_summary, outcome).

    call_summary: per-attempt list with outcome (success | typeerror |
    error), kwargs_keys, error_class?, error_message?

    outcome: one of:
      - "success"                       — payload returned (may be dict)
      - "all_signatures_typed_mismatch" — every variant raised TypeError
      - "raised"                        — non-TypeError raised; captured
      - "adapter_unavailable"           — core_get_sheet_rows is None
    """
    if core_get_sheet_rows is None:
        return None, None, [], "adapter_unavailable"

    candidates = [
        ((), {"sheet": page, "limit": limit, "offset": offset, "mode": mode, "body": body}),
        ((), {"sheet": page, "limit": limit, "offset": offset, "mode": mode}),
        ((), {"sheet": page, "limit": limit, "offset": offset}),
        ((page,), {"limit": limit, "offset": offset, "mode": mode, "body": body}),
        ((page,), {"limit": limit, "offset": offset, "mode": mode}),
        ((page,), {"limit": limit, "offset": offset}),
        ((page,), {}),
    ]
    call_summary: List[Dict[str, Any]] = []
    last_err: Optional[Exception] = None

    _engine_to = _analysis_engine_timeout_sec()
    for attempt_idx, (args, kwargs) in enumerate(candidates):
        kwargs_keys = sorted(list(kwargs.keys()))[:15]
        try:
            # v4.6.0 [FIX-7]: bound the ENGINE call. FIX-3 bounded the proxy
            # calls; this engine get_sheet_rows call had no timeout, so a hung
            # engine hung the whole request until the gateway 502'd it. When
            # TFB_ANALYSIS_ENGINE_TIMEOUT_SEC > 0 the call is bounded and a
            # timeout falls through to the proxy/failsoft fallback. The call
            # itself still raises TypeError synchronously on a signature
            # mismatch (before the await), so the TypeError cascade below is
            # unchanged. _engine_to == 0 -> no wrap -> byte-identical to v4.5.1.
            if _engine_to > 0.0:
                res = await asyncio.wait_for(
                    _maybe_await(core_get_sheet_rows(*args, **kwargs)),
                    timeout=_engine_to,
                )
            else:
                res = core_get_sheet_rows(*args, **kwargs)
                res = await _maybe_await(res)
            call_summary.append({
                "attempt_idx": attempt_idx,
                "kwargs_keys": kwargs_keys,
                "args_count": len(args),
                "outcome": "success",
            })
            if isinstance(res, dict):
                return res, "core:get_sheet_rows", call_summary, "success"
            if isinstance(res, list):
                return {"row_objects": res}, "core:get_sheet_rows", call_summary, "success"
            # Other types — return as-is wrapped if possible
            return None, "core:get_sheet_rows", call_summary, "success"
        except TypeError as e:
            call_summary.append({
                "attempt_idx": attempt_idx,
                "kwargs_keys": kwargs_keys,
                "args_count": len(args),
                "outcome": "typeerror",
                "error_class": "TypeError",
                "error_message": redact_text(e, limit=200),
            })
            last_err = e
            continue
        except Exception as e:
            # v4.6.0 [FIX-7]: ONLY when WE imposed the engine bound, a timeout
            # means the engine hung -- stop probing the other signatures (each
            # would hang the same way) and fall through to the proxy/failsoft
            # fallback. Gated on _engine_to so that with the flag OFF an engine-
            # originated TimeoutError is handled exactly as in v4.5.1 (below).
            if _engine_to > 0.0 and isinstance(e, asyncio.TimeoutError):
                call_summary.append({
                    "attempt_idx": attempt_idx,
                    "kwargs_keys": kwargs_keys,
                    "args_count": len(args),
                    "outcome": "engine_timeout",
                    "error_class": "TimeoutError",
                    "error_message": "engine get_sheet_rows exceeded %.1fs" % _engine_to,
                })
                logger.warning(
                    "[analysis_sheet_rows v%s] engine get_sheet_rows TIMEOUT after %.1fs on page=%s -- falling through to proxy/failsoft fallback",
                    ANALYSIS_SHEET_ROWS_VERSION, _engine_to, page,
                )
                return None, "core:get_sheet_rows", call_summary, "engine_timeout"
            call_summary.append({
                "attempt_idx": attempt_idx,
                "kwargs_keys": kwargs_keys,
                "args_count": len(args),
                "outcome": "error",
                "error_class": e.__class__.__name__,
                "error_message": redact_text(e, limit=200),
            })
            last_err = e
            try:
                logger.warning(
                    "[analysis_sheet_rows v%s] adapter raised on attempt %d: %s: %s",
                    ANALYSIS_SHEET_ROWS_VERSION, attempt_idx, e.__class__.__name__, redact_text(e, limit=200),
                )
            except Exception:
                pass
            return (
                {"status": "error", "error": safe_error_text(e, limit=500), "row_objects": []},
                "core:get_sheet_rows",
                call_summary,
                "raised",
            )

    if last_err is not None and isinstance(last_err, TypeError):
        return None, "core:get_sheet_rows", call_summary, "all_signatures_typed_mismatch"
    return None, None, call_summary, "no_attempts_executed"


# =============================================================================
# v4.3.1 [FIX-3] Proxy call with timeout + better error capture
# =============================================================================
async def _proxy_callable(*, module_names: Sequence[str], function_name: str, request: Request, body: Dict[str, Any], mode: str, include_matrix_q: Optional[bool], token: Optional[str], x_app_token: Optional[str], x_api_key: Optional[str], authorization: Optional[str], x_request_id: Optional[str], page: str) -> Tuple[Optional[Dict[str, Any]], Dict[str, Any]]:
    """v4.3.1 [FIX-3]: adds asyncio.wait_for timeout + full error capture.

    v4.3.0 had no timeout — a hung downstream proxy hung the entire request.
    v4.3.1 wraps the call in asyncio.wait_for with TFB_ANALYSIS_PROXY_TIMEOUT_SEC
    (default 25s). Also captures full exception class + message (was just str(e)).

    meta keys added by v4.3.1:
      - proxy_call_outcome: success | timeout | raised | missing_callable |
        non_dict_result | import_failed
      - proxy_error: full "ClassName: message" string (was just message)
      - proxy_error_class: just the exception class name
      - proxy_timeout_sec: the timeout used
    """
    timeout_sec = _analysis_proxy_timeout_sec()
    meta: Dict[str, Any] = {
        "proxy_attempted": True,
        "proxy_target": function_name,
        "proxy_page": page,
        "proxy_timeout_sec": timeout_sec,
    }
    imported = None
    imported_name = ""
    last_import_error: Optional[Exception] = None
    for module_name in module_names:
        try:
            imported = importlib.import_module(module_name)
            imported_name = module_name
            break
        except Exception as e:
            last_import_error = e
            continue
    if imported is None:
        meta["proxy_import_error"] = "{}: {}".format(
            (last_import_error.__class__.__name__ if last_import_error else "ImportError"),
            (redact_text(last_import_error, limit=300) if last_import_error else "import failed"),
        )
        meta["proxy_call_outcome"] = "import_failed"
        return None, meta
    fn = getattr(imported, function_name, None)
    if not callable(fn):
        meta["proxy_missing_callable"] = True
        meta["proxy_module"] = imported_name
        meta["proxy_call_outcome"] = "missing_callable"
        return None, meta

    proxy_body = dict(body or {})
    for k in ("page", "sheet", "sheet_name", "page_name", "worksheet", "name", "tab"):
        proxy_body.setdefault(k, page)

    try:
        # v4.3.1 [FIX-3]: timeout-bounded call. We bypass _maybe_await here
        # because it has a try/except: pass that silently swallows exceptions
        # raised inside awaited coroutines — turning a "raised" outcome into
        # "non_dict_result" and losing the actual error message + class. Doing
        # the awaitable check inline lets the exception propagate to our
        # except Exception handler below where we capture full diagnostic.
        _raw_call_result = fn(
            request=request,
            body=proxy_body,
            mode=mode or "",
            include_matrix_q=include_matrix_q,
            token=token,
            x_app_token=x_app_token,
            x_api_key=x_api_key,
            authorization=authorization,
            x_request_id=x_request_id,
        )
        if inspect.isawaitable(_raw_call_result):
            result = await asyncio.wait_for(_raw_call_result, timeout=timeout_sec)
        else:
            result = _raw_call_result
        if isinstance(result, dict):
            meta["proxy_ok"] = True
            meta["proxy_module"] = imported_name
            meta["proxy_status"] = _strip(result.get("status")) or "success"
            meta["proxy_has_rows"] = _payload_has_real_rows(result, page=page)
            meta["proxy_call_outcome"] = "success"
            # v4.3.1 [FIX-5]: copy upstream diagnostic from proxy result.meta
            # so it propagates even when this proxy is the "best" payload.
            try:
                rmeta = result.get("meta") if isinstance(result.get("meta"), Mapping) else {}
                for diag_key in _UPSTREAM_DIAGNOSTIC_META_KEYS:
                    if diag_key in rmeta:
                        meta["proxy_" + diag_key] = rmeta[diag_key]
            except Exception:
                pass
            return result, meta
        meta["proxy_non_dict"] = True
        meta["proxy_module"] = imported_name
        meta["proxy_call_outcome"] = "non_dict_result"
        return None, meta
    except asyncio.TimeoutError:
        meta["proxy_module"] = imported_name
        meta["proxy_call_outcome"] = "timeout"
        meta["proxy_error"] = "TimeoutError: proxy exceeded {:.1f}s".format(timeout_sec)
        meta["proxy_error_class"] = "TimeoutError"
        try:
            logger.warning(
                "[analysis_sheet_rows v%s] proxy timeout: %s.%s exceeded %.1fs (page=%s)",
                ANALYSIS_SHEET_ROWS_VERSION, imported_name, function_name, timeout_sec, page,
            )
        except Exception:
            pass
        return None, meta
    except Exception as e:
        # v4.3.1 [FIX-3]: capture FULL error message + class, not just str(e)
        meta["proxy_call_error"] = redact_text(e, limit=500)  # v4.3.0 backwards-compatible field
        meta["proxy_error"] = safe_error_text(e, limit=500)
        meta["proxy_error_class"] = e.__class__.__name__
        meta["proxy_module"] = imported_name
        meta["proxy_call_outcome"] = "raised"
        try:
            logger.warning(
                "[analysis_sheet_rows v%s] proxy raised: %s.%s — %s: %s (page=%s)",
                ANALYSIS_SHEET_ROWS_VERSION, imported_name, function_name,
                e.__class__.__name__, redact_text(e, limit=200), page,
            )
        except Exception:
            pass
        return None, meta


def _pick_best_payload(candidates: Sequence[Tuple[Optional[Dict[str, Any]], Dict[str, Any], str]], page: str) -> Tuple[Optional[Dict[str, Any]], Dict[str, Any], str]:
    best_payload: Optional[Dict[str, Any]] = None
    best_meta: Dict[str, Any] = {}
    best_name = ""
    best_score = -10**9
    for payload, meta, name in candidates:
        score = _payload_quality_score(payload, page=page) if isinstance(payload, dict) else -10**9
        if score > best_score:
            best_payload = payload
            best_meta = dict(meta or {})
            best_name = name
            best_score = score
    return best_payload, best_meta, best_name


# =============================================================================
# Health
# =============================================================================
@router.get("/health")
async def analysis_sheet_rows_health(request: Request) -> Dict[str, Any]:
    settings = None
    try:
        settings = get_settings_cached()
    except Exception:
        settings = None
    auth_summary = None
    try:
        if callable(mask_settings) and settings is not None:
            masked = mask_settings(settings)
            auth_summary = {"open_mode_effective": masked.get("open_mode_effective"), "token_count": masked.get("token_count")}
    except Exception:
        auth_summary = None
    # v4.3.1 [FIX-1]: surface engine_source so operators see at-a-glance which
    # engine binding the router is using right now.
    try:
        _eng, eng_src = await _get_engine(request)
    except Exception:
        eng_src = CORE_ENGINE_SOURCE
    return _json_safe({
        "status": "ok",
        "service": "analysis_sheet_rows",
        "version": ANALYSIS_SHEET_ROWS_VERSION,
        "schema_registry_available": bool(get_sheet_spec is not None),
        "adapter_available": bool(core_get_sheet_rows is not None),
        "adapter_source": CORE_GET_SHEET_ROWS_SOURCE,
        "engine_source": eng_src,
        "allowed_pages_count": len(_safe_allowed_pages()),
        "auth": auth_summary,
        "path": str(getattr(getattr(request, "url", None), "path", "")),
        "proxy_targets": [
            "routes.advanced_analysis._run_advanced_sheet_rows_impl",
            "routes.advanced_sheet_rows._run_advanced_sheet_rows_impl",
        ],
        "proxy_timeout_sec": _analysis_proxy_timeout_sec(),
    })


# =============================================================================
# Internal implementation
# =============================================================================
async def _analysis_sheet_rows_impl_core(request: Request, body: Dict[str, Any], mode: str, include_matrix_q: Optional[bool], token: Optional[str], x_app_token: Optional[str], x_api_key: Optional[str], authorization: Optional[str], x_request_id: Optional[str], auth_checked: bool = False) -> Dict[str, Any]:
    start = time.time()
    request_id = _request_id(request, x_request_id)
    try:
        settings = get_settings_cached()
    except Exception:
        settings = None

    # [V6-RECEIPT] auth_checked is True only for an opted-in request whose wrapper already ran this exact check
    # once (A11: authentication before any receipt hashing); every other request authenticates here as before.
    if not auth_checked:
        auth_token = _extract_auth_token(token_query=token, x_app_token=x_app_token, x_api_key=x_api_key, authorization=authorization, settings=settings, request=request)
        if not _auth_passed(request=request, settings=settings, auth_token=auth_token, authorization=authorization):
            raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid token")

    merged_body = _merge_body_with_query(body, request)
    page = _normalize_page_flexible(_pick_page_from_body(merged_body) or "Market_Leaders")
    _ensure_page_allowed(page)
    route_family = _route_family_flexible(page)
    include_matrix = _maybe_bool(merged_body.get("include_matrix"), include_matrix_q if include_matrix_q is not None else True)
    limit = max(1, min(5000, _maybe_int(merged_body.get("limit"), 2000)))
    offset = max(0, _maybe_int(merged_body.get("offset"), 0))
    top_n = max(1, min(5000, _maybe_int(merged_body.get("top_n"), limit)))
    schema_only = _maybe_bool(merged_body.get("schema_only"), False)
    headers_only = _maybe_bool(merged_body.get("headers_only"), False)
    requested_symbols = _extract_requested_symbols(merged_body, max(top_n, limit + offset, 50))

    debug_enabled = _analysis_sheet_rows_debug_enabled()
    if debug_enabled:
        try:
            logger.debug(
                "[analysis_sheet_rows v%s] page=%r route_family=%r limit=%d offset=%d top_n=%d symbols=%d",
                ANALYSIS_SHEET_ROWS_VERSION, page, route_family, limit, offset, top_n, len(requested_symbols),
            )
        except Exception:
            pass

    headers, keys, spec, schema_source = _resolve_contract(page)
    engine, engine_source = await _get_engine(request)

    if schema_only or headers_only:
        return _payload_envelope(
            page=page,
            route_family=route_family,
            headers=headers,
            keys=keys,
            row_objects=[],
            include_matrix=include_matrix,
            request_id=request_id,
            started_at=start,
            mode=mode,
            status_out="success",
            error_out=None,
            meta={
                "dispatch": "schema_only",
                "schema_source": schema_source,
                "headers_only": headers_only,
                "schema_only": schema_only,
                "engine_source": engine_source,
                "adapter_source": CORE_GET_SHEET_ROWS_SOURCE,
            },
        )

    # [V6-RECEIPT] an opted-in request names the candidate each engine event served (A5); otherwise nothing.
    _pr_on = _producer_receipt is not None and _producer_receipt.current() is not None
    root_payload, root_meta = await _receipt_candidate(_pr_on, "root_proxy", _proxy_callable(
        module_names=("routes.advanced_analysis",),
        function_name="_run_advanced_sheet_rows_impl",
        request=request,
        body=merged_body,
        mode=mode,
        include_matrix_q=include_matrix_q,
        token=token,
        x_app_token=x_app_token,
        x_api_key=x_api_key,
        authorization=authorization,
        x_request_id=x_request_id,
        page=page,
    ))

    adv_payload, adv_meta = await _receipt_candidate(_pr_on, "advanced_proxy", _proxy_callable(
        module_names=("routes.advanced_sheet_rows",),
        function_name="_run_advanced_sheet_rows_impl",
        request=request,
        body=merged_body,
        mode=mode,
        include_matrix_q=include_matrix_q,
        token=token,
        x_app_token=x_app_token,
        x_api_key=x_api_key,
        authorization=authorization,
        x_request_id=x_request_id,
        page=page,
    ))

    fetch_limit = min(5000, max(limit + offset, top_n, 1))
    # v4.3.1 [FIX-2]: adapter call now returns 4-tuple
    adapter_payload, adapter_source, adapter_call_summary, adapter_call_outcome = await _receipt_candidate(_pr_on, "adapter", _call_core_sheet_rows_best_effort(
        page=page,
        limit=fetch_limit,
        offset=0,
        mode=mode or "",
        body=merged_body,
    ))
    adapter_meta = {
        "adapter_attempted": True,
        "adapter_source": adapter_source or CORE_GET_SHEET_ROWS_SOURCE,
        "adapter_has_rows": _payload_has_real_rows(adapter_payload, page=page) if isinstance(adapter_payload, dict) else False,
        "adapter_call_outcome": adapter_call_outcome,
        "adapter_call_summary": adapter_call_summary[:5],
    }

    best_payload, best_meta, best_name = _pick_best_payload(
        _ordered_payload_candidates(page, root_payload, root_meta, adv_payload, adv_meta, adapter_payload, adapter_meta),
        page=page,
    )

    if isinstance(best_payload, dict):
        best_has_rows = _payload_has_real_rows(best_payload, page=page)
        best_status, best_error, _ = _extract_status_error(best_payload)
        best_status_lc = _strip(best_status).lower()
        best_is_usable = best_has_rows or (best_status_lc in {"success", "warn"} and page not in _SPECIAL_PAGES)
        if best_is_usable:
            meta_extra = {
                "schema_source": schema_source,
                "engine_source": engine_source,
                "best_source": best_name,
                "requested_symbols_count": len(requested_symbols),
                "preferred_order": [name for _payload, _meta, name in _ordered_payload_candidates(page, root_payload, root_meta, adv_payload, adv_meta, adapter_payload, adapter_meta)],
                **(best_meta or {}),
            }
            meta_extra["best_status"] = best_status_lc or "unknown"
            meta_extra["best_has_rows"] = best_has_rows
            if best_error:
                meta_extra.setdefault("upstream_error", best_error)
            return _normalize_external_payload(
                external_payload=best_payload,
                page=page,
                headers=headers,
                keys=keys,
                include_matrix=include_matrix,
                request_id=request_id,
                started_at=start,
                mode=mode,
                route_family=route_family,
                meta_extra=meta_extra,
                limit=limit,
                offset=offset,
                top_n=top_n,
                requested_symbols=requested_symbols,
            )

    # Symbol-mode instrument fallback
    if requested_symbols and page not in {_INSIGHTS_PAGE, _DICTIONARY_PAGE}:
        if engine is not None:
            # v4.3.1 [FIX-4]: now returns (results, diagnostic) tuple
            data_map, engine_diag = await _receipt_candidate(
                _producer_receipt is not None and _producer_receipt.current() is not None, "instrument",
                _fetch_analysis_rows(
                    engine, requested_symbols,
                    mode=(mode or ""), settings=settings, schema=spec,
                    page=page, body=merged_body,
                ))
            normalized_rows: List[Dict[str, Any]] = []
            errors = 0
            _rc_pub = _receipt_attempt_collector()      # [V6-RECEIPT] opted-in requests only
            for sym in requested_symbols:
                _rc_src = data_map.get(sym)     # [V6-RECEIPT] one lookup, as before; the binding reuses it
                raw = _to_plain_dict(_rc_src)
                if _rc_pub is not None and raw:
                    _receipt_guard(_rc_pub, _receipt_bind_published, _rc_pub, sym, _rc_src, raw)
                if not raw:
                    raw = {"symbol": sym, "error": "missing_row"}
                    errors += 1
                elif isinstance(raw, dict) and raw.get("error"):
                    errors += 1
                normalized = _finalize_raw_instrument_row(
                    schema_keys=keys, schema_headers=headers, raw=raw,
                    requested_symbol=sym,
                )
                normalized_rows.append(normalized)

            if page == _TOP10_PAGE:
                from core.data_engine_v2 import _top10_row_is_eligible, _t10_post_invariant_keep

                normalized_rows = [
                    row for row in normalized_rows
                    if _top10_row_is_eligible(row) and _t10_post_invariant_keep(row)
                ]
                normalized_rows = _ensure_top10_rows(
                    normalized_rows,
                    requested_symbols=requested_symbols,
                    top_n=top_n,
                    schema_keys=keys,
                    schema_headers=headers,
                )

            _rc_dup = _receipt_attempt_collector()      # [V6-RECEIPT] opted-in requests only
            if _rc_dup is not None:
                _receipt_guard(_rc_dup, _receipt_mark_duplicates, _rc_dup, normalized_rows)
            _apply_global_symbol_dedup(normalized_rows, page)
            _apply_global_rank_overall(normalized_rows, page)
            normalized_rows = _slice(normalized_rows, limit=limit, offset=offset)
            status_out = "success" if errors == 0 else ("partial" if errors < len(requested_symbols) else "error")
            return _payload_envelope(
                page=page,
                route_family=route_family,
                headers=headers,
                keys=keys,
                row_objects=normalized_rows,
                include_matrix=include_matrix,
                request_id=request_id,
                started_at=start,
                mode=mode,
                status_out=status_out,
                error_out=f"{errors} errors" if errors else None,
                meta={
                    "requested_total": len(requested_symbols),
                    "returned": len(normalized_rows),
                    "errors": errors,
                    "dispatch": "instrument_mode",
                    "publication_boundary": "core.data_engine_v2._strict_project_row",
                    "schema_source": schema_source,
                    "engine_source": engine_source,
                    "best_source": best_name or "engine",
                    "root_meta": root_meta,
                    "advanced_meta": adv_meta,
                    "adapter_meta": adapter_meta,
                    # v4.3.1 [FIX-4]: surface engine method diagnostics
                    "engine_method_used": engine_diag.get("engine_method_used"),
                    "engine_method_summary": engine_diag.get("engine_method_summary", [])[:8],
                },
            )

    # Non-empty local fail-soft fallback
    degraded_upstream_meta = {
        "schema_source": schema_source,
        "engine_source": engine_source,
        "best_source": best_name or "none",
        "root_meta": root_meta,
        "advanced_meta": adv_meta,
        "adapter_meta": adapter_meta,
    }
    if isinstance(best_payload, dict):
        degraded_upstream_meta["best_payload_status"] = _strip(best_payload.get("status"))
        degraded_upstream_meta["best_payload_had_rows"] = _payload_has_real_rows(best_payload, page=page)
    fallback_rows = _build_nonempty_failsoft_rows(
        page=page,
        headers=headers,
        keys=keys,
        requested_symbols=requested_symbols,
        limit=limit,
        offset=offset,
        top_n=top_n,
    )
    fallback_status = "partial" if fallback_rows else "error"
    fallback_error = "Local non-empty fallback emitted after upstream degradation" if fallback_rows else "No usable rows returned; schema-shaped fallback emitted"
    return _payload_envelope(
        page=page,
        route_family=route_family,
        headers=headers,
        keys=keys,
        row_objects=fallback_rows,
        include_matrix=include_matrix,
        request_id=request_id,
        started_at=start,
        mode=mode,
        status_out=fallback_status,
        error_out=fallback_error,
        meta={
            "dispatch": "analysis_wrapper_fail_soft_nonempty" if fallback_rows else "analysis_wrapper_fail_soft",
            "adapter_source": adapter_source or CORE_GET_SHEET_ROWS_SOURCE,
            **degraded_upstream_meta,
        },
    )


def _receipt_ask(request: Any) -> str:
    """[V6-RECEIPT] The X-TFB-Producer-Receipt header ('' when absent): the only work a legacy request adds."""
    if _producer_receipt is None:
        return ""
    try:
        value = request.headers.get(_producer_receipt.ASK_HEADER)
    except Exception:
        return ""
    return str(value).strip() if value else ""


def _receipt_context(request: Any) -> Any:
    try:
        return request.headers.get(_producer_receipt.CONTEXT_HEADER)
    except Exception:
        return None


async def _receipt_candidate(on: bool, label: str, call: Any) -> Any:
    """[V6-RECEIPT] Await one route candidate; for an opted-in request, with its label set for the engine's
    events (child tasks inherit it). Off: the call awaited exactly as before."""
    if not on:
        return await call
    try:
        token = _producer_receipt.set_candidate(label)
    except Exception:
        _receipt_poison()
        return await call
    try:
        return await call
    finally:
        try:
            _producer_receipt.reset_candidate(token)
        except Exception:
            _receipt_poison()


def _receipt_authenticated(request: Any, token: Optional[str], x_app_token: Optional[str],
                           x_api_key: Optional[str], authorization: Optional[str]) -> bool:
    """[V6-RECEIPT] The core's own authentication check, without raising (the core raises it as before)."""
    try:
        try:
            settings = get_settings_cached()
        except Exception:
            settings = None
        auth_token = _extract_auth_token(token_query=token, x_app_token=x_app_token, x_api_key=x_api_key,
                                         authorization=authorization, settings=settings, request=request)
        return bool(_auth_passed(request=request, settings=settings, auth_token=auth_token,
                                 authorization=authorization))
    except Exception:
        return False


def _receipt_query_bytes(request: Any) -> bytes:
    """[V6-RECEIPT] The query string's original bytes (bound after the decoded keys are checked, A11)."""
    try:
        raw = request.scope.get("query_string", b"")
        return bytes(raw) if isinstance(raw, (bytes, bytearray)) else str(raw or "").encode("latin-1")
    except Exception:
        return b""


async def _receipt_client_gone(request: Any) -> bool:
    """[V6-RECEIPT] Whether the ASGI server has reported the client's disconnection (never blocks). An explicit
    disconnect error counts as gone; a request object without a receive channel (in-process calls) does not."""
    try:
        return bool(await request.is_disconnected())
    except Exception as exc:
        try:
            from starlette.requests import ClientDisconnect
            if isinstance(exc, ClientDisconnect):
                return True
        except Exception:  # pragma: no cover - starlette ships with FastAPI
            pass
        return isinstance(exc, (ConnectionError, OSError))


def _receipt_query_items(request: Any) -> List[Tuple[str, str]]:
    """[V6-RECEIPT] The decoded query string, in order (checked on its own before any hashing, A11)."""
    try:
        return [(str(k), str(v)) for k, v in request.query_params.multi_items()]
    except Exception:
        return []


def _request_method(request: Any) -> str:
    try:
        return str(request.method or "")
    except Exception:
        return ""


async def _analysis_sheet_rows_serve(*, request: Request, body: Dict[str, Any], mode: str, include_matrix_q: Optional[bool], token: Optional[str], x_app_token: Optional[str], x_api_key: Optional[str], authorization: Optional[str], x_request_id: Optional[str], start: float, request_id: str, compact: bool, merged_body: Dict[str, Any], fallback_page: str, receipt_session: Any = None, auth_checked: bool = False) -> Dict[str, Any]:
    """The v4.9.0 handler body, moved here verbatim: the core, the compact cut and the emergency fallback.
    [V6-RECEIPT] receipt_session (an opted-in request only; None otherwise): the legacy envelope is checked
    before the compact cut (ruling a), and the emergency fallback marks the request not qualifying (A1)."""
    try:
        result = await _analysis_sheet_rows_impl_core(
            request=request,
            body=body,
            mode=mode,
            include_matrix_q=include_matrix_q,
            token=token,
            x_app_token=x_app_token,
            x_api_key=x_api_key,
            authorization=authorization,
            x_request_id=x_request_id,
            **({"auth_checked": True} if auth_checked else {}),
        )
        if receipt_session is not None and not _receipt_guard(None, _producer_receipt.declined):
            try:
                _producer_receipt.check_before_compaction(receipt_session, result)
            except Exception:
                _receipt_poison(getattr(receipt_session, "collector", None))
        return _compact_market_objects(result) if compact else result
    except HTTPException:
        raise
    except Exception as e:
        try:
            logger.exception(
                "[analysis_sheet_rows v%s] _analysis_sheet_rows_impl_unhandled (page=%s)",
                ANALYSIS_SHEET_ROWS_VERSION, fallback_page,
            )
        except Exception:
            pass
        if receipt_session is not None:
            _receipt_guard(getattr(receipt_session, "collector", None), _producer_receipt.mark_emergency_fallback,
                           receipt_session)
            _receipt_withdraw(receipt_session, emergency=True)
        headers, keys, _spec, schema_source = _resolve_contract(fallback_page)
        fallback = _payload_envelope(
            page=fallback_page,
            route_family=_route_family_flexible(fallback_page),
            headers=headers,
            keys=keys,
            row_objects=[],
            include_matrix=_maybe_bool(merged_body.get("include_matrix"), True),
            request_id=request_id,
            started_at=start,
            mode=mode,
            status_out="partial",
            error_out="analysis_sheet_rows runtime fallback: " + safe_error_text(e, limit=300),
            meta={
                "dispatch": "analysis_sheet_rows_emergency_fallback",
                "schema_source": schema_source,
                "exception_type": type(e).__name__,
                "engine_source": CORE_ENGINE_SOURCE,
                "_engine_error": safe_error_text(e, limit=500),
                "_engine_error_class": e.__class__.__name__,
            },
        )
        return _compact_market_objects(fallback) if compact else fallback


async def _analysis_sheet_rows_impl(request: Request, body: Dict[str, Any], mode: str, include_matrix_q: Optional[bool], token: Optional[str], x_app_token: Optional[str], x_api_key: Optional[str], authorization: Optional[str], x_request_id: Optional[str], response: Optional[Response] = None) -> Dict[str, Any]:
    start = time.time()
    request_id = _request_id(request, x_request_id)
    # v4.9.0 [COMPACT-SHAPE]: read the opt-in, then serve the body as before.
    shape = _requested_response_shape(request, body)
    raw_body = body
    body = _without_response_shape(body)
    compact = shape == RESPONSE_SHAPE_COMPACT
    merged_body = _merge_body_with_query(body, request)
    fallback_page = _normalize_page_flexible(_pick_page_from_body(merged_body) or "Market_Leaders")
    serve = dict(request=request, body=body, mode=mode, include_matrix_q=include_matrix_q, token=token,
                 x_app_token=x_app_token, x_api_key=x_api_key, authorization=authorization,
                 x_request_id=x_request_id, start=start, request_id=request_id, compact=compact,
                 merged_body=merged_body, fallback_page=fallback_page)
    # [V6-RECEIPT]: without the opt-in header, the v4.9.0 path exactly.
    ask = _receipt_ask(request)
    if not ask:
        return await _analysis_sheet_rows_serve(**serve)
    # A11: endpoint authentication first; an unauthenticated request gets the existing error (the same 401 the
    # core raises) and nothing of it is hashed or recorded.
    if not _receipt_authenticated(request, token, x_app_token, x_api_key, authorization):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid token")
    # The projection scope: this opted-in response's meta leaves upstream receipt fields out, ready or not.
    projection = _receipt_guard(None, _producer_receipt.begin_projection) if _producer_receipt is not None else None
    try:
        result = await _analysis_sheet_rows_opted_in(serve, request, raw_body, fallback_page, compact, mode,
                                                     include_matrix_q, merged_body, ask)
        # Positive issuance: every authenticated opted-in response says what it carries (issued, declined:meta or
        # the reason no receipt is attached) in one header, set through the framework's own response, whose
        # typed body is delivered unchanged.
        if response is not None:
            outcome = _receipt_guard(None, _producer_receipt.receipt_outcome) if projection is not None else None
            try:
                response.headers[_producer_receipt.RECEIPT_STATUS_HEADER] = _producer_receipt.header_value(
                    outcome or "failed:instrumentation")
            except Exception:
                pass
        return result
    finally:
        if projection is not None:
            _receipt_guard(None, _producer_receipt.end_projection, projection)


async def _analysis_sheet_rows_opted_in(serve: Dict[str, Any], request: Request, raw_body: Any, fallback_page: str,
                                        compact: bool, mode: str, include_matrix_q: Optional[bool],
                                        merged_body: Dict[str, Any], ask: Any) -> Dict[str, Any]:
    """[V6-RECEIPT] An authenticated opted-in request, inside its projection scope."""
    # Every receipt call below is guarded: its failure costs the receipt (a status, or none), never the rows.
    try:
        session = _producer_receipt.open_session(
            ask=ask, context_header=_receipt_context(request), raw_body=raw_body, page=fallback_page,
            compact=compact, mode=mode, include_matrix_q=include_matrix_q, method=_request_method(request),
            merged_body=merged_body, query_items=_receipt_query_items(request),
            query_bytes=_receipt_query_bytes(request))
        ready = bool(session.ready)
    except Exception:
        session, ready = None, False
    if not ready:
        result = await _analysis_sheet_rows_serve(**serve, auth_checked=True)
        status_text = getattr(session, "status", None) or "failed:instrumentation"
        return _receipt_guard(None, _producer_receipt.with_status, result, status_text) or result
    try:
        collector_token = _producer_receipt.activate(session)
    except Exception:
        _receipt_unbind()
        _receipt_withdraw(session)
        result = await _analysis_sheet_rows_serve(**serve, auth_checked=True)
        return _receipt_guard(None, _producer_receipt.with_status, result, "failed:instrumentation") or result
    try:
        result = await _analysis_sheet_rows_serve(**serve, receipt_session=session, auth_checked=True)
        # A7: a client that has gone away gets no receipt built (the response is not delivered anyway).
        if await _receipt_client_gone(request):
            _receipt_guard(None, _producer_receipt.abandon, session)
            _receipt_withdraw(session)
            return result
    except BaseException:
        # an HTTP error, a cancelled task (also while checking the connection) or a client disconnect: no
        # receipt, an empty collector (A7)
        _receipt_guard(None, _producer_receipt.abandon, session)
        _receipt_withdraw(session)
        raise
    finally:
        try:
            _producer_receipt.deactivate(collector_token)
        except Exception:
            # still bound: unbind it, and nothing it holds may verify
            _receipt_unbind()
            _receipt_poison(getattr(session, "collector", None))
    try:
        return _producer_receipt.finish(result, session)
    except Exception:
        _receipt_guard(None, _producer_receipt.abandon, session)
        _receipt_withdraw(session)
        return _receipt_guard(None, _producer_receipt.with_status, result, "failed:instrumentation") or result


# =============================================================================
# Routes
# =============================================================================
@router.get("/sheet-rows")
async def analysis_sheet_rows_get(
    request: Request,
    page: str = Query(default="", description="sheet/page name"),
    sheet: str = Query(default="", description="sheet/page name"),
    sheet_name: str = Query(default="", description="sheet/page name"),
    page_name: str = Query(default="", description="sheet/page name"),
    worksheet: str = Query(default="", description="sheet/page name"),
    name: str = Query(default="", description="sheet/page name"),
    tab: str = Query(default="", description="sheet/page name"),
    symbols: str = Query(default="", description="comma-separated symbols"),
    tickers: str = Query(default="", description="comma-separated tickers"),
    direct_symbols: str = Query(default="", description="comma-separated direct symbols"),
    symbol: str = Query(default="", description="single symbol"),
    ticker: str = Query(default="", description="single ticker"),
    code: str = Query(default="", description="single code"),
    requested_symbol: str = Query(default="", description="single requested symbol"),
    limit: Optional[int] = Query(default=None),
    offset: Optional[int] = Query(default=None),
    top_n: Optional[int] = Query(default=None),
    mode: str = Query(default="", description="Optional mode hint for engine/provider"),
    include_matrix_q: Optional[bool] = Query(default=None, alias="include_matrix"),
    token: Optional[str] = Query(default=None, description="Auth token (query only if allowed)"),
    x_app_token: Optional[str] = Header(default=None, alias="X-APP-TOKEN"),
    x_api_key: Optional[str] = Header(default=None, alias="X-API-Key"),
    authorization: Optional[str] = Header(default=None, alias="Authorization"),
    x_request_id: Optional[str] = Header(default=None, alias="X-Request-ID"),
    response: Response = None,  # type: ignore[assignment]  # [V6-RECEIPT] the framework's own response (status header)
) -> Dict[str, Any]:
    body: Dict[str, Any] = {}
    for k, v in {
        "page": page,
        "sheet": sheet,
        "sheet_name": sheet_name,
        "page_name": page_name,
        "worksheet": worksheet,
        "name": name,
        "tab": tab,
        "symbols": symbols,
        "tickers": tickers,
        "direct_symbols": direct_symbols,
        "symbol": symbol,
        "ticker": ticker,
        "code": code,
        "requested_symbol": requested_symbol,
        "limit": limit,
        "offset": offset,
        "top_n": top_n,
    }.items():
        if v not in (None, ""):
            body[k] = v
    return await _analysis_sheet_rows_impl(
        request=request,
        body=body,
        mode=mode,
        include_matrix_q=include_matrix_q,
        token=token,
        x_app_token=x_app_token,
        x_api_key=x_api_key,
        authorization=authorization,
        x_request_id=x_request_id,
        response=response,
    )


@router.post("/sheet-rows")
async def analysis_sheet_rows(
    request: Request,
    body: Dict[str, Any] = Body(default_factory=dict),
    mode: str = Query(default="", description="Optional mode hint for engine/provider"),
    include_matrix_q: Optional[bool] = Query(default=None, alias="include_matrix"),
    token: Optional[str] = Query(default=None, description="Auth token (query only if allowed)"),
    x_app_token: Optional[str] = Header(default=None, alias="X-APP-TOKEN"),
    x_api_key: Optional[str] = Header(default=None, alias="X-API-Key"),
    authorization: Optional[str] = Header(default=None, alias="Authorization"),
    x_request_id: Optional[str] = Header(default=None, alias="X-Request-ID"),
    response: Response = None,  # type: ignore[assignment]  # [V6-RECEIPT] the framework's own response (status header)
) -> Dict[str, Any]:
    return await _analysis_sheet_rows_impl(
        request=request,
        body=body,
        mode=mode,
        include_matrix_q=include_matrix_q,
        token=token,
        x_app_token=x_app_token,
        x_api_key=x_api_key,
        authorization=authorization,
        x_request_id=x_request_id,
        response=response,
    )


__all__ = [
    "router",
    "ANALYSIS_SHEET_ROWS_VERSION",
    "RESPONSE_SHAPE_COMPACT",
    "CORE_ENGINE_SOURCE",
    "CORE_GET_SHEET_ROWS_SOURCE",
]
