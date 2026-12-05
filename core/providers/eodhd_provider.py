#!/usr/bin/env python3
# core/providers/eodhd_provider.py
"""
================================================================================
v4.18.3 WHY (2026-10-11): explicitly retain USX as a USD-cent quote code
with TFB_OPP_FX_USX_SUBUNIT armed (DEFAULT OFF). Keep prices in cents;
the opportunity resolver owns conversion to SAR. Unarmed canonicalization
retains the existing unknown-code uppercase pass-through byte-for-byte.

v4.18.2: producer-owned margin unit receipts (TFB-05).
Margins retain the supplier unit, raw scalar, source field and transform version
before caching. Native ProfitMargin and OperatingMarginTTM carry fractions;
explicit percent strings normalize once, and computed ratios retain fractions.
Bare nonstandard GrossMargin/OperatingMargin aliases retain the prior configured
transform for analysis with UNKNOWN units; their magnitude cannot prove a unit.
Unit basis distinguishes field contracts, explicit percentages, computed ratios
and configured transforms. Negative values and fractions above 100% remain
intact. Legacy numeric behavior remains available with unknown-unit receipts.
The retained v4.15.0 historical assumption that all Highlights margins are
percent points is superseded for margins by this source-specific policy.
Fundamentals cache/single-flight keys include the normalization version, so a mode switch or
an old unversioned entry cannot rebrand cached legacy values as fractions.

v4.18.1: redact 401/403 body hints exported into error rows. Classification
keeps its original raw 200-character input; quota, auth and breaker behavior
remain unchanged.

EODHD Provider — v4.15.0 (UNIT-AWARE PERCENT CONVERSION: the magnitude guess
                          that silently inflated every sub-1.5% value by 100x
                          is retired)

v4.15.0 — WHY (evening export 2026-07-12; proven from the sheet's OWN numbers)
--------------------------------------------------------------------------------
_frac_from_percentish() decided a value's UNIT from its MAGNITUDE:

    if abs(f) > 1.5:  return f / 100.0      # "looks like percent points"
    return f                                # "looks like a fraction already"

A magnitude cannot carry a unit. EODHD's Highlights / SplitsDividends return
these fields in PERCENT POINTS (4.93 == 4.93%), so the >1.5 branch is right for
the common case and the <=1.5 branch is a silent 100x inflation of EVERY value
whose true magnitude is under 1.5%:

    dividend_yield 4.93 -> >1.5  -> /100  -> 0.0493 = 4.93%   CORRECT
    dividend_yield 0.32 -> <=1.5 -> AS-IS -> 0.32   = 32.0%   *** 100x TOO BIG ***

Measured on the live sheet, every row cross-checked against ITS OWN other columns
(no external source required):

  dividend_yield  vs (payout_ratio x eps / price):
      204 / 515 rows (40%) overstated; median error 104.2x.
      NMM.US states a 32.0% yield, yet its own payout (1.69%) x EPS (11.85) /
      price (75.69) implies 0.26% — the row contradicts itself by 121x. NMM.US
      was the largest ADD in that evening's brief (1,992 SAR, 95% of freed cash).
  profit_margin   vs (EPS x MktCap/Price) / Revenue:
      24 / 674 rows (4%) overstated; all ~100x; all eodhd.

Break rate per field is just P(true value < 1.5%): dividend_yield fails 40% of
the time (many equities yield under 1.5%), profit_margin only 4% (few firms run
a sub-1.5% net margin). Fingerprint: the sheet's Dividend Yield has a hard
ceiling at 1.4900 and Payout Ratio at exactly 1.5000 — NOTHING survives above the
threshold, because anything above it is what gets divided.

DIRECTION OF THE ERROR PROVES THE UNIT. A fraction source physically CANNOT
produce a 100x-too-BIG value through this function: it either passes through
correctly, or — if >1.5 — gets divided, making it 100x too SMALL. The existence
of ~100x OVERSTATEMENTS therefore proves the source is percent points.

v4.15.0 — THE TRAP A NAIVE FIX WALKS INTO
--------------------------------------------------------------------------------
"Just always divide by 100" would be WORSE than the bug. Every call site merges
TWO sources with DIFFERENT units inside a single _first_present():

    roe = _frac_from_percentish(_first_present(
              highlights.get("ROE"),                     # PERCENT POINTS (15.3)
              _safe_div(net_income_ttm, total_equity),   # TRUE FRACTION  (0.153)
          ))

_frac_from_percentish is not a sanity clamp — it is a unit RECONCILER forced to
serve two units through one variable. Always-dividing would take every locally
computed fallback (already a fraction) and make it 100x TOO SMALL, corrupting
precisely the rows where EODHD's Highlights are absent and the local computation
wins.

v4.15.0 — THE FIX: convert each source at ITS OWN unit, BEFORE the merge
--------------------------------------------------------------------------------
NEW _pct_points_to_frac(v) : EODHD percent points -> fraction. ALWAYS /100.
NEW _already_frac(v)       : a value THIS module computed by division -> as-is.
NEW _pct_merge(pct, frac)  : the unit-aware merge. Provider value still wins;
                             ONLY the unit handling changes.
NEW _eodhd_unit_aware_enabled() : kill-switch.

All 12 guessing sites now state their units explicitly. No magnitude test
survives anywhere in the percent path.

KILL-SWITCH: TFB_EODHD_UNIT_AWARE=0/false/off/no restores the v4.14.1 heuristic
BYTE-IDENTICALLY — _frac_from_percentish is retained verbatim and becomes the sole
code path when the switch is off. ZERO functions removed; 4 added.

REPORTED SEPARATELY (not fixed here — it changes behavior across the whole
universe and deserves its own review): data_engine_v2 defines
_V573_SANITIZATION_BOUNDS["dividend_yield"] = (0.0, 0.30) — a band that would
have NULLED all 155 out-of-range rows — but _apply_v572_sanitization() is called
ONLY from _compute_scores_local_fallback(). The net is never in the water on the
primary path. That is why a 32% yield reached the sheet unchallenged.

EODHD Provider — v4.13.0 (CONTAMINATION DEFENSE: PROVIDER SENTINEL SCRUB +
                          PREV-CLOSE COHERENCE GUARD + ENGINE PATCH-BIND
                          REALIGNMENT)
            carrying v4.12.0 (TRUTHFUL BAR WITNESS FOR NON-US SYMBOLS +
                          BAR-DATE DISCLOSURE ON HISTORY PATH + RESPONSE
                          IDENTITY GUARD + ENGINE PICK-ORDER FIX +
                          PER-FAILURE PROVIDER-UNHEALTHY
                          SIGNAL + CIRCUIT BREAKER + HEALTH PROBE + SESSION
                          COUNTERS + MAY 2026 / v2.8.0 FAMILY ALIGNMENT)
================================================================================

v4.13.0 — CONTAMINATION DEFENSE (Fixes AS-1 / AS-2 / AS-3)
-----------------------------------------------------------------------
WHY (live workbook audit 2026-07-06, "Market_Share_Deepseek-V3" export
v29, cross-checked against exchange-primary quotes the same day):

AS-1 PROVIDER SENTINEL SCRUB (default ON, kill switch
TFB_EODHD_SENTINEL_SCRUB=0). Live evidence: 000660.KS served
previous_close=999999.9999 and week_52_high=999999.9999 while
current_price=2,343,000 was EXACT to the won (Yahoo/Google same-day:
close 2,343,000, prev 2,425,000, 52W high 2,987,000). Same corruption on
207940.KS and 012450.KS — every KRW instrument whose true value crosses
1,000,000. Downstream effect already in production: 207940.KS shipped a
fabricated +40.5% daily percent_change (price vs the 999999.9999
sentinel), poisoning momentum/volatility inputs. 999999.9999 is not a
price any instrument prints — it is a provider-side field ceiling — so
any float in [999999.0, 1000000.0) arriving in previous_close /
week-52 bounds / day-range fields is dropped to None with a
`eodhd_sentinel_dropped:<field>` warning. current_price is deliberately
NOT scrubbed: genuine 7-digit KRW prices flow through it correctly and
must keep doing so. Default ON is justified under the house rule (a fix
that enforces an already-documented control): the v4.7.3 ZB price-sanity
family already declares impossible price relationships droppable; a
literal ceiling constant is the least ambiguous member of that class.

AS-2 PREV-CLOSE COHERENCE GUARD (default OFF, enable with
TFB_EODHD_COHERENCE_GUARD=1). Live evidence: Global_Markets rows written
08:41–09:08 UTC today carry fields from DIFFERENT instruments inside one
row — NESR.US: current_price 318.52 / previous_close 27.90 /
percent_change −0.34% (consistent with none of the three); LDI.US:
current_price 61.57 with previous_close 1.23 and a loanDepot-shaped 52W
band. The v4.9.2 AO identity guard can only inspect `code` on the
real-time and fundamentals legs; a crossed payload that echoes the
requested code (or a crossed field pair assembled downstream) sails
through. This guard applies the SAME suspect-ratio test the 52W guard
already uses (v4.7.3 ZB thresholds) to the current_price ↔
previous_close pair on the merged composite: on a definite unit-class
disagreement it drops previous_close/prev_close AND the derived
price_change/percent_change, tagging `previous_close_incoherent_dropped`
so the row degrades honestly instead of shipping a fabricated day move.
OFF by default because it is a new behavioral gate (house rule: optional
behavior changes ship OFF); the operator flips it after review.

AS-3 ENGINE PATCH-BIND REALIGNMENT (default OFF, enable with
TFB_EODHD_ENGINE_PATCH_BIND=1). Live engine data_engine_v2 v5.108.1
discovers this provider via `_pick_provider_callable(mod,
"get_quote_async", "fetch_quote_async", "get_quote", "fetch_quote",
"quote_async", "quote", "get_unified_quote", "fetch")` — the v4.9.1 AL
alias `get_quote_patch` is NOT in that list, so the engine binds
`get_quote`, which RAISES on error; the engine swallows the exception
and receives `{}`. Net effect: the v4.9.0 AH per-failure
`provider_unhealthy:eodhd` markers and every `_build_error_patch_with_geo`
shell (including `provider_identity_mismatch:eodhd`) are DISCARDED on
the engine path — the exact defect v4.9.1 documented has regressed via
engine-side pick-order drift. This fix adds `get_quote_async` /
`fetch_quote_async` module aliases that, when the flag is ON, return the
patch dict (error shells intact, never raise); with the flag OFF they
delegate to the legacy raise-on-err `quote()` so engine behavior is
byte-identical to v4.12.1. OFF by default because restoring error shells
interacts with engine Fix AT (provider-attribution): flip this only
together with (or after) TFB_PROVIDER_ATTRIBUTION_FIX so a priceless
shell cannot claim a row's provenance.

v4.14.1 — EVIDENCE CORRECTION (documentation only; ZERO code change)
-----------------------------------------------------------------------
CORRECTION: the v4.14.0 AO-3 WHY below states "no production ENV record
shows it ever flipped". Emad verified in the Render dashboard
(2026-07-08) that TFB_EODHD_IDENTITY_GUARD=1 IS set — the v4.9.2 guard
WAS active in production. The record is corrected: the guard did its
declared-mismatch job; the live provider-side leak was therefore the
AO-4 leniency hole ALONE (throttle-storm partial payloads carrying a
foreign General.Name with NO General.Code — unconvictable by design,
cached 6h, matching the two independent foreign identities observed on
the duplicated AAPL rows in the v36 audit). The AO-3 default flip is
RETAINED as defense-in-depth hygiene — a safety control's shipped
default should match its production requirement, and the explicit
ENV=1 continues to govern regardless. AO-4 remains the operative fix.
The _identity_guard_enabled docstring is corrected accordingly.
Behavior is byte-identical to v4.14.0.

Version: PROVIDER_VERSION = "4.14.1". All v4.14.0 and earlier WHY
blocks below are preserved verbatim. Zero functions removed
(AST-verified).

v4.14.0 — IDENTITY GUARD ACTIVE BY DEFAULT + UNDECLARED-IDENTITY
QUARANTINE (Fix AO-3 / AO-4)
-----------------------------------------------------------------------
WHY (v36 audit conviction, 2026-07-08): freshly rebuilt sheet rows carried
a correct per-symbol quote with a FOREIGN name/sector/market_cap (AAPL @
310.66 named "Arbor Realty Trust" and, in a duplicate row, "Dropbox,
Inc."). Engine-side the leak was the unguarded fundamentals-fallback
channel (data_engine_v2 v5.112.0 Fix AW closes it). Provider-side audit
of THIS file found the two co-roots:
  AO-3  _identity_guard_enabled() shipped DEFAULT OFF
        (TFB_EODHD_IDENTITY_GUARD, "0"), and no production ENV record
        shows it ever flipped — the entire v4.9.2 crossed-response
        defense (built from the 2026-07-04 ~425-row GM conviction) has
        been INERT in production. Crossed payloads entered unchecked and
        fund_cache's 6-hour TTL amplified each event into hours of
        poisoned serves, re-seeding after every restart. FIX: default
        flipped to ON, per the v4.12.0 precedent ("a witness known to
        lie must not be the default"). Kill switch preserved:
        TFB_EODHD_IDENTITY_GUARD=0 restores the unguarded v4.13.0 parse
        byte-identically.
  AO-4  Even guarded, the v4.9.2 helper is lenient by design: an
        ABSENT General.Code -> "no judgement". Under the documented
        throttle-storm partial payloads this lets a foreign
        General.Name ride in with no way to convict it. FIX: an
        undeclared payload now forfeits its identity fields — name /
        exchange / currency / country / sector / industry are stripped
        at a single pre-cache choke (numerics, the endpoint's purpose,
        still flow) and the row is tagged eodhd_identity_unverified
        (substring-safe: no cap/forecast/target/roi/drop/reject).
        Mirrors engine Fix AW-2 so the seam is defended on both sides;
        identity for such rows falls to the priced-provider patch, the
        Yahoo pass, or an honest name_unresolved blank.
Scope: fetch_quote untouched (real-time payloads carry no name — no
identity to quarantine; a code-absent real-time price remains an
accepted, documented residual). No schema, order, or flow change
elsewhere. Zero functions removed (AST-verified).

Version: PROVIDER_VERSION = "4.14.0". All v4.13.x and earlier WHY blocks
below are preserved verbatim. Zero functions removed (AST-verified).

Version: PROVIDER_VERSION = "4.13.0". All v4.12.x and earlier WHY blocks
below are preserved verbatim. Zero functions removed (AST-verified).

v4.12.1 — EVIDENCE CORRECTION (documentation only; ZERO code change)
-----------------------------------------------------------------------
RETRACTION: the v4.12.0 WHY below accuses this provider's real-time
`timestamp` of "stamping FRESH on weeks-old prices" for 4503.T, citing
TradingEconomics 2,553.50 as market truth. Exchange-primary sources
(finance.yahoo.co.jp real-time 2026-07-06: 2,190.5, prev close 2,152 on
07/03; Kabutan: 2,152.0 at the 07/03 close) prove the EODHD price AND
its witness were both CORRECT — the 06:30 UTC stamp was a genuine Tokyo
intraday tick time on a genuine price. The wrong series belonged to the
external crawl anchors, not to EODHD. The v4.12.0 mechanism is retained
(harmless; a truthful-ledger witness remains a sound default) but its
motivating conviction is withdrawn. The provider is owed the record
stating: for 4503.T it was truthful throughout.

v4.12.0 — TRUTHFUL BAR WITNESS FOR NON-US SYMBOLS (Fix AR-4)
-----------------------------------------------------------------------
WHY (live conviction 2026-07-06, Render shell probe): 4503.T served at
2,208 JPY — market 2,553.50 (TradingEconomics, same hour), -13.5% — with
ZERO gate tags. The real-time payload's `timestamp` is EODHD's own
"as-of" epoch and it stamps FRESH on weeks-old prices for non-US
exchanges, so the engine's bar-age gate (which trusts the provider's
self-reported bar time) is blind exactly where it is needed most. The
party serving the stale price was also supplying the witness.
FIX: the composite patch already carries `history_last_utc` — the date
of the last bar in EODHD's OWN EOD ledger (fetched by the history-stats
leg, cached at EODHD_HISTORY_TTL; ZERO new HTTP). For any symbol that is
not `.US`, the shipped `timestamp` witness is now normalized AFTER the
sub-patch merge:
  - if the current witness is already DATE-shaped (YYYY-MM-DD — i.e. the
    v4.11.0 history-path disclosure), it is trusted and kept;
  - else if `history_last_utc` is date-shaped, it REPLACES the epoch —
    the EOD ledger cannot stamp itself fresh;
  - else the epoch witness is DROPPED: shipping no witness is honest
    ignorance; shipping a lying one blinded the gate (4503.T case).
US symbols keep the epoch unchanged (proven exact: ADAM.US to the cent).
With a truthful witness, 4503.T trips the gate -> Fix AR-2 fails over to
Yahoo -> real price or an honest block. KILL SWITCH:
TFB_EODHD_EOD_WITNESS=0 restores the v4.11.0 witness byte-identically
(DEFAULT ON — a witness known to lie must not be the default). Version
constant bumped to 4.12.0.

v4.11.0 — BAR-DATE DISCLOSURE ON THE HISTORY PATH (Fix AR support)
-----------------------------------------------------------------------
WHY: the 2026-07-05 audit verified EODHD serving months-old closes AS the
live quote for non-US exchanges (4503.T 2,152 JPY vs 2,553.50 market,
-15.7%; 0016.HK ~-16%) — rows that reached the sheet with DQ=100 and fresh
stamps. The real-time path ALREADY discloses the payload's own time
(`"timestamp"` from the response's timestamp/date fields, v-existing
behavior, unchanged here); the internal HISTORY path did not — it set
current_price from the last bar close and disclosed nothing about that
bar's date, leaving the engine blind to its age.
FIX (disclosure only — no price, order, guard, or flow change):
  - The history-path patch now emits `"timestamp": last_hist_dt` (the
    exchange-local YYYY-MM-DD of the last close used). The engine
    (data_engine_v2 v5.104.0, Fix AR) canonicalizes both paths' timestamp
    into `price_bar_ts` and gates on it (TFB_GATE_PROVIDER_BAR_AGE).
    Engine gate OFF -> the field is inert; provider behavior is otherwise
    byte-identical to v4.10.0.
  - `PROVIDER_VERSION = "4.11.0"`.

v4.9.2 — RESPONSE IDENTITY GUARD (Jul 4, 2026)
-----------------------------------------------------------------------
WHY: production sheets on 2026-07-04 carried ~425 Global_Markets rows
(plus 52 Market_Leaders rows) where one company's full payload (name,
price, fundamentals) sat under a DIFFERENT requested ticker — e.g.
1080.SR (Arab National Bank) showing Grab Holdings, BIMAS.IS showing
Uber, 4163.SR showing Comcast. Clean-room isolation + 11-symbol
concurrent Render Shell tests reproduced NOTHING, and source audit of
the engine fan-out, cache keys, snapshot store, and to_eodhd_symbol
found no many-to-one collapse — the crossing is a rare wrong-response-
to-caller event under production throttle-storm concurrency (HTTP/2
retry layer), then AMPLIFIED into permanence by three cache layers
(provider TTL cache, engine row cache, engine _store_sheet_snapshot
last-good persistence) and by the sync's v6.19.0 symbol-persistence.
Root-cause chasing at the transport layer is not verifiable from this
codebase; the durable fix is a CHOKE-POINT GUARD: both parse paths
currently IGNORE the identity the response itself declares (`code` on
real-time, `General.Code`/`General.Exchange` on fundamentals) and stamp
the requested symbol onto whatever payload arrived. v4.9.2 checks that
declared identity against the requested normalized symbol and, on a
definite mismatch, DROPS the payload: returns the standard
_build_error_patch_with_geo error patch (so the engine falls through to
its next provider / history exactly like any other EODHD failure),
tags `provider_identity_mismatch:eodhd` in warnings for sheet-level
visibility, logs a WARNING with got/want, and never writes the foreign
payload into quote_cache / fund_cache — a crossed response can no
longer poison the caches, the engine snapshots, or the sheet.

  AO  NEW `_identity_guard_enabled()` env toggle and NEW pure helper
       `_response_identity_mismatch(sym, code, exchange)` (lenient:
       empty/absent declared identity -> no judgement; full-string OR
       base-ticker match -> pass; only a definite base mismatch drops).
       Guard wired into `fetch_quote` (checks payload `code`) and
       `fetch_fundamentals` (checks `General.Code` + `General.Exchange`)
       immediately after successful JSON, before any field extraction.
       ENV-GATED, DEFAULT OFF: with TFB_EODHD_IDENTITY_GUARD unset/0 the
       module is byte-identical to v4.9.1 in behavior. Health/circuit
       counters are deliberately NOT touched on a mismatch (a crossed
       response is not an EODHD auth/quota condition). Version bumps:
       PROVIDER_VERSION="4.9.2", UA_DEFAULT updated, banner retitled.
       Every v4.9.1 function carried verbatim; none removed; 2 added.

v4.9.1 — ENGINE PICK-ORDER FIX (May 12, 2026)
-----------------------------------------------------------------------
v4.9.0 added `provider_unhealthy:eodhd` to every auth-class error patch
via `_build_error_patch_with_geo`. Post-deploy verification confirmed
those markers are NEVER appearing in production sheet rows or in
`/v1/schema/provider-health.total_observations` — even though the
provider is clearly producing the markers in its error patches.

Root cause: engine v5.61.0's `_fetch_patch` discovers a provider's
callable via `_pick_provider_callable` with this preference order:

    ("get_quote_patch", "fetch_quote", "get_quote", "fetch_patch")

eodhd_provider does NOT define `get_quote_patch`, so the engine falls
through to `fetch_quote`. The module-level `fetch_quote` is a thin
wrapper around `quote()` which **raises RuntimeError on err**:

    async def quote(symbol):
        patch, err = await client.fetch_quote(symbol)
        if err:
            raise RuntimeError(err)   # ← discards the error patch
        return patch

The engine catches the exception and returns None:

    try:
        patch = await _call_maybe_async(fn, symbol)
    except Exception as exc:
        await self.providers.record_failure(provider_name, str(exc))
        return None   # ← engine never sees the v4.9.0 marker

So the marker is correctly emitted by `_build_error_patch_with_geo`
and travels through `client.fetch_quote` → `client.fetch_quote_patch`
intact, but the engine never calls `fetch_quote_patch`. It calls the
raising variant and the patch is thrown on the floor.

This also explains the cross-provider asymmetry observed in production:
yahoo's failure warnings (`quote:SYMBOL:HTTP 403`) DO surface on the
sheet because yahoo_provider exposes `get_quote_patch` (which the
engine matches first). eodhd's failures don't surface because the
engine's first matching name (`fetch_quote`) raises instead.

v4.9.1 closes the gap with a single-line behavioral change:

  AL  NEW module-level `get_quote_patch(symbol, ...)` alias.
       Routes to the existing `fetch_quote_patch` so engine's
       `_pick_provider_callable` will match `get_quote_patch` first
       (its preferred name) and receive the error patch with the
       v4.9.0 `provider_unhealthy:eodhd` marker intact. Added to
       `__all__`. No behavioral change to any existing function —
       `fetch_quote` / `quote` / `get_quote` still raise on err
       (their historical contract is preserved).

  AM  Runtime log tags bumped `[eodhd v4.9.0]` -> `[eodhd v4.9.1]`.

  AN  Version bumps: PROVIDER_VERSION="4.9.1", UA_DEFAULT updated,
       file section header updated.

[PRESERVED — strictly] All v4.9.0 / v4.8.0 / v4.7.x / v4.6.0 behavior,
signatures, env vars, cache keys, schema fields, alias mappings, method
names, AND the v4.8.0 circuit-breaker state machine + thresholds +
half_open probe + diagnose_health() + get_provider_stats(). v4.9.1 is
PURELY ADDITIVE: a single new function `get_quote_patch` plus version
bumps. Public API surface unchanged (extension only). No removals from
__all__; one addition.

================================================================================

v4.9.0 — PER-FAILURE PROVIDER-UNHEALTHY SIGNAL (May 12, 2026)
-----------------------------------------------------------------------
v4.8.0 added a circuit breaker that opens after 8 consecutive AuthError
or IpBlocked failures and, on entering the OPEN state, emits the
cross-provider `provider_unhealthy:eodhd` marker via
`_build_circuit_open_patch()`. Engine v5.61.0+ consumes that marker
through its `_ProviderHealthRegistry` and routes around the unhealthy
primary on subsequent fetches.

In production, however, the breaker NEVER reaches its 8-consecutive
threshold. Each symbol triggers three concurrent calls in
`fetch_enriched_quote_patch` — `real-time/`, `fundamentals/`, and
`eod/` — and in many real failure modes only SOME endpoints 403 while
others return 200. `_ProviderHealth.record_success()` resets
`consecutive_auth_errors` to 0 on every successful call, so the
threshold is functionally unreachable while partial failures persist.
Live diagnostics confirm this: the engine's
`provider_unhealthy_markers.total_observations` stays at 0 even when
every row's Warnings column carries HTTP 403 markers from `eod/` calls
and downstream fields collapse silently.

v4.9.0 closes the gap by emitting the unhealthy marker on EACH
individual auth-class failure, not just when the breaker opens:

  AH  `_build_error_patch_with_geo` enhancement.
       When the error code indicates `auth_error` or `ip_blocked`, the
       function now adds `provider_unhealthy:eodhd` to the patch's
       warnings list, alongside the existing `fetch_failed:<err>` tag.
       Engine v5.61.0+'s `_observe_provider_unhealthy_markers` reads
       this marker and calls `_ProviderHealthRegistry.record_unhealthy(
       "eodhd")` with a 300s TTL (default, env-configurable via
       `ENGINE_PROVIDER_UNHEALTHY_TTL_SEC`). The registry is
       idempotent: subsequent auth failures within the TTL refresh it;
       after 300s with no auth errors the marker auto-expires and the
       engine restores eodhd to its preferred chain position.

       Granularity by error class:
         - AuthError    -> EMIT (decisive provider-broken signal)
         - IpBlocked    -> EMIT (decisive provider-broken signal)
         - RateLimited  -> do NOT emit (transient, retries handle it)
         - NotFound     -> do NOT emit (symbol-specific, not provider)
         - NetworkError -> do NOT emit (transient)
         - CircuitOpen  -> EMIT via _build_circuit_open_patch (existing
                           v4.8.0 behavior, preserved verbatim)

  AI  `fetch_quote_patch` alias fallback path.
       The fallback error patch built in `fetch_quote_patch` when
       `fetch_quote` returns empty (historically dead code in v4.8.0
       because fetch_quote always returns a non-empty patch) now also
       carries `provider_unhealthy:eodhd` when the upstream error
       indicates an auth-class failure. Preserves consistency with
       `_build_error_patch_with_geo`.

  AJ  Runtime log tags updated to `[eodhd v4.9.0]`.
       Helps operators correlate logs to the active version. Existing
       structured-diagnostics log lines from v4.8.0 are preserved
       byte-identical except for the version tag.

  AK  Version bump to 4.9.0 across PROVIDER_VERSION, UA_DEFAULT, and
       the file's section header. VERSION constant follows.

[PRESERVED — strictly] All v4.8.0 / v4.7.3 / v4.7.2 / v4.7.1 / v4.7.0 /
v4.6.0 behavior, signatures, env vars, cache keys, schema fields,
alias mappings, method names, AND the v4.8.0 circuit-breaker state
machine + thresholds + half_open probe behavior + diagnose_health() +
get_provider_stats(). v4.9.0 is purely additive: the breaker still
trips at 8-consecutive (and still emits `circuit_open` then), but
auth/IP failures now signal the engine immediately via the warning
marker WITHOUT waiting for the threshold. Public API surface
unchanged. No removals from __all__.

No new env variables in v4.9.0. The marker's TTL and demote/skip
semantics live on the engine side (v5.61.0+) and are governed by:
  - ENGINE_PROVIDER_UNHEALTHY_TTL_SEC  (default: 300)
  - ENGINE_PROVIDER_UNHEALTHY_DEMOTE   (default: 1)
  - ENGINE_PROVIDER_UNHEALTHY_SKIP     (default: 0)

================================================================================

v4.8.0 — OPERATOR-VISIBLE PROVIDER HEALTH (May 12, 2026)  [PRESERVED]
-----------------------------------------------------------------------
v4.7.3 had excellent per-request 403 body parsing (auth_error /
quota_or_rate_limit / ip_blocked classification) and cross-provider
warnings alignment, but operators had no way to detect the
"systematically broken" state where every request silently 403s.
Without that signal, the engine kept hammering EODHD for the full
~1,929-symbol refresh batch while every row fell back to Yahoo —
masking what was actually a single root-cause auth failure as
"~30 downstream catchall fields per row".

v4.8.0 added the missing surface:

  AA  NEW `_ProviderHealth` async-safe state class.
       Tracks consecutive auth/IP failures and cumulative session
       counters. Lives at module level (singleton scope, in-memory,
       reset on process restart). All mutations are guarded by an
       asyncio.Lock so concurrent fetches don't race.

       Tracked state:
         - circuit_state: "closed" | "open" | "half_open"
         - consecutive_auth_errors
         - consecutive_ip_blocks
         - last_success_at / last_failure_at / last_failure_class
         - circuit_opened_at
         - Cumulative counters: total_requests, success_count,
           auth_error_count, ip_block_count, rate_limit_count,
           network_error_count

       Method surface:
         - await begin_request()   -> True if request can proceed
         - await record_success()
         - await record_failure(error_class)
         - await snapshot()        -> dict
         - await is_open()         -> bool

  AB  NEW circuit-breaker integration in `_request_json`.
       Before each HTTP call, `_request_json` checks the health
       state via `begin_request()`. If the circuit is OPEN, returns
       immediately with `("circuit_open", "circuit_open")` — no API
       hit, no retry, no token bucket consumption. After the call,
       success/failure is recorded via `record_*` so the breaker can
       open or close itself based on actual outcomes.

       Default thresholds (env-configurable):
         - EODHD_CIRCUIT_BREAKER_ENABLE = 1
         - EODHD_CIRCUIT_AUTH_THRESHOLD = 8
           (consecutive auth_errors OR ip_blocks before opening)
         - EODHD_CIRCUIT_BACKOFF_SEC = 300  (5 minutes)

       Lifecycle:
         closed --(N consecutive AuthError|IpBlocked)--> open
         open   --(BACKOFF_SEC elapsed)----------------> half_open
         half_open --(1 success)-----------------------> closed
         half_open --(1 failure)-----------------------> open

  AC  NEW `circuit_open` warnings on patches.
       When the circuit is OPEN, every patch returned by
       fetch_quote / fetch_fundamentals / fetch_history_stats
       carries:
         - warnings: ["circuit_open", "provider_unhealthy:eodhd"]
         - error: "circuit_open"
         - last_error_class: "CircuitOpen"
         - data_quality: "MISSING"

       The engine's provider chain logic can detect this marker
       and route subsequent fetches directly to Yahoo without
       waiting for N more 403s.

  AD  NEW module-level `diagnose_health()` function.
       Probes a known-stable symbol (default AAPL.US, configurable
       via EODHD_HEALTH_PROBE_SYMBOL) and returns a structured
       health report suitable for ops dashboards or operator menu
       items.

  AE  NEW module-level `get_provider_stats()` function.
       Returns the cumulative session counters as a dict. Lightweight,
       no API call.

================================================================================

v4.7.3 — CROSS-PROVIDER ALIGNMENT (May 11, 2026)  [PRESERVED]
-----------------------------------------------------------------------
  ZA  Top-level `warnings: List[str]` on every patch.
  ZB  Currency-sanity guard on merged 52W bounds.
  ZC  `last_error_class` field on full-fail returns.
  ZD  Version bump to 4.7.3.

v4.7.2 — POST-v5.57.0 RESILIENCE & DIAGNOSTIC IMPROVEMENTS  [PRESERVED]
v4.7.1 — PROVIDER-LAYER QUIET CORRECTIONS                  [PRESERVED]
v4.7.0 — PROVIDER-LAYER FIXES FROM PRODUCTION SHEET AUDIT  [PRESERVED]

================================================================================

May 2026 / v2.8.0 family alignment
----------------------------------
This provider aligns with:
  - core/sheets/schema_registry    v2.8.0
  - core/data_engine_v2            v5.61.0 (consumes `provider_unhealthy:eodhd`
                                            warning marker via
                                            _ProviderHealthRegistry —
                                            v4.9.0 fires the marker on each
                                            auth-class failure)
  - core/scoring                   v5.2.5
  - core/reco_normalize            v7.2.0
  - core/scoring_engine            v3.4.2
  - core/insights_builder          v7.0.0
  - core/analysis/criteria_model   v3.1.0
  - core/analysis/top10_selector   v4.12.0
  - core/investment_advisor_engine v4.4.0
  - core/investment_advisor        v5.3.0
  - core/candlesticks              v1.0.0
  - yahoo_fundamentals_provider    v6.1.0
  - yahoo_chart_provider           v8.2.0
  - enriched_quote (core)          v4.3.0

================================================================================
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import random
import re
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple, Union

from core.secret_redaction import redact_text

import httpx

logger = logging.getLogger("core.providers.eodhd_provider")
logger.addHandler(logging.NullHandler())

PROVIDER_NAME = "eodhd"


# =============================================================================
# v4.7.0 — Currency-code canonicalization (ISSUE-A, ISSUE-B)
# (PRESERVED byte-identical in v4.8.0 and v4.9.0)
# =============================================================================
#
# EODHD returns several non-ISO currency codes that need normalization
# before downstream consumers (data_engine_v2 v5.60.0 _SUBUNIT_EXCHANGES,
# scoring.py, sheet display) can reliably reason about them.

_CURRENCY_CODE_CANONICAL: Dict[str, str] = {
    # v4.18.3 WHY: USD cents keep their price unit. Do not relabel USX as
    # USD; the opportunity resolver performs the /100 conversion when armed.
    "USX": "USX",
    # GBP / pence
    "GBP": "GBP",
    "GBp": "GBX", "GBX": "GBX",
    # ZAR / cents
    "ZAR": "ZAR",
    "ZAc": "ZAC", "ZAC": "ZAC",
    # ILS / agorot
    "ILS": "ILS",
    "ILa": "ILA", "ILA": "ILA",
    # Kuwaiti Dinar
    "KWF": "KWD", "KD": "KWD", "KWD": "KWD",
    # Indonesian Rupiah
    "Rp": "IDR", "IDR": "IDR",
    # Malaysian Ringgit
    "RM": "MYR", "MYR": "MYR",
    # v4.7.2 YC: expanded loose-code aliases
    "EGP": "EGP", "Egp": "EGP",
    "AED": "AED", "AEd": "AED", "Dh": "AED",
    "QAR": "QAR", "Qar": "QAR", "QR": "QAR",
    "SAR": "SAR", "Sar": "SAR", "SR": "SAR",
    "JPY": "JPY", "JPy": "JPY", "Yen": "JPY",
    "CNY": "CNY", "CNy": "CNY", "RMB": "CNY", "Rmb": "CNY",
    "INR": "INR", "INr": "INR", "Rs": "INR",
    "TWD": "TWD", "TWd": "TWD", "NT$": "TWD",
    "HKD": "HKD", "HKd": "HKD", "HK$": "HKD",
    "BRL": "BRL", "BRl": "BRL", "R$": "BRL",
    "MXN": "MXN", "MXn": "MXN", "Mex$": "MXN",
}


def _canonicalize_currency_code(code: Any) -> Optional[str]:
    """v4.7.0 ISSUE-A / ISSUE-B: Map EODHD's loose currency codes to ISO."""
    s = safe_str(code)
    if not s:
        return None
    s = s.strip()
    if not s:
        return None
    su = s.upper()
    if su == "USX" and (os.getenv("TFB_OPP_FX_USX_SUBUNIT") or "").strip().lower() \
            not in {"1", "true", "yes", "on"}:
        return su  # legacy unknown-code pass-through, preserving cents prices
    if s in _CURRENCY_CODE_CANONICAL:
        return _CURRENCY_CODE_CANONICAL[s]
    if su in _CURRENCY_CODE_CANONICAL:
        return _CURRENCY_CODE_CANONICAL[su]
    return su


# =============================================================================
# v4.7.0 — Suffix-derived geo defaults (ISSUE-C)
# (PRESERVED byte-identical in v4.8.0 and v4.9.0)
# =============================================================================

_GEO_BY_SUFFIX: Dict[str, Tuple[str, str, str]] = {
    ".L":       ("United Kingdom", "GBX", "LSE"),
    ".LSE":     ("United Kingdom", "GBX", "LSE"),
    ".LN":      ("United Kingdom", "GBX", "LSE"),
    ".JSE":     ("South Africa",   "ZAC", "JSE"),
    ".ZA":      ("South Africa",   "ZAC", "JSE"),
    ".TA":      ("Israel",         "ILA", "TASE"),
    ".TASE":    ("Israel",         "ILA", "TASE"),
    ".DE":      ("Germany",        "EUR", "XETRA"),
    ".XETRA":   ("Germany",        "EUR", "XETRA"),
    ".XETR":    ("Germany",        "EUR", "XETRA"),
    ".ETR":     ("Germany",        "EUR", "XETRA"),
    ".F":       ("Germany",        "EUR", "Frankfurt"),
    ".BE":      ("Germany",        "EUR", "Berlin"),
    ".PA":      ("France",         "EUR", "Euronext Paris"),
    ".FP":      ("France",         "EUR", "Euronext Paris"),
    ".AS":      ("Netherlands",    "EUR", "Euronext Amsterdam"),
    ".BR":      ("Belgium",        "EUR", "Euronext Brussels"),
    ".LS":      ("Portugal",       "EUR", "Euronext Lisbon"),
    ".MC":      ("Spain",          "EUR", "BME Spain"),
    ".MA":      ("Spain",          "EUR", "BME Spain"),
    ".MI":      ("Italy",          "EUR", "Borsa Italiana"),
    ".IM":      ("Italy",          "EUR", "Borsa Italiana"),
    ".VI":      ("Austria",        "EUR", "Wiener Boerse"),
    ".SW":      ("Switzerland",    "CHF", "SIX Swiss"),
    ".VX":      ("Switzerland",    "CHF", "SIX Swiss"),
    ".CO":      ("Denmark",        "DKK", "Nasdaq Copenhagen"),
    ".ST":      ("Sweden",         "SEK", "Nasdaq Stockholm"),
    ".OL":      ("Norway",         "NOK", "Oslo Bors"),
    ".HE":      ("Finland",        "EUR", "Nasdaq Helsinki"),
    ".T":       ("Japan",          "JPY", "Tokyo"),
    ".TYO":     ("Japan",          "JPY", "Tokyo"),
    ".HK":      ("Hong Kong",      "HKD", "HKEX"),
    ".HKG":     ("Hong Kong",      "HKD", "HKEX"),
    ".SS":      ("China",          "CNY", "Shanghai"),
    ".SZ":      ("China",          "CNY", "Shenzhen"),
    ".KS":      ("South Korea",    "KRW", "KOSPI"),
    ".KQ":      ("South Korea",    "KRW", "KOSDAQ"),
    ".TW":      ("Taiwan",         "TWD", "TWSE"),
    ".NS":      ("India",          "INR", "NSE India"),
    ".NSE":     ("India",          "INR", "NSE India"),
    ".BO":      ("India",          "INR", "BSE India"),
    ".BSE":     ("India",          "INR", "BSE India"),
    ".AX":      ("Australia",      "AUD", "ASX"),
    ".ASX":     ("Australia",      "AUD", "ASX"),
    ".NZ":      ("New Zealand",    "NZD", "NZX"),
    ".TO":      ("Canada",         "CAD", "TSX"),
    ".V":       ("Canada",         "CAD", "TSX-V"),
    ".SA":      ("Brazil",         "BRL", "B3 Brazil"),
    ".MX":      ("Mexico",         "MXN", "BMV"),
    ".BA":      ("Argentina",      "ARS", "BCBA"),
    ".SN":      ("Chile",          "CLP", "Bolsa de Santiago"),
    ".KW":      ("Kuwait",         "KWD", "Boursa Kuwait"),
    ".QA":      ("Qatar",          "QAR", "Qatar Stock Exchange"),
    ".AE":      ("UAE",            "AED", "ADX/DFM"),
    ".DFM":     ("UAE",            "AED", "DFM"),
    ".ADX":     ("UAE",            "AED", "ADX"),
    ".EG":      ("Egypt",          "EGP", "EGX"),
    ".SR":      ("Saudi Arabia",   "SAR", "Tadawul"),
    ".TADAWUL": ("Saudi Arabia",   "SAR", "Tadawul"),
    ".US":      ("United States",  "USD", "NYSE/NASDAQ"),
}


def _suffix_derived_geo_defaults(symbol: str) -> Dict[str, Optional[str]]:
    """v4.7.0 ISSUE-C: Resolve country / currency / exchange from symbol suffix."""
    s = safe_str(symbol)
    if not s or "." not in s:
        return {"country": None, "currency": None, "exchange": None}
    suffix = "." + s.rsplit(".", 1)[1].upper()
    geo = _GEO_BY_SUFFIX.get(suffix)
    if not geo:
        return {"country": None, "currency": None, "exchange": None}
    country, currency, exchange = geo
    return {"country": country, "currency": currency, "exchange": exchange}


# =============================================================================
# v4.7.0 — EODHD-canonical suffix mapping (ISSUE-D)
# (PRESERVED byte-identical in v4.8.0 and v4.9.0)
# =============================================================================

_EODHD_SUFFIX_CANONICAL: Dict[str, str] = {
    ".L":      ".LSE",
    ".XETR":   ".XETRA",
    ".ETR":    ".XETRA",
    ".TASE":   ".TA",
}


def _canonicalize_eodhd_suffix(symbol_uppercased: str) -> str:
    """v4.7.0 ISSUE-D: Map alias suffixes (".L" -> ".LSE") to EODHD canonical."""
    if "." not in symbol_uppercased:
        return symbol_uppercased
    base, suffix_only = symbol_uppercased.rsplit(".", 1)
    suffix_dotted = "." + suffix_only
    canonical = _EODHD_SUFFIX_CANONICAL.get(suffix_dotted)
    if canonical:
        return base + canonical
    return symbol_uppercased


# =============================================================================
# v4.7.3 ZB — 52W bounds currency-sanity guard (cross-provider alignment)
# (PRESERVED byte-identical in v4.8.0 and v4.9.0)
# =============================================================================

_PRICE_RATIO_SUSPECT_HIGH_DEFAULT = 8.0
_PRICE_RATIO_SUSPECT_LOW_DEFAULT = 0.125


def _is_suspect_price_ratio(
    ref: Optional[float],
    candidate: Optional[float],
    ratio_high: float = _PRICE_RATIO_SUSPECT_HIGH_DEFAULT,
    ratio_low: float = _PRICE_RATIO_SUSPECT_LOW_DEFAULT,
) -> bool:
    """
    Return True if `candidate` is suspiciously far from `ref` (likely a
    currency/scale mismatch -- e.g. GBX value paired with a USD reference).
    """
    if ref is None or candidate is None:
        return False
    if ref <= 0 or candidate <= 0:
        return False
    ratio = candidate / ref
    return ratio >= ratio_high or ratio <= ratio_low


_EODHD_SENTINEL_LOW = 999999.0
_EODHD_SENTINEL_HIGH = 1000000.0

_SENTINEL_SCRUB_FIELDS: Tuple[str, ...] = (
    "previous_close", "prev_close",
    "week_52_high", "52w_high",
    "week_52_low", "52w_low",
    "day_high", "day_low",
    "day_open", "open",
)


def _is_provider_sentinel(v: Any) -> bool:
    """v4.13.0 AS-1: True when v is the EODHD field ceiling
    (any float in [999999.0, 1000000.0) — live form 999999.9999)."""
    f = safe_float(v)
    return f is not None and _EODHD_SENTINEL_LOW <= f < _EODHD_SENTINEL_HIGH


def _scrub_provider_sentinels(patch: Dict[str, Any]) -> List[str]:
    """v4.13.0 AS-1: null out sentinel-valued fields in-place and return
    the warning tags raised. NEVER touches current_price/price — genuine
    7-digit KRW prices (000660.KS = 2,343,000, verified exact 2026-07-06)
    flow through those keys and must keep doing so."""
    tags: List[str] = []
    if not isinstance(patch, dict):
        return tags
    for field in _SENTINEL_SCRUB_FIELDS:
        if field in patch and _is_provider_sentinel(patch.get(field)):
            patch[field] = None
            tag = f"eodhd_sentinel_dropped:{field}"
            if tag not in tags:
                tags.append(tag)
    return tags


def _validate_52w_bounds_merged(
    merged: Dict[str, Any],
    *,
    enabled: bool = True,
    ratio_high: float = _PRICE_RATIO_SUSPECT_HIGH_DEFAULT,
    ratio_low: float = _PRICE_RATIO_SUSPECT_LOW_DEFAULT,
) -> List[str]:
    """
    v4.7.3 ZB: Apply currency-mismatch guard to the merged 52W bounds.
    Mutates `merged` in place; returns a list of warning markers raised.
    """
    warnings: List[str] = []

    if not enabled:
        return warnings

    cp = safe_float(merged.get("current_price"))
    if cp is None or cp <= 0:
        return warnings

    hi = safe_float(merged.get("week_52_high"))
    lo = safe_float(merged.get("week_52_low"))

    if hi is not None and _is_suspect_price_ratio(cp, hi, ratio_high, ratio_low):
        warnings.append("week_52_high_unit_mismatch_dropped")
        merged["week_52_high"] = None
        merged["52w_high"] = None
        hi = None

    if lo is not None and _is_suspect_price_ratio(cp, lo, ratio_high, ratio_low):
        warnings.append("week_52_low_unit_mismatch_dropped")
        merged["week_52_low"] = None
        merged["52w_low"] = None
        lo = None

    # Sanity: high should be >= low
    if hi is not None and lo is not None and hi < lo:
        warnings.append("week_52_high_low_inverted")
        merged["week_52_high"] = lo
        merged["week_52_low"] = hi
        merged["52w_high"] = lo
        merged["52w_low"] = hi
        hi, lo = lo, hi

    # Informational: current_price should sit in the validated band
    if hi is not None and cp > hi * 1.05:
        warnings.append("current_price_outside_52w_range")
    elif lo is not None and cp < lo * 0.95:
        warnings.append("current_price_outside_52w_range")

    return warnings


# =============================================================================
# v4.9.0 AH — Per-failure provider-unhealthy detection helper
# =============================================================================
#
# Inspects an error string returned by `_request_json` and decides
# whether the failure class warrants emitting the cross-provider
# `provider_unhealthy:eodhd` warning marker.
#
# The marker is fired on ANY occurrence of an auth-class failure,
# without waiting for the circuit breaker to reach its 8-consecutive
# threshold. Engine v5.61.0+'s `_ProviderHealthRegistry` consumes the
# marker, applies its 300s TTL (idempotent — repeated firings refresh
# the same entry), and demotes/skips eodhd in subsequent chains.
#
# Granularity:
#   - "auth_error"  (HTTP 401/403 with auth body)   -> EMIT
#   - "ip_blocked"  (HTTP 401/403 with IP-block body) -> EMIT
#   - "quota_or_rate_limit" / "HTTP 429"            -> do NOT emit
#   - "HTTP 404 not_found"                          -> do NOT emit
#   - "network_error:..." / "HTTP 5xx"              -> do NOT emit
#   - "invalid_json_payload" / "bad_payload"        -> do NOT emit
#   - "circuit_open"                                -> handled separately
#                                                       by _build_circuit_open_patch

# --- v4.16.0 PLAN-RESTRICTED ISOLATION helpers (WHY: header block) ---------
_PLAN_RESTRICTED_TOKENS_DEFAULT: Tuple[str, ...] = (
    "not subscribed", "subscription", "your plan", "upgrade your",
    "not available for your", "plan does not", "not included in",
    "requires a higher", "paid plan",
)
_PLAN_RESTRICTED_CACHE: Dict[str, float] = {}


def _plan_restricted_isolation_enabled() -> bool:
    return (os.getenv("TFB_EODHD_PLAN_RESTRICTED_ISOLATION") or "1").strip().lower() not in {"0", "false", "off", "no"}


def _plan_restricted_ttl_sec() -> float:
    try:
        v = float((os.getenv("TFB_EODHD_PLAN_RESTRICTED_TTL_SEC") or "86400").strip())
        return min(max(v, 60.0), 7 * 86400.0)
    except Exception:
        return 86400.0


def _plan_restricted_tokens() -> Tuple[str, ...]:
    extra = [t.strip().lower() for t in (os.getenv("TFB_EODHD_PLAN_RESTRICTED_TOKENS") or "").split(",") if t.strip()]
    return _PLAN_RESTRICTED_TOKENS_DEFAULT + tuple(extra)


def _plan_restricted_applies(sc: int, is_ip_blocked: bool, body_low: str) -> bool:
    """v4.17.0 [P0-4]: plan-restricted isolation applies ONLY to HTTP 403.
    A 401 — even with subscription wording — is an account/authentication
    failure and must keep feeding AuthError + provider health."""
    return (sc == 403
            and _plan_restricted_isolation_enabled()
            and (not is_ip_blocked)
            and _body_indicates_plan_restricted(body_low))


def _body_indicates_plan_restricted(body_low: str) -> bool:
    """True iff the (lowercased) 401/403 body matches the subscription-gap
    class. Callers MUST test quota/rate first — precedence is preserved by
    call order in the classifier, not here."""
    if not body_low:
        return False
    return any(tok in body_low for tok in _plan_restricted_tokens())


def _plan_restricted_cache_active(endpoint: str) -> bool:
    try:
        exp = _PLAN_RESTRICTED_CACHE.get(endpoint)
        return bool(exp is not None and exp > time.monotonic())
    except Exception:
        return False


def _plan_restricted_cache_set(endpoint: str) -> None:
    try:
        _PLAN_RESTRICTED_CACHE[endpoint] = time.monotonic() + _plan_restricted_ttl_sec()
    except Exception:
        pass


_PROVIDER_UNHEALTHY_TRIGGER_TOKENS: Tuple[str, ...] = (
    "auth_error",
    "ip_blocked",
)


def _err_indicates_provider_unhealthy(err_code: Any) -> bool:
    """
    v4.9.0 AH: Return True if `err_code` indicates an auth-class
    failure that should fire the per-failure `provider_unhealthy:eodhd`
    marker. Case-insensitive substring match.
    """
    s = safe_str(err_code)
    if not s:
        return False
    sl = s.lower()
    return any(tok in sl for tok in _PROVIDER_UNHEALTHY_TRIGGER_TOKENS)


def _build_error_patch_with_geo(
    sym_raw: str,
    sym_norm: str,
    err_code: str,
    *,
    extra_warnings: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """
    v4.7.0 ISSUE-C / v4.7.3 ZA: Build a non-empty error patch that
    carries suffix-derived country/currency/exchange so the merged row
    arrives at data_engine_v2 with correct geo even when EODHD's
    endpoints failed.

    v4.7.3: also carries a structured `warnings` list with a
    fetch-failure marker plus any caller-provided field-level flags.

    v4.9.0 AH: when `err_code` indicates `auth_error` or `ip_blocked`,
    the patch also carries the cross-provider `provider_unhealthy:eodhd`
    marker. Engine v5.61.0+'s `_observe_provider_unhealthy_markers`
    extracts this from `warnings` and registers eodhd as unhealthy in
    `_ProviderHealthRegistry` immediately — without waiting for the
    circuit breaker's 8-consecutive threshold. Idempotent: repeated
    firings within the engine's TTL window (default 300s) refresh the
    same registry entry.
    """
    geo = _suffix_derived_geo_defaults(sym_raw)
    warnings_out: List[str] = [f"fetch_failed:{err_code}"]

    # v4.9.0 AH: per-failure provider-unhealthy signal.
    if _err_indicates_provider_unhealthy(err_code):
        warnings_out.append("provider_unhealthy:eodhd")

    if extra_warnings:
        for w in extra_warnings:
            if w and w not in warnings_out:
                warnings_out.append(w)
    return _clean_patch(
        {
            "symbol": sym_raw,
            "symbol_normalized": sym_norm,
            "provider": PROVIDER_NAME,
            "data_source": PROVIDER_NAME,
            "country": geo["country"],
            "currency": geo["currency"],
            "exchange": geo["exchange"],
            "error": err_code,
            "data_quality": "MISSING",
            "warnings": warnings_out,  # v4.7.3 ZA + v4.9.0 AH
            "last_updated_utc": _utc_iso(),
            "last_updated_riyadh": _riyadh_iso(),
        }
    )


# =============================================================================
# v4.9.0 — Constants and version
# =============================================================================

# =============================================================================
# v4.10.0 — QUOTA-BLACKOUT HARDENING (owner greenlight 2026-07-05; full history
# remains in the module docstring above, carried verbatim)
# -----------------------------------------------------------------------------
# WHY: 2026-07-05 the 100,000/day EODHD limit was fully exhausted and the
# provider went dark for the rest of the day. Two structural contributors
# lived HERE:
#   (1) fund_cache maxsize was HARDCODED at 3,000 slots against a 4,400+
#       symbol universe -> permanent eviction thrash, so 10x-billed
#       fundamentals re-fetched all day (x2 gunicorn workers, and every
#       deploy wiped all caches). quote/hist sizes had the same problem.
#   (2) Nothing stopped the burn: the provider ran until EODHD refused it.
# WHAT:
#   A. Cache sizes are env-configurable with universe-sized defaults:
#        EODHD_QUOTE_CACHE_MAX (default 8000)
#        EODHD_FUND_CACHE_MAX  (default 6000)
#        EODHD_HIST_CACHE_MAX  (default 6000)
#      TTLs unchanged (already env-driven).
#   B. Daily request-unit budget guard in _request_json:
#        TFB_EODHD_DAILY_BUDGET (float units/day; DEFAULT 0 = disabled ->
#        byte-identical to v4.9.2). Charged PER HTTP ATTEMPT (retries bill
#        too), with fundamentals endpoints weighted 10 units to match
#        EODHD billing, UTC-day rollover. On exhaustion the call returns
#        (None, "eodhd_daily_budget_exhausted") -- an ordinary per-call
#        failure, so the engine's existing fallback chain degrades
#        gracefully instead of the account going blind at 100%.
#      SEMANTICS: the counter is PER PROCESS (2 gunicorn workers => worst
#      case ~2x the configured value) and resets on deploy; it is a safety
#      rail, not accounting. Suggested starting value: 40000.
# =============================================================================
# ---------------------------------------------------------------------------
# v4.16.0 — PLAN-RESTRICTED ISOLATION (2026-08-02)
# WHY: EODHD answers subscription-gap requests (instrument/endpoint not in
# the plan, e.g. the Mutual_Funds population) with HTTP 403 whose body
# matches NEITHER the quota nor the ip-block keyword sets, so it fell into
# the auth_error catch-all: `provider_unhealthy:eodhd` emitted per row AND
# health.record_failure("AuthError") feeding the 8-consecutive breaker.
# 2,471 consecutive uncovered MF symbols therefore tripped a WHOLE-PROVIDER
# CircuitOpen cooldown, blacking out EODHD for thousands of symbols the plan
# fully covers (workbook fossil: "provider_circuit_open:eodhd:plan_
# restricted:retry_after_sec=1232" — older engine's name for this same path).
# FIX: a fourth 403 class `plan_restricted`, matched AFTER quota (precedence
# kept) and BEFORE ip/auth: no record_failure (zero breaker impact), no
# unhealthy token (trigger list is auth_error/ip_blocked only), and a
# per-ENDPOINT not-covered cache (endpoint string embeds the symbol) so
# later calls skip HTTP instantly and fall through to the next provider.
# Matcher tokens are ENV-extensible (TFB_EODHD_PLAN_RESTRICTED_TOKENS) so
# the B7 probe output tunes an ENV, not code; an UNMATCHED body follows the
# v4.15.0 auth_error path byte-identically (fail-safe).
# ENV: TFB_EODHD_PLAN_RESTRICTED_ISOLATION (default ON; 0/false/off/no
#      restores v4.15.0), TFB_EODHD_PLAN_RESTRICTED_TOKENS (comma-separated
#      additions), TFB_EODHD_PLAN_RESTRICTED_TTL_SEC (default 86400).
# ---------------------------------------------------------------------------
# =============================================================================
# v4.18.0 LOOPGUARD (P-110) — WHY
# Production emitted "RuntimeError: ... is bound to a different event loop"
# + "Future exception was never retrieved" (Render record
# f000f42a-4dfc-4c95-8b11-b3ebdf3a495d, 2026-09-09 05:13:13 UTC). Root cause:
# module-global singletons held asyncio primitives (Semaphore, Locks,
# single-flight Futures, httpx.AsyncClient) created on the FIRST event loop,
# while sync entry points (top10_selector.build_top10_rows) call
# asyncio.run(), creating a NEW loop per call. Fix, three parts, this build:
#   (1) get_client() is loop-aware: same loop -> same client; new loop ->
#       fresh client, old one retired on ITS OWN loop (aclose scheduled).
#   (2) _ProviderHealth + both module singleton guards swap asyncio.Lock ->
#       threading.Lock (loop-agnostic). Audited: zero awaits under any of
#       these locks; all critical sections are sync state mutation. Health
#       counters stay process-cumulative across loops by design.
#   (3) _SingleFlight futures get a done-callback that observes the
#       exception, so an owner-only failure can no longer leave an
#       unretrieved Future (red-team T02).
# All v4.17.0 and earlier WHY blocks below are preserved verbatim.
# =============================================================================
# v4.19.0 WHY (2026-10-28): the analyst 12M target leg of the engine has
# depended on Yahoo fundamentals alone. Since 2026-10-21 09:28Z every sync
# logs "[YF-CB] OPEN reason=info_empty status=429 ... yfinance fundamentals
# suspended for cooldown; EODHD fallback carries fundamentals" (100+ events
# on 23 Oct, dozens per sync since). This fallback carries ratios and
# margins but no target, so the engine restores the last known target and
# tags analyst_lkg:<age>h; the opportunity builder then holds the row
# ("Held target - no new money"). On 28 Oct 23 of 31 board candidates were
# held that way. EODHD fundamentals already carry AnalystRatings.TargetPrice
# and Highlights.WallStreetTargetPrice. When TFB_EODHD_ANALYST_TARGET=1 the
# patch adds target_mean_price (AnalystRatings.TargetPrice first, then
# Highlights.WallStreetTargetPrice) and analyst_count (the sum of the five
# rating buckets). The engine already accepts target_mean_price fill-only,
# canonicalizes it to forecast_price_12m behind the plausibility gate, and
# tags forecast_source = provider_target. Default off: the patch and the
# fundamentals cache key are byte-identical to v4.18.5. Armed, the cache key
# gains the segment "at1" so a cached v4.18.5 patch without a target is
# never served as an armed one.
# =============================================================================
# v4.18.5: current-year EPS estimates are not reported trailing earnings.
# Version the fundamentals cache so an old estimated eps_ttm cannot survive.
# =============================================================================
# v4.20.0 WHY (2026-12-05) [TTM-PERIODS]: deep audit of the scripts, checked
# on the archive (v_universe, 31 Oct - 4 Dec 2026, names filled by both the
# Yahoo pass and the EODHD fallback). revenue_ttm was the sum of whatever the
# first four rows of Income_Statement.quarterly held. For an issuer that
# reports every six months those rows are half-years, so the "TTM" covered
# two years: EODHD/Yahoo revenue had median ratios of 1.92-1.98 on London, Hong
# Kong, Australian and Paris listings and about 1.9 on US-listed ADRs of
# half-year reporters; 540 of 4,386 names were above 1.4. A missing quarter
# gave three quarters instead (59 names at 0.70-0.80). The same sums fed
# gross profit, operating and net income, operating cash flow and capex, so
# margins could mix windows, free cash flow fell back to operating cash flow
# when capex was missing, and the EPS fallback (net income / shares) and the
# ROE/ROA fallbacks doubled with revenue. Growth compared the newest value
# with the fifth row: two years back for a half-year reporter, three
# quarters back when the newest row was empty.
# Now (TFB_EODHD_TTM_STRICT, default ON): twelve-month figures are summed
# over four consecutive quarters or two consecutive half-years, read from
# the period dates (60-120 or 150-215 days apart); newest periods not yet
# filled are skipped; a gap inside the year falls back to the latest fiscal
# year (ended within ~15 months), else no value. Margins use a numerator
# over the same periods as revenue (the same rows or the same fiscal year).
# Free cash flow needs capex over CFO's periods (else empty, tag
# eodhd_fcf:no_capex). A statement with any quarter-sized gap is quarterly
# (a quarter missing must not read as half-years). Growth pairs a period
# with the one 320-410 days earlier, by date, then the fiscal years; none
# over a loss. Tag eodhd_ttm:2h|fy|none:<reason> when the figure is not four
# quarters. The fundamentals cache key gains "ttm1:". TFB_EODHD_TTM_STRICT=0
# restores the 4.19.0 sums byte-for-byte.
# =============================================================================
# v4.21.0 WHY (2026-12-06) [DIV-UNITS]: checked on the archive (v_universe,
# 23 Nov - 5 Dec 2026) and against EODHD's own fundamentals example. The
# yield and payout fields of Highlights / SplitsDividends are FRACTIONS (the
# documented AAPL.US example: DividendYield 0.0034, ForwardAnnualDividendYield
# 0.0034, PayoutRatio 0.127), the same finding v4.18.2 made for the native
# margins. v4.15.0 read all five as percent points and divided by 100, so
# every value filled by this provider is 100x too small: KO.US shows 0.0226%
# on EODHD days and 2.21% on Yahoo days. On EODHD-filled rows of the US
# listings (fallback or fund-cache hit) 4,767 values sat at 1/100 of the same
# name's Yahoo value and 490 were equal; every other exchange with such rows
# also had more values at 1/100 than equal.
# Now (TFB_DIVIDEND_UNITS, default off = byte-identical): observe tags each
# value the supplier contract would change ("dividend_units:<field>:eodhd:
# observe"); enforce publishes the raw fraction and tags
# "dividend_units:<field>:eodhd". The fundamentals cache key gains "divo1:"
# (observe) or "div1:" (enforce), so a patch cached under one contract is
# never served under another.
# =============================================================================
PROVIDER_VERSION = "4.21.0"
# =============================================================================
# v4.17.0 (2026-08-03) — P0-4 STRICT-403 PLAN-RESTRICTED GATE (external audit)
# The isolation branch sat inside `if sc in (401, 403)` with broad tokens
# ("subscription", "your plan", ...), so an expired-account 401 could be
# misclassified as an endpoint plan limitation — suppressing AuthError and
# provider-health signaling. New pure gate _plan_restricted_applies() requires
# sc == 403 exactly; a 401 always falls through to the auth path and feeds the
# circuit. The gate is a lifted-testable helper (tests Guard 12). ZERO
# functions removed; token matcher / cache / TTL / kill-switch unchanged.
# =============================================================================
VERSION = PROVIDER_VERSION

DEFAULT_BASE_URL = "https://eodhistoricaldata.com/api"
UA_DEFAULT = "TFB-EODHD/4.9.2 (Render)"

try:
    import orjson  # type: ignore

    def json_loads(data: Union[str, bytes]) -> Any:
        if isinstance(data, str):
            data = data.encode("utf-8")
        return orjson.loads(data)

except Exception:
    import json  # type: ignore

    def json_loads(data: Union[str, bytes]) -> Any:
        if isinstance(data, bytes):
            data = data.decode("utf-8", errors="replace")
        return json.loads(data)

_TRUTHY = {"1", "true", "yes", "y", "on", "t", "enabled", "enable"}
_FALSY = {"0", "false", "no", "n", "off", "f", "disabled", "disable"}
_US_LIKE_RE = re.compile(r"^[A-Z0-9][A-Z0-9\-_]{0,16}$")
_KSA_RE = re.compile(r"^\d{3,6}\.SR$", re.IGNORECASE)


# =============================================================================
# Env helpers
# (PRESERVED byte-identical in v4.8.0 and v4.9.0)
# =============================================================================
def _env_str(name: str, default: str = "") -> str:
    return (os.getenv(name) or default).strip()


def _env_bool(name: str, default: bool = False) -> bool:
    raw = (os.getenv(name) or "").strip().lower()
    if not raw:
        return default
    if raw in _TRUTHY:
        return True
    if raw in _FALSY:
        return False
    return default


def _env_int(name: str, default: int, lo: Optional[int] = None, hi: Optional[int] = None) -> int:
    try:
        v = int(float((os.getenv(name) or str(default)).strip()))
    except Exception:
        v = default
    if lo is not None and v < lo:
        v = lo
    if hi is not None and v > hi:
        v = hi
    return v


def _env_float(name: str, default: float, lo: Optional[float] = None, hi: Optional[float] = None) -> float:
    try:
        v = float((os.getenv(name) or str(default)).strip())
    except Exception:
        v = default
    if lo is not None and v < lo:
        v = lo
    if hi is not None and v > hi:
        v = hi
    return v


def _token() -> str:
    return _env_str("EODHD_API_KEY") or _env_str("EODHD_API_TOKEN") or _env_str("EODHD_KEY")


def _base_url() -> str:
    return _env_str("EODHD_BASE_URL", DEFAULT_BASE_URL).rstrip("/")


def _default_exchange() -> str:
    ex = _env_str("EODHD_DEFAULT_EXCHANGE") or _env_str("EODHD_SYMBOL_SUFFIX_DEFAULT") or "US"
    return ex.strip().upper() or "US"


def _append_exchange_suffix() -> bool:
    return _env_bool("EODHD_APPEND_EXCHANGE_SUFFIX", True)


def _ksa_blocked_by_default() -> bool:
    return _env_bool("KSA_DISALLOW_EODHD", False)


def _allow_ksa_override() -> bool:
    return _env_bool("ALLOW_EODHD_KSA", False) or _env_bool("EODHD_ALLOW_KSA", False)


def _eod_witness_enabled() -> bool:
    """v4.12.0 (Fix AR-4): truthful-bar-witness switch for non-US symbols.
    DEFAULT ON; TFB_EODHD_EOD_WITNESS=0 restores the v4.11.0 self-stamped
    epoch witness byte-identically."""
    return _env_bool("TFB_EODHD_EOD_WITNESS", True)


# v4.7.3 ZB: env helpers for the currency-sanity guard.
def _price_sanity_enabled() -> bool:
    return _env_bool("EODHD_PRICE_SANITY_GUARD", True)


def _price_ratio_high() -> float:
    v = _env_float("EODHD_PRICE_RATIO_HIGH", _PRICE_RATIO_SUSPECT_HIGH_DEFAULT)
    return v if v > 1.0 else _PRICE_RATIO_SUSPECT_HIGH_DEFAULT


def _price_ratio_low() -> float:
    v = _env_float("EODHD_PRICE_RATIO_LOW", _PRICE_RATIO_SUSPECT_LOW_DEFAULT)
    return v if 0.0 < v < 1.0 else _PRICE_RATIO_SUSPECT_LOW_DEFAULT


# =============================================================================
# v4.8.0 — Circuit-breaker env helpers
# (PRESERVED byte-identical in v4.9.0)
# =============================================================================
#
# Default thresholds chosen to be CONSERVATIVE:
#   - Threshold 8 means a legitimate batch run with sporadic 403s
#     (e.g. one symbol exceeds quota momentarily) will not trip the
#     breaker; only sustained auth failure does.
#   - Backoff 300s (5 min) means the breaker self-heals quickly enough
#     for a recovered API key / fixed quota to be detected on the
#     next refresh batch, but slow enough that we don't burn requests
#     during the failure window.
#
# v4.9.0 NOTE: the 8-consecutive threshold remains the SAME. v4.9.0
# adds a complementary per-failure signal path that fires the
# `provider_unhealthy:eodhd` marker without waiting for the breaker.
# The breaker still trips on sustained failure (its `circuit_open`
# patch + 5-minute backoff still apply); the per-failure marker
# handles the partial-failure case where the breaker can't reach
# threshold because successes keep resetting the consecutive counter.

_CIRCUIT_AUTH_THRESHOLD_DEFAULT = 8
_CIRCUIT_BACKOFF_SEC_DEFAULT = 300.0


def _sentinel_scrub_enabled() -> bool:
    """v4.13.0 AS-1: provider-sentinel scrub toggle. Default ON;
    set TFB_EODHD_SENTINEL_SCRUB=0 to restore v4.12.1 byte-identical
    passthrough of the 999999.9999 field ceiling."""
    return _env_str("TFB_EODHD_SENTINEL_SCRUB", "1").strip().lower() in _TRUTHY


def _coherence_guard_enabled() -> bool:
    """v4.13.0 AS-2: current_price↔previous_close coherence guard.
    Default OFF; set TFB_EODHD_COHERENCE_GUARD=1 to drop a previous
    close that disagrees with the served price by a unit-class ratio
    (same thresholds as the v4.7.3 ZB 52W guard)."""
    return _env_str("TFB_EODHD_COHERENCE_GUARD", "0").strip().lower() in _TRUTHY


def _engine_patch_bind_enabled() -> bool:
    """v4.13.0 AS-3: when ON, the module-level get_quote_async /
    fetch_quote_async aliases return the patch dict (error shells and
    warning markers intact, never raise) so engine v5.108.1's
    _pick_provider_callable preference order receives them. OFF =
    legacy raise-on-err delegation (engine sees {} on failure), byte-
    identical to v4.12.1."""
    return _env_str("TFB_EODHD_ENGINE_PATCH_BIND", "0").strip().lower() in _TRUTHY


def _circuit_breaker_enabled() -> bool:
    return _env_bool("EODHD_CIRCUIT_BREAKER_ENABLE", True)


def _circuit_auth_threshold() -> int:
    return _env_int(
        "EODHD_CIRCUIT_AUTH_THRESHOLD",
        _CIRCUIT_AUTH_THRESHOLD_DEFAULT,
        lo=1,
        hi=100,
    )


def _circuit_backoff_sec() -> float:
    return _env_float(
        "EODHD_CIRCUIT_BACKOFF_SEC",
        _CIRCUIT_BACKOFF_SEC_DEFAULT,
        lo=10.0,
        hi=3600.0,
    )


def _health_probe_symbol() -> str:
    return _env_str("EODHD_HEALTH_PROBE_SYMBOL", "AAPL.US")


def _utc_iso(dt: Optional[datetime] = None) -> str:
    d = dt or datetime.now(timezone.utc)
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d.astimezone(timezone.utc).isoformat()


def _riyadh_iso(dt: Optional[datetime] = None) -> str:
    d = dt or datetime.now(timezone.utc)
    tz = timezone(timedelta(hours=3))
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return d.astimezone(tz).isoformat()


# =============================================================================
# v4.8.0 — _ProviderHealth (circuit breaker + session counters)
# (PRESERVED byte-identical in v4.9.0)
# =============================================================================
#
# Async-safe state class. Module-level singleton instance is created lazily
# on first access via _get_health(). All mutations are guarded by an
# asyncio.Lock so concurrent fetches don't race on the consecutive_*
# counters or the state machine.
#
# State machine:
#   closed     --(N consecutive AuthError|IpBlocked)--> open
#   open       --(BACKOFF_SEC elapsed)----------------> half_open
#   half_open  --(1 success)-----------------------> closed
#   half_open  --(1 failure)-----------------------> open  (resets opened_at)
#
# Cumulative counters never decrement; they reset only on process restart.
# This is by design — operators watching `total_requests / success_count`
# over time can compute success rate without us inventing a sliding
# window with its own correctness questions.

class _ProviderHealth:
    """v4.8.0 AA: async-safe provider health + circuit breaker. (Preserved v4.9.0)"""

    def __init__(self) -> None:
        # v4.18.0 LOOPGUARD (P-110): threading.Lock (was asyncio.Lock). This
        # singleton's counters are process-cumulative by design ("reset only
        # on process restart") and must survive across event loops; an
        # asyncio.Lock binds to the first loop and raises on the next. Every
        # critical section in this class is pure synchronous state mutation
        # (audited: zero awaits under lock), so a thread lock is safe.
        self._lock = threading.Lock()
        # Consecutive-failure tracking (reset on first success)
        self._consecutive_auth = 0
        self._consecutive_ip = 0
        # Circuit state
        self._state: str = "closed"
        self._opened_at: Optional[float] = None
        # Last-event timestamps (monotonic seconds)
        self._last_success: Optional[float] = None
        self._last_failure: Optional[float] = None
        self._last_failure_class: Optional[str] = None
        # Cumulative session counters
        self._total_requests = 0
        self._success_count = 0
        self._auth_count = 0
        self._ip_count = 0
        self._rate_count = 0
        self._network_count = 0

    async def begin_request(self) -> Tuple[bool, str]:
        """
        v4.8.0 AB: called before each HTTP request. Returns (allow, state).
        """
        with self._lock:
            self._total_requests += 1

            if not _circuit_breaker_enabled():
                return True, "closed"

            if self._state == "closed":
                return True, "closed"

            if self._state == "open":
                now = time.monotonic()
                backoff = _circuit_backoff_sec()
                if self._opened_at is not None and (now - self._opened_at) >= backoff:
                    self._state = "half_open"
                    return True, "half_open"
                return False, "open"

            return True, "half_open"

    async def record_success(self) -> None:
        """v4.8.0 AB: called after a successful HTTP fetch."""
        with self._lock:
            now = time.monotonic()
            self._success_count += 1
            self._consecutive_auth = 0
            self._consecutive_ip = 0
            self._last_success = now
            if self._state in ("open", "half_open"):
                self._state = "closed"
                self._opened_at = None
                logger.info("[eodhd v4.9.1] circuit_breaker closed after successful request")

    async def record_failure(self, error_class: str) -> None:
        """
        v4.8.0 AB: called after a failed HTTP fetch with the inferred
        error class. Increments the relevant cumulative counter and
        the corresponding consecutive counter; opens the circuit if
        the threshold is crossed.
        """
        with self._lock:
            now = time.monotonic()
            self._last_failure = now
            self._last_failure_class = error_class

            cls_lower = (error_class or "").lower()
            if cls_lower == "autherror":
                self._auth_count += 1
                self._consecutive_auth += 1
            elif cls_lower == "ipblocked":
                self._ip_count += 1
                self._consecutive_ip += 1
            elif cls_lower == "ratelimited":
                self._rate_count += 1
            elif cls_lower == "networkerror":
                self._network_count += 1

            if not _circuit_breaker_enabled():
                return

            threshold = _circuit_auth_threshold()

            if self._state == "half_open":
                self._state = "open"
                self._opened_at = now
                logger.warning(
                    "[eodhd v4.9.1] circuit_breaker re-opened: "
                    "half_open probe failed with %s", error_class,
                )
                return

            if self._state == "open":
                return

            if self._consecutive_auth >= threshold or self._consecutive_ip >= threshold:
                self._state = "open"
                self._opened_at = now
                logger.error(
                    "[eodhd v4.9.1] circuit_breaker OPEN: "
                    "consecutive_auth=%d consecutive_ip=%d threshold=%d "
                    "(EODHD provider unhealthy — verify EODHD_API_KEY env var)",
                    self._consecutive_auth, self._consecutive_ip, threshold,
                )

    async def is_open(self) -> bool:
        """v4.8.0 AB: lightweight check used by patch builders."""
        with self._lock:
            return self._state == "open"

    async def snapshot(self) -> Dict[str, Any]:
        """
        v4.8.0 AD/AE: structured snapshot for diagnose_health() and
        get_provider_stats().
        """
        with self._lock:
            now = time.monotonic()
            last_success_age_sec = (
                (now - self._last_success) if self._last_success is not None else None
            )
            last_failure_age_sec = (
                (now - self._last_failure) if self._last_failure is not None else None
            )
            opened_age_sec = (
                (now - self._opened_at) if self._opened_at is not None else None
            )
            return {
                "circuit_state": self._state,
                "circuit_breaker_enabled": _circuit_breaker_enabled(),
                "consecutive_auth_errors": self._consecutive_auth,
                "consecutive_ip_blocks": self._consecutive_ip,
                "last_failure_class": self._last_failure_class,
                "last_success_age_sec": (
                    round(last_success_age_sec, 2) if last_success_age_sec is not None else None
                ),
                "last_failure_age_sec": (
                    round(last_failure_age_sec, 2) if last_failure_age_sec is not None else None
                ),
                "circuit_opened_age_sec": (
                    round(opened_age_sec, 2) if opened_age_sec is not None else None
                ),
                "session_stats": {
                    "total_requests": self._total_requests,
                    "success_count": self._success_count,
                    "auth_error_count": self._auth_count,
                    "ip_block_count": self._ip_count,
                    "rate_limit_count": self._rate_count,
                    "network_error_count": self._network_count,
                },
            }


# Module-level singleton instance, created lazily.
_HEALTH: Optional[_ProviderHealth] = None
# v4.18.0 LOOPGUARD (P-110): threading.Lock (was asyncio.Lock, loop-bound).
# _ProviderHealth() construction is fully synchronous -> never held across an await.
_HEALTH_TLOCK = threading.Lock()


async def _get_health() -> _ProviderHealth:
    """v4.8.0 AA: lazy module-level singleton accessor. (v4.18.0: thread-lock guard.)"""
    global _HEALTH
    if _HEALTH is None:
        with _HEALTH_TLOCK:
            if _HEALTH is None:
                _HEALTH = _ProviderHealth()
    return _HEALTH


def _build_circuit_open_patch(sym_raw: str, sym_norm: str) -> Dict[str, Any]:
    """
    v4.8.0 AC: build a patch for when the circuit is open and we're
    not even attempting the API call. Carries the cross-provider
    `provider_unhealthy:eodhd` marker so the engine knows this is a
    systemic failure, not a per-symbol issue.

    v4.9.0 NOTE: this is the "circuit fully tripped" path. The v4.9.0
    per-failure path (via `_build_error_patch_with_geo`) emits the same
    cross-provider marker on each individual auth failure even when
    the breaker hasn't reached its 8-consecutive threshold. Both paths
    carry the same marker shape so the engine sees consistent input
    from either source.
    """
    geo = _suffix_derived_geo_defaults(sym_raw)
    return _clean_patch(
        {
            "symbol": sym_raw,
            "symbol_normalized": sym_norm,
            "provider": PROVIDER_NAME,
            "data_source": PROVIDER_NAME,
            "country": geo["country"],
            "currency": geo["currency"],
            "exchange": geo["exchange"],
            "error": "circuit_open",
            "data_quality": "MISSING",
            "last_error_class": "CircuitOpen",  # v4.7.3 ZC
            "warnings": ["circuit_open", "provider_unhealthy:eodhd"],  # v4.8.0 AC
            "last_updated_utc": _utc_iso(),
            "last_updated_riyadh": _riyadh_iso(),
        }
    )


# =============================================================================
# Coercion helpers
# (PRESERVED byte-identical in v4.8.0 and v4.9.0)
# =============================================================================
def safe_float(v: Any) -> Optional[float]:
    if v is None:
        return None
    try:
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            x = float(v)
        else:
            s = str(v).strip().replace(",", "")
            if not s:
                return None
            if s.endswith("%"):
                s = s[:-1].strip()
                x = float(s) / 100.0
            else:
                x = float(s)
        if math.isnan(x) or math.isinf(x):
            return None
        return x
    except Exception:
        return None


def safe_int(v: Any) -> Optional[int]:
    f = safe_float(v)
    if f is None:
        return None
    try:
        return int(round(f))
    except Exception:
        return None


def safe_str(v: Any) -> Optional[str]:
    if v is None:
        return None
    try:
        s = str(v).strip()
        return s if s else None
    except Exception:
        return None


def _clean_patch(p: Dict[str, Any]) -> Dict[str, Any]:
    """
    v4.6.0 contract: drop None and empty-string values.
    v4.7.3 ZA: an empty `warnings` list is also dropped.
    """
    out: Dict[str, Any] = {}
    for k, v in (p or {}).items():
        if v is None:
            continue
        if v == "":
            continue
        if k == "warnings" and isinstance(v, list) and len(v) == 0:
            continue
        out[k] = v
    return out


def _frac_from_percentish(v: Any) -> Optional[float]:
    """v4.14.1 magnitude heuristic. RETAINED VERBATIM as the kill-switch path
    (TFB_EODHD_UNIT_AWARE=0). Superseded by _pct_merge in v4.15.0: a magnitude
    cannot carry a unit, and this silently inflates every sub-1.5% value by 100x.
    Do NOT call it from new code."""
    f = safe_float(v)
    if f is None:
        return None
    if abs(f) > 1.5:
        return f / 100.0
    return f


def _eodhd_unit_aware_enabled() -> bool:
    """v4.15.0 master switch. Default ON. TFB_EODHD_UNIT_AWARE=0/false/off/no
    restores the v4.14.1 magnitude heuristic byte-identically on every percent
    field."""
    return (os.getenv("TFB_EODHD_UNIT_AWARE") or "1").strip().lower() not in {"0", "false", "off", "no"}


def _pct_points_to_frac(v: Any) -> Optional[float]:
    """v4.15.0: EODHD Highlights / SplitsDividends PERCENT POINTS -> fraction.

    ALWAYS divides by 100. There is deliberately no magnitude test: 0.32 from
    EODHD means 0.32%, and the old heuristic read exactly that value as 32%.
    """
    f = safe_float(v)
    if f is None:
        return None
    return f / 100.0


def _eodhd_analyst_target_enabled() -> bool:
    """v4.19.0: TFB_EODHD_ANALYST_TARGET=1 adds the analyst consensus target
    (target_mean_price) and the rating count (analyst_count) to the
    fundamentals patch. Default off: the patch is byte-identical to v4.18.5."""
    return _env_bool("TFB_EODHD_ANALYST_TARGET", False)


def _analyst_target_fields(highlights: Any, ratings: Any) -> Dict[str, Any]:
    """v4.19.0: the two analyst fields from an EODHD fundamentals payload.

    target_mean_price: AnalystRatings.TargetPrice, else
    Highlights.WallStreetTargetPrice; only a positive finite number counts.
    analyst_count: the sum of StrongBuy, Buy, Hold, Sell and StrongSell when at
    least one bucket is a number; a zero sum is not a count.
    Returns only the keys that have a value."""
    out: Dict[str, Any] = {}
    hl = highlights if isinstance(highlights, dict) else {}
    ar = ratings if isinstance(ratings, dict) else {}
    target = safe_float(ar.get("TargetPrice"))
    if target is None or target <= 0:
        target = safe_float(hl.get("WallStreetTargetPrice"))
    if target is not None and target > 0:
        out["target_mean_price"] = target
    buckets = [safe_float(ar.get(k)) for k in ("StrongBuy", "Buy", "Hold", "Sell", "StrongSell")]
    present = [b for b in buckets if b is not None and b >= 0]
    if present:
        count = int(round(sum(present)))
        if count > 0:
            out["analyst_count"] = count
    return out


def _already_frac(v: Any) -> Optional[float]:
    """v4.15.0: a value THIS MODULE computed by division (gross_profit/revenue,
    net_income/equity, latest/prev - 1.0, ...). It is a true fraction already, so
    pass it through untouched. Named explicitly so the unit is DECLARED at the
    call site rather than inferred from how large the number happens to be."""
    return safe_float(v)


def _pct_merge(pct_source: Any, frac_fallback: Any = None) -> Optional[float]:
    """v4.15.0: the unit-aware merge replacing
    `_frac_from_percentish(_first_present(pct_source, frac_fallback))`.

        pct_source    — EODHD field, PERCENT POINTS   -> /100
        frac_fallback — locally computed, TRUE FRACTION -> as-is

    Preference order is unchanged from v4.14.1 (provider value wins; the local
    computation is the fallback). ONLY the unit handling changes. Under
    TFB_EODHD_UNIT_AWARE=0 this collapses to the v4.14.1 behavior exactly.
    """
    if not _eodhd_unit_aware_enabled():
        return _frac_from_percentish(_first_present(pct_source, frac_fallback))
    converted = _pct_points_to_frac(pct_source)
    if converted is not None:
        return converted
    return _already_frac(frac_fallback)


# v4.21.0 [DIV-UNITS] dividend yield / payout ratio supplier contract.
_DIV_UNITS_ENV = "TFB_DIVIDEND_UNITS"
_DIV_UNITS_TAG = "dividend_units"


def _dividend_units_mode() -> str:
    """v4.21.0 [DIV-UNITS]: TFB_DIVIDEND_UNITS = off (default) | observe |
    enforce. Explicit words only ("1"/"true"/"on" read as off). Read at call
    time. The same words drive yahoo_fundamentals_provider, yahoo_chart_provider
    and data_engine_v2."""
    raw = (os.getenv(_DIV_UNITS_ENV) or "").strip().lower()
    return raw if raw in ("observe", "enforce") else "off"


def _dividend_units_cache_segment() -> str:
    """Fundamentals cache key segment: '' when off (key byte-identical),
    'divo1:' in observe, 'div1:' in enforce."""
    mode = _dividend_units_mode()
    if mode == "enforce":
        return "div1:"
    if mode == "observe":
        return "divo1:"
    return ""


def _dividend_units_apply(legacy: Optional[float], contract: Optional[float], field: str,
                          mode: str, warnings_list: List[str]) -> Optional[float]:
    """v4.21.0 [DIV-UNITS]: the published value of one dividend field.

    legacy   -- the v4.15.0 reading (raw / 100, or the v4.14.1 heuristic when
                TFB_EODHD_UNIT_AWARE=0).
    contract -- the supplier's documented unit: a FRACTION, so the raw value.
    When the two differ the patch is tagged "dividend_units:<field>:eodhd"
    (":observe" appended in observe). Enforce returns the contract value;
    observe and off return the legacy one."""
    if mode not in ("observe", "enforce"):
        return legacy
    same = (legacy is None and contract is None) or (
        legacy is not None and contract is not None
        and math.isclose(legacy, contract, rel_tol=1e-9, abs_tol=1e-12))
    if not same:
        tag = "%s:%s:eodhd%s" % (_DIV_UNITS_TAG, field, "" if mode == "enforce" else ":observe")
        if tag not in warnings_list:
            warnings_list.append(tag)
    return contract if mode == "enforce" else legacy


_MARGIN_UNIT_KEY = "_margin_unit_basis"
_MARGIN_FRACTION_VERSION = "eodhd_margin_fraction_v1"
_MARGIN_LEGACY_VERSION = "eodhd_margin_legacy_v1"


def _margin_from_sources(
    source_value: Any, frac_fallback: Any, source_field: str, fallback_field: str,
    *, unit_aware: bool, source_unit: str,
) -> Tuple[Optional[float], Optional[Dict[str, Any]]]:
    """Normalize a margin at its owning boundary and retain value-bound proof.

    Native fraction fields, explicit percent strings and computed ratios have
    distinct source contracts. Nonstandard numeric aliases keep the prior
    configured transform without certifying either the raw or output unit.
    The legacy switch preserves its prior numbers but cannot certify units.
    """
    explicit_percent = isinstance(source_value, str) and source_value.strip().endswith("%")
    raw_source = source_value.strip()[:-1].strip() if explicit_percent else source_value
    scalar = safe_float(raw_source)
    fraction = safe_float(frac_fallback)
    if scalar is not None:
        raw_value, field = scalar, source_field
        if explicit_percent:
            raw_unit, unit_basis, unit = "percent_points", "explicit_percent", "fraction"
            value = scalar / 100.0
        elif source_unit == "fraction":
            raw_unit, unit_basis, unit = "fraction", "supplier_field_contract", "fraction"
            value = scalar
        else:
            raw_unit, unit_basis, unit = "unknown", "configured_adapter_contract", "unknown"
            value = scalar / 100.0
    elif fraction is not None:
        raw_value, raw_unit, field = fraction, "fraction", fallback_field
        unit_basis, unit = "computed_ratio", "fraction"
        value = fraction
    else:
        return None, None
    if not unit_aware:
        value = _frac_from_percentish(_first_present(source_value, frac_fallback))
        unit = "unknown"
    if value is None:
        return None, None
    return value, {
        "unit": unit,
        "value": value,
        "provider": PROVIDER_NAME,
        "raw_unit": raw_unit,
        "raw_value": raw_value,
        "unit_basis": unit_basis,
        "source_field": field,
        "transform_version": _MARGIN_FRACTION_VERSION if unit_aware else _MARGIN_LEGACY_VERSION,
    }


def _safe_div(a: Any, b: Any) -> Optional[float]:
    x = safe_float(a)
    y = safe_float(b)
    if x is None or y in (None, 0.0):
        return None
    try:
        return x / y
    except Exception:
        return None


def _first_present(*vals: Any) -> Any:
    for v in vals:
        if v is None:
            continue
        if isinstance(v, str) and not v.strip():
            continue
        return v
    return None


def _sum_present(values: Iterable[Any]) -> Optional[float]:
    total = 0.0
    seen = False
    for v in values:
        f = safe_float(v)
        if f is None:
            continue
        total += f
        seen = True
    return total if seen else None


def _merge_warnings_inplace(target: Dict[str, Any], incoming: Any) -> None:
    """
    v4.7.3 ZA: union an incoming `warnings` field into `target["warnings"]`.
    """
    if incoming is None:
        return
    if isinstance(incoming, str):
        parts = [p.strip() for p in incoming.split(";") if p and p.strip()]
    elif isinstance(incoming, (list, tuple)):
        parts = []
        for item in incoming:
            if item is None:
                continue
            try:
                s = str(item).strip()
            except Exception:
                continue
            if s and s.lower() not in {"none", "null", "nil"}:
                parts.append(s)
    else:
        return

    existing = target.get("warnings")
    if existing is None:
        merged_list: List[str] = []
    elif isinstance(existing, list):
        merged_list = list(existing)
    elif isinstance(existing, str):
        merged_list = [p.strip() for p in existing.split(";") if p and p.strip()]
    else:
        merged_list = []

    seen: set = set(merged_list)
    for p in parts:
        if p not in seen:
            seen.add(p)
            merged_list.append(p)

    if merged_list:
        target["warnings"] = merged_list


# =============================================================================
# Symbol normalization (GLOBAL, incl. international)
# (PRESERVED byte-identical in v4.8.0 and v4.9.0)
# =============================================================================
def _identity_guard_enabled() -> bool:
    """v4.9.2 AO: response-identity guard toggle. v4.14.0 (AO-3) flipped
    the shipped default to ON; v4.14.1 corrects the record: production
    verification (Render dashboard, 2026-07-08) confirmed
    TFB_EODHD_IDENTITY_GUARD=1 was ALREADY set, so the guard was active
    and the live leak was the AO-4 undeclared-payload hole alone. The
    ON default is retained as hygiene — a safety control's default
    should match its production requirement; an explicit ENV value
    always governs. Set TFB_EODHD_IDENTITY_GUARD=0 to restore the
    unguarded v4.13.0 parse byte-identically."""
    return _env_str("TFB_EODHD_IDENTITY_GUARD", "1").strip().lower() in _TRUTHY


def _response_identity_mismatch(
    sym: str,
    code: Any,
    exchange: Any = None,
) -> Optional[str]:
    """v4.9.2 AO: compare the identity a payload DECLARES about itself
    against the EODHD-normalized symbol we requested. Returns the
    observed identity string on a DEFINITE mismatch, else None.

    Lenient by design — this must never drop a genuine row:
      * empty/absent `code`  -> None (no judgement; keep v4.9.1 path);
      * full-string equality -> None;
      * base-ticker equality (suffix drift only, e.g. requested
        AAPL.US, declared AAPL) -> None;
      * only a differing base ticker (e.g. requested 1080.SR, declared
        GRAB / GRAB.US) -> mismatch.
    """
    code_s = ("" if code is None else str(code)).strip().upper()
    if not code_s:
        return None
    req = (sym or "").strip().upper()
    if not req or code_s == req:
        return None
    req_base = req.rsplit(".", 1)[0] if "." in req else req
    code_base = code_s.rsplit(".", 1)[0] if "." in code_s else code_s
    if code_base == req_base:
        return None
    ex_s = ("" if exchange is None else str(exchange)).strip().upper()
    return f"{code_s}.{ex_s}" if (ex_s and "." not in code_s) else code_s


def normalize_eodhd_symbol(symbol: str) -> str:
    s = (symbol or "").strip()
    if not s:
        return ""
    s_up = s.upper()

    try:
        from core.symbols.normalize import to_eodhd_symbol as _to_eodhd_symbol  # type: ignore

        if callable(_to_eodhd_symbol):
            out = _to_eodhd_symbol(s_up, default_exchange=_default_exchange())  # type: ignore[arg-type]
            if isinstance(out, str) and out.strip():
                return _canonicalize_eodhd_suffix(out.strip().upper())
    except Exception:
        pass

    if "=" in s_up or "^" in s_up or "/" in s_up:
        return s_up

    if s_up.endswith(".SR") and _KSA_RE.match(s_up):
        return s_up

    if "." in s_up:
        base, suf = s_up.rsplit(".", 1)
        if len(suf) >= 2:
            return _canonicalize_eodhd_suffix(s_up)
        if not _append_exchange_suffix():
            return s_up
        return f"{s_up}.{_default_exchange()}"

    if not _append_exchange_suffix():
        return s_up

    if _US_LIKE_RE.match(s_up):
        return f"{s_up}.{_default_exchange()}"

    return s_up


# =============================================================================
# Nested-data helpers
# (PRESERVED byte-identical in v4.8.0 and v4.9.0)
# =============================================================================
def _listify_rows(node: Any) -> List[Dict[str, Any]]:
    if isinstance(node, list):
        rows = [r for r in node if isinstance(r, dict)]
    elif isinstance(node, dict):
        rows = []
        for k, v in node.items():
            if isinstance(v, dict):
                row = dict(v)
                row.setdefault("date", k)
                rows.append(row)
    else:
        rows = []

    def _sort_key(row: Dict[str, Any]) -> str:
        return safe_str(row.get("date")) or safe_str(row.get("filing_date")) or ""

    rows.sort(key=_sort_key, reverse=True)
    return rows


def _statement_rows(financials: Dict[str, Any], section: str, periodicity: str) -> List[Dict[str, Any]]:
    sec = (financials or {}).get(section) or {}
    if not isinstance(sec, dict):
        return []
    rows = sec.get(periodicity)
    if rows is None and periodicity == "quarterly":
        rows = sec.get("quarter")
    if rows is None and periodicity == "yearly":
        rows = sec.get("annual") or sec.get("year")
    return _listify_rows(rows)


def _pick_numeric(row: Dict[str, Any], *keys: str) -> Optional[float]:
    for k in keys:
        if k in row:
            f = safe_float(row.get(k))
            if f is not None:
                return f
    lower_map = {str(k).lower(): v for k, v in row.items()}
    for k in keys:
        f = safe_float(lower_map.get(str(k).lower()))
        if f is not None:
            return f
    return None


def _latest_numeric(rows: List[Dict[str, Any]], *keys: str) -> Optional[float]:
    for row in rows:
        v = _pick_numeric(row, *keys)
        if v is not None:
            return v
    return None


def _sum_latest_n(rows: List[Dict[str, Any]], n: int, *keys: str) -> Optional[float]:
    if not rows:
        return None
    vals: List[float] = []
    for row in rows[: max(1, n)]:
        v = _pick_numeric(row, *keys)
        if v is not None:
            vals.append(v)
    if not vals:
        return None
    return sum(vals)


# =============================================================================
# v4.20.0 [TTM-PERIODS] helpers. A trailing-twelve-month figure is the sum of
# the periods that cover the latest twelve months: four consecutive quarters,
# or two consecutive half-years for an issuer that reports every six months.
# The legacy _sum_latest_n(rows, 4) above summed whatever values the first
# four rows held, so a half-year reporter got two years (about 2x) and a
# missing quarter gave three quarters (about 0.75x).
# =============================================================================
_TTM_QUARTER_GAP_DAYS = (60, 120)     # between consecutive quarterly period ends
_TTM_HALF_GAP_DAYS = (150, 215)       # between consecutive half-year period ends
_TTM_YOY_GAP_DAYS = (320, 410)        # a period and the same period a year earlier
_TTM_ANNUAL_MAX_AGE_DAYS = 456        # an annual figure older than ~15 months is not "trailing"


def _eodhd_ttm_strict_enabled() -> bool:
    """v4.20.0: TFB_EODHD_TTM_STRICT, default ON; 0/false/off restores the legacy sums."""
    return _env_bool("TFB_EODHD_TTM_STRICT", True)


def _period_day(row: Dict[str, Any]) -> Optional[Any]:
    """The period-end date of a statement row (its 'date', set from the dict key), else None."""
    s = (safe_str(row.get("date")) or "")[:10]
    try:
        return datetime.strptime(s, "%Y-%m-%d").date()
    except (TypeError, ValueError):
        return None


def _dated_rows(rows: List[Dict[str, Any]]) -> List[Tuple[Any, Dict[str, Any]]]:
    """(period end, row) newest first, rows without a readable date left out."""
    out = [(d, r) for d, r in ((_period_day(r), r) for r in rows) if d is not None]
    out.sort(key=lambda x: x[0], reverse=True)
    return out


def _in_band(gap: int, band: Tuple[int, int]) -> bool:
    return band[0] <= gap <= band[1]


def _statement_cadence(rows: List[Dict[str, Any]]) -> int:
    """4 when the latest periods of a statement are quarters, 2 when they are half-years,
    0 when their dates show neither (too few rows, or irregular gaps). Any quarter-sized gap
    among the latest periods makes the statement quarterly: a half-year reporter never has
    one, while a quarterly reporter with a missing quarter shows half-year-sized gaps too
    (Codex review of #1186), and its missing quarter must fall back to the fiscal year."""
    days = [d for d, _ in _dated_rows(rows)[:5]]
    gaps = [(a - b).days for a, b in zip(days, days[1:])]
    if not gaps:
        return 0
    if any(_in_band(g, _TTM_QUARTER_GAP_DAYS) for g in gaps):
        return 4
    if all(_in_band(g, _TTM_HALF_GAP_DAYS) for g in gaps):
        return 2
    return 0


def _window_sum(dated: List[Tuple[Any, Dict[str, Any]]], start: int, n: int,
                band: Tuple[int, int], *keys: str) -> Optional[float]:
    """Sum of `keys` over dated[start:start+n] when every period carries it and consecutive
    period ends are `band` days apart, else None."""
    window = dated[start:start + n]
    if len(window) < n:
        return None
    total = 0.0
    for j, (d, r) in enumerate(window):
        v = _pick_numeric(r, *keys)
        if v is None or (j and not _in_band((window[j - 1][0] - d).days, band)):
            return None
        total += v
    return total


def _ttm_from_periods(rows: List[Dict[str, Any]], *keys: str) -> Tuple[Optional[float], Optional[Any], str]:
    """(sum, end of the latest period summed, basis) over the latest twelve months of periods
    that carry the field: four consecutive quarters ('4q') or two consecutive half-years ('2h').
    Newest periods without the field (not yet filled) are skipped; a missing period inside the
    year, an irregular gap or an unknown cadence gives (None, None, reason)."""
    n = _statement_cadence(rows)
    if n == 0:
        return None, None, "cadence"
    lo, hi = _TTM_QUARTER_GAP_DAYS if n == 4 else _TTM_HALF_GAP_DAYS
    dated = _dated_rows(rows)
    start = None
    for i, (_, r) in enumerate(dated):
        if _pick_numeric(r, *keys) is not None:
            start = i
            break
    if start is None:
        return None, None, "empty"
    if len(dated) - start < n:
        return None, None, "short"
    total = _window_sum(dated, start, n, (lo, hi), *keys)
    if total is None:
        return None, None, "gap"
    return total, dated[start][0], ("4q" if n == 4 else "2h")


def _annual_latest(rows_y: List[Dict[str, Any]], today: Any, *keys: str) -> Tuple[Optional[float], Optional[Any]]:
    """The latest fiscal-year figure and its period end, when that year ended within ~15 months."""
    for d, r in _dated_rows(rows_y):
        v = _pick_numeric(r, *keys)
        if v is None:
            continue
        if 0 <= (today - d).days <= _TTM_ANNUAL_MAX_AGE_DAYS:
            return v, d
        return None, None
    return None, None


def _ttm_value_at(rows_q: List[Dict[str, Any]], rows_y: List[Dict[str, Any]], end: Any, basis: str,
                  *keys: str) -> Optional[float]:
    """The figure over exactly the periods another twelve-month figure used: the same period
    rows ending at `end` ('4q'/'2h') or the same fiscal year ('fy'), else None. Used for the
    numerators of margins and free cash flow (Codex review of #1186)."""
    if end is None or basis not in ("4q", "2h", "fy"):
        return None
    if basis == "fy":
        for d, r in _dated_rows(rows_y):
            if d == end:
                return _pick_numeric(r, *keys)
        return None
    dated = _dated_rows(rows_q)
    for i, (d, _) in enumerate(dated):
        if d == end:
            n, band = (4, _TTM_QUARTER_GAP_DAYS) if basis == "4q" else (2, _TTM_HALF_GAP_DAYS)
            return _window_sum(dated, i, n, band, *keys)
    return None


def _ttm_value(rows_q: List[Dict[str, Any]], rows_y: List[Dict[str, Any]], today: Any,
               *keys: str) -> Tuple[Optional[float], Optional[Any], str]:
    """Twelve-month figure: whole periods of the period statement first ('4q'/'2h'), else the
    latest fiscal year ('fy'), else (None, None, 'none:<reason>')."""
    v, end, basis = _ttm_from_periods(rows_q, *keys)
    if v is not None:
        return v, end, basis
    fy, fy_end = _annual_latest(rows_y, today, *keys)
    if fy is not None:
        return fy, fy_end, "fy"
    return None, None, "none:" + basis


def _yoy_change(rows_q: List[Dict[str, Any]], rows_y: List[Dict[str, Any]], *keys: str) -> Optional[float]:
    """Growth of the latest period over the same period a year earlier (320-410 days before),
    found by date, not by row position; the fiscal years when the periods cannot pair. None
    when the earlier value is not positive (a ratio over a loss has no meaning)."""
    for rows in (rows_q, rows_y):
        dated = [(d, _pick_numeric(r, *keys)) for d, r in _dated_rows(rows)]
        dated = [(d, v) for d, v in dated if v is not None]
        if not dated:
            continue
        d0, v0 = dated[0]
        for d1, v1 in dated[1:]:
            gap = (d0 - d1).days
            if gap > _TTM_YOY_GAP_DAYS[1]:
                break
            if gap >= _TTM_YOY_GAP_DAYS[0]:
                return (v0 / v1) - 1.0 if v1 > 0 else None
    return None


def _infer_asset_class(general: Dict[str, Any], etf_data: Dict[str, Any]) -> Optional[str]:
    t = (safe_str(general.get("Type")) or safe_str(general.get("Category")) or "").strip().lower()
    if not t and etf_data:
        return "ETF"
    mapping = {
        "common stock": "Equity",
        "stock": "Equity",
        "equity": "Equity",
        "preferred stock": "Equity",
        "etf": "ETF",
        "exchange traded fund": "ETF",
        "fund": "Fund",
        "mutual fund": "Mutual Fund",
        "adr": "ADR",
        "reit": "REIT",
        "index": "Index",
        "currency": "FX",
        "forex": "FX",
        "futures": "Future",
        "future": "Future",
        "commodity": "Commodity",
        "bond": "Bond",
    }
    if t in mapping:
        return mapping[t]
    if "fund" in t and "mutual" in t:
        return "Mutual Fund"
    if "etf" in t:
        return "ETF"
    if "fund" in t:
        return "Fund"
    if "stock" in t or "equity" in t:
        return "Equity"
    if t:
        return t.title()
    return None


# =============================================================================
# Async primitives: SingleFlight + TTL Cache + TokenBucket
# (PRESERVED byte-identical in v4.8.0 and v4.9.0)
# =============================================================================
def _sf_observe_exception(fut: "asyncio.Future") -> None:
    """
    v4.18.0 (P-110, red-team T02): mark a shared single-flight Future's
    exception as retrieved. When the OWNER's fetch fails and no waiter ever
    awaits the shared Future, its exception was previously unobserved ->
    "Future exception was never retrieved" on GC. Reading .exception() in a
    done-callback marks it observed; waiters still receive the raise via
    `await fut`.
    """
    try:
        if not fut.cancelled():
            fut.exception()
    except Exception:
        pass


class _SingleFlight:
    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._calls: Dict[str, asyncio.Future] = {}

    async def do(self, key: str, coro_factory: Callable[[], Any]) -> Any:
        async with self._lock:
            fut = self._calls.get(key)
            if fut is None:
                fut = asyncio.get_running_loop().create_future()
                fut.add_done_callback(_sf_observe_exception)  # v4.18.0 (P-110)
                self._calls[key] = fut
                owner = True
            else:
                owner = False

        if not owner:
            return await fut  # type: ignore

        try:
            res = await coro_factory()
            if not fut.done():
                fut.set_result(res)
            return res
        except Exception as e:
            if not fut.done():
                fut.set_exception(e)
            raise
        finally:
            async with self._lock:
                self._calls.pop(key, None)


@dataclass
class _CacheItem:
    exp: float
    val: Any


class _TTLCache:
    def __init__(self, maxsize: int, ttl_sec: float):
        self.maxsize = max(128, int(maxsize))
        self.ttl_sec = max(1.0, float(ttl_sec))
        self._d: Dict[str, _CacheItem] = {}
        self._lock = asyncio.Lock()

    async def get(self, key: str) -> Any:
        now = time.monotonic()
        async with self._lock:
            it = self._d.get(key)
            if not it:
                return None
            if it.exp > now:
                return it.val
            self._d.pop(key, None)
            return None

    async def set(self, key: str, val: Any, ttl_sec: Optional[float] = None) -> None:
        now = time.monotonic()
        ttl = self.ttl_sec if ttl_sec is None else max(1.0, float(ttl_sec))
        async with self._lock:
            if len(self._d) >= self.maxsize and key not in self._d:
                self._d.pop(next(iter(self._d.keys())), None)
            self._d[key] = _CacheItem(exp=now + ttl, val=val)


class _TokenBucket:
    def __init__(self, rate_per_sec: float, burst: float):
        self.rate = max(0.0, float(rate_per_sec))
        self.capacity = max(1.0, float(burst))
        self.tokens = self.capacity
        self.last = time.monotonic()
        self._lock = asyncio.Lock()

    async def wait(self, amount: float = 1.0) -> None:
        if self.rate <= 0:
            return
        amount = max(0.0001, float(amount))
        while True:
            async with self._lock:
                now = time.monotonic()
                elapsed = max(0.0, now - self.last)
                self.last = now
                self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
                if self.tokens >= amount:
                    self.tokens -= amount
                    return
                deficit = amount - self.tokens
                sleep_s = deficit / self.rate if self.rate > 0 else 0.25
            await asyncio.sleep(min(1.0, max(0.05, sleep_s)))


# =============================================================================
# Stats calculations from close series (no numpy)
# (PRESERVED byte-identical in v4.8.0 and v4.9.0)
# =============================================================================
def _daily_returns(closes: List[float]) -> List[float]:
    rets: List[float] = []
    for i in range(1, len(closes)):
        p0 = closes[i - 1]
        p1 = closes[i]
        if p0 and p0 > 0 and p1 and p1 > 0:
            rets.append((p1 / p0) - 1.0)
    return rets


def _stdev(x: List[float]) -> Optional[float]:
    if len(x) < 2:
        return None
    m = sum(x) / len(x)
    var = sum((v - m) ** 2 for v in x) / max(1, len(x) - 1)
    return math.sqrt(max(0.0, var))


def _max_drawdown(closes: List[float]) -> Optional[float]:
    if len(closes) < 2:
        return None
    peak = closes[0]
    mdd = 0.0
    for p in closes:
        if p > peak:
            peak = p
        if peak > 0:
            dd = (p / peak) - 1.0
            if dd < mdd:
                mdd = dd
    return mdd


def _var_95_1d(returns: List[float]) -> Optional[float]:
    if len(returns) < 20:
        return None
    xs = sorted(returns)
    idx = int(round(0.05 * (len(xs) - 1)))
    q = xs[max(0, min(len(xs) - 1, idx))]
    return abs(q) if q < 0 else 0.0


def _sharpe_1y(returns: List[float], rf_annual: float) -> Optional[float]:
    if len(returns) < 60:
        return None
    mu = sum(returns) / len(returns)
    sd = _stdev(returns)
    if sd is None or sd == 0:
        return None
    rf_daily = float(rf_annual) / 252.0
    ex = mu - rf_daily
    return (ex / sd) * math.sqrt(252.0)


def _annualized_vol(returns: List[float]) -> Optional[float]:
    sd = _stdev(returns)
    if sd is None:
        return None
    return sd * math.sqrt(252.0)


def _rsi14(closes: List[float]) -> Optional[float]:
    if len(closes) < 15:
        return None
    gains: List[float] = []
    losses: List[float] = []
    for i in range(1, len(closes)):
        delta = closes[i] - closes[i - 1]
        gains.append(max(delta, 0.0))
        losses.append(abs(min(delta, 0.0)))
    if len(gains) < 14:
        return None
    avg_gain = sum(gains[:14]) / 14.0
    avg_loss = sum(losses[:14]) / 14.0
    for i in range(14, len(gains)):
        avg_gain = ((avg_gain * 13.0) + gains[i]) / 14.0
        avg_loss = ((avg_loss * 13.0) + losses[i]) / 14.0
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


# =============================================================================
# EODHD Client
# (v4.8.0 + v4.9.0: _request_json integrates circuit breaker; v4.9.0 emits
#  per-failure provider_unhealthy:eodhd via _build_error_patch_with_geo;
#  all other methods PRESERVED)
# =============================================================================
class EODHDClient:
    def __init__(self) -> None:
        self.api_key = _token()
        self.base_url = _base_url()

        self.timeout_sec = _env_float("EODHD_TIMEOUT_SEC", 15.0, lo=3.0, hi=120.0)
        self.retry_attempts = _env_int("EODHD_RETRY_ATTEMPTS", 4, lo=0, hi=10)
        self.retry_base_delay = _env_float("EODHD_RETRY_BASE_DELAY", 0.6, lo=0.0, hi=10.0)

        self.max_concurrency = _env_int("EODHD_MAX_CONCURRENCY", 20, lo=1, hi=100)
        self._sem = asyncio.Semaphore(self.max_concurrency)

        rps = _env_float("EODHD_RATE_LIMIT_RPS", 4.0, lo=0.0, hi=50.0)
        burst = _env_float("EODHD_RATE_LIMIT_BURST", 8.0, lo=1.0, hi=200.0)
        self._bucket = _TokenBucket(rate_per_sec=rps, burst=burst)

        self._sf = _SingleFlight()

        # v4.10.0: cache sizes env-configurable; defaults sized to the universe.
        self.quote_cache = _TTLCache(maxsize=_env_int("EODHD_QUOTE_CACHE_MAX", 8000, lo=500, hi=100000), ttl_sec=_env_float("EODHD_QUOTE_TTL_SEC", 12.0, lo=1.0, hi=600.0))
        self.fund_cache = _TTLCache(maxsize=_env_int("EODHD_FUND_CACHE_MAX", 6000, lo=500, hi=100000), ttl_sec=_env_float("EODHD_FUND_TTL_SEC", 21600.0, lo=60.0, hi=86400.0))
        self.hist_cache = _TTLCache(maxsize=_env_int("EODHD_HIST_CACHE_MAX", 6000, lo=500, hi=100000), ttl_sec=_env_float("EODHD_HISTORY_TTL_SEC", 1800.0, lo=60.0, hi=86400.0))
        # v4.10.0: daily request-unit budget (0 = disabled). Per-process;
        # fundamentals endpoints charge 10 units (EODHD billing parity).
        self.daily_budget = _env_float("TFB_EODHD_DAILY_BUDGET", 0.0, lo=0.0, hi=10000000.0)
        self._budget_used: float = 0.0
        self._budget_day: str = ""
        self._budget_warned: bool = False
        self._budget_lock = asyncio.Lock()

        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(self.timeout_sec),
            headers={"User-Agent": _env_str("EODHD_USER_AGENT", UA_DEFAULT)},
            limits=httpx.Limits(max_keepalive_connections=30, max_connections=60),
            http2=True,
        )

        logger.info(
            "EODHDClient v%s initialized | api_key_present=%s | rate=%s/s | burst=%s | "
            "concurrency=%s | retries=%s | sanity_guard=%s | ratio=[%s, %s] | "
            "circuit_breaker=%s threshold=%d backoff=%.0fs | "
            "per_failure_unhealthy_signal=enabled | daily_budget=%s",
            PROVIDER_VERSION,
            bool(self.api_key),
            rps,
            burst,
            self.max_concurrency,
            self.retry_attempts,
            _price_sanity_enabled(),
            _price_ratio_low(),
            _price_ratio_high(),
            _circuit_breaker_enabled(),
            _circuit_auth_threshold(),
            _circuit_backoff_sec(),
            (self.daily_budget if self.daily_budget > 0 else "off"),
        )

    def _base_params(self) -> Dict[str, str]:
        return {"api_token": self.api_key, "fmt": "json"}

    @staticmethod
    def _classify_error(err: Optional[str]) -> str:
        """
        v4.8.0 AB: map the free-form error string from _request_json into
        the structured class names the health tracker understands.
        """
        if not err:
            return "FetchError"
        lerr = str(err).lower()
        if "auth_error" in lerr:
            return "AuthError"
        if "ip_blocked" in lerr:
            return "IpBlocked"
        if "quota_or_rate_limit" in lerr or "429" in lerr:
            return "RateLimited"
        if "not_found" in lerr or "404" in lerr:
            return "NotFound"
        if "network_error" in lerr:
            return "NetworkError"
        if "bad_payload" in lerr or "invalid_json" in lerr:
            return "InvalidPayload"
        if "circuit_open" in lerr:
            return "CircuitOpen"
        return "FetchError"

    async def _request_json(self, endpoint: str, params: Optional[Dict[str, Any]] = None) -> Tuple[Optional[Any], Optional[str]]:
        """
        v4.7.3 + v4.8.0 AB: HTTP request with retry, 403 body parsing, and
        circuit-breaker integration. (PRESERVED byte-identical in v4.9.0.)

        The per-failure `provider_unhealthy:eodhd` marker emitted by
        v4.9.0 is added DOWNSTREAM of this function in
        `_build_error_patch_with_geo`, based on inspecting the error
        string returned here. _request_json itself is unchanged.
        """
        # v4.16.0: known plan-restricted endpoint -> skip HTTP entirely.
        if _plan_restricted_isolation_enabled() and _plan_restricted_cache_active(endpoint):
            return None, "plan_restricted:cached"

        if not self.api_key:
            return None, "EODHD_API_KEY missing"

        # v4.8.0 AB: circuit-breaker check before the network call.
        health = await _get_health()
        allow, state_seen = await health.begin_request()
        if not allow:
            return None, "circuit_open"

        url = f"{self.base_url}/{endpoint.lstrip('/')}"
        p = {**self._base_params(), **(params or {})}
        last_err: Optional[str] = None

        async with self._sem:
            for attempt in range(max(1, self.retry_attempts + 1)):
                await self._bucket.wait(1.0)
                # v4.10.0: daily request-unit budget — charged per HTTP
                # attempt (retries bill too); fundamentals weigh 10 units.
                if self.daily_budget > 0:
                    _units = 10.0 if "fundamentals" in endpoint.lower() else 1.0
                    async with self._budget_lock:
                        _day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
                        if _day != self._budget_day:
                            self._budget_day = _day
                            self._budget_used = 0.0
                            self._budget_warned = False
                        if self._budget_used + _units > self.daily_budget:
                            if not self._budget_warned:
                                logger.warning(
                                    "[v4.10.0 BUDGET] daily EODHD request-unit "
                                    "budget exhausted (%.0f/%.0f) — refusing "
                                    "further calls until UTC midnight",
                                    self._budget_used, self.daily_budget)
                                self._budget_warned = True
                            return None, "eodhd_daily_budget_exhausted"
                        self._budget_used += _units
                try:
                    r = await self._client.get(url, params=p)
                    sc = int(r.status_code)

                    if sc == 429:
                        ra = r.headers.get("Retry-After")
                        wait = float(ra) if ra and ra.replace(".", "", 1).isdigit() else min(15.0, 1.0 + attempt)
                        last_err = "HTTP 429"
                        await asyncio.sleep(wait)
                        continue

                    if sc in (401, 403):
                        body_text = ""
                        try:
                            body_text = r.text or ""
                        except Exception:
                            body_text = ""
                        # Classification retains its original raw 200-character
                        # input; only the diagnostic exported to rows is redacted.
                        body_low = body_text[:200].lower()
                        body_hint = redact_text(
                            body_text, secret_values=(self.api_key,), limit=200,
                        )

                        is_quota_or_rate = any(
                            k in body_low for k in (
                                "quota", "rate limit", "rate-limit", "ratelimit",
                                "exceeded", "too many", "limit reached",
                                "limit exceed", "calls per",
                            )
                        )
                        is_ip_blocked = any(
                            k in body_low for k in (
                                "ip block", "ip-block", "blocked ip", "your ip",
                                "geo block", "geographic",
                            )
                        )

                        if is_quota_or_rate and sc == 403:
                            ra = r.headers.get("Retry-After")
                            wait = float(ra) if ra and ra.replace(".", "", 1).isdigit() else min(30.0, 5.0 + 2.0 * attempt)
                            last_err = "HTTP 403 quota_or_rate_limit"
                            await health.record_failure("RateLimited")
                            await asyncio.sleep(wait)
                            continue

                        # v4.16.0: subscription-gap class — AFTER quota
                        # (precedence kept), BEFORE ip/auth. No breaker
                        # impact, no unhealthy token; endpoint cached so the
                        # engine falls to the next provider instantly.
                        if _plan_restricted_applies(sc, is_ip_blocked, body_low):
                            # v4.17.0: strictly 403 — a 401 falls through to
                            # the auth path below (AuthError + health).
                            _plan_restricted_cache_set(endpoint)
                            return None, f"HTTP {sc} plan_restricted {body_hint}".strip()

                        if is_ip_blocked:
                            err_str = f"HTTP {sc} ip_blocked {body_hint}".strip()
                            await health.record_failure("IpBlocked")
                            return None, err_str

                        err_str = f"HTTP {sc} auth_error {body_hint}".strip()
                        await health.record_failure("AuthError")
                        return None, err_str

                    if 500 <= sc < 600:
                        last_err = f"HTTP {sc}"
                        base = self.retry_base_delay * (2 ** (attempt - 1))
                        await asyncio.sleep(min(12.0, random.uniform(0, base + 0.25)))
                        continue

                    if sc == 404:
                        return None, "HTTP 404 not_found"

                    if sc >= 400:
                        await health.record_failure("FetchError")
                        return None, f"HTTP {sc}"

                    try:
                        data = json_loads(r.content)
                        await health.record_success()
                        return data, None
                    except Exception:
                        await health.record_failure("InvalidPayload")
                        return None, "invalid_json_payload"

                except httpx.RequestError as e:
                    last_err = f"network_error:{e.__class__.__name__}"
                    base = self.retry_base_delay * (2 ** (attempt - 1))
                    await asyncio.sleep(min(12.0, random.uniform(0, base + 0.25)))
                except Exception as e:
                    last_err = f"unexpected_error:{e.__class__.__name__}"
                    break

        final_class = self._classify_error(last_err)
        await health.record_failure(final_class)
        return None, last_err or "request_failed"

    async def fetch_quote(self, symbol: str) -> Tuple[Dict[str, Any], Optional[str]]:
        sym_raw = (symbol or "").strip().upper()
        sym = normalize_eodhd_symbol(sym_raw)
        if not sym:
            return {}, "invalid_symbol"

        if _KSA_RE.match(sym) and _ksa_blocked_by_default() and not _allow_ksa_override():
            return {}, "ksa_blocked"

        ck = f"q:{sym}"
        cached = await self.quote_cache.get(ck)
        if cached:
            return cached, None

        async def _do() -> Tuple[Dict[str, Any], Optional[str]]:
            warnings_list: List[str] = []
            data, err = await self._request_json(f"real-time/{sym}", params={})
            if err or not isinstance(data, dict):
                # v4.8.0 AC: circuit-open path
                if err == "circuit_open":
                    return _build_circuit_open_patch(sym_raw, sym), err
                # v4.9.0 AH: per-failure path — _build_error_patch_with_geo
                # adds `provider_unhealthy:eodhd` to warnings automatically
                # when the err indicates an auth-class failure.
                return _build_error_patch_with_geo(sym_raw, sym, err or "bad_payload"), err or "bad_payload"

            # v4.9.2 AO: response identity guard — the real-time payload
            # declares which instrument it belongs to in `code`; a definite
            # mismatch means this response is NOT ours (crossed under load).
            # Drop it exactly like a fetch failure so the engine falls
            # through, and never let it into quote_cache.
            if _identity_guard_enabled():
                _got = _response_identity_mismatch(sym, data.get("code"))
                if _got:
                    _err = f"identity_mismatch got={_got} want={sym}"
                    logger.warning(
                        "[eodhd v%s] real-time identity mismatch: requested %s got %s — payload dropped",
                        PROVIDER_VERSION, sym, _got,
                    )
                    return _build_error_patch_with_geo(
                        sym_raw, sym, _err,
                        extra_warnings=["provider_identity_mismatch:eodhd"],
                    ), _err

            close = safe_float(_first_present(data.get("close"), data.get("adjusted_close"), data.get("last"), data.get("price")))
            prev = safe_float(_first_present(data.get("previousClose"), data.get("previous_close"), data.get("prev_close")))
            open_px = safe_float(_first_present(data.get("open"), data.get("dayOpen"), data.get("day_open")))
            high_px = safe_float(_first_present(data.get("high"), data.get("dayHigh"), data.get("day_high")))
            low_px = safe_float(_first_present(data.get("low"), data.get("dayLow"), data.get("day_low")))
            volume = safe_float(_first_present(data.get("volume"), data.get("shareVolume"), data.get("avgVolume")))
            chg = safe_float(_first_present(data.get("change"), data.get("price_change")))

            if chg is None and close is not None and prev not in (None, 0.0):
                chg = close - prev
            # v4.15.0: EODHD's real-time change_p is PERCENT POINTS (1.23 == +1.23%).
            # Under the old heuristic a sub-1.5% move (e.g. +0.8%) was stored as +80%.
            change_frac = _pct_merge(_first_present(data.get("change_p"), data.get("percent_change"), data.get("changePercent")))
            if change_frac is None and close is not None and prev not in (None, 0.0):
                change_frac = (close / prev) - 1.0

            exchange = safe_str(_first_present(data.get("exchange"), data.get("fullExchangeName"), data.get("primaryExchange")))
            currency = _canonicalize_currency_code(_first_present(data.get("currency"), data.get("currency_code")))
            market_cap = safe_float(_first_present(data.get("market_cap"), data.get("marketCapitalization"), data.get("marketCapitalisation")))

            geo = _suffix_derived_geo_defaults(sym_raw)
            if not exchange and geo["exchange"]:
                exchange = geo["exchange"]
                warnings_list.append("quote_exchange_from_suffix")
            if not currency and geo["currency"]:
                currency = geo["currency"]
                warnings_list.append("quote_currency_from_suffix")

            if close is None:
                warnings_list.append("quote_current_price_missing")
            if exchange is None:
                warnings_list.append("quote_exchange_missing")
            if currency is None:
                warnings_list.append("quote_currency_missing")

            patch = _clean_patch(
                {
                    "symbol": sym_raw,
                    "symbol_normalized": sym,
                    "provider": PROVIDER_NAME,
                    "data_source": PROVIDER_NAME,
                    "name": safe_str(_first_present(data.get("name"), data.get("shortName"), data.get("longName"))),
                    "exchange": exchange,
                    "currency": currency,
                    "current_price": close,
                    "price": close,
                    "previous_close": prev,
                    "prev_close": prev,
                    "day_open": open_px,
                    "open": open_px,
                    "day_high": high_px,
                    "day_low": low_px,
                    "volume": volume,
                    "market_cap": market_cap,
                    "price_change": chg,
                    "change": chg,
                    "percent_change": change_frac,
                    "change_pct": change_frac,
                    "timestamp": safe_str(_first_present(data.get("timestamp"), data.get("date"))),
                    "warnings": warnings_list if warnings_list else None,
                    "last_updated_utc": _utc_iso(),
                    "last_updated_riyadh": _riyadh_iso(),
                }
            )
            # v4.13.0 AS-1: drop provider field-ceiling sentinels
            # (999999.9999 in prev-close / 52W / day-range fields) before
            # the patch can enter quote_cache or reach the engine. Live
            # case: 000660.KS previous_close=999999.9999 vs true
            # 2,425,000 fabricated a +40.5%-class daily move on the
            # KRW leaders (207940.KS shipped +40.5% to the sheet).
            if _sentinel_scrub_enabled():
                _as1_tags = _scrub_provider_sentinels(patch)
                if _as1_tags:
                    _merge_warnings_inplace(patch, _as1_tags)
                    # derived day-move fields were computed against the
                    # sentinel above — they are fabrications; drop them.
                    if any(t.endswith(":previous_close") or t.endswith(":prev_close") for t in _as1_tags):
                        patch["price_change"] = None
                        patch["change"] = None
                        patch["percent_change"] = None
                        patch["change_pct"] = None
            await self.quote_cache.set(ck, patch)
            return patch, None

        return await self._sf.do(ck, _do)

    async def fetch_fundamentals(self, symbol: str) -> Tuple[Dict[str, Any], Optional[str]]:
        sym_raw = (symbol or "").strip().upper()
        sym = normalize_eodhd_symbol(sym_raw)
        if not sym:
            return {}, "invalid_symbol"

        if _KSA_RE.match(sym) and _ksa_blocked_by_default() and not _allow_ksa_override():
            return {}, "ksa_blocked"

        margin_unit_aware = _eodhd_unit_aware_enabled()
        margin_version = _MARGIN_FRACTION_VERSION if margin_unit_aware else _MARGIN_LEGACY_VERSION
        # v4.19.0: an armed patch carries two more keys, so it gets its own
        # cache segment; off, the key is byte-identical to v4.18.5.
        analyst_target = _eodhd_analyst_target_enabled()
        # v4.20.0: strict twelve-month figures get their own cache segment ('ttm1:'), so a
        # cached legacy patch (half-years summed as quarters) is never served as a strict one.
        # v4.21.0: the dividend contract gets its own segment ('' when off).
        ck = (f"f:eps_basis_v1:{margin_version}:{'at1:' if analyst_target else ''}"
              f"{'ttm1:' if _eodhd_ttm_strict_enabled() else ''}"
              f"{_dividend_units_cache_segment()}{sym}")
        cached = await self.fund_cache.get(ck)
        if cached:
            return cached, None

        async def _do() -> Tuple[Dict[str, Any], Optional[str]]:
            warnings_list: List[str] = []
            data, err = await self._request_json(f"fundamentals/{sym}", params={})
            if err or not isinstance(data, dict):
                # v4.8.0 AC + v4.9.0 AH paths
                if err == "circuit_open":
                    return _build_circuit_open_patch(sym_raw, sym), err
                return _build_error_patch_with_geo(sym_raw, sym, err or "bad_payload"), err or "bad_payload"

            general = data.get("General") or {}
            highlights = data.get("Highlights") or {}
            valuation = data.get("Valuation") or {}
            shares = data.get("SharesStats") or {}
            tech = data.get("Technicals") or {}
            splits = data.get("SplitsDividends") or {}
            etf_data = data.get("ETF_Data") or {}
            financials = data.get("Financials") or {}
            # v4.19.0: analyst consensus target and rating count, only when armed.
            analyst_fields = _analyst_target_fields(
                highlights, data.get("AnalystRatings")) if analyst_target else {}

            # v4.9.2 AO: response identity guard — fundamentals declare
            # their instrument in General.Code / General.Exchange; a definite
            # mismatch means a crossed payload. Drop before extraction and
            # never let it into fund_cache.
            # v4.14.0 (AO-4): capture whether the payload DECLARED a code at
            # all. The v4.9.2 helper is lenient by design (absent code -> no
            # judgement), which under the documented throttle-storm partial
            # payloads lets a foreign General.Name ride in unverifiable —
            # the residual leak behind the v36 fresh crossed names. An
            # undeclared payload keeps its numerics but forfeits its
            # identity fields (stripped at the single pre-cache choke below).
            _ao4_code_present = bool(str(general.get("Code") or "").strip())
            if _identity_guard_enabled():
                _got = _response_identity_mismatch(
                    sym, general.get("Code"), general.get("Exchange"))
                if _got:
                    _err = f"identity_mismatch got={_got} want={sym}"
                    logger.warning(
                        "[eodhd v%s] fundamentals identity mismatch: requested %s got %s — payload dropped",
                        PROVIDER_VERSION, sym, _got,
                    )
                    return _build_error_patch_with_geo(
                        sym_raw, sym, _err,
                        extra_warnings=["provider_identity_mismatch:eodhd"],
                    ), _err
                if not _ao4_code_present:
                    warnings_list.append("eodhd_identity_unverified")

            if not general and not highlights and not financials:
                warnings_list.append("fundamentals_empty")

            income_q = _statement_rows(financials, "Income_Statement", "quarterly")
            income_y = _statement_rows(financials, "Income_Statement", "yearly")
            cash_q = _statement_rows(financials, "Cash_Flow", "quarterly")
            cash_y = _statement_rows(financials, "Cash_Flow", "yearly")
            balance_q = _statement_rows(financials, "Balance_Sheet", "quarterly")
            balance_y = _statement_rows(financials, "Balance_Sheet", "yearly")

            # v4.20.0 [TTM-PERIODS]: twelve-month figures from whole periods (four
            # quarters or two half-years, by their dates) and growth against the
            # same period a year earlier by date. TFB_EODHD_TTM_STRICT=0 keeps the
            # legacy sums of the first four rows below.
            if _eodhd_ttm_strict_enabled():
                _today = datetime.now(timezone.utc).date()
                _rev_keys = ("totalRevenue", "revenue", "Revenue")
                revenue_ttm, _rev_end, _rev_basis = _ttm_value(income_q, income_y, _today, *_rev_keys)

                # Margin numerators over exactly revenue's periods (the same quarters, half-years
                # or fiscal year); net income keeps its own best window for the EPS/ROE/ROA fallbacks.
                gross_profit_ttm = _ttm_value_at(income_q, income_y, _rev_end, _rev_basis, "grossProfit", "GrossProfit")
                operating_income_ttm = _ttm_value_at(
                    income_q, income_y, _rev_end, _rev_basis, "operatingIncome", "OperatingIncome")
                net_income_ttm, _ni_end, _ni_basis = _ttm_value(income_q, income_y, _today, "netIncome", "NetIncome")
                _ni_on_revenue = _ttm_value_at(income_q, income_y, _rev_end, _rev_basis, "netIncome", "NetIncome")
                cfo_ttm, _cfo_end, _cfo_basis = _ttm_value(
                    cash_q, cash_y, _today, "totalCashFromOperatingActivities", "operatingCashFlow", "OperatingCashFlow")
                capex_ttm = _ttm_value_at(cash_q, cash_y, _cfo_end, _cfo_basis,
                                          "capitalExpenditures", "CapitalExpenditure", "capitalExpenditure")
                fcf_ttm = None
                if cfo_ttm is not None and capex_ttm is not None:
                    fcf_ttm = cfo_ttm - abs(capex_ttm)
                elif cfo_ttm is not None:
                    warnings_list.append("eodhd_fcf:no_capex")   # free cash flow needs capex: left empty
                revenue_growth_yoy = _yoy_change(income_q, income_y, *_rev_keys)
                earnings_growth = _yoy_change(income_q, income_y, "netIncome", "NetIncome")
                gross_margin = _safe_div(gross_profit_ttm, revenue_ttm)
                operating_margin = _safe_div(operating_income_ttm, revenue_ttm)
                profit_margin = _safe_div(_ni_on_revenue, revenue_ttm)
                if _rev_basis != "4q":
                    warnings_list.append("eodhd_ttm:" + _rev_basis)   # 2h, fy or none:<reason>
            else:
                _rev_basis = "legacy"
                revenue_ttm = _sum_latest_n(income_q, 4, "totalRevenue", "revenue", "Revenue")
                gross_profit_ttm = _sum_latest_n(income_q, 4, "grossProfit", "GrossProfit")
                operating_income_ttm = _sum_latest_n(income_q, 4, "operatingIncome", "OperatingIncome")
                net_income_ttm = _sum_latest_n(income_q, 4, "netIncome", "NetIncome")
                cfo_ttm = _sum_latest_n(cash_q, 4, "totalCashFromOperatingActivities", "operatingCashFlow", "OperatingCashFlow")
                capex_ttm = _sum_latest_n(cash_q, 4, "capitalExpenditures", "CapitalExpenditure", "capitalExpenditure")
                fcf_ttm = None
                if cfo_ttm is not None and capex_ttm is not None:
                    fcf_ttm = cfo_ttm - abs(capex_ttm)
                elif cfo_ttm is not None:
                    fcf_ttm = cfo_ttm

                latest_rev_q = _latest_numeric(income_q, "totalRevenue", "revenue", "Revenue")
                prev_year_rev_q = None
                if len(income_q) >= 5:
                    prev_year_rev_q = _pick_numeric(income_q[4], "totalRevenue", "revenue", "Revenue")
                revenue_growth_yoy = None
                if latest_rev_q is not None and prev_year_rev_q not in (None, 0.0):
                    revenue_growth_yoy = (latest_rev_q / prev_year_rev_q) - 1.0
                if revenue_growth_yoy is None:
                    latest_rev_y = _latest_numeric(income_y, "totalRevenue", "revenue", "Revenue")
                    prev_rev_y = _pick_numeric(income_y[1], "totalRevenue", "revenue", "Revenue") if len(income_y) >= 2 else None
                    if latest_rev_y is not None and prev_rev_y not in (None, 0.0):
                        revenue_growth_yoy = (latest_rev_y / prev_rev_y) - 1.0

                latest_net_q = _latest_numeric(income_q, "netIncome", "NetIncome")
                prev_year_net_q = _pick_numeric(income_q[4], "netIncome", "NetIncome") if len(income_q) >= 5 else None
                earnings_growth = None
                if latest_net_q is not None and prev_year_net_q not in (None, 0.0):
                    earnings_growth = (latest_net_q / prev_year_net_q) - 1.0

                gross_margin = _safe_div(gross_profit_ttm, revenue_ttm)
                operating_margin = _safe_div(operating_income_ttm, revenue_ttm)
                profit_margin = _safe_div(net_income_ttm, revenue_ttm)
            margin_values: Dict[str, Optional[float]] = {}
            margin_units: Dict[str, Dict[str, Any]] = {}
            operating_key = "OperatingMarginTTM" if margin_unit_aware \
                and safe_float(highlights.get("OperatingMarginTTM")) is not None else "OperatingMargin"
            for field, supplier_key, fraction, numerator, source_unit in (
                ("gross_margin", "GrossMargin", gross_margin, "grossProfit", "unknown"),
                ("operating_margin", operating_key, operating_margin, "operatingIncome",
                 "fraction" if operating_key == "OperatingMarginTTM" else "unknown"),
                ("profit_margin", "ProfitMargin", profit_margin, "netIncome", "fraction"),
            ):
                value, receipt = _margin_from_sources(
                    highlights.get(supplier_key), fraction, f"Highlights.{supplier_key}",
                    f"Financials.Income_Statement.{'yearly' if _rev_basis == 'fy' else 'quarterly'}:{numerator}_ttm/revenue_ttm",
                    unit_aware=margin_unit_aware, source_unit=source_unit,
                )
                margin_values[field] = value
                if receipt is not None:
                    margin_units[field] = receipt

            latest_bs = balance_q[0] if balance_q else (balance_y[0] if balance_y else {})
            total_assets = _pick_numeric(latest_bs, "totalAssets", "TotalAssets")
            total_equity = _pick_numeric(
                latest_bs,
                "totalStockholderEquity",
                "totalShareholderEquity",
                "shareholdersEquity",
                "totalEquity",
                "TotalStockholderEquity",
            )
            total_debt = _first_present(
                _pick_numeric(latest_bs, "shortLongTermDebtTotal", "ShortLongTermDebtTotal"),
                _pick_numeric(latest_bs, "totalDebt", "TotalDebt"),
                _sum_present(
                    [
                        _pick_numeric(latest_bs, "shortTermDebt", "ShortTermDebt"),
                        _pick_numeric(latest_bs, "longTermDebt", "LongTermDebt"),
                    ]
                ),
            )
            debt_to_equity = _safe_div(total_debt, total_equity)
            # v4.15.0 UNIT-AWARE: highlights.ROE/ROA are PERCENT POINTS; the _safe_div
            # fallbacks are TRUE FRACTIONS computed right here. Converting each at its
            # OWN unit is the whole fix — the old single-heuristic form could not tell
            # a 1.2 that meant "1.2% ROA" from a 1.2 that meant "120% ROA".
            roe = _pct_merge(highlights.get("ROE"), _safe_div(net_income_ttm, total_equity))
            roa = _pct_merge(highlights.get("ROA"), _safe_div(net_income_ttm, total_assets))

            shares_raw = _first_present(shares.get("SharesOutstanding"), highlights.get("SharesOutstanding"))
            shares_outstanding = safe_float(shares_raw)
            shares_source = "SharesStats.SharesOutstanding" if _first_present(shares.get("SharesOutstanding")) is not None \
                else "Highlights.SharesOutstanding"
            float_shares = safe_float(_first_present(shares.get("SharesFloat"), shares.get("FloatShares"), highlights.get("SharesFloat")))
            market_cap = safe_float(_first_present(highlights.get("MarketCapitalization"), general.get("MarketCapitalization")))

            week_52_high = safe_float(_first_present(tech.get("52WeekHigh"), tech.get("WeekHigh52"), highlights.get("52WeekHigh")))
            week_52_low = safe_float(_first_present(tech.get("52WeekLow"), tech.get("WeekLow52"), highlights.get("52WeekLow")))

            asset_class = _infer_asset_class(general, etf_data)
            country = safe_str(_first_present(general.get("CountryISO"), general.get("CountryName"), general.get("Country")))
            exchange = safe_str(_first_present(general.get("Exchange"), general.get("PrimaryExchange")))
            currency = _canonicalize_currency_code(_first_present(general.get("CurrencyCode"), general.get("Currency"), highlights.get("Currency")))

            geo = _suffix_derived_geo_defaults(sym_raw)
            if not country and geo["country"]:
                country = geo["country"]
                warnings_list.append("fundamentals_country_from_suffix")
            if not currency and geo["currency"]:
                currency = geo["currency"]
                warnings_list.append("fundamentals_currency_from_suffix")
            if not exchange and geo["exchange"]:
                exchange = geo["exchange"]
                warnings_list.append("fundamentals_exchange_from_suffix")

            sector_val = safe_str(general.get("Sector"))
            industry_val = safe_str(general.get("Industry"))
            if not industry_val:
                warnings_list.append("industry_missing_from_provider")
            if not sector_val:
                warnings_list.append("sector_missing_from_provider")

            # v4.15.0: all three yield sources are PERCENT POINTS. This is the field that
            # broke hardest (40% of rows, median 104x) because so many equities yield
            # under 1.5% and therefore fell into the old passthrough branch.
            _dy_raw = _first_present(
                splits.get("ForwardAnnualDividendYield"),
                highlights.get("DividendYield"),
                splits.get("TrailingAnnualDividendYield"),
            )
            dividend_yield = _pct_merge(_dy_raw)
            _pr_raw = _first_present(splits.get("PayoutRatio"), highlights.get("PayoutRatio"))
            payout_ratio = _pct_merge(_pr_raw)
            # v4.21.0 [DIV-UNITS]: the supplier documents all five fields as
            # FRACTIONS. enforce publishes the raw value; observe only tags the
            # values it would change; off is byte-identical.
            _div_mode = _dividend_units_mode()
            if _div_mode != "off":
                dividend_yield = _dividend_units_apply(
                    dividend_yield, _already_frac(_dy_raw), "dividend_yield", _div_mode, warnings_list)
                payout_ratio = _dividend_units_apply(
                    payout_ratio, _already_frac(_pr_raw), "payout_ratio", _div_mode, warnings_list)

            # ---- Separate reported TTM, analyst estimates and derived proxies ----
            _EPS_FALLBACK_CEILING = 500.0
            _EPS_FALLBACK_FLOOR = -200.0

            # Provider glossary: EarningsShare / DilutedEpsTTM are reported
            # diluted TTM; EPSEstimateCurrentYear is an analyst estimate for a
            # different period. Missing actuals must not select that estimate.
            eps_source = None
            eps_ttm_final = None
            for field in ("EarningsShare", "DilutedEpsTTM"):
                value = safe_float(highlights.get(field))
                if value is not None:
                    eps_ttm_final, eps_source = value, f"Highlights.{field}"
                    break
            eps_estimate = safe_float(highlights.get("EPSEstimateCurrentYear"))
            eps_basis = "reported_diluted_ttm"
            eps_proxy = None
            if eps_ttm_final is None and eps_estimate is not None:
                warnings_list.append("eps_ttm_estimate_excluded")
            if eps_ttm_final is None:
                if net_income_ttm is not None and shares_outstanding is not None and shares_outstanding > 0:
                    candidate = net_income_ttm / shares_outstanding
                    if _EPS_FALLBACK_FLOOR <= candidate <= _EPS_FALLBACK_CEILING:
                        # The sum can contain fewer than four quarters; current
                        # shares are not period-weighted diluted shares either.
                        # Retain the proxy as diagnostics, never a TTM/scoring
                        # input even when four quarterly records are available.
                        eps_proxy = candidate
                        warnings_list.append("eps_ttm_proxy_excluded")
                    else:
                        logger.debug(
                            "[eodhd v4.9.1] eps_ttm fallback rejected for %s: "
                            "computed=%.4f outside bounds [%.1f, %.1f] (likely units mismatch)",
                            sym, candidate, _EPS_FALLBACK_FLOOR, _EPS_FALLBACK_CEILING,
                        )
                        warnings_list.append("eps_ttm_fallback_rejected")
                warnings_list.append("eps_ttm_unavailable")

            collected_at = _utc_iso()
            eps_evidence = {}
            for field, value, basis, source in (
                ("eps_ttm", eps_ttm_final, eps_basis, eps_source),
                ("eps_estimate_current_year", eps_estimate, "current_fiscal_year_estimate",
                 "Highlights.EPSEstimateCurrentYear"),
                ("eps_net_income_current_shares", eps_proxy, "derived_net_income_over_current_shares",
                 f"Financials.Income_Statement.quarterly.netIncome/{shares_source}"),
            ):
                if value is not None:
                    eps_evidence[field] = {
                        "value": value, "basis": basis, "source_field": source,
                        "provider": PROVIDER_NAME,
                        # Keep source date and collection clock distinct. These
                        # are not a quote/session freshness certification.
                        "provider_updated_at": safe_str(general.get("UpdatedAt")),
                        "period_end": safe_str(highlights.get("MostRecentQuarter"))
                        if basis == "reported_diluted_ttm" else None,
                        "collected_at_utc": collected_at,
                    }
            patch = _clean_patch(
                {
                    "symbol": sym_raw,
                    "symbol_normalized": sym,
                    "provider": PROVIDER_NAME,
                    "data_source": PROVIDER_NAME,
                    "name": safe_str(_first_present(general.get("Name"), general.get("ShortName"), general.get("LongName"))),
                    "exchange": exchange,
                    "currency": currency,
                    "country": country,
                    "sector": sector_val,
                    "industry": industry_val,
                    "asset_class": asset_class,
                    "asset_type": asset_class,
                    "market_cap": market_cap,
                    "enterprise_value": safe_float(_first_present(highlights.get("EnterpriseValue"), valuation.get("EnterpriseValue"))),
                    "shares_outstanding": shares_outstanding,
                    "float_shares": float_shares,
                    "shares_float": float_shares,
                    "eps_ttm": eps_ttm_final,
                    "eps_estimate_current_year": eps_estimate,
                    "eps_net_income_current_shares": eps_proxy,
                    "_eps_basis": eps_evidence or None,
                    "pe_ttm": safe_float(_first_present(valuation.get("TrailingPE"), highlights.get("PERatio"))),
                    "forward_pe": safe_float(_first_present(valuation.get("ForwardPE"), highlights.get("ForwardPE"))),
                    "pb_ratio": safe_float(_first_present(valuation.get("PriceBookMRQ"), valuation.get("PriceBook"))),
                    "ps_ratio": safe_float(_first_present(valuation.get("PriceSalesTTM"), valuation.get("PriceSales"))),
                    "peg_ratio": safe_float(_first_present(valuation.get("PEGRatio"), valuation.get("PegRatio"))),
                    "ev_ebitda": safe_float(_first_present(valuation.get("EnterpriseValueEbitda"), valuation.get("EnterpriseValueEBITDA"))),
                    "pb": safe_float(_first_present(valuation.get("PriceBookMRQ"), valuation.get("PriceBook"))),
                    "ps": safe_float(_first_present(valuation.get("PriceSalesTTM"), valuation.get("PriceSales"))),
                    "peg": safe_float(_first_present(valuation.get("PEGRatio"), valuation.get("PegRatio"))),
                    "dividend_yield": dividend_yield,
                    "payout_ratio": payout_ratio,
                    "roe": roe,
                    "roa": roa,
                    # Margins use the source-specific receipt policy above.
                    # Generic non-margin conversion retains its v4.15.0 behavior.
                    "net_margin": margin_values["profit_margin"],
                    "revenue_growth": _pct_merge(highlights.get("RevenueGrowth"), revenue_growth_yoy),
                    "revenue_growth_yoy": _pct_merge(highlights.get("RevenueGrowth"), revenue_growth_yoy),
                    "earnings_growth": _pct_merge(highlights.get("EarningsGrowth"), earnings_growth),
                    "beta": safe_float(_first_present(tech.get("Beta"), highlights.get("Beta"))),
                    "beta_5y": safe_float(_first_present(tech.get("Beta"), highlights.get("Beta"))),
                    "week_52_high": week_52_high,
                    "week_52_low": week_52_low,
                    "revenue_ttm": revenue_ttm,
                    "revenue": revenue_ttm,
                    # Native margin fields are fractions. Explicit percent
                    # strings and computed ratios retain their own unit basis;
                    # bare nonstandard aliases remain unproven.
                    "gross_margin": margin_values["gross_margin"],
                    "operating_margin": margin_values["operating_margin"],
                    "profit_margin": margin_values["profit_margin"],
                    _MARGIN_UNIT_KEY: margin_units or None,
                    "free_cash_flow_ttm": fcf_ttm,
                    "fcf_ttm": fcf_ttm,
                    "debt_to_equity": debt_to_equity,
                    "d_e_ratio": debt_to_equity,
                    # v4.19.0: absent unless TFB_EODHD_ANALYST_TARGET=1.
                    "target_mean_price": analyst_fields.get("target_mean_price"),
                    "analyst_count": analyst_fields.get("analyst_count"),
                    "warnings": warnings_list if warnings_list else None,
                    "last_updated_utc": collected_at,
                    "last_updated_riyadh": _riyadh_iso(),
                }
            )
            # v4.14.0 (AO-4): UNDECLARED-IDENTITY QUARANTINE — single
            # pre-cache choke. A payload that declared no General.Code is
            # identity-unverifiable: its numerics (the endpoint's purpose)
            # flow, its identity fields do not. Mirrors engine-side Fix AW-2
            # (data_engine_v2 v5.112.0) so the seam is defended on BOTH
            # sides. Tag eodhd_identity_unverified (appended at the guard
            # site above) is substring-safe for the reliability scan.
            if _identity_guard_enabled() and not _ao4_code_present:
                for _ao4_k in ("name", "exchange", "currency", "country", "sector", "industry"):
                    patch.pop(_ao4_k, None)
            await self.fund_cache.set(ck, patch)
            return patch, None

        return await self._sf.do(ck, _do)

    async def fetch_history_stats(self, symbol: str) -> Tuple[Dict[str, Any], Optional[str]]:
        sym_raw = (symbol or "").strip().upper()
        sym = normalize_eodhd_symbol(sym_raw)
        if not sym:
            return {}, "invalid_symbol"

        if _KSA_RE.match(sym) and _ksa_blocked_by_default() and not _allow_ksa_override():
            return {}, "ksa_blocked"

        ck = f"h:{sym}"
        cached = await self.hist_cache.get(ck)
        if cached:
            return cached, None

        async def _do() -> Tuple[Dict[str, Any], Optional[str]]:
            warnings_list: List[str] = []
            days = _env_int("EODHD_HISTORY_DAYS", 420, lo=60, hi=5000)
            from_date = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d")
            data, err = await self._request_json(f"eod/{sym}", params={"from": from_date})
            if err or not isinstance(data, list):
                # v4.8.0 AC + v4.9.0 AH paths
                if err == "circuit_open":
                    return _build_circuit_open_patch(sym_raw, sym), err
                return _build_error_patch_with_geo(sym_raw, sym, err or "bad_payload"), err or "bad_payload"

            rows = [r for r in data if isinstance(r, dict)]
            rows = [r for r in rows if safe_float(r.get("close")) is not None]
            rows.sort(key=lambda r: safe_str(r.get("date")) or "")

            closes: List[float] = []
            highs: List[float] = []
            lows: List[float] = []
            opens: List[float] = []
            vols: List[float] = []
            last_hist_dt: Optional[str] = None

            for row in rows:
                c = safe_float(row.get("close"))
                if c is not None:
                    closes.append(c)
                    last_hist_dt = safe_str(row.get("date")) or last_hist_dt
                h = safe_float(row.get("high"))
                if h is not None:
                    highs.append(h)
                l = safe_float(row.get("low"))
                if l is not None:
                    lows.append(l)
                o = safe_float(row.get("open"))
                if o is not None:
                    opens.append(o)
                v = safe_float(row.get("volume"))
                if v is not None:
                    vols.append(v)

            n = len(closes)
            if n == 0:
                warnings_list.append("history_empty")
                patch = _clean_patch(
                    {
                        "symbol": sym_raw,
                        "symbol_normalized": sym,
                        "provider": PROVIDER_NAME,
                        "data_source": PROVIDER_NAME,
                        "history_points": 0,
                        "history_source": PROVIDER_NAME,
                        "warnings": warnings_list,
                        "last_updated_utc": _utc_iso(),
                        "last_updated_riyadh": _riyadh_iso(),
                    }
                )
                await self.hist_cache.set(ck, patch)
                return patch, None

            if n < 2:
                warnings_list.append("history_too_short")
                patch = _clean_patch(
                    {
                        "symbol": sym_raw,
                        "symbol_normalized": sym,
                        "provider": PROVIDER_NAME,
                        "data_source": PROVIDER_NAME,
                        "history_points": n,
                        "history_source": PROVIDER_NAME,
                        "history_last_utc": last_hist_dt,
                        "warnings": warnings_list,
                        "last_updated_utc": _utc_iso(),
                        "last_updated_riyadh": _riyadh_iso(),
                    }
                )
                await self.hist_cache.set(ck, patch)
                return patch, None

            latest_row = rows[-1]
            prev_row = rows[-2] if len(rows) >= 2 else {}
            last = closes[-1]
            prev = safe_float(prev_row.get("close"))
            latest_open = safe_float(latest_row.get("open"))
            latest_high = safe_float(latest_row.get("high"))
            latest_low = safe_float(latest_row.get("low"))
            latest_vol = safe_float(latest_row.get("volume"))
            history_price_change = (last - prev) if (last is not None and prev not in (None, 0.0)) else None
            history_percent_change = ((last / prev) - 1.0) if (last is not None and prev not in (None, 0.0)) else None

            win_52 = _env_int("EODHD_HISTORY_WINDOW_52W", 252, lo=60, hi=800)
            close_win = closes[-min(win_52, len(closes)):]
            high_win = highs[-min(win_52, len(highs)):] if highs else []
            low_win = lows[-min(win_52, len(lows)):] if lows else []
            high_52 = max(high_win) if high_win else max(close_win)
            low_52 = min(low_win) if low_win else min(close_win)
            pos_52_frac = None
            if high_52 != low_52:
                pos_52_frac = (last - low_52) / (high_52 - low_52)

            # v4.7.1 FIX-A: convert fraction (0-1) to percent points (0-100)
            pos_52_pct = (pos_52_frac * 100.0) if pos_52_frac is not None else None

            avg_vol_10 = sum(vols[-10:]) / 10.0 if len(vols) >= 10 else (sum(vols) / len(vols) if vols else None)
            avg_vol_30 = sum(vols[-30:]) / 30.0 if len(vols) >= 30 else (sum(vols) / len(vols) if vols else None)

            rets_all = _daily_returns(closes)
            rets_1y = rets_all[-min(len(rets_all), 252):] if rets_all else []
            rets_90 = rets_all[-min(len(rets_all), 90):] if rets_all else []
            rets_30 = rets_all[-min(len(rets_all), 30):] if rets_all else []

            vol_30 = _annualized_vol(rets_30)
            vol_90 = _annualized_vol(rets_90)
            vol_1y = _annualized_vol(rets_1y)
            mdd_1y = _max_drawdown(closes[-min(len(closes), 252):])
            var95 = _var_95_1d(rets_1y)
            rf = _env_float("EODHD_RISK_FREE_RATE", 0.03, lo=0.0, hi=0.20)
            sharpe = _sharpe_1y(rets_1y, rf_annual=rf)
            rsi14 = _rsi14(closes[-100:])

            if n >= 60 and vol_30 is None and vol_90 is None and sharpe is None and var95 is None and mdd_1y is None:
                warnings_list.append("risk_metrics_unavailable")

            def _ret(k: int) -> Optional[float]:
                if n <= k:
                    return None
                base = closes[-1 - k]
                if not base:
                    return None
                return (last / base) - 1.0

            patch = _clean_patch(
                {
                    "symbol": sym_raw,
                    "symbol_normalized": sym,
                    "provider": PROVIDER_NAME,
                    "data_source": PROVIDER_NAME,
                    # v4.11.0 (Fix AR support): disclose the exchange-local
                    # date of the last bar backing current_price so the
                    # engine's bar-age gate can judge its freshness.
                    "timestamp": last_hist_dt,
                    "current_price": last,
                    "price": last,
                    "previous_close": prev,
                    "prev_close": prev,
                    "day_open": latest_open,
                    "open": latest_open,
                    "day_high": latest_high,
                    "day_low": latest_low,
                    "volume": latest_vol,
                    "price_change": history_price_change,
                    "change": history_price_change,
                    "percent_change": history_percent_change,
                    "change_pct": history_percent_change,
                    "week_52_low": low_52,
                    "week_52_high": high_52,
                    "week_52_position_pct": pos_52_pct,
                    "avg_vol_10d": avg_vol_10,
                    "avg_volume_10d": avg_vol_10,
                    "avg_vol_30d": avg_vol_30,
                    "avg_volume_30d": avg_vol_30,
                    "rsi_14": rsi14,
                    "volatility_30d": vol_30,
                    "volatility_90d": vol_90,
                    "volatility_365d": vol_1y,
                    "max_drawdown_1y": mdd_1y,
                    "var_95_1d": var95,
                    "sharpe_1y": sharpe,
                    "returns_1w": _ret(5),
                    "returns_1m": _ret(21),
                    "returns_3m": _ret(63),
                    "returns_6m": _ret(126),
                    "returns_12m": _ret(252),
                    "history_points": n,
                    "history_source": PROVIDER_NAME,
                    "history_last_utc": last_hist_dt,
                    "warnings": warnings_list if warnings_list else None,
                    "last_updated_utc": _utc_iso(),
                    "last_updated_riyadh": _riyadh_iso(),
                }
            )
            patch["52w_high"] = patch.get("week_52_high")
            patch["52w_low"] = patch.get("week_52_low")
            patch["position_52w_pct"] = patch.get("week_52_position_pct")

            await self.hist_cache.set(ck, patch)
            return patch, None

        return await self._sf.do(ck, _do)

    async def fetch_enriched_quote_patch(self, symbol: str) -> Dict[str, Any]:
        now_utc = _utc_iso()
        now_riy = _riyadh_iso()
        sym_raw = (symbol or "").strip().upper()
        sym_norm = normalize_eodhd_symbol(sym_raw)

        if not sym_norm:
            return _clean_patch(
                {
                    "symbol": sym_raw,
                    "symbol_normalized": "",
                    "provider": PROVIDER_NAME,
                    "data_source": PROVIDER_NAME,
                    "data_quality": "MISSING",
                    "error": "invalid_symbol",
                    "error_detail": "normalize_eodhd_symbol returned empty",
                    "last_error_class": "InvalidSymbol",
                    "warnings": ["fetch_failed:invalid_symbol"],
                    "last_updated_utc": now_utc,
                    "last_updated_riyadh": now_riy,
                }
            )

        if not self.api_key:
            return _clean_patch(
                {
                    "symbol": sym_raw,
                    "symbol_normalized": sym_norm,
                    "provider": PROVIDER_NAME,
                    "data_source": PROVIDER_NAME,
                    "data_quality": "MISSING",
                    "error": "missing_api_key",
                    "error_detail": "EODHD_API_KEY (or EODHD_API_TOKEN/EODHD_KEY) is not set",
                    "last_error_class": "MissingApiKey",
                    "warnings": ["fetch_failed:missing_api_key"],
                    "last_updated_utc": now_utc,
                    "last_updated_riyadh": now_riy,
                }
            )

        if _KSA_RE.match(sym_norm) and _ksa_blocked_by_default() and not _allow_ksa_override():
            return _clean_patch(
                {
                    "symbol": sym_raw,
                    "symbol_normalized": sym_norm,
                    "provider": PROVIDER_NAME,
                    "data_source": PROVIDER_NAME,
                    "data_quality": "BLOCKED",
                    "error": "ksa_blocked",
                    "error_detail": "KSA_DISALLOW_EODHD=true (override with ALLOW_EODHD_KSA=1)",
                    "last_error_class": "KsaBlocked",
                    "warnings": ["fetch_failed:ksa_blocked"],
                    "last_updated_utc": now_utc,
                    "last_updated_riyadh": now_riy,
                }
            )

        # v4.8.0 AC: short-circuit when breaker is open.
        health = await _get_health()
        if await health.is_open():
            patch = _build_circuit_open_patch(sym_raw, sym_norm)
            patch["last_updated_utc"] = now_utc
            patch["last_updated_riyadh"] = now_riy
            return _clean_patch(patch)

        enable_fund = _env_bool("EODHD_ENABLE_FUNDAMENTALS", True)
        enable_hist = _env_bool("EODHD_ENABLE_HISTORY", True)

        tasks: List[asyncio.Task] = [asyncio.create_task(self.fetch_quote(sym_raw))]
        if enable_fund:
            tasks.append(asyncio.create_task(self.fetch_fundamentals(sym_raw)))
        if enable_hist:
            tasks.append(asyncio.create_task(self.fetch_history_stats(sym_raw)))

        results = await asyncio.gather(*tasks, return_exceptions=True)

        merged: Dict[str, Any] = {
            "symbol": sym_raw,
            "symbol_normalized": sym_norm,
            "provider": PROVIDER_NAME,
            "data_source": PROVIDER_NAME,
            "data_sources": [PROVIDER_NAME],
            "provider_role": "primary_global",
            "last_updated_utc": now_utc,
            "last_updated_riyadh": now_riy,
        }
        errors: List[str] = []
        last_error_class: Optional[str] = None
        circuit_open_seen = False  # v4.8.0 AC
        unhealthy_error_seen = False  # v4.9.0 AH

        for r in results:
            if isinstance(r, Exception):
                cls_name = r.__class__.__name__
                errors.append(f"exception:{cls_name}")
                last_error_class = cls_name
                continue
            try:
                patch, err = r  # type: ignore[misc]
            except Exception:
                errors.append("bad_task_result")
                last_error_class = last_error_class or "BadTaskResult"
                continue
            if err:
                errors.append(str(err))
                lerr = str(err).lower()
                if "circuit_open" in lerr:
                    circuit_open_seen = True
                    last_error_class = last_error_class or "CircuitOpen"
                elif "auth_error" in lerr:
                    unhealthy_error_seen = True  # v4.9.0 AH
                    last_error_class = last_error_class or "AuthError"
                elif "ip_blocked" in lerr:
                    unhealthy_error_seen = True  # v4.9.0 AH
                    last_error_class = last_error_class or "IpBlocked"
                elif "quota_or_rate_limit" in lerr or "429" in lerr:
                    last_error_class = last_error_class or "RateLimited"
                elif "not_found" in lerr or "404" in lerr:
                    last_error_class = last_error_class or "NotFound"
                elif "network_error" in lerr:
                    last_error_class = last_error_class or "NetworkError"
                elif "bad_payload" in lerr or "invalid_json" in lerr:
                    last_error_class = last_error_class or "InvalidPayload"
                else:
                    last_error_class = last_error_class or "FetchError"

            if isinstance(patch, dict) and patch:
                _merge_warnings_inplace(merged, patch.get("warnings"))

                for k, v in patch.items():
                    if k == "warnings":
                        continue
                    if v is None:
                        continue
                    if k not in merged or merged.get(k) in (None, "", [], {}):
                        merged[k] = v

        # ---- Cross-key consistency fills (v4.6.0 behavior) ----
        if merged.get("current_price") is None and merged.get("price") is not None:
            merged["current_price"] = merged.get("price")
        if merged.get("price") is None and merged.get("current_price") is not None:
            merged["price"] = merged.get("current_price")
        if merged.get("previous_close") is None and merged.get("prev_close") is not None:
            merged["previous_close"] = merged.get("prev_close")
        if merged.get("prev_close") is None and merged.get("previous_close") is not None:
            merged["prev_close"] = merged.get("previous_close")
        if merged.get("open") is None and merged.get("day_open") is not None:
            merged["open"] = merged.get("day_open")
        if merged.get("day_open") is None and merged.get("open") is not None:
            merged["day_open"] = merged.get("open")

        # ---- v4.12.0 (Fix AR-4): truthful bar witness for non-US symbols ----
        # The real-time `timestamp` epoch stamps fresh on stale non-US prices
        # (4503.T at 2,208 vs 2,553.50 live, zero tags). Replace it with the
        # EOD ledger's last bar date (`history_last_utc`, already in this
        # merged patch — zero new HTTP); a date-shaped witness (the v4.11.0
        # history-path disclosure) is already truthful and is kept; with no
        # ledger date available the epoch is DROPPED — honest ignorance beats
        # a lying witness. US symbols unchanged (epoch proven exact).
        def _ar4_date_shaped(v: Any) -> bool:
            s = safe_str(v).strip()
            return len(s) >= 10 and s[:10].count("-") == 2 and s[:4].isdigit()

        if _eod_witness_enabled() and not sym_norm.endswith(".US"):
            if not _ar4_date_shaped(merged.get("timestamp")):
                _ar4_wit = safe_str(merged.get("history_last_utc")).strip()
                if _ar4_date_shaped(_ar4_wit):
                    merged["timestamp"] = _ar4_wit[:10]
                else:
                    merged.pop("timestamp", None)

        if merged.get("market_cap") is None and merged.get("shares_outstanding") is not None and merged.get("current_price") is not None:
            try:
                merged["market_cap"] = float(merged["shares_outstanding"]) * float(merged["current_price"])
            except Exception:
                pass

        if merged.get("percent_change") is None and merged.get("current_price") is not None and merged.get("previous_close") not in (None, 0.0):
            try:
                merged["percent_change"] = (float(merged["current_price"]) / float(merged["previous_close"])) - 1.0
            except Exception:
                pass
        if merged.get("price_change") is None and merged.get("current_price") is not None and merged.get("previous_close") is not None:
            try:
                merged["price_change"] = float(merged["current_price"]) - float(merged["previous_close"])
            except Exception:
                pass

        if merged.get("week_52_position_pct") is None:
            pos = _safe_div(
                (safe_float(merged.get("current_price")) or 0.0) - (safe_float(merged.get("week_52_low")) or 0.0),
                (safe_float(merged.get("week_52_high")) or 0.0) - (safe_float(merged.get("week_52_low")) or 0.0),
            )
            if pos is not None:
                merged["week_52_position_pct"] = pos * 100.0

        # ---- v4.13.0 AS-1: merged-level provider-sentinel scrub ----
        # Belt-and-suspenders with the quote-leg scrub: the history leg
        # and cross-key fills above can re-introduce a sentinel into the
        # merged composite (e.g. week_52_high=999999.9999 on 207940.KS /
        # 012450.KS / 000660.KS, verified against exchange-primary
        # sources 2026-07-06).
        if _sentinel_scrub_enabled():
            _as1_merged_tags = _scrub_provider_sentinels(merged)
            if _as1_merged_tags:
                _merge_warnings_inplace(merged, _as1_merged_tags)
                if any(t.endswith(":previous_close") or t.endswith(":prev_close") for t in _as1_merged_tags):
                    merged["price_change"] = None
                    merged["percent_change"] = None

        # ---- v4.13.0 AS-2: current_price↔previous_close coherence ----
        # A crossed payload can pair one instrument's price with another
        # instrument's previous close (live 2026-07-06 GM batch:
        # NESR.US cp=318.52 prev=27.90 pct=-0.34%; LDI.US cp=61.57
        # prev=1.23). The identity guard cannot see this when `code`
        # echoes the request. Reuse the ZB suspect-ratio test on the
        # pair; on a definite unit-class disagreement drop the previous
        # close AND the day-move fields derived from it.
        if _coherence_guard_enabled():
            _as2_cp = safe_float(merged.get("current_price"))
            _as2_prev = safe_float(merged.get("previous_close"))
            if (
                _as2_cp is not None and _as2_cp > 0
                and _as2_prev is not None and _as2_prev > 0
                and _is_suspect_price_ratio(
                    _as2_cp, _as2_prev, _price_ratio_high(), _price_ratio_low())
            ):
                merged["previous_close"] = None
                merged["prev_close"] = None
                merged["price_change"] = None
                merged["percent_change"] = None
                _merge_warnings_inplace(
                    merged, ["previous_close_incoherent_dropped"])

        # ---- v4.7.3 ZB: merged-level 52W currency-sanity guard ----
        validation_warnings = _validate_52w_bounds_merged(
            merged,
            enabled=_price_sanity_enabled(),
            ratio_high=_price_ratio_high(),
            ratio_low=_price_ratio_low(),
        )
        if validation_warnings:
            _merge_warnings_inplace(merged, validation_warnings)
            if "week_52_high_unit_mismatch_dropped" in validation_warnings or \
               "week_52_low_unit_mismatch_dropped" in validation_warnings:
                if merged.get("week_52_high") is None or merged.get("week_52_low") is None:
                    merged["week_52_position_pct"] = None
                    merged["position_52w_pct"] = None

        # ---- v4.8.0 AC + v4.9.0 AH: cross-provider unhealthy signal ----
        # v4.8.0: if any of the three concurrent fetches surfaced a
        #   circuit_open error, hoist the cross-provider marker.
        # v4.9.0: also hoist when any concurrent fetch saw an auth_error
        #   or ip_blocked error. This is belt-and-suspenders alongside
        #   the per-failure marker added by _build_error_patch_with_geo
        #   on the individual error patches — guarantees the marker is
        #   present on the merged row even if `_clean_patch` or
        #   `_merge_warnings_inplace` somehow dropped a list entry.
        if circuit_open_seen:
            _merge_warnings_inplace(merged, ["circuit_open", "provider_unhealthy:eodhd"])
        elif unhealthy_error_seen:
            _merge_warnings_inplace(merged, ["provider_unhealthy:eodhd"])

        # ---- Final data-quality verdict + legacy warning field ----
        if merged.get("current_price") is None:
            merged["data_quality"] = "MISSING"
            merged["error"] = "fetch_failed"
            merged["error_detail"] = ",".join(sorted(set(errors))) if errors else "no_data"
            if last_error_class:
                merged["last_error_class"] = last_error_class
        else:
            merged["data_quality"] = "OK"
            if errors:
                merged["warning"] = "partial_sources"
                merged["info"] = {"warnings": sorted(set(errors))[:6]}

        # Alias updates after validation
        merged["change"] = merged.get("price_change")
        merged["change_pct"] = merged.get("percent_change")
        merged["52w_high"] = merged.get("week_52_high")
        merged["52w_low"] = merged.get("week_52_low")
        merged["beta_5y"] = merged.get("beta_5y") or merged.get("beta")
        merged["avg_volume_10d"] = merged.get("avg_volume_10d") or merged.get("avg_vol_10d")
        merged["avg_volume_30d"] = merged.get("avg_volume_30d") or merged.get("avg_vol_30d")
        merged["fcf_ttm"] = merged.get("fcf_ttm") or merged.get("free_cash_flow_ttm")
        merged["d_e_ratio"] = merged.get("d_e_ratio") or merged.get("debt_to_equity")

        canon_currency = _canonicalize_currency_code(merged.get("currency"))
        if canon_currency:
            merged["currency"] = canon_currency

        merged_geo = _suffix_derived_geo_defaults(sym_raw)
        if not merged.get("country") and merged_geo["country"]:
            merged["country"] = merged_geo["country"]
        if not merged.get("currency") and merged_geo["currency"]:
            merged["currency"] = merged_geo["currency"]
        if not merged.get("exchange") and merged_geo["exchange"]:
            merged["exchange"] = merged_geo["exchange"]

        return _clean_patch(merged)

    async def fetch_price_history(self, symbol: str, days: Optional[int] = None, *args: Any, **kwargs: Any) -> List[Dict[str, Any]]:
        sym = normalize_eodhd_symbol((symbol or "").strip().upper())
        if not sym:
            return []
        if _KSA_RE.match(sym) and _ksa_blocked_by_default() and not _allow_ksa_override():
            return []
        hist_days = max(30, int(days or _env_int("EODHD_HISTORY_DAYS", 420, lo=60, hi=5000)))
        from_date = (datetime.now(timezone.utc) - timedelta(days=hist_days)).strftime("%Y-%m-%d")
        data, err = await self._request_json(f"eod/{sym}", params={"from": from_date})
        if err or not isinstance(data, list):
            return []
        return [r for r in data if isinstance(r, dict)]

    async def fetch_history(self, symbol: str, days: Optional[int] = None, *args: Any, **kwargs: Any) -> List[Dict[str, Any]]:
        return await self.fetch_price_history(symbol, days=days, *args, **kwargs)

    async def fetch_ohlc_history(self, symbol: str, days: Optional[int] = None, *args: Any, **kwargs: Any) -> List[Dict[str, Any]]:
        return await self.fetch_price_history(symbol, days=days, *args, **kwargs)

    async def fetch_quote_patch(self, symbol: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        """
        v4.9.0 AI: fallback path now emits `provider_unhealthy:eodhd`
        when the upstream err indicates an auth-class failure, mirroring
        `_build_error_patch_with_geo`. Historically dead code (fetch_quote
        always returns a non-empty patch via _build_error_patch_with_geo),
        but preserved for defensive consistency in case any future caller
        invokes this alias directly.
        """
        patch, err = await self.fetch_quote(symbol)
        if patch:
            return patch

        # v4.9.0 AI: per-failure marker in fallback path.
        warnings_out: List[str] = [f"fetch_failed:{err or 'fetch_quote_failed'}"]
        if _err_indicates_provider_unhealthy(err):
            warnings_out.append("provider_unhealthy:eodhd")

        return _clean_patch(
            {
                "symbol": (symbol or "").strip().upper(),
                "provider": PROVIDER_NAME,
                "data_source": PROVIDER_NAME,
                "error": err or "fetch_quote_failed",
                "data_quality": "MISSING",
                "warnings": warnings_out,
                "last_updated_utc": _utc_iso(),
                "last_updated_riyadh": _riyadh_iso(),
            }
        )

    async def fetch_enriched_quote(self, symbol: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
        return await self.fetch_enriched_quote_patch(symbol)

    async def aclose(self) -> None:
        try:
            await self._client.aclose()
        except Exception:
            pass


# =============================================================================
# Singleton + Engine-facing functions
# (PRESERVED byte-identical in v4.9.0; diagnose_health + get_provider_stats
#  unchanged from v4.8.0)
# =============================================================================
_INSTANCE: Optional[EODHDClient] = None
_INSTANCE_LOOP: Optional["asyncio.AbstractEventLoop"] = None
_INSTANCE_TLOCK = threading.Lock()
_LOOPGUARD_REBUILDS = 0
_GRAVEYARD: List[EODHDClient] = []
_GRAVEYARD_MAX = 4


def _retire_client(old: "EODHDClient", old_loop: Optional["asyncio.AbstractEventLoop"]) -> None:
    """
    v4.18.0 LOOPGUARD (P-110): best-effort shutdown of a superseded client.
    An httpx.AsyncClient can only be closed on the loop it lives on. If that
    loop is still alive (another thread), aclose() is scheduled there;
    otherwise a bounded reference is kept so the pool is not collected
    mid-flight. Rebuilds happen once per new event loop entering the module,
    so the graveyard stays tiny.
    """
    try:
        if old_loop is not None and not old_loop.is_closed():
            asyncio.run_coroutine_threadsafe(old.aclose(), old_loop)
            return
    except Exception:
        pass
    try:
        _GRAVEYARD.append(old)
        del _GRAVEYARD[:-_GRAVEYARD_MAX]
    except Exception:
        pass


async def get_client() -> EODHDClient:
    """
    v4.18.0 LOOPGUARD (P-110): loop-aware singleton accessor.

    WHY: the previous module singleton (v4.8.0..v4.17.0) held asyncio
    primitives created on the FIRST event loop that touched the module. Sync
    entry points call asyncio.run(), which creates a NEW loop per call - the
    second loop then awaited primitives bound to the first, raising
    "RuntimeError: ... is bound to a different event loop" in production.

    FIX: the singleton is keyed to the running loop. Same loop -> same client
    (connection pool, caches, budget preserved). New loop -> fresh client;
    the old one is retired on ITS loop. The old module asyncio.Lock guard was
    itself loop-bound and is replaced by a threading.Lock; EODHDClient()
    construction is fully synchronous, so the lock is never held across an
    await. Provider health/circuit state is intentionally NOT rebuilt here -
    it is process-cumulative (see _ProviderHealth thread-lock swap).
    """
    global _INSTANCE, _INSTANCE_LOOP, _LOOPGUARD_REBUILDS
    loop = asyncio.get_running_loop()
    inst = _INSTANCE
    if inst is not None and _INSTANCE_LOOP is loop:
        return inst
    with _INSTANCE_TLOCK:
        inst = _INSTANCE
        if inst is not None and _INSTANCE_LOOP is loop:
            return inst
        old, old_loop = inst, _INSTANCE_LOOP
        _INSTANCE = EODHDClient()
        _INSTANCE_LOOP = loop
        if old is not None:
            _LOOPGUARD_REBUILDS += 1
            logger.warning(
                "[EODHD-LOOPGUARD v4.18.0] client rebuilt for a new event loop | "
                "rebuild_no=%d | old_loop_closed=%s | graveyard=%d",
                _LOOPGUARD_REBUILDS,
                (old_loop.is_closed() if old_loop is not None else None),
                len(_GRAVEYARD),
            )
            _retire_client(old, old_loop)
    return _INSTANCE


async def fetch_enriched_quote_patch(symbol: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
    client = await get_client()
    return await client.fetch_enriched_quote_patch(symbol)


async def fetch_enriched_quote(symbol: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
    client = await get_client()
    return await client.fetch_enriched_quote_patch(symbol)


async def enriched_quote(symbol: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
    return await fetch_enriched_quote_patch(symbol, *args, **kwargs)


async def quote(symbol: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
    client = await get_client()
    patch, err = await client.fetch_quote(symbol)
    if err:
        raise RuntimeError(err)
    return patch


async def get_quote(symbol: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
    return await quote(symbol, *args, **kwargs)


async def fetch_quote(symbol: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
    return await quote(symbol, *args, **kwargs)


async def get_quote_async(symbol: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
    """v4.13.0 AS-3: engine v5.108.1 binds THIS name first
    (_pick_provider_callable preference order). Flag ON -> return the
    patch dict with error shells and provider_unhealthy /
    provider_identity_mismatch markers intact (never raises). Flag OFF
    -> delegate to the legacy raise-on-err quote() so the engine path
    is byte-identical to v4.12.1."""
    if _engine_patch_bind_enabled():
        client = await get_client()
        patch, _err = await client.fetch_quote(symbol)
        return patch if isinstance(patch, dict) else {}
    return await quote(symbol, *args, **kwargs)


async def fetch_quote_async(symbol: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
    """v4.13.0 AS-3: second engine-preferred name; same contract as
    get_quote_async."""
    return await get_quote_async(symbol, *args, **kwargs)


async def fetch_quote_patch(symbol: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
    client = await get_client()
    return await client.fetch_quote_patch(symbol, *args, **kwargs)


async def get_quote_patch(symbol: str, *args: Any, **kwargs: Any) -> Dict[str, Any]:
    """
    v4.9.1 AL: Module-level alias for `fetch_quote_patch`.

    Engine v5.61.0's `_fetch_patch` discovers provider callables via
    `_pick_provider_callable` with this preference order:

        ("get_quote_patch", "fetch_quote", "get_quote", "fetch_patch")

    Prior to v4.9.1, eodhd_provider did not define `get_quote_patch`,
    so the engine fell through to `fetch_quote` (which raises
    RuntimeError on err and discards the v4.9.0 `provider_unhealthy:
    eodhd` marker built by `_build_error_patch_with_geo`). This alias
    aligns eodhd_provider with the engine's preferred name so the
    engine receives the error patch with the marker intact.

    No behavioral change to `fetch_quote` / `quote` / `get_quote` —
    their historical raise-on-err contract is preserved for any
    external caller that depends on it.
    """
    return await fetch_quote_patch(symbol, *args, **kwargs)


async def fetch_history(symbol: str, days: Optional[int] = None, *args: Any, **kwargs: Any) -> List[Dict[str, Any]]:
    client = await get_client()
    return await client.fetch_history(symbol, days=days, *args, **kwargs)


async def fetch_price_history(symbol: str, days: Optional[int] = None, *args: Any, **kwargs: Any) -> List[Dict[str, Any]]:
    client = await get_client()
    return await client.fetch_price_history(symbol, days=days, *args, **kwargs)


async def fetch_ohlc_history(symbol: str, days: Optional[int] = None, *args: Any, **kwargs: Any) -> List[Dict[str, Any]]:
    client = await get_client()
    return await client.fetch_ohlc_history(symbol, days=days, *args, **kwargs)


async def fetch_quotes(symbols: List[str], *args: Any, **kwargs: Any) -> List[Dict[str, Any]]:
    client = await get_client()
    out: List[Dict[str, Any]] = []
    sem = asyncio.Semaphore(max(1, _env_int("EODHD_BATCH_CONCURRENCY", 8, lo=1, hi=32)))

    async def _one(s: str) -> Optional[Dict[str, Any]]:
        async with sem:
            try:
                return await client.fetch_enriched_quote_patch(s)
            except Exception:
                return None

    results = await asyncio.gather(*[_one(s) for s in (symbols or [])], return_exceptions=True)
    for r in results:
        if isinstance(r, dict) and r:
            out.append(r)
    return out


# =============================================================================
# v4.8.0 — diagnose_health() and get_provider_stats()
# (PRESERVED byte-identical in v4.9.0)
# =============================================================================

async def diagnose_health(probe_symbol: Optional[str] = None) -> Dict[str, Any]:
    """
    v4.8.0 AD: structured operator-visible health report for the EODHD
    provider. Probes a known-stable symbol and returns a JSON-serializable
    dict describing api key presence, circuit state, probe result, and
    cumulative session statistics.
    """
    now_utc = _utc_iso()
    now_riy = _riyadh_iso()

    probe_sym = (probe_symbol or _health_probe_symbol()).strip()
    if not probe_sym:
        probe_sym = "AAPL.US"

    health = await _get_health()
    snapshot = await health.snapshot()
    api_key_present = bool(_token())

    probe_info: Dict[str, Any] = {
        "symbol": probe_sym,
        "attempted": False,
        "fetched": False,
        "latency_ms": None,
        "error_class": None,
        "current_price": None,
        "data_quality": None,
    }

    if not api_key_present:
        probe_info["error_class"] = "MissingApiKey"
    elif snapshot.get("circuit_state") == "open":
        probe_info["error_class"] = "CircuitOpen"
    else:
        probe_info["attempted"] = True
        start_ms = time.monotonic()
        try:
            client = await get_client()
            patch = await client.fetch_enriched_quote_patch(probe_sym)
            elapsed_ms = (time.monotonic() - start_ms) * 1000.0
            probe_info["latency_ms"] = round(elapsed_ms, 2)
            if isinstance(patch, dict):
                probe_info["data_quality"] = safe_str(patch.get("data_quality"))
                price = safe_float(patch.get("current_price"))
                if price is not None:
                    probe_info["fetched"] = True
                    probe_info["current_price"] = price
                else:
                    probe_info["error_class"] = (
                        safe_str(patch.get("last_error_class")) or "FetchError"
                    )
        except Exception as e:
            elapsed_ms = (time.monotonic() - start_ms) * 1000.0
            probe_info["latency_ms"] = round(elapsed_ms, 2)
            probe_info["error_class"] = e.__class__.__name__

    snapshot_after = await health.snapshot()

    ok = bool(probe_info["fetched"]) and snapshot_after.get("circuit_state") == "closed"

    return {
        "ok": ok,
        "provider": PROVIDER_NAME,
        "provider_version": PROVIDER_VERSION,
        "timestamp_utc": now_utc,
        "timestamp_riyadh": now_riy,
        "api_key_present": api_key_present,
        "circuit_state": snapshot_after.get("circuit_state"),
        "circuit_breaker_enabled": snapshot_after.get("circuit_breaker_enabled"),
        "consecutive_auth_errors": snapshot_after.get("consecutive_auth_errors"),
        "consecutive_ip_blocks": snapshot_after.get("consecutive_ip_blocks"),
        "last_failure_class": snapshot_after.get("last_failure_class"),
        "last_success_age_sec": snapshot_after.get("last_success_age_sec"),
        "last_failure_age_sec": snapshot_after.get("last_failure_age_sec"),
        "circuit_opened_age_sec": snapshot_after.get("circuit_opened_age_sec"),
        "probe": probe_info,
        "session_stats": snapshot_after.get("session_stats"),
    }


async def get_provider_stats() -> Dict[str, Any]:
    """
    v4.8.0 AE: cumulative session counters and circuit state. No API
    call. Cheap — operators can poll this on a timer to watch provider
    behavior over time without triggering a probe.
    """
    now_utc = _utc_iso()
    health = await _get_health()
    snapshot = await health.snapshot()
    return {
        "provider": PROVIDER_NAME,
        "provider_version": PROVIDER_VERSION,
        "timestamp_utc": now_utc,
        "api_key_present": bool(_token()),
        "circuit_state": snapshot.get("circuit_state"),
        "circuit_breaker_enabled": snapshot.get("circuit_breaker_enabled"),
        "consecutive_auth_errors": snapshot.get("consecutive_auth_errors"),
        "consecutive_ip_blocks": snapshot.get("consecutive_ip_blocks"),
        "last_failure_class": snapshot.get("last_failure_class"),
        "last_success_age_sec": snapshot.get("last_success_age_sec"),
        "last_failure_age_sec": snapshot.get("last_failure_age_sec"),
        "circuit_opened_age_sec": snapshot.get("circuit_opened_age_sec"),
        "session_stats": snapshot.get("session_stats"),
    }


__all__ = [
    "PROVIDER_NAME",
    "PROVIDER_VERSION",
    "VERSION",
    "EODHDClient",
    "get_client",
    "normalize_eodhd_symbol",
    "fetch_enriched_quote_patch",
    "fetch_enriched_quote",
    "enriched_quote",
    "quote",
    "get_quote",
    "fetch_quote",
    "fetch_quote_patch",
    # v4.9.1 AL: engine pick-order alias (preferred name `get_quote_patch`).
    "get_quote_patch",
    "fetch_history",
    "fetch_price_history",
    "fetch_ohlc_history",
    "fetch_quotes",
    # v4.8.0 (preserved v4.9.0 / v4.9.1)
    "diagnose_health",
    "get_provider_stats",
]
