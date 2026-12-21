"""Regressions for ChatGPT's review of fd2d0d94 (HOLD, seven P1 findings), under the frozen ZQ-26 acceptance scope.

Written by Claude. ChatGPT's own regression file for this review could not be transferred unchanged through the browser link (one
part of it was withheld by a filter), so it is not in the repository; these tests cover the same seven findings
independently, and ChatGPT runs its own file against this head.

P1-1  a row name the scorer reads through an imported helper (core.financial_units.margin_value reads
      MARGIN_UNIT_KEY) is guarded.
P1-2  the settlement's confidence markers, the raw model basis behind a capped displayed intrinsic value, and the
      scored fields are guarded (the transient in-settlement flag is recorded by the stamp instead).
P1-3  at the entry of the engine's own transformation, evidence whose guard no longer matches the object is
      retired, so a transformation that reproduces the recorded names cannot restore it.
P1-4  a settled candidate's own transformations after its scoring keep its valid proof.
P1-5  nested mappings in a guarded field hold no more sorted names than one capture could (M1).
P1-6  the warning parts are found incrementally and bounded (M1), with the same output as before.
P1-7  inside a scorer capture only the ZQ-26 verify set is encoded; outside it the tagged encodings are unchanged.
All symbols are invented (ZQ...).
"""
import asyncio
import random
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, de, pr, prepare, receipts_on, root_only, signed, t,
)
from test_v6_receipt_review_abbcf323 import peak_for
from core.financial_units import MARGIN_UNIT_KEY

assert receipts_on and clean_env  # the fixtures, imported for the tests below


def _served(mp, engine, body, warm, build):
    """Publish the row `build()` returns, served fresh (warm False) or from the engine's cache (warm True)."""
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    async def produce():
        row = build()
        if warm:
            await engine._cache.set(key, row)
        else:
            pr.current().served_fresh(row)
        return row

    if warm:
        asyncio.run(produce())

    async def root():
        row = await engine.get_enriched_quote_dict(sym, PAGE) if warm else await produce()
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(mp, root)
    out = call(body)
    assert out["row_objects"][0]["overall_score"] is not None
    return out["row_objects"][0], signed(out)


def _used_input(rc, fresh):
    event = next(e for e in rc["events"] if e["kind"] in ("cache_hit", "fresh"))
    if not fresh:
        return event["stamp"]["input_sha256"]
    return next(e["input_sha256"] for e in rc["events"] if e["seq"] == event["evidence_seq"])


# P1-1 ------------------------------------------------------------------------------------------------------
def test_margin_unit_basis_is_guarded():
    import core.data_engine_v2  # noqa: F401  (the settlement source fields come from the engine)

    row = dict(t.SOURCE, symbol="ZQMU01.US")
    g0 = pr._source_digest(row)
    for unit in ("fraction", "percent_points"):
        changed = dict(row, **{MARGIN_UNIT_KEY: {"operating_margin": {"unit": unit, "value": row["operating_margin"]}}})
        assert pr._source_digest(changed) not in (None, g0)
    assert MARGIN_UNIT_KEY in pr._source_fields()


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("replaced", [False, True])
def test_margin_basis_buffer_replacement(receipts_on, warm, replaced):
    """Two genuine scorings that differ only in the margin unit basis: a buffer that took the other one's
    content never verifies with its own evidence."""
    engine = prepare(receipts_on)
    receipts_on.setenv("TFB_SCORING_SETTLE", "off")
    body = batch()
    sym = body["symbols"][0]
    inputs = []

    def scored(unit):
        row = dict(t.SOURCE, symbol=sym)
        row[MARGIN_UNIT_KEY] = {"profit_margin": {"unit": unit, "value": row["profit_margin"]}}
        inputs.append(pr.capture_for_stamp(row)[0])
        de._compute_scores_canonical_first(row)
        return row

    def build():
        row = scored("fraction")
        if replaced:
            other = scored("percent_points")
            row.clear()
            row.update(other)
        return row

    _row, rc = _served(receipts_on, engine, body, warm, build)
    if rc["coverage"]["scorer_verifiable"]:
        assert not replaced and _used_input(rc, not warm) == inputs[0]
    else:
        assert replaced


# P1-2 ------------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("name,value", [
    ("_f7_conf_synthetic", True), ("_f7_conf_derived", True), ("_margin_unit_basis", {}),
    ("_intrinsic_display_basis", {"raw_intrinsic": 250.0}), ("overall_score", 12.5),
    ("scoring_recommendation_source", "zq"),
])
def test_settlement_and_display_state_is_guarded(name, value):
    import core.data_engine_v2  # noqa: F401

    row = dict(t.SOURCE, symbol="ZQST01.US")
    assert pr._source_digest(dict(row, **{name: value})) not in (None, pr._source_digest(row))


@pytest.mark.parametrize("when", ["control", "stored", "fresh"])
def test_capped_display_names_its_raw_model(receipts_on, when):
    """Two raw intrinsic values capped to the same displayed value: the evidence must name the scoring whose
    raw model the buffer carries, or the row is unverifiable."""
    engine = prepare(receipts_on)
    receipts_on.setenv("TFB_INTRINSIC_DISPLAY_CAP", "1")
    receipts_on.setenv("TFB_SCORING_SETTLE", "off")
    body = batch()
    sym = body["symbols"][0]
    inputs = []

    def scored(raw):
        row = dict(t.SOURCE, symbol=sym, forecast_source="provider_target", forecast_price_12m=115.,
                   intrinsic_value=raw)
        inputs.append(pr.capture_for_stamp(row)[0])
        de._compute_scores_canonical_first(row)
        de._apply_phase_dd_enhancements(row)
        return de._f7_settle_pass(row, sym, PAGE)

    def build():
        row = scored(180.)
        if when != "control":
            other = scored(250.)
            assert row["intrinsic_value"] == other["intrinsic_value"]
            assert pr.scored_fields(row) == pr.scored_fields(other)
            row.clear()
            row.update(other)
        # the buffer as it is served (the published row does not carry the internal basis)
        assert row["_intrinsic_display_basis"]["raw_intrinsic"] == (180. if when == "control" else 250.)
        return row

    _row, rc = _served(receipts_on, engine, body, when == "stored", build)
    if rc["coverage"]["scorer_verifiable"]:
        assert _used_input(rc, when != "stored") == inputs[-1]
    else:
        assert when != "control"


# P1-3 ------------------------------------------------------------------------------------------------------
def test_transform_entry_retires_mismatched_evidence(receipts_on):
    prepare(receipts_on)

    async def run():
        row = dict(t.SOURCE, symbol="ZQRT01.US")
        de._compute_scores_canonical_first(row)
        task = asyncio.current_task()
        with pr._PENDING_LOCK:
            assert pr._pass1_of(task, row) is not None
        kept = row["market_cap"]
        row["market_cap"] = 0                         # the buffer is replaced without a rescoring
        before = pr.transform_begin(row)
        row["market_cap"] = kept                      # the transformation reproduces the recorded names
        pr.note_enrichment(row, before)
        with pr._PENDING_LOCK:
            assert pr._pass1_of(task, row) is None    # retired at the entry: never restored

        fresh = dict(t.SOURCE, symbol="ZQRT02.US")
        de._compute_scores_canonical_first(fresh)
        before = pr.transform_begin(fresh)            # matching guard: nothing retired, the guard advances
        fresh["market_cap"] = 2e10
        pr.note_enrichment(fresh, before)
        with pr._PENDING_LOCK:
            assert pr._pass1_of(task, fresh) is not None

    asyncio.run(run())


def test_collector_lineage_retired_at_span_entry():
    row = {"symbol": "ZQRT03.US", "overall_score": 61.0, "current_price": 100.0}
    c = pr.Collector(pr._now_ns())
    try:
        with c._lock:
            pr._bounded_put(c._lineage, row, (7, pr._source_digest(row)))
        row["current_price"] = 101.0
        c.retire_mismatch(row, pr._source_digest(row))
        row["current_price"] = 100.0
        with c._lock:
            assert c._lineage_seq(row) is None
    finally:
        c.clear()


# P1-4 ------------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("kind", ["cap", "confidence", "ai_confidence"])
def test_settled_candidate_keeps_its_proof(receipts_on, kind):
    engine = prepare(receipts_on)
    receipts_on.setenv("TFB_SCORING_SETTLE", "enforce")
    receipts_on.setenv("TFB_SCORING_SETTLE_PAGES", "*")
    if kind == "cap":
        receipts_on.setenv("TFB_INTRINSIC_DISPLAY_CAP", "1")
    else:
        async def enriched(row, *args):
            return dict(row, forecast_confidence="bad", **{kind: .78})

        engine._apply_yahoo_enrichment_pass = enriched
    body = batch()
    seen = []
    for i in (1, 2):
        out = call(body, i)
        rc = signed(out)
        assert out["row_objects"][0]["overall_score"] is not None
        if i == 1:
            assert any(e.get("choice") == "settled" for e in rc["events"])
        seen.append((rc["rows"][0]["classification"], rc["coverage"]["scorer_verifiable"]))
    assert seen == [("scored_here", True), ("cached_stamped", True)]


# P1-5 ------------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("levels", [1, 3, 6])
def test_nested_guard_holds_one_capture_budget(levels):
    import core.data_engine_v2  # noqa: F401

    names = ["n%06d" % i for i in range(150_000)]
    value = dict.fromkeys(names, 0)
    for _ in range(levels - 1):
        outer = dict.fromkeys(names, 0)
        outer["~inner"] = value
        value = outer
    row = {"symbol": "ZQNG01.US", "overall_score": 61.0, "current_price": 100.0, "candle_structure": value}
    result = []
    peak = peak_for(lambda: result.append(pr._source_digest(row)))
    assert peak <= 6 * 1024 * 1024, peak
    # within the budget the row is guarded; past it (the capture refuses it too) it has no guard
    assert (result[0] is not None) == (levels * 150_001 <= pr.MAX_STREAMED_KEYS)


# P1-6 ------------------------------------------------------------------------------------------------------
def _reference_parts(value):
    if not isinstance(value, str) or not value.strip():
        return []
    return [p.strip()[:200] for p in value.split(";") if p.strip()][:pr.MAX_WARNING_PARTS]


def test_warning_parts_match_the_split():
    rng = random.Random(28)
    alphabet = ["a", "Z", " ", "\t", "\n", ";", ";;", "\u00a0", "\u3000", "\x1c", "\x85", "w" * 120, " " * 90]
    for _ in range(5000):
        text = "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 30)))
        assert pr._warning_parts(text) == _reference_parts(text), repr(text)
    for text in ("", " ; ", "x" * 900, " " * 150 + "y" * 60 + " " * 300, "y" * 199 + " " * 5 + "z;q"):
        assert pr._warning_parts(text) == _reference_parts(text)


@pytest.mark.parametrize("text", ["w;" * 200_000, " " * 3_000_000 + "w", "w" * 3_000_000])
def test_warning_parts_are_bounded(text):
    out = []
    peak = peak_for(lambda: out.append(pr._e3({"symbol": "ZQWP01.US", "warnings": text})))
    assert peak <= 2 * 1024 * 1024, peak
    assert out[0]["warning_parts"] == _reference_parts(text)


# P1-7 ------------------------------------------------------------------------------------------------------
_REFUSED = {"date": date(2026, 1, 2), "datetime": datetime(2026, 1, 2, 3), "decimal": Decimal("2.5"),
            "bytes": b"zq", "bytearray": bytearray(b"zq"), "set": {1, 2}, "frozenset": frozenset({3})}


@pytest.mark.parametrize("kind", sorted(_REFUSED))
def test_capture_refuses_outside_the_verify_set(kind):
    value = _REFUSED[kind]
    plain = []
    tagged = pr.encode_value({"provider_note": {"input": value}}, plain)
    assert not plain and "$unrepresentable" not in str(tagged)        # outside a capture: tagged as before
    issues = pr._Issues()
    pr._capture_parts({"symbol": "ZQCT01.US", "provider_note": {"input": value}}, issues, 1 << 20)
    assert issues and ":capture:" in issues[0]


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("kind", ["int", "float", "list", "tuple", "decimal", "date", "bytes", "frozenset"])
def test_capture_types_end_to_end(receipts_on, warm, kind):
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    value = {"int": 3, "float": 3.5, "list": [1, 2.5], "tuple": (1, 2.5)}.get(kind, _REFUSED.get(kind))

    def build():
        row = dict(t.SOURCE, symbol=sym, provider_note={"input": value})
        de._compute_scores_canonical_first(row)
        return row

    _row, rc = _served(receipts_on, engine, body, warm, build)
    assert rc["coverage"]["scorer_verifiable"] == (kind in ("int", "float", "list", "tuple"))
