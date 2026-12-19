"""Independent offline review of producer receipts at 32e49dda.

Place beside test_v6_producer_receipt.py. Run with python -m pytest -q
tests/test_v6_receipt_review_32e49dda.py. Uses PR1's synthetic fixtures.
The controls exercise positive paths. No credentials or outbound requests.
"""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))
import test_v6_producer_receipt as t
from test_v6_producer_receipt import clean_env, receipts_on, de, route, pr, golden

PAGE = "Global_Markets"
CASE = "G1_root"


def headers(body, n=1):
    return t.opt_in(t.context(body, client_nonce=f"review-client-nonce-{n:06d}"))


def signed(result):
    receipt = result["meta"]["producer_receipt"]
    check = pr.verify(receipt, t.KEYS, response=result, seen=set())
    assert check.ok, check.reasons
    return receipt


def without_registered_keys(result):
    out = dict(result)
    meta = out["meta"] = dict(out["meta"])
    meta.pop("producer_receipt", None)
    meta.pop("producer_receipt_status", None)
    return out


@pytest.mark.parametrize("case", [CASE, "G8_compact", "G7_emergency"])
def test_i2_only_the_two_registered_keys_are_removed(receipts_on, case):
    body = t.golden_body(case, PAGE)
    result = t.run_golden(case, PAGE, receipts_on, headers(body))
    if case != "G7_emergency":
        signed(result)
    assert golden.digest(without_registered_keys(result)) == golden.GOLDEN[t.gkey(case, PAGE)]


@pytest.mark.parametrize("loser_reads", [False, True])
def test_s6_winning_unstamped_candidate_does_not_borrow(receipts_on, loser_reads):
    mp = receipts_on
    mp.setattr(de, "_PR_STAMP_ON", True)
    pr._reset_side_table()
    sym = "ZQS6.US"
    body = {"page": PAGE, "symbols": [sym], "limit": 1}
    a, b = (t.make_engine(t.Counting()) for _ in range(2))
    for engine, profile, price, provider, stamp in (
        (a, "profile-a", 101.0, "eodhd", False),
        (b, "profile-b", 87.5, "yahoo", True),
    ):
        engine._provider_profile_key = lambda p=profile: p
        key = de._make_cache_key(sym, PAGE, profile)
        t._write(engine._cache, key, t._s6_row(sym, price, provider), stamp)
    t.wire_engine_route(mp, a)
    root = route._proxy_callable

    async def proxy(**kw):
        if kw["module_names"][0] == "routes.advanced_analysis":
            return await root(**kw)
        if loser_reads:
            rows = await b.get_enriched_quotes([sym], PAGE)
            assert rows[0]["current_price"] == 87.5
        return None, {"proxy_call_outcome": "empty"}

    mp.setattr(route, "_proxy_callable", proxy)
    result = t.engine_call(body, headers(body))
    receipt = signed(result)
    assert result["row_objects"][0]["current_price"] == 101.0
    assert receipt["coverage"]["scorer_verifiable"] is False, receipt["rows"][0]
    assert receipt["rows"][0]["classification"] in ("unresolved", "cached_unstamped")


@pytest.mark.parametrize("loser_scores", [False, True])
def test_s1_discarded_fresh_score_cannot_explain_snapshot(receipts_on, loser_scores):
    mp = receipts_on
    sym = t.engine_symbols(PAGE, 1)[0]
    raw = dict(t.SOURCE, symbol=sym, current_price=160.)
    scored = dict(raw)
    de._compute_scores_canonical_first(scored)
    mp.setattr(t, "OLD_SCORES", pr.scored_fields(scored))
    engine, page, symbols = t._merge_path_engine("failed", "same_page")
    t.wire_engine_route(mp, engine)
    body = {"page": page, "symbols": symbols, "limit": len(symbols)}

    async def proxy(**kw):
        if kw["module_names"][0] == "routes.advanced_analysis":
            payload = await engine.get_sheet_rows(page, limit=3, body={})
            return payload, {"proxy_call_outcome": "ok"}
        if loser_scores:
            for s in symbols:
                de._compute_scores_canonical_first(dict(raw, symbol=s))
        return None, {"proxy_call_outcome": "empty"}

    mp.setattr(route, "_proxy_callable", proxy)
    result = t.engine_call(body, headers(body))
    receipt = signed(result)
    assert len(result["row_objects"]) == 3
    assert all(r["current_price"] == 77. for r in result["row_objects"])
    assert receipt["coverage"]["scorer_verifiable"] is False, receipt["coverage"]
    assert all(r["classification"] == "unresolved" for r in receipt["rows"])


@pytest.mark.parametrize("reuse", ["warm", "join"])
def test_s7_unresolved_publish_cannot_improve_on_reuse(receipts_on, reuse):
    mp = receipts_on
    mp.setattr(de, "_PR_STAMP_ON", True)
    pr._reset_side_table()
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    mp.setenv("TFB_SETTLE_UNRESOLVED", "enforce")
    mp.setenv("TFB_SCORING_SETTLE_MAX_PASSES", "2")
    body = {"page": PAGE, "symbols": ["ZQGL00.US"], "limit": 1}
    t.wire_engine_route(mp, t.make_engine(t.Counting(), delay=.01))

    async def pair():
        if reuse == "join":
            return await asyncio.gather(t.route_call(body, headers(body, 1)),
                                        t.route_call(body, headers(body, 2)))
        return [await t.route_call(body, headers(body, i)) for i in (1, 2)]

    first, second = asyncio.run(pair())
    a, b = signed(first), signed(second)
    assert any(e.get("choice") == "unresolved_publish" for e in a["events"])
    assert a["coverage"]["scorer_verifiable"] is False
    kind = "join" if reuse == "join" else "cache_hit"
    assert any(e.get("kind") == kind for e in b["events"])
    assert first["row_objects"][0]["overall_score"] == second["row_objects"][0]["overall_score"]
    assert b["coverage"]["scorer_verifiable"] is False, b["coverage"]


@pytest.mark.parametrize("substitute", [False, True])
def test_e2_substitute_callable_cannot_prove_baseline_execution(receipts_on, substitute):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    body = {"page": PAGE, "symbols": ["ZQGL00.US"], "limit": 1}
    t.wire_engine_route(mp, t.make_engine(t.Counting()))
    if substitute:
        t._transition_scorer(mp, "transition")
    response = t.engine_call(body, headers(body))
    if substitute:
        assert response["row_objects"][0]["overall_score"] == 81.
    rc = signed(response)
    expected = not substitute
    assert rc["coverage"]["scorer_verifiable"] is expected, rc["coverage"]


def test_e3_insufficient_inputs_are_a_canonical_fallback(clean_env):
    clean_env.setenv("TFB_SCORING_NULLABLE_OVERALL", "off")
    row, collector = t._run_scoring(clean_env, {"symbol":"X.US", "roe":.13}, collect=True, stamp=False)
    assert row["overall_score_raw"] == 50.
    event = next(e for e in collector.events if e.get("path") == "canonical")
    weights = event["weights"]
    assert not weights.get("contributing"), weights
    assert weights.get("reproduced_raw") in (None, 50.)


@pytest.mark.parametrize("extra", [
    {"refresh": {"token": "synthetic-review-marker"}},
    {"risk_profile": {"notes": [{"x_api_key": "synthetic-review-marker"}]}},
])
def test_a11_nested_credential_cannot_enter_evidence(receipts_on, extra):
    body = dict(t.golden_body(CASE, PAGE), **extra)
    request_headers = headers(body)
    hashes = []
    original = pr.request_digest

    def record_hash(raw):
        hashes.append(1)
        return original(raw)

    receipts_on.setattr(pr, "request_digest", record_hash)
    result = t.run_golden(CASE, PAGE, receipts_on, request_headers, extra_body=extra)
    marker_present = "synthetic-review-marker" in json.dumps(result)
    assert not marker_present, "The synthetic credential marker was echoed"
    assert "producer_receipt" not in result["meta"] and not hashes


@pytest.mark.parametrize("query", [b"token=synthetic", b"%74oken=synthetic"])
def test_a11_query_credential_refused_before_hashing(receipts_on, query):
    body = t.golden_body(CASE, PAGE)
    request_headers = headers(body)
    request_headers["X-APP-TOKEN"] = "synthetic-fixture"
    calls = []
    original = pr.request_digest

    def record_hash(raw):
        calls.append(1)
        return original(raw)

    receipts_on.setattr(pr, "request_digest", record_hash)
    result = t.run_golden(CASE, PAGE, receipts_on, request_headers, query=query)
    assert result["meta"]["producer_receipt_status"] == "not_qualifying:credential_in_query"
    assert "producer_receipt" not in result["meta"] and not calls


def test_a11_auth_denial_precedes_receipt_processing(receipts_on):
    mp = receipts_on
    body = t.golden_body(CASE, PAGE)
    request_headers = headers(body)
    calls = []
    original = pr.request_digest

    def record_hash(raw):
        calls.append("digest")
        return original(raw)

    def deny(**kw):
        calls.append("auth")
        return False

    mp.setattr(pr, "request_digest", record_hash)
    mp.setattr(route, "_auth_passed", deny)
    with pytest.raises(route.HTTPException) as info:
        t.engine_call(body, request_headers)
    assert info.value.status_code == 401
    assert calls == ["auth"]


def test_a11_distinguish_original_query_from_effective_request(receipts_on):
    body = t.golden_body(CASE, PAGE)
    queries = [b"horizon_days=30", b"horizon_days=%33%30"]
    requests = [signed(t.run_golden(CASE, PAGE, receipts_on, headers(body, i),
                                    query=q))["request"] for i, q in enumerate(queries)]
    a, b = requests
    assert a["effective_sha256"] == b["effective_sha256"]
    assert a["query_sha256"] != b["query_sha256"]


def test_a7_disconnected_after_body_before_receipt(receipts_on):
    from fastapi import FastAPI
    mp = receipts_on
    body = {"page": PAGE, "symbols": t.engine_symbols(PAGE, 2), "limit": 2}
    t.wire_engine_route(mp, t.make_engine(t.Counting()))
    sessions, built = t._capture_sessions(mp)
    app = FastAPI()
    app.include_router(route.router)
    observed = []
    actual = route._proxy_callable

    async def proxy(**kw):
        result = await actual(**kw)
        observed.append(await kw["request"].is_disconnected())
        return result

    mp.setattr(route, "_proxy_callable", proxy)
    request_headers = [(k.lower().encode(), v.encode()) for k, v in headers(body).items()]
    request_headers.append((b"content-type", b"application/json"))
    path = "/v1/analysis/sheet-rows"
    scope = {"type":"http", "method":"POST", "path":path, "raw_path":path.encode(),
             "query_string":b"", "headers":request_headers, "http_version":"1.1", "scheme":"http",
             "server":("test", 80), "client":("test", 1), "root_path":""}
    messages = [{"type":"http.request", "body":json.dumps(body).encode(), "more_body":False}]

    async def receive():
        return messages.pop() if messages else {"type":"http.disconnect"}

    async def send(message):
        pass

    asyncio.run(app(scope, receive, send))
    assert any(observed) and len(sessions) == 1
    assert built == [] and not sessions[0].ready
    c = sessions[0].collector
    assert c.closed and not c.inputs and not c.outputs and not c.events


def test_a7_late_child_cannot_repopulate_abandoned_session(receipts_on):
    body = t.golden_body(CASE, PAGE)
    session = pr.open_session(ask="v1", context_header=pr.encode_context(t.context(body)),
                              raw_body=body, page=PAGE, compact=False, mode="",
                              include_matrix_q=True, method="POST")
    assert session.ready

    async def race():
        gate = asyncio.Event()

        async def child():
            await gate.wait()
            de._compute_scores_canonical_first(t._scored_row())

        token = pr.activate(session)
        try:
            task = asyncio.create_task(child())
            await asyncio.sleep(0)
            pr.abandon(session)
        finally:
            pr.deactivate(token)
        gate.set()
        await task

    asyncio.run(race())
    c = session.collector
    assert c.closed and not c.events
    assert (len(c.inputs), len(c.outputs), c.evidence_bytes) == (0, 0, 0)


def test_i9_warm_benchmark_fixture_keeps_its_provenance(receipts_on):
    # Only the independent monotonic stamp clock moves, as in a slow M1 run.
    now = [1000.]
    receipts_on.setattr(pr, "_mono", lambda: now[0])
    engine, body = t._warm_engine(receipts_on)
    digest = t._cache_digest(engine)
    before = signed(t.engine_call(body, headers(body, 1)))
    assert before["coverage"]["cached_stamped"] == 25
    now[0] += 61.
    after = signed(t.engine_call(body, headers(body, 2)))
    assert t._cache_digest(engine) == digest
    assert after["coverage"]["cached_stamped"] == 25, after["coverage"]


def test_e2_import_resolved_configuration_affects_manifest(clean_env):
    # An import-time setting can remain effective after a launcher restores the environment.
    import os
    import subprocess
    program = """
import json, os
from core import scoring
from core import producer_receipt as pr
os.environ.pop("SCORING_DAY_THRESHOLD", None)
row = dict(symbol="ZQGL00.US", horizon_days=7, current_price=130., roe=.4, rsi_14=55, pe_ttm=15.)
score = scoring.compute_scores(row)
print(json.dumps([pr.configuration_manifest()["sha256"], score["overall_score_raw"]]))
"""
    readings = []
    for threshold in ("5", "10"):
        env = dict(os.environ, SCORING_DAY_THRESHOLD=threshold)
        result = subprocess.run([sys.executable, "-c", program], env=env, cwd=Path(pr.__file__).parents[1],
                                check=True, capture_output=True, text=True, timeout=30)
        readings.append(json.loads(result.stdout.splitlines()[-1]))
    a, b = readings
    assert a[1] != b[1], readings
    assert a[0] != b[0], readings


def new_session(body):
    session = pr.open_session(ask="v1", context_header=pr.encode_context(t.context(body)),
                              raw_body=body, page=PAGE, compact=False, mode="",
                              include_matrix_q=True, method="POST")
    assert session.ready
    return session


def populate(session, notes):
    for (row, _), note in zip(t._scored_pairs(5), notes):
        row = dict(row, provider_note=note)
        captured = session.collector.capture(row)
        patch = t.scoring.compute_scores(row)
        seq = session.collector.scoring(row, "canonical", patch, captured)
        session.collector.written(seq, dict(row, **patch))
    assert len(session.collector.events) == 125


def test_m3_limit_applies_to_whole_encoded_response_delta(receipts_on):
    # Select a size just below the declared limit to check the complete wrapper too.
    import base64
    import random
    rng = random.Random(100)
    legacy = golden.run_case(CASE, PAGE, receipts_on)
    body = dict(t.golden_body(CASE, PAGE), request_id="")
    session = new_session(body)
    notes = (base64.b64encode(rng.randbytes(2300)).decode()[:1990] for _ in range(125))
    populate(session, notes)
    first = pr.finish(legacy, session)
    if "producer_receipt" not in first["meta"]:
        assert first["meta"]["producer_receipt_status"] == pr.STATUS_OVERSIZE
        return
    budget = 512 * 1024
    n = budget - 38 - len(pr.canonical_bytes(first["meta"]["producer_receipt"]))
    if n < 0:
        assert len(t._served_bytes(first)) - len(t._served_bytes(legacy)) <= budget
        return
    near = new_session(dict(body, request_id="x" * n))
    near.collector = session.collector
    out = pr.finish(legacy, near)
    delta = len(t._served_bytes(out)) - len(t._served_bytes(legacy))
    assert delta <= budget, (delta, budget)
    if "producer_receipt" not in out["meta"]:
        assert out["meta"]["producer_receipt_status"] == pr.STATUS_OVERSIZE


def test_m1_peak_even_when_the_input_compresses_well(receipts_on):
    # This measures only finish. Exceeding the full budget in this one phase suffices.
    import tracemalloc
    if tracemalloc.is_tracing():
        pytest.skip("isolated tracemalloc run required")
    legacy = golden.run_case(CASE, PAGE, receipts_on)
    session = new_session(t.golden_body(CASE, PAGE))
    populate(session, ["x" * 36000] * 125)
    traced_input = session.collector.evidence_bytes
    tracemalloc.start()
    try:
        before = tracemalloc.get_traced_memory()[0]
        tracemalloc.reset_peak()
        out = pr.finish(legacy, session)
        peak = tracemalloc.get_traced_memory()[1] - before
    finally:
        tracemalloc.stop()
    assert out["count"] == legacy["count"]
    assert peak <= 8 * 1024 * 1024, (traced_input, peak)


def test_t2_nearest_rank_p95_of_25_samples(receipts_on):
    # Deterministic control for the microbenchmark and its choice of percentile.
    from types import SimpleNamespace
    samples = [0.010] * 23 + [0.080] * 2
    ticks = iter(x for i, duration in enumerate(samples) for x in (float(i), i + duration))
    receipts_on.setattr(t, "time", SimpleNamespace(perf_counter=lambda: next(ticks)))
    with pytest.raises(AssertionError):
        t.test_i9_t2_build_canonicalize_and_sign_p95_under_60_ms(receipts_on)