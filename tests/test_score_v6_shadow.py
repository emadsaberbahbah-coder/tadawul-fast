"""score_v6_shadow 1.0.0 - the calculation of the score v6 shadow protocol 1.0.1.

Every symbol here is invented (ZZ...). No real share, book or ranking appears.

C1  the protocol: only the frozen bytes are accepted; every rule is read from it and no other file is opened
C2  percentiles: (average ascending rank - 0.5) / count, ties share, equal to the January function
C3  the universe: every rule by its label; a failed request is named first and is not a missing input
C4  one class an issuer: the higher 63-session median dollar volume, then the identifier
C5  the seven inputs: the formulas; a loss stays a loss; a bank is read by ROA and ROE
C6  the revision rules: stale, zero, analysts, a recent split
C7  a name without positive book equity is not scored
C8  the score: four families at 25%, worked by hand on forty names
C9  peers: the industry with twenty, else the sector, else nothing; formed from the names that carry the input
C10 banks rank among banks only, and never sit in a sector group
C11 the order and the book: score, then market value, then the identifier; six a sector, three an industry
C12 locked holdings keep their slots and count toward the caps; slots nobody can take stay in bills
C13 the pool holds both scores; the v5 book differs only in its order; 1,000 issuers or not covered
C14 costs and whole-share sizes, with the cost kept back; the stress level is worked again
C15 check 1: removing an input never leaves a name scored - and a scorer that fills the gap is caught
C16 check 2: analyst targets change nothing - and a scorer that reads one is caught
C17 check 3: one capture, both scores, and a result tied to its records, its days and its protocol
C18 the seal: one digest, the same whatever the order of the records
C19 the source reads no target, no forecast, no label and no v5 score where v6 is decided
C20 the CI list
"""
import copy
import inspect
import random
import re
import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import score_v6_shadow as v6  # noqa: E402

PROTO = v6.load_protocol()
DAY = "2026-12-31"
SECTORS = {
    "Technology": ["Software - Application", "Semiconductors", "Information Technology Services"],
    "Healthcare": ["Biotechnology", "Medical Devices", "Drug Manufacturers - General"],
    "Industrials": ["Specialty Industrial Machinery", "Aerospace & Defense", "Railroads"],
    "Financial Services": ["Banks - Regional", "Banks - Diversified", "Insurance - Property & Casualty"],
    "Energy": ["Oil & Gas E&P", "Oil & Gas Midstream"],
    "Consumer Cyclical": ["Specialty Retail", "Restaurants", "Auto Parts"],
}


def rec(k, sector="Technology", industry="Semiconductors", **over):
    close = 100.0
    r = {
        "id": "ZZ%04d.US" % k, "issuer_number": "C%05d" % k, "capture_id": "cap-1", "request_failed": False,
        "sec_type": "Common Stock", "country": "United States", "currency": "USD", "exchange": "NYSE",
        "primary_ticker": "ZZ%04d.US" % k, "delisted": False, "sector": sector, "industry": industry,
        "close": close, "market_cap": 5.0e9, "dollar_volume_63": 2.0e7,
        "px_d": 100.0, "px_d21": 98.0, "px_d252": 80.0, "px_high_252": 110.0,
        "roa": 0.08, "operating_margin": 0.18, "roe": 0.15, "book_value_ps": 40.0, "eps_ttm": 5.0, "revenue_ttm": 2.0e9,
        "eps_now": 6.0, "eps_90": 5.5, "eps_analysts": 8, "fiscal_end": "2027-12-31", "last_split_date": None,
        "v5_overall": 60.0, "target": 120.0,
    }
    r.update(over)
    return r


def universe(n, seed=7):
    rng = random.Random(seed)
    pairs = [(s, i) for s, inds in SECTORS.items() for i in inds]
    out = []
    for k in range(n):
        s, ind = pairs[k % len(pairs)]
        close = rng.uniform(8.0, 300.0)
        out.append(rec(
            k, s, ind, close=close, market_cap=rng.uniform(2.1e9, 9.0e10), dollar_volume_63=rng.uniform(5e6, 5e8),
            px_d=close, px_d21=close * rng.uniform(0.85, 1.10), px_d252=close * rng.uniform(0.5, 1.3),
            px_high_252=close * rng.uniform(1.0, 1.6), roa=rng.uniform(-0.10, 0.20),
            operating_margin=rng.uniform(-0.20, 0.40), roe=rng.uniform(-0.20, 0.40),
            book_value_ps=close * rng.uniform(0.1, 1.2), eps_ttm=close * rng.uniform(-0.05, 0.10),
            eps_now=rng.uniform(0.5, 9.0), eps_90=rng.uniform(0.5, 9.0), eps_analysts=rng.randint(3, 25),
            v5_overall=rng.uniform(40.0, 85.0), target=close * rng.uniform(0.9, 1.5)))
    return out


def test_c1_only_the_frozen_protocol(tmp_path):
    assert PROTO["version"] == "1.0.1" and PROTO["_sha256"] == v6.PROTOCOL_SHA256
    assert v6.PROTOCOL_SHA256 == "fa2c5d3eab7f0c82f2f69c6e78a6b75422e5860581dd6c384c43d7e46f906dbf"
    assert "_revision_rules" not in PROTO and "january" not in inspect.getsource(v6).lower()   # no other protocol is opened
    assert list(inspect.signature(v6.load_protocol).parameters) == ["path"]
    changed = tmp_path / "p.json"
    changed.write_bytes(v6.PROTOCOL_PATH.read_bytes().replace(b'"slots": 30', b'"slots": 31'))
    with pytest.raises(ValueError, match="not the frozen one"):
        v6.load_protocol(changed)
    same = tmp_path / "q.json"
    shutil.copyfile(v6.PROTOCOL_PATH, same)
    assert v6.load_protocol(same)["_sha256"] == v6.PROTOCOL_SHA256


def test_c2_percentiles():
    assert v6.percentiles({"a": 1.0, "b": 2.0, "c": 3.0, "d": 4.0}) == {"a": 0.125, "b": 0.375, "c": 0.625, "d": 0.875}
    tied = v6.percentiles({"a": 1.0, "b": 1.0, "c": 3.0})
    assert tied["a"] == tied["b"] == pytest.approx(1.0 / 3.0) and tied["c"] == pytest.approx(2.5 / 3.0)
    assert v6.percentiles({"a": -5.0}) == {"a": 0.5} and v6.percentiles({}) == {}
    import january_test_seal as january
    rng = random.Random(3)
    values = {"n%03d" % i: round(rng.uniform(-1, 1), 1) for i in range(200)}      # rounded: many ties
    assert v6.percentiles(values) == january.percentiles(values)


def test_c3_the_universe_by_its_labels():
    cases = {
        "request_failed": {"request_failed": True, "sec_type": None},
        "security_type": {"sec_type": "ETF"}, "country": {"country": "Ireland"}, "currency": {"currency": "CAD"},
        "exchange": {"exchange": "PINK"}, "delisted": {"delisted": True}, "not_primary_ticker": {"primary_ticker": "ZZ01.TO"},
        "issuer_unverified": {"issuer_number": None},
        "classification": {"industry": None}, "reit": {"sector": "Real Estate", "industry": "REIT - Retail"},
        "industry_excluded": {"industry": "Asset Management"}, "no_traded_close": {"close": None},
        "price_floor": {"close": 4.99}, "size": {"market_cap": 1.99e9},
    }
    for label, change in cases.items():
        assert v6.eligibility_fail(rec(1, **change), PROTO) == label, label
    assert v6.eligibility_fail(rec(1, sector=None), PROTO) == "classification"
    assert v6.eligibility_fail(rec(1, industry="Shell Companies"), PROTO) == "industry_excluded"
    assert v6.eligibility_fail(rec(1, industry="REIT - Mortgage"), PROTO) == "reit"
    for ok in ({}, {"close": 5.0}, {"market_cap": 2.0e9}, {"exchange": "nasdaq"}, {"primary_ticker": None}, {"target": None},
               {"v5_overall": None}, {"px_d": 1.0, "px_high_252": 100.0}):
        assert v6.eligibility_fail(rec(1, **ok), PROTO) is None, ok       # no label, no target, no distance from the high
    out = v6.score([rec(1, request_failed=True, roa=None)], PROTO, DAY)["names"]["ZZ0001.US"]
    assert (out["status"], out["reason"], out["missing"]) == ("excluded", "request_failed", {})


def test_c4_one_class_an_issuer():
    rows = [rec(1, issuer_number="X1", dollar_volume_63=1e7), rec(2, issuer_number="X1", dollar_volume_63=3e7),
            rec(3, issuer_number="X2", dollar_volume_63=5e6), rec(4, issuer_number="X2", dollar_volume_63=5e6),
            rec(5, issuer_number=None), rec(6, issuer_number="X3", close=None), rec(7, issuer_number="X3", dollar_volume_63=1.0),
            rec(8, issuer_number="")]
    names = v6.score(rows, PROTO, DAY)["names"]
    reasons = {i[2:6]: n["reason"] for i, n in names.items() if n["status"] == "excluded"}
    assert reasons == {"0001": "share_class", "0004": "share_class", "0005": "issuer_unverified", "0006": "no_traded_close",
                       "0008": "issuer_unverified"}                                # 7 stands: 6 was out already
    forms = [rec(1, issuer_number="0001650729", dollar_volume_63=9e7), rec(2, issuer_number="1650729"), rec(3, issuer_number=1650729),
             rec(4, issuer_number=1650729.0), rec(5, issuer_number=" 0001650729 ")]
    kept = [i for i, n in v6.score(forms, PROTO, DAY)["names"].items() if n["reason"] != "share_class"]
    assert kept == ["ZZ0001.US"]                                                    # one issuer, however its number is written
    assert v6.issuer_key(None) is None and v6.issuer_key("") is None and v6.issuer_key(True) is None and v6.issuer_key("000") == "0"
    for text, want in (("false", None), ("False", None), ("0", None), (False, None), (None, None), ("true", "delisted"), (True, "delisted"),
                       (1, "delisted"), ("1", "delisted")):
        assert v6.eligibility_fail(rec(1, delisted=text), PROTO) == want, text     # a flag written as text is read as a flag
    assert v6.eligibility_fail(rec(1, request_failed="false"), PROTO) is None


def test_c5_the_seven_inputs():
    vals, why = v6.raw_inputs(rec(1, eps_ttm=-2.0), PROTO, DAY)
    assert why == {}
    assert vals["T1"] == pytest.approx(98.0 / 80.0 - 1.0) and vals["T2"] == pytest.approx(100.0 / 110.0)
    assert (vals["Q1"], vals["Q2"]) == (0.08, 0.18)                                   # an ordinary company: ROA and operating margin
    assert vals["R1"] == pytest.approx((6.0 - 5.5) / 100.0)
    assert vals["V1"] == pytest.approx(-0.02) and vals["V2"] == pytest.approx(0.40)   # a loss stays a loss
    bank, why = v6.raw_inputs(rec(2, "Financial Services", "Banks - Regional", operating_margin=None), PROTO, DAY)
    assert why == {} and (bank["Q1"], bank["Q2"]) == (0.08, 0.15)                     # a bank: ROA and ROE
    for field, key, label in (("px_d21", "T1", "trend_history"), ("px_d252", "T1", "trend_history"), ("px_d", "T2", "trend_history"),
                              ("px_high_252", "T2", "trend_history"), ("roa", "Q1", "roa_missing"),
                              ("operating_margin", "Q2", "operating_margin_missing"), ("eps_ttm", "V1", "eps_ttm_missing"),
                              ("book_value_ps", "V2", "book_missing")):
        vals, why = v6.raw_inputs(rec(1, **{field: None}), PROTO, DAY)
        assert vals[key] is None and why == {key: label}, field
    vals, why = v6.raw_inputs(rec(1, roa=-0.30, operating_margin=-0.5, eps_now=-1.0, eps_90=-0.5), PROTO, DAY)
    assert why == {} and vals["Q1"] == -0.30 and vals["Q2"] == -0.5 and vals["R1"] == pytest.approx(-0.005)
    assert v6.raw_inputs(rec(1, roa=float("nan")), PROTO, DAY)[1] == {"Q1": "roa_missing"}
    assert v6.raw_inputs(rec(1, roa="0.1"), PROTO, DAY)[1] == {"Q1": "roa_missing"}   # a text is not a number here
    for revenue in (None, 0.0, -5.0):                                                 # no revenue: the margin is undefined
        for margin in (0.0, 0.18, -0.4):
            vals, why = v6.raw_inputs(rec(1, revenue_ttm=revenue, operating_margin=margin), PROTO, DAY)
            assert vals["Q2"] is None and why == {"Q2": "operating_margin_undefined"}
    assert v6.raw_inputs(rec(1, operating_margin=0.0), PROTO, DAY)[0]["Q2"] == 0.0    # with revenue a zero margin is a value
    assert v6.raw_inputs(rec(1, roa=0.0), PROTO, DAY)[0]["Q1"] == 0.0                 # and so is a zero return on assets
    bank, why = v6.raw_inputs(rec(2, "Financial Services", "Banks - Regional", revenue_ttm=None), PROTO, DAY)
    assert why == {} and bank["Q2"] == 0.15                                           # a bank is not read by its margin


def test_c6_the_revision_rules():
    def why(**change):
        return v6.revision(rec(1, **change), PROTO, DAY)[1]
    assert why() is None
    assert why(eps_now=None) == why(eps_90=None) == why(fiscal_end=None) == "eps_missing"
    assert why(fiscal_end="2026-12-31") == "eps_stale" and why(fiscal_end="2027-01-01") is None
    assert why(eps_now=0.0) == why(eps_90=0) == "eps_zero_unverified"
    assert why(eps_analysts=2) == why(eps_analysts=None) == "eps_analysts" and why(eps_analysts=3) is None
    assert why(last_split_date="2026-09-22") == "split_recent" and why(last_split_date="2026-09-21") is None   # 100 days, 101 days
    assert v6.revision(rec(1), PROTO, "2026-12-31")[0] == pytest.approx(0.005)
    assert why(fiscal_end="2027-12-31T00:00:00") is None and why(fiscal_end="2026-12-31 00:00:00") == "eps_stale"
    assert why(fiscal_end="31/12/2027") == why(fiscal_end="next year") == "eps_missing"       # a period that cannot be read is no record
    assert why(last_split_date="2:1 last autumn") == "split_date_unreadable"                  # not shown to be old, so not assumed old
    assert why(last_split_date="2026-09-22T09:30:00") == "split_recent"
    for bad in ("2026-12-31T00:00", "31-12-2026", ""):
        with pytest.raises(ValueError, match="ISO days"):
            v6.score([rec(1)], PROTO, bad or "2026-12-31", bad or "x")


def test_c7_no_positive_book_equity_no_score():
    rows = [rec(k) for k in range(30)] + [rec(40, book_value_ps=-3.0), rec(41, book_value_ps=0.0),
                                          rec(42, "Financial Services", "Banks - Regional", book_value_ps=-1.0)]
    names = v6.score(rows, PROTO, DAY)["names"]
    for i in ("ZZ0040.US", "ZZ0041.US"):
        assert names[i]["status"] == "not_scored" and names[i]["missing"] == {"V2": "book_equity_not_positive"}
    assert names["ZZ0042.US"]["missing"]["Q2"] == "book_equity_not_positive" and names["ZZ0042.US"]["score"] is None
    assert names["ZZ0000.US"]["status"] == "scored"


def test_c8_the_score_worked_by_hand():
    n = 40
    rows = [rec(k, px_d21=80.0 + k, px_high_252=110.0 + k, roa=0.01 * k, operating_margin=0.2,
                eps_now=5.5 + 0.1 * (k + 1), eps_ttm=10.0 - 0.1 * k, book_value_ps=10.0 + k) for k in range(n)]
    out = v6.score(rows, PROTO, DAY)
    counts = out["counts"]
    assert {k: counts[k] for k in ("records", "eligible", "scored", "pool", "not_in_by_reason")} == {
        "records": n, "eligible": n, "scored": n, "pool": n, "not_in_by_reason": {}}
    assert counts["peer_paths"]["T1"] == {"all": n, "industry": 0, "sector": 0, "banks": 0, "none": 0}
    assert counts["peer_paths"]["Q1"] == {"all": 0, "industry": n, "sector": 0, "banks": 0, "none": 0}
    assert counts["exact_zeros"] == {"T1": 1, "T2": 0, "Q1": 1, "Q2": 0, "R1": 0, "V1": 0, "V2": 0}   # name 0: a flat year, no return on assets
    for k in range(n):
        name = out["names"]["ZZ%04d.US" % k]
        up, down = (k + 0.5) / n, (n - 1 - k + 0.5) / n
        assert name["percentiles"] == pytest.approx({"T1": up, "T2": down, "Q1": up, "Q2": 0.5, "R1": up, "V1": down, "V2": up})
        assert name["families"] == pytest.approx({"trend": 0.5, "quality": (up + 0.5) / 2, "revisions": up, "value": 0.5})
        assert name["score"] == pytest.approx(0.25 * (0.5 + (up + 0.5) / 2 + up + 0.5))
    assert list(v6.FAMILIES) == ["trend", "quality", "revisions", "value"]
    assert sorted(k for ks in v6.FAMILIES.values() for k in ks) == sorted(v6.INPUTS)
    assert set(v6.BROAD_INPUTS) | set(v6.PEER_INPUTS) == set(v6.INPUTS)


def test_c9_peers_industry_then_sector_then_nothing():
    rows = ([rec(k, "Technology", "Semiconductors") for k in range(20)]
            + [rec(100 + k, "Technology", "Software - Application") for k in range(19)]
            + [rec(200 + k, "Energy", "Oil & Gas E&P") for k in range(12)])
    rows[3]["roa"] = None                                                   # the twentieth carrier of ROA is gone
    out = v6.score(rows, PROTO, DAY)
    names, peers = out["names"], out["peer_map"]
    assert names["ZZ0000.US"]["peer"]["Q2"] == "IND:Semiconductors" and len(peers["Q2"]["IND:Semiconductors"]) == 20
    assert names["ZZ0000.US"]["peer"]["Q1"] == "SEC:Technology"            # nineteen carry ROA: the sector group
    assert len(peers["Q1"]["SEC:Technology"]) == 38 and "IND:Semiconductors" not in peers["Q1"]
    assert names["ZZ0100.US"]["peer"]["V1"] == "SEC:Technology" and len(peers["V1"]["SEC:Technology"]) == 39
    assert names["ZZ0003.US"]["status"] == "not_scored" and names["ZZ0003.US"]["reason"] == "roa_missing"
    energy = names["ZZ0200.US"]
    assert energy["status"] == "not_scored" and energy["reason"] == "no_peers"
    assert energy["missing"] == {k: "no_peers" for k in v6.PEER_INPUTS} and energy["peer"]["T1"] == "ALL"
    assert len(peers["T1"]["ALL"]) == 51 and len(peers["R1"]["ALL"]) == 51  # trend and revisions rank across every name
    assert out["counts"]["not_in_by_reason"] == {"no_peers": 12, "roa_missing": 1}
    assert out["counts"]["peer_paths"]["Q1"] == {"all": 0, "industry": 0, "sector": 38, "banks": 0, "none": 12}
    assert out["counts"]["peer_paths"]["Q2"] == {"all": 0, "industry": 20, "sector": 19, "banks": 0, "none": 12}
    moved = v6.score([dict(r, roa=0.5) if r["id"] == "ZZ0100.US" else r for r in rows], PROTO, DAY)["names"]
    assert moved["ZZ0100.US"]["percentiles"]["Q1"] == pytest.approx(37.5 / 38)   # ranked among the 38 of the sector


def test_c10_banks_among_banks_only():
    banks = [rec(k, "Financial Services", "Banks - Regional", roe=0.05 + 0.005 * k) for k in range(15)] \
        + [rec(20 + k, "Financial Services", "Banks - Diversified", roe=0.20 + 0.005 * k) for k in range(5)]
    insurers = [rec(100 + k, "Financial Services", "Insurance - Property & Casualty") for k in range(12)]
    brokers = [rec(200 + k, "Financial Services", "Capital Markets") for k in range(9)]
    out = v6.score(banks + insurers + brokers, PROTO, DAY)
    peers = out["peer_map"]
    assert sorted(peers["Q2"]) == ["BANKS", "SEC:Financial Services"]
    assert len(peers["Q2"]["BANKS"]) == 20 and len(peers["Q2"]["SEC:Financial Services"]) == 21
    assert not set(peers["Q2"]["BANKS"]) & set(peers["Q2"]["SEC:Financial Services"])
    assert out["names"]["ZZ0024.US"]["percentiles"]["Q2"] == pytest.approx(19.5 / 20)      # the highest ROE of the twenty banks
    assert out["names"]["ZZ0100.US"]["peer"]["Q2"] == "SEC:Financial Services"
    assert out["counts"]["peer_paths"]["Q2"] == {"all": 0, "industry": 0, "sector": 21, "banks": 20, "none": 0}
    assert out["names"]["ZZ0000.US"]["peer"]["T1"] == out["names"]["ZZ0100.US"]["peer"]["T1"] == "ALL"   # on trend a bank ranks with everyone
    assert len(out["peer_map"]["R1"]["ALL"]) == 41
    few = v6.score(banks[:19] + insurers + brokers, PROTO, DAY)
    assert "BANKS" not in few["peer_map"]["Q1"]
    assert few["names"]["ZZ0000.US"]["reason"] == "no_peers" and few["names"]["ZZ0100.US"]["status"] == "scored"


def _result(entries):
    names = {i: {"score": s, "v5_overall": v, "market_cap": cap, "sector": sec, "industry": ind, "close": 50.0}
             for i, s, v, cap, sec, ind in entries}
    return {"names": names, "pool": sorted(names)}


def test_c11_the_order_and_the_caps():
    res = _result([("B", 0.9, 10.0, 1e9, "S1", "I1"), ("A", 0.9, 20.0, 1e9, "S1", "I1"), ("C", 0.9, 30.0, 5e9, "S1", "I2"),
                   ("D", 0.8, 40.0, 1e9, "S2", "I3")])
    assert v6.ordered(res, "score") == ["C", "A", "B", "D"]                 # score, then market value, then the identifier
    assert v6.ordered(res, "v5_overall") == ["D", "C", "A", "B"]
    entries = [("T%02d" % k, 1.0 - 0.001 * k, 50.0, 1e9, "Tech", "Ind%d" % (k % 2)) for k in range(10)]
    entries += [("U%02d" % k, 0.5 - 0.001 * k, 50.0, 1e9, "Sec%d" % (k // 6), "Other%d" % (k // 3)) for k in range(60)]
    book = v6.build_book(_result(entries), PROTO, "score")
    tech = [i for i in book["names"] if i.startswith("T")]
    assert tech == ["T00", "T01", "T02", "T03", "T04", "T05"]               # three an industry, so six of the sector
    assert [p for p in book["passed_over"] if p["id"].startswith("T")] == [
        {"id": "T06", "reason": "sector_cap"}, {"id": "T07", "reason": "sector_cap"},
        {"id": "T08", "reason": "sector_cap"}, {"id": "T09", "reason": "sector_cap"}]
    assert len(book["names"]) == 30 and book["slots_in_bills"] == 0
    one_industry = [("V%02d" % k, 1.0 - 0.01 * k, 50.0, 1e9, "Sec%d" % k, "Same") for k in range(8)]
    book = v6.build_book(_result(one_industry), PROTO, "score")
    assert book["names"] == ["V00", "V01", "V02"] and {p["reason"] for p in book["passed_over"]} == {"industry_cap"}
    assert book["slots_in_bills"] == 27


def test_c12_locked_holdings_and_empty_slots():
    entries = [("T%02d" % k, 1.0 - 0.001 * k, 50.0, 1e9, "Tech", "Ind%d" % k) for k in range(10)]
    locked = [{"id": "L1", "sector": "Tech", "industry": "Ind0"}, {"id": "L2", "sector": "Tech", "industry": "Ind0"},
              {"id": "T03", "sector": "Tech", "industry": "Ind0"}]
    book = v6.build_book(_result(entries), PROTO, "score", locked)
    assert book["locked"] == ["L1", "L2", "T03"]
    assert book["names"] == ["T01", "T02", "T04"]                           # Ind0 is full; the sector takes three more
    assert {"id": "T00", "reason": "industry_cap"} in book["passed_over"] and book["slots_in_bills"] == 24
    assert v6.build_book(_result([]), PROTO, "score") == {"by": "score", "locked": [], "names": [], "passed_over": [], "slots_in_bills": 30}


def test_c13_the_pool_and_coverage():
    rows = universe(1200)
    out = v6.seal(rows, PROTO, DAY)
    assert out["counts"]["pool"] == 1200 and out["coverage_ok"] is True and out["coverage_warning"] is False
    assert len(out["books"]["v6"]["names"]) == len(out["books"]["v5"]["names"]) == 30
    assert out["books"]["v6"]["names"] != out["books"]["v5"]["names"]
    names = out["names"]
    for key, by in (("v6", "score"), ("v5", "v5_overall")):
        picked = out["books"][key]["names"]
        assert [names[i][by] for i in picked] == sorted((names[i][by] for i in picked), reverse=True)
        for kind, cap in (("sector", 6), ("industry", 3)):
            counts = {}
            for i in picked:
                counts[names[i][kind]] = counts.get(names[i][kind], 0) + 1
            assert max(counts.values()) <= cap
    thin = [dict(r, v5_overall=None) if k < 250 else r for k, r in enumerate(rows)]
    out2 = v6.seal(thin, PROTO, DAY)
    assert out2["counts"]["scored"] == 1200 and out2["counts"]["pool"] == 950 and out2["coverage_ok"] is False
    assert out2["coverage_warning"] is False                                           # under the floor is a failure, not a warning
    out3 = v6.seal([dict(r, v5_overall=None) if k < 100 else r for k, r in enumerate(rows)], PROTO, DAY)
    assert out3["counts"]["pool"] == 1100 and out3["coverage_ok"] is True and out3["coverage_warning"] is True
    out4 = v6.seal([dict(r, v5_overall=None) if k < 50 else r for k, r in enumerate(rows)], PROTO, DAY)
    assert out4["counts"]["pool"] == 1150 and out4["coverage_warning"] is False
    assert not set(out2["books"]["v6"]["names"]) & {r["id"] for r in thin[:250]}       # both books come from the pool
    assert {i: n["score"] for i, n in out2["names"].items()} == {i: n["score"] for i, n in names.items()}


def test_c14_costs_and_whole_shares():
    slot = 25000.0 / 30
    assert v6.order_cost(10, slot, PROTO) == pytest.approx(1.15 * 1.99 + 0.003 * slot)
    assert round(100 * v6.order_cost(10, slot, PROTO) / slot, 3) == 0.575
    assert v6.order_cost(200, 5000.0, PROTO) == pytest.approx(1.15 * 3.98 + 15.0)
    assert v6.order_cost(10, slot, PROTO, stress=True) == pytest.approx(2 * v6.order_cost(10, slot, PROTO))
    assert v6.order_cost(0, 0.0, PROTO) == 0.0 and v6.order_cost(0, 0.0, PROTO, stress=True) == 0.0   # no shares, no cost
    assert v6.slot_shares(slot, 50.0, PROTO) == 16 and v6.slot_shares(slot, 832.0, PROTO) == 0
    assert v6.slot_shares(slot, 51.7, PROTO) == 16 and v6.slot_shares(slot, 51.7, PROTO, stress=True) == 15
    assert v6.slot_shares(slot, 0.0, PROTO) == 0 and v6.slot_shares(0.0, 10.0, PROTO) == 0
    for price in (5.0, 17.3, 99.99, 412.5, 830.0):
        for stress in (False, True):
            n = v6.slot_shares(slot, price, PROTO, stress)
            assert n * price + (v6.order_cost(n, n * price, PROTO, stress) if n else 0.0) <= slot
            assert (n + 1) * price + v6.order_cost(n + 1, (n + 1) * price, PROTO, stress) > slot
    out = v6.seal(universe(300), PROTO, DAY)
    sizes = out["first_sizes"]["v6"]
    assert list(sizes) == out["books"]["v6"]["names"] and all(isinstance(n, int) and n >= 0 for n in sizes.values())
    spent = sum(n * out["names"][i]["close"] + v6.order_cost(n, n * out["names"][i]["close"], PROTO) for i, n in sizes.items())
    assert spent <= 25000.0


def test_c15_check_1_removal(monkeypatch):
    rows = universe(140, seed=11)
    assert v6.check_removal(rows, PROTO, DAY) == []
    assert v6.check_removal(rows, PROTO, DAY, only=["ZZ0003.US"]) == []
    late = [dict(r, fiscal_end="2027-01-15") for r in rows]                 # still open on 31 Dec, ended by a capture on 20 Jan
    assert v6.score(late, PROTO, DAY)["counts"]["scored"] > 0 and v6.score(late, PROTO, DAY, "2027-01-20")["counts"]["scored"] == 0
    assert v6.check_removal(late, PROTO, DAY, "2027-01-20") == []           # the check scores to the capture day too
    real = v6.raw_inputs

    def filled(r, proto, capture_day):
        vals, why = real(r, proto, capture_day)
        if vals["Q1"] is None:                                              # a scorer that scores the gap as average
            vals["Q1"] = 0.05
            why.pop("Q1", None)
        return vals, why

    monkeypatch.setattr(v6, "raw_inputs", filled)
    broken = v6.check_removal(rows, PROTO, DAY, None, ["ZZ0003.US", "ZZ0004.US"])
    assert broken == ["ZZ0003.US without roa is still scored", "ZZ0004.US without roa is still scored"]
    split = [dict(r, last_split_date="2026-09-27") for r in rows]           # 95 days before the formation, 105 before the capture
    assert v6.score(split, PROTO, DAY)["counts"]["scored"] == 0
    assert v6.check_removal(split, PROTO, DAY, "2027-01-10", ["ZZ0003.US"]) == ["ZZ0003.US without roa is still scored"]


def test_c16_check_2_targets(monkeypatch):
    rows = universe(300, seed=5)
    assert v6.check_target_independence(rows, PROTO, DAY) == []
    real = v6.raw_inputs

    def leaning(r, proto, capture_day):
        vals, why = real(r, proto, capture_day)
        if vals["V1"] is not None and r.get("target"):                      # a scorer that lets the target in
            vals["V1"] += 0.01 * r["target"] / r["close"]
        return vals, why

    monkeypatch.setattr(v6, "raw_inputs", leaning)
    moved = v6.check_target_independence(rows, PROTO, DAY)
    assert "targets reversed: the v6 view changed" in moved and "targets removed: the v6 view changed" in moved


def test_c17_check_3_one_capture():
    rows = universe(400)
    out = v6.score(rows, PROTO, DAY)
    assert len(out["pool"]) == 400 and out["capture_id"] == "cap-1" and len(out["records_digest"]) == 64
    assert v6.check_same_capture(rows, out, PROTO, DAY) == []
    assert v6.check_same_capture(list(reversed(rows)), out, PROTO, DAY) == []           # the same records in another order pass
    wrong = "the result was not computed from these records"
    mixed = [dict(r, capture_id="cap-2") if k == 5 else r for k, r in enumerate(rows)]
    assert v6.check_same_capture(mixed, out, PROTO, DAY) == ["records carry 2 capture ids", wrong]
    assert v6.check_same_capture([dict(r, capture_id=None) for r in rows], out, PROTO, DAY) == ["records carry 1 capture ids", wrong]
    assert v6.score(mixed, PROTO, DAY)["capture_id"] is None
    other = [dict(r, capture_id="cap-2", roa=r["roa"] + 0.01, v5_overall=r["v5_overall"] - 1.0) for r in rows]   # another capture's records
    assert v6.check_same_capture(other, out, PROTO, DAY) == ["the result is of capture cap-1, the records of cap-2", wrong]
    altered = [dict(r, roa=0.5) if k == 7 else r for k, r in enumerate(rows)]           # one value changed, the same capture id
    assert v6.check_same_capture(altered, out, PROTO, DAY) == [wrong]
    assert v6.check_same_capture(rows[:-1], out, PROTO, DAY) == [wrong]
    assert v6.check_same_capture(rows, out, PROTO, "2027-02-01") == [
        "the result's formation day is 2026-12-31, not 2027-02-01", "the result's capture day is 2026-12-31, not 2027-02-01"]
    assert v6.check_same_capture(rows, out, PROTO, DAY, "2027-01-02") == ["the result's capture day is 2026-12-31, not 2027-01-02"]
    assert v6.check_same_capture(rows, dict(out, protocol_sha256="0" * 64), PROTO, DAY)[0].startswith("the result's protocol is 000")
    bent = copy.deepcopy(out)
    bent["names"][bent["pool"][0]]["v5_overall"] = None
    assert v6.check_same_capture(rows, bent, PROTO, DAY) == ["%s is pooled without both scores" % bent["pool"][0]]


def test_c18_the_seal_and_its_digest():
    rows = universe(400, seed=9)
    a = v6.seal(rows, PROTO, DAY)
    shuffled = list(rows)
    random.Random(1).shuffle(shuffled)
    b = v6.seal(shuffled, PROTO, DAY)
    assert a["digest"] == b["digest"] and len(a["digest"]) == 64
    c = v6.seal([dict(r, roa=r["roa"] + 0.001) if r["id"] == "ZZ0010.US" else r for r in rows], PROTO, DAY)
    assert c["digest"] != a["digest"]
    assert (a["scorer_version"], a["protocol_version"], a["protocol_sha256"]) == ("1.0.0", "1.0.1", v6.PROTOCOL_SHA256)
    assert a["formation_day"] == a["capture_day"] == DAY and v6.seal(rows, PROTO, DAY, "2027-01-01")["capture_day"] == "2027-01-01"
    with pytest.raises(ValueError, match="its own id"):
        v6.score([rec(1), rec(1)], PROTO, DAY)
    assert v6.digest({"b": 1, "a": 0.1}) == v6.digest({"a": 0.1, "b": 1})
    # a record may carry a value that is not a number: it is a missing input, and the capture is still scored and sealed
    odd = [dict(r, roa=float("nan")) if k == 3 else dict(r, eps_ttm=float("inf")) if k == 4 else dict(r, book_value_ps=float("-inf")) if k == 5 else r
           for k, r in enumerate(rows)]
    d = v6.seal(odd, PROTO, DAY)
    assert d["names"]["ZZ0003.US"]["missing"] == {"Q1": "roa_missing"} and d["names"]["ZZ0004.US"]["missing"] == {"V1": "eps_ttm_missing"}
    assert d["names"]["ZZ0005.US"]["reason"] == "book_missing" and d["counts"]["scored"] == a["counts"]["scored"] - 3
    assert d["digest"] == v6.seal(list(reversed(odd)), PROTO, DAY)["digest"] and d["records_digest"] != a["records_digest"]
    assert v6.check_same_capture(odd, d, PROTO, DAY) == [] and v6.check_same_capture(rows, d, PROTO, DAY) == [
        "the result was not computed from these records"]
    assert v6.records_digest([{"id": "x", "v": float("nan")}]) != v6.records_digest([{"id": "x", "v": None}])
    assert v6.records_digest([{"id": "x", "v": float("inf")}]) != v6.records_digest([{"id": "x", "v": float("-inf")}])
    assert v6.canonical({"v": [float("nan"), (1.5, float("inf"))]}) == b'{"v":["float:nan",[1.5,"float:inf"]]}'


def test_c19_what_the_source_never_reads():
    deciding = (v6.eligibility_fail, v6.one_class_per_issuer, v6.revision, v6.raw_inputs, v6.is_bank)
    text = "".join(inspect.getsource(f) for f in deciding)
    read = set(re.findall(r'\.get\("([a-z0-9_]+)"\)', text)) | set(re.findall(r'\br\["([a-z0-9_]+)"\]', text))
    assert read == {                                                         # every field of a record that v6 reads, and no other
        "request_failed", "sec_type", "country", "currency", "exchange", "delisted", "primary_ticker", "sector", "industry",
        "close", "market_cap", "issuer_number", "dollar_volume_63", "id", "fail",
        "roa", "operating_margin", "roe", "book_value_ps", "eps_ttm", "revenue_ttm",
        "eps_now", "eps_90", "eps_analysts", "fiscal_end", "last_split_date"}
    assert set(re.findall(r'"(px_[a-z0-9_]+)"', text)) == {"px_d", "px_d21", "px_d252", "px_high_252"}
    text += inspect.getsource(v6.assign_peers)
    for word in ("target", "forecast", "expected_roi", "upside", "recommendation", "rating", "v5", "data_quality",
                 "confidence", "sentiment"):
        assert not re.search(r"\b%s" % word, text), word
    assert "high" not in inspect.getsource(v6.eligibility_fail)              # the universe ignores the distance from the high
    whole = inspect.getsource(v6)
    assert whole.count('.get("target")') == 1 and "check_target_independence" in whole   # read once, by the check that perturbs it
    for banned in ("import os", "import requests", "import urllib", "import random", "import time", "import subprocess",
                   "os.environ", "getenv(", ".now(", "utcnow", ".today("):
        assert banned not in whole, banned                                   # pure: no network, clock, switch or chance


def test_c20_the_ci_list():
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_score_v6_shadow.py \\") == 1 and ci.count("scripts/score_v6_shadow.py") >= 1
    assert v6.__version__ == "1.0.0" and "VERSION 1.0.0 (2026-12-17)" in (ROOT / "scripts" / "score_v6_shadow.py").read_text(encoding="utf-8")
