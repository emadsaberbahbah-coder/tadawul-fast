"""sel_q4_seal 1.0.1 - the formation sealer of trial SEL-Q4-LR-01 (C-4).

Offline: a fake workbook (the _Status row and the Global_Markets page), a fake GitHub record (the sync run, the
registering pull request) and a fake append-only store that answers like BigQuery's REST reader (text values).
Symbols are invented (QX...).
"""
from __future__ import annotations

import copy
import datetime as dt
import io
import json
import re
import sys
from contextlib import redirect_stdout
from fractions import Fraction
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import sel_q4_seal as sq  # noqa: E402
from core.sheet_payload_digest import market_payload_evidence  # noqa: E402

UTC = dt.timezone.utc
PROTO = sq.load_protocol()
CAL = sq.Calendar(PROTO)
HEADER = ["Symbol", "Name", "Asset Class", "Currency", "Current Price", "Sector", "Overall Score",
          "Overall Score (Raw)", "Risk Score", "Final Action", "Scoring Schema Version", "Last Updated (UTC)"]
RUN_ID = "777001"
RUN = {"id": int(RUN_ID), "path": sq.SYNC_WORKFLOW, "status": "completed", "conclusion": "success",
       "run_started_at": "2026-12-22T03:23:13Z", "updated_at": "2026-12-22T04:25:00Z", "event": "workflow_dispatch",
       "run_attempt": 1}
STAMP = "2026-12-22T03:40:00.000000+00:00"


def T(text: str) -> dt.datetime:
    return dt.datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(UTC)


class FakeClock:
    def __init__(self, t: str) -> None:
        self.t = T(t)

    def __call__(self) -> dt.datetime:
        return self.t

    def set(self, t: str) -> None:
        self.t = T(t)


def row(sym, overall, risk, action="WATCH", sector="Technology", price=10.5, cls="EQUITY", cur="USD",
        stamp=STAMP, raw=None):
    return [sym, "Name " + sym, cls, cur, price, sector, overall, raw if raw is not None else 99.0, risk, action,
            "5.12.0", stamp]


def universe(n=20, invest=(3,)):
    """n US equities: overall rising over (1, 99), risk spread by a stride; indexes in `invest` are INVEST."""
    rows = []
    for i in range(n):
        rows.append(row(f"QX{i:03d}.US", round(1 + i * (98 / n), 2), round(2 + ((i * 7) % n) * (95 / n), 2),
                        "INVEST" if i in invest else "WATCH"))
    return rows


def page(rows, header=HEADER):
    return [list(header)] + [list(r) for r in rows]


def status_grid(n_rows, run=RUN_ID, updated="2026-12-21 23:25:00-05:00", status="SUCCESS", data="COMPLETE",
                acq="COMPLETE", cols=len(HEADER), extra_rows=()):
    msg = (f"[STATUS-STAMP v6.70] leg=success written={n_rows} failed=0 acquired={n_rows}/{n_rows} "
           f"acquisition={acq} | data={data} policy_data=COMPLETE sha=abcd1234 run={run}")
    return [["Page", "Last Updated", "Status", "Message", "Endpoint", "HTTP Code", "Rows", "Columns"],
            ["Market_Leaders", updated, "SUCCESS", "x run=1", "", "", 5, cols],
            [sq.PAGE, updated, status, msg, "backend", "", n_rows, cols], *extra_rows]


class FakeSource:
    def __init__(self, statuses, pages, run=None, running=(False, False), pull=None, blobs=None):
        self.statuses, self.pages = list(statuses), list(pages)
        self.run_info = dict(run or RUN)
        self.running = list(running)
        self.pull_info = pull
        self.blobs = blobs or {}
        self.reads = 0

    def _next(self, seq):
        return copy.deepcopy(seq.pop(0) if len(seq) > 1 else seq[0])

    def read_status(self):
        return self._next(self.statuses)

    def read_page(self):
        self.reads += 1
        return self._next(self.pages)

    def syncs_running(self):
        return self.running.pop(0) if len(self.running) > 1 else self.running[0]

    def run(self, run_id):
        """GitHub's record of the run with its Global_Markets writer results. Without explicit writers, a single
        successful writer of the first page (or of `write_receipt`, or one writer per `write_receipts`, in order),
        each ending after the run began and before the publication stamp."""
        assert run_id == RUN_ID
        info = dict(self.run_info)
        if "writers" not in info:
            if "write_receipts" in info:
                receipts = list(info.pop("write_receipts"))
            elif "write_receipt" in info:
                receipts = [info.pop("write_receipt")]
            else:
                grid = copy.deepcopy(self.pages[0])
                width = len(grid[0])
                rows = [list(r) + [""] * (width - len(r)) for r in grid[1:]]
                receipts = [market_payload_evidence(sq.PAGE, grid[0], rows)]
            began = T(info["run_started_at"])
            n = sum(1 for r in self.pages[0][1:] if any(c != "" for c in r))
            info["writers"] = [{"artifact": "fake", "source": f"fake-{i}", "status": "success",
                                "end_utc": sq.iso(began + dt.timedelta(seconds=i + 1)), "rows_written": n,
                                "write_receipt": r} for i, r in enumerate(receipts)]
        return info

    def pull(self, number):
        return dict(self.pull_info)

    def blob_sha(self, path, ref):
        return self.blobs.get(path)


def _text(v):
    if v is None:
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)


class FakeStore:
    """Append-only; answers like the REST reader (every value text); each job id commits once."""

    def __init__(self, clock):
        self.clock = clock
        self.t = {k: [] for k in sq.SCHEMAS}
        self.jobs = {}
        self.corrupt_rows = False
        self.corrupt_members = False

    def ensure_tables(self):
        pass

    def append(self, table, rows, base):
        if base in self.jobs:
            return
        self.t[table].extend(copy.deepcopy(rows))
        self.jobs[base] = self.clock()

    def committed_at(self, base):
        return self.jobs.get(base)

    def captures(self, since, until=None):
        """Like LiveStore.captures: rows of the date range, each checked against its manifest, with commit times."""
        until = until or since + dt.timedelta(days=30)
        rows = [{k: _text(v) for k, v in r.items()} for r in self.t[sq.TABLE_CAPTURES]
                if since.isoformat() <= r["capture_date"] <= until.isoformat()]
        return sq.checked_captures(rows, self.committed_at)

    def capture_markers(self, capture_id, day):
        return [{k: _text(v) for k, v in r.items()} for r in self.t[sq.TABLE_CAPTURES] if r["capture_id"] == capture_id]

    def capture_grid(self, capture_id, day):
        rows = sorted((r for r in self.t[sq.TABLE_ROWS] if r["capture_id"] == capture_id), key=lambda r: r["row_num"])
        grid = [json.loads(r["cells_json"]) for r in rows]
        if self.corrupt_rows and len(grid) > 2:
            grid[2][6] = 55.55
        return grid

    def members(self, seal_id, day):
        rows = [{k: _text(v) for k, v in r.items()} for r in self.t[sq.TABLE_MEMBERS] if r["seal_id"] == seal_id]
        if self.corrupt_members and rows:
            rows[0]["in_q"] = "true" if rows[0]["in_q"] == "false" else "false"
        return rows

    def seal_rows(self, seal_id, day, mode=None):
        rows = [r for r in self.t[sq.TABLE_SEALS]
                if (r["seal_id"] == seal_id if seal_id else r["mode"] == mode)]
        return [{k: _text(v) for k, v in r.items()} for r in rows]

    def registration(self):
        return []                       # trial activation (and its receipt) is not part of this build

    def discrepancies(self, mode):
        return [{k: _text(v) for k, v in r.items()} for r in self.t[sq.TABLE_DISCREPANCIES] if r["mode"] == mode]

    def first_capture_at(self):
        times = [T(r["read_started_at"]) for r in self.t[sq.TABLE_CAPTURES]]
        return min(times) if times else None


IDS = {"commit": "c0ffee", "run": "42"}


def run_at(store, source, clock, when, write=True, reg_path=None):
    clock.set(when)
    out = io.StringIO()
    with redirect_stdout(out):
        rc = sq.run(store, source, proto=PROTO, clock=sq.Clock(clock), write=write, ids=IDS,
                    registration_path=reg_path or (ROOT / "config" / "sel_q4_lr_01" / "absent.json"))
    return rc, out.getvalue()


def good(n=20, invest=(3,)):
    rows = universe(n, invest)
    return FakeSource([status_grid(len(rows))], [page(rows)])


# ------------------------------------------------------------------ protocol and calendar
def test_protocol_is_the_registered_bytes(tmp_path):
    assert sq.sha((ROOT / "config/sel_q4_lr_01/TFB_SEL_Q4_LR_01_v1.0.0.json").read_bytes()) == sq.PROTOCOL_SHA256
    bad = tmp_path / "p.json"
    bad.write_bytes((ROOT / "config/sel_q4_lr_01/TFB_SEL_Q4_LR_01_v1.0.0.json").read_bytes() + b" ")
    with pytest.raises(sq.IntegrityError):
        sq.load_protocol(bad)


def test_calendar_reproduces_the_registered_illustrations():
    for case in PROTO["calendar"]["illustrations_only"]:
        f = case["formation"]
        assert CAL.step(f, 1) == case["entry"]
        assert CAL.step(f, 15) == case["h5_evidence_cut"]
        assert CAL.step(f, 20) == case["h20_first_exit"]
        for look in case["looks"]:
            assert CAL.step(f, look["n"] - 1) == look["formation"]
            assert CAL.step(f, look["n"] + 19) == look["h20_exit"]
            assert CAL.step(f, look["n"] + 29) == look["cutoff"]


def test_calendar_agrees_with_the_frozen_nyse_table():
    import capture_safety as cs
    days = [dt.date(2026, 12, 18) + dt.timedelta(days=k) for k in range(0, 379)]
    for d in days:
        s = d.isoformat()
        if s <= cs.NYSE_TABLE_TO:
            assert CAL.is_session(s) == cs.is_nyse_session(s), s


def test_t1_is_the_first_open_strictly_after_the_merge():
    assert CAL.first_open_after(T("2026-12-18T14:29:59Z")) == "2026-12-18"
    assert CAL.first_open_after(T("2026-12-18T14:30:00Z")) == "2026-12-21"   # exactly at the open skips it
    assert CAL.first_open_after(T("2026-12-19T12:00:00Z")) == "2026-12-21"   # Saturday
    assert CAL.first_open_after(T("2026-12-24T20:00:00Z")) == "2026-12-28"   # after the early close; 25th closed
    assert len(CAL.formations("2026-12-21")) == 240


def test_cutoff_deadline_and_early_close():
    assert CAL.close_at("2026-12-24") == T("2026-12-24T18:00:00Z")
    assert CAL.close_at("2026-12-23") == T("2026-12-23T21:00:00Z")
    assert CAL.cutoff_at("2026-12-24") == T("2026-12-28T12:30:00Z")
    assert CAL.deadline_at("2026-12-24") == T("2026-12-28T14:30:00Z")
    assert CAL.cutoff_at("2027-03-12") == T("2027-03-15T11:30:00Z")          # daylight saving time begins
    assert CAL.latest_closed(T("2026-12-19T15:00:00Z")) == "2026-12-18"


# ------------------------------------------------------------------ the publication row
def test_publication_reads_the_row_exactly():
    pub = sq.publication(status_grid(20))
    assert pub["run_id"] == RUN_ID and pub["rows"] == 20 and pub["columns"] == len(HEADER)
    assert pub["updated_at"] == "2026-12-22T04:25:00.000000Z" and pub["sha8"] == "abcd1234"


@pytest.mark.parametrize("kw,code", [
    ({"data": "PARTIAL"}, "DATA_NOT_COMPLETE"),
    ({"acq": "PARTIAL"}, "ACQUISITION_NOT_COMPLETE"),
    ({"status": "PARTIAL_FRESH"}, "STATUS_NOT_GOOD"),
    ({"run": "abc"}, "RUN_TOKEN"),
    ({"updated": "2026-12-21 23:25:00"}, "STATUS_TIME"),
])
def test_publication_refusals(kw, code):
    with pytest.raises(sq.Refusal) as e:
        sq.publication(status_grid(20, **kw))
    assert e.value.code == code


def test_publication_policy_data_is_not_data_and_rows_must_match_denominator():
    g = status_grid(20)
    g[2][3] = g[2][3].replace("| data=COMPLETE ", "| ")
    with pytest.raises(sq.Refusal) as e:
        sq.publication(g)
    assert e.value.code == "DATA_NOT_COMPLETE"
    g = status_grid(20)
    g[2][6] = 19
    with pytest.raises(sq.Refusal) as e:
        sq.publication(g)
    assert e.value.code == "ACQUIRED_DENOMINATOR"
    g = status_grid(20, extra_rows=[status_grid(20)[2]])
    with pytest.raises(sq.Refusal) as e:
        sq.publication(g)
    assert e.value.code == "STATUS_ROW_COUNT"


# ------------------------------------------------------------------ the page
def _check(grid, n=None, at="2026-12-22T05:00:00Z"):
    return sq.check_page(grid, sq.publication(status_grid(n if n is not None else len(grid) - 1)), T(at))


def test_page_good_and_typed_digest():
    res = _check(page(universe()))
    assert res["symbol_rows"] == 20 and res["blank_rows"] == 0 and len(res["page_sha256"]) == 64
    g = page(universe())
    g[5][6] = str(g[5][6])                     # the same number as text is another payload
    assert _check(g)["page_sha256"] != res["page_sha256"]


@pytest.mark.parametrize("mutate,code", [
    (lambda g: g.append(["", "orphan"] + [""] * 10), "ROW_WITHOUT_SYMBOL"),
    (lambda g: g[3].append("x"), "ROW_GEOMETRY"),
    (lambda g: g[0].__setitem__(8, "Risk"), "HEADER_FIELD"),
    (lambda g: g[0].__setitem__(1, "Overall Score"), "HEADER_FIELD"),
    (lambda g: g[4].__setitem__(11, "2026-12-22T06:00:00+00:00"), "ROW_STAMPED_AFTER_READ"),
])
def test_page_refusals(mutate, code):
    g = page(universe())
    mutate(g)
    with pytest.raises(sq.Refusal) as e:
        _check(g, n=20)
    assert e.value.code == code


def test_page_row_count_and_columns_must_match_the_status_row():
    with pytest.raises(sq.Refusal) as e:
        _check(page(universe()), n=21)
    assert e.value.code == "ROW_COUNT_MISMATCH"
    pub = sq.publication(status_grid(20, cols=13))
    with pytest.raises(sq.Refusal) as e:
        sq.check_page(page(universe()), pub, T("2026-12-22T05:00:00Z"))
    assert e.value.code == "COLUMNS_MISMATCH"


# ------------------------------------------------------------------ population, ranks, arms
def _form(rows, started="2026-12-22T03:23:13Z"):
    g = [[c for c in r] + [""] * (len(HEADER) - len(r)) for r in rows]
    return sq.form(HEADER, g, T(started))


def test_mid_percentile_ranks_ties_and_integer_boundaries():
    # ten names: overall 10..100; p = (2*less + equal) / 20 -> 0.05, 0.15, ..., 0.95
    rows = [row(f"QX{i:03d}.US", 10 * (i + 1), 10 * (i + 1)) for i in range(10)]
    f = _form(rows)
    m = {x["security_id"]: x for x in f["members"]}
    assert [m[f"QX{i:03d}.US"]["p_overall_num"] for i in range(10)] == [1, 3, 5, 7, 9, 11, 13, 15, 17, 19]
    assert all(x["p_den"] == 20 for x in m.values())
    assert [m[f"QX{i:03d}.US"]["q_overall"] for i in range(10)] == [1, 1, 2, 2, 3, 3, 4, 4, 5, 5]
    # two equal scores stay together
    rows[3][6] = rows[4][6] = 45
    m = {x["security_id"]: x for x in _form(rows)["members"]}
    assert m["QX003.US"]["p_overall_num"] == m["QX004.US"]["p_overall_num"] == 8


def test_q_is_the_closed_open_band_and_l_the_low_risk_two_fifths():
    # five names: p = 0.1, 0.3, 0.5, 0.7, 0.9 -> only p_overall 0.7 is in [0.6, 0.8); p_risk 0.1 or 0.3 is < 0.4
    rows = [row("QX001.US", 10, 50), row("QX002.US", 20, 40), row("QX003.US", 30, 30),
            row("QX004.US", 40, 10), row("QX005.US", 50, 20, "INVEST")]
    f = _form(rows)
    m = {x["security_id"]: x for x in f["members"]}
    assert [k for k in m if m[k]["in_q"]] == ["QX004.US"]
    assert sorted(k for k in m if m[k]["in_l"]) == ["QX004.US", "QX005.US"]
    assert f["status"] == "VALID_ACTIVE" and f["counts"]["arm_I"] == 1


def test_exact_boundary_p_equal_point_six_is_in_q_and_point_eight_is_not():
    # n=5 with ties: scores 1,1,2,2,3 -> p = 0.2,0.2,0.6,0.6,0.9 ; with risk all equal p_risk=0.5 (not low risk)
    rows = [row("QX001.US", 1, 5), row("QX002.US", 1, 5), row("QX003.US", 2, 5), row("QX004.US", 2, 5),
            row("QX005.US", 3, 5)]
    m = {x["security_id"]: x for x in _form(rows)["members"]}
    assert m["QX003.US"]["p_overall_num"] * 5 == 3 * m["QX003.US"]["p_den"]       # exactly 0.6
    assert not m["QX003.US"]["in_q"]                                               # risk 0.5 is not < 0.4
    rows = [row("QX001.US", 1, 9), row("QX002.US", 1, 9), row("QX003.US", 2, 1), row("QX004.US", 2, 9),
            row("QX005.US", 3, 9)]
    m = {x["security_id"]: x for x in _form(rows)["members"]}
    assert m["QX003.US"]["in_q"] and not m["QX004.US"]["in_q"]                    # p 0.6 in; p_risk 0.1 vs 0.6
    rows = [row(f"QX{i:03d}.US", s, 1 if i == 3 else 9) for i, s in enumerate([1, 2, 3, 4, 4], start=0)]
    # p_overall for score 4 (two names): (2*3+2)/10 = 0.8 -> not in Q
    m = {x["security_id"]: x for x in _form(rows)["members"]}
    assert m["QX003.US"]["p_overall_num"] * 5 == 4 * m["QX003.US"]["p_den"] and not m["QX003.US"]["in_q"]


def test_matched_weights_follow_the_formula_and_sum_to_one():
    f = _form(universe(40, invest=(1, 2)))
    q = [m for m in f["members"] if m["in_q"]]
    assert q, "fixture must have Q members"
    total = sum((m["m_weight"] for m in f["members"]), Fraction(0))
    assert total == 1 and f["m_weight_sum"] == "1"
    for m in f["members"]:
        if not m["in_l"]:
            assert m["m_weight"] == 0
            continue
        g = [x for x in f["members"] if x["in_l"] and (x["sector"], x["d_risk"]) == (m["sector"], m["d_risk"])]
        assert m["m_weight"] == Fraction(sum(x["in_q"] for x in g), len(q) * len(g))


def test_inactive_shortfall_and_size_diagnostic():
    f = _form(universe(20, invest=()))
    assert f["status"] == "VALID_INACTIVE" and f["counts"]["arm_I"] == 0
    rows = [row("QX001.US", 10, 90, "INVEST"), row("QX002.US", 20, 80), row("QX003.US", 30, 70)]
    assert _form(rows)["status"] == "SHORTFALL"
    f = _form(universe(40, invest=(1, 2)))
    picked = [m for m in f["members"] if m["size_diag"]]
    q = sorted((m for m in f["members"] if m["in_q"]), key=lambda m: (-m["overall"], m["security_id"]))
    assert [m["security_id"] for m in picked] == sorted(m["security_id"] for m in q[:2])
    f = _form(universe(40, invest=tuple(range(0, 30))))
    assert f["counts"]["size_diag_insufficient"] == 1 and f["counts"]["size_diag_selected"] == 0


def test_raw_scope_counts_every_exclusion_including_invest():
    rows = universe(20) + [row("QX900.L", 50, 10, "INVEST"), row("QX901.US", 50, 10, "INVEST", cls="ETF"),
                           row("QX902.US", 50, 10, cur="EUR"), row("QX903.US", 50, 10, price=0),
                           row("QX904.US", 50, 10, price="\u2014")]
    c = _form(rows)["counts"]
    assert (c["excluded_not_us"], c["excluded_not_equity"], c["excluded_not_usd"], c["excluded_price"]) == (1, 1, 1, 2)
    assert c["invest_excluded_not_us"] == 1 and c["invest_excluded_not_equity"] == 1 and c["raw"] == 20


@pytest.mark.parametrize("extra,reason", [
    ([row("QX950.US", "", 10, "INVEST")], "INVEST_UNSCORED"),
    ([row("QX951.US", 50, 10, "BUY")], "ACTION_UNVERIFIED"),
    ([row("QX952.US", 50, 10, "")], "ACTION_UNVERIFIED"),
    ([row("QX001.US", 51, 10)], "DUPLICATE_CONFLICT"),
    ([row(f"QX96{i}.US", 50, 101) for i in range(2)], "UNIVERSE_BELOW_95PCT"),
])
def test_invalid_days(extra, reason):
    f = _form(universe(20) + extra)
    assert f["status"] == "INVALID" and reason in f["reasons"] and f["members"] == []


def test_identical_duplicate_collapses_and_sector_defaults_and_raw_score_is_ignored():
    rows = universe(20)
    rows.append(list(rows[5]))
    rows[7][5] = ""
    rows[8][7] = -5000                                   # Overall Score (Raw) is never read
    f = _form(rows)
    assert f["counts"]["duplicates_collapsed"] == 1 and f["status"] != "INVALID"
    m = {x["security_id"]: x for x in f["members"]}
    assert m["QX007.US"]["sector"] == "UNKNOWN"


def test_number_rules_follow_v_universe():
    assert sq.f_num("\u221212.5") == sq.Decimal("-12.5")
    assert sq.f_num("1,234.5%") == sq.Decimal("1234.5")
    assert sq.f_num("+7") == sq.Decimal("7")
    for bad in ("inf", "nan", "1_0", "abc", "", "\u2014", None):
        assert sq.f_num(bad) is None
    assert sq.f_num(46.12) == sq.Decimal("46.12")


def test_stale_and_missing_stamps_are_counted_by_arm():
    rows = universe(20, invest=(3,))
    rows[3][11] = "2026-12-04T11:32:04.229042+00:00"
    rows[4][11] = ""
    c = _form(rows)["counts"]
    assert c["stale_I"] == 1 and c["stale_U"] == 1 and c["stamp_missing_U"] == 1


# ------------------------------------------------------------------ captures and seals end to end
EVENING = "2026-12-22T04:30:00Z"     # 23:30 New York on Monday 21 Dec, after the evening sync
SEAL_AT = "2026-12-22T12:40:00Z"     # 07:40 New York on Tuesday: after the cutoff, before the open


def test_capture_then_seal_in_preflight():
    clock = FakeClock(EVENING)
    store, source = FakeStore(clock), good(40, invest=(1, 2))
    rc, log = run_at(store, source, clock, EVENING)
    assert rc == 0 and "complete" in log
    cap = store.t[sq.TABLE_CAPTURES][0]
    assert cap["status"] == "complete" and cap["readback_sha256"] == cap["page_sha256"]
    assert len(store.t[sq.TABLE_ROWS]) == 41
    rc, log = run_at(store, source, clock, SEAL_AT)
    assert rc == 0, log
    seals = store.t[sq.TABLE_SEALS]
    assert len(seals) == 1 and seals[0]["formation_date"] == "2026-12-21" and seals[0]["status"] == "VALID_ACTIVE"
    assert seals[0]["capture_id"] == cap["capture_id"] and seals[0]["membership_rows"] == 40
    man = json.loads(seals[0]["manifest"])
    assert man["membership_sha256"] == sq.membership_digest(store.t[sq.TABLE_MEMBERS])
    # the seal is written once: a later run in the same window writes nothing
    run_at(store, source, clock, "2026-12-22T13:10:00Z")
    assert len(store.t[sq.TABLE_SEALS]) == 1 and len(store.t[sq.TABLE_MEMBERS]) == 40


def test_the_same_publication_is_read_again_and_kept_as_a_repeat():
    clock = FakeClock(EVENING)
    store, source = FakeStore(clock), good()
    run_at(store, source, clock, EVENING)
    reads, stored = source.reads, len(store.t[sq.TABLE_ROWS])
    rc, log = run_at(store, source, clock, "2026-12-22T05:30:00Z")
    caps = store.t[sq.TABLE_CAPTURES]
    assert rc == 0 and source.reads == reads + 2 and "kept as a repeat" in log
    assert [c["status"] for c in caps] == ["complete", "repeat"] and len(store.t[sq.TABLE_ROWS]) == stored


@pytest.mark.parametrize("make,code", [
    (lambda: FakeSource([status_grid(20)], [page(universe()), page(universe()[:19] + [row("QX019.US", 1, 2)])]),
     "PAGE_CHANGED_DURING_READ"),
    (lambda: FakeSource([status_grid(20), status_grid(20, updated="2026-12-21 23:26:00-05:00")], [page(universe())]),
     "STATUS_CHANGED_DURING_READ"),
    (lambda: FakeSource([status_grid(20)], [page(universe())], running=(False, True)), "SYNC_IN_PROGRESS"),
    (lambda: FakeSource([status_grid(20)], [page(universe())], run={**RUN, "path": ".github/workflows/x.yml"}),
     "SOURCE_RUN_NOT_SYNC"),
    (lambda: FakeSource([status_grid(20)], [page(universe())], run={**RUN, "status": "in_progress"}),
     "SOURCE_RUN_NOT_COMPLETED"),
    (lambda: FakeSource([status_grid(20)], [page(universe())], run={**RUN, "updated_at": "2026-12-22T04:31:00Z"}),
     "SOURCE_RUN_NOT_COMPLETED"),
])
def test_refused_reads_are_recorded_and_never_used(make, code):
    clock = FakeClock(EVENING)
    store = FakeStore(clock)
    rc, log = run_at(store, make(), clock, EVENING)
    caps = store.t[sq.TABLE_CAPTURES]
    assert rc == 0 and len(caps) == 1 and caps[0]["status"] == "refused" and caps[0]["reason"] == code
    assert store.t[sq.TABLE_ROWS] == []
    rc, log = run_at(store, make(), clock, SEAL_AT)
    assert rc == 1 and store.t[sq.TABLE_SEALS][0]["status"] == "MISSING"


def test_a_read_back_that_differs_refuses_the_capture_and_goes_red():
    clock = FakeClock(EVENING)
    store = FakeStore(clock)
    store.corrupt_rows = True
    rc, log = run_at(store, good(), clock, EVENING)
    cap = store.t[sq.TABLE_CAPTURES][0]
    assert rc == 1 and cap["status"] == "refused" and cap["reason"] == "READBACK_MISMATCH"


def test_eligibility_and_order_at_the_cutoff():
    def cap(cid, started="2026-12-22T03:23:13Z", done="2026-12-22T04:25:00Z", read="2026-12-22T04:30:00Z",
            committed="2026-12-22T04:31:00Z", run="5", pub="2026-12-22T04:25:00Z"):
        return {"capture_id": cid, "status": "complete", "mode": "preflight",
                "source_started_at": started, "source_completed_at": done,
                "read_completed_at": read, "committed_at": committed, "source_run_id": run,
                "publication_updated_at": pub}
    t = "2026-12-21"
    assert sq.eligible(cap("a"), t, CAL)
    assert not sq.eligible(cap("b", started="2026-12-21T19:22:00Z"), t, CAL)       # began before the close
    assert not sq.eligible(cap("c", read="2026-12-22T12:30:00Z"), t, CAL)           # read at the cutoff
    assert not sq.eligible(cap("d", committed="2026-12-22T12:31:00Z"), t, CAL)      # stored after it
    assert not sq.eligible({**cap("e"), "status": "refused"}, t, CAL)
    assert not sq.eligible({**cap("e"), "status": "repeat"}, t, CAL)
    assert not sq.eligible(cap("f"), t, CAL, "trial")                             # another mode
    assert not sq.eligible(cap("g", pub="2026-12-22T03:00:00Z"), t, CAL)            # stamped before its run began
    morning = cap("m", started="2026-12-22T11:14:00Z", done="2026-12-22T12:19:00Z", read="2026-12-22T12:21:00Z",
                  committed="2026-12-22T12:22:00Z", run="6", pub="2026-12-22T12:19:00Z")
    assert sq.choose([cap("a"), morning], t, CAL)["capture_id"] == "m"
    late_morning = {**morning, "read_completed_at": "2026-12-22T12:31:00Z"}
    assert sq.choose([cap("a"), late_morning], t, CAL)["capture_id"] == "a"
    twin = cap("z", read="2026-12-22T05:30:00Z", committed="2026-12-22T05:31:00Z")
    assert sq.choose([cap("a"), twin], t, CAL)["capture_id"] == "z"                  # same source, later read


def test_a_capture_taken_before_the_close_is_never_a_formation_input():
    clock = FakeClock("2026-12-21T20:30:00Z")          # 15:30 New York: the window of the 21st is not open
    store = FakeStore(clock)
    rc, log = run_at(store, good(), clock, "2026-12-21T20:30:00Z")
    assert "no formation window" in log and store.t[sq.TABLE_CAPTURES] == []


def test_late_and_missing_seals():
    clock = FakeClock(EVENING)
    store, source = FakeStore(clock), good()
    run_at(store, source, clock, EVENING)
    rc, log = run_at(store, source, clock, "2026-12-22T14:29:00Z")       # inside the two-minute margin
    seal = store.t[sq.TABLE_SEALS][0]
    assert rc == 1 and seal["status"] == "LATE" and store.t[sq.TABLE_MEMBERS] == []


def test_preflight_does_not_seal_days_before_the_first_read():
    clock = FakeClock(SEAL_AT)
    store = FakeStore(clock)
    rc, log = run_at(store, good(), clock, "2026-12-23T12:40:00Z")       # first ever run, Wednesday morning
    assert store.t[sq.TABLE_SEALS] == []


def test_a_stored_capture_that_no_longer_matches_stops_the_seal():
    clock = FakeClock(EVENING)
    store, source = FakeStore(clock), good()
    run_at(store, source, clock, EVENING)
    store.corrupt_rows = True
    with pytest.raises(sq.IntegrityError):
        run_at(store, source, clock, SEAL_AT)
    assert store.t[sq.TABLE_SEALS] == [] and store.t[sq.TABLE_MEMBERS] == []


def test_membership_that_does_not_read_back_writes_no_seal():
    clock = FakeClock(EVENING)
    store, source = FakeStore(clock), good(40, invest=(1,))
    run_at(store, source, clock, EVENING)
    store.corrupt_members = True
    with pytest.raises(sq.IntegrityError):
        run_at(store, source, clock, SEAL_AT)
    assert store.t[sq.TABLE_SEALS] == []
    # main() turns it into a red run with a plain message
    out = io.StringIO()
    with redirect_stdout(out):
        import os
        os.environ["TFB_SEL_Q4_SEAL"] = "on"
        try:
            assert sq.main(["--write"], store=store, source=source, now_fn=clock) == 1
        finally:
            os.environ.pop("TFB_SEL_Q4_SEAL", None)
    assert "stopped: IntegrityError" in out.getvalue() and store.t[sq.TABLE_SEALS] == []


def test_dry_run_writes_nothing_and_prints_counts_only():
    clock = FakeClock(EVENING)
    store = FakeStore(clock)
    rc, log = run_at(store, good(40, invest=(1, 2)), clock, EVENING, write=False)
    assert rc == 0 and all(v == [] for v in store.t.values()) and "dry-run groups" in log
    assert not re.search(r"QX\d+", log)


# ------------------------------------------------------------------ the run's own write receipt (R2) and audits
def test_a_page_that_is_not_the_runs_written_payload_is_refused():
    clock = FakeClock(EVENING)
    store = FakeStore(clock)
    other = market_payload_evidence(sq.PAGE, HEADER, universe(invest=(9,)))
    src = FakeSource([status_grid(20)], [page(universe())], run={**RUN, "write_receipts": [other]})
    rc, log = run_at(store, src, clock, EVENING)
    assert store.t[sq.TABLE_CAPTURES][0]["reason"] == "PAGE_NOT_THE_PUBLICATION"
    store2 = FakeStore(clock)
    src = FakeSource([status_grid(20)], [page(universe())], run={**RUN, "write_receipts": []})
    run_at(store2, src, clock, EVENING)
    assert store2.t[sq.TABLE_CAPTURES][0]["reason"] == "SOURCE_RECEIPT_MISSING"
    store3 = FakeStore(clock)
    mine = market_payload_evidence(sq.PAGE, HEADER, universe())
    src = FakeSource([status_grid(20)], [page(universe())], run={**RUN, "write_receipts": [other, mine]})
    run_at(store3, src, clock, EVENING)
    cap = store3.t[sq.TABLE_CAPTURES][0]
    assert cap["status"] == "complete"
    assert json.loads(cap["manifest"])["bound_receipt"]["written_payload_sha256"] == cap["page_sha256"]


def test_writers_are_read_from_this_runs_reports_only():
    import zipfile
    receipt = market_payload_evidence(sq.PAGE, HEADER, universe())
    gm = {"sheet_name": sq.PAGE, "status": "success", "end_utc": "2026-12-22T04:10:00Z", "rows_written": 20,
          "write_receipt": receipt}
    report = {"summary": {}, "results": [{"sheet_name": "Market_Leaders", "write_receipt": {}}, gm]}
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("sync_runner_global-markets_market_777001_1.json", json.dumps(report))
        zf.writestr("sync_runner_global-markets_market_777001_2.json", json.dumps(report))     # another attempt
        zf.writestr("sync_runner_global-markets_market_777009_1.json", json.dumps(report))     # another run
        zf.writestr("sync_summary.json", json.dumps(report))                                  # not a runner report
        zf.writestr("sync_execution.log", "not json")
    found = sq.writers_in_zip(buf.getvalue(), "777001", 1, False, "tadawul-sync-logs-777001-global-markets")
    assert [w["source"] for w in found] == ["sync_runner_global-markets_market_777001_1.json"]
    assert found[0]["write_receipt"] == receipt and found[0]["end_utc"] == gm["end_utc"]
    bad = io.BytesIO()
    with zipfile.ZipFile(bad, "w") as zf:
        zf.writestr("sync_runner_global-markets_market_777001_1.json", "{")
    with pytest.raises(sq.Refusal):
        sq.writers_in_zip(bad.getvalue(), "777001", 1, False, "x")


def test_the_final_writer_before_the_stamp_decides():
    pub = sq.publication(status_grid(20))                       # stamped 04:25:00Z
    pg = sq.check_page(page(universe()), pub, T(EVENING))
    good_r = market_payload_evidence(sq.PAGE, HEADER, universe())
    other = market_payload_evidence(sq.PAGE, HEADER, universe(invest=(9,)))

    def w(r, end, status="success", rows=20):
        return {"status": status, "end_utc": end, "rows_written": rows, "write_receipt": r}
    assert sq.final_writer({"writers": [w(other, "2026-12-22T04:00:00Z"), w(good_r, "2026-12-22T04:20:00Z")]},
                           pub, pg)["write_receipt"] is good_r
    # the stamp is whole seconds, written right after the writer ended within the same second
    assert sq.final_writer({"writers": [w(good_r, "2026-12-22T04:25:00.873000+00:00")]}, pub, pg)["write_receipt"] \
        is good_r
    for writers, code in [
        ([w(good_r, "2026-12-22T04:00:00Z"), w(other, "2026-12-22T04:20:00Z")], "PAGE_NOT_THE_PUBLICATION"),
        ([w(good_r, "2026-12-22T04:25:01Z")], "WRITER_AFTER_STAMP"),
        ([w(good_r, "2026-12-22T04:20:00Z"), w(good_r, "2026-12-22T04:20:00Z")], "SOURCE_WRITER_AMBIGUOUS"),
        ([w(good_r, "2026-12-22T04:20:00Z", status="partial")], "SOURCE_WRITER_NOT_SUCCESS"),
        ([w(good_r, "2026-12-22T04:20:00Z", rows=19)], "PAGE_NOT_THE_PUBLICATION"),
        ([w(good_r, "")], "SOURCE_WRITER_TIME"),
        ([], "SOURCE_RECEIPT_MISSING"),
    ]:
        with pytest.raises(sq.Refusal) as e:
            sq.final_writer({"writers": writers}, pub, pg)
        assert e.value.code == code


def test_verify_all_reads_every_seal_back(monkeypatch):
    clock = FakeClock(EVENING)
    store, source = FakeStore(clock), good(40, invest=(1,))
    run_at(store, source, clock, EVENING)
    run_at(store, source, clock, SEAL_AT)
    monkeypatch.setenv("TFB_SEL_Q4_SEAL", "on")
    out = io.StringIO()
    with redirect_stdout(out):
        assert sq.main(["--verify-all"], store=store, source=source, now_fn=clock) == 0
    assert "verify-all: 1 seals" in out.getvalue()
    store.t[sq.TABLE_ROWS][5]["cells_json"] = json.dumps(["x"] * len(HEADER))
    with redirect_stdout(io.StringIO()):
        assert sq.main(["--verify-all"], store=store, source=source, now_fn=clock) == 1


def test_a_late_commit_is_recorded_once_and_the_seal_is_never_rewritten():
    clock = FakeClock(EVENING)
    store, source = FakeStore(clock), good(40, invest=(1,))
    run_at(store, source, clock, EVENING)
    run_at(store, source, clock, SEAL_AT)
    base = f"selq4_seal_{sq._jid('selq4-preflight-2026-12-21')}"
    store.jobs[base] = T("2026-12-22T14:30:00Z")                         # BigQuery says: at the open
    rc, log = run_at(store, source, clock, "2026-12-22T15:00:00Z")
    assert rc == 1 and len(store.t[sq.TABLE_DISCREPANCIES]) == 1 and "LATE_COMMIT" in log
    rc, log = run_at(store, source, clock, "2026-12-22T16:00:00Z")
    assert rc == 0 and len(store.t[sq.TABLE_DISCREPANCIES]) == 1 and len(store.t[sq.TABLE_SEALS]) == 1


# ------------------------------------------------------------------ registration (not in this build) and modes
def test_a_registration_file_stops_the_run_and_writes_nothing(tmp_path):
    path = tmp_path / "registration.json"
    path.write_text(json.dumps({"trial_id": sq.TRIAL_ID, "protocol_sha256": sq.PROTOCOL_SHA256,
                                "registering_pr": 1300}))
    clock = FakeClock(EVENING)
    store = FakeStore(clock)
    with pytest.raises(sq.IntegrityError):
        run_at(store, good(), clock, EVENING, reg_path=path)
    assert all(v == [] for v in store.t.values())


def test_t1_rule_is_ready_for_the_registering_change():
    assert CAL.first_open_after(T("2026-12-21T14:00:00Z")) == "2026-12-21"
    assert len(CAL.formations("2026-12-21")) == 240 and CAL.formations("2026-12-21")[1] == "2026-12-22"


def test_a_seal_takes_only_captures_of_its_own_mode():
    clock = FakeClock(EVENING)
    store, source = FakeStore(clock), good(40, invest=(1,))
    run_at(store, source, clock, EVENING)
    clock.set(SEAL_AT)
    row = sq.seal_day(store, CAL, "2026-12-21", 1, "trial", sq.Clock(clock), True, IDS)
    assert row["status"] == "MISSING" and store.t[sq.TABLE_MEMBERS] == []


# ------------------------------------------------------------------ gate, privacy, workflow
def test_gate_off_reads_nothing(monkeypatch):
    monkeypatch.setenv("TFB_SEL_Q4_SEAL", "off")
    out = io.StringIO()
    with redirect_stdout(out):
        assert sq.main([], store=object(), source=object()) == 0
    assert "off" in out.getvalue()


def test_main_log_carries_no_symbol(monkeypatch):
    monkeypatch.setenv("TFB_SEL_Q4_SEAL", "on")
    clock = FakeClock(EVENING)
    store, source = FakeStore(clock), good(40, invest=(1, 2))
    out = io.StringIO()
    with redirect_stdout(out):
        sq.main(["--write"], store=store, source=source, now_fn=clock)
        clock.set(SEAL_AT)
        sq.main(["--write"], store=store, source=source, now_fn=clock)
    assert "VALID_ACTIVE" in out.getvalue() and not re.search(r"QX\d+", out.getvalue())


def test_workflow_is_off_by_default_and_writes_only_when_asked():
    wf = (ROOT / ".github" / "workflows" / "sel_q4_seal.yml").read_text()
    assert "TFB_SEL_Q4_SEAL: ${{ vars.TFB_SEL_Q4_SEAL || 'off' }}" in wf
    assert "vars.TFB_SEL_Q4_SEAL_WRITE == 'on'" in wf
    assert "🏦 Tadawul Dashboard Advanced Sync" in wf and "cancel-in-progress: false" in wf
    assert re.search(r"permissions:\s*\n\s*contents: read\s*\n\s*actions: read\s*\n\s*\n", wf)
    assert "workflow_dispatch" in wf and "contents: write" not in wf


# ------------------------------------------------------------------ R17: a run the sync's chain job starts
class ChainedSource(FakeSource):
    """The sync run's record as the chain-started sealer sees it while it waits: `states` in order, the last repeated."""

    def __init__(self, *a, states=(), **kw):
        super().__init__(*a, **kw)
        self.states = [dict(RUN, **s) for s in states]
        self.status_reads = 0

    def run_status(self, run_id):
        self.status_reads += 1
        s = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        return {k: s.get(k) for k in ("id", "path", "status", "conclusion", "run_attempt")}


def chained(states, n=20):
    rows = universe(n, (3,))
    return ChainedSource([status_grid(len(rows))], [page(rows)], states=states)


def run_chained(store, source, clock, when, after, slept):
    def sleep(s):
        slept.append(s)
        clock.t = clock.t + dt.timedelta(seconds=s)
    clock.set(when)
    out = io.StringIO()
    with redirect_stdout(out):
        rc = sq.run(store, source, proto=PROTO, clock=sq.Clock(clock), write=True, ids=IDS,
                    registration_path=ROOT / "config" / "sel_q4_lr_01" / "absent.json", after=after, sleep=sleep)
    return rc, out.getvalue()


def test_r17_chained_run_waits_for_its_own_sync_then_captures():
    clock, slept = FakeClock(EVENING), []
    store = FakeStore(clock)
    source = chained([{"status": "in_progress"}, {"status": "in_progress"}, {"status": "completed"}])
    rc, out = run_chained(store, source, clock, EVENING, (RUN_ID, 1), slept)
    assert rc == 0 and slept == [sq.AFTER_RUN_POLL_S] * 2 and source.status_reads == 3
    assert f"upstream sync run {RUN_ID} attempt 1: completed" in out and ": complete - " in out
    assert len(store.t[sq.TABLE_CAPTURES]) == 1


@pytest.mark.parametrize("state,code", [
    ({"run_attempt": 2}, "UPSTREAM_ATTEMPT_SUPERSEDED"),
    ({"path": ".github/workflows/other.yml"}, "UPSTREAM_NOT_THE_SYNC"),
    ({"run_attempt": None}, "UPSTREAM_ATTEMPT_UNKNOWN"),
    ({"run_attempt": True}, "UPSTREAM_ATTEMPT_UNKNOWN"),
])
def test_r17_wrong_upstream_refuses_the_capture_without_reading_the_page(state, code):
    clock, slept = FakeClock(EVENING), []
    store = FakeStore(clock)
    source = chained([dict({"status": "completed"}, **state)])
    rc, out = run_chained(store, source, clock, EVENING, (RUN_ID, 1), slept)
    assert rc == 0 and f"capture: not attempted - {code}" in out
    assert source.reads == 0 and store.t[sq.TABLE_CAPTURES] == [] and slept == []


def test_r17_upstream_still_running_after_the_wait_refuses():
    clock, slept = FakeClock(EVENING), []
    store = FakeStore(clock)
    source = chained([{"status": "in_progress"}])
    rc, out = run_chained(store, source, clock, EVENING, (RUN_ID, 1), slept)
    assert "capture: not attempted - UPSTREAM_NOT_COMPLETE" in out and source.reads == 0
    assert sum(slept) >= sq.AFTER_RUN_WAIT_S and sum(slept) <= sq.AFTER_RUN_WAIT_S + sq.AFTER_RUN_POLL_S


def test_r17_seals_that_are_due_still_run_when_the_capture_is_refused():
    clock = FakeClock(EVENING)
    store, source = FakeStore(clock), good(40, invest=(1, 2))
    rc, _ = run_at(store, source, clock, EVENING)
    assert rc == 0
    slept = []
    refused = chained([{"status": "completed", "run_attempt": 3}])
    rc, out = run_chained(store, refused, clock, SEAL_AT, (RUN_ID, 1), slept)
    assert "UPSTREAM_ATTEMPT_SUPERSEDED" in out and "VALID_ACTIVE" in out


@pytest.mark.parametrize("argv", [["--after-run", "123"], ["--after-attempt", "1"], ["--after-run", "x1", "--after-attempt", "1"],
                                  ["--after-run", "123", "--after-attempt", "0"],
                                  ["--after-run", "123", "--after-attempt", "1", "--verify-all"]])
def test_r17_after_arguments_are_checked(monkeypatch, argv):
    monkeypatch.setenv("TFB_SEL_Q4_SEAL", "on")
    out = io.StringIO()
    with redirect_stdout(out):
        assert sq.main(argv, store=object(), source=object()) == 2
    assert "--after-run and --after-attempt" in out.getvalue()


def test_r17_main_passes_the_upstream_to_the_run(monkeypatch):
    monkeypatch.setenv("TFB_SEL_Q4_SEAL", "on")
    clock = FakeClock(EVENING)
    store = FakeStore(clock)
    source = chained([{"status": "in_progress"}, {"status": "completed"}])
    slept = []
    out = io.StringIO()
    with redirect_stdout(out):
        rc = sq.main(["--write", "--after-run", RUN_ID, "--after-attempt", "1"], store=store, source=source,
                     now_fn=clock, sleep=slept.append)
    assert rc == 0 and slept == [sq.AFTER_RUN_POLL_S] and "attempt 1: completed" in out.getvalue()


def test_r17_workflow_takes_the_chain_inputs_and_the_early_backstop():
    import yaml
    wf_text = (ROOT / ".github" / "workflows" / "sel_q4_seal.yml").read_text()
    wf = yaml.safe_load(wf_text)
    on = wf.get(True) or wf.get("on")
    form = on["workflow_dispatch"]["inputs"]
    assert form["run_id"]["type"] == form["run_attempt"]["type"] == "string"
    assert form["run_id"]["default"] == form["run_attempt"]["default"] == ""
    assert on["schedule"] == [{"cron": "47 10,11,12,13 * * 1-5"}]
    assert 'INPUT_RUN_ID: ${{ github.event.inputs.run_id }}' in wf_text
    assert 'ARGS+=(--after-run "${INPUT_RUN_ID}" --after-attempt "${INPUT_RUN_ATTEMPT}")' in wf_text
    # the inputs reach the shell only through the environment, never as expressions in the script
    script = [s for s in wf["jobs"]["seal"]["steps"] if "sel_q4_seal.py" in str(s.get("run", ""))][0]["run"]
    assert "${{" not in script


def test_r17_10_47_utc_is_before_the_cutoff_in_winter_and_summer():
    cal = sq.Calendar(PROTO)
    for day in ("2027-01-12", "2027-07-13"):      # a winter and a summer session, Tuesday
        t = cal.latest_closed(T(f"{day}T10:47:00Z"))
        assert t is not None and T(f"{day}T10:47:00Z") < cal.cutoff_at(t)
