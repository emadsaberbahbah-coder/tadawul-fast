"""scripts/research_consensus.py 1.0.0 - prospective consensus archiving (catalyst conventions 1.0.0, Q1).

K0  the frozen conventions are pinned by SHA-256
K1  the window: the run's date in New York, --days bounds
K2  an answer is accepted only complete, UTF-8 JSON, the window asked, an earnings list of objects
K3  records: US only, fields as given, numbers as their exact JSON text, malformed and odd records counted
K4  the key never appears in an address, a row, a report or a log
K5  the whole run: snapshot and rows written, read back, the run row last with their digests; a refused answer
    leaves a run row and no snapshot; a read-back that differs leaves no run row; no --write loads nothing
"""
from __future__ import annotations

import base64
import datetime as dt
import gzip
import hashlib
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import research_consensus as rc  # noqa: E402

KEY = "k3y-SECRET-0001"
NOW = dt.datetime(2026, 12, 19, 3, 17, 5, 123456, tzinfo=dt.timezone.utc)   # 22:17 on 18 Dec in New York
START, END = "2026-12-18", "2027-01-08"


def body(records, start=START, end=END, raw=None):
    if raw is not None:
        return raw.encode()
    return json.dumps({"type": "Earnings", "description": "Historical and upcoming Earnings", "from": start,
                       "to": end, "earnings": records}).encode()


def rec(code="ZQA.US", day="2026-12-22", **kw):
    r = {"code": code, "report_date": day, "date": "2026-11-30", "before_after_market": "AfterMarket",
         "currency": "USD", "actual": None, "estimate": 1.29, "difference": None, "percent": None}
    r.update(kw)
    return r


class Resp:
    def __init__(self, status, data, headers=None):
        self.status, self._data = status, data
        self.headers = headers if headers is not None else {"Content-Length": str(len(data))}

    def read(self, n=-1):
        return self._data

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class Opener:
    def __init__(self, *answers):
        self.answers, self.urls = list(answers), []

    def __call__(self, req, timeout):
        self.urls.append(req.full_url)
        a = self.answers.pop(0)
        if isinstance(a, Exception):
            raise a
        return a


class Archive:
    def __init__(self):
        self.loads, self.ensured, self.sql = [], [], []
        self.tamper = None

    def load(self, s, p, d, loc, table, day, rows, run_id, **k):
        self.loads.append((table, [dict(r) for r in rows]))
        return len(rows)

    def query(self, sql):
        self.sql.append(sql)
        run = sql.split("x.consensus_run = '")[1].split("'")[0]
        table = sql.split("`p.d.")[1].split("`")[0]
        out = [{k: (str(v) if isinstance(v, int) and not isinstance(v, bool) else v) for k, v in r.items()}
               for t, rows in self.loads if t == table for r in rows if r["consensus_run"] == run]
        if self.tamper:
            out = self.tamper(table, out)
        return out


def run(monkeypatch, tmp_path, opener, *args, arc=None):
    arc = arc or Archive()
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("TFB_BQ_DATASET", "d")
    monkeypatch.setenv("EODHD_API_KEY", KEY)
    monkeypatch.setenv("TFB_RESEARCH_CONSENSUS", "on")
    monkeypatch.setattr(rc.cs, "query_all", lambda session, project, location, sql, label=None: arc.query(sql))
    monkeypatch.setattr(rc.asd, "ensure_table", lambda *a, **k: arc.ensured.append(a[3]) or False)
    monkeypatch.setattr(rc.asd, "load", arc.load)
    out = tmp_path / "r.json"
    code = rc.main(["--out", str(out), *args], session=object(), opener=opener, sleep=lambda s: None,
                   now_fn=lambda: NOW)
    return code, json.loads(out.read_text()) if out.exists() else None, arc


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def unexpected(*a, **k):
        pytest.fail("unexpected live access")
    monkeypatch.setattr(rc.ams, "make_session", unexpected)
    monkeypatch.setattr(rc.ams, "_default_opener", unexpected)


# --------------------------------------------------------------------------- K0
def test_k0_conventions_pinned(tmp_path):
    assert rc.check_conventions() == rc.CONVENTIONS_SHA256
    bad = tmp_path / "c.json"
    bad.write_bytes(rc.CONVENTIONS_PATH.read_bytes() + b" ")
    with pytest.raises(rc.Stop):
        rc.check_conventions(bad)
    with pytest.raises(rc.Stop):
        rc.check_conventions(tmp_path / "missing.json")


def test_k0_version_pin_and_ci():
    assert rc.__version__ == "1.0.0"
    assert '("research_consensus", "1.0.0", "research consensus")' in (ROOT / "scripts" / "verify_deployment.py").read_text()
    assert "tests/test_research_consensus.py" in (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    wf = (ROOT / ".github" / "workflows" / "research_consensus.yml").read_text()
    assert "TFB_RESEARCH_CONSENSUS: ${{ vars.TFB_RESEARCH_CONSENSUS || 'on' }}" in wf
    assert "contents: read" in wf and "contents: write" not in wf


# --------------------------------------------------------------------------- K1
def test_k1_window_is_the_run_date_in_new_york():
    assert rc.window(NOW, 21) == (START, END)
    assert rc.window(dt.datetime(2026, 12, 19, 5, 0, tzinfo=dt.timezone.utc), 1) == ("2026-12-19", "2026-12-20")
    for bad in (0, 46):
        with pytest.raises(rc.Stop):
            rc.window(NOW, bad)


# --------------------------------------------------------------------------- K2
@pytest.mark.parametrize("answer,reason", [
    (Resp(500, b"oops"), "not a complete HTTP 200"),
    (Resp(200, body([rec()]), {"Content-Length": "9"}), "not a complete HTTP 200"),
    (Resp(200, body([rec()]), {"Content-Range": "bytes 0-9/99"}), "not a complete HTTP 200"),
    (Resp(200, b"\xff\xfe not utf-8"), "not UTF-8 JSON"),
    (Resp(200, body(None, raw='{"from": "2026-12-18", "to": "2027-01-08", "earnings": [}')), "not UTF-8 JSON"),
    (Resp(200, body(None, raw='{"from": "2026-12-18", "to": "2027-01-08", "earnings": [{"estimate": NaN}]}')),
     "not UTF-8 JSON"),
    (Resp(200, body(None, raw='[1, 2]')), "not an object with an earnings list"),
    (Resp(200, body(None, raw='{"from": "2026-12-18", "to": "2027-01-08"}')), "not an object with an earnings list"),
    (Resp(200, body([rec()], start="2026-12-17")), "the answer's window is not the one asked"),
    (Resp(200, body([rec()], end="2027-01-09")), "the answer's window is not the one asked"),
    (Resp(200, body([rec(), "x"])), "a record is not an object"),
])
def test_k2_refusals(monkeypatch, tmp_path, answer, reason):
    code, rep, arc = run(monkeypatch, tmp_path, Opener(answer, answer, answer), "--write")
    assert code == 1 and rep["outcome"] == "refused: " + reason and rep["attempts"] == 3
    assert [t for t, _ in arc.loads] == [rc.TABLE_RUNS]                 # the failure is on record, no snapshot
    row = arc.loads[0][1][0]
    assert row["outcome"] == "refused: " + reason and row["snapshots_rows"] == 0 and row["rows_rows"] == 0
    assert len(json.loads(row["attempts"])) == 3


def test_k2_a_later_attempt_is_kept(monkeypatch, tmp_path):
    good = Resp(200, body([rec()]))
    code, rep, arc = run(monkeypatch, tmp_path, Opener(Resp(503, b""), OSError("reset"), good), "--write")
    assert code == 0 and rep["recorded"] and rep["attempts"] == 3
    run_row = [r for t, rows in arc.loads if t == rc.TABLE_RUNS for r in rows][0]
    assert [a["outcome"] for a in json.loads(run_row["attempts"])] == [
        "not a complete HTTP 200", "not a complete HTTP 200", "accepted"]
    assert json.loads(run_row["attempts"])[0]["http"] == 503 and json.loads(run_row["attempts"])[1]["http"] is None


# --------------------------------------------------------------------------- K3
def test_k3_records_as_given():
    recs = [rec(estimate=1.29), rec("ZQB.US", estimate=-0.07, actual=0.32, difference=0.05, percent=18.5185),
            rec("ZQC.US", estimate=135.47), rec("ZQD.US", estimate=1e-05), rec("ZQE.US", estimate=2),
            rec("ZQF.US", estimate=None, before_after_market=None, currency=None), rec("ZQG.F"), rec("ZQH.V")]
    read = rc.parse_answer(body(recs), START, END)
    rows = {r["code"]: r for r in read["rows"]}
    assert sorted(rows) == ["ZQA.US", "ZQB.US", "ZQC.US", "ZQD.US", "ZQE.US", "ZQF.US"]
    assert [rows[c]["estimate"] for c in ("ZQA.US", "ZQB.US", "ZQC.US", "ZQD.US", "ZQE.US", "ZQF.US")] == [
        "1.29", "-0.07", "135.47", "1e-05", "2", None]
    assert (rows["ZQB.US"]["actual"], rows["ZQB.US"]["difference"], rows["ZQB.US"]["percent"]) == ("0.32", "0.05", "18.5185")
    assert rows["ZQF.US"]["before_after_market"] is None and rows["ZQF.US"]["currency"] is None
    assert rows["ZQA.US"]["fiscal_date"] == "2026-11-30" and rows["ZQA.US"]["ordinal"] == 0
    assert rows["ZQB.US"]["ordinal"] == 1
    c = read["counts"]
    assert (c["records"], c["us"], c["us_with_estimate"], c["report_dates"], c["malformed"]) == (8, 6, 5, 1, 0)


def test_k3_exact_text_survives_what_float_would_change():
    raw = ('{"from": "2026-12-18", "to": "2027-01-08", "earnings": ['
           '{"code": "ZQA.US", "report_date": "2026-12-22", "estimate": 0.1000000000000000055511151231257827, '
           '"actual": 1.10, "difference": -0.0}]}')
    r, = rc.parse_answer(raw.encode(), START, END)["rows"]
    assert (r["estimate"], r["actual"], r["difference"]) == ("0.1000000000000000055511151231257827", "1.10", "-0.0")


@pytest.mark.parametrize("bad,counter", [
    ({"code": None}, "malformed"), ({"code": ""}, "malformed"), ({"code": 123}, "malformed"),
    ({"code": ".US"}, "malformed"), ({"code": " ZQA.US"}, "malformed"),
    ({"report_date": "22/12/2026"}, "malformed"), ({"report_date": None}, "malformed"),
    ({"report_date": 20261222}, "malformed"),
    ({"estimate": "1.29"}, "not_a_number"), ({"estimate": [1.29]}, "not_a_number"),
    ({"currency": 840}, "not_text"), ({"extra_field": 1}, "unknown_fields"),
    ({"report_date": "2027-02-01"}, "outside_window"),
])
def test_k3_odd_records_are_counted(bad, counter):
    read = rc.parse_answer(body([rec(**bad)]), START, END)
    assert read["counts"][counter] == 1
    if counter == "malformed":
        assert read["rows"] == []
    if counter == "not_a_number":
        assert read["rows"][0]["estimate"] is None                     # never a string kept as a number
    if counter == "not_text":
        assert read["rows"][0]["currency"] is None


def test_k3_duplicates_are_kept_and_counted():
    read = rc.parse_answer(body([rec(), rec(estimate=1.3)]), START, END)
    assert read["counts"]["duplicates"] == 1 and [r["ordinal"] for r in read["rows"]] == [0, 1]


def test_k3_an_empty_calendar_is_accepted_and_counted():
    read = rc.parse_answer(body([]), START, END)
    assert read["rows"] == [] and read["counts"]["records"] == 0


# --------------------------------------------------------------------------- K4
def test_k4_the_key_never_leaves(monkeypatch, tmp_path, capsys):
    op = Opener(Resp(200, body([rec()])))
    code, rep, arc = run(monkeypatch, tmp_path, op, "--write")
    assert code == 0 and KEY in op.urls[0]                               # the request carries it ...
    seen = json.dumps([rows for _, rows in arc.loads]) + json.dumps(rep) + capsys.readouterr().out + "".join(arc.sql)
    assert KEY not in seen                                              # ... nothing else does
    snap = [r for t, rows in arc.loads if t == rc.TABLE_SNAPS for r in rows][0]
    assert snap["url"] == rc.CALENDAR_URL + "?fmt=json&from=2026-12-18&to=2027-01-08"


def test_k4_an_error_carrying_the_address_is_not_logged(monkeypatch, tmp_path, capsys):
    class Boom(Exception):
        pass
    err = Boom("https://eodhd.com/api/calendar/earnings?api_token=" + KEY)
    code, rep, arc = run(monkeypatch, tmp_path, Opener(err, err, err), "--write")
    assert code == 1 and KEY not in capsys.readouterr().out and KEY not in json.dumps(arc.loads)


def test_k4_logs_are_counts_only(monkeypatch, tmp_path, capsys):
    run(monkeypatch, tmp_path, Opener(Resp(200, body([rec(), rec("ZQB.US")]))), "--write")
    out = capsys.readouterr().out
    assert "ZQA" not in out and "1.29" not in out


# --------------------------------------------------------------------------- K5
def test_k5_whole_run(monkeypatch, tmp_path):
    data = body([rec(), rec("ZQB.US", estimate=-0.07), rec("ZQG.F")])
    code, rep, arc = run(monkeypatch, tmp_path, Opener(Resp(200, data)), "--write")
    assert code == 0 and rep["recorded"] and rep["consensus_run"].startswith("rc-20261219T031705Z-")
    assert [t for t, _ in arc.loads] == [rc.TABLE_SNAPS, rc.TABLE_ROWS, rc.TABLE_RUNS]      # the run row last
    assert arc.ensured == [rc.TABLE_SNAPS, rc.TABLE_ROWS, rc.TABLE_RUNS]
    snap = arc.loads[0][1][0]
    assert snap["body_sha256"] == hashlib.sha256(data).hexdigest() and snap["body_bytes"] == len(data)
    assert gzip.decompress(base64.b64decode(snap["body_gz_b64"])) == data
    assert (snap["records"], snap["records_us"], snap["http"]) == (3, 2, 200)
    assert snap["retrieved_at"] == "2026-12-19T03:17:05.123456Z"
    rows = arc.loads[1][1]
    assert [(r["code"], r["estimate"], r["body_sha256"]) for r in rows] == [
        ("ZQA.US", "1.29", snap["body_sha256"]), ("ZQB.US", "-0.07", snap["body_sha256"])]
    row = arc.loads[2][1][0]
    assert row["outcome"] == "recorded" and (row["snapshots_rows"], row["rows_rows"]) == (1, 2)
    assert row["snapshots_sha256"] == rc.rows_digest([snap], rc.SNAP_FIELDS)
    assert row["rows_sha256"] == rc.rows_digest(rows, rc.ROW_FIELDS)
    assert row["conventions_sha256"] == rc.CONVENTIONS_SHA256 and row["report_sha256"] == rc.sha_text(row["report"])
    assert (row["window_from"], row["window_to"]) == (START, END)


def test_k5_packing_is_deterministic():
    assert rc.gz_b64(b"abc" * 1000) == rc.gz_b64(b"abc" * 1000)


@pytest.mark.parametrize("table,fault", [
    (rc.TABLE_SNAPS, "missing"), (rc.TABLE_SNAPS, "changed"), (rc.TABLE_SNAPS, "bytes"),
    (rc.TABLE_ROWS, "missing"), (rc.TABLE_ROWS, "changed"), (rc.TABLE_ROWS, "extra"),
    (rc.TABLE_RUNS, "changed"), (rc.TABLE_RUNS, "extra"),
])
def test_k5_a_read_back_that_differs(monkeypatch, tmp_path, table, fault):
    arc = Archive()

    def tamper(t, rows):
        if t != table or not rows:
            return rows
        if fault == "missing":
            return rows[1:]
        if fault == "extra":
            return rows + [dict(rows[0])]
        if fault == "bytes":
            return [dict(rows[0], body_gz_b64=rc.gz_b64(b"other bytes"))]
        key = {rc.TABLE_SNAPS: "records_us", rc.TABLE_ROWS: "estimate", rc.TABLE_RUNS: "rows_rows"}[table]
        return [dict(rows[0], **{key: "9"})] + rows[1:]
    arc.tamper = tamper
    code, rep, arc = run(monkeypatch, tmp_path, Opener(Resp(200, body([rec(), rec("ZQB.US")]))), "--write", arc=arc)
    assert code == 1 and not rep["recorded"]
    if table != rc.TABLE_RUNS:
        assert rc.TABLE_RUNS not in [t for t, _ in arc.loads]


def test_k5_bytes_whose_digest_column_disagrees(monkeypatch, tmp_path):
    # review of f414424d, R3: the bytes are unpacked from the single checked read, so the fault is injected there
    arc = Archive()
    arc.tamper = lambda t, rows: [dict(r, body_sha256="0" * 64) for r in rows] \
        if t == rc.TABLE_SNAPS and rows and len(arc.sql) == 1 else rows
    code, _, arc = run(monkeypatch, tmp_path, Opener(Resp(200, body([rec()]))), "--write", arc=arc)
    assert code == 1 and rc.TABLE_RUNS not in [t for t, _ in arc.loads]


def test_k5_without_write_nothing_is_loaded(monkeypatch, tmp_path):
    code, rep, arc = run(monkeypatch, tmp_path, Opener(Resp(200, body([rec()]))))
    assert code == 0 and not rep["recorded"] and arc.loads == [] and arc.ensured == []


def test_k5_off_reads_nothing(monkeypatch, tmp_path):
    monkeypatch.setenv("TFB_RESEARCH_CONSENSUS", "off")
    out = tmp_path / "r.json"
    assert rc.main(["--out", str(out)], session=object(), opener=Opener(), now_fn=lambda: NOW) == 0
    assert not out.exists()


def test_k5_no_key_stops(monkeypatch, tmp_path):
    monkeypatch.delenv("EODHD_API_KEY", raising=False)
    monkeypatch.setenv("TFB_RESEARCH_CONSENSUS", "on")
    assert rc.main(["--out", str(tmp_path / "r.json")], session=object(), opener=Opener(), now_fn=lambda: NOW) == 1


def test_k5_the_read_back_selects_only_its_run():
    with pytest.raises(rc.Stop):
        rc.sql_readback("p", "d", rc.TABLE_RUNS, "rc-x' OR TRUE --", rc.RUN_FIELDS)
    sql = rc.sql_readback("p", "d", rc.TABLE_SNAPS, "rc-20261219T031705Z-0123abcd", rc.SNAP_FIELDS)
    assert "WHERE x.consensus_run = 'rc-20261219T031705Z-0123abcd'" in sql
    assert "FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', x.retrieved_at, 'UTC')" in sql
    assert "CAST(x.window_from AS STRING)" in sql


# --------------------------------------------------------------------------- K6 (review of f414424d)
@pytest.mark.parametrize("headers,ok", [
    ({"Transfer-Encoding": "chunked"}, False),                         # 1.0.0: Content-Length only (review 20d99556)
    ({"Transfer-Encoding": "chunked", "Content-Length": "5"}, False),  # two framings: ambiguous
    ({"Transfer-Encoding": "gzip, chunked"}, False),
    ({"Transfer-Encoding": "identity", "Content-Length": None}, False),
    ({}, False),                                                        # no framing at all
])
def test_k6_framing(headers, ok):
    data = body([rec()])
    headers = {k: (str(len(data)) if v is None else v) for k, v in headers.items()}      # None: the true length
    got = rc.fetch(rc.public_url(START, END), Opener(Resp(200, data, headers)), lambda: NOW)
    assert got["ok"] is ok


def test_k6_two_lengths_are_refused():
    class Twice(dict):
        def items(self):
            n = str(len(body([rec()])))
            return [("Content-Length", n), ("Content-Length", n)]
    got = rc.fetch(rc.public_url(START, END), Opener(Resp(200, body([rec()]), Twice())), lambda: NOW)
    assert not got["ok"]


def test_k6_a_cut_stream_is_refused():
    from http.client import IncompleteRead

    class Cut(Resp):
        def read(self, n=-1):
            raise IncompleteRead(self._data[:10])
    got = rc.fetch(rc.public_url(START, END), Opener(Cut(200, body([rec()]), {"Transfer-Encoding": "chunked"})),
                   lambda: NOW)
    assert not got["ok"] and got["body"] == b""


@pytest.mark.parametrize("form", ["raw", "quoted", "parameter", "escaped_key"])
def test_k6_the_credential_in_any_form_is_refused(form):
    import urllib.parse
    if form == "raw":
        data = body([rec(currency=KEY)])
    elif form == "quoted":                                            # a key with characters a URL encodes
        special = "k+y/0=="
        data = body([rec(currency=urllib.parse.quote(special, safe=""))])
        assert special.encode() not in data and rc.carries_secret(data, special, rc.decode(data)[0])
        data = body([rec(currency=urllib.parse.quote(KEY, safe=""))])
    elif form == "parameter":
        data = body([rec(currency="see ?API_TOKEN=masked")])
    else:
        data = body([dict(rec(), **{KEY: 1})]).replace(KEY.encode(), ("\\u%04x" % ord(KEY[0]) + KEY[1:]).encode())
        assert KEY.encode() not in data
    assert rc.carries_secret(data, KEY, rc.decode(data)[0])
    assert not rc.carries_secret(body([rec()]), KEY, rc.decode(body([rec()]))[0])


def test_k6_digest_keeps_null_apart_from_empty_and_requires_every_field():
    a = rc.rows_digest([{"x": None}], ("x",))
    assert a != rc.rows_digest([{"x": ""}], ("x",)) and a == rc.rows_digest([{"x": None}], ("x",))
    assert rc.rows_digest([{"x": 7}], ("x",)) == rc.rows_digest([{"x": "7"}], ("x",))     # a REST number
    with pytest.raises(rc.Stop):
        rc.rows_digest([{}], ("x",))
