"""scripts/plan_ledger_backup_verify.py 1.0.0: one pinned workbook backup is read, nothing is written, and the log
holds counts and digests only. Every symbol, price and label here is invented."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts import paper_book as PB  # noqa: E402
from scripts import plan_ledger_backup_verify as V  # noqa: E402
from scripts import plan_publication as PP  # noqa: E402

H = V.LEDGER_HEADINGS
COL = {n: i for i, n in enumerate(H)}
FILE_ID = "invented-object-id-0001"
BYTES = b"not a workbook: forty-two invented bytes.."
NAME = "MONTHLY_Invented_2027-01.xlsx"
TRIAL = "[observe] trial 15: 22 share(s), limit 50.50, stop 46"


def pin(**over):
    p = {"version": 1, "name": NAME, "file_id_sha256": hashlib.sha256(FILE_ID.encode()).hexdigest(),
         "size": len(BYTES), "created_time": "2027-01-01T03:52:54.924Z", "modified_time": "2027-01-01T03:52:54.924Z",
         "sha256_prefix": hashlib.sha256(BYTES).hexdigest()[:16],
         "ledger": {"tab": "_Daily_Plan", "headings": list(H), "coverage": {"first": "2026-12-08", "last": "2026-12-10", "plan_dates": 3},
                    "required_day": {"plan_date": "2026-12-08", "rows": 3, "picks": 1}},
         "evidence": {"plan_table_snapshot": "2026-12-10", "receipt_sessions": ["2026-12-08", "2026-12-10"]}}
    p.update(over)
    return p


def meta(**over):
    m = {"id": FILE_ID, "name": NAME, "size": str(len(BYTES)), "createdTime": "2027-01-01T03:52:54.924Z",
         "modifiedTime": "2027-01-01T03:52:54.924Z", "md5Checksum": hashlib.md5(BYTES).hexdigest(),  # noqa: S324
         "sha256Checksum": hashlib.sha256(BYTES).hexdigest(), "version": "7", "headRevisionId": "rev-invented"}
    m.update(over)
    return m


def row(day, kind, rank, symbol, entry, qty=None, stop=None, labels="", status="", score=81.5, waiting=""):
    r = [None] * len(H)
    r[COL["Plan Date"]], r[COL["Cut At (Riyadh)"]], r[COL["Source Render"]], r[COL["Cut Quality"]] = day, day + " 07:34", day + " 07:31", "VERIFIED"
    r[COL["Kind"]], r[COL["Rank"]], r[COL["Symbol"]], r[COL["Name"]], r[COL["Ccy"]] = kind, rank, symbol, "Fictional " + symbol, "USD"
    r[COL["Entry"]], r[COL["Qty"]], r[COL["Stop"]], r[COL["Score"]], r[COL["ROI 12M %"]] = entry, qty, stop, score, 0.1 + 0.2
    r[COL["Labels"]], r[COL["Waiting For"]], r[COL["Status"]] = labels or None, waiting or None, status or None
    if kind == "PICK":
        r[COL["Zone Low"]], r[COL["Zone High"]] = entry - 0.5, entry + 0.25
    return r


def ledger():
    return [row("2026-12-08", "PICK", 1, "ZZA.XX", 12.5, 40, 11.0, labels="evidence rule PASS \u00b7 " + TRIAL, status="EXECUTED"),
            row("2026-12-08", "PIPELINE", 2, "ZZB.XX", 7.25, waiting="confirmation 2/3"),
            row("2026-12-08", "PIPELINE", 3, "ZZC.XX", 101.0),
            row("2026-12-09", "PIPELINE", 1, "ZZA.XX", 12.75),
            row("2026-12-10", "DIAGNOSTIC", 1, "ZZD.XX", 55.0, labels="technical day"),
            row("2026-12-10", "PIPELINE", 2, "ZZE.XX", 9.0)]


def table(rows):
    """One snapshot of the plan table as BigQuery answers: every value a string or None, the labels as a digest."""
    out = []
    for r in PB.parse_ledger([list(H)] + [list(x) for x in rows]):
        e = {"d": r["plan_date"], "kind": r["kind"], "symbol": r["symbol"], "n": "1", "cut_at": r["cut_at"], "cut_quality": r["cut_quality"], "ccy": r["ccy"],
             "labels": hashlib.sha256((r["labels"] or "").encode("utf-8")).hexdigest()}
        for f in V.PLAN_NUMBERS:
            e[f] = None if r[f] is None else repr(float(r[f])) if f not in ("rank", "qty") else str(int(r[f]))
        out.append(e)
    return out


def receipt(rows, day, **over):
    """A sealed receipt as the second SELECT answers: the day's rows as the workbook showed them at the cut, the later columns blank."""
    shown = [["" if c is None else ("0.3" if c == 0.1 + 0.2 else V.text_of(c)) for c in r[:PP.COLUMNS]] for r in rows if r[0] == day]
    r = {"session": day, "whole": "true", "seals": "2", "plan_date": day, "state": "cut",
         "original": json.dumps(PP.original(list(H[:PP.COLUMNS]), shown), ensure_ascii=False)}
    r.update(over)
    return r


class Resp:
    def __init__(self, status=200, body=None, data=b""):
        self.status_code, self._body, self._data = status, body, data

    def json(self):
        return self._body

    def iter_content(self, n):
        for i in range(0, len(self._data), 7):
            yield self._data[i:i + 7]


class Drive:
    """A store that answers two GETs and records every call."""

    def __init__(self, files, data=BYTES, list_status=200, get_status=200):
        self.files, self.data, self.list_status, self.get_status, self.calls = files, data, list_status, get_status, []

    def get(self, url, **kw):
        self.calls.append(("GET", url, kw.get("params")))
        if (kw.get("params") or {}).get("alt") == "media":
            return Resp(self.get_status, data=self.data)
        return Resp(self.list_status, body={"files": self.files})

    def post(self, *a, **k):
        self.calls.append(("POST",))
        raise AssertionError("a write reached the store")

    put = patch = delete = request = post


# ---------------------------------------------------------------------------------------------------------------- pin
def test_v01_the_headings_are_the_daily_plans_own_29_and_the_cut_columns_its_24():
    from scripts import daily_plan
    assert list(H) == list(daily_plan.LEDGER_HEADERS) and len(H) == 29 and V.load_pin()["ledger"]["tab"] == daily_plan.LEDGER_TAB
    assert H[:28] == tuple(PB.LEDGER_HEADERS) and PP.COLUMNS == 28 and daily_plan.MAX_LEDGER_ROWS < V.MAX_ROWS
    assert len(V.CUT_COLUMNS) == 24 and set(H) - set(V.CUT_COLUMNS) == set(PP.MUTABLE) | {daily_plan.FILLED_COL}
    assert {"Score", "ROI 12M %", "Waiting For", "Source Render", "TP1", "TP2", "Alloc SAR", "Risk SAR", "Name", "Market", "Sector", "Labels"} <= set(V.CUT_COLUMNS)


def test_v02_the_repository_pin_is_whole_and_names_no_object_id():
    p = V.load_pin()
    text = (ROOT / V.PIN_PATH).read_text(encoding="utf-8")
    assert p["size"] == 88438278 and p["sha256_prefix"] == "3a832ccccb138a59" and p["created_time"] == p["modified_time"] == "2027-01-01T03:52:54.924Z"
    assert p["ledger"]["required_day"] == {"plan_date": "2026-12-08", "rows": 20, "picks": 1}
    assert p["ledger"]["coverage"] == {"first": "2026-12-01", "last": "2026-12-31", "plan_dates": 31}            # the 30 days kept, and the day itself
    assert re.fullmatch(r"[0-9a-f]{64}", p["file_id_sha256"]) and "drive.google" not in text and '"id"' not in text
    assert p["evidence"]["plan_table_snapshot"] == "2026-12-31" < p["created_time"][:10]           # the snapshot was taken before the backup
    assert p["evidence"]["receipt_sessions"] == ["2026-12-24", "2026-12-28", "2026-12-29", "2026-12-30", "2026-12-31"]
    assert not {"sha256", "md5", "store_version", "head_revision_sha256"} & set(p)                 # not known until the first read


@pytest.mark.parametrize("change", [
    lambda p: p.pop("size"), lambda p: p.pop("evidence"), lambda p: p["ledger"].update(headings=list(H[:-1])), lambda p: p["ledger"].update(required_day={}),
    lambda p: p["ledger"].pop("coverage"), lambda p: p["ledger"]["coverage"].update(first="2026-12-09"), lambda p: p["ledger"]["coverage"].update(plan_dates=0),
    lambda p: p["ledger"]["coverage"].update(last="soon"),
    lambda p: p.update(sha256_prefix="3a83"), lambda p: p.update(sha256_prefix="zz832ccccb138a59"), lambda p: p.update(file_id_sha256="abc"), lambda p: p.update(size=0),
    lambda p: p["evidence"].update(plan_table_snapshot="31 Dec"), lambda p: p["evidence"].update(receipt_sessions=[]),
    lambda p: p["evidence"].update(receipt_sessions=["2026-12-08", "2026-12-08"]), lambda p: p["evidence"].update(receipt_sessions=["x' OR '1'='1"]),
    lambda p: p.update(sha256="0" * 64), lambda p: p.update(sha256="abc"), lambda p: p.update(md5="abc"), lambda p: p.update(head_revision_sha256="abc"),
    lambda p: p.update(modified_time="")])
def test_v03_a_pin_that_is_not_whole_is_refused(tmp_path, change):
    p = pin()
    change(p)
    f = tmp_path / "pin.json"
    f.write_text(json.dumps(p), encoding="utf-8")
    with pytest.raises(ValueError):
        V.load_pin(f)


def test_v03b_a_pin_may_name_the_full_digests_once_they_are_known(tmp_path):
    p = pin(sha256=hashlib.sha256(BYTES).hexdigest(), md5=hashlib.md5(BYTES).hexdigest(), store_version="7",  # noqa: S324
            head_revision_sha256=hashlib.sha256(b"rev-invented").hexdigest())
    f = tmp_path / "pin.json"
    f.write_text(json.dumps(p), encoding="utf-8")
    q = V.load_pin(f)
    assert V.identity_faults(meta(), q) == [] and V.content_faults(len(BYTES), q["sha256"], q["md5"], meta(), q) == []
    assert V.identity_faults(meta(version="8"), q) == ["the store's version is not the pinned one"]
    assert V.identity_faults(meta(headRevisionId="another"), q) == ["the head revision is not the pinned one"]
    other = q["sha256"][:16] + "f" * 48                                                            # the pinned prefix, another file
    assert V.content_faults(len(BYTES), other, q["md5"], meta(sha256Checksum=None), q) == ["the SHA-256 of the bytes read is not the pinned one"]
    assert V.content_faults(len(BYTES), q["sha256"], "0" * 32, meta(md5Checksum=None), q) == ["the MD5 of the bytes read is not the pinned one"]


# -------------------------------------------------------------------------------------------------------------- store
def test_v04_only_get_can_be_called():
    d = Drive([meta()])
    ro = V.ReadOnlySession(d)
    assert ro.get("u", params={"q": "x"}).status_code == 200
    for name in ("post", "put", "patch", "delete", "request", "send", "mount", "head", "options"):
        with pytest.raises(PermissionError):
            getattr(ro, name)
    assert d.calls == [("GET", "u", {"q": "x"})]


def test_v05_exactly_one_file_of_the_pinned_name():
    assert V.find_backup(Drive([meta()]), NAME)["id"] == FILE_ID
    d = Drive([meta(), meta(name="another.xlsx")])
    assert V.find_backup(d, NAME)["id"] == FILE_ID
    assert d.calls[0][2]["q"] == "name='%s' and trashed=false" % NAME and d.calls[0][2]["pageSize"] == 10
    for files, status in (([], 200), ([meta(), meta()], 200), ([meta()], 403)):
        with pytest.raises(V.Unreadable):
            V.find_backup(Drive(files, list_status=status), NAME)
    d = Drive([])
    with pytest.raises(V.Unreadable):
        V.find_backup(d, "it's.xlsx")
    assert d.calls[0][2]["q"] == "name='it\\'s.xlsx' and trashed=false"


def test_v06_the_object_is_the_pinned_one_and_unchanged():
    assert V.identity_faults(meta(), pin()) == []
    assert len(V.identity_faults(meta(id="another-object"), pin())) == 1
    assert len(V.identity_faults(meta(size="41"), pin())) == 1
    assert len(V.identity_faults(meta(createdTime="2027-01-01T03:52:54.925Z"), pin())) == 2        # made at another time, so changed too
    assert V.identity_faults(meta(modifiedTime="2027-01-02T00:00:00.000Z"), pin()) == ["the file was changed after it was made"]
    assert len(V.identity_faults(meta(sha256Checksum="0" * 64), pin())) == 1
    assert V.identity_faults(meta(sha256Checksum=None, md5Checksum=None, version=None, headRevisionId=None), pin()) == []   # a store that gives less


def test_v07_the_bytes_are_read_once_and_are_the_pinned_bytes(tmp_path):
    d = Drive([meta()])
    size, sha256, md5 = V.download(d, FILE_ID, tmp_path / "f.bin")
    assert (size, sha256, md5) == (len(BYTES), hashlib.sha256(BYTES).hexdigest(), hashlib.md5(BYTES).hexdigest())  # noqa: S324
    assert (tmp_path / "f.bin").read_bytes() == BYTES and len(d.calls) == 1 and d.calls[0][2]["alt"] == "media"
    assert V.content_faults(size, sha256, md5, meta(), pin()) == []
    assert len(V.content_faults(size + 1, sha256, md5, meta(), pin())) == 1
    assert len(V.content_faults(size, "f" * 64, md5, meta(), pin())) == 2                          # not the pin's, not the store's
    assert len(V.content_faults(size, sha256, "0" * 32, meta(), pin())) == 1
    assert V.content_faults(size, sha256, md5, meta(sha256Checksum=None, md5Checksum=None), pin()) == []
    with pytest.raises(V.Unreadable):
        V.download(Drive([meta()], get_status=404), FILE_ID, tmp_path / "g.bin")


# ------------------------------------------------------------------------------------------------------------- ledger
def test_v08_cells_and_numbers_read_the_same_whatever_their_type():
    assert V.text_of(None) == "" and V.text_of(3.0) == "3" and V.text_of(3.25) == "3.25" and V.text_of(" a ") == "a" and V.text_of(True) == "TRUE"
    assert V.text_of(dt.datetime(2026, 12, 8, 7, 34)) == "2026-12-08 07:34" and V.text_of(dt.date(2026, 12, 8)) == "2026-12-08"
    assert V.number_of("12.5") == 12.5 and V.number_of("1.0E-5") == 1e-05 and V.number_of("") is None and V.number_of(None) is None and V.number_of("n/a") is None
    assert V.same_number(12.5, "12.5") and V.same_number(40, "40") and V.same_number(None, None) and V.same_number(0.1 + 0.2, "0.3")
    assert not V.same_number(None, "0") and not V.same_number(0, None) and not V.same_number(12.5, "12.51") and not V.same_number(40, "41")
    assert V.same_number(12.345678901234, "12.3456789") and not V.same_number(12.345678901234, "12.34568")   # ten digits shown are the same number; six are not
    assert not V.same_number(1234567, "1234568") and V.same_number(0.00001234, "0.00001234")


def test_v09_the_tabs_shape_is_the_ledgers_or_the_fault_counts_what_is_not():
    seen = {"tabs": 2, "state": "hidden", "after_gap": 0, "beyond": 0, "over": 0}
    faults, c = V.ledger_faults(H, ledger(), seen)
    assert faults == [] and (c["rows"], c["days"], c["first"], c["last"], c["picks"], c["pipeline"], c["other"]) == (6, 3, "2026-12-08", "2026-12-10", 1, 4, 1)
    assert c["filled"][COL["Plan Date"]] == 6 and c["filled"][COL["Qty"]] == 1 and c["filled"][COL["Labels"]] == 2 and c["filled"][COL["Filled"]] == 0
    assert V.ledger_faults(H[:-1], ledger(), seen)[0] == ["the tab has 28 heading(s) and they are not the ledger's 29"]
    assert V.ledger_faults(H, ledger(), dict(seen, after_gap=2))[0] == ["2 row(s) stand after an empty row"]
    assert V.ledger_faults(H, ledger(), dict(seen, beyond=1))[0] == ["1 row(s) hold a value beyond the 29 columns"]
    assert V.ledger_faults(H, ledger(), dict(seen, over=3))[0] == ["3 row(s) stand beyond the 2100 a ledger can hold"]
    for cell in ("Plan Date", "Cut At (Riyadh)", "Kind", "Symbol"):
        bad = ledger()
        bad[2][COL[cell]] = None
        assert V.ledger_faults(H, bad, seen)[0] == ["1 row(s) lack a plan date, a cut time, a kind or a symbol"]
    assert V.ledger_faults(H, [], seen)[0] == ["the ledger holds no row"]
    assert V.ledger_digest(ledger()) == V.ledger_digest(ledger()) != V.ledger_digest(ledger()[:-1])
    cover = {"first": "2026-12-08", "last": "2026-12-10", "plan_dates": 3}
    assert V.coverage_faults(c, cover) == []
    assert V.coverage_faults(V.ledger_faults(H, ledger()[:4], seen)[1], cover) == ["the ledger runs from 2026-12-08 to 2026-12-09 over 2 plan date(s); 2026-12-08 to 2026-12-10 over 3 are needed"]
    assert V.coverage_faults(V.ledger_faults(H, [r for r in ledger() if r[0] != "2026-12-09"], seen)[1], cover)[0].startswith("the ledger runs from 2026-12-08 to 2026-12-10 over 2 plan date(s)")
    assert V.coverage_faults(V.ledger_faults(H, [], seen)[1], cover)[0].startswith("the ledger runs from no day to no day over 0 plan date(s)")


def test_v10_the_pinned_day_is_counted_as_the_plan_table_counts():
    plan = V.plan_rows(H, ledger())
    assert len(plan) == 5 and {r["kind"] for r in plan} == {"PICK", "PIPELINE"}                   # the diagnostic row is no row of the plan table
    assert V.day_faults(plan, {"plan_date": "2026-12-08", "rows": 3, "picks": 1}) == ([], (3, 1))
    assert V.day_faults(plan, {"plan_date": "2026-12-08", "rows": 20, "picks": 1})[0] == ["the pinned day holds 3 row(s) and 1 pick(s); 20 and 1 are needed"]
    odd = ledger() + [row("2026-12-08", "PIPELINE", 4, "not a symbol", 1.0), row("2026-12-08", "DIAGNOSTIC", 5, "ZZF.XX", 2.0)]
    assert V.day_faults(V.plan_rows(H, odd), {"plan_date": "2026-12-08", "rows": 3, "picks": 1})[0] == []
    assert V.plan_rows(H[:-2], ledger()) == []                                                     # not the ledger's header: no row


# --------------------------------------------------------------------------------------------------------- plan table
def test_v11_the_backup_holds_the_plan_tables_rows_and_cut_fields():
    rows = ledger()
    faults, c = V.plan_table_faults(V.plan_rows(H, rows), table(rows))
    assert faults == [] and (c["mine"], c["theirs"], c["matched"], c["days"]) == (5, 5, 5, 3) and not any(c["differ"].values())
    later = ledger()
    later[0][COL["Status"]], later[0][COL["Status Reason"]], later[0][COL["Last Price"]], later[0][COL["Filled"]] = "STOPPED", "a later run", 10.0, "a note"
    assert V.plan_table_faults(V.plan_rows(H, later), table(rows))[0] == []                        # what a later run writes is not compared


def test_v12_every_difference_from_the_plan_table_is_a_fault_that_names_no_share():
    rows = ledger()
    plan, ev = V.plan_rows(H, rows), table(rows)
    less = [e for e in ev if e["symbol"] != "ZZB.XX"]
    assert V.plan_table_faults(plan, less)[0] == ["the rows of 1 plan date(s) are not the plan table's (1 only in the backup, 0 only in the table)"]
    more = ev + [dict(ev[0], symbol="ZZG.XX", d="2026-12-07")]
    assert V.plan_table_faults(plan, more)[0] == ["the rows of 1 plan date(s) are not the plan table's (0 only in the backup, 1 only in the table)"]
    seen = []
    for field, value in (("cut_at", "2026-12-08 08:34"), ("cut_quality", "UNVERIFIED"), ("ccy", "SAR"), ("rank", "9"), ("entry", "12.6"), ("zone_low", "11.9"),
                         ("zone_high", None), ("qty", "41"), ("stop", "10"), ("labels", hashlib.sha256(b"another label").hexdigest())):
        moved = [dict(e, **{field: value}) if (e["d"], e["kind"]) == ("2026-12-08", "PICK") else e for e in ev]
        got = V.plan_table_faults(plan, moved)[0]
        assert got == ["cut fields differ from the plan table: %s 1" % field], field
        seen += got
    twice = rows + [row("2026-12-08", "PICK", 1, "ZZA.XX", 12.5, 40, 11.0)]
    assert "1 plan date-kind-name key(s) stand twice in the backup" in V.plan_table_faults(V.plan_rows(H, twice), ev)[0]
    assert "1 plan date-kind-name key(s) stand twice in the plan table's snapshot" in V.plan_table_faults(plan, [dict(ev[0], n="2")] + ev[1:])[0]
    assert "1 plan date-kind-name key(s) stand twice in the plan table's snapshot" in V.plan_table_faults(plan, ev + [ev[0]])[0]
    assert V.plan_table_faults(plan, [])[0] == ["the plan table holds no row in the pinned snapshot"]
    for f in seen + V.plan_table_faults(plan, less)[0] + V.plan_table_faults(plan, more)[0]:
        assert "ZZ" not in f and "12.5" not in f and "trial" not in f


# ----------------------------------------------------------------------------------------------------------- receipts
def test_v13_the_backups_rows_are_the_rows_the_receipts_froze_at_the_cut():
    rows = ledger()
    sessions = ["2026-12-08", "2026-12-10"]
    faults, c = V.receipt_faults(rows, [receipt(rows, d) for d in sessions], sessions)
    assert faults == [] and c == {"sessions": 2, "rows": 5, "columns": 24, "differ": {}}           # the diagnostic row is a row of its day here
    later = ledger()
    later[0][COL["Status"]], later[0][COL["Status Reason"]], later[0][COL["Last Price"]], later[0][COL["Status At (Riyadh)"]], later[0][COL["Filled"]] = "X", "y", 1.5, "z", "n"
    assert V.receipt_faults(later, [receipt(rows, d) for d in sessions], sessions)[0] == []        # what a later run writes is not compared
    shown = json.loads(receipt(rows, "2026-12-08")["original"])["rows"][0]
    assert shown[COL["ROI 12M %"]] == "0.3" and shown[COL["Status"]] == "" and TRIAL in shown[COL["Labels"]]   # ten digits shown; a later column blank


def test_v14_every_difference_from_a_receipt_is_a_fault_that_names_no_share():
    rows = ledger()
    one = ["2026-12-08"]
    good = receipt(rows, "2026-12-08")
    for name in V.CUT_COLUMNS:
        moved = json.loads(good["original"])
        moved["rows"][1][COL[name]] = "another value"
        assert V.receipt_faults(rows, [dict(good, original=json.dumps(moved))], one)[0] == ["cells differ from the receipts: %s 1" % name], name
    swapped = json.loads(good["original"])
    swapped["rows"][1], swapped["rows"][2] = swapped["rows"][2], swapped["rows"][1]
    assert V.receipt_faults(rows, [dict(good, original=json.dumps(swapped))], one)[0][0].startswith("cells differ from the receipts: Rank 2, Symbol 2, Name 2")
    short = json.loads(good["original"])
    short["rows"].pop()
    cases = [([], "session 2026-12-08: 0 receipt(s), 0 whole and sealed; every one must be"),
             ([dict(good, whole="false")], "session 2026-12-08: 1 receipt(s), 0 whole and sealed; every one must be"),
             ([dict(good, seals="0")], "session 2026-12-08: 1 receipt(s), 0 whole and sealed; every one must be"),
             ([good, dict(good, seals="0")], "session 2026-12-08: 2 receipt(s), 1 whole and sealed; every one must be"),
             ([dict(good, plan_date="2026-12-09")], "session 2026-12-08: its receipt holds no rows of a cut of that day"),
             ([dict(good, state="empty")], "session 2026-12-08: its receipt holds no rows of a cut of that day"),
             ([dict(good, original=None)], "session 2026-12-08: its receipt holds no rows of a cut of that day"),
             ([dict(good, original="{not json")], "session 2026-12-08: its receipt holds no rows of a cut of that day"),
             ([dict(good, original=json.dumps({"header": list(H[:27]), "rows": [[""] * 27]}))], "session 2026-12-08: its receipt's columns are not the ledger's 28"),
             ([dict(good, original=json.dumps(short))], "session 2026-12-08: the backup holds 3 row(s) of the day and the receipt 2")]
    for receipts, fault in cases:
        assert V.receipt_faults(rows, receipts, one)[0] == [fault], fault
    assert V.receipt_faults(rows, [good, good], one)[0] == []                                      # two receipts of a day that say the same
    assert V.receipt_faults(rows, [receipt(rows, "2026-12-10")], ["2026-12-08", "2026-12-10"])[1]["sessions"] == 1
    for receipts, _fault in cases:
        for f in V.receipt_faults(rows, receipts, one)[0]:
            assert "ZZ" not in f and "trial" not in f and "12.5" not in f


# ---------------------------------------------------------------------------------------------------------------- SQL
def test_v15_the_evidence_is_two_selects_that_the_read_only_helper_takes():
    from scripts import evidence_board as E
    plans, receipts = V.sql_plan_table("p.d", "2026-12-31"), V.sql_receipts("p.d", ["2026-12-24", "2026-12-31"])
    assert "`p.d.paper_book_plans`" in plans and "snapshot_date = '2026-12-31'" in plans and "SHA256(IFNULL(ANY_VALUE(labels), ''))" in plans
    assert " labels," not in plans and "ANY_VALUE(labels) AS" not in plans                         # the labels leave the table as a digest only
    assert receipts.count("`p.d.decision_receipts`") == 2 and "IN ('2026-12-24', '2026-12-31')" in receipts and "s.row_kind = 'seal'" in receipts

    class Session:
        def __init__(self):
            self.sent = []

        def post(self, url, **kw):
            self.sent.append(kw["json"]["query"])
            return type("R", (), {"status_code": 200, "json": lambda s: {"jobComplete": True, "schema": {"fields": []}, "rows": []}})()
    session = Session()
    for sql in (plans, receipts):
        assert E.bq_query(session, "p", "US", sql) == []                                           # its own guard takes both: no word of a write
    assert session.sent == [plans, receipts]
    for bad in ("2026-12-1", "x' OR '1'='1", ""):
        with pytest.raises(ValueError):
            V.sql_plan_table("p.d", bad)
        with pytest.raises(ValueError):
            V.sql_receipts("p.d", ["2026-12-24", bad])
    with pytest.raises(ValueError):
        V.sql_receipts("p.d", [])


# ---------------------------------------------------------------------------------------------------------- whole run
def _workbook(tmp_path, rows, tab="_Daily_Plan", head=H, hidden=True):
    openpyxl = pytest.importorskip("openpyxl")
    book = openpyxl.Workbook()
    book.active.title = "Cover"
    sheet = book.create_sheet(tab)
    if hidden:
        sheet.sheet_state = "hidden"
    sheet.append(list(head))
    for r in rows:
        sheet.append(list(r))
    path = tmp_path / "book.xlsx"
    book.save(str(path))
    return path


def _same_grid(got, rows):
    """Cell for cell: the same text, or the same number (a file keeps 12.0 as 12)."""
    return len(got) == len(rows) and all(len(a) == len(b) == 29 and all(V.text_of(x) == V.text_of(y) or V.same_number(x, y) for x, y in zip(a, b))
                                         for a, b in zip(got, rows))


def test_v16_the_tab_is_read_as_the_file_holds_it(tmp_path):
    rows = ledger()
    head, got, seen = V.read_ledger(_workbook(tmp_path, rows), "_Daily_Plan")
    assert tuple(head) == H and _same_grid(got, rows) and seen == {"tabs": 2, "state": "hidden", "after_gap": 0, "beyond": 0, "over": 0}
    assert not _same_grid(got, rows[:-1]) and not _same_grid(got, [rows[0][:11] + [12.6] + rows[0][12:]] + rows[1:])
    gapped = rows[:2] + [[None] * 29] + rows[2:] + [[None] * 29, [None] * 29]
    head, got, seen = V.read_ledger(_workbook(tmp_path, gapped, hidden=False), "_Daily_Plan")
    assert _same_grid(got, rows) and seen["after_gap"] == 4 and seen["state"] == "visible"         # rows after a gap are read, and counted
    wide = [rows[0] + ["beyond"]] + rows[1:]
    assert V.read_ledger(_workbook(tmp_path, wide), "_Daily_Plan")[2]["beyond"] == 1
    assert V.read_ledger(_workbook(tmp_path, rows, head=list(H) + ["Extra"]), "_Daily_Plan")[0][-1] == "Extra"
    with pytest.raises(V.Unreadable):
        V.read_ledger(_workbook(tmp_path, rows, tab="Daily_Plan"), "_Daily_Plan")


def _run(tmp_path, capsys, rows, table_rows=None, receipts=None, files=None, book=None, **pin_over):
    data = (book if book is not None else _workbook(tmp_path, rows)).read_bytes()
    p = pin(size=len(data), sha256_prefix=hashlib.sha256(data).hexdigest()[:16], **pin_over)
    f = tmp_path / "pin.json"
    f.write_text(json.dumps(p), encoding="utf-8")
    m = meta(size=str(len(data)), md5Checksum=hashlib.md5(data).hexdigest(), sha256Checksum=hashlib.sha256(data).hexdigest())  # noqa: S324
    drive = Drive([m] if files is None else files, data=data)
    asked = []

    def query(sql):
        asked.append(sql)
        if "paper_book_plans" in sql:
            return table(rows) if table_rows is None else table_rows
        return [receipt(rows, d) for d in p["evidence"]["receipt_sessions"]] if receipts is None else receipts
    code = V.main(["--pin", str(f)], drive=drive, query=query)
    return code, capsys.readouterr().out, drive, asked


def test_v17_a_whole_backup_verifies_and_the_log_names_nothing(tmp_path, capsys):
    rows = ledger()
    code, out, drive, asked = _run(tmp_path, capsys, rows)
    assert code == 0 and "VERIFIED" in out and "NOT VERIFIED" not in out and out.rstrip().endswith("Nothing was written.")
    assert [c[0] for c in drive.calls] == ["GET", "GET"]                                          # one listing, one read, no write
    assert len(asked) == 2 and "paper_book_plans" in asked[0] and "snapshot_date = '2026-12-10'" in asked[0] and "decision_receipts" in asked[1]
    assert "store: one file of the pinned name; the pinned object, not changed since" in out and "version 7; head revision digest " + hashlib.sha256(b"rev-invented").hexdigest()[:16] in out
    assert "as pinned; the store's own sha256 equal, md5 equal" in out and "(the full digest is not pinned yet)" in out
    assert "ledger: found among 2 tab(s), hidden; 29 heading(s); 6 row(s) of 3 plan date(s), 2026-12-08 to 2026-12-10; 1 pick(s), 4 pipeline, 1 of another kind" in out
    assert "cells filled per column: Plan Date 6, Cut At (Riyadh) 6," in out and "Qty 1," in out and "Filled 0" in out
    assert "pinned day 2026-12-08: 3 row(s), 1 pick(s) (needed 3 and 1)" in out
    assert "plan table, snapshot 2026-12-10: 5 key(s) in the backup, 5 in the table over 3 plan date(s), 5 matched; differing cut fields: none" in out
    assert "receipts: 2 of 2 session(s) compared, 5 row(s), 24 column(s) each; differing cells: none" in out
    for secret in ("ZZA", "ZZB", "ZZC", "ZZD", "ZZE", "Fictional", "12.5", "7.25", "81.5", "trial 15", "50.50", "confirmation", FILE_ID, "rev-invented"):
        assert secret not in out, secret
    assert not list(tmp_path.glob("**/pinned_backup.xlsx"))                                       # the copy is gone when the run ends


def test_v18_what_is_missing_or_different_is_not_a_pass(tmp_path, capsys):
    rows = ledger()
    code, out, _d, asked = _run(tmp_path, capsys, rows, book=_workbook(tmp_path, rows, tab="Daily_Plan"))
    assert code == 2 and "NOT READ: the backup holds 2 tab(s) and none is the ledger tab" in out and asked == []
    code, out, _d, asked = _run(tmp_path, capsys, rows, book=_workbook(tmp_path, rows, head=H[:-1]))
    assert code == 1 and "NOT VERIFIED: 1 fault(s)" in out and "28 heading(s)" in out and asked == []          # no column, no comparison
    code, out, _d, _a = _run(tmp_path, capsys, rows, book=_workbook(tmp_path, rows[1:]))
    assert code == 1 and "the pinned day holds 2 row(s) and 0 pick(s); 3 and 1 are needed" in out and "1 only in the table" in out \
        and "session 2026-12-08: the backup holds 2 row(s) of the day and the receipt 3" in out
    code, out, _d, _a = _run(tmp_path, capsys, rows, book=_workbook(tmp_path, [r for r in rows if r[0] != "2026-12-09"]))
    assert code == 1 and "the ledger runs from 2026-12-08 to 2026-12-10 over 2 plan date(s); 2026-12-08 to 2026-12-10 over 3 are needed" in out
    code, out, _d, _a = _run(tmp_path, capsys, rows, table_rows=table(rows)[1:])
    assert code == 1 and "1 only in the backup, 0 only in the table" in out and "receipts: 2 of 2" in out
    code, out, _d, _a = _run(tmp_path, capsys, rows, receipts=[receipt(rows, "2026-12-08")])
    assert code == 1 and "session 2026-12-10: 0 receipt(s)" in out and "receipts: 1 of 2 session(s) compared" in out
    changed = ledger()
    changed[1][COL["Score"]], changed[1][COL["Waiting For"]] = 12.0, "another word"                # two columns the plan table does not keep
    code, out, _d, _a = _run(tmp_path, capsys, rows, book=_workbook(tmp_path, changed))
    assert code == 1 and "cells differ from the receipts: Score 1, Waiting For 1" in out and "differing cut fields: none" in out
    code, out, _d, _a = _run(tmp_path, capsys, rows, files=[])
    assert code == 2 and "NOT READ: the store lists 0 file(s)" in out
    code, out, _d, _a = _run(tmp_path, capsys, rows, file_id_sha256="0" * 64)
    assert code == 1 and "another object than the pinned one" in out and "NOT as pinned" in out
    code, out, _d, _a = _run(tmp_path, capsys, rows, files=[meta(modifiedTime="2027-01-02T00:00:00.000Z")])
    assert code == 1 and "the file was changed after it was made" in out


def test_v19_the_script_holds_no_write_and_no_restore_test():
    src = (ROOT / "scripts" / "plan_ledger_backup_verify.py").read_text(encoding="utf-8")
    code = src.split('"""', 2)[2]                                                                  # below the header's prose
    for word in (".post(", ".put(", ".patch(", ".delete(", "run_restore_test", "drive_ensure_app_folder", "append_run_log",
                 "upload", "gspread", "_Run_Log", "subprocess", "os.system"):
        assert word not in code, word
    flow = (ROOT / ".github" / "workflows" / "plan_ledger_backup_verify.yml").read_text(encoding="utf-8")
    assert "workflow_dispatch:" in flow and "schedule" not in flow.split("\non:", 1)[1] and "upload-artifact" not in flow and "contents: read" in flow
    assert "python scripts/plan_ledger_backup_verify.py" in flow and "restore" not in flow.split("\non:", 1)[1]
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_plan_ledger_backup_verify.py" in ci
