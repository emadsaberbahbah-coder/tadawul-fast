"""scripts/plan_ledger_backup_verify.py 1.0.0: one pinned workbook backup is read, nothing is written, nothing is forgiven, and the
log holds counts and digests only. Every symbol, price and label here is invented."""
from __future__ import annotations

import hashlib
import json
import re
import sys
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts import paper_book as PB  # noqa: E402 - only to build the plan table's answer the way the table was filled
from scripts import plan_ledger_backup_verify as V  # noqa: E402
from scripts import plan_ledger_shape as S  # noqa: E402
from scripts import plan_publication as PP  # noqa: E402

H = V.LEDGER_HEADINGS
COL = V.COL
FILE_ID = "invented-object-id-0001"
BYTES = b"not a workbook: forty-two invented bytes.."
NAME = "MONTHLY_Fictional_2027-01.xlsx"
TRIAL = "[observe] trial 15: 22 share(s), limit 50.50, stop 46"
REVISION = hashlib.sha256(b"rev-invented").hexdigest()
SEALS = ["rehearsal-primary", "rehearsal-rebound_list"]
SESSIONS = ["2026-12-08", "2026-12-10"]


def pin(**over):
    p = {"version": 1, "name": NAME, "file_id_sha256": hashlib.sha256(FILE_ID.encode()).hexdigest(),
         "size": len(BYTES), "created_time": "2027-01-01T03:52:54.924Z", "modified_time": "2027-01-01T03:52:54.924Z",
         "sha256": hashlib.sha256(BYTES).hexdigest(), "store_version": "7", "head_revision_sha256": REVISION,
         "ledger": {"tab": "_Daily_Plan", "headings": list(H), "coverage": {"first": "2026-12-08", "last": "2026-12-10", "plan_dates": 3},
                    "required_day": {"plan_date": "2026-12-08", "rows": 3, "picks": 1}, "physical_rows": 6, "diagnostic_rows": {"2026-12-10": 1}},
         "evidence": {"plan_table": {"snapshot_date": "2026-12-10", "captured_at": "2026-12-10T07:00:16.000000Z", "run_id": "777", "keys": 5},
                      "receipts": {"sessions": list(SESSIONS), "body_kind": "rehearsal-economic", "seal_kinds": list(SEALS), "rows": 5}}}
    p.update(over)
    return p


def meta(**over):
    m = {"id": FILE_ID, "name": NAME, "size": str(len(BYTES)), "createdTime": "2027-01-01T03:52:54.924Z",
         "modifiedTime": "2027-01-01T03:52:54.924Z", "md5Checksum": hashlib.md5(BYTES).hexdigest(),  # noqa: S324
         "sha256Checksum": hashlib.sha256(BYTES).hexdigest(), "version": "7", "headRevisionId": "rev-invented"}
    m.update(over)
    return m


def row(day, kind, rank, symbol, entry, **over):
    """One row as the Daily Plan leaves it after its second run of a day: every cell text."""
    r = [None] * len(H)
    base = {"Plan Date": day, "Cut At (Riyadh)": day + " 07:34", "Source Render": day + " 07:31", "Cut Quality": "VERIFIED", "Kind": kind, "Rank": rank,
            "Symbol": symbol, "Name": "Fictional " + symbol, "Market": "US", "Sector": "Tech", "Ccy": "USD", "Entry": entry, "Score": "81.5",
            "ROI 12M %": "12.25"}
    if kind in ("PICK", S.DIAGNOSTIC):
        base.update({"Zone Low": "12", "Zone High": "12.75", "Stop": "11", "TP1": "14", "TP2": "15.5"})
    if kind == "PICK":
        base.update({"Qty": "40", "Alloc SAR": "1875.5", "Risk SAR": "225"})
    base.update(over)
    for name, value in base.items():
        r[COL[name]] = value
    return r


def ledger():
    return [row("2026-12-08", "PICK", "1", "ZZA.XX", "12.5", Labels="evidence rule PASS \u00b7 " + TRIAL, Status="EXECUTED",
                **{"Status At (Riyadh)": "2026-12-08 19:20", "Last Price": "12.9", "Filled": "bought 2026-12-09: an invented note"}),
            row("2026-12-08", "PIPELINE", "2", "ZZB.XX", "7.25", Labels="evidence rule FAIL", **{"Waiting For": "confirmation 2/3"}),
            row("2026-12-08", "PIPELINE", "3", "ZZC.XX", "101"),
            row("2026-12-09", "PIPELINE", "1", "ZZA.XX", "12.75", Labels="a label"),
            row("2026-12-10", S.DIAGNOSTIC, "1", "ZZD.XX", "55", Labels=S.TECHNICAL + " of the main list - no recommendation, no size and no right of a kept pick tomorrow: invented"),
            # a day's first cut, not yet rewritten: its numbers are still number cells
            row("2026-12-10", "PIPELINE", 2, "ZZE.XX", 9.0, Score=81.5, **{"ROI 12M %": 0.1 + 0.2})]


def shown(c):
    """A cell as the workbook showed it when the plan table and a receipt read it: text without the blanks around it, a number in about ten digits."""
    if c is None:
        return ""
    return ("%.10g" % c) if isinstance(c, float) else str(c).strip()


def table(rows, **change):
    """The pinned snapshot of the plan table as BigQuery answers - built as the table was filled: the plan table's own parser over the
    cells as shown. Every value a string or None; the key and the labels as digests."""
    out = []
    for r in PB.parse_ledger([list(H[:28])] + [[shown(c) for c in x[:28]] for x in rows]):
        e = {"k": V.plan_key(r["plan_date"], r["kind"], r["symbol"]), "n": "1", "cut_at": r["cut_at"], "cut_quality": r["cut_quality"], "ccy": r["ccy"],
             "labels": hashlib.sha256((r["labels"] or "").encode("utf-8")).hexdigest()}
        for f in ("rank", "qty"):
            e[f] = None if r[f] is None else str(int(r[f]))
        for f in ("entry", "zone_low", "zone_high", "stop"):
            e[f] = None if r[f] is None else repr(float(r[f]))
        if (r["plan_date"], r["kind"], r["symbol"]) == ("2026-12-08", "PICK", "ZZA.XX"):
            e.update(change)
        out.append(e)
    return out


def receipt(rows, day, digest=None, at=1798109172436000, **over):
    """A session's receipt rows as the second SELECT answers: one body and its two seals. The body's cut rows are the day's rows as the
    workbook showed them at the cut, the later columns blank, every cell of V.HASHED_OFFSETS as a digest."""
    digest = digest or hashlib.sha256(("body of " + day).encode()).hexdigest()
    cut = []
    for r in rows:
        if r[0] == day:
            cells = ["" if H[i] in PP.MUTABLE else shown(c) for i, c in enumerate(r[:28])]
            cut.append({"c": [hashlib.sha256(c.encode("utf-8")).hexdigest() if i in V.HASHED_OFFSETS else c for i, c in enumerate(cells)]})
    body = {"session": day, "row_kind": "body", "kind": "rehearsal-economic", "receipt_id": PP.receipt_name(day, digest), "sha256": digest,
            "written_at": str(at), "whole": "true", "doc_session": day, "doc_class": "rehearsal", "doc_kind": "economic", "plan_date": day,
            "state": "cut", "header": V.header_digest(), "cut_rows": json.dumps(cut)}
    body.update(over)
    return [body] + [seal(body, k, at + 4000000) for k in SEALS]


def seal(body, kind, at, **over):
    s = {"session": body["session"], "row_kind": "seal", "kind": kind, "receipt_id": body["receipt_id"], "sha256": body["sha256"], "written_at": str(at),
         "whole": None, "doc_session": None, "doc_class": None, "doc_kind": None, "plan_date": None, "state": None, "header": None, "cut_rows": None}
    s.update(over)
    return s


def receipts(rows, sessions=SESSIONS):
    return [r for d in sessions for r in receipt(rows, d)]


NEED = pin()["evidence"]["receipts"]
ONE = dict(NEED, sessions=["2026-12-08"], rows=3)


class Resp:
    def __init__(self, status=200, body=None, data=b""):
        self.status_code, self._body, self._data = status, body, data

    def json(self):
        return self._body

    def iter_content(self, n):
        for i in range(0, len(self._data), 7):
            yield self._data[i:i + 7]


class Drive:
    """A store that answers GETs - a listing in pages, and the bytes - and records every call."""

    def __init__(self, files, data=BYTES, list_status=200, get_status=200, pages=None, incomplete=False, endless=False):
        self.pages = pages if pages is not None else [files]
        self.data, self.list_status, self.get_status, self.incomplete, self.endless, self.calls = data, list_status, get_status, incomplete, endless, []

    def get(self, url, **kw):
        params = kw.get("params") or {}
        self.calls.append(("GET", url, dict(params)))
        if params.get("alt") == "media":
            return Resp(self.get_status, data=self.data)
        at = int(params.get("pageToken") or 0)
        body = {"files": self.pages[at] if at < len(self.pages) else []}
        if self.endless or at + 1 < len(self.pages):
            body["nextPageToken"] = str(at + 1)
        if self.incomplete:
            body["incompleteSearch"] = True
        return Resp(self.list_status, body=body)

    def post(self, *a, **k):
        self.calls.append(("POST",))
        raise AssertionError("a write reached the store")

    put = patch = delete = request = post

    @property
    def downloads(self):
        return sum(1 for c in self.calls if c[2].get("alt") == "media")


SEEN = {"tabs": 2, "state": "hidden", "after_gap": 0, "beyond": 0, "over": 0, "formulas": 0, "errors": 0, "cell_warnings": 0, "open_notes": 0,
        "read_notes": 0, "parts": 7, "rows_out": 0, "cells_out": 0}


# ---------------------------------------------------------------------------------------------------------------- pin
def test_v01_the_columns_are_the_ledgers_and_no_forgiving_reader_is_imported():
    from scripts import daily_plan
    assert list(H) == list(daily_plan.LEDGER_HEADERS) and len(H) == 29 and V.load_pin()["ledger"]["tab"] == daily_plan.LEDGER_TAB
    assert V.CUT_WIDTH == PP.COLUMNS == 28 and daily_plan.MAX_LEDGER_ROWS < V.MAX_ROWS and V.REHEARSAL == "rehearsal-"
    hashed = {H[i] for i in V.HASHED_OFFSETS}
    assert hashed == (set(S.TEXT_COLUMNS) | set(S.PROTECTED)) - {"Filled"}                          # every text cell and every cell research does not read
    assert {"Symbol", "Name", "Labels", "Waiting For", "Status", "Status Reason", "Last Price", "Status At (Riyadh)"} <= hashed
    assert not hashed & {"Rank", "Qty", "Entry", "Zone Low", "Zone High", "Stop", "Score"}           # numbers are compared as numbers
    assert [c for _f, c in V.PLAN_TEXT + V.PLAN_WHOLE + V.PLAN_SHOWN] == ["Cut At (Riyadh)", "Cut Quality", "Ccy", "Rank", "Qty", "Entry", "Zone Low", "Zone High", "Stop"]
    src = (ROOT / "scripts" / "plan_ledger_backup_verify.py").read_text(encoding="utf-8")
    code = src.split('"""', 2)[2]
    assert "import paper_book" not in code and "paper_book as" not in code and "parse_ledger" not in code and "PB." not in code     # no forgiving parser in the verifier
    from scripts import decision_receipt
    assert V.REHEARSAL == decision_receipt.REHEARSAL


def test_v02_the_repository_pin_is_whole_names_no_object_id_and_waits_for_the_discovery():
    p = V.load_pin()
    text = (ROOT / V.PIN_PATH).read_text(encoding="utf-8")
    assert p["size"] == 88438278 and p["created_time"] == p["modified_time"] == "2027-01-01T03:52:54.924Z"
    assert p["sha256"] == "3a832ccccb138a591d076c492456e6b55091d0401e62bfc49e78fb6c754716ca" and "sha256_prefix" not in p     # all 64 digits, before merge
    led, ev = p["ledger"], p["evidence"]
    assert led["required_day"] == {"plan_date": "2026-12-08", "rows": 20, "picks": 1}
    assert led["coverage"] == {"first": "2026-12-01", "last": "2026-12-31", "plan_dates": 31}      # the 30 days kept, and the day itself
    assert led["physical_rows"] == 516 and led["diagnostic_rows"] == {"2026-12-26": 1}              # every row has an explanation:
    assert ev["plan_table"] == {"snapshot_date": "2026-12-31", "captured_at": "2026-12-31T07:00:16.000000Z", "run_id": "52919948848", "keys": 515}
    assert led["physical_rows"] == ev["plan_table"]["keys"] + sum(led["diagnostic_rows"].values())  # 515 keys of the plan table and 1 diagnostic row
    assert ev["plan_table"]["captured_at"] < p["created_time"]                                      # the snapshot was taken before the backup
    assert ev["receipts"] == {"sessions": ["2026-12-24", "2026-12-28", "2026-12-29", "2026-12-30", "2026-12-31"], "body_kind": "rehearsal-economic",
                              "seal_kinds": ["rehearsal-primary", "rehearsal-rebound_list"], "rows": 57}
    assert re.fullmatch(r"[0-9a-f]{64}", p["file_id_sha256"]) and "drive.google" not in text and '"id"' not in text and "@" not in text
    assert not set(V.DISCOVERED) & set(p)                                                           # known from the store alone: the discovery reads them


@pytest.mark.parametrize("change", [
    lambda p: p.pop("size"), lambda p: p.pop("evidence"), lambda p: p.pop("sha256"), lambda p: p.update(name=""), lambda p: p.update(name=" a.xlsx"),
    lambda p: p["ledger"].update(headings=list(H[:-1])), lambda p: p["ledger"].update(tab="Daily_Plan"), lambda p: p["ledger"].update(required_day={}),
    lambda p: p["ledger"].pop("coverage"), lambda p: p["ledger"]["coverage"].update(first="2026-12-09"), lambda p: p["ledger"]["coverage"].update(plan_dates=0),
    lambda p: p["ledger"]["coverage"].update(last="soon"), lambda p: p["ledger"]["required_day"].update(picks=4),
    lambda p: p["ledger"].pop("physical_rows"), lambda p: p["ledger"].update(physical_rows=7), lambda p: p["ledger"].pop("diagnostic_rows"),
    lambda p: p["ledger"].update(diagnostic_rows={"2026-12-11": 1}), lambda p: p["ledger"].update(diagnostic_rows={"2026-12-10": 0}),
    lambda p: p["ledger"].update(diagnostic_rows=[]),
    lambda p: p.update(sha256="3a832ccccb138a59"), lambda p: p.update(sha256="z" * 64), lambda p: p.update(file_id_sha256="abc"), lambda p: p.update(size=0),
    lambda p: p.update(md5="abc"), lambda p: p.update(head_revision_sha256="abc"), lambda p: p.update(store_version=7), lambda p: p.update(modified_time=""),
    lambda p: p["evidence"].pop("plan_table"), lambda p: p["evidence"]["plan_table"].update(snapshot_date="31 Dec"),
    lambda p: p["evidence"]["plan_table"].update(captured_at="2026-12-10 07:00:16"), lambda p: p["evidence"]["plan_table"].update(captured_at="x' OR '1'='1"),
    lambda p: p["evidence"]["plan_table"].update(run_id="run 7"), lambda p: p["evidence"]["plan_table"].pop("run_id"),
    lambda p: p["evidence"]["plan_table"].update(keys=0), lambda p: p["evidence"]["plan_table"].update(keys=4),
    lambda p: p["evidence"]["receipts"].update(sessions=[]), lambda p: p["evidence"]["receipts"].update(sessions=["2026-12-08", "2026-12-08"]),
    lambda p: p["evidence"]["receipts"].update(sessions=["x' OR '1'='1"]), lambda p: p["evidence"]["receipts"].update(seal_kinds=["rehearsal-primary"]),
    lambda p: p["evidence"]["receipts"].update(seal_kinds=["rehearsal-primary", "rehearsal-primary"]),
    lambda p: p["evidence"]["receipts"].update(seal_kinds=["a", "b", "c"]), lambda p: p["evidence"]["receipts"].update(body_kind="Rehearsal Economic"),
    lambda p: p["evidence"]["receipts"].update(rows=0), lambda p: p["evidence"]["receipts"].pop("rows")])
def test_v03_a_pin_that_is_not_whole_is_refused(tmp_path, change):
    p = pin()
    change(p)
    f = tmp_path / "pin.json"
    f.write_text(json.dumps(p), encoding="utf-8")
    with pytest.raises(ValueError):
        V.load_pin(f)


def test_v03b_a_whole_pin_loads_with_and_without_the_discovered_values(tmp_path):
    f = tmp_path / "pin.json"
    f.write_text(json.dumps(pin(md5=hashlib.md5(BYTES).hexdigest())), encoding="utf-8")  # noqa: S324
    assert V.load_pin(f)["store_version"] == "7"
    p = pin()
    for k in V.DISCOVERED:
        p.pop(k)
    f.write_text(json.dumps(p), encoding="utf-8")
    assert not set(V.DISCOVERED) & set(V.load_pin(f))


# -------------------------------------------------------------------------------------------------------------- store
def test_v04_only_get_can_be_called():
    d = Drive([meta()])
    ro = V.ReadOnlySession(d)
    assert ro.get("u", params={"q": "x"}).status_code == 200
    for name in ("post", "put", "patch", "delete", "request", "send", "mount", "head", "options"):
        with pytest.raises(PermissionError):
            getattr(ro, name)
    assert d.calls == [("GET", "u", {"q": "x"})]


def test_v05_the_whole_listing_is_read_and_exactly_one_file_has_the_pinned_name():
    d = Drive([meta(), meta(name="another.xlsx")])
    assert V.find_backup(d, NAME)["id"] == FILE_ID and len(d.calls) == 1
    assert d.calls[0][2]["q"] == "name='%s' and trashed=false" % NAME and "incompleteSearch" in d.calls[0][2]["fields"] and "nextPageToken" in d.calls[0][2]["fields"]
    d = Drive(None, pages=[[meta(name="another.xlsx")], [], [meta()]])                             # the file stands on the third page
    assert V.find_backup(d, NAME)["id"] == FILE_ID and [c[2].get("pageToken") for c in d.calls] == [None, "1", "2"]
    for store in (Drive([]), Drive([meta(), meta()]), Drive(None, pages=[[meta()], [meta(id="a-second-object")]]),      # a second one on a later page
                  Drive([meta()], list_status=403), Drive([meta()], incomplete=True), Drive([meta()], endless=True)):
        with pytest.raises(V.Unreadable):
            V.find_backup(store, NAME)
    endless = Drive([meta()], endless=True)
    with pytest.raises(V.Unreadable, match="did not end in 20 pages"):
        V.find_backup(endless, NAME)
    assert len(endless.calls) == V.LIST_PAGES
    with pytest.raises(V.Unreadable, match="calls its listing incomplete"):
        V.find_backup(Drive([meta()], incomplete=True), NAME)
    d = Drive([])
    with pytest.raises(V.Unreadable):
        V.find_backup(d, "it's.xlsx")
    assert d.calls[0][2]["q"] == "name='it\\'s.xlsx' and trashed=false"


def test_v06_the_object_is_the_pinned_one_by_its_id_its_times_its_version_and_its_revision():
    assert V.identity_faults(meta(), pin()) == [] and V.revision_digest(meta()) == REVISION and V.revision_digest(meta(headRevisionId=None)) == ""
    assert len(V.identity_faults(meta(id="another-object"), pin())) == 1
    assert len(V.identity_faults(meta(size="41"), pin())) == 1
    assert len(V.identity_faults(meta(createdTime="2027-01-01T03:52:54.925Z"), pin())) == 2        # made at another time, so changed too
    assert V.identity_faults(meta(modifiedTime="2027-01-02T00:00:00.000Z"), pin()) == ["the file was changed after it was made"]
    assert V.identity_faults(meta(sha256Checksum="0" * 64), pin()) == ["the store's SHA-256 is not the pinned one"]
    assert V.identity_faults(meta(version="8"), pin()) == ["the store's version is not the pinned one"]
    assert V.identity_faults(meta(headRevisionId="another"), pin()) == ["the head revision is not the pinned one"]
    assert V.identity_faults(meta(version=None, headRevisionId=None), pin()) == ["the store's version is not the pinned one", "the head revision is not the pinned one"]
    assert V.identity_faults(meta(sha256Checksum=None, md5Checksum=None), pin()) == []              # a store that gives no digest: the bytes read decide
    undiscovered = {k: v for k, v in pin().items() if k not in V.DISCOVERED}
    assert V.identity_faults(meta(), undiscovered, discover=True) == [] and len(V.identity_faults(meta(), undiscovered)) == 2
    assert len(V.identity_faults(meta(id="another-object"), undiscovered, discover=True)) == 1      # a discovery checks the object too
    assert V.identity_faults(meta(md5Checksum="0" * 32), pin(md5=hashlib.md5(BYTES).hexdigest())) == ["the store's MD5 is not the pinned one"]  # noqa: S324


def test_v07_the_bytes_are_read_once_never_past_the_pinned_size_and_are_the_pinned_bytes(tmp_path):
    d = Drive([meta()])
    size, sha256, md5 = V.download(d, FILE_ID, tmp_path / "f.bin", len(BYTES))
    assert (size, sha256, md5) == (len(BYTES), hashlib.sha256(BYTES).hexdigest(), hashlib.md5(BYTES).hexdigest())  # noqa: S324
    assert (tmp_path / "f.bin").read_bytes() == BYTES and len(d.calls) == 1 and d.calls[0][2]["alt"] == "media"
    assert V.content_faults(size, sha256, md5, meta(), pin()) == []
    assert len(V.content_faults(size - 1, sha256, md5, meta(), pin())) == 1
    assert len(V.content_faults(size, "f" * 64, md5, meta(), pin())) == 2                          # not the pin's, not the store's
    assert len(V.content_faults(size, sha256, "0" * 32, meta(), pin())) == 1
    assert V.content_faults(size, sha256, md5, meta(sha256Checksum=None, md5Checksum=None), pin()) == []
    other = sha256[:16] + "f" * 48                                                                 # the first 16 digits alone are not the file
    assert V.content_faults(size, other, md5, meta(sha256Checksum=None), pin()) == ["the SHA-256 of the bytes read is not the pinned one"]
    with pytest.raises(V.Unreadable, match="more bytes than the pinned size"):
        V.download(Drive([meta()], data=BYTES + b"and more"), FILE_ID, tmp_path / "g.bin", len(BYTES))
    assert len((tmp_path / "g.bin").read_bytes()) <= len(BYTES)                                    # the reading stopped at the pinned size
    with pytest.raises(V.Unreadable):
        V.download(Drive([meta()], get_status=404), FILE_ID, tmp_path / "h.bin", len(BYTES))


# ------------------------------------------------------------------------------------------------------------- cells
def test_v08_a_cell_is_compared_as_written_and_nothing_is_rounded():
    assert V.same_whole("40", "40") and V.same_whole(40, "40") and V.same_whole(40.0, "40") and V.same_whole(None, None) and V.same_whole("", None)
    for mine, theirs in (("40.0000003", "40"), (40.0000003, "40"), ("40", "41"), ("1.9", "1"), (1.9, "1"), ("40x", "40"), ("40 ", "40"), (None, "40"), ("40", None),
                         ("", "0"), ("40", "n/a"), (True, "1")):
        assert not V.same_whole(mine, theirs), (mine, theirs)
    assert V.same_shown("12.5", "12.5") and V.same_shown(12.5, "12.5") and V.same_shown("12", "12.0") and V.same_shown(None, None) and V.same_shown("", None)
    assert V.same_shown(0.1 + 0.2, "0.3") and V.same_shown(12.345678901234, "12.3456789")            # a number cell holds more digits than the workbook shows
    for mine, theirs in (("12.75x", "12.75"), ("12.75", "12.76"), (12.345678901234, "12.34568"), ("1,275", "1275.0"), ("1e1", "10.0"), (" 12.5", "12.5"), ("012.5", "12.5"),
                         (None, "12.5"), ("12.5", None), ("", "0.0"), ("12.5", "n/a"), ("1234567", "1234568.0")):
        assert not V.same_shown(mine, theirs), (mine, theirs)
    digest = hashlib.sha256("a name".encode()).hexdigest()
    assert V.same_cut_cell("Name", "a name", digest) and V.same_cut_cell("Name", " a name ", digest) and not V.same_cut_cell("Name", "another", digest)
    assert V.same_cut_cell("Labels", None, hashlib.sha256(b"").hexdigest()) and not V.same_cut_cell("Labels", "a label", hashlib.sha256(b"").hexdigest())
    assert V.same_cut_cell("Qty", "40", "40") and V.same_cut_cell("Qty", 40.0, "40") and V.same_cut_cell("Qty", None, "") and not V.same_cut_cell("Qty", "40.0000003", "40")
    assert V.same_cut_cell("Rank", "2", "2") and not V.same_cut_cell("Rank", "1.9", "2") and not V.same_cut_cell("Rank", "1.9", "1")
    assert V.same_cut_cell("Entry", 12.345678901234, "12.3456789") and not V.same_cut_cell("Entry", "12.75x", "12.75") and not V.same_cut_cell("Entry", None, "12.75")
    assert V.text_of(None) == "" and V.text_of(3) == "3" and V.ledger_digest(ledger()) == V.ledger_digest(ledger()) != V.ledger_digest(ledger()[:-1])


# ------------------------------------------------------------------------------------------------------------- ledger
def test_v09_the_tabs_form_and_every_row_is_accounted_for():
    need = pin()["ledger"]
    faults, c = V.ledger_faults(H, ledger(), SEEN, need)
    assert faults == [] and (c["rows"], c["days"], c["first"], c["last"], c["picks"], c["pipeline"], c["diagnostic"], c["other"]) == (6, 3, "2026-12-08", "2026-12-10", 1, 4, 1, 0)
    assert c["filled"]["Plan Date"] == 6 and c["filled"]["Qty"] == 1 and c["filled"]["Labels"] == 4 and c["filled"]["Score"] == 6
    assert set(c["filled"]) == set(S.CUT_COLUMNS) and "Filled" not in c["filled"] and "Status" not in c["filled"]     # what a later run writes is not counted in the log
    assert V.ledger_faults(H[:-1], ledger(), SEEN, need)[0][0] == "the tab has 28 heading(s) and they are not the ledger's 29"
    for key, words in (("after_gap", "2 row(s) stand after an empty row"), ("beyond", "2 row(s) hold a value beyond the 29 columns"),
                       ("over", "2 row(s) stand beyond the 2100 a ledger can hold"), ("formulas", "2 cell(s) hold a formula"), ("errors", "2 cell(s) hold an error"),
                       ("cell_warnings", "the reader warned about 2 cell(s)"), ("rows_out", "2 row(s) of the tab's own part are numbered out of order or twice"),
                       ("cells_out", "2 cell(s) of the tab's own part are placed out of order, twice or on another row")):
        assert words in V.ledger_faults(H, ledger(), dict(SEEN, **{key: 2}), need)[0], key
    assert V.ledger_faults(H, ledger(), dict(SEEN, open_notes=3, read_notes=2), need)[0] == []      # notes about the sheet's dress are counted, not faults
    assert V.ledger_faults(H, ledger(), dict(SEEN, parts=6), need)[0] == ["the two readings of the tab do not agree: 6 row(s) in its own part, 7 read by the library"]
    assert V.ledger_faults(H, ledger(), dict(SEEN, parts=9), need)[0] == []                         # a row element without a value is no row
    broken = ledger() + [row("2026-12-10", "BROKEN", "3", "ZZF.XX", "1")]                           # a row of no known kind
    got = V.ledger_faults(H, broken, dict(SEEN, parts=8), need)
    assert got[0] == ["1 row(s) do not hold what a ledger row may hold: Kind 1", "the ledger holds 7 row(s); 6 are needed"] and got[1]["other"] == 1
    more = ledger() + [row("2026-12-10", "PIPELINE", "3", "ZZF.XX", "1")]                           # a row in form that nothing explains
    assert V.ledger_faults(H, more, dict(SEEN, parts=8), need)[0] == ["the ledger holds 7 row(s); 6 are needed"]
    second = ledger()[:-1] + [row("2026-12-10", S.DIAGNOSTIC, "2", "ZZE.XX", "9", Labels=S.TECHNICAL + " of the main list")]
    assert V.ledger_faults(H, second, SEEN, need)[0] == ["the diagnostic rows are not the pinned ones: 2 on 1 plan date(s), 1 on 1 are needed"]
    moved = ledger()[:4] + [row("2026-12-09", S.DIAGNOSTIC, "2", "ZZD.XX", "55", Labels=S.TECHNICAL + " x")] + ledger()[5:]      # the diagnostic row on another day
    assert V.ledger_faults(H, moved, SEEN, need)[0] == ["the diagnostic rows are not the pinned ones: 1 on 1 plan date(s), 1 on 1 are needed"]
    fewer = [r for r in ledger() if r[0] != "2026-12-09"]
    assert V.ledger_faults(H, fewer, SEEN, need)[0] == ["the ledger runs from 2026-12-08 to 2026-12-10 over 2 plan date(s); 2026-12-08 to 2026-12-10 over 3 are needed",
                                                        "the ledger holds 5 row(s); 6 are needed"]
    assert V.ledger_faults(H, [], SEEN, need)[0][0].startswith("the ledger runs from no day to no day over 0 plan date(s)")
    late = ledger()[:3] + ledger()[4:] + [ledger()[3]]                                               # a day's row under the rows of a later day
    assert V.ledger_faults(H, late, SEEN, need)[0] == ["1 row(s) stand under a later plan date"]


def test_v10_the_pinned_day_is_whole_or_it_is_a_fault():
    need = {"plan_date": "2026-12-08", "rows": 3, "picks": 1}
    assert V.day_faults(ledger(), need) == ([], (3, 1))
    assert V.day_faults(ledger()[1:], need)[0] == ["the pinned day holds 2 row(s) and 0 pick(s); 3 and 1 are needed"]
    assert V.day_faults(ledger(), dict(need, rows=20))[0] == ["the pinned day holds 3 row(s) and 1 pick(s); 20 and 1 are needed"]
    extra = ledger() + [row("2026-12-08", "BROKEN", "4", "ZZF.XX", "1")]
    assert V.day_faults(extra, need)[0] == ["the pinned day holds 4 row(s) and 1 pick(s); 3 and 1 are needed"]    # every physical row of the day counts


# --------------------------------------------------------------------------------------------------------- plan table
def test_v11_the_backup_holds_the_plan_tables_keys_and_cut_fields():
    rows = ledger()
    faults, c = V.plan_table_faults(rows, table(rows), 5)
    assert faults == [] and (c["mine"], c["theirs"], c["matched"]) == (5, 5, 5) and not any(c["differ"].values())      # the diagnostic row is no key of the table
    later = ledger()
    later[0][COL["Status"]], later[0][COL["Status Reason"]], later[0][COL["Last Price"]], later[0][COL["Filled"]] = "STOPPED", "a later run", "10", "a note"
    assert V.plan_table_faults(later, table(rows), 5)[0] == []                                     # what a later run writes is not compared
    assert V.plan_table_faults(rows, table(rows), 515)[0] == ["the backup holds 5 distinct pick and pipeline key(s) and the plan table's snapshot 5; 515 are needed on both sides"]


MUTATIONS = [  # (what, row, column, value, the form fault's column or None, the plan-table field or None)
    ("entry 12.75 becomes 12.75x", 3, "Entry", "12.75x", "Entry", "entry"),
    ("rank 1 becomes 1.9", 3, "Rank", "1.9", "Rank", "rank"),
    ("the currency is removed", 3, "Ccy", None, None, "ccy"),                                       # in form (a page can lack it); the table's value is then a guess
    ("quantity 40 becomes 40.0000003", 0, "Qty", "40.0000003", "Qty", "qty"),
    ("quantity 40 becomes the number 40.0000003", 0, "Qty", 40.0000003, "Qty", "qty"),
    ("the cut time moves", 1, "Cut At (Riyadh)", "2026-12-08 08:34", None, "cut_at"),
    ("the cut quality changes", 1, "Cut Quality", "UNVERIFIED", None, "cut_quality"),
    ("another currency", 1, "Ccy", "SAR", None, "ccy"),
    ("another rank", 1, "Rank", "9", None, "rank"),
    ("another entry", 1, "Entry", "7.26", None, "entry"),
    ("a zone on a pick changes", 0, "Zone Low", "11.9", None, "zone_low"),
    ("a zone on a pick is removed", 0, "Zone High", None, "Zone High", "zone_high"),
    ("another quantity", 0, "Qty", "41", None, "qty"),
    ("another stop", 0, "Stop", "10", None, "stop"),
    ("another label", 1, "Labels", "another label", None, "labels"),
    ("a label is removed", 0, "Labels", None, None, "labels")]


@pytest.mark.parametrize("what,at,column,value,form,field", MUTATIONS, ids=[m[0] for m in MUTATIONS])
def test_v12_every_change_of_a_cut_cell_is_a_fault(what, at, column, value, form, field):
    rows = ledger()
    evidence = table(rows)                                                                         # the comparison evidence is unchanged
    rows[at][COL[column]] = value
    found = S.row_faults(rows[at])
    assert found == ([form] if form else []), what
    faults, c = V.plan_table_faults(rows, evidence, 5)
    assert faults == ["cut fields differ from the plan table: %s 1" % field], what
    for f in faults + V.ledger_faults(H, rows, SEEN, pin()["ledger"])[0]:
        assert "ZZ" not in f and "12.75" not in f and "trial" not in f and "40.0000003" not in f


def test_v12b_keys_that_are_not_the_plan_tables_are_faults_that_name_no_share():
    rows = ledger()
    ev = table(rows)
    less = [e for e in ev if e["k"] != V.plan_key("2026-12-08", "PIPELINE", "ZZB.XX")]
    assert V.plan_table_faults(rows, less, 5)[0] == ["the backup holds 5 distinct pick and pipeline key(s) and the plan table's snapshot 4; 5 are needed on both sides",
                                                     "the keys are not the plan table's: 1 only in the backup, 0 only in the table"]
    more = ev + [dict(ev[0], k=V.plan_key("2026-12-07", "PIPELINE", "ZZG.XX"))]
    assert V.plan_table_faults(rows, more, 5)[0][1] == "the keys are not the plan table's: 0 only in the backup, 1 only in the table"
    renamed = ledger()
    renamed[2][COL["Symbol"]] = "ZZQ.XX"                                                           # the same count of keys, another key
    assert V.plan_table_faults(renamed, ev, 5)[0] == ["the keys are not the plan table's: 1 only in the backup, 1 only in the table"]
    lower = ledger()
    lower[2][COL["Symbol"]] = "zzc.xx"                                                             # the forgiving parser would read this as the table's key
    assert V.plan_table_faults(lower, ev, 5)[0] == ["the keys are not the plan table's: 1 only in the backup, 1 only in the table"] and S.row_faults(lower[2]) == ["Symbol"]
    twice = rows + [row("2026-12-08", "PICK", "1", "ZZA.XX", "12.5")]
    assert "1 plan date-kind-name key(s) stand twice in the backup" in V.plan_table_faults(twice, ev, 5)[0]
    assert "1 plan date-kind-name key(s) stand twice in the plan table's snapshot" in V.plan_table_faults(rows, [dict(ev[0], n="2")] + ev[1:], 5)[0]
    assert "1 plan date-kind-name key(s) stand twice in the plan table's snapshot" in V.plan_table_faults(rows, ev + [ev[0]], 5)[0]
    assert V.plan_table_faults(rows, [], 5)[0][0] == "the backup holds 5 distinct pick and pipeline key(s) and the plan table's snapshot 0; 5 are needed on both sides"
    guessed = ledger()
    guessed[1][COL["Ccy"]] = None                                                                  # the table's parser guesses USD here: the cell as written holds none
    assert table(guessed)[1]["ccy"] == "USD" and V.plan_table_faults(guessed, table(guessed), 5)[0] == ["cut fields differ from the plan table: ccy 1"]
    for f in V.plan_table_faults(rows, less, 5)[0] + V.plan_table_faults(rows, more, 5)[0] + V.plan_table_faults(twice, ev, 5)[0]:
        assert "ZZ" not in f and "12.5" not in f and "trial" not in f


# ----------------------------------------------------------------------------------------------------------- receipts
def test_v13_each_session_has_one_body_that_both_seals_name_and_the_rows_are_the_rows_first_cut():
    rows = ledger()
    faults, c = V.receipt_faults(rows, receipts(rows), NEED)
    assert faults == [] and c == {"sessions": 2, "rows": 5, "columns": 24, "abandoned": 0, "differ": {}}   # the diagnostic row is a row of its day here
    later = ledger()
    later[0][COL["Status"]], later[0][COL["Status Reason"]], later[0][COL["Last Price"]], later[0][COL["Status At (Riyadh)"]], later[0][COL["Filled"]] = "X", "y", "1.5", "2026-12-09 10:00", "n"
    assert V.receipt_faults(later, receipts(rows), NEED)[0] == []                                  # what a later run writes is not compared
    cut = json.loads(receipt(rows, "2026-12-08")[0]["cut_rows"])[0]["c"]
    assert cut[COL["Entry"]] == "12.5" and cut[COL["Qty"]] == "40" and cut[COL["Status"]] == hashlib.sha256(b"").hexdigest()      # a later column was blank at the cut
    assert re.fullmatch(r"[0-9a-f]{64}", cut[COL["Labels"]]) and re.fullmatch(r"[0-9a-f]{64}", cut[COL["Symbol"]]) and "trial" not in json.dumps(cut)
    good = receipt(rows, "2026-12-08")
    abandoned = dict(good[0], sha256="a" * 64, receipt_id=PP.receipt_name("2026-12-08", "a" * 64), cut_rows=None, state=None, whole="true")
    for extra in ([abandoned], [abandoned, dict(abandoned)], [dict(abandoned, whole="false")], [dict(abandoned, written_at="1798109180000000")]):
        faults, c = V.receipt_faults(rows, good + extra, ONE)                                      # a body that got no seal does not count:
        assert faults == [] and c["abandoned"] == len(extra) and (c["sessions"], c["rows"]) == (1, 3)      # neither evidence nor a fault
    assert V.receipt_faults(rows, receipts(rows) + receipt(rows, "2026-12-09"), NEED)[0] == []     # a session the pin does not name is not read


def test_v14_every_fault_of_a_sessions_receipt_rows_is_a_fault_that_names_no_share():
    rows = ledger()
    day = "2026-12-08"
    body, first, second = receipt(rows, day)
    other = receipt(rows, day, digest="b" * 64)[0]
    short = json.loads(body["cut_rows"])[:-1]
    narrow = [{"c": c["c"][:27]} for c in json.loads(body["cut_rows"])]
    cases = [
        ([], "its seals are not the two expected, once each (0 seal(s) of 0 kind(s))"),
        ([body], "its seals are not the two expected, once each (0 seal(s) of 0 kind(s))"),                                    # a body without a seal is no evidence
        ([body, first], "its seals are not the two expected, once each (1 seal(s) of 1 kind(s))"),                            # one seal is not enough
        ([body, first, dict(first)], "its seals are not the two expected, once each (2 seal(s) of 1 kind(s))"),               # a kind committed twice
        ([body, first, second, dict(second)], "its seals are not the two expected, once each (3 seal(s) of 2 kind(s))"),      # a duplicate commitment
        ([body, first, second, seal(body, "rehearsal-other", 1798109176436000)], "its seals are not the two expected, once each (3 seal(s) of 3 kind(s))"),
        ([body, first, seal(body, "rehearsal-other", 1798109176436000)], "its seals are not the two expected, once each (2 seal(s) of 2 kind(s))"),
        ([body, other, first, seal(other, SEALS[1], 1798109176436000)], "its seals name 2 receipts"),                         # the two lists sealed two bodies
        ([body, first, seal(other, SEALS[1], 1798109176436000)], "its seals name 2 receipts; 1 seal(s) name no receipt body"),   # a conflict, and an orphan seal
        ([first, second], "2 seal(s) name no receipt body"),                                                                  # orphan seals
        ([body, dict(first, sha256="c" * 64), dict(second, sha256="c" * 64)], "2 seal(s) name no receipt body"),               # the seals name another digest
        ([body, dict(body), first, second], "a sealed receipt body stands 1 time(s) too many"),                               # duplicate receipt evidence
        ([dict(body, whole="false"), first, second], "the sealed body's digest is not its own"),
        ([dict(body, whole=None), first, second], "the sealed body's digest is not its own"),
        ([dict(body, doc_session="2026-12-09"), first, second], "the sealed body is not the receipt of that session, by its id, its day or its kind"),
        ([dict(body, kind="rehearsal-technical", doc_kind="technical"), first, second], "the sealed body is not the receipt of that session, by its id, its day or its kind"),
        ([dict(body, doc_class="of record"), first, second], "the sealed body is not the receipt of that session, by its id, its day or its kind"),
        ([dict(body, kind="economic"), first, second], "the sealed body is not the receipt of that session, by its id, its day or its kind"),
        ([dict(body, written_at="1798109179000000"), first, second], "a seal was written before its body"),
        ([dict(body, written_at=None), first, second], "a seal was written before its body"),
        ([dict(body, plan_date="2026-12-09"), first, second], "its receipt holds no rows of a cut of that day"),
        ([dict(body, state="empty"), first, second], "its receipt holds no rows of a cut of that day"),
        ([dict(body, cut_rows=None), first, second], "its receipt holds no rows of a cut of that day"),
        ([dict(body, cut_rows="[]"), first, second], "its receipt holds no rows of a cut of that day"),
        ([dict(body, cut_rows="{not json"), first, second], "its receipt holds no rows of a cut of that day"),
        ([dict(body, header="0" * 64), first, second], "its receipt's columns are not the ledger's 28"),
        ([dict(body, cut_rows=json.dumps(narrow)), first, second], "its receipt's columns are not the ledger's 28"),
        ([dict(body, cut_rows=json.dumps(short)), first, second], "the backup holds 3 row(s) of the day and the receipt 2")]
    for answer, fault in cases:
        assert V.receipt_faults(rows, answer, ONE)[0] == ["session %s: %s" % (day, fault), "0 session(s) reconciled with 0 row(s); 1 with 3 are needed"], fault
    wrong_id = dict(body, receipt_id=day + "-" + "d" * 32)                                         # an id that is not the one its day and digest give
    got = V.receipt_faults(rows, [wrong_id, dict(first, receipt_id=wrong_id["receipt_id"]), dict(second, receipt_id=wrong_id["receipt_id"])], ONE)[0]
    assert got[0] == "session %s: the sealed body is not the receipt of that session, by its id, its day or its kind" % day
    assert V.receipt_faults(rows, receipt(rows, "2026-12-10"), NEED)[0] == [
        "session 2026-12-08: its seals are not the two expected, once each (0 seal(s) of 0 kind(s))", "1 session(s) reconciled with 2 row(s); 2 with 5 are needed"]
    assert V.receipt_faults(rows, receipts(rows), dict(NEED, rows=57))[0] == ["2 session(s) reconciled with 5 row(s); 2 with 57 are needed"]
    for answer, _fault in cases:
        for f in V.receipt_faults(rows, answer, ONE)[0]:
            assert "ZZ" not in f and "trial" not in f and "12.5" not in f


@pytest.mark.parametrize("column", S.CUT_COLUMNS)
def test_v14b_a_changed_cell_of_any_of_the_24_columns_differs_from_the_receipt(column):
    rows = ledger()
    answer = receipts(rows, ["2026-12-08"])
    changed = ledger()
    changed[1][COL[column]] = {"Plan Date": "2026-12-08", "Rank": "7", "Qty": "3", "Entry": "7.26"}.get(column, "77.5" if column in S.NUMBER_COLUMNS else "another value")
    if column == "Plan Date":                                                                       # a row that leaves its day is a row less
        changed[1][COL[column]] = "2026-12-09"
        assert V.receipt_faults(changed, answer, ONE)[0][0] == "session 2026-12-08: the backup holds 2 row(s) of the day and the receipt 3"
        return
    assert V.receipt_faults(changed, answer, ONE)[0] == ["cells differ from the receipts: %s 1" % column], column


def test_v14c_rows_in_another_order_and_forgiven_numbers_differ_from_the_receipt():
    rows = ledger()
    answer = receipts(rows, ["2026-12-08"])
    swapped = ledger()
    swapped[1], swapped[2] = swapped[2], swapped[1]
    assert V.receipt_faults(swapped, answer, ONE)[0][0].startswith("cells differ from the receipts: Rank 2, Symbol 2, Name 2")
    for column, value in (("Qty", "40.0000003"), ("Rank", "1.9"), ("Entry", "12.5x"), ("Score", "81.5 "), ("Ccy", None)):
        forgiven = ledger()
        forgiven[0][COL[column]] = value
        assert V.receipt_faults(forgiven, answer, ONE)[0] == ["cells differ from the receipts: %s 1" % column], column


# ---------------------------------------------------------------------------------------------------------------- SQL
def test_v15_the_evidence_is_two_selects_and_no_name_or_label_leaves_as_text():
    from scripts import evidence_board as E
    named = pin()["evidence"]["plan_table"]
    plans, rec = V.sql_plan_table("p.d", named), V.sql_receipts("p.d", ["2026-12-24", "2026-12-31"])
    assert "`p.d.paper_book_plans`" in plans and "snapshot_date = '2026-12-10' AND captured_at = TIMESTAMP '2026-12-10T07:00:16.000000Z' AND run_id = '777'" in plans
    assert "SHA256(IFNULL(ANY_VALUE(labels), ''))" in plans and "SHA256(CONCAT(CAST(plan_date AS STRING), '|', kind, '|', symbol))" in plans
    selected = plans.split(" FROM ")[0]
    assert " labels," not in selected and "ANY_VALUE(labels) AS" not in selected and "ANY_VALUE(symbol)" not in selected and "status" not in selected
    assert rec.count("`p.d.decision_receipts`") == 1 and "IN ('2026-12-24', '2026-12-31')" in rec and "row_kind IN ('body', 'seal')" in rec
    assert "IF(o IN (0, 1, 2, 3, 4, 6, 7, 8, 9, 10, 22, 23, 24, 25, 26, 27), TO_HEX(SHA256(" in rec and "TO_HEX(SHA256(body)) = sha256" in rec
    assert "cut.original.rows" in rec and "$.evidence.publication.cut.original'" not in rec and " body," not in rec and "body AS" not in rec    # the body itself is not returned

    class Session:
        def __init__(self):
            self.sent = []

        def post(self, url, **kw):
            self.sent.append(kw["json"]["query"])
            return type("R", (), {"status_code": 200, "json": lambda s: {"jobComplete": True, "schema": {"fields": []}, "rows": []}})()
    session = Session()
    for sql in (plans, rec):
        assert E.bq_query(session, "p", "US", sql) == []                                           # its own guard takes both: no word of a write
    assert session.sent == [plans, rec]
    for bad in ({}, dict(named, snapshot_date="2026-12-1"), dict(named, captured_at="x' OR '1'='1"), dict(named, run_id="7 OR 1=1"), dict(named, run_id="")):
        with pytest.raises(ValueError):
            V.sql_plan_table("p.d", bad)
    for bad in ([], ["2026-12-24", "x' OR '1'='1"], ["2026-12-1"]):
        with pytest.raises(ValueError):
            V.sql_receipts("p.d", bad)


# ------------------------------------------------------------------------------------------------------ workbook files
def _workbook(tmp_path, rows, tab="_Daily_Plan", head=H, hidden=True, name="book.xlsx", dress=None):
    openpyxl = pytest.importorskip("openpyxl")
    book = openpyxl.Workbook()
    book.active.title = "Cover"
    sheet = book.create_sheet(tab)
    if hidden:
        sheet.sheet_state = "hidden"
    sheet.append(list(head))
    for r in rows:
        sheet.append(list(r))
    if dress:
        dress(sheet)
    path = tmp_path / name
    book.save(str(path))
    return path


def _rezip(path, change, part="xl/worksheets/sheet2.xml"):
    """The same file with one part rewritten - what no spreadsheet program would write, and a reader must not pass unseen."""
    out = path.with_name("changed_" + path.name)
    with zipfile.ZipFile(str(path)) as src, zipfile.ZipFile(str(out), "w", zipfile.ZIP_DEFLATED) as dst:
        for item in src.infolist():
            data = src.read(item.filename)
            if item.filename == part:
                text = data.decode("utf-8")
                changed = change(text)
                assert changed != text, "the change did not apply"
                data = changed.encode("utf-8")
            dst.writestr(item, data)
    return out


def _leaks(said, *secrets):
    """What a stream must not hold: a warning of the workbook library (it quotes a cell's place and value), or one of the given values."""
    both = said.out + said.err if hasattr(said, "out") else said
    return [w for w in ("Warning", "Cell ", "is marked as a date") + tuple(secrets) if w in both]


def _same_grid(got, rows):
    """Cell for cell: the same text, or the same number (a file keeps 9.0 as 9, and 0.1 + 0.2 as 0.3)."""
    def same(x, y):
        return x == y or (isinstance(x, (int, float)) and isinstance(y, (int, float)) and not isinstance(x, bool) and abs(float(x) - float(y)) <= 1e-12)
    return len(got) == len(rows) and all(len(a) == len(b) == 29 and all(same(x, y) for x, y in zip(a, b)) for a, b in zip(got, rows))


def test_v16_the_tab_is_read_as_the_file_holds_it(tmp_path):
    rows = ledger()
    path = _workbook(tmp_path, rows)
    head, got, seen = V.read_ledger(path, "_Daily_Plan")
    assert tuple(head) == H and _same_grid(got, rows) and isinstance(got[0][COL["Entry"]], str) and isinstance(got[5][COL["Entry"]], (int, float))
    assert seen == {"tabs": 2, "state": "hidden", "after_gap": 0, "beyond": 0, "over": 0, "formulas": 0, "errors": 0, "cell_warnings": 0, "open_notes": 0, "read_notes": 0}
    assert V.grid_order(path, "_Daily_Plan") == {"parts": 7, "rows_out": 0, "cells_out": 0}
    assert not _same_grid(got, rows[:-1]) and not _same_grid(got, [rows[0][:11] + ["12.6"] + rows[0][12:]] + rows[1:])
    gapped = rows[:2] + [[None] * 29] + rows[2:] + [[None] * 29, [None] * 29]
    head, got, seen = V.read_ledger(_workbook(tmp_path, gapped, hidden=False), "_Daily_Plan")
    assert _same_grid(got, rows) and seen["after_gap"] == 4 and seen["state"] == "visible"         # rows after a gap are read, and counted
    wide = [rows[0] + ["beyond"]] + rows[1:]
    assert V.read_ledger(_workbook(tmp_path, wide), "_Daily_Plan")[2]["beyond"] == 1
    assert V.read_ledger(_workbook(tmp_path, rows, head=list(H) + ["Extra"]), "_Daily_Plan")[0][-1] == "Extra"
    with pytest.raises(V.Unreadable, match="none is the ledger tab"):
        V.read_ledger(_workbook(tmp_path, rows, tab="Daily_Plan"), "_Daily_Plan")
    with pytest.raises(V.Unreadable, match="names 0 tab"):
        V.grid_order(_workbook(tmp_path, rows, tab="Daily_Plan"), "_Daily_Plan")
    junk = tmp_path / "junk.xlsx"
    junk.write_bytes(BYTES)
    for reader in (V.read_ledger, V.grid_order):
        with pytest.raises(V.Unreadable):
            reader(junk, "_Daily_Plan")


def test_v16b_a_size_the_sheet_understates_hides_no_row(tmp_path):
    rows = ledger()
    path = _workbook(tmp_path, rows)
    text = zipfile.ZipFile(str(path)).read("xl/worksheets/sheet2.xml").decode("utf-8")
    assert '<dimension ref="A1:AC7"' in text
    short = _rezip(path, lambda t: t.replace('<dimension ref="A1:AC7"', '<dimension ref="A1:AC5"'))                 # two rows beyond what the sheet declares
    import openpyxl
    blind = openpyxl.load_workbook(str(short), read_only=True)["_Daily_Plan"]
    assert len(list(blind.iter_rows())) == 5                                                       # the library, trusting the declared size, sees 4 rows of 6
    head, got, seen = V.read_ledger(short, "_Daily_Plan")
    assert _same_grid(got, rows) and V.grid_order(short, "_Daily_Plan")["parts"] == 7              # every row the file holds is read
    narrow = _rezip(path, lambda t: t.replace('<dimension ref="A1:AC7"', '<dimension ref="A1:C7"'))                 # columns beyond what the sheet declares
    assert _same_grid(V.read_ledger(narrow, "_Daily_Plan")[1], rows)


def test_v16c_a_row_or_a_cell_the_library_would_drop_unseen_is_counted(tmp_path):
    rows = ledger()
    path = _workbook(tmp_path, rows)
    twice = _rezip(path, lambda t: t.replace('<row r="7"', '<row r="6"').replace('r="A7"', 'r="A6"'))              # two rows of one number
    assert len(V.read_ledger(twice, "_Daily_Plan")[1]) < 6 and V.grid_order(twice, "_Daily_Plan")["rows_out"] == 1     # the library keeps one; the count says so
    back = _rezip(path, lambda t: t.replace('<row r="6"', '<row r="8"'))                                            # a row numbered after the one that follows it
    assert V.grid_order(back, "_Daily_Plan")["rows_out"] >= 1
    placed = _rezip(path, lambda t: t.replace('r="K3"', 'r="AZ3"'))                                                 # a cell placed after its row's last one
    assert V.grid_order(placed, "_Daily_Plan")["cells_out"] >= 1
    same = _rezip(path, lambda t: t.replace('r="K3"', 'r="J3"'))                                                    # two cells at one place
    assert V.grid_order(same, "_Daily_Plan")["cells_out"] == 1
    other = _rezip(path, lambda t: t.replace('r="K3"', 'r="K4"'))                                                   # a cell that says it stands on another row
    assert V.grid_order(other, "_Daily_Plan")["cells_out"] >= 1
    unnamed = _rezip(path, lambda t: t.replace('<row r="4"', '<row'))                                               # a row without its number
    assert V.grid_order(unnamed, "_Daily_Plan")["rows_out"] >= 1


def test_v16d_a_formula_an_error_and_a_cell_the_library_cannot_convert_are_seen_and_nothing_is_printed(tmp_path, capsys):
    rows = ledger()

    def formula(sheet):
        sheet["L3"] = "=1+6.25"                                                                    # a formula where an entry stands

    def error(sheet):
        sheet["U3"] = "#DIV/0!"                                                                    # an error where a score stands

    def bad_date(sheet):
        sheet["L3"] = 987654321012.5                                                               # a number no date can be, in a cell dressed as a date
        sheet["L3"].number_format = "yyyy-mm-dd"
    seen = V.read_ledger(_workbook(tmp_path, rows, dress=formula), "_Daily_Plan")[2]
    assert (seen["formulas"], seen["errors"], seen["cell_warnings"]) == (1, 0, 0)
    seen = V.read_ledger(_workbook(tmp_path, rows, dress=error), "_Daily_Plan")[2]
    assert (seen["formulas"], seen["errors"], seen["cell_warnings"]) == (0, 1, 0)
    import warnings
    with warnings.catch_warnings():
        warnings.simplefilter("error")                                                             # a warning that escaped the reader would fail this test
        head, got, seen = V.read_ledger(_workbook(tmp_path, rows, dress=bad_date), "_Daily_Plan")
    assert (seen["formulas"], seen["errors"], seen["cell_warnings"]) == (0, 1, 1) and got[1][COL["Entry"]] == "#VALUE!"
    assert S.row_faults(got[1]) == ["Entry"]
    said = capsys.readouterr()
    assert said.out == "" and _leaks(said, "987654321012", "L3") == []                             # neither stream got the cell's place or its value


# ---------------------------------------------------------------------------------------------------------- whole run
def _run(tmp_path, capsys, rows, table_rows=None, answer=None, files=None, book=None, argv=(), store=None, drop=(), **pin_over):
    data = (book if book is not None else _workbook(tmp_path, rows)).read_bytes()
    p = pin(size=len(data), sha256=hashlib.sha256(data).hexdigest())
    p.update(pin_over)
    for k in drop:
        p.pop(k)
    f = tmp_path / "pin.json"
    f.write_text(json.dumps(p), encoding="utf-8")
    m = meta(size=str(len(data)), md5Checksum=hashlib.md5(data).hexdigest(), sha256Checksum=hashlib.sha256(data).hexdigest())  # noqa: S324
    drive = store if store is not None else Drive([m] if files is None else files, data=data)
    asked = []

    def query(sql):
        asked.append(sql)
        if "paper_book_plans" in sql:
            return table(ledger()) if table_rows is None else table_rows                           # the comparison evidence is of the ledger as first written
        return receipts(ledger()) if answer is None else answer
    import warnings
    with warnings.catch_warnings():
        warnings.simplefilter("error")                                                             # a warning that escaped the script would fail the test
        code = V.main(["--pin", str(f), *argv], drive=drive, query=query)
    said = capsys.readouterr()
    return code, said.out, drive, asked, said.err


def test_v17_a_whole_backup_verifies_and_the_log_names_nothing(tmp_path, capsys, monkeypatch):
    monkeypatch.setenv("GITHUB_SHA", "0123456789abcdef0123456789abcdef01234567")
    rows = ledger()
    code, out, drive, asked, err = _run(tmp_path, capsys, rows)
    assert code == 0 and "VERIFIED" in out and "NOT VERIFIED" not in out and out.rstrip().endswith("Nothing was written.") and _leaks(err) == []
    assert [c[0] for c in drive.calls] == ["GET", "GET"] and drive.downloads == 1                 # one listing, one read, no write
    assert len(asked) == 2 and "paper_book_plans" in asked[0] and "run_id = '777'" in asked[0] and "decision_receipts" in asked[1]
    assert "commit 0123456789abcdef0123456789abcdef01234567; act: verification" in out
    assert "store: one file of the pinned name; the pinned object, not changed since" in out and "version 7; head revision sha256 " + REVISION in out
    assert "the pinned bytes, and the store's own" in out
    assert ("ledger: found among 2 tab(s), hidden; 29 heading(s); 6 row(s) of 3 plan date(s), 2026-12-08 to 2026-12-10; 1 pick(s), 4 pipeline, 1 diagnostic, "
            "0 of no known kind; its own part: 7 row(s), 0 out of order, 0 cell(s) out of place; 0 formula(s), 0 error cell(s), 0 cell warning(s)") in out
    assert "cells filled per column a cut writes: Plan Date 6, Cut At (Riyadh) 6," in out and "Qty 1," in out and "Filled" not in out and "Last Price" not in out
    assert "pinned day 2026-12-08: 3 row(s), 1 pick(s) (needed 3 and 1)" in out
    assert ("plan table, snapshot 2026-12-10 captured 2026-12-10T07:00:16.000000Z by run 777: 5 key(s) in the backup, 5 in the table, 5 matched (needed 5); "
            "differing cut fields: none") in out
    assert "receipts (sealed, not proved): 2 of 2 session(s) reconciled, 5 row(s) (needed 5), 24 column(s) each; 0 body(ies) without a seal did not count; differing cells: none" in out
    for secret in ("ZZA", "ZZB", "ZZC", "ZZD", "ZZE", "Fictional ZZ", "12.5", "7.25", "81.5", "trial 15", "50.50", "confirmation", "an invented note", FILE_ID, "rev-invented"):
        assert secret not in out, secret
    assert not list(tmp_path.glob("**/pinned_backup.xlsx"))                                       # the copy is gone when the run ends


def test_v18_another_object_is_not_downloaded_and_other_bytes_are_not_opened(tmp_path, capsys, monkeypatch):
    rows = ledger()
    for over in ({"file_id_sha256": "0" * 64}, {"store_version": "8"}, {"head_revision_sha256": "0" * 64}, {"created_time": "2027-01-01T03:52:54.925Z"}):
        code, out, drive, asked, _err = _run(tmp_path, capsys, rows, **over)
        assert code == 1 and "NOT as pinned" in out and "STOPPED before the download" in out and "NOT VERIFIED: " in out, over
        assert drive.downloads == 0 and len(drive.calls) == 1 and asked == [], over               # one listing: no byte read, BigQuery not asked
    code, out, drive, asked, _err = _run(tmp_path, capsys, rows, files=[meta(modifiedTime="2027-01-02T00:00:00.000Z")])
    assert code == 1 and "the file was changed after it was made" in out and drive.downloads == 0 and asked == []
    opened = []
    monkeypatch.setattr(V, "read_ledger", lambda *a: opened.append(a) or (_ for _ in ()).throw(AssertionError("the workbook was opened")))
    monkeypatch.setattr(V, "grid_order", lambda *a: opened.append(a) or (_ for _ in ()).throw(AssertionError("the workbook was opened")))
    book = _workbook(tmp_path, rows)
    data = book.read_bytes()
    m = meta(size=str(len(data)), md5Checksum=None, sha256Checksum=None)                           # a store that gives no digest: only the bytes read can tell
    code, out, drive, asked, _err = _run(tmp_path, capsys, rows, book=book, files=[m], sha256="f" * 64)
    assert code == 1 and "the SHA-256 of the bytes read is not the pinned one" in out and "STOPPED before the workbook was opened" in out
    assert drive.downloads == 1 and opened == [] and asked == []                                   # read once, not opened, BigQuery not asked
    flipped = bytearray(data)
    flipped[len(flipped) // 2] ^= 1                                                                # one bit of the file
    code, out, drive, asked, _err = _run(tmp_path, capsys, rows, book=book, store=Drive([meta(size=str(len(data)), md5Checksum=None, sha256Checksum=None)], data=bytes(flipped)),
                                         sha256=hashlib.sha256(data).hexdigest())
    assert code == 1 and "STOPPED before the workbook was opened" in out and opened == [] and asked == []
    code, out, drive, asked, _err = _run(tmp_path, capsys, rows, book=book, store=Drive([meta(size=str(len(data)), md5Checksum=None, sha256Checksum=None)], data=data + b"more"))
    assert code == 2 and "NOT READ: the store sent more bytes than the pinned size" in out and opened == [] and asked == []
    code, out, drive, asked, _err = _run(tmp_path, capsys, rows, files=[])
    assert code == 2 and "NOT READ: the store lists 0 file(s)" in out and asked == []
    code, out, drive, asked, _err = _run(tmp_path, capsys, rows, store=Drive([meta()], incomplete=True))
    assert code == 2 and "NOT READ: the store calls its listing incomplete" in out and drive.downloads == 0 and asked == []


def test_v19_the_discovery_verifies_nothing_and_the_verification_waits_for_it(tmp_path, capsys):
    rows = ledger()
    code, out, drive, asked, err = _run(tmp_path, capsys, rows, drop=V.DISCOVERED)
    assert code == 2 and "NOT READ: the pin lacks store_version and head_revision_sha256. The verification is refused" in out
    assert drive.calls == [] and asked == [] and "VERIFIED" not in out.replace("NOT VERIFIED", "")  # refused before any request
    code, out, drive, asked, err = _run(tmp_path, capsys, rows, argv=["--discover"], drop=V.DISCOVERED)
    assert code == 0 and len(drive.calls) == 1 and drive.downloads == 0 and asked == [] and _leaks(err) == []
    assert "act: PIN DISCOVERY ONLY" in out and "version not pinned yet; head revision sha256 not pinned yet" in out
    assert "store: one file of the pinned name; the pinned object, not changed since" in out and "version 7; head revision sha256 %s;" % REVISION in out
    assert len(REVISION) == 64 and "rev-invented" not in out and FILE_ID not in out                # the revision as a whole digest, never the id itself
    last = out.rstrip().splitlines()[-1]
    assert "PIN DISCOVERY ONLY: the listed file is the pinned object" in last and "NOTHING IS VERIFIED" in last and "Nothing was written." in last
    assert "VERIFIED:" not in out and "NOT VERIFIED:" not in out                                   # no verdict on the backup, either way
    code, out, drive, asked, err = _run(tmp_path, capsys, rows, argv=["--discover"])               # a discovery of a pin that already names both
    assert code == 0 and "version 7; head revision sha256 " + REVISION in out and drive.downloads == 0
    code, out, drive, asked, err = _run(tmp_path, capsys, rows, argv=["--discover"], drop=V.DISCOVERED, file_id_sha256="0" * 64)
    assert code == 1 and "NOT as pinned" in out and "PIN DISCOVERY ONLY: 1 fault(s) in what the store lists" in out and drive.downloads == 0
    bare = Drive([meta(version=None, headRevisionId=None)])
    code, out, drive, asked, err = _run(tmp_path, capsys, rows, argv=["--discover"], drop=V.DISCOVERED, store=bare, size=len(BYTES), sha256=hashlib.sha256(BYTES).hexdigest())
    assert code == 1 and "the store gives no version number or no head revision for the file" in out and "version not given; head revision sha256 not given" in out
    code, out, drive, asked, err = _run(tmp_path, capsys, rows, argv=["--discover"], drop=V.DISCOVERED, store=Drive([meta()], incomplete=True))
    assert code == 2 and "NOT READ: the store calls its listing incomplete" in out


WHOLE_RUN = [  # (what, row, column, value, what the log must say)
    ("entry 12.75 becomes 12.75x", 3, "Entry", "12.75x", ("1 row(s) do not hold what a ledger row may hold: Entry 1", "differing cut fields: entry 1")),
    ("rank 1 becomes 1.9", 3, "Rank", "1.9", ("1 row(s) do not hold what a ledger row may hold: Rank 1", "differing cut fields: rank 1")),
    ("the currency is removed", 3, "Ccy", None, ("differing cut fields: ccy 1",)),
    ("the currency is removed on a day with a receipt", 1, "Ccy", None, ("differing cut fields: ccy 1", "cells differ from the receipts: Ccy 1")),
    ("quantity 40 becomes 40.0000003", 0, "Qty", "40.0000003", ("1 row(s) do not hold what a ledger row may hold: Qty 1", "differing cut fields: qty 1", "cells differ from the receipts: Qty 1")),
    ("quantity 40 becomes the number 40.0000003", 0, "Qty", 40.0000003, ("1 row(s) do not hold what a ledger row may hold: Qty 1", "differing cut fields: qty 1")),
    ("a score the plan table does not keep", 1, "Score", "12", ("cells differ from the receipts: Score 1", "differing cut fields: none")),
    ("what a name waits for", 1, "Waiting For", "another word", ("cells differ from the receipts: Waiting For 1", "differing cut fields: none"))]


@pytest.mark.parametrize("what,at,column,value,says", WHOLE_RUN, ids=[m[0] for m in WHOLE_RUN])
def test_v20_a_changed_backup_against_unchanged_evidence_is_not_verified(tmp_path, capsys, what, at, column, value, says):
    changed = ledger()
    changed[at][COL[column]] = value
    code, out, _d, asked, err = _run(tmp_path, capsys, ledger(), book=_workbook(tmp_path, changed))
    assert code == 1 and "NOT VERIFIED: " in out and len(asked) == 2 and _leaks(err) == [], what
    for words in says:
        assert words in out, (what, words)
    assert _leaks(out + err, "40.0000003", "12.75x", "another word", "ZZ") == []


def test_v21_a_row_more_a_hidden_row_and_a_cell_that_is_no_value_are_not_a_pass(tmp_path, capsys):
    rows = ledger()
    broken = rows + [row("2026-12-10", "BROKEN", "3", "ZZF.XX", "1")]                               # an additional row of a kind nobody knows
    code, out, _d, _a, _e = _run(tmp_path, capsys, rows, book=_workbook(tmp_path, broken))
    assert code == 1 and "1 of no known kind" in out and "FAULT: 1 row(s) do not hold what a ledger row may hold: Kind 1" in out and "FAULT: the ledger holds 7 row(s); 6 are needed" in out
    hidden = _rezip(_workbook(tmp_path, rows + [row("2026-12-10", "PIPELINE", "3", "ZZF.XX", "1")]),
                    lambda t: t.replace('<dimension ref="A1:AC8"', '<dimension ref="A1:AC7"'))       # an additional row beyond the size the sheet declares
    code, out, _d, _a, _e = _run(tmp_path, capsys, rows, book=hidden)
    assert code == 1 and "FAULT: the ledger holds 7 row(s); 6 are needed" in out and "1 only in the backup, 0 only in the table" in out
    twice = _rezip(_workbook(tmp_path, rows), lambda t: t.replace('<row r="7"', '<row r="6"').replace('r="A7"', 'r="A6"'))
    code, out, _d, _a, _e = _run(tmp_path, capsys, rows, book=twice)
    assert code == 1 and "FAULT: 1 row(s) of the tab's own part are numbered out of order or twice" in out

    def formula(sheet):
        sheet["L3"] = "=1+6.25"

    def bad_date(sheet):
        sheet["L3"] = 987654321012.5
        sheet["L3"].number_format = "yyyy-mm-dd"
    code, out, _d, _a, err = _run(tmp_path, capsys, rows, book=_workbook(tmp_path, rows, dress=formula))
    assert code == 1 and "FAULT: 1 cell(s) hold a formula" in out and "1+6.25" not in out + err
    code, out, _d, _a, err = _run(tmp_path, capsys, rows, book=_workbook(tmp_path, rows, dress=bad_date))
    assert code == 1 and "FAULT: 1 cell(s) hold an error" in out and "FAULT: the reader warned about 1 cell(s)" in out and "Entry 1" in out
    assert _leaks(out + err, "987654321012", "L3") == []                                            # neither stream got the cell's place or its value
    code, out, _d, asked, _e = _run(tmp_path, capsys, rows, book=_workbook(tmp_path, rows, tab="Daily_Plan"))
    assert code == 2 and "NOT READ: the file names 0 tab(s) of the ledger's name" in out and asked == []
    code, out, _d, asked, _e = _run(tmp_path, capsys, rows, book=_workbook(tmp_path, rows, head=H[:-1]))
    assert code == 1 and "28 heading(s)" in out and "STOPPED: without the ledger's columns no row can be compared" in out and asked == []
    code, out, _d, _a, _e = _run(tmp_path, capsys, rows, book=_workbook(tmp_path, rows[1:]))
    assert code == 1 and "the pinned day holds 2 row(s) and 0 pick(s); 3 and 1 are needed" in out and "0 only in the backup, 1 only in the table" in out \
        and "session 2026-12-08: the backup holds 2 row(s) of the day and the receipt 3" in out
    code, out, _d, _a, _e = _run(tmp_path, capsys, rows, book=_workbook(tmp_path, [r for r in rows if r[0] != "2026-12-09"]))
    assert code == 1 and "the ledger runs from 2026-12-08 to 2026-12-10 over 2 plan date(s); 2026-12-08 to 2026-12-10 over 3 are needed" in out
    code, out, _d, _a, _e = _run(tmp_path, capsys, rows, table_rows=table(rows)[1:])
    assert code == 1 and "1 only in the backup, 0 only in the table" in out and "receipts (sealed, not proved): 2 of 2" in out
    code, out, _d, _a, _e = _run(tmp_path, capsys, rows, answer=receipt(rows, "2026-12-08"))
    assert code == 1 and "session 2026-12-10: its seals are not the two expected" in out and "1 of 2 session(s) reconciled" in out
    code, out, _d, _a, _e = _run(tmp_path, capsys, rows, answer=receipt(rows, "2026-12-08")[:2] + receipt(rows, "2026-12-10"))      # one seal on a session
    assert code == 1 and "session 2026-12-08: its seals are not the two expected, once each (1 seal(s) of 1 kind(s))" in out


def test_v22_the_script_holds_no_write_and_the_workflow_runs_the_dispatched_commit_of_main():
    src = (ROOT / "scripts" / "plan_ledger_backup_verify.py").read_text(encoding="utf-8")
    code = src.split('"""', 2)[2]                                                                  # below the header's prose
    for word in (".post(", ".put(", ".patch(", ".delete(", "run_restore_test", "drive_ensure_app_folder", "append_run_log",
                 "upload", "gspread", "_Run_Log", "subprocess", "os.system", "data_only=True", "time.sleep"):
        assert word not in code, word
    assert "reset_dimensions()" in code and "data_only=False" in code and "catch_warnings(record=True)" in code
    flow = (ROOT / ".github" / "workflows" / "plan_ledger_backup_verify.yml").read_text(encoding="utf-8")
    on = flow.split("\non:", 1)[1]
    assert "workflow_dispatch:" in on and "schedule" not in on and "upload-artifact" not in flow and "contents: read" in flow and "restore" not in on
    assert "ref: ${{ github.sha }}" in flow and "ref: main" not in flow                             # the dispatched commit, not whatever main is when the job starts
    assert 'test "$GITHUB_REF" = "refs/heads/main"' in flow and 'test "$(git rev-parse HEAD)" = "$GITHUB_SHA"' in flow
    assert "options:" in on and "- discover" in on and "- verify" in on and "default: discover" in on
    assert "python scripts/plan_ledger_backup_verify.py --discover" in flow and flow.count("python scripts/plan_ledger_backup_verify.py") == 2
    discover = flow.split("python scripts/plan_ledger_backup_verify.py --discover")[0].rsplit("- name:", 1)[1]
    assert "GOOGLE_SHEETS_CREDENTIALS" not in discover and "TFB_BACKUP_OAUTH_REFRESH_TOKEN" in discover       # a discovery gets no key of BigQuery
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_plan_ledger_backup_verify.py" in ci and "tests/test_plan_ledger_shape.py" in ci
