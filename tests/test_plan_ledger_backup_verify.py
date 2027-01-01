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
                      "receipts": {"sessions": list(SESSIONS), "doc_class": "rehearsal", "doc_kind": "economic", "body_kind": "rehearsal-economic",
                                   "seal_kinds": list(SEALS), "rows": 5}}}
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


def document(rows, day):
    """A receipt's document as the plan writes it: the day's rows as the workbook showed them at the cut - every cell text, the later
    columns blank."""
    return {"session": day, "class": "rehearsal", "kind": "economic", "evidence": {"publication": {"plan_date": day, "cut": {"state": "cut", "original": {
        "header": list(H[:28]), "rows": [["" if H[i] in PP.MUTABLE else shown(c) for i, c in enumerate(r[:28])] for r in rows if r[0] == day]}}}}}


def original(doc):
    return doc["evidence"]["publication"]["cut"]["original"]


def stored(rows, day, change=None, at=1798109172436000, kind="rehearsal-economic", seals=SEALS):
    """The rows of the receipts table for one receipt of a session: its body - whose digest is recomputed over whatever the body says -
    and its seals, bound to that body. `change` alters the document before it is written."""
    doc = document(rows, day)
    if change:
        change(doc)
    body = json.dumps(doc, ensure_ascii=False)
    digest = hashlib.sha256(body.encode("utf-8")).hexdigest()
    name = {"session": day, "receipt_id": PP.receipt_name(day, digest), "sha256": digest}
    return [dict(name, row_kind="body", kind=kind, written_at=at, body=body)] + [dict(name, row_kind="seal", kind=k, written_at=at + 4000000, body=None) for k in seals]


def sealing(body_row, kind, at=1798109176436000):
    return {"session": body_row["session"], "receipt_id": body_row["receipt_id"], "sha256": body_row["sha256"], "row_kind": "seal", "kind": kind, "written_at": at, "body": None}


def _at(doc, *path):
    for key in path:
        if not isinstance(doc, dict) or key not in doc:
            return None
        doc = doc[key]
    return doc


def _scalar(v):
    """JSON_VALUE: a string as it is, a number or a truth value as its JSON text, anything else NULL."""
    return v if isinstance(v, str) else json.dumps(v) if isinstance(v, (bool, int, float)) else None


def answered(table, need=None):
    """V.sql_receipts' answer for rows of the receipts table, computed the way BigQuery computes it: every value a string or None. The
    model was run against BigQuery on eighteen bodies; test_v15b holds BigQuery's own answers."""
    need = need or NEED
    plain = re.compile(V.PLAIN_OR_EMPTY[1:-1])
    out = []
    for r in table:
        if r["session"] not in need["sessions"] or r["row_kind"] not in ("body", "seal"):
            continue
        a = {"session": r["session"], "row_kind": r["row_kind"], "kind": r["kind"], "receipt_id": r["receipt_id"], "sha256": r["sha256"], "written_at": str(r["written_at"])}
        a.update(dict.fromkeys(V.RECEIPT_FLAGS + V.RECEIPT_COUNTS + ("cut_rows",)))
        if r["row_kind"] == "body":
            try:
                doc = json.loads(r["body"])
            except ValueError:
                doc = None
            head, cut = (_at(doc, "evidence", "publication", "cut", "original", part) for part in ("header", "rows"))
            head, cut = (v if isinstance(v, list) else [] for v in (head, cut))
            counts = {"head_n": len(head), "head_off": sum(1 for o, h in enumerate(head) if not isinstance(h, str) or o >= 28 or h != H[o]), "cut_n": len(cut),
                      "rows_off": sum(1 for row_ in cut if not isinstance(row_, list) or len(row_) != 28),
                      "cells_off": sum(1 for row_ in cut if isinstance(row_, list) for c in row_ if not isinstance(c, str))}
            flags = {"whole": hashlib.sha256(r["body"].encode("utf-8")).hexdigest() == r["sha256"], "session_ok": _scalar(_at(doc, "session")) == r["session"],
                     "class_ok": _scalar(_at(doc, "class")) == need["doc_class"], "kind_ok": _scalar(_at(doc, "kind")) == need["doc_kind"],
                     "plan_date_ok": _scalar(_at(doc, "evidence", "publication", "plan_date")) == r["session"],
                     "state_ok": _scalar(_at(doc, "evidence", "publication", "cut", "state")) == "cut"}
            a.update({k: "true" if v else "false" for k, v in flags.items()})
            a.update({k: str(v) for k, v in counts.items()})
            if (counts["head_n"], counts["head_off"], counts["rows_off"], counts["cells_off"]) == (28, 0, 0, 0):      # only a layout that is the ledger's is projected
                a["cut_rows"] = json.dumps([{"c": [c if o not in V.HASHED_OFFSETS and plain.fullmatch(c) else hashlib.sha256(c.encode("utf-8")).hexdigest()
                                                   for o, c in enumerate(row_)]} for row_ in cut])
        out.append(a)
    return out


def receipts(rows, sessions=SESSIONS, need=None):
    """The answer for whole receipts of these sessions."""
    return answered([r for d in sessions for r in stored(rows, d)], need)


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


SEEN = {"tabs": 2, "state": "hidden", "after_gap": 0, "beyond": 0, "over": 0, "formulas": 0, "errors": 0, "warnings": 0, "warned_at": [], "notes": 0,
        "housekeeping": 0, "parts": 7, "rows_out": 0, "cells_out": 0}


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


def test_v02_the_repository_pin_is_whole_names_no_object_id_and_holds_what_the_discovery_read():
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
    assert ev["receipts"] == {"sessions": ["2026-12-24", "2026-12-28", "2026-12-29", "2026-12-30", "2026-12-31"], "doc_class": "rehearsal", "doc_kind": "economic",
                              "body_kind": "rehearsal-economic", "seal_kinds": ["rehearsal-primary", "rehearsal-rebound_list"], "rows": 57}
    assert re.fullmatch(r"[0-9a-f]{64}", p["file_id_sha256"]) and "drive.google" not in text and '"id"' not in text and "@" not in text
    assert set(V.DISCOVERED) <= set(p)                                                              # known from the store alone: the discovery of 1 Jan read them
    assert p["store_version"] == "2" and p["head_revision_sha256"] == "7f9252ee6988bab629078fb0417467e34e9fb6586932d7df9cdec3ccc7ca5395"
    assert "53212618436" in p["sources"] and "verified nothing" in p["sources"] and "md5" not in p   # where they come from; a discovery is no verification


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
    lambda p: p["evidence"]["receipts"].update(doc_class="invalid"), lambda p: p["evidence"]["receipts"].pop("doc_class"), lambda p: p["evidence"]["receipts"].pop("doc_kind"),
    lambda p: p["evidence"]["receipts"].update(doc_kind="technical"), lambda p: p["evidence"]["receipts"].update(body_kind="economic"),
    lambda p: p["evidence"]["receipts"].update(doc_class="of record"), lambda p: p["evidence"]["receipts"].update(doc_kind="x' OR '1'='1"),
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
def test_v08_a_cell_is_compared_as_written_on_both_sides_and_nothing_is_rounded():
    assert V.same_whole("40", "40") and V.same_whole(40, "40") and V.same_whole(40.0, "40") and V.same_whole(None, None) and V.same_whole("", None)
    for mine, theirs in (("40.0000003", "40"), (40.0000003, "40"), ("40", "41"), ("1.9", "1"), (1.9, "1"), ("40x", "40"), ("40 ", "40"), (None, "40"), ("40", None),
                         ("", "0"), ("40", "n/a"), (True, "1"), ("040", "40"),
                         ("40", "4,0"), ("40", "40.0"), ("40", " 40"), ("40", "040"), ("40", ""), ("", ""), ("40", 40), ("40", True)):     # the table's side, as strictly
        assert not V.same_whole(mine, theirs), (mine, theirs)
    assert V.same_shown("12.5", "12.5") and V.same_shown(12.5, "12.5") and V.same_shown("12", "12.0") and V.same_shown(None, None) and V.same_shown("", None)
    assert V.same_shown(0.1 + 0.2, "0.3") and V.same_shown(12.345678901234, "12.3456789")            # a number cell holds more digits than the workbook shows
    assert V.same_shown("0.00001", "1.0E-5") and V.same_shown("12500000", "1.25E7")                   # a FLOAT as BigQuery answers it
    for mine, theirs in (("12.75x", "12.75"), ("12.75", "12.76"), (12.345678901234, "12.34568"), ("1,275", "1275.0"), ("1e1", "10.0"), (" 12.5", "12.5"), ("012.5", "12.5"),
                         (None, "12.5"), ("12.5", None), ("", "0.0"), ("12.5", "n/a"), ("1234567", "1234568.0"),
                         ("12.5", "1,2.5"), ("12.5", "12.5 "), ("12.5", "NaN"), ("12.5", "Infinity"), ("12.5", ""), ("", ""), ("12.5", 12.5), ("12.5", "012.5")):
        assert not V.same_shown(mine, theirs), (mine, theirs)
    assert V.same_text("USD", "USD") and V.same_text(None, None) and V.same_text("", None) and V.same_text(None, "")
    for mine, theirs in (("USD", "usd"), ("USD", None), (None, "USD"), ("USD", "USD "), ("7", 7), (7, "7"), ("USD", ["USD"])):
        assert not V.same_text(mine, theirs), (mine, theirs)
    digest = hashlib.sha256("a name".encode()).hexdigest()
    assert V.same_cut_cell("Name", "a name", digest) and V.same_cut_cell("Name", " a name ", digest) and not V.same_cut_cell("Name", "another", digest)
    assert V.same_cut_cell("Labels", None, V.EMPTY) and not V.same_cut_cell("Labels", "a label", V.EMPTY) and not V.same_cut_cell("Labels", None, None)
    assert V.same_cut_cell("Qty", "40", "40") and V.same_cut_cell("Qty", 40.0, "40") and V.same_cut_cell("Qty", None, "") and not V.same_cut_cell("Qty", "40.0000003", "40")
    assert V.same_cut_cell("Rank", "2", "2") and not V.same_cut_cell("Rank", "1.9", "2") and not V.same_cut_cell("Rank", "1.9", "1")
    assert V.same_cut_cell("Entry", 12.345678901234, "12.3456789") and not V.same_cut_cell("Entry", "12.75x", "12.75") and not V.same_cut_cell("Entry", None, "12.75")
    for column, mine, theirs in (("Qty", "40", "4,0"), ("Entry", "12.5", "1,2.5"), ("Rank", "1", "01"), ("Qty", "40", "40.0"), ("Qty", "40", " 40"), ("Entry", "12.5", "12.5 "),
                                 ("Entry", "12.5", "1.25e1"), ("Qty", "40", 40), ("Qty", None, None), ("Qty", "40", ""), ("Qty", "", "40"), ("Entry", "12.5", "0" * 64)):
        assert not V.same_cut_cell(column, mine, theirs), (column, mine, theirs)                    # the receipt's side, as strictly: no comma, no leading zero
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
                       ("rows_out", "2 row(s) of the tab's own part are numbered out of order or twice"),
                       ("cells_out", "2 cell(s) of the tab's own part are placed out of order, twice or on another row")):
        assert words in V.ledger_faults(H, ledger(), dict(SEEN, **{key: 2}), need)[0], key
    assert V.ledger_faults(H, ledger(), dict(SEEN, notes=5, housekeeping=3), need)[0] == []         # notes about the file's dress are counted, not faults
    assert V.ledger_faults(H, ledger(), dict(SEEN, warnings=2, warned_at=["UserWarning at worksheet/_reader.py:223"]), need)[0] == [
        "the reader gave 2 warning(s) that are not known to be harmless: UserWarning at worksheet/_reader.py:223"]
    assert V.ledger_faults(H, ledger(), dict(SEEN, warnings=1), need)[0] == ["the reader gave 1 warning(s) that are not known to be harmless: place unknown"]
    twice = ledger()[:1] + [list(ledger()[0])] + ledger()[1:]                                       # the first pick once more
    assert "1 row(s) repeat the plan date, the kind and the symbol of another row" in V.ledger_faults(H, twice, dict(SEEN, parts=8), need)[0]
    recut = ledger()
    recut[2][COL["Cut At (Riyadh)"]] = "2026-12-08 09:15"                                           # two cut times on one plan date
    assert V.ledger_faults(H, recut, SEEN, need)[0] == ["1 plan date(s) hold more than one cut time, source render or cut quality"]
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
    body = answered(stored(rows, "2026-12-08"))[0]
    cut = json.loads(body["cut_rows"])[0]["c"]
    assert cut[COL["Entry"]] == "12.5" and cut[COL["Qty"]] == "40" and cut[COL["Status"]] == V.EMPTY == hashlib.sha256(b"").hexdigest()       # a later column was blank at the cut
    assert re.fullmatch(r"[0-9a-f]{64}", cut[COL["Labels"]]) and re.fullmatch(r"[0-9a-f]{64}", cut[COL["Symbol"]])
    said = json.dumps(answered(stored(rows, "2026-12-08")))
    for text in ("trial", "ZZA", "Fictional", "evidence rule", "confirmation", "rehearsal\"", "economic\"", "VERIFIED", "PICK", "USD"):
        assert text not in said.replace('"kind": "rehearsal-economic"', "").replace('"kind": "rehearsal-', ""), text      # of a body nothing leaves as text but plain numbers
    assert (body["head_n"], body["head_off"], body["cut_n"], body["rows_off"], body["cells_off"]) == ("28", "0", "3", "0", "0")
    good = stored(rows, "2026-12-08")
    for change in (lambda d: d.update(note="an earlier try"), lambda d: original(d)["rows"].pop(), lambda d: original(d).pop("header"), lambda d: d.update({"class": "invalid"})):
        abandoned = stored(rows, "2026-12-08", change, seals=())                                   # a body that got no seal does not count:
        for table in (good + abandoned, good + abandoned + abandoned, abandoned + good):
            faults, c = V.receipt_faults(rows, answered(table, ONE), ONE)                          # neither evidence nor a fault
            assert faults == [] and c["abandoned"] == len(table) - 3 and (c["sessions"], c["rows"]) == (1, 3)
    extra = [r for d in SESSIONS + ["2026-12-09"] for r in stored(rows, d)]
    assert V.receipt_faults(rows, answered(extra), NEED)[0] == []                                  # a session the pin does not name is not read


def test_v14_every_fault_of_a_sessions_receipt_rows_is_a_fault_that_names_no_share():
    rows = ledger()
    day = "2026-12-08"
    body, first, second = stored(rows, day)
    other = stored(rows, day, lambda d: d.update(note="another body"))[0]
    cases = [
        ([], "its seals are not the two expected, once each (0 seal(s) of 0 kind(s))"),
        ([body], "its seals are not the two expected, once each (0 seal(s) of 0 kind(s))"),                                    # a body without a seal is no evidence
        ([body, first], "its seals are not the two expected, once each (1 seal(s) of 1 kind(s))"),                            # one seal is not enough
        ([body, first, dict(first)], "its seals are not the two expected, once each (2 seal(s) of 1 kind(s))"),               # a kind committed twice
        ([body, first, second, dict(second)], "its seals are not the two expected, once each (3 seal(s) of 2 kind(s))"),      # a duplicate commitment
        ([body, first, second, sealing(body, "rehearsal-other")], "its seals are not the two expected, once each (3 seal(s) of 3 kind(s))"),
        ([body, first, sealing(body, "rehearsal-other")], "its seals are not the two expected, once each (2 seal(s) of 2 kind(s))"),
        ([body, other, first, sealing(other, SEALS[1])], "its seals name 2 receipts"),                                       # the two lists sealed two bodies
        ([body, first, sealing(other, SEALS[1])], "its seals name 2 receipts; 1 seal(s) name no receipt body"),                # a conflict, and an orphan seal
        ([first, second], "2 seal(s) name no receipt body"),                                                                  # orphan seals
        ([body, dict(first, sha256="c" * 64), dict(second, sha256="c" * 64)], "2 seal(s) name no receipt body"),               # the seals name another digest
        ([body, dict(body), first, second], "a sealed receipt body stands 1 time(s) too many"),                               # duplicate receipt evidence
        ([dict(body, body=body["body"] + " "), first, second], "the sealed body's digest is not its own"),                    # a body changed after it was sealed
        ([dict(body, kind="economic"), first, second], "the sealed body is not the receipt of that session, by its id, its day, its class or its kind"),
        ([dict(body, kind="rehearsal-technical"), first, second], "the sealed body is not the receipt of that session, by its id, its day, its class or its kind"),
        ([dict(body, written_at=first["written_at"] + 1), first, second], "a seal was written before its body")]
    for table, fault in cases:
        assert V.receipt_faults(rows, answered(table, ONE), ONE)[0] == ["session %s: %s" % (day, fault), "0 session(s) reconciled with 0 row(s); 1 with 3 are needed"], fault
    wrong_id = day + "-" + "d" * 32                                                                # an id that is not the one its day and digest give
    got = V.receipt_faults(rows, answered([dict(r, receipt_id=wrong_id) for r in (body, first, second)], ONE), ONE)[0]
    assert got[0] == "session %s: the sealed body is not the receipt of that session, by its id, its day, its class or its kind" % day
    assert V.receipt_faults(rows, answered(stored(rows, "2026-12-10")), NEED)[0] == [
        "session 2026-12-08: its seals are not the two expected, once each (0 seal(s) of 0 kind(s))", "1 session(s) reconciled with 2 row(s); 2 with 5 are needed"]
    assert V.receipt_faults(rows, receipts(rows), dict(NEED, rows=57))[0] == ["2 session(s) reconciled with 5 row(s); 2 with 57 are needed"]
    for table, _fault in cases:
        for f in V.receipt_faults(rows, answered(table, ONE), ONE)[0]:
            assert "ZZ" not in f and "trial" not in f and "12.5" not in f


def _doc(**change):
    return lambda d: d.update(change)


def _cell(at, column, value):
    return lambda d: original(d)["rows"][at].__setitem__(COL[column], value)


def _one(rows, change, kind="rehearsal-economic"):
    """The faults of one session whose receipt was written with `change` - its digest recomputed, both seals bound to it."""
    return V.receipt_faults(rows, answered(stored(rows, "2026-12-08", change, kind=kind), ONE), ONE)[0]


NOT_THE_RECEIPT = "session 2026-12-08: the sealed body is not the receipt of that session, by its id, its day, its class or its kind"
NOT_THE_LAYOUT = "session 2026-12-08: its receipt's layout is not the ledger's: 28 headings, each its own, and rows of 28 text cells"
NO_CUT = "session 2026-12-08: its receipt holds no rows of a cut of that day"


def test_v14a_the_class_and_the_kind_of_a_receipt_are_the_pinned_ones_exactly():
    rows = ledger()
    assert _one(rows, None) == [] and _one(rows, _doc(**{"class": "rehearsal"})) == []
    for klass in ("invalid", "of record", "Rehearsal", "rehearsal ", "", None, True, 1, ["rehearsal"], {"is": "rehearsal"}):
        assert _one(rows, _doc(**{"class": klass}))[0] == NOT_THE_RECEIPT, klass                   # not "anything but of record"
    assert _one(rows, lambda d: d.pop("class"))[0] == NOT_THE_RECEIPT                               # a missing class is no rehearsal
    assert _one(rows, _doc(**{"class": "of record"}), kind="economic")[0] == NOT_THE_RECEIPT        # a decision of record, stored as one
    for kind in ("technical", "Economic", "", None, 7):
        assert _one(rows, _doc(kind=kind))[0] == NOT_THE_RECEIPT, kind
    assert _one(rows, _doc(kind="technical"), kind="rehearsal-technical")[0] == NOT_THE_RECEIPT     # a technical day, stored as one
    for session in ("2026-12-09", "", None, 20261208):
        assert _one(rows, _doc(session=session))[0] == NOT_THE_RECEIPT, session
    of_record = dict(ONE, doc_class="of record", body_kind="economic")                              # a pin that names a decision of record
    table = stored(rows, "2026-12-08", _doc(**{"class": "of record"}), kind="economic", seals=["primary", "rebound_list"])
    assert V.receipt_faults(rows, answered(table, of_record), dict(of_record, seal_kinds=["primary", "rebound_list"]))[0] == []
    assert V.receipt_faults(rows, answered(stored(rows, "2026-12-08"), of_record), of_record)[0][0] == NOT_THE_RECEIPT    # and then a rehearsal is not it


def test_v14b_a_receipt_is_read_as_strictly_as_the_workbook():
    rows = ledger()
    assert _one(rows, None) == []
    for column, value in (("Qty", "4,0"), ("Entry", "1,2.5"), ("Rank", "01"), ("Qty", "40.0"), ("Qty", " 40"), ("Qty", "+40"), ("Entry", "12.50x"), ("Entry", "012.5"),
                          ("Score", "8,1.5"), ("Entry", "1.25e1"), ("Qty", "4e1"), ("Entry", ""), ("Qty", "")):
        assert _one(rows, _cell(0, column, value)) == ["cells differ from the receipts: %s 1" % column], (column, value)     # the workbook holds 40, 12.5, 1 and 81.5
    for value in ({"a": "an invented secret"}, None, 40, 12.5, True, ["40"]):                       # a cell that is no JSON string
        for column in ("Waiting For", "Qty", "Labels"):
            assert _one(rows, _cell(0, column, value)) == [NOT_THE_LAYOUT, "0 session(s) reconciled with 0 row(s); 1 with 3 are needed"], (column, value)
    joined = lambda d: original(d).update(header=[H[0] + "|" + H[1]] + list(H[2:28]))              # noqa: E731 - 27 headings that join to the same text
    for change in (joined, lambda d: original(d).update(header=list(H[:27])), lambda d: original(d).update(header=list(H[:29])),
                   lambda d: original(d).update(header=list(H[:5]) + ["Rank "] + list(H[6:28])), lambda d: original(d).update(header=list(H[:26]) + [H[27], H[26]]),
                   lambda d: original(d).update(header=[h.upper() for h in H[:28]]), lambda d: original(d).update(header=list(H[:27]) + [None]),
                   lambda d: original(d).update(header="Plan Date"), lambda d: original(d).pop("header"),
                   lambda d: original(d)["rows"][1].pop(), lambda d: original(d)["rows"][1].append(""), lambda d: original(d)["rows"].__setitem__(1, "a row of text"),
                   lambda d: original(d)["rows"].__setitem__(1, {"c": []})):
        assert _one(rows, change)[0] == NOT_THE_LAYOUT
    for change in (lambda d: original(d).update(rows=[]), lambda d: original(d).pop("rows"), lambda d: original(d).update(rows="none"),
                   lambda d: d["evidence"]["publication"]["cut"].pop("original"), lambda d: d["evidence"]["publication"]["cut"].update(state="empty"),
                   lambda d: d["evidence"]["publication"].update(plan_date="2026-12-09"), lambda d: d["evidence"].pop("publication")):
        assert _one(rows, change)[0] == NO_CUT
    assert _one(rows, lambda d: original(d)["rows"].pop())[0] == "session 2026-12-08: the backup holds 3 row(s) of the day and the receipt 2"
    assert _one(rows, _cell(0, "Status", "OPEN"))[0] == "session 2026-12-08: its receipt holds 1 value(s) in the columns a cut leaves blank"
    assert _one(rows, lambda d: [r.__setitem__(COL["Last Price"], "12.9") for r in original(d)["rows"]])[0] == "session 2026-12-08: its receipt holds 3 value(s) in the columns a cut leaves blank"
    swapped = lambda d: original(d)["rows"].reverse()                                                # noqa: E731 - the rows in another order
    assert _one(rows, swapped)[0].startswith("cells differ from the receipts: Kind 2, Rank 2, Symbol 2, Name 2")


def test_v14c_no_layout_carries_a_protected_text_out_through_a_numbers_place():
    rows = ledger()
    secret = "an invented secret label"
    for change in (_cell(0, "Entry", secret), _cell(0, "Qty", secret), _cell(1, "Score", secret), _cell(0, "Rank", "ZZA.XX"),
                   lambda d: original(d)["rows"].__setitem__(0, [secret] * 28), lambda d: original(d)["rows"].__setitem__(0, [secret] * 27),
                   lambda d: original(d).update(header=[secret] * 28), lambda d: original(d)["rows"].__setitem__(0, secret),
                   lambda d: original(d)["rows"][0].__setitem__(COL["Entry"], {"label": secret}), lambda d: d.update({"class": secret, "kind": secret, "session": secret})):
        for seals in (SEALS, ()):                                                                   # a sealed body and an abandoned one alike
            said = json.dumps(answered(stored(rows, "2026-12-08", change, seals=seals), ONE))
            assert "secret" not in said and "invented" not in said and "ZZA" not in said and "Fictional" not in said
    projected = json.loads(answered(stored(rows, "2026-12-08", _cell(0, "Entry", secret)), ONE)[0]["cut_rows"])[0]["c"]
    assert projected[COL["Entry"]] == hashlib.sha256(secret.encode()).hexdigest() and projected[COL["Qty"]] == "40"      # the text left as a digest, the number as written
    assert _one(rows, _cell(0, "Entry", secret)) == ["cells differ from the receipts: Entry 1"]
    assert answered(stored(rows, "2026-12-08", lambda d: original(d)["rows"].__setitem__(0, [secret] * 27)), ONE)[0]["cut_rows"] is None     # another layout: nothing projected


@pytest.mark.parametrize("column", S.CUT_COLUMNS)
def test_v14d_a_changed_cell_of_any_of_the_24_columns_differs_from_the_receipt(column):
    rows = ledger()
    answer = receipts(rows, ["2026-12-08"], ONE)
    changed = ledger()
    changed[1][COL[column]] = {"Plan Date": "2026-12-08", "Rank": "7", "Qty": "3", "Entry": "7.26"}.get(column, "77.5" if column in S.NUMBER_COLUMNS else "another value")
    if column == "Plan Date":                                                                       # a row that leaves its day is a row less
        changed[1][COL[column]] = "2026-12-09"
        assert V.receipt_faults(changed, answer, ONE)[0][0] == "session 2026-12-08: the backup holds 2 row(s) of the day and the receipt 3"
        return
    assert V.receipt_faults(changed, answer, ONE)[0] == ["cells differ from the receipts: %s 1" % column], column


def test_v14e_rows_in_another_order_and_forgiven_numbers_differ_from_the_receipt():
    rows = ledger()
    answer = receipts(rows, ["2026-12-08"], ONE)
    swapped = ledger()
    swapped[1], swapped[2] = swapped[2], swapped[1]
    assert V.receipt_faults(swapped, answer, ONE)[0][0].startswith("cells differ from the receipts: Rank 2, Symbol 2, Name 2")
    for column, value in (("Qty", "40.0000003"), ("Rank", "1.9"), ("Entry", "12.5x"), ("Score", "81.5 "), ("Ccy", None), ("Qty", "4,0"), ("Rank", "01")):
        forgiven = ledger()
        forgiven[0][COL[column]] = value
        assert V.receipt_faults(forgiven, answer, ONE)[0] == ["cells differ from the receipts: %s 1" % column], column
    for malformed in ("not a list", 7, None):                                                       # an answer that is not the query's
        assert V.cut_of({"head_n": "28", "head_off": "0", "cut_n": "1", "rows_off": "0", "cells_off": "0", "cut_rows": json.dumps(malformed)}) is None
    whole = answered(stored(rows, "2026-12-08"), ONE)[0]
    assert len(V.cut_of(whole)) == 3 and V.cut_of(dict(whole, cut_n="2")) is None and V.cut_of(dict(whole, head_n=None)) is None and V.cut_of(dict(whole, cells_off="1")) is None
    assert V.cut_of(dict(whole, cut_rows=json.dumps([{"c": ["40"] * 28}] * 2 + [{"c": [40] * 28}]))) is None and V.cut_of(dict(whole, cut_rows="{not json")) is None


# ---------------------------------------------------------------------------------------------------------------- SQL
def test_v15_the_evidence_is_two_selects_and_of_a_receipt_nothing_leaves_as_text_but_plain_numbers():
    from scripts import evidence_board as E
    named = pin()["evidence"]["plan_table"]
    need = dict(NEED, sessions=["2026-12-24", "2026-12-31"])
    plans, rec = V.sql_plan_table("p.d", named), V.sql_receipts("p.d", need)
    assert "`p.d.paper_book_plans`" in plans and "snapshot_date = '2026-12-10' AND captured_at = TIMESTAMP '2026-12-10T07:00:16.000000Z' AND run_id = '777'" in plans
    assert "SHA256(IFNULL(ANY_VALUE(labels), ''))" in plans and "SHA256(CONCAT(CAST(plan_date AS STRING), '|', kind, '|', symbol))" in plans
    selected = plans.split(" FROM ")[0]
    assert " labels," not in selected and "ANY_VALUE(labels) AS" not in selected and "ANY_VALUE(symbol)" not in selected and "status" not in selected
    assert rec.count("`p.d.decision_receipts`") == 1 and "IN ('2026-12-24', '2026-12-31')" in rec and "row_kind IN ('body', 'seal')" in rec
    final = rec.rsplit("SELECT session, row_kind, kind, receipt_id, sha256, written_at, ", 1)[1]    # what leaves BigQuery
    assert final.endswith(" AS cut_rows FROM s") and " body," not in final and "body AS" not in final and " head," not in final and "cut," not in final
    assert re.sub(r"SHA256\(body\)|JSON_VALUE\(body, |row_kind = 'body'", "", final).count("body") == 0          # the body is digested and asked, never returned
    for flag, asked in (("whole", "TO_HEX(SHA256(body)) = sha256"), ("session_ok", "JSON_VALUE(body, '$.session') = session"), ("class_ok", "JSON_VALUE(body, '$.class') = 'rehearsal'"),
                        ("kind_ok", "JSON_VALUE(body, '$.kind') = 'economic'"), ("plan_date_ok", "JSON_VALUE(body, '$.evidence.publication.plan_date') = session"),
                        ("state_ok", "JSON_VALUE(body, '$.evidence.publication.cut.state') = 'cut'")):
        assert "IF(row_kind = 'body', IFNULL(%s, FALSE), NULL) AS %s" % (asked, flag) in final, flag   # a truth value; a missing one is false
    assert "JSON_VALUE(h, '$') IS DISTINCT FROM ['Plan Date', 'Cut At (Riyadh)', " in rec and "'Status At (Riyadh)'][SAFE_OFFSET(o)]" in rec and "'Filled'" not in rec   # each heading by itself
    assert "COUNTIF(NOT STARTS_WITH(c, '\"'))" in rec and "COUNTIF(IFNULL(ARRAY_LENGTH(JSON_QUERY_ARRAY(x, '$')), 0) != 28)" in rec                  # every cell a JSON string, 28 to a row
    assert "IF(row_kind = 'body' AND head_n = 28 AND head_off = 0 AND rows_off = 0 AND cells_off = 0, TO_JSON_STRING(" in final                      # projected only in the ledger's layout
    assert ("IF(o IN (0, 1, 2, 3, 4, 6, 7, 8, 9, 10, 22, 23, 24, 25, 26, 27) OR NOT REGEXP_CONTAINS(JSON_VALUE(c, '$'), r'^(-?(0|[1-9][0-9]{0,14})([.][0-9]{1,15})?)?$'), "
            "TO_HEX(SHA256(JSON_VALUE(c, '$'))), JSON_VALUE(c, '$'))") in final                                                                         # and then only plain numbers as text
    assert V.PLAIN_OR_EMPTY == "^(" + S._PLAIN.pattern.replace("(?:", "(").replace("\\.", "[.]") + ")?$"                                               # the shared rule's own number
    assert not any("'" in h or "\\" in h for h in H) and V.BLANK_OFFSETS == (24, 25, 26, 27) and set(V.BLANK_OFFSETS) <= set(V.HASHED_OFFSETS)
    assert "of record" in V.CLASSES and "'of record'" in V.sql_receipts("p.d", dict(need, doc_class="of record"))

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
    for bad in (dict(need, sessions=[]), dict(need, sessions=["2026-12-24", "x' OR '1'='1"]), dict(need, sessions=["2026-12-1"]), dict(need, sessions="2026-12-24"),
                dict(need, doc_class="x' OR '1'='1"), dict(need, doc_class="invalid"), dict(need, doc_class=None), dict(need, doc_kind="x' OR '1'='1"), dict(need, doc_kind=None), {}):
        with pytest.raises(ValueError):
            V.sql_receipts("p.d", bad)


BIGQUERY_SAID = {  # BigQuery's own answers for V.sql_receipts on eighteen bodies (run 1 Jan 2027): class, kind, state, headings, off, rows, off, cells off, projected
    "valid": ("true", "true", "true", 28, 0, 1, 0, 0, True), "two headings joined": ("true", "true", "true", 27, 27, 1, 0, 0, False),
    "a heading renamed": ("true", "true", "true", 28, 1, 1, 0, 0, False), "29 headings": ("true", "true", "true", 29, 1, 1, 0, 0, False),
    "object at waiting for": ("true", "true", "true", 28, 0, 1, 0, 1, False), "null cell": ("true", "true", "true", 28, 0, 1, 0, 1, False),
    "number cell": ("true", "true", "true", 28, 0, 1, 0, 1, False), "27 cells": ("true", "true", "true", 28, 0, 1, 1, 0, False),
    "a row that is a string": ("true", "true", "true", 28, 0, 2, 1, 0, False), "label at a number place": ("true", "true", "true", 28, 0, 1, 0, 0, True),
    "comma quantity": ("true", "true", "true", 28, 0, 1, 0, 0, True), "rank 01": ("true", "true", "true", 28, 0, 1, 0, 0, True),
    "class missing": ("false", "true", "true", 28, 0, 1, 0, 0, True), "class invalid": ("false", "true", "true", 28, 0, 1, 0, 0, True),
    "class of record": ("false", "true", "true", 28, 0, 1, 0, 0, True), "kind technical": ("true", "false", "true", 28, 0, 1, 0, 0, True),
    "no original": ("true", "true", "true", 0, 0, 0, 0, 0, False), "state empty": ("true", "true", "false", 28, 0, 1, 0, 0, True)}


def test_v15b_the_tests_model_of_the_query_answers_as_bigquery_answered():
    base = ["2026-12-08", "2026-12-08 07:34", "2026-12-08 07:31", "VERIFIED", "PICK", "1", "ZZA.XX", "Fictional ZZA", "US", "Tech", "USD", "12.5", "12", "12.75", "40", "1875.5",
            "11", "14", "15.5", "225", "81.5", "12.25", "an invented label", "", "", "", "", ""]

    def body(header=None, rows=None, original_=True, **said):
        doc = {"session": "2026-12-08", "kind": "economic", "evidence": {"publication": {"plan_date": "2026-12-08", "cut": {"state": "cut"}}}, "class": "rehearsal"}
        if original_:
            doc["evidence"]["publication"]["cut"]["original"] = {"header": list(H[:28]) if header is None else header, "rows": [list(base)] if rows is None else rows}
        for key, value in said.items():
            if key == "state":
                doc["evidence"]["publication"]["cut"]["state"] = value
            elif value is None:
                doc.pop(key)
            else:
                doc[key] = value
        return json.dumps(doc)
    bodies = {
        "valid": body(), "two headings joined": body(header=[H[0] + "|" + H[1]] + list(H[2:28])), "a heading renamed": body(header=list(H[:5]) + ["Rank "] + list(H[6:28])),
        "29 headings": body(header=list(H[:28]) + ["Filled"]), "object at waiting for": body(rows=[base[:23] + [{"a": "an invented secret"}] + base[24:]]),
        "null cell": body(rows=[base[:23] + [None] + base[24:]]), "number cell": body(rows=[base[:14] + [40] + base[15:]]), "27 cells": body(rows=[base[:27]]),
        "a row that is a string": body(rows=["an invented secret", list(base)]), "label at a number place": body(rows=[base[:11] + ["an invented secret label"] + base[12:]]),
        "comma quantity": body(rows=[base[:14] + ["4,0"] + base[15:]]), "rank 01": body(rows=[base[:5] + ["01"] + base[6:]]), "class missing": body(**{"class": None}),
        "class invalid": body(**{"class": "invalid"}), "class of record": body(**{"class": "of record"}), "kind technical": body(kind="technical"),
        "no original": body(original_=False), "state empty": body(state="empty")}
    assert set(bodies) == set(BIGQUERY_SAID)
    need = dict(NEED, sessions=["2026-12-08"])
    for name, text in bodies.items():
        a = answered([{"session": "2026-12-08", "row_kind": "body", "kind": "rehearsal-economic", "receipt_id": name, "sha256": "x", "written_at": 1, "body": text}], need)[0]
        got = (a["class_ok"], a["kind_ok"], a["state_ok"], int(a["head_n"]), int(a["head_off"]), int(a["cut_n"]), int(a["rows_off"]), int(a["cells_off"]), a["cut_rows"] is not None)
        assert got == BIGQUERY_SAID[name], name
        assert "secret" not in json.dumps(a) and "invented" not in json.dumps(a) and "ZZA" not in json.dumps(a), name
    cells = {name: json.loads(answered([{"session": "2026-12-08", "row_kind": "body", "kind": "k", "receipt_id": name, "sha256": "x", "written_at": 1, "body": bodies[name]}], need)[0]["cut_rows"])[0]["c"]
             for name in ("valid", "comma quantity", "rank 01", "label at a number place")}
    assert (cells["valid"][5], cells["valid"][11], cells["valid"][14], cells["valid"][22][:10]) == ("1", "12.5", "40", "a9912f86fe")          # as BigQuery gave them
    assert cells["comma quantity"][14][:10] == "fc025d9b43" and cells["label at a number place"][11][:10] == "9086f99674"
    assert cells["rank 01"][5] == "938db8c9f82c8cb58d3f3ef4fd250036a48d26a712753d2fde5abd03a85cabf4"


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
    return [w for w in ("Warning: ", "Cell ", "is marked as a date") + tuple(secrets) if w in both]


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
    assert dict(seen, housekeeping=0) == {"tabs": 2, "state": "hidden", "after_gap": 0, "beyond": 0, "over": 0, "formulas": 0, "errors": 0, "warnings": 0, "warned_at": [],
                                          "notes": 0, "housekeeping": 0}
    assert isinstance(seen["housekeeping"], int) and seen["housekeeping"] >= 0                      # what the collector says in passing is counted apart (v16a2)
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


class Said:
    """A recorded warning, as the warnings module keeps it."""
    def __init__(self, message, category=UserWarning, filename="/site/openpyxl/worksheet/_reader.py", lineno=223):
        self.message, self.category, self.filename, self.lineno = category(message), category, filename, lineno


class Louder(UserWarning):
    """A kind of warning the list does not know."""


DRESS = ("Workbook contains no default style, apply openpyxl's default", "Workbook contains no stylesheet, using openpyxl's defaults",
         "Conditional Formatting extension is not supported and will be removed", "Data Validation extension is not supported and will be removed",
         "Unknown extension is not supported and will be removed", "Failed to load a conditional formatting rule. It will be discarded. Cause: expected <class 'float'>")
LOSS = ("Cell L3 is marked as a date but the serial value 987654321012.5 is outside the limits for dates. The cell will be treated as an error.",
        "File contains an invalid specification for Sheet7. This will be removed", "Defined names for sheet index 7 cannot be located",
        "Print area cannot be set to Defined name: Cover!$A$1.", "xl/worksheets/_rels/sheet2.xml.rels contains invalid dependency definitions",
        "Unknown type for an invented property", "Cannot parse header or footer so it will be ignored", "Data was lost", "")


def test_v16a_only_what_stands_on_the_list_is_a_note():
    for text in DRESS:
        assert V.harmless(Said(text)) and not V.housekeeping(Said(text)), text                      # the library's own words about a file's dress
        free = text.startswith("Failed to load a conditional formatting rule")                      # the library ends this one with a cause in its own words
        for near in (" " + text, "Note: " + text, text.upper()) + (() if free else (text + " ", text + "\nCell L3 holds 12.5")):
            assert not V.harmless(Said(near)), near                                                 # matched whole: nothing rides along with a known text
        for category in (Louder, Warning, DeprecationWarning, RuntimeWarning, FutureWarning):
            assert not V.harmless(Said(text, category)), (text, category)                           # in the library's own category, and no other
    assert not V.harmless(Said(DRESS[5][:75] + "x" * 401)) and V.harmless(Said(DRESS[5][:75] + "x" * 400))      # and that cause has its bound
    for text in LOSS:
        assert not V.harmless(Said(text)), text                                                     # a conversion, a loss, or anything the list does not know
    for name in ("Conditional Formatting", "Data Validation", "Ignored Error", "Protected Range", "Slicer List", "Sparkline Group", "Timeline Ref", "Web Extension", "Unknown"):
        assert V.harmless(Said(name + " extension is not supported and will be removed")), name     # the library's own names of a sheet's extensions
    for name in ("x", "Sheet A1 12", "Sheet!A1 = 12.5", "ZZA", "Data  Validation", "data validation", "", "Unknown Unknown"):
        assert not V.harmless(Said(name + " extension is not supported and will be removed")), name   # no cell rides in as the name of an extension
    for category in (ResourceWarning, type("Unclosed", (ResourceWarning,), {})):
        w = Said("unclosed file <_io.BufferedReader name='/tmp/x.xlsx'>", category, "/usr/lib/python3/xml/etree/ElementTree.py", 1600)
        assert V.housekeeping(w) and V.harmless(w)                                                  # the interpreter about this process's own files
    assert not V.housekeeping(Said("unclosed file")) and not V.harmless(Said("unclosed file"))      # by its category, never by its words
    assert not V.harmless(type("Odd", (), {"message": DRESS[0], "category": None})()) and not V.harmless(object())
    assert V.warned_at(Said(LOSS[0])) == "UserWarning at worksheet/_reader.py:223"                  # where, never what
    assert V.warned_at(object()) == "Warning at /unknown:0"
    source = Path(V.__file__).read_text(encoding="utf-8")
    assert len(V.HARMLESS) == 4 and "simplefilter(\"always\")" in source and "filterwarnings" not in source and "simplefilter(\"ignore\"" not in source


def test_v16a2_what_is_said_while_the_tab_is_read_is_sorted_by_the_list(tmp_path, monkeypatch):
    import warnings
    openpyxl = pytest.importorskip("openpyxl")
    rows = ledger()
    path = _workbook(tmp_path, rows)
    real = openpyxl.load_workbook

    def saying(*texts):
        def load(*a, **k):
            for text, category in texts:
                warnings.warn(text, category)
            return real(*a, **k)
        return load
    monkeypatch.setattr(openpyxl, "load_workbook", saying((DRESS[0], UserWarning), (DRESS[2], UserWarning), ("unclosed file <x>", ResourceWarning)))
    head, got, seen = V.read_ledger(path, "_Daily_Plan")
    assert (seen["notes"], seen["housekeeping"], seen["warnings"], seen["warned_at"]) == (2, 1, 0, []) and _same_grid(got, rows)
    assert V.ledger_faults(head, got, dict(seen, **V.grid_order(path, "_Daily_Plan")), pin()["ledger"])[0] == []       # notes do not withhold
    for text, category in ((LOSS[7], UserWarning), (DRESS[0], Louder), (DRESS[0], DeprecationWarning), (LOSS[2], UserWarning), ("a future change", FutureWarning)):
        monkeypatch.setattr(openpyxl, "load_workbook", saying((DRESS[1], UserWarning), (text, category)))
        head, got, seen = V.read_ledger(path, "_Daily_Plan")
        assert (seen["notes"], seen["housekeeping"], seen["warnings"]) == (1, 0, 1), (text, category)
        assert seen["warned_at"] == ["%s at tests/test_plan_ledger_backup_verify.py:%d" % (category.__name__, saying.__code__.co_firstlineno + 3)]
        faults = V.ledger_faults(head, got, dict(seen, **V.grid_order(path, "_Daily_Plan")), pin()["ledger"])[0]
        assert faults == ["the reader gave 1 warning(s) that are not known to be harmless: " + seen["warned_at"][0]] and text not in faults[0]
    monkeypatch.setattr(openpyxl, "load_workbook", real)
    with warnings.catch_warnings(record=True) as outside:
        warnings.simplefilter("always")
        V.read_ledger(path, "_Daily_Plan")
    assert outside == []                                                                            # nothing the reader caught goes on to the program


def test_v16a3_without_the_workbook_library_nothing_is_read(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, "openpyxl", None)                                              # as on a machine that does not have it
    with pytest.raises(V.Unreadable, match=r"^the workbook library could not be loaded \((ModuleNotFoundError|ImportError)\)$"):
        V.read_ledger(tmp_path / "no_such_book.xlsx", "_Daily_Plan")


def test_v16b_a_size_the_sheet_understates_hides_no_row(tmp_path):
    rows = ledger()
    path = _workbook(tmp_path, rows)
    with zipfile.ZipFile(str(path)) as archive:
        text = archive.read("xl/worksheets/sheet2.xml").decode("utf-8")
    assert '<dimension ref="A1:AC7"' in text
    short = _rezip(path, lambda t: t.replace('<dimension ref="A1:AC7"', '<dimension ref="A1:AC5"'))                 # two rows beyond what the sheet declares
    import openpyxl
    blind = openpyxl.load_workbook(str(short), read_only=True)
    try:
        assert len(list(blind["_Daily_Plan"].iter_rows())) == 5                                    # the library, trusting the declared size, sees 4 rows of 6
    finally:
        blind.close()                                                                              # left open, its file would reach the collector in a later test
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
    assert (seen["formulas"], seen["errors"], seen["warnings"]) == (1, 0, 0)
    seen = V.read_ledger(_workbook(tmp_path, rows, dress=error), "_Daily_Plan")[2]
    assert (seen["formulas"], seen["errors"], seen["warnings"]) == (0, 1, 0)
    import warnings
    with warnings.catch_warnings():
        warnings.simplefilter("error")                                                             # a warning that escaped the reader would fail this test
        head, got, seen = V.read_ledger(_workbook(tmp_path, rows, dress=bad_date), "_Daily_Plan")
    assert (seen["formulas"], seen["errors"], seen["warnings"], seen["notes"]) == (0, 1, 1, 0) and got[1][COL["Entry"]] == "#VALUE!"
    assert len(seen["warned_at"]) == 1 and re.fullmatch(r"UserWarning at worksheet/_reader\.py:[0-9]+", seen["warned_at"][0])     # where, never what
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
            "0 of no known kind; its own part: 7 row(s), 0 out of order, 0 cell(s) out of place; 0 formula(s), 0 error cell(s); "
            "while it was read: 0 warning(s) not known to be harmless, 0 note(s) of the library about the file's dress, 0 of the interpreter about this "
            "process's own files; digest ") in out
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
    assert code == 1 and "FAULT: 1 cell(s) hold an error" in out and "Entry 1" in out
    assert re.search(r"FAULT: the reader gave 1 warning\(s\) that are not known to be harmless: UserWarning at worksheet/_reader\.py:[0-9]+\n", out)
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
    code, out, _d, _a, _e = _run(tmp_path, capsys, rows, answer=answered(stored(rows, "2026-12-08")))
    assert code == 1 and "session 2026-12-10: its seals are not the two expected" in out and "1 of 2 session(s) reconciled" in out
    code, out, _d, _a, _e = _run(tmp_path, capsys, rows, answer=answered(stored(rows, "2026-12-08")[:2] + stored(rows, "2026-12-10")))      # one seal on a session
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
