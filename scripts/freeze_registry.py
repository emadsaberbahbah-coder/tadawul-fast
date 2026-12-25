#!/usr/bin/env python3
"""The freeze of the operating registry (config/operating_registry_v1.json), made from evidence and by rule. It writes ONE file: that registry.

v1.0.0 (2026-12-24) - WHY: O1 binds only when its registry is frozen: every file that a decision comes from by its SHA-256, and the settings
of its five producers by name and value (decision_receipt.registry_fault, producer_fault, calendar_fault). From then on one digest or one
setting that differs makes every day a rehearsal or a technical day. More than thirty digests and some two hundred settings copied by
hand on the evening of 31 December are a fault that nobody sees before 4 January.
WHAT: freeze() takes the draft, the receipts of the last rehearsals and the checkout, and gives the frozen registry - or the reasons why
it cannot be frozen, and then nothing is written:
  the draft      its status, no open question, no parent that is still missing, a first session that is open and ahead, before freeze_by
  the settings   of each producer AS THE LAST RECEIPT RECORDED THEM, not as anybody believes them to be. Every receipt that is handed in has to
                 agree: a setting that moved between two rehearsals is named, and has to be looked at
  the code       the files that the last rehearsal ran with are the files that are frozen: a parent that changed after it was never rehearsed
  the public     the registry is public. A setting whose name is a secret's, or whose value looks like a security, an address or an account is
                 not written, and nothing is frozen. A currency is named only in a setting that is for one (_CCY), by a code of CURRENCIES. An
                 amount of money, or any number of 1,000 and more, is taken only when that very value already stands in a workflow of this
                 public checkout as the setting's default: the freeze publishes no amount that was not public before it
  itself         the result is put before decision_receipt.registry_fault() for the first session: '' or it is not written
INPUT: --basis, a JSON file {"receipts": [{"session", "receipt_id", "sha256", "commit", "files": {path: sha256}, "settings": {producer: {name:
value}}}, ...]}, the oldest first. basis_sql() is the read-only query that gives it from tfb_archive.decision_receipts; basis_of() makes
the same of a receipt's body.
It sets no Variable, dispatches nothing, places no order. ROLLBACK: git revert of the registry (it is a draft again: rehearsals).
"""
from __future__ import annotations

import argparse
import copy
import datetime as _dt
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import decision_receipt as R  # noqa: E402
from scripts import plan_publication  # noqa: E402

__version__ = "1.0.0"
VERSION = "1.0.0"                                                           # of the registry when it is frozen
CURRENCIES = ("USD", "SAR")
_PRIVATE = re.compile(r"\b[A-Z0-9-]{1,10}\.(?:US|SR)\b|@|\d{7,}|\bU\d{6,}\b")      # a security, an address, an account
_CODE = re.compile(r"(?<![A-Za-z])(?:%s|EUR|GBP|AED|EGP)(?![A-Za-z])|[$€£]" % "|".join(CURRENCIES))
_DEFAULT = re.compile(r"^\s*(TFB_[A-Z0-9_]+): \$\{\{ vars\.\1 \|\| '([^'\n]*)' \}\}", re.M)


def public_defaults(root: Path) -> Set[Tuple[str, str]]:
    """Every (name, value) that a workflow of the checkout gives a setting when its Variable is not set. It is public already."""
    return {pair for f in sorted((root / ".github" / "workflows").glob("*.yml")) for pair in _DEFAULT.findall(f.read_text(encoding="utf-8"))}


def not_public(name: str, value: str, public: Set[Tuple[str, str]]) -> bool:
    """PURE: a setting that has no place in a public file (see `the public` above)."""
    if not name.startswith("TFB_") or plan_publication._SECRET.search(name) or _PRIVATE.search(value):
        return True
    if name.endswith("_CCY"):
        return any(x.strip() not in CURRENCIES for x in value.split(","))
    try:
        large = not abs(float(value)) < 1000                                  # a number that is none is large too
    except ValueError:
        large = False
    money = _CODE.search(value) or re.search(r"\d,\d{3}\b", value) or any(x in CURRENCIES for x in name.split("_"))
    return bool(large or money) and (name, value) not in public


def basis_of(body: Dict[str, Any], receipt_id: str = "", sha256: str = "") -> Dict[str, Any]:
    """PURE: what the freeze reads of one receipt (decision_receipt.build): its session, its code and the settings of the five producers."""
    ev = body.get("evidence") or {}
    made = ((ev.get("publication") or {}).get("cut")) or {}
    prod = ev.get("producers") or {}
    cal = ((made.get("evidence") or {}).get("calendar") or {}).get("producer") or {}
    files = dict(((body.get("code") or {}).get("files")) or {})
    for part in (made.get("files"), *((prod.get(p) or {}).get("files") for p in ("exit_plan", "rebound_watch")), cal.get("files")):
        for f, sha in (part or {}).items():
            files[f] = sha if files.get(f, sha) == sha else "differs"             # one file, two digests in one day: said by freeze()
    return {"session": str(body.get("session") or ""), "receipt_id": receipt_id, "sha256": sha256, "commit": (body.get("code") or {}).get("commit"), "files": files,
            "settings": {"daily_plan": made.get("settings") or {}, "exit_plan": (prod.get("exit_plan") or {}).get("settings") or {}, "rebound_watch": (prod.get("rebound_watch") or {}).get("settings") or {},
                         "today_action_plan": body.get("settings_now") or {}, "calendar_sync": cal.get("settings") or {}}}


def basis_sql(project: str, dataset: str, sessions: Sequence[str]) -> str:
    """The read-only query that gives basis_of() of the last whole receipt of each session, one JSON text a row."""
    days = ", ".join("DATE '%s'" % _dt.date.fromisoformat(s).isoformat() for s in sessions)
    return ("WITH r AS (SELECT session, receipt_id, sha256, SAFE.PARSE_JSON(body, wide_number_mode=>'round') j FROM `%s.%s.decision_receipts` WHERE row_kind = 'body' AND session IN (%s) "
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY session ORDER BY written_at DESC) = 1) "
            "SELECT TO_JSON_STRING(STRUCT(CAST(session AS STRING) AS session, receipt_id, sha256, j.code.commit AS commit, "
            "j.code.files AS code_files, j.evidence.publication.cut.files AS cut_files, j.evidence.producers.exit_plan.files AS exit_files, "
            "j.evidence.producers.rebound_watch.files AS rebound_files, j.evidence.publication.cut.evidence.calendar.producer.files AS calendar_files, "
            "STRUCT(j.evidence.publication.cut.settings AS daily_plan, j.evidence.producers.exit_plan.settings AS exit_plan, j.evidence.producers.rebound_watch.settings AS rebound_watch, "
            "j.settings_now AS today_action_plan, j.evidence.publication.cut.evidence.calendar.producer.settings AS calendar_sync) AS settings)) AS basis FROM r ORDER BY session" % (project, dataset, days))


def of_row(row: Dict[str, Any]) -> Dict[str, Any]:
    """One row of basis_sql() as basis_of() gives it."""
    if "code_files" not in row:
        return row
    files: Dict[str, Any] = {}
    for part in ("code_files", "cut_files", "exit_files", "rebound_files", "calendar_files"):
        for f, sha in (row.get(part) or {}).items():
            files[f] = sha if files.get(f, sha) == sha else "differs"
    return {k: row.get(k) for k in ("session", "receipt_id", "sha256", "commit")} | {"files": files, "settings": {p: (row.get("settings") or {}).get(p) or {} for p in R.PRODUCERS}}


def settings_fault(receipts: Sequence[Dict[str, Any]], public: Set[Tuple[str, str]] = frozenset()) -> List[str]:
    """What keeps the settings of the last receipt from being the ones to freeze: a producer without any, a name or a value that has no place in a
    public file, a setting that another of the receipts has otherwise. Names only: a value is never said here."""
    out, last = [], (receipts[-1].get("settings") or {})
    for p in R.PRODUCERS:
        mine = last.get(p) or {}
        if not mine or not all(isinstance(k, str) and isinstance(v, str) for k, v in mine.items()):
            out.append("the last receipt does not hold the settings of %s" % p)
            continue
        odd = sorted(k for k, v in mine.items() if not_public(k, v, public))
        if odd:
            out.append("%s has setting(s) that have no place in a public file: %s" % (p, ", ".join(odd)))
        for r in receipts[:-1]:
            other = (r.get("settings") or {}).get(p) or {}
            moved = sorted(k for k in {*mine, *other} if mine.get(k) != other.get(k)) if other else []      # a receipt from before a producer was recorded says nothing of it
            if moved:
                out.append("%s ran with other settings on %s: %s" % (p, r.get("session"), ", ".join(moved)))
    return out


def freeze(reg: Dict[str, Any], receipts: Sequence[Dict[str, Any]], root: Path, now: _dt.datetime, passed: Sequence[str] = ()) -> Tuple[Optional[Dict[str, Any]], List[str]]:
    """(the frozen registry, []) or (None, why not). PURE but for the files of `root`. passed: the evidence that each prerequisite of starts has passed -
    one line for each of them, in their order."""
    out: List[str] = []
    starts = reg.get("starts") or {}
    if reg.get("status") != "draft" or reg.get("frozen_on") is not None:
        return None, ["the registry is not a draft"]
    if reg.get("open_for_the_reviewer") or reg.get("parents_to_add_when_they_exist"):
        out.append("the registry has an open question, or a parent that does not exist yet")
    try:
        by, first = _dt.datetime.fromisoformat(str(starts.get("freeze_by")).replace("Z", "+00:00")), _dt.date.fromisoformat(str(starts.get("first_session")))
        if now > by:
            out.append("it is later than %s, the time that the registry names for its freeze" % starts["freeze_by"])
        if R.session_open(first) is None or first <= now.date():
            out.append("the first session is not one that is ahead")
    except ValueError:
        first = None
        out.append("the registry names no first session, or no time for its freeze")
    asked = list(starts.get("prerequisites") or [])
    if len([x for x in passed if str(x).strip()]) != len(asked):
        out.append("%d prerequisite(s) have to have passed, and %d line(s) of evidence were given" % (len(asked), len([x for x in passed if str(x).strip()])))
    parents = {f: hashlib.sha256((root / f).read_bytes()).hexdigest() if (root / f).is_file() else None for f in reg.get("parents") or {}}
    gone = sorted(f for f, sha in parents.items() if sha is None)
    if gone:
        out.append("parent(s) that are not in the checkout: %s" % ", ".join(gone))
    every = {*R.FILES, *plan_publication.FILES, *(f for x in plan_publication.PRODUCERS.values() for f in x)}
    if every - set(parents):
        out.append("file(s) of a decision that the registry does not name: %s" % ", ".join(sorted(every - set(parents))))
    if not receipts or any(not r.get("receipt_id") or not re.fullmatch(r"[0-9a-f]{64}", str(r.get("sha256") or "")) for r in receipts) or \
            [r["session"] for r in receipts] != sorted({str(r.get("session")) for r in receipts}):
        return None, out + ["no receipt was given, or one without its id, its digest or its place in the order of the days"]
    ran = receipts[-1].get("files") or {}
    other = sorted(f for f in every if ran.get(f) != parents.get(f))
    if other:
        out.append("the rehearsal of %s did not run the code that would be frozen: %s" % (receipts[-1]["session"], ", ".join(other)))
    out += settings_fault(receipts, public_defaults(root))
    if out:
        return None, out
    new = copy.deepcopy(reg)
    new.update(status="frozen", version=VERSION, frozen_on=now.astimezone(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), parents=parents,
               settings={p: dict(sorted(receipts[-1]["settings"][p].items())) for p in R.PRODUCERS},
               frozen_from={"receipts": [{"session": r["session"], "receipt_id": r["receipt_id"], "sha256": r["sha256"]} for r in receipts], "commit": receipts[-1].get("commit"),
                            "prerequisites": dict(zip(asked, [str(x).strip() for x in passed])), "by": "scripts/freeze_registry.py %s" % __version__})
    stamp = {"read": True, "status": new["status"], "first_session": starts["first_session"], "parents": new["parents"], "settings": new["settings"]}
    wrong = R.registry_fault(stamp, root, first)
    return (new, []) if not wrong else (None, ["the receipt's own check does not take it: %s" % x for x in wrong])


def text_of(draft: str, new: Dict[str, Any]) -> str:
    """The frozen registry as text: the draft's own text with nothing changed but what the freeze sets, so that whoever reviews the change sees the
    freeze and nothing else. Raises when that text does not read as `new`."""
    text = draft
    cells = [('"status": "draft"', '"status": "frozen"'), ('"version": %s' % json.dumps(json.loads(draft)["version"]), '"version": %s' % json.dumps(new["version"])),
             ('"frozen_on": null', '"frozen_on": %s' % json.dumps(new["frozen_on"]))]
    cells += [("%s: null" % json.dumps(f), "%s: %s" % (json.dumps(f), json.dumps(sha))) for f, sha in new["parents"].items()]
    block = lambda x: json.dumps(x, ensure_ascii=False, indent=2).replace("\n", "\n  ")  # noqa: E731
    cells += [('\n  "settings": null', '\n  "settings": %s,\n  "frozen_from": %s' % (block(new["settings"]), block(new["frozen_from"])))]
    for old, said in cells:
        if text.count(old) != 1:
            raise ValueError("the draft does not hold %s once" % old.strip())
        text = text.replace(old, said)
    if json.loads(text) != new:
        raise ValueError("the text does not read as the frozen registry")
    return text


def main(argv: Optional[Sequence[str]] = None, *, root: Path = ROOT, now: Optional[_dt.datetime] = None) -> int:
    ap = argparse.ArgumentParser(description="Freeze the operating registry from the receipts of its rehearsals")
    ap.add_argument("--basis", help="the JSON file of the receipts (see the head of this file)")
    ap.add_argument("--passed", action="append", default=[], help="the evidence of one prerequisite, in the registry's order; once for each")
    ap.add_argument("--write", action="store_true", help="write the registry; without it the result is only said")
    ap.add_argument("--sql", nargs="+", metavar="SESSION", help="print the read-only query for these sessions and stop")
    a = ap.parse_args(list(argv) if argv is not None else None)
    say = lambda m: print("[freeze-registry] %s" % m, flush=True)  # noqa: E731
    if a.sql:
        print(basis_sql("PROJECT", "DATASET", a.sql))
        return 0
    try:
        given = json.loads(Path(a.basis or "").read_text(encoding="utf-8"))["receipts"]
        receipts = [of_row(json.loads(r) if isinstance(r, str) else r) for r in given]
    except (OSError, ValueError, KeyError, TypeError) as e:
        say("the basis could not be read (%s)" % type(e).__name__)
        return 2
    path = root / R.REGISTRY
    draft = path.read_text(encoding="utf-8")
    new, why = freeze(json.loads(draft), receipts, root, now or _dt.datetime.now(_dt.timezone.utc), a.passed)
    if new is None:
        for w in why:
            say("NOT FROZEN: %s" % w)
        return 1
    try:
        body = text_of(draft, new)
    except ValueError as e:
        say("NOT FROZEN: %s" % e)
        return 1
    say("frozen from the receipt(s) of %s: %d file(s), %s; SHA-256 of the registry %s" % (
        ", ".join(r["session"] for r in receipts), len(new["parents"]), ", ".join("%s %d setting(s)" % (p, len(new["settings"][p])) for p in R.PRODUCERS), hashlib.sha256(body.encode("utf-8")).hexdigest()))
    if a.write:
        path.write_text(body, encoding="utf-8")
        say("written: %s" % R.REGISTRY)
    else:
        say("nothing was written (without --write)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
