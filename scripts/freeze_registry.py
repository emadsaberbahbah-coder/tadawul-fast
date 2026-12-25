#!/usr/bin/env python3
"""The freeze of the operating registry (config/operating_registry_v1.json), made from evidence and by rule. It writes ONE file: that registry.

v1.0.0 (2026-12-24) - WHY: O1 binds only when its registry is frozen: every file that a decision comes from by its SHA-256, and the settings
of its five producers by name and value (decision_receipt.registry_fault, producer_fault, calendar_fault). From then on one digest or one
setting that differs makes every day a rehearsal or a technical day. More than thirty digests and some two hundred settings copied by
hand on the evening of 31 December are a fault that nobody sees before 4 January.
WHAT: freeze() takes the draft, the receipts of the last rehearsals and the checkout, and gives the frozen registry - or the reasons why
it cannot be frozen, and then nothing is written:
  the draft      its status, no open question, no parent that is still missing, a first session that is open and ahead, before freeze_by
  the rehearsals each receipt that is handed in is one that COUNTS: its body whole, sealed, and the seal read back before the open, by the
                 receipt's own rule (decision_receipt.decision_of). A body that an interrupted run left behind is no rehearsal, whatever it
                 holds. One of those that ran the code and the settings that are frozen decided every list that is on; another one, also the
                 last, may have been a technical day. None that counts is left out: the store is asked for the ones that were not handed in
  the settings   of each producer AS THE LAST RECEIPT RECORDED THEM, not as anybody believes them to be. Every receipt that is handed in has to
                 agree: a setting that moved between two rehearsals is named, and has to be looked at
  the code       the files that the last rehearsal ran with are the files that are frozen: a parent that changed after it was never rehearsed
  the public     the registry is public. A setting whose name is a secret's (and whose value is more than a switch: TFB_EXIT_MAIL is 1 or 0), or
                 whose value looks like a security, an address or an account is not written, and nothing is frozen. A currency is named only in a setting that is for one (_CCY), by a code of CURRENCIES. An
                 amount of money, or any number of 1,000 and more, is taken only when that very value already stands in a workflow of this
                 public checkout as the setting's default: the freeze publishes no amount that was not public before it
  itself         the result is put before decision_receipt.registry_fault() for the first session: '' or it is not written
INPUT: --basis, a JSON file {"receipts": [{"basis", "sha256"}, ...]}, the oldest first: the rows of basis_sql(), the read-only query (--sql) on
tfb_archive.decision_receipts, as they came. A row is one session: what the store holds of its seals and proofs, and of each sealed body what a
freeze needs - the bodies themselves are some 50 KB each - and which later sessions have a proof and were not asked for. The digest beside it says that nothing was lost on the way here. Nothing else is taken.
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
SWITCHES = ("on", "off", "true", "false", "1", "0")
_PRIVATE = re.compile(r"\b[A-Z0-9-]{1,10}\.(?:US|SR)\b|@|\d{7,}|\bU\d{6,}\b")      # a security, an address, an account
_CODE = re.compile(r"(?<![A-Za-z])(?:%s|EUR|GBP|AED|EGP)(?![A-Za-z])|[$€£]" % "|".join(CURRENCIES))
_DEFAULT = re.compile(r"^\s*(TFB_[A-Z0-9_]+): \$\{\{ vars\.\1 \|\| '([^'\n]*)' \}\}", re.M)


def public_defaults(root: Path) -> Set[Tuple[str, str]]:
    """Every (name, value) that a workflow of the checkout gives a setting when its Variable is not set. It is public already."""
    return {pair for f in sorted((root / ".github" / "workflows").glob("*.yml")) for pair in _DEFAULT.findall(f.read_text(encoding="utf-8"))}


def not_public(name: str, value: str, public: Set[Tuple[str, str]]) -> bool:
    """PURE: a setting that has no place in a public file (see `the public` above)."""
    if not name.startswith("TFB_") or _PRIVATE.search(value) or (plan_publication._SECRET.search(name) and value.strip().lower() not in SWITCHES):
        return True
    if name.endswith("_CCY"):
        return any(x.strip() not in CURRENCIES for x in value.split(","))
    try:
        large = not abs(float(value)) < 1000                                  # a number that is none is large too
    except ValueError:
        large = False
    money = _CODE.search(value) or re.search(r"\d,\d{3}\b", value) or any(x in CURRENCIES for x in name.split("_"))
    return bool(large or money) and (name, value) not in public


_PARTS = (("code_files", "code.files"), ("cut_files", "evidence.publication.cut.files"), ("exit_files", "evidence.producers.exit_plan.files"),
          ("rebound_files", "evidence.producers.rebound_watch.files"), ("calendar_files", "evidence.publication.cut.evidence.calendar.producer.files"))
_SETTINGS = (("daily_plan", "evidence.publication.cut.settings"), ("exit_plan", "evidence.producers.exit_plan.settings"), ("rebound_watch", "evidence.producers.rebound_watch.settings"),
             ("today_action_plan", "settings_now"), ("calendar_sync", "evidence.publication.cut.evidence.calendar.producer.settings"))


def basis_sql(project: str, dataset: str, sessions: Sequence[str]) -> str:
    """The read-only query that --basis takes: one row a session, {"basis": a JSON text, "sha256": its digest}. The text holds every seal and proof of
    the session as it stands in the store, and of each body that a seal names its own digest, taken anew, who it says it is, which day each
    list had, and the code and the settings it was made with (receipt_of() reads it). left_out: the sessions after the first of these that have a
    proof of a rehearsal and are not among them."""
    first = min(_dt.date.fromisoformat(s) for s in sessions).isoformat()
    days = ", ".join("DATE '%s'" % _dt.date.fromisoformat(s).isoformat() for s in sessions)
    picked = ", ".join("j.%s AS %s" % (way, name) for name, way in _PARTS)
    given = ", ".join("j.%s AS %s" % (way, name) for name, way in _SETTINGS)
    lists = ", ".join("j.sources.%s.day AS %s" % (x, x) for x in R.SOURCES)
    return ("WITH r AS (SELECT session, row_kind, kind, receipt_id, sha256, UNIX_MICROS(written_at) AS written_at, body FROM `%s.%s.decision_receipts` "
            "WHERE session IN (%s) AND row_kind IN ('body', 'seal', 'proof')), "
            "m AS (SELECT session, ARRAY_AGG(STRUCT(row_kind, kind, receipt_id, sha256, written_at, IF(row_kind = 'proof', body, NULL) AS body) ORDER BY written_at, row_kind, kind, receipt_id) AS marks "
            "FROM r WHERE row_kind != 'body' GROUP BY session), "
            "n AS (SELECT DISTINCT session, receipt_id, sha256 FROM r WHERE row_kind = 'seal'), "
            "p AS (SELECT session, r.kind, receipt_id, sha256, r.written_at, TO_HEX(SHA256(r.body)) AS text_sha256, SAFE.PARSE_JSON(r.body, wide_number_mode=>'round') AS j "
            "FROM r JOIN n USING (session, receipt_id, sha256) WHERE r.row_kind = 'body'), "
            "b AS (SELECT session, ARRAY_AGG(STRUCT(kind, receipt_id, sha256, written_at, text_sha256, STRUCT(j.session AS session, j.class AS class, j.kind AS kind, j.built_at AS built_at, "
            "STRUCT(%s) AS days) AS said, j.code.commit AS commit, %s, STRUCT(%s) AS settings) ORDER BY written_at, receipt_id) AS bodies FROM p GROUP BY session), "
            "o AS (SELECT ARRAY_AGG(DISTINCT CAST(session AS STRING)) AS left_out FROM `%s.%s.decision_receipts` WHERE row_kind = 'proof' AND STARTS_WITH(kind, '%s') "
            "AND session > DATE '%s' AND session NOT IN (%s)), "
            "t AS (SELECT day, TO_JSON_STRING(STRUCT(CAST(day AS STRING) AS session, m.marks AS marks, b.bodies AS bodies, o.left_out AS left_out)) AS basis "
            "FROM UNNEST([%s]) AS day CROSS JOIN o LEFT JOIN m ON m.session = day LEFT JOIN b ON b.session = day) "
            "SELECT basis, TO_HEX(SHA256(basis)) AS sha256 FROM t ORDER BY day" % (project, dataset, days, lists, picked, given, project, dataset, R.REHEARSAL, first, days, days))


def made_with(b: Dict[str, Any]) -> Dict[str, Any]:
    """PURE: the code and the settings of one body of the query's row. One file with two digests in one day "differs": said by freeze()."""
    files: Dict[str, Any] = {}
    for name, _way in _PARTS:
        for f, sha in (b.get(name) or {}).items():
            files[f] = sha if files.get(f, sha) == sha else "differs"
    return {"commit": b.get("commit"), "files": files, "settings": {p: (b.get("settings") or {}).get(p) or {} for p in R.PRODUCERS}}


def receipt_of(row: Any) -> Tuple[Optional[Dict[str, Any]], str]:
    """PURE: (what the freeze reads of the rehearsal of one session, '') or (None, why it is none). Whether it counts is asked of the receipt's own
    rule: the rows of the store are put before decision_receipt.decision_of(), each body in short - by a digest of its own, in the place of the
    digest that the query found to be the body's - and the seals and the proofs as they are. So a body without a seal, a seal without a proof,
    a proof that was read after the open and two seals on two receipts are here what they are for the paper ledger."""
    try:
        text = row["basis"]
        if hashlib.sha256(text.encode("utf-8")).hexdigest() != row["sha256"]:
            return None, "a row of the basis is not the one that the query gave: its digest differs"
        said = json.loads(text)
        day, short, rows, made, left_out = str(said["session"]), {}, [], {}, sorted(str(x) for x in said["left_out"] or [])
        if R.session_open(_dt.date.fromisoformat(day)) is None:
            return None, "%s is no session of the calendar" % day
        for b in said.get("bodies") or []:
            if b["text_sha256"] != b["sha256"] or b["receipt_id"] != R.receipt_id(day, b["sha256"]):
                continue                                                      # not whole: decision_receipt does not know it either (_bodies)
            doc = {k: b["said"].get(k) for k in ("session", "class", "kind", "built_at")}
            doc.update(sources={x: {"day": (b["said"].get("days") or {}).get(x), "decisions": []} for x in R.SOURCES}, evidence={"receipt_id": b["receipt_id"], "sha256": b["sha256"]})
            body = R.canonical(doc)
            sha = R.digest(body)
            short[(b["receipt_id"], b["sha256"])], made[b["receipt_id"]] = (R.receipt_id(day, sha), sha), b
            rows.append({"row_kind": "body", "session": day, "kind": b["kind"], "receipt_id": R.receipt_id(day, sha), "sha256": sha, "written_at": R._micros(b["written_at"]), "body": body})
        for m in said.get("marks") or []:
            rid, sha = short.get((m["receipt_id"], m["sha256"]), (m["receipt_id"], m["sha256"]))
            rows.append({"row_kind": m["row_kind"], "session": day, "kind": m["kind"], "receipt_id": rid, "sha256": sha, "written_at": R._micros(m["written_at"]), "body": m.get("body")})
        got = R.decision_of(rows, day, rehearsal=True)
    except R.Conflict as e:
        return None, "the receipts of a session contradict each other (%s)" % e
    except (AttributeError, KeyError, TypeError, ValueError) as e:
        return None, "a row of the basis is not one that basis_sql() gives (%s)" % type(e).__name__
    if got is None:
        return None, "no rehearsal of %s counts: no body of it was sealed whole and read back before the open" % day
    of = [x["evidence"]["receipt_id"] for x in got["parts"].values()] or [got["evidence"]["receipt_id"]]      # of a technical day: the technical receipt
    first, days = made[of[0]], {x: got["sources"][x]["day"] for x in R.SOURCES}
    if any(made_with(made[x]) != made_with(first) for x in of):
        return None, "the lists of %s were decided by receipts with other code or other settings" % day
    return dict(made_with(first), session=day, receipt_id=first["receipt_id"], sha256=first["sha256"], days=days, left_out=left_out), ""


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
    left_out = sorted({x for r in receipts for x in r.get("left_out") or []} - {r["session"] for r in receipts})
    if left_out:
        out.append("the store holds rehearsals that count and were not handed in: %s" % ", ".join(left_out))
    ran = receipts[-1].get("files") or {}
    # a rehearsal of what is frozen has to have decided: the same code, the same settings, every list that is on. The last one may have been a
    # technical day - its settings and its code are the ones that are frozen all the same
    day_of = lambda r, x: (r.get("days") or {}).get(x)  # noqa: E731
    same = [r for r in receipts if r.get("settings") == receipts[-1].get("settings") and all((r.get("files") or {}).get(f) == ran.get(f) for f in every)]
    if not any(all(day_of(r, x) in (*R.WHOLE_DAYS, "OFF") for x in R.SOURCES) and any(day_of(r, x) in R.WHOLE_DAYS for x in R.SOURCES) for r in same):
        out.append("no rehearsal of this code with these settings decided every list that is on (%s)" % "; ".join("%s: %s" % (r["session"], ", ".join("%s %s" % (x, day_of(r, x) or "no day") for x in R.SOURCES)) for r in same))
    other = sorted(f for f in every if ran.get(f) != parents.get(f))
    if other:
        out.append("the rehearsal of %s did not run the code that would be frozen: %s" % (receipts[-1]["session"], ", ".join(other)))
    out += settings_fault(receipts, public_defaults(root))
    if out:
        return None, out
    new = copy.deepcopy(reg)
    new.update(status="frozen", version=VERSION, frozen_on=now.astimezone(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), parents=parents,
               settings={p: dict(sorted(receipts[-1]["settings"][p].items())) for p in R.PRODUCERS},
               frozen_from={"receipts": [{k: r.get(k) for k in ("session", "receipt_id", "sha256", "days")} for r in receipts], "commit": receipts[-1].get("commit"),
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
        read = [receipt_of(x) for x in list(json.loads(Path(a.basis or "").read_text(encoding="utf-8"))["receipts"])]
    except (OSError, ValueError, KeyError, TypeError) as e:
        say("the basis could not be read (%s)" % type(e).__name__)
        return 2
    if any(why for _r, why in read):
        for why in sorted({why for _r, why in read if why}):
            say("NOT FROZEN: %s" % why)
        return 1
    receipts = [r for r, _why in read if r is not None]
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
