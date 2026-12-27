#!/usr/bin/env python3
"""The freeze of the operating registry (config/operating_registry_v1.json), made from evidence and by rule. It writes ONE file: that registry.

v1.0.0 (2026-12-24) - WHY: O1 binds only when its registry is frozen: every file that a decision comes from by its SHA-256, and the settings
of its five producers by name and value (decision_receipt.registry_fault, producer_fault, calendar_fault). From then on one digest or one
setting that differs makes every day a rehearsal or a technical day. More than thirty digests and some two hundred settings copied by
hand on the evening of 31 December are a fault that nobody sees before 4 January.
WHAT: freeze() takes the draft, the receipts of the last rehearsals and the checkout, and gives the frozen registry - or the reasons why
it cannot be frozen, and then nothing is written:
  the draft      its status, no open question, no parent that is still missing, a first session that is open and ahead, before freeze_by and within
                 freeze_window: after the last session's own evidence, and with time left before the next one
  the rehearsals each receipt that is handed in is one that COUNTS: its body whole, sealed, and the seal read back before the open, by the
                 receipt's own rule (decision_receipt.decision_of). A body that an interrupted run left behind is no rehearsal, whatever it
                 holds. Each has the identity of its own session and body, and the session is over. The sessions that the registry designates
                 (starts.rehearsals) are all there, and each decided every list that is on, by the code and with the settings that are frozen;
                 another one, also the last, may have been a technical day. None that counts is left out: every row names all that the store
                 has proved from the first one asked on, and one row that knows of a lost one is enough. Each of them from the first designated
                 one on ran the code and the settings that are frozen, by a commit of this history
  the code       every producer's receipt names each of its own files - what another one names of them says nothing for it - and they are the
                 files that are frozen. A parent that no producer runs (the paper ledger, a workflow, a protocol) is byte for byte what the
                 commit of the rehearsal held, and that commit is one of this checkout's history
  the settings   of each producer AS THE LAST RECEIPT RECORDED THEM, not as anybody believes them to be. Every receipt that is handed in has to
                 agree: a setting that moved between two rehearsals is named, and has to be looked at
  the evidence   of each prerequisite: one run of this public repository, and the one that the store itself names for it (arms_of()): ONE
                 rehearsal of the selection arms with both readings, each row proved as the arms prove a row, its completion proved by its own
                 pass, and every verdict on it kept.
                 One export for each week that the registry names, and nothing in it later than the freeze
  the public     the registry is public. A setting has a name that its producer's own workflow declares, and a value of a form that may stand
                 there (form_fault()): a switch, a mode, one of its own WORDS, a small number, a day, a code of CURRENCIES in a setting that is for one,
                 or the very value that the workflow gives it by default. So no security, address, account, or amount that was not public before.
                 What the freeze has written is held to its forms once more as a whole (public_fault()): identities, digests, the commit,
                 the evidence. What is refused is named by the name of its setting or its place, and never printed
  itself         the result is put before decision_receipt.registry_fault() for the first session: '' or it is not written
INPUT: --basis, a JSON file {"receipts": [{"basis", "sha256"}, ...], "arms": [{"basis", "sha256"}]}, the oldest first: the rows of basis_sql() on
tfb_archive.decision_receipts and of arms_sql() on the rehearsal tables of the selection arms, two read-only queries (--sql), as they came. A row is
one session: what the store holds of its seals and proofs, and of each sealed body what a freeze needs - the bodies themselves are some 50 KB each,
and private - and every session from the first one asked on that has a proof. The digest beside it says that nothing was lost on the way here.
Nothing else is taken.
It sets no Variable, dispatches nothing, places no order. ROLLBACK: git revert of the registry (it is a draft again: rehearsals).
"""
from __future__ import annotations

import argparse
import copy
import datetime as _dt
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import decision_receipt as R  # noqa: E402
from scripts import plan_publication  # noqa: E402

__version__ = "1.0.0"
VERSION = "1.0.0"                                                           # of the registry when it is frozen
CURRENCIES = ("USD", "SAR")
SWITCHES = ("on", "off", "true", "false", "1", "0")
MODES = (*SWITCHES, "enforce", "observe")                                    # what any setting may be; and the words of those that have some of their own
STATES = ("calm", "weak", "stress", "drawdown", "crash_day")
WORDS = {"TFB_PLAN_REGIME_BLOCK": STATES, "TFB_PLAN_REGIME_WATCH": STATES, "TFB_EXIT_MARKET_TURN_LABELS": STATES, "TFB_PLAN_STABLE": ("prefer", "strict"), "TFB_PLAN_QUOTE_TIME": ("required", "optional"),
         "TFB_PLAN_STATE_UNREAD": ("cautious", "ignore"), "TFB_PLAN_RANKER": ("upside", "engine"), "TFB_PLAN_NAV_SCOPE": ("fundable", "all"), "TFB_PLAN_REENTRY_BASIS": ("profit", "price"),
         "TFB_REBOUND_EARN_UNKNOWN": ("out", "keep"), "TFB_EXIT_TAB_ORDERS": ("capture", "legacy")}      # another word is a reviewed change of these lines
_NAME = re.compile(r"TFB_[A-Z0-9_]+")
_NUMBER = re.compile(r"-?[0-9]{1,3}(?:\.[0-9]{1,6})?")                             # less than 1,000: an amount above it is taken only when it is public already
_DAY, _SHA, _COMMIT, _RUN = (re.compile(x) for x in (r"[0-9]{4}-[0-9]{2}-[0-9]{2}", r"[0-9a-f]{64}", r"[0-9a-f]{40}", r"run:[0-9]{6,20}"))
_DEFAULT = re.compile(r"^\s*(TFB_[A-Z0-9_]+): \$\{\{ vars\.\1 \|\| '([^'\n]*)' \}\}", re.M)


def public_defaults(root: Path) -> Set[Tuple[str, str]]:
    """Every (name, value) that a workflow of the checkout gives a setting when its Variable is not set. It is public already."""
    return {pair for f in sorted((root / ".github" / "workflows").glob("*.yml")) for pair in _DEFAULT.findall(f.read_text(encoding="utf-8"))}


def declared(root: Path) -> Dict[str, Set[str]]:
    """{producer: the names of the settings that its own workflow speaks of}."""
    at = {p: root / ".github" / "workflows" / (p + ".yml") for p in R.PRODUCERS}
    return {p: set(_NAME.findall(f.read_text(encoding="utf-8"))) if f.is_file() else set() for p, f in at.items()}


def form_fault(name: str, value: str, public: Set[Tuple[str, str]]) -> bool:
    """PURE: is that no value which this setting may have in a public file? (P1-5 of ChatGPT's review of 15a0899f: "Constrain settings by their declared
    names and permitted value forms" - a list of what is private knew QQA.US=1 and let qqa.us=1 through.)"""
    if plan_publication._SECRET.search(name):
        return value.strip().lower() not in SWITCHES
    if (name, value) in public:
        return False
    if name.endswith("_CCY"):
        return any(x.strip() not in CURRENCIES for x in value.split(","))
    if any(x in CURRENCIES for x in name.split("_")):                        # an amount of money: only the one that is public
        return True
    return not (value == "" or _NUMBER.fullmatch(value) or _DAY.fullmatch(value) or all(x.strip().lower() in (*MODES, *WORDS.get(name, ())) for x in value.split(",")))


_PARTS = (("code_files", "code.files"), ("cut_files", "evidence.publication.cut.files"), ("exit_files", "evidence.producers.exit_plan.files"),
          ("rebound_files", "evidence.producers.rebound_watch.files"), ("calendar_files", "evidence.publication.cut.evidence.calendar.producer.files"))
_SETTINGS = (("daily_plan", "evidence.publication.cut.settings"), ("exit_plan", "evidence.producers.exit_plan.settings"), ("rebound_watch", "evidence.producers.rebound_watch.settings"),
             ("today_action_plan", "settings_now"), ("calendar_sync", "evidence.publication.cut.evidence.calendar.producer.settings"))
_NEEDS = {"code_files": ("today_action_plan", R.FILES), "cut_files": ("daily_plan", plan_publication.FILES), "exit_files": ("exit_plan", plan_publication.PRODUCERS["exit_plan"]),
          "rebound_files": ("rebound_watch", plan_publication.PRODUCERS["rebound_watch"]), "calendar_files": ("calendar_sync", plan_publication.PRODUCERS["calendar_sync"])}      # what each producer has to name by itself
ARMS = ("selection_arms_rehearsal_weeks", "selection_arms_rehearsal_commits", "selection_arms_rehearsal_verdicts")      # selection_arms.REHEARSAL (a test)
PASSES = "selection_arms_rehearsal_passes"                                   # selection_arms.PASSES (a test): one row of a rehearsal whose second passes both found their record
COMPLETIONS = "selection_arms_rehearsal_completions"                         # selection_arms.COMPLETIONS (a test): one row of a pass that held every check of it
REPOSITORY = "emadsaberbahbah-coder/tadawul-fast"                            # whose runs the evidence is of
DECIDES = (*plan_publication.RETAINED, "EXECUTED")                           # the decisions that give a list a right to a security (decision_receipt.authority(); a test)
READINGS = ("v6_capture_names", "selection_arms_rehearsal_capture_names")                                                # a rehearsal is whole with a record of each of the two
SKEW, BETWEEN = _dt.timedelta(minutes=5), _dt.timedelta(seconds=1)           # selection_arms.SKEW, and what rehearse() puts between its two readings (a test)


def basis_sql(project: str, dataset: str, sessions: Sequence[str]) -> str:
    """The read-only query that --basis takes: one row a session, {"basis": a JSON text, "sha256": its digest}. The text holds every seal and proof of
    the session as it stands in the store, and of each body that a seal names its own digest, taken anew, who it says it is, which day each
    list had, which securities each list's decision gives a right to and by which word (a private export needs them, and the frozen registry holds none), and
    the code and the settings it was made with (receipt_of() reads it), and the plan's own record and the calendar that it was authorized on, whole (rests_on() asks the receipt's rules of them). proved: every session from the first of these on that has a
    proof of a rehearsal in the store, asked or not: each row carries the whole list, so that a row that is lost on the way is missed by the others
    (P1-3 of ChatGPT's review of 42a34637: "The store must supply the complete set of proved rehearsal sessions independently of which rows reach the tool"). read_at: when the store was asked, by its own clock (export_fault())."""
    first = min(_dt.date.fromisoformat(s) for s in sessions).isoformat()
    days = ", ".join("DATE '%s'" % _dt.date.fromisoformat(s).isoformat() for s in sessions)
    picked = ", ".join("j.%s AS %s" % (way, name) for name, way in _PARTS)
    given = ", ".join("j.%s AS %s" % (way, name) for name, way in _SETTINGS)
    lists = ", ".join("j.sources.%s.day AS %s" % (x, x) for x in R.SOURCES)
    holds = ", ".join("ARRAY(SELECT AS STRUCT JSON_VALUE(d.symbol) AS symbol, JSON_VALUE(d.decision) AS decision FROM UNNEST(JSON_QUERY_ARRAY(j.sources.%s.decisions)) AS d WITH OFFSET AS n "
                      "WHERE JSON_VALUE(d.decision) IN (%s) ORDER BY n) AS %s" % (x, ", ".join("'%s'" % w for w in DECIDES), x) for x in R.SOURCES)
    settled = ", ".join("STRUCT(IFNULL('settled_by' IN UNNEST(JSON_KEYS(j.sources.%s, 1)), FALSE) AS said, JSON_VALUE(j.sources.%s.settled_by) AS cut_at) AS %s" % (x, x, x) for x in R.SOURCES)
    return ("WITH r AS (SELECT session, row_kind, kind, receipt_id, sha256, UNIX_MICROS(written_at) AS written_at, body FROM `%s.%s.decision_receipts` "
            "WHERE session IN (%s) AND row_kind IN ('body', 'seal', 'proof')), "
            "m AS (SELECT session, ARRAY_AGG(STRUCT(row_kind, kind, receipt_id, sha256, written_at, IF(row_kind = 'proof', body, NULL) AS body) ORDER BY written_at, row_kind, kind, receipt_id) AS marks "
            "FROM r WHERE row_kind != 'body' GROUP BY session), "
            "n AS (SELECT DISTINCT session, receipt_id, sha256 FROM r WHERE row_kind = 'seal'), "
            "p AS (SELECT session, r.kind, receipt_id, sha256, r.written_at, TO_HEX(SHA256(r.body)) AS text_sha256, SAFE.PARSE_JSON(r.body, wide_number_mode=>'round') AS j "
            "FROM r JOIN n USING (session, receipt_id, sha256) WHERE r.row_kind = 'body'), "
            "b AS (SELECT session, ARRAY_AGG(STRUCT(kind, receipt_id, sha256, written_at, text_sha256, STRUCT(j.session AS session, j.class AS class, j.kind AS kind, j.built_at AS built_at, "
            "STRUCT(%s) AS days, STRUCT(%s) AS holds) AS said, j.evidence.publication AS publication, j.evidence.calendar_now AS calendar_now, STRUCT(%s) AS settled, j.code.commit AS commit, %s, STRUCT(%s) AS settings) ORDER BY written_at, receipt_id) AS bodies FROM p GROUP BY session), "
            "o AS (SELECT ARRAY_AGG(DISTINCT CAST(session AS STRING) ORDER BY CAST(session AS STRING)) AS proved FROM `%s.%s.decision_receipts` WHERE row_kind = 'proof' AND STARTS_WITH(kind, '%s') "
            "AND session >= DATE '%s'), "
            "t AS (SELECT day, TO_JSON_STRING(STRUCT(CAST(day AS STRING) AS session, UNIX_MICROS(CURRENT_TIMESTAMP()) AS read_at, m.marks AS marks, b.bodies AS bodies, o.proved AS proved)) AS basis "
            "FROM UNNEST([%s]) AS day CROSS JOIN o LEFT JOIN m ON m.session = day LEFT JOIN b ON b.session = day) "
            "SELECT basis, TO_HEX(SHA256(basis)) AS sha256 FROM t ORDER BY day" % (project, dataset, days, lists, holds, settled, picked, given, project, dataset, R.REHEARSAL, first, days))


def arms_sql(project: str, dataset: str, formation: str) -> str:
    """The read-only query for what proves the selection arms' prerequisites: one row, {"basis", "sha256"} as basis_sql() gives them. Of each row that a
    rehearsal recorded for the week its run, whose reading it used, its digest and the digest of its text taken anew - the text is private -, and the
    last moment of what it rests on (the end of its reading, and of each page when it was captured and completed: null when one of them is not a
    time); of each commit of these rows whether BigQuery named a job for it, and which; BigQuery's own word on when the week's rows were last touched; the
    verdicts on them; the passes, the rows that say that both second passes of a rehearsal found their record; and the completions, the rows that say
    that a pass held every check of it, with BigQuery's word on when they were last touched; read_at as in basis_sql(). That is what selection_arms.proven() and untimely() ask of a row."""
    day = _dt.date.fromisoformat(formation).isoformat()
    weeks, commits, verdicts, passes, done = ("`%s.%s.%s` WHERE formation = DATE '%s'" % (project, dataset, t, day) for t in (*ARMS, PASSES, COMPLETIONS))
    times = ("(SELECT IF(LOGICAL_AND(t IS NOT NULL), MAX(t), NULL) FROM UNNEST(ARRAY_CONCAT([SAFE.TIMESTAMP(JSON_VALUE(j.reading.finished_at))], "
             "ARRAY(SELECT SAFE.TIMESTAMP(JSON_VALUE(j.captures[k][w])) FROM UNNEST(JSON_KEYS(j.captures, 1)) AS k, UNNEST(['captured_at', 'completed_at']) AS w))) AS t)")
    changed, completed = ("(SELECT IF(COUNT(*) = 1, UNIX_MICROS(MAX(last_modified_time)), NULL) FROM `%s.%s.INFORMATION_SCHEMA.PARTITIONS` WHERE table_name = '%s' AND partition_id = '%s')"
                          % (project, dataset, x, day.replace("-", "")) for x in (ARMS[0], COMPLETIONS))
    return ("WITH t AS (SELECT TO_JSON_STRING(STRUCT('%s' AS formation, UNIX_MICROS(CURRENT_TIMESTAMP()) AS read_at, "
            "ARRAY(SELECT AS STRUCT run, run_id, code_commit, CAST(entry AS STRING) AS entry, UNIX_MICROS(made_at) AS made_at, payload_sha256, TO_HEX(SHA256(payload)) AS text_sha256, "
            "JSON_VALUE(j.reading.table) AS reading, UNIX_MICROS(%s) AS evidence_at FROM (SELECT *, SAFE.PARSE_JSON(payload, wide_number_mode=>'round') AS j FROM %s) ORDER BY made_at, run) AS weeks, "
            "ARRAY(SELECT AS STRUCT run, payload_sha256, UNIX_MICROS(made_at) AS made_at, UNIX_MICROS(ended_at) AS ended_at, IFNULL(job_id, '') != '' AS job, job_id FROM %s ORDER BY ended_at, run) AS commits, "
            "%s AS changed_at, "
            "ARRAY(SELECT AS STRUCT run, run_id, UNIX_MICROS(made_at) AS made_at, verdict, reason, record_run, payload_sha256 FROM %s ORDER BY made_at, run) AS verdicts, "
            "ARRAY(SELECT AS STRUCT run, UNIX_MICROS(made_at) AS made_at, weekly_run, weekly_sha256, v6_run, v6_sha256, repository, run_id, run_attempt, code_commit, payload_sha256 FROM %s "
            "ORDER BY made_at, run) AS passes, "
            "ARRAY(SELECT AS STRUCT run, UNIX_MICROS(made_at) AS made_at, pass_run, pass_sha256, pass_job_id, UNIX_MICROS(pass_ended_at) AS pass_ended_at, UNIX_MICROS(pass_read_at) AS pass_read_at, "
            "run_id, code_commit, payload_sha256 FROM %s ORDER BY made_at, run) AS completions, %s AS completed_at)) AS basis) "
            "SELECT basis, TO_HEX(SHA256(basis)) AS sha256 FROM t" % (day, times, weeks, commits, changed, verdicts, passes, done, completed))


def pass_fault(p: Dict[str, Any], pair: Sequence[Dict[str, Any]], commits: Sequence[Dict[str, Any]], opens: _dt.datetime, repository: Optional[str],
               done: Sequence[Dict[str, Any]] = (), touched: Optional[_dt.datetime] = None) -> str:
    """PURE: '' when that row proves that the rehearsal of these two rows (the weekly reading's, score v6's) was completed, else why it does not. It is held
    to all that selection_arms.keep_pass() promises and the export can show: it names both rows by id and digest; it is of their run and commit of this
    repository, with an attempt; its digest is that of what it binds; one commit row says of it that BigQuery's job for it ended, and was made itself,
    before the week's entry opened; the weekly row's load ended first, then score v6's, then its own, on BigQuery's clock, and no later than it was read back; it was made after the
    rehearsal began and after both rows were read back, on the runner's, and all of that was before the open; each of the three has one row and one commit row. The two of a rehearsal that stopped at its own last check look the same (P1-2 of
    ChatGPT's review of ebb87771), so exactly one completion has to speak of it as well, the row that is written after that check: with a digest of
    its own, the words of the commit row that is stored, the run and the commit of the pass, made after the read-back, and there before the entry
    opened by the runner's clock and by the last change of the completions of that week (`touched`)."""
    weekly, own = pair
    if (p["weekly_run"], p["weekly_sha256"], p["v6_run"], p["v6_sha256"]) != (weekly["run"], weekly["payload_sha256"], own["run"], own["payload_sha256"]):
        return "it names another pair of records"
    if not (p["run_id"] == weekly["run_id"] == own["run_id"] and p["code_commit"] == weekly["code_commit"] == own["code_commit"] and _COMMIT.fullmatch(str(p["code_commit"]))
            and re.fullmatch(r"[1-9][0-9]*", str(p["run_attempt"])) and re.fullmatch(r"[^/\s]+/[^/\s]+", str(p["repository"]))) or repository not in (None, p["repository"]):
        return "it is not of the run and the commit of its records"
    bound = {"formation": p["formation"], **{k: p[k] for k in ("repository", "run_id", "run_attempt", "code_commit")},
             "records": [{"reading": k, "run": p[k + "_run"], "payload_sha256": p[k + "_sha256"]} for k in ("weekly", "v6")]}      # selection_arms.pass_text() (a test)
    if R.digest(R.canonical(bound)) != p["payload_sha256"]:
        return "its digest is not that of what it says"
    mine = [c for c in commits if c["run"] == p["run"]]
    if len(mine) != 1 or mine[0]["payload_sha256"] != p["payload_sha256"] or mine[0]["job"] is not True:
        return "no single commit row says when its load ended"
    made, end, read = (R._micros(x) for x in (p["made_at"], mine[0]["ended_at"], mine[0]["made_at"]))
    if max(made, end, read) >= opens:
        return "it was not there before the entry opened"
    loads = [c for w in pair for c in commits if c["run"] == w["run"]]
    if sorted((c["run"], c["payload_sha256"]) for c in loads) != sorted((w["run"], w["payload_sha256"]) for w in pair):
        return "a record of it has no commit row, or more than one"
    if any(R._micros(c["made_at"]) >= opens for c in loads):
        return "a record of it was not read back before the entry opened"
    of = {c["run"]: c for c in loads}
    ends = [R._micros(of[w["run"]]["ended_at"]) for w in pair]
    # the runner's times of score v6's row are those of the rehearsal's beginning and one second (BETWEEN): the two passes have one moment each, not a clock read anew
    begun = [weekly["made_at"], of[weekly["run"]]["made_at"]], [own["made_at"], of[own["run"]]["made_at"]]
    if any(R._micros(back) < R._micros(began) for began, back in begun):
        return "its times are out of order"
    ran = max(*(R._micros(x) for x in begun[0]), *(R._micros(x) - BETWEEN for x in begun[1]))
    # BigQuery's times are of one clock, and the runner's of another: only between the two is there an allowance
    if not (ends[0] <= ends[1] <= end and ran <= made <= read and made - SKEW <= end <= read + SKEW and made >= ends[1] - SKEW):
        return "its times are out of order"
    its = [c for c in done if c["pass_run"] == p["run"]]
    if len(its) != 1 or sum(1 for c in done if c["run"] == its[0]["run"]) != 1:
        return "no single row says that it held every check of it"
    c = its[0]
    iso = lambda x: R._micros(x).astimezone(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")  # noqa: E731 - paper_recommendations._iso()
    words = {"formation": p["formation"], **{k: c[k] for k in ("run_id", "code_commit", "pass_run", "pass_sha256", "pass_job_id")}, "pass_ended_at": iso(c["pass_ended_at"]), "pass_read_at": iso(c["pass_read_at"])}
    if R.digest(R.canonical(words)) != c["payload_sha256"]:                  # selection_arms.completion_text() (a test)
        return "the digest of its completion is not that of what it says"
    if ((c["pass_sha256"], c["pass_job_id"], R._micros(c["pass_ended_at"]), R._micros(c["pass_read_at"]), c["run_id"], c["code_commit"])
            != (p["payload_sha256"], mine[0]["job_id"], end, read, p["run_id"], p["code_commit"])):
        return "its completion speaks of another pass, or of another commit row"
    said = R._micros(c["made_at"])
    if touched is None or max(said, touched) >= opens:
        return "its completion was not there before the entry opened"
    return "" if said >= read and touched >= max(end, said - SKEW) else "the times of its completion are out of order"


def arms_of(row: Any, now: Optional[_dt.datetime] = None, repository: Optional[str] = None) -> Tuple[Dict[str, str], str]:
    """PURE: ({what is proved of the selection arms' week: the run of this repository that did it}, '') or ({}, why nothing is).
    RECORDED: ONE rehearsal with both readings. The week's last row is score v6's reading, and the row of the weekly reading is of the same run of this
    repository and one second older: that is how rehearse() writes the two, and a run that is started again keeps its number and not its moment (P1-1 of
    ChatGPT's review of 42a34637: "A GitHub run ID alone is insufficient where a retry retains it"). Each of the two is proved by itself as
    selection_arms.proven() and untimely() prove a row: its commit names a job; its load, the last change of the week's rows and its own making were
    before the week's entry opened; all that it rests on was there before them; its load did not end more than SKEW before it was made, nor did the
    last change of the week's rows come more than SKEW before that end (two directions, as untimely() has them: a later end or change is no fault).
    COMPLETED: exactly one pass names a record of the two, and it and its completion prove that both second passes found theirs and that the rehearsal
    then held its own pass to be good (pass_fault(); P1-2 of ChatGPT's reviews of 1596cfe6 and ebb87771: an interrupted second pass had left the same two rows,
    and a pass that the rehearsal rejected at its last check the same three). It is asked of the week's LAST pair: a rehearsal that wrote newer rows and was
    not completed is no whole one, whatever an earlier one proved.
    KEPT: every verdict on the week says so of its last row, and was given after that open (selection_arms.verdict: one lost row loses the week for good).
    now: the moment of the freeze. Nothing in the evidence is later than it. repository: whose runs these have to be."""
    try:
        said = _text_of(row)
        f, weeks = _dt.date.fromisoformat(said["formation"]).isoformat(), said["weeks"] or []
        out: Dict[str, str] = {}
        if any(w["text_sha256"] != w["payload_sha256"] for w in weeks):
            return {}, "a recorded week of the selection arms does not carry its own digest"
        entry = next(d for n in range(1, 10) for d in [_dt.date.fromisoformat(f) + _dt.timedelta(days=n)] if R.session_open(d) is not None)      # the session after the week's last one
        opens = R.session_open(entry)
        judged, commits, passes = said["verdicts"] or [], said["commits"] or [], [dict(p, formation=f) for p in said["passes"] or []]
        changed, touched = (None if said[k] is None else R._micros(said[k]) for k in ("changed_at", "completed_at"))
        done = said["completions"] or []
        moments = [R._micros(x[k]) for rows, k in ((weeks, "made_at"), (commits, "made_at"), (commits, "ended_at"), (judged, "made_at"), (passes, "made_at"), (done, "made_at")) for x in rows] + [x for x in (changed, touched) if x is not None]
        if now is not None and any(t > now for t in moments):
            return {}, "the selection arms' evidence of the week of %s holds a moment that is later than the freeze" % f
        ended = {(c["run"], c["payload_sha256"]): R._micros(c["ended_at"]) for c in commits if c["job"] is True}

        def proved(w: Dict[str, Any]) -> bool:                                # selection_arms.untimely(), on what the query hands over
            end, made, rests = ended.get((w["run"], w["payload_sha256"])), R._micros(w["made_at"]), w["evidence_at"]
            if end is None or changed is None or rests is None or max(end, changed, made) >= opens:
                return False
            return R._micros(rests) < min(end, changed, made) and end >= made - SKEW and changed >= end - SKEW
        last = max(weeks, key=lambda w: w["made_at"], default=None)
        first = [w for w in weeks if last is not None and w is not last and w["run_id"] == last["run_id"] and R._micros(last["made_at"]) - R._micros(w["made_at"]) == BETWEEN]
        if (last is None or len(first) != 1 or (last["reading"], first[0]["reading"]) != READINGS or not all(w["entry"] == entry.isoformat() and proved(w) for w in (last, first[0]))
                or not str(last["run_id"] or "").strip()):
            return {}, "the selection arms' week of %s is not recorded whole: one rehearsal with a row of each reading, each proved before its entry opened" % f
        if len({w["payload_sha256"] for w in weeks if w["made_at"] == last["made_at"]}) != 1:
            return {}, "two different records of the selection arms' week of %s have one moment" % f
        pair = (first[0], last)
        named = [p for p in passes if {p["weekly_run"], p["v6_run"]} & {w["run"] for w in pair}]
        if any(sum(1 for w in weeks if w["run"] == x["run"]) != 1 for x in pair):
            return {}, "a record of the selection arms' week of %s is there more than once" % f
        if len(named) == 1 and sum(1 for p in passes if p["run"] == named[0]["run"]) != 1:
            named = []
        why = "no pass, or more than one, names a record of it" if len(named) != 1 else pass_fault(named[0], pair, commits, opens, repository, done, touched)
        if why:
            return {}, "the selection arms' last rehearsal of the week of %s is not proved to have been completed: %s" % (f, why)
        out["selection_arms %s recorded" % f] = "run:%s" % last["run_id"]
        if judged and all((v["verdict"], v["reason"], v["record_run"], v["payload_sha256"]) == ("kept", "the same", last["run"], last["payload_sha256"])
                          and R._micros(v["made_at"]) >= opens for v in judged):
            out["selection_arms %s kept" % f] = "run:%s" % judged[0]["run_id"]
        return out, ""
    except (AttributeError, KeyError, StopIteration, TypeError, ValueError) as e:
        return {}, "a row of the basis is not one that arms_sql() gives (%s)" % type(e).__name__


def _text_of(row: Any) -> Any:
    """What a row of the basis says, once its text is the one that the query took the digest of."""
    if hashlib.sha256(row["basis"].encode("utf-8")).hexdigest() != row["sha256"]:
        raise ValueError("another digest")
    return json.loads(row["basis"])


def export_fault(row: Any, window: Any, now: _dt.datetime) -> str:
    """PURE: '' when the store was asked for this row within the registry's freeze_window and no later than the freeze, by its own clock and under the
    row's digest; else why not. A row says what the store held when it was asked: one of before the window cannot know a rehearsal that was proved
    after it, nor a verdict, and nothing else in it tells (the review of d21101b4: "Checking the current time against freeze_window does not
    establish when either export was read")."""
    try:
        said = _text_of(row)
        name = "the rehearsal of %s" % said["session"] if "session" in said else "the selection arms' week of %s" % said["formation"]
        since, until = (_dt.datetime.fromisoformat(str(window[k]).replace("Z", "+00:00")) for k in ("from", "to"))
        at = said.get("read_at")
        if type(at) is not int:
            return "the export of %s does not say when the store was asked for it" % name
        if not since <= R._micros(at) <= min(until, now):
            return "the export of %s was not read within the window that the registry names for its freeze, and before the freeze" % name
    except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
        return "a row of the basis, or the registry's window, does not say when it was read"
    return ""


def at_commit(root: Path, commit: str, files: Sequence[str]) -> Dict[str, str]:
    """{file: its SHA-256 in that commit}, by the checkout's own history. {}: the checkout does not know the commit, or does not come from it: that is
    no reviewed checkout. "The freeze cannot establish that earlier code ran by hashing today's checkout alone" (P1-3 of the review of 15a0899f)."""
    def git(*a: str) -> "subprocess.CompletedProcess[bytes]":
        return subprocess.run(["git", "-C", str(root), *a], capture_output=True, check=False)
    if not _COMMIT.fullmatch(commit) or git("merge-base", "--is-ancestor", commit, "HEAD").returncode:
        return {}
    got = {f: git("cat-file", "blob", "%s:%s" % (commit, f)) for f in files}
    return {f: hashlib.sha256(x.stdout).hexdigest() for f, x in got.items() if x.returncode == 0}


def session_fault(day: str, now: _dt.datetime) -> str:
    """PURE: '' when that is a session of the calendar and it is over, else why it can be no rehearsal yet."""
    try:
        d = _dt.date.fromisoformat(day)
    except ValueError:
        return "a receipt names no day"
    if d.isoformat() != day or R.session_open(d) is None:
        return "%s is no session of the calendar" % d
    h, m = (R.us_sessions.hours(d) or ((0, 0), (0, 0)))[1]
    return "" if _dt.datetime(d.year, d.month, d.day, h, m, tzinfo=ZoneInfo("America/New_York")) <= now else "the session of %s is not over" % d


def made_with(b: Dict[str, Any]) -> Dict[str, Any]:
    """PURE: the code and the settings of one body of the query's row. short: the files that a producer has to name and does not, for each by itself.
    One file with two digests in one day "differs": said by freeze()."""
    files: Dict[str, Any] = {}
    short: Dict[str, List[str]] = {}
    for name, _way in _PARTS:
        mine = b.get(name) or {}
        producer, needs = _NEEDS[name]
        gone = sorted(f for f in needs if not _SHA.fullmatch(str(mine.get(f) or "")))
        if gone:
            short[producer] = gone
        for f, sha in mine.items():
            files[f] = sha if files.get(f, sha) == sha else "differs"
    return {"commit": b.get("commit"), "files": files, "short": short, "settings": {p: (b.get("settings") or {}).get(p) or {} for p in R.PRODUCERS}}


def receipt_of(row: Any) -> Tuple[Optional[Dict[str, Any]], str]:
    """PURE: (what the freeze reads of the rehearsal of one session, '') or (None, why it is none). Whether it counts is asked of the receipt's own
    rule: the rows of the store are put before decision_receipt.decision_of(), each body in short - by a digest of its own, in the place of the
    digest that the query found to be the body's - and the seals and the proofs as they are. So a body without a seal, a seal without a proof,
    a proof that was read after the open, two seals on two receipts, and a list that holds a security which the other list was proved for before
    (second_authority(); P1-1 of ChatGPT's review of 1596cfe6) are here what they are for the paper ledger. parts: the receipt of each list
    that was decided; beside: the other receipts that the day's word rests on, each by the kind that it was proved under. All were made by the same code with
    the same settings. A technical receipt that a later one took the place of altogether is neither."""
    try:
        said = _text_of(row)
        day, short, rows, made = str(said["session"]), {}, [], {}
        proved = sorted({_dt.date.fromisoformat(x).isoformat() for x in said["proved"] or []})
        if R.session_open(_dt.date.fromisoformat(day)) is None:
            return None, "%s is no session of the calendar" % day
        for b in said.get("bodies") or []:
            if b["text_sha256"] != b["sha256"] or b["receipt_id"] != R.receipt_id(day, b["sha256"]):
                continue                                                      # not whole: decision_receipt does not know it either (_bodies)
            doc = {k: b["said"].get(k) for k in ("session", "class", "kind", "built_at")}
            doc.update(sources={x: {"day": (b["said"].get("days") or {}).get(x), "decisions": [{"symbol": str(d["symbol"]), "decision": str(d["decision"])} for d in b["said"]["holds"][x] or []]} for x in R.SOURCES}, evidence={"receipt_id": b["receipt_id"], "sha256": b["sha256"]})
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
    of = {x: part["evidence"]["receipt_id"] for x, part in got["parts"].items()} or {"technical": got["evidence"]["receipt_id"]}      # of a technical day: the technical receipt
    # a list without a decision has its word, OFF or technical, from the technical receipt that was proved; and one whose decision was refused for the other list's sake has a proved receipt too.
    # They are no parts of the decision, and they are evidence of the day (P1-1 of ChatGPT's review of 4c8ff454: the freeze took a list that a technical receipt called OFF for one that is on)
    seals = {k[len(R.REHEARSAL):]: doc["evidence"]["receipt_id"] for k, doc in R.sealed(rows, day).items() if k.startswith(R.REHEARSAL)}
    beside = {k: rid for k, rid in seals.items() if k not in got["parts"] and (k in R.SOURCES or len(got["parts"]) < len(R.SOURCES))}
    first, days = made[next(iter(of.values()))], {x: got["sources"][x]["day"] for x in R.SOURCES}
    if any(made_with(made[x]) != made_with(first) for x in (*of.values(), *beside.values())):
        return None, "the lists of %s were decided by receipts with other code or other settings" % day
    said_by = lambda k, rid: {"receipt_id": rid, "sha256": made[rid]["sha256"], "by": granted(rows, day, R.REHEARSAL + k)}  # noqa: E731
    return dict(made_with(first), session=day, beside={k: said_by(k, rid) for k, rid in beside.items()}, parts={x: {"receipt_id": rid, "sha256": made[rid]["sha256"]} for x, rid in of.items()}, days=days, proved=proved,
                evidence={x: dict({k: made[rid].get(k) for k in ("publication", "calendar_now")}, settled=(made[rid].get("settled") or {}).get(x), by=granted(rows, day, R.REHEARSAL + x))
                          for x, rid in of.items() if x in R.SOURCES}), ""


def granted(rows: Sequence[Dict[str, Any]], day: str, kind: str) -> Optional[Dict[str, Any]]:
    """PURE: what the proof that made this kind's receipt count says of the run that wrote it ("by": decision_receipt 1.0.6), or None: when it says nothing, or when
    more than one proof can be the one. Which reading it was is the receipt's own word, _proved(): the first that qualified, by the time of the reading and
    not by that of its row, and none from before the seal (P1-2 of ChatGPT's review of 4c8ff454)."""
    proved, seal = R._proved(rows, day).get(kind), R.seal_of(rows, kind)
    if proved is None or seal is None:
        return None
    mine = [r for r in rows if r["row_kind"] == "proof" and (r["session"], r["kind"], r["receipt_id"], r["sha256"]) == (day, kind, seal["receipt_id"], seal["sha256"]) and R._read_at(r, day) == proved[1]]
    said = json.loads(mine[0]["body"]).get("by") if len(mine) == 1 else None
    return said if isinstance(said, dict) else None


def rests_on(r: Dict[str, Any], frozen: Dict[str, Any]) -> List[str]:
    """PURE: what of the evidence that decided this rehearsal the registry to be frozen would not take. The code and the settings that made_with() reads are
    of five places in a receipt; the decision rests on more: the page of the rebound list as it was read AT THE CUT, every look since the cut, an empty
    cut of before that had settled a list already (P1-1 of ChatGPT's review of ebb87771: with an empty cut of four picks and a later one of three the
    frozen system bought where the rehearsal had decided NO BUY), and what was read after the receipt was built, until its proof (P1-1 of its review of
    d3cfbc1d). r["evidence"]: of each list that was decided, the record and the calendar of the receipt that decided it, which cut settled it
    ("settled") and whose run proved it ("by"). Asked are the receipt's own rules, once as in the rehearsal and once under `frozen`.
    r["beside"]: the technical receipt, or that of a list that was refused, where the day's word rests on it: it too is proved by its own run.
    WHO GRANTED IT: the proof names the very receipt that it proves; a run that completed the seal of another one had evidence that is not in the store.
    ON WHICH CALENDAR: each reading of the run that granted the main list - the receipt's, the seal's and the proof's at least - is of the
    settings and the files to be frozen.
    BY WHICH CUT: the one that the receipt names. The rule cannot be asked again here which one it was: it goes by the rights that the session before
    had proved (P1-2 of the same review). That cut, or the day's own, has to pass under `frozen` as it did.
    What is missing or says two things is no evidence: such a rehearsal does not count for the freeze, whatever it is for a reader of its decision."""
    out: List[str] = []
    day, plain = _dt.date.fromisoformat(r["session"]), {"status": "draft"}
    calendar_of = R.made_by({"producer": {"files": {f: (frozen.get("parents") or {}).get(f) for f in plan_publication.PRODUCERS["calendar_sync"]}, "settings": (frozen.get("settings") or {}).get("calendar_sync")}})
    beside = r.get("beside") or {}
    for k in sorted({*beside, *(["technical"] if "technical" in (r.get("parts") or {}) else [])}):      # no decision of a list, so no calendar and no cut are asked of it: only whose run proved it
        own = beside.get(k) or {}
        if not isinstance(own.get("by"), dict):
            out.append("the %s receipt: no single first proof says whose run granted it" % k)
        elif (own["by"].get("receipt_id"), own["by"].get("sha256")) != (own.get("receipt_id"), own.get("sha256")):
            out.append("the %s receipt: it was granted by the run of another receipt" % k)
    for x in sorted(k for k in r.get("parts") or {} if k in R.SOURCES):
        held = (r.get("evidence") or {}).get(x) or {}
        record, since, by, chose = held.get("publication"), held.get("calendar_now"), held.get("by"), held.get("settled")
        if not isinstance(record, dict) or not record.get("cut"):
            out.append("%s: the plan's record is not in the basis" % x)
            continue
        if not isinstance(by, dict):
            out.append("%s: no single first proof says whose run granted it" % x)
        elif (by.get("receipt_id"), by.get("sha256")) != (r["parts"][x].get("receipt_id"), r["parts"][x].get("sha256")):
            out.append("%s: it was granted by the run of another receipt" % x)
        elif x == "primary" and (not isinstance(by.get("calendar"), list) or len(by["calendar"]) < 3 or any(d != calendar_of for d in by["calendar"])):
            out.append("%s: a reading of the calendar that it was granted on is not there, or is of other settings or other code" % x)
        if not isinstance(chose, dict) or chose.get("said") is not True:
            out.append("%s: the receipt does not say which cut settled it" % x)
            continue
        if chose.get("cut_at") is not None:
            named = [e for e in [*(record.get("earlier") or []), *([record["stood"]] if record.get("stood") else [])] if str((e.get("cut") or {}).get("at")) == chose["cut_at"]]
            alone = dict(record, earlier=named, stood=None)
            if len(named) != 1 or R.settled(alone, day, plain).get(x) != chose["cut_at"]:
                out.append("%s: the cut that the receipt names for it is not one that settled it" % x)
            elif R.settled(alone, day, frozen).get(x) != chose["cut_at"]:
                out.append("%s: an earlier cut that settled it was made with other settings or other code" % x)
            continue
        made = record["cut"]
        more = [w for w in R.cut_faults(record, frozen, None) if w not in R.cut_faults(record, plain, None)]
        calendar = R.calendar_fault(((made.get("evidence") or {}).get("calendar") or {}).get("producer"), frozen)
        if x == "primary":
            more += calendar
            more += ["when it was authorized, %s" % w for w in R.calendar_fault(since.get("producer"), frozen)] if since is not None else []
        else:
            list_ = (made.get("sources") or {}).get("rebound_list") or {}
            if list_.get("page_sha256"):
                more += R.producer_fault("rebound_watch", list_.get("producer"), list_["page_sha256"], R._when_iso(made.get("at")), frozen)
                if calendar and list_.get("read"):
                    more.append("it was bought from with the seats that the primary list left, and %s" % calendar[0])      # as record_faults() has it
        out += ["%s: %s" % (x, w) for w in more]
    return out


def settings_fault(receipts: Sequence[Dict[str, Any]], root: Path) -> List[str]:
    """What keeps the settings of the last receipt from being the ones to freeze: a producer without any, a name that its workflow does not declare, a
    value of a form that has no place in a public file, a setting that another of the receipts has otherwise. A value is never said here, nor a
    name that no workflow has."""
    out, last, names, public = [], (receipts[-1].get("settings") or {}), declared(root), public_defaults(root)
    for p in R.PRODUCERS:
        mine = last.get(p) or {}
        if not mine or not all(isinstance(k, str) and isinstance(v, str) for k, v in mine.items()):
            out.append("the last receipt does not hold the settings of %s" % p)
            continue
        strange = sorted(k for k in mine if k not in names[p])
        if strange:
            out.append("%s has %d setting(s) that its workflow does not declare" % (p, len(strange)))
        odd = sorted(k for k, v in mine.items() if k in names[p] and form_fault(k, v, public))
        if odd:
            out.append("%s has setting(s) that have no place in a public file: %s" % (p, ", ".join(odd)))
        for r in receipts[:-1]:
            other = (r.get("settings") or {}).get(p) or {}
            moved = sorted(k for k in {*mine, *other} if mine.get(k) != other.get(k) and k in names[p]) if other else []      # a receipt from before a producer was recorded says nothing of it
            if moved or other and set(other) - names[p] != set(strange):
                out.append("%s ran with other settings on %s: %s" % (p, r.get("session"), ", ".join(moved) or "a name that its workflow does not declare"))
    return out


def public_fault(reg: Dict[str, Any], new: Dict[str, Any], root: Path) -> List[str]:
    """PURE but for the workflows of `root`: what of the registry the freeze has changed, and that has not the form it must have in a public file. The
    whole of it, by place: nothing is written that no rule here speaks of. Its place is said, and never what stands there."""
    names, public, got = declared(root), public_defaults(root), new.get("frozen_from") or {}
    every = lambda x, form: isinstance(x, str) and form.fullmatch(x) is not None  # noqa: E731

    def receipt(r: Dict[str, Any]) -> bool:
        return (set(r) == {"session", "days", "parts"} and every(r["session"], _DAY) and set(r["days"]) == set(R.SOURCES) and set(r["days"].values()) <= {*R.WHOLE_DAYS, "OFF", "technical"}
                and bool(r["parts"]) and set(r["parts"]) <= {*R.SOURCES, "technical"} and all(set(x) == {"receipt_id", "sha256"} and every(x["sha256"], _SHA) and x["receipt_id"] == R.receipt_id(r["session"], x["sha256"]) for x in r["parts"].values()))
    ok = {"a part of it that the freeze does not set": {k for k in {*reg, *new} if reg.get(k) != new.get(k)} <= {"status", "version", "frozen_on", "parents", "settings", "frozen_from"},
          "the status, the version or the time": (new.get("status"), new.get("version")) == ("frozen", VERSION) and every(new.get("frozen_on"), re.compile(_DAY.pattern + r"T[0-9]{2}:[0-9]{2}:[0-9]{2}Z")),
          "the parents": set(new.get("parents") or {}) == set(reg.get("parents") or {}) and all(every(x, _SHA) for x in new["parents"].values()),
          "the settings": set(new.get("settings") or {}) == set(R.PRODUCERS) and all(k in names[p] and isinstance(v, str) and not form_fault(k, v, public) for p, x in new["settings"].items() for k, v in x.items()),
          "frozen_from": set(got) == {"receipts", "commit", "prerequisites", "by"} and got["by"] == "scripts/freeze_registry.py %s" % __version__,
          "the commit": every(got.get("commit"), _COMMIT),
          "the evidence of the prerequisites": list(got.get("prerequisites") or {}) == list((reg.get("starts") or {}).get("prerequisites") or []) and all(every(x, _RUN) for x in (got.get("prerequisites") or {}).values()),
          "the receipts": bool(got.get("receipts")) and all(receipt(r) for r in got["receipts"])}
    return ["not in the form of a public file: %s" % k for k, good in ok.items() if not good]


def freeze(reg: Dict[str, Any], receipts: Sequence[Dict[str, Any]], root: Path, now: _dt.datetime, passed: Sequence[str] = (), held: Optional[Dict[str, str]] = None,
           was: Optional[Callable[[str, Sequence[str]], Dict[str, str]]] = None) -> Tuple[Optional[Dict[str, Any]], List[str]]:
    """(the frozen registry, []) or (None, why not). PURE but for the files of `root` and its history. passed: the evidence that each prerequisite of starts
    has passed, one public reference for each of them, in their order. held: {what the store proves: the reference that it names for it} (arms_of()).
    was(commit, files): what the files were in the commit of a rehearsal (at_commit())."""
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
        window = starts.get("freeze_window") or {}
        since, until = (_dt.datetime.fromisoformat(str(window.get(k)).replace("Z", "+00:00")) for k in ("from", "to"))
        if not since < until <= by:
            out.append("the window that the registry names for its freeze is none, or ends after freeze_by")
        elif not since <= now <= until:
            out.append("it is not between %s and %s, the window that the registry names for its freeze" % (window["from"], window["to"]))
        if R.session_open(first) is None or first <= now.date():
            out.append("the first session is not one that is ahead")
    except (TypeError, ValueError):
        first = None
        out.append("the registry names no first session, or no time for its freeze")
    asked, ways, lines = list(starts.get("prerequisites") or []), list(starts.get("proved_by") or []), [str(x) for x in passed]
    if not asked or len(ways) != len(asked):
        out.append("the registry does not say of each prerequisite what proves it")
    if len(lines) != len(asked) or not all(x.strip() for x in lines):
        out.append("%d prerequisite(s) have to have passed, each with one reference: %d were given, %d of them empty" % (len(asked), len(lines), sum(1 for x in lines if not x.strip())))
    else:
        for n, (way, line) in enumerate(zip(ways, lines), 1):
            if not _RUN.fullmatch(line):
                out.append("the evidence of prerequisite %d is not a public reference: run:<the number of a run of this repository>" % n)
            elif (held or {}).get(way) != line:
                out.append("the evidence of prerequisite %d is not the run that the store names for it (%s)" % (n, way))
    parents = {f: hashlib.sha256((root / f).read_bytes()).hexdigest() if (root / f).is_file() else None for f in reg.get("parents") or {}}
    gone = sorted(f for f, sha in parents.items() if sha is None)
    if gone:
        out.append("parent(s) that are not in the checkout: %s" % ", ".join(gone))
    every = {*R.FILES, *plan_publication.FILES, *(f for x in plan_publication.PRODUCERS.values() for f in x)}
    if every - set(parents):
        out.append("file(s) of a decision that the registry does not name: %s" % ", ".join(sorted(every - set(parents))))
    if not receipts or any(not r.get("parts") or not all(_SHA.fullmatch(str(x.get("sha256"))) and x.get("receipt_id") == R.receipt_id(str(r.get("session")), x["sha256"]) for x in r["parts"].values()) for r in receipts):
        return None, out + ["no receipt was given, or one that has not the name of its own session and body"]
    late = [x for x in (session_fault(str(r["session"]), now) for r in receipts) if x]
    if late or [r["session"] for r in receipts] != sorted({r["session"] for r in receipts}):
        return None, out + (late or ["the receipts are not in the order of their days, one for each"])
    # every row names the rehearsals that the store has proved from the first one that was asked for with it: its own is among them, and each one
    # that any row names was handed in. A row that is lost on the way is named by the others
    handed = {r["session"] for r in receipts}
    if any(r["session"] not in (r.get("proved") or ()) for r in receipts):
        out.append("a row of the basis does not name its own session among the rehearsals that the store has proved")
    left_out = sorted({x for r in receipts for x in r.get("proved") or ()} - handed)
    if left_out:
        out.append("the store holds rehearsals that count and were not handed in: %s" % ", ".join(left_out))
    last = receipts[-1]
    ran = last.get("files") or {}
    for producer, files in sorted((last.get("short") or {}).items()):
        out.append("in the rehearsal of %s %s does not name every file of its own: %s" % (last["session"], producer, ", ".join(files)))
    other = sorted(f for f in every if ran.get(f) != parents.get(f))
    if other:
        out.append("the rehearsal of %s did not run the code that would be frozen: %s" % (last["session"], ", ".join(other)))
    # each rehearsal that the registry designates decided every list that is on, by this code and with these settings. The last receipt may be of a
    # technical day beside it: its code and its settings are the ones that are frozen all the same
    day_of = lambda r, x: (r.get("days") or {}).get(x)  # noqa: E731
    named, bound = [str(x) for x in starts.get("rehearsals") or []], {last["session"]: last}
    if not named:
        out.append("the registry designates no rehearsal")
    for day in named:
        r = next((x for x in receipts if x["session"] == day), None)
        if r is None:
            out.append("the rehearsal of %s, which the registry designates, is not among the receipts" % day)
            continue
        bound[day] = r
        if r.get("settings") != last.get("settings") or r.get("short") or any((r.get("files") or {}).get(f) != ran.get(f) for f in every):
            out.append("the rehearsal of %s, which the registry designates, did not run this code with these settings" % day)
        if not all(day_of(r, x) in (*R.WHOLE_DAYS, "OFF") for x in R.SOURCES) or not any(day_of(r, x) in R.WHOLE_DAYS for x in R.SOURCES):
            out.append("the rehearsal of %s, which the registry designates, did not decide every list that is on: %s" % (day, ", ".join("%s %s" % (x, day_of(r, x) if day_of(r, x) in ("OFF", "technical", *R.WHOLE_DAYS) else "no day") for x in R.SOURCES)))
    # and every rehearsal that the store has proved from the first designated one on ran this code with these settings too, by a commit of this
    # history: the days between the designated rehearsal and the freeze are days of the frozen system (P1-4 of ChatGPT's review of 42a34637:
    # "Hold every proved rehearsal from the designated one onward to the complete producer identities, parent digests and settings"). A receipt
    # of before the first designated one may be older than that
    for r in receipts:
        if named and r["session"] >= min(named) and r["session"] not in bound:
            bound[r["session"]] = r
            if r.get("settings") != last.get("settings") or r.get("short") or any((r.get("files") or {}).get(f) != ran.get(f) for f in every):
                out.append("the rehearsal of %s, after the designated one, did not run this code with these settings" % r["session"])
    for day, r in sorted(bound.items()):
        then = (was or (lambda commit, files: at_commit(root, commit, files)))(str(r.get("commit")), sorted(parents))
        moved = sorted(f for f, sha in parents.items() if sha is not None and then.get(f) != sha)
        if moved:
            out.append("the commit that the rehearsal of %s ran on is not one of this checkout's history" % day if not then else
                       "parent(s) that are not what the checkout of the rehearsal of %s held: %s" % (day, ", ".join(moved)))
    if last.get("settings"):
        frozen = {"status": "frozen", "parents": parents, "settings": last["settings"]}
        for day, r in sorted(bound.items()):
            out += ["the rehearsal of %s was decided on what the frozen registry would not take: %s" % (day, w) for w in rests_on(r, frozen)]
    out += settings_fault(receipts, root)
    if out:
        return None, out
    new = copy.deepcopy(reg)
    new.update(status="frozen", version=VERSION, frozen_on=now.astimezone(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), parents=parents,
               settings={p: dict(sorted(last["settings"][p].items())) for p in R.PRODUCERS},
               frozen_from={"receipts": [{k: r.get(k) for k in ("session", "days", "parts")} for r in receipts], "commit": last.get("commit"),
                            "prerequisites": dict(zip(asked, lines)), "by": "scripts/freeze_registry.py %s" % __version__})
    stamp = {"read": True, "status": new["status"], "first_session": starts["first_session"], "parents": new["parents"], "settings": new["settings"]}
    wrong = ["the receipt's own check does not take it: %s" % x for x in R.registry_fault(stamp, root, first)] + public_fault(reg, new, root)
    return (new, []) if not wrong else (None, wrong)


def weeks_of(reg: Dict[str, Any]) -> List[str]:
    """PURE: the weeks of the selection arms that the registry's prerequisites name, in order, each once."""
    return sorted({m[1] for x in (reg.get("starts") or {}).get("proved_by") or [] for m in [re.fullmatch(r"selection_arms (\d{4}-\d{2}-\d{2}) \w+", str(x))] if m})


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
    ap.add_argument("--passed", action="append", default=[], help="the evidence of one prerequisite, run:<number>, in the registry's order; once for each")
    ap.add_argument("--write", action="store_true", help="write the registry; without it the result is only said")
    ap.add_argument("--sql", nargs="+", metavar="SESSION", help="print the read-only queries for these sessions and for the selection arms' weeks that the registry names, and stop")
    a = ap.parse_args(list(argv) if argv is not None else None)
    say = lambda m: print("[freeze-registry] %s" % m, flush=True)  # noqa: E731
    path = root / R.REGISTRY
    draft = path.read_text(encoding="utf-8")
    if a.sql:
        print(";\n\n".join([basis_sql("PROJECT", "DATASET", a.sql), *(arms_sql("PROJECT", "DATASET", f) for f in weeks_of(json.loads(draft)))]))
        return 0
    now = now or _dt.datetime.now(_dt.timezone.utc)
    try:
        basis = json.loads(Path(a.basis or "").read_text(encoding="utf-8"))
        read, arms = [receipt_of(x) for x in list(basis["receipts"])], [arms_of(x, now, REPOSITORY) for x in list(basis.get("arms") or [])]
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
        say("the basis could not be read (%s)" % type(e).__name__)
        return 2
    if any(why for _x, why in (*read, *arms)):
        for why in sorted({why for _x, why in (*read, *arms) if why}):
            say("NOT FROZEN: %s" % why)
        return 1
    if sorted(str(_text_of(x)["formation"]) for x in basis.get("arms") or []) != weeks_of(json.loads(draft)):      # P1-2 of ChatGPT's review of 42a34637: two exports of one week were read as one, the better of each
        say("NOT FROZEN: the basis has to hold one export of the selection arms for each week that the registry names, and no other: %s" % (", ".join(weeks_of(json.loads(draft))) or "none"))
        return 1
    receipts = [r for r, _why in read if r is not None]
    new, why = freeze(json.loads(draft), receipts, root, now, a.passed, {k: v for x, _why in arms for k, v in x.items()})
    old = [export_fault(x, (json.loads(draft).get("starts") or {}).get("freeze_window"), now) for x in (*basis["receipts"], *(basis.get("arms") or []))]
    if any(old):
        new, why = None, [*why, *sorted({x for x in old if x})]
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
