#!/usr/bin/env python3
"""scripts/paper_recommendations.py - every buy the page gives, held as a paper recommendation for four weeks.

VERSION 1.4.3 (2026-12-22)

WHY
Owner, 18 Dec 2026 00:58 Riyadh: "if there is a recommendation to buy it will not disappear after one day; also we
should measure whether our recommendation to buy achieved the best return or not". The audit of that night found
682 buy episodes on 317 names from 31 Oct to 17 Dec, a median life of two sessions, 44% of them one session: the
INVESTABLE label is re-decided every day against a hard threshold, so the list flickers and no buy is ever measured
over a life of its own. ChatGPT ruled the same night (P1): give every buy a lifecycle on the portfolio-evidence
calendar - formation on the last US session of each week, entry at the next scheduled open, a four-week hold, no
duplicate positions and no reset of the holding clock - and keep the daily label history apart from the active paper
recommendations. Stop- or SELL-triggered exits are separate registered experiments and are not here.

1.1.0 - ChatGPT's review of 1.0.0 (370f250f; tests/test_paper_recommendations_review.py): final weekly membership
after the entry open (provisional before it), fills resolved before a holding counts, prices chosen by exact dates in
one source, archived outcomes carried, paired reporting with its denominators, the eligible-universe rank
(--universe), the run row written only after the episodes read back.

1.2.0 - ChatGPT's recheck of 45b4e3e6 (tests/test_paper_lifecycle_45b.py, tests/test_paper_publication_45b4e3e6.py,
tests/test_paper_rank_review.py; 21 of 25 failed) and its ruling on missing entry evidence:
  membership   the roster itself is frozen, not only its capture times: the run row keeps, privately, every final
               formation's names with their pages and capture evidence (column membership); later runs restore that
               roster - a changed or vanished capture is flagged, never allowed to replace or erase it. A capture is
               complete against the median rows of the page's captures available by the formation's deadline (the
               last 20; a lone first capture is its own reference), never against later weeks. A capture without a
               row count is used but flagged unverified. Two rows of one name in one capture with the same snapshot
               date and different labels are a conflict: the name is left out and counted.
  lifecycle    ChatGPT's ruling: a later signal while the outcome of an earlier one is unknown is recorded as blocked;
               an unresolved entry (no_bars) is neither a fill nor a holding nor a scored return and is never released
               by elapsed time; a verified unfilled entry releases the name; a confirmed purchase is released only by
               an evidenced exit (closed), never by four weeks passing. A confirmed entry is immutable evidence: when its
               source later rotates out, the episode keeps its entry and becomes exit_unpriced (or keeps its last mark,
               flagged stale), never no_bars. Conflict flags are history: a carried episode keeps them.
  prices       a day without volume in any source at a needed date is a verified halt, for episodes, benchmarks and
               the universe alike; a source that prices it is flagged halt_conflict. An open episode is marked by the
               source with the latest complete pair (entry open and a close), not by a stale partial deep series.
  benchmarks   resolved on the episode's own frozen dates, also after the name left the data; the excess is always
               the episode's own net less the benchmark.
  ranks        a closed episode is ranked only if its name is in its formation's eligible universe with a priced
               return equal to its own gross over the same opens; else it is unranked with the reason (absent, unpriced,
               conflicting). The universe reads stock and fund history like the episodes, with the same halt veto. The
               eligible roster's size and digest are pinned at the first ranking; a later difference withholds that
               formation's ranks.
  publication  the episodes digest covers every field; episode ids must be unique; the run row carries the report,
               the membership and a content key (report + episodes without run ids or the carried mark), each with its
               SHA-256, all read back before the run is called committed - and verified again when a later run restores
               it: a committed run that no longer verifies stops every later run for reconciliation (an episode write
               without a run row is still ignored). A run is skipped only when its report and its content key both
               equal the last committed run's. The --out file says committed only after both read-backs.
  reporting    per formation: labelled = new + reselected + blocked, the fill outcomes, closed = ranked + unranked,
               and the ranked episodes' mean gross, the universe median, mean percentile, above-median and top-quartile
               counts with the universe's coverage.

1.2.1 - ChatGPT's recheck of 4b21f4ee (tests/test_paper_endpoint_evidence_4b21f4ee.py, tests/test_paper_freeze_4b21.py,
tests/test_paper_rank_consistency_4b21.py; 11 of 14 failed): every source's evidence at every needed date is read
before a complete pair is chosen, so a zero-volume exit in a source without the entry still halts the exit, and a mark
never falls on a day another source shows without volume; a verified exit halt is carried like a final outcome; a
confirmed entry that a source restates, or a fresh basis that disagrees over the stored span, is flagged
stored_conflict; an open mark never goes back to an older one. Empty weeks (no_capture) are frozen too, so a
backfilled capture cannot add a formation behind committed episodes, and a new run that would drop a committed episode
stops. Restoring needs exactly one run row for the last run; a recorded run without its episode table stops a dry read
too. A capture's unverified flag survives restoration. A pick is ranked on its matched universe value (exact ties), so
it cannot beat itself. The universe's eligibility handles same-snapshot conflicts like the labels.

1.2.3 - ChatGPT's note on d60314f5 ("before activation, flag later benchmark halts that contradict frozen prices"):
a carried SPY / RSP return whose entry or end date is later found halted in any source is flagged
benchmark_conflict and stored_conflict and withdrawn; the halted endpoint then keeps it unavailable.

1.2.2 - ChatGPT's recheck of 8b4b15e3 (tests/test_paper_halt_rotation_8b4b15e3.py, tests/test_restore_8b4.py; 10 of 11
failed; its candidate patch applied): a known exit halt is kept when no source has the entry; dated halt evidence per
role (the stock, SPY, RSP) is kept in the episode's private flags, so a halted endpoint stays unavailable after the
source rotates; a carried mark passes the same halt test and never rolls back to a halted date (mark floor); a changed
row count at the same capture time is capture_changed; the content key binds the private roster; every run marker's
time must agree with its id before the latest is chosen.

1.3.0 - ChatGPT's readiness ruling and design review of 22 Dec: what had to exist before recording is switched on.
  completion   captured_at is stamped before the page is read, so it does not prove that the page was read before the
               entry open. Two records do. A replay reads the last write of the capture's daily partition
               (INFORMATION_SCHEMA.PARTITIONS). A forward formation needs the row the archive job appends when the load
               is done (capture_completions, archive_to_bigquery 1.4.0), and the stored page must still have that row's
               count and digest. The choice is made on what was there at the entry open: a capture finished later is
               dropped before the reference median is taken (capture_late), and one lost or altered since counts with
               the size it had when it was loaded.
  lost         a second run of one day replaces that day's partition; each completion row names what its load
               replaced. When the capture to use is empty or no longer stored as it was, or any capture that the choice
               rests on, from the oldest of the completeness reference to the open, is not accounted for, the formation
               is unverified: no roster and no episode, for good. An older capture is never put in its place.
  one reading  a run that makes a formation final reads the evidence again after the labels and the eligible names; if
               anything changed in between, it records nothing.
  universe     the eligible universe of a formation is frozen with its roster (paper_rec_universe: one row a name, read
               back; its count and digest are in the membership). Ranks use the frozen names, never a list rebuilt later;
               a week recorded without them is never ranked (not_frozen).
  forward      FORWARD_START is the first formation of the forward trial. A formation counts as forward only when a run
               had been seen recorded before its close (paper_rec_commits, written after the read-back; a run's own time
               is when it began); otherwise it is a replay flagged not_prospective. The forward trial
               has its own book: a name held in the replay does not block it. Every figure of the report is of the
               replay or of the forward trial, never of both.
  rehearsal    --rehearse runs the write path twice on tables of its own (paper_rec_rehearsal_*). Pass 1 starts from
               nothing and must record a new run with at least one episode, read back. Pass 2 has the same clock and the
               same answers to every question that draws on the archive, prices included, restores pass 1's run from the
               tables, must reproduce its report, content and membership digests, and is stopped before it can send a
               load. A query or a load that names a real
               paper table stops it.

1.4.3 - one run also hands its caller the recommendations, the scheduled weeks with their status and the days without
  trading that the daily tables show, as it measured them, for scripts/exit_replay.py. What is read, reported and recorded is unchanged.

1.4.2 - a recorded week whose capture is now said to have been loaded at another time than it was recorded with is flagged
  completion_changed. read_weeks() names the weeks whose completion rows contradict themselves (completion_contradicted)
  instead of stopping on them; a run of the ledger still stops. A page loaded less than COMPLETION_GRACE ago whose
  completion row is not there yet stops a run that writes (Pending) instead of leaving the week unverified for good, and
  read_weeks() reads the week without that page and flags it completion_pending; after that time the missing row counts as before. ChatGPT, 22 Dec 2026, on the recorder of the selection arms.

1.4.1 - read_weeks(): the scheduled weeks of a span as this ledger fixed them, for scripts/selection_arms.py, and only when
  it asks for them the returns of their eligible names, the names that a verified halt at the entry kept from being bought,
  and the reading of SPY. It writes nothing and reads no episode. What a run reports and records is unchanged.

1.4.0 - the daily bulk tables are read (scripts/bulk_bars.py). The research history stops on the day each name was
  read: on 22 Dec none of the names eligible on 14 Dec had a bar of 21 Dec or later there, so no week that ends from
  then on could be ranked.
  sessions     counted only when the collector's own checks pass on their manifest and commit rows.
  halts        a committed bar with no volume is a verified day without trading for that share and that day, before and
               apart from any price chain; it vetoes an entry, an exit or a mark of an episode, of SPY and RSP, and of
               every eligible name alike.
  prices       the third source, after the deep set and the history. A return still takes both prices from one source;
               in this one, both must lie in one unbroken run of committed sessions from the entry on, with every
               split and dividend between them applied. An open holding takes the latest usable mark of any source
               before the order of the sources is asked; SPY and RSP are read on the holding's own two dates.
  records      an episode keeps its prices as traded; its return is the total return. A later dividend moves neither
               price, so a price that did move was restated: it is flagged, and the outcome gets no rank.
               Every source is held against its own first entry and its own last mark or exit, whichever source is
               asked now, and after the exit too; every source that can read the holding is recorded, because a rank
               rests on the one that is read today, at the first return which that source gave; the picks of a formation
               take their places in its pool together. A later end takes the
               place of the recorded one, an earlier one never does. The recorded entry stands, unless one factor moved
               both prices (a split). The days that showed splits are kept in their order; when one proves to have been
               without trading, that split and all after it are undone. A source gives no result any more for this holding
               when that happened, or when its entry once moved by 4 % or more without such a proof; and one that has
               changed a recorded price can show no split. An outcome that was withdrawn is never replaced.
               An open holding shows the latest recorded mark of any source, never today's reading of a day that is
               recorded, and none of a source that gives no result any more.
  later halts  a halt committed after an outcome was recorded contradicts it: the recorded run stays as written, and
               from then on the outcome is in no figure. An exit that is contradicted releases nothing.
  past weeks   a recorded week keeps its decisions: a name that was blocked in it is never bought in it later, whatever
               evidence arrives (late_fill_withheld). A buy that was recorded after an exit now contradicted stays in the
               ledger under its id as withdrawn: no figure, no place in the book, and never restored.
  dry run      a formation that was never recorded is read by the same rules as a recorded one.

WHAT IT DOES (read only on the archive; research, nothing live reads it)
  1. Formations: the last NYSE session of each calendar week from 30 Oct 2026 (portfolio_evidence's calendar).
  2. The label at a final formation: the page's own INVESTABLE label (Global_Markets or Market_Leaders), US listings,
     equity, price above 0 and 30-day dollar volume of at least 1,000,000 USD, in the frozen captures.
  3. A paper recommendation: a name labelled at a final formation and not held. Entry at the adjusted open of the
     next session; exit at the adjusted open of the session after the fourth formation that follows.
  4. Its result: gross and net of 0.30% a side (the research registry's base cost), against SPY and RSP over the same
     endpoints (no cost). An open recommendation is marked at its last close and is not counted as closed.
  Every formation before FORWARD_START is a replay, labelled as such.

WHAT IT WRITES (only with --write, or with --rehearse to the rehearsal tables; every load is an append)
  paper_rec_runs      one row a run: the report, the private membership and the episodes' count and digests
  paper_rec_episodes  one row a recommendation as it stood at that run
  paper_rec_universe  the eligible names of a formation, once, by the run that froze its roster (1.3.0)
  paper_rec_commits   when a run was seen recorded, written after its read-back (1.3.0)
THE LOG AND THE --out FILE hold counts and averages only - never a symbol, a name list or a membership digest.
"""
from __future__ import annotations

import argparse
import copy
import datetime as _dt
import hashlib
import json
import math
import os
import re
import statistics
import sys
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

__version__ = "1.4.3"

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))

import bulk_bars  # noqa: E402  same folder: the daily tables as adjusted bars

FIRST_FORMATION = "2026-10-30"
FORWARD_START: Optional[str] = "2026-12-31"  # the first formation of the forward trial (agreed 22 Dec 2026)
FORWARD_EVIDENCE = _dt.datetime(2026, 12, 24, tzinfo=_dt.timezone.utc)  # every capture from here on must have its row
COMPLETION_GRACE = _dt.timedelta(minutes=15)         # 1.4.2: how long a page that was just loaded may wait for its completion row
ARCHIVE_LIMIT = _dt.timedelta(minutes=75)            # and how long after its captures' stamp a run of the archive may still load them
HOLD_FORMATIONS = 4
LIQUIDITY_USD = 1_000_000.0
COST_PER_SIDE = 0.003
COMPLETE_SHARE = 0.95                       # a complete capture holds this share of the reference rows at least
REFERENCE_CAPTURES = 20                     # the reference: the median rows of the page's last 20 captures by the deadline
SPLIT_LEAST = Decimal("0.04")               # a price that moved by less is a correction; by this or more it may be a split
ADJUSTED_TOLERANCE = 1e-4                   # two adjustments of one price never differ by more (rounding(), below it)
CONFLICT_TOLERANCE = 1e-6                   # one source on one basis, stored and recomputed, differ beyond this
PAGES = ("Global_Markets", "Market_Leaders")
BENCHMARKS = ("SPY.US", "RSP.US")
SOURCES = ("deep", "research", "bulk")       # the order they are asked in
TABLE_RUNS, TABLE_EPISODES = "paper_rec_runs", "paper_rec_episodes"
TABLE_UNIVERSE, TABLE_COMMITS = "paper_rec_universe", "paper_rec_commits"
LIVE = (TABLE_RUNS, TABLE_EPISODES, TABLE_UNIVERSE, TABLE_COMMITS)
REHEARSAL = ("paper_rec_rehearsal_runs", "paper_rec_rehearsal_episodes", "paper_rec_rehearsal_universe",
             "paper_rec_rehearsal_commits")
EVIDENCE_FROM = "2026-12-22"               # the first day a completion row or a commit row can be of
TABLE_COMPLETIONS = "capture_completions"  # appended by scripts/archive_to_bigquery.py when a page's load is done
QUERY_LABEL = "paper-recommendations"
UTC = _dt.timezone.utc
_SYM = bulk_bars.SYMBOL                      # 1.4.0: the daily tables' own rule for a code

DECIDED = ("unfilled", "open", "closed")    # states a source can decide on its own
CONTRADICTED = "contradicted"               # 1.4.0: recorded as filled, and its entry is now a verified day without trading
WITHDRAWN = "withdrawn"                     # 1.4.0: recorded as bought after an exit that is contradicted now: a second holding
FINAL = ("unfilled", "closed")              # outcomes later runs carry from the archive
HOLDING = ("open", "closed", "open_unpriced", "exit_unpriced")   # an entry that was filled
HISTORY_FLAGS = ("source_conflict", "benchmark_conflict", "halt_conflict", "stored_conflict", "exit_halt",
                 "entry_carried", "halt_contradicts", "price_conflict", "outcome_withdrawn")   # kept by a carried episode, run after run


class Stop(RuntimeError):
    pass


class Contradiction(Stop):
    """1.4.2: what this ledger has recorded says two things. A run stops on it as on any Stop; read_weeks()' caller can tell it
    from a question that failed."""


class Pending(Stop):
    """1.4.2: a page was loaded moments ago and the row that says when is still to come: ask again later."""


def _out(msg: str) -> None:
    print(msg, flush=True)


def _ts(v: Any) -> _dt.datetime:
    if isinstance(v, _dt.datetime):
        return (v if v.tzinfo else v.replace(tzinfo=UTC)).astimezone(UTC)
    s = str(v).strip()
    if re.fullmatch(r"-?\d+(\.\d+)?([eE][+-]?\d+)?", s):
        return _dt.datetime.fromtimestamp(float(s), tz=UTC)
    s = s.replace(" UTC", "+00:00").replace("Z", "+00:00")
    t = _dt.datetime.fromisoformat(s)
    return (t if t.tzinfo else t.replace(tzinfo=UTC)).astimezone(UTC)


def _iso(t: _dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _num(v: Any) -> Optional[float]:
    if v is None or isinstance(v, bool):
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _int(v: Any) -> Optional[int]:
    f = _num(v)
    return int(f) if f is not None else None


def _day(v: Any) -> Optional[str]:
    return None if v in (None, "") else str(v)[:10]


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _flags(v: Any) -> List[str]:
    if isinstance(v, (list, tuple, set)):
        return [str(x) for x in v if x]
    return [x for x in str(v or "").split(",") if x]


def episode_id(formation: str, symbol: str) -> str:
    """Stable across runs: the same formation and name are always the same recommendation."""
    return "pe-" + _sha(f"paper-rec|{formation}|{symbol}")[:20]


def origin_of(formation: str) -> str:
    return "forward" if FORWARD_START is not None and formation >= FORWARD_START else "replay"


def rounding(*readings: Tuple["Bars", str, str]) -> float:
    """1.4.0: how far the four decimals of an adjusted close can move a return over the same two days: each reading's own
    half unit at both ends, twice for a reading that was made anew; never more than ADJUSTED_TOLERANCE. (bars, start, end)."""
    most = max(1e-4 * (1.0 / b.closes[start] + 1.0 / b.closes[end]) * max(1.0, b.closes[end] / b.closes[start])
               for b, start, end in readings)
    return min(ADJUSTED_TOLERANCE, CONFLICT_TOLERANCE + most)


Own = Tuple[float, Optional[str], str, Optional[float], Optional[float]]    # entry, end day, o(pen) | c(lose), its price, gross


def restated(src: Optional["Bars"], entry: str, own: Optional[Own]) -> bool:
    """1.4.0: does a source give another return (by more than its rounding) over the days that another one recorded? No
    when it has not both of them."""
    if src is None or own is None or own[1] is None:
        return False
    a0, a1 = src.open_at(entry), src.open_at(own[1]) if own[2] == "o" else src.close_at(own[1])
    return a0 is not None and a1 is not None and abs((a1 / a0 - 1.0) - own[4]) > rounding((src, entry, own[1]))


def own_of(rec: Dict[str, Any], flags: Sequence[str]) -> Dict[str, Own]:
    """1.4.0: what each source itself gave when it was recorded, as traded: its entry and its last mark or exit. A private
    flag holds it (own_<source>_<entry>[_<day>_<o|c>_<price>_<gross>]) unless the record's columns, the present source's,
    say the same; a flag of that source is the newer word: a closed outcome's columns never change."""
    out: Dict[str, Own] = {}
    for x in flags:
        if x.startswith("own_"):
            v = x.split("_")[1:]
            out[v[0]] = (float(v[1]), v[2], v[3], float(v[4]), float(v[5])) if len(v) == 6 else (float(v[1]), None, "c", None, None)
    name, px = str(rec.get("source") or "none"), _num(rec.get("entry_px"))
    if name in SOURCES and name not in out and px is not None and rec.get("state") in HOLDING:
        closed = rec["state"] == "closed"
        end, end_px, gross = _day(rec.get("marked_on")), _num(rec.get("exit_px" if closed else "mark_px")), _num(rec.get("gross"))
        whole = end and end_px is not None and gross is not None
        out[name] = (px, end, "o" if closed else "c", end_px, gross) if whole else (px, None, "c", None, None)
    return out


def own_now(src: "Bars", entry: str, exit_day: Optional[str], last_day: str, halts: set) -> Optional[Own]:
    """1.4.0: what a source gives today, as traded: its entry, and its exit once that day has come, else its last close
    of a day that was no halt. None without an entry; the entry alone when it has no such end."""
    px = src.raw_opens.get(entry)
    if px is None or src.open_at(entry) is None:
        return None
    due = exit_day is not None and exit_day <= last_day
    end = exit_day if due else max((d for d in src.raw_closes if entry <= d <= last_day and d not in halts), default=None)
    e1 = (src.raw_opens if due else src.raw_closes).get(end) if end and end not in halts else None
    b = (src.open_at(end) if due else src.close_at(end)) if e1 is not None else None
    return (px, end, "o" if due else "c", e1, b / src.open_at(entry) - 1.0) if b is not None else (px, None, "c", None, None)


def reading(src: "Bars", entry: str, own: Own, halts: Sequence[str] = ()) -> str:
    """1.4.0: a source against its own record. A price as traded does not change, so one that did was restated, however
    small, unless one factor moved both recorded prices, of two different days (a split applied to the whole history).
    none     it has not the entry now          same     as recorded          scaled   both prices by one factor
    entry    its entry was corrected: the recorded one stands, and a return is measured from it
    end      its recorded mark or exit, or the adjustment between the two days, was changed; the entry was not
    unclear  its entry moved by 4 % or more (a modelling line) and no common factor is shown: a split or an error. It
             gives no result.
    A price of a day known to be without trading proves nothing."""
    px, end, kind, end_px, gross = own
    a0 = src.raw_opens.get(entry)
    if a0 is None:
        return "none"
    step = a0 / px
    was = Decimal(repr(px))
    still, small = abs(step - 1.0) <= 1e-9, abs(Decimal(repr(a0)) - was) < SPLIT_LEAST * was      # the line itself is not small
    e1 = (src.raw_opens if kind == "o" else src.raw_closes).get(end) if end and end not in halts else None
    a, b = src.open_at(entry), (src.open_at(end) if kind == "o" else src.close_at(end)) if end else None
    if e1 is None or a is None or b is None:
        return "same" if still else "entry" if small else "unclear"
    turn = e1 / end_px
    agrees = abs((b / a - 1.0) - gross) <= rounding((src, entry, end))
    if still:
        return "same" if abs(turn - 1.0) <= 1e-9 and agrees else "end"
    if end != entry and min(abs(step - 1.0), abs(turn - 1.0)) > ADJUSTED_TOLERANCE and abs(step / turn - 1.0) <= CONFLICT_TOLERANCE and agrees:
        return "scaled"
    return "entry" if small else "unclear"


def renewed(src: "Bars", entry: str, own: Own, look: str, now: Optional[Own], halts: Sequence[str]) -> Own:
    """1.4.0: a source's record after today's reading. A split puts the recorded pair on the new basis; its return stays the
    first one. Only a later end takes the place of the recorded one: the same day with another price, or an earlier day (the
    source has lost its last ones), changes nothing, unless the recorded day turned out to be without trading."""
    if look in ("none", "unclear"):
        return own
    if look == "scaled":
        own = (src.raw_opens[entry], own[1], own[2], (src.raw_opens if own[2] == "o" else src.raw_closes)[own[1]], own[4])
    if now is None or now[1] is None:
        return own
    if own[1] is not None and own[1] not in halts and now[1] <= own[1]:
        return own
    return (own[0], *now[1:4], (1.0 + now[4]) * now[0] / own[0] - 1.0) if look == "entry" else now


# --------------------------------------------------------------------- bars
class Bars:
    """One source's bars of one symbol. A date has an adjusted close when its close, adjusted close and volume are
    above 0; an adjusted open (open x adj_close / close) when its open is too; a bar with no volume is a verified day
    without trading; a date without a bar is missing evidence. 1.4.0: raw_opens and raw_closes are the same prices as
    the source gives them, before that adjustment."""

    def __init__(self, rows: Sequence[Dict[str, Any]]):
        self.opens: Dict[str, float] = {}
        self.closes: Dict[str, float] = {}
        self.raw_opens: Dict[str, float] = {}
        self.raw_closes: Dict[str, float] = {}
        self.halts: set = set()
        for r in rows:
            d = _day(r.get("date"))
            if d is None:
                continue
            o, c, a, v = _num(r.get("open")), _num(r.get("close")), _num(r.get("adj_close")), _num(r.get("volume"))
            if v is not None and v == 0:
                self.halts.add(d)
                self.opens.pop(d, None)
                self.closes.pop(d, None)
                continue
            if c is None or a is None or v is None or c <= 0 or a <= 0 or v < 0:
                continue
            self.halts.discard(d)
            self.closes[d], self.raw_closes[d] = a, c
            if o is not None and o > 0:
                self.opens[d], self.raw_opens[d] = o * a / c, o
            else:
                self.opens.pop(d, None)
        self.dates = sorted(self.closes)

    def open_at(self, day: str) -> Optional[float]:
        return self.opens.get(day)

    def close_at(self, day: str) -> Optional[float]:
        return self.closes.get(day)

    def last_close(self, upto: str) -> Optional[Tuple[str, float]]:
        best = None
        for d in self.dates:
            if d > upto:
                break
            best = (d, self.closes[d])
        return best

    def status(self, day: str) -> str:
        """'price' (an adjusted open), 'halt' (a verified day without trading) or 'missing'."""
        if day in self.opens:
            return "price"
        if day in self.halts:
            return "halt"
        return "missing"

    def close_status(self, day: str) -> str:
        if day in self.closes:
            return "price"
        if day in self.halts:
            return "halt"
        return "missing"


def resolve_one(src: "Bars", entry: str, exit_day: Optional[str], last_day: str) -> Optional[Dict[str, Any]]:
    """What one source says about a recommendation: None when it has no evidence at the entry."""
    s = src.status(entry)
    if s == "missing":
        return None
    if s == "halt":
        return {"state": "unfilled"}
    e = src.open_at(entry)
    out: Dict[str, Any] = {"entry_px": src.raw_opens[entry]}
    if exit_day is not None and exit_day <= last_day:
        sx = src.status(exit_day)
        if sx == "price":
            x = src.open_at(exit_day)
            out.update(state="closed", exit_px=src.raw_opens[exit_day], marked_on=exit_day, gross=x / e - 1.0)
        else:
            out.update(state="exit_unpriced", exit_halt=(sx == "halt"))
        return out
    lc = src.last_close(last_day)
    if lc is None or lc[0] < entry:
        out.update(state="open_unpriced")
        return out
    out.update(state="open", mark_px=src.raw_closes[lc[0]], marked_on=lc[0], gross=lc[1] / e - 1.0)
    return out


def choose(sources: Sequence[Tuple[str, Optional["Bars"]]], entry: str, exit_day: Optional[str],
           last_day: str) -> Tuple[str, Optional[Dict[str, Any]], List[str]]:
    """(source, its result, flags). 1.2.1: every source's evidence at every needed date is read before any complete
    pair is chosen. A day without volume in ANY source - with or without an entry of its own - is a verified halt:
    at the entry the episode is unfilled; at a due exit it is exit_unpriced (exit_halt); a mark never falls on such a
    day (halt_conflict whenever another source prices a halted date). A due exit: the first source with both opens
    (source_conflict when another gives a different return); else the first with the entry (exit_unpriced). An open
    episode: the source with the latest usable close (not halted anywhere), ties to the first."""
    srcs = [(n, b) for n, b in sources if b is not None]
    flags: List[str] = []
    entry_st = {n: b.status(entry) for n, b in srcs}
    due = exit_day is not None and exit_day <= last_day
    exit_st = {n: b.status(exit_day) for n, b in srcs} if due else {}
    if "halt" in exit_st.values() and "price" in exit_st.values():
        flags.append("halt_conflict")
    if "halt" in entry_st.values():
        if "price" in entry_st.values() and "halt_conflict" not in flags:
            flags.append("halt_conflict")
        name = next(n for n, st in entry_st.items() if st == "halt")
        return name, {"state": "unfilled"}, flags
    filled = [(n, b) for n, b in srcs if entry_st[n] == "price"]
    if not filled:
        if "halt" in exit_st.values():                 # 1.2.2: a known exit halt is kept even without the entry
            flags.append("exit_halt")
        return "none", None, flags
    first_n, first_b = filled[0]
    e0 = first_b.raw_opens[entry]
    raw = dict(srcs)                                       # 1.4.0: a record keeps its prices as traded
    if due:
        if "halt" in exit_st.values():
            return first_n, {"state": "exit_unpriced", "exit_halt": True, "entry_px": e0}, flags
        pairs = [(n, b.open_at(entry), b.open_at(exit_day)) for n, b in filled if exit_st[n] == "price"]
        if not pairs:
            return first_n, {"state": "exit_unpriced", "exit_halt": False, "entry_px": e0}, flags
        n0, p0, p1 = pairs[0]
        g = p1 / p0 - 1.0
        if any(abs((y / x - 1.0) - g) > rounding((raw[n0], entry, exit_day), (raw[n], entry, exit_day)) for n, x, y in pairs[1:]):
            flags.append("source_conflict")
        return n0, {"state": "closed", "entry_px": raw[n0].raw_opens[entry], "exit_px": raw[n0].raw_opens[exit_day],
                    "marked_on": exit_day, "gross": g}, flags
    halted = set()
    for _n, b in srcs:
        halted |= {d for d in b.halts if entry <= d <= last_day}
    marks = []
    for n, b in filled:
        usable = [d for d in b.dates if entry <= d <= last_day and d not in halted]
        if usable:
            marks.append((n, usable[-1], b.open_at(entry), b.close_at(usable[-1])))
    priced_halts = [d for d in halted if any(b.close_at(d) is not None for _n, b in srcs)]
    if priced_halts:
        flags.append("halt_conflict")
    if not marks:
        return first_n, {"state": "open_unpriced", "entry_px": e0}, flags
    latest = max(m[1] for m in marks)
    best = [m for m in marks if m[1] == latest]
    n0, d0, p0, c0 = best[0]
    g = c0 / p0 - 1.0
    if any(abs((c / x - 1.0) - g) > rounding((raw[n0], entry, d0), (raw[n], entry, d0)) for n, _d, x, c in best[1:]):
        flags.append("source_conflict")
    return n0, {"state": "open", "entry_px": raw[n0].raw_opens[entry], "mark_px": raw[n0].raw_closes[d0], "marked_on": d0,
                "gross": g}, flags


def bench_return(sources: Sequence[Tuple[str, Optional["Bars"]]], start: str, end: str,
                 end_is_close: bool) -> Tuple[Optional[float], str, bool]:
    """(return, source, conflict) of a benchmark from the open at `start` to the open (or close) at `end`, both in
    one source. A day without volume at either end in any source is a verified halt: no return."""
    got, halted = [], False
    for n, b in sources:
        if b is None:
            continue
        s0 = b.status(start)
        s1 = b.close_status(end) if end_is_close else b.status(end)
        if "halt" in (s0, s1):
            halted = True
            continue
        if s0 == "price" and s1 == "price":
            p0 = b.open_at(start)
            p1 = b.close_at(end) if end_is_close else b.open_at(end)
            got.append((n, p1 / p0 - 1.0, b))
    if halted:
        return None, "none", bool(got)
    if not got:
        return None, "none", False
    conflict = any(abs(v - got[0][1]) > rounding((got[0][2], start, end), (b, start, end)) for _n, v, b in got[1:])
    return got[0][1], got[0][0], conflict


# --------------------------------------------------------------------- formations and membership
def label_at(captures: Sequence[_dt.datetime], close: _dt.datetime, next_open: _dt.datetime) -> Optional[_dt.datetime]:
    """The latest capture after the formation close and before the next open; None when there is none."""
    ok = [c for c in captures if close < c < next_open]
    return max(ok) if ok else None


def complete_by(counts: Dict[_dt.datetime, Optional[int]], deadline: _dt.datetime) -> List[_dt.datetime]:
    """The captures before `deadline` that hold at least COMPLETE_SHARE of the reference: the median rows of the
    page's last REFERENCE_CAPTURES captures before the deadline that report rows (a first capture is its own
    reference). A capture without a row count is kept; its evidence says unverified."""
    before = sorted(t for t in counts if t < deadline)
    known = [counts[t] for t in before if counts[t] is not None][-REFERENCE_CAPTURES:]
    ref = statistics.median(known) if known else None
    return [t for t in before if ref is None or counts[t] is None or counts[t] >= COMPLETE_SHARE * ref]


def membership_digest(formation: str, caps: Dict[str, str], names: Sequence[Sequence[str]]) -> str:
    return _sha(json.dumps({"formation": formation, "captures": caps, "names": [list(x) for x in names]},
                           sort_keys=True, separators=(",", ":")))


def _names(chosen: Dict[str, _dt.datetime], labelled: Dict[Tuple[str, _dt.datetime], List[str]]) -> List[List[str]]:
    pages_of: Dict[str, List[str]] = {}
    for pg, t in sorted(chosen.items()):
        for s in labelled.get((pg, t), []):
            pages_of.setdefault(s, [])
            if pg not in pages_of[s]:
                pages_of[s].append(pg)
    return [[s, ",".join(sorted(p))] for s, p in sorted(pages_of.items())]


Proof = Dict[str, Any]     # completed_at, day (the partition), held (still stored as it was), symbols (at the load),
#                            replaced (the captures that load replaced; None: not known)


def rewritten(t: _dt.datetime, done: Dict[_dt.datetime, Optional[_dt.datetime]], proofs: Dict[_dt.datetime, Proof],
              deadline: _dt.datetime) -> bool:
    """A capture that is not stored as it was finished, or, without a completion row, whose partition was written at or
    after the deadline."""
    if t in proofs:
        return not proofs[t]["held"]
    return done.get(t) is not None and done[t] >= deadline


def page_capture(counts: Dict[_dt.datetime, Optional[int]], done: Dict[_dt.datetime, Optional[_dt.datetime]],
                 proofs: Dict[_dt.datetime, Proof], close: _dt.datetime, deadline: _dt.datetime, forward: bool,
                 start: Optional[_dt.datetime] = None
                 ) -> Tuple[Optional[_dt.datetime], Optional[_dt.datetime], Optional[str], List[str], bool]:
    """(capture, completed_at, evidence, flags, unverified) of one page at one formation (1.3.0).

    `done`: when the archive last wrote the partition that holds the capture. `proofs`: the archive job's completion
    rows. The choice is made on what was there at the deadline: every capture finished by then, with the number of
    symbols it had when it was loaded, also one that was lost or altered since. A forward formation counts only
    captures with a completion row, and none from before `start` (FORWARD_EVIDENCE).

    What the choice rests on runs to the deadline from the oldest of the twenty reference captures or, while there are
    fewer than twenty, from the start of the evidence: only twenty later captures displace an older hole. A hole
    anywhere in that range could have moved the choice, whichever capture comes out. The page is unverified when, in that range,
    a load names a capture it replaced that has no row, in any partition; a load could not say what it replaced; a
    partition was written after the open by a load without a row; or, in a forward formation, a capture has no row;
    or a row has no size. It is unverified as well when the capture chosen has no symbol, is no longer stored as it was
    finished, or is stored with another number of symbols than its row says."""
    flags: List[str] = []

    def finished(t: _dt.datetime) -> Optional[_dt.datetime]:
        return proofs[t]["completed_at"] if t in proofs else done.get(t)

    def by_deadline(t: _dt.datetime) -> bool:
        return t < deadline and (finished(t) or close) < deadline

    def day(t: _dt.datetime) -> str:
        return t.astimezone(UTC).date().isoformat()

    if forward:
        start = start or FORWARD_EVIDENCE
        counts = {t: n for t, n in counts.items() if t >= start}
        proofs = {t: x for t, x in proofs.items() if t >= start}
    else:
        start = _dt.datetime(1970, 1, 1, tzinfo=UTC)
    everything = set(counts) | set(proofs)
    if any(close < t < deadline and not by_deadline(t) for t in everything):
        flags.append("capture_late")
    proven = {t for t, x in proofs.items() if x["symbols"] is not None}
    base = {t: (proofs[t]["symbols"] if t in proofs else counts[t]) for t in (proven if forward else everything) if by_deadline(t)}
    best = label_at(complete_by(base, deadline), close, deadline)
    bad = lambda word: (None, None, None, sorted(set(flags + [word])), True)  # noqa: E731
    reference = sorted({t for t, n in base.items() if n is not None} | (set() if forward else {
        t for t in counts if t < deadline and t not in proofs}))[-REFERENCE_CAPTURES:]
    oldest = min(close, reference[0]) if len(reference) == REFERENCE_CAPTURES else start
    if forward and any(oldest <= t < deadline and t not in proven for t in everything):
        return bad("capture_unproven")                     # an older capture with a row never takes its place
    named = {t for x in proofs.values() for t in x["replaced"] or ()}
    if any(oldest <= t < deadline and t not in proofs for t in named) or \
            any(x["replaced"] is None and (oldest <= t < deadline or day(oldest) <= x["day"] <= day(deadline))
                for t, x in proofs.items()):
        return bad("capture_unaccounted")
    if any(t not in proofs and t > close and not by_deadline(t) and day(oldest) <= day(t) <= day(deadline) for t in counts):
        return bad("capture_maybe_replaced")
    if any(t not in proofs and rewritten(t, done, proofs, deadline) for t in counts if oldest <= t < deadline):
        return bad("reference_unknown")
    if any(oldest <= t < deadline and x["symbols"] is None for t, x in proofs.items()):
        return bad("reference_unknown")
    if best is None:
        return None, None, None, flags, False
    if best in proofs and not proofs[best]["held"]:
        return bad("capture_lost")
    if base[best] is not None and base[best] <= 0:
        return bad("capture_empty")
    if best in proofs and counts.get(best) != proofs[best]["symbols"]:
        return bad("capture_mismatch")
    if best in proofs:
        return best, proofs[best]["completed_at"], "completion row", flags, False
    return best, done.get(best), "partition" if done.get(best) else None, flags, False


def memberships(forms: Sequence[Tuple[str, Optional[str]]], cal: Any,
                captures: Dict[str, Dict[_dt.datetime, Optional[int]]],
                labelled: Dict[Tuple[str, _dt.datetime], List[str]], now: _dt.datetime,
                frozen: Optional[Dict[str, Dict[str, Any]]] = None,
                done: Optional[Dict[str, Dict[_dt.datetime, Optional[_dt.datetime]]]] = None,
                proofs: Optional[Dict[str, Dict[_dt.datetime, Proof]]] = None,
                since: Optional[_dt.datetime] = None) -> List[Dict[str, Any]]:
    """One row a formation. status: final (its entry open has passed), provisional (not yet), no_capture (final, no
    complete Global_Markets capture in its window), unverified (1.3.0: the capture to use was lost or is not proven) or
    no_entry (the calendar has no next session). `frozen`: formation -> the roster the last committed run recorded; it
    is restored as it was, and any difference with what the archive says now is flagged (capture_changed,
    capture_missing, capture_rewritten, completion_changed, membership_changed). `done` and `proofs`: page -> capture -> its completion
    (page_capture). `since`: when the first run was recorded; a formation is forward only if that was before its
    close."""
    frozen, done, proofs = frozen or {}, done or {}, proofs or {}
    rows: List[Dict[str, Any]] = []
    for f, entry in forms:
        held = frozen.get(f)
        close = cal.close_at(f)
        origin, late_start = origin_of(f), []
        if held is not None:
            origin = str(held.get("origin") or "replay")
        elif origin == "forward" and not (since is not None and since < close):
            origin = "replay"
        if origin == "replay" and origin_of(f) == "forward":
            late_start = ["not_prospective"]
        row: Dict[str, Any] = {"formation": f, "entry": entry, "origin": origin, "labelled": 0, "new": 0,
                               "reselected": 0, "blocked": 0, "captures": {}, "flags": late_start, "names": []}
        rows.append(row)
        if entry is None:
            row["status"] = "no_entry"
            continue
        deadline = cal.open_at(entry)
        row["deadline"] = _iso(deadline)
        chosen: Dict[str, Dict[str, Any]] = {}
        unverified = False
        found: List[str] = []
        for pg in PAGES:
            t, finished, evidence, fl, bad = page_capture(captures.get(pg, {}), done.get(pg, {}), proofs.get(pg, {}),
                                                          close, deadline, origin == "forward")
            found += [x for x in fl if x not in found]
            unverified = unverified or bad
            if t is not None:
                chosen[pg] = {"t": t, "completed_at": _iso(finished) if finished else None, "evidence": evidence}
        if held is not None and held.get("status") in ("no_capture", "unverified"):
            # 1.2.1: an empty week is frozen too - a capture backfilled later cannot add a formation behind
            # committed episodes; it is flagged instead
            row["status"] = held["status"]
            row["flags"] += [x for x in held.get("flags") or [] if x not in row["flags"]]
            if PAGES[0] in chosen and not unverified:
                row["flags"].append("capture_changed")
            continue
        if held is not None:
            stored = {pg: _ts(v["captured_at"]) for pg, v in (held.get("captures") or {}).items()}
            count_changed = any(t in captures.get(pg, {}) and
                                captures[pg][t] != held["captures"][pg].get("rows") for pg, t in stored.items())
            if count_changed or {pg: _iso(t) for pg, t in stored.items()} != {pg: _iso(v["t"]) for pg, v in chosen.items()}:
                row["flags"].append("capture_changed")
            if any(t not in captures.get(pg, {}) for pg, t in stored.items()):
                row["flags"].append("capture_missing")
            if any(rewritten(t, done.get(pg, {}), proofs.get(pg, {}), deadline) for pg, t in stored.items()):
                row["flags"].append("capture_rewritten")
            told = {pg: proofs[pg][t]["completed_at"] if t in proofs.get(pg, {}) else done.get(pg, {}).get(t) for pg, t in stored.items()}
            if any((_iso(told[pg]) if told[pg] else None) != v.get("completed_at") for pg, v in held["captures"].items()):
                row["flags"].append("completion_changed")
            now_names = _names(stored, labelled)
            names = [list(x) for x in held.get("names") or []]
            if now_names != names:
                row["flags"].append("membership_changed")
            row["flags"] = [x for x in held.get("flags") or []] + row["flags"]
            row.update(status="final", names=[(s, p) for s, p in names],
                       captures=held.get("captures") or {}, digest=held.get("digest"))
            if _unproven(row["captures"]):
                row["flags"].append("capture_unverified")
            row["labelled"] = len(names)
            continue
        row["flags"] += found
        if now < deadline:
            row["status"] = "provisional"
        elif unverified:
            row["status"] = "unverified"
            continue
        elif PAGES[0] not in chosen:
            row["status"] = "no_capture"
            continue
        else:
            row["status"] = "final"
        row["captures"] = {pg: {"captured_at": _iso(v["t"]), "rows": captures.get(pg, {}).get(v["t"]),
                                "completed_at": v["completed_at"], "evidence": v["evidence"]}
                           for pg, v in sorted(chosen.items())}
        if _unproven(row["captures"]):
            row["flags"].append("capture_unverified")
        if PAGES[0] not in chosen:
            continue
        names = _names({pg: v["t"] for pg, v in chosen.items()}, labelled)
        row["names"] = [(s, p) for s, p in names]
        row["labelled"] = len(names)
        row["digest"] = membership_digest(f, {pg: v["captured_at"] for pg, v in row["captures"].items()}, names)
    for row in rows:                                       # one order for the same facts, frozen or fresh
        row["flags"] = sorted(set(row["flags"]))
    return rows


FOUND = ("capture_empty", "capture_late", "capture_lost", "capture_maybe_replaced", "capture_mismatch", "capture_unaccounted",
         "capture_unproven", "reference_unknown")


def _found(row: Dict[str, Any]) -> List[str]:
    """What the choice of the week's captures met; it stays with the frozen week."""
    return sorted(f for f in FOUND if f in row["flags"])


def _unproven(caps: Dict[str, Dict[str, Any]]) -> bool:
    return any((v or {}).get("rows") is None or (v or {}).get("completed_at") is None for v in caps.values())


def frozen_membership(rows: Sequence[Dict[str, Any]], pinned: Optional[Dict[str, Dict[str, Any]]] = None
                      ) -> Dict[str, Dict[str, Any]]:
    """The private roster of every final formation, as the run row keeps it (column membership)."""
    pinned = pinned or {}
    out: Dict[str, Dict[str, Any]] = {}
    for x in rows:
        if x.get("status") in ("no_capture", "unverified"):
            out[x["formation"]] = {"status": x["status"], "origin": x["origin"], "flags": _found(x)}
            continue
        if x.get("status") != "final":
            continue
        rec = {"captures": x["captures"], "names": [list(n) for n in x["names"]], "digest": x.get("digest"),
               "origin": x["origin"]}
        if _found(x):
            rec["flags"] = _found(x)
        if x["formation"] in pinned:
            rec["eligible"] = pinned[x["formation"]]
        out[x["formation"]] = rec
    return out


# --------------------------------------------------------------------- the ledger
def ledger(rows: List[Dict[str, Any]], exits: Sequence[Tuple[str, Optional[str]]],
           resolve: Callable[[Dict[str, Any]], None], decided: Sequence[str] = (), made: Sequence[str] = ()) -> List[Dict[str, Any]]:
    """The recommendations of the final formations, in order. `exits`: the calendar's formations (they reach past the
    data). `resolve(rec)` fills a recommendation's state and result as it is made. A name stays blocked until its
    episode is resolved: a verified unfilled entry releases it at once; a filled one only by an evidenced exit (closed)
    once its exit formation is reached; an unresolved entry or exit never by elapsed time. A later signal for a held
    name inside its four weeks is a re-selection; any other while it is blocked is recorded as blocked. 1.3.0: the
    replay and the forward trial each have a book of their own. 1.4.0: a filled entry found contradicted later was no
    holding; the name stays taken until its recorded exit all the same. And a week that was recorded keeps its
    decisions: decided - the formations of the last recorded run, made - the episodes it held (ids, or id -> its row).
    In such a week a name without an episode was blocked, and evidence found later never makes a buy of it. An episode
    that was recorded never leaves the ledger: when the holding before it turns out not to have been sold, it stays
    under its id as withdrawn, for good, with no figure and no place in the book."""
    recs: List[Dict[str, Any]] = []
    past, there = set(decided), dict(made) if isinstance(made, dict) else dict.fromkeys(made)
    books: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for i, row in enumerate(rows):
        if row["status"] != "final":
            continue
        active = books.setdefault(str(row.get("origin") or "replay"), {})
        for sym, r in list(active.items()):
            if r["exit_formation_index"] <= i and r["state"] in ("closed", CONTRADICTED):
                del active[sym]                       # an evidenced exit at (or before) this formation's entry open
        for sym, pages in row["names"]:
            held, eid = active.get(sym), episode_id(row["formation"], sym)
            gone = eid in there and (held is not None or (there[eid] or {}).get("state") == WITHDRAWN)
            if held is not None and not gone:
                if held["state"] in HOLDING + (CONTRADICTED,) and held["exit_formation_index"] > i:
                    held["reselected"] += 1
                    row["reselected"] += 1
                else:                                 # its outcome is not known: no second episode, and no release
                    held["blocked"] += 1
                    row["blocked"] += 1
                continue
            j = i + HOLD_FORMATIONS
            if row["formation"] in past and eid not in there:
                row["blocked"] += 1
                row["flags"] = sorted(set(row.get("flags") or []) | {"late_fill_withheld"})
                continue
            rec = {"episode_id": eid, "symbol": sym, "pages": pages,
                   "origin": row["origin"], "formation": row["formation"], "formation_index": i,
                   "entry": row["entry"], "exit_formation_index": j,
                   "exit_formation": exits[j][0] if j < len(exits) else None,
                   "exit": exits[j][1] if j < len(exits) else None, "reselected": 0, "blocked": 0, "flags": []}
            recs.append(rec)
            row["new"] += 1
            if gone:
                old = there[eid] or {}
                rec.update(state=WITHDRAWN, source=str(old.get("source") or "none"), entry_px=_num(old.get("entry_px")),
                           flags=sorted({x for x in _flags(old.get("flags")) if x != "carried"} | {"recorded_buy_withdrawn"}))
                continue
            resolve(rec)
            if rec["state"] != "unfilled":
                active[sym] = rec
    return recs


_CARRY = ("state", "source", "entry_px", "exit_px", "mark_px", "marked_on", "gross", "net", "spy", "rsp",
          "excess_spy", "excess_rsp", "spy_source", "rsp_source", "weeks_held")
_RESULT = ("entry_px", "exit_px", "mark_px", "marked_on", "gross", "net", "spy", "rsp", "excess_spy", "excess_rsp",
           "spy_source", "rsp_source", "weeks_held")


def _typed(k: str, v: Any) -> Any:
    if v is None:
        return None
    if k in ("state", "source", "spy_source", "rsp_source"):
        return str(v)
    if k == "marked_on":
        return _day(v)
    if k == "weeks_held":
        return _int(v)
    return _num(v)


def make_resolver(deep: Dict[str, Bars], research: Dict[str, Bars], last_day: str,
                  exits: Sequence[Tuple[str, Optional[str]]], stored: Optional[Dict[str, Dict[str, Any]]] = None,
                  cost: float = COST_PER_SIDE, bulk: Any = None) -> Callable[[Dict[str, Any]], None]:
    """bulk (1.4.0): (symbol, entry) -> its bars from that entry on (Daily.at), or the bars by symbol."""
    stored = stored or {}
    daily = bulk if callable(bulk) else (lambda symbol, _entry: (bulk or {}).get(symbol))
    fdates = [f for f, _e in exits]

    def resolve(r: Dict[str, Any]) -> None:
        flags: set = set(r.get("flags") or [])
        old = stored.get(r["episode_id"])
        old_flags = _flags((old or {}).get("flags"))
        own = own_of(old or {}, old_flags)

        # 1.2.2: dated halt evidence, kept in the episode's private, digested flags (halt_day_<role>_<date>). It can
        # veto an endpoint, never supply a price, and is left out of the report's flag counts.
        def sources(symbol: str, role: str) -> Tuple[list, set]:
            current = [("deep", deep.get(symbol)), ("research", research.get(symbol)), ("bulk", daily(symbol, r["entry"]))]
            prefix = "halt_day_" + role + "_"
            prior = Bars([])
            prior.halts = {x[len(prefix):] for x in old_flags if x.startswith(prefix)}
            end = min(last_day, r["exit"] or last_day)
            for _n, bars in current:
                if bars is not None:
                    prior.halts.update(d for d in bars.halts if r["entry"] <= d <= end)
            flags.update(prefix + d for d in prior.halts)
            return current + [("halt_evidence", prior)], prior.halts

        stock, stock_halts = sources(r["symbol"], "stock")
        bench_ev = {b: sources(b, b.split(".")[0].lower()) for b in BENCHMARKS}
        benchmarks = {b: ev[0] for b, ev in bench_ev.items()}
        for k in _RESULT:
            r.pop(k, None)
        recorded_before = dict(own)
        # 1.4.0: the days that showed a split stay with the record, in the order the splits were seen
        # (split_<source>_<number>_<day>_<entry before it>). When one turns out to have been without trading, that proof is
        # gone and so is all that was built on it: the entry before it is the record again, a result that was recorded on
        # another basis is none, and the source gives no other for this holding: its basis is not known (out_<source>)
        shown = {(v[1], int(v[2]), v[3], float(v[4])) for v in (x.split("_") for x in old_flags) if v[0] == "split"}
        for n in {n for n, _k, d, _px in shown if d in stock_halts}:
            first = min((k, px) for m, k, d, px in shown if m == n and d in stock_halts)
            shown = {x for x in shown if x[0] != n or x[1] < first[0]}
            own[n] = (first[1], None, "c", None, None)
            flags.update(("stored_conflict", "price_conflict", "out_" + n))
            if old and old.get("source") == n and old.get("state") in HOLDING:
                if old["state"] in ("open", "closed"):
                    flags.add("halt_contradicts")
                if old["state"] == "closed":
                    flags.add("outcome_withdrawn")
                old = {**{k: v for k, v in old.items() if k not in _RESULT}, "entry_px": first[1],
                       "state": {"open": "open_unpriced", "closed": "exit_unpriced"}.get(old["state"], old["state"])}
        # 1.4.0: every source that was recorded once is held against its own record first, whichever source is asked now and
        # after the exit too; that another source agrees proves nothing about it. The conflict stays for good. A source that
        # changed a recorded price (doubt_<source>) can show no split any more, and one that was unclear once is out: what it
        # gives later, the old prices again included, is no result
        read = [(n, b) for n, b in stock if b is not None and n in SOURCES]
        flags.update(x for x in old_flags if x.startswith(("out_", "doubt_")))
        looks = {n: reading(b, r["entry"], own[n], stock_halts) for n, b in read if n in own}
        for n, look in looks.items():
            if look == "unclear" or (look == "scaled" and "doubt_" + n in flags):
                flags.add("out_" + n)
            elif look in ("entry", "end"):
                flags.add("doubt_" + n)
        looks.update({n: "unclear" for n, _b in read if "out_" + n in flags})
        if {"entry", "end", "unclear"} & set(looks.values()):
            flags.update(("stored_conflict", "price_conflict"))
        stock = [(n, b) for n, b in stock if looks.get(n) != "unclear"]
        r["source"] = asked = "none"
        got: Optional[Dict[str, Any]] = None
        today: Optional[float] = None                  # today's own reading of the return, as the pool has it
        if r["entry"] > last_day:
            r["state"] = "pending"
        else:
            name, got, fl = choose(stock, r["entry"], r["exit"], last_day)
            flags.update(fl)
            r["source"] = asked = name
            if got is None:
                r["state"] = "no_bars"                 # missing evidence: unresolved, not unfilled
            else:
                r.update({k: v for k, v in got.items() if k != "exit_halt"})
                today = got.get("gross")
                if got.get("exit_halt"):
                    flags.add("exit_halt")
        if r.get("gross") is not None:
            r["net"] = (1.0 + r["gross"]) * (1.0 - cost) / (1.0 + cost) - 1.0
        if old is not None:
            flags.update(x for x in old_flags if x in HISTORY_FLAGS)
            fresh = {k: r.get(k) for k in _CARRY}
            old_state, recorded = old.get("state"), str(old.get("source") or "none")
            old_entry = _num(old.get("entry_px"))
            settled_halt = old_state == "exit_unpriced" and "exit_halt" in old_flags
            # an outcome that was withdrawn is never replaced, by its own source or by another one
            withdrawn = old_state == "exit_unpriced" and "outcome_withdrawn" in flags
            # 1.4.0 (ChatGPT P1 on 7cd84c60): a day found without trading later contradicts what was recorded on it. The
            # recorded run stays as it was written; from here on the outcome is in no figure. At the exit the holding was
            # never evidenced as sold: it is not released. At the entry nothing was held: the name stays taken until the
            # recorded exit, so that no later week is filled again in the past.
            filled = old_entry is not None and old_state in HOLDING + (CONTRADICTED,)
            at_entry = filled and r["entry"] in stock_halts
            at_exit = old_state == "closed" and r["exit"] in stock_halts
            if at_entry or at_exit:
                for k in _RESULT:
                    r.pop(k, None)
                r.update(state=CONTRADICTED if at_entry else "exit_unpriced", entry_px=old_entry, source=recorded)
                flags.update(("stored_conflict", "halt_contradicts", "carried"))
                if at_exit and not at_entry:
                    flags.add("exit_halt")
            elif withdrawn:
                for k in _RESULT:
                    r.pop(k, None)
                r.update(state="exit_unpriced", entry_px=old_entry, source=recorded)
                flags.add("carried")
            elif old_state in FINAL or settled_halt:
                # a final outcome - or a verified halt at the exit - stands; a recomputation that differs is flagged
                differs = False
                if old_state == "closed" and fresh["state"] == "closed":
                    differs = r["source"] != recorded and restated(dict(stock).get(r["source"]), r["entry"], own.get(recorded))
                    r["_reading"] = None if differs or "price_conflict" in flags else today   # what a rank is matched with, not stored
                if differs or (fresh["state"] in DECIDED and fresh["state"] != old_state):       # no evidence contradicts nothing
                    flags.add("stored_conflict")
                for k in _CARRY:
                    r.pop(k, None)
                    v = _typed(k, old.get(k))
                    if v is not None:
                        r[k] = v
                if settled_halt:
                    flags.add("exit_halt")
                flags.add("carried")
            elif old_state in HOLDING and old_entry is not None:
                if got is None or r["state"] not in HOLDING:
                    # a confirmed entry is immutable evidence: a rotated-out source cannot undo the fill
                    if r["state"] == "unfilled":
                        flags.add("stored_conflict")
                    for k in _RESULT:
                        r.pop(k, None)
                    r["entry_px"], r["source"] = old_entry, recorded
                    r["state"] = "exit_unpriced" if r["exit"] is not None and r["exit"] <= last_day else "open_unpriced"
                    flags.update(("entry_carried", "carried"))
                # another source than the recorded one must agree with the stored evidence where the two overlap
                elif r["source"] != recorded and restated(dict(stock).get(r["source"]), r["entry"], own.get(recorded)):
                    flags.add("stored_conflict")
        # 1.4.0: then every source that can read the entry is recorded, asked or not: a rank rests on the one that is read
        # today, whichever gave the outcome. A corrected entry keeps the first one, and the return from it
        if r["state"] in HOLDING:
            for n, b in read:
                v = own_now(b, r["entry"], r["exit"], last_day, stock_halts)
                if n not in own:
                    if v is not None:
                        own[n] = v
                    continue
                if looks[n] == "scaled":
                    shown.add((n, 1 + max((k for m, k, _d, _px in shown if m == n), default=0), own[n][1], own[n][0]))
                own[n] = renewed(b, r["entry"], own[n], looks[n], v, stock_halts)
            if r["state"] == "closed" and own.get(asked, (0, 0, "c"))[2] == "o":
                r["_rank"] = own[asked][4]             # the first return of the source that is read today, not stored
                if "carried" not in flags:
                    r.update(entry_px=own[asked][0], exit_px=own[asked][3], gross=own[asked][4])
        # 1.4.0: what an open holding shows is never today's reading but a source's record: the latest recorded mark of any
        # source, the first source at a tie, whether or not it can be read today. So a mark never goes back, and the same day
        # with another price changes nothing. A source that is out gives none. 1.2.2: nor does a day found without trading,
        # and no mark at or before such a day counts any more (mark_floor_<date>)
        if r["state"] in ("open", "open_unpriced"):
            was = {_day((old or {}).get("marked_on")), *(v[1] for v in recorded_before.values())} & stock_halts
            floor = max([*(x[len("mark_floor_"):] for x in old_flags if x.startswith("mark_floor_")), *was], default="")
            if was:
                flags.update(("stored_conflict", "halt_conflict"))
            marks = [(n, own[n]) for n in SOURCES if n in own and "out_" + n not in flags and own[n][1] is not None
                     and own[n][2] == "c" and own[n][1] not in stock_halts and own[n][1] > floor]
            if marks:
                n, (px, day, _kind, mark, gross) = max(marks, key=lambda m: m[1][1])      # the first of the latest
                if n != asked or day != r.get("marked_on"):
                    flags.add("carried")
                r.update(state="open", source=n, entry_px=px, mark_px=mark, marked_on=day, gross=gross)
            else:
                for k in _RESULT:
                    if k != "entry_px":
                        r.pop(k, None)
                r["state"] = "open_unpriced"
            if floor:
                flags.add("mark_floor_" + floor)
        if r["state"] in ("open_unpriced", "exit_unpriced") and r["source"] in own:
            r["entry_px"] = own[r["source"]][0]        # nothing but the entry is known: the one that the record has
        here = own_of(r, ())                           # what the columns hold; every other record of a source is kept apart
        flags.update("own_" + "_".join([n, repr(v[0])] + ([v[1], v[2], repr(v[3]), repr(v[4])] if v[1] else []))
                     for n, v in own.items() if here.get(n) != v)
        flags.update(f"split_{n}_{k}_{d}_{px!r}" for n, k, d, px in shown)
        if r["state"] in HOLDING:
            end = min(last_day, r["exit_formation"] or last_day)
            r["weeks_held"] = sum(1 for f in fdates if r["formation"] < f <= end)
        if r.get("gross") is not None and not (r["state"] in FINAL and "carried" in flags and r.get("net") is not None):
            r["net"] = (1.0 + r["gross"]) * (1.0 - cost) / (1.0 + cost) - 1.0
        if r.get("net") is not None and r.get("marked_on"):
            closed = r["state"] == "closed"
            if not closed and r["marked_on"] < last_day:
                flags.add("stale_mark")
            for b in BENCHMARKS:
                key = b.split(".")[0].lower()
                # 1.2.3: a frozen (carried) benchmark return whose endpoint is now a verified halt in any source is
                # contradicted evidence: flagged and withdrawn, never kept and never re-priced on that endpoint
                if r.get(key) is not None and {r["entry"], r["marked_on"]} & bench_ev[b][1]:
                    flags.update(("benchmark_conflict", "stored_conflict"))
                    for k in (key, key + "_source", "excess_" + key):
                        r.pop(k, None)
                if r.get(key) is None:                 # resolved on the episode's own dates, the stock aside
                    v, src, conflict = bench_return(benchmarks[b], r["entry"], r["marked_on"],
                                                    end_is_close=not closed)
                    if conflict:
                        flags.add("benchmark_conflict")
                    if v is not None:
                        r[key], r[key + "_source"] = v, src
                if r.get(key) is None:
                    flags.add(key + "_missing")
                    r.pop("excess_" + key, None)
                    continue
                flags.discard(key + "_missing")
                r["excess_" + key] = r["net"] - r[key]  # always the episode's own net less the benchmark
        r["flags"] = sorted(flags)

    return resolve


# --------------------------------------------------------------------- the eligible universe (with --universe)
def eligible_pin(names: Sequence[str]) -> Dict[str, Any]:
    return {"n": len(names), "sha256": _sha("\n".join(sorted(names)))}


def universe_rank(recs: Sequence[Dict[str, Any]], returns: Dict[str, Dict[str, Optional[float]]],
                  withheld: Sequence[str] = (), never: Sequence[str] = ()) -> Dict[str, Any]:
    """Each closed recommendation within its formation's eligible universe over the same two opens. A rank needs the
    name in that universe with a priced return equal to its own gross; else it is unranked with the reason.
    returns: formation -> {eligible name: gross return or None (not priced)}. withheld: formations whose eligible
    roster differs from the one pinned at their first ranking. never (1.3.0): formations recorded without their
    eligible names, which get no rank at any later time."""
    pct, exc, top = [], [], 0
    reasons: Dict[str, int] = {}
    # 1.4.0: first every pick is matched with today's pool; only then, all of one formation together, do the matched picks
    # take their places in it, each at the first return its source gave (_rank): a later dividend rounds an adjusted price
    # anew and must not carry a pick past a neighbour, another pick included. Every figure of a formation is of that one pool
    matched: List[Dict[str, Any]] = []
    settled: Dict[str, Dict[str, Optional[float]]] = {f: dict(v) for f, v in returns.items()}
    for r in recs:
        if r.get("state") != "closed" or r.get("gross") is None:
            continue
        for k in ("universe_percentile", "universe_excess", "universe_median"):
            r.pop(k, None)
        pool = returns.get(r["formation"])
        if r["formation"] in never:
            why = "not_frozen"
        elif pool is None or r["formation"] in withheld:
            why = "eligible_changed" if r["formation"] in withheld else "no_universe"
        elif r["symbol"] not in pool:
            why = "absent"
        elif pool[r["symbol"]] is None:
            why = "unpriced"
        elif "price_conflict" in _flags(r.get("flags")):
            why = "conflicting"                        # 1.4.0: a price of its days was restated once: no rank from then on
        # 1.4.0: the pool is read today, so it is matched with today's own reading of the same two days; the resolver has
        # said whether that reading still is the stored outcome (none when a price of it was restated)
        elif r.get("_reading", r["gross"]) is None or abs(pool[r["symbol"]] - r.get("_reading", r["gross"])) > CONFLICT_TOLERANCE:
            why = "conflicting"
        else:
            settled[r["formation"]][r["symbol"]] = r.get("_rank", pool[r["symbol"]])
            matched.append(r)
            continue
        r["universe_status"] = why
        reasons[why] = reasons.get(why, 0) + 1
    per_form = []
    for f in sorted(settled):
        vals = [v for v in settled[f].values() if v is not None]
        per_form.append({"formation": f, "eligible": len(settled[f]), "priced": len(vals),
                         "coverage": (len(vals) / len(settled[f])) if settled[f] else None,
                         "median": statistics.median(vals) if vals else None,
                         "withheld": f in withheld})
    for r in matched:
        g = settled[r["formation"]][r["symbol"]]                    # the pool's own value: a pick can never beat itself
        vals = [v for v in settled[r["formation"]].values() if v is not None]
        below = sum(1 for v in vals if v < g)
        same = sum(1 for v in vals if v == g)
        p = (below + 0.5 * same) / len(vals)
        med = statistics.median(vals)
        r.update(universe_status="ranked", universe_percentile=p, universe_excess=g - med, universe_median=med)
        pct.append(p)
        exc.append(g - med)
        top += p >= 0.75
    out: Dict[str, Any] = {"formations": per_form, "closed_ranked": len(pct),
                           "closed_unranked": sum(reasons.values()), "unranked_reasons": reasons,
                           "top_quartile": top}
    if pct:
        out.update(mean_percentile=sum(pct) / len(pct), median_percentile=statistics.median(pct),
                   mean_excess_vs_median=sum(exc) / len(exc), median_excess_vs_median=statistics.median(exc),
                   above_median=sum(1 for v in exc if v > 0))
    return out


def _check_spans(spans: Sequence[Tuple[str, ...]]) -> None:
    for f, pg, t, *dates in spans:
        if pg not in PAGES or not all(re.fullmatch(r"\d{4}-\d{2}-\d{2}", s or "") for s in (f, *dates)) \
                or not re.fullmatch(r"[0-9T:.\-]+Z", t):
            raise Stop("malformed universe span")


def _eligible_ctes(p: str, d: str) -> str:
    return f"""v AS (
  SELECT v.source_page, v.symbol, v.captured_at, UPPER(CAST(v.asset_class AS STRING)) AS asset_class, v.current_price,
    v.avg_volume_30d
  FROM `{p}.{d}.v_universe` v
  WHERE v.source_page IN ('Global_Markets', 'Market_Leaders') AND v.snapshot_date >= DATE '{FIRST_FORMATION}'
    AND ENDS_WITH(v.symbol, '.US')
  QUALIFY RANK() OVER (PARTITION BY v.source_page, v.symbol, v.captured_at ORDER BY v.snapshot_date DESC) = 1),
vv AS (
  SELECT source_page, symbol, captured_at,
    COUNT(DISTINCT FORMAT('%s|%t|%t', asset_class, current_price, avg_volume_30d)) > 1 AS conflict,
    LOGICAL_AND(asset_class = 'EQUITY' AND current_price > 0 AND avg_volume_30d * current_price >= {LIQUIDITY_USD:.0f}) AS ok
  FROM v GROUP BY source_page, symbol, captured_at)"""


def sql_eligible(p: str, d: str, spans: Sequence[Tuple[str, str, str]]) -> str:
    """1.3.0: the eligible names of a formation's captures, to be frozen with its roster. spans: (formation, page,
    captured_at ISO)."""
    if not spans:
        raise Stop("no formation to freeze")
    _check_spans(spans)
    structs = ",\n    ".join(f"STRUCT(DATE '{f}' AS formation, '{pg}' AS page, TIMESTAMP '{t}' AS captured_at)"
                             for f, pg, t in spans)
    return f"""WITH f AS (SELECT * FROM UNNEST([
    {structs}])),
{_eligible_ctes(p, d)}
SELECT DISTINCT CAST(f.formation AS STRING) AS formation, vv.symbol AS eligible_name
FROM f JOIN vv ON vv.source_page = f.page AND vv.captured_at = f.captured_at WHERE vv.ok AND NOT vv.conflict"""


def sql_frozen_names(p: str, d: str, table: str, run: str) -> str:
    return f"SELECT CAST(formation AS STRING) AS formation, symbol FROM `{p}.{d}.{table}` WHERE run = '{_rid(run)}'"


def sql_universe(p: str, d: str, spans: Sequence[Tuple[str, str, str, str, str]],
                 frozen: Optional[Tuple[str, Dict[str, str]]] = None) -> str:
    """spans: (formation, page, captured_at ISO, entry, exit). Every eligible name of those captures (the label's
    rules without the label) and its gross return from the entry open to the exit open, in one source: the deep set
    when it has both opens, else the research history (stock and fund bars, like the episodes); a name with a day
    without volume at either open in any source is not priced (the same veto as the episodes). frozen (1.3.0): the
    universe table and, for every formation, the run that froze its names; the names then come from there alone."""
    if not spans:
        raise Stop("no closed formation to rank")
    _check_spans(spans)
    structs = ",\n    ".join(
        f"STRUCT(DATE '{f}' AS formation, '{pg}' AS page, TIMESTAMP '{t}' AS captured_at, DATE '{e}' AS entry, "
        f"DATE '{x}' AS exit_day)" for f, pg, t, e, x in spans)
    days = ", ".join(sorted({f"DATE '{e}'" for _f, _p, _t, e, _x in spans} | {f"DATE '{x}'" for *_a, x in spans}))
    if frozen is None:
        names = _eligible_ctes(p, d) + """,
u AS (
  SELECT DISTINCT f.formation, f.entry, f.exit_day, vv.symbol FROM f JOIN vv ON vv.source_page = f.page AND vv.captured_at = f.captured_at
  WHERE vv.ok AND NOT vv.conflict)"""
    else:
        table, run_of = frozen
        pairs = ", ".join(f"STRUCT(DATE '{f}' AS formation, '{_rid(run_of[f])}' AS run)" for f in sorted({x[0] for x in spans}))
        names = f"""z AS (SELECT * FROM UNNEST([{pairs}])),
u AS (
  SELECT DISTINCT f.formation, f.entry, f.exit_day, x.symbol FROM f JOIN z USING (formation)
  JOIN `{p}.{d}.{table}` x ON x.formation = z.formation AND x.run = z.run)"""
    return f"""WITH f AS (SELECT * FROM UNNEST([
    {structs}])),
{names},
deep AS (
  SELECT symbol, date, open, close, adj_close, volume FROM `{p}.{d}.symbol_bars_daily` WHERE date IN ({days})
  QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, date ORDER BY captured_at DESC) = 1),
hist0 AS (
  SELECT symbol, fetch_id, date, open, close, adj_close, volume FROM `{p}.{d}.research_stock_bars` WHERE date IN ({days})
  UNION ALL
  SELECT symbol, fetch_id, date, open, close, adj_close, volume FROM `{p}.{d}.research_fund_bars` WHERE date IN ({days})),
ok AS (
  SELECT symbol, ARRAY_AGG(fetch_id ORDER BY fetched_at DESC, fetch_id DESC LIMIT 1)[OFFSET(0)] AS fetch_id
  FROM `{p}.{d}.research_fetches` WHERE status = 'ok' GROUP BY symbol),
hist AS (SELECT h.symbol, h.date, h.open, h.close, h.adj_close, h.volume FROM hist0 h JOIN ok USING (symbol, fetch_id)),
px AS (
  SELECT 'deep' AS src, symbol, date, volume = 0 AS halt,
    IF(open > 0 AND close > 0 AND adj_close > 0 AND volume > 0, open * adj_close / close, NULL) AS aopen FROM deep
  UNION ALL
  SELECT 'hist', symbol, date, volume = 0,
    IF(open > 0 AND close > 0 AND adj_close > 0 AND volume > 0, open * adj_close / close, NULL) FROM hist),
r AS (
  SELECT u.formation, u.symbol,
    MAX(IF(px.src = 'deep' AND px.date = u.entry, px.aopen, NULL)) AS d0,
    MAX(IF(px.src = 'deep' AND px.date = u.exit_day, px.aopen, NULL)) AS d1,
    MAX(IF(px.src = 'hist' AND px.date = u.entry, px.aopen, NULL)) AS h0,
    MAX(IF(px.src = 'hist' AND px.date = u.exit_day, px.aopen, NULL)) AS h1,
    LOGICAL_OR(IFNULL(px.halt, FALSE) AND px.date IN (u.entry, u.exit_day)) AS halted,
    LOGICAL_OR(IFNULL(px.halt, FALSE) AND px.date = u.entry) AS unfilled
  FROM u LEFT JOIN px ON px.symbol = u.symbol
  GROUP BY u.formation, u.symbol)
SELECT CAST(formation AS STRING) AS formation, symbol,
  CASE WHEN halted THEN NULL WHEN d0 IS NOT NULL AND d1 IS NOT NULL THEN d1 / d0 - 1
       WHEN h0 IS NOT NULL AND h1 IS NOT NULL THEN h1 / h0 - 1 END AS ret, IFNULL(halted, FALSE) AS halted, IFNULL(unfilled, FALSE) AS unfilled
FROM r"""


# --------------------------------------------------------------------- the report
def _mean(vals: Sequence[float]) -> Optional[float]:
    return sum(vals) / len(vals) if vals else None


def stats(group_: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    out: Dict[str, Any] = {"n": len(group_)}
    for k in ("gross", "net"):
        vals = [g[k] for g in group_ if g.get(k) is not None]
        out["priced_" + k] = len(vals)
        if vals:
            out["mean_" + k] = _mean(vals)
            out["median_" + k] = statistics.median(vals)
    for b in BENCHMARKS:
        key = b.split(".")[0].lower()
        pairs = [g for g in group_ if g.get(key) is not None and g.get("net") is not None]
        side: Dict[str, Any] = {"paired": len(pairs), "missing": len(group_) - len(pairs)}
        if pairs:
            exc = [g["net"] - g[key] for g in pairs]
            side.update(mean_net=_mean([g["net"] for g in pairs]), mean_bench=_mean([g[key] for g in pairs]),
                        mean_excess=_mean(exc), median_excess=statistics.median(exc),
                        wins=sum(1 for v in exc if v > 0))
        out[key] = side
    return out


UNRESOLVED = ("no_bars", "pending", "open_unpriced", "exit_unpriced", CONTRADICTED, WITHDRAWN)


def reconcile(row: Dict[str, Any], recs: Sequence[Dict[str, Any]],
              universe: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """One formation's counts. labelled = new + reselected + blocked; closed = ranked + unranked (with --universe)."""
    mine = [r for r in recs if r.get("formation") == row["formation"]]
    closed = [r for r in mine if r.get("state") == "closed"]
    ranked = [r for r in closed if r.get("universe_status") == "ranked"]
    out: Dict[str, Any] = {"new": len(mine), "unfilled": sum(1 for r in mine if r.get("state") == "unfilled"),
                           "unresolved": sum(1 for r in mine if r.get("state") in UNRESOLVED),
                           "open": sum(1 for r in mine if r.get("state") == "open"), "closed": len(closed),
                           "priced": sum(1 for r in closed if r.get("gross") is not None)}
    out["labelled_reconciles"] = row.get("labelled", 0) == row.get("new", 0) + row.get("reselected", 0) + row.get("blocked", 0)
    if universe is not None:
        u = next((x for x in universe.get("formations", []) if x["formation"] == row["formation"]), None)
        out.update(ranked=len(ranked), unranked=len(closed) - len(ranked),
                   universe_eligible=u["eligible"] if u else None, universe_priced=u["priced"] if u else None,
                   universe_coverage=u["coverage"] if u else None, universe_median=u["median"] if u else None)
        if ranked:
            out.update(ranked_mean_gross=_mean([r["gross"] for r in ranked]),
                       mean_percentile=_mean([r["universe_percentile"] for r in ranked]),
                       above_median=sum(1 for r in ranked if r["universe_excess"] > 0),
                       top_quartile=sum(1 for r in ranked if r["universe_percentile"] >= 0.75))
        out["closed_reconciles"] = out["closed"] == out["ranked"] + out["unranked"]
    return out


def report(rows: Sequence[Dict[str, Any]], recs: Sequence[Dict[str, Any]], last_day: str,
           universe: Optional[Dict[str, Any]] = None, forward_universe: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """1.3.0: the replay's figures, and under "forward" the forward trial's own; no figure holds both."""
    side = lambda xs, o: [x for x in xs if (x.get("origin") or "replay") == o]  # noqa: E731
    rep = {"script_version": __version__, "last_day": last_day, "origin": "replay",
           **_figures(side(rows, "replay"), side(recs, "replay"), universe),
           "rules": {"first_formation": FIRST_FORMATION, "forward_start": FORWARD_START,
                     "hold_formations": HOLD_FORMATIONS, "liquidity_usd": LIQUIDITY_USD,
                     "cost_per_side": COST_PER_SIDE, "complete_share": COMPLETE_SHARE,
                     "reference_captures": REFERENCE_CAPTURES, "pages": list(PAGES), "benchmarks": list(BENCHMARKS)}}
    if side(rows, "forward"):
        rep["forward"] = {"origin": "forward", **_figures(side(rows, "forward"), side(recs, "forward"), forward_universe)}
    return rep


def _figures(rows: Sequence[Dict[str, Any]], recs: Sequence[Dict[str, Any]],
             universe: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    by_state: Dict[str, int] = {}
    flags: Dict[str, int] = {}
    origins: Dict[str, int] = {}
    for r in recs:
        by_state[r.get("state", "?")] = by_state.get(r.get("state", "?"), 0) + 1
        origins[r.get("origin", "replay")] = origins.get(r.get("origin", "replay"), 0) + 1
        for x in r.get("flags", []):
            if x != "carried" and not x.startswith(("halt_day_", "mark_floor_", "own_", "split_", "out_", "doubt_")):   # provenance and private dated evidence
                flags[x] = flags.get(x, 0) + 1
    for x in rows:
        for fl in x.get("flags", []):
            flags[fl] = flags.get(fl, 0) + 1
    final = [x for x in rows if x.get("status") == "final"]
    prov = [x for x in rows if x.get("status") == "provisional"]
    per = []
    for x in rows:
        item = {k: x.get(k) for k in ("formation", "entry", "deadline", "status", "origin", "captures",
                                      "labelled", "new", "reselected", "blocked", "flags", "digest")}
        if x.get("status") == "final":
            item["counts"] = reconcile(x, recs, universe)
        per.append(item)
    rep = {"formations": len(final), "formations_provisional": len(prov),
           "formations_without_capture": sum(1 for x in rows if x.get("status") == "no_capture"),
           "formations_unverified": sum(1 for x in rows if x.get("status") == "unverified"),
           "labelled": sum(x.get("labelled", 0) for x in final), "recommendations": len(recs),
           "reselected": sum(x.get("reselected", 0) for x in final),
           "blocked_by_unresolved": sum(x.get("blocked", 0) for x in final),
           "provisional_candidates": sum(x.get("labelled", 0) for x in prov),
           "reconciles": all(p["counts"]["labelled_reconciles"] and p["counts"].get("closed_reconciles", True)
                             for p in per if "counts" in p),
           "by_state": by_state, "by_origin": origins, "flags": flags,
           "closed": stats([r for r in recs if r.get("state") == "closed"]),
           "open": stats([r for r in recs if r.get("state") == "open"]),
           "per_formation": per}
    if universe is not None:
        rep["universe"] = universe
    return rep


def public(rep: Dict[str, Any]) -> Dict[str, Any]:
    """The report without membership digests (a digest of a short list of names can be reversed by trial)."""
    out = copy.deepcopy(rep)
    for x in out.get("per_formation", []) + (out.get("forward") or {}).get("per_formation", []):
        x.pop("digest", None)
    return out


def summary(rep: Dict[str, Any]) -> List[str]:
    lines = _lines(rep, f"paper recommendations to {rep['last_day']}")
    if rep.get("archive_label_conflicts"):
        lines.append(f"  label conflicts in every capture read: {rep['archive_label_conflicts']} (names left out)")
    if rep.get("forward"):
        lines += _lines(rep["forward"], f"FORWARD TRIAL to {rep['last_day']}")
    return lines


def _lines(rep: Dict[str, Any], title: str) -> List[str]:
    lines = [f"{title}: {rep['formations']} final weekly formations "
             f"({rep['formations_without_capture']} without a complete capture, {rep['formations_unverified']} "
             f"unverified, {rep['formations_provisional']} "
             f"provisional with {rep['provisional_candidates']} candidates not counted), {rep['recommendations']} "
             f"recommendations, {rep['reselected']} re-selections while held, {rep['blocked_by_unresolved']} later "
             f"signals blocked behind an unknown outcome; counts reconcile: {'yes' if rep.get('reconciles') else 'NO'}",
             "  states: " + (", ".join(f"{k} {v}" for k, v in sorted(rep["by_state"].items())) or "none"),
             "  origin: " + (", ".join(f"{k} {v}" for k, v in sorted(rep["by_origin"].items())) or "none")]
    if rep.get("flags"):
        lines.append("  flags: " + ", ".join(f"{k} {v}" for k, v in sorted(rep["flags"].items())))
    for name, g in (("closed (4 weeks)", rep["closed"]), ("open (marked)", rep["open"])):
        if not g["n"] or "mean_net" not in g:
            lines.append(f"  {name}: {g['n']}")
            continue
        parts = [f"  {name}: {g['n']}, mean net {g['mean_net']:+.2%} over {g['priced_net']}"]
        for b in BENCHMARKS:
            key = b.split(".")[0].lower()
            s = g[key]
            if s["paired"]:
                parts.append(f"vs {key.upper()}: paired {s['paired']} of {g['n']} ({s['missing']} missing), "
                             f"mean excess {s['mean_excess']:+.2%}, wins {s['wins']} of {s['paired']} paired")
            else:
                parts.append(f"vs {key.upper()}: no pair ({s['missing']} missing)")
        lines.append("; ".join(parts))
    u = rep.get("universe")
    if u:
        cov = ", ".join(f"{x['formation']} {x['priced']}/{x['eligible']}" for x in u["formations"])
        if u.get("closed_ranked"):
            lines.append(f"  vs the eligible universe (same opens): {u['closed_ranked']} ranked, "
                         f"{u['closed_unranked']} not; mean percentile {u['mean_percentile']:.2f}, median "
                         f"{u['median_percentile']:.2f}; above the universe median {u['above_median']} of "
                         f"{u['closed_ranked']}; top quartile {u['top_quartile']} of {u['closed_ranked']}")
        else:
            lines.append(f"  vs the eligible universe: none ranked, {u['closed_unranked']} not")
        if u.get("unranked_reasons"):
            lines.append("  unranked: " + ", ".join(f"{k} {v}" for k, v in sorted(u["unranked_reasons"].items())))
        lines.append(f"  universe coverage (priced/eligible): {cov or 'none'}")
    return lines


# --------------------------------------------------------------------- BigQuery
def sql_captures(p: str, d: str) -> str:
    """Every capture the archive holds of the two pages, from the archive tables themselves: v_universe has no row of a
    page without a symbol, and such a capture must be seen too. With each: its distinct symbols in v_universe (0 when
    there are none), and when the archive last wrote any daily partition that holds it (null when one of them has no
    record)."""
    stamp = "'%Y-%m-%dT%H:%M:%E6SZ'"
    raw = "\n  UNION ALL\n".join(
        f"  SELECT '{pg}' AS source_page, '{pg.lower()}' AS archive_table, snapshot_date, captured_at\n"
        f"  FROM `{p}.{d}.{pg.lower()}` WHERE snapshot_date >= DATE '{FIRST_FORMATION}' GROUP BY 1, 2, 3, 4" for pg in PAGES)
    return f"""WITH raw AS (
{raw}),
t AS (
  SELECT raw.source_page, raw.captured_at,
    IF(COUNTIF(m.last_modified_time IS NULL) > 0, NULL, MAX(m.last_modified_time)) AS written
  FROM raw LEFT JOIN `{p}.{d}.INFORMATION_SCHEMA.PARTITIONS` m
    ON m.table_name = raw.archive_table AND m.partition_id = FORMAT_DATE('%Y%m%d', raw.snapshot_date)
  GROUP BY 1, 2),
u AS (
  SELECT source_page, captured_at, COUNT(DISTINCT symbol) AS n FROM `{p}.{d}.v_universe`
  WHERE source_page IN ('Global_Markets', 'Market_Leaders') AND snapshot_date >= DATE '{FIRST_FORMATION}' GROUP BY 1, 2)
SELECT DISTINCT source_page, FORMAT_TIMESTAMP({stamp}, captured_at, 'UTC') AS captured_at, IFNULL(n, 0) AS rows_n,
  FORMAT_TIMESTAMP({stamp}, written, 'UTC') AS completed_at
FROM t LEFT JOIN u USING (source_page, captured_at)"""


def sql_completions(p: str, d: str) -> str:
    """The archive job's completion rows, each with whether the stored page still has its count and digest (the same
    digest, computed here from the stored cells)."""
    import archive_to_bigquery as arc
    digest = arc.content_digest_sql()
    pages = "\n  UNION ALL\n".join(
        f"  SELECT '{pg}' AS source_page, snapshot_date, captured_at, COUNT(*) AS now_rows, {digest} AS now_sha256\n"
        f"  FROM `{p}.{d}.{arc.table_name(pg)}` WHERE snapshot_date >= DATE '{EVIDENCE_FROM}'\n"
        f"    AND captured_at IN (SELECT captured_at FROM c WHERE c.source_page = '{pg}') GROUP BY 1, 2, 3" for pg in PAGES)
    return f"""WITH c AS (SELECT * FROM `{p}.{d}.{TABLE_COMPLETIONS}` WHERE source_page IN ('Global_Markets', 'Market_Leaders')),
s AS (
{pages})
SELECT c.source_page, CAST(c.snapshot_date AS STRING) AS partition_day,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', c.captured_at, 'UTC') AS captured_at,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', c.completed_at, 'UTC') AS completed_at,
  c.symbols_n, c.replaced, IFNULL(s.now_rows = c.rows_n AND s.now_sha256 = c.content_sha256, FALSE) AS held
FROM c LEFT JOIN s USING (source_page, snapshot_date, captured_at)"""


def completions(rows: Sequence[Dict[str, Any]], broken: Optional[Dict[str, set]] = None) -> Dict[str, Dict[_dt.datetime, Proof]]:
    """page -> capture -> its one completion row. Two rows for one capture, an end before its beginning, or a row that cannot
    be read contradict the archive: stop, or, given `broken` (1.4.2), put that page's capture there, without a proof."""
    out: Dict[str, Dict[_dt.datetime, Proof]] = {}
    for x in rows:
        t, pg = _ts(x["captured_at"]), str(x["source_page"])
        page, why = out.setdefault(pg, {}), ""
        try:
            done, before = _ts(x["completed_at"]), x.get("replaced")
            others = [] if before is None else json.loads(str(before))
            if not isinstance(others, list) or not all(isinstance(c, str) for c in others):
                raise ValueError("not a list of captures")
            proof: Proof = {"completed_at": done, "day": str(x["partition_day"])[:10], "symbols": _int(x.get("symbols_n")),
                            "held": str(x["held"]).strip().lower() in ("true", "1"),
                            "replaced": None if before is None else sorted({_ts(c) for c in others} - {t})}
            why = "a capture has two completion rows" if t in page or t in (broken or {}).get(pg, ()) else \
                "a completion row ends before its capture began" if done < t else ""
        except (KeyError, TypeError, ValueError, OverflowError, RecursionError):
            why = "a completion row cannot be read"
        if why and broken is None:
            raise Stop(why + ": reconcile it; nothing is measured")
        if why:
            broken.setdefault(pg, set()).add(t)
            page.pop(t, None)
        else:
            page[t] = proof
    return out


def sql_labels(p: str, d: str) -> str:
    """The INVESTABLE names of every capture; a name whose latest snapshot rows in one capture disagree (two rows with
    the same snapshot date and different labels or values) is returned with conflict = TRUE and is not labelled."""
    return f"""WITH x AS (
  SELECT source_page, symbol, captured_at, snapshot_date, UPPER(IFNULL(CAST(investability_status AS STRING), '')) AS status,
    current_price, avg_volume_30d, UPPER(CAST(asset_class AS STRING)) AS asset_class
  FROM `{p}.{d}.v_universe`
  WHERE source_page IN ('Global_Markets', 'Market_Leaders') AND snapshot_date >= DATE '{FIRST_FORMATION}'
    AND ENDS_WITH(symbol, '.US')
  QUALIFY RANK() OVER (PARTITION BY source_page, symbol, captured_at ORDER BY snapshot_date DESC) = 1),
y AS (
  SELECT source_page, symbol, captured_at,
    COUNT(DISTINCT FORMAT('%s|%s|%t|%t', status, asset_class, current_price, avg_volume_30d)) > 1 AS conflict,
    LOGICAL_AND(status = 'INVESTABLE' AND asset_class = 'EQUITY' AND current_price > 0
                AND avg_volume_30d * current_price >= {LIQUIDITY_USD:.0f}) AS ok
  FROM x GROUP BY source_page, symbol, captured_at)
SELECT source_page, symbol, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', captured_at, 'UTC') AS captured_at, conflict
FROM y WHERE ok OR conflict"""


def _quoted(symbols: Sequence[str]) -> str:
    ok = sorted({s for s in symbols if _SYM.match(s)})
    if not ok:
        raise Stop("no symbol to price")
    return ", ".join(f"'{s}'" for s in ok)


def sql_deep_bars(p: str, d: str, symbols: Sequence[str]) -> str:
    return f"""SELECT symbol, CAST(date AS STRING) AS date, open, close, adj_close, volume
FROM `{p}.{d}.symbol_bars_daily` WHERE date >= DATE '{FIRST_FORMATION}' AND symbol IN ({_quoted(symbols)})
QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, date ORDER BY captured_at DESC) = 1"""


def sql_research_bars(p: str, d: str, symbols: Sequence[str]) -> str:
    return f"""WITH ok AS (
  SELECT symbol, ARRAY_AGG(fetch_id ORDER BY fetched_at DESC, fetch_id DESC LIMIT 1)[OFFSET(0)] AS fetch_id
  FROM `{p}.{d}.research_fetches` WHERE status = 'ok' AND symbol IN ({_quoted(symbols)}) GROUP BY symbol)
SELECT b.symbol, CAST(b.date AS STRING) AS date, b.open, b.close, b.adj_close, b.volume
FROM `{p}.{d}.research_stock_bars` b JOIN ok USING (symbol, fetch_id) WHERE b.date >= DATE '{FIRST_FORMATION}'
UNION ALL
SELECT b.symbol, CAST(b.date AS STRING) AS date, b.open, b.close, b.adj_close, b.volume
FROM `{p}.{d}.research_fund_bars` b JOIN ok USING (symbol, fetch_id) WHERE b.date >= DATE '{FIRST_FORMATION}'"""


def _rid(run: str) -> str:
    if not re.fullmatch(r"pr-[0-9TZ]+-[0-9a-f]{8}", run):
        raise Stop("malformed run identity")
    return run


def sql_runs(p: str, d: str, table: str = TABLE_RUNS) -> str:
    return f"SELECT * FROM `{p}.{d}.{table}`"


def sql_run_episodes(p: str, d: str, run: str, table: str = TABLE_EPISODES) -> str:
    return f"SELECT * FROM `{p}.{d}.{table}` WHERE run = '{_rid(run)}'"


def group(rows: Sequence[Dict[str, Any]], upto: Optional[str] = None) -> Dict[str, Bars]:
    by: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        if upto is not None and (_day(r.get("date")) or "") > upto:
            continue
        by.setdefault(str(r["symbol"]).upper(), []).append(r)
    return {s: Bars(rs) for s, rs in by.items()}


def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


_S, _F, _I = "STRING", "FLOAT", "INTEGER"
SCHEMA_RUNS = [
    _f("run", _S, "REQUIRED", "identity of the run"),
    _f("made_at", "TIMESTAMP", "REQUIRED", "when the run was made (UTC)"),
    _f("last_day", "DATE", "REQUIRED", "the last completed NYSE session"),
    _f("report", _S, "REQUIRED", "the full report (JSON; membership digests included, never a symbol)"),
    _f("report_sha256", _S, "REQUIRED", "SHA-256 of the report"),
    _f("membership", _S, "REQUIRED", "PRIVATE: every final formation's frozen roster (names, pages, captures; JSON)"),
    _f("membership_sha256", _S, "REQUIRED", "SHA-256 of the membership"),
    _f("episodes_n", _I, "REQUIRED", "episode rows of this run, read back before this row was written"),
    _f("episodes_digest", _S, "REQUIRED", "digest of every field of those rows (episodes_digest())"),
    _f("content_sha256", _S, "REQUIRED", "the run's content key: report and episodes without run ids or carried marks"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SCHEMA_EPISODES = [
    _f("run", _S, "REQUIRED", "the run (paper_rec_runs)"),
    _f("episode_id", _S, "REQUIRED", "stable identity of the recommendation (formation and name)"),
    _f("symbol", _S, "REQUIRED", "the name"),
    _f("pages", _S, "REQUIRED", "the pages that labelled it at the formation"),
    _f("origin", _S, "REQUIRED", "replay (reconstructed from the archive) or forward"),
    _f("formation", "DATE", "REQUIRED", "the formation session"),
    _f("entry", "DATE", "NULLABLE", "the entry session (its open)"),
    _f("exit", "DATE", "NULLABLE", "the exit session (its open); null beyond the calendar"),
    _f("state", _S, "REQUIRED", "pending, no_bars, unfilled, open, open_unpriced, exit_unpriced, contradicted, withdrawn or closed"),
    _f("source", _S, "REQUIRED", "deep, research, bulk or none"),
    _f("weeks_held", _I, "NULLABLE", "formations passed since the formation, to the exit at most"),
    _f("reselected", _I, "REQUIRED", "times labelled again while held"),
    _f("blocked", _I, "REQUIRED", "times labelled again while its outcome was unknown"),
    _f("entry_px", _F, "NULLABLE", "the open at entry, as the source gives it (before dividends)"),
    _f("exit_px", _F, "NULLABLE", "the open at exit, as the source gives it"),
    _f("mark_px", _F, "NULLABLE", "the last usable close of an open recommendation, as the source gives it"),
    _f("marked_on", "DATE", "NULLABLE", "the day of the exit or of the mark"),
    _f("gross", _F, "NULLABLE", "total return, gross (both prices adjusted on one basis)"),
    _f("net", _F, "NULLABLE", "return, net of 0.30% a side"),
    _f("spy", _F, "NULLABLE", "SPY over the same opens (or to the mark's close)"),
    _f("rsp", _F, "NULLABLE", "RSP over the same opens (or to the mark's close)"),
    _f("excess_spy", _F, "NULLABLE", "net less SPY"),
    _f("excess_rsp", _F, "NULLABLE", "net less RSP"),
    _f("spy_source", _S, "NULLABLE", "the source of SPY's two prices"),
    _f("rsp_source", _S, "NULLABLE", "the source of RSP's two prices"),
    _f("universe_status", _S, "NULLABLE", "ranked, or why not: absent, unpriced, conflicting, eligible_changed, no_universe, not_frozen"),
    _f("universe_percentile", _F, "NULLABLE", "share of the formation's eligible universe below it (same opens)"),
    _f("universe_excess", _F, "NULLABLE", "gross less the eligible universe's median (same opens)"),
    _f("universe_median", _F, "NULLABLE", "the eligible universe's median gross (same opens)"),
    _f("flags", _S, "NULLABLE", "comma-separated: carried, stored_conflict, source_conflict, halt_conflict, stale_mark, ..."),
]
SCHEMA_UNIVERSE = [
    _f("run", _S, "REQUIRED", "the run that froze the formation's roster (paper_rec_runs)"),
    _f("formation", "DATE", "REQUIRED", "the formation session"),
    _f("symbol", _S, "REQUIRED", "a name eligible at that formation (the label's rules without the label)"),
]
SCHEMA_COMMITS = [
    _f("run", _S, "REQUIRED", "the run (paper_rec_runs)"),
    _f("committed_at", "TIMESTAMP", "REQUIRED", "the clock after that run had been read back whole (UTC)"),
    _f("content_sha256", _S, "REQUIRED", "the run's content key"),
    _f("run_id", _S, "NULLABLE", "the workflow run that wrote this row"),
]
SPEC_COMMITS = (SCHEMA_COMMITS, None, ["run"], "Paper recommendations: when each run was seen recorded, written after its "
                "read-back (paper_recommendations.py); append-only")
SPEC_UNIVERSE = (SCHEMA_UNIVERSE, None, ["run", "formation"], "Paper recommendations: the eligible names of a formation, "
                 "written once by the run that froze its roster (paper_recommendations.py); append-only")
SPEC_RUNS = (SCHEMA_RUNS, None, ["run"], "Paper recommendations: one row a run, written after its episodes are read back; "
             "the membership column is private (paper_recommendations.py); append-only")
SPEC_EPISODES = (SCHEMA_EPISODES, None, ["run", "state"],
                 "Paper recommendations: every buy of the page held four weeks, as it stood at each run (paper_recommendations.py); append-only")
EPISODE_FIELDS = [f["name"] for f in SCHEMA_EPISODES if f["name"] != "run"]
_DATES = ("formation", "entry", "exit", "marked_on")
_INTS = ("weeks_held", "reselected", "blocked")
_FLOATS = tuple(f["name"] for f in SCHEMA_EPISODES if f["type"] == _F)


def _canon_value(k: str, v: Any) -> str:
    if v is None or v == "":
        return ""
    if k in _DATES:
        return _day(v) or ""
    if k in _INTS:
        i = _int(v)
        return "" if i is None else str(i)
    if k in _FLOATS:
        f = _num(v)
        return "" if f is None else format(f, ".9e")
    return str(v)


def _canon_episode(r: Dict[str, Any], content: bool = False) -> str:
    vals = []
    for k in EPISODE_FIELDS:
        v = r.get(k)
        if content and k == "flags":
            v = ",".join(x for x in _flags(v) if x != "carried")
        vals.append(k + "=" + _canon_value(k, v))
    return "|".join(vals)


def episodes_digest(rows: Sequence[Dict[str, Any]]) -> str:
    """Every field of every row but the run, in a canonical form."""
    return _sha("\n".join(sorted(_canon_episode(r) for r in rows)))


def content_key(report_text: str, rows: Sequence[Dict[str, Any]], membership: str) -> str:
    """The run's content: the private roster, the report and the episodes, without run ids or the carried mark."""
    return _sha(_sha(report_text) + "\n" + _sha(membership) + "\n" +
                "\n".join(sorted(_canon_episode(r, content=True) for r in rows)))


def episode_rows(recs: Sequence[Dict[str, Any]], run: str) -> List[Dict[str, Any]]:
    keys = [f["name"] for f in SCHEMA_EPISODES]
    out = []
    for r in recs:
        row = {k: r.get(k) for k in keys}
        row.update(run=run, state=r.get("state", "pending"), source=r.get("source", "none"),
                   reselected=int(r.get("reselected", 0)), blocked=int(r.get("blocked", 0)),
                   flags=",".join(_flags(r.get("flags"))) or None)
        out.append(row)
    return out


def verify_run(run: Dict[str, Any], eps: Sequence[Dict[str, Any]]) -> Optional[str]:
    """None when a committed run reads back whole, else what does not."""
    ids = [str(e.get("episode_id")) for e in eps]
    if len(ids) != len(set(ids)):
        return "duplicate episode ids"
    if len(eps) != _int(run.get("episodes_n")):
        return f"{len(eps)} episode rows, {run.get('episodes_n')} recorded"
    if episodes_digest(eps) != run.get("episodes_digest"):
        return "the episodes do not match their digest"
    report = str(run.get("report") or "")
    if _sha(report) != run.get("report_sha256"):
        return "the report does not match its SHA-256"
    if _sha(str(run.get("membership") or "")) != run.get("membership_sha256"):
        return "the membership does not match its SHA-256"
    if content_key(report, eps, str(run.get("membership"))) != run.get("content_sha256"):
        return "the content key does not match"
    try:
        json.loads(report)
        json.loads(str(run.get("membership")))
    except ValueError:
        return "the report or the membership is not JSON"
    return None


def last_complete(query: Callable[[str], List[Dict[str, Any]]], p: str, d: str
                  ) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
    return restore(query, p, d, LIVE)[:2]


def restore(query: Callable[[str], List[Dict[str, Any]]], p: str, d: str, tables: Sequence[str]
            ) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]]]:
    """(the latest committed run, its episodes, every run row). A run row is a commit: if the latest one no longer verifies - the
    report, the membership, the episodes, their ids or the content key - every later run stops for reconciliation
    rather than silently fall back. An episode row without a run row (a write that did not finish) is ignored."""
    runs = list(query(sql_runs(p, d, tables[0])))
    for marker in runs:
        stamp = _ts(marker["made_at"])
        if stamp.microsecond or not str(marker["run"]).startswith(stamp.strftime("pr-%Y%m%dT%H%M%SZ-")):
            raise Stop("run id and publication time disagree: reconcile before selecting a run")
    runs.sort(key=lambda r: (_ts(r["made_at"]), str(r["run"])), reverse=True)
    if not runs:
        return None, [], []
    run = runs[0]
    if sum(1 for r in runs if str(r.get("run")) == str(run["run"])) != 1:
        raise Stop("the last recorded run has more than one run row: reconcile it; nothing is measured on top of it")
    eps = [e for e in query(sql_run_episodes(p, d, str(run["run"]), tables[1])) if str(e.get("run")) == str(run["run"])]
    why = verify_run(run, eps)
    if why is not None:
        raise Stop(f"the last recorded run does not verify ({why}): reconcile it; nothing is measured on top of it")
    return run, eps, runs


def commit_times(rows: Sequence[Dict[str, Any]], runs: Sequence[Dict[str, Any]]) -> Dict[str, _dt.datetime]:
    """run -> when it was first seen recorded. A run's own time is the start of the run, not a proof that it was
    recorded; only its commit row is. A commit row that names no run, another content or a time before the run began
    stops."""
    made = {str(r["run"]): r for r in runs}
    out: Dict[str, _dt.datetime] = {}
    for x in rows:
        run, t = str(x["run"]), _ts(x["committed_at"])
        if run not in made or str(x["content_sha256"]) != str(made[run].get("content_sha256")) or t < _ts(made[run]["made_at"]):
            raise Contradiction("a commit row does not match its run: reconcile it; nothing is measured")
        out[run] = min(t, out.get(run, t))
    return out


class Tables:
    """The three paper tables of a run, and the only way it reads and writes BigQuery."""

    def __init__(self, session: Any, project: str, dataset: str, location: str) -> None:
        self.session, self.project, self.dataset, self.location = session, project, dataset, location
        self.names = LIVE
        self.loads: List[Tuple[str, int]] = []
        self.fresh = False                                         # start from nothing (a rehearsal's first pass)

    def again(self, sql: str) -> List[Dict[str, Any]]:
        """The same question asked anew (never from a kept answer)."""
        return self.query(sql)

    def query(self, sql: str) -> List[Dict[str, Any]]:
        import capture_safety as cs
        return cs.query_all(self.session, self.project, self.location, sql, label=QUERY_LABEL)

    def present(self, table: str) -> bool:
        import capture_safety as cs
        return cs.table_present(self.session, self.project, self.dataset, table)

    def ensure(self) -> None:
        import archive_symbol_deep as asd
        for table, spec in zip(self.names, (SPEC_RUNS, SPEC_EPISODES, SPEC_UNIVERSE, SPEC_COMMITS)):
            asd.ensure_table(self.session, self.project, self.dataset, table, spec=spec)

    def load(self, table: str, rows: List[Dict[str, Any]], schema: List[Dict[str, str]], run_id: Optional[str]) -> int:
        import archive_symbol_deep as asd
        self.loads.append((table, len(rows)))
        return asd.load(self.session, self.project, self.dataset, self.location, table, None, rows, run_id,
                        schema=schema, disposition="WRITE_APPEND")


class Rehearsal(Tables):
    """The same path on the rehearsal tables. A query or a load that names a real paper table stops. Every answer that
    draws on the archive, prices joined to the frozen names included, is kept from the first pass and given again to
    the second; a question the first pass did not ask stops it. A question about the rehearsal's own tables alone is
    always asked live. The second pass may not load at all: it is stopped before anything is sent."""

    def __init__(self, *a: Any) -> None:
        super().__init__(*a)
        self.names = REHEARSAL
        self.answers: Dict[str, List[Dict[str, Any]]] = {}
        self.there: Dict[str, bool] = {}
        self.second = False

    @staticmethod
    def _guard(text: str) -> None:
        if any(re.search(r"(?<![A-Za-z0-9_])" + t + r"(?![A-Za-z0-9_])", text) for t in LIVE):
            raise Stop("the rehearsal reached a real paper table")

    def query(self, sql: str) -> List[Dict[str, Any]]:
        self._guard(sql)
        named = {t.rsplit(".", 1)[-1] for t in re.findall(r"`([^`]+)`", sql)}
        if named and named <= set(REHEARSAL):                      # a question that names no table (the clock) is kept too
            return super().query(sql)
        if sql not in self.answers:
            if self.second:
                raise Stop("the second pass asked the archive something the first did not")
            self.answers[sql] = copy.deepcopy(list(super().query(sql)))
        return copy.deepcopy(self.answers[sql])

    def again(self, sql: str) -> List[Dict[str, Any]]:
        self._guard(sql)
        if self.second:
            raise Stop("the second pass asked the archive anew")
        return super().query(sql)

    def present(self, table: str) -> bool:
        self._guard(table)
        if table in REHEARSAL:
            return super().present(table)
        if table not in self.there:
            self.there[table] = super().present(table)
        return self.there[table]

    def load(self, table: str, rows: List[Dict[str, Any]], schema: List[Dict[str, str]], run_id: Optional[str]) -> int:
        self._guard(table)
        if self.second:
            raise Stop("the second pass found something to write on the same answers")
        return super().load(table, rows, schema, run_id)


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="Every buy the page gives, held as a paper recommendation for four weeks.")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="record the run")
    mode.add_argument("--rehearse", action="store_true",
                      help="the write path twice on the rehearsal tables; the real tables are neither read nor written")
    ap.add_argument("--universe", action="store_true", help="rank each closed recommendation in its eligible universe")
    ap.add_argument("--out", default="paper_recommendations.json")
    args = ap.parse_args(argv)
    if os.environ.get("TFB_PAPER_RECS", "on").strip().lower() in ("off", "0", "false", "no"):
        _out("TFB_PAPER_RECS is off: nothing was read")
        return 0
    where = (os.environ.get("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36"),
             os.environ.get("TFB_BQ_DATASET", "tfb_archive"), os.environ.get("TFB_BQ_LOCATION", "US"))
    try:
        import archive_market_series as ams
        session = session if session is not None else ams.make_session()
        if args.rehearse:
            return rehearse(Rehearsal(session, *where), args.universe, args.out, now_fn)
        one_run(Tables(session, *where), args.write, args.universe, args.out, now_fn(), now_fn)
        return 0
    except Exception as exc:  # noqa: BLE001 - the public log never carries a symbol
        _out("stopped: " + re.sub(r"[A-Z0-9][A-Z0-9.\-]*\.US\b", "<symbol>", f"{type(exc).__name__}: {exc}")[:300])
        return 1


def rehearse(io: Rehearsal, universe: bool, out: str, clock: Callable[[], _dt.datetime]) -> int:
    """1.3.0: passed only when pass 1 recorded a new run with at least one episode, and pass 2, on top of that very run
    read back from the tables, gave the same digests and wrote nothing. An earlier rehearsal never counts."""
    _out("rehearsal on " + ", ".join(REHEARSAL) + "; the real paper tables are neither read nor written")
    now = clock()                                                  # both passes stand at the same moment
    try:
        io.fresh = True
        first = one_run(io, True, universe, out, now, clock)
        written = dict(io.loads)
        if first["word"] != "recorded" or not written.get(REHEARSAL[1]) or written.get(REHEARSAL[0]) != 1:
            raise Stop("pass 1 did not record a new run with at least one episode")
        io.fresh, io.second, io.loads = False, True, []
        second = one_run(io, True, universe, out, now, clock)
        if second["prior"] != first["run"]:
            raise Stop("pass 2 did not restore pass 1's run")
        if io.loads or second["word"] != "unchanged":
            raise Stop("pass 2 found something new on the same answers")
        if second["digests"] != first["digests"]:
            raise Stop("pass 2 gave other digests")
    except Exception:
        _out("REHEARSAL FAILED")
        raise
    _out(f"REHEARSAL PASSED: pass 1 recorded {written[REHEARSAL[1]]} episodes and "
         f"{written.get(REHEARSAL[2], 0)} universe names, read back; pass 2 restored that run, gave the same digests and "
         f"wrote nothing")
    return 0


def _in_force(now: _dt.datetime) -> bool:
    return now.astimezone(UTC).date().isoformat() >= EVIDENCE_FROM


def _evidence(ask: Callable[[str], List[Dict[str, Any]]], io: Tables, now: _dt.datetime, broken: Optional[Dict[str, set]] = None
              ) -> Tuple[Dict[str, Any], Dict[str, Any], Dict[str, Any]]:
    """(captures, done, proofs): page -> capture -> its rows, its partition's last write, its completion row."""
    captures: Dict[str, Dict[_dt.datetime, Optional[int]]] = {}
    done: Dict[str, Dict[_dt.datetime, Optional[_dt.datetime]]] = {}
    for r in ask(sql_captures(io.project, io.dataset)):
        pg, t = str(r["source_page"]), _ts(r["captured_at"])
        captures.setdefault(pg, {})[t] = _int(r.get("rows_n"))
        done.setdefault(pg, {})[t] = _ts(r["completed_at"]) if r.get("completed_at") else None
    proofs = completions(ask(sql_completions(io.project, io.dataset)), broken) \
        if _in_force(now) and io.present(TABLE_COMPLETIONS) else {}
    return captures, done, proofs


def awaiting(now: _dt.datetime, done: Dict[str, Dict[_dt.datetime, Optional[_dt.datetime]]], proofs: Dict[str, Dict[_dt.datetime, Proof]],
             broken: Optional[Dict[str, set]] = None) -> set:
    """1.4.2: the captures, each with its page, whose completion row may still come. The archive loads a page and then writes that row: between the
    two, or when the page was loaded after `now`, no row is not yet a missing proof. The partition's last write decides; when it
    is not known, the capture's own stamp, with the time that a run of the archive may take. A row that contradicts itself is
    there, and nothing waits for it."""
    if not _in_force(now):
        return set()
    late = lambda t, wrote: wrote > now - COMPLETION_GRACE if wrote is not None else t > now - COMPLETION_GRACE - ARCHIVE_LIMIT  # noqa: E731
    return {(pg, t) for pg, byt in done.items() for t, wrote in byt.items() if t >= FORWARD_EVIDENCE and late(t, wrote)
            and t not in proofs.get(pg, {}) and t not in (broken or {}).get(pg, ())}


def _settled(now: _dt.datetime, done: Dict[str, Any], proofs: Dict[str, Any]) -> None:
    if awaiting(now, done, proofs):
        raise Pending("a page was loaded minutes ago and its completion row is not there yet: nothing is recorded; the next run reads it again")


def _eligible(io: Tables, rows: Sequence[Dict[str, Any]], frozen: Dict[str, Dict[str, Any]]) -> Dict[str, set]:
    """formation -> the eligible names of every formation this run makes final."""
    spans = sorted((x["formation"], pg, v["captured_at"]) for x in rows
                   if x["status"] == "final" and x["formation"] not in frozen for pg, v in x["captures"].items())
    names: Dict[str, set] = {f: set() for f, _pg, _t in spans}
    if spans:
        for r in io.query(sql_eligible(io.project, io.dataset, spans)):
            names[str(r["formation"])[:10]].add(str(r["eligible_name"]).upper())
    empty = [f for f, v in names.items() if not v]
    if empty:
        raise Stop(f"{len(empty)} formation(s) without an eligible name: nothing is recorded")
    return names


def _frozen_pins(io: Tables, run: str) -> Dict[str, Dict[str, Any]]:
    back: Dict[str, List[str]] = {}
    for r in io.query(sql_frozen_names(io.project, io.dataset, io.names[2], run)):
        back.setdefault(str(r["formation"])[:10], []).append(str(r["symbol"]))
    return {f: eligible_pin(v) for f, v in back.items()}


def _freeze(io: Tables, names: Dict[str, set], run: str, run_id: Optional[str]) -> Dict[str, Dict[str, Any]]:
    """1.3.0: those names written once and read back. formation -> {n, sha256, run}, for the membership. A row whose
    run is never committed is ignored by every reader."""
    if not names:
        return {}
    todo = [{"run": run, "formation": f, "symbol": s} for f in sorted(names) for s in sorted(names[f])]
    if io.load(io.names[2], todo, SCHEMA_UNIVERSE, run_id) != len(todo):
        raise Stop("universe: not loaded whole; the run is not recorded")
    pins = {f: eligible_pin(list(v)) for f, v in names.items()}
    if _frozen_pins(io, run) != pins:
        raise Stop("universe: read back different names; the run is not recorded")
    return {f: {**pin, "run": run} for f, pin in pins.items()}


def _returns(io: Tables, rows: Sequence[Dict[str, Any]], exits: Sequence[Tuple[str, Optional[str]]], last_day: str,
             pinned: Dict[str, Dict[str, Any]], frozen: Dict[str, Dict[str, Any]], daily: "Daily"
             ) -> Tuple[Dict[str, Dict[str, Optional[float]]], List[str], Dict[str, List[str]]]:
    """(formation -> its eligible names' returns, the formations without a usable list, 1.4.1: formation -> its names with
    a verified day without trading at the entry). A formation with frozen names
    is read from them alone, and they must still be all there. One that was recorded without its names never gets a
    list later. One that was never recorded (a dry run) is read from the archive as it is now."""
    spans = sorted({(x["formation"], pg, v["captured_at"], x["entry"], exits[i + HOLD_FORMATIONS][1])
                    for i, x in enumerate(rows) if x["status"] == "final" and i + HOLD_FORMATIONS < len(exits)
                    and exits[i + HOLD_FORMATIONS][1] is not None and exits[i + HOLD_FORMATIONS][1] <= last_day
                    for pg, v in x["captures"].items()})
    run_of = {f: str(v["run"]) for f, v in pinned.items() if v.get("run")}
    now_there = {run: _frozen_pins(io, run) for run in sorted(set(run_of.values()))}
    if any(now_there[run].get(f) != {k: v for k, v in pinned[f].items() if k != "run"} for f, run in run_of.items()):
        raise Stop("a frozen universe does not read back as it was recorded: reconcile it")
    fixed = [x for x in spans if x[0] in run_of]
    never = sorted({x[0] for x in spans if x[0] in frozen and x[0] not in run_of})
    loose = [x for x in spans if x[0] not in run_of and x[0] not in frozen]
    returns: Dict[str, Dict[str, Optional[float]]] = {}
    halted: set = set()
    unfilled: Dict[str, set] = {}
    for part, source in ((fixed, (io.names[2], run_of)), (loose, None)):
        if part:
            for r in io.query(sql_universe(io.project, io.dataset, part, source)):
                returns.setdefault(str(r["formation"])[:10], {})[str(r["symbol"])] = _num(r.get("ret"))
                if str(r.get("halted")).strip().lower() in ("true", "1"):
                    halted.add((str(r["formation"])[:10], str(r["symbol"])))
                if str(r.get("unfilled")).strip().lower() in ("true", "1"):
                    unfilled.setdefault(str(r["formation"])[:10], set()).add(str(r["symbol"]))
    # 1.4.0: the daily tables price what the two others do not, over the same two opens and for the same names, frozen
    # or not; a day without trading in them vetoes on its own, even where the days between the two are not whole
    windows = sorted({(f, e, x) for f, _pg, _t, e, x in fixed + loose if f in returns and (e in daily.done or x in daily.done)})
    names = sorted({s for f, _e, _x in windows for s in returns[f] if _SYM.match(s)})
    if names:
        for r in daily.ask(bulk_bars.sql_pool(io.project, io.dataset, names, windows)):
            f, sym = str(r["formation"])[:10], str(r["symbol"])
            if sym not in returns[f]:
                continue                                            # another week's name
            ret, stopped = bulk_bars.pool_return(r, daily.done, daily.calendar)
            if stopped:
                returns[f][sym] = None
                if _num(r.get("volume0")) == 0 and str(r["entry"])[:10] in daily.done:
                    unfilled.setdefault(f, set()).add(sym)
            elif returns[f][sym] is None and (f, sym) not in halted:
                returns[f][sym] = ret
    if any(eligible_pin(list(returns.get(f, {}))) != {k: v for k, v in pinned[f].items() if k != "run"}
           for f in {x[0] for x in fixed}):
        raise Stop("a frozen universe was not answered whole: reconcile it")
    return returns, never, {f: sorted(v) for f, v in unfilled.items()}


def _commit(io: Tables, run: Dict[str, Any], clock: Callable[[], _dt.datetime], run_id: Optional[str]) -> None:
    """The row that says when a recorded run had been read back: never earlier than that."""
    row = {"run": run["run"], "committed_at": clock().astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
           "content_sha256": run["content_sha256"], "run_id": run_id}
    if io.load(io.names[3], [row], SCHEMA_COMMITS, run_id) != 1:
        raise Stop("commit row: not loaded; the next run writes it")


class Daily:
    """The daily bulk tables as one run sees them: the NYSE calendar to its last session, the committed sessions, and
    the named shares' rows. at(symbol, entry): that share's prices from the entry on, and all its days without trading."""

    def __init__(self, io: Tables, calendar: Sequence[str], symbols: Sequence[str], now: _dt.datetime) -> None:
        self.calendar = list(calendar)
        self.done: set = set()
        self._bars: Dict[str, List[Dict[str, Any]]] = {}
        self._events: Dict[str, List[Dict[str, Any]]] = {}
        self._seen: Dict[Tuple[str, str], Bars] = {}
        if not (_in_force(now) and io.present(bulk_bars.TABLES[3])):
            return
        p, d = io.project, io.dataset
        read_at = str(io.query(bulk_bars.SQL_NOW)[0]["read_at"])   # every question below is about this one moment
        self.ask = ask = lambda sql: io.query(bulk_bars.bound(sql, read_at))
        known = bulk_bars.committed(ask(bulk_bars.sql_manifests(p, d)), ask(bulk_bars.sql_commits(p, d)),
                                    ask(bulk_bars.sql_stored(p, d)), now,
                                    lambda table, day, ids: ask(bulk_bars.sql_rows(p, d, table, day, ids)))
        self.done = known & set(self.calendar)
        names = sorted({s for s in symbols if _SYM.match(s)})
        if not self.done or not names:
            return
        days = sorted(self.done)
        for x in ask(bulk_bars.sql_bars(p, d, names, days)):
            self._bars.setdefault(str(x["symbol"]), []).append(x)
        for x in ask(bulk_bars.sql_events(p, d, names, days)):
            self._events.setdefault(str(x["symbol"]), []).append(x)

    def halts(self) -> Dict[str, List[str]]:
        """Every committed day without trading of each named share, before its entry too."""
        return {s: sorted(v) for s, rows in self._bars.items() for v in [bulk_bars.halts(rows, self.done)] if v}

    def at(self, symbol: str, entry: str) -> Optional[Bars]:
        rows = self._bars.get(symbol)
        if not rows:
            return None
        if (symbol, entry) not in self._seen:
            b = Bars(bulk_bars.from_entry(rows, self._events.get(symbol, []), self.done, self.calendar, entry))
            b.halts |= bulk_bars.halts(rows, self.done)
            self._seen[(symbol, entry)] = b
        return self._seen[(symbol, entry)]


def _calendar(now: _dt.datetime) -> Tuple[Any, str, List[str], List[Tuple[str, Optional[str]]]]:
    """(the NYSE calendar, the last session that is over, the sessions, every formation with its entry). Exits look ahead
    on the calendar, never on data."""
    import capture_safety as cs
    import portfolio_evidence as pe
    cal = pe.Calendar.from_config(pe.load_config()[0])
    last_day = cs.last_completed_session(now)
    sessions = cal.sessions(FIRST_FORMATION, (_dt.date.fromisoformat(last_day) + _dt.timedelta(days=60)).isoformat())
    return cal, last_day, sessions, pe.formations(sessions, FIRST_FORMATION)


def _labels(query: Callable[[str], List[Dict[str, Any]]], project: str, dataset: str
            ) -> Tuple[Dict[Tuple[str, _dt.datetime], List[str]], int]:
    """(page and capture -> the names that carry the buy label there, how many rows say two things: not labelled)."""
    labelled: Dict[Tuple[str, _dt.datetime], List[str]] = {}
    conflicts = 0
    for r in query(sql_labels(project, dataset)):
        if str(r.get("conflict")).strip().lower() in ("true", "1"):
            conflicts += 1                                     # ambiguous rows: not labelled, counted
            continue
        labelled.setdefault((str(r["source_page"]), _ts(r["captured_at"])), []).append(str(r["symbol"]).upper())
    return labelled, conflicts


def _recorded_weeks(io: Tables, now: _dt.datetime) -> Tuple[Dict[str, Dict[str, Any]], Optional[_dt.datetime]]:
    """(the weeks as the last recorded run fixed them, when the first run was seen recorded), from the runs' names, digests
    and that one membership alone: no report, no episode, no figure."""
    p, d, query = io.project, io.dataset, io.query
    if not io.present(io.names[0]):
        return {}, None
    # the commit rows first: a run is loaded before its commit row, so a run published between the two questions is at most
    # a run whose commit is not seen yet, never a commit row without its run
    commits = query(sql_runs(p, d, io.names[3])) if _in_force(now) and io.present(io.names[3]) else []
    runs = list(query(f"SELECT run, made_at, content_sha256, membership_sha256 FROM `{p}.{d}.{io.names[0]}`"))
    if not runs:
        return {}, None
    since = min(commit_times(commits, runs).values(), default=None)
    last = max(runs, key=lambda r: (_ts(r["made_at"]), str(r["run"])))
    mine = list(query(f"SELECT membership FROM `{p}.{d}.{io.names[0]}` WHERE run = '{_rid(str(last['run']))}'"))
    if len(mine) != 1 or _sha(str(mine[0]["membership"])) != last["membership_sha256"]:
        raise Contradiction("the last recorded run's weeks do not carry their own digest: reconcile it; nothing is measured on top of it")
    return json.loads(mine[0]["membership"]), since


def read_weeks(io: Tables, now: _dt.datetime, first: str, last: str, with_returns: bool) -> Dict[str, Any]:
    """1.4.1: the scheduled weeks from `first` to `last`, each with its exit, as one_run() fixes them; a recorded week as it
    was recorded (`recorded`, with the pin of its frozen names in `eligible`), with the flags of whatever the archive says
    otherwise now. since: when the first run was seen recorded, by its commit row as it is now. Nothing is written. Only
    with_returns asks for
    a price: returns (formation -> eligible name -> its return over the two opens), unfilled (formation -> names with a
    verified day without trading at the entry) and benchmark (SPY between two opens)."""
    project, dataset, query = io.project, io.dataset, io.query
    cal, last_day, sessions, exits = _calendar(now)
    frozen, since = _recorded_weeks(io, now)
    broken: Dict[str, set] = {}
    captures, done, proofs = _evidence(query, io, now, broken)
    labelled, _conflicts = _labels(query, project, dataset)
    # a week is first read as if a page that still waits for its row were not there: what is wrong without it is wrong
    waits = awaiting(now, done, proofs, broken)
    captures, done = ({pg: {t: v for t, v in byt.items() if (pg, t) not in waits} for pg, byt in x.items()} for x in (captures, done))
    rows = memberships([(f, e) for f, e in exits if f <= last_day], cal, captures, labelled, now, frozen, done, proofs, since)
    for x in rows:
        if x["entry"] is not None and any(cal.close_at(x["formation"]) < t < cal.open_at(x["entry"]) for ts in broken.values() for t in ts):
            x["flags"] = sorted({*x["flags"], "completion_contradicted"})
        # and it can still move every week whose entry day is not over before it
        if x["entry"] is not None and any(_iso(t)[:10] <= _iso(cal.open_at(x["entry"]))[:10] for _pg, t in waits):
            x["flags"] = sorted({*x["flags"], "completion_pending"})
    out: Dict[str, Any] = {"formations": [{**x, "exit": exits[i + HOLD_FORMATIONS][1] if i + HOLD_FORMATIONS < len(exits) else None,
                                           "recorded": x["formation"] in frozen, "eligible": (frozen.get(x["formation"]) or {}).get("eligible")}
                                          for i, x in enumerate(rows) if first <= x["formation"] <= last],
                           "since": _iso(since) if since else None}
    if not with_returns:
        return out
    daily = Daily(io, [d for d in sessions if d <= last_day], list(BENCHMARKS), now)
    asked = [x if first <= x["formation"] <= last else {**x, "status": "not_asked"} for x in rows]
    pinned = {f: v["eligible"] for f, v in frozen.items() if v.get("eligible")}
    out["returns"], _never, out["unfilled"] = _returns(io, asked, exits, last_day, pinned, frozen, daily)
    spy = BENCHMARKS[0]
    deep = group(query(sql_deep_bars(project, dataset, list(BENCHMARKS))), last_day).get(spy)
    research = group(query(sql_research_bars(project, dataset, list(BENCHMARKS))), last_day).get(spy)
    out["benchmark"] = lambda start, end: bench_return([("deep", deep), ("research", research), ("bulk", daily.at(spy, start))], start, end,
                                                       end_is_close=False)[0]
    return out


def one_run(io: Tables, write: bool, with_universe: bool, out: str, now: _dt.datetime,
            clock: Callable[[], _dt.datetime]) -> Dict[str, Any]:
    """One measurement. word: read (nothing was to be written), recorded, or unchanged (equal to the last committed
    run). prior: the run it was built on; digests: the report's, the content's and the membership's."""
    project, dataset, query = io.project, io.dataset, io.query
    cal, last_day, sessions, exits = _calendar(now)
    forms = [(f, e) for f, e in exits if f <= last_day]
    run_id = os.environ.get("GITHUB_RUN_ID") or None
    prior, prior_eps, all_runs = None, [], []
    if write:
        io.ensure()
        if not io.fresh:
            prior, prior_eps, all_runs = restore(query, project, dataset, io.names)
    elif io.present(io.names[0]):
        if not io.present(io.names[1]):
            raise Stop("runs are recorded but the episode table is missing: reconcile it")
        prior, prior_eps, all_runs = restore(query, project, dataset, io.names)
    # every commit row must have its run, also when no run row is left: a recorded history that vanished is not a
    # fresh start
    seen = commit_times(query(sql_runs(project, dataset, io.names[3])), all_runs) \
        if _in_force(now) and not io.fresh and (write or io.present(io.names[3])) else {}
    if write and prior is not None and _in_force(now) and str(prior["run"]) not in seen:
        _commit(io, prior, clock, run_id)                          # a run whose commit row was never written: seen now
    since = min(seen.values(), default=None)                       # one just written counts from the next run on
    if isinstance(io, Rehearsal):
        since = None                                               # a rehearsal never makes a forward formation
    frozen: Dict[str, Dict[str, Any]] = json.loads(prior["membership"]) if prior is not None else {}
    stored = {str(e["episode_id"]): e for e in prior_eps}
    captures, done, proofs = _evidence(query, io, now)
    if write:
        _settled(now, done, proofs)
    labelled, conflicts = _labels(query, project, dataset)
    rows = memberships(forms, cal, captures, labelled, now, frozen, done, proofs, since)
    fresh = [x for x in rows if x["formation"] not in frozen and x["status"] in ("final", "no_capture", "unverified")]
    names = _eligible(io, rows, frozen) if write and with_universe else {}
    if write and fresh:
        # the pages were read by several queries: what they rest on must be the same after the last one as before the
        # first, or this run records nothing
        c2, d2, p2 = _evidence(io.again, io, now)
        _settled(now, d2, p2)
        told = lambda xs: [(x["formation"], x["status"], x["origin"], x["captures"], x["flags"]) for x in xs]  # noqa: E731
        after = {x["formation"]: x for x in memberships(forms, cal, c2, labelled, now, frozen, d2, p2, since)}
        if told([after[x["formation"]] for x in fresh]) != told(fresh):
            raise Stop("a page changed while it was being read: nothing is recorded; the next run reads it again")
    symbols = sorted({s for x in rows if x["status"] == "final" for s, _p in x["names"]})
    if symbols:
        deep = group(query(sql_deep_bars(project, dataset, symbols + list(BENCHMARKS))), last_day)
        research = group(query(sql_research_bars(project, dataset, symbols + list(BENCHMARKS))), last_day)
    else:
        deep, research = {}, {}
    daily = Daily(io, [d for d in sessions if d <= last_day], symbols + list(BENCHMARKS) if symbols else [], now)
    recs = ledger(rows, exits, make_resolver(deep, research, last_day, exits, stored, bulk=daily.at),
                  [f for f, x in frozen.items() if x.get("names") is not None], stored)
    ids = [r["episode_id"] for r in recs]
    if len(ids) != len(set(ids)):
        raise Stop("duplicate episode ids")
    gone = set(stored) - set(ids)
    if gone:                                                   # a new run never drops a committed episode silently
        raise Stop(f"{len(gone)} committed episode(s) would disappear from the ledger: reconcile; nothing is written")
    run = "pr-" + now.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    pinned = {f: v["eligible"] for f, v in frozen.items() if v.get("eligible")}
    ranks: Dict[str, Any] = {}
    if with_universe:
        if write:
            pinned.update(_freeze(io, names, run, run_id))
        returns, never, _unfilled = _returns(io, rows, exits, last_day, pinned, frozen, daily)
        for o in ("replay", "forward"):
            mine = {x["formation"] for x in rows if x["origin"] == o}
            ranks[o] = universe_rank([r for r in recs if r["origin"] == o],
                                     {f: v for f, v in returns.items() if f in mine}, never=never)
    rep = report(rows, recs, last_day, ranks.get("replay"), ranks.get("forward"))
    rep["daily_sessions"] = {"committed": len(daily.done), "last": max(daily.done, default=None)}
    if conflicts:
        rep["archive_label_conflicts"] = conflicts                 # of every capture read, in neither side's figures
    text = json.dumps(rep, sort_keys=True, separators=(",", ":"))
    membership = json.dumps(frozen_membership(rows, pinned), sort_keys=True, separators=(",", ":"))
    pub = public(rep)

    def publish(committed: Optional[bool]) -> None:
        pub["committed"] = committed
        Path(out).write_text(json.dumps(pub, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")

    publish(False if write else None)
    for line in summary(rep):
        _out(line)
    key = content_key(text, episode_rows(recs, "pr-00000000T000000Z-00000000"), membership)
    result = {"word": "read", "run": None, "prior": prior["run"] if prior is not None else None,
              "digests": {"report": _sha(text), "content": key, "membership": _sha(membership)}, "recs": recs, "last_day": last_day,
              "weeks": [{k: x.get(k) for k in ("formation", "status", "origin")} for x in rows], "halts": daily.halts()}
    if not write:
        return result
    if prior is not None and prior.get("report_sha256") == _sha(text) and prior.get("content_sha256") == key \
            and prior.get("membership_sha256") == _sha(membership):
        _out(f"nothing new since run {prior['run']}: not written again")
        publish(True)
        return {**result, "word": "unchanged"}
    eps = episode_rows(recs, run)
    want = episodes_digest(eps)
    loaded = io.load(io.names[1], eps, SCHEMA_EPISODES, run_id) if eps else 0
    if loaded != len(eps):
        raise Stop(f"episodes: loaded {loaded} of {len(eps)}; the run is not recorded")
    back = [e for e in query(sql_run_episodes(project, dataset, run, io.names[1])) if str(e.get("run")) == run]
    if len(back) != len(eps) or episodes_digest(back) != want:
        raise Stop(f"episodes: read back {len(back)} of {len(eps)} or different fields; the run is not recorded")
    row = {"run": run, "made_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "last_day": last_day, "report": text,
           "report_sha256": _sha(text), "membership": membership, "membership_sha256": _sha(membership),
           "episodes_n": len(eps), "episodes_digest": want, "content_sha256": key,
           "script_version": __version__, "code_commit": os.environ.get("GITHUB_SHA") or None, "run_id": run_id}
    if io.load(io.names[0], [row], SCHEMA_RUNS, run_id) != 1:
        raise Stop("run row: not loaded")
    mine = [r for r in query(sql_runs(project, dataset, io.names[0])) if str(r.get("run")) == run]
    if len(mine) != 1 or verify_run(mine[0], back) is not None or \
            any(mine[0].get(k) != row[k] for k in ("report_sha256", "membership_sha256", "episodes_digest", "content_sha256")):
        raise Stop("run row: not read back whole; reconcile it")
    if _in_force(now):
        _commit(io, row, clock, run_id)
    publish(True)
    _out(f"recorded run {run}: {len(recs)} recommendations; episodes and run row read back and matched")
    return {**result, "word": "recorded", "run": run}


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
