"""scripts/exit_plan.py 1.17.0 [RECOVERY]: a missing last close as PROVISIONAL evidence beside a row that stays CHECK. Invented symbols.

  R0  the flow: the row stays CHECK with its NOT READ sentence first; one sentence without a result word is added; the evidence is kept apart
  R1  a recovered close cannot become an instruction: SELL, TAKE PROFIT, RAISE STOP and HOLD all stay CHECK through the page, the action
      page, the final decision and the receipt
  R2  a recovery does not reach tomorrow: whole, missing with a recovery, revised, unavailable, whole again = a run that never recovered
  R5  the primary returns inside the limit and the result is still compared: a close within five basis points can move the action
  R3  the market's own close: recovered from the fund's quote, a second vendor and the index provider's file, by closes alone - and a
      holding whose bar is back while the fund's or the index's close is still missing stays CHECK
  R4  an interrupted evidence write: the page and the ledger stand, a retry adds each observation once
  R6  off, observe and on on the same inputs, with one reading that would SELL and one that would not: only the sentence and the
      evidence differ
  P1  the what-if reads the run's own inputs (the broker's capture and the offers given, or their absence), and one that reads anything
      else, or cannot put the close in, is void: the agreement is not completed
  P2  what is said when there is no second reading, a refused one, or a second source that fails
  P3  a holding only the broker knows, and a registered cash offer: the what-if is given both, as the run was
  X1  two sessions missing in a row: nothing is recovered
  X2  a dividend or a split at the missing session or right after it, or a corporate-action record that was not read: nothing is recovered
  X3  the index on either side of the stress line: 24.99 and 25.00 agree within the limit and do not give one calculation
  X4  a half day: the closing second is 13:00 New York, and a quote stamped at 16:00 is not the close
  L1  two lines of the log count one population: lots written; and a stop that is not given is said to be not compared
  T1  a what-if never waits and never tries a read again: the run is not held up by its own evidence
  T2  the readings and their what-ifs have one time budget: past it no source is asked and no what-if is run
  S1  the live second readings: the vendor's key is read by name, each security is asked by its own code, and a vendor that fails
      with its address in the error leaves no address and no key in the log, the mail or the workbook
  V1  the version, the workflows' setting and the pins
"""
import datetime as dt
import json
import re
from pathlib import Path

import pytest

from scripts import exit_plan as ep
from scripts import exit_recovery as xr
from scripts import today_action_plan as tap
from tests import test_decision_receipt as DR
from tests import test_exit_plan_offers as OF
from tests import test_exit_plan_v1160_evidence as E
from tests.test_exit_plan import mk
from tests.test_exit_plan_v1120_state import CALM, WEAK

N, NOW, H = E.N, E.NOW, dt.timedelta(hours=1)
RISE, FLAT, FALL = E.RISE, [100.0] * N, [100.0] * (N - 1) + [80.0]
NOT_READ = "NOT READ - the close of 2026-11-10: the daily bars end on 2026-11-09 - no action is given until then and no stop is shown, since the ledger holds none for this lot"
WAIT = " Awaiting the primary daily bar."
SAME = "RECOVERED PROVISIONAL \u2014 two sources agree within %s basis points. All tested readings give the same calculation." + WAIT
NONE = "RECOVERED PROVISIONAL \u2014 no second reading stands for the close of 2026-11-10." + WAIT
WORDS = re.compile(r"\b(SELL|TAKE PROFIT|RAISE STOP|HOLD|REVIEW)\b")


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in list(__import__("os").environ):
        if name.startswith(("TFB_EXIT_", "TFB_TAP_")) or name == "TFB_CORPORATE_OFFERS_FILE":
            monkeypatch.delenv(name, raising=False)
    for name, word in (("TFB_EXIT_PLAN", "on"), ("TFB_EXIT_STATE", "enforce"), ("TFB_EXIT_RECOVERY", "on"), ("TFB_EXIT_MAIL", "1")):
        monkeypatch.setenv(name, word)
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)


def primary(closes, lost=True, live=None):
    """The provider's answer for QQA as it really comes: with its currency and its exchange's zone; `lost` = the last bar has no close."""
    c = E.chart("QQA", closes, (len(closes) - 1,) if lost else (), None, live)
    c["chart"]["result"][0]["meta"].update(currency="USD", exchangeTimezoneName="America/New_York")
    return c


def eod(closes, last=None, drop=()):
    rows = [{"date": b[0].isoformat(), "open": b[1], "high": b[2], "low": b[3], "close": b[4]} for b in mk(closes, 0.015)]
    if last is not None:
        rows[-1]["close"] = last
    return [r for i, r in enumerate(rows) if i not in drop]


def second(closes, last=None, actions=([], []), drop=()):
    return {"daily": lambda sym: eod(closes, last, drop), "actions": lambda sym: actions, "index": lambda sym: None}


def go(closes, b=None, sources="same", row=WEAK, lost=True, now=NOW, capture=None, send=False, opener=None, last=None, offers=None):
    """One run -> {"page": the HOLDINGS row, "summary", "book", "mail": [(subject, text, html)]}."""
    b = b or E.book()
    mail = []
    src = second(closes, last) if sources == "same" else sources
    code = ep.run(False, send, book=b, now=now, opener=opener or E.serve(QQA=primary(closes, lost)), mailer=lambda *a: mail.append(a),
                  states=E.states(row), capture=capture, sources=src, offers=offers)
    assert code == 0
    rows = b.tabs["Exit_Plan"].values
    top = [i for i, r in enumerate(rows) if re.match(r"^HOLDINGS \(\d+\)", str(r[0]))][0]
    return {"page": dict(zip(rows[top + 1], rows[top + 2])), "summary": rows[3][0], "book": b, "mail": mail}


def evidence(b):
    tab = b.tabs.get(ep.RECOVERY_TAB)
    return [dict(zip(ep.RECOVERY_HEADERS, r)) for r in tab.values[1:]] if tab else []


def results_of(b):
    return [json.loads(r["Results"]) for r in evidence(b) if r["Kind"] == "RESULT"]


# ---------------------------------------------------------------- R0
def test_r0_the_row_stays_check_and_one_sentence_without_a_result_word_is_added(capsys):
    got = go(RISE)
    page, b = got["page"], got["book"]
    assert (page["Action"], page["Stop"], page["Was"], page["Target"]) == ("CHECK", "", "\u2014", "")
    assert got["summary"].startswith("Today: CHECK 1 \u00b7 NOT READ: 1 holding")
    assert page["Why"] == NOT_READ + "; " + SAME % "0.0"                                     # the NOT READ sentence first, as 1.16.0 writes it
    assert not WORDS.search(page["Why"].split("; ", 1)[1]) and " - " not in page["Why"].split("; ", 1)[1]
    assert E.ledger(b) == []                                                               # no row is written for a row that was not read
    recs = evidence(b)
    assert [(r["Kind"], r["Session"], r["Security"], r["Accepted"], r["Value"], r["Agreement"]) for r in recs] == [
        ("READING own", "2026-11-10", "QQA", "yes", "110.0", ""), ("RESULT", "2026-11-10", "QQA", "", "", "same")]
    assert recs[0]["Readings"] == "primary_quote yahoo=110.0, second_source eodhd=110.0" and recs[0]["Apart bp"] == "0.000" and recs[0]["Rule"] == "recovery 1.0.0"
    assert recs[1]["Readings"] == "own " + recs[0]["Recovery Id"] and len(recs[0]["Recovery Id"]) == 16          # the result names the reading it stands on
    assert recs[0]["Position"] == recs[1]["Position"] == "QQA.US|%s|100.0000" % E.days(N)[N - 3].isoformat()
    assert [x["action"] for x in results_of(b)[0]] == ["TAKE PROFIT", "TAKE PROFIT"] and results_of(b)[0][0]["stop"] == 100.3      # kept apart, never on the page
    said = capsys.readouterr().out
    assert "recovery (1.17.0, on): 1 row(s) lack the close of 2026-11-10; second readings: 0 refused; of the rest, one calculation 1, different 0, not completed 0, lacking more 0" in said
    assert "recovery (1.17.0, on): 2 evidence record(s) added to _Exit_Recovery" in said
    assert "TAKE PROFIT" not in said and "100.3" not in said and "QQA.US    CHECK" in said     # the what-if prints nothing
    before = [list(r) for r in b.tabs[ep.RECOVERY_TAB].values]
    go(RISE, b)                                                                            # the same observation again: nothing is added
    assert b.tabs[ep.RECOVERY_TAB].values == before and "0 evidence record(s) added" not in capsys.readouterr().out.replace("recovery (1.17.0, on): 0 evidence", "")
    near = go(RISE, last=110.04)                                                           # 3.64 basis points: said as within 3.7, never as less than it is
    assert near["page"]["Why"].endswith(SAME % "3.7") and evidence(near["book"])[0]["Apart bp"] == "3.636"


# ---------------------------------------------------------------- R1
@pytest.mark.parametrize("closes,row,would", [(FALL, WEAK, "SELL"), (RISE, WEAK, "TAKE PROFIT"), (RISE, CALM, "RAISE STOP"), (FLAT, WEAK, "HOLD")])
def test_r1_a_recovered_close_cannot_become_an_instruction(closes, row, would, capsys, monkeypatch):
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    got = go(closes, row=row, send=True, capture=E.broker())
    page, b = got["page"], got["book"]
    assert [x["action"] for x in results_of(b)[0]] == [would, would]                       # the calculation it would lead to: in the evidence alone
    assert (page["Action"], page["Stop"], page["Was"], page["Target"]) == ("CHECK", "", "\u2014", "") and E.ledger(b) == []
    assert page["Why"].startswith("NOT READ - the close of 2026-11-10: the daily bars end on 2026-11-09 - no action is given until then")
    tail = page["Why"].split("; ", 1)[1]
    assert "RECOVERED PROVISIONAL" in tail and not WORDS.search(tail.replace("NO STOP", ""))
    assert page["Stop check"] == "" and page["Broker stop"] == "88.00" and "stop check" not in page["Why"]      # no stop level is compared with the broker's
    # the action page, the final decision and the receipt read the row exactly as without the sentence
    fault = E.one_verify_step(page)
    assert "did not read the close of 2026-11-10" in fault and tap.exit_not_read(E.held(page)) == tap.exit_not_read(E.held(dict(page, Why=NOT_READ)))
    with_it, without = DR.holding(stop=None, why=page["Why"]), DR.holding(stop=None, why=page["Why"].split("; RECOVERED PROVISIONAL")[0])
    assert DR.words(holdings=[with_it]) == DR.words(holdings=[without])
    subject, text, html = got["mail"][0]
    row_text = [ln for ln in text.splitlines() if "QQA.US" in ln]
    assert row_text and all(would not in ln or would == "HOLD" and "HOLDINGS" in ln for ln in row_text) and "CHECK" in text
    assert would not in capsys.readouterr().out or would == "HOLD"                         # nothing of the what-if in the log


# ---------------------------------------------------------------- R2
def test_r2_a_recovery_does_not_reach_tomorrow(monkeypatch):
    def day_before(b):                                                                     # 1. whole evidence: the close of 9 Nov, read on the 10th
        ep.run(False, False, book=b, now=NOW - 24 * H, opener=E.serve(QQA=primary(RISE[:-1], False)), mailer=lambda *a: None, states=E.states(WEAK, N - 1))
        return b
    b = day_before(E.book())
    first = E.ledger(b)
    assert len(first) == 1 and first[0]["Bars To"] == "2026-11-09"
    one = go(RISE, b)                                                                      # 2. the close of the 10th missing, recovered
    assert one["page"]["Action"] == "CHECK" and one["page"]["Why"].endswith(SAME % "0.0") and E.ledger(b) == first
    two = go(RISE, b, last=110.03)                                                         # 3. the recovery revised: the second source now says 110.03
    assert two["page"]["Why"].endswith(SAME % "2.8") and E.ledger(b) == first
    three = go(RISE, b, sources=None)                                                      # 4. no second source at all
    assert three["page"]["Action"] == "CHECK" and "no second reading of the close of 2026-11-10 was available" in three["page"]["Why"] and E.ledger(b) == first
    last = go(RISE, b, lost=False)                                                         # 5. the primary's whole bar is back
    monkeypatch.setenv("TFB_EXIT_RECOVERY", "off")
    clean = go(RISE, day_before(E.book()), lost=False, sources=None)                       # a book that never saw a recovery
    assert last["page"] == clean["page"] and last["page"]["Action"] == "TAKE PROFIT" and "RECOVERED" not in last["page"]["Why"]
    strip = lambda rows: [{k: v for k, v in r.items() if k != "Run At"} for r in rows]     # noqa: E731
    assert strip(E.ledger(b)) == strip(E.ledger(clean["book"])) and len(E.ledger(b)) == 2
    assert b.tabs["Exit_Plan"].values[3:] == clean["book"].tabs["Exit_Plan"].values[3:]
    kinds = [(r["Kind"], r["Readings"]) for r in evidence(b)]                              # the history of the recovery stays, apart
    assert [k for k, _ in kinds] == ["READING own", "RESULT", "READING own", "RESULT", "COMPARED", "COMPARED"] and "110.03" in kinds[2][1]
    assert [r["Agreement"] for r in evidence(b)[-2:]] == ["same", "same"] and ep.RECOVERY_TAB not in clean["book"].tabs


# ---------------------------------------------------------------- R4
def test_r4_an_interrupted_evidence_write_leaves_the_page_and_adds_each_record_once(capsys):
    b = E.book()
    b.tabs[ep.RECOVERY_TAB] = E.Sheet([list(ep.RECOVERY_HEADERS)])
    real, fail = b.tabs[ep.RECOVERY_TAB].update, {"n": 1}

    def update(**kw):
        if fail["n"]:
            fail["n"] -= 1
            raise RuntimeError("the connection dropped")
        return real(**kw)
    b.tabs[ep.RECOVERY_TAB].update = update
    got = go(RISE, b)
    assert got["page"]["Action"] == "CHECK" and got["page"]["Why"].endswith(SAME % "0.0") and evidence(b) == []      # the page is written, the evidence is not
    assert "recovery (1.17.0, on): evidence not written (RuntimeError): the next run adds it" in capsys.readouterr().out
    go(RISE, b)
    once = evidence(b)
    go(RISE, b)
    assert len(once) == 2 and evidence(b) == once and len({r["Recovery Id"] for r in once}) == 2 and E.ledger(b) == []
    other = E.book()
    other.tabs[ep.RECOVERY_TAB] = E.Sheet([["Something", "else"], ["kept", "as it is"]])     # a tab under another header is not written over
    go(RISE, other)
    assert other.tabs[ep.RECOVERY_TAB].values == [["Something", "else"], ["kept", "as it is"]] and "evidence not written (ValueError)" in capsys.readouterr().out


# ---------------------------------------------------------------- R6
def test_r6_off_observe_and_on_differ_only_by_the_sentence_and_the_evidence(monkeypatch, capsys):
    """The primary's closing quote says 91.03 (the calculation would hold) and the second source 90.99 (it would sell): 4.4 basis points."""
    closes, seen = [100.0] * (N - 1) + [91.03], {}
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    for mode in ("off", "observe", "on"):
        monkeypatch.setenv("TFB_EXIT_RECOVERY", mode)
        got = go(closes, last=90.99, send=True, capture=E.broker())
        out = capsys.readouterr().out
        seen[mode] = {"page": got["book"].tabs["Exit_Plan"].values, "ledger": got["book"].tabs["_Exit_Plan"].values, "mail": got["mail"],
                      "evidence": evidence(got["book"]), "said": out, "row": got["page"],
                      "log": [ln.split("; RECOVERED PROVISIONAL")[0] for ln in out.splitlines() if "recovery (" not in ln]}
    assert [x["action"] for x in json.loads(seen["on"]["evidence"][1]["Results"])] == ["HOLD", "SELL"] and seen["on"]["evidence"][1]["Agreement"] == "different"
    sentence = "; RECOVERED PROVISIONAL \u2014 two sources agree within 4.4 basis points. The tested readings do not give one calculation." + WAIT
    assert seen["on"]["row"]["Why"].endswith(sentence) and seen["on"]["row"]["Action"] == "CHECK"
    for key in ("page", "ledger", "mail", "log", "evidence"):
        assert seen["off"][key] == seen["observe"][key], key                              # observe: the page, the ledger, the mail and the log lines of off
    assert "recovery (1.17.0, observe): 1 row(s) lack the close of 2026-11-10" in seen["observe"]["said"] and "recovery (" not in seen["off"]["said"]
    assert seen["on"]["ledger"] == seen["off"]["ledger"] and seen["on"]["log"] == seen["off"]["log"]
    plain = json.loads(json.dumps([seen["on"]["page"], seen["on"]["mail"]]).replace(json.dumps(sentence)[1:-1], ""))
    html_sentence = json.dumps(__import__("html").escape(sentence))[1:-1]
    plain = json.loads(json.dumps(plain).replace(html_sentence, ""))
    assert plain == json.loads(json.dumps([seen["off"]["page"], seen["off"]["mail"]]))     # on: the same page and mail but for the one sentence
    for mode in seen:
        assert "SELL" not in seen[mode]["said"] and "QQA.US    CHECK" in seen[mode]["said"]
        assert E.one_verify_step(seen[mode]["row"]) == E.one_verify_step(seen["off"]["row"])


# ---------------------------------------------------------------- P1
def test_p1_the_what_if_reads_the_runs_own_inputs_or_is_void(monkeypatch, capsys):
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    cap = E.broker(stop=88.0)
    got = go(RISE, capture=cap)                                                            # the broker's capture the run was given is the what-if's too
    assert results_of(got["book"])[0][0]["stop_check"] == "BROKER LOOSER" and evidence(got["book"])[1]["Agreement"] == "same"
    assert results_of(go(RISE)["book"])[0][0]["stop_check"] == "NOT KNOWN"                 # and its absence is its absence
    monkeypatch.delenv("TFB_EXIT_STOP_CHECK")
    # the close does not stand inside the primary's own range of that session: the calculation cannot be completed for that reading
    wide = go(RISE, last=110.05, sources=second(RISE[:-1] + [108.0], 110.05))
    assert evidence(wide["book"])[0]["Accepted"] == "yes"
    low = primary(RISE)
    low["chart"]["result"][0]["indicators"]["quote"][0]["high"][-1] = 109.5                 # the primary's own high of the day is under both readings
    void = go(RISE, opener=E.serve(QQA=low))
    assert evidence(void["book"])[1]["Agreement"] == "indeterminate" and results_of(void["book"])[0] == [None, None]
    assert void["page"]["Why"].endswith("The calculation could not be completed for every tested reading." + WAIT) and void["page"]["Action"] == "CHECK"
    # a what-if that asks for an address the run did not read is void, even though the reader that asked catches the refusal
    real = ep.run

    def nosy(dry, send, **kw):
        if kw.get("collect") is not None and kw["opener"].patches:
            try:
                kw["opener"](__import__("urllib.request").request.Request("https://query1.finance.yahoo.com/v8/finance/chart/OTHER?range=1y&interval=1d"), 5)
            except Exception:  # noqa: BLE001 - as fetch_chart() does
                pass
        return real(dry, send, **kw)
    monkeypatch.setattr(ep, "run", nosy)
    asked = go(RISE)
    assert evidence(asked["book"])[1]["Agreement"] == "indeterminate" and results_of(asked["book"])[0] == [None, None]
    monkeypatch.setattr(ep, "run", real)
    # a replay with nothing put in that does not give the run's own rows: no reading at all

    def other(dry, send, **kw):
        code = real(dry, send, **kw)
        if kw.get("collect") is not None:
            kw["collect"][0]["stop"] = 1.0
        return code
    monkeypatch.setattr(ep, "run", other)
    capsys.readouterr()
    off = go(RISE)
    assert off["page"]["Why"] == NOT_READ and evidence(off["book"]) == []
    assert "the what-if did not reproduce this run, so no reading is given" in capsys.readouterr().out


# ---------------------------------------------------------------- P2
def test_p2_no_second_reading_a_refused_one_and_a_source_that_fails(capsys):
    none = go(RISE, sources=None)
    assert none["page"]["Why"] == NOT_READ + "; RECOVERED PROVISIONAL \u2014 no second reading of the close of 2026-11-10 was available." + WAIT
    assert evidence(none["book"]) == [] and "no second source this run" in capsys.readouterr().out
    far = go(RISE, last=110.5)
    assert far["page"]["Why"] == NOT_READ + "; " + NONE and far["page"]["Action"] == "CHECK"
    rec = evidence(far["book"])
    assert rec[0]["Accepted"] == "no" and "the readings do not agree within 5 basis points" in rec[0]["Reasons"] and rec[1]["Agreement"] == "refused" and rec[1]["Results"] == "[]"

    def broken(sym):
        raise OSError("refused")
    for src in ({"daily": broken, "actions": lambda s: ([], []), "index": lambda s: None},
                {"daily": lambda s: {"error": "Unauthenticated"}, "actions": lambda s: ([], []), "index": lambda s: None},
                {"daily": lambda s: eod(RISE), "actions": broken, "index": lambda s: None},                     # the corporate actions were not read
                {"daily": lambda s: eod(RISE), "actions": lambda s: ([{"date": "2026-11-10"}], []), "index": lambda s: None},
                second(RISE, drop=(N - 10,))):                                                                 # one of the twenty sessions before is absent
        got = go(RISE, sources=src)
        assert got["page"]["Why"] == NOT_READ + "; " + NONE and evidence(got["book"])[0]["Accepted"] == "no", src
    assert "Traceback" not in capsys.readouterr().out
    assert xr.PROVISIONAL in NONE and ";" not in NONE and " - " not in NONE


# ---------------------------------------------------------------- R5
def test_r5_the_primary_returns_inside_the_limit_and_the_result_is_compared(capsys):
    """Recovered: 91.03 by the quote (would hold) and 90.99 by the second source (would sell). The primary's bar comes back at 90.995:
    3.8 basis points from the recovered value, inside the limit - and a SELL."""
    closes = [100.0] * (N - 1) + [91.03]
    b = go(closes, last=90.99)["book"]
    assert [r["Kind"] for r in evidence(b)] == ["READING own", "RESULT"] and evidence(b)[1]["Agreement"] == "different"
    back = [100.0] * (N - 1) + [90.995]
    whole = primary(back, lost=False)
    q = whole["chart"]["result"][0]["indicators"]["quote"][0]
    q["high"][-1], q["low"][-1] = 92.4, 89.6                                               # the session's range as the first answer had it
    got = go(back, b, lost=False, opener=E.serve(QQA=whole), sources=None)
    assert got["page"]["Action"] == "SELL" and "RECOVERED" not in got["page"]["Why"] and len(E.ledger(b)) == 1      # the authoritative row, from the primary alone
    recs = evidence(b)
    assert [r["Kind"] for r in recs] == ["READING own", "RESULT", "COMPARED"]
    cmp_ = recs[2]
    assert (cmp_["Session"], cmp_["Security"], cmp_["Value"], cmp_["Apart bp"], cmp_["Agreement"]) == ("2026-11-10", "QQA", "90.995", "3.845", "different")
    assert cmp_["Readings"] == "result " + recs[1]["Recovery Id"] and cmp_["Reasons"] == "reading 1 differs on action"
    assert json.loads(cmp_["Results"])["action"] == "SELL" and "1 earlier recovery result(s) compared with the primary's bar" in capsys.readouterr().out
    go(back, b, lost=False, opener=E.serve(QQA=whole), sources=None)                       # once
    assert len(evidence(b)) == 3
    # and a primary that confirms every reading says so
    c = go(RISE)["book"]
    go(RISE, c, lost=False, sources=None)
    assert [(r["Kind"], r["Agreement"], r["Reasons"]) for r in evidence(c)][-1] == ("COMPARED", "same", "") and evidence(c)[-1]["Apart bp"] == "0.000"


# ---------------------------------------------------------------- R3
END = dt.date(2026, 11, 10)


def with_meta(c):
    c["chart"]["result"][0]["meta"].update(currency="USD", exchangeTimezoneName="America/New_York")
    return c


def flat_rows(value, with_range=True):
    """A vendor's record of a flat series on the 300 sessions to the 10th: with each day's range, or - an index - the close alone."""
    out = []
    for d in E.sessions(300, END):
        row = {"date": d.isoformat(), "close": value}
        out.append(dict(row, open=value, high=value * 1.01, low=value * 0.99) if with_range else row)
    return out


def index_file(value):
    return "DATE,OPEN,HIGH,LOW,CLOSE\n" + "\n".join("%s,%s,%s,%s,%s" % (d.strftime("%m/%d/%Y"), value, value, value, value) for d in E.sessions(300, END))


def market_sources(closes, vix_range=True):
    return {"daily": lambda sym: {"QQA.US": eod(closes), "SPY": flat_rows(100.0), "^VIX": flat_rows(20.0, vix_range)}.get(sym),
            "actions": lambda sym: ([], []), "index": lambda sym: index_file(20.0) if sym == "^VIX" else None}


def live(closes, lost_own=True, lost=None, b=None, sources=None, vix_range=True):
    """A run that reads the market's state itself (no states handed in): QQA, the fund and the index as the provider answers."""
    b = b or E.book()
    charts = E.market(END, lost=lost)
    charts["SPY"] = with_meta(charts["SPY"])
    code = ep.run(False, False, book=b, now=NOW, opener=E.serve(QQA=primary(closes, lost_own), **charts), mailer=lambda *a: None,
                  sources=market_sources(closes, vix_range) if sources is None else sources)
    assert code == 0
    rows = b.tabs["Exit_Plan"].values
    top = [i for i, r in enumerate(rows) if re.match(r"^HOLDINGS \(\d+\)", str(r[0]))][0]
    return dict(zip(rows[top + 1], rows[top + 2])), b


def test_r3_the_markets_own_close_is_recovered_by_closes_alone():
    row, b = live(RISE, lost=("SPY", END))                                                 # the holding's last close and the fund's are missing
    assert row["Action"] == "CHECK" and row["Why"].startswith("NOT READ - the close of 2026-11-10: the daily bars end on 2026-11-09")
    assert row["Why"].endswith(SAME % "0.0")
    recs = evidence(b)
    assert [(r["Kind"], r["Accepted"]) for r in recs] == [("READING own", "yes"), ("READING fund", "yes"), ("READING index", "yes"), ("RESULT", "")]
    assert recs[1]["Readings"] == "primary_quote yahoo=100.0, second_source eodhd=100.0" and recs[2]["Readings"] == "official cboe=20.0, second_source eodhd=20.0"
    done = results_of(b)[0]
    assert len(done) == 8 and all(x is not None and x["bars_to"] == "2026-11-10" and not x["not_read"] and x["lacks"] == [] for x in done)      # two readings of each of the three closes: every combination is tried
    # the index's bar missing whole, and its second record carrying the close alone: nothing is made up, and the state is still read
    row, b = live(RISE, lost=("VIX", END), vix_range=False)
    assert row["Action"] == "CHECK" and row["Why"].endswith(SAME % "0.0") and all(x is not None and not x["not_read"] for x in results_of(b)[0])
    # no index provider's file: one channel is not two, for the index as for a share
    src = dict(market_sources(RISE), index=lambda sym: None)
    row, b = live(RISE, lost=("VIX", END), sources=src)
    assert row["Why"].endswith(NONE) and [(r["Kind"], r["Accepted"]) for r in evidence(b)][2] == ("READING index", "no")


def test_r3_a_holding_whose_bar_is_back_stays_check_while_the_market_is_missing():
    b = E.book()
    one, _ = live(RISE, lost_own=False, lost=("SPY", END), b=b)                            # the holding's bar is whole; the fund's close is not
    assert one["Action"] == "CHECK" and "the US market's state" in one["Why"] and one["Why"].endswith(SAME % "0.0") and E.ledger(b) == []
    two, _ = live(RISE, lost_own=False, lost=("VIX", END), b=b)                            # the fund is back; the index's close is not
    assert two["Action"] == "CHECK" and "the US market's state" in two["Why"] and E.ledger(b) == []
    three, _ = live(RISE, lost_own=False, b=b)                                             # everything the rule needs is whole: the page decides again
    assert three["Action"] != "CHECK" and "RECOVERED" not in three["Why"] and "NOT READ" not in three["Why"] and len(E.ledger(b)) == 1
    assert [r["Kind"] for r in evidence(b)][-1] == "COMPARED" and evidence(b)[-1]["Agreement"] == "same"


# ---------------------------------------------------------------- P3
def test_p3_a_holding_only_the_broker_knows_and_a_registered_cash_offer(monkeypatch):
    for name in ("TFB_EXIT_STOP_CHECK", "TFB_EXIT_CAPTURE_LOTS"):
        monkeypatch.setenv(name, "on")
    got = go(RISE, b=E.book([E.HEAD]), capture=E.broker(avg=100.0))                        # 240 shares at the broker, none in the ledger
    page = got["page"]
    assert (page["Qty"], page["Action"], page["Stop"], page["Target"], page["Stop check"]) == ("240", "CHECK", "", "", "")
    assert page["Why"].startswith("NOT READ - ") and "; PROVISIONAL - held at the broker" in page["Why"] and page["Why"].endswith(SAME % "0.0")
    done = results_of(got["book"])[0]
    assert [(x["action"], x["stop"], x["stop_check"]) for x in done] == [("HOLD", 89.455, "BROKER LOOSER")] * 2      # entry at the broker's average, its stop beside it
    assert E.ledger(got["book"]) == []
    for name in ("TFB_EXIT_STOP_CHECK", "TFB_EXIT_CAPTURE_LOTS"):
        monkeypatch.delenv(name)
    # a cash offer registered for manual sale: the what-if holds for the offer's price, as the run would - and without it, it would not
    offer = [OF.offer(symbol="QQA.US", announced="2026-11-05", expires="2026-12-10")]
    with_offer, without = results_of(go(RISE, offers=offer)["book"])[0], results_of(go(RISE)["book"])[0]
    assert [(x["action"], x["target"]) for x in with_offer] == [("HOLD", 115.0)] * 2
    assert [(x["action"], x["target"]) for x in without] == [("TAKE PROFIT", 118.0)] * 2


# ---------------------------------------------------------------- X1, X2
def test_x1_two_sessions_missing_in_a_row_are_not_recovered():
    two = E.chart("QQA", RISE, (N - 2, N - 1))
    two["chart"]["result"][0]["meta"].update(currency="USD", exchangeTimezoneName="America/New_York")
    got = go(RISE, opener=E.serve(QQA=two))
    assert got["page"]["Action"] == "CHECK" and "the daily bars end on 2026-11-06" in got["page"]["Why"] and got["page"]["Why"].endswith(NONE)
    recs = evidence(got["book"])
    assert (recs[0]["Accepted"], recs[1]["Agreement"]) == ("no", "refused") and results_of(got["book"]) == [[]]
    assert recs[0]["Reasons"] == "the primary source holds no close of 2026-11-09, one of the 20 sessions before"


def boom(sym):
    raise OSError("the record is down")


@pytest.mark.parametrize("actions, reason", [
    (([{"date": "2026-11-10", "value": 0.5}], []), "a dividend goes ex on 2026-11-10, at the missing session or right after it"),
    (([{"date": "2026-11-11", "value": 0.5}], []), "a dividend goes ex on 2026-11-11, at the missing session or right after it"),
    (([], [{"date": "2026-11-10", "split": "2/1"}]), "a split goes ex on 2026-11-10, at the missing session or right after it"),
    (([{"date": "2026-11-10", "value": 0.5}], [{"date": "2026-11-10", "split": "2/1"}]), "a dividend and a split go ex on 2026-11-10, at the missing session or right after it"),
    (None, "the corporate-action record was not read"),
    (boom, "the corporate-action record was not read"),
])
def test_x2_a_corporate_action_at_the_missing_session_refuses_the_reading(actions, reason):
    src = dict(second(RISE), actions=actions) if callable(actions) else second(RISE, actions=actions)
    got = go(RISE, sources=src)
    recs = evidence(got["book"])
    assert got["page"]["Action"] == "CHECK" and got["page"]["Why"].endswith(NONE) and recs[0]["Accepted"] == "no"
    assert recs[0]["Reasons"].startswith(reason) and recs[1]["Agreement"] == "refused" and results_of(got["book"]) == [[]]


def test_x2_a_dividend_that_went_ex_before_the_missing_session_does_not_refuse():
    got = go(RISE, sources=second(RISE, actions=([{"date": "2026-11-09", "value": 0.5}], [])))
    assert got["page"]["Why"].endswith(SAME % "0.0") and evidence(got["book"])[0]["Accepted"] == "yes"


# ---------------------------------------------------------------- X3
def index_sources(official, other):
    """The fund flat at 100 by both; the index's last close `official` by its provider's file and `other` by the second vendor."""
    def index(sym):
        rows = index_file(20.0).split("\n")
        rows[-1] = ",".join([END.strftime("%m/%d/%Y")] + [str(official)] * 4)
        return "\n".join(rows) if sym == "^VIX" else None

    def daily(sym):
        if sym == "^VIX":
            rows = flat_rows(20.0, False)
            rows[-1]["close"] = other
            return rows
        return {"QQA.US": eod(RISE), "SPY": flat_rows(100.0)}.get(sym)
    return {"daily": daily, "actions": lambda sym: ([], []), "index": index}


def test_x3_the_index_on_either_side_of_the_stress_line():
    row, b = live(RISE, lost=("VIX", END), sources=index_sources(24.99, 25.0))             # 4.0 basis points apart: within the limit
    recs = evidence(b)
    assert (recs[2]["Kind"], recs[2]["Accepted"], recs[2]["Value"], recs[2]["Apart bp"]) == ("READING index", "yes", "24.99", "4.002")
    assert row["Action"] == "CHECK" and recs[3]["Agreement"] == "different" and not WORDS.search(row["Why"].split("RECOVERED PROVISIONAL")[1])
    assert row["Why"].endswith("RECOVERED PROVISIONAL \u2014 two sources agree within 4.1 basis points. The tested readings do not give one calculation." + WAIT)
    assert {x["action"] for x in results_of(b)[0]} == {"RAISE STOP", "TAKE PROFIT"}       # calm at 24.99, in stress at 25.00
    for both, action in ((24.99, "RAISE STOP"), (25.0, "TAKE PROFIT")):
        row, b = live(RISE, lost=("VIX", END), sources=index_sources(both, both))
        assert row["Why"].endswith(SAME % "0.0") and {x["action"] for x in results_of(b)[0]} == {action} and row["Action"] == "CHECK"
    row, b = live(RISE, lost=("VIX", END), sources=index_sources(24.99, 25.01))            # 8.0 basis points apart: no reading
    assert row["Why"].endswith(NONE) and evidence(b)[2]["Accepted"] == "no" and results_of(b) == [[]]


# ---------------------------------------------------------------- X4
HALF = dt.date(2026, 12, 24)                                                               # closes at 13:00 New York = 18:00 UTC
AFTER = dt.datetime(2026, 12, 25, 4, 30, tzinfo=dt.timezone.utc)


@pytest.mark.parametrize("stamped, ends", [((18, 0), SAME % "0.0"), ((21, 0), "no second reading stands for the close of 2026-12-24." + WAIT),
                                           ((18, 14), "no second reading stands for the close of 2026-12-24." + WAIT)])
def test_x4_on_a_half_day_the_closing_second_is_one_oclock(stamped, ends):
    on = E.sessions(N, HALF)
    c = E.chart("QQA", RISE, (N - 1,), on=on)
    c["chart"]["result"][0]["meta"].update(currency="USD", exchangeTimezoneName="America/New_York",
                                           regularMarketTime=int(dt.datetime(2026, 12, 24, *stamped, tzinfo=dt.timezone.utc).timestamp()))
    rows = [{"date": d.isoformat(), "open": x, "high": x * 1.015, "low": x * 0.985, "close": x} for d, x in zip(on, RISE)]
    src = {"daily": lambda sym: rows, "actions": lambda sym: ([], []), "index": lambda sym: None}
    b = E.book([E.HEAD, E.buy(on[N - 3], 100, 240)])
    assert ep.run(False, False, book=b, now=AFTER, opener=E.serve(QQA=c), mailer=lambda *a: None, sources=src,
                  states={"ok": True, "by_day": {d: dict(WEAK) for d in on}, "last": on[-1]}) == 0
    grid = b.tabs["Exit_Plan"].values
    top = [i for i, r in enumerate(grid) if re.match(r"^HOLDINGS \(\d+\)", str(r[0]))][0]
    page = dict(zip(grid[top + 1], grid[top + 2]))
    assert page["Action"] == "CHECK" and page["Why"].startswith("NOT READ - the close of 2026-12-24: the daily bars end on 2026-12-23")
    assert page["Why"].endswith(ends)


# ---------------------------------------------------------------- L1
def test_l1_the_log_counts_one_population_and_names_a_comparison_that_was_withheld(monkeypatch, capsys):
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    monkeypatch.setenv("TFB_EXIT_RECOVERY", "off")
    go(RISE, capture=E.broker(), sources=None)                                             # the one holding is not read
    said = capsys.readouterr().out
    assert "stop check (1.13.0, on): no stop-level comparison available (1 holding(s) not read)" in said and "no holding with a stop" not in said
    assert "dividend basis (1.14.1): 0 of 0 lot(s)" in said and "news shadow (1.8.0): 0 of 0 lot(s)" in said
    go(RISE, capture=E.broker(), lost=False, sources=None)                                 # read whole: one lot written, one counted
    said = capsys.readouterr().out
    assert "stop check (1.13.0, on): 1 broker looser" in said and "of 1 lot(s) read their stop record" in said and "news shadow (1.8.0): 0 of 1 lot(s)" in said


# ---------------------------------------------------------------- S1
KEY = "invented-key-0001"


class Body:
    def __init__(self, text):
        self.text = text

    def read(self):
        return self.text.encode()

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_s1_the_vendor_is_asked_by_name_and_its_key_is_read_from_the_environment(monkeypatch, capsys):
    assert ep.recovery_sources(opener=lambda req, t: Body("[]")) is None                   # no key: no second source
    monkeypatch.setenv("EODHD_API_KEY", KEY)
    asked = []

    def opener(req, _timeout):
        asked.append(req.full_url)
        return Body("DATE,OPEN,HIGH,LOW,CLOSE" if "cboe" in req.full_url else "[]")
    src = ep.recovery_sources(opener=opener)
    assert src["daily"]("QQA.US") == [] and src["daily"]("QQA-B.US") == [] and src["daily"]("SPY") == [] and src["daily"]("^VIX") == []
    assert src["actions"]("QQA.US") == ([], []) and src["index"]("^VIX") == "DATE,OPEN,HIGH,LOW,CLOSE" and src["index"]("SPY") is None
    paths = [re.sub(r"from=\d{4}-\d\d-\d\d", "from=D", a) for a in asked]
    assert paths == ["https://eodhd.com/api/eod/QQA.US?from=D&period=d&fmt=json&api_token=" + KEY,
                     "https://eodhd.com/api/eod/QQA-B.US?from=D&period=d&fmt=json&api_token=" + KEY,
                     "https://eodhd.com/api/eod/SPY.US?from=D&period=d&fmt=json&api_token=" + KEY,
                     "https://eodhd.com/api/eod/VIX.INDX?from=D&period=d&fmt=json&api_token=" + KEY,
                     "https://eodhd.com/api/div/QQA.US?from=D&fmt=json&api_token=" + KEY,
                     "https://eodhd.com/api/splits/QQA.US?from=D&fmt=json&api_token=" + KEY,
                     "https://cdn.cboe.com/api/global/us_indices/daily_prices/VIX_History.csv"]
    assert capsys.readouterr().out == ""                                                   # nothing is printed by the readers


def test_s1_a_vendor_that_fails_leaves_no_address_and_no_key_anywhere(monkeypatch, capsys):
    monkeypatch.setenv("EODHD_API_KEY", KEY)

    def down(req, _timeout):
        raise OSError("could not reach %s" % req.full_url)                                 # the address, key included, in the error's own words
    got = go(RISE, sources=ep.recovery_sources(opener=down), send=True)
    said = capsys.readouterr().out
    cells = json.dumps({name: tab.values for name, tab in got["book"].tabs.items()}, default=str) + json.dumps(got["mail"], default=str)
    for where in (said, cells):
        assert KEY not in where and "eodhd.com" not in where and "api_token" not in where
    assert got["page"]["Action"] == "CHECK" and got["page"]["Why"].endswith(NONE)
    recs = evidence(got["book"])
    assert recs[0]["Accepted"] == "no" and recs[0]["Readings"] == "primary_quote yahoo=110.0"   # the quote alone: one channel is not two


# ---------------------------------------------------------------- V1
ROOT = Path(__file__).resolve().parents[1]


def test_v1_version_workflows_and_pins():
    import yaml
    assert ep.__version__ == "1.17.0" and xr.__version__ == "1.0.0" and xr.RULE == "recovery 1.0.0"
    assert "1.17.0 (2026-12-23): A MISSING LAST CLOSE IS READ A SECOND TIME, AS EVIDENCE BESIDE A ROW THAT STAYS CHECK" in (ep.__doc__ or "")
    assert '("exit_plan", "1.17.0", "exit plan")' in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    word = "${{ vars.TFB_EXIT_RECOVERY || 'observe' }}"
    xp = yaml.safe_load((ROOT / ".github/workflows/exit_plan.yml").read_text(encoding="utf-8"))
    envs = [s.get("env") or {} for job in xp["jobs"].values() for s in job["steps"]]
    assert [e["TFB_EXIT_RECOVERY"] for e in envs if "TFB_EXIT_RECOVERY" in e] == [word]
    assert [e["EODHD_API_KEY"] for e in envs if "EODHD_API_KEY" in e] == ["${{ secrets.EODHD_API_KEY }}"]      # by name, in the one step that runs the page
    tp = (ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8")
    assert "TFB_EXIT_RECOVERY: " + word in tp and " TFB_EXIT_PLAN TFB_EXIT_RECOVERY TFB_EXIT_SJ_SECTOR " in tp      # the receipt records the mode
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_exit_recovery.py" in ci and "tests/test_exit_plan_v1170_recovery.py" in ci and "VERSION 1.1.234" in ci


def test_v1_the_mode_and_its_default(monkeypatch):
    for word, want in ((None, "observe"), ("", "observe"), ("observe", "observe"), ("ON", "on"), (" on ", "on"), ("off", "off"), ("OFF", "off"),
                       ("yes", "observe"), ("enforce", "observe"), ("1", "observe")):
        if word is None:
            monkeypatch.delenv("TFB_EXIT_RECOVERY", raising=False)
        else:
            monkeypatch.setenv("TFB_EXIT_RECOVERY", word)
        assert ep.recovery_mode() == want                                                  # nothing but the word `on` writes


# ---------------------------------------------------------------- T1, T2
def test_t1_a_what_if_never_waits_and_never_tries_again(monkeypatch):
    waits = []
    monkeypatch.setattr(ep, "_SLEEP", lambda sec: waits.append((sec, "what-if" if ep._QUIET[0] else "pass")))
    inner = E.serve(QQA=primary(RISE))

    def first_host_down(req, timeout):
        if ep.YAHOO_HOSTS[0] in req.full_url:
            raise OSError("down")
        return inner(req, timeout)
    got = go(RISE, opener=first_host_down)                                                 # the pass waits a second after the host that failed
    assert evidence(got["book"])[1]["Agreement"] == "same" and len(results_of(got["book"])[0]) == 2
    assert waits and {where for _sec, where in waits} == {"pass"}                          # the pass waits after a host that failed; none of its three what-ifs does
    off = []
    monkeypatch.setattr(ep, "_SLEEP", lambda sec: off.append(sec))
    monkeypatch.setenv("TFB_EXIT_RECOVERY", "off")
    go(RISE, opener=first_host_down)
    assert [sec for sec, _where in waits] == off                                           # and the pass waits exactly as a run without the recovery does
    monkeypatch.setenv("TFB_EXIT_RECOVERY", "on")
    monkeypatch.setattr(ep, "_SLEEP", lambda sec: waits.append((sec, "what-if" if ep._QUIET[0] else "pass")))
    del waits[:]
    real = ep.run

    def a_read_is_gone(dry, send, **kw):
        if kw.get("collect") is not None and kw["opener"].patches:                         # a what-if with a close put in: the plan tab's read is not there
            for key in [key for key in kw["book"]._log["reads"] if key[0] == "_Daily_Plan"]:
                del kw["book"]._log["reads"][key]
        return real(dry, send, **kw)
    monkeypatch.setattr(ep, "run", a_read_is_gone)
    got = go(RISE)
    assert evidence(got["book"])[1]["Agreement"] == "indeterminate" and results_of(got["book"])[0] == [None, None]
    assert waits == [] and got["page"]["Action"] == "CHECK"                                # refused at once: no retry, no wait of 20 seconds


def stepping(by):
    at = [-by]

    def clock():
        at[0] += by
        return at[0]
    return clock


def test_t2_past_the_time_budget_nothing_more_is_asked_or_run(monkeypatch):
    assert ep.RECOVERY_BUDGET_S == 90.0
    asked = []
    src = second(RISE)
    counted = {name: (lambda sym, _f=fn, _n=name: (asked.append(_n), _f(sym))[1]) for name, fn in src.items()}
    monkeypatch.setattr(ep, "_CLOCK", stepping(50.0))                                      # 0: the budget starts; 50: the first what-if; 100: past it
    got = go(RISE, sources=counted)
    assert asked == [] and got["page"]["Why"].endswith(NONE) and evidence(got["book"])[0]["Readings"] == "primary_quote yahoo=110.0"
    monkeypatch.setattr(ep, "_CLOCK", stepping(20.0))                                      # 20: the first what-if; 40, 60: the two records; 80: one reading; 100: past it
    got = go(RISE, sources=counted)
    assert asked == ["actions", "daily"] and evidence(got["book"])[0]["Accepted"] == "yes"
    done = results_of(got["book"])[0]
    assert done[0] is not None and done[1] is None and evidence(got["book"])[1]["Agreement"] == "indeterminate"
    assert got["page"]["Why"].endswith("The calculation could not be completed for every tested reading." + WAIT)
