"""Offline regression checks of the last calendar read on #1364 b30e26fd."""
import datetime as dt
import json
import os

import pytest
from scripts import today_action_plan as tap, plan_publication as pp, decision_receipt as dr
from tests import test_attempt_review_0ee57970 as V, test_decision_receipt as D, test_selection_evidence as S
from tests.test_calendar_attempts import bench, step, sealed  # noqa: F401
from tests.test_daily_plan import _env, Sheet  # noqa: F401


def start(m, path):
    b = V.fresh(m, path)
    m.setenv('TFB_PLAN_PUBLICATION', 'on')
    root = D.frozen_root(path / 'reg')
    r = json.loads((root / dr.REGISTRY).read_text())
    r['settings']['daily_plan'] = pp.settings(os.environ)
    r['settings']['calendar_sync'] = pp.read_producer(b.tabs[S.RUN_TAB].values, 'calendar_sync')['settings']
    r['starts']['first_session'] = '2026-11-10'
    (root / dr.REGISTRY).write_text(json.dumps(r))
    m.setattr(dr, 'REGISTRY', str(root / dr.REGISTRY))
    assert S.run(b, monkeypatch=m) == 0 and S.kinds(b) == S.KEPT_A
    assert S.run(b, now=S.utc('11:00'), monkeypatch=m) == 0
    f = path / 'run.json'
    m.setenv('TFB_RECEIPT_OUT', str(f))
    b.tabs[pp.producer_tab('exit_plan')] = Sheet(pp.producer_record('exit_plan', {'TFB_EXIT_A': '1'}, D.ROOT, S.utc('10:45'), D.EXIT_PAGE))
    tap.leave_receipt(D.run()['d'], b.tabs['_Daily_Plan'].values, S.utc('11:04'), b, dict(D.CAPTURE, as_of=S.utc('10:35').isoformat()), D.EXIT_PAGE)
    return b, f, r


@pytest.mark.parametrize('when', ['before', 'during'])
@pytest.mark.parametrize('change', ['none', 'settings', 'files', 'near'])
def test_final_read(monkeypatch, tmp_path, when, change):
    m = monkeypatch
    b, f, reg = start(m, tmp_path)
    store = D.Store(now=S.utc('11:05'))
    real_add = store.add

    def publish(t):
        assert V.cal(b, m, tmp_path, t, 2, '2026-11-12' if change == 'near' else '2026-12-24') == 0
        src = pp.read_producer(b.tabs[S.RUN_TAB].values, 'calendar_sync')
        if change == 'settings':
            src['settings']['TFB_CAL_DIVIDENDS'] = 'off'
        if change == 'files':
            src['files']['scripts/run_calendar_sync.py'] = 'a' * 64
        raw = json.dumps(src, sort_keys=True)
        b.tabs[S.RUN_TAB] = Sheet([['Producer run', 'calendar_sync', dr.digest(raw)], [raw]])
        assert bool(dr.calendar_fault(src, reg)) == (change in ('files', 'settings'))

    if when == 'before':
        publish(S.utc('11:04'))
    else:
        class Clock(dt.datetime):
            @classmethod
            def now(cls, tz=None):
                return store.now.astimezone(tz)
        m.setattr(dr._dt, 'datetime', Clock)

        def add(row, job):
            out = real_add(row, job)
            if row['row_kind'] == 'body':
                publish(store.now)
                store.now += dt.timedelta(seconds=4)
            return out
        m.setattr(store, 'add', add)
    assert dr.main(['--input', str(f)], now=None if when == 'during' else store.now,
                   store=store, book=b, env=dict(D.ENV, TFB_RECEIPT_WRITE='on')) == 0
    day = dr.decision_of(store.data, '2026-11-10', False)
    got = day and day['sources']['primary']['day']
    assert (got == 'BUY') == (change == 'none'), got


@pytest.mark.parametrize('timing', ['cut', 'look', 'handoff'])
def test_later_dividend(monkeypatch, tmp_path, timing):
    from tests import test_dividend_evidence as div
    m = monkeypatch
    b = V.fresh(m, tmp_path)
    updated = Sheet([div.DIV, [{'Symbol': 'QQA.US', 'Ex-Div Date': '2026-11-12', 'Days To ExDiv': 2,
                               'Amount': 8.0, 'Currency': 'USD'}.get(c, '') for c in div.DIV]])
    if timing == 'cut':
        b.tabs['Dividend_Events'] = updated
    assert S.run(b, monkeypatch=m) == 0
    if timing == 'look':
        b.tabs['Dividend_Events'] = updated
    assert S.run(b, now=S.utc('11:00'), monkeypatch=m) == 0
    if timing == 'handoff':
        b.tabs['Dividend_Events'] = updated
    store = D.Store(now=S.utc('11:05'))
    assert S.receipt_step(b, store, S.utc('11:05'), tmp_path) == 0
    day = dr.decision_of(S.stored(store), '2026-11-10', True)
    assert day and day['sources']['primary']['day'] == 'technical'


@pytest.mark.parametrize('mark', ['intact', 'missing', 'empty', 'malformed', 'old page', 'whole'])
def test_before_seats(monkeypatch, tmp_path, mark):
    """One rebound seat. Missing publication proof or a stale page at the cut must never free it."""
    refuse = mark not in ('old page', 'whole')
    from tests import test_daily_plan_v1310_rebound as RB
    from scripts import daily_plan as dp
    m = monkeypatch
    S.one_seat(m)
    RB.on(m)
    m.setenv('TFB_PLAN_STATE', 'enforce')
    m.setenv('TFB_PLAN_PUBLICATION', 'on')
    b = S.tabs(qual=S.both(80, 60)[:1], cal=[list(V.sync.HEADERS)], run_of=False, My_Portfolio=Sheet([['Symbol'], ['QQH.US']]))
    b.tabs['Global_Markets'].values.append(S.src('FALA.US', '30', '45', '35', 'Technology'))
    reb = RB.page(rows=RB.ROWS[:1])
    b.tabs['Rebound_Watch'] = Sheet(reb)
    b.tabs[pp.producer_tab('rebound_watch')] = Sheet(pp.producer_record('rebound_watch', {'TFB_REBOUND_A': '1'}, D.ROOT, S.utc('06:00'), reb))
    assert V.cal(b, m, tmp_path, S.utc('05:15'), 1, '2026-11-12') == 0
    old = b.tabs["Calendar_Events"].values.copy()
    m.setenv('TFB_PLAN_PUBLICATION', 'on')
    frozen = D.frozen_root(tmp_path / 'reg')
    r = json.loads((frozen / dr.REGISTRY).read_text())
    r['settings']['daily_plan'] = pp.settings(os.environ)
    r['settings']['calendar_sync'] = pp.read_producer(b.tabs[S.RUN_TAB].values, 'calendar_sync')['settings']
    r['starts']['first_session'] = '2026-11-10'
    (frozen / dr.REGISTRY).write_text(json.dumps(r))
    m.setattr(dr, 'REGISTRY', str(frozen / dr.REGISTRY))
    assert V.cal(b, m, tmp_path, S.utc('06:15'), 2, '2026-12-24', refuse=refuse) == (3 if refuse else 0)
    if mark == 'missing':
        del b.tabs[pp.ATTEMPT_TAB]
    if mark in ('empty', 'malformed'):
        b.tabs[pp.ATTEMPT_TAB] = Sheet([] if mark == 'empty' else [['bad']])
    if mark == 'old page':
        b.tabs['Calendar_Events'] = Sheet(old)
    assert dp.run_once(False, book=b, now=S.NOW, regime=RB.FALLING)[0] == 0
    assert dp.run_once(False, book=b, now=S.utc('11:00'), regime=RB.FALLING)[0] == 0
    f = tmp_path / 'run.json'
    m.setenv('TFB_RECEIPT_OUT', str(f))
    b.tabs[pp.producer_tab('exit_plan')] = Sheet(pp.producer_record('exit_plan', {'TFB_EXIT_A': '1'}, D.ROOT, S.utc('10:45'), D.EXIT_PAGE))
    tap.leave_receipt(D.run()['d'], b.tabs['_Daily_Plan'].values, S.utc('11:04'), b, dict(D.CAPTURE, as_of=S.utc('10:35').isoformat()), D.EXIT_PAGE)
    store = D.Store(now=S.utc('11:05'))
    assert dr.main(['--input', str(f)], now=S.utc('11:05'), store=store, book=b, env=dict(D.ENV, TFB_RECEIPT_WRITE='on')) == 0
    result = dr.decision_of(store.data, '2026-11-10', False)
    if mark != "whole":
        assert result['sources']['primary']['day'] == 'technical'
        assert result['sources']['rebound_list']['day'] == 'technical'
    else:
        assert result['sources']['primary']['day'] == 'BUY'
        assert result['sources']['rebound_list']['day'] == 'NO BUY'


DAY = '2026-11-10'


@pytest.mark.parametrize('failed', ['none', 'before_look', 'after_look'])
def test_prior_buy_still_withdraws(bench, monkeypatch, tmp_path, failed):
    b = bench
    decision, store = sealed(b, monkeypatch, tmp_path)
    assert decision == 'BUY'
    if failed == 'before_look':
        assert step(monkeypatch, tmp_path, '11:51', 2, refuse=True) == 3
    b.tabs['Global_Markets'] = Sheet([S.HEAD] + [[('40' if c == '50' and r[0] == 'QQA.US' else c.replace('2026-11-10 06:30:00', '2026-11-10 11:55:00') if r[0] == 'QQA.US' else c) for c in r] for r in S.SOURCES[1:]])
    assert S.run(b, now=S.utc('12:00'), monkeypatch=monkeypatch) == 0
    assert S.ledger(b, DAY)[0]['Status'] == 'INVALIDATED'
    if failed == 'after_look':
        assert step(monkeypatch, tmp_path, '12:02', 2, refuse=True) == 3
    assert S.receipt_step(b, store, S.utc('12:05'), tmp_path) == 0
    assert list(dr.withdrawals_of(S.stored(store), DAY, True)) == [('primary', 'QQA.US')]
    assert list(S.proved_of_tab(b)['sources']['primary']['withdrawn']) == ['QQA.US']


@pytest.mark.parametrize('change', ['none', 'failed', 'near', 'malformed'])
def test_first_proof(bench, monkeypatch, tmp_path, change):
    b, store = bench, D.Store()
    real = store.add

    def stop_before_proof(row, job):
        if row['row_kind'] == 'proof':
            raise ConnectionError('before proof')
        return real(row, job)

    assert S.run(b, now=S.utc('11:00'), monkeypatch=monkeypatch) == 0
    with monkeypatch.context() as m:
        m.setattr(store, 'add', stop_before_proof)
        assert S.receipt_step(b, store, S.utc('11:05'), tmp_path) == 1
    assert store.kinds() == ['body', 'seal']
    assert dr.decision_of(S.stored(store), DAY, True) is None
    assert S.run(b, now=S.utc('12:00'), monkeypatch=monkeypatch) == 0
    if change != 'none':
        assert step(monkeypatch, tmp_path, '12:02', 2, '2026-11-12' if change == 'near' else '2026-12-24',
                    refuse=change == 'failed', malformed=change == 'malformed') == (3 if change == 'failed' else 0)
    assert S.receipt_step(b, store, S.utc('12:05'), tmp_path) == 0
    doc = dr.decision_of(S.stored(store), DAY, True)
    active = bool(doc and doc['sources']['primary']['day'] == 'BUY' and not dr.withdrawals_of(S.stored(store), DAY, True))
    assert active == (change == 'none')
