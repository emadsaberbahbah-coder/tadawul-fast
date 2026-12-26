"""Offline regression cases for #1364 at 0ee57970.
Producer attempts, publication ordering and first seal. The frozen registry lives in tmp_path.

Run with python -m pytest -q from the repository root, passing this file.
All symbols and data are synthetic. No live workbook, store or broker is used.
"""
import datetime as dt
import json
import pytest
from scripts import today_action_plan as tap, plan_publication as pp, run_calendar_sync as sync, decision_receipt as dr
from tests import test_calendar_request_outcomes as C, test_decision_receipt as D, test_selection_evidence as S
from tests.test_daily_plan import _env, Sheet  # noqa: F401


def cal(b, mp, path, when, run_id, date='2026-12-24', refuse=False, rec=True, malformed=False):
    env = {'TFB_CALENDAR_ENABLED': '1', 'TFB_PLAN_PUBLICATION': 'on', 'GITHUB_RUN_ID': str(run_id), pp.PROOF: str(path / ('proof' + str(run_id) + '.json'))}
    with mp.context() as m:
        for k, v in env.items():
            m.setenv(k, v)

        class Dt(dt.datetime):

            @classmethod
            def now(cls, tz=None):
                return when.astimezone(tz)
        m.setattr(sync._dt, 'datetime', Dt)
        m.setattr(sync, '_open_book', lambda: b)
        m.setattr(sync, '_PAGE_WAIT_S', 0)
        raw = C.served({'QQA.US': date, 'QQB.US': '2026-12-28'}) if not malformed else C.earnings({'type': 'Earnings', 'earnings': [{'code': 'QQA.US', 'report_date': 'malformed'}]})
        C.provider(m, raw, today=when.date())
        if refuse:

            def refused(**kw):
                raise RuntimeError('quota')
            m.setattr(b.tabs['Calendar_Events'], 'update', refused)
        code = sync.main(['--write'])
    if code == 0 and rec:
        assert pp.main(['--producer', 'calendar_sync'], book=b, env=env, now=when + dt.timedelta(seconds=3)) == 0
    return code


def fresh(m, tmp_path):
    S.one_seat(m)
    b = S.tabs(qual=S.both(80, 60), cal=[list(sync.HEADERS)], run_of=False, My_Portfolio=Sheet([['Symbol'], ['QQH.US']]))
    assert cal(b, m, tmp_path, S.utc('05:15'), 1) == 0
    return b


def current(b):
    old = pp.read_producer(b.tabs[S.RUN_TAB].values, 'calendar_sync')
    return pp.harvest_fault(dict(old, begun=pp.read_attempt(b.tabs[pp.ATTEMPT_TAB].values)), pp.page_sha(b.tabs['Calendar_Events'].values, 'calendar_sync'), S.utc('11:00'), 'Top_10_Investments')


@pytest.mark.parametrize('malformed,refuse,late', [(False, True, False), (True, True, False), (True, False, False), (False, False, False), (False, True, True)])
def test_after_cut(monkeypatch, tmp_path, malformed, refuse, late):
    m = monkeypatch
    import os
    b = fresh(m, tmp_path)
    m.setenv('TFB_PLAN_PUBLICATION', 'on')
    frozen = D.frozen_root(tmp_path / 'reg')
    r = json.loads((frozen / dr.REGISTRY).read_text())
    r['settings']['daily_plan'] = pp.settings(os.environ)
    r['settings']['calendar_sync'] = pp.read_producer(b.tabs[S.RUN_TAB].values, 'calendar_sync')['settings']
    r['starts']['first_session'] = '2026-11-10'
    (frozen / dr.REGISTRY).write_text(json.dumps(r))
    m.setattr(dr, 'REGISTRY', str(frozen / dr.REGISTRY))
    assert S.run(b, monkeypatch=m) == 0
    assert S.kinds(b) == S.KEPT_A
    cut = S.record(b)['cut']
    if not late:
        assert cal(b, m, tmp_path, S.utc('09:15'), 2, '2026-11-12', refuse=refuse, malformed=malformed) == (3 if refuse else 0)
    if refuse and not late:
        assert current(b)
    assert S.run(b, now=S.utc('11:00'), monkeypatch=m) == 0
    assert S.record(b)['cut'] == cut
    f = tmp_path / 'run.json'
    m.setenv('TFB_RECEIPT_OUT', str(f))
    b.tabs[pp.producer_tab('exit_plan')] = Sheet(pp.producer_record('exit_plan', {'TFB_EXIT_A': '1'}, D.ROOT, S.utc('10:45'), D.EXIT_PAGE))
    tap.leave_receipt(D.run()['d'], b.tabs['_Daily_Plan'].values, S.utc('11:04'), b, dict(D.CAPTURE, as_of=S.utc('10:35').isoformat()), D.EXIT_PAGE)
    if late:
        assert cal(b, m, tmp_path, S.utc('11:04') + dt.timedelta(seconds=30), 2, '2026-11-12', refuse=True) == 3
    store = D.Store(now=S.utc('11:05'))
    assert dr.main(['--input', str(f)], now=S.utc('11:05'), store=store, book=b, env=dict(D.ENV, TFB_RECEIPT_WRITE='on')) == 0
    result = dr.decision_of(store.data, '2026-11-10', False)
    assert result['class'] == 'of record'
    assert result['sources']['primary']['day'] == ('technical' if malformed or refuse else 'NO BUY')


def test_same_digest(monkeypatch, tmp_path):
    b = fresh(monkeypatch, tmp_path)
    assert cal(b, monkeypatch, tmp_path, S.utc('05:15') + dt.timedelta(seconds=20), 2) == 0
    assert S.run(b, monkeypatch=monkeypatch) == 0
    assert not current(b)
    assert S.kinds(b) == S.KEPT_A


def test_same_second(monkeypatch, tmp_path):
    b = fresh(monkeypatch, tmp_path)
    assert cal(b, monkeypatch, tmp_path, S.utc('05:15') + dt.timedelta(seconds=3.9), 2, '2026-11-12', refuse=True) == 3
    assert S.run(b, monkeypatch=monkeypatch) == 0
    assert current(b)
    assert 'PICK' not in S.kinds(b).values()


def test_interleaved(monkeypatch, tmp_path):
    b = fresh(monkeypatch, tmp_path)
    assert cal(b, monkeypatch, tmp_path, S.utc('05:18'), 2, '2026-12-24', rec=False) == 0
    assert cal(b, monkeypatch, tmp_path, S.utc('05:19'), 3, '2026-11-12', refuse=True) == 3
    env = {'TFB_PLAN_PUBLICATION': 'on', 'GITHUB_RUN_ID': '2', pp.PROOF: str(tmp_path / 'proof2.json')}
    pp.main(['--producer', 'calendar_sync'], book=b, env=env, now=S.utc('05:20'))
    assert S.run(b, monkeypatch=monkeypatch) == 0
    assert current(b)
    assert 'PICK' not in S.kinds(b).values()


@pytest.mark.parametrize('refuse', [True, False])
def test_rebound(monkeypatch, tmp_path, refuse):
    from tests import test_daily_plan_v1310_rebound as RB
    from scripts import daily_plan as dp
    m = monkeypatch
    S.one_seat(m)
    RB.on(m)
    m.setenv('TFB_PLAN_STATE', 'enforce')
    m.setenv('TFB_PLAN_PUBLICATION', 'on')
    b = S.tabs(qual=S.both(80, 60)[:1], cal=[list(sync.HEADERS)], run_of=False, My_Portfolio=Sheet([['Symbol'], ['QQH.US']]))
    b.tabs['Global_Markets'].values.append(S.src('FALA.US', '30', '45', '35', 'Technology'))
    reb = RB.page(rows=RB.ROWS[:1])
    b.tabs['Rebound_Watch'] = Sheet(reb)
    b.tabs[pp.producer_tab('rebound_watch')] = Sheet(pp.producer_record('rebound_watch', {'TFB_REBOUND_A': '1'}, D.ROOT, S.utc('06:00'), reb))
    assert cal(b, m, tmp_path, S.utc('05:15'), 1, '2026-11-12') == 0
    import os
    m.setenv('TFB_PLAN_PUBLICATION', 'on')
    frozen = D.frozen_root(tmp_path / 'reg')
    r = json.loads((frozen / dr.REGISTRY).read_text())
    r['settings']['daily_plan'] = pp.settings(os.environ)
    r['settings']['calendar_sync'] = pp.read_producer(b.tabs[S.RUN_TAB].values, 'calendar_sync')['settings']
    r['starts']['first_session'] = '2026-11-10'
    (frozen / dr.REGISTRY).write_text(json.dumps(r))
    m.setattr(dr, 'REGISTRY', str(frozen / dr.REGISTRY))
    assert cal(b, m, tmp_path, S.utc('06:15'), 2, '2026-12-24', refuse=refuse) == (3 if refuse else 0)
    assert dp.run_once(False, book=b, now=S.NOW, regime=RB.FALLING)[0] == 0
    assert dp.run_once(False, book=b, now=S.utc('11:00'), regime=RB.FALLING)[0] == 0
    f = tmp_path / 'run.json'
    m.setenv('TFB_RECEIPT_OUT', str(f))
    b.tabs[pp.producer_tab('exit_plan')] = Sheet(pp.producer_record('exit_plan', {'TFB_EXIT_A': '1'}, D.ROOT, S.utc('10:45'), D.EXIT_PAGE))
    tap.leave_receipt(D.run()['d'], b.tabs['_Daily_Plan'].values, S.utc('11:04'), b, dict(D.CAPTURE, as_of=S.utc('10:35').isoformat()), D.EXIT_PAGE)
    store = D.Store(now=S.utc('11:05'))
    assert dr.main(['--input', str(f)], now=S.utc('11:05'), store=store, book=b, env=dict(D.ENV, TFB_RECEIPT_WRITE='on')) == 0
    result = dr.decision_of(store.data, '2026-11-10', False)
    if refuse:
        assert result['sources']['primary']['day'] == 'technical'
        assert result['sources']['rebound_list']['day'] == 'technical'
    else:
        assert result['sources']['primary']['day'] == 'BUY'
        assert result['sources']['rebound_list']['day'] == 'NO BUY'
