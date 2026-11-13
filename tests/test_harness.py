"""Exercise the standalone notebooks without a Databricks/PySpark dependency."""
import ast
import contextlib
import datetime as dt
import io
import json
import math
from pathlib import Path
import statistics
import types
import unittest

ROOT = Path(__file__).resolve().parents[1]


def notebook_functions(filename, **namespace):
    tree = ast.parse((ROOT / filename).read_text())
    functions = ast.Module(body=[n for n in tree.body if isinstance(n, ast.FunctionDef)], type_ignores=[])
    exec(compile(functions, filename, 'exec'), namespace)
    return namespace


class Clock:
    def __init__(self):
        self.now = 1000.0

    def time(self):
        return self.now

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


class Response:
    def __init__(self, state=None, code=200, error=None, statement_id='statement-1'):
        self.status_code = code
        self.payload = {'statement_id': statement_id, 'status': {'state': state},
                        'manifest': {'total_row_count': 3}}
        if error:
            self.payload['status']['error'] = error
            self.payload.update(error)
        self.text = json.dumps(self.payload)

    def json(self):
        return self.payload


class Session:
    """The external API boundary only; the notebook controls all deadlines and decisions."""
    def __init__(self, clock, initial, polls=(), cancel=None, submit_seconds=0):
        self.clock, self.initial, self.polls = clock, initial, list(polls)
        self.cancel = cancel or Response('CANCELED')
        self.submit_seconds = submit_seconds
        self.submissions, self.cancellations, self.timeouts = 0, 0, []

    def post(self, url, json=None, timeout=None):
        self.timeouts.append(timeout)
        if url.endswith('/cancel'):
            self.cancellations += 1
            if isinstance(self.cancel, Exception):
                raise self.cancel
            return self.cancel
        self.submissions += 1
        self.clock.sleep(self.submit_seconds)
        if isinstance(self.initial, Exception):
            raise self.initial
        return self.initial

    def get(self, url, timeout=None):
        self.timeouts.append(timeout)
        response = self.polls.pop(0) if self.polls else Response('RUNNING')
        if isinstance(response, Exception):
            raise response
        return response


class DeadlineTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.ns = notebook_functions('poc_run_test.py', time=self.clock, HOST='https://example.invalid',
                                     TIMEOUT_SECONDS=30, CLEANUP_SECONDS=5, POLL_SECONDS=1,
                                     statistics=statistics, re=__import__('re'))

    def run_query(self, session):
        return self.ns['run_sql'](session, 'warehouse', 'SELECT 1')

    def test_running_at_deadline_is_timeout_even_if_cleanup_sees_success(self):
        session = Session(self.clock, Response('RUNNING'), cancel=Response('SUCCEEDED'))
        result = self.run_query(session)
        self.assertEqual(result.get('client_outcome'), 'TIMED_OUT')
        self.assertEqual(result.get('state'), 'RUNNING')
        self.assertEqual(result.get('final_state'), 'SUCCEEDED')
        self.assertFalse(result.get('cancel_confirmed'))
        self.assertEqual(result['t1'] - result['t0'], 30)
        self.assertEqual(session.submissions, 1)
        self.assertEqual(session.cancellations, 1)

    def test_pending_deadline_cancel_confirmation(self):
        session = Session(self.clock, Response('PENDING'), [Response('PENDING')] * 40,
                          cancel=Response('CANCELED'))
        result = self.run_query(session)
        self.assertEqual(result.get('client_outcome'), 'TIMED_OUT')
        self.assertEqual(result.get('final_state'), 'CANCELED')
        self.assertTrue(result.get('cancel_confirmed'))

    def test_cancel_http_200_without_terminal_state_is_unconfirmed(self):
        session = Session(self.clock, Response('RUNNING'), cancel=Response())
        result = self.run_query(session)
        self.assertEqual(result.get('client_outcome'), 'TIMED_OUT')
        self.assertFalse(result.get('cancel_confirmed'))
        self.assertTrue(result.get('cleanup_error'))
        self.assertLessEqual(self.clock.now, 1035)

    def test_fast_success(self):
        result = self.run_query(Session(self.clock, Response('SUCCEEDED'), submit_seconds=2))
        self.assertEqual(result.get('client_outcome'), 'ANSWERED')
        self.assertEqual(result['rows_returned'], 3)
        self.assertEqual(result['t1'] - result['t0'], 2)

    def test_poll_success_before_deadline(self):
        result = self.run_query(Session(self.clock, Response('PENDING'), [Response('RUNNING'), Response('SUCCEEDED')]))
        self.assertEqual(result.get('client_outcome'), 'ANSWERED')
        self.assertEqual(result.get('initial_state'), 'PENDING')
        self.assertEqual(result.get('final_state'), 'SUCCEEDED')

    def test_late_synchronous_success_cannot_be_application_success(self):
        result = self.run_query(Session(self.clock, Response('SUCCEEDED'), submit_seconds=30.04))
        self.assertEqual(result.get('client_outcome'), 'TIMED_OUT')
        self.assertEqual(result['t1'] - result['t0'], 30)
        self.assertEqual(result.get('final_state'), 'SUCCEEDED')

    def test_late_response_does_not_get_logged_as_cancellation_time(self):
        result = self.run_query(Session(self.clock, Response('SUCCEEDED'), submit_seconds=40))
        self.assertEqual(result['client_outcome'], 'TIMED_OUT')
        self.assertEqual(result['cleanup_seconds'], 0)
        self.assertEqual(result.get('response_overrun_seconds'), 10)
        self.assertFalse(result['cancel_requested'])

    def test_five_second_deadline_gets_an_id_before_the_deadline(self):
        self.ns['TIMEOUT_SECONDS'] = 5
        clock = self.clock
        class APIWaitSession(Session):
            def post(self, url, json=None, timeout=None):
                if json is not None:
                    wait = int(json['wait_timeout'][:-1])
                    # The server waits as requested. If the entire socket budget is used,
                    # its response (and statement ID) cannot reach the client in time.
                    if wait >= timeout:
                        clock.sleep(timeout)
                        raise TimeoutError('submission response missed the client deadline')
                    clock.sleep(wait)
                return super().post(url, json=json, timeout=timeout)
        result = self.run_query(APIWaitSession(clock, Response('PENDING')))
        self.assertEqual(result['client_outcome'], 'TIMED_OUT')
        self.assertEqual(result['statement_id'], 'statement-1')
        self.assertTrue(result['cancel_requested'])
        self.assertTrue(result['cancel_confirmed'])

    def test_server_timeout_preserves_full_error_and_code(self):
        result = self.run_query(Session(self.clock, Response('FAILED', error={
            'error_code': 'QUERY_TIMEOUT', 'message': 'Timeout expired'})))
        self.assertEqual(result.get('client_outcome'), 'TIMED_OUT')
        self.assertEqual(result.get('error_code'), 'QUERY_TIMEOUT')
        self.assertEqual(result['error'], 'Timeout expired')

    def test_connection_reset_is_error_and_never_resubmitted(self):
        session = Session(self.clock, ConnectionResetError('Connection reset by peer'))
        result = self.run_query(session)
        self.assertEqual(result.get('client_outcome'), 'ERROR')
        self.assertIn('Connection reset by peer', result['error'])
        self.assertEqual(session.submissions, 1)
        self.assertTrue(result.get('cleanup_error'))  # submission may have reached the server

    def test_http_failure_is_error_with_http_status(self):
        result = self.run_query(Session(self.clock, Response(code=429, error={
            'error_code': 'REQUEST_LIMIT_EXCEEDED', 'message': 'Too many requests'})))
        self.assertEqual(result.get('client_outcome'), 'ERROR')
        self.assertEqual(result.get('http_status'), 429)
        self.assertEqual(result.get('error_code'), 'REQUEST_LIMIT_EXCEEDED')

    def test_poll_failure_cleans_up_known_statement(self):
        session = Session(self.clock, Response('RUNNING'), [ConnectionResetError('reset')])
        result = self.run_query(session)
        self.assertEqual(result.get('client_outcome'), 'ERROR')
        self.assertEqual(session.cancellations, 1)
        self.assertEqual(result.get('final_state'), 'CANCELED')

    def test_failed_cancel_and_failed_followup_remain_visible(self):
        session = Session(self.clock, Response('RUNNING'),
                          [Response('RUNNING')] * 30 + [Response(code=404)],
                          cancel=ConnectionResetError('cancel reset'))
        result = self.run_query(session)
        self.assertEqual(result.get('client_outcome'), 'TIMED_OUT')
        self.assertFalse(result.get('cancel_confirmed'))
        self.assertIn('cancel reset', result.get('cleanup_error', ''))




class SummaryAndSchemaTests(unittest.TestCase):
    def setUp(self):
        self.ns = notebook_functions('poc_run_test.py', statistics=statistics)

    def test_legacy_nonterminal_responses_are_unknown_not_errors(self):
        rows = []
        for state in ['RUNNING', 'PENDING']:
            row = [None] * 25
            row[17], row[23] = state, 30.04
            rows.append(row)
        result = self.ns['summarize'](rows)
        self.assertEqual((result['answered'], result['timed_out'], result['errors'], result['unknown']), (0, 0, 0, 2))

    def test_legacy_late_success_is_not_reconstructed_as_answered(self):
        row = [None] * 25
        row[17], row[23], row[9] = 'SUCCEEDED', 31, 30
        self.assertEqual(self.ns['summarize']([row])['unknown'], 1)

    def test_final_success_does_not_override_explicit_client_timeout(self):
        row = [None] * 35
        row[17], row[23], row[25], row[27] = 'RUNNING', 30.0, 'TIMED_OUT', 'SUCCEEDED'
        result = self.ns['summarize']([row])
        self.assertEqual((result['answered'], result['timed_out'], result['errors']), (0, 1, 0))
        self.assertIsNone(result['median_s'])

    def test_schema_upgrade_only_adds_diagnostic_columns(self):
        fields = [types.SimpleNamespace(name='core_' + str(i)) for i in range(25)]
        fields.append(types.SimpleNamespace(name='client_outcome', dataType=types.SimpleNamespace(simpleString=lambda: 'string')))
        have = list(fields[:25])
        calls = []
        spark = types.SimpleNamespace(table=lambda name: types.SimpleNamespace(schema=types.SimpleNamespace(fields=have)),
                                      sql=lambda query: calls.append(query))
        self.ns.update(spark=spark, LOG_TABLE='cat.schema.log', LOG_SCHEMA=types.SimpleNamespace(fields=fields))
        self.assertEqual(self.ns['ensure_log_schema'](), 1)
        self.assertEqual(calls, ['ALTER TABLE `cat`.`schema`.`log` ADD COLUMNS (`client_outcome` STRING)'])
        have.append(fields[-1])
        self.assertEqual(self.ns['ensure_log_schema'](), 0)
        self.assertEqual(len(calls), 1)

    def test_incompatible_schema_never_gets_altered(self):
        calls = []
        self.ns.update(spark=types.SimpleNamespace(table=lambda name: types.SimpleNamespace(schema=types.SimpleNamespace(fields=[])),
                                                   sql=lambda query: calls.append(query)),
                       LOG_TABLE='cat.schema.log', LOG_SCHEMA=types.SimpleNamespace(fields=[types.SimpleNamespace(name='run_id')]))
        with self.assertRaises(ValueError):
            self.ns['ensure_log_schema']()
        self.assertEqual(calls, [])


class ResultsCompatibilityTests(unittest.TestCase):
    def test_legacy_terminal_server_states_remain_confirmed(self):
        import sqlite3
        ns = notebook_functions('poc_results.py')
        self.assertTrue(callable(ns.get('observed_final_state_sql')), 'use known legacy terminal states when final_state is absent')
        db = sqlite3.connect(':memory:')
        db.execute('CREATE TABLE log (state TEXT, final_state TEXT)')
        db.executemany('INSERT INTO log VALUES (?,?)', [('CANCELED', None), ('FAILED', None),
                       ('RUNNING', None), ('RUNNING', 'CANCELED'), ('SUCCEEDED', None)])
        expr = ns['observed_final_state_sql']({'state', 'final_state'})
        self.assertEqual([r[0] for r in db.execute('SELECT ' + expr + ' FROM log')],
                         ['CANCELED', 'FAILED', None, 'CANCELED', 'SUCCEEDED'])
        expr = ns['observed_final_state_sql']({'state'})
        self.assertEqual([r[0] for r in db.execute('SELECT ' + expr + ' FROM log')],
                         ['CANCELED', 'FAILED', None, None, 'SUCCEEDED'])
        db.close()

    def test_incomplete_ramp_cannot_look_like_a_complete_load_run(self):
        ns = notebook_functions('poc_results.py', math=math, json=json)
        self.assertTrue(callable(ns.get('load_schedule_coverage')), 'report planned stages that have no logged attempts')
        config = json.dumps({'stages': [{'qps': 0.2, 'seconds': 60}, {'qps': 9.05, 'seconds': 120}]})
        result = ns['load_schedule_coverage']([{'Run': 'partial', 'Queries attempted': 12}], {'partial': config})
        self.assertEqual(result, [{'Run': 'partial', 'Expected total attempts': 1098,
                                   'Logged attempts': 12, 'Schedule complete': False}])
        complete = ns['load_schedule_coverage']([{'Run': 'full', 'Queries attempted': 12},
                                                 {'Run': 'full', 'Queries attempted': 1086}], {'full': config})
        self.assertTrue(complete[0]['Schedule complete'])
        self.assertEqual(ns['load_schedule_coverage']([], {'no-attempts': config})[0]['Logged attempts'], 0)
        self.assertEqual(ns['load_schedule_coverage']([{'Run': 'legacy', 'Queries attempted': 12}], {}), [])

    def test_warmup_only_run_is_not_selected_as_a_completed_load_test(self):
        ns = notebook_functions('poc_results.py')
        self.assertTrue(callable(ns.get('select_load_runs')), 'select actual load runs independently of warm-up rows')
        rows = [types.SimpleNamespace(run_id='failed-warmup', test_mode='load', queries=0),
                types.SimpleNamespace(run_id='actual-load', test_mode='load', queries=1086),
                types.SimpleNamespace(run_id='smoke', test_mode='smoke', queries=12)]
        self.assertEqual(ns['select_load_runs'](rows), ['actual-load'])

    def test_old_and_new_logs_keep_deadline_outcomes_independent_of_final_state(self):
        import sqlite3
        ns = notebook_functions('poc_results.py')
        self.assertTrue(callable(ns.get('client_outcome_sql')), 'results needs a legacy-compatible client outcome expression')
        expression = ns['client_outcome_sql']({'client_outcome', 'state', 'client_seconds', 'timeout_seconds'})
        db = sqlite3.connect(':memory:')
        db.execute('CREATE TABLE log (state TEXT, client_seconds REAL, timeout_seconds INT, client_outcome TEXT)')
        db.executemany('INSERT INTO log VALUES (?,?,?,?)', [
            ('RUNNING', 30, 30, 'TIMED_OUT'), ('SUCCEEDED', 31, 30, 'TIMED_OUT'),
            ('SUCCEEDED', 2, 30, 'ANSWERED'), ('CLIENT_ERROR', 0.03, 30, 'ERROR'),
            ('RUNNING', 30.04, 30, None), ('PENDING', 30.03, 30, None),
            ('SUCCEEDED', 2, 30, None), ('SUCCEEDED', 31, 30, None)])
        self.assertEqual([r[0] for r in db.execute('SELECT ' + expression + ' FROM log')],
                         ['TIMED_OUT', 'TIMED_OUT', 'ANSWERED', 'ERROR', 'UNKNOWN', 'UNKNOWN', 'ANSWERED', 'UNKNOWN'])
        old_expression = ns['client_outcome_sql']({'state', 'client_seconds', 'timeout_seconds'})
        self.assertEqual(db.execute('SELECT ' + old_expression + " FROM log WHERE state='PENDING'").fetchone()[0], 'UNKNOWN')
        db.close()


class WarmupTests(unittest.TestCase):
    def test_failed_warmup_is_saved_and_prevents_load(self):
        clock = Clock()
        saved, sessions = [], []
        block = {'query_id': 'Q01', 'window': 'typical', 'variant': 't1', 'label': 'Q01 typical t1', 'sql': 'SELECT 1'}
        def stop(message):
            raise RuntimeError(message)
        ns = notebook_functions('poc_run_test.py', time=clock, HOST='https://example.invalid',
            TIMEOUT_SECONDS=30, CLEANUP_SECONDS=5, POLL_SECONDS=1, statistics=statistics, re=__import__('re'),
            dt=dt, json=json, math=math, API=Session(clock, Response('FAILED', error={'error_code': 'BAD_SQL', 'message': 'bad query'})),
            BLOCKS=[block], RATE_MULTIPLIERS={'1x': 1}, LOAD_RATE='1x', BUSIEST_MINUTE_QUERIES=60,
            MINUTES=2, RUN_ID='test', MODE='load', KIT_VERSION='test', USER='test')
        ns.update(LOAD_PATTERN='constant', RAMP_START_QPS=0.2, RAMP_STEP_SECONDS=60)
        ns.update(start_and_wait=lambda w: None, write_log=lambda rows: saved.extend(rows),
                  stop=stop, new_session=lambda *args: sessions.append(args))
        with self.assertRaisesRegex(RuntimeError, 'Warm-up'):
            ns['mode_load']({'id': 'w', 'name': 'poc-rt'})
        self.assertEqual(len(saved), 1)
        self.assertEqual(saved[0][2], 'warmup')
        self.assertEqual(saved[0][25], 'ERROR')
        self.assertEqual(sessions, [])


class RampTests(unittest.TestCase):
    def setUp(self):
        self.ns = notebook_functions('poc_run_test.py', math=math)

    def stages(self, pattern='ramp', target=9.05, start=0.2, seconds=60):
        self.assertIn('build_load_stages', self.ns, 'define a reproducible ramp before dispatching queries')
        return self.ns['build_load_stages'](target, 120, pattern, start, seconds)

    def test_ramp_starts_at_one_every_five_seconds_and_caps_at_target(self):
        stages = self.stages()
        self.assertEqual([s['qps'] for s in stages], [0.2, 0.4, 0.8, 1.6, 3.2, 6.4, 9.05])
        self.assertEqual([s['phase'] for s in stages], ['ramp'] * 6 + ['load'])
        self.assertEqual([s['seconds'] for s in stages], [60] * 6 + [120])

    def test_constant_preserves_original_duration_and_request_count(self):
        stages = self.stages('constant')
        self.assertEqual(len(stages), 1)
        schedule = list(self.ns['load_schedule'](stages))
        self.assertEqual(len(schedule), 1086)
        self.assertEqual(schedule[0][0], 0)
        self.assertLess(schedule[-1][0], 120)

    def test_ramp_has_no_duplicate_boundaries_or_extra_target_requests(self):
        stages = self.stages()
        schedule = list(self.ns['load_schedule'](stages))
        due = [t for t, _ in schedule]
        self.assertEqual(len(schedule), 756 + 1086)
        self.assertEqual(due[:3], [0, 5, 10])
        self.assertTrue(all(a < b for a, b in zip(due, due[1:])))
        hold = [(t, s) for t, s in schedule if s['phase'] == 'load']
        self.assertEqual(len(hold), 1086)
        self.assertEqual(hold[0][0], 360)
        self.assertLess(due[-1], 480)

    def test_custom_ramp_and_exact_target_do_not_add_a_target_step(self):
        stages = self.stages(target=0.8, seconds=30)
        self.assertEqual([(s['qps'], s['seconds']) for s in stages], [(0.2, 30), (0.4, 30), (0.8, 120)])
        self.assertEqual(len(self.stages(target=0.2)), 1)

    def test_fractional_counts_use_half_open_stage_intervals(self):
        stages = self.stages(target=0.21, start=0.1, seconds=5)
        schedule = list(self.ns['load_schedule'](stages))
        self.assertEqual(len(schedule), 1 + 1 + 26)
        self.assertEqual([t for t, _ in schedule][:3], [0, 5, 10])

    def test_bad_ramp_settings_fail_before_any_submission(self):
        for kwargs in [dict(start=0), dict(start=-1), dict(start=float('nan')),
                       dict(start=float('inf')), dict(start=10), dict(seconds=0),
                       dict(seconds=4), dict(seconds=601), dict(target=0), dict(pattern='other')]:
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                self.stages(**kwargs)

    def test_constant_ignores_unused_ramp_fields(self):
        self.assertEqual(len(self.stages('constant', start=float('nan'), seconds=0)), 1)


class LoadDispatchTests(unittest.TestCase):
    def run_load(self, clock=None):
        clock = clock or Clock()
        saved, submitted = [], []
        session = Session(clock, Response('SUCCEEDED'))
        session.close = lambda: None
        block = {'query_id': 'Q01', 'window': 'typical', 'variant': 't1', 'label': 'Q01 typical t1', 'sql': 'SELECT 1'}
        blocks = [block, {**block, 'variant': 't2', 'label': 'Q01 typical t2'}]
        class Executor:
            def __init__(self, **kwargs): pass
            def __enter__(self): return self
            def __exit__(self, *args): pass
            def submit(self, fn, *args):
                submitted.append(args)
                fn(*args)
                return types.SimpleNamespace(result=lambda: None)
        ns = notebook_functions('poc_run_test.py', time=clock, HOST='https://example.invalid',
            TIMEOUT_SECONDS=30, CLEANUP_SECONDS=5, POLL_SECONDS=1, statistics=statistics,
            re=__import__('re'), dt=dt, json=json, math=math, threading=__import__('threading'),
            ThreadPoolExecutor=Executor, API=session, BLOCKS=blocks, RATE_MULTIPLIERS={'1x': 1},
            LOAD_RATE='1x', BUSIEST_MINUTE_QUERIES=543, MINUTES=2, RUN_ID='test', MODE='load',
            KIT_VERSION='test', USER='test', LOAD_PATTERN='ramp', RAMP_START_QPS=0.2, RAMP_STEP_SECONDS=60)
        ns.update(start_and_wait=lambda w: None, write_log=lambda rows: saved.extend(rows),
                  new_session=lambda *args: session)
        with contextlib.redirect_stdout(io.StringIO()):
            summary = ns['mode_load']({'id': 'w', 'name': 'poc-rt'})
        return summary, saved, submitted

    def test_dispatch_rotates_queries_and_keeps_target_hold_separate(self):
        summary, saved, submitted = self.run_load()
        self.assertEqual(summary['sent'], 1842)
        self.assertEqual(summary['target_hold']['queries'], 1086)
        self.assertEqual([s['queries'] for s in summary['stages']], [12, 24, 48, 96, 192, 384, 1086])
        self.assertEqual(len(saved), 1844)  # two warm-ups, then ramp and target
        for seq, b, due, stage, stage_start in submitted:
            self.assertEqual(b['variant'], 't1' if seq % 2 else 't2')
        load = saved[2:]
        self.assertEqual(load[0][20], load[0][21])
        self.assertEqual(load[0][36:40], ('ramp', 1, 0.2, 60.0))
        self.assertEqual(load[-1][36:40], ('ramp', 7, 9.05, 120.0))
        self.assertTrue(all(r[7] == 9.05 and r[9] == 30 for r in load))
        self.assertTrue(all(r[2] == 'ramp' for r in load[:756]))
        self.assertTrue(all(r[2] == 'load' for r in load[756:]))
        self.assertEqual(json.loads(load[0][41])['step_multiplier'], 2)

    def test_scheduler_stall_reports_missing_arrivals_without_a_catchup_burst(self):
        class StalledClock(Clock):
            def sleep(self, seconds): self.now += seconds + 2
        try:
            summary, saved, _ = self.run_load(StalledClock())
        except RuntimeError as error:
            self.fail('A scheduler pause should skip missed arrivals and continue: ' + str(error))
        self.assertGreater(summary['missed_arrivals'], 0)
        self.assertEqual(summary['sent'] + summary['missed_arrivals'], 1842)
        self.assertFalse(summary['schedule_complete'])

    def test_subsecond_stall_at_target_skips_and_logs_missed_arrivals(self):
        class StalledClock(Clock):
            def sleep(self, seconds):
                extra = 0.9 if self.now < 1362 <= self.now + seconds else 0
                self.now += seconds + extra
        try:
            summary, saved, _ = self.run_load(StalledClock())
        except RuntimeError as error:
            self.fail('A subsecond scheduler pause should skip missed arrivals and continue: ' + str(error))
        self.assertEqual(summary['missed_arrivals'], 8)
        self.assertEqual(summary['sent'], 1834)
        starts = [r[21] for r in saved if r[2] in ('load', 'ramp')]
        self.assertTrue(all(a < b for a, b in zip(starts, starts[1:])))
        self.assertEqual(summary['stages'][-1]['missed_arrivals'], 8)
        self.assertEqual(summary['target_hold']['queries'], 1078)


if __name__ == "__main__":
    unittest.main()
