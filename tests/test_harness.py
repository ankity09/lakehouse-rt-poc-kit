"""Exercise the standalone notebooks without a Databricks/PySpark dependency."""
import ast
import datetime as dt
import json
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
            dt=dt, json=json, API=Session(clock, Response('FAILED', error={'error_code': 'BAD_SQL', 'message': 'bad query'})),
            BLOCKS=[block], RATE_MULTIPLIERS={'1x': 1}, LOAD_RATE='1x', BUSIEST_MINUTE_QUERIES=60,
            MINUTES=2, RUN_ID='test', MODE='load', KIT_VERSION='test', USER='test')
        ns.update(start_and_wait=lambda w: None, write_log=lambda rows: saved.extend(rows),
                  stop=stop, new_session=lambda *args: sessions.append(args))
        with self.assertRaisesRegex(RuntimeError, 'Warm-up'):
            ns['mode_load']({'id': 'w', 'name': 'poc-rt'})
        self.assertEqual(len(saved), 1)
        self.assertEqual(saved[0][2], 'warmup')
        self.assertEqual(saved[0][25], 'ERROR')
        self.assertEqual(sessions, [])


if __name__ == "__main__":
    unittest.main()
