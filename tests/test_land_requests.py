import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
from threading import Barrier
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from coordinator import control_api, mcp, records_journal
from coordinator.__main__ import open_store
from coordinator.store import Store


HEAD = '0123456789abcdef' * 2 + '01234567'
GO = 'land go Team/Repo#42 feat/next ' + HEAD + ' review=coordinator'
HOLD = 'land hold Team/Repo#42'
NOGO = 'land nogo Team/Repo#42 ' + HEAD
RELEASE = 'land release Team/Repo#42'


class LandRequests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        environment = patch.dict(os.environ, {'HOME': temporary.name}, clear=True)
        environment.start()
        self.addCleanup(environment.stop)
        self.store = Store(self.root)
        self.addCleanup(lambda: self.store.close())
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'Test','',1)")
        self.job = self.store.task_create('1:2', 'Landing')['id']
        self.other = self.store.task_create('1:2', 'Review')['id']
        self.bound = self.approval()

    def approval(self, line=GO, by='coordinator:Test', head=HEAD):
        receipt = records_journal.journal_add(self.store, self.job, [dict(kind='note', text=line, by=by)])
        return dict(request_id='req-' + str(receipt), receipt=receipt, job=self.job,
                    repo='team/repo', pr=42, target='feat/next', head=head)

    def call(self, op, params):
        result = control_api.call(self.store, op, params)
        self.assertTrue(result.ok, result.text)
        return result

    def status(self, bound=None):
        return self.call('land.status', {'request_id': (bound or self.bound)['request_id']}).data

    def refused(self, op, params, **context):
        result = control_api.call(self.store, op, params, **context)
        self.assertFalse(result.ok)
        self.assertEqual(result.state, 'refused')
        self.assertNotIn('Unknown operation', result.text)
        return result.text

    def test_commit_grants_once_and_status_preserves_binding(self):
        opened = self.call('land.register', self.bound).data
        self.assertEqual(opened, self.status())
        self.assertEqual(opened, dict(self.bound, state='open', hold_receipt=None, outcome=None, proof=None, holder=None,
                                      created=opened['created'], updated=opened['updated']))
        self.assertEqual(self.call('land.register', self.bound).data, opened)
        self.assertIs(self.call('land.commit', self.bound).data['allowed'], True)
        committed = self.status()
        self.assertEqual(committed['state'], 'committing')
        self.assertIsNone(committed['holder'])
        self.assertEqual(self.call('land.commit', self.bound).data, dict(committed, allowed=False))
        self.assertEqual(self.call('land.commit', dict(self.bound, holder='late')).data, dict(committed, allowed=False))
        self.assertEqual(self.call('land.register', self.bound).data, committed)

    def test_only_the_grant_records_the_exact_holder(self):
        holder = ' ' + 'é' * 198 + ' '
        self.call('land.register', self.bound)
        grant = self.cli('land.commit', dict(self.bound, holder=holder), 0)['data']
        self.assertIs(grant['allowed'], True)
        self.assertEqual(grant['holder'], holder)
        saved = self.status()
        self.assertEqual(grant, dict(saved, allowed=True))
        for params in (dict(holder=holder), dict(holder='other'), {}):
            retry = self.call('land.commit', dict(self.bound, **params)).data
            self.assertEqual(retry, dict(saved, allowed=False))
        self.assertEqual(self.call('land.register', self.bound).data, saved)

    def test_invalid_holder_cannot_consume_a_grant(self):
        for holder in ('', '  ', '\x00', 'a\x00b', '\tx', 'x\n', 'a\x7fb', 'a\x85b', 'x' * 201, 1, False):
            with self.subTest(holder=holder):
                self.refused('land.commit', dict(self.bound, holder=holder))
        self.refused('land.status', dict(request_id=self.bound['request_id']))
        self.assertTrue(self.call('land.commit', dict(self.bound, holder='x')).data['allowed'])

    def test_holder_survives_late_stop_resolution_and_reopen(self):
        for line, outcome in ((HOLD, 'stopped'), (NOGO, 'landed')):
            bound = self.approval()
            grant = self.call('land.commit', dict(bound, holder='original')).data
            self.assertEqual((grant['allowed'], grant['holder']), (True, 'original'))
            self.store.task_note(self.other, line, 'worker:1')
            pending = self.status(bound)
            self.assertEqual((pending['state'], pending['outcome'], pending['holder']), ('stop_pending', None, 'original'))
            self.refused('land.resolve', dict(bound, outcome=outcome, proof=''))
            resolved = self.call('land.resolve', dict(bound, outcome=outcome, proof='audit')).data
            self.assertEqual((resolved['state'], resolved['holder']), (outcome, 'original'))
            self.store.close()
            self.store = Store(self.root)
            self.assertEqual(self.status(bound), resolved)
            self.assertEqual(self.call('land.commit', dict(bound, holder='other')).data, dict(resolved, allowed=False))

    def test_immutable_binding_and_unique_receipt(self):
        self.call('land.commit', self.bound)
        original = self.status()
        for op in ('land.register', 'land.commit', 'land.resolve'):
            params = dict(self.bound, outcome='landed', proof='audit/1') if op == 'land.resolve' else self.bound
            for key, value in dict(receipt=self.approval()['receipt'], job=self.other, repo='another/repo',
                                   pr=43, target='main', head='b' * 40, request_id='second').items():
                with self.subTest(op=op, key=key):
                    self.refused(op, dict(params, **{key: value}))
        self.assertEqual(self.status(), original)
        self.refused('land.status', dict(request_id='second'))

    def test_rejects_malformed_identity_before_creation(self):
        for key, values in dict(request_id=['../outside', 'unsafe id', 'x\x00y', 'é'], job=[0, -1, 2 ** 63],
                                receipt=[False, 0], pr=[0, -1, 1.5, 2 ** 63], head=['a' * 39, 'G' * 40, HEAD.upper()],
                                repo=['a/b/c', 'bad', 'a/..'], target=['', 'two refs', 'main\n']).items():
            for value in values:
                with self.subTest(key=key, value=value):
                    self.refused('land.commit', dict(self.bound, **{key: value}))
        self.assertTrue(self.call('land.commit', self.bound).data['allowed'])

    def test_requires_exact_coordinator_note(self):
        for bound in (self.approval(by='worker:3'), self.approval(by='Coordinator:Test'),
                      self.approval('first line\n' + GO), self.approval(GO + 'x'), self.approval(GO + ' review=oops'),
                      dict(self.bound, receipt=999), dict(self.bound, job=999), dict(self.bound, job=self.other),
                      dict(self.bound, pr=4), dict(self.bound, repo='team/other'), dict(self.bound, head='b' * 40),
                      dict(self.bound, target='Feat/next')):
            for op in ('land.register', 'land.commit'):
                self.refused(op, bound)
        result = dict(kind='result', by='coordinator:Test', text=GO)
        receipt = records_journal.journal_add(self.store, self.job, [result])
        self.refused('land.commit', dict(self.bound, receipt=receipt))

    def test_heavy_go_syntax(self):
        worker = GO.replace('coordinator', '12345')
        for line in (GO, worker, GO + ' nogo=C01,C02', worker + ' nogo=none', GO + ' \t\r\nDetails'):
            with self.subTest(line=line):
                bound = self.approval(line)
                self.assertEqual(self.call('land.register', bound).data['state'], 'open')
                self.assertTrue(self.call('land.commit', bound).data['allowed'])
        for line in (GO.partition(' review=')[0], ' ' + GO, '\t' + GO, GO + '\rDetails',
                     GO.replace('coordinator', '0'), GO.replace('coordinator', '012'),
                     GO + ' nogo=C1', GO + ' nogo=C01,', GO.replace('go ', 'go  ')):
            with self.subTest(line=line):
                bound = self.approval(line)
                for op in ('land.register', 'land.commit'):
                    self.refused(op, bound)
        for repo, target in (('x' * 40 + '/repo', 'main'), ('team/repo', 'feat+next')):
            line = GO.replace('Team/Repo', repo).replace('feat/next', target)
            self.refused('land.commit', dict(self.approval(line), repo=repo, target=target))

    def test_cross_job_hold_stops_all_earlier_go_receipts_even_after_release(self):
        self.call('land.register', self.bound)
        unseen = self.approval()
        direct = self.approval()
        note = self.store.task_note(self.other, HOLD + ' investigate', 'worker:4')
        self.assertEqual(note['land_stops'], [dict(request_id=self.bound['request_id'], state='stopped',
                                                   hold_receipt=note['id'])])
        self.store.task_note(self.job, RELEASE, 'coordinator:Test')
        fresh = self.approval()
        self.assertEqual(self.call('land.register', unseen).data['state'], 'stopped')
        for bound in (self.bound, unseen, direct):
            denied = self.call('land.commit', bound).data
            self.assertEqual((denied['allowed'], denied['state'], denied['outcome'], denied['hold_receipt']),
                             (False, 'stopped', 'stopped', note['id']))
            self.refused('land.resolve', dict(bound, outcome='landed', proof='impossible'))
        self.assertTrue(self.call('land.commit', fresh).data['allowed'])

    def test_late_hold_responses_and_restart(self):
        for op, key in (('tasks.note', 'text'), ('tasks.update', 'note')):
            bound = self.approval()
            self.call('land.commit', dict(bound, holder='first'))
            result = self.call(op, {'task': self.other, key: HOLD})
            self.assertIn('Stop pending', result.text)
            pending = self.status(bound)
            self.assertEqual(result.data['land_stops'], [dict(request_id=bound['request_id'], state='stop_pending',
                                                              hold_receipt=pending['hold_receipt'])])
            self.assertIsNone(pending['outcome'])
            self.assertEqual(pending['holder'], 'first')
            self.assertIsNotNone(pending['hold_receipt'])
            for line in (NOGO, HOLD, RELEASE, GO):
                self.store.task_note(self.job, line, 'coordinator:Test')
            self.store.close()
            self.store = Store(self.root)
            self.assertEqual(self.call('land.commit', bound).data, dict(pending, allowed=False))
            self.assertEqual(self.call('land.register', bound).data, pending)
            self.assertEqual(self.status(bound), pending)

    def test_one_hold_stops_open_and_marks_committed_pending_across_jobs(self):
        other_go = self.store.task_note(self.other, GO, 'coordinator:Review')
        other = dict(self.bound, request_id='other', receipt=other_go['id'], job=self.other)
        self.call('land.register', self.bound)
        self.call('land.commit', other)
        response = mcp.dispatch(self.store, dict(method='tools/call', params=dict(
            name='tasks_update', arguments=dict(task=self.job, note=HOLD))), topic='1:2')
        self.assertIn('Stop pending', response['content'][0]['text'])
        stopped, pending = self.status(), self.status(other)
        self.assertEqual((stopped['state'], pending['state']), ('stopped', 'stop_pending'))
        self.assertEqual(stopped['hold_receipt'], pending['hold_receipt'])
        self.assertNotIn('land_stops', records_journal.journal(self.store, self.job)[-1])
        self.assertNotIn('land_stops', self.store.task_note(self.other, HOLD, 'worker:1'))
        self.assertEqual(self.status(), stopped)
        self.assertEqual(self.status(other), pending)

    def test_worker_result_hold_and_nogo_before_and_after_commit(self):
        for line in (HOLD, NOGO):
            before, after, unseen = self.approval(), self.approval(), self.approval()
            self.call('land.register', before)
            self.call('land.commit', dict(after, holder='original'))
            with self.store.db:
                worker = self.store.db.execute("""INSERT INTO workers(task,topic,provider,prompt,created,updated)
                    VALUES (?,'1:2','codex','Review',1,1)""", (self.other,)).lastrowid
            self.store.worker_complete(worker, dict(success=True, text=line + ' blocker\nDetails'))
            records_journal.result_entries_in_thread(self.root)
            receipt = self.store.db.execute("SELECT max(id) FROM task_journal WHERE kind='result'").fetchone()[0]
            self.assertIsNotNone(receipt)
            for bound, state in ((before, 'stopped'), (after, 'stop_pending'), (unseen, 'stopped')):
                if bound != unseen:
                    self.assertEqual(self.status(bound)['state'], state)
                denied = self.call('land.commit', dict(bound, holder='late')).data
                self.assertEqual((denied['allowed'], denied['state'], denied['hold_receipt']), (False, state, receipt))
                self.assertEqual(denied['holder'], 'original' if bound == after else None)
            self.store.task_note(self.job, RELEASE, 'coordinator:Test')

    def test_only_first_line_exact_pr_and_head_count(self):
        different = self.approval(GO.replace(HEAD, 'b' * 40), head='b' * 40)
        self.call('land.register', self.bound)
        self.call('land.register', different)
        for line in ('Details\n' + HOLD, HOLD + '0', HOLD + 'bad', HOLD.replace('Team', 'Other'),
                     'land hold a/b#' + '9' * 900):
            self.assertNotIn('land_stops', self.store.task_note(self.other, line, 'worker:1'))
        records_journal.journal_add(self.store, self.other, [dict(kind='report', text=HOLD)])
        self.assertEqual(self.status()['state'], 'open')
        self.store.task_note(self.other, NOGO + '\twhy', 'worker:1')
        self.assertEqual(self.status()['state'], 'stopped')
        self.assertTrue(self.call('land.commit', different).data['allowed'])

    def test_heavy_stop_syntax_for_journal_and_scan(self):
        other = 'b' * 40
        url = 'https://github.com/Team/Repo/pull/42'
        all_heads = (HOLD + ': reason', HOLD + '.', HOLD + ',', HOLD + ')', 'land hold `Team/Repo#42`',
                     'land hold ' + url, 'land hold PR ' + url.upper() + ': reason',
                     'LaNd\tReView   HoLd team/REPO#42', '`' + HOLD + '`', '> ' + HOLD, '\t' + HOLD,
                     '_**> ' + HOLD, 'land nogo Team/Repo#42', NOGO[:-1], NOGO + '1',
                     HOLD + ' ' + other, 'land review hold ' + url + ' ' + other)
        one_head = (NOGO, '**' + NOGO + '**', 'land review nogo Team/Repo#42 ' + HEAD.upper(),
                    'LaNd  REVIEW\tNoGo PR ' + url + ', head=' + HEAD.upper() + '.')
        ignored = ('land hold ' + url + '/files', 'land hold ' + url + '/commits', HOLD + '_x',
                   'land hold Team/Repo#9223372036854775808', 'land hold Team/Repo#' + '9' * 5000,
                   'Reason\n' + HOLD, 'land hold\nTeam/Repo#42', 'land holder Team/Repo#42')
        for kind in ('note', 'result'):
            for line in all_heads + one_head + ignored:
                with self.subTest(kind=kind, line=line[:100]):
                    for head in (HEAD, other):
                        self.check_stop(kind, line, head, line in all_heads or (line in one_head and head == HEAD))

    def check_stop(self, kind, line, head, stops):
        live, pending, register, commit = [self.approval(GO.replace(HEAD, head), head=head) for _ in range(4)]
        self.call('land.register', live)
        self.call('land.commit', pending)
        row = records_journal.journal_add(self.store, self.other, [dict(kind=kind, text=line)])
        opened = self.call('land.register', register).data
        sent = self.call('land.commit', commit).data
        self.assertEqual(sent['allowed'], not stops)
        for result, initial, stopped in ((self.status(live), 'open', 'stopped'),
                                         (self.status(pending), 'committing', 'stop_pending'),
                                         (opened, 'open', 'stopped'), (sent, 'committing', 'stopped')):
            self.assertEqual((result['state'], result['hold_receipt']), (stopped, row) if stops else (initial, None))

    def test_open_commit_rechecks_journal_and_rollback_is_atomic(self):
        self.call('land.register', self.bound)
        with self.assertRaisesRegex(ValueError, 'abort'):
            with self.store.transaction():
                self.store.task_note(self.job, HOLD, 'worker:1')
                self.assertEqual(self.status()['state'], 'stopped')
                raise ValueError('abort')
        self.assertEqual(self.status()['state'], 'open')
        self.assertEqual(len(records_journal.journal(self.store, self.job)), 1)
        with self.store.db:
            receipt = self.store.db.execute(records_journal.JOURNAL_INSERT,
                                            (self.other, None, 'worker:1', 'note', HOLD, None)).lastrowid
        denied = self.call('land.commit', dict(self.bound, holder='late')).data
        self.assertIsNone(denied['holder'])
        self.assertEqual((denied['state'], denied['allowed'], denied['hold_receipt']), ('stopped', False, receipt))

    def test_resolution_requires_proof_and_preserves_first_terminal_outcome(self):
        self.refused('land.resolve', dict(self.bound, outcome='landed', proof='unknown'))
        self.call('land.register', self.bound)
        self.refused('land.resolve', dict(self.bound, outcome='landed', proof='too early'))
        cancelled = self.call('land.resolve', dict(self.bound, outcome='stopped', proof='cancelled')).data
        self.assertEqual((cancelled['state'], cancelled['proof']), ('stopped', 'cancelled'))
        for pending in (False, True):
            for outcome, conflict in (('landed', 'stopped'), ('stopped', 'landed')):
                bound = self.approval()
                self.call('land.commit', bound)
                if pending:
                    self.store.task_note(self.job, HOLD, 'worker:1')
                    self.store.task_note(self.job, RELEASE, 'coordinator:Test')
                self.refused('land.resolve', dict(bound, outcome='unknown', proof='audit'))
                for proof in ('', ' ', 'a\tb', 'bad\n', 'a\x00b', 'a\x7fb', 'a\x85b', 'x' * 501):
                    self.refused('land.resolve', dict(bound, outcome=outcome, proof=proof))
                self.assertEqual(self.status(bound)['state'], 'stop_pending' if pending else 'committing')
                resolved = self.call('land.resolve', dict(bound, outcome=outcome, proof='audit')).data
                self.assertEqual((resolved['state'], resolved['outcome'], resolved['proof']), (outcome, outcome, 'audit'))
                self.assertEqual(self.call('land.resolve', dict(bound, outcome=outcome, proof='again')).data, resolved)
                self.refused('land.resolve', dict(bound, outcome=conflict, proof='no'))
                self.assertEqual(self.call('land.commit', bound).data, dict(resolved, allowed=False))

    def test_worker_and_non_cli_authority(self):
        for op in ('land.register', 'land.commit', 'land.resolve', 'land.status'):
            with self.assertRaisesRegex(ValueError, 'Unknown tool'):
                mcp.dispatch(self.store, dict(method='tools/call', params=dict(name=op.replace('.', '_'))))
            params = dict(self.bound, holder='worker') if op == 'land.commit' else self.bound
            if op == 'land.resolve':
                params = dict(params, outcome='stopped', proof='audit')
            if op == 'land.status':
                params = dict(request_id=self.bound['request_id'])
            for source in ('telegram', 'mcp'):
                self.assertIn('local CLI', self.refused(op, params, source=source))
            if op != 'land.status':
                self.assertIn('Workers', self.refused(op, params, source_worker=7))
                for key in ('TORII_WORKER_ID', 'TORII_TASK_ID'):
                    with patch.dict(os.environ, {key: ''}):
                        self.assertIn('Workers', self.refused(op, params))
        self.refused('land.status', dict(request_id=self.bound['request_id']))

    def old_schema(self, change='DROP TABLE land_requests'):
        with self.store.db:
            self.store.put('service_run', dict(state='running', code='older-code'))
            self.store.db.execute(change)
        self.store.close()
        self.store = open_store(SimpleNamespace(command='mcp', state_dir=self.root, token_file=None))
        self.assertNotIn('holder', self.store._columns('land_requests'))
        return self.store.db.execute('PRAGMA schema_version').fetchone()[0]

    def cli(self, op, params, expected):
        script = Path(__file__).resolve().parents[1] / 'scripts/torii-cli.py'
        args = [sys.executable, script, '--state-dir', self.root, 'ctl', 'call', op]
        result = subprocess.run(args + [f'{key}={value}' for key, value in params.items()],
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
        self.assertNotIn('Traceback', result.stderr)
        return json.loads(result.stdout)

    @unittest.skipUnless(sqlite3.sqlite_version_info >= (3, 35, 0), 'Fixture needs DROP COLUMN')
    def test_a_holder_before_the_service_migration_consumes_no_grant(self):
        version = self.old_schema('ALTER TABLE land_requests DROP COLUMN holder')
        opened = self.cli('land.register', self.bound, 0)['data']
        self.assertEqual(self.cli('land.commit', dict(self.bound, holder='sender'), 1)['state'], 'failed')
        self.assertEqual(self.cli('land.status', dict(request_id=self.bound['request_id']), 0)['data'], opened)
        self.assertEqual(self.store.db.execute('PRAGMA schema_version').fetchone()[0], version)

    def test_landing_requires_service_migration(self):
        version = self.old_schema()
        self.assertIsNone(self.store.db.execute("SELECT 1 FROM sqlite_master WHERE name='land_requests'").fetchone())
        for op, params in (('land.status', dict(request_id=self.bound['request_id'])),
                           ('land.register', self.bound), ('land.commit', self.bound),
                           ('land.resolve', dict(self.bound, outcome='stopped', proof='audit'))):
            with self.subTest(op=op):
                reply = self.cli(op, params, 3)
                self.assertFalse(reply['ok'])
                self.assertEqual(reply['state'], 'refused')
                self.assertIn('service restart', reply['text'])
        self.assertEqual(self.store.db.execute('PRAGMA schema_version').fetchone()[0], version)

    def test_journal_stops_survive_service_migration(self):
        version = self.old_schema()
        for op, key in (('tasks.note', 'text'), ('tasks.update', 'note')):
            for line in (HOLD, NOGO):
                params = {'task': self.job, key: line}
                with self.subTest(cli=op, line=line):
                    self.assertTrue(self.cli(op, params, 0)['ok'])
                with self.subTest(mcp=op, line=line):
                    call = dict(method='tools/call', params=dict(name=op.replace('.', '_'), arguments=params))
                    reply = mcp.dispatch(self.store, call, topic='1:2')
                    self.assertFalse(reply['isError'], reply)
        self.assertEqual(self.store.db.execute('PRAGMA schema_version').fetchone()[0], version)
        self.store.close()
        self.store = Store(self.root)
        rows = self.store.db.execute("SELECT id,text FROM task_journal WHERE id>? ORDER BY id",
                                     (self.bound['receipt'],)).fetchall()
        self.assertEqual([row['text'] for row in rows], [HOLD, HOLD, NOGO, NOGO] * 2)
        denied = self.cli('land.commit', self.bound, 0)['data']
        self.assertIs(denied['allowed'], False)
        self.assertEqual((denied['state'], denied['hold_receipt']), ('stopped', rows[0]['id']))

    def test_worker_result_before_migration_denies_original_go(self):
        version = self.old_schema()
        entry = dict(kind='result', text=NOGO, by='worker:1')
        receipt = records_journal.journal_add(self.store, self.other, [entry])
        self.assertEqual(self.store.db.execute('PRAGMA schema_version').fetchone()[0], version)
        self.store.close()
        self.store = Store(self.root)
        denied = self.call('land.commit', self.bound).data
        self.assertEqual((denied['state'], denied['allowed'], denied['hold_receipt']), ('stopped', False, receipt))

    def test_after_migration_journal_and_both_stop_transitions_roll_back_together(self):
        self.old_schema()
        self.store.close()
        self.store = Store(self.root)
        pending = self.approval()
        self.call('land.register', self.bound)
        self.call('land.commit', pending)
        for op, params in (('tasks.note', dict(task=self.other, text=HOLD)),
                           ('tasks.update', dict(task=self.other, note=NOGO)),
                           ('result', dict(kind='result', text=HOLD, by='worker:1'))):
            with self.subTest(op=op):
                with self.assertRaisesRegex(ValueError, 'abort'), self.store.transaction():
                    if op == 'result':
                        records_journal.journal_add(self.store, self.other, [params])
                    else:
                        self.call(op, params)
                    receipt = self.store.db.execute('SELECT max(id) FROM task_journal').fetchone()[0]
                    for bound, state in ((self.bound, 'stopped'), (pending, 'stop_pending')):
                        row = self.status(bound)
                        self.assertEqual((row['state'], row['hold_receipt']), (state, receipt))
                    raise ValueError('abort')
                self.assertEqual(records_journal.journal(self.store, self.other), [])
                self.assertEqual((self.status()['state'], self.status(pending)['state']), ('open', 'committing'))

    def test_migration_checks_and_dormant_journal(self):
        note = self.call('tasks.note', dict(task=self.job, text=HOLD))
        self.assertEqual(note.text, 'Note added to the journal of job %d.' % self.job)
        self.assertNotIn('land_stops', note.data)
        update = self.call('tasks.update', dict(task=self.job, note='regular'))
        self.assertEqual(update.data, self.store.task_get(self.job))
        self.store.db.execute('DROP TABLE land_requests')
        self.store.close()
        self.store = Store(self.root)
        self.assertEqual(self.call('land.register', self.bound).data['state'], 'stopped')
        for key, value in dict(request_id='../bad', pr=0, repo='broken', head='X' * 40, target='', state='bad',
                               outcome='bad', proof='').items():
            with self.subTest(key=key), self.assertRaises(sqlite3.IntegrityError), self.store.db:
                self.store.db.execute('UPDATE land_requests SET ' + key + '=?', (value,))
        with self.assertRaises(sqlite3.IntegrityError), self.store.db:
            self.store.db.execute("""INSERT INTO land_requests SELECT 'another',receipt,job,repo,pr,target,head,
                                   state,hold_receipt,outcome,proof,created,updated,holder FROM land_requests""")

    def test_holder_constraints_and_grant_rollback(self):
        opened = self.call('land.register', self.bound).data
        with self.assertRaises(sqlite3.IntegrityError), self.store.db:
            self.store.db.execute("UPDATE land_requests SET holder='early'")
        with self.assertRaisesRegex(ValueError, 'abort'), self.store.transaction():
            self.assertTrue(self.call('land.commit', dict(self.bound, holder='first')).data['allowed'])
            raise ValueError('abort')
        self.assertEqual(self.status(), opened)
        self.assertTrue(self.call('land.commit', dict(self.bound, holder='second')).data['allowed'])
        for holder in ('', ' ', 'x\x00y', 'x' * 201):
            with self.subTest(holder=holder), self.assertRaises(sqlite3.IntegrityError), self.store.db:
                self.store.db.execute('UPDATE land_requests SET holder=?', (holder,))
        self.assertEqual(self.status()['holder'], 'second')

    def concurrent_call(self, barrier, op, params):
        other = Store(self.root, existing=True)
        try:
            barrier.wait(timeout=10)
            return control_api.call(other, op, params)
        finally:
            other.close()

    def test_concurrent_commits_share_one_grant_even_if_winner_loses_reply(self):
        with ThreadPoolExecutor(max_workers=1) as pool:
            for competing_id in (False, True):
                left = dict(self.approval(), holder='left')
                right = dict(left, holder='right', request_id='other' if competing_id else left['request_id'])
                barrier = Barrier(2)
                future = pool.submit(self.concurrent_call, barrier, 'land.commit', right)
                barrier.wait(timeout=10)
                replies = [control_api.call(self.store, 'land.commit', left), future.result(timeout=35)]
                winners = [reply.data for reply in replies if reply.ok and reply.data['allowed']]
                self.assertEqual(len(winners), 1)
                winner = left if replies[0].ok and replies[0].data['allowed'] else right
                self.assertEqual(winners[0]['holder'], winner['holder'])
                if competing_id:
                    self.assertCountEqual([reply.state for reply in replies], ['done', 'refused'])
                else:
                    self.assertTrue(all(reply.ok for reply in replies))
                    self.assertEqual([reply.data['state'] for reply in replies], ['committing', 'committing'])
                    self.assertEqual([reply.data['holder'] for reply in replies], [winner['holder']] * 2)
                self.store.close()
                self.store = Store(self.root)
                for bound in (left, right):
                    if bound['request_id'] == winners[0]['request_id']:
                        retry = self.call('land.commit', bound)
                        self.assertEqual(retry.data, dict(winners[0], allowed=False))
                    else:
                        self.refused('land.commit', bound)
                        self.refused('land.status', dict(request_id=bound['request_id']))

    def test_race_across_independent_connections(self):
        with ThreadPoolExecutor(max_workers=1) as pool:
            for trial in range(24):
                bound = self.approval()
                if trial % 2:
                    self.call('land.register', bound)
                barrier = Barrier(2)
                future = pool.submit(self.concurrent_call, barrier, 'tasks.note', dict(task=self.other, text=HOLD))
                barrier.wait(timeout=10)
                sent = self.call('land.commit', dict(bound, holder='sender')).data
                note = future.result(timeout=35)
                self.assertTrue(note.ok, note.text)
                final = self.status(bound)
                self.assertEqual(final['hold_receipt'], note.data['id'])
                self.assertEqual(sent['holder'], 'sender' if sent['allowed'] else None)
                self.assertEqual(final['holder'], sent['holder'])
                if sent['allowed']:
                    self.assertEqual((sent['state'], final['state']), ('committing', 'stop_pending'))
                    self.assertIn('Stop pending', note.text)
                    self.assertEqual(note.data['land_stops'], [dict(request_id=bound['request_id'],
                                                                    state='stop_pending', hold_receipt=note.data['id'])])
                else:
                    self.assertEqual((sent['state'], final['state']), ('stopped', 'stopped'))
                    self.assertNotIn('Stop pending', note.text)
                self.store.task_note(self.job, RELEASE, 'coordinator:Test')
