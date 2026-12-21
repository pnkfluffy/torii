from datetime import datetime
from datetime import timezone
import errno
import fcntl
import asyncio
import json
import os
import random
import string
import subprocess
import sqlite3
import sys
import shutil
import time
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from coordinator import control_api, mcp, records, records_documents, records_format, records_journal, records_keep, records_redact, workspaces
from coordinator.store import Store


def backfill(store):
    records_documents.write_closes(store)
    records_documents.write_chats(store)
    records_documents.write_config(store)


def texts(store, job):
    return [entry['text'] for entry in records_journal.journal(store, job['id'])]


def fake_pat():
    """A random-looking GitHub token shape that real gitleaks 8.30 flags. It is not a real token."""
    chance = random.Random(714)
    return 'ghp_' + ''.join(chance.choice(string.ascii_letters + string.digits) for _ in range(36))


class RecordCase(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = Store(Path(self.temp.name))
        self.addCleanup(self.store.close)
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('-1:2',-1,2,'Test','')")


class RecordTests(RecordCase):
    def test_a_close_writes_one_record_and_a_reopen_writes_the_next_round(self):
        job = self.store.task_create('-1:2', 'First')
        first = records_journal.path(self.store.directory, job)
        self.store.task_update(job['id'], 'cli', title='Changed', note='A note')
        self.assertFalse(first.exists())
        self.store.task_update(job['id'], status='done', summary='Shipped.')
        data, body = records_format.read(first)
        self.assertEqual((data['title'], data['status'], data['round'], body['ask'], body['outcome']),
                         ('Changed', 'done', 0, 'Changed', 'Shipped.'))
        self.assertTrue(data['created'].endswith('Z') and data['closed'])
        content = first.read_text()
        self.assertTrue(content.endswith('## Delivered\n> Shipped.\n\n## Decisions\n> none\n\n## Open\n> none\n'), content)
        self.store.task_update(job['id'], title='Later title', pr='https://github.com/o/r/pull/9')
        self.store.task_note(job['id'], 'A later note', blob=False)
        self.assertEqual(first.read_text(), content)
        self.store.task_update(job['id'], status='open')
        self.assertEqual(self.store.task_get(job['id'])['iteration'], 1)
        self.store.task_update(job['id'], status='dropped', note='Not needed now')
        second = records_journal.path(self.store.directory, job, 1)
        self.assertEqual(second.name, '0001.1.md')
        data, body = records_format.read(second)
        self.assertEqual((data['round'], data['status'], data['reason'], body['outcome']), (1, 'dropped', 'Not needed now', 'Not needed now'))
        self.assertEqual(first.read_text(), content)
        self.assertEqual([row['record'] for row in self.store.task_iterations(job['id'])],
                         [str(first.relative_to(self.store.directory)), str(second.relative_to(self.store.directory))])
        self.assertEqual(records_documents.check(self.store)['count'], 0)

    def test_ask_uses_event_text_and_preserves_owner_json(self):
        human_text = 'Please check the result.\nRun the test again.'
        envelope = json.dumps({'text': human_text, 'session_id': 'test-session', 'pid': 42,
                               'log_path': '/test/worker.log', 'transcript_path': '/test/worker.jsonl',
                               'cwd': '/test/worktree'})
        for kind, source, expected in (
            ('worker_result', envelope, human_text),
            ('worker_result', json.dumps({'log_path': '/test/worker.log'}), ''),
            ('event', envelope, human_text),
            ('event', 'Plain event text.', 'Plain event text.'),
            ('owner', envelope, envelope),
        ):
            with self.subTest(kind=kind, expected=expected):
                origin = self.store.message_save('-1:2', kind, source)
                result = control_api.call(self.store, 'tasks.create', {'title': 'Check result', 'message': origin['id']})
                self.assertTrue(result.ok, result.text)
                self.store.task_update(result.data['id'], status='done')
                _, body = records_format.read(records_journal.path(self.store.directory, result.data))
                self.assertEqual(body['ask'], expected)

    def test_durable_settings_and_rules_restore_without_secret_values(self):
        from coordinator.policy import chat_path
        personal = self.store.directory / 'personal.md'
        personal.write_text('Personal rule\n')
        chat = chat_path(self.store, '-1:2')
        chat.parent.mkdir(parents=True)
        chat.write_text('Chat rule\n')
        with self.store.db:
            self.store.put('codex_model', 'example-model')
            self.store.put('worker_model', 'sk-' + 'x' * 40)
            self.store.put('account_status', {'token': 'not for the ledger'})
            self.store.put('session_transcripts', {'1': '/private/session'})
            self.store.put('loadout.swaps', [{'message': 123}])
            self.store.put('worker_idle_alerts', {'1': {'progress': 9}})
            self.store.put('telegram_update_v1', {'message': 456, 'phase': 'checking'})
            self.store.put('claude_worker_effort', 'high')
            self.store.put('delegation_acks', False)
        backfill(self.store)
        root = self.store.directory / 'records'
        settings = json.loads((root / 'settings.json').read_text())
        self.assertEqual(settings['codex_model'], 'example-model')
        self.assertNotIn('worker_model', settings)
        self.assertNotIn('account_status', settings)
        self.assertNotIn('session_transcripts', settings)
        self.assertNotIn('loadout.swaps', settings)
        self.assertNotIn('worker_idle_alerts', settings)
        self.assertNotIn('telegram_update_v1', settings)
        self.assertEqual(settings['claude_worker_effort'], 'high')
        self.assertIs(settings['delegation_acks'], False)
        self.assertNotIn('sk-' + 'x' * 40, (root / 'settings.json').read_text())
        recovered = Store(Path(self.temp.name) / 'restored-config')
        self.addCleanup(recovered.close)
        records_documents.restore(recovered, root)
        self.assertEqual(recovered.get('codex_model'), 'example-model')
        self.assertIs(recovered.get('delegation_acks'), False)
        self.assertEqual((recovered.directory / 'personal.md').read_text(), 'Personal rule\n')
        self.assertEqual(chat_path(recovered, '-1:2').read_text(), 'Chat rule\n')
        self.assertEqual(records_documents.check(recovered)['count'], 0)
        chat_path(recovered, '-1:2').write_text('Changed\n')
        self.assertGreater(records_documents.check(recovered)['count'], 0)

    def test_backup_names_personal_and_tag_rules_and_restores_tag_order(self):
        (self.store.directory / 'personal.md').write_text('Shared rule\n')
        (self.store.directory / 'tags').mkdir()
        (self.store.directory / 'tags' / 'dev_agent.md').write_text('Dev rule\n')
        (self.store.directory / 'tags' / 'personal_agent.md').write_text('Personal agent rule\n')
        result = control_api.call(self.store, 'chat.tags', {'topic': '-1:2', 'tags': 'personal_agent,dev_agent'})
        self.assertTrue(result.ok, result.text)
        backfill(self.store)
        self.assertEqual(records_documents.check(self.store)['count'], 0)
        root = self.store.directory / 'records'
        self.assertEqual((root / 'rules' / 'personal.md').read_text(), 'Shared rule\n')
        self.assertEqual(json.loads((root / 'rules.json').read_text()),
                         {'personal': 'rules/personal.md', 'tags/dev_agent': 'rules/tags/dev_agent.md',
                          'tags/personal_agent': 'rules/tags/personal_agent.md'})
        records.sync(self.store.directory)
        committed = subprocess.check_output(['git', 'ls-tree', '-r', '--name-only', 'HEAD'], cwd=root, text=True)
        self.assertIn('rules/tags/dev_agent.md', committed.splitlines())
        recovered = Store(Path(self.temp.name) / 'restored-tags')
        self.addCleanup(recovered.close)
        source = Path(self.temp.name) / 'backup'
        shutil.copytree(root, source, ignore=shutil.ignore_patterns('.git'))
        records_documents.restore(recovered, source)
        self.assertEqual((recovered.directory / 'personal.md').read_text(), 'Shared rule\n')
        self.assertEqual((recovered.directory / 'tags' / 'dev_agent.md').read_text(), 'Dev rule\n')
        self.assertEqual((recovered.directory / 'tags' / 'personal_agent.md').read_text(), 'Personal agent rule\n')
        self.assertEqual(recovered.get('chat_tags:-1:2'), ['personal_agent', 'dev_agent'])
        self.assertEqual(records_documents.check(recovered)['count'], 0)

    def test_restore_refuses_a_ledger_with_legacy_rule_names(self):
        old = Path(self.temp.name) / 'old-ledger'
        backfill(self.store)
        shutil.copytree(self.store.directory / 'records', old)
        (old / 'rules').mkdir()
        (old / 'rules' / 'global.md').write_text('Old shared rule\n')
        (old / 'rules.json').write_text(json.dumps({'global': 'rules/global.md'}))
        recovered = Store(Path(self.temp.name) / 'restored-old')
        self.addCleanup(recovered.close)
        with self.assertRaisesRegex(ValueError, 'Invalid rules manifest'):
            records_documents.restore(recovered, old)
        self.assertFalse((recovered.directory / 'global.md').exists())

    def test_l4_restore_failure_leaves_partial_state_and_blocks_retry(self):
        """Reviewer repro: a failed restore leaves nothing behind and a retry works."""
        from coordinator.policy import chat_path
        chat = chat_path(self.store, '-1:2')
        chat.parent.mkdir(parents=True)
        chat.write_text('Chat rule\n')
        (self.store.directory / 'personal.md').write_text('Personal rule\n')
        restored = self.store.task_create('-1:2', 'Restored job')
        self.store.task_update(restored['id'], status='done')
        backfill(self.store)
        clone = Path(self.temp.name) / 'clone'
        shutil.copytree(self.store.directory / 'records', clone)
        held = (clone / 'rules' / 'personal.md').read_text()
        (clone / 'rules' / 'personal.md').unlink()
        fresh = Store(Path(self.temp.name) / 'fresh')
        self.addCleanup(fresh.close)

        def leftovers():
            return ((fresh.directory / 'records').exists(), chat_path(fresh, '-1:2').exists(),
                    (fresh.directory / 'personal.md').exists(), sorted(p.name for p in fresh.directory.glob('.records-restore-*')),
                    fresh.db.execute('SELECT COUNT(*) FROM tasks').fetchone()[0], len(fresh.topics()))

        with self.assertRaises(OSError):
            records_documents.restore(fresh, clone)
        partial = (fresh.directory / 'records').exists(), chat_path(fresh, '-1:2').exists()
        self.assertEqual(leftovers(), (False, False, False, [], 0, 0))
        (clone / 'rules' / 'personal.md').write_text(held)
        original = records_documents.replace
        calls = []

        def failing(target, content):
            calls.append(target)
            if len(calls) == 2:
                raise OSError('disk full')
            return original(target, content)

        with patch.object(records_documents, 'replace', side_effect=failing), self.assertRaises(OSError):
            records_documents.restore(fresh, clone)
        self.assertEqual(len(calls), 2)
        self.assertEqual(leftovers(), (False, False, False, [], 0, 0))
        try:
            records_documents.restore(fresh, clone)
            retried = 'ok'
        except (OSError, ValueError) as error:
            retried = str(error)
        self.assertEqual((partial, retried), ((False, False), 'ok'))
        self.assertEqual((fresh.directory / 'personal.md').read_text(), 'Personal rule\n')
        self.assertEqual(chat_path(fresh, '-1:2').read_text(), 'Chat rule\n')
        self.assertEqual(fresh.db.execute('SELECT COUNT(*) FROM tasks').fetchone()[0], 1)
        self.assertEqual(records_documents.check(fresh)['count'], 0)

    def skipped(self):
        return [row[0] for row in self.store.db.execute(
            "SELECT detail FROM problems WHERE area='records' AND code='rules-skipped' ORDER BY id")]

    def test_secret_shaped_rule_is_not_written(self):
        personal = self.store.directory / 'personal.md'
        secret = 'sk-' + 'x' * 40
        personal.write_text('credential: ' + secret)
        backfill(self.store)
        self.assertFalse((self.store.directory / 'records' / 'rules' / 'personal.md').exists())
        personal.write_text('See https://user:' + 'pass' + '@example.invalid/path for setup.')
        backfill(self.store)
        self.assertFalse((self.store.directory / 'records' / 'rules' / 'personal.md').exists())
        self.assertEqual(self.skipped(), ['personal.md'])

    def test_unsafe_rule_file_is_skipped_and_others_are_backed_up(self):
        from coordinator.policy import chat_path
        unsafe = chat_path(self.store, '-1:2')
        unsafe.parent.mkdir(parents=True)
        unsafe.write_text('credential: sk-' + 'x' * 40 + '\n')
        (self.store.directory / 'personal.md').write_text('Personal rule\n')
        backfill(self.store)
        root = self.store.directory / 'records'
        mapping = json.loads((root / 'rules.json').read_text())
        self.assertNotIn('-1:2', mapping)
        self.assertEqual((root / mapping['personal']).read_text(), 'Personal rule\n')
        self.assertTrue((root / 'settings.json').exists())
        self.assertEqual(self.skipped(), ['chats/-1:2/chat.md'])
        self.assertEqual(records_documents.check(self.store)['count'], 0)

    def test_vault_name_mapping_before_closing_punctuation_is_backed_up(self):
        from coordinator.policy import chat_path
        chat = chat_path(self.store, '-1:2')
        chat.parent.mkdir(parents=True)
        provider = 'CLOUD' + 'FLARE'
        line = '(e.g. ' + provider + '_API_TOKEN=PERSONAL_' + provider + '_API_TOKEN)'
        content = ('- Declare a secret on the job just before the step that needs it\n' + line + '\n'
                   'Use secrets=GITHUB_TOKEN). Or secrets=FIRST_TOKEN,SECOND_TOKEN].\n')
        chat.write_text(content)
        backfill(self.store)
        root = self.store.directory / 'records'
        self.assertEqual((root / json.loads((root / 'rules.json').read_text())['-1:2']).read_text(), content)
        self.assertEqual(self.skipped(), [])
        self.assertEqual(records_documents.check(self.store)['count'], 0)
        chance = random.Random(8679)
        token = ''.join(chance.choice(string.ascii_letters + string.digits) for _ in range(40))
        for value in ('(API_TOKEN=' + token + ')', '(API_TOKEN=ABC).' + token, 'API_TOKEN=ABC.' + token,
                      'API_TOKEN=ABC:' + token):
            self.assertFalse(records_documents.safe_setting(value, lambda text: text, rules=True), value)

    def test_rule_secret_names_are_backed_up_and_check_passes(self):
        from coordinator.policy import chat_path
        chat = chat_path(self.store, '-1:2')
        chat.parent.mkdir(parents=True)
        provider = 'CLOUD' + 'FLARE'
        content = ('secrets=' + provider + '_API_TOKEN=PERSONAL_' + provider + '_API_TOKEN\n'
                   'secrets=GITHUB_TOKEN\nsecrets=FIRST_TOKEN,SECOND_TOKEN\n')
        chat.write_text(content)
        backfill(self.store)
        root = self.store.directory / 'records'
        mapping = json.loads((root / 'rules.json').read_text())
        self.assertEqual((root / mapping['-1:2']).read_text(), content)
        self.assertEqual(records_documents.check(self.store)['count'], 0)
        self.assertFalse(records_documents.safe_setting('API_TOKEN=PERSONAL_' + provider + '_API_TOKEN', lambda value: value))
        self.assertFalse(records_documents.safe_setting(content, lambda value: value.replace('GITHUB_TOKEN', '[token]'), rules=True))

    def test_rule_random_token_is_not_written(self):
        chance = random.Random(714)
        token = ''.join(chance.choice(string.ascii_letters + string.digits) for _ in range(40))
        (self.store.directory / 'personal.md').write_text('API_TOKEN=' + token)
        backfill(self.store)
        self.assertFalse((self.store.directory / 'records' / 'rules' / 'personal.md').exists())

    def test_check_does_not_snapshot_config_if_vault_is_unavailable(self):
        from coordinator.vault import VaultError
        with patch('coordinator.store._known_token_scrubber', side_effect=VaultError('unavailable')):
            with self.assertRaises(VaultError):
                records_documents.check(self.store)
        self.assertFalse((self.store.directory / 'records' / 'settings.json').exists())

    def test_short_vault_value_is_not_in_config_or_rule_copies(self):
        class FakeVault:
            def scrub_values(self):
                return ['short-value']
        self.store.vault = FakeVault()
        with self.store.db:
            self.store.put('codex_model', 'short-value')
        backfill(self.store)
        settings = (self.store.directory / 'records' / 'settings.json').read_text()
        self.assertNotIn('short-value', settings)
        self.assertNotIn('codex_model', json.loads(settings))
        (self.store.directory / 'personal.md').write_text('short-value')
        records_documents.check(self.store)
        self.assertFalse((self.store.directory / 'records' / 'rules' / 'personal.md').exists())

    def test_commit_pass_restores_a_deleted_record_and_rewrites_deleted_configuration(self):
        job = self.store.task_create('-1:2', 'First')
        self.store.task_update(job['id'], status='done', summary='Verified result')
        asyncio.run(records.commit_tick(self.store, {}))
        missing, settings = records_journal.path(self.store.directory, job), self.store.directory / 'records' / 'settings.json'
        missing.unlink()
        settings.unlink()
        asyncio.run(records.commit_tick(self.store, {}))
        self.assertEqual(records_format.read(missing)[1]['outcome'], 'Verified result')
        self.assertTrue(settings.is_file())
        self.assertEqual(records_documents.check(self.store)['count'], 0)

    def test_record_redacts_before_writing_and_remains_consistent(self):
        token = 'sk-' + 'a' * 40
        job = self.store.task_create('-1:2', 'api_key=' + token)
        self.store.task_update(job['id'], 'cli', note='api_key=' + token)
        self.store.task_update(job['id'], status='done')
        filename = records_journal.path(self.store.directory, job)
        data, body = records_format.read(filename)
        self.assertEqual(data['title'], 'api_key=[redacted]')
        self.assertEqual(body['ask'], 'api_key=[redacted]')
        self.assertEqual(texts(self.store, job), ['api_key=[redacted]'])
        self.assertNotIn(token, filename.read_text())
        self.assertEqual(records_documents.check(self.store)['count'], 0)
        self.assertEqual(records_redact.redact('api_key=[redacted]')[1], 0)
        self.assertEqual(records_redact.redact('key=[redacted]`.')[1], 0)
        self.assertEqual(records_redact.redact('key=[redacted]extra')[1], 0)
        self.assertEqual(records_redact.redact('secret:\n- next item')[1], 0)
        self.assertEqual(records_redact.redact('CUSTOM_NAME=abcdefghijk'), ('CUSTOM_NAME=abcdefghijk', 0))

    def test_the_record_is_written_after_the_close_commits(self):
        job = self.store.task_create('-1:2', 'First')
        filename = records_journal.path(self.store.directory, job)
        replace = os.replace
        def observe(source, destination):
            self.assertFalse(self.store.db.in_transaction)
            self.assertEqual(Path(source).parent, filename.parent)
            self.assertEqual(self.store.task_get(job['id'])['status'], 'done')
            replace(source, destination)
        with patch('os.replace', side_effect=observe):
            self.store.task_update(job['id'], status='done')
        self.assertEqual(records_format.read(filename)[0]['status'], 'done')

    def status(self, job):
        return self.store.db.execute('SELECT status FROM tasks WHERE id=?', (job['id'],)).fetchone()[0]

    def test_disk_full_record_write_does_not_block_job_close(self):
        job = self.store.task_create('-1:2', 'First')
        def full(*args, **kwargs):
            raise OSError(errno.ENOSPC, 'No space left on device')
        with patch('os.fsync', side_effect=full):
            self.store.task_update(job['id'], 'cli', status='done', note='finished')
        self.assertEqual(self.status(job), 'done')

    def test_disk_full_record_write_does_not_block_job_create(self):
        def full(*args, **kwargs):
            raise OSError(errno.ENOSPC, 'No space left on device')
        with patch('os.fsync', side_effect=full):
            self.store.task_create('-1:2', 'Second')
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM tasks').fetchone()[0], 1)

    def test_unwritable_chat_folder_does_not_block_job_close(self):
        job = self.store.task_create('-1:2', 'First')
        folder = records_journal.path(self.store.directory, job).parent
        folder.mkdir(parents=True)
        os.chmod(folder, 0o500)
        self.addCleanup(os.chmod, folder, 0o700)
        self.store.task_update(job['id'], status='done')
        self.assertEqual(self.status(job), 'done')

    def test_a_rolled_back_close_writes_no_record(self):
        job = self.store.task_create('-1:2', 'First')
        with patch('coordinator.reactions.set_desired', side_effect=RuntimeError('later step')):
            with self.assertRaises(RuntimeError):
                self.store.task_update(job['id'], status='done')
        self.assertEqual(self.status(job), 'open')
        self.assertFalse(records_journal.path(self.store.directory, job).exists())

    def test_a_close_inside_an_outer_change_writes_its_record_when_that_change_commits(self):
        kept, undone = self.store.task_create('-1:2', 'Kept'), self.store.task_create('-1:2', 'Undone')
        with self.assertRaises(RuntimeError):
            with self.store.db:
                self.store.task_update(undone['id'], status='done')
                raise RuntimeError('later step')
        self.assertEqual(self.status(undone), 'open')
        with self.store.db:
            self.store.task_update(kept['id'], status='done')
            self.assertFalse(records_journal.path(self.store.directory, kept).exists())
        self.assertEqual(records_format.read(records_journal.path(self.store.directory, kept))[0]['status'], 'done')
        self.assertFalse(records_journal.path(self.store.directory, undone).exists())

    def test_chat_close_of_waiting_job_matches_check(self):
        job = self.store.task_create('-1:2', 'First')
        self.store.task_wait('-1:2', 'owner', 'Pick A or B', task=job['id'])
        self.assertEqual(self.store.task_get(job['id'])['status'], 'waiting')
        time.sleep(1.1)
        with self.store.transaction():
            self.store.wait_close_topic('-1:2')
        self.assertEqual(self.store.task_get(job['id'])['status'], 'dropped')
        result = records_documents.check(self.store)
        self.assertEqual(result['count'], 0, result)


    def test_a_failed_record_write_is_retried_by_the_next_pass(self):
        job = self.store.task_create('-1:2', 'Retry')
        with patch('coordinator.records_documents.write_close', side_effect=OSError('disk full')):
            self.store.task_update(job['id'], status='done')
        self.assertEqual(self.status(job), 'done')
        self.assertIsNone(self.store.task_iterations(job['id'])[0]['record'])
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM problems WHERE code='record-failed'").fetchone()[0], 1)
        self.assertEqual(records_documents.check(self.store)['differences'], [{'id': job['id'], 'round': 0, 'fields': ['unwritten']}])
        with patch('coordinator.sweeps.time.time', return_value=time.time() + 61):
            records_documents.write_closes(self.store)
        self.assertEqual(records_format.read(records_journal.path(self.store.directory, job))[0]['status'], 'done')
        self.assertIsNone(self.store.db.execute('SELECT 1 FROM sweep_failures').fetchone())
        self.assertEqual(records_documents.check(self.store)['count'], 0)

    def test_caps_only_change_record(self):
        job = self.store.task_create('-1:2', 'a' * 1200)
        self.store.task_update(job['id'], status='done')
        data, body = records_format.read(records_journal.path(self.store.directory, job))
        self.assertLess(len(data['title']), 1100)
        self.assertLessEqual(len(body['ask']), 4100)
        self.assertEqual(len(self.store.task_get(job['id'])['title']), 1200)

    def test_keep_save_records_reason_and_default_destination(self):
        job = self.store.task_create('-1:2', 'First')
        source = Path(self.temp.name) / 'proof.txt'
        source.write_text('proof')
        missing = control_api.call(self.store, 'keep.save', {'path': str(source), 'task': job['id']}, topic='-1:2')
        self.assertFalse(missing.ok)
        result = control_api.call(self.store, 'keep.save', {'path': str(source), 'task': job['id'],
                                  'reason': 'Owner asked for proof'}, topic='-1:2')
        self.assertTrue(result.ok, result.text)
        self.assertEqual(Path(result.data['locator'][4:]).read_text(), 'proof')
        self.store.task_update(job['id'], status='done')
        data, _ = records_format.read(records_journal.path(self.store.directory, job))
        self.assertEqual(data['links'], [{'locator': result.data['locator'], 'reason': 'Owner asked for proof'}])
        self.assertEqual(source.read_text(), 'proof')

    def test_keep_save_of_the_same_bytes_returns_the_earlier_save(self):
        job = self.store.task_create('-1:2', 'First')
        source = Path(self.temp.name) / 'proof.txt'
        source.write_text('proof')
        params = {'path': str(source), 'task': job['id'], 'reason': 'Owner proof'}
        first = control_api.call(self.store, 'keep.save', params, topic='-1:2')
        again = control_api.call(self.store, 'keep.save', dict(params, reason='Same proof'), topic='-1:2')
        self.assertTrue(again.ok, again.text)
        self.assertEqual(again.data, {'locator': first.data['locator'], 'duplicate': True})
        folder = Path(first.data['locator'][4:]).parent
        self.assertEqual(sorted(path.name for path in folder.iterdir() if path.name != 'MANIFEST.md'),
                         [Path(first.data['locator']).name])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM keep_links').fetchone()[0], 1)
        source.write_text('proof v2')
        changed = control_api.call(self.store, 'keep.save', params, topic='-1:2')
        self.assertNotEqual(changed.data['locator'], first.data['locator'])
        Path(changed.data['locator'][4:]).write_text('edited')
        moved = control_api.call(self.store, 'keep.save', params, topic='-1:2')
        self.assertNotIn('duplicate', moved.data)
        renamed = Path(self.temp.name) / 'copy.txt'
        renamed.write_text('proof')
        self.assertNotIn('duplicate', control_api.call(self.store, 'keep.save', dict(params, path=str(renamed)),
                                                       topic='-1:2').data)
        with patch.object(records_keep, 'keep_now', return_value=None):
            queued = control_api.call(self.store, 'keep.save', dict(params, path=str(renamed), to='dir:' + self.temp.name),
                                      topic='-1:2')
            repeat = control_api.call(self.store, 'keep.save', dict(params, path=str(renamed), to='dir:' + self.temp.name),
                                      topic='-1:2')
        self.assertEqual(repeat.data, {'queued': queued.data['queued'], 'duplicate': True})
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM keep_queue').fetchone()[0], 1)

    def test_keep_links_are_redacted_and_survive_restore(self):
        job = self.store.task_create('-1:2', 'First')
        source = Path(self.temp.name) / 'proof.txt'
        source.write_text('proof')
        secret = 'sk-' + 'a' * 40
        saved = control_api.call(self.store, 'keep.save', {'path': str(source), 'task': job['id'],
                                 'reason': 'token=' + secret}, topic='-1:2')
        self.assertTrue(saved.ok, saved.text)
        self.store.task_update(job['id'], status='done')
        filename = records_journal.path(self.store.directory, job)
        data, _ = records_format.read(filename)
        self.assertEqual(data['links'][0]['reason'], 'token=[redacted]')
        self.assertNotIn(secret, filename.read_text())
        self.assertEqual(records_documents.check(self.store)['count'], 0)
        records_documents.write_chats(self.store)
        restored = Store(Path(self.temp.name) / 'restored')
        self.addCleanup(restored.close)
        records_documents.restore(restored, self.store.directory / 'records')
        self.assertEqual(records_format.read(records_journal.path(restored.directory, job))[0]['links'], data['links'])
        self.assertEqual(records_documents.check(restored)['count'], 0)

    def test_keep_retry_recovers_missing_destinations(self):
        self.store.task_create('-1:2', 'First')
        root = Path(self.temp.name)
        source = root / 'proof.txt'
        source.write_text('proof')
        default = Path(records_keep.keep_destination(self.store, '-1:2')[4:])
        default.mkdir(parents=True)
        leaf = root / 'missing'
        for target, expected in ((leaf, leaf), (root / 'removed-worktree' / 'KEEP', default)):
            with self.subTest(target=target):
                with patch.object(records_keep, 'keep_now', return_value=None):
                    result = control_api.call(self.store, 'keep.save', {
                        'path': str(source), 'reason': 'Owner proof', 'to': 'dir:' + str(target)}, topic='-1:2')
                token = result.data['queued']
                records_keep.retry_keep(self.store)
                destination = expected / (token + '-proof.txt')
                self.assertTrue(destination.is_file(), 'Sweep did not deliver the queued proof')
                self.assertEqual(destination.read_text(), 'proof')
                self.assertEqual(self.store.db.execute('SELECT locator FROM keep_links WHERE id=?',
                                                       (token,)).fetchone()[0], 'dir:' + str(destination))
                self.assertIsNone(self.store.db.execute('SELECT 1 FROM keep_queue WHERE id=?', (token,)).fetchone())
        self.assertFalse((root / 'removed-worktree').exists())

    def test_keep_queue_retries_a_protected_snapshot(self):
        job = self.store.task_create('-1:2', 'First')
        source = Path(self.temp.name) / 'proof.txt'
        source.write_text('proof')
        target = Path(self.temp.name) / 'offline'
        target.write_text('Existing file blocks the directory')
        result = control_api.call(self.store, 'keep.save', {'path': str(source), 'task': job['id'],
                                  'reason': 'Owner asked for proof', 'to': 'dir:' + str(target)}, topic='-1:2')
        self.assertEqual(result.state, 'queued')
        snapshot = self.store.directory / 'keep' / 'queue' / ('%s-%s' % (job['id'], result.data['queued']))
        self.assertEqual(snapshot.read_text(), 'proof')
        source.rename(source.with_name('later.txt'))
        target.rename(target.with_name('previous-target'))
        target.mkdir()
        partial = target / (result.data['queued'] + '-proof.txt')
        partial.write_text('pro')
        [detail] = [row[0] for row in self.store.db.execute(
            "SELECT detail FROM problems WHERE area='records' AND code='keep-delivery-failed'")]
        self.assertRegex(detail, r'^item=%s failures=1 OSError: Destination directory is unavailable at '
                                 r'records_keep\.py:\d+ deliver_keep < ' % result.data['queued'])
        records_keep.retry_keep(self.store)
        self.assertEqual(partial.read_text(), 'pro')
        with self.store.db:
            self.store.db.execute('UPDATE sweep_failures SET retry=0')
        with patch('coordinator.records_keep.install_keep', side_effect=AssertionError('unexpected migration')):
            records_keep.retry_keep_in_thread(self.store.directory)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM keep_queue').fetchone()[0], 0)
        self.assertIsNone(self.store.db.execute('SELECT 1 FROM sweep_failures').fetchone())
        self.store.task_update(job['id'], status='done')
        data, _ = records_format.read(records_journal.path(self.store.directory, job))
        self.assertEqual(Path(data['links'][0]['locator'][4:]).read_text(), 'proof')

    def test_large_and_invalid_destination_refuse_with_clear_reason(self):
        job = self.store.task_create('-1:2', 'First')
        source = Path(self.temp.name) / 'large'
        with source.open('wb') as stream:
            stream.truncate(10 * 1024 * 1024 + 1)
        params = {'path': str(source), 'task': job['id'], 'reason': 'proof'}
        result = control_api.call(self.store, 'keep.save', params, topic='-1:2')
        self.assertFalse(result.ok)
        self.assertIn('large=true', result.text)
        result = control_api.call(self.store, 'keep.save', dict(params, to='unsupported:page'), topic='-1:2')
        self.assertFalse(result.ok)
        self.assertIn('absolute dir:', result.text)

    def test_week_old_queue_notifies_once_and_is_visible_in_status(self):
        from coordinator import controls
        job = self.store.task_create('-1:2', 'First')
        source = Path(self.temp.name) / 'proof.txt'
        source.write_text('proof')
        result = control_api.call(self.store, 'keep.save', {'path': str(source), 'task': job['id'],
                                  'reason': 'Owner asked for proof', 'to': 'dir:' + str(source / 'offline')}, topic='-1:2')
        self.assertEqual(result.state, 'queued')
        with self.store.db:
            self.store.db.execute('UPDATE keep_queue SET created=?', (time.time() - 8 * 86400,))
        self.assertIn('Keep queue: 1', controls._status_card(self.store, '-1:2'))
        records_keep.retry_keep(self.store)
        records_keep.retry_keep(self.store)
        count = self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE text LIKE '%has waited 7 days%'").fetchone()[0]
        self.assertEqual(count, 1)
        notice = self.store.db.execute("SELECT text FROM outbox WHERE text LIKE '%has waited 7 days%'").fetchone()[0]
        self.assertIn('keep.drop id=' + result.data['queued'], notice)

    def test_queue_follows_corrected_default_and_can_be_dropped(self):
        job = self.store.task_create('-1:2', 'First')
        root = workspaces.scratch(self.store, job['id'], create=True)
        source = root / 'proof'
        source.write_text('proof')
        missing = Path(self.temp.name) / 'missing'
        setting = control_api.call(self.store, 'keep.destination', {'to': 'dir:' + str(missing)}, topic='-1:2', source='telegram')
        self.assertFalse(setting.ok)
        old = Path(self.temp.name) / 'old'
        old.mkdir()
        self.assertTrue(control_api.call(self.store, 'keep.destination', {'to': 'dir:' + str(old)}, topic='-1:2', source='telegram').ok)
        old.rename(missing)
        old.write_text('Existing file blocks the directory')
        saved = control_api.call(self.store, 'keep.save', {'path': str(source), 'reason': 'proof'}, topic='-1:2')
        self.assertEqual(saved.state, 'queued')
        fixed = Path(self.temp.name) / 'fixed'
        fixed.mkdir()
        self.assertTrue(control_api.call(self.store, 'keep.destination', {'to': 'dir:' + str(fixed)}, topic='-1:2', source='telegram').ok)
        with self.store.db:
            self.store.db.execute('UPDATE sweep_failures SET retry=0')
        records_keep.retry_keep(self.store)
        self.assertEqual(len(list(fixed.iterdir())), 1)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM keep_queue').fetchone()[0], 0)
        saved = control_api.call(self.store, 'keep.save', {'path': str(source), 'reason': 'proof', 'to': 'dir:' + str(old)}, topic='-1:2')
        with self.store.db:
            self.store.db.execute('UPDATE sweep_failures SET retry=0')
        records_keep.retry_keep(self.store)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM keep_queue').fetchone()[0], 1)
        with patch.object(records_keep, 'QUEUE_COUNT_LIMIT', 1):
            refused = control_api.call(self.store, 'keep.save', {'path': str(source), 'reason': 'proof'}, topic='-1:2')
            self.assertFalse(refused.ok)
            self.assertIn('queue is full', refused.text)
        self.assertTrue(control_api.call(self.store, 'keep.drop', {'id': saved.data['queued']}, topic='-1:2').ok)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM keep_queue').fetchone()[0], 0)

    def test_project_default_and_byte_limit(self):
        project = Path(self.temp.name) / 'project'
        project.mkdir()
        with self.store.db:
            self.store.db.execute('UPDATE topics SET cwd=? WHERE id=?', (str(project), '-1:2'))
        self.store.task_create('-1:2', 'First')
        source = Path(self.temp.name) / 'proof'
        source.write_text('proof')
        with patch.object(records_keep, 'QUEUE_BYTES_LIMIT', 4):
            result = control_api.call(self.store, 'keep.save', {'path': str(source), 'reason': 'proof'}, topic='-1:2')
            self.assertFalse(result.ok)
        result = control_api.call(self.store, 'keep.save', {'path': str(source), 'reason': 'proof'}, topic='-1:2')
        self.assertTrue(result.ok)
        self.assertEqual(Path(result.data['locator'][4:]).parent, project / 'KEEP')

    def test_project_keep_manifest_records_delivery(self):
        project = Path(self.temp.name) / 'project'
        project.mkdir()
        with self.store.db:
            self.store.db.execute('UPDATE topics SET cwd=? WHERE id=?', (str(project), '-1:2'))
        job = self.store.task_create('-1:2', 'First')
        source = Path(self.temp.name) / 'proof.txt'
        source.write_text('proof')
        result = control_api.call(self.store, 'keep.save', {'path': str(source), 'reason': 'Owner proof',
                                  'task': job['id']}, topic='-1:2')
        self.assertTrue(result.ok, result.text)
        line = (project / 'KEEP' / 'MANIFEST.md').read_text().splitlines()
        self.assertEqual(len(line), 1)
        self.assertIn(Path(result.data['locator'][4:]).name, line[0])
        self.assertIn('Owner proof', line[0])
        self.assertIn('job %s' % job['id'], line[0])
        self.assertIn(str(source), line[0])
        self.assertIn(datetime.now(timezone.utc).date().isoformat(), line[0])

    def test_retry_cleans_only_unreferenced_queue_copies(self):
        job = self.store.task_create('-1:2', 'First')
        source = Path(self.temp.name) / 'proof'
        source.write_text('proof')
        result = control_api.call(self.store, 'keep.save', {'path': str(source), 'reason': 'proof',
                                  'to': 'dir:' + str(source / 'offline')}, topic='-1:2')
        folder = self.store.directory / 'keep' / 'queue'
        live = folder / ('%s-%s' % (job['id'], result.data['queued']))
        stray = folder / ('2-' + 'a' * 32)
        temporary = folder / ('.' + 'b' * 32)
        other = folder / 'owner-file'
        for item in (stray, temporary, other):
            item.write_text('proof')
        records_keep.retry_keep(self.store)
        self.assertTrue(live.exists())
        self.assertTrue(other.exists())
        self.assertFalse(stray.exists())
        self.assertFalse(temporary.exists())

    def test_outcome_is_the_last_worker_result_and_is_capped(self):
        job = self.store.task_create('-1:2', 'First')
        with self.store.db:
            worker = self.store.db.execute("""INSERT INTO workers(task,topic,provider,prompt,created,updated)
                VALUES (?,?,'codex','work',1,1)""", (job['id'], job['topic'])).lastrowid
            self.store.db.execute("""INSERT INTO messages(topic,kind,text,source_worker,created,updated)
                VALUES (?,'worker_result',?,?,1,1)""", (job['topic'], json.dumps({'text': 'result' * 834}), worker))
        self.store.task_update(job['id'], status='done')
        data, body = records_format.read(records_journal.path(self.store.directory, job))
        self.assertTrue(body['outcome'].endswith('…[+1004 chars]'))
        self.assertEqual(records_documents.check(self.store)['count'], 0)

    def test_clone_restore_reads_each_closed_round_and_skips_open_records(self):
        job = self.store.task_create('-1:2', 'First')
        self.store.task_update(job['id'], status='done', summary='Round one.')
        self.store.task_update(job['id'], status='open')
        self.store.task_update(job['id'], status='dropped', note='Round two dropped')
        opened = self.store.task_create('-1:2', 'Still open')
        closed = self.store.task_create('-1:2', 'Finished', parent=job['id'])
        control_api.call(self.store, 'tasks.update', {'task': closed['id'], 'status': 'done', 'delivered': 'Done.',
                         'decisions': [{'decision': 'A', 'why': 'B'}], 'open': ['C']}, source='mcp', topic='-1:2')
        backfill(self.store)
        source = self.store.directory / 'records'
        old = records_format.render(dict(id=opened['id'], uid=opened['uid'], chat='-1:2', number=opened['number'], title='Still open',
                                  status='open', created=1.0), dict(ask='Still open', outcome='', decisions=[], open=[]))
        records_journal.path(self.store.directory, opened).write_text(old.replace('## Delivered', '## Outcome'))
        subprocess.run(['git', 'init', '-q', str(source)], check=True)
        subprocess.run(['git', '-C', str(source), 'add', '.'], check=True)
        subprocess.run(['git', '-C', str(source), '-c', 'user.name=Test', '-c', 'user.email=test@example.invalid',
                        'commit', '-qm', 'records'], check=True)
        clone = Path(self.temp.name) / 'clone'
        subprocess.run(['git', 'clone', '-q', str(source), str(clone)], check=True)
        recovered = Store(Path(self.temp.name) / 'restored')
        self.addCleanup(recovered.close)
        self.assertEqual(records_documents.restore(recovered, clone), {'records': 3, 'jobs': 2, 'skipped': 1, 'topics': 1})
        self.assertIsNone(recovered.task_get(opened['id']))
        self.assertEqual(recovered.task_get(job['id'])['status'], 'dropped')
        self.assertEqual([(row['k'], row['outcome'], row['summary']) for row in recovered.task_iterations(job['id'])],
                         [(0, 'done', 'Round one.'), (1, 'dropped', 'Round two dropped')])
        self.assertEqual(recovered.task_get(closed['id'])['parent'], job['id'])
        self.assertEqual([tuple(row) for row in recovered.db.execute('SELECT task,k,kind,text FROM close_items ORDER BY id')],
                         [(closed['id'], 0, 'decision', 'A'), (closed['id'], 0, 'open', 'C')])
        self.assertEqual(recovered.topic('-1:2')['enabled'], 0)
        self.assertEqual(recovered.db.execute('SELECT COUNT(*) FROM messages').fetchone()[0], 0)
        self.assertEqual(records_documents.check(recovered)['count'], 0, records_documents.check(recovered))

    def test_reviewer_cases_preserve_prose(self):
        sha = 'f74ee5dd5f7ebff280a84e56c1ab976406047f7c'
        job = self.store.task_create('-1:2', 'Key commit: ' + sha)
        for line in ('x' * 265 + ' token=' + 'aB7' * 20, 'We checked the key', 'result: everything-passed'):
            self.store.task_update(job['id'], 'cli', note=line)
        self.store.task_update(job['id'], status='done')
        data, body = records_format.read(records_journal.path(self.store.directory, job))
        self.assertEqual(data['title'], 'Key commit: ' + sha)
        self.assertEqual(texts(self.store, job)[1:], ['We checked the key', 'result: everything-passed'])
        self.assertTrue(texts(self.store, job)[0].endswith('token=[redacted]'))
        records_documents.write_chats(self.store)
        self.assertEqual(records.sync(self.store.directory)['blocked'], [])

    def test_high_confidence_rules_and_individual_notes(self):
        sha = 'f74ee5dd5f7ebff280a84e56c1ab976406047f7c'
        prose = 'Key commit: ' + sha + '\nRun basic checks\nKeyError: missing-field-name'
        self.assertEqual(records_redact.redact(prose), (prose, 0))
        secret = 'aB7' * 12
        self.assertEqual(records_redact.redact('token=' + secret)[0], 'token=[redacted]')
        self.assertEqual(records_redact.redact('token=ordinary')[1], 0)
        self.assertEqual(records_redact.redact('bearer aaaaaaaaaaaaaaaaaaaaa')[1], 0)
        self.assertEqual(records_redact.redact('bearer internationalization')[1], 0)
        self.assertEqual(records_redact.redact('bearer abcdefghijklmnopqrstuvwxyz')[1], 1)
        self.assertEqual(records_redact.redact('bearer ' + secret)[1], 1)

    @unittest.skipUnless(shutil.which('gitleaks'), 'gitleaks required')
    def test_rules_names_only_assignment_commits_through_both_scanners(self):
        root = self.store.directory / 'records'
        rules = root / 'rules'
        rules.mkdir(parents=True, exist_ok=True)
        name = 'rules/chat-0123456789abcdef.md'
        example = ('Declare secrets by name (e.g. SERVICE_API_TOKEN=SOME_VAULT_NAME).\n'
                   'Use (SERVICE_API_TOKEN=WORK_SERVICE_ACCOUNT_TOKEN_NAME).\n')
        (root / name).write_text(example)
        result = records.sync(self.store.directory)
        self.assertEqual(result['blocked'], [])
        self.assertEqual(result['commits'], 1)
        committed = subprocess.check_output(['git', '-C', str(root), 'show', 'HEAD:' + name], text=True)
        self.assertTrue(committed == example)

    def test_rules_real_token_still_blocks_the_commit(self):
        root = self.store.directory / 'records'
        (root / 'rules').mkdir(parents=True, exist_ok=True)
        name = 'rules/chat-0123456789abcdef.md'
        (root / name).write_text('SERVICE_API_TOKEN=' + fake_pat() + '\n')
        result = records.sync(self.store.directory)
        self.assertEqual(result['blocked'], ['rules/chat-0123456789abcdef'])
        self.assertEqual(result['commits'], 0)

    def test_rules_name_exception_keeps_tokens_and_other_files_blocked(self):
        example = 'SERVICE_API_TOKEN=WORK_SERVICE_ACCOUNT_TOKEN_NAME'
        rule = 'rules/chat-0123456789abcdef.md'
        self.assertFalse(records_redact.scan_content(example, rule))
        self.assertTrue(records_redact.scan_content(example, 'chat-0123456789abcdef/0001.md'))
        for secret in (fake_pat(), 'AKIA' + 'A' * 16):
            text = 'SERVICE_API_TOKEN=' + secret
            self.assertTrue(records_redact.scan_content(text, rule))

    @unittest.skipUnless(shutil.which('gitleaks'), 'gitleaks required')
    def test_gitleaks_still_blocks_a_real_token_in_rules(self):
        root = self.store.directory / 'records'
        (root / 'rules').mkdir(parents=True, exist_ok=True)
        (root / 'rules' / 'chat-0123456789abcdef.md').write_text('API_TOKEN=' + fake_pat() + '\n')
        with patch.object(records_redact, 'scan_content', return_value=False):
            result = records.sync(self.store.directory)
        self.assertEqual(result['blocked'], ['rules/chat-0123456789abcdef'])
        self.assertEqual(result['commits'], 0)

    def test_generic_gitleaks_prose_exception_does_not_hide_token(self):
        def report(line):
            return json.dumps([{'RuleID': 'generic-api-key', 'File': 'record.md',
                                'StartLine': 1, 'StartColumn': 1, 'EndColumn': len(line)}])
        prose = 'Key facts: ordinary-english-description'
        self.assertIsNone(records_redact.gitleaks_blocked(report(prose), lambda finding: prose))
        sensitive = 'Key facts: ghp_' + 'Ab7' * 12
        self.assertEqual(records_redact.gitleaks_blocked(report(sensitive), lambda finding: sensitive), 'record.md')
        with self.assertRaises(RuntimeError):
            records_redact.gitleaks_blocked('[]', lambda finding: '')

    def test_hex_credentials_remain_redacted(self):
        keys = ('API_KEY', 'github_token')
        values = ('0123456789abcdef' * 4, '0123456789abcdef' * 2 + '01234567')
        for key, value in zip(keys, values):
            with self.subTest(key=key):
                self.assertEqual(records_redact.redact(key + ': ' + value)[1], 1)

    def test_known_token_formats_are_redacted(self):
        values = ['sk-' + 'a' * 20, 'ghp_' + 'a' * 20, 'gho_' + 'a' * 20,
                  'github_pat_' + 'a' * 20, 'xoxb-' + 'a' * 20, 'AKIA' + 'A' * 16,
                  'AIza' + 'a' * 30, 'glpat-' + 'a' * 20,
                  'eyJ' + 'a' * 10 + '.' + 'a' * 10 + '.' + 'a' * 10,
                  '-----BEGIN PRIVATE KEY-----\nsynthetic\n-----END PRIVATE KEY-----']
        for index, value in enumerate(values):
            with self.subTest(format=index):
                self.assertEqual(records_redact.redact(value), ('[redacted]', 1))

    def test_large_commit_does_not_starve_event_loop(self):
        rules = self.store.directory / 'records' / 'rules'
        rules.mkdir(parents=True)
        (rules / 'personal.md').write_text(('ordinary safe text ' * 40 + '\n') * 6000)
        async def run():
            task = asyncio.create_task(records.sync_async(self.store.directory))
            largest = 0
            ticks = 0
            while not task.done():
                start = time.monotonic()
                await asyncio.sleep(0.01)
                largest = max(largest, time.monotonic() - start)
                ticks += 1
            self.assertEqual((await task)['commits'], 1)
            self.assertGreater(ticks, 5)
            self.assertLess(largest, 0.3)
        asyncio.run(run())

    @unittest.skipUnless(shutil.which('gitleaks'), 'gitleaks required')
    @unittest.skipUnless(shutil.which('gitleaks'), 'gitleaks required')
    def test_gitleaks_blocks_only_the_job_with_a_finding(self):
        clean = self.store.task_create('-1:2', 'First')
        dirty = self.store.task_create('-1:2', 'Second')
        for job in (clean, dirty):
            self.store.task_update(job['id'], status='done')
        secret = fake_pat()
        with records_journal.path(self.store.directory, dirty).open('a') as stream:
            stream.write('> GITHUB=' + secret + '\n')
        records_documents.write_chats(self.store)
        with patch('coordinator.records_redact.scan_content', return_value=False):
            result = records.sync(self.store.directory)
        self.assertEqual(result['blocked'], [str(records_journal.path(self.store.directory, dirty).with_suffix('').relative_to(
            self.store.directory / 'records'))])
        self.assertEqual(result['commits'], 1)
        log = subprocess.check_output(['git', '-C', str(self.store.directory / 'records'), 'log', '-p'], text=True)
        self.assertNotIn(secret, log)
        self.assertIn('First', log)

    @unittest.skipUnless(shutil.which('gitleaks'), 'gitleaks required')
    def test_record_redacts_secret_before_writing_and_commits(self):
        token = 'sk-' + 'a' * 40
        job = self.store.task_create('-1:2', 'Protect records')
        self.store.task_update(job['id'], 'cli', note='api_key=' + token)
        self.store.task_update(job['id'], 'cli', note='key=' + 'aB7' * 16)
        self.store.task_update(job['id'], status='done', summary='Used api_key=' + token)
        filename = records_journal.path(self.store.directory, job)
        self.assertEqual(texts(self.store, job), ['api_key=[redacted]', 'key=' + 'aB7' * 16])
        self.assertNotIn(token, filename.read_text())
        self.assertEqual(records_documents.check(self.store)['count'], 0)
        records_documents.write_chats(self.store)
        result = records.sync(self.store.directory)
        self.assertEqual(result['blocked'], [])
        self.assertTrue(result['sha'])

    def test_closed_redacted_record_and_restore(self):
        token = 'sk-' + 'a' * 40
        job = self.store.task_create('-1:2', 'x' * 295 + token)
        self.store.task_update(job['id'], 'cli', status='done', note='api_key=' + token)
        data, body = records_format.read(records_journal.path(self.store.directory, job))
        self.assertEqual(data['status'], 'done')
        self.assertEqual(records_documents.check(self.store)['count'], 0)
        records_documents.write_chats(self.store)
        recovered = Store(Path(self.temp.name) / 'closed-restored')
        self.addCleanup(recovered.close)
        records_documents.restore(recovered, self.store.directory / 'records')
        self.assertEqual(recovered.task_get(job['id'])['status'], 'done')
        self.assertEqual(records_documents.check(recovered)['count'], 0)

class TaskLinkTests(RecordCase):
    def test_links_cycles_ready_and_replacement_event(self):
        from coordinator import control_api
        first = self.store.task_create('-1:2', 'First')
        second = self.store.task_create('-1:2', 'Second')
        def link(task, kind, target):
            return control_api.call(self.store, 'tasks.link', {'task': task, 'kind': kind, 'to': target})
        self.assertTrue(link(first['id'], 'related', second['id']).ok)
        self.assertEqual(len(control_api.call(self.store, 'tasks.get', {'task': second['id']}).data['links']), 1)
        self.assertFalse(link(first['id'], 'related', first['id']).ok)
        self.assertTrue(link(first['id'], 'blocked_by', second['id']).ok)
        self.assertFalse(link(second['id'], 'blocked_by', first['id']).ok)
        self.assertTrue(link(first['id'], 'replaces', second['id']).ok)
        self.store.task_update(first['id'], status='done')
        self.store.task_update(first['id'], status='done')
        events = self.store.db.execute("SELECT text FROM messages WHERE kind='event' AND topic=?", ('-1:2',)).fetchall()
        self.assertEqual(len(events), 1)
        self.assertIn(str(second['id']), events[0][0])
        data, _ = records_format.read(records_journal.path(self.store.directory, first))
        self.assertEqual(data['replaces'], [second['id']])


class OpenItemTests(RecordCase):
    def close(self, job, topic='-1:2', **fields):
        return control_api.call(self.store, 'tasks.update', dict(task=job['id'], status='done', delivered='No PR: test.',
                                                               decisions=[], **fields), source='mcp', topic=topic)

    def test_open_items_list_promote_and_dismiss(self):
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('-2:3',-2,3,'Other','')")
        parent = self.store.task_create('-1:2', 'Parent')
        self.assertTrue(self.close(parent, open=['Measure the push time', 'Check the alarm']).ok)
        other = self.store.task_create('-2:3', 'Other')
        self.assertTrue(self.close(other, topic='-2:3', open=['Elsewhere']).ok)
        def call(op, params, **options):
            return control_api.call(self.store, op, params, **dict(dict(source='mcp', topic='-1:2'), **options))
        listed = call('open.list', {})
        self.assertEqual(listed.text.splitlines()[0], '2 open items in this chat.')
        first, second = [row['id'] for row in listed.data]
        self.assertRegex(listed.text.splitlines()[1], r'^item %d · job %d \(1\) · 0d · Measure the push time$' % (first, parent['id']))
        self.assertEqual(records_journal.open_count(self.store, '-1:2'), 2)
        from coordinator import controls
        self.assertIn('Open items: 2', controls._status_card(self.store, '-1:2'))
        self.assertEqual(len(control_api.call(self.store, 'open.list', {}).data), 3)
        with self.store.db:
            worker = self.store.db.execute("INSERT INTO workers(task,topic,provider,prompt,created,updated) VALUES (?,?,'codex','x',1,1)",
                                           (parent['id'], '-1:2')).lastrowid
        for op, params in (('open.dismiss', {'item': first, 'why': 'x'}), ('tasks.create', {'title': 'X', 'item': first})):
            self.assertFalse(control_api.call(self.store, op, params, source_worker=worker).ok)
        elsewhere = call('open.list', {}, topic='-2:3').data[0]['id']
        self.assertIn('another chat', call('open.dismiss', {'item': elsewhere, 'why': 'x'}).text)
        self.assertIn('another chat', call('tasks.create', {'title': 'X', 'item': elsewhere}).text)
        self.assertFalse(call('open.dismiss', {'item': first}).ok)
        created = call('tasks.create', {'title': 'Measure push', 'item': first})
        self.assertTrue(created.ok, created.text)
        self.assertTrue(created.text.endswith('\n1 open items in this chat: open.list'), created.text)
        job = self.store.task_get(created.data['id'])
        self.assertEqual((job['parent'], job['topic']), (parent['id'], '-1:2'))
        self.assertIn('From open item %d of job %d: Measure the push time' % (first, parent['id']), job['notes'])
        self.assertEqual(tuple(self.store.db.execute('SELECT state,job FROM close_items WHERE id=?', (first,)).fetchone()),
                         ('promoted', job['id']))
        self.assertIn('already promoted', call('tasks.create', {'title': 'Again', 'item': first}).text)
        self.assertTrue(call('open.dismiss', {'item': second, 'why': 'Not needed after PR 5'}).ok)
        self.assertEqual(tuple(self.store.db.execute('SELECT state,why FROM close_items WHERE id=?', (second,)).fetchone()),
                         ('dismissed', 'Not needed after PR 5'))
        self.assertEqual(call('open.list', {}).text, '0 open items in this chat.')

class LinkRestoreTests(RecordCase):
    def test_restore_preserves_all_link_kinds_across_chats(self):
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('-1:3',-1,3,'Other','')")
        first = self.store.task_create('-1:2', 'First')
        second = self.store.task_create('-1:3', 'Second')
        for kind in ('blocked_by', 'discovered_from', 'related', 'replaces'):
            self.store.task_link(first['id'], second['id'], kind)
        links = control_api.call(self.store, 'tasks.get', {'task': second['id']}).data['links']
        self.assertEqual({row['kind'] for row in links}, {'blocked_by', 'discovered_from', 'related', 'replaces'})
        self.store.task_update(first['id'], status='done')
        self.store.task_update(second['id'], status='done')
        events = self.store.db.execute("SELECT topic,text FROM messages WHERE kind='event' ORDER BY topic").fetchall()
        self.assertEqual([row['topic'] for row in events], ['-1:2', '-1:3'])
        self.assertTrue(all(str(second['id']) in row['text'] for row in events))
        backfill(self.store)
        recovered = Store(Path(self.temp.name) / 'restored-links')
        self.addCleanup(recovered.close)
        records_documents.restore(recovered, self.store.directory / 'records')
        rows = recovered.db.execute('SELECT task,target,kind FROM task_links ORDER BY kind').fetchall()
        self.assertEqual([(row[0], row[1], row[2]) for row in rows],
                         [(first['id'], second['id'], kind) for kind in ('blocked_by', 'discovered_from', 'related', 'replaces')])
        self.assertEqual(records_documents.check(recovered)['count'], 0)

    def test_old_records_default_new_link_fields(self):
        job = self.store.task_create('-1:2', 'Old')
        self.store.task_update(job['id'], status='done')
        filename = records_journal.path(self.store.directory, job)
        filename.write_text('\n'.join(line for line in filename.read_text().split('\n')
                                      if not line.startswith(('discovered_from: ', 'related: ', 'replaces: '))))
        data, _ = records_format.read(filename)
        self.assertEqual([data[key] for key in ('discovered_from', 'related', 'replaces')], [[], [], []])


class JournalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        environment = {key: value for key, value in os.environ.items()
                       if key not in ('TORII_WORKER_ID', 'TORII_TASK_ID')}
        environment['HOME'] = self.temp.name
        env_patch = patch.dict(os.environ, environment, clear=True)
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self.store = Store(Path(self.temp.name) / 'state')
        self.addCleanup(lambda: self.store.close())
        with self.store.db:
            self.store.put('owner', 7)
            self.store.put('group', -1)
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('-1:2',-1,2,'Test','',1)")
        self.job = self.store.task_create('-1:2', 'First')

    def note(self, text, **kwargs):
        return control_api.call(self.store, 'tasks.note', {'task': self.job['id'], 'text': text}, **kwargs)

    def rows(self):
        return self.store.db.execute('SELECT COUNT(*) FROM task_journal WHERE task=?', (self.job['id'],)).fetchone()[0]

    def test_twenty_processes_add_whole_notes_with_worker_author(self):
        worker = self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,created,updated)
            VALUES (?,?,?,?,?,?)''', (self.job['id'], '-1:2', 'codex', 'Work', 1, 1)).lastrowid
        self.store.db.commit()
        env = dict(os.environ, TORII_WORKER_ID=str(worker), TORII_TASK_ID=str(self.job['id']),
                   PYTHONPATH=str(Path(__file__).resolve().parents[1]))
        command = [sys.executable, '-m', 'coordinator', '--state-dir', str(self.store.directory), 'ctl', 'call', 'tasks.note',
                   'task=%d' % self.job['id']]
        processes = [subprocess.Popen(command + ['text=note %02d ' % index + 'x' * 1500], env=env,
                                      stdout=subprocess.PIPE, stderr=subprocess.PIPE) for index in range(20)]
        for process in processes:
            output, error = process.communicate(timeout=120)
            self.assertEqual(process.returncode, 0, output + error)
        entries = records_journal.journal(self.store, self.job['id'])
        self.assertEqual(sorted(entry['text'][:7] for entry in entries), ['note %02d' % index for index in range(20)])
        self.assertEqual({entry['by'] for entry in entries}, {'worker:%d' % worker})
        self.assertTrue(all(len(entry['text']) == 1508 for entry in entries))
        self.assertFalse(records_journal.journal_path(self.store.directory, self.job).exists())

    def test_authors_follow_the_caller(self):
        self.assertTrue(self.note('cli').ok)
        self.assertTrue(self.note('mcp', source='mcp', topic='-1:2').ok)
        self.assertTrue(self.note('program', from_name='Lane').ok)
        worker = self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,created,updated)
            VALUES (?,?,?,?,?,?)''', (self.job['id'], '-1:2', 'codex', 'Work', 1, 1)).lastrowid
        self.assertTrue(self.note('worker', source_worker=worker).ok)
        self.assertTrue(control_api.call(self.store, 'tasks.update', {'task': self.job['id'], 'note': 'update'},
                                         source='mcp', topic='-1:2').ok)
        self.assertEqual([(entry['by'], entry['text']) for entry in records_journal.journal(self.store, self.job['id'])],
                         [('cli', 'cli'), ('coordinator:Test', 'mcp'), ('program:Lane', 'program'),
                          ('worker:%d' % worker, 'worker'), ('coordinator:Test', 'update')])
        self.assertEqual(self.store.task_get(self.job['id'])['notes'], 'update')
        fetched = control_api.call(self.store, 'tasks.get', {'task': self.job['id']}).data
        self.assertNotIn('journal', fetched)
        self.assertEqual([entry['text'] for entry in fetched['entries']], ['cli', 'mcp', 'program', 'worker', 'update'])

    def test_a_note_and_its_row_roll_back_together(self):
        with self.assertRaises(RuntimeError):
            with self.store.transaction():
                self.store.task_note(self.job['id'], 'kept nowhere', 'cli', blob=True)
                raise RuntimeError('later step failed')
        self.assertEqual((self.rows(), self.store.task_get(self.job['id'])['notes']), (0, None))
        with patch.object(records_journal, 'journal_add', side_effect=sqlite3.OperationalError('disk I/O error')):
            with self.assertRaises(sqlite3.OperationalError):
                self.store.task_note(self.job['id'], 'kept nowhere', 'cli', blob=True)
        self.assertEqual((self.rows(), self.store.task_get(self.job['id'])['notes']), (0, None))
        self.assertIsNone(self.store.db.execute("SELECT 1 FROM problems WHERE code='journal-failed'").fetchone())

    def test_planted_tokens_are_stored_redacted_with_a_count(self):
        secrets = Path(self.temp.name) / '.config' / 'torii-secrets'
        secrets.mkdir(parents=True)
        (secrets / 'vendor.token').write_text('plainvaluewithoutanyshape\n')
        token = 'sk-' + 'a' * 40
        with patch('coordinator.store._secret_homes', return_value={Path(self.temp.name)}):
            result = self.note('used %s and plainvaluewithoutanyshape' % token)
        self.assertTrue(result.ok, result.text)
        self.assertEqual(texts(self.store, self.job), ['used [redacted] and [token]'])
        self.assertEqual(result.data['redacted'], 2)
        self.assertIn('2 secret-like values were redacted', result.text)

    def test_note_length_limit_and_torii_notes_are_cut(self):
        refused = self.note('x' * 2001)
        self.assertEqual((refused.ok, refused.state), (False, 'refused'))
        self.assertIn('results/', refused.text)
        self.assertEqual(self.rows(), 0)
        self.assertTrue(self.note('x' * 2000).ok)
        self.store.task_note(self.job['id'], 'y' * 2500, 'coordinator:Test')
        self.assertEqual(texts(self.store, self.job)[-1], 'y' * 2000 + '…[+500 chars]')
        self.assertEqual(self.store.task_get(self.job['id'])['notes'], 'y' * 2500)

    def test_torii_housekeeping_stays_out_of_the_journal(self):
        self.store.task_note(self.job['id'], 'Idle trim at 2026-11-21 freed 0 bytes of dependency, build and cache output.')
        self.store.task_note(self.job['id'], 'Worker 7 runs on Claude Opus 5.5.')
        self.assertEqual(self.rows(), 0)
        self.assertIn('Idle trim', self.store.task_get(self.job['id'])['notes'])

    def test_journal_writers_are_on_the_allowlist(self):
        import ast
        allowed = {('control_api.py', 'op_tasks_create'), ('control_api.py', 'op_tasks_note'),
                   ('control_api.py', 'op_telegram_send'), ('store.py', '_task_update'),
                   ('records_journal.py', 'record_result')}
        found = set()
        for source in sorted((Path(__file__).resolve().parents[1] / 'coordinator').rglob('*.py')):
            tree = ast.parse(source.read_text(encoding='utf-8'))
            for function in ast.walk(tree):
                if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    continue
                for call in ast.walk(function):
                    if not isinstance(call, ast.Call):
                        continue
                    name = getattr(call.func, 'attr', None) or getattr(call.func, 'id', None)
                    authored = name == 'task_note' and (len(call.args) > 2 or any(k.arg == 'by' for k in call.keywords))
                    if name == 'system_entry' or authored:
                        found.add((source.name, function.name))
        self.assertEqual(found - allowed, set(), 'A new journal writer must be an agent action, not Torii housekeeping.')

    def test_result_entry_keeps_only_the_final_report(self):
        with self.store.db:
            worker = self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,created,updated)
                VALUES (?,?,?,?,?,?)''', (self.job['id'], '-1:2', 'claude', 'Work', 1, 1)).lastrowid
        text = ('Still running the gate.\n\nLater, after a background task finished (2 earlier notes left out): '
                'Gate passed. PR https://github.com/o/r/pull/9')
        self.store.worker_complete(worker, {'success': True, 'text': text})
        records_journal.result_entries_in_thread(self.store.directory)
        self.assertEqual(texts(self.store, self.job), ['Gate passed. PR https://github.com/o/r/pull/9'])
        self.assertEqual(records_journal.final_text('Only one report'), 'Only one report')

    def test_a_worker_result_is_recorded_once_with_only_new_keep_items(self):
        old = {'path': 'dir:/old', 'reason': 'old proof'}
        new = {'path': 'dir:/new', 'reason': 'new proof'}
        records_journal.journal_add(self.store, self.job['id'], [dict(at='x', by='torii', kind='result', text='old result',
                                                              storage={'kept': [dict(old, bytes=10)]})])
        for folder, size in (('scratch', 1), ('worktrees', 2), ('results', 3)):
            directory = self.store.directory / folder / ('task-%d' % self.job['id'])
            directory.mkdir(parents=True, exist_ok=True)
            (directory / 'proof').write_bytes(b'x' * size)
        with self.store.db:
            for item in (old, new):
                self.store.db.execute('INSERT INTO keep_links VALUES (?,?,?,?)',
                                      (item['path'], self.job['id'], item['path'], item['reason']))
        for text in ('first result', 'second result'):
            with self.store.db:
                worker = self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,created,updated)
                    VALUES (?,?,?,?,?,?)''', (self.job['id'], '-1:2', 'codex', 'Work', 1, 1)).lastrowid
            self.store.worker_complete(worker, {'success': True, 'text': text})
            pending = [dict(row) for row in self.store.db.execute("""SELECT q.message,q.worker,w.task,m.text
                FROM worker_ledger_pending q JOIN workers w ON w.id=q.worker JOIN messages m ON m.id=q.message""")]
            records_journal.result_entries_in_thread(self.store.directory)
            for row in pending:
                with self.store.transaction():
                    self.store.db.execute('INSERT OR IGNORE INTO worker_ledger_pending(message,worker) VALUES (?,?)',
                                          (row['message'], row['worker']))
                records_journal.record_result(self.store, row)
        entries = records_journal.journal(self.store, self.job['id'])
        self.assertEqual([entry['text'] for entry in entries], ['old result', 'first result', 'second result'])
        self.assertEqual(entries[0]['storage']['kept'], [dict(old, bytes=10)])
        sizes = dict(scratch=1, worktree=2, results=3, kept_count=2)
        self.assertEqual(entries[1]['storage'], dict(sizes, kept_added=[new]))
        self.assertEqual(entries[2]['storage'], sizes)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM worker_ledger_pending').fetchone()[0], 0)

    def test_restore_reads_legacy_journal_files_with_parts_and_a_torn_line(self):
        self.store.task_update(self.job['id'], status='done')
        backfill(self.store)
        target = records_journal.journal_path(self.store.directory, self.job)
        lines = [json.dumps(dict(at='x', by='cli', kind=kind, text=text, **extra)) for kind, text, extra in
                 [('note', 'first', {}), ('vote', 'later kind', {}), ('report', 'outcome', {'outbox': 4}),
                  ('note', 'peer', {'via': 'b#1'})]]
        target.write_text(lines[0] + '\n' + lines[1] + '\n{"at":"x","by":"cli","kind":"note","te')
        target.with_name(target.stem + '.2.jsonl').write_text(lines[3] + '\n')
        target.with_name(target.stem + '.1.jsonl').write_text(lines[2] + '\n')
        restored = Store(self.store.directory.parent / 'restored')
        self.addCleanup(restored.close)
        records_documents.restore(restored, self.store.directory / 'records')
        self.assertEqual(records_journal.journal(restored, self.job['id']),
                         [dict(at='x', by='cli', kind='note', text='first'), dict(at='x', by='cli', kind='report', text='outcome', outbox=4),
                          dict(at='x', by='cli', kind='note', text='peer', via='b#1')])
        self.assertEqual(restored.task_get(self.job['id'])['notes'], 'first\npeer')

class LedgerCase(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = Store(Path(self.temp.name) / 'state')
        self.addCleanup(lambda: self.store.close())
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('-1:2',-1,2,'Test','')")
        self.root = self.store.directory / 'records'

    def git(self, *args):
        return subprocess.run(['git', '-C', str(self.root), *args], check=True, capture_output=True, text=True).stdout

    def commits(self):
        return self.git('log', '--format=%s').splitlines()

    def files(self, revision='HEAD'):
        return self.git('show', '--name-only', '--format=', revision).split()

    def relative(self, job, suffix='.md'):
        return str(records_journal.path(self.store.directory, job).with_suffix(suffix).relative_to(self.root))

    def tick(self):
        records_documents.write_chats(self.store)
        return records.sync(self.store.directory)


class CommitterTests(LedgerCase):
    def closed(self, title, **fields):
        job = self.store.task_create('-1:2', title)
        self.store.task_update(job['id'], status='done', **fields)
        return self.store.task_get(job['id'])

    def test_first_run_is_one_import_commit_then_one_commit_per_pass(self):
        first = self.closed('First')
        second = self.store.task_create('-1:2', 'Second')
        self.store.task_update(second['id'], 'cli', note='old')
        result = self.tick()
        self.assertEqual((result['commits'], self.commits()), (1, ['Import records']))
        self.assertEqual(sorted(self.files()), sorted(['chats.yaml', self.relative(first)]))
        self.store.task_update(second['id'], status='done', stage='merged')
        third = self.closed('Third')
        result = self.tick()
        self.assertEqual(result['commits'], 1)
        self.assertEqual(self.commits()[0], 'Close 2 jobs')
        body = self.git('log', '-1', '--format=%b').strip().splitlines()
        self.assertEqual(sorted(body), sorted(['job %d done merged: Second' % second['id'], 'job %d done: Third' % third['id']]))
        self.assertEqual(self.git('log', '--format=%H', '--grep=job %d ' % second['id']).split(), [self.git('rev-parse', 'HEAD').strip()])
        self.assertEqual(sorted(self.files()), sorted([self.relative(second), self.relative(third)]))
        self.assertEqual(self.git('status', '--porcelain', '--', '*.md', '*.jsonl', 'chats.yaml'), '')

    def test_many_changes_in_one_pass_make_one_commit_and_no_change_makes_none(self):
        job = self.store.task_create('-1:2', 'First')
        others = [self.store.task_create('-1:2', 'Other %d' % index) for index in range(3)]
        self.tick()
        self.store.task_update(job['id'], title='One')
        self.store.task_update(job['id'], 'cli', note='Two')
        self.store.task_update(job['id'], stage='ready')
        for other in others:
            self.store.task_update(other['id'], 'cli', status='dropped', note='not needed')
        self.assertEqual(self.tick()['commits'], 1)
        self.assertEqual(self.commits()[0], 'Close 3 jobs')
        self.assertEqual(len(self.git('log', '-1', '--format=%b').strip().splitlines()), 3)
        head = self.git('rev-parse', 'HEAD')
        self.assertEqual(self.tick()['commits'], 0)
        self.store.task_update(job['id'], 'cli', title='Three', note='Three')
        self.assertEqual(self.tick()['commits'], 0)
        self.assertEqual(self.git('rev-parse', 'HEAD'), head)
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('-1:3',-1,3,'Other','')")
        self.tick()
        self.assertEqual(self.commits()[0], 'Update 1 file')

    def test_open_jobs_and_journals_leave_the_tree_once(self):
        opened = self.store.task_create('-1:2', 'Open')
        done = self.closed('Done')
        folder = records_journal.path(self.store.directory, opened).parent
        old_open = records_journal.path(self.store.directory, opened)
        old_open.write_text(records_journal.path(self.store.directory, done).read_text().replace('status: "done"', 'status: "open"'))
        journal = folder / ('%04d.jsonl' % opened['number'])
        journal.write_text(json.dumps({'at': 'x', 'by': 'cli', 'kind': 'note', 'text': 'old'}) + '\n')
        (folder / ('%04d.1.jsonl' % done['number'])).write_text(json.dumps({'at': 'x', 'by': 'cli', 'kind': 'note', 'text': 'part'}) + '\n')
        records_documents.write_chats(self.store)
        self.root.mkdir(exist_ok=True)
        subprocess.run(['git', 'init', '-q', '-b', 'main', str(self.root)], check=True)
        subprocess.run(['git', '-C', str(self.root), 'add', '.'], check=True)
        subprocess.run(['git', '-C', str(self.root), '-c', 'user.name=T', '-c', 'user.email=t@example.invalid', 'commit', '-qm', 'old'], check=True)
        result = self.tick()
        self.assertEqual((result['commits'], self.commits()[0]), (1, 'Open jobs and journals leave the tree'))
        self.assertEqual(sorted(self.git('ls-files').split()), sorted(['chats.yaml', self.relative(done)]))
        self.assertFalse(old_open.exists() or journal.exists())
        self.assertTrue((self.root / '.git' / 'torii-open-left').exists())
        self.assertIn('old', self.git('show', 'HEAD~1:' + self.relative(opened, '.jsonl')))

    def test_planted_token_blocks_only_that_job(self):
        self.tick()
        clean = self.closed('Clean')
        dirty = self.closed('Dirty')
        with records_journal.path(self.store.directory, dirty).open('a') as stream:
            stream.write('> api_key=' + 'sk-' + 'a' * 40 + '\n')
        result = self.tick()
        self.assertEqual(result['commits'], 1)
        self.assertEqual(result['blocked'], [self.relative(dirty)[:-3]])
        self.assertEqual(self.files(), [self.relative(clean)])
        self.assertEqual(self.git('log', '-1', '--format=%b').strip(), 'job %d done: Clean' % clean['id'])
        self.assertNotIn('sk-', self.git('log', '-p'))
        self.assertIn(self.relative(dirty), self.git('status', '--porcelain'))

    def test_deleted_tracked_file_is_restored_and_not_committed(self):
        job = self.closed('First')
        self.tick()
        head = self.git('rev-parse', 'HEAD')
        target = records_journal.path(self.store.directory, job)
        content = target.read_bytes()
        target.unlink()
        result = self.tick()
        self.assertEqual(result['restored'], [self.relative(job)])
        self.assertEqual(target.read_bytes(), content)
        self.assertEqual(self.git('rev-parse', 'HEAD'), head)

    def test_old_notes_logs_and_temp_files_are_not_committed(self):
        job = self.closed('First')
        folder = records_journal.path(self.store.directory, job).with_suffix('')
        folder.mkdir()
        (folder / 'notes.log').write_text('["old"]\n')
        (records_journal.path(self.store.directory, job).parent / '.record-abc').write_text('temp')
        self.tick()
        tracked = self.git('ls-files').split()
        self.assertEqual(sorted(tracked), sorted(['chats.yaml', self.relative(job)]))

    def test_stale_index_lock_is_removed(self):
        self.closed('First')
        self.tick()
        job = self.closed('Second')
        lock = self.root / '.git' / 'index.lock'
        lock.write_text('')
        with self.assertRaises(RuntimeError):
            self.tick()
        os.utime(lock, (time.time() - 700, time.time() - 700))
        self.assertEqual(self.tick()['commits'], 1)
        self.assertFalse(lock.exists())
        self.assertIn(self.relative(job), self.files())

    def test_killed_child_next_tick_commits(self):
        jobs = [self.store.task_create('-1:2', 'Job %d' % index) for index in range(40)]
        self.tick()
        for job in jobs:
            self.store.task_update(job['id'], status='done')
        process = subprocess.Popen([sys.executable, '-m', 'coordinator.records'], stdin=subprocess.PIPE,
                                   stdout=subprocess.DEVNULL, cwd=str(Path(__file__).resolve().parents[1]))
        process.stdin.write(json.dumps([str(self.store.directory), None, None, False]).encode())
        process.stdin.close()
        deadline = time.monotonic() + 30
        while (not list((self.root / '.git').glob('torii-index-*')) and process.poll() is None
               and time.monotonic() < deadline):
            time.sleep(0.005)
        process.kill()
        process.wait()
        deadline = time.monotonic() + 30
        while (self.root / '.git' / 'index.lock').exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        with (self.store.directory / 'records-sync.lock').open('a') as lock:
            while True:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    self.assertLess(time.monotonic(), deadline, 'Killed child still holds the records sync lock')
                    time.sleep(0.01)
            fcntl.flock(lock, fcntl.LOCK_UN)
        self.tick()
        self.assertEqual(self.git('status', '--porcelain', '--', '*.md'), '')
        self.assertEqual(len(self.commits()), 2)

    def test_hour_old_torii_index_lock_is_removed_and_next_tick_commits(self):
        self.closed('First')
        self.tick()
        lock = self.root / '.git' / 'torii-index.lock'
        lock.write_text('')
        os.utime(lock, (time.time() - 3600, time.time() - 3600))
        job = self.closed('Next')
        self.assertEqual(self.tick()['commits'], 1)
        self.assertFalse(lock.exists())
        self.assertIn(self.relative(job), self.files())

    def test_kill_inside_a_commit_then_next_tick_commits(self):
        jobs = [self.store.task_create('-1:2', 'Job %d' % index) for index in range(3)]
        self.tick()
        for job in jobs:
            self.store.task_update(job['id'], status='done')
        shim = Path(self.temp.name) / 'shim'
        shim.mkdir()
        (shim / 'git').write_text('#!/bin/sh\ncase " $* " in *" update-index "*)\n'
                                  '  if [ -n "$GIT_INDEX_FILE" ]; then : > "$GIT_INDEX_FILE.lock"; kill -9 $PPID; exit 1; fi;;\n'
                                  'esac\nexec %s "$@"\n' % shutil.which('git'))
        (shim / 'git').chmod(0o755)
        child = subprocess.run([sys.executable, '-m', 'coordinator.records'], stdout=subprocess.DEVNULL,
                               input=json.dumps([str(self.store.directory), None, None, False]).encode(),
                               cwd=str(Path(__file__).resolve().parents[1]),
                               env=dict(os.environ, PATH=str(shim) + os.pathsep + os.environ['PATH']))
        self.assertEqual(child.returncode, -9)
        self.assertTrue(list((self.root / '.git').glob('torii-index*.lock')))
        self.assertEqual(self.tick()['commits'], 1)
        self.assertEqual(self.git('status', '--porcelain', '--', '*.md'), '')
        self.assertFalse(list((self.root / '.git').glob('torii-index*')))

    def test_loose_objects_are_packed_after_commits(self):
        self.closed('First')
        self.tick()
        def counts():
            return dict(line.split(': ', 1) for line in self.git('count-objects', '-v').splitlines())
        largest = 0
        with patch.object(records, 'GC_AUTO', 40, create=True):
            for index in range(100):
                self.closed('Change %d' % index)
                self.assertEqual(self.tick()['commits'], 1)
                largest = max(largest, int(counts()['count']))
        self.assertLessEqual(largest, 50)
        self.assertGreater(int(counts()['in-pack']), 300)

    def test_timed_out_import_resumes_where_it_stopped(self):
        jobs = [self.closed('Job %d' % index) for index in range(10)]
        records_documents.write_chats(self.store)
        scanned = []
        stop = [True]
        scan = records_redact.scan_content
        def stop_at_eighth(text, filename):
            if stop[0] and filename == self.relative(jobs[7]):
                raise TimeoutError('Records commit ran past its time limit')
            scanned.append(filename)
            return scan(text, filename)
        with patch.object(records, 'CHUNK', 3, create=True), patch.object(records_redact, 'scan_content', stop_at_eighth):
            with self.assertRaises(TimeoutError):
                records.sync(self.store.directory)
            self.assertEqual(self.commits(), ['Close 3 jobs', 'Import records'])
            scanned.clear()
            stop[0] = False
            result = records.sync(self.store.directory)
        self.assertEqual(sorted(scanned), sorted([self.relative(job) for job in jobs[6:10]] + ['chats.yaml']))
        self.assertEqual(result['commits'], 2)
        self.assertEqual(self.git('status', '--porcelain', '--', '*.md', 'chats.yaml'), '')

    def test_service_runs_a_pass_at_start_then_waits_the_pass_delay(self):
        from types import SimpleNamespace
        from coordinator.service import Service
        calls, delays = [], []
        async def tick(store, state):
            calls.append(store)
            state['wait'] = 60 if len(calls) == 1 else records.PASS
        async def sleep(delay):
            delays.append(delay)
            if len(delays) == 2:
                raise asyncio.CancelledError
        with patch.object(records, 'commit_tick', tick), patch('coordinator.service.asyncio.sleep', sleep):
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(Service.records_sync_loop(SimpleNamespace(store=self.store)))
        self.assertEqual((len(calls), delays), (2, [60, records.PASS]))

    def test_broken_git_or_missing_git_keeps_job_ops_and_sets_error(self):
        job = self.store.task_create('-1:2', 'First')
        self.root.mkdir(parents=True, exist_ok=True)
        git = self.root / '.git'
        git.write_text('gitdir: /nonexistent\n')
        state = {}
        asyncio.run(records.commit_tick(self.store, state))
        self.assertIn('error', self.store.get('records_sync_status'))
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM problems WHERE area='records' AND code='commit-failed'").fetchone()[0], 1)
        self.store.task_update(job['id'], 'cli', status='done', note='closed anyway')
        self.assertEqual(records_format.read(records_journal.path(self.store.directory, job))[0]['status'], 'done')
        git.unlink()
        with patch.dict(os.environ, {'PATH': str(Path(self.temp.name) / 'empty')}):
            asyncio.run(records.commit_tick(self.store, {}))
        self.assertIn('error', self.store.get('records_sync_status'))
        self.store.task_update(job['id'], 'cli', note='still works')
        self.assertEqual(records_journal.journal(self.store, job['id'])[-1]['text'], 'still works')
        asyncio.run(records.commit_tick(self.store, {}))
        status = self.store.get('records_sync_status')
        self.assertNotIn('error', status)
        self.assertTrue(status['sha'])


class HistoryTests(LedgerCase):
    def worker_result(self, job, text):
        with self.store.db:
            worker = self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,created,updated)
                VALUES (?,?,?,?,?,?)''', (job['id'], '-1:2', 'codex', 'Work', 1, 1)).lastrowid
        self.store.worker_complete(worker, {'success': True, 'text': text})
        records_journal.result_entries_in_thread(self.store.directory)

    def close(self, job, **fields):
        return control_api.call(self.store, 'tasks.update', dict(task=job['id'], **fields), source='mcp', topic='-1:2')

    def test_refs_come_from_the_whole_result_and_stay_a_capped_set(self):
        job = self.store.task_create('-1:2', 'Work')
        sha = 'ab' * 20
        keep = str(Path.home() / 'Projects' / 'x' / 'KEEP' / 'final.png')
        state = str(self.store.directory / 'results' / ('task-%d' % job['id']) / 'proof.txt')
        text = 'x' * 5000 + '\nPR https://github.com/o/r/pull/7, commit %s, proof %s and %s. Hash %s' % (sha, state, keep, 'c' * 64)
        self.worker_result(job, text)
        self.worker_result(job, 'Again https://github.com/o/r/pull/7')
        self.assertEqual([row[0] for row in self.store.db.execute('SELECT ref FROM task_refs WHERE task=? ORDER BY added,rowid', (job['id'],))][:4],
                         ['https://github.com/o/r/pull/7', sha, 'results/task-%d/proof.txt' % job['id'], '~/Projects/x/KEEP/final.png'])
        with self.store.transaction():
            records_journal.add_refs(self.store, job['id'], ['%040x' % index for index in range(30)])
        self.store.task_update(job['id'], status='done')
        refs = records_format.read(records_journal.path(self.store.directory, job))[0]['refs']
        self.assertEqual((len(refs), refs[-1]), (records_journal.REFS, '%040x' % 29))
        self.assertEqual(self.refs(job), 34)

    def refs(self, job, prefix=None):
        rows = [row[0] for row in self.store.db.execute('SELECT ref FROM task_refs WHERE task=? ORDER BY rowid', (job['id'],))]
        return len(rows) if prefix is None else [row for row in rows if row.startswith(prefix)]

    def test_folder_refs_take_bare_folders_and_scratch_and_skip_one_job(self):
        text = ('See /s/results/task-12, scratch/task-4/run.py and `results/task-12/a b`. Not results/task-9x, '
                'myresults/task-3/x or https://github.com/o/r/pull/7 or %s.' % ('ab' * 20))
        self.assertEqual(records_journal.folder_refs(text), ['results/task-12', 'scratch/task-4/run.py', 'results/task-12/a'])
        self.assertEqual(records_journal.folder_refs(text, skip=12), ['scratch/task-4/run.py'])

    def test_folder_refs_keep_both_forms_of_trailing_sentence_punctuation(self):
        text = 'Read results/task-85/REPORT.md? Then see scratch/task-86/run.log!'
        self.assertEqual(records_journal.folder_refs(text), ['results/task-85/REPORT.md?', 'results/task-85/REPORT.md',
                                                             'scratch/task-86/run.log!', 'scratch/task-86/run.log'])

    def test_a_folder_ref_with_a_trailing_slash_names_the_folder(self):
        refs = records_journal.refs_in('Proofs: results/task-5/proof/ (see) and /s/scratch/task-6/ and KEEP/x/')
        self.assertEqual(refs, ['results/task-5/proof', 'scratch/task-6', 'KEEP/x'])

    def test_each_write_of_job_text_records_the_folders_it_names(self):
        job = self.store.task_create('-1:2', 'Use results/task-1/a.md', notes='and scratch/task-2/b')
        self.store.task_note(job['id'], 'then results/task-3/c.json')
        self.store.task_update(job['id'], notes='results/task-4')
        with self.store.db:
            self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,created,updated)
                VALUES (?,?,?,?,?,?)''', (job['id'], '-1:2', 'codex', 'Work', 1, 1))
        worker = dict(self.store.db.execute('SELECT * FROM workers WHERE task=?', (job['id'],)).fetchone())
        with self.store.transaction():
            from coordinator.workers import remember_steer
            remember_steer(self.store, worker, 'Also read results/task-5/d.py', 1)
        self.assertEqual(self.refs(job, ''), ['results/task-1/a.md', 'scratch/task-2/b', 'results/task-3/c.json',
                                              'results/task-4', 'results/task-5/d.py'])

    def test_a_worker_result_records_the_folders_its_changed_results_files_name_its_own_included(self):
        job = self.store.task_create('-1:2', 'Work')
        folder = self.store.directory / 'results' / ('task-%d' % job['id'])
        (folder / 'sub').mkdir(parents=True)
        (folder / 'old.md').write_text('results/task-90/old')
        self.assertEqual(records_journal.text_refs(folder, time.time() + 60), [])
        self.worker_result(job, 'First')
        self.assertEqual(self.refs(job, 'results/task-9'), ['results/task-90/old'])
        (folder / 'plan.md').write_text('Needs results/task-91/x.md and results/task-%d/self.md' % job['id'])
        (folder / 'sub' / 'run.sh').write_text('cat /s/scratch/task-92/in.txt')
        (folder / 'tool').write_text('#!/bin/sh\ncat results/task-93/y')
        (folder / 'tool').chmod(0o755)
        (folder / 'data.json').write_text('results/task-94/z')
        (folder / 'node_modules').mkdir()
        (folder / 'node_modules' / 'x.js').write_text('results/task-95/z')
        self.worker_result(job, 'Second')
        self.assertEqual(sorted(self.refs(job, 'results/task-9') + self.refs(job, 'scratch/')),
                         ['results/task-90/old', 'results/task-91/x.md', 'results/task-93/y', 'scratch/task-92/in.txt'])
        self.assertEqual(self.refs(job, 'results/task-%d/' % job['id']), ['results/task-%d/self.md' % job['id']])

    def test_a_child_worker_result_records_what_it_wrote_in_the_parent_folder_for_the_parent(self):
        parent = self.store.task_create('-1:2', 'Look back after each release')
        child = self.store.task_create('-1:2', 'Look back 98', parent=parent['id'])
        folder = self.store.directory / 'results' / ('task-%d' % parent['id'])
        folder.mkdir(parents=True)
        (folder / 'snapshot.md').write_text('See results/task-96/report.md and results/task-%d/own.md' % parent['id'])
        self.worker_result(child, 'Done')
        self.assertEqual((sorted(self.refs(parent, 'results/')), self.refs(child, 'results/')),
                         (sorted(['results/task-96/report.md', 'results/task-%d/own.md' % parent['id']]), []))

    def test_the_results_pass_records_text_that_no_worker_end_sees_for_the_folder_owner(self):
        holder = self.store.task_create('-1:2', 'Look back')
        child = self.store.task_create('-1:2', 'Build', parent=holder['id'])
        grandchild = self.store.task_create('-1:2', 'Review', parent=child['id'])
        index = self.store.task_create('-1:2', 'Lock index')
        done = self.store.task_create('-1:2', 'Old')
        self.store.task_update(done['id'], status='done', stage='merged')
        for job, text in ((holder, 'Evidence: results/task-80/report.md'), (index, 'done proof results/task-81/land.log'),
                          (done, 'results/task-82/x')):
            folder = self.store.directory / 'results' / ('task-%d' % job['id'])
            folder.mkdir(parents=True)
            (folder / 'notes.md').write_text(text)
        (self.store.directory / 'results' / ('task-%d' % holder['id']) / 'review.md').write_text(
            'Copied from results/task-%d/review/findings.md' % grandchild['id'])
        records_journal.record_results_text(self.store)
        self.assertEqual(sorted(self.refs(holder, 'results/')),
                         ['results/task-%d/review/findings.md' % grandchild['id'], 'results/task-80/report.md'])
        self.assertEqual((self.refs(index, 'results/'), self.refs(done), self.refs(grandchild)),
                         (['results/task-81/land.log'], 0, 0))

    def test_the_results_pass_reads_only_changed_files_and_keeps_its_mark_when_the_write_fails(self):
        job = self.store.task_create('-1:2', 'Work')
        folder = self.store.directory / 'results' / ('task-%d' % job['id'])
        folder.mkdir(parents=True)
        (folder / 'a.md').write_text('results/task-80/a')
        with patch.object(records_journal, 'add_refs', side_effect=sqlite3.OperationalError('locked')):
            with self.assertRaises(sqlite3.OperationalError):
                records_journal.record_results_text(self.store)
        self.assertIsNone(self.store.get(records_journal.TEXT_SINCE))
        later = time.time() + 60
        with patch.object(records_journal.time, 'time', return_value=later):
            records_journal.record_results_text(self.store)
        self.assertEqual(self.store.get(records_journal.TEXT_SINCE), {str(job['id']): later})
        self.assertEqual(self.refs(job, 'results/'), ['results/task-80/a'])
        with self.store.db:
            self.store.db.execute('DELETE FROM task_refs')
        with patch.object(records_journal.time, 'time', return_value=later + 60):
            records_journal.record_results_text(self.store)
        self.assertEqual(self.refs(job), 0)
        self.store.task_update(job['id'], status='done', stage='merged')
        records_journal.record_results_text(self.store)
        self.assertEqual(self.store.get(records_journal.TEXT_SINCE), {})
        self.store.task_update(job['id'], status='open')
        records_journal.record_results_text(self.store)
        self.assertEqual(self.refs(job, 'results/'), ['results/task-80/a'])

    def test_the_results_pass_reads_in_full_after_the_clock_steps_back(self):
        job = self.store.task_create('-1:2', 'Work')
        folder = self.store.directory / 'results' / ('task-%d' % job['id'])
        folder.mkdir(parents=True)
        with patch.object(records_journal.time, 'time', return_value=time.time() + 3600):
            records_journal.record_results_text(self.store)
        (folder / 'late.md').write_text('results/task-80/late')
        with patch.object(records_journal.time, 'time', return_value=time.time() + 60):
            records_journal.record_results_text(self.store)
        self.assertEqual(self.refs(job, 'results/'), ['results/task-80/late'])

    def test_the_results_pass_reads_in_full_when_its_marks_are_not_numbers(self):
        job = self.store.task_create('-1:2', 'Work')
        folder = self.store.directory / 'results' / ('task-%d' % job['id'])
        folder.mkdir(parents=True)
        (folder / 'a.md').write_text('results/task-80/a')
        for marks in (['bad'], {str(job['id']): 'bad'}, {str(job['id']): None}):
            with self.store.db:
                self.store.db.execute('DELETE FROM task_refs')
                self.store.put(records_journal.TEXT_SINCE, marks)
            records_journal.record_results_text(self.store)
            self.assertEqual(self.refs(job, 'results/'), ['results/task-80/a'])
        self.assertEqual(set(self.store.get(records_journal.TEXT_SINCE)), {str(job['id'])})

    def test_a_commit_next_to_a_key_path_in_refs_is_not_a_secret(self):
        line = 'refs: ["results/task-7/briefs/key-guard-one-pass.txt","' + 'a3' * 20 + '"]'
        finding = {'RuleID': 'generic-api-key', 'StartLine': 2, 'StartColumn': 22, 'EndColumn': len(line), 'File': 'x.md'}
        self.assertIsNone(records_redact.gitleaks_blocked(json.dumps([finding]), lambda item: '---\n' + line + '\n'))
        token = 'refs: ["results/task-7/key.txt","ghp_' + 'A' * 36 + '"]'
        self.assertEqual(records_redact.gitleaks_blocked(json.dumps([finding]), lambda item: '---\n' + token + '\n'), 'x.md')

    def test_agent_close_needs_three_fields_and_merged_needs_proof(self):
        job = self.store.task_create('-1:2', 'Ship it', finish='merged')
        refused = self.close(job, status='done')
        self.assertFalse(refused.ok)
        self.assertIn('A close needs delivered=, decisions=, open=.', refused.text)
        self.assertIn('decisions=none', refused.text)
        refused = self.close(job, status='done', delivered='Shipped.', open='none')
        self.assertIn('A close needs decisions=.', refused.text)
        self.assertFalse(self.close(job, status='done', delivered=' ', decisions='none', open='none').ok)
        refused = self.close(job, status='done', summary='Shipped.')
        self.assertIn('in place of summary=', refused.text)
        self.assertIn('delivered=', refused.text)
        refused = self.close(job, status='done', delivered='Shipped the change.', decisions='none', open='none')
        self.assertFalse(refused.ok)
        self.assertIn('No PR: <reason>', refused.text)
        self.assertIn('finish=answered', refused.text)
        url = ' https://github.com/o/r/pull/1'
        self.assertFalse(self.close(job, status='done', delivered='x' * 4001 + url, decisions='none', open='none').ok)
        self.assertFalse(self.close(job, status='done', delivered=url, decisions='[{"decision": "A"}]', open='none').ok)
        self.assertFalse(self.close(job, status='done', delivered=url, decisions='none', open='["two\\nlines"]').ok)
        self.assertFalse(self.close(job, status='done', delivered=url, decisions='none', open=json.dumps(['x'] * 21)).ok)
        self.assertFalse(self.close(job, status='done', delivered=url, decisions='none', open=json.dumps(['x' * 1001])).ok)
        self.assertFalse(self.close(job, delivered='Not closing').ok)
        self.assertEqual(self.store.task_get(job['id'])['status'], 'open')
        first = job
        for delivered in ('Merged https://github.com/o/r/pull/3.', 'Landed as ' + 'f' * 40 + '.',
                          'Edited the live rule file.\nNo PR: live-file-only change, owner message 90244.'):
            with self.subTest(delivered=delivered):
                job = job if job is first and first['status'] == 'open' else self.store.task_create('-1:2', 'Ship it', finish='merged')
                done = self.close(job, status='done', delivered=delivered, decisions='[]', open=[])
                self.assertTrue(done.ok, done.text)
                data, body = records_format.read(records_journal.path(self.store.directory, job))
                self.assertEqual((body['outcome'], body['decisions'], body['open']), (delivered, [], []))
                self.assertEqual(self.store.task_iterations(job['id'])[-1]['summary'], delivered)
                first = dict(first, status='done')
        self.assertIn('https://github.com/o/r/pull/3', records_format.read(records_journal.path(self.store.directory, first))[0]['refs'])
        other = self.store.task_create('-1:2', 'Question', finish='merged')
        self.assertTrue(self.close(other, status='done', finish='answered', delivered='Answered in chat.',
                                   decisions=[{'decision': 'Keep A', 'why': 'B is slower'}], open=['Measure B']).ok)
        dropped = self.store.task_create('-1:2', 'Drop')
        self.assertFalse(self.close(dropped, status='dropped').ok)
        self.assertTrue(self.close(dropped, status='dropped', note='Not needed').ok)
        program = self.store.task_create('-1:2', 'Lane job')
        refused = control_api.call(self.store, 'tasks.update', {'task': program['id'], 'status': 'done'}, from_name='Lane')
        self.assertIn('delivered=', refused.text)
        torii = self.store.task_create('-1:2', 'Auto', finish='merged')
        self.store.task_update(torii['id'], status='done', stage='merged')
        self.assertEqual(self.store.task_get(torii['id'])['status'], 'done')

    def test_close_record_shows_decisions_and_open_items_and_restore_reads_them(self):
        job = self.store.task_create('-1:2', 'Pass', finish='answered')
        decisions = [{'decision': 'Use one commit for each pass', 'why': '99 % fewer commits'},
                     {'decision': 'No flush at stop', 'why': 'the next start pushes'}]
        done = self.close(job, status='done', delivered='Answered.', decisions=json.dumps(decisions),
                          open='["Measure the push time"]')
        self.assertTrue(done.ok, done.text)
        text = records_journal.path(self.store.directory, job).read_text()
        self.assertIn('## Decisions\n> - Use one commit for each pass\n>   why: 99 % fewer commits\n', text)
        self.assertIn('## Open\n> - Measure the push time\n', text)
        _, body = records_format.read(records_journal.path(self.store.directory, job))
        self.assertEqual((body['decisions'], body['open']), (decisions, ['Measure the push time']))
        self.assertEqual(records_documents.check(self.store)['count'], 0)
        self.assertEqual([item['kind'] for item in control_api.call(self.store, 'tasks.get', {'task': job['id']}).data['close_items']],
                         ['decision', 'decision', 'open'])
        self.tick()
        recovered = Store(Path(self.temp.name) / 'recovered')
        self.addCleanup(recovered.close)
        records_documents.restore(recovered, self.root)
        self.assertEqual([tuple(row) for row in recovered.db.execute('SELECT kind,text,why,state FROM close_items ORDER BY id')],
                         [('decision', 'Use one commit for each pass', '99 % fewer commits', None),
                          ('decision', 'No flush at stop', 'the next start pushes', None),
                          ('open', 'Measure the push time', None, 'open')])

    def test_decisions_search_finds_by_word_chat_and_project(self):
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('-1:3',-1,3,'Other','/x/kit')")
        first = self.store.task_create('-1:2', 'History pass')
        second = self.store.task_create('-1:3', 'Kit build')
        self.assertTrue(self.close(first, status='done', delivered='No PR: plan only.', decisions=[
            {'decision': 'Sync each hour', 'why': 'owner 93022'}], open=[]).ok)
        self.assertTrue(control_api.call(self.store, 'tasks.update', dict(task=second['id'], status='done', delivered='No PR: plan only.',
            decisions=[{'decision': 'Use 50% less disk', 'why': 'the cap'}], open=[]), source='mcp', topic='-1:3').ok)
        search = lambda **params: control_api.call(self.store, 'decisions.search', params, source='mcp', topic='-1:2')
        listed = search()
        self.assertEqual([row['task'] for row in listed.data], [second['id'], first['id']])
        self.assertRegex(listed.text.splitlines()[1], r'^\d{4}-\d{2}-\d{2} Test job %d \(1\): Sync each hour; why: owner 93022$' % first['id'])
        self.assertEqual([row['task'] for row in search(query='hour 93022').data], [first['id']])
        self.assertEqual([row['task'] for row in search(query='pass').data], [first['id']])
        self.assertEqual([row['task'] for row in search(query='50%').data], [second['id']])
        self.assertEqual(search(query='hour kit').data, [])
        self.assertEqual([row['task'] for row in search(topic='-1:3').data], [second['id']])
        self.assertEqual([row['task'] for row in search(project='kit').data], [second['id']])
        self.assertEqual(search(project='none').text, 'No recorded decision matches.')
        self.assertIn('decisions_search', [tool['name'] for tool in mcp.tools_list()])

    def test_reopen_keeps_the_summary_and_the_record_shows_it(self):
        job = self.store.task_create('-1:2', 'Undo')
        self.worker_result(job, 'Worker report: did the thing.')
        summary = 'Kept A. No PR: answered in chat, owner message 1.'
        self.assertTrue(self.close(job, status='done', delivered=summary, decisions=[{'decision': 'Keep A', 'why': 'B'}], open=[]).ok)
        asyncio.run(records.commit_tick(self.store, {}))
        asyncio.run(records.commit_tick(self.store, {}))
        reopened = self.close(job, status='open')
        self.assertTrue(reopened.ok, reopened.text)
        asyncio.run(records.commit_tick(self.store, {}))
        self.assertEqual(self.store.task_iterations(job['id'])[0]['summary'], summary)
        self.assertEqual(self.store.task_get(job['id'])['iteration'], 1)
        self.assertEqual(records_format.read(records_journal.path(self.store.directory, job))[1]['outcome'], summary)
        self.assertIn('Worker report', self.store.db.execute('SELECT text FROM messages WHERE kind=?', ('worker_result',)).fetchone()[0])
        closed_again = self.close(job, status='done', delivered='Second close.', decisions='none', open='none')
        self.assertTrue(closed_again.ok, closed_again.text)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM close_items WHERE task=?', (job['id'],)).fetchone()[0], 1)
        repeated = self.close(job, status='done', delivered='Second close.', decisions='none', open='none')
        self.assertTrue(repeated.ok, repeated.text)
        again = self.close(job, status='done', delivered='A third summary.', decisions='none', open='none')
        self.assertFalse(again.ok)
        self.assertIn('already done', again.text)
        self.assertEqual(self.store.task_iterations(job['id'])[-1]['summary'], 'Second close.')
        self.assertEqual(records_format.read(records_journal.path(self.store.directory, job, 1))[1]['outcome'], 'Second close.')

    def test_every_agent_close_path_runs_the_close_checks(self):
        job = self.store.task_create('-1:2', 'Ship', finish='merged')
        request = {'jsonrpc': '2.0', 'id': 1, 'method': 'tools/call',
                   'params': {'name': 'tasks_update', 'arguments': {'task': job['id'], 'status': 'done'}}}
        out = mcp.dispatch(self.store, request, topic='-1:2')
        self.assertIn('delivered=', json.dumps(out))
        request['params']['arguments'].update(delivered='Shipped.', decisions=[], open=[])
        out = mcp.dispatch(self.store, request, topic='-1:2')
        self.assertIn('No PR: <reason>', json.dumps(out))
        for source in ('cli', 'mcp'):
            refused = control_api.call(self.store, 'tasks.update', {'task': job['id'], 'status': 'done'}, source=source, topic='-1:2')
            self.assertIn('delivered=', refused.text)
            refused = control_api.call(self.store, 'tasks.update', {'task': job['id'], 'status': 'done', 'delivered': 'x'},
                                       source=source, topic='-1:2')
            self.assertIn('decisions=', refused.text)
        self.assertEqual(self.store.task_get(job['id'])['status'], 'open')
        request['params']['arguments']['delivered'] = 'Shipped https://github.com/o/r/pull/4.'
        mcp.dispatch(self.store, request, topic='-1:2')
        self.assertEqual(self.store.task_get(job['id'])['status'], 'done')

    def test_format_three_leaves_out_empty_fields_and_formats_one_and_two_still_read(self):
        job = self.store.task_create('-1:2', 'Format')
        self.store.task_update(job['id'], status='done')
        target = records_journal.path(self.store.directory, job)
        text = target.read_text()
        for absent in ('commit:', '## Notes', ': null', ': []', 'iterations:', 'workers:', 'log:', 'follow_ups:'):
            self.assertNotIn(absent, text)
        self.assertIn('\nround: 0\n', text)
        data, body = records_format.read(target)
        old = dict(id=job['id'], uid=job['uid'], chat='-1:2', number=job['number'], title='Format', status='done', commit=None,
                   created=self.store.task_get(job['id'])['created'], closed=data['closed'], follow_ups=[], workers={},
                   iterations=[dict(k=0, opened=1.0, closed=2.0, opened_by='create', outcome='done', reason=None)])
        header = '\n'.join(key + ': ' + json.dumps(value) for key, value in old.items())
        target.write_text('---\n' + header + '\n---\n## Ask\n> Format\n\n## Outcome\n> \n\n## Notes\n\n')
        data, body = records_format.read(target)
        self.assertEqual((data['round'], data['iterations'][0]['outcome'], body), (None, 'done', dict(ask='Format', outcome='', decisions=[], open=[])))
        self.assertEqual(records_documents.check(self.store)['count'], 0)

    def test_format_three_keeps_the_archived_journal_pointer(self):
        job = self.store.task_create('-1:2', 'Archived journal')
        pointer = 'old/history@' + '1' * 40
        with self.store.db:
            self.store.db.execute('UPDATE tasks SET log=? WHERE id=?', (pointer, job['id']))
        self.store.task_update(job['id'], status='done')
        data, _ = records_format.read(records_journal.path(self.store.directory, job))
        self.assertEqual(data['log'], pointer)

    def test_a_closed_job_keeps_its_journal_in_the_table(self):
        job = self.store.task_create('-1:2', 'Close me')
        self.store.task_update(job['id'], 'cli', note='Decision: keep it small.')
        self.worker_result(job, 'Done in https://github.com/o/r/pull/5')
        self.assertTrue(self.close(job, status='done', delivered='Shipped https://github.com/o/r/pull/5.',
                                   decisions=[{'decision': 'Small', 'why': 'less risk'}], open=[]).ok)
        asyncio.run(records.commit_tick(self.store, {}))
        head = self.git('rev-parse', 'HEAD')
        asyncio.run(records.commit_tick(self.store, {}))
        self.assertEqual(self.git('rev-parse', 'HEAD'), head)
        self.assertIsNone(self.store.task_get(job['id'])['log'])
        self.assertNotIn(self.relative(job, '.jsonl'), self.git('ls-files').split())
        fetched = control_api.call(self.store, 'tasks.get', {'task': job['id'], 'full': True})
        self.assertEqual([entry['text'] for entry in fetched.data['entries']],
                         ['Decision: keep it small.', 'Done in https://github.com/o/r/pull/5'])
        self.assertNotIn('Full journal', fetched.text)
        self.assertEqual(records_format.read(records_journal.path(self.store.directory, job))[1]['outcome'],
                         'Shipped https://github.com/o/r/pull/5.')

    def test_log_command_reads_an_archived_journal_from_the_archive_repository(self):
        job = self.store.task_create('-1:2', 'Archived')
        archive = self.store.directory / 'records-pre-dense.git'
        with self.store.transaction():
            self.store.put('records_archive', {'repo': 'old/history', 'sha': 'abc123', 'git_dir': str(archive)})
            self.store.task_update(job['id'], status='done')
            self.store.db.execute("UPDATE tasks SET log='old/history@abc123' WHERE id=?", (job['id'],))
        self.assertEqual(control_api.call(self.store, 'tasks.get', {'task': job['id']}).data['log_command'],
                         'git --git-dir %s show abc123:%s' % (archive, self.relative(job, '.jsonl')))
