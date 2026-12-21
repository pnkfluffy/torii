import ast
from contextlib import closing
import json
from pathlib import Path
import re
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from coordinator import control_api, records_journal, store as store_module
from coordinator.store import RETIRED_COLUMNS, RETIRED_TABLES, RETIRED_TRIGGERS, SCHEMA_VERSION, Store


def tables(db):
    return [row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]


def counts(db):
    return {name: db.execute('SELECT COUNT(*) FROM "' + name + '"').fetchone()[0]
            for name in tables(db)}


def rows(db):
    return {name: [dict(row) for row in db.execute('SELECT * FROM "' + name + '" ORDER BY rowid')]
            for name in tables(db)}


def definitions(sql):
    body = sql[sql.index('(') + 1:sql.rindex(')')]
    parts, depth, start = [], 0, 0
    for index, character in enumerate(body):
        depth += {'(': 1, ')': -1}.get(character, 0)
        if character == ',' and depth == 0:
            parts.append(body[start:index])
            start = index + 1
    parts.append(body[start:])
    return sorted(re.sub(r'"([A-Za-z_][A-Za-z_0-9]*)"', r'\1', ' '.join(part.split())) for part in parts)


def schema(db):
    return {
        'tables': {name: definitions(sql) for name, sql in db.execute(
            "SELECT name,sql FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")},
        'columns': {name: sorted(tuple(row)[1:] for row in db.execute('PRAGMA table_info("' + name + '")'))
                    for name in tables(db)},
        'foreign_keys': {name: sorted(tuple(row)[2:] for row in db.execute('PRAGMA foreign_key_list("' + name + '")'))
                         for name in tables(db)},
        'objects': sorted((kind, name, tbl, ' '.join(sql.split())) for kind, name, tbl, sql in db.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE type IN ('index','trigger') AND sql IS NOT NULL")),
    }


def message_kinds():
    node = ast.parse(Path(store_module.__file__).read_text())
    for item in ast.walk(node):
        if isinstance(item, ast.Compare) and isinstance(item.left, ast.Name) and item.left.id == 'kind':
            if any(isinstance(operator, ast.NotIn) for operator in item.ops):
                value = ast.literal_eval(item.comparators[0])
                if 'owner' in value and 'worker_result' in value:
                    return set(value)
    raise AssertionError('No authoritative message kind validation found')


class StoreUpgradeTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        fixture = Path(__file__).parent / 'fixtures/store-checkpoint.sql'
        with closing(sqlite3.connect(self.root / 'state.sqlite')) as db:
            db.executescript(fixture.read_text())
            db.row_factory = sqlite3.Row
            self.original_rows = rows(db)
        self.store = Store(self.root)
        self.addCleanup(lambda: self.store.close())

    def test_jobs_keep_identity_and_rounds(self):
        rounds = [dict(row) for row in self.store.db.execute('SELECT * FROM task_iterations ORDER BY id')]
        self.assertEqual(rounds, self.original_rows['task_iterations'])
        for old in self.original_rows['tasks']:
            with self.subTest(task=old['id']):
                task = self.store.task_get(old['id'])
                for key in ('id', 'number', 'status', 'worktree', 'pr', 'iteration', 'finish', 'parent', 'uid', 'record_path'):
                    self.assertEqual(task[key], old[key], key)
        self.assertEqual(self.store.db.execute('PRAGMA foreign_key_check').fetchall(), [])

    def test_status_rebuild_keeps_closed_jobs_indexes_and_branches(self):
        directory = self.root / 'closed-checkpoint'
        directory.mkdir()
        fixture = Path(__file__).parent / 'fixtures/store-checkpoint.sql'
        with closing(sqlite3.connect(directory / 'state.sqlite')) as db:
            db.executescript(fixture.read_text())
            db.execute("UPDATE tasks SET status='done',updated=200,pr='https://example.invalid/pull/1' WHERE id=1")
            db.execute("UPDATE tasks SET status='dropped',updated=300 WHERE id=2")
            db.execute('CREATE INDEX tasks_saved_worktree ON tasks(worktree)')
            db.execute("INSERT INTO task_stamps(id,task,stage,created,iteration) VALUES (41,1,'ready',100,0)")
            db.execute("UPDATE workers SET workspace=? WHERE task=1",
                       (json.dumps({'branch': 'torii/task-1', 'cwd': '/tmp/torii-checkpoint/path-02'}),))
            db.commit()
        upgraded = Store(directory)
        self.addCleanup(upgraded.close)
        self.assertEqual([(job['status'], job['updated']) for job in (upgraded.task_get(1), upgraded.task_get(2))],
                         [('done', 200), ('dropped', 300)])
        self.assertEqual(upgraded.task_get(1)['pr'], 'https://example.invalid/pull/1')
        worker = upgraded.db.execute('SELECT workspace,iteration FROM workers WHERE task=1').fetchone()
        self.assertEqual((json.loads(worker['workspace'])['branch'], worker['iteration']), ('torii/task-1', 0))
        self.assertEqual(tuple(upgraded.db.execute('SELECT id,task,stage,created,iteration FROM task_stamps').fetchone()),
                         (41, 1, 'ready', 100, 0))
        self.assertEqual(upgraded.db.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND name='tasks_saved_worktree'").fetchone()[0],
                         'tasks_saved_worktree')
        for status in ('proposed', 'expired'):
            with self.assertRaises(sqlite3.IntegrityError):
                upgraded.db.execute('UPDATE tasks SET status=? WHERE id=3', (status,))
        self.assertEqual(upgraded.db.execute('PRAGMA foreign_key_check').fetchall(), [])

    @unittest.skipUnless(sqlite3.sqlite_version_info >= (3, 35, 0), 'Older SQLite retains retired columns')
    def test_checkpoint_schema_matches_fresh_store(self):
        fresh = Store(self.root / 'fresh')
        self.addCleanup(fresh.close)
        upgraded_schema, fresh_schema = schema(self.store.db), schema(fresh.db)
        for part in ('tables', 'columns', 'foreign_keys', 'objects'):
            with self.subTest(part=part):
                self.assertEqual(upgraded_schema[part], fresh_schema[part])

    @unittest.skipUnless(sqlite3.sqlite_version_info >= (3, 35, 0), 'Fixture needs DROP COLUMN')
    def test_land_requests_gain_a_nullable_holder_once(self):
        db = self.store.db
        fresh = schema(db)['tables']['land_requests']
        db.execute('ALTER TABLE land_requests DROP COLUMN holder')
        head = 'a' * 40
        go = dict(kind='note', text='land go team/repo#42 main ' + head + ' review=coordinator', by='coordinator:Test')
        for state in ('stop_pending', 'stopped', 'landed', 'committing', 'open'):
            receipt = records_journal.journal_add(self.store, 1, [go])
            hold = None
            if state in ('stop_pending', 'stopped'):
                hold = records_journal.journal_add(self.store, 1, [dict(kind='note', text='land hold team/repo#42')])
            outcome = state if state in ('stopped', 'landed') else None
            with db:
                db.execute("""INSERT INTO land_requests
                    (request_id,receipt,job,repo,pr,target,head,state,hold_receipt,outcome,proof,created,updated)
                    VALUES (?,?,1,'team/repo',42,'main',?,?,?,?,?,1,2)""",
                           (state, receipt, head, state, hold, outcome, 'audit' if state == 'landed' else None))
        before = rows(db)['land_requests']
        self.store.close()
        self.store = Store(self.root)
        self.assertEqual(schema(self.store.db)['tables']['land_requests'], fresh)
        self.assertEqual(rows(self.store.db)['land_requests'], [dict(row, holder=None) for row in before])
        with patch.dict('os.environ', {'HOME': str(self.root)}, clear=True):
            for row in before:
                params = {key: row[key] for key in control_api.LAND}
                reply = control_api.call(self.store, 'land.commit', dict(params, holder='new'))
                self.assertTrue(reply.ok, reply.text)
                if row['state'] == 'open':
                    self.assertEqual((reply.data['allowed'], reply.data['holder']), (True, 'new'))
                else:
                    self.assertEqual(reply.data, dict(row, allowed=False, holder=None))
        saved = rows(self.store.db)['land_requests']
        self.store.close()
        self.store = Store(self.root)
        self.assertEqual(rows(self.store.db)['land_requests'], saved)

    def test_fresh_store_runs_no_schema_upgrade(self):
        statements = []
        connect = sqlite3.connect

        def traced(*args, **kwargs):
            db = connect(*args, **kwargs)
            db.set_trace_callback(statements.append)
            return db
        with patch.object(store_module.sqlite3, 'connect', traced):
            fresh = Store(self.root / 'fresh')
        self.addCleanup(fresh.close)
        self.assertTrue(statements)
        self.assertEqual([statement for statement in statements
                          if re.search(r'\b(ALTER|RENAME)\b|\bDROP TABLE\b|_new\b', statement)], [])

    def test_checkpoint_upgrade_passes_integrity_and_foreign_key_checks(self):
        self.assertEqual([tuple(row) for row in self.store.db.execute('PRAGMA integrity_check')], [('ok',)])
        self.assertEqual(self.store.db.execute('PRAGMA foreign_key_check').fetchall(), [])

    def test_checkpoint_upgrade_preserves_all_rows(self):
        actual_counts = counts(self.store.db)
        dropped_columns = RETIRED_COLUMNS if sqlite3.sqlite_version_info >= (3, 35, 0) else {}
        expected_rows = {table: [{key: value for key, value in row.items() if key not in dropped_columns.get(table, ())}
                                 for row in original]
                         for table, original in self.original_rows.items() if table not in RETIRED_TABLES}
        expected_rows['settings'].sort(key=lambda row: row['key'])
        expected_counts = {table: len(original) for table, original in expected_rows.items()}
        expected_counts.update({name: 0 for name in actual_counts if name not in expected_counts})
        self.assertEqual(actual_counts, expected_counts)
        migrated_rows = rows(self.store.db)
        migrated_rows['settings'].sort(key=lambda row: row['key'])
        for table, original in expected_rows.items():
            self.assertEqual(len(migrated_rows[table]), len(original), table)
            for old, new in zip(original, migrated_rows[table]):
                with self.subTest(table=table, row=old.get('id', old.get('key'))):
                    self.assertEqual({key: new[key] for key in old}, old)

    def test_upgrade_drops_retired_tables_columns_and_settings_and_keeps_live_state(self):
        root = self.root / 'retired'
        root.mkdir()
        fixture = Path(__file__).parent / 'fixtures/store-checkpoint.sql'
        with closing(sqlite3.connect(root / 'state.sqlite')) as db:
            db.executescript(fixture.read_text())
            db.executescript('''
                CREATE TABLE task_space_saves (task INTEGER PRIMARY KEY, k INTEGER NOT NULL);
                CREATE TABLE task_parks (task INTEGER PRIMARY KEY, k INTEGER NOT NULL, parked REAL NOT NULL);
                CREATE TABLE idle_trims (task INTEGER PRIMARY KEY, idle_since REAL NOT NULL);
                CREATE TABLE idle_trim_workers (worker INTEGER PRIMARY KEY);
                CREATE TABLE results_fade_claims (task INTEGER PRIMARY KEY, stage TEXT NOT NULL, claimed INTEGER NOT NULL);
                CREATE TABLE results_blocked (task INTEGER PRIMARY KEY, path TEXT NOT NULL);
                CREATE TABLE results_shrunk (task INTEGER NOT NULL, k INTEGER NOT NULL, PRIMARY KEY(task,k));
                CREATE TABLE code_requests (id INTEGER PRIMARY KEY);
                CREATE TABLE code_request_writes (request INTEGER REFERENCES code_requests(id));
                CREATE TABLE host_samples (id INTEGER PRIMARY KEY, sample TEXT);
                CREATE TABLE record_compactions (id INTEGER PRIMARY KEY);
                CREATE TABLE active_questions (id INTEGER PRIMARY KEY);
                INSERT INTO host_samples VALUES (1, 'sample');
                CREATE TRIGGER task_park_end AFTER UPDATE OF status ON tasks BEGIN DELETE FROM task_parks WHERE task=NEW.id; END;
                CREATE TRIGGER task_space_close AFTER UPDATE OF status ON tasks WHEN NEW.copy='saving'
                    BEGIN DELETE FROM task_space_saves WHERE task=NEW.id; END;
                CREATE TRIGGER task_space_round AFTER INSERT ON task_iterations BEGIN DELETE FROM task_space_saves; END;
                UPDATE tasks SET copy='held',copy_reason='fixture' WHERE id=1;
                UPDATE close_items SET nudged=1;
                INSERT INTO settings VALUES ('closed_copy_state:5', '{}'), ('close_save_holds', '{}'),
                    ('idle_trim', '24'), ('stray_report_enabled', 'true'), ('chat_mcp_initial_v1', 'true'),
                    ('chat_mcp_tags_v1', 'true'), ('inherit_tag_defaults_v1', 'true'), ('legacy_rules_v2', 'true'),
                    ('cleanup_cursor', '"worktrees/task-5"'), ('tag_mcp:personal_agent', '["notes"]');''')
            db.execute("UPDATE wait_jobs SET then_prompt='retired'")
            db.commit()
            jobs = [tuple(row) for row in db.execute('SELECT id,uid,status,title FROM tasks ORDER BY id')]
        store = Store(root)
        self.addCleanup(store.close)
        names = {row[0] for row in store.db.execute('SELECT name FROM sqlite_master')}
        self.assertEqual(names & (set(RETIRED_TABLES) | set(RETIRED_TRIGGERS)), set())
        for table, columns in RETIRED_COLUMNS.items():
            expected = set() if sqlite3.sqlite_version_info >= (3, 35, 0) else columns
            self.assertEqual(columns & store._columns(table), expected, table)
        self.assertEqual([tuple(row) for row in store.db.execute('SELECT id,uid,status,title FROM tasks ORDER BY id')], jobs)
        self.assertEqual(store.get('cleanup_cursor'), 'worktrees/task-5')
        self.assertEqual(store.get('tag_mcp:personal_agent'), ['notes'])
        for key in ('closed_copy_state:5', 'close_save_holds', 'idle_trim', 'stray_report_enabled'):
            self.assertIsNone(store.get(key), key)
        for key in ('chat_mcp_initial_v1', 'chat_mcp_tags_v1', 'inherit_tag_defaults_v1', 'legacy_rules_v2'):
            self.assertIs(store.get(key), True, key)
        self.assertEqual(store.db.execute('PRAGMA user_version').fetchone()[0], SCHEMA_VERSION)
        self.assertEqual([tuple(row) for row in store.db.execute('PRAGMA integrity_check')], [('ok',)])
        self.assertEqual(store.db.execute('PRAGMA foreign_key_check').fetchall(), [])
        store.close()
        Store(root).close()

    def test_upgrade_on_older_sqlite_keeps_columns_and_retires_other_state(self):
        root = self.root / 'older-sqlite'
        root.mkdir()
        fixture = Path(__file__).parent / 'fixtures/store-checkpoint.sql'
        with closing(sqlite3.connect(root / 'state.sqlite')) as db:
            db.executescript(fixture.read_text())
            db.executescript("""CREATE TABLE task_space_saves (task INTEGER PRIMARY KEY);
                CREATE TRIGGER task_space_close AFTER UPDATE OF status ON tasks WHEN NEW.copy='saving'
                    BEGIN DELETE FROM task_space_saves WHERE task=NEW.id; END;
                INSERT INTO settings VALUES ('stray_report_enabled', 'true');""")
        with patch.object(sqlite3, 'sqlite_version_info', (3, 34, 1)):
            store = Store(root)
        self.addCleanup(store.close)
        for table, columns in RETIRED_COLUMNS.items():
            self.assertLessEqual(columns, store._columns(table), table)
        names = {row[0] for row in store.db.execute('SELECT name FROM sqlite_master')}
        self.assertTrue({'task_space_saves', 'task_space_close'}.isdisjoint(names))
        self.assertIsNone(store.get('stray_report_enabled'))
        self.assertEqual(store.db.execute('PRAGMA user_version').fetchone()[0], SCHEMA_VERSION)

    def test_a_store_older_than_the_floor_fails_unchanged_and_points_to_records_restore(self):
        for name in ('store-2.0.sql', 'store-checkpoint.sql'):
            with self.subTest(fixture=name):
                root = self.root / ('old-' + name)
                root.mkdir()
                with closing(sqlite3.connect(root / 'state.sqlite')) as db:
                    db.executescript((Path(__file__).parent / 'fixtures' / name).read_text())
                    if name == 'store-checkpoint.sql':
                        db.execute('ALTER TABLE outbox RENAME COLUMN sender TO missing_floor_column')
                        db.commit()
                    before = list(db.iterdump())
                with self.assertRaisesRegex(RuntimeError, 'older than this Torii can upgrade.*records restore --source'):
                    Store(root)
                with closing(sqlite3.connect(root / 'state.sqlite')) as db:
                    self.assertEqual(list(db.iterdump()), before)

    def test_a_job_with_a_retired_status_is_below_the_floor(self):
        root = self.root / 'proposed'
        root.mkdir()
        with closing(sqlite3.connect(root / 'state.sqlite')) as db:
            db.executescript((Path(__file__).parent / 'fixtures/store-checkpoint.sql').read_text())
            db.execute('PRAGMA ignore_check_constraints=ON')
            db.execute("UPDATE tasks SET status='proposed' WHERE id=3")
            db.commit()
        with self.assertRaisesRegex(RuntimeError, 'retired status'):
            Store(root)

    def test_a_version_2_store_loses_dead_cleanup_settings_and_failures_of_retired_sweeps(self):
        root = self.root / 'version-2'
        dead = ('closed_worktree_cleanup_enabled', 'closed_worktree_cleanup_cursor', 'results_trim',
                'job_limits_scratch_cursor', 'session_cleanup_cursor', 'session_cleanup_scan',
                'cleanup_report_since', 'cleanup_report_cursor')
        with closing(Store(root)) as old:
            with old.db:
                old.db.executemany("INSERT INTO settings VALUES (?,'1')", [(key,) for key in dead + ('cleanup_cursor',)])
                old.db.executemany("INSERT INTO sweep_failures VALUES (?,'/gone',1,0,0,0,NULL)",
                                   [(sweep,) for sweep in ('scratch-worktree', 'closed-copy-delete', 'idle-trim', 'cleanup')])
                old.db.execute('PRAGMA user_version=2')
        store = Store(root)
        self.addCleanup(store.close)
        self.assertEqual([key for key in dead + ('cleanup_cursor',) if store.get(key) is not None], ['cleanup_cursor'])
        self.assertEqual([row[0] for row in store.db.execute('SELECT sweep FROM sweep_failures')], ['cleanup'])

    def test_upgraded_and_fresh_stores_are_at_the_schema_version(self):
        fresh = Store(self.root / 'fresh')
        self.addCleanup(fresh.close)
        for store in (self.store, fresh):
            self.assertEqual(store.db.execute('PRAGMA user_version').fetchone()[0], SCHEMA_VERSION)

    def test_checkpoint_pairing_and_group_mode_are_preserved(self):
        settings = {row['key']: json.loads(row['value']) for row in self.original_rows['settings']}
        keys = ('owner', 'group', 'group_type', 'mode')
        self.assertEqual({key: self.store.get(key) for key in keys},
                         {key: settings.get(key) for key in keys})
        self.assertEqual(self.store.get('mode'), 'group')
        self.assertIn(self.store.get('group_type'), ('group', 'supergroup'))
        self.assertIsNotNone(self.store.get('owner'))
        for topic in self.store.topics():
            if 'mode' in topic:
                self.assertEqual(topic['mode'], 'group')

    def test_checkpoint_worker_statuses_can_be_listed(self):
        statuses = {row[0] for row in self.store.db.execute('SELECT DISTINCT status FROM workers')}
        self.assertTrue(statuses <= set(control_api.WORKER_STATUSES))
        for status in sorted(statuses):
            with self.subTest(status=status):
                result = control_api.op_workers_list(self.store, control_api.Context(), status=status)
                self.assertTrue(result.ok)
                expected = {row['id'] for row in self.store.db.execute(
                    'SELECT id FROM workers WHERE status=?', (status,))}
                self.assertTrue(expected)
                self.assertEqual({row['id'] for row in result.data['workers']}, expected)

    def test_checkpoint_accepts_every_handled_message_kind(self):
        handled_kinds = message_kinds()
        saved_kinds = {row[0] for row in self.store.db.execute('SELECT DISTINCT kind FROM messages')}
        self.assertTrue(saved_kinds <= handled_kinds)
        topic = next(topic['id'] for topic in self.store.topics() if topic['thread'] == 2)
        for kind in sorted(handled_kinds):
            with self.subTest(kind=kind):
                before = self.store.db.execute('SELECT COUNT(*) FROM messages').fetchone()[0]
                text = 'Upgrade probe ' + kind
                row = self.store.message_save(topic, kind, text)
                self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM messages').fetchone()[0], before + 1)
                self.assertEqual((row['kind'], row['text']), (kind, text))
                saved = self.store.db.execute('SELECT kind,text FROM messages WHERE id=?', (row['id'],)).fetchone()
                self.assertEqual(tuple(saved), (kind, text))

    def test_second_checkpoint_open_changes_neither_schema_nor_rows(self):
        before_schema, before_rows = schema(self.store.db), rows(self.store.db)
        self.store.close()
        self.store = Store(self.root)
        self.assertEqual(schema(self.store.db), before_schema)
        self.assertEqual(rows(self.store.db), before_rows)
