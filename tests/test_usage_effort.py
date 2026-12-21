import tempfile
import unittest
from pathlib import Path

from coordinator import control_api, mcp
from coordinator.store import Store
from tests.support import owner_request


class UsageEffortTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.temp.name))
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test',?,1)",
                                  (self.temp.name,))
        self.task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def test_worker_effort_defaults_and_accepts_explicit_levels(self):
        schema = mcp.input_schema(control_api.BY_ID['workers.spawn'])['properties']['effort']
        self.assertEqual(schema['enum'], ['low', 'medium', 'high', 'xhigh', 'max', 'persistent'])
        for requested in (None, 'low', 'medium', 'high', 'xhigh', 'max', 'persistent'):
            params = {'task': self.task['id'], 'provider': 'codex', 'prompt': 'Build %s' % requested,
                      'kind': 'general', 'message': owner_request(self.store, self.task['id'])}
            if requested:
                params['effort'] = requested
            created = control_api.call(self.store, 'workers.spawn', params, topic='1:2')
            self.assertTrue(created.ok, created.text)
            worker = control_api.call(self.store, 'workers.get', {'worker': created.data['worker']}, topic='1:2')
            self.assertEqual(worker.data['effort'], requested or 'high')
            listed = control_api.call(self.store, 'workers.list', {'task': self.task['id']}, topic='1:2')
            self.assertIn('effort', listed.data['workers'][0])
            self.assertIn('effort ' + (requested or 'high'), listed.text)
        refused = control_api.call(self.store, 'workers.spawn', dict(params, effort='invalid'), topic='1:2')
        self.assertFalse(refused.ok)

    def test_workers_spawn_persistent_requires_codex_gpt_6_3_astra_and_clamps_small_default(self):
        with self.store.db:
            self.store.put('accounts', {'one': {}})
        route_ok = control_api.call(self.store, 'workers.spawn',
                                    {'task': self.task['id'], 'kind': 'general', 'prompt': 'Route persistent',
                                     'effort': 'persistent'}, topic='1:2')
        self.assertTrue(route_ok.ok, route_ok.text)
        self.assertEqual(control_api.call(self.store, 'workers.get',
                                          {'worker': route_ok.data['worker']}, topic='1:2').data['effort'],
                         'persistent')
        owner = owner_request(self.store, self.task['id'])
        for label, params in (
                ('small-route', {'kind': 'small', 'effort': 'persistent'}),
                ('judgment-claude', {'kind': 'judgment', 'reason': 'Blind judge', 'effort': 'persistent'}),
                ('explicit-claude', {'kind': 'general', 'provider': 'claude', 'effort': 'persistent', 'message': owner}),
                ('explicit-luna', {'kind': 'general', 'provider': 'codex', 'model': 'gpt-6-luna',
                                   'effort': 'persistent', 'message': owner}),
                ('explicit-antigravity', {'kind': 'general', 'provider': 'antigravity', 'effort': 'persistent', 'message': owner}),
                ('explicit-opencode', {'kind': 'general', 'provider': 'opencode', 'effort': 'persistent', 'message': owner})):
            with self.subTest(case=label):
                refused = control_api.call(self.store, 'workers.spawn',
                                           dict(params, task=self.task['id'], prompt='Try ' + label), topic='1:2')
                self.assertFalse(refused.ok)
                self.assertIn('Codex gpt-6.3-astra', refused.text)
        self.assertTrue(control_api.call(self.store, 'effort.worker',
                                         {'provider': 'codex', 'effort': 'persistent'}, topic='1:2').ok)
        small = control_api.call(self.store, 'workers.spawn',
                                 {'task': self.task['id'], 'kind': 'small', 'prompt': 'Quick lookup'}, topic='1:2')
        self.assertTrue(small.ok, small.text)
        self.assertEqual(control_api.call(self.store, 'workers.get',
                                          {'worker': small.data['worker']}, topic='1:2').data['effort'], 'high')
        self.store.put('codex_model', 'gpt-6-luna')
        refused_default = control_api.call(self.store, 'workers.spawn',
                                           {'task': self.task['id'], 'kind': 'general', 'provider': 'codex',
                                            'prompt': 'Default luna', 'effort': 'persistent', 'message': owner},
                                           topic='1:2')
        self.assertFalse(refused_default.ok)
        self.assertIn('Codex gpt-6.3-astra', refused_default.text)

    def test_job_status_shows_active_worker_effort(self):
        from coordinator.controls import _status_card
        created = control_api.call(self.store, 'workers.spawn',
                                   {'task': self.task['id'], 'provider': 'codex',
                                    'prompt': 'Build', 'effort': 'high',
                                        'kind': 'general', 'message': owner_request(self.store, self.task['id'])}, topic='1:2')
        self.assertTrue(created.ok)
        self.assertIn('%d high' % created.data['worker'], _status_card(self.store, '1:2'))
