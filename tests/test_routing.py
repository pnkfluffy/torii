import json
import tempfile
import time
from types import SimpleNamespace
import unittest
from pathlib import Path
from unittest.mock import patch

from coordinator import control_api, mcp, moves, routing
from coordinator.store import Store


class RoutingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = Store(Path(self.temp.name))
        self.addCleanup(self.store.close)
        with self.store.db:
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                  ('1:2', 1, 2, 'Chat', self.temp.name))
            self.store.put('group', 1)
            self.store.put('mode', 'group')
            self.store.put('coordinator_home_topic', '1:2')
            self.store.put('accounts', {'one': {}})
        self.task = self.store.task_create('1:2', 'Task', worktree=self.temp.name)

    def call(self, op, source='cli', **params):
        with self.store.db:
            return control_api.call(self.store, op, params, topic='1:2', source=source)

    def spawn(self, **params):
        result = self.call('workers.spawn', task=self.task['id'], prompt='Brief', **params)
        if not result.ok:
            return result
        return dict(self.store.db.execute('SELECT provider,model,effort,kind FROM workers WHERE id=?',
                                          (result.data['worker'],)).fetchone())

    def test_entries_parse_and_the_google_plan_takes_gemini_models_only(self):
        self.assertEqual(routing.parse('codex/gpt-6.2-sol@high'),
                         {'provider': 'codex', 'model': 'gpt-6.2-sol', 'effort': 'high'})
        self.assertEqual(routing.parse('claude'), {'provider': 'claude', 'model': None, 'effort': None})
        self.assertEqual(routing.parse(' stop '), routing.STOP)
        for bad in ('antigravity', 'antigravity/claude-opus-5-5-high', 'antigravity/gpt-oss-120b-medium',
                    'claude/gpt-6.2-sol', 'codex/claude-opus-5-5', 'codex/gemini-4-neon-high', 'opencode/model-x',
                    'codex@huge'):
            with self.subTest(entry=bad), self.assertRaises(control_api.Refused):
                routing.parse(bad)
        for bad in ('stop', 'claude, stop, codex', ''):
            with self.subTest(order=bad), self.assertRaises(control_api.Refused):
                routing.parse_order(bad)
        for entries in routing.DEFAULT_ROUTES.values():
            self.assertTrue(all(isinstance(routing.parse(entry), dict) for entry in entries))
            self.assertFalse(any(entry.endswith('@persistent') for entry in entries))

    def test_persistent_effort_route_only_allows_codex_gpt_6_3_astra(self):
        self.assertEqual(routing.parse('codex/gpt-6.3-astra@persistent'),
                         {'provider': 'codex', 'model': 'gpt-6.3-astra', 'effort': 'persistent'})
        for bad in ('codex@persistent', 'codex/gpt-6-luna@persistent', 'codex/gpt-6.2-astra@persistent',
                    'codex/gpt-6-astra@persistent', 'claude@persistent', 'claude/claude-opus-5-5@persistent',
                    'antigravity/gemini-4-neon-high@persistent'):
            with self.subTest(entry=bad), self.assertRaises(control_api.Refused) as caught:
                routing.parse(bad)
            self.assertIn('Codex gpt-6.3-astra', str(caught.exception))
        ok = self.call('routing.set', kind='general', order='codex/gpt-6.3-astra@persistent, claude/claude-opus-5-5@high')
        self.assertTrue(ok.ok, ok.text)
        self.assertEqual(self.spawn(kind='general'),
                         {'provider': 'codex', 'model': 'gpt-6.3-astra', 'effort': 'persistent', 'kind': 'general'})
        for bad_order in ('claude/claude-opus-5-5@persistent', 'codex/gpt-6-luna@persistent', 'codex@persistent'):
            with self.subTest(order=bad_order):
                refused = self.call('routing.set', kind='general', order=bad_order)
                self.assertFalse(refused.ok)
                self.assertIn('Codex gpt-6.3-astra', refused.text)

    def test_each_provider_route_names_only_models_its_plan_runs(self):
        claude, chatgpt = 'A Claude route must name a Claude model.', 'A ChatGPT route must name a ChatGPT model.'
        google = 'An Antigravity route must name a Gemini model: the Google plan runs Gemini work only.'
        for entry, refused in (
                ('claude', None), ('claude/opus', None), ('claude/claude-x', None), ('claude/gpt-6', claude),
                ('claude/gemini-4', claude), ('codex', None), ('codex/gpt-6', None), ('codex/claude-x', chatgpt),
                ('codex/fable', chatgpt), ('codex/gemini-4', chatgpt), ('antigravity', google),
                ('antigravity/gemini-4', None), ('antigravity/claude-x', google), ('antigravity/opus', google),
                ('antigravity/gpt-6', google)):
            with self.subTest(entry=entry):
                if refused is None:
                    provider, _, model = entry.partition('/')
                    self.assertEqual(routing.parse(entry + '@low'),
                                     {'provider': provider, 'model': model or None, 'effort': 'low'})
                    continue
                with self.assertRaises(control_api.Refused) as caught:
                    routing.parse(entry)
                self.assertEqual(str(caught.exception), refused)
        for entry in ('opencode', 'opencode/gemini-4', 'kimi/x'):
            with self.subTest(entry=entry), self.assertRaises(control_api.Refused) as caught:
                routing.parse(entry)
            self.assertEqual(str(caught.exception), 'Route %r must be provider[/model][@effort] with provider '
                                                    'claude, codex or antigravity.' % entry)

    def test_only_claude_routes_need_saved_accounts_to_take_a_worker(self):
        self.store.put('routes', {'general': ['claude/claude-opus-5-5', 'codex/gpt-6.2-sol',
                                              'antigravity/gemini-4-argon-high']})

        def providers():
            return [entry['provider'] for entry in routing.candidates(self.store, 'general', self.task)]
        with patch('coordinator.workers.spawn_refusal', return_value=None):
            self.assertEqual(providers(), ['claude', 'codex', 'antigravity'])
            self.store.put('accounts', {})
            self.assertEqual(providers(), ['codex', 'antigravity'])

    def test_spawn_by_kind_uses_the_first_route_that_can_take_the_worker(self):
        self.assertEqual(self.spawn(kind='general'),
                         {'provider': 'codex', 'model': 'gpt-6.3-astra', 'effort': 'high', 'kind': 'general'})
        self.assertEqual(self.spawn(kind='judgment', effort='max', reason='Blind judge'),
                         {'provider': 'claude', 'model': 'claude-fable-5-2', 'effort': 'max', 'kind': 'judgment'})
        self.assertEqual(self.spawn(kind='writing'),
                         {'provider': 'claude', 'model': 'claude-opus-5-5', 'effort': 'medium', 'kind': 'writing'})
        owner = self.store.message_save('1:2', 'owner', 'Use Luna for this design.')['id']
        self.assertEqual(self.spawn(kind='design', reason='UI design', provider='codex', model='gpt-6-luna', message=owner),
                         {'provider': 'codex', 'model': 'gpt-6-luna', 'effort': 'high', 'kind': 'design'})
        for params, text in (({}, 'workers.spawn needs kind.'), ({'kind': 'poetry'}, 'judgment, design'),
                             ({'kind': 'general', 'model': 'gpt-6-luna'}, 'Give model only with provider.')):
            with self.subTest(params=params):
                result = self.spawn(**params)
                self.assertFalse(result.ok)
                self.assertIn(text, result.text)
        self.store.put('codex_enabled', False)
        self.assertEqual(self.spawn(kind='image').text,
                         'No route of kind image can take this worker now. See routing.show.')

    def test_coordinator_spawns_workers_for_jobs_in_its_own_chat(self):
        self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                              ('1:3', 1, 3, 'Writing', self.temp.name))
        owner = self.store.message_save('1:2', 'owner', 'Draft a story')['id']
        event = self.store.message_save('1:3', 'event', 'Draft a story')['id']

        def tool(name, **arguments):
            return mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
                'name': name, 'arguments': arguments}}, topic='1:3')

        def data(result):
            self.assertFalse(result['isError'], result)
            return json.loads(result['content'][0]['text'].splitlines()[-1])

        other = data(tool('tasks_create', message=owner, cross_topic=True, title='Draft a story'))['id']
        self.assertEqual(self.store.task_get(other)['topic'], '1:2')
        for route in ({'kind': 'writing'}, {'kind': 'writing', 'provider': 'claude', 'message': owner}):
            with self.subTest(route=route):
                refused = tool('workers_spawn', task=other, prompt='Write a draft', **route)
                self.assertTrue(refused['isError'], refused)
                self.assertIn('Create the job in your own chat from your event message', refused['content'][0]['text'])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM workers').fetchone()[0], 0)

        own = data(tool('tasks_create', message=event, title='Draft a story'))['id']
        worker = data(tool('workers_spawn', task=own, kind='writing', prompt='Write a draft'))['worker']
        self.store.worker_complete(worker, {'success': True, 'text': 'Draft complete'})
        self.assertEqual([(row['topic'], row['source_worker']) for row in self.store.messages_pending()
                          if row['kind'] == 'worker_result'], [('1:3', worker)])

    def test_an_available_antigravity_route_takes_writing_and_plugin_chats(self):
        with patch('coordinator.workers.spawn_refusal', return_value=None):
            self.assertEqual(self.spawn(kind='writing')['provider'], 'antigravity')
            self.assertEqual(self.spawn(kind='writing')['model'], 'gemini-4-argon-high')
            with patch('coordinator.claude_settings.plugin_switches', return_value={'p': True}):
                self.assertEqual(self.spawn(kind='image')['provider'], 'antigravity')
            self.store.put('chat_tags:1:2', ['dev_agent'])
            self.assertEqual(self.spawn(kind='image')['provider'], 'antigravity')

    def test_a_dev_chat_routes_a_goal_worker_to_antigravity_first(self):
        self.store.put('antigravity_enabled', True)
        self.store.put('opencode_enabled', True)
        self.store.put('chat_tags:1:2', ['dev_agent'])
        self.store.put('routes', {'general': ['antigravity/gemini-4-neon-high', 'codex']})
        task = self.store.task_get(self.task['id'])
        first = routing.parse('antigravity/gemini-4-neon-high')
        with patch.dict('coordinator.workers.ACCOUNT_REFUSALS', {'antigravity': lambda store, model: None}):
            self.assertIsNone(moves.refusal(self.store, first, task, 'Tests pass'))
            self.assertEqual([moves.text(entry) for entry in routing.candidates(self.store, 'general', task, 'Tests pass')],
                             ['antigravity/gemini-4-neon-high', 'codex'])
            self.assertEqual(routing.pick(self.store, 'general', task, 'Tests pass'), first)
            self.assertEqual(self.spawn(kind='general', goal='Tests pass', work='dev'),
                             {'provider': 'antigravity', 'model': 'gemini-4-neon-high', 'effort': 'medium', 'kind': 'general'})
        opencode = {'provider': 'opencode', 'model': None}
        self.assertEqual(moves.refusal(self.store, opencode, task), 'OpenCode workers do not run plugins.')
        self.store.put('chat_tags:1:2', [])
        self.assertEqual(moves.refusal(self.store, opencode, task, 'Tests pass'),
                         "OpenCode workers don't take goals. Use Claude or Codex.")

    def test_a_loadout_swap_sets_a_route_list_for_a_while(self):
        owner = self.store.message_save('1:2', 'owner', 'Use Claude for general work today', telegram_message=7)['id']

        def swap(value, key='routes.general'):
            return self.call('loadout.swap', key=key, value=value, until='1d', reason='Owner asked', message=owner)
        self.assertFalse(swap('opencode').ok)
        self.assertFalse(swap('claude', key='routes.poetry').ok)
        self.assertFalse(swap('claude', key='route.claude').ok)
        made = swap('claude/claude-opus-5-5, stop')
        self.assertTrue(made.ok, made.text)
        self.assertEqual(self.spawn(kind='general')['model'], 'claude-opus-5-5')
        from coordinator import loadout
        self.assertIn('route general work to "claude/claude-opus-5-5, stop"', loadout.render(self.store, '1:2'))
        self.assertTrue(self.call('loadout.unswap', id=made.data['id']).ok)
        self.assertEqual(self.spawn(kind='general')['provider'], 'codex')

    def test_set_and_show(self):
        self.assertFalse(self.call('routing.set', source='mcp', kind='general', order='claude').ok)
        result = self.call('routing.set', kind='general', order='claude/claude-opus-5-5@high, codex, stop')
        self.assertTrue(result.ok, result.text)
        self.assertEqual(self.store.get('routes'), {'general': ['claude/claude-opus-5-5@high', 'codex', 'stop']})
        self.assertEqual(self.spawn(kind='general')['model'], 'claude-opus-5-5')
        self.assertFalse(self.call('routing.set', kind='general', order='antigravity').ok)
        self.assertTrue(self.call('routing.set', kind='all', order='codex').ok)
        self.assertEqual(sorted(self.store.get('routes')), sorted(routing.TEXT_KINDS))
        shown = self.call('routing.show')
        self.assertIn('image: antigravity/gemini-4-neon-high → codex (default)', shown.text)
        self.assertEqual(shown.data['general']['routes'], ['codex'])
        self.assertTrue(self.call('routing.set', kind='all').ok)
        self.assertEqual(self.store.get('routes'), {})
        self.store.put('routes', {'general': ['opencode/model-x']})
        self.assertEqual(routing.routes(self.store)['general'], [routing.parse('codex/gpt-6.3-astra@high')])
        schema = mcp.input_schema(control_api.BY_ID['workers.spawn'])
        self.assertEqual(schema['properties']['kind']['enum'], list(routing.KINDS))
        self.assertNotIn('provider', schema['required'])


    def launch(self, source, **params):
        arguments = dict({'task': self.task['id'], 'prompt': 'Brief'}, **params)
        if source == 'cli':
            return self.call('workers.spawn', **arguments)
        reply = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
            'name': 'workers_spawn', 'arguments': arguments}}, topic='1:2')
        text = reply['content'][0]['text']
        return SimpleNamespace(ok=not reply['isError'], text=text,
                               data=None if reply['isError'] else json.loads(text.splitlines()[-1]))

    def provenance(self, result):
        self.assertTrue(result.ok, result.text)
        return dict(self.store.db.execute(
            'SELECT provider,model,kind,launch_source,route_reason,resolved_route,override_source,override_message '
            'FROM workers WHERE id=?', (result.data['worker'],)).fetchone())

    def test_every_launch_path_needs_an_explicit_kind(self):
        self.assertIn('kind', mcp.input_schema(control_api.BY_ID['workers.spawn'])['required'])
        owner = self.store.message_save('1:2', 'owner', 'Use Claude.')['id']
        for source in ('cli', 'mcp'):
            for params in ({}, {'kind': None}, {'provider': 'claude', 'message': owner},
                           {'provider': 'antigravity', 'model': 'gemini-4-neon-high', 'kind': None, 'message': owner}):
                with self.subTest(source=source, params=params):
                    result = self.launch(source, **params)
                    self.assertFalse(result.ok)
                    self.assertIn('workers.spawn needs kind.', result.text)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM workers').fetchone()[0], 0)

    def test_judgment_and_design_need_a_reason_that_the_worker_keeps(self):
        for source in ('cli', 'mcp'):
            for kind in ('judgment', 'design'):
                for blank in ({}, {'reason': ''}, {'reason': '   '}):
                    with self.subTest(source=source, kind=kind, blank=blank):
                        result = self.launch(source, kind=kind, **blank)
                        self.assertFalse(result.ok)
                        self.assertIn('kind=%s needs reason=' % kind if not blank else 'for reason.', result.text)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM workers').fetchone()[0], 0)
        with patch('coordinator.workers.spawn_refusal', return_value=None):
            judged = self.provenance(self.launch('mcp', kind='judgment', reason=' Independent risky-change review '))
            designed = self.provenance(self.launch('cli', kind='design', reason='UI design'))
            general = self.provenance(self.launch('cli', kind='general'))
        self.assertEqual(judged, {'provider': 'claude', 'model': 'claude-fable-5-2', 'kind': 'judgment',
                                  'launch_source': 'coordinator:Chat', 'route_reason': 'Independent risky-change review',
                                  'resolved_route': 'claude/claude-fable-5-2@high', 'override_source': 'route',
                                  'override_message': None})
        self.assertEqual((designed['route_reason'], designed['launch_source']), ('UI design', 'cli'))
        self.assertEqual((general['route_reason'], general['resolved_route']), (None, 'codex/gpt-6.3-astra@high'))

    def test_an_explicit_provider_or_model_needs_a_same_chat_owner_request_on_every_path(self):
        with self.store.db:
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                  ('1:3', 1, 3, 'Other chat', self.temp.name))
            owner = self.store.message_save('1:2', 'owner', 'Use this model.')['id']
            callback = self.store.message_save('1:2', 'callback', 'Resume')['id']
            other = self.store.message_save('1:3', 'owner', 'Use this model here.')['id']
        overrides = ({'provider': 'claude', 'model': 'claude-opus-5-5'}, {'provider': 'claude'},
                     {'provider': 'codex', 'model': 'gpt-6-luna'}, {'provider': 'antigravity', 'model': 'gemini-4-neon-high'},
                     {'provider': 'opencode'})
        with patch('coordinator.workers.spawn_refusal', return_value=None):
            for source in ('cli', 'mcp'):
                for override in overrides:
                    for cited in ({}, {'message': callback}, {'message': other}):
                        with self.subTest(source=source, override=override, cited=cited):
                            result = self.launch(source, kind='writing', **override, **cited)
                            self.assertFalse(result.ok)
                            self.assertIn('Pass kind and let Torii pick', result.text)
                    with self.subTest(source=source, override=override, cited=owner):
                        row = self.provenance(self.launch(source, kind='writing', message=owner, prompt=source, **override))
                        self.assertEqual((row['provider'], row['kind'], row['override_source'], row['override_message']),
                                         (override['provider'], 'writing', 'owner_message', owner))
            self.assertFalse(self.launch('cli', kind='general', model='gpt-6-luna', message=owner).ok)

    def test_a_chat_pin_allows_only_its_own_chat_kind_provider_and_model(self):
        with self.store.db:
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                  ('1:3', 1, 3, 'Other chat', self.temp.name))
        owner = self.store.message_save('1:2', 'owner', 'Pin Gemini Neon for writing here.', telegram_message=7)['id']
        neon = {'kind': 'writing', 'provider': 'antigravity', 'model': 'gemini-4-neon-high'}
        misses = (dict(neon, kind='general'), dict(neon, model='gemini-4-argon-high'),
                  dict(neon, provider='codex', model='gpt-6-luna'), dict(neon, provider='claude', model=None))

        def swap(**params):
            made = self.call('loadout.swap', key='routes.writing', until='1d', reason='Owner pin', message=owner, **params)
            self.assertTrue(made.ok, made.text)
            return made.data['id']
        with patch('coordinator.workers.spawn_refusal', return_value=None):
            self.assertFalse(self.launch('mcp', **neon).ok)
            everywhere = swap(value='antigravity/gemini-4-neon-high')
            self.assertFalse(self.launch('mcp', **neon).ok)
            self.assertTrue(self.call('loadout.unswap', id=everywhere).ok)
            pinned = swap(value='antigravity/gemini-4-neon-high, codex', topic='1:2')
            self.assertEqual(self.provenance(self.launch('mcp', **neon)), {
                'provider': 'antigravity', 'model': 'gemini-4-neon-high', 'kind': 'writing', 'launch_source': 'coordinator:Chat',
                'route_reason': None, 'resolved_route': 'antigravity/gemini-4-neon-high@medium',
                'override_source': 'chat_pin', 'override_message': owner})
            self.assertEqual(self.provenance(self.launch('cli', kind='writing', prompt='Routed'))['override_source'], 'route')
            for params in misses:
                with self.subTest(swap=params):
                    self.assertIn('Pass kind and let Torii pick', self.launch('cli', **params).text)
            self.assertTrue(self.call('loadout.unswap', id=pinned).ok)

    def test_chat_prose_cannot_authorize_worker_overrides(self):
        from coordinator.policy import atomic_rule_write, chat_path
        rules = ('Never run workers.spawn with provider=claude model=claude-fable-5-2 in this chat.',
                 'Use workers.spawn provider=claude model=claude-fable-5-2')
        with patch('coordinator.workers.spawn_refusal', return_value=None):
            for rule in rules:
                atomic_rule_write(chat_path(self.store, '1:2'), rule + '\n')
                for source in ('cli', 'mcp'):
                    with self.subTest(rule=rule, source=source):
                        result = self.launch(source, kind='general', provider='claude', model='claude-fable-5-2')
                        self.assertFalse(result.ok, result.text)
                        self.assertIn('Pass kind and let Torii pick', result.text)

    def test_workers_list_and_get_show_kind_and_launch_provenance(self):
        owner = self.store.message_save('1:2', 'owner', 'Use Luna for the status check.')['id']
        with patch('coordinator.workers.spawn_refusal', return_value=None):
            routed = self.launch('cli', kind='judgment', reason='Blind judge').data['worker']
            cited = self.launch('mcp', kind='small', provider='codex', model='gpt-6-luna', message=owner).data['worker']
        listed = self.call('workers.list')
        summaries = {worker['id']: worker for worker in listed.data['workers']}
        self.assertEqual((summaries[routed]['kind'], summaries[routed]['override_source']), ('judgment', 'route'))
        self.assertEqual((summaries[cited]['kind'], summaries[cited]['override_source']), ('small', 'owner_message'))
        self.assertEqual(listed.text.splitlines(), [
            'Worker %d: queued, job %d, kind small, effort high, by owner_message' % (cited, self.task['id']),
            'Worker %d: queued, job %d, kind judgment, effort high' % (routed, self.task['id'])])
        got = self.call('workers.get', worker=cited)
        self.assertEqual(got.text, 'Worker %d: queued, job %d, kind small, effort high' % (cited, self.task['id']))
        self.assertEqual({key: got.data[key] for key in ('kind', 'launch_source', 'route_reason', 'resolved_route',
                                                         'override_source', 'override_message', 'routed_from')},
                         {'kind': 'small', 'launch_source': 'coordinator:Chat', 'route_reason': None,
                          'resolved_route': 'codex/gpt-6-luna@high', 'override_source': 'owner_message',
                          'override_message': owner, 'routed_from': None})
        self.assertEqual(self.call('workers.get', worker=routed).data['route_reason'], 'Blind judge')

    def test_routing_show_and_spawn_help_publish_the_same_kind_definitions(self):
        shown = self.call('routing.show')
        tool = next(tool for tool in mcp.tools_list() if tool['name'] == 'workers_spawn')
        from coordinator.__main__ import describe
        for kind, use in routing.KINDS.items():
            with self.subTest(kind=kind):
                self.assertEqual(shown.data[kind]['use'], use)
                self.assertIn('Use for ' + use, shown.text)
                self.assertIn('%s: %s' % (kind, use), tool['inputSchema']['properties']['kind']['description'])
                self.assertIn('%s: %s' % (kind, use), describe(control_api.BY_ID['workers.spawn'])['description'])
        self.assertIn('kind', tool['inputSchema']['required'])
        for words in ('kind is required', 'judgment and design need reason', 'message=N', 'chat pin'):
            self.assertIn(words, tool['description'])
        self.assertIn('all browser-use work (including Ego Lite)', routing.KINDS['small'])
        self.assertIn('"Needs Fable judgment:" escalations', routing.KINDS['judgment'])

class FallbackTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = Store(Path(self.temp.name))
        self.addCleanup(self.store.close)
        with self.store.db:
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                  ('1:2', 1, 2, 'Chat', self.temp.name))
            self.store.put('coordinator_home_topic', '1:2')
            self.store.put('accounts', {'one': {}})
        self.task = self.store.task_create('1:2', 'Task', worktree=self.temp.name)
        self.out = set()
        self.pool = SimpleNamespace(
            store=self.store,
            accounts=SimpleNamespace(select=lambda model=None: None if 'claude' in self.out else 'one'),
            codex_accounts=SimpleNamespace(managed=lambda: True, automatic=lambda: True,
                                           select=lambda: None if 'codex' in self.out else 'c',
                                           uses_credits=lambda alias: 'credits' in self.out))
        self.pool.brokers = {
            'claude': SimpleNamespace(default_model=lambda: 'opus',
                                      capacity=lambda model: self.pool.accounts.select(model=model) is not None),
            'codex': SimpleNamespace(default_model=lambda: 'gpt-6.3-astra', capacity=lambda model: bool(
                self.store.get('codex_enabled', True) and self.pool.codex_accounts.managed()
                and self.pool.codex_accounts.select() is not None)),
            'antigravity': SimpleNamespace(default_model=lambda: 'g', capacity=lambda model: 'antigravity' not in self.out)}

    def worker(self, provider='codex', model=None, kind=None, fresh=1, session=None, goal=None, routed_from=None):
        now = time.time()
        with self.store.db:
            cursor = self.store.db.execute(
                'INSERT INTO workers(task,topic,provider,prompt,model,kind,fresh,session,goal,routed_from,created,updated) '
                'VALUES (?,?,?,?,?,?,?,?,?,?,?,?)', (self.task['id'], '1:2', provider, 'Brief', model, kind, fresh,
                                                     session, goal, routed_from, now, now))
        return dict(self.store.db.execute('SELECT * FROM workers WHERE id=?', (cursor.lastrowid,)).fetchone())

    def route(self, worker, failed=False):
        entry = moves.next_route(self.pool, worker, self.store.task_get(self.task['id']), failed)
        return entry and moves.text(entry)

    def notices(self):
        return [row[0] for row in self.store.db.execute('SELECT text FROM outbox ORDER BY id')]

    def test_chain_is_the_own_route_then_the_kind_list_then_the_same_tier_on_the_other_text_provider(self):
        def chain(**worker):
            return [moves.text(entry) for entry in moves.chain(self.store, dict({'model': None, 'kind': None}, **worker))]
        self.assertEqual(chain(provider='codex'), ['codex', 'claude/claude-opus-5-5'])
        self.assertEqual(chain(provider='claude', model='claude-haiku-5-5'),
                         ['claude/claude-haiku-5-5', 'codex/gpt-6.3-astra@high'])
        self.assertEqual(chain(provider='claude', model='claude-haiku-5-5', kind='small'),
                         ['claude/claude-haiku-5-5', 'codex/gpt-6-luna'])
        self.assertEqual(chain(provider='codex', model='gpt-6.3-astra', kind='general'),
                         ['codex/gpt-6.3-astra', 'claude/claude-opus-5-5'])
        self.assertEqual(chain(provider='claude', model='claude-fable-5-2', kind='judgment'),
                         ['claude/claude-fable-5-2', 'claude/claude-opus-5-5@high', 'codex/gpt-6.3-astra'])
        self.assertEqual(chain(provider='claude', model='claude-opus-5-5', kind='judgment'),
                         ['claude/claude-opus-5-5', 'claude/claude-fable-5-2@high', 'codex/gpt-6.3-astra'])
        self.assertEqual(chain(provider='claude', model='claude-opus-5-5', kind='general', routed_from='codex'),
                         ['codex/gpt-6.3-astra@high', 'claude/claude-opus-5-5@high'])
        self.assertEqual(chain(provider='antigravity', model='gemini-4-argon-high', kind='writing'),
                         ['antigravity/gemini-4-argon-high', 'claude/claude-opus-5-5', 'codex/gpt-6.3-astra'])
        self.assertEqual(chain(provider='antigravity', model='gemini-4-neon-high', kind='image'),
                         ['antigravity/gemini-4-neon-high', 'codex'])
        self.assertEqual(chain(provider='antigravity', model='gemini-4-neon-high'),
                         ['antigravity/gemini-4-neon-high', 'codex/gpt-6.3-astra@high', 'claude/claude-opus-5-5'])
        self.assertEqual(chain(provider='opencode'), ['opencode', 'codex/gpt-6.3-astra@high', 'claude/claude-opus-5-5'])
        self.store.put('routes', {'general': ['codex/gpt-6.2-sol@high', 'stop']})
        self.assertEqual(chain(provider='codex', model='gpt-6.2-sol', kind='general'), ['codex/gpt-6.2-sol'])
        self.assertEqual(chain(provider='claude', model='claude-opus-5-5'), ['claude/claude-opus-5-5', 'codex/gpt-6.2-sol@high'])

    def test_work_with_no_kind_walks_the_general_list(self):
        self.store.put('routes', {'general': ['codex/gpt-6-luna', 'claude/claude-sonnet-5-5']})
        self.assertIsNone(self.route(self.worker(provider='claude', model='claude-opus-5-5')))
        self.out.add('claude')
        self.assertEqual(self.route(self.worker(provider='claude', model='claude-opus-5-5')), 'codex/gpt-6-luna')
        self.assertEqual(self.route(self.worker(provider='claude', model='claude-opus-5-5', fresh=0, session='s')),
                         'codex/gpt-6-luna')
        self.out.add('codex')
        self.assertIsNone(self.route(self.worker(provider='claude', model='claude-opus-5-5')))

    def test_antigravity_enters_only_through_a_list_that_names_it_and_takes_dev_chat_goals(self):
        for kind in (None, *routing.KINDS):
            for provider, model in (('claude', 'claude-opus-5-5'), ('codex', 'gpt-6.2-sol')):
                named = {entry['provider'] for entry in routing.routes(self.store)[kind or 'general']}
                found = {entry['provider'] for entry in moves.chain(
                    self.store, {'provider': provider, 'model': model, 'kind': kind})}
                with self.subTest(kind=kind, provider=provider):
                    self.assertEqual('antigravity' in found, 'antigravity' in named)
        self.assertIsNone(self.route(self.worker(provider='claude', kind='writing')))
        self.out.add('codex')
        worker = self.worker(provider='codex', kind='image')
        with patch('coordinator.workers.spawn_refusal', return_value=None):
            self.assertEqual(self.route(worker), 'antigravity/gemini-4-neon-high')
            with patch('coordinator.claude_settings.plugin_switches', return_value={'p': True}):
                self.assertEqual(self.route(worker), 'antigravity/gemini-4-neon-high')
        self.store.put('antigravity_enabled', True)
        self.store.put('chat_tags:1:2', ['dev_agent'])
        with patch.dict('coordinator.workers.ACCOUNT_REFUSALS', {'antigravity': lambda store, model: None}):
            self.assertEqual(self.route(self.worker(provider='codex', kind='image', goal='Tests pass')),
                             'antigravity/gemini-4-neon-high')
            self.out.add('antigravity')
            self.assertIsNone(self.route(worker))

    def test_a_started_worker_keeps_its_session_on_another_model_of_its_provider(self):
        fable_out = set()
        self.pool.accounts = SimpleNamespace(select=lambda model=None: None if model in fable_out else 'one')
        worker = self.worker(provider='claude', model='claude-fable-5-2', kind='judgment', fresh=0, session='session-1')
        self.assertIsNone(self.route(worker, failed=True))
        fable_out.add('claude-fable-5-2')
        entry = moves.next_route(self.pool, worker, self.store.task_get(self.task['id']), True)
        self.assertEqual(moves.text(entry), 'claude/claude-opus-5-5@high')
        self.assertTrue(moves.move(self.pool, worker, entry, {'session_id': 'session-1'}))
        moved = dict(self.store.db.execute('SELECT * FROM workers WHERE id=?', (worker['id'],)).fetchone())
        self.assertEqual((moved['provider'], moved['model'], moved['session'], moved['fresh'], moved['prompt'], moved['status']),
                         ('claude', 'claude-opus-5-5', 'session-1', 0, 'Brief', 'queued'))
        self.assertEqual(self.notices(), [])

    def test_a_worker_that_torii_cannot_move_stays(self):
        self.out.add('codex')
        self.assertEqual(self.route(self.worker()), 'claude/claude-opus-5-5')
        self.pool.codex_accounts.automatic = lambda: False
        self.assertIsNone(self.route(self.worker()))
        self.pool.codex_accounts.automatic = lambda: True
        self.out.add('claude')
        self.assertIsNone(self.route(self.worker()))
        self.out.discard('codex')
        self.assertIsNone(self.route(self.worker(provider='antigravity', model='gemini-4-neon-high')))
        self.assertIsNone(self.route(self.worker(provider='opencode'), failed=True))

    def test_credits_keep_chatgpt_work_on_chatgpt(self):
        self.out.add('credits')
        self.assertIsNone(self.route(self.worker(kind='general', model='gpt-6.2-sol')))
        from coordinator.workers import WorkerPool
        pool = WorkerPool.__new__(WorkerPool)
        pool.__dict__.update(vars(self.pool))
        self.assertFalse(pool.can_move(self.worker(kind='general', model='gpt-6.2-sol')))
        self.out.add('codex')
        self.assertTrue(pool.can_move(self.worker(kind='general', model='gpt-6.2-sol')))

    def test_a_queued_worker_returns_to_its_normal_route(self):
        worker = self.worker(provider='claude', model='claude-opus-5-5', kind='general', routed_from='codex')
        self.assertEqual(self.route(worker), 'codex/gpt-6.3-astra@high')
        self.assertIsNone(self.route(self.worker(provider='claude', model='claude-opus-5-5', kind='general')))
        self.assertIsNone(self.route(self.worker(provider='codex', model='gpt-6.3-astra', kind='general')))
        self.assertEqual(self.route(self.worker(provider='codex', model='gpt-6.3-astra', kind='general'), failed=True),
                         'claude/claude-opus-5-5')
        self.store.put('routes', {'general': ['codex/gpt-6.2-sol', 'claude/claude-opus-5-5']})
        self.assertIsNone(self.route(self.worker(provider='claude', model='claude-opus-5-5', kind='general')))
        self.assertIsNone(self.route(self.worker(provider='claude', model='claude-opus-5-5')))
        self.assertIsNone(self.route(self.worker(provider='claude')))

    def test_worker_fallback_records_job_notes_without_sending_a_report(self):
        self.out.add('codex')
        for _ in range(2):
            worker = self.worker(kind='general', model='gpt-6.2-sol')
            entry = moves.next_route(self.pool, worker, self.store.task_get(self.task['id']), True)
            self.assertTrue(moves.move(self.pool, worker, entry))
            moved = self.store.db.execute('SELECT provider,model,effort,routed_from,status FROM workers WHERE id=?',
                                          (worker['id'],)).fetchone()
            self.assertEqual(tuple(moved), ('claude', 'claude-opus-5-5', 'medium', 'codex/gpt-6.2-sol', 'queued'))
            self.assertIn('ChatGPT is out; worker %d runs on Claude Opus 5.5.' % worker['id'],
                          self.store.task_get(self.task['id'])['notes'])
        self.assertEqual(self.notices(), [])

    def test_a_model_window_outage_keeps_named_claude_work_and_sends_no_provider_notice(self):
        fable_out = set()
        self.pool.accounts = SimpleNamespace(select=lambda model=None: None if (
            'claude' in self.out or model in fable_out) else 'one')
        fable_out.add('claude-fable-5-2')
        self.store.put('routes', {'judgment': ['claude/claude-fable-5-2', 'codex/gpt-6.2-sol']})
        for _ in range(2):
            worker = self.worker(provider='claude', model='claude-fable-5-2', kind='judgment')
            entry = moves.next_route(self.pool, worker, self.store.task_get(self.task['id']))
            self.assertEqual(moves.text(entry), 'codex/gpt-6.2-sol')
            self.assertTrue(moves.move(self.pool, worker, entry))
        self.assertEqual(self.notices(), [])

    def test_owner_views_show_the_route_now_and_the_table(self):
        self.assertEqual(routing.order_line(self.pool), 'Route now: ChatGPT gpt-6.3-astra → Claude Opus 5.5')
        self.out.update({'codex'})
        self.assertEqual(routing.order_line(self.pool), 'Route now: Claude Opus 5.5 · out: ChatGPT')
        self.out.update({'claude'})
        self.assertEqual(routing.order_line(self.pool), 'Route now: none, work waits · out: ChatGPT, Claude')
        self.out.clear()
        self.out.add('credits')
        self.store.put('routes', {'small': ['codex']})
        self.assertEqual(routing.order_line(self.pool), 'Route now: ChatGPT credits → Claude Opus 5.5 · owner routes: small')
        lines = routing.table_lines(self.store)
        self.assertEqual(lines[0], 'Routes:')
        self.assertIn('judgment: Claude Fable 5.2 → Claude Opus 5.5', lines)
        self.assertIn('image: Antigravity gemini-4-neon-high → ChatGPT', lines)
        from coordinator import control_ui
        self.assertIn('\n'.join(lines), control_ui._settings_view(self.store)[0])
        self.assertIn('Route now: ', control_ui._accounts_view(self.store, 0)[0])

    def test_only_chatgpt_routes_show_credits_in_the_route_now(self):
        self.out.add('credits')
        self.store.put('routes', {'general': ['antigravity/gemini-4-argon-high', 'claude/claude-opus-5-5', 'codex/gpt-6-luna']})
        self.assertEqual(routing.order_line(self.pool), 'Route now: Antigravity gemini-4-argon-high → Claude Opus 5.5 → '
                                                        'ChatGPT credits · owner routes: general')
        self.pool.codex_accounts.automatic = lambda: False
        self.assertEqual(routing.order_line(self.pool), 'Route now: Antigravity gemini-4-argon-high → Claude Opus 5.5 → '
                                                        'ChatGPT gpt-6-luna · owner routes: general')

    def test_each_provider_label_spells_only_its_own_model_names(self):
        for provider, model, expected in (
                ('claude', 'claude-opus-5-5', 'Claude Opus 5.5'), ('claude', 'claude-next', 'Claude Next'),
                ('claude', 'opus', 'Claude opus'), ('claude', None, 'Claude'),
                ('codex', 'claude-opus-5-5', 'ChatGPT claude-opus-5-5'), ('codex', None, 'ChatGPT'),
                ('antigravity', 'claude-opus-5-5', 'Antigravity claude-opus-5-5'),
                ('opencode', 'claude-opus-5-5', 'OpenCode claude-opus-5-5'), ('opencode', None, 'OpenCode')):
            with self.subTest(provider=provider, model=model):
                self.assertEqual(moves.label({'provider': provider, 'model': model}), expected)
        with self.assertRaises(KeyError):
            moves.label({'provider': 'kimi', 'model': 'claude-opus-5-5'})

    def test_only_codex_routes_stop_when_codex_delegation_is_off(self):
        task = self.store.task_get(self.task['id'])

        def refusals():
            return {provider: moves.refusal(self.store, {'provider': provider, 'model': None}, task)
                    for provider in ('claude', 'codex', 'antigravity', 'opencode')}
        none = {'claude': None, 'codex': None, 'antigravity': None, 'opencode': None}
        with patch('coordinator.workers.spawn_refusal', return_value=None):
            self.assertEqual(refusals(), none)
            self.store.put('codex_enabled', True)
            self.assertEqual(refusals(), none)
            self.store.put('codex_enabled', False)
            self.assertEqual(refusals(), dict(none, codex='Codex delegation is disabled.'))
            with self.assertRaises(KeyError):
                moves.refusal(self.store, {'provider': 'kimi', 'model': None}, task)

    def test_only_codex_work_needs_automatic_signed_in_accounts_and_delegation_to_move(self):
        self.store.put('antigravity_enabled', True)
        self.store.put('opencode_enabled', True)
        self.store.put('routes', {'general': ['claude/claude-opus-5-5', 'codex/gpt-6.2-sol',
                                              'antigravity/gemini-4-argon-high']})

        def routes():
            found = {}
            for provider in ('claude', 'codex', 'antigravity', 'opencode'):
                self.out = {provider}
                found[provider] = self.route(self.worker(provider=provider))
            return found
        claude, codex, google = 'claude/claude-opus-5-5', 'codex/gpt-6.2-sol', 'antigravity/gemini-4-argon-high'
        with patch('coordinator.workers.spawn_refusal', return_value=None):
            self.assertEqual(routes(), {'claude': codex, 'codex': claude, 'antigravity': claude, 'opencode': claude})
            self.pool.codex_accounts.automatic = lambda: False
            self.assertEqual(routes(), {'claude': codex, 'codex': None, 'antigravity': claude, 'opencode': claude})
            self.pool.codex_accounts.automatic = lambda: True
            self.pool.codex_accounts.managed = lambda: False
            self.assertEqual(routes(), {'claude': google, 'codex': None, 'antigravity': claude, 'opencode': claude})
            self.pool.codex_accounts.managed = lambda: True
            self.store.put('codex_enabled', False)
            self.assertEqual(routes(), {'claude': google, 'codex': None, 'antigravity': claude, 'opencode': claude})


class FreeCodexAccountRouteTests(unittest.TestCase):
    """A ChatGPT Free account runs gpt-6-luna but not gpt-6.2-sol, so general work moves on to its next route."""

    def setUp(self):
        from coordinator.codex_accounts import CodexBroker
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.store = Store(self.root / 'state')
        self.addCleanup(self.store.close)
        with self.store.db:
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                  ('1:2', 1, 2, 'Chat', self.temp.name))
            self.store.put('codex_auto_switch', True)
            self.store.put('antigravity_enabled', True)
            self.store.put('routes', {'general': ['codex/gpt-6.2-sol@high', 'antigravity/gemini-4-neon-high',
                                                  'claude/claude-opus-5-5@high'],
                                      'small': ['codex/gpt-6-luna']})
        self.task = self.store.task_create('1:2', 'Task', worktree=self.temp.name)
        codex = CodexBroker(self.store)
        other = SimpleNamespace(default_model=lambda: None, capacity=lambda model: True)
        self.pool = SimpleNamespace(store=self.store, codex_accounts=codex,
                                    brokers={'codex': codex, 'antigravity': other, 'claude': other})
        refusals = patch.dict('coordinator.workers.ACCOUNT_REFUSALS', {'antigravity': lambda store, model: None})
        refusals.start()
        self.addCleanup(refusals.stop)

    def accounts(self, **plans):
        now = time.time()
        offered = {'pro': ['gpt-6-luna', 'gpt-6.2-sol'], 'free': ['gpt-6-luna']}
        for alias in plans:
            (self.root / alias).mkdir(exist_ok=True)
        with self.store.db:
            self.store.put('codex_accounts', {alias: {'config_dir': str(self.root / alias), 'enabled': True}
                                              for alias in plans})
            self.store.put('codex_account_status', {alias: {
                'identity': {'email': alias + '@example.com', 'type': 'ChatGPT ' + plan.title(), 'logged_in': True},
                'observed_at': now, 'models': offered[plan],
                'usage': {'seven_day': {'utilization': used, 'resets_at': now + 86400}}}
                for alias, (plan, used) in plans.items()})

    def route(self, kind, model):
        now = time.time()
        with self.store.db:
            worker_id = self.store.db.execute(
                'INSERT INTO workers(task,topic,provider,prompt,model,kind,fresh,created,updated) '
                'VALUES (?,?,?,?,?,?,1,?,?)', (self.task['id'], '1:2', 'codex', 'Brief', model, kind, now, now)).lastrowid
        worker = dict(self.store.db.execute('SELECT * FROM workers WHERE id=?', (worker_id,)).fetchone())
        entry = moves.next_route(self.pool, worker, self.store.task_get(self.task['id']))
        return entry and moves.text(entry)

    def test_with_only_a_free_account_small_work_stays_on_codex_and_general_work_moves_on(self):
        self.accounts(free=('free', 10))
        self.assertIsNone(self.route('small', 'gpt-6-luna'))
        self.assertEqual(self.route('general', 'gpt-6.2-sol'), 'antigravity/gemini-4-neon-high')

    def test_with_a_pro_and_a_free_account_general_work_stays_on_codex_on_the_pro_account(self):
        self.accounts(free=('free', 10), pro=('pro', 10))
        self.assertIsNone(self.route('general', 'gpt-6.2-sol'))
        self.assertEqual(self.pool.codex_accounts.select(model='gpt-6.2-sol'), 'pro')

    def test_with_the_pro_account_limited_general_work_moves_on_and_small_work_stays(self):
        self.accounts(free=('free', 10), pro=('pro', 99))
        self.assertEqual(self.route('general', 'gpt-6.2-sol'), 'antigravity/gemini-4-neon-high')
        self.assertIsNone(self.route('small', 'gpt-6-luna'))
        self.assertIsNone(self.pool.codex_accounts.select(model='gpt-6.2-sol'))


class OneMovePerLaunchTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_worker_that_moved_does_not_move_again_when_the_new_launch_fails(self):
        from coordinator.providers import RunResult
        from coordinator.service import Service
        from tests.support import isolate_shared_mcp_home, stop_test_hosts
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        isolate_shared_mcp_home(self, root)
        self.addCleanup(stop_test_hosts, root)
        store = Store(root / 'state')
        self.addCleanup(store.close)
        with store.db:
            store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                             ('1:2', 1, 2, 'Chat', str(root)))
            (root / 'one').mkdir()
            store.put('accounts', {'one': {'config_dir': str(root / 'one'), 'enabled': True}})
        task = store.task_create('1:2', 'Task', worktree=str(root))
        with store.db:
            row = store.db.execute('INSERT INTO workers(task,topic,provider,prompt,cwd,model,created,updated) '
                                   'VALUES (?,?,?,?,?,?,?,?)', (task['id'], '1:2', 'claude', 'Brief', str(root),
                                                                'claude-fable-5-2', 1.0, 1.0)).lastrowid
        launches = []

        class Runner:
            async def run(self, provider, prompt, cwd, session, **options):
                launches.append(provider)
                return RunResult(session, quota_limited=True)

        entries = iter([routing.parse('claude/claude-opus-5-5'), routing.parse('claude/claude-sonnet-5-5')] * 3)

        def next_route(pool, worker, task, failed=False):
            return next(entries, None) if failed else None

        service = Service(store, None, Runner(), root)
        with patch('coordinator.moves.next_route', side_effect=next_route), \
                patch('coordinator.moves.move', wraps=moves.move) as move:
            await service.workers.run(service.workers.get(row), store.topic('1:2'))
        self.assertEqual(move.call_count, 1)
        self.assertEqual(service.workers.get(row)['model'], 'claude-opus-5-5')


if __name__ == '__main__':
    unittest.main()
