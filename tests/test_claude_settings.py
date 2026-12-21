import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from coordinator.claude_settings import PSTACK, PSTACK_VERSION, claude_md_excludes, pstack_skills, pstack_versions
from coordinator.extension import available


class PstackVersionsTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)

    def claude_install(self, version):
        install = self.home / 'cache' / version
        (install / 'skills/poteto-mode').mkdir(parents=True)
        (install / 'skills/poteto-mode/SKILL.md').write_text('skill')
        registry = self.home / 'plugins/installed_plugins.json'
        registry.parent.mkdir(parents=True, exist_ok=True)
        registry.write_text(json.dumps({'plugins': {PSTACK: [
            {'scope': 'user', 'version': version, 'installPath': str(install)}]}}))

    def codex_install(self, version):
        install = self.home / 'plugins/cache/pstack-claude/pstack' / version
        (install / 'skills/poteto-mode').mkdir(parents=True)
        (install / 'skills/poteto-mode/SKILL.md').write_text('skill')
        (install / '.codex-plugin').mkdir()
        (install / '.codex-plugin/plugin.json').write_text(json.dumps({'version': version}))

    def test_claude_reads_the_installed_plugin_registry(self):
        self.claude_install('0.9.1')
        self.assertEqual(pstack_versions('claude', self.home), ['0.9.1'])
        self.assertEqual(pstack_versions('claude', str(self.home)), ['0.9.1'])

    def test_codex_reads_the_plugin_cache_with_matching_manifest(self):
        self.codex_install('0.9.2')
        stale = self.home / 'plugins/cache/pstack-claude/pstack/0.0.1'
        (stale / 'skills/poteto-mode').mkdir(parents=True)
        (stale / 'skills/poteto-mode/SKILL.md').write_text('skill')
        self.assertEqual(pstack_versions('codex', self.home), ['0.9.2'])

    def test_each_provider_reads_only_its_own_layout(self):
        self.claude_install('0.9.1')
        self.codex_install('0.9.2')
        self.assertEqual(pstack_versions('claude', self.home), ['0.9.1'])
        self.assertEqual(pstack_versions('codex', self.home), ['0.9.2'])
        for provider in ('antigravity', 'opencode', 'other', '', None):
            with self.subTest(provider=provider):
                self.assertEqual(pstack_versions(provider, self.home), [])

    def test_skills_come_from_the_first_registered_home_with_the_pinned_version(self):
        from coordinator.store import Store
        store = Store(self.home / 'state')
        self.addCleanup(store.close)
        self.assertIsNone(pstack_skills(store))
        self.claude_install('0.0.1')
        self.codex_install(PSTACK_VERSION)
        store.put('accounts', {'work': {'config_dir': str(self.home)}, 'broken': 'not a profile'})
        self.assertIsNone(pstack_skills(store))
        store.put('codex_accounts', {'codex': {'config_dir': str(self.home)}})
        self.assertEqual(pstack_skills(store), self.home / 'plugins/cache/pstack-claude/pstack' / PSTACK_VERSION / 'skills')
        self.claude_install(PSTACK_VERSION)
        self.assertEqual(pstack_skills(store), self.home / 'cache' / PSTACK_VERSION / 'skills')

    def test_empty_home_has_no_versions_for_any_provider(self):
        for provider in ('claude', 'codex', 'antigravity', 'opencode', 'other'):
            with self.subTest(provider=provider):
                self.assertEqual(pstack_versions(provider, self.home), [])


class ClaudeSettingsTests(unittest.TestCase):
    def test_excludes_only_ancestors_of_the_agent_home(self):
        self.assertEqual(claude_md_excludes('/outer/home'), [
            '/outer/CLAUDE.md', '/outer/CLAUDE.local.md', '/outer/.claude/CLAUDE.md',
            '/CLAUDE.md', '/CLAUDE.local.md', '/.claude/CLAUDE.md'])

    def test_both_rule_sets_move_deletions_with_trash_move(self):
        from coordinator import policy
        from coordinator.store import Store
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {'HOME': '/agent/home'}):
            store = Store(Path(directory))
            self.addCleanup(store.close)
            for audience in ('coordinator', 'worker'):
                fixed, _ = policy.instructions(store, 'coordinator', audience, create_scratch=False)
                self.assertIn('Inspect any other target. Then move it to the Trash with `trash.move`.' if available('trash_move')
                              else 'Never hard-delete. Move the target to the Trash', fixed)
                self.assertNotIn('{trash}', fixed)
