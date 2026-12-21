"""Every reference in repo-owned agent prose resolves, privately and in the public export."""

import importlib.util
import json
from pathlib import Path
import re
import tempfile
import unittest

from coordinator import control_api, policy
from coordinator.store import Store


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location('public_snapshot', ROOT / 'scripts/public_snapshot.py')
snapshot = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(snapshot)
MANIFEST = json.loads((ROOT / snapshot.MANIFEST).read_text())
KEEP = set(MANIFEST['keep'])
OMIT = set(MANIFEST['omit'])
TORII = 'coordinator/defaults/Torii.md'
SKILLS_PREFIX = '.agents/skills/'
SOURCES = sorted([TORII, 'AGENTS.md'] + [path.relative_to(ROOT).as_posix()
                                         for path in (ROOT / '.agents/skills').rglob('*') if path.is_file()])
FILE_SUFFIXES = {'md', 'py', 'json', 'jsonl', 'txt', 'sh', 'sqlite', 'toml'}
PLACEHOLDER = re.compile(r'\{(\w+)\}')


def unclassified_sources(sources=SOURCES, keep=KEEP, omit=OMIT):
    return [name for name in sources
            if name not in keep and not (name.startswith(SKILLS_PREFIX) and name in omit)]


def variants():
    for name in SOURCES:
        data = (ROOT / name).read_bytes()
        yield name, 'private', data.decode(), lambda path: (ROOT / path).is_file()
        if name in KEEP:
            yield name, 'public', snapshot.public_content(name, data).decode(), lambda path: path in KEEP


def code_words(exists):
    words = set()
    for path in ROOT.glob('**/*.py'):
        relative = path.relative_to(ROOT).as_posix()
        if relative.split('/')[0] in ('coordinator', 'scripts', 'tests') and exists(relative):
            words.update(re.findall(r'\w+', path.read_text(errors='replace')))
    return words


class InstructionReferenceTests(unittest.TestCase):
    def test_sources_are_classified_and_core_instructions_are_kept(self):
        self.assertEqual(unclassified_sources(), [])
        self.assertEqual(KEEP & OMIT, set())
        self.assertIn('.agents/skills/verify/SKILL.md', KEEP)
        self.assertEqual(unclassified_sources([TORII, 'AGENTS.md'], set(), {TORII, 'AGENTS.md'}),
                         [TORII, 'AGENTS.md'])
        self.assertEqual(unclassified_sources(['.agents/skills/private/SKILL.md'], set(),
                                              {'.agents/skills/private/SKILL.md'}), [])
        self.assertEqual(unclassified_sources(['.agents/skills/unclassified/SKILL.md'], set(), set()),
                         ['.agents/skills/unclassified/SKILL.md'])
        sides = {}
        for name, side, _, _ in variants():
            sides.setdefault(name, set()).add(side)
        for name in SOURCES:
            expected = {'private', 'public'} if name in KEEP else {'private'}
            with self.subTest(source=name):
                self.assertEqual(sides.get(name), expected)

    def test_test_modules_exist(self):
        for name, side, text, exists in variants():
            for module in set(re.findall(r'\btests\.(test_\w+)', text)) - {'test_x'}:
                with self.subTest(source=name, side=side, module=module):
                    self.assertTrue(exists('tests/%s.py' % module))

    def test_repository_paths_exist(self):
        for name, side, text, exists in variants():
            paths = {match for match in re.findall(r'(?<![\w/~.])(?:\./)?((?:coordinator|scripts|tests|\.agents)/[\w./-]*\w)',
                                                   text) if '.' in match.rsplit('/', 1)[-1]}
            base = Path(name).parent
            for target in re.findall(r'\]\(([^)#\s]+)\)', text):
                if '://' not in target:
                    paths.add((base / target).as_posix())
            for path in paths:
                with self.subTest(source=name, side=side, path=path):
                    self.assertTrue(exists(path))

    def test_operations_exist_with_their_handler_module(self):
        for name, side, text, exists in variants():
            for code in re.findall(r'`([^`\n]+)`', text):
                word = code.split()[0]
                namespace, _, suffix = word.partition('.')
                if not re.fullmatch(r'[a-z_]+\.[a-z_]+', word) or namespace == 'tests' or suffix in FILE_SUFFIXES:
                    continue
                with self.subTest(source=name, side=side, op=word):
                    self.assertTrue(word in control_api.BY_ID, word)
                    module = (control_api.BY_ID[word].handler or 'control_api.').split('.')[0]
                    self.assertTrue(exists('coordinator/%s.py' % module))

    def test_code_symbols_exist(self):
        words = {'private': code_words(lambda path: True), 'public': code_words(lambda path: path in KEEP)}
        for name, side, text, _ in variants():
            for code in re.findall(r'`([^`\n]+)`', text):
                if not re.fullmatch(r'[A-Z][A-Za-z0-9]*[a-z][A-Za-z0-9]*(?:\.\w+)?|[A-Z][A-Z0-9]*_[A-Z0-9_]+', code):
                    continue
                for part in code.split('.'):
                    with self.subTest(source=name, side=side, symbol=code):
                        self.assertIn(part, words[side])

    def test_placeholders_are_substituted(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            self.addCleanup(store.close)
            for audience in ('coordinator', 'worker'):
                with self.subTest(audience=audience):
                    self.assertEqual(PLACEHOLDER.findall(policy.torii_instructions(store, 'coordinator', audience,
                                                                                   create_scratch=False)), [])
        substituted = set(PLACEHOLDER.findall((ROOT / TORII).read_text()))
        for name, side, text, _ in variants():
            with self.subTest(source=name, side=side):
                self.assertLessEqual(set(PLACEHOLDER.findall(text)), substituted if name == TORII else set())


if __name__ == '__main__':
    unittest.main()
