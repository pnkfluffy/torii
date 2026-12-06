"""Native plugin settings and Claude instruction paths."""

import json
from pathlib import Path

from .policy import chat_tags


PSTACK = 'pstack@pstack-claude'
PSTACK_VERSION = '0.9.136'
PSTACK_SOURCE = 'https://github.com/michael-denyer/pstack-claude.git'


def claude_md_excludes(home):
    path = Path(home).absolute()
    excludes = [str(parent / name) for parent in path.parents
                for name in ('CLAUDE.md', 'CLAUDE.local.md', '.claude/CLAUDE.md')]
    return excludes


def plugin_switches(store, topic):
    """Only chats with the dev_agent tag enable pstack."""
    return {PSTACK: 'dev_agent' in chat_tags(store, str(topic))} if topic is not None else {}


def _plugin_json(path):
    try:
        value = json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def pstack_versions(provider, home):
    """List usable pstack versions from the native home without reading login files."""
    root = Path(home)
    if provider == 'claude':
        registry = _plugin_json(root / 'plugins/installed_plugins.json').get('plugins')
        entries = registry.get(PSTACK) if isinstance(registry, dict) else []
        if not isinstance(entries, list):
            return []
        return sorted({entry['version'] for entry in entries if isinstance(entry, dict)
                       and entry.get('scope') == 'user' and isinstance(entry.get('version'), str)
                       and isinstance(entry.get('installPath'), str) and Path(entry['installPath']).is_absolute()
                       and (Path(entry['installPath']) / 'skills/poteto-mode/SKILL.md').is_file()})
    if provider == 'codex':
        cache = root / 'plugins/cache/pstack-claude/pstack'
        return sorted({path.name for path in cache.glob('*')
                       if (path / 'skills/poteto-mode/SKILL.md').is_file()
                       and _plugin_json(path / '.codex-plugin/plugin.json').get('version') == path.name})
    return []
