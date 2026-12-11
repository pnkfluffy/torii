"""Validate native session ids before using them in provider locks."""

import re

_UUID = r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}'
ID_PATTERN = {'claude': _UUID, 'codex': _UUID, 'antigravity': _UUID, 'opencode': r'ses_[0-9A-Za-z]{26}'}


def valid(provider, session_id):
    pattern = ID_PATTERN.get(provider)
    return isinstance(session_id, str) and pattern is not None and re.fullmatch(pattern, session_id) is not None
