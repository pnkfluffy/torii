"""Actionable reports without provider logs, tokens, or internal exception text."""

from pathlib import Path
import re

PRIVATE_PATH = re.compile(r"(?<![\w.])~?/(?:[^\s'\"/]+/)+([^\s'\"/]*)")
TRANSIENT = frozenset({'overloaded'})
CLAUDE_TEXT = (
    ('auth_failed', re.compile(r'not logged in|authentication failed|failed to authenticate|invalid api key|'
                               r'oauth token has expired|authentication_error', re.IGNORECASE)),
    ('quota_limited', re.compile(r'usage limit|hit your limit', re.IGNORECASE)),
    ('context_overflow', re.compile(r'prompt is too long|context (?:window|length) exceeded|'
                                    r'exceeds? the (?:maximum )?context', re.IGNORECASE)),
    ('model_unavailable', re.compile(r'\A(?=.*model)(?=.*(?:not available|not found|does not exist|do not have access))',
                                     re.IGNORECASE | re.DOTALL)),
    ('overloaded', re.compile(r'api error: (?:5\d\d|529)\b|overloaded', re.IGNORECASE)),
)


class TaskFailure(Exception):
    def __init__(self, cause, action, code=None, detail=None):
        self.cause = cause
        self.action = action
        self.code = code
        self.detail = detail
        super().__init__(cause)


def one_line(text, limit=200):
    return ' '.join(str(text or '').split())[:limit]


def internal_detail(error):
    """Exception type, message, and the innermost frame. One line, never a traceback."""
    frame = ''
    traceback = error.__traceback__
    while traceback:
        frame = '%s:%d' % (Path(traceback.tb_frame.f_code.co_filename).name, traceback.tb_lineno)
        traceback = traceback.tb_next
    detail = type(error).__name__ + ': ' + one_line(PRIVATE_PATH.sub(r'\1', str(error)), 140)
    return detail + ' at ' + frame if frame else detail


def claude_failure(text):
    """The shared failure code for the text of an unsuccessful Claude result, or None.

    Codes: quota_limited, auth_failed, context_overflow, overloaded, model_unavailable.
    Callers use provider_error when this returns None."""
    return next((code for code, pattern in CLAUDE_TEXT if pattern.search(text)), None)


def failure_state(error, failure):
    if failure.code:
        return failure.code, failure.detail or one_line(failure.cause)
    if isinstance(error, TaskFailure):
        return 'task_failed', one_line(error.cause)
    return 'internal_error', internal_detail(error)
