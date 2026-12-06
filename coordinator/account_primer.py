"""Start an idle account's weekly reset clock with one ephemeral turn, right after its window resets.

Claude and Codex start a weekly window at the first message after a reset. An account that sits idle
after a reset has no running clock, so its next reset slips. When the owner turns on
`account_reset_prime`, the account monitors call `after_refresh` with each new snapshot, and Torii
sends the cheapest turn the provider allows in an empty folder, without a saved session.

Antigravity is not primed: `agy --print` saves every conversation in the profile and has no
ephemeral flag, so a prime would add to the account's history.
"""

import asyncio
import json
import logging
import os
import signal
import tempfile
import time

from . import extension, problems
from .accounts import AccountBroker, _dict, _number


logger = logging.getLogger(__name__)
STATE = 'account_reset_prime_state'
PRIME_SECONDS = 45
COOLDOWN_SECONDS = 21600
RETRY_SECONDS = 300
SLIDE_SLACK_SECONDS = 180
SLIDE_STEP_SECONDS = 30
WEEK_SECONDS = 7 * 86400
STOP_SECONDS = 2


def enabled(store):
    return store.get('account_reset_prime', False) is True


def window(snapshot):
    """The weekly window of a stored snapshot as (utilization, resets_at, observed_at, window_seconds), else None."""
    weekly = _dict(_dict(_dict(snapshot).get('usage')).get('seven_day'))
    used = weekly.get('utilization')
    if not _number(used) or weekly.get('blocked'):
        return None
    minutes = weekly.get('window_minutes')
    length = minutes * 60 if _number(minutes) else WEEK_SECONDS
    reset = weekly.get('resets_at')
    observed = _dict(snapshot).get('observed_at')
    return used, reset if _number(reset) else None, observed if _number(observed) else None, length


def _sliding(reset, observed, length):
    return reset is not None and observed is not None and reset >= observed + length - SLIDE_SLACK_SECONDS


def due(previous, current, now):
    """Whether the current window has reset with no clock running.

    A missing or past reset time at zero use is unstarted. A future reset time a full window away is
    unstarted only after a reset just happened, or when it moved forward since the last zero-use read:
    Codex reports `now + window` before the first message. Any other future reset time is a running clock.
    """
    if current is None or current[0] != 0:
        return False
    _, reset, observed, length = current
    if reset is None or reset <= now:
        return True
    if not _sliding(reset, observed, length) or previous is None:
        return False
    used, before, seen, before_length = previous
    if used > 0 or before is not None and before <= now:
        return True
    return used == 0 and _sliding(before, seen, before_length) and reset - before >= SLIDE_STEP_SECONDS


def _key(provider, alias):
    return provider + ':' + alias


def _entry(store, provider, alias):
    return dict(_dict(_dict(store.get(STATE, {})).get(_key(provider, alias))))


def _save(store, provider, alias, entry):
    states = dict(_dict(store.get(STATE, {})))
    states[_key(provider, alias)] = entry
    store.put(STATE, states)


def allowed(entry, now):
    """A prime may run: no retry pending, and the last prime is six hours old or its new clock has expired."""
    if _number(entry.get('retry_at')) and entry['retry_at'] > now:
        return False
    primed = entry.get('last_primed_at')
    if not _number(primed) or now - primed >= COOLDOWN_SECONDS:
        return True
    reset = entry.get('primed_for_reset')
    return _number(reset) and reset <= now


def busy(store, alias):
    """A running worker or a parent host uses the account."""
    if store.db.execute("SELECT 1 FROM workers WHERE account_alias=? AND status='running'", (alias,)).fetchone():
        return True
    for row in store.db.execute("SELECT value FROM settings WHERE key LIKE '%\\_host' ESCAPE '\\'"):
        try:
            host = json.loads(row[0])
        except ValueError:
            continue
        if isinstance(host, dict) and host.get('account') == alias:
            return True
    return False


def claude_ready(store, alias, snapshot):
    account = _dict(_dict(store.get('accounts', {})).get(alias))
    from .account_status import detached_profile
    return (account.get('enabled') is True and not account.get('awaiting_login')
            and _dict(snapshot.get('identity')).get('logged_in') is True and not snapshot.get('error')
            and alias not in AccountBroker(store).blocks() and not detached_profile(str(account.get('config_dir'))))


def codex_ready(store, alias, snapshot):
    from .codex_accounts import CodexBroker
    broker = CodexBroker(store)
    account = _dict(broker.accounts().get(alias))
    weekly = _dict(_dict(snapshot.get('usage')).get('seven_day'))
    minutes = weekly.get('window_minutes')
    return (broker.signed_in(alias) and not account.get('awaiting_login') and not snapshot.get('error')
            and not broker.exhausted(alias) and _dict(snapshot.get('identity')).get('type') != 'ChatGPT Free'
            and not (_number(minutes) and minutes > WEEK_SECONDS // 60))


async def claude_command(store, alias, folder, binary):
    account = _dict(_dict(store.get('accounts', {})).get(alias))
    env = await extension.active().oneshot(AccountBroker.profile_environment(account), alias)
    return [binary, '--safe-mode', '--print', '--model', 'haiku', '--effort', 'low', '--no-session-persistence',
            '--tools', '', '--strict-mcp-config', '--mcp-config', '{"mcpServers":{}}', '--setting-sources', '',
            '--disable-slash-commands', '.'], env


async def codex_command(store, alias, folder, binary):
    from .codex_accounts import CodexBroker
    return [binary, 'exec', '--ephemeral', '--ignore-user-config', '--ignore-rules', '--skip-git-repo-check',
            '--disable', 'plugins', '--sandbox', 'read-only', '-m', 'gpt-6-luna', '-c', 'model_reasoning_effort=low',
            '-C', folder, '.'], CodexBroker(store).environment(alias)


PROVIDERS = {'claude': (claude_ready, claude_command), 'codex': (codex_ready, codex_command)}


async def _stop(process):
    for number in (signal.SIGTERM, signal.SIGKILL):
        if process.returncode is not None:
            return
        try:
            os.killpg(process.pid, number)
        except (ProcessLookupError, PermissionError):
            try:
                process.send_signal(number)
            except ProcessLookupError:
                return
        try:
            await asyncio.wait_for(process.wait(), STOP_SECONDS)
        except asyncio.TimeoutError:
            pass


async def send(store, provider, alias, binary):
    """Run one ephemeral turn in a new empty folder. True when the CLI exits cleanly in time."""
    with tempfile.TemporaryDirectory(prefix='torii-prime-') as folder:
        directory = os.path.realpath(folder)
        command, env = await PROVIDERS[provider][1](store, alias, directory, binary)
        process = await extension.active().launch_process(
            command, env, cwd=directory, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL, start_new_session=True)
        try:
            await asyncio.wait_for(process.wait(), PRIME_SECONDS)
        finally:
            await _stop(process)
        return process.returncode == 0


async def after_refresh(store, provider, alias, previous, current, refresh, binary):
    """Prime one account when its new snapshot shows an unstarted window. Return True after a prime.

    `refresh` rereads the account once after a prime, so the new reset time shows at once.
    """
    now = time.time()
    entry = _entry(store, provider, alias)
    reading = window(current)
    if (_number(entry.get('last_primed_at')) and entry.get('primed_for_reset') is None and reading
            and reading[1] is not None and reading[1] > now):
        with store.db:
            _save(store, provider, alias, dict(entry, primed_for_reset=reading[1]))
        return False
    if not enabled(store) or not due(window(previous), reading, now) or not allowed(entry, now):
        return False
    with store.db:
        if not PROVIDERS[provider][0](store, alias, _dict(current)) or busy(store, alias):
            return False
        entry = dict(entry, last_attempt_at=now, retry_at=now + 2 * PRIME_SECONDS)
        _save(store, provider, alias, entry)
    try:
        sent = await send(store, provider, alias, binary)
        reason = 'exit' if not sent else ''
    except asyncio.TimeoutError:
        sent, reason = False, 'timeout'
    except Exception as error:
        sent, reason = False, type(error).__name__
    now = time.time()
    if not sent:
        failures = int(entry.get('failures') or 0) + 1
        with store.db:
            _save(store, provider, alias, dict(entry, failures=failures, retry_at=now + min(
                COOLDOWN_SECONDS, RETRY_SECONDS * 2 ** (failures - 1))))
        if failures == 1:
            problems.record(store, 'accounts', 'reset-prime-failed',
                            'provider=%s alias=%s reason=%s' % (provider, alias, reason))
        logger.info('account reset prime failed provider=%s alias=%s reason=%s failures=%d',
                    provider, alias, reason, failures)
        return False
    with store.db:
        _save(store, provider, alias, dict(entry, last_primed_at=now, primed_for_reset=None, failures=0,
                                           retry_at=None))
    logger.info('account reset primed provider=%s alias=%s', provider, alias)
    await refresh()
    return True
