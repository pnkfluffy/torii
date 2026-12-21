"""Read native Claude account usage without a model turn or token access."""

import asyncio
from datetime import datetime
import json
import logging
import math
from pathlib import Path
import time

from . import account_primer, problems
from .accounts import PICK_GROUPS, AccountBroker, account_picks, identity_email, switch_threshold
from . import extension


logger = logging.getLogger(__name__)
ACTIVE_REFRESH_SECONDS = 300
REFRESH_RETRY_SECONDS = 30
REFRESH_RETRY_MAX_SECONDS = 1800
REQUESTED = 'account_status_refresh_requested'
COMPLETED = 'account_status_refresh_completed'
SAME_WINDOW_SECONDS = 300
USAGE_CACHE_SECONDS = 3600
SETTLE_SECONDS = 2
DETACHED_SECONDS = 300
_detached = {}


def identity_label(value):
    return ' '.join(value.split())[:120] if isinstance(value, str) else ''


def normalize_usage(limits):
    """Native usage percentages are 0–100, not the stream event's 0–1."""
    if not isinstance(limits, dict):
        return {}
    candidates = {key: limits.get(key) for key in ('seven_day',)}
    scoped = limits.get('model_scoped')
    if isinstance(scoped, list):
        for window in scoped:
            if isinstance(window, dict) and str(window.get('display_name', '')).lower() == 'fable':
                candidates['seven_day_fable'] = window
    result = {}
    for key, window in candidates.items():
        if not isinstance(window, dict):
            continue
        used = window.get('utilization')
        if type(used) not in (int, float) or not math.isfinite(used) or not 0 <= used <= 100:
            continue
        result[key] = {'utilization': used}
        reset = window.get('resets_at')
        if isinstance(reset, str):
            try:
                parsed = datetime.fromisoformat(reset.replace('Z', '+00:00'))
                if parsed.tzinfo:
                    result[key]['resets_at'] = parsed.timestamp()
            except (ValueError, OverflowError, OSError):
                pass
    return result


def _role(command):
    return 'auth-status' if list(command[1:3]) == ['auth', 'status'] else 'print'


def detach(process, role, profile=None):
    """Stop waiting for a native Claude process without a signal: it may be saving a renewed login.
    It runs on, with its output drained, for at most DETACHED_SECONDS, and only then is it stopped."""
    logger.info('native process detached pid=%s role=%s cap=%s', process.pid, role, DETACHED_SECONDS)
    task = asyncio.get_running_loop().create_task(_finish(process, role, time.monotonic()))
    _detached[task] = profile
    task.add_done_callback(lambda done: _detached.pop(done, None))
    return task


def detached_profile(profile):
    return profile is not None and profile in _detached.values()


async def _finish(process, role, started):
    try:
        await asyncio.wait_for(process.communicate(), DETACHED_SECONDS)
        logger.info('native process finished after detach pid=%s role=%s exit=%s seconds=%.3f',
                    process.pid, role, process.returncode, time.monotonic() - started)
        return
    except asyncio.TimeoutError:
        pass
    await _terminate(process)
    logger.warning('native process stopped at cap pid=%s role=%s exit=%s seconds=%.3f',
                   process.pid, role, process.returncode, time.monotonic() - started)


async def _terminate(process):
    if process.returncode is None:
        try:
            process.terminate()
        except ProcessLookupError:
            pass
        try:
            await asyncio.wait_for(process.wait(), SETTLE_SECONDS)
        except asyncio.TimeoutError:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.wait()


async def _stop(process, role, profile=None, settle=True):
    """Close the input so the process ends by itself. A process that is still running is detached."""
    if process.returncode is not None:
        return
    if process.stdin is not None:
        process.stdin.close()
    try:
        if settle:
            await asyncio.wait_for(process.wait(), SETTLE_SECONDS)
    except asyncio.TimeoutError:
        pass
    finally:
        if process.returncode is None:
            detach(process, role, profile)


async def _native(command, env, timeout, request=None, input_data=None):
    process = await extension.active().launch_process(
        command, env, cwd=AccountBroker.working_directory(env), stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL, limit=1024 * 1024)
    settle = True
    try:
        if input_data is not None:
            output, _ = await asyncio.wait_for(
                process.communicate(input_data.encode()), timeout)
            if process.returncode:
                raise ValueError('Native command failed')
            return json.loads(output)
        if request is None:
            output, _ = await asyncio.wait_for(process.communicate(), timeout)
            return json.loads(output)

        async def read_response():
            process.stdin.write((json.dumps(request) + '\n').encode())
            await process.stdin.drain()
            while True:
                line = await process.stdout.readline()
                if not line:
                    raise ValueError('No native usage response')
                event = json.loads(line)
                response = event.get('response', {})
                if event.get('type') == 'control_response' and response.get('request_id') == request['request_id']:
                    if response.get('subtype') != 'success':
                        raise ValueError('Native usage is unsupported')
                    return response['response']
        return await asyncio.wait_for(read_response(), timeout)
    except (asyncio.TimeoutError, asyncio.CancelledError):
        settle = False
        raise
    finally:
        await _stop(process, _role(command), AccountBroker.working_directory(env), settle=settle)


async def usage_probe(binary, env, timeout):
    return await _native([binary, '--safe-mode', '--print', '--input-format', 'stream-json',
                          '--output-format', 'stream-json', '--verbose', '--no-session-persistence', '--tools', ''],
                         env, timeout, {'type': 'control_request', 'request_id': 'account-usage',
                                        'request': {'subtype': 'get_usage', 'skip_behaviors': True}})


async def collect_status(account, binary='claude', timeout=20):
    result = {'checked_at': time.time()}
    directory = account.get('config_dir')
    if not directory or not Path(directory).is_dir():
        return dict(result, error='login_required')
    env = AccountBroker.profile_environment(account)
    try:
        identity = await _native([binary, 'auth', 'status'], env, timeout)
        plan = identity.get('subscriptionType')
        result['identity'] = {'name': identity_label(identity.get('orgName')),
                              'email': identity_label(identity.get('email')),
                              'type': 'Claude ' + plan.title() if plan in ('max', 'pro', 'team', 'enterprise') else 'Claude (plan unknown)',
                              'logged_in': identity.get('loggedIn') is True}
        if not result['identity']['logged_in']:
            return dict(result, error='login_required')
        response = await usage_probe(binary, env, timeout)
        usage = normalize_usage(response.get('rate_limits'))
        if response.get('rate_limits_available') is not True or not usage:
            return dict(result, error='usage_unavailable')
        result['usage'] = usage
        result['observed_at'] = time.time()
        return result
    except FileNotFoundError:
        return dict(result, error='cli_unavailable')
    except asyncio.TimeoutError:
        return dict(result, error='timeout')
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return dict(result, error='usage_unavailable')


def keep_highest(usage, previous, observed_at=None):
    """Usage only grows inside one window, so a lower read of the same window within an hour is
    Claude's cached snapshot, which it serves for up to an hour after a failed fetch. The higher
    value stays for that hour. A lower read after it is a real drop, such as a larger plan. Windows only
    move forward, so a read of an earlier window is also a cached snapshot, and the stored window stays."""
    usage = dict(usage)
    for key, old in previous.items():
        window = usage.get(key)
        if not isinstance(old, dict) or not isinstance(window, dict):
            continue
        before, after = old.get('resets_at'), window.get('resets_at')
        timed = isinstance(before, (int, float)) and isinstance(after, (int, float))
        if timed and after <= before - SAME_WINDOW_SECONDS:
            usage[key] = old
            continue
        same = timed and abs(before - after) < SAME_WINDOW_SECONDS
        seen = old.get('recorded_at', observed_at)
        recent = isinstance(seen, (int, float)) and time.time() - seen < USAGE_CACHE_SECONDS
        if same and recent and isinstance(old.get('utilization'), (int, float)) and \
                old['utilization'] > window.get('utilization', 0):
            usage[key] = dict(window, utilization=old['utilization'], recorded_at=seen)
    return usage


def hold_blocked(store, alias, snapshot, previous):
    """Allow real work to test a low native reading once, remembering a refused reading on the block.
    An all-model quota block narrows to Fable when a fresh reading shows only the Fable meter full."""
    broker = AccountBroker(store)
    broker.blocks()
    blocks = dict(store.get('account_blocks', {}))
    block = blocks.get(alias)
    usage = snapshot['usage']
    usage = {key: value for key, value in usage.items() if key in ('seven_day', 'seven_day_fable')}
    before = {key: value for key, value in (previous.get('usage') or {}).items()
              if key in ('seven_day', 'seven_day_fable')}
    if block and block.get('reason') == 'quota' and not block.get('released') and not block.get('window'):
        read = keep_highest(usage, before, previous.get('observed_at'))
        full = broker.full_windows(alias, {'usage': read})
        weekly = read.get('seven_day')
        if ('error' not in snapshot and set(full) == {'seven_day_fable'} and isinstance(weekly, dict)
                and type(weekly.get('utilization')) in (int, float)):
            block = blocks[alias] = dict(block, window='seven_day_fable')
            store.put('account_blocks', blocks)
    if block and block.get('reason') == 'quota' and not block.get('released'):
        if block.get('window'):
            usage = keep_highest(usage, {key: value for key, value in before.items() if key != block['window']},
                                 previous.get('observed_at'))
        keys = {key for key, window in before.items()
                if isinstance(window, dict) and type(window.get('utilization')) in (int, float)} | set(usage)
        under_limit = bool(usage) and all(
            isinstance(usage.get(key), dict) and type(usage[key].get('utilization')) in (int, float)
            and 0 <= usage[key]['utilization'] < switch_threshold(store, alias, key) * 100 for key in keys)
        guard = {key: value for key, value in (block.get('retry_usage') or {}).items()
                 if key in ('seven_day', 'seven_day_fable')}
        changed = not guard or any(
            key in usage and (usage[key].get('utilization') != window.get('utilization')
                              or (isinstance(usage[key].get('resets_at'), (int, float))
                                  and (not isinstance(window.get('resets_at'), (int, float))
                                       or abs(usage[key]['resets_at'] - window['resets_at']) >= SAME_WINDOW_SECONDS)))
            for key, window in (guard or {}).items())
        if 'error' not in snapshot and under_limit and changed:
            held = guard or broker.full_windows(alias, previous) or usage
            until = block.get('until')
            if until is None:
                until = max((before[key]['resets_at'] for key in held if isinstance(before.get(key), dict)
                             and isinstance(before[key].get('resets_at'), (int, float))
                             and before[key]['resets_at'] > time.time()), default=None)
            blocks[alias] = dict(block, until=until, released=True, retry_usage={
                key: {field: usage[key][field] for field in ('utilization', 'resets_at') if field in usage[key]}
                for key in held})
            store.put('account_blocks', blocks)
            return usage
    usage = keep_highest(usage, before, previous.get('observed_at'))
    if not block or block.get('released'):
        return usage
    for key in ('seven_day', 'seven_day_fable'):
        if block.get('window') and key != block['window']:
            continue
        until = block.get('until')
        old = before.get(key) if isinstance(before.get(key), dict) else {}
        window = dict(usage.get(key) or {})
        current = not (isinstance(old.get('resets_at'), (int, float)) and old['resets_at'] <= time.time())
        if current and old.get('utilization', 0) > window.get('utilization', 0):
            window.update({name: old[name] for name in ('utilization', 'resets_at') if name in old})
        if until and not window.get('resets_at'):
            window['resets_at'] = until
        window['blocked'] = True
        usage[key] = window
    return usage


async def refresh_accounts(store, collect=collect_status, aliases=None, binary='claude'):
    """Update allowlisted snapshots, probing the chosen accounts at once. A failed refresh keeps clearly
    dated prior usage. Returns the set of enabled aliases whose probe failed."""
    chosen = []
    for alias, account in list(store.get('accounts', {}).items()):
        if not account.get('enabled', True) and not account.get('awaiting_login') or aliases is not None and alias not in aliases:
            continue
        if detached_profile(str(account.get('config_dir'))):
            logger.info('native probe skipped alias=%s: an earlier process still runs', alias)
            continue
        chosen.append((alias, account))
    pick_request = store.get('claude_pick_refresh')

    async def probe(account):
        snapshot = await collect(account)
        if (account.get('awaiting_login') and (snapshot.get('identity') or {}).get('logged_in') is True
                and not await extension.active().login_ready(account['config_dir'])):
            snapshot = dict(snapshot, identity=dict(snapshot['identity'], logged_in=False), error='login_required')
        return snapshot
    read = await asyncio.gather(*(probe(account) for _, account in chosen), return_exceptions=True)
    failed = set()
    for (alias, account), snapshot in zip(chosen, read):
        if isinstance(snapshot, BaseException):
            if not isinstance(snapshot, Exception):
                raise snapshot
            logger.warning('native probe failed alias=%s', alias, exc_info=snapshot)
            snapshot = {'checked_at': time.time(), 'error': 'usage_unavailable'}
        if 'error' in snapshot and account.get('enabled') is True:
            failed.add(alias)
        with store.db:
            if store.get('accounts', {}).get(alias) != account:
                continue
            if snapshot.get('error') == 'login_required' and 'identity' not in snapshot:
                snapshot['identity'] = {'logged_in': False}
            snapshots = store.get('account_status', {})
            previous = snapshots.get(alias, {})
            saved = previous
            trusted_pick = (isinstance(pick_request, dict) and pick_request.get('alias') == alias
                            and store.get('claude_pick_refresh') == pick_request
                            and all(account_picks(store)[group] == alias
                                    for group in pick_request.get('models') or PICK_GROUPS)
                            and bool(snapshot.get('usage')) and 'error' not in snapshot)
            identity = snapshot.get('identity') or {}
            previous_identity = previous.get('identity') or {}
            if ('identity' in snapshot and identity.get('logged_in') is not True
                    and not identity_email(identity) and identity_email(previous_identity)):
                snapshot['identity'] = {key: previous_identity[key] for key in ('email', 'type', 'name')
                                        if key in previous_identity}
                snapshot['identity']['logged_in'] = False
            if 'identity' in snapshot and snapshot['identity'] != previous.get('identity'):
                previous = {}
            if 'usage' in snapshot and not trusted_pick:
                snapshot['usage'] = hold_blocked(store, alias, snapshot, previous)
            pending = problems.account_status(store, 'status-', alias, snapshot, previous, saved)
            snapshots[alias] = {**previous, **snapshot}
            if pending:
                snapshots[alias]['login_recovery_pending'] = True
            else:
                snapshots[alias].pop('login_recovery_pending', None)
            if 'error' not in snapshot:
                snapshots[alias].pop('error', None)
            store.put('account_status', snapshots)
            router = AccountBroker(store)
            if trusted_pick:
                if not router.full_windows(alias):
                    blocks = dict(store.get('account_blocks', {}))
                    blocks.pop(alias, None)
                    store.put('account_blocks', blocks)
                store.put('claude_pick_refresh', None)
                router.pick_feedback(pick_request)
            router.log_crossings(alias, previous, snapshots[alias])
            if account.get('awaiting_login'):
                identity = snapshots[alias].get('identity') or {}
                if (identity.get('logged_in') is True and identity_email(identity)
                        and snapshots[alias].get('error') != 'login_required'):
                    accounts = dict(store.get('accounts', {}))
                    accounts[alias] = dict(account, enabled=True)
                    accounts[alias].pop('awaiting_login', None)
                    store.put('accounts', accounts)
        await account_primer.after_refresh(store, 'claude', alias, saved, snapshots[alias],
                                           lambda: refresh_accounts(store, collect, [alias], binary), binary)
    return failed


async def check_accounts(store):
    """Run one deliberate setup pass, allowing time for native permission dialogs."""
    async def collect(account):
        return await collect_status(account, timeout=180)
    await refresh_accounts(store, collect)
    accounts = store.get('accounts', {})
    snapshots = store.get('account_status', {})
    return {alias: (snapshots[alias].get('error') or 'ready') if alias in snapshots else 'not_checked'
            for alias, account in accounts.items() if account.get('enabled', True)}


def unsettled(snapshot, now):
    """The last probe of a signed-in account failed, or a usage window shows a reset time that has passed.
    Claude can serve the pre-reset window for up to an hour after a reset, so a passed reset stays
    unsettled until a read shows the next window."""
    if snapshot.get('error') == 'login_required':
        return False
    return 'error' in snapshot or any(
        isinstance(window, dict) and type(window.get('resets_at')) in (int, float) and window['resets_at'] <= now
        for window in (snapshot.get('usage') or {}).values())


def due(store, probed, retry_at):
    """Aliases to probe without an owner request: a new account with no snapshot, an account awaiting
    sign-in that this run has not probed, an `unsettled` account, and an account that running work uses
    once ACTIVE_REFRESH_SECONDS have passed since its last probe. An idle settled account is never due by
    time."""
    now, clock = time.time(), time.monotonic()
    snapshots = store.get('account_status', {}) or {}
    aliases = []
    for alias, account in (store.get('accounts', {}) or {}).items():
        enabled = account.get('enabled', True)
        if not enabled and not account.get('awaiting_login') or retry_at.get(alias, 0) > clock:
            continue
        snapshot = snapshots.get(alias)
        if (snapshot is None or account.get('awaiting_login') and alias not in probed
                or unsettled(snapshot, now)
                or enabled and clock - probed.get(alias, -math.inf) >= ACTIVE_REFRESH_SECONDS
                and account_primer.busy(store, alias)):
            aliases.append(alias)
    return aliases


async def monitor_accounts(store, on_refresh=None):
    """Probe Claude accounts on events, not on a clock: a pick, an owner request, and the `due` accounts.
    Each probe starts Claude twice. An account still due after its probe retries with backoff.
    `on_refresh` is awaited after each pass."""
    completed_pick = 0
    probed, failures, retry_at = {}, {}, {}
    while True:
        request = store.get(REQUESTED, 0) or 0
        completed = store.get(COMPLETED, 0) or 0
        pick = store.get('claude_pick_refresh')
        if isinstance(pick, dict) and pick['id'] != completed_pick:
            aliases = [pick['alias']]
            completed_pick = pick['id']
        elif request > completed:
            aliases = None
        else:
            aliases = due(store, probed, retry_at)
            if not aliases:
                await asyncio.sleep(2)
                continue
        failed = await refresh_accounts(store, aliases=aliases) or set()
        if aliases is None:
            with store.db:
                store.put(COMPLETED, request)
        clock = time.monotonic()
        checked = list(store.get('accounts', {}) or {}) if aliases is None else aliases
        probed.update(dict.fromkeys(checked, clock))
        again = set(due(store, probed, {}))
        for alias in checked:
            if alias in failed or alias in again:
                failures[alias] = failures.get(alias, 0) + 1
                retry_at[alias] = clock + min(REFRESH_RETRY_MAX_SECONDS,
                                              REFRESH_RETRY_SECONDS * 2 ** (failures[alias] - 1))
            else:
                failures.pop(alias, None)
                retry_at.pop(alias, None)
        if on_refresh:
            await on_refresh()
        await asyncio.sleep(2)
