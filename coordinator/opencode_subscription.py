"""One OpenCode subscription, its usage windows and bounded quota holds."""

import asyncio
from datetime import datetime
from email.utils import parsedate_to_datetime
from http.client import HTTPException
import json
import math
import time
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener

from .control_api import Refused
from . import tls


USAGE_URL = 'https://opencode.ai/zen/go/v1/usage'
WINDOWS = {'rolling': '5-hour', 'weekly': 'week', 'monthly': 'month'}
RECHECK_SECONDS = 300
CREDIT_DELAYS = (RECHECK_SECONDS, 900, 3600, 21600)
CREDIT_PROBE_INTERVAL = 60
CREDIT_PROBED_AT = 'opencode_credit_probed_at:'
HTTP_TIMEOUT = 15
MAX_RESET_SECONDS = 32 * 86400
AUTH_ERRORS = ('key_invalid', 'subscription_required')
ERRORS = {'key_invalid': 'OpenCode subscription key is invalid.',
          'subscription_required': 'OpenCode subscription required.',
          'key_file': 'OpenCode subscription key file is missing, unreadable or unsafe.',
          'usage_unavailable': 'OpenCode subscription usage is unavailable; Torii will check again.'}


def is_subscription(account):
    return account.get('provider') == 'opencode-go'


def accounts(store):
    from . import opencode_accounts
    return ({alias: account for alias, account in opencode_accounts.accounts(store).items() if is_subscription(account)}
            if store.get('opencode_enabled', False) is True else {})


def number(value):
    return type(value) in (int, float) and math.isfinite(value)


def bounded_reset(value):
    return min(value, time.time() + MAX_RESET_SECONDS) if number(value) else None


def reset_time(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
        return bounded_reset(parsed.timestamp()) if parsed.tzinfo is not None else None
    except (ValueError, OverflowError, OSError):
        return None


def parse_usage(payload):
    result = {}
    for name in WINDOWS:
        window = payload['usage'][name]
        used = window['percent']
        if window['status'] not in ('ok', 'rate-limited') or not number(used) or used < 0:
            raise ValueError('Invalid subscription usage window')
        result[name] = {'status': window['status'], 'utilization': used,
                        'resets_at': reset_time(window.get('resetsAt'))}
    return result


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def open_url(request):
    return build_opener(NoRedirect(), HTTPSHandler(context=tls.client_context())).open(request, timeout=HTTP_TIMEOUT)


def collect_status(alias):
    from .opencode_accounts import PINNED_VERSION, read_key
    snapshot = {'observed_at': time.time()}
    try:
        key = read_key(alias)
    except (Refused, OSError, ValueError):
        return dict(snapshot, error='key_file')
    try:
        request = Request(USAGE_URL, headers={'Authorization': 'Bearer ' + key, 'Accept': 'application/json',
                                            'User-Agent': 'opencode/' + PINNED_VERSION})
        with open_url(request) as response:
            payload = json.loads(response.read(65537))
        return dict(snapshot, usage=parse_usage(payload))
    except HTTPError as error:
        code = 'key_invalid' if error.code == 401 else 'usage_unavailable'
        with error:
            if error.code == 403:
                try:
                    payload = json.loads(error.read(65537))
                    if (isinstance(payload, dict) and payload.get('type') == 'error'
                            and isinstance(payload.get('error'), dict)
                            and payload['error'].get('type') == 'EntitlementError'):
                        code = 'subscription_required'
                except (OSError, HTTPException, ValueError, TypeError, RecursionError):
                    pass
        return dict(snapshot, error=code)
    except (URLError, OSError, HTTPException, ValueError, TypeError, KeyError, OverflowError, RecursionError):
        return dict(snapshot, error='usage_unavailable')


def limited_windows(snapshot):
    return [window for window in snapshot.get('usage', {}).values()
            if window['status'] == 'rate-limited' or window['utilization'] >= 100]


def request_refresh(store, alias):
    snapshot = (store.get('opencode_account_status', {}) or {}).get(alias, {})
    requested = store.get('opencode_account_status_refresh_requested', 0) or 0
    if requested <= snapshot.get('observed_at', 0):
        store.put('opencode_account_status_refresh_requested', time.time())


def account_block(store, alias, worker_id=None):
    block = (store.get('opencode_account_blocks', {}) or {}).get(alias) or {}
    if credit_held(block) and 'account_until' in block:
        return dict(block, until=block['account_until'])
    if block.get('retry_seconds') and (worker_id is None or block.get('worker_id') != worker_id):
        shared = block.get('account_until', block['until'] if block.get('reset_known') else
                           block['observed_at'] + RECHECK_SECONDS)
        return dict(block, until=shared)
    return block


def credit_held(block):
    return block.get('reason') == 'out_of_credit' and block.get('reset_known') is False


def save_credit_hold(store, alias, observed_at, until, attempt, *, automatic_probe_at=None):
    blocks = store.get('opencode_account_blocks') or {}
    block = {'reason': 'out_of_credit', 'reset_known': False, 'observed_at': observed_at,
             'until': until, 'probe_attempt': attempt}
    if automatic_probe_at is not None and automatic_probe_at != until:
        block['automatic_probe_at'] = automatic_probe_at
    blocks[alias] = block
    store.put('opencode_account_blocks', blocks)


def record_credit_hold(store, alias, reset):
    if credit_held(account_block(store, alias)):
        return True
    now = time.time()
    if number(reset) and reset > now:
        return False
    save_credit_hold(store, alias, now, now + CREDIT_DELAYS[0], 0)
    return True


def clear_credit_hold(store, alias):
    blocks = store.get('opencode_account_blocks') or {}
    if not credit_held(blocks.get(alias, {})):
        return False
    blocks.pop(alias)
    store.put('opencode_account_blocks', blocks)
    return True


def request_credit_probe(store, alias):
    block = account_block(store, alias)
    if not credit_held(block):
        return
    now = time.time()
    last = store.get(CREDIT_PROBED_AT + alias)
    eligible_at = now if last is None else max(now, last + CREDIT_PROBE_INTERVAL)
    if block['until'] > eligible_at or block['until'] <= now < eligible_at:
        save_credit_hold(store, alias, block['observed_at'], eligible_at, block.get('probe_attempt', 0),
                         automatic_probe_at=block.get('automatic_probe_at', block['until']))


def probe_credit(key, account):
    try:
        request = Request(account['base_url'].rstrip('/') + '/chat/completions',
                          data=json.dumps({'model': account['model'], 'max_tokens': 1,
                                           'messages': [{'role': 'user', 'content': 'Reply OK.'}]}).encode(),
                          headers={'Authorization': 'Bearer ' + key, 'Content-Type': 'application/json'})
        with open_url(request) as response:
            payload = json.loads(response.read(65537))
            choices = payload.get('choices') if isinstance(payload, dict) and not payload.get('error') else None
            return bool(isinstance(choices, list) and choices and isinstance(choices[0], dict)
                        and isinstance(choices[0].get('message'), dict))
    except HTTPError as error:
        error.close()
        return False
    except (OSError, HTTPException, ValueError, KeyError, RecursionError):
        return False


async def probe_credit_due(store, aliases=None):
    from . import opencode_accounts
    if store.get('opencode_enabled', False) is not True:
        return
    for alias in opencode_accounts.accounts(store):
        if aliases is not None and alias not in aliases:
            continue
        account = opencode_accounts.accounts(store).get(alias)
        if not account or account.get('enabled', True) is not True or is_subscription(account):
            continue
        check_key = CREDIT_PROBED_AT + alias
        block = account_block(store, alias)
        now = time.time()
        if not credit_held(block) or block['until'] > now:
            continue
        attempt = block.get('probe_attempt', 0)
        automatic_probe_at = block.get('automatic_probe_at', block['until'])
        last = store.get(check_key)
        if last is not None and now < last + CREDIT_PROBE_INTERVAL:
            continue
        with store.db:
            store.put(check_key, now)
        try:
            key = opencode_accounts.read_key(alias)
        except (Refused, OSError, ValueError):
            success = False
        else:
            success = await asyncio.to_thread(probe_credit, key, account)
        with store.db:
            current = account_block(store, alias)
            if (opencode_accounts.accounts(store).get(alias) != account or not credit_held(current)
                    or current['observed_at'] != block['observed_at']
                    or store.get(check_key) != now):
                continue
            if success:
                clear_credit_hold(store, alias)
            else:
                if automatic_probe_at <= now:
                    attempt = min(attempt + 1, len(CREDIT_DELAYS) - 1)
                    automatic_probe_at = time.time() + CREDIT_DELAYS[attempt]
                until = automatic_probe_at
                if current['until'] != block['until']:
                    until = min(until, current['until'])
                save_credit_hold(store, alias, block['observed_at'], until, attempt,
                                 automatic_probe_at=automatic_probe_at)


def refusal_block(previous, reason, reset=None):
    now = time.time()
    known = number(reset) and reset > now
    delay = min(max(RECHECK_SECONDS, previous.get('retry_seconds', 0) * 2), 3600)
    return {'until': max(reset, now + RECHECK_SECONDS) if known else now + delay,
            'observed_at': now, 'reason': reason, 'reset_known': known,
            'retry_seconds': RECHECK_SECONDS if known else delay}


def record_limit(store, alias, limits=None, request_refresh=True, reason='quota', *, backoff=False,
                 previous=None, worker_id=None):
    if alias not in accounts(store):
        return
    now = time.time()
    snapshot = (store.get('opencode_account_status', {}) or {}).get(alias, {})
    resets = [window.get('resets_at') for window in limited_windows(snapshot)]
    resets.append((limits or {}).get('retry_at'))
    resets = [bounded_reset(value) for value in resets if number(value) and value > now]
    blocks = store.get('opencode_account_blocks', {}) or {}
    current = account_block(store, alias)
    if current.get('reset_known') and current.get('until', 0) > now:
        resets.append(bounded_reset(current['until']))
    blocks[alias] = (refusal_block(previous if previous is not None else blocks.get(alias, {}), reason,
                                  max(resets) if resets else None) if backoff else
                    {'until': max(resets) if resets else now + RECHECK_SECONDS,
                     'observed_at': now, 'reason': reason, 'reset_known': bool(resets)})
    if backoff:
        blocks[alias].update(worker_id=worker_id, account_until=max(resets + [now + RECHECK_SECONDS]))
    store.put('opencode_account_blocks', blocks)
    if request_refresh:
        store.put('opencode_account_status_refresh_requested', now)


def record_unavailable(store, alias):
    if alias not in (store.get('opencode_account_blocks', {}) or {}):
        record_limit(store, alias, request_refresh=False, reason='usage_unavailable')
    request_refresh(store, alias)


async def refresh_accounts(store, aliases=None):
    failed = False
    for alias, account in list(accounts(store).items()):
        if aliases is not None and alias not in aliases:
            continue
        snapshot = await asyncio.to_thread(collect_status, alias)
        with store.db:
            if accounts(store).get(alias) != account:
                continue
            statuses = store.get('opencode_account_status', {}) or {}
            statuses[alias] = snapshot
            store.put('opencode_account_status', statuses)
            failed = failed or 'error' in snapshot
            blocks = store.get('opencode_account_blocks', {}) or {}
            block = blocks.get(alias)
            worker_hold = bool(block and block.get('retry_seconds'))
            worker_wait = worker_hold
            if worker_wait and block.get('worker_id') is not None:
                worker = store.db.execute('SELECT status FROM workers WHERE id=?', (block['worker_id'],)).fetchone()
                worker_wait = worker is not None and worker['status'] == 'waiting_for_quota'
            deadline = block['until'] if worker_wait else account_block(store, alias).get('until', 0)
            if worker_hold and deadline > time.time():
                resets = [bounded_reset(window['resets_at']) for window in limited_windows(snapshot)
                          if number(window.get('resets_at')) and window['resets_at'] > block.get('account_until', block['until'])]
                if resets:
                    blocks[alias] = dict(block, until=max([block['until'], *resets]),
                                         account_until=max(resets), reset_known=True)
                    store.put('opencode_account_blocks', blocks)
                elif account_block(store, alias).get('until', 0) <= time.time() and (
                        'error' in snapshot or limited_windows(snapshot)):
                    blocks[alias] = dict(block, account_until=time.time() + RECHECK_SECONDS)
                    store.put('opencode_account_blocks', blocks)
                continue
            if limited_windows(snapshot):
                record_limit(store, alias, request_refresh=False, backoff=worker_wait,
                             worker_id=block.get('worker_id') if worker_wait else None)
            elif (block and 'error' not in snapshot and snapshot['observed_at'] > block['observed_at']
                  and not worker_wait and (not block['reset_known'] or snapshot['observed_at'] >= deadline)):
                blocks.pop(alias)
                store.put('opencode_account_blocks', blocks)
            elif block and 'error' in snapshot and deadline <= time.time():
                record_limit(store, alias, request_refresh=False, reason=block['reason'], backoff=worker_wait,
                             worker_id=block.get('worker_id') if worker_wait else None)
    return failed


async def monitor_accounts(store):
    next_refresh = 0
    completed_request = 0
    while True:
        await probe_credit_due(store)
        profiles = accounts(store)
        request = store.get('opencode_account_status_refresh_requested', 0) or 0
        blocks = store.get('opencode_account_blocks', {}) or {}
        due = any(blocks.get(alias, {}).get('until', float('inf')) <= time.time()
                  and launch_state(store, alias) != 'ready' for alias in profiles)
        if not profiles:
            next_refresh = 0
        elif time.monotonic() >= next_refresh or request > completed_request or due:
            await refresh_accounts(store)
            completed_request = request
            next_refresh = time.monotonic() + RECHECK_SECONDS
        await asyncio.sleep(2)


def launch_state(store, alias, worker_id=None):
    if alias not in accounts(store):
        return 'usage_unavailable'
    snapshot = (store.get('opencode_account_status', {}) or {}).get(alias, {})
    fresh = time.time() - snapshot.get('observed_at', 0) < RECHECK_SECONDS
    if fresh and snapshot.get('error') in AUTH_ERRORS:
        return snapshot['error']
    block = account_block(store, alias, worker_id)
    if block and not (block.get('retry_seconds') and block['until'] <= time.time() and fresh
                      and snapshot.get('observed_at', 0) > block['observed_at'] and snapshot.get('usage')
                      and not snapshot.get('error') and not limited_windows(snapshot)):
        return block['reason']
    if not fresh or snapshot.get('error') or not snapshot.get('usage'):
        return 'usage_unavailable'
    return 'quota' if limited_windows(snapshot) else 'ready'


def available(store, alias, worker_id=None):
    return launch_state(store, alias, worker_id) == 'ready'


async def ready(store, alias, worker_id=None):
    if alias not in accounts(store):
        return False
    snapshot = (store.get('opencode_account_status', {}) or {}).get(alias, {})
    block = account_block(store, alias, worker_id)
    now = time.time()
    state = launch_state(store, alias, worker_id)
    if state in AUTH_ERRORS:
        return True
    if (not snapshot or now - snapshot.get('observed_at', 0) >= RECHECK_SECONDS
            or block and block['until'] <= now):
        with store.db:
            request_refresh(store, alias)
    return state == 'ready'


def retry_at(data):
    headers = data.get('responseHeaders') or {}
    if not isinstance(headers, dict):
        return None
    value = next((value for name, value in headers.items() if name.lower() == 'retry-after'), None)
    try:
        seconds = float(value)
        return bounded_reset(time.time() + max(0, seconds)) if math.isfinite(seconds) else None
    except (ValueError, TypeError):
        try:
            return bounded_reset(parsedate_to_datetime(value).timestamp())
        except (ValueError, TypeError, OverflowError, AttributeError):
            return None


def limit_info(data, message=''):
    body = data.get('responseBody', '')
    text = (body if isinstance(body, str) else json.dumps(body)) + ' ' + message
    quota = ('GoUsageLimitError' in text or any(value in text.lower() for value in (
        '5-hour usage limit reached', 'weekly usage limit reached', 'monthly usage limit reached')))
    return {'retry_at': retry_at(data)} if data.get('statusCode') == 429 or quota else None


def _account_line(store, alias):
    from .controls import _window_left, resets
    from .health import _future, _plain, account_mark

    snapshot = (store.get('opencode_account_status', {}) or {}).get(alias, {})
    usage = snapshot.get('usage', {})
    error = snapshot.get('error')
    state = launch_state(store, alias)
    signed_out = error in (*AUTH_ERRORS, 'key_file')
    authenticated = not signed_out and state != 'usage_unavailable'
    until = account_block(store, alias).get('until')
    if authenticated and state != 'ready' and until is None:
        until = max((window['resets_at'] for window in limited_windows(snapshot)
                     if _future(window.get('resets_at'))), default=None)
    mark, words = account_mark(authenticated, True, {'state': 'ready' if state == 'ready' else 'limited', 'until': until})
    prefix = f'{mark} {_plain(alias)}: '
    detail = ERRORS.get(error, ERRORS['usage_unavailable']) if error else ''
    if mark == '⚪':
        if not snapshot:
            detail = 'Usage has not been checked yet.'
        return prefix + (words if signed_out else 'usage unavailable') + ('\n' + detail if detail else '')
    if mark == '🟢':
        times = [(label, usage.get(name, {}).get('resets_at')) for name, label in WINDOWS.items()]
        soonest = min(((label, reset) for label, reset in times if _future(reset)),
                      key=lambda window: window[1], default=None)
        if soonest:
            label, reset = soonest
            words = f'{label} {resets(reset)}'
    remaining = [_window_left(usage.get(name, {}))[0] for name in WINDOWS]
    line = prefix + ' · '.join(f'{left:g}%' if left is not None else '?' for left in remaining)
    return line + (', ' + words if words else '') + ('\n' + detail if detail else '')


def card(store, alias=None):
    aliases = accounts(store) if alias is None else (alias,)
    heading = '**OpenCode** (left: ' + ' · '.join(WINDOWS.values()) + ')'
    return '\n'.join([heading] + [_account_line(store, name) for name in aliases]) if aliases else None
