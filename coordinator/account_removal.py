"""Remove registered accounts without starting a sign-in."""

import json
import logging
from pathlib import Path

from . import antigravity_accounts, host, host_os, opencode_accounts, opencode_subscription, signin
from .accounts import account_picks
from .control_api import Refused, Result


logger = logging.getLogger(__name__)
_OPENCODE_SETTINGS = ('opencode_accounts', 'opencode_account_status', 'opencode_account_blocks')


def _removal_target(store, alias):
    if alias in opencode_accounts.accounts(store):
        if any(alias in (store.get(key, {}) or {}) for key, _, _ in signin._ACCOUNT_SETTINGS.values()):
            raise Refused('This alias belongs to more than one provider. Nothing changed.')
        return 'opencode', 'OpenCode ' + alias, _OPENCODE_SETTINGS
    provider = signin.registered_provider(store, alias)
    return provider, signin.signin_label(store, alias, provider), signin._ACCOUNT_SETTINGS[provider]


def _check_opencode_parents(store, provider, alias):
    for row in store.db.execute("SELECT value FROM settings WHERE substr(key,-5)='_host'"):
        parent = json.loads(row[0])
        if (isinstance(parent, dict) and parent.get('provider') == provider and parent.get('account') == alias
                and host.host_state(store.directory / 'hosts' / parent['id']) == 'running'):
            raise Refused('An OpenCode parent is running on %s. Remove it after that parent ends.' % alias)


def _trash_profile(home, display):
    if not home.parent.is_symlink() and not home.is_symlink() and home.is_dir():
        try:
            host_os.move_to_trash(home)
        except OSError:
            raise Refused('Torii could not move the profile folder of %s to the Trash. Nothing changed.'
                          % display) from None


def _prepare_opencode(store, provider, alias, profile):
    _check_opencode_parents(store, provider, alias)
    home = opencode_accounts.account_home(alias)
    store.db.execute('DELETE FROM settings WHERE key=?', (opencode_subscription.CREDIT_PROBED_AT + alias,))
    notices = store.get('account_limit_notices', {}) or {}
    previous = notices.get('Opencode', [])
    remaining = [entry for entry in previous if entry[0] != alias]
    if remaining != previous:
        store.put('account_limit_notices', {**notices, 'Opencode': remaining})
    return home


def _record_removed_dirs(store, provider, alias, profile):
    directories = [str(Path(directory).resolve()) for directory in store.get('account_dirs_removed', []) or []]
    directories.extend(str(Path(directory).resolve()) for directory in
                       [profile.get('config_dir')] + profile.get('previous_config_dirs', []) if directory)
    store.put('account_dirs_removed', list(dict.fromkeys(directories)))


def _prepare_antigravity(store, provider, alias, profile):
    home = antigravity_accounts.accounts_root() / alias
    _record_removed_dirs(store, provider, alias, profile)
    return home


def _clear_claude_picks(store, ctx, provider, alias):
    from .controls import op_accounts_claude_auto
    for group, pick in account_picks(store).items():
        if pick == alias:
            op_accounts_claude_auto(store, ctx, models=group)


def _clear_active_account(store, ctx, provider, alias):
    if store.get(provider + '_active_account') == alias:
        store.put(provider + '_active_account', None)


_REMOVAL_HOOKS = {
    'claude': (_record_removed_dirs, _clear_claude_picks),
    'codex': (_record_removed_dirs, _clear_active_account),
    'antigravity': (_prepare_antigravity, _clear_active_account),
    'opencode': (_prepare_opencode, _clear_active_account),
}


def op_account_remove(store, ctx, alias):
    with store.transaction():
        provider, display, settings = _removal_target(store, alias)
        if store.db.execute("SELECT 1 FROM workers WHERE account_alias=? AND status='running'", (alias,)).fetchone():
            raise Refused('A worker is running on %s. Remove it after that worker ends.' % display)
        if (signin.pending(store) or {}).get('target') == alias:
            raise Refused('A sign-in for this account is open. Finish or cancel it first.')
        key, status_key, blocks_key = settings
        profiles = store.get(key)
        profile = profiles.pop(alias)
        prepare, clear_selection = _REMOVAL_HOOKS[provider]
        home = prepare(store, provider, alias, profile)
        store.put(key, profiles)
        for setting in (status_key, blocks_key):
            values = store.get(setting, {}) or {}
            values.pop(alias, None)
            store.put(setting, values)
        clear_selection(store, ctx, provider, alias)
        if home is not None:
            _trash_profile(home, display)
    logger.info('account removed provider=%s', provider)
    return Result(True, 'Removed %s.' % display)
