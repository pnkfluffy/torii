"""What each worker provider can do. Core code reads these capabilities instead of testing names.

label: the name the owner sees.
switched: off until the owner sets '<provider>_enabled' to True.
goals: 'native' when the provider has its own goal call, 'steer' when a goal is sent as a
/goal steer, None when it takes no goal.
secrets: takes vault secrets.
plugins: the chat's plugin switches apply.
requeue_lost: a host lost on restart is requeued on its saved session.
keeps_session: a move to another model of the same provider keeps the native session.
steer: 'native' when arrival is read from the transcript, 'queued' when the queue receipt is final.
early_session: the native session exists before the first turn ends.
journal: the native session uses a 'file' transcript or a 'db' database.
loadout: the worker uses model and effort defaults from the loadout.
chat: can run a coordinator chat when the provider is available.
signin: can use the account sign-in control when the provider is available.
usage_source: reads usage from a native 'result', native 'token_updates', or the 'acp' protocol.
project_hooks: loads PreToolUse hooks from the worktree's .claude settings, skills and commands.
launch_guard: gets the secret guard from its launch settings; the account hook file only loses old Torii entries.
"""

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Caps:
    label: str
    switched: bool
    goals: object
    secrets: bool
    plugins: bool
    requeue_lost: bool
    keeps_session: bool
    steer: str
    early_session: bool
    journal: str
    loadout: bool
    chat: bool
    signin: bool
    usage_source: str
    project_hooks: bool = False
    launch_guard: bool = False


CAPS = {
    'claude': Caps('Claude', switched=False, goals='steer', secrets=True, plugins=True, requeue_lost=True,
                   keeps_session=True, steer='native', early_session=False, journal='file', loadout=True, chat=True,
                   signin=True, usage_source='result', project_hooks=True, launch_guard=True),
    'codex': Caps('ChatGPT', switched=False, goals='native', secrets=True, plugins=True, requeue_lost=True,
                  keeps_session=True, steer='native', early_session=True,
                  journal='file', loadout=True, chat=True, signin=True, usage_source='token_updates'),
    'antigravity': Caps('Antigravity', switched=True, goals=None, secrets=True, plugins=False, requeue_lost=True,
                        keeps_session=False, steer='queued', early_session=False,
                        journal='db', loadout=False, chat=True, signin=True, usage_source='acp'),
    'opencode': Caps('OpenCode', switched=True, goals=None, secrets=False, plugins=False, requeue_lost=False,
                     keeps_session=False, steer='queued', early_session=False,
                     journal='db', loadout=False, chat=True, signin=False, usage_source='acp'),
}
LABELS = {provider: caps.label for provider, caps in CAPS.items()}


def _codex_pstack_home():
    from .codex_accounts import default_home

    return default_home()


PSTACK_ACCOUNTS = {
    'claude': ('accounts', lambda: Path.home() / '.claude'),
    'codex': ('codex_accounts', _codex_pstack_home),
}
