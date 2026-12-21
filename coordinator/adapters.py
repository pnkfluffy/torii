"""What each worker provider can do. Core code reads these capabilities instead of testing names.

label: the name the owner sees.
switched: off until the owner sets '<provider>_enabled' to True.
goals: 'native' when the provider has its own goal call, 'steer' when a goal is sent as a
/goal steer, None when it takes no goal. An ACP worker gets its first goal in its first prompt.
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
stop_before_launch: an owner stop that arrives before the host starts ends the run.
transcript_resume: can resume from an exact native transcript path.
report_background_killed: a worker host reports background processes it had to kill.
coalition_without_group: a launch without a worker group may still get its own coalition.
worker_temp: a worker launch gets its own TMPDIR.
borrows_codex_account: a launch gets the account of the next Codex launch for its own codex commands.
"""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, NamedTuple, Optional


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
    stop_before_launch: bool = False
    transcript_resume: bool = False
    report_background_killed: bool = False
    coalition_without_group: bool = False
    worker_temp: bool = True
    borrows_codex_account: bool = False


CAPS = {
    'claude': Caps('Claude', switched=False, goals='steer', secrets=True, plugins=True, requeue_lost=True,
                   keeps_session=True, steer='native', early_session=False, journal='file', loadout=True, chat=True,
                   signin=True, usage_source='result', project_hooks=True, launch_guard=True,
                   transcript_resume=True, report_background_killed=True, borrows_codex_account=True),
    'codex': Caps('ChatGPT', switched=False, goals='native', secrets=True, plugins=True, requeue_lost=True,
                  keeps_session=True, steer='native', early_session=True,
                  journal='file', loadout=True, chat=True, signin=True, usage_source='token_updates',
                  stop_before_launch=True, report_background_killed=True),
    'antigravity': Caps('Antigravity', switched=True, goals='steer', secrets=True, plugins=True, requeue_lost=True,
                        keeps_session=False, steer='queued', early_session=False, journal='db',
                        loadout=False, chat=True, signin=True, usage_source='acp', borrows_codex_account=True),
    'opencode': Caps('OpenCode', switched=True, goals=None, secrets=False, plugins=False, requeue_lost=False,
                     keeps_session=False, steer='queued', early_session=False,
                     journal='db', loadout=False, chat=True, signin=False, usage_source='acp',
                     coalition_without_group=True, worker_temp=False),
}
LABELS = {provider: caps.label for provider, caps in CAPS.items()}
EFFORTS = ('low', 'medium', 'high', 'xhigh', 'max', 'persistent')
PERSISTENT_MODELS = {'codex': ('gpt-6.3-astra',)}


def effort_allowed(provider, model, effort):
    return effort != 'persistent' or model in PERSISTENT_MODELS.get(provider, ())


def effort_refusal(provider, model, effort):
    if effort_allowed(provider, model, effort):
        return None
    return 'persistent effort is only supported on Codex gpt-6.3-astra.'


def safe_effort(provider, model, effort):
    return effort if effort_allowed(provider, model, effort) else 'high'


def default_model(store, provider):
    if provider == 'codex':
        return store.get('codex_model') or 'gpt-6.3-astra'
    return None


class Refusal(NamedTuple):
    """A launch that core must not start. Core copies both fields onto the result."""
    code: str
    error: str


@dataclass(frozen=True)
class Ready:
    """The account, model and secret names one attempt uses, after the provider's own checks."""
    account_alias: Optional[str]
    model: Optional[str]
    secret_names: Any
    binary: Optional[str] = None


@dataclass(frozen=True)
class LaunchEnv:
    """env: the child's environment before core strips secrets. home: the account folder that holds hooks
    and plugins, or None. guarded: the secret guard applies. private_names: more names to strip.
    worker_env: added for a worker launch. mcp_servers: servers the ACP session opens with."""
    env: dict
    home: Any = None
    guarded: bool = False
    private_names: Any = ()
    worker_env: dict = field(default_factory=dict)
    mcp_servers: Any = ()


WORKERS = {}


def register(cls):
    WORKERS[cls.name] = cls
    return cls


def load_workers():
    """Import the worker modules so that each registers its class.

    ProviderRunner calls this when it is built. A service then keeps the worker code it started with
    when its source files are replaced later.
    """
    from . import claude_worker, codex_worker


def worker_adapter(provider):
    """The registered class for a provider, or UnknownWorker."""
    load_workers()
    return WORKERS.get(provider, UnknownWorker)


class WorkerAdapter:
    """One provider's part of one ProviderRunner attempt. Core calls the instance hooks in this order,
    but a launch skips reattach and an attach skips environment through spec_fields.

    A hook may read every Run field. It may write run.result fields, run.terminal and run.provider_failed,
    and insert into run.command. Core writes everything else from the values hooks return.
    A provider that speaks ACP sets acp and must implement environment and finish. A native provider
    must also implement command.
    """

    name: Optional[str] = None
    acp = False

    def __init__(self, runner, run):
        self.runner = runner
        self.run = run

    @classmethod
    def account_environment(cls, runner, account_alias, model, base):
        """The broker-assigned environment. base() returns the service environment without private names."""
        raise ValueError('Unknown provider')

    @classmethod
    def default_model(cls, runner, model):
        return model

    @classmethod
    def fresh_session(cls, session_id):
        """The id a fresh session starts with, or a ValueError when the provider assigns its own."""
        return session_id

    def prepare(self):
        """Check the account, model and secret names. Runs on attach too. Returns Ready or Refusal."""
        return Ready(self.run.account_alias, self.run.model, self.run.secret_names)

    def command(self):
        """The argv of a native launch. Runs on attach too, where it starts from an empty list."""
        raise NotImplementedError

    async def environment(self):
        """Return LaunchEnv. May write provider config files under its own folders."""
        raise NotImplementedError

    async def configure(self, env):
        """Add launch flags that need the stripped environment. Runs before TMPDIR is set."""

    async def install_guard(self, env, home):
        """Install the secret guard. Core turns an exception into a refusal or a problem by Caps.launch_guard."""
        from . import worker_hooks
        worker_hooks.install(self.run.request.provider, home, self.runner.state_dir, env.get('TMPDIR'))

    def payload(self, payload, env, pstack_enabled):
        return payload

    async def secrets(self, env):
        """Values the host passes to the child outside spec.json."""
        if self.run.acp_adapter is not None:
            return {}
        return await self.runner.launch_secrets(env, self.run.secrets)

    def spec_fields(self):
        """Protocol options saved in spec.json for a later attach."""
        return {}

    def reattach(self, spec):
        """Restore provider files and check the saved launch before core attaches. May raise."""

    def managed(self, spec):
        return False

    def protocol_ready(self, protocol):
        """Adjust a new NativeProtocol before any input is written."""

    def start_options(self, spec):
        """Extra keyword arguments for protocol.start."""
        return {}

    def event_session_id(self, event):
        return event.get('thread_id')

    def event(self, event):
        """Read one event, after the protocol handled it, into run.result."""

    def disconnect(self, protocol, final):
        """final is False when the stream ended and True in cleanup."""
        protocol.disconnect()

    def settle(self):
        """Read protocol state into run.result before core computes success."""

    def finish(self):
        """Complete run.result after core computed success: provider failure text, usage, transcript."""
        raise NotImplementedError


class UnknownWorker(WorkerAdapter):
    """A provider name with no worker class. Core refuses it where it refused an unknown name before."""

    acp = True

    def command(self):
        raise ValueError('Unknown provider')

    async def environment(self):
        raise ValueError('Unknown provider')

    def finish(self):
        raise ValueError('Unknown provider')


def _codex_pstack_home():
    from .codex_accounts import default_home

    return default_home()


PSTACK_ACCOUNTS = {
    'claude': ('accounts', lambda: Path.home() / '.claude'),
    'codex': ('codex_accounts', _codex_pstack_home),
}
