"""Native CLI execution. History remains owned by the installed provider CLI."""
import asyncio
import contextvars
from dataclasses import dataclass, field, replace
import json
import os
from pathlib import Path
import re
import sqlite3
import time
from typing import Any, Optional
import uuid

from . import adapters, mcp_authority, native_ids, problems, process_ownership
from .claude_settings import PSTACK, PSTACK_VERSION, pstack_skills, pstack_versions
from .failures import internal_detail
from .host import CleanupFailed, HostClient, HostDied, SessionBusy
from .shared_mcp import read_entries as read_shared_mcp_entries
from .shared_mcp import extend_scrubber as scrub_shared_mcp_entries
from .shared_mcp import codex_inherited
from .native_protocol import NativeProtocol, RunControl, SecretDeliveryRefused
from .scrub import Scrubber
from . import extension
from . import host_os
from . import opencode_runtime
from .acp_protocol import GOAL_PROMPT, AcpProtocol
from .adapters import CAPS, PSTACK_ACCOUNTS
from . import antigravity_accounts, antigravity_runtime


usage_events = extension.optional('usage_events')
LOCK_RETRY_SECONDS = 30
_worker_codex = contextvars.ContextVar('worker_codex', default=None)


async def retry_locked(function, *args, retry_store=None, **kwargs):
    deadline = time.monotonic() + LOCK_RETRY_SECONDS
    waited = False
    operation = getattr(function, '__name__', type(function).__name__)
    while True:
        try:
            result = function(*args, **kwargs)
            if waited and retry_store is not None:
                problems.record(retry_store, 'storage', 'db-locked', 'operation=' + operation, every=60)
            return result
        except sqlite3.OperationalError as error:
            code = getattr(error, 'sqlite_errorcode', None)
            if code is not None and code & 255 not in (5, 6):
                raise
            if 'locked' not in str(error).lower() and 'busy' not in str(error).lower():
                raise
            if retry_store is not None:
                if retry_store.db.in_transaction:
                    retry_store.db.rollback()
                problems.lock_wait(retry_store, operation)
                waited = True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            await asyncio.sleep(min(1, remaining))


@dataclass
class RunResult:
    session_id: Optional[str]
    text: str = ''
    success: bool = False
    error: Optional[str] = None
    structured: Any = None
    log_path: Optional[str] = None
    pid: Optional[int] = None
    transcript_path: Optional[str] = None
    quota_limited: bool = False
    rate_limit_info: Any = None
    failure_code: Optional[str] = None
    failure_detail: Optional[str] = None
    goal_status: Any = None
    managed: bool = False
    spend: Any = None

    def mark_stopped(self, actor='owner'):
        self.success = False
        self.failure_code = 'owner_stopped'
        self.error = f'The {actor} stopped this worker.'


def _scrub_result(result, scrub):
    """Every captured field leaves `run` scrubbed. Torii's own ids and paths stay as they are."""
    for name in ('text', 'error', 'failure_detail'):
        setattr(result, name, scrub(getattr(result, name)))
    for name in ('structured', 'rate_limit_info', 'goal_status'):
        setattr(result, name, scrub.data(getattr(result, name)))


def worker_codex(env):
    """Give Claude and Antigravity the account of the next Codex launch."""
    route = _worker_codex.get()
    if route is None:
        return env
    held = _worker_codex.set(None)
    try:
        return route(env)
    finally:
        _worker_codex.reset(held)


def child_environment():
    """The service environment without Telegram, vault, and parent-session variables, through `worker_codex`."""
    return worker_codex({key: value for key, value in os.environ.items()
                         if not ('TELEGRAM' in key.upper() or key.upper().startswith('CMUX_') or
                                 key.upper() in ('BOT_TOKEN', 'CLAUDECODE', 'CLAUDE_CODE_SESSION_ID', 'CODEX_THREAD_ID',
                                                 'TORII_VAULT_KEY', 'TORII_VAULT_KEY_FILE', mcp_authority.NAME))})


ADAPTERS = {**opencode_runtime.ADAPTERS, 'antigravity': antigravity_runtime.adapter}


CODEX_SECRET_OVERRIDES = (
    'features.shell_snapshot=false', 'features.shell_snapshot_v2=false',
    'features.multi_agent=false', 'features.multi_agent_v2=false',
    'features.memories=false',
    'memories.dedicated_tools=false',
    'memories.generate_memories=false', 'otel.tool_result.max_bytes=0',
    'otel.log_agent_responses=false', 'otel.log_guardian_assessments=false',
    'shell_environment_policy.inherit="all"',
    'shell_environment_policy.ignore_default_excludes=true',
    'shell_environment_policy.exclude=[]', 'shell_environment_policy.include_only=[]',
    'shell_environment_policy.experimental_use_profile=false')


@dataclass(frozen=True)
class RunRequest:
    """What the caller asked for. It never changes during an attempt."""
    provider: str
    prompt: str
    fresh: bool
    effort: str = 'medium'
    instructions: Optional[str] = None
    on_start: Any = None
    resume_path: Any = None
    on_session: Any = None
    initial_steer: Optional[str] = None
    host_id: Optional[str] = None
    attach: bool = False
    last_seq: int = 0
    on_seq: Any = None
    on_host: Any = None
    goal: Any = None
    current_goal: Any = None
    worker_id: Optional[int] = None
    on_cancel: Any = None
    stopped: Any = None
    goal_only: bool = False
    plugins: Any = None
    topic: Any = None
    task: Any = None


@dataclass
class Run:
    """One attempt. The first block is resolved from the request. The rest is the live host and its stream."""
    request: RunRequest
    runner: Any
    cwd: Path
    session_id: Optional[str]
    model: Optional[str]
    account_alias: Optional[str]
    control: Any
    secrets: Any
    secret_names: Any
    problem: Any
    result: Any = None
    scrub: Any = None
    worker: Any = None
    acp_adapter: Any = None
    acp_error: dict = field(default_factory=dict)
    usage_source: Optional[str] = None
    usage: Any = None
    payload: str = ''
    command: list = field(default_factory=list)
    start_fresh: bool = False
    start_model: Optional[str] = None
    mcp_servers: Any = ()
    host_name: Optional[str] = None
    directory: Optional[Path] = None
    spec: Any = None
    process: Any = None
    protocol: Any = None
    tasks: list = field(default_factory=list)
    input_task: Any = None
    terminal: bool = False
    provider_failed: bool = False
    observed_id: Optional[str] = None
    account: Any = None
    agy_home: Any = None
    agy_sessions: Any = None
    pstack_found: Any = None

    def base_environment(self):
        return child_environment()

    def shared_mcp_entries(self, store):
        return read_shared_mcp_entries(store, self.scrub, topic=self.request.topic, task=self.request.task)

    def observe_session(self, sid):
        request, store, spec = self.request, self.runner.opencode_store, self.spec
        if not native_ids.valid(request.provider, sid):
            raise RuntimeError('Provider returned an invalid session ID')
        if (self.session_id and sid != self.session_id) or (self.observed_id and sid != self.observed_id):
            raise RuntimeError('Provider changed the native session ID; execution stopped')
        if not self.observed_id:
            self.result.session_id = sid
            if store is not None and request.worker_id is not None:
                from .session_storage import home_for, remember
                home = home_for(request.provider, spec.get('env') or {}, spec.get('session_home'))
                remember(store, request.provider, sid, home, spec['cwd'], worker=request.worker_id,
                         host=self.host_name, created=spec.get('fresh') is True)
            if request.on_session:
                request.on_session(sid)
            self.observed_id = sid
        return sid

    def parse_event(self, raw, replay=False):
        try:
            event = json.loads(raw)
        except ValueError:
            return
        if not isinstance(event, dict):
            return
        protocol = self.protocol
        sid = self.worker.event_session_id(event)
        if sid:
            self.observe_session(sid)
        if protocol is not None:
            if (self.usage is not None and self.usage_source == 'token_updates'
                    and event.get('method') == 'thread/tokenUsage/updated'):
                self.usage.codex(event.get('params'), protocol.session_id, protocol.turn_id, self.start_fresh)
            event = protocol.handle(event, replay)
            if event is None:
                return
        self.worker.event(event)


class ProviderRunner:
    def __init__(self, state_dir, binaries=None, codex_model=None, account_broker=None, opencode_store=None):
        self.state_dir = Path(state_dir).resolve()
        self.binaries = {'claude': 'claude', 'codex': 'codex', **(binaries or {})}
        self.codex_model = codex_model
        self.codex_broker = None
        self.account_broker = account_broker
        self.opencode_store = opencode_store
        if opencode_store and opencode_store.get('opencode_binary'):
            from . import opencode_accounts
            self.binaries['opencode'] = opencode_accounts.binary(opencode_store)
        self.extension = extension.active()
        adapters.load_workers()
        for directory in (self.state_dir, self.state_dir / 'logs', self.state_dir / 'locks'):
            directory.mkdir(parents=True, exist_ok=True, mode=0o700)
            directory.chmod(0o700)

    async def _external_writer(self, provider, session_id):
        process = await asyncio.create_subprocess_exec(*host_os.native_session_ps_command(), stdout=asyncio.subprocess.PIPE)
        output, _ = await process.communicate()
        if process.returncode:
            raise RuntimeError('Cannot inspect native session ownership')
        pattern = re.compile(r'(?<![\w-])' + re.escape(session_id) + r'(?![\w-])')
        for line in output.decode(errors='replace').splitlines():
            if pattern.search(line) and re.search(r'(^|[/\s])' + provider + r'(\s|$)', line):
                return True
        return False

    def _environment(self, provider, account_alias=None, model=None):
        return adapters.worker_adapter(provider).account_environment(self, account_alias, model, child_environment)

    def _codex_routed(self, env):
        """`env` with the account of the next Codex launch, so that the worker's own `codex` commands use that account."""
        alias = self.codex_broker.select() if self.codex_broker else None
        if alias is None:
            return env
        from .codex_accounts import INHERITED
        try:
            account = self.codex_broker.environment(alias)
        except (ValueError, OSError) as error:
            problems.record(self.codex_broker.store, 'worker', 'codex-home-unavailable', type(error).__name__, every=300)
            return env
        return {**{name: value for name, value in env.items() if name not in INHERITED},
                **{name: account[name] for name in INHERITED if name in account}}

    async def launch_secrets(self, env, secrets=None):
        """Given secrets plus private environment values from the launch extension."""
        values = dict(secrets or {})
        values.update(await self.extension.private(env))
        return values

    def _host_owns(self, provider, session_id):
        for directory in (self.state_dir / 'hosts').glob('*'):
            spec = directory / 'spec.json'
            if not spec.exists() or HostClient(directory).state != 'running':
                continue
            if provider + '-' + session_id in json.loads(spec.read_text()).get('locks', []):
                return True
        return False

    async def run(self, provider, prompt, cwd, session_id, **options):
        control = options.get('control')
        codex_route = self._codex_routed if getattr(CAPS.get(provider), 'borrows_codex_account', False) else None
        route = _worker_codex.set(codex_route) if _worker_codex.get() is not codex_route else None
        try:
            if control is not None:
                control.stop_before_launch = options.get('goal_only', False) or getattr(CAPS.get(provider), 'stop_before_launch', False)
            result = await self._run(provider, prompt, cwd, session_id, **options)
            if result.failure_code != 'goal_feature_required':
                return result
            if options.get('stopped') and options['stopped']():
                result.mark_stopped()
                control.close()
                return result
            objective = result.goal_status['objective']
            previous = json.loads(Path(result.log_path).with_name('spec.json').read_text())
            options['secret_names'] = previous.get('secret_names', [])
            if options.get('attach') and options.get('reload_secrets'):
                options['secrets'] = options['reload_secrets']()
            options.update(fresh=False, attach=False, last_seq=0, goal=None if objective == 'clear' else objective,
                           goal_only=True)
            continued = await self._run(provider, prompt, cwd, result.session_id, **options)
            if not continued.text:
                continued.text = result.text
            if continued.rate_limit_info is None:
                continued.rate_limit_info = result.rate_limit_info
            return continued
        except BaseException:
            if control is not None:
                control.close()
            raise
        finally:
            if route is not None:
                _worker_codex.reset(route)

    async def _run(self, provider, prompt, cwd, session_id, *, fresh, model=None,
                  effort='medium',
                  instructions=None, on_start=None, account_alias=None, resume_path=None,
                  control=None, on_session=None, initial_steer=None, host_id=None,
                  attach=False, last_seq=0, on_seq=None, secrets=None, on_host=None, on_problem=None,
                  goal=None, secret_names=(), current_goal=None, worker_id=None, on_cancel=None, stopped=None,
                  goal_only=False, reload_secrets=None,
                  plugins=None, topic=None, task=None):
        request = RunRequest(provider=provider, prompt=prompt, fresh=fresh, effort=effort, instructions=instructions,
                             on_start=on_start, resume_path=resume_path, on_session=on_session,
                             initial_steer=initial_steer, host_id=host_id, attach=attach, last_seq=last_seq,
                             on_seq=on_seq, on_host=on_host, goal=goal, current_goal=current_goal,
                             worker_id=worker_id, on_cancel=on_cancel, stopped=stopped, goal_only=goal_only,
                             plugins=plugins, topic=topic, task=task)
        run = Run(request, runner=self, cwd=Path(cwd).resolve(), session_id=session_id, model=model,
                  account_alias=account_alias, control=control, secrets=secrets, secret_names=secret_names,
                  problem=on_problem or (lambda area, code, detail: None))
        factory = self._admit(run)
        if self._stopped_before_launch(run):
            return run.result
        self._open(run, factory)
        try:
            if not await self._start_host(run):
                return run.result
            self._connect_protocol(run)
            await self._pump(run)
            await self._conclude(run)
            return run.result
        except asyncio.CancelledError:
            await self._cancelled(run)
            raise
        except Exception as exc:
            if await self._failed(run, exc):
                raise
            return run.result
        finally:
            await self._close(run)

    def _admit(self, run):
        """Refuse a request that cannot start. Returns the ACP adapter factory, or None for a native provider."""
        request, provider = run.request, run.request.provider
        cls = adapters.worker_adapter(provider)
        factory = ADAPTERS.get(provider)
        if cls.acp and (factory is None or self.opencode_store is None):
            raise ValueError('Unknown provider')
        if not request.attach and factory is None and provider not in self.binaries:
            raise ValueError('Unknown provider')
        run.model = cls.default_model(self, run.model)
        if run.session_id is not None and not native_ids.valid(provider, run.session_id):
            raise ValueError('Native session ID must be a canonical UUID')
        if not request.fresh and not run.session_id:
            raise ValueError('Resume requires an exact native session UUID')
        if request.fresh:
            run.session_id = cls.fresh_session(run.session_id)
        if request.resume_path:
            path = Path(request.resume_path)
            if (not getattr(CAPS.get(provider), 'transcript_resume', False) or request.fresh or not path.is_absolute()
                    or not path.is_file() or path.name != run.session_id + '.jsonl'):
                raise ValueError('Resume requires the exact existing native transcript path')
        return factory

    def _stopped_before_launch(self, run):
        request, control = run.request, run.control
        if control is not None:
            control.begin_attempt()
        run.result = RunResult(session_id=run.session_id)
        stop_before_launch = request.goal_only or getattr(CAPS.get(request.provider), 'stop_before_launch', False)
        if control is not None:
            control.stop_before_launch = stop_before_launch
        if not (stop_before_launch and request.stopped and request.stopped()):
            return False
        if control is not None:
            control.close()
        run.result.mark_stopped()
        return True

    def _open(self, run, factory):
        request = run.request
        run.scrub = Scrubber(run.secrets or {})
        run.usage_source = getattr(CAPS.get(request.provider), 'usage_source', None)
        run.usage = (usage_events.NativeUsage() if usage_events is not None and self.opencode_store is not None
                     and request.worker_id is not None and run.usage_source in ('result', 'token_updates') else None)
        run.acp_adapter = factory(run.problem, error=run.acp_error) if factory is not None else None
        run.worker = adapters.worker_adapter(request.provider)(self, run)

    async def _start_host(self, run):
        """Launch or attach the host. False means run.result already holds the answer."""
        request, result = run.request, run.result
        ready = self._prepare(run)
        if isinstance(ready, adapters.Refusal):
            result.failure_code, result.error = ready.code, ready.error
            return False
        run.account_alias, run.model, run.secret_names = ready.account_alias, ready.model, ready.secret_names
        if ready.binary is not None:
            self.binaries[request.provider] = ready.binary
        if run.session_id and not request.attach and not await self._session_free(run):
            return False
        run.payload = ((request.instructions + '\n\n') if request.instructions else '') + request.prompt
        if run.acp_adapter is not None and request.current_goal and (opening_goal := request.current_goal()):
            run.payload += '\n\n' + GOAL_PROMPT.format(goal=opening_goal)
        run.command = self._command(run)
        run.start_fresh, run.start_model = request.fresh, run.model
        await self._name_host(run)
        if request.attach:
            await self._attach(run)
        else:
            await self._launch(run)
        if request.stopped and request.stopped():
            await run.process.stop()
            if run.control is not None:
                run.control.close()
            result.mark_stopped()
            return False
        result.pid = run.process.child_pid
        result.log_path = str(run.directory / 'stderr.log')
        result.managed = run.worker.managed(run.spec)
        if request.on_start:
            await retry_locked(request.on_start, result.pid, retry_store=self.opencode_store)
        return True

    def _prepare(self, run):
        """Check the account, model and secret names. Returns adapters.Ready or adapters.Refusal."""
        request = run.request
        if request.provider == 'antigravity' and not request.attach:
            return self._antigravity_prepare(run)
        if request.provider == 'opencode' and not request.attach:
            return self._opencode_prepare(run)
        return run.worker.prepare()

    def _antigravity_prepare(self, run):
        request, store = run.request, self.opencode_store
        account_alias = antigravity_accounts.AntigravityBroker(store).run_ready(run.account_alias)
        run.agy_home = antigravity_accounts.account_home(account_alias)
        run.agy_sessions = (None if request.fresh
                            else antigravity_runtime.find_session_folder(account_alias, run.session_id))
        if not request.fresh and run.agy_sessions is None:
            return adapters.Refusal('session_missing',
                                    'Antigravity failed: session_missing: the saved session has no worker folder.')
        return adapters.Ready(account_alias, run.model, run.secret_names,
                              binary=antigravity_accounts.check_binary(antigravity_accounts.binary(store)))

    def _opencode_prepare(self, run):
        from . import opencode_accounts
        request, store, account_alias = run.request, self.opencode_store, run.account_alias
        if store.get('opencode_enabled', False) is not True:
            raise ValueError('OpenCode workers are off.')
        if request.goal is not None or run.secrets or run.secret_names:
            raise ValueError('OpenCode workers do not take goals or secrets.')
        saved_subscription = opencode_accounts.accounts(store).get(account_alias, {}).get('provider') == 'opencode-go'
        alias = ((account_alias if saved_subscription else opencode_accounts.active(store)) if request.fresh
                 else account_alias)
        if not request.fresh and not opencode_runtime.resume_account_ready(store, alias):
            return adapters.Refusal('account_changed', 'The saved OpenCode account is no longer ready.')
        if request.fresh and (alias is None or account_alias not in (None, alias)):
            raise ValueError('OpenCode requires the active account.')
        opencode_accounts.check_key(alias)
        if not opencode_runtime.managed_config_clear():
            return adapters.Refusal('provider_managed_config', (
                'OpenCode subscription' if saved_subscription else 'OpenCode account ' + alias)
                + ' failed: provider_managed_config.')
        run.account = opencode_accounts.accounts(store)[alias]
        if run.model is not None and run.model != run.account['model']:
            raise ValueError('OpenCode model must match the active account.')
        binary = opencode_accounts.binary(store)
        if not binary or not Path(binary).is_absolute() or not Path(binary).is_file():
            raise ValueError('OpenCode requires the pinned binary path.')
        return adapters.Ready(alias, run.account['model'], run.secret_names, binary=binary)

    async def _session_free(self, run):
        provider, result = run.request.provider, run.result
        if self._host_owns(provider, run.session_id):
            result.failure_code = 'session_busy'
            result.error = 'Session is already owned by another provider host'
            return False
        if await self._external_writer(provider, run.session_id):
            result.failure_code = 'session_busy'
            result.error = 'Session is already owned by an external native process'
            return False
        return True

    def _command(self, run):
        request, provider = run.request, run.request.provider
        if run.acp_adapter is not None:
            return [] if request.attach else run.acp_adapter.argv(self.binaries[provider], run.cwd)
        return run.worker.command()

    async def _name_host(self, run):
        request = run.request
        run.host_name = request.host_id or 'worker-' + str(uuid.uuid4())
        version = 1
        while not request.attach and (self.state_dir / 'hosts' / run.host_name).exists():
            version += 1
            run.host_name = request.host_id + '.' + str(version)
        run.directory = self.state_dir / 'hosts' / run.host_name
        if request.on_host and not request.attach:
            await retry_locked(request.on_host, run.host_name, retry_store=self.opencode_store)

    async def _attach(self, run):
        request = run.request
        run.spec = spec = json.loads((run.directory / 'spec.json').read_text())
        if request.provider == 'opencode':
            self._opencode_reattach(run, spec)
        run.worker.reattach(spec)
        run.process = HostClient.attach(run.directory, last_seq=request.last_seq, on_seq=request.on_seq,
                                        on_problem=run.problem)
        await run.process.connect()
        if request.provider == 'antigravity':
            run.mcp_servers = antigravity_runtime.saved_mcp_servers(run.process)
            run.scrub.extend(Scrubber(antigravity_runtime.mcp_secrets(run.mcp_servers)).forms)
        run.payload = spec['initial_payload']
        run.start_fresh = spec['fresh']
        run.start_model = spec['model']
        run.cwd = Path(spec['cwd'])

    def _opencode_reattach(self, run, spec):
        config = Path(spec['env']['XDG_CONFIG_HOME']) / 'opencode' / 'opencode.json'
        try:
            restored = json.loads(config.read_text())
            scrub_shared_mcp_entries(restored['mcp'], run.scrub)
        except (OSError, UnicodeError, ValueError, KeyError, TypeError, AttributeError):
            from . import opencode_accounts
            entries = run.shared_mcp_entries(self.opencode_store)
            restored = opencode_runtime.worker_config(
                opencode_accounts.accounts(self.opencode_store)[spec['account']],
                opencode_accounts.account_home(spec['account']) / 'key', Path(spec['cwd']), entries)
        if 'torii' in restored['mcp']:
            del restored['mcp']['torii']
            restored['permission'].pop('torii_*', None)
            problems.record(self.opencode_store, 'shared-mcp', 'entry-reserved', 'entry=torii')
        restored['$schema'] = 'https://opencode.ai/config.json'
        config.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        opencode_runtime.write_private(config, (json.dumps(restored) + '\n').encode())

    async def _launch(self, run):
        request, provider = run.request, run.request.provider
        plan = await self._launch_environment(run)
        run.mcp_servers = plan.mcp_servers
        private_names = set(run.secrets or {}) | set(plan.private_names)
        env = {key: value for key, value in plan.env.items() if key not in private_names}
        env.pop('TORII_WORKER_ID', None)
        env.pop('TORII_TASK_ID', None)
        if request.worker_id is not None:
            env.update(plan.worker_env, PYTHONDONTWRITEBYTECODE='1')
        await run.worker.configure(env)
        worker_temp = request.worker_id is not None and self.opencode_store is not None
        if worker_temp and CAPS[provider].worker_temp:
            from .worker_storage import prepare_temp
            env['TMPDIR'] = await prepare_temp(self.opencode_store, request.worker_id)
        if request.worker_id is not None and plan.guarded:
            await self._guard(run, env, plan.home)
        pstack_enabled = (request.plugins or {}).get(PSTACK) is not False
        run.payload = run.worker.payload(run.payload, env, pstack_enabled)
        scope_usage = self._record_scope(run, env, plan.home, pstack_enabled)
        secrets = await self._secrets(run, env)
        unscrubbed = getattr(run.worker, 'unscrubbed_secrets', ())
        run.scrub.extend(Scrubber({name: value for name, value in secrets.items()
                                   if value and name not in unscrubbed}).forms)
        env = self.extension.topic_environment(
            self.opencode_store or getattr(self.account_broker, 'store', None), request.topic, env)
        run.spec = self._spec(run, env, scope_usage, worker_temp)
        run.process = await HostClient.launch(run.directory, run.spec, on_seq=request.on_seq,
                                              private={'env': secrets, 'scrub': run.scrub.forms},
                                              on_problem=run.problem, record_failure=bool(self.opencode_store))

    async def _launch_environment(self, run):
        """The child's environment before core strips secrets, as adapters.LaunchEnv."""
        provider = run.request.provider
        if provider == 'opencode':
            return self._opencode_environment(run)
        if provider == 'antigravity':
            return self._antigravity_environment(run)
        return await run.worker.environment()

    def _opencode_environment(self, run):
        from . import opencode_accounts
        request, store = run.request, self.opencode_store
        root = self.state_dir / 'opencode' / 'workers' / str(
            request.worker_id if request.worker_id is not None else run.host_name)
        env = run.acp_adapter.environment(root, child_environment())
        entries = run.shared_mcp_entries(store)
        opencode_runtime.write_config(Path(env['XDG_CONFIG_HOME']).parent, run.account,
                                      opencode_accounts.account_home(run.account_alias) / 'key', run.cwd, entries)
        return adapters.LaunchEnv(env)

    def _antigravity_environment(self, run):
        from .worker_hooks import agy_guard_toggles
        request = run.request
        env = antigravity_accounts.worker_environment(run.agy_home, child_environment())
        home = run.agy_home.joinpath(*antigravity_runtime.AGY_HOOKS)
        toggles = agy_guard_toggles(run.cwd, home) if request.worker_id is not None else []
        if toggles:
            raise SecretDeliveryRefused('%s names torii-secret-guard and can turn off the Antigravity secret '
                                        'guard. Remove that entry, then start the worker again.' % toggles[0])
        servers = antigravity_runtime.mcp_servers(
            run.shared_mcp_entries(self.opencode_store))
        skills = pstack_skills(self.opencode_store) if (request.plugins or {}).get(PSTACK) is not False else None
        run.pstack_found = [PSTACK_VERSION] if skills else []
        if skills:
            run.payload += '\n\n' + antigravity_runtime.skills_pointer(skills)
        return adapters.LaunchEnv(env, home=home, guarded=True, mcp_servers=servers)

    async def _guard(self, run, env, home):
        provider = run.request.provider
        refusal = (CAPS[provider].project_hooks and extension.available('rewrite_guard')
                   and await asyncio.to_thread(extension.optional('rewrite_guard').denial, None, run.cwd))
        if refusal:
            raise SecretDeliveryRefused(refusal)
        from . import worker_hooks
        try:
            await run.worker.install_guard(env, home)
        except Exception as error:
            code = 'old-hook-cleanup-skipped' if CAPS[provider].launch_guard else 'secret-hook-failed'
            if self.opencode_store is not None:
                problems.record(self.opencode_store, 'worker', code, type(error).__name__, every=300)
            if not CAPS[provider].launch_guard:
                raise SecretDeliveryRefused(
                    'Torii could not confirm its guard: %s' % (error or type(error).__name__)) from error

    def _record_scope(self, run, env, home, pstack_enabled):
        """Put the worker's task in env and record pstack presence. Returns the usage scope, or None."""
        provider, worker_id, store = run.request.provider, run.request.worker_id, self.opencode_store
        if worker_id is None or store is None:
            return None
        scope_usage = None
        worker = store.db.execute('SELECT task,topic,work FROM workers WHERE id=?', (worker_id,)).fetchone()
        if worker and worker['task'] is not None:
            env.update(TORII_WORKER_ID=str(worker_id), TORII_TASK_ID=str(worker['task']))
            scope_usage = {'worker': worker_id, 'task': worker['task'], 'topic': worker['topic']}
        if worker and worker['work'] == 'dev':
            versions = (pstack_versions(provider, home) if provider in PSTACK_ACCOUNTS else run.pstack_found) if pstack_enabled else None
            at_pin = None if versions is None else PSTACK_VERSION in versions
            with store.db:
                store.db.execute('UPDATE workers SET pstack_at_pin=? WHERE id=?', (at_pin, worker_id))
                if at_pin is False:
                    problems.record(store, 'worker', 'pstack-missing',
                                    'provider=%s expected=%s found=%s' % (
                                        provider, PSTACK_VERSION, ','.join(versions) or 'none'),
                                    topic=worker['topic'], task=worker['task'], worker=worker_id)
        return scope_usage

    async def _secrets(self, run, env):
        """Values the host passes to the child outside spec.json."""
        provider = run.request.provider
        if provider == 'antigravity':
            return dict(run.secrets or {})
        return await run.worker.secrets(env)

    def _spec(self, run, env, scope_usage, worker_temp):
        request, provider, caps = run.request, run.request.provider, CAPS[run.request.provider]
        spec = {'argv': run.command, 'cwd': str(run.cwd), 'env': env,
                'provider': provider, 'locks': [provider + '-' + run.session_id] if run.session_id else [],
                'initial_payload': run.payload, 'fresh': request.fresh, 'model': run.model}
        if scope_usage:
            spec['usage'] = scope_usage
        if request.worker_id is not None and caps.report_background_killed:
            spec['report_background_killed'] = True
        if worker_temp:
            spec['worker_temp'] = True
        spec.update(run.worker.spec_fields())
        if run.acp_adapter is not None:
            spec['account'] = run.account_alias
        spec.update(host_os.worker_ownership(group_owned=request.worker_id is not None,
                                             allow_coalition_without_group=caps.coalition_without_group))
        if provider == 'antigravity':
            spec.update(self._antigravity_storage_fields(run))
        return spec

    def _antigravity_storage_fields(self, run):
        from .worker_storage import results_directory
        store, worker_id = self.opencode_store, run.request.worker_id
        worker = (store.db.execute('SELECT id,task FROM workers WHERE id=?', (worker_id,)).fetchone()
                  if worker_id is not None else None)
        results = (results_directory(store, worker['task'], create=True) if worker else
                   str(store.directory / 'results' / run.host_name))
        Path(results).mkdir(mode=0o700, parents=True, exist_ok=True)
        return dict(results=str(results), session_home=str(
            run.agy_sessions or antigravity_runtime.account_sessions(run.agy_home)))

    def _connect_protocol(self, run):
        request, spec = run.request, run.spec
        if run.acp_adapter is not None:
            run.control = run.control or RunControl()
            if request.provider == 'antigravity':
                run.acp_adapter = replace(run.acp_adapter, continue_prompt=antigravity_runtime.subagent_nudge(
                    spec.get('session_home')))
            run.protocol = AcpProtocol(run.acp_adapter, run.process, run.control, run.session_id, run.observe_session,
                                       reattaching=request.attach, mcp_servers=run.mcp_servers)
            if request.on_cancel:
                request.on_cancel(run.protocol.cancel)
            if request.stopped and request.stopped():
                run.protocol.cancel()
        elif run.control is not None:
            run.protocol = NativeProtocol(
                request.provider, run.process, run.control, run.session_id, run.observe_session,
                on_control_request=self.extension.control_handler(spec['env']),
                initial_goal=spec.get('initial_goal'), reattaching=request.attach,
                secret_names=spec.get('secret_names', run.secret_names),
                goals_enabled='features.goals=true' in spec.get('argv', []),
                goal_after_turn=request.initial_steer and (
                    lambda: request.current_goal is None
                    or request.initial_steer == '/goal ' + str(request.current_goal())))
            run.worker.protocol_ready(run.protocol)

    async def _send_goal(self, run):
        if await run.protocol.goal_due():
            try:
                receipt = await run.control.steer('torii-goal-' + str(run.session_id), run.request.initial_steer)
            except Exception:
                receipt = 'failed'
            if receipt not in ('received', 'queued'):
                run.problem('worker', 'goal-' + receipt, None)
                run.protocol.end_input()

    async def _write_input(self, run):
        request, process, protocol = run.request, run.process, run.protocol
        if protocol is not None:
            options = ({'thread_options': {'effort': request.effort}} if request.provider == 'antigravity'
                       else run.worker.start_options(run.spec))
            await protocol.start(run.payload, run.cwd, run.start_fresh, run.start_model, **options)
            if request.initial_steer:
                run.tasks.append(asyncio.create_task(self._send_goal(run)))
            return
        try:
            if not process.written_lines():
                process.stdin.write((run.payload + '\n').encode())
                await process.stdin.drain()
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            process.stdin.close()
            await process.stdin.wait_closed()

    async def _read_stream(self, run):
        request, process, protocol = run.request, run.process, run.protocol
        if request.attach:
            past = list(process.history(request.last_seq))
            for old in past:
                await retry_locked(run.parse_event, old, replay=True, retry_store=self.opencode_store)
            if protocol is not None:
                for unanswered in self.extension.unanswered(past, process.history_after(request.last_seq)):
                    protocol.handle(unanswered)
        while True:
            raw = await process.next_event()
            if raw is None:
                if protocol is not None:
                    run.worker.disconnect(protocol, False)
                break
            await retry_locked(run.parse_event, raw, retry_store=self.opencode_store)
            await retry_locked(process.ack, retry_store=self.opencode_store)

    async def _pump(self, run):
        reader_task = asyncio.create_task(self._read_stream(run))
        run.tasks = [reader_task]
        run.input_task = asyncio.create_task(self._write_input(run))
        run.tasks.append(run.input_task)
        await asyncio.wait(run.tasks, return_when=asyncio.FIRST_COMPLETED)
        if reader_task.done():
            reader_task.result()
        await asyncio.shield(run.input_task)
        await reader_task
        await run.process.wait(stop_scope=True)

    async def _record_usage(self, run):
        request, result = run.request, run.result
        if run.usage is None or not any(run.usage.spend.values()):
            return
        result.spend = run.usage.spend
        worker = dict(id=request.worker_id, host=run.host_name, provider=request.provider,
                      account_alias=run.account_alias)
        try:
            if request.attach and run.account_alias is None:
                saved = self.opencode_store.db.execute(
                    'SELECT account_alias FROM workers WHERE id=? AND host=?',
                    (request.worker_id, run.host_name)).fetchone()
                if saved is not None:
                    worker['account_alias'] = saved['account_alias']
            await retry_locked(usage_events.record, self.opencode_store, worker, result, run.start_model,
                               retry_store=self.opencode_store)
        except (sqlite3.Error, OverflowError) as error:
            run.problem('worker', 'usage-save-failed', type(error).__name__)

    async def _conclude(self, run):
        request, result, process, protocol = run.request, run.result, run.process, run.protocol
        provider, spec = request.provider, run.spec
        await self._record_usage(run)
        run.worker.settle()
        if run.acp_adapter is not None:
            result.text = protocol.text
            result.spend = protocol.spend
            result.failure_code = protocol.failure
            result.success = protocol.outcome == 'succeeded' and bool(run.observed_id)
            from .lifecycle import result_line
            goal_now = request.current_goal() if request.current_goal and result.success else None
            if goal_now and result_line({'text': result.text}) is None:
                result.goal_status = {'status': 'unreported', 'condition': goal_now}
            if request.stopped and request.stopped():
                result.mark_stopped()
            if provider == 'opencode':
                from . import opencode_accounts
                root = Path(spec['env']['XDG_DATA_HOME']).parent
                opencode_runtime.finish(result, root, spec.get('account'), run.acp_error,
                                        launch_root=Path(spec['env']['XDG_CONFIG_HOME']).parent,
                                        subscription=opencode_accounts.accounts(self.opencode_store).get(
                                            spec.get('account'), {}).get('provider') == 'opencode-go')
            elif provider == 'antigravity':
                antigravity_runtime.finish(result, run.acp_error, self.opencode_store, spec.get('account'))
                antigravity_runtime.collect_images(result, spec.get('session_home'), spec.get('results'))
                subagents = antigravity_runtime.subagent_usage(spec.get('session_home'), result.session_id)
                if subagents:
                    result.spend = dict(result.spend or {'usd_estimate': None, 'source': antigravity_runtime.SOURCE},
                                        subagents=subagents)
            else:
                run.worker.finish()
        else:
            result.success = (process.returncode == 0 and (run.terminal or request.goal_only and protocol.terminal)
                              and not run.provider_failed and bool(run.observed_id)
                              and (protocol is None or protocol.terminal))
            run.worker.finish()
        if (not result.success and protocol is not None and run.acp_adapter is None and protocol.background
                and not protocol.terminal):
            result.failure_code = 'pending_work'
            result.error = 'The worker exited while its background work was still running.'
        if not result.success and not result.error:
            result.error = 'Provider exited without a verified successful terminal result (exit %s)' % process.returncode
        if process.background_killed:
            if result.failure_code or result.failure_detail:
                result.failure_detail = '\n'.join(filter(None, (result.failure_detail,
                    'background_killed: ' + process.background_killed)))
            else:
                result.failure_detail = process.background_killed
            if not result.failure_code:
                result.failure_code = 'background_killed'

    async def _cancelled(self, run):
        if run.process is not None and run.request.host_id is None:
            cleanup = asyncio.create_task(run.process.stop())
            while not cleanup.done():
                try:
                    await asyncio.shield(cleanup)
                except asyncio.CancelledError:
                    continue
        elif run.input_task is not None:
            while not run.input_task.done():
                try:
                    await asyncio.shield(run.input_task)
                except asyncio.CancelledError:
                    continue
                except Exception as error:
                    run.problem('worker', 'input-failed', internal_detail(error))
                    break

    async def _failed(self, run, exc):
        """Record the failure on the result. True means the caller re-raises."""
        result, process = run.result, run.process
        refused = isinstance(exc, (SecretDeliveryRefused, SessionBusy, process_ownership.OwnershipUnavailable))
        result.failure_code = ('ownership_unavailable' if isinstance(exc, process_ownership.OwnershipUnavailable)
                               else 'session_busy' if isinstance(exc, SessionBusy)
                               else 'start_failed' if process is None
                               else 'host_died' if isinstance(exc, HostDied) else 'execution_failed')
        result.error = ('The provider host stopped without an exit record.' if isinstance(exc, HostDied)
                        else str(exc) if refused else 'Provider execution failed: ' + type(exc).__name__)
        result.failure_detail = internal_detail(exc)
        if process is not None:
            try:
                await process.stop()
            except CleanupFailed as error:
                result.failure_code = 'cleanup_failed'
                result.failure_detail = str(error)
            except (OSError, RuntimeError) as error:
                run.problem('worker', 'stop-failed', internal_detail(error))
        return (run.request.provider not in ('claude', 'codex', 'opencode', 'antigravity')
                and isinstance(exc, ValueError) and str(exc) == 'Unknown provider')

    async def _close(self, run):
        protocol = run.protocol
        _scrub_result(run.result, run.scrub)
        if run.acp_adapter is not None and run.request.on_cancel:
            run.request.on_cancel(None)
        if protocol is not None:
            run.worker.disconnect(protocol, True)
            if not protocol.input_closed.done():
                protocol.input_closed.cancel()
                await asyncio.gather(protocol.input_closed, return_exceptions=True)
        elif run.control is not None:
            run.control.close()
        for task in run.tasks:
            if not task.done():
                task.cancel()
        if run.tasks:
            await asyncio.gather(*run.tasks, return_exceptions=True)
        if run.process is not None:
            run.process.detach()
