"""Native CLI execution. History remains owned by the installed provider CLI."""
import asyncio
import contextvars
from dataclasses import dataclass, replace
import json
import os
from pathlib import Path
import re
import sqlite3
import time
from typing import Any, Optional
import uuid

from . import native_ids, problems, process_ownership
from .claude_settings import PSTACK, PSTACK_VERSION, claude_md_excludes, pstack_versions
from .failures import claude_failure, internal_detail
from .host import CleanupFailed, HostClient, HostDied, SessionBusy
from .shared_mcp import write_config as write_shared_mcp_config
from .shared_mcp import read_entries as read_shared_mcp_entries
from .shared_mcp import extend_scrubber as scrub_shared_mcp_entries
from .shared_mcp import codex_launch as codex_mcp_launch
from .shared_mcp import codex_inherited, codex_selected
from .native_protocol import NativeProtocol, RunControl, SecretDeliveryRefused
from .scrub import Scrubber
from . import extension
from . import host_os
from . import opencode_runtime
from .acp_protocol import AcpProtocol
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


def codex_reasoning_effort(effort):
    return 'xhigh' if effort == 'max' else effort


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
                                                 'TORII_VAULT_KEY', 'TORII_VAULT_KEY_FILE'))})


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
        if provider == 'codex':
            if self.codex_broker and account_alias:
                return self.codex_broker.environment(account_alias)
            return child_environment()
        elif provider == 'claude':
            if not self.account_broker or not account_alias:
                raise ValueError('Claude launch requires an account broker assignment')
            return self.extension.environment(self.account_broker.environment(account_alias), account_alias, model)
        else:
            raise ValueError('Unknown provider')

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
        codex_route = self._codex_routed if provider in ('claude', 'antigravity') else None
        route = _worker_codex.set(codex_route) if _worker_codex.get() is not codex_route else None
        try:
            if control is not None:
                control.stop_before_launch = options.get('goal_only', False) or provider == 'codex'
            result = await self._run(provider, prompt, cwd, session_id, **options)
            if result.failure_code != 'goal_feature_required':
                return result
            if options.get('stopped') and options['stopped']():
                result.success = False
                result.failure_code = 'owner_stopped'
                result.error = 'The owner stopped this worker.'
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
                  plugins=None, topic=None):
        cwd = Path(cwd).resolve()
        acp_factory = ADAPTERS.get(provider)
        if provider not in ('claude', 'codex') and (acp_factory is None or self.opencode_store is None):
            raise ValueError('Unknown provider')
        if not attach and acp_factory is None and provider not in self.binaries:
            raise ValueError('Unknown provider')
        if provider == 'codex' and model is None and self.codex_model is not None:
            model = self.codex_model()
        if session_id is not None:
            if not native_ids.valid(provider, session_id):
                raise ValueError('Native session ID must be a canonical UUID')
        if not fresh and not session_id:
            raise ValueError('Resume requires an exact native session UUID')
        if fresh and provider == 'codex' and session_id:
            raise ValueError('Codex assigns fresh session IDs')
        if fresh and provider == 'claude' and not session_id:
            session_id = str(uuid.uuid4())
        if resume_path:
            path = Path(resume_path)
            if provider != 'claude' or fresh or not path.is_absolute() or not path.is_file() or path.name != session_id + '.jsonl':
                raise ValueError('Resume requires the exact existing native transcript path')
        if control is not None:
            control.begin_attempt()
        result = RunResult(session_id=session_id)
        if control is not None:
            control.stop_before_launch = goal_only or provider == 'codex'
        if (goal_only or provider == 'codex') and stopped and stopped():
            if control is not None:
                control.close()
            result.failure_code = 'owner_stopped'
            result.error = 'The owner stopped this worker.'
            return result
        scrub = Scrubber(secrets or {})
        problem = on_problem or (lambda area, code, detail: None)
        process = None
        tasks = []
        input_task = None
        terminal = False
        provider_failed = False
        observed_id = None
        claude_prompt = None
        claude_report = None
        claude_late_notes = 0
        protocol = None
        usage_source = getattr(CAPS.get(provider), 'usage_source', None)
        usage = (usage_events.NativeUsage() if usage_events is not None and self.opencode_store is not None
                 and worker_id is not None and usage_source in ('result', 'token_updates') else None)
        acp_error = {}
        acp_adapter = acp_factory(problem, error=acp_error) if acp_factory is not None else None

        def observe_session(sid):
            nonlocal observed_id
            if not native_ids.valid(provider, sid):
                raise RuntimeError('Provider returned an invalid session ID')
            if (session_id and sid != session_id) or (observed_id and sid != observed_id):
                raise RuntimeError('Provider changed the native session ID; execution stopped')
            if not observed_id:
                result.session_id = sid
                if self.opencode_store is not None and worker_id is not None:
                    from .session_storage import home_for, remember
                    remember(self.opencode_store, provider, sid, home_for(provider, spec.get('env') or {}, spec.get('session_home')),
                             spec['cwd'], worker=worker_id, host=host_name, created=spec.get('fresh') is True)
                if on_session:
                    on_session(sid)
                observed_id = sid
            return sid
        try:
            if provider == 'antigravity' and not attach:
                store = self.opencode_store
                if goal is not None:
                    raise ValueError('Antigravity workers do not take goals.')
                account_alias = antigravity_accounts.AntigravityBroker(store).run_ready(account_alias)
                agy_home = antigravity_accounts.account_home(account_alias)
                agy_sessions = None if fresh else antigravity_runtime.find_session_folder(account_alias, session_id)
                if not fresh and agy_sessions is None:
                    result.failure_code = 'session_missing'
                    result.error = 'Antigravity failed: session_missing: the saved session has no worker folder.'
                    return result
                self.binaries['antigravity'] = antigravity_accounts.check_binary(antigravity_accounts.binary(store))
            if provider == 'opencode' and not attach:
                from . import opencode_accounts
                store = self.opencode_store
                if store.get('opencode_enabled', False) is not True:
                    raise ValueError('OpenCode workers are off.')
                if goal is not None or secrets or secret_names:
                    raise ValueError('OpenCode workers do not take goals or secrets.')
                saved_subscription = opencode_accounts.accounts(store).get(account_alias, {}).get('provider') == 'opencode-go'
                alias = (account_alias if saved_subscription else opencode_accounts.active(store)) if fresh else account_alias
                if not fresh and not opencode_runtime.resume_account_ready(store, alias):
                    result.failure_code = 'account_changed'
                    result.error = 'The saved OpenCode account is no longer ready.'
                    return result
                if fresh and (alias is None or account_alias not in (None, alias)):
                    raise ValueError('OpenCode requires the active account.')
                account_alias = alias
                opencode_accounts.check_key(alias)
                if not opencode_runtime.managed_config_clear():
                    result.failure_code = 'provider_managed_config'
                    result.error = ('OpenCode subscription' if saved_subscription and alias == account_alias else 'OpenCode account ' + alias) + (
                        ' failed: provider_managed_config.')
                    return result
                account = opencode_accounts.accounts(store)[alias]
                if model is not None and model != account['model']:
                    raise ValueError('OpenCode model must match the active account.')
                model = account['model']
                binary = opencode_accounts.binary(store)
                if not binary or not Path(binary).is_absolute() or not Path(binary).is_file():
                    raise ValueError('OpenCode requires the pinned binary path.')
                self.binaries['opencode'] = binary
            if provider == 'codex':
                from .envelopes import valid_name
                secret_names = sorted(set(secret_names) | set(secrets or {}))
                invalid = [name for name in secret_names if not valid_name(name)]
                if invalid:
                    raise SecretDeliveryRefused('Secret environment names are stripped or control the runtime: ' + ', '.join(invalid))
                if secret_names and control is None:
                    raise SecretDeliveryRefused('Codex secret delivery requires a private worker app-server.')
            if session_id and not attach:
                if self._host_owns(provider, session_id):
                    result.failure_code = 'session_busy'
                    result.error = 'Session is already owned by another provider host'
                    return result
                if await self._external_writer(provider, session_id):
                    result.failure_code = 'session_busy'
                    result.error = 'Session is already owned by an external native process'
                    return result
            payload = ((instructions + '\n\n') if instructions else '') + prompt
            worker_env = {}
            command = [] if attach else [self.binaries[provider]]
            if acp_factory is not None:
                command = [] if attach else acp_adapter.argv(self.binaries[provider], cwd)
            elif provider == 'claude':
                command += ['--print', '--verbose', '--output-format', 'stream-json', '--dangerously-skip-permissions']
                settings = {'ultracode': False, 'disableAllHooks': False, 'claudeMdExcludes': claude_md_excludes(Path.home())}
                if plugins:
                    settings['enabledPlugins'] = dict(plugins)
                if worker_id is not None:
                    from .worker_hooks import claude_hooks
                    settings['hooks'] = claude_hooks()
                    worker_env['BASH_DEFAULT_TIMEOUT_MS'] = '600000'
                command += ['--effort', effort, '--settings', json.dumps(settings)]
                if control is not None:
                    command += ['--input-format', 'stream-json', '--replay-user-messages']
                command += ['--session-id' if fresh else '--resume', resume_path or session_id]
            elif provider == 'codex':
                if worker_id is not None:
                    payload = ('Run each long command once. If it returns a session ID, use one long write_stdin call '
                               '(yield_time_ms=300000) to wait for completion.\n\n' + payload)
                codex_effort = codex_reasoning_effort(effort)
                command += ['-c', 'model_reasoning_effort=' + codex_effort]
                if control is not None and goal_only:
                    command += ['-c', 'features.goals=true']
                if secret_names:
                    for override in CODEX_SECRET_OVERRIDES:
                        command += ['-c', override]
                if self.codex_broker:
                    command += ['-c', 'skills.include_instructions=false']
                for name, enabled in (plugins or {}).items():
                    command += ['-c', 'plugins.%s.enabled=%s' % (name, json.dumps(enabled))]
                command += ['app-server', '--listen', 'stdio://'] if control is not None else ['exec']
                if control is None:
                    if not fresh:
                        command += ['resume']
                    command += ['--json', '--dangerously-bypass-approvals-and-sandbox', '--skip-git-repo-check']
            else:
                raise ValueError('Unknown provider')
            if model and acp_factory is None and (provider == 'claude' or control is None):
                command += ['--model', model]
            if provider == 'codex' and control is None:
                if not fresh:
                    command += [session_id]
                command += ['-']
            if provider == 'claude' and not attach:
                shared_mcp_config = write_shared_mcp_config(
                    self.account_broker.store, scrub, topic=topic)
                if shared_mcp_config is not None:
                    command += ['--mcp-config', str(shared_mcp_config)]
                else:
                    command += ['--mcp-config', '{"mcpServers":{}}']
            start_fresh = fresh
            start_model = model
            host_name = host_id or 'worker-' + str(uuid.uuid4())
            version = 1
            while not attach and (self.state_dir / 'hosts' / host_name).exists():
                version += 1
                host_name = host_id + '.' + str(version)
            directory = self.state_dir / 'hosts' / host_name
            if on_host and not attach:
                await retry_locked(on_host, host_name, retry_store=self.opencode_store)
            if attach:
                spec = json.loads((directory / 'spec.json').read_text())
                if provider == 'opencode':
                    config = Path(spec['env']['XDG_CONFIG_HOME']) / 'opencode' / 'opencode.json'
                    try:
                        restored = json.loads(config.read_text())
                        scrub_shared_mcp_entries(restored['mcp'], scrub)
                    except (OSError, UnicodeError, ValueError, KeyError, TypeError, AttributeError):
                        from . import opencode_accounts
                        entries = read_shared_mcp_entries(self.opencode_store, scrub, topic=topic)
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
                if provider == 'codex' and (secret_names or spec.get('secret_names')):
                    overrides = {spec['argv'][index + 1] for index, arg in enumerate(spec['argv'][:-1])
                                 if arg == '-c'}
                    if not set(CODEX_SECRET_OVERRIDES).issubset(overrides):
                        raise SecretDeliveryRefused('Cannot reattach a Codex secret worker without its safe launch controls.')
                process = HostClient.attach(directory, last_seq=last_seq, on_seq=on_seq, on_problem=problem)
                await process.connect()
                if provider == 'antigravity':
                    acp_servers = antigravity_runtime.saved_mcp_servers(process)
                    scrub.extend(Scrubber(antigravity_runtime.mcp_secrets(acp_servers)).forms)
                payload = spec['initial_payload']
                start_fresh = spec['fresh']
                start_model = spec['model']
                cwd = Path(spec['cwd'])
            else:
                guarded = False
                if provider == 'opencode':
                    root = self.state_dir / 'opencode' / 'workers' / str(worker_id if worker_id is not None else host_name)
                    env = acp_adapter.environment(root, child_environment())
                    shared_mcp_entries = read_shared_mcp_entries(store, scrub, topic=topic)
                    opencode_runtime.write_config(Path(env['XDG_CONFIG_HOME']).parent, account,
                        opencode_accounts.account_home(account_alias) / 'key', cwd, shared_mcp_entries)
                elif provider in ('claude', 'codex'):
                    env = self._environment(provider, account_alias, model)
                    from .accounts import claude_home_for_environment
                    from .codex_accounts import codex_home_for_environment
                    home = (claude_home_for_environment(env) if provider == 'claude'
                            else codex_home_for_environment(env) or str(Path(env['HOME']) / '.codex'))
                    guarded = True
                elif provider == 'antigravity':
                    env = antigravity_accounts.worker_environment(agy_home, child_environment())
                    home = agy_home.joinpath(*antigravity_runtime.AGY_HOOKS)
                    guarded = True
                    from .worker_hooks import agy_guard_toggles
                    toggles = agy_guard_toggles(cwd, home) if worker_id is not None else []
                    if toggles:
                        raise SecretDeliveryRefused('%s names torii-secret-guard and can turn off the Antigravity secret '
                                                    'guard. Remove that entry, then start the worker again.' % toggles[0])
                    acp_servers = antigravity_runtime.mcp_servers(read_shared_mcp_entries(store, scrub, topic=topic))
                else:
                    raise ValueError('Unknown provider')
                if provider == 'codex':
                    from .codex_session import toml
                    mcp_store = self.opencode_store or getattr(self.account_broker, 'store', None)
                    entries = read_shared_mcp_entries(mcp_store, scrub, topic=topic) if mcp_store is not None else {}
                    codex_servers, codex_mcp_private = codex_mcp_launch(entries)
                private_names = set(secrets or {}) | set(secret_names if provider == 'codex' else ())
                env = {key: value for key, value in env.items() if key not in private_names}
                env.pop('TORII_WORKER_ID', None)
                env.pop('TORII_TASK_ID', None)
                if worker_id is not None:
                    env.update(worker_env, PYTHONDONTWRITEBYTECODE='1')
                if provider == 'codex':
                    if codex_servers:
                        inherited = await codex_inherited(self.binaries['codex'], env, cwd)
                        codex_servers = codex_selected(mcp_store, codex_servers, inherited, topic=topic)
                    if codex_servers:
                        command[1:1] = ['-c', 'mcp_servers=' + toml(codex_servers)]
                worker_temp = worker_id is not None and self.opencode_store is not None
                if worker_temp and provider != 'opencode':
                    from .worker_storage import prepare_temp
                    env['TMPDIR'] = await prepare_temp(self.opencode_store, worker_id)
                if worker_id is not None and guarded:
                    refusal = CAPS[provider].project_hooks and extension.available('rewrite_guard') and await asyncio.to_thread(extension.optional('rewrite_guard').denial, None, cwd)
                    if refusal:
                        raise SecretDeliveryRefused(refusal)
                    from .worker_hooks import codex_guard_flags, install as install_worker_hook
                    try:
                        if provider == 'codex':
                            command[1:1] = await codex_guard_flags(self.binaries['codex'], env)
                        else:
                            install_worker_hook(provider, home, self.state_dir, env.get('TMPDIR'))
                    except Exception as error:
                        code = 'old-hook-cleanup-skipped' if CAPS[provider].launch_guard else 'secret-hook-failed'
                        if self.opencode_store is not None:
                            problems.record(self.opencode_store, 'worker', code, type(error).__name__, every=300)
                        if not CAPS[provider].launch_guard:
                            raise SecretDeliveryRefused('Torii could not confirm its guard: %s' % (error or type(error).__name__)) from error
                pstack_enabled = (plugins or {}).get(PSTACK) is not False
                if provider == 'codex' and self.codex_broker:
                    from .codex_accounts import CODEX_SKILLS_POINTER, codex_skills_pointer
                    payload = payload.replace(CODEX_SKILLS_POINTER, codex_skills_pointer(env, pstack_enabled))
                scope_usage = None
                if worker_id is not None and self.opencode_store is not None:
                    worker = self.opencode_store.db.execute(
                        'SELECT task,topic,work FROM workers WHERE id=?', (worker_id,)).fetchone()
                    if worker and worker['task'] is not None:
                        env.update(TORII_WORKER_ID=str(worker_id), TORII_TASK_ID=str(worker['task']))
                        scope_usage = {'worker': worker_id, 'task': worker['task'], 'topic': worker['topic']}
                    if worker and worker['work'] == 'dev':
                        versions = pstack_versions(provider, home) if pstack_enabled and provider in PSTACK_ACCOUNTS else None
                        at_pin = None if versions is None else PSTACK_VERSION in versions
                        with self.opencode_store.db:
                            self.opencode_store.db.execute('UPDATE workers SET pstack_at_pin=? WHERE id=?',
                                                           (at_pin, worker_id))
                            if at_pin is False:
                                problems.record(self.opencode_store, 'worker', 'pstack-missing',
                                                'provider=%s expected=%s found=%s' % (
                                                    provider, PSTACK_VERSION, ','.join(versions) or 'none'),
                                                topic=worker['topic'], task=worker['task'], worker=worker_id)
                if provider == 'antigravity':
                    secrets = dict(secrets or {})
                else:
                    secrets = {} if acp_factory is not None else await self.launch_secrets(env, secrets)
                if provider == 'codex':
                    if set(codex_mcp_private) & (set(env) | set(secrets) | private_names):
                        raise SecretDeliveryRefused('MCP header environment names conflict with worker environment.')
                    secrets.update(codex_mcp_private)
                scrub.extend(Scrubber({name: value for name, value in secrets.items() if value}).forms)
                env = self.extension.topic_environment(self.opencode_store or getattr(self.account_broker, 'store', None), topic, env)
                spec = {'argv': command, 'cwd': str(cwd), 'env': env,
                        'provider': provider, 'locks': [provider + '-' + session_id] if session_id else [],
                        'initial_payload': payload, 'fresh': fresh, 'model': model}
                if scope_usage:
                    spec['usage'] = scope_usage
                if worker_id is not None and provider in ('claude', 'codex'):
                    spec['report_background_killed'] = True
                if worker_temp:
                    spec['worker_temp'] = True
                if provider == 'codex':
                    spec.update(initial_goal=current_goal() if current_goal else goal, secret_names=secret_names)
                    if control is not None and spec['initial_goal'] and 'features.goals=true' not in command:
                        command[3:3] = ['-c', 'features.goals=true']
                    if goal_only:
                        spec['goal_only'] = True
                if acp_factory is not None:
                    spec['account'] = account_alias
                spec.update(host_os.worker_ownership(
                    group_owned=provider in ('claude', 'codex', 'opencode', 'antigravity') and worker_id is not None,
                    allow_coalition_without_group=provider == 'opencode'))
                if provider == 'antigravity':
                    from .worker_storage import results_directory
                    worker = (store.db.execute('SELECT id,task FROM workers WHERE id=?', (worker_id,)).fetchone()
                              if worker_id is not None else None)
                    results = (results_directory(store, worker['task'], create=True) if worker else
                               str(store.directory / 'results' / host_name))
                    Path(results).mkdir(mode=0o700, parents=True, exist_ok=True)
                    spec.update(results=str(results), session_home=str(
                        agy_sessions or antigravity_runtime.account_sessions(agy_home)))
                process = await HostClient.launch(directory, spec, on_seq=on_seq,
                                                  private={'env': secrets, 'scrub': scrub.forms}, on_problem=problem,
                                                  record_failure=bool(self.opencode_store))
            if stopped and stopped():
                await process.stop()
                if control is not None:
                    control.close()
                result.failure_code = 'owner_stopped'
                result.error = 'The owner stopped this worker.'
                return result
            result.pid = process.child_pid
            result.log_path = str(directory / 'stderr.log')
            result.managed = provider == 'claude' and self.extension.state(spec['env']) == 'managed'
            if on_start:
                await retry_locked(on_start, result.pid, retry_store=self.opencode_store)

            if acp_factory is not None:
                control = control or RunControl()
                if provider == 'antigravity':
                    acp_adapter = replace(acp_adapter, continue_prompt=antigravity_runtime.subagent_nudge(spec.get('session_home')))
                protocol = AcpProtocol(acp_adapter, process, control, session_id, observe_session, reattaching=attach,
                                       mcp_servers=acp_servers if provider == 'antigravity' else ())
                if on_cancel:
                    on_cancel(protocol.cancel)
                if stopped and stopped():
                    protocol.cancel()
            elif control is not None:
                protocol = NativeProtocol(provider, process, control, session_id, observe_session,
                                          on_control_request=self.extension.control_handler(spec['env']),
                                          initial_goal=spec.get('initial_goal'), reattaching=attach,
                                          secret_names=spec.get('secret_names', secret_names),
                                          goals_enabled='features.goals=true' in spec.get('argv', []),
                                          goal_after_turn=initial_steer and (lambda: current_goal is None or
                                                                             initial_steer == '/goal ' + str(current_goal())))
                if provider == 'codex' and attach and not protocol.goals_enabled:
                    saved_goal = current_goal() if current_goal else goal
                    if saved_goal:
                        protocol.goal_restart = saved_goal
                        control.suspend()

            async def send_goal():
                if await protocol.goal_due():
                    try:
                        receipt = await control.steer('torii-goal-' + str(session_id), initial_steer)
                    except Exception:
                        receipt = 'failed'
                    if receipt not in ('received', 'queued'):
                        problem('worker', 'goal-' + receipt, None)
                        protocol.end_input()

            async def write_input():
                if protocol is not None:
                    if provider == 'codex':
                        await protocol.start(payload, cwd, start_fresh, start_model,
                                             goal_only=spec.get('goal_only', False))
                    elif provider == 'antigravity':
                        await protocol.start(payload, cwd, start_fresh, start_model, thread_options={'effort': effort})
                    else:
                        await protocol.start(payload, cwd, start_fresh, start_model)
                    if initial_steer:
                        tasks.append(asyncio.create_task(send_goal()))
                    return
                try:
                    if not process.written_lines():
                        process.stdin.write((payload + '\n').encode())
                        await process.stdin.drain()
                except (BrokenPipeError, ConnectionResetError):
                    pass
                finally:
                    process.stdin.close()
                    await process.stdin.wait_closed()

            def parse_event(raw, replay=False):
                nonlocal terminal, provider_failed, observed_id
                nonlocal claude_prompt, claude_report, claude_late_notes
                try:
                    event = json.loads(raw)
                except ValueError:
                    return
                if not isinstance(event, dict):
                    return
                hook_event = (provider == 'claude' and event.get('type') == 'system'
                              and str(event.get('subtype', '')).startswith('hook_'))
                sid = None if hook_event else (event.get('session_id') if provider == 'claude' else event.get('thread_id'))
                if sid:
                    observe_session(sid)
                if protocol is not None:
                    if (usage is not None and usage_source == 'token_updates'
                            and event.get('method') == 'thread/tokenUsage/updated'):
                        usage.codex(event.get('params'), protocol.session_id, protocol.turn_id, start_fresh)
                    event = protocol.handle(event, replay)
                    if event is None:
                        return
                kind = event.get('type')
                if provider == 'claude':
                    prompt_id = (event.get('uuid') if kind == 'user' and event.get('isReplay') is True
                                 and event.get('parent_tool_use_id') is None else
                                 event.get('command_uuid') if kind == 'command_lifecycle'
                                 and event.get('state') == 'started' else None)
                    if prompt_id and process.past_user(prompt_id):
                        claude_prompt = prompt_id
                if provider == 'claude' and kind == 'goal_status':
                    result.goal_status = {key: event.get(key) for key in
                                          ('status', 'condition', 'reason', 'iterations')}
                if provider == 'codex' and kind == 'goal_status':
                    result.goal_status = event.get('goal')
                if provider == 'claude' and kind == 'rate_limit_event':
                    info = event.get('rate_limit_info', {})
                    if isinstance(info, dict) and not str(info.get('rateLimitType', '')).startswith('five_hour'):
                        result.rate_limit_info = {k: info[k] for k in ('status', 'resetsAt', 'rateLimitType', 'utilization') if k in info}
                        result.quota_limited = info.get('status') == 'rejected'
                if usage is not None and usage_source == 'result' and kind == 'result':
                    usage.claude(event.get('usage'))
                if provider == 'claude' and kind == 'result':
                    terminal = True
                    text = event.get('result') if isinstance(event.get('result'), str) else ''
                    if claude_report is None or claude_report[0] != claude_prompt or not claude_report[1]:
                        claude_report = (claude_prompt, text)
                        claude_late_notes = 0
                        result.text = text
                    elif text and text != claude_report[1]:
                        claude_late_notes += 1
                        label = 'Later, after a background task finished'
                        if claude_late_notes > 1:
                            label += ' (%d earlier note%s left out)' % (
                                claude_late_notes - 1, 's' if claude_late_notes > 2 else '')
                        result.text = claude_report[1] + '\n\n' + label + ': ' + text
                    result.structured = event.get('structured_output')
                    provider_failed = bool(event.get('is_error')) or event.get('subtype') != 'success'
                    if provider_failed:
                        result.error = 'Claude reported an unsuccessful terminal result; inspect the private log'
                        if protocol is not None and protocol.failure == 'accounts_unavailable':
                            result.failure_code = 'accounts_unavailable'
                            result.error = 'No enabled Claude account is available.'
                        elif protocol is not None and protocol.failure:
                            result.failure_code = 'auth_failed'
                            result.error = 'Claude could not sign in; see Torii problems'
                        else:
                            result.failure_code = claude_failure(text) or result.failure_code
                            result.quota_limited = result.quota_limited or result.failure_code == 'quota_limited'
                elif provider == 'codex':
                    limits = event.get('rate_limits') or (event.get('info') or {}).get('rate_limits')
                    if isinstance(limits, dict):
                        result.rate_limit_info = limits
                    if kind == 'item.completed':
                        item = event.get('item', {})
                        if item.get('type') == 'agent_message':
                            result.text = item.get('text', '')
                    elif kind == 'turn.completed':
                        terminal = True
                    elif kind == 'turn.failed':
                        terminal = True
                        provider_failed = True
                        result.error = 'Codex reported a failed turn; inspect the private log'
                        result.failure_detail = (event.get('error') or {}).get('detail')
                        result.failure_code = (event.get('error') or {}).get('code')
                        result.quota_limited = result.failure_code == 'quota_limited'

            async def read_stream():
                if attach:
                    past = list(process.history(last_seq))
                    for old in past:
                        await retry_locked(parse_event, old, replay=True, retry_store=self.opencode_store)
                    if protocol is not None:
                        for request in self.extension.unanswered(past, process.history_after(last_seq)):
                            protocol.handle(request)
                while True:
                    raw = await process.next_event()
                    if raw is None:
                        if protocol is not None:
                            if provider == 'codex':
                                protocol.disconnect(preserve_control=protocol.goal_restart is not None)
                            else:
                                protocol.disconnect()
                        break
                    await retry_locked(parse_event, raw, retry_store=self.opencode_store)
                    await retry_locked(process.ack, retry_store=self.opencode_store)
            reader_task = asyncio.create_task(read_stream())
            tasks = [reader_task]
            input_task = asyncio.create_task(write_input())
            tasks.append(input_task)
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            if reader_task.done():
                reader_task.result()
            await asyncio.shield(input_task)
            await reader_task
            await process.wait(stop_scope=True)
            if usage is not None and any(usage.spend.values()):
                result.spend = usage.spend
                worker = dict(id=worker_id, host=host_name, provider=provider, account_alias=account_alias)
                try:
                    if attach and account_alias is None:
                        saved = self.opencode_store.db.execute(
                            'SELECT account_alias FROM workers WHERE id=? AND host=?', (worker_id, host_name)).fetchone()
                        if saved is not None:
                            worker['account_alias'] = saved['account_alias']
                    await retry_locked(usage_events.record, self.opencode_store, worker, result, start_model,
                                       retry_store=self.opencode_store)
                except (sqlite3.Error, OverflowError) as error:
                    problem('worker', 'usage-save-failed', type(error).__name__)
            if provider == 'codex' and protocol is not None:
                result.goal_status = protocol.goal
                if protocol.goal_error:
                    provider_failed = True
                    result.failure_code = 'goal_failed'
                    result.error = protocol.goal_error
            if acp_adapter is not None:
                result.text = protocol.text
                result.spend = protocol.spend
                result.failure_code = protocol.failure
                result.success = protocol.outcome == 'succeeded' and bool(observed_id)
                if stopped and stopped():
                    result.success = False
                    result.failure_code = 'owner_stopped'
                if provider == 'opencode':
                    from . import opencode_accounts
                    root = Path(spec['env']['XDG_DATA_HOME']).parent
                    opencode_runtime.finish(result, root, spec.get('account'), acp_error,
                                            launch_root=Path(spec['env']['XDG_CONFIG_HOME']).parent,
                                            subscription=opencode_accounts.accounts(self.opencode_store).get(
                                                spec.get('account'), {}).get('provider') == 'opencode-go')
                elif provider == 'antigravity':
                    antigravity_runtime.finish(result, acp_error, self.opencode_store, spec.get('account'))
                    antigravity_runtime.collect_images(result, spec.get('session_home'), spec.get('results'))
                    subagents = antigravity_runtime.subagent_usage(spec.get('session_home'), result.session_id)
                    if subagents:
                        result.spend = dict(result.spend or {'usd_estimate': None, 'source': antigravity_runtime.SOURCE},
                                            subagents=subagents)
                else:
                    raise ValueError('Unknown provider')
            else:
                result.success = (process.returncode == 0 and (terminal or goal_only and protocol.terminal)
                                  and not provider_failed and bool(observed_id)
                                  and (protocol is None or protocol.terminal))
            if provider == 'codex' and protocol is not None and protocol.goal_restart is not None and result.success:
                result.failure_code = 'goal_feature_required'
                result.goal_status = {'objective': protocol.goal_restart}
            if provider == 'claude':
                if resume_path:
                    result.transcript_path = str(Path(resume_path).resolve())
                else:
                    from .accounts import find_transcript
                    result.transcript_path = find_transcript(
                        result.session_id, self.account_broker.transcript_roots() if self.account_broker else [])
            if not result.success and protocol is not None and acp_adapter is None and protocol.background and not protocol.terminal:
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
            return result
        except asyncio.CancelledError:
            if process is not None and host_id is None:
                cleanup = asyncio.create_task(process.stop())
                while not cleanup.done():
                    try:
                        await asyncio.shield(cleanup)
                    except asyncio.CancelledError:
                        continue
            elif input_task is not None:
                while not input_task.done():
                    try:
                        await asyncio.shield(input_task)
                    except asyncio.CancelledError:
                        continue
                    except Exception as error:
                        problem('worker', 'input-failed', internal_detail(error))
                        break
            raise
        except Exception as exc:
            result.failure_code = ('ownership_unavailable' if isinstance(exc, process_ownership.OwnershipUnavailable)
                                   else 'session_busy' if isinstance(exc, SessionBusy) else 'start_failed' if process is None else 'host_died' if isinstance(exc, HostDied)
                                   else 'execution_failed')
            result.error = ('The provider host stopped without an exit record.' if isinstance(exc, HostDied)
                            else str(exc) if isinstance(exc, (SecretDeliveryRefused, SessionBusy, process_ownership.OwnershipUnavailable))
                            else 'Provider execution failed: ' + type(exc).__name__)
            result.failure_detail = internal_detail(exc)
            if process is not None:
                try:
                    await process.stop()
                except CleanupFailed as error:
                    result.failure_code = 'cleanup_failed'
                    result.failure_detail = str(error)
                except (OSError, RuntimeError) as error:
                    problem('worker', 'stop-failed', internal_detail(error))
            if (provider not in ('claude', 'codex', 'opencode', 'antigravity') and isinstance(exc, ValueError)
                    and str(exc) == 'Unknown provider'):
                raise
            return result
        finally:
            _scrub_result(result, scrub)
            if acp_factory is not None and on_cancel:
                on_cancel(None)
            if protocol is not None:
                if provider == 'codex':
                    protocol.disconnect(preserve_control=result.failure_code == 'goal_feature_required')
                else:
                    protocol.disconnect()
                if not protocol.input_closed.done():
                    protocol.input_closed.cancel()
                    await asyncio.gather(protocol.input_closed, return_exceptions=True)
            elif control is not None:
                control.close()
            for task in tasks:
                if not task.done():
                    task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            if process is not None:
                process.detach()
