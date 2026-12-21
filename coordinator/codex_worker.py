"""Codex worker launches and results for ProviderRunner."""
import json
from pathlib import Path
from typing import Any

from . import adapters, providers, shared_mcp
from .native_protocol import SecretDeliveryRefused


@adapters.register
class CodexWorker(adapters.WorkerAdapter):
    name = 'codex'

    def __init__(self, runner, run):
        super().__init__(runner, run)
        self.servers: Any = None
        self.mcp_private: Any = None
        self.mcp_store: Any = None
        self.unscrubbed_secrets: set = set()

    @classmethod
    def account_environment(cls, runner, account_alias, model, base):
        if runner.codex_broker and account_alias:
            return runner.codex_broker.environment(account_alias)
        return base()

    @classmethod
    def default_model(cls, runner, model):
        if model is None and runner.codex_model is not None:
            return runner.codex_model()
        return model

    @classmethod
    def fresh_session(cls, session_id):
        if session_id:
            raise ValueError('Codex assigns fresh session IDs')
        return session_id

    def prepare(self):
        from .envelopes import valid_name
        run = self.run
        secret_names = sorted(set(run.secret_names) | set(run.secrets or {}))
        invalid = [name for name in secret_names if not valid_name(name)]
        if invalid:
            raise SecretDeliveryRefused('Secret environment names are stripped or control the runtime: '
                                        + ', '.join(invalid))
        if secret_names and run.control is None:
            raise SecretDeliveryRefused('Codex secret delivery requires a private worker app-server.')
        return adapters.Ready(run.account_alias, run.model, secret_names)

    def command(self):
        run, request, control = self.run, self.run.request, self.run.control
        command = [] if request.attach else [self.runner.binaries[self.name]]
        command += ['-c', 'model_reasoning_effort=' + request.effort]
        if control is not None and request.goal_only:
            command += ['-c', 'features.goals=true']
        if run.secret_names:
            for override in providers.CODEX_SECRET_OVERRIDES:
                command += ['-c', override]
        if self.runner.codex_broker:
            command += ['-c', 'skills.include_instructions=false']
        for name, enabled in (request.plugins or {}).items():
            command += ['-c', 'plugins.%s.enabled=%s' % (name, json.dumps(enabled))]
        command += ['app-server', '--listen', 'stdio://'] if control is not None else ['exec']
        if control is None:
            if not request.fresh:
                command += ['resume']
            command += ['--json', '--dangerously-bypass-approvals-and-sandbox', '--skip-git-repo-check']
            if run.model:
                command += ['--model', run.model]
            if not request.fresh:
                command += [run.session_id]
            command += ['-']
        return command

    async def environment(self):
        from . import codex_accounts
        run, runner = self.run, self.runner
        env = runner._environment(self.name, run.account_alias, run.model)
        home = codex_accounts.codex_home_for_environment(env) or str(Path(env['HOME']) / '.codex')
        self.mcp_store = runner.opencode_store or getattr(runner.account_broker, 'store', None)
        entries = run.shared_mcp_entries(self.mcp_store) if self.mcp_store is not None else {}
        self.servers, self.mcp_private = shared_mcp.codex_launch(entries)
        self.unscrubbed_secrets = {
            key for server in self.servers.values()
            for header, key in server['env_http_headers'].items()
            if shared_mcp.context_header(server['url'], header)}
        return adapters.LaunchEnv(env, home=home, guarded=True, private_names=set(run.secret_names))

    async def configure(self, env):
        from .codex_session import toml
        run = self.run
        if self.servers:
            inherited = await providers.codex_inherited(self.runner.binaries[self.name], env, run.cwd)
            self.servers = shared_mcp.codex_selected(self.mcp_store, self.servers, inherited, topic=run.request.topic)
        if self.servers:
            run.command[1:1] = ['-c', 'mcp_servers=' + toml(self.servers)]

    async def install_guard(self, env, home):
        from . import worker_hooks
        self.run.command[1:1] = await worker_hooks.codex_guard_flags(self.runner.binaries[self.name], env)

    def payload(self, payload, env, pstack_enabled):
        if self.run.request.worker_id is not None:
            payload = ('Run each long command once. If it returns a session ID, use one long write_stdin call '
                       '(yield_time_ms=300000) to wait for completion.\n\n' + payload)
        if self.runner.codex_broker:
            from . import codex_accounts
            payload = payload.replace(codex_accounts.CODEX_SKILLS_POINTER,
                                      codex_accounts.codex_skills_pointer(env, pstack_enabled))
        return payload

    async def secrets(self, env):
        run = self.run
        secrets = await super().secrets(env)
        private_names = set(run.secrets or {}) | set(run.secret_names)
        if set(self.mcp_private) & (set(env) | set(secrets) | private_names):
            raise SecretDeliveryRefused('MCP header environment names conflict with worker environment.')
        secrets.update(self.mcp_private)
        return secrets

    def spec_fields(self):
        run, request = self.run, self.run.request
        fields = dict(initial_goal=request.current_goal() if request.current_goal else request.goal,
                      secret_names=run.secret_names)
        if run.control is not None and fields['initial_goal'] and 'features.goals=true' not in run.command:
            run.command[3:3] = ['-c', 'features.goals=true']
        if request.goal_only:
            fields['goal_only'] = True
        return fields

    def reattach(self, spec):
        if self.run.secret_names or spec.get('secret_names'):
            overrides = {spec['argv'][index + 1] for index, arg in enumerate(spec['argv'][:-1]) if arg == '-c'}
            if not set(providers.CODEX_SECRET_OVERRIDES).issubset(overrides):
                raise SecretDeliveryRefused('Cannot reattach a Codex secret worker without its safe launch controls.')

    def protocol_ready(self, protocol):
        request = self.run.request
        if request.attach and not protocol.goals_enabled:
            saved_goal = request.current_goal() if request.current_goal else request.goal
            if saved_goal:
                protocol.goal_restart = saved_goal
                self.run.control.suspend()

    def start_options(self, spec):
        return {'goal_only': spec.get('goal_only', False)}

    def event(self, event):
        run, result, kind = self.run, self.run.result, event.get('type')
        if kind == 'goal_status':
            result.goal_status = event.get('goal')
        limits = event.get('rate_limits') or (event.get('info') or {}).get('rate_limits')
        if isinstance(limits, dict):
            result.rate_limit_info = limits
        if kind == 'item.completed':
            item = event.get('item', {})
            if item.get('type') == 'agent_message':
                result.text = item.get('text', '')
        elif kind == 'turn.completed':
            run.terminal = True
        elif kind == 'turn.failed':
            run.terminal = True
            run.provider_failed = True
            result.error = 'Codex reported a failed turn; inspect the private log'
            result.failure_detail = (event.get('error') or {}).get('detail')
            result.failure_code = (event.get('error') or {}).get('code')
            result.quota_limited = result.failure_code == 'quota_limited'

    def disconnect(self, protocol, final):
        if final:
            protocol.disconnect(preserve_control=self.run.result.failure_code == 'goal_feature_required')
        else:
            protocol.disconnect(preserve_control=protocol.goal_restart is not None)

    def settle(self):
        run, protocol = self.run, self.run.protocol
        if protocol is not None:
            run.result.goal_status = protocol.goal
            if protocol.goal_error:
                run.provider_failed = True
                run.result.failure_code = 'goal_failed'
                run.result.error = protocol.goal_error

    def finish(self):
        run, protocol = self.run, self.run.protocol
        if protocol is not None and protocol.goal_restart is not None and run.result.success:
            run.result.failure_code = 'goal_feature_required'
            run.result.goal_status = {'objective': protocol.goal_restart}
