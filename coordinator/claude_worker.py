"""Claude worker launches and results for ProviderRunner."""
import json
from pathlib import Path
from typing import Optional
import uuid

from . import adapters, claude_settings, failures, shared_mcp


@adapters.register
class ClaudeWorker(adapters.WorkerAdapter):
    name = 'claude'

    def __init__(self, runner, run):
        super().__init__(runner, run)
        self.prompt: Optional[str] = None
        self.report: Optional[tuple] = None
        self.late_notes: int = 0

    @classmethod
    def account_environment(cls, runner, account_alias, model, base):
        if not runner.account_broker or not account_alias:
            raise ValueError('Claude launch requires an account broker assignment')
        return runner.extension.environment(runner.account_broker.environment(account_alias), account_alias, model)

    @classmethod
    def fresh_session(cls, session_id):
        return session_id or str(uuid.uuid4())

    def command(self):
        run, request = self.run, self.run.request
        command = [] if request.attach else [self.runner.binaries[self.name]]
        command += ['--print', '--verbose', '--output-format', 'stream-json', '--dangerously-skip-permissions']
        settings = {'ultracode': False, 'disableAllHooks': False,
                    'claudeMdExcludes': claude_settings.claude_md_excludes(Path.home())}
        if request.plugins:
            settings['enabledPlugins'] = dict(request.plugins)
        if request.worker_id is not None:
            from . import worker_hooks
            settings['hooks'] = worker_hooks.claude_hooks()
        command += ['--effort', request.effort, '--settings', json.dumps(settings)]
        if run.control is not None:
            command += ['--input-format', 'stream-json', '--replay-user-messages']
        command += ['--session-id' if request.fresh else '--resume', request.resume_path or run.session_id]
        if run.model:
            command += ['--model', run.model]
        if not request.attach:
            config = shared_mcp.write_config(self.runner.account_broker.store, run.scrub,
                                             topic=request.topic, task=request.task)
            command += ['--mcp-config', str(config) if config is not None else '{"mcpServers":{}}']
        return command

    async def environment(self):
        from . import accounts
        run = self.run
        env = self.runner._environment(self.name, run.account_alias, run.model)
        worker_env = {'BASH_DEFAULT_TIMEOUT_MS': '600000'} if run.request.worker_id is not None else {}
        return adapters.LaunchEnv(env, home=accounts.claude_home_for_environment(env), guarded=True,
                                  worker_env=worker_env)

    def managed(self, spec):
        return self.runner.extension.state(spec['env']) == 'managed'

    def event_session_id(self, event):
        hook = event.get('type') == 'system' and str(event.get('subtype', '')).startswith('hook_')
        return None if hook else event.get('session_id')

    def event(self, event):
        run, result, kind = self.run, self.run.result, event.get('type')
        prompt_id = (event.get('uuid') if kind == 'user' and event.get('isReplay') is True
                     and event.get('parent_tool_use_id') is None else
                     event.get('command_uuid') if kind == 'command_lifecycle'
                     and event.get('state') == 'started' else None)
        if prompt_id and run.process.past_user(prompt_id):
            self.prompt = prompt_id
        if kind == 'goal_status':
            result.goal_status = {key: event.get(key) for key in ('status', 'condition', 'reason', 'iterations')}
        if kind == 'rate_limit_event':
            info = event.get('rate_limit_info', {})
            if isinstance(info, dict) and not str(info.get('rateLimitType', '')).startswith('five_hour'):
                result.rate_limit_info = {k: info[k] for k in ('status', 'resetsAt', 'rateLimitType', 'utilization')
                                          if k in info}
                result.quota_limited = info.get('status') == 'rejected'
        if run.usage is not None and run.usage_source == 'result' and kind == 'result':
            run.usage.claude(event.get('usage'))
        if kind == 'result':
            self._terminal(event)

    def _terminal(self, event):
        run, result = self.run, self.run.result
        run.terminal = True
        text = event.get('result') if isinstance(event.get('result'), str) else ''
        if self.report is None or self.report[0] != self.prompt or not self.report[1]:
            self.report = (self.prompt, text)
            self.late_notes = 0
            result.text = text
        elif text and text != self.report[1]:
            self.late_notes += 1
            label = 'Later, after a background task finished'
            if self.late_notes > 1:
                label += ' (%d earlier note%s left out)' % (self.late_notes - 1, 's' if self.late_notes > 2 else '')
            result.text = self.report[1] + '\n\n' + label + ': ' + text
        result.structured = event.get('structured_output')
        run.provider_failed = bool(event.get('is_error')) or event.get('subtype') != 'success'
        if not run.provider_failed:
            return
        result.error = 'Claude reported an unsuccessful terminal result; inspect the private log'
        protocol = run.protocol
        if protocol is not None and protocol.failure == 'accounts_unavailable':
            result.failure_code = 'accounts_unavailable'
            result.error = 'No enabled Claude account is available.'
        elif protocol is not None and protocol.failure:
            result.failure_code = 'auth_failed'
            result.error = 'Claude could not sign in; see Torii problems'
        else:
            result.failure_code = failures.claude_failure(text) or result.failure_code
            result.quota_limited = result.quota_limited or result.failure_code == 'quota_limited'

    def finish(self):
        from . import accounts
        run, broker = self.run, self.runner.account_broker
        if run.request.resume_path:
            run.result.transcript_path = str(Path(run.request.resume_path).resolve())
        else:
            run.result.transcript_path = accounts.find_transcript(
                run.result.session_id, broker.transcript_roots() if broker else [])
