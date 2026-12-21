"""A persistent Antigravity chat agent with Torii tools on agy's ACP server.

The chat agent runs like an Antigravity worker: the official
`agy acp --dangerously-skip-permissions` in the account home. Torii's rules go in as the
session's system prompt. The Torii MCP server and the chat's MCP servers go in as ACP mcpServers.
"""

import asyncio
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import re
import time
import uuid

from . import memory, antigravity_accounts, antigravity_runtime, native_ids, parent_replies, parent_state, parent_streams, problems, reactions, stream_stops
from .acp_protocol import AcpProtocol
from .claude_settings import PSTACK, plugin_switches, pstack_skills
from .native_protocol import RunControl
from .opencode_parent import AcpParentSession, mcp_servers as torii_servers, ready_path, wait_mcp_ready
from .policy import chat_policy
from .providers import ProviderRunner, RunResult, child_environment
from .session import AccountsUnavailable, message_row_groups
from .shared_mcp import read_entries
from .scrub import Scrubber


ROW = re.compile(r'\bmessage=(\d+) kind=')
TOOL = re.compile(r'Run mcp_torii_([A-Za-z0-9_]+)\Z')
QUOTA_FAILURES = ('quota_limited', 'refusal')
SIGNED_OUT = ('login_required', 'auth_failed')
CAPACITY_RETRY_DELAYS = (15, 30, 60)


def account(store, key, model):
    """The account for this chat's Antigravity agent, or None. A saved session stays on its own account."""
    broker = antigravity_accounts.AntigravityBroker(store)
    saved = (store.get(key + '_antigravity') or {}).get('account')
    if saved and broker.usable(saved) and model in antigravity_accounts.offered(store, saved):
        return saved
    return broker.select(model=model)


def out(store, key):
    """Whether no Antigravity account can run this chat's picked model now."""
    return account(store, key, parent_state.effective_agent(store, key, 'antigravity')['model']) is None


def unavailable(store, key):
    broker = antigravity_accounts.AntigravityBroker(store)
    return AccountsUnavailable(broker.earliest_reset(), provider='antigravity',
                               alias=(store.get(key + '_antigravity') or {}).get('account') or broker.active())


def pick_problem(store):
    """Why chats cannot pick Antigravity, or None."""
    if not any(antigravity_accounts.AntigravityBroker(store).signed_in(alias) for alias in antigravity_accounts.accounts(store)):
        return 'No Antigravity account is signed in. Add one with antigravity.account first.'
    return None


def journal_rows(lines, retry=None):
    """The message rows whose envelopes went out in a journaled prompt."""
    rows = set()
    for line in lines:
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if isinstance(event, dict) and event.get('method') == 'session/prompt':
            for part in (event.get('params') or {}).get('prompt') or []:
                if isinstance(part, dict) and isinstance(part.get('text'), str):
                    sent = {int(row) for row in ROW.findall(part['text'])}
                    if retry and event['id'] <= retry['turn']:
                        sent.difference_update(retry['rows'])
                    rows.update(sent)
    return rows


def journal_receipts(path, rows):
    """The rows a host journal shows as written to the agent. Torii does not open agy's own files."""
    from .host import HostClient
    return set(rows) & journal_rows(HostClient(Path(path).parent).written_lines())


def creation(process):
    """The journaled session/new or session/resume request, or None."""
    for line in process.written_lines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if isinstance(event, dict) and event.get('method') in ('session/new', 'session/resume'):
            return event
    return None


def fingerprint(store, root, alias, model, effort, binary, prompt, servers):
    from .mcp import tools_hash
    stable = json.loads(json.dumps(servers))
    for server in stable:
        for item in server.get('env', []):
            if item.get('name') == 'TORII_MCP_READY':
                item['value'] = str(root / 'mcp-ready')
    content = {'tools': tools_hash(store), 'provider': 'antigravity', 'account': alias, 'model': model,
               'effort': effort, 'instructions': prompt, 'mcp_servers': stable, 'binary': binary}
    return hashlib.sha256(json.dumps(content, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def parent_root(store, key):
    root = store.directory / 'antigravity' / 'parents' / hashlib.sha256(key.encode()).hexdigest()[:16]
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    root.chmod(0o700)
    return root


class AntigravityParentSession(AcpParentSession):
    provider = 'antigravity'

    def __init__(self, store, runner, on_turn, receipt_timeout, key):
        self.store, self.runner, self.key = store, runner, key
        self.on_turn = on_turn
        self.control = RunControl(receipt_timeout)
        self.session_id = self.process = self.protocol = None
        self.host_id = self.account_alias = self.model = self.usage_policy = None
        self.root = parent_root(store, key)
        self.transcript_path = None
        self.tasks = []
        self._monitor_task = self._stop_task = None
        self.closed = self.rejected = self.busy = self.turn_open = self.switched = False
        self.stale = self.outdated = self.resume_failed = self._stopping = False
        self._parent_retiring = self._recovery_uncertain = False
        self._quota_hold = None
        self.switch = self._failure = None
        self._turn_rows, self._unreplayed, self._lost, self._relaunch_rows = set(), set(), set(), set()
        self._rows = {}
        self._unread_reattach_events = self._sending = 0
        self.last_turn_at = 0
        self.error = {}
        self.stream = parent_streams.Stream(self)

    @classmethod
    async def start(cls, store, runner, cwd, model, instructions, mcp_config=None,
                    on_turn=None, receipt_timeout=30, topic=None, observer=None):
        from .parent import session_key
        runner = runner if isinstance(runner, ProviderRunner) else ProviderRunner(store.directory, binaries=runner)
        key = session_key(store, cwd, topic)
        saved_host = store.get(key + '_host')
        reattach_only = not parent_state.topic_enabled(store, key)
        if reattach_only and not saved_host:
            return None
        client_key = (str((runner.state_dir / 'hosts').resolve()), key)
        if client_key in parent_state._active_clients:
            raise BlockingIOError('Coordinator already has an attached client')
        session = cls(store, runner, on_turn, receipt_timeout, key)
        session.stream.observer = observer
        agent = parent_state.effective_agent(store, key, 'antigravity')
        recovery = store.get(key + '_antigravity_executor_retry') or {}
        if recovery.get('stage') == 'host' and not recovery.get('checked'):
            await antigravity_accounts.refresh_models(store, recovery['account'])
            with store.db:
                store.put(key + '_antigravity_executor_retry', dict(recovery, checked=True))
        alias = account(store, key, agent['model'])
        binary = antigravity_accounts.binary(store)
        session.usage_policy = chat_policy(store, key)
        prompt = f'{instructions}\nCurrent usage policy:\n{session.usage_policy}' + memory.parent_instructions(store, topic)
        skills = pstack_skills(store) if plugin_switches(store, topic).get(PSTACK) else None
        if skills:
            prompt += '\n' + antigravity_runtime.skills_pointer(skills)
        session.session_id = store.get(key + '_session')
        if session.session_id and not native_ids.valid('antigravity', session.session_id):
            raise ValueError('Invalid Antigravity parent session ID')
        scrub = Scrubber({})
        shared = antigravity_runtime.mcp_servers(read_entries(store, scrub, topic=topic))
        servers = torii_servers(store, topic, session.root / ('mcp-ready-' + uuid.uuid4().hex)) + shared
        scrub.extend(Scrubber(antigravity_runtime.mcp_secrets(shared)).forms)
        digest = fingerprint(store, session.root, alias, agent['model'], agent['effort'], binary,
                             instructions, servers)
        attached = None
        try:
            attached = await parent_state.attach(session, saved_host, digest)
            if attached and recovery.get('host') == session.host_id:
                await session._close_attempt()
                with store.db:
                    store.put(key + '_host', None)
                attached = None
            if attached:
                session.usage_policy = None
            for attempt in range(2):
                if attached:
                    request = creation(session.process)
                    servers = request['params'].get('mcpServers', []) if request else []
                    meta = request['params'].get('_meta') if request else None
                    ready = ready_path(servers)
                    healthy = ready is not None and ready.is_file()
                    session._turn_rows = set(store.get(key + '_turn') or [])
                    retry = session.capacity_retry()
                    sent = journal_rows(session.process.written_lines(),
                                        retry if retry.get('host') == session.host_id else None)
                    queued = session._turn_rows - sent
                    store.requeue_messages(queued)
                    session._track(session._turn_rows - queued)
                    session._rows = {str(anchor): members for anchor, members in
                                     message_row_groups(store, session._turn_rows).items()}
                    fresh = request is not None and request['method'] == 'session/new'
                else:
                    if reattach_only:
                        return None
                    if alias is None:
                        raise unavailable(store, key)
                    saved = store.get(key + '_antigravity') or {}
                    if session.session_id and saved.get('account') != alias:
                        session.session_id = None
                    session.account_alias, session.model = alias, agent['model']
                    meta = {'antigravity': {'systemPrompt': {'append': prompt}}}
                    spec = {'argv': antigravity_runtime.argv(antigravity_accounts.check_binary(binary), cwd),
                            'cwd': str(cwd), 'env': antigravity_accounts.worker_environment(
                                antigravity_accounts.account_home(alias), child_environment()),
                            'provider': 'antigravity', 'fresh': not session.session_id, 'account': alias,
                            'locks': ['coordinator-' + key] + (['antigravity-' + session.session_id]
                                                               if session.session_id else [])}
                    authority = await parent_state.launch(session, spec, digest, private={'scrub': scrub.forms})
                    if not authority:
                        return None
                    servers = torii_servers(store, topic, session.root / ('mcp-ready-' + uuid.uuid4().hex), authority) + shared
                    fresh = not session.session_id
                    healthy = True
                session.transcript_path = str(session.process.directory / 'writes.jsonl')
                parent_state._active_clients.add(client_key)
                if healthy:
                    adapter = replace(antigravity_runtime.adapter(session._problem, session.error),
                                      steer_prompt=False, continue_prompt=None)
                    session.protocol = AcpProtocol(adapter, session.process, session.control, session.session_id,
                        session._observe_session, reattaching=bool(attached), persistent=True, mcp_servers=servers,
                        on_written=session._prompt_written, stops=session._stops,
                        on_prompt=session._prompt_started, text_limit=None, separate_prompt=session._separate_prompt,
                        session_meta=meta)
                    if attached:
                        for raw in attached['past']:
                            event = session.protocol.handle(json.loads(raw), replay=True)
                            if event is not None:
                                session._apply_event(event, replay=True)
                        session.busy = session.turn_open = bool(session._turn_rows)
                    session.tasks = [asyncio.create_task(session._read_stream()), session.protocol.input_closed]
                    session._monitor_task = asyncio.create_task(session._monitor())
                    effort = saved_host.get('effort') if attached else agent['effort']
                    await session.protocol.start('', cwd, fresh, session.model, thread_options={'effort': effort})
                    if session.rejected and session.stale:
                        return session
                    if session.protocol.terminal:
                        session.resume_failed = session.protocol.failure == 'session_missing'
                        if session.resume_failed:
                            with store.db:
                                store.put(key + '_session', None)
                        raise RuntimeError('Antigravity parent start failed: ' + str(session.protocol.failure))
                    if not attached:
                        healthy = await wait_mcp_ready(ready_path(servers), session.process)
                if healthy:
                    session._track(session._turn_rows)
                    lost = store.get(key + '_lost')
                    if lost and attached:
                        session.stale, session._lost = True, set(lost)
                    elif lost:
                        session._settle(lost)
                    if session.movable() and session.idle():
                        session.relaunch()
                    return session
                await session._close_attempt()
                attached = None
                if attempt == 1:
                    session._problem('coordinator', 'mcp-unavailable', 'Torii MCP did not complete tools/list in two hosts.')
                    raise RuntimeError('Torii MCP is unavailable for the Antigravity parent.')
            raise RuntimeError('Antigravity parent did not start.')
        except BaseException:
            await session._close_attempt()
            parent_state._active_clients.discard(client_key)
            raise

    def _observe_session(self, sid):
        if not native_ids.valid('antigravity', sid) or self.session_id and sid != self.session_id:
            raise RuntimeError('Provider changed the Antigravity parent session ID')
        self.session_id = sid
        saved = self.store.get(self.key + '_antigravity') or {}
        with self.store.db:
            self.store.put(self.key + '_session', sid)
            self.store.put(self.key + '_provider', self.provider)
            self.store.put(self.key + '_fresh', False)
            self.store.put(self.key + '_antigravity', {
                'account': self.account_alias, 'session': sid, 'host': self.host_id,
                'tokens': saved.get('tokens') if saved.get('session') == sid else None})
            from .session_storage import confirm_parent
            confirm_parent(self)
        return sid

    def _count(self, usage):
        if not usage:
            return
        saved = self.store.get(self.key + '_antigravity') or {}
        tokens = dict(saved.get('tokens') or {})
        for name, value in usage.items():
            if name.endswith('_tokens') and type(value) is int:
                tokens[name] = tokens.get(name, 0) + value
        self.store.put(self.key + '_antigravity', dict(saved, tokens=tokens))

    def _retry_executor(self, turn, rows):
        key = self.key + '_antigravity_executor_retry'
        saved = self.store.get(key) or {}
        same_model = (saved.get('account'), saved.get('model')) == (self.account_alias, self.model)
        stage = {'host': 'session', 'session': 'exhausted'}.get(saved.get('stage') if same_model else None, 'host')
        enabled = bool(rows) and parent_state.topic_enabled(self.store, self.key)
        with self.store.transaction():
            problems.record(self.store, 'coordinator', 'antigravity-executor-error',
                            'model=%s recovery=%s' % (self.model, stage), every=300,
                            topic=parent_state.key_topic(self.store, self.key), scope=(self.key, stage))
            if not enabled or stage == 'exhausted':
                return False
            self.store.put(key, {'host': self.host_id, 'account': self.account_alias,
                                 'model': self.model, 'stage': stage})
            if stage == 'session':
                self.store.put(self.key + '_session', None)
            self._turn_rows -= rows
            self.store.put(self.key + '_turn', sorted(self._turn_rows))
            self.store.requeue_messages(rows)
            parent_replies.abandoned(self, turn)
        self.stale = True
        return True

    def capacity_retry(self):
        saved = self.store.get(self.key + '_antigravity_capacity_retry') or {}
        return saved if saved.get('model') == self.model else {}

    def _retry_capacity(self, turn, rows):
        saved = self.capacity_retry()
        attempts = saved['attempts'] if rows.intersection(saved.get('rows', ())) else 0
        if attempts >= len(CAPACITY_RETRY_DELAYS):
            return False
        delay = CAPACITY_RETRY_DELAYS[attempts]
        tracked = self._turn_rows - rows
        with self.store.transaction():
            problems.record(self.store, 'coordinator', 'antigravity-capacity-retry',
                            'model=%s attempt=%d delay=%ds' % (self.model, attempts + 1, delay), every=300,
                            topic=parent_state.key_topic(self.store, self.key), scope=self.key)
            self.store.put(self.key + '_antigravity_capacity_retry', {
                'host': self.host_id, 'turn': turn, 'model': self.model, 'rows': sorted(rows),
                'attempts': attempts + 1, 'retry_after': time.time() + delay})
            self.store.put(self.key + '_turn', sorted(tracked))
            self.store.requeue_messages(rows)
            parent_replies.abandoned(self, turn)
        self._turn_rows = tracked
        return True

    def _apply_event(self, event, replay=False):
        kind = event.get('type')
        if kind == 'activity' and not replay:
            match = TOOL.match(event.get('name', ''))
            if match:
                with self.store.db:
                    reactions.parent_tools(self.store, self._prompt_rows(),
                        [{'type': 'tool_use', 'name': 'mcp__torii__' + match[1]}])
        elif kind == 'turn.stopped' and not replay or kind == 'turn.completed' and event.get('failure') and not replay and (
                stream_stops.stopping(self.store, self.host_id, event['turn_id'])):
            self._stopped(event)
            if event.get('failure'):
                self._apply_event(dict(event, messages=[]))
        elif kind == 'turn.completed':
            turn, wires = event['turn_id'], event['messages']
            rows = {row for wire in wires for row in self._rows.get(wire, ())}
            saved = self.capacity_retry()
            if saved.get('host') == self.host_id and turn <= saved['turn']:
                rows.difference_update(saved['rows'])
            text = event.get('text') or ''
            failure = event.get('failure')
            executor = failure == 'model_unavailable'
            capacity = failure == 'overloaded'
            active = not replay and not self._stopping
            rerun = active and not event['used_tools']
            retry = executor and rerun and self._retry_executor(turn, rows)
            capacity_retry = capacity and rerun and bool(rows) and self._retry_capacity(turn, rows)
            if capacity_retry:
                for wire in wires:
                    self.control.forget_receipt(wire)
            limited = failure in QUOTA_FAILURES + SIGNED_OUT
            requeue = limited and not event['used_tools']
            if capacity and active and rows and not capacity_retry:
                self.store.messages_confirm(rows, 'received', settle_notices=False)
            with self.store.db:
                if not (limited or executor or capacity):
                    self.store.settle_restart_notices(rows)
                if not (replay or requeue or retry or capacity_retry):
                    if active and rows.intersection(saved.get('rows', ())):
                        self.store.put(self.key + '_antigravity_capacity_retry', None)
                    if active and failure:
                        parent_replies.failed(self, turn, rows, failure, 'model=%s' % self.model)
                    elif active:
                        parent_replies.completed(self, turn, rows, text, used_tools=event['used_tools'])
                        if self.store.get(self.key + '_antigravity_executor_retry'):
                            self.store.put(self.key + '_antigravity_executor_retry', None)
                    reactions.finish_turn(self.store, rows)
                if not replay:
                    self._count(event.get('usage'))
                if not (retry or capacity_retry):
                    if requeue and not replay:
                        parent_replies.abandoned(self, turn)
                        parent_state.refuse_turn(self, rows)
                    self._track(self._turn_rows - rows)
            self._rows = {wire: members for wire, members in self._rows.items() if members.isdisjoint(rows)}
            self.busy = self.turn_open = bool(self._turn_rows)
            self._recovery_uncertain = False
            self.last_turn_at = time.monotonic()
            if retry:
                self.relaunch()
            elif limited and not replay:
                self._failure = failure
                self.error['message'] = text
                if failure in SIGNED_OUT:
                    antigravity_accounts.record_signed_out(self.store, self.account_alias)
                else:
                    self._quota_hold = asyncio.create_task(self._hold())
                self.relaunch(rows if requeue else ())

    async def _hold(self):
        """Hold the account until its usage resets, as a refused worker run does."""
        try:
            await antigravity_accounts.AntigravityBroker(self.store).record_result(
                self.account_alias, RunResult(self.session_id, quota_limited=True,
                                              failure_detail=str(self.error.get('message') or '')))
        except Exception as error:
            self._problem('accounts', 'antigravity-usage-failed', type(error).__name__)

    async def _read_stream(self):
        try:
            while True:
                raw = await self.process.next_event()
                if raw is None:
                    return
                if self._unread_reattach_events:
                    self._unread_reattach_events -= 1
                event = self.stream.acp(self.protocol, json.loads(raw))
                if event is not None:
                    self._apply_event(event)
                if self.idle() and self.movable():
                    self.relaunch()
                self.process.ack()
        except Exception as error:
            self._failure = type(error).__name__
            self._problem('coordinator', 'reader-failed', self._failure)
            await parent_state.retire(self)
        finally:
            if not self._stopping and not self.rejected and not self.protocol.failure:
                self._failure = self._failure or 'disconnected'
            if self.protocol.failure not in (None, 'owner_stopped', 'disconnected'):
                self._failure = self.protocol.failure
            if self._quota_hold is not None:
                await self._quota_hold
            elif self._failure in QUOTA_FAILURES:
                await self._hold()

    async def _monitor(self):
        await parent_state.monitor(self)
        if self.process.returncode is not None and self._turn_rows and not self.rejected:
            self._settle(self._turn_rows)
            self._track(set())

    async def send(self, message_id, text, row_id=None):
        if text.lstrip().startswith('/'):
            raise ValueError('Antigravity parent prompts must use the message envelope.')
        if self.closed or self._stopping or self.rejected or self.process.returncode is not None:
            return 'closed'
        if self.movable() and self.idle():
            self.relaunch()
            return 'closed'
        wire = str(row_id) if row_id is not None else str(message_id)
        if row_id is not None:
            rows = self.store.message_batch_rows(row_id)
            self._rows[wire] = rows
            self._track(self._turn_rows | rows)
            with self.store.db:
                for row in rows:
                    reactions.handed_off(self.store, row)
        self.busy = self.turn_open = True
        self._sending += 1
        try:
            return await self.control.steer(wire, text)
        finally:
            self._sending -= 1
            if self.stale and self.idle():
                self.relaunch()

    def movable(self):
        return (parent_state.selection_changed(self) or self.stale or self.outdated or
                not antigravity_accounts.AntigravityBroker(self.store).usable(self.account_alias))

    def receipt_rows(self, path, rows):
        return journal_receipts(path, rows)

    def transcript_receipts(self, path, rows):
        return journal_receipts(path, rows)

    def _settle(self, rows):
        directory = self.process.directory if self.process else None
        parent_state.settle(self.store, self.key, rows, lambda wanted: (
            journal_receipts(directory / 'writes.jsonl', wanted) if directory else set()))

