"""Antigravity workers on Google's official agy ACP server."""

import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import time

from . import antigravity_accounts, native_ids
from .acp_protocol import REDACTED, AcpAdapter
from .control_api import Refused
from .shared_mcp import context_header


SOURCE = 'Antigravity token counts'
QUOTA_MARKERS = ('quota_exhausted', 'resource_exhausted', 'quota exceeded', 'quota reached', 'usage limit', '"code": 429')
LOGIN_MARKERS = ('authentication required', 'no browser is available', 'please sign in', 'not signed in')
IMAGE_SUFFIXES = ('.jpg', '.jpeg', '.png', '.webp', '.gif')
IMAGE_BYTES = 32 * 1024 * 1024
SUBAGENT_BYTES = 1024 * 1024
SUBAGENT_NUDGE = ('A subagent you started is still working, and this run ends with it. Do not end your turn yet: '
                  'wait for its message, save its output, check that the output exists, then report.')
AGY_DATA = ('.gemini', 'antigravity-cli')
AGY_HOOKS = ('.gemini', 'config')
USAGE_FIELDS = (('input_tokens', 'inputTokens'), ('output_tokens', 'outputTokens'),
                ('cached_tokens', 'cachedReadTokens'), ('thought_tokens', 'thoughtTokens'))
GENERATION_FIELDS = {2: 'input_tokens', 3: 'output_tokens', 5: 'cached_tokens', 9: 'thought_tokens'}
EXECUTOR_ERROR = 'failed to construct executor:'
EXECUTOR_BANNER = re.compile(r'(?:⚠\ufe0f?[ \t]*)?' + EXECUTOR_ERROR + r'[ \t]*[^\r\n]{1,300}\Z')
STATUS_BANNER = re.compile(r'⚠\ufe0f?[ \t]*[A-Z][A-Z_]+ \(code \d{3}\)(?::[^\r\n]*)?')
MODEL_UNAVAILABLE = 'The selected model is unavailable.'
CAPACITY_UNAVAILABLE = 'Antigravity is temporarily out of capacity for this model.'
REPLY_FAILURES = (
    ('model_unavailable', re.compile(re.escape(EXECUTOR_ERROR))),
    ('quota_limited', re.compile('|'.join(map(re.escape, QUOTA_MARKERS)), re.IGNORECASE)),
    ('auth_failed', re.compile(r'\b(?:unauthenticated|permission_denied)\b|' + '|'.join(LOGIN_MARKERS), re.IGNORECASE)),
    ('context_overflow', re.compile(r'token count exceeds|context (?:window|length)|too long|token limit|too many tokens',
                                    re.IGNORECASE)),
    ('overloaded', re.compile(r'\b(?:50[0234]|unavailable|internal|deadline[_ ]exceeded|no capacity|high traffic|'
                              r'overloaded)\b', re.IGNORECASE)))


def argv(binary, cwd):
    return [str(binary), 'acp', '--dangerously-skip-permissions']


def account_sessions(home):
    """The agy data folder of an account home."""
    return Path(home).joinpath(*AGY_DATA)


def mcp_servers(entries):
    return [{'type': 'http', 'name': name, 'url': entry['url'],
             'headers': [{'name': header, 'value': value} for header, value in entry['headers'].items()]}
            for name, entry in entries.items()]


def saved_mcp_servers(process):
    """The servers of the journaled session request, for a reattach."""
    for line in process.written_lines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if isinstance(event, dict) and event.get('method') in ('session/new', 'session/resume'):
            servers = (event.get('params') or {}).get('mcpServers')
            return servers if isinstance(servers, list) else []
    return []


def mcp_secrets(servers):
    values = {}
    for server in servers:
        if isinstance(server, dict):
            name = str(server.get('name'))
            values[name + '-url'] = server.get('url')
            values.update((name + '-header-' + str(index), header.get('value'))
                          for index, header in enumerate(server.get('headers') or [])
                          if isinstance(header, dict) and not context_header(server.get('url'), header.get('name')))
    return {name: value for name, value in values.items() if isinstance(value, str) and value and value != REDACTED}


def _holds(folder, session_id):
    try:
        return stat.S_ISREG((Path(folder) / 'conversations' / (session_id + '.db')).lstat().st_mode)
    except OSError:
        return False


def find_session_folder(alias, session_id):
    """The account folder that holds a saved session, or None."""
    if not native_ids.valid('antigravity', session_id):
        return None
    try:
        folder = account_sessions(antigravity_accounts.account_home(alias))
    except Refused:
        return None
    return folder if not folder.is_symlink() and _holds(folder, session_id) else None


def classify_reply(text, result, worked):
    """The failure code of a reply that is only an agy banner, or None.

    agy reports an upstream failure as a one-line warning reply, with or without token counts.
    After thinking or a tool call, only its API status banner counts: the agent may write other warnings."""
    text = text.strip()
    if not worked and EXECUTOR_BANNER.fullmatch(text):
        return 'model_unavailable'
    if not text.startswith('⚠') or len(text) > 300 or len(text.splitlines()) != 1:
        return None
    if worked and not STATUS_BANNER.fullmatch(text):
        return None
    return next((code for code, pattern in REPLY_FAILURES if pattern.search(text)), 'provider_error')


def usage(result, last_update):
    tokens = result.get('usage') or {}
    spend = {'usd_estimate': None, 'source': SOURCE}
    for target, name in USAGE_FIELDS:
        value = tokens.get(name, 0)
        spend[target] = value if type(value) is int and value >= 0 else 0
    return spend


def classify_error(method, error):
    text = json.dumps(error).lower()
    if error.get('code') == -32000 or any(marker in text for marker in LOGIN_MARKERS):
        return 'login_required'
    if method == 'session/resume' and 'not found' in text:
        return 'session_missing'
    if any(marker in text for marker in QUOTA_MARKERS):
        return 'quota_limited'
    return 'provider_error'


def effort_level(effort, levels):
    """The thinking level for a Torii effort. xhigh and max use the highest level offered."""
    if effort in levels:
        return effort
    return levels[-1] if levels and effort in ('xhigh', 'max') else None


def model_level(model, families, levels):
    """(session model, thinking level) for a model id, or (None, None) when the session offers neither.

    agy models lists ids such as gemini-4-neon-high. The session offers the family
    gemini-4-neon and the level high as two options.
    """
    if not model or model in families:
        return model, None
    family, _, level = str(model).rpartition('-')
    return (family, level) if family in families and level in levels else (None, None)


def _options(response):
    return {option.get('id'): option for option in response.get('configOptions') or []
            if isinstance(option, dict) and option.get('type') == 'select'}


def _values(option):
    return [item.get('value') for item in (option or {}).get('options') or [] if isinstance(item, dict)]


def adapter(problem, error=None):
    async def permission(params):
        tool = params.get('toolCall') or {}
        option = None
        if not str(tool.get('toolCallId', '')).startswith('interaction_'):
            option = next((item.get('optionId') for kind in ('allow_once', 'allow_always')
                           for item in params.get('options', []) if item.get('kind') == kind), None)
        return ({'outcome': {'outcome': 'selected', 'optionId': option}} if option is not None
                else {'outcome': {'outcome': 'cancelled'}})

    def classify(method, value):
        if error is not None:
            error.update(value)
        return classify_error(method, value)

    async def session_ready(protocol, response, model, options):
        config = _options(response)
        tier = ((response.get('_meta') or {}).get('antigravity') or {}).get('tier') or {}
        if error is not None and isinstance(tier.get('name'), str):
            error['tier'] = tier['name']

        async def choose(name, value):
            result = await protocol.request('session/set_config_option', {
                'sessionId': protocol.session_id, 'configId': name, 'value': value})
            return _options(result) or config

        family, named = model_level(model, _values(config.get('model')), _values(config.get('thought_level')))
        if model:
            offered = _values(config.get('model'))
            if family is None:
                if error is not None:
                    error.update(message='Model %s is not offered to this account. Offered: %s.'
                                 % (model, ', '.join(str(value) for value in offered) or 'none'))
                protocol.complete('failed', 'model_unavailable')
                return
            if config['model'].get('currentValue') != family:
                config = await choose('model', family)
        current = model if named else ((config.get('model') or {}).get('currentValue') or model)
        if error is not None and isinstance(current, str):
            error['model'] = current[:128]
        thought = config.get('thought_level')
        level = named or effort_level(options.get('effort'), _values(thought))
        if level is not None and thought.get('currentValue') != level:
            await choose('thought_level', level)

    return AcpAdapter(argv=argv, environment=antigravity_accounts.environment, check_version=lambda result: True,
                      valid_session_id=lambda sid: native_ids.valid('antigravity', sid),
                      permission=permission, classify_error=classify, usage=usage,
                      queued_receipt='queued', allow_version_change_on_reattach=True,
                      resume_method='session/resume', session_ready=session_ready, steer_prompt=True,
                      classify_reply=classify_reply)


def _open_folder(name, parent=None):
    return os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)


def collect_images(result, session_home, results):
    """Copy the images that agy generated in this session into the job results.

    agy saves them under brain/<session id>. session_home is the worker's own session folder.
    The worker can write both ends, so no symbolic link is followed on either side: each
    folder is opened by name from its parent, and each new file is created exclusively.
    Only real image files of that one folder are copied.
    """
    if not session_home or not results or not native_ids.valid('antigravity', result.session_id):
        return []
    copied = []
    folders = []
    try:
        folders.append(_open_folder(str(session_home)))
        for name in ('brain', result.session_id):
            folders.append(_open_folder(name, folders[-1]))
        source = folders[-1]
        names = sorted(name for name in os.listdir(source) if name.lower().endswith(IMAGE_SUFFIXES))
        if not names:
            return []
        folders.append(_open_folder(str(results)))
        try:
            os.mkdir('images', 0o700, dir_fd=folders[-1])
        except FileExistsError:
            pass
        folders.append(_open_folder('images', folders[-1]))
        target = folders[-1]
        for name in names:
            try:
                with os.fdopen(os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=source), 'rb') as image:
                    info = os.fstat(image.fileno())
                    if not stat.S_ISREG(info.st_mode) or info.st_size > IMAGE_BYTES:
                        continue
                    created = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=target)
                    with os.fdopen(created, 'wb') as copy:
                        copy.write(image.read(IMAGE_BYTES))
                copied.append(str(Path(results) / 'images' / name))
            except OSError:
                continue
    except OSError:
        return copied
    finally:
        for folder in folders:
            os.close(folder)
    if copied:
        result.text = (result.text + '\n\n' if result.text else '') + 'Generated images:\n' + '\n'.join(copied)
    return copied


def _read_json(name, folder):
    try:
        with os.fdopen(os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=folder), 'rb') as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                return None
            value = json.loads(stream.read(SUBAGENT_BYTES))
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def _generated(session_home, session_id, folders):
    folders.append(_open_folder(str(session_home)))
    for name in ('brain', session_id, '.system_generated'):
        folders.append(_open_folder(name, folders[-1]))
    return folders[-1]


def subagent_ids(session_home, session_id, since=0):
    """The conversations of the subagents that this session started at or after since.

    agy writes brain/<session id>/.system_generated/subagents/<conversation>.json when a
    subagent starts.
    """
    if not session_home or not native_ids.valid('antigravity', session_id):
        return set()
    folders = []
    try:
        folders.append(_open_folder('subagents', _generated(session_home, session_id, folders)))
        return {str((_read_json(name, folders[-1]) or {}).get('conversationId') or name[:-5])
                for name in os.listdir(folders[-1])
                if name.endswith('.json') and os.stat(name, dir_fd=folders[-1], follow_symlinks=False).st_mtime >= since}
    except OSError:
        return set()
    finally:
        for folder in folders:
            os.close(folder)


def pending_subagents(session_home, session_id, since=0):
    """The subagents of this session, started at or after since, that have sent no message that the session has read.

    agy writes messages/<id>.json when a subagent sends its result. read.json marks the
    messages that the session has read. A subagent stays alive after its result, so only
    a read message shows that its work has reached the session. A subagent of an earlier
    run died with that run and keeps its old file, so since leaves it out.
    """
    started = subagent_ids(session_home, session_id, since)
    if not started:
        return started
    folders = []
    try:
        folders.append(_open_folder('messages', _generated(session_home, session_id, folders)))
        messages = folders[-1]
        read = _read_json('read.json', messages) or {}
        for name in os.listdir(messages):
            if name.endswith('.json') and read.get(name[:-5]) is True:
                started.discard(str((_read_json(name, messages) or {}).get('sender')))
        return started
    except FileNotFoundError:
        return started
    except OSError:
        return set()
    finally:
        for folder in folders:
            os.close(folder)


def _varint(data, index):
    value = shift = 0
    while True:
        byte = data[index]
        index += 1
        value |= (byte & 0x7f) << shift
        shift += 7
        if byte < 0x80:
            return value, index


def _fields(data):
    """The fields of one protobuf message: (number, value), with bytes for length-delimited values."""
    index = 0
    while index < len(data):
        key, index = _varint(data, index)
        number, wire = key >> 3, key & 7
        if wire == 0:
            value, index = _varint(data, index)
        elif wire == 2:
            size, index = _varint(data, index)
            value, index = data[index:index + size], index + size
            if index > len(data):
                raise ValueError('truncated field')
        elif wire in (1, 5):
            value, index = None, index + (8 if wire == 1 else 4)
        else:
            raise ValueError('unsupported wire type')
        yield number, value


def generation_usage(data):
    """Token counts and model of one agy gen_metadata record.

    Field 1 holds the generation. Its field 19 names the model and its field 4 holds the
    counters: 2 input, 3 output (thinking included), 5 cache read, 9 thinking.
    """
    counts, model = dict.fromkeys(GENERATION_FIELDS.values(), 0), None
    for number, generation in _fields(data):
        if number != 1 or not isinstance(generation, bytes):
            continue
        for inner, value in _fields(generation):
            if inner == 19 and isinstance(value, bytes):
                model = value.decode('utf-8', 'replace')[:120]
            elif inner == 4 and isinstance(value, bytes):
                for field, count in _fields(value):
                    if field in GENERATION_FIELDS and type(count) is int:
                        counts[GENERATION_FIELDS[field]] += count
    return counts, model


def subagent_usage(session_home, session_id):
    """The token counts of each subagent conversation of this session, from agy's own records.

    The prompt result counts the main conversation only. Each subagent has its own
    conversations/<id>.db. Only numbers and the model name are read.
    """
    usage = {}
    for conversation in sorted(subagent_ids(session_home, session_id)):
        path = Path(session_home) / 'conversations' / (conversation + '.db')
        if not native_ids.valid('antigravity', conversation):
            continue
        try:
            if not stat.S_ISREG(path.lstat().st_mode):
                continue
            database = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)
            try:
                rows = database.execute('SELECT data FROM gen_metadata').fetchall()
            finally:
                database.close()
            counts = dict.fromkeys(GENERATION_FIELDS.values(), 0)
            for (data,) in rows:
                values, model = generation_usage(data if isinstance(data, bytes) else b'')
                for key, value in values.items():
                    counts[key] += value
                counts['model'] = model or counts.get('model')
        except (OSError, sqlite3.Error, ValueError, IndexError):
            continue
        usage[conversation] = counts
    return usage


def skills_pointer(skills):
    """Where the agent reads the pinned pstack skills, which it must not change."""
    return ('Skills: pstack is installed read-only at %s. A skill named pstack:<name> is at %s/<name>/SKILL.md. '
            'Read a SKILL.md in full before you use its skill; poteto-mode/references/agy-tools.md maps '
            'Claude tool names to Antigravity. Do not change files in that folder.' % (skills, skills))


def subagent_nudge(session_home):
    """The continuation prompt for a turn that ended while a subagent of this launch still works.

    agy ends the run with its subagents. Without this, a worker that ends its turn
    before an async subagent reports loses the subagent's work.
    """
    since = time.time()

    def nudge(session_id):
        return SUBAGENT_NUDGE if pending_subagents(session_home, session_id, since) else None
    return nudge


def finish(result, error, store, alias):
    detail = str(error.get('message') or '')[:500]
    if result.failure_code == 'overloaded':
        detail = CAPACITY_UNAVAILABLE
    if result.failure_code == 'model_unavailable' and not detail:
        detail = MODEL_UNAVAILABLE
    if not (result.success or detail) and result.text.lstrip().startswith('⚠'):
        detail = ' '.join(result.text.split())[:500]
    if result.failure_code == 'refusal':
        result.failure_code = 'quota_limited'
    if result.failure_code == 'quota_limited':
        result.quota_limited = True
    statuses = store.get('antigravity_account_status', {}) or {}
    status = dict(statuses.get(alias) or {})
    changed = dict(status, **({'logged_in': False} if result.failure_code in ('login_required', 'auth_failed') else {}),
                   **({'tier': error['tier'][:80]} if error.get('tier') else {}))
    if changed != status and alias in antigravity_accounts.accounts(store):
        with store.db:
            statuses[alias] = changed
            store.put('antigravity_account_status', statuses)
    result.failure_detail = detail or None
    if error.get('model'):
        result.spend = dict(result.spend or {}, model=error['model'])
    if not result.success:
        result.error = ('Antigravity failed: ' + (result.failure_code or 'execution_failed') +
                        (': ' + detail if detail else '.'))[:600]
