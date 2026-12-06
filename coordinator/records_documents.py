"""Write, restore, and check closed-job records and settings."""

import json
import hashlib
import logging
import os
import re
from pathlib import Path
import shutil
import tempfile
import uuid
from urllib.parse import urlsplit

from . import problems, sweeps
from . import records_format
from . import records_journal
from . import records_redact


CLOSED = ('done', 'dropped')
SUMMARY_LIMIT = 4000
OUTCOME_LIMIT = 4000


def origin_text(origin):
    if origin['kind'] not in ('owner', 'forwarded'):
        envelope = records_journal.entry_of(origin['text'])
        if envelope is not None:
            text = envelope.get('text')
            return text if isinstance(text, str) else ''
    return origin['text']


def close_project(store, task, k, known=None):
    """The front matter and body of the record of round k of a closed job: what Torii knows at the close.
    Title, ask and the close texts lose token shapes and known values."""
    from .store import _known_token_scrubber
    db = store.db
    known = known or _known_token_scrubber(store.vault)
    clean = lambda value: known(records_redact.redact(str(value or ''))[0])
    row = db.execute('SELECT * FROM task_iterations WHERE task=? AND k=?', (task['id'], k)).fetchone()
    origin = db.execute('SELECT kind,text FROM messages WHERE id=?', (row['origin'] or task.get('origin'),)).fetchone()
    stage = db.execute('SELECT stage FROM task_stamps WHERE task=? AND iteration=? ORDER BY id DESC LIMIT 1',
                       (task['id'], k)).fetchone()
    links = lambda kind: [item[0] for item in db.execute(
        'SELECT target FROM task_links WHERE task=? AND kind=? ORDER BY target', (task['id'], kind))]
    data = dict(id=task['id'], uid=task['uid'], chat=records_journal.cap(task['topic'], 512, 'chat'), number=task['number'], round=k,
                title=clean(records_journal.cap(task['title'], 1000, 'title')), status=row['outcome'], finish=task.get('finish'),
                created=records_format.iso(task['created']), closed=records_format.iso(row['closed']), parent=task.get('parent'),
                blocked_by=links('blocked_by'), discovered_from=links('discovered_from'), related=links('related'),
                replaces=links('replaces'), pr=task.get('pr'), log=task.get('log') or None,
                refs=[item[0] for item in db.execute('''SELECT ref FROM (SELECT ref,added,rowid AS row FROM task_refs WHERE task=?
                    ORDER BY added DESC,rowid DESC LIMIT ?) ORDER BY added,row''', (task['id'], records_journal.REFS))],
                links=[{'locator': item['locator'], 'reason': item['reason']} for item in db.execute(
                    'SELECT locator,reason FROM keep_links WHERE task=? ORDER BY rowid', (task['id'],))],
                stage=stage[0] if stage else None, reason=clean(records_journal.cap(row['reason'], 1000, 'reason')) if row['reason'] else None)
    ask = clean(records_journal.cap_marked(origin_text(origin) if origin else task['title'], 4000, 'ask'))
    delivered = clean(records_journal.cap_marked(row['summary'] or row['reason'] or open_outcome(store, task), OUTCOME_LIMIT, 'delivered'))
    items = db.execute('SELECT kind,text,why FROM close_items WHERE task=? AND k=? ORDER BY id', (task['id'], k)).fetchall()
    return records_redact.redact_data(data), dict(ask=ask, outcome=delivered,
                                   decisions=[dict(decision=clean(item['text']), why=clean(item['why']))
                                              for item in items if item['kind'] == 'decision'],
                                   open=[clean(item['text']) for item in items if item['kind'] == 'open'])


def open_outcome(store, task):
    """The last report about the job, else the last close summary, else the last worker result."""
    reports = records_journal.journal(store, task['id'], 1, kind='report')
    if reports:
        return reports[-1]['text']
    summary = store.db.execute("""SELECT summary FROM task_iterations WHERE task=? AND summary IS NOT NULL AND summary!=''
        ORDER BY k DESC LIMIT 1""", (task['id'],)).fetchone()
    if summary:
        return summary[0]
    for outcome in store.db.execute("""SELECT m.text FROM messages m JOIN workers w ON w.id=m.source_worker
            WHERE w.task=? AND m.kind='worker_result' ORDER BY m.id DESC""", (task['id'],)):
        try:
            payload = json.loads(outcome[0])
            text = records_journal.final_text(payload.get('text') or '') if isinstance(payload, dict) else ''
        except (ValueError, TypeError):
            text = outcome[0]
        if text:
            return text
    return ''


def write_close(store, task, k, known=None):
    """Write the record of round k of a closed job once and store its path in the round."""
    keep_documents(store, task)
    target = records_journal.path(store.directory, task, k)
    target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    replace(target, records_format.render(*close_project(store, store.task_get(task['id']), k, known)))
    with store.transaction():
        store.db.execute('UPDATE task_iterations SET record=? WHERE task=? AND k=?',
                         (str(target.relative_to(store.directory)), task['id'], k))
    return target


UNWRITTEN = """SELECT task,k FROM task_iterations WHERE record IS NULL AND closed IS NOT NULL
    AND outcome IN ('done','dropped')"""


def write_closes(store, task_ids=None, known=None):
    """Write the record of each closed round that has none. Never raises, because a store commit calls it."""
    from .store import _known_token_scrubber
    if store.db.in_transaction:
        return
    try:
        ids = sorted(task_ids or ())
        rows = [dict(row) for row in store.db.execute(
            UNWRITTEN + (' AND task IN (%s)' % ','.join('?' * len(ids)) if ids else '') + ' ORDER BY task,k', ids)]
        if not rows or task_ids is not None and not ids:
            return
        known = known or _known_token_scrubber(store.vault)
        sweeps.run(store, 'record', rows, lambda row: write_close(store, store.task_get(row['task']), row['k'], known),
                   area='records', key=lambda row: '%d.%d' % (row['task'], row['k']), refs=lambda row: {'task': row['task']})
    except Exception as error:
        problems.record(store, 'records', 'record-failed', sweeps.describe(error), level=logging.ERROR, every=3600)


def replace(target, content):
    fd, name = tempfile.mkstemp(prefix='.record-', dir=str(target.parent))
    with os.fdopen(fd, 'w', encoding='utf-8') as stream:
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(name, target)


DURABLE_SETTINGS = frozenset((
    'account_reset_prime', 'antigravity_enabled',
    'codex_auto_switch', 'codex_enabled', 'cow_worktrees',
    'codex_model', 'codex_parent_effort', 'codex_worker_effort', 'claude_parent_effort', 'claude_worker_effort',
    'coordinator_home_topic', 'coordinator_model',
    'coordinator_selection',
    'opencode_binary', 'opencode_enabled', 'parent_selection', 'projects_root',
    'records_sync', 'records_sync_install', 'records_sync_remote',
    'session_delete',
    'telegram_updates_enabled',
    'worker_model'))


def durable_key(key):
    return key in DURABLE_SETTINGS or bool(re.fullmatch(
        r'(?:finish_default|keep_destination|chat_tags):[-0-9:]+|coordinator:[-0-9:]+_selection', key))


def safe_setting(value, known, rules=False):
    if isinstance(value, dict):
        return all(not re.search(r'(?i)(token|secret|password|passwd|api[_-]?key|credential)', str(key))
                   and safe_setting(str(key), known) and safe_setting(item, known) for key, item in value.items())
    if isinstance(value, list):
        return all(safe_setting(item, known) for item in value)
    if not isinstance(value, str):
        return value is None or type(value) in (bool, int, float)
    parsed = urlsplit(value)
    if parsed.scheme and parsed.netloc and (parsed.username or parsed.password or parsed.query):
        return False
    from .scrub import CREDENTIAL, URL_CREDENTIALS
    scanned = records_redact.RULE_NAME_ASSIGNMENT.sub('', value) if rules else value
    return (not CREDENTIAL.search(scanned) and not URL_CREDENTIALS.search(value)
            and not records_redact.redact(scanned)[1] and not records_redact.redact(value, assignments=False)[1] and known(value) == value)


def rule_file(name):
    return 'rules/' + (name if name == 'personal' or name.startswith('tags/') else records_journal.slug(name)) + '.md'


def config_snapshot(store, known=None):
    from .policy import chat_path, personal_path, read_rule, valid_tag, valid_tags
    from .store import _known_token_scrubber
    known = known or _known_token_scrubber(store.vault, strict=True, min_length=1)
    settings = {}
    for row in store.db.execute('SELECT key,value FROM settings ORDER BY key'):
        if durable_key(row['key']):
            value = json.loads(row['value'])
            if (not row['key'].startswith('chat_tags:') or valid_tags(value)) and safe_setting(value, known):
                settings[row['key']] = value
    rules = {}
    sources = [(topic['id'], chat_path(store, topic['id'])) for topic in store.topics()]
    tag_folder = store.directory / 'tags'
    if not tag_folder.is_symlink():
        sources.extend(('tags/' + path.stem, path) for path in sorted(tag_folder.glob('*.md')) if valid_tag(path.stem))
    sources.append(('personal', store.directory / 'personal.md'))
    for name, source in sources:
        try:
            content = read_rule(personal_path(store, create=False) if name == 'personal' else source)
        except FileNotFoundError:
            continue
        except (OSError, UnicodeError):
            content = None
        if content is not None and safe_setting(content, known, rules=True):
            rules[name] = content
            continue
        problems.record(store, 'records', 'rules-skipped', str(source.relative_to(store.directory)),
                        every=86400, scope=name)
    return settings, rules


def config_files(store, known=None):
    settings, rules = config_snapshot(store, known)
    mapping = {name: rule_file(name) for name in rules}
    files = {'settings.json': json.dumps(settings, ensure_ascii=False, indent=2, sort_keys=True) + '\n',
             'rules.json': json.dumps(mapping, ensure_ascii=False, indent=2, sort_keys=True) + '\n'}
    files.update({mapping[name]: content for name, content in rules.items()})
    return files


def write_config(store, known=None):
    root = store.directory / 'records'
    for name, content in config_files(store, known).items():
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if not target.exists() or target.read_text(encoding='utf-8') != content:
            replace(target, content)


def write_chats(store):
    root = store.directory / 'records'
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    fields = ('id', 'chat', 'thread', 'name', 'cwd', 'provider')
    content = json.dumps([dict({key: topic[key] for key in fields}, dir=records_journal.slug(topic['id']),
                               project=Path(topic['cwd']).name if topic.get('cwd') else '')
                          for topic in store.topics()], ensure_ascii=False, indent=2) + '\n'
    target = root / 'chats.yaml'
    if target.exists() and target.read_text(encoding='utf-8') == content:
        return
    fd, name = tempfile.mkstemp(prefix='.chats-', dir=str(root))
    with os.fdopen(fd, 'w', encoding='utf-8') as stream:
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(name, target)


def restore(store, source):
    source = Path(source).resolve()
    target = store.directory / 'records'
    if target.exists() or store.db.execute('SELECT 1 FROM tasks LIMIT 1').fetchone() or store.topics():
        raise ValueError('Restore requires a fresh state directory without records or topics')
    if not source.is_dir() or any(p.is_symlink() for p in source.rglob('*')):
        raise ValueError('Records source must be a directory without symbolic links')
    chats = json.loads((source / 'chats.yaml').read_text(encoding='utf-8'))
    rounds = [(filename, *records_format.read(filename)) for filename in sorted(source.glob('chat-*/*.md'))]
    skipped = sum(1 for _, data, _ in rounds if data['status'] not in CLOSED)
    rounds = sorted((item for item in rounds if item[1]['status'] in CLOSED),
                    key=lambda item: (item[1]['id'], item[1]['round'] or 0))
    for filename, data, body in rounds:
        expected = records_journal.path(Path('.'), {'topic': data['chat'], 'number': data['number']}, data['round'] or 0)
        if filename.relative_to(source) != expected.relative_to('records'):
            raise ValueError('Record path does not match its identity')
    jobs = {}
    for item in rounds:
        jobs.setdefault(item[1]['id'], []).append(item)
    config = source / 'settings.json'
    settings = json.loads(config.read_text(encoding='utf-8')) if config.is_file() else {}
    manifest = source / 'rules.json'
    rules = []
    if manifest.is_file():
        from .policy import chat_path, valid_tag
        topics = {chat['id'] for chat in chats}
        for name, relative in json.loads(manifest.read_text(encoding='utf-8')).items():
            if relative != rule_file(name):
                raise ValueError('Invalid rules manifest')
            if name == 'personal' or name.startswith('tags/') and valid_tag(name.removeprefix('tags/')):
                destination = store.directory / (name + '.md')
            elif name in topics:
                destination = chat_path(store, name)
            else:
                raise ValueError('Invalid rules manifest')
            if destination in (target for target, _ in rules):
                raise ValueError('Invalid rules manifest')
            rules.append((destination, (source / relative).read_text(encoding='utf-8')))
    stage = Path(tempfile.mkdtemp(prefix='.records-restore-', dir=str(store.directory)))
    written = []
    try:
        shutil.copytree(source, stage / 'records')
        restore_rows(store, chats, list(jobs.values()), settings, rules, written, stage / 'records', target)
    except BaseException:
        if written and written[0] == (target, None):
            os.replace(target, stage / 'records')
            written.pop(0)
        for destination, previous in reversed(written):
            if previous is None:
                destination.unlink(missing_ok=True)
            else:
                replace(destination, previous)
        raise
    finally:
        shutil.rmtree(stage, ignore_errors=True)
    return {'records': len(rounds), 'jobs': len(jobs), 'skipped': skipped, 'topics': len(chats)}


def restore_rows(store, chats, jobs, settings, rules, written, staged, target):
    """Insert rows, write rule files and move the staged records in place in one transaction.

    Each job is the list of its closed round records. A format 1 or 2 record stands for all of its rounds.
    `written` collects each change outside the database so the caller can undo it on failure.
    """
    from .policy import read_rule, valid_tags
    files = records_journal.journal_files(staged)
    ids = {job[-1][1]['id'] for job in jobs}
    with store.transaction():
        for chat in chats:
            store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,provider,enabled) VALUES (?,?,?,?,?,?,0)',
                             tuple(chat[key] for key in ('id', 'chat', 'thread', 'name', 'cwd', 'provider')))
        for job in jobs:
            filename, data, body = job[-1]
            created = records_format.seconds(data['created'])
            updated = records_format.seconds(data['closed']) if data['closed'] else created
            relative = lambda name: str(Path('records') / name.parent.name / name.name)
            rows, rounds = [], {}
            for name, item, saved in job:
                if item['round'] is None:
                    old = item['iterations'] or [dict(k=0, opened=created, closed=item['closed'], opened_by='migration',
                                                      outcome=item['status'], reason=None)]
                    rows += [dict(row, record=relative(name) if row['closed'] else None) for row in old]
                    rounds[old[-1]['k']] = saved
                else:
                    rows = [row for row in rows if row['k'] != item['round']]
                    rows.append(dict(k=item['round'], opened=rows[-1]['closed'] if rows else created, closed=item['closed'],
                                     opened_by='coordinator' if item['round'] else 'create', outcome=item['status'],
                                     reason=item['reason'], record=relative(name)))
                    rounds[item['round']] = saved
            rows.sort(key=lambda row: row['k'])
            entries = list(records_journal.journal_entries(files.get((filename.parent.name, data['number']), [])))
            notes = [entry['text'] for entry in entries if entry['kind'] == 'note']
            store.db.execute('''INSERT INTO tasks(id,uid,topic,number,title,status,finish,created,updated,parent,pr,notes,origin,iteration,log)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                (data['id'], data['uid'], data['chat'], data['number'], data['title'], data['status'], data['finish'], created,
                 updated, data['parent'] if data['parent'] in ids else None, data['pr'], '\n'.join(notes) or None, None,
                 rows[-1]['k'], data['log']))
            records_journal.journal_add(store, data['id'], entries)
            store.db.executemany('INSERT OR IGNORE INTO task_refs(task,ref,added) VALUES (?,?,?)',
                                 ((data['id'], ref, created + index) for index, ref in enumerate(data['refs'])))
            for link in data['links']:
                store.db.execute('INSERT INTO keep_links VALUES (?,?,?,?)',
                                 (uuid.uuid4().hex, data['id'], link['locator'], link['reason']))
            for row in rows:
                saved = rounds.get(row['k'])
                store.db.execute('''INSERT INTO task_iterations(task,k,opened,closed,opened_by,outcome,reason,summary,record)
                    VALUES (?,?,?,?,?,?,?,?,?)''', (data['id'], row['k'], records_format.seconds(row['opened']), records_format.seconds(row['closed']),
                                                    row['opened_by'], row['outcome'], row['reason'],
                                                    saved['outcome'] or None if saved else None, row['record']))
                if saved:
                    store.db.executemany('INSERT INTO close_items(task,k,kind,text,why,state) VALUES (?,?,?,?,?,?)', [
                        *((data['id'], row['k'], 'decision', item['decision'], item['why'], None) for item in saved['decisions']),
                        *((data['id'], row['k'], 'open', text, None, 'open') for text in saved['open'])])
            if data['stage']:
                store.db.execute('INSERT INTO task_stamps(task,stage,created,iteration) VALUES (?,?,?,?)',
                                 (data['id'], data['stage'], updated, rows[-1]['k']))
        for job in jobs:
            data = job[-1][1]
            for kind in ('blocked_by', 'related', 'discovered_from', 'replaces'):
                store.db.executemany('INSERT OR IGNORE INTO task_links(task,target,kind) VALUES (?,?,?)',
                                     ((data['id'], target, kind) for target in data[kind] if target in ids))
        for key, value in settings.items():
            if (durable_key(key) and (not key.startswith('chat_tags:') or valid_tags(value))
                    and safe_setting(value, lambda text: text)):
                store.put(key, value)
        for destination, content in rules:
            destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            try:
                previous = read_rule(destination)
            except FileNotFoundError:
                previous = None
            written.append((destination, previous))
            replace(destination, content)
        os.replace(staged, target)
        written.insert(0, (target, None))


def check(store, known=None, config_known=None):
    """Each closed round has its record file, and the configuration files are current. A missing file
    clears the round's path, so the next pass writes it again."""
    from .store import _known_token_scrubber
    config_known = config_known or _known_token_scrubber(store.vault, strict=True, min_length=1)
    root = store.directory / 'records'
    missing = [dict(row) for row in store.db.execute('SELECT task,k,record FROM task_iterations WHERE record IS NOT NULL')
               if not (store.directory / row['record']).is_file()]
    if missing:
        with store.transaction():
            store.db.executemany('UPDATE task_iterations SET record=NULL WHERE task=? AND k=?',
                                 [(row['task'], row['k']) for row in missing])
    differences = [{'id': row['task'], 'round': row['k'], 'fields': ['missing']} for row in missing]
    differences += [{'id': row['task'], 'round': row['k'], 'fields': ['unwritten']} for row in store.db.execute(UNWRITTEN)
                    if (row['task'], row['k']) not in {(item['task'], item['k']) for item in missing}]
    if not (root / 'settings.json').exists() and not (root / 'rules.json').exists() and store.get('records_config_projection') is None:
        write_config(store, config_known)
        with store.transaction():
            store.put('records_config_projection', hashlib.sha256(
                json.dumps(config_files(store, config_known), sort_keys=True, ensure_ascii=False).encode()).hexdigest())
    for name, content in config_files(store, config_known).items():
        try:
            actual = (root / name).read_text(encoding='utf-8')
        except (OSError, UnicodeError):
            actual = None
        if actual != content:
            differences.append({'path': name, 'fields': ['configuration']})
    return {'differences': differences, 'count': len(differences),
            'bytes': sum(p.stat().st_size for p in root.glob('chat-*/*.md'))}


def documents():
    """The project documents module, or None where it is not installed."""
    from .extension import optional
    return optional('docs')


def keep_documents(store, task):
    """At a job close, keep the plan-like files of its results in the ledger. A failure never fails the record."""
    docs = documents()
    if docs is None or task['status'] not in ('done', 'dropped'):
        return
    try:
        docs.keep_results(store, task)
    except Exception as error:
        problems.record(store, 'records', 'documents-failed', type(error).__name__, task=task['id'], every=3600)
