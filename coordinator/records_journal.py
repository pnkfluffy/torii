"""Store job history, references, decisions, and open items."""

import json
import hashlib
import fcntl
import logging
import os
import re
from pathlib import Path
import stat
import time

from .control_api import Refused, Result, job_number
from . import land_requests, problems, records_format, records_redact, sweeps


logger = logging.getLogger('coordinator.records')
REFS = 20


def slug(topic):
    return 'chat-' + hashlib.sha256(topic.encode()).hexdigest()[:16]


def path(directory, task, k=0):
    """The record of round k: NNNN.md for round 0, NNNN.k.md after it."""
    return Path(directory) / 'records' / slug(task['topic']) / ('%04d%s.md' % (task['number'], '.%d' % k if k else ''))


NOTE_LIMIT = 2000
JOURNAL_PART = re.compile(r'[0-9]+(?:\.([1-9][0-9]*))?\.jsonl')
KINDS = ('note', 'result', 'report')
JOURNAL_INSERT = 'INSERT INTO task_journal(task,at,"by",kind,text,extra) VALUES (?,?,?,?,?,?)'


def journal_path(directory, task):
    return path(directory, task).with_suffix('.jsonl')


def journal_add(store, task_id, entries):
    """Return the last journal id and attach any stop transitions to the triggering entry."""
    row = None
    with store.transaction():
        for entry in entries:
            extra = {key: value for key, value in entry.items() if key not in ('at', 'by', 'kind', 'text')}
            row = store.db.execute(JOURNAL_INSERT, (task_id, entry.get('at'), entry.get('by'), entry['kind'], entry['text'],
                                                    json.dumps(extra, ensure_ascii=False) if extra else None)).lastrowid
            if stops := land_requests.journal_stops(store.db, row, entry):
                entry['land_stops'] = stops
    return row


def journal(store, task_id, limit=None, kind=None):
    """The journal entries of one job, oldest first: only the last `limit` and only `kind` when given."""
    query = 'SELECT at,"by",kind,text,extra FROM task_journal WHERE task=?' + (' AND kind=?' if kind else '')
    params = (task_id, *((kind,) if kind else ()))
    query += ' ORDER BY id DESC'
    if limit:
        query, params = query + ' LIMIT ?', (*params, limit)
    entries = []
    for row in store.db.execute(query, params).fetchall()[::-1]:
        entry = {key: row[key] for key in ('at', 'by') if row[key] is not None}
        entry.update(kind=row['kind'], text=row['text'])
        entry.update(json.loads(row['extra']) if row['extra'] else {})
        entries.append(entry)
    return entries


def journal_files(root):
    """The journal files under a records folder by (chat folder, job number), each list in part order."""
    found = {}
    for folder in sorted(Path(root).glob('chat-*')):
        if folder.is_symlink() or not folder.is_dir():
            continue
        for part in folder.iterdir():
            match = JOURNAL_PART.fullmatch(part.name)
            if match and part.is_file() and not part.is_symlink():
                found.setdefault((folder.name, int(part.name.partition('.')[0])), []).append((int(match[1] or 0), part))
    return {key: [part for _, part in sorted(parts)] for key, parts in found.items()}


def journal_entries(parts):
    """The entries of journal files in order. A torn or foreign line is skipped."""
    for part in parts:
        with part.open(encoding='utf-8', errors='replace') as stream:
            for line in stream:
                entry = entry_of(line)
                if entry and entry.get('kind') in KINDS and isinstance(entry.get('text'), str):
                    yield entry


def clip(text, limit=NOTE_LIMIT):
    return text if len(text) <= limit else text[:limit] + '…[+%d chars]' % (len(text) - limit)


def scrub(store, text, known=None):
    from .store import _known_token_scrubber
    text, count = records_redact.redact(text)
    clean = (known or _known_token_scrubber(store.vault))(text)
    return clean, count + clean.count('[token]') - text.count('[token]')


def write_lock(directory):
    """Hold `records-write.lock` while the file is open. Document writes and the restore of deleted files take it."""
    stream = (Path(directory) / 'records-write.lock').open('a')
    fcntl.flock(stream, fcntl.LOCK_EX)
    return stream


def storage_bytes(path, errors=None):
    """Return the bytes of the files under path, or None when a walk or stat fails; the error is added to errors."""
    path = Path(path)
    if path.is_symlink():
        return 0
    try:
        if path.is_file():
            return path.stat().st_size
        total = 0
        def failed(error):
            raise error
        for root, directories, files in os.walk(path, followlinks=False, onerror=failed):
            directories[:] = [name for name in directories if not (Path(root) / name).is_symlink()]
            for name in files:
                item = Path(root) / name
                if not item.is_symlink():
                    total += item.stat().st_size
        return total
    except OSError as error:
        if errors is not None:
            errors.append(error)
        return None


def result_storage(store, task):
    name = 'task-' + str(task['id'])
    worktree = task.get('worktree') or store.directory / 'worktrees' / name
    return dict(scratch=storage_bytes(store.directory / 'scratch' / name),
                worktree=storage_bytes(worktree),
                results=storage_bytes(store.directory / 'results' / name))


def recorded_keep(entries):
    seen = set()
    for entry in entries:
        storage = entry.get('storage')
        if not isinstance(storage, dict):
            continue
        for field in ('kept', 'kept_added'):
            items = storage.get(field)
            if isinstance(items, list):
                for item in items:
                    if isinstance(item, dict) and all(isinstance(item.get(key), str) for key in ('path', 'reason')):
                        seen.add((item['path'], item['reason']))
    return seen


def result_keep(store, task, entries):
    from .store import _known_token_scrubber
    known = _known_token_scrubber(store.vault, strict=True)
    seen = recorded_keep(entries)
    count = 0
    kept = []
    for row in store.db.execute('SELECT locator,reason FROM keep_links WHERE task=? ORDER BY rowid', (task['id'],)):
        count += 1
        locator, _ = scrub(store, row['locator'], known)
        reason, _ = scrub(store, row['reason'], known)
        if (locator, reason) not in seen:
            kept.append(dict(path=locator, reason=reason))
            seen.add((locator, reason))
    return dict(kept_count=count, kept_added=kept) if kept else dict(kept_count=count)


def system_entry(store, task, kind, text, **extra):
    from .store import _known_token_scrubber
    from .vault import VaultError
    try:
        known = _known_token_scrubber(store.vault, strict=True)
        clean, _ = scrub(store, str(text or ''), known)
        def clean_extra(value):
            if isinstance(value, str):
                return scrub(store, value, known)[0]
            if isinstance(value, list):
                return [clean_extra(item) for item in value]
            if isinstance(value, dict):
                return {key: clean_extra(item) for key, item in value.items()}
            return value
        entry = dict(at=records_format.timestamp(time.time()), by='torii', kind=kind, text=clip(clean), **clean_extra(extra))
        journal_add(store, task['id'], [entry])
        return True
    except (OSError, ValueError, VaultError) as error:
        problems.record(store, 'records', 'journal-failed', type(error).__name__, task=task['id'], every=3600)
        return False


LATER = re.compile(r'\n\nLater, after a background task finished(?: \(\d+ earlier notes? left out\))?: ')


def final_text(text):
    """A worker result without the interim report that came before a background task finished."""
    parts = LATER.split(text)
    return parts[-1] if len(parts) > 1 and parts[-1].strip() else text


REF = re.compile(r"""https://github\.com/[\w.-]+/[\w.-]+/pull/[0-9]+|\b[0-9a-f]{40}\b|"""
                 r"""[^\s'"`<>()\[\]{}|,;]*?(?<![\w.-])(?:(?:results|scratch)/task-[0-9]+(?:/[^\s'"`<>()\[\]{}|,;]+)?(?![\w-])"""
                 r"""|KEEP/[^\s'"`<>()\[\]{}|,;]+)""")
FOLDER = re.compile(r'(?<![\w.-])(?:results|scratch)/task-([0-9]+)')
PROOF = re.compile(r'https://github\.com/[\w.-]+/[\w.-]+/pull/[0-9]+|[0-9a-f]{40}')
NO_PR = re.compile(r'(?im)^[ \t*-]*no pr:[ \t]*\S.{9,}')
TEXT_SUFFIXES = frozenset(('.md', '.py', '.sh', '.zsh', '.bash', '.fish', '.ksh', '.command', '.js', '.jsx', '.mjs',
                           '.cjs', '.ts', '.tsx', '.rb', '.pl', '.php', '.lua', '.r', '.ps1', '.swift', '.applescript'))
TEXT_SKIPPED = frozenset(('.git', '.hg', '.svn', 'node_modules', 'dist', 'build', '.next', '.turbo', '.venv', 'venv',
                          'vendor', 'site-packages', '.tox', '.nox', '.pnpm-store', '.yarn', 'bower_components', '.vite'))
TEXT_LIMIT = 1024 * 1024


def refs_in(text):
    """PR URLs, 40-hex commits and results/, scratch/ or KEEP paths in text, in order and without repeats."""
    home = str(Path.home())
    found = []
    for match in REF.finditer(text or ''):
        value = match.group(0)
        value = value.rstrip('.:*_') if value.startswith('https://') else value.rstrip('.:*_/')
        folder = FOLDER.search(value)
        if folder and not value.startswith('https://'):
            value = value[folder.start():]
        elif not value.startswith('https://') and 'KEEP/' in value:
            value = value.removeprefix('dir:')
            value = '~' + value[len(home):] if home != '/' and value.startswith(home + '/') else value
        variants = (value, value.rstrip('.:*_/!?')) if folder else (value,)
        for ref in variants:
            if len(ref) <= 300 and ref not in found:
                found.append(ref)
    return found


def folder_refs(text, skip=None):
    """The results/ and scratch/ job folder paths that text names, except those of job `skip`.
    Cleanup keeps each one while the job that holds the reference is open."""
    return [value for value in refs_in(text) if (match := FOLDER.match(value)) and match[1] != str(skip)]


def text_refs(root, since, skip=None, *, markdown=True):
    """Job folder paths in scripts, executables with a #! line and optionally Markdown files
    under root that changed at or after `since`. Read at most TEXT_LIMIT bytes per file."""
    found = []
    if Path(root).is_symlink():
        return found
    for base, dirs, names in os.walk(root):
        dirs[:] = [name for name in dirs if name not in TEXT_SKIPPED]
        for name in names:
            pathname = os.path.join(base, name)
            try:
                info = os.lstat(pathname)
                suffix = os.path.splitext(name)[1].lower()
                script_or_markdown = suffix in TEXT_SUFFIXES and (markdown or suffix != '.md')
                if (not stat.S_ISREG(info.st_mode) or info.st_size > TEXT_LIMIT or info.st_ctime < since
                        or not script_or_markdown and not info.st_mode & 0o111):
                    continue
                fd = os.open(pathname, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                with os.fdopen(fd, 'rb') as handle:
                    data = handle.read(TEXT_LIMIT)
            except OSError:
                continue
            if not script_or_markdown and not data.startswith(b'#!'):
                continue
            if b'results/task-' in data or b'scratch/task-' in data:
                found.extend(value for value in folder_refs(data.decode('utf-8', 'replace'), skip) if value not in found)
    return found


def add_refs(store, task_id, values, renew=False):
    """Add refs to a job as a set. With renew a ref named again counts from now. The caller holds the write transaction."""
    now, conflict = time.time(), 'UPDATE SET added=max(added,excluded.added)' if renew else 'NOTHING'
    for value in values:
        store.db.execute('INSERT INTO task_refs(task,ref,added) VALUES (?,?,?) ON CONFLICT(task,ref) DO ' + conflict, (task_id, value, now))


def log_command(store, task):
    """The command that prints the full journal of a closed job, or None. `repo@sha` names the archive repository."""
    if not task.get('log'):
        return None
    name = journal_path(Path('.'), task).relative_to('records')
    repo, _, sha = task['log'].rpartition('@')
    archive = store.get('records_archive') or {}
    if repo and archive.get('repo') == repo:
        return 'git --git-dir %s show %s:%s' % (archive['git_dir'], sha, name)
    if repo:
        return 'git -C <clone of %s> show %s:%s' % (repo, sha, name)
    return 'git -C %s show %s:%s' % (store.directory / 'records', sha, name)


HOLDERS = "('open','waiting','interrupted','proposed')"
TEXT_SINCE = 'results_text_since'
TEXT_PASS = 10 * 60


def record_results_text(store):
    """Record the folder refs in each live job's results text, its own folders included, on that job. Read files changed
    since the job's last committed pass started, with 10 s overlap. Read a job in full when it is new to the pass, its
    mark is not a number, or its mark is later than now because the clock stepped back."""
    marks = store.get(TEXT_SINCE, {})
    marks = marks if isinstance(marks, dict) else {}
    jobs = [row[0] for row in store.db.execute('SELECT id FROM tasks WHERE status IN ' + HOLDERS + ' ORDER BY id')]
    started = time.time()
    found = {}
    for job in jobs:
        mark = marks.get(str(job))
        since = mark - 10 if type(mark) in (int, float) and mark <= started else 0
        found[job] = text_refs(store.directory / 'results' / ('task-%d' % job), max(0, since))
    with store.transaction():
        for job, refs in found.items():
            add_refs(store, job, refs)
        store.put(TEXT_SINCE, {str(job): started for job in jobs})


def record_result(store, row):
    task = store.task_get(row['task'])
    with store.transaction():
        store.db.execute('UPDATE worker_ledger_pending SET attempted=? WHERE message=?', (time.time(), row['message']))
    storage = result_storage(store, task)
    payload = json.loads(row['text'])
    full = payload.get('text') or payload.get('error') or ''
    text = final_text(full)
    with store.transaction():
        if not store.db.execute('SELECT 1 FROM worker_ledger_pending WHERE message=?', (row['message'],)).fetchone():
            return
        entries = journal(store, task['id'], kind='result')
        exists = any(entry.get('receipt') == row['message'] for entry in entries)
        if not exists:
            storage.update(result_keep(store, task, entries))
            add_refs(store, task['id'], refs_in(full))
        if exists or system_entry(store, task, 'result', text, worker=row['worker'],
                                  receipt=row['message'], storage=storage):
            store.db.execute('DELETE FROM worker_ledger_pending WHERE message=?', (row['message'],))


def result_entries_in_thread(directory, vault=None, limit=32, text=False):
    """Record due worker results, then the results text of live jobs when a result was due or `text` is set."""
    from .store import Store
    store = Store(Path(directory), existing=True)
    store.vault = vault
    try:
        rows = store.db.execute("""SELECT q.message,q.worker,w.task,m.text FROM worker_ledger_pending q
            JOIN workers w ON w.id=q.worker JOIN messages m ON m.id=q.message WHERE q.attempted<=?
            ORDER BY q.attempted,q.message""", (time.time() - 60,)).fetchall()
        sweeps.run(store, 'result', [dict(row) for row in rows if store.task_get(row['task'])],
                   lambda row: record_result(store, row), area='records', key=lambda row: row['message'],
                   refs=lambda row: {'task': row['task']}, limit=limit)
        if rows or text:
            record_results_text(store)
    finally:
        store.close()


def entry_of(line):
    """One journal line as a dict, or None for a torn or foreign line."""
    try:
        entry = json.loads(line)
    except ValueError:
        return None
    return entry if isinstance(entry, dict) else None


def cap(value, limit, label):
    value = str(value or '')
    if len(value) > limit:
        logger.warning('Record %s truncated', label)
        for label, pattern in records_redact.PATTERNS:
            for match in pattern.finditer(value):
                if label == 'bearer' and not records_redact.opaque_bearer(match.group(0).split()[-1]):
                    continue
                if match.start() < limit < match.end():
                    limit = min(limit, match.start())
        for match in records_redact.ASSIGNMENT.finditer(value):
            if records_redact.opaque(match.group(2)) and match.start(2) < limit < match.end(2):
                limit = min(limit, match.start(2))
        marker = value.rfind('[redacted]', 0, min(len(value), limit + len('[redacted]')))
        if 0 <= marker < limit < marker + len('[redacted]'):
            limit = marker
        return value[:limit]
    return value


def cap_marked(value, limit, label):
    original = str(value or '')
    shortened = cap(original, limit, label)
    return shortened + ('…[+%d chars]' % (len(original) - len(shortened)) if len(shortened) < len(original) else '')


DECISION_LINES = 30


def op_decisions_search(store, ctx, query=None, topic=None, project=None):
    """The decision index: decisions from job closes with their reason, job and date, newest first."""
    where, values = ["c.kind='decision'"], []
    for word in (query or '').split():
        where.append("(c.text LIKE ? ESCAPE '\\' OR c.why LIKE ? ESCAPE '\\' OR t.title LIKE ? ESCAPE '\\')")
        pattern = '%' + re.sub(r'([\\%_])', r'\\\1', word) + '%'
        values += [pattern] * 3
    if topic:
        where.append('t.topic=?')
        values.append(topic)
    if project is not None:
        topics = [row['id'] for row in store.topics() if Path(row.get('cwd') or '').name == project]
        where.append('t.topic IN (%s)' % ','.join('?' * len(topics)) if topics else '0')
        values += topics
    rows = [dict(row) for row in store.db.execute('''SELECT c.text AS decision,c.why,c.task,c.k,t.number,t.topic,t.title,
        COALESCE(i.closed,t.updated) AS closed FROM close_items c JOIN tasks t ON t.id=c.task
        LEFT JOIN task_iterations i ON i.task=c.task AND i.k=c.k WHERE ''' + ' AND '.join(where) +
        ' ORDER BY closed DESC,c.id DESC LIMIT ?', (*values, DECISION_LINES))]
    names = {row['id']: row['name'] for row in store.topics()}
    lines = ['%s %s job %d (%s): %s; why: %s' % (records_format.iso(row['closed'])[:10], names.get(row['topic'], row['topic']), row['task'],
                                               job_number(row['number'], row['k']), row['decision'], row['why'])
             for row in rows]
    return Result(True, '\n'.join(lines) or 'No recorded decision matches.', rows)


def open_count(store, topic):
    return store.db.execute("""SELECT COUNT(*) FROM close_items c JOIN tasks t ON t.id=c.task
        WHERE c.kind='open' AND c.state='open' AND t.topic=?""", (topic,)).fetchone()[0]


def open_item(store, ctx, item):
    """An open item of the caller's chat, for a promotion or a dismissal. Workers cannot settle items."""
    if ctx.source_worker is not None:
        raise Refused('Workers do not settle open items. List follow-ups under Open in your final report.')
    row = store.db.execute("""SELECT c.*,t.topic FROM close_items c JOIN tasks t ON t.id=c.task
        WHERE c.id=? AND c.kind='open'""", (item,)).fetchone()
    if not row:
        raise Refused('Unknown open item %d. List them with open.list.' % item)
    chat = ctx.caller or ctx.topic
    if ctx.source == 'mcp' and chat and chat != row['topic']:
        raise Refused('Open item %d is in another chat.' % item)
    if row['state'] != 'open':
        raise Refused('Open item %d is already %s.' % (item, row['state']))
    return dict(row)


def op_open_list(store, ctx, topic=None):
    rows = [dict(row) for row in store.db.execute("""SELECT c.id,c.task,c.text,t.number,c.k,COALESCE(c.created,i.closed,t.updated) AS since
        FROM close_items c JOIN tasks t ON t.id=c.task LEFT JOIN task_iterations i ON i.task=c.task AND i.k=c.k
        WHERE c.kind='open' AND c.state='open' AND (? IS NULL OR t.topic=?) ORDER BY c.id""", (topic, topic))]
    now = time.time()
    lines = ['%d open items%s.' % (len(rows), ' in this chat' if topic else '')] + [
        'item %d · job %d (%s) · %dd · %s' % (row['id'], row['task'], job_number(row['number'], row['k']),
                                            (now - row['since']) // 86400, row['text']) for row in rows]
    return Result(True, '\n'.join(lines), rows)


def op_open_dismiss(store, ctx, item, why):
    open_item(store, ctx, item)
    with store.transaction():
        store.db.execute("UPDATE close_items SET state='dismissed',why=?,settled=? WHERE id=? AND state='open'",
                         (why.strip(), time.time(), item))
    return Result(True, 'Open item %d dismissed.' % item, {'item': item})
