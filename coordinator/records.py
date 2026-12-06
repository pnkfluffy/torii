"""Job records and comparison with the live index."""

import json
import hashlib
import fcntl
import os
import re
from pathlib import Path
import shutil
import sqlite3
import time
import asyncio
import sys
from urllib.parse import urlsplit

from .failures import internal_detail
from . import problems
from . import records_documents
from . import records_format
from . import records_journal
from . import records_redact


SINGLE = ('chats.yaml', 'ledger.json', 'settings.json', 'rules.json')
TRACKED = (*SINGLE, ':(glob)chat-*/[0-9]*.md', ':(glob)rules/*.md', ':(glob)rules/tags/*.md')
INSTALL = re.compile(r'[a-z][a-z0-9-]{1,30}')
CHUNK = 1000
SYNC_LIMIT = 600
PASS = 3600
GC_AUTO = 1000
ZERO = '0' * 40


def github_repository(remote):
    scp = re.fullmatch(r'(?:[^/@:]+@)?([^/:]+):(.+)', remote) if '://' not in remote else None
    if scp:
        host, path = scp.groups()
    else:
        parsed = urlsplit(remote)
        host, path = parsed.hostname or '', parsed.path.lstrip('/')
    if host.lower().rstrip('.') != 'github.com':
        return None
    path = path.removesuffix('.git')
    if not re.fullmatch(r'[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+', path):
        raise ValueError('Invalid GitHub records remote')
    return path


def remote_host(remote):
    """The host of a remote URL or scp-style address. A local path has the host ''."""
    if '://' in remote:
        return (urlsplit(remote).hostname or '').lower().rstrip('.')
    scp = re.fullmatch(r'(?:[^/@:]+@)?([^/:]+):(.+)', remote)
    return scp.group(1).lower().rstrip('.') if scp else ''


class GitFailed(RuntimeError):
    """A command failed. `detail` holds its error output for `Remote.reason` only; it is never reported."""

    def __init__(self, message, detail=''):
        super().__init__(message)
        self.detail = detail


class PushRefused(ValueError):
    """Torii refused the push. The message is the reason code."""


class Remote:
    """One host of record remotes. A subclass gives `git_env`, `check_private` and `reason`."""

    name = 'remote'
    hosts = ()
    codes = (('auth_failed', r'authentication failed|could not read username|permission denied \(publickey\)|'
                             r'invalid credentials|gh auth login|not logged in'),
             ('rate_limited', r'rate limit'),
             ('forbidden', r'\b403\b|permission to \S+ denied|forbidden'),
             ('not_found', r'not found|does not appear to be a git repository|could not resolve to a repository'),
             ('diverged', r'non-fast-forward|\[rejected\]|fetch first'),
             ('offline', r'could not resolve host|connection (?:refused|timed out|reset)|network is unreachable'))

    def __init__(self, remote):
        self.remote = remote

    def git_env(self):
        """Authentication for git, as environment only. Never on the command line or in `.git/config`."""
        return {}

    def check_private(self, run):
        """Return 'private' only when only the owner's accounts can read the repository."""
        raise PushRefused('not_private')

    def reason(self, error):
        """A short code for a failure. It carries no provider text and no token."""
        if isinstance(error, PushRefused):
            return str(error)
        if isinstance(error, TimeoutError):
            return 'timed_out'
        text = getattr(error, 'detail', '').lower()
        for code, pattern in self.codes:
            if re.search(pattern, text):
                return code
        return 'push_failed'


class GitHubRemote(Remote):
    """GitHub: git uses the Mac's gh login, and `gh repo view` proves that the repository is private."""

    name = 'GitHub'
    hosts = ('github.com',)

    def __init__(self, remote):
        super().__init__(remote)
        self.repository = github_repository(remote)

    def check_private(self, run):
        output, _ = run(['gh', 'repo', 'view', self.repository, '--json', 'visibility', '--jq', '.visibility'])
        return output.strip().lower()


PROVIDERS = (GitHubRemote,)


def provider(remote):
    """The provider for the host of a remote. A host with no provider class is refused."""
    host = remote_host(remote)
    for kind in PROVIDERS:
        if host in kind.hosts:
            return kind(remote)
    raise ValueError('unknown_host')


def group_of(filename):
    match = re.fullmatch(r'(chat-[^/]+/[0-9]+)\.[1-9][0-9]*\.jsonl', filename)
    if match:
        return match[1]
    return filename if filename in SINGLE else filename.rsplit('.', 1)[0]


def commit_message(group, content):
    docs = records_documents.documents()
    if docs and docs.owns(group):
        return docs.commit_message(group, content)
    if group in SINGLE:
        return group.split('.')[0]
    data = records_format.front_matter(content)
    status = str(data.get('status') or 'unknown')
    stage = ' ' + str(data['stage']) if data.get('stage') else ''
    title = ' '.join(str(data.get('title') or '').split())[:60]
    return 'job %s %s%s: %s' % (data.get('id', group.rsplit('/', 1)[-1]), status, stage, title)


def pass_message(groups, current, previous, files):
    """One commit for a pass: the subject counts the jobs that closed since the last commit, the body has a line per group."""
    closes = sum(1 for group in groups if group.startswith('chat-') and records_format.front_matter(current(group)).get('status') in records_documents.CLOSED
                 and records_format.front_matter(previous(group)).get('status') not in records_documents.CLOSED)
    subject = 'Close %d job%s' % (closes, '' if closes == 1 else 's') if closes else 'Update %d file%s' % (
        files, '' if files == 1 else 's')
    return subject + '\n\n' + '\n'.join(commit_message(group, current(group)) for group in groups)


def check_drift(directory, values, config_values=None):
    from .scrub import Scrubber
    from .store import Store
    store = Store(Path(directory), existing=True)
    try:
        now = time.time()
        if now - (store.get('records_drift_checked', 0) or 0) < 86400:
            return
        known = Scrubber.of((value, '[token]') for value in values)
        config_known = Scrubber.of((value, '[token]') for value in (config_values if config_values is not None else values))
        try:
            result = records_documents.check(store, known, config_known)
        except (OSError, ValueError, sqlite3.Error) as error:
            problems.record(store, 'records', 'drift-check-failed', type(error).__name__, every=3600)
            return
        if result['count']:
            problems.record(store, 'records', 'drift', '%d differences' % result['count'], every=86400)
            records_documents.write_closes(store, known=known)
            records_documents.write_config(store, config_known)
            records_documents.write_chats(store)
        with store.transaction():
            store.put('records_drift_checked', now)
    finally:
        store.close()


def sync(directory, remote=None, install=None, push=False, known=(), known_seen=False, drift=False, config_known=None):
    """Commit changed records in place in one commit (one per CHUNK groups), and push to install/<name> when asked.

    A staged job that matches a scan pattern, gitleaks or a known token value stays uncommitted.
    A push needs a provider, gitleaks, a private repository, a remote branch that HEAD contains, and a clean
    scan of each unpushed commit (the full history before the first push) by gitleaks and for the known values.
    With `known_seen` false the known values are checked over the full history, because a value can join the vault
    after its commit. A new records repository adopts install/<name> only when each job id there has this
    install's uid."""
    import subprocess

    directory = Path(directory)
    try:
        host = provider(remote) if remote else None
        unknown = None
    except ValueError:
        host, unknown = None, 'unknown_host'
    if remote and not (install and INSTALL.fullmatch(install)):
        host, unknown = None, 'install_missing'
    branch = 'refs/heads/install/%s' % install
    tracking = 'refs/remotes/origin/install/%s' % install
    root = directory / 'records'
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    deadline = time.monotonic() + SYNC_LIMIT
    env = dict(os.environ, GIT_TERMINAL_PROMPT='0', GIT_CONFIG_NOSYSTEM='1')
    env.pop('GITLEAKS_CONFIG', None)
    env['GITLEAKS_CONFIG_TOML'] = '[extend]\nuseDefault = true\n'
    env.update(GIT_AUTHOR_NAME='Torii', GIT_COMMITTER_NAME='Torii',
               GIT_AUTHOR_EMAIL='torii@localhost', GIT_COMMITTER_EMAIL='torii@localhost')
    pins = (('log.showRoot', 'true'), ('color.ui', 'never'), ('color.diff', 'never'), ('diff.renames', 'true'))
    first = int(env.get('GIT_CONFIG_COUNT') or 0)
    for index, (key, value) in enumerate(pins, first):
        env['GIT_CONFIG_KEY_%d' % index], env['GIT_CONFIG_VALUE_%d' % index] = key, value
    env['GIT_CONFIG_COUNT'] = str(first + len(pins))

    def run(command, allowed=(0,), input_data=None, extra=None, binary=False, limit=180, errors=False):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('Records commit ran past its time limit')
        result = subprocess.run(command, cwd=root, env=dict(env, **(extra or {})), stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, timeout=min(limit, remaining), input=input_data)
        if result.returncode not in allowed:
            raise GitFailed('Failed: ' + command[0], result.stderr.decode('utf-8', errors='replace')[-2000:])
        output = result.stdout if binary else result.stdout.decode('utf-8', errors='replace')
        if errors:
            return output, result.returncode, result.stderr.decode('utf-8', errors='replace')
        return output, result.returncode

    def git(*args, allowed=(0,), input_data=None, extra=None):
        output, code = run(['git', '-c', 'core.hooksPath=/dev/null', '-c', 'commit.gpgsign=false', *args],
                           allowed, input_data, extra)
        return output.strip('\n'), code

    def network(*args, allowed=(0,)):
        return git(*args, allowed=allowed, extra=host.git_env())

    def origin():
        current, absent = git('remote', 'get-url', 'origin', allowed=(0, 2))
        if absent:
            git('remote', 'add', 'origin', remote)
        elif current != remote:
            git('remote', 'set-url', 'origin', remote)

    def remote_head():
        listing, code = network('ls-remote', '--exit-code', 'origin', branch, allowed=(0, 2))
        return listing.split()[0] if not code and listing else None

    def leaks(span):
        """Run gitleaks on the commits of `span` and return the first finding that blocks, or None.
        Gitleaks exits 0 on some git errors, so its commit count must equal git's own count of the commits
        it scans: those whose `git log -p` diff has a hunk in a file that is not deleted. Merges and commits
        that only delete files, rename or change modes have none. A binary file counts here but gitleaks
        reads only archives, so a binary commit refuses the push rather than pass unscanned. Torii writes
        only single-parent commits, and gitleaks cannot see content added in a merge, so a merge refuses.
        The env pins the log config that gitleaks' git inherits, so repo or global config cannot hide
        the root commit or colour the diff."""
        merges, _ = git('rev-list', '--merges', '--count', span)
        if int(merges):
            raise PushRefused('scan_incomplete')
        report, code, errors = run([scanner, 'git', '--log-opts=' + span, '--redact=100', '--no-banner', '--no-color',
                                    '--ignore-gitleaks-allow', '--gitleaks-ignore-path=/dev/null', '--report-format=json',
                                    '--report-path=-', str(root)], allowed=(0, 1), limit=SYNC_LIMIT, errors=True)
        counted = re.findall(r'\b(\d+) commits scanned', errors)
        if not counted or int(counted[-1]) != scanned_commits(span):
            raise PushRefused('scan_incomplete')
        if not code:
            return None
        findings = json.loads(report)
        if not isinstance(findings, list) or not findings:
            raise RuntimeError('Gitleaks returned no findings for a failed scan')
        specs = ['%s:%s' % (item.get('Commit'), item.get('File')) for item in findings]
        content = blobs([spec for spec in specs if not spec.startswith('None:')])
        for item, spec in zip(findings, specs):
            if records_redact.gitleaks_blocked(json.dumps([item]), lambda finding: content.get(spec) or ''):
                return item.get('File', 'unknown file')
        return None

    def scanned_commits(span):
        """How many commits of `span` gitleaks 8 must scan: each with a changed line or a binary file
        outside the files it deletes. Gitleaks counts a commit when it reads a hunk of such a file."""
        listing, _ = git('log', '--format=tformat:commit', '--numstat', '--diff-filter=d', span)
        commits, current = 0, False
        for line in listing.splitlines():
            if line == 'commit':
                current = False
            elif line and not current:
                added, deleted, _ = line.split('\t', 2)
                if (added, deleted) != ('0', '0'):
                    commits, current = commits + 1, True
        return commits

    def blobs(specs):
        """Read many objects with one cat-file. A missing object reads as None."""
        if not specs:
            return {}
        output, _ = run(['git', 'cat-file', '--batch'], input_data=''.join(spec + '\n' for spec in specs).encode(), binary=True)
        values, position = {}, 0
        for spec in specs:
            end = output.index(b'\n', position)
            header = output[position:end].split()
            position = end + 1
            if len(header) != 3 or header[1] != b'blob':
                values[spec] = None
                continue
            size = int(header[2])
            values[spec] = output[position:position + size].decode('utf-8', errors='replace')
            position += size + 1
        return values

    def known_in(span):
        """The first file whose blob in `span` holds a known value, or None. The values stay in memory."""
        if not known:
            return None
        listing, _ = git('rev-list', '--objects', '--filter=object:type=blob', *span)
        found = [line.split(' ', 1) for line in listing.splitlines() if ' ' in line]
        for start in range(0, len(found), CHUNK):
            part = found[start:start + CHUNK]
            content = blobs([sha for sha, _ in part])
            for sha, name in part:
                if any(form in (content[sha] or '') for form in known):
                    return name
        return None

    def taken():
        """True when a job record on install/<name> has a job id that this install's store gives another uid."""
        listing, _ = git('ls-tree', '-r', '-z', '--name-only', tracking)
        paths = [name for name in listing.split('\0') if re.fullmatch(r'chat-[^/]+/[0-9]+(?:\.[0-9]+)?\.md', name)]
        theirs = {}
        for start in range(0, len(paths), CHUNK):
            for text in blobs([tracking + ':' + name for name in paths[start:start + CHUNK]]).values():
                data = records_format.front_matter(text or '')
                theirs[data.get('id')] = data.get('uid')
        if not theirs:
            return False
        database = sqlite3.connect((directory / 'state.sqlite').as_uri() + '?mode=ro', uri=True)
        try:
            ours = dict(database.execute('SELECT id,uid FROM tasks'))
        finally:
            database.close()
        return any(ours.get(job) != uid for job, uid in theirs.items())

    def index_info(entries):
        return ''.join('%s %s\t%s\0' % ((mode, sha, name) if sha != ZERO else ('0', ZERO, name))
                       for mode, sha, name in entries).encode()

    def leave_tree():
        """Once per repository: the journals and the records of jobs that are not closed leave the tree and the
        folder in one commit. History keeps them; the state database holds them."""
        marker = root / '.git' / 'torii-open-left'
        if marker.exists():
            return
        names = sorted(str(item.relative_to(root)) for item in root.glob('chat-*/*.jsonl'))
        names += sorted(str(item.relative_to(root)) for item in root.glob('chat-*/*.md')
                        if records_format.front_matter(item.read_text(encoding='utf-8', errors='replace')).get('status') not in records_documents.CLOSED)
        head, missing = git('rev-parse', '--verify', '-q', 'HEAD', allowed=(0, 1))
        listing, _ = git('ls-files', '-z') if names else ('', 0)
        tracked = sorted(set(names).intersection(listing.split('\0')))
        if tracked and not missing:
            paths = ''.join(name + '\0' for name in tracked).encode()
            index = {'GIT_INDEX_FILE': str(root / '.git' / ('torii-index-%d' % os.getpid()))}
            git('read-tree', head, extra=index)
            git('update-index', '-z', '--force-remove', '--stdin', input_data=paths, extra=index)
            tree, _ = git('write-tree', extra=index)
            commit, _ = git('commit-tree', tree, '-p', head, '-m', 'Open jobs and journals leave the tree')
            git('update-ref', 'HEAD', commit, head)
            git('update-index', '-z', '--force-remove', '--stdin', input_data=paths)
            Path(index['GIT_INDEX_FILE']).unlink(missing_ok=True)
            result['commits'] += 1
        for name in names:
            (root / name).unlink(missing_ok=True)
        marker.touch()

    def restore_missing():
        deleted, _ = git('ls-files', '--deleted', '-z')
        paths = [name for name in deleted.split('\0') if name]
        if paths:
            git('checkout', '--', *paths)
        return paths

    scanner = shutil.which('gitleaks')
    with (directory / 'records-sync.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        recover = root / '.git' / 'torii-recover'
        if not (root / '.git').exists():
            git('init', '-q', '-b', 'main')
            if host:
                recover.touch()
        if not (root / '.git').is_dir() or (root / '.git').is_symlink():
            raise ValueError('Records repository must own its Git directory')
        for stale in [root / '.git' / 'index.lock', root / '.git' / 'HEAD.lock', root / '.git' / 'packed-refs.lock',
                      root / '.git' / 'config.lock', *(root / '.git' / 'refs').rglob('*.lock')]:
            try:
                if time.time() - stale.stat().st_mtime > 600:
                    stale.unlink()
            except FileNotFoundError:
                pass
        for leftover in (root / '.git').glob('torii-index*'):
            leftover.unlink(missing_ok=True)
        result = {'commits': 0, 'blocked': [], 'restored': []}
        if recover.exists() and host and (push or not recover.read_text()):
            origin()
            head = remote_head()
            if head:
                network('fetch', '-q', 'origin', '+%s:%s' % (branch, tracking))
            if head and taken():
                git('update-ref', '-d', tracking)
                recover.write_text('install_name_taken\n')
                result['install_taken'] = True
            elif head:
                git('reset', '-q', '--mixed', tracking)
                result['recovered'] = head
                with records_journal.write_lock(directory):
                    restore_missing()
            if not result.get('install_taken'):
                recover.unlink()
        if install:
            ledger = json.dumps({'format': 2, 'install': install}) + '\n'
            try:
                current = (root / 'ledger.json').read_text(encoding='utf-8')
            except (OSError, UnicodeError):
                current = None
            if current != ledger:
                records_documents.replace(root / 'ledger.json', ledger)
        with records_journal.write_lock(directory):
            if not result.get('recovered'):
                result['restored'] = restore_missing()
        if drift and (directory / 'state.sqlite').is_file():
            check_drift(directory, known, config_known)
        leave_tree()
        docs = records_documents.documents()
        changed, _ = git('ls-files', '-z', '--others', '--modified', '--', *TRACKED, *(docs.TRACKED if docs else ()))
        if changed.strip('\0'):
            git('add', '--ignore-removal', '--pathspec-from-file=-', '--pathspec-file-nul', input_data=changed.encode())
        raw, _ = git('diff', '--cached', '--raw', '-z', '--no-renames', '--no-abbrev')
        fields = raw.split('\0')
        staged = {}
        for meta, filename in zip(fields[0::2], fields[1::2]):
            old_mode, new_mode, old_sha, new_sha = meta.lstrip(':').split()[:4]
            staged[filename] = ((old_mode, old_sha, filename), (new_mode, new_sha, filename))
        groups = {}
        for filename in staged:
            groups.setdefault(group_of(filename), []).append(filename)
        head, missing = git('rev-parse', '--verify', '-q', 'HEAD', allowed=(0, 1))
        order = sorted(groups)
        scratch = {'GIT_INDEX_FILE': str(root / '.git' / ('torii-index-%d' % os.getpid()))}
        try:
            while order:
                if result['commits'] and deadline - time.monotonic() < SYNC_LIMIT / 4:
                    break
                chunk, order = order[:CHUNK], order[CHUNK:]
                files = [name for group in chunk for name in groups[group]]
                specs = [staged[name][1][1] for name in files] + (
                    [] if missing else ['HEAD:' + group + '.md' for group in chunk])
                content = blobs(specs)
                text = {name: content[staged[name][1][1]] or '' for name in files}
                blocked = {group for group in chunk if any(
                    records_redact.scan_content(text[name], name) or any(form in text[name] for form in known) for name in groups[group])}
                git('read-tree', *(('--empty',) if missing else (head,)), extra=scratch)
                git('update-index', '-z', '--index-info', input_data=index_info(staged[name][1] for name in files),
                    extra=scratch)
                if scanner:
                    report, code = run([scanner, 'git', '--staged', '--redact=100', '--no-banner', '--no-color',
                                        '--ignore-gitleaks-allow', '--gitleaks-ignore-path=/dev/null', '--report-format=json',
                                        '--report-path=-', str(root)], allowed=(0, 1), extra=scratch)
                    if code:
                        findings = json.loads(report)
                        if not isinstance(findings, list) or not findings:
                            raise RuntimeError('Gitleaks returned no findings for a failed scan')
                        for finding in findings:
                            name = finding.get('File', '')
                            if records_redact.gitleaks_blocked(json.dumps([finding]), lambda item: text.get(item.get('File'), '')):
                                group = group_of(name)
                                if group not in chunk:
                                    raise RuntimeError('Gitleaks reported an unknown file')
                                blocked.add(group)
                for group in sorted(blocked):
                    git('reset', '-q', '--', *groups[group])
                    result['blocked'].append(group)
                chunk = [group for group in chunk if group not in blocked]
                if not chunk:
                    continue
                if blocked:
                    git('update-index', '-z', '--index-info', extra=scratch, input_data=index_info(
                        staged[name][0] for group in blocked for name in groups[group]))
                message = 'Import records' if missing else pass_message(
                    chunk, lambda group: text.get(group + '.md') or content.get('HEAD:' + group + '.md') or '',
                    lambda group: content.get('HEAD:' + group + '.md') or '',
                    sum(len(groups[group]) for group in chunk))
                tree, _ = git('write-tree', extra=scratch)
                commit, _ = git('commit-tree', tree, *(() if missing else ('-p', head)), '-m', message)
                git('update-ref', 'HEAD', commit, '' if missing else head)
                head, missing = commit, False
                result['commits'] += 1
        finally:
            Path(scratch['GIT_INDEX_FILE']).unlink(missing_ok=True)
        if result['commits']:
            try:
                counts, _ = git('count-objects', '-v')
                if int(dict(line.split(': ', 1) for line in counts.splitlines())['count']) > GC_AUTO:
                    git('repack', '-d', '-q')
                git('-c', 'gc.autoDetach=false', 'gc', '--auto', '--quiet')
            except (OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError):
                result['gc_failed'] = True
        head, missing = git('rev-parse', '--verify', '-q', 'HEAD', allowed=(0, 1))
        result['sha'] = None if missing else head
        if missing or not remote:
            return result
        _, untracked = git('rev-parse', '--verify', '-q', tracking, allowed=(0, 1))
        count, _ = git('rev-list', '--count', 'HEAD' if untracked else tracking + '..HEAD')
        result['ahead'] = int(count)
        if not push or not result['ahead']:
            return result
        try:
            if not host:
                raise PushRefused(unknown)
            if recover.exists():
                raise PushRefused('install_name_taken')
            others, _ = git('for-each-ref', '--format=%(refname)', 'refs/torii/install/')
            if any(name != 'refs/torii/install/' + install for name in others.split()):
                raise PushRefused('install_changed')
            if not scanner:
                raise PushRefused('gitleaks_missing')
            origin()
            if host.check_private(run) != 'private':
                raise PushRefused('not_private')
            current = remote_head()
            if current:
                _, absent = git('cat-file', '-e', current + '^{commit}', allowed=(0, 1, 128))
                if absent:
                    network('fetch', '-q', 'origin', branch)
                _, behind = git('merge-base', '--is-ancestor', current, 'HEAD', allowed=(0, 1, 128))
                if behind:
                    raise PushRefused('diverged')
            _, unscanned = git('rev-parse', '--verify', '-q', 'refs/torii/scanned', allowed=(0, 1))
            found = leaks(head if unscanned else 'refs/torii/scanned..' + head) or known_in(
                [head] if unscanned or not known_seen else [head, '^refs/torii/scanned'])
            if found:
                result['history_blocked'] = found
                raise PushRefused('secret_in_history')
            git('update-ref', 'refs/torii/scanned', head)
            result['known_scanned'] = True
            network('push', '-q', 'origin', 'HEAD:' + branch)
        except (ValueError, RuntimeError, OSError, subprocess.SubprocessError) as error:
            result['push_error'] = host.reason(error) if host else str(error)
            return result
        git('update-ref', tracking, head)
        git('update-ref', 'refs/torii/install/' + install, head)
        result.update(ahead=0, pushed=records_format.timestamp(time.time()))
        return result


async def sync_async(directory, remote=None, install=None, push=False, known=(), known_seen=False, drift=False,
                     config_known=None):
    process = await asyncio.create_subprocess_exec(sys.executable, '-m', 'coordinator.records',
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
    payload = json.dumps([str(directory), remote, install, push, list(known), known_seen, drift, config_known]).encode()
    try:
        output, _ = await process.communicate(payload)
    except BaseException:
        if process.returncode is None:
            process.kill()
            await process.wait()
        raise
    if process.returncode:
        raise RuntimeError('Records commit subprocess failed')
    result = json.loads(output)
    if 'error' in result:
        raise RuntimeError('Records commit failed: ' + str(result['error']))
    return result


CLEAN_STEP = ('to clean it: rotate the value, remove it from that file, delete branch install/%s on the remote '
              'if it is there, then move records/.git to the Trash')
TAKEN_STEP = 'another install uses install/%s; choose another name with records.sync enabled=true install=NAME'


async def commit_tick(store, state):
    """One pass: commit changed records, push when ahead, and keep status and problem rows current.
    `state['wait']` is the delay to the next pass: PASS, or a doubling retry after a failed pass or push.
    A vault that cannot load refuses the push. The known values pass a full-history check once per process
    and again whenever they change."""
    remote = store.get('records_sync_remote') if store.get('records_sync', False) is True else None
    install = store.get('records_sync_install')
    push = bool(remote and install)
    status = store.get('records_sync_status', {})
    try:
        from .store import _known_token_scrubber
        from .vault import VaultError
        records_documents.write_closes(store)
        records_documents.write_chats(store)
        try:
            known, vault_failed = [form for form, _ in _known_token_scrubber(store.vault, strict=True).forms], False
            config_known = [form for form, _ in _known_token_scrubber(store.vault, strict=True, min_length=1).forms]
        except VaultError:
            known, vault_failed = [form for form, _ in _known_token_scrubber(store.vault).forms], True
        if not vault_failed:
            from .scrub import Scrubber
            scrubber = Scrubber.of((value, '[token]') for value in config_known)
            try:
                files = records_documents.config_files(store, scrubber)
                fingerprint = hashlib.sha256(json.dumps(files, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
                if store.get('records_config_projection') != fingerprint:
                    records_documents.write_config(store, scrubber)
                    with store.db:
                        store.put('records_config_projection', fingerprint)
            except (OSError, ValueError, UnicodeError) as error:
                problems.record(store, 'records', 'config-failed', type(error).__name__, every=3600)
        digest = hashlib.sha256('\0'.join(sorted(known)).encode()).hexdigest()
        result = await sync_async(store.directory, remote, install, push and not vault_failed, known,
                                  state.get('known_seen') == digest, not vault_failed, config_known if not vault_failed else None)
        if push and vault_failed and result.get('ahead'):
            result['push_error'] = 'vault_unavailable'
    except Exception as error:
        retry = state.get('retry', 60)
        state.update(wait=retry, retry=min(retry * 2, PASS))
        status['error'] = 'commit failed; retrying'
        with store.db:
            store.put('records_sync_status', status)
        problems.record(store, 'records', 'commit-failed', internal_detail(error), every=3600)
        return None
    state.update(wait=PASS, retry=60)
    if push:
        if result.get('push_error'):
            retry = state.get('push_retry', 60)
            state.update(wait=retry, push_retry=min(retry * 2, PASS))
            code = {'diverged': 'push-diverged', 'secret_in_history': 'push-blocked',
                    'install_name_taken': 'install-name-taken'}.get(result['push_error'], 'push-failed')
            detail = result['push_error']
            if result.get('history_blocked'):
                detail = '%s: %s' % (result['history_blocked'], CLEAN_STEP % install)
            elif detail == 'install_name_taken':
                detail = TAKEN_STEP % install
            problems.record(store, 'records', code, detail, every=3600)
        else:
            state['push_retry'] = 60
        if result.get('known_scanned'):
            state['known_seen'] = digest
    for path in result.get('blocked', []):
        problems.record(store, 'records', 'commit-blocked', path, every=3600)
    for path in result.get('restored', []):
        problems.record(store, 'records', 'record-restored', path, every=3600)
    if result.get('recovered'):
        problems.record(store, 'records', 'records-recovered', 'install/%s at %s' % (install, result['recovered'][:12]))
    if result.get('gc_failed'):
        problems.record(store, 'records', 'gc-failed', 'git gc --auto failed or timed out', every=3600)
    status.pop('error', None)
    status.update(sha=result.get('sha'), blocked=result.get('blocked', []), ahead=result.get('ahead'))
    if result.get('commits'):
        status['last_commit'] = records_format.timestamp(time.time())
    if result.get('pushed'):
        status['last_push'] = result['pushed']
    if result.get('push_error'):
        status['error'] = 'push failed: ' + result['push_error']
    with store.db:
        store.put('records_sync_status', status)
    return result


if __name__ == '__main__':
    try:
        response = sync(*json.load(sys.stdin))
    except Exception as error:
        response = {'error': type(error).__name__}
    print(json.dumps(response))
