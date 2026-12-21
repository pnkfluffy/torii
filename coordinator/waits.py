"""Durable triggers, their waiting jobs, and the owner's pending decisions."""

from datetime import datetime, timezone
from pathlib import Path
import asyncio
import hashlib
import json
import math
import re
import time
import uuid

from . import polls, pr_waits, problems, sweeps
from .buttons import check as check_buttons, completion, finished, wait_keyboard
from .control_api import WAIT_KINDS


COMMIT = re.compile(r'[a-fA-F0-9]{40,64}\Z')
SIGNAL = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.:-]{0,199}\Z')
LIVE_WORKER = """SELECT 1 FROM workers WHERE task=?
    AND status IN ('queued','running','waiting_for_secret','waiting_for_quota')"""
FIXED_SIGNALS = frozenset(('topic.closed', 'worker.reattached', 'service.started', 'update.landed'))


WAIT_BUTTON = re.compile(r'wait:([0-9]{1,18}):([0-9]{1,18})\Z')
EVERY_MIN = 5 * 60
EVERY_MAX = 30 * 24 * 3600
EVERY_UNITS = {'': 1, 's': 1, 'm': 60, 'h': 3600, 'd': 86400}
EVERY = re.compile(r'([1-9][0-9]{0,7})([smhd]?)\Z')


def install_schema(store):
    store.db.execute('''CREATE TABLE IF NOT EXISTS waits (
        id INTEGER PRIMARY KEY, kind TEXT NOT NULL
            CHECK(kind IN ('owner','time','job','pr','torii_update','signal')), key TEXT NOT NULL,
        topic TEXT NOT NULL REFERENCES topics(id), ask TEXT NOT NULL,
        detail TEXT NOT NULL DEFAULT '{}', ask_outbox INTEGER REFERENCES outbox(id),
        state TEXT NOT NULL DEFAULT 'armed' CHECK(state IN ('armed','fired','cancelled')),
        outcome TEXT, fired_by TEXT, reason TEXT, next_check REAL,
        checks INTEGER NOT NULL DEFAULT 0, created REAL NOT NULL, updated REAL NOT NULL,
        source_worker INTEGER REFERENCES workers(id))''')
    store.db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS waits_armed_key
        ON waits(key,COALESCE(source_worker,0)) WHERE state='armed'""")
    store.db.execute('''CREATE INDEX IF NOT EXISTS waits_due ON waits(next_check)
        WHERE state='armed' AND next_check IS NOT NULL''')
    store.db.execute('''CREATE TABLE IF NOT EXISTS wait_jobs (
        wait INTEGER NOT NULL REFERENCES waits(id), task INTEGER NOT NULL REFERENCES tasks(id),
        blocking INTEGER NOT NULL DEFAULT 1 CHECK(blocking IN (0,1)),
        created REAL NOT NULL, PRIMARY KEY(wait,task))''')
    store.db.execute('CREATE INDEX IF NOT EXISTS wait_jobs_task ON wait_jobs(task,wait)')
    store.db.execute('''CREATE TABLE IF NOT EXISTS wait_pending_fires (
        wait INTEGER PRIMARY KEY REFERENCES waits(id), arguments TEXT NOT NULL)''')
    store.db.execute('''CREATE TABLE IF NOT EXISTS task_wait_wakes (
        task INTEGER PRIMARY KEY REFERENCES tasks(id), message INTEGER NOT NULL REFERENCES messages(id),
        wait INTEGER REFERENCES waits(id), reason TEXT)''')
    store.db.execute('''CREATE TRIGGER IF NOT EXISTS task_wait_wake_end AFTER UPDATE OF status ON tasks
        WHEN NEW.status!='open' BEGIN DELETE FROM task_wait_wakes WHERE task=NEW.id; END''')
    store.db.execute('''CREATE TRIGGER IF NOT EXISTS task_wait_wake_worker AFTER INSERT ON workers
        WHEN EXISTS (SELECT 1 FROM task_wait_wakes WHERE task=NEW.task)
        BEGIN
            INSERT INTO task_iterations(task,k,opened,opened_by,origin,wait,reason)
            SELECT t.id,t.iteration+1,MAX(t.updated,NEW.created),'wait',w.message,w.wait,w.reason
            FROM tasks t JOIN task_wait_wakes w ON w.task=t.id WHERE t.id=NEW.task;
            UPDATE tasks SET iteration=iteration+1,updated=MAX(updated,NEW.created) WHERE id=NEW.task;
            UPDATE workers SET iteration=(SELECT iteration FROM tasks WHERE id=NEW.task) WHERE id=NEW.id;
            DELETE FROM task_wait_wakes WHERE task=NEW.task;
        END''')


def _callback(store, topic, text):
    now = time.time()
    return store.db.execute('''INSERT INTO messages(topic,kind,text,created,updated)
        VALUES (?,'callback',?,?,?)''', (topic, text, now, now)).lastrowid


def _at(value):
    try:
        date = datetime.fromisoformat(value.replace('Z', '+00:00'))
        if date.tzinfo is None:
            raise ValueError()
        return date.astimezone(timezone.utc).timestamp()
    except (ValueError, OverflowError, AttributeError):
        raise ValueError('at must be an ISO 8601 date with a timezone.') from None


def parse_every(text, minimum=EVERY_MIN, maximum=EVERY_MAX):
    """Seconds for a period such as 300, 90m, 1h or 1d, between `minimum` and `maximum`."""
    if type(text) is int:
        seconds = text
    elif isinstance(text, str):
        match = EVERY.fullmatch(text.strip().lower())
        if not match:
            raise ValueError('every must be a whole number of seconds or a number with s, m, h or d, such as 1h or 1d.')
        seconds = int(match.group(1)) * EVERY_UNITS[match.group(2)]
    else:
        raise ValueError('every must be a whole number of seconds or a number with s, m, h or d, such as 1h or 1d.')
    if seconds < minimum:
        raise ValueError('every must be at least %d minutes.' % (minimum // 60))
    if seconds > maximum:
        raise ValueError('every must be at most %d days.' % (maximum // 86400))
    return seconds


def next_occurrence(at, every, now):
    """The first time `at + k * every` (k >= 0) strictly after `now`."""
    if every <= 0 or not all(map(math.isfinite, (at, every, now))):
        raise ValueError('at, every and now must be finite and every positive.')
    if at > now:
        return at
    steps = math.floor((now - at) / every) + 1
    candidate = at + steps * every
    while candidate <= now:
        candidate += every
    while candidate - every > now and candidate - every >= at:
        candidate -= every
    return candidate


def _format_every(seconds):
    for unit, size in (('d', 86400), ('h', 3600), ('m', 60), ('s', 1)):
        if seconds % size == 0:
            return '%d%s' % (seconds // size, unit)
    return '%ds' % seconds


def _repeat_suffix(item):
    detail = item.get('detail') or {}
    every = detail.get('every')
    if type(every) is not int or every <= 0:
        return ''
    return ' Repeats every %s, next %s.' % (_format_every(every), detail.get('at') or '')


def _short(text, limit):
    text = ' '.join(text.split())
    return text if len(text) <= limit else text[:limit - 1] + '…'


LOST_TIMER_LIMIT = 5


def _future_time_at(detail, now):
    at = detail.get('at')
    if not isinstance(at, str):
        return None
    try:
        return at if _at(at) > now else None
    except ValueError:
        return None


def _lost_timer_notice(job, lost):
    from .control_api import job_number
    noun = 'timer that was' if len(lost) == 1 else 'timers that were'
    lines = ['Job %s reopened. This cancelled %d %s still due:' % (
        job_number(job['number'], job['iteration']), len(lost), noun)]
    for wait_id, at, ask in lost[:LOST_TIMER_LIMIT]:
        lines.append('wait %d, %s: "%s"' % (wait_id, at, _short(ask, 200)))
    remaining = len(lost) - LOST_TIMER_LIMIT
    if remaining > 0:
        lines.append('and %d more: pending.list' % remaining)
    lines.append('Re-arm it on its own job if it is still needed.' if len(lost) == 1
                 else 'Re-arm each on its own job if it is still needed.')
    return '\n'.join(lines)


def _wait_status(store, item):
    title = ', '.join(job['title'] for job in item['jobs']) or store.topic(item['topic'])['name']
    status = {'armed': 'Waiting', 'fired': 'Ready to continue', 'cancelled': 'No longer waiting'}[item['state']]
    return '%s: %s.' % (title, status)


class WaitStore:
    def wait_get(self, wait):
        row = self.db.execute('SELECT * FROM waits WHERE id=?', (wait,)).fetchone()
        if row is None:
            return None
        result = dict(row)
        result['detail'] = json.loads(result['detail'])
        result['jobs'] = [dict(row) for row in self.db.execute('''SELECT j.wait,j.task,j.blocking,j.created,
            t.number,t.iteration,t.topic,t.status,t.title FROM wait_jobs j JOIN tasks t ON t.id=j.task
            WHERE j.wait=? ORDER BY j.task''', (wait,))]
        return result

    def waits_list(self, topic=None, owner=False):
        rows = self.db.execute('''SELECT id FROM waits WHERE state='armed'
            AND (? IS NULL OR topic=? OR EXISTS (SELECT 1 FROM wait_jobs j JOIN tasks t ON t.id=j.task
                WHERE j.wait=waits.id AND t.topic=?)) AND (?=0 OR kind='owner') ORDER BY id''',
                               (topic, topic, topic, int(owner))).fetchall()
        return [self.wait_get(row['id']) for row in rows]

    def wait_due(self):
        return [self.wait_get(row['id']) for row in self.db.execute('''SELECT id FROM waits
            WHERE state='armed' AND next_check<=? AND (kind='time' OR EXISTS
                (SELECT 1 FROM wait_pending_fires p WHERE p.wait=waits.id)) ORDER BY next_check,id''',
            (time.time(),)).fetchall()]

    def task_wait(self, topic, kind, ask, task=None, key=None, at=None, job=None, on=None,
                  buttons=None, watch=False, pr=None, until=None, commit=None, signal=None, next=None, worker=None, force_reply=None,
                  poll=None, every=None):
        if kind not in WAIT_KINDS:
            raise ValueError('Wait kind must be ' + ', '.join(WAIT_KINDS) + '.')
        if not isinstance(ask, str) or not ask.strip():
            raise ValueError('A wait needs an ask.')
        ask = ask.strip()
        if not self.topic(topic) or self.get('topic_lifecycle:' + topic):
            raise ValueError('This chat is unknown, closing or closed.')
        linked = self.task_get(task) if task is not None else None
        if task is not None and (not linked or linked['topic'] != topic):
            raise ValueError('Unknown job in this chat.')
        supplied = {'at': at, 'every': every, 'job': job, 'on': on, 'buttons': buttons, 'pr': pr, 'force_reply': force_reply or None,
                    'until': until, 'commit': commit, 'signal': signal, 'next': next, 'poll': poll}
        allowed = {'owner': {'buttons', 'force_reply', 'poll'}, 'time': {'at', 'every'}, 'job': {'job', 'on'},
                   'pr': {'pr', 'until', 'next'}, 'torii_update': {'commit'}, 'signal': {'signal'}}
        if any(value is not None and name not in allowed[kind] for name, value in supplied.items()):
            raise ValueError('Unexpected fields for a %s wait.' % kind)
        detail = {}
        next_check = None
        waiter = 'task:%d' % task if task is not None else 'topic:' + topic
        ask_hash = hashlib.sha256(ask.encode('utf-8')).hexdigest()[:12]
        if kind == 'time':
            if any(value is not None for value in (job, on, buttons)):
                raise ValueError('A time wait takes at, not job, on or buttons.')
            seconds = None
            if every is not None:
                if worker is not None:
                    raise ValueError('Workers cannot arm recurring waits.')
                if task is not None:
                    raise ValueError('A recurring wait is chat-level: give topic, not task.')
                seconds = parse_every(every)
            next_check = _at(at)
            at_iso = datetime.fromtimestamp(next_check, timezone.utc).isoformat()
            detail = {'at': at_iso}
            if seconds is not None:
                detail['every'] = seconds
                detail['anchor'] = at_iso
                default_key = 'time:%s:every:%d:%s:%s' % (waiter, seconds, at_iso, ask_hash)
            else:
                default_key = 'time:%s:%s:%s' % (waiter, detail['at'], ask_hash)
        elif kind == 'job':
            target = self.task_get(job) if job is not None else None
            if not target or job == task:
                raise ValueError('A job wait needs another job.')
            if on not in (None, 'done', 'closed') or at is not None or buttons is not None:
                raise ValueError('A job wait takes job and on=done or closed.')
            detail = {'job': job, 'on': on or 'done'}
            default_key = 'job:%s:%d:%s:%s' % (waiter, job, detail['on'], ask_hash)
        elif kind == 'pr':
            self.validate_task_pr(pr)
            from .store import PR
            match = PR.fullmatch(pr)
            if len(match[2]) > 10 or int(match[2]) > 2147483647:
                raise ValueError('PR number is too large.')
            if until not in (None, 'checks', 'merged'):
                raise ValueError('A PR wait needs until=checks or merged.')
            detail = {'url': 'https://github.com/%s/pull/%s' % (match[1].lower(), match[2]),
                      'until': until or 'merged'}
            if next is not None:
                if (not isinstance(next, dict) or next.get('kind') != 'torii_update'
                        or set(next) - {'kind', 'commit'}):
                    raise ValueError('next must declare kind=torii_update and an optional commit.')
                if 'commit' in next and (not isinstance(next['commit'], str) or not COMMIT.fullmatch(next['commit'])):
                    raise ValueError('The follow-up commit must be a full commit hash.')
                detail['next'] = dict(next)
            next_check = time.time()
            default_key = 'pr:%s:%s:%s:%s' % (waiter, detail['url'], detail['until'], ask_hash)
        elif kind == 'torii_update':
            if not isinstance(commit, str) or not COMMIT.fullmatch(commit):
                raise ValueError('A Torii update wait needs a full commit hash.')
            detail = {'commit': commit.lower()}
            default_key = 'update:%s:%s:%s' % (waiter, detail['commit'], ask_hash)
        elif kind == 'signal':
            if not isinstance(signal, str) or not SIGNAL.fullmatch(signal):
                raise ValueError('A signal wait needs a name of 1 to 200 letters, digits, dots, colons, underscores or hyphens.')
            detail = {'name': signal}
            default_key = 'signal:%s:%s:%s' % (waiter, signal, ask_hash)
        else:
            if any(value is not None for value in (at, job, on)):
                raise ValueError('An owner wait takes buttons, not at, job or on.')
            from .formatting import markdown_to_html
            if len(ask) > 4096 or len(markdown_to_html(ask)) > 4096:
                raise ValueError('The owner ask must fit in one Telegram message.')
            if poll is not None and (buttons or force_reply):
                raise ValueError('A poll wait takes no buttons or force_reply.')
            if force_reply and not buttons:
                raise ValueError('force_reply needs buttons.')
            check_buttons(self, buttons or [])
            if poll is not None:
                polls.check(self, ask, poll)
            detail = dict({'buttons': buttons or []}, **({'force_reply': True} if force_reply else {}),
                          **({'poll': poll} if poll is not None else {}))
            default_key = 'owner:%s:%s' % (topic, uuid.uuid4().hex)
        with self.transaction():
            if self.get('topic_lifecycle:' + topic):
                raise ValueError('This chat is closing or closed.')
            linked = self.task_get(task) if task is not None else None
            if watch and (not linked or linked['status'] not in ('done', 'dropped')):
                raise ValueError('A watch needs a done or dropped job.')
            if linked and linked['status'] in ('done', 'dropped') and not watch:
                raise ValueError('A done or dropped job needs a non-blocking watch.')
            if worker is not None and not self.db.execute("""SELECT 1 FROM workers WHERE id=? AND status='running'
                AND NOT EXISTS (SELECT 1 FROM service_requests WHERE op='workers.stop'
                    AND state IN ('queued','sending') AND json_extract(params,'$.worker')=workers.id)""",
                                                          (worker,)).fetchone():
                raise ValueError('This worker is stopping or has ended.')
            if linked and self.db.execute(LIVE_WORKER + ' AND id IS NOT ?', (task, worker)).fetchone():
                raise ValueError('Finish or stop the job worker before waiting.')
            if linked and kind == 'pr' and not watch and detail['until'] == 'merged' and linked['finish'] in (None, 'merged'):
                pr_owner = pr_waits.other_claimant(self, task, detail['url'])
                if pr_owner:
                    raise ValueError('PR #%s belongs to job %d; wait on that job with kind=job or use a chat-level PR wait.'
                                     % (match[2], pr_owner['id']))
            existing = self.db.execute("""SELECT id,kind,ask,detail FROM waits
                WHERE key=? AND source_worker IS ? AND state='armed'""", (key or default_key, worker)).fetchone()
            trigger = json.loads(existing['detail']) if existing else {}
            for name in ('head_sha', 'pending_since', 'not_found', 'arm_checked'):
                trigger.pop(name, None)
            expected = dict(detail)
            if existing and 'every' in trigger and 'every' in expected:
                for name in ('at', 'series'):
                    trigger.pop(name, None)
                    expected.pop(name, None)
            if existing and (existing['kind'] != kind or kind != 'owner' and trigger != expected or (trigger.get('poll') or poll)
                             and (trigger.get('poll'), existing['ask']) != (poll, ask)):
                raise ValueError('That key already names a different trigger.')
            if linked and kind == 'owner' and not watch:
                self._replace_owner_waits(task, existing['id'] if existing else None)
            if task is None and kind == 'owner' and not key:
                for previous in self.waits_list(topic, owner=True):
                    if previous['topic'] == topic and not previous['jobs']:
                        self.wait_cancel(previous['id'], 'replaced by a new ask')
            now = time.time()
            if existing:
                wait = existing['id']
            else:
                wait = self.db.execute('''INSERT INTO waits(kind,key,topic,ask,detail,next_check,created,updated,source_worker)
                    VALUES (?,?,?,?,?,?,?,?,?)''', (kind, key or default_key, topic,
                    ask, json.dumps(detail), next_check, now, now, worker)).lastrowid
                if 'every' in detail:
                    detail['series'] = wait
                    self.db.execute('UPDATE waits SET detail=? WHERE id=?', (json.dumps(detail), wait))
                if kind in ('time', 'pr', 'torii_update'):
                    self.db.execute('''INSERT INTO service_requests(op,params,created,updated)
                        SELECT 'waits.changed','{}',?,? WHERE NOT EXISTS (SELECT 1 FROM service_requests
                            WHERE op='waits.changed' AND state='queued')''', (now, now))
                markup = wait_keyboard(wait, buttons, force_reply) if kind == 'owner' and buttons else None
                if markup:
                    outbox = self.enqueue_report(topic, ask, kind='wait-ask', reply_markup=markup)
                    self.db.execute('UPDATE waits SET ask_outbox=? WHERE id=?', (outbox, wait))
                elif kind == 'owner' and poll:
                    polls.prompt(self, wait, topic, ask, poll)
            if linked:
                nonblocking = watch or kind == 'job' and target['topic'] != topic
                self.db.execute('INSERT OR IGNORE INTO wait_jobs(wait,task,blocking,created) VALUES (?,?,?,?)',
                                (wait, task, int(not nonblocking), now))
                if not nonblocking:
                    self.task_row_write(task, {'status': 'waiting', 'reason': ask.strip(), 'updated': now})
                    self.db.execute('''UPDATE task_iterations SET closed=?,outcome='waiting',reason=?
                        WHERE task=? AND k=? AND closed IS NULL''', (now, ask.strip(), task, linked['iteration']))
                    from .reactions import set_desired
                    round_row = self.task_iterations(task)[-1]
                    set_desired(self, round_row['origin'] or linked['origin'], None)
                    self.wait_task_changed(task, 'waiting')
            if kind == 'job':
                self.wait_task_changed(job, self.task_get(job)['status'])
            self.refresh_owner_waiting()
        return self.wait_get(wait)

    def _replace_owner_waits(self, task, keep):
        rows = self.db.execute('''SELECT w.id FROM waits w JOIN wait_jobs j ON j.wait=w.id
            WHERE j.task=? AND j.blocking=1 AND w.kind='owner' AND w.state='armed'
                AND w.id IS NOT ?''', (task, keep)).fetchall()
        for row in rows:
            count = self.db.execute('SELECT COUNT(*) FROM wait_jobs WHERE wait=?', (row['id'],)).fetchone()[0]
            if count > 1:
                self.db.execute('DELETE FROM wait_jobs WHERE wait=? AND task=?', (row['id'], task))
            else:
                self.wait_cancel(row['id'], 'replaced by a new ask', resume=False)

    def wait_end_blocking(self, task, reason, *, notify=False):
        with self.transaction():
            rows = self.db.execute('''SELECT w.id,w.kind,w.ask,w.detail FROM waits w JOIN wait_jobs j ON j.wait=w.id
                WHERE j.task=? AND j.blocking=1 AND w.state='armed' ORDER BY w.id''', (task,)).fetchall()
            now = time.time()
            lost = []
            for row in rows:
                count = self.db.execute('SELECT COUNT(*) FROM wait_jobs WHERE wait=?', (row['id'],)).fetchone()[0]
                if count > 1:
                    self.db.execute('DELETE FROM wait_jobs WHERE wait=? AND task=?', (row['id'], task))
                else:
                    self.wait_cancel(row['id'], reason, resume=False)
                    if notify and row['kind'] == 'time':
                        at = _future_time_at(json.loads(row['detail']), now)
                        if at is not None:
                            lost.append((row['id'], at, row['ask']))
            if lost:
                job = self.task_get(task)
                if job and not self.get('topic_lifecycle:' + job['topic']):
                    self.message_event(job['topic'], _lost_timer_notice(job, lost), from_name='Torii', preview=False)
            self.refresh_owner_waiting()

    def wait_resume_unblocked(self, reason='The wait ended without another trigger.'):
        with self.transaction():
            rows = self.db.execute('''SELECT t.id,t.topic,t.title FROM tasks t WHERE t.status='waiting'
                AND NOT EXISTS (SELECT 1 FROM wait_jobs j JOIN waits w ON w.id=j.wait
                    WHERE j.task=t.id AND j.blocking=1 AND w.state='armed') ORDER BY t.id''').fetchall()
            for row in rows:
                if self.get('topic_lifecycle:' + row['topic']):
                    continue
                message = _callback(self, row['topic'], '%s is ready for a next step. %s' % (row['title'], reason))
                self.wait_ready(row['id'], message, reason=reason)

    def wait_resolve_task(self, task, message):
        with self.transaction():
            row = self.db.execute('''SELECT w.id FROM waits w JOIN wait_jobs j ON j.wait=w.id
                WHERE j.task=? AND j.blocking=1 AND w.kind='owner' AND w.state='armed'
                ORDER BY w.id LIMIT 1''', (task,)).fetchone()
            if row is None:
                return
            item = self.wait_get(row['id'])
            if len(item['jobs']) == 1:
                self.wait_fire(item['id'], message)
            else:
                self.db.execute('DELETE FROM wait_jobs WHERE wait=? AND task=?', (item['id'], task))
                job = self.wait_open_round(task, message, wait=item['id'], reason='answered')
                _callback(self, job['topic'], '%s opened after your answer. Decide the next step.' % job['title'])
                self.refresh_owner_waiting()

    def _clear_owner_buttons(self, item):
        if item['kind'] != 'owner' or item['ask_outbox'] is None:
            return
        row = self.db.execute('SELECT * FROM outbox WHERE id=?', (item['ask_outbox'],)).fetchone()
        if row is None:
            return
        if not row['delivered']:
            if row['edit_message'] is None:
                self.db.execute('UPDATE outbox SET retired=1 WHERE id=?', (row['id'],))
            return
        if item['detail'].get('poll') and not item['detail'].get('poll_plain'):
            return polls.close(self, item, dict(row))
        if row['reply_markup'] and not finished(row['reply_markup']):
            labels = [[button['text'] for button in line] for line in item['detail']['buttons']]
            markup = completion(labels, item['detail'].get('chosen')) if item['state'] == 'fired' else None
            outbox = self.enqueue_report(item['topic'], row['text'], kind='wait-ask', edit=row['telegram_message'],
                                         reply_markup=markup)
            self.db.execute('UPDATE waits SET ask_outbox=? WHERE id=?', (outbox, item['id']))

    def wait_ready(self, task, message, wait=None, reason=None):
        with self.transaction():
            job = self.task_get(task)
            if job['status'] != 'waiting':
                return job
            self.wait_end_blocking(task, reason or 'job ready', notify=True)
            self.db.execute('INSERT INTO task_wait_wakes(task,message,wait,reason) VALUES (?,?,?,?)',
                            (task, message, wait, reason))
            self.task_row_write(task, {'status': 'open', 'reason': None, 'updated': time.time()})
        return self.task_get(task)

    def wait_open_round(self, task, message, wait=None, opened_by='wait', reason=None):
        with self.transaction():
            job = self.task_get(task)
            self.wait_end_blocking(task, reason or 'job round reopened', notify=True)
            if job['status'] == 'open':
                return job
            now = time.time()
            k = job['iteration'] + 1
            self.db.execute('''INSERT INTO task_iterations(task,k,opened,opened_by,origin,wait,reason)
                VALUES (?,?,?,?,?,?,?)''', (task, k, now, opened_by, message, wait, reason))
            self.task_row_write(task, {'status': 'open', 'iteration': k, 'reason': None, 'updated': now})
            from .reactions import set_desired
            set_desired(self, message, '👀')
        return self.task_get(task)

    def wait_fire(self, wait, message=None, choice=None, outcome=None, reuse_callback=False, proof=None, check=None,
                  shared=None, index=None):
        """Fire one wait. Waits fired with one `shared` dict add their lines to one callback per chat."""
        with self.transaction():
            item = self.wait_get(wait)
            if item is None:
                raise ValueError('Unknown wait.')
            if item['state'] != 'armed':
                return item
            pending = self.db.execute('SELECT arguments FROM wait_pending_fires WHERE wait=?', (wait,)).fetchone()
            if pending:
                arguments = json.loads(pending['arguments'])
                message, choice, outcome = arguments['message'], arguments['choice'], arguments['outcome']
                reuse_callback = arguments['reuse_callback']
                proof, check, index = arguments['proof'], arguments['check'], arguments.get('index')
            origin = None
            if message is not None:
                origin = self.db.execute('SELECT * FROM messages WHERE id=?', (message,)).fetchone()
                allowed_topics = {item['topic']} | {job['topic'] for job in item['jobs']}
                if not origin or origin['topic'] not in allowed_topics or origin['kind'] not in ('owner', 'callback', 'secret_filled'):
                    raise ValueError('Use an owner message or firing callback from the wait chat.')
            from .control_api import Refused, spawn_guard
            for link in item['jobs']:
                if link['status'] == 'waiting' or not link['blocking'] and link['status'] == 'interrupted':
                    try:
                        if link['status'] == 'interrupted':
                            raise Refused('Job is interrupted.')
                        if self.db.execute(LIVE_WORKER, (link['task'],)).fetchone():
                            raise Refused('The job worker has not exited yet.')
                        spawn_guard(self, link['task'])
                    except Refused:
                        arguments = dict(message=message, choice=choice, outcome=outcome,
                                         reuse_callback=reuse_callback, proof=proof, check=check, index=index)
                        self.db.execute('INSERT OR IGNORE INTO wait_pending_fires(wait,arguments) VALUES (?,?)',
                                        (wait, json.dumps(arguments)))
                        self.db.execute('UPDATE waits SET next_check=? WHERE id=?', (time.time() + 5, wait))
                        return item
            outcome = outcome or ('choice:' + choice if choice is not None else
                                  {'owner': 'answered', 'time': 'due', 'job': 'done', 'signal': 'seen'}.get(item['kind'], 'manual'))
            now = time.time()
            self.db.execute("UPDATE waits SET state='fired',outcome=?,fired_by=?,updated=?,next_check=NULL WHERE id=?",
                            (outcome, str(message) if message is not None else None, now, wait))
            self.db.execute('DELETE FROM wait_pending_fires WHERE wait=?', (wait,))
            if item['kind'] == 'time' and 'every' in item['detail'] and not self.get('topic_lifecycle:' + item['topic']):
                anchor = item['detail']['anchor']
                every = item['detail']['every']
                next_check = next_occurrence(_at(anchor), every, now)
                next_detail = {'at': datetime.fromtimestamp(next_check, timezone.utc).isoformat(),
                               'every': every, 'anchor': anchor, 'series': item['detail'].get('series', item['id'])}
                self.db.execute('''INSERT INTO waits(kind,key,topic,ask,detail,next_check,created,updated,source_worker)
                    VALUES (?,?,?,?,?,?,?,?,?)''', (item['kind'], item['key'], item['topic'],
                    item['ask'], json.dumps(next_detail), next_check, now, now, item['source_worker']))
            labels = [button['text'] for row in item['detail'].get('buttons') or [] for button in row]
            if choice in labels:
                item['detail']['chosen'] = index if index is not None and labels[index:index + 1] == [choice] else labels.index(choice)
            if proof is not None:
                item['detail']['proof'] = proof
            self.db.execute('UPDATE waits SET detail=? WHERE id=?', (json.dumps(item['detail']), wait))
            self._clear_owner_buttons(dict(item, state='fired'))
            reason = 'dependency was dropped' if item['kind'] == 'job' and outcome == 'dropped' else outcome
            cause = {'answered': 'The question was answered.', 'due': 'The scheduled time arrived.',
                     'done': 'The dependency is done.', 'dropped': 'The dependency was dropped.',
                     'waiting': 'The dependency is waiting.'}.get(outcome,
                         'Your choice was received.' if choice is not None else 'The wait ended.')
            trigger_text = None
            if item['kind'] == 'pr':
                from .store import PR
                number = PR.fullmatch(item['detail']['url'])[2]
                trigger_text = {
                    'green': 'PR #%s checks passed', 'red': 'PR #%s CI failed',
                    'merged': 'PR #%s merged', 'closed_unmerged': 'PR #%s closed without merging',
                    'checks_stuck': 'PR #%s checks have been pending for 3 hours',
                }.get(outcome, 'PR #%s wait ended') % number
                if outcome == 'red' and check:
                    trigger_text += ' (check %s)' % _short(check, 120)
            elif item['kind'] == 'torii_update':
                trigger_text = ('Torii update containing %s is running' % item['detail']['commit'][:12]
                                if outcome == 'landed' else 'Torii update wait ended')
            elif item['kind'] == 'signal':
                trigger_text = 'Signal %s received' % item['detail']['name']
            callbacks = {}
            texts = {}
            shared = {} if shared is None else shared

            def open_callback(topic, text):
                if topic in shared:
                    callbacks[topic] = shared[topic]
                    texts[topic] = [self.db.execute('SELECT text FROM messages WHERE id=?', (shared[topic],)).fetchone()[0],
                                    item['ask']]
                else:
                    callbacks[topic] = shared[topic] = _callback(self, topic, text)
                    texts[topic] = [text] if text else []
            if reuse_callback and origin is not None and origin['kind'] == 'callback':
                callbacks[origin['topic']] = message
                texts[origin['topic']] = [origin['text']]
            for link in item['jobs']:
                if self.get('topic_lifecycle:' + link['topic']):
                    continue
                if not link['blocking'] and link['status'] in ('done', 'dropped'):
                    from .control_api import job_number
                    if link['topic'] not in callbacks:
                        open_callback(link['topic'], '' if trigger_text else cause + ' ' + item['ask'])
                    label = 'Job %s (%s)' % (job_number(link['number'], link['iteration']), link['status'])
                    text = '%s: %s.' % (label, trigger_text) if trigger_text else label + '.'
                    if trigger_text:
                        text += ' ' + item['ask'] + ('' if item['ask'].endswith(('.', '!', '?')) else '.')
                    texts[link['topic']].append(text + ' Decide the next step.')
                    continue
                if link['status'] != 'waiting' and not (not link['blocking'] and link['status'] == 'open'):
                    continue
                if proof is not None and self._wait_finish(item, link, outcome, proof, trigger_text):
                    continue
                if link['topic'] not in callbacks:
                    open_callback(link['topic'], '' if trigger_text else cause + ' ' + item['ask'])
                if not link['blocking'] and link['status'] == 'waiting':
                    texts[link['topic']].append('%s remains waiting for another decision.' % link['title'])
                    continue
                firing = message if origin is not None else callbacks[link['topic']]
                from .control_api import job_number
                if link['status'] == 'open':
                    job, action = link, 'is open'
                elif origin is not None and (origin['kind'] == 'owner' or reuse_callback and choice is not None):
                    job, action = self.wait_open_round(link['task'], firing, wait=wait, reason=reason), 'opened'
                else:
                    wake = firing if origin is not None and origin['topic'] == link['topic'] else callbacks[link['topic']]
                    job, action = self.wait_ready(link['task'], wake, wait=wait, reason=reason), 'is ready'
                text = ('Job %s %s: %s.' % (job_number(job['number'], job['iteration']), action, trigger_text)
                        if trigger_text else '%s %s.' % (job['title'], action))
                if trigger_text:
                    text += ' ' + item['ask'] + ('' if item['ask'].endswith(('.', '!', '?')) else '.')
                texts[link['topic']].append(text + ' Decide the next step.')
            if not item['jobs'] and not callbacks and not self.get('topic_lifecycle:' + item['topic']):
                open_callback(item['topic'], (trigger_text + '. ' if trigger_text else cause + ' ') + item['ask'])
            for topic, lines in texts.items():
                self.db.execute('UPDATE messages SET text=? WHERE id=?', ('\n'.join(lines), callbacks[topic]))
            if message is None and callbacks:
                self.db.execute('UPDATE waits SET fired_by=? WHERE id=?', (str(next(iter(callbacks.values()))), wait))
            self.refresh_owner_waiting()
        return self.wait_get(wait)

    def _wait_finish(self, item, link, outcome, proof, text):
        from .control_api import job_number
        task = self.task_get(link['task'])
        if not link['blocking']:
            return False
        merge = item['kind'] == 'pr' and outcome == 'merged'
        landed = item['kind'] == 'torii_update' and outcome == 'landed'
        if not merge and not landed:
            return False
        label = 'Job ' + job_number(task['number'], task['iteration'])
        if merge:
            url = item['detail']['url']
            if not pr_waits.owns_merge(self, task, url, proof):
                return False
            commit = proof['mergeCommit']['oid']
            self.task_update(task['id'], pr=url, stage='merged')
            if task['finish'] == 'live' and item['detail'].get('next'):
                followup = dict(item['detail']['next'])
                followup.setdefault('commit', commit)
                self.task_wait(task['topic'], task=task['id'], ask=item['ask'], **followup)
                callback = _callback(self, task['topic'], label + ': ' + text + '. Waiting for the declared follow-up containing '
                                     + followup['commit'][:12] + '.')
                self.db.execute('UPDATE waits SET fired_by=COALESCE(fired_by,?) WHERE id=?', (str(callback), item['id']))
                return True
            if task['finish'] not in (None, 'merged'):
                return False
            self.task_update(task['id'], status='done')
        else:
            if task['finish'] != 'live':
                return False
            from .worker_storage import results_directory
            directory = Path(results_directory(self, task['id'], create=True))
            path = directory / ('wait-%d-round-%d-live.json' % (item['id'], task['iteration']))
            path.write_text(json.dumps(proof, indent=2) + '\n')
            self.task_update(task['id'], status='done', stage='live')
        callback = _callback(self, task['topic'], label + ' is done: ' + text + '.')
        self.db.execute('UPDATE waits SET fired_by=COALESCE(fired_by,?) WHERE id=?', (str(callback), item['id']))
        return True

    def wait_signal(self, name, *, internal=False):
        if not isinstance(name, str) or not SIGNAL.fullmatch(name) or internal and name not in FIXED_SIGNALS:
            raise ValueError('Unknown signal name.')
        fired = []
        for item in self.waits_list():
            if item['kind'] != 'signal' or item['detail']['name'] != name:
                continue
            result = self.wait_hook('signal-trigger-failed', self.wait_fire, item['id'], outcome='seen')
            if result is not None and result['state'] == 'fired':
                fired.append(item['id'])
        return fired

    def wait_cancel(self, wait, reason, *, resume=True):
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError('Cancelling a wait needs a reason.')
        with self.transaction():
            item = self.wait_get(wait)
            if item is None:
                raise ValueError('Unknown wait.')
            self.db.execute("""UPDATE waits SET state='cancelled',reason=?,updated=?,next_check=NULL
                WHERE id=? AND state='armed'""", (reason.strip(), time.time(), wait))
            self.db.execute('DELETE FROM wait_pending_fires WHERE wait=?', (wait,))
            if item['state'] == 'armed':
                self._clear_owner_buttons(item)
            if resume:
                self.wait_resume_unblocked(reason=reason.strip())
            self.refresh_owner_waiting()
        return self.wait_get(wait)

    def wait_cancel_worker(self, worker):
        reason = 'The owner stopped worker %d.' % worker
        rows = self.db.execute("SELECT id FROM waits WHERE source_worker=? AND state='armed'", (worker,)).fetchall()
        for row in rows:
            self.wait_cancel(row['id'], reason, resume=False)
        if rows:
            self.wait_resume_unblocked(reason)

    def wait_task_changed(self, task, status):
        if status not in ('done', 'dropped', 'waiting'):
            return
        rows = self.db.execute("SELECT id,detail FROM waits WHERE kind='job' AND state='armed' ORDER BY id").fetchall()
        shared = {}
        for row in rows:
            detail = json.loads(row['detail'])
            if detail['job'] == task and (status in ('done', 'dropped') or detail['on'] == 'closed'):
                self.wait_fire(row['id'], outcome=status, shared=shared)
        self.refresh_owner_waiting()

    def wait_close_topic(self, topic):
        with self.transaction():
            for item in self.waits_list():
                closing = [job for job in item['jobs'] if job['topic'] == topic]
                remaining = [job for job in item['jobs'] if job['topic'] != topic]
                if not closing and item['topic'] != topic:
                    continue
                if not remaining:
                    self.wait_cancel(item['id'], 'chat closed', resume=False)
                    continue
                for job in closing:
                    self.db.execute('DELETE FROM wait_jobs WHERE wait=? AND task=?', (item['id'], job['task']))
                if item['topic'] == topic:
                    destination = remaining[0]['topic']
                    if item['kind'] == 'owner' and item['ask_outbox'] is not None:
                        self._clear_owner_buttons(item)
                        self.db.execute('UPDATE outbox SET retired=1 WHERE id=?', (item['ask_outbox'],))
                        outbox = (polls.prompt(self, item['id'], destination, item['ask'], item['detail']['poll'])
                                  if item['detail'].get('poll') else self.enqueue_report(destination, item['ask'], kind='wait-ask',
                            reply_markup=wait_keyboard(item['id'], item['detail']['buttons'], item['detail'].get('force_reply'))))
                        self.db.execute('UPDATE waits SET ask_outbox=? WHERE id=?', (outbox, item['id']))
                    self.db.execute('UPDATE waits SET topic=?,updated=? WHERE id=?',
                                    (destination, time.time(), item['id']))
            jobs = self.db.execute("SELECT id FROM tasks WHERE topic=? AND status IN ('open','waiting','interrupted')", (topic,)).fetchall()
            for job in self.db.execute("SELECT id FROM tasks WHERE topic=? AND status='waiting'", (topic,)).fetchall():
                self.task_row_write(job['id'], {'status': 'dropped', 'reason': 'chat closed', 'updated': time.time()})
            for job in jobs:
                self.wait_task_changed(job['id'], 'dropped')
            self.wait_resume_unblocked(reason='The chat holding the wait closed.')
            self.refresh_owner_waiting()

    def wait_secret_filled(self, topic, message):
        for item in self.waits_list(topic, owner=True):
            if not item['key'].startswith('secret:'):
                continue
            names = [name.strip() for name in item['key'][7:].split(',') if name.strip()]
            if names and all(self.db.execute("SELECT 1 FROM envelopes WHERE name=? AND state='filled'", (name,)).fetchone()
                             for name in names):
                self.wait_fire(item['id'], message)

    def refresh_owner_waiting(self):
        for row in self.db.execute("SELECT id FROM waits WHERE kind='owner' AND state!='armed'"):
            self._clear_owner_buttons(self.wait_get(row['id']))
        home = self.get('coordinator_home_topic')
        if not home or not self.topic(home) or self.get('topic_lifecycle:' + home):
            return
        data = pending_data(self, owner=True)
        previous = self.get('owner_waiting_card')
        if not previous and not data['waits']:
            return
        text = pending_text(self, data, limit=4096).replace('\x00', '')
        signature = hashlib.sha256(text.encode()).hexdigest()
        old = self.db.execute('SELECT * FROM outbox WHERE id=? AND topic=?', (previous, home)).fetchone()
        if old and (not old['retired'] or self.get('owner_waiting_rejected') == previous):
            if old['text'] == text or self.get('owner_waiting_signature') == signature:
                return
        edit = (old['telegram_message'] or old['edit_message']) if old else None
        sending = old and self.get('wait_sending:' + str(previous))
        if sending:
            self.db.execute('UPDATE outbox SET retired=1 WHERE id=?', (previous,))
            if edit is None:
                return
        if old and not old['delivered'] and not old['retired'] and not sending:
            redacted, _ = self._redact_report(text)
            self.db.execute('UPDATE outbox SET text=? WHERE id=?', (redacted, previous))
        else:
            self.put('owner_waiting_card', self.enqueue_report(home, text, kind='owner-waiting', edit=edit))
        self.put('owner_waiting_signature', signature)


def pending_data(store, topic=None, owner=False):
    return {'waits': store.waits_list(topic, owner)}


def pending_text(store, data, limit=None):
    lines = []
    for item in data['waits']:
        ask = _short(item['ask'], 400) + _repeat_suffix(item)
        if item['jobs']:
            for job in item['jobs']:
                lines.append('%s · %s: %s' % (_short(store.topic(job['topic'])['name'], 80),
                                             _short(job['title'], 80), ask))
        else:
            lines.append('%s: %s' % (_short(store.topic(item['topic'])['name'], 80), ask))
    if not lines:
        return 'Nothing is waiting on you.'
    text = 'Waiting on you'
    for index, line in enumerate(lines):
        if limit is not None:
            from .formatting import markdown_to_html
            suffix = '\nMore items: /waiting in the home chat.'
            candidate = text + '\n' + line + (suffix if index < len(lines) - 1 else '')
            if len(candidate) > limit or len(markdown_to_html(candidate)) > limit:
                return text + suffix
        text += '\n' + line
    return text


def owner_header(store, topic):
    waits = store.waits_list(topic, owner=True)
    lines = []
    for item in waits[-3:]:
        values = (', '.join(job['title'] for job in item['jobs']) or 'Chat', item['ask'])
        lines.append('%s: %s' % tuple(_short(re.sub(r'\bmessage\s*=', 'message =', value.replace('[', '(').replace(']', ')')), 120)
                                      for value in values))
    return '; '.join(lines) + (' (+%d more; call pending.list)' % (len(waits) - len(lines)) if len(waits) > len(lines) else '')


def op_tasks_wait(store, ctx, kind, ask, task=None, topic=None, **params):
    from .control_api import Refused, Result
    if ctx.source_worker is not None:
        if params.get('every') is not None:
            raise Refused('Workers cannot arm recurring waits.')
        if not store.db.execute('SELECT 1 FROM workers WHERE id=? AND task=?', (ctx.source_worker, task)).fetchone():
            raise Refused('A worker can only arm waits on its own job.')
        if kind == 'owner':
            raise Refused('Owner waits belong to the coordinator. Name the question in your report and end your turn.')
    if task is not None:
        job = store.task_get(task)
        if not job:
            raise Refused('Unknown job.')
        if topic is not None and topic != job['topic']:
            raise Refused('Job is in another chat.')
        topic = job['topic']
    if topic is None:
        raise Refused('A chat-level wait needs topic.')
    try:
        item = store.task_wait(topic, kind, ask, task=task, worker=ctx.source_worker, **params)
    except ValueError as error:
        raise Refused(str(error)) from error
    return Result(True, _wait_status(store, item), item)


def op_pending_signal(store, ctx, name):
    from .control_api import Refused, Result
    try:
        fired = store.wait_signal(name)
    except ValueError as error:
        raise Refused(str(error)) from error
    return Result(True, 'Signal %s received. %d %s fired.' %
                  (name, len(fired), 'wait' if len(fired) == 1 else 'waits'), {'fired': fired})


def op_pending_list(store, ctx, topic=None, owner=False):
    from .control_api import Result
    data = pending_data(store, topic, owner)
    return Result(True, pending_text(store, data) if owner else
                  '\n'.join(_wait_status(store, item) + ' ' + item['ask'] + _repeat_suffix(item)
                            for item in data['waits']) or 'No waits.', data)


def op_pending_fire(store, ctx, wait, message, choice=None):
    from .control_api import Refused, Result
    if ctx.source_worker is not None:
        raise Refused('Workers cannot fire waits. Name the answer in your report and end your turn.')
    item = store.wait_get(wait)
    if item and item['state'] == 'armed':
        buttons = [button['text'] for row in item['detail'].get('buttons') or [] for button in row]
        if choice is not None and choice not in buttons:
            raise Refused('choice must be one of the wait buttons.')
        if item['kind'] == 'owner':
            origin = store.db.execute('SELECT kind,topic,created FROM messages WHERE id=?', (message,)).fetchone()
            ask = item if item['ask_outbox'] is None else store.db.execute(
                'SELECT created FROM outbox WHERE id=? AND delivered=1', (item['ask_outbox'],)).fetchone()
            if (not origin or not ask or origin['kind'] != 'owner' or origin['topic'] != item['topic']
                    or origin['created'] <= ask['created']):
                raise Refused("An owner wait needs an owner message in the wait's chat sent after its ask.")
    try:
        item = store.wait_fire(wait, message, choice)
    except ValueError as error:
        raise Refused(str(error)) from error
    return Result(True, _wait_status(store, item), item)


def op_pending_cancel(store, ctx, wait, reason):
    from .control_api import Refused, Result
    try:
        item = store.wait_cancel(wait, reason)
    except ValueError as error:
        raise Refused(str(error)) from error
    return Result(True, _wait_status(store, item), item)


def accept_reply(store, topic, reply, message, text=None):
    if text is None:
        origin = store.db.execute('SELECT text FROM messages WHERE id=?', (message,)).fetchone()
        if origin is None:
            return
        text = origin['text']
        if text.startswith('Replying to: '):
            text = text.partition('\n')[2]
    if text.lstrip().startswith('/'):
        return
    row = store.db.execute('''SELECT w.id FROM waits w JOIN outbox o ON o.id=w.ask_outbox
        WHERE w.state='armed' AND w.kind='owner' AND w.topic=? AND o.delivered=1 AND o.telegram_message=?''',
        (topic, reply)).fetchone()
    if row:
        store.wait_fire(row['id'], message)


def accept_button(store, topic, message, data):
    if not isinstance(data, str):
        return 'stale_callback'
    done = polls.DONE.fullmatch(data)
    if done:
        with store.transaction():
            return polls.accept_done(store, topic, message, int(done.group(1)))
    match = WAIT_BUTTON.fullmatch(data)
    if match is None:
        return 'stale_callback'
    with store.transaction():
        item = store.wait_get(int(match.group(1)))
        index = int(match.group(2))
        if not item or item['kind'] != 'owner' or item['topic'] != topic:
            return 'stale_callback'
        outbox = store.db.execute('SELECT * FROM outbox WHERE id=?', (item['ask_outbox'],)).fetchone()
        buttons = [button for row in item['detail']['buttons'] for button in row]
        if (not outbox or (outbox['telegram_message'] or outbox['edit_message']) != message
                or not 0 <= index < len(buttons)):
            return 'stale_callback'
        if item['state'] != 'armed':
            return 'wait_already_answered'
        if not outbox['delivered']:
            return 'stale_callback'
        choice = buttons[index]['text']
        origin = _callback(store, topic, 'Owner chose %s.' % choice)
        store.wait_fire(item['id'], origin, choice, reuse_callback=True, index=index)
    return 'wait_choice_received'


def _pr_observation(item, result):
    from .store import PR
    expected = PR.fullmatch(item['detail']['url'])
    returned = PR.fullmatch(result.get('url', '')) if isinstance(result, dict) else None
    if (not returned or returned[1].casefold() != expected[1].casefold() or returned[2] != expected[2]
            or type(result.get('number')) is not int or result['number'] != int(expected[2])
            or result.get('state') not in ('OPEN', 'CLOSED', 'MERGED')):
        raise ValueError('Invalid GitHub PR observation.')
    if result['state'] == 'MERGED':
        commit = result.get('mergeCommit')
        if (not isinstance(commit, dict) or not isinstance(commit.get('oid'), str)
                or not COMMIT.fullmatch(commit['oid']) or not isinstance(result.get('title'), str)
                or not result['title'].strip() or not isinstance(result.get('mergedAt'), str)):
            raise ValueError('Incomplete GitHub merge proof.')
        _at(result['mergedAt'])
        return 'merged', None, dict(item['detail'])
    if result['state'] == 'CLOSED':
        return 'closed_unmerged', None, dict(item['detail'])
    nodes = result['commits']['nodes']
    head = nodes[-1]['commit']
    if not isinstance(head.get('oid'), str) or not COMMIT.fullmatch(head['oid']):
        raise ValueError('Invalid GitHub head commit.')
    rollup = head['statusCheckRollup']
    state = rollup['state'] if rollup else None
    if state not in (None, 'SUCCESS', 'FAILURE', 'ERROR', 'PENDING', 'EXPECTED'):
        raise ValueError('Invalid GitHub checks state.')
    contexts = rollup['contexts']['nodes'] if rollup else []
    detail = dict(item['detail'])
    pending = state in ('PENDING', 'EXPECTED') and bool(contexts)
    if detail.get('head_sha') != head['oid'] or not pending:
        detail.pop('pending_since', None)
    detail['head_sha'] = head['oid']
    if pending:
        detail.setdefault('pending_since', time.time())
    failed = next((context.get('name') or context.get('context') for context in contexts
                   if context.get('state') in ('FAILURE', 'ERROR') or
                   context.get('conclusion') in ('FAILURE', 'TIMED_OUT', 'CANCELLED', 'ACTION_REQUIRED',
                                                  'STARTUP_FAILURE', 'STALE')), None)
    if state in ('FAILURE', 'ERROR') or failed:
        detail.pop('pending_since', None)
        return ('red' if item['detail']['until'] == 'checks' else None), failed, detail
    if state == 'SUCCESS':
        return ('green' if item['detail']['until'] == 'checks' and not result.get('autoMergeRequest') else None), None, detail
    return ('checks_stuck' if pending and time.time() - detail['pending_since'] >= 3 * 3600 else None), None, detail


def _pr_checked(store, identifier, proof, outcome, check, detail, now):
    item = store.wait_get(identifier)
    if not item or item['state'] != 'armed':
        return
    interval = 60 if now - item['created'] < 1800 else 300
    detail.pop('not_found', None)
    store.db.execute('UPDATE waits SET checks=checks+1,next_check=?,updated=?,detail=? WHERE id=?',
                     (now + interval, now, json.dumps(detail), identifier))
    if outcome:
        store.wait_fire(identifier, outcome=outcome, proof=proof, check=check)
    return True


def _check_later(store, wait, now, detail=None):
    store.db.execute("UPDATE waits SET checks=checks+1,next_check=?,updated=?,detail=COALESCE(?,detail) WHERE id=? AND state='armed'", (now + 900, now, detail, wait))


def _pr_unavailable(store, identifier, now, not_found=False, moved=None):
    item = store.wait_get(identifier)
    if not item or item['state'] != 'armed':
        return
    detail = dict(item['detail'], not_found=item['detail'].get('not_found', 0) + 1 if not_found else 0)
    _check_later(store, identifier, now, json.dumps(detail))
    if not moved and detail['not_found'] < 3:
        problems.record(store, 'waits', 'github-pr-unavailable', 'Not found' if not_found else 'Invalid PR observation')
        return True
    from .store import PR
    number = PR.fullmatch(detail['url'])[2]
    reason = 'PR #%s moved to %s. Arm a new wait for this URL' % (number, moved) if moved else 'PR #%s was not found' % number
    store.wait_cancel(identifier, reason, resume=False)
    callbacks = {}
    for topic in dict.fromkeys([item['topic']] + [link['topic'] for link in item['jobs']]):
        if not store.get('topic_lifecycle:' + topic):
            callbacks[topic] = _callback(store, topic, reason + '. Decide the next step.')
    for link in item['jobs']:
        if not link['blocking'] or link['status'] != 'waiting' or link['topic'] not in callbacks:
            continue
        blocking = store.db.execute('''SELECT 1 FROM wait_jobs j JOIN waits w ON w.id=j.wait
            WHERE j.task=? AND j.blocking=1 AND w.state='armed' LIMIT 1''', (link['task'],)).fetchone()
        if not blocking:
            store.wait_ready(link['task'], callbacks[link['topic']], wait=identifier, reason=reason)
    store.refresh_owner_waiting()
    return True


async def poll_github(store):
    from .store import PR
    now = time.time()
    repositories = {}
    for item in store.waits_list():
        if item['kind'] == 'pr' and not store.db.execute(
                'SELECT 1 FROM wait_pending_fires WHERE wait=?', (item['id'],)).fetchone():
            repository = PR.fullmatch(item['detail']['url'])[1]
            repositories.setdefault(repository, []).append(item)
    for repository, items in repositories.items():
        if not any(item['next_check'] is not None and item['next_check'] <= now for item in items):
            continue
        try:
            await _poll_repository(store, now, repository, items)
        except Exception as error:
            sweeps.failed(store, 'github-poll', repository, error, 'waits', {})
        else:
            sweeps.succeeded(store, 'github-poll', repository)


async def _poll_repository(store, now, repository, items):
    """Check the due PR waits of one repository in one query. A failed query checks again in 15 min:
    next_check is the only schedule, so the sweep state only records the failure and does not back off."""
    from . import github
    from .store import PR
    due = [item for item in items if item['next_check'] is not None and item['next_check'] <= now]
    numbers = sorted({int(PR.fullmatch(item['detail']['url'])[2]) for item in items})
    try:
        response = await asyncio.wait_for(github.run_github(
            ['gh', 'api', 'graphql', '-f', 'query=' + pr_waits.query(repository, numbers)],
            github.GITHUB_TIMEOUT), github.GITHUB_TIMEOUT)
        if (not isinstance(response, dict) or not isinstance(response.get('data'), dict)
                or 'repository' not in response['data']):
            raise ValueError('GitHub query failed.')
        results = response['data']['repository']
    except Exception:
        failed = time.time()
        with store.transaction():
            for item in items:
                _check_later(store, item['id'], failed)
        raise
    for item in due:
        number = PR.fullmatch(item['detail']['url'])[2]
        alias = 'pr' + number
        proof = results.get(alias) if isinstance(results, dict) else None
        errors = [error for error in (response.get('errors') or []) if isinstance(error, dict)
                  and isinstance(error.get('path'), list)
                  and (error['path'] == ['repository'] or error['path'][:2] == ['repository', alias])]
        not_found = proof is None and (any(error.get('type') == 'NOT_FOUND' for error in errors)
            or isinstance(results, dict) and alias in results and not errors)
        returned = PR.fullmatch(proof.get('url', '')) if isinstance(proof, dict) and isinstance(proof.get('url'), str) else None
        moved = proof['url'] if returned and returned[1].casefold() != repository.casefold() and returned[2] == number else None
        try:
            if not_found or moved:
                raise ValueError('PR is unavailable.')
            outcome, check, detail = _pr_observation(item, proof)
        except (ValueError, KeyError, TypeError, IndexError, AttributeError):
            result = store.wait_hook('pr-trigger-failed', _pr_unavailable, store, item['id'], time.time(), not_found, moved)
        else:
            result = store.wait_hook('pr-trigger-failed', _pr_checked, store, item['id'], proof, outcome, check, detail, now)
        if result is None:
            with store.transaction():
                store.db.execute("UPDATE waits SET next_check=? WHERE id=? AND state='armed'", (time.time() + 900, item['id']))


async def update_landed(updater, armed=False):
    store = updater.store
    if not updater.commit:
        return
    from .updates import git, KEY
    record = store.get(KEY) or {}
    proof = {'running_commit': updater.commit, 'observed': time.time(),
             'update': {key: record[key] for key in ('id', 'phase', 'old', 'target', 'health') if key in record}}
    for item in store.waits_list():
        if item['kind'] != 'torii_update' or armed and item['detail'].get('arm_checked'):
            continue
        detail = dict(item['detail'], arm_checked=True)
        with store.transaction():
            store.db.execute("UPDATE waits SET detail=? WHERE id=? AND state='armed'", (json.dumps(detail), item['id']))
        try:
            await asyncio.to_thread(git, updater.root, 'merge-base', '--is-ancestor', item['detail']['commit'], updater.commit)
        except (RuntimeError, OSError):
            continue
        store.wait_hook('update-trigger-failed', store.wait_fire, item['id'], outcome='landed', proof=proof)
    if not armed:
        store.wait_signal('update.landed', internal=True)
    for name in ('feed', 'deliver', 'workers'):
        updater.service.wake(name).set()


async def run(service):
    from .service import pause
    while True:
        event = service.wake('waits')
        event.clear()
        await service.waits_once()
        row = service.store.db.execute("""SELECT MIN(MAX(next_check, COALESCE(f.retry, 0))) FROM waits
            LEFT JOIN sweep_failures f ON f.sweep='timer-trigger' AND f.item=CAST(waits.id AS TEXT)
            WHERE state='armed' AND (kind IN ('time','pr') OR EXISTS
                (SELECT 1 FROM wait_pending_fires p WHERE p.wait=waits.id))""").fetchone()
        delay = min(60, max(0, row[0] - time.time())) if row[0] is not None else 60
        await pause(event, delay)
