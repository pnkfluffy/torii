"""Job finish and idle reminders."""

import re
import time

from . import sweeps, topics
from .control_api import job_number
from .failures import one_line


FINISH_NUDGE = 2
IDLE_NUDGE = 4
IDLE_JOB_SECONDS = 30 * 60
IDLE_EVENT_LIMIT = 20
ACTIVE_WORKERS = "('queued','running','waiting_for_secret','waiting_for_quota')"

REPORTED = ('blocked', 'partial')


def last_line(text):
    lines = map(str.strip, reversed((text or '').splitlines()))
    return next((line for line in lines if line and not re.fullmatch(r'<!--(?:(?!-->).)*-->', line)), '')


def result_line(payload):
    """`done`, `blocked` or `partial` from the worker's last line `RESULT: <status> [why]`, or None."""
    found = re.match(r'RESULT:\s*(done|blocked|partial)\b', last_line(payload.get('text')).strip('*`_ '), re.IGNORECASE)
    return found.group(1).lower() if found else None


def install_schema(store):
    reset = f'''UPDATE task_iterations SET nudged=nudged & ~{IDLE_NUDGE}
        WHERE task=NEW.task AND (nudged & {IDLE_NUDGE})!=0;'''
    for name, event, condition in (
            ('idle_worker_added', 'INSERT ON workers', f'NEW.status IN {ACTIVE_WORKERS}'),
            ('idle_worker_resumed', 'UPDATE OF status ON workers',
             f'NEW.status IN {ACTIVE_WORKERS} AND OLD.status NOT IN {ACTIVE_WORKERS}'),
            ('idle_wait_added', 'INSERT ON wait_jobs', "(SELECT state FROM waits WHERE id=NEW.wait)='armed'")):
        store.db.execute(f'''CREATE TRIGGER IF NOT EXISTS {name} AFTER {event}
            WHEN {condition} BEGIN {reset} END''')


class JobLifecycle:
    def __init__(self, service):
        self.service = service
        self.store = service.store

    def finish_due(self, topic):
        return self.store.db.execute(f'''SELECT t.id,t.number,t.iteration,t.finish,i.id AS round FROM tasks t
            JOIN task_iterations i ON i.task=t.id AND i.k=t.iteration
            WHERE t.topic=? AND t.status='open' AND t.finish IS NOT NULL AND (i.nudged & ?)=0
            AND EXISTS(SELECT 1 FROM task_stamps s WHERE s.task=t.id AND s.iteration=t.iteration AND s.stage=t.finish)
            AND NOT EXISTS(SELECT 1 FROM workers w WHERE w.task=t.id
                AND w.status IN {ACTIVE_WORKERS})
            AND NOT EXISTS(SELECT 1 FROM wait_jobs j JOIN waits w ON w.id=j.wait WHERE j.task=t.id AND w.state='armed')
            ORDER BY t.number''', (topic, FINISH_NUDGE)).fetchall()

    def finish_reminders(self, topic):
        if not self.finish_due(topic):
            return 0
        from .waits import _callback
        with self.store.transaction():
            rows = self.finish_due(topic)
            for row in rows:
                self.store.db.execute('UPDATE task_iterations SET nudged=nudged|? WHERE id=?', (FINISH_NUDGE, row['round']))
                _callback(self.store, topic, 'Job %s reached its finish stage (%s). Close it with its result, '
                          'or note what is left.' % (job_number(row['number'], row['iteration']), row['finish']))
        return len(rows)

    def idle_reminders(self):
        now = time.time()
        sweeps.run(self.store, 'idle-reminder', [topic['id'] for topic in self.store.topics() if topic['enabled']],
                   lambda topic: self._idle_reminder(topic, now), area='jobs', refs=lambda topic: {'topic': topic})

    def _idle_jobs(self, topic, before):
        return self.store.db.execute(f'''WITH idle AS (
            SELECT t.id,t.number,t.iteration,t.title,i.id AS round,
                MAX(i.opened, COALESCE((SELECT MAX(updated) FROM workers WHERE task=t.id),0),
                    COALESCE((SELECT MAX(MAX(j.created,w.updated)) FROM wait_jobs j JOIN waits w ON w.id=j.wait
                        WHERE j.task=t.id),0)) AS idle_since
            FROM tasks t JOIN task_iterations i ON i.task=t.id AND i.k=t.iteration
            WHERE t.topic=? AND t.status='open' AND (i.nudged & ?)=0
            AND NOT EXISTS(SELECT 1 FROM workers w WHERE w.task=t.id AND w.status IN {ACTIVE_WORKERS})
            AND NOT EXISTS(SELECT 1 FROM wait_jobs j JOIN waits w ON w.id=j.wait WHERE j.task=t.id AND w.state='armed')
            AND NOT EXISTS(SELECT 1 FROM task_links l JOIN tasks b ON b.id=l.target
                WHERE l.task=t.id AND l.kind='blocked_by' AND b.status NOT IN ('done','dropped'))
        ) SELECT * FROM idle WHERE idle_since<=? ORDER BY number''', (topic, IDLE_NUDGE, before)).fetchall()

    def _worker_result_line(self, task):
        row = self.store.db.execute('''SELECT json_extract(m.text,'$.text') FROM workers w
            JOIN messages m ON m.source_worker=w.id AND m.kind='worker_result'
            WHERE w.task=? ORDER BY m.id DESC LIMIT 1''', (task,)).fetchone()
        return one_line(last_line(row[0]).strip('*`_ '), 300) if row else ''

    def _idle_reminder(self, topic, now):
        if topics.lifecycle(self.store, topic):
            return
        jobs_before = now - IDLE_JOB_SECONDS
        if not self._idle_jobs(topic, jobs_before):
            return
        with self.store.transaction():
            if not self.store.topic(topic)['enabled'] or topics.lifecycle(self.store, topic):
                return
            jobs = self._idle_jobs(topic, jobs_before)
            if not jobs:
                return
            shown_jobs = jobs[:IDLE_EVENT_LIMIT]
            lines = ['Idle jobs. Start the next round, arm a wait, or close the job. '
                     'Arm a wait for each job that is parked on purpose.']
            for row in shown_jobs:
                lines.append('Job %s · %s · idle %d min · %s' % (
                    job_number(row['number'], row['iteration']), one_line(row['title'], 250),
                    (now - row['idle_since']) // 60, self._worker_result_line(row['id']) or 'No worker result'))
            remaining = len(jobs) - len(shown_jobs)
            if remaining > 0:
                lines.append('and %d more: tasks.list' % remaining)
            self.store.message_event(topic, '\n'.join(lines), from_name='Torii', preview=False)
            self.store.db.executemany('UPDATE task_iterations SET nudged=nudged|? WHERE id=?',
                                      ((IDLE_NUDGE, row['round']) for row in shown_jobs))
