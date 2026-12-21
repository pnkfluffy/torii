"""The current jobs in a topic and the lifetime of their Telegram card."""

import json
import time
from typing import NamedTuple, Optional

from . import topics
from .lifecycle import ACTIVE_WORKERS


LIMIT = 25
REFRESH_SECONDS = 30
TOKEN_PREFIX = 'jobs-'


class Job(NamedTuple):
    number: int
    state: str
    stage: Optional[str]
    workers: int
    title: str


class Jobs(NamedTuple):
    open: int
    waiting: int
    interrupted: int
    rows: list[Job]


def snapshot(store, topic):
    records = store.db.execute(f"""
        WITH visible AS (
            SELECT id, number, status, iteration, sum(status='open') OVER () AS opened,
                   sum(status='waiting') OVER () AS waiting, sum(status='interrupted') OVER () AS interrupted
            FROM tasks WHERE topic=? AND status IN ('open','waiting','interrupted')
            ORDER BY number LIMIT {LIMIT}
        )
        SELECT v.*, substr(t.title,1,121) AS title, count(w.id) AS workers,
               (SELECT stage FROM task_stamps WHERE task=v.id AND iteration=v.iteration
                ORDER BY id DESC LIMIT 1) AS stage
        FROM visible v JOIN tasks t ON t.id=v.id
        LEFT JOIN workers w ON w.task=v.id AND w.topic=t.topic AND w.status IN {ACTIVE_WORKERS}
        GROUP BY v.id ORDER BY v.number
    """, (topic,)).fetchall()
    if not records:
        return Jobs(0, 0, 0, [])
    first = records[0]
    rows = [Job(row['number'], row['status'], row['stage'], row['workers'], row['title']) for row in records]
    return Jobs(first['opened'], first['waiting'], first['interrupted'], rows)


def render(store, topic):
    from . import control_ui
    jobs = snapshot(store, topic)
    lines = [f'Jobs · {jobs.open} open · {jobs.waiting} waiting · {jobs.interrupted} interrupted']
    for job in jobs.rows:
        parts = [f'#{job.number}  {job.state.title()}']
        if job.stage:
            parts.append('CI' if job.stage == 'ci' else job.stage.title())
        if job.workers:
            parts.append(f'{job.workers} worker' + ('s' if job.workers != 1 else ''))
        parts.append(control_ui._plain(job.title))
        lines.append(control_ui.clip(' · '.join(parts), 120))
    if not jobs.rows:
        lines.append('No open jobs in this channel.')
    more = jobs.open + jobs.waiting + jobs.interrupted - len(jobs.rows)
    if more:
        lines.append(f'…and {more} more ' + ('job.' if more == 1 else 'jobs.'))
    refresh = control_ui._styled(('Refresh', {'refresh': 'jobs'}), 'primary')
    return '\n'.join(lines), [[refresh, control_ui._view('Back', 'project')]]


def bound(store, topic, state, card):
    config = store.topic(topic)
    return (config and config['chat'] == state.get('chat') == store.chat()
            and topic == f"{config['chat']}:{config['thread']}" and card['topic'] == topic
            and card['kind'] == 'status' and not card['retired']
            and state.get('outbox') == card['id'] and not state.get('pending')
            and not topics.lifecycle(store, topic))


def accept(store, topic, state, card, action, message_id):
    if (not bound(store, topic, state, card) or not card['delivered']
            or card['telegram_message'] != message_id or message_id <= 0):
        return 'stale_callback'
    if action.get('refresh') == 'jobs':
        refresh(store, topic, state, card)
        return 'control_callback'
    return None


def refresh(store, topic, state, card):
    from . import control_ui
    text, rows = control_ui._render(store, topic, 'jobs')
    if control_ui._digest(text, rows) != state.get('digest'):
        control_ui.emit(store, topic, text, rows, where='jobs', edit_message=card['telegram_message'])


def refresh_all(store):
    """The waits hook holds the write transaction through the check and enqueue."""
    cutoff = time.time() - REFRESH_SECONDS
    cards = store.db.execute("""
        SELECT s.value, o.id, o.topic, o.kind, o.retired, o.telegram_message
        FROM settings s JOIN outbox o ON o.id=json_extract(s.value,'$.outbox')
        WHERE s.key GLOB 'control_ui:*' AND s.key='control_ui:'||o.topic
          AND json_extract(s.value,'$.where')='jobs'
          AND o.delivered=1 AND o.telegram_message>0 AND o.created<=?
    """, (cutoff,)).fetchall()
    for card in cards:
        state = json.loads(card['value'])
        if bound(store, card['topic'], state, card):
            refresh(store, card['topic'], state, card)


def is_edit(row):
    """Identify Jobs edits even if a new menu replaced the binding during delivery."""
    if row['kind'] != 'status' or not row.get('edit_message'):
        return False
    keyboard = json.loads(row.get('reply_markup') or '{}').get('inline_keyboard', [])
    return any(button.get('callback_data', '').startswith('torii:' + TOKEN_PREFIX)
               for line in keyboard for button in line)


def current(store, row):
    from . import control_ui
    state = store.get(control_ui._key(row['topic'])) or {}
    return state.get('where') == 'jobs' and bound(store, row['topic'], state, row)


def retire(store, row):
    from . import control_ui
    with store.transaction():
        store.retire_text(row, 'jobs-card-expired')
        key = control_ui._key(row['topic'])
        if (store.get(key) or {}).get('outbox') == row['id']:
            store.put(key, None)
