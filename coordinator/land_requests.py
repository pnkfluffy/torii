"""Order journal stops against one permission to send per coordinator receipt."""

import os
import re
import time

from .control_api import Refused, Result


HOLDER_COLUMN = """holder TEXT CHECK(holder IS NULL OR
    (length(holder)<=200 AND length(trim(holder))>0 AND instr(holder,char(0))=0))
    CHECK(holder IS NULL OR state!='open')"""

SCHEMA = f"""
    CREATE TABLE IF NOT EXISTS land_requests (
        request_id TEXT PRIMARY KEY NOT NULL CHECK(request_id GLOB '[A-Za-z0-9]*'
            AND request_id NOT GLOB '*[^A-Za-z0-9_.:-]*' AND instr(request_id,char(0))=0),
        receipt INTEGER NOT NULL UNIQUE REFERENCES task_journal(id),
        job INTEGER NOT NULL REFERENCES tasks(id),
        repo TEXT NOT NULL COLLATE NOCASE CHECK(repo GLOB '?*/?*' AND repo NOT GLOB '*/*/*'
            AND repo NOT GLOB '*[^A-Za-z0-9_./-]*'),
        pr INTEGER NOT NULL CHECK(typeof(pr)='integer' AND pr>0),
        target TEXT NOT NULL CHECK(length(trim(target))>0),
        head TEXT NOT NULL CHECK(length(head)=40 AND head NOT GLOB '*[^0-9a-f]*' AND instr(head,char(0))=0),
        state TEXT NOT NULL CHECK(state IN ('open','committing','stop_pending','stopped','landed')),
        hold_receipt INTEGER REFERENCES task_journal(id),
        outcome TEXT CHECK(outcome IS NULL OR outcome IN ('stopped','landed')),
        proof TEXT CHECK(proof IS NULL OR (length(proof)<=500 AND length(trim(proof))>0 AND instr(proof,char(0))=0)),
        created REAL NOT NULL, updated REAL NOT NULL,
        {HOLDER_COLUMN},
        CHECK(outcome IS CASE WHEN state IN ('stopped','landed') THEN state END),
        CHECK(state!='stop_pending' OR hold_receipt IS NOT NULL),
        CHECK(proof IS NULL OR outcome IS NOT NULL));
    CREATE INDEX IF NOT EXISTS land_requests_pr ON land_requests(repo,pr);
"""

REPO = r'[A-Za-z0-9][A-Za-z0-9-]{0,38}/[A-Za-z0-9_.-]+'
PR = rf'({REPO})#([1-9][0-9]*)'
TARGET = r'[A-Za-z0-9._/-]+'
HEAD = r'([0-9a-f]{40})'
NOGO = r'(?:C[0-9]{2}|none)'
GO = re.compile(rf'land go {PR} ({TARGET}) {HEAD} review=(coordinator|[1-9][0-9]*)(?: nogo=({NOGO}(?:,{NOGO})*))?')
LEAD = ' \t`*_>'
NARROW = re.compile(r'land\s+(?:review\s+)?(hold|nogo)\b', re.IGNORECASE)
PR_REF = re.compile(r'(?:https://github\.com/)?([A-Za-z0-9][A-Za-z0-9-]{0,38}/[A-Za-z0-9_.-]+?)(?:#|/pull/)([1-9][0-9]*)(?![\w/])',
                    re.IGNORECASE)
HEAD_REF = re.compile(r'(?<![0-9a-f])([0-9a-f]{40})(?![0-9a-f])', re.IGNORECASE)


def first_line(text):
    return text.partition('\n')[0].rstrip()


def stop_key(text):
    lead = first_line(text).lstrip(LEAD)
    match = NARROW.match(lead)
    if not match:
        return None
    ref = PR_REF.search(lead, match.end())
    if not ref or len(ref[2]) > 19:
        return None
    pr = int(ref[2])
    if pr >= 2 ** 63:
        return None
    head = HEAD_REF.search(lead, ref.end()) if match[1].casefold() == 'nogo' else None
    return ref[1].casefold(), pr, head[1].lower() if head else None


def has_table(db):
    return bool(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='land_requests'").fetchone())


def journal_stops(db, receipt, entry):
    """Apply the journal row before its writer releases the SQLite transaction."""
    key = stop_key(entry['text']) if entry['kind'] in ('note', 'result') else None
    if not key or not has_table(db):
        return []
    repo, pr, head = key
    changed = db.execute("""UPDATE land_requests SET hold_receipt=?,updated=?,
        state=CASE state WHEN 'open' THEN 'stopped' ELSE 'stop_pending' END,
        outcome=CASE state WHEN 'open' THEN 'stopped' END
        WHERE repo=? AND pr=? AND (? IS NULL OR head=?) AND receipt<? AND state IN ('open','committing')""",
                         (receipt, time.time(), repo, pr, head, head, receipt))
    if not changed.rowcount:
        return []
    return [dict(row) for row in db.execute("""SELECT request_id,state,hold_receipt FROM land_requests
        WHERE repo=? AND pr=? AND hold_receipt=? ORDER BY request_id""", (repo, pr, receipt))]


def first_stop(db, bound):
    repo, pr = bound['repo'].casefold(), bound['pr']
    rows = db.execute("""SELECT id,text FROM task_journal WHERE id>? AND kind IN ('note','result')
                         AND lower(ltrim(text, ' `*_>' || char(9))) LIKE 'land%'
                         ORDER BY id""", (bound['receipt'],))
    for row in rows:
        if stop_key(row['text']) in ((repo, pr, None), (repo, pr, bound['head'])):
            return row['id']
    return None


def check_go(db, bound):
    row = db.execute("""SELECT j.text,j."by" FROM task_journal j JOIN tasks t ON t.id=j.task
                        WHERE j.id=? AND j.task=? AND j.kind='note'""", (bound['receipt'], bound['job'])).fetchone()
    match = row and GO.fullmatch(first_line(row['text']))
    if (not match or not (row['by'] or '').startswith('coordinator:') or
            (match[1].casefold(), match[2], match[3], match[4]) !=
            (bound['repo'].casefold(), str(bound['pr']), bound['target'], bound['head'])):
        raise Refused('The receipt must be a matching coordinator land go note on this job.')


def lookup(db, request_id):
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.:-]*', request_id):
        raise Refused('Send a safe ASCII request_id.')
    if not has_table(db):
        raise Refused('Landing requests require a service restart first.')
    return db.execute('SELECT * FROM land_requests WHERE request_id=?', (request_id,)).fetchone()


def bound_request(db, ctx, bound):
    if ctx.source_worker is not None or 'TORII_WORKER_ID' in os.environ or 'TORII_TASK_ID' in os.environ:
        raise Refused('Workers cannot change landing requests.')
    if (any(not 0 < bound[key] < 2 ** 63 for key in ('receipt', 'job', 'pr'))
            or not re.fullmatch(REPO, bound['repo']) or not re.fullmatch(HEAD, bound['head'])
            or not re.fullmatch(TARGET, bound['target'])):
        raise Refused('Invalid landing request binding.')
    row = lookup(db, bound['request_id'])
    if row and any(row[key] != value for key, value in bound.items()):
        raise Refused('This request_id is bound to a different landing request.')
    return row


def status(store, ctx, request_id):
    row = lookup(store.db, request_id)
    if not row:
        raise Refused('Unknown landing request.')
    return Result(True, 'Landing request: ' + row['state'] + '.', dict(row))


def register(store, ctx, **bound):
    return start(store, ctx, bound, commit=False)


def commit(store, ctx, holder=None, **bound):
    if holder is not None and (not isinstance(holder, str) or len(holder) > 200
                               or not holder.strip() or not holder.isprintable()):
        raise Refused('Send a printable holder of 1 to 200 characters.')
    return start(store, ctx, bound, commit=True, holder=holder)


def start(store, ctx, bound, commit, holder=None):
    db = store.db
    with store.transaction():
        row = bound_request(db, ctx, bound)
        check_go(db, bound)
        allowed = False
        if not row or (commit and row['state'] == 'open'):
            if not row and db.execute('SELECT 1 FROM land_requests WHERE receipt=?', (bound['receipt'],)).fetchone():
                raise Refused('Another request_id owns this receipt.')
            hold = first_stop(db, bound)
            allowed = commit and hold is None
            state = 'stopped' if hold else 'committing' if commit else 'open'
            values = dict(bound, state=state, hold=hold, outcome='stopped' if hold else None, now=time.time())
            if row:
                db.execute("""UPDATE land_requests SET state=:state,hold_receipt=:hold,outcome=:outcome,updated=:now
                              WHERE request_id=:request_id""", values)
            else:
                db.execute("""INSERT INTO land_requests
                    (request_id,receipt,job,repo,pr,target,head,state,hold_receipt,outcome,created,updated)
                    VALUES (:request_id,:receipt,:job,:repo,:pr,:target,:head,:state,:hold,:outcome,:now,:now)""", values)
            if allowed and holder is not None:
                db.execute('UPDATE land_requests SET holder=? WHERE request_id=?', (holder, bound['request_id']))
        result = status(store, ctx, bound['request_id'])
        if commit:
            result.data['allowed'] = allowed
        return result


def resolve(store, ctx, outcome, proof, **bound):
    with store.transaction():
        row = bound_request(store.db, ctx, bound)
        if not row:
            raise Refused('Unknown landing request.')
        if outcome not in ('stopped', 'landed') or not proof.strip() or len(proof) > 500 or not proof.isprintable():
            raise Refused('Send landed or stopped and a printable proof of at most 500 characters.')
        if row['outcome']:
            if row['outcome'] != outcome:
                raise Refused('This landing request already has a different outcome.')
        elif row['state'] == 'open' and outcome == 'landed':
            raise Refused('A landing request must commit before it can land.')
        else:
            store.db.execute('UPDATE land_requests SET state=?,outcome=?,proof=?,updated=? WHERE request_id=?',
                             (outcome, outcome, proof, time.time(), bound['request_id']))
        return status(store, ctx, bound['request_id'])
