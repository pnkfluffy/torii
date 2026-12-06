"""Encode and decode the closed-job record format."""

import json
from datetime import datetime, timezone

FIELDS = ('id', 'uid', 'chat', 'number', 'round', 'title', 'status', 'finish', 'created', 'closed',
          'parent', 'blocked_by', 'discovered_from', 'related', 'replaces', 'follow_ups', 'pr', 'refs', 'log', 'workers',
          'links', 'stage', 'iterations', 'results_size', 'reason')
LISTS = {'blocked_by', 'discovered_from', 'related', 'replaces', 'follow_ups', 'refs', 'links', 'iterations'}
ITERATION = ('k', 'opened', 'closed', 'opened_by', 'outcome', 'reason')


def timestamp(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat().replace('+00:00', 'Z') if value is not None else None


def iso(value):
    """A time as ISO seconds in UTC, from epoch seconds or an ISO string."""
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace('Z', '+00:00')).timestamp()
    return datetime.fromtimestamp(value, timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


def seconds(value):
    """Epoch seconds from an ISO string or a number."""
    if isinstance(value, str):
        return datetime.fromisoformat(value.replace('Z', '+00:00')).timestamp()
    return value


def normal(data):
    """Front matter in one shape for record formats 1, 2 and 3: every field, ISO seconds, no commit field."""
    data = dict(data)
    data.pop('commit', None)
    if set(data) - set(FIELDS) or data.get('created') is None:
        raise ValueError('Invalid record fields')
    for key in FIELDS:
        data.setdefault(key, [] if key in LISTS else {} if key == 'workers' else None)
    data['created'], data['closed'] = iso(data['created']), iso(data['closed'])
    data['iterations'] = [{key: iso(item.get(key)) if key in ('opened', 'closed') else item.get(key) for key in ITERATION}
                          for item in data['iterations']]
    return data


def front_lines(data):
    def shown(key):
        if key != 'iterations':
            return data[key]
        return [{name: value for name, value in item.items() if value is not None} for item in data[key]]
    return '\n'.join(key + ': ' + json.dumps(shown(key), ensure_ascii=False, separators=(',', ':'))
                     for key in FIELDS if shown(key) not in (None, [], {}))


def render(data, body):
    """Format 3: the record of one close. Empty fields are left out; the body is the ask, what was delivered,
    the decisions and the open items. The input limits bound its size."""
    data = normal(data)
    quote = lambda value: '\n'.join('> ' + line for line in value.split('\n'))
    decisions = ''.join('\n> - %s\n>   why: %s' % (item['decision'], item['why']) for item in body['decisions']) or '\n> none'
    items = ''.join('\n> - ' + text for text in body['open']) or '\n> none'
    return ('---\n' + front_lines(data) + '\n---\n## Ask\n' + quote(body['ask']) + '\n\n## Delivered\n' +
            quote(body['outcome']) + '\n\n## Decisions' + decisions + '\n\n## Open' + items + '\n')


def read(pathname):
    return parse(pathname.read_text(encoding='utf-8'))


def parse(text):
    """Front matter and body of a record of format 1, 2 (## Outcome) or 3 (## Delivered)."""
    front, rest = text.removeprefix('---\n').split('\n---\n', 1)
    data = normal(dict((key, json.loads(value)) for key, value in (line.split(': ', 1) for line in front.splitlines())))
    sections = {}
    for chunk in ('\n' + rest.rstrip('\n')).split('\n## ')[1:]:
        title, _, value = chunk.partition('\n')
        sections[title] = value.rstrip('\n')
    if 'Ask' not in sections or ('Outcome' in sections) == ('Delivered' in sections):
        raise ValueError('Invalid record body')
    def unquote(value):
        lines = value.split('\n')
        if any(not line.startswith('> ') and line != '>' for line in lines):
            raise ValueError('Invalid record body')
        return '\n'.join(line[2:] for line in lines)
    def entries(name):
        lines = unquote(sections[name]).split('\n') if sections.get(name) else []
        return [] if lines == ['none'] else lines
    pairs = entries('Decisions')
    if len(pairs) % 2 or any(not text.startswith('- ') or not why.startswith('  why: ') for text, why in zip(pairs[::2], pairs[1::2])):
        raise ValueError('Invalid record decisions')
    items = entries('Open')
    if any(not text.startswith('- ') for text in items):
        raise ValueError('Invalid record open items')
    return data, dict(ask=unquote(sections['Ask']), outcome=unquote(sections.get('Outcome', sections.get('Delivered'))),
                      decisions=[dict(decision=text[2:], why=why[7:]) for text, why in zip(pairs[::2], pairs[1::2])],
                      open=[text[2:] for text in items])


def front_matter(text):
    data = {}
    for line in text.removeprefix('---\n').split('\n---\n', 1)[0].splitlines():
        key, separator, value = line.partition(': ')
        if separator:
            try:
                data[key] = json.loads(value)
            except ValueError:
                pass
    return data
