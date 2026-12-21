"""Bot API rich messages built from stored Markdown, thin agent notes and exact reply quotes.

The outbox keeps Markdown. These functions build fresh wire dictionaries at send time, so no agent JSON or
competing rich copy reaches Telegram or the database."""

import json
import re
import unicodedata

from .formatting import ORDERED, blocks, html_to_text, inline_nodes, markdown_to_html, rendered_length

RICH_KINDS = ('report', 'parent-reply')
BLOCK_LIMIT = 500
COLUMN_LIMIT = 20
COPY_LABEL = 'Copy PR'
LANGUAGE = re.compile(r'[A-Za-z0-9_+.-]{1,32}')
NOTE_LIMIT = 800
NOTE_MARK = '🤖 '
SUMMARY_COLUMNS = 32
SENDER_COLUMNS = 12
QUOTE_LIMIT = 1024
CONTROL = re.compile(r'[\x00-\x1f\x7f-\x9f\u2028\u2029]')
MARKUP = re.compile(r'[\\`[*_~|]|^> ', re.MULTILINE)
PREFIXES = ('Replying to: ', 'Forwarded from ')


class _Overflow(Exception):
    pass


def _text(nodes):
    parts = []
    for node in nodes:
        if isinstance(node, str):
            part = node
        elif node[0] == 'code':
            part = {'type': 'code', 'text': node[1]}
        elif node[0] == 'url':
            part = {'type': 'url', 'text': _text(node[2]) or node[1], 'url': node[1]}
        else:
            part = {'type': node[0], 'text': _text(node[1])}
        if isinstance(part, str) and parts and isinstance(parts[-1], str):
            parts[-1] += part
        else:
            parts.append(part)
    return parts[0] if len(parts) == 1 else parts


def _lines(lines):
    nodes = []
    for index, line in enumerate(lines):
        nodes.extend((['\n'] if index else []) + inline_nodes(line))
    return _text(nodes)


def _cells(line):
    text = line.strip()
    text = text[1:] if text.startswith('|') else text
    text = text[:-1] if text.endswith('|') and not text.endswith('\\|') else text
    cells, start, index = [], 0, 0
    while index < len(text):
        if text[index] == '\\':
            index += 2
            continue
        if text[index] == '`':
            width = len(text[index:]) - len(text[index:].lstrip('`'))
            close = text.find('`' * width, index + width)
            index = close + width if close >= 0 else index + width
            continue
        if text[index] == '|':
            cells.append(text[start:index].strip())
            start = index + 1
        index += 1
    return cells + [text[start:].strip()]


def _table(lines):
    rows = [_cells(line) for line in [lines[0]] + lines[2:]]
    rule = _cells(lines[1])
    width = len(rule)
    if width > COLUMN_LIMIT or any(len(row) != width for row in rows):
        return None
    aligns = ['center' if cell.startswith(':') and cell.endswith(':') else 'right' if cell.endswith(':') else 'left'
              for cell in rule]
    return {'type': 'table', 'is_compact': True, 'cells': [
        [dict({'align': aligns[column], 'valign': 'top'}, **({'text': _lines([cell])} if cell else {}),
              **({'is_header': True} if not number else {})) for column, cell in enumerate(row)]
        for number, row in enumerate(rows)]}


def _copy_row(markup):
    """The keyboard row holding a single validated Copy PR button, as (index, url, button), or None."""
    from .buttons import STYLES
    from .store import Store
    found = []
    for index, row in enumerate((markup or {}).get('inline_keyboard', [])):
        button = row[0] if len(row) == 1 and isinstance(row[0], dict) else {}
        url = button.get('copy_text', {}).get('text') if isinstance(button.get('copy_text'), dict) else None
        if button.get('text') != COPY_LABEL or set(button) - {'text', 'copy_text', 'style'} or not isinstance(url, str):
            continue
        try:
            Store.validate_task_pr(url)
        except ValueError:
            continue
        found.append((index, url, dict({'text': COPY_LABEL, 'copy_text': {'text': url}},
                                       **({'style': button['style']} if button.get('style') in STYLES else {}))))
    return found[0] if len(found) == 1 else None


class _Builder:
    def __init__(self, copy):
        self.copy = copy
        self.count = 0
        self.rich = False
        self.moved = False

    def add(self, output, block, weight=1):
        self.count += weight
        if self.count > BLOCK_LIMIT:
            raise _Overflow()
        output.append(block)

    def paragraph(self, output, lines, top):
        if not lines:
            return
        self.add(output, {'type': 'paragraph', 'text': _lines(lines)})
        if top and self.copy and not self.moved and self.copy[1] in (line.strip() for line in lines):
            self.add(output, {'type': 'buttons', 'buttons': [self.copy[2]]})
            self.moved = True

    def items(self, output, items):
        """One list block from (value, text) items; a value marks an ordered list."""
        if not items:
            return
        self.add(output, {'type': 'list', 'items': [
            dict({'blocks': [{'type': 'paragraph', 'text': _lines([text])}]},
                 **({'value': value, 'type': '1'} if value is not None else {})) for value, text in items]}, 1 + len(items))
        items.clear()

    def convert(self, markdown, depth=0):
        output, lines, items = [], [], []
        top = depth == 0
        for kind, _, _, *content in blocks(markdown, depth):
            ordered = ORDERED.fullmatch(content[0]) if kind == 'line' else None
            item = (None, content[0]) if kind == 'bullet' else (int(ordered[1]), ordered[2]) if ordered else None
            if item is None or items and (items[0][0] is None) != (item[0] is None):
                self.items(output, items)
            if item is None and kind == 'line' and content[0].strip():
                lines.append(content[0])
                continue
            self.paragraph(output, lines, top)
            lines.clear()
            if item is not None:
                items.append(item)
                continue
            if kind == 'pre' and content[1]:
                self.add(output, dict({'type': 'pre', 'text': content[1]},
                                      **({'language': content[0]} if LANGUAGE.fullmatch(content[0]) else {})))
            elif kind == 'table':
                table = _table(content[0])
                self.rich = self.rich or table is not None
                self.add(output, table or {'type': 'pre', 'text': '\n'.join(content[0])},
                         1 + len(content[0]) if table else 1)
            elif kind == 'details':
                self.rich = True
                self.add(output, {'type': 'details', 'summary': _lines([content[0]]),
                                  'blocks': self.convert(content[1], depth + 1)})
            elif kind == 'expandable':
                self.rich = True
                self.add(output, {'type': 'expandable_blockquote', 'blocks': self.convert(content[0], depth + 1)})
            elif kind == 'quote':
                self.add(output, {'type': 'blockquote', 'blocks': [{'type': 'paragraph', 'text': _lines(content[0])}]}, 2)
            elif kind == 'heading':
                self.add(output, {'type': 'heading', 'size': content[0], 'text': _lines([content[1]])})
        self.paragraph(output, lines, top)
        self.items(output, items)
        return output


def _runs(text):
    """Visible characters of a rich text value; link destinations stay hidden."""
    if isinstance(text, str):
        return text
    if isinstance(text, list):
        return ''.join(map(_runs, text))
    return _runs(text.get('text', ''))


def _shown(output):
    """The text a reader sees in rich blocks, one line per block, cell, summary or item."""
    seen = []
    for block in output:
        seen.extend(_runs(block[key]) for key in ('summary', 'text') if key in block)
        seen.append(_shown(block.get('blocks', [])))
        seen.extend(_shown(item['blocks']) for item in block.get('items', []))
        seen.extend(_runs(cell.get('text', '')) for row in block.get('cells', []) for cell in row)
    return '\n'.join(seen)


def rich_message(markdown, markup=None):
    """(rich_message, keyboard or None) for a report that needs rich blocks, or None to keep the HTML path.

    Only a valid table, a disclosure, an expandable quote or a Copy PR row beside its standalone link makes
    a report rich. The Copy PR row moves into the report; other buttons stay on the keyboard. A copy whose
    text the rich blocks would no longer show keeps the HTML path, where it stays visible."""
    if not re.search(r'\||<details>|<blockquote expandable>', markdown) and not markup:
        return None
    copy = _copy_row(markup)
    builder = _Builder(copy)
    try:
        output = builder.convert(markdown)
    except _Overflow:
        return None
    if not (builder.rich or builder.moved):
        return None
    seen = _shown(output)
    if any(button['copy_text']['text'] not in seen for row in (markup or {}).get('inline_keyboard', [])
           for button in row if 'copy_text' in button):
        return None
    keyboard = markup
    if builder.moved:
        rows = [row for index, row in enumerate(markup['inline_keyboard']) if index != copy[0]]
        keyboard = dict(markup, inline_keyboard=rows) if rows else None
    return {'blocks': output}, keyboard


def _flat(markdown, depth=0):
    output = []
    lines = markdown.split('\n')
    cursor = 0
    for kind, first, end, *content in blocks(markdown, depth):
        if kind in ('details', 'expandable'):
            output.extend(lines[cursor:first])
            output.extend((['**' + content[0] + '**'] if kind == 'details' else []) + [_flat(content[-1], depth + 1)])
            cursor = end
    return '\n'.join(output + lines[cursor:])


def _rows(lines):
    header = _cells(lines[0])
    rows = []
    for line in lines[2:]:
        cells = _cells(line)
        labelled = [(header[index] + ': ' if index < len(header) and header[index] else '') + cell
                    for index, cell in enumerate(cells)]
        rows.append(' · '.join(labelled))
    return '\n'.join(rows) or ' · '.join(cell for cell in header if cell) or lines[0]


def fit(markdown, limit):
    """Markdown whose every table, disclosure and expandable quote fits one part of `limit` rendered characters.

    A larger table becomes header-labelled rows, or its header cells when it has no rows; a larger disclosure
    becomes a bold summary and a flat body, so the splitter never has to cut through one."""
    lines = markdown.split('\n')
    output = []
    cursor = 0
    for kind, first, end, *content in blocks(markdown):
        if kind not in ('table', 'details', 'expandable'):
            continue
        segment = '\n'.join(lines[first:end])
        if rendered_length(segment) <= limit:
            continue
        output.extend(lines[cursor:first])
        output.append(_rows(content[0]) if kind == 'table' else _flat(segment))
        cursor = end
    return markdown if not cursor else '\n'.join(output + lines[cursor:])


def _joins(char):
    return bool(unicodedata.combining(char)) or unicodedata.category(char) in ('Mn', 'Me', 'Cf') or (
        '\U0001f3fb' <= char <= '\U0001f3ff')


def _regional(char):
    return '\U0001f1e6' <= char <= '\U0001f1ff'


def _clusters(text):
    """Characters a reader sees as one: a base with its marks, variation selector, skin tone and ZWJ
    partners, or a flag's two regional indicators."""
    clusters = []
    for char in text:
        if clusters and (_joins(char) or clusters[-1][-1] == '\u200d'
                         or _regional(char) and len(clusters[-1]) == 1 and _regional(clusters[-1])):
            clusters[-1] += char
        else:
            clusters.append(char)
    return clusters


def _width(cluster):
    if '\ufe0f' in cluster or _regional(cluster[0]) or any(
            unicodedata.east_asian_width(char) in ('W', 'F') for char in cluster):
        return 2
    return 0 if _joins(cluster[0]) else 1


def columns(text):
    """Display columns: wide CJK and emoji presentation count two, combining marks and joiners zero."""
    return sum(map(_width, _clusters(text)))


def clip(text, limit):
    """Text within `limit` display columns, cut between whole clusters with an ellipsis that has its own
    column reserved."""
    if columns(text) <= limit:
        return text
    kept, used = [], 0
    for cluster in _clusters(text):
        used += _width(cluster)
        if used > limit - 1:
            break
        kept.append(cluster)
    return ''.join(kept).rstrip() + '…'


def _clean(text):
    return ' '.join(CONTROL.sub(' ', text).split())


def note_summary(sender, body):
    """One collapsed line `🤖 <sender> · <first meaningful line>` of at most SUMMARY_COLUMNS columns."""
    preview = next((line for line in (_clean(raw).strip(' #>*-•`|') for raw in body.split('\n'))
                    if any(char.isalnum() for char in line)), '')
    head = NOTE_MARK + clip(_clean(sender), SENDER_COLUMNS if preview else SUMMARY_COLUMNS - columns(NOTE_MARK))
    room = SUMMARY_COLUMNS - columns(head + ' · ')
    return head + ' · ' + clip(preview, room) if preview and room >= 4 else head


def note_parts(text):
    marker, _, body = text.partition('\n')
    return marker[len(NOTE_MARK):] if marker.startswith(NOTE_MARK) else marker, body


def note_message(text):
    """A local note as one closed details block whose nested expandable quote holds the bounded excerpt."""
    sender, body = note_parts(text)
    summary = note_summary(sender, body)
    shown = body.strip() or '…'
    if _clean(sender) and _clean(sender) not in summary:
        shown = _clean(sender) + '\n' + shown
    return {'blocks': [{'type': 'details', 'summary': summary, 'blocks': [
        {'type': 'expandable_blockquote', 'blocks': [{'type': 'paragraph', 'text': shown}]}]}]}


def note_entities(text):
    """The fallback note's single expandable quote entity over the body, in UTF-16 units."""
    marker, _, body = text.partition('\n')
    return [{'type': 'expandable_blockquote', 'offset': len((marker + '\n').encode('utf-16-le')) // 2,
             'length': len(body.encode('utf-16-le')) // 2}]


def note_text(store, sender, body, limit=NOTE_LIMIT):
    """The stored note `🤖 sender\\nexcerpt`, scrubbed before the excerpt is cut, or None when strict
    scrubbing cannot load the vault. One vault read serves sender and body. A redaction keeps its rotation
    warning after the cut."""
    from .store import _known_token_scrubber
    from .vault import VaultError
    try:
        known = _known_token_scrubber(store.vault, strict=True)
    except VaultError:
        return None
    sender, flagged = store._redact_report(sender.replace('\x00', ''), known)
    body, rotation = store._redact_report(body.replace('\x00', ''), known)
    sender = _clean(sender[:len(sender) - len(flagged)])
    body = body[:len(body) - len(rotation)]
    if limit and len(body) > limit:
        cut = max(body.rfind('\n', limit // 2, limit - 1), body.rfind(' ', limit // 2, limit - 1))
        body = body[:cut if cut > 0 else limit - 1].rstrip() + '…'
    return NOTE_MARK + sender + '\n' + body + (rotation or flagged)


def rescrub_note(store, text):
    """Scrub a queued note again just before delivery, so notes queued by older code are covered."""
    return note_text(store, *note_parts(text), limit=None)


def quote_fields(row):
    """ReplyParameters quote fields from the row's reply_quote JSON, or nothing when absent or malformed."""
    try:
        quote = json.loads(row.get('reply_quote') or 'null')
    except ValueError:
        return {}
    if not isinstance(quote, dict) or not isinstance(quote.get('text'), str) or not quote['text']:
        return {}
    position = quote.get('position')
    return dict({'quote': quote['text']}, **({'quote_position': position} if type(position) is int else {}))


def unquoted(parameters):
    """The same parameters without quote fields, or None when they carry no quote."""
    reply = (parameters or {}).get('reply_parameters')
    if not isinstance(reply, dict) or 'quote' not in reply:
        return None
    return dict(parameters, reply_parameters={key: value for key, value in reply.items() if not key.startswith('quote')})


def reply_quote(store, quote, stored):
    """The reply_quote JSON for an exact, unique and scrub-safe selection in a stored owner message.

    The position counts UTF-16 units in the owner's own words, so it is set only when the stored text
    carries no Markdown or `> ` quote line that Torii could have added; otherwise Telegram locates the
    unique literal. Overlapping matches count as repeats."""
    from .buttons import unsafe
    if not quote.strip() or len(quote) > QUOTE_LIMIT:
        raise ValueError('quote must be 1 to 1,024 characters copied from the reply_to message.')
    original = stored
    while original.startswith(PREFIXES) and '\n' in original:
        original = original.partition('\n')[2]
    plain = not MARKUP.search(original)
    haystack = original if plain else html_to_text(markdown_to_html(original), link_urls=False)
    first = haystack.find(quote)
    if first < 0 or haystack.find(quote, first + 1) >= 0:
        raise ValueError('quote must appear exactly once in the reply_to message; copy a longer, exact part of it.')
    if unsafe(store, quote):
        raise ValueError('quote was refused because it could carry a secret.')
    position = len(original[:first].encode('utf-16-le')) // 2 if plain else None
    return json.dumps(dict({'text': quote}, **({'position': position} if plain else {})), ensure_ascii=False)
