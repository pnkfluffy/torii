"""Telegram inline buttons: exact input shapes, secret checks, safe copies, and finished-card rendering.

Every function builds fresh dictionaries, so no unrecognized key reaches Telegram."""

import html
import json
import re

from .formatting import html_to_text, markdown_to_html
from .records_redact import opaque, redact
from .scrub import TOKEN


STYLES = ('primary', 'danger', 'success')
CALLBACK_BYTES = 64
COPY_LIMIT = 256
RESERVED = ('torii:', 'wait:', 'envelope:', 'signin:', 'update:')
PRIVATE = ('envelope:', 'signin:')
OWNED = ('torii:', 'envelope:', 'signin:', 'update:')
CHOSEN = '✓ '
MARKED = re.compile(r'\A(?:\s*✓)+\s*')
FIXED = frozenset(('Fill privately', 'Cancel', 'Cancel sign-in', 'Revoke', 'Remove', 'Rotate', 'Confirm', 'Done',
                   'Refresh', 'Back', 'Try again', 'Ask again', 'Check again', 'Fix permissions', 'Sign in', 'Turn on',
                   'Update', 'Accounts', 'Projects', 'Open jobs', 'Usage policy', 'Models ›', 'This topic ›',
                   '‹ Previous', 'Next ›', 'Previous projects', 'Next projects', 'Start setup', 'New project',
                   'Existing project', 'Link this topic', 'Add Claude', 'Add ChatGPT', 'Add Antigravity',
                   'Connect Claude', 'Close, keep folder', 'Close and move folder to Trash'))
ANSWERED = 'Answered'
TEXT_LIMIT = 4096
CONTROL = re.compile(r'[\x00-\x1f\x7f-\x9f\u2028\u2029]')
COMMIT = re.compile(r'[0-9a-f]{40}(?:[0-9a-f]{24})?\Z')
COMMANDS = (re.compile(r'git show [0-9a-f]{7,64}\Z'), re.compile(r'git status --short\Z'))
LITERAL = re.compile(r'(?:https?://)?[A-Za-z0-9][A-Za-z0-9._/+,-]*\Z')
PLACEHOLDER = re.compile(r'(?i)\.\.|x{3,}|\b(?:your|my)[_-]|\btodo\b|changeme|placeholder')
WORD = re.compile(r'[A-Za-z0-9_-]+')
FORM = ('a button list: rows of {text not starting with ✓, optional style primary, danger or success, '
        'and one action}. The action is callback_data of 1 to 64 bytes')
REFUSED = ('Buttons were refused. Use plain labels, and copy only a commit, PR link, git show or git status '
           '--short command, or one clean word that the message shows.')


def _label(value):
    return type(value) is str and bool(value.strip()) and not CONTROL.search(value) and not MARKED.match(value)


def _button(button, op):
    if type(button) is not dict:
        return None
    actions = [key for key in ('callback_data', 'copy_text') if key in button]
    allowed = {'text', 'style', 'callback_data'} | ({'copy_text'} if op == 'telegram.send' else set())
    if set(button) - allowed or len(actions) != 1 or not _label(button.get('text')):
        return None
    clean = {'text': button['text']}
    if 'style' in button:
        if type(button['style']) is not str or button['style'] not in STYLES:
            return None
        clean['style'] = button['style']
    if actions == ['callback_data']:
        data = button['callback_data']
        if (type(data) is not str or not 1 <= len(data.encode('utf-8')) <= CALLBACK_BYTES or CONTROL.search(data)
                or data.startswith(RESERVED)):
            return None
        clean['callback_data'] = data
        return clean
    copy = button['copy_text']
    if (type(copy) is not dict or set(copy) != {'text'} or type(copy['text']) is not str
            or not 1 <= len(copy['text']) <= COPY_LIMIT or CONTROL.search(copy['text'])):
        return None
    clean['copy_text'] = {'text': copy['text']}
    return clean


def parse(value, op):
    """Return (rows, None) or (None, problem) for buttons an agent sent to `op`, as a list or a JSON string."""
    form = FORM + (', or copy_text {text} of 1 to 256 characters' if op == 'telegram.send' else '') + '; one primary at most'
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None, form
    if type(value) is not list or not all(type(row) is list and row for row in value):
        return None, form
    rows = [[_button(button, op) for button in row] for row in value]
    flat = [button for row in rows for button in row]
    if None in flat or sum(button.get('style') == 'primary' for button in flat) > 1:
        return None, form
    return rows, None


def _scrubber(store):
    """The strict scrubber and the vault state: ok, missing or unreadable."""
    from .store import _known_token_scrubber
    from .vault import VaultError
    vault = getattr(store, 'vault', None)
    try:
        return _known_token_scrubber(vault, strict=True, min_length=1), 'ok' if vault is not None else 'missing'
    except VaultError:
        return _known_token_scrubber(None), 'unreadable'


def _leaks(scrub, text):
    return scrub(text) != text or bool(redact(text, outbound=True)[1]) or bool(TOKEN.search(text))


def unsafe(store, text):
    """Whether outbound text could carry a secret, or the vault that would prove it cannot be read."""
    scrub, vault = _scrubber(store)
    return vault == 'unreadable' or _leaks(scrub, text)


def _trusted(text):
    from .store import Store
    try:
        Store.validate_task_pr(text)
        return True
    except ValueError:
        return bool(COMMIT.fullmatch(text)) or any(command.fullmatch(text) for command in COMMANDS)


def visible(markdown):
    """The text a reader sees once Torii renders stored Markdown: no markup and no hidden link destinations."""
    return html_to_text(markdown_to_html(markdown), link_urls=False)


def copyable(text, shown=None):
    """A trusted field or one clean token, never a shell command or an assignment; with `shown`, the
    rendered text of the message that carries the keyboard must contain it."""
    if shown is not None and text not in visible(shown):
        return False
    return _trusted(text) or (bool(LITERAL.fullmatch(text)) and not PLACEHOLDER.search(text)
                              and not any(opaque(word) for word in WORD.findall(text)))


def check(store, rows):
    """Raise ValueError before persistence when a label, callback or copy could carry a secret."""
    scrub, vault = _scrubber(store)
    for button in (button for row in rows for button in row):
        copy = button.get('copy_text', {}).get('text')
        if (_leaks(scrub, button['text']) or 'callback_data' in button and _leaks(scrub, button['callback_data'])
                or copy is not None and (vault == 'unreadable' or _leaks(scrub, copy) or not copyable(copy))):
            raise ValueError(REFUSED)


def shown(rows, text):
    """Whether every copy appears in `text`, the stored part that carries the keyboard."""
    return all(copyable(button['copy_text']['text'], text) for row in rows for button in row if 'copy_text' in button)


def plain_markup(markup, text):
    """Keep copies that still appear literally in the plain retry body."""
    rows = [[button for button in line if 'copy_text' not in button or button['copy_text']['text'] in text]
            for line in markup['inline_keyboard']]
    return dict(markup, inline_keyboard=[row for row in rows if row])


def _fixed(button, kind, keyboard):
    """Whether the label is Torii's own constant text: a fixed label on a Torii action, or a finished
    Torii control. Agents reach only report callbacks and wait labels, which stay dynamic."""
    text = button.get('text', '')
    if 'disabled' in button:
        if kind == 'wait-ask' or kind == 'poll-stop' and keyboard == [[disabled(ANSWERED)]]:
            return keyboard == [[disabled(ANSWERED)]]
        return text.startswith(CHOSEN) and text[len(CHOSEN):] in FIXED
    return text in FIXED and ('url' in button or str(button.get('callback_data', '')).startswith(OWNED))


def deliverable(store, row):
    """The row's markup JSON rechecked just before delivery, without buttons that became unsafe."""
    markup = json.loads(row['reply_markup'])
    scrub, vault = _scrubber(store)
    keyboard = markup.get('inline_keyboard', [])
    flat = [button for line in keyboard for button in line]
    kind = row.get('kind')
    private = kind == 'envelope' or any(str(button.get('callback_data', '')).startswith(PRIVATE) for button in flat)
    kept = []
    for line in keyboard:
        safe = []
        for button in line:
            data = button.get('callback_data')
            copy = button.get('copy_text', {}).get('text')
            if (not _fixed(button, kind, keyboard)
                    and ('disabled' in button and vault != 'ok' or _leaks(scrub, button.get('text', '')))
                    or data is not None and not data.startswith(RESERVED) and _leaks(scrub, data)
                    or copy is not None and (private or vault != 'ok' or _leaks(scrub, copy)
                                             or not copyable(copy, row['text']))):
                continue
            safe.append(button)
        if safe:
            kept.append(safe)
    omitted = len(flat) - sum(map(len, kept))
    if not omitted:
        return row['reply_markup']
    from . import problems
    problems.record(store, 'secrets', 'button-omitted', 'outbox=%s count=%d' % (row['id'], omitted), topic=row['topic'],
                    every=300)
    if not kept:
        return json.dumps({'inline_keyboard': []}) if row.get('edit_message') else None
    return json.dumps(dict(markup, inline_keyboard=kept))


def wait_keyboard(wait, rows, force_reply=False):
    """An owner wait's keyboard: `wait:<id>:<index>` by flat position, keeping only label and style."""
    keyboard = []
    index = 0
    for row in rows:
        keyboard.append([dict({'text': button['text'], 'callback_data': 'wait:%d:%d' % (wait, index + offset)},
                              **({'style': button['style']} if button.get('style') in STYLES else {}))
                         for offset, button in enumerate(row)])
        index += len(row)
    if not keyboard:
        return None
    return dict({'inline_keyboard': keyboard}, **({'force_reply': True} if force_reply else {}))


def disabled(label):
    return {'text': label, 'disabled': {}}


def completion(rows, chosen=None):
    """A finished card: each label disabled with only the chosen flat index marked, or Answered for a typed reply.

    A stored label that already starts with the mark loses it, so the mark names one choice."""
    if chosen is None:
        return {'inline_keyboard': [[disabled(ANSWERED)]]}
    keyboard = []
    index = 0
    for row in rows:
        line = []
        for label in row:
            stripped = MARKED.sub('', label)
            line.append(disabled(CHOSEN + (stripped or label) if index == chosen else stripped or '…'))
            index += 1
        keyboard.append(line)
    return {'inline_keyboard': keyboard}


def finished(markup):
    """Whether stored markup JSON is a nonempty keyboard whose buttons are all disabled."""
    flat = [button for line in json.loads(markup or '{}').get('inline_keyboard', []) for button in line]
    return bool(flat) and all('disabled' in button for button in flat)


def fallback(parameters):
    """Bot API parameters with a compatible keyboard after Telegram refused the keyboard, or None.

    Style, reply focus and disabled buttons go; a disabled button never becomes a live one. An edit that
    loses a chosen button names it in a bounded Selected line instead, shortening a long text to keep it."""
    markup = parameters.get('reply_markup')
    if type(markup) is not dict:
        return None
    rows = []
    selected = None
    for line in markup.get('inline_keyboard', []):
        live = []
        for button in line:
            if 'disabled' in button:
                if selected is None and button.get('text', '').startswith(CHOSEN):
                    selected = button['text'][len(CHOSEN):]
                continue
            live.append({key: value for key, value in button.items() if key != 'style'})
        if live:
            rows.append(live)
    compatible = {'inline_keyboard': rows}
    if compatible == markup:
        return None
    changed = dict(parameters, reply_markup=compatible)
    if 'message_id' not in parameters:
        if not rows:
            changed.pop('reply_markup')
        return changed
    if selected:
        line = '\n\nSelected · ' + (selected if len(selected) <= 40 else selected[:39] + '…')
        rich = changed.get('parse_mode') == 'HTML'
        text = html_to_text(changed['text'], link_urls=False) if rich else changed['text']
        if len(text) + len(line) <= TEXT_LIMIT:
            changed['text'] += html.escape(line) if rich else line
        else:
            changed.pop('parse_mode', None)
            changed['text'] = text[:TEXT_LIMIT - len(line) - 1].rstrip() + '…' + line
    return changed
