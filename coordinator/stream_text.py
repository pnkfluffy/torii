"""Preview text for a parent answer that is still being written: the longest prefix that passes the outbound secret checks.

The checks run on the whole joined answer every time. A suffix that could still grow into a secret is held until
more text settles it, never released by time. A secret source that is missing, linked, unreadable or changing
suppresses all generated text. A source counts as missing once this process has seen it, or for the vault, while an
envelope holds a filled value."""

import os
import re
import stat
from dataclasses import dataclass

from . import store as store_module
from .records_redact import ASSIGNMENT, redact
from .scrub import TOKEN, Scrubber


CANDIDATE_BYTES = 16 * 1024
VISIBLE_UNITS = 3500
SEPARATOR = '\n\n'
KEY_BLOCK = '-----BEGIN'
OPEN_WINDOW = 256
OPEN = re.compile(r'''(?i)(?:\b(?:bearer|basic|authorization|[\w-]{0,64}(?:token|secret|password|passwd|api[_-]?key'''
                  r'''|credential)[\w-]{0,64})["']?\s*[:=]?\s*)$''')
AUTHORIZATION = re.compile(r'''(?i)\b(?:authorization|bearer)["']?\s*[:=]''')
URL_LOGIN = re.compile(r'(?i)\b[a-z][a-z0-9+.-]{0,31}://[^\s/@]{1,256}@')
_seen = set()


class Unavailable(Exception):
    """A secret source is missing, unreadable, or changed while Torii read it."""


@dataclass(frozen=True)
class Known:
    """Every form of every known secret value, and the version of the sources it came from."""

    forms: tuple
    version: tuple


def _stat(path, regular=True):
    try:
        info = os.stat(path, follow_symlinks=False)
    except FileNotFoundError:
        if str(path) in _seen:
            raise Unavailable('missing') from None
        return ('absent',)
    except OSError:
        raise Unavailable('unreadable') from None
    if regular and not stat.S_ISREG(info.st_mode):
        raise Unavailable('linked' if stat.S_ISLNK(info.st_mode) else 'unreadable')
    _seen.add(str(path))
    return (info.st_ino, info.st_size, info.st_mtime_ns, info.st_mode)


def _token_paths(homes):
    for home in homes:
        folder = home / '.config' / 'torii-secrets'
        try:
            names = {name for name in os.listdir(folder) if name.endswith('.token')}
        except FileNotFoundError:
            if str(folder) in _seen:
                raise Unavailable('missing') from None
            continue
        except OSError:
            raise Unavailable('unreadable') from None
        names.update(os.path.basename(path) for path in _seen if os.path.dirname(path) == str(folder))
        yield folder, [folder / name for name in sorted(names)]


def version(vault, homes=None):
    """The identity of every secret source. It changes when a source is replaced, edited, added or removed."""
    path = getattr(vault, 'path', None)
    if path is None:
        raise Unavailable('missing')
    homes = store_module._secret_homes() if homes is None else homes
    return (_stat(path),) + tuple((str(folder), _stat(folder, False)) + tuple(_stat(item) for item in paths)
                                  for folder, paths in _token_paths(homes))


def _read(path):
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(descriptor, 'rb') as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise Unavailable('unreadable')
            return stream.read().decode('utf-8').strip()
    except (OSError, UnicodeError):
        raise Unavailable('unreadable') from None


def known(vault, homes=None, store=None):
    """Load every vault value and token file, of any length, or raise Unavailable. With `store`, a vault file that
    is absent while an envelope holds a filled value counts as missing."""
    from .vault import VaultError
    homes = store_module._secret_homes() if homes is None else homes
    before = version(vault, homes)
    if (store is not None and before[0] == ('absent',)
            and store.db.execute("SELECT 1 FROM envelopes WHERE state='filled' LIMIT 1").fetchone()):
        raise Unavailable('missing')
    try:
        values = [value for value in vault.scrub_values() if isinstance(value, str)]
    except VaultError:
        raise Unavailable('unreadable') from None
    values += [_read(path) for _, paths in _token_paths(homes) for path in paths]
    if version(vault, homes) != before:
        raise Unavailable('changing')
    forms = Scrubber({str(index): value for index, value in enumerate(values) if value}).forms
    return Known(tuple(form for form, _ in forms if form), before)


def current(secrets, vault, homes=None):
    """Whether the sources are still the ones `secrets` was loaded from."""
    try:
        return version(vault, homes) == secrets.version
    except Unavailable:
        return False


def flagged(text, forms):
    """Whether text holds a known value or anything the outbound checks treat as a credential."""
    return (any(form in text for form in forms) or bool(TOKEN.search(text)) or bool(ASSIGNMENT.search(text))
            or bool(AUTHORIZATION.search(text)) or bool(URL_LOGIN.search(text)) or bool(redact(text, outbound=True)[1]))


def _known_start(text, end, forms):
    start = end
    for form in forms:
        position = text.find(form[0], max(0, end - len(form) + 1), end)
        while position != -1 and position < start:
            if form.startswith(text[position:end]):
                start = position
                break
            position = text.find(form[0], position + 1, end)
    return start


def _cut(text, forms):
    """The end of the longest prefix that no further text can turn into a secret."""
    end = len(text)
    while True:
        cut = end
        while cut and not text[cut - 1].isspace():
            cut -= 1
        cut = _known_start(text, cut, forms)
        opened = OPEN.search(text, max(0, cut - OPEN_WINDOW), cut)
        if opened:
            cut = opened.start()
        block = text.rfind(KEY_BLOCK, 0, cut)
        if block != -1:
            cut = block
        if cut == end:
            return end
        end = cut


def _units_end(text, limit):
    units = 0
    for index, character in enumerate(text):
        units += 2 if ord(character) > 0xFFFF else 1
        if units > limit:
            return index
    return len(text)


class Candidate:
    """The answer items of one turn in their order, joined in at most CANDIDATE_BYTES. Only the last item grows,
    by extending its text. An item that would pass the cap, or any other change, stops the candidate."""

    def __init__(self):
        self.items = {}
        self.full = False

    def update(self, item_id, snapshot):
        """Replace the last item's text, or add an item after it. Return False when the candidate stopped."""
        item_id = str(item_id)
        last = next(reversed(self.items), None) if self.items else None
        if self.full or item_id in self.items and (item_id != last or not snapshot.startswith(self.items[item_id])):
            self.full = True
            return False
        items = dict(self.items, **{item_id: snapshot})
        if len(SEPARATOR.join(items.values()).encode('utf-8', 'surrogatepass')) > CANDIDATE_BYTES:
            self.full = True
            return False
        self.items = items
        return True

    def visible(self, secrets):
        """The safe prefix to show: '' while nothing is safe yet, None when the answer carries a secret. The holds
        read the items run together, so a value split across two items is held like one split across deltas."""
        parts = list(self.items.values())
        text = ''.join(parts)
        if flagged(text, secrets.forms) or flagged(SEPARATOR.join(parts), secrets.forms):
            return None
        left, kept = _cut(text, secrets.forms), []
        for part in parts:
            kept.append(part[:left])
            left -= len(part)
            if left <= 0:
                break
        shown = SEPARATOR.join(kept)
        shown = shown[:_units_end(shown, VISIBLE_UNITS)]
        shown = shown[:_cut(shown, secrets.forms)].rstrip()
        if flagged(shown, secrets.forms):
            return None
        return shown
