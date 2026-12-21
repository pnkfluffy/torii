"""Preview text checks across deltas, and the provider-neutral turn stream that feeds them."""

import asyncio
import json
import os
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from coordinator import control_api, parent_replies, parent_state, parent_streams, stream_stops, stream_text
from coordinator.host import HostClient
from coordinator.parent_streams import Activity, Answer, Progress, Stream, TurnRef
from coordinator.service import Service
from coordinator.store import Store
from coordinator.vault import FileVault


def made(*parts):
    """A synthetic secret, joined at runtime so that no scanner sees it in the source."""
    return ''.join(parts)


AROUND = ('Here is what I found ', ' and the rest of the answer follows here. ')
KNOWN_VALUES = (
    made('Q'), made('Q', 'z'), made('Q', 'z', '7'),
    made('north', ' ', 'wind', ' ', 'falls'),
    made('pa', '"', 'ss', '\\', 'wd'),
    made('caf', '\u00e9', '-', '\u732b', '-', 'ok'),
    made('line', '-one', '\n', 'line', '-two'),
    made('Zt8', 'kQ2', 'vR5', 'mW1', 'xY4', 'nB7'),
)


def shapes():
    return (
        ('sk-', made('sk-', 'A1b2C3d4', 'E5f6G7h8', 'I9j0K1')),
        ('ghp_', made('ghp_', 'a1B2c3D4e5', 'F6g7H8i9J0', 'k1L2m3N4o5', 'P6q7R8')),
        ('5', made('5', '1234', '5678', ':', 'AAbbCCddEEffGGhhIIjjKKllMMnnOOpp')),
        ('eyJ', made('eyJ', 'hbGciOi', '.', 'eyJzdWIiOi', '.', 'c2lnbmF0dXJl')),
        ('Bearer', made('Bearer ', 'kQ2vR5mW1x', 'Y4nB7Zt8a9')),
        ('password', made('password', '=', 'hunt', 'er2')),
        ('api_key', made('api_key', ': ', '"long ', 'phrase"')),
        ('https', made('https://', 'user', ':', 'pw', '@host/x')),
        ('-----', made('-----BEGIN RSA ', 'PRIVATE KEY-----\n', 'MIIBOgIBAAJB', '\n-----END RSA PRIVATE KEY-----')),
    )


def forms(value):
    return {value, json.dumps(value)[1:-1], json.dumps(value, ensure_ascii=False)[1:-1]}


class Sources:
    """A real vault and token folder in a temporary state directory."""

    def __init__(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.vault = FileVault(self.root / 'state')
        self.home = self.root / 'home'
        self.folder = self.home / '.config' / 'torii-secrets'
        self.folder.mkdir(parents=True)

    def known(self):
        return stream_text.known(self.vault, [self.home])

    def close(self):
        self.temp.cleanup()


def shown(secrets, *items):
    candidate = stream_text.Candidate()
    for index, item in enumerate(items):
        candidate.update(str(index), item)
    return candidate.visible(secrets)


class PreviewTextTests(unittest.TestCase):
    def setUp(self):
        self.sources = Sources()
        self.addCleanup(self.sources.close)

    def assert_never_shown(self, secrets, full, start):
        """Feed `full` at every character boundary, in one item and split over two items, and check that no
        preview reaches the secret that begins at `start`."""
        seen = []
        for end in range(len(full) + 1):
            for split in sorted({0, end // 2, end}):
                text = shown(secrets, *[part for part in (full[:split], full[split:end]) if part])
                if text is not None:
                    flat = text.replace(stream_text.SEPARATOR, '') if 0 < split < end else text
                    self.assertLessEqual(len(flat), start, (full, end, split, text))
                    self.assertTrue(full.startswith(flat), (full, end, split, text))
                    seen.append(flat)
        self.assertIn('', seen)
        self.assertIn(AROUND[0].rstrip(), seen)
        self.assertIsNone(shown(secrets, full))

    def test_a_known_value_is_never_shown_whatever_the_split(self):
        for number, value in enumerate(KNOWN_VALUES):
            self.sources.vault.put('VALUE_%d' % number, value)
        secrets = self.sources.known()
        for value in KNOWN_VALUES:
            for form in forms(value):
                with self.subTest(form=form):
                    self.assert_never_shown(secrets, AROUND[0] + form + AROUND[1], len(AROUND[0]))

    def test_a_secret_shape_is_never_shown_whatever_the_split(self):
        secrets = self.sources.known()
        for label, shape in shapes():
            with self.subTest(shape=label):
                self.assert_never_shown(secrets, AROUND[0] + shape + AROUND[1], len(AROUND[0]))

    def test_a_short_token_file_value_counts(self):
        (self.sources.folder / 'short.token').write_text(made('Q', 'z') + '\n')
        secrets = self.sources.known()
        self.assertIn(made('Q', 'z'), secrets.forms)
        self.assertIsNone(shown(secrets, 'see Qz here'))
        self.assertEqual(shown(secrets, 'see Q'), 'see')

    def test_an_assignment_waiting_for_its_value_is_held(self):
        secrets = self.sources.known()
        self.assertEqual(shown(secrets, 'Set the password: '), 'Set the')
        self.assertEqual(shown(secrets, 'Send the header Bearer '), 'Send the header')
        self.assertIsNone(shown(secrets, 'Send Authorization: Bearer '))
        self.assertEqual(shown(secrets, 'The key\n-----BEGIN OPENSSH PRIV'), 'The key')

    def test_plain_prose_shows_up_to_the_unfinished_word(self):
        secrets = self.sources.known()
        self.assertEqual(shown(secrets, ''), '')
        self.assertEqual(shown(secrets, 'H'), '')
        self.assertEqual(shown(secrets, 'The build passed and the depl'), 'The build passed and the')
        self.assertEqual(shown(secrets, 'First part.', ' Second'), 'First part.')

    def test_a_cumulative_item_replaces_its_text(self):
        secrets = self.sources.known()
        candidate = stream_text.Candidate()
        candidate.update('a', 'One two ')
        candidate.update('a', 'One two three four ')
        self.assertEqual(candidate.visible(secrets), 'One two three four')
        candidate.update('b', 'Five six ')
        self.assertEqual(candidate.visible(secrets), 'One two three four \n\nFive six')

    def test_an_earlier_item_that_changes_stops_the_candidate(self):
        self.sources.vault.put('VALUE', made('abc', 'def'))
        secrets = self.sources.known()
        candidate = stream_text.Candidate()
        candidate.update('a', 'key is abc')
        self.assertTrue(candidate.update('b', 'next ok'))
        self.assertFalse(candidate.update('a', 'key is ' + made('abc', 'def')))
        self.assertTrue(candidate.full)
        self.assertNotIn('def', candidate.visible(secrets))
        other = stream_text.Candidate()
        other.update('a', 'First text')
        self.assertFalse(other.update('a', 'Changed'))

    def test_a_lone_surrogate_is_counted_without_raising(self):
        candidate = stream_text.Candidate()
        self.assertTrue(candidate.update('a', 'odd \ud800 text '))
        self.assertEqual(candidate.visible(self.sources.known()), 'odd \ud800 text')

    def test_a_long_repeated_run_is_checked_quickly(self):
        secrets = self.sources.known()
        started = time.monotonic()
        for text in ('a-' * 8190 + ' ok', 'x://' * 4000, '1' * 16000 + ' ok'):
            shown(secrets, text)
        self.assertLess(time.monotonic() - started, 2)

    def test_common_prose_keeps_its_preview(self):
        secrets = self.sources.known()
        self.assertEqual(shown(secrets, 'Start with a basic example and go on '), 'Start with a basic example and go on')

    def test_the_candidate_stops_growing_at_its_cap(self):
        candidate = stream_text.Candidate()
        self.assertTrue(candidate.update('a', 'word ' * 3000))
        self.assertFalse(candidate.update('a', 'word ' * 3300))
        self.assertTrue(candidate.full)
        self.assertEqual(candidate.items['a'], 'word ' * 3000)
        self.assertFalse(candidate.update('b', 'more'))
        self.assertEqual(list(candidate.items), ['a'])

    def test_the_visible_slice_fits_telegram_on_a_safe_boundary(self):
        secrets = self.sources.known()
        text = shown(secrets, 'word ' * 1000)
        self.assertLessEqual(len(text.encode('utf-16-le')) // 2, stream_text.VISIBLE_UNITS)
        self.assertTrue(text.endswith('word'))
        wide = shown(secrets, '\U0001F600x ' * 1500)
        self.assertLessEqual(len(wide.encode('utf-16-le')) // 2, stream_text.VISIBLE_UNITS)
        self.assertTrue(wide.endswith('\U0001F600x'))
        crossing = shown(secrets, 'word ' * 699 + 'abcdefgh tail ')
        self.assertTrue(crossing.endswith('word'), crossing[-20:])

    def test_a_missing_vault_suppresses_previews(self):
        with self.assertRaises(stream_text.Unavailable):
            stream_text.known(None, [self.sources.home])

    def test_an_unreadable_source_suppresses_previews(self):
        (self.sources.folder / 'folder.token').mkdir()
        with self.assertRaises(stream_text.Unavailable):
            self.sources.known()
        (self.sources.folder / 'folder.token').rmdir()
        (self.sources.folder / 'binary.token').write_bytes(b'\xff\xfe')
        with self.assertRaises(stream_text.Unavailable):
            self.sources.known()
        (self.sources.folder / 'binary.token').unlink()
        self.sources.vault.put('A', 'value')
        self.sources.vault.path.write_bytes(b'not a sealed vault')
        with self.assertRaises(stream_text.Unavailable):
            self.sources.known()

    def test_a_source_that_changes_while_read_suppresses_previews(self):
        real = self.sources.vault.scrub_values

        def rotated():
            (self.sources.folder / 'new.token').write_text('fresh-value')
            return real()
        with patch.object(self.sources.vault, 'scrub_values', rotated):
            with self.assertRaises(stream_text.Unavailable):
                self.sources.known()

    def test_rotation_makes_loaded_values_stale(self):
        secrets = self.sources.known()
        self.assertTrue(stream_text.current(secrets, self.sources.vault, [self.sources.home]))
        self.sources.vault.put('NEW', 'rotated-value')
        self.assertFalse(stream_text.current(secrets, self.sources.vault, [self.sources.home]))
        secrets = self.sources.known()
        (self.sources.folder / 'added.token').write_text('x')
        self.assertFalse(stream_text.current(secrets, self.sources.vault, [self.sources.home]))
        self.assertFalse(stream_text.current(secrets, None, [self.sources.home]))

    def test_a_source_seen_before_that_goes_missing_suppresses_previews(self):
        self.sources.vault.put('A', 'value')
        token = self.sources.folder / 'one.token'
        token.write_text('fixture')
        self.sources.known()
        for path in (token, self.sources.vault.path):
            with self.subTest(path=path.name):
                path.rename(path.with_suffix('.moved'))
                with self.assertRaises(stream_text.Unavailable):
                    self.sources.known()
                path.with_suffix('.moved').rename(path)
                self.sources.known()
        token.unlink()
        self.sources.folder.rmdir()
        with self.assertRaises(stream_text.Unavailable):
            self.sources.known()

    def test_a_source_never_seen_may_stay_absent(self):
        self.sources.folder.rmdir()
        self.assertEqual(self.sources.known().forms, ())
        self.sources.folder.mkdir()
        self.assertEqual(self.sources.known().forms, ())

    def test_a_linked_source_suppresses_previews(self):
        self.sources.vault.put('A', 'value')
        moved = self.sources.vault.path.with_suffix('.real')
        self.sources.vault.path.rename(moved)
        self.sources.vault.path.symlink_to(moved)
        with self.assertRaises(stream_text.Unavailable):
            self.sources.known()
        self.sources.vault.path.unlink()
        moved.rename(self.sources.vault.path)
        (self.sources.folder / 'linked.token').symlink_to(self.sources.vault.path)
        with self.assertRaises(stream_text.Unavailable):
            self.sources.known()

    def test_an_absent_vault_with_a_filled_envelope_suppresses_previews(self):
        store = Store(self.sources.root / 'store')
        self.addCleanup(store.close)
        self.assertEqual(stream_text.known(self.sources.vault, [self.sources.home], store).forms, ())
        now = time.time()
        with store.db:
            store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('t',-100,42,'chat','/x',1)")
            store.db.execute("""INSERT INTO envelopes(name,reason,consumer,topic,state,created,expires,updated)
                VALUES ('A','r','c','t','filled',?,?,?)""", (now, now + 60, now))
        with self.assertRaises(stream_text.Unavailable):
            stream_text.known(self.sources.vault, [self.sources.home], store)

    def test_the_default_homes_follow_the_store(self):
        with patch('coordinator.store._secret_homes', return_value=[self.sources.home]):
            (self.sources.folder / 'one.token').write_text('Qz')
            self.assertIn('Qz', stream_text.known(self.sources.vault).forms)


class Recorder:
    def __init__(self, fail=False):
        self.events = []
        self.fail = fail

    def __call__(self, ref, event):
        self.events.append((ref, event))
        if self.fail:
            raise RuntimeError('observer failed')


class StreamCase(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.store = Store(Path(temp.name) / 'state')
        self.addCleanup(self.store.close)
        with self.store.db:
            self.store.put('owner', 7)
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('t',-100,42,'chat','/x',1)")
            self.store.put('coordinator_home_topic', 't')
        self.session = SimpleNamespace(store=self.store, key='coordinator', host_id='h1', provider='codex',
                                       session_id='native-1', account_alias=None)
        self.recorder = Recorder()
        self.session.stream = Stream(self.session, self.recorder)

    def owner(self, telegram):
        row = self.store.message_save('t', 'owner', 'hi', telegram_message=telegram)
        with self.store.db:
            self.store.db.execute("UPDATE messages SET delivered='received',turn_started=1 WHERE id=?", (row['id'],))
        return row

    def begin(self, turn, *rows):
        parent_replies.started(self.session, turn, set(rows))

    def row(self, turn='turn-1'):
        return self.store.db.execute('SELECT * FROM parent_streams WHERE host=? AND turn=?', ('h1', turn)).fetchone()


class StreamTests(StreamCase):
    def test_a_confirmed_owner_turn_opens_with_its_members(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        self.session.stream.bind('turn-1')
        self.session.stream.confirm('turn-1', {first})
        row = self.row()
        self.assertRegex(row['turn_id'], '^[0-9a-f]{32}$')
        self.assertEqual((row['chat'], row['thread'], row['owner'], row['reply_to']), (-100, 42, 7, 70))
        self.assertEqual((json.loads(row['members']), row['decision'], row['telegram']), ([first], 'active', 'none'))
        self.assertEqual((row['native'], row['provider'], row['session_key']), ('native-1', 'codex', 'coordinator'))

    def test_a_same_turn_steer_joins_and_moves_the_reply_target(self):
        first, second = self.owner(70)['id'], self.owner(71)['id']
        self.begin('turn-1', first)
        self.session.stream.bind('turn-1')
        self.session.stream.confirm('turn-1', {first})
        self.session.stream.confirm('turn-1', {second})
        self.assertEqual((json.loads(self.row()['members']), self.row()['reply_to']), ([first, second], 71))

    def test_a_join_never_opens_a_turn(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        self.session.stream.confirm('turn-1', {first})
        self.session.stream.emit(Answer('a', 'Hello'))
        self.assertIsNone(self.row())
        self.assertEqual(self.recorder.events, [])

    def test_a_turn_without_an_owner_message_or_reply_turn_never_opens(self):
        event = self.store.message_save('t', 'event', 'wake')['id']
        self.begin('turn-1', event)
        self.session.stream.bind('turn-1')
        self.session.stream.confirm('turn-1', {event})
        first = self.owner(70)['id']
        self.session.stream.bind('turn-2')
        self.session.stream.confirm('turn-2', {first})
        self.session.stream.emit(Progress(Activity.TOOL))
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM parent_streams').fetchone()[0], 0)
        self.assertEqual(self.recorder.events, [])

    def test_only_the_first_confirmation_of_a_bound_turn_can_open_it(self):
        event = self.store.message_save('t', 'event', 'wake')['id']
        first = self.owner(70)['id']
        self.begin('turn-1', event)
        self.session.stream.bind('turn-1')
        self.session.stream.confirm('turn-1', {event})
        self.session.stream.confirm('turn-1', {event, first})
        self.session.stream.emit(Answer('a', 'text for the wake event'))
        self.assertIsNone(self.row())
        self.assertEqual(self.recorder.events, [])

    def test_an_abandoned_turn_is_sealed_and_reaches_no_observer(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        stream = self.session.stream
        stream.bind('turn-1')
        stream.confirm('turn-1', {first})
        parent_replies.abandoned(self.session, 'turn-1')
        stream.emit(Answer('a', 'late'))
        stream.confirm('turn-1', {first})
        self.assertEqual(self.recorder.events, [])
        self.assertEqual(self.row()['decision'], 'sealed')
        self.assertEqual(json.loads(self.row()['members']), [first])

    def test_a_turn_abandoned_before_its_echo_never_opens(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        stream = self.session.stream
        stream.bind('turn-1')
        parent_replies.abandoned(self.session, 'turn-1')
        stream.confirm('turn-1', {first})
        stream.emit(Progress(Activity.WRITING))
        self.assertIsNone(self.row())
        self.assertEqual(self.recorder.events, [])

    def test_retried_attempts_leave_one_active_generation(self):
        stream = self.session.stream
        for attempt in range(1, 4):
            turn = 'turn-%d' % attempt
            row = self.owner(70 + attempt)['id']
            self.begin(turn, row)
            stream.bind(turn)
            stream.confirm(turn, {row})
            if attempt < 3:
                parent_replies.abandoned(self.session, turn)
        active = self.store.db.execute("SELECT turn FROM parent_streams WHERE decision='active'").fetchall()
        self.assertEqual([saved[0] for saved in active], ['turn-3'])

    def test_a_stop_seals_every_turn_of_the_host_and_clears_its_bindings(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        stream = self.session.stream
        stream.bind('turn-1')
        stream.confirm('turn-1', {first})
        stream.bind('turn-2')
        stream.wrote(9)
        with self.store.db:
            parent_replies.abandoned(self.session)
        self.assertEqual(self.row()['decision'], 'sealed')
        self.assertEqual((stream.turn, stream.bound, stream.pending_requests, stream.written), (None, None, set(), None))

    def test_a_detach_keeps_the_turn_active_for_its_final_decision(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        stream = self.session.stream
        stream.bind('turn-1')
        stream.confirm('turn-1', {first})
        parent_replies.detached(self.session)
        stream.emit(Answer('a', 'late'))
        self.assertEqual(self.recorder.events, [])
        self.assertEqual(self.row()['decision'], 'active')

    def test_a_repeated_confirmation_keeps_the_newest_reply_target(self):
        first, second = self.owner(70)['id'], self.owner(71)['id']
        self.begin('turn-1', first)
        stream = self.session.stream
        stream.bind('turn-1')
        for row in (first, second, first):
            stream.confirm('turn-1', {row})
        self.assertEqual((json.loads(self.row()['members']), self.row()['reply_to']), ([first, second], 71))

    def test_a_pending_turn_start_holds_events_until_its_response(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        stream = self.session.stream
        stream.bind('turn-1')
        stream.confirm('turn-1', {first})
        stream.wrote(5)
        stream.emit(Answer('a', 'Early'))
        stream.answered(6)
        stream.emit(Progress(Activity.TOOL))
        stream.answered(5)
        stream.emit(Answer('a', 'Early and settled'))
        self.assertEqual(self.recorder.events, [(TurnRef('h1', 'turn-1'), Answer('a', 'Early and settled'))])

    def test_overlapping_pending_requests_hold_events_until_every_request_resolves(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        stream = self.session.stream
        stream.bind('turn-1')
        stream.confirm('turn-1', {first})
        stream.wrote(5)
        stream.wrote(6)
        stream.emit(Answer('a', 'Early'))
        stream.answered(6)
        stream.emit(Progress(Activity.TOOL))
        self.assertEqual(stream.pending_requests, {'5'})
        stream.answered(5)
        stream.emit(Answer('a', 'Settled'))
        self.assertEqual(self.recorder.events, [(TurnRef('h1', 'turn-1'), Answer('a', 'Settled'))])
        self.assertEqual(stream.pending_requests, set())

    def test_no_observer_records_nothing(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        self.session.stream = Stream(self.session)
        self.session.stream.bind('turn-1')
        self.session.stream.confirm('turn-1', {first})
        self.assertIsNone(self.row())

    def test_snapshots_replace_and_a_changed_prefix_turns_the_preview_off(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        stream = self.session.stream
        stream.bind('turn-1')
        stream.confirm('turn-1', {first})
        for event in (Answer('a', 'He'), Answer('a', 'Hello'), Answer('a', 'Hello'), Progress(Activity.TOOL),
                      Progress(Activity.TOOL), Answer('b', 'Next'), Answer('a', 'Help'), Answer('a', 'Helpful')):
            stream.emit(event)
        ref = TurnRef('h1', 'turn-1')
        self.assertEqual(self.recorder.events, [(ref, Answer('a', 'He')), (ref, Answer('a', 'Hello')),
                                                (ref, Progress(Activity.TOOL)), (ref, Answer('b', 'Next'))])
        self.assertFalse(stream.enabled)

    def test_an_oversized_snapshot_is_not_passed_on(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        self.session.stream.bind('turn-1')
        self.session.stream.confirm('turn-1', {first})
        self.session.stream.emit(Answer('a', 'x' * (parent_streams.SNAPSHOT_BYTES + 1)))
        self.assertEqual(self.recorder.events, [])

    def test_a_failing_observer_turns_only_this_turn_off(self):
        first, second = self.owner(70)['id'], self.owner(71)['id']
        self.recorder.fail = True
        self.begin('turn-1', first)
        stream = self.session.stream
        stream.bind('turn-1')
        stream.confirm('turn-1', {first})
        with self.assertLogs('coordinator.parent_streams', 'WARNING'):
            stream.emit(Answer('a', 'Hi'))
        stream.emit(Answer('a', 'Hi there'))
        self.assertEqual(len(self.recorder.events), 1)
        self.recorder.fail = False
        self.begin('turn-2', second)
        stream.bind('turn-2')
        stream.confirm('turn-2', {second})
        stream.emit(Answer('a', 'Again'))
        self.assertEqual(self.recorder.events[-1], (TurnRef('h1', 'turn-2'), Answer('a', 'Again')))

    def test_a_cancellation_raised_by_the_observer_turns_only_the_preview_off(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        stream = self.session.stream
        stream.bind('turn-1')
        stream.confirm('turn-1', {first})

        def cancelled(ref, event):
            raise asyncio.CancelledError()
        stream.observer = cancelled
        with self.assertLogs('coordinator.parent_streams', 'WARNING'):
            stream.codex({'method': 'item/started', 'params': {'threadId': 'native-1', 'turnId': 'turn-1',
                                                                'item': {'type': 'reasoning', 'id': 'r'}}})
        self.assertFalse(stream.enabled)

    def test_a_database_from_before_the_streams_table_still_settles_the_reply(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        with self.store.db:
            self.store.db.execute('DROP TABLE parent_streams')
        session = SimpleNamespace(**vars(self.session), retries_in_place=False, _rows={})
        with patch.object(parent_replies, 'clear_unknown_limit_notice'):
            parent_replies.completed(session, 'turn-1', {first}, 'The final answer')
            parent_replies.abandoned(session, 'turn-2')
        self.assertEqual(self.store.db.execute('SELECT checked FROM parent_reply_turns').fetchone()[0], 1)
        final = self.store.db.execute("SELECT text,reply_to FROM outbox WHERE kind='parent-reply'").fetchone()
        self.assertEqual(tuple(final), ('The final answer', 70))

    def test_completion_without_an_observer_still_seals_a_recorded_turn(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        self.session.stream.bind('turn-1')
        self.session.stream.confirm('turn-1', {first})
        session = SimpleNamespace(**vars(self.session), retries_in_place=False, _rows={})
        session.stream = Stream(session)
        with patch.object(parent_replies, 'clear_unknown_limit_notice'):
            parent_replies.completed(session, 'turn-1', {first}, 'The final answer')
        self.assertEqual(self.row()['decision'], 'sealed')

    def test_a_malformed_event_turns_the_preview_off_without_raising(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        stream = self.session.stream
        stream.bind('turn-1')
        stream.confirm('turn-1', {first})
        with self.assertLogs('coordinator.parent_streams', 'WARNING'):
            stream.claude({'type': 'stream_event', 'event': {'type': 'content_block_start', 'content_block': ['x']}})
            stream.codex({'method': 'item/started', 'params': {'threadId': 'native-1', 'turnId': 'turn-1', 'item': {
                'type': 'agentMessage', 'id': ['unhashable']}}})
        self.assertFalse(stream.enabled)

    def test_completion_seals_the_turn_and_stops_its_events(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        stream = self.session.stream
        stream.bind('turn-1')
        stream.confirm('turn-1', {first})
        stream.emit(Answer('a', 'Partial'))
        session = SimpleNamespace(**vars(self.session), retries_in_place=False, _rows={})
        with patch.object(parent_replies, 'clear_unknown_limit_notice'):
            parent_replies.completed(session, 'turn-1', {first}, 'The final answer')
        self.assertEqual(self.row()['decision'], 'sealed')
        self.assertIsNone(stream.turn)
        stream.emit(Answer('a', 'Partial and more'))
        stream.confirm('turn-1', {first})
        self.assertEqual(self.recorder.events, [(TurnRef('h1', 'turn-1'), Answer('a', 'Partial'))])
        final = self.store.db.execute("SELECT text,reply_to FROM outbox WHERE kind='parent-reply'").fetchone()
        self.assertEqual(tuple(final), ('The final answer', 70))
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM parent_reply_owners').fetchone()[0], 1)

    def test_the_preview_text_is_never_stored(self):
        first = self.owner(70)['id']
        self.begin('turn-1', first)
        self.session.stream.bind('turn-1')
        self.session.stream.confirm('turn-1', {first})
        self.session.stream.emit(Answer('a', 'Unique preview words'))
        dump = '\n'.join(self.store.db.iterdump())
        self.assertNotIn('Unique preview words', dump)



PR1_STREAMS = """CREATE TABLE parent_streams (
    turn_id TEXT PRIMARY KEY, host TEXT NOT NULL, turn TEXT NOT NULL, session_key TEXT NOT NULL, provider TEXT NOT NULL,
    native TEXT, topic TEXT NOT NULL, chat INTEGER NOT NULL, thread INTEGER NOT NULL, owner INTEGER, reply_to INTEGER,
    members TEXT NOT NULL, decision TEXT NOT NULL DEFAULT 'active', telegram TEXT NOT NULL DEFAULT 'none',
    telegram_message INTEGER, sequence INTEGER NOT NULL DEFAULT 0, created REAL NOT NULL, updated REAL NOT NULL,
    UNIQUE(host,turn))"""


class FakeWriter:
    """A provider session as the stop writer sees it: it records each interrupt it writes."""

    def __init__(self, case, journal=False):
        self.store, self.host_id, self.provider, self.closed = case.store, 'h1', 'codex', False
        self.stream, self._sending, self.writes, self.journal = case.session.stream, 0, [], journal

    def interruptible(self, stop):
        return True

    async def interrupt(self, stop):
        await asyncio.sleep(0)
        self.writes.append(stop.interrupt)
        return True

    def interrupt_written(self, stop):
        return stop.interrupt in self.writes or self.journal


class StopTests(StreamCase):
    def setUp(self):
        super().setUp()
        with self.store.db:
            self.store.put('coordinator_host', {'id': 'h1'})
        self.first = self.owner(70)['id']
        self.begin('turn-1', self.first)
        self.session.stream.bind('turn-1')
        self.session.stream.confirm('turn-1', {self.first})
        self.handle = self.row()['turn_id']
        self.session.retries_in_place, self.session._rows = False, {}

    def outbox(self):
        return [tuple(row) for row in self.store.db.execute('SELECT kind,text,sender,reply_to FROM outbox ORDER BY id')]

    def test_a_stop_moves_one_active_turn_to_stopping_once(self):
        stop = stream_stops.request(self.store, self.handle, 'driver', 9)
        self.assertRegex(stop.interrupt, '^[0-9a-f]{32}$')
        row = self.row()
        self.assertEqual((row['decision'], row['dispatch'], row['interrupt'], row['stop_cause'], row['stop_update']),
                         ('stopping', 'pending', stop.interrupt, 'driver', 9))
        self.assertEqual((stop.host, stop.turn, stop.members), ('h1', 'turn-1', (self.first,)))
        self.assertIsNone(stream_stops.request(self.store, self.handle, 'driver'))
        self.assertIsNone(stream_stops.request(self.store, 'f' * 32, 'driver'))
        self.assertEqual(self.row()['interrupt'], stop.interrupt)

    def test_no_stop_follows_a_decided_turn_or_a_replaced_host(self):
        with self.store.db:
            self.store.put('coordinator_host', {'id': 'h2'})
        self.assertIsNone(stream_stops.request(self.store, self.handle, 'driver'))
        with self.store.db:
            self.store.put('coordinator_host', {'id': 'h1'})
        with patch.object(parent_replies, 'clear_unknown_limit_notice'):
            parent_replies.completed(self.session, 'turn-1', {self.first}, 'The final answer')
        self.assertIsNone(stream_stops.request(self.store, self.handle, 'driver'))
        self.assertEqual(self.row()['decision'], 'sealed')

    def test_one_claim_wins(self):
        stop = stream_stops.request(self.store, self.handle, 'driver')
        self.assertEqual((stream_stops.claim(self.store, stop), stream_stops.claim(self.store, stop)), (True, False))
        self.assertEqual(self.row()['dispatch'], 'claimed')

    def test_the_terminal_stop_settles_once_without_an_answer(self):
        with self.store.db:
            self.store.put('coordinator_turn', [self.first, 99])
            self.store.put('coordinator_lost', [self.first])
            self.store.put('coordinator_reply_retry', [self.first, 98])
            self.store.db.execute('UPDATE messages SET turn_eyes=1,reaction_desired=? WHERE id=?', ('👀', self.first))
        stream_stops.request(self.store, self.handle, 'driver')
        self.assertTrue(parent_replies.stopped(self.store, 'h1', 'turn-1'))
        self.assertFalse(parent_replies.stopped(self.store, 'h1', 'turn-1'))
        row = self.row()
        self.assertEqual((row['decision'], row['dispatch'], json.loads(row['owners'])), ('stopped', 'terminal', [self.first]))
        self.assertEqual(self.store.db.execute('SELECT checked,messages FROM parent_reply_turns').fetchone()[:],
                         (1, json.dumps([self.first])))
        self.assertEqual([tuple(row) for row in self.store.db.execute('SELECT * FROM parent_reply_owners')],
                         [(self.first, 'h1', 'turn-1')])
        self.assertEqual(self.outbox(), [('stream-stop', 'Stopped.', None, None)])
        self.assertEqual((self.store.get('coordinator_turn'), self.store.get('coordinator_lost'),
                          self.store.get('coordinator_reply_retry')), ([99], None, [98]))
        owner = self.store.db.execute('SELECT reaction_desired,turn_started FROM messages WHERE id=?', (self.first,)).fetchone()
        self.assertEqual(tuple(owner), (None, None))
        message = dict(self.store.db.execute('SELECT * FROM messages WHERE id=?', (self.first,)).fetchone())
        self.assertFalse(parent_state.owner_replied(self.store, 't', message))

    def test_an_abandon_of_every_turn_keeps_a_stop_until_the_turn_ends(self):
        stream_stops.request(self.store, self.handle, 'driver')
        parent_replies.abandoned(self.session)
        self.assertEqual((self.row()['decision'], self.outbox()), ('stopping', []))
        parent_replies.abandoned(self.session, 'turn-1')
        self.assertEqual((self.row()['decision'], self.outbox()), ('stopped', [('stream-stop', 'Stopped.', None, None)]))

    def test_a_row_confirmed_into_a_stopping_turn_settles_with_it_and_shows_no_preview(self):
        second = self.owner(71)['id']
        stream_stops.request(self.store, self.handle, 'driver')
        writer = FakeWriter(self)
        self.assertTrue(asyncio.run(stream_stops.dispatch(writer)))
        self.session.stream.confirm('turn-1', {second})
        self.session.stream.emit(Progress(Activity.TOOL))
        self.assertEqual(self.recorder.events, [])
        self.assertEqual(json.loads(self.row()['members']), [self.first, second])
        self.assertTrue(parent_replies.stopped(self.store, 'h1', 'turn-1'))
        self.assertEqual([tuple(row) for row in self.store.db.execute(
            'SELECT message,turn FROM parent_reply_owners ORDER BY message')], [(self.first, 'turn-1'), (second, 'turn-1')])

    def test_a_claimed_stop_is_not_written_again_over_a_damaged_journal(self):
        directory = self.store.directory / 'hosts' / 'h1'
        directory.mkdir(parents=True)
        (directory / 'writes.jsonl').write_bytes(b'{"malformed":1}\n')
        stop = stream_stops.request(self.store, self.handle, 'owner')
        self.assertTrue(stream_stops.claim(self.store, stop))
        writer = FakeWriter(self)

        async def run():
            client = HostClient(directory)
            writer.interrupt_written = lambda stop: stream_stops.journaled(
                client, lambda event: event.get('method') == 'turn/interrupt')
            return await stream_stops.dispatch(writer), client.history_damaged

        dispatched, damaged = asyncio.run(run())
        self.assertFalse(dispatched)
        self.assertTrue(damaged)
        self.assertEqual(writer.writes, [])

    def test_the_writer_of_a_replaced_host_claims_and_writes_nothing(self):
        stop = stream_stops.request(self.store, self.handle, 'owner')
        with self.store.db:
            self.store.put('coordinator_host', {'id': 'replacement'})
        writer = FakeWriter(self)
        self.assertFalse(asyncio.run(stream_stops.dispatch(writer)))
        self.assertFalse(stream_stops.claim(self.store, stop))
        self.assertEqual((writer.writes, self.row()['dispatch']), ([], 'pending'))

    def test_a_stop_takes_its_owner_out_of_a_lost_turn_notice_that_names_another(self):
        other = self.owner(71)['id']
        parent_state.settle(self.store, 'coordinator', [self.first, other], recorded=lambda rows: rows)
        notice, = self.store.messages_pending()
        self.assertEqual(parent_state.notice_rows(self.store, 'coordinator', {notice['id']}), {self.first, other})
        stream_stops.request(self.store, self.handle, 'owner')
        self.assertTrue(parent_replies.stopped(self.store, 'h1', 'turn-1'))
        self.assertEqual(parent_state.notice_rows(self.store, 'coordinator', {notice['id']}), {other})
        pending, = self.store.messages_pending()
        self.assertIn('message=%d' % other, pending['text'])
        self.assertNotIn('message=%d' % self.first, pending['text'])
        service = Service(self.store, None, None, self.store.directory)
        self.session.send = AsyncMock(return_value='received')
        asyncio.run(service._deliver_batch(self.store.reconcile_message_batches(), self.session, 't'))
        self.session.send.assert_awaited_once()
        prompt = self.session.send.await_args.args[1]
        self.assertIn('message=%d' % other, prompt)
        self.assertNotIn('message=%d' % self.first, prompt)

    def test_a_stop_retires_an_empty_lost_turn_notice_and_rebuilds_an_unseen_notice(self):
        parent_state.settle(self.store, 'coordinator', [self.first], recorded=lambda rows: rows)
        sole, = self.store.messages_pending()
        stream_stops.request(self.store, self.handle, 'owner')
        self.assertTrue(parent_replies.stopped(self.store, 'h1', 'turn-1'))
        self.assertEqual(parent_state.notice_rows(self.store, 'coordinator', {sole['id']}), set())
        self.assertEqual(self.store.messages_pending(), [])
        retired = self.store.db.execute('SELECT delivered,receipt FROM messages WHERE id=?', (sole['id'],)).fetchone()
        self.assertEqual((retired['delivered'], retired['receipt']), ('received', 'superseded'))
        self.setUp()
        other = self.owner(71)['id']
        parent_state.settle(self.store, 'coordinator', [self.first, other], recorded=lambda rows: set(), kept=False)
        notice, = self.store.messages_pending()
        stream_stops.request(self.store, self.handle, 'owner')
        self.assertTrue(parent_replies.stopped(self.store, 'h1', 'turn-1'))
        pending, = self.store.messages_pending()
        self.assertIn('message=%d' % other, pending['text'])
        self.assertIn('Message %d:' % other, pending['text'])
        self.assertNotIn('message=%d' % self.first, pending['text'])
        self.assertNotIn('Message %d:' % self.first, pending['text'])

    def test_a_restart_notice_does_not_bring_a_stopped_row_back_into_recovery(self):
        notice = self.store.message_save('t', 'restarted', 'restart')['id']
        with self.store.db:
            self.store.db.execute("UPDATE messages SET receipt='restart_notice' WHERE id=?", (self.first,))
            parent_state.save_restart_notice(self.store, 'coordinator', notice, [self.first])
        self.assertTrue(stream_stops.request(self.store, self.handle, 'owner'))
        seen = []
        parent_state.settle(self.store, 'coordinator', [notice], recorded=lambda rows: seen.extend(rows) or rows)
        self.assertNotIn(self.first, seen)

    def test_a_stopped_job_origin_keeps_its_reaction(self):
        task = self.store.task_create('t', 'Job')['id']
        with self.store.db:
            self.store.db.execute('UPDATE tasks SET origin=? WHERE id=?', (self.first, task))
            self.store.db.execute('UPDATE messages SET reaction_desired=? WHERE id=?', ('👨\u200d💻', self.first))
        stream_stops.request(self.store, self.handle, 'driver')
        parent_replies.stopped(self.store, 'h1', 'turn-1')
        self.assertEqual(self.store.db.execute('SELECT reaction_desired FROM messages WHERE id=?',
                                               (self.first,)).fetchone()[0], '👨\u200d💻')

    def test_a_failure_or_abandon_of_a_stopping_turn_settles_it_stopped(self):
        for end in ('failed', 'abandoned'):
            with self.subTest(end=end):
                self.setUp()
                stream_stops.request(self.store, self.handle, 'driver')
                if end == 'failed':
                    parent_replies.failed(self.session, 'turn-1', {self.first}, 'quota_limited', retryable=True)
                else:
                    parent_replies.abandoned(self.session, 'turn-1')
                self.assertEqual(self.row()['decision'], 'stopped')
                self.assertEqual(self.outbox(), [('stream-stop', 'Stopped.', None, None)])
                self.assertEqual(self.store.messages_pending(), [])

    def test_a_normal_result_before_the_interrupt_wins_and_seals(self):
        stream_stops.request(self.store, self.handle, 'driver')
        with patch.object(parent_replies, 'clear_unknown_limit_notice'):
            parent_replies.completed(self.session, 'turn-1', {self.first}, 'The final answer')
        self.assertEqual((self.row()['decision'], self.row()['dispatch']), ('sealed', 'terminal'))
        self.assertEqual([row[0] for row in self.outbox()], ['parent-reply'])
        self.assertFalse(parent_replies.stopped(self.store, 'h1', 'turn-1'))

    def test_recovery_skips_rows_a_stop_holds(self):
        second = self.owner(71)['id']
        with self.store.db:
            self.store.db.execute("UPDATE messages SET delivered='uncertain' WHERE id IN (?,?)", (self.first, second))
            self.store.put('coordinator_turn', [self.first, second])
        stream_stops.request(self.store, self.handle, 'driver')
        self.assertEqual(stream_stops.fenced(self.store, [self.first, second, 5]), {self.first})
        with self.store.db:
            parent_state.lose_turn(self.store, 'coordinator')
        self.assertEqual(self.store.get('coordinator_lost'), [second])
        parent_state.settle(self.store, 'coordinator', {self.first, second}, recorded=lambda rows: set())
        notices = [row['text'] for row in self.store.db.execute("SELECT text FROM messages WHERE kind='callback'")]
        self.assertEqual(len(notices), 1)
        self.assertIn('message=%d' % second, notices[0])
        self.assertNotIn('message=%d' % self.first, notices[0])

    def test_a_stop_whose_host_ended_closes_without_replay(self):
        stream_stops.request(self.store, self.handle, 'driver')
        stream_stops.reconcile(self.store)
        self.assertEqual(self.row()['decision'], 'stopped')
        self.assertEqual(self.outbox(), [('stream-stop', stream_stops.ENDED, None, None)])
        self.assertEqual(self.store.messages_pending(), [])

    def test_a_stop_on_a_live_host_waits_for_its_terminal_event(self):
        (self.store.directory / 'hosts' / 'h1').mkdir(parents=True)
        stream_stops.request(self.store, self.handle, 'driver')
        stream_stops.reconcile(self.store)
        self.assertEqual(self.row()['decision'], 'stopping')
        (self.store.directory / 'hosts' / 'h1' / 'exit.json').write_text('{}')
        stream_stops.reconcile(self.store, 'coordinator')
        self.assertEqual(self.row()['decision'], 'stopped')

    def test_the_writer_writes_one_interrupt_after_inflight_sends(self):
        writer = FakeWriter(self)
        writer._sending = 1
        stream_stops.request(self.store, self.handle, 'driver')

        async def run():
            first = asyncio.ensure_future(stream_stops.dispatch(writer))
            second = asyncio.ensure_future(stream_stops.dispatch(writer))
            await asyncio.sleep(stream_stops.SEND_WAIT * 2)
            self.assertEqual((writer.writes, self.row()['dispatch']), ([], 'pending'))
            writer._sending = 0
            return await asyncio.gather(first, second)
        self.assertEqual(sorted(asyncio.run(run())), [False, True])
        self.assertEqual((len(writer.writes), self.row()['dispatch']), (1, 'claimed'))

    def test_a_stop_ends_the_previews_of_its_turn_at_once(self):
        writer = FakeWriter(self)
        self.session.stream.emit(Answer('a', 'Before'))
        service = SimpleNamespace(store=self.store, sessions={'t': writer}, turn_stops=set())

        async def run():
            stream_stops.stop(service, self.handle, 'driver')
            self.session.stream.emit(Answer('a', 'Before and after'))
            await asyncio.gather(*service.turn_stops)
        asyncio.run(run())
        self.assertEqual([event for ref, event in self.recorder.events], [Answer('a', 'Before')])
        self.assertEqual((len(writer.writes), self.row()['dispatch']), (1, 'claimed'))

    def test_a_claim_left_by_a_crash_is_written_again_only_without_journal_proof(self):
        for journal, writes in ((True, 0), (None, 0), (False, 1)):
            with self.subTest(journal=journal):
                self.setUp()
                stop = stream_stops.request(self.store, self.handle, 'driver')
                stream_stops.claim(self.store, stop)
                writer = FakeWriter(self, journal)
                asyncio.run(stream_stops.dispatch(writer))
                self.assertEqual(len(writer.writes), writes)
                problems = self.store.db.execute("SELECT COUNT(*) FROM problems WHERE code='stop-uncertain'").fetchone()[0]
                self.assertEqual(problems, int(journal is None))

    def test_a_journal_proves_or_cannot_prove_a_write(self):
        lines = [json.dumps({'method': 'session/cancel', 'params': {'_meta': {'toriiStop': 'x'}}})]
        match = lambda event: event.get('method') == 'session/cancel'
        self.assertTrue(stream_stops.journaled(SimpleNamespace(written_lines=lambda: lines), match))
        self.assertFalse(stream_stops.journaled(SimpleNamespace(written_lines=lambda: []), match))
        self.assertIsNone(stream_stops.journaled(SimpleNamespace(written_lines=lambda: ['{'], history_damaged=False), match))
        self.assertIsNone(stream_stops.journaled(SimpleNamespace(written_lines=lambda: lines, history_damaged=True), match))

    def test_a_report_of_the_active_turn_wins_and_a_stopped_turn_cannot_send(self):
        handle = stream_stops.ingress(self.store, 'h1')
        self.assertEqual(handle, {'host': 'h1', 'turn': self.handle})
        self.assertIsNone(stream_stops.arbitrate(self.store, dict(handle, turn=None), 't'))
        self.assertIsNone(stream_stops.arbitrate(self.store, handle, 'other'))
        self.assertEqual(self.row()['decision'], 'active')
        self.assertIsNone(stream_stops.arbitrate(self.store, handle, 't'))
        self.assertEqual(self.row()['decision'], 'sealed')
        self.assertIsNone(stream_stops.request(self.store, self.handle, 'driver'))

    def test_a_stop_fences_same_turn_and_ambiguous_sends(self):
        handle = stream_stops.ingress(self.store, 'h1')
        stream_stops.request(self.store, self.handle, 'driver')
        for turn in (self.handle, None):
            self.assertEqual(stream_stops.arbitrate(self.store, dict(handle, turn=turn), 't'), stream_stops.REFUSED)
        self.assertIsNone(stream_stops.arbitrate(self.store, {'host': 'h2', 'turn': None}, 't'))
        parent_replies.stopped(self.store, 'h1', 'turn-1')
        self.assertEqual(stream_stops.arbitrate(self.store, handle, 't'), stream_stops.REFUSED)
        self.assertEqual(stream_stops.arbitrate(self.store, dict(handle, turn=None), 't'), stream_stops.REFUSED)
        self.assertEqual(stream_stops.ingress(self.store, 'h1'), {'host': 'h1', 'turn': None})
        self.assertIsNone(stream_stops.arbitrate(self.store, {'host': 'h2', 'turn': None}, 't'))
        parent_replies.started(self.session, 'turn-2', set())
        self.assertIsNone(stream_stops.arbitrate(self.store, dict(handle, turn=None), 't'))
        self.assertEqual(stream_stops.arbitrate(self.store, handle, 't'), stream_stops.REFUSED)


class StopMigrationTests(unittest.TestCase):
    def test_a_database_with_the_first_streams_table_gains_the_stop_columns(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        store = Store(Path(temp.name) / 'state')
        with store.db:
            store.db.execute('DROP TABLE parent_streams')
            store.db.execute(PR1_STREAMS)
            store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('t',-100,42,'chat','/x',1)")
            store.db.execute("INSERT INTO parent_reply_turns(host,turn,provider,topic,outbox_start,messages) "
                             "VALUES ('h1','turn-1','codex','t',0,'[]')")
            store.db.execute("INSERT INTO parent_streams(turn_id,host,turn,session_key,provider,topic,chat,thread,members,"
                             "created,updated) VALUES (?,'h1','turn-1','coordinator','codex','t',-100,42,'[5]',1,1)",
                             ('a' * 32,))
            store.put('coordinator_host', {'id': 'h1'})
        store.close()
        store = Store(Path(temp.name) / 'state')
        self.addCleanup(store.close)
        columns = {row[1] for row in store.db.execute('PRAGMA table_info(parent_streams)')}
        self.assertLessEqual({name for name, kind in stream_stops.COLUMNS}, columns)
        self.assertEqual(stream_stops.request(store, 'a' * 32, 'driver').members, (5,))
        Store(Path(temp.name) / 'state').close()
        self.assertEqual(store.db.execute('SELECT decision FROM parent_streams').fetchone()[0], 'stopping')


    def test_a_database_opened_without_the_stop_columns_still_closes_and_recovers_normal_turns(self):
        for streams in ('first', 'absent'):
            with self.subTest(streams=streams):
                temp = tempfile.TemporaryDirectory()
                self.addCleanup(temp.cleanup)
                store = Store(Path(temp.name))
                with store.db:
                    store.db.execute('DROP TABLE parent_streams')
                    if streams == 'first':
                        store.db.execute(PR1_STREAMS)
                    store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test','/x',1)")
                    for key, value in (('owner', 1), ('mode', 'group'), ('group', 1), ('coordinator_home_topic', '1:2')):
                        store.put(key, value)
                store.close()
                store = Store(Path(temp.name), existing=True)
                self.addCleanup(store.close)
                self.assertNotIn('dispatch', [row[1] for row in store.db.execute('PRAGMA table_info(parent_streams)')])
                session = SimpleNamespace(store=store, key='coordinator', provider='codex', account_alias=None,
                                          host_id='h1', session_id='s', retries_in_place=False, _rows={})
                rows = []
                for text in ('first', 'second'):
                    row = store.message_save('1:2', 'owner', text, telegram_message=70 + len(rows))
                    with store.db:
                        store.db.execute("UPDATE messages SET delivered='received',turn_started=1 WHERE id=?", (row['id'],))
                    rows.append(row)
                self.assertFalse(parent_state.owner_replied(store, '1:2', rows[0]))
                parent_replies.started(session, 't', {rows[0]['id']})
                parent_replies.completed(session, 't', {rows[0]['id']}, 'Final')
                self.assertEqual(tuple(store.db.execute('SELECT kind,reply_to FROM outbox').fetchone()), ('parent-reply', 70))
                with store.db:
                    sent = control_api.call(store, 'telegram.send', {'text': 'Report'}, topic='1:2', source='mcp',
                                            caller='1:2')
                self.assertTrue(sent.ok, sent.text)
                parent_state.settle(store, 'coordinator', {rows[1]['id']}, recorded=lambda found: found)
                self.assertIn('message=%d' % rows[1]['id'], store.messages_pending()[0]['text'])


class ServiceObserverTests(unittest.TestCase):
    def test_the_service_passes_its_observer_only_when_it_has_one(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        store = Store(Path(temp.name) / 'state')
        self.addCleanup(store.close)
        with store.db:
            store.put('owner', 7)
            store.put('group', -100)
            store.put('mode', 'group')
            store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('t',-100,42,'chat',?,1)",
                             (temp.name,))
            store.put('coordinator_home_topic', 't')
        calls = []

        async def factory(*args, **kwargs):
            calls.append(kwargs)
            return None
        service = Service(store, None, None, Path(temp.name), session_factory=factory)
        asyncio.run(service.start_session('t'))
        observer = Recorder()
        service.stream_observer = observer
        asyncio.run(service.start_session('t'))
        self.assertEqual(calls, [{'topic': 't'}, {'topic': 't', 'observer': observer}])


if __name__ == '__main__':
    unittest.main()
