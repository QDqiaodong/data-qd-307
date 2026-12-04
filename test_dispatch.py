"""Tests for grouped dispatch, planning, concurrency and crash recovery."""
import json
import os
import subprocess
import sys
import threading
import unittest
import zlib
from pathlib import Path
from tempfile import TemporaryDirectory

import shared_queue as sq
from shared_queue import CorruptQueue, Dispatcher, Queue, QueueFull

PROJECT = Path(__file__).resolve().parent
DRIVER = PROJECT / 'crash_driver.py'

NAMES = ['a', 'east', 'west', 'b']
GROUPS = [
    (1, ['a', 'east'], ['east', 'west']),
    (2, ['west', 'b'], ['east']),
]

G1_A = bytes([1]) + b'a-body'
G1_EAST = bytes([1]) + b'east-body'
G2_WEST = bytes([2]) + b'west-body'
G2_B = bytes([2]) + b'b-body'

R1 = sq._encode_result(1, [b'a-body', b'east-body'])
R2 = sq._encode_result(2, [b'west-body', b'b-body'])

AUX_LIMIT = 1 << 20


def east_ordinaries(count):
    return [('e-ord-%02d' % i).encode() for i in range(count)]


def west_ordinaries():
    return [('w-ord-%02d' % i).encode() for i in range(3)]


def build_ring(root, b_ready=True, big_east=False):
    """Create the full-ring verification data; return key geometry facts."""
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    east_cap = 64 if big_east else 4
    east_mp = 16384 if big_east else 64
    Queue.create(str(root / 'a'), 8, 256)
    Queue.create(str(root / 'b'), 8, 256)
    Queue.create(str(root / 'east'), east_cap, east_mp)
    Queue.create(str(root / 'west'), 4, 64)

    Queue(str(root / 'a')).put(G1_A)
    qe = Queue(str(root / 'east'))
    qe.put(G1_EAST)
    for message in east_ordinaries(east_cap - 1):
        qe.put(message)

    qw = Queue(str(root / 'west'))
    qw.put(G2_WEST)
    for message in west_ordinaries():
        qw.put(message)

    qb = Queue(str(root / 'b'))
    if b_ready:
        qb.put(G2_B)
    else:
        qb.put(b'b-plain-1')
        qb.put(b'b-plain-2')

    dispatcher = Dispatcher.create(str(root), NAMES)
    return {
        'root': root,
        'east_cap': east_cap,
        'east_mapping_size': (root / 'east').stat().st_size,
        'dispatcher': dispatcher,
    }


def scan(path):
    """Non-destructive FIFO scan of every message in a queue."""
    messages = []
    with sq._mapped(str(path)) as mapped:
        capacity, max_payload, head, count = sq._geometry_of(mapped)
        for k in range(count):
            slot = (head + k) % capacity
            position = sq.HEADER.size + slot * (sq.SLOT.size + max_payload)
            length, digest = sq.SLOT.unpack_from(mapped, position)
            begin = position + sq.SLOT.size
            payload = bytes(mapped[begin:begin + length])
            assert zlib.crc32(payload) == digest, 'corrupt message during scan'
            messages.append(payload)
    return messages


def drain(path):
    queue = Queue(str(path))
    out = []
    while True:
        message = queue.take()
        if message is None:
            return out
        out.append(message)


def aux_files(root, queue_names=NAMES):
    """Return {relative path: logical size} for files outside queue mappings."""
    root = Path(root)
    queue_names = set(queue_names)
    files = {}
    for dirpath, _dirnames, filenames in os.walk(str(root)):
        for filename in filenames:
            path = Path(dirpath) / filename
            rel = path.relative_to(root).as_posix()
            if rel in queue_names:
                continue
            files[rel] = path.stat().st_size
    return files


def aux_total(root, queue_names=NAMES):
    return sum(aux_files(root, queue_names).values())


class RingScenarioTests(unittest.TestCase):
    def test_missing_b_piece_only_group1_returns_to_east(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'root'
            info = build_ring(root, b_ready=False)
            dispatcher = info['dispatcher']

            result = dispatcher.dispatch(GROUPS)
            self.assertEqual(result, ((1, 'east'),))

            # Group 1 went back to its preferred destination east; ordinary
            # messages already in east precede the new result.
            east = drain(root / 'east')
            self.assertEqual(east, east_ordinaries(3) + [R1])
            self.assertEqual(sq._decode_result(east[-1]), (1, [b'a-body', b'east-body']))

            # Group 2 never became ready: west head (its group-2 piece) stays.
            west = drain(root / 'west')
            self.assertEqual(west, [G2_WEST] + west_ordinaries())

            # b was never a group source head that matched; untouched.
            self.assertEqual(drain(root / 'b'), [b'b-plain-1', b'b-plain-2'])
            self.assertEqual(drain(root / 'a'), [])
            self.assertIsNone(Queue(str(root / 'east')).take())
            geometry = sq._read_geometry(str(root / 'east'))
            self.assertEqual(geometry[3], 0)  # count after draining

    def test_all_ready_full_ring_routes_crosswise_and_preserves_order(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'root'
            info = build_ring(root, b_ready=True)
            self.assertLessEqual(info['east_mapping_size'], 64 * (8 + 64) + 24)

            result = info['dispatcher'].dispatch(GROUPS)
            self.assertEqual(result, ((1, 'west'), (2, 'east')))

            east = drain(root / 'east')
            self.assertEqual(east, east_ordinaries(3) + [R2])
            group, bodies = sq._decode_result(east[-1])
            self.assertEqual((group, bodies), (2, [b'west-body', b'b-body']))

            west = drain(root / 'west')
            self.assertEqual(west, west_ordinaries() + [R1])
            group, bodies = sq._decode_result(west[-1])
            self.assertEqual((group, bodies), (1, [b'a-body', b'east-body']))

            self.assertEqual(drain(root / 'a'), [])
            self.assertEqual(drain(root / 'b'), [])

            # A second dispatch sees the ordinary heads and has nothing to do.
            self.assertEqual(info['dispatcher'].dispatch(GROUPS), ())

    def test_module_level_dispatch_uses_last_opened_dispatcher(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'root'
            info = build_ring(root, b_ready=True)
            # Dispatcher.create already installed the current dispatcher.
            import shared_queue
            self.assertIs(shared_queue._CURRENT_DISPATCHER, info['dispatcher'])
            self.assertEqual(sq.dispatch(GROUPS), ((1, 'west'), (2, 'east')))

    def test_no_deliverable_group_returns_empty_tuple(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'root'
            root.mkdir()
            for name, cap, mp in [('x', 4, 64), ('y', 4, 64)]:
                Queue.create(str(root / name), cap, mp)
            dispatcher = Dispatcher.create(str(root), ['x', 'y'])

            # Both empty.
            self.assertEqual(dispatcher.dispatch([(1, ['x'], ['y'])]), ())

            # Wrong group byte at the head.
            Queue(str(root / 'x')).put(b'\x05something')
            Queue(str(root / 'y')).put(b'\x01y')
            self.assertEqual(dispatcher.dispatch([(1, ['x', 'y'], ['y'])]), ())

            # Zero-length head message cannot carry a group byte.
            Queue(str(root / 'x')).take()  # remove the wrong-head message
            Queue(str(root / 'x')).put(b'')
            self.assertEqual(dispatcher.dispatch([(1, ['x', 'y'], ['y'])]), ())
            # The zero-length message remains a normal takeable item.
            self.assertEqual(Queue(str(root / 'x')).take(), b'')


class OrderingAndContentionTests(unittest.TestCase):
    def test_multiple_results_to_same_destination_follow_input_group_order(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'root'
            root.mkdir()
            for name in ['s1', 's2', 's3', 'd', 'x']:
                Queue.create(str(root / name), 8, 256)
            Queue(str(root / 'd')).put(b'd-old')
            Queue(str(root / 's1')).put(bytes([1]) + b'one')
            Queue(str(root / 's2')).put(bytes([2]) + b'two')
            Queue(str(root / 's3')).put(bytes([3]) + b'three')
            dispatcher = Dispatcher.create(str(root), ['s1', 's2', 's3', 'd', 'x'])
            groups = [
                (1, ['s1'], ['d']),
                (2, ['s2'], ['x']),
                (3, ['s3'], ['d']),
            ]
            result = dispatcher.dispatch(groups)
            self.assertEqual(result, ((1, 'd'), (2, 'x'), (3, 'd')))

            d_messages = drain(root / 'd')
            self.assertEqual(d_messages[0], b'd-old')
            self.assertEqual(sq._decode_result(d_messages[1]),
                             (1, [b'one']))
            self.assertEqual(sq._decode_result(d_messages[2]),
                             (3, [b'three']))
            self.assertEqual(len(d_messages), 3)

            x_messages = drain(root / 'x')
            self.assertEqual(len(x_messages), 1)
            self.assertEqual(sq._decode_result(x_messages[0]), (2, [b'two']))

    def test_two_ready_groups_contending_one_slot_prefers_input_order(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'root'
            root.mkdir()
            Queue.create(str(root / 'a'), 4, 256)
            Queue.create(str(root / 'b'), 4, 256)
            Queue.create(str(root / 'd'), 2, 256)
            Queue(str(root / 'd')).put(b'd-occ')  # one free slot
            Queue(str(root / 'a')).put(bytes([1]) + b'a1')
            Queue(str(root / 'b')).put(bytes([2]) + b'b2')
            dispatcher = Dispatcher.create(str(root), ['a', 'b', 'd'])

            result = dispatcher.dispatch([
                (1, ['a'], ['d']),
                (2, ['b'], ['d']),
            ])
            self.assertEqual(result, ((1, 'd'),))

            d_messages = drain(root / 'd')
            self.assertEqual(d_messages, [b'd-occ', sq._encode_result(1, [b'a1'])])

            # The undelivered group's source is still claimable via Queue.
            self.assertEqual(Queue(str(root / 'b')).take(), bytes([2]) + b'b2')
            self.assertIsNone(Queue(str(root / 'b')).take())

            # After the winner drained the destination, the late group can go.
            again = dispatcher.dispatch([(2, ['b'], ['d'])])
            # b's head was taken above, so it is no longer ready in this test;
            # re-stage b to prove the queue path keeps working.
            Queue(str(root / 'b')).put(bytes([2]) + b'b2-again')
            again = dispatcher.dispatch([(2, ['b'], ['d'])])
            self.assertEqual(again, ((2, 'd'),))
            messages = drain(root / 'd')
            self.assertEqual(messages[-1], sq._encode_result(2, [b'b2-again']))

    def test_blocked_preferred_destination_falls_back_and_loser_source_survives(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'root'
            root.mkdir()
            # p: preferred but tiny max_payload and already full of ordinary
            # messages; d: the usable fallback with one free slot.
            Queue.create(str(root / 'a'), 4, 4096)
            Queue.create(str(root / 'b'), 4, 4096)
            Queue.create(str(root / 'p'), 4, 32)
            Queue.create(str(root / 'd'), 2, 4096)
            for i in range(4):
                Queue(str(root / 'p')).put(('p-ord-%d' % i).encode())
            Queue(str(root / 'd')).put(b'd-occ')
            big_body = b'A' * 100
            Queue(str(root / 'a')).put(bytes([1]) + big_body)
            Queue(str(root / 'b')).put(bytes([2]) + b'B')
            dispatcher = Dispatcher.create(str(root), ['a', 'b', 'p', 'd'])

            result = dispatcher.dispatch([
                (1, ['a'], ['p', 'd']),
                (2, ['b'], ['d']),
            ])
            # Group 1's rank-0 candidate p is impossible (payload too large and
            # full); it takes rank-1 d.  The single free d slot then goes to
            # the earlier input group, so group 2 stays undelivered.
            self.assertEqual(result, ((1, 'd'),))

            self.assertEqual(scan(root / 'p'),
                             [b'p-ord-0', b'p-ord-1', b'p-ord-2', b'p-ord-3'])
            d_messages = drain(root / 'd')
            self.assertEqual(d_messages[0], b'd-occ')
            self.assertEqual(sq._decode_result(d_messages[1]), (1, [big_body]))

            # Undelivered source reclaimable through the ordinary interface.
            self.assertEqual(Queue(str(root / 'b')).take(), bytes([2]) + b'B')


class CorruptionTests(unittest.TestCase):
    def test_corrupt_source_head_rejects_whole_batch_and_changes_nothing(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'root'
            build_ring(root, b_ready=True)
            east_path = root / 'east'
            # Flip a payload byte of east's head slot (the group byte).
            with east_path.open('r+b') as stream:
                stream.seek(sq.HEADER.size + sq.SLOT.size)
                stream.write(b'X')

            dispatcher = Dispatcher(str(root))
            with self.assertRaises(CorruptQueue):
                dispatcher.dispatch(GROUPS)

            # No transaction was created and no queue was mutated.
            tx_base = Path(sq._tx_base(str(root)))
            self.assertFalse(tx_base.exists() and any(tx_base.iterdir()))
            self.assertEqual(sq._read_geometry(str(east_path))[3], 4)
            self.assertEqual(scan(root / 'a'), [G1_A])
            self.assertEqual(scan(root / 'west'), [G2_WEST] + west_ordinaries())
            self.assertEqual(scan(root / 'b'), [G2_B])

            # Repair the byte: the corrupt item stayed at the head and the
            # batch now succeeds (checksum-failure-does-not-pop regression).
            with east_path.open('r+b') as stream:
                stream.seek(sq.HEADER.size + sq.SLOT.size)
                stream.write(b'\x01')
            self.assertEqual(dispatcher.dispatch(GROUPS), ((1, 'west'), (2, 'east')))

    def test_corrupt_length_field_rejects(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'root'
            root.mkdir()
            Queue.create(str(root / 's'), 2, 64)
            Queue.create(str(root / 'd'), 2, 64)
            Queue(str(root / 's')).put(b'\x01hi')
            dispatcher = Dispatcher.create(str(root), ['s', 'd'])
            path = root / 's'
            with path.open('r+b') as stream:
                stream.seek(sq.HEADER.size)
                stream.write(sq.struct.pack('!II', 999, 0))
            with self.assertRaises(CorruptQueue):
                dispatcher.dispatch([(1, ['s'], ['d'])])
            self.assertEqual(scan(root / 'd'), [])


class ValidationTests(unittest.TestCase):
    def test_create_validates_names(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'root'
            root.mkdir()
            with self.assertRaises(ValueError):
                Dispatcher.create(str(root), ['only-one'])
            with self.assertRaises(ValueError):
                Dispatcher.create(str(root), ['good', 'bad.name'])
            with self.assertRaises(ValueError):
                Dispatcher.create(str(root), ['good', 'a' * 33])
            with self.assertRaises(ValueError):
                Dispatcher.create(str(root), ['good', 'good'])
            with self.assertRaises(ValueError):
                Dispatcher.create(str(root), 'east-west')
            with self.assertRaises(ValueError):
                Dispatcher.create(str(root), None)
            # 16 valid names accepted.
            names = ['n%02d' % i for i in range(16)]
            for name in names:
                Queue.create(str(root / name), 2, 64)
            dispatcher = Dispatcher.create(str(root), tuple(names))
            self.assertEqual(dispatcher.names, names)

    def test_dispatcher_requires_registry(self):
        with TemporaryDirectory() as temp:
            with self.assertRaises(ValueError):
                Dispatcher(str(Path(temp) / 'uninitialized'))

    def test_dispatch_validates_groups(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'root'
            root.mkdir()
            Queue.create(str(root / 'a'), 4, 64)
            Queue.create(str(root / 'b'), 4, 64)
            dispatcher = Dispatcher.create(str(root), ['a', 'b'])

            invalid = [
                [],
                [(9, ['a'], ['b']) for _ in range(9)],
                [(0, ['a'], ['b'])],
                [(256, ['a'], ['b'])],
                [(1.0, ['a'], ['b'])],
                [(True, ['a'], ['b'])],
                [(1, ['a', 'a'], ['b'])],
                [(1, ['a'], ['b', 'b'])],
                [(1, ['a'], ['nope'])],
                [(1, ['nope'], ['b'])],
                [(1, 'a', ['b'])],
                [(1, ['a'], 'b')],
                [(1, ['a'])],
                'not-a-list',
                [(1, ['a', 'b'], ['b']), (2, ['a'], ['b'])],  # source repeated
                [(1, ['a'], ['b']), (1, ['b'], ['a'])],  # duplicate group number
                [(1, ['a'], ['b']), (2, ['b'], ['a']),
                 (3, ['a'], ['b']), (4, ['b'], ['a']),
                 (5, ['a'], ['b']), (6, ['b'], ['a']),
                 (7, ['a'], ['b']), (8, ['b'], ['a']),
                 (9, ['a'], ['b'])],  # more than 8 groups
            ]
            for call in invalid:
                with self.subTest(call=call):
                    with self.assertRaises(ValueError):
                        dispatcher.dispatch(call)

            # Tuple/list flexibility and a valid 1-group request are accepted.
            Queue(str(root / 'a')).put(bytes([1]) + b'x')
            result = dispatcher.dispatch((
                (1, ('a',), ('b',)),
            ))
            self.assertEqual(result, ((1, 'b'),))

    def test_create_can_attach_without_preexisting_files(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'fresh'
            dispatcher = Dispatcher.create(str(root), ['a', 'b'])
            self.assertTrue((root / 'a').is_file())
            self.assertTrue((root / 'b').is_file())
            Queue(str(root / 'a')).put(b'\x01hello')
            result = dispatcher.dispatch([(1, ['a'], ['b'])])
            self.assertEqual(result, ((1, 'b'),))
            messages = drain(root / 'b')
            self.assertEqual(sq._decode_result(messages[0]), (1, [b'hello']))

    def test_group_piece_with_empty_body(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'empty-body'
            root.mkdir()
            Queue.create(str(root / 's'), 4, 64)
            Queue.create(str(root / 'd'), 4, 64)
            dispatcher = Dispatcher.create(str(root), ['s', 'd'])
            # Only the group byte: the piece body is empty, which is valid.
            Queue(str(root / 's')).put(bytes([1]))
            result = dispatcher.dispatch([(1, ['s'], ['d'])])
            self.assertEqual(result, ((1, 'd'),))
            delivered = Queue(str(root / 'd')).take()
            self.assertEqual(delivered, b'\x01\x01\x00\x00\x00\x00')
            self.assertEqual(sq._decode_result(delivered), (1, [b'']))
            self.assertIsNone(Queue(str(root / 'd')).take())


class CrashRecoveryTests(unittest.TestCase):
    def _run_child(self, temp, mode):
        root = Path(temp) / 'root'
        build_ring(root, b_ready=True, big_east=True)
        self.assertGreater((root / 'east').stat().st_size, AUX_LIMIT,
                           'test needs a mapping file larger than 1 MiB')
        existing_east = Queue(str(root / 'east'))
        existing_west = Queue(str(root / 'west'))
        prefix = Path(temp) / 'report'
        proc = subprocess.run(
            [sys.executable, '-B', str(DRIVER), str(root), mode, str(prefix)],
            capture_output=True, timeout=60, cwd=str(PROJECT))
        return root, prefix, proc, existing_east, existing_west

    @staticmethod
    def _read_report(prefix, stage):
        return json.loads(Path('%s.%s.json' % (prefix, stage)).read_text(encoding='utf-8'))

    def test_exit_at_prepared_rolls_back_and_redispatch_delivers(self):
        with TemporaryDirectory() as temp:
            root, prefix, proc, qe, qw = self._run_child(temp, 'prepared')
            self.assertEqual(proc.returncode, 23, proc.stderr.decode('utf-8', 'replace'))

            report = self._read_report(prefix, 'prepared')
            self.assertEqual(report['stage'], 'prepared')
            self.assertLessEqual(report['aux_total'], AUX_LIMIT)
            self.assertTrue(any(name.endswith('.bin') and size > 0
                                for name, size in report['files'].items()),
                            'prepared checkpoint must see staged result bodies')
            self.assertGreater(report['mapping_sizes']['east'], AUX_LIMIT)

            # Files left behind after the real process exit, still bounded.
            leftover = aux_files(root)
            self.assertLessEqual(sum(leftover.values()), AUX_LIMIT)
            self.assertTrue(any(name.startswith('.dq/tx/') for name in leftover))

            # Recovery starts from an already-existing ordinary Queue instance.
            self.assertEqual(qe.peek(), G1_EAST)
            self.assertEqual(qw.peek(), G2_WEST)

            # All original heads, tail order and source pieces survived.
            self.assertEqual(scan(root / 'east'),
                             [G1_EAST] + east_ordinaries(63))
            self.assertEqual(scan(root / 'west'), [G2_WEST] + west_ordinaries())
            self.assertEqual(scan(root / 'a'), [G1_A])
            self.assertEqual(scan(root / 'b'), [G2_B])

            # Re-dispatch in the parent delivers both groups crosswise.
            dispatcher = Dispatcher(str(root))
            self.assertEqual(dispatcher.dispatch(GROUPS), ((1, 'west'), (2, 'east')))
            self.assertEqual(dispatcher.dispatch(GROUPS), ())

            east = drain(root / 'east')
            self.assertEqual(east, east_ordinaries(63) + [R2])
            west = drain(root / 'west')
            self.assertEqual(west, west_ordinaries() + [R1])
            self.assertEqual(drain(root / 'a'), [])
            self.assertEqual(drain(root / 'b'), [])

            remaining = aux_files(root)
            self.assertFalse(any(name.startswith('.dq/tx/') for name in remaining),
                             remaining)
            self.assertLessEqual(sum(remaining.values()), AUX_LIMIT)

    def test_exit_at_committed_recovers_delivery_once(self):
        with TemporaryDirectory() as temp:
            root, prefix, proc, qe, qw = self._run_child(temp, 'committed')
            self.assertEqual(proc.returncode, 24, proc.stderr.decode('utf-8', 'replace'))

            prepared_report = self._read_report(prefix, 'prepared')
            committed_report = self._read_report(prefix, 'committed')
            self.assertLessEqual(prepared_report['aux_total'], AUX_LIMIT)
            self.assertLessEqual(committed_report['aux_total'], AUX_LIMIT)
            self.assertTrue(any(name.endswith('.bin') for name in committed_report['files']))

            leftover = aux_files(root)
            self.assertLessEqual(sum(leftover.values()), AUX_LIMIT)
            self.assertTrue(any(name.endswith('meta.json') for name in leftover))

            # A brand-new ordinary Queue in a separate worker process performs
            # the recovery itself in its constructor and then sees the new head.
            worker_code = (
                'from shared_queue import Queue; import sys; '
                'q = Queue(sys.argv[1]); print(q.peek())')
            worker = subprocess.run(
                [sys.executable, '-B', '-c', worker_code, str(root / 'east')],
                capture_output=True, text=True, timeout=30, cwd=str(PROJECT))
            self.assertEqual(worker.returncode, 0, worker.stderr)
            self.assertEqual(worker.stdout.strip(), "b'e-ord-00'")

            # The pre-existing Queue instance in this process also works.
            self.assertEqual(qe.peek(), b'e-ord-00')
            self.assertEqual(qw.peek(), b'w-ord-00')

            east = scan(root / 'east')
            self.assertEqual(east[:-1], east_ordinaries(63))
            self.assertEqual(east[-1], R2)
            west = scan(root / 'west')
            self.assertEqual(west[:-1], west_ordinaries())
            self.assertEqual(west[-1], R1)
            self.assertEqual(scan(root / 'a'), [])
            self.assertEqual(scan(root / 'b'), [])

            # Recovery is idempotent when invoked again.
            sq.recover(str(root))
            self.assertEqual(scan(root / 'east')[-1], R2)
            self.assertEqual(scan(root / 'west')[-1], R1)

            # Nothing left to dispatch.
            dispatcher = Dispatcher(str(root))
            self.assertEqual(dispatcher.dispatch(GROUPS), ())

            east_drained = drain(root / 'east')
            self.assertEqual(east_drained, east_ordinaries(63) + [R2])
            west_drained = drain(root / 'west')
            self.assertEqual(west_drained, west_ordinaries() + [R1])

            remaining = aux_files(root)
            self.assertFalse(any(name.startswith('.dq/tx/') for name in remaining),
                             remaining)

    def test_recovery_from_fresh_queue_constructor_also_runs(self):
        with TemporaryDirectory() as temp:
            root, prefix, proc, _qe, _qw = self._run_child(temp, 'committed')
            self.assertEqual(proc.returncode, 24, proc.stderr.decode('utf-8', 'replace'))
            # Opening a brand-new Queue on any attached queue recovers too.
            queue = Queue(str(root / 'a'))
            self.assertIsNone(queue.take())  # a's source head was consumed
            self.assertEqual(Queue(str(root / 'east')).peek(), b'e-ord-00')


class CheckpointExceptionTests(unittest.TestCase):
    def test_prepared_exception_propagates_then_rollback_and_redispatch(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'root'
            info = build_ring(root, b_ready=True)
            dispatcher = info['dispatcher']

            def failing_prepared(stage):
                self.assertEqual(stage, 'prepared')
                raise RuntimeError('prepared boom')

            with self.assertRaisesRegex(RuntimeError, 'prepared boom'):
                dispatcher.dispatch(GROUPS, checkpoint=failing_prepared)

            # The uncommitted transaction is left behind and rolled back by the
            # next Dispatcher operation; the original heads are intact.
            self.assertEqual(Queue(str(root / 'east')).peek(), G1_EAST)
            self.assertEqual(Dispatcher(str(root)).dispatch(GROUPS),
                             ((1, 'west'), (2, 'east')))
            self.assertEqual(drain(root / 'east'), east_ordinaries(3) + [R2])
            self.assertEqual(drain(root / 'west'), west_ordinaries() + [R1])

    def test_committed_exception_propagates_then_recovery_delivers_once(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'root'
            info = build_ring(root, b_ready=True)
            dispatcher = info['dispatcher']

            def failing_committed(stage):
                if stage == 'committed':
                    raise RuntimeError('committed boom')

            with self.assertRaisesRegex(RuntimeError, 'committed boom'):
                dispatcher.dispatch(GROUPS, checkpoint=failing_committed)

            # The durable decision is recovered on the next dispatch entry; the
            # batch takes effect once and the new dispatch has nothing to do.
            self.assertEqual(dispatcher.dispatch(GROUPS), ())
            east = drain(root / 'east')
            self.assertEqual(east, east_ordinaries(3) + [R2])
            west = drain(root / 'west')
            self.assertEqual(west, west_ordinaries() + [R1])
            self.assertEqual(drain(root / 'a'), [])
            self.assertEqual(drain(root / 'b'), [])
            remaining = aux_files(root)
            self.assertFalse(any(name.startswith('.dq/tx/') for name in remaining),
                             remaining)


class IdempotentApplyUnitTests(unittest.TestCase):
    def test_guarded_consume_redo_safe(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            Queue.create(str(root / 'q'), 4, 64)
            Queue(str(root / 'q')).put(b'\x01body')
            self.assertTrue(sq._guarded_consume(str(root / 'q'), b'\x01body'))
            self.assertFalse(sq._guarded_consume(str(root / 'q'), b'\x01body'))
            self.assertIsNone(sq._read_head(str(root / 'q')))

    def test_append_intent_done_state_is_not_duplicated(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            Queue.create(str(root / 's'), 4, 256)
            Queue.create(str(root / 'd'), 4, 256)
            Dispatcher.create(str(root), ['s', 'd'])
            Queue(str(root / 's')).put(b'\x01src')

            txdir = Path(sq._tx_base(str(root))) / 'manual'
            txdir.mkdir(parents=True)
            blob = sq._encode_result(1, [b'src'])
            (txdir / 'r0.bin').write_bytes(blob)
            meta = {'state': 'committed', 'deliveries': [{
                'group': 1, 'sources': ['s'], 'dest': 'd', 'blob': 'r0.bin'}]}
            sq._write_json_atomic(str(txdir / 'meta.json'), meta)

            # Simulate a recovery that already performed the consume and the
            # append, but died before any journal completion marker: only an
            # intent line with the pre-append geometry survives.
            self.assertTrue(sq._guarded_consume(str(root / 's'), b'\x01src'))
            sq._raw_put(str(root / 'd'), blob)
            (txdir / sq.JOURNAL_NAME).write_bytes(b'I|0|0|0\n')

            sq._apply_tx(str(root), str(txdir), meta)
            self.assertEqual(scan(root / 'd'), [blob])
            self.assertEqual(scan(root / 's'), [])

            # A second resume (recovery interrupted again) must not duplicate.
            sq._apply_tx(str(root), str(txdir), meta)
            self.assertEqual(scan(root / 'd'), [blob])
            self.assertEqual(drain(root / 'd'), [blob])

    def test_append_intent_header_loss_is_repaired(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            Queue.create(str(root / 'd'), 4, 64)
            blob = sq._encode_result(1, [b'x'])
            # Slot and payload written, but the header count update lost.
            with sq._mapped(str(root / 'd')) as mapped:
                _cap, max_payload, _head, _count = sq._geometry_of(mapped)
                position = sq.HEADER.size
                sq.SLOT.pack_into(mapped, position, len(blob), zlib.crc32(blob))
                begin = position + sq.SLOT.size
                mapped[begin:begin + len(blob)] = blob
            state = sq._inspect_append_state(str(root / 'd'), blob, 0, 0)
            self.assertEqual(state, 'repaired')
            _cap, _mp, head, count = sq._read_geometry(str(root / 'd'))
            self.assertEqual((head, count), (0, 1))
            self.assertEqual(Queue(str(root / 'd')).take(), blob)


class FootprintAndConcurrencyTests(unittest.TestCase):
    def test_aux_footprint_bounded_at_large_batch(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'big'
            root.mkdir()
            names = ['q%02d' % i for i in range(16)]
            for name in names:
                Queue.create(str(root / name), 4, 8192)
            body = b'x' * 4000
            groups = []
            for g in range(1, 9):
                s0, s1 = names[2 * (g - 1)], names[2 * (g - 1) + 1]
                Queue(str(root / s0)).put(bytes([g]) + body)
                Queue(str(root / s1)).put(bytes([g]) + body)
                groups.append((g, [s0, s1], [s0]))  # route back to first source
            dispatcher = Dispatcher.create(str(root), names)

            measured = {}

            def checkpoint(stage):
                if stage == 'prepared':
                    measured['aux'] = aux_total(root, names)

            result = dispatcher.dispatch(groups, checkpoint=checkpoint)
            self.assertEqual(len(result), 8)
            self.assertLessEqual(measured['aux'], AUX_LIMIT)
            # Each routed queue consumed its head and received one result.
            for g in range(1, 9):
                s0 = names[2 * (g - 1)]
                messages = drain(root / s0)
                self.assertEqual(len(messages), 1)
                group, bodies = sq._decode_result(messages[0])
                self.assertEqual(group, g)
                self.assertEqual(bodies, [body, body])

    def test_concurrent_queue_workers_with_dispatch(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'c'
            root.mkdir()
            names = ['w0', 'w1', 'w2', 'w3', 'src0', 'src1', 'dst']
            for name in names:
                Queue.create(str(root / name), 32, 256)
            Queue(str(root / 'src0')).put(bytes([7]) + b's0')
            Queue(str(root / 'src1')).put(bytes([7]) + b's1')
            dispatcher = Dispatcher.create(str(root), names)
            stop = threading.Event()
            errors = []

            def worker(name):
                queue = Queue(str(root / name))
                i = 0
                try:
                    while not stop.is_set():
                        try:
                            queue.put(('msg-%s-%d' % (name, i)).encode())
                        except QueueFull:
                            pass
                        taken = queue.take()
                        if taken is not None:
                            pass
                        i += 1
                except Exception as exc:  # pragma: no cover - reported via test
                    errors.append(exc)

            threads = [threading.Thread(target=worker, args=(n,))
                       for n in ['w0', 'w1', 'w2', 'w3']]
            for thread in threads:
                thread.start()
            try:
                result = dispatcher.dispatch([(7, ['src0', 'src1'], ['dst'])])
                self.assertEqual(result, ((7, 'dst'),))
                messages = drain(root / 'dst')
                self.assertEqual(sq._decode_result(messages[0]), (7, [b's0', b's1']))
                # Run a few more dispatches while workers keep operating.
                for g in range(8, 12):
                    Queue(str(root / 'src0')).put(bytes([g]) + ('a%d' % g).encode())
                    Queue(str(root / 'src1')).put(bytes([g]) + ('b%d' % g).encode())
                    out = dispatcher.dispatch([(g, ['src0', 'src1'], ['dst'])])
                    self.assertEqual(out, ((g, 'dst'),))
            finally:
                stop.set()
                for thread in threads:
                    thread.join(timeout=10)
            self.assertEqual(errors, [])

    def test_example_script_runs(self):
        proc = subprocess.run([sys.executable, '-B', str(PROJECT / 'dispatch_example.py')],
                              capture_output=True, timeout=120, cwd=str(PROJECT))
        self.assertEqual(proc.returncode, 0, proc.stderr.decode('utf-8', 'replace'))
        output = proc.stdout.decode('utf-8', 'replace')
        self.assertIn('empty dispatch returned', output)
        self.assertIn('recovered', output)


if __name__ == '__main__':
    unittest.main(verbosity=2)
