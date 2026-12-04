"""Live capacity-shrink scenarios for the independent Queue."""
import os
import subprocess
import sys
import unittest
import zlib
from pathlib import Path
from tempfile import TemporaryDirectory

import shared_queue as sq
from shared_queue import CorruptQueue, Dispatcher, Queue, QueueFull, ShrinkError

PROJECT = Path(__file__).resolve().parent
AUX_LIMIT = 1 << 20


def stride(max_payload):
    return sq.SLOT.size + max_payload


def mapping_size(capacity, max_payload):
    return sq.HEADER.size + capacity * (sq.SLOT.size + max_payload)


def scan(path, verify=True):
    """Non-destructive FIFO scan of the messages in *path*."""
    out = []
    with sq._mapped(str(path)) as mapped:
        capacity, max_payload, head, count = sq._geometry_of(mapped)
        for index in range(count):
            slot = (head + index) % capacity
            position = sq.HEADER.size + slot * (sq.SLOT.size + max_payload)
            length, digest = sq.SLOT.unpack_from(mapped, position)
            begin = position + sq.SLOT.size
            payload = bytes(mapped[begin:begin + length])
            if verify:
                assert zlib.crc32(payload) == digest
            out.append(payload)
    return out


def aux_total(root, queue_names):
    total = 0
    for dirpath, _dirnames, filenames in os.walk(str(root)):
        for filename in filenames:
            rel = os.path.relpath(os.path.join(dirpath, filename), str(root))
            if rel not in queue_names:
                total += os.path.getsize(os.path.join(dirpath, filename))
    return total


class WrapShrinkTests(unittest.TestCase):
    def test_wrap_round_trip_with_old_and_new_objects(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 6, 64)
            queue = Queue(str(path))
            # Rotate the head to slot 2 so pre..E occupy 2,3,4,5,0,1.
            queue.put(b'f0')
            queue.put(b'f1')
            self.assertEqual(queue.take(), b'f0')
            self.assertEqual(queue.take(), b'f1')
            for message in [b'pre', b'A', b'B', b'C', b'D', b'E']:
                queue.put(message)
            self.assertEqual(sq._read_geometry(str(path)), (6, 64, 2, 6))
            old_size = path.stat().st_size

            operator = Queue(str(path))
            self.assertIsNone(operator.begin_shrink(5))

            # Full with 6 live messages, and still full at exactly the target.
            with self.assertRaises(QueueFull):
                queue.put(b'rejected')
            self.assertEqual(queue.take(), b'pre')
            with self.assertRaises(QueueFull):
                queue.put(b'rejected')
            self.assertEqual(queue.peek(), b'A')

            # One move per step; the original file length and head stay put.
            steps = 0
            while True:
                moved, ready = operator.shrink_step(1)
                steps += 1
                self.assertLessEqual(moved, 1)
                self.assertEqual(path.stat().st_size, old_size)
                self.assertEqual(queue.peek(), b'A')
                if ready:
                    break
                self.assertLessEqual(steps, 3 * 6)
            self.assertLessEqual(steps, 3 * 6)

            # After readiness slot 5 (where C lived) is beyond the target:
            # the live mapping is untouched, but the target has only slots
            # 0..4 and the staged snapshot uses the compact prefix only.
            self.assertEqual(scan(path), [b'A', b'B', b'C', b'D', b'E'])
            stage = sq._load_stage(str(path))
            staged = sq._stage_messages(stage, 5, 64)
            self.assertEqual(staged, [b'A', b'B', b'C', b'D', b'E'])
            # Every staged message lives in a slot that exists after the
            # switch (0..4), so C's old physical slot 5 is no longer used.
            self.assertEqual(len(staged), 5)
            self.assertEqual(sq._read_geometry(str(path))[0], 6)

            # Consume the leading snapshot, then admit new work again.
            self.assertEqual(queue.take(), b'A')
            self.assertEqual(queue.take(), b'B')
            self.assertEqual(queue.take(), b'C')
            queue.put(b'F')
            queue.put(b'G')
            steps = 0
            while True:
                moved, ready = operator.shrink_step(1)
                steps += 1
                self.assertLessEqual(moved, 1)
                self.assertEqual(path.stat().st_size, old_size)
                if ready:
                    break
                self.assertLessEqual(steps, 3 * 6)

            # The old queue object admits H; an independent operator may or
            # may not be able to switch right after it.
            queue.put(b'H')
            if operator.finish_shrink():
                switched = True
            else:
                switched = False
                for _ in range(3 * 6):
                    _moved, ready = operator.shrink_step(1)
                    if ready:
                        break
                self.assertTrue(operator.finish_shrink())
            self.assertIsInstance(switched, bool)

            new_size = path.stat().st_size
            self.assertEqual(new_size, mapping_size(5, 64))
            self.assertEqual(new_size, old_size - stride(64))

            reopened = Queue(str(path))
            order = [queue.take(), queue.take(), reopened.take(),
                     reopened.take(), reopened.take()]
            self.assertEqual(order, [b'D', b'E', b'F', b'G', b'H'])
            self.assertIsNone(reopened.take())

            # Zero-length payload is still a slot through either object.
            queue.put(b'')
            self.assertEqual(Queue(str(path)).take(), b'')
            self.assertIsNone(queue.take())

            # A further, smaller shrink can start immediately.
            Queue(str(path)).begin_shrink(3)
            while not Queue(str(path)).shrink_step(1)[1]:
                pass
            self.assertTrue(Queue(str(path)).finish_shrink())
            self.assertEqual(path.stat().st_size, mapping_size(3, 64))

    def test_step_continues_in_another_process(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 4, 32)
            queue = Queue(str(path))
            for message in [b'one', b'two', b'three', b'four']:
                queue.put(message)
            queue.begin_shrink(2)
            code = (
                'import sys; from shared_queue import Queue; '
                'print(Queue(sys.argv[1]).shrink_step(1))'
            )
            child = subprocess.run(
                [sys.executable, '-B', '-c', code, str(path)],
                capture_output=True, text=True, timeout=30, cwd=str(PROJECT))
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertTrue(child.stdout.strip().startswith('('))
            # Backlog above the target: the child could not move yet.
            # Drain down to the target, then keep stepping from the parent.
            queue = Queue(str(path))
            self.assertEqual(queue.take(), b'one')
            self.assertEqual(queue.take(), b'two')
            while True:
                moved, ready = Queue(str(path)).shrink_step(1)
                if ready:
                    break
            self.assertTrue(Queue(str(path)).finish_shrink())
            self.assertEqual(path.stat().st_size, mapping_size(2, 32))
            drain = [Queue(str(path)).take() for _ in range(3)]
            self.assertEqual(drain, [b'three', b'four', None])


class EarlyFinishTests(unittest.TestCase):
    def test_backlog_and_unmigrated_slot_keep_old_file(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 6, 64)
            queue = Queue(str(path))
            queue.put(b'f0')
            queue.put(b'f1')
            queue.take()
            queue.take()
            for message in [b'pre', b'A', b'B', b'C', b'D', b'E']:
                queue.put(message)
            old_size = path.stat().st_size
            queue.begin_shrink(5)

            # Backlog above the target: finishing early changes nothing.
            head = queue.peek()
            self.assertFalse(queue.finish_shrink())
            self.assertEqual(queue.peek(), head)
            self.assertEqual(path.stat().st_size, old_size)

            # Exactly at the target but everything still unmigrated.
            self.assertEqual(queue.take(), b'pre')
            self.assertEqual(queue.peek(), b'A')
            self.assertFalse(queue.finish_shrink())
            self.assertEqual(queue.peek(), b'A')
            self.assertEqual(path.stat().st_size, old_size)

            # A single move is not enough to switch either.
            moved, ready = queue.shrink_step(1)
            self.assertLessEqual(moved, 1)
            self.assertFalse(ready)
            self.assertFalse(queue.finish_shrink())
            self.assertEqual(path.stat().st_size, old_size)
            self.assertEqual(queue.peek(), b'A')

    def test_switch_may_win_the_race_with_a_put(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 6, 64)
            queue = Queue(str(path))
            queue.put(b'f0')
            queue.put(b'f1')
            queue.take()
            queue.take()
            for message in [b'pre', b'A', b'B', b'C', b'D', b'E']:
                queue.put(message)
            queue.take()  # pre
            queue.take()  # A
            queue.take()  # B
            queue.take()  # C
            queue.begin_shrink(5)
            # Build readiness for the D,E backlog.
            while not queue.shrink_step(1)[1]:
                pass

            # The switch wins before the producer runs.  The producer still
            # succeeds and lands after the migrated backlog in the new file.
            self.assertTrue(queue.finish_shrink())
            self.assertEqual(path.stat().st_size, mapping_size(5, 64))
            queue.put(b'H')
            self.assertEqual([Queue(str(path)).take() for _ in range(4)],
                             [b'D', b'E', b'H', None])

    def test_peer_operation_changes_do_not_lose_messages(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 6, 64)
            queue = Queue(str(path))
            for message in [b'f0', b'f1']:
                queue.put(message)
            queue.take()
            queue.take()
            for message in [b'pre', b'A', b'B', b'C', b'D', b'E']:
                queue.put(message)
            queue.begin_shrink(5)
            self.assertEqual(queue.take(), b'pre')

            # Move one item, then let another object consume the leading item
            # that was already staged and accept a fresh item in its place.
            moved, _ready = queue.shrink_step(1)
            self.assertEqual(moved, 1)
            self.assertEqual(Queue(str(path)).take(), b'A')
            Queue(str(path)).put(b'late')

            # Readiness is re-judged against the new FIFO; no message is lost
            # and every step still makes progress.
            steps = 0
            while True:
                moved, ready = queue.shrink_step(1)
                steps += 1
                self.assertLessEqual(moved, 1)
                if ready:
                    break
                self.assertLessEqual(steps, 4 * 6)
            self.assertTrue(queue.finish_shrink())
            self.assertEqual(path.stat().st_size, mapping_size(5, 64))
            messages = []
            while True:
                message = Queue(str(path)).take()
                if message is None:
                    break
                messages.append(message)
            self.assertEqual(messages, [b'B', b'C', b'D', b'E', b'late'])

    def test_large_payload_aux_footprint_managed_rejection(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'big'
            root.mkdir()
            big = root / 'big'
            Queue.create(str(big), 64, 65536)
            queue = Queue(str(big))
            queue.put(b'only-one')
            target_size = mapping_size(2, 65536)

            queue.begin_shrink(2)
            self.assertLessEqual(aux_total(root, {'big'}), target_size + AUX_LIMIT)
            total_steps = 0
            while True:
                moved, ready = queue.shrink_step(1)
                total_steps += 1
                self.assertLessEqual(moved, 1)
                self.assertLessEqual(aux_total(root, {'big'}), target_size + AUX_LIMIT)
                if ready:
                    break
                self.assertLessEqual(total_steps, 3 * 64)
            self.assertTrue(queue.finish_shrink())
            self.assertEqual(big.stat().st_size, target_size)
            self.assertLessEqual(aux_total(root, {'big'}), target_size + AUX_LIMIT)
            self.assertEqual(Queue(str(big)).take(), b'only-one')
            self.assertIsNone(Queue(str(big)).take())

            # A queue attached to a managed directory refuses to shrink but
            # the ordinary interface keeps consuming it.
            managed = Path(temp) / 'managed'
            managed.mkdir()
            Queue.create(str(managed / 'm1'), 4, 64)
            Queue.create(str(managed / 'm2'), 4, 64)
            Queue(str(managed / 'm1')).put(b'kept')
            Dispatcher.create(str(managed), ['m1', 'm2'])
            attached = Queue(str(managed / 'm1'))
            for call in (lambda: attached.begin_shrink(2),
                         lambda: attached.shrink_step(1),
                         lambda: attached.finish_shrink()):
                with self.assertRaises(ShrinkError) as caught:
                    call()
                self.assertEqual(caught.exception.reason, 'managed_queue')
            self.assertEqual(attached.peek(), b'kept')
            self.assertEqual(attached.take(), b'kept')
            self.assertIsNone(attached.take())

    def test_message_beyond_target_tail_still_delivered(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'tail'
            root.mkdir()
            path = root / 'tail'
            Queue.create(str(path), 64, 65536)
            queue = Queue(str(path))
            # Advance the head to slot 3; the only live item then lives at
            # slot 3, past the last slot of the two-slot target mapping.
            for filler in (b'x0', b'x1', b'x2'):
                queue.put(filler)
            for _ in range(3):
                queue.take()
            queue.put(b'far-away')
            self.assertEqual(sq._read_geometry(str(path))[2], 3)
            target_size = mapping_size(2, 65536)

            queue.begin_shrink(2)
            self.assertLessEqual(aux_total(root, {'tail'}), target_size + AUX_LIMIT)
            while True:
                moved, ready = queue.shrink_step(1)
                self.assertLessEqual(moved, 1)
                self.assertLessEqual(aux_total(root, {'tail'}), target_size + AUX_LIMIT)
                if ready:
                    break
            self.assertTrue(queue.finish_shrink())
            self.assertEqual(path.stat().st_size, target_size)
            self.assertLessEqual(aux_total(root, {'tail'}), target_size + AUX_LIMIT)
            self.assertEqual(Queue(str(path)).take(), b'far-away')
            self.assertIsNone(Queue(str(path)).take())


class ValidationTests(unittest.TestCase):
    def test_example_script_runs(self):
        proc = subprocess.run(
            [sys.executable, '-B', str(PROJECT / 'shrink_example.py')],
            capture_output=True, timeout=120, cwd=str(PROJECT))
        self.assertEqual(proc.returncode, 0,
                         proc.stderr.decode('utf-8', 'replace'))
        output = proc.stdout.decode('utf-8', 'replace')
        self.assertIn('begin_shrink returned', output)
        self.assertIn('managed queue refused shrink', output)

    def test_shrink_argument_and_state_validation(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 4, 32)
            queue = Queue(str(path))
            queue.put(b'a')

            for bad in (0, 4, 5, -1, True, False, 1.0, '2', None):
                with self.subTest(target=bad):
                    with self.assertRaises(ValueError):
                        queue.begin_shrink(bad)
            self.assertFalse(sq._shrink_state_path(str(path)) and
                             os.path.exists(sq._shrink_state_path(str(path))))

            with self.assertRaises(ShrinkError) as caught:
                queue.shrink_step(1)
            self.assertEqual(caught.exception.reason, 'no_shrink')
            with self.assertRaises(ShrinkError) as caught:
                queue.finish_shrink()
            self.assertEqual(caught.exception.reason, 'no_shrink')

            for bad in (0, 33, -1, True, 1.0, '1', None):
                with self.subTest(moves=bad):
                    with self.assertRaises(ValueError):
                        queue.shrink_step(bad)

            queue.begin_shrink(2)
            with self.assertRaises(ShrinkError) as caught:
                queue.begin_shrink(1)
            self.assertEqual(caught.exception.reason, 'active')
            # A rejected re-begin did not change the progress target.
            state = sq._load_shrink_state(str(path))
            self.assertEqual(state['target'], 2)
            self.assertEqual(queue.take(), b'a')


class CorruptionShrinkTests(unittest.TestCase):
    def test_corrupt_message_during_migration_is_not_dropped(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 3, 32)
            queue = Queue(str(path))
            queue.put(b'good')
            queue.put(b'bad')
            queue.begin_shrink(2)
            # Flip a byte of the second live message (slot 1).
            with path.open('r+b') as stream:
                stream.seek(sq.HEADER.size + stride(32) + sq.SLOT.size)
                stream.write(b'X')
            with self.assertRaises(CorruptQueue):
                queue.shrink_step(2)
            # The bad message and its FIFO order are untouched.
            self.assertEqual(scan(path, verify=False), [b'good', b'Xad'])
            self.assertEqual(path.stat().st_size, mapping_size(3, 32))
            self.assertFalse(queue.finish_shrink())
            # Repair and complete; nothing was discarded or reordered.
            with path.open('r+b') as stream:
                stream.seek(sq.HEADER.size + stride(32) + sq.SLOT.size)
                stream.write(b'b')
            while not queue.shrink_step(1)[1]:
                pass
            self.assertTrue(queue.finish_shrink())
            self.assertEqual(path.stat().st_size, mapping_size(2, 32))
            self.assertEqual([Queue(str(path)).take(), Queue(str(path)).take(),
                              Queue(str(path)).take()],
                             [b'good', b'bad', None])


if __name__ == '__main__':
    unittest.main(verbosity=2)
