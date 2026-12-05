"""Audit-capture scenarios for the independent Queue."""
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
from shared_queue import (CaptureBackpressure, CaptureError, CorruptQueue,
                          Dispatcher, Queue, QueueFull, ShrinkError)

PROJECT = Path(__file__).resolve().parent
DRIVER = PROJECT / 'capture_driver.py'
AUX_LIMIT = 1 << 20


def mapping_size(capacity, max_payload):
    return sq.HEADER.size + capacity * (sq.SLOT.size + max_payload)


def scan(path):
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


def build_full_queue(path, capacity=20, max_payload=65536):
    """Rotate the head, then fill: A, empty, C and capacity-3 large tasks."""
    Queue.create(str(path), capacity, max_payload)
    queue = Queue(str(path))
    queue.put(b'f0')
    queue.put(b'f1')
    assert queue.take() == b'f0'
    assert queue.take() == b'f1'
    originals = [b'A', b'', b'C'] + [
        ('orig-%02d-' % i).encode() + b'x' * 6000 for i in range(capacity - 3)]
    for message in originals:
        queue.put(message)
    return queue, originals


class CaptureFlowTests(unittest.TestCase):
    def test_backpressure_read_confirm_flow_with_large_mapping(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            path = root / 'q'
            queue, originals = build_full_queue(path)
            self.assertGreater(path.stat().st_size, AUX_LIMIT)
            mapping_before = path.stat().st_size

            self.assertEqual(queue.start_capture('audit', 1), 20)
            # Same id and quota: the original n, cursor untouched.
            self.assertEqual(queue.start_capture('audit', 1), 20)
            with self.assertRaises(CaptureError) as caught:
                queue.start_capture('other', 1)
            self.assertEqual(caught.exception.reason, 'active')
            with self.assertRaises(CaptureError) as caught:
                queue.start_capture('audit', 2)
            self.assertEqual(caught.exception.reason, 'active')

            self.assertEqual([queue.take(), queue.take(), queue.take()],
                             [b'A', b'', b'C'])
            queue.put(b'X')
            # The active queue still has room, but the only reserved
            # displacement slot is held by X's displacement of offset 0.
            with self.assertRaises(CaptureBackpressure):
                queue.put(b'Y')
            # A rejected put did not advance reuse or capture progress.
            state = sq._load_capture_state(str(path))
            self.assertEqual((state['displaced'], state['cursor']), (1, 0))

            # Two consecutive reads both start at offset 0: A (spilled) and
            # the empty record (still in its original slot).
            for _ in range(2):
                offset, items = queue.read_capture('audit', 2)
                self.assertEqual(offset, 0)
                self.assertEqual(items, (b'A', b''))
            self.assertLessEqual(aux_total(root, {'q'}), AUX_LIMIT)
            self.assertEqual(path.stat().st_size, mapping_before)

            # Confirming only offset 1 frees the reserved slot for Y.
            self.assertEqual(queue.confirm_capture('audit', 1), 1)
            queue.put(b'Y')
            offset, items = queue.read_capture('audit', 2)
            self.assertEqual(offset, 1)
            self.assertEqual(items, (b'', b'C'))
            self.assertLessEqual(aux_total(root, {'q'}), AUX_LIMIT)
            self.assertEqual(path.stat().st_size, mapping_before)

            queue.close_capture('audit')
            self.assertEqual(aux_total(root, {'q'}), 0)

    def test_start_retry_keeps_cursor_and_reads_see_pinned_records(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 4, 64)
            queue = Queue(str(path))
            for message in (b'm0', b'm1', b'm2'):
                queue.put(message)
            self.assertEqual(queue.start_capture('cap-1', 2), 3)
            self.assertEqual(queue.confirm_capture('cap-1', 2), 2)
            # Reopening with the same id/quota keeps the confirmed cursor.
            self.assertEqual(queue.start_capture('cap-1', 2), 3)
            offset, items = queue.read_capture('cap-1', 3)
            self.assertEqual((offset, items), (2, (b'm2',)))
            # A record is pinned even when a new message with identical
            # bytes arrives and the original worker claimed the old one.
            self.assertEqual(queue.take(), b'm0')
            self.assertEqual(queue.take(), b'm1')
            queue.put(b'm0')  # same bytes as offset 0, different record
            offset, items = queue.read_capture('cap-1', 3)
            self.assertEqual((offset, items), (2, (b'm2',)))
            self.assertEqual(queue.read_capture('cap-1', 1), (2, (b'm2',)))
            # Confirming to n makes reads hit the end until close.
            self.assertEqual(queue.confirm_capture('cap-1', 3), 3)
            self.assertEqual(queue.read_capture('cap-1', 1), (3, ()))
            queue.close_capture('cap-1')
            self.assertEqual([queue.take(), queue.take(), queue.take()],
                             [b'm2', b'm0', None])

    def test_empty_queue_capture(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 3, 16)
            queue = Queue(str(path))
            self.assertEqual(queue.start_capture('idle', 1), 0)
            self.assertEqual(queue.read_capture('idle', 1), (0, ()))
            # Offset 0 is already confirmed; the retry is a no-op.
            self.assertEqual(queue.confirm_capture('idle', 0), 0)
            # Puts never displace (there are no records) and never block.
            queue.put(b'x')
            queue.put(b'y')
            self.assertEqual(queue.take(), b'x')
            queue.put(b'z')
            self.assertEqual(queue.read_capture('idle', 1), (0, ()))
            queue.close_capture('idle')
            self.assertEqual([queue.take(), queue.take(), queue.take()],
                             [b'y', b'z', None])

    def test_free_slots_and_rewrap_do_not_consume_quota(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            path = root / 'q'
            Queue.create(str(path), 8, 64)
            queue = Queue(str(path))
            for message in (b'm0', b'm1', b'm2'):
                queue.put(message)
            self.assertEqual(queue.start_capture('c', 2), 3)
            # The first puts land in slots that were free at capture time.
            for message in (b'n0', b'n1', b'n2', b'n3', b'n4'):
                queue.put(message)
            self.assertEqual(sq._load_capture_state(str(path))['displaced'], 0)
            for _ in range(8):
                queue.take()
            # Now puts reuse captured slots 0 and 1: one quota each.
            queue.put(b'p0')
            queue.put(b'p1')
            self.assertEqual(sq._load_capture_state(str(path))['displaced'], 2)
            with self.assertRaises(CaptureBackpressure):
                queue.put(b'p2')
            self.assertEqual(queue.confirm_capture('c', 1), 1)
            # The new tasks in the original slots are claimed; wrapping back
            # into the same offsets consumes no further quota.
            self.assertEqual([queue.take(), queue.take()], [b'p0', b'p1'])
            queue.put(b'q0')  # first displacement of offset 2
            for message in (b'q1', b'q2', b'q3', b'q4', b'q5'):
                queue.put(message)  # free-at-capture slots
            queue.put(b'q6')  # re-wrap into offset 0: no extra quota
            queue.put(b'q7')  # re-wrap into offset 1: no extra quota
            state = sq._load_capture_state(str(path))
            self.assertEqual((state['displaced'], state['cursor']), (3, 1))
            # The displaced records are still readable from the spill.
            offset, items = queue.read_capture('c', 2)
            self.assertEqual((offset, items), (1, (b'm1', b'm2')))
            self.assertLessEqual(aux_total(root, {'q'}), AUX_LIMIT)
            queue.close_capture('c')
            drained = []
            while True:
                message = queue.take()
                if message is None:
                    break
                drained.append(message)
            self.assertEqual(drained, [b'q%d' % i for i in range(8)])

    def test_eight_max_length_reservations_hit_the_limit(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            path = root / 'q'
            Queue.create(str(path), 20, 65536)
            queue = Queue(str(path))
            kept = [('keep-%02d-' % i).encode() + b'K' * 65520 for i in range(10)]
            for message in kept:
                queue.put(message)
            self.assertEqual(queue.start_capture('cap', 8), 10)
            for _ in range(10):
                queue.take()
            # The first ten puts land in the slots that were free at
            # capture time and consume no reserved quota.
            for i in range(10):
                queue.put(('filler-%02d' % i).encode())
            self.assertEqual(sq._load_capture_state(str(path))['displaced'], 0)
            fresh = [('new-%02d-' % i).encode() + b'N' * 65520 for i in range(8)]
            for message in fresh:
                queue.put(message)
            # All eight reserved slots are now held by displaced records.
            with self.assertRaises(CaptureBackpressure):
                queue.put(b'one-more')
            spill = sq._capture_spill_path(str(path))
            self.assertLessEqual(os.path.getsize(spill), 8 * sq.SPILL_STRIDE)
            self.assertLessEqual(aux_total(root, {'q'}), AUX_LIMIT)
            # The spilled max-length records read back intact.
            offset, items = queue.read_capture('cap', 8)
            self.assertEqual(offset, 0)
            self.assertEqual(items, tuple(kept[:8]))
            # The two never-displaced records still come from the mapping.
            offset, items = queue.read_capture('cap', 10)
            self.assertEqual(items, tuple(kept))
            self.assertEqual(queue.confirm_capture('cap', 10), 10)
            self.assertEqual(queue.read_capture('cap', 1), (10, ()))
            # Confirming to n released every reserved slot at once: the
            # remaining displacements need no quota and cannot block.
            queue.put(b'after-0')
            queue.put(b'after-1')
            state = sq._load_capture_state(str(path))
            self.assertEqual(state['displaced'], 10)
            queue.close_capture('cap')
            self.assertEqual(aux_total(root, {'q'}), 0)

    def test_queuefull_has_priority_over_backpressure(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 2, 16)
            queue = Queue(str(path))
            queue.put(b'a')
            queue.put(b'b')
            self.assertEqual(queue.start_capture('cap', 1), 2)
            # Physically full: QueueFull wins over the capture accounting.
            with self.assertRaises(QueueFull):
                queue.put(b'c')
            queue.close_capture('cap')

    def test_checkpoint_calls_and_rewrap_skips_them(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 4, 64)
            queue = Queue(str(path))
            for message in (b'm0', b'm1', b'm2', b'm3'):
                queue.put(message)
            self.assertEqual(queue.start_capture('cap', 2), 4)

            # First displacement of an unconfirmed offset: both checkpoints.
            queue.take()
            calls = []
            queue.put(b'x0', checkpoint=lambda stage: calls.append(stage))
            self.assertEqual(calls, ['prepared', 'published'])
            self.assertEqual(queue.confirm_capture('cap', 1), 1)

            # Displacements without a checkpoint argument just work.
            queue.take()
            queue.put(b'x1')
            queue.take()
            queue.take()
            calls.clear()
            queue.put(b'x2', checkpoint=lambda stage: calls.append(stage))
            self.assertEqual(calls, ['prepared', 'published'])
            self.assertEqual(queue.confirm_capture('cap', 3), 3)
            queue.put(b'x3')

            # Re-wraps into already displaced offsets consume no quota and
            # never call the checkpoint.
            for _ in range(4):
                queue.take()
            calls.clear()
            queue.put(b'y0', checkpoint=lambda stage: calls.append(stage))
            queue.put(b'y1', checkpoint=lambda stage: calls.append(stage))
            self.assertEqual(calls, [])
            state = sq._load_capture_state(str(path))
            self.assertEqual((state['displaced'], state['cursor']), (4, 3))
            # The one never-displaced record still reads from the mapping.
            self.assertEqual(queue.read_capture('cap', 1), (3, (b'm3',)))

            # Confirm checkpoint fires only when the cursor advances.
            confirms = []
            self.assertEqual(
                queue.confirm_capture('cap', 4,
                                      checkpoint=lambda s: confirms.append(s)), 4)
            self.assertEqual(confirms, ['confirmed'])
            self.assertEqual(
                queue.confirm_capture('cap', 4,
                                      checkpoint=lambda s: confirms.append(s)), 4)
            self.assertEqual(confirms, ['confirmed'])
            queue.close_capture('cap')

    def test_checkpoint_exceptions_follow_the_stage(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 2, 64)
            queue = Queue(str(path))
            queue.put(b'm0')
            queue.put(b'm1')
            self.assertEqual(queue.start_capture('cap', 1), 2)
            queue.take()

            # A prepared exception rolls the put back; it can be retried.
            def fail_prepared(stage):
                if stage == 'prepared':
                    raise RuntimeError('prepared boom')

            with self.assertRaisesRegex(RuntimeError, 'prepared boom'):
                queue.put(b'x0', checkpoint=fail_prepared)
            state = sq._load_capture_state(str(path))
            self.assertEqual(state['displaced'], 0)
            self.assertEqual(scan(path), [b'm1'])

            # A published exception keeps the put; recovery applies it once.
            def fail_published(stage):
                if stage == 'published':
                    raise RuntimeError('published boom')

            with self.assertRaisesRegex(RuntimeError, 'published boom'):
                queue.put(b'x0', checkpoint=fail_published)
            self.assertEqual(queue.peek(), b'm1')  # runs the recovery
            self.assertEqual(scan(path), [b'm1', b'x0'])
            state = sq._load_capture_state(str(path))
            self.assertEqual(state['displaced'], 1)
            self.assertIsNone(state['pending_put'])
            # The displaced original record is still readable.
            self.assertEqual(queue.read_capture('cap', 2), (0, (b'm0', b'm1')))

            # A confirmed exception keeps the advanced cursor.
            def fail_confirmed(stage):
                raise RuntimeError('confirmed boom')

            with self.assertRaisesRegex(RuntimeError, 'confirmed boom'):
                queue.confirm_capture('cap', 2, checkpoint=fail_confirmed)
            self.assertEqual(queue.read_capture('cap', 1), (2, ()))
            queue.close_capture('cap')

    def test_corrupt_captured_record_blocks_read_but_not_cursor(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 3, 32)
            queue = Queue(str(path))
            queue.put(b'good')
            queue.put(b'bad')
            self.assertEqual(queue.start_capture('cap', 1), 2)
            # Corrupt the second record (slot 1) while it is still live.
            with path.open('r+b') as stream:
                stream.seek(sq.HEADER.size + (sq.SLOT.size + 32) + sq.SLOT.size)
                stream.write(b'X')
            with self.assertRaises(CorruptQueue):
                queue.read_capture('cap', 2)
            # The cursor did not move and the failure repeats.
            with self.assertRaises(CorruptQueue):
                queue.read_capture('cap', 2)
            self.assertEqual(sq._load_capture_state(str(path))['cursor'], 0)
            # The corrupt head is not popped by the ordinary path either.
            self.assertEqual(queue.take(), b'good')
            with self.assertRaises(CorruptQueue):
                queue.take()
            # Repair: the capture reads through and the take proceeds.
            with path.open('r+b') as stream:
                stream.seek(sq.HEADER.size + (sq.SLOT.size + 32) + sq.SLOT.size)
                stream.write(b'b')
            self.assertEqual(queue.read_capture('cap', 2), (0, (b'good', b'bad')))
            self.assertEqual(queue.take(), b'bad')
            queue.close_capture('cap')

    def test_corrupt_spilled_record_blocks_read(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 2, 32)
            queue = Queue(str(path))
            queue.put(b'keep')
            queue.put(b'other')
            self.assertEqual(queue.start_capture('cap', 1), 2)
            queue.take()
            queue.put(b'new')  # displaces offset 0 into the spill
            self.assertEqual(queue.read_capture('cap', 1), (0, (b'keep',)))
            with open(sq._capture_spill_path(str(path)), 'r+b') as stream:
                stream.seek(sq.SLOT.size)
                stream.write(b'X')
            with self.assertRaises(CorruptQueue):
                queue.read_capture('cap', 1)
            self.assertEqual(sq._load_capture_state(str(path))['cursor'], 0)
            queue.close_capture('cap')

    def test_close_releases_and_unknown_ids_are_not_found(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 4, 64)
            queue = Queue(str(path))
            queue.put(b'm0')
            for call in (lambda: queue.read_capture('nope', 1),
                         lambda: queue.confirm_capture('nope', 0),
                         lambda: queue.close_capture('nope')):
                with self.assertRaises(CaptureError) as caught:
                    call()
                self.assertEqual(caught.exception.reason, 'not_found')
            self.assertEqual(queue.start_capture('cap', 1), 1)
            # A different id does not match the in-flight capture either.
            with self.assertRaises(CaptureError) as caught:
                queue.read_capture('other', 1)
            self.assertEqual(caught.exception.reason, 'not_found')
            queue.close_capture('cap')
            # After closing, the id no longer matches an in-flight capture.
            for call in (lambda: queue.read_capture('cap', 1),
                         lambda: queue.confirm_capture('cap', 1),
                         lambda: queue.close_capture('cap')):
                with self.assertRaises(CaptureError) as caught:
                    call()
                self.assertEqual(caught.exception.reason, 'not_found')
            self.assertEqual(queue.take(), b'm0')


    def test_capacity_one_queue(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 1, 16)
            queue = Queue(str(path))
            queue.put(b'm0')
            self.assertEqual(queue.start_capture('cap', 1), 1)
            self.assertEqual(queue.take(), b'm0')
            queue.put(b'x')  # displaces the only offset, spilling m0
            self.assertEqual(queue.read_capture('cap', 1), (0, (b'm0',)))
            with self.assertRaises(QueueFull):
                queue.put(b'y')
            self.assertEqual(queue.take(), b'x')
            queue.put(b'y')  # re-wrap into offset 0: no extra quota
            self.assertEqual(queue.read_capture('cap', 1), (0, (b'm0',)))
            self.assertEqual(queue.confirm_capture('cap', 1), 1)
            self.assertEqual(queue.read_capture('cap', 1), (1, ()))
            queue.close_capture('cap')
            self.assertEqual([queue.take(), queue.take()], [b'y', None])

    def test_threaded_producers_consumers_and_auditor(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 16, 64)
            queue = Queue(str(path))
            originals = [('orig-%d' % i).encode() for i in range(8)]
            for message in originals:
                queue.put(message)
            self.assertEqual(queue.start_capture('audit', 4), 8)
            produced = [('prod-%03d' % i).encode() for i in range(100)]
            errors = []
            consumed = []

            def producer():
                try:
                    for message in produced:
                        while True:
                            try:
                                queue.put(message)
                                break
                            except (QueueFull, CaptureBackpressure):
                                pass
                except Exception as exc:  # pragma: cover - reported below
                    errors.append(exc)

            def consumer():
                try:
                    while len(consumed) < len(originals) + len(produced):
                        message = queue.take()
                        if message is not None:
                            consumed.append(message)
                except Exception as exc:  # pragma: cover - reported below
                    errors.append(exc)

            threads = [threading.Thread(target=producer),
                       threading.Thread(target=consumer)]
            for thread in threads:
                thread.start()
            # The auditor reads and confirms the pinned prefix; every read
            # must see the original records whatever the workers do.
            for step in range(1, 9):
                offset, items = queue.read_capture('audit', 4)
                self.assertEqual(offset, step - 1)
                self.assertEqual(items, tuple(originals[step - 1:step + 3]))
                self.assertEqual(queue.confirm_capture('audit', step), step)
            self.assertEqual(queue.read_capture('audit', 4), (8, ()))
            queue.close_capture('audit')
            for thread in threads:
                thread.join(timeout=30)
            self.assertFalse(any(thread.is_alive() for thread in threads))
            self.assertEqual(errors, [])
            # FIFO: the eight originals left first, then the produced batch
            # in order (the single producer retries each put until success).
            self.assertEqual(consumed, originals + produced)
            self.assertIsNone(queue.take())


class CaptureCrashTests(unittest.TestCase):
    def test_exit_at_checkpoints_recovers(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'work'
            root.mkdir()
            path = root / 'q'
            queue, originals = build_full_queue(path)
            mapping_before = path.stat().st_size
            self.assertGreater(mapping_before, AUX_LIMIT)
            self.assertEqual(queue.start_capture('audit', 1), 20)
            self.assertEqual([queue.take() for _ in range(3)], [b'A', b'', b'C'])
            queue.put(b'X')
            with self.assertRaises(CaptureBackpressure):
                queue.put(b'Y')
            prefix = str(Path(temp) / 'report')

            def run_child(mode, arg):
                proc = subprocess.run(
                    [sys.executable, '-B', str(DRIVER), str(path), mode,
                     prefix, 'audit', arg],
                    capture_output=True, timeout=60, cwd=str(PROJECT))
                return proc

            def read_report(stage):
                return json.loads(
                    Path('%s.%s.json' % (prefix, stage)).read_text(encoding='utf-8'))

            # --- the confirm exits for real inside 'confirmed' -------------
            proc = run_child('confirm', '1')
            self.assertEqual(proc.returncode, 27,
                             proc.stderr.decode('utf-8', 'replace'))
            report = read_report('confirmed')
            self.assertEqual(report['mapping_size'], mapping_before)
            self.assertLessEqual(report['aux_total'], AUX_LIMIT)
            self.assertLessEqual(aux_total(root, {'q'}), AUX_LIMIT)
            # The original queue object reads from offset 1 ...
            self.assertEqual(queue.read_capture('audit', 2), (1, (b'', b'C')))
            # ... and so does a brand-new process.
            code = ('import sys; from shared_queue import Queue; '
                    'print(Queue(sys.argv[1]).read_capture(sys.argv[2], 2))')
            child = subprocess.run(
                [sys.executable, '-B', '-c', code, str(path), 'audit'],
                capture_output=True, text=True, timeout=30, cwd=str(PROJECT))
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertIn("(1, (b'', b'C'))", child.stdout)
            # The lost return value does not block a retry of the confirm.
            self.assertEqual(queue.confirm_capture('audit', 1), 1)

            # --- put Y exits at 'prepared': nothing happened, retryable ----
            proc = run_child('put-prepared', 'Y')
            self.assertEqual(proc.returncode, 25,
                             proc.stderr.decode('utf-8', 'replace'))
            report = read_report('prepared')
            self.assertEqual(report['mapping_size'], mapping_before)
            self.assertLessEqual(report['aux_total'], AUX_LIMIT)
            self.assertEqual(scan(path), originals[3:] + [b'X'])
            state = sq._load_capture_state(str(path))
            self.assertEqual((state['displaced'], state['cursor']), (1, 1))

            # --- put Y exits at 'published': committed, quota held ---------
            proc = run_child('put-published', 'Y')
            self.assertEqual(proc.returncode, 26,
                             proc.stderr.decode('utf-8', 'replace'))
            report = read_report('published')
            self.assertEqual(report['mapping_size'], mapping_before)
            self.assertLessEqual(report['aux_total'], AUX_LIMIT)
            # Recovery via the pre-existing Queue object: exactly one Y.
            self.assertEqual(queue.read_capture('audit', 2), (1, (b'', b'C')))
            self.assertEqual(scan(path), originals[3:] + [b'X', b'Y'])
            state = sq._load_capture_state(str(path))
            self.assertEqual((state['displaced'], state['cursor']), (2, 1))
            self.assertIsNone(state['pending_put'])
            # The reserved slot is held: Z cannot go until a confirm.
            with self.assertRaises(CaptureBackpressure):
                queue.put(b'Z')
            self.assertEqual(queue.confirm_capture('audit', 2), 2)
            queue.put(b'Z')
            # The capture still reads back the unconfirmed original bytes.
            self.assertEqual(queue.read_capture('audit', 2),
                             (2, (b'C', originals[3])))
            self.assertEqual(path.stat().st_size, mapping_before)
            self.assertLessEqual(aux_total(root, {'q'}), AUX_LIMIT)

            # --- close and drain with the original take --------------------
            self.assertIsNone(queue.close_capture('audit'))
            self.assertEqual(aux_total(root, {'q'}), 0)
            drained = []
            while True:
                message = queue.take()
                if message is None:
                    break
                drained.append(message)
            self.assertEqual(drained, originals[3:] + [b'X', b'Y', b'Z'])
            self.assertEqual(path.stat().st_size, mapping_before)

    def test_child_opens_same_capture_and_continues(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'work'
            root.mkdir()
            path = root / 'q'
            Queue.create(str(path), 4, 64)
            queue = Queue(str(path))
            for message in (b'm0', b'm1', b'm2'):
                queue.put(message)
            self.assertEqual(queue.start_capture('hand-off', 1), 3)
            self.assertEqual(queue.confirm_capture('hand-off', 1), 1)
            # Another process reopens the same capture and keeps the cursor.
            code = ('import sys; from shared_queue import Queue; '
                    'q = Queue(sys.argv[1]); '
                    'print(q.start_capture("hand-off", 1)); '
                    'print(q.read_capture("hand-off", 2)); '
                    'print(q.confirm_capture("hand-off", 3)); '
                    'q.close_capture("hand-off")')
            child = subprocess.run(
                [sys.executable, '-B', '-c', code, str(path)],
                capture_output=True, text=True, timeout=30, cwd=str(PROJECT))
            self.assertEqual(child.returncode, 0, child.stderr)
            lines = child.stdout.strip().splitlines()
            self.assertEqual(lines[0], '3')
            self.assertEqual(lines[1], "(1, (b'm1', b'm2'))")
            self.assertEqual(lines[2], '3')
            with self.assertRaises(CaptureError):
                queue.read_capture('hand-off', 1)


class CaptureMutualExclusionTests(unittest.TestCase):
    def test_capture_and_shrink_are_mutually_exclusive(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 6, 64)
            queue = Queue(str(path))
            for message in (b'a', b'b', b'c'):
                queue.put(message)
            self.assertEqual(queue.start_capture('cap', 1), 3)
            with self.assertRaises(ShrinkError) as caught:
                queue.begin_shrink(4)
            self.assertEqual(caught.exception.reason, 'capture_active')
            queue.close_capture('cap')
            # After the capture exits, the shrink proceeds normally.
            self.assertIsNone(queue.begin_shrink(4))
            with self.assertRaises(CaptureError) as caught:
                queue.start_capture('cap2', 1)
            self.assertEqual(caught.exception.reason, 'shrinking')
            while True:
                _moved, ready = queue.shrink_step(1)
                if ready:
                    break
            self.assertTrue(queue.finish_shrink())
            self.assertEqual(path.stat().st_size, mapping_size(4, 64))
            self.assertEqual([queue.take(), queue.take(), queue.take()],
                             [b'a', b'b', b'c'])
            # The queue is plain again: a fresh capture may open.
            queue.put(b'd')
            self.assertEqual(queue.start_capture('cap3', 1), 1)
            queue.close_capture('cap3')
            self.assertEqual(queue.take(), b'd')

    def test_managed_queue_refuses_capture_but_dispatch_works(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'managed'
            root.mkdir()
            Queue.create(str(root / 'm1'), 4, 64)
            Queue.create(str(root / 'm2'), 4, 64)
            Queue(str(root / 'm1')).put(b'\x01hello')
            dispatcher = Dispatcher.create(str(root), ['m1', 'm2'])
            attached = Queue(str(root / 'm1'))
            with self.assertRaises(CaptureError) as caught:
                attached.start_capture('cap', 1)
            self.assertEqual(caught.exception.reason, 'managed_queue')
            # read/confirm/close find no capture on a managed queue.
            with self.assertRaises(CaptureError) as caught:
                attached.read_capture('cap', 1)
            self.assertEqual(caught.exception.reason, 'not_found')
            with self.assertRaises(CaptureError) as caught:
                attached.confirm_capture('cap', 0)
            self.assertEqual(caught.exception.reason, 'not_found')
            with self.assertRaises(CaptureError) as caught:
                attached.close_capture('cap')
            self.assertEqual(caught.exception.reason, 'not_found')
            # The dispatcher path is unaffected.
            self.assertEqual(dispatcher.dispatch([(1, ['m1'], ['m2'])]), ((1, 'm2'),))
            self.assertEqual(Queue(str(root / 'm2')).take(),
                             b'\x01\x01\x00\x00\x00\x05hello')


class CaptureValidationTests(unittest.TestCase):
    def test_argument_validation(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 4, 64)
            queue = Queue(str(path))
            queue.put(b'm0')

            for bad in ('', 'x' * 65, 'has space', 'dot.name', 123, None, b'ab'):
                with self.subTest(capture_id=bad):
                    with self.assertRaises(ValueError):
                        queue.start_capture(bad, 1)
            for bad in (0, 9, -1, True, False, 1.0, '1', None):
                with self.subTest(max_displaced=bad):
                    with self.assertRaises(ValueError):
                        queue.start_capture('cap', bad)
            self.assertIsNone(sq._load_capture_state(str(path)))

            self.assertEqual(queue.start_capture('cap', 1), 1)
            for bad in (0, 33, -1, True, 1.0, '1', None):
                with self.subTest(limit=bad):
                    with self.assertRaises(ValueError):
                        queue.read_capture('cap', bad)
            for bad in (True, False, 1.0, '1', None):
                with self.subTest(offset=bad):
                    with self.assertRaises(ValueError):
                        queue.confirm_capture('cap', bad)
            for bad in (-1, 2, 100):
                with self.subTest(offset=bad):
                    with self.assertRaises(ValueError):
                        queue.confirm_capture('cap', bad)
            with self.assertRaises(ValueError):
                queue.confirm_capture('cap', 1, checkpoint='not-callable')
            with self.assertRaises(ValueError):
                queue.put(b'x', checkpoint=42)
            # Failed validations changed nothing.
            state = sq._load_capture_state(str(path))
            self.assertEqual((state['cursor'], state['displaced']), (0, 0))
            queue.close_capture('cap')

    def test_example_regressions_still_pass(self):
        # The original demo path is unaffected by the capture machinery.
        from demo import exercise
        with TemporaryDirectory() as temp:
            self.assertEqual(exercise(Path(temp) / 'queue'),
                             (b'alpha', b'beta', b'gamma', None))


if __name__ == '__main__':
    unittest.main(verbosity=2)
