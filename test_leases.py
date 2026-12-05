"""Reliable lease tests for the independent Queue.

Covers the brief's capacity-20 / max_payload-65536 wrap-full ordering
scenario (A, B, C claimed; only B acked; exactly one X refill; expired
reclaim in original order; stale tokens fail; originals then X), the
eight-outstanding lease cap, identical/empty tasks, corrupt bodies,
argument validation, mutual exclusion with shrink/capture/Dispatcher,
checkpoint exceptions, threaded workers and real child-process exits at
the claim-prepared / claim-published / ack-acknowledged boundaries with
auxiliary-file measurements.
"""
import json
import os
import subprocess
import sys
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import shared_queue as sq
from shared_queue import (CaptureError, CorruptQueue, Dispatcher, LeaseError,
                          Queue, QueueFull, ShrinkError)

PROJECT = Path(__file__).resolve().parent
DRIVER = PROJECT / 'lease_driver.py'
AUX_LIMIT = 1 << 20


def mapping_size(capacity, max_payload):
    return sq.HEADER.size + capacity * (sq.SLOT.size + max_payload)


def aux_files(root, queue_names):
    """Return {relative posix path: logical size} outside queue mappings."""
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


def aux_total(root, queue_names):
    return sum(aux_files(root, queue_names).values())


def build_full_lease_queue(path, capacity=20, max_payload=65536):
    """Rotate the head, then fill A, B, C and capacity-3 large originals.

    The ring is left wrap-full with head == 2; enabling leases ingests all
    twenty messages in original enqueue order into the sidecar ledger.
    """
    Queue.create(str(path), capacity, max_payload)
    queue = Queue(str(path))
    queue.put(b'f0')
    queue.put(b'f1')
    assert queue.take() == b'f0'
    assert queue.take() == b'f1'
    originals = [b'A', b'B', b'C'] + [
        ('orig-%02d-' % i).encode() + b'x' * 6000
        for i in range(capacity - 3)]
    for message in originals:
        queue.put(message)
    queue.enable_leases()
    return queue, originals


def run_driver(path, mode, prefix, args=()):
    return subprocess.run(
        [sys.executable, '-B', str(DRIVER), str(path), mode, str(prefix),
         *[str(arg) for arg in args]],
        capture_output=True, timeout=120, cwd=str(PROJECT))


def read_report(prefix, stage):
    return json.loads(Path('%s.%s.json' % (prefix, stage)).read_text('utf-8'))


class LeaseCoreTests(unittest.TestCase):
    def test_enable_preserves_messages_geometry_and_repeat_is_noop(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 6, 64)
            queue = Queue(str(path))
            queue.put(b'f0')
            queue.put(b'f1')
            self.assertEqual(queue.take(), b'f0')
            self.assertEqual(queue.take(), b'f1')
            for message in (b'A', b'B', b'C', b'D', b'E', b'F'):
                queue.put(message)
            before = path.stat().st_size
            self.assertEqual(sq._read_geometry(str(path)), (6, 64, 2, 6))

            self.assertIsNone(queue.enable_leases())
            state = sq._load_lease_state(str(path))
            self.assertEqual(state['seq'], 6)
            self.assertEqual([t['seq'] for t in state['tasks']], list(range(6)))
            # FIFO order follows the rotated ring: slots 2,3,4,5,0,1.
            self.assertEqual([t['slot'] for t in state['tasks']],
                             [2, 3, 4, 5, 0, 1])
            self.assertEqual(path.stat().st_size, before)
            self.assertEqual(sq._read_geometry(str(path))[:2], (6, 64))

            # Repeat enable is a no-op: same ledger content, no extra files.
            mtime = os.path.getmtime(sq._lease_state_path(str(path)))
            self.assertIsNone(queue.enable_leases())
            self.assertEqual(sq._load_lease_state(str(path)), state)
            self.assertEqual(aux_files(temp, {'q'}),
                             {'q.dqlease-state': os.path.getsize(
                                 sq._lease_state_path(str(path)))})
            self.assertGreaterEqual(os.path.getmtime(
                sq._lease_state_path(str(path))), mtime)

            # A brand-new process/object sees the same enabled ledger.
            reopened = Queue(str(path))
            token, payload = reopened.claim(0, 1000)
            self.assertEqual(payload, b'A')
            self.assertTrue(reopened.ack(token, 0))

    def test_claim_ack_lifecycle_tokens_and_false_tokens(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 4, 64)
            queue = Queue(str(path))
            queue.put(b'm0')
            queue.put(b'm1')
            queue.enable_leases()

            token0, payload0 = queue.claim(0, 1000)
            token1, payload1 = queue.claim(0, 1000)
            self.assertEqual((payload0, payload1), (b'm0', b'm1'))
            self.assertIsInstance(token0, str)
            self.assertTrue(token0 and token1)
            self.assertNotEqual(token0, token1)

            # Unknown / empty / non-string / stale tokens all return False.
            for bad in ('', 'nope', token0 + 'x', 123, None, b'bytes'):
                self.assertFalse(queue.ack(bad, 10))
            # A valid token completes exactly once and only before deadline.
            self.assertTrue(queue.ack(token0, 10))
            self.assertFalse(queue.ack(token0, 10))
            # token1 is current and unexpired at now=10 (< 1000).
            self.assertTrue(queue.ack(token1, 999))
            self.assertFalse(queue.ack(token1, 1000))  # at deadline boundary

            # Empty queue -> None.
            self.assertIsNone(queue.claim(0, 1000))

    def test_brief_wrap_full_ordering_refill_and_expiry(self):
        """The exact scenario from the task brief on a cap-20/mp-65536 ring."""
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'work'
            root.mkdir()
            path = root / 'q'
            queue, originals = build_full_lease_queue(path)
            mapping_before = path.stat().st_size
            self.assertEqual(mapping_before, mapping_size(20, 65536))
            self.assertGreater(mapping_before, AUX_LIMIT)

            # Claim A, B, C at now=0 with a 1000 ms lease.
            t_a, p_a = queue.claim(0, 1000)
            t_b, p_b = queue.claim(0, 1000)
            t_c, p_c = queue.claim(0, 1000)
            self.assertEqual((p_a, p_b, p_c), (b'A', b'B', b'C'))
            self.assertEqual(len({t_a, t_b, t_c}), 3)

            # Only B is acknowledged: one slot returns immediately.
            self.assertTrue(queue.ack(t_b, 100))
            self.assertFalse(queue.ack(t_b, 100))

            # The old producer can accept exactly one more message, X.
            queue.put(b'X')
            with self.assertRaises(QueueFull):
                queue.put(b'Y')
            self.assertEqual(path.stat().st_size, mapping_before)
            self.assertLessEqual(aux_total(root, {'q'}), AUX_LIMIT)

            # Advance past the deadlines: expired A then C are reclaimed in
            # original enqueue order, each with a fresh token.
            r_a = queue.claim(2000, 1000)
            r_c = queue.claim(2000, 1000)
            self.assertIsNotNone(r_a)
            self.assertIsNotNone(r_c)
            new_t_a, payload_a = r_a
            new_t_c, payload_c = r_c
            self.assertEqual((payload_a, payload_c), (b'A', b'C'))
            self.assertNotIn(new_t_a, (t_a, t_b, t_c))
            self.assertNotIn(new_t_c, (t_a, t_b, t_c))
            self.assertNotEqual(new_t_a, new_t_c)

            # All old tokens now fail: A/C are expired and superseded, B was
            # already completed. No reclaimed task is deleted by these acks.
            self.assertFalse(queue.ack(t_a, 2000))
            self.assertFalse(queue.ack(t_c, 2000))
            self.assertFalse(queue.ack(t_b, 2000))
            # The new generation is still valid at the reclaim instant.
            self.assertTrue(queue.ack(new_t_a, 2000))
            self.assertTrue(queue.ack(new_t_c, 2000))

            # Then the remaining original tasks are claimed in original
            # order; X (enqueued after all of them) comes last.  Each is
            # acknowledged immediately so the 8-lease cap stays clear.
            expected = originals[3:] + [b'X']
            self.assertEqual(len(expected), 18)
            for index, message in enumerate(expected):
                now = 2001 + index
                claimed = queue.claim(now, 1000)
                self.assertIsNotNone(claimed, 'expected %r' % message)
                token, payload = claimed
                self.assertEqual(payload, message,
                                 'claim order diverged at %d' % index)
                self.assertTrue(queue.ack(token, now))
            self.assertIsNone(queue.claim(100000, 1000))

            # The mapping itself never changed length; aux stays bounded and
            # contains only the ledger (no staging leftovers).
            self.assertEqual(path.stat().st_size, mapping_before)
            files = aux_files(root, {'q'})
            self.assertEqual(set(files), {'q.dqlease-state'})
            self.assertLessEqual(sum(files.values()), AUX_LIMIT)
            print('\n[brief] aux files after full scenario:', files)

    def test_eight_outstanding_leases_pause_new_claims_then_resume(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 16, 64)
            queue = Queue(str(path))
            for i in range(10):
                queue.put(b'm%d' % i)
            queue.enable_leases()

            tokens = []
            for i in range(8):
                token, payload = queue.claim(0, 1000)
                self.assertEqual(payload, b'm%d' % i)
                tokens.append(token)
            # Eight unacked (none expired at now=0): a fresh claim pauses.
            self.assertIsNone(queue.claim(0, 1000))

            # Acknowledging one returns quota/lease room: m8 is claimable.
            self.assertTrue(queue.ack(tokens[3], 10))
            token8, payload8 = queue.claim(10, 1000)
            self.assertEqual(payload8, b'm8')
            # Eight generations outstanding again (m0,m1,m2,m4,m5,m6,m7,m8).
            self.assertIsNone(queue.claim(10, 1000))

            # Advancing time reclaims the expired eight in original order
            # despite the saturation; acking each new generation drains them.
            reclaim_order = [b'm0', b'm1', b'm2', b'm4', b'm5', b'm6',
                              b'm7', b'm8']
            for expected in reclaim_order:
                token, payload = queue.claim(2000, 1000)
                self.assertEqual(payload, expected)
                self.assertTrue(queue.ack(token, 2000))

            # The last waiting task m9 is now claimable, then the queue drains.
            token9, payload9 = queue.claim(2000, 1000)
            self.assertEqual(payload9, b'm9')
            self.assertTrue(queue.ack(token9, 2000))
            self.assertIsNone(queue.claim(2000, 1000))

            # The old tokens from the first batch are all dead.
            for old in tokens:
                self.assertFalse(queue.ack(old, 2000))

    def test_identical_payloads_and_empty_messages_are_independent(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 4, 32)
            queue = Queue(str(path))
            queue.put(b'dup')
            queue.put(b'')
            queue.put(b'dup')
            queue.enable_leases()

            t1, p1 = queue.claim(0, 100)
            t2, p2 = queue.claim(0, 100)
            t3, p3 = queue.claim(0, 100)
            self.assertEqual(p1, b'dup')
            self.assertEqual(p2, b'')          # empty is a real task
            self.assertEqual(p3, b'dup')       # same bytes, distinct task
            self.assertEqual(len({t1, t2, t3}), 3)
            self.assertIsNotNone(t2)

            # Acking the empty task frees exactly one slot: two active tasks
            # (the identical pair) remain, so exactly two more puts fit.
            self.assertTrue(queue.ack(t2, 10))
            queue.put(b'n1')
            queue.put(b'n2')
            with self.assertRaises(QueueFull):
                queue.put(b'n3')
            # The two identical tasks complete independently.
            self.assertTrue(queue.ack(t1, 10))
            self.assertTrue(queue.ack(t3, 10))
            drained = []
            while True:
                claimed = queue.claim(10, 1000)
                if claimed is None:
                    break
                token, payload = claimed
                drained.append(payload)
                self.assertTrue(queue.ack(token, 10))
            self.assertEqual(drained, [b'n1', b'n2'])

    def test_corrupt_body_raises_corruptqueue_and_keeps_claim_state(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 3, 32)
            queue = Queue(str(path))
            queue.put(b'good')
            queue.put(b'bad')
            queue.put(b'ok3')
            queue.enable_leases()

            token, payload = queue.claim(0, 100)
            self.assertEqual(payload, b'good')
            self.assertTrue(queue.ack(token, 0))

            # Corrupt the checksum of the second slot (seq 1, physical slot 1).
            with path.open('r+b') as stream:
                stream.seek(sq.HEADER.size + (sq.SLOT.size + 32)
                            + sq.SLOT.size)
                stream.write(b'X')
            with self.assertRaises(CorruptQueue):
                queue.claim(0, 100)
            # No claim decision was published: the bad task stays waiting and
            # no prepared intent lingers.
            state = sq._load_lease_state(str(path))
            bad = next(task for task in state['tasks'] if task['seq'] == 1)
            self.assertEqual(bad['st'], sq.LEASE_WAITING)
            self.assertIsNone(bad['tk'])
            self.assertIsNone(state['pending_claim'])
            with self.assertRaises(CorruptQueue):
                queue.claim(0, 100)

            # Repair the byte; the same task is then claimed and completed.
            with path.open('r+b') as stream:
                stream.seek(sq.HEADER.size + (sq.SLOT.size + 32)
                            + sq.SLOT.size)
                stream.write(b'b')
            token, payload = queue.claim(0, 100)
            self.assertEqual(payload, b'bad')
            self.assertTrue(queue.ack(token, 0))
            token, payload = queue.claim(0, 100)
            self.assertEqual(payload, b'ok3')
            self.assertTrue(queue.ack(token, 0))
            self.assertIsNone(queue.claim(0, 100))

    def test_argument_validation_and_not_enabled(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 4, 64)
            queue = Queue(str(path))
            queue.put(b'm0')
            queue.put(b'm1')

            with self.assertRaises(LeaseError) as caught:
                queue.claim(0, 100)
            self.assertEqual(caught.exception.reason, 'not_enabled')
            with self.assertRaises(LeaseError) as caught:
                queue.ack('tok', 0)
            self.assertEqual(caught.exception.reason, 'not_enabled')

            queue.enable_leases()
            for bad_now in (True, False, -1, 2 ** 53, 1.0, '1', None, [0]):
                with self.subTest(bad_now=bad_now):
                    with self.assertRaises(ValueError):
                        queue.claim(bad_now, 100)
                    with self.assertRaises(ValueError):
                        queue.ack('t', bad_now)
            for bad_ttl in (True, False, 0, 3600001, -1, 1.0, '1', None):
                with self.subTest(bad_ttl=bad_ttl):
                    with self.assertRaises(ValueError):
                        queue.claim(0, bad_ttl)
            with self.assertRaises(ValueError):
                queue.claim(0, 100, checkpoint=42)
            token0, _ = queue.claim(0, 1)
            with self.assertRaises(ValueError):
                queue.ack(token0, 0, checkpoint='not-callable')
            # Boundary now=0 with ttl=1: ack at now=0 is before deadline 1.
            self.assertTrue(queue.ack(token0, 0))

            # Maximum accepted now/ttl.
            token1, payload = queue.claim(2 ** 53 - 1, 3600000)
            self.assertEqual(payload, b'm1')
            self.assertTrue(queue.ack(token1, 2 ** 53 - 1))

            # Deadline boundary is inclusive of expiry: now == deadline False.
            queue.put(b'm2')
            token2, _ = queue.claim(100, 1)
            self.assertFalse(queue.ack(token2, 101))
            new_token, payload = queue.claim(101, 1)
            self.assertEqual(payload, b'm2')
            self.assertNotEqual(new_token, token2)
            self.assertFalse(queue.ack(token2, 101))
            self.assertTrue(queue.ack(new_token, 101))

    def test_checkpoint_exceptions_follow_the_stage(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 4, 64)
            queue = Queue(str(path))
            queue.put(b'm0')
            queue.put(b'm1')
            queue.enable_leases()

            def fail_prepared(stage):
                if stage == 'prepared':
                    raise RuntimeError('prepared boom')

            with self.assertRaisesRegex(RuntimeError, 'prepared boom'):
                queue.claim(0, 100, checkpoint=fail_prepared)
            # The prepared intent is durable; the next entry recovers/rolls it.
            state = sq._load_lease_state(str(path))
            self.assertIsNotNone(state['pending_claim'])
            token, payload = queue.claim(0, 100)
            self.assertEqual(payload, b'm0')
            self.assertTrue(queue.ack(token, 0))

            def fail_published(stage):
                if stage == 'published':
                    raise RuntimeError('published boom')

            with self.assertRaisesRegex(RuntimeError, 'published boom'):
                queue.claim(10, 100, checkpoint=fail_published)
            state = sq._load_lease_state(str(path))
            self.assertIsNone(state['pending_claim'])
            m1 = next(task for task in state['tasks'] if task['seq'] == 1)
            self.assertEqual(m1['st'], sq.LEASED)
            self.assertTrue(m1['tk'])
            # The published lease is retained: nothing else is claimable yet.
            self.assertIsNone(queue.claim(20, 100))
            self.assertTrue(queue.ack(m1['tk'], 20))

            queue.put(b'm2')
            token2, _ = queue.claim(30, 100)

            def fail_ack(stage):
                raise RuntimeError('acknowledged boom')

            with self.assertRaisesRegex(RuntimeError, 'acknowledged boom'):
                queue.ack(token2, 30, checkpoint=fail_ack)
            state = sq._load_lease_state(str(path))
            self.assertNotIn(2, [task['seq'] for task in state['tasks']])
            # The completion decision survived the callback exception and the
            # returned slot accepts a replacement immediately.
            queue.put(b'after-ack')
            self.assertEqual(aux_total(temp, {'q'}),
                             os.path.getsize(sq._lease_state_path(str(path))))

    def test_threaded_producer_and_consumer(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'q'
            Queue.create(str(path), 32, 128)
            queue = Queue(str(path))
            queue.enable_leases()
            count = 150
            produced = [('msg-%04d' % i).encode() for i in range(count)]
            consumed = []
            errors = []
            lock = threading.Lock()

            def producer():
                try:
                    for message in produced:
                        while True:
                            try:
                                queue.put(message)
                                break
                            except QueueFull:
                                import time
                                time.sleep(0.001)
                except Exception as exc:  # reported below
                    errors.append(exc)

            def consumer():
                try:
                    while True:
                        claimed = queue.claim(0, 3600000)
                        if claimed is None:
                            with lock:
                                if len(consumed) >= count:
                                    return
                            import time
                            time.sleep(0.001)
                            continue
                        token, payload = claimed
                        self.assertTrue(queue.ack(token, 0))
                        with lock:
                            consumed.append(payload)
                            if len(consumed) >= count:
                                return
                except Exception as exc:  # reported below
                    errors.append(exc)

            threads = [threading.Thread(target=producer),
                       threading.Thread(target=consumer)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=60)
            self.assertFalse(any(thread.is_alive() for thread in threads))
            self.assertEqual(errors, [])
            self.assertEqual(consumed, produced)
            self.assertIsNone(queue.claim(0, 1000))


class LeaseMutualExclusionTests(unittest.TestCase):
    def test_managed_queue_refuses_enable_with_value_error(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'managed'
            root.mkdir()
            Queue.create(str(root / 'm1'), 4, 64)
            Queue.create(str(root / 'm2'), 4, 64)
            Queue(str(root / 'm1')).put(b'\x01hello')
            dispatcher = Dispatcher.create(str(root), ['m1', 'm2'])
            attached = Queue(str(root / 'm1'))
            with self.assertRaises(ValueError):
                attached.enable_leases()
            self.assertFalse(sq._lease_state_exists(str(root / 'm1')))
            # The dispatcher path is untouched.
            self.assertEqual(
                dispatcher.dispatch([(1, ['m1'], ['m2'])]),
                ((1, 'm2'),))
            self.assertEqual(Queue(str(root / 'm2')).take(),
                             b'\x01\x01\x00\x00\x00\x05hello')

    def test_shrink_and_capture_exclude_leases_and_vice_versa(self):
        with TemporaryDirectory() as temp:
            # A live shrink blocks enable; the shrink itself stays drivable.
            path = Path(temp) / 'qshrink'
            Queue.create(str(path), 6, 64)
            queue = Queue(str(path))
            for message in (b'a', b'b', b'c'):
                queue.put(message)
            queue.begin_shrink(4)
            with self.assertRaises(ShrinkError) as caught:
                queue.enable_leases()
            self.assertEqual(caught.exception.reason, 'active')
            self.assertFalse(sq._lease_state_exists(str(path)))
            while True:
                _moved, ready = queue.shrink_step(1)
                if ready:
                    break
            self.assertTrue(queue.finish_shrink())
            self.assertEqual([queue.take(), queue.take(), queue.take()],
                             [b'a', b'b', b'c'])

            # A live capture blocks enable; closing it lets enable proceed.
            cap_path = Path(temp) / 'qcap'
            Queue.create(str(cap_path), 4, 64)
            cap_queue = Queue(str(cap_path))
            cap_queue.put(b'm')
            self.assertEqual(cap_queue.start_capture('cap', 1), 1)
            with self.assertRaises(CaptureError) as caught:
                cap_queue.enable_leases()
            self.assertEqual(caught.exception.reason, 'active')
            self.assertFalse(sq._lease_state_exists(str(cap_path)))
            cap_queue.close_capture('cap')
            self.assertIsNone(cap_queue.enable_leases())

            # Lease mode then blocks shrink and capture entry points.
            with self.assertRaises(CaptureError) as caught:
                cap_queue.start_capture('cap2', 1)
            self.assertEqual(caught.exception.reason, 'lease_active')
            with self.assertRaises(ShrinkError) as caught:
                cap_queue.begin_shrink(2)
            self.assertEqual(caught.exception.reason, 'lease_active')
            # Lease operations and the ledger remain functional.
            token, payload = cap_queue.claim(0, 100)
            self.assertEqual(payload, b'm')
            self.assertTrue(cap_queue.ack(token, 0))

    def test_dispatcher_create_refuses_a_lease_queue(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'attached'
            root.mkdir()
            Queue.create(str(root / 'q'), 4, 64)
            Queue(str(root / 'q')).put(b'x')
            lease_queue = Queue(str(root / 'q'))
            lease_queue.enable_leases()
            Queue.create(str(root / 'other'), 4, 64)
            with self.assertRaises(ValueError):
                Dispatcher.create(str(root), ['q', 'other'])
            self.assertFalse((root / '.dq' / 'registry.json').exists())
            # The lease queue itself keeps working from the existing object.
            token, payload = lease_queue.claim(0, 100)
            self.assertEqual(payload, b'x')
            self.assertTrue(lease_queue.ack(token, 0))


class LeaseCrashTests(unittest.TestCase):
    def _measure_after(self, root, path, label):
        files = aux_files(root, {'q'})
        total = sum(files.values())
        print('\n[crash:%s] after recovery aux=%d files=%s'
              % (label, total, files))
        self.assertLessEqual(total, AUX_LIMIT)
        # No staging/temp leftovers after recovery.
        self.assertEqual(set(files), {'q.dqlease-state'})
        return files

    def test_exit_at_claim_prepared_rolls_back_and_reclaims(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'work'
            root.mkdir()
            path = root / 'q'
            queue, originals = build_full_lease_queue(path)
            mapping_before = path.stat().st_size

            t_a, _ = queue.claim(0, 1000)
            t_b, _ = queue.claim(0, 1000)
            t_c, _ = queue.claim(0, 1000)
            self.assertTrue(queue.ack(t_b, 100))
            queue.put(b'X')

            prefix = Path(temp) / 'rep-prep'
            proc = run_driver(path, 'claim-prepared', prefix, (500, 1000))
            self.assertEqual(proc.returncode, 28,
                             proc.stderr.decode('utf-8', 'replace'))
            report = read_report(prefix, 'prepared')
            print('\n[crash:claim-prepared] mid-exit aux=%d files=%s '
                  'mapping=%d' % (report['aux_total'], report['files'],
                                  report['mapping_size']))
            self.assertEqual(report['mapping_size'], mapping_before)
            self.assertLessEqual(report['aux_total'], AUX_LIMIT)
            self.assertEqual(set(report['files']), {'q.dqlease-state'})
            pending = report['ledger']['pending_claim']
            self.assertIsNotNone(pending)
            self.assertEqual(pending['seq'], 3)  # oldest waiting: orig-00
            pending_token = pending['token']

            # The pre-existing Queue object continues: recovery rolls the
            # prepared claim back and orig-00 is claimable with a new token.
            token, payload = queue.claim(500, 1000)
            self.assertEqual(payload, originals[3])
            self.assertNotEqual(token, pending_token)
            self.assertTrue(queue.ack(token, 500))
            self._measure_after(root, path, 'claim-prepared')

            # A brand-new process continues from the settled ledger too.
            code = (
                'import sys; from shared_queue import Queue; '
                'q = Queue(sys.argv[1]); '
                't, p = q.claim(600, 1000); '
                'print(p); print(q.ack(t, 600))')
            child = subprocess.run(
                [sys.executable, '-B', '-c', code, str(path)],
                capture_output=True, text=True, timeout=30, cwd=str(PROJECT))
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertIn(originals[4].decode(), child.stdout)
            self.assertIn('True', child.stdout)

    def test_exit_at_claim_published_keeps_lease_until_expiry(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'work'
            root.mkdir()
            path = root / 'q'
            queue, originals = build_full_lease_queue(path)
            mapping_before = path.stat().st_size

            t_a, _ = queue.claim(0, 1000)
            t_b, _ = queue.claim(0, 1000)
            t_c, _ = queue.claim(0, 1000)
            self.assertTrue(queue.ack(t_b, 100))

            prefix = Path(temp) / 'rep-pub'
            proc = run_driver(path, 'claim-published', prefix, (600, 1000))
            self.assertEqual(proc.returncode, 29,
                             proc.stderr.decode('utf-8', 'replace'))
            report = read_report(prefix, 'published')
            print('\n[crash:claim-published] mid-exit aux=%d files=%s '
                  'mapping=%d' % (report['aux_total'], report['files'],
                                  report['mapping_size']))
            self.assertEqual(report['mapping_size'], mapping_before)
            self.assertLessEqual(report['aux_total'], AUX_LIMIT)
            self.assertEqual(set(report['files']), {'q.dqlease-state'})
            ledger = report['ledger']
            self.assertIsNone(ledger['pending_claim'])
            o0 = next(task for task in ledger['tasks'] if task['seq'] == 3)
            self.assertEqual(o0['st'], sq.LEASED)
            self.assertEqual(o0['dl'], 1600)
            child_token_o0 = o0['tk']

            # Existing object: the published O0 lease was retained, so at
            # now=700 (nothing expired yet) the next claim is orig-01.
            token_o1, payload_o1 = queue.claim(700, 1000)
            self.assertEqual(payload_o1, originals[4])
            # The crashed child's O0 token is still current and valid.
            self.assertTrue(queue.ack(child_token_o0, 700))

            # After expiry the reclaim order is A, C, orig-01 (B was acked
            # before the crash phase; O0 was just acknowledged).
            r_a = queue.claim(2000, 1000)
            self.assertEqual(r_a[1], b'A')
            self.assertFalse(queue.ack(t_a, 2000))
            r_c = queue.claim(2000, 1000)
            self.assertEqual(r_c[1], b'C')
            self.assertFalse(queue.ack(t_c, 2000))
            r_o1 = queue.claim(2000, 1000)
            self.assertEqual(r_o1[1], originals[4])
            self.assertFalse(queue.ack(token_o1, 2000))
            # The child's O0 completion happened before expiry: token dead.
            self.assertFalse(queue.ack(child_token_o0, 2000))
            self._measure_after(root, path, 'claim-published')

    def test_exit_at_acknowledged_allows_exactly_one_refill(self):
        with TemporaryDirectory() as temp:
            root = Path(temp) / 'work'
            root.mkdir()
            path = root / 'q'
            queue, originals = build_full_lease_queue(path)
            mapping_before = path.stat().st_size

            t_a, payload_a = queue.claim(0, 1000)
            self.assertEqual(payload_a, b'A')
            t_b, payload_b = queue.claim(0, 1000)
            self.assertEqual(payload_b, b'B')

            prefix = Path(temp) / 'rep-ack'
            proc = run_driver(path, 'ack', prefix, (t_a, 100))
            self.assertEqual(proc.returncode, 30,
                             proc.stderr.decode('utf-8', 'replace'))
            report = read_report(prefix, 'acknowledged')
            print('\n[crash:ack] mid-exit aux=%d files=%s mapping=%d'
                  % (report['aux_total'], report['files'],
                     report['mapping_size']))
            self.assertEqual(report['mapping_size'], mapping_before)
            self.assertLessEqual(report['aux_total'], AUX_LIMIT)
            self.assertEqual(set(report['files']), {'q.dqlease-state'})
            seqs = [task['seq'] for task in report['ledger']['tasks']]
            self.assertNotIn(0, seqs)   # A's completion is durable
            self.assertIn(1, seqs)      # B's lease survives

            # The lost ack return is safely replayable as False.
            self.assertFalse(queue.ack(t_a, 200))
            # Exactly one slot was returned: one refill succeeds, the next
            # is QueueFull -- no double release.
            queue.put(b'Z')
            with self.assertRaises(QueueFull):
                queue.put(b'Z2')
            state = sq._load_lease_state(str(path))
            z_task = state['tasks'][-1]
            self.assertEqual(z_task['seq'], state['seq'] - 1)
            self.assertEqual(z_task['slot'], 2)  # A's original physical slot
            self._measure_after(root, path, 'acknowledged')

            # A fresh process continues and claims the next waiting task C.
            code = (
                'import sys; from shared_queue import Queue; '
                'q = Queue(sys.argv[1]); '
                't, p = q.claim(300, 1000); '
                'print(p); print(q.ack(t, 300))')
            child = subprocess.run(
                [sys.executable, '-B', '-c', code, str(path)],
                capture_output=True, text=True, timeout=30, cwd=str(PROJECT))
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertIn("b'C'", child.stdout)
            self.assertIn('True', child.stdout)


if __name__ == '__main__':
    unittest.main(verbosity=2)
