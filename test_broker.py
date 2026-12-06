"""Acceptance tests for the Unix-socket lease-queue broker.

Covers the brief's scenarios: eight stalled workers each holding half of
a 65536-byte task while another connection is served from a second
source; capacity and ack shared with direct Python callers; restart
along the same path releasing unaccepted offers while live tokens stay
confirmable; an expired ticket losing to a refilled slot with the same
body; a producer exiting for real at the 'enqueued' checkpoint still
waking a waiter exactly once; and an expired lease waking a waiter with
no new put at all.
"""
import fcntl
import json
import mmap
import os
import socket
import struct
import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import queue_broker
import shared_queue as sq
from shared_queue import CorruptQueue, Queue, QueueFull

PROJECT = Path(__file__).resolve().parent
DRIVER = PROJECT / 'broker_driver.py'


def now_ms():
    return int(time.monotonic() * 1000)


def cpu_seconds(pid):
    """User+system CPU of a process from /proc, in seconds."""
    with open('/proc/%d/stat' % pid) as stream:
        data = stream.read()
    rest = data[data.rindex(')') + 1:].split()
    ticks = os.sysconf('SC_CLK_TCK')
    return (int(rest[11]) + int(rest[12])) / ticks


class Conn:
    """Test-side socket worker speaking the broker control protocol."""

    def __init__(self, path, timeout=10.0):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(timeout)
        self.sock.connect(path)
        self.buf = b''

    def send(self, message):
        data = json.dumps(message).encode('utf-8')
        self.sock.sendall(struct.pack('!I', len(data)) + data)

    def send_raw(self, data):
        self.sock.sendall(data)

    def _need(self, count):
        while len(self.buf) < count:
            try:
                chunk = self.sock.recv(65536)
            except (socket.timeout, TimeoutError):
                raise
            except OSError as exc:
                raise EOFError('broker connection lost: %r' % exc)
            if not chunk:
                raise EOFError('broker closed the connection')
            self.buf += chunk

    def read_exact(self, count):
        self._need(count)
        out, self.buf = self.buf[:count], self.buf[count:]
        return out

    def read_frame(self):
        (length,) = struct.unpack('!I', self.read_exact(4))
        return json.loads(self.read_exact(length).decode('utf-8'))

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


class BrokerTestCase(unittest.TestCase):
    def setUp(self):
        self.td = TemporaryDirectory()
        self.addCleanup(self.td.cleanup)
        self.root = Path(self.td.name)
        self.brokers = []
        self.conns = []
        self.addCleanup(self._stop_all)

    def _stop_all(self):
        for conn in self.conns:
            conn.close()
        for proc in self.brokers:
            if proc.poll() is None:
                proc.kill()
            proc.wait()

    def make_queue(self, name, capacity, max_payload, bodies=()):
        path = self.root / name
        Queue.create(str(path), capacity, max_payload)
        queue = Queue(str(path))
        queue.enable_leases()
        for body in bodies:
            queue.put(body)
        return str(path)

    def start_broker(self, sources, send_buffer=4096, sock_name='broker.sock'):
        sock_path = str(self.root / sock_name)
        proc = subprocess.Popen(
            [sys.executable, '-B', str(DRIVER), 'serve', sock_path,
             json.dumps(sources), str(send_buffer)],
            cwd=str(PROJECT), stdout=subprocess.PIPE,
            stderr=subprocess.PIPE)
        self.brokers.append(proc)
        deadline = time.monotonic() + 10
        while True:
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                probe.connect(sock_path)
            except OSError:
                probe.close()
                if proc.poll() is not None:
                    raise RuntimeError(
                        'broker exited early: %r' % proc.stderr.read())
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.02)
            else:
                probe.close()
                return sock_path, proc

    def connect(self, sock_path, rcvbuf=None):
        conn = Conn(sock_path)
        if rcvbuf is not None:
            conn.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        self.conns.append(conn)
        return conn

    def offer(self, conn, names, ttl=60000):
        conn.send(['GET', names, ttl])
        frame = conn.read_frame()
        assert frame[0] == 'OFFER', frame
        return frame


class TestAcceptance(BrokerTestCase):
    def test_stalled_workers_never_block_others_and_share_capacity(self):
        # Eight connections each read only half of a 65536-byte task with
        # the send buffer limited; the broker must keep serving everyone
        # else without buffering the bodies in user space.
        bodies = [bytes([i]) * 65536 for i in range(8)]
        qa = self.make_queue('a', 10, 65536, bodies)
        body_b = b'B' * 65536
        qb = self.make_queue('b', 1, 65536, [body_b])
        sock_path, _proc = self.start_broker({'a': qa, 'b': qb},
                                             send_buffer=4096)
        stalled = []
        for index in range(8):
            conn = self.connect(sock_path, rcvbuf=4096)
            frame = self.offer(conn, ['a'])
            self.assertEqual(frame[2], 'a')
            self.assertEqual(frame[3], 65536)
            self.assertEqual(conn.read_exact(32768), bodies[index][:32768])
            stalled.append(conn)
        # Another connection receives a full task from the other source.
        ninth = self.connect(sock_path)
        frame = self.offer(ninth, ['b'])
        self.assertEqual(frame[2], 'b')
        self.assertEqual(frame[3], 65536)
        self.assertEqual(ninth.read_exact(65536), body_b)
        ninth.send(['ACCEPT', frame[1]])
        reply = ninth.read_frame()
        self.assertEqual(reply[0], 'ACTIVE')
        token = reply[1]
        # The accepted lease still occupies the queue's capacity.
        with self.assertRaises(QueueFull):
            Queue(qb).put(b'overflow')
        # Any connection may ack; only then can the producer refill.
        acker = self.connect(sock_path)
        acker.send(['ACK', 'b', token])
        self.assertEqual(acker.read_frame(), ['DONE', True])
        Queue(qb).put(b'refilled')
        # Stopping the slow connections releases their unaccepted tasks;
        # a Python worker picks them up in the original order.
        for conn in stalled:
            conn.close()
        queue = Queue(qa)
        now = now_ms()
        for expected in bodies:
            got = queue.claim(now, 60000)
            self.assertIsNotNone(got)
            self.assertEqual(got[1], expected)

    def test_restart_releases_offers_and_keeps_leases(self):
        qa = self.make_queue('a', 4, 4096, [b'task-1', b'task-2'])
        sock_path, proc = self.start_broker({'a': qa})
        first = self.connect(sock_path)
        frame1 = self.offer(first, ['a'])
        self.assertEqual(first.read_exact(frame1[3]), b'task-1')
        second = self.connect(sock_path)
        frame2 = self.offer(second, ['a'])
        self.assertEqual(second.read_exact(frame2[3]), b'task-2')
        second.send(['ACCEPT', frame2[1]])
        active = second.read_frame()
        self.assertEqual(active[0], 'ACTIVE')
        token2 = active[1]
        # Kill the service and restart it along the same path.
        proc.kill()
        proc.wait()
        sock_path2, _proc2 = self.start_broker({'a': qa})
        self.assertEqual(sock_path, sock_path2)
        queue = Queue(qa)
        now = now_ms()
        # The unaccepted task is claimable by a Python worker, in order.
        token1, body1 = queue.claim(now, 60000)
        self.assertEqual(body1, b'task-1')
        # The lease minted before the restart is still confirmable.
        self.assertTrue(queue.ack(token2, now))
        self.assertTrue(queue.ack(token1, now))
        self.assertIsNone(queue.claim(now, 60000))

    def test_expired_ticket_cannot_claim_refilled_slot(self):
        body = b'X' * 1000
        qa = self.make_queue('a', 1, 4096, [body])
        sock_path, _proc = self.start_broker({'a': qa})
        conn = self.connect(sock_path)
        frame = self.offer(conn, ['a'])
        self.assertEqual(frame[3], len(body))
        self.assertEqual(conn.read_exact(len(body)), body)
        ticket = frame[1]
        # Let the five-second accept deadline pass; the body was fully
        # sent, so the connection itself stays open.
        time.sleep(5.4)
        # A Python worker claims and completes the original task, and the
        # freed slot is refilled with an identical body.
        queue = Queue(qa)
        now = now_ms()
        token1, got = queue.claim(now, 60000)
        self.assertEqual(got, body)
        self.assertTrue(queue.ack(token1, now))
        queue.put(body)
        # The expired ticket must not claim the new task.
        conn.send(['ACCEPT', ticket])
        self.assertEqual(conn.read_frame(), ['STALE'])
        # The same connection may still claim it with a fresh ticket.
        frame2 = self.offer(conn, ['a'])
        self.assertEqual(conn.read_exact(frame2[3]), body)
        conn.send(['ACCEPT', frame2[1]])
        self.assertEqual(conn.read_frame()[0], 'ACTIVE')

    def test_waiter_served_by_producer_exiting_at_enqueued(self):
        qa = self.make_queue('a', 2, 4096)
        sock_path, _proc = self.start_broker({'a': qa})
        conn = self.connect(sock_path)
        conn.send(['GET', ['a'], 60000])
        self.assertEqual(conn.read_frame(), ['WAIT'])
        payload = b'work' * 1000
        payload_file = self.root / 'payload.bin'
        payload_file.write_bytes(payload)
        child = subprocess.Popen(
            [sys.executable, '-B', str(DRIVER), 'put-exit', qa,
             str(payload_file), '41'],
            cwd=str(PROJECT))
        child.wait(timeout=10)
        self.assertEqual(child.returncode, 41)
        # The producer died inside the checkpoint, yet the waiter gets
        # exactly one valid delivery of its task.
        frame = conn.read_frame()
        self.assertEqual(frame[0], 'OFFER')
        self.assertEqual(frame[2], 'a')
        self.assertEqual(frame[3], len(payload))
        self.assertEqual(conn.read_exact(len(payload)), payload)
        conn.send(['ACCEPT', frame[1]])
        self.assertEqual(conn.read_frame()[0], 'ACTIVE')
        conn.send(['GET', ['a'], 60000])
        self.assertEqual(conn.read_frame(), ['WAIT'])

    def test_expired_lease_wakes_waiter_without_new_put(self):
        qa = self.make_queue('a', 1, 4096, [b'leased-task'])
        queue = Queue(qa)
        token_old, _ = queue.claim(now_ms(), 1000)
        sock_path, _proc = self.start_broker({'a': qa})
        conn = self.connect(sock_path)
        conn.send(['GET', ['a'], 60000])
        self.assertEqual(conn.read_frame(), ['WAIT'])
        # No put happens; the lease simply reaches its deadline.
        time.sleep(1.4)
        frame = conn.read_frame()
        self.assertEqual(frame[0], 'OFFER')
        self.assertEqual(conn.read_exact(frame[3]), b'leased-task')
        conn.send(['ACCEPT', frame[1]])
        reply = conn.read_frame()
        self.assertEqual(reply[0], 'ACTIVE')
        self.assertFalse(queue.ack(token_old, now_ms()))
        conn.send(['ACK', 'a', reply[1]])
        self.assertEqual(conn.read_frame(), ['DONE', True])


class TestProtocol(BrokerTestCase):
    def test_frame_may_arrive_in_pieces(self):
        qa = self.make_queue('a', 1, 4096, [b'piecemeal'])
        sock_path, _proc = self.start_broker({'a': qa})
        conn = self.connect(sock_path)
        data = json.dumps(['GET', ['a'], 60000]).encode('utf-8')
        frame = struct.pack('!I', len(data)) + data
        conn.send_raw(frame[:5])
        time.sleep(0.2)
        conn.send_raw(frame[5:])
        reply = conn.read_frame()
        self.assertEqual(reply[0], 'OFFER')
        self.assertEqual(conn.read_exact(reply[3]), b'piecemeal')

    def test_protocol_violations_close_only_their_connection(self):
        qa = self.make_queue('a', 2, 4096, [b'ok'])
        sock_path, _proc = self.start_broker({'a': qa})
        # A control frame over 4096 bytes.
        bad = self.connect(sock_path)
        bad.send_raw(struct.pack('!I', 5000) + b' ' * 5000)
        with self.assertRaises(EOFError):
            bad.read_frame()
        # Not JSON.
        bad = self.connect(sock_path)
        bad.send_raw(struct.pack('!I', 5) + b'#####')
        with self.assertRaises(EOFError):
            bad.read_frame()
        # Unknown verb.
        bad = self.connect(sock_path)
        bad.send(['FROBNICATE'])
        with self.assertRaises(EOFError):
            bad.read_frame()
        # Unknown source name.
        bad = self.connect(sock_path)
        bad.send(['GET', ['nope'], 1000])
        with self.assertRaises(EOFError):
            bad.read_frame()
        # ttl out of the lease range.
        bad = self.connect(sock_path)
        bad.send(['GET', ['a'], 0])
        with self.assertRaises(EOFError):
            bad.read_frame()
        # Everyone else is unaffected.
        good = self.connect(sock_path)
        frame = self.offer(good, ['a'])
        self.assertEqual(good.read_exact(frame[3]), b'ok')

    def test_zero_length_body(self):
        qa = self.make_queue('a', 1, 4096, [b''])
        sock_path, _proc = self.start_broker({'a': qa})
        conn = self.connect(sock_path)
        frame = self.offer(conn, ['a'])
        self.assertEqual(frame[3], 0)
        conn.send(['ACCEPT', frame[1]])
        reply = conn.read_frame()
        self.assertEqual(reply[0], 'ACTIVE')
        conn.send(['ACK', 'a', reply[1]])
        self.assertEqual(conn.read_frame(), ['DONE', True])

    def test_corrupt_candidate_is_not_claimed_or_bypassed(self):
        qa = self.make_queue('a', 2, 4096, [b'good-task'])
        qb = self.make_queue('b', 2, 4096, [b'from-b'])
        # Flip one payload byte of the only task in a (slot 0) under the lock.
        with open(qa, 'r+b') as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            mapped = mmap.mmap(stream.fileno(),
                               os.fstat(stream.fileno()).st_size)
            mapped[sq.HEADER.size + sq.SLOT.size] ^= 0xFF
            mapped.flush()
            mapped.close()
        sock_path, _proc = self.start_broker({'a': qa, 'b': qb})
        conn = self.connect(sock_path)
        conn.send(['GET', ['a'], 60000])
        self.assertEqual(conn.read_frame(), ['CORRUPT'])
        # The first source with a candidate decides: the corrupt head of a
        # blocks the request even though b could serve one.
        conn.send(['GET', ['a', 'b'], 60000])
        self.assertEqual(conn.read_frame(), ['CORRUPT'])
        # Listed the other way around, b serves its task normally.
        other = self.connect(sock_path)
        frame = self.offer(other, ['b', 'a'])
        self.assertEqual(other.read_exact(frame[3]), b'from-b')
        # The corrupt task was neither claimed nor bypassed: a Python claim
        # hits the same wall and the ledger is unchanged.
        with self.assertRaises(CorruptQueue):
            Queue(qa).claim(now_ms(), 60000)

    def test_get_follows_the_listed_source_order(self):
        qa = self.make_queue('a', 2, 4096, [b'from-a'])
        qb = self.make_queue('b', 2, 4096, [b'from-b'])
        sock_path, _proc = self.start_broker({'a': qa, 'b': qb})
        first = self.connect(sock_path)
        frame = self.offer(first, ['b', 'a'])
        self.assertEqual(frame[2], 'b')
        self.assertEqual(first.read_exact(frame[3]), b'from-b')
        second = self.connect(sock_path)
        frame2 = self.offer(second, ['a', 'b'])
        self.assertEqual(frame2[2], 'a')
        self.assertEqual(second.read_exact(frame2[3]), b'from-a')

    def test_at_most_32_parallel_connections(self):
        qa = self.make_queue('a', 1, 4096)
        sock_path, _proc = self.start_broker({'a': qa})
        held = [self.connect(sock_path) for _ in range(32)]
        for conn in held:
            conn.send(['GET', ['a'], 60000])
        for conn in held:
            self.assertEqual(conn.read_frame(), ['WAIT'])
        extra = self.connect(sock_path)
        extra.sock.settimeout(0.6)
        extra.send(['GET', ['a'], 60000])
        with self.assertRaises((socket.timeout, TimeoutError)):
            extra.read_frame()
        held[0].close()
        self.conns.remove(held[0])
        extra.sock.settimeout(10)
        self.assertEqual(extra.read_frame(), ['WAIT'])


class TestSharing(BrokerTestCase):
    def test_socket_and_python_workers_share_claim_order(self):
        qa = self.make_queue('a', 4, 4096, [b't1', b't2', b't3'])
        sock_path, _proc = self.start_broker({'a': qa})
        first = self.connect(sock_path)
        frame = self.offer(first, ['a'])
        self.assertEqual(first.read_exact(frame[3]), b't1')
        first.send(['ACCEPT', frame[1]])
        self.assertEqual(first.read_frame()[0], 'ACTIVE')
        queue = Queue(qa)
        self.assertEqual(queue.claim(now_ms(), 60000)[1], b't2')
        second = self.connect(sock_path)
        frame2 = self.offer(second, ['a'])
        self.assertEqual(second.read_exact(frame2[3]), b't3')
        # A Python worker may claim the offered task in parallel; the
        # socket accept for that exact task state then goes stale.
        self.assertEqual(queue.claim(now_ms(), 60000)[1], b't3')
        second.send(['ACCEPT', frame2[1]])
        self.assertEqual(second.read_frame(), ['STALE'])
        self.assertIsNone(queue.claim(now_ms(), 60000))

    def test_ack_semantics_match_the_python_api(self):
        qa = self.make_queue('a', 2, 4096, [b'task'])
        sock_path, _proc = self.start_broker({'a': qa})
        conn = self.connect(sock_path)
        conn.send(['ACK', 'a', 'no-such-token'])
        self.assertEqual(conn.read_frame(), ['DONE', False])
        conn.send(['ACK', 'unknown-source', 'x'])
        self.assertEqual(conn.read_frame(), ['DONE', False])
        frame = self.offer(conn, ['a'])
        conn.read_exact(frame[3])
        conn.send(['ACCEPT', frame[1]])
        token = conn.read_frame()[1]
        # A Python worker acks the socket-claimed lease.
        self.assertTrue(Queue(qa).ack(token, now_ms()))
        # A repeated ack through the broker misses the ledger.
        conn.send(['ACK', 'a', token])
        self.assertEqual(conn.read_frame(), ['DONE', False])

    def test_expired_lease_ack_is_false(self):
        qa = self.make_queue('a', 1, 4096, [b'task'])
        sock_path, _proc = self.start_broker({'a': qa})
        conn = self.connect(sock_path)
        frame = self.offer(conn, ['a'], ttl=800)
        conn.read_exact(frame[3])
        conn.send(['ACCEPT', frame[1]])
        token = conn.read_frame()[1]
        time.sleep(1.0)
        conn.send(['ACK', 'a', token])
        self.assertEqual(conn.read_frame(), ['DONE', False])

    def test_direct_ack_unblocks_waiter(self):
        bodies = [b'task-%d' % index for index in range(9)]
        qa = self.make_queue('a', 20, 4096, bodies)
        queue = Queue(qa)
        now = now_ms()
        tokens = [queue.claim(now, 60000)[0] for _ in range(8)]
        sock_path, _proc = self.start_broker({'a': qa})
        conn = self.connect(sock_path)
        conn.send(['GET', ['a'], 60000])
        self.assertEqual(conn.read_frame(), ['WAIT'])
        # A direct ack releases the lease cap with no new put involved.
        self.assertTrue(queue.ack(tokens[0], now))
        frame = conn.read_frame()
        self.assertEqual(frame[0], 'OFFER')
        self.assertEqual(conn.read_exact(frame[3]), b'task-8')
        conn.send(['ACCEPT', frame[1]])
        self.assertEqual(conn.read_frame()[0], 'ACTIVE')

    def test_lease_cap_is_enforced_at_accept(self):
        bodies = [b't%d' % index for index in range(9)]
        qa = self.make_queue('a', 20, 4096, bodies)
        sock_path, _proc = self.start_broker({'a': qa})
        conns = [self.connect(sock_path) for _ in range(9)]
        frames = [self.offer(conn, ['a']) for conn in conns]
        for index, conn in enumerate(conns):
            self.assertEqual(conn.read_exact(frames[index][3]), bodies[index])
        # Offers do not occupy leases, so all nine were proposed; the first
        # eight accepts fill the lease cap...
        tokens = []
        for index in range(8):
            conns[index].send(['ACCEPT', frames[index][1]])
            reply = conns[index].read_frame()
            self.assertEqual(reply[0], 'ACTIVE')
            tokens.append(reply[1])
        # ...and the ninth accept loses the race for the last lease slot.
        conns[8].send(['ACCEPT', frames[8][1]])
        self.assertEqual(conns[8].read_frame(), ['STALE'])
        # A fresh GET waits until an ack frees a slot, then delivers.
        conns[8].send(['GET', ['a'], 60000])
        self.assertEqual(conns[8].read_frame(), ['WAIT'])
        conns[0].send(['ACK', 'a', tokens[0]])
        self.assertEqual(conns[0].read_frame(), ['DONE', True])
        frame = conns[8].read_frame()
        self.assertEqual(frame[0], 'OFFER')
        self.assertEqual(conns[8].read_exact(frame[3]), bodies[8])

    def test_released_offer_is_redelivered(self):
        qa = self.make_queue('a', 2, 4096, [b'only-task'])
        sock_path, _proc = self.start_broker({'a': qa})
        first = self.connect(sock_path)
        frame1 = self.offer(first, ['a'])
        self.assertEqual(first.read_exact(frame1[3]), b'only-task')
        second = self.connect(sock_path)
        second.send(['GET', ['a'], 60000])
        self.assertEqual(second.read_frame(), ['WAIT'])
        first.close()
        self.conns.remove(first)
        # The released offer is pushed to the waiting connection.
        frame2 = second.read_frame()
        self.assertEqual(frame2[0], 'OFFER')
        self.assertEqual(second.read_exact(frame2[3]), b'only-task')
        second.send(['ACCEPT', frame2[1]])
        self.assertEqual(second.read_frame()[0], 'ACTIVE')

    def test_get_may_replace_an_unanswered_request(self):
        qa = self.make_queue('a', 2, 4096)
        qb = self.make_queue('b', 2, 4096, [b'task-b'])
        sock_path, _proc = self.start_broker({'a': qa, 'b': qb})
        conn = self.connect(sock_path)
        # A waiting request may be replaced by a fresh GET at any time.
        conn.send(['GET', ['a'], 60000])
        self.assertEqual(conn.read_frame(), ['WAIT'])
        conn.send(['GET', ['b'], 60000])
        frame = conn.read_frame()
        self.assertEqual(frame[0], 'OFFER')
        self.assertEqual(frame[2], 'b')
        self.assertEqual(conn.read_exact(frame[3]), b'task-b')
        conn.send(['ACCEPT', frame[1]])
        self.assertEqual(conn.read_frame()[0], 'ACTIVE')

    def test_get_crossing_an_offer_releases_it(self):
        qa = self.make_queue('a', 2, 4096, [b'task-a'])
        qb = self.make_queue('b', 2, 4096, [b'task-b'])
        sock_path, _proc = self.start_broker({'a': qa, 'b': qb})
        conn = self.connect(sock_path)
        frame = self.offer(conn, ['a'])
        self.assertEqual(conn.read_exact(frame[3]), b'task-a')
        ticket_a = frame[1]
        # A fresh GET abandons the held offer and is answered in order.
        conn.send(['GET', ['b'], 60000])
        frame2 = conn.read_frame()
        self.assertEqual(frame2[0], 'OFFER')
        self.assertEqual(conn.read_exact(frame2[3]), b'task-b')
        conn.send(['ACCEPT', ticket_a])
        self.assertEqual(conn.read_frame(), ['STALE'])
        # The abandoned task was never leased and is claimable again.
        self.assertEqual(Queue(qa).claim(now_ms(), 60000)[1], b'task-a')

    def test_plain_put_wakes_waiter(self):
        qa = self.make_queue('a', 2, 4096)
        sock_path, _proc = self.start_broker({'a': qa})
        conn = self.connect(sock_path)
        conn.send(['GET', ['a'], 60000])
        self.assertEqual(conn.read_frame(), ['WAIT'])
        Queue(qa).put(b'late-task')
        frame = conn.read_frame()
        self.assertEqual(frame[0], 'OFFER')
        self.assertEqual(conn.read_exact(frame[3]), b'late-task')


class TestResources(BrokerTestCase):
    def test_spilled_body_files_stay_within_budget(self):
        bodies = [bytes([index]) * 65536 for index in range(8)]
        qa = self.make_queue('a', 10, 65536, bodies)
        sock_path, proc = self.start_broker({'a': qa}, send_buffer=4096)
        stalled = []
        for _index in range(8):
            conn = self.connect(sock_path, rcvbuf=4096)
            frame = self.offer(conn, ['a'])
            self.assertEqual(frame[3], 65536)
            conn.read_exact(32768)
            stalled.append(conn)
        spool = sock_path + '.dqbroker'
        time.sleep(0.5)

        def spool_total():
            if not os.path.isdir(spool):
                return 0
            return sum(os.path.getsize(os.path.join(spool, name))
                       for name in os.listdir(spool))

        # Eight in-flight 64 KiB bodies: 512 KiB, well under 2 MiB.
        self.assertEqual(spool_total(), 8 * 65536)
        proc.kill()
        proc.wait()
        # Exit leftovers are counted too and stay within the same budget.
        self.assertLessEqual(spool_total(), 2 * 1024 * 1024)

    def test_idle_broker_sleeps_on_events_not_polling(self):
        qa = self.make_queue('a', 1, 4096)
        sock_path, proc = self.start_broker({'a': qa})
        conn = self.connect(sock_path)
        conn.send(['GET', ['a'], 60000])
        self.assertEqual(conn.read_frame(), ['WAIT'])
        time.sleep(0.5)
        before = cpu_seconds(proc.pid)
        time.sleep(1.5)
        # Idle means sleeping in poll() on real events, never scanning the
        # queues on a timer: no measurable CPU may be burned.
        self.assertLess(cpu_seconds(proc.pid) - before, 0.2)

    def test_serve_validates_arguments(self):
        qa = self.make_queue('a', 1, 4096)
        sock = str(self.root / 's.sock')
        with self.assertRaises(ValueError):
            queue_broker.serve(sock, {})
        with self.assertRaises(ValueError):
            queue_broker.serve(sock, {'a': qa}, send_buffer=0)
        with self.assertRaises(ValueError):
            queue_broker.serve(sock, {'a': qa, 'b': qa})
        with self.assertRaises(FileNotFoundError):
            queue_broker.serve(sock, {'a': str(self.root / 'missing')})
        plain = self.root / 'plain'
        Queue.create(str(plain), 1, 4096)
        with self.assertRaises(ValueError):
            queue_broker.serve(sock, {'a': str(plain)})


if __name__ == '__main__':
    unittest.main()
