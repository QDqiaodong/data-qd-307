"""Unix-socket broker that shares lease queues with Python workers.

``queue_broker.serve(path, sources, *, send_buffer=8192)`` runs one
AF_UNIX stream listener in front of 1..8 existing independent lease-mode
queues (see :mod:`shared_queue`).  Native workers that can only be reached
over a socket and Python workers that call ``Queue.put`` / ``Queue.claim``
/ ``Queue.ack`` directly share the same tasks, capacity, claim order and
per-claim tokens: the broker keeps no task state of its own, every claim
and every ack lands in the same durable lease ledger the Python API uses,
and ``now`` is always the shared monotonic clock in milliseconds.

Wire protocol (per connection, requests are serial):

* Control frames are a four-byte big-endian length plus a UTF-8 JSON
  array; a frame over 4096 bytes total closes the connection.  Frames may
  be split across any number of reads or writes.  Task bodies travel
  separately: after an ``OFFER`` frame exactly ``length`` raw bytes
  follow (a zero-length body is valid).
* ``["GET", [name, ...], ttl]`` picks the first claimable source in the
  listed order, honouring the lease queue's own priority inside it
  (expired leases first in enqueue order, then the oldest waiting task,
  at most 8 outstanding leases).  Tasks already offered to another
  connection are left to that connection first, so one task is never
  offered to two socket workers at once.  Replies:

  - ``["OFFER", ticket, name, length]`` followed by the raw body;
  - ``["WAIT"]`` when nothing is claimable right now -- the connection
    stays queued and a later ``OFFER`` arrives when a put, an ack, a
    released offer or a lease expiry makes a task claimable;
  - ``["CORRUPT"]`` when the selected candidate fails validation (the
    task is neither claimed nor bypassed).
* ``["ACCEPT", ticket]`` after the full body arrived.  The lease's ttl
  starts only when the accept takes effect; success replies
  ``["ACTIVE", token]``.  A ticket is valid only on the connection it
  was issued to and only for the one task state it proposed: a task
  claimed in parallel, completed, or offered for more than five seconds
  replies ``["STALE"]`` (an accept can never claim a different task that
  later reused the same slot or carries the same body).  Unaccepted
  offers are released on disconnect, on the five-second deadline and on
  service exit, and never occupy a live lease.
* ``["ACK", name, token]`` from any connection completes a lease exactly
  like ``Queue.ack`` and replies ``["DONE", true/false]``.

Resource budgets: each connection's server-side socket gets
``SO_SNDBUF == send_buffer``; output is fully non-blocking so a stalled
worker never blocks the others.  Bodies pending send/confirm use at most
one 8 KiB user-space chunk per connection (32 connections * 8 KiB = 256
KiB); larger bodies are spilled to files under ``<path>.dqbroker/``
(32 * 64 KiB max_payload = 2 MiB at most, which also bounds anything
left behind by a killed service).  While idle the broker sleeps in
``poll`` on connection events, producer/ack notifications and the
nearest offer/lease deadline -- it never scans the queues on a timer.
"""

import collections
import collections.abc
import json
import os
import select
import shutil
import socket
import struct
import time
import traceback
import zlib

import shared_queue as sq

__all__ = ['serve']

MAX_SOURCES = 8
MAX_CONNECTIONS = 32
MAX_CONTROL_FRAME = 4096          # whole frame: 4-byte length + JSON array
OFFER_TIMEOUT_MS = 5000           # accept deadline after an offer
BODY_CHUNK = 8192                 # per-connection user-space body buffer
SPOOL_SUFFIX = '.dqbroker'

_CORRUPT = object()


class _CloseConn(Exception):
    """The current connection violated the protocol; close only it."""


class _Offer:
    """One in-flight, not-yet-accepted proposal bound to a task state."""

    __slots__ = ('ticket', 'conn', 'src', 'seq', 'expect_token', 'ttl',
                 'deadline_ms', 'frame_bytes', 'body_item')

    def __init__(self, ticket, conn, src, seq, expect_token, ttl,
                 deadline_ms):
        self.ticket = ticket
        self.conn = conn
        self.src = src
        self.seq = seq
        # ``None`` proposes a fresh claim of a waiting task; otherwise the
        # token of the expired lease this offer would reclaim.
        self.expect_token = expect_token
        self.ttl = ttl
        self.deadline_ms = deadline_ms
        # The queued OFFER frame and body stream, for silent withdrawal
        # while they have not reached the wire.
        self.frame_bytes = None
        self.body_item = None


class _BodyOut:
    """A spilled body streaming to one connection, one chunk at a time."""

    __slots__ = ('path', 'remaining', 'fd', 'buf')

    def __init__(self, path, length):
        self.path = path
        self.remaining = length    # bytes still to read from the file
        self.fd = None
        self.buf = b''             # bytes read but not yet sent (<= CHUNK)

    def cleanup(self):
        if self.fd is not None:
            try:
                os.close(self.fd)
            except OSError:
                pass
            self.fd = None
        try:
            os.unlink(self.path)
        except OSError:
            pass


class _Conn:
    __slots__ = ('sock', 'fd', 'in_buf', 'out', 'offer',
                 'wait_names', 'wait_ttl')

    def __init__(self, sock):
        self.sock = sock
        self.fd = sock.fileno()
        self.in_buf = bytearray()
        # Ordered output: bytes are control frames, _BodyOut stream bodies.
        self.out = collections.deque()
        self.offer = None
        self.wait_names = None
        self.wait_ttl = None


class _Broker:
    def __init__(self, path, sources, send_buffer):
        path = os.fspath(path)
        if not isinstance(path, str) or not path:
            raise ValueError('path must be a non-empty socket path')
        if isinstance(sources, bool) \
                or not isinstance(sources, collections.abc.Mapping):
            raise ValueError('sources must be a mapping of names to queue paths')
        items = list(sources.items())
        if not 1 <= len(items) <= MAX_SOURCES:
            raise ValueError('sources must name 1..%d lease queues'
                             % MAX_SOURCES)
        if type(send_buffer) is not int or send_buffer < 1:
            raise ValueError('send_buffer must be a positive integer')
        resolved = {}
        canonical_paths = set()
        for name, queue_path in items:
            if not isinstance(name, str) or not 1 <= len(name) <= 64:
                raise ValueError(
                    'source names must be strings of 1..64 characters')
            if name in resolved:
                raise ValueError('duplicate source name %r' % name)
            try:
                canonical = sq._canonical(queue_path)
            except TypeError:
                raise ValueError('source %r: invalid queue path' % name)
            if canonical in canonical_paths:
                raise ValueError('source queue paths must be distinct')
            canonical_paths.add(canonical)
            if not os.path.isfile(canonical):
                raise FileNotFoundError(
                    'source %r: no such queue: %s' % (name, canonical))
            if sq.managed_root_for_path(canonical) is not None:
                raise ValueError(
                    'source %r: dispatcher-managed queues are not supported'
                    % name)
            if not sq._lease_state_exists(canonical):
                raise ValueError(
                    'source %r: not a lease-mode queue: %s'
                    % (name, canonical))
            resolved[name] = canonical
        self.path = path
        self.sources = resolved
        self.send_buffer = send_buffer
        self.spool_dir = path + SPOOL_SUFFIX
        self.listen = None
        self.listen_fd = -1
        self.conns = {}                    # fd -> _Conn
        self.waiters = []                  # waiting _Conns, oldest first
        self.offers = {}                   # ticket -> _Offer
        self.offered_seqs = {name: set() for name in resolved}
        self.deadlines = {name: None for name in resolved}
        self.fifos = []                    # (fifo_path, read_fd, keep_fd)
        self.ticket_counter = 0
        self.dirty = False

    # -- setup / shutdown ----------------------------------------------------

    def run(self):
        self._setup()
        try:
            self._loop()
        finally:
            self._shutdown()

    def _setup(self):
        try:
            # A previous service may have died without removing its socket.
            if os.path.exists(self.path):
                probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                try:
                    probe.connect(self.path)
                except OSError:
                    os.unlink(self.path)
                else:
                    probe.close()
                    raise OSError(
                        'socket path is already served: %s' % self.path)
                finally:
                    try:
                        probe.close()
                    except OSError:
                        pass
            shutil.rmtree(self.spool_dir, ignore_errors=True)
            os.makedirs(self.spool_dir)
            self.listen = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            self.listen.setblocking(False)
            self.listen.bind(self.path)
            self.listen.listen(MAX_CONNECTIONS * 2)
            self.listen_fd = self.listen.fileno()
            # One waiter FIFO per source: any successful lease put/ack in
            # any process broadcasts a byte here, even if that process
            # exits immediately afterwards.
            for name, queue_path in self.sources.items():
                self.fifos.append(sq._acquire_wait_slot(sq._wait_dir(queue_path)))
            for name in self.sources:
                self._refresh_deadline(name)
        except BaseException:
            self._shutdown()
            raise

    def _shutdown(self):
        for conn in list(self.conns.values()):
            self._close_conn(conn)
        if self.listen is not None:
            try:
                self.listen.close()
            except OSError:
                pass
            self.listen = None
            self.listen_fd = -1
        try:
            os.unlink(self.path)
        except OSError:
            pass
        for fifo_path, read_fd, keep_fd in self.fifos:
            sq._release_wait_slot(fifo_path, read_fd, keep_fd)
        self.fifos = []
        shutil.rmtree(self.spool_dir, ignore_errors=True)

    # -- time -----------------------------------------------------------------

    @staticmethod
    def _now_ms():
        # CLOCK_MONOTONIC is system-wide, so the broker and every Python
        # worker using time.monotonic() share one lease clock.
        return int(time.monotonic() * 1000)

    # -- lease ledger access --------------------------------------------------

    def _refresh_deadline(self, name):
        """Best-effort re-read of one source's nearest lease deadline."""
        path = self.sources[name]
        try:
            with sq._mapped(path) as mapped:
                state = sq._load_lease_state(path)
                if state is None:
                    self.deadlines[name] = None
                    return
                state = sq._recover_leases_locked(path, mapped, state)
                sq._geometry_of(mapped)
                offered = self.offered_seqs[name]
                future = [task['dl'] for task in state['tasks']
                          if task['st'] == sq.LEASED
                          and task['seq'] not in offered]
                self.deadlines[name] = min(future) if future else None
        except (sq.CorruptQueue, OSError):
            self.deadlines[name] = None

    @staticmethod
    def _pick(state, leased, offered, now):
        """The lease queue's own claim order, skipping offered tasks."""
        expired = [task for task in leased
                   if task['dl'] <= now and task['seq'] not in offered]
        if expired:
            return min(expired, key=lambda task: task['seq'])
        if len(leased) >= sq.MAX_OUTSTANDING_LEASES:
            return None
        waiting = [task for task in state['tasks']
                   if task['st'] == sq.LEASE_WAITING
                   and task['seq'] not in offered]
        if waiting:
            return min(waiting, key=lambda task: task['seq'])
        return None

    def _spill_body(self, mapped, slot, capacity, max_payload):
        """Validate the candidate body and spill it to a scratch file.

        Returns ``(spill_path, length)``.  Raises :class:`CorruptQueue`
        exactly like ``shared_queue._slot_payload`` would; at most one
        ``BODY_CHUNK`` of the body is held in memory at a time.
        """
        position = sq.HEADER.size + slot * (sq.SLOT.size + max_payload)
        length, digest = sq.SLOT.unpack_from(mapped, position)
        if length > max_payload:
            raise sq.CorruptQueue('invalid message length')
        self.ticket_counter += 1
        spill_path = os.path.join(
            self.spool_dir,
            'body-%d-%d-%s.bin' % (os.getpid(), self.ticket_counter,
                                   os.urandom(4).hex()))
        fd = os.open(spill_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            crc = 0
            offset = position + sq.SLOT.size
            remaining = length
            while remaining:
                step = min(BODY_CHUNK, remaining)
                chunk = bytes(mapped[offset:offset + step])
                crc = zlib.crc32(chunk, crc)
                view = memoryview(chunk)
                while view:
                    written = os.write(fd, view)
                    view = view[written:]
                offset += step
                remaining -= step
            if crc != digest:
                raise sq.CorruptQueue('message checksum differs')
        except BaseException:
            try:
                os.close(fd)
            finally:
                os.unlink(spill_path)
            raise
        os.close(fd)
        return spill_path, length

    def _select_offer(self, names):
        """First claimable candidate over *names*, or None, or _CORRUPT."""
        now = self._now_ms()
        for name in names:
            path = self.sources[name]
            try:
                with sq._mapped(path) as mapped:
                    state = sq._load_lease_state(path)
                    if state is None:
                        self.deadlines[name] = None
                        continue
                    state = sq._recover_leases_locked(path, mapped, state)
                    capacity, max_payload, _head, _count = \
                        sq._geometry_of(mapped)
                    leased = [task for task in state['tasks']
                              if task['st'] == sq.LEASED]
                    offered = self.offered_seqs[name]
                    candidate = self._pick(state, leased, offered, now)
                    excluded = offered | ({candidate['seq']}
                                          if candidate is not None else set())
                    future = [task['dl'] for task in leased
                              if task['seq'] not in excluded]
                    self.deadlines[name] = min(future) if future else None
                    if candidate is None:
                        continue
                    spill_path, length = self._spill_body(
                        mapped, candidate['slot'], capacity, max_payload)
                    return name, candidate, spill_path, length
            except sq.CorruptQueue:
                return _CORRUPT
            except OSError:
                self.deadlines[name] = None
                continue
        return None

    def _claim_specific(self, offer, now):
        """Turn an accepted offer into a lease for its exact task state.

        Returns the fresh token, or ``None`` when the task state the offer
        proposed no longer exists (claimed in parallel, completed, or the
        fresh-claim lease cap is now saturated).  A different task that
        later took the same slot or carries the same body has a different
        sequence number and is never claimed here.
        """
        path = self.sources[offer.src]
        with sq._mapped(path) as mapped:
            state = sq._load_lease_state(path)
            if state is None:
                return None
            state = sq._recover_leases_locked(path, mapped, state)
            task = None
            for item in state['tasks']:
                if item['seq'] == offer.seq:
                    task = item
                    break
            if task is None:
                return None
            if offer.expect_token is None:
                if task['st'] != sq.LEASE_WAITING:
                    return None
                leased = sum(1 for item in state['tasks']
                             if item['st'] == sq.LEASED)
                if leased >= sq.MAX_OUTSTANDING_LEASES:
                    return None
            elif task['st'] != sq.LEASED or task['tk'] != offer.expect_token:
                return None
            capacity, max_payload, _head, _count = sq._geometry_of(mapped)
            # The slot cannot be reused while the task is in the ledger, so
            # this is the same body that was offered; validate before
            # publishing the lease exactly like Queue.claim does.
            sq._slot_payload(mapped, task['slot'], capacity, max_payload)
            token = sq._new_lease_token(state)
            task['st'] = sq.LEASED
            task['tk'] = token
            task['dl'] = now + offer.ttl
            sq._store_lease_state(path, state)
            return token

    # -- connection lifecycle --------------------------------------------------

    def _accept_ready(self):
        while len(self.conns) < MAX_CONNECTIONS:
            try:
                sock, _addr = self.listen.accept()
            except (BlockingIOError, InterruptedError):
                return
            except OSError:
                return
            try:
                sock.setblocking(False)
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF,
                                self.send_buffer)
            except OSError:
                sock.close()
                continue
            conn = _Conn(sock)
            self.conns[conn.fd] = conn

    def _close_conn(self, conn):
        if self.conns.get(conn.fd) is not conn:
            return
        del self.conns[conn.fd]
        if conn.offer is not None:
            self._release_offer(conn.offer)
        if conn in self.waiters:
            self.waiters.remove(conn)
        for item in conn.out:
            if isinstance(item, _BodyOut):
                item.cleanup()
        conn.out.clear()
        try:
            conn.sock.close()
        except OSError:
            pass
        self.dirty = True

    def _release_offer(self, offer):
        if self.offers.pop(offer.ticket, None) is None:
            return
        self.offered_seqs[offer.src].discard(offer.seq)
        if offer.conn.offer is offer:
            offer.conn.offer = None
        self.dirty = True

    # -- output -----------------------------------------------------------------

    def _send_control(self, conn, message):
        data = json.dumps(message, separators=(',', ':')).encode('utf-8')
        frame = struct.pack('!I', len(data)) + data
        conn.out.append(frame)
        return frame

    @staticmethod
    def _has_pending_body(conn):
        return any(isinstance(item, _BodyOut) for item in conn.out)

    def _flush_conn(self, conn):
        """Push as much queued output as the socket takes without blocking."""
        while conn.out:
            item = conn.out[0]
            if isinstance(item, bytes):
                try:
                    written = os.write(conn.fd, item)
                except BlockingIOError:
                    return
                except OSError:
                    self._close_conn(conn)
                    return
                if written == len(item):
                    conn.out.popleft()
                else:
                    conn.out[0] = item[written:]
                continue
            # A body streams from its spill file one chunk at a time, so a
            # connection never holds more than BODY_CHUNK unsent body bytes
            # in user space (32 * 8 KiB = 256 KiB at most in total).
            if not item.buf and item.remaining > 0:
                if item.fd is None:
                    try:
                        item.fd = os.open(item.path, os.O_RDONLY)
                    except OSError:
                        self._close_conn(conn)
                        return
                want = min(BODY_CHUNK, item.remaining)
                try:
                    item.buf = os.read(item.fd, want)
                except OSError:
                    self._close_conn(conn)
                    return
                if len(item.buf) != want:
                    self._close_conn(conn)
                    return
                item.remaining -= want
            if item.buf:
                try:
                    written = os.write(conn.fd, item.buf)
                except BlockingIOError:
                    return
                except OSError:
                    self._close_conn(conn)
                    return
                item.buf = item.buf[written:]
            if not item.buf and item.remaining == 0:
                item.cleanup()
                conn.out.popleft()

    # -- input ------------------------------------------------------------------

    def _read_conn(self, conn):
        try:
            data = os.read(conn.fd, 65536)
        except BlockingIOError:
            return
        except OSError:
            self._close_conn(conn)
            return
        if not data:
            self._close_conn(conn)
            return
        conn.in_buf += data
        try:
            self._process_frames(conn)
        except _CloseConn:
            self._close_conn(conn)
        except Exception:
            # A fault must never take the other workers down with it.
            traceback.print_exc()
            self._close_conn(conn)

    def _process_frames(self, conn):
        while True:
            if len(conn.in_buf) < 4:
                return
            (length,) = struct.unpack_from('!I', conn.in_buf, 0)
            if length + 4 > MAX_CONTROL_FRAME:
                raise _CloseConn('control frame exceeds 4096 bytes')
            if len(conn.in_buf) < 4 + length:
                return
            payload = bytes(conn.in_buf[4:4 + length])
            del conn.in_buf[:4 + length]
            self._handle_frame(conn, payload)

    def _handle_frame(self, conn, payload):
        try:
            message = json.loads(payload.decode('utf-8'))
        except (UnicodeDecodeError, ValueError):
            raise _CloseConn('invalid JSON control frame')
        if not isinstance(message, list) or not message \
                or not isinstance(message[0], str):
            raise _CloseConn('control frame is not a command array')
        verb = message[0]
        if verb == 'GET':
            if len(message) != 3:
                raise _CloseConn('GET wants [GET, [names], ttl]')
            names, ttl = message[1], message[2]
            if not isinstance(names, list) or not names:
                raise _CloseConn('GET wants a non-empty name list')
            for name in names:
                if not isinstance(name, str) or name not in self.sources:
                    raise _CloseConn('GET names an unknown source')
            if type(ttl) is not int \
                    or not sq.LEASE_TTL_MIN <= ttl <= sq.LEASE_TTL_MAX:
                raise _CloseConn('GET ttl out of range')
            self._handle_get(conn, list(names), ttl)
        elif verb == 'ACCEPT':
            if len(message) != 2:
                raise _CloseConn('ACCEPT wants [ACCEPT, ticket]')
            self._handle_accept(conn, message[1])
        elif verb == 'ACK':
            if len(message) != 3:
                raise _CloseConn('ACK wants [ACK, name, token]')
            self._handle_ack(conn, message[1], message[2])
        else:
            raise _CloseConn('unknown verb %r' % verb)

    # -- requests -----------------------------------------------------------------

    @staticmethod
    def _remove_queued(queue, target):
        """Remove *target* from the output queue by identity, if present.

        A partially sent head item is replaced by a slice, so finding the
        exact object proves its bytes never reached the wire.
        """
        for index, item in enumerate(queue):
            if item is target:
                del queue[index]
                return True
        return False

    def _handle_get(self, conn, names, ttl):
        offer = conn.offer
        if offer is not None:
            # This GET crossed with the previous offer: the worker has not
            # accepted it, so release it.  When the OFFER is still fully
            # queued the worker never saw it -- withdraw it silently so
            # each request gets exactly one response.  Once any of it is
            # on the wire the stream must stay intact; the worker's late
            # ACCEPT for the released ticket simply goes stale.
            self._release_offer(offer)
            if offer.frame_bytes is not None \
                    and self._remove_queued(conn.out, offer.frame_bytes):
                if offer.body_item is not None:
                    self._remove_queued(conn.out, offer.body_item)
                    offer.body_item.cleanup()
        if conn in self.waiters:
            self.waiters.remove(conn)
        conn.wait_names = None
        conn.wait_ttl = None
        outcome = self._evaluate(conn, names, ttl)
        if outcome == 'wait':
            conn.wait_names = names
            conn.wait_ttl = ttl
            self.waiters.append(conn)
            self._send_control(conn, ['WAIT'])

    def _handle_accept(self, conn, ticket):
        offer = conn.offer
        if offer is None or not isinstance(ticket, str) \
                or offer.ticket != ticket:
            self._send_control(conn, ['STALE'])
            return
        if self._has_pending_body(conn):
            # The worker cannot hold the full body yet, so its accept is
            # not for the offered task state.
            raise _CloseConn('ACCEPT before the full body was sent')
        now = self._now_ms()
        token = None
        if now < offer.deadline_ms:
            try:
                token = self._claim_specific(offer, now)
            except (sq.CorruptQueue, OSError):
                token = None
        self._release_offer(offer)
        if token is None:
            self._send_control(conn, ['STALE'])
            return
        self._send_control(conn, ['ACTIVE', token])
        self.dirty = True

    def _handle_ack(self, conn, name, token):
        result = False
        if isinstance(name, str) and isinstance(token, str):
            path = self.sources.get(name)
            if path is not None:
                try:
                    result = bool(sq._lease_ack(path, token,
                                                self._now_ms(), None))
                except (sq.CorruptQueue, sq.LeaseError, OSError):
                    result = False
        self._send_control(conn, ['DONE', result])
        if result:
            self.dirty = True

    # -- offers -----------------------------------------------------------------

    def _evaluate(self, conn, names, ttl):
        """Try to build an offer for *conn*; queue OFFER/CORRUPT frames.

        Returns ``'offer'``, ``'corrupt'`` or ``'wait'`` (nothing queued
        for the last one).
        """
        selected = self._select_offer(names)
        if selected is _CORRUPT:
            self._send_control(conn, ['CORRUPT'])
            return 'corrupt'
        if selected is None:
            return 'wait'
        name, task, spill_path, length = selected
        self.ticket_counter += 1
        ticket = 'bk-%d-%d-%s' % (os.getpid(), self.ticket_counter,
                                  os.urandom(4).hex())
        offer = _Offer(ticket, conn, name, task['seq'], task['tk'], ttl,
                       self._now_ms() + OFFER_TIMEOUT_MS)
        conn.offer = offer
        self.offers[ticket] = offer
        self.offered_seqs[name].add(task['seq'])
        offer.frame_bytes = self._send_control(
            conn, ['OFFER', ticket, name, length])
        if length:
            offer.body_item = _BodyOut(spill_path, length)
            conn.out.append(offer.body_item)
        else:
            try:
                os.unlink(spill_path)
            except OSError:
                pass
        return 'offer'

    def _reevaluate(self):
        for conn in list(self.waiters):
            if self.conns.get(conn.fd) is not conn or conn not in self.waiters:
                continue
            try:
                outcome = self._evaluate(conn, conn.wait_names,
                                         conn.wait_ttl)
            except Exception:
                # A fault must never take the other workers down with it.
                traceback.print_exc()
                self._close_conn(conn)
                continue
            if outcome != 'wait':
                self.waiters.remove(conn)
                conn.wait_names = None
                conn.wait_ttl = None

    def _expire_offers(self):
        now = self._now_ms()
        for offer in list(self.offers.values()):
            if offer.deadline_ms > now:
                continue
            conn = offer.conn
            self._release_offer(offer)
            if self.conns.get(conn.fd) is conn \
                    and self._has_pending_body(conn):
                # The offer expired with its body still on the wire; the
                # half-sent frame is useless to the worker, so drop it.
                self._close_conn(conn)

    def _deadlines_due(self):
        now = self._now_ms()
        needed = set()
        for conn in self.waiters:
            needed.update(conn.wait_names or ())
        return any(self.deadlines.get(name) is not None
                   and self.deadlines[name] <= now for name in needed)

    def _compute_timeout(self):
        now = self._now_ms()
        deadlines = [offer.deadline_ms for offer in self.offers.values()]
        needed = set()
        for conn in self.waiters:
            needed.update(conn.wait_names or ())
        for name in needed:
            deadline = self.deadlines.get(name)
            if deadline is not None:
                deadlines.append(deadline)
        if not deadlines:
            return None
        return max(0, min(deadlines) - now)

    # -- main loop -----------------------------------------------------------------

    def _loop(self):
        while True:
            poller = select.poll()
            if len(self.conns) < MAX_CONNECTIONS:
                poller.register(self.listen_fd, select.POLLIN)
            fifo_fds = set()
            for _fifo_path, read_fd, _keep_fd in self.fifos:
                poller.register(read_fd, select.POLLIN)
                fifo_fds.add(read_fd)
            for conn in self.conns.values():
                mask = select.POLLIN
                if conn.out:
                    mask |= select.POLLOUT
                poller.register(conn.fd, mask)
            events = poller.poll(self._compute_timeout())
            accept_events = []
            for fd, mask in events:
                if fd == self.listen_fd:
                    accept_events.append(mask)
                    continue
                if fd in fifo_fds:
                    # A producer or an ack in some process broadcast a
                    # re-check hint; the byte itself carries no data.
                    sq._drain_fd(fd)
                    self.dirty = True
                    continue
                conn = self.conns.get(fd)
                if conn is None:
                    continue
                if mask & (select.POLLIN | select.POLLHUP | select.POLLERR):
                    self._read_conn(conn)
                if mask & select.POLLOUT and self.conns.get(fd) is conn:
                    self._flush_conn(conn)
                if mask & select.POLLNVAL and self.conns.get(fd) is conn:
                    self._close_conn(conn)
            # Accept last so fds freed by this batch cannot be reused for a
            # connection this same batch still has events for.
            for _mask in accept_events:
                self._accept_ready()
            self._expire_offers()
            if self._deadlines_due():
                self.dirty = True
            if self.dirty:
                self.dirty = False
                self._reevaluate()


def serve(path, sources, *, send_buffer=8192):
    """Serve lease queues over a Unix socket; runs until the process exits.

    ``path`` is the AF_UNIX socket to listen on (a stale socket file from
    a previous run is replaced, so the service restarts along the same
    path).  ``sources`` maps 1..8 names to existing independent lease-mode
    queue paths.  ``send_buffer`` becomes ``SO_SNDBUF`` on every accepted
    server-side connection.  All validation errors raise before any
    listening happens.
    """
    _Broker(path, sources, send_buffer).run()
