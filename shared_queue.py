"""Fixed-capacity cross-process FIFO backed by a shared memory mapping.

The original :class:`Queue` keeps its on-disk format and behaviour.  The
:class:`Dispatcher` layer adds grouped batch merges across several queues,
a small file-backed transaction protocol and transparent recovery when a
dispatcher process dies at a checkpoint.

Directory layout for a managed root ``root``::

    root/<name>                 original queue mapping files (untouched format)
    root/.dq/registry.json      attached queue names
    root/.dq/global.lock        directory-wide serialization lock
    root/.dq/tx/<txid>/         one in-flight batch transaction
        meta.json               plan + state (``prepared`` / ``committed``)
        r<k>.bin                staged result byte strings
        apply.log               resumable apply journal (optional)

All auxiliary files live inside ``root`` and their total logical size is
kept proportional to the batch only (the staged results are the exact
bytes that will be appended to the destination queues).

An independent queue (one never attached with ``Dispatcher.create``) may
additionally hold one audit capture at a time, keyed by the canonical
queue path::

    <queue>.dqcap-state         capture cursor and displacement bookkeeping
    <queue>.dqcap-spill         displaced records preserved for the auditor
                                (at most 8 slots of fixed stride)

A capture pins the unclaimed messages of the queue at open time so an
audit process can read them back in FIFO order while producers and
consumers keep working on the same mapping.  The queue file keeps its
exact length for the life of the capture and the capture side files stay
well below 1 MiB in total logical size.
"""

import fcntl
import json
import mmap
import os
import re
import select
import shutil
import stat
import struct
import time
import zlib
from contextlib import contextmanager

HEADER = struct.Struct('!8sIIII')
SLOT = struct.Struct('!II')
MAGIC = b'LOCALQ01'

DQ_DIRNAME = '.dq'
REGISTRY_NAME = 'registry.json'
LOCK_NAME = 'global.lock'
TX_DIRNAME = 'tx'
META_NAME = 'meta.json'
JOURNAL_NAME = 'apply.log'
REGISTRY_VERSION = 1

_NAME_RE = re.compile(r'[A-Za-z0-9_-]{1,32}\Z')

# Default geometry used only when Dispatcher.create is asked to attach a
# name whose queue file does not exist yet.  The supported workflow is to
# create the mapping files with Queue.create first (any geometry, possibly
# already holding messages).
DEFAULT_CAPACITY = 64
DEFAULT_MAX_PAYLOAD = 4096


class QueueFull(Exception):
    pass


class CorruptQueue(ValueError):
    pass


class ShrinkError(Exception):
    """A capacity-shrink request was refused for a structural reason."""

    def __init__(self, reason, message=None):
        self.reason = reason
        super().__init__(message or reason)


class CaptureError(Exception):
    """A capture request was refused for a structural reason."""

    def __init__(self, reason, message=None):
        self.reason = reason
        super().__init__(message or reason)


class CaptureBackpressure(Exception):
    """A put was refused because the capture holds all reserved slots."""


class LeaseError(Exception):
    """A lease-mode request was refused.

    ``reason`` is one of:

    * ``'not_enabled'`` -- :meth:`Queue.claim`/:meth:`Queue.ack` before
      :meth:`Queue.enable_leases`;
    * ``'lease_mode'`` -- the legacy :meth:`Queue.peek`/:meth:`Queue.take`
      entry points after lease mode was enabled;
    * structural conflict reasons (``'lease_active'`` ...) used when a
      shrink/capture/dispatcher entry meets an active lease mode.
    """

    def __init__(self, reason, message=None):
        self.reason = reason
        super().__init__(message or reason)


class WaitCancelled(Exception):
    """A :func:`wait_take` call returned because its cancel pipe was ready.

    No queue task and no byte of the cancel pipe is consumed.
    """


SHRINK_STATE_SUFFIX = '.dqshrink-state'
SHRINK_STAGE_SUFFIX = '.dqshrink-stage'


# ---------------------------------------------------------------------------
# Low level mapping helpers (the original Queue path, factored out so the
# transaction apply can use the same locked slot operations)
# ---------------------------------------------------------------------------

@contextmanager
def _locked_file(path, mode='r+b'):
    """Open *path* and hold its exclusive flock, retrying after a switch.

    A shrink switch may atomically replace the file while a caller is blocked
    on the old inode's lock.  After acquiring the lock we verify that the
    descriptor still names the file reachable through *path*; if it does not,
    the descriptor is dropped and the operation retries on the new file.
    """
    while True:
        stream = open(path, mode)
        retry = False
        try:
            fcntl.flock(stream, fcntl.LOCK_EX)
            try:
                current = os.stat(path)
            except FileNotFoundError:
                retry = True
            else:
                opened = os.fstat(stream.fileno())
                if (current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino):
                    retry = True
            if not retry:
                yield stream
        finally:
            try:
                fcntl.flock(stream, fcntl.LOCK_UN)
            finally:
                stream.close()
        if not retry:
            return


@contextmanager
def _mapped(path):
    """Open *path* r+b, take the exclusive file lock and mmap it."""
    with _locked_file(path) as stream:
        size = os.fstat(stream.fileno()).st_size
        if size < HEADER.size:
            raise CorruptQueue('missing header')
        with mmap.mmap(stream.fileno(), size) as mapped:
            yield mapped


def _canonical(path):
    """The one logical queue identity: the canonical path string.

    Auxiliary migration files are derived from it, so every process that
    names the same file (through a relative path, a symlink, ...) addresses
    the same logical queue and the same migration."""
    return os.path.realpath(os.path.abspath(os.fspath(path)))


def _shrink_state_path(path):
    return _canonical(path) + SHRINK_STATE_SUFFIX


def _shrink_stage_path(path):
    return _canonical(path) + SHRINK_STAGE_SUFFIX


def _load_shrink_state(path):
    """Return the migration state for *path*, or ``None`` when inactive.

    Callers hold the queue file lock, which also serializes state changes.
    """
    state_path = _shrink_state_path(path)
    try:
        with open(state_path, 'rb') as stream:
            payload = json.loads(stream.read().decode('utf-8'))
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as exc:
        raise CorruptQueue('unreadable shrink state') from exc
    if (not isinstance(payload, dict) or payload.get('version') != 1
            or type(payload.get('target')) is not int
            or type(payload.get('max_payload')) is not int
            or type(payload.get('count')) is not int
            or payload.get('mode') not in (STATE_MODE_FILL, STATE_MODE_READY)):
        raise CorruptQueue('invalid shrink state')
    target = payload['target']
    pos = payload.get('pos')
    if type(pos) is not int or not 0 <= pos <= target:
        raise CorruptQueue('invalid shrink state cursor')
    if not 1 <= target <= 4096 or not 1 <= payload['max_payload'] <= 65536 \
            or payload['count'] < 0:
        raise CorruptQueue('invalid shrink state geometry')
    return {
        'version': 1,
        'target': target,
        'max_payload': payload['max_payload'],
        'mode': payload['mode'],
        'pos': pos,
        'count': payload['count'],
    }


def _store_shrink_state(path, state):
    payload = json.dumps(state, separators=(',', ':')).encode('utf-8')
    state_path = _shrink_state_path(path)
    tmp = state_path + '.tmp'
    _write_bytes_fsync(tmp, payload)
    os.replace(tmp, state_path)


def _geometry_of(mapped):
    magic, capacity, max_payload, head, count = HEADER.unpack_from(mapped)
    if (magic != MAGIC or not 1 <= capacity <= 4096 or not 1 <= max_payload <= 65536
            or head >= capacity or count > capacity
            or len(mapped) != HEADER.size + capacity * (SLOT.size + max_payload)):
        raise CorruptQueue('invalid header or geometry')
    return capacity, max_payload, head, count


def _read_geometry(path):
    with _mapped(path) as mapped:
        return _geometry_of(mapped)


def _read_head(path):
    """Return the head payload (validated) or ``None`` when the queue is empty."""
    with _mapped(path) as mapped:
        state = _load_capture_state(path)
        if state is not None:
            _recover_capture_locked(path, mapped, state)
        capacity, max_payload, head, count = _geometry_of(mapped)
        if count == 0:
            return None
        position = HEADER.size + head * (SLOT.size + max_payload)
        length, digest = SLOT.unpack_from(mapped, position)
        if length > max_payload:
            raise CorruptQueue('invalid message length')
        begin = position + SLOT.size
        payload = bytes(mapped[begin:begin + length])
        if zlib.crc32(payload) != digest:
            raise CorruptQueue('message checksum differs')
        return payload


def _slot_payload(mapped, slot, capacity, max_payload):
    """Read and validate the payload stored in physical *slot*."""
    position = HEADER.size + slot * (SLOT.size + max_payload)
    length, digest = SLOT.unpack_from(mapped, position)
    if length > max_payload:
        raise CorruptQueue('invalid message length')
    begin = position + SLOT.size
    payload = bytes(mapped[begin:begin + length])
    if zlib.crc32(payload) != digest:
        raise CorruptQueue('message checksum differs')
    return payload


def _write_slot(mapped, slot, payload, max_payload):
    if len(payload) > max_payload:
        raise ValueError('payload exceeds slot capacity')
    position = HEADER.size + slot * (SLOT.size + max_payload)
    SLOT.pack_into(mapped, position, len(payload), zlib.crc32(payload))
    begin = position + SLOT.size
    mapped[begin:begin + len(payload)] = payload


# -- capacity shrink migration ---------------------------------------------
#
# A shrink builds a shadow target mapping beside the live queue; the live
# mapping keeps its old geometry, contents and length until the final atomic
# switch.  While a shrink is active, admission is limited by the target
# capacity and already accepted messages remain consumable in FIFO order.
#
# The stage file is itself a valid mapping with the target geometry.  Stage
# slot k (k < pos) holds the k-th message that had not been returned to a
# caller when the stage was built.  Because both geometries share one slot
# stride, slot k has the same byte offset in the live mapping and the stage;
# a move reads from the live slot and writes to the stage slot.  Readiness
# means the stage holds exactly the current live FIFO, so ``finish_shrink``
# can atomically replace the queue file with the stage.

STATE_MODE_FILL = 'fill'
STATE_MODE_READY = 'ready'


def _stage_path(path):
    return _shrink_stage_path(path)


def _load_stage(path):
    try:
        with open(_stage_path(path), 'rb') as stream:
            return stream.read()
    except FileNotFoundError:
        return None


def _stage_messages(stage, target, max_payload):
    """Validate the stage header and return its staged messages.

    Any unusable stage is reported as :class:`CorruptQueue`; the stage is an
    auxiliary file, never the source of truth, so callers rebuild it from the
    live queue rather than propagating the failure.
    """
    try:
        magic, capacity, mp, head, count = HEADER.unpack_from(stage)
    except struct.error as exc:
        raise CorruptQueue('truncated shrink stage') from exc
    if (magic != MAGIC or capacity != target or mp != max_payload or head != 0
            or count > target
            or len(stage) != HEADER.size + target * (SLOT.size + max_payload)):
        raise CorruptQueue('invalid shrink stage geometry')
    messages = []
    for index in range(count):
        position = HEADER.size + index * (SLOT.size + max_payload)
        length, digest = SLOT.unpack_from(stage, position)
        if length > max_payload:
            raise CorruptQueue('invalid message length')
        begin = position + SLOT.size
        payload = bytes(stage[begin:begin + length])
        if zlib.crc32(payload) != digest:
            raise CorruptQueue('message checksum differs')
        messages.append(payload)
    return messages


def _new_stage(target, max_payload):
    data = bytearray(HEADER.pack(MAGIC, target, max_payload, 0, 0))
    data.extend(b'\x00' * (target * (SLOT.size + max_payload)))
    return data


def _write_stage(path, stage):
    _write_bytes_fsync(_stage_path(path), bytes(stage))


def _live_prefix(mapped, head, count, capacity, max_payload, limit):
    """Read and validate the first *limit* live messages."""
    limit = min(limit, count)
    return [_slot_payload(mapped, (head + index) % capacity, capacity, max_payload)
            for index in range(limit)]


def _stage_matches_live(path, state, mapped):
    """True when the stage is exactly the current live FIFO."""
    capacity, max_payload, head, count = _geometry_of(mapped)
    if count > state['target'] or state['mode'] != STATE_MODE_READY:
        return False
    stage = _load_stage(path)
    if stage is None:
        return False
    try:
        staged = _stage_messages(stage, state['target'], max_payload)
    except CorruptQueue:
        return False
    if len(staged) != count or state['pos'] != count:
        return False
    return staged == _live_prefix(mapped, head, count, capacity,
                                  max_payload, count)


def _advance_migration(path, mapped, state, budget):
    """Copy at most *budget* live messages into the stage.

    Returns the number of writes performed.  The live queue is only read.
    A stage that no longer agrees with the live FIFO prefix is discarded and
    rebuilt inside the same call, so every call that still has work moves at
    least one message.
    """
    capacity, max_payload, head, count = _geometry_of(mapped)
    target = state['target']
    if target > capacity or state['max_payload'] != max_payload:
        raise CorruptQueue('shrink state disagrees with the queue geometry')
    if count > target:
        # Backlog above the target: consumers must drain it first.
        return 0

    usable = False
    stage = _load_stage(path)
    if stage is not None:
        try:
            staged = _stage_messages(stage, target, max_payload)
        except CorruptQueue:
            staged = None
        if staged is not None and len(staged) == state['pos'] \
                and len(staged) <= count:
            prefix = _live_prefix(mapped, head, len(staged), capacity,
                                  max_payload, len(staged))
            if staged == prefix:
                usable = True
                stage = bytearray(stage)
    if not usable:
        # A message was accepted/returned since the snapshot: rebuild the
        # stage from the current live FIFO and continue in this call.
        stage = _new_stage(target, max_payload)
        state['pos'] = 0
        state['count'] = 0

    pos = state['pos']
    moved = 0
    while pos < count and moved < budget:
        payload = _slot_payload(mapped, (head + pos) % capacity,
                                capacity, max_payload)
        position = HEADER.size + pos * (SLOT.size + max_payload)
        SLOT.pack_into(stage, position, len(payload), zlib.crc32(payload))
        begin = position + SLOT.size
        stage[begin:begin + len(payload)] = payload
        pos += 1
        moved += 1
        HEADER.pack_into(stage, 0, MAGIC, target, max_payload, 0, pos)
    state['pos'] = pos
    state['count'] = pos
    state['mode'] = STATE_MODE_READY if pos >= count else STATE_MODE_FILL
    _write_stage(path, stage)
    _store_shrink_state(path, state)
    return moved


def _set_put_limit(state, capacity):
    if state is None:
        return capacity
    return min(state['target'], capacity)


def _shrink_step(path, max_moves):
    with _locked_file(path) as stream:
        state = _load_shrink_state(path)
        if state is None:
            raise ShrinkError('no_shrink')
        size = os.fstat(stream.fileno()).st_size
        with mmap.mmap(stream.fileno(), size) as mapped:
            capacity, max_payload, _head, count = _geometry_of(mapped)
            if state['max_payload'] != max_payload:
                raise CorruptQueue('shrink target disagrees with queue geometry')
            if count > state['target']:
                # Backlog above the target: no relocation yet; consumers must
                # first bring the live count down.
                return 0, False
            moved = _advance_migration(path, mapped, state, max_moves)
            return moved, _stage_matches_live(path, state, mapped)


def _begin_shrink(path, target_capacity):
    with _locked_file(path) as stream:
        state = _load_shrink_state(path)
        if state is not None:
            raise ShrinkError('active')
        if _lease_state_exists(path):
            raise ShrinkError('lease_active',
                              'lease mode is active on this queue')
        if _load_capture_state(path) is not None:
            # A capture pins the slot layout; a shrink would move it.
            raise ShrinkError('capture_active')
        size = os.fstat(stream.fileno()).st_size
        with mmap.mmap(stream.fileno(), size) as mapped:
            capacity, max_payload, _head, _count = _geometry_of(mapped)
        if not target_capacity < capacity:
            raise ValueError('target capacity must be smaller than the current capacity')
        state = {
            'version': 1,
            'target': target_capacity,
            'max_payload': max_payload,
            'mode': STATE_MODE_FILL,
            'pos': 0,
            'count': 0,
        }
        _store_shrink_state(path, state)


def _finish_shrink(path):
    with _locked_file(path) as stream:
        state = _load_shrink_state(path)
        if state is None:
            raise ShrinkError('no_shrink')
        size = os.fstat(stream.fileno()).st_size
        with mmap.mmap(stream.fileno(), size) as mapped:
            _capacity, max_payload, _head, count = _geometry_of(mapped)
            if state['max_payload'] != max_payload:
                raise CorruptQueue('shrink target disagrees with queue geometry')
            target = state['target']
            stage_path = _stage_path(path)
            stage = _load_stage(path)
            if count == 0:
                # Nothing is queued: there is no message to relocate, so the
                # target mapping can be produced regardless of any leftover
                # snapshot the stage may still contain.  Rewrite the header in
                # place (the stage is auxiliary and never the source of truth),
                # so no second same-sized temporary file is needed.
                need_switch = True
                expected = HEADER.size + target * (SLOT.size + max_payload)
                if stage is None or len(stage) != expected:
                    stage = _new_stage(target, max_payload)
                    _write_bytes_fsync(stage_path, bytes(stage))
                else:
                    stage = bytearray(stage)
                    HEADER.pack_into(stage, 0, MAGIC, target, max_payload, 0, 0)
                    _write_bytes_fsync(stage_path, bytes(stage))
            else:
                # Re-judge at this call boundary: a snapshot that no longer
                # equals the live FIFO is not switchable.  Progress and the
                # old mapping length are preserved; a later step rebuilds it.
                need_switch = _stage_matches_live(path, state, mapped)
            if not need_switch:
                return False
            if (stage is None
                    or len(stage) != HEADER.size + target * (SLOT.size + max_payload)):
                return False
            # Remove the migration marker *before* switching so that any
            # operation which reaches the new file sees a plain queue rather
            # than a stale "active shrink" record.  Operations still blocked
            # on the old inode retry on the new one via the identity check.
            for leftover in (_shrink_state_path(path),
                             _shrink_state_path(path) + '.tmp'):
                try:
                    os.unlink(leftover)
                except FileNotFoundError:
                    pass
            # Switch by atomic rename while holding the live file's lock.
            # Any operation still blocked on the old inode notices the new
            # inode when it finally acquires its lock and retries on the new
            # file, so none can complete successfully on the detached mapping.
            os.replace(stage_path, _canonical(path))
            _fsync_directory(os.path.dirname(_canonical(path)))
            # Only this migration's leftovers may be removed here.  The state
            # file was already unlinked before the switch, so a shrink started
            # by another process on the new inode is never touched.
            try:
                os.unlink(stage_path + '.tmp')
            except FileNotFoundError:
                pass
        return True


def _clear_migration(path):
    for target in (_stage_path(path), _stage_path(path) + '.tmp',
                   _shrink_state_path(path), _shrink_state_path(path) + '.tmp'):
        try:
            os.unlink(target)
        except FileNotFoundError:
            pass


# ---------------------------------------------------------------------------
# Audit capture
#
# A capture pins the unclaimed messages of an independent queue at open time
# so an audit process can archive them in FIFO order while producers and
# consumers keep working on the same mapping.  Records are addressed by the
# physical slot they occupied when the capture opened: a record stays in its
# original slot until a put reuses that slot, and a put that would overwrite
# a still unconfirmed record first spills it to the side file.  The number
# of displaced-but-unconfirmed records is bounded by ``max_displaced``
# (1..8), so the spill file never exceeds 8 * (SLOT.size + 65536) bytes and
# the whole capture footprint stays far below 1 MiB; the queue mapping keeps
# its exact length and format for the life of the capture.
#
# Slot reuse needs no per-offset bookkeeping.  Puts write the ring in
# circular order, so capture offsets are overwritten in order 0..n-1 and the
# offset a put would displace follows from the live write pointer and the
# capture-time head.  The only mutable state is the confirmed cursor, the
# displacement high-water mark and an optional pending-put intent.  The
# displaced-but-unconfirmed offsets always form the contiguous range
# [cursor, displaced), whose size never exceeds max_displaced <= 8, so spill
# slot ``offset % 8`` is collision-free.
#
# A put that first displaces an unconfirmed offset is a two-file
# transaction: spill the old record (``prepared``), commit the intent to the
# state file (``published``), then update the queue header.  Any later
# operation on the queue finishes or rolls back an interrupted intent.
# ---------------------------------------------------------------------------

CAPTURE_STATE_SUFFIX = '.dqcap-state'
CAPTURE_SPILL_SUFFIX = '.dqcap-spill'
CAPTURE_VERSION = 1
SPILL_SLOTS = 8
SPILL_STRIDE = SLOT.size + 65536

_CAPTURE_ID_RE = re.compile(r'[A-Za-z0-9_-]{1,64}\Z')


def _capture_state_path(path):
    return _canonical(path) + CAPTURE_STATE_SUFFIX


def _capture_spill_path(path):
    return _canonical(path) + CAPTURE_SPILL_SUFFIX


def _validate_capture_id(capture_id):
    if not isinstance(capture_id, str) or _CAPTURE_ID_RE.fullmatch(capture_id) is None:
        raise ValueError(
            'capture_id must be 1..64 ASCII letters, digits, underscores or hyphens')


def _load_capture_state(path):
    """Return the active capture state for *path*, or ``None``.

    Callers hold the queue file lock, which serializes capture changes.  An
    unreadable or inconsistent state file is reported as CorruptQueue.
    """
    state_path = _capture_state_path(path)
    try:
        with open(state_path, 'rb') as stream:
            payload = json.loads(stream.read().decode('utf-8'))
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as exc:
        raise CorruptQueue('unreadable capture state') from exc

    def invalid():
        raise CorruptQueue('invalid capture state')

    if not isinstance(payload, dict) or payload.get('version') != CAPTURE_VERSION:
        invalid()
    capture_id = payload.get('capture_id')
    if not isinstance(capture_id, str) or _CAPTURE_ID_RE.fullmatch(capture_id) is None:
        invalid()
    max_displaced = payload.get('max_displaced')
    capacity = payload.get('capacity')
    max_payload = payload.get('max_payload')
    if type(max_displaced) is not int or not 1 <= max_displaced <= SPILL_SLOTS:
        invalid()
    if type(capacity) is not int or not 1 <= capacity <= 4096:
        invalid()
    if type(max_payload) is not int or not 1 <= max_payload <= 65536:
        invalid()
    head0 = payload.get('head0')
    n = payload.get('n')
    cursor = payload.get('cursor')
    displaced = payload.get('displaced')
    if type(head0) is not int or not 0 <= head0 < capacity:
        invalid()
    if type(n) is not int or not 0 <= n <= capacity:
        invalid()
    if type(cursor) is not int or not 0 <= cursor <= n:
        invalid()
    if type(displaced) is not int or not 0 <= displaced <= n:
        invalid()
    pending = payload.get('pending_put')
    if pending is not None:
        if not isinstance(pending, dict):
            invalid()
        slot = pending.get('slot')
        head = pending.get('head')
        count = pending.get('count')
        length = pending.get('length')
        digest = pending.get('digest')
        if type(slot) is not int or not 0 <= slot < capacity:
            invalid()
        if type(head) is not int or not 0 <= head < capacity:
            invalid()
        if type(count) is not int or not 0 <= count < capacity:
            invalid()
        if type(length) is not int or not 0 <= length <= max_payload:
            invalid()
        if type(digest) is not int or not 0 <= digest <= 0xFFFFFFFF:
            invalid()
        pending = {'slot': slot, 'head': head, 'count': count,
                   'length': length, 'digest': digest}
    return {
        'version': CAPTURE_VERSION,
        'capture_id': capture_id,
        'max_displaced': max_displaced,
        'capacity': capacity,
        'max_payload': max_payload,
        'head0': head0,
        'n': n,
        'cursor': cursor,
        'displaced': displaced,
        'pending_put': pending,
    }


def _store_capture_state(path, state):
    payload = json.dumps(state, separators=(',', ':')).encode('utf-8')
    state_path = _capture_state_path(path)
    tmp = state_path + '.tmp'
    _write_bytes_fsync(tmp, payload)
    os.replace(tmp, state_path)
    _fsync_directory(os.path.dirname(state_path))


def _clear_capture(path):
    for target in (_capture_state_path(path), _capture_state_path(path) + '.tmp',
                   _capture_spill_path(path)):
        try:
            os.unlink(target)
        except FileNotFoundError:
            pass
    _fsync_directory(os.path.dirname(_canonical(path)))


def _recover_capture_locked(path, mapped, state):
    """Finish an interrupted capture-aware put; return the settled state.

    The pending intent is the publish decision of a put that displaced a
    capture offset: the queue slot and the state file were already written.
    Recovery applies the missing queue-header update (or recognizes it as
    already applied) and clears the intent, so the put survives exactly
    once.  Also verifies that the capture still matches the queue geometry.
    """
    capacity, max_payload, head, count = _geometry_of(mapped)
    if state['capacity'] != capacity or state['max_payload'] != max_payload:
        raise CorruptQueue('capture state disagrees with the queue geometry')
    pending = state['pending_put']
    if pending is None:
        return state
    if (head, count) == (pending['head'], pending['count']):
        position = HEADER.size + pending['slot'] * (SLOT.size + max_payload)
        length, digest = SLOT.unpack_from(mapped, position)
        if length != pending['length'] or digest != pending['digest']:
            raise CorruptQueue('capture pending put payload is missing')
        begin = position + SLOT.size
        if zlib.crc32(bytes(mapped[begin:begin + length])) != digest:
            raise CorruptQueue('capture pending put payload differs')
        HEADER.pack_into(mapped, 0, MAGIC, capacity, max_payload, head, count + 1)
        mapped.flush()
    elif (head, count) != (pending['head'], pending['count'] + 1):
        raise CorruptQueue('capture pending put disagrees with the queue geometry')
    state['pending_put'] = None
    _store_capture_state(path, state)
    return state


def _spill_capture_record(path, index, length, digest, payload):
    """Persist one displaced record into spill slot *index* (fsynced)."""
    block = SLOT.pack(length, digest) + payload
    fd = os.open(_capture_spill_path(path), os.O_WRONLY | os.O_CREAT, 0o644)
    try:
        view = memoryview(block)
        offset = index * SPILL_STRIDE
        while view:
            written = os.pwrite(fd, view, offset)
            view = view[written:]
            offset += written
        os.fsync(fd)
    finally:
        os.close(fd)


def _read_spill_record(path, index, max_payload):
    try:
        fd = os.open(_capture_spill_path(path), os.O_RDONLY)
    except FileNotFoundError as exc:
        raise CorruptQueue('capture spill file is missing') from exc
    try:
        header = os.pread(fd, SLOT.size, index * SPILL_STRIDE)
        if len(header) < SLOT.size:
            raise CorruptQueue('capture spill slot is missing')
        length, digest = SLOT.unpack(header)
        if length > max_payload:
            raise CorruptQueue('invalid message length')
        payload = os.pread(fd, length, index * SPILL_STRIDE + SLOT.size)
        if len(payload) < length:
            raise CorruptQueue('capture spill slot is truncated')
        if zlib.crc32(payload) != digest:
            raise CorruptQueue('message checksum differs')
        return payload
    finally:
        os.close(fd)


def _capture_put(path, payload, checkpoint):
    """Capture-aware put for independent queues (the unmanaged path).

    With no active capture this is exactly the original ``_raw_put``.  While
    a capture is open, a put whose target slot still holds an unconfirmed
    captured record first spills that record and goes through the
    prepared/published checkpoint protocol; all other puts (slots that were
    free when the capture opened, re-wraps into already displaced offsets
    and displacements of already confirmed offsets) consume no reserved
    quota and leave the capture state untouched.
    """
    if not isinstance(payload, bytes):
        raise ValueError('payload must be bytes')
    with _mapped(path) as mapped:
        state = _load_capture_state(path)
        if state is not None:
            state = _recover_capture_locked(path, mapped, state)
        capacity, max_payload, head, count = _geometry_of(mapped)
        if len(payload) > max_payload:
            raise ValueError('payload exceeds slot capacity')
        shrink = _load_shrink_state(path)
        # The original admission limit (capacity or shrink target) still
        # takes priority over any capture backpressure.
        if count >= _set_put_limit(shrink, capacity):
            raise QueueFull('all slots occupied')
        slot = (head + count) % capacity
        if state is None:
            _write_slot(mapped, slot, payload, max_payload)
            HEADER.pack_into(mapped, 0, MAGIC, capacity, max_payload, head, count + 1)
            return
        n = state['n']
        displaced = state['displaced']
        cursor = state['cursor']
        offset = (slot - state['head0']) % capacity
        if offset >= n or offset < displaced:
            # A slot that was free when the capture opened, or an offset
            # already displaced being wrapped into again: no reserved quota
            # is consumed and the capture state does not change.
            _write_slot(mapped, slot, payload, max_payload)
            HEADER.pack_into(mapped, 0, MAGIC, capacity, max_payload, head, count + 1)
            return
        if offset != displaced:
            raise CorruptQueue('capture state disagrees with the queue geometry')
        preserve = offset >= cursor
        if preserve and displaced - cursor >= state['max_displaced']:
            raise CaptureBackpressure(
                'audit capture holds all %d reserved displacement slots'
                % state['max_displaced'])
        if preserve:
            # Keep the still-unconfirmed record this put is about to
            # overwrite; the spill slot is durable before the prepared
            # checkpoint runs.  The raw slot header is copied so a corrupt
            # record stays corrupt (and keeps failing validation on read).
            position = HEADER.size + slot * (SLOT.size + max_payload)
            old_length, old_digest = SLOT.unpack_from(mapped, position)
            begin = position + SLOT.size
            old_payload = bytes(mapped[begin:begin + min(old_length, max_payload)])
            _spill_capture_record(path, offset % SPILL_SLOTS,
                                  old_length, old_digest, old_payload)
            if checkpoint is not None:
                checkpoint('prepared')
        _write_slot(mapped, slot, payload, max_payload)
        mapped.flush()
        state['displaced'] = displaced + 1
        state['pending_put'] = {
            'slot': slot,
            'head': head,
            'count': count,
            'length': len(payload),
            'digest': zlib.crc32(payload),
        }
        # The durable intent is the publish decision; recovery completes the
        # header update if the process exits before it lands.
        _store_capture_state(path, state)
        if preserve and checkpoint is not None:
            checkpoint('published')
        HEADER.pack_into(mapped, 0, MAGIC, capacity, max_payload, head, count + 1)
        mapped.flush()
        state['pending_put'] = None
        _store_capture_state(path, state)


def _raw_put(path, payload):
    if not isinstance(payload, bytes):
        raise ValueError('payload must be bytes')
    with _mapped(path) as mapped:
        capacity, max_payload, head, count = _geometry_of(mapped)
        if len(payload) > max_payload:
            raise ValueError('payload exceeds slot capacity')
        state = _load_shrink_state(path)
        # During a shrink, admission is limited by the target even while the
        # old mapping still has physical free slots.
        if count >= _set_put_limit(state, capacity):
            raise QueueFull('all slots occupied')
        _write_slot(mapped, (head + count) % capacity, payload, max_payload)
        HEADER.pack_into(mapped, 0, MAGIC, capacity, max_payload, head, count + 1)


def _raw_take(path):
    with _mapped(path) as mapped:
        state = _load_capture_state(path)
        if state is not None:
            _recover_capture_locked(path, mapped, state)
        capacity, max_payload, head, count = _geometry_of(mapped)
        if count == 0:
            return None
        payload = _slot_payload(mapped, head, capacity, max_payload)
        HEADER.pack_into(mapped, 0, MAGIC, capacity, max_payload,
                         (head + 1) % capacity, count - 1)
        return payload


def _guarded_consume(path, expected):
    """Consume the head iff it is exactly *expected*.

    Idempotent: if the current head is a different message (the expected
    item was already consumed by an earlier apply attempt) this is a no-op.
    Corrupt head slots raise :class:`CorruptQueue` and leave the file alone.
    """
    with _mapped(path) as mapped:
        capacity, max_payload, head, count = _geometry_of(mapped)
        if count == 0:
            return False
        position = HEADER.size + head * (SLOT.size + max_payload)
        length, digest = SLOT.unpack_from(mapped, position)
        if length > max_payload:
            raise CorruptQueue('invalid message length')
        begin = position + SLOT.size
        payload = bytes(mapped[begin:begin + length])
        if zlib.crc32(payload) != digest:
            raise CorruptQueue('message checksum differs')
        if payload != expected:
            return False
        HEADER.pack_into(mapped, 0, MAGIC, capacity, max_payload,
                         (head + 1) % capacity, count - 1)
        return True


def _inspect_append_state(path, blob, h0, c0):
    """Inspect a destination slot from an interrupted append.

    The append intent recorded geometry ``(h0, c0)`` immediately before the
    mutation, so the slot that should hold *blob* is at ``(h0 + c0) % cap``.
    Returns ``'done'`` when the header already reflects the append,
    ``'repaired'`` when the slot write landed but the header count update did
    not (the header is repaired), or ``'missing'`` when the append still has
    to run.
    """
    with _mapped(path) as mapped:
        capacity, max_payload, head, count = _geometry_of(mapped)
        slot = (h0 + c0) % capacity
        position = HEADER.size + slot * (SLOT.size + max_payload)
        length, digest = SLOT.unpack_from(mapped, position)
        matches = False
        if length == len(blob):
            begin = position + SLOT.size
            existing = bytes(mapped[begin:begin + length])
            if zlib.crc32(existing) == digest and existing == blob:
                matches = True
        if not matches:
            return 'missing'
        if (head, count) == (h0, c0):
            HEADER.pack_into(mapped, 0, MAGIC, capacity, max_payload, head, c0 + 1)
            return 'repaired'
        return 'done'


# ---------------------------------------------------------------------------
# Original public Queue, with transparent dispatcher recovery hooks in
# managed directories.  Behaviour in an unmanaged directory is identical to
# the baseline implementation.
# ---------------------------------------------------------------------------

class Queue:
    @staticmethod
    def create(path, capacity, max_payload):
        if (type(capacity) is not int or not 1 <= capacity <= 4096
                or type(max_payload) is not int or not 1 <= max_payload <= 65536):
            raise ValueError('unsupported queue geometry')
        with open(path, 'xb') as stream:
            stream.truncate(HEADER.size + capacity * (SLOT.size + max_payload))
            stream.write(HEADER.pack(MAGIC, capacity, max_payload, 0, 0))
        # Drop auxiliary files from any previous queue that used this path so
        # the fresh mapping never starts with an inherited migration record.
        _clear_migration(path)
        _clear_capture(path)
        _clear_leases(path)
        _clear_wait_sidecars(path)

    def __init__(self, path):
        self.path = os.fspath(path)
        root = managed_root_for_path(self.path)
        if root is not None:
            # Opening an attached queue must finish any unfinished dispatch.
            recover(root)
        with self._mapping() as mapped:
            self._geometry(mapped)
            # A capacity shrink may have switched the file before this open.
            self.capacity = _geometry_of(mapped)[0]

    @contextmanager
    def _mapping(self):
        with _locked_file(self.path) as stream:
            size = os.fstat(stream.fileno()).st_size
            if size < HEADER.size:
                raise CorruptQueue('missing header')
            with mmap.mmap(stream.fileno(), size) as mapped:
                yield mapped

    @staticmethod
    def _geometry(mapped):
        return _geometry_of(mapped)

    def put(self, payload, *, checkpoint=None):
        """Append *payload* to the FIFO, or raise :class:`QueueFull`.

        On an independent queue with an active capture, a put that is about
        to consume reserved displacement quota invokes ``checkpoint`` with
        ``'prepared'`` and then ``'published'`` (see :meth:`start_capture`).
        On a lease-mode queue a successful put invokes ``checkpoint`` with
        ``'enqueued'`` once the enqueue decision is durable and recoverable,
        just before returning.  All other puts never call it.  The
        checkpoint may raise or exit the process; the put is then recovered
        according to the stage reached.
        """
        if not isinstance(payload, bytes):
            raise ValueError('payload must be bytes')
        if checkpoint is not None and not callable(checkpoint):
            raise ValueError('checkpoint must be callable or None')
        root = managed_root_for_path(self.path)
        if root is None and _lease_state_exists(self.path):
            # Lease mode keeps the original Queue.put entry point: producers
            # never see tokens or acks.  A successful put wakes lease-queue
            # waiters and reports the 'enqueued' checkpoint.
            _lease_put(self.path, payload, checkpoint)
            return
        if root is None:
            _capture_put(self.path, payload, checkpoint)
            # A successful independent-queue put wakes every blocking
            # wait_take watching this path.  The broadcast happens after the
            # header commit and outside the queue lock, never blocks on a
            # worker, and cannot mask a successful put.
            _notify_waiters(self.path)
            return
        with directory_lock(root):
            _recover_locked(root)
            _raw_put(self.path, payload)

    def take(self):
        if _lease_state_exists(self.path):
            raise LeaseError('lease_mode',
                             'queue is in lease mode; use claim/ack')
        root = managed_root_for_path(self.path)
        if root is None:
            return _raw_take(self.path)
        with directory_lock(root):
            _recover_locked(root)
            return _raw_take(self.path)

    def peek(self):
        """Return the current head payload without consuming it.

        Returns ``None`` for an empty queue.  Like :meth:`take` it first
        performs pending dispatcher recovery in a managed directory.  In lease
        mode the legacy FIFO entry points are refused with
        :class:`LeaseError` reason ``'lease_mode'``; consumers use
        :meth:`claim` and :meth:`ack`.
        """
        if _lease_state_exists(self.path):
            raise LeaseError('lease_mode',
                             'queue is in lease mode; use claim/ack')
        root = managed_root_for_path(self.path)
        if root is None:
            return _read_head(self.path)
        with directory_lock(root):
            _recover_locked(root)
            return _read_head(self.path)

    # -- reliable leases ------------------------------------------------------

    def enable_leases(self):
        """Switch this independent queue to reliable claim/ack lease mode.

        The mapping geometry, file length and every message already queued are
        preserved; the existing FIFO is ingested into a durable sidecar ledger
        in enqueue order.  Enabling is a one-time administrative step taken
        with no concurrent operation; repeating it on an already enabled
        queue is a no-op (any interrupted transaction is recovered first).

        A queue attached to a :class:`Dispatcher` directory raises
        ``ValueError``.  A live shrink raises :class:`ShrinkError` and a live
        audit capture raises :class:`CaptureError`; the refusal changes
        nothing.
        """
        if managed_root_for_path(self.path) is not None:
            raise ValueError(
                'lease mode is not supported for dispatcher-managed queues')
        _enable_leases(self.path)
        return None

    def claim(self, now, ttl, *, checkpoint=None):
        """Claim one task under a lease and return ``(token, payload)``.

        ``now`` is a caller-monotonic integer millisecond timestamp in
        ``0..2**53-1`` and ``ttl`` an integer in ``1..3600000`` (booleans
        and other invalid values raise ``ValueError``).  Expired leases are
        reclaimed first in original enqueue order, then the oldest waiting
        task; at most 8 claimed-but-unacked tasks (expired ones included)
        may be outstanding, so a fresh claim returns ``None`` while the limit
        is saturated.  Returns ``None`` when no task is claimable.  Every
        successful claim mints a fresh non-empty token whose deadline is
        ``now + ttl``.  A body that fails validation raises
        :class:`CorruptQueue` without changing claim state.

        On success ``checkpoint`` (if given) is called with ``'prepared'``
        after the recovery information is durable (an exit there rolls the
        claim back) and with ``'published'`` after the lease decision is
        durable (an exit there keeps the lease).
        """
        return _lease_claim(self.path, now, ttl, checkpoint)

    def ack(self, token, now, *, checkpoint=None):
        """Complete the task held by the current valid *token*.

        Returns ``True`` exactly when *token* names the current lease of a
        task whose deadline has not yet passed (``now < deadline``); that
        task is completed and its capacity returned immediately.  Every other
        token (unknown, stale/superseded, already acknowledged or expired)
        returns ``False`` and changes nothing.  After the durable completion
        decision and before returning, ``checkpoint('acknowledged')`` is called
        when provided.
        """
        return _lease_ack(self.path, token, now, checkpoint)

    # -- live capacity shrink ------------------------------------------------

    @staticmethod
    def _reject_managed(path):
        if managed_root_for_path(path) is not None:
            raise ShrinkError('managed_queue')

    @staticmethod
    def _check_target(target_capacity):
        if type(target_capacity) is not int or not 1 <= target_capacity <= 4096:
            raise ValueError('target capacity must be an integer in 1..4096')

    @staticmethod
    def _check_moves(max_moves):
        if type(max_moves) is not int or not 1 <= max_moves <= 32:
            raise ValueError('max_moves must be an integer in 1..32')

    def begin_shrink(self, target_capacity):
        """Start shrinking this independent queue toward *target_capacity*.

        Admission is immediately limited by the target; already accepted
        messages stay consumed in FIFO order while migration runs in small
        steps.  Only one shrink may be active per canonical path.
        """
        self._check_target(target_capacity)
        self._reject_managed(self.path)
        _begin_shrink(self.path, target_capacity)

    def shrink_step(self, max_moves):
        """Advance the migration by at most *max_moves* writes.

        Returns ``(moved, ready)``.  ``ready`` means a following
        :meth:`finish_shrink` call can switch the file without another move.
        """
        self._check_moves(max_moves)
        self._reject_managed(self.path)
        return _shrink_step(self.path, max_moves)

    def finish_shrink(self):
        """Switch to the target mapping when the migration is ready."""
        self._reject_managed(self.path)
        return _finish_shrink(self.path)

    # -- audit capture -------------------------------------------------------

    def start_capture(self, capture_id, max_displaced):
        """Open an audit capture of this independent queue's backlog.

        Pins the ``n`` currently unclaimed messages to fixed offsets
        ``0..n-1`` in FIFO order and returns ``n``.  Only one capture may be
        active per queue; reopening with the same id and ``max_displaced``
        returns the original ``n`` and keeps the confirm cursor, while a
        different id or quota raises :class:`CaptureError` with reason
        ``'active'``.  A queue with a live shrink raises ``'shrinking'`` and
        a managed queue raises ``'managed_queue'``.
        """
        _validate_capture_id(capture_id)
        if type(max_displaced) is not int or not 1 <= max_displaced <= SPILL_SLOTS:
            raise ValueError('max_displaced must be an integer in 1..%d' % SPILL_SLOTS)
        if managed_root_for_path(self.path) is not None:
            raise CaptureError('managed_queue')
        with self._mapping() as mapped:
            capacity, max_payload, head, count = self._geometry(mapped)
            if _lease_state_exists(self.path):
                raise CaptureError('lease_active',
                                   'lease mode is active on this queue')
            state = _load_capture_state(self.path)
            if state is not None:
                state = _recover_capture_locked(self.path, mapped, state)
                if (state['capture_id'] == capture_id
                        and state['max_displaced'] == max_displaced):
                    return state['n']
                raise CaptureError('active')
            if _load_shrink_state(self.path) is not None:
                raise CaptureError('shrinking')
            state = {
                'version': CAPTURE_VERSION,
                'capture_id': capture_id,
                'max_displaced': max_displaced,
                'capacity': capacity,
                'max_payload': max_payload,
                'head0': head,
                'n': count,
                'cursor': 0,
                'displaced': 0,
                'pending_put': None,
            }
            _store_capture_state(self.path, state)
            return count

    def read_capture(self, capture_id, limit):
        """Return ``(offset, items)`` for the capture opened as *capture_id*.

        ``offset`` is the confirmed count; ``items`` is a tuple of up to
        ``limit`` captured records starting at that offset (``(n, ())`` at
        the end).  Reading never advances the cursor, and only records
        pinned at open time can appear, even if their original slots were
        since reused.  A record that fails validation raises
        :class:`CorruptQueue` and leaves the cursor untouched.
        """
        _validate_capture_id(capture_id)
        if type(limit) is not int or not 1 <= limit <= 32:
            raise ValueError('limit must be an integer in 1..32')
        with self._mapping() as mapped:
            capacity, max_payload, _head, _count = self._geometry(mapped)
            state = _load_capture_state(self.path)
            if state is None or state['capture_id'] != capture_id:
                raise CaptureError('not_found')
            state = _recover_capture_locked(self.path, mapped, state)
            cursor = state['cursor']
            n = state['n']
            displaced = state['displaced']
            items = []
            for offset in range(cursor, min(cursor + limit, n)):
                if offset < displaced:
                    # Displaced while unconfirmed: preserved in the spill.
                    items.append(_read_spill_record(
                        self.path, offset % SPILL_SLOTS, max_payload))
                else:
                    slot = (state['head0'] + offset) % capacity
                    items.append(_slot_payload(mapped, slot, capacity, max_payload))
            return cursor, tuple(items)

    def confirm_capture(self, capture_id, offset, *, checkpoint=None):
        """Mark the contiguous prefix up to *offset* as archived.

        Returns the offset still awaiting archival (the new cursor).
        Confirmations advance monotonically; a retry at or below the current
        cursor returns it without any state change or checkpoint call.  When
        the cursor does advance, the decision is durable before
        ``checkpoint('confirmed')`` runs, so a process exit there keeps the
        new cursor.  Confirming to ``n`` releases all reserved quota at once.
        """
        _validate_capture_id(capture_id)
        if type(offset) is not int:
            raise ValueError('offset must be an integer')
        if checkpoint is not None and not callable(checkpoint):
            raise ValueError('checkpoint must be callable or None')
        with self._mapping() as mapped:
            self._geometry(mapped)
            state = _load_capture_state(self.path)
            if state is None or state['capture_id'] != capture_id:
                raise CaptureError('not_found')
            state = _recover_capture_locked(self.path, mapped, state)
            n = state['n']
            if not 0 <= offset <= n:
                raise ValueError('offset must be in 0..%d' % n)
            cursor = state['cursor']
            if offset <= cursor:
                return cursor
            state['cursor'] = offset
            _store_capture_state(self.path, state)
            if checkpoint is not None:
                checkpoint('confirmed')
            return offset

    def close_capture(self, capture_id):
        """Close the capture, releasing all reserved quota and side files.

        Does not consume or alter the active queue.  Raises
        :class:`CaptureError` with reason ``'not_found'`` when no matching
        capture is in flight.
        """
        _validate_capture_id(capture_id)
        with self._mapping() as mapped:
            self._geometry(mapped)
            state = _load_capture_state(self.path)
            if state is None or state['capture_id'] != capture_id:
                raise CaptureError('not_found')
            # Finalize a possibly interrupted published put before dropping
            # the bookkeeping, so its message is not lost.
            _recover_capture_locked(self.path, mapped, state)
            _clear_capture(self.path)
        return None


# ---------------------------------------------------------------------------
# Reliable leases
#
# Lease mode is an opt-in mode for an independent queue.  Producers keep
# calling the original Queue.put; the mapping keeps its exact geometry and
# logical length and remains the fixed-stride payload store.  A compact JSON
# ledger beside the mapping is the authoritative record of:
#
#   * the persistent enqueue sequence (``seq``), which defines original
#     order even when slots are reused out of ack order;
#   * each active task's physical slot and slot header (length/checksum);
#   * its status (waiting / leased), current token and deadline;
#   * the at-most-8 outstanding lease generations;
#   * one optional prepared-claim intent used by the two-stage claim
#     checkpoint protocol.
#
# Every lease entry takes the same exclusive queue-file flock as the original
# operations and first settles an interrupted transaction.  The ledger is
# replaced atomically (temp file + rename + directory fsync), so a process
# exit leaves either the pre-operation or the post-operation decision.  Acked
# tasks are removed from the ledger at once, which returns their slot and
# capacity immediately; the payload bytes stay in the mapping until the slot
# is reused by a later put.  All new auxiliary files together stay far below
# the 1 MiB logical-size budget: no payload is ever copied into them.
# ---------------------------------------------------------------------------

LEASE_STATE_SUFFIX = '.dqlease-state'
LEASE_VERSION = 1
MAX_OUTSTANDING_LEASES = 8
LEASE_NOW_MAX = (1 << 53) - 1
LEASE_TTL_MIN = 1
LEASE_TTL_MAX = 3600000

LEASE_WAITING = 'waiting'
LEASED = 'leased'


def _lease_state_path(path):
    return _canonical(path) + LEASE_STATE_SUFFIX


def _lease_state_tmp_path(path):
    return _lease_state_path(path) + '.tmp'


def _lease_state_exists(path):
    """True when a published lease ledger is present for *path*."""
    return os.path.isfile(_lease_state_path(path))


def _clear_leases(path):
    for target in (_lease_state_path(path), _lease_state_tmp_path(path)):
        try:
            os.unlink(target)
        except FileNotFoundError:
            pass
    _fsync_directory(os.path.dirname(_canonical(path)))


def _validate_lease_now(now):
    # type(...) is int exactly: bool is a subclass of int but must be rejected.
    if type(now) is not int or not 0 <= now <= LEASE_NOW_MAX:
        raise ValueError(
            'now must be an integer millisecond timestamp in 0..%d'
            % LEASE_NOW_MAX)


def _validate_lease_ttl(ttl):
    if type(ttl) is not int or not LEASE_TTL_MIN <= ttl <= LEASE_TTL_MAX:
        raise ValueError('ttl must be an integer in %d..%d'
                         % (LEASE_TTL_MIN, LEASE_TTL_MAX))


def _validate_lease_checkpoint(checkpoint):
    if checkpoint is not None and not callable(checkpoint):
        raise ValueError('checkpoint must be callable or None')


def _load_lease_state(path):
    """Load and shape the lease ledger, or ``None`` when lease mode is off.

    Callers hold the queue file lock.  An unreadable or inconsistent ledger
    is reported as :class:`CorruptQueue`.
    """
    state_path = _lease_state_path(path)
    try:
        with open(state_path, 'rb') as stream:
            payload = json.loads(stream.read().decode('utf-8'))
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as exc:
        raise CorruptQueue('unreadable lease state') from exc

    def invalid():
        raise CorruptQueue('invalid lease state')

    if not isinstance(payload, dict) or payload.get('v') != LEASE_VERSION:
        invalid()
    tok = payload.get('tok')
    next_seq = payload.get('seq')
    if type(tok) is not int or tok < 0 \
            or type(next_seq) is not int or next_seq < 0:
        invalid()
    raw_tasks = payload.get('tasks')
    if not isinstance(raw_tasks, list):
        invalid()
    tasks = []
    seen_seq = set()
    for item in raw_tasks:
        if not isinstance(item, dict):
            invalid()
        seq = item.get('seq')
        slot = item.get('slot')
        length = item.get('len')
        digest = item.get('crc')
        status = item.get('st')
        if type(seq) is not int or seq < 0 or seq in seen_seq:
            invalid()
        if type(slot) is not int or slot < 0:
            invalid()
        # The slot header is uint32; an over-long body is rejected by the
        # slot reader at claim time rather than by the ledger.
        if type(length) is not int or not 0 <= length <= 0xFFFFFFFF:
            invalid()
        if type(digest) is not int or not 0 <= digest <= 0xFFFFFFFF:
            invalid()
        if status not in (LEASE_WAITING, LEASED):
            invalid()
        token = item.get('tk')
        deadline = item.get('dl')
        if status == LEASED:
            if not isinstance(token, str) or not token:
                invalid()
            if type(deadline) is not int or deadline < 0:
                invalid()
        else:
            token = None
            deadline = None
        seen_seq.add(seq)
        tasks.append({
            'seq': seq, 'slot': slot, 'len': length, 'crc': digest,
            'st': status, 'tk': token, 'dl': deadline,
        })
    pending = payload.get('pending_claim')
    if pending is not None:
        if not isinstance(pending, dict):
            invalid()
        pseq = pending.get('seq')
        ptoken = pending.get('token')
        pdeadline = pending.get('dl')
        if (type(pseq) is not int or pseq < 0
                or not isinstance(ptoken, str) or not ptoken
                or type(pdeadline) is not int or pdeadline < 0):
            invalid()
        pending = {'seq': pseq, 'token': ptoken, 'dl': pdeadline}
    return {
        'v': LEASE_VERSION,
        'tok': tok,
        'seq': next_seq,
        'tasks': tasks,
        'pending_claim': pending,
    }


def _store_lease_state(path, state):
    payload = {
        'v': LEASE_VERSION,
        'tok': state['tok'],
        'seq': state['seq'],
        'tasks': state['tasks'],
        'pending_claim': state['pending_claim'],
    }
    data = json.dumps(payload, separators=(',', ':')).encode('utf-8')
    tmp = _lease_state_tmp_path(path)
    _write_bytes_fsync(tmp, data)
    os.replace(tmp, _lease_state_path(path))
    _fsync_directory(os.path.dirname(_canonical(path)))


def _recover_leases_locked(path, mapped, state):
    """Settle an interrupted lease transaction; caller holds the queue lock."""
    capacity, _max_payload, _head, _count = _geometry_of(mapped)
    for task in state['tasks']:
        if task['slot'] >= capacity:
            raise CorruptQueue('lease state disagrees with queue geometry')
    if state['pending_claim'] is not None:
        # The prepared claim intent is durable but its lease decision was
        # never published: discard the intent and return to the pre-claim
        # state, so the task is claimable again (possibly as an expired
        # reclaim of its previous lease).
        state['pending_claim'] = None
        _store_lease_state(path, state)
    # Remove a torn staging file left by a process that died inside the
    # atomic state write; the replaced main ledger is the last decision.
    try:
        os.unlink(_lease_state_tmp_path(path))
    except FileNotFoundError:
        pass
    return state


def _enable_leases(path):
    """Ingest the current ring FIFO into a new lease ledger."""
    with _locked_file(path) as stream:
        size = os.fstat(stream.fileno()).st_size
        if size < HEADER.size:
            raise CorruptQueue('missing header')
        with mmap.mmap(stream.fileno(), size) as mapped:
            capacity, max_payload, head, count = _geometry_of(mapped)
            state = _load_lease_state(path)
            if state is not None:
                # Repeated enable: finish any interrupted transaction and do
                # not touch the ledger further.
                return _recover_leases_locked(path, mapped, state)
            if _load_shrink_state(path) is not None:
                raise ShrinkError('active',
                                  'a capacity shrink is active on this queue')
            if _load_capture_state(path) is not None:
                raise CaptureError('active',
                                   'an audit capture is active on this queue')
            tasks = []
            for index in range(count):
                slot = (head + index) % capacity
                position = HEADER.size + slot * (SLOT.size + max_payload)
                length, digest = SLOT.unpack_from(mapped, position)
                # Preserve the raw slot header; payload validation happens in
                # claim and raises CorruptQueue without altering claim state.
                tasks.append({
                    'seq': index,
                    'slot': slot,
                    'len': length,
                    'crc': digest,
                    'st': LEASE_WAITING,
                    'tk': None,
                    'dl': None,
                })
            state = {
                'v': LEASE_VERSION,
                'tok': 0,
                'seq': count,
                'tasks': tasks,
                'pending_claim': None,
            }
            _store_lease_state(path, state)
            return state


def _select_claim_task(state, now):
    """Choose the next task to claim per the lease ordering rules.

    Expired current leases come first in original enqueue order and are
    reclaimed even when the 8-lease cap is saturated (the generation count
    does not grow).  Otherwise the oldest waiting task is chosen, and a fresh
    claim is paused while eight leases are outstanding.
    """
    leased = [task for task in state['tasks'] if task['st'] == LEASED]
    expired = sorted((task for task in leased if task['dl'] <= now),
                     key=lambda task: task['seq'])
    if expired:
        return expired[0]
    if len(leased) >= MAX_OUTSTANDING_LEASES:
        return None
    waiting = sorted((task for task in state['tasks']
                      if task['st'] == LEASE_WAITING),
                     key=lambda task: task['seq'])
    if waiting:
        return waiting[0]
    return None


def _new_lease_token(state):
    # The persisted counter is the uniqueness backbone across processes and
    # crashes; pid + random suffix makes retried prepared intents distinct
    # even before the counter is published.
    state['tok'] += 1
    return 'lq-%d-%d-%s' % (state['tok'], os.getpid(),
                            os.urandom(4).hex())


def _lease_put(path, payload, checkpoint=None):
    """Lease-mode producer entry: append one task and occupy one slot.

    A successful put wakes every waiter registered on this queue (the
    broadcast is synchronous, so it survives an immediate producer exit)
    and then invokes ``checkpoint('enqueued')`` when one is given: the
    enqueue decision is durable and recoverable at that point, so a
    checkpoint that exits the process still keeps the new task exactly
    once.  Rejected puts neither notify nor call the checkpoint.
    """
    if not isinstance(payload, bytes):
        raise ValueError('payload must be bytes')
    _validate_lease_checkpoint(checkpoint)
    with _mapped(path) as mapped:
        state = _load_lease_state(path)
        if state is None:
            raise LeaseError('not_enabled')
        state = _recover_leases_locked(path, mapped, state)
        capacity, max_payload, _head, _count = _geometry_of(mapped)
        if len(payload) > max_payload:
            raise ValueError('payload exceeds slot capacity')
        # Every ledger task is received-but-uncompleted: ack removes it.
        if len(state['tasks']) >= capacity:
            raise QueueFull('all slots occupied by unfinished tasks')
        occupied = {task['slot'] for task in state['tasks']}
        slot = next(index for index in range(capacity)
                   if index not in occupied)
        # The payload store write lands before the ledger publish; a crash in
        # between leaves an orphan slot that later puts reuse, while the
        # ledger alone defines the pre/post operation state.
        _write_slot(mapped, slot, payload, max_payload)
        mapped.flush()
        seq = state['seq']
        state['seq'] = seq + 1
        state['tasks'].append({
            'seq': seq,
            'slot': slot,
            'len': len(payload),
            'crc': zlib.crc32(payload),
            'st': LEASE_WAITING,
            'tk': None,
            'dl': None,
        })
        _store_lease_state(path, state)
        # The enqueue decision is durable now.  Wake waiters before the
        # checkpoint so a producer that exits inside the callback still
        # unblocks every consumer of the task it just published.
        _notify_waiters(path)
        if checkpoint is not None:
            checkpoint('enqueued')


def _lease_claim(path, now, ttl, checkpoint):
    _validate_lease_now(now)
    _validate_lease_ttl(ttl)
    _validate_lease_checkpoint(checkpoint)
    with _mapped(path) as mapped:
        state = _load_lease_state(path)
        if state is None:
            raise LeaseError('not_enabled')
        state = _recover_leases_locked(path, mapped, state)
        capacity, max_payload, _head, _count = _geometry_of(mapped)
        task = _select_claim_task(state, now)
        if task is None:
            return None
        # Validate the body before publishing any claim decision; a corrupt
        # slot raises CorruptQueue and leaves the lease state untouched.
        payload = _slot_payload(mapped, task['slot'], capacity, max_payload)
        token = _new_lease_token(state)
        deadline = now + ttl

        # Boundary 1: the proposed claim is durable as a prepared intent.
        # An exit (or checkpoint exception) here is recovered as a rollback to
        # the pre-claim state.
        state['pending_claim'] = {'seq': task['seq'],
                                  'token': token, 'dl': deadline}
        _store_lease_state(path, state)
        if checkpoint is not None:
            checkpoint('prepared')

        # Boundary 2: the lease decision itself is the atomic ledger publish.
        # An exit here retains the lease until its deadline.
        task['st'] = LEASED
        task['tk'] = token
        task['dl'] = deadline
        state['pending_claim'] = None
        _store_lease_state(path, state)
        if checkpoint is not None:
            checkpoint('published')
        return token, payload


def _lease_ack(path, token, now, checkpoint):
    _validate_lease_now(now)
    _validate_lease_checkpoint(checkpoint)
    with _mapped(path) as mapped:
        state = _load_lease_state(path)
        if state is None:
            raise LeaseError('not_enabled')
        state = _recover_leases_locked(path, mapped, state)
        target = None
        if isinstance(token, str):
            for task in state['tasks']:
                if task['st'] == LEASED and task['tk'] == token:
                    target = task
                    break
        if target is None:
            # Unknown, empty, stale/superseded or already completed token.
            return False
        if now >= target['dl']:
            # The lease has reached its deadline; the token can no longer
            # complete the task and the next claim reclaims it.
            return False
        # Durable completion decision: removing the task releases its
        # capacity and makes any later use of this token miss the ledger.
        state['tasks'] = [task for task in state['tasks'] if task is not target]
        _store_lease_state(path, state)
        # The freed slot and lease slot may unblock a waiting consumer;
        # wake them before any checkpoint exit, like a successful put does.
        _notify_waiters(path)
        if checkpoint is not None:
            checkpoint('acknowledged')
        return True


# ---------------------------------------------------------------------------
# Blocking multi-queue waits (wait_take)
#
# A waiter does not hold any queue lock while idle, so producers and ordinary
# consumers are never blocked by sleeping workers.  Each live wait_take call
# owns one dedicated named pipe (FIFO) beside the queue it watches; producers
# merely try a non-blocking O_WRONLY open of every such FIFO and write one
# byte, which is a broadcast: one notification reaches every waiter instead
# of being consumed by a single reader.  Writes never block (the FIFO is
# smaller than PIPE_BUF and the waiter drains it on every wakeup) and never
# wait for a worker to read anything, so producers keep the plain put path.
#
# The waiter holds an exclusive flock on its own FIFO for the whole call.
# Stale FIFOs left behind by a process that exited before cleaning up are
# recognised during registration: an flock on them succeeds, so they are
# reaped and do not consume the 32-waiter quota.
# ---------------------------------------------------------------------------

WAIT_DIR_SUFFIX = '.dqwait'
WAIT_MAX_CALLS = 32
WAIT_TIMEOUT_MAX = 3600
WAIT_SOURCES_MAX = 8


def _wait_dir(path):
    return _canonical(path) + WAIT_DIR_SUFFIX


def _clear_wait_sidecars(path):
    """Remove every waiter sidecar for *path* (used by ``Queue.create``)."""
    shutil.rmtree(_wait_dir(path), ignore_errors=True)


def _list_wait_fifos(directory):
    try:
        names = os.listdir(directory)
    except FileNotFoundError:
        return []
    return sorted(name for name in names
                  if re.fullmatch(r'[0-9a-fA-F-]+\.fifo', name))


def _acquire_wait_slot(directory):
    """Register one live wait_take call against one watched queue.

    Holds the directory's registration lock while counting live waiters.
    A FIFO whose flock can be taken has no live owner and is stale; it is
    removed before counting so dead waiters never occupy the quota.  On
    success returns ``(fifo_path, read_fd, keep_fd)`` with the FIFO created
    and an exclusive flock held on ``read_fd`` for the life of the call.
    ``keep_fd`` is a private write end held by the waiter itself: without a
    connected writer a FIFO read end always reports POLLHUP, which would make
    a level-triggered poll return immediately instead of sleeping.
    """
    os.makedirs(directory, exist_ok=True)
    register_lock = os.open(os.path.join(directory, 'register.lock'),
                            os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(register_lock, fcntl.LOCK_EX)
        live = 0
        for name in _list_wait_fifos(directory):
            fifo = os.path.join(directory, name)
            try:
                probe = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
            except FileNotFoundError:
                continue
            try:
                try:
                    fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    live += 1
                    continue
                # No live owner: the previous holder died without cleanup.
                fcntl.flock(probe, fcntl.LOCK_UN)
            finally:
                os.close(probe)
            try:
                os.unlink(fifo)
            except FileNotFoundError:
                pass
        if live >= WAIT_MAX_CALLS:
            raise RuntimeError(
                'at most %d live wait_take calls are supported per queue'
                % WAIT_MAX_CALLS)
        token = '%d-%x-%s.fifo' % (os.getpid(), time.time_ns(),
                                   os.urandom(6).hex())
        fifo = os.path.join(directory, token)
        os.mkfifo(fifo, 0o600)
        read_fd = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
        try:
            # A private write end keeps the read end connected so poll only
            # returns on real data, never on a permanent hang-up.
            keep_fd = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
        except BaseException:
            os.close(read_fd)
            try:
                os.unlink(fifo)
            except FileNotFoundError:
                pass
            raise
        try:
            fcntl.flock(read_fd, fcntl.LOCK_EX)
        except BaseException:
            os.close(keep_fd)
            os.close(read_fd)
            try:
                os.unlink(fifo)
            except FileNotFoundError:
                pass
            raise
        return fifo, read_fd, keep_fd
    finally:
        fcntl.flock(register_lock, fcntl.LOCK_UN)
        os.close(register_lock)


def _release_wait_slot(fifo, read_fd, keep_fd):
    try:
        fcntl.flock(read_fd, fcntl.LOCK_UN)
    finally:
        os.close(read_fd)
        os.close(keep_fd)
        try:
            os.unlink(fifo)
        except FileNotFoundError:
            pass


def _drain_fd(read_fd):
    """Empty a waiter FIFO without ever blocking."""
    while True:
        try:
            chunk = os.read(read_fd, 4096)
        except BlockingIOError:
            return
        except OSError:
            return
        if not chunk:
            return


def _notify_waiters(path):
    """Best-effort broadcast to every live waiter of one queue.

    Runs after a successful put, outside the queue lock.  Every failure mode
    is swallowed: notifications are advisory hints to re-check, and a waiter
    that missed one still re-examines the queues whenever any other event
    fires or its timeout expires.  Nothing here blocks on a worker.
    """
    directory = _wait_dir(path)
    for name in _list_wait_fifos(directory):
        fifo = os.path.join(directory, name)
        try:
            write_fd = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
        except OSError:
            # ENXIO: the waiter died between listing and open; the stale
            # FIFO is reaped at the next registration.  Other OS errors are
            # equally harmless to a producer.
            continue
        try:
            os.write(write_fd, b'\x00')
        except BlockingIOError:
            # The waiter has not drained earlier notifications yet, so it is
            # already marked runnable and will re-check anyway.
            pass
        except OSError:
            pass
        finally:
            os.close(write_fd)


def _reject_when_managed_or_special(path):
    if managed_root_for_path(path) is not None:
        raise ValueError(
            'wait_take does not support dispatcher-managed queues: %s' % path)
    if os.path.isfile(_lease_state_path(path)):
        raise ValueError(
            'wait_take does not support lease-mode queues: %s' % path)
    if os.path.isfile(_shrink_state_path(path)):
        raise ValueError(
            'wait_take does not support queues with an active shrink: %s'
            % path)
    if os.path.isfile(_capture_state_path(path)):
        raise ValueError(
            'wait_take does not support queues with an active capture: %s'
            % path)


def _validate_cancel_fd(cancel_fd):
    if cancel_fd is None:
        return None
    if isinstance(cancel_fd, bool) or not isinstance(cancel_fd, int):
        if not hasattr(cancel_fd, 'fileno'):
            raise ValueError('cancel_fd must be an int file descriptor or None')
        try:
            cancel_fd = cancel_fd.fileno()
        except (OSError, ValueError) as exc:
            raise ValueError('cancel_fd is not an open file descriptor') from exc
    if isinstance(cancel_fd, bool) or not isinstance(cancel_fd, int) or cancel_fd < 0:
        raise ValueError('cancel_fd must be a non-negative file descriptor')
    try:
        stat_result = os.fstat(cancel_fd)
    except OSError as exc:
        raise ValueError('cancel_fd is not an open file descriptor') from exc
    if not stat.S_ISFIFO(stat_result.st_mode):
        raise ValueError('cancel_fd must be the read end of an anonymous pipe')
    return cancel_fd


def _validate_wait_timeout(timeout):
    if timeout is None:
        return None
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise ValueError('timeout must be None or a real number of seconds')
    value = float(timeout)
    if value != value or value in (float('inf'), float('-inf')):
        raise ValueError('timeout must be a finite real number')
    if not 0 <= value <= WAIT_TIMEOUT_MAX:
        raise ValueError('timeout must be between 0 and %d seconds'
                         % WAIT_TIMEOUT_MAX)
    return value


def _decide_wait_take(canonical_paths):
    """Atomic priority decision over all watched queues.

    Locks every queue file once, in a canonical order that is independent of
    the caller's priority, so concurrent waiters cannot deadlock.  With all
    locks held it re-evaluates each queue head in priority order and takes
    one task from the first non-empty queue.  A corrupt head raises
    :class:`CorruptQueue` without consuming anything (lower-priority intact
    queues stay untouched).  Returns ``(index, payload)`` or ``None``.
    """
    ordered = sorted(canonical_paths)
    streams = []
    try:
        for path in ordered:
            stream = open(path, 'r+b')
            streams.append(stream)
            fcntl.flock(stream, fcntl.LOCK_EX)
        # Re-validate the mapping under the locks we actually hold.
        mappings = []
        try:
            for stream in streams:
                size = os.fstat(stream.fileno()).st_size
                if size < HEADER.size:
                    raise CorruptQueue('missing header')
                mappings.append(mmap.mmap(stream.fileno(), size))
            by_path = {}
            for path, stream, mapped in zip(ordered, streams, mappings):
                by_path[path] = (stream, mapped)
            for index, path in enumerate(canonical_paths):
                _stream, mapped = by_path[path]
                capacity, max_payload, head, count = _geometry_of(mapped)
                if count == 0:
                    continue
                payload = _slot_payload(mapped, head, capacity, max_payload)
                HEADER.pack_into(mapped, 0, MAGIC, capacity, max_payload,
                                 (head + 1) % capacity, count - 1)
                return index, payload
            return None
        finally:
            for mapped in mappings:
                mapped.close()
    finally:
        for stream in streams:
            try:
                fcntl.flock(stream, fcntl.LOCK_UN)
            finally:
                stream.close()


def wait_take(paths, timeout=None, *, cancel_fd=None, checkpoint=None):
    """Block until one of the local *paths* has a task, then take it.

    See the module README for the full contract; in short the call re-checks
    every queue head in the caller's priority order each time a decision is
    made, atomically with respect to ordinary :meth:`Queue.put`/:meth:`Queue.take`
    and other ``wait_take`` calls, and sleeps on OS notifications (per-queue
    waiter FIFOs), the cancel pipe or the monotonic deadline rather than
    polling.  Returns ``(index, payload)``, ``None`` on timeout, or raises
    :class:`WaitCancelled` without consuming anything.
    """
    if not isinstance(paths, (list, tuple)):
        raise ValueError('paths must be a list or tuple of queue paths')
    if not 1 <= len(paths) <= WAIT_SOURCES_MAX:
        raise ValueError('paths must contain between 1 and %d queues'
                         % WAIT_SOURCES_MAX)
    if checkpoint is not None and not callable(checkpoint):
        raise ValueError('checkpoint must be callable or None')
    cancel_fd = _validate_cancel_fd(cancel_fd)
    timeout_value = _validate_wait_timeout(timeout)

    canonical_paths = []
    seen = set()
    for raw in paths:
        if isinstance(raw, (str, os.PathLike)):
            canonical = _canonical(raw)
        else:
            raise ValueError('each path must be str or os.PathLike')
        if canonical in seen:
            raise ValueError('duplicate queue path: %s' % raw)
        seen.add(canonical)
        canonical_paths.append(canonical)
        if not os.path.isfile(canonical):
            raise FileNotFoundError(canonical)
    # Opening each mapping validates the geometry and the on-disk format for
    # every watched queue before any waiter slot is reserved.
    for canonical in canonical_paths:
        _read_geometry(canonical)
        _reject_when_managed_or_special(canonical)

    deadline = None if timeout_value is None else time.monotonic() + timeout_value
    first_round = True
    registrations = []
    try:
        # Register before the first decision so a put landing after the empty
        # check but before the first sleep still has a live FIFO to signal.
        for canonical in canonical_paths:
            registrations.append(_acquire_wait_slot(_wait_dir(canonical)))
        while True:
            if cancel_fd is not None:
                readable, _flags = _poll_fd(cancel_fd, 0)
                if readable:
                    raise WaitCancelled('cancel pipe is readable or at EOF')
            if not first_round and deadline is not None \
                    and time.monotonic() >= deadline:
                return None
            decision = _decide_wait_take(canonical_paths)
            if decision is not None:
                for _fifo, read_fd, _keep in registrations:
                    _drain_fd(read_fd)
                return decision
            # No work: release nothing but the queue locks (already released
            # inside _decide_wait_take) and sleep on OS events.
            if checkpoint is not None:
                checkpoint('waiting')
            if cancel_fd is not None:
                readable, _flags = _poll_fd(cancel_fd, 0)
                if readable:
                    raise WaitCancelled('cancel pipe is readable or at EOF')
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                poll_timeout = min(remaining, WAIT_TIMEOUT_MAX) * 1000.0
            else:
                poll_timeout = None
            poller = select.poll()
            for _fifo, read_fd, _keep in registrations:
                poller.register(read_fd, select.POLLIN)
            if cancel_fd is not None:
                poller.register(cancel_fd,
                                select.POLLIN | select.POLLHUP | select.POLLERR)
            events = poller.poll(poll_timeout)
            if cancel_fd is not None and any(fd == cancel_fd for fd, _ in events):
                raise WaitCancelled('cancel pipe is readable or at EOF')
            if events:
                # A queue notification: drain our own FIFO(s) so repeated
                # notifications stay level-triggered, then re-decide.
                for _fifo, read_fd, _keep in registrations:
                    _drain_fd(read_fd)
                if checkpoint is not None:
                    checkpoint('notified')
            first_round = False
    finally:
        for fifo, read_fd, keep_fd in registrations:
            _release_wait_slot(fifo, read_fd, keep_fd)


def _poll_fd(fd, timeout_ms):
    """Return ``(readable, flags)`` for one descriptor without blocking."""
    poller = select.poll()
    poller.register(fd, select.POLLIN | select.POLLHUP | select.POLLERR)
    events = poller.poll(timeout_ms)
    if not events:
        return False, 0
    _woken_fd, flags = events[0]
    return True, flags


# ---------------------------------------------------------------------------
# Directory layout, registry and locks
# ---------------------------------------------------------------------------

def _dq_dir(root):
    return os.path.join(root, DQ_DIRNAME)


def _registry_path(root):
    return os.path.join(_dq_dir(root), REGISTRY_NAME)


def _tx_base(root):
    return os.path.join(_dq_dir(root), TX_DIRNAME)


def root_for_path(path):
    return os.path.dirname(os.path.abspath(os.fspath(path)))


def managed_root_for_path(path):
    """Return the managed root directory if *path* belongs to an attached one."""
    root = root_for_path(path)
    if os.path.isfile(_registry_path(root)):
        return root
    return None


def _validate_names(names):
    if isinstance(names, (str, bytes)) or not isinstance(names, (list, tuple)):
        raise ValueError('names must be a list or tuple of file names')
    if not 2 <= len(names) <= 16:
        raise ValueError('names must contain between 2 and 16 entries')
    result = []
    seen = set()
    for name in names:
        if not isinstance(name, str) or _NAME_RE.fullmatch(name) is None:
            raise ValueError('invalid queue name: %r' % (name,))
        if name in seen:
            raise ValueError('duplicate queue name: %r' % (name,))
        seen.add(name)
        result.append(name)
    return result


def _validate_name_sequence(value, known, minimum, maximum, label):
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
        raise ValueError('%s must be a list or tuple of queue names' % label)
    if not minimum <= len(value) <= maximum:
        raise ValueError('%s must contain %d..%d entries' % (label, minimum, maximum))
    result = []
    seen = set()
    for name in value:
        if not isinstance(name, str) or name not in known:
            raise ValueError('%s references an unregistered queue: %r' % (label, name))
        if name in seen:
            raise ValueError('%s contains duplicate queue name: %r' % (label, name))
        seen.add(name)
        result.append(name)
    return result


def _fsync_directory(path):
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _write_bytes_fsync(path, data):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_json_atomic(path, payload):
    data = json.dumps(payload, separators=(',', ':')).encode('utf-8')
    tmp = path + '.tmp'
    _write_bytes_fsync(tmp, data)
    os.replace(tmp, path)


def _load_registry(root):
    path = _registry_path(root)
    try:
        with open(path, 'rb') as stream:
            payload = json.loads(stream.read().decode('utf-8'))
    except (OSError, ValueError) as exc:
        raise ValueError('dispatcher registry is missing or unreadable: %s' % root) from exc
    if not isinstance(payload, dict) or payload.get('version') != REGISTRY_VERSION:
        raise ValueError('invalid dispatcher registry in %s' % root)
    names = _validate_names(payload.get('names'))
    return names


@contextmanager
def directory_lock(root):
    """Exclusive cross-process lock serializing all dispatch/queue batches."""
    dq = _dq_dir(root)
    os.makedirs(dq, exist_ok=True)
    fd = os.open(os.path.join(dq, LOCK_NAME), os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


# ---------------------------------------------------------------------------
# Group specification validation and snapshot
# ---------------------------------------------------------------------------

def _parse_groups(groups, known_names):
    if isinstance(groups, (str, bytes)) or not isinstance(groups, (list, tuple)):
        raise ValueError('groups must be a list or tuple of triples')
    if not 1 <= len(groups) <= 8:
        raise ValueError('dispatch accepts between 1 and 8 groups')
    parsed = []
    group_numbers = set()
    used_sources = set()
    for item in groups:
        if not isinstance(item, (list, tuple)) or len(item) != 3:
            raise ValueError('each group must be a (group, sources, destinations) triple')
        group, sources, destinations = item
        if type(group) is not int or isinstance(group, bool) or not 1 <= group <= 255:
            raise ValueError('group number must be an integer in 1..255')
        if group in group_numbers:
            raise ValueError('duplicate group number: %d' % group)
        group_numbers.add(group)
        srcs = _validate_name_sequence(sources, known_names, 1, 8, 'sources')
        dsts = _validate_name_sequence(destinations, known_names, 1, 4, 'destinations')
        for name in srcs:
            if name in used_sources:
                raise ValueError(
                    'queue %r appears as a source more than once in the batch' % name)
            used_sources.add(name)
        parsed.append((group, srcs, dsts))
    return parsed


def _snapshot(root, names, parsed):
    geometry = {}
    for name in names:
        geometry[name] = _read_geometry(os.path.join(root, name))
    heads = {}
    for _group, sources, _destinations in parsed:
        for name in sources:
            if name not in heads:
                # Validates length and checksum of every involved source head.
                heads[name] = _read_head(os.path.join(root, name))
    return geometry, heads


def _encode_result(group, source_bodies):
    parts = [bytes((group, len(source_bodies)))]
    for body in source_bodies:
        parts.append(struct.pack('!I', len(body)))
        parts.append(body)
    return b''.join(parts)


def _decode_result(blob):
    if len(blob) < 2:
        raise CorruptQueue('malformed staged result')
    group = blob[0]
    count = blob[1]
    offset = 2
    bodies = []
    for _ in range(count):
        if offset + 4 > len(blob):
            raise CorruptQueue('malformed result length prefix')
        (length,) = struct.unpack_from('!I', blob, offset)
        offset += 4
        if offset + length > len(blob):
            raise CorruptQueue('result body exceeds staged blob')
        bodies.append(bytes(blob[offset:offset + length]))
        offset += length
    if offset != len(blob):
        raise CorruptQueue('trailing bytes in staged result')
    return group, bodies


def _build_plan(parsed, geometry, heads):
    """Return the optimal selected deliveries in input group order.

    Optimization: maximize the number of selected ready groups; on ties take
    the lexicographically smallest candidate-rank vector where an unselected
    group gets rank ``len(destinations)`` (larger than every real index).
    """
    m = len(parsed)
    # options[i][0] is always the explicit "leave this group unselected".
    options = []
    blobs = {}
    for i, (group, sources, destinations) in enumerate(parsed):
        choices = [{'rank': len(destinations), 'dest': None}]
        ready = True
        for name in sources:
            head = heads[name]
            if head is None or len(head) == 0 or head[0] != group:
                ready = False
                break
        if ready:
            bodies = [heads[name][1:] for name in sources]
            blob = _encode_result(group, bodies)
            blobs[i] = blob
            max_payloads = geometry
            for rank, destination in enumerate(destinations):
                if len(blob) <= max_payloads[destination][1]:
                    choices.append({'rank': rank, 'dest': destination})
        options.append(choices)

    load = {name: geometry[name][3] for name in geometry}  # projected occupancy
    pick = [0] * m
    best = None  # (selected_count, rank_tuple, choice_indices)

    def search(index, selected_count, rank_tuple):
        nonlocal best
        if index == m:
            for name, occupancy in load.items():
                if occupancy < 0 or occupancy > geometry[name][0]:
                    return
            candidate = (selected_count, rank_tuple, tuple(pick))
            if (best is None or candidate[0] > best[0]
                    or (candidate[0] == best[0] and candidate[1] < best[1])):
                best = candidate
            return

        _group, sources, destinations = parsed[index]
        for choice_index, choice in enumerate(options[index]):
            pick[index] = choice_index
            rank = rank_tuple + (choice['rank'],)
            destination = choice['dest']
            if destination is not None:
                for name in sources:
                    load[name] -= 1
                load[destination] += 1
            search(index + 1, selected_count + (1 if destination is not None else 0), rank)
            if destination is not None:
                load[destination] -= 1
                for name in sources:
                    load[name] += 1

    search(0, 0, ())

    if best is None:
        return []
    choice_indices = best[2]
    selected = []
    for i in range(m):
        choice = options[i][choice_indices[i]]
        destination = choice['dest']
        if destination is not None:
            selected.append({
                'group': parsed[i][0],
                'sources': list(parsed[i][1]),
                'dest': destination,
                'blob': blobs[i],
            })
    return selected


# ---------------------------------------------------------------------------
# Transaction apply and recovery
# ---------------------------------------------------------------------------

def _read_journal(path):
    consumed = set()
    appended = set()
    intents = {}
    if not os.path.isfile(path):
        return consumed, appended, intents
    try:
        with open(path, 'rb') as stream:
            for line in stream:
                parts = line.rstrip(b'\r\n').split(b'|')
                try:
                    if parts[0] == b'C' and len(parts) == 3:
                        consumed.add((int(parts[1]), int(parts[2])))
                    elif parts[0] == b'A' and len(parts) == 2:
                        appended.add(int(parts[1]))
                    elif parts[0] == b'I' and len(parts) == 4:
                        intents[int(parts[1])] = (int(parts[2]), int(parts[3]))
                except ValueError:
                    # A torn tail line: the guarded operations redo safely.
                    continue
    except OSError:
        pass
    return consumed, appended, intents


def _apply_tx(root, txdir, meta):
    """Apply a committed transaction exactly-once and resumably.

    Consume phase first (so released slots are available), then append phase
    in input group order.  Consumes are content-guarded (idempotent when a
    head was already advanced).  Appends use an intent record carrying the
    pre-append geometry plus slot inspection, so a recovery interrupted
    between an append and its completion marker neither duplicates nor loses
    a result.
    """
    deliveries = meta.get('deliveries')
    if not isinstance(deliveries, list):
        raise CorruptQueue('transaction metadata has no deliveries')
    journal_path = os.path.join(txdir, JOURNAL_NAME)
    done_consumed, done_appended, intents = _read_journal(journal_path)
    journal = open(journal_path, 'ab')
    try:
        def journal_line(line):
            journal.write(line + b'\n')
            journal.flush()
            os.fsync(journal.fileno())

        # Phase 1: consume every selected group's source heads.
        for entry_index, delivery in enumerate(deliveries):
            blob_path = os.path.join(txdir, delivery['blob'])
            with open(blob_path, 'rb') as stream:
                blob = stream.read()
            group, bodies = _decode_result(blob)
            sources = delivery['sources']
            if len(bodies) != len(sources):
                raise CorruptQueue('staged result source count mismatch')
            for source_index, name in enumerate(sources):
                key = (entry_index, source_index)
                if key in done_consumed:
                    continue
                expected = bytes((group,)) + bodies[source_index]
                _guarded_consume(os.path.join(root, name), expected)
                journal_line(b'C|%d|%d' % key)

        # Phase 2: append results in input group order (per-destination order
        # therefore follows the caller's group order).
        for entry_index, delivery in enumerate(deliveries):
            if entry_index in done_appended:
                continue
            blob_path = os.path.join(txdir, delivery['blob'])
            with open(blob_path, 'rb') as stream:
                blob = stream.read()
            destination_path = os.path.join(root, delivery['dest'])

            if entry_index in intents:
                h0, c0 = intents[entry_index]
                state = _inspect_append_state(destination_path, blob, h0, c0)
                if state in ('done', 'repaired'):
                    journal_line(b'A|%d' % entry_index)
                    done_appended.add(entry_index)
                    continue
                # 'missing': the append never landed; run it below.

            _head, _max_payload, head, count = _read_geometry(destination_path)
            journal_line(b'I|%d|%d|%d' % (entry_index, head, count))
            _raw_put(destination_path, blob)
            journal_line(b'A|%d' % entry_index)
            done_appended.add(entry_index)
    finally:
        journal.close()


def _recover_locked(root):
    """Finish or roll back every transaction in *root*. Caller holds dir lock."""
    tx_base = _tx_base(root)
    if not os.path.isdir(tx_base):
        return
    try:
        tx_ids = sorted(os.listdir(tx_base))
    except OSError:
        return
    for tx_id in tx_ids:
        txdir = os.path.join(tx_base, tx_id)
        if not os.path.isdir(txdir):
            continue
        meta = None
        meta_path = os.path.join(txdir, META_NAME)
        if os.path.isfile(meta_path):
            try:
                with open(meta_path, 'rb') as stream:
                    meta = json.loads(stream.read().decode('utf-8'))
            except (OSError, ValueError):
                meta = None
        if not isinstance(meta, dict) or meta.get('state') != 'committed':
            # No commit decision was ever made: prepare only wrote auxiliary
            # files, so dropping the transaction directory restores the exact
            # pre-batch queue state.
            shutil.rmtree(txdir, ignore_errors=True)
            continue
        _apply_tx(root, txdir, meta)
        shutil.rmtree(txdir, ignore_errors=True)
    try:
        os.rmdir(tx_base)
    except OSError:
        pass


def recover(root):
    """Public recovery entry: process unfinished dispatcher transactions."""
    root = os.path.abspath(os.fspath(root))
    if not os.path.isfile(_registry_path(root)):
        return
    with directory_lock(root):
        _recover_locked(root)


# ---------------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------------

_CURRENT_DISPATCHER = None


class Dispatcher:
    """Attach to a managed directory and run grouped batch dispatches."""

    def __init__(self, root):
        self.root = os.path.abspath(os.fspath(root))
        self.names = _load_registry(self.root)
        # Opening a Dispatcher must recover an interrupted batch first.
        recover(self.root)
        global _CURRENT_DISPATCHER
        _CURRENT_DISPATCHER = self

    @staticmethod
    def create(root, names):
        """Initialize the dedicated directory and register *names*.

        Queue mapping files are expected to already exist (created with
        :meth:`Queue.create`, possibly carrying messages).  Missing files are
        created with conservative default geometry so the directory is
        usable either way.  Initialization is a one-time, no-concurrent-worker
        step; reopening uses :class:`Dispatcher`.
        """
        root = os.path.abspath(os.fspath(root))
        validated_names = _validate_names(names)
        os.makedirs(root, exist_ok=True)
        os.makedirs(_dq_dir(root), exist_ok=True)
        registry = _registry_path(root)
        if os.path.exists(registry):
            existing = _load_registry(root)
            if existing != validated_names:
                raise ValueError(
                    'dispatcher at %s is already initialized with different names' % root)
        else:
            for name in validated_names:
                queue_path = os.path.join(root, name)
                if os.path.exists(queue_path):
                    # Make sure the original mapping is a readable queue.
                    _read_geometry(queue_path)
                    if _lease_state_exists(queue_path):
                        # Lease mode owns the slot accounting of this queue;
                        # attaching a dispatcher would bypass the ledger.
                        raise ValueError(
                            'queue %r has lease mode enabled' % name)
                else:
                    Queue.create(queue_path, DEFAULT_CAPACITY, DEFAULT_MAX_PAYLOAD)
            _write_json_atomic(registry, {
                'version': REGISTRY_VERSION,
                'names': validated_names,
            })
            _fsync_directory(_dq_dir(root))
            _fsync_directory(root)
        dispatcher = Dispatcher(root)
        return dispatcher

    def dispatch(self, groups, *, checkpoint=None):
        return _run_dispatch(self.root, self.names, groups, checkpoint)


def _new_tx_id():
    return '%d-%x-%s' % (os.getpid(), time.time_ns(), os.urandom(3).hex())


def _run_dispatch(root, names, groups, checkpoint):
    parsed = _parse_groups(groups, names)
    if checkpoint is not None and not callable(checkpoint):
        raise TypeError('checkpoint must be callable or None')

    with directory_lock(root):
        # A previous process may have died inside a checkpoint or apply.
        _recover_locked(root)

        # One consistent snapshot of all involved source heads/geometries.
        geometry, heads = _snapshot(root, names, parsed)
        selected = _build_plan(parsed, geometry, heads)
        if not selected:
            return ()

        tx_id = _new_tx_id()
        txdir = os.path.join(_tx_base(root), tx_id)
        os.makedirs(txdir, exist_ok=False)

        deliveries_meta = []
        for index, delivery in enumerate(selected):
            blob_name = 'r%d.bin' % index
            _write_bytes_fsync(os.path.join(txdir, blob_name), delivery['blob'])
            deliveries_meta.append({
                'group': delivery['group'],
                'sources': list(delivery['sources']),
                'dest': delivery['dest'],
                'blob': blob_name,
                'rlen': len(delivery['blob']),
            })

        meta = {
            'version': 1,
            'id': tx_id,
            'state': 'prepared',
            'deliveries': deliveries_meta,
        }
        _write_json_atomic(os.path.join(txdir, META_NAME), meta)
        _fsync_directory(txdir)

        # Boundary 1: result bodies are staged on local disk; no queue mutation
        # or commit decision exists yet.  A process exit here rolls the whole
        # batch back by deleting the transaction directory.
        if checkpoint is not None:
            checkpoint('prepared')

        # Atomic commit decision: the state replacement is the cross-process
        # recoverable decision.  Every staged blob is already fsynced.
        meta['state'] = 'committed'
        _write_json_atomic(os.path.join(txdir, META_NAME), meta)
        _fsync_directory(txdir)

        # Boundary 2: the decision is durable but the caller has not received
        # the result yet.  A process exit here is completed by recovery.
        if checkpoint is not None:
            checkpoint('committed')

        _apply_tx(root, txdir, meta)
        shutil.rmtree(txdir, ignore_errors=True)

        return tuple((item['group'], item['dest']) for item in deliveries_meta)


def dispatch(groups, *, checkpoint=None):
    """Module-level convenience entry point.

    A bare ``dispatch(groups, ...)`` call has no root argument, so it operates
    on the most recently opened or created :class:`Dispatcher` in this
    process.  Explicit code should prefer ``Dispatcher(root).dispatch(...)``.
    """
    if _CURRENT_DISPATCHER is None:
        raise ValueError(
            'no Dispatcher has been opened in this process; '
            'use Dispatcher(root).dispatch(groups, checkpoint=...)')
    return _CURRENT_DISPATCHER.dispatch(groups, checkpoint=checkpoint)
