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
"""

import fcntl
import json
import mmap
import os
import re
import shutil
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


# ---------------------------------------------------------------------------
# Low level mapping helpers (the original Queue path, factored out so the
# transaction apply can use the same locked slot operations)
# ---------------------------------------------------------------------------

@contextmanager
def _mapped(path):
    """Open *path* r+b, take the exclusive file lock and mmap it."""
    stream = open(path, 'r+b')
    mapped = None
    try:
        fcntl.flock(stream, fcntl.LOCK_EX)
        size = os.fstat(stream.fileno()).st_size
        if size < HEADER.size:
            raise CorruptQueue('missing header')
        mapped = mmap.mmap(stream.fileno(), size)
        yield mapped
    finally:
        if mapped is not None:
            mapped.close()
        fcntl.flock(stream, fcntl.LOCK_UN)
        stream.close()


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


def _raw_put(path, payload):
    if not isinstance(payload, bytes):
        raise ValueError('payload must be bytes')
    with _mapped(path) as mapped:
        capacity, max_payload, head, count = _geometry_of(mapped)
        if len(payload) > max_payload:
            raise ValueError('payload exceeds slot capacity')
        if count == capacity:
            raise QueueFull('all slots occupied')
        position = HEADER.size + (head + count) % capacity * (SLOT.size + max_payload)
        SLOT.pack_into(mapped, position, len(payload), zlib.crc32(payload))
        begin = position + SLOT.size
        mapped[begin:begin + len(payload)] = payload
        HEADER.pack_into(mapped, 0, MAGIC, capacity, max_payload, head, count + 1)


def _raw_take(path):
    with _mapped(path) as mapped:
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

    def __init__(self, path):
        self.path = os.fspath(path)
        root = managed_root_for_path(self.path)
        if root is not None:
            # Opening an attached queue must finish any unfinished dispatch.
            recover(root)
        with self._mapping() as mapped:
            self._geometry(mapped)

    @contextmanager
    def _mapping(self):
        with open(self.path, 'r+b') as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            size = os.fstat(stream.fileno()).st_size
            if size < HEADER.size:
                raise CorruptQueue('missing header')
            with mmap.mmap(stream.fileno(), size) as mapped:
                yield mapped

    @staticmethod
    def _geometry(mapped):
        return _geometry_of(mapped)

    def put(self, payload):
        if not isinstance(payload, bytes):
            raise ValueError('payload must be bytes')
        root = managed_root_for_path(self.path)
        if root is None:
            _raw_put(self.path, payload)
            return
        with directory_lock(root):
            _recover_locked(root)
            _raw_put(self.path, payload)

    def take(self):
        root = managed_root_for_path(self.path)
        if root is None:
            return _raw_take(self.path)
        with directory_lock(root):
            _recover_locked(root)
            return _raw_take(self.path)

    def peek(self):
        """Return the current head payload without consuming it.

        Returns ``None`` for an empty queue.  Like :meth:`take` it first
        performs pending dispatcher recovery in a managed directory.
        """
        root = managed_root_for_path(self.path)
        if root is None:
            return _read_head(self.path)
        with directory_lock(root):
            _recover_locked(root)
            return _read_head(self.path)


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
