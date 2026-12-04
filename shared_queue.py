"""Fixed-capacity cross-process FIFO backed by a shared memory mapping."""
import fcntl
import mmap
import os
import struct
import zlib
from contextlib import contextmanager


HEADER = struct.Struct('!8sIIII')
SLOT = struct.Struct('!II')
MAGIC = b'LOCALQ01'


class QueueFull(Exception):
    pass


class CorruptQueue(ValueError):
    pass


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
        self.path = path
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
        magic, capacity, max_payload, head, count = HEADER.unpack_from(mapped)
        if (magic != MAGIC or not 1 <= capacity <= 4096 or not 1 <= max_payload <= 65536
                or head >= capacity or count > capacity
                or len(mapped) != HEADER.size + capacity * (SLOT.size + max_payload)):
            raise CorruptQueue('invalid header or geometry')
        return capacity, max_payload, head, count

    def put(self, payload):
        if not isinstance(payload, bytes):
            raise ValueError('payload must be bytes')
        with self._mapping() as mapped:
            capacity, max_payload, head, count = self._geometry(mapped)
            if len(payload) > max_payload:
                raise ValueError('payload exceeds slot capacity')
            if count == capacity:
                raise QueueFull('all slots occupied')
            position = HEADER.size + (head + count) % capacity * (SLOT.size + max_payload)
            SLOT.pack_into(mapped, position, len(payload), zlib.crc32(payload))
            begin = position + SLOT.size
            mapped[begin:begin + len(payload)] = payload
            HEADER.pack_into(mapped, 0, MAGIC, capacity, max_payload, head, count + 1)

    def take(self):
        with self._mapping() as mapped:
            capacity, max_payload, head, count = self._geometry(mapped)
            if count == 0:
                return None
            position = HEADER.size + head * (SLOT.size + max_payload)
            length, digest = SLOT.unpack_from(mapped, position)
            if length > max_payload:
                raise CorruptQueue('invalid message length')
            begin = position + SLOT.size
            payload = mapped[begin:begin + length]
            if zlib.crc32(payload) != digest:
                raise CorruptQueue('message checksum differs')
            HEADER.pack_into(mapped, 0, MAGIC, capacity, max_payload, (head + 1) % capacity, count - 1)
            return payload
