#!/usr/bin/env python3
"""Live capacity shrink for an independent memory-mapped queue.

Shows:
  1. admission being limited by the new target immediately after
     ``begin_shrink`` while previously accepted messages stay consumable;
  2. migration proceeding in small ``shrink_step`` calls (one move each)
     without changing the old file length until the final ``finish_shrink``;
  3. continuation from another process between two calls (a child process
     performs one step and exits, the parent resumes the same migration).

Run:  python3 -B shrink_example.py
"""
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from shared_queue import Queue, QueueFull, ShrinkError

PROJECT = Path(__file__).resolve().parent


def build_wrapped(path):
    """Fill a capacity-6 queue so it wraps: head at slot 2, six live items."""
    Queue.create(str(path), 6, 64)
    queue = Queue(str(path))
    queue.put(b'f0')
    queue.put(b'f1')
    queue.take()
    queue.take()
    for message in (b'pre', b'A', b'B', b'C', b'D', b'E'):
        queue.put(message)
    return queue


def main():
    with TemporaryDirectory(prefix='dq-shrink-') as temp:
        path = Path(temp) / 'queue'
        queue = build_wrapped(path)
        old_size = path.stat().st_size

        # Any process may drive the shrink; this one is the operator.
        operator = Queue(str(path))
        result = operator.begin_shrink(5)
        print('begin_shrink returned: %r' % (result,))
        assert result is None

        # Admission now follows the target even though the old file still
        # has a free physical slot (six live messages, target five).
        try:
            queue.put(b'blocked')
        except QueueFull:
            print('put rejected at the old capacity: yes')
        else:
            raise AssertionError('admission ignored the shrink target')

        # Accepted messages remain available in FIFO order.
        assert queue.take() == b'pre'
        try:
            queue.put(b'blocked')
        except QueueFull:
            print('put rejected at exactly the target: yes')
        else:
            raise AssertionError('admission ignored the shrink target')

        # A separate process may perform a step and exit; the state travels
        # through the queue's path, not through this Queue object.
        child_code = (
            'import sys; from shared_queue import Queue; '
            'print(Queue(sys.argv[1]).shrink_step(1))'
        )
        child = subprocess.run(
            [sys.executable, '-B', '-c', child_code, str(path)],
            capture_output=True, text=True, timeout=30, cwd=str(PROJECT))
        if child.returncode != 0:
            print(child.stderr)
            return 1
        print('child step: %s' % child.stdout.strip())
        assert path.stat().st_size == old_size

        # Finish the migration one move at a time in this process.
        while True:
            moved, ready = operator.shrink_step(1)
            assert moved <= 1
            assert path.stat().st_size == old_size
            if ready:
                break
        print('migration ready; head is still %r' % (queue.peek(),))

        # ``finish_shrink`` re-checks at its own boundary and switches the
        # file atomically; objects opened earlier keep working.
        assert operator.finish_shrink() is True
        new_size = path.stat().st_size
        print('file length after switch: %d -> %d' % (old_size, new_size))
        assert new_size < old_size

        # New work can be admitted again and zero-length items are still slots.
        assert Queue(str(path)).take() == b'A'
        assert Queue(str(path)).take() == b'B'
        queue.put(b'')
        queue.put(b'next')

        # FIFO order across the switch: the remaining older items first, then
        # the newly accepted empty item and ``next``.
        assert Queue(str(path)).take() == b'C'
        assert Queue(str(path)).take() == b'D'
        assert Queue(str(path)).take() == b'E'
        assert Queue(str(path)).take() == b''
        assert Queue(str(path)).take() == b'next'
        assert Queue(str(path)).take() is None

        # A managed directory refuses shrink calls up front.
        managed_root = Path(temp) / 'managed'
        managed_root.mkdir()
        Queue.create(str(managed_root / 'm'), 4, 64)
        from shared_queue import Dispatcher
        Dispatcher.create(str(managed_root), ['m', 'n'])
        try:
            Queue(str(managed_root / 'm')).begin_shrink(2)
        except ShrinkError as exc:
            print('managed queue refused shrink: reason=%s' % exc.reason)
        else:
            raise AssertionError('managed queue accepted a shrink')

    print('shrink example OK')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
