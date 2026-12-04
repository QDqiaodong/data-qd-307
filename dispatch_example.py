#!/usr/bin/env python3
"""Minimal runnable example for the grouped dispatcher.

Shows:
  1. attaching queue files that were already created with Queue.create
     (and may already hold messages) through Dispatcher.create;
  2. handling a dispatch that has no deliverable group (returns ``()``);
  3. a long-lived ordinary Queue instance transparently recovering an
     interrupted dispatch after the dispatcher process exits, followed by
     a successful re-dispatch.

Run:  python3 -B dispatch_example.py
"""
import subprocess
import sys
import tempfile
from pathlib import Path
from tempfile import TemporaryDirectory

from shared_queue import Dispatcher, Queue

PROJECT = Path(__file__).resolve().parent
NAMES = ['a', 'east', 'west', 'b']
GROUPS = [
    (1, ['a', 'east'], ['east', 'west']),
    (2, ['west', 'b'], ['east']),
]
G1_EAST = b'\x01east-body'
G2_WEST = b'\x02west-body'


def prepare_ring(root: Path) -> None:
    """Create the four original mapping files and the full-ring data."""
    root.mkdir(parents=True, exist_ok=True)
    Queue.create(str(root / 'a'), 8, 256)
    Queue.create(str(root / 'b'), 8, 256)
    Queue.create(str(root / 'east'), 4, 64)
    Queue.create(str(root / 'west'), 4, 64)

    Queue(str(root / 'a')).put(b'\x01a-body')
    east = Queue(str(root / 'east'))
    east.put(G1_EAST)
    for i in range(3):
        east.put(('e-ord-%d' % i).encode())  # east is full

    west = Queue(str(root / 'west'))
    west.put(G2_WEST)
    for i in range(3):
        west.put(('w-ord-%d' % i).encode())  # west is full

    Queue(str(root / 'b')).put(b'\x02b-body')


def main() -> int:
    with TemporaryDirectory(prefix='dq-example-') as temp:
        temp = Path(temp)

        # --- 1. Attach already-created queues -------------------------------
        root = temp / 'work'
        root.mkdir()
        for name, capacity, payload in [('q1', 4, 64), ('q2', 4, 64)]:
            Queue.create(str(root / name), capacity, payload)
        dispatcher = Dispatcher.create(str(root), ['q1', 'q2'])

        # --- 2. No group is complete yet -> empty tuple, no checkpoint calls
        outcome = dispatcher.dispatch([(1, ['q1'], ['q2'])])
        print('empty dispatch returned: %r' % (outcome,))
        assert outcome == ()

        # --- 3. Crash recovery from an existing ordinary Queue instance ------
        crash_root = temp / 'ring'
        prepare_ring(crash_root)
        Dispatcher.create(str(crash_root), NAMES)

        # A worker process/thread already holds this Queue object when the
        # dispatcher child is killed at the "prepared" checkpoint.
        worker_east = Queue(str(crash_root / 'east'))

        report_prefix = temp / 'crash-report'
        child = subprocess.run(
            [sys.executable, '-B', str(PROJECT / 'crash_driver.py'),
             str(crash_root), 'prepared', str(report_prefix)],
            capture_output=True, timeout=60, cwd=str(PROJECT))
        if child.returncode != 23:
            print(child.stderr.decode('utf-8', 'replace'))
            return 1
        print('dispatcher child exited at prepared (status %d)' % child.returncode)

        # The next operation on the OLD Queue instance runs recovery itself:
        # the uncommitted batch is rolled back and the original head is back.
        head = worker_east.peek()
        print('recovered via existing Queue; east head = %r' % head)
        assert head == G1_EAST

        # The caller lost the first dispatch's result; dispatch again on the
        # current heads and the full ring can now be exchanged.
        result = Dispatcher(str(crash_root)).dispatch(GROUPS)
        print('re-dispatch after recovery: %r' % (result,))
        assert result == ((1, 'west'), (2, 'east'))

        east_messages = []
        queue = Queue(str(crash_root / 'east'))
        while True:
            message = queue.take()
            if message is None:
                break
            east_messages.append(message)
        print('east FIFO after delivery: ordinary messages then group-2 result')
        print('  last message starts with group/count bytes: %r'
              % (east_messages[-1][:2],))
        assert east_messages[-1][0] == 2 and east_messages[-1][1] == 2

    print('example OK')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
