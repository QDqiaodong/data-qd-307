# Memory-mapped local work queues with grouped dispatch

A fixed-capacity cross-process FIFO backed by a shared memory mapping
(`shared_queue.py`).

The original `Queue` API is preserved exactly:

* `Queue.create(path, capacity, max_payload)` creates the mapping file with a
  fixed slot layout.
* `Queue(path)` opens an existing file in any process.
* `put(bytes)` appends a FIFO item or raises `QueueFull`.
* `take()` copies and removes the next item, or returns `None` when empty.
  A zero-length payload is a valid item.
* An exclusive `fcntl` lock serializes each operation; a checksum or length
  failure raises `CorruptQueue` and leaves the head item in place.
* A successful `take` immediately frees the slot; wraparound keeps FIFO order.
* An independent queue can shrink its capacity in place: `begin_shrink`,
  `shrink_step` and `finish_shrink` (see "Live capacity shrink" below).

On top of that, `Dispatcher` merges messages from several source queues into
one result per group and appends the result to a candidate destination queue,
with batch capacity planning and transparent crash recovery.

## Run the checks

Python 3.9+ on POSIX with the standard library.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -B dispatch_example.py
.venv/bin/python -B shrink_example.py
```

The baseline demo output:

```text
full=rejected child=alpha reopened=beta,gamma empty=true
```

The dispatch example output ends with:

```text
empty dispatch returned: ()
dispatcher child exited at prepared (status 23)
recovered via existing Queue; east head = b'\x01east-body'
re-dispatch after recovery: ((1, 'west'), (2, 'east'))
example OK
```

The shrink example ends with:

```text
begin_shrink returned: None
put rejected at the old capacity: yes
put rejected at exactly the target: yes
child step: (1, False)
migration ready; head is still b'A'
file length after switch: 456 -> 384
managed queue refused shrink: reason=managed_queue
shrink example OK
```

## Live capacity shrink

`Queue.create` fixes a capacity for the life of the mapping.  An independent
queue (one whose directory was **not** attached with `Dispatcher.create`) can
now shrink that capacity while producers and consumers keep running.  This
section is a runnable example (`shrink_example.py`): admission is limited
immediately, migration advances in short calls, and another process can pick
up the same migration between calls.

```python
from shared_queue import Queue, QueueFull, ShrinkError

queue = Queue('/var/run/my-queue')     # any process may hold its own object
operator = Queue('/var/run/my-queue')  # the shrink caller may differ

operator.begin_shrink(5)               # 1 <= target < current capacity
# Admission is limited by the target from this point on:
try:
    queue.put(b'item')
except QueueFull:
    ...                                # even if the old file has free slots
# Items accepted before `begin_shrink` stay in FIFO order:
head = queue.peek()                    # unchanged until a consumer takes it
queue.take()

while True:                            # each call moves at most max_moves items
    moved, ready = operator.shrink_step(1)   # (0: backlog/ready, 1..32)
    if ready:
        break

operator.finish_shrink()               # True once the file is switched
```

Semantics:

* `begin_shrink(target_capacity)` returns `None`.  `target_capacity` must be
  an `int` (not `bool`) smaller than the current capacity; otherwise it raises
  `ValueError`.  A second concurrent attempt on the same path raises
  `ShrinkError` with `.reason == 'active'`.  Calling any of the three shrink
  entry points on a queue attached with `Dispatcher.create` raises
  `ShrinkError` with `.reason == 'managed_queue'`.
* `shrink_step(max_moves)` (`1 <= max_moves <= 32`, no booleans) returns
  `(moved, ready)`.  `moved` counts the writes that relocated still-queued
  items to their new physical location (an empty payload counts too) and never
  exceeds `max_moves`.  While the live count is above the target it returns
  `(0, False)` so consumers can catch up.  Once the count is at or below the
  target each call makes progress, and at most `3 * old_capacity` calls of
  `shrink_step(1)` reach readiness.
* `finish_shrink()` re-checks readiness at its own call boundary.  If work
  remains (including a backlog or a not-yet-relocated message) it returns
  `False` and keeps the old mapping length and progress; otherwise it switches
  the file atomically and returns `True`.  The resulting file is a valid
  `LOCALQ01` mapping of exactly the target geometry, keeps `max_payload`, and
  is the same length as a freshly created target-capacity queue.  Until that
  switch the original path keeps its old logical length.
* With no shrink in progress, `shrink_step` and `finish_shrink` raise
  `ShrinkError` with `.reason == 'no_shrink'`.
* A bad message found while relocating raises `CorruptQueue`; the item is not
  dropped or reordered and no new capacity is published.

Any process may drive the steps: migration state lives beside the queue file,
keyed by the canonical path, so an operator process may exit between calls and
another one (or a plain `Queue(path)`) continues from the same progress.  The
stage is a valid target-geometry mapping of its own; a step copies one live
message into the next stage slot, so the counted moves are real writes to new
physical locations (including empty messages).  Switching is done by holding
the queue's exclusive `fcntl` lock and atomically replacing the path with the
stage file; an operation that was already waiting on the old inode notices the
new inode and retries on the switched file, so no success can land on the
detached mapping.  A `Queue` object opened before the shrink keeps working
after it; only the capacity changes, and smaller, further shrinks can start
right away.

Auxiliary migration files (a small state file under the queue's path and the
stage mapping, which is exactly the target mapping length) are cleaned up on
success.  Their total logical size therefore never exceeds the target mapping
length plus a small constant, well inside the 1 MiB allowance.


## Grouped dispatch

Queue files are created first with the original `Queue.create` (any
`capacity` / `max_payload`, and they may already contain messages).  Then
initialize the dedicated directory once:

```python
from shared_queue import Dispatcher, Queue

root = '/var/run/my-pipeline'          # dedicated local directory
names = ['a', 'east', 'west', 'b']     # 2..16 distinct file names
Dispatcher.create(root, names)         # one-time attach; files already exist
dispatcher = Dispatcher(root)          # reopen from any process
```

A group message is a byte string whose first byte is the group number
(`1..255`); the remaining bytes are the piece body (may be empty).  A group
is ready only when every source's **current head** is non-empty, has a
non-zero length and its first byte equals the group number.  Empty queues,
zero-length messages and wrong group bytes leave the group pending; skipped
groups never look past their head.

A dispatch takes 1..8 groups in caller priority order:

```python
groups = [
    (1, ['a', 'east'], ['east', 'west']),  # group, ordered sources, pref. dests
    (2, ['west', 'b'], ['east']),
]
result = dispatcher.dispatch(groups)
# -> ((1, 'west'), (2, 'east'))
```

Each result is `group byte | source-count byte |` for every source in order:
`uint32 big-endian body length | body`.  The planner maximizes the number of
ready groups delivered under the end-of-batch occupancy rule
(`occupancy - consumed sources + routed results <= capacity` for every queue,
so slots released by the same batch can be reused by its results).  Ties are
broken by the lexicographically smallest candidate-rank vector in input group
order (an unselected group ranks after all its candidates).  When nothing is
deliverable the call returns `()`; no checkpoint is invoked in that case.

### Minimal runnable example

The following script is self-contained (it creates its queues under a
temporary directory).  It attaches already-created queues, shows the empty
return, and shows a long-lived `Queue` worker recovering an interrupted
dispatcher:

```python
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from shared_queue import Dispatcher, Queue

with tempfile.TemporaryDirectory() as td:
    root = Path(td) / 'pipeline'
    root.mkdir()

    # 1) Queues already exist (created by the original Queue.create,
    #    possibly carrying messages written by producers).
    Queue.create(root / 'q1', 8, 256)
    Queue.create(root / 'q2', 8, 256)

    # 2) Attach the directory once; reopen with Dispatcher(root) later.
    dispatcher = Dispatcher.create(str(root), ['q1', 'q2'])

    # 3) Nothing is ready yet -> the documented empty result.
    print(dispatcher.dispatch([(1, ['q1'], ['q2'])]))   # ()

    # Producers put group pieces with the group number as first byte.
    Queue(str(root / 'q1')).put(b'\x01hello')

    # 4) Deliver: one group, one source, preferred destination q2.
    print(dispatcher.dispatch([(1, ['q1'], ['q2'])]))     # ((1, 'q2'),)
    print(Queue(str(root / 'q2')).take())
    # b'\x01\x01\x00\x00\x00\x05hello'

# Worker continuation after a dispatcher process exits:
# Any Queue(path).put/take/peek (and Queue(path) construction, and
# Dispatcher(root)) first finishes an unfinished transaction in that
# directory, under a directory-wide POSIX lock:
#   * a batch that never reached the commit decision is rolled back
#     (staged files removed, source heads untouched);
#   * a committed batch is applied exactly once, resumably.
# An already-open Queue instance needs no reopen: its next operation runs
# the recovery.  See dispatch_example.py for a real two-process exit demo
# (driven by crash_driver.py with checkpoints that call os._exit).
```

A module-level convenience `dispatch(groups, *, checkpoint=None)` is also
provided; it operates on the most recently opened/created `Dispatcher` in the
process.  Explicit code should prefer `Dispatcher(root).dispatch(...)`.

## Checkpoints and crash recovery

`dispatch(groups, *, checkpoint=None)` accepts an optional callable receiving
the stage name.  For every batch that will deliver, it is called once with
`'prepared'` and once with `'committed'`, in order:

* `prepared` — at least one result body has been staged in a local file under
  `root/.dq/tx/<txid>/`; no commit decision exists yet.  Exiting here (or the
  checkpoint raising) leaves a `prepared` transaction that recovery removes,
  restoring the exact pre-batch queue state.
* `committed` — the commit decision is durable (atomic metadata replace plus
  directory fsync); the caller has not received the return value yet.
  Exiting here leaves a `committed` transaction that the next
  `Queue`/`Dispatcher` operation in the directory applies exactly once:
  source heads are consumed with content checks and results are appended in
  input group order, journaled step by step so interrupted recovery is safe.

The checkpoint may call `os._exit` to simulate a real process crash; it must
not re-enter the queues.  If it raises, the original exception propagates and
the next recovery follows the guarantees of the stage reached.

All auxiliary files live inside `root` under `.dq/`
(`registry.json`, `global.lock`, and `tx/` transactions).  Their total logical
size stays small: only the compact registry/lock/journal plus the staged
result byte strings (the exact payloads appended to the destination queues).
No queue mapping file is resized or copied, and the original
`capacity`, `max_payload` and mapping length are preserved.

## Concurrency

Every `Queue.put`/`take`/`peek` on a queue in an attached directory and every
`Dispatcher.dispatch` serializes through `root/.dq/global.lock`; the
per-queue file locks from the original implementation are still taken for each
slot operation.  Ordinary workers and dispatchers can run in different
processes at the same time; each queue operation linearizes against the batch
boundary and sees either the pre-commit or post-commit state.  Multiple
`dispatch` calls in the same directory obey the same boundary.  Queues in
directories without a registry behave exactly as the baseline implementation.

The verification suite (`test_dispatch.py`) covers the full-ring cross-routing
scenario from the task brief, the missing-piece comparison, real child-process
exits at both checkpoints with auxiliary-size measurements (including a
mapping file larger than 1 MiB), recovery from a pre-existing `Queue`
instance, append ordering, priority contention for one free slot,
`max_payload`/capacity fallback, corrupt-head rejection, parameter validation,
checkpoint exceptions, resumable apply journaling and threaded workers.
