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
* An independent queue can also be captured for audit while workers keep
  running: `start_capture`, `read_capture`, `confirm_capture` and
  `close_capture` (see "Audit capture" below).
* A worker can block over several independent queues at once without
  polling: `wait_take(paths, timeout, *, cancel_fd, checkpoint)` (see
  "Blocking waits over several queues" below).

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


## Audit capture

An independent queue (one whose directory was **not** attached with
`Dispatcher.create`) can hand a consistent view of its backlog to an audit
process while producers and consumers keep working on the same mapping:

```python
from shared_queue import (
    CaptureBackpressure, CaptureError, Queue,
)

queue = Queue('/var/run/my-queue')      # any process may hold its own object

n = queue.start_capture('audit-2026-05', 4)   # pin the n unclaimed messages
offset, items = queue.read_capture('audit-2026-05', 32)
# -> (0, (b'first', b'', ...))          # up to 32 records from the cursor
archive(items)                          # the auditor writes them out
next_offset = queue.confirm_capture('audit-2026-05', offset + len(items))
queue.close_capture('audit-2026-05')    # release everything
```

Semantics:

* `start_capture(capture_id, max_displaced)` pins the `n` messages that are
  unclaimed at that moment to fixed offsets `0..n-1` in FIFO order and
  returns `n`.  `capture_id` is 1..64 ASCII letters, digits, `_` or `-`;
  `max_displaced` is an integer in 1..8 (no booleans).  Only one capture is
  active per queue: reopening with the same id and quota returns the
  original `n` and keeps the cursor (possibly in another process), while a
  different id or quota raises `CaptureError` with `.reason == 'active'`.
  A queue with a live shrink raises `'shrinking'`; a managed queue raises
  `'managed_queue'`; a shrink started while a capture is open raises
  `ShrinkError` with `.reason == 'capture_active'`.
* `read_capture(capture_id, limit)` (`1 <= limit <= 32`) returns
  `(offset, items)`: the confirmed count and up to `limit` records starting
  there, `(n, ())` at the end.  Reading never advances the cursor.  Only
  records pinned at open time can appear — even if a worker already claimed
  them, their slot was reused, or a new message has identical bytes.  A
  zero-length record is returned like any other.  A record that fails
  validation raises `CorruptQueue` and leaves the cursor untouched.
* `confirm_capture(capture_id, offset, *, checkpoint=None)` (`0 <= offset
  <= n`) advances the confirmed cursor monotonically and returns the offset
  still awaiting archival.  Retries at or below the cursor return it without
  side effects.  Confirming to `n` releases all reserved quota at once; the
  capture stays open (reading the end) until `close_capture`.
* `close_capture(capture_id)` releases every reserved slot and removes the
  capture's side files without touching the active queue.  Reads, confirms
  and closes with no matching in-flight capture raise `CaptureError` with
  `.reason == 'not_found'`.

Slot reuse and backpressure: with capacity `C` and `n` pinned messages, the
first `C-n` successful puts land in the slots that were free at open time;
after that, puts reuse the slots of capture offsets `0..n-1` in order.  The
first reuse of a still unconfirmed offset consumes one of the
`max_displaced` reserved slots; confirming past the offset returns it;
wrapping into the same offset again (or claiming the new message in it)
consumes nothing more.  The original argument checks and `QueueFull` still
take priority, but when the active queue has room and accepting would
exceed the reserved quota, `put` raises `CaptureBackpressure` instead — the
producer can distinguish "physically full" from "the auditor is holding the
reuse slots" and retry after a confirm.  `peek`/`take` only ever see the
active FIFO; captured records are never consumed by them.

Crash boundaries: `Queue.put(payload, *, checkpoint=None)` invokes the
checkpoint with `'prepared'` (the old record is preserved in a local file,
the put not yet published — an exit here rolls the put back, quota
included) and `'published'` (the publish decision is durable — an exit
keeps the new message and the capture record exactly once) only on a
successful put that first consumes reserved quota.  `confirm_capture` calls
`checkpoint('confirmed')` when the cursor actually advances, after the
decision is durable.  A checkpoint may raise or call `os._exit`; the next
operation on the queue (from any process, including an already open `Queue`
object) recovers to the exact stage boundary.  Rejected puts and confirm
retries never call the checkpoint.

The queue mapping keeps its exact length for the life of the capture.  The
capture side files (`<queue>.dqcap-state` and `<queue>.dqcap-spill`, which
holds at most 8 displaced records) stay far below 1 MiB in total logical
size, including temporary files and anything left behind by an exited
process.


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

## Blocking waits over several queues

`wait_take(paths, timeout=None, *, cancel_fd=None, checkpoint=None)` lets a
worker sleep until one of up to 8 independent, unmanaged queues has a task,
then take exactly one.  Producers keep using the ordinary `Queue.put`; they
never wait for a worker and no polling or resident service is involved.

```python
from shared_queue import wait_take, WaitCancelled

r, w = os.pipe()                       # caller-owned anonymous pipe
while True:
    try:
        index, body = wait_take([high, low], timeout=30, cancel_fd=r)
    except WaitCancelled:
        break                          # nothing was consumed
    if index is None:                  # timeout expired with no task
        continue
    route = (high, low)[index]
    ...
```

Semantics:

* `paths` is a list or tuple of 1–8 existing ordinary independent queues,
  given as `str`/`os.PathLike`; duplicates (compared by canonical path) raise
  `ValueError`, missing files raise `FileNotFoundError`.  Queues with lease
  mode, an audit capture, an active shrink, or dispatcher management are
  refused with `ValueError` at entry.
* Every decision re-evaluates the current heads in the caller's priority
  order and takes one task from the first non-empty queue, returning
  `(index, body)` (an empty byte string is a valid task).  The decision and
  the take are one atomic operation against other `wait_take`, `put` and
  `take` calls: a corrupt head raises `CorruptQueue`, stays in place, and
  prevents lower-priority queues from being consumed.  A successful take
  releases the slot immediately.
* `timeout` is monotonic seconds: `None` waits forever; a finite real number
  must be in `0..3600` (booleans are rejected).  `timeout=0` still takes a
  task that is already present; an expired deadline returns `None` without
  taking.
* `cancel_fd` is the read end of an anonymous pipe.  When it is readable or
  at EOF at a decision point, `WaitCancelled` is raised before any take; the
  cancel bytes and every queue task stay readable.  Cancellation wins over
  both the timeout and a ready task.
* While idle the worker blocks in `poll(2)` on OS events: per-queue waiter
  FIFOs in `<queue>.dqwait/`, the cancel pipe, or the deadline.  No queue
  lock is held while sleeping, so producers and ordinary consumers are never
  blocked.  A successful `put` broadcasts one byte to every waiter FIFO of
  that queue; the notification only means "re-check", so a task stolen by
  another consumer simply sends the waiter back to sleep.  A waiter that
  stalls, is cancelled or exits never strands the other waiters, and dead
  waiters (including `SIGKILL`) are reaped automatically and do not count
  toward the limit of 32 live waiting calls per queue.
* `checkpoint(stage)` is optional and always invoked outside the queue
  locks: `'waiting'` before each event wait and `'notified'` after a queue
  event unblocks a wait and before the next decision.  An exception from the
  callback propagates to the caller with no task consumed.

## Socket broker for lease queues

Some native workers can only be reached over a Unix socket.
`queue_broker.serve(path, sources, *, send_buffer=8192)` runs one AF_UNIX
stream listener (in the calling process) in front of 1–8 existing
independent lease-mode queues, so socket workers and Python workers that
call `Queue.put`/`claim`/`ack` directly share the same tasks, capacity,
claim order and per-claim tokens.  `sources` maps names to queue paths;
`send_buffer` becomes `SO_SNDBUF` on every accepted connection.  Up to 32
connections are served concurrently, fully non-blocking: a worker that
stalls mid-body never blocks the others, and its unaccepted offers are
released (on disconnect, on the five-second accept deadline, or on service
exit) without ever occupying a live lease.  The service restarts along the
same socket path; leases already activated survive it and are reclaimed by
their original deadlines.

The wire protocol uses control frames (four-byte big-endian length plus a
UTF-8 JSON array, at most 4096 bytes per frame; frames may span several
reads/writes) with task bodies travelling separately:

```text
C: ["GET", ["high", "low"], 30000]   ttl in the lease range 1..3600000 ms
S: ["WAIT"]                          nothing claimable; OFFER follows later
S: ["OFFER", ticket, "high", 5]      then exactly 5 raw body bytes
C: ["ACCEPT", ticket]                ttl starts only when the accept lands
S: ["ACTIVE", "lq-17-..."]           the shared lease token
C: ["ACK", "high", "lq-17-..."]      any connection may ack
S: ["DONE", true]
```

`GET` picks the first claimable source in the listed order and, inside a
source, follows the lease queue's own priority; tasks already offered to
another connection are left to them first.  A bad candidate answers
`["CORRUPT"]` (the task is neither claimed nor bypassed).  A ticket is
valid only on its own connection for the exact task state it proposed:
parallel claims, completions and the five-second accept deadline answer
`["STALE"]`, and an accept can never claim a different task that later
reused the slot or carries the same body.  Oversized frames and invalid
requests close only the offending connection.

While idle the broker sleeps in `poll` on connection events, on the
per-queue waiter FIFOs (a successful lease `put`/`ack` in any process
broadcasts there synchronously, so even a producer that exits inside the
new `'enqueued'` checkpoint still wakes the broker) and on the nearest
offer/lease deadline — it never scans the queues on a timer.  Bodies
pending send/confirm use at most one 8 KiB user-space chunk per
connection (256 KiB total); larger bodies are spilled to files under
`<socket>.dqbroker/` (at most 32 × 64 KiB = 2 MiB, which also bounds
anything a killed service leaves behind).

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
