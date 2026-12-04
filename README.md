# Memory-mapped local work queue

Create a fixed number of slots with `Queue.create(path, capacity, max_payload)`, then open the same path in cooperating processes with `Queue(path)`. `put(bytes)` adds a FIFO item or raises `QueueFull`. `take()` copies and removes the next item, or returns `None` when empty. A zero-length payload is a valid item. The file backing lets unrelated processes map the same bytes. An exclusive POSIX file lock serializes each operation, and a checksum failure leaves the head item in place.

Create the file before starting workers. Use a local filesystem and prevent out-of-band changes while workers use the queue. A successful `take` immediately frees the slot. Application acknowledgments, message recovery after consumer loss and power-loss durability are outside this baseline.

## Run locally

Python 3.9+ on POSIX with the standard library. The demo uses synthetic messages and a real child process that opens the same mapped file.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
full=rejected child=alpha reopened=beta,gamma empty=true
```
