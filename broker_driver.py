"""Child process used by test_broker to run the service and producers.

Usage:
    python -B broker_driver.py serve SOCK_PATH SOURCES_JSON SEND_BUFFER
    python -B broker_driver.py put-exit QUEUE_PATH PAYLOAD_FILE EXIT_CODE

``serve`` runs queue_broker.serve in this process.  ``put-exit`` performs
one lease-mode Queue.put whose checkpoint exits for real at 'enqueued',
so the parent test can prove the waiting socket worker still receives
exactly one delivery from a producer that died inside the callback.
"""
import json
import os
import sys

import queue_broker
from shared_queue import Queue


def main():
    mode = sys.argv[1]
    if mode == 'serve':
        sock_path = sys.argv[2]
        sources = json.loads(sys.argv[3])
        send_buffer = int(sys.argv[4])
        queue_broker.serve(sock_path, sources, send_buffer=send_buffer)
        return
    if mode == 'put-exit':
        queue_path = sys.argv[2]
        with open(sys.argv[3], 'rb') as stream:
            payload = stream.read()
        exit_code = int(sys.argv[4])
        queue = Queue(queue_path)

        def checkpoint(stage):
            if stage == 'enqueued':
                os._exit(exit_code)

        queue.put(payload, checkpoint=checkpoint)
        os._exit(exit_code + 1)  # put returned without exiting: test fails
    raise SystemExit('unknown mode %r' % mode)


if __name__ == '__main__':
    main()
