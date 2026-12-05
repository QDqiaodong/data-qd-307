"""Child process used by test_leases to exercise real exits at checkpoints.

Usage:
    python -B lease_driver.py QUEUE_PATH MODE REPORT_PREFIX [ARGS...]

MODE is one of:
    claim-prepared   claim(NOW, TTL) exiting at the 'prepared' checkpoint
    claim-published  claim(NOW, TTL) exiting at the 'published' checkpoint
    ack              ack(TOKEN, NOW) exiting at the 'acknowledged' checkpoint

The matching checkpoint writes a measurement report next to REPORT_PREFIX
(including the durable lease ledger as seen at that boundary) and then calls
os._exit with a distinct status.  The parent test prepares the queue and
lease mode before this process starts.
"""
import json
import os
import sys

import shared_queue as sq
from shared_queue import Queue

EXIT_CODES = {
    'claim-prepared': 28,
    'claim-published': 29,
    'ack': 30,
}
EXIT_STAGES = {
    'claim-prepared': 'prepared',
    'claim-published': 'published',
    'ack': 'acknowledged',
}


def measure_aux(root, queue_name):
    """Logical length of every file under root except the queue mapping."""
    total = 0
    files = {}
    for dirpath, _dirnames, filenames in os.walk(root):
        for filename in filenames:
            path = os.path.join(dirpath, filename)
            rel = os.path.relpath(path, root)
            if rel == queue_name:
                continue
            size = os.path.getsize(path)
            files[rel] = size
            total += size
    return total, files


def main():
    queue_path = os.path.abspath(sys.argv[1])
    mode = sys.argv[2]
    report_prefix = sys.argv[3]
    if mode not in EXIT_CODES:
        raise SystemExit('unknown mode %r' % mode)
    root = os.path.dirname(queue_path)
    queue_name = os.path.basename(queue_path)
    queue = Queue(queue_path)

    def checkpoint(stage):
        aux_total, files = measure_aux(root, queue_name)
        try:
            ledger = sq._load_lease_state(queue_path)
        except Exception as exc:  # reported in the test via a missing ledger
            ledger = {'load_error': repr(exc)}
        report = {
            'stage': stage,
            'mode': mode,
            'aux_total': aux_total,
            'files': files,
            'mapping_size': os.path.getsize(queue_path),
            'ledger': ledger,
        }
        with open('%s.%s.json' % (report_prefix, stage), 'w',
                  encoding='utf-8') as stream:
            json.dump(report, stream, indent=2, sort_keys=True)
        if stage == EXIT_STAGES[mode]:
            os._exit(EXIT_CODES[mode])

    if mode in ('claim-prepared', 'claim-published'):
        now = int(sys.argv[4])
        ttl = int(sys.argv[5])
        token, payload = queue.claim(now, ttl, checkpoint=checkpoint)
        result = {'token': token, 'payload_len': len(payload)}
    else:
        token = sys.argv[4]
        now = int(sys.argv[5])
        result = {'result': queue.ack(token, now, checkpoint=checkpoint)}

    with open(report_prefix + '.result.json', 'w', encoding='utf-8') as stream:
        json.dump(result, stream)


if __name__ == '__main__':
    main()
