"""Child process used by test_capture to exercise real exits at checkpoints.

Usage:
    python -B capture_driver.py QUEUE_PATH MODE REPORT_PREFIX CAPTURE_ID ARG

MODE is one of:
    confirm          confirm_capture(CAPTURE_ID, int(ARG)) exiting at 'confirmed'
    put-prepared     put(ARG.encode()) exiting at the 'prepared' checkpoint
    put-published    put(ARG.encode()) exiting at the 'published' checkpoint

The matching checkpoint writes a measurement report next to REPORT_PREFIX
and then calls os._exit with a distinct status.  The parent test prepares
the queue and the capture before this process starts.
"""
import json
import os
import sys

from shared_queue import Queue

EXIT_CODES = {'put-prepared': 25, 'put-published': 26, 'confirm': 27}
EXIT_STAGES = {'put-prepared': 'prepared', 'put-published': 'published',
               'confirm': 'confirmed'}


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
    capture_id = sys.argv[4]
    arg = sys.argv[5]
    if mode not in EXIT_CODES:
        raise SystemExit('unknown mode %r' % mode)
    root = os.path.dirname(queue_path)
    queue_name = os.path.basename(queue_path)
    queue = Queue(queue_path)

    def checkpoint(stage):
        aux_total, files = measure_aux(root, queue_name)
        report = {
            'stage': stage,
            'mode': mode,
            'aux_total': aux_total,
            'files': files,
            'mapping_size': os.path.getsize(queue_path),
        }
        with open('%s.%s.json' % (report_prefix, stage), 'w', encoding='utf-8') as stream:
            json.dump(report, stream, indent=2, sort_keys=True)
        if stage == EXIT_STAGES[mode]:
            os._exit(EXIT_CODES[mode])

    if mode == 'confirm':
        result = queue.confirm_capture(capture_id, int(arg), checkpoint=checkpoint)
    else:
        queue.put(arg.encode('utf-8'), checkpoint=checkpoint)
        result = None
    with open(report_prefix + '.result.json', 'w', encoding='utf-8') as stream:
        json.dump({'result': result}, stream)


if __name__ == '__main__':
    main()
