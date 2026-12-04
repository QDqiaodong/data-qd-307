"""Child process used by test_dispatch to exercise real exits at checkpoints.

Usage:
    python -I -B crash_driver.py ROOT MODE REPORT_PREFIX

MODE is ``prepared`` or ``committed``: the checkpoint of that stage writes a
measurement report and then calls ``os._exit`` with a distinct status.  The
dispatcher scenario (full ring with groups 1 and 2) is prepared by the parent
test before this process starts.
"""
import json
import os
import sys

from shared_queue import Dispatcher

NAMES = ['a', 'east', 'west', 'b']
GROUPS = [
    (1, ['a', 'east'], ['east', 'west']),
    (2, ['west', 'b'], ['east']),
]
EXIT_CODES = {'prepared': 23, 'committed': 24}


def measure_aux(root):
    """Logical length of every file under root except the original queues."""
    total = 0
    files = {}
    for dirpath, _dirnames, filenames in os.walk(root):
        for filename in filenames:
            path = os.path.join(dirpath, filename)
            rel = os.path.relpath(path, root)
            if rel in NAMES:
                continue
            size = os.path.getsize(path)
            files[rel] = size
            total += size
    return total, files


def main():
    root = os.path.abspath(sys.argv[1])
    mode = sys.argv[2]
    report_prefix = sys.argv[3]
    if mode not in EXIT_CODES:
        raise SystemExit('unknown mode %r' % mode)

    def checkpoint(stage):
        aux_total, files = measure_aux(root)
        report = {
            'stage': stage,
            'mode': mode,
            'aux_total': aux_total,
            'files': files,
            'mapping_sizes': {name: os.path.getsize(os.path.join(root, name))
                              for name in NAMES},
        }
        with open('%s.%s.json' % (report_prefix, stage), 'w', encoding='utf-8') as stream:
            json.dump(report, stream, indent=2, sort_keys=True)
        if stage == mode:
            os._exit(EXIT_CODES[mode])

    dispatcher = Dispatcher(root)
    result = dispatcher.dispatch(GROUPS, checkpoint=checkpoint)
    with open(report_prefix + '.result.json', 'w', encoding='utf-8') as stream:
        json.dump([[group, destination] for group, destination in result], stream)


if __name__ == '__main__':
    main()
