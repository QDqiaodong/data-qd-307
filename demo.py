import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from shared_queue import Queue, QueueFull


def exercise(path):
    Queue.create(path, 2, 16)
    queue = Queue(path)
    queue.put(b'alpha')
    queue.put(b'beta')
    try:
        queue.put(b'gamma')
    except QueueFull:
        pass
    else:
        raise AssertionError('the queue admitted a third record')
    code = 'from shared_queue import Queue; import sys; sys.stdout.buffer.write(Queue(sys.argv[1]).take())'
    output = subprocess.check_output([sys.executable, '-B', '-c', code, str(path)],
                                     cwd=Path(__file__).resolve().parent, timeout=5)
    queue.put(b'gamma')
    reopened = Queue(path)
    return output, reopened.take(), reopened.take(), reopened.take()


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        assert exercise(Path(temp) / 'queue') == (b'alpha', b'beta', b'gamma', None)
        print('full=rejected child=alpha reopened=beta,gamma empty=true')
