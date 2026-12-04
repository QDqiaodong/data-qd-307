import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import exercise
from shared_queue import CorruptQueue, HEADER, Queue, SLOT


class QueueTests(unittest.TestCase):
    def test_child_consumption_releases_room_and_wrap_keeps_order(self):
        with TemporaryDirectory() as temp:
            self.assertEqual(exercise(Path(temp) / 'queue'), (b'alpha', b'beta', b'gamma', None))

    def test_corrupt_slot_is_not_removed(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'queue'
            Queue.create(path, 1, 5)
            queue = Queue(path)
            queue.put(b'good')
            with path.open('r+b') as stream:
                stream.seek(HEADER.size + SLOT.size)
                stream.write(b'f')
            with self.assertRaises(CorruptQueue):
                queue.take()
            with path.open('r+b') as stream:
                stream.seek(HEADER.size + SLOT.size)
                stream.write(b'g')
            self.assertEqual(queue.take(), b'good')
            self.assertIsNone(queue.take())
