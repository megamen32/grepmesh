"""Shards are searched in several processes; the answer is the one a single process gives."""
import os
from pathlib import Path
import re
import sys
import tempfile
import time
import unittest
from unittest import mock

import cloud_index
from cloud_index import MemoryStore, Publisher
from multi_cloud import MultiReader
import shard_scan
import test_multi_cloud_shared24 as fixture


def die(path, ask):
    os._exit(9)


def slow(path, ask):
    time.sleep(.6)
    return [], None


def threads(path, ask):
    return int(re.search(r'Threads:\s+(\d+)', Path('/proc/self/status').read_text())[1]), 'numpy' in sys.modules


class PoolTests(unittest.TestCase):
    def setUp(self):
        self.pool = shard_scan.ScanPool(4)
        self.addCleanup(self.pool.close)

    def test_scans_run_at_the_same_time(self):
        for scan in [self.pool.submit(slow, 'x', None) for _ in range(4)]:
            scan()  # processes are up
        began = time.monotonic()
        for scan in [self.pool.submit(slow, 'x', None) for _ in range(4)]:
            self.assertEqual(scan(), ([], None))
        self.assertLess(time.monotonic() - began, 1.5)

    def test_a_process_has_no_idle_numpy_threads(self):
        # 64 for each of 8 processes ran into the task limit of the reader's unit.
        count, numpy = self.pool.submit(threads, 'x', None)()
        self.assertTrue(numpy)
        self.assertEqual(count, 1)

    def test_a_killed_process_does_not_stop_later_scans(self):
        scan = self.pool.submit(die, 'x', None)
        with mock.patch.object(shard_scan, 'again', lambda function, path, ask: ([], 'searched here')):
            self.assertEqual(scan(), ([], 'searched here'))
        self.assertEqual(self.pool.submit(slow, 'x', None)(), ([], None))


class SameAnswer(unittest.TestCase):
    def setUp(self):
        root = Path('/run/user') / str(os.getuid())
        cloud_index.ensure_tmpfs(root)
        tmp = tempfile.TemporaryDirectory(prefix='grepmesh-scan-', dir=root)
        self.addCleanup(tmp.cleanup)
        self.root, self.store, self.scopes = Path(tmp.name), MemoryStore(), []
        for i in range(6):
            texts = [('/x/%d/%d.txt' % (i, j), 'Common Needle %d\nline two %d' % (j, i) + ' pad' * 900)
                     for j in range(40)]
            Publisher(self.store, self.root, 32 * 1024).publish(
                'scan-%d' % i, fixture.make_stream('server-100', texts))
            self.scopes.append({'scope': 'scan-%d' % i, 'source_host': 'server-100', 'source_root': '/'})

    def reader(self, name, processes):
        root = self.root / name
        root.mkdir()
        reader = MultiReader(self.store, root, self.scopes, 200, scan_processes=processes)
        reader.refresh()
        self.addCleanup(reader.close)
        self.assertGreater(len(reader.readers[0].manifest['parts']), 2)
        return reader

    def test_many_processes_answer_like_one(self):
        one, many = self.reader('one', 0), self.reader('many', 4)
        for question in ({'query': 'common needle', 'limit': 500}, {'query': 'common needle', 'limit': 7},
                         {'query': 'Common Needle 3', 'limit': 500, 'case_sensitive': True},
                         {'query': r'Needle 1\d', 'limit': 500, 'regex': True},
                         {'query': 'common needle', 'limit': 500, 'authorized_roots': ['/x/2']},
                         {'query': 'not there at all', 'limit': 5}, {'query': '*/3/1*.txt', 'glob': True, 'limit': 50}):
            with self.subTest(**question):
                a, b = one.query(**question), many.query(**question)
                self.assertEqual(a['results'], b['results'])
                self.assertEqual((a['partial'], a['truncated']), (b['partial'], b['truncated']))

    def test_a_shard_dropped_from_the_cache_is_fetched_again(self):
        reader = self.reader('dropped', 2)
        scan = reader.scans.submit

        def drop(*args):
            for section in reader.readers:
                section.clear()
            return scan(*args)

        get, waits = self.store.get, []

        def get_and_look(key, limit):
            waits.append(reader.shared_cache.lock._is_owned())
            return get(key, limit)

        with mock.patch.object(reader.scans, 'submit', drop), \
                mock.patch.object(self.store, 'get', get_and_look):
            reader.query('common needle', limit=500)
            found = reader.query('common needle', limit=500)
        self.assertFalse(found['partial'], found['warnings'])
        self.assertEqual(len(found['results']), 240)
        self.assertNotIn(True, waits, 'a download held the lock all sections share')

    def test_a_shard_evicted_while_waiting_for_the_lock_is_downloaded_outside_it(self):
        reader = self.reader('evicted', 2)
        reader.query('common needle', limit=500)
        lock = reader.shared_cache.lock

        class EvictedWhileWaiting:
            def __init__(self, section):
                self.section = section

            def __enter__(self):
                with lock:
                    for path in self.section.cache.values():
                        path.unlink(missing_ok=True)
                    reader.shared_cache.forget(self.section)
                    self.section.cache.clear()
                lock.acquire()

            def __exit__(self, *_):
                lock.release()

        for section in reader.readers:
            section.lock = EvictedWhileWaiting(section)
        get, held = self.store.get, []

        def get_and_look(key, limit):
            held.append(lock._is_owned())
            return get(key, limit)

        with mock.patch.object(self.store, 'get', get_and_look):
            found = reader.query('common needle', limit=500)
        self.assertEqual(len(found['results']), 240)
        self.assertTrue(held)
        self.assertNotIn(True, held, 'a download held the lock all sections share')


if __name__ == '__main__':
    unittest.main()
