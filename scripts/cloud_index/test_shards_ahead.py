"""A search of many sections downloads their shards side by side, not one section after another."""
import threading
import time
import unittest
from unittest import mock

from cloud_index import MIB, Publisher, SharedShardCache
from multi_cloud import MultiReader
from shards_ahead import FETCHES, needs_download, prefetched_shards, time_left, width
import test_multi_cloud_shared24 as fixture


def parts(count):
    return [{'sha256': '%064x' % i, 'key': 'part-%d' % i, 'packed_bytes': 9} for i in range(count)]


class Decisions(unittest.TestCase):
    def test_time_left(self):
        for now, deadline, left in ((1, 5, 4), (5, 5, 0), (9, 5, 0)):
            self.assertEqual(time_left(now, deadline), left)

    def test_width_is_never_zero_nor_more_than_the_shards(self):
        for workers, count, expected in ((4, 9, 4), (4, 2, 2), (4, 0, 1), (0, 3, 1)):
            self.assertEqual(width(workers, count), expected)

    def test_only_a_shard_outside_the_cache_is_downloaded(self):
        self.assertFalse(needs_download({'sha256': 'a'}, {'a': 'file'}))
        self.assertTrue(needs_download({'sha256': 'b'}, {'a': 'file'}))


class Store:
    def __init__(self):
        self.asked = []
        self.asked_one = threading.Event()

    def get(self, key, limit):
        self.asked.append(key)
        self.asked_one.set()
        return key.encode()


class ShardsAhead(unittest.TestCase):
    def test_downloads_start_before_the_first_shard_is_wanted(self):
        store = Store()
        ahead = prefetched_shards(store, parts(3), {}, time.monotonic(), 5, workers=2)
        self.addCleanup(ahead.close)
        self.assertTrue(store.asked_one.wait(2))

    def test_closing_an_unused_run_stops_it(self):
        store = Store()
        prefetched_shards(store, parts(40), {}, time.monotonic(), 5, workers=2).close()
        self.assertLessEqual(len(store.asked), 2)

    def test_every_shard_arrives_once_and_in_order(self):
        rows = list(prefetched_shards(Store(), parts(7), {}, time.monotonic(), 5, workers=3))
        self.assertEqual([p['key'] for p, _ in rows], ['part-%d' % i for i in range(7)])
        self.assertEqual([b for _, b in rows], [b'part-%d' % i for i in range(7)])

    def test_no_shards(self):
        self.assertEqual(list(prefetched_shards(Store(), [], {}, time.monotonic(), 5)), [])


class SectionsSideBySide(unittest.TestCase):
    setUp = fixture.SharedCacheMixedSources.setUp

    def test_sections_with_one_shard_each_download_together(self):
        scopes = []
        for i in range(12):
            scope = 'side-by-side-%02d' % i
            Publisher(self.store, self.root, 64 * 1024).publish(
                scope, fixture.make_stream('server-100', [('/x/%d.txt' % i, 'the common needle %d' % i)]))
            scopes.append({'scope': scope, 'source_host': 'server-100', 'source_root': '/'})
        federation = MultiReader(self.store, self.root, scopes, cache_mib=512)
        federation.refresh()
        federation_get = self.store.get
        meeting = threading.Barrier(4)

        def get(key, limit):
            # Passes only when four downloads run at the same moment.
            meeting.wait(timeout=5)
            return federation_get(key, limit)

        with mock.patch.object(self.store, 'get', side_effect=get):
            found = federation.query('common needle', limit=50)
        self.assertFalse(found['partial'], found['warnings'])
        self.assertEqual(len(found['results']), 12)

    def test_the_whole_reader_never_downloads_more_than_its_share(self):
        shared = SharedShardCache(64 * MIB)
        for _ in range(FETCHES):
            self.assertTrue(shared.fetch_slots.acquire(blocking=False))
        self.assertFalse(shared.fetch_slots.acquire(blocking=False))


if __name__ == '__main__':
    unittest.main()
