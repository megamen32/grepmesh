"""A search that already has all its results does not open the remaining scopes."""
from pathlib import Path
import tempfile
import time
import unittest
from unittest import mock

import cloud_index as ci
from multi_cloud import MultiReader
from test_gram_filter import stream

SCOPES = [f's{i:02}' for i in range(16)]


class StopAtLimit(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.store = ci.MemoryStore()
        for scope in SCOPES:
            ci.Publisher(self.store, root).publish(scope, stream([(f'/{scope}/{n}.txt', 'common word') for n in range(2)]))
        self.reader = MultiReader(self.store, root / 'cache', [
            {'scope': scope, 'source_host': 'h', 'source_root': '/'} for scope in SCOPES])
        self.reader.refresh()

    def query(self, text, limit):
        real, self.fetched = self.store.get, []

        def slow(key, *args):
            self.fetched.append(key)
            time.sleep(0.2)
            return real(key, *args)
        with mock.patch.object(self.store, 'get', slow):
            return self.reader.query(text, limit=limit)

    def test_remaining_scopes_stay_closed(self):
        out = self.query('common word', 3)
        self.assertEqual([h['path'] for h in out['results']], ['/s00/0.txt', '/s00/1.txt', '/s01/0.txt'])
        self.assertTrue(out['truncated'])
        self.assertLess(len(self.fetched), 10)

    def test_every_scope_is_searched_while_results_are_missing(self):
        out = self.query('common word', 200)
        self.assertEqual(len(out['results']), 32)
        self.assertFalse(out['partial'] or out['truncated'])


if __name__ == '__main__':
    unittest.main()
