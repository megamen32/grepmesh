"""A search that already has all its results does not open the remaining scopes."""
from pathlib import Path
import json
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
        self.root = root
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
        self.assertLess(len(self.fetched), len(SCOPES))

    def test_every_scope_is_searched_while_results_are_missing(self):
        out = self.query('common word', 200)
        self.assertEqual(len(out['results']), 32)
        self.assertFalse(out['partial'] or out['truncated'])

    def test_a_caller_may_ask_for_a_thousand_places(self):
        documents = [(f'/s00/{n}.txt', f'common word {n}') for n in range(260)]
        ci.Publisher(self.store, self.root).publish('s00', stream(documents))
        self.reader.refresh()
        out = self.query('common word', 1000)
        self.assertEqual(len(out['results']), 290)
        self.assertFalse(out['truncated'])
        self.assertEqual(len(self.query('common word', 5000)['results']), 290)

    def test_a_big_answer_loses_line_ends_before_places(self):
        def answer(count, letters, budget):
            hits = [{'path': f'/{n}', 'text': letters} for n in range(count)]
            kept, cut = ci.fit_answer(hits, budget)
            self.assertLessEqual(len(ci.json_bytes(json.dumps(kept, ensure_ascii=False))), budget)
            return len(kept), cut
        self.assertEqual(answer(1000, 'я' * 3000, 3 << 20), (1000, False))
        self.assertEqual(answer(1000, '\x01' * 3000, 3 << 20), (1000, False))
        self.assertEqual(answer(1000, '\\' * 1500, 3 << 20), (1000, False))
        self.assertEqual(answer(3, 'short', 1000), (3, False))
        kept, cut = answer(1000, 'x' * 3000, 50_000)
        self.assertTrue(cut and 100 < kept < 1000)

    def test_a_list_of_long_paths_fits_although_each_path_travels_twice(self):
        hits = [{'path': '/' + 'd' * 2400 + str(n), 'text': ''} for n in range(1000)]
        def whole(tool):
            kept, _ = ci.fit_answer(hits, ci.hits_budget(tool))
            answer = {'results': kept, 'paths': [{'host': 'h', 'path': h['path'], 'kind': 'file'} for h in kept]}
            return len(ci.json_bytes(json.dumps(answer, ensure_ascii=False)))
        self.assertLess(whole('find_paths'), 4 * ci.MIB)
        self.assertGreater(whole('search_text'), 4 * ci.MIB)  # why the budget differs


if __name__ == '__main__':
    unittest.main()
