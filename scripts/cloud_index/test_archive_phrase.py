"""Common phrase search serves verified warm hits before paying for cold shards."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cloud_index import MemoryStore, Publisher
from multi_cloud import MultiReader, partition_candidates, phrase_hits, phrase_search
from test_gram_filter import stream


class Decisions(unittest.TestCase):
    def test_phrase_routing(self):
        for query, glob, regex, expected in (
                ('one of the', False, False, True),
                (' one\t of the ', False, False, True),
                ('one of', False, False, False),
                ('one of the', True, False, False),
                ('one of the', False, True, False),
                ('one of ' + 'x'*2048, False, False, False)):
            with self.subTest(query=query[:30], glob=glob, regex=regex):
                self.assertEqual(phrase_search(query, glob, regex), expected)

    def test_candidates_are_partitioned_without_losing_or_reordering_a_set(self):
        parts = [{'sha256': key} for key in 'abcd']
        for cached, warm, cold in (
                (set(), [], parts),
                (set('abcde'), parts, []),
                (set('bdx'), parts[1::2], parts[::2])):
            with self.subTest(cached=cached):
                self.assertEqual(partition_candidates(parts, cached), (warm, cold))

    def test_text_matches_precede_path_matches_in_given_order(self):
        path = {'path': '/path', 'line_number': 0}
        first = {'path': '/first', 'line_number': 40}
        second = {'path': '/second', 'line_number': 1}
        for hits, expected in (([], []), ([path], [path]),
                               ([path, first, second], [first, second, path])):
            self.assertEqual(phrase_hits(hits), expected)


class ArchivePhrase(unittest.TestCase):
    def test_warm_hits_skip_cold_shards_only_when_enough_were_found(self):
        phrase = 'one of the'
        with tempfile.TemporaryDirectory(dir='/dev/shm') as tmp:
            root = Path(tmp)
            store = MemoryStore()
            publisher = Publisher(store, root)
            publisher.publish('cold', stream([('/docs/cold.txt', phrase)]))
            publisher.publish('warm', stream([
                ('/docs/0 one of the.txt', 'path only'),
                ('/docs/1.txt', 'one of the first'),
                ('/docs/2.txt', 'one of the second'),
                ('/secret/3.txt', 'one of the hidden')]))
            reader = MultiReader(store, root/'cache', [
                {'scope': scope, 'source_root': '/', 'source_host': 'h'}
                for scope in ('cold', 'warm')])
            self.addCleanup(reader.close)
            reader.refresh()
            warm = reader.readers[1]
            for part in warm.manifest['parts']:
                warm.load(part)

            with patch.object(store, 'get', wraps=store.get) as get:
                partial = reader.query(phrase, limit=2, authorized_roots=['/docs'])
                get.assert_not_called()
            self.assertEqual([hit['path'] for hit in partial['results']],
                             ['/docs/1.txt', '/docs/2.txt'])
            self.assertTrue(partial['partial'] and partial['truncated'])
            self.assertIn('1 candidate archive shards not included', partial['warnings'][0])

            complete = reader.query(phrase, limit=10, authorized_roots=['/docs'])
            self.assertEqual({hit['path'] for hit in complete['results']},
                             {'/docs/0 one of the.txt', '/docs/1.txt', '/docs/2.txt', '/docs/cold.txt'})
            self.assertFalse(complete['partial'] or complete['truncated'])


if __name__ == '__main__':
    unittest.main()
