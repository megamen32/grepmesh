"""Search through documents over 1 MiB: only those that can match are downloaded."""
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest import mock

import build_gram_filters
import cloud_index as ci
import gram_filter
from multi_cloud import MultiReader
from oversize_support import publish_oversize
from test_gram_filter import stream

FILL = 'plain words of a log line\n' * 45000


def document(path, body):
    return {'path': path, 'body': body, 'sha256': ci.digest(body.encode())}


DOCS = [document(f'/big/log-{i:02}.txt', f'log {i}\n' + FILL) for i in range(12)]
# The text is cut between two chunks, and the same body is stored under two paths.
TARGET = 'x' * (512 * 1024 - 6) + ' Needle_In_Haystack\n' + FILL
DOCS += [document('/big/copy.txt', TARGET), document('/big/origin.txt', TARGET)]


class OversizeSearch(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = ci.MemoryStore()
        ci.Publisher(self.store, self.root).publish('s', stream([('/small.txt', 'nothing here')]))
        self.spec = publish_oversize(self.store, 'h', 'snap', DOCS, gram_filter=True)['gram_filter']

    def query(self, text, spec, **options):
        entry = {'scope': 's', 'source_host': 'h', 'source_root': '/',
                 'oversize': {'host': 'h', 'snapshot': 'snap', 'gram_filter': spec}}
        reader = MultiReader(self.store, self.root / 'cache', [entry])
        reader.query('warm up', glob=True)
        self.fetched = []
        real = self.store.get

        def get(key, *args):
            self.fetched += [key] if '/chunk-' in key else []
            return real(key, *args)
        with mock.patch.object(self.store, 'get', get):
            return reader.query(text, **options)

    def test_only_the_matching_body_is_downloaded_and_only_once(self):
        for options in ({}, {'regex': True}):
            text = 'Needle_In_Hay' + ('[a-z]+' if options else 'stack')
            out = self.query(text, self.spec, **options)
            self.assertEqual([h['path'] for h in out['results']], ['/big/copy.txt', '/big/origin.txt'])
            self.assertEqual({h['line_number'] for h in out['results']}, {1})
            self.assertFalse(out['partial'], out['warnings'])
            self.assertEqual(len(self.fetched), len(set(self.fetched)))
            self.assertLessEqual(len(self.fetched), 4)

    def test_absent_text_downloads_nothing(self):
        self.assertEqual(self.query('autoseller_quorum', self.spec)['results'], [])
        self.assertEqual(self.fetched, [])

    def test_filters_too_large_for_one_object_are_split(self):
        # server-100 has 3767 large bodies; their filters do not fit one object.
        with mock.patch.object(gram_filter, 'MAX_PACKED', 40000), mock.patch.object(gram_filter, 'MAX_GROUP', 3 << 17):
            spec = publish_oversize(self.store, 'h', 'snap', DOCS, gram_filter=True)['gram_filter']
        self.assertGreater(len(spec['parts']), 2)
        self.assertEqual(len(self.query('needle_in_haystack', spec)['results']), 2)
        self.assertLessEqual(len(self.fetched), 4)
        self.store.objects[spec['parts'][0]['key']] = b'damaged'
        with mock.patch('sys.stderr'):
            self.assertEqual(len(self.query('needle_in_haystack', spec)['results']), 2)
        self.assertLess(len(self.fetched), 20)

    def test_chunks_are_fetched_ahead_of_the_scan(self):
        # One cloud read takes about a second, however small the object is.
        real = self.store.get

        def slow(key, *args):
            time.sleep(0.25 if '/chunk-' in key else 0)
            return real(key, *args)
        with mock.patch.object(self.store, 'get', slow):
            out = self.query('autoseller_quorum', None, deadline_seconds=7)
        self.assertGreater(len(self.fetched), 36)
        self.assertEqual(len(self.fetched), len(set(self.fetched)))
        self.assertFalse(out['partial'], out['warnings'])

    def test_first_query_does_not_wait_for_the_list_of_large_documents(self):
        entry = {'scope': 's', 'source_host': 'h', 'source_root': '/',
                 'oversize': {'host': 'h', 'snapshot': 'snap', 'gram_filter': self.spec}}
        reader = MultiReader(self.store, self.root / 'cache', [entry])
        reader.refresh()
        for thread in threading.enumerate():
            if thread.name == 'grepmesh-warm-oversize':
                thread.join()
        before = self.store.gets
        self.assertFalse(reader.query('autoseller_quorum')['partial'])
        self.assertEqual(self.store.gets, before)

    def test_path_still_matches(self):
        self.assertEqual([h['path'] for h in self.query('log-07.txt', self.spec)['results']], ['/big/log-07.txt'])

    def test_damaged_filter_falls_back_to_the_full_scan(self):
        self.store.objects[self.spec['key']] = b'damaged'
        with mock.patch('sys.stderr'):
            self.assertEqual(len(self.query('needle_in_haystack', self.spec)['results']), 2)

    def test_filters_built_later_are_the_same(self):
        self.assertEqual(build_gram_filters.oversize_filter(self.store, 'h', 'snap'), self.spec)
        config = self.root / 'scopes.json'
        config.write_text(json.dumps([{'scope': 's', 'oversize': {'host': 'h', 'snapshot': 'snap'}}]))
        build_gram_filters.save_oversize(config, 's', self.spec)
        self.assertEqual(json.loads(config.read_text())[0]['oversize'],
                         {'host': 'h', 'snapshot': 'snap', 'gram_filter': self.spec})


if __name__ == '__main__':
    unittest.main()
