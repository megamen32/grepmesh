import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import build_gram_filters
import cloud_index as ci
import gram_filter
from multi_cloud import MultiReader


def stream(docs):
    logical = hashlib.sha256()
    yield json.dumps({'kind': 'begin', 'format': 1, 'source_host': 'h', 'source_root': '/', 'policy': 'p'}) + '\n'
    for path, body in docs:
        sha = ci.digest(body.encode())
        logical.update(ci.json_bytes([path, sha]))
        yield json.dumps({'kind': 'document', 'path': path, 'body': body, 'size': len(body),
                          'mtime_ns': 0, 'sha256': sha}) + '\n'
    yield json.dumps({'kind': 'end', 'count': len(docs), 'logical_sha256': logical.hexdigest(),
                      'complete_for_policy': True, 'skipped': {}}) + '\n'


# Every body has every trigram of the query, so the trigram filter keeps all shards.
SCRAMBLED = 'needle_i eedle_in_ dle_in_h e_in_hay in_hayst hayst aystack'
DOCS = [(f'/r/file-{i:02}.txt', f'body {i} {SCRAMBLED}') for i in range(30)]
DOCS[17] = ('/r/file-17.txt', 'Found: Needle_In_Haystack ' + SCRAMBLED)


class ArchiveSearch(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = ci.MemoryStore()
        publisher = ci.Publisher(self.store, self.root, 8 * ci.MIB, 1, gram_filter=True)
        self.manifest = publisher.publish('s', stream(DOCS))
        self.spec = publisher.gram_spec
        self.assertEqual(len(self.manifest['parts']), 30)

    def reader(self, spec):
        reader = MultiReader(self.store, self.root / 'cache',
                             [{'scope': 's', 'source_host': 'h', 'source_root': '/', 'gram_filter': spec}])
        reader.refresh()
        self.store.gets = 0
        return reader

    def test_only_the_shard_with_the_text_is_downloaded(self):
        out = self.reader(self.spec).query('needle_in_haystack')
        self.assertEqual([hit['path'] for hit in out['results']], ['/r/file-17.txt'])
        self.assertFalse(out['partial'])
        self.assertEqual(self.store.gets, 1)

    def test_path_match_and_short_query_still_work(self):
        reader = self.reader(self.spec)
        self.assertEqual([h['path'] for h in reader.query('file-23')['results']], ['/r/file-23.txt'])
        self.assertEqual(len(reader.query('body', limit=50)['results']), 29)

    def test_damaged_filter_falls_back_to_the_full_search(self):
        self.store.objects[self.spec['key']] = b'damaged'
        with mock.patch('sys.stderr'):
            out = self.reader(self.spec).query('needle_in_haystack')
        self.assertEqual([hit['path'] for hit in out['results']], ['/r/file-17.txt'])

    def test_unfinished_search_says_how_much_was_not_searched(self):
        reader = self.reader(None)
        real = self.store.get

        def get(key, *args):
            if self.store.gets >= 10:
                raise RuntimeError('cloud is down')
            return real(key, *args)
        with mock.patch.object(self.store, 'get', get):
            out = reader.query('needle_in_haystack')
        self.assertTrue(out['partial'])
        self.assertEqual(out['warnings'][0], 'Поиск неполный: не просмотрено частей архива: 20 из 30')
        self.assertLess(len(ci.short_error(out['warnings'])), 700)


class Backfill(ArchiveSearch):
    """The same searches with filters built later from the published shards."""
    def setUp(self):
        super().setUp()
        published = self.spec
        self.spec = build_gram_filters.scope_filter(self.store, 's', self.root)
        self.assertEqual(self.spec, published)

    def test_config_gets_the_reference_and_keeps_the_rest(self):
        config = self.root / 'scopes.json'
        config.write_text(json.dumps([{'scope': 's', 'x': 1}, {'scope': 't'}]))
        build_gram_filters.save(config, 's', self.spec)
        self.assertEqual(json.loads(config.read_text()),
                         [{'scope': 's', 'x': 1, 'gram_filter': self.spec}, {'scope': 't'}])


class Filter(unittest.TestCase):
    TEXTS = ['Ошибка подключения к базе ß 😀 end', 'short', '', 'x' * 100 + 'NOTIFY_CENTER_TOKEN']

    def test_plain_python_builds_the_same_filter(self):
        fast = gram_filter.build(self.TEXTS)
        with mock.patch.object(gram_filter, 'numpy', None):
            self.assertEqual(gram_filter.build(self.TEXTS), fast)

    def test_group_across_a_chunk_border_is_kept(self):
        with mock.patch.object(gram_filter, '_CHUNK', 7):
            self.assertEqual(gram_filter.build(self.TEXTS), gram_filter.build(self.TEXTS))
            chunked = gram_filter.build(self.TEXTS)
        self.assertEqual(chunked, gram_filter.build(self.TEXTS))

    def test_present_text_is_never_ruled_out(self):
        bits = gram_filter.build(self.TEXTS)
        for query in ('ошибка подключения', 'К БАЗЕ SS', '😀 end', 'notify_center', 'abc'):
            self.assertTrue(gram_filter.may_contain(bits, gram_filter.query_bits(query)), query)
        self.assertFalse(gram_filter.may_contain(bits, gram_filter.query_bits('autoseller_quorum')))

    def test_filter_of_another_archive_is_refused(self):
        bits = gram_filter.build(['a'])
        packed = gram_filter.pack('s', 'm1', ['p1'], [bits])
        self.assertEqual(gram_filter.unpack(packed, 's', 'm1', ['p1']), {'p1': bits})
        for args in (('t', 'm1', ['p1']), ('s', 'm2', ['p1']), ('s', 'm1', ['p2'])):
            with self.assertRaises(ValueError):
                gram_filter.unpack(packed, *args)


if __name__ == '__main__':
    unittest.main()
