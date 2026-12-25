"""Identical text is stored and searched once, and every path of it stays findable."""
import json
from pathlib import Path
import sqlite3
import gzip
import tempfile
import unittest

import cloud_index as ci
from multi_cloud import MultiReader
from serve_fixture import stream as fixture_stream
from refresh_source import StagingStore, build, partition
from shared_bodies import MAX_COPIES, bucket_of, record_paths, shown_path, snapshot_time, with_copies
from test_refresh_source import stream

BUCKETS = 4


class PureTests(unittest.TestCase):
    def lines(self, *docs):
        return [json.dumps(x) + '\n' for x in ({'kind': 'begin'}, *docs, {'kind': 'end', 'skipped': {'binary': 1}})]

    def test_same_text_always_lands_in_the_same_bucket(self):
        shas = [ci.digest(str(i).encode()) for i in range(200)]
        self.assertEqual({bucket_of(s, 8) for s in shas}, set(range(8)))

    def test_a_repacked_archive_keeps_its_time(self):
        self.assertEqual(snapshot_time({'generated_at': 5.0}, 9.0), 5.0)

    def test_a_fresh_stream_is_as_old_as_now(self):
        self.assertEqual(snapshot_time({}, 9.0), 9.0)

    def test_copies_travel_with_their_text(self):
        doc = {'kind': 'document', 'path': '/a', 'size': 1, 'mtime_ns': 5, 'sha256': 's', 'body': 'x'}
        out = [json.loads(x) for x in with_copies(self.lines(doc), {'s': [['/b', 1, 6]]}, 2)]
        self.assertEqual(record_paths(out[1]), [('/a', 1, 5), ('/b', 1, 6)])
        self.assertEqual((out[2]['count'], out[2]['skipped']), (2, {'binary': 1}))

    def test_a_text_with_very_many_paths_is_split_into_records(self):
        doc = {'kind': 'document', 'path': '/a', 'size': 1, 'mtime_ns': 5, 'sha256': 's', 'body': 'x'}
        many = [[f'/{i}', 1, i] for i in range(2 * MAX_COPIES)]
        out = [json.loads(x) for x in with_copies(self.lines(doc), {'s': many}, len(many) + 1)]
        paths = [p for record in out[1:-1] for p, _, _ in record_paths(record)]
        self.assertEqual(paths, ['/a'] + [p for p, _, _ in many])
        self.assertTrue(all(len(record_paths(r)) <= MAX_COPIES + 1 for r in out[1:-1]))

    def test_a_lost_copy_is_an_error(self):
        with self.assertRaisesRegex(ValueError, 'accounting'):
            list(with_copies(self.lines(), {}, 1))

    def test_the_shortest_path_is_shown(self):
        self.assertEqual(shown_path(['/wt/fix/a.rs', '/main/a.rs', '/copy/a.rs']), '/copy/a.rs')


class FixtureTests(unittest.TestCase):
    """The Rust integration test feeds its reader with this stream."""

    def test_fixture_stream_groups_identical_bodies(self):
        for documents, expected in [
            ({}, []),
            ({'/a': 'x', '/b': 'y'}, [['/a'], ['/b']]),
            ({'/c': 'x', '/a': 'x', '/b': 'y'}, [['/a', '/c'], ['/b']]),
        ]:
            with self.subTest(documents=documents):
                head, *records, end = map(json.loads, fixture_stream(documents, 'server-88'))
                self.assertEqual((head['kind'], head['source_host']), ('begin', 'server-88'))
                self.assertEqual([[path for path, _, _ in record_paths(r)] for r in records], expected)
                self.assertEqual((end['kind'], end['count']), ('end', len(documents)))


class ArchiveTests(unittest.TestCase):
    """The whole way: export stream, partition, build, reader."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir='/dev/shm')
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def archive(self, docs):
        scratch = self.root / 'scratch'
        upload = scratch / 'upload'
        upload.mkdir(parents=True)
        receipt = partition(stream(docs), scratch, 'test-host', '/sources', BUCKETS, 0)
        entries = build(StagingStore(upload, 0), scratch, receipt, 'test-host', '/sources', BUCKETS)
        store = ci.MemoryStore()
        for file in upload.rglob('*'):
            if file.is_file():
                store.put(str(file.relative_to(upload)), file.read_bytes())
        self.upload = upload
        self.receipt = receipt
        self.reader = MultiReader(store, self.root / 'cache', entries)
        self.reader.refresh()
        return self.reader

    def paths(self, query, **options):
        out = self.reader.query(query, **options)
        self.assertFalse(out['partial'], out['warnings'])
        return [h['path'] for h in out['results']]

    def test_one_body_and_one_index_row_for_all_copies(self):
        docs = [(f'wt{i}/main.rs', 'fn shared_text() {}') for i in range(30)] + [('own.rs', 'fn own_text() {}')]
        self.archive(docs)
        bodies = rows = 0
        for file in self.upload.glob('objects/*.gz'):
            db = self.root / 'shard.sqlite'
            db.write_bytes(gzip.decompress(file.read_bytes()))
            c = sqlite3.connect(db)
            if c.execute("SELECT 1 FROM sqlite_master WHERE name='bodies'").fetchone():
                bodies += c.execute('SELECT count(*) FROM bodies').fetchone()[0]
                rows += c.execute("SELECT count(*) FROM terms WHERE terms MATCH 'tex'").fetchone()[0]
            c.close()
        self.assertEqual((bodies, rows), (2, 2))
        self.assertEqual(self.receipt['documents'], 31)
        self.assertEqual(self.reader.manifest['documents'], 31)

    def test_copies_are_one_hit_that_says_how_many(self):
        self.archive([(f'wt{i}/main.rs', 'fn shared_text() {}') for i in range(30)])
        hits = self.reader.query('shared_text')['results']
        self.assertEqual([(h['path'], h['copies']) for h in hits], [('/sources/wt0/main.rs', 29)])
        self.assertEqual(hits[0]['copy_paths'][0], '/sources/wt1/main.rs')

    def test_every_path_is_found_and_read(self):
        docs = [(f'wt{i}/main.rs', 'fn shared_text() {}') for i in range(30)] + [('own.rs', 'fn own() {}')]
        self.archive(docs)
        self.assertEqual(len(self.paths('*/main.rs', glob=True, limit=100)), 30)
        self.assertEqual(len(self.paths('main.rs', limit=100)), 30)
        self.assertEqual(self.paths('wt17/main'), ['/sources/wt17/main.rs'])
        self.assertEqual(self.paths('wt17/ma[i]n', regex=True), ['/sources/wt17/main.rs'])
        for name, body in docs:
            self.assertEqual(self.reader.read_text('/sources/' + name)['chunks'][0]['lines'][0]['text'], body)

    def test_only_permitted_paths_are_named_or_counted(self):
        self.archive([(f'{d}/{i}/main.rs', 'fn shared_text() {}') for d in ('a', 'secret', 'zz') for i in range(3)])
        hits = self.reader.query('shared_text', authorized_roots=['/sources/zz'])['results']
        self.assertEqual([(h['path'], h['copies']) for h in hits], [('/sources/zz/0/main.rs', 2)])
        self.assertNotIn('secret', json.dumps(hits))
        hits = self.reader.query('shared_text', path_globs=['*/a/1/*'])['results']
        self.assertEqual([(h['path'], h['copies']) for h in hits], [('/sources/a/1/main.rs', 0)])
        self.assertEqual(self.reader.query('shared_text', authorized_roots=['/other'])['results'], [])


if __name__ == '__main__':
    unittest.main()
