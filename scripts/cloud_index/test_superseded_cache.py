"""A reader started on a new archive generation gives the old one's RAM back."""
import hashlib
import io
import json
import pathlib
import tempfile
import unittest

from cloud_index import MemoryStore, Publisher, document, json_bytes
from multi_cloud import MultiReader
from superseded_cache import shards, superseded


def snapshot(root, body):
    doc = document(root + '/a.md', body)
    logical = hashlib.sha256(json_bytes([doc['path'], doc['sha256']])).hexdigest()
    rows = [{'kind': 'begin', 'format': 1, 'source_host': 'h', 'source_root': root, 'policy': 'fixture'}, doc,
            {'kind': 'end', 'count': 1, 'logical_sha256': logical, 'skipped': {}, 'complete_for_policy': True}]
    return io.StringIO(''.join(json.dumps(row) + '\n' for row in rows))


def entry(scope):
    return {'scope': scope, 'source_root': '/src', 'source_host': 'h'}


class Decisions(unittest.TestCase):
    def test_only_cache_folders_of_scopes_not_served_are_superseded(self):
        names = ['cache-new', 'cache-old', 'cache-new-2', 'work', 'old']
        self.assertEqual(superseded(names, ['new']), ['cache-new-2', 'cache-old'])
        self.assertEqual(superseded([], ['new']), [])

    def test_only_shards_are_ours(self):
        name = 'a' * 64
        ours = [name + '.partial', name + '.sqlite']
        self.assertEqual(shards([*ours, name, name + '.sqlite.bak', 'A' * 64 + '.sqlite', 'note.txt']), ours)


class SupersededCache(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(dir='/dev/shm')
        self.addCleanup(temp.cleanup)
        self.root = pathlib.Path(temp.name) / 'cache'
        self.store = MemoryStore()
        publisher = Publisher(self.store, temp.name, 64 * 1024)
        publisher.publish('live-h-old', snapshot('/src', 'old words'))
        publisher.publish('live-h-new', snapshot('/src', 'new words'))

    def start(self, scope):
        reader = MultiReader(self.store, self.root, [entry(scope)], cache_mib=64)
        reader.refresh()
        reader.query('words')
        return reader

    def test_the_old_generation_leaves_and_the_new_one_stays_warm(self):
        self.start('live-h-old')
        self.assertTrue(list((self.root / 'cache-live-h-old').glob('*.sqlite')))
        self.start('live-h-new')
        warm = sorted((self.root / 'cache-live-h-new').iterdir())
        self.assertFalse((self.root / 'cache-live-h-old').exists())
        self.assertTrue(warm)
        self.start('live-h-new')
        self.assertEqual(sorted((self.root / 'cache-live-h-new').iterdir()), warm)

    def test_a_generation_that_does_not_load_deletes_nothing(self):
        self.start('live-h-old')
        with self.assertRaises(Exception):
            self.start('live-h-missing')
        self.assertTrue(list((self.root / 'cache-live-h-old').glob('*.sqlite')))

    def test_only_shards_of_a_cache_folder_are_removed(self):
        self.start('live-h-old')
        note = self.root / 'cache-live-h-old' / 'note.txt'
        note.write_text('not a shard')
        other = self.root / 'work'
        other.mkdir()
        outside = self.root.parent / 'outside'
        outside.mkdir()
        shard = outside / ('a' * 64 + '.sqlite')
        shard.write_bytes(b'x')
        (self.root / 'cache-linked').symlink_to(outside)
        self.start('live-h-new')
        self.assertEqual(list((self.root / 'cache-live-h-old').iterdir()), [note])
        self.assertTrue(other.exists())
        self.assertTrue(shard.exists())


if __name__ == '__main__':
    unittest.main()
