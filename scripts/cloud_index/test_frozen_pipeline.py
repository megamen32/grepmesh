import io
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from cloud_index import MAX_DOCUMENT, MemoryStore, Publisher
from freeze_sqlite_online import freeze
from inventory_frozen_sqlite import inventory
from partition_snapshot_stream import partition
from publish_frozen_oversize import source
from scan_frozen_sqlite import scan
from scan_frozen_oversize import scan as scan_large
from build_quadgram_overlay import build


class FrozenPipeline(unittest.TestCase):
    def test_snapshot_has_every_regular_and_oversize_document(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            db, snapshot = root / 'source', root / 'snapshot'
            connection = sqlite3.connect(db)
            connection.execute('CREATE VIRTUAL TABLE grepmesh_documents USING fts5(path,body)')
            large = 'x' * (MAX_DOCUMENT + 1)
            connection.executemany('INSERT INTO grepmesh_documents VALUES(?,?)',
                                   [('/a', 'needle'), ('/b', large)])
            connection.commit()
            connection.close()
            freeze(db, snapshot)
            inventory(snapshot)
            stats = json.loads((root / 'snapshot.inventory.json').read_text())
            self.assertEqual((stats['rows'], stats['oversize']), (2, 1))
            stream = io.StringIO()
            scan(snapshot, 'fixture', 0, 2, stream)
            stream.seek(0)
            partition(stream, root / 'parts', 2)
            receipt = json.loads((root / 'parts/complete.json').read_text())
            self.assertEqual(sum(receipt['counts']), 1)
            oversize = io.StringIO()
            scan_large(snapshot, oversize, 2, 1, len(large) + 6)
            oversize.seek(0)
            documents = list(source(oversize, expected_rows=2, expected_oversize=1,
                                    expected_bytes=len(large) + 6))
            self.assertEqual(documents[0]['body'], large)
            with tempfile.TemporaryDirectory(dir='/run/user/1000') as ram:
                store = MemoryStore()
                stream.seek(0)
                Publisher(store, Path(ram)).publish('fixture', stream)
                stream.seek(0)
                with patch('build_quadgram_overlay.CloudStore', return_value=store):
                    build('fixture', 'fixture', Path(ram), stream, root / 'overlay')
                self.assertEqual(json.loads((root / 'overlay').read_text())['documents'], 1)
