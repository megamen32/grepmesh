"""An archive rebuilt from the cloud answers like the original, with each text once."""
import io
import json
from pathlib import Path
import tempfile
import unittest

import cloud_index as ci
from multi_cloud import MultiReader
from refresh_source import StagingStore, build, partition
from repack_scopes import header, repack, stream as document_stream
from test_refresh_source import stream

OVERSIZE = {'host': 'test-host', 'snapshot': 'snap', 'gram_filter': None}


def manifest(**changes):
    return {'complete_for_policy': True, 'source_host': 'h', 'source_root': '/', 'policy': 'p',
            'generated_at': 5, **changes}


class PureTests(unittest.TestCase):
    def test_header_keeps_the_age_and_the_large_documents(self):
        head = header([{'oversize': OVERSIZE}, {}], [manifest(generated_at=9), manifest()])
        self.assertEqual((head['generated_at'], head['oversize'], head['source_host']), (5, OVERSIZE, 'h'))
        self.assertNotIn('oversize', header([{}], [manifest()]))

    def test_header_refuses_what_is_not_one_complete_snapshot(self):
        for entries, manifests in [([{}], [manifest(complete_for_policy=False)]),
                                   ([{}, {}], [manifest(), manifest(source_host='x')]),
                                   ([{'oversize': OVERSIZE}] * 2, [manifest()] * 2)]:
            with self.subTest(manifests=manifests), self.assertRaises(ValueError):
                header(entries, manifests)

    def test_a_missing_document_is_an_error(self):
        with self.assertRaisesRegex(ValueError, 'accounting'):
            list(document_stream({}, [('/a', 1, 2, 's', 'x')], 2, {}))


class ArchiveTests(unittest.TestCase):
    def test_rebuilt_archive(self):
        tmp = tempfile.TemporaryDirectory(dir='/dev/shm')
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        docs = {f'/sources/wt{i}/main.rs': 'fn shared_text() {}' for i in range(9)} | {'/sources/own.rs': 'fn own() {}'}
        # An old archive: copies of one text in different partitions, a row for each.
        store, entries = ci.MemoryStore(), []
        for number in range(3):
            part = [(p.removeprefix('/sources/'), b) for p, b in list(docs.items())[number::3]]
            ci.Publisher(store, root).publish(f'old-{number}', stream(part))
            entries.append({'scope': f'old-{number}', 'source_host': 'test-host', 'source_root': '/sources'})
        entries[1]['oversize'] = OVERSIZE
        before = json.loads(store.get(json.loads(store.get('scopes/old-0/latest.json'))['manifest']))

        scratch = root / 'scratch'
        upload = scratch / 'upload'
        upload.mkdir(parents=True)
        lines = io.StringIO(''.join(repack(store, entries, root)))
        receipt = partition(lines, scratch, 'test-host', '/sources', 2, 0)
        rebuilt = build(StagingStore(upload, 0), scratch, receipt, 'test-host', '/sources', 2)
        self.assertEqual((receipt['documents'], receipt['texts']), (10, 2))
        self.assertEqual([e.get('oversize') for e in rebuilt], [OVERSIZE, None])
        for file in upload.rglob('*'):
            if file.is_file():
                store.put(str(file.relative_to(upload)), file.read_bytes())

        reader = MultiReader(store, root / 'cache', [{k: v for k, v in e.items() if k != 'oversize'} for e in rebuilt])
        reader.refresh()
        hits = reader.query('shared_text')['results']
        self.assertEqual([(h['path'], h['copies']) for h in hits], [('/sources/wt0/main.rs', 8)])
        self.assertLessEqual(hits[0]['snapshot_at'], before['generated_at'])
        for path, body in docs.items():
            self.assertEqual(reader.read_text(path)['chunks'][0]['lines'][0]['text'], body)


if __name__ == '__main__':
    unittest.main()
