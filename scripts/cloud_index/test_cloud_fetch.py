"""Boundary: the rclone command line. "cat" lists the object's whole folder, "copyto" does not."""
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import cloud_index as ci

FAKE = '''#!/usr/bin/env python3
import os, sys
a = sys.argv[1:]
root = os.path.dirname(os.path.abspath(__file__))
source = os.path.join(root, 'disk', a[1].split(':', 1)[1].split('/')[-1])
with open(os.path.join(root, 'log'), 'a') as log:
    log.write(a[0] + chr(10))
flaky = os.path.join(root, 'fail-once')
if os.path.exists(flaky):
    os.unlink(flaky)
    sys.exit(1)
if not os.path.exists(source):
    sys.exit(3)
data = open(source, 'rb').read()
if a[0] == 'cat':
    sys.stdout.buffer.write(data[:int(a[a.index('--head') + 1])])
elif a[0] == 'copyto':
    if len(data) > int(a[a.index('--max-transfer') + 1].rstrip('B')):
        sys.exit(8)
    open(a[2], 'wb').write(data)
'''


class CloudFetch(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix='gm-fetch-')
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.disk, self.scratch = self.root / 'disk', self.root / 'tmp'
        self.disk.mkdir()
        self.scratch.mkdir()
        rclone = self.root / 'rclone'
        rclone.write_text(FAKE)
        rclone.chmod(0o755)
        for patch in (mock.patch.object(ci, 'SOURCE_MACHINE', 'local'),
                      mock.patch.object(ci, 'RCLONE', str(rclone)),
                      mock.patch.object(ci, 'ensure_tmpfs', lambda *a, **k: None),
                      mock.patch.dict(os.environ, GREPMESH_CLOUD_GATEWAY_TMP=str(self.scratch))):
            patch.start()
            self.addCleanup(patch.stop)

    def get(self, data, limit):
        if data is not None:
            (self.disk / 'a.gz').write_bytes(data)
        return ci.CloudStore('yadisk:x').get('objects/a.gz', limit)

    def tearDown(self):
        self.assertEqual([p for p in self.scratch.rglob('*') if p.is_file()], [])

    def test_object_is_read_without_listing_its_folder(self):
        data = bytes(range(256)) * 20
        self.assertEqual(self.get(data, 100000), data)
        self.assertNotIn('cat', (self.root / 'log').read_text().split())

    def test_object_of_exactly_the_limit_is_read(self):
        self.assertEqual(len(self.get(b'z' * 1000, 1000)), 1000)

    def test_object_over_the_limit_is_refused(self):
        for size in (1001, 5 << 20):
            with self.assertRaises((ValueError, RuntimeError)):
                self.get(b'z' * size, 1000)

    def test_one_failed_download_is_repeated(self):
        (self.root / 'fail-once').touch()
        self.assertEqual(self.get(b'data', 1000), b'data')

    def test_missing_object_is_an_error(self):
        with self.assertRaises(RuntimeError):
            self.get(None, 1000)


if __name__ == '__main__':
    unittest.main()
