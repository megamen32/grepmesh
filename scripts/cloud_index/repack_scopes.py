#!/usr/bin/env python3
"""Write one host's archived documents as a source stream, read from the cloud.

Use it in place of the exporter to rebuild an archive in the current layout
without reading the host's disks again:

    repack_scopes.py --reader-config scopes.json --host server-88 --root /dev/shm/x \
        | refresh_source.py --host server-88 --source-root / ...

Documents over 1 MiB are stored once per text already: they stay where they
are, and the stream header carries the reference to them.
"""
from __future__ import annotations
import argparse
from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import itertools
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import zlib

from build_gram_filters import patiently
from cloud_index import CloudStore, MAX_MANIFEST, digest, ensure_tmpfs
from shared_bodies import json_bytes


def header(entries, manifests):
    """Stream header for one host's scopes; they must be one complete snapshot."""
    first = manifests[0]
    for manifest in manifests:
        if not manifest['complete_for_policy']:
            raise ValueError('Archive snapshot is incomplete')
        if any(manifest[key] != first[key] for key in ('source_host', 'source_root')):
            raise ValueError('Scopes of different sources')
    large = [entry['oversize'] for entry in entries if entry.get('oversize')]
    if len(large) > 1:
        raise ValueError('More than one list of large documents')
    return {'kind': 'begin', 'format': 1, 'source_host': first['source_host'],
            'source_root': first['source_root'], 'policy': first['policy'],
            'generated_at': min(m['generated_at'] for m in manifests),
            **({'oversize': large[0]} if large else {})}


def stream(head, documents, expected, skipped):
    """JSONL stream with a footer; fewer documents than promised is an error."""
    yield json.dumps(head, ensure_ascii=False) + '\n'
    h, count = hashlib.sha256(), 0
    for path, size, mtime_ns, sha, body in documents:
        h.update(json_bytes([path, sha]))
        count += 1
        yield json.dumps({'kind': 'document', 'path': path, 'body': body, 'size': size,
                          'mtime_ns': mtime_ns, 'sha256': sha}, ensure_ascii=False) + '\n'
    if count != expected:
        raise ValueError('Archive accounting mismatch')
    yield json.dumps({'kind': 'end', 'count': count, 'logical_sha256': h.hexdigest(),
                      'complete_for_policy': True, 'skipped': skipped}) + '\n'


def load_manifest(store, scope):
    pointer = json.loads(patiently(store.get, 'scopes/' + scope + '/latest.json', 65536))
    blob = patiently(store.get, pointer['manifest'], MAX_MANIFEST)
    if digest(blob) != pointer['sha256']:
        raise ValueError('Manifest checksum mismatch')
    return json.loads(blob)


def shard_documents(store, part, root):
    """[(path, size, mtime_ns, sha, body)] of one shard, of either layout."""
    packed = patiently(store.get, part['key'], part['packed_bytes'])
    if digest(packed) != part['packed_sha256']:
        raise ValueError('Cloud shard checksum mismatch')
    with tempfile.NamedTemporaryFile(dir=root, suffix='.sqlite') as file:
        file.write(gzip.decompress(packed))
        file.flush()
        connection = sqlite3.connect('file:' + file.name + '?mode=ro&immutable=1', uri=True)
        try:
            bodies = {sha: zlib.decompress(blob).decode()
                      for sha, blob in connection.execute('SELECT sha,compressed FROM bodies')}
            return [(path, size, mtime_ns, sha, bodies[sha]) for path, size, mtime_ns, sha
                    in connection.execute('SELECT path,size,mtime_ns,sha FROM docs ORDER BY id')]
        finally:
            connection.close()


def ahead(pool, function, items, width):
    """map() that keeps only `width` results in memory at a time."""
    items = iter(items)
    waiting = [pool.submit(function, item) for item in itertools.islice(items, width)]
    while waiting:
        yield waiting.pop(0).result()
        waiting += [pool.submit(function, item) for item in itertools.islice(items, 1)]


def repack(store, entries, root, workers=4):
    with ThreadPoolExecutor(workers) as pool:
        manifests = list(pool.map(lambda entry: load_manifest(store, entry['scope']), entries))
        parts = [part for manifest in manifests for part in manifest['parts']]
        shards = ahead(pool, lambda part: shard_documents(store, part, root), parts, workers)
        yield from stream(header(entries, manifests), itertools.chain.from_iterable(shards),
                          sum(m['documents'] for m in manifests), manifests[0]['skipped'])


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--reader-config', type=Path, required=True)
    ap.add_argument('--host', required=True)
    ap.add_argument('--root', type=Path, required=True, help='tmpfs directory for a few shards')
    args = ap.parse_args()
    os.umask(0o077)
    ensure_tmpfs(args.root)
    entries = [e for e in json.loads(args.reader_config.read_text()) if e['source_host'] == args.host]
    if not entries:
        raise ValueError('No archive of this host')
    sys.stdout.reconfigure(encoding='utf-8')
    for line in repack(CloudStore(), entries, args.root):
        sys.stdout.write(line)


if __name__ == '__main__':
    main()
