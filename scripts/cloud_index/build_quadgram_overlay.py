#!/usr/bin/env python3
"""Build one private filter overlay bound to verified cloud shard contents."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys

from cloud_index import CloudStore, Reader, ensure_tmpfs, json_bytes, quadgram_bloom_for, MIB


def build(scope, host, root, stream, output):
    ensure_tmpfs(root)
    store = CloudStore()
    pointer = json.loads(store.get('scopes/' + scope + '/latest.json', 65536))
    reader = Reader(store, root, scope, 64 * MIB, host, '/')
    manifest = reader.refresh()
    if pointer['sha256'] != json.loads(store.get('scopes/' + scope + '/latest.json', 65536))['sha256']:
        raise RuntimeError('Scope changed during admission')
    head = json.loads(next(stream))
    if head.get('kind') != 'begin' or head.get('source_host') != host:
        raise ValueError('Incorrect source stream')
    logical = hashlib.sha256()
    filters = []
    count = 0
    for number, part in enumerate(manifest['parts']):
        source_hash = hashlib.sha256()
        texts = []
        for _ in range(part['documents']):
            doc = json.loads(next(stream))
            if doc.get('kind') != 'document' or hashlib.sha256(doc['body'].encode()).hexdigest() != doc['sha256']:
                raise ValueError('Invalid source document')
            pair = json_bytes([doc['path'], doc['sha256']])
            logical.update(pair)
            source_hash.update(pair)
            texts.append(doc['body'] + '\n' + doc['path'])
            count += 1
        shard_path = reader.load(part)
        connection = sqlite3.connect(shard_path.as_uri() + '?mode=ro&immutable=1', uri=True)
        shard_hash = hashlib.sha256()
        shard_count = 0
        try:
            for path, sha in connection.execute('SELECT path,sha FROM docs ORDER BY id'):
                shard_hash.update(json_bytes([path, sha]))
                shard_count += 1
        finally:
            connection.close()
        if shard_count != part['documents'] or shard_hash.digest() != source_hash.digest():
            raise ValueError('Source documents do not match cloud shard')
        filters.append({'shard_sha256': part['sha256'], 'quadgram': quadgram_bloom_for(texts)})
        print(json.dumps({'event': 'filter_ready', 'shard': number, 'documents': shard_count}), file=sys.stderr, flush=True)
    footer = json.loads(next(stream))
    if (footer.get('kind') != 'end' or not footer.get('complete_for_policy')
            or footer.get('count') != count or count != manifest['documents']
            or footer.get('logical_sha256') != logical.hexdigest()
            or manifest['logical_sha256'] != logical.hexdigest()):
        raise ValueError('Complete source/manifest accounting mismatch')
    if any(line.strip() for line in stream):
        raise ValueError('Trailing source content')
    if pointer['sha256'] != json.loads(store.get('scopes/' + scope + '/latest.json', 65536))['sha256']:
        raise RuntimeError('Scope changed while building the overlay')
    overlay = {'format': 1, 'scope': scope, 'source_host': host,
               'manifest_sha256': pointer['sha256'], 'documents': count, 'filters': filters}
    path = Path(output)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'wb') as f:
        f.write(json_bytes(overlay))
        f.flush()
        os.fsync(f.fileno())
    print(json.dumps({'event': 'overlay_built', 'scope': scope, 'documents': count,
                      'shards': len(filters), 'bytes': path.stat().st_size}), flush=True)


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--scope', required=True)
    ap.add_argument('--host', required=True)
    ap.add_argument('--root', type=Path, required=True)
    ap.add_argument('--output', required=True)
    args = ap.parse_args()
    os.umask(0o077)
    build(args.scope, args.host, args.root, sys.stdin, args.output)
