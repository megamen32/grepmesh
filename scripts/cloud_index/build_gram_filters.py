#!/usr/bin/env python3
"""Build shard filters for archives that were published without them.

Reads the published shards, so no new export is needed. Scopes that already have
a filter are skipped, and the config is saved after each scope: a stopped run
continues where it left off. Restart the reader afterwards.
"""
import argparse
from concurrent.futures import ProcessPoolExecutor
import fcntl
import gzip
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import zlib

from cloud_index import (CloudStore, MAX_MANIFEST, digest, ensure_tmpfs, put_gram_filters)
import gram_filter
from refresh_source import atomic_json


def shard_filter(store, part, scratch):
    packed = store.get(part['key'], part['packed_bytes'])
    if digest(packed) != part['packed_sha256']:
        raise ValueError('Cloud shard checksum mismatch')
    with tempfile.NamedTemporaryFile(dir=scratch, suffix='.sqlite') as file:
        file.write(gzip.decompress(packed))
        file.flush()
        connection = sqlite3.connect('file:' + file.name + '?mode=ro&immutable=1', uri=True)
        try:
            rows = connection.execute('SELECT d.path,b.compressed FROM docs d JOIN bodies b ON b.sha=d.sha')
            texts = [zlib.decompress(body).decode() + '\n' + path for path, body in rows]
        finally:
            connection.close()
    if len(texts) != part['documents']:
        raise ValueError('Shard row accounting mismatch')
    return gram_filter.build(['\n'.join(texts)])


def scope_filter(store, scope, scratch, run=map):
    """Build and store the filters of one scope; returns the config reference."""
    pointer = json.loads(store.get('scopes/' + scope + '/latest.json', 65536))
    blob = store.get(pointer['manifest'], MAX_MANIFEST)
    if digest(blob) != pointer['sha256']:
        raise ValueError('Manifest checksum mismatch')
    parts = json.loads(blob)['parts']
    filters = run(shard_filter, [store] * len(parts), parts, [scratch] * len(parts))
    shards = [part['sha256'] for part in parts]
    return put_gram_filters(store, scope, pointer['sha256'], shards, dict(zip(shards, filters)))


def save(config, scope, spec):
    """Add one reference; a scope replaced by a newer export is left alone."""
    with open(str(config) + '.lock', 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        entries = json.loads(config.read_text())
        atomic_json(config, [{**e, 'gram_filter': spec} if e['scope'] == scope else e for e in entries])


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--reader-config', type=Path, required=True)
    ap.add_argument('--root', type=Path, required=True, help='tmpfs directory for one shard per worker')
    ap.add_argument('--host', action='append', help='only these source hosts')
    ap.add_argument('--workers', type=int, default=3)
    args = ap.parse_args()
    os.umask(0o077)
    ensure_tmpfs(args.root)
    store = CloudStore()
    todo = [e for e in json.loads(args.reader_config.read_text())
            if not e.get('gram_filter') and (not args.host or e['source_host'] in args.host)]
    with ProcessPoolExecutor(args.workers) as pool:
        for number, entry in enumerate(todo, 1):
            save(args.reader_config, entry['scope'], scope_filter(store, entry['scope'], args.root, pool.map))
            print(json.dumps({'scope': entry['scope'], 'done': number, 'of': len(todo)}), flush=True)


if __name__ == '__main__':
    main()
