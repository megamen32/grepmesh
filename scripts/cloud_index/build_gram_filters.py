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
import subprocess
import tempfile
import time
import zlib

from cloud_index import (CloudStore, MAX_MANIFEST, digest, ensure_tmpfs, put_gram_filters)
import gram_filter
from oversize_support import OversizeIndex, body_filter, filter_scope, load_chunk
from refresh_source import atomic_json


def shard_filter(store, part, scratch):
    packed = patiently(store.get, part['key'], part['packed_bytes'])
    if digest(packed) != part['packed_sha256']:
        raise ValueError('Cloud shard checksum mismatch')
    with tempfile.NamedTemporaryFile(dir=scratch, suffix='.sqlite') as file:
        file.write(gzip.decompress(packed))
        file.flush()
        connection = sqlite3.connect('file:' + file.name + '?mode=ro&immutable=1', uri=True)
        try:
            rows = connection.execute("SELECT count(*),group_concat(d.path,char(10)),b.compressed "
                                      'FROM docs d JOIN bodies b ON b.sha=d.sha GROUP BY d.sha').fetchall()
            texts = [zlib.decompress(body).decode() + '\n' + paths for _, paths, body in rows]
        finally:
            connection.close()
    if sum(count for count, _, _ in rows) != part['documents']:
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
    return patiently(put_gram_filters, store, scope, pointer['sha256'], shards, dict(zip(shards, filters)))


def patiently(load, *args, waits=(5, 20, 60, 120)):
    """A run takes tens of minutes, so it outlasts short cloud failures."""
    for wait in waits:
        try:
            return load(*args)
        except (RuntimeError, OSError, subprocess.TimeoutExpired):
            time.sleep(wait)
    return load(*args)


def record_filter(store, record):
    return body_filter(''.join(patiently(load_chunk, store, chunk) for chunk in record['chunks']))


def oversize_filter(store, host, snapshot, run=map):
    """The same for documents over 1 MiB, one filter per distinct body."""
    index = OversizeIndex(store, host, snapshot)
    pointer = json.loads(store.get(index.pointer_key, 65536))
    bodies = {r['body_sha256']: r for r in index.refresh()['records']}
    filters = dict(zip(bodies, run(record_filter, [store] * len(bodies), bodies.values())))
    return patiently(put_gram_filters, store, filter_scope(host, snapshot), pointer['sha256'], sorted(filters), filters)


def update(config, scope, change):
    """Change one entry; a scope replaced by a newer export is left alone."""
    with open(str(config) + '.lock', 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        entries = json.loads(config.read_text())
        atomic_json(config, [change(e) if e['scope'] == scope else e for e in entries])


def save_oversize(config, scope, spec):
    update(config, scope, lambda e: {**e, 'oversize': {**e['oversize'], 'gram_filter': spec}})


def save(config, scope, spec):
    update(config, scope, lambda e: {**e, 'gram_filter': spec})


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
    entries = [e for e in json.loads(args.reader_config.read_text())
               if not args.host or e['source_host'] in args.host]
    todo = [e for e in entries if not e.get('gram_filter')]
    large = [e for e in entries if e.get('oversize') and not e['oversize'].get('gram_filter')]
    with ProcessPoolExecutor(args.workers) as pool:
        for number, entry in enumerate(todo, 1):
            save(args.reader_config, entry['scope'], scope_filter(store, entry['scope'], args.root, pool.map))
            print(json.dumps({'scope': entry['scope'], 'done': number, 'of': len(todo)}), flush=True)
        for number, entry in enumerate(large, 1):
            spec = oversize_filter(store, entry['oversize']['host'], entry['oversize']['snapshot'], pool.map)
            save_oversize(args.reader_config, entry['scope'], spec)
            print(json.dumps({'oversize': entry['source_host'], 'done': number, 'of': len(large)}), flush=True)


if __name__ == '__main__':
    main()
