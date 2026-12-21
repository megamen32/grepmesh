#!/usr/bin/env python3
"""Create a separate SQLite online backup with disk and WAL guards."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import time


def freeze(source, destination):
    source = Path(source).resolve(strict=True)
    destination = Path(destination)
    if not destination.is_absolute() or source == destination:
        raise ValueError('Distinct absolute source and destination required')
    minimum_free = 12 * 1024**3
    if shutil.disk_usage(destination.parent).free < source.stat().st_size + minimum_free:
        raise RuntimeError('Insufficient free space for snapshot and reserve')
    fd = os.open(destination, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    os.close(fd)
    source_conn = sqlite3.connect(source.as_uri() + '?mode=ro', uri=True, timeout=10)
    # Keep one WAL snapshot throughout backup. Without an explicit read
    # transaction, concurrent commits can restart the backup indefinitely.
    source_conn.execute('BEGIN')
    source_conn.execute('SELECT count(*) FROM sqlite_schema').fetchone()
    target_conn = sqlite3.connect(destination)
    start = time.monotonic()
    last = 0
    def progress(status, remaining, total):
        nonlocal last
        wal = Path(str(source) + '-wal')
        wal_bytes = wal.stat().st_size if wal.exists() else 0
        if wal_bytes > 2 * 1024**3 or shutil.disk_usage(destination.parent).free < minimum_free:
            raise RuntimeError('WAL or disk reserve exceeded during backup')
        now = time.monotonic()
        if now - last >= 30:
            print(json.dumps({'event': 'backup_progress', 'remaining_pages': remaining,
                              'total_pages': total, 'wal_bytes': wal_bytes}), flush=True)
            last = now
    try:
        source_conn.backup(target_conn, pages=1024, progress=progress, sleep=0.1)
        # The backup is finished; release the pinned source WAL snapshot
        # before potentially long target verification and hashing.
        source_conn.close()
        result = target_conn.execute('PRAGMA quick_check').fetchone()[0]
        if result != 'ok':
            raise RuntimeError('SQLite backup quick_check failed')
    finally:
        target_conn.close()
        source_conn.close()
    sha = hashlib.sha256()
    with destination.open('rb') as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b''):
            sha.update(chunk)
    result = {'event': 'backup_complete', 'bytes': destination.stat().st_size,
              'sha256': sha.hexdigest(), 'quick_check': 'ok',
              'elapsed_seconds': round(time.monotonic()-start)}
    with destination.with_suffix(destination.suffix + '.receipt.json').open('x', encoding='utf-8') as f:
        json.dump(result, f, sort_keys=True)
    print(json.dumps(result), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--source', required=True)
    parser.add_argument('--destination', required=True)
    args = parser.parse_args()
    os.umask(0o077)
    freeze(args.source, args.destination)
