#!/usr/bin/env python3
"""Stream large bodies from a frozen snapshot, ending with exact accounting."""
import argparse
import hashlib
import json
from pathlib import Path
import sqlite3
import sys

from cloud_index import MAX_DOCUMENT, json_bytes


def scan(db_path, output, expected_rows, expected_oversize, expected_bytes):
    path = Path(db_path).resolve(strict=True)
    before = path.stat()
    connection = sqlite3.connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)
    connection.execute('PRAGMA query_only=ON')
    connection.execute('PRAGMA cache_size=-8192')
    count = oversize = total_bytes = max_bytes = 0
    fingerprint = hashlib.sha256()
    try:
        for rowid, name, body in connection.execute('SELECT rowid,c0,c1 FROM grepmesh_documents_content ORDER BY rowid'):
            if not isinstance(name, str) or not name.startswith('/') or not isinstance(body, str):
                raise ValueError('Invalid source row')
            raw = body.encode('utf-8')
            size = len(raw)
            total_bytes += size
            count += 1
            if size <= MAX_DOCUMENT:
                continue
            sha = hashlib.sha256(raw).hexdigest()
            fingerprint.update(json_bytes([rowid, name, sha]))
            oversize += 1
            max_bytes = max(max_bytes, size)
            output.write(json.dumps({'kind': 'document', 'rowid': rowid, 'path': name,
                                     'sha256': sha, 'body': body}, ensure_ascii=False) + '\n')
    finally:
        connection.close()
    after = path.stat()
    if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
        raise RuntimeError('Source changed during scan')
    if (count, oversize, total_bytes) != (expected_rows, expected_oversize, expected_bytes):
        raise ValueError('Snapshot row or size accounting mismatch')
    output.write(json.dumps({'kind': 'end', 'rows': count, 'oversize': oversize,
        'source_body_bytes': total_bytes, 'max_oversize_bytes': max_bytes,
        'logical_sha256': fingerprint.hexdigest()}) + '\n')
    output.flush()


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--db', required=True)
    ap.add_argument('--expected-rows', type=int, required=True)
    ap.add_argument('--expected-oversize', type=int, required=True)
    ap.add_argument('--expected-bytes', type=int, required=True)
    args = ap.parse_args()
    scan(args.db, sys.stdout, args.expected_rows, args.expected_oversize, args.expected_bytes)
