#!/usr/bin/env python3
"""Stream one explicitly bounded rowid range of a frozen SQLite source.

The output is compatible with cloud_index.Publisher. This is a private build
input, not a complete live-source scan or permission to delete the source.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys

from cloud_index import MAX_DOCUMENT, document, json_bytes


def scan(db_path, host, after, through, output):
    if not host or not 0 <= after < through:
        raise ValueError('Invalid source identity or rowid range')
    db_path = Path(db_path).resolve(strict=True)
    before = db_path.stat()
    connection = sqlite3.connect(db_path.as_uri() + '?mode=ro&immutable=1', uri=True)
    connection.execute('PRAGMA query_only=ON')
    connection.execute('PRAGMA cache_size=-8192')
    output.write(json.dumps({'kind': 'begin', 'format': 1, 'source_host': host,
        'source_root': '/', 'policy': 'frozen SQLite bounded rowid range; excludes oversized bodies; private candidate'}, ensure_ascii=False) + '\n')
    digest = hashlib.sha256()
    count = oversized = source_rows = 0
    try:
        for rowid, path, body in connection.execute(
            'SELECT rowid,c0,c1 FROM grepmesh_documents_content WHERE rowid>? AND rowid<=? ORDER BY rowid', (after, through)):
            source_rows += 1
            if not isinstance(path, str) or not path.startswith('/') or not isinstance(body, str):
                raise ValueError('Invalid frozen source record')
            if len(body.encode('utf-8')) > MAX_DOCUMENT:
                oversized += 1
                continue
            item = document(path, body, 0, 0)
            digest.update(json_bytes([path, item['sha256']]))
            output.write(json.dumps(item, ensure_ascii=False) + '\n')
            count += 1
    finally:
        connection.close()
    after_stat = db_path.stat()
    if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (after_stat.st_dev, after_stat.st_ino, after_stat.st_size, after_stat.st_mtime_ns):
        raise RuntimeError('Frozen source changed during scan')
    output.write(json.dumps({'kind': 'end', 'count': count, 'logical_sha256': digest.hexdigest(),
        'complete_for_policy': True, 'skipped': {'oversized_historical_body': oversized},
        'source_rows': source_rows, 'after_rowid': after, 'through_rowid': through}) + '\n')
    output.flush()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--db', required=True)
    parser.add_argument('--host', required=True)
    parser.add_argument('--after', type=int, default=0)
    parser.add_argument('--through', type=int, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    scan(args.db, args.host, args.after, args.through, sys.stdout)
