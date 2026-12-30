#!/usr/bin/env python3
"""Inventory a completed frozen SQLite source without exporting document text."""
import argparse
import json
from pathlib import Path
import sqlite3
import time


def inventory(path):
    path = Path(path).resolve(strict=True)
    receipt = json.loads(path.with_suffix(path.suffix + '.receipt.json').read_text())
    before = path.stat()
    if receipt.get('quick_check') != 'ok' or receipt.get('bytes') != before.st_size:
        raise ValueError('Snapshot backup receipt is missing or inconsistent')
    con = sqlite3.connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)
    con.execute('PRAGMA query_only=ON')
    con.execute('PRAGMA cache_size=-8192')
    rows = total = oversize = max_bytes = last = 0
    started = time.monotonic()
    try:
        for rowid, size in con.execute('SELECT rowid,length(CAST(c1 AS BLOB)) FROM grepmesh_documents_content ORDER BY rowid'):
            if type(rowid) is not int or rowid <= last or type(size) is not int:
                raise ValueError('Invalid source row')
            rows += 1
            total += size
            last = rowid
            oversize += int(size > 1024 * 1024)
            max_bytes = max(max_bytes, size)
            if rows % 100000 == 0:
                print(json.dumps({'event': 'inventory_progress', 'rows': rows,
                                  'oversize': oversize, 'elapsed_seconds': round(time.monotonic()-started)}), flush=True)
    finally:
        con.close()
    after = path.stat()
    if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns):
        raise RuntimeError('Source changed during inventory')
    result = {'event': 'inventory_complete', 'rows': rows, 'body_bytes': total,
              'oversize': oversize, 'max_body_bytes': max_bytes, 'last_rowid': last,
              'snapshot_sha256': receipt['sha256'], 'elapsed_seconds': round(time.monotonic()-started)}
    output = path.with_suffix(path.suffix + '.inventory.json')
    with output.open('x', encoding='utf-8') as f:
        json.dump(result, f, sort_keys=True)
    print(json.dumps(result), flush=True)


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--db', required=True)
    args = ap.parse_args()
    inventory(args.db)
