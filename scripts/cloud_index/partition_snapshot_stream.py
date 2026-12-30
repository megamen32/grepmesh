#!/usr/bin/env python3
"""Partition one verified snapshot stream into bounded private build inputs."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys


def canon(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')


def partition(stream, directory, buckets):
    if not 1 <= buckets <= 64:
        raise ValueError('Invalid bucket count')
    root = Path(directory)
    root.mkdir(mode=0o700)  # refuse collision or reuse of incomplete data
    if shutil.disk_usage(root).free < 20 * 1024**3:
        raise RuntimeError('Insufficient scratch disk space')
    files = []
    counts = [0] * buckets
    hashes = [hashlib.sha256() for _ in range(buckets)]
    source_hash = hashlib.sha256()
    total = 0
    try:
        header = json.loads(next(stream))
        if header.get('kind') != 'begin' or header.get('format') != 1:
            raise ValueError('Missing source stream header')
        for i in range(buckets):
            out = gzip.open(root / ('%02d.jsonl.gz.partial' % i), 'xt', encoding='utf-8', compresslevel=1)
            out.write(json.dumps(header, ensure_ascii=False) + '\n')
            files.append(out)
        footer = None
        for line in stream:
            record = json.loads(line)
            if record.get('kind') == 'end':
                footer = record
                break
            if record.get('kind') != 'document' or not isinstance(record.get('path'), str):
                raise ValueError('Invalid stream document')
            pair = canon([record['path'], record['sha256']])
            source_hash.update(pair)
            bucket = int.from_bytes(hashlib.sha256(record['path'].encode('utf-8')).digest()[:8], 'big') % buckets
            hashes[bucket].update(pair)
            files[bucket].write(line)
            counts[bucket] += 1
            total += 1
            if total % 10000 == 0 and shutil.disk_usage(root).free < 10 * 1024**3:
                raise RuntimeError('Scratch disk reserve exhausted')
        if (not footer or not footer.get('complete_for_policy') or footer.get('count') != total
                or footer.get('logical_sha256') != source_hash.hexdigest()):
            raise ValueError('Source stream failed count or digest validation')
        if any(line.strip() for line in stream):
            raise ValueError('Unexpected content after source footer')
        for i, out in enumerate(files):
            out.write(json.dumps({'kind': 'end', 'count': counts[i], 'logical_sha256': hashes[i].hexdigest(),
                                  'complete_for_policy': True, 'skipped': footer.get('skipped', {})}) + '\n')
            out.close()
        files.clear()
        for i in range(buckets):
            (root / ('%02d.jsonl.gz.partial' % i)).rename(root / ('%02d.jsonl.gz' % i))
        receipt = {'source_rows': footer['source_rows'], 'documents': total, 'skipped': footer['skipped'],
                   'source_sha256': source_hash.hexdigest(), 'counts': counts, 'buckets': buckets}
        with (root / 'complete.json').open('x', encoding='utf-8') as out:
            json.dump(receipt, out, sort_keys=True)
        print(json.dumps(receipt, sort_keys=True), flush=True)
    finally:
        for out in files:
            out.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--directory', required=True)
    parser.add_argument('--buckets', type=int, default=32)
    args = parser.parse_args()
    os.umask(0o077)
    partition(sys.stdin, args.directory, args.buckets)
