#!/usr/bin/env python3
"""Validate and publish a complete frozen-snapshot oversized-document stream."""
import argparse
import hashlib
import json
import sys

from cloud_index import CloudStore, MAX_DOCUMENT, json_bytes
from oversize_support import MAX_OVERSIZE_DOCUMENT, publish_oversize


def source(stream, expected_digest=None, report=None, *, expected_rows=3548165,
           expected_oversize=2718, expected_bytes=20933228526):
    logical = hashlib.sha256()
    previous = count = maximum = 0
    names = set()
    footer = None
    for line in stream:
        item = json.loads(line)
        if item.get('kind') == 'end':
            footer = item
            break
        rowid, path, body, sha = item.get('rowid'), item.get('path'), item.get('body'), item.get('sha256')
        if (item.get('kind') != 'document' or type(rowid) is not int or rowid <= previous
                or not isinstance(path, str) or not path.startswith('/') or path in names
                or not isinstance(body, str)):
            raise ValueError('Invalid or duplicate oversized source document')
        raw = body.encode('utf-8')
        if len(raw) <= MAX_DOCUMENT or hashlib.sha256(raw).hexdigest() != sha:
            raise ValueError('Oversized source content mismatch')
        if len(raw) > MAX_OVERSIZE_DOCUMENT:
            raise ValueError('Document exceeds current reader capability')
        logical.update(json_bytes([rowid, path, sha]))
        names.add(path)
        previous = rowid
        count += 1
        maximum = max(maximum, len(raw))
        yield {'path': path, 'body': body, 'sha256': sha}
    if (not footer or footer.get('rows') != expected_rows or footer.get('oversize') != expected_oversize
            or footer.get('source_body_bytes') != expected_bytes or count != expected_oversize
            or footer.get('max_oversize_bytes') != maximum
            or footer.get('logical_sha256') != logical.hexdigest()
            or (expected_digest is not None and expected_digest != logical.hexdigest())):
        raise ValueError('Frozen source stream failed complete accounting')
    if any(line.strip() for line in stream):
        raise ValueError('Unexpected trailing source data')
    if report is not None:
        report.update(source_sha256=logical.hexdigest(), max_oversize_bytes=maximum)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['validate', 'publish'])
    parser.add_argument('--source-sha256')
    parser.add_argument('--source-rows', type=int, default=3548165)
    parser.add_argument('--source-oversize', type=int, default=2718)
    parser.add_argument('--source-bytes', type=int, default=20933228526)
    parser.add_argument('--host', default='server-100')
    parser.add_argument('--snapshot', default='frozen-20261105')
    args = parser.parse_args()
    expected = {'expected_rows': args.source_rows, 'expected_oversize': args.source_oversize,
                'expected_bytes': args.source_bytes}
    if args.action == 'validate':
        # Exhaust the generator so its final source accounting is mandatory.
        report = {}
        for _ in source(sys.stdin, report=report, **expected):
            pass
        print(json.dumps({'event': 'complete_oversize_source_validated', 'documents': args.source_oversize, **report}), flush=True)
        return
    if not args.source_sha256 or len(args.source_sha256) != 64:
        raise ValueError('Verified source digest required')
    result = publish_oversize(CloudStore(), args.host, args.snapshot,
                              source(sys.stdin, args.source_sha256, **expected), chunk_bytes=8 * 1024 * 1024)
    print(json.dumps({'event': 'oversize_candidate_published', **result}), flush=True)


if __name__ == '__main__':
    main()
