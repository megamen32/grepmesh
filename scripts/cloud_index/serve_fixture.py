#!/usr/bin/env python3
"""Test server: the real archive reader over a small in-memory archive.

Usage: serve_fixture.py PORT WORKDIR SOURCE_HOST < {"path": "body", ...}
The signing key comes from GREPMESH_CLOUD_ACL_SECRET, the reader's own id from
GREPMESH_CLOUD_HOST_ID, exactly as in production.
"""
import hashlib, json, pathlib, sys
from cloud_index import MIB, MemoryStore, Publisher, Reader, document, json_bytes, serve


def stream(documents, source_host):
    yield json.dumps({'kind': 'begin', 'format': 1, 'source_host': source_host,
                      'source_root': '/', 'policy': 'fixture'}) + '\n'
    logical = hashlib.sha256()
    for path, body in sorted(documents.items()):
        doc = document(path, body, len(body.encode()), 1)
        logical.update(json_bytes([path, doc['sha256']]))
        yield json.dumps(doc) + '\n'
    yield json.dumps({'kind': 'end', 'count': len(documents), 'skipped': {},
                      'logical_sha256': logical.hexdigest(), 'complete_for_policy': True}) + '\n'


def main():
    port, work, source_host = int(sys.argv[1]), pathlib.Path(sys.argv[2]), sys.argv[3]
    store = MemoryStore()
    Publisher(store, work).publish('fixture', stream(json.load(sys.stdin), source_host))
    serve(Reader(store, work, 'fixture', 64 * MIB), port)


if __name__ == '__main__':
    main()
