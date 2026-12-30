#!/usr/bin/env python3
"""Publish a verified, private, content-addressed quadgram overlay once."""
import argparse
import base64
import json
import os
from pathlib import Path
import re
import stat
import subprocess

from cloud_index import CloudStore, MAX_MANIFEST, QUADGRAM_BLOOM_BYTES, digest, valid_key


def publish(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1
                or info.st_mode & 0o077 or not 1 <= info.st_size <= MAX_MANIFEST):
            raise ValueError('Unsafe or oversized overlay input')
        with os.fdopen(fd, 'rb') as f:
            fd = None
            raw = f.read(MAX_MANIFEST + 1)
    finally:
        if fd is not None:
            os.close(fd)
    if len(raw) != info.st_size:
        raise ValueError('Overlay input changed while reading')
    overlay = json.loads(raw)
    scope = overlay.get('scope')
    if not isinstance(scope, str) or not re.fullmatch(r'[a-z0-9][a-z0-9_-]{0,79}', scope):
        raise ValueError('Invalid scope')
    store = CloudStore()
    pointer = json.loads(store.get('scopes/' + scope + '/latest.json', 65536))
    if pointer.get('sha256') != overlay.get('manifest_sha256'):
        raise ValueError('Source pointer changed')
    manifest_raw = store.get(pointer['manifest'], MAX_MANIFEST)
    if digest(manifest_raw) != pointer['sha256']:
        raise ValueError('Source manifest hash mismatch')
    manifest = json.loads(manifest_raw)
    filters = overlay.get('filters')
    if (overlay.get('format') != 1 or overlay.get('documents') != manifest['documents']
            or overlay.get('source_host') != manifest['source_host'] or not isinstance(filters, list)
            or len(filters) != len(manifest['parts'])):
        raise ValueError('Overlay source accounting mismatch')
    for part, entry in zip(manifest['parts'], filters):
        if entry.get('shard_sha256') != part['sha256']:
            raise ValueError('Overlay shard binding mismatch')
        if len(base64.b64decode(entry.get('quadgram', ''), validate=True)) != QUADGRAM_BLOOM_BYTES:
            raise ValueError('Invalid quadgram filter length')
    sha = digest(raw)
    key = valid_key('overlays/quadgram/' + scope + '/' + sha + '.json')
    check = subprocess.run(store.command(['lsjson', store.prefix + '/' + key, '--stat']),
                           capture_output=True, timeout=45)
    if check.returncode == 0:
        previous = store.get(key, MAX_MANIFEST)
        if digest(previous) != sha:
            raise ValueError('Existing overlay conflicts')
        reused = True
    elif check.returncode in (3, 4) and any(x in check.stderr.decode('utf-8', 'replace').lower()
                                            for x in ('directory not found', 'object not found', 'file not found')):
        # Do not retry an uncertain upload: leave reconciliation to the caller.
        store.put(key, raw)
        reused = False
    else:
        raise RuntimeError('Overlay existence unresolved; no write')
    if digest(store.get(key, MAX_MANIFEST)) != sha:
        raise RuntimeError('Overlay readback mismatch')
    print(json.dumps({'event': 'overlay_published', 'scope': scope, 'key': key,
                      'sha256': sha, 'documents': overlay['documents'], 'shards': len(filters),
                      'reused': reused}), flush=True)


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--input', required=True, type=Path)
    args = ap.parse_args()
    publish(args.input)
