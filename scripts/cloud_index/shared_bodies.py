"""One text, many paths: how the archive stores identical files once.

Worktrees and backups repeat the same files, so one text often has dozens of
paths. A source stream is split by the hash of the text, which brings all its
copies into one partition. There the text and its index row are written once,
next to the list of paths. All functions here are pure.
"""
from __future__ import annotations
import hashlib
import json

MAX_COPIES = 4096   # paths per record, so that one record always fits a shard
NAMED_COPIES = 5    # other paths named in a search hit


def json_bytes(obj) -> bytes:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')


def bucket_of(sha, buckets):
    return int(sha[:16], 16) % buckets


def record_paths(record):
    """[(path, size, mtime_ns)] of one stream record: its own path, then the copies."""
    return [(record['path'], record['size'], record['mtime_ns']), *map(tuple, record.get('copies', ()))]


def split_record(record, copies):
    """The record with its copies; more than MAX_COPIES of them go to further records."""
    yield {**record, 'copies': copies[:MAX_COPIES]}
    for start in range(MAX_COPIES, len(copies), MAX_COPIES + 1):
        (path, size, mtime_ns), *rest = copies[start:start + MAX_COPIES + 1]
        yield {**record, 'path': path, 'size': size, 'mtime_ns': mtime_ns, 'copies': rest}


def with_copies(lines, copies, expected):
    """Stream lines with copies attached and a footer that accounts for every path.

    `copies` is {sha256: [[path, size, mtime_ns], ...]}.
    """
    h, count = hashlib.sha256(), 0
    for line in lines:
        record = json.loads(line)
        if record['kind'] == 'end':
            if count != expected:
                raise ValueError('Partition accounting mismatch')
            yield json.dumps({**record, 'count': count, 'logical_sha256': h.hexdigest()}) + '\n'
        elif record['kind'] != 'document':
            yield line
        else:
            for part in split_record(record, copies.get(record['sha256'], [])):
                for path, _, _ in record_paths(part):
                    h.update(json_bytes([path, record['sha256']]))
                    count += 1
                yield json.dumps(part, ensure_ascii=False) + '\n'


def shown_path(paths):
    """The path that stands for all copies: usually the main checkout, not a worktree."""
    return min(paths, key=lambda path: (len(path), path))


def copies_of(shown, paths):
    """Hit fields that tell about the other places of the same text."""
    others = sorted(path for path in paths if path != shown)
    return {'copies': len(others), 'copy_paths': others[:NAMED_COPIES]}


def snapshot_time(head, now):
    """When the text was read: a repacked archive keeps its time, a fresh stream has none."""
    return head.get('generated_at') or now
