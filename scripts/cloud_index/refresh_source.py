#!/usr/bin/env python3
"""Publish a complete source stream in RAM, then switch one host's cloud scopes.

Input is the existing begin/document/end JSONL contract. No native database is
needed. Immutable objects are uploaded in one rclone batch; the reader config
changes only after that batch succeeds. Original files are never modified.
"""
from __future__ import annotations
import argparse
import contextlib
import fcntl
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile

from cloud_index import (CloudStore, Publisher, MAX_DOCUMENT, digest,
                         ensure_tmpfs, json_bytes, safe_scope, valid_key)
from oversize_support import MAX_OVERSIZE_DOCUMENT, publish_oversize
from shared_bodies import bucket_of, with_copies
from cloud_outbox import Outbox, OutboxFull


class StagingStore:
    def __init__(self, root, reserve):
        self.root, self.reserve, self.puts = root, reserve, 0

    def put(self, key, data):
        path = self.root / valid_key(key)
        if not staging_headroom_ok(self.root, len(data), self.reserve):
            raise RuntimeError('RAM staging reserve exhausted')
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        self.puts += 1


def host_available_bytes():
    """Real memory headroom of this host, in bytes.

    The staging root is tmpfs. On a host without swap, tmpfs pages ARE the
    host's memory, so the filesystem's free space is not headroom:
    `/dev/shm` can report tens of gigabytes free while the host has a few
    gigabytes left for everything else. `MemAvailable` is the number that
    counts, and it is the same number the fleet-health RAM signal measures.
    """
    try:
        with open('/proc/meminfo', 'rb') as handle:
            for line in handle:
                if line.startswith(b'MemAvailable:'):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        return None
    return None


def staging_headroom_ok(root, need_bytes, reserve_bytes):
    """True when the staging may take `need_bytes` and still keep the reserve.

    Two bounds apply and both must hold: the tmpfs must have room for the
    bytes, and the host must keep the reserve of real memory afterwards.
    The second bound is the one that was missing: the free space of a tmpfs
    filesystem is not the host's memory headroom, so a staging of several
    gigabytes could be admitted on a host that had no memory left for
    anything else. That is what pushed server-100 into the fleet-health RAM
    episode `inc_d9813600f2e64b5b8b46e686d56b6668` (2026-11-09).
    """
    try:
        free = shutil.disk_usage(root).free
    except OSError:
        return False
    if free < need_bytes + reserve_bytes:
        return False
    available = host_available_bytes()
    if available is None:
        return True
    return available - need_bytes >= reserve_bytes


def partition(stream, root, host, source_root, buckets, reserve):
    """Keep compressed streams only; a failed/incomplete scan cannot be published.

    Partitions are chosen by text, not by path: `N.gz` holds every text once,
    `N.copies.gz` the further paths of the same texts.
    """
    if not 1 <= buckets <= 64:
        raise ValueError('Expected 1..64 partitions')
    header = json.loads(next(stream))
    if (header.get('kind') != 'begin' or header.get('format') != 1
            or header.get('source_host') != host
            or header.get('source_root') != source_root):
        raise ValueError('Source identity does not match admitted source')
    counts = [0] * buckets
    seen = set()
    source_hash = hashlib.sha256()
    total = oversized = 0
    footer = None
    with contextlib.ExitStack() as stack:
        outputs = [stack.enter_context(gzip.open(root / f'{i}.gz', 'wt',
                    encoding='utf-8', compresslevel=1)) for i in range(buckets)]
        copies = [stack.enter_context(gzip.open(root / f'{i}.copies.gz', 'wt',
                    encoding='utf-8', compresslevel=1)) for i in range(buckets)]
        large = stack.enter_context(gzip.open(root / 'oversize.gz', 'wt',
                                    encoding='utf-8', compresslevel=1))
        for out in outputs:
            out.write(json.dumps(header, ensure_ascii=False) + '\n')
        for line in stream:
            if len(line) > MAX_OVERSIZE_DOCUMENT * 7:
                raise ValueError('Source record exceeds extraction bound')
            item = json.loads(line)
            if item.get('kind') == 'end':
                footer = item
                break
            if item.get('kind') != 'document':
                raise ValueError('Invalid source record')
            path, body = item['path'], item['body']
            p = Path(path)
            if not p.is_absolute() or '..' in p.parts or not p.is_relative_to(source_root):
                raise ValueError('Path outside admitted source')
            raw = body.encode('utf-8')
            if len(raw) > MAX_OVERSIZE_DOCUMENT or digest(raw) != item['sha256']:
                raise ValueError('Invalid source body')
            pair = json_bytes([path, item['sha256']])
            source_hash.update(pair)
            total += 1
            if len(raw) > MAX_DOCUMENT:
                large.write(line)
                oversized += 1
            else:
                sha = item['sha256']
                bucket = bucket_of(sha, buckets)
                counts[bucket] += 1
                if sha in seen:
                    copies[bucket].write(json.dumps([sha, path, item['size'], item['mtime_ns']],
                                                    ensure_ascii=False) + '\n')
                else:
                    seen.add(sha)
                    outputs[bucket].write(line)
            if total % 1000 == 0:
                for out in outputs + copies:
                    out.flush()
                large.flush()
                if not staging_headroom_ok(root, 0, reserve):
                    raise RuntimeError('RAM stream reserve exhausted')
        if (not footer or footer.get('complete_for_policy') is not True
                or footer.get('count') != total
                or footer.get('logical_sha256') != source_hash.hexdigest()
                or any(line.strip() for line in stream)):
            raise ValueError('Incomplete source scan; current scopes preserved')
        for out in outputs:
            out.write(json.dumps({'kind': 'end', 'complete_for_policy': True, 'skipped': footer.get('skipped', {})}) + '\n')
    # Include policy and per-document metadata in publication identity: body-only
    # equality must not make a changed source policy reuse an old manifest.
    identity = hashlib.sha256(json_bytes({'header': header,
                                         'layout': 'source-refresh-v3-shared-bodies'}))
    names = [name for i in range(buckets) for name in (f'{i}.gz', f'{i}.copies.gz')]
    for name in names + ['oversize.gz']:
        with gzip.open(root / name, 'rb') as f:
            for block in iter(lambda: f.read(1024 * 1024), b''):
                identity.update(block)
    if oversized and header.get('oversize'):
        raise ValueError('Large documents both in the stream and by reference')
    return {'generation': identity.hexdigest()[:24], 'documents': total,
            'oversize': header.get('oversize'),
            'oversized': oversized, 'texts': len(seen), 'counts': counts, 'skipped': footer.get('skipped', {})}


def read_copies(file):
    copies = {}
    with gzip.open(file, 'rt', encoding='utf-8') as lines:
        for line in lines:
            sha, *place = json.loads(line)
            copies.setdefault(sha, []).append(place)
    return copies


def build(staging, scratch, receipt, host, source_root, buckets):
    stem = safe_scope('live-' + host + '-' + receipt['generation'])
    entries = []
    for i in range(buckets):
        scope = safe_scope(stem + f'-b{i:02}')
        with gzip.open(scratch / f'{i}.gz', 'rt', encoding='utf-8') as stream:
            publisher = Publisher(staging, scratch, 16 * 1024 * 1024, 8192, gram_filter=True)
            publisher.publish(scope, with_copies(stream, read_copies(scratch / f'{i}.copies.gz'),
                                                 receipt['counts'][i]))
        # Staging lives in RAM: release each partition once it is indexed.
        (scratch / f'{i}.gz').unlink()
        (scratch / f'{i}.copies.gz').unlink()
        # No partition_count: it tells the reader that paths were split by hash,
        # while these partitions are split by text and a read asks each of them.
        entries.append({'scope': scope, 'source_host': host, 'source_root': source_root,
                        'gram_filter': publisher.gram_spec})
    if receipt['oversized']:
        snapshot = receipt['generation']
        with gzip.open(scratch / 'oversize.gz', 'rt', encoding='utf-8') as stream:
            large = publish_oversize(staging, host, snapshot, (json.loads(x) for x in stream),
                                     chunk_bytes=4 * 1024 * 1024, gram_filter=True)
        (scratch / 'oversize.gz').unlink()
        entries[0]['oversize'] = {'host': host, 'snapshot': snapshot,
                                  'gram_filter': large['gram_filter']}
    elif receipt.get('oversize'):
        # A repacked archive keeps its large documents where they are.
        entries[0]['oversize'] = receipt['oversize']
    return entries


def prune_orphan_staging(root: Path) -> list:
    """Remove staging directories left behind by an interrupted earlier run.

    The caller holds this host's exclusive `refresh.lock` for the whole run,
    so no other refresh can be working under this root: every `source-*`
    directory that exists here belongs to a run that was killed and never
    released its RAM. The root is tmpfs, so such a directory is
    unreclaimable without swap and counts fully against the host's memory.
    """
    removed = []
    try:
        entries = sorted(root.iterdir())
    except OSError:
        return removed
    for entry in entries:
        if not entry.name.startswith('source-') or not entry.is_dir():
            continue
        try:
            shutil.rmtree(entry)
        except OSError:
            continue
        removed.append(entry.name)
    return removed


def _terminate(signum, _frame):
    """Turn a stop signal into an exception so the staging directory unwinds.

    SIGTERM is systemd's default stop signal and it ends the process without
    unwinding, so `tempfile.TemporaryDirectory.__exit__` never runs and the
    RAM staging directory survives the process. Exiting through an exception
    runs the cleanup instead. The fleet-health RAM incident
    inc_ce74f52d22584d69bb2b0f223ee8d988 on server-100 was caused by exactly
    that: a refresh killed on its three hour limit left 3536 MB of staging
    directory in the host's tmpfs, unreclaimable without swap.
    """
    raise SystemExit(128 + signum)


def atomic_json(path, data):
    fd, temp = tempfile.mkstemp(prefix=path.name + '.', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as out:
            out.write(json_bytes(data))
            out.flush()
            os.fsync(out.fileno())
        os.replace(temp, path)
    finally:
        Path(temp).unlink(missing_ok=True)


def deliver(args, staging_dir, entries):
    if os.environ.get('GREPMESH_CLOUD_GATEWAY') != 'local':
        raise ValueError('Run batch publisher on the existing rclone owner host')
    cloud = CloudStore()
    subprocess.run(cloud.command(['copy', str(staging_dir), cloud.prefix,
                   '--checksum', '--transfers', '8', '--checkers', '16',
                   '--stats', '30s', '--stats-one-line', '--stats-log-level', 'NOTICE']),
                   stdin=subprocess.DEVNULL, check=True, timeout=10800)
    with open(str(args.reader_config) + '.lock', 'a') as config_lock:
        fcntl.flock(config_lock, fcntl.LOCK_EX)
        current = json.loads(args.reader_config.read_text())
        replacement = [x for x in current if x['source_host'] != args.host] + entries
        if len(replacement) > 128:
            raise ValueError('Reader scope capacity exceeded')
        atomic_json(args.reader_config, replacement)
        try:
            if args.restart_service:
                subprocess.run(['systemctl', '--user', 'restart', args.restart_service],
                               check=True, timeout=60)
        except BaseException:
            atomic_json(args.reader_config, current)
            raise


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--host', required=True)
    ap.add_argument('--source-root', required=True)
    ap.add_argument('--root', type=Path, required=True)
    ap.add_argument('--reader-config', type=Path, required=True)
    ap.add_argument('--buckets', type=int, default=16)
    ap.add_argument('--reserve-mib', type=int, default=2048)
    ap.add_argument('--restart-service')
    ap.add_argument('--outbox-dir', type=Path)
    ap.add_argument('--resume', action='store_true')
    args = ap.parse_args()
    signal.signal(signal.SIGTERM, _terminate)
    safe_scope(args.host)
    ensure_tmpfs(args.root)
    if not Path(args.source_root).is_absolute() or args.reserve_mib < 256:
        raise ValueError('Absolute root and RAM reserve >=256 MiB required')
    if args.restart_service and (not args.restart_service.startswith('grepmesh-')
                                or not args.restart_service.endswith('.service')):
        raise ValueError('Only a GrepMesh reader service may be restarted')
    with open(args.root / 'refresh.lock', 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        pruned = prune_orphan_staging(args.root)
        if pruned:
            print(json.dumps({'action': 'pruned_orphan_staging', 'host': args.host,
                              'removed': pruned}), file=sys.stderr, flush=True)
        outbox = Outbox(args.outbox_dir, args.host) if args.outbox_dir else None
        if args.resume:
            packet = outbox.load() if outbox else None
            if packet is None:
                raise ValueError('No completed pending packet to resume')
            outbox.verify(packet)
            deliver(args, outbox.pending / 'payload', packet['entries'])
            print(json.dumps({'action': 'resumed', 'host': args.host,
                              'outbox_pending': True, **packet['receipt']}))
            return
        if outbox and outbox.load():
            raise RuntimeError('Resume pending cloud packet before scanning source again')
        with tempfile.TemporaryDirectory(prefix='source-', dir=args.root,
                                         ignore_cleanup_errors=True) as tmp:
            scratch = Path(tmp)
            reserve = args.reserve_mib * 1024 * 1024
            receipt = partition(sys.stdin, scratch, args.host, args.source_root,
                                args.buckets, reserve)
            current = json.loads(args.reader_config.read_text())
            if not isinstance(current, list):
                raise ValueError('Reader scopes must be a list')
            prefix = 'live-' + args.host + '-' + receipt['generation'] + '-b'
            expected = {prefix + f'{i:02}' for i in range(args.buckets)}
            existing = {x['scope'] for x in current if x['source_host'] == args.host}
            if existing == expected:
                print(json.dumps({'action': 'unchanged', 'host': args.host, **receipt}))
                return
            staging_dir = scratch / 'upload'
            staging_dir.mkdir()
            staging = StagingStore(staging_dir, reserve)
            entries = build(staging, scratch, receipt, args.host, args.source_root, args.buckets)
            replacement = [x for x in current if x['source_host'] != args.host] + entries
            if len(replacement) > 128:
                raise ValueError('Reader scope capacity exceeded')
            if outbox:
                try:
                    outbox.prepare(staging_dir, entries, receipt)
                    staging_dir = outbox.pending / 'payload'
                except OutboxFull as error:
                    # Hours of finished work: upload it from RAM without the
                    # resumable copy instead of throwing it away.
                    print(json.dumps({'action': 'outbox_skipped', 'host': args.host,
                                      'warning': str(error)}), file=sys.stderr, flush=True)
                    outbox = None
            deliver(args, staging_dir, entries)
            print(json.dumps({'action': 'published', 'host': args.host,
                              'objects': staging.puts, 'outbox_pending': bool(outbox),
                              **receipt}), flush=True)


if __name__ == '__main__':
    main()
