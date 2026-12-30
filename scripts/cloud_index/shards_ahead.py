"""Downloads of archive shards ahead of the search that reads them.

Yandex Disk answers one request in about 1.4 s, whatever runs beside it: two at
a time gave 8 MB/s, eight 29 MB/s, and more than eight no gain (server-100,
25.12.2026).
"""
from __future__ import annotations
import collections
from concurrent.futures import ThreadPoolExecutor
import time

FETCHES = 8  # downloads at one moment, for all searches of a reader
SHARDS_AHEAD = 4  # compressed shards one section keeps ready
SECTIONS_AHEAD = 8  # sections that download while one of them is searched


def time_left(now, deadline):
    return max(0, deadline - now)


def width(workers, count):
    """Shards kept in memory: the one being searched counts as well."""
    return max(1, min(workers, count))


def needs_download(part, cached):
    return part['sha256'] not in cached


class ShardsAhead:
    """(part, blob) pairs in the order of `parts`; blob is None for a cached shard,
    an exception for a failed download.

    Downloads start at once, so a section can fetch while it waits for its turn.
    The caller verifies checksums and owns the cache.
    """
    def __init__(self, store, parts, cached, started, deadline_seconds, workers=6, limiter=None):
        self.store, self.cached, self.limiter = store, cached, limiter
        self.deadline = started + deadline_seconds
        self.rest = iter(parts)
        self.queue = collections.deque()
        size = width(workers, len(parts))
        self.pool = ThreadPoolExecutor(max_workers=size, thread_name_prefix='grepmesh-cloud-get')
        for _ in range(size):
            self._submit()

    def _left(self):
        return time_left(time.monotonic(), self.deadline)

    def fetch(self, part):
        """One shard now, within the reader's share of downloads."""
        key, size = part['key'], part['packed_bytes']
        if self.limiter is None:
            return self.store.get(key, size)
        left = self._left()
        if not left or not self.limiter.acquire(timeout=left):
            raise TimeoutError('Shared cloud fetch admission deadline')
        try:
            # A query may expire while waiting for an earlier timed-out
            # query's rclone subprocess. Never start a stale cloud fetch.
            if not self._left():
                raise TimeoutError('Shared cloud fetch deadline')
            return self.store.get(key, size)
        finally:
            self.limiter.release()

    def _submit(self):
        part = next(self.rest, None)
        if part is None:
            return
        future = None
        if needs_download(part, self.cached):
            future = self.pool.submit(self.fetch, part)
        self.queue.append((part, future))

    def _payload(self, future):
        if future is None:
            return None
        left = self._left()
        if not left:
            return TimeoutError('cloud shard deadline')
        try:
            return future.result(timeout=left)
        except Exception as error:
            return error

    def __iter__(self):
        try:
            while self.queue:
                part, future = self.queue.popleft()
                yield part, self._payload(future)
                # Refill only after the caller consumed this shard: queued plus
                # current shards stay within the width, also when it is one.
                if self._left():
                    self._submit()
        finally:
            self.close()

    def close(self):
        self.pool.shutdown(wait=False, cancel_futures=True)


prefetched_shards = ShardsAhead
