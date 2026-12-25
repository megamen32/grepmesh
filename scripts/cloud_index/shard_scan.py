"""Search of one downloaded shard, and the processes that run such searches.

Python runs one thread at a time, and a shard costs about 0.4 s of it, so one
process gets through some hundred shards in a query's 55 s.
"""
from __future__ import annotations
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
import fnmatch
import multiprocessing
from pathlib import Path
import sqlite3
import threading
import time
from typing import NamedTuple
from urllib.parse import quote
import zlib

import cloud_index as ci  # imports this module as well: use its names at run time only
from shared_bodies import copies_of, shown_path

SCANS_AHEAD = 8  # shards of one section searched at one moment


class Ask(NamedTuple):
    """What to look for; plain values, so it can go to another process."""
    query: str
    literal: str  # text every match contains, '' if unknown
    glob: bool
    case_sensitive: bool
    regex: bool
    permitted: list
    authorized_roots: list | None
    path_globs: list | None
    deadline: float  # time.monotonic(), one clock for all processes of a machine
    limit: int
    source_host: str
    snapshot_at: float


def in_view(path, permitted, authorized_roots, path_globs):
    def under(tops):
        return any(path == top or path.startswith(top.rstrip('/') + '/') for top in tops)
    return (under(permitted) and (authorized_roots is None or under(authorized_roots))
            and (not path_globs or any(fnmatch.fnmatchcase(path, g) for g in path_globs)))


def make_hit(ask, row, line=0, column=0, text='', **extra):
    return {'host_id': ci.HOST, 'source_host': ask.source_host, 'path': row['path'], 'line_number': line,
            'column': column, 'context': [], 'text': text[:3000], 'size': row['size'],
            'modified_ms': row['mtime_ns'] // 1000000, 'created_ms': None, 'body_sha256': row['sha'],
            'snapshot_at': ask.snapshot_at, **extra}


def matcher(ask):
    """(body -> (line, column, text) or None, path -> bool) of a text search."""
    if ask.regex:
        plain, hard = ci.compile_bounded_regex(ask.query)

        def named(path):
            remaining = ask.deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('query deadline')
            return hard.search(path, timeout=remaining) if hard is not None else plain.search(path)
        return (lambda body: ci.regex_match_positions(plain, hard, body, ask.deadline)), named
    fold = (lambda text: text) if ask.case_sensitive else str.casefold
    needle = fold(ask.query)

    def first_line(body):
        for number, value in enumerate(body.splitlines(), 1):
            if needle in fold(value):
                return number, 0, value
        return None
    return first_line, lambda path: needle in fold(path)


def read_body(connection, sha):
    blob = connection.execute('SELECT compressed FROM bodies WHERE sha=?', (sha,)).fetchone()[0]
    decoder = zlib.decompressobj()
    raw = decoder.decompress(blob, ci.MAX_DOCUMENT + 1)
    if not decoder.eof or len(raw) > ci.MAX_DOCUMENT or ci.digest(raw) != sha:
        raise ValueError('Document checksum mismatch')
    return raw.decode('utf-8')


def text_hits(connection, ask, expanding_casefold):
    # Archives written before shared bodies have one index row per path.
    shared = 'first' in {x[1] for x in connection.execute('PRAGMA table_info(docs)')}
    grams = ci.fts_gram_query(ask.literal)
    if grams and not expanding_casefold and ask.literal.casefold() == ask.literal.lower():
        found = connection.execute('SELECT rowid FROM terms WHERE terms MATCH ?', (grams,))
    else:
        found = connection.execute('SELECT id FROM docs' + (' WHERE id=first' if shared else ''))
    places = 'SELECT * FROM docs WHERE ' + ('first' if shared else 'id') + '=? ORDER BY id'
    match_body, named = matcher(ask)
    for row in found:
        if time.monotonic() > ask.deadline:
            raise TimeoutError('query deadline')
        group = [r for r in connection.execute(places, (row[0],))
                 if in_view(r['path'], ask.permitted, ask.authorized_roots, ask.path_globs)]
        if not group:
            continue
        body = read_body(connection, group[0]['sha'])
        match = match_body(body)
        by_name = [r for r in group if named(r['path'])] if match is None else []
        if match is None and not by_name and not ask.regex:
            whole, needle = (body, ask.query) if ask.case_sensitive else (body.casefold(), ask.query.casefold())
            if needle in whole:
                match = (1, 0, body[:1000])
        if match:
            names = [r['path'] for r in group]
            shown = shown_path(names)
            yield make_hit(ask, group[names.index(shown)], *match, **(copies_of(shown, names) if shared else {}))
        else:
            for r in by_name:
                yield make_hit(ask, r, text='[path match] ' + r['path'])


def name_hits(connection, ask):
    pattern = ask.query.casefold()
    for row in ci.sql_path_rows(connection, 'docs', ask.query, ask.permitted, ask.authorized_roots,
                                ask.path_globs, ask.deadline, ask.limit + 1):
        path = row['path'].casefold()
        if (in_view(row['path'], ask.permitted, ask.authorized_roots, ask.path_globs)
                and (fnmatch.fnmatchcase(path, pattern) or fnmatch.fnmatchcase(Path(path).name, pattern))):
            yield make_hit(ask, row)


def scan_shard(path, ask, expanding_casefold=False):
    """(hits, warning or None): at most limit+1 hits; those found before a failure are kept."""
    if not Path(path).exists():
        raise FileNotFoundError('Shard left the cache')
    hits = []
    try:
        connection = sqlite3.connect('file:' + quote(str(path)) + '?mode=ro&immutable=1', uri=True)
        try:
            connection.row_factory = sqlite3.Row
            connection.execute('PRAGMA cache_size=-2048')
            connection.execute('PRAGMA temp_store=MEMORY')
            connection.set_progress_handler(lambda: time.monotonic() > ask.deadline, 1000)
            for hit in name_hits(connection, ask) if ask.glob else text_hits(connection, ask, expanding_casefold):
                hits.append(hit)
                if len(hits) > ask.limit:
                    break
        finally:
            connection.close()
    except Exception as error:
        return hits, type(error).__name__ + ': ' + str(error)[:180]
    return hits, None


def again(function, *args):
    return function(*args)


class Here:
    """Searches in the calling thread."""
    ahead = 1

    def submit(self, function, *args):
        result = function(*args)
        return lambda: result

    def close(self):
        pass


class ScanPool:
    """Searches in other processes; submit() gives a function that waits for the result."""
    ahead = SCANS_AHEAD

    def __init__(self, processes):
        self.processes = processes
        self.lock = threading.Lock()
        self.pool = self._new()

    def _new(self):
        # The reader has threads, so a plain fork could copy a held lock.
        return ProcessPoolExecutor(self.processes, mp_context=multiprocessing.get_context('forkserver'))

    def _replace(self, broken):
        with self.lock:
            if self.pool is broken:
                self.pool = self._new()

    def submit(self, function, *args):
        pool = self.pool
        try:
            future = pool.submit(function, *args)
        except BrokenProcessPool:
            self._replace(pool)
            return lambda: again(function, *args)

        def result():
            try:
                return future.result()
            except BrokenProcessPool:
                self._replace(pool)
                return again(function, *args)
        return result

    def close(self):
        self.pool.shutdown(wait=False, cancel_futures=True)
