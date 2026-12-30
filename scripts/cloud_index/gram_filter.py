"""Shard filter over six-character groups: which shards can contain a query.

One bit per group in 512 KiB (128 KiB for a single smaller document). A query has many groups and every one of them must
be present, so a shard without the text is almost always ruled out. On the
December 2026 archives this kept nearly only the shards that really match, while
the trigram filter in the manifest kept 80-90% of all shards.

The filter covers the casefolded text, so it is valid for case-sensitive and
insensitive search. It never rules out a shard that contains the query.
"""
from __future__ import annotations
import gzip
import itertools
import json
import os

# Only integer arrays here. OpenBLAS would start a thread per core in every
# process that searches shards.
os.environ.setdefault('OPENBLAS_NUM_THREADS', '1')
try:
    import numpy
except ImportError:  # slower, same result
    numpy = None

GRAM = 6
BITS = 22
SIZE = (1 << BITS) // 8
MAX_PACKED = 256 * 1024 * 1024
MAX_GROUP = 64 * 1024 * 1024  # filters per cloud object, before packing
_BASE = 0x100000001B3
_MIX = 0x9E3779B97F4A7C15
_MASK = (1 << 64) - 1
_CHUNK = 1 << 20


def positions(text, size=BITS):
    """Bit numbers of every group in the text, for a filter of 2**size bits."""
    folded = text.casefold()
    found = set()
    for start in range(len(folded) - GRAM + 1):
        h = 0
        for char in folded[start:start + GRAM]:
            h = (h * _BASE + ord(char)) & _MASK
        h ^= h >> 29
        found.add(((h * _MIX) & _MASK) >> (64 - size))
    return found


def _positions_array(codes, size):
    count = len(codes) - GRAM + 1
    h = numpy.zeros(max(0, count), numpy.uint64)
    for i in range(GRAM):
        h = h * numpy.uint64(_BASE) + codes[i:i + max(0, count)]
    h ^= h >> numpy.uint64(29)
    h *= numpy.uint64(_MIX)
    return h >> numpy.uint64(64 - size)


def build(texts, size=BITS):
    """Filter bytes for one shard or document."""
    if numpy is None:
        bits = bytearray((1 << size) // 8)
        for text in texts:
            for bit in positions(text, size):
                bits[bit >> 3] |= 1 << (bit & 7)
        return bytes(bits)
    flags = numpy.zeros(1 << size, bool)
    for text in texts:
        codes = numpy.frombuffer(text.casefold().encode('utf-32-le'), numpy.uint32).astype(numpy.uint64)
        for start in range(0, len(codes), _CHUNK):
            flags[_positions_array(codes[start:start + _CHUNK + GRAM - 1], size)] = True
    return numpy.packbits(flags, bitorder='little').tobytes()


def query_bits(query):
    """Bits a matching shard must have; empty for a query shorter than a group."""
    return positions(query)


def may_contain(bits, wanted):
    # A bit number is the top of a hash, so a smaller filter uses fewer of its bits.
    shift = BITS + 1 - (len(bits) * 8).bit_length()
    return all(bits[bit >> shift >> 3] & (1 << (bit >> shift & 7)) for bit in wanted)


def document_size(length):
    """Filter size, as a power of two, for one document of this many bytes."""
    return BITS - 2 if length <= 4 * 1024 * 1024 else BITS


def groups(sizes):
    """Consecutive counts of filters that share one cloud object."""
    counts, used = [], MAX_GROUP
    for size in sizes:
        if used + size > MAX_GROUP:
            counts.append(0)
            used = 0
        counts[-1] += 1
        used += size
    return counts


def pack(scope, manifest_sha256, shards, filters):
    """One cloud object of filters: a header line, then the filters in shard order."""
    header = {'format': 1, 'gram': GRAM, 'bits': BITS, 'scope': scope,
              'manifest_sha256': manifest_sha256, 'shards': list(shards)}
    if any(len(x) != SIZE for x in filters):
        header['sizes'] = [len(x) for x in filters]
    raw = json.dumps(header, sort_keys=True).encode() + b'\n' + b''.join(filters)
    return gzip.compress(raw, compresslevel=1, mtime=0)


def unpack(packed, scope, manifest_sha256, shards):
    """{shard: filter bytes}; refuses filters that belong to other shards."""
    line, body = gzip.decompress(packed).split(b'\n', 1)
    header = json.loads(line)
    expected = {'format': 1, 'gram': GRAM, 'bits': BITS, 'scope': scope,
                'manifest_sha256': manifest_sha256, 'shards': list(shards)}
    sizes = header.pop('sizes', [SIZE] * len(expected['shards']))
    if header != expected or len(sizes) != len(expected['shards']) or len(body) != sum(sizes):
        raise ValueError('Gram filter does not belong to this archive')
    ends = itertools.accumulate(sizes)
    return {shard: body[end - size:end] for shard, size, end in zip(expected['shards'], sizes, ends)}


def object_key(scope, sha256):
    return 'overlays/grams/' + scope + '/' + sha256 + '.gz'
