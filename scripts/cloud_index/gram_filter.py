"""Shard filter over six-character groups: which shards can contain a query.

One bit per group in 512 KiB. A query has many groups and every one of them must
be present, so a shard without the text is almost always ruled out. On the
December 2026 archives this kept nearly only the shards that really match, while
the trigram filter in the manifest kept 80-90% of all shards.

The filter covers the casefolded text, so it is valid for case-sensitive and
insensitive search. It never rules out a shard that contains the query.
"""
from __future__ import annotations
import gzip
import json

try:
    import numpy
except ImportError:  # slower, same result
    numpy = None

GRAM = 6
BITS = 22
SIZE = (1 << BITS) // 8
MAX_PACKED = 256 * 1024 * 1024
_BASE = 0x100000001B3
_MIX = 0x9E3779B97F4A7C15
_MASK = (1 << 64) - 1
_CHUNK = 1 << 20


def positions(text):
    """Bit numbers of every group in the text."""
    folded = text.casefold()
    found = set()
    for start in range(len(folded) - GRAM + 1):
        h = 0
        for char in folded[start:start + GRAM]:
            h = (h * _BASE + ord(char)) & _MASK
        h ^= h >> 29
        found.add(((h * _MIX) & _MASK) >> (64 - BITS))
    return found


def _positions_array(codes):
    count = len(codes) - GRAM + 1
    h = numpy.zeros(max(0, count), numpy.uint64)
    for i in range(GRAM):
        h = h * numpy.uint64(_BASE) + codes[i:i + max(0, count)]
    h ^= h >> numpy.uint64(29)
    h *= numpy.uint64(_MIX)
    return h >> numpy.uint64(64 - BITS)


def build(texts):
    """Filter bytes for one shard."""
    if numpy is None:
        bits = bytearray(SIZE)
        for text in texts:
            for bit in positions(text):
                bits[bit >> 3] |= 1 << (bit & 7)
        return bytes(bits)
    flags = numpy.zeros(1 << BITS, bool)
    for text in texts:
        codes = numpy.frombuffer(text.casefold().encode('utf-32-le'), numpy.uint32).astype(numpy.uint64)
        for start in range(0, len(codes), _CHUNK):
            flags[_positions_array(codes[start:start + _CHUNK + GRAM - 1])] = True
    return numpy.packbits(flags, bitorder='little').tobytes()


def query_bits(query):
    """Bits a matching shard must have; empty for a query shorter than a group."""
    return positions(query)


def may_contain(bits, wanted):
    return all(bits[bit >> 3] & (1 << (bit & 7)) for bit in wanted)


def pack(scope, manifest_sha256, shards, filters):
    """One cloud object for a scope: a header line, then the filters in shard order."""
    header = {'format': 1, 'gram': GRAM, 'bits': BITS, 'scope': scope,
              'manifest_sha256': manifest_sha256, 'shards': list(shards)}
    raw = json.dumps(header, sort_keys=True).encode() + b'\n' + b''.join(filters)
    return gzip.compress(raw, compresslevel=1, mtime=0)


def unpack(packed, scope, manifest_sha256, shards):
    """{shard: filter bytes}; refuses filters that belong to other shards."""
    line, body = gzip.decompress(packed).split(b'\n', 1)
    header = json.loads(line)
    expected = {'format': 1, 'gram': GRAM, 'bits': BITS, 'scope': scope,
                'manifest_sha256': manifest_sha256, 'shards': list(shards)}
    if header != expected or len(body) != SIZE * len(expected['shards']):
        raise ValueError('Gram filter does not belong to this archive')
    return {shard: body[i * SIZE:(i + 1) * SIZE] for i, shard in enumerate(expected['shards'])}


def object_key(scope, sha256):
    return 'overlays/grams/' + scope + '/' + sha256 + '.gz'
