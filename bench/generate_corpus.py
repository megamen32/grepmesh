"""Materialize only the bundled, synthetic benchmark documents."""

import argparse
import json
from pathlib import Path
import re
import struct
import tempfile
import zlib


MACHINES = ("alder", "birch", "cove")
DOC_ID = re.compile(
    rf"(?:{'|'.join(MACHINES)})/(?:[a-z0-9-]+/)*[a-z0-9-]+\.(?:txt|png)"
)


def decode_rows(text: str) -> list[dict]:
    return [json.loads(line) for line in text.splitlines()]


def png(pixels: list[str]) -> bytes:
    """Encode a binary glyph as grayscale PNG without text metadata."""
    if (not 1 <= len(pixels) <= 12 or not isinstance(pixels[0], str)
            or not 1 <= len(pixels[0]) <= 12
            or any(not isinstance(row, str) or len(row) != len(pixels[0])
                   or set(row) - {"0", "1"} for row in pixels)):
        raise ValueError("expected a rectangular 1–12 by 1–12 grid of 0/1 pixels")

    def chunk(kind: bytes, data: bytes) -> bytes:
        return (struct.pack(">I", len(data)) + kind + data
                + struct.pack(">I", zlib.crc32(kind + data)))

    scale = 16
    width, height = (len(pixels[0]) + 2) * scale, (len(pixels) + 2) * scale
    white = b"\xff" * scale
    black = b"\x00" * scale
    blank = (b"\x00" + b"\xff" * width) * scale
    layout = b"".join(
        (b"\x00" + white + b"".join(black if bit == "1" else white for bit in row)
         + white) * scale
        for row in pixels
    )
    header = struct.pack(">IIBBBBB", width, height, 8, 0, 0, 0, 0)
    # A single final, uncompressed DEFLATE block keeps bytes independent of
    # zlib compressor versions. The size cap above keeps it below 64 KiB.
    raw = blank + layout + blank
    stream = (b"\x78\x01\x01" + struct.pack("<HH", len(raw), len(raw) ^ 0xffff)
              + raw + struct.pack(">I", zlib.adler32(raw)))
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header)
            + chunk(b"IDAT", stream) + chunk(b"IEND", b""))


def generated_files(rows: list[dict]) -> dict[str, bytes]:
    files = {}
    for row in rows:
        path, data = row["id"], row["data"]
        if not DOC_ID.fullmatch(path) or path in files:
            raise ValueError(f"invalid or duplicate corpus ID: {path!r}")
        if path.endswith(".txt") and isinstance(data, str):
            files[path] = (data + "\n").encode("utf-8")
        elif path.endswith(".png") and isinstance(data, list):
            files[path] = png(data)
        else:
            raise ValueError(f"wrong payload type for {path!r}")
    return dict(sorted(files.items()))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path, help="new directory under an existing parent")
    args = parser.parse_args()
    destination = args.destination
    if destination.exists() or destination.is_symlink():
        parser.error("destination already exists; choose a fresh path")

    manifest = Path(__file__).with_name("corpus.jsonl")
    files = generated_files(decode_rows(manifest.read_text(encoding="utf-8")))
    with tempfile.TemporaryDirectory(prefix=".grepmesh-bench-", dir=destination.parent) as tmp:
        staged = Path(tmp) / "corpus"
        for name, content in files.items():
            path = staged / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
        staged.rename(destination)


if __name__ == "__main__":
    main()
