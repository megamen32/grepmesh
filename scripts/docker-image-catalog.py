#!/usr/bin/env python3
"""Refresh searchable Docker image references without reading container layers."""
import argparse
import hashlib
import os
import re
from pathlib import Path
import subprocess
import tempfile


def refresh(directory):
    listing = subprocess.run(
        ["docker", "image", "ls", "--no-trunc", "--format", "{{.Repository}}:{{.Tag}} {{.ID}}"],
        check=True, capture_output=True, text=True, timeout=90,
    ).stdout
    live = set()
    for row in listing.splitlines():
        reference, image_id = row.rsplit(" ", 1)
        if not image_id.startswith("sha256:"):
            raise ValueError("unexpected Docker image ID")
        digest = hashlib.sha256(row.encode()).hexdigest()
        name = re.sub(r"[^a-zA-Z0-9._-]", "_", reference)[:160]
        path = directory / f"image-{name}-{digest}.txt"
        live.add(path)
        if not path.exists():
            with tempfile.NamedTemporaryFile(mode="w", dir=directory, delete=False) as new:
                new.write(f"{reference}\n{image_id}\n")
            os.replace(new.name, path)
    for stale in set(directory.glob("image-*.txt")) - live:
        stale.unlink()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    refresh(parser.parse_args().directory)
