#!/usr/bin/env python3
"""Emit the normal GrepMesh source JSONL for any rclone remote.

The exporter deliberately keeps the cloud adapter at the edge: listing and
copying are rclone operations, while extraction and indexing remain the
existing grepmesh --cloud-export path.  ``--root`` must be a RAM-backed
directory in production.
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile


def listed(rclone, remote):
    result = subprocess.run(
        [rclone, "lsjson", "--recursive", "--files-only", "--no-mimetype", remote],
        check=True, capture_output=True, text=True,
    )
    return [item for item in json.loads(result.stdout) if item.get("Size", -1) >= 0]


def export(rclone, remote, root):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    inventory = []
    for item in listed(rclone, remote):
        relative = Path(item["Path"])
        target = root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run([rclone, "copyto", f"{remote.rstrip('/')}/{item['Path']}", str(target)], check=True)
        inventory.append(str(target))
    inventory.sort()
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", delete=False) as stream:
        for path in inventory:
            json.dump(path, stream)
            stream.write("\n")
        return stream.name


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rclone", default=os.environ.get("GREPMESH_CLOUD_RCLONE", "rclone"))
    parser.add_argument("--remote", required=True, help="rclone remote, for example yadisk:docs")
    parser.add_argument("--root", required=True)
    parser.add_argument("--grepmesh", required=True, help="grepmesh binary")
    parser.add_argument("--config", required=True)
    args = parser.parse_args()
    inventory = export(args.rclone, args.remote, args.root)
    source_config = json.loads(Path(args.config).read_text())
    source_config["root"] = args.root
    source_config["roots"] = {}
    source_config["index_path"] = None
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", suffix=".json", delete=False) as config:
        json.dump(source_config, config)
        config_path = config.name
    try:
        subprocess.run([args.grepmesh, "--config", config_path, "--cloud-export", inventory], check=True)
    finally:
        Path(inventory).unlink(missing_ok=True)
        Path(config_path).unlink(missing_ok=True)
        shutil.rmtree(args.root, ignore_errors=True)


if __name__ == "__main__":
    main()
