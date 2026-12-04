#!/usr/bin/env python3
"""Publish one provisional rolling checkpoint as an isolated private FTS scope.

The source is the immutable rolling checkpoint only; the native SQLite file is
never opened. Historical rows are admitted only under the existing
(/home/roomhacker, /opt, /etc) policy. Bodies above the regular 1 MiB FTS limit
are counted and omitted for the separate oversize reader path.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import json
import re
import subprocess
import sys
from pathlib import Path

from cloud_index import (
    CloudStore, MAX_DOCUMENT, MAX_RAW_SHARD, Publisher, digest, document,
    ensure_tmpfs, json_bytes,
)
from export_native_rolling import MAX_RECORD
from verify_native_rolling import MAX_CHECKPOINT, SOURCES

ROOTS = ("/home/roomhacker", "/opt", "/etc")
HOST = "server-44"
SNAPSHOT_RE = re.compile(r"[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}")


class PreviewStore:
    """Capture Publisher output so every remote key can be checked before writes."""

    def __init__(self, reader):
        self.reader = reader
        self.objects = {}

    def get(self, key, limit=MAX_RAW_SHARD):
        return self.reader.get(key, limit)

    def put(self, key, data):
        if key in self.objects and self.objects[key] != data:
            raise RuntimeError("Publisher generated conflicting bytes for one key")
        self.objects[key] = bytes(data)


def remote_list(store, path, *options):
    result = subprocess.run(
        store.command(["lsf", store.prefix + "/" + path, *options]),
        stdin=subprocess.DEVNULL, capture_output=True, timeout=90,
    )
    if result.returncode:
        raise RuntimeError("Cloud listing failed; refusing to write")
    return result.stdout.decode("utf-8").splitlines()


def remote_hash_and_size(store, key):
    target = store.prefix + "/" + key
    size = subprocess.run(
        store.command(["size", target, "--json"]), stdin=subprocess.DEVNULL,
        capture_output=True, timeout=90,
    )
    if size.returncode:
        error = size.stderr.decode("utf-8", "replace").lower()
        if "directory not found" in error:
            return None
        raise RuntimeError("Cloud object status is unknown; refusing to write")
    try:
        size_info = json.loads(size.stdout)
        if size_info["count"] == 0:
            return None
        if size_info["count"] != 1:
            raise RuntimeError("Cloud key resolves to multiple objects")
        md5 = subprocess.run(
            store.command(["md5sum", target]), stdin=subprocess.DEVNULL,
            capture_output=True, timeout=90,
        )
        if md5.returncode:
            raise RuntimeError("Cloud object hash unavailable; refusing to write")
        actual_md5 = md5.stdout.decode("ascii").split()[0]
        actual_size = size_info["bytes"]
    except (UnicodeDecodeError, IndexError, KeyError, ValueError, TypeError) as error:
        raise RuntimeError("Cloud object verification returned malformed data")
    return actual_md5, actual_size


class NoOverwriteCloudStore(CloudStore):
    """Reuse identical content-addressed objects; never rewrite an old object."""

    def __init__(self, prefix_store, known_existing):
        super().__init__(prefix_store.prefix)
        self.known_existing = known_existing

    def put(self, key, data):
        key = key.lstrip("/")
        expected = (hashlib.md5(data).hexdigest(), len(data))
        if key in self.known_existing:
            if self.known_existing[key] != expected:
                raise RuntimeError("Existing cloud object differs; refusing overwrite")
            return
        result = subprocess.run(
            self.command(["rcat", self.prefix + "/" + key, "--size", str(len(data))]),
            input=data, capture_output=True, timeout=120,
        )
        if result.returncode:
            raise RuntimeError("Cloud upload failed; no existing object was replaced")
        if remote_hash_and_size(self, key) != expected:
            raise RuntimeError("Cloud object readback mismatch after upload")
        self.known_existing[key] = expected


def source_stream(store, snapshot):
    if not SNAPSHOT_RE.fullmatch(snapshot):
        raise ValueError("Invalid rolling snapshot id")
    prefix = f"archives/{HOST}/rolling/{snapshot}"
    state_blob = store.get(prefix + "/progress.json", MAX_CHECKPOINT)
    state = json.loads(state_blob)
    source = SOURCES[HOST]
    if (state.get("format") != "grepmesh-rolling-text-v1"
            or state.get("snapshot") != snapshot or state.get("source") != source
            or state.get("finished") is not True
            or state.get("consistent_snapshot") is not False
            or state.get("safe_for_deletion") is not False
            or state.get("capture_mode") != "provisional_high_rowid_only"):
        raise ValueError("Checkpoint identity/completion/provisional flags mismatch")
    lower, upper = state.get("lower_rowid"), state.get("upper_rowid")
    parent = state.get("base_snapshot")
    if type(lower) is not int or type(upper) is not int or not 0 < lower < upper:
        raise ValueError("Invalid checkpoint row bounds")
    if not isinstance(parent, str) or not SNAPSHOT_RE.fullmatch(parent):
        raise ValueError("Missing immutable rolling parent")
    base = json.loads(store.get(
        f"archives/{HOST}/rolling/{parent}/progress.json", MAX_CHECKPOINT))
    if (base.get("snapshot") != parent or base.get("source") != source
            or base.get("upper_rowid") != lower or base.get("finished") is not True
            or base.get("consistent_snapshot") is not False
            or base.get("safe_for_deletion") is not False):
        raise ValueError("Checkpoint parent cannot be verified")
    parts = state.get("chunks")
    if not isinstance(parts, list) or not parts:
        raise ValueError("Checkpoint has no immutable chunks")

    accepted = []
    skipped = {"outside_admitted_roots": 0, "oversized_historical_body": 0}
    previous = lower
    total = 0
    for i, part in enumerate(parts):
        sha = part.get("sha256")
        if (not isinstance(sha, str) or part.get("key") !=
                f"{prefix}/parts/{i:06d}-{sha}.jsonl.gz"):
            raise ValueError("Checkpoint chunk key is not canonical")
        packed_size = part.get("compressed_bytes")
        if type(packed_size) is not int or not 1 <= packed_size <= MAX_RAW_SHARD * 4:
            raise ValueError("Checkpoint chunk exceeds bounded read size")
        packed = store.get(part["key"], packed_size)
        if len(packed) != packed_size or digest(packed) != sha:
            raise ValueError("Checkpoint chunk size/digest mismatch")
        first = last = None
        chunk_rows = 0
        with gzip.GzipFile(fileobj=io.BytesIO(packed)) as stream:
            while True:
                raw = stream.readline(MAX_RECORD + 2)
                if not raw:
                    break
                if len(raw) > MAX_RECORD + 1 or not raw.endswith(b"\n"):
                    raise ValueError("Checkpoint row exceeds its bounded record size")
                row = json.loads(raw)
                if not isinstance(row, list) or len(row) != 3:
                    raise ValueError("Malformed rolling row")
                rowid, path, body = row
                if (type(rowid) is not int or not previous < rowid <= upper
                        or not isinstance(path, str) or not path.startswith("/")
                        or ".." in Path(path).parts or not isinstance(body, str)):
                    raise ValueError("Invalid row identity or text")
                previous = rowid
                first = rowid if first is None else first
                last = rowid
                chunk_rows += 1
                total += 1
                root = next((r for r in ROOTS if path == r or path.startswith(r + "/")), None)
                if root is None:
                    skipped["outside_admitted_roots"] += 1
                    continue
                if len(body.encode("utf-8")) > MAX_DOCUMENT:
                    skipped["oversized_historical_body"] += 1
                    continue
                accepted.append(document(path, body))
        if (chunk_rows != part.get("rows") or first != part.get("first_rowid")
                or last != part.get("last_rowid")):
            raise ValueError("Checkpoint chunk row accounting mismatch")
    if (total != state.get("rows") or previous != state.get("last_rowid")
            or previous != upper):
        raise ValueError("Checkpoint total rows/cursor mismatch")
    if len({d["path"] for d in accepted}) != len(accepted):
        raise ValueError("Duplicate source path in checkpoint scope")
    header = {
        "kind": "begin", "format": 1, "source_host": HOST, "source_root": "/",
        "policy": "provisional historical rolling rows; admitted roots only; UTF-8 text <= 1 MiB; private isolated scope",
    }
    h = hashlib.sha256()
    for item in accepted:
        h.update(json_bytes([item["path"], item["sha256"]]))
    footer = {
        "kind": "end", "count": len(accepted), "logical_sha256": h.hexdigest(),
        "skipped": skipped, "complete_for_policy": True,
    }
    lines = [json_bytes(header) + b"\n"]
    lines.extend(json_bytes(item) + b"\n" for item in accepted)
    lines.append(json_bytes(footer) + b"\n")
    return state_blob, lines, len(accepted), skipped


def publish(snapshot, scope, root):
    store = CloudStore()
    state_blob, lines, count, skipped = source_stream(store, snapshot)
    ensure_tmpfs(root)

    preview = PreviewStore(store)
    manifest = Publisher(preview, root).publish(scope, iter(lines))
    if manifest["documents"] != count:
        raise RuntimeError("Publisher document count differs from validated rows")

    # Check scope and all manifest namespace keys before the first write.
    scope_names = {x.rstrip("/") for x in remote_list(
        store, "scopes", "--dirs-only", "--max-depth", "1")}
    if scope in scope_names:
        raise FileExistsError("Chosen private scope already exists; refusing writes")
    manifest_scopes = {x.rstrip("/") for x in remote_list(
        store, "manifests", "--dirs-only", "--max-depth", "1")}
    if scope in manifest_scopes:
        raise FileExistsError("Private scope has prior manifest objects; refusing writes")

    existing = {}
    for key, data in preview.objects.items():
        actual = remote_hash_and_size(store, key)
        if actual is not None:
            expected = (hashlib.md5(data).hexdigest(), len(data))
            if actual != expected:
                raise RuntimeError("A content-addressed cloud object conflicts; refusing writes")
            existing[key] = expected

    writer = NoOverwriteCloudStore(store, existing)
    for key, data in preview.objects.items():
        writer.put(key, data)

    pointer_key = f"scopes/{scope}/latest.json"
    pointer = remote_hash_and_size(writer, pointer_key)
    if pointer != (hashlib.md5(json_bytes({
            "manifest": f"manifests/{scope}/{digest(json_bytes(manifest))}.json",
            "sha256": digest(json_bytes(manifest)), "documents": count,
            "source_host": HOST, "source_root": "/",
        })).hexdigest(), len(json_bytes({
            "manifest": f"manifests/{scope}/{digest(json_bytes(manifest))}.json",
            "sha256": digest(json_bytes(manifest)), "documents": count,
            "source_host": HOST, "source_root": "/",
        }))):
        raise RuntimeError("Published pointer readback mismatch")
    return {
        "snapshot": snapshot, "checkpoint_sha256": digest(state_blob), "scope": scope,
        "documents_indexed": count, "skipped": skipped,
        "cloud_objects_written": sum(1 for k in preview.objects if k not in existing),
        "cloud_objects_reused_unchanged": len(existing),
        "manifest_sha256": digest(json_bytes(manifest)), "persistent_index_bytes": 0,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--snapshot", required=True)
    ap.add_argument("--scope", required=True)
    ap.add_argument("--root", type=Path, required=True)
    args = ap.parse_args()
    result = publish(args.snapshot, args.scope, args.root)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
