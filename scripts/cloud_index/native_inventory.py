#!/usr/bin/env python3
"""Bounded, read-only inventory of the existing native GrepMesh path corpus.

Reads path keys, never indexed document text. Does not mutate, vacuum, or
replace the legacy database. Counts are advisory if the query times out.
"""
from __future__ import annotations
import argparse
import collections
import json
import sqlite3
import time


def inventory(db_path: str, seconds: float = 75.0):
    db = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=3)
    db.execute("PRAGMA cache_size=-1024")
    started = time.monotonic()
    deadline = started + seconds
    expired = [False]

    def progress():
        if time.monotonic() >= deadline:
            expired[0] = True
            return 1
        return 0

    db.set_progress_handler(progress, 10000)
    first = collections.Counter()
    second = collections.Counter()
    third = collections.Counter()
    total = 0
    try:
        for (path,) in db.execute("SELECT path FROM grepmesh_document_rows ORDER BY path"):
            if not path.startswith("/"):
                continue
            segments = path.strip("/").split("/")
            total += 1
            first[segments[0]] += 1
            if segments[0] == "home" and len(segments) > 2:
                second["/".join(segments[:3])] += 1
                if len(segments) > 3 and segments[1] == "roomhacker" and segments[2] in (
                    "agents-projects", "PycharmProjects", ".cache", ".local", ".config"
                ):
                    third["/".join(segments[:4])] += 1
            elif len(segments) > 1:
                second["/".join(segments[:2])] += 1
    except sqlite3.OperationalError:
        if not expired[0]:
            raise
    finally:
        db.close()
    return {
        "scanned_paths": total,
        "interrupted_by_budget": expired[0],
        "seconds": round(time.monotonic() - started, 2),
        "roots": first.most_common(30),
        "areas": second.most_common(35),
        "projects_and_caches": third.most_common(50),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--database", required=True)
    ap.add_argument("--timeout-seconds", type=float, default=75)
    args = ap.parse_args()
    if args.timeout_seconds < 1 or args.timeout_seconds > 120:
        raise ValueError("Deadline must be between 1 and 120 seconds")
    print(json.dumps(inventory(args.database, args.timeout_seconds), ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
