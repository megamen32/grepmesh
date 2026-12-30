"""Frees the RAM of archive generations that a reader no longer serves.

Every refresh of a source host gets a new scope name, and with it a new
`cache-<scope>` folder in tmpfs. The cache limit counts only the scopes being
served, so older folders stayed until the next reboot: 11.4 GB on server-100
in five days. Shards are verified copies of cloud objects; one that is needed
again is downloaded again.
"""
from __future__ import annotations
import re
from pathlib import Path

PREFIX = 'cache-'
SHARD = re.compile(r'[0-9a-f]{64}\.(sqlite|partial)')


def superseded(names, scopes):
    """The cache folders among these names whose scope is not served."""
    served = {PREFIX + scope for scope in scopes}
    return sorted(name for name in names if name.startswith(PREFIX) and name not in served)


def shards(names):
    """The verified copies among these file names; anything else is not ours."""
    return sorted(name for name in names if SHARD.fullmatch(name))


def drop(root, scopes):
    """Removes shard files of superseded folders; returns the bytes freed."""
    root = Path(root)
    freed = 0
    for name in superseded([path.name for path in root.iterdir()], scopes):
        folder = root / name
        if folder.is_symlink() or not folder.is_dir():
            continue
        for path in [folder / file for file in shards([path.name for path in folder.iterdir()])]:
            if not path.is_symlink() and path.is_file():
                size = path.stat().st_size
                path.unlink()
                freed += size
        try:
            folder.rmdir()
        except OSError:
            pass  # it holds something that is not ours
    return freed
