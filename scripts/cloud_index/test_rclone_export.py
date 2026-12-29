import json
import subprocess
from pathlib import Path

from rclone_export import listed


def test_listed_accepts_any_rclone_remote(monkeypatch):
    def fake_run(command, **kwargs):
        assert command[-1] == "alias:sample"
        class Result:
            stdout = json.dumps([
                {"Path": "a.txt", "Size": 3},
                {"Path": "folder", "Size": -1},
            ])
        return Result()

    monkeypatch.setattr(subprocess, "run", fake_run)
    assert listed("rclone", "alias:sample") == [{"Path": "a.txt", "Size": 3}]
