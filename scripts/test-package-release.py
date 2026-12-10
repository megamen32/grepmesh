#!/usr/bin/env python3
"""Check that platform archives include the terminal client."""

import subprocess
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent


class PackageReleaseTest(unittest.TestCase):
    def test_archives_include_cli(self):
        with tempfile.TemporaryDirectory(dir=ROOT / ".tmp") as tmp:
            tmp = Path(tmp)
            for name in ("server", "client", "rg"):
                (tmp / name).write_text(name)
            for target, archive_name, client_name in (
                ("macos-aarch64", "grepmesh-macos-aarch64.tar.gz", "grepmesh"),
                ("windows-x86_64", "grepmesh-windows-x86_64.zip", "grepmesh.exe"),
            ):
                with self.subTest(target=target):
                    subprocess.run([
                        "python3", str(ROOT / "scripts/package-release.py"),
                        "--target", target, "--binary", str(tmp / "server"),
                        "--cli", str(tmp / "client"), "--rg", str(tmp / "rg"),
                        "--output", str(tmp),
                    ], check=True, capture_output=True)
                    path = tmp / archive_name
                    if path.suffix == ".zip":
                        with zipfile.ZipFile(path) as archive:
                            self.assertEqual(archive.read(client_name), b"client")
                    else:
                        with tarfile.open(path) as archive:
                            self.assertEqual(archive.extractfile(client_name).read(), b"client")


if __name__ == "__main__":
    (ROOT / ".tmp").mkdir(exist_ok=True)
    unittest.main()
