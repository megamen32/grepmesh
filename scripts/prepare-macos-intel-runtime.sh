#!/usr/bin/env bash
# Intel Macs use Microsoft's last Intel CPU bundle, with the locked ORT API 17.
set -euo pipefail
project_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
[[ "$(uname -s):$(uname -m)" == Darwin:x86_64 ]] || exit 1
# Reuse the exact ORT runtime and licenses from the project's release.
# The former upstream Intel archive URL returns HTTP 404.
cache="$project_root/.tmp/onnxruntime"
package="$project_root/.tmp/macos-intel-runtime"
archive="$cache/grepmesh-macos-x86_64-v0.2.2.tar.gz"
mkdir -p "$cache" "$package"
if [[ ! -f "$archive" ]]; then
  curl -fsSL --retry 2 --connect-timeout 10 --max-time 120 \
    "https://github.com/megamen32/grepmesh/releases/download/v0.2.2/grepmesh-macos-x86_64.tar.gz" -o "$archive.part"
  mv "$archive.part" "$archive"
fi
printf '%s  %s\n' e9dbb86d43e21bb0a4272f653d028d07408477a96003767b9c7cda94e6368ddd "$archive" | shasum -a 256 --check --status
tar -xzf "$archive" -C "$package" lib licenses/onnxruntime onnxruntime-manifest.txt
python3 - "$package/lib/libonnxruntime.dylib" <<'PY'
import ctypes, sys
library = ctypes.CDLL(sys.argv[1])
class ApiBase(ctypes.Structure):
    _fields_ = [("get_api", ctypes.CFUNCTYPE(ctypes.c_void_p, ctypes.c_uint32)),
                ("version", ctypes.CFUNCTYPE(ctypes.c_char_p))]
library.OrtGetApiBase.restype = ctypes.POINTER(ApiBase)
base = library.OrtGetApiBase().contents
assert base.get_api(17), "Intel runtime cannot serve the locked ORT API 17"
assert base.version().decode() == "1.20.1"
PY
