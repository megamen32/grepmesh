#!/usr/bin/env bash
# Read-only artifact acquisition, outside the measurement unit. No install or
# build on this runner. Expect fresh destinations and fail closed on digests.
set -euo pipefail

bins=$1
logs=$2
mkdir -p "$bins"/{grepmesh,latest,compatible} "$logs"
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

cat > "$logs/versions.txt" <<'VERSIONS'
GrepMesh: v0.2.38 be45fcab388592b7ed061b03e56b590fff1e6f0a, native release archive (includes the same rg used in column 1).
Spacedrive standalone: Linux nightly c73c4d4f43082f60abc30dd35fa23521d6fe9a1a, run 53045644176, artifact 18363922950 (latest published 2027-01-01 at setup freeze).
Spacedrive adapter + direct MCP oracle: Linux nightly 628114d17c1789bdcccabf1991c5f14793d921a4, run 52424640159, artifact 18103349381 (2.0.0-beta.1).
Fixture: f796b6c (also see fixture-sha256.txt).
VERSIONS

verify() {
  printf '%s  %s\n' "$1" "$2" | sha256sum --check
}
curl --proto '=https' --fail --silent --show-error --location --max-time 180 \
  https://github.com/megamen32/grepmesh/releases/download/v0.2.38/grepmesh-linux-x86_64.tar.gz \
  -o "$scratch/grepmesh.tar.gz"
verify 307b150b3b5362279f10b57ae803ad93b419cde9bdcb89773c13631fe9d129e1 "$scratch/grepmesh.tar.gz"
tar -xzf "$scratch/grepmesh.tar.gz" -C "$bins/grepmesh"

spacedrive() {
  local name=$1 artifact=$2 run=$3 digest=$4 archive="$scratch/$1.zip"
  # A repo-scoped token may not read another repository. Fall back to the
  # public artifact redirector for the same run, never to a different build.
  local endpoint="repos/spacedriveapp/spacedrive/actions/artifacts/$artifact/zip"
  if ! GH_TOKEN="${SPACEDRIVE_ARTIFACT_READ_TOKEN:-${GH_TOKEN:-}}" gh api "$endpoint" > "$archive"; then
    curl --proto '=https' --fail --silent --show-error --location --max-time 180 \
      "https://nightly.link/spacedriveapp/spacedrive/actions/runs/$run/nightly-linux-x86_64.zip" -o "$archive"
  fi
  verify "$digest" "$archive"
  unzip -jq "$archive" sd-linux-x86_64 sd-daemon-linux-x86_64 -d "$bins/$name"
  mv "$bins/$name/sd-daemon-linux-x86_64" "$bins/$name/sd-daemon"
  chmod 0700 "$bins/$name/"{sd-linux-x86_64,sd-daemon}
}
spacedrive latest 18363922950 53045644176 f5215b61a6944004c53c919b20867ca5c9b984442a174e97775881b5a504ec92
spacedrive compatible 18103349381 52424640159 37f05b148e9218a8db83126389173cbfcd04bf242b32a8b4a51f52370fbe9e18
sha256sum bench/corpus.jsonl bench/questions.jsonl > "$logs/fixture-sha256.txt"
(cd "$bins" && sha256sum grepmesh/{grepmesh-mcp,rg} {latest,compatible}/{sd-linux-x86_64,sd-daemon}) \
  > "$logs/binary-sha256.txt"
