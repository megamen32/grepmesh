# Disk usage: scan and rollout

The reader and scanner must use the same reviewed build and a shared
\`disk_usage.snapshot_dir\`. Roll out the reader before enabling the scanner.
The new reader can still answer from existing \`.usage\` files; the scanner
does not overwrite them for local disks. Local \`.usage.sqlite\` snapshots
are published by atomic rename. Versioned \`.walk-v1\` files contain private
checkpoints and are not queryable. A stopped scan keeps the previous published
snapshot, then resumes from the most recent checkpoint (normally at most
30 seconds of traversed work is replayed). This is a rolling metadata walk,
not a filesystem-level point-in-time snapshot.

## Linux

1. Reuse an approved native binary. In the actual MCP config, preserve all
   pre-existing excludes, remotes and grants. On server-100 put
   \`/srv/storage\` first in \`disk_usage.roots\`, followed by \`/\`. It is a
   separate filesystem; scanning \`/\` does not cover it. Add
   \`RequiresMountsFor=/srv/storage\` under \`[Unit]\` in the scan drop-in so an
   empty mountpoint is not mistaken for the storage filesystem. The daily
   persistent timer gives it a nightly attempt; verify the age is below seven
   days, not just that the timer fired.
2. On 88 and 44, use the same service user as the MCP and start with
   \`disk_usage.roots: ["/"]\`. Do not add mounted data disks implicitly.
   On 44 also exclude \`/var/lib/rancher/k3s/server/db\` to protect etcd even if
   the mount is absent. Retain the host PSI gate and idle I/O scheduling;
   sample the etcd device and host PSI before admitting a first scan. If
   pressure rises, defer rather than raising the pressure thresholds.
3. Install the service/timer and use a drop-in for \`GREPMESH_SCAN_BIN\` and
   \`GREPMESH_SCAN_CONFIG\`. Paths on this fleet are
   \`/etc/grepmesh-mcp/native.json\` (100 and 88) and
   \`/etc/grepmesh-mcp/config.json\` (44). Check existing ExecStart overrides
   before enabling the timer. Verify ownership and write access to
   \`/var/lib/grepmesh-mcp\` and the snapshot directory. Keep config and
   reconciliation roots separate: these are disk-usage config changes only.
   Do not grant the scan additional access to private folders.
4. Sample \`/proc/pressure/io\`, scanner cgroup \`io.stat\`, and device latency
   before and during the first scan. On 44 include
   \`iostat -dx -y nvme0n1 1 1\` (verify the device via
   \`/dev/disk/by-label/etcd44\`). Verify a named-host \`disk_usage\` call with
   a large path (server-100: \`/srv/storage\`) and record elapsed time and
   returned age, coverage, and pagination. Do this one machine at a time
   within the existing cgroup ceilings; do not restart an over-budget MCP unit.

## macOS (Mac Mini and Mac Intel)

Use the existing logged-in GrepMesh account and matching native binary. Put an
absolute snapshot dir under the user's GrepMesh data directory, and start with
an explicit, approved user root under the APFS Data volume (not \`/\`, which
does not describe the separate Data volume). Preserve privacy exclusions, add
no search-index roots, and do not request new Full Disk Access. Protected
folders the process cannot read are included in coverage counts. Before
widening coverage, measure a completed scan and check the Mac budgets in
AGENTS.md. On macOS, the run uses background I/O scheduling, not Linux PSI.
The scan lock prevents overlap. The template runs daily; it does not change
the search index's rebuild schedule.

Copy \`com.grepmesh.disk-usage.plist\` to \`~/Library/LaunchAgents/\`, replacing
both absolute path placeholders with the active binary and config. Validate
with \`plutil -lint\`, then load it into the existing LaunchAgent domain
(\`launchctl bootstrap gui/$(id -u) …\`; if updating, boot out the previous
job first). After a scheduled run, verify the named-host query from server-100
and record wall time, age, coverage and local disk load (\`iostat -d -w 1 -c 2\`,
use the second sample). Do not use the ARM MacBook as proof for the Intel
Mac Mini or for the separate Mac Intel peer.

## 2026-12-31 evidence (MSK)

| Host | Observed; status of live acceptance |
|---|---|
| server-100 | Existing MCP: named local \`disk_usage\` for \`/\`, one child, **0.340 s** end-to-end over loopback, age **9 h**, 41,543,576-byte legacy snapshot. This was a query, not a scan. Existing scan unit is failed; configured roots only include \`/\`. Host full I/O PSI avg60 **33.25%** at the canary, above the 25% scan pause threshold. The live MCP showed 8 GiB high / 10 GiB max and 1600% CPU quota; not restarted under this item. |
| server-88 | MCP runs as \`gptadmin-grepmesh-mcp\`; no disk-usage config or snapshot found. Live MCP high/max 8/10 GiB exceeds the reviewed 4/6 GiB envelope; not restarted. |
| server-44 | MCP high/max 4/6 GiB, CPU 200%. No disk-usage config or snapshot found. Baseline only: at 20:01:37, etcd's NVMe (partition nvme0n1p2) showed 360 KiB/s writes, 0.83 ms write await, 5.50% utilization; host full I/O PSI avg60 5.42% (47.89% at the earlier preflight). No scan admitted without a verified new artifact. |
| Mac Mini | \`mac-mini-2012\` reached; x86_64 macOS 15.7.8, running config identifies \`mac-mini\`; no disk-usage config. No scanner installed. |
| Mac Intel | Local SSH relay at 127.0.0.1:2225 refused the connection. Not validated; no changes. |

These observations are not measurements of disk load **during** the new scan.
Capture that measurement and the indexed large-folder latency after the
approved native builds are installed. No fleet service was changed or restarted.
