# Local disk-usage rollout and acceptance

Use the verified integrated native release on each host. Do not downgrade any
existing search fix to deploy a scanner. The scanning service runs separately
from the MCP process and uses the same service user and `disk_usage` config.
Keep the existing text-index roots and rebuild interval unchanged.

## Linux (100, 88, 44)

Use the service and timer in this directory. The binary and config in
`ExecStart` must match the installed MCP version (on 88 the consumer unit is
`gptadmin-grepmesh-mcp`, not `grepmesh-mcp`). Retain other live drop-ins, including
the rclone write path on 100 if cloud scans remain enabled. Check the effective
unit with `systemctl cat/show`; the service user must own and be able to write
`/var/lib/grepmesh-mcp`. Run without DAC bypass; inaccessible folders are reported
as coverage gaps. Limit the scanner to its reviewed idle-priority cgroup and
do not enable a second scanner for the same host/config. Install/enable the
timer only after the MCP and scanner read back the same config and version.

On **100**, put the required mount ahead of `/` so that a time-limited root scan
cannot starve it. The daily persistent timer first retries `/srv/storage` after
six days, leaving one day for continuation before it reaches a week; verify
freshness from **scan start**, especially after a busy or offline day.

Merge these keys into `disk_usage`; preserve existing remote and exclusion settings:

```json
{
  "roots": ["/srv/storage", "/"],
  "mount_roots": ["/srv/storage"],
  "rescan_after_hours": {"/srv/storage": 144}
}
```

On **88** and **44**, use `/` (one filesystem), and add separately approved
mounts explicitly. Exclude the scanner's own `snapshot_dir` from all scans.
On **44**, verify the backing device of `/var/lib/rancher/k3s/server/db` with
`findmnt`; measure `iostat -dxk -y <device> 2` and host I/O PSI before and during
the scan. Start one host at a time; stop the scanner, not etcd or the search
service, if the device's write latency or etcd health degrades. The next
scheduled invocation resumes the committed progress. Compare rates/latencies
and utilization over both windows, not lifetime device counters.

## macOS (Mini, M1; Intel later)

Use the integrated package matching `uname -m`. In the **existing** GrepMesh
config, add `disk_usage.roots` for explicitly approved local data directories
and set an absolute `disk_usage.snapshot_dir` writable by the LaunchAgent
user (e.g. a private directory under their GrepMesh state). Do not use `/` to
implicitly include APFS Data volumes or change the search roots. Do not grant
new Full Disk Access. `--disk-usage-scan` lowers its own Darwin disk I/O
priority before doing scan work.

Copy `com.grepmesh.disk-usage.plist` to a staging path, replace both absolute
paths with the installed binary and the existing GrepMesh config, `plutil -lint`
it, and install it at
`~/Library/LaunchAgents/com.grepmesh.disk-usage.plist` with user ownership.
Use `launchctl bootstrap gui/$(id -u) <plist>` for a new job; on update boot out
only this label first. Read the loaded definition with
`launchctl print gui/$(id -u)/com.grepmesh.disk-usage`. Do not change the search
LaunchAgent's interval or add a competing scanner. On the offline Intel this
step belongs to `mac-intel-grepmesh`.

## Read-back to record per host

1. Query `disk_usage` from the consumer with each actual `host`. Record the
   root, oldest-observation age, completion age, and coverage gaps. On 100,
   include `/srv/storage` explicitly. A legacy or missing snapshot does not
   prove acceptance.
2. On a real large folder, time the first and next `{host,path,limit:50}`
   requests (pass back `folder.next_offset`). Record the path, page row counts,
   and elapsed wall time; the consumer should receive a page within 2 seconds.
3. Record the scanner's I/O and backing-device load while it scans. On Linux
   use the scanner cgroup's `io.stat` deltas and `iostat`; on macOS use
   `iostat` and the scan process's CPU/RSS and elapsed time. Keep the existing
   fleet budgets and record the 44 etcd-device comparison separately.

## 2027-01-01 baseline (not fleet acceptance)

| Host | Read-back before the integrated rollout |
| --- | --- |
| server-100 | Legacy `/` was 44,964 s old at 17:42 MSK. Local MCP returned the first 50 children of `/home/roomhacker/agents-projects` (195.58 GiB) in 0.294 s. This was an unpaged legacy result. The `/srv/storage` request had no measurement. |
| server-88 | No scanner timer or snapshot directory. The active MCP unit used 8/10 GiB high/max, not the reviewed 4/6 GiB. |
| server-44 | No scanner timer or snapshot directory. At 17:42 MSK, three 2 s `iostat` baseline intervals on the etcd backing device `nvme0n1` showed 192–374 KiB/s writes, 0.68–0.80 ms `w_await`, and 3.8–5.3% utilization. **No scanner was running.** |
| Mac Mini and Mac M1 | Both SSH connections responded. No new scanner was installed or measured. |
| Mac Intel | Deferred to `mac-intel-grepmesh`; not an acceptance blocker. |

Server-100's active MCP was also outside its reviewed 4/6 GiB and 200% CPU
envelope. No service/config changes were made for this baseline. The new
scanner's five-host age/coverage, live page timings and scan-time disk / etcd
load still require the verified integrated rollout.
