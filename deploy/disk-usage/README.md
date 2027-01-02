# Local disk inventory rollout

Use an integrated native package verified for each host. The scanner is a
short-lived job (`grepmesh-mcp --disk-usage-scan`), not another indexer service.
Run it as the same unprivileged user as the API, with the same configuration.
Do not start a fleet-wide scan in parallel or replace other tenant services.

## Root and schedule configuration

On server-100, merge these keys into `disk_usage` in the effective API config
(keep any existing excludes and cloud remotes):

```json
{
  "roots": ["/", "/srv/storage"],
  "mount_roots": ["/srv/storage"]
}
```

The Linux timer attempts both roots nightly, including `/srv/storage`, which is
a separate filesystem. `mount_roots` prevents scanning the directory beneath
the mount if the filesystem is absent. Check the storage snapshot's age stays
under seven days; a scheduled attempt is not evidence that a scan finished.
On 88 and 44, set the approved local roots explicitly. Use `findmnt` before
adding any mount. When scanning `/` on 44, do not add the separate etcd
filesystem at `/var/lib/rancher/k3s/server/db` as a root, and exclude that
subtree. Start with `pause_io_pressure: 5` and `stop_io_pressure: 10` on 44.
If the host is busy, leave the checkpoint for a quieter window; do not lower
etcd priority or raise scanner budgets. Install the service and timer only
after the effective API is within `AGENTS.md` limits and the service user owns
its state directory. Review the unit diff, reload systemd, then enable and
start the timer. Verify its next firing and inspect the first completion.

On Mac Mini and M1, set one already-approved narrow local root first. Put
`snapshot_dir` in the service user's state directory **outside** that root;
start with `snapshot_max_mib: 512` and no cloud remotes for the pilot. Measure
one entire run (including the SQLite files and total GrepMesh footprint) before
widening. Render `com.grepmesh.disk-usage.plist` with absolute `GREPMESH_BIN`,
`GREPMESH_CONFIG` and `GREPMESH_LOG` paths; validate with `plutil -lint` and
install in the service user's `~/Library/LaunchAgents`. Bootstrap it in the
same `gui/<uid>` or `user/<uid>` domain as the API. Do not restart the text
index to run the scanner. macOS schedules a low-priority attempt every 24
hours while available; the LaunchAgent has no keepalive. Mac Intel is deferred
to `mac-intel-grepmesh`.

`*.walk-v1.in-progress` is the checkpoint, not a queryable snapshot. Keep it
and its SQLite journal on timeout, pressure stop, or interruption. A new
invocation resumes the committed work; if cut in a wide directory it may
replay names without re-statting committed files. A changed root identity or
changed traversal configuration starts a new checkpoint. Readers retain the
last completed generation until publication. File counts include names below
the list threshold. For a narrow, measured pilot set \`min_kib: 0\` to list
all captured children; this increases publication size and memory. Plan room for the previous and
new databases, rollback journal, and legacy candidates/name export; the
per-root cap is for the walk checkpoint, not total disk use.

## Consumer acceptance

From server-100 use MCP `disk_usage` with the actual mesh host ID, `path`, and
`limit`. Test 100, 88, 44, Mac Mini and M1. Check `measured.age_seconds`,
`started_at` and `finished_at`, and `measured.missing`. A null age means there
is no snapshot, not that it is fresh. Check `/srv/storage` separately. For a
large folder, record end-to-end wall time (<2 s) and use `folder.next_cursor`
as `cursor` on the next request for the same host and folder. If a new
generation invalidates a cursor, start over. Children carry `allocated_bytes`
(from filesystem blocks, not apparent length), `file_count` (regular file
names), `changed_at`, `kind` and optional cleanup `category`. Hard links are
charged blocks once per root. Filesystems with copy-on-write may report blocks
shared with other files; the figure is **not** a promise of bytes reclaimed.
Missing coverage counts subtrees not entered, not the number of files inside
them. The scan is not an instantaneous filesystem snapshot.

Record before/during/after device throughput, await and utilization (Linux:
`iostat -dx -y 1`; macOS: `iostat -d -w 1`), wall time, IO pressure where
available, and peak scanner resources. On 44 also identify the etcd device
and record its latency and application health against the baseline. Verify
the Mac returns to idle. Legacy local snapshots and rclone results still have
their old unpaged folder view and do not count as acceptance of the new map.
