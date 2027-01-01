# Disk-usage rollout

Use one verified native artifact per platform for both the MCP server and its
scanner. Do **not** add the configuration keys below to a live legacy binary:
its config parser rejects unknown keys. Use the existing atomic service rollout,
preserve existing exclusions and remotes, and keep the old config, executable
and snapshots for rollback. Disk usage is a metadata walk, not a search-index
rebuild; this does not change search roots, rebuild intervals, or mesh ACLs.

## Linux

- On server-100, keep the already-approved daily root and add
  `"weekly_mounts": ["/srv/storage"]` to the **existing** `disk_usage` object.
  The daily timer gives this separately mounted disk first turn when due. It
  starts trying after six days to allow a day for scheduling and scan duration.
  A missing mount cannot replace the last measurement with its underlying
  directory. Verify the weekly result itself, not just that the timer fired.
- On server-88 and server-44, enable the scanner for approved roots only. Use
  a small already-visible root for the first canary. Start with one filesystem
  per host, and add separate roots only after a measured scan. If the deployed
  service has a different name, use that service's actual user, config and
  verified executable in an `ExecStart=` drop-in for the scanner.
- Stage the checked-in service and timer. Confirm their effective properties and
  a writable snapshot directory owned by the service user before enabling the
  timer. Keep idle I/O scheduling, `IOWeight=20`, and the 1-CPU scanner cap.
  Do not add root or DAC-bypass permissions to fill unreadable gaps. Ensure
  the MCP worker itself is within its reviewed bounds in `AGENTS.md`.
- On server-44 first identify the device serving etcd and sample its normal
  latency and utilization. Start only one low-priority canary, with no other
  fleet scan started by this rollout. A conservative starting scanner gate is
  `"pause_io_pressure": 5, "stop_io_pressure": 10` (host full I/O PSI avg60, in
  percent); it does not replace watching etcd-device latency and etcd health.
  Stop **only the scanner** if the watchdog shows sustained added device
  latency or etcd degradation. Do not change etcd or its limits. A stop keeps
  the checkpoint; the next scheduled invocation continues it.
- After the measured manual canary succeeds, enable the timer. Existing scanner
  drop-ins take precedence over the template; inspect them with `systemctl cat`.
  To undo, disable/stop the timer and stop the scanner, then restore the previous
  config and binary through the same rollout path.

## macOS (Mac Mini and Mac M1; Mac Intel follows mac-intel-grepmesh)

1. Use the running LaunchAgent's user and config, with its approved
   private-path exclusions explicitly in disk_usage.exclude_globs. Add a `disk_usage.roots` list containing one narrow root that
   callers may already see (for example one existing Documents/Desktop scope),
   not the home or Data volume. Set `disk_usage.snapshot_dir` to an absolute
   path in the user's private GrepMesh data directory. Create it with mode 0700.
   Budget for the older and replacement catalogs at once.
2. Install a rendered copy of `com.grepmesh.disk-usage.plist` alongside the
   existing MCP agent. Substitute the absolute paths for the same verified
   native GrepMesh binary, the MCP config and a private writable log. Render
   placeholders as plist string values (for example with `plistlib`), not
   unescaped XML. Run `plutil -lint` before loading. The separate LaunchAgent
   uses low-priority I/O, nice 19 and no keepalive. It runs once at 04:30 local
   time, not on login or on demand from a query.
3. Load in the service user's own GUI launchd domain. For a first canary use a
   normal `launchctl kickstart gui/<uid>/com.grepmesh.disk-usage`, not `-k`;
   the snapshot-directory lock also prevents simultaneous writers. Measure
   the complete narrow scan, space, and return to idle before expanding the
   scope. To undo, boot out just the scanner agent and restore the old disk
   config; do not touch the MCP LaunchAgent's existing indexing schedule.

## Acceptance

Use the authorized MCP endpoint, not SSH's exit status. Verify the peer IDs for
server-100, server-88, server-44, Mac Mini and Mac M1 through the current
topology. Do not add an unauthenticated route to make a host resolve. From a
consumer, run one large local-folder `disk_usage` call with a small limit,
record end-to-end time, follow `next_cursor`, and confirm no duplicate page
entries. The first page must take under two seconds. Confirm a numeric
`measured.age_seconds`, the reported coverage gaps, exact bytes, file count,
last change and kind. On server-100 also check `/srv/storage` age and the next
scheduled attempt. Mac Intel is deliberately excluded from this canary.

Record the scanner's elapsed time and I/O deltas (Linux cgroup `io.stat`;
macOS device `iostat` and scanner resource samples). On 44 also record the
etcd device's read/write throughput, await and utilization before and during the
scan. Label idle data as baseline only. Append the actual results to
[the fleet note](../../docs/disk-usage-fleet-status.md); legacy responses are
not proof of the new API or rollout.
