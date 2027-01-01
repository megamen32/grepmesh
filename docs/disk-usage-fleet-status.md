# Disk-usage fleet: verification handoff

Status at 2027-01-01 14:30 UTC: **not complete**. These are observations,
not a scanner rollout or a substitute for the acceptance test.

| Target | Observed `disk_usage` result from server-100 |
| --- | --- |
| server-100 | `/` answered from the existing snapshot. |
| server-88 | `unknown host`; SSH was reachable. |
| server-44 | Reached the peer, which reported no configured `disk_usage.roots` or remotes. |
| Mac Mini | `unknown host`; SSH was reachable and its GrepMesh config had no disk-usage section. |
| Mac M1 | `unknown host` using its configured host ID; SSH was reachable and its GrepMesh config had no disk-usage section. |

Mac Intel is deferred and is not an acceptance blocker. An SSH connection does
not prove a working mesh route, a configured scanner, or an available snapshot.

## Timing, age, coverage, and disk load

One MCP `tools/call` for server-100, `{path: "/", limit: 10}`, took **0.232 s**
end-to-end. The existing snapshot reported 12 hours of age at the time of the
request, 33,053,868 visited filesystem entries, and zero unreadable folders; it
finished at 2027-01-01 02:12:47 UTC. This was the legacy, unpaged response,
not proof that the required paged response is under two seconds or that file
counts, last-change times, kinds, and missing parts are present. Its scanner
walks one filesystem: `/srv/storage` is a separate mount, is not a configured
root, and has no separate snapshot. Weekly coverage is therefore not verified.

**Disk load during a scan: not measured.** No scan was started for this
handoff, including on server-44, whose disk also serves etcd. A later
acceptance run must record scan duration, per-device read/write throughput,
latency and utilization during the scan, and the etcd device baseline; do not
substitute idle figures for scan-time measurements. It must also measure a
large folder's paged reply and the age and missing coverage on all five
reachable targets. Keep the agreed low-priority and host resource budgets;
do not add broad Mac roots before measuring a complete scan.

## Rollout prerequisites

- A verified, integrated package containing the scanner changes and the
  fleet's existing fixes is still needed before replacing any live service.
  The server-100 deployed commit is an ancestor of the main branch examined
  here; the server-44/88 deployed deletion-sweep commit has a patch-equivalent
  commit on that main branch. This alone does not verify a package.
- The effective server-100 MCP unit was at CPU 1600%, `MemoryHigh=8G` and
  `MemoryMax=10G`; server-88 was at CPU 200%, `MemoryHigh=8G` and
  `MemoryMax=10G`. Both exceed the reviewed limits in `AGENTS.md` and need a
  budget-compliant rollout before adding scanner load. No unit was changed.
- Configure and verify the missing peer routes, scanners and snapshot roots,
  including the separate `/srv/storage` filesystem, before claiming coverage.
- On this machine the ordinary `cargo` from `PATH` is 1.75.0. The read-only
  preflight `cargo metadata --offline --locked --format-version 1` failed
  because Cargo.lock uses lockfile version 4. No build or test was run.

## Fresh server-100 observation, 2027-01-01 17:54 UTC

The existing live MCP returned the legacy `/` folder in **0.171 s** with a
reported age of **15 hours**. `/srv/storage` was absent from that snapshot.
`server-88`, `mac-mini` and `mac-m1` still returned `unknown host`; `server-44`
was reachable through the mesh but had no configured disk-usage roots.
This verifies neither an indexed page nor five-machine acceptance.

A read-only baseline on 44 (`iostat -dx -y 1 3`) mapped the etcd-labelled mount
(`/var/lib/rancher/k3s/server/db`) to `/dev/nvme0n1p2`. The parent device showed
0 KiB/s reads, 232–340 KiB/s writes, 0.19–0.59 ms write await and 1.2–4.1%
utilization. The root device (`sda`) showed 1508–1884 KiB/s reads, 2744–4116
KiB/s writes and 40.1–46.1% utilization. **This was not scan-time load.**
The new scanner was not run or deployed; the effective API on 100 and 88 is
still above the documented memory envelope, and 100 is also above CPU quota.

See [the scanner rollout and acceptance procedure](../deploy/disk-usage/README.md).
A verified native artifact, approved runtime units, peer routes, first scan
and scan-time load measurements are still needed.
