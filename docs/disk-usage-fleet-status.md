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

This note contains no successful scan-time load measurement and no
five-machine acceptance claim.

## Follow-up from the scanner implementation (2027-01-01)

The repository now has resumable local catalogs and systemd/LaunchAgent rollout
instructions at [`deploy/disk-usage`](../deploy/disk-usage/README.md). This is
not deployed evidence. A read-only preflight reached server-44, server-88, the
Intel Mac Mini (`mac-mini-2012.lan`), and the arm64 Mac M1. Server-44 reported
host I/O PSI `full avg10=14.67`, `full avg60=9.69`; this was **before any new
scan**, not an etcd-device measurement or admission to start a scan.
Server-100's `/srv/storage` was mounted on `/dev/sda1` (ext4), but mounting it
is not evidence of weekly coverage. No live service or peer registration was
changed. The five-host paged latency and scan-time device/etcd measurements
remain rollout acceptance work.
