# Disk-usage fleet: verification handoff

Status at 2027-01-01 14:30 UTC: **not complete**. These are observations,
not a scanner rollout or a substitute for the acceptance test.

A subsequent code candidate adds generation-bound indexed folder pages and
local file counts; it does not add interrupted-walk recovery or deploy the
candidate. None of the five-machine acceptance or scan-load results below
should be inferred from that code change. Existing first-page access by
non-owner credentials still needs a caller-scoped private-path review; the new
cursor requires owner or trusted-peer credentials. Do not treat this partial change as a
fleet-ready authorization or rollout.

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
handoff, including on server-44, whose disk also serves etcd. At 2027-01-01
16:31 UTC a read-only server-44 baseline showed host IO PSI `full avg10=5.41%`
and `avg60=4.07%`; this is not scan-time or etcd-device load and does not
establish capacity for a new scan. A later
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
- During the 14:30 handoff the ordinary `cargo` from its restricted `PATH`
  was 1.75.0; offline metadata rejected lockfile version 4, so that handoff ran
  no build or test. For the later code candidate, prepending the installed
  build-lease and Rust toolchain directories to `PATH` selected Cargo 1.96.1.

## Candidate check on server-100 (main #255 candidate)

The narrow no-default-features tests ran in a transient systemd user unit
(CPUQuota 200%, MemoryHigh 4 GiB, MemoryMax 6 GiB, swap max 1 GiB,
TasksMax 512, Cargo jobs 2). The build-lease wrapper's nested scope was
disabled inside that unit, keeping Cargo and its children inside the declared
budget. The test target was on `/srv/storage`; its build directory was about
1.5 GiB during the run.

- `cargo test --locked --no-default-features --test disk_usage_paging`: one
  real-fixture test passed, including multiple pages, file counts, allocation,
  a rejected stale cursor, and preserving the previous snapshot on index failure.
- `cargo test --locked --no-default-features --lib disk_usage::snapshot`:
  four snapshot/index tests passed.
- `cargo test --locked --no-default-features --lib access::tests`: three tests
  passed; `--lib disk_usage::walk::tests::reports_filesystem_kind_from_observed_type`:
  one test passed.

These checks predate the integration of PR #256's resumable local scanner; they
are not a macOS build, full-feature package, deployment, big-folder latency
measurement, or scan-time disk-load measurement.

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

This note contains no successful scan-time load measurement and no
five-machine acceptance claim.
