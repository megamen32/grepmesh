# Scheduled disk-usage scanner

This job only measures disk usage; it is separate from the GrepMesh search index and does not change its roots or rebuild interval. Use the same reviewed native package and config as the running MCP daemon. Merge the `disk_usage` block from the appropriate `deploy/*config*.json` into the machine's live config; do not overwrite its auth, routes, or cloud remotes. Do not start a fleet-wide scan in parallel.

## Linux (server-100, server-88, server-44)

Install `grepmesh-disk-usage.service` and `grepmesh-disk-usage.timer` after checking the scanner binary, effective daemon/scanner users, and ownership of `/var/lib/grepmesh-mcp`. If the managed daemon uses a versioned binary, use a scanner `ExecStart` drop-in pointing to the same verified release. Keep the scanner's idle I/O scheduling, I/O weight 20, and resource limits. Do not retain scanner overrides granting `CAP_DAC_READ_SEARCH`; unreadable paths are reported as missing.

On server-100 only, install `server-100-storage.conf` under `grepmesh-disk-usage.service.d/` and keep `/srv/storage` first in `disk_usage.roots`. The mount guard prevents collecting numbers from the underlying root filesystem if storage is unmounted. The persistent nightly timer gives that filesystem a scan slice every day; verify the **last completed** scan is no older than seven days, not just that a timer fired.

On server-44, find the actual etcd data device before enabling the timer. Measure a baseline there with `iostat -dx` and record read/write MiB/s, read/write await and utilization. The example uses conservative host I/O PSI gates. Observe the same counters and etcd health during the first scan; stop **the scanner only** if either degrades. No changes to etcd budgets or restarts are part of this rollout.

Once admitted, `systemctl daemon-reload` and `systemctl enable --now grepmesh-disk-usage.timer`. Check the effective scanner unit before any manual start. If stopped, retry via the same timer/unit; do not delete the `.partial` staging catalog. Each local root keeps its previous published catalog while the scanner makes progress; the staged and published databases are individually capped at 1 GiB. If the cap is reached, narrow the explicitly approved roots or increase `min_kib` after review rather than increasing budgets.

## macOS (Mac Mini, Mac M1; Mac Intel later)

Start with the narrow roots in the fleet examples; confirm each absolute path exists and the LaunchAgent's user is permitted to read it. Keep snapshots under the same user's cache. The launchd template needs three literal, XML-escaped absolute paths: the installed binary (`@GREPMESH_BIN@`), its live JSON config (`@GREPMESH_CONFIG@`), and a writable scanner log (`@GREPMESH_SCAN_LOG@`).

Save the rendered template as `~/Library/LaunchAgents/com.grepmesh.disk-usage.plist`, validate with `plutil -lint`, then bootstrap it as the user with `launchctl bootstrap gui/$(id -u) <plist>` (use `user/$(id -u)` on an SSH-only Mac, as with the existing GrepMesh agent). If updating an already loaded definition, boot out just `com.grepmesh.disk-usage` first. The scanner has its own label, nightly calendar, background process type and low I/O priority; it does not restart the search LaunchAgent. Verify one completed scan before widening its scope. The Intel host joins through the separate `mac-intel-grepmesh` item when available.

## Acceptance

1. Confirm `disk_usage` can reach each active host by its deployed host ID through the normal authenticated peer route. In particular, an SSH login to either Mac does not verify its mesh route.
2. On server-100, call `disk_usage` for `/srv/storage` as well as `/`. On server-88, server-44, Mac Mini and Mac M1, call it for a configured root; record age and missing coverage per host. For a large local folder, time the end-to-end first and next pages and check each takes at most two seconds; record the path or an owner-safe label and child count used for the check.
3. Record scan start/finish/resume and per-device read/write throughput, await and utilization during the scan, including the server-44 baseline and scan-time etcd device figures. Idle readings or an old unpaged reply do not satisfy these measurements.
