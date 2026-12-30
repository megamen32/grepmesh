# ADR 0002: Resume index maintenance without stopping search

Existing SQLite indexes remain searchable while the writer replays versioned
events and resumes directory scans. A paired directory move commits at most
128 paths and its cursor together. The next queue selection can serve ordinary
edits before the move continues. Changed children go through reconciliation.

## Replacing a scan volume

A changed device number may mean that an unplugged volume exposed an empty
mount directory. Repeated observations alone cannot authorize deleting rows.
Keep the previous index and report the gap until the original device returns
or the operator verifies a permanent replacement.

For a verified replacement, stop the index writer, confirm the mounted volume
and its contents, and compare `stat -c %d` on the configured root with the old
decimal device number in `grepmesh_scan_mounts`. Bind the exact root, old
device and replacement device to this statement in the index database:

```sql
INSERT OR REPLACE INTO grepmesh_mount_approvals(root, previous, replacement)
VALUES (:root, :old_device, :new_device);
```

Restart the writer. A fresh traversal of this root consumes the matching
approval atomically. Check the new `grepmesh_scan_mounts.device` and confirm
that the approval disappeared. An already seeded traversal cannot switch
devices mid-scan. Delete an unused approval by its exact root to cancel it.
