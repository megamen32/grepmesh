//! Tells an old copy of a file (`app.env.bak-20261019`) from the file in use, by its path.

use regex::Regex;
use std::sync::LazyLock;

static OLD_COPY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)",
        // A path part that says so itself: `x.bak`, `repair-backups`, `rollback-1`.
        r"(^|[/._-])([a-z]*bak([/._\-\d]|$)|(backups?|rollback)([/.\-\d]|$))",
        // `x.before-fi`, `x.pre-debug`, `runtime.old`, `x.orig`, `x.diag-save`.
        r"|\.(before|pre|post|old|orig|prev)([/._-]|$)",
        r"|[.-](before|save|old)(/|$)",
        r"|~(/|$)",
        // A dated folder or file without an extension: `llm-keys-20261225`.
        r"|[._-]20\d{6}([tT_-]?\d{4,6}[zZ]?)?(/|$)",
        // The editor's own history of edits.
        r"|/User/History/",
    ))
    .expect("valid old copy regex")
});

pub(crate) fn is_old_copy(path: &str) -> bool {
    OLD_COPY.is_match(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copies_kept_beside_the_live_file_are_old() {
        for path in [
            "/etc/app/runtime.env.bak-20261019-fleet",
            "/etc/app/runtime.env.bak.20261021-133551",
            "/etc/app/secure.json.bak_udp_20261112",
            "/etc/app/secure.before-fi-20260916.json",
            "/etc/app/secure.audit-bak-20261002T164838Z.json",
            "/etc/app/app.env.pre-debug-20260818T011513+0300",
            "/etc/app/app.env.diag-save",
            "/etc/default/app.l18-before",
            "/etc/app/repair-backups/1-app.env",
            "/etc/app/releases/a/runtime.old",
            "/root/fleetbak/app.env",
            "/root/keys-20261225/app.env",
            "/home/me/tmp/sync-20261024-1225/a.py",
            "/home/me/.code-server/User/History/15ac/7Yf9.py",
            "/etc/app.conf~",
        ] {
            assert!(is_old_copy(path), "{path}");
        }
    }

    #[test]
    fn files_in_use_are_not_old() {
        for path in [
            "/etc/app/runtime-v2.env",
            "/etc/default/app",
            "/etc/app/secure.json",
            "/srv/src/backup_catalog.rs",
            "/srv/docs/how-old-is-it.md",
            "/srv/before_script.sh",
            "/srv/notes/2026-10-19.md",
            "/srv/report-20261225.md",
            "/srv/threshold.rs",
            "k8s://apps/secret/db/data/env",
        ] {
            assert!(!is_old_copy(path), "{path}");
        }
    }
}
