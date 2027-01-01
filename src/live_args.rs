//! The ripgrep command line of a live scan.

use crate::backend::SearchMode;

/// What one ripgrep process reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Target {
    /// The whole directory it starts in.
    Tree,
    /// Only settings files, this many levels deep.
    Settings(usize),
    /// Only this many levels of it.
    Tops(usize),
    /// These files. ripgrep applies no path filter to named files.
    Files(Vec<String>),
    /// An already opened batch from rg --files. The caller supplies fd arguments.
    InventoryFiles,
    /// One explicitly selected regular file; failure is not a missing recent-change hint.
    ExactFile(String),
}

/// Names of settings files, of their saved copies (`config.toml.bak-1`), and names that begin
/// with a dot.
const SETTINGS: &str =
    "settings:*.{json,jsonc,json5,toml,yaml,yml,env,ini,conf,cfg,properties,service,plist,xml}";
const COPIES: &str =
    "settings:*.{json,jsonc,json5,toml,yaml,yml,env,ini,conf,cfg,properties,service,plist,xml}{.,-,_,~}*";
const DOT_FILES: &str = "settings:.*";
/// A few large files would take as long as all the small ones together; the next scans read them.
const SETTINGS_MAX_BYTES: u64 = 1 << 20;

/// Use the same walker and ordered globs as the full scan, but do not open file bodies.
pub(crate) fn inventory_args(
    path_globs: &[String],
    exclude_globs: &[String],
    threads: usize,
    max_file_bytes: u64,
) -> Vec<String> {
    let mut args = vec![
        "--files".to_owned(),
        "--null".to_owned(),
        "--hidden".to_owned(),
        "--no-ignore".to_owned(),
        "--one-file-system".to_owned(),
        "--threads".to_owned(),
        threads.to_string(),
        "--max-filesize".to_owned(),
        max_file_bytes.to_string(),
    ];
    args.extend(
        path_globs
            .iter()
            .flat_map(|glob| ["--glob".to_owned(), glob.clone()]),
    );
    args.extend(
        exclude_globs
            .iter()
            .flat_map(|glob| ["--glob".to_owned(), format!("!{glob}")]),
    );
    args.extend(["--".to_owned(), ".".to_owned()]);
    args
}

pub(crate) fn live_args(
    mode: &SearchMode,
    path_globs: &[String],
    exclude_globs: &[String],
    target: &Target,
    threads: usize,
    max_file_bytes: u64,
) -> Vec<String> {
    let pattern: &[&str] = match mode {
        SearchMode::Ranked | SearchMode::Literal => &["-F"],
        SearchMode::CaseInsensitiveLiteral => &["-F", "-i"],
        SearchMode::Regex => &[],
    };
    let flag = |name: &str, value: String| [name.to_owned(), value];
    let words = |words: &[&str]| words.iter().map(|word| (*word).to_owned()).collect();
    let (limits, paths): (Vec<String>, Vec<String>) = match target {
        Target::Tree => (vec![], words(&["."])),
        Target::Settings(depth) => (
            [
                flag("--max-depth", depth.to_string()),
                flag("--type-add", SETTINGS.into()),
                flag("--type-add", COPIES.into()),
                flag("--type-add", DOT_FILES.into()),
                flag("--type", "settings".into()),
            ]
            .concat(),
            words(&["."]),
        ),
        Target::Tops(depth) => (flag("--max-depth", depth.to_string()).into(), words(&["."])),
        // A changed file may be gone by now.
        Target::Files(files) => (words(&["--no-messages"]), files.clone()),
        Target::InventoryFiles => (vec![], vec![]),
        Target::ExactFile(file) => (vec![], vec![file.clone()]),
    };
    let max_file_bytes = match target {
        Target::Settings(_) => max_file_bytes.min(SETTINGS_MAX_BYTES),
        Target::Tree
        | Target::Tops(_)
        | Target::Files(_)
        | Target::InventoryFiles
        | Target::ExactFile(_) => max_file_bytes,
    };
    [
        "-n",
        "--with-filename",
        // A file name may hold `:7:`; only NUL cannot be in it.
        "--null",
        "--line-buffered",
        "--hidden",
        "--no-ignore",
        "--one-file-system",
    ]
    .iter()
    .chain(pattern)
    .map(|arg| (*arg).to_owned())
    .chain(flag("--threads", threads.to_string()))
    .chain(
        path_globs
            .iter()
            .flat_map(|glob| flag("--glob", glob.clone())),
    )
    .chain(
        exclude_globs
            .iter()
            .flat_map(|glob| flag("--glob", format!("!{glob}"))),
    )
    .chain(limits)
    .chain(flag("--max-filesize", max_file_bytes.to_string()))
    // The typed text may be a password; arguments are visible to every local user.
    .chain(["-f", "-", "--"].map(str::to_owned))
    .chain(paths)
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delta_search_inventory_arguments() {
        let base = [
            "--files",
            "--null",
            "--hidden",
            "--no-ignore",
            "--one-file-system",
        ];
        for (includes, excludes, threads, cap, tail) in [
            (
                vec![],
                vec![],
                1,
                0,
                &["--threads", "1", "--max-filesize", "0", "--", "."][..],
            ),
            (
                vec!["*.md".into(), "name with spaces".into()],
                vec!["tmp/**".into()],
                2,
                8192,
                &[
                    "--threads",
                    "2",
                    "--max-filesize",
                    "8192",
                    "--glob",
                    "*.md",
                    "--glob",
                    "name with spaces",
                    "--glob",
                    "!tmp/**",
                    "--",
                    ".",
                ][..],
            ),
        ] {
            let expected: Vec<_> = base.into_iter().chain(tail.iter().copied()).collect();
            assert_eq!(inventory_args(&includes, &excludes, threads, cap), expected);
        }
    }

    #[test]
    fn the_configured_number_of_threads_walks_the_disk() {
        let line = |threads, target: Target| {
            live_args(
                &SearchMode::CaseInsensitiveLiteral,
                &["*.md".into()],
                &["**/x/**".into()],
                &target,
                threads,
                9,
            )
            .join(" ")
        };
        assert!(
            line(16, Target::Tree).ends_with(
                " -F -i --threads 16 --glob *.md --glob !**/x/** --max-filesize 9 -f - -- ."
            ),
            "{}",
            line(16, Target::Tree)
        );
        assert!(line(2, Target::Tops(3)).contains(" --max-depth 3 "));
        assert!(line(2, Target::Settings(3)).contains(" --max-depth 3 "));
        assert!(line(2, Target::Settings(3)).contains(" --type settings "));
        assert!(line(2, Target::Settings(3)).contains(" --max-filesize 9 "));
        let files = line(2, Target::Files(vec!["/a/b.md".into()]));
        assert!(files.contains(" --no-messages ") && files.ends_with(" -f - -- /a/b.md"));
    }

    #[test]
    fn large_files_wait_until_the_settings_are_read() {
        let largest = |target| {
            let args = live_args(&SearchMode::Literal, &[], &[], &target, 2, 16 << 20);
            let at = args.iter().position(|arg| arg == "--max-filesize").unwrap();
            args[at + 1].parse::<u64>().unwrap()
        };
        assert_eq!(largest(Target::Settings(3)), 1 << 20);
        assert_eq!(largest(Target::Tops(3)), 16 << 20);
    }
}

/// Extra globs for directory scans are read from a private rg config (one
/// argument per line), not exec's size-limited argv. Include caller globs in
/// that same ordered stream: the last match, the exact exclusion, wins.
pub(crate) fn archive_globs(
    root: &std::path::Path,
    archived: &std::collections::BTreeSet<std::path::PathBuf>,
    included: &[String],
    excluded: &[String],
) -> Result<Option<String>, &'static str> {
    let literal = |path: &std::path::Path| {
        let rel = path.strip_prefix(root).ok()?.to_str()?;
        if rel.is_empty() || rel.contains(['\n', '\r']) {
            return None;
        }
        let mut glob = String::new();
        for ch in rel.chars() {
            if matches!(ch, '\\' | '*' | '?' | '[' | ']' | '{' | '}') {
                glob.push('\\');
            }
            // Keep whitespace in a one-argument-per-line config, including
            // trailing spaces in actual filenames.
            if ch == ' ' || ch == '\t' {
                glob.extend(['[', ch, ']']);
            } else {
                glob.push(ch);
            }
        }
        Some(format!("--glob=!/{glob}\n"))
    };
    let negatives = archived
        .iter()
        .filter_map(|path| literal(path))
        .collect::<String>();
    if negatives.is_empty() {
        return Ok(None);
    }
    if included
        .iter()
        .chain(excluded)
        .any(|g| g.trim() != g || g.contains(['\n', '\r']))
    {
        return Err("cannot combine this path glob with archive exclusions");
    }
    let mut args = String::new();
    for glob in included {
        args.push_str(&format!("--glob={glob}\n"));
    }
    for glob in excluded {
        args.push_str(&format!("--glob=!{glob}\n"));
    }
    args.push_str(&negatives);
    Ok(Some(args))
}

#[cfg(test)]
#[test]
fn archive_globs_are_exact_nested_and_last() {
    use std::path::{Path, PathBuf};
    let set = ["/docs/backups/copy [1].txt", "/docs2/other.txt"]
        .map(PathBuf::from)
        .into();
    assert_eq!(
        archive_globs(
            Path::new("/docs"),
            &set,
            &["*.txt".into()],
            &["*.log".into()]
        )
        .unwrap()
        .unwrap(),
        "--glob=*.txt\n--glob=!*.log\n--glob=!/backups/copy[ ]\\[1\\].txt\n"
    );
    assert!(archive_globs(Path::new("/other"), &set, &[], &[])
        .unwrap()
        .is_none());
}
