//! What would be lost with a git worktree: uncommitted files, commits nobody else has.
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path, process::Command};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Listed {
    pub path: String,
    pub head: String,
    pub branch: Option<String>,
    /// The repository's own checkout, not an added worktree.
    pub main: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Facts {
    /// None: git could not answer.
    pub uncommitted: Option<usize>,
    pub commits_only_here: Option<usize>,
    /// The default branch already has this content (plain, squash or rebase merge).
    pub merged: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// Merged and nothing uncommitted.
    Merged,
    /// Not merged, but every commit is on the server and nothing is uncommitted.
    Pushed,
    /// Deleting it loses work.
    HasUnsavedWork,
    Unknown,
}

pub fn verdict(facts: &Facts) -> Verdict {
    match (facts.uncommitted, facts.commits_only_here) {
        (None, _) => Verdict::Unknown,
        (Some(1..), _) => Verdict::HasUnsavedWork,
        (Some(0), _) if facts.merged => Verdict::Merged,
        (Some(0), None) => Verdict::Unknown,
        (Some(0), Some(0)) => Verdict::Pushed,
        (Some(0), Some(1..)) => Verdict::HasUnsavedWork,
    }
}

/// `git worktree list --porcelain`, without lost folders and bare repositories.
pub fn parse_list(text: &str) -> Vec<Listed> {
    text.split("\n\n")
        .enumerate()
        .filter_map(|(index, block)| {
            let fields: BTreeMap<&str, &str> = block
                .lines()
                .map(|line| line.split_once(' ').unwrap_or((line, "")))
                .collect();
            if fields.contains_key("prunable") || fields.contains_key("bare") {
                return None;
            }
            Some(Listed {
                path: (*fields.get("worktree")?).to_owned(),
                head: (*fields.get("HEAD")?).to_owned(),
                branch: fields
                    .get("branch")
                    .map(|name| name.trim_start_matches("refs/heads/").to_owned()),
                main: index == 0,
            })
        })
        .collect()
}

/// Read-only git: no hooks, no fsmonitor, no index refresh. Merge results go to `scratch`.
fn git(folder: &Path, scratch: Option<(&Path, &Path)>, args: &[&str]) -> Option<String> {
    let mut command = Command::new("git");
    command
        .args([
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
            "-C",
        ])
        .arg(folder)
        .args(args)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_TERMINAL_PROMPT", "0");
    if let Some((scratch, objects)) = scratch {
        command
            .env("GIT_OBJECT_DIRECTORY", scratch)
            .env("GIT_ALTERNATE_OBJECT_DIRECTORIES", objects);
    }
    let output = command.output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

pub fn list(repository: &Path) -> Vec<Listed> {
    git(repository, None, &["worktree", "list", "--porcelain"])
        .map(|text| parse_list(&text))
        .unwrap_or_default()
}

pub fn inspect(worktree: &Path) -> Facts {
    let count = |args: &[&str]| git(worktree, None, args)?.parse::<usize>().ok();
    let uncommitted = git(
        worktree,
        None,
        &["status", "--porcelain", "--ignore-submodules"],
    )
    .map(|text| text.lines().count());
    let default = ["origin/HEAD", "origin/main", "origin/master"]
        .into_iter()
        .find(|name| git(worktree, None, &["rev-parse", "-q", "--verify", name]).is_some());
    Facts {
        uncommitted,
        commits_only_here: count(&["rev-list", "--count", "HEAD", "--not", "--remotes"]),
        merged: default.is_some_and(|default| adds_nothing(worktree, default).unwrap_or(false)),
    }
}

/// Merging HEAD into the default branch would not change a single file. This also holds
/// after a squash merge, where HEAD itself is not an ancestor.
fn adds_nothing(worktree: &Path, default: &str) -> Option<bool> {
    let objects = git(
        worktree,
        None,
        &[
            "rev-parse",
            "--path-format=absolute",
            "--git-path",
            "objects",
        ],
    )?;
    let scratch = tempfile::tempdir().ok()?;
    let merged = git(
        worktree,
        Some((scratch.path(), Path::new(&objects))),
        &["merge-tree", "--write-tree", default, "HEAD"],
    );
    let current = git(
        worktree,
        None,
        &["rev-parse", &format!("{default}^{{tree}}")],
    )?;
    Some(merged.is_some_and(|tree| tree == current))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts(uncommitted: Option<usize>, only_here: Option<usize>, merged: bool) -> Facts {
        Facts {
            uncommitted,
            commits_only_here: only_here,
            merged,
        }
    }

    #[test]
    fn unsaved_work_wins_over_a_merged_branch() {
        assert_eq!(
            verdict(&facts(Some(1), Some(0), true)),
            Verdict::HasUnsavedWork
        );
        assert_eq!(verdict(&facts(Some(0), Some(3), true)), Verdict::Merged);
        assert_eq!(
            verdict(&facts(Some(0), Some(3), false)),
            Verdict::HasUnsavedWork
        );
        assert_eq!(verdict(&facts(Some(0), Some(0), false)), Verdict::Pushed);
        assert_eq!(verdict(&facts(None, Some(0), true)), Verdict::Unknown);
        assert_eq!(verdict(&facts(Some(0), None, false)), Verdict::Unknown);
    }

    #[test]
    fn the_main_checkout_is_marked_and_lost_folders_are_left_out() {
        let text = "worktree /r\nHEAD aa\nbranch refs/heads/main\n\n\
                    worktree /w/one\nHEAD bb\nbranch refs/heads/fix/a\n\n\
                    worktree /w/two\nHEAD cc\ndetached\n\n\
                    worktree /w/gone\nHEAD dd\ndetached\nprunable gitdir file points to non-existent location\n";
        let found = parse_list(text);
        assert_eq!(found.len(), 3);
        assert!(found[0].main && !found[1].main);
        assert_eq!(found[1].branch.as_deref(), Some("fix/a"));
        assert_eq!(
            (found[2].path.as_str(), &found[2].branch),
            ("/w/two", &None)
        );
    }

    #[test]
    fn a_squash_merge_counts_as_merged_and_writes_nothing_to_the_repository() {
        let temp = tempfile::tempdir().unwrap();
        let script = r#"
            set -e
            export GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@t GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@t
            git init -q -b main origin && cd origin
            echo one > a; git add a; git commit -qm one; cd ..
            git clone -q origin clone && cd clone
            git worktree add -q -b fix ../done && git worktree add -q -b open ../open
            (cd ../done; echo two >> a; git commit -qam two; echo three >> a; git commit -qam three)
            (cd ../open; echo other > b; git add b; git commit -qm other)
            printf 'one\ntwo\nthree\n' > a; git commit -qam squash; git push -q origin HEAD:refs/heads/x
            git update-ref refs/remotes/origin/main HEAD; git remote set-head origin main
        "#;
        let ran = Command::new("sh")
            .arg("-c")
            .arg(script)
            .current_dir(temp.path())
            .status();
        assert!(ran.unwrap().success());
        let objects = || {
            let text = git(&temp.path().join("clone"), None, &["count-objects", "-v"]).unwrap();
            text
        };
        let before = objects();
        let listed = list(&temp.path().join("clone"));
        assert_eq!(listed.len(), 3);
        assert_eq!(
            verdict(&inspect(&temp.path().join("done"))),
            Verdict::Merged
        );
        assert_eq!(
            verdict(&inspect(&temp.path().join("open"))),
            Verdict::HasUnsavedWork
        );
        assert_eq!(objects(), before);
    }
}
