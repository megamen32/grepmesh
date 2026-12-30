//! Which files of a cloud disk a question is about.
use super::listing::is_inside;
use crate::disk_usage::cloud;
use anyhow::Result;
use globset::{Glob, GlobSet, GlobSetBuilder};

pub fn globs<'a>(patterns: impl IntoIterator<Item = &'a str>) -> Result<GlobSet> {
    let mut set = GlobSetBuilder::new();
    for pattern in patterns {
        set.add(Glob::new(pattern)?);
    }
    Ok(set.build()?)
}

/// Folders that are left out on every machine, except for rules that make no sense in a
/// cloud: `dev` or `run` is an ordinary folder there, nobody else searches the logs, and
/// `.tmp` in a copy of a machine holds work that was kept on purpose.
fn usual_excludes() -> Vec<String> {
    const ONLY_ON_MACHINES: &[&str] = &[
        "proc", "sys", "dev", "run", "logs", "log", ".tmp", "tmp", "temp",
    ];
    let meant = |glob: &String| {
        let name = glob.trim_start_matches("**/").trim_end_matches("/**");
        !ONLY_ON_MACHINES.contains(&name) && name != "*.log"
    };
    let secrets = crate::config::SECRET_EXCLUDE_GLOBS;
    crate::config::default_exclude_globs()
        .into_iter()
        .filter(|glob| meant(glob) && !secrets.contains(&glob.as_str()))
        .collect()
}

/// Everything an update leaves out. The index itself may lie on the disk that it describes.
pub fn excludes(remote: &str, index: &str, own: &[String]) -> Vec<String> {
    let (disk, index) = (cloud::root(remote), cloud::root(index));
    let index = (index != disk).then(|| below(&index, &disk)).flatten();
    let escaped = |path: &str| globset::escape(path);
    usual_excludes()
        .into_iter()
        .chain(
            own.iter()
                .map(|glob| glob.trim_start_matches('/').to_owned()),
        )
        .chain(index.map(|path| format!("{}/**", escaped(path))))
        .collect()
}

/// `**/node_modules/**` as a rule for rclone, which then does not even list the folder.
pub fn folder_rule(glob: &str) -> Option<String> {
    let folder = glob.strip_suffix("/**")?;
    let (start, name) = match folder.strip_prefix("**/") {
        Some(name) => ("", name),
        None => ("/", folder),
    };
    let plain = !name.is_empty() && !name.contains(['*', '?', '[', ']', '{', '}', '\\']);
    plain.then(|| format!("{start}{name}/**"))
}

/// The path of `place` below `disk`, both in the form `name:/folder`.
fn below<'a>(place: &'a str, disk: &str) -> Option<&'a str> {
    let rest = place.strip_prefix(disk)?;
    match rest.strip_prefix('/') {
        Some(rest) => Some(rest),
        None => rest.is_empty().then_some(rest),
    }
}

/// The folder in front of the first wildcard of a glob, if there is one.
fn named_folder(glob: &str) -> Option<String> {
    let wild = glob.find(['*', '?', '[', '{', '\\']).unwrap_or(glob.len());
    let (folder, _) = glob[..wild].rsplit_once('/')?;
    let folder = folder.trim_matches('/');
    (!folder.is_empty()).then(|| folder.to_owned())
}

/// Folders and globs of one question, relative to one disk.
pub struct Scope {
    folders: Vec<String>,
    /// Folders that the wanted globs name: `docs` in `docs/**`.
    named: Vec<String>,
    wanted: Option<GlobSet>,
    rejected: GlobSet,
}

/// `name:folder/` and `name:/folder` are the same place.
pub fn is_cloud_place(root: &str, host: &str) -> bool {
    root.split_once(':').is_some_and(|(name, _)| name == host)
}

impl Scope {
    /// `None`: the question is about other places only.
    pub fn new(disk: &str, roots: &[String], path_globs: &[String]) -> Result<Option<Self>> {
        let folders: Vec<String> = roots
            .iter()
            .filter(|root| root.contains(':'))
            .map(|root| cloud::root(root))
            .filter_map(|root| match below(&root, disk) {
                Some(folder) => Some(folder.to_owned()),
                // A folder above the disk holds all of it.
                None => below(disk, &root).map(|_| String::new()),
            })
            .collect();
        if folders.is_empty() && !roots.is_empty() {
            return Ok(None);
        }
        let (rejected, wanted): (Vec<&str>, Vec<&str>) = path_globs
            .iter()
            .map(String::as_str)
            .partition(|glob| glob.starts_with('!'));
        Ok(Some(Self {
            folders,
            named: wanted
                .iter()
                .filter_map(|glob| named_folder(glob))
                .collect(),
            wanted: (!wanted.is_empty()).then(|| globs(wanted)).transpose()?,
            rejected: globs(rejected.into_iter().map(|glob| &glob[1..]))?,
        }))
    }

    pub fn is_everything(&self) -> bool {
        let whole = |folder: &String| folder.is_empty();
        self.folders.is_empty() || self.folders.iter().any(whole)
    }

    pub fn holds(&self, path: &str) -> bool {
        let name = path.rsplit('/').next().unwrap_or(path);
        let matches = |globs: &GlobSet| globs.is_match(path) || globs.is_match(name);
        (self.is_everything() || self.folders.iter().any(|at| is_inside(path, at)))
            && self.wanted.as_ref().is_none_or(matches)
            && !matches(&self.rejected)
    }

    /// Places of the question that an update leaves out: nothing can be found there.
    pub fn left_out(&self, excludes: &[String]) -> Result<Vec<String>> {
        let excludes = globs(excludes.iter().map(String::as_str))?;
        // `target/**` holds what is in the folder, not the folder. No real file has this name.
        let inside = |at: &str| format!("{at}/\u{1}");
        let left = |at: &&String| {
            !at.is_empty() && (excludes.is_match(at) || excludes.is_match(inside(at)))
        };
        let places = self.folders.iter().chain(&self.named);
        Ok(places.filter(left).cloned().collect())
    }

    /// Whether some file of this folder could belong to the question.
    pub fn touches(&self, folder: &str) -> bool {
        self.is_everything()
            || self
                .folders
                .iter()
                .any(|at| is_inside(folder, at) || is_inside(at, folder))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(all: &[&str]) -> Vec<String> {
        all.iter().map(|one| one.to_string()).collect()
    }

    #[test]
    fn a_question_is_narrowed_by_folders_and_globs() {
        for (roots, globs, path, expected) in [
            (&[][..], &[][..], "a/b.txt", Some(true)),
            (&["box:/docs/a"], &[], "a/b.txt", Some(true)),
            (&["box:docs/a/"], &[], "ab/b.txt", Some(false)),
            (&["box:/docs/a/b.txt"], &[], "a/b.txt", Some(true)),
            (&["box:"], &[], "a/b.txt", Some(true)),
            (&["box:/other"], &[], "a/b.txt", None),
            (&["/home/me"], &[], "a/b.txt", None),
            (&["/home/me", "box:/docs"], &[], "a/b.txt", Some(true)),
            (&[], &["*.txt"], "a/b.txt", Some(true)),
            (&[], &["*.md"], "a/b.txt", Some(false)),
            (&[], &["!a/**"], "a/b.txt", Some(false)),
        ] {
            let scope = Scope::new("box:/docs", &strings(roots), &strings(globs)).unwrap();
            let holds = scope.map(|scope| scope.holds(path));
            assert_eq!(holds, expected, "{roots:?} {globs:?}");
        }
    }

    #[test]
    fn an_unlisted_folder_matters_when_it_overlaps_the_question() {
        let scope = Scope::new("box:", &strings(&["box:/a/b"]), &[])
            .unwrap()
            .unwrap();
        for (folder, expected) in [("a", true), ("a/b/c", true), ("", true), ("x", false)] {
            assert_eq!(scope.touches(folder), expected, "{folder}");
        }
    }

    #[test]
    fn packages_and_the_index_itself_are_left_out_but_logs_are_not() {
        let own = strings(&["/backups/**"]);
        let left = globs(
            excludes("box:", "box:grep/index [1]", &own)
                .iter()
                .map(String::as_str),
        )
        .unwrap();
        for (path, expected) in [
            ("a/node_modules/x.js", true),
            ("a/.git/config", true),
            ("grep/index [1]/packs/x", true),
            ("backups/x.txt", true),
            ("a/backups/x.txt", false),
            ("logs/big.log", false),
            ("dev/plan.md", false),
            ("a/.tmp/plan.md", false),
            ("a/tmp/b/notes.txt", false),
            ("temp/notes.txt", false),
            ("a/.env", false),
        ] {
            assert_eq!(left.is_match(path), expected, "{path}");
        }
        assert_eq!(
            excludes("box:a", "other:a", &[]).len(),
            usual_excludes().len()
        );
    }

    #[test]
    fn a_question_about_a_folder_that_is_left_out_is_told_so() {
        let left = excludes("box:", "box:grep", &strings(&["backups/**", "docs/x"]));
        for (roots, globs, expected) in [
            (&["box:/a/target"][..], &[][..], &["a/target"][..]),
            (&["box:/a/target/debug/x.d"], &[], &["a/target/debug/x.d"]),
            (&["box:/backups", "box:/a"], &[], &["backups"]),
            (&["box:/docs"], &[], &[]),
            (&["box:/docs/x"], &[], &["docs/x"]),
            (&["box:/a"], &[], &[]),
            (&["box:"], &["backups/**"], &["backups"]),
            (&[], &["backups/old/*.txt", "a/**"], &["backups/old"]),
            (&["box:"], &["*.txt", "!backups/**"], &[]),
            (&[], &[], &[]),
        ] {
            let scope = Scope::new("box:", &strings(roots), &strings(globs))
                .unwrap()
                .unwrap();
            assert_eq!(
                scope.left_out(&left).unwrap(),
                strings(expected),
                "{roots:?} {globs:?}"
            );
        }
    }

    #[test]
    fn only_plain_folders_become_rules_for_rclone() {
        for (glob, expected) in [
            ("**/node_modules/**", Some("node_modules/**")),
            ("backups/**", Some("/backups/**")),
            ("**/.local/go/**", Some(".local/go/**")),
            ("**/captcha-train-*/**", None),
            ("**/*.log", None),
        ] {
            assert_eq!(folder_rule(glob).as_deref(), expected, "{glob}");
        }
    }
}
