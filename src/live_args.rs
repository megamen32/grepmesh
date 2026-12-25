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
}

/// Names of settings files, and names that begin with a dot.
const SETTINGS: &str =
    "settings:*.{json,jsonc,json5,toml,yaml,yml,env,ini,conf,cfg,properties,service,plist,xml}";
const DOT_FILES: &str = "settings:.*";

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
                flag("--type-add", DOT_FILES.into()),
                flag("--type", "settings".into()),
            ]
            .concat(),
            words(&["."]),
        ),
        Target::Tops(depth) => (flag("--max-depth", depth.to_string()).into(), words(&["."])),
        // A changed file may be gone by now.
        Target::Files(files) => (words(&["--no-messages"]), files.clone()),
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
        let files = line(2, Target::Files(vec!["/a/b.md".into()]));
        assert!(files.contains(" --no-messages ") && files.ends_with(" -f - -- /a/b.md"));
    }
}
