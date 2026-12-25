//! The ripgrep command line of a live scan.

use crate::backend::SearchMode;

pub(crate) fn live_args(
    mode: &SearchMode,
    path_globs: &[String],
    exclude_globs: &[String],
    max_depth: Option<usize>,
    threads: usize,
    max_file_bytes: u64,
) -> Vec<String> {
    let pattern: &[&str] = match mode {
        SearchMode::Ranked | SearchMode::Literal => &["-F"],
        SearchMode::CaseInsensitiveLiteral => &["-F", "-i"],
        SearchMode::Regex => &[],
    };
    let flag = |name: &str, value: String| [name.to_owned(), value];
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
    .chain(
        max_depth
            .into_iter()
            .flat_map(|depth| flag("--max-depth", depth.to_string())),
    )
    .chain(flag("--max-filesize", max_file_bytes.to_string()))
    // The typed text may be a password; arguments are visible to every local user.
    .chain(["-f", "-", "--", "."].map(str::to_owned))
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_configured_number_of_threads_walks_the_disk() {
        let line = |threads, depth| {
            live_args(
                &SearchMode::CaseInsensitiveLiteral,
                &["*.md".into()],
                &["**/x/**".into()],
                depth,
                threads,
                9,
            )
            .join(" ")
        };
        assert!(
            line(16, None).ends_with(
                " -F -i --threads 16 --glob *.md --glob !**/x/** --max-filesize 9 -f - -- ."
            ),
            "{}",
            line(16, None)
        );
        assert!(line(2, Some(3)).contains(" --max-depth 3 "));
    }
}
