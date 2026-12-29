//! Runs rclone. It reads the disk, and it only ever adds files to the index folder.
use super::listing::{self, Listing};
use anyhow::{bail, ensure, Context, Result};
use std::{
    ffi::OsStr,
    fs,
    io::{BufRead, BufReader, Read},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const LOOK_AGAIN: Duration = Duration::from_millis(20);

#[derive(Clone)]
pub struct Rclone {
    program: PathBuf,
    parallel: usize,
}

/// `yadisk:` and `a/b` are `yadisk:a/b`; `yadisk:x` and `a/b` are `yadisk:x/a/b`.
pub fn place(remote: &str, path: &str) -> String {
    match remote.ends_with([':', '/']) || path.is_empty() {
        true => format!("{remote}{path}"),
        false => format!("{remote}/{path}"),
    }
}

/// The last message says why rclone gave up.
fn reason(messages: &str) -> String {
    let last = messages.lines().rfind(|line| !line.trim().is_empty());
    let last = last.unwrap_or("rclone failed without a message");
    // `2026/12/29 08:13:59 ` in front says nothing.
    let text = last.get(20..).filter(|_| last.starts_with("20"));
    text.unwrap_or(last).chars().take(300).collect()
}

fn is_missing(messages: &str) -> bool {
    messages.contains("directory not found")
}

/// Waits for the end of the process, or ends it at the deadline.
fn finish(mut child: Child, deadline: Option<Instant>) -> Result<(bool, String)> {
    let mut messages = child.stderr.take().context("rclone has no messages")?;
    let reader = thread::spawn(move || {
        let mut text = Vec::new();
        let _ = messages.read_to_end(&mut text);
        String::from_utf8_lossy(&text).into_owned()
    });
    let status = loop {
        match (child.try_wait()?, deadline) {
            (Some(status), _) => break status,
            (None, Some(deadline)) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                bail!("no time left");
            }
            (None, _) => thread::sleep(LOOK_AGAIN),
        }
    };
    let messages = reader.join().unwrap_or_default();
    Ok((status.success(), messages))
}

impl Rclone {
    pub fn new(program: &Path, parallel: usize) -> Self {
        Self {
            program: program.to_owned(),
            parallel: parallel.max(1),
        }
    }

    fn start<S: AsRef<OsStr>>(&self, output: Stdio, args: &[S]) -> Result<Child> {
        Command::new(&self.program)
            .args(["--low-level-retries", "20", "--stats", "0"])
            .args(["--transfers", &self.parallel.to_string()])
            // Listing is only waiting for answers, so it may ask for more at once.
            .args(["--checkers", &(self.parallel * 3 / 2).to_string()])
            .args(args)
            .stdin(Stdio::null())
            .stdout(output)
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("cannot start {}", self.program.display()))
    }

    fn run<S: AsRef<OsStr>>(&self, args: &[S], deadline: Option<Instant>) -> Result<()> {
        let (done, messages) = finish(self.start(Stdio::null(), args)?, deadline)?;
        ensure!(done, "{}", reason(&messages));
        Ok(())
    }

    /// Some remotes, such as a local folder, have to read every file for a checksum.
    fn has_quick_checksums(&self, remote: &str) -> bool {
        let output = Command::new(&self.program)
            .args(["backend", "features", remote])
            .stdin(Stdio::null())
            .output();
        output.is_ok_and(|output| {
            let text = String::from_utf8_lossy(&output.stdout);
            let features = serde_json::from_str::<serde_json::Value>(&text).unwrap_or_default();
            features["Features"]["SlowHash"] != true && features["Features"]["IsLocal"] != true
        })
    }

    /// Lists one folder of the disk with everything below it into what is known already.
    fn list_folder(
        &self,
        known: Listing,
        remote: &str,
        folder: &str,
        rules: &[String],
        checksums: bool,
    ) -> Result<Listing> {
        let place = place(remote, folder);
        let mut args = vec!["lsjson", "--recursive", "--files-only", "--no-mimetype"];
        if checksums {
            args.push("--hash");
        }
        args.extend(rules.iter().flat_map(|rule| ["--exclude", rule.as_str()]));
        args.extend(["--", &place]);
        let mut child = self.start(Stdio::piped(), &args)?;
        let output = child.stdout.take().context("rclone has no output")?;
        // Its messages have to be read meanwhile, or rclone would wait for us.
        let end = thread::spawn(move || finish(child, None));
        let lines = BufReader::new(output)
            .split(b'\n')
            .map_while(|line| Some(String::from_utf8_lossy(&line.ok()?).into_owned()));
        let known = known.with_lines(folder, lines);
        let (done, messages) = end.join().ok().context("rclone was lost")??;
        let unlisted = listing::unlisted(&messages, folder, !done);
        if unlisted.iter().any(|at| at == folder) {
            tracing::warn!("{place}: {}", reason(&messages));
        }
        Ok(known.with_unlisted(folder, unlisted))
    }

    /// The whole disk. A folder that fails is asked for again after each of `pauses`.
    pub fn list(&self, remote: &str, rules: &[String], pauses: &[Duration]) -> Result<Listing> {
        let checksums = self.has_quick_checksums(remote);
        // A rule from the top of the disk means another place below a folder of it.
        let floating: Vec<String> = rules
            .iter()
            .filter(|rule| !rule.starts_with('/'))
            .cloned()
            .collect();
        let mut listing = self.list_folder(Listing::default(), remote, "", rules, checksums)?;
        for pause in pauses {
            if listing.unlisted.is_empty() {
                break;
            }
            thread::sleep(*pause);
            for folder in listing.unlisted.clone() {
                let rules = if folder.is_empty() { rules } else { &floating };
                listing = self.list_folder(listing, remote, &folder, rules, checksums)?;
            }
        }
        Ok(listing)
    }

    /// Names in one folder; `None` when there is no such folder.
    pub fn names(&self, place: &str, deadline: Option<Instant>) -> Result<Option<Vec<String>>> {
        let mut child = self.start(Stdio::piped(), &["lsf", "--files-only", "--", place])?;
        let mut output = child.stdout.take().context("rclone has no output")?;
        let names = thread::spawn(move || {
            let mut text = String::new();
            output.read_to_string(&mut text).map(|_| text)
        });
        let (done, messages) = finish(child, deadline)?;
        if !done && is_missing(&messages) {
            return Ok(None);
        }
        ensure!(done, "{}", reason(&messages));
        let names = names.join().ok().context("rclone was lost")??;
        Ok(Some(names.lines().map(str::to_owned).collect()))
    }

    /// Downloads many files into a folder under their own names. Which ones arrived is seen
    /// in the folder.
    pub fn download(&self, remote: &str, names: &[&str], into: &Path) -> Result<()> {
        let list = tempfile::NamedTempFile::new_in(into.parent().unwrap_or(into))?;
        // A name with a line end cannot stand in the list; the caller sees it missing.
        let plain = names.iter().copied().filter(|name| !name.contains('\n'));
        fs::write(list.path(), Vec::from_iter(plain).join("\n"))?;
        self.run(
            &[
                OsStr::new("copy"),
                OsStr::new("--no-traverse"),
                OsStr::new("--files-from-raw"),
                list.path().as_os_str(),
                OsStr::new("--"),
                OsStr::new(remote),
                into.as_os_str(),
            ],
            None,
        )
    }

    pub fn download_one(&self, place: &str, to: &Path, deadline: Option<Instant>) -> Result<()> {
        let args = ["copyto", "--"].map(OsStr::new);
        self.run(
            &[args[0], args[1], OsStr::new(place), to.as_os_str()],
            deadline,
        )
    }

    /// Adds a folder of files. What is there already stays as it is.
    pub fn upload(&self, from: &Path, place: &str) -> Result<()> {
        let args = ["copy", "--ignore-existing", "--"].map(OsStr::new);
        self.run(
            &[
                args[0],
                args[1],
                args[2],
                from.as_os_str(),
                OsStr::new(place),
            ],
            None,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn places_are_joined_like_rclone_reads_them() {
        for (remote, path, expected) in [
            ("box:", "a/b", "box:a/b"),
            ("box:x", "a/b", "box:x/a/b"),
            ("box:x/", "a", "box:x/a"),
            ("box:x", "", "box:x"),
        ] {
            assert_eq!(place(remote, path), expected);
        }
    }

    #[test]
    fn the_last_message_is_the_reason() {
        let messages = "2026/12/29 08:13:59 ERROR : a\n2026/12/29 08:14:00 Failed to copy: б\n\n";
        assert_eq!(reason(messages), "Failed to copy: б");
        assert_eq!(reason("command not known"), "command not known");
        assert_eq!(reason(""), "rclone failed without a message");
    }
}
