//! `grepmesh-mcp --cloud-contents-update`: brings the index of every cloud disk up to date.
//!
//! What to do is decided in `plan`; here it is only done: list, download, take the text, upload.
//! Everything uploaded has a new name, and the catalog goes last, so a search always sees a
//! whole index and a run that was cut off is simply continued by the next one.
use super::{
    answer::NOT_TEXT,
    catalog::{Catalog, Head, Pack, Row, State},
    grams,
    pack::{self, Part, PACK_BYTES},
    plan::{self, Fetch},
    rclone::place,
    scope,
    store::{Store, CATALOGS, FILTERS, PACKS},
    CloudContentsConfig, CloudDisk,
};
use crate::{config::AppConfig, disk_usage::pace, ocr::OcrEngine};
use anyhow::{bail, ensure, Context, Result};
use serde::Serialize;
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    path::{Component, Path},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc, Arc,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tempfile::TempDir;

/// One batch of downloads on this machine's disk.
const BATCH_FILES: usize = 1_000;
const BATCH_BYTES: u64 = 256 << 20;
/// Packs with less text than this are joined when there are many of them.
const SMALL_PACK: u64 = 4 << 20;
const MANY_SMALL: usize = 16;
/// A long first run becomes searchable step by step, and loses about this much when cut off.
const PUBLISH_EVERY: Duration = Duration::from_secs(30 * 60);
/// New index files wait on this machine for that; its scratch folder may be in memory.
const MOST_STAGED: u64 = 64 << 20;
/// Readers that never end each hold a thread and a document.
const MOST_STUCK: usize = 8;
/// Clouds that answer "too many requests" need a moment.
const LIST_AGAIN: [Duration; 3] = [
    Duration::from_secs(5),
    Duration::from_secs(30),
    Duration::from_secs(120),
];
/// A pressure that no host reaches.
const NEVER_GIVE_UP: u32 = u32::MAX;
/// One broken document may keep its reader busy for ever.
const READING: Duration = Duration::from_secs(180);

#[derive(Debug, Default, Serialize)]
pub struct Report {
    pub disk: String,
    pub files: usize,
    pub new_contents: usize,
    pub downloaded_files: usize,
    pub downloaded_bytes: u64,
    /// Read again from the index to join small packs.
    pub index_read_bytes: u64,
    pub uploaded_bytes: u64,
    pub packs: usize,
    pub index_bytes: u64,
    pub text_bytes: u64,
    pub could_not_be_read: BTreeMap<String, String>,
    pub still_waiting: usize,
    pub unlisted: Vec<String>,
    pub not_searched: BTreeMap<String, u64>,
    pub listing_seconds: u64,
    /// Stood still because the disks of this host were busy.
    pub waited_seconds: u64,
    pub seconds: u64,
}

pub fn run(app: &AppConfig) -> Result<()> {
    let config = &app.cloud_contents;
    ensure!(!config.disks.is_empty(), "cloud_contents.disks is empty");
    fs::create_dir_all(&config.cache_dir)?;
    let lock = fs::File::create(config.cache_dir.join("update.lock"))?;
    ensure!(lock.try_lock().is_ok(), "another update is running");
    remove_leftovers(&config.cache_dir);
    let reader = Reader::new(app);
    // One disk that fails must not cost the others their update.
    let failed: Vec<String> = config
        .disks
        .iter()
        .filter_map(|disk| match update(config, disk, &reader) {
            Ok(report) => {
                println!("{}", serde_json::to_string(&report).unwrap_or_default());
                None
            }
            Err(error) => Some(format!("{}: {error:#}", disk.root())),
        })
        .collect();
    if !failed.is_empty() {
        bail!(failed.join("; "));
    }
    Ok(())
}

/// Scratch folders of a run that was killed. The lock says that nobody uses them.
fn remove_leftovers(cache: &Path) {
    for entry in fs::read_dir(cache).into_iter().flatten().flatten() {
        if entry.file_name().to_string_lossy().starts_with("update-") {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
}

fn scratch(config: &CloudContentsConfig) -> Result<TempDir> {
    Ok(tempfile::Builder::new()
        .prefix("update-")
        .tempdir_in(&config.cache_dir)?)
}

fn update(config: &CloudContentsConfig, disk: &CloudDisk, reader: &Reader) -> Result<Report> {
    let started = Instant::now();
    let store = Store::new(config, &disk.index);
    let old = store.newest(None)?.unwrap_or_default();
    ensure!(
        old.head.number == 0 || old.head.root == disk.root(),
        "{} already holds the index of {}; choose another folder",
        disk.index,
        old.head.root
    );
    let excludes = scope::excludes(&disk.remote, &disk.index, &disk.exclude_globs);
    let rules: Vec<String> = excludes
        .iter()
        .filter_map(|g| scope::folder_rule(g))
        .collect();
    let listed = now();
    let listing = store.rclone.list(&disk.remote, &rules, &LIST_AGAIN)?;
    let nothing = listing.files.is_empty() && listing.unlisted.iter().any(String::is_empty);
    ensure!(!nothing, "the cloud did not list {}", disk.root());
    let listing_seconds = started.elapsed().as_secs();
    let exclude = scope::globs(excludes.iter().map(String::as_str))?;
    let plan = plan::plan(
        &old,
        &listing,
        &exclude,
        config.max_file_mib << 20,
        &disk.folder(),
    );
    let mut run = Run {
        config,
        disk,
        store,
        reader,
        known: old.packs.iter().flat_map(|p| p.docs.clone()).collect(),
        catalog: Catalog {
            head: Head {
                root: disk.root(),
                number: old.head.number,
                listed,
                unlisted: listing.unlisted,
                unreadable: listing.unreadable,
                left: plan.left,
                ..Head::default()
            },
            packs: old.packs.clone(),
            rows: plan.rows,
        },
        writer: Writer::new(config)?,
        report: Report {
            disk: disk.root(),
            listing_seconds,
            new_contents: plan.fetch.len(),
            ..Report::default()
        },
    };
    let same = plan.fetch.is_empty()
        && run.catalog.rows == old.rows
        && run.catalog.head.unlisted == old.head.unlisted
        && run.catalog.head.unreadable == old.head.unreadable
        && run.catalog.head.left == old.head.left;
    if !same || old.head.number == 0 {
        run.join_small_packs()?;
        run.fetch_all(plan.fetch)?;
        run.publish()?;
    }
    Ok(run.finished(started))
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs() as i64)
}

struct Run<'a> {
    config: &'a CloudContentsConfig,
    disk: &'a CloudDisk,
    store: Store,
    reader: &'a Reader,
    /// Contents that lie in some pack.
    known: HashSet<String>,
    catalog: Catalog,
    writer: Writer,
    report: Report,
}

impl Run<'_> {
    fn join_small_packs(&mut self) -> Result<()> {
        let join = plan::packs_to_join(&self.catalog.packs, SMALL_PACK, MANY_SMALL);
        let live: HashSet<String> = plan::live(&self.catalog.rows)
            .into_iter()
            .map(str::to_owned)
            .collect();
        for id in join {
            let read = self.store.read(PACKS, &format!("{id}.zst"), None);
            let parts = match read.and_then(|bytes| Ok((bytes.len(), pack::decode(&bytes)?))) {
                Ok((bytes, parts)) => {
                    self.report.index_read_bytes += bytes as u64;
                    parts
                }
                Err(error) => {
                    tracing::warn!("pack {id} stays as it is: {error:#}");
                    continue;
                }
            };
            let packs = std::mem::take(&mut self.catalog.packs);
            let (joined, others): (Vec<Pack>, _) = packs.into_iter().partition(|p| p.id == id);
            self.catalog.packs = others;
            let listed: HashSet<String> = joined.into_iter().flat_map(|p| p.docs).collect();
            for part in parts.into_iter().filter(|part| listed.contains(&part.doc)) {
                if live.contains(&part.doc) {
                    self.writer.add(part)?;
                } else {
                    // Should it come back, it has to be stored again.
                    self.known.remove(&part.doc);
                }
            }
        }
        Ok(())
    }

    fn fetch_all(&mut self, fetch: Vec<Fetch>) -> Result<()> {
        let mut published = Instant::now();
        for batch in plan::batches(fetch, BATCH_FILES, BATCH_BYTES) {
            self.wait_for_the_disks();
            let arrived = self.fetch_batch(&batch)?;
            if arrived == 0 && batch.len() > 1 {
                tracing::warn!("nothing arrives any more; the rest waits for the next update");
                break;
            }
            if self.reader.stuck.load(Ordering::Relaxed) >= MOST_STUCK {
                tracing::warn!("too many documents never end; the rest waits for the next update");
                break;
            }
            if published.elapsed() >= PUBLISH_EVERY || self.writer.stored() >= MOST_STAGED {
                self.publish()?;
                published = Instant::now();
            }
        }
        Ok(())
    }

    fn wait_for_the_disks(&mut self) {
        let started = Instant::now();
        let file = &self.config.pressure_file;
        pace::wait_for_turn(file, self.config.pause_io_pressure, NEVER_GIVE_UP);
        self.report.waited_seconds += started.elapsed().as_secs();
    }

    /// How many files arrived.
    fn fetch_batch(&mut self, batch: &[Fetch]) -> Result<usize> {
        let scratch = scratch(self.config)?;
        let folder = scratch.path().join("files");
        fs::create_dir(&folder)?;
        let names: Vec<&str> = batch.iter().map(|fetch| fetch.path.as_str()).collect();
        let remote = &self.disk.remote;
        let done = self.store.rclone.download(remote, &names, &folder);
        if let Err(error) = &done {
            tracing::warn!("some files did not arrive: {error:#}");
        }
        let own_name = |fetch: &Fetch| {
            let file = is_plain(&fetch.path).then(|| folder.join(&fetch.path));
            file.filter(|file| file.is_file())
        };
        let missing = batch.iter().filter(|fetch| own_name(fetch).is_none());
        // Strange names and a few losses are worth another try one by one. Many losses mean
        // that the cloud is in trouble.
        let try_again = done.is_ok() || missing.count() <= (batch.len() / 2).max(3);
        let mut arrived = 0;
        for fetch in batch {
            let own = own_name(fetch);
            let mut file = own.clone().unwrap_or_default();
            if own.is_none() {
                if !try_again {
                    continue;
                }
                // A short name also helps when the own one is too long for this disk.
                let name = Path::new(&fetch.path);
                file = scratch.path().join("one");
                file.set_extension(name.extension().unwrap_or_default());
                let from = place(remote, &fetch.path);
                if let Err(error) = self.store.rclone.download_one(&from, &file, None) {
                    tracing::warn!("{}: {error:#}", fetch.path);
                }
            }
            // A file of another size changed since the listing: the next update sees it.
            let size = file.metadata().map(|meta| meta.len()).ok();
            if size == Some(fetch.size) {
                arrived += 1;
                self.report.downloaded_files += 1;
                self.report.downloaded_bytes += fetch.size;
                let state = self.take_in(&file)?;
                for row in &fetch.rows {
                    self.catalog.rows[*row].state = state.clone();
                }
            }
            let _ = fs::remove_file(&file);
        }
        Ok(arrived)
    }

    fn take_in(&mut self, file: &Path) -> Result<State> {
        let id = pack::id(&fs::read(file)?);
        if self.known.contains(&id) {
            return Ok(State::Text(id));
        }
        let text = match self.reader.text(file) {
            Ok(text) => text,
            Err(why) if passes(&why) => return Ok(State::Waiting),
            Err(why) => return Ok(State::Unread { why }),
        };
        for (first_line, part) in pack::cut(&text, PACK_BYTES) {
            self.writer.add(Part {
                doc: id.clone(),
                first_line,
                text: part.to_owned(),
            })?;
        }
        self.known.insert(id.clone());
        Ok(State::Text(id))
    }

    /// Packs and filters first, then the catalog that names them.
    fn publish(&mut self) -> Result<()> {
        let staged = self.writer.stage()?;
        let live = plan::live(&self.catalog.rows);
        let packs = std::mem::take(&mut self.catalog.packs);
        let packs = packs.into_iter().chain(staged).collect();
        self.catalog.packs = plan::packs_in_use(packs, &live);
        let docs = self.catalog.packs.iter().flat_map(|pack| &pack.docs);
        self.known = docs.cloned().collect();
        self.catalog.head.number += 1;
        self.report.uploaded_bytes += self.writer.upload(&self.store, "")?;
        let name = Catalog::file_name(self.catalog.head.number);
        let bytes = self.catalog.encode()?;
        self.writer.write(CATALOGS, &name, &bytes)?;
        self.report.uploaded_bytes += self.writer.upload(&self.store, CATALOGS)?;
        self.writer = Writer::new(self.config)?;
        Ok(())
    }

    fn finished(self, started: Instant) -> Report {
        let Catalog { head, packs, rows } = self.catalog;
        let waiting = |row: &&Row| row.state == State::Waiting;
        Report {
            could_not_be_read: unread(&rows),
            files: rows.len(),
            packs: packs.len(),
            index_bytes: packs.iter().map(|pack| pack.stored).sum(),
            text_bytes: packs.iter().map(|pack| pack.raw).sum(),
            still_waiting: rows.iter().filter(waiting).count(),
            unlisted: head.unlisted,
            not_searched: head.left,
            seconds: started.elapsed().as_secs(),
            ..self.report
        }
    }
}

/// Files that should have a text, and why there is none. Data without a text is no surprise.
fn unread(rows: &[Row]) -> BTreeMap<String, String> {
    rows.iter()
        .filter_map(|row| match &row.state {
            State::Unread { why } if why != NOT_TEXT => Some((row.path.clone(), why.clone())),
            _ => None,
        })
        .collect()
}

/// A name that stays inside the folder it is joined to.
fn is_plain(path: &str) -> bool {
    let inside = |part| matches!(part, Component::Normal(_));
    !path.is_empty() && Path::new(path).components().all(inside)
}

/// Collects parts into packs in a scratch folder that looks like the index folder.
struct Writer {
    stage: TempDir,
    parts: Vec<Part>,
    bytes: usize,
    packs: Vec<Pack>,
    filters: Vec<u8>,
}

impl Writer {
    fn new(config: &CloudContentsConfig) -> Result<Self> {
        Ok(Self {
            stage: scratch(config)?,
            parts: Vec::new(),
            bytes: 0,
            packs: Vec::new(),
            filters: Vec::new(),
        })
    }

    fn stored(&self) -> u64 {
        self.packs.iter().map(|pack| pack.stored).sum()
    }

    fn write(&self, folder: &str, name: &str, bytes: &[u8]) -> Result<()> {
        let folder = self.stage.path().join(folder);
        fs::create_dir_all(&folder)?;
        fs::write(folder.join(name), bytes).context("no room for the new index files")
    }

    fn add(&mut self, part: Part) -> Result<()> {
        if self.bytes > 0 && self.bytes + part.text.len() > PACK_BYTES {
            self.close_pack()?;
        }
        self.bytes += part.text.len();
        self.parts.push(part);
        Ok(())
    }

    fn close_pack(&mut self) -> Result<()> {
        if self.parts.is_empty() {
            return Ok(());
        }
        let parts = std::mem::take(&mut self.parts);
        let packed = pack::encode(&parts)?;
        let filter = grams::build(parts.iter().map(|part| part.text.as_str()));
        let id = pack::id(&packed);
        self.write(PACKS, &format!("{id}.zst"), &packed)?;
        let mut docs: Vec<String> = parts.into_iter().map(|part| part.doc).collect();
        docs.dedup();
        self.packs.push(Pack {
            id,
            raw: std::mem::take(&mut self.bytes) as u64,
            stored: packed.len() as u64,
            // The file gets its name when all filters are known.
            filter: (String::new(), self.filters.len(), filter.len()),
            docs,
        });
        self.filters.extend(filter);
        Ok(())
    }

    fn stage(&mut self) -> Result<Vec<Pack>> {
        self.close_pack()?;
        let file = format!("{}.bits", pack::id(&self.filters));
        let packs = std::mem::take(&mut self.packs);
        if !packs.is_empty() {
            self.write(FILTERS, &file, &self.filters)?;
        }
        Ok(packs
            .into_iter()
            .map(|pack| Pack {
                filter: (file.clone(), pack.filter.1, pack.filter.2),
                ..pack
            })
            .collect())
    }

    /// Sends one folder of the stage, or all of it, and says how many bytes that was.
    fn upload(&self, store: &Store, folder: &str) -> Result<u64> {
        let from = self.stage.path().join(folder);
        let folders = [CATALOGS, FILTERS, PACKS].map(|kind| self.stage.path().join(kind));
        let bytes = folders
            .iter()
            .filter(|kind| kind.starts_with(&from))
            .flat_map(|kind| fs::read_dir(kind).into_iter().flatten().flatten())
            .filter_map(|file| Some(file.metadata().ok()?.len()))
            .sum();
        if bytes > 0 {
            store.rclone.upload(&from, &store.place(folder))?;
        }
        Ok(bytes)
    }
}

/// Takes the text out of a downloaded file the way the index of a machine does.
struct Reader {
    app: Arc<AppConfig>,
    ocr: Arc<Option<OcrEngine>>,
    stuck: AtomicUsize,
}

impl Reader {
    fn new(app: &AppConfig) -> Self {
        let mut app = app.clone();
        app.limits.max_file_bytes = app.cloud_contents.max_file_mib << 20;
        let ocr = app
            .cloud_contents
            .ocr
            .then(|| crate::cloud_export::ocr_engine(&app));
        Self {
            app: Arc::new(app),
            ocr: Arc::new(ocr.flatten()),
            stuck: AtomicUsize::new(0),
        }
    }

    /// The text, or why there is none. The reader works on its own thread: a document that
    /// breaks it or never ends costs only itself.
    fn text(&self, file: &Path) -> Result<String, String> {
        let (app, ocr, file) = (self.app.clone(), self.ocr.clone(), file.to_owned());
        let (sender, receiver) = mpsc::sync_channel(1);
        thread::spawn(move || {
            let text = fs::metadata(&file)
                .context("the file is gone")
                .and_then(|meta| {
                    crate::cloud_export::extract(&app, ocr.as_ref().as_ref(), None, &file, &meta)
                });
            let _ = sender.send(text);
        });
        match receiver.recv_timeout(READING) {
            Ok(Ok(Some(text))) => Ok(text),
            Ok(Ok(None)) => Err(NOT_TEXT.to_owned()),
            Ok(Err(error)) => Err(short_reason(&error)),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                self.stuck.fetch_add(1, Ordering::Relaxed);
                Err("reading it takes too long".to_owned())
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => Err("it breaks the reader".to_owned()),
        }
    }
}

/// No free OCR worker says nothing about the document: the next update asks again.
fn passes(why: &str) -> bool {
    why.starts_with("mesh OCR deferred")
}

/// The innermost error only: the outer ones name the scratch file.
fn short_reason(error: &anyhow::Error) -> String {
    let reason = error.root_cause().to_string();
    let line = reason.lines().next().unwrap_or_default();
    line.chars().take(120).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_from_a_cloud_never_leaves_the_scratch_folder() {
        for (path, expected) in [
            ("a/b c.txt", true),
            ("..a/b", true),
            ("../a", false),
            ("a/../../b", false),
            ("/etc/passwd", false),
            ("", false),
        ] {
            assert_eq!(is_plain(path), expected, "{path}");
        }
    }

    #[test]
    fn only_a_missing_ocr_worker_is_asked_again() {
        assert!(passes("mesh OCR deferred: no available OCR worker"));
        assert!(!passes("bad zip"));
    }

    #[test]
    fn a_report_names_broken_documents_but_not_plain_data() {
        let row = |path: &str, state| Row {
            path: path.into(),
            size: 1,
            changed: 1,
            hash: None,
            state,
        };
        let without_text = |why: &str| State::Unread { why: why.into() };
        let rows = [
            row("a.docx", without_text("bad zip")),
            row("b", without_text(NOT_TEXT)),
            row("c", State::Waiting),
        ];
        let expected = BTreeMap::from([("a.docx".to_owned(), "bad zip".to_owned())]);
        assert_eq!(unread(&rows), expected);
    }

    #[test]
    fn a_reason_is_short_and_names_no_scratch_file() {
        let error = anyhow::anyhow!("bad zip\nmore").context("extract /tmp/update-1/one.docx");
        assert_eq!(short_reason(&error), "bad zip");
    }
}
