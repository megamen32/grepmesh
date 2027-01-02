//! Provisional startup marks use the ordinary budget and never claim complete
//! coverage. The full ranked inventory and durable startup audit still decide
//! the final set and completeness.
use super::*;

fn may_attach(watched: usize, budget: usize, saturated: bool, known: bool) -> bool {
    !saturated && !known && watched < budget
}

pub(super) fn publish_partial(state: &RwLock<IndexSnapshot>, budget: usize, watched: usize) {
    if let Ok(mut snapshot) = state.write() {
        let status = &mut snapshot.maintenance;
        status.watch_budget = Some(budget);
        status.watched_folders = Some(watched);
        status.record_watch_coverage("partial");
    }
}

pub(super) struct Progress<'a> {
    pub(super) watcher: &'a mut RecommendedWatcher,
    pub(super) active: &'a mut Active,
    pub(super) budget: &'a mut usize,
    pub(super) saturated: &'a mut bool,
    pub(super) next_sample: &'a mut Instant,
    pub(super) limit: usize,
    pub(super) percent: u8,
    pub(super) state: &'a RwLock<IndexSnapshot>,
    pub(super) io: &'a BackgroundIo,
    pub(super) lost: bool,
}

impl Progress<'_> {
    fn sample(&mut self) {
        if self.lost || Instant::now() < *self.next_sample {
            return;
        }
        // A slow inventory still honours the periodically observed allowance.
        // Do not grow past the inventory's original rank capacity.
        *self.budget = observed_allowance(self.percent)
            .unwrap_or(0)
            .min(self.limit);
        *self.next_sample = Instant::now() + SAMPLE_INTERVAL;
        *self.saturated = false;
        for path in drop_lowest(self.active, *self.budget) {
            if !remove(self.watcher, self.active, &path) {
                self.lost = true;
                break;
            }
        }
        publish_partial(self.state, *self.budget, self.active.len());
    }

    pub(super) fn attach(&mut self, path: &Path, rank: Priority, id: Identity) {
        self.sample();
        if self.lost
            || !may_attach(
                self.active.len(),
                *self.budget,
                *self.saturated,
                self.active.contains_key(path),
            )
        {
            return;
        }
        // The same shared budget and PSI gate used by ordinary attachments.
        self.io.metadata();
        // The budget wait may cross a census deadline.
        self.sample();
        if self.lost
            || !may_attach(
                self.active.len(),
                *self.budget,
                *self.saturated,
                self.active.contains_key(path),
            )
        {
            return;
        }
        let before = self.active.len();
        *self.saturated = !register(self.watcher, self.active, path.to_owned(), (rank, id));
        if self.active.len() != before && (before == 0 || self.active.len() % 256 == 0) {
            publish_partial(self.state, *self.budget, self.active.len());
        }
    }

    pub(super) fn roots(
        &mut self,
        roots: &BTreeSet<PathBuf>,
        excludes: &GlobSet,
        source: Option<&SourcePolicy>,
    ) {
        for root in roots {
            self.sample();
            if self.lost || self.active.len() >= *self.budget || *self.saturated {
                break;
            }
            self.io.metadata();
            if let Ok(meta) = fs::symlink_metadata(root) {
                if meta.is_dir()
                    && !meta.file_type().is_symlink()
                    && !super::super::excluded(root, root, excludes)
                    && should_visit(root, root, roots, source)
                {
                    let (rank, id) = entry(root, root, &meta);
                    self.attach(root, rank, id);
                }
            }
        }
        publish_partial(self.state, *self.budget, self.active.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provisional_admission_never_exceeds_sampled_allowance() {
        for (active, budget, saturated, known, expected) in [
            (0, 0, false, false, false),
            (0, 2, false, false, true),
            (1, 2, false, false, true),
            (2, 2, false, false, false),
            (3, 1, false, false, false),
            (0, 2, true, false, false),
            (0, 2, false, true, false),
        ] {
            assert_eq!(may_attach(active, budget, saturated, known), expected);
        }
    }

    #[test]
    fn roots_attach_nonrecursively_before_the_inventory() {
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().canonicalize().unwrap().join("root");
        fs::create_dir_all(root.join("child")).unwrap();
        let roots = BTreeSet::from([root.clone()]);
        let state = RwLock::new(IndexSnapshot::default());
        let io = BackgroundIo::new(
            std::num::NonZeroU32::new(1_000_000_000).unwrap(),
            fixture.path().join("no-pressure-file"),
        );
        let mut watcher =
            notify::recommended_watcher(|_: notify::Result<notify::Event>| {}).unwrap();
        let mut active = Active::new();
        let mut budget = allowance(6, 2, 50);
        let mut saturated = false;
        let mut next_sample = Instant::now() + SAMPLE_INTERVAL;
        let mut progress = Progress {
            watcher: &mut watcher,
            active: &mut active,
            budget: &mut budget,
            saturated: &mut saturated,
            next_sample: &mut next_sample,
            limit: 2,
            percent: 50,
            state: &state,
            io: &io,
            lost: false,
        };
        progress.roots(&roots, &GlobSet::default(), None);
        assert!(!progress.lost);
        assert_eq!(active.len(), 1);
        assert!(active.contains_key(&root));
        assert!(!active.contains_key(&root.join("child")));
        assert_eq!(
            state.read().unwrap().maintenance.watch_coverage.as_deref(),
            Some("partial")
        );
    }

    #[test]
    fn early_counts_never_claim_complete_coverage() {
        let state = RwLock::new(IndexSnapshot::default());
        publish_partial(&state, 2, 2);
        let status = state.read().unwrap().maintenance.clone();
        assert_eq!(
            (status.watch_budget, status.watched_folders),
            (Some(2), Some(2))
        );
        assert_eq!(status.watch_coverage.as_deref(), Some("partial"));
        assert_eq!(status.scanned_folders, None);
    }
}
