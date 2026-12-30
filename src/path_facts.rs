//! Size and dates of the files in an answer. They are extras: a disk that is slow to tell
//! them must not cost the paths themselves.

use crate::backend::SearchHit;
use std::{fs::Metadata, time::SystemTime, time::UNIX_EPOCH};
use tokio::time::{timeout_at, Instant};

/// Writes down what the disk says about the file of one hit.
pub(crate) fn note(hit: &mut SearchHit, meta: &Metadata) {
    let millis = |time: std::io::Result<SystemTime>| {
        time.ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .and_then(|duration| u64::try_from(duration.as_millis()).ok())
    };
    hit.size = meta.is_file().then_some(meta.len());
    hit.modified_ms = millis(meta.modified());
    hit.created_ms = millis(meta.created());
}

/// Asks the disk about each hit in turn until `deadline`; the hits left over keep no facts.
pub(crate) async fn add_until(
    hits: &mut [SearchHit],
    deadline: Instant,
    ask: impl Fn(&str) -> Option<Metadata> + Send + 'static,
) {
    let paths: Vec<String> = hits.iter().map(|hit| hit.path.clone()).collect();
    let (told, mut hear) = tokio::sync::mpsc::unbounded_channel();
    tokio::task::spawn_blocking(move || {
        for (index, path) in paths.iter().enumerate() {
            // Nobody listens any more: the deadline has passed.
            if told.send((index, ask(path))).is_err() {
                return;
            }
        }
    });
    while let Ok(Some((index, meta))) = timeout_at(deadline, hear.recv()).await {
        if let Some(meta) = meta {
            note(&mut hits[index], &meta);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn a_disk_slow_to_tell_sizes_does_not_keep_back_the_paths() {
        let folder = tempfile::tempdir().unwrap();
        let hit = |name: &str| {
            let path = folder.path().join(name);
            std::fs::write(&path, "four").unwrap();
            SearchHit {
                path: path.display().to_string(),
                ..Default::default()
            }
        };
        let mut hits = [hit("quick"), hit("slow"), hit("after")];
        let started = Instant::now();
        add_until(&mut hits, started + Duration::from_millis(200), |path| {
            if path.ends_with("slow") {
                std::thread::sleep(Duration::from_millis(1_500));
            }
            std::fs::metadata(path).ok()
        })
        .await;
        assert!(started.elapsed() < Duration::from_millis(1_000));
        let sizes: Vec<_> = hits.iter().map(|hit| hit.size).collect();
        assert_eq!(sizes, [Some(4), None, None]);
    }
}
