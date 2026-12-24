use crate::config::OcrConfig;
use anyhow::{anyhow, Result};
use std::path::Path;

/// Lightweight build used on hosts where the local index and OCR are disabled.
pub struct OcrEngine;
pub(crate) struct RetryPathLease;

impl OcrEngine {
    pub(crate) fn skip_recognition_for_version(
        &self,
        _path: &Path,
        _size: u64,
        _mtime_ns: u128,
    ) -> Result<bool> {
        Ok(false)
    }
    pub(crate) fn queued_count(&self) -> usize {
        0
    }
    pub(crate) fn is_in_flight(&self, _path: &Path) -> bool {
        false
    }
    pub(crate) fn claim_retry(self: &std::sync::Arc<Self>, _path: &Path) -> Option<RetryPathLease> {
        None
    }
    pub(crate) fn prepare_accelerator_environment(&self) -> Result<()> {
        Err(anyhow!("OCR support is disabled in this build"))
    }
    pub(crate) fn attach_pending_store(
        &self,
        _store: crate::index::PersistentIndex,
    ) -> std::result::Result<(), String> {
        Ok(())
    }
    pub(crate) fn register_retry_worker(&self, _wake: std::sync::mpsc::SyncSender<()>) {}
    pub(crate) fn retry_poll_interval(&self) -> std::time::Duration {
        std::time::Duration::from_secs(30)
    }
    pub(crate) fn defer_path(&self, _path: &Path) -> Result<()> {
        Ok(())
    }
    pub(crate) fn is_deferred(&self, _path: &Path) -> bool {
        false
    }
    pub(crate) fn forget_deferred(&self, _path: &Path) {}
    pub(crate) fn is_mesh(&self) -> bool {
        false
    }
    pub(crate) fn deferred_count(&self) -> usize {
        0
    }
    pub(crate) fn take_retry_paths(&self, _max: usize) -> Vec<std::path::PathBuf> {
        Vec::new()
    }
    pub(crate) fn take_retry_paths_excluding(
        &self,
        _max: usize,
        _in_flight: &std::collections::BTreeSet<std::path::PathBuf>,
    ) -> Vec<std::path::PathBuf> {
        Vec::new()
    }
    pub(crate) fn metadata_retry_paths(
        &self,
        _max: usize,
        _accept: impl Fn(&Path) -> bool,
    ) -> Vec<std::path::PathBuf> {
        Vec::new()
    }
    pub(crate) fn clear_overflow_if_drained(&self) -> bool {
        false
    }
    pub fn new(_config: OcrConfig) -> Option<Self> {
        None
    }

    pub(crate) fn with_limits(
        config: OcrConfig,
        _limits: crate::media_limits::Limits,
    ) -> Option<Self> {
        Self::new(config)
    }

    pub fn is_image(&self, _path: &Path) -> bool {
        false
    }

    pub fn is_pdf(&self, _path: &Path) -> bool {
        false
    }

    pub fn max_image_bytes(&self) -> u64 {
        0
    }

    pub fn should_ocr_pdf(&self, _extracted: Option<&str>) -> bool {
        false
    }

    pub fn extract_image(&self, _path: &Path) -> Result<String> {
        Err(anyhow!("OCR support is disabled in this build"))
    }

    pub fn extract_pdf(&self, _path: &Path) -> Result<String> {
        Err(anyhow!("OCR support is disabled in this build"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_build_never_constructs_an_ocr_engine() {
        assert!(OcrEngine::new(OcrConfig::default()).is_none());
    }

    #[test]
    fn disabled_metadata_retry_never_reads_or_schedules_work() {
        let paths =
            OcrEngine.metadata_retry_paths(64, |_| panic!("disabled OCR must not inspect paths"));
        assert!(paths.is_empty());
    }
}
