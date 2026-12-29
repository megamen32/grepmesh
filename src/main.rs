use clap::Parser;
use grepmesh::server::run_server;
use grepmesh::{config::AppConfig, index::PersistentIndex};
use std::path::PathBuf;
#[cfg(target_os = "linux")]
use std::{
    io::Write,
    process::{Command, Stdio},
};

#[cfg(target_os = "linux")]
fn verify_cache_compaction_resources() -> anyhow::Result<()> {
    let mut child = Command::new("python3")
        .args(["-", "--label", "grepmesh-cache-compaction"])
        .stdin(Stdio::piped())
        .spawn()?;
    child
        .stdin
        .take()
        .ok_or_else(|| anyhow::anyhow!("resource guard stdin unavailable"))?
        .write_all(include_str!("../deploy/paired_resource_guard.py").as_bytes())?;
    anyhow::ensure!(
        child.wait()?.success(),
        "cache compaction resource guard is closed"
    );
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn verify_cache_compaction_resources() -> anyhow::Result<()> {
    anyhow::bail!("cache-body compaction is available only on Linux hosts")
}

#[cfg(unix)]
fn serve_places(settings: &std::path::Path) -> anyhow::Result<()> {
    let settings = serde_json::from_slice(&std::fs::read(settings)?)?;
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(grepmesh::places::serve(settings))
}

#[cfg(not(unix))]
fn serve_places(_: &std::path::Path) -> anyhow::Result<()> {
    anyhow::bail!("--places needs Unix sockets")
}

#[derive(Parser, Debug)]
struct Args {
    #[arg(long, required_unless_present = "places")]
    config: Option<PathBuf>,
    /// Run the small root service that tells where a typed value is written, then nothing else.
    #[arg(long, conflicts_with = "config")]
    places: Option<PathBuf>,
    /// Export an explicit sorted JSONL inventory of canonical source file paths, then exit.
    #[arg(long, conflicts_with = "compact_cache_bodies")]
    cloud_export: Option<PathBuf>,
    /// Walk configured roots and export originals without a persistent index.
    #[arg(long, conflicts_with_all = ["cloud_export", "compact_cache_bodies"])]
    cloud_export_roots: bool,
    /// Measure disk_usage.roots, save the result for the disk_usage tool, then exit.
    #[arg(long, conflicts_with_all = ["cloud_export", "cloud_export_roots", "compact_cache_bodies"])]
    disk_usage_scan: bool,
    /// Search configured rclone remotes; the next argument is the benchmark JSON request.
    #[arg(long, conflicts_with_all = ["cloud_export", "cloud_export_roots", "disk_usage_scan", "compact_cache_bodies", "cloud_index_update"])]
    cloud_search: Option<String>,
    /// Force an incremental content-index update, then exit.
    #[arg(long, conflicts_with_all = ["cloud_export", "cloud_export_roots", "disk_usage_scan", "compact_cache_bodies", "cloud_search"])]
    cloud_index_update: bool,
    /// Compact one bounded batch of verified duplicate extraction-cache bodies and exit.
    #[arg(long)]
    compact_cache_bodies: bool,
    /// Maximum candidate rows in this one maintenance batch (hard-capped by the index).
    #[arg(long, default_value_t = 64)]
    compaction_batch_rows: usize,
    /// Bounded number of resumable transactions to run in this process (hard-capped at 64).
    #[arg(long, default_value_t = 1)]
    compaction_batches: usize,
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .with_target(false)
        .compact()
        .init();

    let args = Args::parse();
    if let Some(settings) = args.places {
        return serve_places(&settings);
    }
    let config = args.config.expect("required by the argument parser");
    let config = AppConfig::from_path(&config)?;
    if let Some(request) = args.cloud_search {
        println!(
            "{}",
            serde_json::to_string(&grepmesh::cloud_index::run_cli(
                &config.cloud_index,
                &request
            )?)?
        );
        return Ok(());
    }
    if args.cloud_index_update {
        println!(
            "{}",
            serde_json::to_string(&grepmesh::cloud_index::update_cli(&config.cloud_index)?)?
        );
        return Ok(());
    }
    if args.disk_usage_scan {
        #[cfg(unix)]
        return grepmesh::disk_usage::scan::run(&config.disk_usage);
        #[cfg(not(unix))]
        anyhow::bail!("--disk-usage-scan needs Linux or macOS");
    }
    if args.cloud_export_roots || args.cloud_export.is_some() {
        return grepmesh::cloud_export::run(&config, args.cloud_export.as_deref());
    }
    if args.compact_cache_bodies {
        verify_cache_compaction_resources()?;
        let index_path = config
            .index_path
            .ok_or_else(|| anyhow::anyhow!("cache-body compaction requires index_path"))?;
        let index =
            PersistentIndex::open_for_body_compaction(index_path).map_err(anyhow::Error::msg)?;
        let mut total = grepmesh::index::CacheBodyCompactionBatch::default();
        let mut batches_run = 0usize;
        for _ in 0..args.compaction_batches.clamp(1, 64) {
            let batch = index
                .compact_duplicate_cache_bodies_batch(args.compaction_batch_rows)
                .map_err(anyhow::Error::msg)?;
            batches_run += 1;
            total.scanned_rows += batch.scanned_rows;
            total.cleared_rows += batch.cleared_rows;
            total.cleared_body_bytes += batch.cleared_body_bytes;
            total.preserved_mismatches += batch.preserved_mismatches;
            total.preserved_oversized += batch.preserved_oversized;
            total.complete = batch.complete;
            if batch.complete {
                break;
            }
        }
        println!(
            "cache-body compaction: batches={} scanned={} cleared={} cleared_body_bytes={} preserved_mismatches={} preserved_oversized={} complete={}",
            batches_run,
            total.scanned_rows,
            total.cleared_rows,
            total.cleared_body_bytes,
            total.preserved_mismatches,
            total.preserved_oversized,
            total.complete,
        );
        return Ok(());
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(run_server(config));
    // A long-running index worker must not hide a failed listener from systemd.
    runtime.shutdown_timeout(std::time::Duration::from_secs(5));
    result
}
