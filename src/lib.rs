mod access;
#[cfg(test)]
mod archive_tests;
pub mod backend;
pub mod backup_catalog;
pub mod body_refs;
#[cfg(all(test, unix))]
mod cancel_tests;
pub mod cloud_contents;
pub mod cloud_export;
mod cloud_transport;
pub mod compute;
pub mod compute_client;
mod compute_load;
mod compute_ratings;
pub mod config;
pub mod console;
mod console_stream;
pub mod disk_usage;
mod federation;
mod hidden_spans;
mod host_search;
pub mod index;
pub mod jobs;
mod known_secrets;
mod live_args;
pub mod live_or_cloud;
mod long_lines;
pub mod mcp;
mod media_limits;
#[cfg(unix)]
pub(crate) mod mesh_ocr_task;
#[cfg(unix)]
mod mesh_routes;
#[cfg(unix)]
mod mesh_stt_task;
#[cfg(unix)]
mod mesh_task;
mod native_mesh;
#[cfg(feature = "ocr")]
pub mod ocr;
#[cfg(not(feature = "ocr"))]
#[path = "ocr_disabled.rs"]
pub mod ocr;
#[cfg(feature = "ocr")]
mod ocr_png;
mod old_copy;
mod path_facts;
mod path_walk;
mod peer_cancel;
mod peer_poll;
pub(crate) mod placement_client;
#[cfg(unix)]
pub mod places;
pub mod ranked;
pub mod rebuild_guard;
mod redact;
pub mod remote_index;
mod repeated_start;
mod request_id;
mod search_stream;
mod search_wait;
mod secret_search;
pub mod server;
mod standing;
#[cfg(test)]
mod standing_tests;
pub mod stt;
pub mod tasks;
pub mod topology;
pub mod topology_cache;
pub mod userio;
