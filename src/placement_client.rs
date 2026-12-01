use anyhow::{anyhow, Result};
#[cfg(unix)]
use anyhow::Context;
#[cfg(unix)]
use std::{io::{Read, Write}, os::unix::net::UnixStream};
use mesh_core::{
    load::{Accelerator as LoadAccelerator, NodeLoad},
    placement::{Accelerator, DeviceLoad, Path, PlacementNode},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    time::Duration,
};

#[derive(Clone, Debug, Serialize)]
pub(crate) struct PlacementRequest {
    pub task: mesh_core::placement::TaskSpec,
    pub nodes: Vec<mesh_core::placement::PlacementNode>,
    pub hop_info: mesh_core::placement::HopInfo,
    pub failed_nodes: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub(crate) struct PlacementResponse {
    pub ranked: Vec<mesh_core::placement::Ranked>,
    pub next: Option<mesh_core::placement::NextAttempt>,
}

#[derive(Deserialize)]
struct LoadRow {
    load: NodeLoad,
    age_ms: u64,
    stale: bool,
}

pub(crate) fn load_table() -> BTreeMap<String, PlacementNode> {
    let Some(path) = std::env::var_os("MESH_T7_LOAD_TABLE") else {
        return BTreeMap::new();
    };
    let Ok(bytes) = fs::read(path) else {
        return BTreeMap::new();
    };
    serde_json::from_slice::<Vec<LoadRow>>(&bytes)
        .ok()
        .map(|rows| {
            rows.into_iter()
                .map(|row| {
                    let fallback = PlacementNode {
                        node_id: row.load.node_id.clone(),
                        name: row.load.node_id.clone(),
                        cpu_idle: None,
                        ram_free_mb: None,
                        accelerators: Vec::new(),
                        queue_len: 0,
                        classes_supported: Vec::new(),
                        path: Path::Unknown,
                        stale: false,
                        jobs_per_second: BTreeMap::new(),
                    };
                    let node =
                        node_from_load(&row.load, Duration::from_millis(row.age_ms), &fallback);
                    (
                        node.node_id.clone(),
                        PlacementNode {
                            stale: row.stale || node.stale,
                            ..node
                        },
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

fn accelerator(value: LoadAccelerator) -> Accelerator {
    match value {
        LoadAccelerator::Cuda => Accelerator::Cuda,
        LoadAccelerator::Metal => Accelerator::Metal,
        LoadAccelerator::Rocm => Accelerator::Rocm,
        LoadAccelerator::Cpu => Accelerator::Cpu,
    }
}

/// Convert one T7 observation into the T8 input shape. The caller supplies
/// the fallback status when gossip has no row for this node.
pub(crate) fn node_from_load(
    load: &NodeLoad,
    age: Duration,
    fallback: &PlacementNode,
) -> PlacementNode {
    let devices: Vec<_> = load
        .accelerators
        .iter()
        .map(|device| DeviceLoad {
            accelerator: accelerator(device.accelerator),
            model: device.model.clone(),
            vram_free_mb: device.vram_free_mb,
            util: device.util,
        })
        .collect();
    PlacementNode {
        node_id: load.node_id.clone(),
        name: fallback.name.clone(),
        cpu_idle: load.cpu_idle.or(fallback.cpu_idle),
        ram_free_mb: load.ram_free_mb.or(fallback.ram_free_mb),
        accelerators: if devices.is_empty() {
            fallback.accelerators.clone()
        } else {
            devices
        },
        queue_len: load.queue_len,
        classes_supported: if load.classes_supported.is_empty() {
            fallback.classes_supported.clone()
        } else {
            load.classes_supported.clone()
        },
        path: match load.reachable_via {
            Some(mesh_core::load::ReachableVia::Direct) => Path::Direct,
            Some(mesh_core::load::ReachableVia::Relay) => Path::Relay,
            None => fallback.path,
        },
        stale: age > Duration::from_secs(30),
        jobs_per_second: fallback.jobs_per_second.clone(),
    }
}

pub(crate) fn fallback_node(status: &crate::compute_client::ComputeStatus) -> PlacementNode {
    let accelerator = match status.backend.as_str() {
        "cuda" => Accelerator::Cuda,
        "coreml" => Accelerator::Metal,
        _ => Accelerator::Cpu,
    };
    let free = status.gpu_free_bytes.map(|n| n / (1024 * 1024));
    let util = status.utilization_percent;
    let fallback = PlacementNode {
        node_id: status.host_id.clone(),
        name: status.host_id.clone(),
        cpu_idle: None,
        ram_free_mb: None,
        accelerators: vec![DeviceLoad {
            accelerator,
            model: None,
            vram_free_mb: free,
            util,
        }],
        queue_len: status.busy_count as u32,
        classes_supported: Vec::new(),
        path: Path::Direct,
        stale: false,
        jobs_per_second: status
            .performance_by_task
            .iter()
            .filter_map(|(class, p)| {
                p.performance_score
                    .filter(|v| v.is_finite() && *v > 0.0)
                    .map(|v| (class.clone(), v))
            })
            .collect::<BTreeMap<_, _>>(),
    };
    let load = NodeLoad {
        node_id: status.host_id.clone(),
        hlc: mesh_core::roster::Hlc {
            physical_ms: status.observed_at * 1000,
            logical: 0,
        },
        cpu_idle: None,
        ram_free_mb: None,
        accelerators: Vec::new(),
        queue_len: status.busy_count as u32,
        classes_supported: Vec::new(),
        reachable_via: None,
    };
    node_from_load(&load, Duration::ZERO, &fallback)
}

#[cfg(not(unix))]
pub(crate) fn place(_socket: &str, _request: &PlacementRequest) -> Result<PlacementResponse> {
    Err(anyhow!("placement requires a Unix socket"))
}

#[cfg(unix)]
pub(crate) fn place(socket: &str, request: &PlacementRequest) -> Result<PlacementResponse> {
    let body = serde_json::to_vec(request)?;
    if body.len() > 128 * 1024 {
        return Err(anyhow!("placement request too large"));
    }
    let mut stream = UnixStream::connect(socket).context("mesh-core placement unavailable")?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    stream.set_write_timeout(Some(Duration::from_secs(3)))?;
    write!(stream, "POST /v1/place HTTP/1.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len())?;
    stream.write_all(&body)?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response)?;
    let split = response
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| anyhow!("invalid placement response"))?;
    if !response.starts_with(b"HTTP/1.1 200") {
        return Err(anyhow!("placement rejected"));
    }
    Ok(serde_json::from_slice(&response[split + 4..])?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_adapter_preserves_measured_values_and_uses_capacity_fallbacks() {
        let fallback = PlacementNode {
            node_id: "gpu".into(),
            name: "gpu".into(),
            cpu_idle: Some(12.0),
            ram_free_mb: Some(1000),
            accelerators: vec![],
            queue_len: 4,
            classes_supported: vec!["ocr:pdf:bytes:1m".into()],
            path: Path::Direct,
            stale: false,
            jobs_per_second: BTreeMap::new(),
        };
        let load = NodeLoad {
            node_id: "gpu".into(),
            hlc: mesh_core::roster::Hlc {
                physical_ms: 1,
                logical: 0,
            },
            cpu_idle: Some(87.0),
            ram_free_mb: Some(9000),
            accelerators: vec![],
            queue_len: 1,
            classes_supported: vec![],
            reachable_via: None,
        };
        let node = node_from_load(&load, Duration::ZERO, &fallback);
        assert_eq!(node.cpu_idle, Some(87.0));
        assert_eq!(node.ram_free_mb, Some(9000));
        assert_eq!(node.queue_len, 1);
        assert_eq!(node.classes_supported, fallback.classes_supported);
    }

    #[test]
    fn unavailable_socket_fails_open_at_call_boundary() {
        let request = PlacementRequest {
            task: mesh_core::placement::TaskSpec {
                task_id: "t".into(),
                class: "ocr:pdf:bytes:1m".into(),
                resources: Default::default(),
                limits: mesh_core::placement::Limits {
                    deadline_s: 1,
                    max_attempts: 2,
                },
                input_ref: None,
                origin_domain_id: None,
                input_bytes: Some(1),
                ocr: None,
            },
            nodes: vec![],
            hop_info: mesh_core::placement::HopInfo {
                local_host_id: "local".into(),
                hop_count: 0,
            },
            failed_nodes: vec![],
        };
        assert!(place("/tmp/grepmesh-place-t9-no-such.sock", &request).is_err());
    }
}
