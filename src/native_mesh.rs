//! meshd supplies authenticated machine IDs. Only GrepMesh grants file access.
use crate::{jobs::SearchJobs, mcp::MeshService};
use anyhow::{ensure, Result};
use serde_json::{json, Value};

#[derive(Clone)]
pub(crate) struct Mesh {
    client: reqwest::Client,
}

impl Mesh {
    pub async fn send(&self, id: &str, body: Value) -> Result<Value> {
        let mut nonce = [0u8; 16];
        getrandom::fill(&mut nonce).map_err(|_| anyhow::anyhow!("mesh request id unavailable"))?;
        let request = json!({"peer":id,"service":"grepmesh","task_id":u128::from_le_bytes(nonce).to_string(),"body":body});
        let response: Value = self
            .client
            .post("http://localhost/v1/send")
            .json(&request)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            response.get("error").is_none(),
            "GrepMesh peer: {}",
            response["error"]
        );
        Ok(response)
    }
}

#[cfg(not(unix))]
pub(crate) async fn attach(_: &mut MeshService, _: SearchJobs) -> Result<()> {
    Ok(())
}

#[cfg(unix)]
pub(crate) async fn attach(service: &mut MeshService, jobs: SearchJobs) -> Result<()> {
    use crate::topology::{PeerConfig, Topology};
    use std::{
        collections::BTreeMap, env, os::unix::fs::MetadataExt, path::PathBuf, sync::Arc,
        time::Duration,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{UnixListener, UnixStream},
    };
    let Some(socket) = env::var_os("GREPMESH_MESHD_SOCKET") else {
        return Ok(());
    };
    let socket = PathBuf::from(socket);
    let dir = socket
        .parent()
        .ok_or_else(|| anyhow::anyhow!("missing meshd directory"))?;
    let meta = dir.metadata()?;
    ensure!(
        dir.is_absolute() && meta.mode() & 0o077 == 0,
        "meshd requires a private socket directory"
    );
    let uid = meta.uid();
    let path = dir.join("grepmesh.sock");
    if path.try_exists()? {
        use std::os::unix::fs::FileTypeExt;
        ensure!(
            path.symlink_metadata()?.file_type().is_socket()
                && matches!(UnixStream::connect(&path).await,Err(e) if e.kind()==std::io::ErrorKind::ConnectionRefused),
            "GrepMesh service socket in use"
        );
        std::fs::remove_file(&path)?;
    }
    let grants: BTreeMap<String, String> =
        serde_json::from_str(&env::var("GREPMESH_TRUSTED_READERS")?)?;
    let listener = UnixListener::bind(path)?;
    let mesh = Mesh {
        client: reqwest::Client::builder()
            .unix_socket(socket)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(4))
            .build()?,
    };
    let host = service.local.host_id.clone();
    let topology = service.topology.clone();
    let pinned = topology.read().unwrap().peers.clone();
    let mut local = service.clone();
    // An inbound request terminates here. It cannot fan out with this node's rights.
    local.topology = Arc::new(std::sync::RwLock::new(Topology::new(host.clone(), vec![])));
    let grants = Arc::new(grants);
    let inbound = grants.clone();
    tokio::spawn(async move {
        let slots = Arc::new(tokio::sync::Semaphore::new(16));
        while let Ok((mut stream, _)) = listener.accept().await {
            if !stream.peer_cred().is_ok_and(|c| c.uid() == uid) {
                continue;
            }
            let Ok(slot) = slots.clone().try_acquire_owned() else {
                continue;
            };
            let (local, jobs, grants) = (local.clone(), jobs.clone(), inbound.clone());
            tokio::spawn(async move {
                let _slot = slot;
                let _ = tokio::time::timeout(Duration::from_secs(3), async {
                    let mut buf = Vec::new();
                    (&mut stream).take(131073).read_to_end(&mut buf).await?;
                    ensure!(buf.len() <= 131072, "oversized mesh request");
                    let req: Value = serde_json::from_slice(&buf)?;
                    let result = dispatch(&local, &jobs, &grants, req)
                        .await
                        .unwrap_or_else(|e| json!({"error":e.to_string()}));
                    let bytes = serde_json::to_vec(&result)?;
                    if bytes.len() > 131072 {
                        stream
                            .write_all(br#"{"error":"narrow the query or read a smaller range"}"#)
                            .await?;
                    } else {
                        stream.write_all(&bytes).await?;
                    }
                    stream.shutdown().await?;
                    Ok::<_, anyhow::Error>(())
                })
                .await;
            });
        }
    });
    service.mesh = Some(mesh.clone());
    tokio::spawn(async move {
        loop {
            let result: Result<Value, reqwest::Error> = async {
                mesh.client
                    .get("http://localhost/v1/peers")
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await
            }
            .await;
            if let Ok(data) = result {
                let mut peers = pinned.clone();
                for id in data["peers"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                {
                    let Some(name) = grants.get(id) else { continue };
                    if name == &host
                        || !mesh
                            .send(id, json!({"name":"hello"}))
                            .await
                            .is_ok_and(|v| v["host"] == *name)
                    {
                        continue;
                    }
                    let url = format!("meshd://{id}");
                    peers.retain(|p| p.host_id != *name);
                    peers.push(PeerConfig {
                        host_id: name.clone(),
                        local_url: url.clone(),
                        routable_url: url,
                        gptadmin_proxy_url: None,
                        gptadmin_relay_url: None,
                    });
                }
                if let Ok(mut current) = topology.write() {
                    *current = Topology::new(host.clone(), peers);
                }
            }
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    });
    Ok(())
}

#[cfg(unix)]
async fn dispatch(
    local: &MeshService,
    jobs: &SearchJobs,
    grants: &std::collections::BTreeMap<String, String>,
    req: Value,
) -> Result<Value> {
    let id = req["peer"].as_str().unwrap_or_default();
    ensure!(grants.contains_key(id), "no GrepMesh grant for peer");
    let body = &req["body"];
    match body["name"].as_str().unwrap_or_default() {
        "hello" => Ok(json!({"host":local.local.host_id})),
        "search_text" | "search_status" | "read_text" | "list_locations" | "list_directory"
        | "find_paths" => crate::server::call_tool(local, jobs, body.clone()).await,
        _ => anyhow::bail!("not a peer read operation"),
    }
}
