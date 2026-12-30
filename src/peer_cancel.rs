//! A search asked of another machine is called off there when nobody waits for it any more.
use crate::{
    mcp::{decode_tool_result, MeshService},
    topology::PeerConfig,
};
use anyhow::Result;
use serde_json::{json, Value};
use std::future::Future;
use tokio::task::JoinHandle;

/// The question that ends a search. A machine that does not know `cancel` only reports on it.
fn call_off(job_id: &str) -> Value {
    json!({"job_id": job_id, "page_size": 1, "cancel": true})
}

/// The search that still runs there, according to its latest page.
fn still_running(page: &Value) -> Option<String> {
    (page["state"] == "running")
        .then(|| page["job_id"].as_str().map(str::to_owned))
        .flatten()
}

enum Stage {
    /// The other machine may have begun already, its answer is not here yet.
    Asked(JoinHandle<Result<Value>>),
    Runs(String),
    Over,
}

/// The search another machine runs for this one. Dropped while it runs, it is called off.
pub(crate) struct PeerSearch {
    service: MeshService,
    peer: PeerConfig,
    stage: Stage,
}

impl PeerSearch {
    /// `start` runs on its own, so that its answer names the search even if the wait for it ends.
    pub(crate) fn begin(
        service: MeshService,
        peer: PeerConfig,
        start: impl Future<Output = Result<Value>> + Send + 'static,
    ) -> Self {
        Self {
            service,
            peer,
            stage: Stage::Asked(tokio::spawn(start)),
        }
    }

    /// The first page of the search.
    pub(crate) async fn first_page(&mut self) -> Result<Value> {
        let Stage::Asked(start) = &mut self.stage else {
            anyhow::bail!("the first page was taken already");
        };
        let page = start.await;
        self.stage = Stage::Over;
        let page = decode_tool_result::<Value>(page??)?;
        self.saw(&page);
        Ok(page)
    }

    pub(crate) fn saw(&mut self, page: &Value) {
        self.stage = still_running(page).map_or(Stage::Over, Stage::Runs);
    }
}

async fn job_of(stage: Stage) -> Option<String> {
    match stage {
        Stage::Asked(start) => {
            let page = decode_tool_result::<Value>(start.await.ok()?.ok()?).ok()?;
            still_running(&page)
        }
        Stage::Runs(job_id) => Some(job_id),
        Stage::Over => None,
    }
}

impl Drop for PeerSearch {
    fn drop(&mut self) {
        let stage = std::mem::replace(&mut self.stage, Stage::Over);
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if matches!(stage, Stage::Over) {
            return;
        }
        let (service, peer) = (self.service.clone(), self.peer.clone());
        runtime.spawn(async move {
            let Some(job_id) = job_of(stage).await else {
                return;
            };
            // If this is lost, the other machine stops at its own deadline.
            if let Err(error) = service
                .call_remote(&peer, "search_status", call_off(&job_id))
                .await
            {
                tracing::warn!(%error, host = peer.host_id, "search was not called off");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_running_search_is_called_off_and_by_its_id() {
        for (page, expected) in [
            (
                json!({"state": "running", "job_id": "job-1"}),
                Some("job-1"),
            ),
            (json!({"state": "complete", "job_id": "job-1"}), None),
            (json!({"state": "running"}), None),
            (json!({}), None),
        ] {
            assert_eq!(still_running(&page).as_deref(), expected, "{page}");
        }
        assert_eq!(call_off("job-1")["job_id"], "job-1");
        assert_eq!(call_off("job-1")["cancel"], true);
    }
}
