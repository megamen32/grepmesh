use super::*;
use reqwest::{header::HeaderMap, StatusCode};
use std::{
    sync::OnceLock,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;

pub(super) const SOURCE: Source = Source {
    id: "github",
    label: "GitHub",
    description: "Repositories, issues and pull requests.",
    default_on: true,
    budget_ms: 4000,
    setup: "",
    connect: |service| Box::new(Github(&service.client)),
};

pub(super) struct Github<'a>(pub &'a Client);

type CacheKey = (&'static str, String);
#[derive(Default)]
struct State {
    cache: BTreeMap<CacheKey, (Instant, Page)>,
    retry_at: Option<Instant>,
}

static STATE: OnceLock<Mutex<State>> = OnceLock::new();
static TOKEN: OnceLock<Option<String>> = OnceLock::new();

impl SourceAdapter for Github<'_> {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            search: true,
            indexed: true,
            external: true,
            read: true,
            ..Capabilities::NONE
        }
    }

    fn search<'a>(&'a self, request: &'a Search, budget: Duration) -> BoxFuture<'a, Result<Page>> {
        Box::pin(async move {
            // A single owner credential and serialized cache misses keep bursts
            // and concurrent duplicate queries off the search quota.
            let mut state = STATE.get_or_init(Mutex::default).lock().await;
            let token = TOKEN.get_or_init(|| std::env::var("GREPMESH_GITHUB_TOKEN").ok());
            let query = scoped_query(&request.query, std::env::var("GREPMESH_GITHUB_SCOPE").ok());
            let mut pages = Vec::new();
            let mut error = None;
            for kind in ["issues", "repositories"] {
                let endpoint_budget = budget.saturating_sub(Duration::from_millis(10)) / 2;
                let fetch = self.fetch(&mut state, token.as_deref(), kind, &query, endpoint_budget);
                match tokio::time::timeout(endpoint_budget, fetch).await {
                    Ok(Ok(page)) => pages.push(page),
                    Ok(Err(err)) => error = Some(err),
                    Err(_) => error = Some(anyhow::anyhow!("GitHub {kind} search timed out")),
                }
            }
            if pages.is_empty() {
                return Err(error.expect("both GitHub searches failed"));
            }
            let backend_partial = error.is_some() || pages.iter().any(|page| page.partial);
            let backend_truncated = pages.iter().any(|page| page.truncated);
            // The two endpoints expose incomparable ranks. Interleave them
            // with issue/PR first at each rank before the outer RRF.
            let mut ranked: Vec<_> = pages
                .into_iter()
                .flat_map(|page| page.hits.into_iter().enumerate())
                .collect();
            ranked.sort_by_key(|(rank, _)| *rank);
            Ok(Page {
                partial: backend_partial,
                timed_out: false,
                truncated: backend_truncated || ranked.len() > request.limit(),
                hits: ranked
                    .into_iter()
                    .take(request.limit())
                    .map(|(_, hit)| hit)
                    .collect(),
                ..Page::default()
            })
        })
    }
}

impl Github<'_> {
    async fn fetch(
        &self,
        state: &mut State,
        token: Option<&str>,
        kind: &'static str,
        query: &str,
        budget: Duration,
    ) -> Result<Page> {
        let key = (kind, query.to_owned());
        state
            .cache
            .retain(|_, (expires, _)| *expires > Instant::now());
        if let Some((_, page)) = state.cache.get(&key) {
            return Ok(page.clone());
        }
        anyhow::ensure!(
            !state
                .retry_at
                .is_some_and(|retry_at| retry_at > Instant::now()),
            "GitHub search is rate limited"
        );
        let mut request = self
            .0
            .get(format!("https://api.github.com/search/{kind}"))
            .header("User-Agent", "GrepMesh")
            .header("Accept", "application/vnd.github+json")
            .query(&[("q", query), ("per_page", "30")]);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = send(request, budget).await?;
        if let Some(delay) = retry_delay(response.status(), response.headers()) {
            state.retry_at = Some(Instant::now() + delay);
        }
        let value = response
            .error_for_status()
            .map_err(reqwest::Error::without_url)?
            .json()
            .await
            .map_err(reqwest::Error::without_url)?;
        let page = github_page(value)?;
        if !page.partial {
            if state.cache.len() >= 128 {
                if let Some(key) = state
                    .cache
                    .iter()
                    .min_by_key(|(_, (expires, _))| *expires)
                    .map(|(key, _)| key.clone())
                {
                    state.cache.remove(&key);
                }
            }
            state.cache.insert(
                key,
                (Instant::now() + Duration::from_secs(60), page.clone()),
            );
        }
        Ok(page)
    }
}

/// Restrict GitHub search to the owner's code (for example `user:octocat`)
/// unless the query already carries its own owner qualifier.
fn scoped_query(query: &str, scope: Option<String>) -> String {
    let scope = scope
        .map(|scope| scope.trim().to_owned())
        .filter(|scope| !scope.is_empty());
    let qualified = query.split_whitespace().any(|word| {
        ["user:", "org:", "repo:"]
            .iter()
            .any(|prefix| word.starts_with(prefix))
    });
    match scope {
        Some(scope) if !qualified => format!("{query} {scope}"),
        _ => query.to_owned(),
    }
}

fn retry_delay(status: StatusCode, headers: &HeaderMap) -> Option<Duration> {
    let number = |name| headers.get(name)?.to_str().ok()?.parse::<u64>().ok();
    let exhausted = number("x-ratelimit-remaining") == Some(0);
    let reset = exhausted
        .then(|| {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            number("x-ratelimit-reset").map(|epoch| epoch.saturating_sub(now))
        })
        .flatten();
    let retry_after = number("retry-after");
    let limited = status == StatusCode::TOO_MANY_REQUESTS
        || exhausted
        || (status == StatusCode::FORBIDDEN && retry_after.is_some());
    limited.then(|| Duration::from_secs(retry_after.max(reset).unwrap_or(60).clamp(1, 86400)))
}

fn github_page(value: Value) -> Result<Page> {
    let items = value["items"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("GitHub response has no items array"))?;
    let hits = items
        .iter()
        .map(|row| {
            let url = row["html_url"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("GitHub item has no URL"))?;
            let kind = if row.get("pull_request").is_some() {
                "pull_request"
            } else if row.get("number").is_some() {
                "issue"
            } else {
                "repository"
            };
            let title = row["full_name"]
                .as_str()
                .or_else(|| row["title"].as_str())
                .unwrap_or(url);
            let text = row["body"]
                .as_str()
                .or_else(|| row["description"].as_str())
                .unwrap_or(title);
            Ok(Hit {
                source: "github",
                id: url.to_owned(),
                title: title.to_owned(),
                snippet: excerpt(text),
                score: 0.0,
                timestamp: row.get("updated_at").cloned(),
                key: row["full_name"].as_str().map(str::to_owned),
                revision: None,
                locator: json!({"url":url,"kind":kind,"number":row["number"]}),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Page {
        hits,
        partial: value["incomplete_results"] == true,
        timed_out: false,
        truncated: value["total_count"].as_u64().unwrap_or(0) > items.len() as u64,
        ..Page::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_repository_issue_and_pr_and_rate_limit() {
        let body = json!({"total_count":4,"items":[
            {"html_url":"https://github.com/demo/repo","full_name":"demo/repo","description":"example"},
            {"html_url":"https://github.com/demo/repo/issues/1","number":1,"title":"Issue"},
            {"html_url":"https://github.com/demo/repo/pull/2","number":2,"title":"PR","pull_request":{}}
        ]});
        let page = github_page(body).unwrap();
        assert!(page.truncated);
        assert_eq!(page.hits[0].locator["kind"], "repository");
        assert_eq!(page.hits[1].locator["kind"], "issue");
        assert_eq!(page.hits[2].locator["kind"], "pull_request");
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", "25".parse().unwrap());
        assert_eq!(
            retry_delay(StatusCode::FORBIDDEN, &headers),
            Some(Duration::from_secs(25))
        );
        assert_eq!(
            retry_delay(StatusCode::UNAUTHORIZED, &HeaderMap::new()),
            None
        );
    }

    #[test]
    fn scope_is_added_unless_query_names_an_owner() {
        let scope = Some("user:me".to_owned());
        assert_eq!(super::scoped_query("retry", scope.clone()), "retry user:me");
        assert_eq!(
            super::scoped_query("retry repo:a/b", scope),
            "retry repo:a/b"
        );
        assert_eq!(super::scoped_query("retry", None), "retry");
    }
}
