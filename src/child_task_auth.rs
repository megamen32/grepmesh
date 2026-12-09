use anyhow::{bail, Result};
use futures::StreamExt;
use serde_json::Value;
use std::{
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

fn validate_service_url(raw: &str, issuer: bool) -> Result<reqwest::Url> {
    let url = reqwest::Url::parse(raw)?;
    let canonical = url.as_str() == raw
        || (issuer && url.path() == "/" && url.as_str().strip_suffix('/') == Some(raw));
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || (issuer && url.path() != "/")
        || !canonical
    {
        bail!("invalid canonical HTTPS service URL");
    }
    Ok(url)
}

pub(crate) struct ChildTaskVerifier {
    issuer: String,
    audience: String,
    introspection_url: reqwest::Url,
    client_id: String,
    client_secret: String,
    allowed_client_ids: Vec<String>,
    http: reqwest::Client,
}

impl ChildTaskVerifier {
    pub(crate) fn from_env() -> Result<Self> {
        let get = |name| {
            std::env::var(name)
                .map_err(|_| anyhow::anyhow!("missing child OAuth configuration: {name}"))
        };
        let issuer = get("GREPMESH_MCP_OAUTH_ISSUER")?;
        let issuer_url = validate_service_url(&issuer, true)?;
        let audience = get("GREPMESH_MCP_OAUTH_RESOURCE_AUDIENCE")?;
        validate_service_url(&audience, false)?;
        let introspection_url =
            validate_service_url(&get("GREPMESH_MCP_OAUTH_INTROSPECTION_URL")?, false)?;
        if issuer_url.origin() != introspection_url.origin() {
            bail!("introspection endpoint must use the pinned issuer origin");
        }
        let ca_file = get("GREPMESH_MCP_OAUTH_CA_FILE")?;
        let secret_file = get("GREPMESH_MCP_OAUTH_INTROSPECTION_CLIENT_SECRET_FILE")?;
        let client_id = get("GREPMESH_MCP_OAUTH_INTROSPECTION_CLIENT_ID")?;
        let allowed_client_ids: Vec<String> =
            serde_json::from_str(&get("GREPMESH_MCP_OAUTH_ALLOWED_CLIENT_IDS")?)
                .map_err(|_| anyhow::anyhow!("invalid workload client allowlist"))?;
        if allowed_client_ids.is_empty()
            || allowed_client_ids.len() > 128
            || allowed_client_ids.iter().any(|id| {
                id.is_empty()
                    || id.len() > 512
                    || id.trim() != id
                    || id.chars().any(char::is_control)
            })
        {
            bail!("invalid workload client allowlist");
        }
        if client_id.is_empty() || client_id.len() > 512 || client_id.chars().any(char::is_control)
        {
            bail!("invalid introspection client identity");
        }
        let ca = bounded_file(Path::new(&ca_file), 128 * 1024)?;
        let client_secret = String::from_utf8(bounded_file(Path::new(&secret_file), 8192)?)?;
        if client_secret.is_empty()
            || client_secret.trim() != client_secret
            || client_secret.chars().any(char::is_control)
        {
            bail!("invalid introspection client secret");
        }
        let http = reqwest::Client::builder()
            .https_only(true)
            .tls_built_in_root_certs(false)
            .add_root_certificate(reqwest::Certificate::from_pem(&ca)?)
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()?;
        Ok(Self {
            issuer,
            audience,
            introspection_url,
            client_id,
            client_secret,
            allowed_client_ids,
            http,
        })
    }

    pub(crate) async fn authenticate(&self, token: &str, scope: &str) -> Result<TaskGrant> {
        if token.is_empty() || token.len() > 8192 || token.chars().any(char::is_control) {
            bail!("invalid child access token");
        }
        let response = self
            .http
            .post(self.introspection_url.clone())
            .basic_auth(
                form_component(&self.client_id),
                Some(form_component(&self.client_secret)),
            )
            .form(&[("token", token), ("token_type_hint", "access_token")])
            .send()
            .await
            .map_err(|error| {
                anyhow::anyhow!(
                    "child token introspection unavailable: {}",
                    error.without_url()
                )
            })?;
        if !response.status().is_success() || response.content_length().is_some_and(|n| n > 65536) {
            bail!("child token introspection rejected");
        }
        let mut bytes = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| {
                let error = error.without_url();
                let mut causes = Vec::new();
                let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
                while let Some(current) = cause {
                    causes.push(current.to_string());
                    cause = current.source();
                }
                anyhow::anyhow!(
                    "child token introspection body failed: {}",
                    causes.join(": ")
                )
            })?;
            if bytes.len().saturating_add(chunk.len()) > 65536 {
                bail!("child token introspection response too large");
            }
            bytes.extend_from_slice(&chunk);
        }
        let value: Value = serde_json::from_slice(&bytes)
            .map_err(|_| anyhow::anyhow!("invalid child token introspection response"))?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        validate_claims(
            &value,
            &self.issuer,
            &self.audience,
            scope,
            &self.allowed_client_ids,
            now,
        )
    }
}

fn form_component(value: &str) -> String {
    let mut url = reqwest::Url::parse("https://localhost/").expect("valid static URL");
    url.query_pairs_mut().append_pair("v", value);
    url.query()
        .unwrap_or("v=")
        .strip_prefix("v=")
        .unwrap_or_default()
        .to_owned()
}

fn bounded_file(path: &Path, max: u64) -> Result<Vec<u8>> {
    use std::io::Read;
    let file = std::fs::File::open(path)
        .map_err(|_| anyhow::anyhow!("child OAuth credential file unavailable"))?;
    let mut bytes = Vec::new();
    file.take(max + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > max {
        bail!("child OAuth credential file too large");
    }
    Ok(bytes)
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct TaskIdentity {
    pub issuer: String,
    pub subject: String,
    pub client_id: String,
    pub audience: String,
    pub grant_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TaskGrant {
    pub identity: TaskIdentity,
    pub revision: u64,
    pub root_ids: Vec<String>,
    pub expires_at: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct TaskReceipt {
    identity: TaskIdentity,
    root_ids: Vec<String>,
}

impl TaskReceipt {
    pub(crate) fn new(grant: &TaskGrant, root_ids: &[String]) -> Result<Self> {
        if root_ids.is_empty() || root_ids.iter().any(|root| !grant.root_ids.contains(root)) {
            bail!("task roots are outside the current grant");
        }
        Ok(Self {
            identity: grant.identity.clone(),
            root_ids: root_ids.to_vec(),
        })
    }

    pub(crate) fn authorized_by(&self, grant: &TaskGrant) -> bool {
        self.identity == grant.identity
            && self
                .root_ids
                .iter()
                .all(|root| grant.root_ids.contains(root))
    }
}

fn validate_claims(
    value: &Value,
    issuer: &str,
    audience: &str,
    scope: &str,
    clients: &[String],
    now: u64,
) -> Result<TaskGrant> {
    let invalid = || anyhow::anyhow!("invalid or inactive child task grant");
    let string = |field: &str| -> Result<String> {
        value
            .get(field)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty() && s.len() <= 512 && !s.chars().any(char::is_control))
            .map(str::to_owned)
            .ok_or_else(invalid)
    };
    let aud = value.get("aud").ok_or_else(invalid)?;
    let correct_audience = aud.as_str() == Some(audience)
        || aud
            .as_array()
            .is_some_and(|a| a.len() == 1 && a[0].as_str() == Some(audience));
    let subject = string("sub")?;
    let client = string("client_id")?;
    let grant_id = string("grant_id")?;
    let revision = value
        .get("grant_revision")
        .and_then(Value::as_u64)
        .filter(|r| *r > 0)
        .ok_or_else(invalid)?;
    let expiry = value
        .get("exp")
        .and_then(Value::as_u64)
        .filter(|exp| *exp > now)
        .ok_or_else(invalid)?;
    let roots = value
        .get("root_ids")
        .and_then(Value::as_array)
        .filter(|r| !r.is_empty() && r.len() <= 128)
        .ok_or_else(invalid)?;
    let mut root_ids = Vec::with_capacity(roots.len());
    for root in roots {
        let id = root
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 256 && !s.chars().any(char::is_control))
            .ok_or_else(invalid)?;
        if root_ids.iter().any(|r| r == id) {
            bail!("invalid or inactive child task grant");
        }
        root_ids.push(id.to_owned());
    }
    if value.get("active").and_then(Value::as_bool) != Some(true)
        || value.get("iss").and_then(Value::as_str) != Some(issuer)
        || !correct_audience
        || !clients.contains(&client)
        || value.get("scope").and_then(Value::as_str).is_none_or(|s| {
            let scopes = s.split_ascii_whitespace().collect::<Vec<_>>();
            !scopes.contains(&scope)
                || scopes
                    .iter()
                    .any(|s| !matches!(*s, "grepmesh.search" | "grepmesh.read"))
        })
    {
        return Err(invalid());
    }
    Ok(TaskGrant {
        identity: TaskIdentity {
            issuer: issuer.into(),
            subject,
            client_id: client,
            audience: audience.into(),
            grant_id,
        },
        revision,
        root_ids,
        expires_at: expiry,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn claim() -> serde_json::Value {
        json!({"active":true,"iss":"https://issuer.example", "aud":"https://child.example/mcp",
            "sub":"user-a", "client_id":"client-a", "exp":2000, "scope":"grepmesh.search",
            "grant_id":"grant-a", "grant_revision":2, "root_ids":["docs"]})
    }

    #[tokio::test]
    #[ignore = "requires the isolated live issuer and protected token file"]
    async fn live_issuer_verifies_current_child_grant() {
        let verifier = ChildTaskVerifier::from_env().unwrap();
        let token_path = std::env::var_os("GREPMESH_QA_TOKEN_A_USER1_FILE").unwrap();
        let token = std::fs::read_to_string(token_path).unwrap();
        let grant = verifier.authenticate(token.trim(), "grepmesh.search").await;
        assert!(
            grant.is_ok(),
            "fixture admission failed: {}",
            grant.err().unwrap()
        );
    }

    fn validate(value: &Value) -> Result<TaskGrant> {
        validate_claims(
            value,
            "https://issuer.example",
            "https://child.example/mcp",
            "grepmesh.search",
            &["client-a".into(), "client-b".into()],
            1000,
        )
    }

    #[test]
    fn auth_endpoints_require_canonical_https_without_credentials() {
        assert!(validate_service_url("https://issuer.example/", true).is_ok());
        assert!(validate_service_url("https://child.example/mcp", false).is_ok());
        for invalid in [
            "http://issuer.example/",
            "https://name:password@issuer.example/",
            "https://issuer.example/#fragment",
            "https://ISSUER.example/",
            "https://issuer.example/?q=1",
        ] {
            assert!(
                validate_service_url(invalid, true).is_err(),
                "accepted {invalid}"
            );
        }
    }

    #[test]
    fn receipt_access_requires_owner_and_current_roots() {
        let grant = validate(&claim()).unwrap();
        let receipt = TaskReceipt::new(&grant, &["docs".into()]).unwrap();
        let mut current = grant.clone();
        current.revision += 1;
        assert!(receipt.authorized_by(&current));
        current.root_ids = vec!["other".into()];
        assert!(!receipt.authorized_by(&current));
        current = grant.clone();
        current.identity.subject = "user-b".into();
        assert!(!receipt.authorized_by(&current));
        current = grant.clone();
        current.identity.audience = "https://other.example/mcp".into();
        assert!(!receipt.authorized_by(&current));
        assert!(TaskReceipt::new(&grant, &["other".into()]).is_err());
    }

    #[test]
    fn child_grant_validation_is_fail_closed_and_identity_excludes_revision() {
        let alice = validate(&claim()).unwrap();
        let mut current = claim();
        current["grant_revision"] = json!(3);
        assert_eq!(alice.identity, validate(&current).unwrap().identity);
        current["sub"] = json!("user-b");
        assert_ne!(alice.identity, validate(&current).unwrap().identity);
        for (field, invalid) in [
            ("active", json!(false)),
            ("iss", json!("https://other.example")),
            (
                "aud",
                json!(["https://child.example/mcp", "https://other.example/mcp"]),
            ),
            ("aud", json!("https://other.example/mcp")),
            ("sub", json!("")),
            ("client_id", json!("unknown")),
            ("exp", json!(1000)),
            ("scope", json!("other")),
            ("grant_id", json!("")),
            ("grant_revision", json!(0)),
            ("root_ids", json!([])),
        ] {
            let mut value = claim();
            value[field] = invalid;
            assert!(validate(&value).is_err(), "accepted invalid {field}");
        }
        let mut singleton = claim();
        singleton["aud"] = json!(["https://child.example/mcp"]);
        assert!(validate(&singleton).is_ok());
        singleton["scope"] = json!("grepmesh.search grepmesh.read");
        assert!(validate(&singleton).is_ok());
    }
}
