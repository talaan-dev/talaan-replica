//! Read replicas: follow a Talaan primary by copying its change log.
//!
//! The replica polls the primary's `GET /api/v1/backup?after=<local head>` and applies each
//! event in order with `Directory::replicate`, so its log stays a byte-for-byte prefix of the
//! primary's. Reads (searches, binds) are served locally; writes are refused with a referral
//! to the primary. Before applying anything it checks that its newest local event equals the
//! primary's event at the same position, and stops if the logs have diverged.

use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use talaan_core::{Directory, DirectoryEvent, Observer};

#[derive(Clone)]
pub enum Auth {
    Token(String),
    Login(String, String),
}

#[derive(Clone)]
pub struct Config {
    /// The primary's HTTP base URL, e.g. `http://talaan-0.talaan:8080`.
    pub primary_url: String,
    pub auth: Auth,
    /// Pause between polls once caught up.
    pub poll_interval: Duration,
    /// Events per request.
    pub batch: usize,
}

#[derive(Debug)]
pub enum Error {
    /// Network or HTTP failure; retried.
    Transient(String),
    /// The local log is not a prefix of the primary's; the replica stops.
    Diverged(String),
}

struct Page {
    events: Vec<DirectoryEvent>,
    primary_head: Option<u64>,
}

async fn fetch(
    client: &reqwest::Client,
    cfg: &Config,
    after: u64,
    limit: usize,
) -> Result<Page, Error> {
    let url = format!("{}/api/v1/backup", cfg.primary_url.trim_end_matches('/'));
    let req = client
        .get(&url)
        .query(&[("after", after), ("limit", limit as u64)]);
    let req = match &cfg.auth {
        Auth::Token(t) => req.bearer_auth(t),
        Auth::Login(u, p) => req.basic_auth(u, Some(p)),
    };
    let resp = req
        .send()
        .await
        .map_err(|e| Error::Transient(format!("{url}: {e}")))?;
    if !resp.status().is_success() {
        return Err(Error::Transient(format!("{url}: HTTP {}", resp.status())));
    }
    let primary_head = resp
        .headers()
        .get("x-talaan-head")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok());
    let events = resp
        .json()
        .await
        .map_err(|e| Error::Transient(format!("{url}: {e}")))?;
    Ok(Page {
        events,
        primary_head,
    })
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(f).await.expect("blocking task")
}

/// Compare the newest local event with the primary's event at the same position.
pub async fn check_consistency(
    dir: &Arc<Directory>,
    client: &reqwest::Client,
    cfg: &Config,
) -> Result<(), Error> {
    let d = dir.clone();
    let head = blocking(move || d.store().head())
        .await
        .map_err(|e| Error::Transient(e.0))?;
    if head == 0 {
        return Ok(());
    }
    let d = dir.clone();
    let local = blocking(move || d.store().events_after(head - 1, 1))
        .await
        .map_err(|e| Error::Transient(e.0))?;
    let remote = fetch(client, cfg, head - 1, 1).await?;
    let same = match (local.first(), remote.events.first()) {
        (Some(l), Some(r)) => {
            serde_json::to_value(l).ok() == serde_json::to_value(r).ok().map(|v: Value| v)
        }
        _ => false,
    };
    if same {
        Ok(())
    } else {
        Err(Error::Diverged(format!(
            "the local log (head {head}) does not match the primary at {}; restore this replica from an empty data directory",
            cfg.primary_url
        )))
    }
}

/// Apply one page from the primary. Returns (events applied, primary head if known).
pub async fn sync_once(
    dir: &Arc<Directory>,
    client: &reqwest::Client,
    cfg: &Config,
) -> Result<(usize, Option<u64>), Error> {
    let d = dir.clone();
    let after = blocking(move || d.store().head())
        .await
        .map_err(|e| Error::Transient(e.0))?;
    let page = fetch(client, cfg, after, cfg.batch).await?;
    let n = page.events.len();
    let d = dir.clone();
    blocking(move || {
        for ev in &page.events {
            d.replicate(ev)
                .map_err(|e| Error::Diverged(format!("applying seq {}: {e}", ev.seq)))?;
        }
        Ok::<_, Error>(())
    })
    .await?;
    Ok((n, page.primary_head))
}

/// Follow the primary until a divergence is found. Must run inside a Tokio runtime.
pub async fn run(dir: Arc<Directory>, cfg: Config, obs: Arc<dyn Observer>) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("reqwest client");
    let mut backoff = cfg.poll_interval;
    let mut verified = false;
    loop {
        let step = async {
            if !verified {
                check_consistency(&dir, &client, &cfg).await?;
            }
            sync_once(&dir, &client, &cfg).await
        };
        match step.await {
            Ok((n, primary_head)) => {
                verified = true;
                backoff = cfg.poll_interval;
                let d = dir.clone();
                let head = blocking(move || d.store().head()).await.unwrap_or(0);
                obs.replication(head, primary_head.map(|p| p.saturating_sub(head)), true);
                if n == cfg.batch {
                    continue; // more waiting: no pause
                }
                tokio::time::sleep(cfg.poll_interval).await;
            }
            Err(Error::Transient(e)) => {
                let d = dir.clone();
                let head = blocking(move || d.store().head()).await.unwrap_or(0);
                obs.replication(head, None, false);
                tracing::warn!(error = %e, retry_in = ?backoff, "replica cannot reach the primary");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
            Err(Error::Diverged(e)) => {
                obs.replication(0, None, false);
                tracing::error!(error = %e, "replica stopped: its log diverged from the primary");
                return;
            }
        }
    }
}
