//! Read replicas: follow a Talaan primary by copying its change log.
//!
//! The replica polls the primary's `GET /api/v1/backup?after=<local head>` and applies each
//! event in order with `Directory::replicate`, so its log stays a byte-for-byte prefix of the
//! primary's (minus what a compacted primary no longer has: the replica then records the
//! primary's boundary and refuses time travel below it, as the primary does). Reads (searches, binds) are served locally; writes are refused with a referral
//! to the primary. Before applying anything it checks that its newest local event equals the
//! primary's event at the same position, and stops if the logs have diverged.

use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use talaan_core::{Directory, DirectoryEvent, FailureReporter, Observer};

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
    /// Long-poll: the primary holds each request up to this long waiting for a new event
    /// (0 = plain polling every `poll_interval`).
    pub long_poll: Duration,
}

#[derive(Debug)]
pub enum Error {
    /// Network or HTTP failure; retried.
    Transient(String),
    /// The replica can't follow safely and stops: its log is not a prefix of the primary's, or
    /// its store can't record the primary's compaction boundary.
    Diverged(String),
}

struct Page {
    events: Vec<DirectoryEvent>,
    primary_head: Option<u64>,
    /// Where the primary's history starts (`x-talaan-compacted-before`; 0 = never compacted,
    /// or a primary too old to say).
    compacted_before: u64,
}

async fn fetch(
    client: &reqwest::Client,
    cfg: &Config,
    after: u64,
    limit: usize,
    wait: Duration,
) -> Result<Page, Error> {
    let url = format!("{}/api/v1/backup", cfg.primary_url.trim_end_matches('/'));
    let req = client.get(&url).query(&[
        ("after", after),
        ("limit", limit as u64),
        ("wait", wait.as_secs()),
    ]);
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
    let header = |name: &str| -> Option<u64> {
        resp.headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse().ok())
    };
    let primary_head = header("x-talaan-head");
    let compacted_before = header("x-talaan-compacted-before").unwrap_or(0);
    let events = resp
        .json()
        .await
        .map_err(|e| Error::Transient(format!("{url}: {e}")))?;
    Ok(Page {
        events,
        primary_head,
        compacted_before,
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
    let remote = fetch(client, cfg, head - 1, 1, Duration::ZERO).await?;
    let same = match (local.first(), remote.events.first()) {
        (Some(l), Some(r)) => equal(l, r),
        _ => false,
    };
    // The primary compacted past our head and dropped that event. Compare the newest of our
    // recent events that it still has instead (compaction keeps each entry's last word).
    let compacted_away =
        head < remote.compacted_before && remote.events.first().is_some_and(|r| r.seq > head);
    let same = same
        || (compacted_away
            && match newest_kept_matches(dir, client, cfg, head).await? {
                Some(m) => m,
                None => {
                    tracing::warn!(
                        head,
                        primary_compacted_before = remote.compacted_before,
                        "the primary compacted away this replica's last {RECHECK} events; \
                         catching up without comparing them"
                    );
                    true
                }
            });
    if same && compacted_away {
        raise_boundary(dir, remote.compacted_before).await?;
    }
    if same {
        Ok(())
    } else {
        Err(Error::Diverged(format!(
            "the local log (head {head}) does not match the primary at {}; restore this replica from an empty data directory",
            cfg.primary_url
        )))
    }
}

fn equal(l: &DirectoryEvent, r: &DirectoryEvent) -> bool {
    serde_json::to_value(l).ok() == serde_json::to_value(r).ok().map(|v: Value| v)
}

/// How many of a replica's newest events [`newest_kept_matches`] tries.
const RECHECK: u64 = 32;

/// Behind a compacted primary: walk back through this replica's newest events and compare the
/// first one the primary still has. `Some(true)`: it matches; `Some(false)`: it differs (the
/// logs diverged); `None`: none of them is left on the primary, so nothing can be compared.
async fn newest_kept_matches(
    dir: &Arc<Directory>,
    client: &reqwest::Client,
    cfg: &Config,
    head: u64,
) -> Result<Option<bool>, Error> {
    let d = dir.clone();
    let mut recent = blocking(move || {
        d.store()
            .events_after(head.saturating_sub(RECHECK), RECHECK as usize)
    })
    .await
    .map_err(|e| Error::Transient(e.0))?;
    recent.reverse();
    for l in recent {
        let page = fetch(client, cfg, l.seq - 1, 1, Duration::ZERO).await?;
        match page.events.first() {
            Some(r) if r.seq == l.seq => return Ok(Some(equal(&l, r))),
            _ => continue, // compacted away on the primary too: try an older one
        }
    }
    Ok(None)
}

/// Record the primary's compaction boundary in the local store, so time travel below it is
/// refused here too (the history behind it is incomplete on a replica as on the primary).
async fn raise_boundary(dir: &Arc<Directory>, before: u64) -> Result<(), Error> {
    if before == 0 {
        return Ok(());
    }
    let d = dir.clone();
    blocking(move || d.store().raise_compacted_before(before))
        .await
        .map_err(|e| {
            // Not transient: answering below the boundary would be wrong, so stop instead.
            Error::Diverged(format!(
                "the primary compacted its history before seq {before}, and this replica's store can't record that: {}",
                e.0
            ))
        })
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
    let page = fetch(client, cfg, after, cfg.batch, cfg.long_poll).await?;
    // Before applying: from now on nothing below the boundary is answered, even mid-page.
    raise_boundary(dir, page.compacted_before).await?;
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
        .timeout(cfg.long_poll + Duration::from_secs(30))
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
                // A full page means more is waiting; with long-poll the primary already waited.
                if n == cfg.batch || !cfg.long_poll.is_zero() {
                    continue;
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
                tracing::error!(error = %e, "replica stopped");
                return;
            }
        }
    }
}

/// Sends failed logins to the primary (`POST /api/v1/bind-failures`), so lockouts apply across
/// the cluster. One place that knows "the primary"; a Raft cluster can point it at its leader.
pub struct PrimaryReporter {
    client: reqwest::Client,
    /// The primary's HTTP base URL now; a Raft cluster supplies its current leader.
    base_url: Arc<dyn Fn() -> Option<String> + Send + Sync>,
    auth: Auth,
    runtime: tokio::runtime::Handle,
}

impl PrimaryReporter {
    /// Must be called inside a Tokio runtime.
    pub fn new(cfg: &Config) -> Self {
        Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("reqwest client"),
            base_url: {
                let u = cfg.primary_url.clone();
                Arc::new(move || Some(u.clone()))
            },
            auth: cfg.auth.clone(),
            runtime: tokio::runtime::Handle::current(),
        }
    }
}

impl PrimaryReporter {
    /// Follow a moving primary (e.g. a Raft leader): `base_url` returns its HTTP base URL, or
    /// `None` when there is none right now (the report is then dropped; the local count stays).
    pub fn following(base_url: Arc<dyn Fn() -> Option<String> + Send + Sync>, auth: Auth) -> Self {
        Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("reqwest client"),
            base_url,
            auth,
            runtime: tokio::runtime::Handle::current(),
        }
    }
}

impl FailureReporter for PrimaryReporter {
    fn report_bind_failure(&self, dn: &str, ip: Option<std::net::IpAddr>) {
        let body = serde_json::json!({ "dn": dn, "ip": ip.map(|i| i.to_string()) });
        let Some(base) = (self.base_url)() else {
            return;
        };
        let url = format!("{}/api/v1/bind-failures", base.trim_end_matches('/'));
        let req = self.client.post(url).json(&body);
        let req = match &self.auth {
            Auth::Token(t) => req.bearer_auth(t),
            Auth::Login(u, p) => req.basic_auth(u, Some(p)),
        };
        // Fire and forget: a login must not wait for the primary.
        self.runtime.spawn(async move {
            match req.send().await {
                Ok(r) if r.status().is_success() => {}
                Ok(r) => {
                    tracing::warn!(status = %r.status(), "primary refused a failed-login report")
                }
                Err(e) => {
                    tracing::warn!(error = %e, "could not report a failed login to the primary")
                }
            }
        });
    }
}
