//! A replica of a compacted primary: it records the primary's boundary and refuses time travel
//! below it (as the primary does), and one restarted behind the boundary catches up instead of
//! reporting a divergence.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use talaan_core::{Directory, Entry, Modification, Principal};
use talaan_replica::{Auth, Config, check_consistency, sync_once};
use talaan_store_redb::RedbStore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const SUFFIX: &str = "dc=example,dc=org";

struct Primary {
    store: Arc<RedbStore>,
    dir: Directory,
    _tmp: tempfile::TempDir,
}

fn primary() -> Primary {
    let tmp = tempfile::tempdir().unwrap();
    let store = Arc::new(RedbStore::open(&tmp.path().join("p.redb")).unwrap());
    let dir = Directory::new(
        store.clone(),
        vec![],
        SUFFIX,
        "cn=admin,dc=example,dc=org",
        "pw",
    )
    .unwrap();
    dir.bootstrap(&[SUFFIX.to_string()]).unwrap();
    Primary {
        store,
        dir,
        _tmp: tmp,
    }
}

fn empty_replica() -> (Arc<Directory>, Arc<RedbStore>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().unwrap();
    let store = Arc::new(RedbStore::open(&tmp.path().join("r.redb")).unwrap());
    let dir = Directory::new(
        store.clone(),
        vec![],
        SUFFIX,
        "cn=admin,dc=example,dc=org",
        "pw",
    )
    .unwrap();
    (Arc::new(dir), store, tmp)
}

fn root() -> Principal {
    Principal::Admin("cn=test".into())
}

fn add(p: &Primary, uid: &str, mail: &str) {
    p.dir
        .add(
            &root(),
            Entry::new(format!("uid={uid},{SUFFIX}"))
                .with("objectClass", &["top", "inetOrgPerson"])
                .with("uid", &[uid])
                .with("cn", &[uid])
                .with("sn", &[uid])
                .with("mail", &[mail]),
        )
        .unwrap();
}

fn set_mail(p: &Primary, uid: &str, mail: &str) {
    p.dir
        .modify(
            &root(),
            &format!("uid={uid},{SUFFIX}"),
            &[Modification::Replace("mail".into(), vec![mail.into()])],
        )
        .unwrap();
}

/// Serves `GET /api/v1/backup?after=&limit=` from the primary's store, with `x-talaan-head` and
/// (unless `old` is set, like a primary from before 0.6.3) `x-talaan-compacted-before`.
async fn serve(store: Arc<RedbStore>, old: Arc<AtomicBool>) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            let (store, old) = (store.clone(), old.clone());
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = s.read(&mut chunk).await.unwrap();
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                let line = String::from_utf8_lossy(&buf)
                    .lines()
                    .next()
                    .unwrap()
                    .to_string();
                let query = line.split(['?', ' ']).nth(2).unwrap_or("");
                let param = |k: &str| -> u64 {
                    query
                        .split('&')
                        .find_map(|kv| kv.strip_prefix(&format!("{k}=")))
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0)
                };
                use talaan_core::EntryStore;
                let events = store
                    .events_after(param("after"), param("limit") as usize)
                    .unwrap();
                let body = serde_json::to_vec(&events).unwrap();
                let mut head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nx-talaan-head: {}\r\nconnection: close\r\n",
                    body.len(),
                    store.head().unwrap()
                );
                if !old.load(Ordering::SeqCst) {
                    head += &format!(
                        "x-talaan-compacted-before: {}\r\n",
                        store.compacted_before().unwrap()
                    );
                }
                s.write_all(head.as_bytes()).await.unwrap();
                s.write_all(b"\r\n").await.unwrap();
                s.write_all(&body).await.unwrap();
            });
        }
    });
    url
}

fn config(url: String, batch: usize) -> Config {
    Config {
        primary_url: url,
        auth: Auth::Token("t".into()),
        poll_interval: Duration::from_millis(10),
        batch,
        long_poll: Duration::ZERO,
    }
}

async fn catch_up(dir: &Arc<Directory>, cfg: &Config, primary: &RedbStore) {
    use talaan_core::EntryStore;
    let client = reqwest::Client::new();
    check_consistency(dir, &client, cfg).await.unwrap();
    while dir.store().head().unwrap() < primary.head().unwrap() {
        sync_once(dir, &client, cfg).await.unwrap();
    }
}

/// Every answer the primary gives from its boundary on, and its refusal just below it.
fn same_answers(primary: &RedbStore, replica: &RedbStore) {
    use talaan_core::EntryStore;
    let before = primary.compacted_before().unwrap();
    assert!(before > 1);
    assert_eq!(
        replica.compacted_before().unwrap(),
        before,
        "the replica records the boundary"
    );
    for s in before..=primary.head().unwrap() {
        let key = |st: &RedbStore| {
            let mut v: Vec<String> = st
                .entries_at(s)
                .unwrap()
                .iter()
                .map(|e| format!("{} {:?}", e.dn, e.get("mail")))
                .collect();
            v.sort();
            v
        };
        assert_eq!(key(replica), key(primary), "entries_at({s})");
    }
    assert!(primary.entries_at(before - 1).is_err());
    assert!(
        replica.entries_at(before - 1).is_err(),
        "the replica must refuse what the primary refuses"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replica_of_a_compacted_primary_refuses_below_its_boundary() {
    use talaan_core::EntryStore;
    let p = primary();
    add(&p, "a", "a1");
    add(&p, "b", "b1");
    set_mail(&p, "a", "a2");
    let cut = p.store.head().unwrap();
    add(&p, "c", "c1");
    set_mail(&p, "a", "a3");
    set_mail(&p, "b", "b2");
    p.store.compact(cut).unwrap();
    // The replica's import boundary (from the gaps it sees) is lower than `cut` here: the
    // header is what makes it refuse exactly what the primary refuses.
    let url = serve(p.store.clone(), Arc::new(AtomicBool::new(false))).await;
    let (dir, store, _t) = empty_replica();
    catch_up(&dir, &config(url, 2), &p.store).await;
    same_answers(&p.store, &store);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replica_restarted_behind_the_boundary_catches_up() {
    use talaan_core::EntryStore;
    let p = primary();
    add(&p, "a", "a1");
    let behind = p.store.head().unwrap(); // the replica stops here; this event will be compacted
    let old = Arc::new(AtomicBool::new(false));
    let url = serve(p.store.clone(), old.clone()).await;
    let (dir, store, _t) = empty_replica();
    catch_up(&dir, &config(url.clone(), 1000), &p.store).await;
    assert_eq!(store.head().unwrap(), behind);

    set_mail(&p, "a", "a2"); // a's newest event below the cutoff: `behind` is dropped
    add(&p, "b", "b1");
    let cut = p.store.head().unwrap();
    set_mail(&p, "a", "a3");
    p.store.compact(cut).unwrap();
    assert!(
        p.store.events_after(behind - 1, 1).unwrap()[0].seq > behind,
        "the test needs the replica's head event compacted away"
    );

    // A restart verifies the head first: it must not report a divergence.
    catch_up(&dir, &config(url, 1000), &p.store).await;
    same_answers(&p.store, &store);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_primary_without_the_header_changes_nothing() {
    use talaan_core::EntryStore;
    let p = primary();
    add(&p, "a", "a1");
    let url = serve(p.store.clone(), Arc::new(AtomicBool::new(true))).await;
    let (dir, store, _t) = empty_replica();
    catch_up(&dir, &config(url, 1000), &p.store).await;
    assert_eq!(store.compacted_before().unwrap(), 0);
    assert_eq!(store.head().unwrap(), p.store.head().unwrap());
}

/// A replica whose log really differs from a compacted primary's is still stopped when the
/// primary compacted past its head: the newest of its events the primary kept is compared.
#[tokio::test(flavor = "multi_thread")]
async fn a_diverged_replica_behind_the_boundary_is_still_stopped() {
    use talaan_core::EntryStore;
    // The replica first follows another primary (q), so its log is not a prefix of p's.
    let q = primary();
    add(&q, "q", "q1");
    let q_url = serve(q.store.clone(), Arc::new(AtomicBool::new(false))).await;
    let (dir, store, _t) = empty_replica();
    catch_up(&dir, &config(q_url, 1000), &q.store).await;
    let head = store.head().unwrap();

    tokio::time::sleep(Duration::from_millis(20)).await; // p's events get other times
    let p = primary();
    add(&p, "a", "a1"); // at the replica's head: compacted away below
    set_mail(&p, "a", "a2");
    add(&p, "b", "b1");
    let cut = p.store.head().unwrap();
    set_mail(&p, "b", "b2");
    p.store.compact(cut).unwrap();
    assert!(head < cut);
    assert!(
        p.store.events_after(head - 1, 1).unwrap()[0].seq > head,
        "the test needs the replica's head event compacted away on p"
    );

    let p_url = serve(p.store.clone(), Arc::new(AtomicBool::new(false))).await;
    let e = check_consistency(&dir, &reqwest::Client::new(), &config(p_url, 1000))
        .await
        .err()
        .map(|e| format!("{e:?}"));
    assert!(
        e.as_deref().is_some_and(|e| e.contains("Diverged")),
        "a different log must still stop the replica, got {e:?}"
    );
    assert_eq!(
        store.compacted_before().unwrap(),
        0,
        "and nothing was recorded"
    );
}
