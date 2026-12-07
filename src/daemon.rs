use std::time::{Duration, Instant};

use tracing::{info, warn};

use crate::config::Config;
use crate::download::{DownloadOrchestrator, FetchOutcome, FetchReason, agave_bootstrap_slot};
use crate::fallback::FallbackManager;
use crate::index::SnapshotIndex;
use crate::metrics::{Metrics, TypeLabel};
use crate::peer::{PeerInfo, PeerManager};
use crate::s3::S3Uploader;
use crate::server::{self, AppState};

/// Run the full daemon: indexer + server + peer manager + auto-fetch + S3.
pub async fn run(config: Config) -> anyhow::Result<()> {
    info!("starting cm daemon");

    let metrics = Metrics::new(config.node.cluster_name.as_deref());
    let index = SnapshotIndex::new(config.node.snapshot_dir.clone());
    index.scan().await?;
    clean_staging(&index).await;
    update_local_metrics(&index, &metrics).await;

    let peer_mgr = PeerManager::new(config.peers.clone(), metrics.clone());

    let orchestrator = DownloadOrchestrator::new(
        config.download.clone(),
        index.clone(),
        peer_mgr.clone(),
        metrics.clone(),
    )
    .with_fallback(fallback_manager(&config));

    let state = AppState {
        index: index.clone(),
        peer_mgr: peer_mgr.clone(),
        metrics: metrics.clone(),
    };

    let api_addr = config.node.listen_addr.clone();
    tokio::spawn(async move {
        if let Err(e) = server::serve_api(state, &api_addr).await {
            tracing::error!(error = %e, "API server failed");
        }
    });

    let metrics_addr = config.node.metrics_addr.clone();
    let metrics_clone = metrics.clone();
    tokio::spawn(async move {
        if let Err(e) = server::serve_metrics(metrics_clone, &metrics_addr).await {
            tracing::error!(error = %e, "metrics server failed");
        }
    });

    let index_watcher = index.clone();
    let metrics_watcher = metrics.clone();
    tokio::spawn(async move {
        run_index_watcher(index_watcher, metrics_watcher).await;
    });

    let peer_mgr_poll = peer_mgr.clone();
    tokio::spawn(async move {
        peer_mgr_poll.poll_loop().await;
    });

    if config.s3.enabled {
        let s3_uploader =
            S3Uploader::new(config.s3.clone(), index.clone(), metrics.clone()).await?;
        tokio::spawn(async move {
            s3_uploader.upload_loop().await;
        });
    }

    if config.auto.enabled {
        let interval = config.auto.check_interval;
        info!(interval_secs = interval.as_secs(), "auto-fetch enabled");
        loop {
            tokio::time::sleep(interval).await;
            match orchestrator.fetch_if_needed().await {
                Ok(FetchOutcome::Downloaded) => {
                    update_local_metrics(&index, &metrics).await;
                    info!("auto-fetch: downloaded new snapshot");
                }
                Ok(_) => {}
                Err(e) => {
                    warn!(error = %e, "auto-fetch failed");
                }
            }
            update_local_metrics(&index, &metrics).await;
        }
    } else {
        info!("auto-fetch disabled, running in serve-only mode");
        std::future::pending::<()>().await;
    }

    Ok(())
}

async fn run_index_watcher(index: SnapshotIndex, metrics: Metrics) {
    loop {
        if let Err(e) = run_index_watch_loop(index.clone(), metrics.clone()).await {
            warn!(error = %e, "inotify watcher restarting");
        }
        update_local_metrics(&index, &metrics).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn run_index_watch_loop(index: SnapshotIndex, metrics: Metrics) -> anyhow::Result<()> {
    let callback_index = index.clone();
    let callback_metrics = metrics.clone();
    index
        .watch_loop_with_rescan(move || {
            let callback_index = callback_index.clone();
            let callback_metrics = callback_metrics.clone();
            async move {
                update_local_metrics(&callback_index, &callback_metrics).await;
            }
        })
        .await
}

#[cfg(test)]
async fn run_index_watcher_once(index: SnapshotIndex, metrics: Metrics) -> anyhow::Result<()> {
    let callback_index = index.clone();
    let callback_metrics = metrics.clone();
    index
        .watch_once_with_rescan(move || {
            let callback_index = callback_index.clone();
            let callback_metrics = callback_metrics.clone();
            async move {
                update_local_metrics(&callback_index, &callback_metrics).await;
            }
        })
        .await
}

/// Sweep stale entries from the staging directory; never fatal.
async fn clean_staging(index: &SnapshotIndex) {
    let bootstrap = agave_bootstrap_slot(&index.list().await);
    if let Err(e) = index.clean_staging(bootstrap).await {
        warn!(error = %e, "failed to clean staging directory");
    }
}

/// The configured external fallback tier, when enabled.
fn fallback_manager(config: &Config) -> Option<FallbackManager> {
    config
        .fallback
        .enabled
        .then(|| FallbackManager::new(config.fallback.clone()))
}

/// Base URL to reach the local daemon's API on the loopback interface.
fn local_daemon_url(listen_addr: &str) -> String {
    let port = listen_addr.rsplit(':').next().unwrap_or("13080");
    let host = listen_addr
        .rsplit_once(':')
        .map(|(h, _)| h)
        .filter(|h| !h.is_empty() && *h != "0.0.0.0" && *h != "[::]" && *h != "::")
        .unwrap_or("127.0.0.1");
    format!("http://{}:{}", host, port)
}

/// Peer state from a locally running daemon, if one answers quickly.
async fn fetch_daemon_peers(listen_addr: &str) -> anyhow::Result<Vec<PeerInfo>> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(1))
        .build()?;
    let url = format!("{}/api/v1/peers", local_daemon_url(listen_addr));
    let peers: Vec<PeerInfo> = client.get(&url).send().await?.json().await?;
    Ok(peers)
}

/// One discovery attempt: reuse the local daemon's warm peer state when it
/// has peers (no wait, includes bandwidth history), otherwise run one poll
/// cycle. Returns the number of known peers.
async fn discover_peers_once(peer_mgr: &PeerManager, listen_addr: &str) -> usize {
    match fetch_daemon_peers(listen_addr).await {
        Ok(peers) if !peers.is_empty() => {
            info!(
                peer_count = peers.len(),
                "using warm peer state from local daemon"
            );
            peer_mgr.hydrate(peers).await;
        }
        _ => {
            info!("no local daemon answering, polling peers directly...");
            peer_mgr.poll_once().await;
        }
    }
    peer_mgr.peer_count().await
}

/// Run `attempt` until it reports at least one peer or `wait` has passed,
/// sleeping `interval` (at least 1s, at most the time left) between
/// attempts. A zero `wait` makes exactly one attempt. Returns the last
/// peer count.
async fn wait_for_peers<F, Fut>(wait: Duration, interval: Duration, mut attempt: F) -> usize
where
    F: FnMut() -> Fut,
    Fut: Future<Output = usize>,
{
    let start = Instant::now();
    let interval = interval.max(MIN_DISCOVERY_RETRY);
    let mut attempts: u32 = 1;
    loop {
        let peer_count = attempt().await;
        let elapsed = start.elapsed();
        if peer_count > 0 || elapsed >= wait {
            if peer_count == 0 && attempts > 1 {
                info!(
                    attempts,
                    waited_secs = elapsed.as_secs(),
                    "peer discovery wait exhausted"
                );
            }
            return peer_count;
        }
        let pause = interval.min(wait - elapsed);
        info!(
            attempt = attempts,
            retry_in_secs = pause.as_secs_f64(),
            remaining_secs = (wait - elapsed).as_secs(),
            "no peers discovered yet, retrying"
        );
        tokio::time::sleep(pause).await;
        attempts += 1;
    }
}

/// Shortest pause between two discovery attempts, so a `poll_interval` of
/// zero cannot spin.
#[cfg(not(test))]
const MIN_DISCOVERY_RETRY: Duration = Duration::from_secs(1);
#[cfg(test)]
const MIN_DISCOVERY_RETRY: Duration = Duration::from_millis(1);

/// One-shot fetch: discover peers (see [`discover_peers_once`]), retrying for
/// up to `peers.discovery_wait` while none are found; then find the best
/// snapshot, download, exit. With the external fallback enabled, peers are
/// not required, so discovery runs once without waiting. With `force`, the
/// freshness gate is bypassed (`min_slots_behind` treated as 0).
pub async fn fetch_once(mut config: Config, force: bool) -> anyhow::Result<()> {
    info!("one-shot snapshot fetch");

    if force {
        info!("--force: bypassing min_slots_behind gate");
        config.download.min_slots_behind = 0;
    }

    let metrics = Metrics::new(config.node.cluster_name.as_deref());
    let index = SnapshotIndex::new(config.node.snapshot_dir.clone());
    index.scan().await?;
    clean_staging(&index).await;

    let peer_mgr = PeerManager::new(config.peers.clone(), metrics.clone());

    let discovery_wait = if config.fallback.enabled {
        Duration::ZERO
    } else {
        config.peers.discovery_wait
    };
    let peer_count = wait_for_peers(discovery_wait, config.peers.poll_interval, || {
        discover_peers_once(&peer_mgr, &config.node.listen_addr)
    })
    .await;
    info!(peer_count, "peer discovery complete");

    if peer_count == 0 && !config.fallback.enabled {
        anyhow::bail!("no peers discovered, cannot fetch");
    }

    let orchestrator =
        DownloadOrchestrator::new(config.download.clone(), index.clone(), peer_mgr, metrics)
            .with_fallback(fallback_manager(&config));

    match orchestrator.fetch_if_needed().await? {
        FetchOutcome::Downloaded => info!("fetch complete: downloaded new snapshot"),
        FetchOutcome::NotNeeded => info!("fetch complete: no download needed"),
        FetchOutcome::Unresolved(FetchReason::TopUp) => {
            info!("fetch complete: no top-up landed, local bootstrap within min_slots_behind")
        }
        FetchOutcome::NoPeers => anyhow::bail!("no peers available, cannot fetch"),
        FetchOutcome::Unresolved(FetchReason::Bootstrap) => {
            anyhow::bail!("fetch failed: no usable local snapshot and no download plan succeeded")
        }
        FetchOutcome::Unresolved(FetchReason::Behind { diff }) => anyhow::bail!(
            "fetch failed: local bootstrap is {diff} slots behind peers and no download plan succeeded"
        ),
    }
    Ok(())
}

/// One-shot S3 upload.
pub async fn upload_once(config: Config) -> anyhow::Result<()> {
    if !config.s3.enabled {
        anyhow::bail!("S3 is not enabled in config");
    }

    let metrics = Metrics::new(config.node.cluster_name.as_deref());
    let index = SnapshotIndex::new(config.node.snapshot_dir.clone());
    index.scan().await?;

    let uploader = S3Uploader::new(config.s3, index, metrics).await?;
    match uploader.upload_best().await? {
        true => info!("upload complete"),
        false => info!("nothing new to upload"),
    }
    Ok(())
}

/// Print daemon status by querying its API.
pub async fn print_status(url: &str) -> anyhow::Result<()> {
    let client = reqwest::Client::new();
    let resp: serde_json::Value = client
        .get(format!("{}/api/v1/status", url))
        .send()
        .await?
        .json()
        .await?;

    println!("{}", serde_json::to_string_pretty(&resp)?);
    Ok(())
}

/// Print peer list by querying the daemon API.
pub async fn print_peers(url: &str) -> anyhow::Result<()> {
    let client = reqwest::Client::new();
    let resp: Vec<crate::peer::PeerInfo> = client
        .get(format!("{}/api/v1/peers", url))
        .send()
        .await?
        .json()
        .await?;

    if resp.is_empty() {
        println!("No peers discovered.");
        return Ok(());
    }

    println!(
        "{:<40} {:>10} {:>10} {:>12} {:>8} {:>8}",
        "PEER", "SLOT", "FILES", "LATENCY", "BW(MB/s)", "ERRORS"
    );
    println!("{}", "-".repeat(90));

    for peer in &resp {
        let slot = peer.highest_slot();
        let files = peer.snapshots.len();
        let latency = peer
            .stats
            .latency_ms
            .map(|l| format!("{:.1}ms", l))
            .unwrap_or_else(|| "-".into());
        let bw = peer
            .stats
            .bandwidth_bps
            .map(|b| format!("{:.1}", b / 1_000_000.0))
            .unwrap_or_else(|| "-".into());

        println!(
            "{:<40} {:>10} {:>10} {:>12} {:>8} {:>8}",
            peer.addr, slot, files, latency, bw, peer.stats.errors
        );
    }

    Ok(())
}

async fn update_local_metrics(index: &SnapshotIndex, metrics: &Metrics) {
    let snaps = index.list().await;
    let full_count = snaps.iter().filter(|s| s.is_full()).count();
    let inc_count = snaps.iter().filter(|s| !s.is_full()).count();

    metrics
        .local_snapshot_count
        .get_or_create(&TypeLabel::new("full"))
        .set(full_count as i64);
    metrics
        .local_snapshot_count
        .get_or_create(&TypeLabel::new("incremental"))
        .set(inc_count as i64);

    if let Some(slot) = snaps.iter().filter(|s| s.is_full()).map(|s| s.slot).max() {
        metrics
            .local_snapshot_slot
            .get_or_create(&TypeLabel::new("full"))
            .set(slot as i64);
    }
    if let Some(slot) = snaps.iter().filter(|s| !s.is_full()).map(|s| s.slot).max() {
        metrics
            .local_snapshot_slot
            .get_or_create(&TypeLabel::new("incremental"))
            .set(slot as i64);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::test_helpers::test_config;

    /// Attempt closure that reports `counts[i]` on the i-th call (0 after the
    /// list runs out) and counts its calls.
    fn scripted_attempts(
        counts: Vec<usize>,
    ) -> (Arc<AtomicUsize>, impl FnMut() -> std::future::Ready<usize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let attempt = move || {
            let i = seen.fetch_add(1, Ordering::SeqCst);
            std::future::ready(counts.get(i).copied().unwrap_or(0))
        };
        (calls, attempt)
    }

    #[tokio::test]
    async fn wait_for_peers_returns_when_a_later_attempt_finds_peers() {
        let (calls, attempt) = scripted_attempts(vec![0, 0, 3]);
        let start = Instant::now();
        let count =
            wait_for_peers(Duration::from_secs(10), Duration::from_millis(50), attempt).await;
        assert_eq!(count, 3);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(start.elapsed() >= Duration::from_millis(100));
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn wait_for_peers_gives_up_at_deadline() {
        let (calls, attempt) = scripted_attempts(vec![]);
        let start = Instant::now();
        let count = wait_for_peers(
            Duration::from_millis(300),
            Duration::from_millis(50),
            attempt,
        )
        .await;
        assert_eq!(count, 0);
        assert!(start.elapsed() >= Duration::from_millis(300));
        assert!(start.elapsed() < Duration::from_secs(5));
        assert!(calls.load(Ordering::SeqCst) >= 2);
    }

    #[tokio::test]
    async fn wait_for_peers_zero_wait_makes_one_attempt() {
        let (calls, attempt) = scripted_attempts(vec![]);
        let count = wait_for_peers(Duration::ZERO, Duration::from_secs(60), attempt).await;
        assert_eq!(count, 0);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn fetch_once_without_peers_fails_at_once_with_zero_wait() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path(), vec![]);
        config.peers.discovery_wait = Duration::ZERO;
        let start = Instant::now();
        let err = fetch_once(config, false).await.unwrap_err();
        assert_eq!(err.to_string(), "no peers discovered, cannot fetch");
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn fetch_once_without_peers_fails_after_discovery_wait() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path(), vec![]);
        config.peers.discovery_wait = Duration::from_millis(500);
        config.peers.poll_interval = Duration::from_millis(100);
        let start = Instant::now();
        let err = fetch_once(config, false).await.unwrap_err();
        assert_eq!(err.to_string(), "no peers discovered, cannot fetch");
        assert!(start.elapsed() >= Duration::from_millis(500));
    }

    #[test]
    fn local_daemon_url_maps_wildcard_binds_to_loopback() {
        assert_eq!(local_daemon_url("0.0.0.0:13080"), "http://127.0.0.1:13080");
        assert_eq!(local_daemon_url("[::]:13080"), "http://127.0.0.1:13080");
        assert_eq!(local_daemon_url("10.0.0.1:9000"), "http://10.0.0.1:9000");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn watcher_refreshes_local_metrics_after_external_snapshot_creation() {
        let dir = tempfile::tempdir().unwrap();
        let index = SnapshotIndex::new(dir.path().to_path_buf());
        let metrics = Metrics::new(None);

        index.scan().await.unwrap();
        update_local_metrics(&index, &metrics).await;

        let watcher = tokio::spawn(run_index_watcher_once(index.clone(), metrics.clone()));
        tokio::time::sleep(Duration::from_millis(100)).await;

        std::fs::write(dir.path().join("snapshot-100-hash.tar.zst"), b"snapshot").unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let encoded = metrics.encode();
            if encoded.contains("cm_local_snapshot_slot{type=\"full\"} 100") {
                break;
            }

            assert!(
                Instant::now() < deadline,
                "watcher did not refresh full snapshot metric after external snapshot creation; metrics:\n{encoded}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        watcher.await.unwrap().unwrap();
    }
}
