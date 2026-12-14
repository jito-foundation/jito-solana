use {
    crate::{bam_dependencies::BamConnectionState, tonic_endpoint::endpoint_from_url},
    arc_swap::ArcSwap,
    chrono::{DateTime, Utc},
    futures::{StreamExt, stream},
    jito_protos::proto::bam_api::{ConfigRequest, bam_node_api_client::BamNodeApiClient},
    rand::{Rng, rng, seq::SliceRandom},
    reqwest::Url,
    serde::{Deserialize, Deserializer},
    solana_cluster_type::ClusterType,
    solana_metrics::{datapoint_info, datapoint_warn},
    std::{
        net::{IpAddr, SocketAddr},
        sync::{
            Arc, Mutex, MutexGuard,
            atomic::{AtomicU8, Ordering},
        },
        time::{Duration, Instant},
    },
    tokio::{runtime, task::JoinHandle, time::timeout},
};

const RESYNC_INTERVAL_LIVE: Duration = Duration::from_secs(60);

const RESYNC_INTERVAL_STALLED: Duration = Duration::from_secs(2);

// Must outlast the worst-case BamManager connection attempt of 16 seconds.
const CONNECT_GRACE: Duration = Duration::from_secs(20);

const PROBE_FANOUT: usize = 32;

const PROBE_SAMPLES: usize = 3;

const PROBE_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);

// BAM nodes disconnect validators whose mean RTT exceeds this.
const MAX_NODE_RTT: Duration = Duration::from_millis(30);

const PROBE_REQUEST_TIMEOUT: Duration = MAX_NODE_RTT.saturating_mul(2);

const PROBE_ROUND_BUDGET: Duration = Duration::from_secs(10);

// Avoid probing every poll when no node is usable.
const PROBE_COOLDOWN: Duration = Duration::from_secs(30);

const FETCH_TIMEOUT: Duration = Duration::from_secs(5);

const POLL_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Deserialize)]
struct ServedNodes {
    #[serde(default, deserialize_with = "lenient_rfc3339")]
    generated_at: Option<DateTime<Utc>>,
    nodes: Vec<ServedNode>,
}

// An invalid generated_at should not prevent loading the node list.
fn lenient_rfc3339<'de, D>(deserializer: D) -> Result<Option<DateTime<Utc>>, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)
        .unwrap_or_default()
        .and_then(|raw| DateTime::parse_from_rfc3339(&raw).ok())
        .map(|parsed| parsed.with_timezone(&Utc)))
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct ServedNode {
    ip: IpAddr,
    grpc_port: u16,
    region: String,
}

impl ServedNode {
    fn url(&self) -> String {
        format!("https://{}", SocketAddr::new(self.ip, self.grpc_port))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RankedNode {
    url: String,
    region: String,
    rtt_us: u64,
}

pub fn is_registry_url(url: &Url) -> bool {
    url.path() != "/"
}

pub fn default_registry_url(cluster: ClusterType) -> Option<&'static str> {
    match cluster {
        ClusterType::MainnetBeta => Some("https://mainnet.registry.bam.jito.wtf/v1/nodes"),
        ClusterType::Testnet => Some("https://testnet.registry.bam.jito.wtf/v1/nodes"),
        ClusterType::Devnet | ClusterType::Development => None,
    }
}

struct RegistryFollower {
    http_client: reqwest::Client,
    direct: Option<String>,
    registry_url: String,
    // Retain the last successful registry response across fetch failures.
    registry_nodes: Vec<ServedNode>,
    ranked: Vec<RankedNode>,
    cursor: usize,
    resync_at: Instant,
    probe_at: Instant,
    stalled_since: Instant,
    scheduled: bool,
}

impl RegistryFollower {
    fn new(registry_url: String, direct: Option<String>) -> Option<Self> {
        let http_client = reqwest::Client::builder()
            .timeout(FETCH_TIMEOUT)
            .build()
            .inspect_err(|err| error!("Failed to build BAM discovery http client: {err}"))
            .ok()?;
        let now = Instant::now();
        Some(Self {
            http_client,
            direct,
            registry_url,
            registry_nodes: Vec::new(),
            ranked: Vec::new(),
            cursor: 0,
            resync_at: now,
            probe_at: now,
            stalled_since: now,
            scheduled: true,
        })
    }

    async fn refresh(&mut self, bam_enabled: &AtomicU8, scheduled: bool) {
        if self.direct.is_some() {
            return;
        }
        let now = Instant::now();

        if now >= self.resync_at {
            if let Some(served) = BamDiscovery::fetch(&self.http_client, &self.registry_url).await
                && served.nodes != self.registry_nodes
            {
                self.registry_nodes = served.nodes;
                self.ranked.clear();
                self.cursor = 0;
                self.probe_at = now;
            }
            // Schedule next resync with some added jitter.
            self.resync_at =
                now + rng().random_range(RESYNC_INTERVAL_LIVE / 2..=RESYNC_INTERVAL_LIVE);
        }
        // An unscheduled validator is disconnected by design, not stalled.
        if scheduled {
            self.resync_at = BamDiscovery::resync_deadline(
                BamDiscovery::connection_state(bam_enabled),
                self.resync_at,
                now,
            );
        }

        if self.ranked.is_empty() && !self.registry_nodes.is_empty() && now >= self.probe_at {
            self.probe_at = now + PROBE_COOLDOWN;
            self.ranked = BamDiscovery::probe_and_rank(&self.registry_nodes).await;
            self.cursor = 0;
        }
    }

    // BAM nodes refuse validators that lead no slot this epoch, such as a hot spare before its
    // identity swap. Each refusal would fail over to the next node, so publish nothing until the
    // identity is scheduled, then start from the best node.
    fn select(
        &mut self,
        bam_url: &ArcSwap<Option<String>>,
        bam_enabled: &AtomicU8,
        selection_lock: &Mutex<()>,
        scheduled: bool,
    ) {
        // BamManager goes live under this lock, so it cannot go live between the state read below
        // and a publish.
        let _selection = selection_lock.lock().unwrap();
        if scheduled != self.scheduled {
            self.scheduled = scheduled;
            if scheduled {
                info!("BAM discovery: identity is on the leader schedule, selecting a node");
            } else {
                info!("BAM discovery: identity is not on the leader schedule, not connecting");
            }
        }
        if !scheduled {
            self.cursor = 0;
            if bam_url.load().is_some() {
                bam_url.store(Arc::new(None));
            }
            return;
        }

        let state = BamDiscovery::connection_state(bam_enabled);
        self.stalled_since = BamDiscovery::stall_since(state, self.stalled_since);
        let stuck = self.stalled_since.elapsed() >= CONNECT_GRACE;

        if let Some(direct) = &self.direct {
            if BamDiscovery::publish(bam_url, direct) {
                info!("BAM discovery selected configured node {direct}");
                self.stalled_since = Instant::now();
            } else if stuck {
                info!(
                    "BAM discovery: {direct} did not connect within {CONNECT_GRACE:?}, falling \
                     back to registry {}",
                    self.registry_url
                );
                self.direct = None;
                self.resync_at = Instant::now();
                self.probe_at = self.resync_at;
            }
            return;
        }

        // A node can answer the probe and still refuse the scheduler stream.
        let current_url = bam_url.load_full();
        if stuck && BamDiscovery::on_pick(current_url.as_deref(), &self.ranked, self.cursor) {
            self.cursor = BamDiscovery::advance(self.cursor, self.ranked.len());
            if self.cursor == 0 {
                self.ranked.clear();
            }
        }

        if (stuck || BamDiscovery::needs_pick(state, current_url.as_deref(), &self.registry_nodes))
            && let Some(node) = self.ranked.get(self.cursor)
            && BamDiscovery::publish_node(bam_url, node)
        {
            self.stalled_since = Instant::now();
        }
    }
}

/// Discovery is the process of fetching, probing, and selecting
/// the nearest BAM node (lowest RTT) to the validator.
pub struct BamDiscovery {
    selected_url: Arc<ArcSwap<Option<String>>>,
    selection_lock: Arc<Mutex<()>>,
    task: JoinHandle<()>,
}

impl BamDiscovery {
    pub fn new(
        configured_url: &Option<String>,
        fallback_registry: Option<&str>,
        bam_enabled: Arc<AtomicU8>,
        on_leader_schedule: impl Fn() -> bool + Send + 'static,
        runtime: &runtime::Handle,
    ) -> Option<Self> {
        let (registry_url, direct) = Self::follow(configured_url, fallback_registry)?;
        match &direct {
            Some(direct) => info!(
                "BAM discovery connecting to {direct}, falling back to registry {registry_url} if \
                 it does not connect"
            ),
            None => info!("BAM discovery following registry {registry_url}"),
        }
        // Building the HTTP client loads the native root store; keep that off the runtime.
        let follower = RegistryFollower::new(registry_url, direct);

        let selected_url = Arc::new(ArcSwap::from_pointee(None));
        let selection_lock = Arc::new(Mutex::new(()));
        let task = runtime.spawn({
            let selected_url = selected_url.clone();
            let selection_lock = selection_lock.clone();
            async move {
                let Some(mut follower) = follower else {
                    return;
                };
                loop {
                    // Fetching and probing can take seconds, so check the schedule again after.
                    follower.refresh(&bam_enabled, on_leader_schedule()).await;
                    follower.select(
                        &selected_url,
                        &bam_enabled,
                        &selection_lock,
                        on_leader_schedule(),
                    );
                    tokio::time::sleep(POLL_INTERVAL).await;
                }
            }
        });

        Some(Self {
            selected_url,
            selection_lock,
            task,
        })
    }

    pub fn selected_url(&self) -> Arc<Option<String>> {
        self.selected_url.load_full()
    }

    // Held while checking the selected url and going live, so discovery cannot publish a new pick
    // in between.
    pub fn lock_selection(&self) -> MutexGuard<'_, ()> {
        self.selection_lock.lock().unwrap()
    }

    fn follow(
        configured: &Option<String>,
        fallback_registry: Option<&str>,
    ) -> Option<(String, Option<String>)> {
        let raw = configured.as_deref()?;
        match Url::parse(raw) {
            Ok(url) if is_registry_url(&url) => Some((raw.to_owned(), None)),
            Ok(_) => fallback_registry.map(|registry| (registry.to_owned(), Some(raw.to_owned()))),
            Err(err) => {
                error!("BAM url {raw} does not parse, discovery idle: {err}");
                None
            }
        }
    }

    fn connection_state(bam_enabled: &AtomicU8) -> BamConnectionState {
        BamConnectionState::from_u8(bam_enabled.load(Ordering::Acquire))
    }

    // We define a "live" connection as a connection who's state is past
    // 'Connecting'. This is used to determine whether a successful connection
    // has been established to a selected BAM node.
    fn is_live(state: BamConnectionState) -> bool {
        state as u8 > BamConnectionState::Connecting as u8
    }

    fn resync_deadline(state: BamConnectionState, resync_at: Instant, now: Instant) -> Instant {
        if Self::is_live(state) {
            resync_at
        } else {
            resync_at.min(now + RESYNC_INTERVAL_STALLED)
        }
    }

    // Preserve the initial failure time across BamManager connection retries.
    fn stall_since(state: BamConnectionState, stalled_since: Instant) -> Instant {
        if Self::is_live(state) {
            Instant::now()
        } else {
            stalled_since
        }
    }

    // Checks the registry's list rather than the ranking, since a node that missed a probe is
    // still listed. A node leaves the list once it stops accepting (unhealthy, maintenance,
    // shutdown), but keeps live sessions through the validator's leader slots, so keep a live
    // pick until the session ends. This relies on the node closing each session outside the
    // leader window (maintenance at most 10 minutes); a node that keeps a session open after it
    // is delisted keeps this validator.
    fn needs_pick(
        state: BamConnectionState,
        current_url: Option<&str>,
        nodes: &[ServedNode],
    ) -> bool {
        match current_url {
            None => true,
            Some(url) => !Self::is_live(state) && !nodes.iter().any(|node| node.url() == url),
        }
    }

    // A rebuilt ranking must publish its best node before advancing the cursor.
    fn on_pick(current_url: Option<&str>, ranked: &[RankedNode], cursor: usize) -> bool {
        ranked
            .get(cursor)
            .is_some_and(|node| current_url == Some(node.url.as_str()))
    }

    fn advance(cursor: usize, len: usize) -> usize {
        (cursor + 1) % len.max(1)
    }

    fn publish(bam_url: &ArcSwap<Option<String>>, url: &str) -> bool {
        if bam_url.load().as_deref() == Some(url) {
            return false;
        }
        bam_url.store(Arc::new(Some(url.to_owned())));
        true
    }

    fn publish_node(bam_url: &ArcSwap<Option<String>>, node: &RankedNode) -> bool {
        if !Self::publish(bam_url, &node.url) {
            return false;
        }
        info!(
            "BAM discovery selected {} ({}, {}us)",
            node.url, node.region, node.rtt_us
        );
        datapoint_info!(
            "bam_discovery-selected",
            ("url", node.url.clone(), String),
            ("region", node.region.clone(), String),
            ("rtt_us", node.rtt_us as i64, i64),
        );
        true
    }

    async fn fetch(http_client: &reqwest::Client, registry_url: &str) -> Option<ServedNodes> {
        let response = async {
            http_client
                .get(registry_url)
                .send()
                .await?
                .error_for_status()?
                .json::<ServedNodes>()
                .await
        }
        .await;

        let mut served = match response {
            Ok(served) => served,
            Err(err) => {
                datapoint_warn!(
                    "bam_discovery-fetch_failed",
                    ("registry_url", registry_url, String),
                    ("err", crate::proxy::error_chain(&err), String),
                );
                return None;
            }
        };

        served.nodes = Self::unique_nodes(served.nodes);
        if served.nodes.is_empty() {
            datapoint_warn!("bam_discovery-empty_node_list", ("count", 1, i64));
            return None;
        }

        let age_secs = served
            .generated_at
            .map(|generated_at| Utc::now().signed_duration_since(generated_at).num_seconds());
        datapoint_info!(
            "bam_discovery-node_list",
            ("nodes", served.nodes.len() as i64, i64),
            ("age_s", age_secs, Option<i64>),
        );

        Some(served)
    }

    fn unique_nodes(mut nodes: Vec<ServedNode>) -> Vec<ServedNode> {
        nodes.sort_by_key(|node| (node.ip, node.grpc_port));
        nodes.dedup_by_key(|node| (node.ip, node.grpc_port));
        nodes
    }

    async fn probe_and_rank(nodes: &[ServedNode]) -> Vec<RankedNode> {
        // Shuffle so that if a probe round is cut short,
        // it's not always dropping the same set of nodes.
        let mut pool = nodes.to_vec();
        pool.shuffle(&mut rng());

        let started = Instant::now();
        let mut ranked = stream::iter(&pool)
            .map(Self::probe)
            .buffer_unordered(PROBE_FANOUT)
            .filter_map(std::future::ready)
            // We bound the probe so that we cannot stall on one or more failures.
            .take_until(tokio::time::sleep(PROBE_ROUND_BUDGET))
            .collect::<Vec<_>>()
            .await;
        if started.elapsed() >= PROBE_ROUND_BUDGET {
            warn!(
                "BAM probe round hit its {PROBE_ROUND_BUDGET:?} budget, ranking the {} nodes that \
                 answered",
                ranked.len()
            );
            datapoint_warn!("bam_discovery-probe_round_timeout", ("count", 1, i64));
        }
        ranked.sort_unstable_by_key(|node| node.rtt_us);
        let usable = ranked.partition_point(Self::is_usable);

        info!(
            "BAM probe round: {}/{} nodes answered, {usable} within {MAX_NODE_RTT:?}\n{}",
            ranked.len(),
            pool.len(),
            Self::format_probe_table(&pool, &ranked)
        );

        datapoint_info!(
            "bam_discovery-probe_round",
            ("probed", pool.len() as i64, i64),
            ("responded", ranked.len() as i64, i64),
            ("usable", usable as i64, i64),
        );
        ranked.truncate(usable);
        ranked
    }

    fn is_usable(node: &RankedNode) -> bool {
        Duration::from_micros(node.rtt_us) <= MAX_NODE_RTT
    }

    fn format_probe_table(pool: &[ServedNode], ranked: &[RankedNode]) -> String {
        let header = format!(
            "{:>4}  {:<30}  {:<24}  {:>10}",
            "rank", "url", "region", "rtt"
        );
        let responded = ranked.iter().enumerate().map(|(index, node)| {
            let rank = if Self::is_usable(node) {
                (index + 1).to_string()
            } else {
                "-".to_string()
            };
            format!(
                "{:>4}  {:<30}  {:<24}  {:>8.2}ms",
                rank,
                node.url,
                node.region,
                node.rtt_us as f64 / 1_000.0
            )
        });
        let silent = pool
            .iter()
            .filter(|node| !ranked.iter().any(|entry| entry.url == node.url()))
            .map(|node| {
                format!(
                    "{:>4}  {:<30}  {:<24}  {:>10}",
                    "-",
                    node.url(),
                    node.region,
                    "no answer"
                )
            });

        std::iter::once(header)
            .chain(responded)
            .chain(silent)
            .collect::<Vec<_>>()
            .join("\n")
    }

    // Reuse one channel so the RTT samples exclude the TLS handshake.
    async fn probe(node: &ServedNode) -> Option<RankedNode> {
        let url = node.url();
        // A TLS endpoint reads the native root store; keep that off the BAM runtime's workers.
        let endpoint = tokio::task::spawn_blocking({
            let url = url.clone();
            move || endpoint_from_url(&url)
        })
        .await
        .ok()?
        .ok()?
        .timeout(PROBE_REQUEST_TIMEOUT);
        let channel = timeout(PROBE_CONNECT_TIMEOUT, endpoint.connect())
            .await
            .ok()?
            .ok()?;
        let mut client = BamNodeApiClient::new(channel);

        let mut best_us = u64::MAX;
        for _ in 0..PROBE_SAMPLES {
            let started = Instant::now();
            if client.get_builder_config(ConfigRequest {}).await.is_ok() {
                best_us = best_us.min(started.elapsed().as_micros() as u64);
            }
        }

        (best_us != u64::MAX).then(|| RankedNode {
            url,
            region: node.region.clone(),
            rtt_us: best_us,
        })
    }
}

impl Drop for BamDiscovery {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(test)]
mod tests {
    use {super::*, test_case::test_case};

    // Keep this fixture in sync with the registry's snapshot test.
    const GOLDEN_NODE: &str = r#"{"ip":"203.0.113.1","grpc_port":50056,"region":"fra"}"#;

    #[test]
    fn test_deserialize_ignores_unknown_fields() {
        let json = r#"{"ip":"203.0.113.1","grpc_port":50056,"region":"fra","added_later":true}"#;
        let node: ServedNode = serde_json::from_str(json).unwrap();
        assert_eq!(node.grpc_port, 50056);
    }

    #[test]
    fn test_deserialize_served_nodes() {
        let json = format!(r#"{{"generated_at":"2026-09-09T12:34:56Z","nodes":[{GOLDEN_NODE}]}}"#);
        let served: ServedNodes = serde_json::from_str(&json).unwrap();
        assert_eq!(
            served.generated_at,
            Some("2026-09-09T12:34:56Z".parse::<DateTime<Utc>>().unwrap()),
        );
        assert_eq!(served.nodes, [served_node("203.0.113.1")]);
    }

    #[test_case(r#""generated_at":"not-a-timestamp","# ; "malformed")]
    #[test_case(r#""generated_at":null,"# ; "null")]
    #[test_case(r#""generated_at":1757419200,"# ; "unix seconds")]
    #[test_case("" ; "absent")]
    fn test_deserialize_tolerates_bad_generated_at(generated_at: &str) {
        let json = format!(r#"{{{generated_at}"nodes":[{GOLDEN_NODE}]}}"#);
        let served: ServedNodes = serde_json::from_str(&json).unwrap();
        assert_eq!(served.generated_at, None);
        assert_eq!(served.nodes.len(), 1);
    }

    fn ranked_node(ip: &str) -> RankedNode {
        RankedNode {
            url: format!("https://{ip}:50056"),
            region: "fra".to_string(),
            rtt_us: 4_200,
        }
    }

    fn served_node(ip: &str) -> ServedNode {
        ServedNode {
            ip: ip.parse().unwrap(),
            grpc_port: 50056,
            region: "fra".to_string(),
        }
    }

    #[test]
    fn test_unique_nodes_drops_duplicate_endpoints() {
        let a = served_node("203.0.113.1");
        let b = served_node("203.0.113.2");
        let relabeled_a = ServedNode {
            region: "ams".to_string(),
            ..a.clone()
        };
        assert_eq!(
            BamDiscovery::unique_nodes(vec![a.clone(), b.clone(), relabeled_a, a.clone()]),
            vec![a.clone(), b.clone()]
        );
        assert_eq!(
            BamDiscovery::unique_nodes(vec![b.clone(), a.clone()]),
            BamDiscovery::unique_nodes(vec![a, b])
        );
    }

    #[test_case(30_000, true ; "at the limit")]
    #[test_case(30_001, false ; "above the limit")]
    fn test_is_usable(rtt_us: u64, usable: bool) {
        let node = RankedNode {
            rtt_us,
            ..ranked_node("203.0.113.1")
        };
        assert_eq!(BamDiscovery::is_usable(&node), usable);
    }

    const DROPPED: Option<&str> = Some("https://203.0.113.9:50056");
    const SERVED: Option<&str> = Some("https://203.0.113.1:50056");

    #[test_case(BamConnectionState::Disconnected, DROPPED, true ; "disconnected re-picks a dropped node")]
    #[test_case(BamConnectionState::Connecting, DROPPED, true ; "connecting re-picks a dropped node")]
    #[test_case(BamConnectionState::DrainingBlockEngine, DROPPED, false ; "draining keeps a dropped node")]
    #[test_case(BamConnectionState::BlockEngineDrained, DROPPED, false ; "drained keeps a dropped node")]
    #[test_case(BamConnectionState::Connected, DROPPED, false ; "connected keeps a dropped node")]
    #[test_case(BamConnectionState::Disconnected, SERVED, false ; "disconnected keeps a served node")]
    #[test_case(BamConnectionState::Connected, SERVED, false ; "connected keeps a served node")]
    #[test_case(BamConnectionState::Disconnected, None, true ; "disconnected with nothing published")]
    #[test_case(BamConnectionState::Connected, None, true ; "connected with nothing published")]
    fn test_needs_pick(state: BamConnectionState, current_url: Option<&str>, expected: bool) {
        let served = [served_node("203.0.113.1")];
        assert_eq!(
            BamDiscovery::needs_pick(state, current_url, &served),
            expected
        );
    }

    // BamManager alternates between these states when connection succeeds but the
    // health check fails. Resetting the timer would prevent failover.
    #[test]
    fn test_stall_survives_connect_retry_churn() {
        let began = Instant::now().checked_sub(CONNECT_GRACE).unwrap();
        let stalled_since = [
            BamConnectionState::Connecting,
            BamConnectionState::Disconnected,
        ]
        .iter()
        .cycle()
        .take(20)
        .fold(began, |since, state| {
            BamDiscovery::stall_since(*state, since)
        });

        assert_eq!(stalled_since, began);
        assert!(stalled_since.elapsed() >= CONNECT_GRACE);
    }

    #[test_case(BamConnectionState::Disconnected, false ; "disconnected")]
    #[test_case(BamConnectionState::Connecting, false ; "connecting")]
    #[test_case(BamConnectionState::DrainingBlockEngine, true ; "draining")]
    #[test_case(BamConnectionState::BlockEngineDrained, true ; "drained")]
    #[test_case(BamConnectionState::Connected, true ; "connected")]
    fn test_is_live(state: BamConnectionState, expected: bool) {
        assert_eq!(BamDiscovery::is_live(state), expected);
    }

    #[test_case(BamConnectionState::Connected, RESYNC_INTERVAL_LIVE, RESYNC_INTERVAL_LIVE ; "live")]
    #[test_case(BamConnectionState::Disconnected, RESYNC_INTERVAL_LIVE, RESYNC_INTERVAL_STALLED ; "stalled")]
    #[test_case(BamConnectionState::Disconnected, Duration::ZERO, Duration::ZERO ; "stalled keeps an earlier deadline")]
    fn test_resync_deadline(state: BamConnectionState, resync_in: Duration, expected: Duration) {
        let now = Instant::now();
        let resync_at = BamDiscovery::resync_deadline(state, now + resync_in, now);
        assert_eq!(resync_at, now + expected);
    }

    #[test]
    fn test_stall_clears_once_the_session_is_live() {
        let began = Instant::now().checked_sub(CONNECT_GRACE).unwrap();
        let cleared = BamDiscovery::stall_since(BamConnectionState::Connected, began);
        assert!(cleared > began && cleared.elapsed() < CONNECT_GRACE);
    }

    #[test_case("https://registry.jito.wtf/nodes", true ; "path is a node list")]
    #[test_case("https://203.0.113.1:50056", false ; "bare host is one node")]
    #[test_case("https://203.0.113.1:50056/", false ; "trailing slash is one node")]
    fn test_is_registry_url(url: &str, expected: bool) {
        assert_eq!(is_registry_url(&Url::parse(url).unwrap()), expected);
    }

    const FALLBACK: Option<&str> = Some("http://127.0.0.1:1/nodes");

    #[test_case(Some("https://203.0.113.1:50056"), None, false ; "direct node without a fallback")]
    #[test_case(Some("https://203.0.113.1:50056"), FALLBACK, true ; "direct node with a fallback")]
    #[test_case(None, FALLBACK, false ; "no url")]
    #[test_case(Some("not a url"), FALLBACK, false ; "unparseable url")]
    #[test_case(Some("http://127.0.0.1:1/nodes"), None, true ; "registry")]
    fn test_discovery_runs_for_a_registry_or_a_fallback(
        configured: Option<&str>,
        fallback_registry: Option<&str>,
        runs: bool,
    ) {
        let runtime = runtime::Runtime::new().unwrap();
        let discovery = BamDiscovery::new(
            &configured.map(str::to_owned),
            fallback_registry,
            Arc::new(AtomicU8::new(BamConnectionState::Disconnected as u8)),
            || true,
            runtime.handle(),
        );

        assert_eq!(discovery.is_some(), runs);
        assert_eq!(runtime.metrics().num_alive_tasks() > 0, runs);
    }

    #[test]
    fn test_dropping_discovery_stops_its_task() {
        let runtime = runtime::Runtime::new().unwrap();
        let discovery = BamDiscovery::new(
            &Some("http://127.0.0.1:1/nodes".to_string()),
            None,
            Arc::new(AtomicU8::new(BamConnectionState::Disconnected as u8)),
            || true,
            runtime.handle(),
        )
        .unwrap();
        let selected_url = discovery.selected_url.clone();

        drop(discovery);

        let deadline = Instant::now() + Duration::from_secs(1);
        while Arc::strong_count(&selected_url) > 1 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(Arc::strong_count(&selected_url), 1);
    }

    // After a re-probe the cursor is back at the best node while the published URL is still the
    // last node tried. Advancing then would skip the best node.
    #[test_case(&["203.0.113.1", "203.0.113.2"], &[("https://203.0.113.9:50056", false), ("https://203.0.113.1:50056", true)] ; "test_rebuilt_ranking_is_not_the_current_pick")]
    #[test_case(&[], &[("https://203.0.113.1:50056", false)] ; "test_empty_ranking_has_no_pick")]
    fn test_on_pick(ranked_ips: &[&str], picks: &[(&str, bool)]) {
        let ranked: Vec<_> = ranked_ips.iter().map(|ip| ranked_node(ip)).collect();
        for (url, expected) in picks {
            assert_eq!(BamDiscovery::on_pick(Some(url), &ranked, 0), *expected);
        }
    }

    #[test_case(&[(0, 3, 1), (1, 3, 2)] ; "test_advance_steps_through_the_ranking")]
    #[test_case(&[(2, 3, 0), (0, 1, 0)] ; "test_advance_wraps_at_the_end_of_the_ranking")]
    #[test_case(&[(0, 0, 0)] ; "test_advance_on_an_empty_ranking_does_not_panic")]
    fn test_advance(steps: &[(usize, usize, usize)]) {
        for &(cursor, len, expected) in steps {
            assert_eq!(BamDiscovery::advance(cursor, len), expected);
        }
    }

    #[test_case(None ; "test_publish_stores_the_selected_url")]
    #[test_case(Some("https://203.0.113.9:50056") ; "test_publish_replaces_a_different_url")]
    fn test_publish_stores_the_url(current_url: Option<&str>) {
        let bam_url = ArcSwap::from_pointee(current_url.map(str::to_string));
        BamDiscovery::publish_node(&bam_url, &ranked_node("203.0.113.1"));
        assert_eq!(
            bam_url.load_full().as_deref(),
            Some("https://203.0.113.1:50056"),
        );
    }

    #[test]
    fn test_publish_leaves_an_unchanged_url_untouched() {
        let bam_url = ArcSwap::from_pointee(Some("https://203.0.113.1:50056".to_string()));
        let before = bam_url.load_full();
        BamDiscovery::publish_node(&bam_url, &ranked_node("203.0.113.1"));
        assert!(Arc::ptr_eq(&before, &bam_url.load_full()));
    }

    fn ranked_follower(ips: &[&str]) -> RegistryFollower {
        let mut follower =
            RegistryFollower::new("http://127.0.0.1:1/nodes".to_string(), None).unwrap();
        follower.registry_nodes = ips.iter().map(|ip| served_node(ip)).collect();
        follower.ranked = ips.iter().map(|ip| ranked_node(ip)).collect();
        follower
    }

    // Each select runs after BamManager has failed to connect for longer than the grace period.
    fn select_after_failed_connect(
        follower: &mut RegistryFollower,
        bam_url: &ArcSwap<Option<String>>,
        scheduled: bool,
    ) -> Option<String> {
        follower.stalled_since = Instant::now().checked_sub(CONNECT_GRACE).unwrap();
        follower.select(
            bam_url,
            &AtomicU8::new(BamConnectionState::Disconnected as u8),
            &Mutex::new(()),
            scheduled,
        );
        (*bam_url.load_full()).clone()
    }

    const BEST: &str = "https://203.0.113.1:50056";
    const SECOND: &str = "https://203.0.113.2:50056";

    #[test]
    fn test_selection_follows_the_leader_schedule() {
        let mut follower = ranked_follower(&["203.0.113.1", "203.0.113.2", "203.0.113.3"]);
        let bam_url = ArcSwap::from_pointee(None);
        let mut select =
            |scheduled| select_after_failed_connect(&mut follower, &bam_url, scheduled);

        // An unscheduled validator publishes nothing and stays on the best node.
        for _ in 0..5 {
            assert_eq!(select(false), None);
        }
        assert_eq!(select(true).as_deref(), Some(BEST));
        assert_eq!(select(true).as_deref(), Some(SECOND));

        // Leaving the schedule drops the pick and rewinds to the best node.
        assert_eq!(select(false), None);
        assert_eq!(select(true).as_deref(), Some(BEST));
    }

    const DIRECT: &str = "http://ams.mainnet.bam.jito.wtf:50055";

    fn direct_follower(ips: &[&str]) -> RegistryFollower {
        let mut follower = ranked_follower(ips);
        follower.direct = Some(DIRECT.to_string());
        follower
    }

    #[test]
    fn test_direct_node_is_published_while_it_is_not_stuck() {
        let mut follower = direct_follower(&["203.0.113.1"]);
        let bam_url = ArcSwap::from_pointee(None);
        for _ in 0..5 {
            follower.select(
                &bam_url,
                &AtomicU8::new(BamConnectionState::Disconnected as u8),
                &Mutex::new(()),
                true,
            );
            assert_eq!(bam_url.load_full().as_deref(), Some(DIRECT));
        }
    }

    #[test]
    fn test_stuck_direct_node_falls_back_to_the_registry() {
        let mut follower = direct_follower(&["203.0.113.1", "203.0.113.2"]);
        let bam_url = ArcSwap::from_pointee(None);
        let picks: Vec<_> = (0..3)
            .map(|_| select_after_failed_connect(&mut follower, &bam_url, true))
            .collect();
        assert_eq!(picks[0].as_deref(), Some(DIRECT));
        assert_eq!(picks[2].as_deref(), Some(BEST));
    }

    #[test]
    fn test_unscheduled_direct_node_never_falls_back() {
        let mut follower = direct_follower(&["203.0.113.1", "203.0.113.2"]);
        let bam_url = ArcSwap::from_pointee(None);
        let mut select =
            |scheduled| select_after_failed_connect(&mut follower, &bam_url, scheduled);

        assert_eq!(select(true).as_deref(), Some(DIRECT));
        for _ in 0..5 {
            assert_eq!(select(false), None);
        }
        assert_eq!(select(true).as_deref(), Some(DIRECT));
    }

    #[tokio::test]
    async fn test_probe_drops_a_node_that_does_not_answer() {
        let node = ServedNode {
            ip: "127.0.0.1".parse().unwrap(),
            grpc_port: 1,
            region: "fra".to_string(),
        };
        assert!(BamDiscovery::probe(&node).await.is_none());
    }

    #[tokio::test]
    async fn test_probe_and_rank_with_no_candidates() {
        assert!(BamDiscovery::probe_and_rank(&[]).await.is_empty());
    }

    #[test]
    fn test_url_ipv6_is_bracketed() {
        let node = ServedNode {
            ip: "2001:db8::1".parse().unwrap(),
            grpc_port: 50056,
            region: "fra".to_string(),
        };
        assert_eq!(node.url(), "https://[2001:db8::1]:50056");
    }
}
