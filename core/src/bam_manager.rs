/// Facilitates the BAM sub-system in the validator:
/// - Tries to connect to BAM
/// - Sends leader state to BAM
/// - Updates TPU config
/// - Updates block builder fee info
/// - Coordinates the switch between Block Engine bundle processing and BAM
/// - Starts BAM discovery process should a registry URL be provided for BAM
use std::{
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    str::FromStr,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};
use {
    crate::{
        admin_rpc_post_init::{KeyUpdaterType, KeyUpdaters},
        bam_connection::{
            BamConnection, MAX_DURATION_BETWEEN_NODE_HEARTBEATS, WAIT_TO_RECONNECT_DURATION,
        },
        bam_dependencies::{BamConnectionState, BamDependencies, BamOutboundMessage},
        bam_discovery::{BamDiscovery, BamSchedule, BamUrl},
        proxy::{block_engine_stage::BlockBuilderFeeInfo, error_chain},
    },
    arc_swap::ArcSwap,
    itertools::Itertools,
    jito_protos::proto::{
        bam_api::ConfigResponse,
        bam_types::{LeaderState, Socket},
    },
    solana_clock::{Epoch, Slot},
    solana_cluster_type::ClusterType,
    solana_gossip::cluster_info::ClusterInfo,
    solana_ledger::leader_schedule_cache::LeaderScheduleCache,
    solana_poh::poh_recorder::PohRecorder,
    solana_pubkey::Pubkey,
    solana_runtime::bank::Bank,
    solana_signer::Signer,
    solana_tls_utils::NotifyKeyUpdate,
    solana_turbine::{MAX_SHRED_RECEIVER_ADDRESSES, ShredReceiverAddresses},
    solana_version::ClientId,
    tokio::sync::mpsc,
};

const RUNTIME_SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

const STALE_ATTEMPT_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(10);

// At 200ms per slot, allow 40 slots for node admission, 100 for failover, and 10 for slack.
const SWITCH_GUARD_SLOTS: Slot = 150;

/// Reports a failed connect when its node or error changes, else at most once a minute.
#[derive(Default)]
struct ConnectFailures {
    last: Option<(String, String, std::time::Instant)>,
    attempts: u64,
}

impl ConnectFailures {
    fn record(&mut self, url: &str, error: String) {
        let last = self.last.as_ref().filter(|(last_url, ..)| last_url == url);
        self.attempts = if last.is_some() { self.attempts + 1 } else { 1 };
        if last.is_some_and(|(_, e, at)| *e == error && at.elapsed().as_secs() < 60) {
            return;
        }
        datapoint_warn!(
            "bam_manager-connection",
            "event" => "connect_failed",
            ("url", url, String),
            ("error", error.as_str(), String),
            ("attempts", self.attempts, i64),
        );
        self.last = Some((url.to_string(), error, std::time::Instant::now()));
    }
}

pub struct BamConnectionIdentityUpdater {
    bam_url: Arc<ArcSwap<Option<BamUrl>>>,
    new_identity: Arc<ArcSwap<Option<Pubkey>>>,
    identity_changed_force_reconnect: Arc<AtomicBool>,
}

impl NotifyKeyUpdate for BamConnectionIdentityUpdater {
    fn update_key(&self, key: &solana_keypair::Keypair) -> Result<(), Box<dyn core::error::Error>> {
        if let Some(configured) = self.bam_url.load().as_ref() {
            let disconnect_url = configured.url.as_str();
            datapoint_warn!(
                "bam-manager_identity-changed",
                ("count", 1, i64),
                ("identity_changed_to", key.pubkey().to_string(), String),
                ("bam_url", disconnect_url, String)
            );
            warn!(
                "BAM Manager: validator identity changed! Reconnecting to BAM at url \
                 {disconnect_url} from new identity {}",
                key.pubkey(),
            );
        }
        self.new_identity.store(Arc::new(Some(key.pubkey())));
        self.identity_changed_force_reconnect
            .store(true, Ordering::Release);
        Ok(())
    }
}

pub struct BamManager {
    thread: std::thread::JoinHandle<()>,
}

impl BamManager {
    pub fn new(
        exit: Arc<AtomicBool>,
        bam_url: Arc<ArcSwap<Option<BamUrl>>>,
        dependencies: BamDependencies,
        outbound_receiver: mpsc::Receiver<BamOutboundMessage>,
        poh_recorder: Arc<RwLock<PohRecorder>>,
        identity_notifiers: Arc<RwLock<KeyUpdaters>>,
    ) -> Self {
        let identity_changed = Arc::new(AtomicBool::new(false));
        let new_identity = Arc::new(ArcSwap::from_pointee(None));

        let identity_updater = Arc::new(BamConnectionIdentityUpdater {
            bam_url: bam_url.clone(),
            new_identity: new_identity.clone(),
            identity_changed_force_reconnect: identity_changed.clone(),
        }) as Arc<dyn NotifyKeyUpdate + Sync + Send>;

        identity_notifiers
            .write()
            .unwrap()
            .add(KeyUpdaterType::BamConnection, identity_updater);
        info!("BAM Manager: Added BAM connection key updater");

        Self {
            thread: std::thread::spawn(move || {
                Self::run(
                    exit,
                    bam_url,
                    dependencies,
                    outbound_receiver,
                    poh_recorder,
                    identity_changed,
                    new_identity,
                )
            }),
        }
    }

    fn run(
        exit: Arc<AtomicBool>,
        bam_url: Arc<ArcSwap<Option<BamUrl>>>,
        dependencies: BamDependencies,
        outbound_receiver: mpsc::Receiver<BamOutboundMessage>,
        poh_recorder: Arc<RwLock<PohRecorder>>,
        identity_changed: Arc<AtomicBool>,
        new_identity: Arc<ArcSwap<Option<Pubkey>>>,
    ) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(8)
            .enable_all()
            .build()
            .unwrap();

        let mut current_connection = None;
        let mut outbound_receiver = Some(outbound_receiver);
        let mut configured_bam_url = Arc::new(None);
        let mut direct_url = Arc::new(None);
        let mut discovery = None;
        let mut last_observed_bam_url = Arc::new(None);
        let shared_leader_state = poh_recorder.read().unwrap().shared_leader_state();

        let mut bam_client_id_set = false;
        let mut connect_failures = ConnectFailures::default();

        while !exit.load(Ordering::Relaxed) {
            let latest_bam_url = bam_url.load_full();
            // Handles a validator being connected to BAM via the registry during runtime.
            if latest_bam_url != configured_bam_url {
                let cluster_info = dependencies.cluster_info.clone();
                let leader_schedule_cache = dependencies.leader_schedule_cache.clone();
                let sharable_banks = dependencies.sharable_banks.clone();
                let leader_state = shared_leader_state.clone();
                let follow_url = latest_bam_url.as_ref().as_ref().map(|configured| {
                    Self::resolve_bam_url(configured, sharable_banks.working().cluster_type())
                });
                discovery = BamDiscovery::new(
                    &follow_url,
                    dependencies.bam_enabled.clone(),
                    move || {
                        let bank = sharable_banks.working();
                        Self::discovery_schedule(
                            &leader_schedule_cache,
                            bank.epoch(),
                            bank.slot(),
                            &cluster_info.id(),
                            leader_state.load().working_bank().is_some(),
                        )
                    },
                    runtime.handle(),
                );
                direct_url = Arc::new(
                    latest_bam_url
                        .as_ref()
                        .as_ref()
                        .map(|configured| configured.url.clone()),
                );
                configured_bam_url = latest_bam_url;
            }

            // When BAM registry URL is configured, the URL used to connect to BAM
            // is dynamically chosen from the discovery process.
            let connect_url = discovery
                .as_ref()
                .map_or_else(|| direct_url.clone(), BamDiscovery::selected_url);
            if connect_url != last_observed_bam_url {
                match connect_url.as_deref() {
                    Some(new_url) => info!("BAM URL changed, connecting to new URL: {new_url}"),
                    None => info!("BAM URL cleared, disconnecting"),
                }
                last_observed_bam_url = connect_url.clone();
            }

            let mut connection = match current_connection.take() {
                // Connected: keep processing and disconnect fast on identity/url/health changes.
                Some(connection) => connection,
                None => {
                    // Disconnected: wait for identity to settle before a new BAM auth handshake.
                    if Self::handle_identity_change(
                        &identity_changed,
                        &new_identity,
                        &dependencies,
                        &exit,
                        true,
                    ) {
                        continue;
                    }

                    // Set ClientId to 'JitoSolana'
                    if bam_client_id_set {
                        dependencies.cluster_info.set_client_id(ClientId::JitoLabs);
                        bam_client_id_set = false;
                    }

                    // Try to connect to BAM
                    let Some(url) = connect_url.as_ref() else {
                        Self::set_bam_disconnected(&dependencies);
                        std::thread::sleep(WAIT_TO_RECONNECT_DURATION);
                        continue;
                    };

                    let should_stop = || {
                        exit.load(Ordering::Relaxed)
                            || bam_url.load_full() != configured_bam_url
                            || discovery
                                .as_ref()
                                .is_some_and(|discovery| discovery.selected_url() != connect_url)
                    };

                    dependencies
                        .bam_enabled
                        .store(BamConnectionState::Connecting as u8, Ordering::Release);
                    let result = runtime.block_on(async {
                        tokio::select! {
                            result = BamConnection::try_init(
                                url.clone(),
                                dependencies.cluster_info.clone(),
                                dependencies.batch_sender.clone(),
                                &mut outbound_receiver,
                            ) => Some(result),
                            _ = async {
                                while !should_stop() {
                                    tokio::time::sleep(STALE_ATTEMPT_POLL_INTERVAL).await;
                                }
                            } => None,
                        }
                    });
                    let connection = match result {
                        Some(Ok(connection)) => connection,
                        None => {
                            if exit.load(Ordering::Relaxed) {
                                info!(
                                    "Validator exiting, abandoning BAM connection attempt to {url}"
                                );
                            } else {
                                info!("BAM URL changed while connecting to {url}, abandoning it");
                            }
                            Self::set_bam_disconnected(&dependencies);
                            continue;
                        }
                        Some(Err(e)) => {
                            let error = error_chain(&e);
                            error!("Failed to connect to BAM with url: {url}: {error}");
                            connect_failures.record(url, error);
                            Self::set_bam_disconnected(&dependencies);
                            std::thread::sleep(WAIT_TO_RECONNECT_DURATION);
                            continue;
                        }
                    };

                    // Wait until connection is healthy
                    let healthy = connection.wait_until_healthy_and_config_received(
                        MAX_DURATION_BETWEEN_NODE_HEARTBEATS,
                        should_stop,
                    );
                    // Discovery publishes under this lock, so it cannot switch nodes between
                    // this check and going live.
                    let selection = discovery.as_ref().map(BamDiscovery::lock_selection);
                    if !healthy || should_stop() {
                        drop(selection);
                        Self::set_bam_disconnected(&dependencies);
                        let (receiver, exit_reason) = runtime.block_on(connection.shutdown());
                        outbound_receiver = Some(receiver);
                        if exit.load(Ordering::Relaxed) {
                            info!("Validator exiting, abandoning BAM connection attempt to {url}");
                        } else if should_stop() {
                            info!("BAM URL changed while waiting on {url}, abandoning it");
                        } else {
                            let error = exit_reason.unwrap_or_else(|| {
                                format!(
                                    "no heartbeat or builder config after \
                                     {MAX_DURATION_BETWEEN_NODE_HEARTBEATS:?}"
                                )
                            });
                            warn!("BAM connection to {url} failed: {error}; will retry");
                            connect_failures.record(url, error);
                            std::thread::sleep(WAIT_TO_RECONNECT_DURATION);
                        }
                        continue;
                    }

                    dependencies.bam_enabled.store(
                        BamConnectionState::DrainingBlockEngine as u8,
                        Ordering::Release,
                    );
                    drop(selection);
                    info!("BAM connection established to {}", connection.url());

                    connection
                }
            };

            let disconnect = if !connection.is_healthy() {
                Self::set_bam_disconnected(&dependencies);
                warn!(
                    "BAM connection to {} unhealthy, disconnecting",
                    connection.url()
                );
                Some("unhealthy")
            } else if Self::handle_identity_change(
                &identity_changed,
                &new_identity,
                &dependencies,
                &exit,
                false,
            ) {
                Some("identity_changed")
            } else {
                if connect_url.as_deref() == Some(connection.url()) {
                    None
                } else {
                    Self::set_bam_disconnected(&dependencies);
                    Some("url_changed")
                }
            };

            if let Some(reason) = disconnect {
                let url = connection.url().to_string();
                let (receiver, exit_reason) = runtime.block_on(connection.shutdown());
                outbound_receiver = Some(receiver);
                datapoint_warn!(
                    "bam_manager-connection",
                    "event" => "disconnected",
                    ("url", url, String),
                    ("reason", reason, String),
                    ("error", exit_reason, Option<String>),
                );
                continue;
            }

            let bam_state =
                BamConnectionState::from_u8(dependencies.bam_enabled.load(Ordering::Acquire));
            if matches!(
                bam_state,
                BamConnectionState::BlockEngineDrained | BamConnectionState::Connected
            ) && let Some(builder_config) = connection.get_latest_config_if_changed()
            {
                if !Self::apply_builder_config(&builder_config, &dependencies)
                    && bam_state == BamConnectionState::BlockEngineDrained
                {
                    error!(
                        "BAM initial builder config could not publish a fee snapshot; falling \
                         back to Block Engine"
                    );
                    connect_failures.record(connection.url(), "builder_config".to_string());
                    Self::set_bam_disconnected(&dependencies);
                    outbound_receiver = Some(runtime.block_on(connection.shutdown()).0);
                    std::thread::sleep(WAIT_TO_RECONNECT_DURATION);
                    continue;
                }
                if bam_state == BamConnectionState::BlockEngineDrained {
                    dependencies
                        .bam_enabled
                        .store(BamConnectionState::Connected as u8, Ordering::Release);
                    connect_failures = ConnectFailures::default();
                    datapoint_info!(
                        "bam_manager-connection",
                        "event" => "connected",
                        ("url", connection.url(), String),
                    );
                }
            }
            // Send leader state if we are in a leader slot
            if let Some(bank) = shared_leader_state.load().working_bank()
                && !bank.is_frozen()
            {
                let leader_state = Self::generate_leader_state(bank);
                let _ = dependencies
                    .outbound_sender
                    .try_send(BamOutboundMessage::LeaderState(leader_state));
            }

            // Set BAM Client Id (If not set already)
            if !bam_client_id_set {
                dependencies.cluster_info.set_client_id(ClientId::AgaveBam);
                bam_client_id_set = true;
            }

            current_connection = Some(connection);

            // Sleep for a short duration to avoid busy-waiting
            std::thread::sleep(std::time::Duration::from_millis(5));
        }

        drop(current_connection);
        runtime.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
    }

    fn resolve_bam_url(configured: &BamUrl, cluster: ClusterType) -> String {
        let resolved = configured.resolve(cluster);
        if resolved != configured.url {
            warn!(
                "BAM url {url} is overridden by the BAM registry {resolved}, which picks the \
                 nearest healthy BAM node. Recommended: set --bam-url {resolved} to use the \
                 registry without this warning. To connect to {url} itself instead, add \
                 --bam-direct at startup or to set-bam-config.",
                url = configured.url
            );
            datapoint_info!(
                "bam_manager-registry_override",
                ("configured_url", configured.url.as_str(), String),
                ("registry_url", resolved, String),
            );
        }
        resolved.to_string()
    }

    fn discovery_schedule(
        cache: &LeaderScheduleCache,
        epoch: Epoch,
        slot: Slot,
        identity: &Pubkey,
        active_bank: bool,
    ) -> BamSchedule {
        if !Self::on_leader_schedule(cache, epoch, identity) {
            return BamSchedule::Unscheduled;
        }
        // A missing schedule across an epoch boundary cannot rule out a leader slot.
        if active_bank
            || (slot..=slot.saturating_add(SWITCH_GUARD_SLOTS)).any(|slot| {
                cache
                    .slot_leader_at(slot, None)
                    .is_none_or(|leader| leader.id == *identity)
            })
        {
            return BamSchedule::ConnectOnly;
        }
        BamSchedule::CanSwitch
    }

    // Matches the check BAM nodes run when a validator authenticates.
    fn on_leader_schedule(cache: &LeaderScheduleCache, epoch: Epoch, identity: &Pubkey) -> bool {
        cache
            .get_epoch_leader_schedule(epoch)
            .is_some_and(|schedule| {
                schedule
                    .get_leader_upcoming_slots(identity, 0)
                    .next()
                    .is_some()
            })
    }

    fn handle_identity_change(
        identity_changed: &AtomicBool,
        new_identity: &ArcSwap<Option<Pubkey>>,
        dependencies: &BamDependencies,
        exit: &AtomicBool,
        wait_for_identity: bool,
    ) -> bool {
        if !identity_changed.swap(false, Ordering::AcqRel) {
            return false;
        }

        Self::set_bam_disconnected(dependencies);

        // When we are still holding a live connection, disconnect first and wait in the
        // disconnected path before starting a new BAM auth handshake.
        if !wait_for_identity {
            identity_changed.store(true, Ordering::Release);
            info!("BAM identity changed, disconnecting current connection");
            return true;
        }

        // Wait until the new identity is set in cluster info as to avoid race conditions
        // with sending an auth proof w/ the old identity.
        let identity_ready = Self::wait_for_identity_in_cluster_info(
            new_identity,
            &dependencies.cluster_info,
            exit,
            std::time::Duration::from_secs(180),
        );
        if !identity_ready {
            // Keep BAM disconnected until the new identity is visible.
            identity_changed.store(true, Ordering::Release);
            std::thread::sleep(WAIT_TO_RECONNECT_DURATION);
            return true;
        }

        info!("BAM identity changed, reconnecting");
        true
    }

    fn generate_leader_state(bank: &Bank) -> LeaderState {
        let cost_tracker = bank.read_cost_tracker().unwrap();
        let max_block_cu = cost_tracker.block_cost_limit();
        let consumed_block_cu = cost_tracker.block_cost();
        drop(cost_tracker);
        let slot_cu_budget_remaining = max_block_cu.saturating_sub(consumed_block_cu) as u32;
        LeaderState {
            slot: bank.slot(),
            tick: (bank.tick_height() % bank.ticks_per_slot()) as u32,
            slot_cu_budget_remaining,
        }
    }

    fn get_sockaddr(Socket { ip, port }: &Socket) -> Option<SocketAddr> {
        let port = u16::try_from(*port).ok().filter(|port| *port != 0)?;
        Some(SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::from_str(ip).ok()?,
            port,
        )))
    }

    fn apply_builder_config(config: &ConfigResponse, dependencies: &BamDependencies) -> bool {
        Self::update_tpu_config(config, &dependencies.bam_tpu_info);
        Self::update_shred_socks_config(config, dependencies);
        let block_builder_updated = Self::update_block_engine_key_and_commission(
            config,
            &dependencies.block_builder_fee_info,
        );
        Self::update_bam_recipient_and_commission(config, &dependencies.bam_node_pubkey);
        block_builder_updated
    }

    fn update_tpu_config(
        config: &ConfigResponse,
        bam_tpu_info: &ArcSwap<Option<(SocketAddr, SocketAddr)>>,
    ) {
        let Some(tpu_info) = config.bam_config.as_ref() else {
            return;
        };

        let (Some(tpu), Some(tpu_fwd)) = (
            tpu_info.tpu_sock.as_ref().and_then(Self::get_sockaddr),
            tpu_info.tpu_fwd_sock.as_ref().and_then(Self::get_sockaddr),
        ) else {
            return;
        };
        // BAM reports legacy TPU ports; leave room for the +6 QUIC offset.
        if tpu.port() > u16::MAX - 6 || tpu_fwd.port() > u16::MAX - 6 {
            return;
        }
        info!("Setting TPU={tpu}, TPU Forward={tpu_fwd} from BAM config");
        bam_tpu_info.store(Arc::new(Some((tpu, tpu_fwd))));
    }

    fn set_bam_disconnected(dependencies: &BamDependencies) {
        // Require Block Engine to publish a fresh snapshot after any cutover or BAM session.
        // Failed connection attempts leave the current Block Engine snapshot intact.
        if dependencies.bam_enabled.load(Ordering::Acquire) > BamConnectionState::Connecting as u8 {
            dependencies
                .block_builder_fee_info
                .store(Arc::new(BlockBuilderFeeInfo::default()));
        }
        dependencies
            .bam_enabled
            .store(BamConnectionState::Disconnected as u8, Ordering::Release);
        Self::clear_bam_shred_receiver_addresses(dependencies);
    }

    fn clear_bam_shred_receiver_addresses(dependencies: &BamDependencies) {
        dependencies
            .bam_shred_receiver_addresses
            .store(Arc::new(ShredReceiverAddresses::new()));
    }

    fn update_shred_socks_config(config: &ConfigResponse, dependencies: &BamDependencies) {
        let Some(bam_config) = config.bam_config.as_ref() else {
            Self::clear_bam_shred_receiver_addresses(dependencies);
            return;
        };

        let shred_receiver_addresses: ShredReceiverAddresses = bam_config
            .shred_socks
            .iter()
            .filter_map(Self::get_sockaddr)
            .unique()
            .take(MAX_SHRED_RECEIVER_ADDRESSES)
            .collect();
        let ignored = bam_config.shred_socks.len() - shred_receiver_addresses.len();
        if ignored != 0 {
            warn!(
                "Ignoring {ignored} BAM shred receiver socket(s): invalid, duplicate or past the \
                 {MAX_SHRED_RECEIVER_ADDRESSES}-address limit"
            );
        }

        info!(
            "Setting {} BAM shred receiver address(es) from BAM config: {:?}",
            shred_receiver_addresses.len(),
            shred_receiver_addresses
        );
        dependencies
            .bam_shred_receiver_addresses
            .store(Arc::new(shred_receiver_addresses));
    }

    fn update_block_engine_key_and_commission(
        config: &ConfigResponse,
        block_builder_fee_info: &Arc<ArcSwap<BlockBuilderFeeInfo>>,
    ) -> bool {
        let Some(builder_info) = config.block_engine_config.as_ref() else {
            return false;
        };
        if builder_info.builder_commission > 100 {
            error!("Block builder commission must be <= 100");
            return false;
        }

        let Some(pubkey) = Pubkey::from_str(&builder_info.builder_pubkey)
            .ok()
            .filter(|pubkey| *pubkey != Pubkey::default())
        else {
            let raw_pubkey = &builder_info.builder_pubkey;
            let pubkey_sample = Self::report_pubkey_error("builder_pubkey", raw_pubkey, None);
            error!(
                "Invalid block builder pubkey: {pubkey_sample:?} ({} bytes)",
                raw_pubkey.len()
            );
            return false;
        };

        block_builder_fee_info.store(Arc::new(BlockBuilderFeeInfo {
            block_builder: pubkey,
            block_builder_commission: builder_info.builder_commission as u64,
        }));
        true
    }

    fn update_bam_recipient_and_commission(
        config: &ConfigResponse,
        prio_fee_recipient_pubkey: &Arc<ArcSwap<Pubkey>>,
    ) {
        let Some(bam_info) = config.bam_config.as_ref() else {
            return;
        };
        match Pubkey::from_str(&bam_info.prio_fee_recipient_pubkey) {
            Ok(pubkey) => prio_fee_recipient_pubkey.store(Arc::new(pubkey)),
            Err(error) => {
                Self::report_pubkey_error(
                    "prio_fee_recipient_pubkey",
                    &bam_info.prio_fee_recipient_pubkey,
                    Some(error.to_string()),
                );
            }
        }
    }

    /// Returns at most the first 64 bytes of the pubkey, for the caller's log.
    fn report_pubkey_error<'a>(field: &str, raw_pubkey: &'a str, error: Option<String>) -> &'a str {
        let pubkey_sample = &raw_pubkey[..raw_pubkey.floor_char_boundary(raw_pubkey.len().min(64))];
        let safe_pubkey_sample = pubkey_sample
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric())
            .then_some(pubkey_sample);
        datapoint_warn!(
            "bam_manager-pubkey_error",
            ("count", 1, i64),
            ("field", field, String),
            ("pubkey", safe_pubkey_sample, Option<String>),
            ("pubkey_len", raw_pubkey.len(), i64),
            ("error", error, Option<String>),
        );
        pubkey_sample
    }

    fn wait_for_identity_in_cluster_info(
        new_identity: &ArcSwap<Option<Pubkey>>,
        cluster_info: &ClusterInfo,
        exit: &AtomicBool,
        timeout: std::time::Duration,
    ) -> bool {
        let Some(mut requested_identity) =
            **<arc_swap::ArcSwapAny<Arc<Option<Pubkey>>>>::load(new_identity)
        else {
            return false;
        };

        let start = std::time::Instant::now();
        while start.elapsed() < timeout && !exit.load(Ordering::Relaxed) {
            let Some(latest_requested_identity) =
                **<arc_swap::ArcSwapAny<Arc<Option<Pubkey>>>>::load(new_identity)
            else {
                return false;
            };
            if latest_requested_identity != requested_identity {
                info!(
                    "BAM: identity updated while waiting ({requested_identity} -> \
                     {latest_requested_identity}), following latest"
                );
                requested_identity = latest_requested_identity;
            }
            if cluster_info.keypair().pubkey() == requested_identity {
                info!("BAM: detected new identity {requested_identity} in cluster info");
                return true;
            }

            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        if exit.load(Ordering::Relaxed) {
            return false;
        }
        warn!(
            "BAM: timed out waiting for new identity {requested_identity} to appear in cluster \
             info after {:?}",
            start.elapsed()
        );
        datapoint_warn!(
            "bam_manager-identity_wait_err",
            ("identity", requested_identity.to_string(), String),
            ("timeout_us", timeout.as_micros(), i64)
        );
        false
    }

    pub fn join(self) -> std::thread::Result<()> {
        self.thread.join()
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*, jito_protos::proto::bam_types::BamConfig,
        solana_ledger::genesis_utils::create_genesis_config,
    };

    #[test]
    fn test_on_leader_schedule_requires_a_slot_this_epoch() {
        let genesis = create_genesis_config(10_000);
        let bank = Bank::new_for_tests(&genesis.genesis_config);
        let cache = LeaderScheduleCache::new_from_bank(&bank);
        let leader = genesis.validator_pubkey;

        assert!(BamManager::on_leader_schedule(
            &cache,
            bank.epoch(),
            &leader
        ));
        assert!(!BamManager::on_leader_schedule(
            &cache,
            bank.epoch(),
            &Pubkey::new_unique()
        ));
        assert!(!BamManager::on_leader_schedule(
            &cache,
            bank.epoch() + 100,
            &leader
        ));
    }

    #[test]
    fn test_switch_guard_includes_current_slot_and_crosses_epochs() {
        use {
            solana_epoch_schedule::EpochSchedule,
            solana_leader_schedule::{LeaderSchedule, SlotLeader},
            std::num::NonZeroUsize,
        };
        let mut genesis = create_genesis_config(10_000);
        genesis.genesis_config.epoch_schedule = EpochSchedule::custom(256, 256, false);
        let bank = Bank::new_for_tests(&genesis.genesis_config);
        let cache = LeaderScheduleCache::new_from_bank(&bank);
        let leader = SlotLeader::new_unique();
        // The validator leads slots 0 and 260.
        for (epoch, index) in [(0, 0), (1, 4)] {
            let mut slots = vec![SlotLeader::new_unique(); 256];
            slots[index] = leader;
            let schedule = LeaderSchedule::new_from_schedule(slots, NonZeroUsize::MIN);
            cache
                .cached_schedules
                .write()
                .unwrap()
                .0
                .insert(epoch, Arc::new(schedule));
        }
        let check =
            |slot, active| BamManager::discovery_schedule(&cache, 0, slot, &leader.id, active);
        assert_eq!(check(0, false), BamSchedule::ConnectOnly);
        assert_eq!(check(109, false), BamSchedule::CanSwitch);
        assert_eq!(check(109, true), BamSchedule::ConnectOnly);
        assert_eq!(check(110, false), BamSchedule::ConnectOnly);
        cache.cached_schedules.write().unwrap().0.remove(&1);
        assert_eq!(check(109, false), BamSchedule::ConnectOnly);
    }

    #[test]
    fn test_connect_failures_count_per_node() {
        let mut failures = ConnectFailures::default();
        failures.record("a", "denied".to_string());
        failures.record("a", "denied".to_string());
        assert_eq!(failures.attempts, 2);
        // A new node with the same error is reported and counted on its own.
        failures.record("b", "denied".to_string());
        assert_eq!(failures.attempts, 1);
        assert_eq!(failures.last.as_ref().unwrap().0, "b");
    }

    #[test]
    fn test_tpu_and_shred_port_bounds() {
        let bam_tpu_info = ArcSwap::from_pointee(None);
        let socket = |port| Socket {
            ip: Ipv4Addr::LOCALHOST.to_string(),
            port,
        };
        let addr = |port| SocketAddr::from((Ipv4Addr::LOCALHOST, port));

        // Shred sockets use the shared parser without a QUIC offset.
        for port in [65529, 65530, 65535] {
            assert_eq!(
                BamManager::get_sockaddr(&socket(port)),
                Some(addr(port as u16))
            );
        }
        for (tpu_port, tpu_fwd_port, accepted) in [
            (65529, 65529, true),
            (65530, 65529, false),
            (65529, 65530, false),
            (65535, 65529, false),
            (65529, 65535, false),
        ] {
            let config = ConfigResponse {
                bam_config: Some(BamConfig {
                    tpu_sock: Some(socket(tpu_port)),
                    tpu_fwd_sock: Some(socket(tpu_fwd_port)),
                    ..BamConfig::default()
                }),
                ..ConfigResponse::default()
            };
            for previous in [None, Some((addr(8000), addr(8001)))] {
                bam_tpu_info.store(Arc::new(previous));
                BamManager::update_tpu_config(&config, &bam_tpu_info);
                let expected = if accepted {
                    Some((addr(tpu_port as u16), addr(tpu_fwd_port as u16)))
                } else {
                    previous
                };
                assert_eq!(
                    **bam_tpu_info.load(),
                    expected,
                    "TPU ports ({tpu_port}, {tpu_fwd_port}), previous config {previous:?}",
                );
            }
        }
    }
}
