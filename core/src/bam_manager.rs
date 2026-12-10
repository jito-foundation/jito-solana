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
        bam_discovery::BamDiscovery,
        block_creation_loop::block_timeout,
        proxy::{block_engine_stage::BlockBuilderFeeInfo, error_chain},
    },
    agave_votor::slot_clock::SharedAlpenglowSlotClock,
    arc_swap::ArcSwap,
    jito_protos::proto::{
        bam_api::ConfigResponse,
        bam_types::{LeaderState, Socket},
    },
    solana_clock::Epoch,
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
    bam_url: Arc<ArcSwap<Option<String>>>,
    new_identity: Arc<ArcSwap<Option<Pubkey>>>,
    identity_changed_force_reconnect: Arc<AtomicBool>,
}

impl NotifyKeyUpdate for BamConnectionIdentityUpdater {
    fn update_key(&self, key: &solana_keypair::Keypair) -> Result<(), Box<dyn core::error::Error>> {
        if let Some(disconnect_url) = self.bam_url.load().as_deref() {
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
        bam_url: Arc<ArcSwap<Option<String>>>,
        dependencies: BamDependencies,
        outbound_receiver: mpsc::Receiver<BamOutboundMessage>,
        poh_recorder: Arc<RwLock<PohRecorder>>,
        identity_notifiers: Arc<RwLock<KeyUpdaters>>,
        alpenglow_slot_clock: SharedAlpenglowSlotClock,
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
                    alpenglow_slot_clock,
                )
            }),
        }
    }

    fn run(
        exit: Arc<AtomicBool>,
        bam_url: Arc<ArcSwap<Option<String>>>,
        dependencies: BamDependencies,
        outbound_receiver: mpsc::Receiver<BamOutboundMessage>,
        poh_recorder: Arc<RwLock<PohRecorder>>,
        identity_changed: Arc<AtomicBool>,
        new_identity: Arc<ArcSwap<Option<Pubkey>>>,
        alpenglow_slot_clock: SharedAlpenglowSlotClock,
    ) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(8)
            .enable_all()
            .build()
            .unwrap();

        let mut current_connection = None;
        let mut outbound_receiver = Some(outbound_receiver);
        let mut builder_config_version = 0;
        let mut configured_bam_url = Arc::new(None);
        let mut discovery = None;
        let mut discovery_runtime = None;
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
                discovery = BamDiscovery::new(
                    &latest_bam_url,
                    dependencies.bam_enabled.clone(),
                    move || {
                        Self::on_leader_schedule(
                            &leader_schedule_cache,
                            sharable_banks.working().epoch(),
                            &cluster_info.id(),
                        )
                    },
                    || {
                        discovery_runtime
                            .get_or_insert_with(Self::build_discovery_runtime)
                            .handle()
                            .clone()
                    },
                );
                configured_bam_url = latest_bam_url;
            }

            // When BAM registry URL is configured, the URL used to connect to BAM
            // is dynamically chosen from the discovery process.
            let connect_url = discovery
                .as_ref()
                .map_or_else(|| configured_bam_url.clone(), BamDiscovery::selected_url);
            if connect_url != last_observed_bam_url {
                match connect_url.as_deref() {
                    Some(new_url) => info!("BAM URL changed, connecting to new URL: {new_url}"),
                    None => info!("BAM URL cleared, disconnecting"),
                }
                last_observed_bam_url = connect_url.clone();
            }

            let connection = match current_connection.take() {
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
                    builder_config_version = 0;
                    let result = runtime.block_on(async {
                        tokio::select! {
                            result = BamConnection::try_init(
                                url.clone(),
                                dependencies.cluster_info.clone(),
                                dependencies.batch_sender.clone(),
                                &mut outbound_receiver,
                                alpenglow_slot_clock.clone(),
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
            ) && let Some(builder_config) =
                connection.get_latest_config_if_changed(&mut builder_config_version)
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
                    .try_send(BamOutboundMessage::LeaderState(
                        leader_state,
                        block_timeout(bank, bank.slot()),
                    ));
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
        if let Some(discovery_runtime) = discovery_runtime {
            discovery_runtime.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
        }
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

    fn build_discovery_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("solBamDisc")
            .enable_all()
            .build()
            .unwrap()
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
            // Filled at send time.
            slot_tail_remaining_us: 0,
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

        let mut shred_receiver_addresses = ShredReceiverAddresses::new();
        let mut processed = 0;
        let mut invalid = 0;
        for socket in &bam_config.shred_socks {
            processed += 1;
            let Some(addr) = Self::get_sockaddr(socket) else {
                invalid += 1;
                continue;
            };
            if !shred_receiver_addresses.contains(&addr) {
                shred_receiver_addresses.push(addr);
                if shred_receiver_addresses.len() == MAX_SHRED_RECEIVER_ADDRESSES {
                    break;
                }
            }
        }
        let ignored = bam_config.shred_socks.len() - shred_receiver_addresses.len();
        if ignored != 0 {
            let duplicate = processed - invalid - shred_receiver_addresses.len();
            let unprocessed = bam_config.shred_socks.len() - processed;
            warn!(
                "Ignoring {ignored} BAM shred receiver socket(s): {invalid} invalid, {duplicate} \
                 duplicate, {unprocessed} unprocessed after \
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
            let pubkey_sample =
                &raw_pubkey[..raw_pubkey.floor_char_boundary(raw_pubkey.len().min(64))];
            let safe_pubkey_sample = pubkey_sample
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric())
                .then_some(pubkey_sample);
            error!(
                "Invalid block builder pubkey: {pubkey_sample:?} ({} bytes)",
                raw_pubkey.len()
            );
            datapoint_warn!(
                "bam_manager-pubkey_error",
                ("count", 1, i64),
                ("field", "builder_pubkey", String),
                ("pubkey", safe_pubkey_sample, Option<String>),
                ("pubkey_len", raw_pubkey.len(), i64),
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
    ) -> bool {
        let Some(bam_info) = config.bam_config.as_ref() else {
            return false;
        };

        let pubkey = match Pubkey::from_str(&bam_info.prio_fee_recipient_pubkey) {
            Ok(pubkey) => pubkey,
            Err(error) => {
                let raw_pubkey = &bam_info.prio_fee_recipient_pubkey;
                let pubkey_sample =
                    &raw_pubkey[..raw_pubkey.floor_char_boundary(raw_pubkey.len().min(64))];
                let safe_pubkey_sample = pubkey_sample
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric())
                    .then_some(pubkey_sample);
                datapoint_warn!(
                    "bam_manager-pubkey_error",
                    ("count", 1, i64),
                    ("field", "prio_fee_recipient_pubkey", String),
                    ("pubkey", safe_pubkey_sample, Option<String>),
                    ("pubkey_len", raw_pubkey.len(), i64),
                    ("error", error.to_string(), String),
                );
                return false;
            }
        };

        prio_fee_recipient_pubkey.store(Arc::new(pubkey));
        true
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
