//! Maintains a connection to the Block Engine.
//!
//! The Block Engine is responsible for the following:
//! - Acts as a system that sends high profit bundles and transactions to a validator.
//! - Sends transactions and bundles to the validator.

use {
    crate::{
        bam_dependencies::BamConnectionState,
        banking_channels::BankingPacketSender,
        proxy::{
            CONNECTION_BACKOFF, CONNECTION_TIMEOUT, METRICS_TICK, ProxyError,
            auth::{AuthInterceptor, auth_client_from_endpoint},
            call_with_timeout, endpoint_from_url, proto_packets_to_batch, report_proxy_error,
            spawn_runtime_thread,
        },
    },
    ahash::HashMapExt,
    arc_swap::ArcSwap,
    crossbeam_channel::Sender,
    itertools::Itertools,
    jito_protos::proto::block_engine::{
        self, BlockBuilderFeeInfoRequest, BlockEngineEndpoint, GetBlockEngineEndpointRequest,
        block_engine_validator_client::BlockEngineValidatorClient,
    },
    solana_gossip::cluster_info::ClusterInfo,
    solana_perf::packet::PacketBatch,
    solana_pubkey::Pubkey,
    std::{
        net::{SocketAddr, ToSocketAddrs},
        str::FromStr,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicU8, Ordering},
        },
        thread::{self, JoinHandle},
        time::{Duration, Instant},
    },
    thiserror::Error,
    tokio::time::{interval, sleep, timeout},
    tonic::{
        codegen::InterceptedService,
        transport::{Channel, Endpoint},
    },
};

#[derive(Default)]
struct BlockEngineStageStats {
    num_bundles: u64,
    num_bundle_packets: u64,
    num_packets: u64,
    num_empty_packets: u64,
    num_empty_bundles: u64,
}

impl Drop for BlockEngineStageStats {
    // Reports on replacement and when the stream ends, so the last partial interval is kept.
    fn drop(&mut self) {
        datapoint_info!(
            "block_engine_stage-stats",
            ("num_bundles", self.num_bundles, i64),
            ("num_empty_bundles", self.num_empty_bundles, i64),
            ("num_bundle_packets", self.num_bundle_packets, i64),
            ("num_packets", self.num_packets, i64),
            ("num_empty_packets", self.num_empty_packets, i64)
        );
    }
}

#[derive(Clone, Default)]
pub struct BlockBuilderFeeInfo {
    pub block_builder: Pubkey,
    pub block_builder_commission: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BlockEngineConfig {
    /// Block Engine URL
    pub block_engine_url: String,

    /// Disables Block Engine auto-configuration, which connects to the lowest-latency region. The
    /// validator still asks `block_engine_url` for its endpoints and connects to the global one.
    pub disable_block_engine_autoconfig: bool,

    /// If set then it will be assumed the backend verified packets so signature verification will be bypassed in the validator.
    pub trust_packets: bool,
}

pub struct BlockEngineStage {
    t_hdl: JoinHandle<()>,
}

/// The stage task's handles.
pub struct StageContext {
    pub block_engine_config: Arc<ArcSwap<BlockEngineConfig>>,
    /// The keypair stored here is used to sign auth challenges.
    pub cluster_info: Arc<ClusterInfo>,
    pub bundle_tx: Sender<Vec<PacketBatch>>,
    /// Channel that non-trusted packets get piped through.
    pub packet_tx: agave_wake_channel::Sender<PacketBatch>,
    /// Channel that trusted packets get piped through.
    pub banking_packet_sender: BankingPacketSender,
    pub exit: Arc<AtomicBool>,
    pub block_builder_fee_info: Arc<ArcSwap<BlockBuilderFeeInfo>>,
    pub shredstream_receiver_address: Arc<ArcSwap<Option<SocketAddr>>>,
    pub bam_enabled: Arc<AtomicU8>,
}

#[derive(Error, Debug)]
enum ProbeError {
    #[error(transparent)]
    BuildEndpoint(#[from] ProxyError),

    #[error("gRPC connect timeout")]
    ConnectTimeout,

    #[error("gRPC connect error: {}", crate::proxy::error_chain(.0))]
    Connect(#[from] tonic::transport::Error),

    #[error("no successful probe samples")]
    NoSuccessfulSamples,
}

impl BlockEngineStage {
    pub fn new(ctx: StageContext) -> Self {
        let t_hdl = spawn_runtime_thread("block-engine-stage", "solBlockEngRt", move || {
            Self::start(ctx)
        });
        Self { t_hdl }
    }

    pub fn join(self) -> thread::Result<()> {
        self.t_hdl.join()
    }

    async fn start(ctx: StageContext) {
        while !ctx.exit.load(Ordering::Relaxed) {
            // Wait until a URL is supplied (either initially or by admin rpc)
            // Use if!/else here to avoid extra CONNECTION_BACKOFF wait on successful termination
            let local_block_engine_config = ctx.block_engine_config.load();
            if local_block_engine_config.block_engine_url.is_empty() {
                warn!("can't connect to block_engine. missing block_engine_url.");
                ctx.shredstream_receiver_address.store(Arc::new(None));
                sleep(CONNECTION_BACKOFF).await;
                continue;
            }

            if let Err(e) =
                Self::connect_auth_and_stream_maybe_autoconfig(&ctx, &local_block_engine_config)
                    .await
            {
                report_proxy_error(e, "block engine", "block_engine_stage-proxy_error");
                sleep(CONNECTION_BACKOFF).await;
            }
        }
    }

    async fn connect_auth_and_stream_maybe_autoconfig(
        ctx: &StageContext,
        local_block_engine_config: &BlockEngineConfig,
    ) -> crate::proxy::Result<()> {
        if ctx.bam_enabled.load(Ordering::Acquire) > BamConnectionState::Connecting as u8 {
            Self::wait_while_bam_connected(ctx, local_block_engine_config).await;
            return Ok(());
        }

        let endpoint = Self::get_endpoint(&local_block_engine_config.block_engine_url)?;
        if !local_block_engine_config.disable_block_engine_autoconfig {
            datapoint_info!(
                "block_engine_stage-connect",
                "type" => "autoconfig",
                ("count", 1, i64),
            );
            return Self::connect_auth_and_stream_autoconfig(
                ctx,
                endpoint,
                local_block_engine_config,
            )
            .await
            .map_err(|err| Self::map_bam_enabled(&ctx.bam_enabled, err));
        }

        let Some(global) = Self::get_block_engine_endpoints(&endpoint)
            .await
            .map_err(|err| Self::map_bam_enabled(&ctx.bam_enabled, err))?
            .global_endpoint
        else {
            return Err(Self::map_bam_enabled(
                &ctx.bam_enabled,
                ProxyError::BlockEngineEndpointError(
                    "Block engine configuration failed: no global endpoint found".to_owned(),
                ),
            ));
        };

        let backend_endpoint = Self::get_endpoint(global.block_engine_url.as_str())?;

        datapoint_info!(
            "block_engine_stage-connect",
            "type" => "direct",
            ("count", 1, i64),
        );
        Self::connect_auth_and_stream(
            ctx,
            &backend_endpoint,
            local_block_engine_config,
            Self::resolve_shredstream_receiver_address(&global.shredstream_receiver_address),
        )
        .await
        .map_err(|err| Self::map_bam_enabled(&ctx.bam_enabled, err))
    }

    async fn connect_auth_and_stream_autoconfig(
        ctx: &StageContext,
        endpoint: Endpoint,
        local_block_engine_config: &BlockEngineConfig,
    ) -> crate::proxy::Result<()> {
        let candidates = Self::find_candidates(&endpoint, local_block_engine_config).await?;

        // try connecting to best block engine
        let endpoint_count = candidates.len();
        let mut all_denied = true;
        for candidate in Self::rank_candidate_endpoints(candidates) {
            let (block_engine_url, backend_endpoint, maybe_shredstream_socket, latency_us) =
                candidate?;
            info!(
                "Trying Block Engine url: {block_engine_url}, Shredstream socket: \
                 {maybe_shredstream_socket:?}, rtt: ({:?})",
                Duration::from_micros(latency_us)
            );
            let connect_start = Instant::now();
            match Self::connect_auth_and_stream(
                ctx,
                &backend_endpoint,
                local_block_engine_config,
                maybe_shredstream_socket,
            )
            .await
            .map_err(|err| Self::map_bam_enabled(&ctx.bam_enabled, err))
            {
                Ok(()) => return Ok(()),
                Err(e) => {
                    // `start` reports an error this returns, so only report the ones skipped here.
                    let new_round = connect_start.elapsed() > CONNECTION_TIMEOUT * 3;
                    // While BAM connects, back off like any failed round; once BAM has taken
                    // over, return at once so the fallback reconnects quickly if BAM drops.
                    let bam_connecting = ctx.bam_enabled.load(Ordering::Acquire)
                        == BamConnectionState::Connecting as u8;
                    match &e {
                        ProxyError::AuthenticationPermissionDenied => {
                            super::warn_permission_denied("block engine")
                        }
                        ProxyError::BamEnabled if bam_connecting => return Err(e),
                        ProxyError::BamEnabled => return Ok(()),
                        other => {
                            all_denied = false;
                            if !new_round {
                                datapoint_warn!(
                                    "block_engine_stage-autoconfig_error",
                                    "type" => "proxy_err",
                                    ("url", block_engine_url, String),
                                    ("count", 1, i64),
                                    ("err", other.to_string(), String),
                                );
                            }
                        }
                    }

                    if new_round {
                        return Err(e); // run a new round of probes and connect to new best
                    }
                    // Otherwise, try next endpoint without delay; caller handles backoff on overall failure
                }
            }
        }
        if all_denied {
            return Err(ProxyError::AuthenticationPermissionDenied);
        }
        Err(ProxyError::BlockEngineEndpointError(format!(
            "autoconfig failed: all {endpoint_count} candidate endpoints failed to connect",
        )))
    }

    /// Returns within a second of BAM leaving. Connecting to a Block Engine is what sets the
    /// Shredstream address, so if BAM connected first, this looks the address up instead.
    async fn wait_while_bam_connected(ctx: &StageContext, config: &BlockEngineConfig) {
        const LOOKUP_INTERVAL: Duration = Duration::from_secs(60);

        let bam_leaves = async {
            while ctx.bam_enabled.load(Ordering::Acquire) > BamConnectionState::Connecting as u8
                && ctx.block_engine_config.load().as_ref() == config
                && !ctx.exit.load(Ordering::Relaxed)
            {
                sleep(Duration::from_secs(1)).await;
            }
        };
        let look_up_address = async {
            while ctx.shredstream_receiver_address.load().is_none() {
                match Self::find_shredstream_receiver_address(config).await {
                    Ok(address) => {
                        info!("Shredstream socket while BAM is connected: {address:?}");
                        ctx.shredstream_receiver_address.store(Arc::new(address));
                    }
                    Err(e) => {
                        report_proxy_error(e, "block engine", "block_engine_stage-proxy_error")
                    }
                }
                sleep(LOOKUP_INTERVAL).await;
            }
            std::future::pending::<()>().await
        };
        tokio::select! {
            () = bam_leaves => {}
            () = look_up_address => {}
        }
    }

    /// The Shredstream address of the lowest-latency Block Engine that has one.
    async fn find_shredstream_receiver_address(
        config: &BlockEngineConfig,
    ) -> crate::proxy::Result<Option<SocketAddr>> {
        let endpoint = Self::get_endpoint(&config.block_engine_url)?;
        Ok(Self::find_candidates(&endpoint, config)
            .await?
            .into_values()
            .filter_map(|(address, latency_us)| Some((latency_us, address?)))
            .min()
            .map(|(_latency_us, address)| address))
    }

    /// The reachable regional Block Engines, or the global one if there are none or autoconfig is
    /// off.
    async fn find_candidates(
        endpoint: &Endpoint,
        config: &BlockEngineConfig,
    ) -> crate::proxy::Result<ahash::HashMap<String, (Option<SocketAddr>, u64)>> {
        let endpoints = Self::get_block_engine_endpoints(endpoint).await?;
        if !config.disable_block_engine_autoconfig {
            let candidates = Self::probe_and_rank_endpoints(endpoints.regioned_endpoints).await;
            if !candidates.is_empty() {
                return Ok(candidates);
            }
        }
        let Some(global) = endpoints.global_endpoint else {
            return Err(ProxyError::BlockEngineEndpointError(
                "Block engine configuration failed: no reachable endpoints found".to_owned(),
            ));
        };
        Ok(ahash::HashMap::from_iter([(
            global.block_engine_url,
            (
                Self::resolve_shredstream_receiver_address(&global.shredstream_receiver_address),
                u64::MAX,
            ),
        )]))
    }

    fn map_bam_enabled(bam_enabled: &Arc<AtomicU8>, err: ProxyError) -> ProxyError {
        match BamConnectionState::from(bam_enabled.load(Ordering::Acquire)) {
            BamConnectionState::Disconnected => err,
            BamConnectionState::Connecting
            | BamConnectionState::DrainingBlockEngine
            | BamConnectionState::BlockEngineDrained
            | BamConnectionState::Connected => ProxyError::BamEnabled,
        }
    }

    async fn connect_auth_and_stream(
        ctx: &StageContext,
        backend_endpoint: &Endpoint,
        local_config: &BlockEngineConfig,
        maybe_shredstream_socket: Option<SocketAddr>,
    ) -> crate::proxy::Result<()> {
        const MAINTENANCE_TICK: Duration = Duration::from_secs(10 * 60);
        const TOKEN_DATAPOINTS: [&str; 2] = [
            "block_engine_stage-tokens_generated",
            "block_engine_stage-refresh_access_token",
        ];

        // Get a copy of configs here in case they have changed at runtime
        let keypair = ctx.cluster_info.keypair();

        debug!("connecting to auth: {}", backend_endpoint.uri());
        let block_engine_url = backend_endpoint.uri().to_string();
        let mut auth_refresh_state = auth_client_from_endpoint(
            backend_endpoint,
            keypair.as_ref(),
            block_engine_url.clone(),
            TOKEN_DATAPOINTS,
        )
        .await?;

        debug!("connecting to block engine: {}", backend_endpoint.uri());
        let block_engine_channel = timeout(CONNECTION_TIMEOUT, backend_endpoint.connect())
            .await
            .map_err(|_| ProxyError::BlockEngineConnectionTimeout)?
            .map_err(|err| ProxyError::BlockEngineConnectionError(Box::new(err)))?;
        let mut client = BlockEngineValidatorClient::with_interceptor(
            block_engine_channel,
            auth_refresh_state.interceptor(),
        );

        let mut packet_stream = call_with_timeout(
            "block_engine_subscribe_packets",
            CONNECTION_TIMEOUT,
            client.subscribe_packets(block_engine::SubscribePacketsRequest {}),
        )
        .await?;

        let mut bundle_stream = call_with_timeout(
            "subscribe_bundles",
            CONNECTION_TIMEOUT,
            client.subscribe_bundles(block_engine::SubscribeBundlesRequest {}),
        )
        .await?;

        Self::refresh_block_builder_fee_info(ctx, &mut client, &block_engine_url).await?;

        // Keep the Block Engine connection and its Shredstream destination in sync. Failed
        // connection setup must not publish a candidate's destination.
        ctx.shredstream_receiver_address
            .store(Arc::new(maybe_shredstream_socket));
        datapoint_info!(
            "block_engine_stage-connected",
            ("url", block_engine_url, String),
            ("count", 1, i64),
        );

        let mut block_engine_stats = BlockEngineStageStats::default();
        let mut metrics_and_auth_tick = interval(METRICS_TICK);
        let mut maintenance_tick = interval(MAINTENANCE_TICK);

        info!("connected to packet and bundle stream");

        while !ctx.exit.load(Ordering::Relaxed) {
            if ctx.bam_enabled.load(Ordering::Acquire) > BamConnectionState::Connecting as u8 {
                info!("bam enabled, exiting block engine stage");
                break;
            }

            tokio::select! {
                maybe_packet = packet_stream.message() => {
                    let resp = maybe_packet
                        .map_err(ProxyError::from)?
                        .ok_or(ProxyError::GrpcStreamDisconnected)?;
                    Self::handle_block_engine_packets(resp, &ctx.packet_tx, &ctx.banking_packet_sender, local_config.trust_packets, &mut block_engine_stats)?;
                }
                maybe_bundles = bundle_stream.message() => {
                    let resp = maybe_bundles
                        .map_err(ProxyError::from)?
                        .ok_or(ProxyError::GrpcStreamDisconnected)?;
                    Self::handle_block_engine_bundles(resp, &ctx.bundle_tx, &mut block_engine_stats)?;
                }
                _ = metrics_and_auth_tick.tick() => {
                    block_engine_stats = BlockEngineStageStats::default();

                    if ctx.block_engine_config.load().as_ref() != local_config {
                        return Err(ProxyError::BlockEngineConfigChanged);
                    }

                    auth_refresh_state.maybe_refresh(&ctx.cluster_info).await?;
                }
                _ = maintenance_tick.tick() => {
                    Self::refresh_block_builder_fee_info(ctx, &mut client, &block_engine_url).await?;
                }
            }
        }

        drop(block_engine_stats);
        datapoint_info!(
            "block_engine_stage-connect",
            "type" => "closed_connection",
            ("url", block_engine_url, String),
            ("count", 1, i64),
        );
        Ok(())
    }

    /// Build an Endpoint from the URL provided
    fn get_endpoint(block_engine_url: &str) -> Result<Endpoint, ProxyError> {
        endpoint_from_url(block_engine_url).map_err(ProxyError::BlockEngineEndpointError)
    }

    fn rank_candidate_endpoints(
        candidates: ahash::HashMap<String, (Option<SocketAddr>, u64)>,
    ) -> impl Iterator<Item = Result<(String, Endpoint, Option<SocketAddr>, u64), ProxyError>> {
        candidates
            .into_iter()
            .sorted_unstable_by_key(|(_url, (_shredstream_socket, latency_us))| *latency_us)
            .map(
                |(block_engine_url, (maybe_shredstream_socket, latency_us))| {
                    let backend_endpoint = Self::get_endpoint(&block_engine_url)?;
                    Ok((
                        block_engine_url,
                        backend_endpoint,
                        maybe_shredstream_socket,
                        latency_us,
                    ))
                },
            )
    }

    async fn probe_grpc_rtt_us(block_engine_url: &str) -> Result<u64, ProbeError> {
        const PROBE_COUNT: usize = 3;

        // Connect once and probe multiple times so we're not ranking on handshake costs.
        let endpoint = Self::get_endpoint(block_engine_url)?;
        let channel = timeout(CONNECTION_TIMEOUT, endpoint.connect())
            .await
            .map_err(|_| ProbeError::ConnectTimeout)??;

        let mut client = BlockEngineValidatorClient::new(channel);

        let mut best_us: u64 = u64::MAX;
        for sample in 0..PROBE_COUNT {
            let start = Instant::now();
            let res = timeout(
                CONNECTION_TIMEOUT,
                client.get_block_engine_endpoints(GetBlockEngineEndpointRequest {}),
            )
            .await;
            match res {
                Ok(Ok(_resp)) => {
                    let elapsed_us = start.elapsed().as_micros() as u64;
                    best_us = best_us.min(elapsed_us);
                    datapoint_info!(
                        "block_engine_stage-autoconfig_ping",
                        "method" => "grpc",
                        ("endpoint", block_engine_url, String),
                        ("latency_us", elapsed_us, i64),
                        ("sample", sample, i64),
                    );
                }
                Ok(Err(status)) => {
                    datapoint_warn!(
                        "block_engine_stage-autoconfig_error",
                        "type" => "probe_request",
                        ("url", block_engine_url, String),
                        ("count", 1, i64),
                        ("err", ProxyError::from(status).to_string(), String),
                    );
                }
                Err(_elapsed) => {
                    datapoint_warn!(
                        "block_engine_stage-autoconfig_error",
                        "type" => "probe_timeout",
                        ("url", block_engine_url, String),
                        ("count", 1, i64),
                        ("err", "timeout", String),
                    );
                }
            }
        }

        (best_us != u64::MAX)
            .then_some(best_us)
            .ok_or(ProbeError::NoSuccessfulSamples)
    }

    /// Probe all candidate endpoints concurrently, aggregate best RTT per endpoint.
    async fn probe_and_rank_endpoints(
        endpoints: Vec<BlockEngineEndpoint>,
    ) -> ahash::HashMap<
        String, /* block engine url */
        (
            Option<SocketAddr>, /* shredstream receiver, fallable when DNS can't resolve */
            u64,                /* latency us */
        ),
    > {
        let regioned_count = endpoints.len();
        let mut agg_endpoints = ahash::HashMap::with_capacity(regioned_count);
        let mut best_endpoint_url = String::new();
        let mut best_endpoint_rtt_us = u64::MAX;

        // Probes run on the runtime's workers. A probe that panics fails to join and is
        // skipped; a validator's panic hook exits the process first.
        let probes = endpoints.into_iter().map(|endpoint| {
            tokio::spawn(async move {
                let rtt_res = Self::probe_grpc_rtt_us(&endpoint.block_engine_url).await;
                (endpoint, rtt_res)
            })
        });
        for (endpoint, rtt_res) in futures::future::join_all(probes)
            .await
            .into_iter()
            .flatten()
        {
            let rtt_us = match rtt_res {
                Ok(v) => v,
                // Each failed sample already reported its own row.
                Err(ProbeError::NoSuccessfulSamples) => continue,
                Err(e) => {
                    datapoint_warn!(
                        "block_engine_stage-autoconfig_error",
                        "type" => "probe",
                        ("url", endpoint.block_engine_url.as_str(), String),
                        ("count", 1, i64),
                        ("err", e.to_string(), String),
                    );
                    continue;
                }
            };

            if rtt_us <= best_endpoint_rtt_us {
                best_endpoint_rtt_us = rtt_us;
                best_endpoint_url = endpoint.block_engine_url.clone();
            }

            agg_endpoints
                .entry(endpoint.block_engine_url)
                .and_modify(|(_shredstream_socket, best_rtt_us)| {
                    *best_rtt_us = rtt_us.min(*best_rtt_us)
                })
                .or_insert_with(|| {
                    let maybe_shredstream_socket = Self::resolve_shredstream_receiver_address(
                        &endpoint.shredstream_receiver_address,
                    );
                    (maybe_shredstream_socket, rtt_us)
                });
        }

        let latency_us = (best_endpoint_rtt_us != u64::MAX).then_some(best_endpoint_rtt_us as i64);
        datapoint_info!(
            "block_engine_stage-autoconfig",
            ("regioned_count", regioned_count, i64),
            ("endpoints_count", agg_endpoints.len(), i64),
            ("best_endpoint_url", best_endpoint_url.as_str(), String),
            ("best_endpoint_latency_us", latency_us, Option<i64>),
            ("count", 1, i64),
        );

        agg_endpoints
    }

    fn handle_block_engine_bundles(
        bundles_response: block_engine::SubscribeBundlesResponse,
        bundle_sender: &Sender<Vec<PacketBatch>>,
        block_engine_stats: &mut BlockEngineStageStats,
    ) -> crate::proxy::Result<()> {
        let mut bundle_packets = 0u64;
        let bundles: Vec<PacketBatch> = bundles_response
            .bundles
            .into_iter()
            .filter_map(|bundle| {
                let Some(inner) = bundle.bundle else {
                    block_engine_stats.num_empty_bundles += 1;
                    return None;
                };
                let packet_batch = proto_packets_to_batch(inner.packets);
                bundle_packets += packet_batch.len() as u64;
                Some(packet_batch)
            })
            .collect();
        block_engine_stats.num_bundles += bundles.len() as u64;
        block_engine_stats.num_bundle_packets += bundle_packets;

        // NOTE: bundles are sanitized in bundle_sanitizer module
        bundle_sender
            .send(bundles)
            .map_err(|_| ProxyError::PacketForwardError)
    }

    fn handle_block_engine_packets(
        resp: block_engine::SubscribePacketsResponse,
        packet_tx: &agave_wake_channel::Sender<PacketBatch>,
        banking_packet_sender: &BankingPacketSender,
        trust_packets: bool,
        block_engine_stats: &mut BlockEngineStageStats,
    ) -> crate::proxy::Result<()> {
        let Some(batch) = resp.batch.filter(|batch| !batch.packets.is_empty()) else {
            block_engine_stats.num_empty_packets += 1;
            return Ok(());
        };
        let packet_batch = proto_packets_to_batch(batch.packets);
        block_engine_stats.num_packets += packet_batch.len() as u64;

        let sent = if trust_packets {
            banking_packet_sender.send(Arc::new(packet_batch)).is_ok()
        } else {
            packet_tx.send(packet_batch).is_ok()
        };
        sent.then_some(()).ok_or(ProxyError::PacketForwardError)
    }

    /// An empty URL is valid and disconnects.
    pub fn validate_config(config: &BlockEngineConfig) -> crate::proxy::Result<()> {
        if !config.block_engine_url.is_empty() {
            Self::get_endpoint(&config.block_engine_url)?;
        }
        Ok(())
    }

    async fn get_block_engine_endpoints(
        backend_endpoint: &Endpoint,
    ) -> crate::proxy::Result<block_engine::GetBlockEngineEndpointResponse> {
        let channel = timeout(CONNECTION_TIMEOUT, backend_endpoint.connect())
            .await
            .map_err(|_| ProxyError::BlockEngineConnectionTimeout)?
            .map_err(|e| ProxyError::BlockEngineConnectionError(Box::new(e)))?;
        let mut client = BlockEngineValidatorClient::new(channel);
        call_with_timeout(
            "get_block_engine_endpoints",
            CONNECTION_TIMEOUT,
            client.get_block_engine_endpoints(GetBlockEngineEndpointRequest {}),
        )
        .await
    }

    fn resolve_shredstream_receiver_address(address: &str) -> Option<SocketAddr> {
        address
            .to_socket_addrs()
            .inspect_err(|e| {
                datapoint_warn!(
                    "block_engine_stage-autoconfig_error",
                    "type" => "shredstream_resolve",
                    ("address", address, String),
                    ("count", 1, i64),
                    ("err", e.to_string(), String),
                );
            })
            .ok()
            .and_then(|mut shredstream_sockets| shredstream_sockets.next())
    }

    async fn refresh_block_builder_fee_info(
        ctx: &StageContext,
        client: &mut BlockEngineValidatorClient<InterceptedService<Channel, AuthInterceptor>>,
        block_engine_url: &str,
    ) -> crate::proxy::Result<()> {
        let block_builder_info = call_with_timeout(
            "get_block_builder_fee_info",
            CONNECTION_TIMEOUT,
            client.get_block_builder_fee_info(BlockBuilderFeeInfoRequest {}),
        )
        .await?;
        if block_builder_info.commission > 100 {
            return Err(ProxyError::BlockEngineEndpointError(
                "block builder commission must be <= 100".to_string(),
            ));
        }
        let Ok(block_builder) = Pubkey::from_str(&block_builder_info.pubkey) else {
            datapoint_warn!(
                "block_engine_stage-block_builder_pubkey_parse_error",
                ("url", block_engine_url, String),
                ("pubkey", &block_builder_info.pubkey, String),
                ("count", 1, i64),
            );
            return Err(ProxyError::BlockEngineEndpointError(
                "invalid block builder pubkey".to_string(),
            ));
        };
        if block_builder == Pubkey::default() {
            return Err(ProxyError::BlockEngineEndpointError(
                "missing block builder config".to_string(),
            ));
        }
        let current = ctx.block_builder_fee_info.load();
        if ctx.bam_enabled.load(Ordering::Acquire) > BamConnectionState::Connecting as u8 {
            return Err(ProxyError::BamEnabled);
        }
        let new_fee_info = Arc::new(BlockBuilderFeeInfo {
            block_builder,
            block_builder_commission: block_builder_info.commission,
        });
        if !Self::try_publish_block_builder_fee_info(
            &ctx.block_builder_fee_info,
            &current,
            new_fee_info,
        ) {
            return Err(ProxyError::BamEnabled);
        }
        Ok(())
    }

    fn try_publish_block_builder_fee_info(
        block_builder_fee_info: &ArcSwap<BlockBuilderFeeInfo>,
        current: &Arc<BlockBuilderFeeInfo>,
        new: Arc<BlockBuilderFeeInfo>,
    ) -> bool {
        Arc::ptr_eq(
            &block_builder_fee_info.compare_and_swap(current, new),
            current,
        )
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::banking_channels::channel_for_test,
        block_engine::{
            BlockBuilderFeeInfoResponse, GetBlockEngineEndpointResponse, SubscribeBundlesRequest,
            SubscribeBundlesResponse, SubscribePacketsRequest, SubscribePacketsResponse,
            block_engine_validator_server::{BlockEngineValidator, BlockEngineValidatorServer},
        },
        solana_gossip::contact_info::ContactInfo,
        solana_keypair::Keypair,
        solana_net_utils::SocketAddrSpace,
        solana_signer::Signer,
        test_case::test_case,
        tonic::{Request, Response, Status, transport::Server},
    };

    /// Lists its endpoints and refuses everything else.
    struct EndpointServer(GetBlockEngineEndpointResponse);

    #[tonic::async_trait]
    impl BlockEngineValidator for EndpointServer {
        type SubscribePacketsStream = tokio_stream::Empty<Result<SubscribePacketsResponse, Status>>;
        type SubscribeBundlesStream = tokio_stream::Empty<Result<SubscribeBundlesResponse, Status>>;

        async fn subscribe_packets(
            &self,
            _request: Request<SubscribePacketsRequest>,
        ) -> Result<Response<Self::SubscribePacketsStream>, Status> {
            Err(Status::unimplemented(""))
        }

        async fn subscribe_bundles(
            &self,
            _request: Request<SubscribeBundlesRequest>,
        ) -> Result<Response<Self::SubscribeBundlesStream>, Status> {
            Err(Status::unimplemented(""))
        }

        async fn get_block_builder_fee_info(
            &self,
            _request: Request<BlockBuilderFeeInfoRequest>,
        ) -> Result<Response<BlockBuilderFeeInfoResponse>, Status> {
            Err(Status::unimplemented(""))
        }

        async fn get_block_engine_endpoints(
            &self,
            _request: Request<GetBlockEngineEndpointRequest>,
        ) -> Result<Response<GetBlockEngineEndpointResponse>, Status> {
            Ok(Response::new(self.0.clone()))
        }
    }

    fn context_with_bam_connected(config: BlockEngineConfig) -> StageContext {
        let keypair = Arc::new(Keypair::new());
        StageContext {
            block_engine_config: Arc::new(ArcSwap::from_pointee(config)),
            cluster_info: Arc::new(ClusterInfo::new(
                ContactInfo::new_localhost(&keypair.pubkey(), 0),
                keypair,
                SocketAddrSpace::Unspecified,
            )),
            bundle_tx: crossbeam_channel::unbounded().0,
            packet_tx: agave_wake_channel::unbounded().0,
            banking_packet_sender: channel_for_test().0,
            exit: Arc::default(),
            block_builder_fee_info: Arc::default(),
            shredstream_receiver_address: Arc::default(),
            bam_enabled: Arc::new(AtomicU8::new(BamConnectionState::Connected as u8)),
        }
    }

    #[test_case(false, "127.0.0.1:2"; "best region")]
    #[test_case(true, "127.0.0.1:1"; "global without autoconfig")]
    #[tokio::test]
    async fn shredstream_address_is_looked_up_while_bam_is_connected(
        disable_block_engine_autoconfig: bool,
        expected: &str,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let block_engine_url = format!("http://{}", listener.local_addr().unwrap());
        let endpoint = |shredstream: &str| BlockEngineEndpoint {
            block_engine_url: block_engine_url.clone(),
            shredstream_receiver_address: shredstream.to_string(),
        };
        let server =
            BlockEngineValidatorServer::new(EndpointServer(GetBlockEngineEndpointResponse {
                global_endpoint: Some(endpoint("127.0.0.1:1")),
                regioned_endpoints: vec![endpoint("127.0.0.1:2")],
            }));
        tokio::spawn(
            Server::builder()
                .add_service(server)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let ctx = context_with_bam_connected(BlockEngineConfig {
            disable_block_engine_autoconfig,
            ..config(&block_engine_url)
        });
        let config = ctx.block_engine_config.load_full();

        let bam_leaves_once_set = async {
            while ctx.shredstream_receiver_address.load().is_none() {
                sleep(Duration::from_millis(10)).await;
            }
            ctx.bam_enabled
                .store(BamConnectionState::Disconnected as u8, Ordering::Release);
        };
        let (result, ()) = timeout(CONNECTION_TIMEOUT, async {
            tokio::join!(
                BlockEngineStage::connect_auth_and_stream_maybe_autoconfig(&ctx, &config),
                bam_leaves_once_set
            )
        })
        .await
        .unwrap();
        result.unwrap();
        assert_eq!(
            **ctx.shredstream_receiver_address.load(),
            Some(expected.parse().unwrap())
        );
    }

    #[tokio::test(start_paused = true)]
    async fn hung_shredstream_lookup_does_not_delay_the_fallback_from_bam() {
        // Never answers.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let ctx = context_with_bam_connected(config(&url));
        let config = ctx.block_engine_config.load_full();

        let start = tokio::time::Instant::now();
        let bam_leaves = async {
            sleep(Duration::from_millis(1500)).await;
            ctx.bam_enabled
                .store(BamConnectionState::Disconnected as u8, Ordering::Release);
        };
        let (result, ()) = tokio::join!(
            BlockEngineStage::connect_auth_and_stream_maybe_autoconfig(&ctx, &config),
            bam_leaves
        );
        result.unwrap();
        assert!(start.elapsed() < Duration::from_secs(3));
        assert!(ctx.shredstream_receiver_address.load().is_none());
    }

    fn config(block_engine_url: &str) -> BlockEngineConfig {
        BlockEngineConfig {
            block_engine_url: block_engine_url.to_string(),
            ..BlockEngineConfig::default()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn endpoint_discovery_times_out_when_block_engine_never_responds() {
        // The kernel completes the TCP handshake into the backlog, so this usually ends at the
        // request timeout; nothing ever answers.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let endpoint = BlockEngineStage::get_endpoint(&url).unwrap();

        let result = timeout(
            CONNECTION_TIMEOUT * 3,
            BlockEngineStage::get_block_engine_endpoints(&endpoint),
        )
        .await
        .expect("endpoint discovery should time out on its own");
        assert!(matches!(
            result,
            Err(ProxyError::BlockEngineConnectionTimeout | ProxyError::MethodTimeout(_))
        ));
    }

    #[test]
    fn autoconfig_ranking_preserves_candidate_endpoint_and_shredstream() {
        let first_url = "https://localhost:1111";
        let configured_url = "https://localhost:2222";
        let first_shredstream = "127.0.0.1:1111".parse().unwrap();
        let configured_shredstream = "127.0.0.1:2222".parse().unwrap();
        let candidates = ahash::HashMap::from_iter([
            (first_url.to_string(), (Some(first_shredstream), 1)),
            (
                configured_url.to_string(),
                (Some(configured_shredstream), 2),
            ),
        ]);

        let ranked = BlockEngineStage::rank_candidate_endpoints(candidates)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let attempts = ranked
            .iter()
            .map(|(url, endpoint, shredstream, _latency_us)| {
                (
                    url.as_str(),
                    endpoint.uri().authority().unwrap().as_str(),
                    *shredstream,
                )
            })
            .collect_vec();

        assert_eq!(
            attempts,
            [
                (first_url, "localhost:1111", Some(first_shredstream)),
                (
                    configured_url,
                    "localhost:2222",
                    Some(configured_shredstream),
                ),
            ]
        );
    }

    #[test]
    fn stale_block_engine_fee_info_does_not_overwrite_bam() {
        let fee_info = ArcSwap::from_pointee(BlockBuilderFeeInfo::default());
        let stale = fee_info.load();
        let bam = Arc::new(BlockBuilderFeeInfo::default());
        fee_info.store(bam.clone());

        assert!(!BlockEngineStage::try_publish_block_builder_fee_info(
            &fee_info,
            &stale,
            Arc::new(BlockBuilderFeeInfo::default()),
        ));
        assert!(Arc::ptr_eq(&fee_info.load(), &bam));
    }
}
