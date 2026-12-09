//! Maintains a connection to the Block Engine.
//!
//! The Block Engine is responsible for the following:
//! - Acts as a system that sends high profit bundles and transactions to a validator.
//! - Sends transactions and bundles to the validator.

use {
    crate::{
        bam_dependencies::BamConnectionState,
        banking_channels::BankingPacketSender,
        packet_bundle::PacketBundle,
        proxy::{
            CONNECTION_BACKOFF, CONNECTION_TIMEOUT, METRICS_TICK, ProxyError,
            auth::{AuthInterceptor, auth_client_from_endpoint},
            call_with_timeout, proto_packets_to_batch, report_proxy_error, spawn_runtime_thread,
        },
        tonic_endpoint,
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

/// The stage task's handles, set once in `new`.
struct StageContext {
    block_engine_config: Arc<ArcSwap<BlockEngineConfig>>,
    cluster_info: Arc<ClusterInfo>,
    bundle_tx: Sender<Vec<PacketBundle>>,
    packet_tx: agave_wake_channel::Sender<PacketBatch>,
    banking_packet_sender: BankingPacketSender,
    exit: Arc<AtomicBool>,
    block_builder_fee_info: Arc<ArcSwap<BlockBuilderFeeInfo>>,
    shredstream_receiver_address: Arc<ArcSwap<Option<SocketAddr>>>,
    bam_enabled: Arc<AtomicU8>,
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
    pub fn new(
        block_engine_config: Arc<ArcSwap<BlockEngineConfig>>,
        // Channel that bundles get piped through.
        bundle_tx: Sender<Vec<PacketBundle>>,
        // The keypair stored here is used to sign auth challenges.
        cluster_info: Arc<ClusterInfo>,
        // Channel that non-trusted packets get piped through.
        packet_tx: agave_wake_channel::Sender<PacketBatch>,
        // Channel that trusted packets get piped through.
        banking_packet_sender: BankingPacketSender,
        exit: Arc<AtomicBool>,
        block_builder_fee_info: &Arc<ArcSwap<BlockBuilderFeeInfo>>,
        shredstream_receiver_address: Arc<ArcSwap<Option<SocketAddr>>>,
        bam_enabled: Arc<AtomicU8>,
    ) -> Self {
        let ctx = StageContext {
            block_engine_config,
            cluster_info,
            bundle_tx,
            packet_tx,
            banking_packet_sender,
            exit,
            block_builder_fee_info: block_builder_fee_info.clone(),
            shredstream_receiver_address,
            bam_enabled,
        };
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
            // Wait until a valid config is supplied (either initially or by admin rpc)
            // Use if!/else here to avoid extra CONNECTION_BACKOFF wait on successful termination
            let local_block_engine_config = ctx.block_engine_config.load();
            if !Self::is_valid_block_engine_config(&local_block_engine_config) {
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
            tokio::time::sleep(Duration::from_millis(1000)).await;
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
        let endpoints = Self::get_block_engine_endpoints(&endpoint).await?;
        let candidates = Self::probe_and_rank_endpoints(endpoints.regioned_endpoints).await;
        let candidates = if candidates.is_empty() {
            let Some(global) = endpoints.global_endpoint else {
                return Err(ProxyError::BlockEngineEndpointError(
                    "Block engine configuration failed: no reachable endpoints found".to_owned(),
                ));
            };

            ahash::HashMap::from_iter([(
                global.block_engine_url,
                (
                    Self::resolve_shredstream_receiver_address(
                        &global.shredstream_receiver_address,
                    ),
                    u64::MAX,
                ),
            )])
        } else {
            candidates
        };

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

    fn map_bam_enabled(bam_enabled: &Arc<AtomicU8>, err: ProxyError) -> ProxyError {
        match BamConnectionState::from_u8(bam_enabled.load(Ordering::Acquire)) {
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

        // Get a copy of configs here in case they have changed at runtime
        let keypair = ctx.cluster_info.keypair();

        debug!("connecting to auth: {}", backend_endpoint.uri());
        let mut auth_refresh_state =
            auth_client_from_endpoint(backend_endpoint, keypair.as_ref()).await?;

        let block_engine_url = backend_endpoint.uri().to_string();
        datapoint_info!(
            "block_engine_stage-tokens_generated",
            ("url", block_engine_url, String),
            ("count", 1, i64),
        );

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

        Self::refresh_block_builder_fee_info(
            &mut client,
            &ctx.block_builder_fee_info,
            &block_engine_url,
            &ctx.bam_enabled,
        )
        .await?;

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

                    auth_refresh_state.validate_identity(ctx.cluster_info.id())?;

                    if ctx.block_engine_config.load().as_ref() != local_config {
                        return Err(ProxyError::BlockEngineConfigChanged);
                    }

                    let (access_token_refreshed, refresh_token_refreshed) =
                        auth_refresh_state.maybe_refresh(&ctx.cluster_info).await?;

                    if access_token_refreshed {
                        datapoint_info!(
                            "block_engine_stage-refresh_access_token",
                            ("url", &block_engine_url, String),
                            ("count", 1, i64),
                        );
                    }
                    if refresh_token_refreshed {
                        datapoint_info!(
                            "block_engine_stage-tokens_generated",
                            ("url", &block_engine_url, String),
                            ("count", 1, i64),
                        );
                    }
                }
                _ = maintenance_tick.tick() => {
                    Self::refresh_block_builder_fee_info(
                        &mut client,
                        &ctx.block_builder_fee_info,
                        &block_engine_url,
                        &ctx.bam_enabled,
                    ).await?;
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
        tonic_endpoint::endpoint_from_url(block_engine_url).map_err(|_| {
            ProxyError::BlockEngineEndpointError(format!(
                "invalid block engine url or tls config: {block_engine_url}",
            ))
        })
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
        let mut any_success = false;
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
                    any_success = true;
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

        if any_success {
            Ok(best_us)
        } else {
            Err(ProbeError::NoSuccessfulSamples)
        }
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
        bundle_sender: &Sender<Vec<PacketBundle>>,
        block_engine_stats: &mut BlockEngineStageStats,
    ) -> crate::proxy::Result<()> {
        let mut bundle_packets = 0u64;
        let bundles: Vec<PacketBundle> = bundles_response
            .bundles
            .into_iter()
            .filter_map(|bundle| {
                let Some(inner) = bundle.bundle else {
                    block_engine_stats.num_empty_bundles += 1;
                    return None;
                };
                let packet_batch = proto_packets_to_batch(inner.packets);
                bundle_packets += packet_batch.len() as u64;
                Some(PacketBundle::new(packet_batch))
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

        if trust_packets {
            banking_packet_sender
                .send(Arc::new(packet_batch))
                .map_err(|_| ProxyError::PacketForwardError)?;
        } else {
            packet_tx
                .send(packet_batch)
                .map_err(|_| ProxyError::PacketForwardError)?;
        }
        Ok(())
    }

    pub fn is_valid_block_engine_config(config: &BlockEngineConfig) -> bool {
        if config.block_engine_url.is_empty() {
            warn!("can't connect to block_engine. missing block_engine_url.");
            return false;
        }
        if let Err(e) = Self::get_endpoint(&config.block_engine_url) {
            error!("can't connect to block engine. error creating block engine endpoint - {e}");
            return false;
        }
        true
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
        client: &mut BlockEngineValidatorClient<InterceptedService<Channel, AuthInterceptor>>,
        block_builder_fee_info: &Arc<ArcSwap<BlockBuilderFeeInfo>>,
        block_engine_url: &str,
        bam_enabled: &Arc<AtomicU8>,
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
        let current = block_builder_fee_info.load();
        if bam_enabled.load(Ordering::Acquire) > BamConnectionState::Connecting as u8 {
            return Err(ProxyError::BamEnabled);
        }
        let new_fee_info = Arc::new(BlockBuilderFeeInfo {
            block_builder,
            block_builder_commission: block_builder_info.commission,
        });
        if !Self::try_publish_block_builder_fee_info(block_builder_fee_info, &current, new_fee_info)
        {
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
    use super::*;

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
    fn block_engine_config_validation_uses_runtime_endpoint_builder() {
        assert!(BlockEngineStage::is_valid_block_engine_config(&config(
            "https://localhost:443"
        )));
        assert!(!BlockEngineStage::is_valid_block_engine_config(&config(
            "not a valid url"
        )));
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
