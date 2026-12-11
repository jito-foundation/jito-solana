//! Maintains a connection to the Relayer.
//!
//! The external Relayer is responsible for the following:
//! - Acts as a TPU proxy.
//! - Sends transactions to the validator.
//! - Does not bundles to avoid DOS vector.
//! - When validator connects, it changes its TPU and TPU forward address to the relayer.
//! - Expected to send heartbeat to validator as watchdog. If watchdog times out, the validator
//!   disconnects and reverts the TPU and TPU forward settings.

use {
    crate::{
        proxy::{
            CONNECTION_BACKOFF, CONNECTION_TIMEOUT, HeartbeatEvent, METRICS_TICK, ProxyError,
            auth::auth_client_from_endpoint, call_with_timeout, proto_packets_to_batch,
            report_proxy_error, spawn_runtime_thread,
        },
        tonic_endpoint,
    },
    arc_swap::ArcSwap,
    crossbeam_channel::Sender,
    jito_protos::proto::relayer::{self, relayer_client::RelayerClient},
    solana_gossip::cluster_info::ClusterInfo,
    solana_perf::packet::PacketBatch,
    std::{
        net::{IpAddr, Ipv4Addr, SocketAddr},
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        thread::{self, JoinHandle},
        time::{Duration, Instant},
    },
    tokio::time::{interval, sleep, timeout},
    tonic::transport::Endpoint,
};

#[derive(Default)]
struct RelayerStageStats {
    num_empty_messages: u64,
    num_packets: u64,
    num_heartbeats: u64,
}

impl Drop for RelayerStageStats {
    // Reports on replacement and when the stream ends, so the last partial interval is kept.
    fn drop(&mut self) {
        datapoint_info!(
            "relayer_stage-stats",
            ("num_empty_messages", self.num_empty_messages, i64),
            ("num_packets", self.num_packets, i64),
            ("num_heartbeats", self.num_heartbeats, i64),
        );
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RelayerConfig {
    /// Relayer URL
    pub relayer_url: String,
    /// Interval at which heartbeats are expected.
    pub expected_heartbeat_interval: Duration,
    /// The max tolerable age of the last heartbeat.
    pub oldest_allowed_heartbeat: Duration,
}

pub struct RelayerStage {
    t_hdl: JoinHandle<()>,
}

impl RelayerStage {
    pub fn new(
        relayer_config: Arc<ArcSwap<RelayerConfig>>,
        // The keypair stored here is used to sign auth challenges.
        cluster_info: Arc<ClusterInfo>,
        // Channel that server-sent heartbeats are piped through.
        heartbeat_tx: Sender<HeartbeatEvent>,
        // Channel that non-trusted streamed packets are piped through.
        packet_tx: agave_wake_channel::Sender<PacketBatch>,
        exit: Arc<AtomicBool>,
    ) -> Self {
        let t_hdl = spawn_runtime_thread("relayer-stage", "solRelayerRt", move || {
            Self::start(relayer_config, cluster_info, heartbeat_tx, packet_tx, exit)
        });
        Self { t_hdl }
    }

    pub fn join(self) -> thread::Result<()> {
        self.t_hdl.join()
    }

    async fn start(
        relayer_config: Arc<ArcSwap<RelayerConfig>>,
        cluster_info: Arc<ClusterInfo>,
        heartbeat_tx: Sender<HeartbeatEvent>,
        packet_tx: agave_wake_channel::Sender<PacketBatch>,
        exit: Arc<AtomicBool>,
    ) {
        while !exit.load(Ordering::Relaxed) {
            // Wait until a valid config is supplied (either initially or by admin rpc)
            // Use if!/else here to avoid extra CONNECTION_BACKOFF wait on successful termination
            let local_relayer_config = relayer_config.load();
            if !Self::is_valid_relayer_config(&local_relayer_config) {
                sleep(CONNECTION_BACKOFF).await;
            } else if let Err(e) = Self::connect_auth_and_stream(
                &local_relayer_config,
                &relayer_config,
                &cluster_info,
                &heartbeat_tx,
                &packet_tx,
                &exit,
            )
            .await
            {
                report_proxy_error(e, "relayer", "relayer_stage-proxy_error");
                sleep(CONNECTION_BACKOFF).await;
            }
        }
    }

    async fn connect_auth_and_stream(
        local_relayer_config: &RelayerConfig,
        global_relayer_config: &Arc<ArcSwap<RelayerConfig>>,
        cluster_info: &Arc<ClusterInfo>,
        heartbeat_tx: &Sender<HeartbeatEvent>,
        packet_tx: &agave_wake_channel::Sender<PacketBatch>,
        exit: &Arc<AtomicBool>,
    ) -> crate::proxy::Result<()> {
        // Get a copy of configs here in case they have changed at runtime
        let keypair = cluster_info.keypair();
        let backend_endpoint = Self::get_endpoint(&local_relayer_config.relayer_url)?;

        debug!("connecting to auth: {}", local_relayer_config.relayer_url);
        let mut auth_refresh_state =
            auth_client_from_endpoint(&backend_endpoint, keypair.as_ref()).await?;

        datapoint_info!(
            "relayer_stage-tokens_generated",
            ("url", local_relayer_config.relayer_url, String),
            ("count", 1, i64),
        );
        debug!(
            "connecting to relayer: {}",
            local_relayer_config.relayer_url
        );
        let relayer_channel = timeout(CONNECTION_TIMEOUT, backend_endpoint.connect())
            .await
            .map_err(|_| ProxyError::RelayerConnectionTimeout)?
            .map_err(|err| ProxyError::RelayerConnectionError(crate::proxy::error_chain(&err)))?;
        let mut client =
            RelayerClient::with_interceptor(relayer_channel, auth_refresh_state.interceptor());

        let heartbeat_event: HeartbeatEvent = {
            let tpu_config = call_with_timeout(
                "relayer_get_tpu_configs",
                CONNECTION_TIMEOUT,
                client.get_tpu_configs(relayer::GetTpuConfigsRequest {}),
            )
            .await?;

            let tpu_addr = tpu_config
                .tpu
                .ok_or_else(|| ProxyError::MissingTpuSocket("tpu".to_string()))?;
            let tpu_forward_addr = tpu_config
                .tpu_forward
                .ok_or_else(|| ProxyError::MissingTpuSocket("tpu_fwd".to_string()))?;

            let tpu_ip = IpAddr::from(tpu_addr.ip.parse::<Ipv4Addr>()?);
            let tpu_forward_ip = IpAddr::from(tpu_forward_addr.ip.parse::<Ipv4Addr>()?);

            let tpu_socket = SocketAddr::new(tpu_ip, tpu_addr.port as u16);
            let tpu_forward_socket = SocketAddr::new(tpu_forward_ip, tpu_forward_addr.port as u16);
            (tpu_socket, tpu_forward_socket)
        };

        let mut packet_stream = call_with_timeout(
            "relayer_subscribe_packets",
            CONNECTION_TIMEOUT,
            client.subscribe_packets(relayer::SubscribePacketsRequest {}),
        )
        .await?;

        let mut relayer_stats = RelayerStageStats::default();
        let mut metrics_and_auth_tick = interval(METRICS_TICK);

        let mut heartbeat_check_interval =
            interval(local_relayer_config.expected_heartbeat_interval);
        let mut last_heartbeat_ts = Instant::now();

        info!("connected to packet stream");

        while !exit.load(Ordering::Relaxed) {
            tokio::select! {
                maybe_msg = packet_stream.message() => {
                    let resp = maybe_msg
                        .map_err(ProxyError::from)?
                        .ok_or(ProxyError::GrpcStreamDisconnected)?;
                    Self::handle_relayer_packets(resp, heartbeat_event, heartbeat_tx, &mut last_heartbeat_ts, packet_tx, &mut relayer_stats)?;
                }
                _ = heartbeat_check_interval.tick() => {
                    if last_heartbeat_ts.elapsed() > local_relayer_config.oldest_allowed_heartbeat {
                        return Err(ProxyError::HeartbeatExpired);
                    }
                }
                _ = metrics_and_auth_tick.tick() => {
                    relayer_stats = RelayerStageStats::default();

                    auth_refresh_state.validate_identity(cluster_info.id())?;

                    if global_relayer_config.load().as_ref() != local_relayer_config {
                        return Err(ProxyError::RelayerConfigChanged);
                    }

                    let (access_token_refreshed, refresh_token_refreshed) =
                        auth_refresh_state.maybe_refresh(cluster_info).await?;

                    if access_token_refreshed {
                        datapoint_info!(
                            "relayer_stage-refresh_access_token",
                            ("url", &local_relayer_config.relayer_url, String),
                            ("count", 1, i64),
                        );
                    }
                    if refresh_token_refreshed {
                        datapoint_info!(
                            "relayer_stage-tokens_generated",
                            ("url", &local_relayer_config.relayer_url, String),
                            ("count", 1, i64),
                        );
                    }
                }
            }
        }
        Ok(())
    }

    fn handle_relayer_packets(
        subscribe_packets_resp: relayer::SubscribePacketsResponse,
        heartbeat_event: HeartbeatEvent,
        heartbeat_tx: &Sender<HeartbeatEvent>,
        last_heartbeat_ts: &mut Instant,
        packet_tx: &agave_wake_channel::Sender<PacketBatch>,
        relayer_stats: &mut RelayerStageStats,
    ) -> crate::proxy::Result<()> {
        match subscribe_packets_resp.msg {
            None => relayer_stats.num_empty_messages += 1,
            Some(relayer::subscribe_packets_response::Msg::Batch(proto_batch)) => {
                if proto_batch.packets.is_empty() {
                    relayer_stats.num_empty_messages += 1;
                    return Ok(());
                }

                let packet_batch = proto_packets_to_batch(proto_batch.packets);
                relayer_stats.num_packets += packet_batch.len() as u64;

                packet_tx
                    .send(packet_batch)
                    .map_err(|_| ProxyError::PacketForwardError)?;
            }
            Some(relayer::subscribe_packets_response::Msg::Heartbeat(_)) => {
                relayer_stats.num_heartbeats += 1;

                *last_heartbeat_ts = Instant::now();
                heartbeat_tx
                    .send(heartbeat_event)
                    .map_err(|_| ProxyError::HeartbeatChannelError)?;
            }
        }
        Ok(())
    }

    pub fn is_valid_relayer_config(config: &RelayerConfig) -> bool {
        if config.relayer_url.is_empty() {
            return false;
        }
        if config.oldest_allowed_heartbeat.is_zero() {
            error!("can't connect to relayer. oldest allowed heartbeat must be greater than 0.");
            return false;
        }
        if config.expected_heartbeat_interval.is_zero() {
            error!("can't connect to relayer. expected heartbeat interval must be greater than 0.");
            return false;
        }
        if let Err(e) = Self::get_endpoint(&config.relayer_url) {
            error!("can't connect to relayer. error creating relayer endpoint - {e}");
            return false;
        }
        true
    }

    fn get_endpoint(relayer_url: &str) -> crate::proxy::Result<Endpoint> {
        tonic_endpoint::endpoint_from_url(relayer_url).map_err(|_| {
            ProxyError::RelayerConnectionError(format!(
                "invalid relayer url or tls config: {relayer_url}"
            ))
        })
    }
}
