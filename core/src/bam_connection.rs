// Maintains a connection to the BAM Node and handles sending and receiving messages
// Keeps track of last received heartbeat 'behind the scenes' and will mark itself as unhealthy if no heartbeat is received

use {
    crate::{
        bam_dependencies::{BamOutboundMessage, v0_to_versioned_proto},
        tonic_endpoint,
    },
    agave_votor::slot_clock::{AlpenglowSlotInfo, SharedAlpenglowSlotClock},
    jito_protos::proto::{
        bam_api::{
            AuthChallengeRequest, ConfigRequest, ConfigResponse, SchedulerMessage,
            SchedulerMessageV0, SchedulerResponse, SchedulerResponseV0,
            bam_node_api_client::BamNodeApiClient, scheduler_message_v0::Msg,
            scheduler_response::VersionedMsg, scheduler_response_v0::Resp,
        },
        bam_types::{
            AuthProof, MultipleAtomicTxnBatch, MultipleAtomicTxnBatchResult, Pong,
            ValidatorHeartBeat,
        },
    },
    solana_clock::Slot,
    solana_gossip::cluster_info::ClusterInfo,
    solana_runtime::leader_schedule_utils::first_of_consecutive_leader_slots,
    solana_signer::Signer,
    std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        },
        time::{Duration, Instant, SystemTime},
    },
    thiserror::Error,
    tokio::{
        sync::{mpsc, oneshot},
        time::{interval, timeout},
    },
    tokio_stream::wrappers::ReceiverStream,
};

pub struct BamConnection {
    config: Arc<Mutex<Option<ConfigResponse>>>,
    config_version: Arc<AtomicU64>,
    connection_task: tokio::task::JoinHandle<(mpsc::Receiver<BamOutboundMessage>, Option<String>)>,
    is_healthy: Arc<AtomicBool>,
    url: String,
    connection_exit: Arc<AtomicBool>,
}

const AUTH_LABEL: &[u8] = b"X_OFF_CHAIN_JITO_BAM_V1\0";
const CONNECTION_TIMEOUT: Duration = std::time::Duration::from_secs(5);
const NETWORK_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
// Limit the BAM config message before protobuf decoding.
const MAX_BUILDER_CONFIG_RESPONSE_BYTES: usize = 64 * 1024;
const OUTBOUND_CHANNEL_CAPACITY: usize = 100_000;
const MAX_OUTBOUND_RESULT_BATCH_SIZE: usize = 24;
const VALIDATOR_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
const HEALTH_CHECK_INTERVAL: Duration = Duration::from_millis(25);
const METRICS_REPORT_INTERVAL: Duration = Duration::from_secs(1);
const REFRESH_CONFIG_INTERVAL: Duration = Duration::from_secs(1);
const WAIT_SLEEP_DURATION: Duration = Duration::from_millis(10);
const CHILD_TASK_SHUTDOWN_GRACE: Duration = Duration::from_millis(100);
const CONNECTION_TASK_DROP_GRACE: Duration = Duration::from_millis(250);
pub const MAX_DURATION_BETWEEN_NODE_HEARTBEATS: Duration = Duration::from_secs(6); // 3x the nodes heartbeat interval
pub const WAIT_TO_RECONNECT_DURATION: Duration = Duration::from_secs(1);
const SLOT_TAIL_REMAINING_MIN: Duration = Duration::from_millis(1);
const SLOT_TAIL_REMAINING_MAX: Duration = Duration::from_millis(100);

/// Microseconds from `now` until the validator stops adding transactions to `slot`, at most
/// `SLOT_TAIL_REMAINING_MAX`. 0 when `clock` is in another leader window or less than
/// `SLOT_TAIL_REMAINING_MIN` remains.
fn slot_tail_remaining_us(
    clock: Option<AlpenglowSlotInfo>,
    slot: Slot,
    block_timeout: Duration,
    now: Instant,
) -> u32 {
    let left = clock
        .filter(|clock| {
            first_of_consecutive_leader_slots(clock.slot) == first_of_consecutive_leader_slots(slot)
        })
        .and_then(|clock| clock.started_at.checked_add(block_timeout))
        .map_or(Duration::ZERO, |end| end.saturating_duration_since(now));
    if left < SLOT_TAIL_REMAINING_MIN {
        0
    } else {
        left.min(SLOT_TAIL_REMAINING_MAX).as_micros() as u32
    }
}

impl BamConnection {
    /// Try to initialize a connection to the BAM Node; if it is not possible to connect, it will return an error.
    pub async fn try_init(
        url: String,
        cluster_info: Arc<ClusterInfo>,
        batch_sender: crossbeam_channel::Sender<MultipleAtomicTxnBatch>,
        outbound_receiver: &mut Option<mpsc::Receiver<BamOutboundMessage>>,
        alpenglow_slot_clock: SharedAlpenglowSlotClock,
    ) -> Result<Self, TryInitError> {
        // Create connection and inbound and outbound streams
        let backend_endpoint = tonic_endpoint::endpoint_from_url(&url)?
            .connect_timeout(CONNECTION_TIMEOUT)
            .timeout(NETWORK_REQUEST_TIMEOUT);
        let channel = timeout(CONNECTION_TIMEOUT, backend_endpoint.connect()).await??;
        let mut validator_client = BamNodeApiClient::new(channel);
        let (outbound_sender, outbound_receiver_internal) =
            mpsc::channel(OUTBOUND_CHANNEL_CAPACITY);
        let outbound_stream = tonic::Request::new(ReceiverStream::new(outbound_receiver_internal));
        let inbound_stream = timeout(
            NETWORK_REQUEST_TIMEOUT,
            validator_client.init_scheduler_stream(outbound_stream),
        )
        .await?
        .map_err(|e| {
            error!("Failed to start scheduler stream: {e:?}");
            TryInitError::StreamStartError(e)
        })?
        .into_inner();

        let outbound_receiver = outbound_receiver
            .take()
            .expect("BAM outbound receiver already in use");

        // Create data structures for the connection task
        let is_healthy = Arc::new(AtomicBool::new(false));
        let config = Arc::new(Mutex::new(None));
        let config_version = Arc::new(AtomicU64::new(0));
        let connection_exit = Arc::new(AtomicBool::new(false));

        // Start the connection task
        let connection_task = tokio::spawn(Self::connection_task(
            connection_exit.clone(),
            inbound_stream,
            outbound_sender,
            validator_client,
            config.clone(),
            config_version.clone(),
            batch_sender,
            cluster_info,
            is_healthy.clone(),
            outbound_receiver,
            alpenglow_slot_clock,
        ));

        Ok(Self {
            config,
            config_version,
            connection_task,
            is_healthy,
            url,
            connection_exit,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn connection_task(
        connection_exit: Arc<AtomicBool>,
        mut inbound_stream: tonic::Streaming<SchedulerResponse>,
        outbound_sender: mpsc::Sender<SchedulerMessage>,
        mut validator_client: BamNodeApiClient<tonic::transport::channel::Channel>,
        config: Arc<Mutex<Option<ConfigResponse>>>,
        config_version: Arc<AtomicU64>,
        batch_sender: crossbeam_channel::Sender<MultipleAtomicTxnBatch>,
        cluster_info: Arc<ClusterInfo>,
        is_healthy: Arc<AtomicBool>,
        mut outbound_receiver: mpsc::Receiver<BamOutboundMessage>,
        alpenglow_slot_clock: SharedAlpenglowSlotClock,
    ) -> (mpsc::Receiver<BamOutboundMessage>, Option<String>) {
        let mut metrics = BamConnectionMetrics::default();
        let mut last_heartbeat = None;
        let mut heartbeat_interval = interval(VALIDATOR_HEARTBEAT_INTERVAL);
        heartbeat_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut health_check_interval = interval(HEALTH_CHECK_INTERVAL);
        health_check_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut metrics_report_interval = interval(METRICS_REPORT_INTERVAL);
        metrics_report_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        metrics_report_interval.reset(); // No tick at start; the loop's end reports short connections.

        // Create auth proof
        let auth_proof = match Self::prepare_auth_proof(&mut validator_client, cluster_info).await {
            Ok(auth_proof) => auth_proof,
            Err(e) => {
                error!("Failed to prepare auth response: {e}");
                return (outbound_receiver, Some(e));
            }
        };

        // Send it as first message
        let start_message = SchedulerMessageV0 {
            msg: Some(Msg::AuthProof(auth_proof)),
        };
        if outbound_sender
            .send(v0_to_versioned_proto(start_message))
            .await
            .is_err()
        {
            error!("Outbound sender channel closed before sending initial auth proof message");
            return (outbound_receiver, Some("auth proof send failed".into()));
        }

        let mut post_auth_client =
            Some(validator_client.max_decoding_message_size(MAX_BUILDER_CONFIG_RESPONSE_BYTES));
        let mut refresh_config_exit_sender: Option<oneshot::Sender<()>> = None;
        let mut refresh_config_task = None;
        let mut exit_reason = None;

        while !connection_exit.load(Relaxed) {
            tokio::select! {
                _ = heartbeat_interval.tick() => {
                    metrics.heartbeat_sent += u64::from(Self::send_outbound(&outbound_sender, &mut metrics, Msg::HeartBeat(ValidatorHeartBeat {
                        time_sent_microseconds: u64::try_from(SystemTime::now()
                            .duration_since(SystemTime::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_micros()).unwrap_or_default(),
                    })));
                }
                _ = health_check_interval.tick() => {
                    is_healthy.store(
                        last_heartbeat.is_some_and(|t: Instant| t.elapsed() < MAX_DURATION_BETWEEN_NODE_HEARTBEATS),
                        Relaxed,
                    );
                }
                _ = metrics_report_interval.tick() => {
                    metrics.report(is_healthy.load(Relaxed), outbound_receiver.len());
                }
                inbound = inbound_stream.message() => {
                    let inbound = match inbound {
                        Ok(Some(msg)) => msg,
                        Ok(None) => {
                            error!("Inbound stream closed");
                            exit_reason = Some("inbound stream closed".to_string());
                            break;
                        }
                        Err(e) => {
                            error!("Failed to receive message from inbound stream: {e:?}");
                            exit_reason = Some(format!("inbound stream: {:?}: {}", e.code(), e.message()));
                            break;
                        }
                    };

                    let Some(VersionedMsg::V0(inbound)) = inbound.versioned_msg else {
                        error!("Received unsupported versioned message: {inbound:?}");
                        exit_reason = Some("unsupported versioned message".to_string());
                        break;
                    };

                    // The first successful inbound scheduler message proves the auth'd stream was accepted.
                    if let Some(mut validator_client) = post_auth_client.take() {
                        let config = config.clone();
                        let config_version = config_version.clone();
                        let builder_config_received = metrics.builder_config_received.clone();
                        let (exit_sender, mut exit_receiver) = oneshot::channel();
                        refresh_config_exit_sender = Some(exit_sender);
                        refresh_config_task = Some(tokio::spawn(async move {
                            let mut interval = interval(REFRESH_CONFIG_INTERVAL);
                            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                            loop {
                                let request = tonic::Request::new(ConfigRequest {});
                                let result = tokio::select! {
                                    biased;
                                    result = async {
                                        interval.tick().await;
                                        timeout(
                                            NETWORK_REQUEST_TIMEOUT,
                                            validator_client.get_builder_config(request),
                                        )
                                        .await
                                    } => result,
                                    _ = &mut exit_receiver => break,
                                };
                                match result {
                                    Ok(Ok(response)) => {
                                        let mut config = config.lock().unwrap();
                                        if config.as_ref() != Some(response.get_ref()) {
                                            *config = Some(response.into_inner());
                                            config_version.fetch_add(1, Relaxed);
                                        }
                                        builder_config_received.fetch_add(1, Relaxed);
                                    }
                                    Ok(Err(e)) => error!("Failed to get config: {:?}", e.code()),
                                    Err(_) => error!("Timed out getting config"),
                                }
                            }
                        }));
                    }

                    match inbound {
                        SchedulerResponseV0 { resp: Some(Resp::HeartBeat(_)), .. } => {
                            last_heartbeat = Some(Instant::now());
                            metrics.heartbeat_received += 1;
                        }
                        SchedulerResponseV0 { resp: Some(Resp::MultipleAtomicTxnBatch(batches)), .. } => {
                            let num_batches = batches.batches.len() as u64;
                            metrics.bundle_received += num_batches;
                            if num_batches > 0 && batch_sender.try_send(batches).is_err() {
                                metrics.bundle_forward_to_scheduler_fail += num_batches;
                            }
                        }
                        SchedulerResponseV0 { resp: Some(Resp::Ping(ping)), .. } => {
                            Self::send_outbound(&outbound_sender, &mut metrics, Msg::Pong(Pong { id: ping.id }));
                        }
                        _ => {}
                    }
                }
                outbound = outbound_receiver.recv(), if post_auth_client.is_none() => {
                    let Some(outbound) = outbound else {
                        error!("BAM outbound channel closed");
                        exit_reason = Some("outbound channel closed".to_string());
                        break;
                    };
                    let leader_state_to_send = match outbound {
                        BamOutboundMessage::LeaderState(leader_state, block_timeout) => {
                            Some((leader_state, block_timeout))
                        }
                        BamOutboundMessage::AtomicTxnBatchResult(result) => {
                            let mut results = Vec::with_capacity(MAX_OUTBOUND_RESULT_BATCH_SIZE);
                            results.push(result);
                            let mut leader_state_to_send = None;

                            while results.len() < MAX_OUTBOUND_RESULT_BATCH_SIZE {
                                match outbound_receiver.try_recv() {
                                    Ok(BamOutboundMessage::AtomicTxnBatchResult(result)) => {
                                        results.push(result);
                                    }
                                    Ok(BamOutboundMessage::LeaderState(leader_state, block_timeout)) => {
                                        leader_state_to_send = Some((leader_state, block_timeout));
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            }

                            let num_results = results.len() as u64;
                            if Self::send_outbound(
                                &outbound_sender,
                                &mut metrics,
                                Msg::MultipleAtomicTxnBatchResult(MultipleAtomicTxnBatchResult { results }),
                            ) {
                                metrics.bundleresult_sent += num_results;
                            }
                            leader_state_to_send
                        }
                    };

                    if let Some((mut leader_state, block_timeout)) = leader_state_to_send {
                        // At send time: queueing and a restarted leader window timer do not skew it.
                        leader_state.slot_tail_remaining_us = slot_tail_remaining_us(
                            alpenglow_slot_clock.load(),
                            leader_state.slot,
                            block_timeout,
                            Instant::now(),
                        );
                        metrics.leaderstate_sent += u64::from(Self::send_outbound(&outbound_sender, &mut metrics, Msg::LeaderState(leader_state)));
                    }

                }
            }
        }
        connection_exit.store(true, Relaxed);
        is_healthy.store(false, Relaxed);
        metrics.report(false, outbound_receiver.len());

        drop(refresh_config_exit_sender.take());

        if let Some(refresh_config_task) = refresh_config_task.as_mut() {
            match timeout(CHILD_TASK_SHUTDOWN_GRACE, &mut *refresh_config_task).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if !e.is_cancelled() {
                        warn!("BAM task refresh_config error: {e:?}");
                    }
                }
                Err(_) => {
                    warn!(
                        "BAM task refresh_config did not exit within \
                         {CHILD_TASK_SHUTDOWN_GRACE:?}; aborting"
                    );
                    refresh_config_task.abort();
                    let _ = refresh_config_task.await;
                }
            }
        }

        (outbound_receiver, exit_reason)
    }

    #[inline]
    fn send_outbound(
        outbound_sender: &mpsc::Sender<SchedulerMessage>,
        metrics: &mut BamConnectionMetrics,
        msg: Msg,
    ) -> bool {
        let outbound = SchedulerMessageV0 { msg: Some(msg) };
        let sent = outbound_sender
            .try_send(v0_to_versioned_proto(outbound))
            .is_ok();
        if sent {
            metrics.outbound_sent += 1;
        } else {
            metrics.outbound_fail += 1;
        }
        sent
    }

    pub fn is_healthy(&self) -> bool {
        self.is_healthy.load(Relaxed)
    }

    pub fn wait_until_healthy_and_config_received(
        &self,
        duration: std::time::Duration,
        should_stop: impl Fn() -> bool,
    ) -> bool {
        let start = std::time::Instant::now();
        while start.elapsed() < duration && !should_stop() {
            if self.connection_task.is_finished() {
                return false;
            }
            if self.is_healthy() && self.config_version.load(Relaxed) > 0 {
                return true;
            }
            std::thread::sleep(WAIT_SLEEP_DURATION);
        }
        false
    }

    /// Returns the outbound receiver and why the connection task ended, if it ended on its own.
    pub async fn shutdown(mut self) -> (mpsc::Receiver<BamOutboundMessage>, Option<String>) {
        self.is_healthy.store(false, Relaxed);
        self.connection_exit.store(true, Relaxed);

        let shutdown_start = Instant::now();
        let result = (&mut self.connection_task)
            .await
            .expect("BAM connection task should return outbound receiver");
        let shutdown_duration = shutdown_start.elapsed();
        if shutdown_duration > CONNECTION_TASK_DROP_GRACE {
            info!("BAM connection task shutdown took {shutdown_duration:?}");
        }
        result
    }

    pub fn get_latest_config_if_changed(
        &self,
        last_seen_version: &mut u64,
    ) -> Option<ConfigResponse> {
        if !self.is_healthy() {
            return None;
        }
        let current_version = self.config_version.load(Relaxed);
        if current_version == 0 || current_version == *last_seen_version {
            return None;
        }
        let config = self.config.lock().unwrap().clone();
        if config.is_some() {
            *last_seen_version = current_version;
        }
        config
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    async fn prepare_auth_proof(
        validator_client: &mut BamNodeApiClient<tonic::transport::channel::Channel>,
        cluster_info: Arc<ClusterInfo>,
    ) -> Result<AuthProof, String> {
        let request = tonic::Request::new(AuthChallengeRequest {});
        let resp = match timeout(
            NETWORK_REQUEST_TIMEOUT,
            validator_client.get_auth_challenge(request),
        )
        .await
        {
            Ok(Ok(resp)) => resp,
            Ok(Err(e)) => return Err(format!("auth challenge: {:?}: {}", e.code(), e.message())),
            Err(_) => return Err("auth challenge timed out".to_string()),
        };

        let resp = resp.into_inner();
        let challenge_to_sign = resp.challenge_to_sign;
        let challenge_bytes = challenge_to_sign.as_bytes();
        let to_sign = [AUTH_LABEL, challenge_bytes].concat();

        let signature = cluster_info
            .keypair()
            .try_sign_message(&to_sign)
            .map_err(|e| format!("auth challenge signing: {e}"))?
            .to_string();

        Ok(AuthProof {
            challenge_to_sign,
            validator_pubkey: cluster_info.keypair().pubkey().to_string(),
            signature,
        })
    }
}

impl Drop for BamConnection {
    fn drop(&mut self) {
        self.is_healthy.store(false, Relaxed);
        self.connection_exit.store(true, Relaxed);
        if self.connection_task.is_finished() {
            return;
        }
        std::thread::sleep(CONNECTION_TASK_DROP_GRACE);
        if !self.connection_task.is_finished() {
            self.connection_task.abort();
        }
    }
}

#[derive(Default)]
struct BamConnectionMetrics {
    bundle_received: u64,
    bundle_forward_to_scheduler_fail: u64,
    heartbeat_received: u64,
    builder_config_received: Arc<AtomicU64>,

    leaderstate_sent: u64,
    bundleresult_sent: u64,
    heartbeat_sent: u64,
    outbound_sent: u64,
    outbound_fail: u64,
}

impl BamConnectionMetrics {
    fn report(&mut self, connection_healthy: bool, outbound_queue_len: usize) {
        datapoint_info!(
            "bam_connection-metrics",
            ("bundle_received", self.bundle_received, i64),
            (
                "bundle_forward_to_scheduler_fail",
                self.bundle_forward_to_scheduler_fail,
                i64
            ),
            ("heartbeat_received", self.heartbeat_received, i64),
            (
                "builder_config_received",
                self.builder_config_received.swap(0, Relaxed),
                i64
            ),
            ("connection_healthy", connection_healthy, bool),
            ("leaderstate_sent", self.leaderstate_sent, i64),
            ("bundleresult_sent", self.bundleresult_sent, i64),
            ("heartbeat_sent", self.heartbeat_sent, i64),
            ("outbound_sent", self.outbound_sent, i64),
            ("outbound_fail", self.outbound_fail, i64),
            ("outbound_queue_len", outbound_queue_len, i64),
        );
        self.bundle_received = 0;
        self.bundle_forward_to_scheduler_fail = 0;
        self.heartbeat_received = 0;
        self.leaderstate_sent = 0;
        self.bundleresult_sent = 0;
        self.heartbeat_sent = 0;
        self.outbound_sent = 0;
        self.outbound_fail = 0;
    }
}

#[derive(Error, Debug)]
pub enum TryInitError {
    // Messages leave out the source; report with `error_chain` to keep it.
    #[error("Failed to connect to endpoint")]
    EndpointConnectError(#[from] tonic::transport::Error),
    #[error("Connection attempt timed out")]
    ConnectionTimeout(#[from] tokio::time::error::Elapsed),
    #[error("Failed to start stream")]
    StreamStartError(#[from] tonic::Status),
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    fn clock(slot: Slot, started_at: Instant) -> Option<AlpenglowSlotInfo> {
        Some(AlpenglowSlotInfo {
            slot,
            started_at,
            slot_duration: 200 * MS,
        })
    }

    #[test]
    fn test_slot_tail_remaining_us() {
        let now = Instant::now();
        let tail = |clock_slot, slot, block_timeout, at| {
            slot_tail_remaining_us(clock(clock_slot, now), slot, block_timeout, at)
        };
        assert_eq!(tail(8, 9, 150 * MS, now), 100_000);
        assert_eq!(tail(8, 9, 30 * MS, now), 30_000);
        assert_eq!(tail(8, 9, Duration::from_micros(500), now), 0);
        assert_eq!(tail(8, 9, Duration::ZERO, now + MS), 0);
        assert_eq!(slot_tail_remaining_us(None, 9, 30 * MS, now), 0);
        // Another leader window.
        assert_eq!(tail(8, 12, 30 * MS, now), 0);
        assert_eq!(tail(4, 9, 30 * MS, now), 0);
    }

    #[test]
    fn test_slot_tail_remaining_us_uses_send_time() {
        let started_at = Instant::now();
        let queued_at = started_at + 50 * MS;
        let sent_at = queued_at + 50 * MS;
        let tail = |started_at, at| slot_tail_remaining_us(clock(8, started_at), 8, 144 * MS, at);
        // Queued for 50 ms: the value counts from the send.
        assert_eq!(tail(started_at, queued_at), 94_000);
        assert_eq!(tail(started_at, sent_at), 44_000);
        // The leader window timer restarts while the message is queued.
        assert_eq!(tail(started_at + 20 * MS, sent_at), 64_000);
    }
}
