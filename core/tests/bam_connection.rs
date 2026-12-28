use {
    agave_votor::slot_clock::SharedAlpenglowSlotClock,
    jito_protos::proto::{
        bam_api::{
            AuthChallengeRequest, AuthChallengeResponse, ConfigRequest, ConfigResponse,
            SchedulerMessage, SchedulerResponse, SchedulerResponseV0,
            bam_node_api_server::{BamNodeApi, BamNodeApiServer},
            scheduler_message::VersionedMsg,
            scheduler_message_v0::Msg,
            scheduler_response_v0::Resp,
        },
        bam_types::{
            AtomicTxnBatch, AtomicTxnBatchResult, BamConfig, BlockEngineBuilderConfig,
            BuilderHeartBeat, MultipleAtomicTxnBatch, Packet, Socket,
        },
    },
    solana_core::bam_dependencies::BamOutboundMessage,
    solana_gossip::{cluster_info::ClusterInfo, node::Node},
    solana_keypair::Keypair,
    solana_net_utils::SocketAddrSpace,
    solana_signer::Signer,
    std::{
        net::SocketAddr,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicU64, Ordering},
        },
        time::{Duration, SystemTime},
    },
    tokio::sync::mpsc,
    tokio_stream::wrappers::ReceiverStream,
    tonic::{Request, Response, Status, Streaming},
};

fn v0_response(resp: Resp) -> SchedulerResponse {
    SchedulerResponse {
        versioned_msg: Some(
            jito_protos::proto::bam_api::scheduler_response::VersionedMsg::V0(
                SchedulerResponseV0 { resp: Some(resp) },
            ),
        ),
    }
}

fn heartbeat_response() -> SchedulerResponse {
    v0_response(Resp::HeartBeat(BuilderHeartBeat {
        time_sent_microseconds: SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64,
    }))
}

#[derive(Clone)]
struct MockConfig {
    builder_pubkey: String,
    builder_commission: u32,
}

impl Default for MockConfig {
    fn default() -> Self {
        Self {
            builder_pubkey: solana_pubkey::Pubkey::new_unique().to_string(),
            builder_commission: 10,
        }
    }
}

#[derive(Default)]
struct MockState {
    send_heartbeats: AtomicBool,
    auth_proofs_received: AtomicU64,
    config_requests: AtomicU64,
    scheduler_stream_rejections: AtomicU64,
    config: Mutex<MockConfig>,
    config_response_delay_ms: AtomicU64,
    batch_to_send: Mutex<Option<AtomicTxnBatch>>,
    outbound_result_batch_size: AtomicU64,
}

struct MockBamNode {
    state: Arc<MockState>,
    heartbeat_interval: Duration,
    reject_scheduler_stream: bool,
}

#[tonic::async_trait]
impl BamNodeApi for MockBamNode {
    async fn get_auth_challenge(
        &self,
        _request: Request<AuthChallengeRequest>,
    ) -> Result<Response<AuthChallengeResponse>, Status> {
        Ok(Response::new(AuthChallengeResponse {
            challenge_to_sign: "test-challenge-12345".to_string(),
        }))
    }

    async fn get_builder_config(
        &self,
        _request: Request<ConfigRequest>,
    ) -> Result<Response<ConfigResponse>, Status> {
        self.state.config_requests.fetch_add(1, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(
            self.state.config_response_delay_ms.load(Ordering::Relaxed),
        ))
        .await;
        let config = self.state.config.lock().unwrap().clone();
        Ok(Response::new(ConfigResponse {
            block_engine_config: Some(BlockEngineBuilderConfig {
                builder_pubkey: config.builder_pubkey,
                builder_commission: config.builder_commission,
            }),
            bam_config: Some(BamConfig {
                prio_fee_recipient_pubkey: "22222222222222222222222222222222".to_string(),
                commission_bps: 100,
                tpu_sock: Some(Socket {
                    ip: "127.0.0.1".to_string(),
                    port: 8000,
                }),
                tpu_fwd_sock: Some(Socket {
                    ip: "127.0.0.1".to_string(),
                    port: 8001,
                }),
                shred_socks: vec![],
            }),
        }))
    }

    type InitSchedulerStreamStream = ReceiverStream<Result<SchedulerResponse, Status>>;

    async fn init_scheduler_stream(
        &self,
        request: Request<Streaming<SchedulerMessage>>,
    ) -> Result<Response<Self::InitSchedulerStreamStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(100);
        let state = self.state.clone();
        let heartbeat_interval = self.heartbeat_interval;
        let reject_scheduler_stream = self.reject_scheduler_stream;

        tokio::spawn(async move {
            let mut authenticated = false;

            while let Ok(Some(msg)) = inbound.message().await {
                if let Some(VersionedMsg::V0(v0)) = msg.versioned_msg
                    && let Some(Msg::AuthProof(_)) = v0.msg
                {
                    authenticated = true;
                    state.auth_proofs_received.fetch_add(1, Ordering::Relaxed);
                    break;
                }
            }

            if !authenticated {
                return;
            }

            if reject_scheduler_stream {
                state
                    .scheduler_stream_rejections
                    .fetch_add(1, Ordering::Relaxed);
                let _ = tx
                    .send(Err(Status::permission_denied(
                        "Validator is not on the leader schedule: test-validator",
                    )))
                    .await;
                return;
            }

            if state.send_heartbeats.load(Ordering::Relaxed)
                && tx.send(Ok(heartbeat_response())).await.is_err()
            {
                return;
            }

            let mut heartbeat_interval = tokio::time::interval(heartbeat_interval);
            heartbeat_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            heartbeat_interval.tick().await;

            loop {
                tokio::select! {
                    msg = inbound.message() => {
                        let Ok(Some(msg)) = msg else {
                            break;
                        };
                        if let Some(VersionedMsg::V0(v0)) = msg.versioned_msg
                            && let Some(Msg::MultipleAtomicTxnBatchResult(results)) = v0.msg
                        {
                            state
                                .outbound_result_batch_size
                                .store(results.results.len() as u64, Ordering::Relaxed);
                        }
                    }
                    _ = heartbeat_interval.tick() => {
                        if state.send_heartbeats.load(Ordering::Relaxed)
                            && tx.send(Ok(heartbeat_response())).await.is_err()
                        {
                            break;
                        }

                        let batch = state.batch_to_send.lock().unwrap().take();
                        if let Some(batch) = batch {
                            let resp = v0_response(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
                                batches: vec![batch],
                                mss_padding: vec![0; 3072].into(),
                            }));
                            if tx.send(Ok(resp)).await.is_err() {
                                break;
                            }
                        }
                    }
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

struct MockServerHandle {
    addr: SocketAddr,
    state: Arc<MockState>,
}

async fn start_mock_server(
    send_heartbeats: bool,
    heartbeat_interval: Duration,
    reject_scheduler_stream: bool,
) -> MockServerHandle {
    let state = Arc::new(MockState {
        send_heartbeats: AtomicBool::new(send_heartbeats),
        ..MockState::default()
    });
    let mock = MockBamNode {
        state: state.clone(),
        heartbeat_interval,
        reject_scheduler_stream,
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(BamNodeApiServer::new(mock))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );

    MockServerHandle { addr, state }
}

fn create_test_cluster_info() -> Arc<ClusterInfo> {
    let keypair = Arc::new(Keypair::new());
    let node = Node::new_localhost_with_pubkey(&keypair.pubkey());
    Arc::new(ClusterInfo::new(
        node.info,
        keypair,
        SocketAddrSpace::Unspecified,
    ))
}

fn create_channels() -> (
    crossbeam_channel::Sender<MultipleAtomicTxnBatch>,
    crossbeam_channel::Receiver<MultipleAtomicTxnBatch>,
    mpsc::Sender<BamOutboundMessage>,
    Option<mpsc::Receiver<BamOutboundMessage>>,
) {
    let (batch_tx, batch_rx) = crossbeam_channel::unbounded();
    let (outbound_tx, outbound_rx) = mpsc::channel(100_000);
    (batch_tx, batch_rx, outbound_tx, Some(outbound_rx))
}

async fn wait_until_healthy(
    connection: &mut solana_core::bam_connection::BamConnection,
    timeout: Duration,
) -> Option<ConfigResponse> {
    let mut config = None;
    wait_for(timeout, || {
        config = connection.get_latest_config_if_changed();
        config.is_some()
    })
    .await;
    config
}

/// Polls `done` until it holds or `timeout` passes, and returns whether it held.
async fn wait_for(timeout: Duration, mut done: impl FnMut() -> bool) -> bool {
    let start = std::time::Instant::now();
    while !done() {
        if start.elapsed() >= timeout {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    true
}

mod bam_connection_tests {
    use {super::*, solana_core::bam_connection::BamConnection};

    async fn connect(
        server: &MockServerHandle,
    ) -> (
        crossbeam_channel::Receiver<MultipleAtomicTxnBatch>,
        mpsc::Sender<BamOutboundMessage>,
        BamConnection,
    ) {
        let (batch_tx, batch_rx, outbound_tx, mut outbound_rx) = create_channels();
        let connection = BamConnection::try_init(
            format!("http://{}", server.addr),
            create_test_cluster_info(),
            batch_tx,
            &mut outbound_rx,
            SharedAlpenglowSlotClock::default(),
        )
        .await
        .expect("should connect");
        (batch_rx, outbound_tx, connection)
    }

    #[tokio::test]
    async fn test_connection_unhealthy_when_heartbeats_stop() {
        let server = start_mock_server(true, Duration::from_millis(500), false).await;

        let (_batch_rx, _outbound_tx, mut connection) = connect(&server).await;

        assert!(
            wait_until_healthy(&mut connection, Duration::from_secs(10))
                .await
                .is_some(),
            "connection should become healthy initially"
        );

        server.state.send_heartbeats.store(false, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_secs(8)).await;

        assert!(
            !connection.is_healthy(),
            "connection should be unhealthy after heartbeats stop"
        );
    }

    #[tokio::test]
    async fn test_connection_stays_unhealthy_without_initial_heartbeats() {
        let server = start_mock_server(false, Duration::from_secs(2), false).await;

        let (_batch_rx, _outbound_tx, mut connection) = connect(&server).await;

        let became_healthy = wait_until_healthy(&mut connection, Duration::from_secs(3))
            .await
            .is_some();

        assert!(!became_healthy);
        assert!(!connection.is_healthy());
    }

    #[tokio::test]
    async fn test_connection_fails_when_server_unreachable() {
        let cluster_info = create_test_cluster_info();
        let (batch_tx, _batch_rx, _outbound_tx, mut outbound_rx) = create_channels();

        let result = BamConnection::try_init(
            "http://127.0.0.1:1".to_string(), // Invalid port
            cluster_info,
            batch_tx,
            &mut outbound_rx,
            SharedAlpenglowSlotClock::default(),
        )
        .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_immediate_rejection_does_not_spawn_post_auth_tasks() {
        let server = start_mock_server(false, Duration::from_secs(1), true).await;

        let (_batch_rx, _outbound_tx, connection) = connect(&server).await;

        let state = &server.state;
        wait_for(Duration::from_secs(5), || {
            state.auth_proofs_received.load(Ordering::Relaxed) == 1
                && state.scheduler_stream_rejections.load(Ordering::Relaxed) == 1
        })
        .await;

        assert_eq!(state.auth_proofs_received.load(Ordering::Relaxed), 1);
        assert_eq!(state.scheduler_stream_rejections.load(Ordering::Relaxed), 1);

        tokio::time::sleep(Duration::from_millis(200)).await;

        assert_eq!(
            state.config_requests.load(Ordering::Relaxed),
            0,
            "refresh_config should not start when auth is rejected immediately"
        );
        assert!(!connection.is_healthy());
    }

    #[tokio::test]
    async fn test_config_available_and_recovers_from_oversized_response() {
        let server = start_mock_server(true, Duration::from_secs(1), false).await;

        let (_batch_rx, _outbound_tx, mut connection) = connect(&server).await;

        let config = wait_until_healthy(&mut connection, Duration::from_secs(10))
            .await
            .expect("initial config should be available");
        let bam_config = config.bam_config.expect("bam_config should exist");
        assert_eq!(bam_config.commission_bps, 100);

        let initial_requests = server.state.config_requests.load(Ordering::Relaxed);
        server.state.config.lock().unwrap().builder_pubkey = "x".repeat(70_000);
        // The mock increments its count before replying. A later request proves the
        // oversized response was processed, even if an old request was in flight.
        assert!(
            wait_for(Duration::from_secs(10), || {
                server.state.config_requests.load(Ordering::Relaxed) >= initial_requests + 3
            })
            .await,
            "BAM should keep polling after an oversized config"
        );

        assert!(connection.is_healthy());
        assert!(connection.get_latest_config_if_changed().is_none());

        let new_builder_pubkey = solana_pubkey::Pubkey::new_unique().to_string();
        server.state.config.lock().unwrap().builder_pubkey = new_builder_pubkey.clone();
        let updated_config = wait_until_healthy(&mut connection, Duration::from_secs(10))
            .await
            .expect("valid config should be accepted after oversized response");
        assert_eq!(
            updated_config
                .block_engine_config
                .expect("builder config should exist")
                .builder_pubkey,
            new_builder_pubkey
        );
    }

    #[tokio::test]
    async fn test_shutdown_cancels_inflight_config_refresh() {
        let server = start_mock_server(true, Duration::from_secs(1), false).await;
        let state = &server.state;
        state
            .config_response_delay_ms
            .store(5_000, Ordering::Relaxed);

        let (_batch_rx, _outbound_tx, connection) = connect(&server).await;

        wait_for(Duration::from_secs(5), || {
            state.config_requests.load(Ordering::Relaxed) > 0
        })
        .await;
        assert_eq!(state.config_requests.load(Ordering::Relaxed), 1);

        let shutdown_start = std::time::Instant::now();
        let _outbound_rx = connection.shutdown().await;
        assert!(
            shutdown_start.elapsed() < Duration::from_millis(100),
            "shutdown should cancel the in-flight config refresh"
        );
    }

    #[tokio::test]
    async fn test_batches_forwarded_to_receiver() {
        let server = start_mock_server(true, Duration::from_millis(100), false).await;

        let (batch_rx, outbound_tx, mut connection) = connect(&server).await;

        for seq_id in 0..3 {
            outbound_tx
                .try_send(BamOutboundMessage::AtomicTxnBatchResult(
                    AtomicTxnBatchResult {
                        seq_id,
                        result: None,
                    },
                ))
                .expect("outbound result should queue");
        }

        assert!(
            wait_until_healthy(&mut connection, Duration::from_secs(10))
                .await
                .is_some()
        );

        let test_batch = AtomicTxnBatch {
            seq_id: 42,
            max_schedule_slot: 100,
            packets: vec![Packet {
                data: vec![1, 2, 3].into(),
                meta: None,
            }],
        };
        *server.state.batch_to_send.lock().unwrap() = Some(test_batch);

        tokio::time::sleep(Duration::from_millis(500)).await;

        let received_batches = batch_rx.try_recv().expect("should receive batch");
        assert_eq!(received_batches.batches.len(), 1);
        let received = &received_batches.batches[0];
        assert_eq!(received.seq_id, 42);
        assert_eq!(received.max_schedule_slot, 100);

        let mut batch_size = 0;
        assert!(
            wait_for(Duration::from_secs(2), || {
                batch_size = server
                    .state
                    .outbound_result_batch_size
                    .load(Ordering::Relaxed);
                batch_size != 0
            })
            .await,
            "outbound results should be sent"
        );
        assert_eq!(batch_size, 3);
    }
}

mod bam_manager_tests {
    use {
        super::*,
        arc_swap::ArcSwap,
        solana_core::{
            admin_rpc_post_init::{KeyUpdaterType, KeyUpdaters},
            bam_dependencies::{BamConnectionState, BamDependencies},
            bam_discovery::BamUrl,
            bam_manager::BamManager,
            proxy::block_engine_stage::BlockBuilderFeeInfo,
        },
        solana_ledger::{
            blockstore::Blockstore, genesis_utils::create_genesis_config,
            leader_schedule_cache::LeaderScheduleCache,
        },
        solana_poh::poh_recorder::PohRecorder,
        solana_pubkey::Pubkey,
        solana_runtime::bank::Bank,
        std::sync::{RwLock, atomic::AtomicU8},
    };

    fn create_test_bam_dependencies(
        cluster_info: Arc<ClusterInfo>,
        bank_forks: &RwLock<solana_runtime::bank_forks::BankForks>,
    ) -> (BamDependencies, mpsc::Receiver<BamOutboundMessage>) {
        let bank_forks = bank_forks.read().unwrap();
        let (batch_tx, batch_rx) = crossbeam_channel::unbounded();
        let (outbound_tx, outbound_rx) = mpsc::channel(100_000);
        let dependencies = BamDependencies {
            bam_enabled: Arc::new(AtomicU8::new(BamConnectionState::Disconnected as u8)),
            batch_sender: batch_tx,
            batch_receiver: batch_rx,
            outbound_sender: outbound_tx,
            cluster_info,
            leader_schedule_cache: Arc::new(LeaderScheduleCache::new_from_bank(
                &bank_forks.root_bank(),
            )),
            sharable_banks: bank_forks.sharable_banks(),
            block_builder_fee_info: Arc::new(ArcSwap::from_pointee(BlockBuilderFeeInfo::default())),
            bam_node_pubkey: Arc::new(ArcSwap::from_pointee(Pubkey::default())),
            bam_tpu_info: Arc::new(ArcSwap::new(Arc::new(None))),
            bam_shred_receiver_addresses: Arc::default(),
        };
        (dependencies, outbound_rx)
    }

    fn bam_is_connected(bam_enabled: &AtomicU8) -> bool {
        BamConnectionState::from_u8(bam_enabled.load(Ordering::Relaxed))
            == BamConnectionState::Connected
    }

    fn bam_state(bam_enabled: &AtomicU8) -> BamConnectionState {
        BamConnectionState::from_u8(bam_enabled.load(Ordering::Relaxed))
    }

    async fn wait_for_bam_connection(bam_enabled: &AtomicU8) {
        let connected = wait_for(Duration::from_secs(15), || {
            // These tests omit BundleStage, so acknowledge its side of the cutover.
            let _ = bam_enabled.compare_exchange(
                BamConnectionState::DrainingBlockEngine as u8,
                BamConnectionState::BlockEngineDrained as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
            bam_is_connected(bam_enabled)
        })
        .await;
        assert!(connected, "BAM did not connect");
    }

    #[allow(clippy::type_complexity)]
    fn create_test_poh_recorder() -> (
        Arc<AtomicBool>,
        Arc<std::sync::RwLock<PohRecorder>>,
        Arc<RwLock<solana_runtime::bank_forks::BankForks>>,
        tempfile::TempDir,
    ) {
        let genesis_config = create_genesis_config(1000).genesis_config;
        let (bank, bank_forks) = Bank::new_with_bank_forks_for_tests(&genesis_config);

        let ledger_path = tempfile::tempdir().unwrap();
        let blockstore =
            Arc::new(Blockstore::open(ledger_path.path()).expect("Failed to open blockstore"));

        let leader_schedule_cache = Arc::new(LeaderScheduleCache::new_from_bank(&bank));
        let (mut poh_recorder, _entry_receiver) = PohRecorder::new(
            bank.tick_height(),
            bank.last_blockhash(),
            bank.clone(),
            Some((4, 4)),
            bank.ticks_per_slot(),
            blockstore,
            &leader_schedule_cache,
            &genesis_config.poh_config,
            Arc::default(),
        );
        poh_recorder.set_bank_for_test(bank);

        (
            Arc::new(AtomicBool::new(false)),
            Arc::new(std::sync::RwLock::new(poh_recorder)),
            bank_forks,
            ledger_path,
        )
    }

    struct TestManager {
        exit: Arc<AtomicBool>,
        bam_url: Arc<ArcSwap<Option<BamUrl>>>,
        bam_enabled: Arc<AtomicU8>,
        cluster_info: Arc<ClusterInfo>,
        identity_notifiers: Arc<RwLock<KeyUpdaters>>,
        block_builder_fee_info: Arc<ArcSwap<BlockBuilderFeeInfo>>,
        _manager: BamManager,
        _bank_forks: Arc<RwLock<solana_runtime::bank_forks::BankForks>>,
        _ledger_path: tempfile::TempDir,
    }

    impl TestManager {
        fn start(server_addr: SocketAddr) -> Self {
            let cluster_info = create_test_cluster_info();
            let (exit, poh_recorder, bank_forks, ledger_path) = create_test_poh_recorder();
            let (dependencies, outbound_receiver) =
                create_test_bam_dependencies(cluster_info.clone(), &bank_forks);
            let bam_enabled = dependencies.bam_enabled.clone();
            let block_builder_fee_info = dependencies.block_builder_fee_info.clone();
            let bam_url = Arc::new(ArcSwap::from_pointee(Some(BamUrl {
                url: format!("http://{server_addr}"),
                direct: true,
            })));
            let identity_notifiers = Arc::new(RwLock::new(KeyUpdaters::default()));
            let manager = BamManager::new(
                exit.clone(),
                bam_url.clone(),
                dependencies,
                outbound_receiver,
                poh_recorder,
                identity_notifiers.clone(),
                SharedAlpenglowSlotClock::default(),
            );
            Self {
                exit,
                bam_url,
                bam_enabled,
                cluster_info,
                identity_notifiers,
                block_builder_fee_info,
                _manager: manager,
                _bank_forks: bank_forks,
                _ledger_path: ledger_path,
            }
        }

        fn shutdown(self) {
            self.exit.store(true, Ordering::Relaxed);
        }
    }

    #[tokio::test]
    async fn test_bam_disabled_when_connection_unhealthy() {
        let server = start_mock_server(true, Duration::from_millis(500), false).await;

        let manager = TestManager::start(server.addr);

        wait_for_bam_connection(&manager.bam_enabled).await;

        server.state.send_heartbeats.store(false, Ordering::Relaxed);

        wait_for(Duration::from_secs(15), || {
            !bam_is_connected(&manager.bam_enabled)
        })
        .await;

        assert!(
            !bam_is_connected(&manager.bam_enabled),
            "bam_enabled should be false"
        );

        manager.shutdown();
    }

    #[tokio::test]
    async fn test_reconnects_when_url_changes() {
        let server1 = start_mock_server(true, Duration::from_secs(1), false).await;
        let server2 = start_mock_server(true, Duration::from_secs(1), false).await;

        let manager = TestManager::start(server1.addr);

        wait_for_bam_connection(&manager.bam_enabled).await;

        manager.bam_url.store(Arc::new(Some(BamUrl {
            url: format!("http://{}", server2.addr),
            direct: true,
        })));

        assert!(
            wait_for(Duration::from_secs(15), || {
                server2.state.auth_proofs_received.load(Ordering::Relaxed) != 0
            })
            .await,
            "BAM ignored the new URL"
        );
        wait_for_bam_connection(&manager.bam_enabled).await;

        manager.shutdown();
    }

    #[tokio::test]
    async fn test_identity_change_disconnects_before_cluster_info_updates() {
        let server = start_mock_server(true, Duration::from_secs(1), false).await;

        let manager = TestManager::start(server.addr);

        wait_for_bam_connection(&manager.bam_enabled).await;

        let new_identity = Keypair::new();
        {
            let notifiers = manager.identity_notifiers.read().unwrap();
            let (_, notifier) = (&*notifiers)
                .into_iter()
                .find(|(updater_type, _)| **updater_type == KeyUpdaterType::BamConnection)
                .expect("BAM identity notifier should be registered");
            notifier
                .update_key(&new_identity)
                .expect("BAM identity update should succeed");
        }

        wait_for(Duration::from_secs(2), || {
            bam_state(&manager.bam_enabled) == BamConnectionState::Disconnected
        })
        .await;
        assert_eq!(
            bam_state(&manager.bam_enabled),
            BamConnectionState::Disconnected,
            "bam_enabled should flip to disconnected immediately after identity change"
        );

        manager.cluster_info.set_keypair(Arc::new(new_identity));

        wait_for_bam_connection(&manager.bam_enabled).await;

        manager.shutdown();
    }

    #[tokio::test]
    async fn test_block_builder_fee_info_updated() {
        let server = start_mock_server(true, Duration::from_secs(1), false).await;

        let manager = TestManager::start(server.addr);
        let block_builder_fee_info = &manager.block_builder_fee_info;

        wait_for_bam_connection(&manager.bam_enabled).await;
        assert_eq!(block_builder_fee_info.load().block_builder_commission, 10);

        server.state.config.lock().unwrap().builder_commission = 20;
        wait_for(Duration::from_secs(5), || {
            block_builder_fee_info.load().block_builder_commission == 20
        })
        .await;
        assert_eq!(block_builder_fee_info.load().block_builder_commission, 20);

        manager.shutdown();
    }
}
