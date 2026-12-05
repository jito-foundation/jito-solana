//! The `bundle_stage` processes bundles, which are list of transactions to be executed
//! sequentially and atomically.

use {
    crate::{
        bam_dependencies::BamConnectionState,
        banking_stage::{
            committer::{CommitTransactionDetails, Committer},
            consume_worker::ConsumeWorkerMetrics,
            consumer::ProcessTransactionBatchOutput,
            decision_maker::{BufferedPacketsDecision, DecisionMaker},
            scheduler_messages::MaxAge,
        },
        bundle_stage::{
            bundle_account_locker::BundleAccountLocker,
            bundle_consumer::BundleConsumer,
            bundle_storage::{BundleStorage, BundleStorageEntry, BundleStorageError},
        },
        packet_bundle::VerifiedPacketBundle,
        proxy::block_engine_stage::BlockBuilderFeeInfo,
        tip_manager::TipManager,
    },
    agave_votor::slot_clock::SharedAlpenglowSlotClock,
    ahash::HashSet,
    arc_swap::ArcSwap,
    crossbeam_channel::{Receiver, RecvTimeoutError},
    smallvec::SmallVec,
    solana_gossip::cluster_info::ClusterInfo,
    solana_keypair::Keypair,
    solana_measure::measure_us,
    solana_poh::{poh_recorder::PohRecorder, transaction_recorder::TransactionRecorder},
    solana_pubkey::Pubkey,
    solana_runtime::{
        bank::{Bank, BankId},
        bank_forks::{BankForks, BankPair, SharableBanks},
        prioritization_fee_cache::PrioritizationFeeCache,
        transaction_execution::TransactionStatusSender,
    },
    solana_runtime_transaction::transaction_with_meta::TransactionWithMeta,
    solana_transaction::TransactionError,
    std::{
        collections::VecDeque,
        num::{NonZeroUsize, Saturating},
        sync::{
            Arc, RwLock,
            atomic::{AtomicBool, AtomicU8, Ordering},
        },
        thread::{self, Builder, JoinHandle},
        time::{Duration, Instant},
    },
};

pub mod bundle_account_locker;
mod bundle_consumer;
mod bundle_storage;
const MAX_BUNDLE_RETRY_DURATION: Duration = Duration::from_millis(40);
const SLOT_BOUNDARY_CHECK_PERIOD: Duration = Duration::from_millis(10);

// Stats emitted periodically
pub struct BundleStageLoopMetrics {
    last_report: Instant,

    // total received
    num_bundles_received: Saturating<u64>,
    num_packets_received: Saturating<u64>,

    // newly buffered
    newly_buffered_bundles_count: Saturating<u64>,

    // currently buffered
    current_buffered_bundles_count: Saturating<u64>,
    current_buffered_packets_count: Saturating<u64>,

    // buffered due to cost model
    cost_model_buffered_bundles_count: Saturating<u64>,

    // number of bundles dropped during insertion
    num_bundles_dropped: Saturating<u64>,

    // buffered bundles dropped by a clear: a Forward decision or BAM taking over
    num_bundles_cleared: Saturating<u64>,

    // timings
    receive_and_buffer_bundles_elapsed_us: Saturating<u64>,
    process_buffered_bundles_elapsed_us: Saturating<u64>,

    num_bundles_dropped_empty_batch: Saturating<u64>,
    num_bundles_dropped_container_full: Saturating<u64>,
    num_bundles_dropped_packet_marked_discard: Saturating<u64>,
    num_bundles_dropped_packet_filter_error: Saturating<u64>,
    num_bundles_dropped_bundle_too_large: Saturating<u64>,
    num_bundles_dropped_duplicate_transaction: Saturating<u64>,

    tip_programs_error: Saturating<u64>,
    // Not reported: the bank whose retryable tip upkeep error was already counted.
    tip_programs_error_bank_id: Option<solana_runtime::bank::BankId>,
    bundle_lock_errors: Saturating<u64>,
    bundles_processed: Saturating<u64>,
    bundles_failed: Saturating<u64>,
    bundles_retried: Saturating<u64>,
}

impl Default for BundleStageLoopMetrics {
    fn default() -> Self {
        BundleStageLoopMetrics {
            last_report: Instant::now(),
            num_bundles_received: Saturating(0),
            num_packets_received: Saturating(0),
            newly_buffered_bundles_count: Saturating(0),
            current_buffered_bundles_count: Saturating(0),
            current_buffered_packets_count: Saturating(0),
            cost_model_buffered_bundles_count: Saturating(0),
            num_bundles_dropped: Saturating(0),
            num_bundles_cleared: Saturating(0),
            receive_and_buffer_bundles_elapsed_us: Saturating(0),
            process_buffered_bundles_elapsed_us: Saturating(0),
            num_bundles_dropped_empty_batch: Saturating(0),
            num_bundles_dropped_container_full: Saturating(0),
            num_bundles_dropped_packet_marked_discard: Saturating(0),
            num_bundles_dropped_packet_filter_error: Saturating(0),
            num_bundles_dropped_bundle_too_large: Saturating(0),
            num_bundles_dropped_duplicate_transaction: Saturating(0),
            tip_programs_error: Saturating(0),
            tip_programs_error_bank_id: None,
            bundle_lock_errors: Saturating(0),
            bundles_processed: Saturating(0),
            bundles_failed: Saturating(0),
            bundles_retried: Saturating(0),
        }
    }
}

impl BundleStageLoopMetrics {
    pub fn increment_bundle_dropped_error(&mut self, error: BundleStorageError) {
        self.num_bundles_dropped += 1;
        match error {
            BundleStorageError::EmptyBatch => {
                self.num_bundles_dropped_empty_batch += 1;
            }
            BundleStorageError::ContainerFull => {
                self.num_bundles_dropped_container_full += 1;
            }
            BundleStorageError::PacketMarkedDiscard(_) => {
                self.num_bundles_dropped_packet_marked_discard += 1;
            }
            BundleStorageError::PacketFilterError(_) => {
                self.num_bundles_dropped_packet_filter_error += 1;
            }
            BundleStorageError::BundleTooLarge => {
                self.num_bundles_dropped_bundle_too_large += 1;
            }
            BundleStorageError::DuplicateTransaction => {
                self.num_bundles_dropped_duplicate_transaction += 1;
            }
        }
    }

    fn maybe_report(&mut self, report_interval_ms: u64) {
        let interval_passed = self.last_report.elapsed().as_millis() >= report_interval_ms as u128;
        if interval_passed && self.has_data() {
            datapoint_info!(
                "bundle_stage-loop_stats",
                (
                    "num_bundles_received",
                    self.num_bundles_received.0 as i64,
                    i64
                ),
                (
                    "num_packets_received",
                    self.num_packets_received.0 as i64,
                    i64
                ),
                (
                    "newly_buffered_bundles_count",
                    self.newly_buffered_bundles_count.0 as i64,
                    i64
                ),
                (
                    "current_buffered_bundles_count",
                    self.current_buffered_bundles_count.0 as i64,
                    i64
                ),
                (
                    "current_buffered_packets_count",
                    self.current_buffered_packets_count.0 as i64,
                    i64
                ),
                (
                    "cost_model_buffered_bundles_count",
                    self.cost_model_buffered_bundles_count.0 as i64,
                    i64
                ),
                (
                    "num_bundles_dropped",
                    self.num_bundles_dropped.0 as i64,
                    i64
                ),
                (
                    "num_bundles_cleared",
                    self.num_bundles_cleared.0 as i64,
                    i64
                ),
                (
                    "receive_and_buffer_bundles_elapsed_us",
                    self.receive_and_buffer_bundles_elapsed_us.0 as i64,
                    i64
                ),
                (
                    "process_buffered_bundles_elapsed_us",
                    self.process_buffered_bundles_elapsed_us.0 as i64,
                    i64
                ),
                (
                    "num_bundles_dropped_empty_batch",
                    self.num_bundles_dropped_empty_batch.0 as i64,
                    i64
                ),
                (
                    "num_bundles_dropped_container_full",
                    self.num_bundles_dropped_container_full.0 as i64,
                    i64
                ),
                (
                    "num_bundles_dropped_packet_marked_discard",
                    self.num_bundles_dropped_packet_marked_discard.0 as i64,
                    i64
                ),
                (
                    "num_bundles_dropped_packet_filter_error",
                    self.num_bundles_dropped_packet_filter_error.0 as i64,
                    i64
                ),
                (
                    "num_bundles_dropped_bundle_too_large",
                    self.num_bundles_dropped_bundle_too_large.0 as i64,
                    i64
                ),
                (
                    "num_bundles_dropped_duplicate_transaction",
                    self.num_bundles_dropped_duplicate_transaction.0 as i64,
                    i64
                ),
                ("tip_programs_error", self.tip_programs_error.0 as i64, i64),
                ("bundle_lock_errors", self.bundle_lock_errors.0 as i64, i64),
                ("bundles_processed", self.bundles_processed.0 as i64, i64),
                ("bundles_failed", self.bundles_failed.0 as i64, i64),
                ("bundles_retried", self.bundles_retried.0 as i64, i64),
            );
        }
        if interval_passed {
            // Also drops the elapsed time of idle loops, which `has_data` ignores.
            *self = Self {
                tip_programs_error_bank_id: self.tip_programs_error_bank_id,
                ..Self::default()
            };
        }
    }

    pub fn has_data(&self) -> bool {
        self.num_bundles_received.0 > 0
            || self.num_packets_received.0 > 0
            || self.newly_buffered_bundles_count.0 > 0
            || self.current_buffered_bundles_count.0 > 0
            || self.current_buffered_packets_count.0 > 0
            || self.cost_model_buffered_bundles_count.0 > 0
            || self.num_bundles_dropped.0 > 0
            || self.num_bundles_cleared.0 > 0
            || self.num_bundles_dropped_empty_batch.0 > 0
            || self.num_bundles_dropped_container_full.0 > 0
            || self.num_bundles_dropped_packet_marked_discard.0 > 0
            || self.num_bundles_dropped_packet_filter_error.0 > 0
            || self.num_bundles_dropped_bundle_too_large.0 > 0
            || self.num_bundles_dropped_duplicate_transaction.0 > 0
            || self.tip_programs_error.0 > 0
            || self.bundle_lock_errors.0 > 0
            || self.bundles_processed.0 > 0
            || self.bundles_failed.0 > 0
            || self.bundles_retried.0 > 0
    }
}

type BundleExecutionResult<T> = Result<T, BundleExecutionError>;

#[derive(Debug)]
enum BundleExecutionError {
    ErrorRetryable,
    ErrorNonRetryable,
}

pub struct BundleStage {
    bundle_thread: JoinHandle<()>,
}

impl BundleStage {
    #[allow(clippy::new_ret_no_self)]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        cluster_info: &Arc<ClusterInfo>,
        bank_forks: Arc<RwLock<BankForks>>,
        poh_recorder: &Arc<RwLock<PohRecorder>>,
        alpenglow_slot_clock: SharedAlpenglowSlotClock,
        transaction_recorder: TransactionRecorder,
        bundle_receiver: Receiver<VerifiedPacketBundle>,
        transaction_status_sender: Option<TransactionStatusSender>,
        log_messages_bytes_limit: Option<usize>,
        exit: Arc<AtomicBool>,
        tip_manager: TipManager,
        bundle_account_locker: BundleAccountLocker,
        block_builder_fee_info: &Arc<ArcSwap<BlockBuilderFeeInfo>>,
        bam_enabled: Arc<AtomicU8>,
        prioritization_fee_cache: Option<Arc<PrioritizationFeeCache>>,
        blacklisted_accounts: HashSet<Pubkey>,
    ) -> Self {
        let committer = Committer::new(transaction_status_sender, prioritization_fee_cache);
        let decision_maker = DecisionMaker::new(
            poh_recorder.read().unwrap().shared_leader_state(),
            bank_forks.read().unwrap().migration_status(),
            alpenglow_slot_clock,
        );

        let consumer =
            BundleConsumer::new(committer, transaction_recorder, log_messages_bytes_limit);

        let block_builder_fee_info = block_builder_fee_info.clone();
        let cluster_info = cluster_info.clone();
        let sharable_banks = bank_forks.read().unwrap().sharable_banks();
        let bundle_thread = Builder::new()
            .name("solBundleStgTx".to_string())
            .spawn(move || {
                Self::process_loop(
                    sharable_banks,
                    bundle_receiver,
                    decision_maker,
                    consumer,
                    exit,
                    blacklisted_accounts,
                    bundle_account_locker,
                    tip_manager,
                    block_builder_fee_info,
                    bam_enabled,
                    cluster_info,
                );
            })
            .unwrap();

        Self { bundle_thread }
    }

    pub fn join(self) -> thread::Result<()> {
        self.bundle_thread.join()
    }

    #[allow(clippy::too_many_arguments)]
    fn process_loop(
        sharable_banks: SharableBanks,
        mut bundle_receiver: Receiver<VerifiedPacketBundle>,
        mut decision_maker: DecisionMaker,
        consumer: BundleConsumer,
        exit: Arc<AtomicBool>,
        blacklisted_accounts: HashSet<Pubkey>,
        bundle_account_locker: BundleAccountLocker,
        tip_manager: TipManager,
        block_builder_fee_info: Arc<ArcSwap<BlockBuilderFeeInfo>>,
        bam_enabled: Arc<AtomicU8>,
        cluster_info: Arc<ClusterInfo>,
    ) {
        let mut last_metrics_update = Instant::now();
        let mut bundle_storage = BundleStorage::with_capacity(2_000);

        let mut bundle_stage_metrics = BundleStageLoopMetrics::default();
        let consume_worker_metrics = ConsumeWorkerMetrics::new();

        let mut last_tip_update_bank_id = None;
        while !exit.load(Ordering::Relaxed) {
            let block_engine_processing = Self::block_engine_processing_enabled(
                &bam_enabled,
                &mut bundle_storage,
                &mut bundle_stage_metrics,
            );

            if block_engine_processing
                && (bundle_storage.unprocessed_bundles_len() > 0
                    || last_metrics_update.elapsed() >= SLOT_BOUNDARY_CHECK_PERIOD)
            {
                let (_, process_buffered_packets_time_us) =
                    measure_us!(Self::process_buffered_bundles(
                        &mut decision_maker,
                        &consumer,
                        &mut bundle_storage,
                        &bundle_account_locker,
                        &mut bundle_stage_metrics,
                        &mut last_tip_update_bank_id,
                        &block_builder_fee_info,
                        &tip_manager,
                        &cluster_info,
                        &consume_worker_metrics
                    ));
                bundle_stage_metrics.process_buffered_bundles_elapsed_us +=
                    process_buffered_packets_time_us;
                last_metrics_update = Instant::now();
            }

            let start = Instant::now();
            if let Err(RecvTimeoutError::Disconnected) = Self::receive_and_buffer_bundles(
                &sharable_banks,
                &mut bundle_receiver,
                &mut bundle_storage,
                &blacklisted_accounts,
                &mut bundle_stage_metrics,
            ) {
                break;
            }
            if !block_engine_processing {
                bundle_stage_metrics.num_bundles_cleared += bundle_storage.clear() as u64;
            }
            let elapsed = start.elapsed();

            bundle_stage_metrics.receive_and_buffer_bundles_elapsed_us +=
                elapsed.as_micros() as u64;

            bundle_stage_metrics.current_buffered_bundles_count =
                Saturating(bundle_storage.unprocessed_bundles_len() as u64);
            bundle_stage_metrics.current_buffered_packets_count =
                Saturating(bundle_storage.num_packets_buffered() as u64);
            bundle_stage_metrics.cost_model_buffered_bundles_count =
                Saturating(bundle_storage.cost_model_buffered_bundles_len() as u64);

            bundle_stage_metrics.maybe_report(20);
            // Also reports a window's tail and tip upkeep that no bundle followed.
            consume_worker_metrics.maybe_report_and_reset("bundle_stage");
        }
    }

    fn block_engine_processing_enabled(
        bam_enabled: &AtomicU8,
        bundle_storage: &mut BundleStorage,
        bundle_stage_metrics: &mut BundleStageLoopMetrics,
    ) -> bool {
        if bam_enabled.load(Ordering::Acquire) <= BamConnectionState::Connecting as u8 {
            return true;
        }
        bundle_stage_metrics.num_bundles_cleared += bundle_storage.clear() as u64;
        let _ = bam_enabled.compare_exchange(
            BamConnectionState::DrainingBlockEngine as u8,
            BamConnectionState::BlockEngineDrained as u8,
            Ordering::Release,
            Ordering::Relaxed,
        );
        false
    }

    fn receive_and_buffer_bundles(
        sharable_banks: &SharableBanks,
        bundle_receiver: &mut Receiver<VerifiedPacketBundle>,
        bundle_storage: &mut BundleStorage,
        blacklisted_accounts: &HashSet<Pubkey>,
        bundle_stage_metrics: &mut BundleStageLoopMetrics,
    ) -> Result<(), RecvTimeoutError> {
        let recv_timeout = if bundle_storage.unprocessed_bundles_len() > 0 {
            Duration::from_millis(0)
        } else {
            Duration::from_millis(10)
        };

        let bundle = bundle_receiver.recv_timeout(recv_timeout)?;
        let BankPair {
            root_bank,
            working_bank,
        } = sharable_banks.load();
        for bundle in std::iter::once(bundle).chain(bundle_receiver.try_iter()) {
            let num_packets = bundle.batch().len();

            bundle_stage_metrics.num_bundles_received += 1;
            bundle_stage_metrics.num_packets_received += num_packets as u64;

            match bundle_storage.insert_bundle(
                bundle,
                &root_bank,
                &working_bank,
                blacklisted_accounts,
            ) {
                Ok(_) => {
                    bundle_stage_metrics.newly_buffered_bundles_count += 1;
                }
                Err(e) => {
                    bundle_stage_metrics.increment_bundle_dropped_error(e);
                }
            }
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn process_buffered_bundles(
        decision_maker: &mut DecisionMaker,
        consumer: &BundleConsumer,
        bundle_storage: &mut BundleStorage,
        bundle_account_locker: &BundleAccountLocker,
        bundle_stage_metrics: &mut BundleStageLoopMetrics,
        last_tip_update_bank_id: &mut Option<BankId>,
        block_builder_fee_info: &Arc<ArcSwap<BlockBuilderFeeInfo>>,
        tip_manager: &TipManager,
        cluster_info: &Arc<ClusterInfo>,
        consume_worker_metrics: &ConsumeWorkerMetrics,
    ) {
        match decision_maker.make_atomic_consume_or_forward_decision() {
            // BufferedPacketsDecision::Consume means this leader is scheduled to be running at the moment.
            // Execute, record, and commit as many bundles possible given time, compute, and other constraints.
            BufferedPacketsDecision::Consume(bank) => {
                Self::consume_bundles(
                    &bank,
                    bundle_storage,
                    bundle_account_locker,
                    consumer,
                    bundle_stage_metrics,
                    last_tip_update_bank_id,
                    block_builder_fee_info,
                    tip_manager,
                    cluster_info,
                    consume_worker_metrics,
                );
            }
            // BufferedPacketsDecision::Forward means the leader is slot is far away.
            // Bundles aren't forwarded because it breaks atomicity guarantees, so just drop them.
            BufferedPacketsDecision::Forward => {
                bundle_stage_metrics.num_bundles_cleared += bundle_storage.clear() as u64;
            }
            // BufferedPacketsDecision::ForwardAndHold | BufferedPacketsDecision::Hold means the validator
            // is approaching the leader slot, hold bundles. Also, bundles aren't forwarded because it breaks
            // atomicity guarantees
            BufferedPacketsDecision::ForwardAndHold | BufferedPacketsDecision::Hold => {}
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn consume_bundles(
        bank: &Arc<Bank>,
        bundle_storage: &mut BundleStorage,
        bundle_account_locker: &BundleAccountLocker,
        consumer: &BundleConsumer,
        bundle_stage_metrics: &mut BundleStageLoopMetrics,
        last_tip_update_bank_id: &mut Option<BankId>,
        block_builder_fee_info: &Arc<ArcSwap<BlockBuilderFeeInfo>>,
        tip_manager: &TipManager,
        cluster_info: &Arc<ClusterInfo>,
        consume_worker_metrics: &ConsumeWorkerMetrics,
    ) {
        const BUNDLE_WINDOW_SIZE: NonZeroUsize = NonZeroUsize::new(10).unwrap();

        let mut bundles = VecDeque::with_capacity(BUNDLE_WINDOW_SIZE.get());

        // Tip state lives in the bank, so a same-slot replacement bank needs its own upkeep.
        if *last_tip_update_bank_id != Some(bank.bank_id()) {
            match Self::handle_tip_programs(
                bank,
                bundle_account_locker,
                consumer,
                tip_manager,
                cluster_info,
                block_builder_fee_info,
                consume_worker_metrics,
            ) {
                Ok(()) => {
                    *last_tip_update_bank_id = Some(bank.bank_id());
                }
                Err(BundleExecutionError::ErrorRetryable) => {
                    // Retried every poll until it succeeds, so count and log it once per bank.
                    if bundle_stage_metrics
                        .tip_programs_error_bank_id
                        .replace(bank.bank_id())
                        != Some(bank.bank_id())
                    {
                        bundle_stage_metrics.tip_programs_error += 1;
                        error!("tip programs error, not processing bundles");
                    }
                    return;
                }
                Err(err) => {
                    // Instruction failures and missing accounts will not succeed on retry
                    // on this bank. Advance so we do not tight-loop every 10ms poll.
                    bundle_stage_metrics.tip_programs_error += 1;
                    error!("tip programs error, not processing bundles: {err:?}");
                    *last_tip_update_bank_id = Some(bank.bank_id());
                    return;
                }
            }
        }

        // This loop shall:
        // - Pop a bundle from the bundle storage
        // - Try to pre-lock the bundle with the bundle account locker, destorying the bundle if it fails
        // - Add the bundle to the back of the bundles deque
        // - If the bundles deque is full, process the bundle at the front of the deque.
        // - After processing it, check to see if it's a retryable error.
        // - If it's a retryable error, add the bundle back to the back of the bundles deque
        // - If it's not a retryable error, destroy the bundle
        //
        // The BUNDLE_WINDOW_SIZE should be chosen such that it's not holding too many bundles pre-locks at once
        // to prevent BankingStage from being starved of transactions to process.
        //
        // Requirements:
        // - Any bundle that gets popped must be destoryed
        // - Any bundle that gets locked with the bundle account locker shall be destroyed
        loop {
            // Always ensure the window is filled with bundles, breaking out when the bundle deque is full or no more bundles are available to pop
            while bundles.len() < BUNDLE_WINDOW_SIZE.get() {
                let Some(bundle) = bundle_storage.pop_bundle(bank.slot()) else {
                    break;
                };

                if bundle_account_locker
                    .lock_bundle(&bundle.transactions, bank)
                    .is_err()
                {
                    bundle_stage_metrics.bundle_lock_errors += 1;
                    bundle_storage.destroy_bundle(bundle);
                    continue;
                }

                bundles.push_back(bundle);
            }

            let Some(bundle) = bundles.pop_front() else {
                break;
            };
            // `process_bundle` defers without executing once the bank completes; not a retry.
            let deferred = bank.is_complete();
            let result = Self::process_bundle(bank, &bundle, consumer, consume_worker_metrics);
            let _ = bundle_account_locker.unlock_bundle(&bundle.transactions, bank);
            match result {
                Ok(()) => {
                    bundle_stage_metrics.bundles_processed += 1;
                    bundle_storage.destroy_bundle(bundle);
                }
                Err(BundleExecutionError::ErrorRetryable) => {
                    if !deferred {
                        bundle_stage_metrics.bundles_retried += 1;
                    }
                    bundle_storage.retry_bundle(bundle);
                }
                Err(BundleExecutionError::ErrorNonRetryable) => {
                    bundle_stage_metrics.bundles_failed += 1;
                    bundle_storage.destroy_bundle(bundle);
                }
            }
            consume_worker_metrics.maybe_report_and_reset("bundle_stage");
        }

        debug_assert!(
            bundle_account_locker
                .account_locks()
                .read_locks()
                .is_empty(),
            "bundle account read locks should be empty"
        );
        debug_assert!(
            bundle_account_locker
                .account_locks()
                .write_locks()
                .is_empty(),
            "bundle account write locks should be empty"
        );
    }

    fn handle_tip_programs(
        bank: &Arc<Bank>,
        bundle_account_locker: &BundleAccountLocker,
        consumer: &BundleConsumer,
        tip_manager: &TipManager,
        cluster_info: &Arc<ClusterInfo>,
        block_builder_fee_info: &Arc<ArcSwap<BlockBuilderFeeInfo>>,
        consume_worker_metrics: &ConsumeWorkerMetrics,
    ) -> BundleExecutionResult<()> {
        // Tip programs fund PDAs with Rent::get().minimum_balance(). When rent is
        // free (local-cluster), that is 0 lamports and accounts-db drops the
        // accounts, so init/crank can never succeed. Skip instead of retrying
        // doomed work every poll.
        if bank.rent_collector().rent.minimum_balance(0) == 0 {
            debug!("skipping tip program init/crank because rent is free");
            return Ok(());
        }

        let keypair = cluster_info.keypair();

        Self::handle_initialize_tip_programs(
            bank,
            bundle_account_locker,
            consumer,
            tip_manager,
            consume_worker_metrics,
            &keypair,
        )?;

        Self::handle_crank_tip_programs(
            bank,
            bundle_account_locker,
            consumer,
            tip_manager,
            block_builder_fee_info,
            consume_worker_metrics,
            &keypair,
        )?;

        Ok(())
    }

    fn handle_initialize_tip_programs(
        bank: &Arc<Bank>,
        bundle_account_locker: &BundleAccountLocker,
        consumer: &BundleConsumer,
        tip_manager: &TipManager,
        consume_worker_metrics: &ConsumeWorkerMetrics,
        keypair: &Keypair,
    ) -> BundleExecutionResult<()> {
        let initialize_tip_program_transactions = tip_manager
            .get_initialize_tip_programs_bundle(bank, keypair)
            .map_err(|e| {
                warn!("tip programs initialize error: {e:?}");
                BundleExecutionError::ErrorNonRetryable
            })?;
        if initialize_tip_program_transactions.is_empty() {
            return Ok(());
        }

        Self::execute_tip_bundle(
            "initialize",
            bank,
            &initialize_tip_program_transactions,
            bundle_account_locker,
            consumer,
            consume_worker_metrics,
        )
    }

    fn handle_crank_tip_programs(
        bank: &Arc<Bank>,
        bundle_account_locker: &BundleAccountLocker,
        consumer: &BundleConsumer,
        tip_manager: &TipManager,
        block_builder_fee_info: &Arc<ArcSwap<BlockBuilderFeeInfo>>,
        consume_worker_metrics: &ConsumeWorkerMetrics,
        keypair: &Keypair,
    ) -> BundleExecutionResult<()> {
        let block_builder_fee_info = block_builder_fee_info.load();
        if block_builder_fee_info.block_builder == Pubkey::default() {
            return Err(BundleExecutionError::ErrorRetryable);
        }
        let crank_tip_program_transactions = tip_manager
            .get_tip_programs_crank_bundle(bank, keypair, &block_builder_fee_info)
            .map_err(|e| {
                warn!("tip programs crank error: {e:?}");
                BundleExecutionError::ErrorNonRetryable
            })?;

        if crank_tip_program_transactions.is_empty() {
            return Ok(());
        }

        Self::execute_tip_bundle(
            "crank",
            bank,
            &crank_tip_program_transactions,
            bundle_account_locker,
            consumer,
            consume_worker_metrics,
        )
    }

    fn execute_tip_bundle(
        label: &str,
        bank: &Arc<Bank>,
        transactions: &[impl TransactionWithMeta],
        bundle_account_locker: &BundleAccountLocker,
        consumer: &BundleConsumer,
        consume_worker_metrics: &ConsumeWorkerMetrics,
    ) -> BundleExecutionResult<()> {
        let max_age = MaxAge {
            sanitized_epoch: bank.epoch(),
            alt_invalidation_slot: bank.slot(),
        };
        // SmallVec 2: tip-manager init and crank bundles each have at most two transactions.
        let max_ages: SmallVec<[MaxAge; 2]> = SmallVec::from_elem(max_age, transactions.len());
        let _ = bundle_account_locker.lock_bundle(transactions, bank);
        let output = consumer.process_and_record_aged_transactions(
            bank,
            transactions,
            &max_ages,
            MAX_BUNDLE_RETRY_DURATION,
        );
        let _ = bundle_account_locker.unlock_bundle(transactions, bank);

        consume_worker_metrics.update_for_consume(&output);
        consume_worker_metrics.set_has_data(true);
        let bundle_result = Self::to_bundle_result(&output);
        debug!(
            "{label} tip program output: {:?}",
            output
                .execute_and_commit_transactions_output
                .commit_transactions_result
        );
        info!("{label} tip program output: {bundle_result:?}");
        bundle_result
    }

    fn to_bundle_result(output: &ProcessTransactionBatchOutput) -> BundleExecutionResult<()> {
        // If the commit transactions result is ok and all the commit transactions results are committed without an error, return ok.
        if output
            .execute_and_commit_transactions_output
            .commit_transactions_result
            .as_ref()
            .is_ok_and(|results| {
                results
                    .iter()
                    .all(|r| matches!(r, CommitTransactionDetails::Committed { result: Ok(_), .. }))
            })
        {
            return Ok(());
        }
        // If there were any cost model throttled transactions, account in use, or PoH record error, it's retryable
        else if output.cost_model_throttled_transactions_count > 0
            || output
                .execute_and_commit_transactions_output
                .commit_transactions_result
                .is_err()
            || output
                .execute_and_commit_transactions_output
                .commit_transactions_result
                .as_ref()
                .unwrap()
                .iter()
                .any(|r| {
                    matches!(
                        r,
                        CommitTransactionDetails::NotCommitted(TransactionError::AccountInUse)
                    )
                })
        {
            return Err(BundleExecutionError::ErrorRetryable);
        }

        // If there were any other errors, it's non-retryable
        Err(BundleExecutionError::ErrorNonRetryable)
    }

    fn process_bundle(
        bank: &Arc<Bank>,
        bundle: &BundleStorageEntry,
        consumer: &BundleConsumer,
        consume_worker_metrics: &ConsumeWorkerMetrics,
    ) -> BundleExecutionResult<()> {
        if bank.is_complete() {
            return Err(BundleExecutionError::ErrorRetryable);
        }

        let output = consumer.process_and_record_aged_transactions(
            bank,
            &bundle.transactions,
            &bundle.max_ages,
            MAX_BUNDLE_RETRY_DURATION,
        );

        consume_worker_metrics.update_for_consume(&output);
        consume_worker_metrics.set_has_data(true);

        let result = Self::to_bundle_result(&output);

        if log::log_enabled!(log::Level::Debug) {
            let signatures: Vec<_> = bundle
                .transactions
                .iter()
                .map(|tx| tx.signatures())
                .collect();
            debug!(
                "execution results: bundle signatures: {:?}, result: {:?} \
                 cost_model_throttled_transactions_count: {:?} output: {:?}",
                signatures,
                result,
                output.cost_model_throttled_transactions_count,
                output
                    .execute_and_commit_transactions_output
                    .commit_transactions_result
            );
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::tip_manager::{
            TipDistributionAccountConfig, TipManagerConfig, TipManagerError,
            tip_distribution::{JitoTipDistributionConfig, TipDistributionAccount},
            tip_payment::JitoTipPaymentConfig,
        },
        agave_feature_set::FeatureSet,
        crossbeam_channel::{Sender, bounded, unbounded},
        solana_account::ReadableAccount,
        solana_cluster_type::ClusterType,
        solana_fee_calculator::{DEFAULT_TARGET_LAMPORTS_PER_SIGNATURE, FeeRateGovernor},
        solana_genesis_config::GenesisConfig,
        solana_gossip::contact_info::ContactInfo,
        solana_keypair::Keypair,
        solana_leader_schedule::SlotLeader,
        solana_ledger::{
            blockstore::Blockstore, genesis_utils::GenesisConfigInfo,
            get_tmp_ledger_path_auto_delete, leader_schedule_cache::LeaderScheduleCache,
        },
        solana_native_token::LAMPORTS_PER_SOL,
        solana_net_utils::SocketAddrSpace,
        solana_perf::{
            packet::{BytesPacket, PacketBatch},
            test_tx::test_tx,
        },
        solana_poh::record_channels::{RecordReceiver, record_channels},
        solana_poh_config::PohConfig,
        solana_program_binaries::{jito_tip_distribution, jito_tip_payment, spl_programs},
        solana_rent::Rent,
        solana_runtime::genesis_utils::create_genesis_config_with_leader_ex,
        solana_runtime_transaction::runtime_transaction::RuntimeTransaction,
        solana_signer::Signer,
        solana_svm::{
            transaction_commit_result::{
                TransactionCommitResult, TransactionCommitResultExtensions,
            },
            transaction_processor::ExecutionRecordingConfig,
        },
        solana_svm_timings::ExecuteTimings,
        solana_system_transaction::transfer,
        solana_time_utils::timestamp,
        solana_transaction::{InstructionError, sanitized::SanitizedTransaction},
        solana_vote_interface::state::vote_state_v4::VoteStateV4,
        std::assert_matches,
        tempfile::TempDir,
    };

    /// Creates a recorder with `bank` installed as the working bank. Recorded batches stay in the
    /// returned receiver; `BlockCreationLoop` drains it in production.
    fn create_test_recorder(
        bank: Arc<Bank>,
        blockstore: Arc<Blockstore>,
    ) -> (
        Arc<AtomicBool>,
        Arc<RwLock<PohRecorder>>,
        TransactionRecorder,
        RecordReceiver,
    ) {
        let leader_schedule_cache = Arc::new(LeaderScheduleCache::new_from_bank(&bank));
        let exit = Arc::new(AtomicBool::new(false));
        let (mut poh_recorder, _entry_receiver) = PohRecorder::new(
            bank.tick_height(),
            bank.last_blockhash(),
            bank.clone(),
            Some((4, 4)),
            bank.ticks_per_slot(),
            blockstore,
            &leader_schedule_cache,
            &PohConfig::default(),
            exit.clone(),
        );
        poh_recorder.set_bank_for_test(bank.clone());

        let (record_sender, mut record_receiver) = record_channels(false);
        record_receiver.restart(bank.bank_id());

        (
            exit,
            Arc::new(RwLock::new(poh_recorder)),
            TransactionRecorder::new(record_sender),
            record_receiver,
        )
    }

    /// Waits briefly for the next recorded batch and returns its transaction count.
    fn recv_recorded_transaction_count(record_receiver: &RecordReceiver) -> Option<usize> {
        let record = record_receiver
            .inner()
            .recv_timeout(Duration::from_millis(1))
            .ok()?;
        record_receiver.on_received_record();
        Some(record.transactions.len())
    }

    struct TestFixture {
        genesis_config_info: GenesisConfigInfo,
        leader_keypair: Keypair,
    }

    fn create_genesis_config(mint_sol: u64) -> TestFixture {
        create_genesis_config_with_rent(
            mint_sol,
            Rent::default(),
            FeeRateGovernor {
                // Initialize with a non-zero fee
                lamports_per_signature: DEFAULT_TARGET_LAMPORTS_PER_SIGNATURE / 2,
                ..FeeRateGovernor::default()
            },
        )
    }

    fn create_genesis_config_with_rent(
        mint_sol: u64,
        rent: Rent,
        fee_rate_governor: FeeRateGovernor,
    ) -> TestFixture {
        let mint_keypair = Keypair::new();
        let leader_keypair = Keypair::new();
        let voting_keypair = Keypair::new();

        let mut genesis_config = create_genesis_config_with_leader_ex(
            mint_sol * LAMPORTS_PER_SOL,
            &mint_keypair.pubkey(),
            &leader_keypair.pubkey(),
            &voting_keypair.pubkey(),
            &Pubkey::new_unique(),
            None,
            rent.minimum_balance(VoteStateV4::size_of()) + (LAMPORTS_PER_SOL * 1_000_000),
            LAMPORTS_PER_SOL * 1_000_000,
            fee_rate_governor,
            rent.clone(),
            ClusterType::Development,
            &FeatureSet::all_enabled(),
            spl_programs(&rent),
        );
        genesis_config.ticks_per_slot *= 8;

        TestFixture {
            genesis_config_info: GenesisConfigInfo {
                genesis_config,
                mint_keypair,
                voting_keypair,
                validator_pubkey: leader_keypair.pubkey(),
            },
            leader_keypair,
        }
    }

    fn execute_tip_program_maintenance(
        bank: &Bank,
        leader_keypair: &Keypair,
        vote_account: Pubkey,
    ) -> (
        bool,
        bool,
        crate::tip_manager::Result<SmallVec<[RuntimeTransaction<SanitizedTransaction>; 2]>>,
    ) {
        let tip_manager = TipManager::new(TipManagerConfig {
            tip_payment_program_id: Pubkey::from(jito_tip_payment::id().to_bytes()),
            tip_distribution_program_id: Pubkey::from(jito_tip_distribution::id().to_bytes()),
            tip_distribution_account_config: TipDistributionAccountConfig {
                merkle_root_upload_authority: leader_keypair.pubkey(),
                vote_account,
                commission_bps: 10,
            },
            tip_distribution_account_signer: None,
        });

        let init_txs = tip_manager
            .get_initialize_tip_programs_bundle(bank, leader_keypair)
            .unwrap();
        let batch = bank.prepare_sanitized_batch(&init_txs);
        let (results, _) = bank.load_execute_and_commit_transactions(
            &batch,
            ExecutionRecordingConfig::new_single_setting(true),
            &mut ExecuteTimings::default(),
            None,
        );
        drop(batch);

        let init_executed_ok = results.iter().all(|r| r.was_executed_successfully());
        assert!(init_executed_ok, "tip program init failed: {results:?}");
        let config_account_exists = bank
            .get_account(&tip_manager.tip_payment_config_pubkey())
            .is_some();
        let crank = tip_manager.get_tip_programs_crank_bundle(
            bank,
            leader_keypair,
            &BlockBuilderFeeInfo {
                block_builder: leader_keypair.pubkey(),
                block_builder_commission: 0,
            },
        );

        (init_executed_ok, config_account_exists, crank)
    }

    #[test]
    fn test_alpenglow_buffering_with_stopped_ticks() {
        use {solana_clock::DEFAULT_TICKS_PER_SLOT, solana_poh::poh_recorder::SharedLeaderState};

        let (bank, bank_forks) = Bank::new_with_bank_forks_for_tests(&GenesisConfig::default());
        let migration_status = bank_forks.read().unwrap().migration_status();
        let shared_leader_state =
            SharedLeaderState::new(0, Some(24 * DEFAULT_TICKS_PER_SLOT), Some((24, 27)));
        let clock = SharedAlpenglowSlotClock::default();
        let mut decision_maker =
            DecisionMaker::new(shared_leader_state, migration_status.clone(), clock.clone());
        // Migration and clock observations arrive after the decision maker is created.
        migration_status.enable_alpenglow_for_tests();

        let mut storage = BundleStorage::with_capacity(1);
        storage
            .insert_bundle(
                VerifiedPacketBundle::new(PacketBatch::from(vec![
                    BytesPacket::from_data(test_tx()).unwrap(),
                ])),
                &bank,
                &bank,
                &HashSet::default(),
            )
            .unwrap();
        let (record_sender, _record_receiver) = solana_poh::record_channels::record_channels(false);
        let consumer = BundleConsumer::new(
            Committer::new(None, None),
            TransactionRecorder::new(record_sender),
            None,
        );
        let mut metrics = BundleStageLoopMetrics::default();
        let mut last_tip_update_bank_id = None;
        let identity = Arc::new(Keypair::new());
        let cluster_info = Arc::new(ClusterInfo::new(
            ContactInfo::new_localhost(&identity.pubkey(), timestamp()),
            identity,
            SocketAddrSpace::Unspecified,
        ));

        // Hold before and during our leader window, then drop after it ends.
        // PoH stays at tick zero throughout, far outside the PoH buffering window.
        for (slot, expected_bundles) in [(20, 1), (24, 1), (28, 0)] {
            clock.update(slot, Instant::now(), Duration::from_millis(200));
            BundleStage::process_buffered_bundles(
                &mut decision_maker,
                &consumer,
                &mut storage,
                &BundleAccountLocker::default(),
                &mut metrics,
                &mut last_tip_update_bank_id,
                &Arc::new(ArcSwap::from_pointee(BlockBuilderFeeInfo::default())),
                &TipManager::new(TipManagerConfig::default()),
                &cluster_info,
                &ConsumeWorkerMetrics::new(),
            );
            assert_eq!(
                storage.unprocessed_bundles_len(),
                expected_bundles,
                "slot {slot}"
            );
        }
        assert_eq!(metrics.num_bundles_cleared.0, 1);
    }

    #[test]
    fn test_missing_block_builder_fee_info_is_retryable() {
        let bank = Arc::new(Bank::new_for_tests(&GenesisConfig::default()));
        let (record_sender, _record_receiver) = solana_poh::record_channels::record_channels(false);
        let committer = Committer::new(None, None);
        let consumer =
            BundleConsumer::new(committer, TransactionRecorder::new(record_sender), None);

        let result = BundleStage::handle_crank_tip_programs(
            &bank,
            &BundleAccountLocker::default(),
            &consumer,
            &TipManager::new(TipManagerConfig::default()),
            &Arc::new(ArcSwap::from_pointee(BlockBuilderFeeInfo::default())),
            &ConsumeWorkerMetrics::new(),
            &Keypair::new(),
        );

        assert_matches!(result, Err(BundleExecutionError::ErrorRetryable));
    }

    #[test]
    fn test_bam_handoff_clears_block_engine_bundles_before_connected() {
        let bank = Bank::new_for_tests(&GenesisConfig::default());
        let mut bundle_storage = BundleStorage::with_capacity(2);
        let bam_enabled = AtomicU8::new(BamConnectionState::Disconnected as u8);
        let insert_bundle = |storage: &mut BundleStorage| {
            storage
                .insert_bundle(
                    VerifiedPacketBundle::new(PacketBatch::from(vec![
                        BytesPacket::from_data(test_tx()).unwrap(),
                    ])),
                    &bank,
                    &bank,
                    &HashSet::default(),
                )
                .unwrap();
        };

        for _ in 0..2 {
            insert_bundle(&mut bundle_storage);
        }
        let retryable_bundle = bundle_storage.pop_bundle(bank.slot()).unwrap();
        bundle_storage.retry_bundle(retryable_bundle);

        std::thread::scope(|scope| {
            let manager = scope.spawn(|| {
                bam_enabled.store(
                    BamConnectionState::DrainingBlockEngine as u8,
                    Ordering::Release,
                );
                let start = Instant::now();
                while bam_enabled.load(Ordering::Acquire)
                    != BamConnectionState::BlockEngineDrained as u8
                {
                    assert!(start.elapsed() < Duration::from_secs(1));
                    std::thread::yield_now();
                }
                bam_enabled.store(BamConnectionState::Connected as u8, Ordering::Release);
            });

            while bam_enabled.load(Ordering::Acquire)
                != BamConnectionState::DrainingBlockEngine as u8
            {
                std::thread::yield_now();
            }
            assert_eq!(bundle_storage.unprocessed_bundles_len(), 1);
            assert_eq!(bundle_storage.cost_model_buffered_bundles_len(), 1);
            let block_engine_processing = BundleStage::block_engine_processing_enabled(
                &bam_enabled,
                &mut bundle_storage,
                &mut BundleStageLoopMetrics::default(),
            );
            assert!(!block_engine_processing);

            // A stream response received during this iteration must also be discarded.
            insert_bundle(&mut bundle_storage);
            if !block_engine_processing {
                bundle_storage.clear();
            }
            manager.join().unwrap();
        });

        assert_eq!(bundle_storage.unprocessed_bundles_len(), 0);
        assert_eq!(bundle_storage.cost_model_buffered_bundles_len(), 0);
        assert_eq!(bundle_storage.num_packets_buffered(), 0);
        assert_eq!(
            bam_enabled.load(Ordering::Acquire),
            BamConnectionState::Connected as u8
        );
    }

    #[test]
    fn test_bundle_survives_same_slot_bank_replacement() {
        use solana_poh::poh_recorder::{LeaderState, SharedLeaderState};

        let TestFixture {
            genesis_config_info,
            ..
        } = create_genesis_config_with_rent(2, Rent::free(), FeeRateGovernor::new(0, 0));
        let mint = &genesis_config_info.mint_keypair;
        let (root, _bank_forks) =
            Bank::new_with_bank_forks_for_tests(&genesis_config_info.genesis_config);
        // Sad handover: the provisional bank builds on fork p1, its same-slot replacement on root.
        let new_bank = |parent: &Arc<Bank>, slot| {
            Arc::new(Bank::new_from_parent(
                parent.clone(),
                SlotLeader::new_unique(),
                slot,
            ))
        };
        let p1 = new_bank(&root, 1);
        p1.fill_bank_with_ticks_for_tests();
        let (b1, b2) = (new_bank(&p1, 2), new_bank(&root, 2));

        // A bundle valid only on p1's fork queues ahead of one valid on both.
        let (forked, recipient) = (Pubkey::new_unique(), Pubkey::new_unique());
        let mut storage = BundleStorage::with_capacity(2);
        for tx in [
            transfer(mint, &forked, 1, p1.last_blockhash()),
            transfer(mint, &recipient, 1, root.last_blockhash()),
        ] {
            let packet = BytesPacket::from_data(tx).unwrap();
            let bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![packet]));
            storage
                .insert_bundle(bundle, &root, &b1, &HashSet::default())
                .unwrap();
        }

        let mut leader_state = SharedLeaderState::new(0, None, None);
        leader_state.store(Arc::new(LeaderState::new_with_atomic_batches_enabled(
            Some(b1),
            0,
            None,
            None,
            false,
        )));
        let mut decision_maker = DecisionMaker::new(
            leader_state.clone(),
            Arc::default(),
            SharedAlpenglowSlotClock::default(),
        );
        let (record_sender, mut record_receiver) = record_channels(false);
        record_receiver.restart(b2.bank_id());
        let consumer = BundleConsumer::new(
            Committer::new(None, None),
            TransactionRecorder::new(record_sender),
            None,
        );
        let identity = Arc::new(Keypair::new());
        let cluster_info = Arc::new(ClusterInfo::new(
            ContactInfo::new_localhost(&identity.pubkey(), timestamp()),
            identity,
            SocketAddrSpace::Unspecified,
        ));
        // Free rent skips tip upkeep, so any starting marker works.
        let mut last_tip_update = <_ as Default>::default();
        let mut process = |storage: &mut BundleStorage| {
            BundleStage::process_buffered_bundles(
                &mut decision_maker,
                &consumer,
                storage,
                &BundleAccountLocker::default(),
                &mut BundleStageLoopMetrics::default(),
                &mut last_tip_update,
                &Arc::new(ArcSwap::from_pointee(BlockBuilderFeeInfo::default())),
                &TipManager::new(TipManagerConfig::default()),
                &cluster_info,
                &ConsumeWorkerMetrics::new(),
            )
        };

        // Provisional bank, then the replacement gap: hold without executing.
        process(&mut storage);
        leader_state.set_bank_replacement();
        process(&mut storage);
        assert_eq!(storage.unprocessed_bundles_len(), 2);

        // The replacement bank runs what queued during the provisional bank, except the bundle
        // valid only on the abandoned fork: it fails and is dropped, not retried.
        leader_state.store(Arc::new(LeaderState::new(Some(b2.clone()), 0, None, None)));
        process(&mut storage);
        assert_eq!(b2.get_balance(&forked), 0);
        assert_eq!(b2.get_balance(&recipient), 1);
        assert_eq!(storage.num_packets_buffered(), 0);
    }

    #[test_case::test_case(Rent::free(), false; "free_rent_drops_accounts")]
    #[test_case::test_case(Rent::default(), true; "default_rent_persists_accounts")]
    fn test_tip_program_accounts_with_zero_fees(rent: Rent, persists: bool) {
        // Local-cluster genesis uses Rent::free() + zero fees. Tip program init
        // then creates 0-lamport PDAs, which accounts-db drops, so crank fails
        // with AccountMissing. BundleStage skips init/crank in that environment.
        let TestFixture {
            genesis_config_info,
            leader_keypair,
        } = create_genesis_config_with_rent(2, rent, FeeRateGovernor::new(0, 0));
        let (bank, bank_forks) =
            Bank::new_with_bank_forks_for_tests(&genesis_config_info.genesis_config);
        let bank = Bank::new_from_parent(bank, SlotLeader::new_unique(), 1);
        bank_forks.write().unwrap().insert(bank);
        let bank = bank_forks.read().unwrap().working_bank();

        let (init_committed_ok, config_account_exists, crank) = execute_tip_program_maintenance(
            &bank,
            &leader_keypair,
            genesis_config_info.voting_keypair.pubkey(),
        );

        assert!(init_committed_ok, "init transactions should commit");
        assert_eq!(
            config_account_exists, persists,
            "tip-payment config must persist only when genesis rent is non-zero"
        );
        if persists {
            assert!(
                crank.is_ok(),
                "crank should build after a persisted init: {crank:?}"
            );
        } else {
            assert!(
                matches!(
                    crank,
                    Err(crate::tip_manager::TipManagerError::AccountMissing)
                ),
                "crank must fail after the config PDA is dropped: {crank:?}"
            );
        }
    }

    /// A running `BundleStage` at slot 1. Don't destructure it with `..`: the guards must stay alive.
    struct BundleStageFixture {
        genesis_config_info: GenesisConfigInfo,
        rent_exempt_minimum: u64,
        bank: Arc<Bank>,
        exit: Arc<AtomicBool>,
        record_receiver: RecordReceiver,
        bundle_sender: Sender<VerifiedPacketBundle>,
        bundle_stage: BundleStage,
        _poh_recorder: Arc<RwLock<PohRecorder>>,
        _ledger_path: TempDir,
    }

    fn commit_transactions(
        bank: &Bank,
        txs: &[RuntimeTransaction<SanitizedTransaction>],
    ) -> Vec<TransactionCommitResult> {
        assert!(!txs.is_empty());
        let batch = bank.prepare_sanitized_batch(txs);
        let (results, _) = bank.load_execute_and_commit_transactions(
            &batch,
            ExecutionRecordingConfig::new_single_setting(true),
            &mut ExecuteTimings::default(),
            None,
        );
        results
    }

    fn all_executed_successfully(results: &[TransactionCommitResult]) -> bool {
        results.iter().all(|r| r.was_executed_successfully())
    }

    #[test]
    fn test_tip_distribution_account_signer_during_identity_rotation() {
        let TestFixture {
            genesis_config_info,
            leader_keypair: new_identity,
        } = create_genesis_config_with_rent(2, Rent::default(), FeeRateGovernor::new(0, 0));
        let (bank, bank_forks) =
            Bank::new_with_bank_forks_for_tests(&genesis_config_info.genesis_config);
        let bank = Bank::new_from_parent(bank, SlotLeader::new_unique(), 1);
        bank_forks.write().unwrap().insert(bank);
        let bank = bank_forks.read().unwrap().working_bank();

        let old_identity = Keypair::new();
        bank.transfer(
            LAMPORTS_PER_SOL,
            &genesis_config_info.mint_keypair,
            &old_identity.pubkey(),
        )
        .unwrap();

        let vote_account = genesis_config_info.voting_keypair.pubkey();
        let block_builder_fee_info = BlockBuilderFeeInfo {
            block_builder: old_identity.pubkey(),
            block_builder_commission: 0,
        };
        let tip_manager = |tip_distribution_account_signer| {
            TipManager::new(TipManagerConfig {
                tip_payment_program_id: Pubkey::from(jito_tip_payment::id().to_bytes()),
                tip_distribution_program_id: Pubkey::from(jito_tip_distribution::id().to_bytes()),
                tip_distribution_account_config: TipDistributionAccountConfig {
                    merkle_root_upload_authority: old_identity.pubkey(),
                    vote_account,
                    commission_bps: 10,
                },
                tip_distribution_account_signer,
            })
        };

        let init_txs = tip_manager(None)
            .get_initialize_tip_programs_bundle(&bank, &old_identity)
            .unwrap();
        assert!(all_executed_successfully(&commit_transactions(
            &bank, &init_txs
        )));

        assert_matches!(
            tip_manager(None).get_tip_programs_crank_bundle(
                &bank,
                &old_identity,
                &block_builder_fee_info
            ),
            Err(TipManagerError::TipDistributionAccountSignerNotConfigured {
                vote_account_node_pubkey,
                identity,
            }) if vote_account_node_pubkey == new_identity.pubkey()
                && identity == old_identity.pubkey()
        );
        let wrong_signer = Keypair::new();
        assert_matches!(
            tip_manager(Some(Arc::new(wrong_signer.insecure_clone()))).get_tip_programs_crank_bundle(
                &bank,
                &old_identity,
                &block_builder_fee_info
            ),
            Err(TipManagerError::TipDistributionAccountSignerMismatch {
                vote_account_node_pubkey,
                identity,
                configured_signer,
            }) if vote_account_node_pubkey == new_identity.pubkey()
                && identity == old_identity.pubkey()
                && configured_signer == wrong_signer.pubkey()
        );

        let steady_state_crank = tip_manager(Some(Arc::new(wrong_signer.insecure_clone())))
            .get_tip_programs_crank_bundle(&bank, &new_identity, &block_builder_fee_info)
            .unwrap();
        assert_eq!(steady_state_crank.len(), 2);
        assert_eq!(steady_state_crank[0].signatures().len(), 1);

        let no_vote_account_crank = TipManager::new(TipManagerConfig {
            tip_payment_program_id: Pubkey::from(jito_tip_payment::id().to_bytes()),
            tip_distribution_program_id: Pubkey::from(jito_tip_distribution::id().to_bytes()),
            tip_distribution_account_config: TipDistributionAccountConfig {
                merkle_root_upload_authority: old_identity.pubkey(),
                vote_account: Pubkey::new_unique(),
                commission_bps: 10,
            },
            tip_distribution_account_signer: Some(Arc::new(new_identity.insecure_clone())),
        })
        .get_tip_programs_crank_bundle(&bank, &old_identity, &block_builder_fee_info)
        .unwrap();
        assert_eq!(no_vote_account_crank.len(), 2);
        assert_eq!(no_vote_account_crank[0].signatures().len(), 1);

        let old_init_tx = tip_manager(None)
            .initialize_tip_distribution_account_tx(&bank, &old_identity, &old_identity)
            .unwrap();
        let results = commit_transactions(&bank, &[old_init_tx]);
        assert_matches!(
            results.as_slice(),
            [Ok(committed)] if committed.status
                == Err(TransactionError::InstructionError(0, InstructionError::Custom(6014)))
        );

        let tip_manager = tip_manager(Some(Arc::new(new_identity.insecure_clone())));
        assert!(tip_manager.should_init_tip_distribution_account(&bank));
        let crank = tip_manager
            .get_tip_programs_crank_bundle(&bank, &old_identity, &block_builder_fee_info)
            .unwrap();
        assert_eq!(crank.len(), 2);
        assert_eq!(crank[0].signatures().len(), 2);
        assert!(all_executed_successfully(&commit_transactions(
            &bank, &crank
        )));

        assert!(!tip_manager.should_init_tip_distribution_account(&bank));
        let tip_distribution_account = bank
            .get_account(&tip_manager.get_my_tip_distribution_pda(bank.epoch()))
            .unwrap();
        assert_eq!(
            tip_distribution_account.owner(),
            &tip_manager.tip_distribution_program_id()
        );
        assert!(
            tip_manager
                .get_tip_programs_crank_bundle(&bank, &old_identity, &block_builder_fee_info)
                .unwrap()
                .is_empty()
        );
    }

    fn start_bundle_stage() -> BundleStageFixture {
        agave_logger::setup();
        let TestFixture {
            genesis_config_info,
            leader_keypair,
        } = create_genesis_config(2);
        let (bank, bank_forks) =
            Bank::new_with_bank_forks_for_tests(&genesis_config_info.genesis_config);

        let bank = Bank::new_from_parent(bank, SlotLeader::new_unique(), 1);
        bank_forks.write().unwrap().insert(bank);

        let bank = bank_forks.read().unwrap().working_bank();
        assert_eq!(bank.slot(), 1);

        let ledger_path = get_tmp_ledger_path_auto_delete!();
        let blockstore = Arc::new(
            Blockstore::open(ledger_path.path())
                .expect("Expected to be able to open database ledger"),
        );

        let (exit, poh_recorder, transaction_recorder, record_receiver) =
            create_test_recorder(bank.clone(), blockstore);

        let cluster_info = Arc::new(ClusterInfo::new(
            ContactInfo::new_localhost(&leader_keypair.pubkey(), timestamp()),
            Arc::new(leader_keypair.insecure_clone()),
            SocketAddrSpace::Unspecified,
        ));

        let (verified_bundle_sender, verified_bundle_receiver) = bounded(1024);
        let bundle_stage = BundleStage::new(
            &cluster_info,
            bank_forks,
            &poh_recorder,
            SharedAlpenglowSlotClock::default(),
            transaction_recorder,
            verified_bundle_receiver,
            None,
            None,
            exit.clone(),
            TipManager::new(TipManagerConfig {
                tip_payment_program_id: Pubkey::from(jito_tip_payment::id().to_bytes()),
                tip_distribution_program_id: Pubkey::from(jito_tip_distribution::id().to_bytes()),
                tip_distribution_account_config: TipDistributionAccountConfig {
                    merkle_root_upload_authority: Pubkey::new_unique(),
                    vote_account: genesis_config_info.voting_keypair.pubkey(),
                    commission_bps: 10,
                },
                tip_distribution_account_signer: None,
            }),
            BundleAccountLocker::default(),
            &Arc::new(ArcSwap::from_pointee(BlockBuilderFeeInfo {
                block_builder: genesis_config_info.validator_pubkey,
                block_builder_commission: 10,
            })),
            Arc::new(AtomicU8::new(BamConnectionState::Disconnected as u8)),
            Some(Arc::new(PrioritizationFeeCache::new(0u64))),
            HashSet::default(),
        );

        BundleStageFixture {
            rent_exempt_minimum: genesis_config_info.genesis_config.rent.minimum_balance(0),
            genesis_config_info,
            bank,
            exit,
            record_receiver,
            bundle_sender: verified_bundle_sender,
            bundle_stage,
            _poh_recorder: poh_recorder,
            _ledger_path: ledger_path,
        }
    }

    #[test]
    fn test_tip_upkeep_runs_on_same_slot_replacement_bank() {
        let TestFixture {
            genesis_config_info,
            leader_keypair,
        } = create_genesis_config(2);
        let (root, bank_forks) =
            Bank::new_with_bank_forks_for_tests(&genesis_config_info.genesis_config);
        let tip_manager = TipManager::new(TipManagerConfig {
            tip_payment_program_id: Pubkey::from(jito_tip_payment::id().to_bytes()),
            tip_distribution_program_id: Pubkey::from(jito_tip_distribution::id().to_bytes()),
            tip_distribution_account_config: TipDistributionAccountConfig {
                merkle_root_upload_authority: Pubkey::new_unique(),
                vote_account: genesis_config_info.voting_keypair.pubkey(),
                commission_bps: 10,
            },
        });
        let block_builder_fee_info = Arc::new(ArcSwap::from_pointee(BlockBuilderFeeInfo {
            block_builder: leader_keypair.pubkey(),
            block_builder_commission: 10,
        }));
        let cluster_info = Arc::new(ClusterInfo::new(
            ContactInfo::new_localhost(&leader_keypair.pubkey(), timestamp()),
            Arc::new(leader_keypair),
            SocketAddrSpace::Unspecified,
        ));
        let (record_sender, mut record_receiver) = record_channels(false);
        let consumer = BundleConsumer::new(
            Committer::new(None, None),
            TransactionRecorder::new(record_sender),
            None,
        );

        // A bank, then its same-slot replacement: each needs its own tip upkeep.
        let mut last_tip_update_bank_id = None;
        for which in ["first", "replacement"] {
            let bank = Bank::new_from_parent(root.clone(), SlotLeader::new_unique(), 1);
            bank_forks.write().unwrap().insert(bank);
            let bank = bank_forks.read().unwrap().working_bank();
            record_receiver.restart(bank.bank_id());
            BundleStage::consume_bundles(
                &bank,
                &mut BundleStorage::with_capacity(1),
                &BundleAccountLocker::default(),
                &consumer,
                &mut BundleStageLoopMetrics::default(),
                &mut last_tip_update_bank_id,
                &block_builder_fee_info,
                &tip_manager,
                &cluster_info,
                &ConsumeWorkerMetrics::new(),
            );
            assert!(
                bank.get_account(&tip_manager.tip_payment_config_pubkey())
                    .is_some(),
                "no tip upkeep on the {which} bank"
            );
            record_receiver.shutdown();
            for _ in record_receiver.drain_after_shutdown() {}
            // Abandon the bank as the block creation loop does, which also clears its signatures.
            bank_forks.write().unwrap().clear_bank(1, false);
        }
    }

    #[test]
    fn test_tip_programs_initialized_with_no_bundles() {
        let fixture = start_bundle_stage();

        // initialize tip distribution config
        // initialize tip payment config
        // initialize tip distribution account
        // change tip receiver and block builder
        const NUM_TXS_EXPECTED: usize = 4;
        let mut tx_count = 0;
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(2) {
            if let Some(num_transactions) =
                recv_recorded_transaction_count(&fixture.record_receiver)
            {
                tx_count += num_transactions;
            }
            assert!(tx_count <= NUM_TXS_EXPECTED, "tx_count: {tx_count}");
        }

        let tip_payment_config_account = fixture
            .bank
            .get_account(&JitoTipPaymentConfig::find_program_address(&jito_tip_payment::id()).0)
            .unwrap();
        let tip_distribution_config_account = fixture
            .bank
            .get_account(
                &JitoTipDistributionConfig::find_program_address(&jito_tip_distribution::id()).0,
            )
            .unwrap();

        let tip_payment_config = JitoTipPaymentConfig::from_account_shared_data(
            &tip_payment_config_account,
            &jito_tip_payment::id(),
        )
        .unwrap();
        let tip_distribution_config = JitoTipDistributionConfig::from_account_shared_data(
            &tip_distribution_config_account,
            &jito_tip_distribution::id(),
        )
        .unwrap();

        assert_eq!(
            tip_payment_config.tip_receiver(),
            TipDistributionAccount::find_program_address(
                &jito_tip_distribution::id(),
                &fixture.genesis_config_info.voting_keypair.pubkey(),
                fixture.bank.epoch()
            )
            .0
        );
        assert_eq!(
            tip_payment_config.block_builder(),
            fixture.genesis_config_info.validator_pubkey
        );
        assert_eq!(tip_payment_config.block_builder_commission_pct(), 10);

        assert_eq!(
            tip_distribution_config.authority(),
            fixture.genesis_config_info.validator_pubkey
        );
        assert_eq!(
            tip_distribution_config.expired_funds_account(),
            fixture.genesis_config_info.validator_pubkey
        );
        assert_eq!(tip_distribution_config.num_epochs_valid(), 10);
        assert_eq!(
            tip_distribution_config.max_validator_commission_bps(),
            10000
        );

        drop(fixture.bundle_sender);
        fixture.exit.store(true, Ordering::Relaxed);
        fixture.bundle_stage.join().unwrap();
            ContactInfo::new_localhost(&leader_keypair.pubkey(), timestamp()),
            Arc::new(leader_keypair.insecure_clone()),
            SocketAddrSpace::Unspecified,
        ));

        let (verified_bundle_sender, verified_bundle_receiver) = bounded(1024);
        let bundle_stage = BundleStage::new(
            &cluster_info,
            bank_forks,
            &poh_recorder,
            SharedAlpenglowSlotClock::default(),
            transaction_recorder,
            verified_bundle_receiver,
            None,
            replay_vote_sender,
            None,
            exit.clone(),
            TipManager::new(TipManagerConfig {
                tip_payment_program_id: Pubkey::from(jito_tip_payment::id().to_bytes()),
                tip_distribution_program_id: Pubkey::from(jito_tip_distribution::id().to_bytes()),
                tip_distribution_account_config: TipDistributionAccountConfig {
                    merkle_root_upload_authority: Pubkey::new_unique(),
                    vote_account: genesis_config_info.voting_keypair.pubkey(),
                    commission_bps: 10,
                },
                tip_distribution_account_signer: None,
            }),
            BundleAccountLocker::default(),
            &Arc::new(ArcSwap::from_pointee(BlockBuilderFeeInfo {
                block_builder: genesis_config_info.validator_pubkey,
                block_builder_commission: 10,
            })),
            Arc::new(AtomicU8::new(BamConnectionState::Disconnected as u8)),
            Some(Arc::new(PrioritizationFeeCache::new(0u64))),
            HashSet::default(),
        );

        let verified_bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![
            BytesPacket::from_data(test_tx()).unwrap(),
        ]));
        verified_bundle_sender.send(verified_bundle).unwrap();

        let start = Instant::now();
        const MAX_EXPECTED_TXS: usize = 4;
        let mut tx_count = 0;
        while start.elapsed() < Duration::from_secs(2) {
            if let Ok((_bank, (RecorderMessage::Entry(entry), _tick_height))) =
                entry_receiever.recv_timeout(Duration::from_millis(1))
            {
                tx_count += entry.transactions.len();
                assert!(tx_count <= MAX_EXPECTED_TXS, "tx_count: {tx_count}");
            }
        }

        exit.store(true, Ordering::Relaxed);
        bundle_stage.join().unwrap();
        poh_service.join().unwrap();
        drop(verified_bundle_sender);
    }

    #[test]
    fn test_process_sequential_bundles() {
        let fixture = start_bundle_stage();

        let kp1 = Keypair::new();
        let kp2 = Keypair::new();

        // mint seeds kp1 which transfers to kp2
        let verified_bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![
            BytesPacket::from_data(transfer(
                &fixture.genesis_config_info.mint_keypair,
                &kp1.pubkey(),
                (fixture.rent_exempt_minimum * 2) + 5_000,
                fixture.bank.last_blockhash(),
            ))
            .unwrap(),
            BytesPacket::from_data(transfer(
                &kp1,
                &kp2.pubkey(),
                fixture.rent_exempt_minimum,
                fixture.bank.last_blockhash(),
            ))
            .unwrap(),
        ]));
        fixture.bundle_sender.send(verified_bundle).unwrap();

        let start = Instant::now();
        const PROCESSING_TIMEOUT: Duration = Duration::from_secs(10);
        const MAX_EXPECTED_TXS: usize = 6; // 4 initial for tips + 2 transfers
        let expected_balance = fixture.rent_exempt_minimum;
        let mut tx_count = 0;
        while (tx_count < MAX_EXPECTED_TXS
            || fixture.bank.get_balance(&kp2.pubkey()) != expected_balance)
            && start.elapsed() < PROCESSING_TIMEOUT
        {
            if let Some(num_transactions) =
                recv_recorded_transaction_count(&fixture.record_receiver)
            {
                tx_count += num_transactions;
                assert!(tx_count <= MAX_EXPECTED_TXS, "tx_count: {tx_count}");
            }
        }

        let balance = fixture.bank.get_balance(&kp1.pubkey());
        assert_eq!(balance, expected_balance);
        let balance = fixture.bank.get_balance(&kp2.pubkey());
        assert_eq!(balance, expected_balance);

        fixture.exit.store(true, Ordering::Relaxed);
        fixture.bundle_stage.join().unwrap();
        drop(fixture.bundle_sender);
    }

    #[test]
    fn test_partial_revert_bundle() {
        let fixture = start_bundle_stage();

        let kp1 = Keypair::new();
        let kp2 = Keypair::new();

        // mint seeds kp1 which transfers to kp2
        let verified_bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![
            BytesPacket::from_data(transfer(
                &fixture.genesis_config_info.mint_keypair,
                &kp1.pubkey(),
                (fixture.rent_exempt_minimum * 2) + 5_000,
                fixture.bank.last_blockhash(),
            ))
            .unwrap(),
            BytesPacket::from_data(transfer(
                &kp1,
                &kp2.pubkey(),
                fixture.rent_exempt_minimum,
                fixture.bank.last_blockhash(),
            ))
            .unwrap(),
            BytesPacket::from_data(transfer(
                &Keypair::new(), // no funds
                &kp1.pubkey(),
                fixture.rent_exempt_minimum,
                fixture.bank.last_blockhash(),
            ))
            .unwrap(),
        ]));

        fixture.bundle_sender.send(verified_bundle).unwrap();

        let start = Instant::now();
        const MAX_EXPECTED_TXS: usize = 4; // 4 initial for tips
        let mut tx_count = 0;
        while start.elapsed() < Duration::from_secs(2) {
            if let Some(num_transactions) =
                recv_recorded_transaction_count(&fixture.record_receiver)
            {
                tx_count += num_transactions;
                assert!(tx_count <= MAX_EXPECTED_TXS, "tx_count: {tx_count}");
            }
        }

        fixture.exit.store(true, Ordering::Relaxed);
        fixture.bundle_stage.join().unwrap();
        drop(fixture.bundle_sender);
    }

    #[test]
    fn test_already_processed_tx_drops_bundle() {
        let fixture = start_bundle_stage();

        let kp = Keypair::new();
        let tx = transfer(
            &fixture.genesis_config_info.mint_keypair,
            &kp.pubkey(),
            fixture.rent_exempt_minimum * 10,
            fixture.bank.last_blockhash(),
        );

        let verified_bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![
            BytesPacket::from_data(tx.clone()).unwrap(),
        ]));

        fixture.bundle_sender.send(verified_bundle).unwrap();

        let start = Instant::now();
        const MAX_EXPECTED_TXS: usize = 5; // 4 initial for tips
        let mut tx_count = 0;
        while start.elapsed() < Duration::from_secs(2) {
            if let Some(num_transactions) =
                recv_recorded_transaction_count(&fixture.record_receiver)
            {
                tx_count += num_transactions;
                assert!(tx_count <= MAX_EXPECTED_TXS, "tx_count: {tx_count}");
            }
        }

        assert_eq!(
            fixture.bank.get_balance(&kp.pubkey()),
            (fixture.rent_exempt_minimum * 10)
        );

        // stick it second in a valid bundle
        let verified_bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![
            BytesPacket::from_data(transfer(
                &fixture.genesis_config_info.mint_keypair,
                &kp.pubkey(),
                fixture.rent_exempt_minimum,
                fixture.bank.last_blockhash(),
            ))
            .unwrap(),
            BytesPacket::from_data(tx).unwrap(),
        ]));
        fixture.bundle_sender.send(verified_bundle).unwrap();

        let start = Instant::now();
        let mut tx_count = 0;
        while start.elapsed() < Duration::from_secs(2) {
            if let Some(num_transactions) =
                recv_recorded_transaction_count(&fixture.record_receiver)
            {
                tx_count += num_transactions;
                assert_eq!(tx_count, 0, "tx_count: {tx_count}");
            }
        }

        assert_eq!(
            fixture.bank.get_balance(&kp.pubkey()),
            fixture.rent_exempt_minimum * 10
        );

        fixture.exit.store(true, Ordering::Relaxed);
        fixture.bundle_stage.join().unwrap();
        drop(fixture.bundle_sender);
    }
}
