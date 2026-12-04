//! An implementation of the `ReceiveAndBuffer` trait that receives messages from BAM
//! and buffers from into the the `TransactionStateContainer`. Key thing to note:
//! this implementation only functions during the `Consume/Hold` phase; otherwise it will send them back
//! to BAM with a `Retryable` result.
use {
    super::{
        receive_and_buffer::ReceiveAndBuffer,
        transaction_state_container::TransactionStateContainer,
    },
    crate::{
        bam_dependencies::{BamConnectionState, BamOutboundMessage},
        banking_stage::{
            consumer::Consumer,
            decision_maker::BufferedPacketsDecision,
            scheduler_messages::MaxAge,
            transaction_scheduler::{
                bam_scheduler::MAX_PACKETS_PER_BUNDLE,
                bam_utils::{convert_txn_error_to_proto, recover_dependent_nonce_error},
                receive_and_buffer::{
                    DisconnectedError, ReceivingStats, calculate_max_age,
                    contains_blacklisted_account,
                },
                transaction_state_container::StateContainer,
            },
        },
    },
    agave_transaction_view::{
        resolved_transaction_view::ResolvedTransactionView,
        transaction_version::TransactionVersion, transaction_view::SanitizedTransactionView,
    },
    ahash::HashSet,
    bytes::Bytes,
    crossbeam_channel::{RecvTimeoutError, TryRecvError},
    histogram::Histogram,
    itertools::Itertools,
    jito_protos::proto::bam_types::{
        DeserializationErrorReason, MultipleAtomicTxnBatch, Packet, SchedulingError,
        TransactionErrorReason, atomic_txn_batch_result, not_committed::Reason,
    },
    rayon::prelude::*,
    smallvec::SmallVec,
    solana_accounts_db::account_locks::validate_account_locks,
    solana_clock::{MAX_PROCESSING_AGE, Slot},
    solana_measure::{measure::Measure, measure_us},
    solana_message::v1::{MAX_TRANSACTION_SIZE, V1_PREFIX},
    solana_packet::PACKET_DATA_SIZE,
    solana_perf::sigverify::verify_transaction_view,
    solana_poh::poh_recorder::SharedLeaderState,
    solana_pubkey::Pubkey,
    solana_runtime::{bank::Bank, bank_forks::BankForks},
    solana_runtime_transaction::{
        runtime_transaction::RuntimeTransaction, transaction_meta::TransactionMeta,
    },
    solana_svm::transaction_error_metrics::TransactionErrorMetrics,
    solana_svm_transaction::svm_message::SVMMessage,
    solana_transaction::sanitized::MessageHash,
    std::{
        sync::{
            Arc, RwLock,
            atomic::{AtomicBool, AtomicU8, Ordering},
        },
        time::{Duration, Instant},
    },
    tokio::sync::mpsc::Sender as TokioSender,
};

type PrevalidationResult = Result<(usize, bool, u32, u64), (Reason, u32)>;
type PacketVerificationResult =
    Result<(SanitizedTransactionView<Bytes>, bool), PacketVerificationError>;

#[derive(Debug)]
enum PacketVerificationError {
    Oversized,
    Failed,
    Consumed,
}

pub struct BamReceiveAndBuffer {
    bam_enabled: Arc<AtomicU8>,
    response_sender: TokioSender<BamOutboundMessage>,
    parsed_batch_receiver: crossbeam_channel::Receiver<ParsedBatch>,
    recv_stats_receiver: crossbeam_channel::Receiver<ReceivingStats>,
    parsing_thread: Option<std::thread::JoinHandle<()>>,
    /// Owned by this struct (unlike the shared `exit` flag) so `drop` can
    /// stop the parsing thread without shutting anything else down.
    shutdown: Arc<AtomicBool>,
    shared_leader_state: Option<SharedLeaderState>,
    next_fifo_priority: u64,
    #[cfg(test)]
    before_nonleader_receive: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    replacement_wait_receiver: crossbeam_channel::Receiver<()>,
}

struct ParsedBatch {
    pub txns_max_age: SmallVec<
        [(RuntimeTransaction<ResolvedTransactionView<Bytes>>, MaxAge); MAX_PACKETS_PER_BUNDLE],
    >,
    pub revert_on_error: bool,
    pub max_schedule_slot: u64,
    pub seq_id: u32,
}

impl BamReceiveAndBuffer {
    pub fn new(
        exit: Arc<AtomicBool>,
        bam_enabled: Arc<AtomicU8>,
        bundle_receiver: crossbeam_channel::Receiver<MultipleAtomicTxnBatch>,
        response_sender: TokioSender<BamOutboundMessage>,
        bank_forks: Arc<RwLock<BankForks>>,
        shared_leader_state: Option<SharedLeaderState>,
        blacklisted_accounts: HashSet<Pubkey>,
    ) -> Self {
        let (parsed_batch_sender, parsed_batch_receiver) =
            crossbeam_channel::unbounded::<ParsedBatch>();
        let (recv_stats_sender, recv_stats_receiver) =
            crossbeam_channel::unbounded::<ReceivingStats>();
        #[cfg(test)]
        let (replacement_wait_sender, replacement_wait_receiver) = crossbeam_channel::bounded(1);

        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_clone = shutdown.clone();
        let response_sender_clone = response_sender.clone();
        let parsing_leader_state = shared_leader_state.clone();
        let parsing_thread = std::thread::spawn(move || {
            Self::run_parsing(
                exit,
                shutdown_clone,
                bundle_receiver,
                parsed_batch_sender,
                recv_stats_sender,
                response_sender_clone,
                bank_forks,
                parsing_leader_state,
                blacklisted_accounts,
                #[cfg(test)]
                replacement_wait_sender,
            )
        });

        Self {
            bam_enabled,
            response_sender,
            parsed_batch_receiver,
            recv_stats_receiver,
            parsing_thread: Some(parsing_thread),
            shutdown,
            shared_leader_state,
            next_fifo_priority: u64::MAX,
            #[cfg(test)]
            before_nonleader_receive: None,
            #[cfg(test)]
            replacement_wait_receiver,
        }
    }

    #[cfg_attr(test, allow(clippy::too_many_arguments))]
    fn run_parsing(
        exit: Arc<AtomicBool>,
        shutdown: Arc<AtomicBool>,
        bundle_receiver: crossbeam_channel::Receiver<MultipleAtomicTxnBatch>,
        parsed_batch_sender: crossbeam_channel::Sender<ParsedBatch>,
        recv_stats_sender: crossbeam_channel::Sender<ReceivingStats>,
        response_sender: TokioSender<BamOutboundMessage>,
        bank_forks: Arc<RwLock<BankForks>>,
        shared_leader_state: Option<SharedLeaderState>,
        blacklisted_accounts: HashSet<Pubkey>,
        #[cfg(test)] replacement_wait_sender: crossbeam_channel::Sender<()>,
    ) {
        let sigverify_thread_pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .thread_name(|i| format!("bamSigVer{i:02}"))
            .build()
            .expect("new rayon threadpool");

        let mut last_metrics_report = Instant::now();
        let mut metrics = BamReceiveAndBufferMetrics::default();
        let mut stats = ReceivingStats::default();
        let mut prevalidated = Vec::with_capacity(ATOMIC_TXN_BATCH_BURST);
        let mut packet_data = Vec::with_capacity(ATOMIC_TXN_BATCH_BURST);
        let mut verification_results = Vec::with_capacity(ATOMIC_TXN_BATCH_BURST);
        const METRICS_REPORT_INTERVAL: Duration = Duration::from_millis(20);
        let mut recv_buffer = Vec::with_capacity(ATOMIC_TXN_BATCH_BURST);

        while !exit.load(Ordering::Relaxed) && !shutdown.load(Ordering::Relaxed) {
            let loop_start = Instant::now();
            if loop_start.duration_since(last_metrics_report) > METRICS_REPORT_INTERVAL {
                metrics.report();
                last_metrics_report = loop_start;
                let _ = recv_stats_sender.try_send(stats);
                stats = ReceivingStats::default();
            }

            let recv_info = Self::batch_receive_until(
                &bundle_receiver,
                &mut recv_buffer,
                &loop_start,
                TIMEOUT,
                ATOMIC_TXN_BATCH_BURST,
            );
            stats.receive_time_us += loop_start.elapsed().as_micros() as u64;

            match recv_info {
                Ok(num_batches_received) => stats.num_received += num_batches_received,
                Err(RecvTimeoutError::Disconnected) => return,
                Err(RecvTimeoutError::Timeout) => {
                    // No more work to do
                    continue;
                }
            }

            let (working_bank, bank_checks_enabled) = loop {
                if exit.load(Ordering::Relaxed) || shutdown.load(Ordering::Relaxed) {
                    return;
                }
                if let Some(working_bank) =
                    Self::select_parsing_bank(&bank_forks, shared_leader_state.as_ref())
                {
                    break working_bank;
                }
                // Keep the received burst intact until the replacement resolves.
                #[cfg(test)]
                let _ = replacement_wait_sender.try_send(());
                std::thread::sleep(TIMEOUT);
            };
            let root_bank = bank_forks.read().unwrap().root_bank();

            let (deserialize_stats, duration_us) = measure_us!(Self::batch_verify(
                &sigverify_thread_pool,
                &mut recv_buffer,
                working_bank.slot(),
                &mut metrics,
                &mut prevalidated,
                &mut packet_data,
                &mut verification_results,
            ));
            stats.accumulate(deserialize_stats);
            metrics.increment_total_us(duration_us);
            recv_buffer.clear();

            let mut verification_result_offset = 0;
            for prevalidation_result in prevalidated.drain(..) {
                let result = prevalidation_result.and_then(
                    |(packet_count, revert_on_error, seq_id, max_schedule_slot)| {
                        let batch_end = verification_result_offset + packet_count;
                        let verified_batch =
                            &mut verification_results[verification_result_offset..batch_end];
                        verification_result_offset = batch_end;

                        if let Some(index) =
                            verified_batch.iter().position(|result| result.is_err())
                        {
                            metrics
                                .sigverify_metrics
                                .increment_total_packets_verified(index);
                            return Err((
                                Reason::DeserializationError(
                                    jito_protos::proto::bam_types::DeserializationError {
                                        index: index as u32,
                                        reason: DeserializationErrorReason::SanitizeError as i32,
                                    },
                                ),
                                seq_id,
                            ));
                        }

                        metrics
                            .sigverify_metrics
                            .increment_total_packets_verified(packet_count);
                        metrics
                            .sigverify_metrics
                            .increment_total_batches_verified(1);

                        let ((parse_result, parse_stats), duration_us) =
                            measure_us!(Self::parse_batch(
                                verified_batch,
                                seq_id,
                                revert_on_error,
                                max_schedule_slot,
                                (&root_bank, &working_bank),
                                &blacklisted_accounts,
                                bank_checks_enabled,
                                &mut metrics,
                            ));
                        stats.accumulate(parse_stats);
                        metrics.increment_total_us(duration_us);
                        parse_result.map_err(|reason| (reason, seq_id))
                    },
                );

                let parsed_batch = match result {
                    Ok(batch) => batch,
                    Err((reason, seq_id)) => {
                        let _ = response_sender.try_send(BamOutboundMessage::AtomicTxnBatchResult(
                            jito_protos::proto::bam_types::AtomicTxnBatchResult {
                                seq_id,
                                result: Some(atomic_txn_batch_result::Result::NotCommitted(
                                    jito_protos::proto::bam_types::NotCommitted {
                                        reason: Some(reason),
                                    },
                                )),
                            },
                        ));
                        continue;
                    }
                };

                stats.num_buffered = stats
                    .num_buffered
                    .saturating_add(parsed_batch.txns_max_age.len());
                let _ = parsed_batch_sender.try_send(parsed_batch);
            }
            debug_assert_eq!(verification_result_offset, verification_results.len());
            verification_results.clear();
        }
    }

    /// Returns `None` only while a retained working bank is being replaced.
    fn select_parsing_bank(
        bank_forks: &RwLock<BankForks>,
        shared_leader_state: Option<&SharedLeaderState>,
    ) -> Option<(Arc<Bank>, bool)> {
        if let Some(shared_leader_state) = shared_leader_state {
            let leader_state = shared_leader_state.load();
            if let Some(working_bank) = leader_state.working_bank() {
                return Some((working_bank.clone(), leader_state.atomic_batches_enabled()));
            }
            if leader_state.bank_slot().is_some() {
                return None;
            }
        }
        // BankForks can expose a provisional bank before its leader state is published.
        Some((
            bank_forks.read().unwrap().working_bank(),
            shared_leader_state.is_none(),
        ))
    }

    fn send_no_leader_slot_txn_batch_result(&self, seq_id: u32) {
        let _ = self
            .response_sender
            .try_send(BamOutboundMessage::AtomicTxnBatchResult(
                jito_protos::proto::bam_types::AtomicTxnBatchResult {
                    seq_id,
                    result: Some(atomic_txn_batch_result::Result::NotCommitted(
                        jito_protos::proto::bam_types::NotCommitted {
                            reason: Some(Reason::SchedulingError(
                                SchedulingError::OutsideLeaderSlot as i32,
                            )),
                        },
                    )),
                },
            ));
    }

    fn send_container_full_txn_batch_result(&self, seq_id: u32) {
        let _ = self
            .response_sender
            .try_send(BamOutboundMessage::AtomicTxnBatchResult(
                jito_protos::proto::bam_types::AtomicTxnBatchResult {
                    seq_id,
                    result: Some(atomic_txn_batch_result::Result::NotCommitted(
                        jito_protos::proto::bam_types::NotCommitted {
                            reason: Some(Reason::SchedulingError(
                                SchedulingError::ContainerFull as i32,
                            )),
                        },
                    )),
                },
            ));
    }

    fn should_buffer_batches(&self) -> bool {
        self.shared_leader_state
            .as_ref()
            .is_some_and(|shared_leader_state| shared_leader_state.load().bank_slot().is_some())
    }

    fn parse_batch(
        verified_batch: &mut [PacketVerificationResult],
        seq_id: u32,
        revert_on_error: bool,
        max_schedule_slot: u64,
        (root_bank, working_bank): (&Bank, &Bank),
        blacklisted_accounts: &HashSet<Pubkey>,
        bank_checks_enabled: bool,
        metrics: &mut BamReceiveAndBufferMetrics,
    ) -> (Result<ParsedBatch, Reason>, ReceivingStats) {
        let mut stats = ReceivingStats::default();
        let alt_resolved_slot = root_bank.slot();
        let sanitized_epoch = root_bank.epoch();
        let transaction_account_lock_limit = working_bank.get_transaction_account_lock_limit();
        let vote_only = working_bank.vote_only_bank();
        let mut txns_max_age = SmallVec::with_capacity(verified_batch.len());

        if vote_only {
            return (
                Err(Reason::DeserializationError(
                    jito_protos::proto::bam_types::DeserializationError {
                        index: 0,
                        reason: DeserializationErrorReason::SanitizeError as i32,
                    },
                )),
                stats,
            );
        }

        // Checks are taken from receive_and_buffer.rs:
        // SanitizedTransactionReceiveAndBuffer::buffer_packets
        for (index, verified_packet) in verified_batch.iter_mut().enumerate() {
            // Load static runtime metadata from the view retained by sigverify.
            let sanitization_start = Instant::now();
            let Ok((view, is_simple_vote_transaction)) =
                core::mem::replace(verified_packet, Err(PacketVerificationError::Consumed))
            else {
                unreachable!("signature failures are handled before parsing");
            };

            let Ok(view) = RuntimeTransaction::<SanitizedTransactionView<_>>::try_new(
                view,
                MessageHash::Compute,
                Some(is_simple_vote_transaction),
            ) else {
                return (
                    Err(Reason::DeserializationError(
                        jito_protos::proto::bam_types::DeserializationError {
                            index: index as u32,
                            reason: DeserializationErrorReason::SanitizeError as i32,
                        },
                    )),
                    stats,
                );
            };
            let sanitization_end = Instant::now();
            metrics.increment_sanitization_us(
                sanitization_end
                    .duration_since(sanitization_start)
                    .as_micros() as u64,
            );

            // Check 0: Reject vote transactions
            if view.is_simple_vote_transaction() {
                stats.num_dropped_on_parsing_and_sanitization += 1;
                return (
                    Err(Reason::DeserializationError(
                        jito_protos::proto::bam_types::DeserializationError {
                            index: index as u32,
                            reason: DeserializationErrorReason::VoteTransactionFailure as i32,
                        },
                    )),
                    stats,
                );
            }

            // Check 1: Load addresses for transaction and convert to ResolvedTransactionView
            let resolution_start = sanitization_end;
            let load_addresses_result = match view.version() {
                TransactionVersion::Legacy | TransactionVersion::V1 => Ok((None, u64::MAX)),
                TransactionVersion::V0 => root_bank
                    .load_addresses_from_ref(view.address_table_lookup_iter())
                    .map(|(loaded_addresses, deactivation_slot)| {
                        (Some(loaded_addresses), deactivation_slot)
                    }),
            };
            let Ok((loaded_addresses, deactivation_slot)) = load_addresses_result else {
                return (
                    Err(Reason::DeserializationError(
                        jito_protos::proto::bam_types::DeserializationError {
                            index: index as u32,
                            reason: DeserializationErrorReason::SanitizeError as i32,
                        },
                    )),
                    stats,
                );
            };

            let Ok(view) = RuntimeTransaction::<ResolvedTransactionView<_>>::try_new(
                view,
                loaded_addresses,
                root_bank.get_reserved_account_keys(),
            ) else {
                return (
                    Err(Reason::DeserializationError(
                        jito_protos::proto::bam_types::DeserializationError {
                            index: index as u32,
                            reason: DeserializationErrorReason::SanitizeError as i32,
                        },
                    )),
                    stats,
                );
            };
            let resolution_end = Instant::now();
            metrics.increment_resolution_us(
                resolution_end.duration_since(resolution_start).as_micros() as u64,
            );

            // Check 2: Ensure no duplicates and valid number of account locks
            let start = Instant::now();
            if let Err(err) =
                validate_account_locks(view.account_keys(), transaction_account_lock_limit)
            {
                let reason = convert_txn_error_to_proto(err);
                stats.num_dropped_on_lock_validation += 1;
                return (
                    Err(Reason::TransactionError(
                        jito_protos::proto::bam_types::TransactionError {
                            index: index as u32,
                            reason: reason as i32,
                        },
                    )),
                    stats,
                );
            }
            metrics.increment_lock_validation_us(start.elapsed().as_micros() as u64);

            // Check 3: Ensure the compute budget limits are valid
            let (result, duration_us) =
                measure_us!(view.transaction_configuration(&working_bank.feature_set));
            metrics.increment_fee_budget_extraction_us(duration_us);
            if let Err(err) = result {
                let reason = convert_txn_error_to_proto(err);
                stats.num_dropped_on_compute_budget += 1;
                return (
                    Err(Reason::TransactionError(
                        jito_protos::proto::bam_types::TransactionError {
                            index: index as u32,
                            reason: reason as i32,
                        },
                    )),
                    stats,
                );
            }

            // Fork-dependent checks wait for resolution. The scheduler and worker validate
            // held batches against the resolved bank before execution.
            if bank_checks_enabled {
                // Check 4: Ensure valid blockhash and blockhash is not too old
                let lock_results: [_; 1] = core::array::from_fn(|_| Ok(()));
                let (result, duration_us) = measure_us!({
                    let result = working_bank
                        .check_transactions_external(
                            std::slice::from_ref(&view),
                            &lock_results,
                            MAX_PROCESSING_AGE,
                            false,
                            &mut TransactionErrorMetrics::default(),
                        )
                        .0
                        .into_iter()
                        .next()
                        .unwrap()
                        .map(|_| ());
                    // Prevalidation permits multiple transactions only in an atomic bundle.
                    recover_dependent_nonce_error(
                        working_bank,
                        &view,
                        txns_max_age.iter().map(|(tx, _)| tx),
                        result,
                    )
                });
                metrics.increment_check_transactions_us(duration_us);
                if let Err(err) = result {
                    let reason = convert_txn_error_to_proto(err);
                    stats.num_dropped_on_age += 1;
                    return (
                        Err(Reason::TransactionError(
                            jito_protos::proto::bam_types::TransactionError {
                                index: index as u32,
                                reason: reason as i32,
                            },
                        )),
                        stats,
                    );
                }
            }

            // Check 5: Ensure the seed fee payer has enough to pay for transaction fees.
            // Downstream fee payers may be funded by earlier transactions in the same bundle.
            if bank_checks_enabled && index == 0 {
                let (result, duration_us) = measure_us!(Consumer::check_fee_payer_unlocked(
                    working_bank,
                    &view,
                    &mut TransactionErrorMetrics::default(),
                ));
                metrics.increment_fee_payer_check_us(duration_us);
                if let Err(err) = result {
                    let reason = convert_txn_error_to_proto(err);
                    stats.num_dropped_on_fee_payer += 1;
                    return (
                        Err(Reason::TransactionError(
                            jito_protos::proto::bam_types::TransactionError {
                                index: index as u32,
                                reason: reason as i32,
                            },
                        )),
                        stats,
                    );
                }
            }

            // Check 6: Ensure none of the accounts touch blacklisted accounts
            let (is_blacklisted, duration_us) = measure_us!(contains_blacklisted_account(
                view.account_keys().iter(),
                blacklisted_accounts
            ));
            metrics.increment_blacklist_check_us(duration_us);
            if is_blacklisted {
                stats.num_dropped_on_filter_key += 1;
                return (
                    Err(Reason::TransactionError(
                        jito_protos::proto::bam_types::TransactionError {
                            index: index as u32,
                            reason: TransactionErrorReason::SanitizeFailure as i32,
                        },
                    )),
                    stats,
                );
            }

            let max_age = calculate_max_age(sanitized_epoch, deactivation_slot, alt_resolved_slot);
            txns_max_age.push((view, max_age));
        }

        let mut parsed_batch = ParsedBatch {
            txns_max_age,
            revert_on_error,
            max_schedule_slot,
            seq_id,
        };
        // Batches are all-or-nothing, so derive only once every transaction has passed.
        // Buffered transactions may outlive the working bank; only drop the implicit
        // ProgramData read locks once activation is rooted (mirrors `precheck_transaction`).
        if !root_bank
            .feature_set
            .snapshot()
            .loaderv3_programdata_size_floor
        {
            let ((), duration_us) = measure_us!(
                parsed_batch
                    .txns_max_age
                    .iter_mut()
                    .for_each(|(view, _)| view.load_implicit_read_locks())
            );
            metrics.increment_implicit_read_locks_us(duration_us);
        }

        (Ok(parsed_batch), stats)
    }

    fn batch_receive_until(
        bundle_receiver: &crossbeam_channel::Receiver<MultipleAtomicTxnBatch>,
        recv_buffer: &mut Vec<MultipleAtomicTxnBatch>,
        &start: &Instant,
        recv_timeout: Duration,
        batch_count_upperbound: usize,
    ) -> Result<usize, RecvTimeoutError> {
        let batches = bundle_receiver.recv_timeout(recv_timeout)?;
        let mut num_atomic_txn_batches_received = batches.batches.len();
        let mut channel_messages_received = 1;
        recv_buffer.push(batches);

        while num_atomic_txn_batches_received < batch_count_upperbound {
            let Ok(next_batches) = bundle_receiver.try_recv() else {
                break;
            };
            num_atomic_txn_batches_received += next_batches.batches.len();
            recv_buffer.push(next_batches);
            channel_messages_received += 1;
            if channel_messages_received % 8 == 1 && start.elapsed() > recv_timeout {
                break;
            }
        }

        Ok(num_atomic_txn_batches_received)
    }

    /// Check basic constraints and extract revert_on_error flags
    fn prevalidate_batches(
        atomic_txn_batch_groups: &[MultipleAtomicTxnBatch],
        current_slot: Slot,
        prevalidated: &mut Vec<PrevalidationResult>,
    ) -> (ReceivingStats, usize) {
        let mut stats = ReceivingStats::default();
        let mut packet_count = 0;

        prevalidated.clear();
        for atomic_txn_batch_group in atomic_txn_batch_groups {
            for atomic_txn_batch in &atomic_txn_batch_group.batches {
                if atomic_txn_batch.max_schedule_slot < current_slot {
                    stats.num_dropped_without_parsing += 1;
                    prevalidated.push(Err((
                        Reason::SchedulingError(SchedulingError::OutsideLeaderSlot as i32),
                        atomic_txn_batch.seq_id,
                    )));
                    continue;
                }

                if atomic_txn_batch.packets.is_empty() {
                    stats.num_dropped_without_parsing += 1;
                    prevalidated.push(Err((
                        Reason::DeserializationError(
                            jito_protos::proto::bam_types::DeserializationError {
                                index: 0,
                                reason: DeserializationErrorReason::Empty as i32,
                            },
                        ),
                        atomic_txn_batch.seq_id,
                    )));
                    continue;
                }

                if atomic_txn_batch.packets.len() > MAX_PACKETS_PER_BUNDLE {
                    stats.num_dropped_without_parsing += 1;
                    prevalidated.push(Err((
                        Reason::DeserializationError(
                            jito_protos::proto::bam_types::DeserializationError {
                                index: 0,
                                reason: DeserializationErrorReason::SanitizeError as i32,
                            },
                        ),
                        atomic_txn_batch.seq_id,
                    )));
                    continue;
                }

                // Partial commits cannot be represented by a batch-wide BAM response.
                let Some(revert_on_error) = atomic_txn_batch
                    .packets
                    .iter()
                    .map(|p| {
                        p.meta
                            .as_ref()
                            .and_then(|meta| meta.flags.as_ref())
                            .is_some_and(|flags| flags.revert_on_error)
                    })
                    .all_equal_value()
                    .ok()
                    .filter(|&revert| revert || atomic_txn_batch.packets.len() == 1)
                else {
                    stats.num_dropped_without_parsing += 1;
                    prevalidated.push(Err((
                        Reason::DeserializationError(
                            jito_protos::proto::bam_types::DeserializationError {
                                index: 0,
                                reason: DeserializationErrorReason::InconsistentBundle as i32,
                            },
                        ),
                        atomic_txn_batch.seq_id,
                    )));
                    continue;
                };

                let batch_packet_count = atomic_txn_batch.packets.len();
                packet_count += batch_packet_count;
                prevalidated.push(Ok((
                    batch_packet_count,
                    revert_on_error,
                    atomic_txn_batch.seq_id,
                    atomic_txn_batch.max_schedule_slot,
                )));
            }
        }

        (stats, packet_count)
    }

    fn batch_verify(
        sigverify_thread_pool: &rayon::ThreadPool,
        atomic_txn_batches: &mut [MultipleAtomicTxnBatch],
        current_slot: Slot,
        metrics: &mut BamReceiveAndBufferMetrics,
        prevalidated: &mut Vec<PrevalidationResult>,
        packet_data: &mut Vec<Bytes>,
        verification_results: &mut Vec<PacketVerificationResult>,
    ) -> ReceivingStats {
        let (stats, packet_count) =
            Self::prevalidate_batches(atomic_txn_batches, current_slot, prevalidated);

        packet_data.clear();
        packet_data.reserve(packet_count);
        atomic_txn_batches
            .iter_mut()
            .flat_map(|group| group.batches.iter_mut())
            .zip(prevalidated.iter())
            .filter(|(_, pre_result)| pre_result.is_ok())
            .for_each(|(atomic_txn_batch, _)| {
                packet_data.extend(
                    atomic_txn_batch
                        .packets
                        .drain(..)
                        .map(|Packet { data, .. }| data),
                );
            });

        let mut verify_packet_batch_time_us = Measure::start("verify_packet_batch_time_us");
        verification_results.reserve(packet_count);
        let sanitize_config = solana_runtime_transaction::sanitize_config::sanitize_config();
        sigverify_thread_pool.install(|| {
            packet_data
                .par_iter_mut()
                .map(|data| {
                    let data = core::mem::take(data);
                    let is_v1 = data.first() == Some(&V1_PREFIX);
                    let packet_data_size_limit = if is_v1 {
                        MAX_TRANSACTION_SIZE
                    } else {
                        PACKET_DATA_SIZE
                    };
                    if data.len() > packet_data_size_limit {
                        return Err(PacketVerificationError::Oversized);
                    }
                    let Ok(view) =
                        SanitizedTransactionView::try_new_sanitized(data, &sanitize_config)
                    else {
                        return Err(PacketVerificationError::Failed);
                    };
                    let (is_simple_vote_transaction, is_valid) =
                        verify_transaction_view(&view, false);
                    if !is_valid {
                        return Err(PacketVerificationError::Failed);
                    }

                    Ok((view, is_simple_vote_transaction))
                })
                .collect_into_vec(verification_results);
        });
        verify_packet_batch_time_us.stop();

        metrics
            .sigverify_metrics
            .increment_verify_batches_pp_us(verify_packet_batch_time_us.as_us(), packet_count);
        metrics
            .sigverify_metrics
            .increment_batch_packets_len(packet_count);
        metrics
            .sigverify_metrics
            .increment_total_verify_time(verify_packet_batch_time_us.as_us());
        metrics.sigverify_metrics.increment_oversized_packets(
            verification_results
                .iter()
                .filter(|result| matches!(result, Err(PacketVerificationError::Oversized)))
                .count(),
        );

        stats
    }
}

// nomenclature taken from the agave versions of these constants
const ATOMIC_TXN_BATCH_BURST: usize = 128;
const TIMEOUT: Duration = Duration::from_millis(1);

impl ReceiveAndBuffer for BamReceiveAndBuffer {
    type Transaction = RuntimeTransaction<ResolvedTransactionView<Bytes>>;
    type Container = TransactionStateContainer<Self::Transaction>;

    // BAM performs its own ingress checks inline; there are no check workers to drain.
    fn drain_check_results(
        &mut self,
        _container: &mut Self::Container,
        _decision: &BufferedPacketsDecision,
    ) -> ReceivingStats {
        ReceivingStats::default()
    }

    fn receive_and_buffer_packets(
        &mut self,
        container: &mut Self::Container,
        decision: &BufferedPacketsDecision,
    ) -> Result<ReceivingStats, DisconnectedError> {
        let mut stats = ReceivingStats::default();
        while let Ok(batch_stats) = self.recv_stats_receiver.try_recv() {
            stats.accumulate(batch_stats);
        }

        let buffering = matches!(
            decision,
            BufferedPacketsDecision::Consume(_) | BufferedPacketsDecision::Hold
        ) || self.should_buffer_batches();
        if !buffering {
            while let Some(next_batch_id) = container.pop() {
                if let Some((_, _, _, seq_id)) = container.get_batch(next_batch_id.id) {
                    self.send_no_leader_slot_txn_batch_result(seq_id);
                }
                container.remove_by_id(next_batch_id.id);
            }
            #[cfg(test)]
            if let Some(before_receive) = self.before_nonleader_receive.take() {
                before_receive();
            }
        }

        let deadline = (!buffering).then(|| Instant::now() + Duration::from_millis(100));
        for _ in 0..ATOMIC_TXN_BATCH_BURST {
            let batch = if let Some(deadline) = deadline {
                let (result, receive_time_us) =
                    measure_us!(self.parsed_batch_receiver.recv_deadline(deadline));
                stats.receive_time_us += receive_time_us;
                match result {
                    Ok(batch) => batch,
                    Err(RecvTimeoutError::Disconnected) => return Err(DisconnectedError::Receiver),
                    Err(RecvTimeoutError::Timeout) => break,
                }
            } else {
                match self.parsed_batch_receiver.try_recv() {
                    Ok(batch) => batch,
                    Err(TryRecvError::Disconnected) => return Err(DisconnectedError::Receiver),
                    Err(TryRecvError::Empty) => break,
                }
            };

            // Both leadership and the BAM connection can change while receive is blocked.
            if !buffering && !self.should_buffer_batches() {
                self.send_no_leader_slot_txn_batch_result(batch.seq_id);
                stats.num_dropped_without_parsing += 1;
                continue;
            }
            let bam_state = BamConnectionState::from_u8(self.bam_enabled.load(Ordering::Acquire));
            if matches!(
                bam_state,
                BamConnectionState::Disconnected | BamConnectionState::Connecting
            ) {
                stats.num_dropped_without_parsing += batch.txns_max_age.len();
            } else if container
                .insert_new_batch(
                    batch.txns_max_age,
                    self.next_fifo_priority,
                    batch.revert_on_error,
                    batch.max_schedule_slot,
                    batch.seq_id,
                )
                .is_none()
            {
                stats.num_dropped_on_capacity += 1;
                self.send_container_full_txn_batch_result(batch.seq_id);
            } else {
                self.next_fifo_priority = self.next_fifo_priority.saturating_sub(1);
            }
            if !buffering {
                // Resume scheduling with a fresh decision after recovering replacement work.
                break;
            }
        }

        Ok(stats)
    }
}

impl Drop for BamReceiveAndBuffer {
    fn drop(&mut self) {
        // Signal the parsing thread before joining: relying on the shared
        // `exit` flag or channel disconnect deadlocks when this struct is
        // dropped during a panic unwind (senders still alive on the stack).
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(parsing_thread) = self.parsing_thread.take() {
            parsing_thread.join().unwrap();
        }
    }
}

#[derive(Default)]
struct BamReceiveAndBufferMetrics {
    total_us: u64,
    sanitization_us: u64,
    lock_validation_us: u64,
    resolution_us: u64,
    fee_budget_extraction_us: u64,
    check_transactions_us: u64,
    fee_payer_check_us: u64,
    blacklist_check_us: u64,
    implicit_read_locks_us: u64,
    pub sigverify_metrics: SigverifyMetrics,
}

impl BamReceiveAndBufferMetrics {
    fn has_data(&self) -> bool {
        self.total_us > 0
            || self.sanitization_us > 0
            || self.lock_validation_us > 0
            || self.resolution_us > 0
            || self.fee_budget_extraction_us > 0
            || self.check_transactions_us > 0
            || self.fee_payer_check_us > 0
            || self.blacklist_check_us > 0
            || self.implicit_read_locks_us > 0
            || self.sigverify_metrics.has_data()
    }

    fn report(&mut self) {
        if !self.has_data() {
            return;
        }

        datapoint_info!(
            "bam-receive-and-buffer",
            ("total_us", self.total_us, i64),
            ("sanitization_us", self.sanitization_us, i64),
            ("lock_validation_us", self.lock_validation_us, i64),
            ("resolution_us", self.resolution_us, i64),
            (
                "fee_budget_extraction_us",
                self.fee_budget_extraction_us,
                i64
            ),
            ("check_transactions_us", self.check_transactions_us, i64),
            ("fee_payer_check_us", self.fee_payer_check_us, i64),
            ("blacklist_check_us", self.blacklist_check_us, i64),
            ("implicit_read_locks_us", self.implicit_read_locks_us, i64),
        );
        self.sigverify_metrics.report();
        *self = Self::default();
    }

    fn increment_total_us(&mut self, us: u64) {
        self.total_us = self.total_us.saturating_add(us);
    }

    fn increment_sanitization_us(&mut self, us: u64) {
        self.sanitization_us = self.sanitization_us.saturating_add(us);
    }

    fn increment_resolution_us(&mut self, us: u64) {
        self.resolution_us = self.resolution_us.saturating_add(us);
    }

    fn increment_lock_validation_us(&mut self, us: u64) {
        self.lock_validation_us = self.lock_validation_us.saturating_add(us);
    }

    fn increment_fee_budget_extraction_us(&mut self, us: u64) {
        self.fee_budget_extraction_us = self.fee_budget_extraction_us.saturating_add(us);
    }

    fn increment_check_transactions_us(&mut self, us: u64) {
        self.check_transactions_us = self.check_transactions_us.saturating_add(us);
    }

    fn increment_fee_payer_check_us(&mut self, us: u64) {
        self.fee_payer_check_us = self.fee_payer_check_us.saturating_add(us);
    }

    fn increment_blacklist_check_us(&mut self, us: u64) {
        self.blacklist_check_us = self.blacklist_check_us.saturating_add(us);
    }

    fn increment_implicit_read_locks_us(&mut self, us: u64) {
        self.implicit_read_locks_us = self.implicit_read_locks_us.saturating_add(us);
    }
}

#[derive(Default)]
struct SigverifyMetrics {
    pub verify_batches_pp_us_hist: Histogram,
    pub batch_packets_len_hist: Histogram,
    pub total_verify_time_us: u64,
    pub total_packets_verified: usize,
    pub total_batches_verified: usize,
    pub oversized_packets: usize,
}

impl SigverifyMetrics {
    fn has_data(&self) -> bool {
        self.total_verify_time_us > 0
            || self.total_packets_verified > 0
            || self.total_batches_verified > 0
            || self.oversized_packets > 0
    }

    pub fn report(&self) {
        if !self.has_data() {
            return;
        }

        datapoint_info!(
            "bam-receive-and-buffer_sigverify-stats",
            ("total_verify_time_us", self.total_verify_time_us, i64),
            ("total_packets_verified", self.total_packets_verified, i64),
            ("total_batches_verified", self.total_batches_verified, i64),
            ("oversized", self.oversized_packets, i64),
            (
                "verify_batches_pp_us_p50",
                self.verify_batches_pp_us_hist.percentile(50.0).unwrap_or(0),
                i64
            ),
            (
                "verify_batches_pp_us_p75",
                self.verify_batches_pp_us_hist.percentile(75.0).unwrap_or(0),
                i64
            ),
            (
                "verify_batches_pp_us_p90",
                self.verify_batches_pp_us_hist.percentile(90.0).unwrap_or(0),
                i64
            ),
            (
                "verify_batches_pp_us_p99",
                self.verify_batches_pp_us_hist.percentile(99.0).unwrap_or(0),
                i64
            ),
            (
                "batch_packets_len_p50",
                self.batch_packets_len_hist.percentile(50.0).unwrap_or(0),
                i64
            ),
            (
                "batch_packets_len_p75",
                self.batch_packets_len_hist.percentile(75.0).unwrap_or(0),
                i64
            ),
            (
                "batch_packets_len_p90",
                self.batch_packets_len_hist.percentile(90.0).unwrap_or(0),
                i64
            ),
            (
                "batch_packets_len_p99",
                self.batch_packets_len_hist.percentile(99.0).unwrap_or(0),
                i64
            ),
        );
    }

    pub fn increment_verify_batches_pp_us(&mut self, us: u64, packet_count: usize) {
        if packet_count > 0 {
            let per_packet_us = (us as f64 / packet_count as f64).round() as u64;
            self.verify_batches_pp_us_hist
                .increment(per_packet_us)
                .unwrap();
        }
    }

    pub fn increment_batch_packets_len(&mut self, packet_count: usize) {
        if packet_count > 0 {
            self.batch_packets_len_hist
                .increment(packet_count as u64)
                .unwrap();
        }
    }

    pub fn increment_total_verify_time(&mut self, us: u64) {
        self.total_verify_time_us += us;
    }

    pub fn increment_total_packets_verified(&mut self, count: usize) {
        self.total_packets_verified += count;
    }

    pub fn increment_total_batches_verified(&mut self, count: usize) {
        self.total_batches_verified += count;
    }

    pub fn increment_oversized_packets(&mut self, count: usize) {
        self.oversized_packets += count;
    }
}

#[cfg(test)]
pub(super) mod tests {
    use {
        super::*,
        crate::{
            bam_dependencies::BamConnectionState,
            banking_stage::{
                tests::create_slow_genesis_config,
                transaction_scheduler::transaction_state_container::StateContainer,
            },
        },
        ahash::HashSetExt,
        crossbeam_channel::unbounded,
        jito_protos::proto::bam_types::AtomicTxnBatch,
        solana_hash::Hash,
        solana_instruction::Instruction,
        solana_keypair::Keypair,
        solana_leader_schedule::SlotLeader,
        solana_ledger::genesis_utils::GenesisConfigInfo,
        solana_message::{Message, VersionedMessage, v1},
        solana_poh::poh_recorder::LeaderState,
        solana_pubkey::Pubkey,
        solana_runtime::bank::Bank,
        solana_runtime_transaction::{
            transaction_meta::TransactionMeta, transaction_with_meta::TransactionWithMeta,
        },
        solana_signature::SIGNATURE_BYTES,
        solana_signer::Signer,
        solana_system_transaction::transfer,
        solana_transaction::{Transaction, versioned::VersionedTransaction},
        std::sync::atomic::AtomicU8,
    };

    pub(crate) fn test_bank_forks() -> (Arc<RwLock<BankForks>>, Keypair) {
        let GenesisConfigInfo {
            genesis_config,
            mint_keypair,
            ..
        } = create_slow_genesis_config(u64::MAX);

        let (_bank, bank_forks) = Bank::new_with_bank_forks_for_tests(&genesis_config);
        (bank_forks, mint_keypair)
    }

    fn test_bank_forks_with_tx_v1() -> (Arc<RwLock<BankForks>>, Keypair) {
        let GenesisConfigInfo {
            genesis_config,
            mint_keypair,
            ..
        } = create_slow_genesis_config(u64::MAX);
        let mut bank = Bank::new_for_tests(&genesis_config);
        bank.activate_feature(&agave_feature_set::enable_tx_v1::id());
        let (_bank, bank_forks) = bank.wrap_with_bank_forks_for_tests();
        (bank_forks, mint_keypair)
    }

    fn child_bank(parent: &Arc<Bank>, slot: Slot) -> Arc<Bank> {
        Arc::new(Bank::new_from_parent(
            parent.clone(),
            SlotLeader::new_unique(),
            slot,
        ))
    }

    fn v1_transaction_with_wire_size(
        payer: &Keypair,
        blockhash: Hash,
        target_size: usize,
    ) -> VersionedTransaction {
        let base_instruction =
            Instruction::new_with_bytes(solana_system_interface::program::id(), &[], vec![]);
        let base_message = v1::Message::try_compile_with_config(
            &payer.pubkey(),
            &[base_instruction],
            blockhash,
            v1::TransactionConfig::empty(),
        )
        .expect("compile base v1 message");
        let signature_count = usize::from(base_message.header.num_required_signatures);
        let base_wire_size = core::mem::size_of_val(&v1::V1_PREFIX)
            + base_message.size()
            + signature_count * SIGNATURE_BYTES;
        let padding_len = target_size
            .checked_sub(base_wire_size)
            .expect("target size can fit v1 transaction padding");
        let padding = vec![0; padding_len];
        let instruction =
            Instruction::new_with_bytes(solana_system_interface::program::id(), &padding, vec![]);
        let message = v1::Message::try_compile_with_config(
            &payer.pubkey(),
            &[instruction],
            blockhash,
            v1::TransactionConfig::empty(),
        )
        .expect("compile padded v1 message");
        let transaction = VersionedTransaction::try_new(VersionedMessage::V1(message), &[payer])
            .expect("sign v1 transaction");

        assert_eq!(
            wincode::serialize(&transaction)
                .expect("serialize v1 transaction")
                .len(),
            target_size
        );
        transaction
    }

    fn large_v1_transfer_transaction(payer: &Keypair, blockhash: Hash) -> VersionedTransaction {
        v1_transaction_with_wire_size(payer, blockhash, PACKET_DATA_SIZE + 1)
    }

    fn batch_with_packet_data(data: Bytes) -> AtomicTxnBatch {
        AtomicTxnBatch {
            seq_id: 1,
            packets: vec![Packet { data, meta: None }],
            max_schedule_slot: Slot::MAX,
        }
    }

    fn batch_with_transaction(transaction: &VersionedTransaction) -> AtomicTxnBatch {
        batch_with_packet_data(
            wincode::serialize(transaction)
                .expect("serialize transaction")
                .into(),
        )
    }

    pub(crate) fn transfer_batch(payer: &Keypair, bank: &Bank, seq_id: u32) -> AtomicTxnBatch {
        let transaction = transfer(payer, &Pubkey::new_unique(), 1, bank.last_blockhash());
        AtomicTxnBatch {
            seq_id,
            ..batch_with_packet_data(wincode::serialize(&transaction).unwrap().into())
        }
    }

    pub(crate) fn set_leader_bank(state: &mut SharedLeaderState, bank: Option<Arc<Bank>>) {
        state.store(Arc::new(LeaderState::new(bank, 0, None, None)));
    }

    impl BamReceiveAndBuffer {
        pub(crate) fn wait_for_parsed_batches(&self, count: usize) {
            let deadline = Instant::now() + Duration::from_secs(5);
            while self.parsed_batch_receiver.len() < count {
                assert!(
                    Instant::now() < deadline,
                    "parser did not produce {count} batches"
                );
                std::thread::sleep(TIMEOUT);
            }
        }
    }

    #[allow(clippy::type_complexity)]
    fn setup_bam_receive_and_buffer(
        receiver: crossbeam_channel::Receiver<MultipleAtomicTxnBatch>,
        bank_forks: Arc<RwLock<BankForks>>,
        shared_leader_state: Option<SharedLeaderState>,
        blacklisted_accounts: HashSet<Pubkey>,
    ) -> (
        Arc<AtomicBool>,
        BamReceiveAndBuffer,
        TransactionStateContainer<RuntimeTransaction<ResolvedTransactionView<Bytes>>>,
        tokio::sync::mpsc::Receiver<BamOutboundMessage>,
    ) {
        let exit: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
        let (response_sender, response_receiver) =
            tokio::sync::mpsc::channel::<BamOutboundMessage>(100);
        let receive_and_buffer = BamReceiveAndBuffer::new(
            exit.clone(),
            Arc::new(AtomicU8::new(BamConnectionState::Connected as u8)),
            receiver,
            response_sender,
            bank_forks,
            shared_leader_state,
            blacklisted_accounts,
        );
        let container = TransactionStateContainer::with_capacity(100);
        (exit, receive_and_buffer, container, response_receiver)
    }

    fn verify_container<Tx: TransactionWithMeta>(
        container: &mut impl StateContainer<Tx>,
        expected_length: usize,
    ) {
        for _ in 0..expected_length {
            let id = container.pop().expect("expected queued batch");
            let (ids, _, _, _) = container.get_batch(id.id).expect("batch must exist");
            for id in ids {
                assert!(
                    container.get_transaction(*id).is_some(),
                    "transaction must exist"
                );
            }
        }
        assert!(container.pop().is_none(), "unexpected extra batch");
    }

    type TestVerifyResult = Result<(Vec<PacketVerificationResult>, bool, u32, u64), (Reason, u32)>;

    fn run_batch_verify(
        batches: Vec<AtomicTxnBatch>,
        current_slot: Slot,
        metrics: &mut BamReceiveAndBufferMetrics,
    ) -> (Vec<TestVerifyResult>, ReceivingStats) {
        let thread_pool = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .expect("new rayon threadpool");
        let mut prevalidated = Vec::new();
        let mut packet_data = Vec::new();
        let mut verification_results = Vec::new();
        let mut batches = vec![MultipleAtomicTxnBatch {
            batches,
            ..Default::default()
        }];
        let stats = BamReceiveAndBuffer::batch_verify(
            &thread_pool,
            &mut batches,
            current_slot,
            metrics,
            &mut prevalidated,
            &mut packet_data,
            &mut verification_results,
        );

        let mut verification_results = verification_results.into_iter();
        let results = prevalidated
            .into_iter()
            .map(|prevalidation_result| {
                prevalidation_result.and_then(
                    |(packet_count, revert_on_error, seq_id, max_schedule_slot)| {
                        let batch_results = verification_results
                            .by_ref()
                            .take(packet_count)
                            .collect::<Vec<_>>();
                        if let Some(index) = batch_results.iter().position(|result| result.is_err())
                        {
                            return Err((
                                Reason::DeserializationError(
                                    jito_protos::proto::bam_types::DeserializationError {
                                        index: index as u32,
                                        reason: DeserializationErrorReason::SanitizeError as i32,
                                    },
                                ),
                                seq_id,
                            ));
                        }
                        Ok((batch_results, revert_on_error, seq_id, max_schedule_slot))
                    },
                )
            })
            .collect();
        (results, stats)
    }

    #[test]
    fn test_batch_verify_tx_v1_size_boundaries() {
        let (bank_forks, mint_keypair) = test_bank_forks();
        let blockhash = bank_forks.read().unwrap().root_bank().last_blockhash();

        for target_size in [
            PACKET_DATA_SIZE,
            PACKET_DATA_SIZE + 1,
            solana_message::v1::MAX_TRANSACTION_SIZE,
        ] {
            let transaction = v1_transaction_with_wire_size(&mint_keypair, blockhash, target_size);
            let mut metrics = BamReceiveAndBufferMetrics::default();
            let (results, _batch_stats) = run_batch_verify(
                vec![batch_with_transaction(&transaction)],
                Slot::MAX,
                &mut metrics,
            );
            assert!(
                results[0].is_ok(),
                "v1 transaction at {target_size} bytes should verify"
            );
        }

        let oversized =
            v1_transaction_with_wire_size(&mint_keypair, blockhash, MAX_TRANSACTION_SIZE + 1);
        let mut metrics = BamReceiveAndBufferMetrics::default();
        let (results, _batch_stats) = run_batch_verify(
            vec![batch_with_transaction(&oversized)],
            Slot::MAX,
            &mut metrics,
        );
        assert!(results[0].is_err());
        assert_eq!(metrics.sigverify_metrics.oversized_packets, 1);
    }

    #[test]
    fn test_batch_verify_rejects_non_v1_over_legacy_packet_limit() {
        let mut metrics = BamReceiveAndBufferMetrics::default();
        let (results, _batch_stats) = run_batch_verify(
            vec![batch_with_packet_data(vec![0; PACKET_DATA_SIZE + 1].into())],
            Slot::MAX,
            &mut metrics,
        );

        assert!(results[0].is_err());
        assert_eq!(metrics.sigverify_metrics.oversized_packets, 1);
    }

    #[test]
    fn test_bam_metrics_has_data_uses_sigverify_activity() {
        let mut metrics = BamReceiveAndBufferMetrics::default();

        metrics.sigverify_metrics.oversized_packets = 1;
        assert!(metrics.has_data());
    }

    #[test]
    fn test_receive_pass_is_bounded_and_preserves_fifo() {
        let (bank_forks, mint) = test_bank_forks();
        let bank = bank_forks.read().unwrap().working_bank();
        let (sender, raw_receiver) = unbounded();
        let (_exit, mut receiver, _, _) =
            setup_bam_receive_and_buffer(raw_receiver, bank_forks, None, HashSet::new());
        sender
            .send(MultipleAtomicTxnBatch {
                batches: (0..=ATOMIC_TXN_BATCH_BURST)
                    .map(|seq_id| transfer_batch(&mint, &bank, seq_id as u32))
                    .collect(),
                ..Default::default()
            })
            .unwrap();
        receiver.wait_for_parsed_batches(ATOMIC_TXN_BATCH_BURST + 1);
        let mut container =
            TransactionStateContainer::with_capacity(2 * (ATOMIC_TXN_BATCH_BURST + 1));

        let decision = BufferedPacketsDecision::Consume(bank);
        receiver
            .receive_and_buffer_packets(&mut container, &decision)
            .unwrap();
        assert_eq!(container.queue_size(), ATOMIC_TXN_BATCH_BURST);
        assert_eq!(receiver.parsed_batch_receiver.len(), 1);

        receiver
            .receive_and_buffer_packets(&mut container, &decision)
            .unwrap();
        let seq_ids = (0..=ATOMIC_TXN_BATCH_BURST)
            .map(|_| {
                let id = container.pop().unwrap();
                container.get_batch(id.id).unwrap().3
            })
            .collect::<Vec<_>>();
        assert_eq!(
            seq_ids,
            (0..=ATOMIC_TXN_BATCH_BURST as u32).collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_receive_and_buffer_replacement_and_connection_transitions() {
        use BamConnectionState::*;
        for decision in [
            BufferedPacketsDecision::Forward,
            BufferedPacketsDecision::ForwardAndHold,
        ] {
            for (initial, state, published) in [
                (Connecting, Disconnected, false),
                (Connecting, Connecting, false),
                (Connecting, DrainingBlockEngine, false),
                (Connecting, BlockEngineDrained, true),
                (Connecting, Connected, false),
                (Connected, Connected, true),
            ] {
                let (_sender, receiver) = unbounded();
                let (bank_forks, mint) = test_bank_forks();
                let root = bank_forks.read().unwrap().root_bank();
                let replacement = bank_forks.read().unwrap().working_bank();
                let mut shared = SharedLeaderState::new(0, None, None);
                set_leader_bank(&mut shared, Some(replacement.clone()));
                let (_exit, mut receiver, mut container, mut responses) =
                    setup_bam_receive_and_buffer(
                        receiver,
                        bank_forks,
                        Some(shared.clone()),
                        HashSet::new(),
                    );
                let batches = (70_001..=70_002)
                    .map(|seq_id| transfer_batch(&mint, &replacement, seq_id))
                    .collect();
                // Prepare real parsed work synchronously: this test controls delivery at
                // the receiver boundary, without a deadline on instrumented sigverify.
                let mut metrics = BamReceiveAndBufferMetrics::default();
                let (verified, _) = run_batch_verify(batches, replacement.slot(), &mut metrics);
                let batches = verified
                    .into_iter()
                    .map(|batch| {
                        let (mut packets, revert_on_error, seq_id, max_schedule_slot) =
                            batch.unwrap();
                        BamReceiveAndBuffer::parse_batch(
                            &mut packets,
                            seq_id,
                            revert_on_error,
                            max_schedule_slot,
                            (&root, &replacement),
                            &HashSet::new(),
                            true,
                            &mut metrics,
                        )
                        .0
                        .unwrap()
                    })
                    .collect::<Vec<_>>();
                let (parsed_sender, parsed_receiver) = unbounded();
                receiver.parsed_batch_receiver = parsed_receiver;
                set_leader_bank(&mut shared, None);
                let bam_enabled = receiver.bam_enabled.clone();
                bam_enabled.store(initial as u8, Ordering::Release);
                let publish_bank = replacement.clone();
                let delivery = parsed_sender.clone();
                let connection = bam_enabled.clone();
                receiver.before_nonleader_receive = Some(Box::new(move || {
                    set_leader_bank(&mut shared, Some(publish_bank.clone()));
                    shared.set_bank_replacement();
                    assert!(shared.load().working_bank().is_none());
                    if published {
                        set_leader_bank(&mut shared, Some(publish_bank));
                    }
                    connection.store(state as u8, Ordering::Release);
                    for batch in batches {
                        delivery.send(batch).unwrap();
                    }
                }));

                let stats = receiver
                    .receive_and_buffer_packets(&mut container, &decision)
                    .unwrap();
                let retained = !matches!(state, Disconnected | Connecting);
                assert!(receiver.before_nonleader_receive.is_none());
                assert_eq!(
                    container.queue_size(),
                    usize::from(retained),
                    "{decision:?}, {state:?}"
                );
                assert_eq!(stats.num_dropped_without_parsing, usize::from(!retained));
                assert!(responses.try_recv().is_err());
                // The stale invocation must retain the first batch itself; a fresh decision
                // only drains the second batch and must preserve their FIFO ordering.
                bam_enabled.store(Connected as u8, Ordering::Release);
                receiver
                    .receive_and_buffer_packets(
                        &mut container,
                        &BufferedPacketsDecision::Consume(replacement),
                    )
                    .unwrap();
                let mut seq_ids = Vec::new();
                while let Some(id) = container.pop() {
                    seq_ids.push(container.get_batch(id.id).unwrap().3);
                }
                assert_eq!(
                    seq_ids,
                    if retained {
                        vec![70_001, 70_002]
                    } else {
                        vec![70_002]
                    }
                );
                assert!(responses.try_recv().is_err());
            }
        }
    }

    #[test]
    fn test_parser_replacement_handoff_and_rejection() {
        let (sender, receiver) = unbounded();
        let (bank_forks, mint) = test_bank_forks();
        let root = bank_forks.read().unwrap().root_bank();
        let old_bank = child_bank(&root, 1);
        let bank = child_bank(&root, 1);
        bank.register_unique_recent_blockhash_for_test();
        assert_eq!(old_bank.slot(), bank.slot());
        assert_ne!(old_bank.bank_id(), bank.bank_id());
        let mut shared = SharedLeaderState::new(0, None, None);
        let parsing_state = shared.clone();
        let select = || {
            BamReceiveAndBuffer::select_parsing_bank(&bank_forks, Some(&parsing_state))
                .map(|(bank, _)| bank)
        };
        let (_exit, mut receiver, mut container, mut responses) = setup_bam_receive_and_buffer(
            receiver,
            bank_forks.clone(),
            Some(shared.clone()),
            HashSet::new(),
        );
        for state in [
            BamConnectionState::DrainingBlockEngine,
            BamConnectionState::BlockEngineDrained,
        ] {
            receiver.bam_enabled.store(state as u8, Ordering::Release);
            set_leader_bank(&mut shared, Some(old_bank.clone()));
            assert!(Arc::ptr_eq(&select().unwrap(), &old_bank));
            shared.set_bank_replacement();
            assert!(select().is_none());
            while receiver.replacement_wait_receiver.try_recv().is_ok() {}
            sender
                .send(MultipleAtomicTxnBatch {
                    batches: vec![transfer_batch(&mint, &bank, 1)],
                    ..Default::default()
                })
                .unwrap();
            // Observe the actual parser holding raw ingress before publishing the new bank.
            receiver
                .replacement_wait_receiver
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            assert!(receiver.parsed_batch_receiver.is_empty());
            assert!(responses.try_recv().is_err());
            set_leader_bank(&mut shared, Some(bank.clone()));
            assert!(Arc::ptr_eq(&select().unwrap(), &bank));
            receiver.wait_for_parsed_batches(1);
            receiver
                .receive_and_buffer_packets(&mut container, &BufferedPacketsDecision::Hold)
                .unwrap();
            assert!(!container.is_empty());
            assert!(responses.try_recv().is_err());
        }
        set_leader_bank(&mut shared, None);
        assert!(Arc::ptr_eq(&select().unwrap(), &root));
        // A genuine boundary still rejects work buffered during handoff.
        receiver
            .receive_and_buffer_packets(&mut container, &BufferedPacketsDecision::Forward)
            .unwrap();
        assert!(container.is_empty());
        for _ in 0..2 {
            let BamOutboundMessage::AtomicTxnBatchResult(result) = responses.try_recv().unwrap()
            else {
                panic!("expected batch result")
            };
            assert!(
                matches!(result.result, Some(atomic_txn_batch_result::Result::NotCommitted(not_committed))
                if not_committed.reason == Some(Reason::SchedulingError(SchedulingError::OutsideLeaderSlot as i32)))
            );
        }
        container = TransactionStateContainer::with_capacity(0);
        sender
            .send(MultipleAtomicTxnBatch {
                batches: vec![transfer_batch(&mint, &root, 1)],
                ..Default::default()
            })
            .unwrap();
        receiver.wait_for_parsed_batches(1);
        let stats = receiver
            .receive_and_buffer_packets(&mut container, &BufferedPacketsDecision::Hold)
            .unwrap();
        assert_eq!(stats.num_dropped_on_capacity, 1);
        let BamOutboundMessage::AtomicTxnBatchResult(result) = responses.try_recv().unwrap() else {
            panic!("expected batch result")
        };
        assert!(
            matches!(result.result, Some(atomic_txn_batch_result::Result::NotCommitted(not_committed))
            if not_committed.reason == Some(Reason::SchedulingError(SchedulingError::ContainerFull as i32)))
        );
    }

    #[test]
    fn test_receive_and_buffer_invalid_packet() {
        let (bank_forks, _mint_keypair) = test_bank_forks();
        let (sender, receiver) = unbounded();
        let (exit, mut receive_and_buffer, mut container, mut response_receiver) =
            setup_bam_receive_and_buffer(receiver, bank_forks.clone(), None, HashSet::new());

        let bundle = AtomicTxnBatch {
            seq_id: 1,
            packets: vec![Packet {
                data: Bytes::new(),
                meta: None,
            }],
            max_schedule_slot: Slot::MAX,
        };
        sender
            .send(MultipleAtomicTxnBatch {
                batches: vec![bundle],
                ..Default::default()
            })
            .unwrap();

        let ReceivingStats { num_received, .. } = receive_and_buffer
            .receive_and_buffer_packets(&mut container, &BufferedPacketsDecision::Hold)
            .unwrap();

        assert_eq!(num_received, 0);
        verify_container(&mut container, 0);
        let response = response_receiver.blocking_recv().unwrap();
        assert!(matches!(
            response,
            BamOutboundMessage::AtomicTxnBatchResult(txn_batch_result) if txn_batch_result.seq_id == 1 &&
            matches!(&txn_batch_result.result, Some(atomic_txn_batch_result::Result::NotCommitted(not_committed)) if
                matches!(not_committed.reason, Some(Reason::DeserializationError(_))))
        ));
        exit.store(true, Ordering::Relaxed);
    }

    #[test]
    fn test_batch_deserialize_success() {
        let (bank_forks, mint_keypair) = test_bank_forks();
        let bundle = AtomicTxnBatch {
            seq_id: 1,
            packets: vec![Packet {
                data: bincode::serialize(&transfer(
                    &mint_keypair,
                    &Pubkey::new_unique(),
                    1,
                    bank_forks.read().unwrap().root_bank().last_blockhash(),
                ))
                .unwrap()
                .into(),
                meta: None,
            }],
            max_schedule_slot: Slot::MAX,
        };

        let mut stats = BamReceiveAndBufferMetrics::default();
        let (results, _batch_stats) = run_batch_verify(vec![bundle], Slot::MAX, &mut stats);

        assert_eq!(results.len(), 1);
        assert!(results[0].is_ok());
        if let Ok((deserialized_packets, _, seq_id, _max_schedule_slot)) = &results[0] {
            assert_eq!(deserialized_packets.len(), 1);
            assert_eq!(*seq_id, 1);
        }
    }

    #[test]
    fn test_receive_and_buffer_accepts_large_v1_when_feature_active() {
        let (bank_forks, mint_keypair) = test_bank_forks_with_tx_v1();
        let (sender, receiver) = unbounded();
        let (exit, mut receive_and_buffer, mut container, mut response_receiver) =
            setup_bam_receive_and_buffer(receiver, bank_forks.clone(), None, HashSet::new());
        let transaction = large_v1_transfer_transaction(
            &mint_keypair,
            bank_forks.read().unwrap().root_bank().last_blockhash(),
        );
        let data = wincode::serialize(&transaction).expect("serialize v1 transaction");

        sender
            .send(MultipleAtomicTxnBatch {
                batches: vec![AtomicTxnBatch {
                    seq_id: 1,
                    packets: vec![Packet {
                        data: data.into(),
                        meta: None,
                    }],
                    max_schedule_slot: Slot::MAX,
                }],
                ..Default::default()
            })
            .unwrap();

        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(30) {
            let ReceivingStats { num_received, .. } = receive_and_buffer
                .receive_and_buffer_packets(&mut container, &BufferedPacketsDecision::Hold)
                .unwrap();
            if num_received > 0 || !response_receiver.is_empty() {
                break;
            }
        }

        verify_container(&mut container, 1);
        assert!(response_receiver.try_recv().is_err());
        exit.store(true, Ordering::Relaxed);
    }

    #[test]
    fn test_batch_deserialize_empty() {
        let (_bank_forks, _mint_keypair) = test_bank_forks();
        let batch = AtomicTxnBatch {
            seq_id: 1,
            packets: vec![],
            max_schedule_slot: Slot::MAX,
        };

        let mut stats = BamReceiveAndBufferMetrics::default();
        let (results, batch_stats) = run_batch_verify(vec![batch], Slot::MAX, &mut stats);

        assert_eq!(results.len(), 1);
        assert!(results[0].is_err());
        assert_eq!(batch_stats.num_dropped_without_parsing, 1);
        if let Err((reason, seq_id)) = &results[0] {
            assert_eq!(*seq_id, 1);
            assert!(matches!(reason, Reason::DeserializationError(_)));
        }
    }

    #[test]
    fn test_batch_deserialize_invalid_packet() {
        let (_bank_forks, _mint_keypair) = test_bank_forks();
        let batch = AtomicTxnBatch {
            seq_id: 1,
            packets: vec![Packet {
                data: vec![0; solana_message::v1::MAX_TRANSACTION_SIZE + 1].into(),
                meta: None,
            }],
            max_schedule_slot: Slot::MAX,
        };

        let mut stats = BamReceiveAndBufferMetrics::default();
        let (results, _batch_stats) = run_batch_verify(vec![batch], Slot::MAX, &mut stats);

        assert_eq!(results.len(), 1);
        assert!(results[0].is_err());
        if let Err((reason, seq_id)) = &results[0] {
            assert_eq!(*seq_id, 1);
            assert!(matches!(reason, Reason::DeserializationError(_)));
        }
    }

    #[test]
    fn test_batch_deserialize_fee_payer_doesnt_exist() {
        let (bank_forks, _) = test_bank_forks();
        let fee_payer = Keypair::new();
        let batch = AtomicTxnBatch {
            seq_id: 1,
            packets: vec![Packet {
                data: bincode::serialize(&transfer(
                    &fee_payer,
                    &Pubkey::new_unique(),
                    1,
                    bank_forks.read().unwrap().root_bank().last_blockhash(),
                ))
                .unwrap()
                .into(),
                meta: None,
            }],
            max_schedule_slot: Slot::MAX,
        };

        let mut stats = BamReceiveAndBufferMetrics::default();
        let (results, _batch_stats) = run_batch_verify(vec![batch], Slot::MAX, &mut stats);

        assert_eq!(results.len(), 1);
        assert!(results[0].is_ok());

        if let Ok((mut verified_packets, revert_on_error, seq_id, max_schedule_slot)) =
            results.into_iter().next().unwrap()
        {
            let bank_forks = bank_forks.read().unwrap();
            let (result, stats) = BamReceiveAndBuffer::parse_batch(
                &mut verified_packets,
                seq_id,
                revert_on_error,
                max_schedule_slot,
                (&bank_forks.root_bank(), &bank_forks.working_bank()),
                &HashSet::new(),
                true,
                &mut stats,
            );

            assert!(result.is_err());
            assert_eq!(stats.num_dropped_on_fee_payer, 1);
            assert!(matches!(result.err().unwrap(), Reason::TransactionError(_)));
        }
    }

    #[test]
    fn test_unpublished_bank_defers_fork_checks() {
        let (bank_forks, mint) = test_bank_forks();
        let root = bank_forks.read().unwrap().root_bank();
        let optimistic_parent = child_bank(&root, 1);
        let transaction = transfer(&mint, &Pubkey::new_unique(), 1, root.last_blockhash());
        optimistic_parent.process_transaction(&transaction).unwrap();
        let provisional = Bank::new_from_parent(optimistic_parent, SlotLeader::new_unique(), 4)
            .mark_leader_bank();
        let provisional = bank_forks
            .write()
            .unwrap()
            .insert(provisional)
            .clone_without_scheduler();
        let replacement = child_bank(&root, 4);
        let shared = SharedLeaderState::new(0, None, None);

        // BCL has inserted the provisional bank into BankForks, but has not yet
        // called set_bank_with_atomic_batches_enabled(..., false).
        let (selected, enabled) =
            BamReceiveAndBuffer::select_parsing_bank(&bank_forks, Some(&shared)).unwrap();
        assert!(Arc::ptr_eq(&selected, &provisional));
        let (without_shared, checks_without_shared) =
            BamReceiveAndBuffer::select_parsing_bank(&bank_forks, None).unwrap();
        assert!(Arc::ptr_eq(&without_shared, &provisional));
        for revert_on_error in [false, true] {
            let parse = |bank: &Bank, checks| {
                let mut batch =
                    batch_with_transaction(&VersionedTransaction::from(transaction.clone()));
                batch.max_schedule_slot = 4;
                let mut metrics = BamReceiveAndBufferMetrics::default();
                let (verified, _) = run_batch_verify(vec![batch], 4, &mut metrics);
                let (mut packets, _, seq_id, max_schedule_slot) =
                    verified.into_iter().next().unwrap().unwrap();
                BamReceiveAndBuffer::parse_batch(
                    &mut packets,
                    seq_id,
                    revert_on_error,
                    max_schedule_slot,
                    (&root, bank),
                    &HashSet::new(),
                    checks,
                    &mut metrics,
                )
                .0
            };
            assert!(parse(&selected, enabled).is_ok());
            assert!(parse(&replacement, true).is_ok());
            assert!(matches!(
                parse(&without_shared, checks_without_shared),
                Err(Reason::TransactionError(error))
                    if error.reason == TransactionErrorReason::AlreadyProcessed as i32
            ));
        }
    }

    #[test]
    fn test_unresolved_bank_defers_fork_checks() {
        let (bank_forks, mint) = test_bank_forks();
        let bank = bank_forks.read().unwrap().working_bank();
        let processed = transfer(&mint, &Pubkey::new_unique(), 1, bank.last_blockhash());
        bank.process_transaction(&processed).unwrap();
        let transactions = [
            processed,
            transfer(&mint, &Pubkey::new_unique(), 1, Hash::new_unique()),
            transfer(
                &Keypair::new(),
                &Pubkey::new_unique(),
                1,
                bank.last_blockhash(),
            ),
        ];
        let mut shared = SharedLeaderState::new(0, None, None);
        shared.store(Arc::new(LeaderState::new_with_atomic_batches_enabled(
            Some(bank.clone()),
            0,
            None,
            None,
            false,
        )));
        let (selected_bank, bank_checks_enabled) =
            BamReceiveAndBuffer::select_parsing_bank(&bank_forks, Some(&shared)).unwrap();
        assert!(Arc::ptr_eq(&selected_bank, &bank));
        assert!(!bank_checks_enabled);
        shared.load().enable_atomic_batches();
        // Resolution after selection cannot change the policy captured for this bank.
        assert!(!bank_checks_enabled);
        assert!(
            BamReceiveAndBuffer::select_parsing_bank(&bank_forks, Some(&shared))
                .unwrap()
                .1
        );

        for bank_checks_enabled in [false, true] {
            for revert_on_error in [false, true] {
                for transaction in &transactions {
                    let batch =
                        batch_with_transaction(&VersionedTransaction::from(transaction.clone()));
                    let mut metrics = BamReceiveAndBufferMetrics::default();
                    let (verified, _) = run_batch_verify(vec![batch], bank.slot(), &mut metrics);
                    let (mut packets, _, seq_id, max_schedule_slot) =
                        verified.into_iter().next().unwrap().unwrap();
                    let (result, _) = BamReceiveAndBuffer::parse_batch(
                        &mut packets,
                        seq_id,
                        revert_on_error,
                        max_schedule_slot,
                        (&bank_forks.read().unwrap().root_bank(), &selected_bank),
                        &HashSet::new(),
                        bank_checks_enabled,
                        &mut metrics,
                    );
                    assert_eq!(result.is_err(), bank_checks_enabled);
                }
            }
        }
    }

    #[test]
    fn test_batch_deserialize_seeded_later_fee_payer() {
        let (bank_forks, mint_keypair) = test_bank_forks();
        let later_fee_payer = Keypair::new();
        let revert_on_error_meta = Some(jito_protos::proto::bam_types::Meta {
            flags: Some(jito_protos::proto::bam_types::PacketFlags {
                revert_on_error: true,
                ..Default::default()
            }),
            ..Default::default()
        });
        let batch = AtomicTxnBatch {
            seq_id: 1,
            packets: vec![
                Packet {
                    data: bincode::serialize(&transfer(
                        &mint_keypair,
                        &later_fee_payer.pubkey(),
                        1,
                        bank_forks.read().unwrap().root_bank().last_blockhash(),
                    ))
                    .unwrap()
                    .into(),
                    meta: revert_on_error_meta,
                },
                Packet {
                    data: bincode::serialize(&transfer(
                        &later_fee_payer,
                        &Pubkey::new_unique(),
                        1,
                        bank_forks.read().unwrap().root_bank().last_blockhash(),
                    ))
                    .unwrap()
                    .into(),
                    meta: revert_on_error_meta,
                },
            ],
            max_schedule_slot: Slot::MAX,
        };

        let mut stats = BamReceiveAndBufferMetrics::default();
        let (results, _batch_stats) = run_batch_verify(vec![batch], Slot::MAX, &mut stats);

        assert_eq!(results.len(), 1);
        assert!(results[0].is_ok());

        if let Ok((mut verified_packets, revert_on_error, seq_id, max_schedule_slot)) =
            results.into_iter().next().unwrap()
        {
            let bank_forks = bank_forks.read().unwrap();
            let (result, stats) = BamReceiveAndBuffer::parse_batch(
                &mut verified_packets,
                seq_id,
                revert_on_error,
                max_schedule_slot,
                (&bank_forks.root_bank(), &bank_forks.working_bank()),
                &HashSet::new(),
                true,
                &mut stats,
            );

            assert!(result.is_ok());
            assert_eq!(stats.num_dropped_on_fee_payer, 0);
            let parsed_batch = result.unwrap();
            assert_eq!(parsed_batch.txns_max_age.len(), 2);
        }
    }

    #[test]
    fn test_prevalidate_rejects_nonreverting_multi_packet_batch() {
        let batches = [MultipleAtomicTxnBatch {
            batches: vec![AtomicTxnBatch {
                seq_id: 42,
                packets: vec![Packet::default(), Packet::default()],
                max_schedule_slot: Slot::MAX,
            }],
            ..Default::default()
        }];
        let mut prevalidated = Vec::new();
        let (stats, packet_count) =
            BamReceiveAndBuffer::prevalidate_batches(&batches, 0, &mut prevalidated);

        assert_eq!(packet_count, 0);
        assert_eq!(stats.num_dropped_without_parsing, 1);
        let [Err((Reason::DeserializationError(error), seq_id))] = prevalidated.as_slice() else {
            panic!("expected one deserialization error");
        };
        assert_eq!(*seq_id, 42);
        assert_eq!(error.index, 0);
        assert_eq!(
            error.reason,
            DeserializationErrorReason::InconsistentBundle as i32
        );
    }

    #[test]
    fn test_batch_deserialize_inconsistent() {
        let (bank_forks, mint_keypair) = test_bank_forks();
        let bundle = AtomicTxnBatch {
            seq_id: 1,
            packets: vec![
                Packet {
                    data: bincode::serialize(&transfer(
                        &mint_keypair,
                        &Pubkey::new_unique(),
                        1,
                        bank_forks.read().unwrap().root_bank().last_blockhash(),
                    ))
                    .unwrap()
                    .into(),
                    meta: None,
                },
                Packet {
                    data: bincode::serialize(&transfer(
                        &mint_keypair,
                        &Pubkey::new_unique(),
                        1,
                        bank_forks.read().unwrap().root_bank().last_blockhash(),
                    ))
                    .unwrap()
                    .into(),
                    meta: Some(jito_protos::proto::bam_types::Meta {
                        flags: Some(jito_protos::proto::bam_types::PacketFlags {
                            revert_on_error: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                },
            ],
            max_schedule_slot: Slot::MAX,
        };

        let mut stats = BamReceiveAndBufferMetrics::default();
        let (results, batch_stats) = run_batch_verify(vec![bundle], Slot::MAX, &mut stats);
        assert_eq!(results.len(), 1);
        assert!(results[0].is_err());
        assert_eq!(batch_stats.num_dropped_without_parsing, 1);
        if let Err((reason, seq_id)) = &results[0] {
            assert_eq!(*seq_id, 1);
            assert!(matches!(reason, Reason::DeserializationError(_)));
        }
    }

    #[test]
    fn test_batch_deserialize_blacklisted_account() {
        let keypair = Keypair::new();
        let blacklisted_accounts = HashSet::from_iter(std::iter::once(keypair.pubkey()));

        let (bank_forks, mint_keypair) = test_bank_forks();
        let batch = AtomicTxnBatch {
            seq_id: 1,
            packets: vec![Packet {
                data: bincode::serialize(&transfer(
                    &mint_keypair,
                    &keypair.pubkey(),
                    100,
                    bank_forks.read().unwrap().root_bank().last_blockhash(),
                ))
                .unwrap()
                .into(),
                meta: None,
            }],
            max_schedule_slot: Slot::MAX,
        };

        let mut stats = BamReceiveAndBufferMetrics::default();
        let (results, _batch_stats) = run_batch_verify(vec![batch], Slot::MAX, &mut stats);

        assert_eq!(results.len(), 1);
        assert!(results[0].is_ok());

        if let Ok((mut verified_packets, revert_on_error, seq_id, max_schedule_slot)) =
            results.into_iter().next().unwrap()
        {
            let bank_forks = bank_forks.read().unwrap();
            let (result, stats) = BamReceiveAndBuffer::parse_batch(
                &mut verified_packets,
                seq_id,
                revert_on_error,
                max_schedule_slot,
                (&bank_forks.root_bank(), &bank_forks.working_bank()),
                &blacklisted_accounts,
                true,
                &mut stats,
            );

            assert!(result.is_err());
            assert_eq!(stats.num_dropped_on_filter_key, 1);
            assert!(matches!(result.err().unwrap(), Reason::TransactionError(_)));
        }
    }

    #[test]
    fn test_batch_deserialize_rejects_vote_transactions() {
        let (bank_forks, _mint_keypair) = test_bank_forks();

        let vote_keypair = Keypair::new();
        let node_keypair = Keypair::new();
        let authorized_voter = Keypair::new();
        let recent_blockhash = bank_forks.read().unwrap().root_bank().last_blockhash();

        let vote_tx = Transaction::new(
            &[&node_keypair, &authorized_voter],
            Message::new(
                &[solana_vote_program::vote_instruction::vote(
                    &vote_keypair.pubkey(),
                    &authorized_voter.pubkey(),
                    solana_vote_program::vote_state::Vote::new(vec![1], recent_blockhash),
                )],
                Some(&node_keypair.pubkey()),
            ),
            recent_blockhash,
        );

        let vote_data = bincode::serialize(&VersionedTransaction::from(vote_tx)).unwrap();

        let batch = AtomicTxnBatch {
            seq_id: 1,
            packets: vec![Packet {
                data: vote_data.into(),
                meta: None,
            }],
            max_schedule_slot: Slot::MAX,
        };

        let mut stats = BamReceiveAndBufferMetrics::default();
        let (results, _batch_stats) = run_batch_verify(vec![batch], Slot::MAX, &mut stats);

        assert_eq!(results.len(), 1);
        assert!(results[0].is_ok());

        if let Ok((mut verified_packets, revert_on_error, seq_id, max_schedule_slot)) =
            results.into_iter().next().unwrap()
        {
            let bank_forks = bank_forks.read().unwrap();
            let (result, stats) = BamReceiveAndBuffer::parse_batch(
                &mut verified_packets,
                seq_id,
                revert_on_error,
                max_schedule_slot,
                (&bank_forks.root_bank(), &bank_forks.working_bank()),
                &HashSet::new(),
                true,
                &mut stats,
            );

            assert!(result.is_err());
            assert_eq!(stats.num_dropped_on_parsing_and_sanitization, 1);
            assert!(matches!(
                result.err().unwrap(),
                Reason::DeserializationError(_)
            ));
        }
    }

    #[test]
    fn test_batch_deserialize_reject_wrong_slot() {
        let (bank_forks, mint_keypair) = test_bank_forks();
        let batch = AtomicTxnBatch {
            seq_id: 1,
            packets: vec![Packet {
                data: bincode::serialize(&transfer(
                    &mint_keypair,
                    &Pubkey::new_unique(),
                    1,
                    bank_forks.read().unwrap().root_bank().last_blockhash(),
                ))
                .unwrap()
                .into(),
                meta: None,
            }],
            max_schedule_slot: 0,
        };

        let mut stats = BamReceiveAndBufferMetrics::default();
        let (results, _batch_stats) = run_batch_verify(vec![batch], Slot::MAX, &mut stats);

        assert_eq!(results.len(), 1);
        assert!(results[0].is_err());
    }

    #[test_case::test_case(false; "implicit_programdata_locks_until_rooted")]
    #[test_case::test_case(true; "no_implicit_programdata_locks_once_rooted")]
    fn test_parse_batch_implicit_read_locks_follow_root_bank_gate(feature_active: bool) {
        let GenesisConfigInfo {
            genesis_config,
            mint_keypair,
            ..
        } = create_slow_genesis_config(u64::MAX);
        let mut bank = Bank::new_for_tests(&genesis_config);
        // Test genesis activates every feature; the gate only matters before activation.
        let feature_id = agave_feature_set::loaderv3_programdata_size_floor::id();
        if feature_active {
            bank.activate_feature(&feature_id);
        } else {
            bank.deactivate_feature(&feature_id);
        }
        let (_bank, bank_forks) = bank.wrap_with_bank_forks_for_tests();

        let recipient = Pubkey::new_unique();
        let batch = AtomicTxnBatch {
            seq_id: 1,
            packets: vec![Packet {
                data: bincode::serialize(&transfer(
                    &mint_keypair,
                    &recipient,
                    1,
                    bank_forks.read().unwrap().root_bank().last_blockhash(),
                ))
                .unwrap()
                .into(),
                meta: None,
            }],
            max_schedule_slot: Slot::MAX,
        };

        let mut stats = BamReceiveAndBufferMetrics::default();
        let (results, _batch_stats) = run_batch_verify(vec![batch], Slot::MAX, &mut stats);
        let Ok((mut verified_packets, revert_on_error, seq_id, max_schedule_slot)) =
            results.into_iter().next().unwrap()
        else {
            panic!("batch verification should succeed");
        };

        let bank_forks = bank_forks.read().unwrap();
        let (result, _stats) = BamReceiveAndBuffer::parse_batch(
            &mut verified_packets,
            seq_id,
            revert_on_error,
            max_schedule_slot,
            (&bank_forks.root_bank(), &bank_forks.working_bank()),
            &HashSet::new(),
            true,
            &mut stats,
        );
        let parsed = result.expect("batch should parse");
        let (transaction, _max_age) = &parsed.txns_max_age[0];
        let implicit_locks = transaction.implicit_read_locks();

        if feature_active {
            assert!(implicit_locks.is_empty());
        } else {
            let programdata = Pubkey::find_program_address(
                &[recipient.as_ref()],
                &solana_sdk_ids::bpf_loader_upgradeable::id(),
            )
            .0;
            assert!(implicit_locks.contains(&programdata));
        }
    }

    fn transaction_error(index: usize, reason: TransactionErrorReason) -> Reason {
        Reason::TransactionError(jito_protos::proto::bam_types::TransactionError {
            index: index as u32,
            reason: reason as i32,
        })
    }

    fn revert_on_error_packet() -> Packet {
        Packet {
            meta: Some(jito_protos::proto::bam_types::Meta {
                flags: Some(jito_protos::proto::bam_types::PacketFlags {
                    revert_on_error: true,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn parse_single_batch(
        batch: AtomicTxnBatch,
        banks: (&Bank, &Bank),
        blacklisted_accounts: &HashSet<Pubkey>,
    ) -> (Result<ParsedBatch, Reason>, ReceivingStats) {
        let mut metrics = BamReceiveAndBufferMetrics::default();
        let (results, _batch_stats) = run_batch_verify(vec![batch], Slot::MAX, &mut metrics);
        assert_eq!(results.len(), 1);
        assert!(results[0].is_ok());
        let (mut verified_packets, revert_on_error, seq_id, max_schedule_slot) =
            results.into_iter().next().unwrap().unwrap();
        BamReceiveAndBuffer::parse_batch(
            &mut verified_packets,
            seq_id,
            revert_on_error,
            max_schedule_slot,
            banks,
            blacklisted_accounts,
            true,
            &mut metrics,
        )
    }

    #[test]
    fn nonce_rotation_intake_prechecks() {
        use super::super::bam_utils::tests::{NoncePrecheckCase::*, NonceRotationFixture};
        for (case, expected) in [
            (
                StaleNonce,
                Some((1, TransactionErrorReason::BlockhashNotFound)),
            ),
            (
                UnadvanceableNonce,
                Some((1, TransactionErrorReason::BlockhashNotFound)),
            ),
            (
                MissingNonce,
                Some((1, TransactionErrorReason::BlockhashNotFound)),
            ),
            (
                InvalidNonceSize,
                Some((1, TransactionErrorReason::BlockhashNotFound)),
            ),
            (
                MalformedNonce,
                Some((1, TransactionErrorReason::BlockhashNotFound)),
            ),
            (
                WrongNonceOwner,
                Some((1, TransactionErrorReason::BlockhashNotFound)),
            ),
            (Rotation, None),
            (
                NoPrior,
                Some((0, TransactionErrorReason::BlockhashNotFound)),
            ),
            (
                Readonly,
                Some((1, TransactionErrorReason::BlockhashNotFound)),
            ),
            (
                Unrelated,
                Some((1, TransactionErrorReason::BlockhashNotFound)),
            ),
            (
                AgedRecentHashReplay,
                Some((1, TransactionErrorReason::BlockhashNotFound)),
            ),
            (
                MalformedBudget,
                Some((
                    1,
                    TransactionErrorReason::InvalidLoadedAccountsDataSizeLimit,
                )),
            ),
        ] {
            let (forks, _) = test_bank_forks();
            let root = forks.read().unwrap().root_bank();
            let bank = child_bank(&root, 1);
            let fixture = NonceRotationFixture::new(&bank);
            let batch = AtomicTxnBatch {
                seq_id: 7,
                packets: fixture
                    .transactions(&bank, case)
                    .into_iter()
                    .map(|tx| Packet {
                        data: wincode::serialize(&VersionedTransaction::from(tx))
                            .unwrap()
                            .into(),
                        meta: if matches!(case, NoPrior) {
                            None
                        } else {
                            revert_on_error_packet().meta
                        },
                    })
                    .collect(),
                max_schedule_slot: Slot::MAX,
            };
            let (result, stats) = parse_single_batch(batch, (&root, &bank), &HashSet::new());
            if let Some((index, reason)) = expected {
                assert_eq!(
                    result.err(),
                    Some(transaction_error(index, reason)),
                    "{case:?}"
                );
                assert_eq!(
                    stats.num_dropped_on_compute_budget,
                    usize::from(matches!(case, MalformedBudget))
                );
                assert_eq!(
                    stats.num_dropped_on_age,
                    usize::from(!matches!(case, MalformedBudget))
                );
            } else {
                let parsed = result.unwrap();
                assert_eq!(parsed.txns_max_age.len(), 2);
                assert!(parsed.revert_on_error);
                assert_eq!(stats.num_dropped_on_age, 0);
            }
        }
    }
}
