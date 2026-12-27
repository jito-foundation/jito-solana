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
                bam_scheduler::{MAX_PACKETS_PER_BUNDLE, bounded_histogram},
                bam_utils::{
                    convert_txn_error_to_proto, not_committed, recover_dependent_nonce_error,
                    send_result, transaction_error,
                },
                receive_and_buffer::{
                    DisconnectedError, PacketHandlingError, ReceivingStats, calculate_max_age,
                    contains_blacklisted_account, translate_sanitized_to_runtime_view,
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
        AtomicTxnBatch, DeserializationErrorReason, MultipleAtomicTxnBatch, Packet,
        SchedulingError, TransactionErrorReason, not_committed::Reason,
    },
    rayon::prelude::*,
    smallvec::SmallVec,
    solana_clock::{MAX_PROCESSING_AGE, Slot},
    solana_measure::{measure::Measure, measure_us},
    solana_message::v1::{MAX_TRANSACTION_SIZE, V1_PREFIX},
    solana_packet::PACKET_DATA_SIZE,
    solana_perf::sigverify::verify_transaction_view_signatures,
    solana_poh::poh_recorder::SharedLeaderState,
    solana_pubkey::Pubkey,
    solana_runtime::{bank::Bank, bank_forks::SharableBanks},
    solana_runtime_transaction::{
        runtime_transaction::RuntimeTransaction, transaction_meta::TransactionMeta,
    },
    solana_svm::transaction_error_metrics::TransactionErrorMetrics,
    solana_svm_transaction::svm_message::SVMMessage,
    solana_transaction::simple_vote_transaction_checker::is_simple_vote_transaction_impl,
    std::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicU8, Ordering},
        },
        time::{Duration, Instant},
    },
    tokio::sync::mpsc::Sender as TokioSender,
};

type PrevalidationResult = Result<(usize, bool, u32, u64), (Reason, u32)>;
type PacketVerificationResult = Result<SanitizedTransactionView<Bytes>, PacketVerificationError>;
type ParsedTransactions = SmallVec<
    [(RuntimeTransaction<ResolvedTransactionView<Bytes>>, MaxAge); MAX_PACKETS_PER_BUNDLE],
>;

#[derive(Debug)]
enum PacketVerificationError {
    Oversized,
    Failed,
    InvalidSignature,
    Consumed,
}

/// The reply for the first packet that failed verification, if any.
fn verification_failure(results: &[PacketVerificationResult]) -> Option<Reason> {
    results.iter().enumerate().find_map(|(index, result)| {
        Some(match result.as_ref().err()? {
            PacketVerificationError::InvalidSignature => {
                transaction_error(index, TransactionErrorReason::SignatureFailure)
            }
            _ => deserialization_error(index, DeserializationErrorReason::SanitizeError),
        })
    })
}

fn deserialization_error(index: usize, reason: DeserializationErrorReason) -> Reason {
    Reason::DeserializationError(jito_protos::proto::bam_types::DeserializationError {
        index: index as u32,
        reason: reason as i32,
    })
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
    #[cfg(test)]
    before_nonleader_receive: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    replacement_wait_receiver: crossbeam_channel::Receiver<()>,
}

struct ParsedBatch {
    pub txns_max_age: ParsedTransactions,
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
        sharable_banks: SharableBanks,
        shared_leader_state: Option<SharedLeaderState>,
        blacklisted_accounts: HashSet<Pubkey>,
    ) -> Self {
        let (parsed_batch_sender, parsed_batch_receiver) =
            crossbeam_channel::bounded::<ParsedBatch>(PARSED_BATCH_CHANNEL_CAPACITY);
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
                sharable_banks,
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
        sharable_banks: SharableBanks,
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

            let recv_info =
                Self::batch_receive_until(&bundle_receiver, &mut recv_buffer, &loop_start);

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
                    Self::select_parsing_bank(&sharable_banks, shared_leader_state.as_ref())
                {
                    break working_bank;
                }
                // Keep the received burst intact until the replacement resolves.
                #[cfg(test)]
                let _ = replacement_wait_sender.try_send(());
                std::thread::sleep(TIMEOUT);
            };
            let root_bank = sharable_banks.root();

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
            metrics.total_us += duration_us;
            recv_buffer.clear();

            let mut verification_result_offset = 0;
            for prevalidation_result in prevalidated.drain(..) {
                let result = prevalidation_result.and_then(
                    |(packet_count, revert_on_error, seq_id, max_schedule_slot)| {
                        let batch_end = verification_result_offset + packet_count;
                        let verified_batch =
                            &mut verification_results[verification_result_offset..batch_end];
                        verification_result_offset = batch_end;

                        // Every packet in the batch went through sigverify.
                        metrics.sigverify_metrics.total_packets_verified += packet_count;
                        if let Some(reason) = verification_failure(verified_batch) {
                            stats.num_dropped_on_parsing_and_sanitization += 1;
                            return Err((reason, seq_id));
                        }

                        metrics.sigverify_metrics.total_batches_verified += 1;

                        let ((parse_result, parse_stats), duration_us) =
                            measure_us!(Self::parse_batch(
                                verified_batch,
                                (&root_bank, &working_bank),
                                &blacklisted_accounts,
                                bank_checks_enabled,
                                &mut metrics,
                            ));
                        stats.accumulate(parse_stats);
                        metrics.total_us += duration_us;
                        let parsed_batch = ParsedBatch {
                            txns_max_age: parse_result.map_err(|reason| (reason, seq_id))?,
                            revert_on_error,
                            max_schedule_slot,
                            seq_id,
                        };
                        if parsed_batch_sender.try_send(parsed_batch).is_err() {
                            stats.num_dropped_on_capacity += 1;
                            metrics.parsed_queue_full += 1;
                            let reason = SchedulingError::ContainerFull as i32;
                            return Err((Reason::SchedulingError(reason), seq_id));
                        }
                        Ok(())
                    },
                );

                if let Err((reason, seq_id)) = result {
                    send_result(&response_sender, seq_id, not_committed(reason));
                }
            }
            debug_assert_eq!(verification_result_offset, verification_results.len());
            verification_results.clear();
            metrics.parsed_queue_max_len = metrics
                .parsed_queue_max_len
                .max(parsed_batch_sender.len() as u64);
        }
    }

    /// Returns `None` only while a retained working bank is being replaced.
    fn select_parsing_bank(
        sharable_banks: &SharableBanks,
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
        Some((sharable_banks.working(), shared_leader_state.is_none()))
    }

    fn send_scheduling_error_txn_batch_result(&self, seq_id: u32, error: SchedulingError) {
        let reason = Reason::SchedulingError(error as i32);
        send_result(&self.response_sender, seq_id, not_committed(reason));
    }

    fn should_buffer_batches(&self) -> bool {
        self.shared_leader_state
            .as_ref()
            .is_some_and(|shared_leader_state| shared_leader_state.load().bank_slot().is_some())
    }

    fn parse_batch(
        verified_batch: &mut [PacketVerificationResult],
        (root_bank, working_bank): (&Bank, &Bank),
        blacklisted_accounts: &HashSet<Pubkey>,
        bank_checks_enabled: bool,
        metrics: &mut BamReceiveAndBufferMetrics,
    ) -> (Result<ParsedTransactions, Reason>, ReceivingStats) {
        let mut stats = ReceivingStats::default();
        let alt_resolved_slot = root_bank.slot();
        let sanitized_epoch = root_bank.epoch();
        let transaction_account_lock_limits = working_bank.get_transaction_account_lock_limits();
        let mut txns_max_age: ParsedTransactions = SmallVec::with_capacity(verified_batch.len());

        // Checks mirror `precheck_transaction` in receive_and_buffer.rs. Checks 0-3 stop at the
        // first failure. Checks 4-6 then run in order on the transactions that passed, with one
        // bank call for the batch, so the earliest failing transaction is still reported.
        let mut failure = None;
        let mut failure_stats = ReceivingStats::default();
        for (index, verified_packet) in verified_batch.iter_mut().enumerate() {
            let Ok(view) =
                core::mem::replace(verified_packet, Err(PacketVerificationError::Consumed))
            else {
                unreachable!("signature failures are handled before parsing");
            };

            // Check 0: Reject vote transactions
            if is_simple_vote_transaction_impl(
                view.signatures(),
                matches!(view.version(), TransactionVersion::Legacy),
                view.program_instructions_iter().map(|(id, _)| id),
            ) {
                failure_stats.num_dropped_on_parsing_and_sanitization = 1;
                failure = Some(deserialization_error(
                    index,
                    DeserializationErrorReason::VoteTransactionFailure,
                ));
                break;
            }

            // Checks 1-2: Load runtime metadata and addresses, then validate account locks.
            let account_limit = match view.version() {
                TransactionVersion::Legacy => transaction_account_lock_limits.legacy,
                TransactionVersion::V0 => transaction_account_lock_limits.v0,
                TransactionVersion::V1 => transaction_account_lock_limits.v1,
            };
            let too_many_accounts = usize::from(view.total_num_accounts()) > account_limit;
            // Load the addresses here because the translation doesn't say why a lookup failed. It
            // rejects too many accounts before looking any up.
            let (result, duration_us) = measure_us!(
                (!too_many_accounts)
                    .then(|| root_bank.load_addresses_for_view(&view))
                    .transpose()
                    .map(|addresses| translate_sanitized_to_runtime_view(
                        view,
                        root_bank,
                        transaction_account_lock_limits,
                        addresses,
                    ))
            );
            metrics.resolution_us += duration_us;
            let result = match result {
                Ok(result) => result,
                Err(err) => {
                    failure_stats.num_dropped_on_parsing_and_sanitization = 1;
                    let reason = convert_txn_error_to_proto(err.into());
                    failure = Some(transaction_error(index, reason));
                    break;
                }
            };
            let (view, deactivation_slot) = match result {
                Ok(translated) => translated,
                // Lock validation fails on too many accounts or on duplicate ones.
                Err(PacketHandlingError::LockValidation) => {
                    failure_stats.num_dropped_on_lock_validation = 1;
                    let reason = if too_many_accounts {
                        TransactionErrorReason::TooManyAccountLocks
                    } else {
                        TransactionErrorReason::AccountLoadedTwice
                    };
                    failure = Some(transaction_error(index, reason));
                    break;
                }
                Err(_) => {
                    failure_stats.num_dropped_on_parsing_and_sanitization = 1;
                    failure = Some(deserialization_error(
                        index,
                        DeserializationErrorReason::SanitizeError,
                    ));
                    break;
                }
            };

            // Check 3: Ensure the compute budget limits are valid
            let (result, duration_us) =
                measure_us!(view.transaction_configuration(&working_bank.feature_set));
            metrics.fee_budget_extraction_us += duration_us;
            if let Err(err) = result {
                failure_stats.num_dropped_on_compute_budget = 1;
                failure = Some(transaction_error(index, convert_txn_error_to_proto(err)));
                break;
            }

            let max_age = calculate_max_age(sanitized_epoch, deactivation_slot, alt_resolved_slot);
            txns_max_age.push((view, max_age));
        }

        // Fork-dependent checks wait for resolution. The scheduler and worker validate
        // held batches against the resolved bank before execution.
        let txns: SmallVec<[_; MAX_PACKETS_PER_BUNDLE]> =
            txns_max_age.iter().map(|(tx, _)| tx).collect();
        let (check_results, duration_us) =
            measure_us!(if bank_checks_enabled && !txns.is_empty() {
                let lock_results =
                    SmallVec::<[_; MAX_PACKETS_PER_BUNDLE]>::from_elem(Ok(()), txns.len());
                working_bank
                    .check_transactions_external::<RuntimeTransaction<_>>(
                        &txns,
                        &lock_results,
                        MAX_PROCESSING_AGE,
                        false,
                        &mut TransactionErrorMetrics::default(),
                    )
                    .0
            } else {
                Vec::new()
            });
        metrics.check_transactions_us += duration_us;
        for (index, &view) in txns.iter().enumerate() {
            if let Some(result) = check_results.get(index) {
                // Check 4: Ensure valid blockhash and blockhash is not too old
                // Prevalidation permits multiple transactions only in an atomic bundle.
                let result = recover_dependent_nonce_error(
                    working_bank,
                    view,
                    txns[..index].iter().copied(),
                    result.as_ref().map(|_| ()).map_err(Clone::clone),
                );
                if let Err(err) = result {
                    let reason = convert_txn_error_to_proto(err);
                    if reason == TransactionErrorReason::AlreadyProcessed {
                        stats.num_dropped_on_already_processed += 1;
                    } else {
                        stats.num_dropped_on_age += 1;
                    }
                    return (Err(transaction_error(index, reason)), stats);
                }

                // Check 5: Ensure the seed fee payer has enough to pay for transaction fees.
                // Downstream fee payers may be funded by earlier transactions in the same bundle.
                if index == 0 {
                    let (result, duration_us) = measure_us!(Consumer::check_fee_payer_unlocked(
                        working_bank,
                        view,
                        &mut TransactionErrorMetrics::default(),
                    ));
                    metrics.fee_payer_check_us += duration_us;
                    if let Err(err) = result {
                        let reason = convert_txn_error_to_proto(err);
                        stats.num_dropped_on_fee_payer += 1;
                        return (Err(transaction_error(index, reason)), stats);
                    }
                }
            }

            // Check 6: Ensure none of the accounts touch blacklisted accounts
            let (is_blacklisted, duration_us) = measure_us!(contains_blacklisted_account(
                view.account_keys().iter(),
                blacklisted_accounts
            ));
            metrics.blacklist_check_us += duration_us;
            if is_blacklisted {
                stats.num_dropped_on_filter_key += 1;
                return (
                    Err(deserialization_error(
                        index,
                        DeserializationErrorReason::FilterFailure,
                    )),
                    stats,
                );
            }
        }

        if let Some(reason) = failure {
            return (Err(reason), failure_stats);
        }
        drop(txns);
        (Ok(txns_max_age), stats)
    }

    fn batch_receive_until(
        bundle_receiver: &crossbeam_channel::Receiver<MultipleAtomicTxnBatch>,
        recv_buffer: &mut Vec<MultipleAtomicTxnBatch>,
        &start: &Instant,
    ) -> Result<usize, RecvTimeoutError> {
        let batches = bundle_receiver.recv_timeout(TIMEOUT)?;
        let mut num_atomic_txn_batches_received = batches.batches.len();
        let mut channel_messages_received = 1;
        recv_buffer.push(batches);

        while num_atomic_txn_batches_received < ATOMIC_TXN_BATCH_BURST {
            let Ok(next_batches) = bundle_receiver.try_recv() else {
                break;
            };
            num_atomic_txn_batches_received += next_batches.batches.len();
            recv_buffer.push(next_batches);
            channel_messages_received += 1;
            if channel_messages_received % 8 == 1 && start.elapsed() > TIMEOUT {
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
                let seq_id = atomic_txn_batch.seq_id;
                match Self::prevalidate_batch(atomic_txn_batch, current_slot) {
                    Ok(revert_on_error) => {
                        let batch_packet_count = atomic_txn_batch.packets.len();
                        packet_count += batch_packet_count;
                        prevalidated.push(Ok((
                            batch_packet_count,
                            revert_on_error,
                            seq_id,
                            atomic_txn_batch.max_schedule_slot,
                        )));
                    }
                    Err(reason) => {
                        stats.num_dropped_without_parsing += 1;
                        prevalidated.push(Err((reason, seq_id)));
                    }
                }
            }
        }

        (stats, packet_count)
    }

    /// Returns the batch's `revert_on_error` flag.
    fn prevalidate_batch(batch: &AtomicTxnBatch, current_slot: Slot) -> Result<bool, Reason> {
        if batch.max_schedule_slot < current_slot {
            return Err(Reason::SchedulingError(
                SchedulingError::OutsideLeaderSlot as i32,
            ));
        }
        if batch.packets.is_empty() {
            return Err(deserialization_error(0, DeserializationErrorReason::Empty));
        }
        if batch.packets.len() > MAX_PACKETS_PER_BUNDLE {
            return Err(deserialization_error(
                0,
                DeserializationErrorReason::SanitizeError,
            ));
        }
        // Partial commits cannot be represented by a batch-wide BAM response.
        batch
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
            .filter(|&revert| revert || batch.packets.len() == 1)
            .ok_or_else(|| deserialization_error(0, DeserializationErrorReason::InconsistentBundle))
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
                    let Ok(view) = SanitizedTransactionView::try_new_sanitized(data) else {
                        return Err(PacketVerificationError::Failed);
                    };
                    if !verify_transaction_view_signatures(&view) {
                        return Err(PacketVerificationError::InvalidSignature);
                    }
                    Ok(view)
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
        metrics.sigverify_metrics.total_verify_time_us += verify_packet_batch_time_us.as_us();
        metrics.sigverify_metrics.oversized_packets += verification_results
            .iter()
            .filter(|result| matches!(result, Err(PacketVerificationError::Oversized)))
            .count();

        stats
    }
}

// nomenclature taken from the agave versions of these constants
const ATOMIC_TXN_BATCH_BURST: usize = 128;
// Parsed batches waiting for the scheduler, bounded separately from its transaction container.
// It holds several times the most batches BAM sends one validator in a slot. crossbeam
// preallocates every ~3 KB entry (~30 MB). When full, the parser rejects with ContainerFull,
// which BAM retries in the next slot.
const PARSED_BATCH_CHANNEL_CAPACITY: usize = 10_240;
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
                if let Some(batch) = container.get_batch(next_batch_id.id) {
                    self.send_scheduling_error_txn_batch_result(
                        batch.seq_id,
                        SchedulingError::OutsideLeaderSlot,
                    );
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
                match self.parsed_batch_receiver.recv_deadline(deadline) {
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
                self.send_scheduling_error_txn_batch_result(
                    batch.seq_id,
                    SchedulingError::OutsideLeaderSlot,
                );
                stats.num_dropped_without_parsing += 1;
                continue;
            }
            let bam_state = BamConnectionState::from(self.bam_enabled.load(Ordering::Acquire));
            if matches!(
                bam_state,
                BamConnectionState::Disconnected | BamConnectionState::Connecting
            ) {
                stats.num_dropped_without_parsing += 1;
            } else if container
                .insert_new_batch(
                    batch.txns_max_age,
                    batch.revert_on_error,
                    batch.max_schedule_slot,
                    batch.seq_id,
                )
                .is_none()
            {
                stats.num_dropped_on_capacity += 1;
                self.send_scheduling_error_txn_batch_result(
                    batch.seq_id,
                    SchedulingError::ContainerFull,
                );
            } else {
                stats.num_buffered += 1;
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
    /// Sanitization, address loading and account-lock validation.
    resolution_us: u64,
    fee_budget_extraction_us: u64,
    check_transactions_us: u64,
    fee_payer_check_us: u64,
    blacklist_check_us: u64,
    /// Batches rejected because the parsed queue was full (also in `num_dropped_on_capacity`).
    parsed_queue_full: u64,
    /// Deepest the parsed queue got after a parser pass in this interval.
    parsed_queue_max_len: u64,
    pub sigverify_metrics: SigverifyMetrics,
}

impl BamReceiveAndBufferMetrics {
    fn has_data(&self) -> bool {
        // The parse sub-timers are measured inside `total_us`.
        self.total_us > 0
            || self.parsed_queue_full > 0
            || self.parsed_queue_max_len > 0
            || self.sigverify_metrics.has_data()
    }

    fn report(&mut self) {
        if !self.has_data() {
            return;
        }

        datapoint_info!(
            "bam-receive-and-buffer",
            ("total_us", self.total_us, i64),
            ("resolution_us", self.resolution_us, i64),
            (
                "fee_budget_extraction_us",
                self.fee_budget_extraction_us,
                i64
            ),
            ("check_transactions_us", self.check_transactions_us, i64),
            ("fee_payer_check_us", self.fee_payer_check_us, i64),
            ("blacklist_check_us", self.blacklist_check_us, i64),
            ("parsed_queue_full", self.parsed_queue_full, i64),
            ("parsed_queue_max_len", self.parsed_queue_max_len, i64),
        );
        self.sigverify_metrics.report();
        *self = Self::default();
    }
}

// Bounded so rebuilding the histograms on every 20 ms report stays cheap; larger samples clamp.
const VERIFY_US_PER_PACKET_MAX: u64 = 100_000;
const BATCH_PACKETS_LEN_MAX: u64 = 1_024;

struct SigverifyMetrics {
    pub verify_batches_pp_us_hist: Histogram,
    pub batch_packets_len_hist: Histogram,
    pub total_verify_time_us: u64,
    pub total_packets_verified: usize,
    pub total_batches_verified: usize,
    pub oversized_packets: usize,
}

impl Default for SigverifyMetrics {
    fn default() -> Self {
        Self {
            verify_batches_pp_us_hist: bounded_histogram(VERIFY_US_PER_PACKET_MAX),
            batch_packets_len_hist: bounded_histogram(BATCH_PACKETS_LEN_MAX),
            total_verify_time_us: 0,
            total_packets_verified: 0,
            total_batches_verified: 0,
            oversized_packets: 0,
        }
    }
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

        let verify_us = |p| self.verify_batches_pp_us_hist.percentile(p).unwrap_or(0);
        let packets_len = |p| self.batch_packets_len_hist.percentile(p).unwrap_or(0);
        datapoint_info!(
            "bam-receive-and-buffer_sigverify-stats",
            ("total_verify_time_us", self.total_verify_time_us, i64),
            ("total_packets_verified", self.total_packets_verified, i64),
            ("total_batches_verified", self.total_batches_verified, i64),
            ("oversized", self.oversized_packets, i64),
            ("verify_batches_pp_us_p50", verify_us(50.0), i64),
            ("verify_batches_pp_us_p75", verify_us(75.0), i64),
            ("verify_batches_pp_us_p90", verify_us(90.0), i64),
            ("verify_batches_pp_us_p99", verify_us(99.0), i64),
            ("batch_packets_len_p50", packets_len(50.0), i64),
            ("batch_packets_len_p75", packets_len(75.0), i64),
            ("batch_packets_len_p90", packets_len(90.0), i64),
            ("batch_packets_len_p99", packets_len(99.0), i64),
        );
    }

    pub fn increment_verify_batches_pp_us(&mut self, us: u64, packet_count: usize) {
        if packet_count > 0 {
            let per_packet_us = (us as f64 / packet_count as f64).round() as u64;
            self.verify_batches_pp_us_hist
                .increment(per_packet_us.min(VERIFY_US_PER_PACKET_MAX))
                .unwrap();
        }
    }

    pub fn increment_batch_packets_len(&mut self, packet_count: usize) {
        if packet_count > 0 {
            self.batch_packets_len_hist
                .increment((packet_count as u64).min(BATCH_PACKETS_LEN_MAX))
                .unwrap();
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use {
        super::*,
        crate::{
            bam_dependencies::BamConnectionState,
            banking_stage::{
                tests::create_slow_genesis_config,
                transaction_scheduler::transaction_state_container::StateContainer,
            },
        },
        agave_feature_set::{
            increase_tx_v1_account_lock_limit_96, increase_tx_v1_account_lock_limit_128,
        },
        ahash::HashSetExt,
        crossbeam_channel::unbounded,
        jito_protos::proto::bam_types::{
            AtomicTxnBatchResult, NotCommitted, atomic_txn_batch_result,
        },
        solana_account::AccountSharedData,
        solana_address_lookup_table_interface::state::{AddressLookupTable, LookupTableMeta},
        solana_compute_budget_interface::ComputeBudgetInstruction,
        solana_hash::Hash,
        solana_instruction::Instruction,
        solana_keypair::Keypair,
        solana_leader_schedule::SlotLeader,
        solana_ledger::genesis_utils::GenesisConfigInfo,
        solana_message::{AddressLookupTableAccount, Message, VersionedMessage, v0, v1},
        solana_poh::poh_recorder::LeaderState,
        solana_pubkey::Pubkey,
        solana_runtime::{bank::Bank, bank_forks::BankForks},
        solana_runtime_transaction::transaction_with_meta::TransactionWithMeta,
        solana_signature::SIGNATURE_BYTES,
        solana_signer::Signer,
        solana_system_transaction::transfer,
        solana_transaction::{Transaction, versioned::VersionedTransaction},
        std::{
            borrow::Cow,
            sync::{RwLock, atomic::AtomicU8},
        },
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

    pub(crate) fn child_bank(parent: &Arc<Bank>, slot: Slot) -> Arc<Bank> {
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

    pub(crate) fn large_v1_transfer_transaction(
        payer: &Keypair,
        blockhash: Hash,
    ) -> VersionedTransaction {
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

    fn transfer_packet(payer: &Keypair, recipient: &Pubkey, bank: &Bank) -> Packet {
        let transaction = transfer(payer, recipient, 1, bank.last_blockhash());
        Packet {
            data: wincode::serialize(&transaction).unwrap().into(),
            meta: None,
        }
    }

    pub(crate) fn transfer_batch(payer: &Keypair, bank: &Bank, seq_id: u32) -> AtomicTxnBatch {
        AtomicTxnBatch {
            seq_id,
            packets: vec![transfer_packet(payer, &Pubkey::new_unique(), bank)],
            max_schedule_slot: Slot::MAX,
        }
    }

    pub(crate) fn set_leader_bank(state: &mut SharedLeaderState, bank: Option<Arc<Bank>>) {
        state.store(Arc::new(LeaderState::new(bank, None)));
    }

    pub(crate) fn send_batches(
        sender: &crossbeam_channel::Sender<MultipleAtomicTxnBatch>,
        batches: impl IntoIterator<Item = AtomicTxnBatch>,
    ) {
        let batches = batches.into_iter().collect();
        sender
            .send(MultipleAtomicTxnBatch {
                batches,
                ..Default::default()
            })
            .unwrap();
    }

    /// Returns the seq_id and reason of a `NotCommitted` batch result.
    fn unwrap_not_committed(response: BamOutboundMessage) -> (u32, Reason) {
        let BamOutboundMessage::AtomicTxnBatchResult(AtomicTxnBatchResult {
            seq_id,
            result:
                Some(atomic_txn_batch_result::Result::NotCommitted(NotCommitted {
                    reason: Some(reason),
                })),
        }) = response
        else {
            panic!("expected a NotCommitted batch result");
        };
        (seq_id, reason)
    }

    pub(crate) fn next_not_committed(
        responses: &mut tokio::sync::mpsc::Receiver<BamOutboundMessage>,
    ) -> (u32, Reason) {
        unwrap_not_committed(responses.try_recv().expect("a result should be queued"))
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
        BamReceiveAndBuffer,
        TransactionStateContainer<RuntimeTransaction<ResolvedTransactionView<Bytes>>>,
        tokio::sync::mpsc::Receiver<BamOutboundMessage>,
    ) {
        let (response_sender, response_receiver) =
            tokio::sync::mpsc::channel::<BamOutboundMessage>(100);
        let receive_and_buffer = BamReceiveAndBuffer::new(
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU8::new(BamConnectionState::Connected as u8)),
            receiver,
            response_sender,
            bank_forks.read().unwrap().sharable_banks(),
            shared_leader_state,
            blacklisted_accounts,
        );
        let container = TransactionStateContainer::with_capacity(100);
        (receive_and_buffer, container, response_receiver)
    }

    fn verify_container<Tx: TransactionWithMeta>(
        container: &mut impl StateContainer<Tx>,
        expected_length: usize,
    ) {
        for _ in 0..expected_length {
            let id = container.pop().expect("expected queued batch");
            let batch = container.get_batch(id.id).expect("batch must exist");
            for id in &batch.transaction_ids {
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
                        if let Some(reason) = verification_failure(&batch_results) {
                            return Err((reason, seq_id));
                        }
                        Ok((batch_results, revert_on_error, seq_id, max_schedule_slot))
                    },
                )
            })
            .collect();
        (results, stats)
    }

    /// Verifies a batch that must pass sigverify, then parses it like `run_parsing`.
    fn parse_single_batch(
        batch: AtomicTxnBatch,
        banks: (&Bank, &Bank),
        blacklisted_accounts: &HashSet<Pubkey>,
        bank_checks_enabled: bool,
    ) -> (Result<ParsedBatch, Reason>, ReceivingStats) {
        let mut metrics = BamReceiveAndBufferMetrics::default();
        let (results, _batch_stats) = run_batch_verify(vec![batch], Slot::MAX, &mut metrics);
        assert_eq!(results.len(), 1);
        assert!(results[0].is_ok());
        let (mut verified_packets, revert_on_error, seq_id, max_schedule_slot) =
            results.into_iter().next().unwrap().unwrap();
        let (result, stats) = BamReceiveAndBuffer::parse_batch(
            &mut verified_packets,
            banks,
            blacklisted_accounts,
            bank_checks_enabled,
            &mut metrics,
        );
        let result = result.map(|txns_max_age| ParsedBatch {
            txns_max_age,
            revert_on_error,
            max_schedule_slot,
            seq_id,
        });
        (result, stats)
    }

    #[test]
    fn test_batch_verify_tx_v1_size_boundaries() {
        // Batch verify only sanitizes and sigverifies, so no bank is needed.
        let (payer, blockhash) = (Keypair::new(), Hash::new_unique());
        let v1 = |size| {
            wincode::serialize(&v1_transaction_with_wire_size(&payer, blockhash, size)).unwrap()
        };
        for (data, verifies) in [
            (v1(PACKET_DATA_SIZE), true),
            (v1(PACKET_DATA_SIZE + 1), true),
            (v1(MAX_TRANSACTION_SIZE), true),
            (v1(MAX_TRANSACTION_SIZE + 1), false),
            // Only v1 may exceed the legacy packet limit.
            (vec![0; PACKET_DATA_SIZE + 1], false),
        ] {
            let size = data.len();
            let mut metrics = BamReceiveAndBufferMetrics::default();
            let (results, _batch_stats) = run_batch_verify(
                vec![batch_with_packet_data(data.into())],
                Slot::MAX,
                &mut metrics,
            );
            assert_eq!(results[0].is_ok(), verifies, "{size}-byte packet");
            assert_eq!(
                metrics.sigverify_metrics.oversized_packets,
                usize::from(!verifies),
                "{size}-byte packet"
            );
        }
    }

    #[test]
    fn test_bam_metrics_has_data_uses_sigverify_activity() {
        let mut metrics = BamReceiveAndBufferMetrics::default();

        metrics.sigverify_metrics.oversized_packets = 1;
        assert!(metrics.has_data());

        // Samples above the range clamp to it; a dropped sample would make maximum() fail.
        let sigverify = &mut metrics.sigverify_metrics;
        sigverify.increment_verify_batches_pp_us(u64::MAX, 1);
        sigverify.increment_batch_packets_len(usize::MAX);
        let verify_max = sigverify.verify_batches_pp_us_hist.maximum();
        assert_eq!(verify_max, Ok(VERIFY_US_PER_PACKET_MAX));
        let len_max = sigverify.batch_packets_len_hist.maximum();
        assert_eq!(len_max, Ok(BATCH_PACKETS_LEN_MAX));
    }

    #[test]
    fn test_parsed_queue_overflow_and_shutdown() {
        const CAPACITY: usize = 8;
        let (bank_forks, mint) = test_bank_forks();
        let bank = bank_forks.read().unwrap().working_bank();
        let (sender, raw_receiver) = unbounded();
        let (parsed_batch_sender, parsed_batches) = crossbeam_channel::bounded(CAPACITY);
        let (response_sender, mut responses) = tokio::sync::mpsc::channel(100);
        let shutdown = Arc::new(AtomicBool::new(false));
        let parser = std::thread::spawn({
            let shutdown = shutdown.clone();
            let sharable_banks = bank_forks.read().unwrap().sharable_banks();
            move || {
                BamReceiveAndBuffer::run_parsing(
                    Arc::new(AtomicBool::new(false)),
                    shutdown,
                    raw_receiver,
                    parsed_batch_sender,
                    unbounded().0,
                    response_sender,
                    sharable_banks,
                    None,
                    HashSet::new(),
                    crossbeam_channel::bounded(1).0,
                )
            }
        });
        send_batches(
            &sender,
            (0..=CAPACITY).map(|seq_id| transfer_batch(&mint, &bank, seq_id as u32)),
        );

        let deadline = Instant::now() + Duration::from_secs(30);
        let response = loop {
            match responses.try_recv() {
                Ok(response) => break response,
                Err(_) if Instant::now() < deadline => std::thread::sleep(TIMEOUT),
                Err(err) => panic!("parser did not reject the overflow batch: {err:?}"),
            }
        };
        assert_eq!(
            unwrap_not_committed(response),
            (
                CAPACITY as u32,
                Reason::SchedulingError(SchedulingError::ContainerFull as i32)
            )
        );
        // The parser must stop even while the queue is full and ingress is connected.
        shutdown.store(true, Ordering::Relaxed);
        while !parser.is_finished() {
            assert!(Instant::now() < deadline, "parser did not stop on shutdown");
            std::thread::sleep(TIMEOUT);
        }
        parser.join().unwrap();
        assert_eq!(
            parsed_batches
                .try_iter()
                .map(|batch| batch.seq_id)
                .collect::<Vec<_>>(),
            (0..CAPACITY as u32).collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_receive_pass_is_bounded_and_preserves_fifo() {
        let (bank_forks, mint) = test_bank_forks();
        let bank = bank_forks.read().unwrap().working_bank();
        let (sender, raw_receiver) = unbounded();
        let (mut receiver, _, _) =
            setup_bam_receive_and_buffer(raw_receiver, bank_forks, None, HashSet::new());
        assert_eq!(
            receiver.parsed_batch_receiver.capacity(),
            Some(PARSED_BATCH_CHANNEL_CAPACITY)
        );
        send_batches(
            &sender,
            (0..=ATOMIC_TXN_BATCH_BURST).map(|seq_id| transfer_batch(&mint, &bank, seq_id as u32)),
        );
        receiver.wait_for_parsed_batches(ATOMIC_TXN_BATCH_BURST + 1);
        let mut container =
            TransactionStateContainer::with_capacity(2 * (ATOMIC_TXN_BATCH_BURST + 1));

        let decision = BufferedPacketsDecision::Consume(bank);
        let stats = receiver
            .receive_and_buffer_packets(&mut container, &decision)
            .unwrap();
        assert_eq!(container.queue_size(), ATOMIC_TXN_BATCH_BURST);
        assert_eq!(stats.num_buffered, ATOMIC_TXN_BATCH_BURST);
        assert_eq!(receiver.parsed_batch_receiver.len(), 1);

        let stats = receiver
            .receive_and_buffer_packets(&mut container, &decision)
            .unwrap();
        assert_eq!(stats.num_buffered, 1);
        let seq_ids = (0..=ATOMIC_TXN_BATCH_BURST)
            .map(|_| {
                let id = container.pop().unwrap();
                container.get_batch(id.id).unwrap().seq_id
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
                let mut shared = SharedLeaderState::new(None);
                set_leader_bank(&mut shared, Some(replacement.clone()));
                let (mut receiver, mut container, mut responses) = setup_bam_receive_and_buffer(
                    receiver,
                    bank_forks,
                    Some(shared.clone()),
                    HashSet::new(),
                );
                // Prepare real parsed work synchronously: this test controls delivery at
                // the receiver boundary, without a deadline on instrumented sigverify.
                let batches = (70_001..=70_002)
                    .map(|seq_id| {
                        let batch = transfer_batch(&mint, &replacement, seq_id);
                        parse_single_batch(batch, (&root, &replacement), &HashSet::new(), true)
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
                    seq_ids.push(container.get_batch(id.id).unwrap().seq_id);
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
        // Like BankForks::clear_bank(), drop the replaced bank's slot before replacing it.
        root.mark_banks_removed(&[(old_bank.slot(), old_bank.bank_id())]);
        root.clear_slot_signatures(old_bank.slot());
        let bank = child_bank(&root, 1);
        bank.register_unique_recent_blockhash_for_test();
        assert_eq!(old_bank.slot(), bank.slot());
        assert_ne!(old_bank.bank_id(), bank.bank_id());
        let mut shared = SharedLeaderState::new(None);
        let parsing_state = shared.clone();
        let sharable_banks = bank_forks.read().unwrap().sharable_banks();
        let select = || {
            BamReceiveAndBuffer::select_parsing_bank(&sharable_banks, Some(&parsing_state))
                .map(|(bank, _)| bank)
        };
        let (mut receiver, mut container, mut responses) = setup_bam_receive_and_buffer(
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
            send_batches(&sender, [transfer_batch(&mint, &bank, 1)]);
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
            assert_eq!(
                next_not_committed(&mut responses).1,
                Reason::SchedulingError(SchedulingError::OutsideLeaderSlot as i32)
            );
        }
        container = TransactionStateContainer::with_capacity(0);
        send_batches(&sender, [transfer_batch(&mint, &root, 1)]);
        receiver.wait_for_parsed_batches(1);
        let stats = receiver
            .receive_and_buffer_packets(&mut container, &BufferedPacketsDecision::Hold)
            .unwrap();
        assert_eq!(stats.num_dropped_on_capacity, 1);
        assert_eq!(
            next_not_committed(&mut responses).1,
            Reason::SchedulingError(SchedulingError::ContainerFull as i32)
        );
    }

    #[test]
    fn test_receive_and_buffer_invalid_packet() {
        let (bank_forks, _mint_keypair) = test_bank_forks();
        let (sender, receiver) = unbounded();
        let (mut receive_and_buffer, mut container, mut response_receiver) =
            setup_bam_receive_and_buffer(receiver, bank_forks.clone(), None, HashSet::new());

        send_batches(&sender, [batch_with_packet_data(Bytes::new())]);

        let ReceivingStats { num_received, .. } = receive_and_buffer
            .receive_and_buffer_packets(&mut container, &BufferedPacketsDecision::Hold)
            .unwrap();

        assert_eq!(num_received, 0);
        verify_container(&mut container, 0);
        let (seq_id, reason) = unwrap_not_committed(response_receiver.blocking_recv().unwrap());
        assert_eq!(seq_id, 1);
        assert!(matches!(reason, Reason::DeserializationError(_)));
    }

    #[test]
    fn test_receive_and_buffer_accepts_large_v1_when_feature_active() {
        let (bank_forks, mint_keypair) = test_bank_forks();
        let (sender, receiver) = unbounded();
        let (mut receive_and_buffer, mut container, mut response_receiver) =
            setup_bam_receive_and_buffer(receiver, bank_forks.clone(), None, HashSet::new());
        let transaction = large_v1_transfer_transaction(
            &mint_keypair,
            bank_forks.read().unwrap().root_bank().last_blockhash(),
        );
        send_batches(&sender, [batch_with_transaction(&transaction)]);

        receive_and_buffer.wait_for_parsed_batches(1);
        receive_and_buffer
            .receive_and_buffer_packets(&mut container, &BufferedPacketsDecision::Hold)
            .unwrap();

        verify_container(&mut container, 1);
        assert!(response_receiver.try_recv().is_err());
    }

    #[test]
    fn test_batch_deserialize_fee_payer_doesnt_exist() {
        let (bank_forks, _) = test_bank_forks();
        let bank = bank_forks.read().unwrap().root_bank();
        let batch = transfer_batch(&Keypair::new(), &bank, 1);

        let (result, stats) = parse_single_batch(batch, (&bank, &bank), &HashSet::new(), true);

        assert!(matches!(result, Err(Reason::TransactionError(_))));
        assert_eq!(stats.num_dropped_on_fee_payer, 1);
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
        let shared = SharedLeaderState::new(None);

        // BCL has inserted the provisional bank into BankForks, but has not yet
        // called set_bank_and_send_slot_start(..., false).
        let sharable_banks = bank_forks.read().unwrap().sharable_banks();
        let (selected, enabled) =
            BamReceiveAndBuffer::select_parsing_bank(&sharable_banks, Some(&shared)).unwrap();
        assert!(Arc::ptr_eq(&selected, &provisional));
        let (without_shared, checks_without_shared) =
            BamReceiveAndBuffer::select_parsing_bank(&sharable_banks, None).unwrap();
        assert!(Arc::ptr_eq(&without_shared, &provisional));
        let parse = |bank: &Bank, checks| {
            let batch = batch_with_transaction(&transaction.clone().into());
            parse_single_batch(batch, (&root, bank), &HashSet::new(), checks)
        };
        assert!(parse(&selected, enabled).0.is_ok());
        let (result, stats) = parse(&without_shared, checks_without_shared);
        assert!(matches!(
            result,
            Err(Reason::TransactionError(error))
                if error.reason == TransactionErrorReason::AlreadyProcessed as i32
        ));
        assert_eq!(stats.num_dropped_on_already_processed, 1);
        assert_eq!(stats.num_dropped_on_age, 0);

        // Like BankForks::clear_bank(), drop the provisional bank's slot before replacing it.
        bank_forks
            .write()
            .unwrap()
            .clear_bank(provisional.slot(), false);
        let replacement = child_bank(&root, 4);
        assert!(parse(&replacement, true).0.is_ok());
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
        let mut shared = SharedLeaderState::new(None);
        shared.store(Arc::new(LeaderState::new_with_atomic_batches_enabled(
            Some(bank.clone()),
            None,
            false,
        )));
        let sharable_banks = bank_forks.read().unwrap().sharable_banks();
        let (selected_bank, bank_checks_enabled) =
            BamReceiveAndBuffer::select_parsing_bank(&sharable_banks, Some(&shared)).unwrap();
        assert!(Arc::ptr_eq(&selected_bank, &bank));
        assert!(!bank_checks_enabled);
        shared.load().enable_atomic_batches();
        // Resolution after selection cannot change the policy captured for this bank.
        assert!(!bank_checks_enabled);
        assert!(
            BamReceiveAndBuffer::select_parsing_bank(&sharable_banks, Some(&shared))
                .unwrap()
                .1
        );

        let root = bank_forks.read().unwrap().root_bank();
        for bank_checks_enabled in [false, true] {
            for transaction in &transactions {
                let batch = batch_with_transaction(&transaction.clone().into());
                let (result, _) = parse_single_batch(
                    batch,
                    (&root, &selected_bank),
                    &HashSet::new(),
                    bank_checks_enabled,
                );
                assert_eq!(result.is_err(), bank_checks_enabled);
            }
        }
    }

    #[test]
    fn test_batch_deserialize_seeded_later_fee_payer() {
        let (bank_forks, mint_keypair) = test_bank_forks();
        let later_fee_payer = Keypair::new();
        let bank = bank_forks.read().unwrap().root_bank();
        let batch = AtomicTxnBatch {
            seq_id: 1,
            packets: vec![
                Packet {
                    meta: revert_on_error_packet().meta,
                    ..transfer_packet(&mint_keypair, &later_fee_payer.pubkey(), &bank)
                },
                Packet {
                    meta: revert_on_error_packet().meta,
                    ..transfer_packet(&later_fee_payer, &Pubkey::new_unique(), &bank)
                },
            ],
            max_schedule_slot: Slot::MAX,
        };

        let (result, stats) = parse_single_batch(batch, (&bank, &bank), &HashSet::new(), true);

        assert_eq!(stats.num_dropped_on_fee_payer, 0);
        assert_eq!(result.unwrap().txns_max_age.len(), 2);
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

    #[test_case::test_case(
        vec![],
        Slot::MAX,
        deserialization_error(0, DeserializationErrorReason::Empty);
        "empty"
    )]
    #[test_case::test_case(
        vec![Packet::default(), revert_on_error_packet()],
        Slot::MAX,
        deserialization_error(0, DeserializationErrorReason::InconsistentBundle);
        "mixed_revert_flags"
    )]
    #[test_case::test_case(
        vec![Packet::default(); 2],
        Slot::MAX,
        deserialization_error(0, DeserializationErrorReason::InconsistentBundle);
        "nonreverting_multi_packet"
    )]
    #[test_case::test_case(
        vec![Packet::default()],
        0,
        Reason::SchedulingError(SchedulingError::OutsideLeaderSlot as i32);
        "expired"
    )]
    fn test_prevalidate_rejects_batch(
        packets: Vec<Packet>,
        max_schedule_slot: Slot,
        expected: Reason,
    ) {
        let batches = [MultipleAtomicTxnBatch {
            batches: vec![AtomicTxnBatch {
                seq_id: 42,
                packets,
                max_schedule_slot,
            }],
            ..Default::default()
        }];
        let mut prevalidated = Vec::new();
        let (stats, packet_count) =
            BamReceiveAndBuffer::prevalidate_batches(&batches, 1, &mut prevalidated);

        assert_eq!(packet_count, 0);
        assert_eq!(stats.num_dropped_without_parsing, 1);
        assert_eq!(prevalidated, [Err((expected, 42))]);
    }

    #[test]
    fn test_batch_deserialize_blacklisted_account() {
        let keypair = Keypair::new();
        let blacklisted_accounts = HashSet::from_iter(std::iter::once(keypair.pubkey()));

        let (bank_forks, mint_keypair) = test_bank_forks();
        let bank = bank_forks.read().unwrap().root_bank();
        // Runtime translation rejects the second transaction's duplicate budget instruction
        // before any blacklist check, but the first transaction's failure is reported.
        let transactions = [
            transfer(&mint_keypair, &keypair.pubkey(), 1, bank.last_blockhash()),
            Transaction::new_signed_with_payer(
                &[
                    ComputeBudgetInstruction::set_compute_unit_limit(1),
                    ComputeBudgetInstruction::set_compute_unit_limit(2),
                ],
                Some(&mint_keypair.pubkey()),
                &[&mint_keypair],
                bank.last_blockhash(),
            ),
        ];
        let batch = AtomicTxnBatch {
            seq_id: 0,
            packets: transactions
                .iter()
                .map(|transaction| Packet {
                    data: wincode::serialize(transaction).unwrap().into(),
                    ..revert_on_error_packet()
                })
                .collect(),
            max_schedule_slot: Slot::MAX,
        };

        let (result, stats) =
            parse_single_batch(batch, (&bank, &bank), &blacklisted_accounts, true);

        assert_eq!(
            result.err(),
            Some(deserialization_error(
                0,
                DeserializationErrorReason::FilterFailure
            ))
        );
        assert_eq!(stats.num_dropped_on_filter_key, 1);
        assert_eq!(stats.num_dropped_on_parsing_and_sanitization, 0);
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
                &[Instruction::new_with_bytes(
                    solana_vote_program::id(),
                    &[1, 2, 3],
                    vec![
                        solana_instruction::AccountMeta::new(vote_keypair.pubkey(), false),
                        solana_instruction::AccountMeta::new_readonly(
                            authorized_voter.pubkey(),
                            true,
                        ),
                    ],
                )],
                Some(&node_keypair.pubkey()),
            ),
            recent_blockhash,
        );

        let batch = batch_with_transaction(&vote_tx.into());

        let bank = bank_forks.read().unwrap().root_bank();
        let (result, stats) = parse_single_batch(batch, (&bank, &bank), &HashSet::new(), true);

        assert!(matches!(result, Err(Reason::DeserializationError(_))));
        assert_eq!(stats.num_dropped_on_parsing_and_sanitization, 1);
    }

    #[test]
    fn test_parse_batch_rejects_short_precompile_data() {
        let (bank_forks, mint_keypair) = test_bank_forks();
        let bank = bank_forks.read().unwrap().working_bank();
        // Claims 255 signatures without an offset table.
        let instruction =
            Instruction::new_with_bytes(solana_sdk_ids::ed25519_program::ID, &[255], vec![]);
        let transaction = Transaction::new_signed_with_payer(
            &[instruction],
            Some(&mint_keypair.pubkey()),
            &[&mint_keypair],
            bank.last_blockhash(),
        );
        let batch = batch_with_transaction(&transaction.into());
        let (result, receiving_stats) =
            parse_single_batch(batch, (&bank, &bank), &HashSet::new(), true);
        assert!(matches!(
            result,
            Err(Reason::DeserializationError(
                jito_protos::proto::bam_types::DeserializationError { index: 0, reason }
            )) if reason == DeserializationErrorReason::SanitizeError as i32
        ));
        assert_eq!(receiving_stats.num_dropped_on_parsing_and_sanitization, 1);
    }

    #[test]
    fn test_parse_batch_rejects_invalid_account_locks() {
        let (bank_forks, payer) = test_bank_forks();
        let root = bank_forks.read().unwrap().root_bank();
        let mut bank = Bank::new_from_parent(root.clone(), SlotLeader::new_unique(), 1);
        bank.deactivate_feature(&increase_tx_v1_account_lock_limit_96::id());
        bank.deactivate_feature(&increase_tx_v1_account_lock_limit_128::id());
        let limit = bank.get_transaction_account_lock_limits().v1;

        // The payer, the program and the instruction's accounts.
        let message = |num_accounts: usize| {
            let accounts = (2..num_accounts)
                .map(|_| solana_instruction::AccountMeta::new_readonly(Pubkey::new_unique(), false))
                .collect();
            v1::Message::try_compile_with_config(
                &payer.pubkey(),
                &[Instruction::new_with_bytes(
                    solana_system_interface::program::ID,
                    &[],
                    accounts,
                )],
                bank.last_blockhash(),
                v1::TransactionConfig::empty(),
            )
            .unwrap()
        };
        let mut duplicate = message(limit);
        duplicate.account_keys[2] = duplicate.account_keys[1];
        for (message, expected) in [
            (
                message(limit + 1),
                TransactionErrorReason::TooManyAccountLocks,
            ),
            (duplicate, TransactionErrorReason::AccountLoadedTwice),
        ] {
            let transaction =
                VersionedTransaction::try_new(VersionedMessage::V1(message), &[&payer]).unwrap();
            let batch = batch_with_transaction(&transaction);
            let (result, stats) = parse_single_batch(batch, (&root, &bank), &HashSet::new(), true);
            assert_eq!(result.err(), Some(transaction_error(0, expected)));
            assert_eq!(stats.num_dropped_on_lock_validation, 1);
        }
    }

    #[test]
    fn nonce_rotation_intake_prechecks() {
        use {
            super::super::bam_utils::tests::{
                NoncePrecheckCase::{self, *},
                NonceRotationFixture,
            },
            strum::IntoEnumIterator,
        };
        for case in NoncePrecheckCase::iter() {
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
            let (result, stats) = parse_single_batch(batch, (&root, &bank), &HashSet::new(), true);
            if let Some(expected) = case.expected() {
                assert_eq!(result.err(), Some(expected), "{case:?}");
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

    #[test]
    fn test_batch_verify_reports_bad_signatures() {
        let transaction = transfer(&Keypair::new(), &Pubkey::new_unique(), 1, Hash::default());
        let valid = wincode::serialize(&transaction).unwrap();
        let mut bad_signature = valid.clone();
        // The first signature follows its one-byte count.
        bad_signature[1] ^= 1;
        let truncated = valid[..valid.len() - 1].to_vec();
        for (data, expected) in [
            (valid.clone(), None),
            (
                bad_signature,
                Some(transaction_error(
                    1,
                    TransactionErrorReason::SignatureFailure,
                )),
            ),
            (
                truncated,
                Some(deserialization_error(
                    1,
                    DeserializationErrorReason::SanitizeError,
                )),
            ),
        ] {
            let batch = AtomicTxnBatch {
                seq_id: 7,
                packets: [valid.clone(), data]
                    .map(|data| Packet {
                        data: data.into(),
                        ..revert_on_error_packet()
                    })
                    .to_vec(),
                max_schedule_slot: Slot::MAX,
            };
            let mut metrics = BamReceiveAndBufferMetrics::default();
            let (mut results, _) = run_batch_verify(vec![batch], 0, &mut metrics);
            let failure = results.pop().unwrap().err();
            assert_eq!(failure, expected.map(|reason| (reason, 7)));
        }
    }

    #[test_case::test_case(false, false, 0, Some(TransactionErrorReason::AddressLookupTableNotFound); "missing")]
    #[test_case::test_case(false, true, 0, Some(TransactionErrorReason::AddressLookupTableNotFound); "not_rooted_yet")]
    #[test_case::test_case(true, true, 1, Some(TransactionErrorReason::InvalidAddressLookupTableIndex); "bad_index")]
    #[test_case::test_case(true, true, 0, None; "resolves")]
    fn test_parse_batch_reports_lookup_failures(
        on_root: bool,
        on_working: bool,
        lookup_index: u8,
        expected: Option<TransactionErrorReason>,
    ) {
        let (bank_forks, payer) = test_bank_forks();
        // A table's addresses are usable only after the slot that added them, slot 0 here.
        let root = child_bank(&bank_forks.read().unwrap().root_bank(), 1);
        let recipient = Pubkey::new_unique();
        let table = AddressLookupTableAccount {
            key: Pubkey::new_unique(),
            addresses: vec![recipient],
        };
        let data = AddressLookupTable {
            meta: LookupTableMeta::default(),
            addresses: Cow::Borrowed(&table.addresses),
        }
        .serialize_for_tests()
        .unwrap();
        let account = AccountSharedData::new_with_data(
            1_000_000_000,
            data,
            &solana_sdk_ids::address_lookup_table::id(),
        );
        if on_root {
            root.store_account(&table.key, &account);
        }
        let bank = child_bank(&root, 2);
        if on_working {
            bank.store_account(&table.key, &account);
        }

        let mut message = v0::Message::try_compile(
            &payer.pubkey(),
            &[solana_system_interface::instruction::transfer(
                &payer.pubkey(),
                &recipient,
                1,
            )],
            &[table],
            bank.last_blockhash(),
        )
        .unwrap();
        message.address_table_lookups[0].writable_indexes = vec![lookup_index];
        let transaction =
            VersionedTransaction::try_new(VersionedMessage::V0(message), &[&payer]).unwrap();
        let (result, stats) = parse_single_batch(
            batch_with_transaction(&transaction),
            (&root, &bank),
            &HashSet::new(),
            true,
        );
        assert_eq!(
            stats.num_dropped_on_parsing_and_sanitization,
            usize::from(expected.is_some())
        );
        assert_eq!(
            result.err(),
            expected.map(|reason| transaction_error(0, reason))
        );
    }
}
