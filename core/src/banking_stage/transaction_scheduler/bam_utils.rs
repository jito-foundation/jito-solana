use {
    crate::{
        bam_dependencies::BamOutboundMessage,
        banking_stage::{
            committer::CommitTransactionDetails,
            consumer::ProcessTransactionBatchOutput,
            scheduler_messages::{NotCommittedReason, TransactionResult},
        },
    },
    jito_protos::proto::bam_types::{
        AtomicTxnBatchResult, NotCommitted, TransactionCommittedResult, TransactionErrorReason,
        atomic_txn_batch_result, not_committed::Reason,
    },
    solana_account::ReadableAccount,
    solana_nonce::state::{DurableNonce, State},
    solana_nonce_account::verify_nonce_account,
    solana_runtime::bank::Bank,
    solana_runtime_transaction::transaction_with_meta::{TransactionWithMeta, writable_accounts},
    solana_transaction_error::TransactionError,
    tokio::sync::mpsc::Sender as TokioSender,
};

/// A prior atomic-bundle write may change the nonce authority, including via CPI.
pub(crate) fn recover_dependent_nonce_error<'a, Tx: TransactionWithMeta + 'a>(
    bank: &Bank,
    transaction: &Tx,
    mut prior_transactions: impl Iterator<Item = &'a Tx>,
    result: Result<(), TransactionError>,
) -> Result<(), TransactionError> {
    let prior_writes_nonce = result == Err(TransactionError::BlockhashNotFound)
        && transaction
            .get_durable_nonce(true)
            .is_some_and(|nonce_account| {
                prior_transactions
                    .any(|prior| writable_accounts(prior).any(|key| key == nonce_account))
            });
    if prior_writes_nonce {
        recover_queued_nonce_error(bank, transaction, result)
    } else {
        result
    }
}

/// An earlier batch that hasn't run yet may also change the nonce authority. Only for batches that
/// are checked again, without this allowance, once the batches they conflict with have finished.
pub(crate) fn recover_queued_nonce_error(
    bank: &Bank,
    transaction: &impl TransactionWithMeta,
    result: Result<(), TransactionError>,
) -> Result<(), TransactionError> {
    if result != Err(TransactionError::BlockhashNotFound) {
        return result;
    }
    let Some(nonce_account) = transaction.get_durable_nonce(true) else {
        return result;
    };

    // Execution still needs the committed nonce to be well-sized, match and be advanceable.
    let committed = bank
        .get_account(nonce_account)
        .filter(|account| account.data().len() == State::size())
        .and_then(|account| verify_nonce_account(&account, transaction.recent_blockhash()));
    if committed.is_none_or(|nonce| {
        nonce.durable_nonce == DurableNonce::from_blockhash(&bank.last_blockhash())
    }) {
        return result;
    }

    // Durable nonce values are separate from recent blockhashes; nonce-path messages aren't cached.
    Ok(())
}

pub fn convert_txn_error_to_proto(err: TransactionError) -> TransactionErrorReason {
    // Each listed variant maps to the proto reason of the same name.
    macro_rules! same_name {
        ($($variant:ident),* $(,)?) => {
            match err {
                $(TransactionError::$variant { .. } => TransactionErrorReason::$variant,)*
                // ponytail: TransactionError is #[non_exhaustive] since solana-transaction-error 4.0.
                // `BailOut` (program-runtime bail-out) and any future variant map to the generic
                // execution failure until bam-protos grows a matching reason.
                _ => TransactionErrorReason::InstructionError,
            }
        };
    }
    same_name! {
        AccountInUse, AccountLoadedTwice, AccountNotFound, ProgramAccountNotFound,
        InsufficientFundsForFee, InvalidAccountForFee, AlreadyProcessed, BlockhashNotFound,
        InstructionError, CallChainTooDeep, MissingSignatureForFee, InvalidAccountIndex,
        SignatureFailure, InvalidProgramForExecution, SanitizeFailure, ClusterMaintenance,
        AccountBorrowOutstanding, WouldExceedMaxBlockCostLimit, UnsupportedVersion,
        InvalidWritableAccount, WouldExceedMaxAccountCostLimit, WouldExceedAccountDataBlockLimit,
        TooManyAccountLocks, AddressLookupTableNotFound, InvalidAddressLookupTableOwner,
        InvalidAddressLookupTableData, InvalidAddressLookupTableIndex, InvalidRentPayingAccount,
        WouldExceedMaxVoteCostLimit, WouldExceedAccountDataTotalLimit, DuplicateInstruction,
        InsufficientFundsForRent, MaxLoadedAccountsDataSizeExceeded,
        InvalidLoadedAccountsDataSizeLimit, ResanitizationNeeded,
        ProgramExecutionTemporarilyRestricted, UnbalancedTransaction, ProgramCacheHitMaxLimit,
        CommitCancelled,
    }
}

pub(crate) fn transaction_error(index: usize, reason: TransactionErrorReason) -> Reason {
    Reason::TransactionError(jito_protos::proto::bam_types::TransactionError {
        index: index as u32,
        reason: reason as i32,
    })
}

pub(crate) fn not_committed(reason: Reason) -> atomic_txn_batch_result::Result {
    atomic_txn_batch_result::Result::NotCommitted(NotCommitted {
        reason: Some(reason),
    })
}

pub(crate) fn send_result(
    response_sender: &TokioSender<BamOutboundMessage>,
    seq_id: u32,
    result: atomic_txn_batch_result::Result,
) {
    let _ = response_sender.try_send(BamOutboundMessage::AtomicTxnBatchResult(
        AtomicTxnBatchResult {
            seq_id,
            result: Some(result),
        },
    ));
}

/// Builds per-transaction results from consume output for BAM responses.
///
/// If commit details are available, each `CommitTransactionDetails` is mapped into a
/// `TransactionResult` with commit metadata or a not-committed error. If commit details are
/// unavailable (e.g., a PoH recorder failure), it falls back to one `NotCommitted(PohTimeout)`
/// result per input transaction.
pub(in crate::banking_stage) fn build_finished_consume_work_extra_info(
    output: &ProcessTransactionBatchOutput,
    transaction_count: usize,
) -> Vec<TransactionResult> {
    let Ok(commit_transactions_result) = output
        .execute_and_commit_transactions_output
        .commit_transactions_result
        .as_ref()
    else {
        return vec![
            TransactionResult::NotCommitted(
                NotCommittedReason::PohTimeout, // Note: ChannelFull, ChannelDisconnected, RecordRejected are misreported as PohTimeout
            );
            transaction_count
        ];
    };

    commit_transactions_result
        .iter()
        .map(|commit_info| match commit_info {
            CommitTransactionDetails::Committed {
                compute_units,
                loaded_accounts_data_size,
                fee_payer_post_balance,
                result,
            } => TransactionResult::Committed(TransactionCommittedResult {
                cus_consumed: *compute_units as u32,
                feepayer_balance_lamports: fee_payer_post_balance.unwrap_or(0),
                loaded_accounts_data_size: *loaded_accounts_data_size,
                execution_success: result.is_ok(),
            }),
            CommitTransactionDetails::NotCommitted(err) => {
                TransactionResult::NotCommitted(NotCommittedReason::Error(err.clone()))
            }
        })
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use {
        super::transaction_error,
        jito_protos::proto::bam_types::{TransactionErrorReason, not_committed::Reason},
        solana_account::{
            AccountSharedData, ReadableAccount, WritableAccount, state_traits::StateMutWincode as _,
        },
        solana_clock::MAX_PROCESSING_AGE,
        solana_compute_budget_interface::ComputeBudgetInstruction,
        solana_hash::Hash,
        solana_keypair::Keypair,
        solana_message::Message,
        solana_nonce::{
            state::{Data, DurableNonce, State},
            versions::Versions,
        },
        solana_pubkey::Pubkey,
        solana_runtime::bank::Bank,
        solana_signer::Signer,
        solana_system_interface::{instruction, program},
        solana_transaction::Transaction,
    };

    #[derive(Clone, Copy, Debug, strum::EnumIter)]
    pub enum NoncePrecheckCase {
        Rotation,
        NoPrior,
        Readonly,
        Unrelated,
        Reversed,
        AgedRecentHashReplay,
        StaleNonce,
        UnadvanceableNonce,
        MissingNonce,
        InvalidNonceSize,
        MalformedNonce,
        WrongNonceOwner,
        MalformedBudget,
    }

    impl NoncePrecheckCase {
        /// The rejection BAM intake and scheduling report, or `None` if the bundle passes.
        pub fn expected(self) -> Option<Reason> {
            let (index, reason) = match self {
                Self::Rotation => return None,
                Self::NoPrior | Self::Reversed => (0, TransactionErrorReason::BlockhashNotFound),
                Self::MalformedBudget => (
                    1,
                    TransactionErrorReason::InvalidLoadedAccountsDataSizeLimit,
                ),
                _ => (1, TransactionErrorReason::BlockhashNotFound),
            };
            Some(transaction_error(index, reason))
        }

        /// The rejection while earlier batches may still run. A wrong authority isn't one yet.
        pub fn expected_while_queued(self) -> Option<Reason> {
            match self {
                Self::NoPrior | Self::Readonly | Self::Unrelated | Self::Reversed => None,
                _ => self.expected(),
            }
        }
    }

    pub struct NonceRotationFixture {
        pub payer: Keypair,
        pub old_authority: Keypair,
        pub new_authority: Keypair,
        pub nonce_account: Pubkey,
        pub nonce: DurableNonce,
        pub recipient: Pubkey,
    }

    impl NonceRotationFixture {
        pub fn new(bank: &Bank) -> Self {
            let fixture = Self {
                payer: Keypair::new(),
                old_authority: Keypair::new(),
                new_authority: Keypair::new(),
                nonce_account: Pubkey::new_unique(),
                nonce: DurableNonce::from_blockhash(&Hash::new_unique()),
                recipient: Pubkey::new_unique(),
            };
            bank.store_account(
                &fixture.payer.pubkey(),
                &AccountSharedData::empty(1_000_000_000_000, &program::id()),
            );
            let account = AccountSharedData::new_data(
                bank.get_minimum_balance_for_rent_exemption(State::size()),
                &Versions::new(State::Initialized(Data::new(
                    fixture.old_authority.pubkey(),
                    fixture.nonce,
                    5000,
                ))),
                &program::id(),
            )
            .unwrap();
            bank.store_account(&fixture.nonce_account, &account);
            fixture
        }

        pub fn rotation(
            &self,
            bank: &Bank,
            account: Pubkey,
            authority: &Keypair,
            writable: bool,
        ) -> Transaction {
            let mut ix = instruction::authorize_nonce_account(
                &account,
                &authority.pubkey(),
                &self.new_authority.pubkey(),
            );
            ix.accounts[0].is_writable = writable;
            Transaction::new_signed_with_payer(
                &[ix],
                Some(&self.payer.pubkey()),
                &[&self.payer, authority],
                bank.last_blockhash(),
            )
        }

        pub fn transfer(&self, authority: &Keypair, hash: Hash) -> Transaction {
            solana_system_transaction::nonced_transfer(
                &self.payer,
                &self.recipient,
                1,
                &self.nonce_account,
                authority,
                hash,
            )
        }

        pub fn transactions(&self, bank: &Bank, case: NoncePrecheckCase) -> Vec<Transaction> {
            let mut account = bank.get_account(&self.nonce_account).unwrap();
            let mut hash = *self.nonce.as_hash();
            match case {
                NoncePrecheckCase::StaleNonce => hash = Hash::new_unique(),
                NoncePrecheckCase::UnadvanceableNonce => {
                    let nonce = DurableNonce::from_blockhash(&bank.last_blockhash());
                    account
                        .set_state(&Versions::new(State::Initialized(Data::new(
                            self.old_authority.pubkey(),
                            nonce,
                            5000,
                        ))))
                        .unwrap();
                    hash = *nonce.as_hash();
                }
                NoncePrecheckCase::MissingNonce => account = AccountSharedData::default(),
                NoncePrecheckCase::InvalidNonceSize => {
                    let mut data = account.data().to_vec();
                    data.push(0);
                    account.set_data_from_slice(&data);
                }
                NoncePrecheckCase::MalformedNonce => {
                    account.set_data_from_slice(&[255; State::size()])
                }
                NoncePrecheckCase::WrongNonceOwner => account.set_owner(Pubkey::new_unique()),
                _ => {}
            }
            bank.store_account(&self.nonce_account, &account);
            if matches!(case, NoncePrecheckCase::MissingNonce) {
                assert!(bank.get_account(&self.nonce_account).is_none());
            }
            let followup =
                match case {
                    NoncePrecheckCase::MalformedBudget => Transaction::new(
                        &[&self.payer, &self.new_authority],
                        Message::new_with_nonce(
                            vec![ComputeBudgetInstruction::set_loaded_accounts_data_size_limit(0)],
                            Some(&self.payer.pubkey()),
                            &self.nonce_account,
                            &self.new_authority.pubkey(),
                        ),
                        hash,
                    ),
                    NoncePrecheckCase::AgedRecentHashReplay => {
                        // Commit on the recent-blockhash path, then replay while its status remains cached.
                        let tx = self.transfer(&self.old_authority, bank.last_blockhash());
                        bank.process_transaction(&tx).unwrap();
                        for _ in 0..=MAX_PROCESSING_AGE {
                            bank.register_unique_recent_blockhash_for_test();
                        }
                        assert!(!bank.is_hash_valid_for_age(
                            &tx.message.recent_blockhash,
                            MAX_PROCESSING_AGE
                        ));
                        assert!(
                            bank.get_transaction_status_and_slot_from_status_cache(
                                &tx.message.hash(),
                                &tx.message.recent_blockhash,
                            )
                            .is_some()
                        );
                        tx
                    }
                    _ => self.transfer(&self.new_authority, hash),
                };
            let prior = self.rotation(
                bank,
                if matches!(case, NoncePrecheckCase::Unrelated) {
                    Pubkey::new_unique()
                } else {
                    self.nonce_account
                },
                &self.old_authority,
                !matches!(case, NoncePrecheckCase::Readonly),
            );
            let mut transactions = vec![prior, followup];
            match case {
                NoncePrecheckCase::NoPrior => {
                    transactions.remove(0);
                }
                NoncePrecheckCase::Reversed => transactions.reverse(),
                _ => {}
            }
            transactions
        }
    }
}
