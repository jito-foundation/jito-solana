//! Handles pre-locking bundle accounts so that accounts bundles touch can be reserved ahead

// of time for execution. Also, ensures that ALL accounts mentioned across a bundle are locked
// to avoid race conditions between BundleStage and BankingStage.
//
// For instance, imagine a bundle with three transactions and the set of accounts for each transaction
// is: {{A, B}, {B, C}, {C, D}}. We need to lock A, B, and C even though only one is executed at a time.
// Imagine BundleStage is in the middle of processing {C, D} and we didn't have a lock on accounts {A, B, C}.
// In this situation, there's a chance that BankingStage can process a transaction containing A or B
// and commit the results before the bundle completes. By the time the bundle commits the new account
// state for {A, B, C}, A and B would be incorrect and the entries containing the bundle would be
// replayed improperly and that leader would have produced an invalid block.
use {
    super::execution_account_locks::{AccountLocks, ExecutionAccountLocks, account_locks},
    solana_runtime::bank::Bank,
    solana_runtime_transaction::{
        transaction_limits::validate_account_count, transaction_with_meta::TransactionWithMeta,
    },
    solana_transaction_error::TransactionResult,
    std::sync::{Arc, Mutex, MutexGuard},
};

#[derive(Clone, Default)]
pub struct BundleAccountLocker {
    account_locks: Arc<Mutex<AccountLocks>>,
    /// Shared by every `Consumer` on the leader, so that executors fed by different schedulers
    /// never run conflicting batches at the same time.
    execution_account_locks: ExecutionAccountLocks,
}

impl BundleAccountLocker {
    pub fn execution_account_locks(&self) -> &ExecutionAccountLocks {
        &self.execution_account_locks
    }

    /// used in BankingStage during TransactionBatch construction to ensure that BankingStage
    /// doesn't lock anything currently locked in the BundleAccountLocker
    pub fn account_locks(&self) -> MutexGuard<'_, AccountLocks> {
        self.account_locks.lock().unwrap()
    }

    /// Reserves every account the bundle uses until `unlock_bundle`. Bundles may share accounts.
    pub fn lock_bundle<Tx: TransactionWithMeta>(
        &self,
        transactions: &[Tx],
        bank: &Bank,
    ) -> TransactionResult<()> {
        Self::check_lock_limits(transactions, bank)?;
        self.account_locks()
            .lock(transactions.iter().flat_map(account_locks));
        Ok(())
    }

    /// Releases a bundle's locks. Fails, like `lock_bundle`, if the bundle can't be locked.
    pub fn unlock_bundle<Tx: TransactionWithMeta>(
        &self,
        transactions: &[Tx],
        bank: &Bank,
    ) -> TransactionResult<()> {
        Self::check_lock_limits(transactions, bank)?;
        self.account_locks()
            .unlock(transactions.iter().flat_map(account_locks));
        Ok(())
    }

    fn check_lock_limits(
        transactions: &[impl TransactionWithMeta],
        bank: &Bank,
    ) -> TransactionResult<()> {
        let limits = bank.get_transaction_account_lock_limits();
        transactions.iter().try_for_each(|tx| {
            validate_account_count(tx.account_keys(), limits.for_version(tx.version())?)
        })
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*, ahash::AHashMap, solana_genesis_config::GenesisConfig, solana_keypair::Keypair,
        solana_ledger::genesis_utils::create_genesis_config, solana_pubkey::Pubkey,
        solana_runtime::genesis_utils::GenesisConfigInfo,
        solana_runtime_transaction::runtime_transaction::RuntimeTransaction, solana_signer::Signer,
        solana_system_transaction::transfer, solana_transaction::sanitized::SanitizedTransaction,
        std::collections::HashSet,
    };

    fn bundle(
        genesis_config: &GenesisConfig,
        from: &Keypair,
        to: &Pubkey,
    ) -> [RuntimeTransaction<SanitizedTransaction>; 1] {
        let transaction = transfer(from, to, 1, genesis_config.hash());
        [RuntimeTransaction::from_transaction_for_tests(transaction)]
    }

    fn assert_locks<const N: usize>(locker: &BundleAccountLocker, write_locks: [Pubkey; N]) {
        let locks = locker.account_locks();
        assert_eq!(
            locks.write_locks.keys().cloned().collect::<HashSet<_>>(),
            HashSet::from_iter(write_locks)
        );
        assert_eq!(
            locks.read_locks.keys().cloned().collect::<HashSet<_>>(),
            HashSet::from_iter([solana_system_interface::program::id()])
        );
    }

    #[test]
    fn test_simple_lock_bundles() {
        let GenesisConfigInfo {
            genesis_config,
            mint_keypair,
            ..
        } = create_genesis_config(2);
        let (bank, _) = Bank::new_with_bank_forks_for_tests(&genesis_config);

        let bundle_account_locker = BundleAccountLocker::default();

        let kp0 = Keypair::new();
        let kp1 = Keypair::new();
        let mint = mint_keypair.pubkey();

        let tx0 = bundle(&genesis_config, &mint_keypair, &kp0.pubkey());
        let tx1 = bundle(&genesis_config, &mint_keypair, &kp1.pubkey());

        bundle_account_locker.lock_bundle(&tx0, &bank).unwrap();

        assert_locks(&bundle_account_locker, [mint, kp0.pubkey()]);

        bundle_account_locker.lock_bundle(&tx1, &bank).unwrap();
        assert_eq!(
            *bundle_account_locker.account_locks(),
            AccountLocks {
                write_locks: AHashMap::from_iter([(mint, 2), (kp0.pubkey(), 1), (kp1.pubkey(), 1)]),
                read_locks: AHashMap::from_iter([(solana_system_interface::program::id(), 2)]),
            }
        );

        bundle_account_locker.unlock_bundle(&tx0, &bank).unwrap();

        assert_locks(&bundle_account_locker, [mint, kp1.pubkey()]);

        bundle_account_locker.unlock_bundle(&tx1, &bank).unwrap();

        assert_eq!(
            *bundle_account_locker.account_locks(),
            AccountLocks::default()
        );
    }
}
