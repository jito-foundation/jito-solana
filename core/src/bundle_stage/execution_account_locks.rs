//! Account locks that every executor on a Jito leader takes while its batch runs.
//!
//! The bank doesn't lock accounts: upstream relies on its one scheduler never sending conflicting
//! batches to different workers. A Jito leader runs several executors against the same bank (the
//! central scheduler's workers, BAM's workers, external scheduler workers and BundleStage), and
//! none of them sees what the others have in flight. Each batch therefore locks its accounts here
//! before executing and releases them once it has committed. Each bank has its own locks: a batch
//! still running on the last slot's bank can't commit, so it must not hold up the next one.
use {
    ahash::AHashMap,
    solana_pubkey::Pubkey,
    solana_runtime::bank::BankId,
    solana_runtime_transaction::transaction_with_meta::TransactionWithMeta,
    solana_transaction_error::{TransactionError, TransactionResult},
    std::{
        collections::hash_map::Entry,
        sync::{Arc, Mutex},
    },
};

#[derive(Clone, Debug, Default)]
pub struct ExecutionAccountLocks {
    locks: Arc<Mutex<AHashMap<BankId, AccountLocks>>>,
}

impl ExecutionAccountLocks {
    /// Locks the accounts of each transaction whose result is `Ok`. A transaction that conflicts
    /// with a lock another batch holds fails with `AccountInUse` and takes no locks. Transactions
    /// in the same batch may share accounts. The locks are released when the returned batch drops.
    pub fn try_lock_batch<'a, Tx: TransactionWithMeta>(
        &'a self,
        bank_id: BankId,
        transactions: &'a [Tx],
        results: impl Iterator<Item = TransactionResult<()>>,
    ) -> LockedBatch<'a, Tx> {
        let mut results: Vec<_> = results.take(transactions.len()).collect();
        debug_assert_eq!(results.len(), transactions.len());
        let mut bank_locks = self.locks.lock().unwrap();
        let locks = bank_locks.entry(bank_id).or_default();
        // Check the whole batch before locking any of it, so that its transactions don't conflict
        // with each other.
        for (transaction, result) in transactions.iter().zip(results.iter_mut()) {
            if result.is_ok() && !locks.can_lock(account_locks(transaction)) {
                *result = Err(TransactionError::AccountInUse);
            }
        }
        for (transaction, result) in transactions.iter().zip(&results) {
            if result.is_ok() {
                locks.lock(account_locks(transaction));
            }
        }
        drop(bank_locks);
        LockedBatch {
            locks: self,
            bank_id,
            transactions,
            results,
        }
    }
}

/// A batch's lock results. Dropping it releases the locks it took.
#[must_use]
pub struct LockedBatch<'a, Tx: TransactionWithMeta> {
    locks: &'a ExecutionAccountLocks,
    bank_id: BankId,
    transactions: &'a [Tx],
    results: Vec<TransactionResult<()>>,
}

impl<Tx: TransactionWithMeta> LockedBatch<'_, Tx> {
    pub fn results(&self) -> &[TransactionResult<()>] {
        &self.results
    }
}

impl<Tx: TransactionWithMeta> Drop for LockedBatch<'_, Tx> {
    fn drop(&mut self) {
        if !self.results.iter().any(Result::is_ok) {
            return;
        }
        let mut bank_locks = self.locks.locks.lock().unwrap();
        let locks = bank_locks.entry(self.bank_id).or_default();
        for (transaction, result) in self.transactions.iter().zip(&self.results) {
            if result.is_ok() {
                locks.unlock(account_locks(transaction));
            }
        }
        // Keep this bank's table for its next batch.
        bank_locks.retain(|id, locks| *id == self.bank_id || *locks != AccountLocks::default());
    }
}

/// The accounts `transaction` uses, and whether it writes them.
pub(crate) fn account_locks<Tx: TransactionWithMeta>(
    transaction: &Tx,
) -> impl Iterator<Item = (&Pubkey, bool)> {
    transaction
        .account_keys()
        .iter()
        .enumerate()
        .map(|(index, key)| (key, transaction.is_writable(index)))
}

/// How many locked transactions hold each account, by lock type.
#[derive(Debug, Default, PartialEq)]
pub struct AccountLocks {
    pub(super) write_locks: AHashMap<Pubkey, u64>,
    pub(super) read_locks: AHashMap<Pubkey, u64>,
}

impl AccountLocks {
    pub fn can_lock<'a>(&self, mut keys: impl Iterator<Item = (&'a Pubkey, bool)>) -> bool {
        keys.all(|(key, writable)| {
            !self.write_locks.contains_key(key) && !(writable && self.read_locks.contains_key(key))
        })
    }

    pub fn lock<'a>(&mut self, keys: impl Iterator<Item = (&'a Pubkey, bool)>) {
        for (key, writable) in keys {
            let locks = if writable {
                &mut self.write_locks
            } else {
                &mut self.read_locks
            };
            *locks.entry(*key).or_default() += 1;
        }
    }

    pub fn unlock<'a>(&mut self, keys: impl Iterator<Item = (&'a Pubkey, bool)>) {
        for (key, writable) in keys {
            let locks = if writable {
                &mut self.write_locks
            } else {
                &mut self.read_locks
            };
            match locks.entry(*key) {
                Entry::Occupied(mut entry) => {
                    *entry.get_mut() -= 1;
                    if *entry.get() == 0 {
                        entry.remove();
                    }
                }
                Entry::Vacant(_) => debug_assert!(false, "unlocked {key} without holding it"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        solana_hash::Hash,
        solana_instruction::{AccountMeta, Instruction},
        solana_keypair::Keypair,
        solana_runtime_transaction::runtime_transaction::RuntimeTransaction,
        solana_signer::Signer,
        solana_transaction::{Transaction, sanitized::SanitizedTransaction},
        std::iter::repeat,
    };

    type Tx = RuntimeTransaction<SanitizedTransaction>;

    /// A transaction from a fresh payer that reads `reads` and writes `writes`.
    fn tx(reads: &[Pubkey], writes: &[Pubkey]) -> Tx {
        let payer = Keypair::new();
        let accounts = reads
            .iter()
            .map(|key| AccountMeta::new_readonly(*key, false))
            .chain(writes.iter().map(|key| AccountMeta::new(*key, false)))
            .collect();
        let instruction = Instruction::new_with_bytes(Pubkey::new_unique(), &[], accounts);
        RuntimeTransaction::from_transaction_for_tests(Transaction::new_signed_with_payer(
            &[instruction],
            Some(&payer.pubkey()),
            &[&payer],
            Hash::default(),
        ))
    }

    fn lock_all<'a>(
        locks: &'a ExecutionAccountLocks,
        transactions: &'a [Tx],
    ) -> LockedBatch<'a, Tx> {
        locks.try_lock_batch(BankId::FIRST, transactions, repeat(Ok(())))
    }

    #[test]
    fn test_conflicting_transaction_fails_until_the_holder_drops() {
        let locks = ExecutionAccountLocks::default();
        let [a, b] = [Pubkey::new_unique(), Pubkey::new_unique()];
        let held = [tx(&[], &[a])];
        let other = [tx(&[], &[a]), tx(&[], &[b])];

        let held = lock_all(&locks, &held);
        assert_eq!(held.results(), &[Ok(())]);
        assert_eq!(
            lock_all(&locks, &other).results(),
            &[Err(TransactionError::AccountInUse), Ok(())]
        );

        drop(held);
        assert_eq!(lock_all(&locks, &other).results(), &[Ok(()), Ok(())]);
    }

    #[test]
    fn test_reads_share_and_conflict_with_writes() {
        let locks = ExecutionAccountLocks::default();
        let [read, written] = [Pubkey::new_unique(), Pubkey::new_unique()];
        let held = [tx(&[read], &[written])];
        let _held = lock_all(&locks, &held);

        let others = [
            tx(&[read], &[]),
            tx(&[], &[read]),
            tx(&[written], &[]),
            tx(&[], &[written]),
        ];
        for (other, expected) in others.chunks(1).zip([
            Ok(()),
            Err(TransactionError::AccountInUse),
            Err(TransactionError::AccountInUse),
            Err(TransactionError::AccountInUse),
        ]) {
            assert_eq!(lock_all(&locks, other).results(), &[expected]);
        }
    }

    #[test]
    fn test_transactions_in_one_batch_share_accounts() {
        let locks = ExecutionAccountLocks::default();
        let a = Pubkey::new_unique();
        let batch = [tx(&[], &[a]), tx(&[a], &[]), tx(&[], &[a])];
        let locked = lock_all(&locks, &batch);
        assert_eq!(locked.results(), &[Ok(()), Ok(()), Ok(())]);

        // `a` stays locked until every transaction in the batch releases it.
        let other = [tx(&[a], &[])];
        assert_eq!(
            lock_all(&locks, &other).results(),
            &[Err(TransactionError::AccountInUse)]
        );
        drop(locked);
        assert_eq!(lock_all(&locks, &other).results(), &[Ok(())]);
    }

    #[test]
    fn test_failed_transactions_take_no_locks() {
        let locks = ExecutionAccountLocks::default();
        let a = Pubkey::new_unique();
        let failed = [tx(&[], &[a])];
        let failed = locks.try_lock_batch(
            BankId::FIRST,
            &failed,
            [Err(TransactionError::AccountNotFound)].into_iter(),
        );
        assert_eq!(failed.results(), &[Err(TransactionError::AccountNotFound)]);

        let other = [tx(&[], &[a])];
        assert_eq!(lock_all(&locks, &other).results(), &[Ok(())]);
    }

    #[test]
    fn test_banks_do_not_share_locks() {
        let locks = ExecutionAccountLocks::default();
        let batch = [tx(&[], &[Pubkey::new_unique()])];
        let lock = |bank_id| locks.try_lock_batch(bank_id, &batch, repeat(Ok(())));
        let [old_id, new_id] = [1, 2].map(BankId::new);

        let old = lock(old_id);
        let new = lock(new_id);
        assert_eq!(old.results(), &[Ok(())]);
        assert_eq!(new.results(), &[Ok(())]);
        // Releasing one bank's locks leaves the other's, and forgets the banks that hold none.
        drop(old);
        assert_eq!(
            lock(new_id).results(),
            &[Err(TransactionError::AccountInUse)]
        );
        drop(new);
        assert!(locks.locks.lock().unwrap().keys().eq(&[new_id]));
    }

    #[test]
    fn test_clones_share_locks() {
        let locks = ExecutionAccountLocks::default();
        let a = Pubkey::new_unique();
        let held = [tx(&[], &[a])];
        let _held = lock_all(&locks, &held);

        let other = [tx(&[], &[a])];
        assert_eq!(
            lock_all(&locks.clone(), &other).results(),
            &[Err(TransactionError::AccountInUse)]
        );
    }
}
