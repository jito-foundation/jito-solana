use {
    crate::{
        banking_stage::{
            scheduler_messages::MaxAge,
            transaction_scheduler::{
                receive_and_buffer::{PacketHandlingError, TransactionViewReceiveAndBuffer},
                transaction_state_container::{
                    RuntimeTransactionView, StateContainer, TransactionViewStateContainer,
                },
            },
        },
        packet_bundle::VerifiedPacketBundle,
    },
    ahash::HashSet,
    arrayvec::ArrayVec,
    smallvec::SmallVec,
    solana_clock::Slot,
    solana_pubkey::Pubkey,
    solana_runtime::bank::Bank,
    solana_runtime_transaction::transaction_meta::TransactionMeta,
    std::collections::VecDeque,
};

#[derive(Debug, PartialEq, Eq)]
pub enum BundleStorageError {
    EmptyBatch,
    ContainerFull,
    PacketMarkedDiscard(usize),
    PacketFilterError((PacketHandlingError, usize /* packet index */)),
    BundleTooLarge,
    DuplicateTransaction,
}

pub struct BundleStorageEntry {
    pub container_ids: SmallVec<[usize; 5]>,
    pub transactions: SmallVec<[RuntimeTransactionView; 5]>,
    pub max_ages: SmallVec<[MaxAge; 5]>,
}

/// Bundle storage has two deques: one for unprocessed bundles and another for ones that exceeded
/// the cost model and need to get retried next slot.
pub struct BundleStorage {
    last_slot: Slot,
    transaction_capacity: usize,
    transaction_view_state_container: TransactionViewStateContainer,
    // Each bundle is its transactions' container ids.
    unprocessed_bundles: VecDeque<SmallVec<[usize; 5]>>,
    // Storage for bundles that exceeded the cost model for the slot they were last attempted
    // execution on
    cost_model_buffered_bundles: VecDeque<SmallVec<[usize; 5]>>,
}

fn remove_ids(container: &mut TransactionViewStateContainer, container_ids: &[usize]) {
    for container_id in container_ids {
        container.remove_by_id(*container_id);
    }
}

impl BundleStorage {
    const MAX_PACKETS_PER_BUNDLE: usize = 5;

    pub fn with_capacity(transaction_capacity: usize) -> Self {
        Self {
            last_slot: Slot::default(),
            transaction_capacity,
            transaction_view_state_container: TransactionViewStateContainer::with_capacity(
                transaction_capacity,
            ),
            unprocessed_bundles: VecDeque::with_capacity(transaction_capacity),
            cost_model_buffered_bundles: VecDeque::with_capacity(transaction_capacity),
        }
    }

    pub fn unprocessed_bundles_len(&self) -> usize {
        self.unprocessed_bundles.len()
    }

    pub fn cost_model_buffered_bundles_len(&self) -> usize {
        self.cost_model_buffered_bundles.len()
    }

    pub fn num_packets_buffered(&self) -> usize {
        self.transaction_view_state_container.buffer_size()
    }

    /// Retries a bundle by inserting the transactions back into the transaction_view_state_container.
    /// The bundle is then pushed back to the cost_model_buffered_bundles queue.
    pub fn retry_bundle(&mut self, bundle: BundleStorageEntry) {
        for (container_id, transaction) in bundle.container_ids.iter().zip(bundle.transactions) {
            self.transaction_view_state_container
                .get_mut_transaction_state(*container_id)
                .unwrap()
                .retry_transaction(transaction);
        }
        self.cost_model_buffered_bundles
            .push_back(bundle.container_ids);
    }

    /// Destroys a bundle by removing the transactions from the transaction_view_state_container.
    /// It's important that transactions in the BundleStorageEntry are not used after this call
    /// as it will lead to panic inside the TransactionViewStateContainer.
    pub fn destroy_bundle(&mut self, bundle: BundleStorageEntry) {
        remove_ids(
            &mut self.transaction_view_state_container,
            &bundle.container_ids,
        );
    }

    /// Pops a bundle from the unprocessed_bundles queue and returns it as a BundleStorageEntry.
    /// Returns None if there are no bundles to pop.
    /// Bundles survive a same-slot bank replacement; execution re-checks fork-dependent state.
    pub fn pop_bundle(&mut self, slot: Slot) -> Option<BundleStorageEntry> {
        if slot != self.last_slot {
            // the cost_model_buffered_bundles has the oldest bundles at the front of the queue
            // we need to pop from the back of that queue and insert to the front of the unprocessed_bundles queue so by the time we reach the front,
            // the oldest bundle is at the front of the unprocessed_bundles queue
            while let Some(bundle) = self.cost_model_buffered_bundles.pop_back() {
                self.unprocessed_bundles.push_front(bundle);
            }

            self.last_slot = slot;
        }

        // only want to pop from the unprocessed bundles queue and wait for slot boundary to refresh from cost_model_buffered_bundles
        let container_ids = self.unprocessed_bundles.pop_front()?;
        let (bundle_transactions, bundle_max_ages): (
            SmallVec<[RuntimeTransactionView; 5]>,
            SmallVec<[MaxAge; 5]>,
        ) = container_ids
            .iter()
            .map(|id| {
                self.transaction_view_state_container
                    .get_mut_transaction_state(*id)
                    .unwrap()
                    .take_transaction_for_scheduling()
            })
            .unzip();

        Some(BundleStorageEntry {
            container_ids,
            transactions: bundle_transactions,
            max_ages: bundle_max_ages,
        })
    }

    pub fn insert_bundle(
        &mut self,
        bundle: VerifiedPacketBundle,
        root_bank: &Bank,
        working_bank: &Bank,
        blacklisted_accounts: &HashSet<Pubkey>,
    ) -> Result<(), BundleStorageError> {
        let batch = bundle.take();

        // Packet checks
        if batch.is_empty() {
            return Err(BundleStorageError::EmptyBatch);
        }
        if batch.len() > Self::MAX_PACKETS_PER_BUNDLE {
            return Err(BundleStorageError::BundleTooLarge);
        }
        if let Some(idx) = batch
            .iter()
            .enumerate()
            .find_map(|(idx, packet)| packet.meta().discard().then_some(idx))
        {
            return Err(BundleStorageError::PacketMarkedDiscard(idx));
        }

        // Container checks
        if self
            .transaction_view_state_container
            .buffer_size()
            .saturating_add(batch.len())
            > self.transaction_capacity
        {
            return Err(BundleStorageError::ContainerFull);
        }

        let mut container_ids = SmallVec::<[usize; 5]>::new();
        // Use the working bank's limits: a limit raised at an epoch boundary applies there before
        // the root bank reaches the new epoch. Execution re-checks locks against its own bank.
        let transaction_account_lock_limits = working_bank.get_transaction_account_lock_limits();

        for (idx, packet) in batch.iter().enumerate() {
            match TransactionViewReceiveAndBuffer::try_handle_packet(
                packet.buffer().clone(),
                root_bank,
                working_bank,
                transaction_account_lock_limits,
                blacklisted_accounts,
            ) {
                // The capacity check above leaves room for every packet in the bundle.
                Ok(state) => container_ids.push(
                    self.transaction_view_state_container
                        .insert_map_only(state)
                        .id,
                ),
                Err(e) => {
                    // any error shall rollback any transactions added to the container
                    remove_ids(&mut self.transaction_view_state_container, &container_ids);
                    return Err(BundleStorageError::PacketFilterError((e, idx)));
                }
            }
        }

        if self.does_contain_duplicate_hashes(&container_ids) {
            remove_ids(&mut self.transaction_view_state_container, &container_ids);
            return Err(BundleStorageError::DuplicateTransaction);
        }

        self.unprocessed_bundles.push_back(container_ids);

        Ok(())
    }

    fn does_contain_duplicate_hashes(&self, container_ids: &[usize]) -> bool {
        let mut transaction_hashes = ArrayVec::<_, { Self::MAX_PACKETS_PER_BUNDLE }>::new();
        for container_id in container_ids.iter() {
            let transaction_hash = self
                .transaction_view_state_container
                .get_transaction(*container_id)
                .unwrap()
                .message_hash();
            if transaction_hashes.contains(&transaction_hash) {
                return true;
            }
            transaction_hashes.push(transaction_hash);
        }
        false
    }

    pub fn clear(&mut self) -> usize {
        let num_bundles = self.unprocessed_bundles.len() + self.cost_model_buffered_bundles.len();
        for container_ids in self
            .unprocessed_bundles
            .drain(..)
            .chain(self.cost_model_buffered_bundles.drain(..))
        {
            remove_ids(&mut self.transaction_view_state_container, &container_ids);
        }
        num_bundles
    }
}

#[cfg(test)]
pub(super) mod tests {
    use {
        crate::{
            banking_stage::transaction_scheduler::receive_and_buffer::PacketHandlingError,
            bundle_stage::bundle_storage::{BundleStorage, BundleStorageError},
            packet_bundle::VerifiedPacketBundle,
        },
        agave_feature_set::{
            increase_tx_v1_account_lock_limit_96, increase_tx_v1_account_lock_limit_128,
        },
        ahash::{HashSet, HashSetExt},
        solana_account::AccountSharedData,
        solana_address_lookup_table_interface::{
            self as address_lookup_table,
            state::{AddressLookupTable, LookupTableMeta},
        },
        solana_genesis_config::GenesisConfig,
        solana_hash::Hash,
<<<<<<< HEAD
=======
        solana_instruction::{AccountMeta, Instruction},
>>>>>>> 936c6fb1c8 (fix(bundle-stage): Check bundle lock limits against the working bank (#1866))
        solana_keypair::Keypair,
        solana_leader_schedule::SlotLeader,
        solana_message::{AddressLoader, AddressLookupTableAccount, VersionedMessage, v0, v1},
        solana_perf::{
            packet::{BytesPacket, PacketBatch},
            test_tx::test_tx,
        },
        solana_pubkey::Pubkey,
        solana_runtime::bank::{Bank, NewBankOptions},
        solana_signer::Signer,
        solana_system_interface::instruction as system_instruction,
        solana_transaction::{Transaction, versioned::VersionedTransaction},
        std::borrow::Cow,
    };

    pub(crate) fn insert_tx(
        bundle_storage: &mut BundleStorage,
        root_bank: &Bank,
        working_bank: &Bank,
        tx: &Transaction,
    ) {
        let packet = BytesPacket::from_data(tx).unwrap();
        bundle_storage
            .insert_bundle(
                VerifiedPacketBundle::new(PacketBatch::from(vec![packet])),
                root_bank,
                working_bank,
                &HashSet::new(),
            )
            .unwrap();
    }

    #[test_case::test_case(false, false, true; "root_inactive_keeps_locks")]
    #[test_case::test_case(false, true, true; "working_active_root_inactive_keeps_locks")]
    #[test_case::test_case(true, true, false; "root_active_drops_locks")]
    fn test_bundle_implicit_programdata_locks_follow_root_gate(
        root_active: bool,
        working_active: bool,
        expect_locks: bool,
    ) {
        use {
            crate::bundle_stage::bundle_account_locker::BundleAccountLocker,
            solana_runtime_transaction::{
                runtime_transaction::RuntimeTransaction, transaction_meta::TransactionMeta,
            },
            solana_transaction_error::TransactionError,
        };
        let feature_id = agave_feature_set::loaderv3_programdata_size_floor::id();
        let mut root_bank = Bank::new_for_tests(&GenesisConfig::default());
        if root_active {
            root_bank.activate_feature(&feature_id);
        } else {
            root_bank.deactivate_feature(&feature_id);
        }
        let (root_bank, _bank_forks) = root_bank.wrap_with_bank_forks_for_tests();
        let mut working_bank = Bank::new_from_parent(
            root_bank.clone(),
            SlotLeader::new_unique(),
            root_bank.slot() + 1,
        );
        if working_active {
            working_bank.activate_feature(&feature_id);
        } else {
            working_bank.deactivate_feature(&feature_id);
        }
        let program = Pubkey::new_unique();
        let programdata = Pubkey::find_program_address(
            &[program.as_ref()],
            &solana_sdk_ids::bpf_loader_upgradeable::id(),
        )
        .0;
        let tx = solana_system_transaction::transfer(&Keypair::new(), &program, 1, Hash::default());
        let mut storage = BundleStorage::with_capacity(10);
        storage
            .insert_bundle(
                VerifiedPacketBundle::new(PacketBatch::from(vec![
                    BytesPacket::from_data(tx).unwrap(),
                ])),
                &root_bank,
                &working_bank,
                &HashSet::new(),
            )
            .unwrap();
        let entry = storage.pop_bundle(working_bank.slot()).unwrap();
        assert_eq!(
            entry.transactions[0]
                .implicit_read_locks()
                .contains(&programdata),
            expect_locks
        );
        let locker = BundleAccountLocker::default();
        locker
            .lock_bundle(&entry.transactions[..], &working_bank)
            .unwrap();
        assert_eq!(
            locker
                .account_locks()
                .read_locks()
                .contains_key(&programdata),
            expect_locks
        );
        locker
            .unlock_bundle(&entry.transactions[..], &working_bank)
            .unwrap();
        assert!(locker.account_locks().read_locks().is_empty());
        assert!(locker.account_locks().write_locks().is_empty());

        let writer = RuntimeTransaction::from_transaction_for_tests(
            solana_system_transaction::transfer(&Keypair::new(), &programdata, 1, Hash::default()),
        );
        let writer_batch = working_bank.prepare_sanitized_batch(std::slice::from_ref(&writer));
        assert!(writer_batch.lock_results()[0].is_ok());
        let bundle_batch = working_bank.prepare_sanitized_batch(&entry.transactions[..]);
        assert_eq!(
            bundle_batch.lock_results()[0],
            if expect_locks {
                Err(TransactionError::AccountInUse)
            } else {
                Ok(())
            }
        );
        drop(bundle_batch);
        drop(writer_batch);
        storage.destroy_bundle(entry);
    }

    #[test]
    fn test_bundle_alt_resolution_uses_root_bank() {
        let (root_bank, _bank_forks) =
            Bank::new_with_bank_forks_for_tests(&GenesisConfig::default());
        let working_bank = Bank::new_from_parent(
            root_bank.clone(),
            SlotLeader::new_unique(),
            root_bank.slot() + 1,
        );
        let payer = Keypair::new();
        let recipient = Pubkey::new_unique();
        let address_lookup_table_key = Pubkey::new_unique();
        let address_lookup_table = AddressLookupTable {
            meta: LookupTableMeta::default(),
            addresses: Cow::Borrowed(&[recipient]),
        };
        let data = address_lookup_table.serialize_for_tests().unwrap();
        let mut account =
            AccountSharedData::new(1, data.len(), &address_lookup_table::program::id());
        account.set_data_from_slice(&data);
        working_bank.store_account(&address_lookup_table_key, &account);

        let message = v0::Message::try_compile(
            &payer.pubkey(),
            &[system_instruction::transfer(&payer.pubkey(), &recipient, 1)],
            &[AddressLookupTableAccount {
                key: address_lookup_table_key,
                addresses: vec![recipient],
            }],
            working_bank.last_blockhash(),
        )
        .unwrap();

        assert!(
            AddressLoader::load_addresses(&working_bank, &message.address_table_lookups).is_ok()
        );

        let transaction =
            VersionedTransaction::try_new(VersionedMessage::V0(message), &[&payer]).unwrap();
        let packet = BytesPacket::from_data(transaction).unwrap();
        let bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![packet]));
        let mut bundle_storage = BundleStorage::with_capacity(1);

        assert_eq!(
            bundle_storage.insert_bundle(
                bundle,
                root_bank.as_ref(),
                &working_bank,
                &HashSet::new(),
            ),
            Err(BundleStorageError::PacketFilterError((
                PacketHandlingError::ALTResolution,
                0,
            )))
        );
    }

<<<<<<< HEAD
    #[test]
    fn test_bundle_vote_only_check_uses_working_bank() {
        let (root_bank, _bank_forks) =
            Bank::new_with_bank_forks_for_tests(&GenesisConfig::default());
        let working_bank = Bank::new_from_parent_with_options(
            root_bank.clone(),
            SlotLeader::new_unique(),
            root_bank.slot() + 1,
            NewBankOptions {
                vote_only_bank: true,
            },
        );
        let packet = BytesPacket::from_data(test_tx()).unwrap();
        let bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![packet]));
        let mut bundle_storage = BundleStorage::with_capacity(1);

        assert_eq!(
            bundle_storage.insert_bundle(
                bundle,
                root_bank.as_ref(),
                &working_bank,
                &HashSet::new(),
            ),
            Err(BundleStorageError::PacketFilterError((
                PacketHandlingError::Sanitization,
                0,
            )))
        );
=======
    #[test_case::test_case(true, 96, true; "raised_on_working_bank_only")]
    #[test_case::test_case(false, 65, false; "not_raised")]
    fn test_v1_lock_limit_follows_working_bank(
        working_raised: bool,
        num_accounts: usize,
        admitted: bool,
    ) {
        let set_v1_limit = |bank: &mut Bank, raised: bool| {
            bank.deactivate_feature(&increase_tx_v1_account_lock_limit_128::id());
            if raised {
                bank.activate_feature(&increase_tx_v1_account_lock_limit_96::id());
            } else {
                bank.deactivate_feature(&increase_tx_v1_account_lock_limit_96::id());
            }
            let expected = if raised { 96 } else { 64 };
            assert_eq!(bank.get_transaction_account_lock_limits().v1, expected);
        };
        let mut root_bank = Bank::new_for_tests(&GenesisConfig::default());
        set_v1_limit(&mut root_bank, false);
        let (root_bank, _bank_forks) = root_bank.wrap_with_bank_forks_for_tests();
        let mut working_bank = Bank::new_from_parent(
            root_bank.clone(),
            SlotLeader::new_unique(),
            root_bank.slot() + 1,
        );
        set_v1_limit(&mut working_bank, working_raised);

        // The payer, the program and the instruction's accounts.
        let payer = Keypair::new();
        let accounts = (2..num_accounts)
            .map(|_| AccountMeta::new_readonly(Pubkey::new_unique(), false))
            .collect();
        let message = v1::Message::try_compile_with_config(
            &payer.pubkey(),
            &[Instruction::new_with_bytes(
                Pubkey::new_unique(),
                &[],
                accounts,
            )],
            Hash::new_unique(),
            v1::TransactionConfig {
                compute_unit_limit: Some(200_000),
                ..v1::TransactionConfig::empty()
            },
        )
        .unwrap();
        assert_eq!(message.account_keys.len(), num_accounts);
        let tx = VersionedTransaction::try_new(VersionedMessage::V1(message), &[&payer]).unwrap();
        let packet = BytesPacket::from_bytes(None, wincode::serialize(&tx).unwrap());

        let result = BundleStorage::with_capacity(1).insert_bundle(
            VerifiedPacketBundle::new(PacketBatch::from(vec![packet])),
            &root_bank,
            &working_bank,
            &HashSet::new(),
        );
        if admitted {
            assert_eq!(result, Ok(()));
        } else {
            assert_eq!(
                result,
                Err(BundleStorageError::PacketFilterError((
                    PacketHandlingError::LockValidation,
                    0,
                )))
            );
        }
>>>>>>> 936c6fb1c8 (fix(bundle-stage): Check bundle lock limits against the working bank (#1866))
    }

    #[test_case::test_case("empty", BundleStorageError::EmptyBatch)]
    #[test_case::test_case("too_large", BundleStorageError::BundleTooLarge)]
    #[test_case::test_case("discard", BundleStorageError::PacketMarkedDiscard(1))]
    #[test_case::test_case("duplicate", BundleStorageError::DuplicateTransaction)]
    #[test_case::test_case(
        "blacklisted",
        BundleStorageError::PacketFilterError((PacketHandlingError::FilterKey, 0))
    )]
    fn test_insert_bundle_rejected(case: &str, expected: BundleStorageError) {
        let mut bundle_storage = BundleStorage::with_capacity(10);
        let bank = Bank::new_for_tests(&GenesisConfig::default());
        let tx = test_tx();
        let packet = BytesPacket::from_data(&tx).unwrap();
        let packets = match case {
            "empty" => vec![],
            "too_large" => (0..BundleStorage::MAX_PACKETS_PER_BUNDLE + 1)
                .map(|_| BytesPacket::from_data(test_tx()).unwrap())
                .collect(),
            "discard" => {
                let mut discarded = BytesPacket::from_data(test_tx()).unwrap();
                discarded.meta_mut().set_discard(true);
                vec![packet, discarded]
            }
            "duplicate" => vec![packet.clone(), packet],
            _ => vec![packet],
        };
        let blacklisted_accounts = if case == "blacklisted" {
            HashSet::from_iter([tx.message().account_keys[0]])
        } else {
            HashSet::new()
        };
        let bundle = VerifiedPacketBundle::new(PacketBatch::from(packets));
        assert_eq!(
            bundle_storage.insert_bundle(bundle, &bank, &bank, &blacklisted_accounts),
            Err(expected)
        );
        assert!(bundle_storage.unprocessed_bundles.is_empty());
        assert!(bundle_storage.cost_model_buffered_bundles.is_empty());
        assert_eq!(bundle_storage.num_packets_buffered(), 0);
    }

    #[test]
    fn test_bundle_storage_exceeds_capacity() {
        let mut bundle_storage = BundleStorage::with_capacity(10);
        let bank = Bank::new_for_tests(&GenesisConfig::default());

        for i in 0..10 {
            insert_tx(&mut bundle_storage, &bank, &bank, &test_tx());
            assert_eq!(bundle_storage.unprocessed_bundles.len(), i + 1);
            assert_eq!(bundle_storage.num_packets_buffered(), i + 1);
        }

        let packet = BytesPacket::from_data(test_tx()).unwrap();

        let bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![packet]));
        let result = bundle_storage.insert_bundle(bundle, &bank, &bank, &HashSet::new());
        assert_eq!(result, Err(BundleStorageError::ContainerFull));
        assert_eq!(bundle_storage.unprocessed_bundles.len(), 10);
        assert_eq!(bundle_storage.num_packets_buffered(), 10);
    }

    #[test]
    fn test_retry_bundle() {
        let mut bundle_storage = BundleStorage::with_capacity(10);

        let bank = Bank::new_for_tests(&GenesisConfig::default());
        let packet_1 = BytesPacket::from_data(test_tx()).unwrap();
        let packet_2 = BytesPacket::from_data(test_tx()).unwrap();
        let bundle = VerifiedPacketBundle::new(PacketBatch::from(vec![packet_1, packet_2]));
        let result = bundle_storage.insert_bundle(bundle, &bank, &bank, &HashSet::new());
        assert!(result.is_ok());

        let bundle_storage_entry = bundle_storage.pop_bundle(bank.slot()).unwrap();
        bundle_storage.retry_bundle(bundle_storage_entry);

        assert!(bundle_storage.pop_bundle(bank.slot()).is_none());
        assert!(bundle_storage.unprocessed_bundles.is_empty());
        assert_eq!(bundle_storage.cost_model_buffered_bundles.len(), 1);
        assert_eq!(bundle_storage.num_packets_buffered(), 2);

        let bundle = bundle_storage.pop_bundle(bank.slot() + 1).unwrap();
        bundle_storage.destroy_bundle(bundle);
        assert_eq!(bundle_storage.num_packets_buffered(), 0);
    }

    #[test]
    fn test_retry_bundle_ordering_preserved() {
        let mut bundle_storage = BundleStorage::with_capacity(100);
        let bank = Bank::new_for_tests(&GenesisConfig::default());

        let tx_1 = test_tx();
        let tx_2 = test_tx();
        let tx_3 = test_tx();
        let tx_4 = test_tx();

        for tx in [&tx_1, &tx_2, &tx_3, &tx_4] {
            insert_tx(&mut bundle_storage, &bank, &bank, tx);
        }

        let bundle_storage_entry_1 = bundle_storage.pop_bundle(bank.slot()).unwrap();
        assert_eq!(
            bundle_storage_entry_1.transactions[0].signatures()[0],
            tx_1.signatures[0]
        );
        let bundle_storage_entry_2 = bundle_storage.pop_bundle(bank.slot()).unwrap();
        assert_eq!(
            bundle_storage_entry_2.transactions[0].signatures()[0],
            tx_2.signatures[0]
        );

        bundle_storage.retry_bundle(bundle_storage_entry_1);
        bundle_storage.destroy_bundle(bundle_storage_entry_2);

        for tx in [&tx_1, &tx_3, &tx_4] {
            let bundle_storage_entry = bundle_storage.pop_bundle(bank.slot() + 1).unwrap();
            assert_eq!(
                bundle_storage_entry.transactions[0].signatures()[0],
                tx.signatures[0]
            );
        }
    }
}
