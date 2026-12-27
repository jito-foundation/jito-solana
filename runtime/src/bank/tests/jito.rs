use {
    super::*,
    crate::loader_utils::{create_buffer_with_elf, create_program_with_elf},
    solana_instruction::Instruction,
    solana_instruction_error::InstructionError,
    solana_loader_v3_interface::{
        get_program_data_address,
        instruction::{self as loader_v3_instruction},
        state::UpgradeableLoaderState,
    },
    solana_message::Message,
    solana_native_token::LAMPORTS_PER_SOL,
    solana_program_binaries::bpf_loader_upgradeable_program_accounts,
    solana_program_runtime::program_cache::entry::ProgramCacheEntryType,
    solana_sdk_ids::{bpf_loader, bpf_loader_upgradeable},
    solana_signer::Signer,
};

const NOOP_PROGRAM: &[u8] = include_bytes!("../../../../programs/bpf_loader/test_elfs/out/noop.so");

fn simulate_program_cache_test_tx(
    bank: &Bank,
    instructions: Vec<Instruction>,
    signers: &[&Keypair],
) -> RuntimeTransaction<SanitizedTransaction> {
    let message = Message::new(&instructions, Some(&signers[0].pubkey()));
    RuntimeTransaction::from_transaction_for_tests(Transaction::new(
        signers,
        message,
        bank.last_blockhash(),
    ))
}

/// Simulates `transactions` with no requested accounts and returns each simulated result.
fn simulate(
    bank: &Bank,
    transactions: &[RuntimeTransaction<SanitizedTransaction>],
) -> Vec<Result<()>> {
    let requested_accounts = vec![vec![]; transactions.len()];
    bank.simulate_transactions_unchecked_with_pre_accounts(
        transactions,
        &requested_accounts,
        &requested_accounts,
        None,
    )
    .into_iter()
    .map(|(_pre_accounts, simulation, _post_accounts)| simulation.result)
    .collect()
}

fn program_cache_state(bank: &Bank, program_key: &Pubkey) -> (usize, bool) {
    let program_cache = bank
        .transaction_processor
        .global_program_cache
        .read()
        .unwrap();
    let versions = program_cache.get_slot_versions_for_tests(program_key);
    (
        versions.len(),
        versions
            .first()
            .is_some_and(|entry| matches!(&entry.program, ProgramCacheEntryType::Loaded(_))),
    )
}

#[test]
fn test_simulate_transactions_unchecked_with_pre_accounts_does_not_populate_global_program_cache() {
    let (genesis_config, mint_keypair) = create_genesis_config(100_000);
    let (root_bank, bank_forks) = Bank::new_with_bank_forks_for_tests(&genesis_config);

    let program_key = Pubkey::new_unique();
    let program_account = AccountSharedData::from(Account {
        lamports: Rent::default().minimum_balance(NOOP_PROGRAM.len()).min(1),
        data: NOOP_PROGRAM.to_vec(),
        owner: bpf_loader::id(),
        executable: true,
        rent_epoch: 0,
    });
    root_bank.store_account(&program_key, &program_account);

    goto_end_of_slot(root_bank.clone());
    let bank = new_from_parent_with_fork_next_slot(root_bank, bank_forks.as_ref());

    assert_eq!(
        program_cache_state(&bank, &program_key),
        (0, false),
        "newly stored program must not exist in global cache before simulation",
    );

    let instruction = Instruction::new_with_bytes(program_key, &[], Vec::new());
    let message = Message::new(&[instruction], Some(&mint_keypair.pubkey()));
    let binding = mint_keypair.insecure_clone();
    let transaction = Transaction::new(&[&binding], message, bank.last_blockhash());
    let sanitized = RuntimeTransaction::from_transaction_for_tests(transaction);

    assert_eq!(
        simulate(&bank, &[sanitized]),
        [Ok(())],
        "simulation should execute successfully with a valid program",
    );

    assert_eq!(
        program_cache_state(&bank, &program_key),
        (0, false),
        "simulate_transactions_unchecked_with_pre_accounts must not populate global program cache",
    );
}

#[test]
fn test_simulate_bundle_deploy_then_invoke_does_not_poison_global_program_cache() {
    let (genesis_config, mint_keypair) = create_genesis_config_no_tx_fee(10 * LAMPORTS_PER_SOL);
    let (root_bank, bank_forks) = Bank::new_with_bank_forks_for_tests(&genesis_config);
    goto_end_of_slot(root_bank.clone());
    let bank = new_from_parent_with_fork_next_slot(root_bank, bank_forks.as_ref());

    let program_keypair = Keypair::new();
    let program_id = program_keypair.pubkey();
    let authority = mint_keypair.pubkey();
    let buffer = create_buffer_with_elf(&bank, &authority, NOOP_PROGRAM);
    let transactions = [
        simulate_program_cache_test_tx(
            &bank,
            loader_v3_instruction::deploy_with_max_program_len(
                &authority,
                &program_id,
                &buffer,
                &authority,
                bank.get_minimum_balance_for_rent_exemption(
                    UpgradeableLoaderState::size_of_program(),
                ),
                NOOP_PROGRAM.len(),
            )
            .unwrap(),
            &[&mint_keypair, &program_keypair],
        ),
        simulate_program_cache_test_tx(
            &bank,
            vec![Instruction::new_with_bytes(program_id, &[], Vec::new())],
            &[&mint_keypair],
        ),
    ];
    assert_eq!(
        simulate(&bank, &transactions),
        [
            Ok(()),
            Err(TransactionError::InstructionError(
                0,
                InstructionError::UnsupportedProgramId
            )),
        ],
    );
    assert_eq!(
        program_cache_state(&bank, &program_id),
        (0, false),
        "simulation must not populate the global program cache",
    );

    // Store an invalid ELF deployed in the simulated slot, which a leaked entry would hide.
    let [(_, program), (programdata_id, mut programdata)] = bpf_loader_upgradeable_program_accounts(
        &program_id,
        &[0; 123],
        &authority,
        &Rent::default(),
    );
    wincode::serialize_into(
        programdata.data.as_mut_slice(),
        &UpgradeableLoaderState::ProgramData {
            slot: bank.slot(),
            upgrade_authority_address: Some(authority),
        },
    )
    .unwrap();
    bank.store_account(&program_id, &program.into());
    bank.store_account(&programdata_id, &programdata.into());

    goto_end_of_slot(bank.clone());
    let bank = new_from_parent_with_fork_next_slot(bank, bank_forks.as_ref());
    let invoke_transaction = Transaction::new(
        &[&mint_keypair],
        Message::new(
            &[Instruction::new_with_bytes(program_id, &[], Vec::new())],
            Some(&mint_keypair.pubkey()),
        ),
        bank.last_blockhash(),
    );
    assert_eq!(
        bank.process_transaction(&invoke_transaction),
        Err(TransactionError::InstructionError(
            0,
            InstructionError::UnsupportedProgramId
        )),
    );
}

#[test]
fn test_simulate_bundle_close_tombstone_applies_to_later_simulated_invoke() {
    let (genesis_config, mint_keypair) = create_genesis_config_no_tx_fee(10 * LAMPORTS_PER_SOL);
    let (root_bank, bank_forks) = Bank::new_with_bank_forks_for_tests(&genesis_config);
    goto_end_of_slot(root_bank.clone());
    let bank = new_from_parent_with_fork_next_slot(root_bank, bank_forks.as_ref());

    let upgrade_authority = Keypair::new();
    let program_key = create_program_with_elf(
        &bank,
        &bpf_loader_upgradeable::id(),
        &upgrade_authority.pubkey(),
        NOOP_PROGRAM,
    );
    let programdata_key = get_program_data_address(&program_key);

    let invoke_message = Message::new(
        &[Instruction::new_with_bytes(program_key, &[], Vec::new())],
        Some(&mint_keypair.pubkey()),
    );
    let invoke_transaction = Transaction::new(
        &[&mint_keypair],
        invoke_message.clone(),
        bank.last_blockhash(),
    );
    assert_eq!(bank.process_transaction(&invoke_transaction), Ok(()));
    assert_eq!(program_cache_state(&bank, &program_key), (1, true));

    goto_end_of_slot(bank.clone());
    let bank = new_from_parent_with_fork_next_slot(bank, bank_forks.as_ref());

    let transactions = vec![
        simulate_program_cache_test_tx(
            &bank,
            vec![loader_v3_instruction::close_any(
                &programdata_key,
                &mint_keypair.pubkey(),
                Some(&upgrade_authority.pubkey()),
                Some(&program_key),
            )],
            &[&mint_keypair, &upgrade_authority],
        ),
        simulate_program_cache_test_tx(
            &bank,
            vec![Instruction::new_with_bytes(program_key, &[], Vec::new())],
            &[&mint_keypair],
        ),
    ];
    assert_eq!(
        simulate(&bank, &transactions),
        [
            Ok(()),
            Err(TransactionError::InstructionError(
                0,
                InstructionError::UnsupportedProgramId
            )),
        ],
    );
    assert_eq!(program_cache_state(&bank, &program_key), (1, true));
}
