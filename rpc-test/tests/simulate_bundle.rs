use {
    reqwest::header::CONTENT_TYPE,
    serde_json::{Value, json},
    solana_account_decoder::{
        UiAccount,
        UiAccountEncoding::{self, Base58, Base64},
    },
    solana_fee_calculator::FeeRateGovernor,
    solana_hash::Hash,
    solana_keypair::Keypair,
    solana_net_utils::SocketAddrSpace,
    solana_pubkey::{Pubkey, new_rand},
    solana_rpc_client::rpc_client::RpcClient,
    solana_rpc_client_api::{
        bundles::{
            RpcBundleExecutionError, RpcBundleSimulationSummary, RpcSimulateBundleConfig,
            RpcSimulateBundleTransactionResult, SimulationSlotConfig,
        },
        client_error::{Error as ClientError, ErrorKind as ClientErrorKind},
        config::RpcSimulateTransactionAccountsConfig,
        request::{RpcError, RpcResponseErrorData},
    },
    solana_signature::Signature,
    solana_signer::Signer,
    solana_system_transaction as system_transaction,
    solana_test_validator::TestValidatorGenesis,
    solana_transaction::{Transaction, TransactionError},
    solana_transaction_status::UiTransactionEncoding,
    std::assert_matches,
};

fn bundle_transaction_inputs(rpc_client: &RpcClient) -> (Hash, u64) {
    (
        rpc_client.get_latest_blockhash().unwrap(),
        rpc_client
            .get_minimum_balance_for_rent_exemption(0)
            .unwrap(),
    )
}

fn accounts(
    encoding: UiAccountEncoding,
    addresses: &[impl ToString],
) -> Option<RpcSimulateTransactionAccountsConfig> {
    Some(RpcSimulateTransactionAccountsConfig {
        encoding: Some(encoding),
        addresses: addresses.iter().map(ToString::to_string).collect(),
    })
}

fn bundle_config(transaction_count: usize) -> RpcSimulateBundleConfig {
    RpcSimulateBundleConfig {
        pre_execution_accounts_configs: vec![None; transaction_count],
        post_execution_accounts_configs: vec![None; transaction_count],
        transaction_encoding: Some(UiTransactionEncoding::Base64),
        simulation_bank: Some(SimulationSlotConfig::Tip),
        skip_sig_verify: false,
        replace_recent_blockhash: false,
    }
}

fn assert_invalid_params(error: &ClientError, expected_message: &str) {
    let ClientErrorKind::RpcError(RpcError::RpcResponseError {
        code,
        message,
        data,
    }) = error.kind()
    else {
        panic!("unexpected error: {error}");
    };
    assert_eq!(message, expected_message);
    assert_eq!(*code, -32602);
    assert_matches!(data, RpcResponseErrorData::Empty);
}

#[test]
fn test_simulate_bundle() {
    agave_logger::setup();

    let mint_keypair = Keypair::new();
    let validator = TestValidatorGenesis::default_for_tests()
        .fee_rate_governor(FeeRateGovernor::new(0, 0))
        .start_with_mint_address(mint_keypair.pubkey(), SocketAddrSpace::Unspecified)
        .expect("validator start failed");
    let rpc_client = RpcClient::new(validator.rpc_url());

    test_invalid_requests(&rpc_client, &mint_keypair);
    test_chained_transfers_ok(&rpc_client, &mint_keypair);
    test_last_tx_fails(&rpc_client, &mint_keypair);
    test_program_execution_error(&rpc_client, &mint_keypair);
    test_batch_size_limit(&rpc_client);
}

fn test_invalid_requests(rpc_client: &RpcClient, mint_keypair: &Keypair) {
    let (latest_blockhash, rent) = bundle_transaction_inputs(rpc_client);
    let transfer =
        |to: &Pubkey| system_transaction::transfer(mint_keypair, to, rent, latest_blockhash);
    let single_transfer = || vec![transfer(&Pubkey::new_unique())];
    let mint = mint_keypair.pubkey();
    let mut bad_signature = single_transfer();
    bad_signature[0].signatures[0] = Signature::default();
    let duplicate = transfer(&Pubkey::new_unique());

    let cases = [
        (
            (0..21).map(|_| transfer(&Pubkey::new_unique())).collect(),
            RpcSimulateBundleConfig::default(),
            "bundle size too large, max 20 transactions",
        ),
        (
            single_transfer(),
            RpcSimulateBundleConfig {
                pre_execution_accounts_configs: vec![None; 2],
                ..bundle_config(1)
            },
            "pre/post_execution_accounts_configs must be equal in length to the number of \
             transactions",
        ),
        (
            single_transfer(),
            RpcSimulateBundleConfig {
                post_execution_accounts_configs: vec![None; 2],
                ..bundle_config(1)
            },
            "pre/post_execution_accounts_configs must be equal in length to the number of \
             transactions",
        ),
        (
            single_transfer(),
            RpcSimulateBundleConfig {
                transaction_encoding: Some(UiTransactionEncoding::Base58),
                ..bundle_config(1)
            },
            "Base64 is the only supported encoding for transactions",
        ),
        (
            single_transfer(),
            RpcSimulateBundleConfig {
                pre_execution_accounts_configs: vec![accounts(Base58, &[mint])],
                ..bundle_config(1)
            },
            "Base64 is the only supported encoding for pre-execution accounts",
        ),
        (
            single_transfer(),
            RpcSimulateBundleConfig {
                pre_execution_accounts_configs: vec![accounts(Base64, &[mint])],
                post_execution_accounts_configs: vec![accounts(Base58, &[mint])],
                ..bundle_config(1)
            },
            "Base64 is the only supported encoding for post-execution accounts",
        ),
        (
            bad_signature,
            RpcSimulateBundleConfig {
                pre_execution_accounts_configs: vec![accounts(Base64, &[mint])],
                post_execution_accounts_configs: vec![accounts(Base64, &[mint])],
                ..bundle_config(1)
            },
            "transaction signature is invalid: Transaction did not pass signature verification",
        ),
        (
            single_transfer(),
            RpcSimulateBundleConfig {
                pre_execution_accounts_configs: vec![accounts(Base64, &["testing123"])],
                post_execution_accounts_configs: vec![accounts(Base64, &[mint])],
                ..bundle_config(1)
            },
            "invalid pubkey for pre/post accounts provided: testing123",
        ),
        (
            single_transfer(),
            RpcSimulateBundleConfig {
                pre_execution_accounts_configs: vec![accounts(Base64, &[mint])],
                post_execution_accounts_configs: vec![accounts(Base64, &["testing123"])],
                ..bundle_config(1)
            },
            "invalid pubkey for pre/post accounts provided: testing123",
        ),
        (
            vec![duplicate.clone(), duplicate],
            bundle_config(2),
            "duplicate transactions",
        ),
    ];
    for (transactions, config, expected_message) in cases {
        let error = rpc_client
            .simulate_bundle_with_config(&transactions, config)
            .unwrap_err();
        assert_invalid_params(&error, expected_message);
    }
}

fn test_chained_transfers_ok(rpc_client: &RpcClient, mint_keypair: &Keypair) {
    let (latest_blockhash, rent) = bundle_transaction_inputs(rpc_client);

    let bob = Keypair::new();
    let alice = Keypair::new();
    let bob_funding = rent.saturating_mul(2).saturating_add(5000);
    let transactions = vec![
        system_transaction::transfer(mint_keypair, &bob.pubkey(), bob_funding, latest_blockhash),
        system_transaction::transfer(&bob, &alice.pubkey(), rent, latest_blockhash),
    ];

    let mint_balance = rpc_client.get_balance(&mint_keypair.pubkey()).unwrap();
    // mint tx fee + extra fees for bob tx
    let mint_after = mint_balance
        .saturating_sub(rent.saturating_mul(2))
        .saturating_sub(10_000);

    let mint = mint_keypair.pubkey();
    let simulate_result = rpc_client
        .simulate_bundle_with_config(
            &transactions,
            RpcSimulateBundleConfig {
                pre_execution_accounts_configs: vec![
                    accounts(Base64, &[mint, bob.pubkey()]),
                    accounts(Base64, &[mint, bob.pubkey()]),
                ],
                post_execution_accounts_configs: vec![
                    accounts(Base64, &[mint, bob.pubkey()]),
                    accounts(Base64, &[mint, bob.pubkey(), alice.pubkey()]),
                ],
                ..bundle_config(transactions.len())
            },
        )
        .unwrap()
        .value;

    assert_eq!(
        simulate_result.summary,
        RpcBundleSimulationSummary::Succeeded
    );
    let [first, second] = &simulate_result.transaction_results[..] else {
        panic!("expected 2 transaction results");
    };
    for result in [first, second] {
        assert_eq!(result.err, None);
        assert_eq!(result.fee, Some(5000));
        assert_eq!(result.pre_token_balances, Some(vec![]));
        assert_eq!(result.post_token_balances, Some(vec![]));
        assert!(result.loaded_accounts_data_size.is_some());
        let loaded_addresses = result.loaded_addresses.as_ref().unwrap();
        assert!(loaded_addresses.readonly.is_empty());
        assert!(loaded_addresses.writable.is_empty());
    }
    let lamports = |accounts: &Option<Vec<UiAccount>>| -> Vec<u64> {
        accounts
            .as_ref()
            .unwrap()
            .iter()
            .map(|account| account.lamports)
            .collect()
    };

    assert_eq!(first.pre_balances, Some(vec![mint_balance, 0, 1]));
    assert_eq!(first.post_balances, Some(vec![mint_after, bob_funding, 1]));
    // bob's account doesn't exist before the bundle
    assert_eq!(lamports(&first.pre_execution_accounts), [mint_balance, 0]);
    assert_eq!(
        lamports(&first.post_execution_accounts),
        [mint_after, bob_funding]
    );

    assert_eq!(second.pre_balances, Some(vec![bob_funding, 0, 1]));
    assert_eq!(second.post_balances, Some(vec![rent, rent, 1]));
    assert_eq!(
        lamports(&second.pre_execution_accounts),
        [mint_after, bob_funding]
    );
    // bob sent rent to alice
    assert_eq!(
        lamports(&second.post_execution_accounts),
        [mint_after, rent, rent]
    );
}

/// Simulates a bundle whose second transaction fails with `err`; results stop there, and the
/// failed transaction doesn't change its payer's account. Returns the failed transaction's result.
fn assert_second_tx_fails(
    rpc_client: &RpcClient,
    transactions: &[Transaction],
    message: &str,
    err: TransactionError,
) -> RpcSimulateBundleTransactionResult {
    let bad_tx_signature = transactions[1].signatures[0];
    let payers: Vec<_> = transactions
        .iter()
        .map(|tx| accounts(Base64, &tx.message.account_keys[..1]))
        .collect();
    let simulate_result = rpc_client
        .simulate_bundle_with_config(
            transactions,
            RpcSimulateBundleConfig {
                pre_execution_accounts_configs: payers.clone(),
                post_execution_accounts_configs: payers,
                ..bundle_config(transactions.len())
            },
        )
        .unwrap()
        .value;

    assert_eq!(
        simulate_result.summary,
        RpcBundleSimulationSummary::Failed {
            error: RpcBundleExecutionError::TransactionFailure(
                bad_tx_signature,
                message.to_string()
            ),
            tx_signature: Some(bad_tx_signature.to_string())
        }
    );
    let mut results = simulate_result.transaction_results;
    let errs: Vec<_> = results.iter().map(|result| result.err.clone()).collect();
    assert_eq!(errs, [None, Some(err)]);
    let failed = results.pop().unwrap();
    assert_eq!(failed.pre_execution_accounts.as_ref().unwrap().len(), 1);
    assert_eq!(
        failed.pre_execution_accounts,
        failed.post_execution_accounts
    );
    failed
}

fn test_last_tx_fails(rpc_client: &RpcClient, mint_keypair: &Keypair) {
    let (latest_blockhash, rent) = bundle_transaction_inputs(rpc_client);

    let transactions = vec![
        system_transaction::transfer(mint_keypair, &Pubkey::new_unique(), rent, latest_blockhash),
        system_transaction::transfer(
            &Keypair::new(),
            &mint_keypair.pubkey(),
            rent,
            latest_blockhash,
        ),
        system_transaction::transfer(mint_keypair, &Pubkey::new_unique(), rent, latest_blockhash),
    ];

    let failed = assert_second_tx_fails(
        rpc_client,
        &transactions,
        "This account may not be used to pay transaction fees",
        TransactionError::InvalidAccountForFee,
    );
    // It never ran, so it has no logs and changes no balances.
    assert_eq!(failed.logs, Some(vec![]));
    assert_eq!(failed.units_consumed, Some(0));
    assert_eq!(failed.fee, None);
    assert!(failed.pre_balances.is_some());
    assert_eq!(failed.pre_balances, failed.post_balances);
}

fn test_program_execution_error(rpc_client: &RpcClient, mint_keypair: &Keypair) {
    let (latest_blockhash, rent) = bundle_transaction_inputs(rpc_client);

    let kp = Keypair::new();
    let funding = rent.saturating_mul(2);
    // Together the transfers send just over `rent`, and log more than 1,000 bytes.
    let lamports = rent.saturating_div(11).saturating_add(1);
    let mut failing = system_transaction::transfer(&kp, &new_rand(), lamports, latest_blockhash);
    failing.message.instructions = vec![failing.message.instructions[0].clone(); 11];
    failing.sign(&[&kp], latest_blockhash);
    let transactions = vec![
        system_transaction::transfer(mint_keypair, &kp.pubkey(), funding, latest_blockhash),
        failing,
    ];

    let failed = assert_second_tx_fails(
        rpc_client,
        &transactions,
        "Transaction results in an account (0) with insufficient funds for rent",
        TransactionError::InsufficientFundsForRent { account_index: 0 },
    );
    // The transfers finished before the rent check failed, and the fee is still charged.
    let transfer_logs = [
        "Program 11111111111111111111111111111111 invoke [1]".to_string(),
        "Program 11111111111111111111111111111111 success".to_string(),
    ];
    assert_eq!(failed.logs, Some(vec![transfer_logs; 11].concat()));
    assert_eq!(failed.units_consumed, Some(1_650));
    assert_eq!(failed.fee, Some(5000));
    assert_eq!(failed.pre_balances, Some(vec![funding, 0, 1]));
    assert_eq!(
        failed.post_balances,
        Some(vec![funding.saturating_sub(5000), 0, 1])
    );
}

fn test_batch_size_limit(rpc_client: &RpcClient) {
    let post_batch = |method: &str, params: Value, len: usize| -> Vec<Value> {
        let batch: Vec<_> = (0..len)
            .map(|id| json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .collect();
        let response = reqwest::blocking::Client::new()
            .post(rpc_client.url())
            .header(CONTENT_TYPE, "application/json")
            .body(Value::from(batch).to_string())
            .send()
            .unwrap();
        let response: Value = serde_json::from_str(&response.text().unwrap()).unwrap();
        response.as_array().expect("batch response").clone()
    };

    // Other methods are not limited.
    let outputs = post_batch("getSlot", json!([]), 33);
    assert_eq!(outputs.len(), 33);
    assert!(outputs.iter().all(|output| output["result"].is_u64()));

    // simulateBundle calls past the limit fail individually, in place.
    let outputs = post_batch("simulateBundle", json!([{"encodedTransactions": []}]), 17);
    assert_eq!(outputs.len(), 17);
    for (id, output) in outputs.iter().enumerate() {
        assert_eq!(output["id"], id);
    }
    assert!(
        outputs[..16]
            .iter()
            .all(|output| output["result"].is_object())
    );
    assert_eq!(outputs[16]["error"]["code"], -32602);
    assert_eq!(
        outputs[16]["error"]["message"],
        "Too many simulateBundle calls in batch; max 16"
    );
}
