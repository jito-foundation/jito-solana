use {
    super::*,
    crate::rpc::bundles::*,
    base64::engine::general_purpose,
    jsonrpc_core::{Output, Response},
    serde_json::json,
    solana_rpc_client_api::bundles::RpcSimulateBundleConfig,
    solana_system_interface::{MAX_PERMITTED_DATA_LENGTH, program as system_program},
    solana_system_transaction as system_transaction,
};

/// Encodes `count` distinct transfers from the mint, each of which succeeds.
fn encoded_transfers(rpc: &RpcHandler, count: usize) -> Vec<String> {
    let bank = rpc.working_bank();
    let lamports = bank.get_minimum_balance_for_rent_exemption(0);
    (0..count)
        .map(|_| {
            let tx = system_transaction::transfer(
                &rpc.mint_keypair,
                &solana_pubkey::new_rand(),
                lamports,
                bank.confirmed_last_blockhash(),
            );
            general_purpose::STANDARD
                .encode(wincode::serialize(&VersionedTransaction::from(tx)).unwrap())
        })
        .collect()
}

fn accounts_config(addresses: &[Pubkey]) -> Option<RpcSimulateTransactionAccountsConfig> {
    Some(RpcSimulateTransactionAccountsConfig {
        encoding: Some(UiAccountEncoding::Base64),
        addresses: addresses.iter().map(ToString::to_string).collect(),
    })
}

fn simulate(
    rpc: &RpcHandler,
    encoded_transactions: Vec<String>,
    config: impl serde::Serialize,
) -> Output {
    let request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "simulateBundle",
        "params": [{"encodedTransactions": encoded_transactions}, config],
    });
    let response = rpc
        .io
        .handle_request_sync(&request.to_string(), rpc.meta.clone())
        .expect("response");
    match serde_json::from_str(&response).expect("response deserialization") {
        Response::Single(output) => output,
        Response::Batch(_) => panic!("expected single response"),
    }
}

fn simulate_error_message(
    rpc: &RpcHandler,
    encoded_transactions: Vec<String>,
    config: RpcSimulateBundleConfig,
) -> String {
    match simulate(rpc, encoded_transactions, config) {
        Output::Failure(failure) => failure.error.message,
        Output::Success(_) => panic!("expected failure, got success"),
    }
}

#[test]
fn test_rpc_simulate_bundle_rejects_duplicate_addresses() {
    let rpc = RpcHandler::start();
    // RPC only simulates against frozen banks.
    rpc.working_bank().freeze();
    let address = solana_pubkey::new_rand();
    let duplicated = accounts_config(&[address, solana_pubkey::new_rand(), address]);

    let expected = format!("duplicate pre/post account address provided: {address}");
    for (pre_execution_accounts_configs, post_execution_accounts_configs) in [
        (vec![duplicated.clone()], vec![None]),
        (vec![None], vec![duplicated]),
    ] {
        let config = RpcSimulateBundleConfig {
            pre_execution_accounts_configs,
            post_execution_accounts_configs,
            ..RpcSimulateBundleConfig::default()
        };
        assert_eq!(
            simulate_error_message(&rpc, encoded_transfers(&rpc, 1), config),
            expected,
        );
    }
}

#[test]
fn test_rpc_simulate_bundle_rejects_too_many_total_accounts() {
    let rpc = RpcHandler::start();
    // RPC only simulates against frozen banks.
    rpc.working_bank().freeze();
    let lock_limits = rpc.working_bank().get_transaction_account_lock_limits();
    let max_accounts_per_list = lock_limits.legacy.max(lock_limits.v0).max(lock_limits.v1);

    // Spread exactly the maximum across as many full pre-execution lists as needed.
    let addresses: Vec<_> = (0..MAX_SIMULATE_BUNDLE_ACCOUNTS)
        .map(|_| solana_pubkey::new_rand())
        .collect();
    let pre_execution_accounts_configs: Vec<_> = addresses
        .chunks(max_accounts_per_list)
        .map(accounts_config)
        .collect();
    let transaction_count = pre_execution_accounts_configs.len();
    let config = RpcSimulateBundleConfig {
        pre_execution_accounts_configs,
        post_execution_accounts_configs: vec![None; transaction_count],
        ..RpcSimulateBundleConfig::default()
    };

    // Exactly at the limit is accepted.
    assert!(matches!(
        simulate(
            &rpc,
            encoded_transfers(&rpc, transaction_count),
            config.clone()
        ),
        Output::Success(_)
    ));

    // One more address anywhere in the bundle is rejected.
    let mut config = config;
    config.post_execution_accounts_configs[0] = accounts_config(&[solana_pubkey::new_rand()]);
    assert_eq!(
        simulate_error_message(&rpc, encoded_transfers(&rpc, transaction_count), config),
        format!(
            "Too many accounts provided across all pre/post execution accounts configs; max \
             {MAX_SIMULATE_BUNDLE_ACCOUNTS}"
        ),
    );
}

#[test]
fn test_rpc_simulate_bundle_accounts_data_limit_boundary() {
    let rpc = RpcHandler::start();
    let bank = rpc.working_bank();
    let store_account = |data_len: usize| {
        let pubkey = solana_pubkey::new_rand();
        bank.store_account(
            &pubkey,
            &AccountSharedData::new_with_data(
                bank.get_minimum_balance_for_rent_exemption(data_len),
                vec![0; data_len],
                &system_program::id(),
            ),
        );
        pubkey
    };

    let mut data_lens = vec![MAX_PERMITTED_DATA_LENGTH as usize; 6];
    data_lens.push(MAX_SIMULATE_BUNDLE_ACCOUNTS_DATA_BYTES - data_lens.iter().sum::<usize>());
    let mut addresses: Vec<_> = data_lens.into_iter().map(store_account).collect();
    let one_byte_account = store_account(1);
    bank.freeze();

    let config = |addresses: &[Pubkey]| RpcSimulateBundleConfig {
        pre_execution_accounts_configs: vec![accounts_config(addresses)],
        post_execution_accounts_configs: vec![None],
        ..RpcSimulateBundleConfig::default()
    };

    // Exactly at the limit is accepted.
    match simulate(&rpc, encoded_transfers(&rpc, 1), config(&addresses)) {
        Output::Success(success) => assert_eq!(
            success.result["value"]["transactionResults"][0]["preExecutionAccounts"]
                .as_array()
                .map(Vec::len),
            Some(addresses.len()),
        ),
        Output::Failure(failure) => panic!("expected success, got {}", failure.error.message),
    }

    // One more byte is rejected.
    addresses.push(one_byte_account);
    assert_eq!(
        simulate_error_message(&rpc, encoded_transfers(&rpc, 1), config(&addresses)),
        format!(
            "Too much account data requested across all pre/post execution accounts: {} bytes; \
             max {MAX_SIMULATE_BUNDLE_ACCOUNTS_DATA_BYTES} bytes",
            MAX_SIMULATE_BUNDLE_ACCOUNTS_DATA_BYTES + 1,
        ),
    );
}

#[test]
fn test_rpc_simulate_bundle_rejects_oversized_accounts_data() {
    let rpc = RpcHandler::start();
    let bank = rpc.working_bank();

    let data_len = MAX_PERMITTED_DATA_LENGTH as usize;
    let large_pubkey = solana_pubkey::new_rand();
    bank.store_account(
        &large_pubkey,
        &AccountSharedData::new_with_data(
            bank.get_minimum_balance_for_rent_exemption(data_len),
            vec![0; data_len],
            &system_program::id(),
        ),
    );
    bank.freeze();

    let transaction_count = 4;
    assert!(2 * transaction_count * data_len > MAX_SIMULATE_BUNDLE_ACCOUNTS_DATA_BYTES);
    let config = RpcSimulateBundleConfig {
        pre_execution_accounts_configs: vec![accounts_config(&[large_pubkey]); transaction_count],
        post_execution_accounts_configs: vec![accounts_config(&[large_pubkey]); transaction_count],
        ..RpcSimulateBundleConfig::default()
    };

    assert_eq!(
        simulate_error_message(&rpc, encoded_transfers(&rpc, transaction_count), config),
        format!(
            "Too much account data requested across all pre/post execution accounts: {} bytes; \
             max {MAX_SIMULATE_BUNDLE_ACCOUNTS_DATA_BYTES} bytes",
            2 * transaction_count * data_len,
        ),
    );
}

#[test]
fn test_rpc_simulate_bundle_happy_path() {
    // 1. setup
    let rpc = RpcHandler::start();
    let bank = rpc.working_bank();

    let recent_blockhash = bank.confirmed_last_blockhash();

    let data_len = 100;
    let lamports = bank.get_minimum_balance_for_rent_exemption(data_len);
    let leader_pubkey = solana_pubkey::new_rand();
    let leader_account_data =
        AccountSharedData::new_with_data(lamports, vec![0; data_len], &system_program::id());
    bank.store_account(&leader_pubkey, &leader_account_data);
    bank.freeze();

    // 2. build bundle

    // let's pretend the RPC keypair is a searcher
    let searcher_keypair = &rpc.mint_keypair;

    // create tip tx
    let tip_amount = 10000;
    let tip_ix = system_transaction::transfer(
        searcher_keypair,
        &leader_pubkey,
        tip_amount,
        recent_blockhash,
    );
    let tip_tx = VersionedTransaction::from(tip_ix.clone());

    // some random mev tx
    let mev_amount = 20000;
    let goku_pubkey = solana_pubkey::new_rand();
    let ix =
        system_transaction::transfer(searcher_keypair, &goku_pubkey, mev_amount, recent_blockhash);
    let mev_tx = VersionedTransaction::from(ix.clone());

    let encoded_mev_tx = general_purpose::STANDARD.encode(wincode::serialize(&mev_tx).unwrap());
    let encoded_tip_tx = general_purpose::STANDARD.encode(wincode::serialize(&tip_tx).unwrap());
    let b64_data = general_purpose::STANDARD.encode(leader_account_data.data());
    let searcher_balance = bank.get_balance(&searcher_keypair.pubkey());
    let expected_mev_loaded_accounts_data_size = expected_loaded_accounts_data_size(&bank, &ix);
    let expected_tip_loaded_accounts_data_size = expected_loaded_accounts_data_size(&bank, &tip_ix);
    let expected_replacement_blockhash = bank.last_blockhash();
    let expected_last_valid_block_height = bank
        .get_blockhash_last_valid_block_height(&expected_replacement_blockhash)
        .unwrap();

    // 3. test and assert
    let mut expected_response = json!({
        "jsonrpc": "2.0",
        "result": {
            "context": {"slot": bank.slot(), "apiVersion": RpcApiVersion::default()},
            "value":{
                "summary": "succeeded",
                "transactionResults": [
                    {
                        "err": null,
                        "logs": ["Program 11111111111111111111111111111111 invoke [1]", "Program 11111111111111111111111111111111 success"],
                        "returnData": null,
                        "unitsConsumed": 150,
                        "loadedAccountsDataSize": expected_mev_loaded_accounts_data_size,
                        "replacementBlockhash": null,
                        "fee": TEST_SIGNATURE_FEE,
                        "loadedAddresses": {"readonly": [], "writable": []},
                        "preBalances": [searcher_balance, 0, 1],
                        "postBalances": [searcher_balance - mev_amount - TEST_SIGNATURE_FEE, mev_amount, 1],
                        "preTokenBalances": [],
                        "postTokenBalances": [],
                        "postExecutionAccounts": [],
                        "preExecutionAccounts": [
                            {
                                "data": [b64_data, "base64"],
                                "executable": false,
                                "lamports": leader_account_data.lamports(),
                                "owner": "11111111111111111111111111111111",
                                "rentEpoch": u64::MAX,
                                "space": 100
                            }
                        ],
                    },
                    {
                        "err": null,
                        "logs": ["Program 11111111111111111111111111111111 invoke [1]", "Program 11111111111111111111111111111111 success"],
                        "returnData": null,
                        "unitsConsumed": 150,
                        "loadedAccountsDataSize": expected_tip_loaded_accounts_data_size,
                        "replacementBlockhash": null,
                        "fee": TEST_SIGNATURE_FEE,
                        "loadedAddresses": {"readonly": [], "writable": []},
                        "preBalances": [searcher_balance - mev_amount - TEST_SIGNATURE_FEE, leader_account_data.lamports(), 1],
                        "postBalances": [searcher_balance - mev_amount - TEST_SIGNATURE_FEE - tip_amount - TEST_SIGNATURE_FEE, leader_account_data.lamports() + tip_amount, 1],
                        "preTokenBalances": [],
                        "postTokenBalances": [],
                        "preExecutionAccounts": [],
                        "postExecutionAccounts": [
                            {
                                "data": [b64_data, "base64"],
                                "executable": false,
                                "lamports": leader_account_data.lamports() + tip_amount,
                                "owner": "11111111111111111111111111111111",
                                "rentEpoch": u64::MAX,
                                "space": 100
                            }
                        ],
                    },
                ],
            }
        },
        "id": 1,
    });
    // Spelled out as JSON to pin the request's wire names.
    let config = |replace_recent_blockhash: bool| {
        let leader = [leader_pubkey.to_string()];
        json!({
            "skipSigVerify": true,
            "replaceRecentBlockhash": replace_recent_blockhash,
            "simulationBank": {"slot": bank.slot()},
            "preExecutionAccountsConfigs": [
                {"encoding": "base64", "addresses": leader},
                {"encoding": "base64", "addresses": []},
            ],
            "postExecutionAccountsConfigs": [
                {"encoding": "base64", "addresses": []},
                {"encoding": "base64", "addresses": leader},
            ],
        })
    };
    let encoded_transactions = vec![encoded_mev_tx, encoded_tip_tx];

    assert_eq!(
        serde_json::from_value::<Output>(expected_response.clone()).unwrap(),
        simulate(&rpc, encoded_transactions.clone(), config(false)),
    );

    let replacement_blockhash = json!({
        "blockhash": expected_replacement_blockhash.to_string(),
        "lastValidBlockHeight": expected_last_valid_block_height,
    });
    expected_response["result"]["value"]["transactionResults"][0]["replacementBlockhash"] =
        replacement_blockhash.clone();
    expected_response["result"]["value"]["transactionResults"][1]["replacementBlockhash"] =
        replacement_blockhash;
    assert_eq!(
        serde_json::from_value::<Output>(expected_response).unwrap(),
        simulate(&rpc, encoded_transactions, config(true)),
    );
}
