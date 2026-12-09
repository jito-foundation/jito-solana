use {
    super::*,
    solana_program_runtime::execution_budget::MAX_LOADED_ACCOUNTS_DATA_SIZE_BYTES,
    solana_rpc_client_api::bundles::{
        RpcBundleExecutionError, RpcBundleRequest, RpcBundleSimulationSummary,
        RpcSimulateBundleConfig, RpcSimulateBundleResult, RpcSimulateBundleTransactionResult,
        SimulationSlotConfig,
    },
    solana_transaction::versioned::VersionedTransaction,
    solana_transaction_status::UiLoadedAddresses,
};

/// Maximum number of addresses across all pre/post execution accounts configs in one request.
const MAX_SIMULATE_BUNDLE_ACCOUNTS: usize = 256;

/// Maximum account data returned across all pre/post execution accounts in one request.
const MAX_SIMULATE_BUNDLE_ACCOUNTS_DATA_BYTES: usize =
    MAX_LOADED_ACCOUNTS_DATA_SIZE_BYTES.get() as usize;

pub(super) fn simulate_bundle(
    meta: JsonRpcRequestProcessor,
    rpc_bundle_request: RpcBundleRequest,
    config: Option<RpcSimulateBundleConfig>,
) -> Result<RpcResponse<RpcSimulateBundleResult>> {
    const MAX_BUNDLES_SIMULATED: usize = 20;
    let transaction_count = rpc_bundle_request.encoded_transactions.len();

    if transaction_count > MAX_BUNDLES_SIMULATED {
        return Err(Error::invalid_params(
            "bundle size too large, max 20 transactions",
        ));
    }

    debug!("simulate_bundle rpc request received");

    let config = config.unwrap_or_else(|| RpcSimulateBundleConfig {
        pre_execution_accounts_configs: vec![None; transaction_count],
        post_execution_accounts_configs: vec![None; transaction_count],
        ..RpcSimulateBundleConfig::default()
    });

    let RpcSimulateBundleConfig {
        pre_execution_accounts_configs,
        post_execution_accounts_configs,
        transaction_encoding,
        simulation_bank,
        skip_sig_verify,
        replace_recent_blockhash,
    } = config;

    // Run some request validations
    if pre_execution_accounts_configs.len() != transaction_count
        || post_execution_accounts_configs.len() != transaction_count
    {
        return Err(Error::invalid_params(
            "pre/post_execution_accounts_configs must be equal in length to the number of \
             transactions",
        ));
    }

    // base58 is slow
    if let Some(transaction_encoding) = transaction_encoding
        && transaction_encoding != UiTransactionEncoding::Base64
    {
        return Err(Error::invalid_params(
            "Base64 is the only supported encoding for transactions",
        ));
    }
    for (configs, error) in [
        (
            pre_execution_accounts_configs.as_slice(),
            "Base64 is the only supported encoding for pre-execution accounts",
        ),
        (
            post_execution_accounts_configs.as_slice(),
            "Base64 is the only supported encoding for post-execution accounts",
        ),
    ] {
        if configs.iter().flatten().any(|config| {
            config.encoding.unwrap_or(UiAccountEncoding::Base64) != UiAccountEncoding::Base64
        }) {
            return Err(Error::invalid_params(error));
        }
    }

    let mut packet_hashes = HashSet::with_capacity(transaction_count);
    let mut unsanitized_txs = Vec::with_capacity(transaction_count);
    for encoded_tx in rpc_bundle_request.encoded_transactions {
        let wire_transaction = decode_wire(encoded_tx, TransactionBinaryEncoding::Base64)?;
        let tx: VersionedTransaction = wincode::deserialize(&wire_transaction).map_err(|err| {
            Error::invalid_params(format!("failed to deserialize transaction: {err}"))
        })?;
        if !packet_hashes.insert(tx.message.hash()) {
            return Err(Error::invalid_params("duplicate transactions"));
        }
        unsanitized_txs.push(tx);
    }

    let bank = match simulation_bank.unwrap_or_default() {
        SimulationSlotConfig::Commitment(commitment) => meta.bank(Some(commitment)),
        SimulationSlotConfig::Slot(slot) => {
            meta.bank_forks.read().unwrap().get(slot).ok_or_else(|| {
                Error::invalid_params(format!("bank not found for the provided slot: {slot}"))
            })
        }
        SimulationSlotConfig::Tip => Ok(meta.bank_forks.read().unwrap().working_bank()),
    }?;

    // Ensure an excessive amount of accounts are not requested per transaction
    let lock_limits = bank.get_transaction_account_lock_limits();
    let max_accounts = lock_limits.legacy.max(lock_limits.v0).max(lock_limits.v1);
    if pre_execution_accounts_configs
        .iter()
        .chain(&post_execution_accounts_configs)
        .flatten()
        .any(|config| config.addresses.len() > max_accounts)
    {
        return Err(Error::invalid_params(format!(
            "Too many accounts provided; max {max_accounts}"
        )));
    }
    let total_accounts: usize = pre_execution_accounts_configs
        .iter()
        .chain(&post_execution_accounts_configs)
        .flatten()
        .map(|config| config.addresses.len())
        .sum();
    if total_accounts > MAX_SIMULATE_BUNDLE_ACCOUNTS {
        return Err(Error::invalid_params(format!(
            "Too many accounts provided across all pre/post execution accounts configs; max \
             {MAX_SIMULATE_BUNDLE_ACCOUNTS}"
        )));
    }

    let mut blockhash: Option<RpcBlockhash> = None;
    if replace_recent_blockhash {
        if !skip_sig_verify {
            return Err(Error::invalid_params(
                "replace_recent_blockhash cannot be used with !skip_sig_verify",
            ));
        }
        let recent_blockhash = bank.last_blockhash();
        let last_valid_block_height = bank
            .get_blockhash_last_valid_block_height(&recent_blockhash)
            .expect("bank blockhash queue should contain blockhash");
        blockhash.replace(RpcBlockhash {
            blockhash: recent_blockhash.to_string(),
            last_valid_block_height,
        });
        unsanitized_txs.iter_mut().for_each(|tx| {
            tx.message.set_recent_blockhash(recent_blockhash);
        });
    }

    let transactions = unsanitized_txs
        .into_iter()
        .map(|unsanitized_tx| {
            RuntimeTransaction::try_create(
                unsanitized_tx,
                MessageHash::Compute,
                bank.as_ref(),
                bank.get_reserved_account_keys(),
            )
            .map_err(|err| Error::invalid_params(format!("invalid transaction: {err}")))
        })
        .collect::<Result<Vec<_>>>()?;

    if !skip_sig_verify {
        for tx in &transactions {
            tx.verify().map_err(|e| {
                Error::invalid_params(format!("transaction signature is invalid: {e}"))
            })?;
        }
    }

    let pre_execution_accounts = account_configs_to_accounts(&pre_execution_accounts_configs)?;
    let post_execution_accounts = account_configs_to_accounts(&post_execution_accounts_configs)?;

    let results = bank.simulate_transactions_unchecked_with_pre_accounts(
        &transactions,
        &pre_execution_accounts,
        &post_execution_accounts,
        Some(1_000),
    );

    let accounts_data_len: usize = results
        .iter()
        .flat_map(|(pre_accounts, _result, post_accounts)| pre_accounts.iter().chain(post_accounts))
        .map(|(_address, account)| account.data().len())
        .sum();
    if accounts_data_len > MAX_SIMULATE_BUNDLE_ACCOUNTS_DATA_BYTES {
        return Err(Error::invalid_params(format!(
            "Too much account data requested across all pre/post execution accounts: \
             {accounts_data_len} bytes; max {MAX_SIMULATE_BUNDLE_ACCOUNTS_DATA_BYTES} bytes"
        )));
    }

    let encode_accounts = |accounts: &[(Pubkey, AccountSharedData)]| {
        accounts
            .iter()
            .map(|(address, data)| encode_account(data, address, UiAccountEncoding::Base64, None))
            .collect::<Result<Vec<_>>>()
    };
    let result = RpcSimulateBundleResult {
        // if any of them errored out, return the first one that did
        summary: if let Some((tx, (_pre_accounts, result, _post_accounts))) = transactions
            .iter()
            .zip(results.iter())
            .find(|(_tx, (_pre_accounts, result, _post_accounts))| result.result.is_err())
        {
            RpcBundleSimulationSummary::Failed {
                error: RpcBundleExecutionError::TransactionFailure(
                    *tx.signature(),
                    result.result.as_ref().err().unwrap().to_string(),
                ),
                tx_signature: Some(tx.signature().to_string()),
            }
        } else {
            RpcBundleSimulationSummary::Succeeded
        },
        transaction_results: transactions
            .into_iter()
            .zip(results)
            .map(|(tx, (pre_accounts, result, post_accounts))| {
                Ok(RpcSimulateBundleTransactionResult {
                    err: result.result.err(),
                    logs: Some(result.logs),
                    pre_execution_accounts: Some(encode_accounts(&pre_accounts)?),
                    post_execution_accounts: Some(encode_accounts(&post_accounts)?),
                    units_consumed: Some(result.units_consumed),
                    loaded_accounts_data_size: Some(result.loaded_accounts_data_size),
                    return_data: result.return_data.map(|return_data| return_data.into()),
                    replacement_blockhash: blockhash.clone(),
                    fee: result.fee,
                    pre_balances: result.pre_balances,
                    post_balances: result.post_balances,
                    pre_token_balances: result.pre_token_balances.map(|balances| {
                        balances.into_iter().map(|balance| solana_runtime::transaction_balances::svm_token_info_to_token_balance(balance).into()).collect()
                    }),
                    post_token_balances: result.post_token_balances.map(|balances| {
                        balances.into_iter().map(|balance| solana_runtime::transaction_balances::svm_token_info_to_token_balance(balance).into()).collect()
                    }),
                    loaded_addresses: Some(UiLoadedAddresses::from(
                        &tx.get_loaded_addresses(),
                    )),
                })
            })
            .collect::<Result<Vec<_>>>()?,
    };
    Ok(new_response(&bank, result))
}

/// Outer vector is for each transaction, inner vector is for each account
fn account_configs_to_accounts(
    accounts_config: &[Option<RpcSimulateTransactionAccountsConfig>],
) -> Result<Vec<Vec<Pubkey>>> {
    let mut execution_accounts = Vec::with_capacity(accounts_config.len());
    for account_config in accounts_config {
        let accounts = match account_config {
            Some(account_config) => {
                let mut accounts = Vec::with_capacity(account_config.addresses.len());
                let mut unique_accounts = HashSet::with_capacity(account_config.addresses.len());
                for address in &account_config.addresses {
                    let pubkey = Pubkey::from_str(address).map_err(|_| {
                        Error::invalid_params(format!(
                            "invalid pubkey for pre/post accounts provided: {address}"
                        ))
                    })?;
                    if !unique_accounts.insert(pubkey) {
                        return Err(Error::invalid_params(format!(
                            "duplicate pre/post account address provided: {address}"
                        )));
                    }
                    accounts.push(pubkey);
                }
                accounts
            }
            _ => Vec::new(),
        };
        execution_accounts.push(accounts);
    }
    Ok(execution_accounts)
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::rpc::tests::{RpcHandler, TEST_SIGNATURE_FEE, expected_loaded_accounts_data_size},
        base64::engine::general_purpose,
        jsonrpc_core::{Output, Response},
        serde_json::json,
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
        config: RpcSimulateBundleConfig,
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
            pre_execution_accounts_configs: vec![
                accounts_config(&[large_pubkey]);
                transaction_count
            ],
            post_execution_accounts_configs: vec![
                accounts_config(&[large_pubkey]);
                transaction_count
            ],
            ..RpcSimulateBundleConfig::default()
        };

        assert_eq!(
            simulate_error_message(&rpc, encoded_transfers(&rpc, transaction_count), config),
            format!(
                "Too much account data requested across all pre/post execution accounts: {} \
                 bytes; max {MAX_SIMULATE_BUNDLE_ACCOUNTS_DATA_BYTES} bytes",
                2 * transaction_count * data_len,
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
                "Too much account data requested across all pre/post execution accounts: {} \
                 bytes; max {MAX_SIMULATE_BUNDLE_ACCOUNTS_DATA_BYTES} bytes",
                MAX_SIMULATE_BUNDLE_ACCOUNTS_DATA_BYTES + 1,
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
        let ix = system_transaction::transfer(
            searcher_keypair,
            &goku_pubkey,
            mev_amount,
            recent_blockhash,
        );
        let mev_tx = VersionedTransaction::from(ix.clone());

        let encoded_mev_tx = general_purpose::STANDARD.encode(wincode::serialize(&mev_tx).unwrap());
        let encoded_tip_tx = general_purpose::STANDARD.encode(wincode::serialize(&tip_tx).unwrap());
        let b64_data = general_purpose::STANDARD.encode(leader_account_data.data());
        let searcher_balance = bank.get_balance(&searcher_keypair.pubkey());
        let expected_mev_loaded_accounts_data_size = expected_loaded_accounts_data_size(&bank, &ix);
        let expected_tip_loaded_accounts_data_size =
            expected_loaded_accounts_data_size(&bank, &tip_ix);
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
        expected_response["result"]["value"]["transactionResults"][0]["replacementBlockhash"] =
            serde_json::Value::Null;
        expected_response["result"]["value"]["transactionResults"][1]["replacementBlockhash"] =
            serde_json::Value::Null;
        let expected_response_json = expected_response.clone();

        let simulate = |replace_recent_blockhash| {
            let request = json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "simulateBundle",
                "params": [
                    {
                        "encodedTransactions": [&encoded_mev_tx, &encoded_tip_tx],
                    },
                    {
                        "skipSigVerify": true,
                        "replaceRecentBlockhash": replace_recent_blockhash,
                        "simulationBank": {"slot": bank.slot()},
                        "preExecutionAccountsConfigs": [
                            {
                                "encoding": "base64",
                                "addresses": [leader_pubkey.to_string()],
                            },
                            {
                                "encoding": "base64",
                                "addresses": [],
                            },
                        ],
                        "postExecutionAccountsConfigs": [
                            {
                                "encoding": "base64",
                                "addresses": [],
                            },
                            {
                                "encoding": "base64",
                                "addresses": [leader_pubkey.to_string()],
                            },
                        ],
                    },
                ],
            });

            let response = rpc
                .io
                .handle_request_sync(&request.to_string(), rpc.meta.clone())
                .expect("response");
            serde_json::from_str::<Response>(&response).expect("actual_response deserialization")
        };

        let expected_response = serde_json::from_value::<Response>(expected_response_json.clone())
            .expect("expected_response deserialization");
        assert_eq!(expected_response, simulate(false));

        let mut expected_response = expected_response_json;
        let replacement_blockhash = json!({
            "blockhash": expected_replacement_blockhash.to_string(),
            "lastValidBlockHeight": expected_last_valid_block_height,
        });
        expected_response["result"]["value"]["transactionResults"][0]["replacementBlockhash"] =
            replacement_blockhash.clone();
        expected_response["result"]["value"]["transactionResults"][1]["replacementBlockhash"] =
            replacement_blockhash;
        let expected_response = serde_json::from_value::<Response>(expected_response)
            .expect("expected_response deserialization");
        assert_eq!(expected_response, simulate(true));
    }
}
