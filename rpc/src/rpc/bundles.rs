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
pub(super) const MAX_SIMULATE_BUNDLE_ACCOUNTS: usize = 256;

/// Maximum account data returned across all pre/post execution accounts in one request.
pub(super) const MAX_SIMULATE_BUNDLE_ACCOUNTS_DATA_BYTES: usize =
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
    let mut total_accounts = 0usize;
    for config in pre_execution_accounts_configs
        .iter()
        .chain(&post_execution_accounts_configs)
        .flatten()
    {
        if config.addresses.len() > max_accounts {
            return Err(Error::invalid_params(format!(
                "Too many accounts provided; max {max_accounts}"
            )));
        }
        total_accounts = total_accounts.saturating_add(config.addresses.len());
    }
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
                lock_limits,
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
        summary: transactions
            .iter()
            .zip(&results)
            .find_map(|(tx, (_pre_accounts, result, _post_accounts))| {
                let err = result.result.as_ref().err()?;
                Some(RpcBundleSimulationSummary::Failed {
                    error: RpcBundleExecutionError::TransactionFailure(
                        *tx.signature(),
                        err.to_string(),
                    ),
                    tx_signature: Some(tx.signature().to_string()),
                })
            })
            .unwrap_or(RpcBundleSimulationSummary::Succeeded),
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
    accounts_config
        .iter()
        .map(|account_config| {
            let mut unique_accounts = HashSet::new();
            account_config
                .iter()
                .flat_map(|account_config| &account_config.addresses)
                .map(|address| {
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
                    Ok(pubkey)
                })
                .collect()
        })
        .collect()
}
