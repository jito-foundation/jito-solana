use {super::*, itertools::izip, std::sync::Mutex};

impl Bank {
    /// Simulates transactions against a potentially unfrozen bank with pre-execution accounts
    pub fn simulate_transactions_unchecked_with_pre_accounts<Tx: TransactionWithMeta>(
        &self,
        transactions: &[Tx],
        pre_accounts: &Vec<Vec<Pubkey>>,
        post_accounts: &Vec<Vec<Pubkey>>,
    ) -> Vec<(
        Vec<KeyedAccountSharedData>, /* pre-accounts */
        TransactionSimulationResult, /* post-simulation result, which also contains the accounts */
        Vec<KeyedAccountSharedData>, /* post-accounts; results are stored in the simulation result, but there's no requirement for the tx being present*/
    )> {
        let mut simulation_results = Vec::with_capacity(transactions.len());
        let load_accounts = |overrides: &AccountOverrides, pubkeys: &Vec<Pubkey>| {
            pubkeys
                .iter()
                .map(|pubkey| {
                    let account = overrides
                        .accounts
                        .get(pubkey)
                        .cloned()
                        .or_else(|| self.get_account_shared_data(pubkey))
                        .unwrap_or_default();
                    (*pubkey, account)
                })
                .collect::<Vec<_>>()
        };

        let mut account_overrides = AccountOverrides::default();
        let mut program_cache = self
            .transaction_processor
            .builtin_program_cache
            .read()
            .unwrap()
            .clone();
        program_cache.skip_global_load = true;
        account_overrides.program_cache = Some(Mutex::new(program_cache));

        // Pre-load all the account state into account overrides
        for transaction in transactions {
            let account_keys = transaction.account_keys();
            account_overrides.accounts.extend(
                self.get_account_overrides_for_simulation(&account_keys)
                    .accounts,
            );
            for account in account_keys.iter() {
                if !account_overrides.accounts.contains_key(account)
                    && let Some(account_shared_data) = self.get_account_shared_data(account)
                {
                    account_overrides
                        .accounts
                        .insert(*account, account_shared_data);
                }
            }
        }

        // execute each transaction (this could be faster, but the dumb pre-execution accounts logic makes it difficult)
        for (transaction, pre_accounts, post_accounts) in
            izip!(transactions, pre_accounts, post_accounts)
        {
            // fill out the pre-accounts from the account overrides or bank
            // shouldn't need to hit the bank unless pre_account isn't in transaction keys
            let accounts_pre_loaded = load_accounts(&account_overrides, pre_accounts);

            let simulation_result =
                self.simulate_transaction_with_overrides(transaction, false, &account_overrides);
            let is_execution_result_err = simulation_result.result.is_err();

            // Later transactions read these overrides. A failed transaction changes nothing.
            if !is_execution_result_err {
                account_overrides
                    .accounts
                    .extend(simulation_result.post_simulation_accounts.iter().cloned());
            }

            let accounts_post_loaded = load_accounts(&account_overrides, post_accounts);

            simulation_results.push((accounts_pre_loaded, simulation_result, accounts_post_loaded));

            // bail out early if the execution result is an error
            if is_execution_result_err {
                break;
            }
        }

        simulation_results
    }
}
