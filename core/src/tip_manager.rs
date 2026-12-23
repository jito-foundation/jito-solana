use {
    crate::{
        proxy::block_engine_stage::BlockBuilderFeeInfo,
        tip_manager::tip_payment::{JitoTipPaymentConfig, TipPaymentError},
    },
    smallvec::SmallVec,
    solana_account::ReadableAccount,
    solana_clock::Epoch,
    solana_instruction::{AccountMeta, Instruction},
    solana_keypair::Keypair,
    solana_pubkey::Pubkey,
    solana_runtime::bank::Bank,
    solana_runtime_transaction::runtime_transaction::RuntimeTransaction,
    solana_sdk_ids::system_program,
    solana_signer::Signer,
    solana_transaction::{
        Transaction,
        sanitized::{MessageHash, SanitizedTransaction},
        versioned::VersionedTransaction,
    },
    std::collections::HashSet,
    thiserror::Error,
};

pub(crate) mod tip_payment;

// Anchor instruction discriminators of the tip-payment and tip-distribution programs.
const INITIALIZE_DISCRIMINATOR: [u8; 8] = [175, 175, 109, 31, 13, 152, 155, 237];
const INITIALIZE_TIP_DISTRIBUTION_ACCOUNT_DISCRIMINATOR: [u8; 8] =
    [120, 191, 25, 182, 111, 49, 179, 55];
const CHANGE_TIP_RECEIVER_DISCRIMINATOR: [u8; 8] = [69, 99, 22, 71, 11, 231, 86, 143];
const CHANGE_BLOCK_BUILDER_DISCRIMINATOR: [u8; 8] = [134, 80, 38, 137, 165, 21, 114, 123];

#[derive(Debug, Clone, PartialEq, Error)]
pub enum TipManagerError {
    #[error("Account missing")]
    AccountMissing,
    #[error("Tip payment error: {0}")]
    TipPaymentError(#[from] TipPaymentError),
}

pub type Result<T> = std::result::Result<T, TipManagerError>;

#[derive(Debug, Clone)]
struct TipPaymentProgramInfo {
    program_id: Pubkey,

    config_pda_bump: (Pubkey, u8),
    tip_pdas: [(Pubkey, u8); 8],
}

/// Contains metadata regarding the tip-distribution account.
/// The PDAs contained in this struct are presumed to be owned by the program.
#[derive(Debug, Clone)]
struct TipDistributionProgramInfo {
    /// The tip-distribution program_id.
    program_id: Pubkey,

    /// Singleton [Config] PDA and bump tuple.
    config_pda_and_bump: (Pubkey, u8),

    /// This validator's `ValidatorPayoutConfig` PDA, which supplies each epoch's payout terms.
    validator_payout_config_pda: Pubkey,
}

/// This config is used on each invocation to the `initialize_tip_distribution_account` instruction.
#[derive(Debug, Clone)]
pub struct TipDistributionAccountConfig {
    /// The account with authority to upload merkle-roots to this validator's `TipDistributionAccount`.
    pub merkle_root_upload_authority: Pubkey,

    /// This validator's vote account.
    pub vote_account: Pubkey,

    /// This validator's commission rate BPS for tips in the `TipDistributionAccount`.
    pub commission_bps: u16,
}

impl Default for TipDistributionAccountConfig {
    fn default() -> Self {
        Self {
            merkle_root_upload_authority: Pubkey::new_unique(),
            vote_account: Pubkey::new_unique(),
            commission_bps: 0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct TipManager {
    tip_payment_program_info: TipPaymentProgramInfo,
    tip_distribution_program_info: TipDistributionProgramInfo,
    tip_distribution_account_config: TipDistributionAccountConfig,
    tip_accounts: HashSet<Pubkey>,
}

#[derive(Clone)]
pub struct TipManagerConfig {
    pub tip_payment_program_id: Pubkey,
    pub tip_distribution_program_id: Pubkey,
    pub tip_distribution_account_config: TipDistributionAccountConfig,
}

impl Default for TipManagerConfig {
    fn default() -> Self {
        TipManagerConfig {
            tip_payment_program_id: Pubkey::new_unique(),
            tip_distribution_program_id: Pubkey::new_unique(),
            tip_distribution_account_config: TipDistributionAccountConfig::default(),
        }
    }
}

impl TipManager {
    pub fn new(config: TipManagerConfig) -> TipManager {
        let TipManagerConfig {
            tip_payment_program_id,
            tip_distribution_program_id,
            tip_distribution_account_config,
        } = config;

        // https://github.com/jito-foundation/jito-programs/blob/8f55af0a9b31ac2192415b59ce2c47329ee255a2/mev-programs/programs/tip-payment/src/lib.rs#L33C42-L33C56
        let tip_payment_config_pda_bump =
            JitoTipPaymentConfig::find_program_address(&tip_payment_program_id);
        let tip_payment_account_pdas =
            JitoTipPaymentConfig::find_tip_payment_account_pdas(&tip_payment_program_id);

        // Both programs seed their `Config` PDA with `CONFIG_ACCOUNT`.
        let tip_distribution_config_pubkey_bump =
            JitoTipPaymentConfig::find_program_address(&tip_distribution_program_id);

        // Seeded by the vote account so another validator's config cannot be substituted.
        let validator_payout_config_pda = Pubkey::find_program_address(
            &[
                b"VALIDATOR_PAYOUT_CONFIG",
                tip_distribution_account_config.vote_account.as_ref(),
            ],
            &tip_distribution_program_id,
        )
        .0;

        let tip_accounts = HashSet::from_iter(tip_payment_account_pdas.iter().map(|pda| pda.0));

        TipManager {
            tip_payment_program_info: TipPaymentProgramInfo {
                program_id: tip_payment_program_id,
                config_pda_bump: tip_payment_config_pda_bump,
                tip_pdas: tip_payment_account_pdas,
            },
            tip_distribution_program_info: TipDistributionProgramInfo {
                program_id: tip_distribution_program_id,
                config_pda_and_bump: tip_distribution_config_pubkey_bump,
                validator_payout_config_pda,
            },
            tip_distribution_account_config,
            tip_accounts,
        }
    }

    pub fn tip_payment_program_id(&self) -> Pubkey {
        self.tip_payment_program_info.program_id
    }

    /// Returns the [Config] account owned by the tip-payment program.
    pub fn tip_payment_config_pubkey(&self) -> Pubkey {
        self.tip_payment_program_info.config_pda_bump.0
    }

    /// Returns the [Config] account owned by the tip-distribution program.
    pub fn tip_distribution_config_pubkey(&self) -> Pubkey {
        self.tip_distribution_program_info.config_pda_and_bump.0
    }

    pub fn get_tip_accounts(&self) -> &HashSet<Pubkey> {
        &self.tip_accounts
    }

    fn get_tip_payment_config_account(&self, bank: &Bank) -> Result<JitoTipPaymentConfig> {
        let config_data = bank
            .get_account(&self.tip_payment_program_info.config_pda_bump.0)
            .ok_or(TipManagerError::AccountMissing)?;

        JitoTipPaymentConfig::from_account_shared_data(
            &config_data,
            &self.tip_payment_program_info.program_id,
        )
        .map_err(TipManagerError::TipPaymentError)
    }

    /// Only called once during contract creation.
    pub fn initialize_tip_payment_program_tx(
        &self,
        bank: &Bank,
        keypair: &Keypair,
    ) -> RuntimeTransaction<SanitizedTransaction> {
        let init_ix = Instruction {
            program_id: self.tip_payment_program_info.program_id,
            data: [
                &INITIALIZE_DISCRIMINATOR[..],
                &[self.tip_payment_program_info.config_pda_bump.1],
                &self.tip_payment_program_info.tip_pdas.map(|(_, bump)| bump),
            ]
            .concat(),
            accounts: self.accounts_with_tip_pdas(
                &[AccountMeta::new(
                    self.tip_payment_program_info.config_pda_bump.0,
                    false,
                )],
                &[
                    AccountMeta::new_readonly(system_program::id(), false),
                    AccountMeta::new(keypair.pubkey(), true),
                ],
            ),
        };
        Self::runtime_transaction(&[init_ix], keypair, bank)
    }

    /// Instruction accounts: `before`, the eight tip PDAs in order, then `after`.
    fn accounts_with_tip_pdas(
        &self,
        before: &[AccountMeta],
        after: &[AccountMeta],
    ) -> Vec<AccountMeta> {
        let tip_pdas = self.tip_payment_program_info.tip_pdas.iter();
        before
            .iter()
            .cloned()
            .chain(tip_pdas.map(|(pda, _)| AccountMeta::new(*pda, false)))
            .chain(after.iter().cloned())
            .collect()
    }

    /// Signs and sanitizes a crank transaction built against `bank`.
    fn runtime_transaction(
        instructions: &[Instruction],
        payer: &Keypair,
        bank: &Bank,
    ) -> RuntimeTransaction<SanitizedTransaction> {
        let tx = VersionedTransaction::from(Transaction::new_signed_with_payer(
            instructions,
            Some(&payer.pubkey()),
            &[payer],
            bank.last_blockhash(),
        ));
        RuntimeTransaction::try_create(
            tx,
            MessageHash::Compute,
            bank,
            bank.get_reserved_account_keys(),
        )
        .unwrap()
    }

    /// Returns this validator's `TipDistributionAccount` PDA and bump for the provided epoch.
    pub(crate) fn tip_distribution_account(&self, epoch: Epoch) -> (Pubkey, u8) {
        Pubkey::find_program_address(
            &[
                b"TIP_DISTRIBUTION_ACCOUNT",
                self.tip_distribution_account_config.vote_account.as_ref(),
                &epoch.to_le_bytes(),
            ],
            &self.tip_distribution_program_info.program_id,
        )
    }

    /// Returns whether `key` should be initialized. Since anyone can derive a PDA and send it
    /// lamports we must also check the owner is the program.
    fn needs_init(bank: &Bank, key: &Pubkey, program_id: &Pubkey) -> bool {
        bank.get_account(key)
            .is_none_or(|account| account.owner() != program_id)
    }

    /// Creates an [Initialize] transaction object.
    pub fn initialize_tip_distribution_config_tx(
        &self,
        bank: &Bank,
        kp: &Keypair,
    ) -> RuntimeTransaction<SanitizedTransaction> {
        let ix = Instruction {
            program_id: self.tip_distribution_program_info.program_id,
            // authority, expired_funds_account, num_epochs_valid, max_validator_commission_bps, bump
            data: [
                &INITIALIZE_DISCRIMINATOR[..],
                kp.pubkey().as_ref(),
                kp.pubkey().as_ref(),
                &10u64.to_le_bytes(),
                &10_000u16.to_le_bytes(),
                &[self.tip_distribution_program_info.config_pda_and_bump.1],
            ]
            .concat(),
            accounts: vec![
                AccountMeta::new(
                    self.tip_distribution_program_info.config_pda_and_bump.0,
                    false,
                ),
                AccountMeta::new_readonly(system_program::id(), false),
                AccountMeta::new(kp.pubkey(), true),
            ],
        };

        Self::runtime_transaction(&[ix], kp, bank)
    }

    /// Creates an [InitializeTipDistributionAccount] transaction object for the given PDA and bump.
    pub fn initialize_tip_distribution_account_tx(
        &self,
        bank: &Bank,
        kp: &Keypair,
        (tip_distribution_account, bump): (Pubkey, u8),
    ) -> RuntimeTransaction<SanitizedTransaction> {
        let config = &self.tip_distribution_account_config;
        let ix = Instruction {
            program_id: self.tip_distribution_program_info.program_id,
            data: [
                &INITIALIZE_TIP_DISTRIBUTION_ACCOUNT_DISCRIMINATOR[..],
                config.merkle_root_upload_authority.as_ref(),
                &config.commission_bps.to_le_bytes(),
                &[bump],
            ]
            .concat(),
            accounts: vec![
                AccountMeta::new_readonly(
                    self.tip_distribution_program_info.config_pda_and_bump.0,
                    false,
                ),
                AccountMeta::new(tip_distribution_account, false),
                AccountMeta::new_readonly(config.vote_account, false),
                AccountMeta::new(kp.pubkey(), true),
                AccountMeta::new_readonly(system_program::id(), false),
                AccountMeta::new_readonly(
                    self.tip_distribution_program_info
                        .validator_payout_config_pda,
                    false,
                ),
            ],
        };

        Self::runtime_transaction(&[ix], kp, bank)
    }

    /// Builds a transaction that changes the current tip receiver to new_tip_receiver.
    /// The on-chain program will transfer tips sitting in the tip accounts to the tip receiver
    /// before changing ownership.
    pub fn build_change_tip_receiver_and_block_builder_tx(
        &self,
        old_tip_receiver: &Pubkey,
        new_tip_receiver: &Pubkey,
        bank: &Bank,
        keypair: &Keypair,
        old_block_builder: &Pubkey,
        block_builder: &Pubkey,
        block_builder_commission: u64,
    ) -> RuntimeTransaction<SanitizedTransaction> {
        let change_tip_ix = Instruction {
            program_id: self.tip_payment_program_info.program_id,
            data: CHANGE_TIP_RECEIVER_DISCRIMINATOR.to_vec(),
            accounts: self.accounts_with_tip_pdas(
                &[
                    AccountMeta::new(self.tip_payment_program_info.config_pda_bump.0, false),
                    AccountMeta::new(*old_tip_receiver, false),
                    AccountMeta::new(*new_tip_receiver, false),
                    AccountMeta::new(*old_block_builder, false),
                ],
                &[AccountMeta::new(keypair.pubkey(), true)],
            ),
        };

        let change_block_builder_ix = Instruction {
            program_id: self.tip_payment_program_info.program_id,
            data: [
                &CHANGE_BLOCK_BUILDER_DISCRIMINATOR[..],
                &block_builder_commission.to_le_bytes(),
            ]
            .concat(),
            accounts: self.accounts_with_tip_pdas(
                &[
                    AccountMeta::new(self.tip_payment_program_info.config_pda_bump.0, false),
                    AccountMeta::new(*new_tip_receiver, false), // tip receiver will have just changed in previous ix
                    AccountMeta::new(*old_block_builder, false),
                    AccountMeta::new(*block_builder, false),
                ],
                &[
                    AccountMeta::new(keypair.pubkey(), true),
                    // Metadata can cycle back within one blockhash. An unused read-only account
                    // makes each required crank distinct without adding an instruction or signer.
                    AccountMeta::new_readonly(Pubkey::new_from_array(rand::random()), false),
                ],
            ),
        };
        Self::runtime_transaction(&[change_tip_ix, change_block_builder_ix], keypair, bank)
    }

    /// Return a bundle that is capable of calling the initialize instructions on the two tip payment programs
    /// This is mainly helpful for local development and shouldn't run on testnet and mainnet, assuming the
    /// correct TipManager configuration is set.
    pub fn get_initialize_tip_programs_bundle(
        &self,
        bank: &Bank,
        keypair: &Keypair,
    ) -> SmallVec<[RuntimeTransaction<SanitizedTransaction>; 2]> {
        // SmallVec 2: only init-payment-program + init-distribution-config can be produced here.
        let mut transactions = SmallVec::with_capacity(2);
        let program_id = &self.tip_payment_program_info.program_id;
        if Self::needs_init(bank, &self.tip_payment_config_pubkey(), program_id) {
            info!("should_initialize_tip_payment_program=true");
            transactions.push(self.initialize_tip_payment_program_tx(bank, keypair));
        }

        let program_id = &self.tip_distribution_program_info.program_id;
        if Self::needs_init(bank, &self.tip_distribution_config_pubkey(), program_id) {
            info!("should_initialize_tip_distribution_config=true");
            transactions.push(self.initialize_tip_distribution_config_tx(bank, keypair));
        }

        transactions
    }

    pub fn get_tip_programs_crank_bundle(
        &self,
        bank: &Bank,
        keypair: &Keypair,
        block_builder_fee_info: &BlockBuilderFeeInfo,
    ) -> Result<SmallVec<[RuntimeTransaction<SanitizedTransaction>; 2]>> {
        // SmallVec 2: only init-distribution-account + change-receiver can be produced here.
        let mut transactions = SmallVec::with_capacity(2);
        let tip_distribution_account = self.tip_distribution_account(bank.epoch());
        let program_id = &self.tip_distribution_program_info.program_id;
        if Self::needs_init(bank, &tip_distribution_account.0, program_id) {
            info!("should_init_tip_distribution_account=true");
            transactions.push(self.initialize_tip_distribution_account_tx(
                bank,
                keypair,
                tip_distribution_account,
            ));
        }

        let tip_payment_config = self.get_tip_payment_config_account(bank)?;
        let my_tip_receiver = tip_distribution_account.0;

        if tip_payment_config.tip_receiver() != my_tip_receiver
            || tip_payment_config.block_builder() != block_builder_fee_info.block_builder
            || tip_payment_config.block_builder_commission_pct()
                != block_builder_fee_info.block_builder_commission
        {
            debug!("change_tip_receiver=true");
            transactions.push(self.build_change_tip_receiver_and_block_builder_tx(
                &tip_payment_config.tip_receiver(),
                &my_tip_receiver,
                bank,
                keypair,
                &tip_payment_config.block_builder(),
                &block_builder_fee_info.block_builder,
                block_builder_fee_info.block_builder_commission,
            ));
        }

        Ok(transactions)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        solana_account::AccountSharedData,
        solana_native_token::LAMPORTS_PER_SOL,
        solana_program_binaries::{jito_tip_distribution, jito_tip_payment},
        solana_runtime::genesis_utils::create_genesis_config,
        std::sync::Arc,
    };

    const COMMISSION_BPS: u16 = 11;
    const BUMP: u8 = 254;

    /// Index of `validator_payout_config`. It is last so that program versions predating the
    /// account simply ignore the trailing meta.
    const PAYOUT_CONFIG_INDEX: usize = 5;

    struct Fixture {
        bank: Arc<Bank>,
        _bank_forks: Arc<std::sync::RwLock<solana_runtime::bank_forks::BankForks>>,
        tip_manager: TipManager,
        identity: Keypair,
        vote_account: Pubkey,
        merkle_root_upload_authority: Pubkey,
        tip_distribution_account: Pubkey,
    }

    impl Fixture {
        fn new() -> Self {
            let genesis_config_info = create_genesis_config(1_000 * LAMPORTS_PER_SOL);
            let (bank, bank_forks) =
                Bank::new_with_bank_forks_for_tests(&genesis_config_info.genesis_config);

            let identity = Keypair::new();
            let vote_account = Pubkey::new_unique();
            let merkle_root_upload_authority = Pubkey::new_unique();
            let tip_manager = TipManager::new(TipManagerConfig {
                tip_payment_program_id: Pubkey::from(jito_tip_payment::id().to_bytes()),
                tip_distribution_program_id: Pubkey::from(jito_tip_distribution::id().to_bytes()),
                tip_distribution_account_config: TipDistributionAccountConfig {
                    merkle_root_upload_authority,
                    vote_account,
                    commission_bps: COMMISSION_BPS,
                },
            });

            Self {
                bank,
                _bank_forks: bank_forks,
                tip_manager,
                identity,
                vote_account,
                merkle_root_upload_authority,
                tip_distribution_account: Pubkey::new_unique(),
            }
        }

        fn program_id(&self) -> Pubkey {
            self.tip_manager.tip_distribution_program_info.program_id
        }

        fn payout_config_pda(&self) -> Pubkey {
            self.tip_manager
                .tip_distribution_program_info
                .validator_payout_config_pda
        }

        /// Writes an account at the payout config PDA with the given owner.
        fn store_payout_config_pda(&self, owner: &Pubkey, data_len: usize) {
            let lamports = self
                .bank
                .rent_collector()
                .rent
                .minimum_balance(data_len)
                .max(1);
            self.bank.store_account(
                &self.payout_config_pda(),
                &AccountSharedData::new_with_data(lamports, vec![0u8; data_len], owner),
            );
        }

        /// The `(pubkey, is_signer, is_writable)` triples of the init-TDA instruction, in order.
        fn init_tda_accounts(&self) -> Vec<(Pubkey, bool, bool)> {
            let tx = self.tip_manager.initialize_tip_distribution_account_tx(
                &self.bank,
                &self.identity,
                (self.tip_distribution_account, BUMP),
            );
            let message = tx.message();
            let keys = message.account_keys();
            let (_, instruction) = message.program_instructions_iter().next().unwrap();
            instruction
                .accounts
                .iter()
                .map(|i| {
                    let index = usize::from(*i);
                    (
                        *keys.get(index).unwrap(),
                        message.is_signer(index),
                        message.is_writable(index),
                    )
                })
                .collect()
        }

        /// The instruction data of the init-TDA instruction.
        fn init_tda_data(&self) -> Vec<u8> {
            let tx = self.tip_manager.initialize_tip_distribution_account_tx(
                &self.bank,
                &self.identity,
                (self.tip_distribution_account, BUMP),
            );
            let message = tx.message();
            let (_, instruction) = message.program_instructions_iter().next().unwrap();
            instruction.data.to_vec()
        }
    }

    /// The program requires `validator_payout_config` and reads this validator's payout terms
    /// from it, so the derived PDA is always passed, read-only and non-signer. Substituting a
    /// placeholder would make the program fall back to arguments the signer controls.
    #[test]
    fn test_init_tda_always_passes_the_payout_config_pda() {
        let fixture = Fixture::new();

        // (pubkey, is_signer, is_writable)
        let expected = (fixture.payout_config_pda(), false, false);
        assert_ne!(fixture.payout_config_pda(), fixture.program_id());

        // The account need not exist yet: a missing config must still be passed, so the program
        // fails with `AccountNotInitialized` instead of silently using the instruction arguments.
        assert!(
            fixture
                .bank
                .get_account(&fixture.payout_config_pda())
                .is_none()
        );
        assert_eq!(fixture.init_tda_accounts()[PAYOUT_CONFIG_INDEX], expected);

        // Nothing about on-chain state changes which account is selected.
        for owner in [fixture.program_id(), system_program::id()] {
            fixture.store_payout_config_pda(&owner, 0);
            assert_eq!(fixture.init_tda_accounts()[PAYOUT_CONFIG_INDEX], expected);
        }
    }

    /// The required accounts keep their order, signer and writable flags, and the instruction
    /// data is unchanged: the payout config travels only as an account.
    #[test]
    fn test_init_tda_payout_config_does_not_disturb_the_instruction() {
        let fixture = Fixture::new();
        let accounts = fixture.init_tda_accounts();

        assert_eq!(accounts.len(), PAYOUT_CONFIG_INDEX + 1);
        assert_eq!(
            accounts[..PAYOUT_CONFIG_INDEX],
            [
                (
                    fixture
                        .tip_manager
                        .tip_distribution_program_info
                        .config_pda_and_bump
                        .0,
                    false,
                    false
                ),
                // The TDA being created, and the fee-paying signer, are the only writable accounts.
                (fixture.tip_distribution_account, false, true),
                (fixture.vote_account, false, false),
                (fixture.identity.pubkey(), true, true),
                (system_program::id(), false, false),
            ]
        );

        assert_eq!(
            fixture.init_tda_data(),
            [
                &INITIALIZE_TIP_DISTRIBUTION_ACCOUNT_DISCRIMINATOR[..],
                fixture.merkle_root_upload_authority.as_ref(),
                &COMMISSION_BPS.to_le_bytes(),
                &[BUMP],
            ]
            .concat()
        );
    }

    /// The PDA is seeded by this validator's vote account, so another validator's config can
    /// never be substituted.
    #[test]
    fn test_payout_config_pda_is_seeded_by_vote_account() {
        let fixture = Fixture::new();

        assert_eq!(
            fixture.payout_config_pda(),
            Pubkey::find_program_address(
                &[b"VALIDATOR_PAYOUT_CONFIG", fixture.vote_account.as_ref()],
                &fixture.program_id(),
            )
            .0
        );

        // A different vote account yields a different config.
        let other = Pubkey::find_program_address(
            &[b"VALIDATOR_PAYOUT_CONFIG", Pubkey::new_unique().as_ref()],
            &fixture.program_id(),
        )
        .0;
        assert_ne!(fixture.payout_config_pda(), other);
    }
}
