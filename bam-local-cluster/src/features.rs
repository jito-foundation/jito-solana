//! Explicit feature baselines for local-cluster experiments.
use {
    agave_feature_set::FEATURE_NAMES,
    anyhow::{Context, Result, ensure},
    serde::{Deserialize, Serialize},
    solana_account::Account,
    solana_commitment_config::CommitmentConfig,
    solana_epoch_schedule::{EpochSchedule, MINIMUM_SLOTS_PER_EPOCH},
    solana_feature_gate_interface::{self as feature, Feature},
    solana_genesis_config::GenesisConfig,
    solana_pubkey::Pubkey,
    solana_rpc_client::rpc_client::RpcClient,
    solana_runtime::{
        genesis_utils::{activate_alpenglow_at_genesis, activate_feature},
        leader_schedule_utils::leader_slot_index,
    },
    std::{collections::BTreeMap, fs, path::Path, str::FromStr},
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FeatureFile {
    features: FeatureConfig,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FeatureConfig {
    baseline: String,
    #[serde(default)]
    enable: Vec<String>,
    #[serde(default)]
    disable: Vec<String>,
    #[serde(default)]
    activate_next_epoch: Vec<String>,
    #[serde(default)]
    activate_at_epoch: BTreeMap<String, u64>,
    /// Fixed epoch length without warmup, so pending features activate at this slot.
    slots_per_epoch: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum FeatureState {
    Active,
    Pending,
    Inactive,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FeatureSnapshot {
    source: String,
    // RPC batches can observe different finalized slots; preserve the range.
    first_observed_slot: u64,
    last_observed_slot: u64,
    features: BTreeMap<String, FeatureState>,
}

#[derive(Debug)]
pub struct ResolvedFeatures {
    states: BTreeMap<Pubkey, FeatureState>,
    scheduled: BTreeMap<Pubkey, u64>,
    slots_per_epoch: Option<u64>,
}

fn known_id(value: &str) -> Result<Pubkey> {
    let id = Pubkey::from_str(value).with_context(|| format!("invalid feature ID: {value}"))?;
    ensure!(
        FEATURE_NAMES.contains_key(&id),
        "unknown feature ID in this build: {id}"
    );
    Ok(id)
}

impl FeatureSnapshot {
    fn from_rpc(client: &RpcClient) -> Result<Self> {
        let mut ids = FEATURE_NAMES.keys().copied().collect::<Vec<_>>();
        ids.sort();
        let mut snapshot = Self {
            source: client.url(),
            first_observed_slot: u64::MAX,
            last_observed_slot: 0,
            features: BTreeMap::new(),
        };
        for chunk in ids.chunks(100) {
            let response = client
                .get_multiple_accounts_with_commitment(chunk, CommitmentConfig::finalized())?;
            ensure!(
                response.value.len() == chunk.len(),
                "incomplete feature RPC response"
            );
            snapshot.first_observed_slot = snapshot.first_observed_slot.min(response.context.slot);
            snapshot.last_observed_slot = snapshot.last_observed_slot.max(response.context.slot);
            for (id, account) in chunk.iter().zip(response.value) {
                let state = match account.as_ref().and_then(feature::from_account) {
                    Some(feature) if feature.activated_at.is_some() => FeatureState::Active,
                    Some(_) => FeatureState::Pending,
                    None => FeatureState::Inactive,
                };
                snapshot.features.insert(id.to_string(), state);
            }
        }
        Ok(snapshot)
    }
}

impl ResolvedFeatures {
    pub fn from_file(path: &Path, snapshot_path: &Path) -> Result<Self> {
        let file: FeatureFile = toml::from_str(&fs::read_to_string(path)?)?;
        let config = file.features;
        let baseline = match config.baseline.as_str() {
            "mainnet-beta" => {
                FeatureSnapshot::from_rpc(&RpcClient::new("https://api.mainnet-beta.solana.com"))?
            }
            "testnet" => {
                FeatureSnapshot::from_rpc(&RpcClient::new("https://api.testnet.solana.com"))?
            }
            _ => {
                let baseline_path = path
                    .parent()
                    .unwrap_or(Path::new("."))
                    .join(&config.baseline);
                toml::from_str(
                    &fs::read_to_string(&baseline_path)
                        .with_context(|| format!("reading baseline {}", baseline_path.display()))?,
                )?
            }
        };
        let resolved = Self::resolve(&baseline, &config)?;
        fs::write(snapshot_path, toml::to_string_pretty(&baseline)?)?;
        Ok(resolved)
    }

    fn resolve(baseline: &FeatureSnapshot, config: &FeatureConfig) -> Result<Self> {
        if let Some(slots) = config.slots_per_epoch {
            // Leader windows are aligned to absolute slots, so every epoch must start one.
            ensure!(
                slots >= MINIMUM_SLOTS_PER_EPOCH && leader_slot_index(slots) == 0,
                "slots_per_epoch must be a multiple of 4 (the leader window) and at least \
                 {MINIMUM_SLOTS_PER_EPOCH}: {slots}"
            );
        }
        let mut states = BTreeMap::new();
        let mut scheduled = BTreeMap::new();
        for (ids, state) in [
            (&config.enable, FeatureState::Active),
            (&config.disable, FeatureState::Inactive),
            (&config.activate_next_epoch, FeatureState::Pending),
        ] {
            for value in ids {
                let id = known_id(value)?;
                ensure!(
                    states.insert(id, state).is_none(),
                    "duplicate or conflicting feature override: {id}"
                );
            }
        }
        for (value, epoch) in &config.activate_at_epoch {
            let id = known_id(value)?;
            ensure!(
                [
                    agave_feature_set::alpenglow_fast_leader_handover::id(),
                    agave_feature_set::reduce_slot_time_to_200ms::id(),
                ]
                .contains(&id),
                "scheduled activation is not supported for feature: {id}"
            );
            ensure!(
                *epoch > 0,
                "scheduled feature epoch must be at least 1: {id}"
            );
            ensure!(
                states.insert(id, FeatureState::Inactive).is_none(),
                "duplicate or conflicting feature override: {id}"
            );
            scheduled.insert(id, *epoch);
        }
        for (value, state) in &baseline.features {
            let id =
                Pubkey::from_str(value).with_context(|| format!("invalid feature ID: {value}"))?;
            // A pinned baseline outlives features this build has since removed. They gate nothing
            // here, but an active one keeps its account, as on mainnet, for a validator build
            // that still gates it.
            if !FEATURE_NAMES.contains_key(&id) {
                log::warn!("Baseline feature unknown to this build: {id} ({state:?})");
            }
            // Pending features stay inactive unless explicitly requested.
            let state = match state {
                FeatureState::Active => FeatureState::Active,
                _ => FeatureState::Inactive,
            };
            states.entry(id).or_insert(state);
        }
        // These are already required by the local-cluster vote/program fixtures. Validators no
        // longer start leaders before the Alpenglow migration, so without Alpenglow at genesis the
        // cluster stays at slot 0.
        for id in [
            agave_feature_set::alpenglow::id(),
            agave_feature_set::vote_state_v4::id(),
            agave_feature_set::remaining_compute_units_syscall_enabled::id(),
        ] {
            ensure!(
                states.get(&id) == Some(&FeatureState::Active),
                "local-cluster prerequisite must be active at genesis: {id} ({})",
                FEATURE_NAMES[&id]
            );
        }
        Ok(Self {
            states,
            scheduled,
            slots_per_epoch: config.slots_per_epoch,
        })
    }

    pub fn apply(&self, genesis: &mut GenesisConfig) {
        use agave_feature_set::{
            set_lamports_per_byte_to_696 as rent_696, set_lamports_per_byte_to_1322 as rent_1322,
            set_lamports_per_byte_to_2575 as rent_2575, set_lamports_per_byte_to_5080 as rent_5080,
            set_lamports_per_byte_to_6333 as rent_6333, set_lamports_per_byte_to_6960 as rent_6960,
        };
        if let Some(slots) = self.slots_per_epoch {
            genesis.epoch_schedule = EpochSchedule::custom(slots, slots, false);
        }
        // Rent gates active at genesis run no activation hook, so start at the rent they set, as
        // the bank's hook would: the SIMD-0438 rollback if active, else the lowest SIMD-0437 step.
        if let Some((_, lamports_per_byte)) = [
            (rent_6960::id(), rent_6960::LAMPORTS_PER_BYTE),
            (rent_696::id(), rent_696::LAMPORTS_PER_BYTE),
            (rent_1322::id(), rent_1322::LAMPORTS_PER_BYTE),
            (rent_2575::id(), rent_2575::LAMPORTS_PER_BYTE),
            (rent_5080::id(), rent_5080::LAMPORTS_PER_BYTE),
            (rent_6333::id(), rent_6333::LAMPORTS_PER_BYTE),
        ]
        .into_iter()
        .find(|(id, _)| self.states.get(id) == Some(&FeatureState::Active))
        {
            genesis.rent.lamports_per_byte = lamports_per_byte;
        }
        for id in FEATURE_NAMES.keys() {
            genesis.accounts.remove(id);
        }
        for (id, state) in &self.states {
            let name = FEATURE_NAMES.get(id).unwrap_or(&"unknown to this build");
            log::info!("Local feature {id}: {state:?} ({name})");
            match state {
                FeatureState::Active => activate_feature(genesis, *id),
                FeatureState::Pending => {
                    genesis.accounts.insert(
                        *id,
                        Account::from(feature::create_account(
                            &Feature::default(),
                            genesis.rent.minimum_balance(Feature::size_of()).max(1),
                        )),
                    );
                }
                FeatureState::Inactive => {
                    if let Some(epoch) = self.scheduled.get(id) {
                        let slot = genesis.epoch_schedule.get_first_slot_in_epoch(*epoch);
                        genesis.accounts.insert(
                            *id,
                            Account::from(feature::create_account(
                                &Feature {
                                    activated_at: Some(slot),
                                },
                                genesis.rent.minimum_balance(Feature::size_of()).max(1),
                            )),
                        );
                    }
                }
            }
        }
        activate_alpenglow_at_genesis(genesis);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn baseline() -> FeatureSnapshot {
        FeatureSnapshot {
            source: "fixture".into(),
            first_observed_slot: 42,
            last_observed_slot: 43,
            features: FEATURE_NAMES
                .keys()
                .map(|id| (id.to_string(), FeatureState::Active))
                .collect(),
        }
    }

    fn config() -> FeatureConfig {
        FeatureConfig {
            baseline: "fixture.toml".into(),
            enable: vec![],
            disable: vec![],
            activate_next_epoch: vec![],
            activate_at_epoch: BTreeMap::new(),
            slots_per_epoch: None,
        }
    }

    fn resolve_error(baseline: &FeatureSnapshot, config: &FeatureConfig) -> String {
        ResolvedFeatures::resolve(baseline, config)
            .unwrap_err()
            .to_string()
    }

    #[test]
    fn rpc_snapshot_treats_non_feature_account_as_inactive() {
        use {serde_json::json, solana_rpc_client::api::request::RpcRequest};

        let id = known_id("7VgiehxNxu53KdxgLspGQY8myE6f7UokaWa4jsGcaSz").unwrap();
        let mut ids = FEATURE_NAMES.keys().copied().collect::<Vec<_>>();
        ids.sort();
        let mocks = ids
            .chunks(100)
            .map(|chunk| {
                let accounts = chunk
                    .iter()
                    .map(|key| {
                        if *key == id {
                            json!({
                                "lamports": 1,
                                "data": ["", "base64"],
                                "owner": Pubkey::default().to_string(),
                                "executable": false,
                                "rentEpoch": 0
                            })
                        } else {
                            json!(null)
                        }
                    })
                    .collect::<Vec<_>>();
                (
                    RpcRequest::GetMultipleAccounts,
                    json!({
                        "context": { "slot": 42 },
                        "value": accounts
                    }),
                )
            })
            .collect();
        let client = RpcClient::new_mock_with_mocks_map("succeeds", mocks);
        let snapshot = FeatureSnapshot::from_rpc(&client).unwrap();
        assert_eq!(snapshot.features.len(), FEATURE_NAMES.len());
        assert_eq!(snapshot.features[&id.to_string()], FeatureState::Inactive);
        assert_eq!(snapshot.first_observed_slot, 42);
        assert_eq!(snapshot.last_observed_slot, 42);
    }

    #[test]
    fn example_resolves_with_inactive_baseline() {
        let file: FeatureFile = toml::from_str(include_str!("../features.example.toml")).unwrap();
        let mut baseline = baseline();
        baseline
            .features
            .values_mut()
            .for_each(|state| *state = FeatureState::Inactive);
        let resolved = ResolvedFeatures::resolve(&baseline, &file.features).unwrap();
        assert_eq!(
            resolved.states[&agave_feature_set::alpenglow::id()],
            FeatureState::Active
        );
        assert_eq!(
            resolved.states[&agave_feature_set::reduce_slot_time_to_200ms::id()],
            FeatureState::Active
        );
        assert_eq!(
            resolved.states[&agave_feature_set::alpenglow_fast_leader_handover::id()],
            FeatureState::Pending
        );
    }

    #[test]
    fn baseline_pending_stays_inactive_and_overrides_replace_defaults() {
        let id = agave_feature_set::alpenglow_fast_leader_handover::id();
        let mut baseline = baseline();
        baseline
            .features
            .insert(id.to_string(), FeatureState::Pending);
        let mut config = config();
        let resolved = ResolvedFeatures::resolve(&baseline, &config).unwrap();
        let mut genesis = GenesisConfig::default();
        activate_feature(&mut genesis, id);
        resolved.apply(&mut genesis);
        assert!(!genesis.accounts.contains_key(&id));
        config.enable.push(id.to_string());
        ResolvedFeatures::resolve(&baseline, &config)
            .unwrap()
            .apply(&mut genesis);
        assert_eq!(
            feature::from_account(&genesis.accounts[&id])
                .unwrap()
                .activated_at,
            Some(0)
        );
        config.enable.clear();
        config.disable.push(id.to_string());
        ResolvedFeatures::resolve(&self::baseline(), &config)
            .unwrap()
            .apply(&mut genesis);
        assert!(!genesis.accounts.contains_key(&id));
    }

    #[test]
    fn rejects_unknown_conflicting_and_missing_prerequisite_features() {
        let mut config = config();
        config.enable.push(Pubkey::default().to_string());
        assert!(resolve_error(&baseline(), &config).contains("unknown feature"));
        config.enable = vec![agave_feature_set::alpenglow::id().to_string()];
        config.activate_next_epoch = config.enable.clone();
        assert!(resolve_error(&baseline(), &config).contains("conflicting"));
        config.activate_next_epoch.clear();
        config
            .disable
            .push(agave_feature_set::vote_state_v4::id().to_string());
        assert!(resolve_error(&baseline(), &config).contains("prerequisite"));
    }

    #[test]
    fn keeps_active_baseline_features_unknown_to_this_build() {
        let mut baseline = baseline();
        let (removed_active, removed_pending) = (Pubkey::new_unique(), Pubkey::new_unique());
        baseline
            .features
            .insert(removed_active.to_string(), FeatureState::Active);
        baseline
            .features
            .insert(removed_pending.to_string(), FeatureState::Pending);
        let resolved = ResolvedFeatures::resolve(&baseline, &config()).unwrap();
        let mut genesis = GenesisConfig::default();
        resolved.apply(&mut genesis);
        assert_eq!(
            feature::from_account(&genesis.accounts[&removed_active])
                .unwrap()
                .activated_at,
            Some(0)
        );
        assert!(!genesis.accounts.contains_key(&removed_pending));

        baseline
            .features
            .insert("not-a-pubkey".into(), FeatureState::Active);
        assert!(resolve_error(&baseline, &config()).contains("invalid feature ID"));
    }

    #[test]
    fn snapshot_round_trip_preserves_source_and_pending_state() {
        let mut baseline = baseline();
        let id = agave_feature_set::alpenglow_fast_leader_handover::id();
        baseline
            .features
            .insert(id.to_string(), FeatureState::Pending);
        let directory =
            std::env::temp_dir().join(format!("feature-snapshot-{}", Pubkey::new_unique()));
        fs::create_dir_all(&directory).unwrap();
        fs::write(
            directory.join("baseline.toml"),
            toml::to_string_pretty(&baseline).unwrap(),
        )
        .unwrap();
        fs::write(
            directory.join("features.toml"),
            "[features]\nbaseline = \"baseline.toml\"\n",
        )
        .unwrap();
        let saved = directory.join("saved.toml");
        let replay = ResolvedFeatures::from_file(&directory.join("features.toml"), &saved).unwrap();
        let saved: FeatureSnapshot = toml::from_str(&fs::read_to_string(saved).unwrap()).unwrap();
        assert_eq!(saved.features, baseline.features);
        assert_eq!(saved.first_observed_slot, 42);
        assert_eq!(saved.last_observed_slot, 43);
        assert_eq!(saved.source, "fixture");
        fs::remove_dir_all(directory).unwrap();
        assert_eq!(replay.states[&id], FeatureState::Inactive);
    }

    #[test]
    fn rejects_config_without_alpenglow_at_genesis() {
        let id = agave_feature_set::alpenglow::id().to_string();
        let mut inactive = baseline();
        inactive.features.insert(id.clone(), FeatureState::Inactive);
        let mut config = config();
        assert!(resolve_error(&inactive, &config).contains("prerequisite"));
        config.disable.push(id.clone());
        assert!(resolve_error(&baseline(), &config).contains("prerequisite"));
        config.disable.clear();
        config.activate_next_epoch.push(id.clone());
        assert!(resolve_error(&baseline(), &config).contains("prerequisite"));
        config.activate_next_epoch.clear();
        config.activate_at_epoch.insert(id.clone(), 2);
        assert!(resolve_error(&baseline(), &config).contains("not supported"));
        config.activate_at_epoch.clear();
        config.enable.push(id);
        assert!(ResolvedFeatures::resolve(&inactive, &config).is_ok());
    }

    #[test]
    fn alpenglow_genesis_uses_initializer() {
        let mut genesis = GenesisConfig::default();
        ResolvedFeatures::resolve(&baseline(), &config())
            .unwrap()
            .apply(&mut genesis);
        // The initializer adds the genesis certificate, so rerunning it must change nothing.
        let mut expected = genesis.clone();
        activate_alpenglow_at_genesis(&mut expected);
        assert_eq!(genesis.accounts, expected.accounts);
    }

    #[test]
    fn pending_feature_activates_at_epoch_boundary() {
        use solana_runtime::{bank::Bank, genesis_utils::create_genesis_config_with_leader};
        let id = agave_feature_set::alpenglow_fast_leader_handover::id();
        let mut config = config();
        config.activate_next_epoch.push(id.to_string());
        let mut genesis =
            create_genesis_config_with_leader(1_000_000_000, &Pubkey::new_unique(), 0)
                .genesis_config;
        ResolvedFeatures::resolve(&baseline(), &config)
            .unwrap()
            .apply(&mut genesis);
        let next_epoch = genesis.epoch_schedule.get_first_slot_in_epoch(1);
        let (bank, _bank_forks) = Bank::new_with_bank_forks_for_tests(&genesis);
        assert!(!bank.feature_set.is_active(&id));
        assert_eq!(bank.compute_pending_activation_slot(&id), Some(next_epoch));
        let bank = Bank::new_from_parent(bank, Default::default(), next_epoch);
        assert!(bank.feature_set.is_active(&id));
    }

    #[test]
    fn scheduled_feature_activates_only_at_chosen_epoch() {
        use solana_runtime::{bank::Bank, genesis_utils::create_genesis_config_with_leader};
        let id = agave_feature_set::alpenglow_fast_leader_handover::id();
        let config = toml::from_str::<FeatureFile>(&format!(
            "[features]\nbaseline = \"fixture.toml\"\n[features.activate_at_epoch]\n\"{id}\" = 3\n"
        ))
        .unwrap()
        .features;
        let mut genesis =
            create_genesis_config_with_leader(1_000_000_000, &Pubkey::new_unique(), 0)
                .genesis_config;
        ResolvedFeatures::resolve(&baseline(), &config)
            .unwrap()
            .apply(&mut genesis);
        let epoch_2 = genesis.epoch_schedule.get_first_slot_in_epoch(2);
        let epoch_3 = genesis.epoch_schedule.get_first_slot_in_epoch(3);
        assert_eq!(
            feature::from_account(&genesis.accounts[&id])
                .unwrap()
                .activated_at,
            Some(epoch_3)
        );
        let (bank, _bank_forks) = Bank::new_with_bank_forks_for_tests(&genesis);
        assert!(!bank.feature_set.is_active(&id));
        let bank = Bank::new_from_parent(bank, Default::default(), epoch_2);
        assert!(!bank.feature_set.is_active(&id));
        let bank = Bank::new_from_parent(bank.into(), Default::default(), epoch_3);
        assert!(bank.feature_set.is_active(&id));
    }

    #[test]
    fn genesis_rent_follows_active_rent_gates() {
        use agave_feature_set::{
            set_lamports_per_byte_to_696 as rent_696, set_lamports_per_byte_to_1322 as rent_1322,
            set_lamports_per_byte_to_2575 as rent_2575, set_lamports_per_byte_to_6960 as rent_6960,
        };
        let rent = |disable: &[Pubkey]| {
            let mut config = config();
            config.disable = disable.iter().map(Pubkey::to_string).collect();
            let mut genesis = GenesisConfig::default();
            ResolvedFeatures::resolve(&baseline(), &config)
                .unwrap()
                .apply(&mut genesis);
            genesis.rent.lamports_per_byte
        };
        // 6333 and 5080 active; later steps and the rollback inactive.
        let mainnet = [
            rent_2575::id(),
            rent_1322::id(),
            rent_696::id(),
            rent_6960::id(),
        ];
        assert_eq!(rent(&mainnet), 5080);
        assert_eq!(rent(&[rent_6960::id()]), 696);
        assert_eq!(rent(&[]), 6960);
    }

    #[test]
    fn slots_per_epoch_sets_a_fixed_schedule() {
        let mut config = config();
        config.slots_per_epoch = Some(1000);
        let mut genesis = GenesisConfig::default();
        ResolvedFeatures::resolve(&baseline(), &config)
            .unwrap()
            .apply(&mut genesis);
        assert_eq!(genesis.epoch_schedule.get_first_slot_in_epoch(1), 1000);
        for slots in [MINIMUM_SLOTS_PER_EPOCH - 4, 1001] {
            config.slots_per_epoch = Some(slots);
            assert!(resolve_error(&baseline(), &config).contains("slots_per_epoch"));
        }
    }
}
