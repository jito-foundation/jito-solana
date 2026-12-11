//! Asynchronous stake-meta snapshot candidate generation.

use {
    crate::{
        CandidateIdentity,
        artifact_store::{ArtifactStore, ArtifactStoreError},
        config::TipRouterSnapshotConfig,
        stake_meta::{self, StakeMetaError},
    },
    crossbeam_channel::Sender,
    solana_runtime::bank::Bank,
    std::{
        io,
        panic::{AssertUnwindSafe, catch_unwind},
        path::PathBuf,
        sync::Arc,
        thread::{Builder, JoinHandle},
    },
};

#[derive(Debug, thiserror::Error)]
pub(crate) enum SnapshotWorkerError {
    #[error("stake metadata collection failed: {0}")]
    StakeMeta(#[from] StakeMetaError),
    #[error("artifact store failed: {0}")]
    ArtifactStore(#[from] ArtifactStoreError),
    #[error("worker panicked")]
    Panicked,
}

pub(crate) type SnapshotWorkerResult = Result<PathBuf, SnapshotWorkerError>;

pub(crate) struct WorkerCompletion {
    pub(crate) candidate: CandidateIdentity,
    pub(crate) outcome: SnapshotWorkerResult,
}

pub(crate) fn spawn(
    config: TipRouterSnapshotConfig,
    artifact_store: ArtifactStore,
    candidate: CandidateIdentity,
    parent_bank: Arc<Bank>,
    completion_sender: Sender<WorkerCompletion>,
) -> io::Result<JoinHandle<()>> {
    spawn_worker(candidate, completion_sender, move || {
        generate_and_write_snapshot(&config, &artifact_store, candidate, parent_bank)
    })
}

fn spawn_worker(
    candidate: CandidateIdentity,
    completion_sender: Sender<WorkerCompletion>,
    work: impl FnOnce() -> SnapshotWorkerResult + Send + 'static,
) -> io::Result<JoinHandle<()>> {
    Builder::new()
        .name(format!(
            "tipRtSnapshot-{}-{}",
            candidate.epoch, candidate.slot
        ))
        .spawn(move || {
            // A validator's panic hook exits first; anywhere else a panic is a failed worker.
            let outcome =
                catch_unwind(AssertUnwindSafe(work)).unwrap_or(Err(SnapshotWorkerError::Panicked));
            let _ = completion_sender.send(WorkerCompletion { candidate, outcome });
        })
}

fn generate_and_write_snapshot(
    config: &TipRouterSnapshotConfig,
    artifact_store: &ArtifactStore,
    candidate: CandidateIdentity,
    parent_bank: Arc<Bank>,
) -> SnapshotWorkerResult {
    // The account state needed for stake metadata is captured immediately, so the worker can drop
    // its Arc<Bank> before building the collection.
    let stake_meta = stake_meta::generate_stake_meta_collection(
        parent_bank,
        &config.tip_distribution_program_id,
        &config.priority_fee_distribution_program_id,
        &config.tip_payment_program_id,
    )?;

    Ok(artifact_store.write_candidate(candidate, &stake_meta)?)
}

#[cfg(test)]
mod tests {
    use {super::*, solana_runtime::bank::BankId};

    #[test]
    fn panicking_worker_reports_a_failure() {
        let (sender, receiver) = crossbeam_channel::unbounded();
        let candidate = CandidateIdentity {
            epoch: 1,
            slot: 2,
            bank_id: BankId::new(3),
        };
        spawn_worker(candidate, sender, || panic!("snapshot worker test panic"))
            .unwrap()
            .join()
            .unwrap();
        let completion = receiver.try_recv().unwrap();
        assert_eq!(completion.candidate, candidate);
        assert!(matches!(
            completion.outcome,
            Err(SnapshotWorkerError::Panicked)
        ));
    }
}
