use {
    crate::{
        CandidateIdentity,
        artifact_store::ArtifactStore,
        config::TipRouterSnapshotConfig,
        snapshot_worker::{self, WorkerCompletion},
    },
    crossbeam_channel::Sender,
    log::warn,
    solana_runtime::bank::Bank,
    std::{collections::HashMap, io, sync::Arc, thread::JoinHandle},
};

pub(super) struct SnapshotWorkerPool {
    workers: HashMap<CandidateIdentity, JoinHandle<()>>,
    completion_sender: Sender<WorkerCompletion>,
}

impl SnapshotWorkerPool {
    pub(super) fn new(completion_sender: Sender<WorkerCompletion>) -> Self {
        Self {
            workers: HashMap::new(),
            completion_sender,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.workers.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.workers.is_empty()
    }

    pub(super) fn spawn(
        &mut self,
        config: TipRouterSnapshotConfig,
        artifact_store: ArtifactStore,
        candidate: CandidateIdentity,
        parent_bank: Arc<Bank>,
    ) -> io::Result<()> {
        let worker = snapshot_worker::spawn(
            config,
            artifact_store,
            candidate,
            parent_bank,
            self.completion_sender.clone(),
        )?;
        self.workers.insert(candidate, worker);
        Ok(())
    }

    pub(super) fn complete_worker(
        &mut self,
        completion: WorkerCompletion,
    ) -> Option<WorkerCompletion> {
        let candidate = completion.candidate;
        let Some(worker) = self.workers.remove(&candidate) else {
            warn!("received duplicate or unknown worker completion for {candidate}");
            return None;
        };
        // The worker already sent its completion and catches its own panics, so the join
        // can't fail.
        let _ = worker.join();
        Some(completion)
    }
}
