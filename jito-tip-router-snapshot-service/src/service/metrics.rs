use {
    crate::{CandidateIdentity, snapshot_worker::SnapshotWorkerResult},
    solana_metrics::{datapoint_error, datapoint_info},
    std::fmt::Display,
};

const ERROR_METRIC: &str = "tip_router_snapshot_service-error";

// The variant names are the datapoint's `event` values.
#[allow(clippy::enum_variant_names)]
#[derive(strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub(super) enum CandidateFailureEvent {
    CleanupFailed,
    PublicationFailed,
    SpawnFailed,
    WorkerFailed,
}

pub(super) fn report_candidate_failure(
    event: CandidateFailureEvent,
    error: impl Display,
    candidate: CandidateIdentity,
) {
    let event: &'static str = event.into();
    datapoint_error!(
        ERROR_METRIC,
        ("event", event, String),
        ("error", error.to_string(), String),
        ("epoch", candidate.epoch as i64, i64),
        ("slot", candidate.slot as i64, i64),
    );
}

pub(super) fn report_worker_outcome(outcome: &SnapshotWorkerResult, candidate: CandidateIdentity) {
    match outcome {
        Ok(_) => datapoint_info!(
            "tip_router_snapshot_service-written",
            ("epoch", candidate.epoch as i64, i64),
            ("slot", candidate.slot as i64, i64),
        ),
        Err(error) => {
            report_candidate_failure(CandidateFailureEvent::WorkerFailed, error, candidate);
        }
    }
}

pub(super) fn report_fatal_exit(error: impl Display) {
    datapoint_error!(
        ERROR_METRIC,
        ("event", "fatal_exit", String),
        ("error", error.to_string(), String),
    );
}

#[cfg(test)]
mod tests {
    use super::CandidateFailureEvent::*;

    #[test]
    fn candidate_failure_event_names_are_stable() {
        assert_eq!(
            [CleanupFailed, PublicationFailed, SpawnFailed, WorkerFailed].map(<&str>::from),
            [
                "cleanup_failed",
                "publication_failed",
                "spawn_failed",
                "worker_failed"
            ]
        );
    }
}
