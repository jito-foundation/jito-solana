//! This module contains logic for connecting to an external Relayer and Block Engine.
//! The Relayer acts as an external TPU and TPU Forward socket while the Block Engine
//! is tasked with streaming high value bundles to the validator. The validator can run
//! in one of 3 modes:
//!     1. Connected to Relayer and Block Engine.
//!         - This is the ideal mode as it increases the probability of building the most profitable blocks.
//!     2. Connected only to Relayer.
//!         - A validator may choose to run in this mode if the main concern is to offload ingress traffic deduplication and sig-verification.
//!     3. Connected only to Block Engine.
//!         - Running in this mode means pending transactions are not exposed to external actors. This mode is ideal if the validator wishes
//!           to accept bundles while maintaining some level of privacy for in-flight transactions.

mod auth;
pub mod block_engine_stage;
pub mod fetch_stage_manager;
pub mod relayer_stage;

use {
    std::{
        net::{AddrParseError, SocketAddr},
        result,
        time::Duration,
    },
    thiserror::Error,
    tonic::{Response, Status},
};

type Result<T> = result::Result<T, ProxyError>;
type HeartbeatEvent = (SocketAddr, SocketAddr);

#[derive(Error, Debug)]
pub enum ProxyError {
    #[error("GrpcError: code={code}, message={message}")]
    GrpcError { code: tonic::Code, message: String },

    #[error("stream disconnected")]
    GrpcStreamDisconnected,

    #[error("heartbeat error")]
    HeartbeatChannelError,

    #[error("heartbeat expired")]
    HeartbeatExpired,

    #[error("error forwarding packet to banking stage")]
    PacketForwardError,

    #[error("missing tpu config: {0:?}")]
    MissingTpuSocket(String),

    #[error("invalid socket address: {0:?}")]
    InvalidSocketAddress(#[from] AddrParseError),

    #[error("AuthenticationConnectionTimeout")]
    AuthenticationConnectionTimeout,

    #[error("AuthenticationTimeout")]
    AuthenticationTimeout,

    #[error("AuthenticationConnectionError: {0:?}")]
    AuthenticationConnectionError(String),

    #[error("BlockEngineConfigChanged")]
    BlockEngineConfigChanged,

    #[error("RelayerConfigChanged")]
    RelayerConfigChanged,

    #[error("ValidatorIdentityChanged")]
    ValidatorIdentityChanged,

    #[error("BamEnabled")]
    BamEnabled,

    #[error("BlockEngineConnectionTimeout")]
    BlockEngineConnectionTimeout,

    #[error("BlockEngineEndpointError: {0:?}")]
    BlockEngineEndpointError(String),

    #[error("BlockEngineConnectionError: {0:?}")]
    BlockEngineConnectionError(Box<tonic::transport::Error>),

    #[error("BlockEngineRequestError: code={code}, message={message}")]
    BlockEngineRequestError { code: tonic::Code, message: String },

    #[error("RelayerConnectionTimeout")]
    RelayerConnectionTimeout,

    #[error("RelayerConnectionError: {0:?}")]
    RelayerConnectionError(String),

    #[error("AuthenticationError: code={code}, message={message}")]
    AuthenticationError { code: tonic::Code, message: String },

    #[error("AuthenticationPermissionDenied")]
    AuthenticationPermissionDenied,

    #[error("BadAuthenticationToken: {0:?}")]
    BadAuthenticationToken(String),

    #[error("MethodTimeout: {0:?}")]
    MethodTimeout(String),

    #[error("MethodError: code={code}, message={message}")]
    MethodError { code: tonic::Code, message: String },
}

/// An error and its sources; tonic's transport error alone prints only "transport error".
pub(crate) fn error_chain(err: &dyn std::error::Error) -> String {
    let mut out = err.to_string();
    let mut source = err.source();
    while let Some(err) = source {
        // A Status prints its own sources and metadata; its code and message say enough.
        if let Some(status) = err.downcast_ref::<tonic::Status>() {
            return format!("{out}: {:?}: {}", status.code(), status.message());
        }
        // tonic's ConnectError prints its inner error, which is also its source.
        let text = err.to_string();
        if !out.ends_with(&text) {
            out = format!("{out}: {text}");
        }
        source = err.source();
    }
    out
}

const SANITIZED_MESSAGE_LIMIT: usize = 128;

fn sanitize_status_message_for_influx(input: &str) -> String {
    input
        .chars()
        .filter(|c| matches!(c, 'a'..='z' | 'A'..='Z' | '0'..='9' | '_' | '-' | ' '))
        .take(SANITIZED_MESSAGE_LIMIT)
        .collect()
}

/// Runs a gRPC call, mapping a timeout or an error status to `ProxyError`.
async fn call_with_timeout<T>(
    method: &str,
    duration: Duration,
    call: impl Future<Output = result::Result<Response<T>, Status>>,
) -> Result<T> {
    tokio::time::timeout(duration, call)
        .await
        .map_err(|_| ProxyError::MethodTimeout(method.to_string()))?
        .map(Response::into_inner)
        .map_err(|status| ProxyError::MethodError {
            code: status.code(),
            message: sanitize_status_message_for_influx(status.message()),
        })
}

impl From<Status> for ProxyError {
    fn from(status: Status) -> Self {
        ProxyError::GrpcError {
            code: status.code(),
            message: sanitize_status_message_for_influx(status.message()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sanitize_status_message_for_influx() {
        let input = r#"Relayer is unhealthy!!! @@@ Please "try" \again\ when {it's} [healthy]."#;
        let expected = "Relayer is unhealthy  Please try again when its healthy";
        assert_eq!(sanitize_status_message_for_influx(input), expected);
    }

    #[test]
    fn test_error_chain_takes_status_code_and_message() {
        let err = crate::bam_connection::TryInitError::from(tonic::Status::permission_denied(
            "Validator is not on the leader schedule",
        ));
        assert_eq!(
            error_chain(&err),
            "Failed to start stream: PermissionDenied: Validator is not on the leader schedule"
        );
    }
}
