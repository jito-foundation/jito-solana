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
    crate::{proto_packet_to_packet, tonic_endpoint},
    reqwest::Url,
    solana_perf::packet::{BytesPacket, PacketBatch},
    std::{
        net::{AddrParseError, SocketAddr},
        result,
        thread::{Builder, JoinHandle},
        time::Duration,
    },
    thiserror::Error,
    tonic::{Response, Status, transport::Endpoint},
};

const CONNECTION_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECTION_BACKOFF: Duration = Duration::from_secs(5);
const METRICS_TICK: Duration = Duration::from_secs(1);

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

/// Tonic also accepts a URL without a scheme, which never connects, with an unknown one, which
/// connects in plain text, or with an invalid port, which it replaces with the default.
fn parse_url(url: &str) -> result::Result<Url, String> {
    Url::parse(url)
        .ok()
        .filter(|url| matches!(url.scheme(), "http" | "https") && url.port() != Some(0))
        .ok_or_else(|| format!("expected http(s)://host[:port], got {url}"))
}

fn endpoint_from_url(url: &str) -> result::Result<Endpoint, String> {
    tonic_endpoint::endpoint_from_url(parse_url(url)?.as_str()).map_err(|err| error_chain(&err))
}

/// Checks a relayer or block engine URL argument. An empty one disconnects.
pub fn validate_url_arg(url: String) -> result::Result<(), String> {
    if !url.is_empty() {
        parse_url(&url)?;
    }
    Ok(())
}

/// Runs `start()` on a new thread, in a runtime whose two workers only drive gRPC connections
/// and the block engine's endpoint RTT probes; stream handling runs in `block_on` on the new
/// thread.
fn spawn_runtime_thread<F: Future<Output = ()>>(
    name: &str,
    runtime_name: &'static str,
    start: impl FnOnce() -> F + Send + 'static,
) -> JoinHandle<()> {
    Builder::new()
        .name(name.to_string())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name(runtime_name)
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(start());
        })
        .unwrap()
}

// Hot spares hit this on every retry, so it is logged, not reported.
fn warn_permission_denied(service: &str) {
    warn!("{service} permission denied. not on leader schedule. ignore if hot-spare.")
}

/// Reports the error that ended a stage's connection attempt.
fn report_proxy_error(err: ProxyError, service: &str, datapoint: &'static str) {
    match err {
        ProxyError::AuthenticationPermissionDenied => warn_permission_denied(service),
        ProxyError::BamEnabled => {}
        err => datapoint_warn!(
            datapoint,
            ("count", 1, i64),
            ("error", err.to_string(), String),
        ),
    }
}

fn proto_packets_to_batch(packets: Vec<jito_protos::proto::packet::Packet>) -> PacketBatch {
    PacketBatch::from(
        packets
            .into_iter()
            .map(proto_packet_to_packet)
            .collect::<Vec<BytesPacket>>(),
    )
}

/// An error and its sources; tonic's transport error alone prints only "transport error".
pub(crate) fn error_chain(err: &dyn std::error::Error) -> String {
    let mut out = err.to_string();
    let mut source = err.source();
    while let Some(err) = source {
        // A Status's Display repeats its source in Debug form, so take its code and message.
        let text = match err.downcast_ref::<tonic::Status>() {
            Some(status) => format!("{:?}: {}", status.code(), status.message()),
            None => err.to_string(),
        };
        // tonic's ConnectError prints its inner error, which is also its source, and
        // `Status::from_error` copies its source's text into its message.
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
    fn test_error_chain_takes_status_code_message_and_source() {
        let err = crate::bam_connection::TryInitError::from(tonic::Status::permission_denied(
            "Validator is not on the leader schedule",
        ));
        assert_eq!(
            error_chain(&err),
            "Failed to start stream: PermissionDenied: Validator is not on the leader schedule"
        );

        // `Status::from_error` copies its source's text into its message; walk on past it.
        #[derive(Debug, thiserror::Error)]
        #[error("h2 protocol error")]
        struct H2Error(#[source] std::io::Error);
        let status = tonic::Status::from_error(Box::new(H2Error(std::io::Error::other(
            "connection reset by peer",
        ))));
        let err = crate::bam_connection::TryInitError::from(status);
        assert_eq!(
            error_chain(&err),
            "Failed to start stream: Unknown: h2 protocol error: connection reset by peer"
        );
    }
}
