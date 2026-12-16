#![cfg(feature = "agave-unstable-api")]
#![allow(clippy::arithmetic_side_effects)]

use {
    arc_swap::ArcSwap,
    smallvec::SmallVec,
    std::{net::SocketAddr, sync::Arc},
};

pub mod broadcast_stage;

pub mod cluster_nodes;

pub mod retransmit_stage;

pub mod sigverify_shreds;

pub use solana_net_utils::PinnedXdpSender as XdpSender;

#[macro_use]
extern crate log;

#[macro_use]
extern crate solana_metrics;

pub type ShredReceiverAddresses = SmallVec<[SocketAddr; 5]>;

pub const MAX_SHRED_RECEIVER_ADDRESSES: usize = 32;

/// External shred receivers, outside the turbine tree: `--shred-receiver-address`
/// (broadcast) or `--shred-retransmit-receiver-address` (retransmit), BAM,
/// shredstream, and the leader-broadcast or turbine-root multicast group.
#[derive(Clone, Default)]
pub struct ShredReceivers {
    pub configured: Arc<ArcSwap<ShredReceiverAddresses>>,
    pub bam: Arc<ArcSwap<ShredReceiverAddresses>>,
    pub shredstream: Arc<ArcSwap<Option<SocketAddr>>>,
    pub multicast: Arc<ArcSwap<Option<SocketAddr>>>,
}
