use {
    crossbeam_channel::{Receiver, RecvTimeoutError, Sender},
    rayon::ThreadPool,
    solana_perf::{packet::PacketBatch, sigverify::ed25519_verify},
    std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        thread::{self, JoinHandle, spawn},
        time::{Duration, Instant},
    },
};

pub struct BundleSigverifyStage {
    thread: JoinHandle<()>,
}

impl BundleSigverifyStage {
    pub fn new(
        thread_pool: ThreadPool,
        receiver: Receiver<Vec<PacketBatch>>,
        sender: Sender<PacketBatch>,
        exit: Arc<AtomicBool>,
    ) -> Self {
        let thread = spawn(move || Self::sigverify_service(thread_pool, receiver, sender, exit));
        Self { thread }
    }

    pub fn join(self) -> thread::Result<()> {
        self.thread.join()
    }

    fn sigverify_service(
        thread_pool: ThreadPool,
        receiver: Receiver<Vec<PacketBatch>>,
        sender: Sender<PacketBatch>,
        exit: Arc<AtomicBool>,
    ) {
        let mut num_packets_received: usize = 0;
        let mut num_bundles_received: usize = 0;
        let mut num_bundles_failed_sigverify: usize = 0;
        let mut num_packets_failed_sigverify: usize = 0;
        let mut num_bundles_failed_send: usize = 0;
        let mut num_packets_failed_send: usize = 0;
        let mut last_update = Instant::now();

        while !exit.load(Ordering::Relaxed) {
            match receiver.recv_timeout(Duration::from_millis(10)) {
                Ok(mut bundles) => {
                    let packet_count: usize = bundles.iter().map(|bundle| bundle.len()).sum();

                    num_bundles_received += bundles.len();
                    num_packets_received += packet_count;

                    ed25519_verify(&thread_pool, &mut bundles, packet_count);

                    for bundle in bundles {
                        let num_packets_failed_sigverify_in_bundle = bundle
                            .iter()
                            .filter(|packet| packet.meta().discard())
                            .count();

                        // all the transactions in the bundle need to be verified to be valid
                        let len = bundle.len();
                        if num_packets_failed_sigverify_in_bundle > 0 {
                            num_bundles_failed_sigverify += 1;
                            num_packets_failed_sigverify += num_packets_failed_sigverify_in_bundle;
                        } else if sender.send(bundle).is_err() {
                            // Keep going so the rest of the batch is counted too.
                            warn!("failed to send verified packet bundle");
                            num_bundles_failed_send += 1;
                            num_packets_failed_send += len;
                        }
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }

            if num_bundles_received > 0 && last_update.elapsed().as_millis() > 20 {
                datapoint_info!(
                    "bundle_sigverify_stage",
                    ("num_bundles_received", num_bundles_received, i64),
                    ("num_packets_received", num_packets_received, i64),
                    (
                        "num_bundles_failed_sigverify",
                        num_bundles_failed_sigverify,
                        i64
                    ),
                    (
                        "num_packets_failed_sigverify",
                        num_packets_failed_sigverify,
                        i64
                    ),
                    ("num_bundles_failed_send", num_bundles_failed_send, i64),
                    ("num_packets_failed_send", num_packets_failed_send, i64),
                );
                num_packets_received = 0;
                num_bundles_received = 0;
                num_bundles_failed_sigverify = 0;
                num_packets_failed_sigverify = 0;
                num_bundles_failed_send = 0;
                num_packets_failed_send = 0;
                last_update = Instant::now();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::banking_stage::transaction_scheduler::bam_receive_and_buffer::tests::large_v1_transfer_transaction,
        crossbeam_channel::bounded,
        solana_hash::Hash,
        solana_keypair::{Keypair, Signature},
        solana_perf::{packet::BytesPacket, test_tx::test_tx},
        solana_transaction::Transaction,
    };

    /// Runs the stage on one batch of bundles and returns the bundles it verified.
    fn verify(bundles: Vec<PacketBatch>) -> Vec<PacketBatch> {
        let thread_pool = rayon::ThreadPoolBuilder::new().build().unwrap();
        let (unverified_sender, unverified_receiver) = bounded(1024);
        let (verified_sender, verified_receiver) = bounded(1024);
        unverified_sender.send(bundles).unwrap();
        // The stage drains the channel, then exits on disconnect.
        drop(unverified_sender);
        BundleSigverifyStage::new(
            thread_pool,
            unverified_receiver,
            verified_sender,
            Arc::default(),
        )
        .join()
        .unwrap();
        verified_receiver.iter().collect()
    }

    fn packet_bundle(transactions: &[Transaction]) -> PacketBatch {
        PacketBatch::from(
            transactions
                .iter()
                .map(|tx| BytesPacket::from_data(tx).unwrap())
                .collect::<Vec<_>>(),
        )
    }

    #[test]
    fn test_bundle_sigverify_stage_many_packets_all_valid() {
        let txs_1 = (0..3).map(|_| test_tx()).collect::<Vec<_>>();
        let txs_2 = (0..4).map(|_| test_tx()).collect::<Vec<_>>();
        let verified = verify(vec![packet_bundle(&txs_1), packet_bundle(&txs_2)]);

        assert_eq!(verified.len(), 2);
        for (txs, bundle) in [txs_1, txs_2].into_iter().zip(verified) {
            assert_eq!(bundle.len(), txs.len());
            assert!(bundle.iter().all(|packet| !packet.meta().discard()));
            let txs_after: Vec<Transaction> = bundle
                .iter()
                .map(|packet| bincode::deserialize(packet.data(..).unwrap()).unwrap())
                .collect();
            assert_eq!(txs, txs_after);
        }
    }

    #[test]
    fn test_bundle_sigverify_stage_many_packets_some_invalid() {
        let mut txs = (0..3).map(|_| test_tx()).collect::<Vec<_>>();
        txs[0].signatures[0] = Signature::default();
        assert!(verify(vec![packet_bundle(&txs)]).is_empty());
    }

    #[test]
    fn test_bundle_sigverify_stage_accepts_tx_v1() {
        let transaction = large_v1_transfer_transaction(&Keypair::new(), Hash::new_unique());
        let packet = BytesPacket::from_bytes(None, wincode::serialize(&transaction).unwrap());

        let verified = verify(vec![PacketBatch::from(vec![packet])]);
        assert_eq!(verified.len(), 1);
        assert_eq!(verified[0].len(), 1);
        assert!(!verified[0].first().unwrap().meta().discard());
    }
}
