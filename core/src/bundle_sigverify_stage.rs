use {
    crate::packet_bundle::{PacketBundle, VerifiedPacketBundle},
    crossbeam_channel::{Receiver, RecvTimeoutError, Sender},
    rayon::ThreadPool,
    solana_perf::sigverify::ed25519_verify,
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
        receiver: Receiver<Vec<PacketBundle>>,
        sender: Sender<VerifiedPacketBundle>,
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
        receiver: Receiver<Vec<PacketBundle>>,
        sender: Sender<VerifiedPacketBundle>,
        exit: Arc<AtomicBool>,
    ) {
        let mut workspace = Vec::with_capacity(100);

        let mut num_packets_received: usize = 0;
        let mut num_bundles_received: usize = 0;
        let mut num_bundles_failed_sigverify: usize = 0;
        let mut num_packets_failed_sigverify: usize = 0;
        let mut num_bundles_failed_send: usize = 0;
        let mut num_packets_failed_send: usize = 0;
        let mut last_update = Instant::now();

        while !exit.load(Ordering::Relaxed) {
            match receiver.recv_timeout(Duration::from_millis(10)) {
                Ok(bundles) => {
                    workspace.extend(bundles.into_iter().map(|bundle| bundle.take()));

                    let packet_count: usize = workspace.iter().map(|bundle| bundle.len()).sum();

                    num_bundles_received += workspace.len();
                    num_packets_received += packet_count;

                    ed25519_verify(&thread_pool, &mut workspace, false, packet_count);

                    for bundle in workspace.drain(..) {
                        let num_packets_failed_sigverify_in_bundle = bundle
                            .iter()
                            .filter(|packet| packet.meta().discard())
                            .count();

                        // all the transactions in the bundle need to be verified to be valid
                        let len = bundle.len();
                        if num_packets_failed_sigverify_in_bundle == 0
                            && sender.send(VerifiedPacketBundle::new(bundle)).is_err()
                        {
                            // Keep going so the rest of the batch is counted too.
                            warn!("failed to send verified packet bundle");
                            num_bundles_failed_send += 1;
                            num_packets_failed_send += len;
                        } else if num_packets_failed_sigverify_in_bundle > 0 {
                            num_bundles_failed_sigverify += 1;
                            num_packets_failed_sigverify += num_packets_failed_sigverify_in_bundle;
                        }
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }

            if (num_bundles_received > 0 || num_packets_received > 0)
                && last_update.elapsed().as_millis() > 20
            {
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
        solana_perf::{
            packet::{BytesPacket, PacketBatch},
            test_tx::test_tx,
        },
        solana_transaction::Transaction,
    };

    fn start_stage(
        unverified_receiver: Receiver<Vec<PacketBundle>>,
        verified_sender: Sender<VerifiedPacketBundle>,
        exit: &Arc<AtomicBool>,
    ) -> BundleSigverifyStage {
        let thread_pool = rayon::ThreadPoolBuilder::new().build().unwrap();
        BundleSigverifyStage::new(
            thread_pool,
            unverified_receiver,
            verified_sender,
            exit.clone(),
        )
    }

    fn packet_bundle(transactions: &[Transaction]) -> PacketBundle {
        PacketBundle::new(PacketBatch::from(
            transactions
                .iter()
                .map(|tx| BytesPacket::from_data(tx).unwrap())
                .collect::<Vec<_>>(),
        ))
    }

    #[test]
    fn test_bundle_sigverify_stage_many_packets_all_valid() {
        let (unverified_sender, unverified_receiver) = bounded(1024);
        let (verified_sender, verified_receiver) = bounded(1024);
        let exit = Arc::new(AtomicBool::new(false));

        let txs_1 = (0..3).map(|_| test_tx()).collect::<Vec<_>>();
        let packet_bundle_1 = packet_bundle(&txs_1);

        let txs_2 = (0..4).map(|_| test_tx()).collect::<Vec<_>>();
        let packet_bundle_2 = packet_bundle(&txs_2);

        unverified_sender
            .send(vec![packet_bundle_1, packet_bundle_2])
            .unwrap();

        let stage = start_stage(unverified_receiver, verified_sender, &exit);

        for txs in [txs_1, txs_2] {
            let verified_bundle = verified_receiver.recv().unwrap();
            assert_eq!(verified_bundle.batch().len(), txs.len());
            assert!(
                verified_bundle
                    .batch()
                    .iter()
                    .all(|packet| !packet.meta().discard())
            );
            let txs_after: Vec<Transaction> = verified_bundle
                .batch()
                .iter()
                .map(|packet| bincode::deserialize(packet.data(..).unwrap()).unwrap())
                .collect();
            assert_eq!(txs, txs_after);
        }

        exit.store(true, Ordering::Relaxed);
        stage.join().unwrap();
    }

    #[test]
    fn test_bundle_sigverify_stage_many_packets_some_invalid() {
        let (unverified_sender, unverified_receiver) = bounded(1024);
        let (verified_sender, verified_receiver) = bounded(1024);
        let exit = Arc::new(AtomicBool::new(false));

        let mut txs_1 = (0..3).map(|_| test_tx()).collect::<Vec<_>>();
        txs_1[0].signatures[0] = Signature::default();

        let packet_bundle_1 = packet_bundle(&txs_1);

        unverified_sender.send(vec![packet_bundle_1]).unwrap();

        let stage = start_stage(unverified_receiver, verified_sender, &exit);

        assert_eq!(
            verified_receiver
                .recv_timeout(Duration::from_millis(10))
                .unwrap_err(),
            RecvTimeoutError::Timeout
        );

        exit.store(true, Ordering::Relaxed);
        stage.join().unwrap();
    }

    #[test]
    fn test_bundle_sigverify_stage_accepts_tx_v1() {
        let (unverified_sender, unverified_receiver) = bounded(1024);
        let (verified_sender, verified_receiver) = bounded(1024);
        let exit = Arc::new(AtomicBool::new(false));
        let transaction = large_v1_transfer_transaction(&Keypair::new(), Hash::new_unique());
        let packet_bundle = PacketBundle::new(PacketBatch::from(vec![BytesPacket::from_bytes(
            None,
            wincode::serialize(&transaction).unwrap(),
        )]));

        unverified_sender.send(vec![packet_bundle]).unwrap();

        let stage = start_stage(unverified_receiver, verified_sender, &exit);

        let verified_bundle = verified_receiver
            .recv_timeout(Duration::from_secs(30))
            .expect("tx v1 bundle should pass sigverify");
        assert_eq!(verified_bundle.batch().len(), 1);
        assert!(!verified_bundle.batch().first().unwrap().meta().discard());

        exit.store(true, Ordering::Relaxed);
        stage.join().unwrap();
    }
}
