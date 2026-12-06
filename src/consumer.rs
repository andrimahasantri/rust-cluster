use crate::models::Transaction;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::Duration;

pub async fn run_cluster_worker(brokers: &str, input_topic: &str, group_id: &str) {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", group_id)
        .set("bootstrap.servers", brokers)
        .set("auto.offset.reset", "latest") // Hanya baca data baru saat worker menyala
        .create()
        .expect("Gagal membuat consumer");

    consumer
        .subscribe(&[input_topic])
        .expect("Gagal subscribe ke topic");

    let router_producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()
        .expect("Gagal membuat router producer");

    println!("[CLUSTER WORKER] Memantau aliran transaksi dari '{}'...", input_topic);

    loop {
        match consumer.recv().await {
            Err(e) => eprintln!("[CONSUMER ERROR] {}", e),
            Ok(m) => {
                if let Some(Ok(payload)) = m.payload_view::<str>() {
                    if let Ok(tx) = serde_json::from_str::<Transaction>(payload) {
                        let target_topic = tx.determine_cluster();
                        let key = tx.tx_id.clone();

                        let record = FutureRecord::to(target_topic)
                            .payload(payload)
                            .key(&key);

                        let _ = router_producer.send(record, Duration::from_secs(0)).await;
                        println!(
                            "   >>> [ROUTED] TX {} (Rp {}) -> [{}]",
                            &tx.tx_id[..8], tx.amount, target_topic
                        );
                    }
                }
            }
        }
    }
}
