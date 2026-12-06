use crate::models::Transaction;
use chrono::Utc;
use rand::Rng;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::Duration;
use tokio::time::sleep;
use uuid::Uuid;

pub async fn run_producer(brokers: &str, topic: &str) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("message.timeout.ms", "5000")
        .create()
        .expect("Gagal membuat producer");

    let methods = ["QRIS", "VA_BCA", "VA_MANDIRI", "CREDIT_CARD", "EWALLET"];
    let statuses = ["SUCCESS", "SUCCESS", "SUCCESS", "FAILED"];

    loop {
        // Blok ini memastikan `rng` langsung dihapus sebelum `.await` dipanggil
        let tx = {
            let mut rng = rand::thread_rng();
            Transaction {
                tx_id: Uuid::new_v4().to_string(),
                user_id: rng.gen_range(1000..9999),
                amount: rng.gen_range(15_000..15_000_000),
                payment_method: methods[rng.gen_range(0..methods.len())].to_string(),
                status: statuses[rng.gen_range(0..statuses.len())].to_string(),
                timestamp: Utc::now().to_rfc3339(),
            }
        };

        let payload = serde_json::to_string(&tx).unwrap();
        let key = tx.user_id.to_string();

        let record = FutureRecord::to(topic).payload(&payload).key(&key);

        if let Err((e, _)) = producer.send(record, Duration::from_secs(0)).await {
            eprintln!("[PRODUCER ERROR] {:?}", e);
        } else {
            println!(
                "[PRODUCER] TX {} | User: {} | Rp {} | {} | {}",
                &tx.tx_id[..8], tx.user_id, tx.amount, tx.payment_method, tx.status
            );
        }

        sleep(Duration::from_millis(300)).await;
    }
}
