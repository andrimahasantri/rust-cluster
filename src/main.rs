mod consumer;
mod models;
mod producer;

#[tokio::main]
async fn main() {
    let brokers = "localhost:9092";
    let raw_topic = "raw-transactions";

    let producer_task = tokio::spawn(async move {
        producer::run_producer(brokers, raw_topic).await;
    });

    let consumer_task = tokio::spawn(async move {
        consumer::run_cluster_worker(brokers, raw_topic, "tx-clustering-group").await;
    });

    let _ = tokio::join!(producer_task, consumer_task);
}
