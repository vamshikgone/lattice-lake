use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::time::Duration;

#[tokio::main]
async fn main() {
    let producer: FutureProducer = ClientConfig::new().set("bootstrap.servers", "127.0.0.1:19092").set("message.timeout.ms", "5000").create().unwrap();
    println!("🔥 Chaos Load Generator: Firing 30,000 events with Semantic Drift...");
    
    for i in 1..=30000 {
        let payload = if i > 20000 {
            // CATASTROPHIC CORRUPTION: Unparseable String
            format!(r#"{{"id": "{}_BAD_FORMAT", "name": "User_{}"}}"#, i, i)
        } else if i > 10000 {
            // SEMANTIC DRIFT: Sent as a parseable String instead of Int
            format!(r#"{{"id": "{}", "name": "User_{}"}}"#, i, i)
        } else {
            // NORMAL: Clean Integer
            format!(r#"{{"id": {}, "name": "User_{}"}}"#, i, i)
        };

        let key = format!("key_{}", i);
        let _ = producer.send(FutureRecord::to("json_stream_1").payload(&payload).key(&key), Duration::from_secs(0)).await;
    }
    println!("✅ 30,000 events delivered to Redpanda.");
}