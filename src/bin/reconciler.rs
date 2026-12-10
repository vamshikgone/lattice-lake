use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::Message;
use serde_json::Value;
use std::collections::HashMap;
use std::fs;

#[tokio::main]
async fn main() {
    println!("⚖️ Event-Driven Reconciler Booted. Listening to 'lls_commits'...");
    let storage_path = std::env::current_dir().unwrap().join("lakehouse_storage");
    
    let mut global_schema: HashMap<String, i32> = HashMap::new();
    let mut next_global_sid = 1;
    let mut epoch = 1;

    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", "reconciler_group")
        .set("bootstrap.servers", "127.0.0.1:19092")
        .set("auto.offset.reset", "earliest")
        .create().unwrap();
        
    consumer.subscribe(&["lls_commits"]).unwrap();

    loop {
        if let Ok(m) = consumer.recv().await {
            if let Some(payload) = m.payload() {
                if let Ok(file_name) = std::str::from_utf8(payload) {
                    let mut new_paths_discovered = 0;
                    let file_path = storage_path.join(file_name);
                    
                    if let Ok(data) = fs::read_to_string(&file_path) {
                        if let Ok(json_map) = serde_json::from_str::<HashMap<String, Value>>(&data) {
                            for (path, _) in json_map {
                                if !global_schema.contains_key(&path) {
                                    global_schema.insert(path.clone(), next_global_sid);
                                    println!("✨ [Epoch {}] Promoted path: '{}' -> Global SID {}", epoch, path, next_global_sid);
                                    next_global_sid += 1;
                                    new_paths_discovered += 1;
                                }
                            }
                        }
                    }

                    if new_paths_discovered > 0 {
                        let schema_file = storage_path.join("global_schema.json");
                        fs::write(schema_file, serde_json::to_string_pretty(&global_schema).unwrap()).unwrap();
                        println!("💾 Epoch {} advanced! Triggered by {}", epoch, file_name);
                        epoch += 1;
                    }
                }
            }
        }
    }
}