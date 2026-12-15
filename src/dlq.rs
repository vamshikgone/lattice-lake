use crate::observability::metrics;
use bytes::Bytes;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

pub const DLQ_TOPIC: &str = "llq_dlq";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DlqEvent {
    pub trace_id: String,
    pub timestamp_ms: i64,
    pub source: String,
    pub epoch: u64,
    pub segment_id: Option<String>,
    pub column: Option<String>,
    pub raw_payload: String,
    pub error: String,
    pub attempted_rules: Vec<String>,
    pub kafka_partition: Option<i32>,
    pub kafka_offset: Option<i64>,
}

/// Persists a DLQ record to ObjectStore under `dlq/dt=YYYY-MM-DD/...` and optionally
/// publishes it to the Kafka `llq_dlq` topic with `trace_id` propagation headers.
pub async fn emit_dlq_event(
    store: &Arc<dyn ObjectStore>,
    producer: Option<&FutureProducer>,
    event: &DlqEvent,
) -> Result<String, String> {
    let now_utc = chrono::Utc::now();
    let date_part = now_utc.format("%Y-%m-%d");
    let short_trace = &event.trace_id[..event.trace_id.len().min(8)];
    let obj_key = format!(
        "dlq/dt={}/dlq_{}_{}.json",
        date_part, event.timestamp_ms, short_trace
    );

    let payload_json =
        serde_json::to_string_pretty(event).map_err(|e| format!("DLQ serialize error: {}", e))?;

    store
        .put(
            &ObjectPath::from(obj_key.as_str()),
            PutPayload::from(Bytes::from(payload_json.clone())),
        )
        .await
        .map_err(|e| format!("DLQ ObjectStore put error: {}", e))?;

    if let Some(prod) = producer {
        let key = event
            .column
            .as_deref()
            .unwrap_or(event.source.as_str());
        let headers = OwnedHeaders::new()
            .insert(Header {
                key: "trace_id",
                value: Some(event.trace_id.as_str()),
            })
            .insert(Header {
                key: "source",
                value: Some(event.source.as_str()),
            });

        let _ = prod
            .send(
                FutureRecord::to(DLQ_TOPIC)
                    .payload(&payload_json)
                    .key(key)
                    .headers(headers),
                Duration::from_secs(2),
            )
            .await;
    }

    let col_label = event.column.as_deref().unwrap_or("unknown");
    metrics()
        .dlq_events_total
        .with_label_values(&[event.source.as_str(), col_label])
        .inc();

    tracing::warn!(
        trace_id = %event.trace_id,
        source = %event.source,
        epoch = event.epoch,
        column = col_label,
        dlq_key = %obj_key,
        error = %event.error,
        "emitted unrecoverable event to DLQ"
    );

    Ok(obj_key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn persists_dlq_event_with_full_context_to_object_store() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let evt = DlqEvent {
            trace_id: "0123456789abcdef0123456789abcdef".to_string(),
            timestamp_ms: 1797300000000,
            source: "reconciler".to_string(),
            epoch: 42,
            segment_id: Some("segment_123.llq".to_string()),
            column: Some("id".to_string()),
            raw_payload: "GARBAGE_UNRECOVERABLE".to_string(),
            error: "No deterministic coercion rule passed batch sandbox validation".to_string(),
            attempted_rules: vec!["ExtractLeadingInt".to_string(), "RegexExtract_Int64".to_string()],
            kafka_partition: Some(0),
            kafka_offset: Some(99),
        };

        let key = emit_dlq_event(&store, None, &evt).await.unwrap();
        assert!(key.starts_with("dlq/dt="));

        let raw = store
            .get(&ObjectPath::from(key.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let decoded: DlqEvent = serde_json::from_slice(&raw).unwrap();
        assert_eq!(decoded, evt);
    }
}
