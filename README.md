# LatticeLake

An autonomous, self-healing data lakehouse engine written in Rust.

Enterprise logistics and ERP feeds frequently experience **semantic schema drift** (e.g., an `Int64` primary key suddenly arriving as `"29894_BAD_FORMAT"` or `"1500_USD"`). Traditional pipelines either crash on ingestion or push corrupted records downstream. **LatticeLake** isolates drift in real time on a zero-ML hot path, heals and backfills quarantined data using a local neurosymbolic control plane (**HuggingFace Candle BERT + Deterministic Sandbox**), and compacts segments into Snappy-compressed **Apache Parquet** queryable via **Apache DataFusion**.

---

## Architecture

```mermaid
flowchart LR
    A[load_gen<br/>Chaos Producer] -->|json_stream_1| B[worker<br/>Hot-Path Shredder]
    B -->|Clean Micro-Batches| C[(segment_*.lls)]
    B -->|Drift Quarantined| D[(segment_*.llq)]
    B -->|lls_commits| E[reconciler<br/>4-Tier Neurosymbolic Plane]
    D --> E
    E -->|Hot-Reload Rules| B
    E -->|Persisted Centroids| F[(lattice_clusters.json)]
    E -->|Healed Rows| G[(backfill_*.lls)]
    C --> H[compactor<br/>LSM Deduplicator]
    G --> H
    H -->|Snappy Parquet| I[(compacted_*.parquet)]
    I --> J[query_engine<br/>Apache DataFusion SQL]
```

### Core Components
* **Hot-Path Ingestion (`src/bin/worker.rs`):** Consumes JSON events from Redpanda/Kafka, shreds nested fields into columnar `.lls` micro-batches, and hot-reloads promoted coercion rules (`coercion_rules.json`) with zero ML overhead. Unparseable fields trigger the **Pressure Valve**, emitting `Null` to the main column and writing raw values to a `.llq` quarantine file.
* **Neurosymbolic Control Plane (`src/bin/reconciler.rs`, `src/router.rs`, `src/sandbox.rs`):** Subscribes to commit/quarantine events, promotes global column IDs (`global_schema.json`), learns deterministic coercion rules through a 4-tier routing cascade, and autonomously backfills quarantined `.llq` rows into clean `backfill_*.lls` segments.
* **Shared Arrow Storage Layer (`src/storage.rs`):** Dynamically infers unified Apache Arrow schemas across heterogeneous `.lls` segments, safely promotes conflicting types, null-pads column-only backfill segments, and writes Snappy-compressed Parquet.
* **LSM Compactor (`src/bin/compactor.rs`):** Sorts `segment_*.lls` and `backfill_*.lls` chronologically by embedded timestamp, merges columns per primary key (`id`) without clobbering existing fields, deduplicates rows, and flushes `compacted_*.parquet`.
* **SQL Query Engine (`src/bin/query_engine.rs`):** Registers compacted Parquet files natively with Apache DataFusion for zero-copy footer schema discovery and predicate pushdown, while also supporting dynamic queries over hot uncompacted `.lls` segments.

---

## 4-Tier Neurosymbolic Self-Healing

Every `.llq` quarantine batch flows through a tiered cascade designed to minimize transformer inference while guaranteeing zero silent data corruption:

1. **Tier 0 — Zero-ML Fast Path:** If the column already has an active rule in `coercion_rules.json`, validate the batch directly in the deterministic Sandbox. Bypasses BERT inference completely.
2. **Tier 1 — Semantic Vector Routing:** Embeds a sample of anomalous values using `all-MiniLM-L6-v2` (384-dim embeddings via HuggingFace Candle) and computes cosine similarity against persisted cluster centroids in `lattice_clusters.json` (threshold `>= 0.92`).
3. **Tier 2 — Deterministic Sandbox Prober:** When no centroid matches, probes candidate Rust coercion functions (`ExtractLeadingInt`, `StripCurrencyToInt`, `ExtractIsoDate`) against strict safety invariants:
   * Minimum **90%** parse success rate
   * Maximum **10%** zero/empty collapse rate
   * Anti-cardinality collapse check (distinct inputs cannot collapse to a single constant)
   * Zero regressions against clean baseline values
   * Passing rules are promoted idempotently (no redundant Epoch bumps) and persisted as a new centroid.
4. **Tier 3 — Hard Quarantine:** Unrecoverable corruption fails the Sandbox and remains isolated in `.llq` without halting ingestion.

---

## Verified Benchmarks

Measured locally on a 30,000-event chaos stream with semantic drift (`"29894_BAD_FORMAT"` injected into `Int64` `id` fields) using `--release` builds:

| Stage | Binary | Metric | Observed Result |
| :--- | :--- | :--- | :--- |
| **Hot-Path Shredding** | `worker` | Micro-batch shred latency | **236–432 µs** / batch (zero ML) |
| **Tier 2 Cold-Start Heal** | `reconciler` | Sandbox prober pass rate | **100.0%** (`ExtractLeadingInt`) |
| **Tier 1 Vector Routing** | `reconciler` | `all-MiniLM-L6-v2` cosine match | **97.74%–99.16%** similarity |
| **Tier 0 Fast-Path Backfill** | `reconciler` | Active-rule `.llq` recovery | **3.27–4.48 ms** / segment (5,000x faster than debug ML) |
| **LSM Parquet Compaction** | `compactor` | 30,000 rows `.lls` → Snappy `.parquet` | **94 ms**, 1,384.70 KB → 372.33 KB (**3.7x compression**) |
| **SQL Integrity Check** | `query_engine` | Post-compaction DataFusion query | **30,000 / 30,000** valid `Int64` IDs (`MIN=1`, `MAX=30000`) |

---

## Quickstart

### Prerequisites
* Rust toolchain (`cargo` / `rustc`)
* Redpanda or Kafka broker listening on `127.0.0.1:19092`

### 1. Build Release Binaries
```bash
cargo build --release
```

### 2. Run the Autonomous Ingestion & Healing Loop
Open three terminals in the repository root:

```bash
# Terminal 1: Start the 4-Tier Neurosymbolic Reconciler
./target/release/reconciler

# Terminal 2: Start the Hot-Path Ingestion Worker
./target/release/worker

# Terminal 3: Fire 30,000 events with Semantic Drift
./target/release/load_gen
```

### 3. Compact to Apache Parquet & Query with DataFusion
Once ingestion and backfill finish, compact the micro-batches into Snappy Parquet and run SQL queries:

```bash
./target/release/compactor
./target/release/query_engine
```

### 4. Run Unit Tests
```bash
cargo test --lib
```
