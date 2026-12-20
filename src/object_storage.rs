use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectPath;
use object_store::prefix::PrefixStore;
use object_store::ObjectStore;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

/// Returns the configured table name from `LATTICE_TABLE`, if set and non-empty.
pub fn current_table_name() -> Option<String> {
    env::var("LATTICE_TABLE")
        .ok()
        .map(|s| s.trim().trim_matches('/').to_string())
        .filter(|s| !s.is_empty())
}

/// Scopes an `ObjectStore` to `tables/<table_name>` for strict multi-table isolation.
pub fn scope_store_to_table(base: Arc<dyn ObjectStore>, table_name: &str) -> Arc<dyn ObjectStore> {
    let prefix = ObjectPath::from(format!("tables/{}", table_name.trim_matches('/')));
    Arc::new(PrefixStore::new(base, prefix))
}

/// Builds a unified `ObjectStore` from environment variables.
///
/// Defaults to local filesystem (`./lakehouse_storage`).
/// Set `LATTICE_STORAGE_BACKEND=s3` to target MinIO or AWS S3:
///   - `LATTICE_S3_BUCKET` (default: `lattice-lake`)
///   - `LATTICE_S3_ENDPOINT` (e.g., `http://127.0.0.1:9000` for MinIO)
///   - `LATTICE_S3_REGION` (default: `us-east-1`)
///   - `LATTICE_S3_ACCESS_KEY` (default: `minioadmin`)
///   - `LATTICE_S3_SECRET_KEY` (default: `minioadmin`)
///
/// Optional multi-table isolation:
///   - `LATTICE_TABLE` (e.g., `orders`, `shipments`, `invoices`) scopes all manifests,
///     segments, clusters, DLQ, and Iceberg v2 metadata under `tables/<LATTICE_TABLE>/`.
pub fn build_object_store_from_env() -> Result<(Arc<dyn ObjectStore>, String), object_store::Error>
{
    let backend = env::var("LATTICE_STORAGE_BACKEND")
        .unwrap_or_else(|_| "local".to_string())
        .to_lowercase();

    let (base_store, base_desc): (Arc<dyn ObjectStore>, String) = match backend.as_str() {
        "s3" => {
            let bucket =
                env::var("LATTICE_S3_BUCKET").unwrap_or_else(|_| "lattice-lake".to_string());
            let region = env::var("LATTICE_S3_REGION").unwrap_or_else(|_| "us-east-1".to_string());
            let access_key =
                env::var("LATTICE_S3_ACCESS_KEY").unwrap_or_else(|_| "minioadmin".to_string());
            let secret_key =
                env::var("LATTICE_S3_SECRET_KEY").unwrap_or_else(|_| "minioadmin".to_string());
            let endpoint = env::var("LATTICE_S3_ENDPOINT").ok();

            let mut builder = AmazonS3Builder::new()
                .with_bucket_name(&bucket)
                .with_region(&region)
                .with_access_key_id(&access_key)
                .with_secret_access_key(&secret_key)
                .with_conditional_put(S3ConditionalPut::ETagMatch);

            let desc = if let Some(ep) = endpoint {
                if ep.starts_with("http://") {
                    builder = builder.with_allow_http(true);
                }
                builder = builder.with_endpoint(&ep);
                format!("s3://{} @ {}", bucket, ep)
            } else {
                format!("s3://{} ({})", bucket, region)
            };

            let store = builder.build()?;
            (Arc::new(store), desc)
        }
        _ => {
            let root = env::var("LATTICE_STORAGE_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|_| env::current_dir().unwrap().join("lakehouse_storage"));
            fs::create_dir_all(&root).map_err(|e| object_store::Error::Generic {
                store: "local",
                source: Box::new(e),
            })?;
            let store = LocalFileSystem::new_with_prefix(&root)?;
            (Arc::new(store), format!("local://{}", root.display()))
        }
    };

    if let Some(table) = current_table_name() {
        let scoped = scope_store_to_table(base_store, &table);
        Ok((scoped, format!("{} [table={}]", base_desc, table)))
    } else {
        Ok((base_store, base_desc))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{Catalog, KeySpec};
    use crate::schema::{FieldType, SchemaDefinition, SchemaField};
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn multi_table_prefix_store_isolates_catalogs_and_schemas() {
        let base: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let orders_store = scope_store_to_table(Arc::clone(&base), "orders");
        let invoices_store = scope_store_to_table(Arc::clone(&base), "invoices");

        let orders_cat = Catalog::open(orders_store, KeySpec::Single("order_id".to_string()))
            .await
            .unwrap();
        let invoices_cat = Catalog::open(invoices_store, KeySpec::Single("invoice_id".to_string()))
            .await
            .unwrap();

        let o_snap = orders_cat
            .commit(0, |s| {
                s.evolve_schema(SchemaDefinition {
                    version: 0,
                    fields: vec![SchemaField::new("order_id", FieldType::Int64, false, 1)],
                })?;
                Ok(())
            })
            .await
            .unwrap();

        let i_snap = invoices_cat.load_latest().await.unwrap();

        // Orders advanced to epoch 1; invoices remains untouched at epoch 0
        assert_eq!(o_snap.epoch, 1);
        assert_eq!(i_snap.epoch, 0);
        assert!(o_snap.schema_def.fields.iter().any(|f| f.name == "order_id"));
        assert!(i_snap.schema_def.fields.is_empty());
    }
}
