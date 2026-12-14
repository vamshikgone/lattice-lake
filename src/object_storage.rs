use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::local::LocalFileSystem;
use object_store::ObjectStore;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

/// Builds a unified `ObjectStore` from environment variables.
///
/// Defaults to local filesystem (`./lakehouse_storage`).
/// Set `LATTICE_STORAGE_BACKEND=s3` to target MinIO or AWS S3:
///   - `LATTICE_S3_BUCKET` (default: `lattice-lake`)
///   - `LATTICE_S3_ENDPOINT` (e.g., `http://127.0.0.1:9000` for MinIO)
///   - `LATTICE_S3_REGION` (default: `us-east-1`)
///   - `LATTICE_S3_ACCESS_KEY` (default: `minioadmin`)
///   - `LATTICE_S3_SECRET_KEY` (default: `minioadmin`)
pub fn build_object_store_from_env() -> Result<(Arc<dyn ObjectStore>, String), object_store::Error>
{
    let backend = env::var("LATTICE_STORAGE_BACKEND")
        .unwrap_or_else(|_| "local".to_string())
        .to_lowercase();

    match backend.as_str() {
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
            Ok((Arc::new(store), desc))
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
            Ok((Arc::new(store), format!("local://{}", root.display())))
        }
    }
}
