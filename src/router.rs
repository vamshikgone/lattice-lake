use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Result;
use bytes::Bytes;
use candle_core::{Device, IndexOp, Tensor};
use candle_nn::VarBuilder;
use candle_transformers::models::bert::{BertModel, Config, DTYPE};
use hf_hub::{api::sync::Api, Repo, RepoType};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use serde::{Deserialize, Serialize};
use tokenizers::Tokenizer;

use crate::sandbox::{
    probe_batch, validate_rule_on_batch, CoercionRule, SandboxConfig, SandboxReport,
};

pub const CLUSTER_STORE_OBJECT_KEY: &str = "control_plane/lattice_clusters.json";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KnownCluster {
    pub name: String,
    pub column: String,
    pub rule: CoercionRule,
    pub centroid: Vec<f32>,
}

#[derive(Debug)]
pub enum RoutingDecision {
    Tier1AutoRouted {
        cluster_name: String,
        rule: CoercionRule,
        similarity: f32,
        report: SandboxReport,
    },
    Tier2SelfHealed {
        cluster_name: String,
        rule: CoercionRule,
        report: SandboxReport,
    },
    Tier3Quarantined {
        reason: String,
    },
}

/// Loads persisted drift clusters from `ObjectStore` (`control_plane/lattice_clusters.json`).
/// Returns an empty vector if the object does not exist yet.
pub async fn load_clusters_from_store(store: &Arc<dyn ObjectStore>) -> Result<Vec<KnownCluster>> {
    let path = ObjectPath::from(CLUSTER_STORE_OBJECT_KEY);
    match store.get(&path).await {
        Ok(res) => {
            let bytes = res.bytes().await?;
            let clusters: Vec<KnownCluster> = serde_json::from_slice(&bytes)?;
            Ok(clusters)
        }
        Err(object_store::Error::NotFound { .. }) => Ok(Vec::new()),
        Err(e) => Err(e.into()),
    }
}

/// Persists drift clusters to `ObjectStore` (`control_plane/lattice_clusters.json`).
pub async fn save_clusters_to_store(
    store: &Arc<dyn ObjectStore>,
    clusters: &[KnownCluster],
) -> Result<()> {
    let path = ObjectPath::from(CLUSTER_STORE_OBJECT_KEY);
    let json = serde_json::to_vec_pretty(clusters)?;
    store
        .put(&path, PutPayload::from(Bytes::from(json)))
        .await?;
    Ok(())
}

pub struct VectorRouter {
    model: BertModel,
    tokenizer: Tokenizer,
    device: Device,
    clusters: Vec<KnownCluster>,
    store_path: PathBuf,
    similarity_threshold: f32,
    sandbox_config: SandboxConfig,
}

impl VectorRouter {
    pub fn new(store_path: impl AsRef<Path>, similarity_threshold: f32) -> Result<Self> {
        let api = Api::new()?;
        let repo = api.repo(Repo::with_revision(
            "sentence-transformers/all-MiniLM-L6-v2".to_string(),
            RepoType::Model,
            "refs/pr/21".to_string(),
        ));

        let tokenizer =
            Tokenizer::from_file(repo.get("tokenizer.json")?).map_err(anyhow::Error::msg)?;
        let config: Config =
            serde_json::from_str(&fs::read_to_string(repo.get("config.json")?)?)?;
        let device = Device::Cpu;
        let vb = unsafe {
            VarBuilder::from_mmaped_safetensors(&[repo.get("model.safetensors")?], DTYPE, &device)?
        };
        let model = BertModel::load(vb, &config)?;

        let store_path = store_path.as_ref().to_path_buf();
        let clusters = if store_path.exists() {
            let raw = fs::read_to_string(&store_path)?;
            serde_json::from_str(&raw)?
        } else {
            Vec::new()
        };

        Ok(Self {
            model,
            tokenizer,
            device,
            clusters,
            store_path,
            similarity_threshold,
            sandbox_config: SandboxConfig::default(),
        })
    }

    pub fn cluster_count(&self) -> usize {
        self.clusters.len()
    }

    /// Pulls clusters from `ObjectStore` and merges any missing entries into memory.
    pub async fn sync_from_object_store(&mut self, store: &Arc<dyn ObjectStore>) -> Result<usize> {
        let remote = load_clusters_from_store(store).await?;
        let mut merged = 0usize;
        for c in remote {
            let exists = self
                .clusters
                .iter()
                .any(|local| local.name == c.name && local.column == c.column);
            if !exists {
                self.clusters.push(c);
                merged += 1;
            }
        }
        if merged > 0 {
            let _ = self.save_clusters();
        }
        Ok(self.clusters.len())
    }

    /// Pushes current in-memory clusters to `ObjectStore`.
    pub async fn sync_to_object_store(&self, store: &Arc<dyn ObjectStore>) -> Result<()> {
        save_clusters_to_store(store, &self.clusters).await
    }

    fn save_clusters(&self) -> Result<()> {
        let json = serde_json::to_string_pretty(&self.clusters)?;
        fs::write(&self.store_path, json)?;
        Ok(())
    }

    fn embed(&self, column: &str, sample: &str) -> Result<Vec<f32>> {
        let input = format!("{}: {}", column, sample);
        let tokens = self
            .tokenizer
            .encode(input, true)
            .map_err(anyhow::Error::msg)?
            .get_ids()
            .to_vec();
        let token_tensor = Tensor::new(&tokens[..], &self.device)?.unsqueeze(0)?;
        let token_type_ids = token_tensor.zeros_like()?;
        let embeddings = self.model.forward(&token_tensor, &token_type_ids, None)?;

        let (_batch, n_tokens, _hidden) = embeddings.dims3()?;
        let pooled = (embeddings.sum(1)? / (n_tokens as f64))?;
        Ok(pooled.i(0)?.to_vec1::<f32>()?)
    }

    fn batch_centroid(&self, column: &str, batch: &[&str]) -> Result<Vec<f32>> {
        let sample_slice = &batch[..batch.len().min(8)];
        let mut acc: Option<Vec<f32>> = None;

        for &val in sample_slice {
            let v = self.embed(column, val)?;
            match &mut acc {
                Some(sum) => {
                    for (a, b) in sum.iter_mut().zip(v.iter()) {
                        *a += b;
                    }
                }
                None => acc = Some(v),
            }
        }

        let mut centroid = acc.unwrap_or_default();
        let n = sample_slice.len() as f32;
        for x in &mut centroid {
            *x /= n;
        }
        Ok(centroid)
    }

    pub fn route_batch(
        &mut self,
        column: &str,
        quarantine_batch: &[&str],
        clean_baseline: &[&str],
    ) -> Result<RoutingDecision> {
        if quarantine_batch.is_empty() {
            return Ok(RoutingDecision::Tier3Quarantined {
                reason: "Empty quarantine batch".to_string(),
            });
        }

        let batch_vec = self.batch_centroid(column, quarantine_batch)?;

        let best_match = self
            .clusters
            .iter()
            .filter(|c| c.column == column)
            .map(|c| (c, cosine_similarity(&batch_vec, &c.centroid)))
            .max_by(|a, b| a.1.partial_cmp(&b.1).unwrap());

        if let Some((cluster, sim)) = best_match {
            if sim >= self.similarity_threshold {
                let report = validate_rule_on_batch(
                    &cluster.rule,
                    quarantine_batch,
                    clean_baseline,
                    &self.sandbox_config,
                );
                if report.passed {
                    return Ok(RoutingDecision::Tier1AutoRouted {
                        cluster_name: cluster.name.clone(),
                        rule: cluster.rule.clone(),
                        similarity: sim,
                        report,
                    });
                }
            }
        }

        if let Some(report) = probe_batch(quarantine_batch, clean_baseline, &self.sandbox_config) {
            let cluster_name = format!("AutoLearned_{}_{}", column, report.rule.short_name());
            let learned_rule = report.rule.clone();
            self.clusters.push(KnownCluster {
                name: cluster_name.clone(),
                column: column.to_string(),
                rule: learned_rule.clone(),
                centroid: batch_vec,
            });
            self.save_clusters()?;

            return Ok(RoutingDecision::Tier2SelfHealed {
                cluster_name,
                rule: learned_rule,
                report,
            });
        }

        Ok(RoutingDecision::Tier3Quarantined {
            reason: "No deterministic coercion rule passed batch sandbox validation".to_string(),
        })
    }
}

fn cosine_similarity(v1: &[f32], v2: &[f32]) -> f32 {
    let dot: f32 = v1.iter().zip(v2.iter()).map(|(a, b)| a * b).sum();
    let mag1: f32 = v1.iter().map(|a| a * a).sum::<f32>().sqrt();
    let mag2: f32 = v2.iter().map(|b| b * b).sum::<f32>().sqrt();
    if mag1 == 0.0 || mag2 == 0.0 {
        0.0
    } else {
        dot / (mag1 * mag2)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn persists_and_reloads_clusters_via_object_store() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

        // Missing file returns empty list
        assert!(load_clusters_from_store(&store).await.unwrap().is_empty());

        let clusters = vec![KnownCluster {
            name: "AutoLearned_id_ExtractLeadingInt".to_string(),
            column: "id".to_string(),
            rule: CoercionRule::ExtractLeadingInt,
            centroid: vec![0.25, -0.5, 0.75],
        }];

        save_clusters_to_store(&store, &clusters).await.unwrap();
        let reloaded = load_clusters_from_store(&store).await.unwrap();
        assert_eq!(reloaded, clusters);
    }
}
