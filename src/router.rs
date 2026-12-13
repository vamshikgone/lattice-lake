use std::fs;
use std::path::{Path, PathBuf};

use anyhow::Result;
use candle_core::{Device, IndexOp, Tensor};
use candle_nn::VarBuilder;
use candle_transformers::models::bert::{BertModel, Config, DTYPE};
use hf_hub::{api::sync::Api, Repo, RepoType};
use serde::{Deserialize, Serialize};
use tokenizers::Tokenizer;

use crate::sandbox::{probe_batch, validate_rule_on_batch, CoercionRule, SandboxConfig, SandboxReport};

#[derive(Debug, Clone, Serialize, Deserialize)]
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

    fn save_clusters(&self) -> Result<()> {
        let json = serde_json::to_string_pretty(&self.clusters)?;
        fs::write(&self.store_path, json)?;
        Ok(())
    }

    /// Mean-pooled embedding of "column: sample"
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

    /// Computes the average (centroid) vector across up to 8 representative samples in the batch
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

    /// Main 3-tier neurosymbolic routing pipeline for a quarantined batch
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

        // Tier 1: Fast-path match against known clusters for this column
        let best_match = self
            .clusters
            .iter()
            .filter(|c| c.column == column)
            .map(|c| (c, cosine_similarity(&batch_vec, &c.centroid)))
            .max_by(|a, b| a.1.partial_cmp(&b.1).unwrap());

        if let Some((cluster, sim)) = best_match {
            if sim >= self.similarity_threshold {
                let report = validate_rule_on_batch(
                    cluster.rule,
                    quarantine_batch,
                    clean_baseline,
                    &self.sandbox_config,
                );
                if report.passed {
                    return Ok(RoutingDecision::Tier1AutoRouted {
                        cluster_name: cluster.name.clone(),
                        rule: cluster.rule,
                        similarity: sim,
                        report,
                    });
                }
            }
        }

        // Tier 2: Autonomous Sandbox Prober -> learn and persist new cluster
        if let Some(report) = probe_batch(quarantine_batch, clean_baseline, &self.sandbox_config) {
            let cluster_name = format!("AutoLearned_{}_{:?}", column, report.rule);
            self.clusters.push(KnownCluster {
                name: cluster_name.clone(),
                column: column.to_string(),
                rule: report.rule,
                centroid: batch_vec,
            });
            self.save_clusters()?;

            return Ok(RoutingDecision::Tier2SelfHealed {
                cluster_name,
                rule: report.rule,
                report,
            });
        }

        // Tier 3: Unrecoverable garbage -> keep isolated in .llq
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
