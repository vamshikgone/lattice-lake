use anyhow::Result;
use candle_core::{Device, Tensor, IndexOp}; // Added IndexOp here!
use candle_nn::VarBuilder;
use candle_transformers::models::bert::{BertModel, Config, DTYPE};
use hf_hub::{api::sync::Api, Repo, RepoType};
use tokenizers::Tokenizer;

fn main() -> Result<()> {
    println!("🧠 Booting Rust-Native AI Embedder (HuggingFace Candle)...");

    // 1. Connect to HuggingFace and pull the tiny MiniLM model weights
    let api = Api::new()?;
    let repo = api.repo(Repo::with_revision(
        "sentence-transformers/all-MiniLM-L6-v2".to_string(),
        RepoType::Model,
        "refs/pr/21".to_string(), // Use safetensors revision
    ));

    println!("📥 Downloading/Loading Model Weights & Tokenizer...");
    let tokenizer_filename = repo.get("tokenizer.json")?;
    let weights_filename = repo.get("model.safetensors")?;
    let config_filename = repo.get("config.json")?;

    // 2. Initialize the Tokenizer and Model
    let config = std::fs::read_to_string(config_filename)?;
    let config: Config = serde_json::from_str(&config)?;
    let tokenizer = Tokenizer::from_file(tokenizer_filename).map_err(anyhow::Error::msg)?;
    
    let device = &Device::Cpu;
    let vb = unsafe { VarBuilder::from_mmaped_safetensors(&[weights_filename], DTYPE, device)? };
    let model = BertModel::load(vb, &config)?;

    // 3. The Test Anomaly (What we want to vectorize)
    let bad_data = "1500_USD_BAD_FORMAT";
    println!("🎯 Target Anomaly: '{}'", bad_data);

    // 4. Tokenize the string (Turn words into token IDs)
    let tokens = tokenizer
        .encode(bad_data, true)
        .map_err(anyhow::Error::msg)?
        .get_ids()
        .to_vec();
    let token_tensor = Tensor::new(&tokens[..], device)?.unsqueeze(0)?;
    let token_type_ids = token_tensor.zeros_like()?;

    // 5. Execute the Neural Network Inference!
    println!("⚡ Running Neural Network Inference in Pure Rust...");
    
    // NEW: Passed `None` for the attention_mask argument required by 0.8.x
    let embeddings = model.forward(&token_tensor, &token_type_ids, None)?;
    
    // We take the "CLS" token (index 0) which represents the meaning of the whole sentence
    let sentence_embedding = embeddings.i((0, 0, ..))?;

    // 6. Print the Math
    let vector_size = sentence_embedding.dim(0)?;
    let sample_floats = sentence_embedding.to_vec1::<f32>()?;
    
    println!("✅ Success! Generated {} dimensional vector.", vector_size);
    println!("📊 Vector Snapshot (First 5 dimensions): {:?}", &sample_floats[..5]);

    Ok(())
}
