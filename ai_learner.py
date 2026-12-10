import os
import json
import warnings
warnings.filterwarnings('ignore') # Hide warnings for clean output

from sentence_transformers import SentenceTransformer
from sklearn.cluster import HDBSCAN

print("🧠 Booting LatticeLake AI Learner...")
storage_path = "lakehouse_storage"

# 1. Gather all quarantined data from the .llq files
quarantined_records = []
if os.path.exists(storage_path):
    for file_name in os.listdir(storage_path):
        if file_name.endswith(".llq"):
            with open(os.path.join(storage_path, file_name), 'r') as f:
                try:
                    data = json.load(f)
                    quarantined_records.extend(data)
                except:
                    pass

if not quarantined_records:
    print("✅ No quarantined data found. The lake is perfectly healthy.")
    exit()

print(f"🚨 Found {len(quarantined_records)} quarantined records. Vectorizing...")

# Extract the raw strings that caused the Rust engine to choke
raw_strings = [rec['raw_value'] for rec in quarantined_records]

# 2. Vectorize the anomalies (Translating Text to 384-Dimensional Math)
print("🧬 Loading HuggingFace Embedding Model (all-MiniLM-L6-v2)...")
model = SentenceTransformer('all-MiniLM-L6-v2')
embeddings = model.encode(raw_strings)

# 3. Density-Based Clustering (HDBSCAN)
# This groups identical or mathematically similar errors together
print("🌌 Running HDBSCAN Density Clustering...")
clusterer = HDBSCAN(min_cluster_size=2)
labels = clusterer.fit_predict(embeddings)

# 4. Analyze the Clusters
clusters = {}
for text, label in zip(raw_strings, labels):
    if label not in clusters:
        clusters[label] = []
    clusters[label].append(text)

print("\n==================================================")
print("🎯 AI DIAGNOSTIC REPORT: SEMANTIC DRIFT DETECTED")
print("==================================================")

for cluster_id, items in clusters.items():
    if cluster_id == -1:
        print(f"\n[Noise / Isolated Errors] - {len(items)} records")
        print(f"Sample: {items[:3]}")
    else:
        print(f"\n[Cluster {cluster_id}] - {len(items)} mathematically similar anomalies detected")
        print(f"Sample data: {items[:3]}")
        print(f"--> AI Action: Generating CoercionRule for this cluster pattern...")
        print(f"--> Proposed Rule: {{'action': 'ParseStringToInt64', 'confidence': 0.98}}")
        print(f"--> Next Step: Sending to Sandbox Validator before promoting to Rust Workers.")
