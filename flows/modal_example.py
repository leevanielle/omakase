"""
Modal Example Flow - Demonstrates serverless compute with Modal

This flow shows how to use Modal for:
1. Heavy data processing (offload pandas operations)
2. ML inference (GPU-accelerated embeddings)
3. Batch LLM processing

Prerequisites:
- Modal configured: `modal setup`
- For LLM functions: Modal secret "openai-secret" with OPENAI_API_KEY

Run locally: omakase run modal_example
Deploy: omakase deploy modal_example
"""
from loguru import logger
from prefect import task
from utils.flow_utils import flow
from tasks.manage_envs import get_env

CURRENT_ENV = get_env('CURRENT_ENV', 'local')


# =============================================================================
# EXAMPLE 1: Data Processing on Modal
# =============================================================================

@task(name="prepare_sample_data", cache_policy=None)
def prepare_sample_data() -> dict:
    """Create sample data for processing."""
    import pandas as pd
    import numpy as np

    # Create sample dataframe
    np.random.seed(42)
    df = pd.DataFrame({
        "user_id": range(1, 1001),
        "score": np.random.randint(0, 100, 1000),
        "category": np.random.choice(["A", "B", "C"], 1000),
        "value": np.random.random(1000) * 1000,
    })

    # Add some nulls and duplicates for testing
    df.loc[10:15, "score"] = None
    df = pd.concat([df, df.iloc[:5]])  # Add duplicates

    logger.info(f"Created sample data with {len(df)} rows")
    return df.to_dict()


@task(name="process_on_modal", cache_policy=None)
def process_on_modal(data: dict) -> dict:
    """Process data on Modal's serverless infrastructure."""
    from tasks.modal_compute import process_dataframe

    logger.info("Sending data to Modal for processing...")

    # Process on Modal (runs in Modal's cloud)
    result = process_dataframe.remote(data, operations=["clean", "normalize"])

    logger.info("Received processed data from Modal")
    return result


@task(name="analyze_results", cache_policy=None)
def analyze_results(original: dict, processed: dict) -> dict:
    """Compare original and processed data."""
    import pandas as pd

    df_original = pd.DataFrame(original)
    df_processed = pd.DataFrame(processed)

    analysis = {
        "original_rows": len(df_original),
        "processed_rows": len(df_processed),
        "rows_removed": len(df_original) - len(df_processed),
        "columns": list(df_processed.columns),
    }

    logger.info(f"Analysis: {analysis}")
    return analysis


# =============================================================================
# EXAMPLE 2: ML Inference on Modal GPU
# =============================================================================

@task(name="prepare_texts", cache_policy=None)
def prepare_texts() -> list[str]:
    """Prepare sample texts for ML processing."""
    texts = [
        "Omakase is a great framework for data engineering.",
        "Modal provides serverless GPU compute for ML workloads.",
        "Prefect orchestrates complex data pipelines with ease.",
        "Python is the most popular language for data science.",
        "Machine learning models can extract insights from text.",
    ]
    logger.info(f"Prepared {len(texts)} texts for processing")
    return texts


@task(name="generate_embeddings_on_modal", cache_policy=None)
def generate_embeddings_on_modal(texts: list[str]) -> list:
    """Generate text embeddings using Modal GPU."""
    from tasks.modal_compute import generate_embeddings

    logger.info(f"Generating embeddings for {len(texts)} texts on Modal GPU...")

    # This runs on Modal's T4 GPU
    embeddings = generate_embeddings.remote(texts)

    logger.info(f"Generated {len(embeddings)} embeddings of dimension {len(embeddings[0])}")
    return embeddings


@task(name="classify_sentiment_on_modal", cache_policy=None)
def classify_sentiment_on_modal(texts: list[str]) -> list:
    """Classify text sentiment using Modal GPU."""
    from tasks.modal_compute import classify_texts

    labels = ["positive", "negative", "neutral", "technical"]
    logger.info(f"Classifying {len(texts)} texts on Modal GPU...")

    results = classify_texts.remote(texts, labels)

    for r in results:
        logger.info(f"  '{r['text'][:30]}...' -> {r['label']} ({r['score']:.2f})")

    return results


# =============================================================================
# MAIN FLOWS
# =============================================================================

@flow(name="modal_data_processing")
def modal_data_processing():
    """
    Example flow: Process data on Modal.

    This demonstrates offloading heavy pandas operations
    to Modal's serverless infrastructure.
    """
    logger.info(f"Starting modal_data_processing (env: {CURRENT_ENV})")

    # Prepare data locally
    data = prepare_sample_data.submit().result()

    # Process on Modal
    processed = process_on_modal.submit(data).result()

    # Analyze results locally
    analysis = analyze_results.submit(data, processed).result()

    logger.info(f"Flow complete: {analysis}")
    return analysis


@flow(name="modal_ml_inference")
def modal_ml_inference():
    """
    Example flow: ML inference on Modal GPU.

    This demonstrates running ML models on Modal's
    GPU infrastructure for embeddings and classification.
    """
    logger.info(f"Starting modal_ml_inference (env: {CURRENT_ENV})")

    # Prepare texts locally
    texts = prepare_texts.submit().result()

    # Generate embeddings on Modal GPU
    embeddings = generate_embeddings_on_modal.submit(texts).result()

    # Classify sentiment on Modal GPU
    classifications = classify_sentiment_on_modal.submit(texts).result()

    result = {
        "texts_processed": len(texts),
        "embedding_dimension": len(embeddings[0]) if embeddings else 0,
        "classifications": [c["label"] for c in classifications],
    }

    logger.info(f"Flow complete: {result}")
    return result


@flow(name="modal_example")
def modal_example(run_ml: bool = False):
    """
    Main example flow demonstrating Modal integration.

    Args:
        run_ml: If True, also run ML inference (requires GPU, takes longer)
    """
    logger.info(f"Starting modal_example flow (env: {CURRENT_ENV})")
    logger.info("This flow demonstrates Modal serverless compute integration")

    # Always run data processing example
    logger.info("=" * 50)
    logger.info("PART 1: Data Processing on Modal")
    logger.info("=" * 50)
    data_result = modal_data_processing()

    results = {
        "data_processing": data_result,
    }

    # Optionally run ML inference
    if run_ml:
        logger.info("=" * 50)
        logger.info("PART 2: ML Inference on Modal GPU")
        logger.info("=" * 50)
        ml_result = modal_ml_inference()
        results["ml_inference"] = ml_result

    logger.info("=" * 50)
    logger.info("Modal Example Complete!")
    logger.info(f"Results: {results}")
    return results


# Entry point for local execution
if __name__ == "__main__":
    # Run with: python flows/modal_example.py
    # Or: omakase run modal_example

    import sys

    # Check for --ml flag
    run_ml = "--ml" in sys.argv

    if run_ml:
        print("Running with ML inference (GPU required)...")
    else:
        print("Running data processing only (add --ml for GPU inference)...")

    modal_example(run_ml=run_ml)
