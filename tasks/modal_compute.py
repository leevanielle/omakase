"""
Modal Compute Integration

Provides serverless compute functions via Modal for:
- Heavy data processing (pandas, polars)
- ML model inference
- Batch operations
- GPU workloads

Usage in flows:
    from tasks.modal_compute import process_dataframe, run_inference

    # Process data on Modal
    result = process_dataframe.remote(data_dict)

    # Run ML inference on Modal GPU
    predictions = run_inference.remote(texts)
"""
import modal

# Create Modal app
app = modal.App("omakase")

# Base image with common data science packages
data_image = (
    modal.Image.debian_slim(python_version="3.12")
    .pip_install(
        "pandas>=2.0",
        "numpy>=1.26",
        "polars>=0.20",
        "pyarrow>=14.0",
    )
)

# ML image with transformers and torch
ml_image = (
    modal.Image.debian_slim(python_version="3.12")
    .pip_install(
        "torch>=2.0",
        "transformers>=4.35",
        "sentence-transformers>=2.2",
        "numpy>=1.26",
    )
)

# LLM image for OpenAI/Groq
llm_image = (
    modal.Image.debian_slim(python_version="3.12")
    .pip_install(
        "openai>=1.0",
        "groq>=0.4",
        "langchain>=0.1",
        "langchain-openai>=0.0.5",
    )
)


# =============================================================================
# DATA PROCESSING FUNCTIONS
# =============================================================================

@app.function(image=data_image, timeout=600)
def process_dataframe(data: dict, operations: list[str] = None) -> dict:
    """
    Process a dataframe on Modal's serverless infrastructure.

    Args:
        data: Dictionary representation of dataframe (from df.to_dict())
        operations: List of operations to perform:
            - "clean": Remove nulls and duplicates
            - "normalize": Normalize numeric columns
            - "aggregate": Group and aggregate

    Returns:
        Processed dataframe as dictionary

    Example:
        from tasks.modal_compute import process_dataframe

        df = pd.DataFrame({"a": [1, 2, 3], "b": [4, 5, 6]})
        result = process_dataframe.remote(df.to_dict(), ["clean", "normalize"])
        processed_df = pd.DataFrame(result)
    """
    import pandas as pd
    import numpy as np

    df = pd.DataFrame(data)
    operations = operations or ["clean"]

    for op in operations:
        if op == "clean":
            # Remove nulls and duplicates
            df = df.dropna()
            df = df.drop_duplicates()

        elif op == "normalize":
            # Normalize numeric columns to 0-1 range
            numeric_cols = df.select_dtypes(include=[np.number]).columns
            for col in numeric_cols:
                min_val = df[col].min()
                max_val = df[col].max()
                if max_val > min_val:
                    df[col] = (df[col] - min_val) / (max_val - min_val)

        elif op == "aggregate":
            # Example aggregation - customize as needed
            numeric_cols = df.select_dtypes(include=[np.number]).columns
            if len(numeric_cols) > 0:
                df = df.agg({col: ["mean", "sum", "count"] for col in numeric_cols})

    return df.to_dict()


@app.function(image=data_image, timeout=600)
def process_large_csv(csv_content: str, chunk_size: int = 10000) -> dict:
    """
    Process a large CSV file in chunks on Modal.

    Args:
        csv_content: CSV file content as string
        chunk_size: Number of rows per chunk

    Returns:
        Summary statistics and processed data
    """
    import pandas as pd
    from io import StringIO

    # Read CSV
    df = pd.read_csv(StringIO(csv_content))

    # Process in chunks for memory efficiency
    results = []
    for i in range(0, len(df), chunk_size):
        chunk = df.iloc[i:i + chunk_size]
        # Process chunk (customize as needed)
        chunk_result = {
            "start_idx": i,
            "end_idx": min(i + chunk_size, len(df)),
            "row_count": len(chunk),
            "columns": list(chunk.columns),
        }
        results.append(chunk_result)

    return {
        "total_rows": len(df),
        "total_columns": len(df.columns),
        "columns": list(df.columns),
        "dtypes": {col: str(dtype) for col, dtype in df.dtypes.items()},
        "chunks_processed": len(results),
        "sample_data": df.head(100).to_dict(),
    }


@app.function(image=data_image, timeout=300)
def transform_with_polars(data: dict, query: str) -> dict:
    """
    Transform data using Polars SQL interface on Modal.

    Args:
        data: Dictionary representation of dataframe
        query: SQL query to execute (use 'df' as table name)

    Returns:
        Query result as dictionary

    Example:
        result = transform_with_polars.remote(
            data=df.to_dict(),
            query="SELECT * FROM df WHERE value > 100 ORDER BY date DESC"
        )
    """
    import polars as pl

    df = pl.DataFrame(data)

    # Execute SQL query
    ctx = pl.SQLContext()
    ctx.register("df", df)
    result = ctx.execute(query).collect()

    return result.to_dict()


# =============================================================================
# ML INFERENCE FUNCTIONS
# =============================================================================

@app.function(image=ml_image, gpu="T4", timeout=300)
def generate_embeddings(texts: list[str], model_name: str = "all-MiniLM-L6-v2") -> list[list[float]]:
    """
    Generate text embeddings using sentence-transformers on GPU.

    Args:
        texts: List of texts to embed
        model_name: Sentence transformer model name

    Returns:
        List of embedding vectors

    Example:
        embeddings = generate_embeddings.remote(
            ["Hello world", "How are you?"],
            model_name="all-MiniLM-L6-v2"
        )
    """
    from sentence_transformers import SentenceTransformer

    model = SentenceTransformer(model_name)
    embeddings = model.encode(texts, convert_to_numpy=True)

    return embeddings.tolist()


@app.function(image=ml_image, gpu="T4", timeout=300)
def classify_texts(texts: list[str], labels: list[str]) -> list[dict]:
    """
    Zero-shot text classification on GPU.

    Args:
        texts: Texts to classify
        labels: Possible classification labels

    Returns:
        List of classification results with scores

    Example:
        results = classify_texts.remote(
            texts=["I love this product!", "This is terrible"],
            labels=["positive", "negative", "neutral"]
        )
    """
    from transformers import pipeline

    classifier = pipeline(
        "zero-shot-classification",
        model="facebook/bart-large-mnli",
        device=0  # Use GPU
    )

    results = []
    for text in texts:
        result = classifier(text, labels)
        results.append({
            "text": text,
            "label": result["labels"][0],
            "score": result["scores"][0],
            "all_scores": dict(zip(result["labels"], result["scores"])),
        })

    return results


@app.function(image=ml_image, gpu="T4", timeout=600)
def summarize_texts(texts: list[str], max_length: int = 150) -> list[str]:
    """
    Summarize texts using transformer model on GPU.

    Args:
        texts: Texts to summarize
        max_length: Maximum summary length

    Returns:
        List of summaries
    """
    from transformers import pipeline

    summarizer = pipeline(
        "summarization",
        model="facebook/bart-large-cnn",
        device=0
    )

    summaries = []
    for text in texts:
        if len(text) > 100:  # Only summarize if text is long enough
            result = summarizer(text, max_length=max_length, min_length=30)
            summaries.append(result[0]["summary_text"])
        else:
            summaries.append(text)

    return summaries


# =============================================================================
# LLM FUNCTIONS
# =============================================================================

@app.function(image=llm_image, timeout=300, secrets=[modal.Secret.from_name("openai-secret")])
def llm_batch_process(
    prompts: list[str],
    model: str = "gpt-4o-mini",
    system_prompt: str = None
) -> list[str]:
    """
    Process multiple prompts with OpenAI in batch on Modal.

    Requires: Modal secret named "openai-secret" with OPENAI_API_KEY

    Args:
        prompts: List of prompts to process
        model: OpenAI model name
        system_prompt: Optional system prompt

    Returns:
        List of responses

    Example:
        responses = llm_batch_process.remote(
            prompts=["Summarize: ...", "Translate: ..."],
            model="gpt-4o-mini",
            system_prompt="You are a helpful assistant."
        )
    """
    import os
    from openai import OpenAI

    client = OpenAI(api_key=os.environ["OPENAI_API_KEY"])

    responses = []
    for prompt in prompts:
        messages = []
        if system_prompt:
            messages.append({"role": "system", "content": system_prompt})
        messages.append({"role": "user", "content": prompt})

        response = client.chat.completions.create(
            model=model,
            messages=messages,
        )
        responses.append(response.choices[0].message.content)

    return responses


# =============================================================================
# BATCH PROCESSING UTILITIES
# =============================================================================

@app.function(image=data_image, timeout=600)
def parallel_process(items: list, operation: str = "identity") -> list:
    """
    Process items in parallel on Modal.

    Args:
        items: List of items to process
        operation: Operation to perform:
            - "identity": Return as-is
            - "uppercase": Convert strings to uppercase
            - "double": Double numeric values

    Returns:
        Processed items
    """
    results = []
    for item in items:
        if operation == "identity":
            results.append(item)
        elif operation == "uppercase" and isinstance(item, str):
            results.append(item.upper())
        elif operation == "double" and isinstance(item, (int, float)):
            results.append(item * 2)
        else:
            results.append(item)

    return results


# =============================================================================
# PREFECT TASK WRAPPERS
# =============================================================================

def create_prefect_task(modal_func):
    """
    Create a Prefect task wrapper for a Modal function.

    Usage:
        from prefect import task
        process_df_task = create_prefect_task(process_dataframe)

        @flow
        def my_flow():
            result = process_df_task(data)
    """
    from prefect import task
    from functools import wraps

    @task(name=f"modal_{modal_func.__name__}")
    @wraps(modal_func)
    def wrapper(*args, **kwargs):
        return modal_func.remote(*args, **kwargs)

    return wrapper


# Pre-wrapped Prefect tasks for convenience
# Usage: from tasks.modal_compute import modal_process_dataframe
#        result = modal_process_dataframe.submit(data).result()

try:
    from prefect import task

    @task(name="modal_process_dataframe", cache_policy=None)
    def modal_process_dataframe(data: dict, operations: list[str] = None) -> dict:
        """Prefect task wrapper for process_dataframe."""
        return process_dataframe.remote(data, operations)

    @task(name="modal_generate_embeddings", cache_policy=None)
    def modal_generate_embeddings(texts: list[str], model_name: str = "all-MiniLM-L6-v2") -> list:
        """Prefect task wrapper for generate_embeddings."""
        return generate_embeddings.remote(texts, model_name)

    @task(name="modal_classify_texts", cache_policy=None)
    def modal_classify_texts(texts: list[str], labels: list[str]) -> list:
        """Prefect task wrapper for classify_texts."""
        return classify_texts.remote(texts, labels)

except ImportError:
    pass  # Prefect not available


# =============================================================================
# LOCAL TESTING
# =============================================================================

if __name__ == "__main__":
    # Test locally with: modal run tasks/modal_compute.py
    import pandas as pd

    # Test data processing
    test_data = {"a": [1, 2, 3, None], "b": [4, 5, 6, 7]}

    with app.run():
        result = process_dataframe.remote(test_data, ["clean"])
        print("Processed data:", result)
