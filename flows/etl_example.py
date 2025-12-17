"""
ETL Example Flow - Extract, Transform, Load pattern

This flow demonstrates a common ETL pattern with MongoDB.
Customize the extract, transform, and load tasks for your use case.

Run it with: make run-local flow=etl_example
"""
from loguru import logger
from prefect import task
from utils.flow_utils import flow
from tasks.mongodb_client import MongoDBClientManager


# Sample data for demonstration (replace with your data source)
SAMPLE_DATA = [
    {"id": 1, "name": "Alice", "email": "alice@example.com", "score": 85},
    {"id": 2, "name": "Bob", "email": "bob@example.com", "score": 92},
    {"id": 3, "name": "Charlie", "email": "charlie@example.com", "score": 78},
]


@task(name="extract_data", cache_policy=None)
def extract_data(source: str = "sample") -> list:
    """
    Extract data from a source.

    In production, this might:
    - Query an API
    - Read from a file/S3
    - Query another database
    """
    logger.info(f"Extracting data from source: {source}")

    if source == "sample":
        data = SAMPLE_DATA
    else:
        # Replace with your actual data extraction logic
        # Example: data = requests.get(f"https://api.example.com/{source}").json()
        data = []

    logger.info(f"Extracted {len(data)} records")
    return data


@task(name="transform_data", cache_policy=None)
def transform_data(data: list) -> list:
    """
    Transform/clean the extracted data.

    Common transformations:
    - Normalize field names
    - Convert data types
    - Filter invalid records
    - Enrich with computed fields
    """
    logger.info(f"Transforming {len(data)} records")

    transformed = []
    for record in data:
        transformed_record = {
            "user_id": record["id"],
            "full_name": record["name"].upper(),
            "email": record["email"].lower(),
            "score": record["score"],
            "grade": "A" if record["score"] >= 90 else "B" if record["score"] >= 80 else "C",
            "processed": True,
        }
        transformed.append(transformed_record)

    logger.info(f"Transformed {len(transformed)} records")
    return transformed


@task(name="load_data", cache_policy=None)
def load_data(data: list, collection_name: str = "etl_results", dry_run: bool = True) -> dict:
    """
    Load transformed data into MongoDB.

    Set dry_run=False to actually write to the database.
    """
    logger.info(f"Loading {len(data)} records to collection: {collection_name}")

    if dry_run:
        logger.info("DRY RUN - No data written to database")
        return {"inserted": 0, "dry_run": True, "would_insert": len(data)}

    # Actual database write
    with MongoDBClientManager() as client:
        db = client["omakase"]  # Use your database name
        collection = db[collection_name]

        # Insert data
        result = collection.insert_many(data)
        inserted_count = len(result.inserted_ids)

        logger.info(f"Inserted {inserted_count} records")
        return {"inserted": inserted_count, "dry_run": False}


@flow(name="etl_example")
def etl_example(source: str = "sample", collection: str = "etl_results", dry_run: bool = True):
    """
    A complete ETL pipeline demonstrating:
    - Extract: Pull data from a source
    - Transform: Clean and enrich data
    - Load: Write to MongoDB

    Args:
        source: Data source identifier
        collection: Target MongoDB collection
        dry_run: If True, don't actually write to database
    """
    logger.info(f"Starting ETL pipeline (dry_run={dry_run})")

    # Extract
    raw_data = extract_data.submit(source)
    data = raw_data.result()

    if not data:
        logger.warning("No data extracted, skipping transform and load")
        return {"status": "empty", "records": 0}

    # Transform
    transformed_future = transform_data.submit(data)
    transformed_data = transformed_future.result()

    # Load
    load_future = load_data.submit(transformed_data, collection, dry_run)
    load_result = load_future.result()

    logger.info(f"ETL pipeline complete: {load_result}")
    return {
        "status": "success",
        "extracted": len(data),
        "transformed": len(transformed_data),
        "loaded": load_result,
    }


def local():
    """Entry point for local development"""
    # Run with dry_run=True by default for safety
    result = etl_example(source="sample", dry_run=True)
    print(f"Result: {result}")


if __name__ == "__main__":
    local()
