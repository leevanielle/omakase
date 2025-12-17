"""
MongoDB Client Manager

Provides a context manager for MongoDB connections that works with both:
- Local development (.env file)
- Deployed flows (Prefect Cloud variables)
"""
from pymongo import MongoClient
from datetime import datetime, timezone
from prefect import task
from loguru import logger
from tasks.manage_envs import get_env, get_mongodb_uri, get_mongodb_database, get_current_env


class MongoDBClientManager:
    """
    Context manager for sync MongoDB connections.

    Usage:
        with MongoDBClientManager() as client:
            db = client["my_database"]
            collection = db["my_collection"]
            result = collection.find_one({"_id": "123"})

    For legacy compatibility, also provides named database shortcuts:
        with MongoDBClientManager() as dbs:
            users = dbs["v1"]["users"]  # Main database
    """

    def __init__(self, db_url: str = None, db_name: str = None):
        """
        Initialize MongoDB client manager.

        Args:
            db_url: MongoDB connection URI. If not provided, uses MONGODB_URI or DB_URL env var.
            db_name: Database name. If not provided, uses MONGODB_DATABASE or DB_NAME env var.
        """
        self.db_url = db_url or get_mongodb_uri()
        self.db_name = db_name or get_mongodb_database()
        self.client = None

        if not self.db_url:
            raise ValueError(
                "MongoDB URI not configured. "
                "Set MONGODB_URI in your .env file or Prefect Cloud variables."
            )

    def __enter__(self):
        self.client = MongoClient(self.db_url)

        # Return a dict with named database shortcuts for backward compatibility
        return {
            "v1": self.client[self.db_name],
            "v2": self.client["v2"],
            "data": self.client["data"],
            "stub": self.client["stub"],
            "shadow": self.client["shadow"],
            # Also expose the raw client for custom database access
            "_client": self.client,
        }

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self.client:
            self.client.close()


@task(name="test_mongodb_connection", cache_policy=None)
def test_mongodb_connection(user_id: str = None) -> bool:
    """
    Test MongoDB connection.

    Args:
        user_id: Optional user ID to look up. If not provided, just tests connection.

    Returns:
        True if connection successful
    """
    try:
        with MongoDBClientManager() as dbs:
            # Test basic connection by listing collections
            db = dbs["v1"]
            collections = db.list_collection_names()
            logger.info(f"#test_mongodb_connection connected to database with {len(collections)} collections")

            # If user_id provided, test lookup
            if user_id:
                Users = db["users"]
                user = Users.find_one({"_id": user_id}, {"_id": 1})
                if user and user.get("_id") == user_id:
                    logger.info(f"#test_mongodb_connection found user {user_id}")
                else:
                    logger.warning(f"#test_mongodb_connection user {user_id} not found")

            logger.info("#test_mongodb_connection succeeded")
            return True

    except Exception as e:
        logger.error(f"#test_mongodb_connection failed: {e}")
        raise RuntimeError("MongoDB connection test failed") from e


@task(name="save_stub", cache_policy=None)
def save_stub(
    collection_name: str,
    source: str,
    target: str,
    source_total: int,
    target_total: int,
    data: dict = None,
    status: str = "success",
) -> bool:
    """
    Save a stub (audit log) into MongoDB stub database.

    Stubs track pipeline execution metadata for observability.

    Args:
        collection_name: Name of the stub collection
        source: Data source description
        target: Data target description
        source_total: Number of records from source
        target_total: Number of records written to target
        data: Optional additional data to store
        status: Execution status (success, error, etc.)

    Returns:
        Inserted document
    """
    if data is None:
        data = {}

    current_env = get_current_env()

    try:
        with MongoDBClientManager() as dbs:
            STUB = dbs["stub"][collection_name]
            end_time = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
            stub = {
                "source": source,
                "target": target,
                "status": status,
                "where": "prefect",
                "env": current_env,
                "sourceTotal": source_total,
                "targetTotal": target_total,
                "data": data,
                "timestamp": end_time,
            }
            inserted_stub = STUB.insert_one(stub)
            logger.info(f"#save_stub stub successfully inserted")
            return inserted_stub
    except Exception as e:
        logger.error(f"#save_stub failed: {e}")
        raise RuntimeError("Failed to save stub") from e
