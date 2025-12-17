from loguru import logger  # `logger` is preferred over native Python's `print`
from utils.flow_utils import flow
from prefect import task
from tasks.manage_envs import get_omakase_env
from datetime import datetime, timedelta, timezone
from tasks.mongodb_client import MongoDBClientManager, save_stub
# from flows.tasks_v2_pipeline import tasks_v2_pipeline

CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')

@task(name="fetch_recent_v2_tasks")
def fetch_recent_v2_tasks(start_time: datetime, end_time: datetime) -> list[dict]:
    with MongoDBClientManager() as client:
        v2_tasks = client["v2"]["tasks"]
        cursor = v2_tasks.find({
            "updatedAt": {"$gte": start_time, "$lt": end_time}
        })
        results = list(cursor)
        logger.info(f"📥 Pulled {len(results)} tasks from v2.tasks")
        return results

@task(name="get_existing_v1_task_ids")
def get_existing_v1_task_ids(task_ids: list[str]) -> set[str]:
    with MongoDBClientManager() as client:
        v1_tasks = client["v1"]["tasks"]
        existing = v1_tasks.find({"_id": {"$in": task_ids}}, {"_id": 1})
        found = {str(doc["_id"]) for doc in existing}
        logger.info(f"🧾 Found {len(found)} existing v1.tasks IDs")
        return found

@task(name="sync_v2_to_v1")
def sync_v2_to_v1(tasks_to_insert: list[dict]) -> int:
    if not tasks_to_insert:
        logger.info("⚠️ No new tasks to insert into v1.tasks")
        return 0

    with MongoDBClientManager() as client:
        v1_tasks = client["v1"]["tasks"]
        result = v1_tasks.insert_many(tasks_to_insert)
        logger.success(f"✅ Inserted {len(result.inserted_ids)} new tasks into v1.tasks")
        return len(result.inserted_ids)

@flow(name="v2_tasks_to_v1_tasks")
def v2_tasks_to_v1_tasks(days: int=30):
    logger.info("🎬 Starting flow: v2_tasks_to_v1_tasks")
    end_time = datetime.now(timezone.utc)
    start_time = end_time - timedelta(days=days)
    logger.info(f"🕰 Syncing tasks updated between {start_time} and {end_time}")

    v2_tasks = fetch_recent_v2_tasks.submit(start_time, end_time).result()
    if not v2_tasks:
        logger.info("📭 No v2.tasks to sync")
        return

    task_ids = [task["_id"] for task in v2_tasks if "_id" in task]
    existing_ids = get_existing_v1_task_ids.submit(task_ids).result()

    new_tasks = [task for task in v2_tasks if str(task["_id"]) not in existing_ids]
    synced_count = sync_v2_to_v1.submit(new_tasks).result()

    save_stub.submit(
        collection_name="reverseTaskSync",
        source="v2/tasks",
        target="v1/tasks",
        source_total=len(v2_tasks),
        target_total=synced_count,
        data={
            "syncedTaskIds": [str(task["_id"]) for task in new_tasks],
            "excludingExistingTaskIds": list(existing_ids),
            "range": {
                "start": start_time.isoformat(),
                "end": end_time.isoformat()
            }
        }
    ).result()

    logger.success(f"🎉 Reverse sync done: {synced_count} new tasks written to v1.tasks")
    # tasks_v2_pipeline() # run the tasks_v2_pipeline to embed the tasks

def local():
    v2_tasks_to_v1_tasks()

if __name__ == "__main__":
    local()