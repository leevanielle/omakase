from loguru import logger
from utils.flow_utils import flow
from prefect import task
from pymongo import UpdateOne
from pymongo.collection import Collection
from tasks.manage_envs import get_omakase_env
from tasks.mongodb_client import MongoDBClientManager, save_stub
from langchain_openai.embeddings import OpenAIEmbeddings
from datetime import datetime, timezone
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, wait
import time


def build_embedding_input(task: dict) -> str:
    title = task.get("title")
    messages = task.get("data", {}).get("messages", [])

    raw_text = messages[0].get("rawText") if messages and messages[0] else None

    parts = []
    if title:
        parts.append(f"Task: {title}")
    if raw_text:
        parts.append(f"Description: {raw_text}")

    return "\n".join(parts)

    
@task(name="embed_tasks")
def embed_tasks() -> int:
    embedding_model: OpenAIEmbeddings = OpenAIEmbeddings(
        api_key=get_omakase_env('OPENAI_API_KEY'),
        model="text-embedding-3-small"
    )

    def process_project_batch(project_id) -> None:
        with MongoDBClientManager() as client:
            TasksV2: Collection = client["v2"]["tasks"]
            logger.info(f"🔄 Processing project {project_id}")
            cursor = TasksV2.find({
                "projectId": project_id,
                "$or": [
                    { "embedding": { "$exists": False } },
                    { "embedding": { "$eq": None } },
                    { "embedding": { "$type": "string" } }
                ]
            })

            bulk_operations = []

            for doc in cursor:                   
                embedding_input = build_embedding_input(doc)

                if not embedding_input:
                    logger.info("Task has no title or first message, skipping")
                    continue
                
                # "Defensive" embedding -> if it fails, don't fail the whole operation. Instead continue with the next doc.
                try:
                    embedding_vector = embedding_model.embed_query(embedding_input)
                except Exception as e:
                    logger.error(f"❌ Failed to embed task {doc['_id']}: {e}, but continuing to next task")
                    continue

                bulk_operations.append(
                    UpdateOne(
                        {"_id": doc["_id"]}, 
                        {
                            "$set": {
                                "embedding": embedding_vector,
                                "embeddedAt": datetime.now(tz=timezone.utc)
                            }
                        }
                    )
                )

            if bulk_operations:
                bulk_result = TasksV2.bulk_write(bulk_operations)
                logger.success(f"🎯 Embedded {bulk_result.modified_count} tasks for project {project_id}")
                return bulk_result.modified_count
            
        return 0

    with MongoDBClientManager() as client:
        TasksV2: Collection = client["v2"]["tasks"]
        project_ids = TasksV2.distinct("projectId")

    # MongoDB had an error with 25 workers, 5 seemed to be a sweet spot.
    with ThreadPoolExecutor(max_workers=5) as executor:
        futures = [executor.submit(process_project_batch, pid) for pid in project_ids]
        results = [f.result() for f in futures]  # Collect actual results from threads

    return sum(results)


@flow(name="tasks_v2_pipeline", timeout_seconds=180)
def tasks_v2_pipeline() -> None:
    logger.info("🎬 Starting flow: tasks_v2_pipeline 🚦")

    with MongoDBClientManager() as client:
        TasksV2: Collection = client["v2"]["tasks"]
        tasks_to_embed_count = TasksV2.count_documents(
            {"$or": [
                { "embedding": { "$exists": False } },
                { "embedding": { "$eq": None } },
                { "embedding": { "$type": "string" } }
            ]}
        )

    if tasks_to_embed_count == 0:
        logger.warning("⚠️ No tasks to embed, ending flow early.")
        return

    logger.info(f"✏️ There are {tasks_to_embed_count} tasks to embed, starting now 🟢")
    successful_embeds = embed_tasks.submit().result()

    stub_data = {
        "embedding": {
            "successCount": successful_embeds,
            "successRate": successful_embeds / tasks_to_embed_count,
            "model": "text-embedding-3-small"
        }
    }

    future_stub = save_stub.submit(
        collection_name="tasks",
        source="v2/tasks",
        target="v2/tasks",
        source_total=tasks_to_embed_count,
        target_total=successful_embeds,
        data=stub_data
    ).result()

    logger.success(f"✅ Flow complete: {successful_embeds}/{tasks_to_embed_count} tasks successfully embedded. 🏆")

def local():
    tasks_v2_pipeline()

if __name__ == "__main__":
    local()