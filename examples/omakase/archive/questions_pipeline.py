from loguru import logger
from utils.flow_utils import flow
from prefect import task
from langchain_openai.embeddings import OpenAIEmbeddings
from pymongo import UpdateOne
from pymongo.collection import Collection
from datetime import datetime, timedelta, timezone
from tasks.mongodb_client import MongoDBClientManager, save_stub
from tasks.manage_envs import get_omakase_env


def build_embedding_input(doc: dict) -> str:
    return doc.get("title", "").strip()


@task(name="embed_questions")
def embed_questions() -> int:
    embedding_model = OpenAIEmbeddings(
        api_key=get_omakase_env("OPENAI_API_KEY"),
        model="text-embedding-3-small"
    )

    with MongoDBClientManager() as client:
        QuestionsV1: Collection = client["v1"]["questions"]
        now = datetime.now(tz=timezone.utc)
        ninety_days_ago = now - timedelta(days=90)

        # Filter for missing or stale embeddings
        query = {
            "$or": [
                { "embedding": { "$exists": False } },
                { "embeddedAt": { "$exists": False } },
                { "embeddedAt": { "$lt": ninety_days_ago } }
            ]
        }

        cursor = QuestionsV1.find(query)
        bulk_ops = []
        successful_embeds = 0

        for doc in cursor:
            text = build_embedding_input(doc)

            if not text:
                logger.info("Question has no title, skipping")
                continue

            vector = embedding_model.embed_query(text)
            bulk_ops.append(
                UpdateOne(
                    {"_id": doc["_id"]},
                    {"$set": {
                        "embedding": vector,
                        "embeddedAt": now
                    }}
                )
            )

        if bulk_ops:
            result = QuestionsV1.bulk_write(bulk_ops)
            successful_embeds += result.modified_count
            logger.success(f"🔢 Embedded {successful_embeds} questions")

    return successful_embeds


@flow(name="questions_pipeline")
def questions_pipeline() -> None:
    logger.info("🚀 Running questions pipeline...")

    # Step 1: Get total count of how many questions should be embedded (for stub)
    now = datetime.now(tz=timezone.utc)
    ninety_days_ago = now - timedelta(days=90)
    with MongoDBClientManager() as client:
        QuestionsV1: Collection = client["v1"]["questions"]
        total_to_embed = QuestionsV1.count_documents({
            "$or": [
                { "embedding": { "$exists": False } },
                { "embeddedAt": { "$exists": False } },
                { "embeddedAt": { "$lt": ninety_days_ago } }
            ]
        })
    
    # Step 2: Embed questions in v1.questions
    successful_embeds = embed_questions.submit().result()

    # Step 3: Prepare and save stub
    stub_data = {
        "embedding": {
            "successCount": successful_embeds,
            "successRate": successful_embeds / total_to_embed if total_to_embed != 0 else None,
            "model": "text-embedding-3-small"
        },
    }

    save_stub.submit(
        collection_name="questions",
        source="v1/questions",
        target="v1/questions",
        source_total=total_to_embed,
        target_total=successful_embeds,
        data=stub_data
    ).result()

    logger.success(f"🎉 Done: {successful_embeds}/{total_to_embed} questions embedded.")

def local():
    questions_pipeline()

if __name__ == "__main__":
    local()