from loguru import logger
from utils.flow_utils import flow
from prefect import task
from langchain_openai.embeddings import OpenAIEmbeddings
from pymongo import UpdateOne
from pymongo.collection import Collection
from datetime import datetime, timedelta, timezone
from tasks.mongodb_client import MongoDBClientManager, save_stub
from tasks.manage_envs import get_omakase_env


def build_consultant_embedding_input(consultant: dict) -> str:
    """
    Build embedding input string from consultant data.
    Concatenates key fields: name, tagline, skills, experience, etc.
    """
    profile = consultant.get('profile', {})
    
    parts = []
    
    # Name
    first_name = profile.get('firstName', '').strip()
    last_name = profile.get('lastName', '').strip()
    if first_name or last_name:
        parts.append(f"Name: {first_name} {last_name}".strip())
    
    # Tagline
    tagline = profile.get('tagline', '').strip()
    if tagline:
        parts.append(f"Tagline: {tagline}")
    
    # About Me / Experience
    about_me = profile.get('aboutMe', '').strip()
    if about_me:
        parts.append(f"Experience: {about_me}")
    
    # Expertise answers
    expertise_answers = profile.get('expertise', {}).get('answers', [])
    if expertise_answers:
        expertise_text = []
        for answer in expertise_answers:
            value = answer.get('value', '').strip()
            rating = answer.get('rating', 0)
            if value and rating > 0:
                expertise_text.append(f"{value} (rating: {rating})")
        if expertise_text:
            parts.append(f"Expertise: {'; '.join(expertise_text)}")
    
    # Work experiences
    work_experiences = profile.get('workExperiences', [])
    if work_experiences:
        work_text = []
        for exp in work_experiences:
            title = exp.get('title', '').strip()
            company = exp.get('company', '').strip()
            if title or company:
                work_text.append(f"{title} at {company}".strip())
        if work_text:
            parts.append(f"Work Experience: {'; '.join(work_text)}")
    
    # Location
    location = profile.get('location', {})
    location_parts = []
    for field in ['city', 'state', 'country']:
        if location.get(field):
            location_parts.append(location[field])
    if location_parts:
        parts.append(f"Location: {', '.join(location_parts)}")
    
    return '\n'.join(parts)


@task(name="embed_consultants")
def embed_consultants() -> int:
    """
    Generate embeddings for consultants that don't have them or have stale ones.
    """
    embedding_model = load_llm(model_name="text-embedding-3-small")

    with MongoDBClientManager() as client:
        Users: Collection = client["v1"]["users"]
        now = datetime.now(tz=timezone.utc)
        ninety_days_ago = now - timedelta(days=90)

        # Filter for missing or stale embeddings
        query = {
            "$or": [
                {"embedding": {"$exists": False}},
                {"embeddedAt": {"$exists": False}},
                {"embeddedAt": {"$lt": ninety_days_ago}}
            ]
        }

        cursor = Users.find(query)
        bulk_ops = []
        successful_embeds = 0

        for consultant in cursor:
            text = build_consultant_embedding_input(consultant)

            if not text.strip():
                logger.info(f"Consultant {consultant.get('_id')} has no meaningful data, skipping")
                continue

            try:
                vector = embedding_model.embed_query(text)
                bulk_ops.append(
                    UpdateOne(
                        {"_id": consultant["_id"]},
                        {"$set": {
                            "embedding": vector,
                            "embeddedAt": now,
                            "embeddingModel": "text-embedding-3-small"
                        }}
                    )
                )

                # Execute bulk operations in batches of 100
                if len(bulk_ops) >= 100:
                    result = Users.bulk_write(bulk_ops)
                    successful_embeds += result.modified_count
                    bulk_ops = []
                    logger.info(f"Batch processed: {successful_embeds} embeddings so far")

            except Exception as e:
                logger.error(f"Failed to embed consultant {consultant.get('_id')}: {e}")
                continue

        # Process remaining bulk operations
        if bulk_ops:
            result = Users.bulk_write(bulk_ops)
            successful_embeds += result.modified_count

        logger.success(f"🔢 Embedded {successful_embeds} consultants")

    return successful_embeds


@flow(name="consultant_pipeline")
def consultant_pipeline() -> None:
    logger.info("🚀 Running consultant pipeline...")

    # Step 1: Get total count of consultants that need embedding (for stub)
    now = datetime.now(tz=timezone.utc)
    ninety_days_ago = now - timedelta(days=90)
    with MongoDBClientManager() as client:
        Users: Collection = client["v1"]["users"]
        total_to_embed = Users.count_documents({
            "$or": [
                {"embedding": {"$exists": False}},
                {"embeddedAt": {"$exists": False}},
                {"embeddedAt": {"$lt": ninety_days_ago}}
            ]
        })
    
    if total_to_embed == 0:
        logger.warning("⚠️ No consultants need embedding, ending pipeline early.")
        return

    # Step 2: Embed consultants
    successful_embeds = embed_consultants.submit().result()

    # Step 3: Prepare and save stub
    stub_data = {
        "embedding": {
            "successCount": successful_embeds,
            "successRate": successful_embeds / total_to_embed if total_to_embed != 0 else None,
            "model": "text-embedding-3-small"
        },
    }

    save_stub.submit(
        collection_name="users",
        source="v1/users",
        target="v1/users",
        source_total=total_to_embed,
        target_total=successful_embeds,
        data=stub_data
    ).result()

    logger.success(f"🎉 Done: {successful_embeds}/{total_to_embed} consultants embedded.")


def local():
    consultant_pipeline()


if __name__ == "__main__":
    local()