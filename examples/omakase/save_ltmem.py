import os, time
from datetime import datetime, timedelta, timezone
from typing import List
from langchain_groq import ChatGroq
from loguru import logger
from pymongo import MongoClient, UpdateOne
from langchain_core.messages import SystemMessage
from pydantic import BaseModel, Field
from utils.flow_utils import flow
from prefect import task
from pymongo.collection import Collection
from tasks.llm import load_llm
from tasks.manage_envs import get_omakase_env
from tasks.mongodb_client import MongoDBClientManager, save_stub
from tasks.redisdb_client import RedisDBClientManager


class LongTermMemory(BaseModel):
    id: str = Field(alias="_id")
    summary: str
    created_at: datetime = Field(default=datetime.now(tz=timezone.utc), alias="createdAt")
    updated_at: datetime = Field(default=datetime.now(tz=timezone.utc), alias="updatedAt")

    
@task(name="build_ltmem_pipeline")
def build_ltmem_pipeline(mock: bool=False):
    YUKO_USER_ID = get_omakase_env('YUKO_USER_ID')
    now = datetime.now(tz=timezone.utc)
    
    # Filter for messages in the past day.
    match_stage_last_1_day = {
        '$match': {
            'createdAt': {'$gte': now - timedelta(days=1)}
        }
    }

    # Join tags collection, but only return messages where the tag is a chatroom, has YUKO, is of size 2, and is not archived.
    lookup_stage_yuko_chatrooms_with_pipeline = {
        '$lookup': {
            'from': 'tags', 
            'localField': 'tags', 
            'foreignField': '_id', 
            'as': 'chatroom', 
            'pipeline': [
                {
                    '$match': {
                        'isDirectChat': True, # Ensure tag is a chatroom
                        'isArchive': False, # Ensure tag is not archived
                        'isPublic': False, 
                        'members': { # Ensure that YUKO is one of the users
                            '$all': [
                                YUKO_USER_ID
                            ]
                        }, 
                        '$expr': { # Ensure size of chatroom is 2 members.
                            '$eq': [
                                {
                                    '$size': '$members'
                                }, 2
                            ]
                        }
                    }
                }, { # Only _id & members fields are needed.
                    '$project': {
                        '_id': 1, 
                        'members': 1
                    }
                }
            ]
        }
    }

    # Join tags collection, but only return messages where the tag is a chatroom, has YUKO, is of size 2, and is not archived.
    # TODO: Once mongomock supports pipeline inside of $lookup, we can remove this. See here: https://github.com/mongomock/mongomock/pull/913
    lookup_stage_yuko_chatrooms_without_pipeline = {
        '$lookup': {
            'from': 'tags', 
            'localField': 'tags', 
            'foreignField': '_id', 
            'as': 'chatroom', 
        }
    }

    unwind_yuko_chatrooms = { 
        '$unwind': '$chatroom'
    }

    # NOTE: This is only required for testing, because `pipeline` is not yet supported in MongoMock.
    # MUST be used AFTER lookup_stage_yuko_chatrooms_without_pipeline & unwind_yuko_chatrooms.
    # TODO: Once mongomock supports pipeline inside of $lookup, we can remove this. See here: https://github.com/mongomock/mongomock/pull/913
    match_stage_because_lookup_without_pipeline = {
        "$match": {
            "chatroom.isDirectChat": True,
            "chatroom.isArchive": False,
            "chatroom.isPublic": False,
            "chatroom.members": {
                "$all": [YUKO_USER_ID]
            },
            "$expr": {
                "$eq": [{"$size": "$chatroom.members"}, 2]
            }
        }
    }

    add_field_user_id = { # Add a field called `userId` to get the userId of who YUKO chatted with
        '$addFields': {
            'userId': {
                '$arrayElemAt': [
                    {
                        '$filter': {
                            'input': '$chatroom.members', 
                            'cond': {
                                '$ne': [
                                    '$$this', YUKO_USER_ID
                                ]
                            }
                        }
                    }, 0
                ]
            }
        }
    }

    group_by_chatroom_id_and_user_id = { # Group all messages in a YUKO <> User chatroom with _id of `tagId--userId` and contain messages as an array under that document
        '$group': {
            '_id': { "$concat": ["$chatroom._id", "--", "$userId"] },
            'messages': {
                '$push': {
                    'rawText': '$rawText', 
                    'createdAt': '$createdAt', 
                    'createdBy': '$createdBy'
                }
            }
        }
    }

    sort_by_created_at = { # Ensure messages are sorted in ascending order
        '$sort': {
            'messages.createdAt': 1
        }
    }

    if mock:
        # TODO: Once mongomock supports pipeline inside of $lookup, we can remove this and return the normal pipeline. See here: https://github.com/mongomock/mongomock/pull/913
        return [
            match_stage_last_1_day,
            lookup_stage_yuko_chatrooms_without_pipeline,
            unwind_yuko_chatrooms,
            match_stage_because_lookup_without_pipeline,
            add_field_user_id,
            group_by_chatroom_id_and_user_id,
            sort_by_created_at
        ]
    return [
        match_stage_last_1_day,
        lookup_stage_yuko_chatrooms_with_pipeline,
        unwind_yuko_chatrooms,
        add_field_user_id,
        group_by_chatroom_id_and_user_id,
        sort_by_created_at
    ]

@task(name="process_conversations")
def process_conversations(conversations: list[dict], chat_model: ChatGroq) -> tuple[list, dict]:
    logger.info(f"💬 Summarizing {len(conversations)} YUKO conversations from the past day...")

    YUKO_USER_ID = get_omakase_env('YUKO_USER_ID')
    redis_bulk_store = {}
    mongo_bulk_updates = []

    for conversation in conversations:
        PROMPT = """
        You are YUKO, an AI assistant who provides structured daily conversation summaries.

        Your goal is to generate a well-organized, natural-sounding summary of today's discussions, formatted like a personal recap. 

        ### Instructions:
        1. Write in a natural, friendly tone like a recap from a helpful assistant.  
        2. Follow this exact format to maintain consistency across summaries:  
        - Start with an overview sentence summarizing the key topics.  
        - Use structured bullet points to highlight important interactions.  
        - Summarize recurring requests instead of listing every individual instance.  
        - End with a final sentence reinforcing the main theme of the day.  

        ---

        ### Existing Long-Term Memory Summary:
        {existing_summary}

        ### New Daily Chat Data:
        {chat_history}

        ### Example Summary Format:
        Today, we talked a lot about [main topics]. You frequently asked me to [primary actions].  
        - You asked me to [specific request], and I [response].  
        - You wanted to know [specific question], so I [response].  
        - At one point, you asked [another question], and I provided [summary of response].  
        - I also reminded you about [something important], and you [reaction].  
        Most of our conversations focused on [overall theme].  

        Now, generate a concise, structured daily summary that follows the exact format above.
        """

        chatroom_id, user_id = conversation["_id"].split("--")
        messages: List[dict] = conversation["messages"]

        with MongoDBClientManager() as client:
            LongTermMemories: Collection = client["v2"]["longTermMemories"]
            existing_doc = LongTermMemories.find_one({"_id": f"{chatroom_id}--{user_id}"})

        existing_memory = LongTermMemory(**existing_doc) if existing_doc else LongTermMemory(_id=f"{chatroom_id}--{user_id}", summary="")

        formatted_text = "\n".join([
            f"[{msg['createdAt']}] {'YUKO:' if msg['createdBy'] == YUKO_USER_ID else 'user:'} {msg['rawText']}"
            for msg in messages
        ])

        try:
            prompt_msg = PROMPT.format(
                existing_summary=existing_memory.summary,
                chat_history=formatted_text
            )
            messages = [SystemMessage(content=prompt_msg)]
            new_summary = chat_model.invoke(messages)

            existing_memory.summary = new_summary.content
            summary_data = existing_memory.model_dump(by_alias=True)

            mongo_bulk_updates.append(UpdateOne(
                {"_id": f"{chatroom_id}--{user_id}"},
                {"$set": summary_data},
                upsert=True
            ))
            redis_bulk_store[f"ltmem:{chatroom_id}--{user_id}"] = new_summary.content

        except Exception as e:
            logger.warning(f"❌ Failed to process chatroom {chatroom_id} for user {user_id}, skipping: {e}")

    return mongo_bulk_updates, redis_bulk_store

@task(name="save_bulk_results")
def save_bulk_results(mongo_bulk_updates, redis_bulk_store) -> int:
    logger.info("📝 Bulk writing memories into MongoDB and Redis...")

    # Mongo
    success_writes = 0
    with MongoDBClientManager() as mongo_client:
        LongTermMemories: Collection = mongo_client["v2"]["longTermMemories"]
        try:
            res = LongTermMemories.bulk_write(mongo_bulk_updates, ordered=False)
            success_writes = res.inserted_count + res.upserted_count + res.modified_count
            logger.info(f"✅ Bulk updated {len(mongo_bulk_updates)} entries in MongoDB.")
        except Exception as e:
            logger.error(f"❌ Bulk upsert to MongoDB failed: {e}")
            raise e

    # Redis
    with RedisDBClientManager() as redis_client:
        try:
            redis_client.mset(redis_bulk_store)
            pipe = redis_client.pipeline()
            for key in redis_bulk_store:
                pipe.expire(key, 24 * 60 * 60) # 1 day expiration
            pipe.execute()
            logger.info(f"✅ Bulk updated {len(redis_bulk_store)} entries in Redis.")
        except Exception as e:
            logger.error(f"❌ Failed Redis bulk insert: {e}")
            raise e

    return success_writes

@flow(name="save_ltmem")
def save_ltmem() -> None:
    chat_model = load_llm()

    timer_start = time.time()

    logger.info("🚀 Aggregating YUKO conversations from the past day...")
    LTMEM_PIPELINE = build_ltmem_pipeline(mock=False)

    with MongoDBClientManager() as client:
        MessagesV1: Collection = client["v1"]["messages"]
        conversations = list(MessagesV1.aggregate(LTMEM_PIPELINE))
    source_total = len(conversations)
    logger.info(f"🚀 Finished aggregating! There are {source_total} conversations to summarize today.")

    mongo_bulk_updates, redis_bulk_store = process_conversations(conversations, chat_model)

    # If neither exist, abort and save stub with 0 memories created
    if not(mongo_bulk_updates or redis_bulk_store):
        logger.warning("🧹 There were no conversations to update! Aborting and cleaning up.")
        save_stub(
            collection_name="longTermMemories",
            source="v1/messages",
            target="v2/longTermMemories",
            source_total=source_total,
            target_total=0, # set to 0 because there were no long-term memories to create
            data={
                "successRate": target_total / source_total if source_total > 0 else 0,
                "totalProcessingTime": time.time() - timer_start
            }
        )
        return
    
    # Otherwise, bulk update long-term memories and save stub.
    target_total = save_bulk_results.submit(mongo_bulk_updates, redis_bulk_store).result()

    timer_end = time.time()

    logger.success(f"✅ Finished long-term memory flow in {timer_end - timer_start} seconds!")

    save_stub(
        collection_name="longTermMemories",
        source="v1/messages",
        target="v2/longTermMemories",
        source_total=source_total,
        target_total=target_total,
        data={
            "successRate": target_total / source_total if source_total > 0 else 0,
            "totalProcessingTime": timer_end - timer_start
        }
    )

def local():
    save_ltmem()

if __name__ == "__main__":
    local()