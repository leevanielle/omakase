import time
from datetime import datetime, timezone, timedelta
import uuid
from loguru import logger
from typing import Any, Dict, List, Tuple
from langchain_groq import ChatGroq
from langchain.prompts.chat import ChatPromptTemplate
from pymongo import UpdateOne
from pymongo.collection import Collection
from utils.flow_utils import flow
from prefect import task
from prefect.futures import wait

from tasks.manage_envs import get_omakase_env
from tasks.mongodb_client import MongoDBClientManager, save_stub
from tasks.llm import load_llm
from tasks.reporters import get_reporting_user_ids
from tasks.send_message import send_message


NOTIFICATION_USER_PIPELINE = lambda current_time, user_ids: [
    {
        '$match': {
            'recipientUserId': { '$in': user_ids },
            'createdAt': {
                '$gte': current_time - timedelta(days=1),
                '$lte': current_time
            }
        }
    }, {
        '$project': {
            'recipientUserId': 1, 
            'createdAt': 1,
            'title': 1,
            'content': 1,
            'fullUrl': 1,
            'formatted': {
                '$concat': [
                    '- ', '$title', ': ', '$content', {
                        '$cond': [
                            {
                                '$ifNull': [
                                    '$fullUrl', False
                                ]
                            }, {
                                '$concat': [
                                    ' ', '$fullUrl'
                                ]
                            }, ''
                        ]
                    }
                ]
            }
        }
    }, {
        '$sort': {
            'createdAt': -1
        }
    }, {
        '$group': {
            '_id': '$recipientUserId', 
            'notifications': {
                '$push': {
                    'formatted': '$formatted', 
                    'createdAt': '$createdAt',
                    'title': '$title',
                    'content': '$content',
                    'fullUrl': '$fullUrl'
                }
            }
        }
    }
]

YUKO_CHATROOM_PIPELINE = lambda YUKO_USER_ID: [
    {
        '$match': {
            '$expr': {
                '$and': [
                    {
                        '$eq': [
                            {
                                '$size': '$members'
                            }, 2
                        ]
                    }, {
                        '$eq': [
                            {
                                '$size': {
                                    '$setUnion': '$members'
                                }
                            }, 2
                        ]
                    }, {
                        '$in': [
                            YUKO_USER_ID, '$members'
                        ]
                    }
                ]
            }, 
            'isDirectChat': True, 
            'isPublic': False, 
            'isArchive': False
        }
    }, {
        '$project': {
            'userId': {
                '$first': {
                    '$filter': {
                        'input': '$members', 
                        'cond': {
                            '$ne': [
                                '$$this', YUKO_USER_ID
                            ]
                        }
                    }
                }
            }, 
            'title': 1, 
            'members': 1
        }
    }
]


@task(name="group_notifications", cache_policy=None)
def group_notifications(user_ids: list[str]) -> List[Dict[str, Any]]:
    with MongoDBClientManager() as client:
        """Fetches grouped notifications from MongoDB."""
        Notifications_V1: Collection = client["v1"]["notifications"]
        pipeline = NOTIFICATION_USER_PIPELINE(
            current_time=datetime.now(tz=timezone.utc),
            user_ids=user_ids
        )
        grouped_notifications = list(Notifications_V1.aggregate(pipeline))

        logger.debug(f"#group_notifications aggregated {len(grouped_notifications)} users' notifications")
        return grouped_notifications


@task(name="llm_generate_summaries", cache_policy=None)
def llm_generate_summaries(
    grouped_notifications: List[Dict[str, Any]],
    model: ChatGroq
) -> Tuple[List[Dict[str, Any]], int]:
    """
    Summarizes notifications using a Groq chat model.
    
    Args:
        grouped_notifications: Aggregated notifications per user.
        model: Groq model instance.

    Returns:
        Tuple of completion records and total notification count.
    """
    model_with_json = model.with_structured_output(schema={
        "recap": str,
        "rawRecap": str,
        "shortRecap": str
    }, method="json_mode", include_raw=True)

    system_prompt = """
    You are a notification summarizer & AI assistant, named Yuko. You will generate a recap of the user's notifications, PRIORITIZING THE MOST URGENT AND IMPORTANT ONES.

    ANALYZE EACH NOTIFICATION SEMANTICALLY to determine urgency based on:
    - Content meaning and context - What does the notification actually say?
    - Action required - Does the user need to do something specific?
    - Time sensitivity - Are there deadlines, due dates, or time-critical elements?
    - Impact level - How important is this to the user's work or responsibilities?
    - Directness - Is this directly addressed to the user vs. general updates?

    URGENCY EVALUATION CRITERIA:
    1. HIGH PRIORITY - Task updates requiring response, important project changes, direct messages, comments needing reply
    2. MEDIUM PRIORITY - General mentions, routine updates, status changes, project announcements
    3. LOW PRIORITY - Social updates, non-urgent announcements, informational posts

    Your goals:
    - SEMANTICALLY EVALUATE URGENCY - Read and understand each notification's meaning to determine priority
    - PRIORITIZE BY URGENCY - Always lead with the most urgent notifications based on your analysis
    - Focus on actionable items - Task assignments, deadlines, and direct requests come first
    - Group by urgency level - Use clear sections for different priority levels
    - Use urgency indicators - Add 🔥 for urgent, ⚠️ for important, 📌 for routine
    - Include the most important notifications based on semantic analysis
    - **Use valid markdown-style links** when possible (e.g., `[title](url)`)
    - Keep it easy to skim with bullet points and clear hierarchy
    - AVOID duplicate notifications
    - If ever referring to yourself, use Yuko.

    Example JSON output:
    {{
        "recap": "
            Hi! Here's your notification update from yesterday ({readable_date})  📣,
            
            🔥 **- Action Required:**
            - You were assigned a [critical task](url) by Person - DUE TODAY!
            - Person mentioned you in an [urgent message](url) about project deadline
            
            ⚠️ **Important Updates:**
            - Task status updated: [Project Alpha](url) moved to review
            - New comment on [your task](url) requires response
            
            📌 **Other Updates:**
            - General project update posted
            - Team announcement about office hours
            
            👉 Jump into [Tasks]({tasks_url}/?assignedTo={user_id}&orderBy=asc&sortBy=dueDate) to view your tasks and projects

            👉 Or head over to [Feed]({feed_url}) to catch up on messages and updates
        ",
        "rawRecap": <recap, with no markdown. just pure raw text>,
        "shortRecap": <short recap, 1-2 sentences. add markdown links as needed>
    }}
    """

    user_prompt = """
    Here are my notifications from the last 24 hours. Please analyze each one semantically to determine urgency and prioritize accordingly:
    
    {grouped_notifications}
    
    Remember to evaluate each notification based on its content meaning, action required, time sensitivity, and impact level to determine the most urgent items that need immediate attention.
    """
    
    prompt = ChatPromptTemplate.from_messages([
        (
            "system",
            system_prompt
        ),
        (
            "user",
            user_prompt
        )
    ])

    completion_records = []
    total_notifications = 0

    # Although these are nested for loops, it's still O(n), where n is the total number of notifications.
    # The pipeline has grouped the notification by each user, with each user having unique sets of notifications.
    for user in grouped_notifications:
        user_id = user["_id"]

        notifications = user["notifications"]
        total_notifications += len(notifications)
        logger.info(f"📝 Summarizing {len(notifications)} notifications for {user_id}...")

        # Create notification list for LLM processing
        notification_list = "\n".join(n["formatted"] for n in notifications)

        try:
            now = datetime.now(tz=timezone.utc)
            formatted_prompt = prompt.format_messages(
                grouped_notifications=notification_list,
                readable_date=now.strftime("%B %d, %Y"),
                user_id=user_id
            )
            
            response = model_with_json.invoke(formatted_prompt)
            
            # Extract response metadata
            raw_response = response.get("raw")
            response_metadata = raw_response.response_metadata if raw_response and hasattr(raw_response, 'response_metadata') else {}
                        
            # Extract parsed response
            parsed_response = response.get("parsed")
            recap = parsed_response.get("recap") if parsed_response else None
            raw_recap = parsed_response.get("rawRecap") if parsed_response else None
            short_recap = parsed_response.get("shortRecap") if parsed_response else None
            
            if recap is None or raw_recap is None or short_recap is None:
                raise ValueError(f"Failed to extract recap data from response: {response}")

            # Create completion record matching the schema
            completion_record = {
                "_id": str(uuid.uuid4()),  # Unique identifier
                "system": system_prompt,
                "query": notification_list,
                "answer": {
                    "recap": recap,
                    "rawRecap": raw_recap,
                    "shortRecap": short_recap
                },
                "feedback": {
                    "good": 0,
                    "bad": 0,
                },
                "timestamp": now,
                "source": "omakase.recaps",
                "metadata": {
                    "modelName": model.model_name,
                    "temperature": model.temperature,
                    "maxTokens": model.max_tokens,
                    "jsonMode": True,
                    "promptTokens": response_metadata.get("token_usage", {}).get("prompt_tokens", 0),
                    "completionTokens": response_metadata.get("token_usage", {}).get("completion_tokens", 0),
                    "processingMs": response_metadata.get("token_usage", {}).get("total_time", 0) * 1000,
                    "userId": user_id
                },
            }

            completion_records.append(completion_record)
            
        except Exception as e:
            logger.error(f"⚠️ Error summarizing for user {user_id}: {e}")
    
    return completion_records, total_notifications
    

@task(name="save_notification_summaries", cache_policy=None)
def save_notification_summaries(completion_records: List[Dict[str, Any]]) -> int:
    """Saves completion records to MongoDB and returns number of modified docs."""
    if not completion_records:
        logger.warning("⚠️ No completion records to save — skipping bulk_write.")
        return 0

    completion_updates = [
        UpdateOne(
            {"_id": completion_record["_id"]},
            {"$set": completion_record},
            upsert=True
        )
        for completion_record in completion_records
    ]
    
    with MongoDBClientManager() as client:
        Completions_V1: Collection = client["v1"]["completions"]
        
        try:
            result = Completions_V1.bulk_write(completion_updates).bulk_api_result
            count = sum(result.get(k, 0) for k in ('nInserted', 'nUpserted', 'nModified'))
            logger.info(f"✅ Wrote {count} completion records to MongoDB.")
            return count
        except Exception as e:
            logger.opt(exception=True).error("❌ Bulk write to completions failed")
            raise


@task(name="send_notification_summaries", cache_policy=None)
def send_notification_summaries(completion_records: List[Dict[str, Any]]) -> None:
    """Sends notification summaries to selected users."""
    def get_yuko_chatrooms_dict() -> dict:
        YUKO_USER_ID = get_omakase_env('YUKO_USER_ID')
        with MongoDBClientManager() as client:
            Tags_V1: Collection = client["v1"]["tags"]
            yuko_chatrooms = Tags_V1.aggregate(YUKO_CHATROOM_PIPELINE(YUKO_USER_ID))
            return {doc["userId"]: doc for doc in yuko_chatrooms}

    yuko_chatrooms_dict: dict = get_yuko_chatrooms_dict()
    send_message_futures: list = []

    for completion_record in completion_records:
        user_id = completion_record["metadata"]["userId"]
        recap = completion_record["answer"]["recap"]
        raw_recap = completion_record["answer"]["rawRecap"]
        
        if user_id not in yuko_chatrooms_dict:
            logger.warning(f"#send_notification_summaries User {user_id} does not have a chatroom with YUKO... skipping")
            continue
        
        user_yuko_chatroom = yuko_chatrooms_dict[user_id]
        send_message_future = send_message.submit({
            "rawText": raw_recap,
            "text": recap,
            "isMarkdown": True,
            "tags": [user_yuko_chatroom["_id"]],
            "mentions": [user_id]
        })
        send_message_futures.append(send_message_future)

    results = wait(futures=send_message_futures)
    logger.info(f"#send_notification_summaries Finished sending {len(send_message_futures)} messages")

@flow(name="notification_summarizer")
def notification_summarizer() -> None:
    """Main orchestrator flow: groups, summarizes, saves, and sends notifications."""
    CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')
    logger.info(f"🚀 Starting notification_summarizer flow on {CURRENT_ENV}")
    chat_model: ChatGroq = load_llm(
        model_name="openai/gpt-oss-120b",
        temperature=1
    )

    try:
        processing_start = time.time()

        # Step 1: Get reporting user ids
        reporting_user_id_list = get_reporting_user_ids()

        # Step 2: Group notifications by user
        grouped_notifications = group_notifications(user_ids=reporting_user_id_list)

        # Step 3: Use an LLM to summarize the notifications
        completion_records, total_notifications = llm_generate_summaries(grouped_notifications, chat_model)

        # Step 4: Save completion records to v1.completions
        result_future = save_notification_summaries.submit(completion_records=completion_records)
        result_count = result_future.result()

        # Step 5: Save stub of notification summary results
        stub_future = save_stub.submit(
            collection_name="notifications",
            source="v1/notifications",
            target="v1/completions",
            source_total=total_notifications,
            target_total=result_count,
            data={
                "totalProcessingTime": time.time() - processing_start,
                "model": chat_model.model_name
            }
        )
        stub_future.result()

        # Step 6: Send message to selected users
        send_notification_summaries_future = send_notification_summaries.submit(completion_records=completion_records)
        send_notification_summaries_future.result()
    
    except Exception as e:
        logger.error(e)
        raise

def local() -> None:
    notification_summarizer()

if __name__ == '__main__':
    local()