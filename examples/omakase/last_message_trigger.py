from datetime import datetime, timezone
from loguru import logger
from pymongo.collection import Collection
from utils.flow_utils import flow
from tasks.mongodb_client import MongoDBClientManager


@flow(name="last_message_trigger")
def last_message_trigger(new_message: dict):
    logger.info("🎬 Starting flow: last_message_trigger")

    # Step 1: Validate the message
    message_id = new_message.get("_id")
    tags = new_message.get("tags")

    if not tags:
        raise ValueError("❌ Message is missing tags. At least one tag is required.")

    if not message_id:
        raise ValueError("❌ Message is missing _id. Cannot continue without a unique identifier.")

    # Step 2: Construct the payload
    tag_id = tags[0]
    last_message_payload = {
        "lastMessage": {
            "messageId": message_id,
            "savedAt": datetime.now(tz=timezone.utc)
        }
    }

    with MongoDBClientManager() as client:
        Projects: Collection = client["v1"]["projects"]
        Tasks: Collection = client["v2"]["tasks"]
        Tags: Collection = client["v1"]["tags"]
        TimetrackerReports: Collection = client["v1"]["timetrackerReports"]

        # Step 3a: Check if the tag is associated with a task.
        # If the task is valid, update the task with the payload.
        # Otherwise, continue to 3b.
        associated_task = Tasks.find_one(
            {"_id": tag_id},
            {"_id": 1, "projectId": 1}
        )

        if associated_task:
            project_id = associated_task.get("projectId")
            if not project_id:
                raise RuntimeError("❌ Task found, but no projectId is associated.")

            if not Projects.find_one({"_id": project_id}, {"_id": 1}):
                raise RuntimeError(f"❌ Project with _id {project_id} does not exist.")

            result = Tasks.update_one(
                {"_id": associated_task["_id"]},
                {"$set": last_message_payload}
            )

            if result.modified_count:
                logger.info("✅ Task document updated with lastMessage.")
                return

        # Step 3b: Check if the tag is associated with a tag.
        # Update the tag with the payload if the tag exists.
        # Otherwise, continue to 3c.
        result = Tags.find_one_and_update(
            {"_id": tag_id},
            {"$set": last_message_payload}
        )

        if result:
            logger.info("✅ Tag document updated with lastMessage.")
            return

        # Step 3c: Check if the tag is associated with a time tracker.
        # Simply pass, as we don't use lastMessage for time trackers, and return a successful run.
        # Otherwise, continue to 3d.
        result = TimetrackerReports.find_one(
            {"_id": tag_id},
            {"_id": 1}
        )

        if result:
            logger.info("✅ Tag ID is associated with a time tracker, no update needed.")
            return

        # Step 3d: Fallback, if all cases fail. Neither tag nor task matched, so return an error.
        raise ValueError(f"❌ Tag ID '{tag_id}' is not associated with a valid task or tag.")


def local():
    last_message_trigger()

if __name__ == "__main__":
    local()
