import time
from loguru import logger
from pymongo import UpdateOne
from tasks.manage_envs import get_omakase_env
from tasks.mongodb_client import MongoDBClientManager
from pymongo.collection import Collection
from utils.flow_utils import flow


CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')


@flow(name="sync_project_updates")
def sync_project_updates(project: dict):
    logger.info(f"🎬 Starting flow on {CURRENT_ENV}: sync_project_updates")
    
    processing_start = time.time()
    project_id = project.get("_id")

    with MongoDBClientManager() as client:
        ProjectsV1: Collection = client["v1"]["projects"]
        TasksV2: Collection = client["v2"]["tasks"]

        # Step 0: Check if the project ID is provided and valid
        if not project_id:
            raise ValueError("❌ Project is missing _id. Cannot proceed without it.")

        if not ProjectsV1.find_one({"_id": project_id}, {"_id": 1}):
            raise ValueError(f"❌ Project with _id {project_id} does not exist in the database.")

        # Step 1: Fetch associated v2.tasks
        associated_tasks = TasksV2.find(
            {"projectId": project_id},
            {"_id": 1, "assignedToUserId": 1}
        ).to_list()

        if not associated_tasks:
            logger.info(f"🚫 No tasks found under project {project_id}, exiting flow.")
            return

        logger.info(f"🧹 Found {len(associated_tasks)} tasks under project {project_id}.")

        # Step 2: Build task update list
        task_updates = []
        project_assigned_user_ids = project.get("team", {}).get("metadata", {}).get("assignedUserIds", [])
        for task in associated_tasks:
            if "_id" not in task:
                logger.warning(f"❌ Task is missing _id. Skipping.")
                continue
            
            task_update = {
                "$set": {
                    "data.project": project
                }
            }

            # If the project no longer contains the assigned user, set the task's assignedToUserId to None
            if task.get("assignedToUserId") and task.get("assignedToUserId") not in project_assigned_user_ids:
                logger.info(f"🔄 Updating task {task['_id']} because user {task.get('assignedToUserId')} is no longer in the project's assigned user IDs.")
                task_update["$set"]["assignedToUserId"] = None
                task_update["$unset"] = {"data.assignedToUserId": ""}

            task_updates.append(UpdateOne(
                {"_id": task["_id"]},
                task_update
            ))

        # Step 3: Update tasks
        try:
            task_result = TasksV2.bulk_write(task_updates)
        except Exception as e:
            raise RuntimeError(f"❌ Failed to update tasks under project {project_id}") from e
        
    processing_end = time.time()

    logger.success(f"✅ Flow complete: {task_result.modified_count} tasks updated for project {project_id}.")
    logger.info(f"🕐 Processing time: {processing_end - processing_start:.2f} seconds.")


def local():
    logger.info("👇 Fetching a random project...")
    with MongoDBClientManager() as client:
        ProjectsV1 = client["v1"]["projects"]
        random_project_list = ProjectsV1.aggregate([{"$sample": {"size": 1}}]).to_list()

        if not len(random_project_list):
            logger.error(f"❌ There was a problem fetching a random project from MongoDB, exiting flow")
        
        random_project = random_project_list[0]
        logger.info(f"💡 Found one! Project {random_project.get("_id", "Unknown Project ID")}: {random_project.get("title", "Unknown Project Title")}")

    sync_project_updates(random_project)


if __name__ == "__main__":
    local()
