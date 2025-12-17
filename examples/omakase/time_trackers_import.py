import io
import json
import os
import uuid
from datetime import datetime
from typing import Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo
import markdown
import pandas as pd
from html import escape
from loguru import logger
from prefect import task
from prefect.runtime import flow_run
from tasks.reporters import get_reporting_emails, get_tt_reporting_emails
from utils.flow_utils import flow
from prefect.futures import wait
from langchain.prompts.chat import ChatPromptTemplate
from prefect.artifacts import create_link_artifact, create_table_artifact

# Import your existing modules (keeping the same structure)
from tasks.odeserver_client import OdeServerClient as odeserver
from tasks.utils import (
    add_hours_to_datetime, 
    convert_hour_from_decimal_to_time_format_string,
    delete_file,
    get_uuid_from_str
)
from tasks.llm import load_llm
from tasks.cloudinary_client import fetch_file_from_cloudinary, upload_file_to_cloudinary
from tasks.manage_envs import get_omakase_env
from tasks.mongodb_client import MongoDBClientManager, save_stub
from tasks.email_client import send_emails
from tasks.send_message import send_message, ODETASK
from utils.enable_loguru import generate_log_file_path


# Constants
CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')

BATCH_SIZE = 100
LOG_FILE = generate_log_file_path("time_trackers_import")

@task(name="📊 Initialize CSV Processor", cache_policy=None)
def initialize_csv_processor(df: pd.DataFrame) -> pd.DataFrame:
    """Initialize the CSV processor with optimizations."""
    logger.info(f"📊 Initializing processor for {len(df)} rows")
    
    # Optimize DataFrame
    df = df.fillna("")
    
    return df


@task(name="🔍 Validate and Correct CSV", cache_policy=None)
def validate_and_correct_csv(df: pd.DataFrame, time_tracker_public_id: str) -> pd.DataFrame:
    """Use AI to validate and correct the CSV file structure."""
    logger.info("🤖 Using AI to validate and correct CSV structure")
    logger.info(f"📝 Original CSV: {df.to_csv(index=False, sep=',')}")

    try:
        gpt = load_llm(
            model_name="openai/gpt-oss-120b", temperature=0
        ).with_structured_output(method="json_mode", schema={"csv": str, "reasoning": str})

        prompt = ChatPromptTemplate.from_messages([
            (
                "system",
                """
                You are a CSV file corrector for time tracking data.

                The CSV must have exactly these columns in order:
                "Date Column", "Task", "Task Internal ID", "Task Description", "Time Entry Notes", "Hours", "Client Internal ID", "Client Name", "Project Internal ID", "Project Title"

                Rules:
                - You are NOT allowed to change the column order or column names.
                - CRITICAL IMMUTABILITY RULE: You MUST NOT change the following values under ANY circumstances, even if they contain typos or errors: Task Internal ID, Client Internal ID, Client Name, Project Internal ID, Project Title. These values are IMMUTABLE and must be preserved exactly as they appear in the input.
                - You are allowed to change the following values, but NOT their column position: Task Description, Time Entry Notes, Hours, Date Column, Task.
                - CRITICAL: If the input CSV is missing any of the required columns, you MUST add them in the correct position and shift existing data accordingly.
                - When adding missing columns, ensure that existing data values are placed in their correct column positions, not just appended.
                - IMPORTANT: Map existing data to the correct columns by matching column names, not by position. For example, if input has "Date Column,Task,Hours,Client Name" and you need to add "Task Internal ID,Task Description,Time Entry Notes,Client Internal ID,Project Title,Project Internal ID", the result should be "Date Column,Task,Task Internal ID,Task Description,Time Entry Notes,Hours,Client Internal ID,Client Name,Project Internal ID,Project Title" with Hours and Client Name in their correct positions.
                - Valid Value Definitions:
                  - Task Description: The description of the task (string). Correct any typos, but do not ever empty it. Default to empty string.
                  - Time Entry Notes: The notes for the time entry (string). Correct any typos, but do not ever empty it. Default to empty string.
                  - Hours: The number of hours worked on the task (e.g. 1.5, string representation of a float). Correct any typos. Default 0.
                  - Date Column: The date of the time entry (e.g. "01/01/2024", "MM/DD/YYYY"). Correct any typos. Default to today's date.
                  - Task: The name of the task (string). Should be empty if Task Internal ID is not empty.
                - Keep valid values unchanged
                - For unreadable, invalid values, create suitable replacements.
                - Output as a CSV string, and include the column names in the first row.

                JSON Response:
                "csv": "corrected csv content",
                "reasoning": "explanation of changes"

                Input CSV:
                {df_content}
                """
            )
        ])
        
        llm_response = gpt.invoke(
            prompt.format_messages(df_content=df.to_csv(index=False, sep=','))
        )
        
        reasoning = llm_response.get("reasoning", "No changes needed")
        csv_content = llm_response.get("csv", "")
        
        logger.info(f"🤖 AI reasoning: {reasoning}")
        logger.info(f"🤖 CSV content: {csv_content}")
        # Parse corrected CSV
        corrected_df = pd.read_csv(io.StringIO(csv_content), sep=",", keep_default_na=False, na_filter=False)
        
        # Save corrected CSV to Cloudinary
        public_id_without_folder_name = time_tracker_public_id.split("/")[-1]
        csv_bytes = io.BytesIO(csv_content.encode("utf-8"))
        csv_bytes.name = f"{public_id_without_folder_name}_corrected.csv"
        
        corrected_csv = upload_file_to_cloudinary(
            file=csv_bytes,
            unique_id=f"{public_id_without_folder_name}_corrected",
            public_id=f"{public_id_without_folder_name}_corrected",
            folder_name="time_tracker_reports",
        )
        
        # Create Prefect link artifact for corrected CSV
        create_link_artifact(
            link=corrected_csv["secure_url"],
            link_text="Cloudinary Link to AI-corrected CSV",
            description="AI-corrected CSV"
        )
        
        logger.success("✅ CSV validated and corrected successfully")
        return corrected_df
        
    except Exception as e:
        logger.error(f"❌ CSV correction failed: {e}")
        return df  # Return original if correction fails


@task(name="📝 Insert Metadata", cache_policy=None)
def insert_metadata_task(df: pd.DataFrame, auth_user: Dict, client_id: str, project_id: str) -> pd.DataFrame:
    """Insert necessary metadata into the dataframe."""
    logger.info("📝 Inserting metadata into DataFrame")

    if not client_id or not project_id:
        logger.info("📝 Adding placeholder metadata columns for existing tasks")
        df["Client Internal ID"] = ""
        df["Client Name"] = ""
        df["Project Internal ID"] = ""
        df["Project Title"] = ""

        logger.success("✅ Placeholder metadata columns added")
        return df

    try:
        with MongoDBClientManager() as client:
            Projects = client["v1"]["projects"]
            
            project_with_org = list(Projects.aggregate([
                {"$match": {"_id": project_id}},
                {"$addFields": {"orgId": {"$toString": client_id}}},
                {"$lookup": {"from": "orgs", "localField": "orgId", "foreignField": "_id", "as": "org"}},
                {"$unwind": "$org"},
                {"$project": {"_id": 1, "title": 1, "orgId": 1, "org.name": 1}}
            ]))
            
            if not project_with_org:
                raise ValueError(f"Project not found: {project_id}")
            
            project_data = project_with_org[0]
            if not project_data.get("org"):
                raise ValueError(f"Client not found: {client_id}")
                
            # Insert metadata columns
            df["Client Internal ID"] = project_data["orgId"]
            df["Client Name"] = project_data["org"]["name"]
            df["Project Internal ID"] = project_data["_id"]
            df["Project Title"] = project_data["title"]
            
            logger.success("✅ Metadata inserted successfully")
            return df
            
    except Exception as e:
        logger.error(f"❌ Failed to insert metadata: {e}")
        raise

@task(name="📝 Update Metadata from Cache", cache_policy=None)
def update_metadata_from_cache(df: pd.DataFrame, project_client_cache: Dict) -> pd.DataFrame:
    """Update metadata using the project/client cache."""
    logger.info("📝 Updating metadata from cache")

    if not project_client_cache:
        logger.warning("⚠️ No project/client cache available")
        df["Client Internal ID"] = "Unknown"
        df["Client Name"] = "Unknown Client"
        df["Project Internal ID"] = "Unknown"
        df["Project Title"] = "Unknown Project"
        return df

    def get_metadata_for_task(task_id):
        return project_client_cache.get(str(task_id), {
            "client_id": "Unknown",
            "client_name": "Unknown Client",
            "project_id": "Unknown",
            "project_title": "Unknown Project"
        })

    df["Client Internal ID"] = df["Task Internal ID"].apply(
        lambda x: get_metadata_for_task(x)["client_id"]
    )
    df["Client Name"] = df["Task Internal ID"].apply(
        lambda x: get_metadata_for_task(x)["client_name"]
    )
    df["Project Internal ID"] = df["Task Internal ID"].apply(
        lambda x: get_metadata_for_task(x)["project_id"]
    )
    df["Project Title"] = df["Task Internal ID"].apply(
        lambda x: get_metadata_for_task(x)["project_title"]
    )

    logger.success("✅ Metadata updated from cache")
    return df


@task(name="⚡ Process Single Row", cache_policy=None)
def process_single_row(
    row_data: Tuple[int, List], 
    have_task_key: int, 
    auth_user: Dict,
    bulk_created_tasks: Dict = None
) -> Dict:
    """Process a single CSV row and create time tracker entry."""
    index, row = row_data
    
    try:
        # Parse time entry
        date = row[0]  # Date column
        hours = row[5]  # Hours column
        notes = row[4]  # Time Entry Notes
        
        timezone_offset = auth_user.get("profile", {}).get("timezone", {}).get("offset", 0) # assume no offset if no offset is given
        
        # Validate hours is a valid number before converting
        if not hours or str(hours).strip() == "":
            raise ValueError(f"Hours column is empty or missing for row {index}")
        
        # Check if hours is a valid number (float or time format)
        hours_str = str(hours).strip()
        is_valid_number = False
        try:
            float(hours_str.replace(":", "."))  # Try to convert to float
            is_valid_number = True
        except (ValueError, AttributeError):
            # If it contains ":", it might be in time format already
            if ":" in hours_str:
                is_valid_number = True
            else:
                raise ValueError(f"Hours column contains invalid value '{hours_str}' for row {index}. Expected a number (e.g., '1.5') or time format (e.g., '1:30').")
        
        # Convert hours to time format if needed
        time_str = hours
        if not isinstance(hours, str) or ":" not in str(hours):
            time_str = convert_hour_from_decimal_to_time_format_string(str(hours))
        
        started_at, ended_at = add_hours_to_datetime(
            date=date, 
            time_instance=str(time_str).strip(), 
            offset=timezone_offset
        )
        
        # Get or create task
        task = get_or_create_task(row, have_task_key, auth_user, bulk_created_tasks)
        if not task:
            logger.error(f"Failed to get or create task for row {index}")
            raise ValueError("Failed to get or create task")
        
        # Create time tracker
        time_tracker_payload = {
            "trackedBy": auth_user["_id"],
            "taskId": task["_id"],
            "times": [{
                "startedAt": started_at * 1000,
                "endedAt": ended_at * 1000
            }],
            "notes": str(notes),
            "createdBy": auth_user["_id"],
            "updatedBy": auth_user["_id"],
            "createdAt": started_at,
        }
        
        time_tracker_response = odeserver.post(endpoint="time-trackers", data=time_tracker_payload)
        if not time_tracker_response.get("ok"):
            logger.error(f"Time tracker creation failed for row {index}: {time_tracker_response.get('data')}")
            raise ValueError(f"Time tracker creation failed: {time_tracker_response.get('data')}")
        
        time_tracker_id = time_tracker_response["data"]["_id"]
        
        logger.info(f"✅ Row {index} processed successfully")
        return {
            "index": index,
            "time_tracker_id": time_tracker_id,
            "hours": hours,
        }
        
    except Exception as e:
        logger.error(f"❌ Row {index} processing failed: {e}")
        raise


@task(name="🔍 Get or Create Task", cache_policy=None)
def get_or_create_task(row: List, have_task_key: int, auth_user: Dict, bulk_created_tasks: Dict = None) -> Dict:
    """Get existing task or create new one based on have_task_key flag."""
    task_id = row[2]  # Task Internal ID

    try:
        with MongoDBClientManager() as client:
            if have_task_key:
                # Look for existing task
                Tasks = client["v2"]["tasks"]
                task_uuid = get_uuid_from_str(task_id)
                
                task = Tasks.find_one({
                    "$or": [
                        {"_id": task_id},
                        {
                            "uuid.strValue": task_uuid["strValue"],
                            "uuid.intValue": task_uuid["intValue"],
                        },
                    ]
                }, {"_id": 1, "projectId": 1, "orgId": 1, "assignedToUserId": 1})
                
                if not task:
                    logger.error(f"Task not found: {task_id}")
                    raise ValueError(f"Task not found: {task_id}")
                
                return task
            else:
                # Use bulk-created task if available, otherwise create new task
                if bulk_created_tasks:
                    # Find the task in bulk_created_tasks by matching row data
                    row_tuple = tuple(row)
                    for (_, stored_row), task_data in bulk_created_tasks.items():
                        if stored_row == row_tuple:
                            return task_data
                    logger.warning(f"Task not found in bulk created tasks for row, falling back to individual creation")
                
                # Fallback to individual task creation
                return create_new_task(row, auth_user, client)
                
    except Exception as e:
        logger.error(f"Task operation failed for task_id {task_id}: {e}")
        raise


@task(name="📝 Create Task Description Message", cache_policy=None)
def create_task_description_message(task_id: str, description: str, project_id: str, user_id: str) -> None:
    """Create a message for the task description asynchronously."""
    if not description or not description.strip():
        logger.debug(f"No description to create message for task {task_id}")
        return
    
    try:
        description_text = str(description).strip()
        message_payload = {
            "rawText": description_text,
            "text": f"<p>{description_text}</p>",
            "isMarkdown": False,
            "tags": [task_id],
            "associatedId": task_id,
            "projectId": project_id,
            "createdBy": user_id,
            "updatedBy": user_id,
        }
        
        send_message(payload=message_payload, app=ODETASK)
        logger.info(f"✅ Created description message for task {task_id}")
    except Exception as e:
        logger.error(f"Failed to create description message for task {task_id}: {e}")
        # Don't raise - we don't want message creation failures to block task creation


@task(name="🆕 Create New Task", cache_policy=None)
def create_new_task(row: List, auth_user: Dict, client) -> Dict:
    """Create a new task from CSV row data."""
    try:
        # Extract task data from row
        date = row[0]  # Date
        task_title = row[1]  # Task Title
        task_description = row[3]  # Task Description
        client_id = row[6]  # Client Internal ID
        project_id = row[8]  # Project Internal ID
        user_id = auth_user["_id"]
        
        # Create new task
        new_task_id = str(uuid.uuid4())
        task_payload = {
            "_id": new_task_id,
            "title": task_title,
            "projectId": project_id,
            "orgId": client_id,
            "updatedBy": user_id,
            "createdBy": user_id,
            "assignedToUserId": user_id,
            "activity": 4,
            "priority": 4,
            "dueDate": datetime.strptime(date, "%m/%d/%Y").isoformat(),
        }
        
        response = odeserver.post(endpoint="tasks", version=2, data=task_payload)
        if not response.get("ok"):
            logger.error(f"Task creation failed: {response.get('data')}")
            raise ValueError(f"Task creation failed: {response.get('data')}")
        
        created_task = response["data"]
        
        # Create description message asynchronously (fire and forget)
        if task_description and task_description.strip():
            create_task_description_message.submit(
                task_id=created_task["_id"],
                description=task_description,
                project_id=project_id,
                user_id=user_id
            )
        
        return created_task
        
    except Exception as e:
        logger.error(f"New task creation failed: {e}")
        raise


@task(name="🆕🆕 Create Tasks in Bulk", cache_policy=None)
def create_tasks_in_bulk(rows_to_create: List[Tuple[int, List]], auth_user: Dict) -> Dict:
    """Create multiple tasks in bulk using the mass-upload endpoint."""
    try:
        if not rows_to_create:
            logger.info("No tasks to create in bulk")
            return {}
        
        logger.info(f"🆕🆕 Creating {len(rows_to_create)} tasks in bulk")
        
        # Prepare task payloads and store descriptions for later
        task_payloads = []
        task_mapping = {}  # Maps (index, row) to task_id for later lookup
        task_descriptions = {}  # Maps task_id to (description, project_id) for message creation
        
        for index, row in rows_to_create:
            # Extract task data from row
            date = row[0]  # Date
            task_title = row[1]  # Task Title
            task_description = row[3]  # Task Description
            client_id = row[6]  # Client Internal ID
            project_id = row[8]  # Project Internal ID
            user_id = auth_user["_id"]
            
            # Create new task payload
            new_task_id = str(uuid.uuid4())
            task_payload = {
                "_id": new_task_id,
                "title": task_title,
                "projectId": project_id,
                "orgId": client_id,
                "updatedBy": user_id,
                "createdBy": user_id,
                "assignedToUserId": user_id,
                "activity": 4,
                "priority": 4,
                "dueDate": datetime.strptime(date, "%m/%d/%Y").isoformat(),
            }
            
            task_payloads.append(task_payload)
            task_mapping[(index, tuple(row))] = new_task_id
            if task_description and task_description.strip():
                task_descriptions[new_task_id] = (task_description, project_id)
        
        # Make bulk API call
        response = odeserver.post(endpoint="tasks/mass-upload", version=2, data=task_payloads)
        if not response.get("ok"):
            logger.error(f"Bulk task creation failed: {response.get('data')}")
            raise ValueError(f"Bulk task creation failed: {response.get('data')}")
        
        created_tasks = response.get("data", {}).get("tasks", [])
        logger.success(f"✅ Successfully created {len(created_tasks)} tasks in bulk")
        
        # Create description messages asynchronously (fire and forget)
        for task in created_tasks:
            task_id = task["_id"]
            description_data = task_descriptions.get(task_id)
            if description_data:
                description, project_id = description_data
                if description and description.strip():
                    create_task_description_message.submit(
                        task_id=task_id,
                        description=description,
                        project_id=project_id,
                        user_id=user_id
                    )
        
        # Create a mapping from task_id to task data for easy lookup
        task_lookup = {task["_id"]: task for task in created_tasks}
        
        # Return mapping of (index, row) -> task_data
        result_mapping = {}
        for (index, row), task_id in task_mapping.items():
            if task_id in task_lookup:
                result_mapping[(index, tuple(row))] = task_lookup[task_id]
            else:
                logger.error(f"Task {task_id} not found in created tasks")
        
        return result_mapping
        
    except Exception as e:
        logger.error(f"Bulk task creation failed: {e}")
        raise


@task(name="🏭 Process Batch", cache_policy=None)
def process_batch_task(
    batch_rows: List[Tuple[int, List]],
    have_task_key: int,
    auth_user: Dict,
    batch_num: int,
    bulk_created_tasks: Dict = None
) -> Dict:
    """Process a batch of rows concurrently."""
    logger.info(f"🏭 Processing batch #{batch_num} with {len(batch_rows)} rows")
    
    # Submit all row processing tasks
    row_futures = []
    for row_data in batch_rows:
        future = process_single_row.submit(row_data, have_task_key, auth_user, bulk_created_tasks)
        row_futures.append(future)
    
    # Wait for all to complete and collect successful results
    completed_futures, _ = wait(row_futures)
    
    successful_results = []
    failed_count = 0
    total_hours = 0

    for future in completed_futures:
        try:
            result = future.result()
            successful_results.append(result)
            total_hours += float(result.get("hours", 0))
        except Exception as e:
            failed_count += 1
            logger.error(f"Error in batch #{batch_num}: {e}")
            # Error already logged in process_single_row, just count failures
    
    batch_stats = {
        "successful": len(successful_results),
        "failed": failed_count,
        "time_trackers_created": len(successful_results),
        "total_hours": total_hours
    }
    
    logger.info(f"📊 Batch #{batch_num} completed: {batch_stats['successful']} success, {batch_stats['failed']} failed")
    return batch_stats


@task(name="generate_error_suggestion", cache_policy=None)
def generate_error_suggestion(log_file: str) -> str:
    """Generate a suggestion for the error based on the log file."""
    logger.info(f"📝 Generating error suggestion for {log_file}")
    with open(LOG_FILE, "r") as logf:
        log_content = logf.read()

    llm = load_llm(model_name="openai/gpt-oss-120b")
    prompt = f"""
    You are Yuko, the AI assistant. A user tried to import a time tracker CSV and received the following error log:

    {log_content}

    Based on this log, suggest a solution or next steps for the user to resolve the issue. Be concise and actionable.
    """

    llm_response = llm.invoke(prompt)
    llm_suggestion = llm_response.content

    return llm_suggestion

@task(name="🗂️ Build Project Client Cache", cache_policy=None)
def build_project_client_cache(df: pd.DataFrame, have_task_key: int) -> Dict:
    """Build a cache of project/client data to avoid repeated database queries."""
    if not have_task_key:
        return {}  # Not needed for new tasks

    try:
        with MongoDBClientManager() as client:
            Tasks = client["v2"]["tasks"]

            # Get unique task IDs from the CSV
            task_ids = df["Task Internal ID"].dropna().unique().tolist()

            # Filter out empty strings
            task_ids = [tid for tid in task_ids if tid and str(tid).strip()]

            if not task_ids:
                logger.warning("❌ No valid task IDs found")
                return {}

            logger.info(f"Found {len(task_ids)} unique task IDs: {task_ids}")

            # Convert string task IDs to UUID format for lookup
            task_lookup_conditions = []
            for task_id in task_ids:
                try:
                    task_uuid = get_uuid_from_str(str(task_id).strip())
                    task_lookup_conditions.append({
                        "uuid.strValue": task_uuid["strValue"],
                        "uuid.intValue": task_uuid["intValue"],
                    })
                except Exception as e:
                    logger.debug(f"Skipping invalid UUID {task_id}: {e}")

            if not task_lookup_conditions:
                logger.warning("❌ No valid UUIDs generated from task IDs")
                return {}

            # Fetch tasks with project and client info
            pipeline = [
                {"$match": {"$or": task_lookup_conditions}},
                {"$project": {
                    "uuid": 1,
                    "projectId": 1,
                    "orgId": 1,
                    "data.project.title": 1,
                    "data.org.name": 1
                }}
            ]

            tasks_with_info = list(Tasks.aggregate(pipeline))
            logger.info(f"Found {len(tasks_with_info)} matching tasks in database")

            # Build cache mapping task_id -> {project_info, client_info}
            cache = {}
            for task in tasks_with_info:
                task_data = task.get("data", {})
                task_uuid = task.get("uuid", {})
                task_uuid_str = f"{task_uuid.get('strValue', 'None')}-{task_uuid.get('intValue', 0000)}"
                cache[task_uuid_str] = {
                    "project_id": task.get("projectId"),
                    "project_title": task_data.get("project", {}).get("title", "Unknown Project"),
                    "client_id": str(task.get("orgId", "")),
                    "client_name": task_data.get("org", {}).get("name", "Unknown Client"),
                }

            logger.info(f"🗂️ Built project/client cache for {len(cache)} tasks")
            return cache

    except Exception as e:
        logger.error(f"❌ Failed to build project/client cache: {e}")
        return {}

def get_project_client_summary(df: pd.DataFrame) -> str:
    """Generate a summary of projects and clients processed."""
    if len(df) == 0:
        return "No data processed"

    # Get unique combinations
    unique_combinations = df[["Project Title", "Client Name"]].drop_duplicates()

    if len(unique_combinations) == 1:
        # Single project/client
        return f"Project: {unique_combinations.iloc[0]['Project Title']}\nClient: {unique_combinations.iloc[0]['Client Name']}"
    else:
        # Multiple projects/clients
        summary = f"Multiple Projects/Clients ({len(unique_combinations)} combinations):\n"
        for _, row in unique_combinations.iterrows():
            count = len(df[(df["Project Title"] == row["Project Title"]) & 
                          (df["Client Name"] == row["Client Name"])])
            summary += f"• {row['Project Title']} / {row['Client Name']} ({count} entries)\n"
        return summary.rstrip()

@task(name="📧 Send Error Email with LLM Suggestion", cache_policy=None)
def send_error_notification(
    auth_user: Dict,
    error_context: Dict,
    include_reporting_team: bool = True
) -> None:
    """
    Centralized error notification with LLM suggestions.

    Args:
        auth_user: User information
        error_context: Dict containing:
            - stage: str (e.g., "CSV fetch/read stage", "batch processing")
            - exception: Exception or str
            - project_client_info: str
            - successful_rows: int (default: 0)
            - failed_rows: int or str (default: "N/A") 
            - total_hours: float (default: 0)
            - original_csv_url: str (default: "N/A - Failed to fetch")
            - is_early_stage: bool (default: False)
        include_reporting_team: Whether to include reporting team in cc
    """
    try:
        auth_user_email = auth_user.get("emails", [{}])[0].get("address")
        timezone_name = auth_user.get('profile', {}).get('timezone', {}).get('timezoneName', 'UTC')

        # Determine recipients
        recipients = [auth_user_email]
        if include_reporting_team:
            recipients.extend(get_tt_reporting_emails(success=False))

        # Generate LLM suggestion
        try:
            llm_suggestion = generate_error_suggestion(LOG_FILE)
        except Exception as e:
            logger.warning(f"⚠️ Failed to generate LLM suggestion: {e}")
            stage = error_context.get("stage", "unknown stage")
            llm_suggestion = f"Unable to generate AI suggestion at this time. Error occurred during: {stage}"

        llm_suggestion_html = markdown.markdown(llm_suggestion)

        # Read error template
        with open("templates/time_tracker_error.txt", "r") as file:
            html_template = file.read()

        # Read log file content if it exists
        log_file_content = ""
        if os.path.exists(LOG_FILE):
            with open(LOG_FILE, "r") as log_file:
                log_file_content = log_file.read()

        # Build log preview with error context
        exception_str = str(error_context.get("exception", "Unknown error"))
        stage = error_context.get("stage", "Unknown stage")
        log_preview = escape(f"Error at {stage}\n\nException: {exception_str}\n\n{log_file_content}")

        # Parse project/client info for template
        project_client_info = error_context.get("project_client_info", "Error occurred before processing")

        # Extract project and client names from the combined info
        if "Project: " in project_client_info and "Client: " in project_client_info:
            # Parse format like "Project: MyProject\nClient: MyClient"
            lines = project_client_info.split('\n')
            project_name = next((line.replace('Project: ', '') for line in lines if line.startswith('Project: ')), "Unknown Project")
            client_name = next((line.replace('Client: ', '') for line in lines if line.startswith('Client: ')), "Unknown Client")
        else:
            # Fallback for early stage errors or other formats
            project_name = "Unknown Project"
            client_name = "Unknown Client"

        # Format email HTML
        html = html_template.format(
            project_name=project_name,
            client_name=client_name,
            successful_rows=error_context.get("successful_rows", 0),
            failed_rows=error_context.get("failed_rows", "N/A"),
            total_hours=round(error_context.get("total_hours", 0), 2),
            user_name=f"{auth_user.get('profile', {}).get('firstName', '')} {auth_user.get('profile', {}).get('lastName', '')}".strip(),
            timestamp=datetime.now(ZoneInfo(timezone_name)).strftime("%B %d, %Y %I:%M %p"),
            log_file_preview=log_preview,
            original_csv_url=error_context.get("original_csv_url", "N/A - Failed to fetch"),
            llm_suggestion=llm_suggestion_html,
            prefect_run=flow_run.get_flow_run_ui_url()
        )

        # Determine subject line
        is_early_stage = error_context.get("is_early_stage", False)
        subject_suffix = " (Early Stage)" if is_early_stage else ""

        # Send email
        send_emails(
            subject=f"[{CURRENT_ENV}] - Time Tracker Import Failed{subject_suffix}",
            recipients=recipients,
            html=html,
            attachment=LOG_FILE if os.path.exists(LOG_FILE) else None,
            filename=LOG_FILE if os.path.exists(LOG_FILE) else None,
            content_type="text/plain"
        )

        logger.info(f"📧 Error notification sent to {len(recipients)} recipients")

    except Exception as email_error:
        logger.error(f"Failed to send error notification: {email_error}")

@task(name="📥 Fetch and Load CSV", cache_policy=None)
def fetch_and_load_csv(time_tracker_public_id: str, auth_user: Dict) -> Tuple[pd.DataFrame, Dict]:
    """Fetch CSV from Cloudinary and load into DataFrame with error handling."""
    try:
        logger.info("📥 Fetching CSV from Cloudinary")
        cloudinary_file = fetch_file_from_cloudinary(public_id=time_tracker_public_id)

        create_link_artifact(
            link=cloudinary_file["secure_url"],
            link_text="Cloudinary Link to Original CSV",
            description="Original CSV uploaded by user"
        )

        logger.info("📥 Reading CSV file")
        df = pd.read_csv(cloudinary_file["secure_url"], sep=',')
        logger.info(f"📊 Loaded CSV with {len(df)} rows")

        return df, cloudinary_file

    except Exception as error:
        logger.error(f"Error reading CSV file {error}. It's possible we failed to process it if it contains special characters.")
        send_error_notification.submit(
            auth_user=auth_user,
            error_context={
                "stage": "CSV fetch/read stage",
                "exception": error,
                "project_client_info": "Early stage failure - no data processed",
                "is_early_stage": True
            },
            include_reporting_team=True
        ).result()
        raise RuntimeError(f"Time Tracker Import failed at CSV fetch/read stage: {str(error)}")


@task(name="🔧 Initialize and Prepare CSV", cache_policy=None)
def initialize_and_prepare_csv(df: pd.DataFrame, auth_user: Dict, client_id: str, project_id: str) -> pd.DataFrame:
    """Initialize CSV processor and insert metadata with error handling."""
    try:
        # Step 1: Initialize processor
        df = initialize_csv_processor(df)

        # Step 2: Insert metadata
        df = insert_metadata_task(df, auth_user, client_id, project_id)

        return df

    except Exception as error:
        # Determine which stage failed based on the error
        if "metadata" in str(error).lower():
            stage = "metadata insertion stage"
        else:
            stage = "CSV initialization stage"

        logger.error(f"Error in CSV preparation at {stage}: {error}")
        send_error_notification.submit(
            auth_user=auth_user,
            error_context={
                "stage": stage,
                "exception": error,
                "project_client_info": "Early stage failure - no data processed",
                "is_early_stage": True
            },
            include_reporting_team=True
        ).result()
        raise RuntimeError(f"Time Tracker Import failed at {stage}: {str(error)}")


@task(name="🤖 Validate and Enhance CSV", cache_policy=None)
def validate_and_enhance_csv(df: pd.DataFrame, time_tracker_public_id: str, have_task_key: int, auth_user: Dict, client_id: str, project_id: str, enable_ai_validation: int = 1) -> pd.DataFrame:
    """Validate CSV with AI and apply caching if needed with error handling."""
    try:
        # Step 1: AI validation and correction (only if enabled)
        if enable_ai_validation:
            logger.info("🤖 AI validation enabled - validating and correcting CSV")
            df = validate_and_correct_csv(df, time_tracker_public_id)
        else:
            logger.info("🤖 AI validation disabled - skipping AI correction")

        # Step 2: Build and apply cache if needed
        if have_task_key and not (client_id and project_id):
            project_client_cache = build_project_client_cache(df, have_task_key)
            df = update_metadata_from_cache(df, project_client_cache)

        return df

    except Exception as error:
        # Get some basic info about the DataFrame for error context
        try:
            project_client_summary = get_project_client_summary(df) if len(df) > 0 else "CSV validation failed"
        except:
            project_client_summary = "CSV validation failed before project identification"

        logger.error(f"Error in CSV validation/enhancement: {error}")
        send_error_notification.submit(
            auth_user=auth_user,
            error_context={
                "stage": "CSV validation and enhancement stage",
                "exception": error,
                "project_client_info": project_client_summary,
                "is_early_stage": True
            },
            include_reporting_team=True
        ).result()
        raise RuntimeError(f"Time Tracker Import failed at CSV validation stage: {str(error)}")

def set_flow_general_artifacts(
    auth_user: Dict,
    project_id: Optional[str] = None,
    client_id: Optional[str] = None
):
    project_client_info = {
        'client_id': client_id,
        'project_id': project_id,
    }
    create_table_artifact(
        key="project-client-info",
        table=[project_client_info],
        description= "# Project and client details"
    )

    user_data = {
        'id': auth_user.get("_id"),
        'name': f"{auth_user.get('profile', {}).get('firstName', '')} {auth_user.get('profile', {}).get('lastName', '')}",
        'email': auth_user.get("emails", [{}])[0].get("address"),
    }
    create_table_artifact(
        key="user-data",
        table=[user_data],
        description= "# User who triggered the workflow"
    )


@flow(name="time_trackers_import", timeout_seconds=180, retries = 0, log_file=LOG_FILE)
def time_trackers_import(
    time_tracker_public_id: str,
    have_task_key: int,
    auth_user: Dict,
    project_id: Optional[str] = None,
    client_id: Optional[str] = None,
    enable_ai_validation: int = 1,
) -> Dict:
    """
    🚀 Main flow for importing time trackers from CSV.

    This flow performs the following steps:
    1. Fetches the original CSV file from Cloudinary.
    2. Loads the CSV into a DataFrame and initializes it (fills NaNs, etc).
    3. Inserts project and client metadata into the DataFrame.
    4. Uses an AI model to validate and correct the CSV structure and content (fixes typos, normalizes values, corrects column order, etc) - optional via enable_ai_validation flag (1=enabled, 0=disabled).
    5. Creates all required tasks in bulk using the /tasks/mass-upload endpoint (when have_task_key=0).
    6. Processes the data in batches, creating time tracker entries and associated messages in the database.
    7. Uploads a log file of the import process to Cloudinary.
    8. Saves a processing log/stub to the database for auditing.
    9. Sends a success or error email to the user (and reporting list if failed), including a log file and AI-generated suggestions if there were errors.
    10. Cleans up local log files after processing.

    Args:
        time_tracker_public_id: Cloudinary public ID for the CSV file
        have_task_key: Flag indicating if tasks already exist (1) or need to be created (0)
        auth_user: User authentication information
        project_id: Optional project ID for metadata insertion
        client_id: Optional client ID for metadata insertion
        enable_ai_validation: Flag to enable/disable AI validation (1=enabled, 0=disabled, default: 1)

    Handles errors gracefully and provides detailed logging and notifications for both success and failure cases.
    """
    logger.info("🎬 Starting time_trackers_import flow")
    logger.info(f"📀 Environment: {CURRENT_ENV}")

    set_flow_general_artifacts(
        auth_user=auth_user,
        project_id=project_id,
        client_id=client_id
    )
    
    try:
        # Step 1: Fetch and load CSV
        df, cloudinary_file = fetch_and_load_csv.submit(time_tracker_public_id, auth_user).result()

        # Step 2: Initialize and prepare CSV  
        df = initialize_and_prepare_csv.submit(df, auth_user, client_id, project_id).result()

        # Step 3: Validate and enhance CSV
        df = validate_and_enhance_csv.submit(df, time_tracker_public_id, have_task_key, auth_user, client_id, project_id, enable_ai_validation).result()
        
        # Step 4: Create tasks in bulk if needed
        rows = list(enumerate(df.values.tolist()))
        bulk_created_tasks = {}
        
        if not have_task_key:
            # Collect all rows that need new tasks
            rows_to_create = []
            for index, row in rows:
                rows_to_create.append((index, row))
            
            if rows_to_create:
                try:
                    logger.info(f"🆕🆕 Creating {len(rows_to_create)} tasks in bulk before processing")
                    bulk_created_tasks = create_tasks_in_bulk.submit(rows_to_create, auth_user).result()
                    logger.success(f"✅ Bulk task creation completed: {len(bulk_created_tasks)} tasks created")
                except Exception as bulk_error:
                    logger.error(f"❌ Bulk task creation failed: {bulk_error}")
                    # Get some basic info about the DataFrame for error context
                    try:
                        project_client_summary = get_project_client_summary(df) if len(df) > 0 else "Bulk task creation failed"
                    except:
                        project_client_summary = "Bulk task creation failed before project identification"
                    
                    send_error_notification.submit(
                        auth_user=auth_user,
                        error_context={
                            "stage": "bulk task creation",
                            "exception": bulk_error,
                            "project_client_info": project_client_summary,
                            "is_early_stage": True
                        },
                        include_reporting_team=True
                    ).result()
                    raise RuntimeError(f"Time Tracker Import failed at bulk task creation: {str(bulk_error)}")
        
        # Step 5: Process in batches
        total_batches = (len(rows) + BATCH_SIZE - 1) // BATCH_SIZE
        logger.info(f"🏭 Processing {len(rows)} rows in {total_batches} batches")
        
        # Submit all batch processing tasks
        batch_futures = []
        for batch_num in range(total_batches):
            batch_start = batch_num * BATCH_SIZE
            batch_end = min((batch_num + 1) * BATCH_SIZE, len(rows))
            batch_rows = rows[batch_start:batch_end]
            
            future = process_batch_task.submit(
                batch_rows=batch_rows,
                have_task_key=have_task_key,
                auth_user=auth_user,
                batch_num=batch_num + 1,
                bulk_created_tasks=bulk_created_tasks
            )
            batch_futures.append(future)
        
        # Wait for all batches to complete
        completed_batches, _ = wait(batch_futures)
        
        # Aggregate results
        total_stats = {
            "successful": 0,
            "failed": 0,
            "timetrackerReportsCreated": 0,
            "totalHours": 0
        }
        
        for future in completed_batches:
            batch_result = future.result()
            total_stats["successful"] += batch_result["successful"]
            total_stats["failed"] += batch_result["failed"]
            total_stats["timetrackerReportsCreated"] += batch_result["time_trackers_created"]
            total_stats["totalHours"] += batch_result["total_hours"]
        
        # Step 6: Upload log file to Cloudinary
        public_id_without_folder_name = time_tracker_public_id.split("/")[-1]
        log_file_response = upload_file_to_cloudinary(
            file=LOG_FILE,
            unique_id=f"{public_id_without_folder_name}_log",
            public_id=f"{public_id_without_folder_name}_log",
            folder_name="time_tracker_reports",
        )
        logger.info(f"💾 Log file uploaded to Cloudinary: {log_file_response.get('secure_url')}")
        
        # Step 7: Save processing log
        save_stub.submit(
            collection_name="timeTrackerImports",
            source="csv",
            target="timetrackerReports",
            source_total=len(rows),
            target_total=total_stats["successful"],
            data={
                "stats": total_stats,
                "model": "openai/gpt-oss-120b",
                "logFile": log_file_response.get("secure_url"),
                "prefectRun": flow_run.get_flow_run_ui_url()
            },
            status="failed" if total_stats["failed"] > 0 else "success"
        ).result()

        # Step 8: Handle failures or success
        project_client_summary = get_project_client_summary(df)

        if total_stats["failed"] > 0:
            logger.warning(f"⚠️ Completed with {total_stats['failed']} failures")

            # Use centralized error notification for batch failures
            send_error_notification.submit(
                auth_user=auth_user,
                error_context={
                    "stage": "batch processing",
                    "exception": f"{total_stats['failed']} rows failed processing",
                    "project_client_info": project_client_summary,
                    "successful_rows": total_stats["successful"],
                    "failed_rows": total_stats["failed"],
                    "total_hours": total_stats["totalHours"],
                    "original_csv_url": cloudinary_file["secure_url"],
                    "is_early_stage": False
                },
                include_reporting_team=True
            ).result()

            raise RuntimeError(
                f"Time Tracker Import failed: {total_stats['failed']} rows failed, {total_stats['successful']} succeeded. "
                f"Check the error email and log file for details."
            )

        # Success case
        logger.success("🎉 All rows processed successfully!")

        with open("templates/time_tracker_success.txt", "r") as file:
            html_template = file.read()

        auth_user_email = auth_user.get("emails", [{}])[0].get("address")
        timezone_name = auth_user.get('profile', {}).get('timezone', {}).get('timezoneName', 'UTC')

        html = html_template.format(
            project_client_info=project_client_summary,
            successful_rows=total_stats["successful"],
            failed_rows=total_stats["failed"],
            total_hours=round(total_stats["totalHours"], 2),
            user_name=f"{auth_user.get('profile', {}).get('firstName', '')} {auth_user.get('profile', {}).get('lastName', '')}".strip(),
            timestamp=datetime.now(ZoneInfo(timezone_name)).strftime("%B %d, %Y %I:%M %p"),
            log_file_url=log_file_response.get("secure_url", "N/A")
        )

        recipients = [auth_user_email]
        recipients.extend(get_tt_reporting_emails(success=True))

        send_emails.submit(
            subject=f"[{CURRENT_ENV}] - Time Tracker Import Success",
            recipients=recipients,
            html=html,
        ).result()

        return {
            "status": "success",
            "message": f"Successfully processed all {total_stats['successful']} rows",
            "stats": total_stats
        }
        
    except Exception as e:
        logger.error(f"💥 Flow execution failed: {e}")
        raise


def local():
    time_trackers_import(
        time_tracker_public_id="alpha/time_tracker_reports/sxkzfzhjn2uesujgxj92",
        have_task_key=0,
        client_id="ded25a",
        project_id="16ce4e88-9b00-4fb0-8069-a1be2b2a1062",
        enable_ai_validation=1,
        auth_user={
            "_id": "9a2de53c-9199-4c6b-88bd-80e978b3c6e9",
            "profile": {
                "firstName": "Danny",
                "lastName": "Nguyen",
                "timezone": {'timezoneName': 'America/Chicago', 'offset': 300, 'gmtFormat': 'CDT'}  # Central time
            },
            "emails": [{"address": "user@example.com"}]
        }
    )

# prod/time_tracker_reports/kxa49qiem4lt8xszk5w3

if __name__ == "__main__":
    local()
