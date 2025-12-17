from loguru import logger # `logger` is preferred over native Python's `print`
from prefect import task
from prefect.runtime import flow_run
from utils.flow_utils import flow
from tasks.manage_envs import get_omakase_env
from tasks.email_client import send_emails
from tasks.mongodb_client import MongoDBClientManager, save_stub
from datetime import datetime
from typing import List, Optional, Union
import uuid
import pandas as pd


CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')

# Mock data for default_theme - this should be replaced with actual theme data
default_theme = [
    {
        "_id": "main",
        "name": "Main theme",
        "odetask": {
            "priorities": {
                "1": {"value": 1, "color": "#D70003", "name": "Critical"},
                "2": {"value": 2, "color": "#FF7D7B", "name": "High"},
                "4": {"value": 4, "color": "#F7CA2A", "name": "Medium"},
                "5": {"value": 5, "color": "#15AC2D", "name": "Low"},
            },
            "activities": {
                "1": {"value": 1, "color": "#7C4EFF", "name": "Backlog"},
                "2": {"value": 2, "color": "#E54367", "name": "To do"},
                "3": {"value": 3, "color": "#22A69A", "name": "In progress"},
                "4": {"value": 4, "color": "#67738B", "name": "Done"},
            },
        },
    }
]

def get_user(user: dict) -> str:
    """Get user name by ID - simplified version"""
    if not user:
        return ""
    # This should be replaced with actual user lookup
    user_profile = user.get("profile", {})
    return f"{user_profile.get('firstName', '')} {user_profile.get('lastName', '')}".strip()


def safe_format_date(input: Union[datetime, None], format: str):
    if input is None:
        return ""

    try:
        formatted = datetime.strftime(input, format)
    except Exception:
        formatted = ""

    return formatted


def get_time(seconds: float):
    hours, remainder = divmod(seconds, 3600)
    minutes, seconds = divmod(remainder, 60)

    return "{:01}h {:01}m".format(int(hours), int(minutes))


@task(name="format_export_csv", cache_policy=None)
def format_export_csv(tasks: List[dict], fields: List[str]):
    csv_values: List[List[str]] = []
    for task in tasks:
        row = []
        for field in fields:
            if field == "Status":
                row.append(
                    default_theme[0]["odetask"]["activities"][str(task["activity"])][
                        "name"
                    ]
                )
            if field == "Title":
                row.append(task["title"])
            if field == "Task key":
                row.append(f"{task['uuid']['strValue']}-{task['uuid']['intValue']}")
            if field == "Tags":
                row.append(
                    f"{', '.join(list(map(lambda tag: tag[1:], task['hashtags'] if 'hashtags' in task else [])))}"
                )
            if field == "Subtask":
                row.append(
                    task["data"]["subTaskStats"]["finished"]
                    + task["data"]["subTaskStats"]["ongoing"]
                )
            if field == "Priority":
                row.append(
                    default_theme[0]["odetask"]["priorities"][str(task["priority"])][
                        "name"
                    ]
                )
            if field == "Comments":
                row.append(str(task.get("data", {}).get("commentsCount", 0)))
            if field == "Assigned to":
                row.append(
                    get_user(task.get("data", None).get("assignedToUserId", None))
                )
            if field == "Assigned by":
                row.append(get_user(task.get("data", None).get("assignedBy", None)))
            if field == "Requested by":
                row.append(get_user(task.get("data", None).get("requestedBy", None)))
            if field == "Due Date":
                row.append(safe_format_date(task["dueDate"], "%m/%d/%Y"))
            if field == "Created":
                row.append(safe_format_date(task["createdAt"], "%m/%d/%Y"))
            if field == "Time":
                row.append(
                    f"{get_time(task['currentTime'])}/{get_time(task['estimatedTime'])}"
                )
        csv_values.append(row)

    return csv_values


@task(name="fetch_tasks", cache_policy=None)
def fetch_tasks(commons: dict, extra_pipelines: List[dict]=[]) -> List[dict]:
    """Fetch the tasks from the database."""

    selector = commons["selector"]
    sort_by = commons["sort_by"]
    order_by = 1 if commons["order_by"] == "asc" else -1
    page_size = commons["page_size"]
    limit = 501

    sort_stage = {"$sort": {}}
    if sort_by == "uuid":
        sort_stage["$sort"]["uuid.strValue"] = order_by
        sort_stage["$sort"]["uuid.intValue"] = order_by
    elif sort_by == "assignedToUserId":
        sort_stage["$sort"]["data.assignedToUserId.profile.firstName"] = order_by
    else:
        sort_stage["$sort"][sort_by] = order_by

    FETCH_TASKS_PIPELINE = [
        {"$match": selector},
        sort_stage,
        {
            "$addFields": {
                "createdAt": {"$convert": {"input": "$createdAt", "to": "date"}},
                "updatedAt": {"$convert": {"input": "$updatedAt", "to": "date"}},
                "dueDate": {"$convert": {"input": "$dueDate", "to": "date"}},
                "priority": {"$toInt": "$priority"},
                "activity": {"$toInt": "$activity"},
            }
        },
        { # comment count
            "$addFields": {
                "data.commentsCount": {"$size": {"$ifNull": ["$data.messages", []]}}
            }
        },
        {"$skip": page_size},
        {"$limit": limit},
    ]

    FETCH_TASKS_PIPELINE = extra_pipelines + FETCH_TASKS_PIPELINE
    
    with MongoDBClientManager() as client:
        Tasks = client["v2"]["tasks"]
        results = list(Tasks.aggregate(FETCH_TASKS_PIPELINE))

    return results


@flow(name="tasks_export")
def tasks_export(
    commons: dict,
    fields: List[str],
    extra_pipelines: List[dict] = []
):
    logger.info(f"🎬 Starting tasks_export flow on {CURRENT_ENV}...")
    user = commons["user"]

    # Step 1: Fetch the tasks
    tasks = fetch_tasks.submit(commons, extra_pipelines).result()

    # Step 2: Format the exported data.
    csv_values: List[List[str]] = format_export_csv(tasks, fields)

    # Step 3: Convert the formatted data to a DataFrame.
    df = pd.DataFrame(csv_values, columns=tuple(fields))
    # Log the number of rows in the DataFrame
    logger.info(f"📊 Generated export with {len(df)} tasks")

    # Step 4: Convert the DataFrame to a CSV file.
    csv_content = df.to_csv(index=False)
    attachment = csv_content.encode("utf-8")
    filename = f"TaskExport_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}.csv"
    
    # Step 5: Prepare email template and recipients
    user_first_name = user.get("profile", {}).get("firstName", "")
    html_template = f"""
        <div style="font-family: Arial, sans-serif; max-width: 600px; margin: 0 auto; padding: 20px;">
            <p style="color: #34495e; line-height: 1.6;">
                Hello {user_first_name},<br><br>
                Your requested task list export is attached to this email as a CSV file. You can open it with any spreadsheet application like Microsoft Excel, Google Sheets, or Numbers.
            </p>
            <p style="color: #34495e; line-height: 1.6;">
                The CSV file contains all the task details you selected in your export preferences.
            </p>
            <p style="color: #7f8c8d; font-size: 0.9em; margin-top: 30px;">
                If you have any questions or need assistance, please don't hesitate to contact support.
            </p>
        </div>
    """

    user_email = user["emails"][0]["address"]
    logger.info(f"Sending task export email to {user_email}")

    # Step 5: Send email
    send_emails.submit(
        subject=f"Your OdeTasks Export",
        html=html_template,
        recipients=[user_email],
        attachment=attachment,
        filename=filename,
        content_type="text/csv"
    ).result()

    logger.success(f"Task export email sent successfully to {user_email} ✅")

    # Step 6: Save stub to mongodb
    save_stub.submit(
        collection_name="tasksExports",
        source="csv",
        target="email",
        source_total=len(tasks),
        target_total=len(tasks),
        data={
            "email": user_email,
            "prefectRun": flow_run.get_flow_run_ui_url()
        }
    ).result()
    return True


def local():
    tasks_export(
        commons={
            "selector": {"projectId": "b5f39346-de53-4860-b3cb-e17104517c5d", "orgId": "2fa592"},
            "sort_by": "createdAt",
            "order_by": "desc",
            "page_size": 0,
            "limit": 501,
            "user": {
                "emails": [
                    {
                        "address": "user@example.com"
                    }
                ]
            }
        },
        extra_pipelines=[
            {
                "$lookup": {
                    "from": "tasks",
                    "localField": "_id",
                    "foreignField": "subTaskId",
                    "as": "subTasks",
                }
            },
            {
                "$addFields": {
                    "data.subTaskStats.finished": {
                        "$size": {
                            "$filter": {
                                "input": "$subTasks",
                                "as": "subTask",
                                "cond": {"$eq": ["$$subTask.activity", 4]},
                            }
                        }
                    },
                    "data.subTaskStats.ongoing": {
                        "$size": {
                            "$filter": {
                                "input": "$subTasks",
                                "as": "subTask",
                                "cond": {"$ne": ["$$subTask.activity", 4]},
                            }
                        }
                    },
                }
            },
        ],
        fields=['Status', 'Title', 'Task key', 'Tags', 'Subtask', 'Priority', 'Comments', 'Assigned to', 'Due Date'],
    )

if __name__ == "__main__":
    local()
