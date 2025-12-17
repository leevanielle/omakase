import os
from datetime import datetime, timedelta, timezone
from collections import defaultdict
# from typing import List

# import pandas as pd
from loguru import logger
from utils.flow_utils import flow
from prefect import task

from tasks.email_client import send_emails
from tasks.manage_envs import get_omakase_env
from tasks.mongodb_client import MongoDBClientManager, save_stub
from tasks.reporters import get_reporting_emails


@task(name="get_task_metrics", cache_policy=None)
def get_task_metrics():
    logger.info("📦 Fetching and aggregating task data from MongoDB...")

    with MongoDBClientManager() as client:
        tasks_col = client["v2"]["tasks"]

        pipeline = [
            {"$match": {
                "priority": {"$in": [1, 2, 4, 5]},
                "activity": {"$in": [1, 2, 3, 4]},
                "data.org.name": {"$exists": True, "$ne": None, "$ne": ""},
                "data.project.title": {"$exists": True, "$ne": None, "$ne": ""},
                "data.org.isActive": True,
                "data.project.isActive": True,
                # "data.project.isQA": False # Need to update the task migration before we can turn this on again. 
            }},
            {"$addFields": {
                "status": {
                    "$switch": {
                        "branches": [
                            {"case": {"$eq": ["$activity", 1]}, "then": "Backlog"},
                            {"case": {"$eq": ["$activity", 2]}, "then": "Todo"},
                            {"case": {"$eq": ["$activity", 3]}, "then": "Ongoing"},
                            {"case": {"$eq": ["$activity", 4]}, "then": "Closed"},
                        ],
                        "default": "unknown"
                    }
                },
                "priorityLabel": {
                    "$switch": {
                        "branches": [
                            {"case": {"$eq": ["$priority", 1]}, "then": "Critical"},
                            {"case": {"$eq": ["$priority", 2]}, "then": "High"},
                            {"case": {"$eq": ["$priority", 4]}, "then": "Medium"},
                            {"case": {"$eq": ["$priority", 5]}, "then": "Low"},
                        ],
                        "default": "unknown"
                    }
                }
            }},
            {"$group": {
                "_id": {
                    "orgName": "$data.org.name",
                    "projectTitle": "$data.project.title",
                    "status": "$status"
                },
                "count": {"$sum": 1}
            }}
        ]

        results = list(tasks_col.aggregate(pipeline))
        logger.success(f"📊 Aggregation complete with {len(results)} grouped rows")
        return results


def send_metrics_email(results, REPORTING_EMAILS, CURRENT_ENV):
    logger.info("📧 Formatting task summary for email...")

    end_date = datetime.now(timezone.utc)
    start_date = end_date - timedelta(hours=24)

    # Transform into nested org -> project -> status structure
    orgs = defaultdict(lambda: defaultdict(list))
    for row in results:
        _id = row["_id"]
        org = _id.get("orgName", "")
        project = _id.get("projectTitle", "")
        status = _id.get("status", "")
        count = row.get("count", 0)
        orgs[org][project].append((status, count))

    table_rows = ""
    for org, projects in sorted(orgs.items()):
        table_rows += f"""
        <tr style=\"background-color: #f9fafb;\">
            <td colspan=\"4\" style=\"padding: 10px; font-weight: bold; border: 1px solid #ccc;\">🏢 {org}</td>
        </tr>"""
        for project, statuses in sorted(projects.items()):
            table_rows += f"""
            <tr style=\"background-color: #ffffff;\">
                <td style=\"padding: 8px; border: 1px solid #ddd;\"></td>
                <td colspan=\"3\" style=\"padding: 8px; border: 1px solid #ddd; font-weight: bold;\">📁 {project}</td>
            </tr>"""
            for status, count in sorted(statuses, key=lambda x: x[0]):
                table_rows += f"""
                <tr>
                    <td></td>
                    <td></td>
                    <td style=\"padding: 8px; border: 1px solid #ddd;\">{status}</td>
                    <td style=\"padding: 8px; border: 1px solid #ddd;\">{count}</td>
                </tr>"""

    EMAIL_TEMPLATE = f"""
    <div style=\"font-family: 'Segoe UI', Roboto, sans-serif; color: #333; padding: 20px;\">
        <h2 style=\"font-size: 22px;\">👻 Hey Team,</h2>
        <p style=\"font-size: 16px;\">
        Just dropping in with your <strong>Task Metrics</strong>! 🌅📊<br>
        Here's the latest summary from:
        </p>
        <p style=\"font-size: 18px; margin: 10px 0; background-color: #f3f4f6; padding: 10px; border-radius: 8px;\">
        🗓️ <strong>{start_date.strftime("%B %d, %Y %H:%M")}</strong> to <strong>{end_date.strftime("%B %d, %Y %H:%M")}</strong>
        </p>
        <table style=\"border-collapse: collapse; width: 100%; margin-top: 20px;\">
            <thead>
                <tr>
                    <th style=\"padding: 8px; border: 1px solid #ddd; background-color: #f9fafb;\">Client</th>
                    <th style=\"padding: 8px; border: 1px solid #ddd; background-color: #f9fafb;\">Project</th>
                    <th style=\"padding: 8px; border: 1px solid #ddd; background-color: #f9fafb;\">Status</th>
                    <th style=\"padding: 8px; border: 1px solid #ddd; background-color: #f9fafb;\">Count</th>
                </tr>
            </thead>
            <tbody>
                {table_rows}
            </tbody>
        </table>
        <p style=\"font-size: 14px; color: #666; margin-top: 30px;\">
        🚀 Keep shining,<br>
        Powered by <strong>Omakase</strong> 🌸 
        </p>
    </div>
    """

    try:
        send_future = send_emails.submit(
            subject=f"[{CURRENT_ENV}] - Task Metrics Summary",
            recipients=REPORTING_EMAILS,
            html=EMAIL_TEMPLATE
        )
        send_future.result()
    except Exception as e:
        logger.error(e)
        raise
    logger.success("📬 Email with metrics sent to stakeholders.")


@flow(name="odetask_metrics")
def odetask_metrics():
    logger.info("🚀 Starting odetask_metrics flow...")

    REPORTING_EMAILS = get_reporting_emails()
    CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')

    logger.info(f"#odetask_metrics Sending reports to {REPORTING_EMAILS} on {CURRENT_ENV}")

    if CURRENT_ENV is None:
        logger.error(f"Failed to retrieved `CURRENT_ENV={CURRENT_ENV}` from inside of #generate_odetask_metrics.")
        return       

    results_future = get_task_metrics.submit()
    results = results_future.result() 

    logger.info("Storing summarized task metrics in stubs collection...")
    futue_stub = save_stub.submit(
        collection_name="tasksMetrics",
        source="v2/tasks",
        target="email",
        source_total=len(results),
        target_total=len(results),
        data=results
    )
    futue_stub.result()

    send_metrics_email(results, REPORTING_EMAILS, CURRENT_ENV)
    logger.success("🏁 generate_odetask_metrics flow completed.")

def local():
    odetask_metrics()

if __name__ == '__main__':
    local()