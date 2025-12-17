from html import escape
from datetime import datetime, timedelta
from typing import Dict, List, Optional
from loguru import logger
from prefect import task
from prefect.runtime import flow_run
from tasks.cloudinary_client import upload_file_to_cloudinary
from tasks.reporters import get_reporting_emails
from utils.enable_loguru import generate_log_file_path
from utils.flow_utils import flow
from tasks.mongodb_client import MongoDBClientManager, save_stub
from tasks.email_client import send_emails
from tasks.manage_envs import get_omakase_env
from tasks.utils import get_time_total_delta, get_full_name


LOG_FILE = generate_log_file_path("time_tracker_export")


def get_time_tracker_report_pipeline(
    selector, order_by, sort_by, page_size, fetch_limit, use_convert=True
):
    pipeline = []
    if use_convert:
        pipeline = [
            {
                "$addFields": {
                    "createdAt": {
                        "$convert": {
                            "input": "$createdAt",
                            "to": "date",
                        }
                    },
                }
            }
        ]
    pipeline.extend(
        [
            {"$match": selector},
            {"$sort": {f"{sort_by}": order_by}},
            {"$skip": page_size},
            {"$limit": fetch_limit},
        ]
    )
    return pipeline


# Constants
CURRENT_ENV = get_omakase_env("CURRENT_ENV", "alpha")


@task(name="📊 Get Time Tracker Data", cache_policy=None)
def get_time_tracker_data(
    org_id: str,
    project_ids: Optional[List[str]] = None,
    start_date: Optional[datetime] = None,
    end_date: Optional[datetime] = None,
    tracked_by: Optional[List[str]] = None,
) -> List[Dict]:
    """Fetch time tracker data from MongoDB using the proper pipeline."""
    logger.info("📊 Fetching time tracker data from MongoDB...")

    try:
        with MongoDBClientManager() as client:
            TimetrackerReports = client["v1"]["timetrackerReports"]

            # Build selector criteria (matching the proper implementation)
            selector = {}

            if org_id:
                selector["orgId"] = org_id

            if project_ids:
                selector["project._id"] = {"$in": project_ids}

            if start_date and end_date:
                selector["createdAt"] = {"$gte": start_date, "$lte": end_date}

            if tracked_by:
                selector["timeTracker.trackedBy"] = {"$in": tracked_by}

            logger.info(f"📊 Using selector: {selector}")

            # Use the proper pipeline
            pipeline = get_time_tracker_report_pipeline(
                selector=selector,
                order_by=-1,  # Descending order
                sort_by="createdAt",
                page_size=0,  # No skip
                fetch_limit=10000,  # Large limit to get all records
                use_convert=True,
            )

            results = list(TimetrackerReports.aggregate(pipeline))

            # Process results similar to the proper implementation
            processed_results = []
            project_names = []
            for result in results:
                try:
                    # Skip records that are missing essential fields
                    if not result.get("timeTracker") and not result.get("member") and not result.get("createdAt"):
                        logger.warning(f"⚠️ Skipping record missing essential fields: {result.get('_id')}")
                        continue

                    created_at = result.get("createdAt")

                    # Calculate accumulative time
                    times = result.get("timeTracker", {}).get("times", [])
                    accumulative_seconds = (
                        sum(get_time_total_delta([time_entry]) for time_entry in times)
                        if times
                        else 0
                    )

                    time_converted = str(timedelta(seconds=int(accumulative_seconds)))
                    if "days" in time_converted:
                        time_without_days_attached = time_converted.split(",")[1].strip()
                    else:
                        time_without_days_attached = time_converted

                    # Build the processed result matching TimeTrackerCSVBase structure
                    processed_result = {
                        "member": result.get("member", {}),
                        "project": result.get("project", {}),
                        "task": result.get("task", {}),
                        "timeTracker": {
                            **result.get("timeTracker", {}),
                            "createdAt": created_at,
                            "accumulative": time_without_days_attached,
                            "times": times,
                        },
                    }
                    processed_results.append(processed_result)

                    project_names.append(result.get("project", {}).get("title", ""))
                except Exception as e:
                    logger.warning(f"⚠️ Skipping malformed record: {e}")
                    continue

            logger.success(f"📊 Fetched {len(processed_results)} time tracker records")
            return {
                "data": processed_results,
                "project_names": project_names
            }
        
    except Exception as e:
        logger.error(f"❌ Failed to fetch time tracker data: {e}")
        raise


@task(name="📝 Generate CSV Content", cache_policy=None)
def generate_csv_content(time_tracker_data: List[Dict], client_name: str) -> str:
    """Generate CSV content from time tracker data."""
    logger.info("📝 Generating CSV content from time tracker data...")

    try:
        # CSV headers
        csv_lines = ["Name,Client,Project,Task,Notes,Date,Worked Time,Time"]

        for time_tracker in time_tracker_data:
            # Extract name
            member_profile = time_tracker.get("member", {}).get("profile", {})
            full_name = get_full_name(member_profile) if member_profile else ""

            # Extract project - now properly from the result structure
            project_title = ""
            if "project" in time_tracker and time_tracker["project"]:
                project_title = time_tracker["project"].get("title", "")

            # Extract task - now properly from the result structure
            task_title = ""
            if "task" in time_tracker and time_tracker["task"]:
                task_title = time_tracker["task"].get("title", "")

            # Extract message/notes
            notes = time_tracker.get("timeTracker", {}).get("notes", "")

            # Extract date
            created_at = time_tracker.get("timeTracker", {}).get("createdAt")
            date_str = ""
            if created_at:
                if isinstance(created_at, str):
                    # Extract just the date part (YYYY-MM-DD) from string
                    date_str = created_at.split("T")[0].split(" ")[0]
                else:
                    date_str = created_at.strftime("%Y-%m-%d")

            # Extract time data
            accumulative = time_tracker.get("timeTracker", {}).get("accumulative", "")
            if isinstance(accumulative, str):
                accumulative = accumulative.split(".")[0]

            # Calculate hours
            times = time_tracker.get("timeTracker", {}).get("times", [])
            hours = 0
            if times:
                total_seconds = get_time_total_delta(times)
                hours = round(total_seconds / 3600, 3)

            # Escape CSV values (handle commas and quotes)
            def escape_csv_value(value):
                if value is None:
                    return ""
                value = str(value)
                if "," in value or '"' in value or "\n" in value:
                    value = '"' + value.replace('"', '""') + '"'
                return value

            # Build CSV row
            csv_row = ",".join(
                [
                    escape_csv_value(full_name),
                    escape_csv_value(client_name),
                    escape_csv_value(project_title),  # Now using proper project title
                    escape_csv_value(task_title),  # Now using proper task title
                    escape_csv_value(notes),
                    escape_csv_value(date_str),
                    escape_csv_value(accumulative),
                    escape_csv_value(hours),
                ]
            )

            csv_lines.append(csv_row)

        csv_content = "\n".join(csv_lines)
        logger.success(f"✅ Generated CSV content with {len(csv_lines) - 1} data rows")
        return csv_content

    except Exception as e:
        logger.error(f"❌ Failed to generate CSV content: {e}")
        raise


@flow(name="time_trackers_export", log_file=LOG_FILE)
def time_trackers_export(
    org_id: str,
    project_ids: Optional[List[str]] = None,
    start_date: Optional[datetime] = None,
    end_date: Optional[datetime] = None,
    tracked_by: Optional[List[str]] = None,
    auth_user: Optional[Dict] = None,
) -> Dict:
    """
    🚀 Main flow for exporting time tracker reports.

    This flow:
    1. Fetches time tracker data from MongoDB
    2. Generates CSV content  
    3. Sends success email with CSV attachment or error email on failure
    """
    logger.info("🚀 Starting time_trackers_export flow...")
    logger.info(f"📀 Environment: {CURRENT_ENV}")
    
    # Get current user's email
    if auth_user and "emails" in auth_user:
        user_email = auth_user["emails"][0]["address"]

    # Get org name
    with MongoDBClientManager() as client:
        Orgs = client["v1"]["orgs"]
        org_name = Orgs.find_one({"_id": org_id}, {"name": 1}).get("name", "Unknown")
    
    # Initialize project_names for error handling
    project_names = []

    try:
        # Step 1: Get time tracker data
        time_tracker_data_future = get_time_tracker_data.submit(
            org_id=org_id,
            project_ids=project_ids,
            start_date=start_date,
            end_date=end_date,
            tracked_by=tracked_by,
        )
        time_tracker_data_results = time_tracker_data_future.result()
        time_tracker_data = time_tracker_data_results.get("data", [])
        project_names = time_tracker_data_results.get("project_names", [])

        if not time_tracker_data:
            logger.warning("⚠️ No time tracker data found for the given criteria")
            return {
                "status": "success",
                "message": "No data found for the specified criteria",
                "total_records": 0,
            }

        # Step 2: Generate CSV content
        csv_content_future = generate_csv_content.submit(
            time_tracker_data=time_tracker_data,
            client_name=org_name
        )
        csv_content = csv_content_future.result()

        # Step 3: Send success email with CSV attachment
        with open("templates/time_tracker_export_success.txt", "r") as f:
            success_template = f.read()

        html_content = success_template.format(
            org_name=org_name,
            project_name=", ".join(set(project_names)) if project_names else "All Projects", # Use all project names
            record_count=len(time_tracker_data),
            timestamp=datetime.now().strftime("%B %d, %Y %I:%M %p")
        )

        send_emails.submit(
            subject=f"[{CURRENT_ENV}] - Time Tracker Report for {org_name} ({len(time_tracker_data)} records)",
            recipients=[user_email],
            html=html_content,
            attachment=csv_content.encode("utf-8"),
            filename="Time-Tracker-Report.csv",
            content_type="text/csv",
        ).result()

        logger.success(
            f"🎉 Successfully exported {len(time_tracker_data)} time tracker records"
        )

        # Step 4: Upload log file to Cloudinary
        log_file_response = upload_file_to_cloudinary(
            file=LOG_FILE,
            unique_id=LOG_FILE.split(".")[0],
            public_id=LOG_FILE.split(".")[0],
            folder_name="time_tracker_exports",
        )
        logger.info(f"💾 Log file uploaded to Cloudinary: {log_file_response.get('secure_url')}")

        # Step 5: Save stub to MongoDB
        stub_future = save_stub.submit(
            collection_name="timetrackerExports",
            source="v1/timetrackerReports",
            target="csv",
            source_total=len(time_tracker_data),
            target_total=len(time_tracker_data),
            data={
                "logFile": log_file_response.get("secure_url"),
                "prefectRun": flow_run.get_flow_run_ui_url()
            }
        )
        stub_future.result()

        return {
            "status": "success",
            "message": f"Successfully exported {len(time_tracker_data)} time tracker records",
            "total_records": len(time_tracker_data),
        }

    except Exception as e:
        logger.error(f"💥 Flow execution failed: {e}")
        
        # Send error email to all reporting emails + current user
        REPORTING_EMAILS = get_reporting_emails.submit().result()
        REPORTING_EMAILS.append(user_email)

        try:
            with open("templates/time_tracker_export_error.txt", "r") as f:
                error_template = f.read()

            with open(LOG_FILE, "r") as log_file:
                log_file_content = log_file.read()

            html_content = error_template.format(
                org_name=org_name,
                project_name=", ".join(set(project_names)) if project_names else "All Projects", # Use all project names
                log_preview=escape(log_file_content),
                prefect_flow_run_url=flow_run.get_flow_run_ui_url(),
                timestamp=datetime.now().strftime("%B %d, %Y %I:%M %p")
            )

            send_emails.submit(
                subject=f"[{CURRENT_ENV}] - Time Tracker Export Failed for {org_name}",
                recipients=REPORTING_EMAILS,
                html=html_content,
            ).result()

        except Exception as email_error:
            logger.error(f"❌ Failed to send error email: {email_error}")
        
        # Save error stub to MongoDB
        try:
            # Try to upload log file if it exists
            log_file_response = upload_file_to_cloudinary(
                file=LOG_FILE,
                unique_id=LOG_FILE.split(".")[0],
                public_id=LOG_FILE.split(".")[0],
                folder_name="time_tracker_exports",
            )
            log_file_url = log_file_response.get("secure_url")
        except Exception:
            log_file_url = None
            
        stub_future = save_stub.submit(
            collection_name="timetrackerExports",
            source="v1/timetrackerReports",
            target="csv",
            source_total=0,
            target_total=0,
            data={
                "logFile": log_file_url,
                "prefectRun": flow_run.get_flow_run_ui_url()
            },
            status="error"
        )
        stub_future.result()

        raise


def local():
    """Local testing function with this month's data."""

    # Calculate this month's date range
    today = datetime.now()
    first_day_this_month = today.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    last_day_this_month = first_day_this_month + timedelta(days=31) - timedelta(seconds=1)

    logger.info(
        f"📅 Querying data from {first_day_this_month.strftime('%Y-%m-%d')} to {last_day_this_month.strftime('%Y-%m-%d')}"
    )

    orgs = {
        # "215822":               "Buspatrol",
        # "tFjiuAqyifJSGGy8F":    "JVCKenwood",
        # "i9NK4FqPv2zrEiLYx":    "Kraus Inc",
        # "a51ba6":               "Tarana Wireless",
        # "d1af2b":               "TrekTravel",
        # "d612d2":               "PBUCC, Inc."
        # "N8ztAzj3MHxSCAuTo":    "Example Org",
        "9e3989": "JAARS, INC",
    }

    project_ids = {
        # "N8ztAzj3MHxSCAuTo": ["Sy4HuDecQepMvrrMk", "f48f39"], # Front-end Eng, Data Sci,
        "9e3989": ["e3f65a98-b884-4b88-8082-7f568c824c7b"] # Administrative Support
    }
    for org_id, _ in orgs.items():
        time_trackers_export(
            org_id=org_id,
            project_ids=project_ids.get(org_id, None),
            start_date=first_day_this_month,
            end_date=last_day_this_month,
            auth_user={
                "emails": [
                    {
                        "address": "user@example.com"
                    }
                ]
            }
        )



if __name__ == "__main__":
    local()

