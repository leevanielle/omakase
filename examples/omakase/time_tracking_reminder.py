from loguru import logger
import time
from prefect import task
from utils.flow_utils import flow
from tasks.manage_envs import get_omakase_env
from datetime import datetime, timedelta, timezone
from tasks.mongodb_client import MongoDBClientManager, save_stub
from tasks.email_client import send_emails
from typing import List, Dict, Optional

CURRENT_ENV = get_omakase_env("CURRENT_ENV", "alpha")


def build_time_tracking_reminder_pipeline(three_months_ago: datetime) -> List[Dict]:
    """
    Build aggregation pipeline to find eligible users for time tracking reminders.

    Eligibility criteria:
    - Assigned to active projects
    - Not staff or QA
    - Has tracked time in the last 3 months

    Returns list of users with their assigned projects.
    """
    return [
        # Step 1: Get active projects with assigned users
        {
            "$match": {
                "isActive": True,
                "assignedToUserId": {"$exists": True, "$ne": []},
            }
        },
        # Step 2: Unwind to get individual user-project pairs
        {"$unwind": "$assignedToUserId"},
        # Step 3: Lookup user's role
        {
            "$lookup": {
                "from": "roles",
                "localField": "assignedToUserId",
                "foreignField": "userId",
                "as": "role",
            }
        },
        {"$unwind": "$role"},
        # Step 4: Filter out staff and QA users
        {"$match": {"role.isStaff": {"$ne": True}, "role.isQA": {"$ne": True}}},
        # Step 5: Check if user tracked time in last 3 months
        {
            "$lookup": {
                "from": "timetrackerReports",
                "let": {"userId": "$assignedToUserId"},
                "pipeline": [
                    {
                        "$match": {
                            "$expr": {"$eq": ["$member._id", "$$userId"]},
                            "createdAt": {"$gte": three_months_ago},
                        }
                    },
                    {"$limit": 1},
                ],
                "as": "hasTrackedRecently",
            }
        },
        # Step 6: Only keep users who have tracked time
        {"$match": {"hasTrackedRecently": {"$ne": []}}},
        # Step 7: Lookup organization/client name
        {
            "$lookup": {
                "from": "orgs",
                "localField": "orgId",
                "foreignField": "_id",
                "as": "org",
            }
        },
        # Step 8: Lookup user details
        {
            "$lookup": {
                "from": "users",
                "localField": "assignedToUserId",
                "foreignField": "_id",
                "as": "user",
            }
        },
        {"$unwind": "$user"},
        # Step 9: Group by user to consolidate their project IDs
        {
            "$group": {
                "_id": "$assignedToUserId",
                "email": {"$first": {"$arrayElemAt": ["$user.emails.address", 0]}},
                "firstName": {"$first": "$user.profile.firstName"},
                "lastName": {"$first": "$user.profile.lastName"},
                "username": {"$first": "$user.username"},
                "projects": {
                    "$push": {
                        "projectId": "$_id",
                        "projectTitle": "$title",
                        "orgName": {"$arrayElemAt": ["$org.name", 0]},
                    }
                },
            }
        },
        # Step 10: Clean output
        {
            "$project": {
                "_id": 0,
                "userId": "$_id",
                "email": 1,
                "firstName": 1,
                "lastName": 1,
                "username": 1,
                "projects": 1,
            }
        },
        {"$sort": {"email": 1}},
    ]


@task(name="get_eligible_users_with_projects")
def get_eligible_users_with_projects() -> List[Dict]:
    """
    Fetch all eligible users who should receive time tracking reminders.

    Returns:
        List of user dictionaries with their assigned projects
    """
    three_months_ago = datetime.now(timezone.utc) - timedelta(days=90)

    with MongoDBClientManager() as client:
        Projects = client["v1"]["projects"]

        pipeline = build_time_tracking_reminder_pipeline(three_months_ago)
        users = list(Projects.aggregate(pipeline))

        logger.info(f"📊 Found {len(users)} eligible users for time tracking reminders")

        return users


@task(name="prepare_email_data")
def prepare_email_data(users: List[Dict]) -> tuple[List[Dict], int]:
    """
    Prepare email data for each user, including personalized content.

    Args:
        users: List of user dictionaries with their projects

    Returns:
        Tuple of (email_data_list, error_count)
    """
    email_data = []
    error_count = 0

    # Read email template
    try:
        with open("templates/time_tracking_reminder.txt", "r") as f:
            template = f.read()
    except Exception as e:
        logger.error(f"❌ Failed to read email template: {e}")
        raise

    for user in users:
        try:
            # Validate email
            email = user.get("email")
            if not email or not isinstance(email, str) or "@" not in email:
                logger.error(
                    f"❌ Invalid or missing email for user {user.get('userId')}: {email}"
                )
                error_count += 1
                continue

            # Get user details
            first_name = user.get("firstName", "there")
            projects = user.get("projects", [])

            # Build projects list HTML
            projects_html = ""
            for project in projects:
                org_name = project.get("orgName", "Unknown Client")
                project_title = project.get("projectTitle", "Untitled Project")
                projects_html += f"""
                <div style='background: #f8f9fa; border-left: 3px solid #4f46e5; padding: 12px 16px; margin: 8px 0; border-radius: 4px;'>
                    <div style='font-weight: 600; color: #1e293b; font-size: 15px;'>{org_name}</div>
                    <div style='color: #64748b; font-size: 14px; margin-top: 4px;'>{project_title}</div>
                </div>
                """

            # Format email content using replace to avoid conflicts with CSS curly braces
            email_content = template.replace("{first_name}", first_name).replace(
                "{projects_list}", projects_html
            )

            email_data.append(
                {
                    "email": email,
                    "subject": "⏱️ Friendly Reminder: Track Your Time on OdeTask",
                    "template": email_content,
                }
            )

        except Exception as e:
            logger.error(
                f"❌ Failed to prepare email for user {user.get('userId')}: {e}"
            )
            error_count += 1
            continue

    logger.info(
        f"📧 Prepared {len(email_data)} emails for sending ({error_count} errors)"
    )
    return email_data, error_count


def _log_user_info(user: Dict) -> str:
    """Helper to format user info for logging."""
    email = user.get("email", "no-email")
    name = (
        f"{user.get('firstName', '')} {user.get('lastName', '')}".strip()
        or user.get("username", "Unknown")
    )
    project_count = len(user.get("projects", []))
    return f"   - {name} ({email}) - {project_count} project(s)"


def _filter_test_users(users: List[Dict], test_emails: List[str]) -> List[Dict]:
    """Filter users to only test emails and log skipped users."""
    test_users = [user for user in users if user.get("email") in test_emails]
    skipped_users = [user for user in users if user.get("email") not in test_emails]

    if test_users:
        logger.info(
            f"🧪 Test mode: Filtering to {len(test_users)} test user(s): {', '.join(test_emails)}"
        )
        logger.info(f"🧪 Test mode: Skipping {len(skipped_users)} users:")
        for user in skipped_users:
            logger.info(_log_user_info(user))
        return test_users

    # No test users found
    logger.warning(
        f"⚠️ Test mode: None of the test emails found: {', '.join(test_emails)}"
    )
    logger.info(f"🧪 Test mode: Would have skipped all {len(users)} eligible users:")
    for user in skipped_users:
        logger.info(_log_user_info(user))
    return []


def _save_empty_stub(start_time: float):
    """Save stub when no users are found."""
    save_stub(
        collection_name="time_tracking_reminders",
        source="v1/projects",
        target="emails_sent",
        source_total=0,
        target_total=0,
        data={
            "eligible_users": 0,
            "emails_sent": 0,
            "emails_failed": 0,
            "preparation_errors": 0,
            "processingTimeMs": (time.time() - start_time) * 1000,
        },
    )


@task(name="send_reminder_emails")
def send_reminder_emails(email_data: List[Dict]) -> tuple[int, int]:
    """
    Send time tracking reminder emails to all eligible users.

    Args:
        email_data: List of email dictionaries with subject and template

    Returns:
        Tuple of (success_count, failure_count)
    """
    if not email_data:
        logger.warning("⚠️ No emails to send")
        return 0, 0

    success_count = 0
    failure_count = 0

    # Send emails in batches using submit for parallel execution
    email_futures = []
    for data in email_data:
        try:
            future = send_emails.submit(
                subject=data["subject"],
                recipients=[data["email"]],
                html=data["template"],
            )
            email_futures.append((data["email"], future))
        except Exception as e:
            logger.error(f"❌ Failed to submit email task for {data.get('email')}: {e}")
            failure_count += 1

    # Wait for all emails to complete
    for email, future in email_futures:
        try:
            future.result()
            success_count += 1
            logger.info(f"✅ Email sent successfully to {email}")
        except Exception as e:
            logger.error(f"❌ Failed to send email to {email}: {e}")
            failure_count += 1

    logger.info(
        f"📬 Email sending complete: {success_count} successful, {failure_count} failed"
    )
    return success_count, failure_count


@flow(name="time_tracking_reminder", timeout_seconds=300)
def time_tracking_reminder(
    test_mode: bool = False, test_emails: Optional[List[str]] = None
):
    """
    Main flow for sending weekly time tracking reminder emails.

    This flow:
    1. Finds eligible users (non-staff, non-QA, active projects, tracked time in last 3 months)
    2. Prepares personalized emails with their assigned projects
    3. Sends reminder emails
    4. Saves execution metrics to stub collection

    Args:
        test_mode: If True, only sends emails to addresses in test_emails list (for testing)
        test_emails: List of email addresses to send to in test mode (default: ["test@example.com"])

    Runs every Friday to remind users to track their time.
    """
    test_emails = test_emails or ["test@example.com"]
    start_time = time.time()

    logger.info(f"🎬 Starting flow: time_tracking_reminder (test_mode={test_mode})")
    if test_mode:
        logger.info(f"🧪 Test emails: {', '.join(test_emails)}")

    try:
        users = get_eligible_users_with_projects()
        if test_mode:
            users = _filter_test_users(users, test_emails)

        if not users:
            logger.warning("⚠️ No eligible users found for time tracking reminders")
            _save_empty_stub(start_time)
            return {
                "status": "completed",
                "eligible_users": 0,
                "emails_sent": 0,
                "emails_failed": 0,
            }

        email_data, preparation_errors = prepare_email_data(users)
        emails_sent, emails_failed = send_reminder_emails(email_data)

        # Save metrics and return results
        processing_time_ms = (time.time() - start_time) * 1000
        save_stub(
            collection_name="time_tracking_reminders",
            source="v1/projects",
            target="emails_sent",
            source_total=len(users),
            target_total=emails_sent,
            data={
                "eligible_users": len(users),
                "emails_sent": emails_sent,
                "emails_failed": emails_failed,
                "preparation_errors": preparation_errors,
                "processingTimeMs": processing_time_ms,
            },
        )

        logger.success(
            f"🎉 Completed in {processing_time_ms/1000:.2f}s - "
            f"Users: {len(users)}, Sent: {emails_sent}, Failed: {emails_failed + preparation_errors}"
        )

        return {
            "status": "completed",
            "eligible_users": len(users),
            "emails_sent": emails_sent,
            "emails_failed": emails_failed + preparation_errors,
            "processing_time_seconds": processing_time_ms / 1000,
        }

    except Exception as e:
        logger.exception(f"❌ Time tracking reminder flow failed: {e}")
        raise


def local():
    """
    Run the flow locally for testing.

    This will execute the flow in TEST MODE, which means:
    - Only emails to specified test addresses will be sent
    - All other eligible users will be filtered out
    """
    # Configure test emails here - add or remove emails as needed
    test_emails = ["test@example.com", "test2@example.com"]

    logger.info(
        f"🧪 Running time_tracking_reminder flow locally (TEST MODE - emails only to: {', '.join(test_emails)})"
    )
    result = time_tracking_reminder(test_mode=True, test_emails=test_emails)
    logger.info(f"✅ Flow result: {result}")


if __name__ == "__main__":
    local()
