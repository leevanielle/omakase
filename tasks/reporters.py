from prefect import task
from loguru import logger
from tasks.manage_envs import get_omakase_env
from tasks.mongodb_client import MongoDBClientManager
from pymongo.collection import Collection


@task(name="get_reporting_emails", cache_policy=None)
def get_reporting_emails() -> list[str]:
    """
    Get the list of emails that will want to receive email notifications
    """

    CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')

    # Configure reporting emails via REPORTING_EMAILS environment variable (comma-separated)
    # Example: REPORTING_EMAILS=admin@example.com,team@example.com
    emails_str = get_omakase_env('REPORTING_EMAILS', '')
    EMAIL_REPORTING_LIST = [e.strip() for e in emails_str.split(',') if e.strip()]

    logger.debug(f"#get_reporting_emails EMAIL_REPORTING_LIST={EMAIL_REPORTING_LIST}")

    return EMAIL_REPORTING_LIST


@task(name="get_staff_user_ids")
def get_staff_user_ids():
    """Get list of staff user IDs from v1.roles"""
    with MongoDBClientManager() as client:
        Roles: Collection = client["v1"]["roles"]
        staff_users_cursor = Roles.find({"isStaff": True}, {"userId": 1})
        REPORTING_USER_ID_LIST = [str(doc["userId"]) for doc in staff_users_cursor]
    
    return REPORTING_USER_ID_LIST
    

@task(name="get_reporting_user_ids", cache_policy=None)
def get_reporting_user_ids() -> list[str]:
    """
    Get the list of staff user ids that will want to receive email notifications.
    If environment is alpha, will only return Vanielle + Danny.
    Else, environment is prod & will return all current staff user ids.
    """

    CURRENT_ENV = get_omakase_env('CURRENT_ENV')

    # In alpha, use REPORTING_USER_IDS env var (comma-separated) or fall back to staff query
    if CURRENT_ENV == "alpha":
        user_ids_str = get_omakase_env('REPORTING_USER_IDS', '')
        if user_ids_str:
            return [uid.strip() for uid in user_ids_str.split(',') if uid.strip()]
    
    REPORTING_USER_ID_LIST = get_staff_user_ids()

    logger.debug(f"#get_reporting_user_ids REPORTING_USER_ID_LIST={REPORTING_USER_ID_LIST}")

    return REPORTING_USER_ID_LIST


@task(name="get_tt_reporting_emails", cache_policy=None)
def get_tt_reporting_emails(success: bool) -> list[str]:
    """
    Get the list of emails that will want to receive email notifications for time tracker exports.
    """
    CURRENT_ENV = get_omakase_env('CURRENT_ENV')

    # Configure via environment variables:
    # TT_SUCCESS_EMAILS - emails for successful time tracker exports
    # TT_ERROR_EMAILS - emails for failed time tracker exports

    if success:
        emails_str = get_omakase_env('TT_SUCCESS_EMAILS', '')
        return [e.strip() for e in emails_str.split(',') if e.strip()]
    else:
        emails_str = get_omakase_env('TT_ERROR_EMAILS', '')
        return [e.strip() for e in emails_str.split(',') if e.strip()]
