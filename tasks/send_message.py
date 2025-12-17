from prefect import task
from loguru import logger
import httpx
from tasks.manage_envs import get_omakase_env


ODESOCIAL = 'odesocial'
ODETASK = 'odetask'
CHAT = 'chat'


@task(name="send_message", cache_policy=None)
def send_message(payload, app=CHAT) -> None:
    """
    Get the list of emails that will want to receive email notifications
    """
    YUKO_USER_ID = get_omakase_env('YUKO_USER_ID')
    YUKO_AUTH_TOKEN = get_omakase_env('YUKO_AUTH_TOKEN')
    ODESERVER_BASE_URL = get_omakase_env('ODESERVER_BASE_URL')

    try:
        
        payload["createdBy"] = YUKO_USER_ID
        payload["updatedBy"] = YUKO_USER_ID

        response = httpx.post(
            headers={
                "x-user-id": YUKO_USER_ID,
                "x-auth-token": YUKO_AUTH_TOKEN
            },
            url=f"{ODESERVER_BASE_URL}/api/v1/messages?app={app}",
            json=payload,
            follow_redirects=True,
            timeout=30
        )
        response.raise_for_status()
    except Exception as e:
        logger.error(f"#send_message There was an error sending a message: {e}")
        raise e
