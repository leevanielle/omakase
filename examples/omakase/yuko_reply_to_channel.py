from loguru import logger
from prefect import task
from tasks.send_message import send_message, ODESOCIAL
from utils.flow_utils import flow
from tasks.manage_envs import get_omakase_env
from tasks.llm import Yuko
from tasks.odeserver_client import OdeServerClient


YUKO_USER_ID = get_omakase_env('YUKO_USER_ID')
CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')


@task(name="get_message_by_id", cache_policy=None)
def get_message_by_id(message_id: str) -> dict:
    odeserver_client = OdeServerClient()
    try:
        res = odeserver_client.get_odeserver_api(endpoint=f"messages/{message_id}", params={"origin": "odesocial"})
        if res.get('ok'):
            return res.get('data')
        raise Exception(res.get('data'))
    except Exception as e:
        logger.error(f"🔍 Error getting parent message for {message_id}: {e}")
        return {}    

@flow(name="yuko_reply_to_channel")
def yuko_reply_to_channel(message: dict, user: dict, app: str = ODESOCIAL):
    logger.info("🎬 Starting flow: yuko_reply_to_channel")
    
    # Step 1: Gather any parent message data:
    parent_message_text = None
    if message.get('associatedId'):
        logger.info(f"🔍 Getting parent message for {message['associatedId']}")
        parent_message = get_message_by_id.submit(message['associatedId']).result()
        parent_message_text = parent_message.get('rawText')
    
    # Step 2: Build system prompt
    parent_context = f"\n    Here's the parent message, reference it as needed: {parent_message_text}" if parent_message_text else ""
    system_prompt = f"""
    You are replying to {user['profile']['firstName']} {user['profile']['lastName']} on the internal social network.{parent_context}
    
    How to mention the user programmatically:
    - In the rawText field, mention the user using @firstName lastName.
    - In the text field, mention the user <span data-id=\"{user['_id']}\" data-firstname=\"{user['profile']['firstName']}\" data-lastname=\"{user['profile']['lastName']}\" class=\"mention-item\" data-type=\"mention\" data-label=\"{user['profile']['firstName']} {user['profile']['lastName']}\">@{user['profile']['firstName']} {user['profile']['lastName']}</span>

    Output rules:
    - You must mention the user in your response.
    - You must address the user's question in your response.
    - Do not make up any information.
    - The text field must be valid HTML, the rawText field is just plaintext.
    
    Example JSON output:
    {{
        "rawText": "@{user['profile']['firstName']} {user['profile']['lastName']}, *answer to the user's question*",
        "text": "<span data-id=\"{user['_id']}\" data-firstname=\"{user['profile']['firstName']}\" data-lastname=\"{user['profile']['lastName']}\" class=\"mention-item\" data-type=\"mention\" data-label=\"{user['profile']['firstName']} {user['profile']['lastName']}\">@{user['profile']['firstName']} {user['profile']['lastName']}</span>, *answer to the user's question*",
    }}
    """

    # Step 3: Call Yuko
    yuko = Yuko()
    yuko_response = yuko.ask.submit(
        query=message['rawText'],
        system=system_prompt,
        json_mode=True
    ).result()
    raw_text, text = yuko_response.get('rawText'), yuko_response.get('text')
    logger.success(f"✨ Successfully called Yuko")
    
    # Step 4: Build message payload
    message_payload = {
        "rawText": raw_text,
        "text": text,
        "isMarkdown": False,
        "tags": message['tags'],
        "mentions": [user['_id']],
        "associatedId": message['_id']
    }
    logger.success(f"🎬 Generated message payload")
    
    # Step 5: Send response to channel
    send_message.submit(
        payload=message_payload,
        app=app
    ).result()
    logger.success(f"📨 Successfully sent message to channel")

def local():
    mock_message = {
        "rawText": "@YUKO yeah this auth stuff sucks huh",
        "_id": "268c5c97-8745-4cb1-bdef-8765c9337bc1",
        "associatedId": "fe6e2fba-ff2a-4ded-984a-f9240fb10711",
        "tags": ["850575fb-a2bc-4de2-9c1a-e654f7c5a448"]
    }
    mock_user = {"_id": "9a2de53c-9199-4c6b-88bd-80e978b3c6e9", "profile": {"firstName": "Danny", "lastName": "Nguyen"}}
    yuko_reply_to_channel(mock_message, mock_user)

if __name__ == "__main__":
    local()
