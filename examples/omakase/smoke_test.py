from loguru import logger
from utils.flow_utils import flow
from tasks.email_client import send_emails
from tasks.mongodb_client import test_mongodb_connection
from tasks.manage_envs import get_omakase_env


YUKO_USER_ID = get_omakase_env('YUKO_USER_ID')
CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')


NINJA_SAID = lambda env: f"Detecting smoke test on {env} 🥷 💨"
NINJA_EMAIL_TEMPLATE = f"""\
<!DOCTYPE html>
<html>
<head>
  <meta charset="UTF-8">
  <title>Prefect Smoke Test</title>
  <style>
    body {{
      font-family: Arial, sans-serif;
      background-color: #f9f9f9;
      padding: 20px;
      color: #333;
    }}
    .container {{
      max-width: 600px;
      background-color: #ffffff;
      padding: 30px;
      border-radius: 10px;
      box-shadow: 0 2px 6px rgba(0,0,0,0.1);
    }}
    .title {{
      font-size: 20px;
      font-weight: bold;
      color: #2D2D2D;
      margin-bottom: 10px;
    }}
    .message {{
      margin-top: 20px;
      font-size: 16px;
    }}
    .footer {{
      margin-top: 40px;
      font-size: 13px;
      color: #888;
    }}
  </style>
</head>
<body>
  <div class="container">
    <div class="title">🔥 Prefect Smoke Test Alert</div>
    <div class="message">
      This is a system-generated email confirming that a <strong>Prefect flow</strong> executed successfully.<br><br>
      Flow Name: <code>smoke_test</code><br>
      Current Environment: <code>{CURRENT_ENV}</code><br>
    </div>
    <div class="footer">
      <p>🧪 This message was sent as part of a smoke test using Prefect.</p>
      <p>If you were not expecting this, you can ignore it or contact the engineering team.</p>
    </div>
  </div>
</body>
</html>
"""


@flow(name="smoke_test")
def smoke_test(emails=[], test_mongodb=False):
    logger.info(f'#smoke_test {NINJA_SAID(CURRENT_ENV)}')
    
    if len(emails):
        logger.info(f'#smoke_test sending test emails to the following: {emails}')
        send_emails.submit(subject=f"[{CURRENT_ENV}] 🔥 Prefect Smoke Test Alert", recipients=emails, html=NINJA_EMAIL_TEMPLATE)

    if test_mongodb:
        if YUKO_USER_ID is not None:
          logger.info(f"#smoke_test testing MongoDB connections with Yuko's user ID: {YUKO_USER_ID}")
          test_mongodb_connection.submit(YUKO_USER_ID)
        else:
            raise RuntimeError("`YUKO_USER_ID` is a required environmental variable.")
        
def local():
    logger.info("🎸 @smoke Prefect Orchestra has begun performance")

    # Grab CLI args, excluding script name
    email = input("📨 Enter your email address: ").strip()

    if not email:
        logger.warning("🚨 No emails provided. Proceeding with an empty email list.")
    else:
        logger.info(f"📧 Email provided: {email}")

    try:
        smoke_test(emails=[email], test_mongodb=True)
    except Exception as e:
        logger.exception("💥 @smoke Prefect Orchestra hit a sour note")
        raise RuntimeError("main_orchestra failed") from e

    logger.info("🏁 @smoke Prefect Orchestra has ended performance")
    return True


if __name__ == "__main__":
    local()
