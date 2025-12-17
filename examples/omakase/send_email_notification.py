from loguru import logger
from utils.flow_utils import flow
from tasks.email_client import send_emails


@flow(name="send_email_notification")
def send_email_notification(recipient_email_infos: list):
    """
    Prefect flow for sending email notifications.

    Args:
        recipient_email_infos: list of dictionaries containing email information
            Each dictionary should contain:
            - email or emails: recipient email address(es)
            - subject: email subject line
            - template: HTML email template
    """

    email_tasks = []
    for recipient_info in recipient_email_infos:
        try:
            # Extract email address
            if "email" in recipient_info:
                email = recipient_info["email"]
            elif "emails" in recipient_info and len(recipient_info["emails"]) > 0:
                email = recipient_info["emails"][0]["address"]
            else:
                logger.warning("Skipping recipient with no valid email field")
                continue

            # Ensure email is a list for the email client
            if isinstance(email, str):
                email = [email]

            # Add email task to batch
            subject = recipient_info.get("subject", "")
            template = recipient_info.get("template", "")
            if not subject or not template:
                logger.warning("Skipping recipient with missing subject or template")
                continue
            
            email_tasks.append(
                send_emails.submit(
                    subject=subject,
                    recipients=email,
                    html=template
                )
            )

        except Exception as e:
            logger.error(f"Failed to prepare email: {str(e)}")

    # Execute all email tasks
    if email_tasks:
        logger.info(f"Executing {len(email_tasks)} email tasks")
        for task in email_tasks:
            try:
                task.result()
                logger.info("Email sent successfully")
            except Exception as e:
                logger.error(f"Failed to send email: {e}")

    logger.success(f"Email notification flow completed ✅")

