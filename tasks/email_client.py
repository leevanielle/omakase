# email_utils.py
import os
import base64
from typing import List, Optional, Union
from prefect import task
from loguru import logger
from pydantic_settings import BaseSettings
from sendgrid import SendGridAPIClient
from sendgrid.helpers.mail import (
    Mail,
    To,
    Attachment,
    FileContent,
    FileName,
    FileType,
    Disposition,
    From,
)

from tasks.manage_envs import get_omakase_env


SENDGRID_APIKEY = get_omakase_env('SENDGRID_APIKEY')


class EmailSettings(BaseSettings):
    """
    Configures and sends emails via SendGrid.
    """
    sendgrid_api_key: str = SENDGRID_APIKEY

    def send(
        self,
        subject: str,
        recipients: List[str],
        html: str,
        attachment: Optional[Union[str, bytes]] = None,
        filename: Optional[str] = None,
        content_type: str = "application/octet-stream"
    ) -> int:
        try:
            message = Mail(
                from_email=From(get_omakase_env('SENDGRID_FROM_EMAIL', 'noreply@example.com'), get_omakase_env('SENDGRID_FROM_NAME', 'Omakase')),
                to_emails=[To(email) for email in recipients],
                subject=subject,
                html_content=html,
            )

            if attachment:
                file_data = (
                    open(attachment, "rb").read()
                    if isinstance(attachment, str)
                    else attachment
                )
                actual_filename = filename or (
                    os.path.basename(attachment) if isinstance(attachment, str) else "attachment"
                )

                encoded_file = base64.b64encode(file_data).decode()
                message.add_attachment(
                    Attachment(
                        FileContent(encoded_file),
                        FileName(actual_filename),
                        FileType(content_type),
                        Disposition("attachment"),
                    )
                )

            sg = SendGridAPIClient(self.sendgrid_api_key)
            response = sg.send(message)
            logger.info(f"Email sent with status code {response.status_code}")
            return response.status_code

        except Exception as e:
            logger.error(f"Failed to send email: {e}")
            raise RuntimeError("Could not send email") from e


@task(name="send_emails", cache_policy=None)
def send_emails(
    subject: str,
    recipients: List[str],
    html: str,
    attachment: Optional[Union[str, bytes]] = None,
    filename: Optional[str] = None,
    content_type: str = "application/octet-stream"
):
    """
    Prefect task to send an email using SendGrid.

    Args:
        subject (str): Email subject line.
        recipients (List[str]): List of recipient emails.
        html (str): HTML content of the email.
        attachment (Optional[Union[str, bytes]]): Optional file attachment (path or bytes).
        filename (Optional[str]): Optional filename for the attachment.
        content_type (str): MIME type of the attachment.
    """
    email_client = EmailSettings()
    email_client.send(subject, recipients, html, attachment, filename, content_type)
