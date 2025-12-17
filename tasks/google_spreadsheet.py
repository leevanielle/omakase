from loguru import logger
from prefect import task
import gspread
import pandas as pd
from typing import Tuple
from oauth2client.service_account import ServiceAccountCredentials


@task(name="create_google_spreadsheet", cache_policy=None)
def create_google_spreadsheet(title: str, df: pd.DataFrame) -> Tuple[gspread.Spreadsheet, str]:
    """
    Creates a Google Spreadsheet, updates it with a DataFrame, and shares it with the org.
    Returns the spreadsheet object and its URL.
    """
    try:
        creds_path = "./json/integrations/google-drive.json"
        scope = [
            "https://spreadsheets.google.com/feeds",
            "https://www.googleapis.com/auth/drive",
        ]
        gc = gspread.authorize(ServiceAccountCredentials.from_json_keyfile_name(creds_path, scope))
        spreadsheet = gc.create(title)
        worksheet = spreadsheet.sheet1

        logger.info(f"#create_google_spreadsheet created: {title}")
        worksheet.update([df.columns.values.tolist()] + df.values.tolist())
        # Share with domain if GOOGLE_SHARE_DOMAIN env var is set
        from tasks.manage_envs import get_omakase_env
        share_domain = get_omakase_env('GOOGLE_SHARE_DOMAIN', '')
        if share_domain:
            spreadsheet.share(share_domain, perm_type="domain", role="writer")

        logger.success(f"#create_google_spreadsheet updated & shared — {spreadsheet.url}")
        return spreadsheet, spreadsheet.url

    except Exception as e:
        logger.error(f"#create_google_spreadsheet failed: {e}")
        raise