from html2image import Html2Image
from tasks.cloudinary_client import upload_file_to_cloudinary
from io import BytesIO
from loguru import logger
from prefect import task
from tasks.manage_envs import get_omakase_env
import os

CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')

@task(name="convert_html_to_png")
def convert_html_to_png(html_filename: str, width: int = 1200, height: int = 800):
    """Convert HTML file to PNG image using html2image"""
    try:
        # Convert HTML to PNG
        png_filename = html_filename.replace('.html', '.png')
        hti = Html2Image()
        hti.screenshot(
            html_file=html_filename,
            save_as=png_filename,
            size=(width, height)
        )
        
        logger.info(f"HTML converted to PNG: {png_filename}")
        return png_filename
        
    except Exception as e:
        logger.error(f"Error converting HTML to PNG: {e}")
        raise e