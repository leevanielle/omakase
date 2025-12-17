import os
import cloudinary
import cloudinary.api
import cloudinary.uploader
from loguru import logger
from prefect import task
from tasks.manage_envs import get_omakase_env


CLOUDINARY_API_CLOUDNAME = get_omakase_env('CLOUDINARY_API_CLOUDNAME')
CLOUDINARY_API_KEY = get_omakase_env('CLOUDINARY_API_KEY')
CLOUDINARY_API_SECRET = get_omakase_env('CLOUDINARY_API_SECRET')
CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')

# Configure Cloudinary globally
cloudinary.config(
    cloud_name=CLOUDINARY_API_CLOUDNAME,
    api_key=CLOUDINARY_API_KEY,
    api_secret=CLOUDINARY_API_SECRET,
)

@task(name="upload_file_to_cloudinary", cache_policy=None)
def upload_file_to_cloudinary(folder_name: str, unique_id: str, file, public_id: str = None):
    try:
        response = cloudinary.uploader.upload(
            file,
            folder=f"{CURRENT_ENV}/{folder_name}",
            tags=[unique_id],
            resource_type="raw",
            public_id=public_id
        )
        logger.success(f"File uploaded to Cloudinary: {response['public_id']} ✅")
        return response
    except Exception as e:
        logger.error(f"Error uploading file to Cloudinary: {e} ❌")
        raise e
    

@task(name="fetch_file_from_cloudinary", cache_policy=None)
def fetch_file_from_cloudinary(public_id: str):
    try:
        response = cloudinary.api.resource(public_id=public_id, resource_type="raw")
        logger.success(f"File fetched from Cloudinary: {response['public_id']} ✅")
        return response
    except Exception as e:
        logger.error(f"Error fetching file from Cloudinary: {e} ❌")
        raise e