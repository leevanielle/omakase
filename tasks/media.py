from prefect import task
from loguru import logger
from tasks.manage_envs import get_omakase_env
import cloudinary
import cloudinary.uploader

class CloudinaryUploader:
    def __init__(self, cloud_name: str, api_key: str, api_secret: str):
        self.cloud_name = cloud_name
        self.api_key = api_key
        self.api_secret = api_secret

    def __enter__(self):
        cloudinary.config(
            cloud_name=self.cloud_name,
            api_key=self.api_key,
            api_secret=self.api_secret,
        )
        return cloudinary.uploader

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass  # no special cleanup required by cloudinary

@task(name="save_image_to_cloudinary", cache_policy=None)
def save_image_to_cloudinary(folder_name: str, unique_id: str, my_file) -> dict:
    """
    Save an image to Cloudinary.
    """
    CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')
    CLOUDINARY_API_CLOUDNAME = get_omakase_env('CLOUDINARY_API_CLOUDNAME')
    CLOUDINARY_API_KEY = get_omakase_env('CLOUDINARY_API_KEY')
    CLOUDINARY_API_SECRET = get_omakase_env('CLOUDINARY_API_SECRET')

    with CloudinaryUploader(
        CLOUDINARY_API_CLOUDNAME, 
        CLOUDINARY_API_KEY, 
        CLOUDINARY_API_SECRET
    ) as uploader:
        result = uploader.upload(
            my_file,
            folder=f"{CURRENT_ENV}/{folder_name}",
            tags=[unique_id],
        )
        logger.debug(f"Image uploaded to Cloudinary: {result}")
        return result
