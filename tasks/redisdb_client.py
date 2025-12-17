import redis
from tasks.manage_envs import get_omakase_env


REDIS_URL = get_omakase_env('REDIS_URL')
CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')


class RedisDBClientManager:
    """Context manager for sync Redis connection"""

    def __init__(self) -> None:
        self.redis_url = REDIS_URL
        self.client = None

    def __enter__(self) -> redis.Redis:
        self.client = redis.Redis.from_url(self.redis_url)
        return self.client

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.client.close()
