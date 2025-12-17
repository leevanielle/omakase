"""
Environment Variable Management

Priority order:
1. OS environment variables (from .env file or shell)
2. Prefect Cloud variables (for deployed flows)
3. Default value (if provided)

For local development, use a .env file. For production, use Prefect Cloud variables.
"""
import json
import os
from loguru import logger
from prefect import task
from dotenv import load_dotenv

# Load .env file if it exists (for local development)
load_dotenv()

# Prefect Cloud variable URL (for reference)
# https://app.prefect.cloud/account/{account_id}/workspace/{workspace_id}/settings/variables

# Cache for Prefect Cloud variables to avoid repeated API calls
_prefect_env_cache = None


def _get_prefect_env_dict() -> dict:
    """
    Load environment variables from Prefect Cloud.
    Returns empty dict if Prefect is not configured.
    """
    global _prefect_env_cache

    if _prefect_env_cache is not None:
        return _prefect_env_cache

    try:
        from prefect.variables import Variable

        current_env = os.environ.get('CURRENT_ENV', 'local')

        # Skip Prefect lookup for local environment
        if current_env == 'local':
            _prefect_env_cache = {}
            return _prefect_env_cache

        # Map environment names to Prefect variable names
        prefect_var_name = f"omakase_{current_env}" if not current_env.startswith('omakase_') else current_env

        env_raw = Variable.get(prefect_var_name)
        if env_raw:
            _prefect_env_cache = json.loads(env_raw) if isinstance(env_raw, str) else env_raw
        else:
            _prefect_env_cache = {}

    except Exception as e:
        logger.debug(f"Prefect Cloud variables not available: {e}")
        _prefect_env_cache = {}

    return _prefect_env_cache


def get_env(variable_name: str, default_value: str = None) -> str:
    """
    Get an environment variable with fallback chain.

    Priority:
    1. OS environment (from .env or shell)
    2. Prefect Cloud variables
    3. Default value

    Args:
        variable_name: Name of the environment variable
        default_value: Value to return if not found anywhere

    Returns:
        The variable value or default_value if not found
    """
    # 1. Check OS environment first (includes .env file)
    value = os.environ.get(variable_name)
    if value is not None:
        return value

    # 2. Check Prefect Cloud variables
    prefect_envs = _get_prefect_env_dict()
    if variable_name in prefect_envs:
        return prefect_envs[variable_name]

    # 3. Return default
    if default_value is None:
        logger.warning(f"Environment variable '{variable_name}' not found")
    return default_value


@task(name="get_omakase_env")
def get_omakase_env(variable_name: str, default_value: str = None) -> str:
    """
    Prefect task wrapper for get_env().

    Use this in flows to get environment variables.
    For use outside of flows, use get_env() directly.

    Args:
        variable_name: Name of the environment variable
        default_value: Value to return if not found

    Returns:
        The variable value or default_value if not found
    """
    return get_env(variable_name, default_value)


# Convenience function for common variables
def get_current_env() -> str:
    """Get the current environment name (local, alpha, prod)"""
    return get_env('CURRENT_ENV', 'local')


def get_mongodb_uri() -> str:
    """Get MongoDB connection URI"""
    return get_env('MONGODB_URI') or get_env('DB_URL')


def get_mongodb_database() -> str:
    """Get MongoDB database name"""
    return get_env('MONGODB_DATABASE') or get_env('DB_NAME', 'omakase')


def is_local_env() -> bool:
    """Check if running in local environment"""
    return get_current_env() == 'local'


def is_production_env() -> bool:
    """Check if running in production environment"""
    return get_current_env() in ('prod', 'production')
