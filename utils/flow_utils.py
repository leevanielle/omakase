from functools import wraps
from prefect import flow as prefect_flow
from utils.enable_loguru import enable_loguru_support
from tasks.utils import delete_file

# Relevant doc links:
# https://docs.prefect.io/v3/how-to-guides/workflows/write-and-run#cancel-a-workflow-if-it-runs-for-too-long
# https://docs.prefect.io/v3/how-to-guides/workflows/retries

def flow(
    func=None,
    timeout_seconds: int = 60,
    retries: int = 3,
    retry_delay_seconds: int = 30,
    log_file: str = None,
    **kwargs
):
    """Custom flow decorator that automatically enables loguru support and cleans up log files"""
    def decorator(f):
        @prefect_flow(timeout_seconds=timeout_seconds, retries=retries, retry_delay_seconds=retry_delay_seconds, **kwargs)
        @wraps(f)
        def wrapper(*args, **kwargs):
            result = None
            try:
                enable_loguru_support(log_file=log_file)
                result = f(*args, **kwargs)
            finally:
                # Clean up log file if one was specified
                if log_file:
                    delete_file(log_file)
            return result
        return wrapper
    
    if func is None:
        return decorator
    return decorator(func)