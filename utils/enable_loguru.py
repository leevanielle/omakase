# Credit to: https://gist.github.com/anna-geller/0b9e6ecbde45c355af425cd5b97e303d
import os
from loguru import logger
from prefect import get_run_logger, task
import uuid
from datetime import datetime, timezone


def enable_loguru_support(log_file=None) -> None:
    """Redirect loguru logging messages to the Prefect run logger.
    This function should be called from within a Prefect task or flow before calling any module that uses loguru.
    This function can be safely called multiple times.

    Example Usage:
    ```python
    from prefect import flow
    from loguru import logger
    from prefect_utils import enable_loguru_support # import this function in your flow from your module
    @flow()
    def myflow():
        logger.info("This is hidden from the Prefect UI")
        enable_loguru_support()
        logger.info("This shows up in the Prefect UI")
    ```
    """
    # import here for distributed execution because loguru cannot be pickled.
    from loguru import logger  # pylint: disable=import-outside-toplevel

    run_logger = get_run_logger()
    logger.remove()
    log_format = "{name}:{function}:{line} - {message}"
    # Add TRACE level handler - route to info since Prefect may not show debug
    logger.add(
        run_logger.info,
        filter=lambda record: record["level"].name == "TRACE",
        level="TRACE",
        format=log_format,
    )
    # Add DEBUG level handler - route to info since Prefect may not show debug
    logger.add(
        run_logger.info,
        filter=lambda record: record["level"].name == "DEBUG",
        level="TRACE",
        format=log_format,
    )
    logger.add(
        run_logger.warning,
        filter=lambda record: record["level"].name == "WARNING",
        level="TRACE",
        format=log_format,
    )
    logger.add(
        run_logger.error,
        filter=lambda record: record["level"].name == "ERROR",
        level="TRACE",
        format=log_format,
    )
    logger.add(
        run_logger.critical,
        filter=lambda record: record["level"].name == "CRITICAL",
        level="TRACE",
        format=log_format,
    )
    logger.add(
        run_logger.info,
        filter=lambda record: record["level"].name
        not in ["TRACE", "DEBUG", "WARNING", "ERROR", "CRITICAL"],
        level="TRACE",
        format=log_format,
    )

    if log_file:
        logger.add(log_file, level="DEBUG", format=log_format, rotation="10 MB", compression="zip", mode="w")


def generate_log_file_path(prefix: str) -> str:
    # Use timestamp and uuid for uniqueness
    ts = datetime.now(tz=timezone.utc).strftime("%Y%m%d_%H%M%S")
    unique_id = uuid.uuid4().hex[:8]
    return f"{prefix}_{ts}_{unique_id}.log"