from datetime import datetime, time, timedelta, timezone
import os
from dateutil import tz
import time as native_time
from loguru import logger
from prefect import task


@task
def get_time_delta(time_started, time_ended):
    time_started = datetime.fromtimestamp(time_started)
    time_ended = datetime.fromtimestamp(time_ended)
    return (time_ended - time_started).total_seconds()


@task
def get_time_total_delta(times):
    results = 0

    for time in times:
        if time.get("startedAt") and time.get("endedAt"):
            results += get_time_delta(time["startedAt"], time["endedAt"])

    return results

@task
def convert_datetime_to_milliseconds(datetime_in_string_format: datetime):
    """Convert datetime to milliseconds"""
    date_object = native_time.mktime(datetime_in_string_format.timetuple())
    return date_object


@task
def convert_milliseconds_to_datetime(milliseconds_value: str):
    """Convert milliseconds to datetime"""
    date_object = datetime.fromtimestamp(milliseconds_value, timezone.utc)
    return date_object


@task
def add_hours_to_datetime(date: str, time_instance: str, offset: int):
    """Get the start and end time of a date in seconds."""

    # convert date in string format to datetime instance
    date_object = datetime.strptime(date, "%m/%d/%Y")

    # get the hour and minute from time_instance, eg of time_instance '1:30:00'
    split_time_instance = time_instance.split(":")
    hour_from_split_time_instance = int(split_time_instance[0])
    minute_from_split_time_instance = int(split_time_instance[1])

    # get the midnight time of date argument which is 00:00:00
    mid_day = datetime.combine(date_object, time(hour=8))
    if offset > 0:
        mid_day = mid_day + timedelta(minutes=abs(offset))
    else:
        mid_day = mid_day - timedelta(minutes=abs(offset))
    # add the current midnight datetime with the time_instance
    add_date = mid_day + timedelta(
        hours=hour_from_split_time_instance, minutes=minute_from_split_time_instance
    )

    started_at_to_seconds = convert_datetime_to_milliseconds(mid_day)
    ended_at_to_seconds = convert_datetime_to_milliseconds(add_date)
    return started_at_to_seconds, ended_at_to_seconds


@task
def convert_utc_to_local_time(datetime_params):
    from_zone = tz.tzutc()
    to_zone = tz.tzlocal()
    utc = datetime_params.replace(tzinfo=from_zone)
    central = utc.astimezone(to_zone)
    return central


@task
def convert_hour_from_decimal_to_time_format_string(hour: str) -> str:
    """Convert hour from 1.5 format OR 1,5 format to 1:30:00 format."""
    if "," in hour:
        hour = hour.replace(",", ".")

    float_hours = float(hour)
    hours = int(float_hours)

    fractional_hours = float_hours % 1
    total_minutes = fractional_hours * 60
    minutes = int(total_minutes)

    fractional_minutes = total_minutes % 1
    seconds = int(fractional_minutes * 60)

    time_with_proper_format = "%d:%02d:%02d" % (hours, minutes, seconds)
    return time_with_proper_format

@task
def get_uuid_from_str(uuid: str) -> dict:
    if uuid.count("-") == 1:
        parts = uuid.split("-")
        return {
            "strValue": parts[0],
            "intValue": int(parts[1])
            if len(parts) > 1 and str.isdigit(parts[1])
            else 0,
        }
    return {
        "strValue": "-",
        "intValue": 0,
    }


@task(name="delete_file", cache_policy=None)
def delete_file(file_path: str) -> None:
    """Delete a file locally."""
    try:
        if os.path.exists(file_path):
            os.remove(file_path)
            logger.info(f"Deleted local file: {file_path}")
    except Exception as cleanup_err:
        logger.warning(f"Could not delete file {file_path}: {cleanup_err}")


@task(name="get_full_name", cache_policy=None)
def get_full_name(profile: dict):
    """Get user fullname or return an empty string"""
    try:
        first_name = profile["firstName"]
    except:
        first_name = None

    try:
        last_name = profile["lastName"]
    except:
        last_name = None

    if first_name is None and last_name is None:
        name = None

    if first_name is None:
        name = last_name

    if last_name is None:
        name = first_name

    if first_name is not None and last_name is not None:
        name = f"{first_name} {last_name}"

    return name