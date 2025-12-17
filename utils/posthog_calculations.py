"""Data calculation utilities for PostHog metrics."""
from typing import Dict, Any, Optional, List
from datetime import datetime, timedelta, timezone


def parse_timestamp(timestamp_str: str) -> Optional[datetime]:
    """Parse timestamp string to datetime object."""
    if not timestamp_str:
        return None

    try:
        if isinstance(timestamp_str, str):
            if "T" in timestamp_str or " " in timestamp_str:
                return datetime.fromisoformat(
                    timestamp_str.replace("Z", "+00:00")
                )
            else:
                return datetime.fromisoformat(timestamp_str).replace(
                    tzinfo=timezone.utc
                )
        return timestamp_str
    except Exception:
        return None


def calculate_week_over_week_totals(
    events_data: Dict[str, List[Dict[str, Any]]],
    current_date: datetime
) -> tuple[int, int, Dict[str, int]]:
    """
    Calculate week-over-week totals and daily totals for last week.

    Returns:
        Tuple of (last_week_total, previous_week_total, daily_totals)
    """
    last_week_start = current_date - timedelta(days=7)
    two_weeks_ago_start = current_date - timedelta(days=14)

    last_week_total = 0
    previous_week_total = 0
    daily_totals = {}

    for event_name, daily_data in events_data.items():
        for day_data in daily_data:
            timestamp_str = day_data.get("timestamp", "")
            day_date = parse_timestamp(timestamp_str)

            if not day_date:
                continue

            count = day_data.get("count", 0)
            day_date_only = (
                day_date.date() if hasattr(day_date, 'date') else day_date
            )
            last_week_start_date = last_week_start.date()
            two_weeks_ago_start_date = two_weeks_ago_start.date()

            if day_date_only >= last_week_start_date:
                last_week_total += count
                date_key = day_date_only.strftime("%Y-%m-%d")
                daily_totals[date_key] = daily_totals.get(date_key, 0) + count
            elif day_date_only >= two_weeks_ago_start_date:
                previous_week_total += count

    return last_week_total, previous_week_total, daily_totals


def calculate_event_totals(
    events_data: Dict[str, List[Dict[str, Any]]],
    start_date: datetime
) -> Dict[str, int]:
    """Calculate total engagement per event from start_date onwards."""
    event_totals = {}
    start_date_only = start_date.date()

    for event_name, daily_data in events_data.items():
        for day_data in daily_data:
            timestamp_str = day_data.get("timestamp", "")
            day_date = parse_timestamp(timestamp_str)

            if not day_date:
                continue

            day_date_only = (
                day_date.date() if hasattr(day_date, 'date') else day_date
            )
            if day_date_only >= start_date_only:
                count = day_data.get("count", 0)
                event_totals[event_name] = (
                    event_totals.get(event_name, 0) + count
                )

    return event_totals


def calculate_monthly_weekly_totals(
    events_data: Dict[str, List[Dict[str, Any]]],
    current_date: datetime
) -> Dict[str, int]:
    """Calculate engagement totals by week for the current month."""
    current_month = current_date.month
    current_year = current_date.year
    weekly_totals = {}

    for event_name, daily_data in events_data.items():
        for day_data in daily_data:
            timestamp_str = day_data.get("timestamp", "")
            day_date = parse_timestamp(timestamp_str)

            if not day_date:
                continue

            # Only include dates from the current month
            if day_date.month != current_month or day_date.year != current_year:
                continue

            count = day_data.get("count", 0)
            day_of_month = day_date.day
            week_num = ((day_of_month - 1) // 7) + 1

            week_label = f"Week {week_num}"
            weekly_totals[week_label] = (
                weekly_totals.get(week_label, 0) + count
            )

    return weekly_totals

