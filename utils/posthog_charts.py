"""Chart generation utilities for PostHog data visualization."""
from typing import Dict, Any, Optional, List
from datetime import datetime
import json
import urllib.parse


def get_all_weeks_in_month(current_date: datetime) -> List[str]:
    """Get all week labels for the current month (past and present only)."""
    today = current_date.day

    # Calculate how many weeks we need (based on today's date)
    max_week = ((today - 1) // 7) + 1

    # Generate all week labels up to current week
    weeks = []
    for week_num in range(1, max_week + 1):
        weeks.append(f"Week {week_num}")

    return weeks


def create_week_over_week_chart(
    last_week_total: int,
    previous_week_total: int
) -> Optional[Dict[str, Any]]:
    """Create week-over-week comparison bar chart."""
    if last_week_total == 0 and previous_week_total == 0:
        return None

    chart_config = {
        "type": "bar",
        "data": {
            "labels": ["Last Week", "Previous Week"],
            "datasets": [{
                "label": "Total Engagement 2 weeks ago vs last week",
                "data": [last_week_total, previous_week_total],
                "backgroundColor": ["#4CAF50", "#2196F3"]
            }]
        },
        "options": {
            "title": {
                "display": True,
                "text": (
                    "Week-over-Week Engagement Comparison "
                    "2 weeks ago vs last week"
                )
            },
            "scales": {
                "yAxes": [{"beginAtZero": True}]
            }
        }
    }
    chart_url = (
        f"https://quickchart.io/chart?c="
        f"{urllib.parse.quote(json.dumps(chart_config))}"
    )
    return {
        "object": "block",
        "type": "image",
        "image": {
            "type": "external",
            "external": {"url": chart_url}
        }
    }


def create_daily_activity_chart(
    daily_totals: Dict[str, int]
) -> Optional[Dict[str, Any]]:
    """Create daily activity line chart for last week."""
    if not daily_totals:
        return None

    sorted_days = sorted(daily_totals.items())
    dates = [d[0][5:] for d in sorted_days]  # Format as MM-DD
    values = [d[1] for d in sorted_days]

    chart_config = {
        "type": "line",
        "data": {
            "labels": dates,
            "datasets": [{
                "label": "Daily Engagement",
                "data": values,
                "borderColor": "#4CAF50",
                "backgroundColor": "rgba(76, 175, 80, 0.1)",
                "fill": True
            }]
        },
        "options": {
            "title": {
                "display": True,
                "text": "Daily Engagement (Last 7 Days)"
            },
            "scales": {
                "yAxes": [{"beginAtZero": True}]
            }
        }
    }
    chart_url = (
        f"https://quickchart.io/chart?c="
        f"{urllib.parse.quote(json.dumps(chart_config))}"
    )
    return {
        "object": "block",
        "type": "image",
        "image": {
            "type": "external",
            "external": {"url": chart_url}
        }
    }


def create_monthly_weekly_chart(
    weekly_totals: Dict[str, int],
    current_date: datetime
) -> Optional[Dict[str, Any]]:
    """Create monthly engagement by weeks bar chart."""
    all_weeks = get_all_weeks_in_month(current_date)

    if not all_weeks:
        return None

    week_labels = all_weeks
    week_values = [weekly_totals.get(week, 0) for week in week_labels]

    chart_config = {
        "type": "bar",
        "data": {
            "labels": week_labels,
            "datasets": [{
                "label": "Engagement",
                "data": week_values,
                "backgroundColor": "#4CAF50"
            }]
        },
        "options": {
            "title": {
                "display": True,
                "text": (
                    f"Monthly Engagement by Weeks - "
                    f"{current_date.strftime('%B %Y')}"
                )
            },
            "scales": {
                "yAxes": [{"beginAtZero": True}]
            }
        }
    }
    chart_url = (
        f"https://quickchart.io/chart?c="
        f"{urllib.parse.quote(json.dumps(chart_config))}"
    )
    return {
        "object": "block",
        "type": "image",
        "image": {
            "type": "external",
            "external": {"url": chart_url}
        }
    }


def create_daily_visitors_chart(
    daily_visitors: Dict[str, int]
) -> Optional[Dict[str, Any]]:
    """Create daily unique visitors line chart."""
    if not daily_visitors:
        return None

    sorted_days = sorted(daily_visitors.items())
    dates = [d[0][5:] for d in sorted_days]  # Format as MM-DD
    values = [d[1] for d in sorted_days]

    chart_config = {
        "type": "line",
        "data": {
            "labels": dates,
            "datasets": [{
                "label": "Unique Visitors",
                "data": values,
                "borderColor": "#9C27B0",
                "backgroundColor": "rgba(156, 39, 176, 0.1)",
                "fill": True
            }]
        },
        "options": {
            "title": {
                "display": True,
                "text": "Daily Unique Visitors"
            },
            "scales": {
                "yAxes": [{"beginAtZero": True}]
            }
        }
    }
    chart_url = (
        f"https://quickchart.io/chart?c="
        f"{urllib.parse.quote(json.dumps(chart_config))}"
    )
    return {
        "object": "block",
        "type": "image",
        "image": {
            "type": "external",
            "external": {"url": chart_url}
        }
    }
