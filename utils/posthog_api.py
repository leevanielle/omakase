"""PostHog API client utilities."""
from typing import List, Dict, Any, Optional
from datetime import datetime, timedelta, timezone
from loguru import logger
from prefect import task
from tasks.manage_envs import get_omakase_env
import requests
from requests.exceptions import HTTPError


POSTHOG_PROJECT_ID = get_omakase_env("POSTHOG_PROJECT_ID")
POSTHOG_HOST = "https://us.i.posthog.com"
POSTHOG_PERSONAL_ID = get_omakase_env("POSTHOG_PERSONAL_ID")

# Events to exclude from analysis
EXCLUDED_EVENTS = [
    "Autocapture",
    "Pageleave",
    "Pageview",
    "Rageclick",
    "Web vitals"
]


def _discover_event_names(days_back: int) -> List[str]:
    """Discover all unique event names from PostHog."""
    end_date = datetime.now(timezone.utc)
    start_date = end_date - timedelta(days=days_back)
    
    url = f"{POSTHOG_HOST}/api/projects/{POSTHOG_PROJECT_ID}/query/"
    headers = {
        "Authorization": f"Bearer {POSTHOG_PERSONAL_ID}",
        "Content-Type": "application/json"
    }
    
    start_timestamp = start_date.strftime("%Y-%m-%d %H:%M:%S")
    end_timestamp = end_date.strftime("%Y-%m-%d %H:%M:%S")
    excluded_list = "', '".join([e.replace("'", "''") for e in EXCLUDED_EVENTS])
    
    sql_query = f"""
        SELECT DISTINCT event
        FROM events
        WHERE timestamp >= '{start_timestamp}'
            AND timestamp < '{end_timestamp}'
            AND event NOT IN ('{excluded_list}')
        ORDER BY event
    """
    
    payload = {
        "query": {"kind": "HogQLQuery", "query": sql_query},
        "name": "get_all_event_names"
    }
    
    try:
        response = requests.post(url, headers=headers, json=payload, timeout=30)
        response.raise_for_status()
        data = response.json()
        
        event_names = []
        if "results" in data and isinstance(data["results"], list):
            for row in data["results"]:
                # Handle list format: [event_name, ...]
                if isinstance(row, list) and len(row) > 0:
                    event_name = row[0]
                    if not event_name:
                        continue
                    event_name_str = str(event_name)
                    if any(
                        excluded.lower() in event_name_str.lower()
                        for excluded in EXCLUDED_EVENTS
                    ):
                        continue
                    event_names.append(event_name_str)
                    continue
                
                # Handle dict format: {"event": "event_name", ...}
                if isinstance(row, dict) and "event" in row:
                    event_name_str = str(row["event"])
                    if any(
                        excluded.lower() in event_name_str.lower()
                        for excluded in EXCLUDED_EVENTS
                    ):
                        continue
                    event_names.append(event_name_str)
        
        event_names = sorted(event_names)
        logger.info(
            f"📊 Found {len(event_names)} unique events in PostHog "
            f"(after exclusions)"
        )
        return event_names
    except Exception as e:
        logger.warning(f"⚠️ Error discovering event names from PostHog: {e}")
        return []


def _fetch_event_daily_counts(
    event_name: str,
    start_date: datetime,
    end_date: datetime,
    limit: int
) -> List[Dict[str, Any]]:
    """Fetch daily counts for a single event."""
    url = f"{POSTHOG_HOST}/api/projects/{POSTHOG_PROJECT_ID}/query/"
    headers = {
        "Authorization": f"Bearer {POSTHOG_PERSONAL_ID}",
        "Content-Type": "application/json"
    }
    
    start_timestamp = start_date.strftime("%Y-%m-%d %H:%M:%S")
    end_timestamp = end_date.strftime("%Y-%m-%d %H:%M:%S")
    escaped_event_name = event_name.replace("'", "''")
    
    sql_query = f"""
        SELECT 
            toDate(timestamp) as date,
            count() as count
        FROM events
        WHERE event = '{escaped_event_name}'
            AND timestamp >= '{start_timestamp}'
            AND timestamp < '{end_timestamp}'
        GROUP BY date
        ORDER BY date
        LIMIT {limit}
    """
    
    payload = {
        "query": {"kind": "HogQLQuery", "query": sql_query},
        "name": f"get_{event_name}_daily_counts"
    }
    
    try:
        response = requests.post(url, headers=headers, json=payload, timeout=30)
        response.raise_for_status()
        data = response.json()
        
        events = []
        if "results" in data and isinstance(data["results"], list):
            for row in data["results"]:
                if isinstance(row, list) and len(row) >= 2:
                    date_str = row[0]
                    count = row[1] if isinstance(row[1], (int, float)) else 0
                    if count > 0:
                        events.append({
                            "event": event_name,
                            "timestamp": date_str,
                            "count": int(count)
                        })
                elif isinstance(row, dict):
                    date_str = row.get("date") or row.get("timestamp")
                    count = row.get("count", 0)
                    if count > 0 and date_str:
                        events.append({
                            "event": event_name,
                            "timestamp": str(date_str),
                            "count": int(count)
                        })
        
        return events[:limit]
    except Exception as e:
        logger.warning(f"⚠️ Error fetching {event_name}: {str(e)}")
        return []


def fetch_posthog_events_batch(
    event_names: Optional[List[str]] = None,
    days_back: int = 30,
    limit: int = 1000
) -> Dict[str, List[Dict[str, Any]]]:
    """
    Fetch multiple event types from PostHog in batch.
    
    If event_names is None, automatically discovers all events first.

    Args:
        event_names: List of event names to fetch. If None, discovers all events.
        days_back: Number of days to fetch data for
        limit: Maximum number of results per event

    Returns:
        Dictionary mapping event names to their event lists
    """
    # Auto-discover events if not provided
    if event_names is None:
        event_names = _discover_event_names(days_back)
        if not event_names:
            logger.warning("⚠️ No events found to fetch data for")
            return {}
    
    end_date = datetime.now(timezone.utc)
    start_date = end_date - timedelta(days=days_back)
    all_events = {}
    
    for event_name in event_names:
        events = _fetch_event_daily_counts(
            event_name, start_date, end_date, limit
        )
        all_events[event_name] = events
        logger.info(
            f"✅ Fetched {len(events)} days with events for {event_name}"
        )
    
    return all_events


def fetch_web_analytics_daily(
    days_back: int = 31
) -> Dict[str, int]:
    """
    Fetch daily unique visitors using PostHog Query API.

    Returns:
        Dictionary mapping date strings (YYYY-MM-DD) to visitor counts
    """
    end_date = datetime.now(timezone.utc)
    start_date = end_date - timedelta(days=days_back)

    url = f"{POSTHOG_HOST}/api/projects/{POSTHOG_PROJECT_ID}/query/"
    headers = {
        "Authorization": f"Bearer {POSTHOG_PERSONAL_ID}",
        "Content-Type": "application/json"
    }

    start_timestamp = start_date.strftime("%Y-%m-%d %H:%M:%S")
    end_timestamp = end_date.strftime("%Y-%m-%d %H:%M:%S")

    # Query to get daily unique visitors
    sql_query = f"""
        SELECT 
            toDate(timestamp) as date,
            uniq(distinct_id) as visitors
        FROM events
        WHERE timestamp >= '{start_timestamp}'
            AND timestamp < '{end_timestamp}'
        GROUP BY date
        ORDER BY date
    """

    payload = {
        "query": {
            "kind": "HogQLQuery",
            "query": sql_query
        },
        "name": "get_daily_visitors"
    }

    daily_visitors = {}

    try:
        response = requests.post(url, headers=headers, json=payload, timeout=30)
        response.raise_for_status()
        data = response.json()

        if "results" in data and isinstance(data["results"], list):
            for row in data["results"]:
                if isinstance(row, list) and len(row) >= 2:
                    date_str = str(row[0])
                    visitors = (
                        int(row[1]) if isinstance(row[1], (int, float)) else 0
                    )
                    daily_visitors[date_str] = visitors
                elif isinstance(row, dict):
                    date_str = str(row.get("date", ""))
                    visitors = int(row.get("visitors", 0))
                    if date_str:
                        daily_visitors[date_str] = visitors

        logger.info(
            f"✅ Fetched daily visitors for {len(daily_visitors)} days"
        )
        return daily_visitors
    except Exception as e:
        logger.warning(f"⚠️ Error fetching daily visitors: {e}")
        return {}


def fetch_web_analytics_breakdown(
    breakdown_by: str = "Page",
    days_back: int = 31,
    limit: int = 20
) -> List[Dict[str, Any]]:
    """
    Fetch web analytics breakdown by property (e.g., Page for top paths).

    Args:
        breakdown_by: Property to break down by (default: "Page")
        days_back: Number of days to fetch
        limit: Number of results to return

    Returns:
        List of breakdown results with breakdown_value, visitors, views
    """
    end_date = datetime.now(timezone.utc)
    start_date = end_date - timedelta(days=days_back)

    # Try both hosts - web analytics might use different host
    # First try us.i.posthog.com (same as other endpoints)
    url = (
        f"{POSTHOG_HOST}/api/projects/"
        f"{POSTHOG_PROJECT_ID}/web_analytics/breakdown/"
    )
    headers = {
        "Authorization": f"Bearer {POSTHOG_PERSONAL_ID}",
        "Content-Type": "application/json"
    }

    params = {
        "breakdown_by": breakdown_by,
        "date_from": start_date.strftime("%Y-%m-%d"),
        "date_to": end_date.strftime("%Y-%m-%d"),
        "filter_test_accounts": "true",
        "limit": limit
    }

    try:
        response = requests.get(url, headers=headers, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
        results = data.get("results", [])
        logger.info(
            f"✅ Fetched {len(results)} web analytics breakdown results"
        )
        return results
    except requests.exceptions.HTTPError as e:
        # If 403, try alternative host
        if e.response and e.response.status_code == 403:
            logger.warning(
                f"⚠️ 403 error with {POSTHOG_HOST}, trying alternative host..."
            )
            # Try us.posthog.com (without .i)
            alt_url = (
                f"https://us.posthog.com/api/projects/"
                f"{POSTHOG_PROJECT_ID}/web_analytics/breakdown/"
            )
            try:
                alt_response = requests.get(
                    alt_url, headers=headers, params=params, timeout=30
                )
                alt_response.raise_for_status()
                alt_data = alt_response.json()
                alt_results = alt_data.get("results", [])
                logger.info(
                    f"✅ Fetched {len(alt_results)} web analytics breakdown "
                    f"results (using alternative host)"
                )
                return alt_results
            except Exception as e:
                logger.warning(
                    f"⚠️ Error fetching web analytics breakdown "
                    f"(both hosts failed): {str(e)}"
                )
                return []
        else:
            return []
    except Exception as e:
        logger.warning(f"⚠️ Error fetching web analytics breakdown: {e}")
        return []

