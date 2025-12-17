import requests
import json
from datetime import datetime, timezone
from typing import List, Dict, Any, Optional
from loguru import logger
from prefect import task
from utils.flow_utils import flow
from tasks.llm import Yuko
from tasks.manage_envs import get_omakase_env
from utils.posthog_api import (
    fetch_posthog_events_batch,
    fetch_web_analytics_daily,
)
from utils.posthog_charts import (
    create_week_over_week_chart,
    create_daily_activity_chart,
    create_monthly_weekly_chart,
    create_daily_visitors_chart,
)
from utils.posthog_calculations import (
    calculate_week_over_week_totals,
    calculate_monthly_weekly_totals
)
from utils.notion_formatter import format_insights_for_notion


NOTION_API_TOKEN = get_omakase_env("NOTION_API_TOKEN")


@task(name="generate_insights_with_yuko")
def generate_insights_with_yuko(
    events_data: Dict[str, List[Dict[str, Any]]],
    days_back: int = 31
) -> str:
    """Use Yuko to generate insights and interpretation from PostHog event data."""
    current_date = datetime.now(timezone.utc)
    current_month = current_date.strftime("%B")
    current_year = current_date.year

    # Build query for Yuko - let it do all the analysis
    query = f"""
        Analyze the following PostHog event data from the last {days_back} days.
        Today's date is {current_date.strftime('%Y-%m-%d')} (UTC).
        Current month is {current_month} {current_year}.

        RAW EVENT DATA (daily counts by event):
        {json.dumps(events_data, indent=2)}

        Please analyze this data and generate a concise Platform Engagement Summary for the business team.

        Requirements:
           - Calculate: Last week total engagement (last 7 days), Previous week total engagement (days 8-14), Growth percentage
           - Growth percentage should be capped at 100% maximum, no decimals (round to integer)
           - Write a SHORT, CONCISE summary (2-3 paragraphs maximum) that highlights key usage metrics
           - Focus on what matters to business stakeholders: engagement trends, key activities, notable changes
           - Do NOT show calculations, formulas, or math - just present the final numbers and insights
           - Do NOT include a heading (just the summary text)
           - Use clear, business-friendly language

        IMPORTANT FORMATTING:
        - Use proper markdown headers (##, ###)
        - Use numbered lists (1. 2. 3.) or bulleted lists (-) for items
        - Do NOT use asterisks (*) anywhere in the output
        - Do NOT use ** for bold - use markdown headers instead
        - Do NOT create tables - use bulleted or numbered lists only
        - Keep formatting clean and professional
     """

    system_prompt = """
        You are a data analyst producing concise business summaries for stakeholders.

        Formatting rules:
        - No markdown headers (the heading is already provided)
        - Use clear paragraphs
        - No asterisks
        - No bold (**)
        - No tables
        - No lists unless necessary

        Content rules:
        - Write a SHORT, CONCISE summary (2-3 paragraphs maximum)
        - Focus on key usage metrics and engagement trends
        - Present final numbers only - DO NOT show calculations, formulas, or math
        - Use business-friendly language
        - Highlight what matters: engagement levels, growth trends, key activities
        - Growth percentages: max 100, no decimals
        - Keep it actionable and easy to understand for business stakeholders
    """

    try:
        yuko = Yuko()
        yuko_response = yuko.ask.submit(
            query=query,
            system=system_prompt,
            json_mode=False
        ).result()

        # Handle response - it might be a string or dict
        if isinstance(yuko_response, dict):
            summary = yuko_response.get("answer", str(yuko_response))
        else:
            summary = str(yuko_response)

        logger.info("✅ Generated insights with Yuko")
        return summary

    except Exception as e:
        logger.error(f"❌ Error generating insights with Yuko: {e}")
        return f"Error generating insights: {str(e)}"


@task(name="generate_charts")
def generate_charts(
    events_data: Dict[str, List[Dict[str, Any]]],
    days_back: int = 31
) -> List[Dict[str, Any]]:
    """
    Generate chart URLs for key metrics using QuickChart.io.

    Args:
        events_data: Dictionary mapping event names to daily event data
        days_back: Number of days to analyze

    Returns:
        List of chart block dictionaries for Notion
    """
    charts = []
    current_date = datetime.now(timezone.utc)

    # Calculate data for event-based charts
    last_week_total, previous_week_total, daily_totals = (
        calculate_week_over_week_totals(events_data, current_date)
    )
    weekly_totals = calculate_monthly_weekly_totals(
        events_data, current_date
    )

    # Fetch web analytics data
    daily_visitors = fetch_web_analytics_daily(days_back=days_back)

    # Create event-based charts
    chart1 = create_week_over_week_chart(last_week_total, previous_week_total)
    if chart1:
        charts.append(chart1)

    chart2 = create_daily_activity_chart(daily_totals)
    if chart2:
        charts.append(chart2)

    chart3 = create_monthly_weekly_chart(weekly_totals, current_date)
    if chart3:
        charts.append(chart3)

    # Create web analytics charts
    chart4 = create_daily_visitors_chart(daily_visitors)
    if chart4:
        charts.append(chart4)

    return charts


@task(name="write_insights_to_notion")
def write_insights_to_notion(
    blocks: List[Dict[str, Any]],
    page_id: Optional[str] = None
):
    """Write insights to Notion page."""
    if not page_id:
        page_id = "2a975084e89580848f7bcec41a711bfe"

    headers = {
        "Authorization": f"Bearer {NOTION_API_TOKEN}",
        "Content-Type": "application/json",
        "Notion-Version": "2022-06-28"
    }

    def clear_page_content():
        get_url = f"https://api.notion.com/v1/blocks/{page_id}/children"
        response = requests.get(get_url, headers=headers, timeout=30)
        response.raise_for_status()
        existing_blocks = response.json().get("results", [])

        for block in existing_blocks:
            delete_url = f"https://api.notion.com/v1/blocks/{block['id']}"
            requests.delete(delete_url, headers=headers, timeout=30)

        logger.info(f"🧹 Cleared {len(existing_blocks)} existing blocks")

    # Clear existing content first
    clear_page_content()

    # Write new content in one request
    url = f"https://api.notion.com/v1/blocks/{page_id}/children"
    payload = {"children": blocks}

    response = requests.patch(url, headers=headers, json=payload, timeout=60)
    response.raise_for_status()
    logger.info(f"✅ Successfully wrote {len(blocks)} blocks to Notion")
    return response.json()


@flow(name="posthog_to_notion", timeout_seconds=600)
def posthog_to_notion(
    days_back: int = 31,
    notion_page_id: Optional[str] = None
):
    """
    Main flow: Analyze PostHog metrics and generate week-over-week insights.
    Also includes monthly engagement breakdown by weeks.

    Args:
        days_back: How many days back to analyze (default: 31 for full month coverage)
        notion_page_id: Notion page ID (optional, uses env var if not provided)
    """
    logger.info("🎬 Starting PostHog to Notion flow")

    # step 1: Fetch events data from PostHog
    events_data = fetch_posthog_events_batch(
        event_names=None,
        days_back=days_back
    )

    if not events_data:
        logger.warning("⚠️ No events found in PostHog. Exiting flow.")
        return

    logger.info(
        f"📊 Fetched data for {len(events_data)} event types from PostHog"
    )

    # step 2: Generate charts
    charts = generate_charts(events_data, days_back=days_back)
    logger.info(f"📊 Generated {len(charts)} charts")

    # step 3: Generate insights with Yuko
    yuko_summary = generate_insights_with_yuko(
        events_data, days_back=days_back
    )
    logger.info("🤖 Generated insights with Yuko")

    # step 4: Format for Notion (with charts)
    blocks = format_insights_for_notion(yuko_summary, charts=charts)

    # step 5: Write to Notion
    write_insights_to_notion(blocks, page_id=notion_page_id)

    logger.info(
        "✅ Yuko analysis of PostHog events complete and uploaded to Notion."
    )


def local():
    """Run the flow locally for testing"""
    logger.info("🚀 Running PostHog to Notion flow locally")
    posthog_to_notion(days_back=31)


if __name__ == "__main__":
    local()
