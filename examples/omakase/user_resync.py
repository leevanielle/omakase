import os
from datetime import datetime, timedelta, timezone
import pandas as pd
from loguru import logger
from utils.flow_utils import flow
from prefect import task
from typing import List, Annotated, Optional

from tasks.email_client import send_emails
from tasks.mongodb_client import MongoDBClientManager, save_stub
from tasks.reporters import get_reporting_emails, get_reporting_user_ids
from tasks.manage_envs import get_omakase_env
import plotly.graph_objects as go
from io import BytesIO
from tasks.media import save_image_to_cloudinary


# Constants
DATE_RANGE = 7
# Configure URLs via environment variables
ALL_URLS_DICT = {
    "Feed": get_omakase_env('FEED_URLS', 'https://feed.example.app,https://feed.example.com').split(','),
    "Tasks": get_omakase_env('TASK_URLS', 'https://tasks.example.app,https://tasks.example.com').split(',')
}
ALL_URLS = [url for urls in ALL_URLS_DICT.values() for url in urls]
CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')
# Configure via REPORTING_EMAILS environment variable
REPORTING_EMAILS = get_reporting_emails.fn()

URL_MAPPING = {
    "feed.example": "feed",
    "tasks.example": "tasks"
}

COLOR_MAP = {
    "odesocial": {
        "fill": "rgba(229, 67, 103, 0.5)",
        "line": "rgba(229, 67, 103, 1)"
    },
    "odetask": {
        "fill": "rgba(67, 103, 229, 0.5)", 
        "line": "rgba(67, 103, 229, 1)"
    }
}

METRICS_LABELS = {
    "avg_unique_users_per_period": "👤 Avg Users per {}",
    "total_unique_users": "👥 Total Unique Users ({} Sum)",
    "periods_tracked": "📅 Days Tracked"
}

@task(name="get_all_staff_users")
def get_all_staff_users() -> List[str]:
    """Fetches all staff user IDs from the roles collection."""
    try:
        logger.info("Connecting to MongoDB to fetch staff users...")
        with MongoDBClientManager() as client:
            Roles = client["v1"]["roles"]
            staff_user_ids = [role["userId"] for role in Roles.find({"isStaff": True,})]
            logger.success(f"✅ Found {len(staff_user_ids)} staff users.")
            return staff_user_ids
    except Exception as e:
        logger.exception("❌ Failed to retrieve staff users from MongoDB.")
        raise


@task(name="process_resync_data")
def process_resync_data(staff_member_id_list: List[str]) -> List[dict]:
    """Processes yesterday's resync data, filters out staff, and returns cleaned user data."""
    end_time = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    start_time = end_time - timedelta(days=1)
    aggregated_user_data = []

    try:
        logger.info(f"📅 Processing resync data from {start_time} to {end_time}")
        with MongoDBClientManager() as client:
            DataResync = client['data']['resync']

            pipeline = [
                {"$match": {"createdAt": {"$gte": start_time, "$lt": end_time}}},
                {
                    "$group": {
                        "_id": {"userId": "$userId", "url": "$url"},
                        "Emails": {"$push": "$emails.address"},
                        "Verified": {"$push": "$emails.verified"},
                        "TimezoneName": {"$first": "$timezone.timezoneName"},
                        "GMTFormat": {"$first": "$timezone.gmtFormat"},
                        "Url": {"$first": "$url"},
                        "ResyncedAt": {"$first": "$createdAt"},
                        "UserId": {"$first": "$userId"},
                    }
                },
                {
                    "$project": {
                        "_id": 0,
                        "UserId": "$_id.userId",
                        "Url": "$_id.url",
                        "Email": {
                            "$reduce": {
                                "input": "$Emails",
                                "initialValue": [],
                                "in": {"$setUnion": ["$$value", "$$this"]},
                            }
                        },
                        "Verified": {
                            "$reduce": {
                                "input": "$Verified",
                                "initialValue": [],
                                "in": {"$setUnion": ["$$value", "$$this"]},
                            }
                        },
                        "TimezoneName": 1,
                        "GMTFormat": 1,
                        "ResyncedAt": 1,
                    }
                },
            ]

            count = 0
            for user in DataResync.aggregate(pipeline):
                is_staff = user["UserId"] in staff_member_id_list
                if not is_staff:
                    for email, ver in zip(user["Email"], user["Verified"]):
                        aggregated_user_data.append({
                            "User ID": user["UserId"],
                            "Email": email,
                            "Verified Status": ver,
                            "Timezone Name": user["TimezoneName"],
                            "GMT Format": user["GMTFormat"],
                            "App Url": user["Url"],
                            "Resynced At": str(user["ResyncedAt"]),
                        })
                        count += 1

            logger.success(f"✅ Processed {count} non-staff user records.")
        return aggregated_user_data

    except Exception as e:
        logger.exception("❌ Failed during resync data aggregation.")
        raise


@task
def compare_with_previous_stub(source_docs: int, target_docs: int, start_time, end_time):
    """Compares current doc counts with previous stub entry for diff tracking."""
    try:
        logger.info("🔍 Comparing current stats with previous stub data...")
        with MongoDBClientManager() as client:
            StubResync = client["stub"]["resyncs"]
            prev_stub = StubResync.find_one(
                {"timestamp": {"$gte": start_time, "$lt": end_time}},
                {"timestamp": 1, "sourceTotal": 1, "targetTotal": 1, "data": 1}
            ) or {}

        non_staff_diff = target_docs - prev_stub.get("targetTotal", 0)
        total_diff = source_docs - prev_stub.get("sourceTotal", 0)
        second_order_non_staff_diff = non_staff_diff - prev_stub.get("data", {}).get("diff", {}).get("nonStaff", 0)
        second_order_total_diff = total_diff - prev_stub.get("data", {}).get("diff", {}).get("total", 0)

        logger.success("✅ Diff comparison complete.")
        return {
            "diff": {"nonStaff": non_staff_diff, "total": total_diff},
            "diff2": {"nonStaff": second_order_non_staff_diff, "total": second_order_total_diff},
        }
    except Exception as e:
        logger.exception("❌ Failed to compare with previous stub.")
        raise


@task(name="get_all_users_to_exclude")
def get_all_users_to_exclude() -> list[str]:
    """Fetch internal and dummy users to exclude from analysis."""
    try:
        logger.info("Fetching users to exclude (internal and dummy users)...")
        users_to_exclude = []
        with MongoDBClientManager() as client:
            # Get internal users (staff and QA)
            roles = client["v1"]["roles"]
            internal_users = [
                role["userId"] for role in roles.find(
                    {"$or": [{"isStaff": True}, {"isQA": True}]},
                    {"userId": 1}
                )
            ]
            users_to_exclude.extend(internal_users)
            # Get dummy users
            users = client["v1"]["users"]
            dummy_users = [
                user["_id"] for user in users.find(
                    {"emails.address": {"$regex": "\\+"}},
                    {"_id": 1}
                )
            ]
            users_to_exclude.extend(dummy_users)
        return list(set(users_to_exclude))
    except Exception as e:
        logger.exception("Failed to fetch users to exclude")
        raise


@task(name="get_date_range")
def get_date_range(date_range: int) -> tuple[datetime, datetime, datetime]:
    end_time = datetime.now(timezone.utc).replace(hour=23, minute=59, second=59)
    start_time = end_time - timedelta(days=date_range)
    prev_start_time = start_time - timedelta(days=date_range)
    return start_time, end_time, prev_start_time


@task(name="get_top_n_percent_users")
def get_top_n_percent_users(
    start_time: datetime,
    end_time: datetime,
    users_to_exclude: list[str],
    percentile: Annotated[float, lambda x: 0.0 < x < 1.0]
) -> list[dict]:
    with MongoDBClientManager() as client:
        Resync = client["data"]["resync"]
        Users = client["v1"]["users"]
        total_users = len(
            Resync.distinct("userId", {
                "createdAt": {"$gte": start_time, "$lt": end_time},
                "userId": {"$nin": users_to_exclude},
                "url": {"$in": ALL_URLS}
            })
        )
        top_n = max(1, int(total_users * percentile))
        pipeline = [
            {"$match": {
                "createdAt": {"$gte": start_time, "$lt": end_time},
                "userId": {"$nin": users_to_exclude},
                "url": {"$in": ALL_URLS}
            }},
            {"$group": {"_id": "$userId", "activityCount": {"$sum": 1}}},
            {"$sort": {"activityCount": -1}},
            {"$limit": top_n}
        ]
        results = list(Resync.aggregate(pipeline))
        user_ids = [user["_id"] for user in results]
        user_names_pipeline = [
            {"$match": {"_id": {"$in": user_ids}}},
            {"$project": {"_id": 1, "fullName": {"$concat": ["$profile.firstName", " ", "$profile.lastName"]}}}
        ]
        user_names = list(Users.aggregate(user_names_pipeline))
        name_lookup = {user["_id"]: user.get("fullName", "null") for user in user_names}
        for user in results:
            user["fullName"] = name_lookup.get(user["_id"], "🫥 Missing User")
        logger.info(f"👑 Found top {top_n} users based on activity count")
        return {"percentile": percentile, "results": results}


@task(name="create_top_users_chart")
def create_top_users_chart(top_users: dict) -> Optional[bytes]:
    percentile, top_n_users = top_users["percentile"], top_users["results"]
    if not top_n_users:
        logger.warning("No top users to visualize")
        return None
    names = [user["fullName"] for user in top_n_users]
    counts = [user["activityCount"] for user in top_n_users]
    fig = go.Figure([go.Bar(
        x=counts,
        y=names,
        orientation="h",
        marker_color="rgba(67, 103, 229, 0.8)"
    )])
    fig.update_layout(
        title=f"Top {int(percentile * 100)}% Active Users",
        title_x=0.5,
        xaxis=dict(title="Activity Count", gridcolor="lightgrey"),
        yaxis=dict(title="User's Name", gridcolor="lightgrey"),
        plot_bgcolor="white",
        paper_bgcolor="white",
        margin=dict(t=60, b=100, l=70, r=30),
        height=500,
    )
    return fig.to_image(format="png", scale=2, engine="kaleido")


@task(name="get_total_user_count")
def get_total_user_count(user_id_to_exclude: list[str]) -> int:
    """Get total number of users in the system, excluding internal users."""
    try:
        with MongoDBClientManager() as client:
            Users = client["v1"]["users"]
            total_users = Users.count_documents({"_id": {"$nin": user_id_to_exclude}})
            logger.info(f"👥 Total user count (excluding internal): {total_users}")
            return total_users
    except Exception as e:
        logger.exception("Failed to get total user count")
        raise


@task(name="get_graphing_data")
def get_graphing_data(start_time: datetime, end_time: datetime, user_id_to_exclude: list[str], granularity: str) -> dict:
    logger.info(f"Processing resync data from {start_time} to {end_time}")
    app_data = {
        "odesocial": {"total_unique_users": 0, "dates": [], "user_counts": []},
        "odetask": {"total_unique_users": 0, "dates": [], "user_counts": []}
    }
    pipeline = [
        {"$match": {
            "createdAt": {"$gte": start_time, "$lt": end_time},
            "userId": {"$nin": user_id_to_exclude},
            "url": {"$in": ALL_URLS},
        }},
        {"$group": {
            "_id": {
                "date": {"$dateTrunc": {"date": "$createdAt", "unit": granularity}},
                "url": "$url",
                "userId": "$userId"
            }
        }},
        {"$group": {
            "_id": {"date": "$_id.date", "url": "$_id.url"},
            "unique_users": {"$sum": 1}
        }},
        {"$project": {
            "_id": 0,
            "date": "$_id.date",
            "url": "$_id.url",
            "unique_users": 1
        }},
        {"$sort": {"date": 1, "url": 1}}
    ]
    with MongoDBClientManager() as client:
        results = list(client["data"]["resync"].aggregate(pipeline))
        logger.info(f"Results: {len(results)}")
    for entry in results:
        app_key = "feed" if "feed." in entry["url"] else "tasks"
        logger.info(f"App key: {app_key}")
        if app_key:
            app_data[app_key]["total_unique_users"] += entry["unique_users"]
            app_data[app_key]["dates"].append(entry["date"])
            app_data[app_key]["user_counts"].append(entry["unique_users"])
    output = {}
    for app, data in app_data.items():
        num_periods = len(data["dates"])
        avg_users = round(data["total_unique_users"] / num_periods, 2) if num_periods else 0
        output[app] = {
            "periods_tracked": num_periods,
            "total_unique_users": data["total_unique_users"],
            "avg_unique_users_per_period": avg_users,
            "x_axis": data["dates"],
            "y_axis": data["user_counts"]
        }
    return output


@task(name="create_visualization")
def create_visualization(data: dict, granularity: str) -> Optional[bytes]:
    if not data:
        logger.warning("No data to visualize")
        return None
    fig = go.Figure()
    sorted_dates = sorted(set(data["odesocial"]["x_axis"] + data["odetask"]["x_axis"]))
    for app in ["odesocial", "odetask"]:
        values_dict = dict(zip(data[app]["x_axis"], data[app]["y_axis"]))
        values = [values_dict.get(date, 0) for date in sorted_dates]
        fig.add_trace(go.Scatter(
            x=[date.strftime("%Y/%m/%d") for date in sorted_dates],
            y=values,
            mode="lines+markers",
            name=app,
            line=dict(color=COLOR_MAP[app]["line"], width=3),
            fill='tozeroy',
            fillcolor=COLOR_MAP[app]["fill"],
            marker=dict(size=7, color=COLOR_MAP[app]["line"])
        ))
    fig.update_layout(
        title="Unique Visits to Odesocial and Odetask",
        title_x=0.5,
        xaxis=dict(title="Dates", tickangle=-90, gridcolor="lightgrey", type="category"),
        yaxis=dict(title="Unique Visits", gridcolor="lightgrey", zeroline=False),
        plot_bgcolor="white",
        paper_bgcolor="white",
        legend=dict(bgcolor="white"),
        margin=dict(t=60, b=120, l=70, r=30),
        height=600,
    )
    return fig.to_image(format="png", scale=2, engine="kaleido")


@task(name="upload_graph_to_cloudinary")
def upload_graph_to_cloudinary(img_bytes: bytes, folder_name: str, unique_id: str) -> str:
    file_like_object = BytesIO(img_bytes)
    file_like_object.name = f"{unique_id}.png"
    result = save_image_to_cloudinary(
        folder_name=f"{get_omakase_env('CURRENT_ENV', 'alpha')}/{folder_name}",
        unique_id=unique_id,
        my_file=file_like_object
    )
    url = result.get("secure_url")
    logger.success(f"Uploaded to Cloudinary: {url}")
    return url


def calculate_kpi_diff(current: dict, previous: dict) -> dict:
    kpi_summary = {}
    for app in ["odesocial", "odetask"]:
        kpi_summary[app] = {}
        for key in ["avg_unique_users_per_period", "total_unique_users", "periods_tracked"]:
            current_val = current[app].get(key, 0)
            prev_val = previous[app].get(key, 0)
            diff = round(current_val - prev_val, 2)
            emoji = "📈" if diff > 0 else "📉" if diff < 0 else "➡️"
            kpi_summary[app][key] = {
                "current": current_val,
                "diff": diff,
                "emoji": emoji
            }
    return kpi_summary


@flow(name="user_resync")
def user_resync(granularity: str = "day", date_range: int = 7):
    """
    Flow for generating 
    - resync report
    - visualizations
    - sending an email
    """
    errors = []
    start_time = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=1)
    end_time = start_time + timedelta(days=1)
    CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')
    logger.info(f"🚀 Starting user_resync flow on {CURRENT_ENV}")

    try:
        # Step 1: Get staff user ids and reporting emails
        STAFF_USER_IDS = get_reporting_user_ids()
        REPORTING_EMAILS = get_reporting_emails()

        # Step 2: Process resync data
        aggregated_user_data = process_resync_data.submit(STAFF_USER_IDS)

        # Step 3: Convert to DataFrame
        df = pd.DataFrame(aggregated_user_data.result())
        logger.info(f"🧾 Created DataFrame with {len(df)} rows")

        # Step 5: Count records
        source_docs = len(aggregated_user_data.result())
        target_docs = len(df)

        # Step 6: Compare against previous stub
        comparison = compare_with_previous_stub.submit(source_docs, target_docs, start_time, end_time).result()
        comparison['users'] = aggregated_user_data

        # Step 7: Save stub to DB
        save_stub.submit(
            collection_name="resyncs",
            source="data/resync",
            target="stub/resync",
            source_total=source_docs,
            target_total=target_docs,
            data=comparison,
        )
        logger.success("📌 Stub saved successfully")

        # Step 8: Use the same date range for graphing
        graph_start_time, graph_end_time, prev_start_time = get_date_range(date_range)

        # Step 9: Get all users to exclude
        user_id_to_exclude = get_all_users_to_exclude()

        # Step 10: Get total user count
        total_users = get_total_user_count.submit(user_id_to_exclude).result()
        
        # Step 11: Create KPI visualization
        current_data = get_graphing_data.submit(graph_start_time, graph_end_time, user_id_to_exclude, granularity).result()
        previous_data = get_graphing_data.submit(prev_start_time, graph_start_time, user_id_to_exclude, granularity).result()
        kpi_summary = calculate_kpi_diff(current_data, previous_data)
        logger.info(f"KPI summary: {kpi_summary}")

        img_bytes = create_visualization.submit(current_data, granularity).result()
        rendered_urls = []
        if img_bytes:
            url = upload_graph_to_cloudinary.submit(
                img_bytes,
                folder_name="resync_graphs",
                unique_id=f"resync_{CURRENT_ENV}_{graph_start_time.date()}_{graph_end_time.date()}_{granularity}",
            ).result()
            rendered_urls.append(url)

        # Step 12: Get Top N% Users Visualization
        top_users = get_top_n_percent_users.submit(graph_start_time, graph_end_time, user_id_to_exclude, 0.30).result()
        top_users_image = create_top_users_chart.submit(top_users).result()
        if top_users_image:
            top_users_url = upload_graph_to_cloudinary.submit(
                top_users_image,
                folder_name="resync_graphs",
                unique_id=f"top_users_{CURRENT_ENV}_{graph_start_time.date()}_{graph_end_time.date()}",
            ).result()
            rendered_urls.append(top_users_url)
        
        # Use total users count
        total_active_users = total_users

        # Step 13: Create Email Template
        EMAIL_TEMPLATE = f"""
        <div style='font-family:Segoe UI,sans-serif;padding:20px;'>
            <h2>👻 Hey Team,</h2>
            <p>Here's your <strong>daily resync report</strong> and <strong>{(graph_end_time - graph_start_time).days}-day analysis</strong>!</p>
            <p style='font-size:16px;'>📆 <strong>{graph_start_time.strftime('%B %-d')}</strong> to <strong>{graph_end_time.strftime('%B %-d')}</strong></p>
            <div style='margin: 20px 0;'>
                <h3>📌 KPI Summary</h3>
                <div style='margin-bottom:20px;'>
                    <div style='background:#e8f4fd;border:2px solid #2196F3;border-radius:12px;padding:20px;margin:10px 0;text-align:center;'>
                        <div style='font-size:14px;color:#555;margin-bottom:5px;'>📊 Total Users</div>
                        <span style='font-size:36px;font-weight:bold;color:#2196F3;'>{total_active_users}</span>
                    </div>
                </div>
                {''.join([
                    f"<div style='margin-bottom:20px;'><h4>{app}</h4>" +
                    ''.join([
                        f"<div style='background:#f7f7f7;border-radius:8px;padding:12px;margin:5px;display:inline-block;text-align:center;'>"
                        f"<span style='font-size:22px;font-weight:bold;'>{values['current']}</span> "
                        f"<span style='font-size:16px;'>{values['emoji']} <small style='color:{'#4caf50' if values['diff']>0 else '#f44336' if values['diff']<0 else '#888'};'>{values['diff']}</small></span> "
                        f"<div style='color:#777;margin-top:5px;font-size:14px;'>{METRICS_LABELS[metric].format(granularity)}</div>"
                        f"</div>" for metric, values in metrics.items()
                    ]) + "</div>" for app, metrics in kpi_summary.items()
                ])}
            </div>
            <div style='margin: 20px 0;'>
                <h3>📊 Resync Trend Analysis</h3>
                {''.join([f'<img src="{url}" style="width:100%;border-radius:8px;margin-top:15px;">' for url in rendered_urls])}
                <p style='font-size: 14px; color: #666;'>
                    💡 Tip: {len(user_id_to_exclude)} internal (staff/test) users were excluded from this report.
                </p>
                <p style='font-size: 14px; color: #666;'>
                    1 unique user equals activity from a user within a {granularity}. If a user logs in 10 times in a single {granularity}, it will still count as 1 active user.
                </p>
            </div>
            <p style='font-size:14px;color:#666;'>🚀 Keep shining,<br>Omakase by Yuko 🌸</p>
        </div>
        """

        # Step 14: Send Email
        send_emails.submit(
            subject=f"[{CURRENT_ENV}] - Daily Resync Summary & Analysis",
            recipients=REPORTING_EMAILS,
            html=EMAIL_TEMPLATE
        ).result()
        logger.success("📬 Email sent to recipients.")
    except Exception as e:
        logger.exception("❌ Resync Flow encountered an error.")
        errors.append(e)

    if errors:
        raise ExceptionGroup("Multiple errors during resync", errors)


def local():
    user_resync()

if __name__ == "__main__":
    local()