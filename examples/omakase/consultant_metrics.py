from datetime import datetime, timedelta, timezone
from loguru import logger # `logger` is preferred over native Python's `print`
from prefect import task
from tasks.mongodb_client import MongoDBClientManager, save_stub
from tasks.html_to_image import convert_html_to_png
from tasks.cloudinary_client import upload_file_to_cloudinary
from tasks.utils import delete_file
from tasks.send_message import send_message
from utils.flow_utils import flow
from tasks.manage_envs import get_omakase_env
import pandas as pd
from io import BytesIO


PIPELINE = lambda start_date, end_date, is_staff: [
    {
        '$match': {
            'createdAt': {
                '$gte': start_date, 
                '$lt': end_date
            }
        }
    }, {
        '$group': {
            '_id': '$member._id', 
            'totalTime': {
                '$sum': '$timeTracker.accumulative'
            }, 
            'timetrackerReports': {
                '$count': {}
            }
        }
    }, {
        '$lookup': {
            'from': 'users', 
            'localField': '_id', 
            'foreignField': '_id', 
            'as': 'user', 
            'pipeline': [
                {
                    '$project': {
                        'name': {
                            '$concat': [
                                '$profile.firstName', ' ', '$profile.lastName'
                            ]
                        }, 
                        'email': {
                            '$first': '$emails.address'
                        }
                    }
                }
            ]
        }
    },
    {
        '$lookup': {
            'from': 'roles', 
            'localField': '_id', 
            'foreignField': 'userId', 
            'as': 'role', 
            'pipeline': [
                {
                    '$project': {
                        'isStaff': 1
                    }
                }
            ]
        }
    }, {
        '$unwind': '$role'
    }, {
        '$match': {
            'role.isStaff': is_staff
        }
    }, {
        '$lookup': {
            'from': 'timetrackerReports', 
            'localField': '_id', 
            'foreignField': 'member._id', 
            'as': 'timetrackers', 
            'pipeline': [
                {
                    '$match': {
                        'createdAt': {
                            '$gte': start_date, 
                            '$lt': end_date
                        }
                    }
                }, {
                    '$group': {
                        '_id': None, 
                        'totalTime': {
                            '$sum': '$timeTracker.accumulative'
                        }, 
                        'reports': {
                            '$count': {}
                        }
                    }
                }
            ]
        }
    }, {
        '$lookup': {
            'from': 'messages', 
            'localField': '_id', 
            'foreignField': 'createdBy', 
            'as': 'messages', 
            'pipeline': [
                {
                    '$match': {
                        'createdAt': {
                            '$gte': start_date, 
                            '$lt': end_date
                        }
                    }
                }, {
                    '$group': {
                        '_id': None, 
                        'totalMessages': {
                            '$sum': 1
                        }
                    }
                }
            ]
        }
    }, {
        '$project': {
            '_id': 1, 
            'name': {
                '$concat': [
                    {
                        '$first': '$user.name'
                    }
                ]
            }, 
            'email': {
                '$first': '$user.email'
            }, 
            'totalTimeTracked': {
                '$ifNull': [
                    {
                        '$first': '$timetrackers.totalTime'
                    }, 0
                ]
            }, 
            'totalTimeTrackerReportsCreated': {
                '$ifNull': [
                    {
                        '$first': '$timetrackers.reports'
                    }, 0
                ]
            }, 
            'totalMessagesSent': {
                '$ifNull': [
                    {
                        '$first': '$messages.totalMessages'
                    }, 0
                ]
            }, 
            'startDate': start_date, 
            'endDate': end_date
        }
    }
]

YUKO_USER_ID = get_omakase_env('YUKO_USER_ID')
CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')

@task(name="aggregate_consultant_metrics")
def aggregate_consultant_metrics(start_date, end_date, is_staff=False):
    start_time = datetime.now()
    pipeline = PIPELINE(start_date, end_date, is_staff)

    with MongoDBClientManager() as client:
        collection = client["v1"]["timetrackerReports"]
        result = list(collection.aggregate(pipeline))
        end_time = datetime.now()
        duration = (end_time - start_time).total_seconds()
        logger.info(f"Aggregated {len(result)} consultant metrics in {duration:.2f}s")
        
        # Log first few results for debugging
        if result:
            logger.info(f"Sample aggregated data: {result[:2]}")
        else:
            logger.warning("No data returned from aggregation pipeline")

    return result

@task(name="normalize_metrics")
def normalize_metrics(metrics: list):
    start_time = datetime.now()
    
    if not metrics:
        logger.warning("No aggregated metrics to normalize, returning empty DataFrame")
        return pd.DataFrame()
    
    # Convert list of metrics to DataFrame
    df = pd.DataFrame(metrics)
    
    if df.empty:
        logger.warning("DataFrame is empty after conversion")
        return df

    # Define the 3 metrics from the new pipeline
    # All are "higher is better" metrics
    cols_higher = ["totalTimeTracked", "totalTimeTrackerReportsCreated", "totalMessagesSent"]

    # Check if required columns exist
    missing_cols = [col for col in cols_higher if col not in df.columns]
    if missing_cols:
        logger.error(f"Missing required columns: {missing_cols}")
        return df

    # Normalize all metrics (higher is better) → scale 0–100
    for col in cols_higher:
        if df[col].max() != df[col].min():
            df[col + "Norm"] = (df[col] - df[col].min()) / (df[col].max() - df[col].min()) * 100
        else:
            df[col + "Norm"] = 50  # fallback if flat

    # Weighted Impact Score with weights
    # TODO: Update these weights based on business requirements
    df["impactScore"] = (
        0.40 * df["totalTimeTrackedNorm"].fillna(0) +           # Time tracking
        0.35 * df["totalTimeTrackerReportsCreatedNorm"].fillna(0) +  # Report creation
        0.25 * df["totalMessagesSentNorm"].fillna(0)            # Communication
    )

    df = df.reset_index().rename(columns={"index": "_id"})
    df = df.sort_values("impactScore", ascending=False)
    
    duration = (datetime.now() - start_time).total_seconds()
    avg_impact_score = df["impactScore"].mean()
    max_impact_score = df["impactScore"].max()
    
    logger.info(f"Metrics normalized: {len(df)} consultants, avg impact score {avg_impact_score:.2f}, max {max_impact_score:.2f} in {duration:.2f}s")
    
    return df

@task(name="generate_leaderboard_html")
def generate_leaderboard_html(df, start_date, end_date, is_staff=False):
    """Generate HTML leaderboard from normalized metrics DataFrame using mustache template"""
    start_time = datetime.now()
    
    if df.empty:
        logger.warning("No data available for leaderboard generation")
        return None
    
    # Get top 10 consultants
    df_top10 = df.head(10)
    
    # Determine title and period info
    if is_staff:
        title = "Staff Leaderboard"
        consultant_type = "Staff"
    else:
        title = "Consultant Leaderboard"
        consultant_type = "Consultant"
    
    # Log the top 10 for debugging
    logger.info(f"Top 10 {consultant_type.lower()}s from DataFrame:")
    for i, (_, row) in enumerate(df_top10.iterrows(), 1):
        logger.info(f"{i}. {row.get('name', 'Unknown')} - Impact: {row.get('impactScore', 0):.2f}, Time: {row.get('totalTimeTracked', 0)/3600:.1f}h, Reports: {row.get('totalTimeTrackerReportsCreated', 0)}, Messages: {row.get('totalMessagesSent', 0)}")
    
    # Monthly period info - show the actual month being queried
    period_text = f"{start_date.strftime('%B %Y')} Edition"
    # Get first day of next month
    if end_date.month == 12:
        next_month = end_date.replace(year=end_date.year + 1, month=1, day=1)
    else:
        next_month = end_date.replace(month=end_date.month + 1, day=1)
    next_period = next_month.strftime('%B %d, %Y')
    
    # Prepare consultants data for mustache template
    consultants = []
    for i, (_, row) in enumerate(df_top10.iterrows(), 1):
        # Determine rank styling
        if i == 1:
            rank_class = "first"
            rank_emoji = "🥇"
        elif i == 2:
            rank_class = "second"
            rank_emoji = "🥈"
        elif i == 3:
            rank_class = "third"
            rank_emoji = "🥉"
        else:
            rank_class = ""
            rank_emoji = ""
        
        # Format time tracked (convert from seconds to hours)
        time_tracked_hours = round(row.get('totalTimeTracked', 0) / 3600, 1) if pd.notna(row.get('totalTimeTracked')) else 0
        
        # Format other values
        messages_sent = int(row.get('totalMessagesSent', 0)) if pd.notna(row.get('totalMessagesSent')) else 0
        reports_created = int(row.get('totalTimeTrackerReportsCreated', 0)) if pd.notna(row.get('totalTimeTrackerReportsCreated')) else 0
        impact_score = round(row.get('impactScore', 0), 1) if pd.notna(row.get('impactScore')) else 0
        
        consultants.append({
            'rank': i,
            'rank_class': rank_class,
            'rank_emoji': rank_emoji,
            'name': row.get('name', 'Unknown'),
            'time_tracked_hours': time_tracked_hours,
            'messages_sent': messages_sent,
            'reports_created': reports_created,
            'impact_score': impact_score
        })
    
    # Read the mustache template
    with open('./templates/consultant_leaderboard.txt', 'r') as f:
        template = f.read()
    
    # Simple mustache replacement (no external library needed)
    html_content = template
    html_content = html_content.replace('{{title}}', title)
    html_content = html_content.replace('{{period_text}}', period_text)
    html_content = html_content.replace('{{consultant_type}}', consultant_type)
    html_content = html_content.replace('{{next_period}}', next_period)
    
    # Replace consultants section
    consultants_html = ""
    for consultant in consultants:
        consultant_html = f"""          <tr>
            <td class="rank {consultant['rank_emoji']}">{consultant['rank_emoji']} {consultant['rank']}</td>
            <td class="name">{consultant['name']}</td>
            <td>{consultant['time_tracked_hours']}</td>
            <td>{consultant['messages_sent']}</td>
            <td>{consultant['reports_created']}</td>
            <td class="impact-score">{consultant['impact_score']}</td>
          </tr>"""
        consultants_html += consultant_html + "\n"
    
    # Replace the consultants section with actual data
    consultants_section = """          {{#consultants}}
          <tr>
            <td class="rank {{rank_emoji}}">{{rank_emoji}} {{rank}}</td>
            <td class="name">{{name}}</td>
            <td>{{time_tracked_hours}}</td>
            <td>{{messages_sent}}</td>
            <td>{{reports_created}}</td>
            <td class="impact-score">{{impact_score}}</td>
          </tr>
          {{/consultants}}"""
    
    html_content = html_content.replace(consultants_section, consultants_html.strip())
    
    # Generate filename
    filename = f"{consultant_type.lower()}_leaderboard_monthly.html"
    
    # Save HTML file
    with open(filename, 'w') as f:
        f.write(html_content)
    
    duration = (datetime.now() - start_time).total_seconds()
    logger.info(f"Generated HTML leaderboard: {filename} with {len(df_top10)} {consultant_type.lower()}s in {duration:.2f}s")
    
    return filename

def get_current_month_range():
    """Get start and end dates for current month"""
    now = datetime.now(timezone.utc)
    start_date = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    
    if now.month == 12:
        end_date = datetime(now.year + 1, 1, 1, tzinfo=timezone.utc)
    else:
        end_date = datetime(now.year, now.month + 1, 1, tzinfo=timezone.utc)
    
    return start_date, end_date

@flow(name="consultant_metrics")
def consultant_metrics(
    start_date=None, 
    end_date=None,
    is_staff=False
):
    """
    Flow for gathering consultant productivity metrics (monthly)

    1. Productivity → Time Tracking
        Total time tracked by consultant.
    2. Consistency → Report Creation
        # of time tracker reports created by consultant.
    3. Engagement → Communication
        # of messages/comments a consultant posts.
        
    """
    # Use current month if dates not provided
    if start_date is None or end_date is None:
        start_date, end_date = get_current_month_range()
    
    flow_start_time = datetime.now()
    staff_type = "staff" if is_staff else "non-staff"
    logger.info(f"Starting consultant metrics flow for {staff_type} for period {start_date.date()} to {end_date.date()}")
    # Step 1: Aggregate metrics for the specified date range and staff type
    consultant_metrics = aggregate_consultant_metrics.submit(start_date=start_date, end_date=end_date, is_staff=is_staff).result()

    # Step 2: Calculate normalized metrics and weighted impact score
    normalized_metrics = normalize_metrics.submit(
        metrics=consultant_metrics
    ).result()

    # Step 3: Generate HTML leaderboard
    html_filename = generate_leaderboard_html.submit(
        df=normalized_metrics,
        is_staff=is_staff,
        start_date=start_date,
        end_date=end_date
    ).result()

    # Step 4: Convert HTML to PNG
    png_filename = convert_html_to_png.submit(
        html_filename=html_filename,
        width=1200,
        height=1200
    ).result()
    
    # Step 5: Upload PNG to Cloudinary
    with open(png_filename, 'rb') as f:
        image_data = f.read()
    
    image_file = BytesIO(image_data)
    image_file.name = png_filename
    
    cloudinary_result = upload_file_to_cloudinary.submit(
        folder_name="leaderboards",
        unique_id=f"leaderboard_{'staff' if is_staff else 'consultant'}_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
        file=image_file
    ).result()
    
    logger.info(f"Leaderboard image uploaded to Cloudinary: {cloudinary_result['secure_url']}")

    # Delete local files after Cloudinary upload
    delete_file.submit(
        file_path=html_filename
    ).result()

    delete_file.submit(
        file_path=png_filename
    ).result()

    flow_duration = (datetime.now() - flow_start_time).total_seconds()
    logger.info(f"Consultant metrics flow completed in {flow_duration:.2f}s")

    # Step 6: Send message to OdeData channel
    send_message.submit(
        payload={
            "rawText": f"Hey everyone, this is the consultant leaderboard for the date range {start_date.strftime('%B %-d, %Y')} to {end_date.strftime('%B %-d, %Y')}",
            "text": f"<p>Hey everyone, this is the consultant leaderboard for the date range {start_date.strftime('%B %-d, %Y')} to {end_date.strftime('%B %-d, %Y')}</p>\n<img src=\"{cloudinary_result['secure_url']}\" alt=\"Consultant Leaderboard\" />",
            "tags": ["5a2c16c3-cbf5-4547-aaf4-62ed56918200"], # OdeData 📈 tag ID
        }
    ).result()

    # Step 7: Update consultant metrics in MongoDB    
    save_stub.submit(
        collection_name="consultantMetrics",
        source="timetrackerReports",
        target=f"stub/consultantMetrics",
        source_total=len(normalized_metrics),
        target_total=len(normalized_metrics),
        data={
            "imageUrl": cloudinary_result.get("secure_url"),
            "isStaff": is_staff
        }
    ).result()

def local():
    consultant_metrics(
        start_date=datetime(2025, 8, 1, tzinfo=timezone.utc),
        end_date=datetime(2025, 9, 1, tzinfo=timezone.utc),
        is_staff=False
    )

if __name__ == "__main__":
    local()