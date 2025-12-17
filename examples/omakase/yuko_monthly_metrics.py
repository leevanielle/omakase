from loguru import logger
from prefect import task
from pymongo.collection import Collection
import requests
from tasks.mongodb_client import MongoDBClientManager, save_stub
from tasks.reporters import get_reporting_emails
from utils.flow_utils import flow
from tasks.manage_envs import get_omakase_env
from tasks.email_client import send_emails
from tasks.media import save_image_to_cloudinary
from datetime import datetime, timedelta, timezone
import matplotlib.pyplot as plt
from io import BytesIO


YUKO_USER_ID = get_omakase_env('YUKO_USER_ID')
CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')
EMAIL_RECIPIENTS = get_reporting_emails()


@task(name="get_yuko_chatrooms")
def get_yuko_chatrooms():
    with MongoDBClientManager() as client:
        Tags: Collection = client["v1"]["tags"]
        # Fix: Use $expr with $size for proper 1-on-1 chatroom filtering
        results = list(Tags.find({
            "members": {"$in": [YUKO_USER_ID]},
            "$expr": {"$eq": [{"$size": "$members"}, 2]}
        }))
        logger.info(f"Found {len(results)} Yuko 1-on-1 chatrooms")
        return results

@task(name="calculate_monthly_metrics")
def calculate_monthly_metrics(chatrooms):
    """Calculate metrics for current month and get historical data for 6 months"""
    end_date = datetime.now(timezone.utc)
    current_month_start = end_date - timedelta(days=30)
    previous_month_start = current_month_start - timedelta(days=30)
    six_months_ago = end_date - timedelta(days=180)
    
    with MongoDBClientManager() as client:
        Messages: Collection = client["v1"]["messages"]
        
        # Get current month messages
        chatroom_ids = [chatroom['_id'] for chatroom in chatrooms]
        current_month_messages = list(Messages.find({
            "tags": {"$in": chatroom_ids},
            "createdAt": {"$gte": current_month_start, "$lte": end_date}
        }))
        
        # Get previous month messages for growth calculation
        previous_month_messages = list(Messages.find({
            "tags": {"$in": chatroom_ids},
            "createdAt": {"$gte": previous_month_start, "$lt": current_month_start}
        }))
        
        # Get historical messages for 6-month trends
        historical_messages = list(Messages.find({
            "tags": {"$in": chatroom_ids},
            "createdAt": {"$gte": six_months_ago, "$lt": current_month_start}
        }))
        
        logger.info(f"Found {len(current_month_messages)} current month messages, {len(previous_month_messages)} previous month messages, and {len(historical_messages)} historical messages")
        
        # Calculate current month metrics
        current_month_users = set()
        current_month_total = len(current_month_messages)
        current_month_yuko = sum(1 for msg in current_month_messages if msg.get('createdBy') == YUKO_USER_ID)
        
        for message in current_month_messages:
            user_id = message.get('createdBy')
            if user_id:
                current_month_users.add(user_id)
        
        # Calculate previous month metrics for growth
        previous_month_users = set()
        previous_month_total = len(previous_month_messages)
        previous_month_yuko = sum(1 for msg in previous_month_messages if msg.get('createdBy') == YUKO_USER_ID)
        
        for message in previous_month_messages:
            user_id = message.get('createdBy')
            if user_id:
                previous_month_users.add(user_id)
        
        # Calculate previous month messages per user
        previous_month_messages_per_user = round(previous_month_total / len(previous_month_users) if previous_month_users else 0, 2)
        
        # Process historical data into monthly buckets
        historical_monthly = {}
        for message in historical_messages:
            month_key = message['createdAt'].strftime('%Y-%m')
            if month_key not in historical_monthly:
                historical_monthly[month_key] = {
                    'users': set(),
                    'messages': 0,
                    'yukoMessages': 0
                }
            
            user_id = message.get('createdBy')
            if user_id:
                historical_monthly[month_key]['users'].add(user_id)
            historical_monthly[month_key]['messages'] += 1
            if user_id == YUKO_USER_ID:
                historical_monthly[month_key]['yukoMessages'] += 1
        
        # Convert sets to counts and calculate response coverage and messages per user
        for month_data in historical_monthly.values():
            month_data['users'] = len(month_data['users'])
            month_data['messagesPerUser'] = round(month_data['messages'] / month_data['users'], 2) if month_data['users'] > 0 else 0
            month_data['responseCoverage'] = round((month_data['yukoMessages'] / month_data['messages'] * 100), 2) if month_data['messages'] > 0 else 0
        
        # Calculate current month metrics
        current_metrics = {
            'activeUsersCount': len(current_month_users),
            'messagesPerUser': round(current_month_total / len(current_month_users) if current_month_users else 0, 2),
            'responseCoverage': round((current_month_yuko / current_month_total * 100), 2) if current_month_total > 0 else 0,
            'startDate': current_month_start,
            'endDate': end_date,
            'month': current_month_start.strftime('%B %Y')
        }
        
        # Calculate growth percentages
        if previous_month_total > 0:
            growth = {
                'usersGrowth': round(((len(current_month_users) - len(previous_month_users)) / len(previous_month_users) * 100), 1),
                'messagesPerUserGrowth': round(((current_metrics['messagesPerUser'] - previous_month_messages_per_user) / previous_month_messages_per_user * 100), 1),
                'responseCoverageGrowth': round(((current_metrics['responseCoverage'] - (previous_month_yuko / previous_month_total * 100))), 1)
            }
        else:
            growth = {
                'usersGrowth': 0,
                'messagesPerUserGrowth': 0,
                'responseCoverageGrowth': 0
            }
        
        # Combine everything
        metrics = {
            'currentMonth': current_metrics,
            'growth': growth,
            'historical': historical_monthly
        }
        
        logger.info(f"Calculated monthly metrics with growth and historical data: {metrics}")
        return metrics

@task(name="generate_monthly_graphs")
def generate_monthly_graphs(metrics):
    """Generate historical trend graphs for last 6 months"""
    try:
        # Create a figure with subplots for historical trends
        fig, axes = plt.subplots(2, 2, figsize=(28, 28))
        (ax1, ax2), (ax3, ax4) = axes
        
        # Sort historical data by month
        sorted_months = sorted(metrics['historical'].keys())
        
        # Extract data for plotting
        months = [month for month in sorted_months]
        users = [metrics['historical'][month]['users'] for month in sorted_months]
        messages_per_user = [metrics['historical'][month]['messagesPerUser'] for month in sorted_months]
        response_coverage = [metrics['historical'][month]['responseCoverage'] for month in sorted_months]
        
        # Set larger font sizes for all charts
        plt.rcParams.update({'font.size': 14})
        
        # 1. Monthly Active Users Trend
        ax1.plot(months, users, marker='o', linewidth=3, markersize=8, color='skyblue')
        ax1.set_title('Monthly Active Users Trend', fontsize=18, fontweight='bold')
        ax1.set_ylabel('Active Users', fontsize=16)
        ax1.set_xlabel('Month', fontsize=16)
        ax1.tick_params(axis='both', labelsize=14, rotation=45)
        ax1.grid(True, alpha=0.3)
        
        # 2. Monthly Messages Per User Trend (Depth of Engagement)
        ax2.plot(months, messages_per_user, marker='s', linewidth=3, markersize=8, color='lightgreen')
        ax2.set_title('Monthly Messages Per User Trend', fontsize=18, fontweight='bold')
        ax2.set_ylabel('Messages Per User', fontsize=16)
        ax2.set_xlabel('Month', fontsize=16)
        ax2.tick_params(axis='both', labelsize=14, rotation=45)
        ax2.grid(True, alpha=0.3)
        
        # 3. Response Coverage Trend
        ax3.plot(months, response_coverage, marker='^', linewidth=3, markersize=8, color='gold')
        ax3.set_title('Monthly Response Coverage Trend', fontsize=18, fontweight='bold')
        ax3.set_ylabel('Coverage %', fontsize=16)
        ax3.set_xlabel('Month', fontsize=16)
        ax3.tick_params(axis='both', labelsize=14, rotation=45)
        ax3.axhline(y=80, color='red', linestyle='--', alpha=0.7, linewidth=2, label='80% Target')
        ax3.legend(fontsize=14)
        ax3.grid(True, alpha=0.3)
        
        # 4. Current Month vs Historical Average
        current_users = metrics['currentMonth']['activeUsersCount']
        current_messages_per_user = metrics['currentMonth']['messagesPerUser']
        current_coverage = metrics['currentMonth']['responseCoverage']
        
        avg_users = sum(users) / len(users) if users else 0
        avg_messages_per_user = sum(messages_per_user) / len(messages_per_user) if messages_per_user else 0
        avg_coverage = sum(response_coverage) / len(response_coverage) if response_coverage else 0
        
        categories = ['Users', 'Messages/User', 'Coverage']
        current_values = [current_users, current_messages_per_user, current_coverage]
        avg_values = [avg_users, avg_messages_per_user, avg_coverage]
        
        x = range(len(categories))
        width = 0.35
        
        ax4.bar([i - width/2 for i in x], current_values, width, label='Current Month', color='skyblue', alpha=0.8)
        ax4.bar([i + width/2 for i in x], avg_values, width, label='6-Month Average', color='lightcoral', alpha=0.8)
        ax4.set_title('Current Month vs 6-Month Average', fontsize=18, fontweight='bold')
        ax4.set_ylabel('Value', fontsize=16)
        ax4.set_xlabel('Category', fontsize=16)
        ax4.set_xticks(x)
        ax4.set_xticklabels(categories, fontsize=14)
        ax4.legend(fontsize=14)
        ax4.grid(True, alpha=0.3)
        
        plt.tight_layout()
        
        # Save plot to bytes buffer
        buffer = BytesIO()
        plt.savefig(buffer, format='png', dpi=300, bbox_inches='tight')
        buffer.seek(0)
        plot_bytes = buffer.getvalue()
        plt.close()
        
        logger.info(f"Generated historical trend graphs successfully, size: {len(plot_bytes)} bytes")
        return plot_bytes
        
    except Exception as e:
        logger.error(f"Error generating graphs: {e}")
        return None

@task(name="upload_graph_to_cloudinary")
def upload_graph_to_cloudinary(plot_bytes: bytes) -> str:
    """Upload the monthly metrics graph to Cloudinary and return the URL"""
    try:
        # Create file-like object for Cloudinary
        file_like_object = BytesIO(plot_bytes)
        file_like_object.name = f"yuko_monthly_metrics_{datetime.now().strftime('%Y%m%d_%H%M%S')}.png"
        
        # Upload to Cloudinary
        result = save_image_to_cloudinary(
            folder_name=f"{CURRENT_ENV}/yuko_metrics",
            unique_id=f"monthly_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
            my_file=file_like_object
        )
        
        url = result.get("secure_url")
        logger.success(f"Uploaded to Cloudinary: {url}")
        return url
        
    except Exception as e:
        logger.error(f"Error uploading to Cloudinary: {e}")
        return None

@task(name="send_monthly_report_email")
def send_monthly_report_email(metrics, plot_url):
    """Send monthly metrics report email with Cloudinary graphs"""
    try:
        if not EMAIL_RECIPIENTS or not EMAIL_RECIPIENTS[0]:
            logger.warning("No email recipients configured, skipping email")
            return
        
        growth_color = lambda x: '#16a34a' if x >= 0 else '#dc2626'
        with open("templates/yuko_monthly_metrics_email.txt", "r") as file:
            template = file.read()
            current_month = metrics['currentMonth']
            growth = metrics['growth']
            
            body = template.format(
                month=current_month['month'],
                plot_url=plot_url,
                active_users=current_month['activeUsersCount'],
                messages_per_user=current_month['messagesPerUser'], 
                response_coverage=current_month['responseCoverage'],
                users_growth=growth['usersGrowth'],
                engagement_growth=growth['messagesPerUserGrowth'],
                coverage_growth=growth['responseCoverageGrowth'],
                users_growth_color=growth_color(growth['usersGrowth']),
                engagement_growth_color=growth_color(growth['messagesPerUserGrowth']),
                coverage_growth_color=growth_color(growth['responseCoverageGrowth']),
                generated_date=datetime.now().strftime('%B %d, %Y at %I:%M %p')
            )
        
        # Send email with proper recipients
        send_emails.submit(
            subject=f"Yuko Monthly Metrics Report - {metrics['currentMonth']['month']}",
            html=body,
            recipients=EMAIL_RECIPIENTS
        ).result()
        logger.info(f"Sent monthly metrics email to {len(EMAIL_RECIPIENTS)} recipients")
        
    except Exception as e:
        logger.error(f"Error sending monthly metrics email: {e}")
    
@task(name="publish_to_notion")
def publish_to_notion(metrics: dict, chart_url: str = None):
    NOTION_API_TOKEN = get_omakase_env("NOTION_API_TOKEN")
    PAGE_ID = "25b75084e89580148540eb4023798cc2" # safe to be committed
    
    headers = {
        "Authorization": f"Bearer {NOTION_API_TOKEN}",
        "Content-Type": "application/json",
        "Notion-Version": "2022-06-28"
    }
    
    # First, clear existing content by deleting all blocks
    def clear_page_content():
        # Get all existing blocks
        get_url = f"https://api.notion.com/v1/blocks/{PAGE_ID}/children"
        try:
            response = requests.get(get_url, headers=headers)
            response.raise_for_status()
            existing_blocks = response.json().get("results", [])
            
            # Delete each existing block
            for block in existing_blocks:
                delete_url = f"https://api.notion.com/v1/blocks/{block['id']}"
                delete_response = requests.delete(delete_url, headers=headers)
                delete_response.raise_for_status()
            
            logger.info(f"Cleared {len(existing_blocks)} existing blocks from Notion page")
        except Exception as e:
            logger.error(f"Error clearing Notion page content: {e}")
            raise e

    # Helper function to get growth emoji
    def get_growth_emoji(value):
        return "🟢" if value >= 0 else "🔴"

    # Calculate growth values
    users_growth = metrics['growth']['usersGrowth']
    engagement_growth = metrics['growth']['messagesPerUserGrowth']
    coverage_growth = metrics['growth']['responseCoverageGrowth']

    # NOTE: Looks kinda ugly in the code (a lot of lines), but we are generating content -> pushing it to Notion,
    # so I don't think we can avoid it.
    children = [
        # Current month summary
        {
            "object": "block",
            "type": "heading_2",
            "heading_2": {
                "rich_text": [{"type": "text", "text": {"content": f"📅 {metrics['currentMonth']['month']}"}}]
            }
        },
        # Key metrics as simple paragraphs
        {
            "object": "block",
            "type": "paragraph",
            "paragraph": {
                "rich_text": [{"type": "text", "text": {"content": f"👥 Active Users: {metrics['currentMonth']['activeUsersCount']}"}}]
            }
        },
        {
            "object": "block",
            "type": "paragraph",
            "paragraph": {
                "rich_text": [{"type": "text", "text": {"content": f"💬 Messages per User: {metrics['currentMonth']['messagesPerUser']}"}}]
            }
        },
        {
            "object": "block",
            "type": "paragraph",
            "paragraph": {
                "rich_text": [{"type": "text", "text": {"content": f"🎯 Response Coverage: {metrics['currentMonth']['responseCoverage']}%"}}]
            }
        },
        # Growth section
        {
            "object": "block",
            "type": "heading_2",
            "heading_2": {
                "rich_text": [{"type": "text", "text": {"content": "📈 Month-over-Month Growth"}}]
            }
        },
        {
            "object": "block",
            "type": "paragraph",
            "paragraph": {
                "rich_text": [{"type": "text", "text": {"content": f"👥 Users: {get_growth_emoji(users_growth)} {users_growth:+.1f}%"}}]
            }
        },
        {
            "object": "block",
            "type": "paragraph",
            "paragraph": {
                "rich_text": [{"type": "text", "text": {"content": f"💬 Engagement: {get_growth_emoji(engagement_growth)} {engagement_growth:+.1f}%"}}]
            }
        },
        {
            "object": "block",
            "type": "paragraph",
            "paragraph": {
                "rich_text": [{"type": "text", "text": {"content": f"🎯 Coverage: {get_growth_emoji(coverage_growth)} {coverage_growth:+.1f}%"}}]
            }
        },
        # Historical trends
        {
            "object": "block",
            "type": "heading_2",
            "heading_2": {
                "rich_text": [{"type": "text", "text": {"content": "📊 Historical Trends"}}]
            }
        }
    ]

    if chart_url:
        children.append({
            "object": "block",
            "type": "image",
            "image": {
                "type": "external",
                "external": {"url": chart_url}
            }
        })

    # Footer
    children.extend([
        {
            "object": "block",
            "type": "divider",
            "divider": {}
        },
        {
            "object": "block",
            "type": "paragraph",
            "paragraph": {
                "rich_text": [
                    {"type": "text", "text": {"content": "📅 "}},
                    {"type": "text", "text": {"content": f"Last updated: {datetime.now(timezone.utc).strftime('%b %d, %Y at %I:%M %p UTC')}"}}
                ]
            }
        }
    ])

    # Clear existing content first
    clear_page_content()
    
    # Add new content
    url = f"https://api.notion.com/v1/blocks/{PAGE_ID}/children"
    payload = {"children": children}

    try:
        res = requests.patch(url, headers=headers, json=payload)
        res.raise_for_status()
        logger.info("Successfully updated Notion page with new content")
    except Exception as e:
        logger.error(f"Error updating Notion page: {e}")
        raise e
    return res.json()



@flow(name="yuko_monthly_metrics")
def yuko_monthly_metrics():
    # Objective: Compile monthly stub for Yuko metrics
    logger.info(f"🎬 Starting flow: yuko_monthly_metrics on {CURRENT_ENV}")
    
    # Step 1: Get all Yuko 1-on-1 chatrooms (tags) 
    chatrooms = get_yuko_chatrooms.submit().result()
    
    # Step 2: For the past month, calculate the following metrics
    #  1. Active users (adoption + reach)
    #  2. Messages per active user (depth of engagement)
    #  3. Response Coverage (reliability)
    metrics = calculate_monthly_metrics.submit(chatrooms=chatrooms).result()
    
    # Step 3: Save to MongoDB metrics collection
    metric_id = save_stub.submit(
        collection_name="yukoMetrics",
        source="v1/messages",
        target="stub/yukoMetrics",
        source_total=metrics["currentMonth"]["messagesPerUser"],
        target_total=metrics["currentMonth"]["messagesPerUser"],
        data=metrics,
        status="success"
    ).result()
    
    # Step 4: Generate monthly metric graphs
    plot_bytes = generate_monthly_graphs(metrics) # cannot parallelize this as matplotlib complains with this: NSWindow should only be instantiated on the main thread!
    
    # Step 5: Upload graphs to Cloudinary
    plot_url = upload_graph_to_cloudinary.submit(plot_bytes).result()
    
    # Step 6: Publish to Notion first
    publish_to_notion.submit(metrics, plot_url).result()

    # Step 7: Send monthly report email with link to Notion
    send_monthly_report_email.submit(metrics, plot_url).result()
    
    logger.info("✅ Completed flow: yuko_monthly_metrics")
    return {
        "metrics": metrics,
        "metric_id": metric_id,
        "plot_url": plot_url
    }

def local():
    yuko_monthly_metrics()

if __name__ == "__main__":
    local()
