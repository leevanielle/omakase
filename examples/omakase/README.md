# Omakase Reference Flows

These flows are production-ready examples that serve as **reference implementations** showing real-world usage patterns.

> **Note:** These flows may depend on internal APIs and services. They demonstrate advanced patterns that you can adapt to your needs.

## Flows Overview

| Flow | Description | Pattern Demonstrated |
|------|-------------|---------------------|
| `smoke_test.py` | Health check with email notification | Email sending, MongoDB connection test |
| `time_trackers_import.py` | CSV import with AI validation | LLM integration, file processing, error handling |
| `time_trackers_export.py` | Export data to CSV | Data export, email attachments |
| `notification_summarizer.py` | Daily notification digest | Scheduled jobs, aggregation |
| `user_resync.py` | Sync user data across systems | Database sync patterns |
| `activity_metrics.py` | Calculate user activity metrics | Analytics, reporting |
| `consultant_metrics.py` | Generate consultant reports | Complex aggregations |
| `yuko_monthly_metrics.py` | Monthly AI assistant metrics | Scheduled reporting |
| `posthog_to_notion.py` | Sync analytics to Notion | External API integration |
| `sync_projects_networks.py` | Sync to graph database | Neo4j integration |
| `sync_tags_networks.py` | Sync tags to graph database | Neo4j integration |

## Key Patterns to Learn

### 1. Flow Structure
```python
from utils.flow_utils import flow
from prefect import task
from tasks.manage_envs import get_omakase_env

@task(name="my_task", cache_policy=None)
def my_task():
    # Task logic
    pass

@flow(name="my_flow")
def my_flow():
    future = my_task.submit()
    return future.result()
```

### 2. MongoDB Integration
See `user_resync.py` for comprehensive MongoDB patterns.

### 3. Email Notifications
See `smoke_test.py` for email sending patterns.

### 4. LLM Integration
See `time_trackers_import.py` for AI validation patterns.

### 5. Scheduled Jobs
See `notification_summarizer.py` for cron-scheduled flows.

## Using These as Templates

1. Copy a flow that matches your use case
2. Remove any internal imports
3. Replace internal API calls with your own
4. Update the flow name and logic
