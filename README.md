# Omakase

> お任せ (*omakase*) means "I'll leave it up to you" in Japanese.

**Omakase is a batteries-included framework for building data engineering and AI pipelines.** Think Ruby on Rails, but for data pipelines.

Built on [Prefect](https://prefect.io) for orchestration and [Modal](https://modal.com) for serverless compute, with MongoDB as the default database.

## Features

- **3-minute setup** - Clone, configure, run
- **Flow scaffolding** - `make new-flow name=my_pipeline` creates everything
- **Local-first development** - Run and test locally before deploying
- **One-command deployment** - Push to cloud with `make deploy-all-alpha`
- **Built-in testing** - pytest integration with TDD support
- **Production patterns** - 20+ real-world example flows included

---

## Quick Start (3 minutes)

### 1. Clone and setup

```bash
git clone https://github.com/leevanielle/omakase.git
cd omakase
make setup
```

### 2. Configure your environment

Edit `.env` with your MongoDB connection:

```dotenv
CURRENT_ENV=local
MONGODB_URI=mongodb://localhost:27017
MONGODB_DATABASE=omakase
```

### 3. Run your first flow

```bash
make run-local flow=hello_world
```

That's it! You should see:

```
Starting hello_world flow
Hello, Omakase User!
Letter count: 12
Flow complete! Greeting: 'Hello, Omakase User!' (12 letters)
```

---

## Creating Your Own Flows

### Scaffold a new flow

```bash
make new-flow name=my_pipeline
```

This creates `flows/my_pipeline.py` with a working template:

```python
from loguru import logger
from prefect import task
from utils.flow_utils import flow

@task(name="my_task", cache_policy=None)
def my_task():
    logger.info("Task running!")
    return {"status": "success"}

@flow(name="my_pipeline")
def my_pipeline():
    result = my_task.submit().result()
    return result

if __name__ == "__main__":
    my_pipeline()
```

### Run locally

```bash
make run-local flow=my_pipeline
```

### Deploy to cloud

```bash
# First, login to Prefect Cloud
uvx prefect-cloud login

# Deploy
make deploy-single-alpha flow=my_pipeline
```

---

## Project Structure

```
omakase/
├── flows/                  # Your flows go here
│   ├── hello_world.py      # Starter flow
│   ├── etl_example.py      # ETL pattern example
│   └── modal_example.py    # Modal compute example
├── tasks/                  # Reusable task modules
│   ├── mongodb_client.py   # MongoDB connection
│   ├── modal_compute.py    # Modal serverless functions
│   ├── email_client.py     # SendGrid emails
│   └── ...
├── cli/                    # CLI tool
│   ├── main.py             # Entry point
│   └── commands/           # CLI commands
├── utils/                  # Helper utilities
├── tests/                  # Test suite
├── examples/               # Reference implementations
│   └── omakase/            # 20+ production flows
├── templates/              # Flow templates
├── .env.example            # Configuration template
├── makefile                # Make commands
└── README.md
```

---

## Configuration

Omakase uses a simple `.env` file for local development:

```dotenv
# Required
CURRENT_ENV=local
MONGODB_URI=mongodb://localhost:27017
MONGODB_DATABASE=omakase

# Optional - for Prefect Cloud deployment
PREFECT_API_KEY=pnu_xxx
PREFECT_WORKSPACE=your-account/your-workspace

# Optional - for AI flows
OPENAI_API_KEY=sk-xxx

# Optional - for email notifications
SENDGRID_API_KEY=SG.xxx
```

See `.env.example` for all available options.

### Configuration priority

1. `.env` file (local development)
2. Environment variables (CI/CD)
3. Prefect Cloud variables (deployed flows)

---

## CLI Tool

Omakase includes a powerful CLI for managing your pipelines:

```bash
omakase --help              # Show all commands
omakase init                # Interactive setup wizard
omakase new flow <name>     # Create new flow + tests
omakase new task <name>     # Create reusable task
omakase run <flow>          # Run flow locally
omakase deploy <flow>       # Deploy to Prefect Cloud
omakase doctor              # Check configuration
omakase list                # List available flows
omakase modal status        # Check Modal setup
omakase modal deploy        # Deploy Modal functions
```

### Makefile Commands (Alternative)

```bash
# Setup & Info
make setup              # First-time setup
make doctor             # Check configuration
make help               # Show all commands

# Development
make new-flow name=xxx  # Create new flow
make delete-flow name=xxx
make run-local flow=xxx # Run with .env
make test               # Run tests

# Deployment (requires Prefect Cloud)
make deploy-all-alpha   # Deploy all flows
make deploy-single-alpha flow=xxx
make run-remote-alpha flow=xxx  # Trigger on cloud
```

---

## Using MongoDB

```python
from tasks.mongodb_client import MongoDBClientManager

with MongoDBClientManager() as dbs:
    # Access your database
    collection = dbs["v1"]["users"]

    # Query
    user = collection.find_one({"email": "test@example.com"})

    # Insert
    collection.insert_one({"name": "New User"})
```

---

## Sending Emails

```python
from tasks.email_client import send_emails

send_emails.submit(
    subject="Pipeline Complete",
    recipients=["you@example.com"],
    html="<h1>Success!</h1><p>Your pipeline finished.</p>"
)
```

---

## Testing

Create tests in `tests/flows/`:

```python
# tests/flows/test_my_pipeline.py
import pytest
from flows.my_pipeline import my_task

def test_my_task():
    result = my_task.fn()  # .fn() runs task without Prefect
    assert result["status"] == "success"
```

Run tests:

```bash
make test
```

---

## Using Modal for Serverless Compute

Modal provides serverless GPU/CPU compute for heavy workloads. Use it for:
- Heavy data processing (pandas, polars on large datasets)
- ML inference (embeddings, classification, summarization)
- Batch LLM processing

### Setup Modal

```bash
omakase modal setup    # Opens browser for auth
omakase modal status   # Check configuration
omakase modal deploy   # Deploy functions to Modal
```

### Use Modal in Flows

```python
from tasks.modal_compute import process_dataframe, generate_embeddings

# Process data on Modal (serverless CPU)
@task
def heavy_processing(data: dict):
    return process_dataframe.remote(data, operations=["clean", "normalize"])

# Generate embeddings on Modal (serverless GPU)
@task
def create_embeddings(texts: list[str]):
    return generate_embeddings.remote(texts)
```

### Available Modal Functions

| Function | Description | Hardware |
|----------|-------------|----------|
| `process_dataframe` | Clean, normalize, aggregate data | CPU |
| `process_large_csv` | Process large CSV files in chunks | CPU |
| `transform_with_polars` | SQL queries on Polars DataFrames | CPU |
| `generate_embeddings` | Text embeddings with sentence-transformers | GPU (T4) |
| `classify_texts` | Zero-shot text classification | GPU (T4) |
| `summarize_texts` | Text summarization with BART | GPU (T4) |
| `llm_batch_process` | Batch OpenAI API calls | CPU |

### Example Flow

See `flows/modal_example.py` for a complete example:

```bash
omakase run modal_example
```

---

## Deployment to Prefect Cloud

### 1. Login to Prefect Cloud

```bash
uvx prefect-cloud login
```

### 2. Set your workspace

Add to `.env`:

```dotenv
PREFECT_API_KEY=pnu_xxx
PREFECT_WORKSPACE=your-account/your-workspace
```

### 3. Deploy

```bash
make deploy-all-alpha
```

### 4. Trigger remotely

```bash
make run-remote-alpha flow=my_pipeline
```

---

## Examples

The `examples/omakase/` directory contains 20+ production flows:

| Flow | Description |
|------|-------------|
| `smoke_test.py` | Health check with email notification |
| `time_trackers_import.py` | CSV import with AI validation |
| `notification_summarizer.py` | Daily digest aggregation |
| `user_resync.py` | Database synchronization |
| `activity_metrics.py` | Analytics calculation |

These are reference implementations showing real-world patterns.

---

## License

Apache 2.0 - see [LICENSE](LICENSE)

---

## Contributing

1. Fork the repo
2. Create a feature branch
3. Make your changes
4. Run tests: `make test`
5. Submit a PR

---

## Support

- GitHub Issues: [github.com/leevanielle/omakase/issues](https://github.com/leevanielle/omakase/issues)
- Documentation: See `examples/` for patterns
