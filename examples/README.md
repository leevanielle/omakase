# Omakase Examples

This directory contains reference implementations and examples for building data pipelines with Omakase.

## Directory Structure

```
examples/
├── omakase/            # Production flows (reference only)
│   ├── README.md       # Documentation for reference flows
│   └── *.py           # 20+ production flows
└── README.md          # This file
```

## Using Examples

### Copy and Customize

1. Find an example that matches your use case
2. Copy it to `flows/` directory
3. Rename and customize for your needs

```bash
# Copy an example
cp examples/omakase/smoke_test.py flows/my_health_check.py

# Edit and customize
# Then run locally
make run-local flow=my_health_check
```

### Start Fresh

For new flows, use the scaffolding command:

```bash
make new-flow name=my_new_flow
```

This creates a minimal flow template in `flows/my_new_flow.py`.

## Example Categories

| Category | Example | Description |
|----------|---------|-------------|
| **Starter** | `flows/hello_world.py` | Minimal flow structure |
| **ETL** | `flows/etl_example.py` | Extract-Transform-Load pattern |
| **Reference** | `examples/omakase/` | Production patterns |
