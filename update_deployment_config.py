import json
from pathlib import Path

flows_dir = Path("flows")
config_path = Path("deployment_config.json")

if config_path.exists():
    with open(config_path, "r") as f:
        config = json.load(f)
else:
    config = {}

default_cron = "0 0 * * *"
default_env = "omakase_prod"
excluded_keywords = ["__init__", "draft", "test"]

flow_files = [f for f in flows_dir.glob("*.py") if not any(k in f.name for k in excluded_keywords)]

new_entries = {}

for file in flow_files:
    flow_name = file.stem
    if flow_name not in config:
        config[flow_name] = {
            "cron": default_cron,
            "env": default_env
        }
        new_entries[flow_name] = config[flow_name]

with open(config_path, "w") as f:
    json.dump(config, f, indent=2)

print(f"✅ Updated deployment_config.json with {len(new_entries)} new entries.")
