#!/usr/bin/env python3
"""
Script to automatically remove a flow from prefect-alpha.yaml and prefect-prod.yaml
Usage: python utils/remove_flow_from_prefect.py <flow_name>
"""

import sys
import re
from pathlib import Path

def remove_flow_from_yaml_file(yaml_path: Path, flow_name: str, environment: str):
    """Remove a flow from a specific YAML file"""
    
    if not yaml_path.exists():
        print(f"❌ Error: {yaml_path} not found")
        return False
    
    # Read the current YAML file
    with open(yaml_path, 'r') as f:
        content = f.read()
    
    # Check if flow exists
    flow_pattern = f"{flow_name}_{environment}"
    if flow_pattern not in content:
        print(f"⚠️  Flow {flow_pattern} not found in {yaml_path}")
        return False
    
    # Remove deployment (including all newlines)
    pattern = rf'- name: {re.escape(flow_pattern)}.*?(?=\n- name:|\n#|\Z)'
    match = re.search(pattern, content, re.DOTALL)
    if match:
        # Remove the deployment and any trailing newlines
        start = match.start()
        end = match.end()
        # Remove trailing newlines after the deployment
        while end < len(content) and content[end] in '\n\r':
            end += 1
        content = content[:start] + content[end:]
        print(f"✅ Removed {flow_pattern} from {yaml_path}")
    
    # Write the updated content back to the file
    with open(yaml_path, 'w') as f:
        f.write(content)
    
    return True

def remove_flow_from_prefect_yaml(flow_name: str):
    """Remove a flow from both prefect-alpha.yaml and prefect-prod.yaml"""
    
    alpha_path = Path("prefect-alpha.yaml")
    prod_path = Path("prefect-prod.yaml")
    
    # Check if both files exist
    if not alpha_path.exists() and not prod_path.exists():
        print("❌ Error: Neither prefect-alpha.yaml nor prefect-prod.yaml found")
        return False
    
    success = True
    
    # Remove from alpha file
    if alpha_path.exists():
        success &= remove_flow_from_yaml_file(alpha_path, flow_name, "alpha")
    
    # Remove from prod file
    if prod_path.exists():
        success &= remove_flow_from_yaml_file(prod_path, flow_name, "prod")
    
    if success:
        print(f"✅ Successfully removed {flow_name} from prefect YAML files")
    
    return success

def main():
    if len(sys.argv) != 2:
        print("❌ Error: Flow name is required")
        print("Usage: python utils/remove_flow_from_prefect.py <flow_name>")
        sys.exit(1)
    
    flow_name = sys.argv[1]
    
    # Validate flow name (basic validation)
    if not re.match(r'^[a-z][a-z0-9_]*$', flow_name):
        print("❌ Error: Flow name must be lowercase, start with a letter, and contain only letters, numbers, and underscores")
        sys.exit(1)
    
    success = remove_flow_from_prefect_yaml(flow_name)
    sys.exit(0 if success else 1)

if __name__ == "__main__":
    main()
