#!/usr/bin/env python3
"""
Script to automatically add a new flow to prefect-alpha.yaml and prefect-prod.yaml
Usage: python utils/add_flow_to_prefect.py <flow_name>
"""

import sys
import re
from pathlib import Path

def add_flow_to_prefect_files(flow_name: str):
    """Add a new flow to both prefect-alpha.yaml and prefect-prod.yaml"""
    
    # Check if both files exist
    prod_yaml_path = Path("prefect-prod.yaml")
    alpha_yaml_path = Path("prefect-alpha.yaml")
    
    if not prod_yaml_path.exists():
        print(f"❌ Error: {prod_yaml_path} not found")
        return False
    
    if not alpha_yaml_path.exists():
        print(f"❌ Error: {alpha_yaml_path} not found")
        return False
    
    # Check if flow already exists in either file
    with open(prod_yaml_path, 'r') as f:
        prod_content = f.read()
    
    with open(alpha_yaml_path, 'r') as f:
        alpha_content = f.read()
    
    if f"{flow_name}_prod" in prod_content:
        print(f"⚠️  Flow {flow_name}_prod already exists in prefect-prod.yaml")
        return False
    
    if f"{flow_name}_alpha" in alpha_content:
        print(f"⚠️  Flow {flow_name}_alpha already exists in prefect-alpha.yaml")
        return False
    
    # Create the production deployment block
    prod_deployment = f"""
- name: {flow_name}_prod
  entrypoint: flows.{flow_name}:{flow_name}
  work_pool: *omakase-prod
  parameters: {{}}
  concurrency_limit:
  description: {flow_name.replace('_', ' ').title()} flow for production environment
  version:
  tags: []
  schedules: []
"""
    
    # Create the alpha deployment block
    alpha_deployment = f"""
- name: {flow_name}_alpha
  entrypoint: flows.{flow_name}:{flow_name}
  work_pool: *omakase-alpha
  parameters: {{}}
  concurrency_limit:
  description: {flow_name.replace('_', ' ').title()} flow for alpha environment
  version:
  tags: []
  schedules: []
"""
    
    # Add to production file
    success_prod = add_deployment_to_file(prod_yaml_path, prod_content, prod_deployment, "prod")
    
    # Add to alpha file
    success_alpha = add_deployment_to_file(alpha_yaml_path, alpha_content, alpha_deployment, "alpha")
    
    if success_prod and success_alpha:
        print(f"✅ Successfully added {flow_name} to both prefect files")
        print(f"   - Production deployment: {flow_name}_prod (in prefect-prod.yaml)")
        print(f"   - Alpha deployment: {flow_name}_alpha (in prefect-alpha.yaml)")
        print(f"   - Both deployments have no schedule (schedules: [])")
        print(f"   - You can add schedules later using: make update-schedule DEPLOYMENT={flow_name}_prod CRON=\"0 0 * * *\"")
        return True
    else:
        print(f"❌ Failed to add {flow_name} to one or both prefect files")
        return False

def add_deployment_to_file(file_path: Path, content: str, deployment: str, env_type: str):
    """Add a deployment to a specific prefect yaml file"""
    
    # Find the last deployment entry to append after it
    deployments = re.findall(r'- name: \w+_' + env_type, content)
    
    if deployments:
        # Find the end of the last deployment
        last_deployment_name = deployments[-1].replace('- name: ', '')
        last_deployment_pattern = rf'- name: {re.escape(last_deployment_name)}.*?(?=\n- name:|\n#|\Z)'
        last_deployment_match = re.search(last_deployment_pattern, content, re.DOTALL)
        
        if last_deployment_match:
            # Insert after the last deployment
            insertion_point = last_deployment_match.end()
            new_content = content[:insertion_point] + deployment + content[insertion_point:]
        else:
            # Fallback: append to the end
            new_content = content + deployment
    else:
        # No deployments found, append to end
        new_content = content + deployment
    
    # Write the updated content back to the file
    try:
        with open(file_path, 'w') as f:
            f.write(new_content)
        return True
    except Exception as e:
        print(f"❌ Error writing to {file_path}: {e}")
        return False

def main():
    if len(sys.argv) != 2:
        print("❌ Error: Flow name is required")
        print("Usage: python utils/add_flow_to_prefect.py <flow_name>")
        sys.exit(1)
    
    flow_name = sys.argv[1]
    
    # Validate flow name (basic validation)
    if not re.match(r'^[a-z][a-z0-9_]*$', flow_name):
        print("❌ Error: Flow name must be lowercase, start with a letter, and contain only letters, numbers, and underscores")
        sys.exit(1)
    
    success = add_flow_to_prefect_files(flow_name)
    sys.exit(0 if success else 1)

if __name__ == "__main__":
    main()
