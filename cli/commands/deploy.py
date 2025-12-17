"""
omakase deploy - Deploy flows to Prefect Cloud
"""
import os
from pathlib import Path
from typing import Optional

from cli.utils import (
    console,
    get_project_root,
    flow_exists,
    list_flows,
    print_success,
    print_error,
    print_info,
    print_warning,
    run_command,
    ask_confirm,
)


def deploy_flow(flow_name: Optional[str], env: str, all_flows: bool):
    """Deploy flow(s) to Prefect Cloud."""
    project_root = get_project_root()

    # Determine which yaml file to use
    if env == "prod":
        yaml_file = project_root / "prefect-prod.yaml"
    else:
        yaml_file = project_root / "prefect-alpha.yaml"

    if not yaml_file.exists():
        print_error(f"Deployment config not found: {yaml_file}")
        return

    # Check Prefect authentication
    if not check_prefect_auth():
        print_error("Not authenticated with Prefect Cloud")
        console.print()
        console.print("To authenticate, run:")
        console.print("  [cyan]prefect cloud login[/cyan]")
        console.print()
        console.print("Or set PREFECT_API_KEY in your .env file")
        return

    # Deploy all flows
    if all_flows or flow_name is None:
        deploy_all(yaml_file, env)
        return

    # Deploy single flow
    if not flow_exists(flow_name):
        print_error(f"Flow '{flow_name}' not found")
        available = list_flows()
        if available:
            console.print("[dim]Available flows:[/dim]")
            for f in available:
                console.print(f"  - {f}")
        return

    deploy_single(flow_name, yaml_file, env)


def check_prefect_auth() -> bool:
    """Check if authenticated with Prefect Cloud."""
    # Check for API key in environment
    if os.environ.get("PREFECT_API_KEY"):
        return True

    # Check if logged in via CLI
    result = run_command(["prefect", "cloud", "workspace", "ls"], capture=True)
    return result.returncode == 0


def deploy_all(yaml_file: Path, env: str):
    """Deploy all flows."""
    flows = list_flows()

    if not flows:
        print_warning("No flows found to deploy")
        return

    console.print(f"[bold]Deploying {len(flows)} flows to {env}...[/bold]")
    console.print()

    for flow in flows:
        console.print(f"  - {flow}")

    console.print()

    if not ask_confirm("Proceed with deployment?", default=True):
        print_info("Deployment cancelled")
        return

    print_info(f"Deploying all flows using {yaml_file.name}...")
    console.print()

    result = run_command([
        "uv", "run", "prefect", "deploy",
        "--prefect-file", str(yaml_file),
        "--all"
    ])

    if result.returncode == 0:
        console.print()
        print_success(f"All flows deployed to {env}")
        console.print()
        console.print("[dim]Trigger a flow with:[/dim]")
        console.print(f"  prefect deployment run '<flow_name>/<flow_name>_{env}'")
    else:
        console.print()
        print_error("Deployment failed")


def deploy_single(flow_name: str, yaml_file: Path, env: str):
    """Deploy a single flow."""
    deployment_name = f"{flow_name}_{env}"

    print_info(f"Deploying {flow_name} to {env}...")
    console.print()

    result = run_command([
        "uv", "run", "prefect", "deploy",
        "--prefect-file", str(yaml_file),
        "--name", deployment_name
    ])

    if result.returncode == 0:
        console.print()
        print_success(f"Flow {flow_name} deployed to {env}")
        console.print()
        console.print("[dim]Trigger with:[/dim]")
        console.print(f"  prefect deployment run '{flow_name}/{deployment_name}'")
    else:
        console.print()
        print_error(f"Failed to deploy {flow_name}")
        console.print()
        console.print("[dim]Check that the flow is defined in {yaml_file.name}[/dim]")
