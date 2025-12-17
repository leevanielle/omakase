"""
omakase run - Run flows locally
"""
import os
import sys
from pathlib import Path

from cli.utils import (
    console,
    get_project_root,
    get_flows_dir,
    get_env_file,
    flow_exists,
    list_flows,
    print_success,
    print_error,
    print_info,
    print_warning,
    run_command,
)


def run_flow(flow_name: str, env: str = "local"):
    """Run a flow locally."""
    # Validate flow exists
    if not flow_exists(flow_name):
        print_error(f"Flow '{flow_name}' not found")
        console.print()
        available = list_flows()
        if available:
            console.print("[dim]Available flows:[/dim]")
            for f in available:
                console.print(f"  - {f}")
        else:
            console.print("[dim]No flows found. Create one with:[/dim]")
            console.print("  omakase new flow my_flow")
        return

    # Determine env file
    project_root = get_project_root()
    env_file = get_env_file_for_env(env, project_root)

    if not env_file.exists():
        print_warning(f"Environment file not found: {env_file}")
        if env == "local":
            print_info("Run 'omakase init' to create .env file")
        return

    # Build command
    flow_file = get_flows_dir() / f"{flow_name}.py"

    print_info(f"Running {flow_name} with {env} environment...")
    console.print()

    # Set up environment
    env_vars = os.environ.copy()
    env_vars["PYTHONPATH"] = str(project_root)

    # Note: Prefect 3.x requires a server (cloud or local).
    # For truly offline local runs, users need to run `prefect server start`
    # or be connected to Prefect Cloud.

    # Load env file
    load_env_file(env_file, env_vars)

    # Run the flow
    try:
        result = run_command(
            ["uv", "run", "python", str(flow_file)],
            env=env_vars
        )

        if result.returncode == 0:
            console.print()
            print_success(f"Flow {flow_name} completed successfully")
        else:
            console.print()
            print_error(f"Flow {flow_name} failed with exit code {result.returncode}")

    except KeyboardInterrupt:
        console.print()
        print_warning("Flow interrupted by user")
    except Exception as e:
        print_error(f"Error running flow: {e}")


def get_env_file_for_env(env: str, project_root: Path) -> Path:
    """Get the appropriate env file for the environment."""
    env_path = project_root / ".env"

    # Handle case where .env is a directory (legacy structure)
    if env_path.is_dir():
        if env == "local":
            # For local, check .env.local first, then .env/alpha.env as fallback
            local_env = project_root / ".env.local"
            if local_env.exists():
                return local_env
            return env_path / "alpha.env"  # Fallback to alpha for local
        elif env == "alpha":
            return env_path / "alpha.env"
        elif env == "prod":
            return env_path / "prod.env"
        else:
            return env_path / f"{env}.env"
    else:
        # .env is a file (standard structure)
        if env == "local":
            return env_path
        elif env in ("alpha", "prod"):
            # Check for .env.alpha, .env.prod
            specific = project_root / f".env.{env}"
            if specific.exists():
                return specific
            return env_path
        else:
            return project_root / f".env.{env}"


def load_env_file(env_file: Path, env_vars: dict):
    """Load environment variables from a file."""
    if not env_file.exists():
        return

    with open(env_file) as f:
        for line in f:
            line = line.strip()
            # Skip empty lines and comments
            if not line or line.startswith("#"):
                continue
            # Parse key=value
            if "=" in line:
                key, _, value = line.partition("=")
                key = key.strip()
                value = value.strip()
                # Remove quotes
                if value.startswith('"') and value.endswith('"'):
                    value = value[1:-1]
                elif value.startswith("'") and value.endswith("'"):
                    value = value[1:-1]
                env_vars[key] = value
