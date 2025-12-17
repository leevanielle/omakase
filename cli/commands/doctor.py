"""
omakase doctor - Check configuration and connections
"""
import os
import sys
from pathlib import Path

from cli.utils import (
    console,
    get_project_root,
    get_env_file,
    list_flows,
    print_success,
    print_error,
    print_warning,
    print_info,
    run_command,
    create_table,
)


def run_doctor():
    """Run diagnostic checks on the Omakase installation."""
    console.print("[bold]Omakase Doctor[/bold]")
    console.print("Checking your configuration...\n")

    checks = []

    # 1. Python version
    checks.append(check_python())

    # 2. Dependencies
    checks.append(check_dependencies())

    # 3. Project structure
    checks.append(check_project_structure())

    # 4. Environment file
    checks.append(check_env_file())

    # 5. MongoDB connection
    checks.append(check_mongodb())

    # 6. Prefect connection
    checks.append(check_prefect())

    # 7. Modal setup
    checks.append(check_modal())

    # Summary
    console.print()
    passed = sum(1 for c in checks if c["status"] == "pass")
    warned = sum(1 for c in checks if c["status"] == "warn")
    failed = sum(1 for c in checks if c["status"] == "fail")

    table = create_table("Summary", ["Check", "Status", "Details"])
    for check in checks:
        status_icon = {
            "pass": "[green]PASS[/green]",
            "warn": "[yellow]WARN[/yellow]",
            "fail": "[red]FAIL[/red]",
        }.get(check["status"], check["status"])

        table.add_row(check["name"], status_icon, check.get("details", ""))

    console.print(table)
    console.print()

    if failed > 0:
        print_error(f"{failed} check(s) failed")
        console.print("[dim]Fix the issues above to get started[/dim]")
    elif warned > 0:
        print_warning(f"{warned} warning(s) - optional services not configured")
        print_success(f"{passed} check(s) passed - ready for local development")
    else:
        print_success(f"All {passed} checks passed!")


def check_python() -> dict:
    """Check Python version."""
    version = sys.version_info
    version_str = f"{version.major}.{version.minor}.{version.micro}"

    if version.major == 3 and version.minor >= 12:
        return {
            "name": "Python",
            "status": "pass",
            "details": f"Python {version_str}",
        }
    elif version.major == 3 and version.minor >= 10:
        return {
            "name": "Python",
            "status": "warn",
            "details": f"Python {version_str} (3.12+ recommended)",
        }
    else:
        return {
            "name": "Python",
            "status": "fail",
            "details": f"Python {version_str} (3.12+ required)",
        }


def check_dependencies() -> dict:
    """Check if core dependencies are installed."""
    try:
        import prefect
        import pymongo
        import loguru

        prefect_version = prefect.__version__

        return {
            "name": "Dependencies",
            "status": "pass",
            "details": f"Prefect {prefect_version}",
        }
    except ImportError as e:
        return {
            "name": "Dependencies",
            "status": "fail",
            "details": f"Missing: {e.name}",
        }


def check_project_structure() -> dict:
    """Check project structure."""
    root = get_project_root()
    required = ["flows", "tasks", "utils"]
    missing = []

    for dir_name in required:
        if not (root / dir_name).exists():
            missing.append(dir_name)

    flows = list_flows()

    if missing:
        return {
            "name": "Project Structure",
            "status": "fail",
            "details": f"Missing: {', '.join(missing)}",
        }
    else:
        return {
            "name": "Project Structure",
            "status": "pass",
            "details": f"{len(flows)} flow(s) found",
        }


def check_env_file() -> dict:
    """Check .env file exists and has required vars."""
    env_file = get_env_file()
    project_root = get_project_root()

    # Check if .env is a directory (legacy structure)
    env_dir = project_root / ".env"
    if env_dir.is_dir():
        # Check for alpha.env or prod.env
        alpha_env = env_dir / "alpha.env"
        if alpha_env.exists():
            return {
                "name": ".env File",
                "status": "pass",
                "details": "Using .env/alpha.env",
            }

    if not env_file.exists():
        return {
            "name": ".env File",
            "status": "warn",
            "details": "Not found - run 'omakase init'",
        }

    # Check for required variables
    content = env_file.read_text()
    has_mongodb = "MONGODB_URI=" in content and "MONGODB_URI=\n" not in content

    if has_mongodb:
        return {
            "name": ".env File",
            "status": "pass",
            "details": "Configured",
        }
    else:
        return {
            "name": ".env File",
            "status": "warn",
            "details": "MONGODB_URI not set",
        }


def check_mongodb() -> dict:
    """Check MongoDB connection."""
    try:
        from dotenv import load_dotenv
        load_dotenv()

        uri = os.environ.get("MONGODB_URI") or os.environ.get("DB_URL")

        if not uri:
            return {
                "name": "MongoDB",
                "status": "warn",
                "details": "Not configured",
            }

        from pymongo import MongoClient
        client = MongoClient(uri, serverSelectionTimeoutMS=3000)
        client.admin.command('ping')
        client.close()

        return {
            "name": "MongoDB",
            "status": "pass",
            "details": "Connected",
        }

    except ImportError:
        return {
            "name": "MongoDB",
            "status": "warn",
            "details": "pymongo not installed",
        }
    except Exception as e:
        error_msg = str(e)[:40] + "..." if len(str(e)) > 40 else str(e)
        return {
            "name": "MongoDB",
            "status": "fail",
            "details": f"Connection failed",
        }


def check_prefect() -> dict:
    """Check Prefect Cloud connection."""
    # Check for API key
    api_key = os.environ.get("PREFECT_API_KEY")

    if api_key:
        # Try to verify
        result = run_command(["prefect", "cloud", "workspace", "ls"], capture=True)
        if result.returncode == 0:
            return {
                "name": "Prefect Cloud",
                "status": "pass",
                "details": "Connected",
            }
        else:
            return {
                "name": "Prefect Cloud",
                "status": "warn",
                "details": "API key set but not verified",
            }

    # Check if logged in via CLI
    result = run_command(["prefect", "cloud", "workspace", "ls"], capture=True)
    if result.returncode == 0:
        return {
            "name": "Prefect Cloud",
            "status": "pass",
            "details": "Logged in",
        }

    return {
        "name": "Prefect Cloud",
        "status": "warn",
        "details": "Not configured (optional)",
    }


def check_modal() -> dict:
    """Check Modal setup."""
    result = run_command(["modal", "profile", "current"], capture=True)

    if result.returncode == 0 and result.stdout.strip():
        profile = result.stdout.strip()
        return {
            "name": "Modal",
            "status": "pass",
            "details": f"Profile: {profile}",
        }

    return {
        "name": "Modal",
        "status": "warn",
        "details": "Not configured (optional)",
    }
