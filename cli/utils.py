"""
CLI Utility Functions
"""
import os
import sys
import subprocess
from pathlib import Path
from typing import Optional

# Rich for beautiful output
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.prompt import Prompt, Confirm
from rich import print as rprint

console = Console()


def get_project_root() -> Path:
    """Get the project root directory."""
    # Start from current directory and look for pyproject.toml
    current = Path.cwd()
    while current != current.parent:
        if (current / "pyproject.toml").exists():
            return current
        current = current.parent
    # If not found, use current directory
    return Path.cwd()


def get_flows_dir() -> Path:
    """Get the flows directory."""
    return get_project_root() / "flows"


def get_tests_dir() -> Path:
    """Get the tests directory."""
    return get_project_root() / "tests"


def get_env_file() -> Path:
    """Get the .env file path (root level .env file, not .env directory)."""
    root = get_project_root()
    env_path = root / ".env"

    # If .env is a directory (legacy structure), use .env.local or create at root
    if env_path.is_dir():
        # Check for .env.local file
        local_env = root / ".env.local"
        if local_env.exists():
            return local_env
        return local_env  # Will create here

    return env_path


def get_env_example_file() -> Path:
    """Get the .env.example file path."""
    return get_project_root() / ".env.example"


def list_flows() -> list[str]:
    """List all available flows."""
    flows_dir = get_flows_dir()
    if not flows_dir.exists():
        return []

    flows = []
    for f in flows_dir.glob("*.py"):
        if f.name != "__init__.py":
            flows.append(f.stem)
    return sorted(flows)


def flow_exists(name: str) -> bool:
    """Check if a flow exists."""
    return (get_flows_dir() / f"{name}.py").exists()


def run_command(cmd: list[str], capture: bool = False, env: dict = None) -> subprocess.CompletedProcess:
    """Run a shell command."""
    full_env = os.environ.copy()
    if env:
        full_env.update(env)

    if capture:
        return subprocess.run(cmd, capture_output=True, text=True, env=full_env)
    else:
        return subprocess.run(cmd, env=full_env)


def print_success(message: str):
    """Print a success message."""
    console.print(f"[green]✓[/green] {message}")


def print_error(message: str):
    """Print an error message."""
    console.print(f"[red]✗[/red] {message}")


def print_warning(message: str):
    """Print a warning message."""
    console.print(f"[yellow]![/yellow] {message}")


def print_info(message: str):
    """Print an info message."""
    console.print(f"[blue]→[/blue] {message}")


def print_header(title: str):
    """Print a header."""
    console.print(Panel(title, style="bold blue"))


def ask_text(prompt: str, default: str = None) -> str:
    """Ask for text input."""
    return Prompt.ask(prompt, default=default)


def ask_confirm(prompt: str, default: bool = True) -> bool:
    """Ask for confirmation."""
    return Confirm.ask(prompt, default=default)


def create_table(title: str, columns: list[str]) -> Table:
    """Create a rich table."""
    table = Table(title=title)
    for col in columns:
        table.add_column(col)
    return table
