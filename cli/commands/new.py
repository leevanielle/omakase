"""
omakase new - Create new flows, tasks, and tests
"""
import typer
from pathlib import Path

from cli.utils import (
    console,
    get_project_root,
    get_flows_dir,
    get_tests_dir,
    flow_exists,
    print_success,
    print_error,
    print_info,
    run_command,
)

app = typer.Typer(help="Create new flows, tasks, or tests")


@app.command("flow")
def new_flow(
    name: str = typer.Argument(..., help="Name of the flow to create"),
    no_test: bool = typer.Option(False, "--no-test", help="Don't create test file"),
    no_deploy: bool = typer.Option(False, "--no-deploy", help="Don't add to prefect.yaml"),
):
    """
    Create a new flow from template.

    Example:
        omakase new flow my_pipeline
        omakase new flow etl_job --no-test
    """
    if flow_exists(name):
        print_error(f"Flow '{name}' already exists at flows/{name}.py")
        raise typer.Exit(1)

    # Create the flow
    create_flow(name, skip_prefect_yaml=no_deploy)
    print_success(f"Created flows/{name}.py")

    # Create test file
    if not no_test:
        create_test_for_flow(name)
        print_success(f"Created tests/flows/test_{name}.py")

    # Add to prefect.yaml
    if not no_deploy:
        add_to_prefect_yaml(name)
        print_success("Added to prefect-alpha.yaml and prefect-prod.yaml")

    # Show next steps
    console.print()
    console.print("[bold]Next steps:[/bold]")
    console.print(f"  1. Edit your flow:    [cyan]flows/{name}.py[/cyan]")
    console.print(f"  2. Run locally:       [cyan]omakase run {name}[/cyan]")
    console.print(f"  3. Run tests:         [cyan]pytest tests/flows/test_{name}.py[/cyan]")
    if not no_deploy:
        console.print(f"  4. Deploy:            [cyan]omakase deploy {name}[/cyan]")


@app.command("task")
def new_task(
    name: str = typer.Argument(..., help="Name of the task to create"),
):
    """
    Create a new reusable task module.

    Example:
        omakase new task data_validator
    """
    tasks_dir = get_project_root() / "tasks"
    task_file = tasks_dir / f"{name}.py"

    if task_file.exists():
        print_error(f"Task '{name}' already exists at tasks/{name}.py")
        raise typer.Exit(1)

    create_task(name)
    print_success(f"Created tasks/{name}.py")

    console.print()
    console.print("[bold]Next steps:[/bold]")
    console.print(f"  1. Edit your task:    [cyan]tasks/{name}.py[/cyan]")
    console.print(f"  2. Import in a flow:  [cyan]from tasks.{name} import {name}_task[/cyan]")


@app.command("test")
def new_test(
    flow: str = typer.Argument(..., help="Name of the flow to create tests for"),
):
    """
    Create a test file for an existing flow.

    Example:
        omakase new test my_pipeline
    """
    if not flow_exists(flow):
        print_error(f"Flow '{flow}' does not exist")
        print_info("Create it first with: omakase new flow {flow}")
        raise typer.Exit(1)

    test_file = get_tests_dir() / "flows" / f"test_{flow}.py"
    if test_file.exists():
        print_error(f"Test file already exists: tests/flows/test_{flow}.py")
        raise typer.Exit(1)

    create_test_for_flow(flow)
    print_success(f"Created tests/flows/test_{flow}.py")

    console.print()
    console.print("[bold]Next steps:[/bold]")
    console.print(f"  1. Edit tests:    [cyan]tests/flows/test_{flow}.py[/cyan]")
    console.print(f"  2. Run tests:     [cyan]pytest tests/flows/test_{flow}.py -v[/cyan]")


def create_flow(name: str, skip_prefect_yaml: bool = False):
    """Create a flow file from template."""
    flows_dir = get_flows_dir()
    flows_dir.mkdir(exist_ok=True)

    template_file = get_project_root() / "templates" / "flow_template.txt"

    if template_file.exists():
        template = template_file.read_text()
        content = template.replace("<name_of_function>", name)
    else:
        # Fallback template
        content = f'''"""
{name} - Flow description here

Run locally: omakase run {name}
Deploy: omakase deploy {name}
"""
from loguru import logger
from prefect import task
from utils.flow_utils import flow
from tasks.manage_envs import get_env

CURRENT_ENV = get_env('CURRENT_ENV', 'local')


@task(name="{name}_task", cache_policy=None)
def {name}_task():
    """Your task logic here."""
    logger.info(f"Running {name}_task in {{CURRENT_ENV}}")
    return {{"status": "success"}}


@flow(name="{name}")
def {name}():
    """Main flow."""
    logger.info(f"Starting {name} flow")
    result = {name}_task.submit().result()
    logger.info(f"Flow complete: {{result}}")
    return result


if __name__ == "__main__":
    {name}()
'''

    flow_file = flows_dir / f"{name}.py"
    flow_file.write_text(content)


def create_task(name: str):
    """Create a reusable task module."""
    tasks_dir = get_project_root() / "tasks"
    task_file = tasks_dir / f"{name}.py"

    content = f'''"""
{name} - Reusable task module

Usage:
    from tasks.{name} import {name}_task

    result = {name}_task.submit(data).result()
"""
from loguru import logger
from prefect import task


@task(name="{name}", cache_policy=None)
def {name}_task(data: dict = None):
    """
    {name} task.

    Args:
        data: Input data to process

    Returns:
        Processed result
    """
    logger.info(f"Running {name}_task")

    if data is None:
        data = {{}}

    # TODO: Add your task logic here
    result = {{
        "status": "success",
        "input": data,
    }}

    logger.info(f"Task complete: {{result}}")
    return result


# Utility functions for this task module
def helper_function():
    """Helper function for {name}."""
    pass
'''

    task_file.write_text(content)


def create_test_for_flow(flow_name: str):
    """Create a test file for a flow."""
    tests_dir = get_tests_dir() / "flows"
    tests_dir.mkdir(parents=True, exist_ok=True)

    test_file = tests_dir / f"test_{flow_name}.py"

    content = f'''"""
Tests for {flow_name} flow

Run with: pytest tests/flows/test_{flow_name}.py -v
"""
import pytest
from unittest.mock import patch, MagicMock


class Test{flow_name.title().replace("_", "")}Flow:
    """Tests for {flow_name} flow."""

    def test_task_runs_successfully(self):
        """Test that the main task completes without errors."""
        from flows.{flow_name} import {flow_name}_task

        # Run task directly (without Prefect orchestration)
        result = {flow_name}_task.fn()

        assert result is not None
        assert result.get("status") == "success"

    def test_flow_runs_successfully(self):
        """Test that the flow completes without errors."""
        from flows.{flow_name} import {flow_name}

        # Run flow
        result = {flow_name}()

        assert result is not None

    @pytest.fixture
    def mock_mongodb(self):
        """Mock MongoDB connection."""
        with patch("tasks.mongodb_client.MongoDBClientManager") as mock:
            mock_client = MagicMock()
            mock.__enter__ = MagicMock(return_value=mock_client)
            mock.__exit__ = MagicMock(return_value=False)
            yield mock

    # Add more tests as needed:
    #
    # def test_handles_empty_input(self):
    #     """Test behavior with empty input."""
    #     pass
    #
    # def test_handles_invalid_data(self):
    #     """Test error handling for invalid data."""
    #     pass
'''

    test_file.write_text(content)


def add_to_prefect_yaml(flow_name: str):
    """Add flow to prefect-alpha.yaml and prefect-prod.yaml."""
    project_root = get_project_root()
    utils_dir = project_root / "utils"

    add_flow_script = utils_dir / "add_flow_to_prefect.py"

    if add_flow_script.exists():
        # Use existing script
        result = run_command(
            ["uv", "run", "python", str(add_flow_script), flow_name],
            capture=True
        )
        if result.returncode != 0:
            print_info("Note: Could not add to prefect.yaml automatically")
    else:
        print_info("Note: utils/add_flow_to_prefect.py not found - add flow to prefect.yaml manually")
