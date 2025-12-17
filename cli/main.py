"""
Omakase CLI - Data Engineering Framework

Usage:
    omakase init              # Initialize a new project
    omakase new flow <name>   # Create a new flow
    omakase new task <name>   # Create a new task
    omakase new test <flow>   # Create tests for a flow
    omakase run <flow>        # Run a flow locally
    omakase deploy [flow]     # Deploy flow(s) to Prefect Cloud
    omakase doctor            # Check configuration
    omakase list              # List available flows
"""
import typer
from rich.console import Console
from typing import Optional

from cli.commands import init, new, run, deploy, doctor, modal_cmd

# Create main app
app = typer.Typer(
    name="omakase",
    help="Omakase - Data Engineering Framework CLI",
    add_completion=False,
    no_args_is_help=True,
)

console = Console()

# Add subcommands
app.add_typer(new.app, name="new", help="Create new flows, tasks, or tests")
app.add_typer(modal_cmd.app, name="modal", help="Modal serverless compute commands")


@app.command("init")
def init_cmd(
    skip_prefect: bool = typer.Option(False, "--skip-prefect", help="Skip Prefect Cloud setup"),
    skip_modal: bool = typer.Option(False, "--skip-modal", help="Skip Modal setup"),
):
    """
    Initialize a new Omakase project with interactive setup.

    This wizard will help you configure:
    - MongoDB connection
    - Prefect Cloud (optional)
    - Modal compute (optional)
    - Create your first flow
    """
    init.run_init(skip_prefect=skip_prefect, skip_modal=skip_modal)


@app.command("run")
def run_cmd(
    flow: str = typer.Argument(..., help="Name of the flow to run"),
    env: str = typer.Option("local", "--env", "-e", help="Environment: local, alpha, prod"),
):
    """
    Run a flow locally.

    Example:
        omakase run hello_world
        omakase run my_flow --env alpha
    """
    run.run_flow(flow, env)


@app.command()
def deploy(
    flow: Optional[str] = typer.Argument(None, help="Flow to deploy (omit for all)"),
    env: str = typer.Option("alpha", "--env", "-e", help="Environment: alpha, prod"),
    all_flows: bool = typer.Option(False, "--all", "-a", help="Deploy all flows"),
):
    """
    Deploy flow(s) to Prefect Cloud.

    Example:
        omakase deploy my_flow           # Deploy single flow to alpha
        omakase deploy my_flow --env prod  # Deploy to production
        omakase deploy --all             # Deploy all flows
    """
    deploy.deploy_flow(flow, env, all_flows)


@app.command("doctor")
def doctor_cmd():
    """
    Check your Omakase configuration and connections.

    Validates:
    - Python environment
    - Dependencies
    - .env configuration
    - MongoDB connection
    - Prefect Cloud connection
    - Modal setup
    """
    doctor.run_doctor()


@app.command("list")
def list_flows():
    """
    List all available flows.
    """
    from cli.utils import list_flows as get_flows, console, create_table

    flows = get_flows()

    if not flows:
        console.print("[yellow]No flows found in flows/ directory[/yellow]")
        console.print("Create one with: [bold]omakase new flow my_flow[/bold]")
        return

    table = create_table("Available Flows", ["Flow Name", "File"])
    for flow in flows:
        table.add_row(flow, f"flows/{flow}.py")

    console.print(table)
    console.print(f"\n[dim]Run a flow with: omakase run <flow_name>[/dim]")


@app.command()
def version():
    """Show version information."""
    console.print("[bold]Omakase[/bold] v0.1.0")
    console.print("Data Engineering Framework")


def main():
    """Main entry point."""
    app()


if __name__ == "__main__":
    main()
