"""
omakase modal - Modal compute management commands
"""
import typer
from typing import Optional

from cli.utils import (
    console,
    get_project_root,
    print_success,
    print_error,
    print_info,
    print_warning,
    run_command,
    ask_confirm,
)

app = typer.Typer(help="Modal serverless compute commands")


@app.command("setup")
def modal_setup():
    """
    Set up Modal authentication.

    This runs 'modal setup' which opens a browser for authentication.
    """
    print_info("Setting up Modal authentication...")
    console.print("[dim]This will open a browser window for authentication.[/dim]")
    console.print()

    result = run_command(["uv", "run", "modal", "setup"])

    if result.returncode == 0:
        print_success("Modal setup complete!")
        console.print()
        console.print("[bold]Next steps:[/bold]")
        console.print("  1. Test Modal: [cyan]omakase modal test[/cyan]")
        console.print("  2. Deploy app: [cyan]omakase modal deploy[/cyan]")
    else:
        print_error("Modal setup failed")


@app.command("status")
def modal_status():
    """
    Check Modal configuration status.
    """
    print_info("Checking Modal status...")
    console.print()

    # Check profile
    result = run_command(["uv", "run", "modal", "profile", "current"], capture=True)
    if result.returncode == 0:
        profile = result.stdout.strip()
        print_success(f"Modal profile: {profile}")
    else:
        print_warning("Modal not configured - run 'omakase modal setup'")
        return

    # Check apps
    console.print()
    console.print("[bold]Modal Apps:[/bold]")
    run_command(["uv", "run", "modal", "app", "list"])


@app.command("test")
def modal_test():
    """
    Run a quick test of Modal compute.

    This deploys and runs a simple function to verify Modal is working.
    """
    print_info("Testing Modal compute...")
    console.print()

    # Create a simple test script
    test_script = '''
import modal

app = modal.App("omakase-test")

@app.function()
def hello():
    return "Hello from Modal!"

if __name__ == "__main__":
    with app.run():
        result = hello.remote()
        print(f"Modal returned: {result}")
'''

    # Write temp file
    import tempfile
    import os

    with tempfile.NamedTemporaryFile(mode='w', suffix='.py', delete=False) as f:
        f.write(test_script)
        temp_path = f.name

    try:
        result = run_command(["uv", "run", "python", temp_path])
        if result.returncode == 0:
            console.print()
            print_success("Modal is working correctly!")
        else:
            print_error("Modal test failed")
    finally:
        os.unlink(temp_path)


@app.command("deploy")
def modal_deploy(
    app_name: str = typer.Option("omakase", "--app", "-a", help="App name to deploy"),
):
    """
    Deploy Modal functions to the cloud.

    This makes the Modal functions available for remote calls.
    """
    print_info(f"Deploying Modal app '{app_name}'...")

    project_root = get_project_root()
    modal_file = project_root / "tasks" / "modal_compute.py"

    if not modal_file.exists():
        print_error(f"Modal compute file not found: {modal_file}")
        return

    result = run_command([
        "uv", "run", "modal", "deploy",
        str(modal_file),
    ])

    if result.returncode == 0:
        console.print()
        print_success(f"Modal app '{app_name}' deployed!")
        console.print()
        console.print("[bold]Your Modal functions are now available:[/bold]")
        console.print("  - process_dataframe")
        console.print("  - process_large_csv")
        console.print("  - transform_with_polars")
        console.print("  - generate_embeddings (GPU)")
        console.print("  - classify_texts (GPU)")
        console.print("  - summarize_texts (GPU)")
        console.print("  - llm_batch_process")
    else:
        print_error("Modal deployment failed")


@app.command("logs")
def modal_logs(
    app_name: str = typer.Option("omakase", "--app", "-a", help="App name"),
):
    """
    View Modal app logs.
    """
    print_info(f"Fetching logs for Modal app '{app_name}'...")
    console.print()

    run_command(["uv", "run", "modal", "app", "logs", app_name])


@app.command("shell")
def modal_shell():
    """
    Open an interactive Modal shell.

    This opens a Python shell with Modal functions available.
    """
    print_info("Opening Modal shell...")
    console.print("[dim]Type 'exit()' to quit[/dim]")
    console.print()

    run_command(["uv", "run", "modal", "shell"])


@app.command("secret")
def modal_secret(
    name: str = typer.Argument(..., help="Secret name (e.g., 'openai-secret')"),
    key: str = typer.Option(None, "--key", "-k", help="Environment variable name"),
    value: str = typer.Option(None, "--value", "-v", help="Secret value"),
):
    """
    Create or update a Modal secret.

    Example:
        omakase modal secret openai-secret --key OPENAI_API_KEY --value sk-xxx
    """
    if key and value:
        print_info(f"Creating Modal secret '{name}'...")

        result = run_command([
            "uv", "run", "modal", "secret", "create",
            name,
            f"{key}={value}",
        ], capture=True)

        if result.returncode == 0:
            print_success(f"Secret '{name}' created!")
        else:
            # Try update if create fails
            result = run_command([
                "uv", "run", "modal", "secret", "set",
                name,
                f"{key}={value}",
            ])
            if result.returncode == 0:
                print_success(f"Secret '{name}' updated!")
            else:
                print_error("Failed to create/update secret")
    else:
        # List secrets
        print_info("Modal secrets:")
        run_command(["uv", "run", "modal", "secret", "list"])
