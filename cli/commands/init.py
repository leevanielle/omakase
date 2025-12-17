"""
omakase init - Interactive project setup wizard
"""
import os
import shutil
from pathlib import Path

from cli.utils import (
    console,
    get_project_root,
    get_env_file,
    get_env_example_file,
    print_success,
    print_error,
    print_warning,
    print_info,
    print_header,
    ask_text,
    ask_confirm,
    run_command,
)


def run_init(skip_prefect: bool = False, skip_modal: bool = False):
    """Run the interactive init wizard."""
    print_header("Welcome to Omakase - Data Engineering Framework")
    console.print()
    console.print("This wizard will help you set up your project.")
    console.print()

    # Step 1: Check/create .env file
    setup_env_file()

    # Step 2: MongoDB setup
    console.print()
    console.print("[bold]Step 1/4: MongoDB Setup[/bold]")
    mongodb_uri = setup_mongodb()

    # Step 3: Prefect setup (optional)
    prefect_configured = False
    if not skip_prefect:
        console.print()
        console.print("[bold]Step 2/4: Prefect Cloud Setup[/bold] [dim](optional)[/dim]")
        prefect_configured = setup_prefect()
    else:
        print_info("Skipping Prefect Cloud setup")

    # Step 4: Modal setup (optional)
    modal_configured = False
    if not skip_modal:
        console.print()
        console.print("[bold]Step 3/4: Modal Setup[/bold] [dim](optional)[/dim]")
        modal_configured = setup_modal()
    else:
        print_info("Skipping Modal setup")

    # Step 5: Create starter flow
    console.print()
    console.print("[bold]Step 4/4: Create Starter Flow[/bold]")
    create_starter = setup_starter_flow()

    # Summary
    console.print()
    print_header("Setup Complete!")
    console.print()

    console.print("[bold]Configuration Summary:[/bold]")
    console.print(f"  MongoDB: {'[green]Configured[/green]' if mongodb_uri else '[yellow]Not configured[/yellow]'}")
    console.print(f"  Prefect: {'[green]Configured[/green]' if prefect_configured else '[dim]Skipped[/dim]'}")
    console.print(f"  Modal:   {'[green]Configured[/green]' if modal_configured else '[dim]Skipped[/dim]'}")

    console.print()
    console.print("[bold]Next Steps:[/bold]")
    console.print("  1. Review your .env file: [cyan]cat .env[/cyan]")

    if create_starter:
        console.print("  2. Run your first flow:  [cyan]omakase run hello_world[/cyan]")
        console.print("  3. Create a new flow:    [cyan]omakase new flow my_pipeline[/cyan]")
    else:
        console.print("  2. Create a new flow:    [cyan]omakase new flow my_pipeline[/cyan]")
        console.print("  3. Run your flow:        [cyan]omakase run my_pipeline[/cyan]")

    if prefect_configured:
        console.print("  4. Deploy to cloud:      [cyan]omakase deploy --all[/cyan]")

    console.print()


def setup_env_file():
    """Set up the .env file."""
    env_file = get_env_file()
    env_example = get_env_example_file()

    if env_file.exists():
        print_info(".env file already exists")
        if ask_confirm("Overwrite with fresh template?", default=False):
            shutil.copy(env_example, env_file)
            print_success("Created fresh .env from template")
    else:
        if env_example.exists():
            shutil.copy(env_example, env_file)
            print_success("Created .env from template")
        else:
            # Create minimal .env
            env_file.write_text("""# Omakase Configuration
CURRENT_ENV=local

# MongoDB
MONGODB_URI=
MONGODB_DATABASE=omakase

# Prefect Cloud (optional)
PREFECT_API_KEY=
PREFECT_WORKSPACE=

# Modal (optional)
MODAL_TOKEN_ID=
MODAL_TOKEN_SECRET=
""")
            print_success("Created minimal .env file")


def setup_mongodb() -> str:
    """Set up MongoDB connection."""
    console.print("[dim]MongoDB is required for most flows.[/dim]")
    console.print()

    # Ask for MongoDB URI
    default_uri = "mongodb://localhost:27017"
    uri = ask_text(
        "MongoDB URI",
        default=default_uri
    )

    # Ask for database name
    db_name = ask_text("Database name", default="omakase")

    # Test connection
    if ask_confirm("Test MongoDB connection?", default=True):
        test_mongodb_connection(uri, db_name)

    # Update .env file
    update_env_var("MONGODB_URI", uri)
    update_env_var("MONGODB_DATABASE", db_name)

    print_success(f"MongoDB configured: {db_name}")
    return uri


def test_mongodb_connection(uri: str, db_name: str):
    """Test MongoDB connection."""
    print_info("Testing MongoDB connection...")
    try:
        from pymongo import MongoClient
        client = MongoClient(uri, serverSelectionTimeoutMS=5000)
        # Force connection
        client.admin.command('ping')
        db = client[db_name]
        collections = db.list_collection_names()
        print_success(f"Connected! Database has {len(collections)} collections")
        client.close()
    except ImportError:
        print_warning("pymongo not installed - skipping connection test")
    except Exception as e:
        print_error(f"Connection failed: {e}")
        print_warning("You can still proceed and fix the connection later")


def setup_prefect() -> bool:
    """Set up Prefect Cloud connection."""
    console.print("[dim]Prefect Cloud enables deployment and scheduling.[/dim]")
    console.print("[dim]Skip this for local-only development.[/dim]")
    console.print()

    if not ask_confirm("Configure Prefect Cloud?", default=False):
        print_info("Skipping Prefect - you can configure later")
        return False

    # Check if already logged in
    result = run_command(["prefect", "cloud", "workspace", "ls"], capture=True)
    if result.returncode == 0:
        print_success("Already connected to Prefect Cloud")
        return True

    # Guide user through login
    console.print()
    console.print("To connect to Prefect Cloud:")
    console.print("  1. Go to [link=https://app.prefect.cloud/my/api-keys]https://app.prefect.cloud/my/api-keys[/link]")
    console.print("  2. Create an API key")
    console.print()

    api_key = ask_text("Prefect API Key (pnu_...)", default="")
    if not api_key:
        print_info("Skipping Prefect configuration")
        return False

    workspace = ask_text("Workspace (account/workspace)", default="")

    update_env_var("PREFECT_API_KEY", api_key)
    if workspace:
        update_env_var("PREFECT_WORKSPACE", workspace)

    # Try to authenticate
    print_info("Authenticating with Prefect Cloud...")
    os.environ["PREFECT_API_KEY"] = api_key
    result = run_command(["prefect", "cloud", "login", "--key", api_key], capture=True)

    if result.returncode == 0:
        print_success("Connected to Prefect Cloud!")
        return True
    else:
        print_warning("Could not authenticate - check your API key")
        print_info("You can run 'prefect cloud login' manually later")
        return False


def setup_modal() -> bool:
    """Set up Modal for serverless compute."""
    console.print("[dim]Modal enables serverless GPU/CPU compute.[/dim]")
    console.print("[dim]Skip this if you don't need heavy compute.[/dim]")
    console.print()

    if not ask_confirm("Configure Modal?", default=False):
        print_info("Skipping Modal - you can configure later")
        return False

    # Check if modal is configured
    result = run_command(["modal", "profile", "current"], capture=True)
    if result.returncode == 0 and result.stdout.strip():
        print_success(f"Modal already configured: {result.stdout.strip()}")
        return True

    # Run modal setup
    console.print()
    console.print("Running Modal setup wizard...")
    console.print("[dim]This will open a browser for authentication.[/dim]")
    console.print()

    if ask_confirm("Run 'modal setup' now?", default=True):
        result = run_command(["modal", "setup"])
        if result.returncode == 0:
            print_success("Modal configured!")
            return True
        else:
            print_warning("Modal setup did not complete")
            return False

    return False


def setup_starter_flow() -> bool:
    """Optionally create a starter flow."""
    from cli.utils import flow_exists

    if flow_exists("hello_world"):
        print_info("hello_world flow already exists")
        return True

    if ask_confirm("Create hello_world starter flow?", default=True):
        # hello_world.py should already exist from the structure changes
        # But if not, we create it
        from cli.commands.new import create_flow
        if not flow_exists("hello_world"):
            create_flow("hello_world", skip_prefect_yaml=True)
        print_success("Created flows/hello_world.py")
        return True

    return False


def update_env_var(key: str, value: str):
    """Update a variable in .env file."""
    env_file = get_env_file()
    if not env_file.exists():
        env_file.write_text(f"{key}={value}\n")
        return

    lines = env_file.read_text().splitlines()
    found = False
    new_lines = []

    for line in lines:
        if line.startswith(f"{key}=") or line.startswith(f"{key} ="):
            new_lines.append(f"{key}={value}")
            found = True
        else:
            new_lines.append(line)

    if not found:
        new_lines.append(f"{key}={value}")

    env_file.write_text("\n".join(new_lines) + "\n")
