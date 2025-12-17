# Omakase Makefile - Data Engineering Framework
# ============================================

.PHONY: help setup run-local run-alpha run-prod deploy-all-alpha deploy-all-prod \
        deploy-single-alpha deploy-single-prod new-flow delete-flow test doctor

# Default target
.DEFAULT_GOAL := help

# ╔════════════════════════════════════════════════════════════════════════════╗
# ║                           QUICK START                                       ║
# ╚════════════════════════════════════════════════════════════════════════════╝

# Show help
help:
	@echo ""
	@echo "Omakase - Data Engineering Framework"
	@echo "====================================="
	@echo ""
	@echo "Quick Start:"
	@echo "  make setup                 - First-time setup (install deps, create .env)"
	@echo "  make run-local flow=hello_world  - Run a flow locally"
	@echo "  make doctor                - Check your configuration"
	@echo ""
	@echo "Development:"
	@echo "  make new-flow name=<name>  - Create a new flow"
	@echo "  make delete-flow name=<name> - Delete a flow"
	@echo "  make test                  - Run tests"
	@echo ""
	@echo "Local Execution:"
	@echo "  make run-local flow=<name> - Run with .env file"
	@echo "  make run-alpha flow=<name> - Run with alpha config"
	@echo "  make run-prod flow=<name>  - Run with prod config"
	@echo ""
	@echo "Deployment (requires Prefect Cloud):"
	@echo "  make deploy-all-alpha      - Deploy all flows to alpha"
	@echo "  make deploy-all-prod       - Deploy all flows to prod"
	@echo "  make deploy-single-alpha flow=<name>"
	@echo "  make deploy-single-prod flow=<name>"
	@echo ""
	@echo "Remote Execution:"
	@echo "  make run-remote-alpha flow=<name>"
	@echo "  make run-remote-prod flow=<name>"
	@echo ""

# ╔════════════════════════════════════════════════════════════════════════════╗
# ║                           SETUP & INSTALLATION                              ║
# ╚════════════════════════════════════════════════════════════════════════════╝

# First-time setup
setup:
	@echo "Setting up Omakase..."
	@echo ""
	@echo "1. Installing dependencies..."
	uv sync
	@echo ""
	@echo "2. Creating .env file from template..."
	@if [ ! -f .env ]; then \
		cp .env.example .env; \
		echo "   Created .env file - please edit with your credentials"; \
	else \
		echo "   .env already exists - skipping"; \
	fi
	@echo ""
	@echo "Setup complete! Next steps:"
	@echo "  1. Edit .env with your MongoDB URI"
	@echo "  2. Run: make run-local flow=hello_world"
	@echo ""

# Install dependencies
install:
	uv sync

# Add a new dependency
# Usage: make add dep=fastapi
add:
	uv add $(dep)

# Check configuration
doctor:
	@echo "Checking Omakase configuration..."
	@echo ""
	@echo "1. Python environment:"
	@uv run python --version
	@echo ""
	@echo "2. .env file:"
	@if [ -f .env ]; then \
		echo "   .env exists"; \
	else \
		echo "   .env NOT FOUND - run 'make setup'"; \
	fi
	@echo ""
	@echo "3. Prefect:"
	@uv run prefect version || echo "   Prefect not configured"
	@echo ""
	@echo "4. Flows directory:"
	@ls -la flows/*.py 2>/dev/null | wc -l | xargs -I {} echo "   {} flow(s) found"
	@echo ""

# ╔════════════════════════════════════════════════════════════════════════════╗
# ║                           LOCAL EXECUTION                                   ║
# ╚════════════════════════════════════════════════════════════════════════════╝

# Run a flow locally using .env file
# Usage: make run-local flow=hello_world
run-local:
	@if [ -z "$(flow)" ]; then \
		echo "Error: flow parameter required"; \
		echo "Usage: make run-local flow=hello_world"; \
		exit 1; \
	fi
	@if [ ! -f .env ]; then \
		echo "Error: .env file not found. Run 'make setup' first."; \
		exit 1; \
	fi
	PYTHONPATH=. uv run --env-file .env -- python flows/$(flow).py

# Run a flow locally using alpha config (.env/alpha.env)
# Usage: make run-alpha flow=your_flow
run-alpha:
	@if [ -z "$(flow)" ]; then \
		echo "Error: flow parameter required"; \
		echo "Usage: make run-alpha flow=hello_world"; \
		exit 1; \
	fi
	PYTHONPATH=. uv run --env-file .env/alpha.env -- python flows/$(flow).py

# Run a flow locally using prod config (.env/prod.env)
# Usage: make run-prod flow=your_flow
run-prod:
	@if [ -z "$(flow)" ]; then \
		echo "Error: flow parameter required"; \
		echo "Usage: make run-prod flow=hello_world"; \
		exit 1; \
	fi
	PYTHONPATH=. uv run --env-file .env/prod.env -- python flows/$(flow).py

# ╔════════════════════════════════════════════════════════════════════════════╗
# ║                           REMOTE EXECUTION                                  ║
# ╚════════════════════════════════════════════════════════════════════════════╝

# Trigger alpha flow on Prefect Cloud
# Usage: make run-remote-alpha flow=your_flow
run-remote-alpha:
	@if [ -z "$(flow)" ]; then \
		echo "Error: flow parameter required"; \
		exit 1; \
	fi
	uvx prefect-cloud run $(flow)/$(flow)_alpha

# Trigger prod flow on Prefect Cloud
# Usage: make run-remote-prod flow=your_flow
run-remote-prod:
	@if [ -z "$(flow)" ]; then \
		echo "Error: flow parameter required"; \
		exit 1; \
	fi
	uvx prefect-cloud run $(flow)/$(flow)_prod

# ╔════════════════════════════════════════════════════════════════════════════╗
# ║                           DEPLOYMENT                                        ║
# ╚════════════════════════════════════════════════════════════════════════════╝

# Deploy all flows to alpha
deploy-all-alpha:
	@echo "Deploying all alpha flows..."
	uv run prefect deploy --prefect-file prefect-alpha.yaml --all

# Deploy all flows to production
deploy-all-prod:
	@echo "Deploying all production flows..."
	uv run prefect deploy --prefect-file prefect-prod.yaml --all

# Deploy single flow to alpha
# Usage: make deploy-single-alpha flow=smoke_test
deploy-single-alpha:
	@if [ -z "$(flow)" ]; then \
		echo "Error: flow parameter required"; \
		echo "Usage: make deploy-single-alpha flow=flow_name"; \
		exit 1; \
	fi
	@echo "Deploying $(flow) to alpha..."
	uv run prefect deploy --prefect-file prefect-alpha.yaml --name $(flow)_alpha

# Deploy single flow to production
# Usage: make deploy-single-prod flow=smoke_test
deploy-single-prod:
	@if [ -z "$(flow)" ]; then \
		echo "Error: flow parameter required"; \
		echo "Usage: make deploy-single-prod flow=flow_name"; \
		exit 1; \
	fi
	@echo "Deploying $(flow) to production..."
	uv run prefect deploy --prefect-file prefect-prod.yaml --name $(flow)_prod

# Update schedule for a deployment
# Usage: make update-schedule deployment=smoke_test_prod cron="0 0 * * *"
update-schedule:
	@if [ -z "$(deployment)" ] || [ -z "$(cron)" ]; then \
		echo "Error: deployment and cron parameters required"; \
		echo "Usage: make update-schedule deployment=smoke_test_prod cron=\"0 0 * * *\""; \
		exit 1; \
	fi
	@echo "Updating schedule for $(deployment) to $(cron)..."
	uv run prefect deployment set-schedule "$(deployment)" --cron "$(cron)"

# Show deployment configuration
test-config:
	@echo "=== Prefect Configuration ==="
	@echo "Available deployments:"
	@uv run prefect deployment ls

# ╔════════════════════════════════════════════════════════════════════════════╗
# ║                           FLOW SCAFFOLDING                                  ║
# ╚════════════════════════════════════════════════════════════════════════════╝

# Create a new flow
# Usage: make new-flow name=your_flow
new-flow:
	@if [ -z "$(name)" ]; then \
		echo "Error: flow name required"; \
		echo "Usage: make new-flow name=my_flow"; \
		exit 1; \
	fi
	@if [ -f flows/$(name).py ]; then \
		echo "Error: flows/$(name).py already exists"; \
		exit 1; \
	fi
	@echo "Creating new flow: $(name)"
	@mkdir -p flows
	@cat templates/flow_template.txt | sed "s/<name_of_function>/$(name)/g" > flows/$(name).py
	@echo "Created flows/$(name).py"
	@echo ""
	@echo "Adding to prefect-{alpha,prod}.yaml..."
	@uv run python utils/add_flow_to_prefect.py $(name)
	@echo ""
	@echo "Next steps:"
	@echo "  1. Edit flows/$(name).py"
	@echo "  2. Run locally: make run-local flow=$(name)"
	@echo "  3. Deploy: make deploy-single-alpha flow=$(name)"

# Delete a flow
# Usage: make delete-flow name=your_flow
delete-flow:
	@if [ -z "$(name)" ]; then \
		echo "Error: flow name required"; \
		echo "Usage: make delete-flow name=my_flow"; \
		exit 1; \
	fi
	@if [ ! -f flows/$(name).py ]; then \
		echo "Error: flows/$(name).py does not exist"; \
		exit 1; \
	fi
	@echo "You are about to delete: flows/$(name).py"
	@read -p "To confirm, type the flow name: " confirm && \
	if [ "$$confirm" = "$(name)" ]; then \
		rm flows/$(name).py && \
		echo "Deleted flows/$(name).py"; \
		uv run python utils/remove_flow_from_prefect.py $(name); \
	else \
		echo "Confirmation failed. Aborting."; \
	fi

# ╔════════════════════════════════════════════════════════════════════════════╗
# ║                           TESTING                                           ║
# ╚════════════════════════════════════════════════════════════════════════════╝

# Run tests
test:
	@echo "Running tests..."
	PYTHONPATH=. uv run pytest tests/ -vv \
		--ignore=tests/flows/time_tracker_import/test_ai_validation.py \
		--ignore=tests/flows/time_tracker_import/test_validate_and_enhance_csv_robust.py \
		--ignore=tests/flows/archive/

# Run all tests including AI validation (requires API keys)
test-all:
	@echo "Running all tests including AI validation..."
	PYTHONPATH=. uv run pytest tests/ -vv

# Legacy alias
test-pytest: test
