# Testing GitHub Actions Locally

## Option 1: Using act (Recommended)

Install act:
```bash
brew install act
```

Test the alpha workflow:
```bash
# Dry run to see what would happen
act push --dryrun -W .github/workflows/deploy-alpha.yml

# Run with GitHub token
act push -W .github/workflows/deploy-alpha.yml -s GITHUB_TOKEN="$(gh auth token)"
```

Test the prod workflow:
```bash
# Simulate a PR merge to prod branch
act pull_request -W .github/workflows/deploy-prod.yml --eventpath event.json
```

Create event.json for PR testing:
```json
{
  "action": "closed",
  "pull_request": {
    "merged": true,
    "base": {
      "ref": "prod"
    }
  }
}
```

## Option 2: Manual Testing Script

Create a local test script that mimics the GitHub Actions steps:

```bash
#!/bin/bash
# test-deployment.sh

echo "🧪 Testing deployment locally..."

# Setup
export UV_CACHE_DIR=/tmp/.uv-cache

# Install dependencies (alpha style)
echo "Installing dependencies..."
uv pip install --system -r requirements.txt

# Or for prod style:
# uv sync --no-editable --no-dev

# Setup Prefect
echo "Setting up Prefect Cloud GitHub integration..."
uvx prefect-cloud github setup

# Deploy
echo "Deploying flows..."
uv run prefect deploy --prefect-file prefect-alpha.yaml --all

echo "✅ Test complete!"
```

## Debugging Tips

1. Check your current Prefect authentication:
```bash
prefect cloud workspace ls
```

2. Test the deployment command directly:
```bash
uv run prefect deploy --prefect-file prefect-alpha.yaml --all --dry-run
```

3. Verify your GitHub token:
```bash
gh auth status
```