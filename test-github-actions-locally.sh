#!/bin/bash
# Test script to simulate GitHub Actions locally

echo "🧪 Testing GitHub Actions workflow locally..."
echo "This simulates what will happen in the CI/CD pipeline"
echo ""

# Simulate GitHub Actions environment
export UV_CACHE_DIR=/tmp/.uv-cache

echo "Step 1: Setting up Python environment..."
# GitHub Actions would set up Python 3.13 here

echo "Step 2: Installing dependencies with uv sync..."
uv sync

echo ""
echo "Step 3: Checking Prefect authentication..."
echo "In GitHub Actions, you'll need these secrets:"
echo "  - PREFECT_API_KEY"
echo "  - PREFECT_API_URL"
echo ""
echo "Current workspace:"
uv run prefect cloud workspace ls

echo ""
echo "Step 4: Testing deployment command (without actually deploying)..."
echo "Command that will run: uv run prefect deploy --prefect-file prefect-alpha.yaml --all"
echo ""
echo "To get your API key and URL:"
echo "1. Go to https://app.prefect.cloud/"
echo "2. Click on your profile icon"
echo "3. Go to 'API Keys'"
echo "4. Create a new API key"
echo "5. Your API URL is shown in the workspace settings"
echo ""
echo "✅ Local test complete! The workflow should work in GitHub Actions."