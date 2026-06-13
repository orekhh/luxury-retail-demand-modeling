#!/bin/bash
# =============================================================================
# Databricks Deployment Script — Luxury Retail Demand Pipeline
# =============================================================================
# Usage:
#   chmod +x deploy.sh
#   ./deploy.sh              # Deploy to dev (default)
#   ./deploy.sh prod         # Deploy to prod
#   ./deploy.sh validate     # Validate bundle configuration only
#   ./deploy.sh destroy      # Destroy all deployed resources
# =============================================================================

set -euo pipefail

ENVIRONMENT="${1:-dev}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "============================================"
echo "  Databricks Deployment — ${ENVIRONMENT} mode"
echo "============================================"

# --- Pre-flight checks --------------------------------------------------------

if ! command -v databricks &> /dev/null; then
    echo "ERROR: 'databricks' CLI not found."
    echo "Install: pip install databricks-cli  OR  brew install databricks-cli"
    exit 1
fi

# Check Databricks authentication
echo "Checking Databricks CLI authentication..."
if ! databricks workspace get /Users 2>/dev/null; then
    echo ""
    echo "ERROR: Databricks CLI not authenticated."
    echo "Run:    export DATABRICKS_TOKEN=YOUR_TOKEN"
    echo "Or:     make login-${ENVIRONMENT}"
    exit 1
fi

# Check .env file exists (if not using env vars directly)
if [ ! -f "${SCRIPT_DIR}/.env" ]; then
    echo "WARNING: .env file not found."
    echo "Run:    cp ${SCRIPT_DIR}/.env.example ${SCRIPT_DIR}/.env"
    echo "Then edit .env to add your DATABRICKS_TOKEN"
    echo ""
    # Still proceed if DATABRICKS_TOKEN is set in environment
    if [ -z "${DATABRICKS_TOKEN:-}" ]; then
        echo "ABORT: Set DATABRICKS_TOKEN env var or create .env file."
        exit 1
    fi
fi

# --- Deploy / Validate ---------------------------------------------------------

case "${ENVIRONMENT}" in
    validate)
        echo ""
        echo ">>> Validating Databricks bundle configuration..."
        cd "${SCRIPT_DIR}"
        databricks bundles validate --target dev
        echo "Validation passed!"
        ;;

    deploy|dev|"")
        echo ""
        echo ">>> Deploying to ${ENVIRONMENT} environment..."
        echo ""
        echo "This will:"
        echo "  1. Upload all source files to your Databricks workspace"
        echo "  2. Create the Unity Catalog schema"
        echo "  3. Register the Databricks Job"
        echo ""
        
        cd "${SCRIPT_DIR}"
        
        # Deploy the bundle
        databricks bundles deploy --target dev
        
        echo ""
        echo "============================================"
        echo "  Deployment complete!"
        echo "============================================"
        echo ""
        echo "Next steps:"
        echo "  1. Run the job:   make run-dev"
        echo "  2. Check output:   make logs-dev"
        echo "  3. View in UI:     https://dbc-44db1e88-ff05.cloud.databricks.com/workspace/admin/jobs"
        echo ""
        ;;

    destroy)
        echo ""
        echo ">>> WARNING: This will DESTROY all deployed resources!"
        read -p "Type 'DESTROY' to confirm: " confirm
        if [ "${confirm}" != "DESTROY" ]; then
            echo "Aborted."
            exit 0
        fi
        
        cd "${SCRIPT_DIR}"
        databricks bundles destroy --target dev
        echo "Resources destroyed."
        ;;

    *)
        echo "ERROR: Unknown environment '${ENVIRONMENT}'"
        echo "Usage: $0 [dev|prod|validate|destroy]"
        exit 1
        ;;
esac