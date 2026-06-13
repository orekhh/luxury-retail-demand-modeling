.PHONY: run test sample-output lint clean deploy-dev login-dev run-dev destroy-dev validate-bundle

# =============================================================================
# Local Development
# =============================================================================

run:
	python src/main_pipeline.py --seed 42

test:
	pytest tests/ -v

sample-output:
	mkdir -p sample_output
	python src/main_pipeline.py --seed 42 --output-sample-only

lint:
	ruff check src/ tests/

clean:
	rm -rf output/ tmp/ mlruns/ .pytest_cache/ __pycache__/
	find . -type d -name "__pycache__" -exec rm -rf {} +

# =============================================================================
# Databricks Deployment (Asset Bundles)
# =============================================================================

# Authenticate with your Databricks token
# Usage: make login-dev TOKEN=your_personal_access_token_here
login-dev:
	@echo "Configuring Databricks CLI for dev workspace..."
	databricks configure --profile dev <<EOF
https://dbc-44db1e88-ff05.cloud.databricks.com
${TOKEN}

EOF
	@echo "Dev profile configured. Verify with: databricks --profile dev workspace list /Users"

# Validate the bundle configuration before deploying
validate-bundle:
	@echo "Validating Databricks bundle configuration..."
	databricks bundles validate --target dev
	@echo "Validation passed!"

# Deploy the entire bundle (upload code, create schemas, register job)
deploy-dev: login-dev
	@echo ""
	@echo ">>> Deploying luxury-retail-demand pipeline to DEV environment..."
	@echo "This uploads all source files and creates the Databricks Job."
	@echo ""
	databricks bundles deploy --target dev
	@echo ""
	@echo "============================================"
	@echo "  Deployment to DEV complete!"
	@echo "============================================"
	@echo ""
	@echo "Next steps:"
	@echo "  Run the job:   make run-dev"
	@echo "  Check logs:    make logs-dev"
	@echo "  View in UI:    https://dbc-44db1e88-ff05.cloud.databricks.com/workspace/admin/jobs"
	@echo ""

# Run the deployed Databricks Job (manual trigger)
run-dev:
	@echo ">>> Triggering Databricks Job execution..."
	databricks jobs run-now \
		--target dev \
		--name "luxury_demand_pipeline"
	@echo ""
	@echo "Job triggered! Check status at:"
	@echo "  https://dbc-44db1e88-ff05.cloud.databricks.com/workspace/admin/jobs"

# View recent job run logs (if remote logging is configured)
logs-dev:
	@echo ">>> To view job output, open the Databricks UI:"
	@echo "  https://dbc-44db1e88-ff05.cloud.databricks.com/workspace/admin/jobs"
	@echo ""
	@echo "Or use the run_id from 'make run-dev' output:"
	@echo "  databricks jobs get --run-id <RUN_ID>"

# Destroy all deployed resources (schemas, jobs, uploaded files)
destroy-dev:
	@echo ">>> WARNING: This will DESTROY all DEV resources!"
	@read -p "Type 'DESTROY' to confirm: " confirm && \
	if [ "$$confirm" = "DESTROY" ]; then \
		databricks bundles destroy --target dev; \
		echo "DEV resources destroyed."; \
	else \
		echo "Aborted."; \
	fi
