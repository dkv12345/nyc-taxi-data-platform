# ==============================================================================
# NYC Taxi Data Platform - Developer & Operations Makefile
# ==============================================================================
SHELL := /bin/bash

AWS_REGION ?= ap-southeast-1
S3_BUCKET ?= nyc-taxi-data-platform-central-2026
S3_ARTIFACTS_CONFIGS := s3://$(S3_BUCKET)/artifacts/configs/
S3_ARTIFACTS_GLUE_JOBS := s3://$(S3_BUCKET)/artifacts/glue_jobs/
S3_ARTIFACTS_MANIFESTS := s3://$(S3_BUCKET)/artifacts/manifests/

DBT_PROJECT_DIR := dbt_project
PYTHON ?= $(shell if [ -x .venv/bin/python3 ]; then echo .venv/bin/python3; else echo python3; fi)

.PHONY: help sync-artifacts dbt-dev lint clean

help: ## Show available Makefile targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

sync-artifacts: ## Sync configs/, glue_jobs/, and manifests/ to central S3 artifacts prefixes
	@echo "Syncing configs/ -> $(S3_ARTIFACTS_CONFIGS)"
	aws s3 sync configs/ $(S3_ARTIFACTS_CONFIGS) \
		--region $(AWS_REGION) \
		--delete \
		--exclude ".DS_Store"
	@echo "Syncing glue_jobs/ -> $(S3_ARTIFACTS_GLUE_JOBS)"
	aws s3 sync glue_jobs/ $(S3_ARTIFACTS_GLUE_JOBS) \
		--region $(AWS_REGION) \
		--delete \
		--exclude "manifests/*" \
		--exclude "tests/*" \
		--exclude "*__pycache__*" \
		--exclude "*.pyc" \
		--exclude ".DS_Store" \
		--exclude "*/.gitkeep"
	@echo "Syncing glue_jobs/manifests/ -> $(S3_ARTIFACTS_MANIFESTS)"
	aws s3 sync glue_jobs/manifests/ $(S3_ARTIFACTS_MANIFESTS) \
		--region $(AWS_REGION) \
		--delete \
		--exclude ".DS_Store" \
		--exclude "*/.gitkeep"
	@echo "Artifact sync complete."

dbt-dev: ## Execute dbt build & tests against the isolated dev target (nyc_taxi_sandbox)
	cd $(DBT_PROJECT_DIR) && dbt deps && dbt build --target dev

lint: ## Check for forbidden secret/CSV files and validate YAML syntax in configs/
	@echo "Checking repository for forbidden tracked files..."
	@FORBIDDEN=$$(git ls-files | grep -E '(^|/)\.env($$|\.)|\.csv$$|\.pem$$|\.key$$|(^|/)profiles\.yml$$' | grep -vE '(^|/)\.env\.example$$|(^|/)profiles\.yml\.example$$' || true); \
	if [ -n "$$FORBIDDEN" ]; then \
		echo "ERROR: Forbidden files tracked in Git:"; \
		echo "$$FORBIDDEN"; \
		exit 1; \
	fi
	@echo "Validating YAML configuration files in configs/..."
	@$(PYTHON) -c "import pathlib, yaml; files = sorted(list(pathlib.Path('configs').rglob('*.yaml')) + list(pathlib.Path('configs').rglob('*.yml'))); assert files, 'No YAML files found'; [yaml.safe_load(p.open()) for p in files]; print(f'OK: Validated {len(files)} YAML files in configs/')"

clean: ## Remove local Python, pytest, and dbt build artifacts
	rm -rf $(DBT_PROJECT_DIR)/target $(DBT_PROJECT_DIR)/dbt_packages $(DBT_PROJECT_DIR)/logs
	find . -type d -name "__pycache__" -prune -exec rm -rf {} +
	find . -type d -name ".pytest_cache" -prune -exec rm -rf {} +
	find . -type f -name "*.py[cod]" -delete
	@echo "Cleaned local build and cache artifacts."
