.PHONY: help install dev test lint format run docker-up docker-down benchmark quality

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

install: ## Install production dependencies
	pip install -e .

dev: ## Install development dependencies
	pip install -e ".[dev]"

test: ## Run tests
	pytest tests/ -v --cov=src --cov-report=term-missing

test-unit: ## Run unit tests only
	pytest tests/ -v -m unit

test-integration: ## Run integration tests (requires running services)
	pytest tests/ -v -m integration

lint: ## Run linters
	ruff check src/ tests/ features/
	mypy src/

format: ## Format code
	ruff format src/ tests/ features/

run: ## Run the feature store API
	uvicorn src.api.app:app --host 0.0.0.0 --port 8000 --reload

docker-up: ## Start all services
	docker compose up -d

docker-down: ## Stop all services
	docker compose down

docker-logs: ## View service logs
	docker compose logs -f

benchmark: ## Run latency benchmarks
	python benchmarks/latency_benchmark.py

quality: ## Run data quality checks
	python -m src.quality.quality_report

migrate: ## Run database migrations
	psql -h localhost -U feature_store -d feature_registry -f migrations/001_create_registry.sql

verify: ## Verify all Python files parse correctly
	python3 -c "import ast, pathlib; [ast.parse(f.read_text()) for f in pathlib.Path('src').rglob('*.py')]"
	python3 -c "import ast, pathlib; [ast.parse(f.read_text()) for f in pathlib.Path('tests').rglob('*.py')]"
	python3 -c "import ast, pathlib; [ast.parse(f.read_text()) for f in pathlib.Path('features').rglob('*.py')]"
	@echo "All Python files parse successfully"
