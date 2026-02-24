# =============================================================================
# Market Risk P&L Methodology Comparison Tool
# =============================================================================
# Usage: make <target>
# Run `make help` to see all available commands.

.DEFAULT_GOAL := help
.PHONY: help dev dev-backend dev-frontend fixtures migrate migrate-new \
        migrate-down db-reset lint lint-backend lint-frontend \
        test test-backend test-frontend test-watch typecheck \
        clean clean-data clean-db install install-backend install-frontend \
        verify-fixtures prod-up prod-down

# -----------------------------------------------------------------------------
# Paths & settings
# -----------------------------------------------------------------------------
BACKEND_DIR      := backend
FRONTEND_DIR     := frontend
SCRIPTS_DIR      := scripts
DEV_DATA_DIR     := dev_data
ENV_FILE         := $(BACKEND_DIR)/.env.local
PYTHON           := uv run python
UVICORN          := uv run uvicorn
ALEMBIC          := uv run alembic

# Colours for output
CYAN  := \033[0;36m
GREEN := \033[0;32m
YELLOW:= \033[0;33m
RED   := \033[0;31m
RESET := \033[0m

# =============================================================================
# HELP
# =============================================================================

help: ## Show this help message
	@echo ""
	@echo "  $(CYAN)Market Risk P&L Comparison Tool$(RESET)"
	@echo ""
	@awk 'BEGIN {FS = ":.*##"} \
		/^[a-zA-Z_-]+:.*?##/ { \
			printf "  $(GREEN)%-22s$(RESET) %s\n", $$1, $$2 \
		} \
		/^##@/ { \
			printf "\n  $(YELLOW)%s$(RESET)\n", substr($$0, 5) \
		}' $(MAKEFILE_LIST)
	@echo ""

# =============================================================================
##@ Setup
# =============================================================================

install: install-backend install-frontend ## Install all dependencies (backend + frontend)

install-backend: ## Install Python dependencies via uv
	@echo "$(CYAN)Installing backend dependencies...$(RESET)"
	cd $(BACKEND_DIR) && uv sync
	@echo "$(GREEN)✓ Backend dependencies installed$(RESET)"

install-frontend: ## Install Node dependencies via npm
	@echo "$(CYAN)Installing frontend dependencies...$(RESET)"
	cd $(FRONTEND_DIR) && npm install
	@echo "$(GREEN)✓ Frontend dependencies installed$(RESET)"

# =============================================================================
##@ Local Development
# =============================================================================

dev: ## Start full local dev environment (backend + frontend in parallel)
	@echo "$(CYAN)Starting local dev environment...$(RESET)"
	@echo "  Backend  → http://localhost:8000"
	@echo "  Frontend → http://localhost:5173"
	@echo "  API docs → http://localhost:8000/docs"
	@echo ""
	@$(MAKE) -j2 dev-backend dev-frontend

dev-backend: ## Start FastAPI backend only (hot reload)
	@echo "$(CYAN)Starting backend...$(RESET)"
	cd $(BACKEND_DIR) && $(UVICORN) app.main:app \
		--reload \
		--port 8000 \
		--env-file .env.local \
		--log-level debug

dev-frontend: ## Start Vite frontend only (hot reload)
	@echo "$(CYAN)Starting frontend...$(RESET)"
	cd $(FRONTEND_DIR) && npm run dev

# =============================================================================
##@ Data & Fixtures
# =============================================================================

fixtures: ## Generate local Parquet fixture data for development
	@echo "$(CYAN)Generating fixture Parquet files...$(RESET)"
	@mkdir -p $(DEV_DATA_DIR)
	cd $(BACKEND_DIR) && $(PYTHON) ../$(SCRIPTS_DIR)/generate_fixtures.py
	@echo "$(GREEN)✓ Fixtures written to ./$(DEV_DATA_DIR)/parquet$(RESET)"

fixtures-large: ## Generate larger fixture dataset (more books, more dates)
	@echo "$(CYAN)Generating large fixture dataset...$(RESET)"
	cd $(BACKEND_DIR) && FIXTURE_SCALE=large $(PYTHON) ../$(SCRIPTS_DIR)/generate_fixtures.py
	@echo "$(GREEN)✓ Large fixtures written to ./$(DEV_DATA_DIR)/parquet$(RESET)"

verify-fixtures: ## Verify fixture Parquet files are readable by DuckDB
	@echo "$(CYAN)Verifying fixtures with DuckDB...$(RESET)"
	cd $(BACKEND_DIR) && $(PYTHON) -c "\
import duckdb, sys; \
from pathlib import Path; \
path = '../$(DEV_DATA_DIR)/parquet/cob_date=*/*/*/*.parquet'; \
conn = duckdb.connect(); \
r = conn.execute(f\"\"\"\
    SELECT methodology, COUNT(DISTINCT book_id) AS books, \
           COUNT(*) AS rows \
    FROM parquet_scan('{path}', hive_partitioning=true) \
    GROUP BY methodology ORDER BY methodology\
\"\"\").df(); \
print(r.to_string(index=False)); \
print(); \
total = r['rows'].sum(); \
print(f'Total rows: {total:,}'); \
sys.exit(0 if len(r) == 3 else 1)"
	@echo "$(GREEN)✓ Fixtures verified$(RESET)"

# =============================================================================
##@ Database
# =============================================================================

migrate: ## Run all pending Alembic migrations
	@echo "$(CYAN)Running database migrations...$(RESET)"
	@mkdir -p $(DEV_DATA_DIR)
	cd $(BACKEND_DIR) && $(ALEMBIC) --config alembic.ini upgrade head
	@echo "$(GREEN)✓ Migrations complete$(RESET)"

migrate-new: ## Create a new Alembic migration (usage: make migrate-new msg="add annotations table")
	@[ -n "$(msg)" ] || (echo "$(RED)Error: provide a message — make migrate-new msg='your message'$(RESET)" && exit 1)
	cd $(BACKEND_DIR) && $(ALEMBIC) revision --autogenerate -m "$(msg)"
	@echo "$(GREEN)✓ Migration created$(RESET)"

migrate-down: ## Downgrade one migration step
	@echo "$(YELLOW)Downgrading one migration step...$(RESET)"
	cd $(BACKEND_DIR) && $(ALEMBIC) downgrade -1

migrate-history: ## Show migration history
	cd $(BACKEND_DIR) && $(ALEMBIC) history --verbose

db-reset: ## ⚠ Drop and recreate the local SQLite database
	@echo "$(RED)Resetting local database...$(RESET)"
	rm -f $(DEV_DATA_DIR)/app.db
	@$(MAKE) migrate
	@echo "$(GREEN)✓ Database reset$(RESET)"

# =============================================================================
##@ Full Reset & Bootstrap
# =============================================================================

bootstrap: install migrate fixtures verify-fixtures ## Full first-time setup (install + migrate + fixtures + verify)
	@echo ""
	@echo "$(GREEN)✓ Bootstrap complete. Run 'make dev' to start.$(RESET)"

reset: clean-data db-reset fixtures ## ⚠ Wipe all local data and regenerate fixtures
	@echo "$(GREEN)✓ Local environment reset$(RESET)"

# =============================================================================
##@ Testing
# =============================================================================

test: test-backend test-frontend ## Run all tests (backend + frontend)

test-backend: ## Run backend tests with pytest
	@echo "$(CYAN)Running backend tests...$(RESET)"
	cd $(BACKEND_DIR) && uv run pytest tests/ -v \
		--tb=short \
		--cov=app \
		--cov-report=term-missing \
		--cov-fail-under=80
	@echo "$(GREEN)✓ Backend tests passed$(RESET)"

test-backend-unit: ## Run backend unit tests only (fast, no I/O)
	cd $(BACKEND_DIR) && uv run pytest tests/unit/ -v --tb=short

test-backend-integration: ## Run backend integration tests (uses fixture Parquet data)
	cd $(BACKEND_DIR) && uv run pytest tests/integration/ -v --tb=short

test-frontend: ## Run frontend tests with Vitest
	@echo "$(CYAN)Running frontend tests...$(RESET)"
	cd $(FRONTEND_DIR) && npm run test -- --run
	@echo "$(GREEN)✓ Frontend tests passed$(RESET)"

test-watch: ## Run backend tests in watch mode
	cd $(BACKEND_DIR) && uv run pytest tests/ -v --tb=short -f

test-query-builder: ## Run query builder tests only (most critical module)
	cd $(BACKEND_DIR) && uv run pytest tests/unit/test_query_builder.py -v --tb=long

test-statistics: ## Run statistics service tests only
	cd $(BACKEND_DIR) && uv run pytest tests/unit/test_statistics_service.py -v --tb=long

# =============================================================================
##@ Code Quality
# =============================================================================

lint: lint-backend lint-frontend ## Run all linters

lint-backend: ## Run ruff linter + formatter check on backend
	@echo "$(CYAN)Linting backend...$(RESET)"
	cd $(BACKEND_DIR) && uv run ruff check app/ tests/
	cd $(BACKEND_DIR) && uv run ruff format --check app/ tests/
	@echo "$(GREEN)✓ Backend lint passed$(RESET)"

lint-frontend: ## Run ESLint on frontend
	@echo "$(CYAN)Linting frontend...$(RESET)"
	cd $(FRONTEND_DIR) && npm run lint
	@echo "$(GREEN)✓ Frontend lint passed$(RESET)"

format: ## Auto-format backend code with ruff
	cd $(BACKEND_DIR) && uv run ruff format app/ tests/
	cd $(BACKEND_DIR) && uv run ruff check --fix app/ tests/

typecheck: ## Run mypy (backend) and tsc (frontend) type checks
	@echo "$(CYAN)Type checking backend...$(RESET)"
	cd $(BACKEND_DIR) && uv run mypy app/
	@echo "$(CYAN)Type checking frontend...$(RESET)"
	cd $(FRONTEND_DIR) && npm run typecheck
	@echo "$(GREEN)✓ Type checks passed$(RESET)"

check: lint typecheck test ## Run lint + typecheck + tests (pre-commit equivalent)

# =============================================================================
##@ Production (Docker)
# =============================================================================

prod-up: ## Start production stack via Docker Compose
	@echo "$(CYAN)Starting production stack...$(RESET)"
	docker compose up -d
	@echo "$(GREEN)✓ Stack running$(RESET)"

prod-down: ## Stop production stack
	docker compose down

prod-logs: ## Tail logs from all production containers
	docker compose logs -f

prod-build: ## Rebuild Docker images
	docker compose build --no-cache

# =============================================================================
##@ Clean
# =============================================================================

clean: clean-data ## Remove all generated files (data + caches)
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name .pytest_cache -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name .ruff_cache -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name .mypy_cache -exec rm -rf {} + 2>/dev/null || true
	find . -name "*.pyc" -delete 2>/dev/null || true
	cd $(FRONTEND_DIR) && rm -rf dist/ 2>/dev/null || true
	@echo "$(GREEN)✓ Clean complete$(RESET)"

clean-data: ## ⚠ Remove all local dev data (Parquet files + SQLite DB)
	@echo "$(RED)Removing dev data...$(RESET)"
	rm -rf $(DEV_DATA_DIR)/
	@echo "$(GREEN)✓ Dev data removed$(RESET)"

clean-db: ## ⚠ Remove SQLite database only (keep Parquet fixtures)
	rm -f $(DEV_DATA_DIR)/app.db
	@echo "$(GREEN)✓ Database removed$(RESET)"