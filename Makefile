# Film Festival addon — common CLI actions.
# Usage: make [target]  (make help lists everything, self-documenting)

.DEFAULT_GOAL := help

# Data dir to operate on. Honors FILMFEST_DATA_DIR (same as filmfestd),
# defaulting to filmfest-data/. Override: make resetdb FILMFEST_DATA_DIR=/tmp/x
DATA_DIR ?= $(if $(FILMFEST_DATA_DIR),$(FILMFEST_DATA_DIR),filmfest-data/)

help: ## Show this help (auto-generated from target comments)
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z0-9_-]+:.*?## / {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Build in release mode
	cargo build --release

test: ## Run the test suite
	cargo test

run: ## Run the daemon (filmfestd serve)
	cargo run -- serve

resetdb: ## Reset the database (removes filmfest.db + lock; dir is kept; next run re-seeds)
	@echo "resetting database in $(DATA_DIR)"
	rm -f "$(DATA_DIR)/filmfest.db" "$(DATA_DIR)/filmfest.db-wal" "$(DATA_DIR)/filmfest.db-shm" "$(DATA_DIR)/filmfest.db.lock"
	@echo "done — next 'make run' will re-seed from scratch"

check: ## Increment gate: fmt check + clippy -D warnings + tests
	cargo fmt --check
	cargo clippy --all-targets -- -D warnings
	cargo test

fmt: ## Format the code
	cargo fmt

clippy: ## Lint the code
	cargo clippy --all-targets -- -D warnings

clean: ## Remove build artifacts
	cargo clean
