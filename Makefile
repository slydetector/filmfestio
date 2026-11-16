# Film Festival addon — common CLI actions.
# Usage: make [target]  (make help lists everything, self-documenting)

.DEFAULT_GOAL := help

help: ## Show this help (auto-generated from target comments)
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z0-9_-]+:.*?## / {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Build in release mode
	cargo build --release

test: ## Run the test suite
	cargo test

run: ## Run the daemon (filmfestd serve)
	cargo run -- serve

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
