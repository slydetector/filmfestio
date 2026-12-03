# Film Festival addon — common CLI actions.
# Usage: make [target]  (make help lists everything, self-documenting)

.DEFAULT_GOAL := help

# Data dir to operate on. Honors FILMFESTIO_DATA_DIR (same as filmfestio),
# defaulting to filmfestio-data/. Override: make resetdb FILMFESTIO_DATA_DIR=/tmp/x
DATA_DIR ?= $(if $(FILMFESTIO_DATA_DIR),$(FILMFESTIO_DATA_DIR),filmfestio-data/)

help: ## Show this help (auto-generated from target comments)
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z0-9_-]+:.*?## / {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Build in release mode
	cargo build --release

test: ## Run the test suite
	cargo test

run: ## Run the daemon (filmfestio serve)
	cargo run --release -- serve

resetdb: ## Reset the database (removes filmfestio.db + lock; dir is kept; next run re-seeds)
	@echo "resetting database in $(DATA_DIR)"
	rm -f "$(DATA_DIR)/filmfestio.db" "$(DATA_DIR)/filmfestio.db-wal" "$(DATA_DIR)/filmfestio.db-shm" "$(DATA_DIR)/filmfestio.db.lock"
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

# Valkey response-cache sidecar (M2.I7). Controlled via make; NOT part of
# `make run`. The daemon reaches it at redis://127.0.0.1:6379/0 (the default).
# Data lives in a host dir under the data-dir (`$(DATA_DIR)cache`), bind-mounted
# into the container. Run `make cache-up` before a readwrite/readonly/airgapped
# crawl.
CACHE_IMG  ?= valkey/valkey:8-alpine
CACHE_PORT ?= 6379
CACHE_NAME ?= filmfestio-valkey
# Log level: `notice` (default, lifecycle events only) or `debug` (every GET/SET,
# for watching a crawl fill the cache via `make cache-follow`).
CACHE_LOGLEVEL ?= notice
# Absolute host path (Docker needs an absolute path for a bind mount; a
# relative one is treated as a named volume). `abspath` also normalizes the
# double-slash from the default `DATA_DIR`.
CACHE_DIR  ?= $(abspath $(DATA_DIR)/cache)
# Run as the invoking user so files written to the host cache dir are owned by
# the current user (no permission issues on the bind mount). Override with
# `make cache-up CACHE_USER=1000:1000`.
CACHE_USER ?= $(shell id -u):$(shell id -g)

# cache-up server args: --appendonly yes = log every write (AOF is the primary
# crash-safety net). --loglevel = `notice` (default) or `debug` (every GET/SET,
# for `make cache-follow`). --save "900 1" = RDB-snapshot the whole dataset
# every 900 s (15 min) if at least 1 key changed (a secondary backup).
# --maxmemory-policy noeviction = never evict (offline crawls need completeness).
cache-up: ## Start the Valkey response-cache sidecar (docker, host cache dir)
	mkdir -p "$(CACHE_DIR)"
	docker run \
		-d \
		--name $(CACHE_NAME) \
		--restart unless-stopped \
		--user $(CACHE_USER) \
		-p $(CACHE_PORT):6379 \
		-v "$(CACHE_DIR):/data" \
		--label service.name=$(CACHE_NAME) \
	    --log-opt labels=service.name \
		$(CACHE_IMG) \
		--appendonly yes \
		--loglevel $(CACHE_LOGLEVEL) \
		--save "900 1" \
		--maxmemory-policy noeviction
	@echo "valkey ready on :$(CACHE_PORT) (data dir $(CACHE_DIR); noeviction)"

cache-down: ## Stop + remove the Valkey sidecar (host cache dir is kept)
	docker rm -f $(CACHE_NAME) >/dev/null 2>&1 || true
	@echo "valkey stopped (data dir $(CACHE_DIR) kept)"

cache-wipe: ## Remove the Valkey host cache dir (drops the whole cache)
	rm -rf "$(CACHE_DIR)"

cache-follow: ## Follow the Valkey sidecar logs (re-attaches if it restarts)
	while true; do docker logs -f $(CACHE_NAME); sleep 2; done

cache-status: ## Show Valkey sidecar status (docker + PING)
	docker ps --filter name=$(CACHE_NAME) --format '  {{.Names}}: {{.Status}}'
	@docker exec $(CACHE_NAME) redis-cli -p 6379 PING 2>/dev/null | sed 's/^/  /' || echo "  (not running)"

cache: cache-status ## Show Valkey sidecar status (alias)

# --- filmfestio Docker image ---
# Image name (no tag). Override: make docker-publish IMG=ghcr.io/<you>/filmfestio
IMG ?= filmfestio
# Local tag for docker-build / docker-run.
TAG ?= local
# Host data dir bind-mounted to /data (absolute path; honors FILMFESTIO_DATA_DIR).
CONTAINER_DATA_DIR ?= $(abspath $(DATA_DIR))

docker-build: ## Build the filmfestio Docker image locally
	docker build -t $(IMG):$(TAG) .
	@echo "built $(IMG):$(TAG)"

docker-run: ## Run the filmfestio image locally (:7000, bind-mounts $(DATA_DIR))
	docker run --rm -it \
		--name filmfestio \
		-p 7000:7000 \
		-v "$(CONTAINER_DATA_DIR):/data" \
		-e TMDB_API_KEY \
		--label service.name=filmfestio \
		--log-opt labels=service.name \
		$(IMG):$(TAG)

docker-publish: ## Build + push the filmfestio image (multi-arch amd64/arm64, <sha> + latest)
	docker buildx build \
		--platform linux/amd64,linux/arm64 \
		-t $(IMG):$(shell git rev-parse --short HEAD) \
		-t $(IMG):latest \
		--push .
	@echo "pushed $(IMG):$(shell git rev-parse --short HEAD) + $(IMG):latest"
