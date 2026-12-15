# Flight Booking System — run each long-running target in its own terminal:
#   make temporal   make worker   make server   make web
# then open http://localhost:5173 (Temporal UI: http://localhost:8233)
# `make help` lists every target.

.PHONY: help temporal keys worker server ops web build serve test test-go test-web test-integration audit chaos demo-short clean
.DEFAULT_GOAL := help

# Pinned so `make audit` is reproducible (bump deliberately).
GOVULNCHECK := golang.org/x/vuln/cmd/govulncheck@v1.1.4

help: ## List the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

# Local secrets (git-ignored, mode 600). In production they come from a secret manager / KMS.
#   KEY_FILE:    AES-256 key(s) that encrypt every payload stored in Temporal (internal/temporalx/codec.go)
#   SECRET_FILE: HMAC secret for order IDs, order access tokens and Update IDs (internal/api/auth.go)
KEY_FILE    := .secrets/temporal-encryption.keys
SECRET_FILE := .secrets/api-hmac.key

temporal: ## Temporal dev server, persisted to disk (survives restarts); listens on localhost only
	@mkdir -p .temporal
	temporal server start-dev --db-filename .temporal/temporal.db --ui-port 8233 \
		--search-attribute OrderCleanupPending=Bool --search-attribute OrderRefundPending=Bool

keys: $(KEY_FILE) $(SECRET_FILE) ## Create the local secrets (once)

$(KEY_FILE):
	@mkdir -p .secrets && chmod 700 .secrets
	@umask 077 && printf '# keyID:base64(32-byte AES key). First line = active key. Never commit.\nk1:%s\n' "$$(openssl rand -base64 32)" > $(KEY_FILE)
	@echo "created $(KEY_FILE): keep it secret and keep it (without it, stored payloads cannot be read)"

$(SECRET_FILE):
	@mkdir -p .secrets && chmod 700 .secrets
	@umask 077 && openssl rand -base64 32 > $(SECRET_FILE)
	@echo "created $(SECRET_FILE): keep it secret (changing it invalidates open orders' access tokens)"

worker: $(KEY_FILE) ## Runs the workflows and activities (creates only the encryption key)
	go run ./cmd/worker

server: keys ## REST API on http://127.0.0.1:8080
	go run ./cmd/server

ops: $(KEY_FILE) ## Operator tool: make ops ARGS=pending, or ARGS='settle-refund -order ID -by NAME -reference REF'
	go run ./cmd/ops $(ARGS)

# npm ci only when package-lock.json is newer than the installed modules.
web/node_modules/.package-lock.json: web/package-lock.json
	cd web && npm ci

web: web/node_modules/.package-lock.json ## React dev server on :5173 (proxies /api to :8080)
	cd web && npm run dev

build: web/node_modules/.package-lock.json ## Build the Go binaries (server, worker, ops) and the web app
	go build -o bin/server ./cmd/server
	go build -o bin/worker ./cmd/worker
	go build -o bin/ops ./cmd/ops
	cd web && npm run build

serve: build keys ## One port: API + built web app on http://127.0.0.1:8080
	STATIC_DIR=web/dist ./bin/server

test: test-go test-web ## All checks (Go and web)

test-go: ## gofmt, go vet and the Go tests with the race detector
	@test -z "$$(gofmt -l .)" || (gofmt -l . && echo "run gofmt -w" && exit 1)
	go vet -tags integration ./...
	go test -race ./...

test-integration: ## Real workflows + activities against a throwaway Temporal dev server (needs the temporal CLI)
	go test -tags integration -count=1 -race ./internal/integration/

test-web: web/node_modules/.package-lock.json ## Web unit tests, type check and build
	cd web && npm test && npm run typecheck && npm run build

audit: ## Known-vulnerability scan of Go and npm dependencies (needs network)
	go run $(GOVULNCHECK) ./...
	cd web && npm audit --omit=dev

chaos: keys ## Kill the worker mid-payment and measure recovery (needs temporal + server running, no other worker)
	./scripts/chaos-payment.sh

demo-short: keys ## Server with a 2-minute hold, handy for demoing expiry
	HOLD_DURATION=2m go run ./cmd/server

clean: ## Remove build output (keeps .secrets and the Temporal database)
	rm -rf bin .chaos web/dist
