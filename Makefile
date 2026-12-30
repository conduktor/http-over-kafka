.PHONY: up down build verify-reproducible vet lint test test-unit e2e-k8s check site

GO_BUILD_FLAGS := -trimpath -buildvcs=false -ldflags="-s -w -buildid="
CMDS := gateway bridge deriver audit operator hok orders payments playground

up:
	docker compose up -d --build --wait

down:
	docker compose down -v

build:
	@mkdir -p bin
	@for cmd in $(CMDS); do \
		CGO_ENABLED=0 go build $(GO_BUILD_FLAGS) -o bin/$$cmd ./cmd/$$cmd; \
	done

# Verify bit-for-bit reproducible builds across two independent output paths.
verify-reproducible:
	@tmp1=$$(mktemp -d) && tmp2=$$(mktemp -d) && \
	trap 'rm -rf "$$tmp1" "$$tmp2"' EXIT && \
	for cmd in gateway bridge deriver audit operator hok; do \
		CGO_ENABLED=0 go build $(GO_BUILD_FLAGS) -o "$$tmp1/$$cmd" ./cmd/$$cmd && \
		CGO_ENABLED=0 go build $(GO_BUILD_FLAGS) -o "$$tmp2/$$cmd" ./cmd/$$cmd && \
		cmp -s "$$tmp1/$$cmd" "$$tmp2/$$cmd" || { echo "non-deterministic build for $$cmd" >&2; exit 1; }; \
	done && \
	echo "reproducible builds verified (gateway, bridge, deriver, audit, operator, hok)"

vet:
	go vet ./...
	go vet -tags e2e ./e2e

lint: vet
	golangci-lint config verify
	golangci-lint run ./...
	golangci-lint run --build-tags=e2e ./e2e/...
	staticcheck ./...
	staticcheck -tags e2e ./e2e
	govulncheck ./...
	shellcheck scripts/*.sh site/install.sh examples/conduktor-gateway/demo.sh
	helm lint --strict charts/http-over-kafka
	actionlint

# Integration tests start their own broker (Testcontainers). To reuse the
# compose one instead: KAFKA_BROKERS=localhost:9092 make test
test:
	go test -race ./... -count=1

test-unit:
	go test -race ./... -count=1 -short

e2e-k8s:
	./scripts/e2e-k8s.sh

check: lint verify-reproducible test

# Preview the website on http://localhost:8765 (diagrams are copied from docs/, as in CI).
site:
	cp docs/architecture.svg docs/sequence.svg docs/live-demo.svg site/
	cd site && python3 -m http.server 8765
