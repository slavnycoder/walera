.PHONY: build test test-integration test-all lint clean docker bench

BINARY := cdc-sse
CMD     := ./cmd/cdc-sse

INTEGRATION_TIMEOUT := 180s

build:
	go build -o $(BINARY) $(CMD)

test:
	go test -race ./...

# `testbin/cdc-sse` is the prebuilt integration-test target binary. The
# integration harness (`test/integration/harness.go::NewHarness`) execs this
# path. Rebuild on any change to cmd/ or internal/ Go sources, or to go.mod /
# go.sum. The `mkdir -p` keeps the recipe idempotent on a clean checkout.
testbin/cdc-sse: $(shell find cmd internal -name '*.go') go.mod go.sum
	@mkdir -p testbin
	go build -o testbin/cdc-sse $(CMD)

# Without `-tags=integration` these packages run no integration tests and still
# pass. Needs Docker and Node.js 22.6+ (the JavaScript client). Another
# PostgreSQL: TEST_POSTGRES_IMAGE=postgres:18-alpine make test-integration.
test-integration: testbin/cdc-sse
	go test -tags=integration -race -timeout $(INTEGRATION_TIMEOUT) ./internal/app/ ./test/integration/

# `test-all` runs the unit suite first (fast feedback) then integration. It
# has no recipe — Make handles the prerequisite chain.
test-all: test test-integration

# In-memory benchmarks of the hot path; CI compares their allocations with the base branch.
bench:
	go test -run '^$$' -bench . -benchtime 50ms -count 6 ./internal/...

lint:
	@command -v golangci-lint >/dev/null 2>&1 || { \
		echo "golangci-lint not found. Install: go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0"; \
		exit 1; \
	}
	golangci-lint run ./...
	golangci-lint run --build-tags=integration ./...

# Build the production container image as `walera:dev`; the CI
# pipeline retags with the release semver before pushing to a registry.
docker:
	docker build -t walera:dev .

clean:
	rm -f $(BINARY) *.test coverage.out coverage.html
	rm -rf testbin
