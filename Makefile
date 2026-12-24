.PHONY: build test test-integration test-all lint clean docker bench bench-stand bench-load bench-capacity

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

# The load stand (test/bench) needs Linux, Docker, 8 cores and an otherwise idle machine. It
# takes CPUs 2-5 for Walera, 0-1 for PostgreSQL and 6-7 for itself, the last two with
# their second threads, and writes to testbin/bench. More flags: BENCH_FLAGS="-cpus 2-3 -runs 1".
BENCH_RUN = taskset -c 6,7,14,15 testbin/bench-stand

bench-stand:
	@mkdir -p testbin
	CGO_ENABLED=0 go build -o testbin/bench-sut ./test/bench/sut
	go build -o testbin/bench-stand ./test/bench

# Finds the ceiling of SCENARIO (all by default) with profiles.
bench-load: bench-stand
	$(BENCH_RUN) -scenario "$(SCENARIO)" $(BENCH_FLAGS)

# The numbers of docs/operations.md: the real image within real limits.
CAPACITY = shared-table,distinct-grants,own-row,idle,bulk-update,bulk-memory,mixed
bench-capacity: bench-stand
	docker build -q -t walera:bench .
	$(BENCH_RUN) -image walera:bench -cpus 2 -memory 256m -scenario "$(or $(SCENARIO),$(CAPACITY))" $(BENCH_FLAGS)
	$(BENCH_RUN) -image walera:bench -cpus 2-3 -memory 512m -scenario "$(or $(SCENARIO),$(CAPACITY))" $(BENCH_FLAGS)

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
