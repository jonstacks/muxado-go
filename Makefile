BENCH ?= .
BENCH_FLAGS ?= -benchmem

# Directories containing independent Go modules.
MODULE_DIRS = . ./benchmarks

.PHONY: all check build test lint benchmarks benchmarks-muxado benchmarks-compare tidy

all: check

check: build test lint

build:
	@$(foreach dir,$(MODULE_DIRS), ( \
		echo "[build] $(dir)" && \
		cd $(dir) && go build -v ./... \
	) &&) true

test:
	@$(foreach dir,$(MODULE_DIRS), ( \
		echo "[test] $(dir)" && \
		cd $(dir) && go test -v -race -cover -timeout 2m ./... \
	) &&) true

lint:
	@echo "[lint] ." && golangci-lint run ./... --tests=false
	@echo "[lint] ./benchmarks" && (cd ./benchmarks && golangci-lint run ./...)

tidy:
	@$(foreach dir,$(MODULE_DIRS), ( \
		echo "[tidy] $(dir)" && \
		cd $(dir) && go mod tidy \
	) &&) true

benchmarks-muxado:
	@for pkg in $$(go list ./...); do \
		go test -bench=$(BENCH) -run="^$$" $(BENCH_FLAGS) "$$pkg" || exit 1; \
	done

benchmarks-compare:
	@cd ./benchmarks && \
	for pkg in $$(go list ./...); do \
		go test -bench=$(BENCH) -run="^$$" $(BENCH_FLAGS) "$$pkg" || exit 1; \
	done

benchmarks: benchmarks-muxado benchmarks-compare
