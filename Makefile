.PHONY: all check build test lint

all: check

check: build test lint

build:
	go build -v ./...

test:
	go test -v -race -cover -timeout 2m ./...

lint:
	golangci-lint run ./... --tests=false
