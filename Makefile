BINARY_DIR := bin

.PHONY: all build test test-race bench vet clean docker-build

all: build

build:
	@mkdir -p $(BINARY_DIR)
	go build -o $(BINARY_DIR)/quorumdb ./cmd/quorumdb
	go build -o $(BINARY_DIR)/quorumctl ./cmd/quorumctl

test:
	go test -v ./...

test-race:
	go test -race -cover ./...

bench:
	go test -bench=. -benchmem ./pkg/btree

vet:
	go vet ./...

clean:
	rm -rf $(BINARY_DIR) coverage.out

docker-build:
	docker build -t quorumdb:dev .
