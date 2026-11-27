MODULE := github.com/gabihodoroaga/gke-fuse-cache
BIN_DIR := bin
PROTO_DIR := api/proto/v1

.PHONY: all proto build test test-unit test-race vet lint clean

all: build

proto:
	protoc \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		$(PROTO_DIR)/cache.proto

build:
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/cache-server ./cmd/cache-server
	go build -o $(BIN_DIR)/fuse-client ./cmd/fuse-client

test: test-race

test-unit:
	go test -v ./...

test-race:
	go test -race -count=1 ./...

vet:
	go vet ./...

lint:
	golangci-lint run ./...

clean:
	rm -rf $(BIN_DIR)
