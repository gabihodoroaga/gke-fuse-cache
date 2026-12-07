MODULE := github.com/gabihodoroaga/gke-fuse-cache
BIN_DIR := bin
PROTO_DIR := api/proto/v1
VERSION ?= $(shell bash deploy/cloudbuild/calc-version.sh --version-only)
COMMIT ?= $(shell bash deploy/cloudbuild/calc-version.sh --commit-only)
LDFLAGS := -X $(MODULE)/internal/version.Version=$(VERSION) -X $(MODULE)/internal/version.Commit=$(COMMIT)

.PHONY: all proto build test test-unit test-race test-fuse-docker docker-build test-container-e2e test-chaos-docker vet lint clean

all: build

proto:
	protoc \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		$(PROTO_DIR)/cache.proto

build:
	@mkdir -p $(BIN_DIR)
	go build -ldflags="$(LDFLAGS)" -o $(BIN_DIR)/cache-server ./cmd/cache-server
	go build -ldflags="$(LDFLAGS)" -o $(BIN_DIR)/fuse-client ./cmd/fuse-client
	go build -ldflags="$(LDFLAGS)" -o $(BIN_DIR)/loadgen ./cmd/loadgen

test: test-race

test-unit:
	go test -v ./...

test-race:
	go test -race -count=1 ./...

test-fuse-docker:
	docker run --rm --privileged -v "$(PWD):/src" -w /src golang:1.26-bookworm \
		bash -c "apt-get update && apt-get install -y --no-install-recommends fuse3 && sed -i 's/#user_allow_other/user_allow_other/' /etc/fuse.conf && go test -race -v -count=1 ./test/fuse_e2e/..."

docker-build:
	docker build --build-arg VERSION="$(VERSION)" --build-arg COMMIT="$(COMMIT)" -f deploy/docker/Dockerfile.server -t gke-fuse-cache/cache-server:dev .
	docker build --build-arg VERSION="$(VERSION)" --build-arg COMMIT="$(COMMIT)" -f deploy/docker/Dockerfile.client -t gke-fuse-cache/fuse-client:dev .

test-container-e2e: docker-build
	bash test/container_e2e/run_e2e.sh

test-chaos-docker: docker-build
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags="$(LDFLAGS)" -o $(BIN_DIR)/loadgen-linux ./cmd/loadgen
	bash test/chaos_e2e/run_chaos.sh

vet:
	go vet ./...

lint:
	golangci-lint run ./...

clean:
	rm -rf $(BIN_DIR)
