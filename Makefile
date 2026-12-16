VERSION=$(shell git describe --tags --dirty --always)

.PHONY: build
build:
	go build -ldflags "-X 'github.com/conduitio/conduit-connector-otlp.version=${VERSION}'" -o conduit-connector-otlp cmd/connector/main.go

.PHONY: test
test:
	go test $(GOTEST_FLAGS) -race ./...

# Kill -9 chaos test: the receiver and a Collector with a persistent queue
# (test/chaos, Docker), over gRPC and HTTP. Ports 47517, 47518, 47527, 47528.
.PHONY: test-chaos
test-chaos:
	OTLP_CHAOS=1 go test $(GOTEST_FLAGS) -count=1 -v -timeout 15m ./test/chaos

.PHONY: generate
generate:
	go generate ./...
	conn-sdk-cli readmegen -w

.PHONY: install-tools
install-tools:
	@echo Installing tools from tools/go.mod
	@go list -modfile=tools/go.mod tool | xargs -I % go list -modfile=tools/go.mod -f "%@{{.Module.Version}}" % | xargs -tI % go install %
	@go mod tidy

.PHONY: fmt
fmt:
	gofumpt -l -w .

.PHONY: lint
lint:
	golangci-lint run

GUARDMUT_FLAGS ?=

# Guard mutation gate (tools/guardmut): removes each `// guard:` marker in the
# internal/ and requires the named tests to fail.
.PHONY: guardmut
guardmut:
	cd tools && go run ./guardmut -root .. -dirs internal \
		-baseline ../.github/guardmut-baseline.txt -guards ../.github/guardmut-guards.txt -timeout 10m $(GUARDMUT_FLAGS)
