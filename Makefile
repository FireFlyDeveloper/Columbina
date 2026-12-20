.PHONY: build build-linux build-windows test test-nocgo vet clean

GO ?= go
VERSION ?= dev
LDFLAGS ?= -s -w -X main.version=$(VERSION)
WIN_LDFLAGS ?= $(LDFLAGS) -H=windowsgui

BIN_LINUX := bin/linux
BIN_WIN := bin/windows

build: build-linux build-windows

build-linux:
	@mkdir -p $(BIN_LINUX)
	@echo "Building linux/amd64 columbina ($(VERSION))"
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_LINUX)/columbina ./cmd/columbina

build-windows:
	@mkdir -p $(BIN_WIN)
	@echo "Building windows/amd64 columbina.exe ($(VERSION), GUI subsystem)"
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 $(GO) build -trimpath -ldflags "$(WIN_LDFLAGS)" -o $(BIN_WIN)/columbina.exe ./cmd/columbina

test:
	$(GO) test -v -race ./...

test-nocgo:
	CGO_ENABLED=0 $(GO) test ./...

vet:
	$(GO) vet ./...

clean:
	rm -rf bin
