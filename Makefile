.PHONY: build build-linux build-windows test test-nocgo vet clean

GO ?= go
LDFLAGS ?= -s -w

BIN_LINUX := bin/linux
BIN_WIN := bin/windows
CMDS := columbina-coordinator columbina-worker columbina-tray columbina

build: build-linux build-windows

build-linux:
	@mkdir -p $(BIN_LINUX)
	@for cmd in $(CMDS); do \
		echo "Building linux/amd64 $$cmd"; \
		CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_LINUX)/$$cmd ./cmd/$$cmd || exit 1; \
	done

build-windows:
	@mkdir -p $(BIN_WIN)
	@for cmd in $(CMDS); do \
		echo "Building windows/amd64 $$cmd.exe"; \
		CGO_ENABLED=0 GOOS=windows GOARCH=amd64 $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_WIN)/$$cmd.exe ./cmd/$$cmd || exit 1; \
	done

test:
	$(GO) test -v -race ./...

test-nocgo:
	CGO_ENABLED=0 $(GO) test ./...

vet:
	$(GO) vet ./...

clean:
	rm -rf bin
