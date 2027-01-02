GO        ?= $(shell command -v go 2>/dev/null || echo /usr/local/go/bin/go)
GOFMT     ?= $(shell command -v gofmt 2>/dev/null || echo /usr/local/go/bin/gofmt)
JAVAC     ?= javac
JAR       ?= jar
NPM       ?= npm

GOOS      ?= $(shell $(GO) env GOOS)
GOARCH    ?= $(shell $(GO) env GOARCH)
CGO_ENABLED ?= 0

VERSION   ?= $(patsubst v%,%,$(shell git describe --tags --exact-match 2>/dev/null || echo next-dev))
COMMIT    ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
BUILD_DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)

PREFIX    ?= /opt/app/addax
BIN_DIR   := bin
DIST_DIR  := dist
WEB_DIR   := web/frontend
BRIDGE_DIR := bridge/jdbc-bridge
BRIDGE_JAR := $(BRIDGE_DIR)/addax-jdbc-bridge.jar

BIN_EXT   := $(if $(filter windows,$(GOOS)),.exe,)
LDFLAGS   := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.buildDate=$(BUILD_DATE)

.PHONY: all build build-web build-server build-all build-linux build-bridge test check install dist dist-linux clean help

all: build

## build: Compile native addax binary into bin/addax
build:
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=$(CGO_ENABLED) $(GO) build -trimpath -ldflags="$(LDFLAGS)" -o $(BIN_DIR)/addax$(BIN_EXT) ./cmd/addax

## build-web: Build frontend into web/static for embedding into addax-server
build-web:
	@if [ ! -x "$(WEB_DIR)/node_modules/.bin/tsc" ] || [ ! -x "$(WEB_DIR)/node_modules/.bin/vite" ] || \
		{ [ -f "$(WEB_DIR)/node_modules/.package-lock.json" ] && \
		  [ -n "$$(find $(WEB_DIR)/package.json $(WEB_DIR)/package-lock.json -newer $(WEB_DIR)/node_modules/.package-lock.json 2>/dev/null)" ]; }; then \
		cd $(WEB_DIR) && $(NPM) ci; \
	fi
	cd $(WEB_DIR) && $(NPM) run build

## build-server: Build frontend into web/static and compile addax-server with embedded UI
build-server: build-web
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=$(CGO_ENABLED) $(GO) build -tags embed_web -trimpath -ldflags="$(LDFLAGS)" -o $(BIN_DIR)/addax-server$(BIN_EXT) ./cmd/addax-server

## build-all: Compile both addax and addax-server binaries into bin/
build-all: build build-server

## build-linux: Cross-compile static Linux amd64 binaries into bin/
build-linux: build-web
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags="$(LDFLAGS)" -o $(BIN_DIR)/addax-linux ./cmd/addax
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -tags embed_web -trimpath -ldflags="$(LDFLAGS)" -o $(BIN_DIR)/addax-server-linux ./cmd/addax-server

## build-bridge: Compile Java 8-compatible addax-jdbc-bridge.jar (requires JDK 9+ for --release 8)
build-bridge:
	@tmp=$$(mktemp -d); \
	trap 'rm -rf "$$tmp"' EXIT; \
	$(JAVAC) -Xlint:-options --release 8 -d "$$tmp" $(BRIDGE_DIR)/AddaxJdbcBridge.java; \
	$(JAR) cfe $(BRIDGE_JAR) AddaxJdbcBridge -C "$$tmp" .; \
	ls -lh $(BRIDGE_JAR)

## test: Run unit tests across all packages
test:
	$(GO) test ./...

## check: Run gofmt check, go vet, and race-enabled unit tests
check:
	@unformatted=$$($(GOFMT) -l cmd internal web); \
	if [ -n "$$unformatted" ]; then \
		echo "Files not formatted with gofmt:"; \
		echo "$$unformatted"; \
		exit 1; \
	fi
	$(GO) vet ./...
	$(GO) test -race ./...

## install: Build and install Addax layout into PREFIX (default: /opt/app/addax)
install: build
	@mkdir -p "$(PREFIX)/bin" "$(PREFIX)/bridge/jdbc-bridge/drivers" "$(PREFIX)/conf" "$(PREFIX)/job" "$(PREFIX)/log"
	install -m 0755 $(BIN_DIR)/addax$(BIN_EXT) "$(PREFIX)/bin/addax$(BIN_EXT)"
	@if [ "$(GOOS)" != "windows" ]; then \
		install -m 0755 scripts/addax.sh "$(PREFIX)/bin/addax.sh"; \
	fi
	@if [ -f "$(PREFIX)/conf/core.json" ]; then \
		echo "Preserving existing $(PREFIX)/conf/core.json (new default saved to conf/core.json.default)"; \
		install -m 0644 conf/core.json "$(PREFIX)/conf/core.json.default"; \
	else \
		install -m 0644 conf/core.json "$(PREFIX)/conf/core.json"; \
	fi
	install -m 0644 bridge/README.md "$(PREFIX)/bridge/README.md"
	install -m 0644 $(BRIDGE_DIR)/AddaxJdbcBridge.java "$(PREFIX)/bridge/jdbc-bridge/AddaxJdbcBridge.java"
	install -m 0644 $(BRIDGE_DIR)/README.md "$(PREFIX)/bridge/jdbc-bridge/README.md"
	install -m 0644 $(BRIDGE_DIR)/USAGE.md "$(PREFIX)/bridge/jdbc-bridge/USAGE.md"
	install -m 0644 $(BRIDGE_DIR)/drivers/README.txt "$(PREFIX)/bridge/jdbc-bridge/drivers/README.txt"
	@if $(JAVAC) -version >/dev/null 2>&1; then \
		$(MAKE) build-bridge; \
	fi
	@if [ -f "$(BRIDGE_JAR)" ]; then \
		install -m 0644 "$(BRIDGE_JAR)" "$(PREFIX)/bridge/jdbc-bridge/addax-jdbc-bridge.jar"; \
	fi
	install -m 0644 job/job.json "$(PREFIX)/job/job.json"
	install -m 0644 LICENSE README.md "$(PREFIX)/"
	@echo "Installed Addax $(VERSION) to $(PREFIX)"

## dist: Package static release archive into dist/ (override GOOS/GOARCH/VERSION as needed)
dist:
	@if $(JAVAC) -version >/dev/null 2>&1; then \
		$(MAKE) build-bridge; \
	else \
		echo "Note: javac not available locally; skipping addax-jdbc-bridge.jar build"; \
	fi
	@stage="$(DIST_DIR)/addax-$(VERSION)"; \
	archive="addax-$(VERSION)-$(GOOS)-$(GOARCH)"; \
	rm -rf "$$stage"; \
	mkdir -p "$$stage/bin" "$$stage/bridge/jdbc-bridge/drivers" "$$stage/conf" "$$stage/job" "$$stage/log"; \
	CGO_ENABLED=0 GOOS=$(GOOS) GOARCH=$(GOARCH) $(GO) build -trimpath -ldflags="$(LDFLAGS)" -o "$$stage/bin/addax$(BIN_EXT)" ./cmd/addax; \
	if [ "$(GOOS)" != "windows" ]; then \
		install -m 0755 scripts/addax.sh "$$stage/bin/addax.sh"; \
	fi; \
	install -m 0644 bridge/README.md "$$stage/bridge/README.md"; \
	install -m 0644 $(BRIDGE_DIR)/AddaxJdbcBridge.java "$$stage/bridge/jdbc-bridge/AddaxJdbcBridge.java"; \
	install -m 0644 $(BRIDGE_DIR)/README.md "$$stage/bridge/jdbc-bridge/README.md"; \
	install -m 0644 $(BRIDGE_DIR)/USAGE.md "$$stage/bridge/jdbc-bridge/USAGE.md"; \
	install -m 0644 $(BRIDGE_DIR)/drivers/README.txt "$$stage/bridge/jdbc-bridge/drivers/README.txt"; \
	if [ -f "$(BRIDGE_JAR)" ]; then \
		install -m 0644 "$(BRIDGE_JAR)" "$$stage/bridge/jdbc-bridge/addax-jdbc-bridge.jar"; \
	fi; \
	install -m 0644 conf/core.json "$$stage/conf/core.json"; \
	install -m 0644 job/job.json "$$stage/job/job.json"; \
	install -m 0644 LICENSE README.md "$$stage/"; \
	if [ "$(GOOS)" = "windows" ]; then \
		(cd $(DIST_DIR) && rm -f "$$archive.zip" && zip -rq "$$archive.zip" "addax-$(VERSION)"); \
		out="$(DIST_DIR)/$$archive.zip"; \
	else \
		tar -C $(DIST_DIR) -czf "$(DIST_DIR)/$$archive.tar.gz" "addax-$(VERSION)"; \
		out="$(DIST_DIR)/$$archive.tar.gz"; \
	fi; \
	rm -rf "$$stage"; \
	if command -v sha256sum >/dev/null 2>&1; then \
		(cd $(DIST_DIR) && sha256sum "$$(basename "$$out")" > "$$(basename "$$out").sha256"); \
	else \
		(cd $(DIST_DIR) && shasum -a 256 "$$(basename "$$out")" > "$$(basename "$$out").sha256"); \
	fi; \
	ls -lh "$$out" "$$out.sha256"

## dist-linux: Shortcut to package static Linux amd64 tar.gz for server deployment
dist-linux:
	$(MAKE) dist GOOS=linux GOARCH=amd64

## clean: Remove build and packaging outputs
clean:
	rm -rf $(BIN_DIR) $(DIST_DIR) target $(BRIDGE_JAR) $(BRIDGE_DIR)/*.class

## help: Show available make targets
help:
	@grep -E '^## ' $(MAKEFILE_LIST) | sed 's/^## //' | awk '{idx=index($$0, ": "); printf "  %-14s %s\n", substr($$0, 1, idx-1), substr($$0, idx+2)}'
