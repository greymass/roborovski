# Roborovski Workspace Makefile

# Configuration
BINDIR := bin
SERVICES := actionindex coreverify apiproxy coreindex roboutil txindex
NPROC := $(shell nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 4)
VERSION ?= $(shell git describe --tags --match 'v[0-9]*.[0-9]*.[0-9]*' --exclude '*/*' --always --dirty 2>/dev/null || echo "dev")

# All modules (libraries + services) for tagging
MODULES := $(shell find . -name "go.mod" -type f | sed 's|./||; s|/go.mod||' | sort)

# =============================================================================
# Main Targets
# =============================================================================

.PHONY: help
help: ## Show this help message
	@echo "Roborovski Workspace Commands:"
	@echo ""
	@echo "Main:"
	@grep -E '^(build|install|clean|test|verify|tidy|format|check):.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-25s %s\n", $$1, $$2}'
	@echo ""
	@echo "Individual Services (build/<name>, install/<name>):"
	@echo "  $(SERVICES)" | fold -s -w 70 | sed 's/^/  /'
	@echo ""
	@echo "Release:"
	@grep -E '^(set-version|tag-list|tag|tag-push|release|release-build):.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-25s %s\n", $$1, $$2}'
	@echo ""
	@echo "Other:"
	@grep -E '^(uninstall|list):.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-25s %s\n", $$1, $$2}'

.PHONY: build
build: ## Build all services to ./bin
	@$(MAKE) -j$(NPROC) $(addprefix build/,$(SERVICES)) --no-print-directory
	@echo ""
	@echo "✅ All services built to ./$(BINDIR)/"

.PHONY: install
install: ## Install all services to GOPATH/bin
	@$(MAKE) -j$(NPROC) $(addprefix install/,$(SERVICES)) --no-print-directory
	@echo ""
	@echo "✅ All services installed"

.PHONY: clean
clean: ## Remove build artifacts
	@echo "Cleaning build artifacts..."
	@rm -f $(BINDIR)/*[!.gitkeep]
	@for mod in $$(awk '/use \(/{flag=1;next}/\)/{flag=0}flag' go.work | tr -d '\t'); do \
		(cd $$mod && go clean) || true; \
	done
	@echo "✅ Clean complete"

.PHONY: test-version
test-version:
	@sh tools/test-version.sh "$(MAKE)"

.PHONY: test
test: test-version ## Run tests for all modules
	@echo "Testing all workspace modules..."
	@go test -p 1 $(GOTEST_FLAGS) $$(awk '/use \(/{flag=1;next}/\)/{flag=0}flag' go.work | tr -d '\t' | sed 's|$$|/...|')
	@echo ""
	@echo "✅ All tests passed"

.PHONY: verify
verify: ## Full validation (tidy + build + test)
	@$(MAKE) tidy --no-print-directory
	@$(MAKE) build --no-print-directory
	@$(MAKE) test --no-print-directory
	@echo ""
	@echo "✅ Workspace verification complete"

.PHONY: tidy
tidy: ## Sync workspace dependencies
	@echo "Syncing workspace..."
	@go work sync
	@echo "✅ Workspace synced"

.PHONY: format
format: ## Format all Go source with gofmt
	@echo "Formatting Go source..."
	@gofmt -w -l libraries services tools
	@echo "✅ Format complete"

.PHONY: check
check: ## Check formatting without modifying (CI-friendly)
	@unformatted=$$(gofmt -l libraries services tools); \
	if [ -n "$$unformatted" ]; then \
		echo "❌ The following files are not formatted (run 'make format'):"; \
		echo "$$unformatted"; \
		exit 1; \
	fi; \
	echo "✅ All files formatted"

.PHONY: coverage
coverage: ## Show test coverage for all modules
	@echo "Module|Coverage"
	@echo "------|--------"
	@for lib in libraries/*/; do \
		name=$$(basename "$$lib"); \
		cov=$$(go test -cover "./$$lib..." 2>/dev/null | grep -o '[0-9]*\.[0-9]*%' | head -1); \
		[ -z "$$cov" ] && cov="0.0%"; \
		echo "$$name|$$cov"; \
	done
	@for svc in services/*/; do \
		name=$$(basename "$$svc"); \
		cov=$$(go test -cover "./$$svc..." 2>/dev/null | grep -o '[0-9]*\.[0-9]*%' | tail -1); \
		[ -z "$$cov" ] && cov="0.0%"; \
		echo "$$name|$$cov"; \
	done

# =============================================================================
# Other Targets
# =============================================================================

.PHONY: uninstall
uninstall: ## Remove installed binaries from GOPATH/bin
	@echo "Uninstalling services..."
	@GOPATH=$${GOPATH:-$$(go env GOPATH)}; \
	for svc in $(SERVICES); do \
		if [ -f "$$GOPATH/bin/$$svc" ]; then \
			echo "==> Removing $$svc"; \
			rm -f "$$GOPATH/bin/$$svc"; \
		fi; \
	done
	@echo "✅ Uninstall complete"

.PHONY: list
list: ## List all modules in workspace
	@echo "Workspace modules:"
	@awk '/use \(/{flag=1;next}/\)/{flag=0}flag' go.work | tr -d '\t'

.PHONY: version
version:
	@echo "$(VERSION)"

# =============================================================================
# Helper Functions
# =============================================================================

# Check if rebuild is needed: $(call needs_rebuild,binary,service_dir)
define needs_rebuild
$(shell \
	target=$(BINDIR)/$(1); \
	if [ ! -f "$$target" ] || [ Makefile -nt "$$target" ]; then \
		echo "1"; \
	elif [ "$$(find $(2) -name '*.go' -newer $$target 2>/dev/null | wc -l | tr -d ' ')" != "0" ]; then \
		echo "1"; \
	elif [ "$$(find libraries -name '*.go' -newer $$target 2>/dev/null | wc -l | tr -d ' ')" != "0" ]; then \
		echo "1"; \
	else \
		echo "0"; \
	fi \
)
endef

# =============================================================================
# Individual Build Targets (build/<service>)
# =============================================================================

.PHONY: build/actionindex
build/actionindex:
	@if [ "$(call needs_rebuild,actionindex,services/actionindex)" = "1" ]; then \
		echo "==> Building actionindex"; \
		go build -ldflags "-X main.Version=$(VERSION)" -o $(BINDIR)/actionindex ./services/actionindex/cmd/actionindex; \
	else \
		echo "==> actionindex is up to date"; \
	fi

.PHONY: build/coreverify
build/coreverify:
	@if [ "$(call needs_rebuild,coreverify,services/coreverify)" = "1" ]; then \
		echo "==> Building coreverify"; \
		go build -ldflags "-X main.Version=$(VERSION)" -o $(BINDIR)/coreverify ./services/coreverify/cmd/coreverify; \
	else \
		echo "==> coreverify is up to date"; \
	fi

.PHONY: build/apiproxy
build/apiproxy:
	@if [ "$(call needs_rebuild,apiproxy,services/apiproxy)" = "1" ]; then \
		echo "==> Building apiproxy"; \
		go build -ldflags "-X main.Version=$(VERSION)" -o $(BINDIR)/apiproxy ./services/apiproxy/cmd/apiproxy; \
	else \
		echo "==> apiproxy is up to date"; \
	fi

.PHONY: build/coreindex
build/coreindex:
	@if [ "$(call needs_rebuild,coreindex,services/coreindex)" = "1" ]; then \
		echo "==> Building coreindex"; \
		go build -ldflags "-X main.Version=$(VERSION)" -o $(BINDIR)/coreindex ./services/coreindex/cmd/coreindex; \
	else \
		echo "==> coreindex is up to date"; \
	fi

.PHONY: build/roboutil
build/roboutil:
	@if [ "$(call needs_rebuild,roboutil,services/roboutil services/coreindex)" = "1" ]; then \
		echo "==> Building roboutil"; \
		go build -ldflags "-X main.Version=$(VERSION)" -o $(BINDIR)/roboutil ./services/roboutil/cmd/roboutil; \
	else \
		echo "==> roboutil is up to date"; \
	fi

.PHONY: build/txindex
build/txindex:
	@if [ "$(call needs_rebuild,txindex,services/txindex)" = "1" ]; then \
		echo "==> Building txindex"; \
		go build -ldflags "-X main.Version=$(VERSION)" -o $(BINDIR)/txindex ./services/txindex/cmd/txindex; \
	else \
		echo "==> txindex is up to date"; \
	fi

# =============================================================================
# Individual Install Targets (install/<service>)
# =============================================================================

.PHONY: install/actionindex
install/actionindex:
	@echo "==> Installing actionindex"
	@go install ./services/actionindex/cmd/actionindex

.PHONY: install/coreverify
install/coreverify:
	@echo "==> Installing coreverify"
	@go install ./services/coreverify/cmd/coreverify

.PHONY: install/apiproxy
install/apiproxy:
	@echo "==> Installing apiproxy"
	@go install ./services/apiproxy/cmd/apiproxy

.PHONY: install/coreindex
install/coreindex:
	@echo "==> Installing coreindex"
	@go install ./services/coreindex/cmd/coreindex

.PHONY: install/roboutil
install/roboutil:
	@echo "==> Installing roboutil"
	@go install ./services/roboutil/cmd/roboutil

.PHONY: install/txindex
install/txindex:
	@echo "==> Installing txindex"
	@go install ./services/txindex/cmd/txindex

# =============================================================================
# Release Targets
# =============================================================================

.PHONY: set-version
set-version: ## Require sibling modules at VERSION in every go.mod (requires VERSION=vX.Y.Z)
	@if ! echo "$(VERSION)" | grep -qE '^v[0-9]+\.[0-9]+\.[0-9]+'; then \
		echo "Error: VERSION must be in format vX.Y.Z. Usage: make set-version VERSION=v1.0.0"; \
		exit 1; \
	fi
	@for mod in $(MODULES); do \
		for dep in $$(sed -nE 's#^[[:space:]]*(require[[:space:]]+)?(github\.com/greymass/roborovski/[^[:space:]]+)[[:space:]]+v[^[:space:]]+.*#\2#p' $$mod/go.mod); do \
			(cd $$mod && go mod edit -require=$$dep@$(VERSION)) || exit 1; \
		done; \
	done
	@echo "✅ Sibling modules required at $(VERSION)"

.PHONY: tag-list
tag-list: ## List all tags that would be created for VERSION
	@if [ "$(VERSION)" = "dev" ] || [ -z "$(VERSION)" ]; then \
		echo "Error: VERSION is required. Usage: make tag-list VERSION=v1.0.0-beta1"; \
		exit 1; \
	fi
	@echo "Tags to be created for $(VERSION):"
	@echo ""
	@echo "  $(VERSION)  (root tag)"
	@for mod in $(MODULES); do \
		echo "  $$mod/$(VERSION)"; \
	done
	@echo ""
	@echo "Total: $$(echo $(MODULES) | wc -w | tr -d ' ') module tags + 1 root tag"

.PHONY: tag
tag: ## Create git tags for all modules (requires VERSION=vX.Y.Z)
	@if [ "$(VERSION)" = "dev" ] || [ -z "$(VERSION)" ]; then \
		echo "Error: VERSION is required. Usage: make tag VERSION=v1.0.0-beta1"; \
		exit 1; \
	fi
	@if ! echo "$(VERSION)" | grep -qE '^v[0-9]+\.[0-9]+\.[0-9]+'; then \
		echo "Error: VERSION must be in format vX.Y.Z (e.g., v1.0.0-beta1)"; \
		exit 1; \
	fi
	@if [ -n "$$(git status --porcelain)" ]; then \
		echo "Error: Working directory is not clean. Commit or stash changes first."; \
		exit 1; \
	fi
	@echo "Creating tags for $(VERSION)..."
	@git tag -a "$(VERSION)" -m "Release $(VERSION)" 2>/dev/null || echo "  $(VERSION) already exists, skipping"
	@for mod in $(MODULES); do \
		tag="$$mod/$(VERSION)"; \
		if git rev-parse "$$tag" >/dev/null 2>&1; then \
			echo "  $$tag already exists, skipping"; \
		else \
			git tag -a "$$tag" -m "Release $$mod $(VERSION)"; \
			echo "  Created $$tag"; \
		fi; \
	done
	@echo ""
	@echo "✅ Tags created. Run 'make tag-push VERSION=$(VERSION)' to push to origin."

.PHONY: tag-push
tag-push: ## Push VERSION's module tags, then its root tag alone so GitHub starts the release workflow
	@if ! git rev-parse -q --verify "refs/tags/$(VERSION)" >/dev/null; then \
		echo "Error: tag $(VERSION) does not exist. Usage: make tag-push VERSION=v1.0.0"; \
		exit 1; \
	fi
	@echo "Pushing module tags for $(VERSION) to origin..."
	@git push origin $(foreach mod,$(MODULES),refs/tags/$(mod)/$(VERSION))
	@echo "Pushing $(VERSION) to origin on its own..."
	@git push origin refs/tags/$(VERSION)
	@echo ""
	@echo "✅ Tags pushed to origin"

.PHONY: tag-delete
tag-delete: ## Delete all tags for VERSION (local only, requires VERSION=vX.Y.Z)
	@if [ "$(VERSION)" = "dev" ] || [ -z "$(VERSION)" ]; then \
		echo "Error: VERSION is required. Usage: make tag-delete VERSION=v1.0.0-beta1"; \
		exit 1; \
	fi
	@echo "Deleting local tags for $(VERSION)..."
	@git tag -d "$(VERSION)" 2>/dev/null || true
	@for mod in $(MODULES); do \
		git tag -d "$$mod/$(VERSION)" 2>/dev/null || true; \
	done
	@echo ""
	@echo "✅ Local tags deleted. Remote tags must be deleted manually if needed."

.PHONY: release-build
release-build: clean ## Build static linux/amd64 binaries for release (requires VERSION=vX.Y.Z)
	@if [ "$(VERSION)" = "dev" ] || [ -z "$(VERSION)" ]; then \
		echo "Error: VERSION is required. Usage: make release-build VERSION=v1.0.0"; \
		exit 1; \
	fi
	@for svc in $(SERVICES); do \
		echo "==> Building $$svc (linux/amd64, static)"; \
		CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
			-ldflags "-X main.Version=$(VERSION)" \
			-o $(BINDIR)/$$svc ./services/$$svc/cmd/$$svc || exit 1; \
	done
	@echo ""
	@echo "✅ Release binaries built to ./$(BINDIR)/"

.PHONY: release
release: ## Full release: verify + set-version + commit + tag + push master + push tags (requires VERSION=vX.Y.Z)
	@if [ "$(VERSION)" = "dev" ] || [ -z "$(VERSION)" ]; then \
		echo "Error: VERSION is required. Usage: make release VERSION=v1.0.0-beta1"; \
		exit 1; \
	fi
	@if ! echo "$(VERSION)" | grep -qE '^v[0-9]+\.[0-9]+\.[0-9]+'; then \
		echo "Error: VERSION must be in format vX.Y.Z (e.g., v1.0.0-beta1)"; \
		exit 1; \
	fi
	@if [ "$$(git rev-parse --abbrev-ref HEAD)" != master ]; then \
		echo "Error: releases are cut from master, not $$(git rev-parse --abbrev-ref HEAD)."; \
		exit 1; \
	fi
	@if [ -n "$$(git status --porcelain)" ]; then \
		echo "Error: Working directory is not clean. Commit or stash changes first."; \
		exit 1; \
	fi
	@$(MAKE) verify --no-print-directory
	@$(MAKE) set-version VERSION=$(VERSION) --no-print-directory
	@git add -- ':(glob)**/go.mod' ':(glob)**/go.sum'
	@if git diff --cached --quiet; then \
		echo "Sibling modules already required at $(VERSION), no commit needed"; \
	else \
		git commit -q -m "Require sibling modules at $(VERSION)" && echo "✅ Committed sibling versions for $(VERSION)"; \
	fi
	@$(MAKE) tag VERSION=$(VERSION) --no-print-directory
	@echo "Pushing master to origin..."
	@git push origin master
	@$(MAKE) tag-push VERSION=$(VERSION) --no-print-directory
	@echo ""
	@echo "✅ Release $(VERSION) complete"
