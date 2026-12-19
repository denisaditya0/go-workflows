# go-workflows Makefile

# Go parameters
GOCMD=go
GOBUILD=$(GOCMD) build
GOCLEAN=$(GOCMD) clean
GOTEST=$(GOCMD) test
GOGET=$(GOCMD) get
GOMOD=$(GOCMD) mod
GOFMT=gofmt
GOLINT=golangci-lint
CUSTOM_GOLINT=./custom-gcl

# Test parameters
TEST_TIMEOUT=240s
TEST_FLAGS=-race -count=1 -v
TEST_SHORT_FLAGS=-short $(TEST_FLAGS)

# Build targets
.PHONY: all build clean test test-analyzer test-integration test-postgres test-backends lint fmt release notes

# Default target
all: build test lint

# Build the main project
build:
	@echo "Building go-workflows..."
	$(GOBUILD) -v ./...

# Run tests with short flag (excludes long-running tests)
test:
	@echo "Running tests..."
	$(GOTEST) $(TEST_SHORT_FLAGS) -timeout $(TEST_TIMEOUT) ./...

# Run all tests
test-integration:
	@echo "Running all tests..."
	$(GOTEST) $(TEST_FLAGS) -timeout $(TEST_TIMEOUT) ./...

# Run analyzer tests (the analyzer is a separate Go module)
test-analyzer:
	@echo "Running analyzer tests..."
	cd analyzer && $(GOTEST) $(TEST_FLAGS) -timeout $(TEST_TIMEOUT) ./...

# Run Postgres backend tests
test-postgres:
	@echo "Running Postgres backend tests..."
	$(GOTEST) $(TEST_FLAGS) -timeout $(TEST_TIMEOUT) github.com/denisaditya0/go-workflows/backend/postgres

# Run all backend tests
test-backends: test-postgres

custom-gcl:
	@echo "Checking if golangci-lint is installed..."
	@which $(GOLINT) > /dev/null || (echo "golangci-lint is not installed. Please install it first." && exit 1)
	@echo "Building custom linter plugin..."
	$(GOLINT) custom

# Lint the code
lint: custom-gcl
	@echo "Running linter..."
	$(CUSTOM_GOLINT) run

# Format the code
fmt:
	@echo "Formatting code..."
	$(GOFMT) -s -w .

# Clean build artifacts
clean:
	@echo "Cleaning..."
	$(GOCLEAN)
	rm -f coverage.out coverage.html
	rm -f report.xml

# Tag, push, and create the GitHub Release in one step so a pushed tag is never
# missing its Release. Usage:
#   make release TAG=v1.13.3 [NOTES=docs/release-notes/v1.13.3.md]
# NOTES is recommended; without it gh --generate-notes may be sparse for direct pushes.
release:
	@test -n "$(TAG)" || (echo "TAG is required: make release TAG=v1.13.3" && exit 1)
	@if [ "$$(git rev-parse --abbrev-ref HEAD)" != "main" ]; then echo "Must be on main."; exit 1; fi
	@if [ -n "$$(git status --porcelain)" ]; then echo "Working tree is not clean; commit first."; exit 1; fi
	@if git rev-parse -q --verify refs/tags/$(TAG) >/dev/null; then echo "Tag $(TAG) already exists."; exit 1; fi
	@if [ -n "$(NOTES)" ] && [ ! -f "$(NOTES)" ]; then echo "Notes file not found: $(NOTES)"; exit 1; fi
	@command -v gh >/dev/null || (echo "GitHub CLI (gh) is required." && exit 1)
	@echo "Building and vetting $(TAG)..."
	$(GOBUILD) ./...
	$(GOCMD) vet ./...
	@echo "Tagging $(TAG)..."
	git tag -a $(TAG) -m "$(TAG)"
	git push origin main $(TAG)
	@echo "Creating GitHub Release $(TAG)..."
	@if [ -n "$(NOTES)" ]; then \
		gh release create $(TAG) --title "$(TAG)" --notes-file "$(NOTES)" --verify-tag --latest; \
	else \
		gh release create $(TAG) --title "$(TAG)" --generate-notes --verify-tag --latest; \
	fi
	@echo "Released $(TAG): https://github.com/denisaditya0/go-workflows/releases/tag/$(TAG)"

# Scaffold docs/release-notes/<tag>.md from the commits in that release, using
# docs/release-notes/TEMPLATE.md. Run this before `make release`. Usage:
#   make notes TAG=v1.13.3
notes:
	@test -n "$(TAG)" || (echo "TAG is required: make notes TAG=v1.13.3" && exit 1)
	$(GOCMD) run ./scripts/releasenotes -tag=$(TAG)

