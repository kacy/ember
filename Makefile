.PHONY: build release test fmt fmt-check lint doc-check typecheck check clean \
       docker-build docker-run \
       release-patch release-minor release-major \
       bench bench-micro bench-compare bench-quick bench-memory bench-full \
       helm-lint helm-template proto-go proto-py proto-ts \
       cluster cluster-stop cluster-status cluster-clean

PITH ?= pith
PITH_CPU ?= native
BIN_DIR = bin

# extract the package version from pith.toml and Helm chart version
VERSION = $(shell sed -n 's/^version = "\(.*\)"/\1/p' pith.toml)
CHART_VERSION = $(shell sed -n 's/^version: \(.*\)/\1/p' helm/ember/Chart.yaml)

build:
	@mkdir -p $(BIN_DIR)
	$(PITH) build src/main.pith -o $(BIN_DIR)/ember-server
	$(PITH) build src/cli_main.pith -o $(BIN_DIR)/ember-cli

release:
	@mkdir -p $(BIN_DIR)
	PITH_CPU=$(PITH_CPU) $(PITH) build --release src/main.pith -o $(BIN_DIR)/ember-server
	PITH_CPU=$(PITH_CPU) $(PITH) build --release src/cli_main.pith -o $(BIN_DIR)/ember-cli

test:
	bash scripts/run-tests.sh

fmt:
	$(PITH) fmt src/*.pith

fmt-check:
	$(PITH) fmt --check src/*.pith

typecheck:
	$(PITH) check --json
	$(PITH) check --json src/cli_main.pith
	$(PITH) check --json src/bench_micro.pith
	@for f in src/test_*.pith; do $(PITH) check --json "$$f" >/dev/null || exit 1; done

lint:
	$(PITH) lint --json src/*.pith

doc-check:
	$(PITH) doc --check src/*.pith

check: fmt-check typecheck lint doc-check test

clean:
	rm -rf $(BIN_DIR)

docker-build:
	docker build -t ember:latest .

docker-run: docker-build
	docker run --rm -p 6379:6379 ember:latest

cluster:        ## start a 3-node local dev cluster (ports 6379–6381)
	@bash scripts/dev-cluster.sh start

cluster-stop:   ## stop the local dev cluster
	@bash scripts/dev-cluster.sh stop

cluster-status: ## show cluster health
	@bash scripts/dev-cluster.sh status

cluster-clean:  ## stop cluster and remove all data
	@bash scripts/dev-cluster.sh clean

bench-micro:
	@mkdir -p $(BIN_DIR)
	PITH_CPU=$(PITH_CPU) $(PITH) build --release src/bench_micro.pith -o $(BIN_DIR)/ember-bench-micro
	./$(BIN_DIR)/ember-bench-micro

bench: bench-micro

bench-compare: release
	EMBER_BIN=./$(BIN_DIR)/ember-server EMBER_CLI=./$(BIN_DIR)/ember-cli bash bench/bench.sh

bench-quick: release
	EMBER_BIN=./$(BIN_DIR)/ember-server EMBER_CLI=./$(BIN_DIR)/ember-cli bash bench/bench-quick.sh

bench-memory: release
	EMBER_BIN=./$(BIN_DIR)/ember-server EMBER_CLI=./$(BIN_DIR)/ember-cli bash bench/bench-memory.sh

bench-full: release
	EMBER_BIN=./$(BIN_DIR)/ember-server EMBER_CLI=./$(BIN_DIR)/ember-cli bash bench/compare-redis.sh

# --- versioning & releases ---
#
# usage:
#   make release-patch   # 0.5.0 -> 0.5.1
#   make release-minor   # 0.5.0 -> 0.6.0
#   make release-major   # 0.5.0 -> 1.0.0
#
# pushing the v* tag triggers .github/workflows/release.yml to build release
# binaries, publish multi-arch Docker images, create the GitHub Release,
# publish emberdb (npm) and ember-py (PyPI), and update the Homebrew formula.

define do-release
	@git diff --quiet && git diff --cached --quiet || { echo "error: working tree has uncommitted changes; commit or stash them before releasing" >&2; exit 1; }
	@branch=$$(git rev-parse --abbrev-ref HEAD); [ "$$branch" = "main" ] || { echo "error: releases must be cut from 'main' (currently on '$$branch')" >&2; exit 1; }
	@echo "bumping version: $(VERSION) -> $(1) (helm chart: $(CHART_VERSION) -> $(2))"
	@sed -e 's/^version = "[^"]*"/version = "$(1)"/' pith.toml > pith.toml.tmp && mv pith.toml.tmp pith.toml
	@sed -e 's/^pub EMBER_VERSION := "[^"]*"/pub EMBER_VERSION := "$(1)"/' src/main.pith > src/main.pith.tmp && mv src/main.pith.tmp src/main.pith
	@sed -e 's/^pub EMBER_SERVER_VERSION := "[^"]*"/pub EMBER_SERVER_VERSION := "$(1)"/' src/engine.pith > src/engine.pith.tmp && mv src/engine.pith.tmp src/engine.pith
	@sed -e 's/^EMBER_CLI_VERSION := "[^"]*"/EMBER_CLI_VERSION := "$(1)"/' src/cli_main.pith > src/cli_main.pith.tmp && mv src/cli_main.pith.tmp src/cli_main.pith
	@sed \
		-e 's/^version: .*/version: $(2)/' \
		-e 's/^appVersion: "[^"]*"/appVersion: "$(1)"/' \
		helm/ember/Chart.yaml > helm/ember/Chart.yaml.tmp && mv helm/ember/Chart.yaml.tmp helm/ember/Chart.yaml
	@$(MAKE) check
	git add pith.toml src/main.pith src/engine.pith src/cli_main.pith helm/ember/Chart.yaml
	git commit -m "release: v$(1)"
	git tag -a "v$(1)" -m "v$(1)"
	@echo ""
	@echo "tagged v$(1). push with (triggers GitHub Release workflow):"
	@echo "  git push && git push --tags"
endef

release-patch:
	$(eval V := $(subst ., ,$(VERSION)))
	$(eval CV := $(subst ., ,$(CHART_VERSION)))
	$(call do-release,$(word 1,$(V)).$(word 2,$(V)).$(shell expr $(word 3,$(V)) + 1),$(word 1,$(CV)).$(word 2,$(CV)).$(shell expr $(word 3,$(CV)) + 1))

release-minor:
	$(eval V := $(subst ., ,$(VERSION)))
	$(eval CV := $(subst ., ,$(CHART_VERSION)))
	$(call do-release,$(word 1,$(V)).$(shell expr $(word 2,$(V)) + 1).0,$(word 1,$(CV)).$(shell expr $(word 2,$(CV)) + 1).0)

release-major:
	$(eval V := $(subst ., ,$(VERSION)))
	$(eval CV := $(subst ., ,$(CHART_VERSION)))
	$(call do-release,$(shell expr $(word 1,$(V)) + 1).0.0,$(shell expr $(word 1,$(CV)) + 1).0.0)

# --- proto ---

proto-go:
	cd clients/ember-go && $(MAKE) proto-gen

proto-py:
	cd clients/ember-py && $(MAKE) proto-gen

proto-ts:
	cd clients/ember-ts && $(MAKE) proto-gen

# --- helm ---

helm-lint:
	helm lint helm/ember

helm-template:
	helm template ember helm/ember
