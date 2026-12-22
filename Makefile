.PHONY: build release test fmt fmt-check clippy check clean docker-build docker-run \
       release-patch release-minor release-major \
       publish publish-dry-run bench bench-core bench-protocol bench-compare bench-quick \
       bench-memory bench-full \
       helm-lint helm-template proto-gen proto-go proto-py proto-ts \
       cluster cluster-stop cluster-status cluster-clean

# extract the workspace version from the root Cargo.toml and Helm chart version
VERSION = $(shell sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml)
CHART_VERSION = $(shell sed -n 's/^version: \(.*\)/\1/p' helm/ember/Chart.yaml)

build:
	cargo build

release:
	cargo build --release

test:
	cargo test --workspace --features protobuf,grpc,vector,encryption -- --test-threads=1

fmt:
	cargo fmt --all

fmt-check:
	cargo fmt --all --check

clippy:
	cargo clippy --workspace --features protobuf,grpc,vector,encryption -- -D warnings

check: fmt-check clippy test

clean:
	cargo clean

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

bench:
	cargo bench --workspace

bench-core:
	cargo bench -p emberkv-core

bench-protocol:
	cargo bench -p ember-protocol

bench-compare:
	cargo build --release -p ember-server --features jemalloc
	bash bench/bench.sh

bench-quick:
	cargo build --release -p ember-server --features jemalloc
	bash bench/bench-quick.sh

bench-memory:
	cargo build --release -p ember-server --features jemalloc
	bash bench/bench-memory.sh

bench-full:
	cargo build --release -p ember-server --features jemalloc
	bash bench/compare-redis.sh

# --- versioning & releases ---
#
# usage:
#   make release-patch   # 0.1.0 -> 0.1.1
#   make release-minor   # 0.1.0 -> 0.2.0
#   make release-major   # 0.1.0 -> 1.0.0
#
# pushing the v* tag triggers .github/workflows/release.yml to build release
# binaries, publish multi-arch Docker images, create the GitHub Release,
# publish emberdb (npm) and ember-py (PyPI), and update the Homebrew formula.

define do-release
	@git diff --quiet && git diff --cached --quiet || { echo "error: working tree has uncommitted changes; commit or stash them before releasing" >&2; exit 1; }
	@branch=$$(git rev-parse --abbrev-ref HEAD); [ "$$branch" = "main" ] || { echo "error: releases must be cut from 'main' (currently on '$$branch')" >&2; exit 1; }
	@echo "bumping version: $(VERSION) -> $(1) (helm chart: $(CHART_VERSION) -> $(2))"
	@sed \
		-e 's/^version = "[^"]*"/version = "$(1)"/' \
		-e 's/^\([a-z0-9_-]* = { version = \)"[^"]*"\(, path = "crates\/\)/\1"$(1)"\2/' \
		Cargo.toml > Cargo.toml.tmp && mv Cargo.toml.tmp Cargo.toml
	@sed \
		-e 's/^version: .*/version: $(2)/' \
		-e 's/^appVersion: "[^"]*"/appVersion: "$(1)"/' \
		helm/ember/Chart.yaml > helm/ember/Chart.yaml.tmp && mv helm/ember/Chart.yaml.tmp helm/ember/Chart.yaml
	@$(MAKE) check
	git add Cargo.toml Cargo.lock helm/ember/Chart.yaml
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

# --- crates.io publishing ---
#
# usage:
#   make publish-dry-run  # verify all crates can be packaged
#   make publish          # publish all crates to crates.io (requires login)
#
# crates are published in dependency order:
#   1. ember-persistence, ember-protocol (no internal deps)
#   2. ember-cluster (depends on protocol)
#   3. emberkv-core (depends on persistence, protocol)
#   4. ember-server (depends on core, protocol, persistence, cluster)
#   5. ember-client (depends on protocol)
#   6. emberkv-cli (depends on protocol, client)

CRATES_ORDER = ember-persistence ember-protocol ember-cluster emberkv-core ember-server ember-client emberkv-cli

publish-dry-run:
	@echo "dry run: checking all crates can be packaged..."
	cargo publish --workspace --dry-run
	cargo publish --workspace --dry-run --all-features
	@echo "all crates passed dry run"

publish:
	@echo "publishing crates to crates.io..."
	@echo "note: each crate needs time to index before dependents can be published"
	@for crate in $(CRATES_ORDER); do \
		echo ""; \
		echo "publishing $$crate..."; \
		cargo publish -p $$crate || exit 1; \
		echo "waiting for crates.io to index $$crate..."; \
		sleep 30; \
	done
	@echo ""
	@echo "all crates published successfully"

# --- proto ---

proto-gen:
	mkdir -p crates/ember-server/proto/ember/v1 && cp proto/ember/v1/ember.proto crates/ember-server/proto/ember/v1/ember.proto
	cargo build -p ember-server --features grpc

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

