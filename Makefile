.PHONY: install docker-build reef-docker-build docker-test image-scan rust-lint rust-checks script-tests
.PHONY: postgres-start postgres-url postgres-stop postgres-clean postgres-tests load-test
.PHONY: dependency-check advisory-check lint-migrations lint-proto protocol-level proto-compat reef-image-checks ee-boundary
.PHONY: chart-checks docs-checks

# Images build and test with Docker or Podman.
CONTAINER_ENGINE ?= $(shell command -v docker >/dev/null 2>&1 && echo docker || echo podman)
DOCKER_IMAGE ?= coral:local
CORAL_EXECUTOR_DOCKER_IMAGE ?= coral-run-executor:local
CORAL_WEB_DOCKER_IMAGE ?= coral-web:local
DOCKER_NO_CACHE ?= 0

RUST_WORKSPACE_TESTS = cargo nextest run --workspace --all-targets --locked --no-fail-fast

# Podman drops HEALTHCHECK unless it writes the Docker image format. Docker
# builds with `buildx build`: plain `docker build` ignores the builder that
# `docker buildx use` selects, which is how CI supplies a cached one. It needs
# --load so an image built by a container builder reaches the local store;
# Podman does not accept that flag.
define image_build
set -eu; \
case "$(DOCKER_NO_CACHE)" in \
  0|false|'') ;; \
  1|true) set -- --no-cache ;; \
  *) echo "DOCKER_NO_CACHE must be 0, 1, false, or true" >&2; exit 1 ;; \
esac; \
if $(CONTAINER_ENGINE) --version | grep -qi podman; then \
  set -- build "$$@" --format docker; \
else \
  set -- buildx build "$$@" --load; \
fi; \
$(CONTAINER_ENGINE) "$$@"
endef

# Installs the released binary, built from ee/crates/coral-ee, as `coral`.
# Cargo reports where it wrote the binary, wherever CARGO_TARGET_DIR or a
# build target put it. Like `cargo install`, it installs under
# CARGO_INSTALL_ROOT, then CARGO_HOME, then ~/.cargo; Cargo's `install.root`
# setting is not read.
install:
	set -eu; \
	built="$$(cargo build --locked --release -p coral-ee --bin coral-ee \
	  --message-format=json-render-diagnostics | \
	  grep '"reason":"compiler-artifact"' | grep '"name":"coral-ee"' | \
	  sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' | tail -n 1)"; \
	test -n "$$built"; \
	root="$${CARGO_INSTALL_ROOT:-$${CARGO_HOME:-$$HOME/.cargo}}"; \
	install -d "$$root/bin"; \
	install -m 0755 "$$built" "$$root/bin/coral"

# ----------------------------------------------------------------------------
# Images
# ----------------------------------------------------------------------------
# docker-build compiles this checkout into the runtime image. docker-test
# builds all three images and starts them together on fresh state. image-scan
# builds nothing: it fails on a fixable critical vulnerability in the images
# that docker-test built.
#
#   make docker-test
#   make image-scan
#   DOCKER_IMAGE=coral:test make docker-build
#   DOCKER_NO_CACHE=1 make docker-build
#   CONTAINER_ENGINE=podman make docker-test

docker-build:
	@git_sha=$$(git rev-parse --short HEAD); \
	$(image_build) --build-arg "CORAL_GIT_SHA=$$git_sha" --file docker/Dockerfile --target run-executor --tag "$(CORAL_EXECUTOR_DOCKER_IMAGE)" .
	@git_sha=$$(git rev-parse --short HEAD); \
	$(image_build) --build-arg "CORAL_GIT_SHA=$$git_sha" --file docker/Dockerfile --tag "$(DOCKER_IMAGE)" .

# Source-only image contracts run without a container engine and before a build.
reef-image-checks:
	node --test docker/reef-image.test.mjs

reef-docker-build: reef-image-checks
	@$(image_build) --file docker/Dockerfile.reef --tag "$(CORAL_WEB_DOCKER_IMAGE)" .

# The test runs from the recipe, not as a prerequisite: `make -j` runs
# prerequisites concurrently and would start it against a half-built image.
docker-test: docker-build reef-docker-build
	CONTAINER_ENGINE="$(CONTAINER_ENGINE)" CORAL_IMAGE="$(DOCKER_IMAGE)" \
	  CORAL_EXECUTOR_IMAGE="$(CORAL_EXECUTOR_DOCKER_IMAGE)" CORAL_WEB_IMAGE="$(CORAL_WEB_DOCKER_IMAGE)" docker/image-test.sh

# Scans the images that docker-build and reef-docker-build tag. It builds
# nothing: run it after them, as CI does after docker-test.
image-scan:
	CONTAINER_ENGINE="$(CONTAINER_ENGINE)" scripts/scan-images.sh "$(DOCKER_IMAGE)" "$(CORAL_EXECUTOR_DOCKER_IMAGE)" "$(CORAL_WEB_DOCKER_IMAGE)"

rust-lint: lint-migrations lint-proto protocol-level proto-compat dependency-check ee-boundary
	scripts/check-migrations.sh
	# A plain build at the root builds only the Apache-2.0 crates; prove they
	# stand alone without ee/ (ADR 0033).
	cargo check --locked
	cargo fmt --all -- --check
	cargo clippy --workspace --all-targets --locked -- -D warnings

rust-checks: rust-lint
	$(RUST_WORKSPACE_TESTS)
	# RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked

# Self-tests of the repository's shell checkers and staging publisher, run in
# throwaway git trees so `rust-lint` only runs the checkers themselves.
script-tests:
	buf --version >/dev/null 2>&1 || npm install --global @bufbuild/buf@$(BUF_VERSION)
	scripts/check-ee-boundary.test.sh
	scripts/check-protocol-level.test.sh
	scripts/check-proto-compat.test.sh
	scripts/publish-staging.test.sh
	node --test scripts/marketplace-next.test.mjs
	node --test scripts/check-docs.test.mjs

# ----------------------------------------------------------------------------
# ee/ boundary
# ----------------------------------------------------------------------------
# Checks that code outside ee/ does not reach into it (ADR 0033). CI runs it on
# every change; rust-checks runs it too.
#
#   make ee-boundary

ee-boundary:
	scripts/check-ee-boundary.sh

# ----------------------------------------------------------------------------
# Local Postgres-backed tests
# ----------------------------------------------------------------------------
# Runs the same normal Rust tests under the Postgres test selector.
# Backend-specific tests use coral-test-support's explicit database marker to
# return before arranging a fixture when the other Adapter is selected. When
# CORAL_TEST_POSTGRES_URL is set, the target uses that disposable test
# database. Otherwise it starts a containerized Postgres matching CI's major
# version and creates a fresh database inside the reusable container. Docker is
# preferred when both Docker and Podman are installed; set
# POSTGRES_CONTAINER_ENGINE=podman to
# choose Podman explicitly. The engine chooses an available localhost port by
# default; set LOCAL_POSTGRES_PORT=55432 if you need a stable host port.
#
#   make postgres-start   # start/wait for local containerized Postgres
#   make postgres-url     # print the local Postgres connection URL
#   make postgres-tests   # provision locally, then run the Rust repository gate
#   npm run test:e2e --prefix apps/reef -- --database postgres  # Reel product suite
#   POSTGRES_CONTAINER_ENGINE=podman make postgres-tests  # choose Podman
#   CORAL_TEST_POSTGRES_URL=... make postgres-tests  # use a disposable database
#   make postgres-stop    # stop the local Postgres container
#   make postgres-clean   # remove the local Postgres container

# Defaults and lifecycle behavior live in scripts/postgres.ts. These targets are
# CLI shortcuts only; command-line overrides cross bootstrap through environment.
postgres-start:
	@node scripts/postgres-cli.mjs start

postgres-url:
	@node scripts/postgres-cli.mjs url

postgres-stop:
	@node scripts/postgres-cli.mjs stop

postgres-clean:
	@node scripts/postgres-cli.mjs clean

# No recursive make invocation: make -n must remain side-effect free.
export CORAL_TEST_POSTGRES_URL LOCAL_POSTGRES_IMAGE LOCAL_POSTGRES_CONTAINER LOCAL_POSTGRES_PORT POSTGRES_CONTAINER_ENGINE

postgres-tests:
	@node scripts/postgres-tests.mjs $(RUST_WORKSPACE_TESTS) --profile postgres $(POSTGRES_NEXTEST_ARGS)

# Run coordination load harness. Not a gate: its cells (fan-out, emit,
# concurrent Runs) measure one busy Workspace against the probes the rest of the
# server runs. Options and reports are described in scripts/load.mjs.
#   make load-test LOAD_ARGS="--calls 30,101 --latency 0,5,20 --release"
#   make load-test LOAD_ARGS="--backend sqlite"
#   make load-test LOAD_ARGS="--cells fanout --mode hold"
load-test:
	@node scripts/load.mjs $(LOAD_ARGS)

# ----------------------------------------------------------------------------
# Dependency scan
# ----------------------------------------------------------------------------
# Two checks of the locked crates against deny.toml. Both require `cargo-deny`.
#
# dependency-check fails if a crate uses a license outside the allow-list,
# breaks a ban, or comes from anywhere but crates.io. Its result changes only
# with the lockfile or deny.toml, so rust-checks runs it.
#
# advisory-check fails if a crate has a RustSec advisory or is yanked. It
# fetches the advisory database, so its result can change with no change to
# the lockfile. rust-checks does not run it: a new advisory must not fail an
# unrelated pull request. .github/workflows/dependencies.yml runs it daily.
#
#   make dependency-check
#   make advisory-check

dependency-check:
	cargo deny --version >/dev/null 2>&1 || cargo install --locked cargo-deny
	cargo deny check bans licenses sources

advisory-check:
	cargo deny --version >/dev/null 2>&1 || cargo install --locked cargo-deny
	cargo deny check advisories

# ----------------------------------------------------------------------------
# Postgres migration linting
# ----------------------------------------------------------------------------
# Lints the Postgres-only migrations with Squawk. Settings live in
# .squawk.toml. Installs `squawk-cli` from npm, which ships a prebuilt binary.
#
#   make lint-migrations

lint-migrations:
	squawk --version >/dev/null 2>&1 || npm install --global squawk-cli
	squawk crates/coral-db/migrations/postgres/*.sql

# ----------------------------------------------------------------------------
# Protobuf linting and bindings
# ----------------------------------------------------------------------------
# Lints the protobufs of every crate that has a buf.yaml with Buf. Then
# generates their Rust bindings again and fails when the checked-in ones
# differ. Installs `@bufbuild/buf` from npm, which ships a prebuilt binary.
# rust-checks runs it too.
#
#   make lint-proto                        # check the protobufs and bindings
#   cargo run -p xtask -- generate-proto   # write the bindings again

# CI has no Buf on PATH and installs this one.
BUF_VERSION ?= 1.76.0

lint-proto:
	buf --version >/dev/null 2>&1 || npm install --global @bufbuild/buf@$(BUF_VERSION)
	set -eu; for crate in $(dir $(wildcard crates/*/buf.yaml)); do \
	  (cd "$$crate" && buf lint); \
	done
	cargo run -p xtask --locked -- generate-proto --check

# Checks the Run Executor link's protocol level against the newest release
# (ADR 0027, Versions). Needs the release tags. rust-checks runs it too.
#
#   make protocol-level

protocol-level: lint-proto
	scripts/check-protocol-level.sh

# Checks that every protobuf module keeps the wire of the newest release, so
# a peer one release back still works during a rolling upgrade (ADR 0046).
# Needs the release tags. rust-checks runs it too.
#
#   make proto-compat

proto-compat: lint-proto
	scripts/check-proto-compat.sh

# Lints, renders and validates the Helm chart, and runs its helm-unittest
# suites. Then tries each case the release's images.txt check must judge, and
# each release artifact the chart gates must read or refuse, and each
# release the upgrade gate must start from or skip.
# Needs helm, kubeconform, the helm-unittest plugin and yq.
chart-checks:
	./scripts/check-chart.sh
	./scripts/check-images-txt.test.sh
	./scripts/release-install-inputs.test.sh
	./scripts/chart-upgrade-from.test.sh

# Runs the 5 automated public docs checks (examples, coverage, cross-links,
# links, redirects/URL list) and their self-tests.
docs-checks:
	node scripts/check-docs.mjs
	node --test scripts/check-docs.test.mjs
