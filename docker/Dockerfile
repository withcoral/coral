# syntax=docker/dockerfile:1.7
# The server and the dedicated Run Executor share one binary layer.
# It is the released binary, built from ee/crates/coral-ee (ADR 0033).

FROM --platform=$BUILDPLATFORM debian:trixie-slim AS prep
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*
# The search model, in the read-only folder where Coral looks first. The
# values repeat coral_embed::MANIFEST. A test keeps them equal:
# crates/coral-embed/tests/server_image.rs. A file with another digest stops
# the build.
#
# Both downloads stay in a cache mount. A builder that keeps its mounts, as
# CI's does, rebuilds these layers without GitHub's release downloads, which
# fail at times. A kept file passes the same digest check as a new one.
RUN --mount=type=cache,id=coral-downloads,target=/var/cache/coral-downloads,sharing=locked \
    set -eu; \
    url=https://github.com/withcoral/coral-releases/releases/download/model-bge-small-en-v1.5-5c38ec7; \
    dir=/opt/coral/models/bge-small-en-v1.5; \
    kept="/var/cache/coral-downloads/${url##*/}"; \
    check() { \
        printf '%s\n' \
            '828e1496d7fabb79cfa4dcd84fa38625c0d3d21da474a00f08db0f559940cf35  model.onnx' \
            'd241a60d5e8f04cc1b2b3e9ef7a4921b27bf526d9f6050ab90f9267a1f9e5c66  tokenizer.json' \
            | sha256sum -c -; \
    }; \
    mkdir -p "$dir" "$kept"; \
    cd "$kept"; \
    check >/dev/null 2>&1 || for file in model.onnx tokenizer.json; do \
        curl -fsSL --retry 3 -o "$file" "$url/$file"; \
    done; \
    check; \
    install -m 0644 model.onnx tokenizer.json "$dir/"
RUN mkdir -p /state/coral && chmod 0775 /state/coral

FROM rust:1.100-trixie AS source
ARG TARGETARCH
ARG CORAL_GIT_SHA
# The release workflow passes 1: only a release build sends usage data.
ARG CORAL_RELEASE_BUILD=
# The release workflow passes the Release Date a License compares its expiry
# with (ADR 0038). A release build does not compile without one; any other
# build is dated by its commit, or by today without git.
ARG CORAL_RELEASE_DATE=
WORKDIR /src
COPY . .
# The v8 crate's build script downloads a prebuilt V8 archive, and stops the
# build when the archive has another digest than RUSTY_V8_ARCHIVE_SHA256. The
# values repeat [workspace.metadata.v8-archive] in Cargo.toml. A test keeps
# them equal: xtask/tests/v8_archive.rs.
RUN --mount=type=cache,id=coral-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=coral-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=coral-cargo-target-${TARGETARCH},target=/src/target,sharing=locked \
    set -eu; \
    test -n "$CORAL_GIT_SHA"; \
    case "$TARGETARCH" in \
    amd64) v8_sha=c5182b69b5530da17d086a99deb595509af439cc26cc3612713087ebd75b7894 ;; \
    arm64) v8_sha=cba08428385cbcd7f62e0ebd47646a65656372d6e762356f7212cb0d5dfafbe7 ;; \
    *) echo "unsupported TARGETARCH: $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    RUSTY_V8_ARCHIVE_SHA256="$v8_sha" cargo build --locked --release -p coral-ee --bin coral-ee; \
    install -D -m 0755 target/release/coral-ee /coral

FROM gcr.io/distroless/cc-debian13:nonroot AS binary
COPY --from=source /coral /usr/local/bin/coral
HEALTHCHECK --interval=5s --timeout=3s --start-period=30s --retries=6 CMD ["/usr/local/bin/coral", "health-check"]

# This target has no model or volume. The chart passes the subcommand and
# arguments explicitly so it can also run the server image during upgrades.
FROM binary AS run-executor
USER 65532:65532
ENV CORAL_HEALTHCHECK_ADDR=127.0.0.1:14558
ENTRYPOINT ["/usr/local/bin/coral"]
CMD ["run-executor"]

FROM binary AS runtime
COPY --from=prep --chown=0:0 /opt/coral/ /opt/coral/
# Copy the parent so Docker and Podman keep mode 0775 for --user <uid>:0.
COPY --from=prep --chown=0:0 /state/ /var/lib/
ENV CORAL_CONFIG_DIR=/var/lib/coral/config \
    HOME=/var/lib/coral
USER 65532:0
ENTRYPOINT ["/usr/local/bin/coral", "--container"]
