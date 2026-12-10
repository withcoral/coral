# syntax=docker/dockerfile:1.7
FROM docker.io/library/node:24-trixie-slim AS node
FROM docker.io/library/rust:1.100-trixie AS reel
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx \
 && apt-get update && apt-get install -y --no-install-recommends \
    clang cmake ninja-build pkg-config libssl-dev protobuf-compiler ffmpeg \
    openssl libnss3-tools postgresql postgresql-17-pgvector tini xvfb xauth libgtk-3-0t64 \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /workspace/apps/reef
COPY apps/reef/package*.json ./
RUN --mount=type=cache,target=/root/.npm npm ci
RUN npx playwright install --with-deps chromium
# The desktop suite packages Electron. The install keeps Electron's download in
# its cache, where packaging finds it. npm may skip the install script.
# A release bumps package.json and so rebuilds this layer; the cache mount keeps
# the zip, so a rebuild does not download it from GitHub again.
WORKDIR /workspace/apps/desktop
COPY apps/desktop/package*.json ./
# Both installs, npm's lifecycle script and the explicit one, use the mount.
RUN --mount=type=cache,target=/root/.npm \
    --mount=type=cache,id=reel-electron,target=/var/cache/electron \
    export electron_config_cache=/var/cache/electron \
 && npm ci \
 && node node_modules/electron/install.js \
 && version=$(node -p "require('./node_modules/electron/package.json').version") \
 && for zip in /var/cache/electron/*/electron-v"$version"-*.zip; do \
      mkdir -p "/root/.cache/electron/$(basename "$(dirname "$zip")")" \
      && cp "$zip" "/root/.cache/electron/$(basename "$(dirname "$zip")")/"; \
    done
WORKDIR /workspace
COPY . .
ARG TARGETARCH
ARG CORAL_GIT_SHA
ENV CORAL_GIT_SHA=$CORAL_GIT_SHA
# Every checkout that builds with the same builder shares this target cache,
# and COPY keeps each file's time from its checkout. Cargo reuses a crate
# whose files are older than its last build, which may have compiled another
# checkout's code. Touching every file first makes Cargo recompile the
# workspace crates this build uses from this checkout. Incremental
# compilation reuses what is unchanged by content, so a build with no Rust
# change takes under a minute more, not a cold build's several minutes.
# node_modules came from npm ci above, not from the checkout, and Cargo reads
# none of it.
RUN --mount=type=cache,id=reel-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=reel-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=reel-target-${TARGETARCH},target=/workspace/target,sharing=locked \
    find . -path ./target -prune -o -name node_modules -prune -o -exec touch -h {} + \
 && cargo build --locked -p coral-ee --bin coral-ee \
 && install -D target/debug/coral-ee /opt/reel/coral \
 && cargo test --locked -p coral-outbound --features transport --test container_network --no-run --message-format=json > /tmp/network-build.json \
 && node -e "const fs = require('node:fs'); const built = fs.readFileSync('/tmp/network-build.json', 'utf8').trim().split('\n').map(JSON.parse).find(x => x.reason === 'compiler-artifact' && x.target.name === 'container_network' && x.executable); if (!built) throw Error('Missing network acceptance binary'); fs.copyFileSync(built.executable, '/opt/reel/network-tests'); fs.chmodSync('/opt/reel/network-tests', 0o755)" \
 && rm /tmp/network-build.json
WORKDIR /workspace/apps/reef
ENTRYPOINT ["/usr/bin/tini", "-g", "--", "bash", "e2e/container/entry.sh"]
