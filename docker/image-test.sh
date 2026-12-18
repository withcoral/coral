#!/bin/sh
# Image tests for Coral, Reef and the Run Executor, on fresh state only.
#
#   docker/image-test.sh [runtime] [reef] [pair] [run-executor]
#
# With no argument it runs all four parts. A workflow that holds one image
# names the part it can run:
#
#   runtime       needs CORAL_IMAGE and CORAL_WEB_IMAGE: the entrypoint contract and a serving
#                 runtime.
#   reef          needs CORAL_WEB_IMAGE: the accepted and rejected
#                 configurations.
#   pair          needs both: a first start, with Reef in the runtime's
#                 network namespace and every listener answering health and
#                 readiness.
#   run-executor  needs all three images: a Run Executor in its own container dials the
#                 runtime across a container network and runs a Program.
#
# Product journeys belong to Reel, which runs the same binaries. Each probe
# runs inside a container, so nothing is published on the host and the script
# works with Docker or Podman.
set -eu

ENGINE=${CONTAINER_ENGINE:-docker}
CORAL_IMAGE=${CORAL_IMAGE:-coral:local}
CORAL_EXECUTOR_IMAGE=${CORAL_EXECUTOR_IMAGE:-coral-run-executor:local}
CORAL_WEB_IMAGE=${CORAL_WEB_IMAGE:-coral-web:local}
prefix="coral-image-test-$$"
config_path=/var/lib/coral/config/config.toml
secret=coral-web-test-session-secret-0123456789abcdef
run_executor_token=coral-image-test-run-executor-token-0123456789
containers=
volumes=
networks=
# Set by new_volume/new_network/start for the caller. These helpers record what
# they create so cleanup can reach it, which means they must run in this shell.
volume=
network=
container=

cleanup() {
    for name in $containers; do
        "$ENGINE" rm -f "$name" >/dev/null 2>&1 || true
    done
    for name in $volumes; do
        "$ENGINE" volume rm "$name" >/dev/null 2>&1 || true
    done
    for name in $networks; do
        "$ENGINE" network rm "$name" >/dev/null 2>&1 || true
    done
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

fail() {
    echo "image-test: $1" >&2
    exit 1
}

new_volume() {
    volume="$prefix-$1"
    "$ENGINE" volume create "$volume" >/dev/null
    volumes="$volumes $volume"
}

new_network() {
    network="$prefix-$1"
    "$ENGINE" network create "$network" >/dev/null
    networks="$networks $network"
}

# start <name> <image> [run options...]
start() {
    container="$prefix-$1"
    image=$2
    shift 2
    containers="$containers $container"
    "$ENGINE" run -d --health-interval=1s --name "$container" "$@" "$image" >/dev/null
}

remove() {
    "$ENGINE" rm -f "$1" >/dev/null
}

logs() {
    "$ENGINE" logs "$1" 2>&1
}

state() {
    "$ENGINE" inspect --format '{{.State.Status}}' "$1"
}

# Use the engine's own exec-form health check, including its timeout.
healthcheck() {
    if [ "$podman" = true ]; then
        "$ENGINE" healthcheck run "$1" >/dev/null 2>&1
    else
        [ "$("$ENGINE" inspect --format '{{.State.Health.Status}}' "$1")" = healthy ]
    fi
}

podman=false
if "$ENGINE" --version | grep -qi podman; then podman=true; fi

wait_healthy() {
    attempts=0
    while [ "$attempts" -lt 60 ]; do
        healthcheck "$1" && return 0
        [ "$(state "$1")" = running ] || break
        attempts=$((attempts + 1))
        sleep 1
    done
    logs "$1" >&2 || true
    fail "$1 did not pass its health check"
}

wait_exited() {
    attempts=0
    while [ "$attempts" -lt 30 ]; do
        [ "$(state "$1")" = exited ] && return 0
        attempts=$((attempts + 1))
        sleep 1
    done
    logs "$1" >&2 || true
    fail "$1 did not exit"
}

assert_failed() {
    wait_exited "$1"
    [ "$("$ENGINE" inspect --format '{{.State.ExitCode}}' "$1")" -ne 0 ] ||
        fail "$1 exited successfully"
}

assert_log() {
    logs "$1" | grep -Fq "$2" || {
        logs "$1" >&2
        fail "$1 did not log: $2"
    }
}

# For a line that a background task logs after the container is healthy.
wait_log() {
    attempts=0
    while [ "$attempts" -lt 30 ]; do
        logs "$1" | grep -Fq "$2" && return 0
        attempts=$((attempts + 1))
        sleep 1
    done
    assert_log "$1" "$2"
}

# http_status <reef container> <url>: Reef's image carries Node, the runtime
# image carries no HTTP client, and both share one network namespace.
http_status() {
    "$ENGINE" exec "$1" node -e \
        'fetch(process.argv[1], { signal: AbortSignal.timeout(5000) }).then((r) => console.log(r.status), () => console.log("unreachable"))' "$2"
}

assert_status() {
    status=$(http_status "$1" "$2")
    [ "$status" = "$3" ] || fail "$2 answered $status, expected $3"
}

# Use Reef's Node binary as a test helper. The runtime has no shell or
# coreutils. Nothing is installed in (or written to) the running container.
inspect_processes() {
    "$ENGINE" run --rm --network none --read-only --pid "container:$1" --user 65532:0 \
        --entrypoint node "$CORAL_WEB_IMAGE" -e "$2"
}

assert_identity() {
    identity=$(inspect_processes "$1" '
        const status = require("node:fs").readFileSync("/proc/1/status", "utf8")
        console.log(status.match(/^Uid:\s+(\d+)/m)[1] + ":" + status.match(/^Gid:\s+(\d+)/m)[1])
    ')
    [ "$identity" = "$2" ] || fail "$1 runs as $identity, expected $2"
}

# Compare by digest so a trailing newline matters.
config_digest() {
    "$ENGINE" run --rm --network none --read-only --user 65532:0 -v "$1:/var/lib/coral:ro" \
        --entrypoint node "$CORAL_WEB_IMAGE" -e \
        'console.log(require("node:crypto").createHash("sha256").update(require("node:fs").readFileSync(process.argv[1])).digest("hex"))' "$config_path"
}

digest_of_stdin() {
    "$ENGINE" run --rm --network none --read-only -i --entrypoint node "$CORAL_WEB_IMAGE" -e \
        'console.log(require("node:crypto").createHash("sha256").update(require("node:fs").readFileSync(0)).digest("hex"))'
}

# start_reef <name> <auth mode> <endpoint> [run options...]
start_reef() {
    name=$1
    mode=$2
    endpoint=$3
    shift 3
    start "$name" "$CORAL_WEB_IMAGE" --read-only \
        -e CORAL_ENDPOINT="$endpoint" \
        -e CORAL_WEB_AUTH_MODE="$mode" \
        -e CORAL_WEB_SESSION_SECRET="$secret" \
        -e CORAL_WEB_AUTH_ISSUER=http://127.0.0.1:9080 \
        -e CORAL_WEB_PUBLIC_URL=http://127.0.0.1:3000 \
        "$@"
}

test_runtime() {
    # A first start on an empty volume writes the starter config and serves.
    new_volume starter
    starter=$volume
    start coral "$CORAL_IMAGE" -v "$starter:/var/lib/coral"
    wait_healthy "$container"
    assert_log "$container" 'wrote starter'
    assert_identity "$container" 65532:0
    if "$ENGINE" exec "$container" /usr/local/bin/coral health-check --address 127.0.0.1:1 >/dev/null 2>&1; then
        fail 'health-check reported an unreachable listener as ready'
    fi
    remove "$container"

    # A restart without CORAL_CONFIG reuses the state and never rewrites the config.
    before=$(config_digest "$starter")
    start coral-restart "$CORAL_IMAGE" -v "$starter:/var/lib/coral"
    wait_healthy "$container"
    assert_log "$container" 'using existing'
    [ "$(config_digest "$starter")" = "$before" ] || fail 'a restart rewrote an existing config'
    remove "$container"

    # CORAL_CONFIG is written verbatim, trailing bytes and all, and the
    # runtime serves from it.
    supplied='# operator supplied
[listeners.grpc]
bind = "127.0.0.1:14999"

[listeners.web]
public_url = "http://127.0.0.1:3000"
'
    supplied_digest=$(printf '%s' "$supplied" | digest_of_stdin)
    new_volume operator
    operator=$volume
    start coral-config "$CORAL_IMAGE" -v "$operator:/var/lib/coral" \
        -e CORAL_CONFIG="$supplied" -e CORAL_HEALTHCHECK_ADDR=127.0.0.1:14999
    wait_healthy "$container"
    assert_log "$container" "wrote $config_path from CORAL_CONFIG"
    [ "$(config_digest "$operator")" = "$supplied_digest" ] || fail 'CORAL_CONFIG was not written verbatim'
    remove "$container"

    # CORAL_CONFIG is the file's source of truth: a changed value replaces
    # the existing config on the next start, and the runtime serves from it.
    changed='# operator changed
[listeners.grpc]
bind = "127.0.0.1:14998"

[listeners.web]
public_url = "http://127.0.0.1:3000"
'
    changed_digest=$(printf '%s' "$changed" | digest_of_stdin)
    start coral-config-changed "$CORAL_IMAGE" -v "$operator:/var/lib/coral" \
        -e CORAL_CONFIG="$changed" -e CORAL_HEALTHCHECK_ADDR=127.0.0.1:14998
    wait_healthy "$container"
    assert_log "$container" "wrote $config_path from CORAL_CONFIG"
    [ "$(config_digest "$operator")" = "$changed_digest" ] || fail 'a changed CORAL_CONFIG did not replace the config'
    remove "$container"

    # Unsetting CORAL_CONFIG keeps the file it last wrote.
    start coral-config-kept "$CORAL_IMAGE" -v "$operator:/var/lib/coral" \
        -e CORAL_HEALTHCHECK_ADDR=127.0.0.1:14998
    wait_healthy "$container"
    assert_log "$container" 'using existing'
    [ "$(config_digest "$operator")" = "$changed_digest" ] || fail 'a start without CORAL_CONFIG rewrote the config'
    remove "$container"

    # CORAL_CONFIG never replaces a mounted config: a directory or symlink at
    # the path fails fast and stays as it was.
    new_volume mounted
    mounted=$volume
    "$ENGINE" run --rm --network none --user 0:0 -v "$mounted:/var/lib/coral" --entrypoint node "$CORAL_WEB_IMAGE" \
        -e 'const fs = require("node:fs"); fs.mkdirSync(process.argv[1], {recursive: true}); fs.chownSync("/var/lib/coral/config", 65532, 0)' "$config_path"
    start coral-config-mounted "$CORAL_IMAGE" -v "$mounted:/var/lib/coral" \
        -e CORAL_CONFIG="$supplied"
    assert_failed "$container"
    assert_log "$container" 'CORAL_CONFIG is set but'
    "$ENGINE" run --rm --network none --user 65532:0 -v "$mounted:/var/lib/coral:ro" --entrypoint node "$CORAL_WEB_IMAGE" \
        -e 'process.exit(require("node:fs").statSync(process.argv[1]).isDirectory() ? 0 : 1)' "$config_path" ||
        fail 'CORAL_CONFIG replaced a directory at the config path'

    # Semantic search is on by default: the runtime finds the model that the
    # image holds, with no network to download it from.
    semantic='[listeners.grpc]
bind = "127.0.0.1:14555"

[listeners.web]
public_url = "http://127.0.0.1:3000"
'
    new_volume semantic
    start coral-semantic "$CORAL_IMAGE" -v "$volume:/var/lib/coral" --network none \
        -e CORAL_CONFIG="$semantic"
    wait_healthy "$container"
    wait_log "$container" 'Coral search model ready in /opt/coral/models/bge-small-en-v1.5'
    remove "$container"

    # An unwritable volume fails fast with one actionable message.
    new_volume readonly
    start coral-readonly "$CORAL_IMAGE" -v "$volume:/var/lib/coral:ro"
    assert_failed "$container"
    assert_log "$container" 'coral-entrypoint: FATAL'
    assert_log "$container" "Run with '--user <uid>:0'"
}

# Reef's own /healthz needs no Coral peer, so each configuration runs alone.
test_reef() {
    # Sign-in off is legal and noisy.
    start_reef reef-local ' DISABLED ' http://127.0.0.1:14555
    wait_healthy "$container"
    assert_log "$container" 'WARNING: Coral web authentication is disabled'
    assert_identity "$container" 1000:1000
    remove "$container"

    # The bundled server must reject incomplete container settings before listening.
    start_reef reef-missing-mode '' http://127.0.0.1:14555
    assert_failed "$container"
    assert_log "$container" 'CORAL_WEB_AUTH_MODE must be set'
    start_reef reef-missing-endpoint disabled ''
    assert_failed "$container"
    assert_log "$container" 'CORAL_ENDPOINT must be set'

    # With sign-in on, loopback cleartext needs no opt-in, and cleartext to
    # another host needs an explicit one.
    start_reef reef-loopback required http://127.0.0.1:14555
    wait_healthy "$container"
    remove "$container"
    start_reef reef-cleartext required http://coral:14555 -e CORAL_WEB_ALLOW_INSECURE_CORAL_ENDPOINT=1
    wait_healthy "$container"
    remove "$container"

    # The same endpoint without the opt-in fails before listening and names the cause.
    start_reef reef-rejected required http://coral.invalid:14555
    assert_failed "$container"
    assert_log "$container" 'CORAL_ENDPOINT must use HTTPS or explicit-loopback HTTP'
}

# run_program <reef container>: creates a Workspace over gRPC, with
# Node's HTTP/2 client and a hand-encoded request, and runs a Program in it
# over MCP. It fails unless the Program returns 42.
run_program() {
    "$ENGINE" exec "$1" node -e '
const http2 = require("node:http2");
const field = (number, text) => {
  const bytes = Buffer.from(text);
  return Buffer.concat([Buffer.from([(number << 3) | 2, bytes.length]), bytes]);
};
const message = Buffer.concat([field(1, "Children"), field(2, crypto.randomUUID())]);
const header = Buffer.alloc(5);
header.writeUInt32BE(message.length, 1);
const client = http2.connect("http://127.0.0.1:14555");
const stalled = setTimeout(() => {
  console.error("CreateWorkspace timed out");
  client.destroy();
  process.exit(1);
}, 30000);
const request = client.request({
  ":method": "POST",
  ":path": "/coral.management.v1.WorkspaceService/CreateWorkspace",
  "content-type": "application/grpc",
  te: "trailers",
  "coral-audience": "reef",
});
const chunks = [];
request.on("data", (chunk) => chunks.push(chunk));
request.on("trailers", (trailers) => {
  if (trailers["grpc-status"] !== "0") console.error("CreateWorkspace:", trailers);
});
request.on("end", async () => {
  clearTimeout(stalled);
  client.close();
  // The frame header, then Workspace.name: field 1, one length byte.
  const workspace = Buffer.concat(chunks).subarray(5);
  if (workspace[0] !== 0x0a) process.exit(1);
  const id = workspace.subarray(2, 2 + workspace[1]).toString().replace("workspaces/", "");
  const exec = { name: "exec", arguments: { goal: "Compile", intent: "Compile", program: "return 40 + 2;" } };
  const response = await fetch(`http://127.0.0.1:14556/workspaces/${id}/mcp`, {
    method: "POST",
    headers: { accept: "application/json, text/event-stream", "content-type": "application/json" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: exec }),
    signal: AbortSignal.timeout(60000),
  });
  const text = await response.text();
  if (!text.includes(String.raw`"final_value":{"kind":"value","value":42}`)) {
    console.error(text);
    process.exit(1);
  }
});
request.end(Buffer.concat([header, message]));
'
}

# The user id of each `coral run-executor` process in <container>.
run_executor_users() {
    inspect_processes "$1" '
        const fs = require("node:fs")
        for (const pid of fs.readdirSync("/proc").filter(name => /^\d+$/.test(name))) {
            try {
                const args = fs.readFileSync("/proc/" + pid + "/cmdline", "utf8").split("\0")
                if (args[1] === "run-executor") {
                    const status = fs.readFileSync("/proc/" + pid + "/status", "utf8")
                    console.log(status.match(/^Uid:\s+(\d+)/m)[1])
                }
            } catch (error) {
                if (error.code !== "ENOENT") throw error
            }
        }
    '
}

# A first start: the runtime on its starter config, and Reef in its network
# namespace with sign-in off. Reef's readiness follows its Coral dependency,
# so its /readyz proves the pair is wired. A Program then compiles on a
# local Run Executor that the runtime starts with no Run Executor
# configuration, as the image's user, on a read-only root filesystem.
test_pair() {
    new_volume pair
    # SQLite writes its temporary files to /tmp.
    start pair-coral "$CORAL_IMAGE" -v "$volume:/var/lib/coral" --read-only --tmpfs /tmp
    coral=$container
    wait_healthy "$coral"
    start_reef pair-reef disabled http://127.0.0.1:14555 --network "container:$coral"
    reef=$container
    wait_healthy "$reef"
    for origin in http://127.0.0.1:3000 http://127.0.0.1:14556 http://127.0.0.1:8779; do
        assert_status "$reef" "$origin/healthz" 200
        assert_status "$reef" "$origin/readyz" 200
    done
    [ -z "$(run_executor_users "$coral")" ] || fail 'a local Run Executor started before any work'
    run_program "$reef" || fail 'a Program did not compile and run'
    [ "$(run_executor_users "$coral")" = 65532 ] ||
        fail "the local Run Executors run as '$(run_executor_users "$coral")', expected one as 65532"
    remove "$reef"
    remove "$coral"
}

# start_run_executor <name> <coral address> [run options...]: the dedicated
# Run Executor image, with no volume on a read-only root.
start_run_executor() {
    container="$prefix-$1"
    address=$2
    shift 2
    containers="$containers $container"
    "$ENGINE" run -d --health-interval=1s --name "$container" --read-only \
        -e CORAL_RUN_EXECUTOR_TOKEN="$run_executor_token" \
        --cap-drop ALL --security-opt no-new-privileges \
        "$@" "$CORAL_EXECUTOR_IMAGE" \
        run-executor --coral-address "$address" --health-listen 0.0.0.0:14558 >/dev/null
}

# A Run Executor in its own container, as the guides run it: no volume, a
# read-only root, the token in its environment, and Coral's address on a
# container network. Coral starts no local Run Executor, so a Program that
# runs proves the dial-in, and a stop proves it retires cleanly.
test_run_executor() {
    new_network run-executor
    new_volume run-executor
    config='[listeners.grpc]
bind = "127.0.0.1:14555"

[listeners.mcp]
bind = "127.0.0.1:14556"

[listeners.web]
public_url = "http://127.0.0.1:3000"

[listeners.run_executor]
bind = "0.0.0.0:14557"
token_env = "CORAL_RUN_EXECUTOR_TOKEN"

[runtime]
local_run_executors = false
'
    start executor-coral "$CORAL_IMAGE" -v "$volume:/var/lib/coral" \
        --network "$network" --network-alias coral \
        -e CORAL_CONFIG="$config" -e CORAL_RUN_EXECUTOR_TOKEN="$run_executor_token"
    coral=$container
    wait_healthy "$coral"
    start_run_executor executor http://coral:14557 --network "$network"
    executor=$container
    wait_healthy "$executor"
    assert_identity "$executor" 65532:65532
    # Inspect the filesystem from outside. Customer programs need neither
    # the search model nor the old shell and gRPC probe.
    files=$("$ENGINE" export "$executor" | tar -tf -)
    if printf '%s\n' "$files" | grep -Eq \
        -e '^([.]/)?opt/coral/models(/|$)' \
        -e '(^|/)(sh|ash|bash|dash|ksh|zsh|busybox|grpc_health_probe)$'; then
        fail 'the Run Executor contains a search model, a shell or grpc_health_probe'
    fi
    start_reef executor-reef disabled http://127.0.0.1:14555 --network "container:$coral"
    reef=$container
    wait_healthy "$reef"
    run_program "$reef" || fail 'a Program did not run on the Run Executor'
    [ -z "$(run_executor_users "$coral")" ] || fail 'Coral started a local Run Executor'
    "$ENGINE" stop "$executor" >/dev/null
    [ "$("$ENGINE" inspect --format '{{.State.ExitCode}}' "$executor")" -eq 0 ] ||
        fail "$executor did not retire cleanly on a stop"
    remove "$reef"
    remove "$executor"
    remove "$coral"
}

[ "$#" -gt 0 ] || set -- runtime reef pair run-executor
for part in "$@"; do
    case "$part" in
        runtime) test_runtime ;;
        reef) test_reef ;;
        pair) test_pair ;;
        run-executor) test_run_executor ;;
        *) fail "unknown part: $part (expected runtime, reef, pair, or run-executor)" ;;
    esac
    echo "image-test: $part passed"
done
