#!/usr/bin/env bash
# Runs World Remote between implementations: the Workflow SDK's World
# conformance suites and the Rust client's tests on a World served in Go, and
# this repository's client tests on a World served in Rust.
#
# NATIVE_DIR is a checkout of github.com/eriicafes/workflow-sdk-native, with
# js/world-remote installed, and SDK_DIR one of github.com/vercel/workflow, at
# the commit in .github/workflows/main.yml, which needs no install.
set -euo pipefail

: "${NATIVE_DIR:?NATIVE_DIR must be a checkout of github.com/eriicafes/workflow-sdk-native}"
: "${SDK_DIR:?SDK_DIR must be a checkout of github.com/vercel/workflow}"
NATIVE_DIR="$(cd "$NATIVE_DIR" && pwd)"
SDK_DIR="$(cd "$SDK_DIR" && pwd)"
export SDK_DIR
ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
GO_PORT="${GO_PORT:-4100}"
RUST_PORT="${RUST_PORT:-4101}"
# Where each server delivers: the client of the other language under test.
RUST_FLOW="127.0.0.1:${RUST_FLOW_PORT:-4102}"
GO_FLOW="127.0.0.1:${GO_FLOW_PORT:-4103}"
FLOW_PATH=/.well-known/workflow/v1/flow
export WORKFLOW_REMOTE_TOKEN="${WORKFLOW_REMOTE_TOKEN:-cross-client}"

bin="$(mktemp -d)"
pids=()
trap 'kill "${pids[@]:-}" 2>/dev/null || true; wait 2>/dev/null || true; rm -rf "$bin"' EXIT

(cd "$ROOT" && go build -o "$bin/harness" ./worlds/remote/testdata/harness)
(cd "$NATIVE_DIR" && cargo build -p workflow-sdk-rs --example remote_server --features server,remote,local)

HARNESS_ADDR="127.0.0.1:$GO_PORT" HARNESS_REMOTE_URL="http://$RUST_FLOW$FLOW_PATH" "$bin/harness" </dev/null &
pids+=($!)
SERVER_ADDR="127.0.0.1:$RUST_PORT" SERVER_FLOW_URL="http://$GO_FLOW$FLOW_PATH" \
	"${CARGO_TARGET_DIR:-$NATIVE_DIR/target}/debug/examples/remote_server" &
pids+=($!)
go_server="http://127.0.0.1:$GO_PORT/v1/workflow"
rust_server="http://127.0.0.1:$RUST_PORT/v1/workflow"
for server in "$go_server" "$rust_server"; do
	curl -s -o /dev/null --retry 30 --retry-connrefused --retry-delay 1 "$server"
done

(cd "$ROOT" && WORLD_REMOTE_SERVER="$rust_server" WORLD_REMOTE_FLOW_ADDR="$GO_FLOW" \
	go test ./worlds/remote -run '^TestServer' -count=1 -v)
(cd "$NATIVE_DIR" && WORLD_REMOTE_SERVER="$go_server" WORLD_REMOTE_FLOW_ADDR="$RUST_FLOW" \
	cargo test -p workflow-sdk-rs --features server,remote,local,testing --test remote_server)
WORLD_REMOTE_SERVER="$go_server" pnpm --dir "$NATIVE_DIR/js/world-remote" test:conformance
