#!/usr/bin/env bash
# Runs the Workflow SDK's e2e suite against a Go World. The SDK's nitro-v3
# workbench app runs with world-remote as its World, backed by the harness in
# worlds/remote/testdata/harness, which delivers to the app with a
# remoteworld.Executor. With SDK_APP=go, the suite runs the Go ports of its
# fixtures in worlds/remote/tests/sdk-e2e instead, which the harness runs in
# process and declares in their e2e-conformance.json.
#
#   e2e-suite.sh prepare   installs and builds the app in SDK_DIR
#   e2e-suite.sh run       starts the harness and the app, then runs the suite
#
# SDK_DIR is a checkout of github.com/vercel/workflow, at the commit in
# .github/workflows/main.yml. It must be outside this repository, whose
# node_modules holds published SDK packages that the app's build would
# otherwise pick up beside the checkout's own. HARNESS_WORLD selects the Go
# World, as in the harness, and DATABASE_URL is the postgres World's database.
# Arguments after the command are passed to vitest, such as -t to select tests.
set -euo pipefail

: "${SDK_DIR:?SDK_DIR must be a checkout of github.com/vercel/workflow}"
SDK_DIR="$(cd "$SDK_DIR" && pwd)"
ROOT="$(cd "$(dirname "$0")/../../../.." && pwd)"
case "$SDK_DIR/" in
"$ROOT"/*)
	echo "SDK_DIR must be outside $ROOT" >&2
	exit 2
	;;
esac
SDK_APP="${SDK_APP:-nitro}"
NITRO_DIR="$SDK_DIR/workbench/nitro-v3"
# The suite runs the workflow CLI from the app's directory, so the Go app's
# directory holds its conformance declaration beside the nitro app's
# node_modules.
GO_APP_DIR="${GO_APP_DIR:-$SDK_DIR/workbench/go}"
APP_PORT="${APP_PORT:-3000}"
HARNESS_PORT="${HARNESS_PORT:-4100}"

export WORKFLOW_REMOTE_TOKEN="${WORKFLOW_REMOTE_TOKEN:-sdk-e2e}"
export WORKFLOW_REMOTE_URL="http://127.0.0.1:$HARNESS_PORT/v1/workflow"
# The app loads world-remote from this repository's node_modules by path, as
# the checkout's own node_modules does not have it.
export WORKFLOW_TARGET_WORLD="$ROOT/node_modules/@eriicafes/workflow-world-remote/dist/index.mjs"
# Go Worlds create spec 9 runs, which the suite checks against this.
export WORKFLOW_SPEC_VERSION=9
# The AWS World without Scheduler takes deliveries due up to an hour ahead,
# less than the SDK's longest hop.
if [ "${HARNESS_WORLD:-}" = aws ]; then
	export WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS=900
fi
# The app serves its manifest, which the suite reads, when built with this.
export WORKFLOW_PUBLIC_MANIFEST=1

prepare() {
	cd "$SDK_DIR"
	pnpm install --frozen-lockfile --filter "@workflow/example-nitro..." --filter "@workflow/core..." --filter .
	pnpm turbo run build --filter "@workflow/example-nitro^..."
	# The workbench apps link their workflows from workbench/example.
	CI=true ./scripts/resolve-symlinks.sh workbench/nitro-v3
	mkdir -p "$GO_APP_DIR"
	ln -sfn "$NITRO_DIR/node_modules" "$GO_APP_DIR/node_modules"
	if [ "$SDK_APP" != go ]; then
		(cd "$NITRO_DIR" && pnpm build)
	fi
}

run() {
	# Globals, since the trap runs after run returns.
	pids=()
	bin="$(mktemp -d)"
	trap 'kill "${pids[@]:-}" 2>/dev/null || true; wait 2>/dev/null || true; rm -rf "$bin"' EXIT

	(cd "$ROOT" && go build -o "$bin/harness" ./worlds/remote/testdata/harness)

	if [ "$SDK_APP" = go ]; then
		cp "$ROOT/worlds/remote/tests/sdk-e2e/e2e-conformance.json" "$GO_APP_DIR/"
		HARNESS_ADDR="127.0.0.1:$HARNESS_PORT" HARNESS_APP=go "$bin/harness" </dev/null &
		pids+=($!)
		app_url="http://127.0.0.1:$HARNESS_PORT"
		app_dir="$GO_APP_DIR"
	else
		HARNESS_ADDR="127.0.0.1:$HARNESS_PORT" \
			HARNESS_REMOTE_URL="http://localhost:$APP_PORT/.well-known/workflow/v1/flow" \
			"$bin/harness" </dev/null &
		pids+=($!)
		(cd "$NITRO_DIR" && PORT="$APP_PORT" exec node .output/server/index.mjs) &
		pids+=($!)
		app_url="http://localhost:$APP_PORT"
		app_dir="$NITRO_DIR"
	fi

	curl -sf -o /dev/null --retry 30 --retry-connrefused --retry-delay 1 \
		"$app_url/.well-known/workflow/v1/manifest.json"

	cd "$SDK_DIR"
	# The suite mints a GitHub Actions OIDC token for the trusted-source
	# headers of an app deployed on Vercel. The app here is local, and the
	# minting's retries can outlast the suite's manifest request.
	env -u ACTIONS_ID_TOKEN_REQUEST_URL -u ACTIONS_ID_TOKEN_REQUEST_TOKEN \
		APP_NAME="$(basename "$app_dir")" WORKBENCH_APP_PATH="$app_dir" DEPLOYMENT_URL="$app_url" \
		pnpm vitest run packages/core/e2e/e2e.test.ts "$@"
}

command="${1:-}"
shift || true
case "$command" in
prepare) prepare ;;
run) run "$@" ;;
*)
	echo "usage: e2e-suite.sh prepare|run [vitest arguments]" >&2
	exit 2
	;;
esac
