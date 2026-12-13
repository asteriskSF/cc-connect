#!/usr/bin/env bash
# Matrix live check (test-plan L1), run by itself. Opt-in and paid: each run
# spends about 12 Claude turns on the plan of whoever runs it (up to 2 more when
# step 5 needs follow-ups, and a few for the fork steps; never more than 25).
#
#   LIVE_MATRIX=1 LIVE_MATRIX_CONFIG=<private run config> test/live-matrix/run.sh
#
# Writes test/live-matrix/report/index.html. The last line is "exit 0" when no
# step failed and "exit 1" otherwise, and that is the exit status.
set -uo pipefail

if [ "${LIVE_MATRIX:-}" != "1" ]; then
  echo "skipped: set LIVE_MATRIX=1"
  exit 0
fi

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(git -C "$here" rev-parse --show-toplevel)"
status=1
tmp=""
pid=""

finish() {
  if [ -n "$tmp" ]; then
    rm -rf -- "$tmp"
    if [ -e "$tmp" ]; then
      echo "cleanup: the temporary folder could not be removed"
      status=1
    else
      echo "cleanup: temporary folders removed"
    fi
  fi
  echo "exit $status"
  exit "$status"
}
trap finish EXIT
# a signal reaches the harness, which cleans up (bridge, accounts) and exits 1
trap 'if [ -n "$pid" ]; then kill -TERM "$pid" 2>/dev/null; else exit 1; fi' INT TERM

if [ -z "${LIVE_MATRIX_CONFIG:-}" ] || [ ! -r "$LIVE_MATRIX_CONFIG" ]; then
  echo "error: LIVE_MATRIX_CONFIG must name a readable private run config (see test/live-matrix/config.example.toml)"
  exit 1
fi
LIVE_MATRIX_CONFIG="$(realpath -- "$LIVE_MATRIX_CONFIG")"
export LIVE_MATRIX_CONFIG

tmp="$(mktemp -d "${TMPDIR:-/tmp}/cc-live-matrix.XXXXXX")"
chmod 700 "$tmp"

echo "build: ./cmd/cc-connect with -tags 'goolm no_web' from $(git -C "$root" rev-parse --short HEAD)"
(cd "$root" && go build -tags 'goolm no_web' -o "$tmp/cc-connect" ./cmd/cc-connect) || exit 1

echo "setup: npm ci and Playwright's Chromium (pinned by package-lock.json)"
(cd "$here" && npm ci --no-audit --no-fund --loglevel=error >/dev/null && npx --no-install playwright install chromium >/dev/null) || exit 1

(cd "$here" && exec node harness.mjs --tmp "$tmp" --bin "$tmp/cc-connect" --root "$root") &
pid=$!
# wait returns early when a trapped signal arrives; wait again for the cleanup
while :; do
  wait "$pid"
  status=$?
  kill -0 "$pid" 2>/dev/null || break
done
exit "$status"
