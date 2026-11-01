#!/usr/bin/env bash
# Minimal end-to-end test: fake provider + real web server, one full agent
# cycle over HTTP. Exits non-zero on any failure.
set -euo pipefail
cd "$(dirname "$0")/.."
exec go run ./scripts/smoke.go "$@"
