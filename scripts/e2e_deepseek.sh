#!/usr/bin/env bash
# Real end-to-end test: DeepSeek Responses API + real web server over HTTP.
# Requires DEEPSEEK_API_KEY in the environment. Exits non-zero on any failure.
#
#   echo "your prompt" | ./scripts/e2e_deepseek.sh   # agent input from stdin (lenient assertions)
#   ./scripts/e2e_deepseek.sh                        # built-in read-tool scenario (strict assertions)
set -euo pipefail
cd "$(dirname "$0")/.."
exec go run ./scripts/e2e_deepseek "$@"
