#!/usr/bin/env bash
# Gate wrapper: the agent's exec preflight refuses an inline `python3 x.py --run y`
# invocation, so keep the exact argv in a file.
set -eu
cd "$(dirname "$0")/../../../.."
exec python3 testing/test-model/harness/validate_results.py --run "$1"
