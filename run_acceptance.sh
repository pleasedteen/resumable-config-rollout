#!/usr/bin/env bash
# One-command local-relay acceptance for the differential release system.
# Everything (publisher, three relayed agents, sample packages) runs on
# 127.0.0.1 using only the Python standard library.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
exec "${PYTHON:-python3}" -I "$ROOT/tests/acceptance_test.py"
