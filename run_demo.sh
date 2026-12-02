#!/usr/bin/env bash
# Single-machine demo: one publisher, two proxies with *different* old
# packages, one differential release.  Uses only the Python standard library;
# the publisher picks a free port and writes its endpoint to
# <data>/publisher.endpoint.  For the full acceptance scenario (three agents,
# 32 KiB budget, disconnect/restart, offline rollback) run ./run_acceptance.sh
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
WORK="${WORK:-$ROOT/demo-work}"
PY="${PYTHON:-python3}"

rm -rf "$WORK"
mkdir -p "$WORK"

echo "== generating sample packages (target + two distinct old packages) =="
"$PY" -I "$ROOT/releng/make_packages.py" --out "$WORK/sample" >/dev/null

echo "== starting publisher (ephemeral port) =="
"$PY" -I "$ROOT/releng/publisher.py" serve \
  --data "$WORK/publisher" --port 0 \
  >"$WORK/publisher.stdout.log" 2>&1 &
PUB_PID=$!
trap 'kill $PUB_PID $(jobs -p) 2>/dev/null || true' EXIT

EP_FILE="$WORK/publisher/publisher.endpoint"
for _ in $(seq 1 50); do
  [ -f "$EP_FILE" ] && break
  sleep 0.1
done
PUB_URL="$(cat "$EP_FILE")"
echo "publisher endpoint: $PUB_URL"

"$PY" -I "$ROOT/releng/publisher.py" import-package \
  --server "$PUB_URL" --path "$WORK/sample/target.bin" --version v2.0.0 \
  | tee "$WORK/target-info.json"
NEW_SHA=$("$PY" -c 'import json;print(json.load(open("'"$WORK"'/target-info.json"))["sha256"])')

# each proxy preloads its own distinct old package
"$PY" -I "$ROOT/releng/proxy.py" load-local \
  --data "$WORK/p1" --path "$WORK/sample/old_a.bin" --version v1.0.0-a >/dev/null
"$PY" -I "$ROOT/releng/proxy.py" load-local \
  --data "$WORK/p2" --path "$WORK/sample/old_b.bin" --version v1.0.0-b >/dev/null

REL=$("$PY" - "$PUB_URL" "$NEW_SHA" <<'EOF'
import json, sys, http.client
from urllib.parse import urlparse
u = urlparse(sys.argv[1])
c = http.client.HTTPConnection(u.hostname, u.port)
body = json.dumps({"name": "demo", "package_sha256": sys.argv[2],
                   "batches": [["p1"], ["p2"]]}).encode()
c.request("POST", "/admin/releases", body, {"Content-Type": "application/json"})
r = c.getresponse()
print(json.loads(r.read())["rid"])
EOF
)
echo "release id: $REL"

for pid in p1 p2; do
  "$PY" -I "$ROOT/releng/proxy.py" join \
    --data "$WORK/$pid" --release "$REL" >/dev/null
  "$PY" -I "$ROOT/releng/proxy.py" run \
    --data "$WORK/$pid" --proxy-id "$pid" --publisher "$PUB_URL" \
    >"$WORK/$pid.log" 2>&1 &
done

echo "== rollout in progress; waiting for completion =="
for _ in $(seq 1 60); do
  STATE=$("$PY" - "$PUB_URL" "$REL" <<'EOF'
import json, sys, http.client
from urllib.parse import urlparse
u = urlparse(sys.argv[1])
c = http.client.HTTPConnection(u.hostname, u.port)
c.request("GET", "/admin/status?release=" + sys.argv[2])
r = c.getresponse()
print(json.loads(r.read())["release"]["state"])
EOF
)
  [ "$STATE" = "DONE" ] && break
  sleep 0.5
done

echo
"$PY" -I "$ROOT/releng/publisher.py" status \
  --server "$PUB_URL" --release "$REL"
echo
for pid in p1 p2; do
  echo "== $pid local status (note metered traffic_bytes) =="
  "$PY" -I "$ROOT/releng/proxy.py" status --data "$WORK/$pid"
done
echo
echo "demo artifacts kept under: $WORK"
