#!/usr/bin/env bash
# Single-machine demo: one publisher, two proxies, two batches, then status.
# Uses only the Python standard library; the publisher picks a free port and
# writes its endpoint to <data>/publisher.endpoint.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
WORK="${WORK:-$ROOT/demo-work}"
PY="${PYTHON:-python3}"

rm -rf "$WORK"
mkdir -p "$WORK"

echo "== generating sample packages =="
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
  --server "$PUB_URL" --path "$WORK/sample/old.bin" --version v1.0.0
"$PY" -I "$ROOT/releng/publisher.py" import-package \
  --server "$PUB_URL" --path "$WORK/sample/new.bin" --version v2.0.0 \
  | tee "$WORK/new-info.json"
NEW_SHA=$("$PY" -c 'import json;print(json.load(open("'"$WORK"'/new-info.json"))["sha256"])')

for pid in p1 p2; do
  "$PY" -I "$ROOT/releng/proxy.py" load-local \
    --data "$WORK/$pid" --path "$WORK/sample/old.bin" --version v1.0.0 >/dev/null
done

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
  echo "== $pid local status =="
  "$PY" -I "$ROOT/releng/proxy.py" status --data "$WORK/$pid"
done
echo
echo "demo artifacts kept under: $WORK"
