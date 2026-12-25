#!/usr/bin/env bash
set -euo pipefail

# Chaos test (G1): kill catalog-service mid-flow, verify reserve/checkout continue
# with zero oversell, then restart catalog-service and verify projection recovery.
#
# Requirements: running Docker Compose stack with EVAL_ENABLED=true, curl, python3.

BASE_URL="${BASE_URL:-http://localhost:8080}"
STORE_ID="${STORE_ID:-chaos-store}"
PRODUCT_ID="${PRODUCT_ID:-chaos-item}"
STOCK="${STOCK:-5}"
SERVICE="${TARGET_SERVICE:-catalog-service}"
MAX_WAIT_SECONDS="${MAX_WAIT_SECONDS:-30}"

for cmd in curl python3 docker; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "Missing required tool: $cmd" >&2
    exit 1
  fi
done

echo "[1/5] Seeding ${STORE_ID}/${PRODUCT_ID} with stock=${STOCK}..."
SEED_JSON="$(curl -sf -X POST "${BASE_URL}/api/eval/setup" \
  -H 'Content-Type: application/json' \
  -d "{\"store_id\":\"${STORE_ID}\",\"product_id\":\"${PRODUCT_ID}\",\"stock\":${STOCK},\"users\":3}")"
TOKEN="$(printf '%s' "$SEED_JSON" | python3 -c "import json,sys; print(json.load(sys.stdin)['users'][0]['token'])")"

echo "[2/5] Killing ${SERVICE} mid-flow..."
docker compose kill "$SERVICE"

echo "[3/5] Running reserve + checkout while ${SERVICE} is down..."
RES_JSON="$(curl -sf -X POST "${BASE_URL}/api/cart/reserve" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H 'Content-Type: application/json' \
  -d "{\"store_id\":\"${STORE_ID}\",\"product_id\":\"${PRODUCT_ID}\",\"qty\":1}")"
RES_ID="$(printf '%s' "$RES_JSON" | python3 -c "import json,sys; print(json.load(sys.stdin)['reservation_id'])")"

ORDER_JSON="$(curl -sf -X POST "${BASE_URL}/api/checkout" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Idempotency-Key: chaos-${RES_ID}" \
  -H 'Content-Type: application/json' \
  -d "{\"reservation_id\":\"${RES_ID}\"}")"
ORDER_ID="$(printf '%s' "$ORDER_JSON" | python3 -c "import json,sys; print(json.load(sys.stdin)['id'])")"
echo "Created reservation=${RES_ID} order=${ORDER_ID} while ${SERVICE} was stopped."

SUMMARY_JSON="$(curl -sf "${BASE_URL}/api/eval/summary/${STORE_ID}/${PRODUCT_ID}")"
python3 - "$SUMMARY_JSON" <<'PY'
import json, sys
s = json.loads(sys.argv[1])
assert s["reserved"] + s["sold"] <= s["stock"], f"oversell invariant violated: {s}"
print(f"Inventory invariant OK while consumer down: {s}")
PY

echo "[4/5] Restarting ${SERVICE} and waiting for read-model catch-up..."
docker compose start "$SERVICE"

DEADLINE=$((SECONDS + MAX_WAIT_SECONDS))
RECOVERED=0
while [ "$SECONDS" -lt "$DEADLINE" ]; do
  CAT_JSON="$(curl -sf -H "Authorization: Bearer ${TOKEN}" \
    "${BASE_URL}/api/stores/${STORE_ID}/products" || true)"
  if [ -n "$CAT_JSON" ]; then
    MATCH="$(python3 - "$CAT_JSON" "$PRODUCT_ID" "$STOCK" <<'PY'
import json, sys
items = json.loads(sys.argv[1])
pid, expected_stock = sys.argv[2], int(sys.argv[3])
for item in items:
    if item["product_id"] == pid and item["stock"] == expected_stock and item["available"] < expected_stock:
        print("OK:" + json.dumps(item))
        raise SystemExit(0)
print("WAIT")
PY
)"
    if [[ "$MATCH" == OK:* ]]; then
      echo "[5/5] PASS: catalog projection recovered: ${MATCH#OK:}"
      RECOVERED=1
      break
    fi
  fi
  sleep 1
done

if [ "$RECOVERED" -ne 1 ]; then
  echo "[5/5] FAIL: ${SERVICE} did not catch up within ${MAX_WAIT_SECONDS}s" >&2
  exit 1
fi
