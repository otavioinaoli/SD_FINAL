#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:5001}"
HEARTBEAT_TIMEOUT="${HEARTBEAT_TIMEOUT:-30}"
PRESENCE_SWEEP_INTERVAL="${PRESENCE_SWEEP_INTERVAL:-5}"
OFFLINE_WAIT="${OFFLINE_WAIT:-$((HEARTBEAT_TIMEOUT + PRESENCE_SWEEP_INTERVAL + 10))}"

tmp_dir="$(mktemp -d)"
sse1_pid=""
sse2_pid=""

cleanup() {
  if [ -n "$sse1_pid" ]; then
    kill "$sse1_pid" 2>/dev/null || true
    wait "$sse1_pid" 2>/dev/null || true
  fi
  if [ -n "$sse2_pid" ]; then
    kill "$sse2_pid" 2>/dev/null || true
    wait "$sse2_pid" 2>/dev/null || true
  fi
  rm -rf "$tmp_dir"
}
trap cleanup EXIT

require_sse_event() {
  python3 - "$1" "$2" "$3" "$4" <<'PY'
import json
import sys

path, expected_event, expected_field, expected_value = sys.argv[1:]
with open(path, encoding="utf-8") as stream:
    content = stream.read()

for block in content.split("\n\n"):
    event = None
    data = None
    for line in block.splitlines():
        if line.startswith("event:"):
            event = line.partition(":")[2].strip()
        elif line.startswith("data:"):
            data = json.loads(line.partition(":")[2].strip())
    if event == expected_event and data and data.get(expected_field) == expected_value:
        raise SystemExit(0)
raise SystemExit(1)
PY
}

wait_for_event() {
  local file="$1"
  local event="$2"
  local field="$3"
  local value="$4"
  local timeout="$5"
  local elapsed=0

  while [ "$elapsed" -lt "$timeout" ]; do
    if require_sse_event "$file" "$event" "$field" "$value"; then
      return 0
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  echo "ERRO: evento '$event' com $field='$value' não recebido em ${timeout}s." >&2
  return 1
}

echo "Verificando aplicação em $BASE_URL..."
curl --fail --silent --show-error "$BASE_URL/healthz" >/dev/null

room_name="demo-$(date +%s)-$$"
room_json="$(curl --fail --silent --show-error \
  -H 'Content-Type: application/json' \
  -d "{\"name\":\"$room_name\"}" \
  "$BASE_URL/rooms")"
room_id="$(printf '%s' "$room_json" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')"
echo "Sala criada: $room_id ($room_name)"

alice="demo-alice-$$"
bob="demo-bob-$$"
stream1="$tmp_dir/alice.sse"
stream2="$tmp_dir/bob.sse"

curl --fail --silent --show-error --no-buffer \
  "$BASE_URL/rooms/$room_id/events" >"$stream1" &
sse1_pid=$!
curl --fail --silent --show-error --no-buffer \
  "$BASE_URL/rooms/$room_id/events" >"$stream2" &
sse2_pid=$!

for attempt in 1 2 3 4 5 6 7 8 9 10; do
  if grep -q '^: connected' "$stream1" 2>/dev/null &&
     grep -q '^: connected' "$stream2" 2>/dev/null; then
    break
  fi
  sleep 1
done
if ! grep -q '^: connected' "$stream1" 2>/dev/null ||
   ! grep -q '^: connected' "$stream2" 2>/dev/null; then
  echo "ERRO: não foi possível abrir as duas conexões SSE." >&2
  exit 1
fi
echo "Duas conexões SSE simultâneas abertas."

heartbeat() {
  curl --fail --silent --show-error \
    -H 'Content-Type: application/json' \
    -d "{\"user\":\"$1\"}" \
    "$BASE_URL/rooms/$room_id/heartbeat" >/dev/null
}

heartbeat "$alice"
heartbeat "$bob"

message_text="mensagem-demo-$$"
message_json="$(curl --fail --silent --show-error \
  -H 'Content-Type: application/json' \
  -d "{\"user\":\"$alice\",\"text\":\"$message_text\"}" \
  "$BASE_URL/rooms/$room_id/messages")"
message_id="$(printf '%s' "$message_json" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')"

wait_for_event "$stream2" message text "$message_text" 10
echo "Mensagem enviada por $alice e recebida pela outra conexão SSE."

curl --fail --silent --show-error -X DELETE \
  -H "X-User: $alice" \
  "$BASE_URL/rooms/$room_id/messages/$message_id" >/dev/null
wait_for_event "$stream2" delete id "$message_id" 10
echo "Mensagem excluída e evento de exclusão recebido."

echo "Mantendo heartbeat de $bob e aguardando $alice ficar offline (até ${OFFLINE_WAIT}s)..."
elapsed=0
while [ "$elapsed" -lt "$OFFLINE_WAIT" ]; do
  if require_sse_event "$stream2" presence user "$alice" 2>/dev/null &&
     python3 - "$stream2" "$alice" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as stream:
    content = stream.read()
for block in content.split("\n\n"):
    event = None
    data = None
    for line in block.splitlines():
        if line.startswith("event:"):
            event = line.partition(":")[2].strip()
        elif line.startswith("data:"):
            data = json.loads(line.partition(":")[2].strip())
    if event == "presence" and data and data.get("user") == sys.argv[2] and data.get("status") == "offline":
        raise SystemExit(0)
raise SystemExit(1)
PY
  then
    echo "Evento offline de $alice recebido."
    echo "Demo concluída com sucesso."
    exit 0
  fi

  if [ $((elapsed % 5)) -eq 0 ]; then
    heartbeat "$bob"
  fi
  sleep 1
  elapsed=$((elapsed + 1))
done

echo "ERRO: evento offline de $alice não recebido em ${OFFLINE_WAIT}s." >&2
exit 1
