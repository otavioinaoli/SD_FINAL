import hashlib
import json
import secrets
import time
from datetime import datetime, timezone
from typing import Any, Optional, Tuple

import redis

# Script Lua 1: Envio atômico de mensagem (sequência + histórico com limite + log SSE + Pub/Sub)
LUA_SEND_MESSAGE = """
if redis.call('HEXISTS', KEYS[7], ARGV[1]) == 0 then
    return nil
end

local seq = redis.call('INCR', KEYS[1])
local event_id = redis.call('INCR', KEYS[2])
local limit = tonumber(ARGV[6])

local msg = {
    id = ARGV[2],
    room_id = ARGV[1],
    seq = seq,
    event_id = event_id,
    user = ARGV[3],
    text = ARGV[4],
    created_at = ARGV[5],
    deleted = false
}
local msg_json = cjson.encode(msg)

redis.call('ZADD', KEYS[3], seq, tostring(seq))
redis.call('HSET', KEYS[4], tostring(seq), msg_json)
redis.call('HSET', KEYS[5], ARGV[2], tostring(seq))

local count = redis.call('ZCARD', KEYS[3])
if count > limit then
    local to_remove = count - limit
    local old_seqs = redis.call('ZRANGE', KEYS[3], 0, to_remove - 1)
    for _, old_seq in ipairs(old_seqs) do
        local old_raw = redis.call('HGET', KEYS[4], old_seq)
        if old_raw then
            local ok, old_obj = pcall(cjson.decode, old_raw)
            if ok and old_obj and old_obj.id then
                redis.call('HDEL', KEYS[5], old_obj.id)
            end
        end
        redis.call('HDEL', KEYS[4], old_seq)
    end
    redis.call('ZREMRANGEBYRANK', KEYS[3], 0, to_remove - 1)
end

local evt = {
    event_id = event_id,
    event = 'message',
    data = msg
}
local evt_json = cjson.encode(evt)
redis.call('ZADD', KEYS[6], event_id, evt_json)

local evt_limit = limit * 2
local evt_count = redis.call('ZCARD', KEYS[6])
if evt_count > evt_limit then
    redis.call('ZREMRANGEBYRANK', KEYS[6], 0, evt_count - evt_limit - 1)
end

redis.call('PUBLISH', ARGV[7], evt_json)
return msg_json
"""

# Script Lua 2: Exclusão lógica (tombstone) atômica com checagem de autoria e publicação SSE
LUA_DELETE_MESSAGE = """
if redis.call('HEXISTS', KEYS[5], ARGV[1]) == 0 then
    return {'ERR', 'ROOM_NOT_FOUND'}
end

local seq = redis.call('HGET', KEYS[1], ARGV[2])
if not seq then
    return {'ERR', 'MSG_NOT_FOUND'}
end

local raw = redis.call('HGET', KEYS[2], seq)
if not raw then
    return {'ERR', 'MSG_NOT_FOUND'}
end

local msg = cjson.decode(raw)
if msg.user ~= ARGV[3] then
    return {'ERR', 'FORBIDDEN'}
end

if msg.deleted then
    return {'OK', raw}
end

msg.deleted = true
msg.text = ''
msg.deleted_at = ARGV[4]

local event_id = redis.call('INCR', KEYS[3])
local updated_json = cjson.encode(msg)
redis.call('HSET', KEYS[2], seq, updated_json)

local evt = {
    event_id = event_id,
    event = 'delete',
    data = {
        id = msg.id,
        room_id = msg.room_id,
        seq = msg.seq,
        event_id = event_id,
        user = msg.user,
        deleted = true,
        deleted_at = ARGV[4]
    }
}
local evt_json = cjson.encode(evt)
redis.call('ZADD', KEYS[4], event_id, evt_json)

local evt_limit = tonumber(ARGV[5]) * 2
local evt_count = redis.call('ZCARD', KEYS[4])
if evt_count > evt_limit then
    redis.call('ZREMRANGEBYRANK', KEYS[4], 0, evt_count - evt_limit - 1)
end

redis.call('PUBLISH', ARGV[6], evt_json)
return {'OK', updated_json}
"""

# Script Lua 3: Registro de heartbeat (retorna 1 se o usuário acabou de ficar online)
LUA_HEARTBEAT = """
local prev = redis.call('ZSCORE', KEYS[1], ARGV[1])
local now = tonumber(ARGV[2])
local cutoff = tonumber(ARGV[3])
redis.call('ZADD', KEYS[1], now, ARGV[1])
if (not prev) or (tonumber(prev) <= cutoff) then
    return 1
end
return 0
"""

# Script Lua 4: Remoção atômica de usuário expirado (evita notificação duplicada entre réplicas)
LUA_EXPIRE_USER = """
local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not score then
    return 0
end
if tonumber(score) <= tonumber(ARGV[2]) then
    return redis.call('ZREM', KEYS[1], ARGV[1])
end
return 0
"""


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class RedisStore:
    def __init__(self, config):
        self.config = config
        self.client = redis.Redis(
            host=config.REDIS_HOST,
            port=config.REDIS_PORT,
            db=config.REDIS_DB,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
        )
        self._send_script = self.client.register_script(LUA_SEND_MESSAGE)
        self._delete_script = self.client.register_script(LUA_DELETE_MESSAGE)
        self._heartbeat_script = self.client.register_script(LUA_HEARTBEAT)
        self._expire_script = self.client.register_script(LUA_EXPIRE_USER)

    def ping(self) -> bool:
        return bool(self.client.ping())

    # ---------- Salas ----------
    def create_room(self, name: str) -> dict:
        room_id = secrets.token_hex(4)
        room = {
            "id": room_id,
            "name": name.strip(),
            "created_at": utc_now_iso(),
        }
        self.client.hset("rooms:meta", room_id, json.dumps(room))
        return room

    def list_rooms(self) -> list[dict]:
        raw_rooms = self.client.hgetall("rooms:meta")
        rooms = [json.loads(v) for v in raw_rooms.values()]
        rooms.sort(key=lambda r: r["created_at"])
        return rooms

    def room_exists(self, room_id: str) -> bool:
        return bool(self.client.hexists("rooms:meta", room_id))

    def get_room_ids(self) -> list[str]:
        return list(self.client.hkeys("rooms:meta"))

    # ---------- Mensagens e Idempotência ----------
    def _send_message_atomic(self, room_id: str, user: str, text: str) -> Optional[dict]:
        msg_id = secrets.token_hex(6)
        channel = f"room:{room_id}:pubsub"
        result = self._send_script(
            keys=[
                f"room:{room_id}:msg_seq",
                f"room:{room_id}:event_seq",
                f"room:{room_id}:msg_seqs",
                f"room:{room_id}:msg_data",
                f"room:{room_id}:msg_id_to_seq",
                f"room:{room_id}:events",
                "rooms:meta",
            ],
            args=[
                room_id,
                msg_id,
                user,
                text,
                utc_now_iso(),
                self.config.HISTORY_LIMIT,
                channel,
            ],
        )
        if result is None:
            return None
        return json.loads(result)

    def send_message(
        self,
        room_id: str,
        user: str,
        text: str,
        idempotency_key: Optional[str] = None,
    ) -> Tuple[str, Any]:
        """
        Retorna tupla (status, payload):
        - ("CREATED", msg)
        - ("REPLAYED", msg)
        - ("NOT_FOUND", error_msg)
        - ("CONFLICT_BODY", error_msg)  -> HTTP 422
        - ("IN_FLIGHT", error_msg)      -> HTTP 409
        """
        if not self.room_exists(room_id):
            return ("NOT_FOUND", "Sala não encontrada.")

        if not idempotency_key:
            msg = self._send_message_atomic(room_id, user, text)
            if msg is None:
                return ("NOT_FOUND", "Sala não encontrada.")
            return ("CREATED", msg)

        payload_hash = hashlib.sha256(
            json.dumps({"user": user, "text": text}, sort_keys=True).encode("utf-8")
        ).hexdigest()
        idem_redis_key = f"idem:{room_id}:{idempotency_key}"
        pending_marker = f"PENDING:{payload_hash}"

        # SET NX para serializar requisições concorrentes com a mesma chave
        acquired = self.client.set(idem_redis_key, pending_marker, nx=True, ex=30)
        if acquired:
            try:
                msg = self._send_message_atomic(room_id, user, text)
                if msg is None:
                    self.client.delete(idem_redis_key)
                    return ("NOT_FOUND", "Sala não encontrada.")
                record = json.dumps({"hash": payload_hash, "message": msg})
                self.client.set(idem_redis_key, record, ex=self.config.IDEMPOTENCY_TTL)
                return ("CREATED", msg)
            except Exception:
                self.client.delete(idem_redis_key)
                raise

        # Chave já existe: aguardar conclusão caso esteja em processamento
        for _ in range(30):
            existing = self.client.get(idem_redis_key)
            if existing is None:
                return ("IN_FLIGHT", "Requisição concorrente falhou; tente novamente.")
            if existing.startswith("PENDING:"):
                pending_hash = existing.split(":", 1)[1]
                if pending_hash != payload_hash:
                    return (
                        "CONFLICT_BODY",
                        "Idempotency-Key já utilizada com corpo diferente.",
                    )
                time.sleep(0.1)
                continue

            record = json.loads(existing)
            if record["hash"] != payload_hash:
                return (
                    "CONFLICT_BODY",
                    "Idempotency-Key já utilizada com corpo diferente.",
                )
            return ("REPLAYED", record["message"])

        return ("IN_FLIGHT", "Requisição com a mesma Idempotency-Key em andamento.")

    def get_messages(self, room_id: str, after_seq: int = 0) -> Optional[dict]:
        if not self.room_exists(room_id):
            return None

        seqs = self.client.zrangebyscore(
            f"room:{room_id}:msg_seqs", f"({after_seq}", "+inf"
        )
        messages = []
        if seqs:
            raw_list = self.client.hmget(f"room:{room_id}:msg_data", seqs)
            for raw in raw_list:
                if raw:
                    messages.append(json.loads(raw))

        last_seq_raw = self.client.get(f"room:{room_id}:msg_seq")
        last_evt_raw = self.client.get(f"room:{room_id}:event_seq")
        return {
            "room_id": room_id,
            "messages": messages,
            "last_seq": int(last_seq_raw) if last_seq_raw else 0,
            "last_event_id": int(last_evt_raw) if last_evt_raw else 0,
        }

    def delete_message(
        self, room_id: str, msg_id: str, requesting_user: str
    ) -> Tuple[str, Any]:
        result = self._delete_script(
            keys=[
                f"room:{room_id}:msg_id_to_seq",
                f"room:{room_id}:msg_data",
                f"room:{room_id}:event_seq",
                f"room:{room_id}:events",
                "rooms:meta",
            ],
            args=[
                room_id,
                msg_id,
                requesting_user,
                utc_now_iso(),
                self.config.HISTORY_LIMIT,
                f"room:{room_id}:pubsub",
            ],
        )
        status, payload = result[0], result[1]
        if status == "OK":
            return ("OK", json.loads(payload))
        return (payload, None)

    def get_events_after(self, room_id: str, after_event_id: int) -> list[dict]:
        raw_events = self.client.zrangebyscore(
            f"room:{room_id}:events", f"({after_event_id}", "+inf"
        )
        return [json.loads(e) for e in raw_events]

    # ---------- Presença ----------
    def heartbeat(self, room_id: str, user: str) -> Optional[dict]:
        if not self.room_exists(room_id):
            return None

        now = time.time()
        cutoff = now - self.config.HEARTBEAT_TIMEOUT
        became_online = self._heartbeat_script(
            keys=[f"room:{room_id}:presence"],
            args=[user, f"{now:.6f}", f"{cutoff:.6f}"],
        )
        online_users = self.get_online_users(room_id)

        if int(became_online) == 1:
            evt = {
                "event": "presence",
                "data": {
                    "room_id": room_id,
                    "user": user,
                    "status": "online",
                    "online_users": online_users,
                    "timestamp": utc_now_iso(),
                },
            }
            self.client.publish(f"room:{room_id}:pubsub", json.dumps(evt))

        return {"room_id": room_id, "user": user, "online_users": online_users}

    def get_online_users(self, room_id: str) -> Optional[list[str]]:
        if not self.room_exists(room_id):
            return None
        cutoff = time.time() - self.config.HEARTBEAT_TIMEOUT
        users = self.client.zrangebyscore(
            f"room:{room_id}:presence", f"({cutoff:.6f}", "+inf"
        )
        return sorted(users)

    def sweep_expired_presence(self) -> int:
        expired_total = 0
        cutoff = time.time() - self.config.HEARTBEAT_TIMEOUT
        for room_id in self.get_room_ids():
            key = f"room:{room_id}:presence"
            candidates = self.client.zrangebyscore(key, "-inf", f"{cutoff:.6f}")
            for user in candidates:
                removed = self._expire_script(
                    keys=[key],
                    args=[user, f"{cutoff:.6f}"],
                )
                if int(removed) == 1:
                    expired_total += 1
                    online_users = self.client.zrangebyscore(
                        key, f"({cutoff:.6f}", "+inf"
                    )
                    evt = {
                        "event": "presence",
                        "data": {
                            "room_id": room_id,
                            "user": user,
                            "status": "offline",
                            "online_users": sorted(online_users),
                            "timestamp": utc_now_iso(),
                        },
                    }
                    self.client.publish(f"room:{room_id}:pubsub", json.dumps(evt))
        return expired_total