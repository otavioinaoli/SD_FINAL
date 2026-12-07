import json
import logging
import queue
import threading
import time
from collections import defaultdict

import redis

logger = logging.getLogger(__name__)


class PubSubHub:
    """
    Mantém uma única assinatura Redis PSUBSCRIBE por processo/worker e faz
    fan-out para filas em memória dos clientes SSE conectados.
    """

    def __init__(self, config):
        self.config = config
        self._lock = threading.Lock()
        self._subscribers: dict[str, set[queue.Queue]] = defaultdict(set)
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run, name="redis-pubsub-hub", daemon=True
        )
        self._thread.start()

    def stop(self):
        self._stop_event.set()

    def subscribe(self, room_id: str) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=256)
        with self._lock:
            self._subscribers[room_id].add(q)
        return q

    def unsubscribe(self, room_id: str, q: queue.Queue):
        with self._lock:
            subs = self._subscribers.get(room_id)
            if subs:
                subs.discard(q)
                if not subs:
                    self._subscribers.pop(room_id, None)

    def _dispatch(self, room_id: str, event: dict):
        with self._lock:
            targets = list(self._subscribers.get(room_id, ()))
        for q in targets:
            try:
                q.put_nowait(event)
            except queue.Full:
                # Descarta evento mais antigo para evitar vazamento de memória em clientes lentos
                try:
                    q.get_nowait()
                    q.put_nowait(event)
                except queue.Empty:
                    pass

    def _run(self):
        while not self._stop_event.is_set():
            client = None
            pubsub = None
            try:
                client = redis.Redis(
                    host=self.config.REDIS_HOST,
                    port=self.config.REDIS_PORT,
                    db=self.config.REDIS_DB,
                    decode_responses=True,
                )
                pubsub = client.pubsub(ignore_subscribe_messages=True)
                pubsub.psubscribe("room:*:pubsub")
                logger.info("PubSubHub conectado ao Redis.")

                while not self._stop_event.is_set():
                    message = pubsub.get_message(timeout=1.0)
                    if not message or message.get("type") != "pmessage":
                        continue
                    channel = message["channel"]
                    parts = channel.split(":")
                    if len(parts) != 3:
                        continue
                    room_id = parts[1]
                    event = json.loads(message["data"])
                    self._dispatch(room_id, event)
            except redis.RedisError as exc:
                logger.warning("Erro no PubSubHub (reconectando em 1s): %s", exc)
                time.sleep(1.0)
            except Exception as exc:
                logger.exception("Erro inesperado no PubSubHub: %s", exc)
                time.sleep(1.0)
            finally:
                if pubsub:
                    try:
                        pubsub.close()
                    except Exception:
                        pass
                if client:
                    try:
                        client.close()
                    except Exception:
                        pass