import logging
import threading

logger = logging.getLogger(__name__)


class PresenceWorker:
    """Thread em segundo plano que verifica e expira usuários sem heartbeat."""

    def __init__(self, store, interval: float):
        self.store = store
        self.interval = interval
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run, name="presence-worker", daemon=True
        )
        self._thread.start()

    def stop(self):
        self._stop_event.set()

    def _run(self):
        while not self._stop_event.wait(self.interval):
            try:
                self.store.sweep_expired_presence()
            except Exception as exc:
                logger.warning("Erro ao verificar presença expirada: %s", exc)