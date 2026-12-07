import logging

from flask import Flask

from app.config import Config
from app.presence_worker import PresenceWorker
from app.pubsub import PubSubHub
from app.redis_store import RedisStore
from app.routes import bp


def create_app(start_background: bool = True) -> Flask:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    app = Flask(__name__, template_folder="../templates")
    app.config.from_object(Config)

    store = RedisStore(Config)
    hub = PubSubHub(Config)
    worker = PresenceWorker(store, interval=Config.PRESENCE_SWEEP_INTERVAL)

    app.extensions["store"] = store
    app.extensions["pubsub_hub"] = hub
    app.extensions["presence_worker"] = worker

    if start_background:
        hub.start()
        worker.start()

    app.register_blueprint(bp)
    return app