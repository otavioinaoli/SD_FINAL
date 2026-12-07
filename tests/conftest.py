import os
import pytest

BASE_URL = os.getenv("CHAT_URL", "http://127.0.0.1:5001").rstrip("/")
REPLICA2_URL = os.getenv("CHAT_URL_2", BASE_URL).rstrip("/")
HISTORY_LIMIT = int(os.getenv("HISTORY_LIMIT", "100"))


@pytest.fixture(scope="session")
def base_url():
    return BASE_URL


@pytest.fixture(scope="session")
def replica2_url():
    return REPLICA2_URL


@pytest.fixture(scope="session")
def history_limit():
    return HISTORY_LIMIT