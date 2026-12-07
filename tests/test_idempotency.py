from concurrent.futures import ThreadPoolExecutor
import uuid

import requests


def test_idempotency_repeat_and_payload_mismatch(base_url, replica2_url):
    room_id = requests.post(
        f"{base_url}/rooms", json={"name": "sala-idem"}, timeout=5
    ).json()["id"]

    key = str(uuid.uuid4())
    payload = {"user": "alice", "text": "mensagem única"}

    r1 = requests.post(
        f"{base_url}/rooms/{room_id}/messages",
        headers={"Idempotency-Key": key},
        json=payload,
        timeout=5,
    )
    r2 = requests.post(
        f"{replica2_url}/rooms/{room_id}/messages",
        headers={"Idempotency-Key": key},
        json=payload,
        timeout=5,
    )
    assert r1.status_code == 201
    assert r2.status_code == 200
    assert r1.json()["id"] == r2.json()["id"]
    assert r1.json()["seq"] == r2.json()["seq"]

    # Mesma chave com corpo diferente deve retornar 422
    r3 = requests.post(
        f"{base_url}/rooms/{room_id}/messages",
        headers={"Idempotency-Key": key},
        json={"user": "alice", "text": "texto alterado"},
        timeout=5,
    )
    assert r3.status_code == 422

    # Apenas 1 mensagem deve estar armazenada
    msgs = requests.get(f"{base_url}/rooms/{room_id}/messages", timeout=5).json()["messages"]
    assert len(msgs) == 1


def test_idempotency_concurrent_same_key(base_url, replica2_url):
    room_id = requests.post(
        f"{base_url}/rooms", json={"name": "sala-idem-conc"}, timeout=5
    ).json()["id"]

    key = str(uuid.uuid4())
    payload = {"user": "carol", "text": "envio concorrente"}
    urls = [base_url, replica2_url]

    def send_once(i: int):
        url = urls[i % len(urls)]
        return requests.post(
            f"{url}/rooms/{room_id}/messages",
            headers={"Idempotency-Key": key},
            json=payload,
            timeout=10,
        )

    with ThreadPoolExecutor(max_workers=10) as pool:
        responses = list(pool.map(send_once, range(10)))

    status_codes = [r.status_code for r in responses]
    assert status_codes.count(201) == 1
    assert status_codes.count(200) == 9

    msg_ids = {r.json()["id"] for r in responses}
    assert len(msg_ids) == 1

    msgs = requests.get(f"{base_url}/rooms/{room_id}/messages", timeout=5).json()["messages"]
    assert len(msgs) == 1