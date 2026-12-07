from concurrent.futures import ThreadPoolExecutor

import requests


def test_load_within_history_limit(base_url, replica2_url, history_limit):
    room_id = requests.post(
        f"{base_url}/rooms", json={"name": "sala-carga-exata"}, timeout=5
    ).json()["id"]

    total_requests = min(60, history_limit)
    urls = [base_url, replica2_url]

    def send_msg(i: int):
        url = urls[i % len(urls)]
        r = requests.post(
            f"{url}/rooms/{room_id}/messages",
            json={"user": f"user-{i % 5}", "text": f"carga #{i}"},
            timeout=15,
        )
        return r.status_code, r.json() if r.status_code == 201 else None

    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(send_msg, range(total_requests)))

    created_count = sum(1 for status, _ in results if status == 201)
    assert created_count == total_requests

    hist = requests.get(f"{base_url}/rooms/{room_id}/messages", timeout=10).json()
    stored = hist["messages"]
    seqs = [m["seq"] for m in stored]

    # Sem lacunas, sem duplicatas e contagem 201 == total armazenado
    assert len(stored) == created_count
    assert len(set(seqs)) == len(seqs)
    assert seqs == list(range(1, created_count + 1))


def test_load_exceeding_history_limit(base_url, replica2_url, history_limit):
    room_id = requests.post(
        f"{base_url}/rooms", json={"name": "sala-carga-limite"}, timeout=5
    ).json()["id"]

    total_requests = history_limit + 30
    urls = [base_url, replica2_url]

    def send_msg(i: int):
        url = urls[i % len(urls)]
        r = requests.post(
            f"{url}/rooms/{room_id}/messages",
            json={"user": f"user-{i % 5}", "text": f"overflow #{i}"},
            timeout=15,
        )
        return r.status_code

    with ThreadPoolExecutor(max_workers=20) as pool:
        statuses = list(pool.map(send_msg, range(total_requests)))

    created_count = statuses.count(201)
    assert created_count == total_requests

    hist = requests.get(f"{base_url}/rooms/{room_id}/messages", timeout=10).json()
    stored = hist["messages"]
    seqs = [m["seq"] for m in stored]

    # Respeita o limite de histórico, sem lacunas nem duplicatas, e última seq == total de 201
    assert len(stored) == history_limit
    assert len(set(seqs)) == history_limit
    expected_start = created_count - history_limit + 1
    assert seqs == list(range(expected_start, created_count + 1))