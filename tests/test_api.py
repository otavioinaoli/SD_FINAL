import json
import threading
import time

import requests


def _create_room(base_url: str, name: str) -> dict:
    r = requests.post(f"{base_url}/rooms", json={"name": name}, timeout=5)
    assert r.status_code == 201
    return r.json()


def test_rooms_and_messages_flow(base_url, replica2_url):
    room = _create_room(base_url, "sala-geral")
    room_id = room["id"]

    # Lista salas a partir da segunda réplica
    list_res = requests.get(f"{replica2_url}/rooms", timeout=5)
    assert list_res.status_code == 200
    assert any(r["id"] == room_id for r in list_res.json()["rooms"])

    # Envia 3 mensagens alternando réplicas
    m1 = requests.post(
        f"{base_url}/rooms/{room_id}/messages",
        json={"user": "alice", "text": "primeira"},
        timeout=5,
    )
    m2 = requests.post(
        f"{replica2_url}/rooms/{room_id}/messages",
        json={"user": "bob", "text": "segunda"},
        timeout=5,
    )
    m3 = requests.post(
        f"{base_url}/rooms/{room_id}/messages",
        json={"user": "alice", "text": "terceira"},
        timeout=5,
    )
    assert [m1.status_code, m2.status_code, m3.status_code] == [201, 201, 201]
    assert [m1.json()["seq"], m2.json()["seq"], m3.json()["seq"]] == [1, 2, 3]

    # Consulta paginada after_seq=1
    hist = requests.get(
        f"{replica2_url}/rooms/{room_id}/messages?after_seq=1", timeout=5
    )
    assert hist.status_code == 200
    msgs = hist.json()["messages"]
    assert [m["seq"] for m in msgs] == [2, 3]


def test_tombstone_delete_and_author_permission(base_url, replica2_url):
    room_id = _create_room(base_url, "sala-delete")["id"]
    m1 = requests.post(
        f"{base_url}/rooms/{room_id}/messages",
        json={"user": "alice", "text": "msg para apagar"},
        timeout=5,
    ).json()

    # Outro usuário não pode excluir
    forbidden = requests.delete(
        f"{replica2_url}/rooms/{room_id}/messages/{m1['id']}",
        headers={"X-User": "bob"},
        timeout=5,
    )
    assert forbidden.status_code == 403

    # Autor exclui a própria mensagem
    ok = requests.delete(
        f"{replica2_url}/rooms/{room_id}/messages/{m1['id']}",
        headers={"X-User": "alice"},
        timeout=5,
    )
    assert ok.status_code == 200
    assert ok.json()["deleted"] is True

    # Tombstone permanece no histórico na mesma posição de sequência
    hist = requests.get(f"{base_url}/rooms/{room_id}/messages", timeout=5).json()
    assert len(hist["messages"]) == 1
    assert hist["messages"][0]["seq"] == 1
    assert hist["messages"][0]["deleted"] is True
    assert hist["messages"][0]["text"] == ""


def test_presence_heartbeat_shared_across_replicas(base_url, replica2_url):
    room_id = _create_room(base_url, "sala-presenca")["id"]

    r1 = requests.post(
        f"{base_url}/rooms/{room_id}/heartbeat", json={"user": "alice"}, timeout=5
    )
    r2 = requests.post(
        f"{replica2_url}/rooms/{room_id}/heartbeat", json={"user": "bob"}, timeout=5
    )
    assert r1.status_code == 200 and r2.status_code == 200

    p1 = requests.get(f"{base_url}/rooms/{room_id}/presence", timeout=5).json()
    p2 = requests.get(f"{replica2_url}/rooms/{room_id}/presence", timeout=5).json()
    assert p1["online_users"] == ["alice", "bob"]
    assert p2["online_users"] == ["alice", "bob"]


def test_sse_realtime_and_last_event_id_replay(base_url, replica2_url):
    room_id = _create_room(base_url, "sala-sse")["id"]

    # Envia msg 1 e msg 2, depois apaga msg 1
    m1 = requests.post(
        f"{base_url}/rooms/{room_id}/messages",
        json={"user": "alice", "text": "msg1"},
        timeout=5,
    ).json()
    m2 = requests.post(
        f"{base_url}/rooms/{room_id}/messages",
        json={"user": "alice", "text": "msg2"},
        timeout=5,
    ).json()
    requests.delete(
        f"{base_url}/rooms/{room_id}/messages/{m1['id']}",
        headers={"X-User": "alice"},
        timeout=5,
    )

    # Reconexão com Last-Event-ID = 1 deve fazer replay da msg2 (id=2) e do delete da msg1 (id=3)
    received = []

    def reader():
        with requests.get(
            f"{replica2_url}/rooms/{room_id}/events",
            headers={"Last-Event-ID": str(m1["event_id"])},
            stream=True,
            timeout=10,
        ) as resp:
            assert resp.status_code == 200
            evt_type = None
            evt_id = None
            for line in resp.iter_lines(decode_unicode=True):
                if line is None or line.startswith(":"):
                    continue
                if line.startswith("id:"):
                    evt_id = int(line.split(":", 1)[1].strip())
                elif line.startswith("event:"):
                    evt_type = line.split(":", 1)[1].strip()
                elif line.startswith("data:"):
                    payload = json.loads(line.split(":", 1)[1].strip())
                    received.append((evt_id, evt_type, payload))
                    if len(received) >= 3:
                        break

    t = threading.Thread(target=reader, daemon=True)
    t.start()
    time.sleep(0.5)

    # Envia msg 3 ao vivo pela réplica 1; leitor na réplica 2 deve receber em tempo real
    requests.post(
        f"{base_url}/rooms/{room_id}/messages",
        json={"user": "bob", "text": "ao vivo"},
        timeout=5,
    )
    t.join(timeout=8)

    assert len(received) == 3
    assert received[0][1] == "message" and received[0][2]["id"] == m2["id"]
    assert received[1][1] == "delete" and received[1][2]["id"] == m1["id"]
    assert received[2][1] == "message" and received[2][2]["text"] == "ao vivo"