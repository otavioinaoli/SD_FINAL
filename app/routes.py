import json
import queue

from flask import (
    Blueprint,
    Response,
    current_app,
    jsonify,
    render_template,
    request,
    stream_with_context,
)

bp = Blueprint("chat", __name__)


def _format_sse(event_type: str, data: dict, event_id: int | None = None) -> str:
    lines = []
    if event_id is not None:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event_type}")
    lines.append(f"data: {json.dumps(data, ensure_ascii=False)}")
    return "\n".join(lines) + "\n\n"


@bp.after_app_request
def add_replica_header(response):
    response.headers["X-Replica-Id"] = current_app.config["POD_NAME"]
    return response


# ---------- Interface Web ----------
@bp.get("/")
def index():
    return render_template(
        "index.html",
        pod_name=current_app.config["POD_NAME"],
        heartbeat_timeout=current_app.config["HEARTBEAT_TIMEOUT"],
    )


# ---------- Probes Kubernetes ----------
@bp.get("/healthz")
def healthz():
    return jsonify({"status": "alive", "replica": current_app.config["POD_NAME"]}), 200


@bp.get("/readyz")
def readyz():
    store = current_app.extensions["store"]
    try:
        if store.ping():
            return jsonify({"status": "ready", "replica": current_app.config["POD_NAME"]}), 200
    except Exception as exc:
        return jsonify({"status": "not_ready", "error": str(exc)}), 503
    return jsonify({"status": "not_ready"}), 503


# ---------- Salas ----------
@bp.post("/rooms")
def create_room():
    body = request.get_json(silent=True) or {}
    name = (body.get("name") or "").strip()
    if not name:
        return jsonify({"error": "O campo 'name' é obrigatório."}), 400
    room = current_app.extensions["store"].create_room(name)
    return jsonify(room), 201


@bp.get("/rooms")
def list_rooms():
    rooms = current_app.extensions["store"].list_rooms()
    return jsonify({"rooms": rooms}), 200


# ---------- Mensagens ----------
@bp.post("/rooms/<room_id>/messages")
def send_message(room_id: str):
    body = request.get_json(silent=True) or {}
    user = (body.get("user") or "").strip()
    text = (body.get("text") or "").strip()
    if not user or not text:
        return jsonify({"error": "Os campos 'user' e 'text' são obrigatórios."}), 400

    idem_key = request.headers.get("Idempotency-Key")
    if idem_key is not None:
        idem_key = idem_key.strip() or None

    store = current_app.extensions["store"]
    status, payload = store.send_message(room_id, user, text, idempotency_key=idem_key)

    if status == "CREATED":
        return jsonify(payload), 201
    if status == "REPLAYED":
        resp = jsonify(payload)
        resp.status_code = 200
        resp.headers["X-Idempotency-Replayed"] = "true"
        return resp
    if status == "NOT_FOUND":
        return jsonify({"error": payload}), 404
    if status == "CONFLICT_BODY":
        return jsonify({"error": payload}), 422
    return jsonify({"error": payload}), 409


@bp.get("/rooms/<room_id>/messages")
def list_messages(room_id: str):
    after_seq_raw = request.args.get("after_seq", "0")
    try:
        after_seq = int(after_seq_raw)
        if after_seq < 0:
            raise ValueError()
    except ValueError:
        return jsonify({"error": "'after_seq' deve ser um inteiro >= 0."}), 400

    result = current_app.extensions["store"].get_messages(room_id, after_seq=after_seq)
    if result is None:
        return jsonify({"error": "Sala não encontrada."}), 404
    return jsonify(result), 200


@bp.delete("/rooms/<room_id>/messages/<msg_id>")
def delete_message(room_id: str, msg_id: str):
    body = request.get_json(silent=True) or {}
    user = (
        request.headers.get("X-User")
        or request.args.get("user")
        or body.get("user")
        or ""
    ).strip()

    if not user:
        return (
            jsonify({"error": "Informe o autor via header 'X-User', query 'user' ou body."}),
            400,
        )

    store = current_app.extensions["store"]
    status, payload = store.delete_message(room_id, msg_id, user)
    if status == "OK":
        return jsonify(payload), 200
    if status == "ROOM_NOT_FOUND":
        return jsonify({"error": "Sala não encontrada."}), 404
    if status == "MSG_NOT_FOUND":
        return jsonify({"error": "Mensagem não encontrada no histórico."}), 404
    if status == "FORBIDDEN":
        return jsonify({"error": "Apenas o autor pode excluir esta mensagem."}), 403
    return jsonify({"error": "Erro ao excluir mensagem."}), 500


# ---------- Presença ----------
@bp.post("/rooms/<room_id>/heartbeat")
def heartbeat(room_id: str):
    body = request.get_json(silent=True) or {}
    user = (body.get("user") or "").strip()
    if not user:
        return jsonify({"error": "O campo 'user' é obrigatório."}), 400

    result = current_app.extensions["store"].heartbeat(room_id, user)
    if result is None:
        return jsonify({"error": "Sala não encontrada."}), 404
    return jsonify(result), 200


@bp.get("/rooms/<room_id>/presence")
def presence(room_id: str):
    users = current_app.extensions["store"].get_online_users(room_id)
    if users is None:
        return jsonify({"error": "Sala não encontrada."}), 404
    return jsonify({"room_id": room_id, "online_users": users}), 200


# ---------- Stream SSE ----------
@bp.get("/rooms/<room_id>/events")
def sse_events(room_id: str):
    store = current_app.extensions["store"]
    hub = current_app.extensions["pubsub_hub"]

    if not store.room_exists(room_id):
        return jsonify({"error": "Sala não encontrada."}), 404

    last_event_id_raw = request.headers.get("Last-Event-ID")
    after_seq_raw = request.args.get("after_seq")

    since_id: int | None = None
    cursor_raw = last_event_id_raw if last_event_id_raw is not None else after_seq_raw
    if cursor_raw is not None and cursor_raw.strip() != "":
        try:
            since_id = int(cursor_raw)
        except ValueError:
            return jsonify({"error": "Cursor SSE inválido."}), 400

    # Inscreve ANTES do replay para não perder eventos durante a transição ao vivo
    client_queue = hub.subscribe(room_id)

    @stream_with_context
    def event_stream():
        last_sent_id = since_id if since_id is not None else 0
        try:
            # Comentário inicial força o envio imediato dos headers HTTP
            yield f": connected replica={current_app.config['POD_NAME']}\n\n"

            if since_id is not None:
                missed_events = store.get_events_after(room_id, since_id)
                for evt in missed_events:
                    evt_id = evt.get("event_id")
                    yield _format_sse(evt["event"], evt["data"], event_id=evt_id)
                    if evt_id is not None and evt_id > last_sent_id:
                        last_sent_id = evt_id

            while True:
                try:
                    evt = client_queue.get(timeout=15)
                except queue.Empty:
                    yield ": keepalive\n\n"
                    continue

                evt_type = evt["event"]
                if evt_type == "presence":
                    yield _format_sse("presence", evt["data"], event_id=None)
                else:
                    evt_id = evt.get("event_id")
                    if evt_id is not None and evt_id <= last_sent_id:
                        continue
                    yield _format_sse(evt_type, evt["data"], event_id=evt_id)
                    if evt_id is not None:
                        last_sent_id = evt_id
        finally:
            hub.unsubscribe(room_id, client_queue)

    headers = {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        "Connection": "keep-alive",
        "X-Accel-Buffering": "no",
    }
    return Response(event_stream(), headers=headers)