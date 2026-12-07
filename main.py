from flask import Blueprint, request, jsonify, render_template, Response

bp = Blueprint("chat", __name__)

@bp.route("/")
def index():
    return render_template("index.html")

@bp.route("/rooms", methods=["POST"])
def criar_sala():
    pass

@bp.route("/rooms", methods=["GET"])
def listar_salas():
    pass

@bp.route("/rooms/<room_id>/messages", methods=["POST"])
def enviar_mensagem(room_id):
    idem_key = request.headers.get("Idempotency-Key")
    pass

@bp.route("/rooms/<room_id>/messages", methods=["GET"])
def consultar_historico(room_id):
    after_seq = request.args.get("after_seq", default=0, type=int)
    pass

@bp.route("/rooms/<room_id>/messages/<msg_id>", methods=["DELETE"])
def excluir_mensagem(room_id, msg_id):
    pass

@bp.route("/rooms/<room_id>/heartbeat", methods=["POST"])
def enviar_heartbeat(room_id):
    pass

@bp.route("/rooms/<room_id>/presence", methods=["GET"])
def listar_usuarios_online(room_id):
    pass

@bp.route("/rooms/<room_id>/events", methods=["GET"])
def stream_sse(room_id):
    last_event_id = request.headers.get("Last-Event-ID") or request.args.get("after_seq")
    pass