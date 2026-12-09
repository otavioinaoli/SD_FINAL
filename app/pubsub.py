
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

    Ou seja:
    - Recebe eventos do Redis.
    - Identifica a sala do evento.
    - Distribui o evento para os clientes SSE daquela sala.
    """

    def __init__(self, config):
        self.config = config

        # Lock utilizado para proteger o acesso às estruturas compartilhadas
        # entre as diferentes threads.
        self._lock = threading.Lock()

        # Dicionário que associa cada sala a um conjunto de filas.
        #
        # Cada fila representa uma conexão SSE de um cliente.
        #
        # Exemplo:
        # {
        #     "sala1": {fila_joao, fila_maria},
        #     "sala2": {fila_pedro}
        # }
        #
        # defaultdict(set) cria automaticamente um conjunto vazio
        # quando uma sala ainda não existe no dicionário.
        self._subscribers: dict[str, set[queue.Queue]] = defaultdict(set)

        # Evento utilizado para sinalizar que a thread deve parar.
        self._stop_event = threading.Event()

        # Referência à thread responsável por escutar o Redis.
        self._thread: threading.Thread | None = None

    def start(self):
        # Evita iniciar outra thread caso já exista uma em execução.
        if self._thread and self._thread.is_alive():
            return

        # Remove um possível sinal de parada anterior.
        self._stop_event.clear()

        # Cria uma thread independente que executará o método _run.
        self._thread = threading.Thread(
            target=self._run,
            name="redis-pubsub-hub",
            daemon=True
        )

        # Inicia a thread.
        self._thread.start()

    def stop(self):
        # Sinaliza para a thread que ela deve encerrar.
        self._stop_event.set()

    def subscribe(self, room_id: str) -> queue.Queue:
        # Cria uma fila para armazenar os eventos destinados a esse cliente.
        # O limite de 256 evita que a fila cresça indefinidamente.
        q: queue.Queue = queue.Queue(maxsize=256)

        # Protege o dicionário durante a inclusão da nova inscrição.
        with self._lock:
            # Adiciona a fila ao conjunto de inscritos da sala.
            self._subscribers[room_id].add(q)

        # Devolve a fila para a rota SSE consumir os eventos.
        return q

    def unsubscribe(self, room_id: str, q: queue.Queue):
        # Protege o acesso ao dicionário.
        with self._lock:
            # Recupera os inscritos daquela sala.
            subs = self._subscribers.get(room_id)

            if subs:
                # Remove a fila correspondente ao cliente desconectado.
                subs.discard(q)

                # Se não houver mais clientes na sala, remove sua entrada.
                if not subs:
                    self._subscribers.pop(room_id, None)

    def _dispatch(self, room_id: str, event: dict):
        # Recupera uma cópia das filas inscritas na sala.
        # Isso evita manter o lock durante a distribuição dos eventos.
        with self._lock:
            targets = list(self._subscribers.get(room_id, ()))

        # Percorre todas as filas dos clientes daquela sala.
        for q in targets:
            try:
                # Insere o evento sem bloquear a execução.
                q.put_nowait(event)

            except queue.Full:
                # Se a fila estiver cheia, descarta o evento mais antigo
                # para liberar espaço para o evento mais recente.
                try:
                    q.get_nowait()
                    q.put_nowait(event)

                except queue.Empty:
                    pass

    def _run(self):
        # Continua tentando enquanto não receber um sinal de parada.
        while not self._stop_event.is_set():

            client = None
            pubsub = None

            try:
                # Cria uma conexão com o Redis.
                client = redis.Redis(
                    host=self.config.REDIS_HOST,
                    port=self.config.REDIS_PORT,
                    db=self.config.REDIS_DB,
                    decode_responses=True,
                )

                # Cria um objeto responsável por escutar mensagens Pub/Sub.
                # ignore_subscribe_messages=True ignora mensagens de confirmação
                # de inscrição nos canais.
                pubsub = client.pubsub(ignore_subscribe_messages=True)

                # Inscreve-se em todos os canais que seguem o padrão:
                # room:*:pubsub
                #
                # Exemplo:
                # room:sala1:pubsub
                # room:sala2:pubsub
                #
                # O PSUBSCRIBE permite escutar vários canais com um padrão.
                pubsub.psubscribe("room:*:pubsub")

                logger.info("PubSubHub conectado ao Redis.")

                # Enquanto o worker estiver ativo, continua recebendo eventos.
                while not self._stop_event.is_set():

                    # Tenta obter uma mensagem do Redis.
                    # Se não houver mensagem, espera no máximo 1 segundo.
                    message = pubsub.get_message(timeout=1.0)

                    # Ignora ausência de mensagem e mensagens que não sejam
                    # notificações de publicação (pmessage).
                    if not message or message.get("type") != "pmessage":
                        continue

                    # Recupera o nome do canal que publicou o evento.
                    channel = message["channel"]

                    # Separa o nome do canal pelos dois-pontos.
                    # Exemplo: room:sala1:pubsub
                    parts = channel.split(":")

                    # Esperamos exatamente três partes:
                    # ["room", "sala1", "pubsub"]
                    if len(parts) != 3:
                        continue

                    # Extrai o identificador da sala.
                    room_id = parts[1]

                    # Converte o conteúdo JSON recebido do Redis em dicionário.
                    event = json.loads(message["data"])

                    # Distribui o evento para os clientes SSE daquela sala.
                    self._dispatch(room_id, event)

            except redis.RedisError as exc:
                # Se ocorrer um erro relacionado ao Redis, registra o erro
                # e aguarda 1 segundo antes de tentar reconectar.
                logger.warning(
                    "Erro no PubSubHub (reconectando em 1s): %s", exc
                )
                time.sleep(1.0)

            except Exception as exc:
                # Captura outros erros inesperados.
                logger.exception(
                    "Erro inesperado no PubSubHub: %s", exc
                )
                time.sleep(1.0)

            finally:
                # Fecha a inscrição Pub/Sub quando sair do bloco try.
                if pubsub:
                    try:
                        pubsub.close()
                    except Exception:
                        pass

                # Fecha a conexão com o Redis.
                if client:
                    try:
                        client.close()
                    except Exception:
                        pass
