
import logging
import threading

# Cria um logger para registrar erros e avisos
logger = logging.getLogger(__name__)


class PresenceWorker:
    """
    Thread em segundo plano responsável por verificar
    e expirar usuários que não enviaram heartbeat.
    """

    def __init__(self, store, interval: float):
        # Componente responsável pelo armazenamento (Redis).
        # É através dele que consultaremos e atualizaremos a presença.
        self.store = store

        # Intervalo, em segundos, entre cada verificação.
        self.interval = interval

        # Evento utilizado para sinalizar que a thread deve parar.
        # Funciona como uma flag de controle.
        self._stop_event = threading.Event()

        # Referência à thread. Inicialmente, nenhuma thread foi criada.
        self._thread: threading.Thread | None = None

    def start(self):
        # Se já existe uma thread em execução, não cria outra.
        # Isso evita executar dois workers na mesma instância.
        if self._thread and self._thread.is_alive():
            return

        # Limpa o sinal de parada, permitindo iniciar o worker.
        self._stop_event.clear()

        # Cria uma nova thread que executará o método _run.
        # daemon=True permite que ela não impeça o encerramento
        # do processo principal quando ele terminar.
        self._thread = threading.Thread(
            target=self._run,
            name="presence-worker",
            daemon=True
        )

        # Inicia a execução da thread em segundo plano.
        self._thread.start()

    def stop(self):
        # Sinaliza para a thread que ela deve encerrar.
        # Não interrompe a execução imediatamente.
        self._stop_event.set()

    def _run(self):
        # Continua executando enquanto não receber um sinal de parada.
        while not self._stop_event.wait(self.interval):

            try:
                # Solicita ao Store que verifique os usuários expirados.
                # Usuários sem heartbeat dentro do limite serão marcados
                # como offline.
                self.store.sweep_expired_presence()

            except Exception as exc:
                # Se ocorrer algum erro (ex.: falha de conexão com Redis),
                # registra um aviso e permite que o worker continue
                # tentando nas próximas iterações.
                logger.warning(
                    "Erro ao verificar presença expirada: %s", exc
                )
