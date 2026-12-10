# Plataforma de Chat em Tempo Real Distribuída

**Integrantes:**

- Felipe de Oliveira Reno — RA: 831667
- Otávio Inácio de Oliveira — RA: 831718

Aplicação de chat distribuído desenvolvida para a disciplina de Sistemas Distribuídos utilizando **Flask**, **Redis**, **Docker** e **Kubernetes**. O foco da arquitetura é garantir que mensagens, exclusões e eventos de presença enviados a uma réplica da aplicação sejam propagados em tempo real para usuários conectados a qualquer outra réplica escalada horizontalmente.

<p align="center">
  <img src="docs/imagens/interface-chat.png" width="100%" alt="Interface da Plataforma de Chat em Tempo Real">
</p>

## Versões Utilizadas

| Componente | Versão |
| :--- | :--- |
| Python | 3.12 |
| Flask | 3.1.0 |
| Redis | 7.4 (`redis:7.4-alpine`) |
| Gunicorn | 23.0.0 (`gthread`) |
| Docker | 27.x |
| Kubernetes / kind | 1.31 / kind 0.25+ |

## Arquitetura

```text
Clientes (Navegador / curl)
          |
    Service "chat" (NodePort :30080)
       /          \
Pod flask-1    Pod flask-2   (Deployment + HPA por CPU)
       \          /
    Service "redis" (:6379)
            |
        Pod redis            (Deployment separado - estado compartilhado)
```

### Componentes Kubernetes

| Recurso | Quantidade | Função |
| :--- | :--- | :--- |
| **Deployment `chat`** | $\ge 2$ Pods | Aplicação Flask (API REST, streams SSE e worker de presença) |
| **Service `chat`** | 1 | Ponto de entrada externo (`NodePort :30080`) para os clientes |
| **HPA** | 1 | Escalabilidade horizontal automática das réplicas Flask baseada em CPU para até 6 pods|
| **Deployment `redis`** | 1 Pod | Armazenamento de estado compartilhado e barramento Pub/Sub |
| **Service `redis`** | 1 | DNS interno (`:6379`) pelo qual todas as réplicas Flask acessam o Redis |
| **ConfigMap** | 1 | Configurações de ambiente (endereço do Redis, limite de histórico, etc.) |

**Escolha do Cluster (`kind`):** Optou-se pelo **kind** (Kubernetes in Docker) por ser leve, executar localmente sem custos de infraestrutura em nuvem e permitir a criação rápida de clusters multi-nó ou com múltiplas réplicas para validar a comunicação entre Pods via Services e o comportamento do HPA.

## Decisões Arquiteturais e Mecanismos Distribuídos

* **Estado Compartilhado e Pub/Sub:** O Redis roda em um Pod e Deployment isolados (evitando o padrão *sidecar*, que isolaria o estado por Pod). Ele centraliza metadados das salas, contadores de sequência, histórico, chaves de idempotência e presença, além de distribuir eventos entre todas as réplicas via Pub/Sub.
* **Atomicidade no Envio:** As operações de incrementar o número de sequência da sala, gravar a mensagem no histórico de tamanho fixo e publicar o evento no canal Pub/Sub são executadas atomicamente (via transações `MULTI/EXEC` ou scripts Lua no Redis), evitando estados inconsistentes em caso de falhas parciais.
* **Tempo Real e Reconexão com SSE:** A comunicação servidor-cliente utiliza *Server-Sent Events* (`text/event-stream`) sem *polling*. Cada evento carrega `id` (sequência), `event` (`message`, `delete` ou `presence`) e `data` (JSON). Em caso de queda, o cliente reconecta enviando `after_seq` ou o cabeçalho `Last-Event-ID`, recebendo o replay das mensagens perdidas antes de retomar o fluxo ao vivo.
* **Exclusão Lógica (Tombstone):** Ao excluir uma mensagem (permitido apenas ao autor informado), o registro permanece no histórico marcado como apagado, preservando a ordem sequencial e propagando a remoção via SSE e replay.
* **Controle de Presença Sem Lock Distribuído:** Os clientes enviam *heartbeats* a cada 10 segundos. O servidor registra o timestamp em um `ZSET` do Redis. Um worker em segundo plano verifica usuários inativos há mais de 30 segundos e utiliza `ZREM` atômico: apenas a réplica que efetivamente remove o registro emite a notificação de `offline`, evitando eventos duplicados entre Pods.
* **Idempotência:** O envio de mensagens aceita o cabeçalho `Idempotency-Key` (gerenciado com `SET NX` e TTL). Retentativas com a mesma chave e mesmo corpo retornam a mensagem original sem duplicação; requisições com a mesma chave mas corpo divergente retornam HTTP `422`.
* **Idempotência:** O envio de mensagens aceita o cabeçalho `Idempotency-Key` (gerenciado com `SET NX` e TTL de **24 horas**). Retentativas com a mesma chave e mesmo corpo retornam a mensagem original sem duplicação; requisições com a mesma chave, mas corpo divergente, retornam HTTP `422`.

## Estrutura do Projeto

```text
.
├── app/
│   ├── __init__.py          # Factory da aplicação Flask
│   ├── config.py            # Variáveis de configuração e conexão Redis
│   ├── presence_worker.py   # Rotina em background para expiração de presença
│   ├── pubsub.py            # Gerenciamento de assinaturas Redis Pub/Sub e SSE
│   ├── redis_store.py       # Operações atômicas, histórico, ZSET e idempotência
│   └── routes.py            # Endpoints REST e stream SSE
├── k8s/                     # Manifestos Kubernetes (Deployments, Services, ConfigMap, HPA)
├── templates/               # Interface web (HTML/JS) servida pelo Flask
├── tests/
│   ├── conftest.py          # Fixtures para testes automatizados
│   ├── test_api.py          # Testes funcionais da API REST e exclusão
│   ├── test_idempotency.py  # Testes de chaves de idempotência e erro 422
│   └── test_load.py         # Testes de concorrência, ordenação e limite de histórico
├── demo.sh                  # Script de demonstração ponta a ponta via terminal
├── docker-compose.yml       # Orquestração local com múltiplas réplicas
├── Dockerfile               # Build da imagem da aplicação Flask com Gunicorn
├── main.py                  # Ponto de entrada para execução local
├── requirements.txt         # Dependências Python
└── wsgi.py                  # Entrypoint WSGI para o Gunicorn
```

## Endpoints da API

| Método | Rota | Descrição |
| :--- | :--- | :--- |
| `POST` | `/rooms` | Cria uma nova sala e retorna seu identificador curto |
| `GET` | `/rooms` | Lista todas as salas existentes |
| `POST` | `/rooms/{id}/messages` | Envia uma mensagem (suporta header `Idempotency-Key`) |
| `GET` | `/rooms/{id}/messages?after_seq=N` | Consulta o histórico da sala a partir da sequência `N` |
| `DELETE` | `/rooms/{id}/messages/{msg_id}` | Realiza exclusão lógica (*tombstone*) da mensagem do autor |
| `POST` | `/rooms/{id}/heartbeat` | Atualiza o timestamp de presença do usuário na sala |
| `GET` | `/rooms/{id}/presence` | Lista os usuários atualmente online na sala |
| `GET` | `/rooms/{id}/events` | Abre o stream SSE (`text/event-stream`) da sala |

## Como Executar

### 1. Localmente com Docker Compose (Múltiplas Réplicas)

Para validar a comunicação entre réplicas distintas antes de subir no Kubernetes:

```bash
docker compose up --build
```

*(Caso execute via Python diretamente em dois terminais distintos apontando para o mesmo Redis: `PORT=5001 python main.py` e `PORT=5002 python main.py`.)*

### 2. No Kubernetes (Kind)

1. Crie o cluster e construa a imagem da aplicação:

   ```bash
   kind create cluster --name chat-sd
   docker build -t chat-distribuido:1.0 .
   kind load docker-image chat-distribuido:1.0 --name chat-sd
   ```

2. Aplique os manifestos da pasta `k8s/`:

   ```bash
   kubectl apply -f k8s/
   ```

3. Verifique o estado dos Pods:

   ```bash
   kubectl get pods -w
   ```

   Aguarde até que os Pods da aplicação e do Redis estejam com status `Running` e prontos. Para consultar os Services e o HPA, utilize:

   ```bash
   kubectl get svc,hpa
   ```

4. Acesse a interface web utilizando o encaminhamento de porta:

   ```bash
   kubectl port-forward service/chat 8080:80
   ```

   Mantenha o comando em execução e acesse no navegador:

   `http://localhost:8080`

## Testes e Demonstração

### Testes Automatizados

Com o Redis em execução, execute a suíte de testes (API, idempotência e carga concorrente):

```bash
pytest -v
```

Espera-se que todos os **8 testes sejam aprovados (8/8)**.

### Script de Demonstração (`demo.sh`)

O script automatiza o fluxo completo via linha de comando: cria uma sala, abre duas conexões SSE simultâneas, envia mensagens, valida o recebimento cruzado, testa a exclusão de mensagens e aguarda a expiração de presença (`offline`).

Para executar:

```bash
chmod +x demo.sh
./demo.sh
```

Atualmente, o script utiliza o `BASE_URL` padrão para testar a aplicação executada pela composição de containers Docker (`docker-compose`). Entretanto, é possível alterar essa variável para apontar para outro endereço, permitindo executar a mesma demonstração contra a aplicação implantada no Kubernetes.

Por exemplo:

```bash
BASE_URL=http://<ENDERECO_DO_SERVICO> ./demo.sh
```

Assim, o mesmo fluxo de demonstração pode ser utilizado tanto para validar a composição Docker quanto para testar a implantação no Kubernetes.
