# PoC — Sidecar de Configuração Dinâmica com Kafka + Redis + gRPC

## O que esta PoC valida

Um padrão onde um processo auxiliar (sidecar) é responsável por:

1. **Buscar parâmetros** de uma fonte externa (aqui: Kafka)
2. **Persistir localmente** esses parâmetros (aqui: Redis)
3. **Notificar os serviços** em tempo real quando algo muda, via gRPC streaming bidirecional

Os serviços nunca consultam a fonte de parâmetros diretamente — eles consomem apenas o que o sidecar entrega.

---

## Arquitetura

```
┌──────────────────────────────────────────────────────────┐
│  Cluster / Docker Compose                                 │
│                                                          │
│  ┌────────────────────────────┐                         │
│  │  service-a                 │                         │
│  │  → lê config da memória    │                         │
│  │  → "chamei API A" ou "B"   │                         │
│  └────────────┬───────────────┘                         │
│               │ WatchConfig (gRPC server-streaming)      │
│               ▼                                          │
│  ┌────────────────────────────┐                         │
│  │  sidecar                   │                         │
│  │  → consome Kafka           │                         │
│  │  → persiste em Redis       │                         │
│  │  → broadcast hub gRPC      │                         │
│  └───────┬────────────────────┘                         │
│          │                                               │
│  ┌───────┴───┐  ┌────────────────────────────────┐     │
│  │   Redis   │  │   Kafka — topic: parameters    │     │
│  └───────────┘  └────────────────────────────────┘     │
└──────────────────────────────────────────────────────────┘
```

---

## Como o serviço lê a configuração

Este é o ponto central do padrão. O serviço **nunca faz chamada de rede** no momento em que precisa do parâmetro.

```
┌─── goroutine watchConfig (background) ────────────────────┐
│                                                             │
│  sidecar empurra update via gRPC stream                     │
│         ↓                                                   │
│  stream.Recv() desbloqueia                                  │
│         ↓                                                   │
│  currentConfig.Store(&config{UseApiA: msg.UseApiA})         │
│                         (escrita atômica na memória)        │
└─────────────────────────────────────────────────────────────┘

┌─── goroutine principal (a cada 3s) ───────────────────────┐
│                                                             │
│  cfg := currentConfig.Load()   ← leitura atômica, zero I/O │
│  if cfg.UseApiA { chamei API A } else { chamei API B }      │
└─────────────────────────────────────────────────────────────┘
```

O tipo usado é `atomic.Pointer[config]` — thread-safe sem nenhum lock, leitura e escrita são operações atômicas do processador.

**Resultado prático:** a latência de decisão é nanosegundos, não milissegundos. O serviço nunca fica bloqueado esperando uma resposta de rede para saber qual rota tomar.

---

## Contrato gRPC (proto)

```protobuf
service SidecarService {
  // Leitura pontual — usada na inicialização para verificar conexão
  rpc GetConfig (GetConfigRequest) returns (ConfigResponse);

  // Stream aberto — sidecar empurra updates assim que chegam do Kafka
  rpc WatchConfig (WatchConfigRequest) returns (stream ConfigResponse);
}

message ConfigResponse {
  bool  use_api_a  = 1;  // toggle: true = API A, false = API B
  int64 updated_at = 2;  // unix millis
}
```

---

## Como testar

### Pré-requisitos

- Docker + Docker Compose
- Go 1.25
- `protoc` com plugins `protoc-gen-go` e `protoc-gen-go-grpc`

### Subir o ambiente

```bash
make up      # build + sobe todos os containers em background
make logs    # acompanha logs de service-a e sidecar em tempo real
```

### Trocar o toggle

```bash
make toggle-b   # publica {"use_api_a": false} no Kafka → serviço troca para API B
make toggle-a   # publica {"use_api_a": true}  no Kafka → serviço volta para API A
```

### Verificar o Redis

```bash
make redis-get   # mostra o valor atual de config:use_api_a no Redis
```

### O que você vai ver nos logs

```
# Estado inicial
service-a | [service-a] WatchConfig stream open
service-a | [service-a] config update received → use_api_a=true
service-a | [service-a] → chamei API A
service-a | [service-a] → chamei API A

# Após make toggle-b
sidecar   | [sidecar] config updated → use_api_a=false
service-a | [service-a] config update received → use_api_a=false
service-a | [service-a] → chamei API B    ← mudança instantânea

# Após make toggle-a
sidecar   | [sidecar] config updated → use_api_a=true
service-a | [service-a] config update received → use_api_a=true
service-a | [service-a] → chamei API A
```

### Regenerar código proto (se modificar o .proto)

```bash
make proto   # roda protoc e copia o código gerado para sidecar/ e service-a/
```

---

## Comportamento de resiliência

| Situação | O que acontece |
|---|---|
| Sidecar reinicia | service-a detecta EOF no stream, reconecta com backoff |
| Kafka indisponível | sidecar continua servindo o último valor do Redis |
| Redis indisponível na inicialização | sidecar espera até 20s antes de falhar |
| Mensagem inválida no Kafka | sidecar loga e descarta, não afeta o stream |
| service-a reinicia | reconecta ao sidecar, recebe config atual imediatamente |

---

## Aplicabilidade ao cenário real

Este padrão resolve dois problemas recorrentes em arquiteturas com múltiplos serviços:

### 1. Configurações buscadas no startup e mantidas em memória

**Problema atual:** cada serviço implementa sua própria lógica de busca de config, geralmente via chamada HTTP/gRPC no `main()`. Se a fonte de config estiver lenta ou fora, o serviço não sobe. Se a config mudar, é necessário redeploy ou cada serviço precisa implementar seu próprio polling.

**Com o sidecar:** o serviço sobe e pede a config ao sidecar local (que já tem em Redis). A fonte original pode estar fora — o sidecar absorve essa indisponibilidade. Quando a config muda, o push via stream chega em todos os pods simultaneamente, sem polling e sem redeploy.

### 2. Renovação periódica de token STS

**Problema atual:** uma lib centralizada renova o token STS e distribui para os serviços. Se a lógica de renovação está dentro de cada serviço (mesmo via lib compartilhada), cada pod está fazendo chamadas independentes ao STS — N serviços × M pods = muito tráfego e muitos pontos de falha.

**Com o sidecar:** o sidecar renova o token STS uma vez e empurra para todos os serviços do pod via o mesmo mecanismo de streaming. O `ConfigResponse` pode incluir o campo `sts_token` além dos toggles. O serviço guarda o token em `atomic.Value` e o usa nas chamadas — sem nunca falar com o STS diretamente.

```
Sem sidecar:
  Pod A: service → STS (a cada X min)
  Pod B: service → STS (a cada X min)
  Pod C: service → STS (a cada X min)

Com sidecar:
  Pod A: sidecar → STS (a cada X min) → service (via stream)
  Pod B: sidecar → STS (a cada X min) → service (via stream)
  Pod C: sidecar → STS (a cada X min) → service (via stream)
  (cada pod só faz uma chamada ao STS, independente de quantos serviços tem no pod)
```

### Trade-offs a considerar

**Vantagens:**
- Lógica de renovação/fetch centralizada no sidecar — serviços ficam simples
- Zero latência de leitura nos serviços (memória local)
- Resiliência: Redis como cache local garante que o sidecar sempre tem um valor para entregar
- Um único ponto de configuração para ajustar timeouts, retries, políticas de renovação

**Pontos de atenção:**
- O sidecar adiciona um hop a mais no startup (pequeno, local)
- Se o sidecar tiver um bug, afeta todos os serviços do pod — testes do sidecar são críticos
- O stream gRPC precisa de reconexão robusta (já implementado aqui com backoff)
- Em Kubernetes, o sidecar precisa subir antes do serviço principal — `initContainers` ou health checks resolvem
