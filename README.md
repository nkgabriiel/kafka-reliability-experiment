# Garantias de entrega em sistemas orientados a eventos: um experimento controlado com Apache Kafka

[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.25151377.svg)](https://doi.org/10.5281/zenodo.25151377)

Experimento prático do Trabalho de Conclusão de Curso sobre **garantias de entrega de mensagens** em arquiteturas orientadas a eventos. O mesmo fluxo de e-commerce (pedido → pagamento → estoque) é implementado em versões que acrescentam, uma a uma, as técnicas de proteção mais usadas com o Kafka. Todas as versões passam pelas mesmas falhas injetadas, com a mesma carga e as mesmas métricas, lidas de fora do sistema.

O repositório tem o código, a bateria de experimentos, os dados brutos de todas as rodadas (CSV, configuração e logs) e as instruções para reproduzi-las.

**Principais resultados**

- **Cada técnica fecha a falha que ataca, e só ela.** A idempotência de consumer (V3) elimina a duplicação, a outbox transacional (V4) elimina a perda entre gravar e publicar, e o retry com DLQ (V5) isola a mensagem envenenada em vez de perdê-la.
- **Proteger contra um defeito pode abrir outro.** A V3 troca duplicação por perda: ela descarta a reentrega de um evento cujo efeito já foi gravado, mas cujo evento de saída não chegou a ser publicado. Uma deduplicação que **reemite** o evento de saída (variante V3b) elimina esse defeito.
- **Transações Kafka não cobrem o banco de dados.** A V6 (exactly-once do Kafka no lugar da outbox) perde pedidos nas quedas, porque o banco e o Kafka commitam em transações separadas. Somada à outbox (V6b), não perde nenhum.
- **A consistência se paga em latência e disponibilidade.** A outbox acrescenta cerca de metade do intervalo do poller por salto, e o monólito (V0) nunca duplica nem perde, mas rejeita quase metade dos pedidos enquanto está fora do ar.
- **O resultado se repete.** A rerodada para a revisão da banca (1.100 repetições, em outra máquina) reproduziu o mesmo padrão de integridade em todas as células comparadas e mostrou, com uma queda determinística dentro do processo, que cada queda afeta exatamente o pedido que estava no ponto vulnerável.

## Sumário

- [Visão geral](#visão-geral)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Versões como configuração](#versões-como-configuração)
- [Reprodução](#reprodução)
- [Resultados do artigo: bateria única](#resultados-do-artigo-bateria-única)
- [Rerodada para a revisão da banca](#rerodada-para-a-revisão-da-banca)
- [Limitações](#limitações)
- [Histórico de desenvolvimento (Fases 3 a 8)](#histórico-de-desenvolvimento-fases-3-a-8)
- [Como citar e licença](#como-citar-e-licença)

## Visão geral

### Problema de pesquisa

Sistemas distribuídos que se comunicam por mensageria assíncrona estão sujeitos a falhas parciais: quedas de broker, falhas de rede e serviços que caem no meio do processamento de uma mensagem. Sem tratamento explícito, essas falhas resultam em **duplicação de efeito** (um pagamento cobrado duas vezes) ou **perda** (uma baixa de estoque que nunca ocorre), muitas vezes sem nenhum erro visível.

Este trabalho mede, empiricamente, o quanto cada técnica de garantia de entrega reduz a duplicação e a perda sob falhas injetadas, e a que custo em latência, vazão e disponibilidade.

### Desenho experimental

- **Sistema:** três microsserviços (`order-service`, `payment-service` e `stock-service`), cada um com o seu schema no PostgreSQL, conversando pelo Kafka. Um monólito (V0) faz o mesmo fluxo numa única transação, sem mensageria.
- **Variável independente:** a versão, isto é, o conjunto de proteções ligadas (ver [Versões como configuração](#versões-como-configuração)). Todas as versões de V1 em diante são **o mesmo código**, com proteções ligadas por *profile* do Spring.
- **Tratamentos:** cenários de falha injetada (queda de serviço em pontos críticos, mensagem envenenada, falha passageira, queda e partição do broker e do banco, latência de rede, reinício de consumer) e um cenário de controle sem falha.
- **Variáveis dependentes:** pedidos duplicados, pedidos perdidos (presos), pedidos na DLQ, estoque baixado além do devido, pedidos rejeitados na entrada, latência até a conclusão, vazão e tempo de recuperação.
- **Medição externa:** a bateria lê o resultado no banco e na API, depois de cada repetição. Uma repetição só vale se a falha **atingiu a janela** que pretendia testar (por exemplo, havia mensagem em voo quando o serviço morreu).

### Stack

Java 21, Spring Boot 4.1.1 (Spring Kafka 4.1.1, `kafka-clients` 4.2.1), Apache Kafka 3.8.0 em modo KRaft, PostgreSQL 16, Docker Compose, Toxiproxy 2.5.0 (falhas de rede) e Testcontainers (testes de integração). A bateria e as tabelas são scripts Python que só usam a biblioteca padrão; os gráficos usam matplotlib.

## Estrutura do repositório

```
.
├── docker-compose.yml           # Kafka (KRaft) + PostgreSQL + os três serviços (+ monólito, no profile v0)
├── docker-compose.override.yml  # nomes fixos dos containers
├── docker-compose.toxiproxy.yml # camada de falha de rede (Toxiproxy), usada pela bateria
├── docker/postgres/             # script de inicialização (schemas)
├── monolito-pedidos/            # versão 0 (monólito transacional)
├── order-service/               # serviços: uma base de código para as versões V1 a V6b
├── payment-service/
├── stock-service/
├── integration-tests/           # testes de integração (Testcontainers)
├── benchmark/                   # bateria, etapas, tabelas, gráficos e scripts das sessões da rerodada
│   ├── bateria.py               #   roda versões × cenários × repetições e grava um CSV
│   ├── etapas.py                #   etapas nomeadas (cada uma numa pasta), em sequência
│   ├── resumo_rerodada.py       #   tabelas de entrega da rerodada (.md e .csv)
│   ├── grafico.py, grafico_revisao.py   # figuras (requer matplotlib)
│   └── sessao{1,2,3a,3b}.sh     #   sequência de etapas de cada sessão da rerodada
├── docs/                        # material suplementar do artigo
│   ├── material-suplementar.pdf #   versão de referência
│   ├── material-suplementar.tex #   fonte LaTeX (modelo SBC)
│   ├── gen_apendice.py          #   tabelas dos dados do artigo (results/bateria/, results/verificacao/)
│   ├── gen_rerodada.py          #   tabelas da rerodada (results/rerodada/)
│   └── tabelas/                 #   tabelas geradas pelos dois scripts (.tex)
├── failure-injection/           # scripts avulsos de falha (Fases 3 a 6)
└── results/
    ├── v1/ … v4/                # validação do mecanismo de cada versão (Fases 3 a 6)
    ├── verificacao/             # suíte de integração e testes gerais de 1 repetição
    ├── bateria/                 # dados do artigo: matriz, sensibilidade, controle, timeout de 45 s, robustez
    ├── rerodada/                # dados da rerodada para a banca (uma pasta por etapa)
    └── etapas.csv               # índice de todas as etapas rodadas (início, duração, linhas, inválidas, erros)
```

O material suplementar do artigo está em [`docs/`](docs/), e o PDF é a versão de referência. As tabelas são refeitas a partir dos dados do repositório com `py docs/gen_apendice.py` e `py docs/gen_rerodada.py`, que gravam em `docs/tabelas/`. Para recompilar o `.tex`, são necessários também o `referencias.bib`, o modelo da SBC (`sbc-template.sty` e `sbc.bst`) e o `.aux` do artigo, de onde vêm as referências a tabelas e seções "do artigo"; sem o `.aux`, elas aparecem como "??".

## Versões como configuração

As versões **V1 a V6 são o mesmo código**, e cada uma é uma configuração que liga ou desliga proteções. Foi o que tornou possível rodar **exatamente o mesmo teste** em todas. A versão é escolhida pela variável `VERSAO` (padrão `v5`) e cada proteção é um *profile* do Spring, em `application-<proteção>.properties`:

| Versão | Profiles ligados | Proteção adicionada |
|---|---|---|
| v1 | (nenhum) | baseline sem proteção |
| v2 | `producer-idempotente` | producer idempotente |
| v3 | + `dedupe` | idempotência de consumer |
| v4 | + `outbox` | transactional outbox |
| v5 | + `retry-dlq` | retry com backoff e DLQ |
| v6 | + `transacoes` | transações Kafka (read-process-write), no lugar da outbox no pagamento e no estoque |
| v5b (variante) | v5 + `dlq-cancela` | o pedido cuja mensagem foi para a DLQ é cancelado, e não fica preso |
| v6b (variante) | v5 + `transacoes-e-outbox` | transações Kafka somadas à outbox (a V6 cumulativa) |
| v3b (rerodada) | v3 + `dedupe-reemite` | a deduplicação reemite o evento de saída, com o mesmo id, em vez de só descartar a reentrega |
| v4sd (rerodada) | `producer-idempotente` + `outbox` | outbox sem a deduplicação (fora da sequência cumulativa) |
| v6sd (rerodada) | `producer-idempotente` + `transacoes` | transações Kafka sem a deduplicação (fora da sequência cumulativa) |

As **sete versões do trabalho são V0 a V6**. As demais são **variantes**: a V5b mostra o que a V5 ganharia ao tratar a DLQ, a V6b é a V6 realmente cumulativa (a V6 do roadmap desliga a outbox no pagamento e no estoque), e as três últimas foram criadas na rerodada para isolar o efeito de um mecanismo (ver [Rerodada para a revisão da banca](#rerodada-para-a-revisão-da-banca)).

A **V0** (monólito) é outro programa (`monolito-pedidos/`), no profile `v0` do compose, com a API na porta 8090.

### Ganchos de falha e parâmetros

Os ganchos de falha são iguais em todas as versões, ficam desligados por padrão e se controlam por variáveis de ambiente do compose:

| Variável | Efeito |
|---|---|
| `ATRASO_ACK_MS` | espera antes de confirmar (`ack`) a mensagem de entrada no `payment-service` |
| `ATRASO_PUBLICACAO_{ORDER,PAYMENT,STOCK}_MS` | alarga a janela entre o passo de banco e a publicação (espera antes do envio, nas V1 a V3; idade mínima do evento na outbox, na V4 em diante) |
| `PRODUTO_ENVENENADO` | `produtoId` que faz o processamento falhar sempre (poison message) |
| `FAILURE_RATE` | percentual (0 a 100) das chamadas do pagamento que falham de forma aleatória |
| `CRASH_PONTO`, `CRASH_PRODUTO` | queda dentro do processo (`Runtime.halt`) do `payment-service` no pedido que contém `CRASH_PRODUTO`, no ponto `antes_do_ack` ou `antes_da_publicacao` (rerodada) |
| `SESSION_TIMEOUT_MS`, `HEARTBEAT_MS` | tempos do consumer group do `payment-service` (padrão 45 s e 3 s) |
| `ORDER_SESSION_TIMEOUT_MS`, `ORDER_HEARTBEAT_MS` | os mesmos tempos no `order-service` (rerodada; padrão 45 s e 3 s) |
| `OUTBOX_INTERVALO_MS` | intervalo do poller da outbox (rerodada; padrão 500 ms) |
| `LISTENER_CONCURRENCY` | threads do consumer do pagamento (a bateria usa 3, uma por partição) |
| `RETRY_MAX_RETENTATIVAS` | retentativas do retry no pagamento (padrão 3, ou seja, 4 tentativas); só tem efeito nas versões com retry |
| `KAFKA_BOOTSTRAP`, `DB_HOSTPORT` | passam o tráfego pelo Toxiproxy (cenários de rede) |

### Como sabemos que a configuração equivale à versão original

Cada proteção foi conferida com um teste diferencial, trocando só `VERSAO`:

| Teste | Resultado |
|---|---|
| Replay de offsets | v2: 2 pagamentos e estoque tirado 3 vezes; v3: 1 e 1 |
| Queda entre gravar e publicar | v2: 2 pagamentos; v3: pedido `PENDENTE` para sempre; v4: `CONCLUIDO` com 1 pagamento |
| Mensagem envenenada | v4: 10 tentativas e a mensagem some; v5: 4 tentativas e vai para a DLQ |
| Suíte de integração (6 testes) | passa na configuração padrão (v5) |

As tags `v0-baseline-monolitico` a `v6-transacoes-kafka` guardam o código de cada versão antes dessa unificação. A tag `v-final-2` é o código e os dados do artigo; a rerodada partiu dela.

## Reprodução

Esta seção explica como reproduzir, numa máquina nova, qualquer resultado publicado aqui: desde uma verificação de 20 minutos até a bateria completa. Os dados publicados ficam versionados no Git, então uma reprodução pode apagar a pasta de uma etapa na sua cópia, rodá-la de novo e comparar o resultado com o original usando `git diff`.

### Requisitos

| Ferramenta | Versão usada na rerodada | Observação |
|---|---|---|
| Docker (Desktop ou Engine) com Compose v2 | Docker Desktop 29.9.3, WSL2, 12 CPUs e 7,3 GB para o Docker | os serviços são compilados dentro das imagens; não é preciso JDK para a bateria |
| Python | 3.15.2 (a bateria do artigo usou 3.14) | a bateria e as tabelas só usam a biblioteca padrão |
| matplotlib | qualquer versão recente | só para os gráficos (`grafico.py`, `grafico_revisao.py`); opcional |
| JDK | 21 (Eclipse Temurin 21.0.13) | só para a suíte de integração (`integration-tests/`, via `mvnw`) |
| Bash | Git Bash no Windows | só para os scripts `benchmark/*.sh` |
| Git | qualquer | |

As imagens usadas são `apache/kafka:3.8.0`, `postgres:16-alpine`, `ghcr.io/shopify/toxiproxy:2.5.0` e `eclipse-temurin:21-jdk-alpine` / `21-jre-alpine` (build e execução dos serviços). As versões das bibliotecas Java estão fixadas nos `pom.xml`; o `kafka-clients` resolvido (4.2.1) está registrado em `results/rerodada/dependency-tree.txt`.

**Portas usadas no host:** 29092 (Kafka), 5433 (PostgreSQL; a 5432 foi evitada para não conflitar com um PostgreSQL local), 8080 a 8082 (serviços), 8090 (monólito) e 8474 (API do Toxiproxy). Elas precisam estar livres.

**Sistema operacional.** Todas as rodadas foram feitas no Windows (10 no artigo, 11 na rerodada) com o Docker Desktop sobre WSL2, e os comandos abaixo usam `py`, o launcher do Python no Windows, dentro do Git Bash. Em Linux ou macOS, troque `py` por `python3`; para os scripts `.sh`, que chamam `py`, defina antes `py() { python3 "$@"; }; export -f py`. Essas plataformas não foram testadas.

### 1. Obter o código

```bash
git clone https://github.com/nkgabriiel/kafka-reliability-experiment.git
cd kafka-reliability-experiment
git checkout v-revisao      # código e dados da revisão; para o artigo original, v-final-2
```

### 2. Verificação rápida (cerca de 20 minutos)

Sobe o ambiente, confere que ele está de pé e roda a suíte de integração (6 testes):

```bash
docker compose up -d --build                  # versão padrão (v5); VERSAO=v3 docker compose up -d --build para outra
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec postgres psql -U tcc -d tcc_pedidos -c "\dn"     # schemas pedido, pagamento e estoque
docker compose down -v

py benchmark/etapas.py --etapas suite         # grava results/verificacao/suite/integracao.csv: 6 linhas "passou"
```

A suíte sobe a própria infraestrutura com Testcontainers e cobre o fluxo completo, a deduplicação no replay de offsets, a outbox numa queda entre gravar e publicar, o producer idempotente (com o teste de controle sem idempotência) e o retry com DLQ.

### 3. Reproduzir uma etapa da bateria

Cada etapa tem um nome, uma pasta e uma duração estimada (`py benchmark/etapas.py --listar --etapas sessao1 sessao2 sessao3a sessao3b`; sem `--etapas`, lista só as de verificação). Para refazer uma etapa e comparar com o publicado:

```bash
rm -rf results/rerodada/calibracao                         # o original continua no Git
py benchmark/etapas.py --etapas r0-calibracao --sem-graficos
py benchmark/resumo_rerodada.py calibracao                 # gera tabela_calibracao.md e .csv na pasta da etapa
git diff -- results/rerodada/calibracao/tabela_calibracao.md
```

A **R0 é o melhor ponto de partida** (cerca de 30 minutos): ela compara C1 e C2 nas V1, V3, V4 e V6b com a matriz do artigo e diz, célula por célula, se a sua máquina encontra os mesmos defeitos.

Algumas etapas da rerodada usam `--sem-build` (R10, R3 com 45 s, R7 e R8), para poderem rodar enquanto o código é editado. Antes delas, construa as imagens uma vez:

```bash
docker compose -f docker-compose.yml -f docker-compose.override.yml -f docker-compose.toxiproxy.yml --profile v0 build
```

Outros comandos úteis:

```bash
py benchmark/bateria.py --perfil completo --versoes v1 v4 --cenarios kill_ack --estimar   # só a duração estimada
py benchmark/etapas.py --etapas r8-halt --retomar          # continua uma etapa interrompida de onde parou
py benchmark/grafico.py results/rerodada/calibracao/bateria.csv --saida PASTA   # figuras a partir do CSV
```

### 4. Reproduzir tudo

As etapas disputam as mesmas portas e containers: **rode uma de cada vez, nunca em paralelo**. As durações abaixo são as medidas (`results/etapas.csv`).

**Artigo** (máquina i7-8700K, novembro de 2026; pastas em `results/verificacao/` e `results/bateria/`):

| Comando | Etapas | Duração medida |
|---|---|---|
| `py benchmark/etapas.py --etapas verificacao` | `suite`, `geral-a`, `geral-b`, `geral-c` | cerca de 2,4 h |
| `py benchmark/etapas.py --etapas matriz` | `matriz` (11 cenários × 9 versões × 5) e `sensibilidade` | 7,3 h + 4,4 h |
| `py benchmark/etapas.py --etapas revisao` | `controle`, `timeout45`, `robustez` | 1,2 h + 1,8 h + 2,1 h |
| `py benchmark/grafico_revisao.py` | figuras 9 a 12 e a tabela da revisão | segundos |

**Rerodada** (máquina Ryzen 5 7600X, dezembro de 2026; pastas em `results/rerodada/`). Cada sessão é um script que roda as etapas em sequência, retoma uma etapa interrompida (até 3 tentativas) e gera a tabela de cada uma:

| Script | Etapas (tabela de `resumo_rerodada.py`) | Duração medida |
|---|---|---|
| `bash benchmark/sessao1.sh` | `r0-calibracao` (`calibracao`), `r1-controle` (`controle`), `r4-anomalias` (`anomalias`) | 3,9 h |
| `bash benchmark/sessao2.sh` | `r2-poller` (`poller`), `r3-c7-sigkill` (`c7`), `r5-c11-timeout` (`c11`), `r9-retry10` (`retry10`) | 5,7 h |
| `bash benchmark/sessao3a.sh` | constrói as imagens, roda os diferenciais e depois `r10-taxa1` (`taxa1`) e `r3-kill-consumer-t45` (`c7t45`) | 1,5 h |
| `bash benchmark/sessao3b.sh` | `r6-fora-da-sequencia` (`fora`), `r7-v3b` (`v3b`), o diferencial da queda dentro do processo e `r8-halt` (`halt`) | 1,6 h |

Os scripts gravam nas pastas fixas de cada etapa e usam `--retomar`, então **apague antes as pastas que a sessão grava** (as da tabela de [Mapa dos dados da rerodada](#mapa-dos-dados-da-rerodada); na 3B, também `results/rerodada/diferenciais-sessao3b/m3-halt-flush`). Cada mecanismo novo da rerodada passou antes por um teste diferencial de 1 repetição: `benchmark/diferenciais_sessao1.sh`, `diferenciais_sessao2.sh` e `diferenciais_sessao3b.sh` (os da sessão 3A estão dentro de `sessao3a.sh`).

### 5. Como saber se reproduziu

- **O que deve se repetir é o padrão de integridade:** quais células têm defeito (em quantas das 5 repetições) e de que tipo (duplicado, perdido, DLQ). Na R0, a máquina da rerodada concordou com a do artigo nas 8 células comparadas, e as porcentagens variaram até 3 pontos percentuais.
- **As porcentagens variam um pouco**, porque o instante da falha é sorteado (±1,5 s) e a quantidade de mensagens em voo depende do instante. Com n = 5, diferenças de poucos pontos percentuais não são significativas.
- **Latência, vazão e recuperação dependem da máquina.** Compare a ordem entre as versões, não os valores absolutos.
- **Toda repetição tem uma coluna `valida`**, que diz se a falha atingiu a janela testada. Uma etapa reproduzida deve terminar com 0 inválidas e 0 com erro, como as publicadas (`results/etapas.csv`).

### Como a bateria funciona

`benchmark/bateria.py` roda, para cada versão e cada cenário: recria os serviços com a versão e os ganchos do cenário, cria pedidos em taxa fixa, injeta a falha no meio da carga, espera a recuperação e **lê o resultado de fora do sistema** (banco e API). Cada repetição vira uma linha do CSV, gravada assim que termina. As imagens são construídas uma vez por execução (o código é o mesmo para todas as versões). `benchmark/etapas.py` dá nome a combinações de argumentos da bateria, grava cada uma numa pasta e registra a execução em `results/etapas.csv`.

**Garantias da medida:**

- **Aquecimento:** 2 pedidos descartados antes de cada repetição, para o custo da primeira mensagem não distorcer o tempo.
- **Instante da falha sorteado** (±1,5 s em torno do ponto base), por cenário e repetição, **igual para todas as versões** na mesma repetição (`--instante-fixo` desliga).
- **Validade da falha:** só vale a repetição em que a falha **atingiu a janela**. Nas quedas, exige pelo menos uma mensagem em voo no instante em que o serviço morreu (medido pelo `FinishedAt` do Docker); no veneno, o pedido envenenado ser tentado mais de uma vez; na falha passageira, algum pedido precisar de nova tentativa; na queda dentro do processo, o marcador que o próprio serviço grava ao cair. Repetição inválida é refeita (até 2 vezes) e, se continuar inválida, sai das médias.
- **Tolerância a erro e retomada:** uma repetição que falha por infraestrutura é refeita depois de restaurar os serviços; se persistir, é registrada com o erro e a rodada segue. `--retomar` continua uma rodada interrompida a partir do CSV.
- **Dados brutos não são sobrescritos:** a bateria recusa gravar numa pasta que já tem `bateria.csv`, a menos que seja com `--retomar`.
- **Configuração e máquina registradas:** cada pasta tem um `config.json` com os argumentos, os cenários, a semente e a máquina (processador, memória, sistema, versões do Python e do Docker). Com `--logs`, os logs dos três serviços de cada repetição ficam em `logs/<versão>/<cenário>/`.

**Métricas** (por repetição): `duplicados` (pedidos com mais de 1 pagamento), `perdidos` (pedidos presos, que não chegaram a `CONCLUIDO` nem `CANCELADO`), `cancelados` (por falha técnica, só na V5b), `estoque_extra` (estoque tirado além dos pedidos concluídos), `dlq` (pedidos desta repetição em alguma DLQ, contados só pelas mensagens commitadas), `criacao_falhou` (pedidos rejeitados na criação, que mede disponibilidade), a latência da criação até `CONCLUIDO` (mediana, p95 e máxima) e `recuperacao_s` (da falha até o último pedido normal concluir; vazio se algum nunca concluiu). Colunas de controle: `valida`, `sinal_falha` (a evidência de que a falha atingiu a janela), `falha_em_s`, `tentativas` e `erro`. As etapas da revisão do professor acrescentam `vazao_pedidos_s`, `oferta_pedidos_s`, `reservas`, `pagamentos_aprovados` e `reserva_sem_pagamento`; as da rerodada, a latência e a recuperação pelo **relógio do banco** (`p50_db`, `p95_db`, `max_db` e `recuperacao_db_s`, a partir de `data_conclusao − data_criacao`, gravados pela JVM do `order-service`).

**Cenários principais** (ambiente comum: session timeout de 6 s, 3 threads no consumer do pagamento):

| Código | Cenário | Falha injetada | Carga |
|---|---|---|---|
| C0 | `controle_2`, `_10`, `_25` | nenhuma | 2, 10 e 25 pedidos/s |
| C1 | `kill_ack` | `docker kill` do pagamento aos 5 s, com `ATRASO_ACK_MS=2000` | 20 pedidos, 2/s |
| C2 | `kill_publicacao` | `docker kill` do pagamento aos 5 s, com `ATRASO_PUBLICACAO_PAYMENT_MS=2000` | 20 pedidos, 2/s |
| C3 | `poison` | um pedido (o 6º) com o produto envenenado | 30 pedidos, 5/s |
| C4 | `falha_transitoria` | `FAILURE_RATE=50` | 40 pedidos, 5/s |
| C5 | `queda_broker` | Kafka fora por 8 s | 30 pedidos, 3/s |
| C6 | `queda_banco` | PostgreSQL fora por 8 s | 30 pedidos, 3/s |
| C7 | `restart_consumer` | `docker restart` do pagamento (rebalanceamento) | 30 pedidos, 3/s |
| C8 | `latencia_rede` | +1,5 s de latência entre os serviços e o Kafka, por 12 s (Toxiproxy) | 30 pedidos, 3/s |
| C9 | `particao_rede` | partição de rede com o Kafka por 15 s (Toxiproxy) | 30 pedidos, 3/s |
| C10 | `particao_banco` | partição de rede com o PostgreSQL por 8 s (Toxiproxy) | 30 pedidos, 3/s |
| C11 | `queda_pedidos` | `docker kill` do `order-service` (a porta de entrada) aos 5 s | 20 pedidos, 2/s |

Os cenários de sensibilidade variam um parâmetro de um cenário principal: a janela do ack (`kill_ack_janela_0`, `_200`, `_400`, `_800`), a taxa de falha passageira (`falha_transitoria_5`, `_15`, `_30`), mais mensagens envenenadas (`poison_10`, que é o C12: 3 de 30) e o número de retentativas (`retry_1`, `_5`, `_9`). Os cenários da rerodada estão na [seção dela](#rerodada-para-a-revisão-da-banca). A lista completa, com todos os parâmetros, está no dicionário `CENARIOS` de `benchmark/bateria.py`.

## Resultados do artigo: bateria única

Resultados das Fases 9 e 10 e da revisão do professor, publicados no artigo (tag `v-final-2`). Todas as versões passaram pelos mesmos cenários, com a mesma carga e as mesmas métricas ([Como a bateria funciona](#como-a-bateria-funciona)).

### Resultado final (matriz completa e sensibilidade, n = 5 por célula)

Dados brutos: `results/bateria/matriz-completa/bateria.csv` (465 repetições: 11 cenários, 9 versões) e `results/bateria/matriz-sensibilidade/bateria.csv` (370 repetições). **Todas as 835 repetições foram válidas e nenhuma terminou em erro** (duas foram refeitas automaticamente por não terem atingido a janela da falha). Gráficos e tabela dos dois CSVs juntos: `results/bateria/final/`.

![Mapa de calor](results/bateria/final/1_mapa_de_calor.png)

Média por repetição (em **negrito**, o problema que apareceu em todas as 5 repetições). "N" é o total de pedidos enviados por repetição:

| Cenário (N) | V0 | V1 | V2 | V3 | V4 | V5 | V5b | V6 | V6b |
|---|---|---|---|---|---|---|---|---|---|
| Queda na janela do ack (20) | 0, mas **44% rejeitados** | **3,6 duplicados** | **3,0 duplicados** | 0 | 0 | 0 | 0 | **2,6 perdidos** | 0 |
| Queda entre gravar e publicar (20) | 0, mas **43% rejeitados** | **3,0 duplicados** | **3,0 duplicados** | **2,6 perdidos** | 0 | 0 | 0 | **2,6 perdidos** | 0 |
| Mensagem envenenada (30) | n/a | **1 perdida** | **1 perdida** | **1 perdida** | **1 perdida** | **1 na DLQ** | **1 cancelada** | **1 na DLQ** | **1 na DLQ** |
| Falha passageira 50% (40) | n/a | 0 | 0 | 0 | 0 | **3,0 na DLQ** | **3,4 canceladas** | **2,2 na DLQ** | **2,2 na DLQ** |
| Queda do broker (30) | n/a | **3,8 duplicados** | 4,4 duplicados (4 de 5) | 0 | 0 | 0 | 0 | 0,8 perdidos (3 de 5) | 0 |
| Partição de rede com o Kafka (30) | n/a | **3,0 duplicados** | **3,4 duplicados** | 0 | 0 | 0 | 0 | **3,0 perdidos** | 0 |
| Queda do banco, restart do consumer, latência de rede, partição do banco | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Queda do `order-service` (20) | 0, mas **48% rejeitados** | 0 (47% rejeitados) | 0 (48%) | 0 (47%) | 0 (48%) | 0 (46%) | 0 (47%) | 0 (47%) | 0 (48%) |

Disponibilidade e recuperação ficam em figuras próprias, e o mapa estrito (que conta DLQ e cancelados) em `1b_mapa_de_calor_estrito.png`:

![Disponibilidade](results/bateria/final/4_disponibilidade.png)

### Sensibilidade: como o resultado muda com o parâmetro

**Janela do ack** (figura 6): a duplicação cresce com a janela nas versões que não deduplicam. Em % dos pedidos, para janelas de 0, 200, 400, 800 e 2000 ms: V1 0, 5, 4, 8 e 18; V2 0, 4, 3, 7 e 15; V6 (que perde, em vez de duplicar) 0, 2, 5, 8 e 13. V3, V4, V5, V5b e V6b ficam em 0 em todas as janelas. Com janela de 0 ms nenhuma versão falha: a falha erra a janela.

![Janela](results/bateria/final/6_varredura_janela.png)

**Taxa de falha passageira** (figura 7): com 5% e 15% de falha nenhuma versão perde pedido. A V5 só passa a mandar pedidos para a DLQ a partir de 30% (1,0% dos pedidos) e chega a 7,5% com 50%. As V1 a V4 ficam em 0 nas quatro taxas.

![Taxa de falha](results/bateria/final/7_varredura_taxa_falha.png)

**Retentativas do retry** (figura 8, falha de 50%): o que vai para a DLQ na V5 é uma questão de **parâmetro**, não do mecanismo. Pedidos que não concluem, em % de 40, com 1, 3, 5 e 9 retentativas: V5 23,5; 7,5; 3,0 e 0,0; V6 20,0; 5,5; 2,5 e 0,5. Com 9 retentativas a V5 iguala as V1 a V4 (0 pedidos na DLQ), mas a latência máxima sobe de cerca de 3 s (1 retentativa) para 27 s (9). Ou seja, mais tentativas trocam pedidos na DLQ por tempo de espera.

![Retry](results/bateria/final/8_varredura_retry.png)

**Mais mensagens envenenadas** (`poison_10`, 3 de 30): V1 a V4 perdem os 3; V5, V6 e V6b mandam os 3 para a DLQ; a V5b cancela os 3.

### Leitura dos resultados

- **Cada técnica fecha a falha que ataca:** a V3 elimina a duplicação (0 contra 3 a 4 por repetição nas V1 e V2), a V4 elimina a perda entre gravar e publicar (0 contra 2,6 da V3), e a V5 isola a mensagem envenenada na DLQ em vez de perdê-la.
- **A V3 troca duplicação por perda** (ela descarta a reentrega, mas o evento não foi publicado), e a V4 corrige isso com a outbox.
- **A V2 parece igual à V1:** ela protege a escrita no broker (provado no teste da Fase 4), não o consumidor.
- **A V6 literal perde pedidos** nas quedas do pagamento, na queda do broker e na partição de rede (0,8 a 3,0 por repetição), pela razão da Fase 8: sem a outbox, o banco fica fora da transação do Kafka. A **V6b**, que mantém a outbox, não perdeu nenhum pedido sem registro em nenhum cenário (os que não concluem estão na DLQ, como na V5). A V6b é, portanto, a forma correta de somar transações Kafka às proteções anteriores.
- **A V4 não é "melhor" que a V5:** o mapa estrito mostra a V5 pior na falha passageira (7,5% contra 0%), mas a curva de retentativas mostra que isso vem das 4 tentativas da V5 contra 10 do padrão das V1 a V4. Com 9 retentativas a V5 iguala as V1 a V4, e só ela isola o pedido envenenado (a V4 o perde sem registro).
- **A V5b dá estado final ao pedido,** mas não aumenta os pedidos concluídos: o ganho é a visibilidade.
- **A V0 nunca duplica nem perde,** porque tudo é uma transação só, mas rejeita pedidos quando cai (40% a 48% nas quedas de serviço): a consistência se paga em disponibilidade.
- **Queda da porta de entrada:** a integridade é perfeita em todas as versões, e todas rejeitam cerca de metade dos pedidos durante a queda. Nas V4 a V6b o último pedido leva cerca de 45 s para concluir, contra 7 a 9 s nas V1 a V3. A explicação provável é que, com a outbox, o pedido aceito logo antes da queda fica gravado e só é publicado quando o `order-service` volta ao ar (a inicialização leva cerca de 40 s); nas V1 a V3 ele já tinha saído para o Kafka. **A rerodada (R5) mostrou que a causa é outra:** a recuperação acompanha o session timeout do consumer do `order-service`, e cai de cerca de 45 s para cerca de 6 s com 6 s.
- **Custo da proteção:** a latência com a outbox é maior. Na partição do banco, por exemplo, a mediana vai de 0,3 s (V1 a V3) para 1,1 a 1,9 s (V4 a V6b), e com latência de rede de 6 s para 8 a 9 s, por causa do intervalo de varredura da outbox.

### Revisão do professor: cenário sem falha, session timeout de 45 s e robustez

Três etapas fecharam lacunas apontadas na revisão do artigo (novembro de 2026): **385 repetições, todas válidas e nenhuma com erro**. Dados em `results/bateria/controle-c0/`, `timeout-45s/` e `robustez/`; figuras 9 a 12 e `tabela_revisao.md` em `results/bateria/revisao/` (`py benchmark/grafico_revisao.py`).

**C0, sem falha (figuras 9 e 10).** Sem injetar falha, o custo de cada camada aparece sozinho. Mediana do tempo até o pedido concluir, com 2, 10 e 25 pedidos/s (p95 entre parênteses, a 2 pedidos/s):

| Versão | 2 pedidos/s | 10 pedidos/s | 25 pedidos/s |
|---|---|---|---|
| V0 (monólito) | 0,03 s (0,03) | 0,02 s | 0,03 s |
| V1, V2 e V3 | 0,22 s (0,23) | 0,23 s | 0,12 a 0,13 s |
| V6 (transações Kafka) | 0,36 s (0,61) | 0,48 s | 0,65 s |
| V4, V5 e V5b (outbox) | 1,03 a 1,06 s (1,27 a 1,32) | 0,99 a 1,08 s | 1,29 a 1,38 s |
| V6b (transações e outbox) | 0,93 s (1,25) | 1,17 s | 1,34 s |

- **A outbox é o maior custo** (cerca de 0,8 s a mais na mediana que a V1, por causa do intervalo de varredura do poller), seguida das transações Kafka (0,1 a 0,5 s). V2 e V3 custam o mesmo que a V1. A V0 é uma ordem de grandeza mais rápida porque não passa pelo Kafka.
- **Vazão:** todas as versões acompanham a carga a 2 pedidos/s (2,0). A 25 pedidos/s, V0 a V3 ficam em 24,0 a 24,3 e as versões com outbox em 21,6 a 21,8; a diferença vem da cauda de latência (o último pedido termina cerca de 1 s depois), não de fila: a latência quase não cresce de 2 para 25 pedidos/s. **O sistema não chegou a saturar nesses níveis**, então a capacidade máxima não foi medida.
- A latência é a observada pelo cliente, por sondagem (a cada 0,15 s, em paralelo), igual para todas as versões. A resolução é de cerca de 0,15 a 0,3 s: os valores absolutos das V1 a V3 (0,12 a 0,23 s) estão perto do piso da medição, e a diferença para a outbox (cerca de 1 s) é bem maior que ela. A rerodada (R1) mediu pelo relógio do banco: 0,027 a 0,029 s nas V1 a V3.

**Session timeout de 45 s (figura 11).** `kill_ack` (C1) e `restart_consumer` (C7) repetidos com o padrão do compose (45 s, heartbeat de 3 s) em vez dos 6 s da bateria, nas V1 a V6b (o monólito não usa Kafka):

- **A integridade não muda.** No `kill_ack`, pedidos com problema (6 s e 45 s): V1 18% e 16%, V2 15% e 14%, V6 13% e 13%; V3, V4, V5, V5b e V6b ficam em 0 nos dois. No restart, todas as versões ficam em 0 nos dois.
- **O tempo de recuperação muda muito no `kill_ack`:** de 21 a 25 s para 55 a 60 s (cerca de 31 a 36 s a mais), e a mediana da latência vai de 12 a 15 s para 45 a 49 s. O consumer que morreu só perde as partições quando a sessão expira; com 45 s, os pedidos esperam esse tempo.
- **No restart nada muda** (recuperação de 11 a 13 s nos dois casos). Provável causa: o `docker restart` é gracioso, o consumer avisa que está saindo e o rebalanceamento é imediato, sem esperar a sessão expirar. **A rerodada (R3) confirmou:** com SIGKILL, a recuperação passa a acompanhar o session timeout (6 a 7 s com 6 s; cerca de 45 s com 45 s).

**Robustez (figura 12).** C1 a C4 (`kill_ack`, `kill_publicacao`, `poison` e `falha_transitoria`), nas 9 versões aplicáveis, repetidos com a **ordem dos 34 blocos sorteada** (semente 7, gravada em `config.json`) e **Kafka e Postgres recriados do zero a cada bloco** (`down -v`). Das 34 células comparadas com a matriz principal, **33 diferem menos de 4 pontos percentuais** (a maior, 3,0, é a V1 no `kill_ack`: 18% e 15%). A exceção é a V6b na falha transitória (5,5% e 10,0%), que conta pedidos na DLQ de uma falha aleatória, com n = 5. Os padrões não mudaram: V1 e V2 duplicam, a V3 perde só quando a falha ocorre entre gravar e publicar, V6 perde, V4, V5, V5b e V6b não perdem sem registro, e o veneno é perdido nas V1 a V4. A única repetição fora do padrão anterior foi 1 de 40 pedidos perdidos na V3 na falha transitória (0,5%): é compatível com o mecanismo (V1 a V4 descartam a mensagem depois de 10 tentativas, o que, com 50% de falha, acontece com cerca de 0,1% dos pedidos), e a rerodada (R4) a confirmou nos logs: esperando até 120 s, 2 pedidos da V3 em 10 repetições foram descartados depois de 10 tentativas.

**Invariante "nenhuma reserva sem pagamento".** Em todas as 385 repetições, `reserva_sem_pagamento` foi 0, inclusive nas versões que perdem pedidos (V6) e nas que duplicam (V1 e V2, em que o pagamento e a reserva se duplicam juntos). Vale só para essas rodadas: as 835 repetições anteriores não têm as colunas, e a medida é um mínimo garantido (ver as métricas em [Como a bateria funciona](#como-a-bateria-funciona)).

**Ambiente de execução.** Intel Core i7-8700K a 3,7 GHz (6 núcleos, 12 threads), 15,9 GB de RAM, Windows 10 Pro (build 19045); Docker Desktop 29.6.2 sobre WSL2, com 12 CPUs e 7,7 GB de memória para o Docker, sem limites por container; imagens `eclipse-temurin:21-jre-alpine` (Java 21) e Python 3.14. Cada rodada nova grava esses dados em `maquina`, dentro de seu `config.json`. A matriz principal e a de sensibilidade rodaram na mesma máquina.

## Rerodada para a revisão da banca

Em dezembro de 2026, a banca do TCC levantou dúvidas sobre o método e sobre algumas explicações do artigo. A rerodada respondeu a elas com **12 etapas novas da bateria (1.100 repetições, todas válidas e nenhuma com erro)**, rodadas numa máquina diferente da do artigo, a partir da tag `v-final-2`. Os dados do artigo (`results/bateria/`, `results/verificacao/` e `results/v1` a `v4`) não foram alterados.

**Regras seguidas:** toda mudança de código ficou **desligada por padrão**, e a suíte de integração passou em 6 de 6 antes e depois de cada bloco de mudanças (`results/rerodada/suite-antes`, `suite-depois` e `suite-sessao3`). Cada mecanismo novo passou por um teste diferencial de 1 repetição antes da etapa longa (`results/rerodada/diferenciais*`). Cada etapa rodou sozinha, e as interrompidas foram retomadas com `--retomar`, sem recomeçar.

**Ambiente:** AMD Ryzen 5 7600X (6 núcleos, 12 threads), 15,1 GB de RAM, Windows 11 Pro; Docker Desktop 29.9.3 sobre WSL2, com 12 CPUs e 7,3 GB para o Docker; Python 3.15.2. O artigo rodou num Intel Core i7-8700K com Windows 10 e Docker Desktop 29.6.2.

### Mudanças de código

| Mudança | O que faz | Usada em |
|---|---|---|
| Instante de conclusão no banco | `data_conclusao` gravada pelo `order-service` (e pelo monólito) no primeiro evento final, para medir latência e recuperação pelo relógio do banco, sem depender da sondagem | todas as etapas |
| Poller e session timeout configuráveis | `OUTBOX_INTERVALO_MS` e `ORDER_SESSION_TIMEOUT_MS` (padrões inalterados: 500 ms e 45 s) | R2, R5 |
| `pedidoId` nos logs | o poller da outbox, o retry, a DLQ e as tentativas que falham registram o pedido | R4 |
| Variantes `v4sd` e `v6sd` | só configuração: outbox e transações Kafka sem a deduplicação | R6 |
| Variante V3b | na reentrega de um evento já processado, o pagamento e o estoque releem o que gravaram e **reemitem** o evento de saída, com um id derivado do evento de entrada, para que a cópia seja descartada por quem já a recebeu | R7, R8 |
| Reserva de estoque por pedido | tabela `estoque.reserva`, gravada só na V3b, para o estoque saber o que reemitir | R7, R8 |
| Queda dentro do processo | `Runtime.halt(1)` no `payment-service`, no ponto exato (antes do ack ou entre o commit e a publicação) e só no pedido com o produto gatilho; antes do ack, o envio ao Kafka é esvaziado (`flush`) antes da queda | R8 |

### Resultados

| Etapa | Pergunta | Resultado |
|---|---|---|
| **R0**, calibração | A máquina nova encontra os mesmos defeitos? | **Sim, nas 8 células** (C1 e C2 nas V1, V3, V4 e V6b): V1 duplica e V3 perde em C2 em 5 de 5 repetições, V4 e V6b não têm defeito; as porcentagens variam até 3 pontos |
| **R1**, C0 sem falha, n = 20 e 10 | Qual é o custo de cada camada, medido sem o piso da sondagem? | p50 pelo banco a 2 pedidos/s: V0 0,001 s, **V1 a V3 0,027 a 0,029 s**, V6 0,29 s, versões com outbox 0,79 a 0,91 s. A sondagem marcava 0,19 a 0,20 s nas V1 a V3: era quase só o piso da medição. Nenhum pedido deixou de concluir nas 360 repetições |
| **R2**, intervalo do poller | O custo da outbox vem do poller? | Sim: o excesso sobre a V1 segue **meio intervalo por salto pela outbox** (3 saltos na V4 e na V6b, 1 na V6), de 50 a 500 ms. Com 50 ms, a V4 fica em 0,12 s, e C2 continua sem defeitos |
| **R3**, C7 com SIGKILL | O rebalanceamento rápido do C7 vem do reinício gracioso? | Com SIGKILL e session timeout de 6 s, a recuperação é de 6,1 a 7,2 s (gracioso: 7,9 a 8,8 s), sem defeitos. **Com 45 s, ela vai a 43,8 a 45,8 s em todas as versões**: no SIGKILL, quem manda é o session timeout |
| **R4**, casos anômalos, até 120 s de espera | Os pedidos que não concluíram têm explicação? | Sim. Na V3 com 50% de falha passageira, 2 pedidos em 10 repetições foram **descartados depois de 10 tentativas** pelo tratamento padrão do Spring (sem DLQ), confirmado nos logs. A V2 em C2 e a V6 com 9 retentativas não deixaram nenhum pedido sem concluir |
| **R5**, C11 com o `order-service` a 6 s | De onde vem a recuperação de cerca de 45 s no C11 (queda do `order-service`)? | **Da sessão do consumer do `order-service`:** com o padrão de 45 s, a recuperação mediana é de 44,7 a 45,0 s nas V1, V3, V4, V5 e V6b; com 6 s, cai para **6,1 a 6,4 s**. Sem defeitos nos dois casos |
| **R6**, fora da sequência | A outbox e as transações Kafka protegem sem a deduplicação? | **Em C1, não:** `v4sd` 15% e `v6sd` 14% de duplicados, como a V2 (16%). **Em C2, a outbox sozinha protege** (0%), porque o ack sai logo depois do commit; as transações sozinhas não (13%), porque o pagamento no banco fica fora da transação Kafka |
| **R7**, V3b | Os pedidos presos da V3 vêm do desenho que descarta a reentrega? | **Sim.** Em C2, a V3 prendeu 14% dos pedidos (5 de 5 repetições) e a **V3b, 0%**, sem nenhum duplicado. Em C1, as duas ficam em 0 |
| **R8**, queda dentro do processo | Os defeitos dependem da janela alargada de 2 s? | **Não.** Sem atraso artificial, cada queda afeta **exatamente 1 pedido** (o que estava no ponto), e só nas versões expostas: V1 e V2 o duplicam nos dois pontos; a V3 o perde antes da publicação e não antes do ack; a V6 o perde nos dois; V3b, V4 e V6b não têm defeito. A janela alargada só aumentava quantos pedidos caíam nela |
| **R9**, retry com 10 tentativas | A DLQ da V5 na falha passageira é um efeito do número de tentativas? | Sim. Com 9 retentativas, a falha passageira de 50% quase não manda nada à DLQ (V5 e V6: 0; V5b e V6b: 1 pedido em 5 repetições), e as V5 a V6b continuam guardando todo veneno na DLQ (C3 e C12), enquanto a **V4 o perde**. O custo é a latência: p95 de cerca de 47 s em C3 |
| **R10**, chegada de 1 pedido/s | A fila que se forma a 2 pedidos/s distorce o resultado? | **A integridade não muda:** os defeitos aparecem nas mesmas células, em 5 de 5 repetições. A fila inflava a latência: com 1 pedido/s, o p95 pelo banco cai de 30 a 50% onde a janela do ack conta (V1 em C1: 13,9 → 9,0 s) |

Cada pasta tem a tabela completa (`tabela_*.md`), com a contagem por repetição, a mediana e o intervalo mínimo–máximo. Na R8, a coluna `afetados_por_rep` mostra os pedidos afetados em cada uma das 5 repetições.

**Uma correção durante a R8.** No primeiro diferencial da queda dentro do processo, a queda "antes do ack" matava o processo com o evento de saída ainda no buffer do producer (o envio ao Kafka é assíncrono). O ponto deixava de ser "depois da publicação", e a V3 prendia um pedido por defeito do gancho, e não do desenho. O gancho passou a esvaziar o envio (`flush`) antes da queda nesse ponto, e o diferencial foi refeito antes da etapa longa. Os dois diferenciais estão publicados: `diferenciais-sessao3b/m3-halt` (antes) e `m3-halt-flush` (depois).

### Cenários da rerodada

| Cenário | Diferença para o cenário base |
|---|---|
| `controle_{2,10}_poller_{50,100,250,500}`, `kill_publicacao_poller_50` | C0 e C2 com `OUTBOX_INTERVALO_MS` variando |
| `kill_consumer`, `kill_consumer_t45` | C7 com `docker kill` (SIGKILL) em vez de `docker restart`, com session timeout de 6 s e de 45 s |
| `queda_pedidos_order6` | C11 com `ORDER_SESSION_TIMEOUT_MS=6000` |
| `kill_publicacao_obs120`, `falha_transitoria_obs120`, `retry_9_obs120` | C2 na V2, C4 na V3 e retry com 9 retentativas na V6, esperando até 120 s pela conclusão (antes, 25 a 35 s), para um pedido atrasado não ser contado como preso |
| `poison_r9`, `falha_transitoria_r9`, `poison_10_r9` | C3, C4 e C12 com `RETRY_MAX_RETENTATIVAS=9` |
| `kill_ack_taxa1`, `kill_publicacao_taxa1` | C1 e C2 com chegada de 1 pedido/s |
| `halt_antes_do_ack`, `halt_antes_da_publicacao` | 20 pedidos a 2/s; o 10º leva o produto gatilho e derruba o `payment-service` por dentro, sem janela alargada; a bateria espera o contêiner sair e o religa |

### Mapa dos dados da rerodada

| Pasta em `results/rerodada/` | Etapa | Repetições | Duração medida |
|---|---|---|---|
| `calibracao/` | R0 | 40 | 0,5 h |
| `controle-c0/` | R1 | 360 | 3,1 h |
| `anomalias/` (`casos.md`, `casos_logs.md`) | R4 | 30 | 0,4 h |
| `poller/` | R2 | 265 | 2,4 h |
| `c7-sigkill/` | R3 | 80 | 0,9 h |
| `c11-timeout/` | R5 | 50 | 0,7 h |
| `retry10/` | R9 | 75 | 1,7 h |
| `taxa1/` | R10 | 40 | 0,5 h |
| `c7-sigkill-t45/` | R3, com 45 s | 40 | 1,0 h |
| `fora-da-sequencia/` | R6 | 30 | 0,4 h |
| `v3b/` | R7 | 20 | 0,3 h |
| `halt/` | R8 | 70 | 0,9 h |
| `suite-antes/`, `suite-depois/`, `suite-sessao3/` | suíte de integração | 6 testes cada | 4 a 6 min |
| `diferenciais/`, `diferenciais-sessao2/`, `-sessao3a/`, `-sessao3b/` | testes diferenciais de 1 repetição | | |
| `sessao*.log`, `emendar_*.log`, `depois_sessao3a.log`, `build-sessao3a.log` | registro das sessões | | |
| `dependency-tree.txt` | `kafka-clients` resolvido em cada serviço | | |

## Limitações

- **Amostras pequenas.** A maioria das células tem n = 5 (R1: 20 e 10). Isso mostra o padrão (cada célula informa em quantas repetições a falha apareceu), mas não sustenta diferenças pequenas nem intervalos de confiança. Os cenários aleatórios (falha passageira) e a latência são os mais sensíveis.
- **Frequência natural da falha não medida.** O `docker kill` externo leva cerca de 0,5 a 0,9 s para chegar, e a janela natural é de milissegundos; por isso a bateria alarga as janelas com ganchos de atraso, iguais em todas as versões. A R8 mostrou, com uma queda determinística dentro do processo e sem janela alargada, que o defeito aparece exatamente no pedido que estava no ponto vulnerável. A bateria mede se a proteção **resiste** à falha, não **com que frequência** a falha ocorre em produção.
- **Queda dentro do processo só no pagamento.** O gancho da R8 existe no `payment-service`, em dois pontos (antes do ack e entre o commit e a publicação).
- **A métrica principal não conta a DLQ como problema** (a mensagem foi preservada). A leitura estrita conta a DLQ e os cancelados, e ambas estão nos resultados.
- **A V0 não é comparável em tudo:** a arquitetura é síncrona, os ganchos de falha vivem nos serviços Kafka, e a latência dela é o tempo de resposta, não o tempo até concluir.
- **Repetições não independentes.** Rodam no mesmo sistema, sem reiniciar entre elas, e os blocos seguem uma ordem fixa. A etapa `robustez` testou o efeito da ordem e do estado do ambiente em C1 a C4 e não encontrou mudança de padrão; os cenários de infraestrutura não foram repetidos assim.
- **Session timeout de 6 s.** A bateria usa 6 s (o padrão é 45 s) para a reentrega ser rápida. Com 45 s, a integridade não mudou em C1, C7 e C11 (`timeout45`, R3 e R5); só a recuperação cresce, até o valor do timeout. Os demais cenários não foram repetidos com 45 s.
- **Carga pequena e capacidade não medida.** 1 a 5 pedidos por segundo nos cenários com falha e até 25 no controle, sem chegar a saturar. Vale a comparação entre versões, não os valores absolutos.
- **Duas máquinas, cada etapa numa só.** A R0 confirmou o padrão do artigo numa segunda máquina, mas cada etapa rodou numa única máquina, e só em Windows com Docker Desktop sobre WSL2.
- **Latência por sondagem no artigo.** A medida do artigo tem resolução de cerca de 0,15 a 0,3 s, o que pesa nos valores baixos (V0 a V3). A rerodada mede pelo relógio do banco, com resolução de milissegundos.
- **Invariante "nenhuma reserva sem pagamento" como valor mínimo.** O estoque só guarda a reserva por pedido na V3b; nas demais versões, o invariante é calculado pelo total do produto.
- **Logs do tratamento padrão do Spring.** Nas V1 a V4, o descarte de uma mensagem depois de 10 tentativas é registrado pelo handler padrão do Spring Kafka, sem o `pedidoId` no contexto do log. O pedido foi identificado pelo cruzamento com os logs das tentativas (R4).
- **Gerador e auditoria próprios.** A carga é gerada por um script Python (não k6), e a auditoria é feita por consultas ao banco e à API, não por uma tabela de observação à parte.

## Histórico de desenvolvimento (Fases 3 a 8)

As seções abaixo foram escritas quando cada versão ainda era uma tag, à medida que cada técnica era implementada. Seus números seguem valendo como **validação do mecanismo de cada versão**; a comparação entre versões está em [Resultados do artigo](#resultados-do-artigo-bateria-única).

**Os dados das Fases 3 a 7 não são comparáveis entre versões.** Cada fase usou o protocolo que servia para validar a técnica daquele momento. Na V1 e na V2 varreu-se o tamanho da janela (0 a 800 ms) para descobrir a partir de quando a falha aparece (0 de 5 até 200 ms, 3 de 5 com 400 ms, 5 de 5 com 800 ms). Na V3 e na V4, como o `docker kill` demorou mais naquele dia (cerca de 0,95 s), usou-se uma janela única de 2000 ms. Por isso as pastas `results/v1` a `results/v4` não têm os mesmos tempos, e as V0, V5 e V6 nem aparecem nelas. A comparação padronizada, com a mesma janela (2000 ms), a mesma carga e as mesmas métricas para todas as versões, é a da bateria única (`results/bateria/`). A varredura de janela da V1 e da V2 tem outro papel: é a evidência de que a janela precisa ser ampliada, já que a duplicação só aparece quando a janela supera o tempo que o `docker kill` leva para chegar.

### Fase 3 — Resultado de controle (Versão 1: baseline sem proteção)

**Objetivo:** reproduzir, de forma controlada, a duplicação de efeito de negócio quando um consumidor cai no meio do processamento. Esse é o "resultado de controle" que justifica as proteções das próximas versões.

#### Mecanismo

O `payment-service` consome `pedidos.criados`, grava o `Pagamento` no seu schema e publica `pagamentos.processados`. O offset da mensagem só é commitado no Kafka **depois** que o listener termina (semântica *at-least-once*). Se o processo morrer entre "já gravei o pagamento" e "confirmei o offset" (a **janela vulnerável**), o Kafka não sabe que a mensagem foi tratada e a **reentrega** quando o serviço volta, e o pagamento é gravado uma segunda vez. Como a Versão 1 não tem idempotência no producer, nem deduplicação no consumer, nem outbox, nada impede isso.

O pedido ainda fecha como `CONCLUIDO`, então a falha é silenciosa: só aparece contando as linhas de `pagamento.pagamento`.

#### Cenário testado

`failure-injection/kill-payment-service.sh [espera_ms]`:

1. aquece o `payment-service` com um pedido descartável (a primeira mensagem após um restart é lenta e mascara o tempo medido);
2. cria o pedido de teste via `POST /pedidos`;
3. espera `espera_ms` e executa `docker kill payment-service` (SIGKILL, sem desligamento limpo);
4. reinicia o container e consulta periodicamente quantas linhas existem em `pagamento.pagamento` para o pedido.

A reentrega não é imediata: o consumer group só reatribui as partições depois que o *session timeout* do consumidor morto expira (cerca de 40 s com o padrão de 45 s).

Scripts de apoio:

- `failure-injection/varrer-falha.sh [repeticoes] [valores_ms...]` repete o cenário para vários tempos de espera e grava um CSV em `results/<versao>/`, com o atraso do ack e o session timeout registrados em colunas.
- `failure-injection/varrer-janela.sh [repeticoes] [atrasos_ms...]` varre o tamanho da janela vulnerável: para cada atraso, recria o `payment-service` com ele e chama o `varrer-falha.sh`.

#### Configuração do experimento

O listener do `payment-service` usa `ack-mode=manual` e permite inserir um atraso entre o processamento e o `ack`, controlado por `app.demo.atraso-ack-ms` (variável `ATRASO_ACK_MS` no `docker-compose`). O session timeout do consumer também é configurável (`SESSION_TIMEOUT_MS` e `HEARTBEAT_MS`):

| Modo | Configuração | Janela vulnerável |
|---|---|---|
| Natural | `ATRASO_ACK_MS=0` (padrão) | alguns milissegundos |
| Amplificado | `ATRASO_ACK_MS=800` | 800 ms |

```bash
ATRASO_ACK_MS=800 docker compose up -d payment-service
```

Nas varreduras de tamanho de janela o session timeout foi reduzido para 6 s, só para detectar o consumidor morto mais rápido (a reentrega passou de ~40 s para 10–14 s). Isso não altera o mecanismo: o offset não foi commitado de qualquer forma, e o resultado do modo amplificado se manteve.

#### Resultado 1: janela amplificada (800 ms)

Dados brutos: [`results/v1/varredura-atraso800ms-20261005.csv`](results/v1/varredura-atraso800ms-20261005.csv). 9 tempos de espera × 3 repetições = 27 execuções, com o session timeout padrão (45 s).

| Espera (ms) | Execuções | Com duplicação | Linhas em `pagamento.pagamento` por pedido | Status final |
|---|---|---|---|---|
| 0 | 3 | 3 | 2 | CONCLUIDO |
| 2 | 3 | 3 | 2 | CONCLUIDO |
| 5 | 3 | 3 | 2 | CONCLUIDO |
| 8 | 3 | 3 | 2 | CONCLUIDO |
| 10 | 3 | 3 | 2 | CONCLUIDO |
| 15 | 3 | 3 | 2 | CONCLUIDO |
| 20 | 3 | 3 | 2 | CONCLUIDO |
| 30 | 3 | 3 | 2 | CONCLUIDO |
| 50 | 3 | 3 | 2 | CONCLUIDO |

**27 de 27 execuções duplicaram**, sempre com exatamente 2 linhas por pedido (uma reentrega por falha).

#### Resultado 2: duplicação em função do tamanho da janela

Espera fixa em 0 ms, 5 repetições por tamanho de janela (30 execuções), session timeout de 6 s. Os resultados são contagens (k de n), não percentuais: com n = 5 uma taxa estimada seria pouco estável.

| Janela (atraso do ack) | Execuções com duplicação | Dados brutos |
|---|---|---|
| 0 ms (natural) | 0 de 5 | [csv](results/v1/varredura-atraso0ms-20261005-042530.csv) |
| 50 ms | 0 de 5 | [csv](results/v1/varredura-atraso50ms-20261005-042842.csv) |
| 100 ms | 0 de 5 | [csv](results/v1/varredura-atraso100ms-20261005-043156.csv) |
| 200 ms | 0 de 5 | [csv](results/v1/varredura-atraso200ms-20261005-043507.csv) |
| 400 ms | **3 de 5** | [csv](results/v1/varredura-atraso400ms-20261005-043822.csv) |
| 800 ms | **5 de 5** | [csv](results/v1/varredura-atraso800ms-20261005-044052.csv) |

A duplicação aparece quando a janela é grande o suficiente e cresce com ela: nenhuma ocorrência até 200 ms, ocorrência parcial em 400 ms e em todas as execuções em 800 ms.

#### O modo natural foi testado, mas não é mensurável com `docker kill` externo

A linha de 0 ms da tabela acima (0 de 5) **não** deve ser lida como "a V1 não duplica no modo natural". Ela reflete o limite do método de medição:

- O `payment-service` termina de processar a mensagem **antes** de o script receber a resposta do `POST` (nas medições, dezenas de milissegundos antes), e a janela natural entre gravar e confirmar o offset dura poucos milissegundos.
- O script só começa a contar a espera depois que o `POST` retorna, e o próprio comando `docker kill` levou cerca de 470 ms para executar numa medição.
- Portanto o `kill` chega depois do `ack`, e não há como acertar a janela natural com esse método, qualquer que seja o tempo de espera. O padrão 0% até 200 ms e 3 de 5 em 400 ms é consistente com o `kill` atingindo o processo algumas centenas de milissegundos depois do processamento.

Medir a taxa natural exigiria injetar a falha de dentro do processo (ou com controle de tempo na escala de milissegundos), o que está fora do escopo desta fase.

#### Conclusão

Na Versão 1, uma queda do consumidor entre o processamento e o commit do offset **duplica o efeito de negócio** (dois pagamentos para o mesmo pedido), sem nenhum erro visível, e a ocorrência cresce com o tamanho dessa janela. O mecanismo está demonstrado; a frequência natural não pôde ser medida e fica registrada como limitação. Esse resultado é o ponto de comparação para as próximas versões.

#### Limitações e pendências

- **A taxa natural de duplicação não foi medida** (ver a seção anterior). Os resultados provam o mecanismo e a dependência do tamanho da janela, não a frequência da falha em produção.
- **Amostra pequena:** 5 execuções por tamanho de janela (3 por espera no resultado 1). A transição entre 200 ms e 800 ms não foi detalhada.
- **O cenário de perda não foi reproduzido.** Ele exigiria derrubar o `order-service` entre gravar o pedido e publicar o evento.
- **O efeito no `stock-service` não foi medido nas rodadas de falha desta fase.** A mensagem duplicada também é publicada de novo e o estoque pode ser reservado duas vezes; esse efeito em cascata foi observado depois, no replay da Fase 5 (ver abaixo).
- **O baseline difere ligeiramente da V1 original:** o listener usa ack manual e não tem `@Transactional`, para que a gravação já esteja commitada quando o atraso começa.

### Fase 4 — Versão 2: producer idempotente

**Objetivo:** eliminar a duplicação na **escrita do broker** causada por retries do producer, e confirmar que a duplicação de **efeito de negócio** no consumer (resultado da Fase 3) continua existindo nesta versão.

#### Configuração

Nos três serviços que publicam (`order-service`, `payment-service`, `stock-service`), o `application.properties` passou de `enable.idempotence=false` (propositalmente desligado na V1) para:

```properties
spring.kafka.producer.acks=all
spring.kafka.producer.properties.enable.idempotence=true
spring.kafka.producer.properties.max.in.flight.requests.per.connection=5
```

Com isso o producer recebe um *producer id* e numera cada mensagem por partição. Se um retry reenviar uma mensagem que o broker já gravou, o broker reconhece o número de sequência repetido e descarta o duplicado. Nos logs de cada serviço, a configuração efetiva aparece como `enable.idempotence = true`, `acks = -1` (equivale a `all`) e `max.in.flight.requests.per.connection = 5`.

#### Teste: o retry não duplica no broker

`integration-tests/.../ProducerIdempotenteIntegrationTest.java` (`cd integration-tests && ./mvnw test -Dtest=ProducerIdempotenteIntegrationTest`):

1. sobe um Kafka (`apache/kafka:3.8.0`) e um Toxiproxy na mesma rede, com o endereço anunciado pelo Kafka apontando para o proxy, para que todo o tráfego do producer passe por ele;
2. envia uma mensagem de aquecimento (cria o tópico e a sessão do producer);
3. injeta no proxy um *timeout* no sentido broker → producer, que engole os acks, e envia a mensagem de teste: o request **chega** ao broker e é gravado, mas o producer não recebe a confirmação, estoura `request.timeout.ms` (2 s) e reenvia;
4. remove a falha e conta os registros do tópico pelos offsets (início e fim da partição).

| Producer | Registros no tópico (1 aquecimento + 1 teste) | Interpretação |
|---|---|---|
| `enable.idempotence=true` | **2** | o retry foi deduplicado pelo broker |
| `enable.idempotence=false` (controle) | **3** | o retry foi gravado de novo |

O teste de controle prova que a falha de rede injetada realmente provoca duplicação, ou seja, que o resultado com idempotência é significativo. O resultado foi o mesmo (2 e 3) nas 3 execuções consecutivas em que as contagens foram registradas.

#### Resultado: a duplicação de efeito no consumer continua

A mesma varredura de tamanho de janela da Fase 3 (`VERSAO=v2 failure-injection/varrer-janela.sh 5 0 50 100 200 400 800`: espera de 0 ms, 5 repetições por janela, session timeout de 6 s), agora com o producer idempotente. Dados brutos em [`results/v2/`](results/v2/).

| Janela (atraso do ack) | V1: com duplicação | V2: com duplicação |
|---|---|---|
| 0 ms (natural) | 0 de 5 | 0 de 5 |
| 50 ms | 0 de 5 | 0 de 5 |
| 100 ms | 0 de 5 | 0 de 5 |
| 200 ms | 0 de 5 | 0 de 5 |
| 400 ms | 3 de 5 | 3 de 5 |
| 800 ms | 5 de 5 | 5 de 5 |

O comportamento é o mesmo da V1, e isso é o esperado: a duplicação demonstrada na Fase 3 não vem de retry do producer, e sim de **reprocessamento no consumer** (o serviço cai depois de gravar o pagamento e antes de confirmar o offset, e o Kafka reentrega a mensagem). O producer idempotente não atua nesse caminho. As mesmas limitações da Fase 3 valem aqui, em especial a de que a taxa natural não é mensurável com `docker kill` externo.

#### Conclusão

A V2 elimina a duplicação na escrita do broker: com um ack perdido e retry, o tópico fica com um único registro, contra dois sem idempotência. A duplicação de efeito de negócio no consumer permanece, e só será tratada na Fase 5 (idempotência de consumer).

#### Limitações

- O teste de deduplicação usa um producer Kafka puro, configurado como o dos serviços (`acks=all`, `enable.idempotence=true`, `max.in.flight=5`), e não o `KafkaTemplate` do Spring dentro dos serviços. A configuração efetiva dos serviços foi conferida nos logs.
- O teste roda contra um Kafka próprio (`apache/kafka:3.8.0`) com o cliente `kafka-clients` na versão do Spring Boot do projeto.
- A falha injetada perde os acks de uma única mensagem; não cobre outros modos de falha (queda de broker, partição de rede), previstos para a Fase 9.
- Amostra de 5 execuções por tamanho de janela, como na Fase 3.

### Fase 5 — Versão 3: idempotência de consumer

**Objetivo:** impedir que a reentrega de uma mensagem repita o efeito de negócio, tratando a duplicação demonstrada na Fase 3.

#### Implementação

Cada serviço consumidor (`payment-service`, `stock-service`, `order-service`) ganhou uma tabela `eventos_processados` no seu schema, com o `eventId` como chave. Ao receber um evento, o consumer registra o `eventId` **na mesma transação local** que aplica o efeito de negócio:

- o registro usa `INSERT ... ON CONFLICT DO NOTHING` e verifica quantas linhas foram inseridas (1 = evento novo, 0 = já processado), o que é atômico mesmo com entregas concorrentes;
- o método de registro exige uma transação já aberta (`Propagation.MANDATORY`), para que ninguém o use fora dela;
- se o evento já foi processado, o consumer registra um aviso ("descartando sem reprocessar"), confirma a mensagem e **não publica nada**.

Detalhes por serviço:

- `payment-service`: o registro e a gravação do `Pagamento` ficam num `PagamentoService` transacional. O listener continua publicando o evento seguinte, aplicando o atraso de demo e confirmando o offset depois do commit.
- `stock-service`: `EstoqueService.processarReserva` valida todos os itens (somando quantidades repetidas de um mesmo produto) antes de decrementar qualquer um, e **devolve** o resultado (`RESERVADO`, `INDISPONIVEL` ou `DUPLICADO`) em vez de lançar exceção. Uma exceção desfaria também o registro do evento.
- `order-service`: o registro entra no início dos dois métodos que tratam eventos (pagamento recusado e estoque processado).

#### Resultado 1: o cenário de falha da Fase 3

Mesmo cenário (`kill-payment-service` em várias janelas) com a V3, 5 execuções, espera de 0 ms, janela de 2000 ms e session timeout de 6 s. Dados brutos: [`results/v3/varredura-atraso2000ms-20261012-022251.csv`](results/v3/varredura-atraso2000ms-20261012-022251.csv).

| Verificação | Resultado |
|---|---|
| Pagamentos duplicados | **0 de 5** |
| Pedidos reentregues ao `payment-service` (processados 2 vezes pelo consumer) | 5 de 5 |
| Avisos "já processado, descartando" | 5 |
| Reservas de estoque por pedido | exatamente 1 em cada um |
| Status final | 5 × `CONCLUIDO` |

Os avisos de descarte e as 5 reentregas mostram que o `kill` caiu na janela e que o 0 de duplicações não é um resultado vazio: a mensagem foi reentregue e o consumer a descartou.

**Por que a janela é de 2000 ms e não de 800 ms.** Uma primeira rodada com 800 ms (a janela usada nas fases anteriores) também deu 0 de 5, mas sem nenhuma reentrega: nesse dia o container só morria cerca de 950 ms depois do processamento (o `docker kill` levou ~640 ms para chegar ao processo, depois de ~300 ms até ser disparado), então o `ack` já tinha sido dado. Esse resultado foi descartado por ser vazio. Isso reforça a limitação já registrada: a latência do `docker kill` varia entre dias, e a janela precisa ser maior que ela. O sinal de que o teste foi válido é a presença de reentregas descartadas.

#### Resultado 2: replay de mensagens (offset reset)

`integration-tests/.../IdempotenciaConsumerIntegrationTest.java` (`cd integration-tests && ./mvnw test -Dtest=IdempotenciaConsumerIntegrationTest`):

1. sobe a stack inteira pelo `docker-compose` e processa um pedido (estoque de 10, pedido de 2);
2. para os três serviços e usa `kafka-consumer-groups.sh --reset-offsets --to-earliest` em cada consumer group;
3. sobe os serviços de novo, que releem todas as mensagens do início, e espera os descartes nos logs (1 no payment, 1 no stock, 2 no order);
4. confere que pagamento, estoque, status do pedido e o conteúdo das tabelas `eventos_processados` não mudaram.

O mesmo replay, feito à mão numa stack isolada da `v2-producer-idempotente` (sem deduplicação), serviu de controle:

| | Antes do replay | Depois do replay (V2) | Depois do replay (V3) |
|---|---|---|---|
| Pagamentos do pedido | 1 | **2** | 1 |
| Estoque (10 menos 2 do pedido) | 8 | **4** | 8 |
| Status do pedido | `CONCLUIDO` | `CONCLUIDO` | `CONCLUIDO` |

Na V2 o replay duplicou o pagamento e o estoque foi reservado **3 vezes** (de 10 foi a 4): a mensagem de pagamento original reentregue reservou o estoque de novo, e o segundo pagamento gerou um novo evento que reservou mais uma vez. O pedido segue `CONCLUIDO`, ou seja, a falha é silenciosa. Na V3 nada muda. O teste passou em **5 de 5 execuções consecutivas** depois da correção descrita abaixo.

#### Problema encontrado: corrida na criação dos tópicos

Ao validar o teste de replay em ambiente limpo, ele falhava de forma intermitente (2 vezes em 4 rodadas). O motivo era uma corrida de inicialização presente desde a V1: se o `payment-service` subia antes do `order-service`, ele assinava o tópico `pedidos.criados` ainda inexistente, e o broker o criava automaticamente com **1 partição** (padrão). O `order-service` aumentava depois para 3, mas o consumer só enxergava as partições novas no próximo refresh de metadata (até 5 minutos), e pedidos que caíam nas partições 1 ou 2 ficavam `PENDENTE`. O ambiente de desenvolvimento nunca mostrou o problema porque os tópicos já existiam com 3 partições. A correção foi cada serviço declarar também os tópicos que **consome**, de modo que quem subir primeiro crie o tópico já com 3 partições.

#### Conclusão

A V3 elimina a duplicação de efeito no consumer: com reentrega por falha do serviço e por replay de offsets, os eventos repetidos são reconhecidos pelo `eventId` e descartados, e pagamento, estoque e status do pedido ficam inalterados. Isso responde ao resultado de controle da Fase 3.

#### Limitações

- **A V3 troca duplicação por uma possível perda numa janela.** O registro do evento e o efeito de negócio commitam juntos, mas a publicação do evento seguinte acontece depois. Se o serviço cair **depois do commit e antes de publicar**, a reentrega será descartada pelo dedupe e o evento seguinte **nunca será publicado**, deixando o pedido preso. Nos experimentos desta fase o `kill` cai depois da publicação, então eles mostram a correção e não essa janela. A perda foi **reproduzida depois**, com o gancho de atraso de publicação (ver a bateria única). Resolvê-la foi o objetivo do outbox transacional (Fase 6, abaixo).
- A tabela `eventos_processados` cresce indefinidamente; não há política de retenção.
- O teste de falha usa uma janela amplificada (2000 ms) e 5 execuções; a taxa natural continua sem ser mensurável com `docker kill` externo (ver a Fase 3).
- O teste de replay depende dos avisos nos logs dos serviços para saber que o replay foi processado.

### Fase 6 — Versão 4: transactional outbox

**Objetivo:** fechar a janela de perda da V3, em que o serviço grava no banco, cai e nunca publica o evento seguinte.

#### Implementação

Cada serviço que publica (`order-service`, `payment-service`, `stock-service`) ganhou uma tabela `outbox_events` no seu schema. Em vez de chamar o Kafka dentro do fluxo, o serviço **grava o evento a publicar na outbox, na mesma transação** que altera o estado de negócio:

- `OutboxWriter.registrar(...)` exige uma transação aberta (`Propagation.MANDATORY`), como o dedupe da V3. O `id` da linha é o próprio `eventId` do evento.
- `OutboxPublisher` é um poller (`@Scheduled`, a cada 500 ms) que lê os pendentes mais antigos, reconstrói o evento, publica no Kafka, **espera a confirmação do broker** e só então grava `enviado_em`. Se um envio falha, o lote para ali e o próximo ciclo tenta de novo, para não publicar fora de ordem.
- A publicação é **at-least-once**: se o serviço cair depois do envio e antes de marcar `enviado_em`, o evento sai de novo. Quem absorve a repetição é o dedupe por `eventId` dos consumers (V3). As duas técnicas se complementam.

Por serviço:

- `order-service`: `criarPedido` grava o pedido e `pedidos.criados` na outbox. Isso também corrige um defeito antigo: antes, o `send` rodava dentro da transação, **antes do commit**, então um rollback deixaria sair um evento de um pedido que não existiu.
- `payment-service`: `PagamentoService.processar` grava o registro do `eventId` recebido, o `Pagamento` e o `pagamentos.processados` na mesma transação. O listener só faz o atraso de demo e o `ack`.
- `stock-service`: `EstoqueService.processarReserva` grava o dedupe, a reserva e o `estoque.processado` (reservado ou indisponível) na mesma transação.

#### Resultado 1: o teste do critério da fase

`integration-tests/.../OutboxIntegrationTest.java` (`cd integration-tests && ./mvnw test -Dtest=OutboxIntegrationTest`) reproduz a janela de perda da V3 no `payment-service`:

1. o evento do `payment-service` só é publicado 45 s depois de gravado (`ATRASO_PUBLICACAO_PAYMENT_MS`) e o `ack` da mensagem de entrada é atrasado em 30 s, de modo que o `kill` cai **depois do commit, antes do `ack` e antes da publicação**;
2. cria um pedido, espera a linha aparecer na outbox e dá `docker kill` no serviço;
3. confere o estado deixado pela queda: 1 pagamento gravado, 1 evento pendente na outbox (`enviado_em` nulo), pedido ainda `PENDENTE`;
4. reinicia o serviço e espera o pedido chegar a `CONCLUIDO`.

Ao final o teste afirma que a mensagem de entrada foi reentregue e **descartada pelo dedupe**, que há exatamente 1 pagamento, que o estoque foi reservado uma vez (10 para 8) e que o evento da outbox foi marcado como enviado. Passou em **3 de 3 execuções**. Na V3 esse mesmo estado (commit feito, evento não publicado, reentrega descartada) deixava o pedido `PENDENTE` para sempre; aqui ele conclui.

#### Resultado 2: o cenário de falha da V3, sem regressão

Mesmo cenário da Fase 5 (`kill-payment-service`, janela de 2000 ms, session timeout de 6 s, 5 execuções) com `VERSAO=v4`. Dados brutos: [`results/v4/varredura-atraso2000ms-20261012-035300.csv`](results/v4/varredura-atraso2000ms-20261012-035300.csv).

| Verificação | Resultado |
|---|---|
| Pagamentos duplicados | **0 de 5** |
| Pedidos reentregues ao `payment-service` | 5 de 5 |
| Avisos "já processado, descartando" | 5 |
| Status final | 5 × `CONCLUIDO` |
| Eventos pendentes nas 3 outboxes ao final | 0 |

#### Conclusão

Com a V3 mais a V4, as duas pontas do problema ficam cobertas: a reentrega não repete o efeito (dedupe por `eventId`) e uma queda depois do commit não perde o evento seguinte (outbox). O critério da fase se confirma para o `payment-service`: o estado "salvei no banco, mas não publiquei" sobrevive a um restart sem perda.

#### Limitações

- A janela de perda foi exercitada só no `payment-service`. `order-service` e `stock-service` usam o mesmo mecanismo (mesmas classes), e o fluxo feliz e o caso de estoque insuficiente foram validados, mas não houve `kill` na janela deles.
- O teste usa uma configuração de teste (atraso de publicação de 45 s) para tornar a janela determinística; não mede a probabilidade natural de a queda cair ali.
- O poller assume uma única instância de cada serviço. Com várias, seria preciso `SELECT ... FOR UPDATE SKIP LOCKED` para não publicarem o mesmo evento; o dedupe dos consumers absorveria a repetição, mas com desperdício.
- A publicação passa a ter latência de até o intervalo do poller (500 ms) e `outbox_events` cresce indefinidamente, sem política de limpeza. Não medi o custo de latência.

### Fase 7 — Versão 5: retry com backoff exponencial e dead-letter queue

**Objetivo:** impedir que uma mensagem que falha sempre (poison message) trave o consumo ou se perca: tentar de novo com espera crescente e, esgotadas as tentativas, isolá-la numa DLQ.

#### Implementação

Cada consumer (`payment-service`, `stock-service`, `order-service`) ganhou um `DefaultErrorHandler` do Spring Kafka (`ErroConsumoConfig`), sem biblioteca extra:

- **Retry bloqueante** com backoff exponencial e jitter: 3 retentativas depois da entrega original (4 tentativas no total), intervalo inicial de 500 ms, multiplicador 2, teto de 10 s e jitter de 200 ms. Tudo configurável por `app.retry.*`.
- **DLQ** por tópico consumido (`<tópico>.dlq`), via `DeadLetterPublishingRecoverer`: `pedidos.criados.dlq`, `pagamentos.processados.dlq` e `estoque.processado.dlq`. `stock-service` e `order-service` consomem `pagamentos.processados` e compartilham a DLQ desse tópico; o grupo de origem fica no cabeçalho `kafka_dlt-original-consumer-group`.
- `setCommitRecovered(true)`: o offset da mensagem enviada à DLQ é confirmado pelo handler, necessário porque o `payment-service` usa `ack` manual.
- **Interação com a V3:** uma exceção desfaz a transação inteira, inclusive o registro do `eventId`. Cada tentativa recomeça limpa e a mensagem que falha não deixa efeito parcial (conferido: sem pagamento, sem evento na outbox e sem `eventId` registrado).
- **Poison message simulada:** o `payment-service` lança exceção, depois do dedupe, para qualquer pedido que contenha o `produtoId` configurado em `PRODUTO_ENVENENADO` (vazio = desligado).

#### Resultado 1: a poison message é isolada

`integration-tests/.../RetryDlqIntegrationTest.java` (`cd integration-tests && ./mvnw test -Dtest=RetryDlqIntegrationTest`). Um pedido com o produto envenenado é enviado e, em seguida, 12 pedidos normais. Em **3 de 3 execuções**:

- o envenenado foi tentado 4 vezes e a DLQ `pedidos.criados.dlq` ficou com exatamente 1 mensagem;
- ele permaneceu `PENDENTE`, sem pagamento e sem evento na outbox;
- todos os pedidos normais concluíram, cada um com exatamente 1 pagamento.

`stock-service` e `order-service` foram validados injetando no Kafka mensagens que falham no processamento (um `estoque.processado` de pedido inexistente e um `pagamentos.processados` com `itens` nulo): ambos fizeram 4 tentativas e enviaram à DLQ, com o grupo de origem no cabeçalho. Essa validação foi manual, não está no teste automatizado.

#### Resultado 2: o retry bloqueante atrasa os demais pedidos

O critério do roadmap diz que o throughput dos demais pedidos não deve ser afetado. **Isso não se confirmou integralmente.** O teste mede o tempo, da criação até `CONCLUIDO`, de 12 pedidos normais numa rodada de referência (sem envenenado) e de outros 12 enviados logo depois do envenenado:

| Execução | Referência (mediana / máx.) | Com veneno na frente (mediana / máx.) |
|---|---|---|
| 1 | 1924 / 2768 ms | 4883 / 4901 ms |
| 2 | 2186 / 2304 ms | 5827 / 5927 ms |
| 3 | 2313 / 3200 ms | 4964 / 5057 ms |

Os pedidos normais atrasam cerca de 3 s, o tempo total do backoff (0,5 + 1 + 2 s, com jitter). Nenhum se perde nem fica preso. A causa é que o listener tem uma única thread para as 3 partições e o backoff dorme nessa thread, então a espera vale para o consumer inteiro e não só para a partição do envenenado. Quantos pedidos são pegos varia com o momento em que chegam ao consumer (12, 7 e 10 de 12 acima do limite de mediana de referência + 2 s); a medida estável é a latência máxima. Os valores vêm da saída do teste (linhas `[METRICA]`), sem CSV.

#### Conclusão

A V5 isola a poison message: ela é tentada com backoff, esgota as tentativas e vai para a DLQ sem deixar efeito, e o consumo dos demais pedidos continua. O custo do retry bloqueante é um atraso, limitado ao backoff total, nos pedidos que chegam durante as tentativas.

#### Limitações

- **A DLQ não é tratada.** A mensagem fica na DLQ e o pedido fica `PENDENTE` para sempre; nada o cancela nem compensa. Deixado de propósito como extensão futura (V5b), por exigir compensação (Saga) quando a falha ocorre depois do pagamento aprovado.
- **O retry bloqueante atrasa os demais pedidos** (Resultado 2). Reduções possíveis, não testadas: `concurrency` do listener igual ao número de partições (uma thread por partição), ou retry não bloqueante (`@RetryableTopic`), que elimina o atraso mas perde a ordem.
- **Mensagem ilegível não passa pelo retry.** Os consumers usam `JsonDeserializer` direto; um JSON inválido trava o consumo da partição em loop, em vez de ir para a DLQ. Seria necessário `ErrorHandlingDeserializer`. A poison message testada falha no processamento, não na leitura.
- A poison message é simulada por configuração (`PRODUTO_ENVENENADO`), só no `payment-service`; a validação no `stock-service` e no `order-service` foi manual.
- Todas as exceções são retentadas, inclusive as que nunca se resolveriam (como um pedido inexistente); não há classificação entre erros transitórios e permanentes.

### Variante V5b — cancelar o pedido cuja mensagem foi para a DLQ

**Motivo:** na V5 a mensagem que esgota as tentativas fica guardada na DLQ, mas o pedido continua `PENDENTE` para sempre. A V5b dá um estado final a esse pedido.

**Implementação:** o `order-service` ganhou um consumer da `pedidos.criados.dlq` (grupo `order-service-dlq`, só ativo com o profile `dlq-cancela`) que leva o pedido a `CANCELADO` com o motivo "Falha técnica no processamento do pagamento (mensagem isolada na DLQ)". É idempotente (usa a tabela de eventos processados) e só cancela pedidos ainda `PENDENTE`. A mensagem da DLQ foi publicada pelo `payment-service`, com o nome da classe dele no cabeçalho de tipo; por isso o consumer fixa o tipo e ignora esse cabeçalho.

**Como ler o resultado:** cancelar **não aumenta os pedidos concluídos**. Elimina os pedidos presos (sem estado final), mas um pedido cancelado por falha técnica continua sem concluir com sucesso. Por isso a bateria conta os `cancelados` à parte, a figura de detalhe os mostra como categoria própria e o mapa estrito os conta como não concluídos. O ganho da V5b é **estado final e visibilidade** (o cliente pode ser avisado). Aumentar os concluídos nas falhas passageiras exigiria **reprocessar** a mensagem da DLQ, o que ficou como trabalho futuro.

**Validação inicial (1 repetição por cenário; a medição completa, com n = 5, está em "Resultado final"):** com um pedido envenenado em 30, `perdidos` (presos) foi 0 (na V5 era 1), com 1 cancelado e 1 na DLQ; com 3 envenenados em 30, 3 cancelados; com 50% de falha passageira, 2 cancelados e 2 na DLQ; na queda entre gravar e publicar, 20 de 20 concluídos, igual à V5. No banco, os pedidos cancelados tinham o motivo correto.

**Limitações:** só trata a DLQ do pagamento (`pedidos.criados.dlq`). Uma falha no estoque depois do pagamento aprovado exigiria estornar o pagamento (compensação, ou Saga), que não foi implementada.

### Fase 8 — Versão 6: transações Kafka (read-process-write)

**Objetivo:** fazer "consumir a mensagem" e "publicar o resultado" valerem como **um ato só**, com transações Kafka (exactly-once dentro do Kafka).

#### Implementação

O profile `transacoes` (acima de `retry-dlq`) muda o `payment-service` e o `stock-service`:

- `spring.kafka.producer.transaction-id-prefix` liga o producer transacional (um prefixo por serviço);
- os consumers leem com `isolation.level=read_committed` (o `order-service` também, pois consome eventos produzidos em transação);
- o container do listener abre uma transação Kafka por mensagem, e o offset consumido é confirmado **junto** com o evento enviado (`ack-mode=record`);
- o evento de saída passa a ser enviado **dentro** dessa transação, no lugar da outbox (a chave `app.protecao.outbox` fica desligada nesses dois serviços); o `order-service` continua usando a outbox, porque não há offset consumido para atrelar;
- o `JpaTransactionManager` é declarado explicitamente como principal, para o `@Transactional` do banco continuar usando o JPA, e não o gerenciador do Kafka.

O retry e a DLQ da V5 continuam funcionando em modo transacional (conferido: 4 tentativas e 1 mensagem na DLQ).

#### Resultado

Medido pela bateria única ([Resultados do artigo](#resultados-do-artigo-bateria-única)), numa rodada preliminar de 3 repetições por cenário:

| Cenário | V4 | V5 | V6 |
|---|---|---|---|
| Queda na janela do ack (de 20 pedidos) | 0 perdidos | 0 perdidos | **3,0 perdidos** (em 3 de 3 repetições) |
| Queda entre gravar e publicar (de 20) | 0 perdidos | 0 perdidos | **2,7 perdidos** (em 3 de 3 repetições) |
| Mensagem envenenada | some | na DLQ | na DLQ |
| Falha passageira 50% | 0 | 3,7 na DLQ | 4,0 na DLQ |

**A V6 literal piora em relação à V4 e à V5 nos cenários de queda.** O motivo é que o serviço faz **duas transações separadas**: a do banco (pagamento e registro do evento recebido) commita primeiro, e a do Kafka (evento de saída e offset) commita depois. Se a queda cai entre as duas, o banco já diz "feito" e o Kafka desfaz a publicação. Na reentrega, o dedupe descarta a mensagem e o evento de saída nunca existiu, então o pedido fica `PENDENTE`. Sem o dedupe, a reentrega reprocessaria e duplicaria o pagamento (como na V2). **Banco e Kafka não commitam juntos**, e é exatamente para isso que existe a outbox.

#### Conclusão

O exactly-once do Kafka garante atomicidade **dentro do Kafka** (entre o offset e o evento produzido), o que serve a pipelines Kafka para Kafka. Quando há um banco de dados no caminho, o efeito no banco fica fora da garantia, e quem protege é a outbox. As duas técnicas se complementam. O critério do roadmap ("crash no meio do read-process-write não produz estado inconsistente entre entrada e saída") se cumpre entre o offset e o evento no Kafka, mas **não** entre o banco e o Kafka.

#### Limitações

- A V6 do roadmap **substitui** a outbox no pagamento e no estoque; por isso a variante **V6b** (abaixo) mantém a outbox e é a que de fato acumula as proteções.
- O resultado depende de o serviço gravar em banco; um pipeline sem banco não teria esse problema.

#### Variante V6b: transações Kafka somadas à outbox

O profile `transacoes-e-outbox` liga o producer transacional e a leitura `read_committed` como a V6, mas **mantém a outbox ligada**: o evento de saída continua gravado no banco, na mesma transação do efeito. Com o producer transacional, todo envio ao Kafka precisa estar dentro de uma transação; por isso o poller da outbox passou a enviar por `executeInTransaction` quando as transações estão ligadas.

**Validação inicial (1 repetição):** nas duas quedas (com 3 mensagens em voo no momento da falha) a V6b concluiu **20 de 20** pedidos, sem perda e sem duplicação, ao contrário da V6; a mensagem envenenada e a falha passageira foram para a DLQ como na V5. Nenhum erro de transação nos logs, e o poller publicou os eventos normalmente. A medição completa (n = 5) confirmou: a V6b **iguala a V5** em todos os cenários, sem perder pedidos sem registro; o exactly-once do Kafka só se paga quando não há um banco no caminho.

## Como citar e licença

Se usar este repositório, cite o trabalho e a versão usada (tag `v-revisao` para os dados da revisão, `v-final-2` para os do artigo original). A versão `v-revisao` está arquivada no Zenodo com o DOI [10.5281/zenodo.25151378](https://doi.org/10.5281/zenodo.25151378) (o DOI [10.5281/zenodo.25151377](https://doi.org/10.5281/zenodo.25151377), do selo no topo, representa todas as versões e leva sempre à mais recente):

> de Sá Lourenço, G.; Carneiro, F. R. de P. (2026). *Garantias de Entrega em Sistemas Orientados a Eventos com Broker Único: uma Avaliação Experimental Incremental sob Falhas Injetadas* (v-revisao) [software e dados]. Zenodo. https://doi.org/10.5281/zenodo.25151378

Os dados de citação (título, autores, afiliação, versão e licença) estão em [`CITATION.cff`](CITATION.cff), que o GitHub usa no botão *Cite this repository* e o Zenodo usa no registro do DOI.

A licença está no arquivo [`LICENSE`](LICENSE), na raiz do repositório.
