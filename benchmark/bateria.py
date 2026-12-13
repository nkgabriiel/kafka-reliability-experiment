#!/usr/bin/env python3
"""Bateria única de experimentos: a MESMA carga, as MESMAS falhas e as MESMAS métricas para cada versão.

Para cada (versão, cenário) os três serviços são recriados com a versão e os ganchos do cenário; depois,
para cada repetição, a bateria cria pedidos em taxa fixa, injeta a falha (se houver), espera a recuperação
e lê o resultado de FORA do sistema (banco de dados e API). Cada repetição vira uma linha do CSV.

Só usa a biblioteca padrão do Python. Exemplos:
    py benchmark/bateria.py                                  # perfil rápido, versões v1 a v5
    py benchmark/bateria.py --versoes v3 --cenarios kill_publicacao --repeticoes 1
"""
import argparse
import csv
import json
import os
import platform
import random
import re
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
URL_PEDIDOS = "http://localhost:8080/pedidos"
PRODUTO_VENENO = "99999999-9999-9999-9999-999999999999"
PRODUTO_GATILHO = "77777777-7777-7777-7777-777777777777"   # R8: o pedido com este produto derruba o pagamento
ESTOQUE_INICIAL = 1000
SERVICOS = ["order-service", "payment-service", "stock-service"]
COMPOSE = ["docker", "compose", "-f", "docker-compose.yml", "-f", "docker-compose.override.yml",
           "-f", "docker-compose.toxiproxy.yml"]
URL_TOXIPROXY = "http://localhost:8474"
TOPICOS_DLQ = ["pedidos.criados.dlq", "pagamentos.processados.dlq", "estoque.processado.dlq"]

# Ambiente igual para todos os cenários e versões (session timeout curto para a reentrega ser rápida).
AMBIENTE_BASE = {"SESSION_TIMEOUT_MS": "6000", "HEARTBEAT_MS": "1000", "LISTENER_CONCURRENCY": "3"}

# Cada cenário define os ganchos de falha (env), a carga (pedidos e pedidos/s) e uma ação de falha opcional:
#   kill    -> docker kill + start do serviço alvo        parar   -> derruba o alvo por `duracao` s e o religa
#   restart -> docker restart do serviço alvo (parada limpa + rebalanceamento)
# `espera_pos` é quanto esperar depois da ação terminar para o sistema se recuperar.
CENARIOS = {
    "kill_ack": dict(
        descricao="queda do pagamento na janela do ack (gravou, ainda não confirmou)",
        env={"ATRASO_ACK_MS": "2000"}, pedidos=20, taxa=2, espera_max=35, espera_pos=22,
        acao=dict(tipo="kill", alvo="payment-service", em=5.0)),
    "kill_publicacao": dict(
        descricao="queda do pagamento entre o commit e a publicação",
        env={"ATRASO_PUBLICACAO_PAYMENT_MS": "2000"}, pedidos=20, taxa=2, espera_max=35, espera_pos=22,
        acao=dict(tipo="kill", alvo="payment-service", em=5.0)),
    "poison": dict(
        descricao="um pedido que falha sempre (poison message) no meio de pedidos normais",
        env={"PRODUTO_ENVENENADO": PRODUTO_VENENO}, pedidos=30, taxa=5, veneno_indice=5, espera_max=25),
    "falha_transitoria": dict(
        descricao="50% das chamadas do pagamento falham de forma aleatória",
        env={"FAILURE_RATE": "50"}, pedidos=40, taxa=5, espera_max=30),
    "queda_broker": dict(
        descricao="queda do broker Kafka por 8 s",
        env={}, pedidos=30, taxa=3, espera_max=70, espera_pos=40,
        acao=dict(tipo="parar", alvo="kafka", em=4.0, duracao=8)),
    "queda_banco": dict(
        descricao="queda do PostgreSQL por 8 s",
        env={}, pedidos=30, taxa=3, espera_max=70, espera_pos=35,
        acao=dict(tipo="parar", alvo="postgres", em=4.0, duracao=8)),
    "restart_consumer": dict(
        descricao="restart do consumer de pagamento no meio da carga (rebalanceamento)",
        env={}, pedidos=30, taxa=3, espera_max=45, espera_pos=25,
        acao=dict(tipo="restart", alvo="payment-service", em=5.0)),
    "latencia_rede": dict(
        descricao="latência de 1,5 s na rede entre os serviços e o Kafka, por 12 s",
        env={"KAFKA_BOOTSTRAP": "toxiproxy:19092"}, pedidos=30, taxa=3, espera_max=60, espera_pos=25,
        acao=dict(tipo="toxico", proxy="kafka", em=3.0, duracao=12,
                  toxicos=[dict(type="latency", stream="downstream", attributes=dict(latency=1500))])),
    "particao_rede": dict(
        descricao="partição de rede entre os serviços e o Kafka por 15 s",
        env={"KAFKA_BOOTSTRAP": "toxiproxy:19092", "ATRASO_ACK_MS": "1000"}, pedidos=30, taxa=3,
        espera_max=80, espera_pos=40,
        acao=dict(tipo="toxico", proxy="kafka", em=4.0, duracao=15,
                  toxicos=[dict(type="timeout", stream="downstream", attributes=dict(timeout=0)),
                           dict(type="timeout", stream="upstream", attributes=dict(timeout=0))])),
    "particao_banco": dict(
        descricao="partição de rede entre os serviços e o PostgreSQL por 8 s",
        env={"DB_HOSTPORT": "toxiproxy:15432"}, pedidos=30, taxa=3, espera_max=70, espera_pos=35,
        acao=dict(tipo="toxico", proxy="postgres", em=4.0, duracao=8,
                  toxicos=[dict(type="timeout", stream="downstream", attributes=dict(timeout=0)),
                           dict(type="timeout", stream="upstream", attributes=dict(timeout=0))])),
}
AQUECIMENTO = 2          # pedidos descartados antes de cada repetição (custo da primeira mensagem)
VERSOES_COM_DLQ = {"v5", "v5b", "v6", "v6b"}   # só estas têm retry + DLQ (nas outras a DLQ não existe)
TENTATIVAS_ERRO = 2      # quantas vezes tentar uma repetição que falha por erro de infraestrutura
SEMENTE = 42             # o instante da falha é sorteado por (cenário, repetição), igual para todas as versões
JITTER_ACAO = 1.5        # o instante da falha varia, no máximo, este tanto (s) para mais ou para menos
USAR_SORTEIO = True      # --instante-fixo desliga o sorteio
TENTATIVAS_VALIDADE = 2  # vezes extras que uma repetição inválida (a falha não atingiu a janela) é refeita

# Como saber que a falha atingiu o ponto que o cenário quer exercitar (o artigo só aceita "0 duplicados" assim):
#   em_voo      -> pelo menos 1 mensagem estava na janela (processada e ainda sem ack/publicação) quando o serviço morreu
#   veneno      -> o pedido envenenado foi tentado mais de uma vez
#   retentativa -> pelo menos 1 pedido precisou de nova tentativa
#   acao        -> basta a ação de falha ter sido executada
VALIDADE = {"kill_ack": "em_voo", "kill_publicacao": "em_voo", "poison": "veneno", "falha_transitoria": "retentativa"}
JANELA_MS = {"kill_ack": 2000, "kill_publicacao": 2000}
EXIGE_EM_VOO = {}        # cenários em_voo que NÃO exigem mensagem na janela (ex.: janela de 0 ms, onde o esperado é errar)
ASSENTAR = 4              # segundos extras antes de ler o resultado, para efeitos tardios aparecerem

# ---- cenários principais novos
CENARIOS["queda_pedidos"] = dict(
    descricao="queda do order-service (a porta de entrada) no meio da carga",
    env={}, pedidos=20, taxa=2, espera_max=45, espera_pos=25,
    acao=dict(tipo="kill", alvo="order-service", em=5.0))

# ---- famílias de sensibilidade (perfil "sensibilidade")
# janela do ack: 0 a 800 ms; a de 2000 ms é o próprio kill_ack. Com janela pequena o esperado é a falha errar a
# janela, então a repetição não é invalidada por não haver mensagem em voo.
for _ms in (0, 200, 400, 800):
    CENARIOS[f"kill_ack_janela_{_ms}"] = dict(
        descricao=f"queda do pagamento na janela do ack, com janela de {_ms} ms",
        env={"ATRASO_ACK_MS": str(_ms)}, pedidos=20, taxa=2, espera_max=35, espera_pos=22,
        acao=dict(tipo="kill", alvo="payment-service", em=5.0))
    VALIDADE[f"kill_ack_janela_{_ms}"] = "em_voo"
    JANELA_MS[f"kill_ack_janela_{_ms}"] = _ms
    EXIGE_EM_VOO[f"kill_ack_janela_{_ms}"] = False

# taxa de falha passageira: 5%, 15% e 30% (a de 50% é o próprio falha_transitoria); mais pedidos nas taxas baixas,
# para que a falha apareça (a repetição sem nenhuma falha sorteada é inválida e refeita)
for _taxa, _n in ((5, 80), (15, 60), (30, 40)):
    CENARIOS[f"falha_transitoria_{_taxa}"] = dict(
        descricao=f"{_taxa}% das chamadas do pagamento falham de forma aleatória",
        env={"FAILURE_RATE": str(_taxa)}, pedidos=_n, taxa=5, espera_max=30)
    VALIDADE[f"falha_transitoria_{_taxa}"] = "retentativa"

# 10% de mensagens envenenadas (3 em 30)
CENARIOS["poison_10"] = dict(
    descricao="10% dos pedidos (3 de 30) são mensagens envenenadas",
    env={"PRODUTO_ENVENENADO": PRODUTO_VENENO}, pedidos=30, taxa=5, veneno_indices=[5, 15, 25], espera_max=45)
VALIDADE["poison_10"] = "veneno"

# número de retentativas do retry (a de 3 é o próprio falha_transitoria); só V5 e V6 têm o retry
for _r in (1, 5, 9):
    CENARIOS[f"retry_{_r}"] = dict(
        descricao=f"falha passageira de 50% com {_r} retentativa(s) no retry",
        env={"FAILURE_RATE": "50", "RETRY_MAX_RETENTATIVAS": str(_r)}, pedidos=40, taxa=5, espera_max=70,
        versoes=["v5", "v6"])
    VALIDADE[f"retry_{_r}"] = "retentativa"

# ---- revisão do professor (novembro de 2026)
# C0: cenário de controle, SEM falha injetada, em três níveis de carga (pedidos/s). Mede o custo de cada camada
# (mediana, p95 e vazão) sem a recuperação de falha misturada. A latência é a observada pelo cliente, por sondagem
# (a cada `sondagem` s, em paralelo), igual para todas as versões; o valor absoluto tem resolução de ~0,15 a 0,3 s.
NIVEIS_C0 = ((2, 60), (10, 150), (25, 250))         # (pedidos por segundo, pedidos na repetição)
CONTROLE = []
for _taxa, _n in NIVEIS_C0:
    CENARIOS[f"controle_{_taxa}"] = dict(
        descricao=f"controle sem falha, {_taxa} pedidos/s ({_n} pedidos)",
        env={}, pedidos=_n, taxa=_taxa, espera_max=60, sondagem=0.15)
    CONTROLE.append(f"controle_{_taxa}")

# Session timeout de 45 s (o padrão do compose; a bateria usa 6 s). Mesmos cenários C1 (kill_ack) e C7
# (restart_consumer) da matriz principal, com as esperas aumentadas: a reentrega só ocorre depois que a sessão do
# consumer que morreu expira. O heartbeat volta ao padrão do Kafka (3 s). O monólito não usa Kafka e fica de fora.
TIMEOUT_45 = {"SESSION_TIMEOUT_MS": "45000", "HEARTBEAT_MS": "3000"}
CENARIOS["kill_ack_t45"] = dict(
    descricao="queda do pagamento na janela do ack, com session timeout de 45 s",
    env=dict(ATRASO_ACK_MS="2000", **TIMEOUT_45), pedidos=20, taxa=2, espera_max=110, espera_pos=70,
    acao=dict(tipo="kill", alvo="payment-service", em=5.0))
VALIDADE["kill_ack_t45"] = "em_voo"
JANELA_MS["kill_ack_t45"] = 2000
CENARIOS["restart_consumer_t45"] = dict(
    descricao="restart do consumer de pagamento, com session timeout de 45 s",
    env=dict(TIMEOUT_45), pedidos=30, taxa=3, espera_max=90, espera_pos=45,
    acao=dict(tipo="restart", alvo="payment-service", em=5.0))
TIMEOUT45 = ["kill_ack_t45", "restart_consumer_t45"]

# ---- rerodada para a revisão da banca (dezembro de 2026)
# R4: os três casos anômalos da matriz, com observação longa (espera_max de 120 s) para que um pedido atrasado tenha
# tempo de concluir antes de ser contado como preso. Cada um vale só para a versão em que o caso apareceu.
OBS120 = []
for _base, _versao in (("kill_publicacao", "v2"), ("falha_transitoria", "v3"), ("retry_9", "v6")):
    _nome = f"{_base}_obs120"
    CENARIOS[_nome] = dict(CENARIOS[_base], espera_max=120, versoes=[_versao],
                           descricao=CENARIOS[_base]["descricao"] + ", com observação de 120 s")
    VALIDADE[_nome] = VALIDADE[_base]
    if _base in JANELA_MS:
        JANELA_MS[_nome] = JANELA_MS[_base]
    OBS120.append(_nome)

# R2: varredura do intervalo do poller da outbox (OUTBOX_INTERVALO_MS) nas versões com outbox, em C0 a 2 e 10
# pedidos/s. Em 500 ms (o padrão) entra também a V1, como referência sem outbox. A checagem de integridade é o C2
# na V4 com 50 ms: o intervalo curto não pode abrir defeito.
POLLER = []
for _ms in (50, 100, 250, 500):
    for _taxa in (2, 10):
        _nome = f"controle_{_taxa}_poller_{_ms}"
        CENARIOS[_nome] = dict(CENARIOS[f"controle_{_taxa}"], env={"OUTBOX_INTERVALO_MS": str(_ms)},
                               versoes=["v1", "v4", "v6", "v6b"] if _ms == 500 else ["v4", "v6", "v6b"],
                               descricao=CENARIOS[f"controle_{_taxa}"]["descricao"] + f", poller de {_ms} ms")
        POLLER.append(_nome)
CENARIOS["kill_publicacao_poller_50"] = dict(
    CENARIOS["kill_publicacao"], env=dict(CENARIOS["kill_publicacao"]["env"], OUTBOX_INTERVALO_MS="50"),
    versoes=["v4"], descricao=CENARIOS["kill_publicacao"]["descricao"] + ", com poller de 50 ms")
VALIDADE["kill_publicacao_poller_50"] = "em_voo"
JANELA_MS["kill_publicacao_poller_50"] = JANELA_MS["kill_publicacao"]
POLLER.append("kill_publicacao_poller_50")

# R3: C7 com SIGKILL. Mesma carga do restart_consumer (gracioso), mas o pagamento morre com docker kill, sem
# devolver as partições: a reentrega espera o session timeout (6 s, o da bateria).
CENARIOS["kill_consumer"] = dict(
    CENARIOS["restart_consumer"], acao=dict(tipo="kill", alvo="payment-service", em=5.0),
    descricao="queda do consumer de pagamento (SIGKILL) no meio da carga, sem devolver as partições")

# R5: C11 com session timeout de 6 s no consumer do order-service (o padrão do compose é 45 s). Só o order-service
# muda: o pagamento e o estoque seguem com os 6 s da bateria.
CENARIOS["queda_pedidos_order6"] = dict(
    CENARIOS["queda_pedidos"], env={"ORDER_SESSION_TIMEOUT_MS": "6000", "ORDER_HEARTBEAT_MS": "1000"},
    descricao=CENARIOS["queda_pedidos"]["descricao"] + ", com session timeout de 6 s no order-service")

# R9: C3, C4 e C12 com 9 retentativas no retry (10 tentativas, como o DefaultErrorHandler da V4). O backoff de 9
# retentativas soma até 55,5 s por mensagem envenenada, e o retry é bloqueante: a observação vai a 90 s (C3 e C4)
# e a 200 s (C12, com até três venenos na mesma partição). Nas versões com DLQ, a repetição só termina quando os
# venenos chegaram à DLQ (ou a observação acaba); sem isso, um veneno sem pedido normal atrás dele na partição
# poderia ainda estar em retry na hora da contagem.
RETRY10 = []
for _base, _espera in (("poison", 90), ("falha_transitoria", 90), ("poison_10", 200)):
    _nome = f"{_base}_r9"
    CENARIOS[_nome] = dict(CENARIOS[_base], env=dict(CENARIOS[_base]["env"], RETRY_MAX_RETENTATIVAS="9"),
                           espera_max=_espera, aguardar_dlq_veneno=True,
                           descricao=CENARIOS[_base]["descricao"] + ", com 9 retentativas no retry")
    VALIDADE[_nome] = VALIDADE[_base]
    RETRY10.append(_nome)

# R10: C1 e C2 com chegada de 1 pedido/s, abaixo da capacidade do listener com 2 s de atraso e 3 threads
# (1,5 pedido/s). A 2 pedidos/s forma-se uma fila que é interferência do instrumento.
TAXA1 = []
for _base in ("kill_ack", "kill_publicacao"):
    _nome = f"{_base}_taxa1"
    CENARIOS[_nome] = dict(CENARIOS[_base], taxa=1,
                           descricao=CENARIOS[_base]["descricao"] + ", com chegada de 1 pedido/s")
    VALIDADE[_nome] = VALIDADE[_base]
    JANELA_MS[_nome] = JANELA_MS[_base]
    TAXA1.append(_nome)

# R3 (opcional): C7 com SIGKILL e session timeout de 45 s. Se a recuperação for a ~45 s, quem manda no C7 com
# SIGKILL é o session timeout; se ficar em ~7 s, é o tempo de subida do serviço.
CENARIOS["kill_consumer_t45"] = dict(
    CENARIOS["kill_consumer"], env=dict(TIMEOUT_45), espera_max=110, espera_pos=70,
    descricao=CENARIOS["kill_consumer"]["descricao"] + ", com session timeout de 45 s")

# R8: queda dentro do processo (M3), no ponto exato e sem a janela alargada: o pedido de índice 9 leva o produto
# gatilho, e o payment-service faz halt(1) no ponto configurado (antes do ack, ou depois do commit e antes da
# publicação) ao processá-lo; a bateria espera o contêiner sair e o religa. Válida se o marcador do pedido existe.
HALT = []
for _ponto in ("antes_do_ack", "antes_da_publicacao"):
    _nome = f"halt_{_ponto}"
    CENARIOS[_nome] = dict(
        descricao=f"queda do pagamento dentro do processo, {_ponto.replace('_', ' ')}, no pedido gatilho",
        env={"CRASH_PONTO": _ponto, "CRASH_PRODUTO": PRODUTO_GATILHO}, pedidos=20, taxa=2, espera_max=35,
        espera_pos=22, gatilho_indice=9, acao=dict(tipo="halt", alvo="payment-service", em=0.0),
        versoes=["v1", "v2", "v3", "v3b", "v4", "v6", "v6b"])
    VALIDADE[_nome] = "halt"
    HALT.append(_nome)

# V0 (monólito, controle): um único serviço síncrono, sem Kafka, no schema public. Só rodam os cenários que
# fazem sentido sem broker, e a queda do "pagamento" vira a queda do próprio monólito.
URL_MONOLITO = "http://localhost:8090/pedidos"
CENARIOS_V0 = ["kill_ack", "kill_publicacao", "queda_banco", "restart_consumer", "queda_pedidos",
               "kill_ack_janela_0", "kill_ack_janela_200", "kill_ack_janela_400", "kill_ack_janela_800", *CONTROLE]
TABELAS_V0 = dict(pedido="public.pedido", pagamento="public.pagamento", estoque="public.estoque",
                  item="public.item_pedido")
TABELAS = dict(pedido="pedido.pedido", pagamento="pagamento.pagamento", estoque="estoque.estoque",
               item="pedido.item_pedido")


def tabelas(versao):
    return TABELAS_V0 if versao == "v0" else TABELAS


def url_pedidos(versao):
    return URL_MONOLITO if versao == "v0" else URL_PEDIDOS


def alvo_da_acao(versao, alvo):
    return "monolito-pedidos" if versao == "v0" and alvo in ("payment-service", "order-service") else alvo

PRINCIPAIS = ["kill_ack", "kill_publicacao", "poison", "falha_transitoria", "queda_broker", "queda_banco",
              "restart_consumer", "latencia_rede", "particao_rede", "particao_banco", "queda_pedidos"]
SENSIBILIDADE = ["kill_ack_janela_0", "kill_ack_janela_200", "kill_ack_janela_400", "kill_ack_janela_800",
                 "falha_transitoria_5", "falha_transitoria_15", "falha_transitoria_30", "poison_10",
                 "retry_1", "retry_5", "retry_9"]
VERSOES_DO_PERFIL = {
    "rapido": ["v1", "v2", "v3", "v4", "v5"],
    "completo": ["v0", "v1", "v2", "v3", "v4", "v5", "v5b", "v6", "v6b"],
    "sensibilidade": ["v0", "v1", "v2", "v3", "v4", "v5", "v5b", "v6", "v6b"],
    "controle": ["v0", "v1", "v2", "v3", "v4", "v5", "v5b", "v6", "v6b"],
    "timeout45": ["v1", "v2", "v3", "v4", "v5", "v5b", "v6", "v6b"],
}
PERFIS = {
    "rapido": dict(cenarios=["kill_ack", "kill_publicacao", "poison", "falha_transitoria"], repeticoes=3),
    "completo": dict(cenarios=PRINCIPAIS, repeticoes=5),
    "sensibilidade": dict(cenarios=SENSIBILIDADE, repeticoes=5),
    "controle": dict(cenarios=CONTROLE, repeticoes=5),
    "timeout45": dict(cenarios=TIMEOUT45, repeticoes=5),
}
SEGUNDOS_AMBIENTE_NOVO = 75   # custo estimado de derrubar e subir Kafka, Postgres e Toxiproxy do zero a cada bloco


def estimar_horas(versoes, cenarios, repeticoes, ambiente_novo=False, por_cenario=None):
    """Estimativa grosseira (calibrada com as rodadas anteriores) do tempo da bateria, em horas."""
    total = 0.0
    por_cenario = por_cenario or {}
    base = repeticoes
    for v in versoes:
        for c in cenarios:
            repeticoes = por_cenario.get(c, base)
            cfg = CENARIOS[c]
            if (v == "v0" and c not in CENARIOS_V0) or ("versoes" in cfg and v not in cfg["versoes"]):
                continue
            emissao = cfg["pedidos"] / cfg["taxa"]
            if cfg.get("acao"):
                acao = cfg["acao"]
                por_rep = max(emissao, acao["em"] + acao.get("duracao", 5) + cfg["espera_pos"])
            else:
                por_rep = emissao + 8
            total += 45 + repeticoes * (por_rep + ASSENTAR + 10)     # 45 s para recriar os serviços de cada combinação
            if ambiente_novo:
                total += SEGUNDOS_AMBIENTE_NOVO
    return total / 3600


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def executar(cmd, env=None, check=True):
    r = subprocess.run(cmd, cwd=RAIZ, env=env, capture_output=True, text=True, encoding="utf-8", errors="replace")
    if check and r.returncode != 0:
        raise RuntimeError(f"falha em {' '.join(cmd)}:\n{r.stdout}\n{r.stderr}")
    return r


def sql(consulta):
    r = executar(["docker", "exec", "postgres", "psql", "-q", "-U", "tcc", "-d", "tcc_pedidos",
                  "-At", "-F", ",", "-c", consulta])
    return [linha.split(",") for linha in r.stdout.strip().splitlines() if linha.strip()]


def lista_sql(ids):
    return ",".join(f"'{i}'" for i in ids)


# ---------------------------------------------------------------- relógio do banco (rerodada, M1)
# Os instantes de criação e de conclusão do pedido são gravados pela JVM do order-service (ou do monólito). Todos os
# contêineres rodam sobre o mesmo kernel (a VM do Docker Desktop), então o relógio da JVM e o clock_timestamp() do
# PostgreSQL são o mesmo relógio. O instante da falha é lido no PostgreSQL por uma sessão do psql aberta ANTES da
# carga, para a leitura custar poucos milissegundos e não atrasar a falha.
RELOGIO = ("clock_timestamp() do PostgreSQL, lido por uma sessão psql aberta antes da carga, imediatamente antes da "
           "ação de falha; data_criacao e data_conclusao vêm da JVM do order-service (V0: do monólito). Todos os "
           "contêineres compartilham o relógio do kernel da VM do Docker Desktop (WSL2).")


class RelogioBanco:
    """Sessão psql persistente: `agora()` devolve (epoch em segundos no relógio do banco, ida e volta em ms)."""

    def __init__(self):
        self.proc = None
        try:
            self.proc = subprocess.Popen(
                ["docker", "exec", "-i", "postgres", "psql", "-q", "-U", "tcc", "-d", "tcc_pedidos", "-At"],
                cwd=RAIZ, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
                encoding="utf-8", errors="replace", bufsize=1)
            self._consultar()                    # a primeira consulta paga o início da sessão
        except Exception:  # noqa: BLE001
            self.fechar()

    def _consultar(self):
        self.proc.stdin.write("SELECT EXTRACT(EPOCH FROM clock_timestamp());\n")
        self.proc.stdin.flush()
        return float(self.proc.stdout.readline().strip())

    def agora(self):
        if self.proc is not None:
            try:
                t0 = time.perf_counter()
                epoch = self._consultar()
                return epoch, round((time.perf_counter() - t0) * 1000, 1)
            except Exception:  # noqa: BLE001
                self.fechar()
        # reserva: uma consulta avulsa (mais lenta; a ida e volta fica registrada)
        try:
            t0 = time.perf_counter()
            epoch = float(sql("SELECT EXTRACT(EPOCH FROM clock_timestamp())")[0][0])
            return epoch, round((time.perf_counter() - t0) * 1000, 1)
        except Exception:  # noqa: BLE001
            return None, None

    def fechar(self):
        if self.proc is not None:
            try:
                self.proc.stdin.close()
                self.proc.wait(timeout=5)
            except Exception:  # noqa: BLE001
                self.proc.kill()
            self.proc = None


# ---------------------------------------------------------------- logs preservados (rerodada, M7)
PASTA_LOGS = None          # --logs: <saída>/logs/<versao>/<cenario>/rep<n>-<servico>.log


def salvar_logs(versao, nome, numero, desde):
    if PASTA_LOGS is None:
        return
    pasta = PASTA_LOGS / versao / nome
    pasta.mkdir(parents=True, exist_ok=True)
    for servico in (["monolito-pedidos"] if versao == "v0" else SERVICOS):
        r = executar(["docker", "logs", "--since", desde.isoformat(), servico], check=False)
        (pasta / f"rep{numero}-{servico}.log").write_text(r.stdout + r.stderr, encoding="utf-8")


# ---------------------------------------------------------------- infraestrutura

def toxiproxy(metodo, caminho, corpo=None):
    dados = json.dumps(corpo).encode() if corpo is not None else None
    req = urllib.request.Request(URL_TOXIPROXY + caminho, data=dados, method=metodo,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            texto = resp.read()
            return json.loads(texto) if texto else None
    except urllib.error.HTTPError as e:
        if e.code == 409:     # proxy já existe
            return None
        raise


def preparar_proxies():
    """Kafka e Postgres ficam atrás do Toxiproxy (porta de listener extra do Kafka); só são usados se o cenário pedir."""
    for _ in range(30):
        try:
            toxiproxy("GET", "/proxies")
            break
        except OSError:
            time.sleep(1)
    toxiproxy("POST", "/proxies", dict(name="kafka", listen="0.0.0.0:19092", upstream="kafka:9094", enabled=True))
    toxiproxy("POST", "/proxies", dict(name="postgres", listen="0.0.0.0:15432", upstream="postgres:5432", enabled=True))


def subir_infra():
    log("subindo kafka, postgres e toxiproxy")
    executar(COMPOSE + ["up", "-d", "--wait", "kafka", "postgres", "toxiproxy"])
    preparar_proxies()


def garantir_infra():
    """Depois de uma queda de broker ou de banco, confirma que os dois voltaram e estão saudáveis."""
    executar(COMPOSE + ["up", "-d", "--wait", "kafka", "postgres", "toxiproxy"])


def recriar_servicos(versao, cenario):
    env = os.environ.copy()
    env.update(AMBIENTE_BASE)
    env.update(CENARIOS[cenario]["env"])
    env["VERSAO"] = versao
    if versao == "v0":
        executar(["docker", "stop", *SERVICOS], check=False)
        executar(COMPOSE + ["--profile", "v0", "up", "-d", "--force-recreate", "monolito-pedidos"], env=env)
    else:
        executar(["docker", "stop", "monolito-pedidos"], check=False)
        executar(COMPOSE + ["up", "-d", "--force-recreate", *SERVICOS], env=env)
    aguardar_prontos(versao)


def aguardar_prontos(versao, limite=150):
    """Microsserviços: cada consumer precisa ter recebido as partições desde o último início.
    Monólito: a aplicação precisa ter subido."""
    servicos = ["monolito-pedidos"] if versao == "v0" else SERVICOS
    marca = "Started MonolitoPedidosApplication" if versao == "v0" else "partitions assigned"
    fim = time.monotonic() + limite
    while time.monotonic() < fim:
        prontos = 0
        for servico in servicos:
            inicio = executar(["docker", "inspect", "-f", "{{.State.StartedAt}}", servico]).stdout.strip()
            logs = executar(["docker", "logs", "--since", inicio, servico], check=False)
            if marca in (logs.stdout + logs.stderr):
                prontos += 1
        if prontos == len(servicos):
            return
        time.sleep(2)
    raise RuntimeError("serviços não ficaram prontos a tempo")


def dlq_dos_pedidos(ids):
    """Quantos dos pedidos desta repetição estão em alguma DLQ. Lê só mensagens commitadas e conta pelo id do
    pedido (contar offsets erraria com producer transacional, cujas marcas de commit também ocupam offsets)."""
    encontrados = set()
    for topico in TOPICOS_DLQ:
        r = executar(["docker", "exec", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
                      "--bootstrap-server", "localhost:9092", "--topic", topico], check=False)
        if r.returncode != 0 or not any(int(l.rsplit(":", 1)[1]) > 0 for l in r.stdout.strip().splitlines()):
            continue
        r = executar(["docker", "exec", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh",
                      "--bootstrap-server", "localhost:9092", "--topic", topico, "--from-beginning",
                      "--timeout-ms", "4000", "--isolation-level", "read_committed"], check=False)
        for pid in ids:
            if pid in r.stdout:
                encontrados.add(pid)
    return len(encontrados)


def executar_acao(acao):
    alvo = acao.get("alvo")
    if acao["tipo"] == "kill":
        executar(["docker", "kill", alvo], check=False)
        executar(["docker", "start", alvo], check=False)
    elif acao["tipo"] == "parar":
        executar(["docker", "kill", alvo], check=False)
        time.sleep(acao["duracao"])
        executar(["docker", "start", alvo], check=False)
    elif acao["tipo"] == "restart":
        executar(["docker", "restart", alvo], check=False)
    elif acao["tipo"] == "toxico":
        nomes = []
        for i, toxico in enumerate(acao["toxicos"]):
            nome = f"t{i}"
            toxiproxy("POST", f"/proxies/{acao['proxy']}/toxics", dict(toxico, name=nome))
            nomes.append(nome)
        time.sleep(acao["duracao"])
        for nome in nomes:
            toxiproxy("DELETE", f"/proxies/{acao['proxy']}/toxics/{nome}")


# ---------------------------------------------------------------- uma repetição

def criar_pedido(versao, produto):
    """Devolve (id, status devolvido pela API). O monólito já responde com o pedido concluído."""
    corpo = json.dumps({"itens": [{"produtoId": produto, "quantidade": 1, "precoUnitario": 10.00}]}).encode()
    req = urllib.request.Request(url_pedidos(versao), data=corpo, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        dados = json.loads(resp.read())
        return dados["id"], dados.get("status")


def status_do_pedido(versao, pedido_id):
    try:
        with urllib.request.urlopen(f"{url_pedidos(versao)}/{pedido_id}", timeout=5) as resp:
            return json.loads(resp.read())["status"]
    except (urllib.error.URLError, OSError, KeyError, ValueError):
        return None


def tentar_criar(versao, produto):
    try:
        return criar_pedido(versao, produto)
    except (urllib.error.URLError, OSError, KeyError, ValueError):
        return None


def aquecer(versao):
    """Pedidos descartados antes da repetição: o custo da primeira mensagem (pool de conexões, Hibernate, producer
    Kafka) não deve distorcer o tempo medido. Uma falha aqui é só registrada e não invalida a repetição."""
    if AQUECIMENTO <= 0:
        return
    tab = tabelas(versao)
    try:
        produto = str(uuid.uuid4())
        sql(f"INSERT INTO {tab['estoque']} (id, produto_id, nome_produto, quantidade_disponivel) "
            f"VALUES (gen_random_uuid(), '{produto}', 'aquecimento', {ESTOQUE_INICIAL})")
        ids = set()
        for _ in range(AQUECIMENTO):
            criado = tentar_criar(versao, produto)
            if criado:
                ids.add(criado[0])
        if versao == "v0":          # o monólito responde de forma síncrona
            return
        fim = time.monotonic() + 20
        while ids and time.monotonic() < fim:
            ids = {i for i in ids if status_do_pedido(versao, i) != "CONCLUIDO"}
            if ids:
                time.sleep(0.5)
    except Exception as e:  # noqa: BLE001
        log(f"    aquecimento falhou ({e}); seguindo sem ele")


RE_TS = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?)Z")


def instante_da_falha(nome, numero, base):
    """Instante (s) em que a falha é injetada. Sorteado por (cenário, repetição), sem a versão na semente: na mesma
    repetição, todas as versões levam a falha no mesmo ponto."""
    if not USAR_SORTEIO:
        return base
    return max(1.0, base + random.Random(f"{SEMENTE}-{nome}-{numero}").uniform(-JITTER_ACAO, JITTER_ACAO))


def finalizado_em(servico):
    """Quando o container morreu pela última vez (State.FinishedAt), medido pelo Docker: é o instante real da queda,
    já descontada a latência do docker kill."""
    texto = executar(["docker", "inspect", "-f", "{{.State.FinishedAt}}", servico]).stdout.strip()
    return datetime.fromisoformat(texto.replace("Z", "+00:00"))


def linhas_do_pagamento(desde):
    """(instante, linha) do log do payment-service desde `desde`; as linhas do Spring começam com o horário em UTC."""
    r = executar(["docker", "logs", "--since", desde.isoformat(), "payment-service"], check=False)
    linhas = []
    for linha in (r.stdout + r.stderr).splitlines():
        m = RE_TS.match(linha)
        if m:
            linhas.append((datetime.fromisoformat(m.group(1) + "+00:00"), linha))
    return linhas


def avaliar_validade(versao, nome, cfg, ctx):
    """Devolve (valida, sinal). `sinal` é a evidência de que a falha atingiu a janela (ver VALIDADE)."""
    if cfg.get("acao") and ctx["acao_fim"] is None:
        return False, ""                        # a ação de falha nem terminou
    if versao == "v0":
        return True, ""                         # o monólito não tem os logs do pagamento; vale se a ação rodou
    tipo = VALIDADE.get(nome, "acao")
    if tipo == "acao":
        return True, ""
    linhas = linhas_do_pagamento(ctx["inicio_utc"] - timedelta(seconds=2))
    if tipo == "em_voo":
        morte = ctx["t_morte"]
        if morte is None:
            return False, ""
        janela = timedelta(milliseconds=JANELA_MS[nome])
        em_voo = sum(1 for t, l in linhas if "Pagamento processado" in l and morte - janela <= t <= morte)
        return (em_voo >= 1 or not EXIGE_EM_VOO.get(nome, True)), em_voo
    if tipo == "halt":
        gatilho = ctx.get("gatilho_id")
        if not gatilho:
            return False, ""
        r = executar(["docker", "exec", "payment-service", "ls", f"/tmp/crash-{gatilho}"], check=False)
        return r.returncode == 0, int(r.returncode == 0)
    if tipo == "veneno":
        por_veneno = [sum(1 for _, l in linhas if "Processando pagamento" in l and pid in l) for pid in ctx["ids_veneno"]]
        return bool(por_veneno) and all(n >= 2 for n in por_veneno), sum(por_veneno)
    por_pedido = Counter()
    for _, l in linhas:
        if "Processando pagamento" in l:
            for pid in ctx["ids"]:
                if pid in l:
                    por_pedido[pid] += 1
                    break
    retentados = sum(1 for n in por_pedido.values() if n >= 2)
    return retentados >= 1, retentados


def repeticao_segura(versao, nome, numero):
    """Roda a repetição. Erro de infraestrutura: restaura o estado e tenta de novo; esgotadas as tentativas, devolve uma
    linha com o erro (que o gráfico ignora), para não perder as horas já rodadas. Repetição inválida (a falha não
    atingiu a janela): é refeita até TENTATIVAS_VALIDADE vezes; se continuar inválida, é registrada como tal."""
    erros = 0
    execucoes = 0
    while True:
        try:
            linha = repeticao(versao, nome, numero)
        except Exception as e:  # noqa: BLE001 - qualquer falha de infraestrutura deve ser contida aqui
            erros += 1
            erro = f"{type(e).__name__}: {e}".replace(chr(10), " ")[:200]
            log(f"    repetição {numero} falhou (tentativa {erros}/{TENTATIVAS_ERRO}): {erro}")
            if erros >= TENTATIVAS_ERRO:
                return dict(versao=versao, cenario=nome, repeticao=numero, erro=erro,
                            inicio=datetime.now().isoformat(timespec="seconds"))
            try:
                recriar_servicos(versao, nome)
            except Exception as e2:  # noqa: BLE001
                log(f"    não foi possível restaurar os serviços: {e2}")
            continue
        execucoes += 1
        linha["tentativas"] = execucoes
        if linha.get("valida", "sim") != "nao" or execucoes > TENTATIVAS_VALIDADE:
            return linha
        log(f"    repetição {numero} inválida (a falha não atingiu a janela; sinal={linha.get('sinal_falha')}); refazendo")


def carregar_feitos(caminho):
    """Repetições já concluídas sem erro em um CSV anterior (para --retomar)."""
    with open(caminho, encoding="utf-8") as f:
        return {(r["versao"], r["cenario"], int(r["repeticao"])) for r in csv.DictReader(f) if not r.get("erro")}


def repeticao(versao, nome, numero):
    cfg = CENARIOS[nome]
    tab = tabelas(versao)
    inicio_rep_utc = datetime.now(timezone.utc) - timedelta(seconds=2)     # para os logs preservados (M7)
    garantir_infra()
    aguardar_prontos(versao)
    aquecer(versao)
    produto = str(uuid.uuid4())
    sql(f"INSERT INTO {tab['estoque']} (id, produto_id, nome_produto, quantidade_disponivel) "
        f"VALUES (gen_random_uuid(), '{produto}', 'bateria', {ESTOQUE_INICIAL})")

    gatilho_indice = cfg.get("gatilho_indice")      # R8: índice do pedido que leva o produto gatilho
    gatilho_id = None
    if gatilho_indice is not None:
        sql(f"DELETE FROM {tab['estoque']} WHERE produto_id = '{PRODUTO_GATILHO}'")
        sql(f"INSERT INTO {tab['estoque']} (id, produto_id, nome_produto, quantidade_disponivel) "
            f"VALUES (gen_random_uuid(), '{PRODUTO_GATILHO}', 'gatilho', {ESTOQUE_INICIAL})")
    pedidos = {}          # id -> dict(t_post, veneno, concluido_em)
    emitidos = 0
    criacao_falhou = 0
    acao = cfg.get("acao")
    acao_inicio = acao_fim = None
    thread_acao = None
    inicio = time.monotonic()
    fim_emissao = None
    proxima_dlq = 0.0                     # R9: próxima leitura da DLQ enquanto o veneno segue em retry
    taxa, total = cfg["taxa"], cfg["pedidos"]
    veneno_indices = set(cfg.get("veneno_indices", [cfg["veneno_indice"]] if "veneno_indice" in cfg else []))
    inicio_utc = datetime.now(timezone.utc)
    instante = instante_da_falha(nome, numero, acao["em"]) if acao else None
    if acao and acao["tipo"] == "halt":
        instante = gatilho_indice / cfg["taxa"]      # R8: a espera pela queda começa quando o gatilho é enviado
    acao_inicio_abs = None
    t_morte = None
    sondagem = cfg.get("sondagem", 0.4)
    pool = ThreadPoolExecutor(max_workers=8) if "sondagem" in cfg else None     # só o controle (C0) sonda em paralelo
    relogio = RelogioBanco() if acao else None      # aberto antes da carga, para ler o instante da falha (M1)
    falha_db = falha_db_rtt = None

    def checar(pid):
        """(id, instante em que o pedido apareceu concluído ou None); o instante é tomado na própria consulta."""
        return pid, (time.monotonic() if status_do_pedido(versao, pid) == "CONCLUIDO" else None)

    def rodar_acao():
        nonlocal acao_fim, t_morte, falha_db, falha_db_rtt
        if acao["tipo"] == "halt":
            # R8: o próprio serviço cai ao processar o gatilho; espera o contêiner sair (até 20 s) e o religa
            alvo = alvo_da_acao(versao, acao["alvo"])
            try:
                subprocess.run(["docker", "wait", alvo], cwd=RAIZ, capture_output=True, timeout=20)
                falha_db, falha_db_rtt = relogio.agora()
                t_morte = finalizado_em(alvo)
            except subprocess.TimeoutExpired:
                log("    o serviço não caiu em 20 s (o gatilho não chegou ao ponto da queda)")
            executar(["docker", "start", alvo], check=False)
            acao_fim = time.monotonic() - inicio
            return
        falha_db, falha_db_rtt = relogio.agora()
        executar_acao(dict(acao, alvo=alvo_da_acao(versao, acao["alvo"])) if "alvo" in acao else acao)
        if acao["tipo"] in ("kill", "restart") and versao != "v0":
            t_morte = finalizado_em(acao["alvo"])
        acao_fim = time.monotonic() - inicio

    while True:
        agora = time.monotonic() - inicio
        while emitidos < total and agora >= emitidos / taxa:
            veneno = emitidos in veneno_indices
            t_antes = time.monotonic()
            gatilho = emitidos == gatilho_indice
            criado = tentar_criar(versao, PRODUTO_VENENO if veneno else PRODUTO_GATILHO if gatilho else produto)
            if criado is None:
                criacao_falhou += 1
            else:
                pid, status_resposta = criado
                if gatilho:
                    gatilho_id = pid
                # o monólito é síncrono: a resposta já traz o pedido concluído
                concluido = time.monotonic() if status_resposta == "CONCLUIDO" else None
                pedidos[pid] = dict(t_post=t_antes, veneno=veneno, concluido_em=concluido)
            emitidos += 1
            if emitidos == total:
                fim_emissao = agora
        if acao and acao_inicio is None and agora >= instante:
            acao_inicio = agora
            acao_inicio_abs = time.monotonic()
            thread_acao = threading.Thread(target=rodar_acao)
            thread_acao.start()

        if pool:
            for pid, quando in pool.map(checar, [pid for pid, p in pedidos.items() if p["concluido_em"] is None]):
                if quando:
                    pedidos[pid]["concluido_em"] = quando
        else:
            for pid, p in pedidos.items():
                if p["concluido_em"] is None and status_do_pedido(versao, pid) == "CONCLUIDO":
                    p["concluido_em"] = time.monotonic()

        agora = time.monotonic() - inicio
        if fim_emissao is not None:
            normais_ok = all(p["concluido_em"] for p in pedidos.values() if not p["veneno"])
            acao_ok = not acao or (acao_fim is not None and agora >= acao_fim + cfg["espera_pos"])
            if normais_ok and acao_ok and cfg.get("aguardar_dlq_veneno") and versao in VERSOES_COM_DLQ:
                # R9: com retry longo, o veneno pode seguir em retry depois que os normais concluíram; a leitura da
                # DLQ custa alguns segundos, então só é feita a cada 10 s
                venenos = [pid for pid, p in pedidos.items() if p["veneno"]]
                if time.monotonic() >= proxima_dlq:
                    proxima_dlq = time.monotonic() + 10
                    if dlq_dos_pedidos(venenos) >= len(venenos):
                        break
                normais_ok = False
            if (normais_ok and acao_ok) or agora >= fim_emissao + cfg["espera_max"]:
                break
        time.sleep(sondagem)

    if pool:
        pool.shutdown()
    if thread_acao:
        thread_acao.join()
    if relogio:
        relogio.fechar()
    time.sleep(ASSENTAR)

    ids = list(pedidos)
    lista = lista_sql(ids) if ids else "''"
    status = {i: s for i, s in sql(f"SELECT id, status FROM {tab['pedido']} WHERE id IN ({lista})")}
    pagamentos = {i: int(n) for i, n in sql(
        f"SELECT pedido_id, COUNT(*) FROM {tab['pagamento']} WHERE pedido_id IN ({lista}) GROUP BY pedido_id")}
    estoque_final = int(sql(f"SELECT quantidade_disponivel FROM {tab['estoque']} WHERE produto_id = '{produto}'")[0][0])
    # todos os pedidos concluídos que mexeram neste produto, mesmo os que o cliente não ficou sabendo (ex.: queda
    # do monólito depois do commit e antes da resposta), para não confundir resposta perdida com reserva duplicada
    concluidos_do_produto = int(sql(
        f"SELECT COUNT(DISTINCT p.id) FROM {tab['pedido']} p JOIN {tab['item']} i ON i.pedido_id = p.id "
        f"WHERE i.produto_id = '{produto}' AND p.status = 'CONCLUIDO'")[0][0])
    # invariante "nenhuma reserva de estoque sem pagamento aprovado": o estoque não guarda a reserva por pedido, então
    # compara-se o total reservado deste produto com o total de pagamentos APROVADOS dos pedidos deste produto (os
    # registros, não os pedidos distintos: uma duplicação que repete pagamento e reserva não é reserva sem pagamento).
    # Se reservou mais do que foi pago, houve reserva sem pagamento (valor mínimo garantido: uma reserva a menos em
    # outro pedido poderia mascarar uma).
    aprovados_do_produto = int(sql(
        f"SELECT COUNT(*) FROM {tab['pagamento']} pg WHERE pg.status = 'APROVADO' AND pg.pedido_id IN "
        f"(SELECT i.pedido_id FROM {tab['item']} i WHERE i.produto_id = '{produto}')")[0][0])
    reservas = ESTOQUE_INICIAL - estoque_final

    concluidos =sum(1 for i in ids if status.get(i) == "CONCLUIDO")
    perdidos = sum(1 for i in ids if status.get(i) not in ("CONCLUIDO", "CANCELADO"))
    # nos cenários da bateria não há cancelamento de negócio (estoque sobra, pagamento abaixo do limite): todo
    # CANCELADO é falha técnica tratada (V5b). Terminal, mas o pedido não concluiu com sucesso.
    cancelados = sum(1 for i in ids if status.get(i) == "CANCELADO")
    duplicados = sum(1 for i in ids if pagamentos.get(i, 0) > 1)
    pagamentos_extra = sum(max(0, n - 1) for n in pagamentos.values())
    estoque_extra = max(0, (ESTOQUE_INICIAL - estoque_final) - concluidos_do_produto)
    if gatilho_indice is not None:
        final_g = int(sql(f"SELECT quantidade_disponivel FROM {tab['estoque']} "
                          f"WHERE produto_id = '{PRODUTO_GATILHO}'")[0][0])
        estoque_extra += max(0, (ESTOQUE_INICIAL - final_g) - int(status.get(gatilho_id) == "CONCLUIDO"))
    latencias = sorted(p["concluido_em"] - p["t_post"] for p in pedidos.values() if p["concluido_em"])
    ultimo = max((p["concluido_em"] for p in pedidos.values() if p["concluido_em"]), default=None)
    # tempo de recuperação: do início da falha até o último pedido normal concluir (vazio se algum nunca concluiu)
    normais = [p["concluido_em"] for p in pedidos.values() if not p["veneno"]]
    recuperacao = ""
    if acao_inicio_abs is not None and normais and all(normais):
        recuperacao = round(max(0.0, max(normais) - acao_inicio_abs), 2)
    valida, sinal = avaliar_validade(versao, nome, cfg, dict(
        inicio_utc=inicio_utc, acao_fim=acao_fim, t_morte=t_morte, ids=ids, gatilho_id=gatilho_id,
        ids_veneno=[pid for pid, p in pedidos.items() if p["veneno"]]))

    def pct(valores, q, casas=2):
        return round(valores[min(len(valores) - 1, int(q * len(valores)))], casas) if valores else ""

    # M1: latência e recuperação pelos instantes gravados no banco (mesmo relógio), além das medidas por sondagem
    lat_db, conclusao_db = [], {}
    try:
        for pid, lat, fim in sql(
                f"SELECT id, EXTRACT(EPOCH FROM (data_conclusao - data_criacao)), EXTRACT(EPOCH FROM data_conclusao) "
                f"FROM {tab['pedido']} WHERE id IN ({lista}) AND status = 'CONCLUIDO' AND data_conclusao IS NOT NULL"):
            lat_db.append(float(lat))
            conclusao_db[pid] = float(fim)
    except RuntimeError as e:
        log(f"    latência pelo banco indisponível ({str(e).strip()[:120]})")
    lat_db.sort()
    normais_ids = [pid for pid, p in pedidos.items() if not p["veneno"]]
    recuperacao_db = ""
    if falha_db is not None and normais_ids and all(pid in conclusao_db for pid in normais_ids):
        recuperacao_db = round(max(0.0, max(conclusao_db[pid] for pid in normais_ids) - falha_db), 2)
    # R4: quais pedidos não concluíram, e em que estado ficaram (o envenenado também entra)
    nao_concluidos = "|".join(f"{i}:{status.get(i, 'AUSENTE')}" for i in ids if status.get(i) != "CONCLUIDO")
    salvar_logs(versao, nome, numero, inicio_rep_utc)

    # vazão: pedidos concluídos por segundo, do primeiro pedido enviado ao último concluído; oferta: a taxa que a
    # bateria de fato conseguiu enviar (se ficar abaixo da nominal, o próprio cliente saturou)
    posts = [p["t_post"] for p in pedidos.values()]
    vazao = round(concluidos / (ultimo - min(posts)), 2) if ultimo and posts and ultimo > min(posts) else ""
    oferta = round((len(posts) - 1) / (max(posts) - min(posts)), 2) if len(posts) > 1 and max(posts) > min(posts) else ""

    return dict(
        versao=versao, cenario=nome, repeticao=numero, pedidos=len(ids), criacao_falhou=criacao_falhou,
        concluidos=concluidos,
        perdidos=perdidos, cancelados=cancelados, duplicados=duplicados, pagamentos_extra=pagamentos_extra,
        estoque_extra=estoque_extra, dlq=dlq_dos_pedidos(ids) if versao in VERSOES_COM_DLQ else 0,
        lat_p50_s=pct(latencias, 0.5), lat_p95_s=pct(latencias, 0.95),
        lat_max_s=round(latencias[-1], 2) if latencias else "",
        tempo_total_s=round(ultimo - inicio, 2) if ultimo else "",
        vazao_pedidos_s=vazao, oferta_pedidos_s=oferta,
        reservas=reservas, pagamentos_aprovados=aprovados_do_produto,
        reserva_sem_pagamento=max(0, reservas - aprovados_do_produto),
        falha_em_s=round(instante, 2) if instante else "", recuperacao_s=recuperacao,
        sinal_falha=sinal, valida="sim" if valida else "nao",
        inicio=datetime.now().isoformat(timespec="seconds"),
        lat_db_p50_s=pct(lat_db, 0.5, 3), lat_db_p95_s=pct(lat_db, 0.95, 3),
        lat_db_max_s=round(lat_db[-1], 3) if lat_db else "", recuperacao_db_s=recuperacao_db,
        falha_db_utc=(datetime.fromtimestamp(falha_db, timezone.utc).isoformat(timespec="milliseconds")
                      if falha_db is not None else ""),
        falha_db_rtt_ms=falha_db_rtt if falha_db_rtt is not None else "",
        ids_nao_concluidos=nao_concluidos,
    )


# ---------------------------------------------------------------- orquestração

COLUNAS = ["versao", "cenario", "repeticao", "pedidos", "criacao_falhou", "concluidos", "perdidos", "cancelados", "duplicados",
           "pagamentos_extra", "estoque_extra", "dlq", "lat_p50_s", "lat_p95_s", "lat_max_s",
           "tempo_total_s", "falha_em_s", "recuperacao_s", "sinal_falha", "valida", "tentativas", "inicio", "erro",
           "vazao_pedidos_s", "oferta_pedidos_s", "reservas", "pagamentos_aprovados", "reserva_sem_pagamento",
           # rerodada (dezembro de 2026): instantes gravados no banco (M1) e pedidos que não concluíram (R4)
           "lat_db_p50_s", "lat_db_p95_s", "lat_db_max_s", "recuperacao_db_s", "falha_db_utc", "falha_db_rtt_ms",
           "ids_nao_concluidos"]


def powershell(comando):
    r = subprocess.run(["powershell", "-NoProfile", "-Command", comando], capture_output=True, text=True,
                       encoding="utf-8", errors="replace", timeout=30)
    return r.stdout.strip()


def coletar_maquina():
    """Hardware e software da máquina que rodou a bateria (para o artigo e para a reprodução). Cada item é tentado
    separadamente: o que não puder ser lido fica de fora, sem derrubar a bateria."""
    info = dict(sistema=platform.platform(), python=platform.python_version(), cpus_logicas=os.cpu_count())
    try:
        if os.name == "nt":
            info["processador"] = powershell("(Get-CimInstance Win32_Processor | Select-Object -First 1).Name")
            info["nucleos_fisicos"] = int(powershell("(Get-CimInstance Win32_Processor | Measure-Object NumberOfCores -Sum).Sum"))
            info["ram_gb"] = round(int(powershell("(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory")) / 2**30, 1)
    except Exception as e:  # noqa: BLE001
        info["erro_hardware"] = str(e)[:100]
    try:
        d = json.loads(executar(["docker", "info", "--format", "{{json .}}"]).stdout)
        info["docker"] = dict(versao=d.get("ServerVersion"), cpus=d.get("NCPU"),
                              memoria_gb=round(d.get("MemTotal", 0) / 2**30, 2), kernel=d.get("KernelVersion"),
                              so=d.get("OperatingSystem"))
    except Exception as e:  # noqa: BLE001
        info["erro_docker"] = str(e)[:100]
    return info


def main():
    global USAR_SORTEIO, SEMENTE, PASTA_LOGS
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--perfil", choices=PERFIS, default="rapido")
    ap.add_argument("--versoes", nargs="+",
                    help="v0 (monólito) a v6, mais as variantes v5b e v6b "
                         "(padrão: v1 a v5 no perfil rápido; todas nos perfis completo e sensibilidade)")
    ap.add_argument("--cenarios", nargs="+", choices=CENARIOS)
    ap.add_argument("--repeticoes", type=int)
    ap.add_argument("--saida", help="pasta de saída (padrão: results/bateria/<perfil>-<data>)")
    ap.add_argument("--sem-build", action="store_true", help="não reconstrói as imagens")
    ap.add_argument("--manter", action="store_true", help="não derruba a infraestrutura no final")
    ap.add_argument("--estimar", action="store_true", help="só imprime a duração estimada e sai")
    ap.add_argument("--instante-fixo", action="store_true",
                    help="não sorteia o instante da falha (usa sempre o ponto base do cenário)")
    ap.add_argument("--semente", type=int, default=SEMENTE, help="semente do sorteio do instante da falha")
    ap.add_argument("--retomar", action="store_true",
                    help="continua uma rodada interrompida: exige --saida apontando para a pasta existente")
    ap.add_argument("--embaralhar", action="store_true",
                    help="sorteia a ordem dos blocos (versão x cenário) em vez de seguir a ordem fixa")
    ap.add_argument("--semente-ordem", type=int, default=7, help="semente do sorteio da ordem dos blocos")
    ap.add_argument("--ambiente-novo", action="store_true",
                    help="antes de cada bloco, derruba tudo (com volumes) e sobe Kafka e Postgres do zero")
    ap.add_argument("--logs", action="store_true",
                    help="guarda os logs dos serviços de cada repetição em <saída>/logs/<versao>/<cenario>/")
    ap.add_argument("--repeticoes-cenario", nargs="+", default=[], metavar="CENARIO=N",
                    help="número de repetições próprio de um cenário (ex.: controle_2=20); os demais usam --repeticoes")
    a = ap.parse_args()
    a.versoes = a.versoes or VERSOES_DO_PERFIL[a.perfil]
    USAR_SORTEIO = not a.instante_fixo
    SEMENTE = a.semente

    perfil = PERFIS[a.perfil]
    cenarios = a.cenarios or perfil["cenarios"]
    repeticoes = a.repeticoes or perfil["repeticoes"]
    por_cenario = {}
    for item in a.repeticoes_cenario:
        c, _, n = item.partition("=")
        if c not in CENARIOS or not n.isdigit():
            ap.error(f"--repeticoes-cenario: use CENARIO=N com um cenário conhecido ({item})")
        por_cenario[c] = int(n)
    if a.estimar:
        extra = f" (por cenário: {por_cenario})" if por_cenario else ""
        print(f"{a.perfil}: {len(cenarios)} cenários x {len(a.versoes)} versões x {repeticoes} repetições{extra} "
              f"= cerca de {estimar_horas(a.versoes, cenarios, repeticoes, a.ambiente_novo, por_cenario):.1f} h")
        return
    if a.retomar and not a.saida:
        ap.error("--retomar exige --saida com a pasta da rodada interrompida")
    saida = Path(a.saida) if a.saida else RAIZ / "results" / "bateria" / f"{a.perfil}-{datetime.now():%Y%m%d-%H%M%S}"
    saida.mkdir(parents=True, exist_ok=True)
    caminho = saida / "bateria.csv"
    if caminho.exists() and not a.retomar:
        ap.error(f"{caminho} já existe e seria sobrescrito: use --retomar para continuar essa rodada "
                 "ou escolha outra pasta em --saida (dados brutos não se apagam)")
    retomando = a.retomar and caminho.exists()

    # blocos (versão x cenário) aplicáveis, na ordem fixa ou sorteada (a ordem sorteada é reproduzível pela semente)
    blocos = []
    for versao in a.versoes:
        for cenario in cenarios:
            if versao == "v0" and cenario not in CENARIOS_V0:
                log(f"=== v0 / {cenario}: não se aplica ao monólito (sem Kafka), pulando")
            elif "versoes" in CENARIOS[cenario] and versao not in CENARIOS[cenario]["versoes"]:
                log(f"=== {versao} / {cenario}: só vale para {CENARIOS[cenario]['versoes']}, pulando")
            else:
                blocos.append((versao, cenario))
    if a.embaralhar:
        random.Random(a.semente_ordem).shuffle(blocos)

    if not retomando:
        (saida / "config.json").write_text(json.dumps(dict(
            perfil=a.perfil, versoes=a.versoes, cenarios={c: CENARIOS[c] for c in cenarios},
            repeticoes=repeticoes, ambiente_base=AMBIENTE_BASE, estoque_inicial=ESTOQUE_INICIAL,
            aquecimento=AQUECIMENTO, tentativas_erro=TENTATIVAS_ERRO, tentativas_validade=TENTATIVAS_VALIDADE,
            sorteio_do_instante=USAR_SORTEIO, semente=SEMENTE, jitter_s=JITTER_ACAO,
            ordem_embaralhada=a.embaralhar, semente_ordem=a.semente_ordem if a.embaralhar else None,
            ambiente_novo_por_bloco=a.ambiente_novo, ordem_dos_blocos=[f"{v}/{c}" for v, c in blocos],
            repeticoes_por_cenario=por_cenario, logs_preservados=a.logs, relogio=RELOGIO,
            git_commit=executar(["git", "rev-parse", "HEAD"], check=False).stdout.strip(),
            maquina=coletar_maquina()), indent=2, ensure_ascii=False), encoding="utf-8")
    feitos = carregar_feitos(caminho) if retomando else set()
    if a.logs:
        PASTA_LOGS = saida / "logs"
    log(f"saída: {saida}" + (f" (retomando: {len(feitos)} repetições já concluídas)" if retomando else ""))

    if not a.sem_build:
        log("construindo imagens (uma vez; o código é o mesmo para todas as versões)")
        executar(COMPOSE + ["--profile", "v0", "build"])
    subir_infra()

    with open(caminho, "a" if retomando else "w", newline="", encoding="utf-8") as f:
        escritor = csv.DictWriter(f, fieldnames=COLUNAS, restval="")
        if not retomando:
            escritor.writeheader()
        for indice, (versao, cenario) in enumerate(blocos, 1):
            total_reps = por_cenario.get(cenario, repeticoes)
            faltam = [n for n in range(1, total_reps + 1) if (versao, cenario, n) not in feitos]
            if not faltam:
                log(f"=== [{indice}/{len(blocos)}] {versao} / {cenario}: já concluído, pulando")
                continue
            log(f"=== [{indice}/{len(blocos)}] {versao} / {cenario}: {CENARIOS[cenario]['descricao']}")
            if a.ambiente_novo:
                log("    ambiente novo: derrubando tudo (com volumes) e subindo Kafka e Postgres do zero")
                executar(COMPOSE + ["--profile", "v0", "down", "-v"], check=False)
                subir_infra()
            recriar_servicos(versao, cenario)
            for n in faltam:
                linha = repeticao_segura(versao, cenario, n)
                escritor.writerow(linha)
                f.flush()
                if linha.get("erro"):
                    log(f"    rep {n}/{total_reps}: ERRO registrado ({linha['erro']})")
                    continue
                log(f"    rep {n}/{total_reps}: concluidos={linha['concluidos']}/{linha['pedidos']} "
                    f"criacao_falhou={linha['criacao_falhou']} perdidos={linha['perdidos']} cancelados={linha['cancelados']} "
                    f"duplicados={linha['duplicados']} estoque_extra={linha['estoque_extra']} "
                    f"reserva_sem_pagamento={linha['reserva_sem_pagamento']} "
                    f"dlq={linha['dlq']} p50={linha['lat_p50_s']}s p95={linha['lat_p95_s']}s "
                    f"vazao={linha['vazao_pedidos_s']}/s valida={linha['valida']} sinal={linha['sinal_falha']} "
                    f"p50_db={linha['lat_db_p50_s']}s rec_db={linha['recuperacao_db_s']}s")
    if not a.manter:
        executar(COMPOSE + ["--profile", "v0", "down", "-v"], check=False)
    log(f"concluído: {caminho}")


if __name__ == "__main__":
    main()
