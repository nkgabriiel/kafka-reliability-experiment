#!/usr/bin/env bash
# Testes diferenciais curtos (1 repetição) das mudanças da Sessão 1 da rerodada, antes das etapas longas.
# Cada um grava em results/rerodada/diferenciais/<nome>/. Uso: bash benchmark/diferenciais_sessao1.sh
set -eu
cd "$(dirname "$0")/.."
D=results/rerodada/diferenciais
B="py benchmark/bateria.py --repeticoes 1 --logs"

# M1 + M7 + relógio do banco: latência e recuperação pelo banco ao lado das medidas por sondagem, no monólito (V0)
# e numa versão com outbox (V4), com e sem falha; logs preservados por repetição
$B --perfil completo --versoes v0 v4 --cenarios kill_ack controle_2 --saida $D/m1-m7-instantes-e-logs

# M2: intervalo do poller. Mesmo controle_2 na V4 com o poller em 100 ms (o padrão, 500 ms, está no teste acima)
OUTBOX_INTERVALO_MS=100 $B --sem-build --perfil completo --versoes v4 --cenarios controle_2 --saida $D/m2-poller-100ms

# M8: session timeout do order-service. queda_pedidos na V4 com o padrão (45 s) e com 6 s
$B --sem-build --perfil completo --versoes v4 --cenarios queda_pedidos --saida $D/m8-order-timeout-45000
ORDER_SESSION_TIMEOUT_MS=6000 ORDER_HEARTBEAT_MS=1000 $B --sem-build --perfil completo --versoes v4 \
    --cenarios queda_pedidos --saida $D/m8-order-timeout-6000

# M7: pedidoId nos logs do tratamento de erro padrão (V3, sem DLQ) e do retry com DLQ (V5)
$B --sem-build --perfil completo --versoes v3 v5 --cenarios falha_transitoria --saida $D/m7-logs-de-erro

# R4: os três cenários _obs120 (cada um na sua versão) e a tabela de casos
$B --sem-build --perfil completo --versoes v2 v3 v6 \
    --cenarios kill_publicacao_obs120 falha_transitoria_obs120 retry_9_obs120 --saida $D/r4-obs120
py benchmark/resumo_rerodada.py anomalias --pasta $D/r4-obs120
echo "diferenciais concluídos"
