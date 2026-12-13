#!/usr/bin/env bash
# Testes diferenciais curtos (1 repetição) dos cenários novos da Sessão 2 da rerodada, antes das etapas longas.
# Cada um grava em results/rerodada/diferenciais-sessao2/<nome>/. Uso: bash benchmark/diferenciais_sessao2.sh
set -eu
cd "$(dirname "$0")/.."
D=results/rerodada/diferenciais-sessao2
B="py benchmark/bateria.py --repeticoes 1 --logs"

# R2: poller de 50, 250 e 500 ms em C0 (a V1 só entra em 500 ms) e a checagem de integridade (C2 na V4 com 50 ms)
$B --perfil completo --versoes v1 v4 v6 \
    --cenarios controle_2_poller_50 controle_10_poller_250 controle_2_poller_500 kill_publicacao_poller_50 \
    --saida $D/r2-poller
py benchmark/resumo_rerodada.py poller --pasta $D/r2-poller

# R3: C7 com SIGKILL, numa versão sem dedupe (V1) e numa com outbox (V4)
$B --sem-build --perfil completo --versoes v1 v4 --cenarios kill_consumer --saida $D/r3-kill-consumer

# R5: C11 com session timeout de 6 s no order-service, pelo cenário novo (o diferencial da Sessão 1 usou a variável)
$B --sem-build --perfil completo --versoes v4 --cenarios queda_pedidos_order6 --saida $D/r5-order6

# R9: 9 retentativas no retry; V4 como referência (sem DLQ) e V5 (retry bloqueante com DLQ)
$B --sem-build --perfil completo --versoes v4 v5 --cenarios poison_r9 falha_transitoria_r9 poison_10_r9 \
    --saida $D/r9-retry10
py benchmark/resumo_rerodada.py retry10 --pasta $D/r9-retry10
echo "diferenciais da sessão 2 concluídos"
