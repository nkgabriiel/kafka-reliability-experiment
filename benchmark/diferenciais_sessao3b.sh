#!/usr/bin/env bash
# Testes diferenciais curtos (1 repetição) dos mecanismos novos da Sessão 3 (M3, M4 + M6, M5), antes das etapas longas.
# Cada um grava em results/rerodada/diferenciais-sessao3b/<nome>/. Uso: bash benchmark/diferenciais_sessao3b.sh
set -eu
cd "$(dirname "$0")/.."
D=results/rerodada/diferenciais-sessao3b
B="py benchmark/bateria.py --repeticoes 1 --logs --perfil completo"

# M5: variantes fora da sequência sobem e rodam C1 e C2 (o primeiro comando reconstrói as imagens com o código novo)
$B --versoes v4sd v6sd --cenarios kill_ack kill_publicacao --saida $D/m5-fora-da-sequencia
py benchmark/resumo_rerodada.py fora --pasta $D/m5-fora-da-sequencia

# M4 + M6: V3b em C1 e C2 (a V3 prende pedidos em C2; a V3b deve concluir todos, sem duplicar)
$B --sem-build --versoes v3 v3b --cenarios kill_ack kill_publicacao --saida $D/m4-v3b
py benchmark/resumo_rerodada.py v3b --pasta $D/m4-v3b

# M3: queda dentro do processo, nos dois pontos, numa versão sem dedupe (V1), na V3 e numa com outbox (V4)
$B --sem-build --versoes v1 v3 v4 --cenarios halt_antes_do_ack halt_antes_da_publicacao --saida $D/m3-halt
py benchmark/resumo_rerodada.py halt --pasta $D/m3-halt
echo "diferenciais da sessão 3b concluídos"
