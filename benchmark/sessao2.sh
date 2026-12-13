#!/usr/bin/env bash
# Sessão 2 da rerodada (testes-rerodada.md): R2, R3, R5 e R9, em sequência, nunca em paralelo.
# Cada etapa grava em results/rerodada/<pasta>/ e o log em <pasta>/execucao.log. Se uma etapa falhar no meio,
# ela é retomada de onde parou (--retomar), até 3 vezes; ao fim de cada etapa, a tabela de entrega é gerada.
# Nada é commitado aqui: os commits são feitos à mão, ao fim de cada etapa.
# Uso (na raiz do repositório): nohup bash benchmark/sessao2.sh > results/rerodada/sessao2.log 2>&1
set -u
cd "$(dirname "$0")/.."

rodar_etapa() {
    local etapa="$1" pasta="$2" tabela="$3"
    mkdir -p "$pasta"
    local ok=0
    for tentativa in 1 2 3; do
        echo "[$(date '+%F %T')] etapa $etapa: tentativa $tentativa"
        if py benchmark/etapas.py --etapas "$etapa" --retomar --sem-graficos >> "$pasta/execucao.log" 2>&1; then
            ok=1
            break
        fi
        echo "[$(date '+%F %T')] etapa $etapa falhou na tentativa $tentativa; retomando de onde parou"
    done
    if [ "$ok" != 1 ]; then
        echo "[$(date '+%F %T')] etapa $etapa falhou 3 vezes; sessão interrompida"
        exit 1
    fi
    py benchmark/resumo_rerodada.py "$tabela" >> "$pasta/execucao.log" 2>&1
    if [ "$tabela" = calibracao ]; then
        py benchmark/grafico.py "$pasta/bateria.csv" --saida "$pasta" >> "$pasta/execucao.log" 2>&1
    fi
    echo "[$(date '+%F %T')] etapa $etapa concluída"
}

rodar_etapa r2-poller results/rerodada/poller poller
rodar_etapa r3-c7-sigkill results/rerodada/c7-sigkill c7
rodar_etapa r5-c11-timeout results/rerodada/c11-timeout c11
rodar_etapa r9-retry10 results/rerodada/retry10 retry10
echo "[$(date '+%F %T')] sessão 2 concluída"
