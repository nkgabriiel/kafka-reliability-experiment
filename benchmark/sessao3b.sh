#!/usr/bin/env bash
# Sessão 3, parte B, da rerodada (testes-rerodada.md): R6, R7 e R8, em sequência, nunca em paralelo.
# Cada etapa grava em results/rerodada/<pasta>/ e o log em <pasta>/execucao.log. Se uma etapa falhar no meio,
# ela é retomada de onde parou (--retomar), até 3 vezes; ao fim de cada etapa, a tabela de entrega é gerada.
# Nada é commitado aqui: os commits são feitos à mão, ao fim de cada etapa.
# Uso (na raiz do repositório): nohup bash benchmark/sessao3b.sh > results/rerodada/sessao3b.log 2>&1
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

rodar_etapa r6-fora-da-sequencia results/rerodada/fora-da-sequencia fora
rodar_etapa r7-v3b results/rerodada/v3b v3b
# M3 corrigido (o envio é esvaziado antes da queda no ponto antes_do_ack): diferencial de novo antes da R8, com as
# imagens que a R6 construiu
D=results/rerodada/diferenciais-sessao3b
echo "[$(date '+%F %T')] diferencial do M3 corrigido"
if ! { py benchmark/bateria.py --repeticoes 1 --logs --sem-build --perfil completo --versoes v1 v3 v4 \
        --cenarios halt_antes_do_ack halt_antes_da_publicacao --saida $D/m3-halt-flush &&
       py benchmark/resumo_rerodada.py halt --pasta $D/m3-halt-flush; } >> $D/execucao.log 2>&1; then
    echo "[$(date '+%F %T')] diferencial do M3 corrigido falhou; R8 não iniciada"
    exit 1
fi
rodar_etapa r8-halt results/rerodada/halt halt
echo "[$(date '+%F %T')] sessão 3, parte B, concluída"
