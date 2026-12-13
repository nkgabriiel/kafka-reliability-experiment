#!/usr/bin/env bash
# Sessão 3, parte A, da rerodada (testes-rerodada.md): R10 e o C7 com SIGKILL e 45 s, em sequência, nunca em paralelo.
# Cada etapa grava em results/rerodada/<pasta>/ e o log em <pasta>/execucao.log. Se uma etapa falhar no meio,
# ela é retomada de onde parou (--retomar), até 3 vezes; ao fim de cada etapa, a tabela de entrega é gerada.
# Nada é commitado aqui: os commits são feitos à mão, ao fim de cada etapa.
# Uso (na raiz do repositório): nohup bash benchmark/sessao3a.sh > results/rerodada/sessao3a.log 2>&1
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

# As imagens são construídas uma vez, aqui, a partir do código atual dos serviços. Os diferenciais e as etapas
# usam --sem-build: o código dos serviços pode ser editado (Sessão 3, parte B) enquanto esta bateria roda.
echo "[$(date '+%F %T')] construindo as imagens"
docker compose -f docker-compose.yml -f docker-compose.override.yml -f docker-compose.toxiproxy.yml --profile v0 build \
    > results/rerodada/build-sessao3a.log 2>&1 || { echo "[$(date '+%F %T')] build falhou"; exit 1; }
echo "[$(date '+%F %T')] imagens construídas"

D=results/rerodada/diferenciais-sessao3a
mkdir -p $D
B="py benchmark/bateria.py --repeticoes 1 --logs --sem-build --perfil completo"
echo "[$(date '+%F %T')] diferenciais"
if ! { $B --versoes v1 v4 --cenarios kill_ack_taxa1 kill_publicacao_taxa1 --saida $D/r10-taxa1 &&
       $B --versoes v4 --cenarios kill_consumer_t45 --saida $D/r3-kill-consumer-t45; } >> $D/execucao.log 2>&1; then
    echo "[$(date '+%F %T')] diferenciais falharam; etapas longas não iniciadas"
    exit 1
fi
echo "[$(date '+%F %T')] diferenciais concluídos"

rodar_etapa r10-taxa1 results/rerodada/taxa1 taxa1
rodar_etapa r3-kill-consumer-t45 results/rerodada/c7-sigkill-t45 c7t45
echo "[$(date '+%F %T')] sessão 3, parte A, concluída"
