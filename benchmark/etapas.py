#!/usr/bin/env python3
"""Roda as etapas de verificação e as matrizes em sequência, guardando UM CSV por etapa.

Cada etapa grava numa pasta própria os dados brutos (CSV), o log da execução e, nas etapas da bateria, os gráficos e
a tabela. Assim os gráficos podem ser refeitos a qualquer momento a partir do CSV (py benchmark/grafico.py CSV
--saida PASTA), sem rodar nada de novo. Um índice com o resultado de cada etapa fica em results/etapas.csv.

Etapas:
    suite          suíte de testes de integração (6 testes)
    geral-a        teste geral A: V0, V5b, V6 e V6b nos 11 cenários principais, 1 repetição
    geral-b        teste geral B: as mesmas versões nos cenários de sensibilidade, 1 repetição
    geral-c        teste geral C: cenários de infraestrutura nas V2, V3 e V4, 1 repetição
    matriz         matriz completa: 11 cenários, 9 versões, n = 5
    sensibilidade  matriz de sensibilidade: 11 cenários, 9 versões, n = 5
    controle       C0: sem falha, 3 níveis de carga, 9 versões, n = 5          (revisão do professor)
    timeout45      C1 e C7 com session timeout de 45 s, 8 versões, n = 5       (revisão do professor)
    robustez       C1 a C4 com ordem sorteada e ambiente novo a cada bloco     (revisão do professor)
Grupos: verificacao (suite, geral-a, geral-b, geral-c), matriz (matriz, sensibilidade), revisao (controle, timeout45,
robustez) e todas (só as etapas originais).

Exemplos:
    py benchmark/etapas.py --listar                         # mostra as etapas e a duração estimada
    py benchmark/etapas.py --etapas verificacao             # a verificação inteira, em sequência
    py benchmark/etapas.py --etapas matriz --retomar        # continua uma etapa interrompida
"""
import argparse
import csv
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import resumo_testes  # noqa: E402

RAIZ = Path(__file__).resolve().parent.parent
BENCH = RAIZ / "benchmark"
INDICE = RAIZ / "results" / "etapas.csv"
COLUNAS_INDICE = ["inicio", "etapa", "resultado", "duracao_min", "linhas", "invalidas", "erros", "pasta"]
INFRA = ["queda_broker", "queda_banco", "restart_consumer", "latencia_rede", "particao_rede", "particao_banco",
         "queda_pedidos"]
NOVAS = ["--versoes", "v0", "v5b", "v6", "v6b"]

ETAPAS = {
    "suite": dict(tipo="suite", pasta="results/verificacao/suite",
                  descricao="suíte de testes de integração (6 testes)", estimativa="cerca de 7 min"),
    "geral-a": dict(tipo="bateria", pasta="results/verificacao/geral-a",
                    args=["--perfil", "completo", *NOVAS, "--repeticoes", "1"],
                    descricao="teste geral A: V0, V5b, V6 e V6b nos 11 cenários principais, 1 repetição"),
    "geral-b": dict(tipo="bateria", pasta="results/verificacao/geral-b",
                    args=["--perfil", "sensibilidade", *NOVAS, "--repeticoes", "1"],
                    descricao="teste geral B: V0, V5b, V6 e V6b nos cenários de sensibilidade, 1 repetição"),
    "geral-c": dict(tipo="bateria", pasta="results/verificacao/geral-c",
                    args=["--perfil", "completo", "--versoes", "v2", "v3", "v4", "--cenarios", *INFRA,
                          "--repeticoes", "1"],
                    descricao="teste geral C: cenários de infraestrutura nas V2, V3 e V4, 1 repetição"),
    "matriz": dict(tipo="bateria", pasta="results/bateria/matriz-completa", args=["--perfil", "completo"],
                   descricao="matriz completa: 11 cenários, 9 versões, n = 5"),
    "sensibilidade": dict(tipo="bateria", pasta="results/bateria/matriz-sensibilidade",
                          args=["--perfil", "sensibilidade"],
                          descricao="matriz de sensibilidade: 11 cenários, 9 versões, n = 5"),
    # ---- revisão do professor (novembro de 2026): cada etapa fecha uma lacuna apontada no artigo
    "controle": dict(tipo="bateria", pasta="results/bateria/controle-c0", args=["--perfil", "controle"],
                     descricao="C0: sem falha, 3 níveis de carga (2, 10 e 25 pedidos/s), 9 versões, n = 5"),
    "timeout45": dict(tipo="bateria", pasta="results/bateria/timeout-45s", args=["--perfil", "timeout45"],
                      descricao="C1 e C7 com session timeout de 45 s, 8 versões (sem o monólito), n = 5"),
    "robustez": dict(tipo="bateria", pasta="results/bateria/robustez",
                     args=["--perfil", "completo", "--cenarios", "kill_ack", "kill_publicacao", "poison",
                           "falha_transitoria", "--embaralhar", "--semente-ordem", "7", "--ambiente-novo"],
                     descricao="robustez: C1 a C4 repetidos com ordem sorteada e Kafka/Postgres novos a cada bloco"),
    # ---- rerodada para a revisão da banca (dezembro de 2026, máquina nova): saídas em results/rerodada/
    "suite-antes": dict(tipo="suite", pasta="results/rerodada/suite-antes", estimativa="cerca de 7 min",
                        descricao="suíte de integração no código da v-final-2, antes das mudanças da rerodada"),
    "suite-depois": dict(tipo="suite", pasta="results/rerodada/suite-depois", estimativa="cerca de 7 min",
                         descricao="suíte de integração depois das mudanças da rerodada (variáveis novas ausentes)"),
    "suite-sessao3": dict(tipo="suite", pasta="results/rerodada/suite-sessao3", estimativa="cerca de 7 min",
                          descricao="suíte de integração depois das mudanças da Sessão 3 (M3 a M6, desligadas)"),
    "r0-calibracao": dict(tipo="bateria", pasta="results/rerodada/calibracao",
                          args=["--perfil", "completo", "--versoes", "v1", "v3", "v4", "v6b",
                                "--cenarios", "kill_ack", "kill_publicacao", "--repeticoes", "5", "--logs"],
                          descricao="R0: calibração entre máquinas, C1 e C2 nas V1, V3, V4 e V6b, n = 5"),
    "r1-controle": dict(tipo="bateria", pasta="results/rerodada/controle-c0",
                        args=["--perfil", "controle", "--repeticoes", "10", "--repeticoes-cenario", "controle_2=20",
                              "--logs"],
                        descricao="R1: C0 sem falha, 9 versões, n = 20 (2 pedidos/s) e 10 (10 e 25 pedidos/s)"),
    "r4-anomalias": dict(tipo="bateria", pasta="results/rerodada/anomalias",
                         args=["--perfil", "completo", "--versoes", "v2", "v3", "v6", "--cenarios",
                               "kill_publicacao_obs120", "falha_transitoria_obs120", "retry_9_obs120",
                               "--repeticoes", "10", "--logs"],
                         descricao="R4: casos anômalos (V2 em C2, V3 em C4, V6 em retry_9) com 120 s, n = 10"),
    "r2-poller": dict(tipo="bateria", pasta="results/rerodada/poller",
                      args=["--perfil", "completo", "--versoes", "v1", "v4", "v6", "v6b", "--cenarios",
                            *[f"controle_{t}_poller_{ms}" for ms in (50, 100, 250, 500) for t in (2, 10)],
                            "kill_publicacao_poller_50", "--repeticoes", "10",
                            "--repeticoes-cenario", "kill_publicacao_poller_50=5", "--logs"],
                      descricao="R2: varredura do poller (50, 100, 250 e 500 ms) em C0 nas V4, V6 e V6b, n = 10"),
    "r3-c7-sigkill": dict(tipo="bateria", pasta="results/rerodada/c7-sigkill",
                          args=["--perfil", "completo", "--versoes", "v1", "v2", "v3", "v4", "v5", "v5b", "v6",
                                "v6b", "--cenarios", "restart_consumer", "kill_consumer", "--repeticoes", "5",
                                "--logs"],
                          descricao="R3: C7 gracioso e com SIGKILL, V1 a V6b, n = 5"),
    "r5-c11-timeout": dict(tipo="bateria", pasta="results/rerodada/c11-timeout",
                           args=["--perfil", "completo", "--versoes", "v1", "v3", "v4", "v5", "v6b", "--cenarios",
                                 "queda_pedidos", "queda_pedidos_order6", "--repeticoes", "5", "--logs"],
                           descricao="R5: C11 com session timeout de 45 s e de 6 s no order-service, n = 5"),
    "r9-retry10": dict(tipo="bateria", pasta="results/rerodada/retry10",
                       args=["--perfil", "completo", "--versoes", "v4", "v5", "v5b", "v6", "v6b", "--cenarios",
                             "poison_r9", "falha_transitoria_r9", "poison_10_r9", "--repeticoes", "5", "--logs"],
                       descricao="R9: C3, C4 e C12 com 9 retentativas no retry (V4 como referência), n = 5"),
    "r10-taxa1": dict(tipo="bateria", pasta="results/rerodada/taxa1",
                      args=["--perfil", "completo", "--versoes", "v1", "v3", "v4", "v6b", "--cenarios",
                            "kill_ack_taxa1", "kill_publicacao_taxa1", "--repeticoes", "5", "--logs", "--sem-build"],
                      descricao="R10: C1 e C2 com chegada de 1 pedido/s, V1, V3, V4 e V6b, n = 5"),
    "r3-kill-consumer-t45": dict(tipo="bateria", pasta="results/rerodada/c7-sigkill-t45",
                                 args=["--perfil", "completo", "--versoes", "v1", "v2", "v3", "v4", "v5", "v5b",
                                       "v6", "v6b", "--cenarios", "kill_consumer_t45", "--repeticoes", "5", "--logs",
                                       "--sem-build"],
                                 descricao="R3 (opcional): C7 com SIGKILL e session timeout de 45 s, V1 a V6b, n = 5"),
    "r6-fora-da-sequencia": dict(tipo="bateria", pasta="results/rerodada/fora-da-sequencia",
                                 args=["--perfil", "completo", "--versoes", "v2", "v4sd", "v6sd", "--cenarios",
                                       "kill_ack", "kill_publicacao", "--repeticoes", "5", "--logs"],
                                 descricao="R6: variantes fora da sequência (v4sd, v6sd) e V2 em C1 e C2, n = 5"),
    "r7-v3b": dict(tipo="bateria", pasta="results/rerodada/v3b",
                   args=["--perfil", "completo", "--versoes", "v3", "v3b", "--cenarios", "kill_ack", "kill_publicacao",
                         "--repeticoes", "5", "--logs", "--sem-build"],
                   descricao="R7: V3b (dedupe que reemite) e V3 em C1 e C2, n = 5"),
    "r8-halt": dict(tipo="bateria", pasta="results/rerodada/halt",
                    args=["--perfil", "completo", "--versoes", "v1", "v2", "v3", "v3b", "v4", "v6", "v6b",
                          "--cenarios", "halt_antes_do_ack", "halt_antes_da_publicacao", "--repeticoes", "5", "--logs",
                          "--sem-build"],
                    descricao="R8: queda dentro do processo (halt), antes do ack e antes da publicação, n = 5"),
}
GRUPOS = {"verificacao": ["suite", "geral-a", "geral-b", "geral-c"], "matriz": ["matriz", "sensibilidade"],
          "todas": ["suite", "geral-a", "geral-b", "geral-c", "matriz", "sensibilidade"],
          "revisao": ["controle", "timeout45", "robustez"],
          "sessao1": ["r0-calibracao", "r1-controle", "r4-anomalias"],
          "sessao2": ["r2-poller", "r3-c7-sigkill", "r5-c11-timeout", "r9-retry10"],
          "sessao3a": ["r10-taxa1", "r3-kill-consumer-t45"],
          "sessao3b": ["r6-fora-da-sequencia", "r7-v3b", "r8-halt"]}


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def expandir(nomes):
    """Troca grupos pelas etapas, sem repetir, mantendo a ordem."""
    saida = []
    for nome in nomes:
        for etapa in GRUPOS.get(nome, [nome]):
            if etapa not in ETAPAS:
                sys.exit(f"etapa desconhecida: {etapa} (use --listar)")
            if etapa not in saida:
                saida.append(etapa)
    return saida


def estimativa(etapa):
    cfg = ETAPAS[etapa]
    if cfg["tipo"] == "suite":
        return cfg["estimativa"]
    r = subprocess.run([sys.executable, str(BENCH / "bateria.py"), *cfg["args"], "--estimar"], capture_output=True,
                       text=True, encoding="utf-8", errors="replace")
    return r.stdout.strip().split("= ", 1)[-1] or "?"


def rodar(cmd, cwd, arquivo_log):
    """Roda o comando mostrando a saída na tela e guardando-a no log da etapa. Devolve o código de saída."""
    env = dict(os.environ, PYTHONIOENCODING="utf-8")
    with open(arquivo_log, "a", encoding="utf-8") as f:
        p = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                             encoding="utf-8", errors="replace")
        for linha in p.stdout:
            print(linha, end="", flush=True)
            f.write(linha)
        return p.wait()


def contar(csv_bateria):
    """(linhas, repetições inválidas, repetições com erro) de um CSV da bateria."""
    if not csv_bateria.exists():
        return 0, 0, 0
    with open(csv_bateria, encoding="utf-8") as f:
        linhas = list(csv.DictReader(f))
    return len(linhas), sum(1 for r in linhas if r.get("valida") == "nao"), sum(1 for r in linhas if r.get("erro"))


def registrar(etapa, resultado, inicio, pasta, linhas=0, invalidas=0, erros=0):
    INDICE.parent.mkdir(parents=True, exist_ok=True)
    novo = not INDICE.exists()
    with open(INDICE, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLUNAS_INDICE)
        if novo:
            w.writeheader()
        w.writerow(dict(inicio=inicio.isoformat(timespec="seconds"), etapa=etapa, resultado=resultado,
                        duracao_min=round((datetime.now() - inicio).total_seconds() / 60, 1), linhas=linhas,
                        invalidas=invalidas, erros=erros, pasta=str(pasta.relative_to(RAIZ))))


def etapa_suite(pasta):
    mvn = RAIZ / "integration-tests" / ("mvnw.cmd" if os.name == "nt" else "mvnw")
    codigo = rodar([str(mvn), "test"], RAIZ / "integration-tests", pasta / "etapa.log")
    relatorios = RAIZ / "integration-tests" / "target" / "surefire-reports"
    linhas = resumo_testes.resumir(relatorios)
    if linhas:
        resumo_testes.gravar(linhas, pasta / "integracao.csv")
        copia = pasta / "relatorios"
        copia.mkdir(exist_ok=True)
        for xml in relatorios.glob("TEST-*.xml"):
            shutil.copy2(xml, copia / xml.name)
    passaram = sum(1 for l in linhas if l["resultado"] == "passou")
    log(f"suíte: {passaram} de {len(linhas)} testes passaram")
    return codigo == 0 and bool(linhas) and passaram == len(linhas), len(linhas), 0, len(linhas) - passaram


def etapa_bateria(nome, cfg, pasta, retomar, construida, graficos):
    cmd = [sys.executable, str(BENCH / "bateria.py"), *cfg["args"], "--saida", str(pasta)]
    if retomar and (pasta / "bateria.csv").exists():
        cmd.append("--retomar")
    if construida:
        cmd.append("--sem-build")
    codigo = rodar(cmd, RAIZ, pasta / "etapa.log")
    linhas, invalidas, erros = contar(pasta / "bateria.csv")
    if linhas and graficos:
        r = subprocess.run([sys.executable, str(BENCH / "grafico.py"), str(pasta / "bateria.csv"), "--saida",
                            str(pasta)], capture_output=True, text=True, encoding="utf-8", errors="replace")
        log("gráficos e tabela gerados" if r.returncode == 0 else f"gráficos não gerados: {r.stderr.strip()[-200:]}")
    return codigo == 0 and linhas > 0, linhas, invalidas, erros


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--etapas", nargs="+", default=["verificacao"], help="etapas ou grupos (padrão: verificacao)")
    ap.add_argument("--listar", action="store_true", help="mostra as etapas e a duração estimada, e sai")
    ap.add_argument("--retomar", action="store_true", help="continua as etapas da bateria que foram interrompidas")
    ap.add_argument("--continuar-se-falhar", action="store_true", help="segue para a próxima etapa mesmo se uma falhar")
    ap.add_argument("--sem-graficos", action="store_true", help="não gera gráficos e tabela ao fim de cada etapa")
    a = ap.parse_args()
    etapas = expandir(a.etapas)

    if a.listar:
        for e in etapas:
            print(f"{e:14} {estimativa(e):>22}   {ETAPAS[e]['descricao']}   -> {ETAPAS[e]['pasta']}")
        return
    if subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
        sys.exit("O Docker não está rodando. Abra o Docker Desktop e tente de novo.")

    construida = False
    resumo = []
    for e in etapas:
        cfg = ETAPAS[e]
        pasta = RAIZ / cfg["pasta"]
        if cfg["tipo"] == "bateria" and (pasta / "bateria.csv").exists() and not a.retomar:
            sys.exit(f"{cfg['pasta']}/bateria.csv já existe. Use --retomar para continuar essa etapa, ou mova a pasta.")
        pasta.mkdir(parents=True, exist_ok=True)
        log(f"=== etapa {e}: {cfg['descricao']}")
        inicio = datetime.now()
        if cfg["tipo"] == "suite":
            ok, linhas, invalidas, erros = etapa_suite(pasta)
        else:
            ok, linhas, invalidas, erros = etapa_bateria(e, cfg, pasta, a.retomar, construida, not a.sem_graficos)
            construida = True
        registrar(e, "ok" if ok else "falhou", inicio, pasta, linhas, invalidas, erros)
        resumo.append((e, ok, linhas, invalidas, erros))
        log(f"=== etapa {e}: {'OK' if ok else 'FALHOU'} ({linhas} linhas, {invalidas} inválidas, {erros} com erro)")
        if not ok and not a.continuar_se_falhar:
            log("interrompido: corrija e rode de novo (com --retomar, se for uma etapa da bateria)")
            break
    print("\nResumo das etapas:")
    for e, ok, linhas, invalidas, erros in resumo:
        print(f"  {'OK    ' if ok else 'FALHOU'} {e:14} linhas={linhas} inválidas={invalidas} erros={erros}")
    print(f"Índice: {INDICE}")
    sys.exit(0 if all(ok for _, ok, *_ in resumo) else 1)


if __name__ == "__main__":
    main()
