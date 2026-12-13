#!/usr/bin/env python3
"""Tabelas de entrega da rerodada (revisão da banca, dezembro de 2026). Só usa a biblioteca padrão.

    py benchmark/resumo_rerodada.py calibracao   # R0: máquina antiga x nova, C1 e C2, V1, V3, V4 e V6b
    py benchmark/resumo_rerodada.py controle     # R1: C0 sem falha, latência pelo banco e por sondagem, dispersão
    py benchmark/resumo_rerodada.py anomalias    # R4: cada pedido que não concluiu, com os trechos de log
    py benchmark/resumo_rerodada.py poller       # R2: p50 pelo banco por intervalo do poller, contra o modelo
    py benchmark/resumo_rerodada.py c7           # R3: C7 gracioso x SIGKILL, defeitos e recuperação
    py benchmark/resumo_rerodada.py c11          # R5: C11 com 45 s x 6 s no order-service, recuperação e latência
    py benchmark/resumo_rerodada.py retry10      # R9: C3, C4 e C12 com 10 tentativas, defeitos e DLQ
    py benchmark/resumo_rerodada.py taxa1        # R10: C1 e C2 a 1 pedido/s, ao lado da R0 (2 pedidos/s)
    py benchmark/resumo_rerodada.py c7t45        # R3 opcional: C7 com SIGKILL e 45 s, ao lado do de 6 s
    py benchmark/resumo_rerodada.py fora         # R6: v4sd e v6sd (sem dedupe) em C1 e C2, V2 como referência
    py benchmark/resumo_rerodada.py v3b          # R7: V3b (dedupe que reemite) em C1 e C2, V3 como referência
    py benchmark/resumo_rerodada.py halt         # R8: queda dentro do processo, pedidos afetados por repetição

Cada tabela vai para a pasta da etapa (results/rerodada/<etapa>/), em .md e .csv.
"""
import argparse
import csv
import statistics
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
REROD = RAIZ / "results" / "rerodada"
VERSOES = ["v0", "v1", "v2", "v3", "v3b", "v4", "v4sd", "v5", "v5b", "v6", "v6sd", "v6b"]
SERVICOS = ["order-service", "payment-service", "stock-service"]


def carregar(caminho):
    with open(caminho, encoding="utf-8") as f:
        return [r for r in csv.DictReader(f) if not r.get("erro")]


def validas(linhas):
    return [r for r in linhas if r.get("valida") != "nao"]


def num(v):
    return float(v) if v not in ("", None) else None


def gravar(linhas, cab, destino, titulo, notas=()):
    with open(destino.with_suffix(".csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cab)
        w.writeheader()
        w.writerows(linhas)
    md = [f"# {titulo}", ""] + [f"- {n}" for n in notas] + ([""] if notas else [])
    md += ["| " + " | ".join(cab) + " |", "|" + "---|" * len(cab)]
    md += ["| " + " | ".join(str(l.get(c, "")) for c in cab) + " |" for l in linhas]
    destino.with_suffix(".md").write_text("\n".join(md) + "\n", encoding="utf-8")
    print(f"gravado: {destino.with_suffix('.md')}")


def problema_pct(r):
    """Duplicados ou perdidos sem rastro (fora da DLQ), em % dos pedidos (a mesma métrica do mapa de calor)."""
    return 100.0 * (float(r["duplicados"]) + max(0.0, float(r["perdidos"]) - float(r["dlq"]))) / float(r["pedidos"])


# ---------------------------------------------------------------- R0
def calibracao(pasta=None):
    pasta = pasta or REROD / "calibracao"
    antigo = validas(carregar(RAIZ / "results" / "bateria" / "matriz-completa" / "bateria.csv"))
    novo = validas(carregar(pasta / "bateria.csv"))
    linhas = []
    for cen in ("kill_ack", "kill_publicacao"):
        for v in ("v1", "v3", "v4", "v6b"):
            a = [r for r in antigo if r["cenario"] == cen and r["versao"] == v]
            n = [r for r in novo if r["cenario"] == cen and r["versao"] == v]
            if not n:
                continue
            pa, pn = [problema_pct(r) for r in a], [problema_pct(r) for r in n]
            ka, kn = sum(1 for x in pa if x > 0), sum(1 for x in pn if x > 0)
            linhas.append(dict(
                cenario=cen, versao=v,
                antiga_pct=f"{statistics.mean(pa):.1f}", antiga_reps=f"{ka}/{len(pa)}",
                antiga_dup=f"{statistics.mean(float(r['duplicados']) for r in a):.1f}",
                antiga_perd=f"{statistics.mean(float(r['perdidos']) for r in a):.1f}",
                nova_pct=f"{statistics.mean(pn):.1f}", nova_reps=f"{kn}/{len(pn)}",
                nova_dup=f"{statistics.mean(float(r['duplicados']) for r in n):.1f}",
                nova_perd=f"{statistics.mean(float(r['perdidos']) for r in n):.1f}",
                concorda="sim" if (ka > 0) == (kn > 0) else "NÃO"))
    cab = ["cenario", "versao", "antiga_pct", "antiga_reps", "antiga_dup", "antiga_perd",
           "nova_pct", "nova_reps", "nova_dup", "nova_perd", "concorda"]
    gravar(linhas, cab, pasta / "tabela_calibracao",
           "R0: calibração entre máquinas (integridade)",
           ["antiga: results/bateria/matriz-completa (i7-8700K); nova: results/rerodada/calibracao (ver config.json)",
            "pct: % média de pedidos com problema (duplicados + perdidos sem rastro); reps: repetições com defeito",
            "concorda: as duas máquinas têm (ou não têm) defeito na mesma célula"])


# ---------------------------------------------------------------- R1
def disp(valores, casas=3):
    """mediana, mín.–máx. e IQR (Q1–Q3) entre repetições."""
    v = sorted(x for x in valores if x is not None)
    if not v:
        return dict(med="", faixa="", iqr="")
    q = statistics.quantiles(v, n=4, method="inclusive") if len(v) > 1 else [v[0], v[0], v[0]]
    f = f"{{:.{casas}f}}"
    return dict(med=f.format(statistics.median(v)), faixa=f"{f.format(v[0])}–{f.format(v[-1])}",
                iqr=f"{f.format(q[0])}–{f.format(q[2])}")


def controle(pasta=None):
    pasta = pasta or REROD / "controle-c0"
    linhas_csv = validas(carregar(pasta / "bateria.csv"))
    saida = []
    for cen, rot in (("controle_2", 2), ("controle_10", 10), ("controle_25", 25)):
        for v in VERSOES:
            rs = [r for r in linhas_csv if r["cenario"] == cen and r["versao"] == v]
            if not rs:
                continue
            linha = dict(nivel_pedidos_s=rot, versao=v, reps=len(rs))
            for col, nome in (("lat_db_p50_s", "p50_db"), ("lat_db_p95_s", "p95_db"),
                              ("lat_p50_s", "p50_sond"), ("lat_p95_s", "p95_sond")):
                d = disp([num(r.get(col)) for r in rs])
                linha.update({f"{nome}_med": d["med"], f"{nome}_min_max": d["faixa"], f"{nome}_iqr": d["iqr"]})
            vz = disp([num(r.get("vazao_pedidos_s")) for r in rs], 2)
            linha.update(vazao_med=vz["med"], vazao_min_max=vz["faixa"],
                         concluidos_pct=f"{100.0 * sum(float(r['concluidos']) for r in rs) / sum(float(r['pedidos']) for r in rs):.1f}")
            saida.append(linha)
    cab = list(saida[0]) if saida else []
    gravar(saida, cab, pasta / "tabela_controle",
           "R1: controle sem falha (C0), latência pelo banco e por sondagem",
           ["p50/p95 de cada repetição; a tabela mostra a mediana entre repetições, o mín.–máx. e o IQR (Q1–Q3)",
            "_db: data_conclusao - data_criacao, gravados pela JVM do order-service (V0: do monólito)",
            "_sond: tempo até o cliente ver CONCLUIDO, por sondagem a cada 0,15 s (o método antigo)",
            "vazao: pedidos concluídos por segundo, do primeiro pedido enviado ao último concluído; "
            "concluidos_pct: taxa efetiva de conclusão"])


# ---------------------------------------------------------------- R4
def explicar(trechos, versao, cenario):
    """Classificação automática (uma linha) a partir dos logs; conferida e, se preciso, reescrita à mão."""
    pag = trechos.get("payment-service", [])
    tentativas = sum(1 for l in pag if "Processando pagamento" in l)
    processado = any("Pagamento processado" in l for l in pag)
    reservado = any("Estoque reservado" in l for l in trechos.get("stock-service", []))
    concluido = any("Pedido concluído" in l for l in trechos.get("order-service", []))
    dlq = any("enviado para" in l and ".dlq" in l for l in pag)
    descartado = any("já processado" in l for l in pag)
    if not tentativas:
        return tentativas, "o pagamento nunca recebeu o evento (pedidos.criados não chegou ao payment-service)"
    if not processado and dlq:
        return tentativas, f"esgotou as tentativas ({tentativas}) e foi para a DLQ"
    if not processado and tentativas >= 10:
        return tentativas, f"descartado depois de {tentativas} tentativas (tratamento padrão do Spring, sem DLQ)"
    if not processado:
        return tentativas, f"{tentativas} tentativa(s), nenhuma concluiu, sem registro de DLQ"
    if processado and descartado and not reservado:
        return tentativas, "pagamento gravado, evento de saída não publicado e reentrega descartada pelo dedupe (perdido)"
    if processado and not reservado:
        return tentativas, "pagamento gravado, mas o estoque não recebeu o evento"
    if reservado and not concluido:
        return tentativas, "estoque reservado, mas o order-service não recebeu o evento final"
    return tentativas, "concluiu nos logs, mas não no banco no momento da leitura (conferir)"


def anomalias(pasta=None, max_linhas=80):
    pasta = pasta or REROD / "anomalias"
    linhas_csv = carregar(pasta / "bateria.csv")
    casos, md = [], ["# R4: casos anômalos (pedidos que não concluíram)", ""]
    for r in linhas_csv:
        for item in filter(None, (r.get("ids_nao_concluidos") or "").split("|")):
            pid, _, status = item.partition(":")
            logs = pasta / "logs" / r["versao"] / r["cenario"]
            trechos = {}
            for s in SERVICOS:
                arq = logs / f"rep{r['repeticao']}-{s}.log"
                trechos[s] = [l for l in arq.read_text(encoding="utf-8").splitlines() if pid in l] if arq.exists() else []
            tentativas, explicacao = explicar(trechos, r["versao"], r["cenario"])
            casos.append(dict(versao=r["versao"], cenario=r["cenario"], repeticao=r["repeticao"], pedido_id=pid,
                              status=status, tentativas_pagamento=tentativas, explicacao=explicacao))
            md += [f"## {r['versao']} / {r['cenario']} / rep {r['repeticao']}: `{pid}` ({status})", "",
                   f"**Explicação:** {explicacao} (tentativas no pagamento: {tentativas})", ""]
            for s in SERVICOS:
                md += [f"`{s}` ({len(trechos[s])} linhas com o pedido)", "", "```"]
                md += trechos[s][:max_linhas] + (["..."] if len(trechos[s]) > max_linhas else []) + ["```", ""]
    cab = ["versao", "cenario", "repeticao", "pedido_id", "status", "tentativas_pagamento", "explicacao"]
    gravar(casos, cab, pasta / "casos", "R4: pedidos que não concluíram, com explicação",
           [f"{len(linhas_csv)} repetições, {len(casos)} pedidos sem concluir; trechos de log em casos_logs.md"])
    (pasta / "casos_logs.md").write_text("\n".join(md) + "\n", encoding="utf-8")


# ---------------------------------------------------------------- Sessão 2 (R2, R3, R5, R9)
SALTOS_OUTBOX = {"v4": 3, "v6b": 3, "v6": 1}   # saltos que passam pelo poller (modelo de meio intervalo por salto)


def poller(pasta=None):
    pasta = pasta or REROD / "poller"
    linhas_csv = validas(carregar(pasta / "bateria.csv"))
    ref = {}
    for t in (2, 10):
        rs = [r for r in linhas_csv if r["cenario"] == f"controle_{t}_poller_500" and r["versao"] == "v1"]
        d = disp([num(r.get("lat_db_p50_s")) for r in rs])
        ref[t] = float(d["med"]) if d["med"] else None
    saida = []
    for t in (2, 10):
        for ms in (50, 100, 250, 500):
            for v in ("v1", "v4", "v6", "v6b"):
                rs = [r for r in linhas_csv if r["cenario"] == f"controle_{t}_poller_{ms}" and r["versao"] == v]
                if not rs:
                    continue
                d = disp([num(r.get("lat_db_p50_s")) for r in rs])
                d95 = disp([num(r.get("lat_db_p95_s")) for r in rs])
                previsto = SALTOS_OUTBOX.get(v, 0) * ms / 2000
                acima = f"{float(d['med']) - ref[t]:.3f}" if d["med"] and ref.get(t) is not None else ""
                saida.append(dict(nivel_pedidos_s=t, intervalo_ms=ms, versao=v, reps=len(rs),
                                  p50_db_med=d["med"], p50_db_min_max=d["faixa"], p95_db_med=d95["med"],
                                  acima_v1_s=acima, previsto_modelo_s=f"{previsto:.3f}" if v != "v1" else ""))
    rs = [r for r in carregar(pasta / "bateria.csv") if r["cenario"] == "kill_publicacao_poller_50"]
    notas = ["p50_db: mediana entre repetições do p50 pelo banco (data_conclusao - data_criacao)",
             "acima_v1_s: p50_db_med menos o da V1 no mesmo nível (a V1 não tem outbox: é o custo do poller)",
             "previsto_modelo_s: saltos pelo poller x intervalo/2 (3 saltos na V4 e na V6b, 1 na V6)"]
    if rs:
        notas.append("checagem de integridade, C2 na V4 com poller de 50 ms: "
                     + ", ".join(f"rep {r['repeticao']}: dup={r['duplicados']} perd={r['perdidos']} "
                                 f"valida={r['valida']}" for r in rs))
    gravar(saida, list(saida[0]) if saida else [], pasta / "tabela_poller",
           "R2: varredura do intervalo do poller da outbox (C0)", notas)


def por_bloco(linhas_csv, cenarios, versoes):
    for c in cenarios:
        for v in versoes:
            rs = [r for r in linhas_csv if r["cenario"] == c and r["versao"] == v]
            if rs:
                yield c, v, rs


def defeitos(rs):
    return dict(reps=len(rs), invalidas=sum(1 for r in rs if r.get("valida") == "nao"),
                dup_total=int(sum(float(r["duplicados"]) for r in rs)),
                perdidos_total=int(sum(float(r["perdidos"]) for r in rs)),
                dlq_total=int(sum(float(r["dlq"]) for r in rs)),
                problema_pct=f"{statistics.mean(problema_pct(r) for r in rs):.1f}",
                reps_com_defeito=f"{sum(1 for r in rs if problema_pct(r) > 0)}/{len(rs)}")


def c7(pasta=None):
    pasta = pasta or REROD / "c7-sigkill"
    linhas_csv = carregar(pasta / "bateria.csv")
    saida = []
    for c, v, rs in por_bloco(linhas_csv, ("restart_consumer", "kill_consumer"), VERSOES):
        rec_db, rec = disp([num(r.get("recuperacao_db_s")) for r in rs], 2), disp([num(r.get("recuperacao_s")) for r in rs], 2)
        saida.append(dict(cenario=c, versao=v, **defeitos(rs), rec_db_med=rec_db["med"], rec_db_min_max=rec_db["faixa"],
                          rec_sond_med=rec["med"], p95_db_med=disp([num(r.get("lat_db_p95_s")) for r in rs])["med"]))
    gravar(saida, list(saida[0]) if saida else [], pasta / "tabela_c7",
           "R3: C7 com reinício gracioso (restart_consumer) e com SIGKILL (kill_consumer)",
           ["problema_pct: duplicados + perdidos fora da DLQ, em % dos pedidos (média entre repetições)",
            "rec_db: da falha (relógio do banco) à conclusão do último pedido normal; mediana e mín.–máx.",
            "session timeout de 6 s no consumer do pagamento nos dois cenários (o do estoque fica no padrão do cliente Kafka, 45 s)"])


def c11(pasta=None):
    pasta = pasta or REROD / "c11-timeout"
    linhas_csv = carregar(pasta / "bateria.csv")
    saida = []
    rot = {"queda_pedidos": "45 s (padrão)", "queda_pedidos_order6": "6 s"}
    for c, v, rs in por_bloco(linhas_csv, rot, VERSOES):
        rec_db = disp([num(r.get("recuperacao_db_s")) for r in rs], 2)
        saida.append(dict(timeout_order=rot[c], versao=v, **defeitos(rs),
                          rejeitados_med=disp([num(r.get("criacao_falhou")) for r in rs], 0)["med"],
                          rec_db_med=rec_db["med"], rec_db_min_max=rec_db["faixa"],
                          rec_sond_med=disp([num(r.get("recuperacao_s")) for r in rs], 2)["med"],
                          p50_db_med=disp([num(r.get("lat_db_p50_s")) for r in rs])["med"],
                          p95_db_med=disp([num(r.get("lat_db_p95_s")) for r in rs])["med"],
                          max_db_med=disp([num(r.get("lat_db_max_s")) for r in rs])["med"]))
    gravar(saida, list(saida[0]) if saida else [], pasta / "tabela_c11",
           "R5: C11 (queda do order-service) com session timeout de 45 s e de 6 s no order-service",
           ["rec_db: da queda (relógio do banco) à conclusão do último pedido aceito; mediana e mín.–máx.",
            "rejeitados: pedidos recusados na porta de entrada enquanto o order-service estava fora",
            "hipótese (#48): se a recuperação cair de ~45 s para 6 a 7 s, ela vem da sessão do consumer do order-service"])


def retry10(pasta=None):
    pasta = pasta or REROD / "retry10"
    linhas_csv = carregar(pasta / "bateria.csv")
    saida = []
    for c, v, rs in por_bloco(linhas_csv, ("poison_r9", "falha_transitoria_r9", "poison_10_r9"), VERSOES):
        saida.append(dict(cenario=c, versao=v, **defeitos(rs),
                          concluidos_pct=f"{100.0 * sum(float(r['concluidos']) for r in rs) / sum(float(r['pedidos']) for r in rs):.1f}",
                          p95_db_med=disp([num(r.get("lat_db_p95_s")) for r in rs])["med"],
                          max_db_med=disp([num(r.get("lat_db_max_s")) for r in rs])["med"]))
    gravar(saida, list(saida[0]) if saida else [], pasta / "tabela_retry10",
           "R9: C3, C4 e C12 com 9 retentativas no retry (10 tentativas, como a V4)",
           ["perdidos_total inclui o veneno; dlq_total conta os pedidos (venenos ou não) que chegaram a alguma DLQ",
            "problema_pct: duplicados + perdidos fora da DLQ, em % dos pedidos (média entre repetições)",
            "esperado: em C4, V5 com DLQ perto de zero; em C3 e C12, V5 contém o veneno na DLQ e a V4 o perde"])


def taxa1(pasta=None):
    """R10 ao lado da R0 (mesma máquina, mesmas versões, 2 pedidos/s)."""
    pasta = pasta or REROD / "taxa1"
    novas = carregar(pasta / "bateria.csv")
    ref = carregar(REROD / "calibracao" / "bateria.csv")
    saida = []
    for base in ("kill_ack", "kill_publicacao"):
        for v in VERSOES:
            r2 = [r for r in ref if r["cenario"] == base and r["versao"] == v]
            r1 = [r for r in novas if r["cenario"] == f"{base}_taxa1" and r["versao"] == v]
            if not r1:
                continue
            linha = dict(cenario=base, versao=v)
            for rot, rs in (("2ps", r2), ("1ps", r1)):
                if not rs:
                    continue
                d = defeitos(rs)
                rec = disp([num(r.get("recuperacao_db_s")) for r in rs], 2)
                linha.update({f"problema_pct_{rot}": d["problema_pct"], f"reps_defeito_{rot}": d["reps_com_defeito"],
                              f"rec_db_med_{rot}": rec["med"], f"rec_db_min_max_{rot}": rec["faixa"],
                              f"p95_db_med_{rot}": disp([num(r.get("lat_db_p95_s")) for r in rs])["med"]})
            saida.append(linha)
    cab = ["cenario", "versao"] + [f"{c}_{rot}" for rot in ("2ps", "1ps") for c in
                                   ("problema_pct", "reps_defeito", "rec_db_med", "rec_db_min_max", "p95_db_med")]
    gravar(saida, cab, pasta / "tabela_taxa1",
           "R10: C1 e C2 com chegada de 1 pedido/s (1ps) ao lado de 2 pedidos/s (2ps, a R0, mesma máquina)",
           ["problema_pct: duplicados + perdidos fora da DLQ, em % dos pedidos (média entre repetições)",
            "rec_db: da falha (relógio do banco) à conclusão do último pedido normal; mediana e mín.–máx.",
            "esperado: mesmo padrão de defeitos; recuperação mais parecida entre as versões a 1 pedido/s"])


def c7t45(pasta=None):
    """R3 opcional: kill_consumer com 45 s ao lado do de 6 s (a R3)."""
    pasta = pasta or REROD / "c7-sigkill-t45"
    novas = carregar(pasta / "bateria.csv")
    ref = carregar(REROD / "c7-sigkill" / "bateria.csv")
    saida = []
    for v in VERSOES:
        linha = dict(versao=v)
        for rot, rs in (("6s", [r for r in ref if r["cenario"] == "kill_consumer" and r["versao"] == v]),
                        ("45s", [r for r in novas if r["cenario"] == "kill_consumer_t45" and r["versao"] == v])):
            if not rs:
                continue
            d = defeitos(rs)
            rec = disp([num(r.get("recuperacao_db_s")) for r in rs], 2)
            linha.update({f"problema_pct_{rot}": d["problema_pct"], f"rec_db_med_{rot}": rec["med"],
                          f"rec_db_min_max_{rot}": rec["faixa"]})
        if len(linha) > 1:
            saida.append(linha)
    cab = ["versao"] + [f"{c}_{rot}" for rot in ("6s", "45s") for c in ("problema_pct", "rec_db_med", "rec_db_min_max")]
    gravar(saida, cab, pasta / "tabela_c7t45",
           "R3 (opcional): C7 com SIGKILL, session timeout de 6 s (a R3) e de 45 s",
           ["se a recuperação a 45 s ficar perto de 45 s, o C7 com SIGKILL é dominado pelo session timeout; "
            "se ficar perto de 7 s, pelo tempo de subida do payment-service",
            "rec_db: da falha (relógio do banco) à conclusão do último pedido normal; mediana e mín.–máx."])


def por_versao_e_cenario(pasta, cenarios, destino, titulo, notas, afetados=False):
    linhas_csv = carregar(pasta / "bateria.csv")
    saida = []
    for c, v, rs in por_bloco(linhas_csv, cenarios, VERSOES):
        rec = disp([num(r.get("recuperacao_db_s")) for r in rs], 2)
        linha = dict(cenario=c, versao=v, **defeitos(rs), rec_db_med=rec["med"], rec_db_min_max=rec["faixa"])
        if afetados:
            linha["afetados_por_rep"] = " ".join(
                str(int(float(r["duplicados"]) + max(0.0, float(r["perdidos"]) - float(r["dlq"])))) for r in rs)
        saida.append(linha)
    gravar(saida, list(saida[0]) if saida else [], pasta / destino, titulo, notas)


NOTA_PROBLEMA = "problema_pct: duplicados + perdidos fora da DLQ, em % dos pedidos (média entre repetições)"


def fora(pasta=None):
    por_versao_e_cenario(pasta or REROD / "fora-da-sequencia", ("kill_ack", "kill_publicacao"), "tabela_fora",
                         "R6: variantes fora da sequência (sem deduplicação) em C1 e C2",
                         [NOTA_PROBLEMA, "v4sd: producer idempotente + outbox; v6sd: producer idempotente + transações "
                          "Kafka; V2 (só o producer idempotente) como referência",
                          "esperado: v4sd e v6sd duplicam em C1 e C2; v6sd não prende pedidos"])


def v3b(pasta=None):
    por_versao_e_cenario(pasta or REROD / "v3b", ("kill_ack", "kill_publicacao"), "tabela_v3b",
                         "R7: V3b (a deduplicação reemite o evento de saída) em C1 e C2, V3 como referência",
                         [NOTA_PROBLEMA, "esperado: V3b sem duplicados e sem presos; V3 com cerca de 13% presos em C2"])


def halt(pasta=None):
    por_versao_e_cenario(pasta or REROD / "halt", ("halt_antes_do_ack", "halt_antes_da_publicacao"), "tabela_halt",
                         "R8: queda dentro do processo (halt) no pedido gatilho, sem janela alargada",
                         [NOTA_PROBLEMA, "afetados_por_rep: duplicados + perdidos fora da DLQ em cada repetição "
                          "(espera-se 0 ou 1: só o pedido gatilho está no ponto da queda)",
                          "rec_db: da queda (relógio do banco, logo após o contêiner sair) à conclusão do último pedido"],
                         afetados=True)


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("tabela", choices=["calibracao", "controle", "anomalias", "poller", "c7", "c11", "retry10", "taxa1", "c7t45", "fora", "v3b", "halt"])
    ap.add_argument("--pasta", type=Path, help="pasta da etapa (padrão: a de results/rerodada/)")
    a = ap.parse_args()
    dict(calibracao=calibracao, controle=controle, anomalias=anomalias, poller=poller, c7=c7, c11=c11,
         retry10=retry10, taxa1=taxa1, c7t45=c7t45,
         fora=fora, v3b=v3b, halt=halt)[a.tabela](a.pasta)


if __name__ == "__main__":
    main()
