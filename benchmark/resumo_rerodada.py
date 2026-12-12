#!/usr/bin/env python3
"""Tabelas de entrega da rerodada (revisão da banca, dezembro de 2026). Só usa a biblioteca padrão.

    py benchmark/resumo_rerodada.py calibracao   # R0: máquina antiga x nova, C1 e C2, V1, V3, V4 e V6b
    py benchmark/resumo_rerodada.py controle     # R1: C0 sem falha, latência pelo banco e por sondagem, dispersão
    py benchmark/resumo_rerodada.py anomalias    # R4: cada pedido que não concluiu, com os trechos de log

Cada tabela vai para a pasta da etapa (results/rerodada/<etapa>/), em .md e .csv.
"""
import argparse
import csv
import statistics
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
REROD = RAIZ / "results" / "rerodada"
VERSOES = ["v0", "v1", "v2", "v3", "v4", "v5", "v5b", "v6", "v6b"]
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


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("tabela", choices=["calibracao", "controle", "anomalias"])
    ap.add_argument("--pasta", type=Path, help="pasta da etapa (padrão: a de results/rerodada/)")
    a = ap.parse_args()
    dict(calibracao=calibracao, controle=controle, anomalias=anomalias)[a.tabela](a.pasta)


if __name__ == "__main__":
    main()
