#!/usr/bin/env python3
"""Gráficos e tabela das etapas da revisão do professor (novembro de 2026), a partir dos CSVs de cada etapa.

Entradas (cada uma é opcional; o que não existir é pulado):
    results/bateria/controle-c0/bateria.csv     C0: sem falha, três níveis de carga
    results/bateria/timeout-45s/bateria.csv     C1 e C7 com session timeout de 45 s
    results/bateria/robustez/bateria.csv        C1 a C4 com ordem sorteada e ambiente novo a cada bloco
    results/bateria/matriz-completa/bateria.csv a matriz principal (session timeout de 6 s, ordem fixa), para comparar

Saídas, em results/bateria/revisao/:
    9_controle_latencia.png   C0: mediana e p95 do tempo para concluir, por versão e nível de carga
    10_controle_vazao.png     C0: vazão (pedidos concluídos por segundo) por versão e nível de carga
    11_timeout_45s.png        C1 e C7: 6 s x 45 s (pedidos com problema e tempo de recuperação)
    12_robustez.png           C1 a C4: matriz principal x repetição com ordem sorteada e ambiente novo
    tabela_revisao.csv / tabela_revisao.md   os números por trás dos gráficos, mais o invariante reserva x pagamento

Uso:  py benchmark/grafico_revisao.py
"""
import argparse
import csv
import statistics
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import grafico as g  # noqa: E402

BASE = g.RAIZ / "results" / "bateria"
ENTRADAS = dict(controle=BASE / "controle-c0" / "bateria.csv", t45=BASE / "timeout-45s" / "bateria.csv",
                robustez=BASE / "robustez" / "bateria.csv", matriz=BASE / "matriz-completa" / "bateria.csv")
NIVEIS = [("controle_2", "2 pedidos/s", 2), ("controle_10", "10 pedidos/s", 10), ("controle_25", "25 pedidos/s", 25)]
COR_A, COR_B = g.COR_DUPLICADO, g.COR_PERDIDO       # série 1 (azul) e série 2 (laranja)


def ler(chave):
    caminho = ENTRADAS[chave]
    return g.carregar(caminho) if caminho.exists() else []


def media(rs, coluna):
    valores = [g.numero(r.get(coluna)) for r in rs if g.numero(r.get(coluna)) is not None]
    return statistics.mean(valores) if valores else None


def grupos(linhas):
    saida = {}
    for r in linhas:
        if r.get("valida") != "nao":
            saida.setdefault((r["cenario"], r["versao"]), []).append(r)
    return saida


def versoes_de(grp, cenarios):
    return [v for v in g.VERSOES if any((c, v) in grp for c in cenarios)]


def rotulos(vs):
    return [g.NOME_VERSAO[v] for v in vs]


def grade(ax):
    ax.yaxis.grid(True, color=g.GRADE, linewidth=0.8)
    ax.set_axisbelow(True)


def controle_latencia(grp, saida):
    vs = versoes_de(grp, [c for c, _, _ in NIVEIS])
    if not vs:
        return
    fig, eixos = plt.subplots(1, len(NIVEIS), figsize=(5.6 * len(NIVEIS), 4.4), sharey=True)
    topo = max([media(grp[(c, v)], "lat_p95_s") or 0 for c, _, _ in NIVEIS for v in vs if (c, v) in grp] + [0.5])
    for ax, (c, nome, _) in zip(eixos, NIVEIS):
        p50 = [media(grp.get((c, v), []), "lat_p50_s") for v in vs]
        p95 = [media(grp.get((c, v), []), "lat_p95_s") for v in vs]
        ax.bar(range(len(vs)), [x or 0 for x in p50], width=0.52, color=g.COR_LATENCIA)
        ax.plot(range(len(vs)), [x if x is not None else float("nan") for x in p95], linestyle="none", marker="_",
                markersize=22, markeredgewidth=2.5, color=g.TINTA)
        for i, (a, b) in enumerate(zip(p50, p95)):
            texto = "n/a" if a is None else f"{a:.2f}" + (f"\np95 {b:.2f}" if b is not None else "")
            ax.text(i, (b if b is not None else (a or 0)) + 0.02 * topo, texto, ha="center", va="bottom", fontsize=7.5)
        ax.set_xticks(range(len(vs)), rotulos(vs), fontsize=6)
        ax.set_ylim(0, topo * 1.35)
        ax.set_title(nome, loc="left", fontsize=11, fontweight="bold")
        grade(ax)
    eixos[0].set_ylabel("segundos até o pedido concluir")
    fig.legend(handles=[Patch(color=g.COR_LATENCIA, label="mediana (barra)"),
                        plt.Line2D([], [], linestyle="none", marker="_", markersize=14, markeredgewidth=2.5,
                                   color=g.TINTA, label="p95 (traço)")], loc="upper right", frameon=False, ncol=2)
    fig.suptitle("C0, sem falha: o custo de cada camada no tempo para concluir o pedido", x=0.02, ha="left",
                 fontsize=15, fontweight="bold")
    fig.text(0.02, 0.005, "Latência observada pelo cliente, por sondagem (resolução de ~0,15 a 0,3 s, igual para todas as "
             "versões). Média das repetições.", fontsize=8, color=g.TINTA_2)
    fig.tight_layout(rect=(0, 0.03, 1, 0.93))
    fig.savefig(saida / "9_controle_latencia.png", dpi=160)
    plt.close(fig)


def controle_vazao(grp, saida):
    vs = versoes_de(grp, [c for c, _, _ in NIVEIS])
    if not vs:
        return
    fig, eixos = plt.subplots(1, len(NIVEIS), figsize=(5.6 * len(NIVEIS), 4.4))
    enviado = []
    for ax, (c, nome, taxa) in zip(eixos, NIVEIS):
        vazao = [media(grp.get((c, v), []), "vazao_pedidos_s") for v in vs]
        todas = [r for v in vs for r in grp.get((c, v), [])]
        enviado.append(f"{nome.split()[0]}: {media(todas, 'oferta_pedidos_s'):.1f}/s" if todas else "")
        ax.bar(range(len(vs)), [x or 0 for x in vazao], width=0.52, color=g.COR_LATENCIA)
        ax.axhline(taxa, color=g.TINTA_2, linestyle="--", linewidth=1.2)
        ax.text(-0.45, taxa * 1.02, f"oferta nominal {taxa}/s", va="bottom", ha="left", fontsize=8, color=g.TINTA_2)
        topo = max([x or 0 for x in vazao] + [taxa])
        for i, a in enumerate(vazao):
            ax.text(i, (a or 0) - 0.02 * topo, "n/a" if a is None else f"{a:.1f}", ha="center", va="top",
                    fontsize=8, color="white" if a else g.TINTA_2)
        ax.set_xticks(range(len(vs)), rotulos(vs), fontsize=6)
        ax.set_ylim(0, topo * 1.2)
        ax.set_title(nome, loc="left", fontsize=11, fontweight="bold")
        grade(ax)
    eixos[0].set_ylabel("pedidos concluídos por segundo")
    fig.suptitle("C0, sem falha: vazão (do primeiro pedido enviado ao último concluído)", x=0.02, ha="left",
                 fontsize=15, fontweight="bold")
    fig.text(0.02, 0.005, "Abaixo da linha tracejada: a cauda de latência alonga o tempo total (o sistema não saturou: a "
             "latência não cresce entre os níveis). Taxa que a bateria de fato enviou, em média: "
             + "; ".join(enviado) + ".", fontsize=8, color=g.TINTA_2)
    fig.tight_layout(rect=(0, 0.03, 1, 0.93))
    fig.savefig(saida / "10_controle_vazao.png", dpi=160)
    plt.close(fig)


def comparar(grp_a, grp_b, cenarios_a, cenarios_b, nomes, rotulo_a, rotulo_b, metrica, rotulo_y, titulo, nota, arquivo,
             saida, formato="{:.1f}"):
    """Painéis (um por par de cenários) com duas barras por versão: série A (azul) x série B (laranja)."""
    pares = list(zip(cenarios_a, cenarios_b))
    colunas = 2 if len(pares) > 1 else 1
    linhas = (len(pares) + 1) // 2
    vs = [v for v in g.VERSOES if any((cb, v) in grp_b for ca, cb in pares)]    # só as versões da série nova
    if not vs:
        return
    fig, eixos = plt.subplots(linhas, colunas, figsize=(7.2 * colunas, 3.9 * linhas), squeeze=False)
    for ax in eixos.flat[len(pares):]:
        ax.set_visible(False)
    for ax, (ca, cb), nome in zip(eixos.flat, pares, nomes):
        a = [metrica(grp_a.get((ca, v), [])) for v in vs]
        b = [metrica(grp_b.get((cb, v), [])) for v in vs]
        topo = max([x for x in a + b if x is not None] + [1.0])
        for k, (serie, cor, desloc) in enumerate(((a, COR_A, -0.2), (b, COR_B, 0.2))):
            for i, valor in enumerate(serie):
                if valor is None:
                    ax.text(i + desloc, 0.01 * topo, "n/a", ha="center", va="bottom", fontsize=7, color=g.TINTA_2)
                    continue
                ax.bar(i + desloc, valor, width=0.38, color=cor)
                ax.text(i + desloc, valor + 0.02 * topo, formato.format(valor), ha="center", va="bottom", fontsize=7)
        ax.set_xticks(range(len(vs)), rotulos(vs), fontsize=6.5)
        ax.set_ylim(0, topo * 1.25)
        ax.set_ylabel(rotulo_y)
        ax.set_title(nome, loc="left", fontsize=11, fontweight="bold")
        grade(ax)
    fig.suptitle(titulo, x=0.02, ha="left", fontsize=14, fontweight="bold")
    fig.legend(handles=[Patch(color=COR_A, label=rotulo_a), Patch(color=COR_B, label=rotulo_b)], loc="upper left",
               bbox_to_anchor=(0.015, 0.935), frameon=False, ncol=2)
    fig.text(0.02, 0.005, nota, fontsize=8, color=g.TINTA_2)
    fig.tight_layout(rect=(0, 0.03, 1, 0.89))
    fig.savefig(saida / arquivo, dpi=160)
    plt.close(fig)


def pct_problema(rs):
    """Duplicados ou perdidos sem rastro (fora da DLQ), em % dos pedidos, média das repetições."""
    if not rs:
        return None
    return statistics.mean(100.0 * (float(r["duplicados"]) + max(0.0, float(r["perdidos"]) - float(r["dlq"])))
                           / float(r["pedidos"]) for r in rs)


def pct_estrito(rs):
    if not rs:
        return None
    return statistics.mean(100.0 * (float(r["duplicados"]) + float(r["perdidos"]) + float(r.get("cancelados") or 0))
                           / float(r["pedidos"]) for r in rs)


def tabela(grp_por_etapa, saida):
    cab = ["etapa", "cenario", "versao", "reps_validas", "pedidos", "problema_pct", "reps_com_problema",
           "estrito_pct", "lat_p50_s", "lat_p95_s", "lat_max_s", "vazao_pedidos_s", "recuperacao_s",
           "reserva_sem_pagamento_media", "reps_com_reserva_sem_pagamento", "pagamentos_extra_media"]
    linhas = []
    for etapa, grp in grupos_ordenados(grp_por_etapa):
        for (c, v), rs in grp:
            prob = [100.0 * (float(r["duplicados"]) + max(0.0, float(r["perdidos"]) - float(r["dlq"])))
                    / float(r["pedidos"]) for r in rs]
            rsp = [g.numero(r.get("reserva_sem_pagamento")) for r in rs]
            rsp = [x for x in rsp if x is not None]
            f = lambda x, d=2: "" if x is None else f"{x:.{d}f}"  # noqa: E731
            linhas.append([etapa, c, v, len(rs), f"{statistics.mean(float(r['pedidos']) for r in rs):.0f}",
                           f(pct_problema(rs), 1), f"{sum(1 for x in prob if x > 0)}/{len(rs)}",
                           f(pct_estrito(rs), 1), f(media(rs, "lat_p50_s")), f(media(rs, "lat_p95_s")),
                           f(media(rs, "lat_max_s")), f(media(rs, "vazao_pedidos_s"), 1), f(media(rs, "recuperacao_s"), 1),
                           f(statistics.mean(rsp) if rsp else None), f"{sum(1 for x in rsp if x > 0)}/{len(rsp)}" if rsp else "",
                           f(media(rs, "pagamentos_extra"), 1)])
    with open(saida / "tabela_revisao.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(cab)
        w.writerows(linhas)
    md = ["| " + " | ".join(cab) + " |", "|" + "---|" * len(cab)]
    md += ["| " + " | ".join(str(x) for x in linha) + " |" for linha in linhas]
    (saida / "tabela_revisao.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    return len(linhas)


def grupos_ordenados(grp_por_etapa):
    for etapa, grp in grp_por_etapa.items():
        chaves = sorted(grp, key=lambda k: (k[0], g.VERSOES.index(k[1]) if k[1] in g.VERSOES else 99))
        yield etapa, [(k, grp[k]) for k in chaves]


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--saida", default=str(BASE / "revisao"), help="pasta de saída")
    a = ap.parse_args()
    saida = Path(a.saida)
    saida.mkdir(parents=True, exist_ok=True)
    g.estilo()
    controle, t45, robustez, matriz = (grupos(ler(k)) for k in ("controle", "t45", "robustez", "matriz"))

    controle_latencia(controle, saida)
    controle_vazao(controle, saida)
    comparar(matriz, t45, ["kill_ack", "restart_consumer"], ["kill_ack_t45", "restart_consumer_t45"],
             ["C1: queda do pagamento na janela do ack", "C7: restart do consumer"],
             "session timeout 6 s (matriz principal)", "session timeout 45 s", pct_problema, "% dos pedidos",
             "Pedidos com problema (duplicados ou perdidos sem rastro): session timeout de 6 s x 45 s",
             "O monólito (V0) não usa Kafka e não entra. Média das repetições.", "11_timeout_45s.png", saida)
    comparar(matriz, t45, ["kill_ack", "restart_consumer"], ["kill_ack_t45", "restart_consumer_t45"],
             ["C1: queda do pagamento na janela do ack", "C7: restart do consumer"],
             "session timeout 6 s (matriz principal)", "session timeout 45 s", lambda rs: media(rs, "recuperacao_s"),
             "segundos", "Tempo de recuperação: session timeout de 6 s x 45 s",
             "Da falha até o último pedido normal concluir; vazio quando algum pedido nunca concluiu (não aparece).",
             "11b_timeout_45s_recuperacao.png", saida, "{:.0f}")
    comparar(matriz, robustez, ["kill_ack", "kill_publicacao", "poison", "falha_transitoria"],
             ["kill_ack", "kill_publicacao", "poison", "falha_transitoria"],
             ["C1: queda do pagamento na janela do ack", "C2: queda entre o commit e a publicação",
              "C3: poison message", "C4: falha transitória (50%)"],
             "matriz principal (ordem fixa)", "repetição com ordem sorteada e ambiente novo", pct_estrito,
             "% dos pedidos", "Robustez: o resultado muda com a ordem e o estado do ambiente?",
             "Pedidos que não concluíram com sucesso (duplicados, perdidos ou cancelados), em %; leitura estrita. "
             "Média das repetições.", "12_robustez.png", saida)
    n = tabela(dict(controle=controle, timeout45=t45, robustez=robustez), saida)
    print(f"{n} linhas na tabela; gráficos e tabela gravados em {saida}")


if __name__ == "__main__":
    main()
