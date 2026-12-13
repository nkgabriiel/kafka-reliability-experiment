#!/usr/bin/env python3
"""Gera as tabelas LaTeX da rerodada (R0 a R10) a partir de results/rerodada/*/tabela_*.csv.

Uso: python3 gen_rerodada.py [<raiz-do-repositorio> [<pasta-de-saida>]]
(padrões: a raiz deste repositório e docs/tabelas/)
Escreve um arquivo tab_<rotulo>.tex por tabela (material suplementar, Seção G)
e tab_complementares.tex (tabela compacta de R6, R7 e R8 para o corpo do artigo).
"""
import csv
import os
import sys

RAIZ = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SAIDA = sys.argv[2] if len(sys.argv) > 2 else os.path.join(RAIZ, 'docs', 'tabelas')
os.makedirs(SAIDA, exist_ok=True)
R = os.path.join(RAIZ, 'results', 'rerodada')
FONTE = r"Fonte: elaborado pelo autor, com os dados da rerodada (\texttt{results/rerodada/})."

VERS = {'v0': 'V0', 'v1': 'V1', 'v2': 'V2', 'v3': 'V3', 'v3b': 'V3b', 'v4': 'V4', 'v4sd': 'V4sd',
        'v5': 'V5', 'v5b': 'V5b', 'v6': 'V6', 'v6sd': 'V6sd', 'v6b': 'V6b'}
CEN = {'kill_ack': 'C1', 'kill_publicacao': 'C2', 'restart_consumer': 'C7, gracioso',
       'kill_consumer': 'C7, SIGKILL', 'poison_r9': 'C3', 'falha_transitoria_r9': 'C4',
       'poison_10_r9': 'C12', 'halt_antes_do_ack': r'antes do \textit{ack}',
       'halt_antes_da_publicacao': r'entre \textit{commit} e publicação'}


def ler(rel):
    with open(os.path.join(R, rel), encoding='utf-8') as f:
        return list(csv.DictReader(f))


def br(x, casas=None):
    """Número no formato brasileiro; vazio vira travessão."""
    if x is None or x == '':
        return '--'
    x = x.replace('–', '--')
    if '--' in x:
        return '--'.join(br(p, casas) for p in x.split('--'))
    try:
        v = float(x)
    except ValueError:
        return x
    s = f"{v:.{casas}f}" if casas is not None else x
    return s.replace('.', '{,}')


def v(x):
    return VERS.get(x, x)


def tabela(rotulo, titulo, colunas, cab, linhas, nota, tam='footnotesize'):
    out = [r"\begin{table}[!ht]", r"  \centering", f"  \\caption{{{titulo}}}\\label{{tab:{rotulo}}}",
           f"  \\{tam}", r"  \setlength{\tabcolsep}{4pt}", f"  \\begin{{tabular}}{{{colunas}}}", r"    \hline",
           "    " + " & ".join(f"\\textbf{{{c}}}" for c in cab) + r" \\", r"    \hline"]
    for l in linhas:
        out.append("    " + (" & ".join(l) if isinstance(l, list) else l) + (r" \\" if isinstance(l, list) else ''))
    out += [r"    \hline", r"  \end{tabular}", f"  \\nota{{{nota} {FONTE}}}", r"\end{table}", ""]
    with open(os.path.join(SAIDA, f"tab_{rotulo}.tex"), 'w', encoding='utf-8') as f:
        f.write("\n".join(out))


# R0: calibração na segunda máquina
ls = ler('calibracao/tabela_calibracao.csv')
tabela('r0', r'R0: calibração na segunda máquina (C1 e C2, $n = 5$)', 'llrrc',
       ['Cenário', 'Versão', 'Artigo, \\%', 'Nova máquina, \\%', 'Mesmo padrão'],
       [[CEN[r['cenario']], v(r['versao']), f"{br(r['antiga_pct'],1)} ({r['antiga_reps']})",
         f"{br(r['nova_pct'],1)} ({r['nova_reps']})", r['concorda']] for r in ls],
       r'Problema: pedidos duplicados ou presos, em \% dos pedidos (média entre repetições); entre parênteses, as repetições com defeito.')

# R1: controle sem falha, latência pelo relógio do banco
ls = ler('controle-c0/tabela_controle.csv')
tabela('r1', r'R1: cenário sem falha (C0), latência pelo relógio do banco', 'rlrrrrr',
       ['Pedidos/s', 'Versão', 'p50 (s)', 'p50 mín.--máx.', 'p95 (s)', 'p50 por sondagem (s)', 'Vazão (pedidos/s)'],
       [[r['nivel_pedidos_s'], v(r['versao']), br(r['p50_db_med'], 3), br(r['p50_db_min_max'], 3),
         br(r['p95_db_med'], 3), br(r['p50_sond_med'], 2), br(r['vazao_med'], 2)] for r in ls],
       r'Mediana entre repetições ($n = 20$ a 2 pedidos/s e $n = 10$ nos demais níveis) do p50 e do p95 de cada repetição, do registro do pedido à conclusão, ambos gravados pelo \texttt{order-service} (V0: pelo monólito). A coluna por sondagem repete o método do artigo, com resolução de cerca de 0,15 s. Todas as 360 repetições concluíram 100\% dos pedidos.',
       tam='scriptsize')

# R2: intervalo do poller
ls = ler('poller/tabela_poller.csv')
tabela('r2', r'R2: intervalo do \textit{poller} da \textit{outbox} (C0, $n = 10$)', 'rrlrrrr',
       ['Pedidos/s', 'Intervalo (ms)', 'Versão', 'p50 (s)', 'p95 (s)', 'Acima da V1 (s)', 'Previsto (s)'],
       [[r['nivel_pedidos_s'], r['intervalo_ms'], v(r['versao']), br(r['p50_db_med'], 3), br(r['p95_db_med'], 3),
         br(r['acima_v1_s'], 3), br(r['previsto_modelo_s'], 3)] for r in ls],
       r'Previsto: metade do intervalo por salto pela \textit{outbox} (três saltos na V4 e na V6b, um na V6). Integridade em C2 na V4 com 50 ms: nenhum defeito em 5 repetições.',
       tam='scriptsize')

# R3: C7 com reinício gracioso e com SIGKILL, timeout de 6 s e 45 s
g = {(r['cenario'], r['versao']): r for r in ler('c7-sigkill/tabela_c7.csv')}
t45 = {r['versao']: r for r in ler('c7-sigkill-t45/tabela_c7t45.csv')}
vers = [r['versao'] for r in ler('c7-sigkill-t45/tabela_c7t45.csv')]
tabela('r3', r'R3: recuperação em C7 com reinício gracioso e com SIGKILL ($n = 5$)', 'lccc',
       ['Versão', 'Gracioso, 6 s', 'SIGKILL, 6 s', 'SIGKILL, 45 s'],
       [[v(x), f"{br(g[('restart_consumer',x)]['rec_db_med'],1)} ({br(g[('restart_consumer',x)]['rec_db_min_max'],1)})",
         f"{br(g[('kill_consumer',x)]['rec_db_med'],1)} ({br(g[('kill_consumer',x)]['rec_db_min_max'],1)})",
         f"{br(t45[x]['rec_db_med_45s'],1)} ({br(t45[x]['rec_db_min_max_45s'],1)})"] for x in vers],
       r'Recuperação mediana em segundos, da falha (relógio do banco) à conclusão do último pedido; entre parênteses, mín.--máx. Colunas: forma da falha e \textit{session timeout} do \textit{consumer} do pagamento. Nenhum defeito em nenhuma célula.')

# R5: C11 com session timeout de 45 s e de 6 s no order-service
ls = ler('c11-timeout/tabela_c11.csv')
tabela('r5', r'R5: recuperação em C11 com o \textit{session timeout} do \texttt{order-service} em 45 s e em 6 s ($n = 5$)', 'llrc',
       ['\\textit{Timeout}', 'Versão', 'Rejeitados', 'Recuperação (s)'],
       [[r['timeout_order'].replace(' (padrão)', ', padrão'), v(r['versao']), r['rejeitados_med'],
         f"{br(r['rec_db_med'],1)} ({br(r['rec_db_min_max'],1)})"] for r in ls],
       r'Rejeitados: mediana dos pedidos recusados na criação enquanto o \texttt{order-service} esteve fora. Recuperação: mediana e mín.--máx.; o mínimo próximo de zero nas V1 e V3 vem de repetições em que nenhum pedido aceito ficou pendente. Nenhum defeito.')

# R6, R7 e R8 (detalhe) e R9, R10
def linhas_defeito(rel, extra=None):
    out = []
    for r in ler(rel):
        l = [CEN.get(r['cenario'], r['cenario']), v(r['versao']), r['dup_total'], r['perdidos_total'],
             r['reps_com_defeito']]
        if extra:
            l += extra(r)
        out.append(l)
    return out

tabela('r6', r'R6: \textit{outbox} e transações Kafka sem a deduplicação (fora da sequência, $n = 5$)', 'llrrc',
       ['Cenário', 'Versão', 'Duplicados', 'Presos', 'Repetições com defeito'],
       linhas_defeito('fora-da-sequencia/tabela_fora.csv'),
       r'V4sd: \textit{producer} idempotente e \textit{outbox}; V6sd: \textit{producer} idempotente e transações Kafka; ambas sem a deduplicação. V2 como referência. Totais nas cinco repetições de 20 pedidos.')
tabela('r7', r'R7: deduplicação que reemite o evento de saída (V3b), com a V3 como referência ($n = 5$)', 'llrrc',
       ['Cenário', 'Versão', 'Duplicados', 'Presos', 'Repetições com defeito'],
       linhas_defeito('v3b/tabela_v3b.csv'),
       r'Na reentrega de um evento já processado, a V3b relê o que gravou e reemite o evento de saída, com um id derivado do de entrada. Totais nas cinco repetições de 20 pedidos.')
tabela('r8', r'R8: queda dentro do processo do pagamento, sem janela alargada ($n = 5$)', 'llrrcc',
       ['Ponto da queda', 'Versão', 'Duplicados', 'Presos', 'Repetições com defeito', 'Afetados por repetição'],
       linhas_defeito('halt/tabela_halt.csv', lambda r: [r['afetados_por_rep'].replace(' ', ', ')]),
       r'O 10.\textsuperscript{o} de 20 pedidos derruba o \texttt{payment-service} por dentro (\texttt{Runtime.halt}), no ponto indicado; antes do \textit{ack}, o envio ao Kafka é esvaziado antes da queda.',
       tam='scriptsize')
tabela('r9', r'R9: \textit{retry} com dez tentativas, como na V4 ($n = 5$)', 'llrrrrr',
       ['Cenário', 'Versão', 'Presos', 'Na DLQ', 'Concluídos, \\%', 'p95 (s)', 'Máx. (s)'],
       [[CEN[r['cenario']], v(r['versao']), r['perdidos_total'], r['dlq_total'], br(r['concluidos_pct'], 1),
         br(r['p95_db_med'], 1), br(r['max_db_med'], 1)] for r in ler('retry10/tabela_retry10.csv')],
       r'Presos inclui o veneno, exceto na V5b, em que o pedido do veneno é cancelado e não fica preso; na DLQ conta os pedidos que chegaram a alguma DLQ. Nenhum duplicado. Latência pelo relógio do banco, mediana entre repetições.',
       tam='scriptsize')
tabela('r10', r'R10: C1 e C2 com chegada de 1 e de 2 pedidos/s ($n = 5$)', 'llcccc',
       ['Cenário', 'Versão', 'Problema, 2/s', 'Problema, 1/s', 'p95, 2/s (s)', 'p95, 1/s (s)'],
       [[CEN[r['cenario']], v(r['versao']), f"{br(r['problema_pct_2ps'],1)} ({r['reps_defeito_2ps']})",
         f"{br(r['problema_pct_1ps'],1)} ({r['reps_defeito_1ps']})", br(r['p95_db_med_2ps'], 1),
         br(r['p95_db_med_1ps'], 1)] for r in ler('taxa1/tabela_taxa1.csv')],
       r'Problema: duplicados ou presos, em \% dos pedidos; entre parênteses, as repetições com defeito. A 2 pedidos/s, os dados são os da R0 (mesma máquina).')

# Tabela compacta para o corpo do artigo: R6, R7 e R8, mais a R0 como referência de V1, V4 e V6b
def celula(dup, perd, reps):
    dup, perd = int(float(dup)), int(float(perd))
    if dup == 0 and perd == 0:
        return '0'
    return (f"{dup} D" if dup else f"{perd} P") + f" ({reps})"

M = {}
for r in ler('calibracao/tabela_resumo.csv'):
    n = int(r['reps']) * int(r['pedidos'])
    M[(r['cenario'], r['versao'])] = celula(round(float(r['duplicados']) * int(r['reps'])),
                                            round(float(r['perdidos']) * int(r['reps'])), r['reps_com_problema'])
for rel in ['fora-da-sequencia/tabela_fora.csv', 'v3b/tabela_v3b.csv', 'halt/tabela_halt.csv']:
    for r in ler(rel):
        M[(r['cenario'], r['versao'])] = celula(r['dup_total'], r['perdidos_total'], r['reps_com_defeito'])
cols = ['kill_ack', 'kill_publicacao', 'halt_antes_do_ack', 'halt_antes_da_publicacao']
ordem = ['v1', 'v2', 'v3', 'v3b', 'v4', 'v4sd', 'v6', 'v6sd', 'v6b']
NOME = {'v1': 'sem proteção', 'v2': r'\textit{prod.} idemp.', 'v3': 'dedup.',
        'v3b': 'dedup. que reemite', 'v4': r'\textit{outbox}', 'v4sd': r'\textit{outbox} sem dedup.',
        'v6': 'transações', 'v6sd': 'transações sem dedup.', 'v6b': r'trans. + \textit{outbox}'}
out = [r"\begin{table}[!t]", r"  \centering",
       r"  \caption{Testes complementares da revisão: pedidos afetados em cinco repetições de 20 pedidos}\label{tab:complementares}",
       r"  \footnotesize", r"  \setlength{\tabcolsep}{4pt}", r"  \begin{tabular}{lcccc}", r"    \hline",
       r"    & \multicolumn{2}{c}{\textbf{Janela ampliada}} & \multicolumn{2}{c}{\textbf{Queda dentro do processo}} \\",
       r"    \textbf{Versão} & \textbf{C1} & \textbf{C2} & \textbf{antes do \textit{ack}} & \textbf{\textit{commit}--publicação} \\",
       r"    \hline"]
for x in ordem:
    out.append("    " + f"{v(x)} ({NOME[x]})" + " & " + " & ".join(M.get((c, x), '--') for c in cols) + r" \\")
out += [r"    \hline", r"  \end{tabular}",
        r"  \nota{D: duplicados; P: presos; entre parênteses, repetições com defeito; --: não testado (V6 em C1 e C2: Tabela~\ref{tab:principal}). Na janela ampliada, cerca de 3 pedidos por repetição caem nela; na queda dentro do processo, só o 10.\textsuperscript{o}. Segunda máquina (Seção~\ref{sec:rerodada}; material suplementar, Tabelas~\ref{sup-tab:r0} e~\ref{sup-tab:r6} a~\ref{sup-tab:r8}). " + FONTE + "}",
        r"\end{table}", ""]
with open(os.path.join(SAIDA, 'tab_complementares.tex'), 'w', encoding='utf-8') as f:
    f.write("\n".join(out))
print('ok')
