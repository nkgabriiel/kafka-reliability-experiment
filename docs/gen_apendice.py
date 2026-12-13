"""Gera as tabelas dos apêndices a partir dos CSVs brutos da bateria (reexecutável com dados novos).

Uso, na raiz do repositório:  py docs/gen_apendice.py [PASTA_DA_BATERIA/] [SAIDA/apendice_tabelas.tex]
Padrões: results/bateria/ e docs/tabelas/apendice_tabelas.tex. As tabelas da rerodada vêm de docs/gen_rerodada.py.
"""
import csv, os, statistics as st, sys
from collections import defaultdict
RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
B = sys.argv[1] if len(sys.argv) > 1 else os.path.join(RAIZ, 'results', 'bateria') + os.sep
OUT = sys.argv[2] if len(sys.argv) > 2 else os.path.join(RAIZ, 'docs', 'tabelas', 'apendice_tabelas.tex')
os.makedirs(os.path.dirname(OUT), exist_ok=True)
V = ['v0','v1','v2','v3','v4','v5','v5b','v6','v6b']
VD = ['v1','v2','v3','v4','v5','v5b','v6','v6b']
def VL(v): return v.upper().replace("B","b")
def num(x, d=1):
    s = f"{x:.{d}f}"
    return s.replace('.', ',')
def load(*ds):
    rs = []
    for d in ds:
        rs += [r for r in csv.DictReader(open(B + d + '/bateria.csv', encoding='utf8')) if r['valida'] == 'sim']
    return rs
M = load('matriz-completa', 'matriz-sensibilidade')
g = defaultdict(list)
for r in M: g[(r['cenario'], r['versao'])].append(r)
def p(r, k): return 100 * float(r[k]) / max(1, int(r['pedidos']))
def rej(r): return 100 * int(r['criacao_falhou']) / (int(r['pedidos']) + int(r['criacao_falhou']))
def preso(r): return 100 * (float(r['perdidos']) - float(r['dlq'])) / max(1, int(r['pedidos'])) if r['versao'] != 'v5b' else p(r, 'perdidos')
def cont(r): return p(r, 'dlq')
out = []
W = out.append
# ---------- dispersão das células não nulas da Tabela 3
CEN = [('kill_ack','C1'),('kill_publicacao','C2'),('poison','C3'),('falha_transitoria','C4'),('queda_broker','C5'),('particao_rede','C9'),('poison_10','C12')]
W(r"\begin{table}[!ht]\centering\caption{Dispersão entre repetições das células não nulas da Tabela~\ref{tab:principal} do artigo}\label{tab:dispersao}\footnotesize\setlength{\tabcolsep}{4pt}")
W(r"\begin{tabular}{@{}l l r r r@{}}\hline\textbf{Cenário} & \textbf{Versão} & \textbf{Média (\%)} & \textbf{Mín.--máx. (\%)} & \textbf{Repetições com defeito} \\ \hline")
for tipo, f in (('duplicação', lambda r: p(r, 'duplicados')), ('preso', preso), ('contido', cont)):
    W(r"\multicolumn{5}{@{}l}{\textit{%s}} \\" % tipo.capitalize())
    for c, cid in CEN:
        for v in VD:
            rs = g.get((c, v), [])
            xs = [f(r) for r in rs]
            if xs and max(xs) > 0:
                k = sum(1 for x in xs if x > 0)
                W(f"{cid} & {VL(v)} & {num(st.mean(xs))} & {num(min(xs),0)}--{num(max(xs),0)} & {k} de {len(xs)} \\\\")
W(r"\hline\end{tabular}")
W(r"\nota{Porcentagem dos pedidos aceitos em cada repetição; mínimo e máximo entre as 5 repetições. Com $k$ de 5 repetições com defeito, o intervalo exato de Clopper--Pearson de 95\% para a fração de repetições afetadas é de 48\% a 100\% para 5 de 5 e de 0\% a 52\% para 0 de 5 (bilateral; o limite unilateral para 0 de 5 é de cerca de 45\%).}")
W(r"\end{table}")
# ---------- rejeições e recuperação
CR = [('kill_ack','C1'),('kill_publicacao','C2'),('queda_broker','C5'),('queda_banco','C6'),('restart_consumer','C7'),('latencia_rede','C8'),('particao_rede','C9'),('particao_banco','C10'),('queda_pedidos','C11')]
W(r"\begin{table}[!ht]\centering\caption{Pedidos rejeitados na criação (\%) e tempo de recuperação (s), por cenário e versão}\label{tab:recuperacao}\footnotesize\setlength{\tabcolsep}{3pt}")
W(r"\begin{tabular}{@{}l *{9}{r}@{}}\hline\textbf{Cenário} & " + " & ".join(r"\textbf{%s}" % VL(v) for v in V) + r" \\ \hline")
NOME = {'C1': r'C1 queda no \textit{ack}', 'C2': r'C2 \textit{commit}--publicação', 'C5': r'C5 \textit{broker} fora', 'C6': 'C6 banco fora', 'C7': r'C7 reinício do \textit{consumer}', 'C8': 'C8 latência de rede', 'C9': 'C9 partição do Kafka', 'C10': 'C10 partição do banco', 'C11': 'C11 queda do \\texttt{order-service}'}
W(r"\multicolumn{10}{@{}l}{\textit{(a) Rejeitados na criação, média \%}} \\")
sem_rej = []; so_v0 = []
for c, cid in CR:
    cells = []
    for v in V:
        rs = g.get((c, v))
        cells.append(num(st.mean(rej(r) for r in rs)) if rs else '--')
    if all(x in ('--', num(0)) for x in cells): sem_rej.append(cid); continue
    if all(x in ('--', num(0)) for x in cells[1:]): so_v0.append((cid, cells[0])); continue
    W(f"{NOME[cid]} & " + " & ".join(cells) + r" \\")
W(r"\hline\multicolumn{10}{@{}l}{\textit{(b) Tempo de recuperação, mediana das repetições, s}} \\")
for c, cid in CR:
    cells = []
    for v in V:
        rs = g.get((c, v))
        if not rs or v == 'v0': cells.append('--'); continue
        xs = [float(r['recuperacao_s']) for r in rs if r['recuperacao_s'] not in ('', None)]
        cells.append((num(st.median(xs)) + ('$^{*}$' if len(xs) < len(rs) else '')) if xs else '$\\infty$')
    W(f"{NOME[cid]} & " + " & ".join(cells) + r" \\")
W(r"\hline\end{tabular}")
def lista(xs): return xs[0] if len(xs) == 1 else ", ".join(xs[:-1]) + " e " + xs[-1]
W(r"\nota{" + (f"Omitidos em (a): {lista(sem_rej)}, sem rejeição" + (f", e {lista([c for c, _ in so_v0])}, em que só a V0 rejeitou ({lista([x + chr(92) + '%' for _, x in so_v0])})" if so_v0 else "") + ". " if sem_rej else "") + r"Recuperação: da falha até o último pedido normal concluir. $\infty$: em todas as repetições algum pedido normal não concluiu; $^{*}$: mediana só das repetições em que todos concluíram. V0: sem recuperação comparável (a queda é a do processo inteiro). Os cenários diferem em duração da falha e em \textit{timeouts} (6 s no \textit{consumer} do pagamento; 45 s nos demais), e só cenários com a mesma configuração devem ser comparados entre si.}")
W(r"\end{table}")
# ---------- sensibilidade
def mean_of(c, v, f):
    rs = g.get((c, v))
    return st.mean(f(r) for r in rs) if rs else None
W(r"\begin{table}[!ht]\centering\caption{Famílias de sensibilidade (média \%, 5 repetições)}\label{tab:sensibilidade}\footnotesize\setlength{\tabcolsep}{4pt}")
W(r"\begin{tabular}{@{}l l *{5}{r}@{}}\hline")
W(r"\multicolumn{2}{@{}l}{\textbf{S1: janela do \textit{ack} em C1 (ms)}} & \textbf{0} & \textbf{200} & \textbf{400} & \textbf{800} & \textbf{2000} \\ \hline")
cols = ['kill_ack_janela_0','kill_ack_janela_200','kill_ack_janela_400','kill_ack_janela_800','kill_ack']
for v, lab, f in (('v1','duplicação', lambda r: p(r,'duplicados')), ('v2','duplicação', lambda r: p(r,'duplicados')), ('v6','preso', preso)):
    W(f"{VL(v)} & {lab} & " + " & ".join(num(mean_of(c, v, f)) for c in cols) + r" \\")
W(r"V3, V4, V5, V6b & duplicação e preso & 0,0 & 0,0 & 0,0 & 0,0 & 0,0 \\ \hline")
W(r"\multicolumn{2}{@{}l}{\textbf{S2: taxa de falha em C4 (\%)}} & \textbf{5} & \textbf{15} & \textbf{30} & \textbf{50} & \\ \hline")
cols = ['falha_transitoria_5','falha_transitoria_15','falha_transitoria_30','falha_transitoria']
for v in ('v5','v5b','v6','v6b'):
    W(f"{VL(v)} & contido & " + " & ".join(num(mean_of(c, v, cont)) for c in cols) + r" & \\")
W(r"V1 a V4 & preso e contido & 0,0 & 0,0 & 0,0 & 0,0 & \\ \hline")
W(r"\multicolumn{2}{@{}l}{\textbf{S3: retentativas em C4 (tentativas)}} & \textbf{1 (2)} & \textbf{3 (4)} & \textbf{5 (6)} & \textbf{9 (10)} & \\ \hline")
cols = ['retry_1','falha_transitoria','retry_5','retry_9']
for v in ('v5','v6'):
    W(f"{VL(v)} & contido & " + " & ".join(num(mean_of(c, v, cont)) for c in cols) + r" & \\")
W(r"\multicolumn{2}{@{}l}{Esperado, $0{,}5^{t}$} & 25,0 & 6,25 & 1,6 & 0,1 & \\")
W(r"\hline\end{tabular}")
W(r"\nota{Em S3, $t$ é o número total de tentativas (retentativas mais a entrega original). As V1 a V4 não têm DLQ e usam dez entregas em todas as linhas.}")
W(r"\end{table}")
# ---------- E2
R2 = {(r['cenario'], r['versao']): r for r in csv.DictReader(open(B + 'revisao/tabela_revisao.csv', encoding='utf8')) if r['etapa'] == 'timeout45'}
for r in load('timeout-45s'): g[(r['cenario'], r['versao'])].append(r)
W(r"\begin{table}[!ht]\centering\caption{Etapa E2: \textit{session timeout} do pagamento de 6 s e de 45 s, em C1 e C7}\label{tab:e2}\footnotesize\setlength{\tabcolsep}{3pt}")
W(r"\begin{tabular}{@{}l l *{8}{r}@{}}\hline & & " + " & ".join(r"\textbf{%s}" % VL(v) for v in VD) + r" \\ \hline")
def e6(c, v, k):
    rs = g.get((c, v))
    if k == 'def':
        f = (lambda r: preso(r)) if v == 'v6' else (lambda r: p(r, 'duplicados'))
        return num(st.mean(f(r) for r in rs))
    if k == 'rec':
        xs = [float(r['recuperacao_s']) for r in rs if r['recuperacao_s'] not in ('',)]
        return (num(st.median(xs)) + ('$^{*}$' if len(xs) < len(rs) else '')) if xs else '$\\infty$'
for c, c45, cid in (('kill_ack', 'kill_ack_t45', 'C1'), ('restart_consumer', 'restart_consumer_t45', 'C7')):
    W(f"{cid} & defeito, 6 s & " + " & ".join(e6(c, v, 'def') for v in VD) + r" \\")
    W(f" & defeito, 45 s & " + " & ".join(num(float(R2[(c45, v)]['problema_pct'])) for v in VD) + r" \\")
    W(f" & recuperação, 6 s & " + " & ".join(e6(c, v, 'rec') for v in VD) + r" \\")
    W(f" & recuperação, 45 s & " + " & ".join(e6(c45, v, 'rec') for v in VD) + r" \\")
W(r"\hline\end{tabular}")
W(r"\nota{Defeito: pagamentos duplicados (V1 a V5b e V6b) ou pedidos presos (V6), em \% dos pedidos. Recuperação: mediana das repetições, em segundos; $\infty$: em todas as repetições algum pedido normal não concluiu.}")
W(r"\end{table}")
# ---------- testes de integração
main_out = out; out = []; W = out.append
T = list(csv.DictReader(open(B + '../verificacao/suite/integracao.csv', encoding='utf8')))
DESC = {
 'deveCriarPedidoEConcluirComSucesso': ('Fluxo completo', 'pedido criado chega a CONCLUIDO'),
 'replayDasMensagens_naoDuplicaOEfeitoDeNegocio': ('Deduplicação no \\textit{consumer}', 'reprocessar as mensagens (\\textit{offsets} reiniciados) não duplica pagamento nem reserva'),
 'killEntreCommitEPublicacao_eventoNaoSePerdeEPublicaAoReiniciar': ('\\textit{Outbox}', '\\textit{kill} entre o \\textit{commit} e a publicação: o evento é publicado ao reiniciar'),
 'producerIdempotente_naoDuplicaNoBrokerQuandoOAckSePerde': ('\\textit{Producer} idempotente', '\\textit{ack} perdido (Toxiproxy): o reenvio não gera registro duplicado no tópico'),
 'controle_producerSemIdempotencia_duplicaNoBrokerQuandoOAckSePerde': ('Controle do anterior', 'sem idempotência, o mesmo \\textit{ack} perdido duplica o registro'),
 'poisonMessage_vaiParaDlqSemBloquearOsDemaisPedidos': ('\\textit{Retry} e DLQ', 'mensagem envenenada vai à DLQ e os demais pedidos concluem'),
}
W(r"\begin{table}[!ht]\centering\caption{Testes de integração (Testcontainers)}\label{tab:integracao}\footnotesize")
W(r"\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.19\textwidth} >{\raggedright\arraybackslash}p{0.52\textwidth} l r@{}}\hline\textbf{Mecanismo} & \textbf{Cenário e resultado esperado} & \textbf{Resultado} & \textbf{Tempo (s)} \\ \hline")
for r in T:
    m, d = DESC[r['teste']]
    W(f"{m} & {d} & {'passou' if r['resultado']=='passou' else r['resultado']} & {num(float(r['tempo_s']))} \\\\")
W(r"\hline\end{tabular}")
W(r"\nota{Execução de " + T[0]['data'][:10].split('-')[2] + "/" + T[0]['data'][5:7] + "/" + T[0]['data'][:4] + r" (\texttt{results/verificacao/suite}). Os testes rodam fora da bateria, cada um com seu próprio ambiente em contêineres; o teste do \textit{producer} idempotente é a única medição do efeito da V2 no \textit{broker}.}")
W(r"\end{table}")
# ---------- latência C0: dispersão do p50
integ = out; out = main_out; W = out.append
C = [r for r in csv.DictReader(open(B + 'controle-c0/bateria.csv', encoding='utf8')) if r['valida'] == 'sim']
gc = defaultdict(list)
for r in C: gc[(r['cenario'], r['versao'])].append(float(r['lat_p50_s']))
loads = sorted({c for c, _ in gc}, key=lambda s: int(s.split('_')[-1]))
W(r"\begin{table}[!ht]\centering\caption{Dispersão da mediana de latência sem falha (C0) entre repetições, em segundos}\label{tab:dispc0}\footnotesize\setlength{\tabcolsep}{4pt}")
W(r"\begin{tabular}{@{}l *{%d}{r}@{}}\hline\textbf{Versão} & " % len(loads) + " & ".join(r"\textbf{%s pedidos/s}" % l.split('_')[-1] for l in loads) + r" \\ \hline")
for v in V:
    W(VL(v) + " & " + " & ".join(f"{num(st.mean(gc[(l,v)]),2)} ({num(min(gc[(l,v)]),2)}--{num(max(gc[(l,v)]),2)})" for l in loads) + r" \\")
W(r"\hline\end{tabular}")
W(r"\nota{Média do p50 das 5 repetições e, entre parênteses, o menor e o maior p50.}")
W(r"\end{table}")
FONTE = r" Fonte: elaborado pelo autor, com os dados brutos do repositório."
def com_fonte(ls): return [l[:-1] + FONTE + "}" if l.startswith(r"\nota{") and l.endswith("}") else l for l in ls]
out = com_fonte(out); integ = com_fonte(integ)
open(OUT, 'w', encoding='utf8').write("\n".join(out) + "\n")
# uma tabela por arquivo (tab_<rótulo>.tex), para o artigo e o material suplementar escolherem quais incluir
import re
def por_tabela(ls):
    blocos, atual = [], []
    for l in ls:
        if l.startswith(r"\begin{table}"): atual = [l]
        elif atual: atual.append(l)
        if l.startswith(r"\end{table}") and atual: blocos.append(atual); atual = []
    for b in blocos:
        rot = re.search(r"\\label\{tab:([^}]+)\}", "\n".join(b)).group(1)
        open(os.path.join(os.path.dirname(OUT), f"tab_{rot}.tex"), 'w', encoding='utf8').write("\n".join(b) + "\n")
por_tabela(out); por_tabela(integ)
open(OUT.replace('apendice_tabelas', 'apendice_integracao'), 'w', encoding='utf8').write("\n".join(integ) + "\n")
print('ok', OUT)
