# R8: queda dentro do processo (halt) no pedido gatilho, sem janela alargada

- problema_pct: duplicados + perdidos fora da DLQ, em % dos pedidos (média entre repetições)
- afetados_por_rep: duplicados + perdidos fora da DLQ em cada repetição (espera-se 0 ou 1: só o pedido gatilho está no ponto da queda)
- rec_db: da queda (relógio do banco, logo após o contêiner sair) à conclusão do último pedido

| cenario | versao | reps | invalidas | dup_total | perdidos_total | dlq_total | problema_pct | reps_com_defeito | rec_db_med | rec_db_min_max | afetados_por_rep |
|---|---|---|---|---|---|---|---|---|---|---|---|
| halt_antes_do_ack | v1 | 5 | 0 | 5 | 0 | 0 | 5.0 | 5/5 | 9.97 | 9.61–10.20 | 1 1 1 1 1 |
| halt_antes_do_ack | v2 | 5 | 0 | 5 | 0 | 0 | 5.0 | 5/5 | 9.34 | 9.20–9.50 | 1 1 1 1 1 |
| halt_antes_do_ack | v3 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 9.52 | 9.26–9.73 | 0 0 0 0 0 |
| halt_antes_do_ack | v3b | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 10.14 | 9.43–10.31 | 0 0 0 0 0 |
| halt_antes_do_ack | v4 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 10.25 | 9.73–10.73 | 0 0 0 0 0 |
| halt_antes_do_ack | v6 | 5 | 0 | 0 | 5 | 0 | 5.0 | 5/5 |  |  | 1 1 1 1 1 |
| halt_antes_do_ack | v6b | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 10.63 | 9.48–10.72 | 0 0 0 0 0 |
| halt_antes_da_publicacao | v1 | 5 | 0 | 5 | 0 | 0 | 5.0 | 5/5 | 8.86 | 8.72–9.88 | 1 1 1 1 1 |
| halt_antes_da_publicacao | v2 | 5 | 0 | 5 | 0 | 0 | 5.0 | 5/5 | 9.61 | 8.41–10.01 | 1 1 1 1 1 |
| halt_antes_da_publicacao | v3 | 5 | 0 | 0 | 5 | 0 | 5.0 | 5/5 |  |  | 1 1 1 1 1 |
| halt_antes_da_publicacao | v3b | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 9.48 | 8.66–9.61 | 0 0 0 0 0 |
| halt_antes_da_publicacao | v4 | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 10.43 | 9.39–10.53 | 0 0 0 0 0 |
| halt_antes_da_publicacao | v6 | 5 | 0 | 0 | 5 | 0 | 5.0 | 5/5 |  |  | 1 1 1 1 1 |
| halt_antes_da_publicacao | v6b | 5 | 0 | 0 | 0 | 0 | 0.0 | 0/5 | 10.71 | 9.88–10.93 | 0 0 0 0 0 |
