# R8: queda dentro do processo (halt) no pedido gatilho, sem janela alargada

- problema_pct: duplicados + perdidos fora da DLQ, em % dos pedidos (média entre repetições)
- afetados_por_rep: duplicados + perdidos fora da DLQ em cada repetição (espera-se 0 ou 1: só o pedido gatilho está no ponto da queda)
- rec_db: da queda (relógio do banco, logo após o contêiner sair) à conclusão do último pedido

| cenario | versao | reps | invalidas | dup_total | perdidos_total | dlq_total | problema_pct | reps_com_defeito | rec_db_med | rec_db_min_max | afetados_por_rep |
|---|---|---|---|---|---|---|---|---|---|---|---|
| halt_antes_do_ack | v1 | 1 | 0 | 1 | 0 | 0 | 5.0 | 1/1 | 9.79 | 9.79–9.79 | 1 |
| halt_antes_do_ack | v3 | 1 | 0 | 0 | 0 | 0 | 0.0 | 0/1 | 11.31 | 11.31–11.31 | 0 |
| halt_antes_do_ack | v4 | 1 | 0 | 0 | 0 | 0 | 0.0 | 0/1 | 10.47 | 10.47–10.47 | 0 |
| halt_antes_da_publicacao | v1 | 1 | 0 | 1 | 0 | 0 | 5.0 | 1/1 | 10.54 | 10.54–10.54 | 1 |
| halt_antes_da_publicacao | v3 | 1 | 0 | 0 | 1 | 0 | 5.0 | 1/1 |  |  | 1 |
| halt_antes_da_publicacao | v4 | 1 | 0 | 0 | 0 | 0 | 0.0 | 0/1 | 10.91 | 10.91–10.91 | 0 |
